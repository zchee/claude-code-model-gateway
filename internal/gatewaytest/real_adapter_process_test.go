// Copyright 2026 The claude-code-model-gateway Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build process && (linux || darwin)

package gatewaytest_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

type realAdTSandbox struct {
	root          string
	home          string
	cwd           string
	hosts         string
	binDir        string
	cacheOldDir   string
	cacheNewDir   string
	sentinelPath  string
	sentinelSHA   [32]byte
	probeOutPath  string
	journalDir    string
	adapter       gatewaytest.RealAdapter
	env           gatewaytest.Environment
	oldReadyStr   string
	oldHookCmdStr string
	newHookCmdStr string
}

func realAdTWriteFile(t *testing.T, path string, data []byte, mode os.FileMode) [32]byte {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatal(err)
	}
	// Enforce exact mode bits regardless of process umask so pinned file modes match on strict runners.
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	return sha256.Sum256(data)
}

func realAdTManifestEnv(s *realAdTSandbox, pluginRoot string) gatewaytest.Environment {
	return gatewaytest.NewEnv(s.root, nil, map[string]string{
		"HOME":                     s.home,
		"USERPROFILE":              s.home,
		"PATH":                     s.binDir,
		"CODEX_GATEWAY_HOSTS_FILE": s.hosts,
		"CLAUDE_PLUGIN_ROOT":       pluginRoot,
	}, nil)
}

func realAdTNewSandbox(t *testing.T) *realAdTSandbox {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(root, "home")
	cwd := filepath.Join(root, "Project's Dir")
	binDir := filepath.Join(root, "sbin")
	hosts := filepath.Join(home, "hosts")
	cacheOldDir := filepath.Join(root, "plugins", "cache", "eigenwise-toolshed", "model-gateway", "0.9.0")
	cacheNewDir := filepath.Join(root, "plugins", "cache", "claude-code-model-gateway", "model-gateway", "1.0.0")
	sentinelPath := filepath.Join(root, "sentinel.txt")
	probeOutPath := filepath.Join(root, "must-not-exist.marker")
	journalDir := filepath.Join(home, ".claude", "model-gateway", "logs")

	for _, d := range []string{home, cwd, binDir, cacheOldDir, cacheNewDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	sentinelData := []byte("immutable-sentinel\n")
	sentinelSHA := realAdTWriteFile(t, sentinelPath, sentinelData, 0o600)
	_ = realAdTWriteFile(t, hosts, []byte("127.0.0.1 localhost\n"), 0o600)

	nodePath := filepath.Join(binDir, "node")
	nodeSHA := realAdTWriteFile(t, nodePath, []byte("#!/bin/sh\nexit 0\n"), 0o755)
	shPath := filepath.Join(binDir, "sh")
	shSHA := realAdTWriteFile(t, shPath, []byte("#!/bin/sh\nexit 0\n"), 0o755)
	oldJSPath := filepath.Join(cacheOldDir, "bin", "model-gateway.js")
	oldJSSHA := realAdTWriteFile(t, oldJSPath, []byte("// old cli placeholder\n"), 0o644)
	goPath := filepath.Join(binDir, "model-gateway")
	goSHA := realAdTWriteFile(t, goPath, []byte("#!/bin/sh\nexit 0\n"), 0o755)
	stableGoPath := filepath.Join(home, ".claude", "model-gateway", "bin", "model-gateway")
	stableGoSHA := realAdTWriteFile(t, stableGoPath, []byte("#!/bin/sh\nexit 0\n"), 0o755)
	compatJSPath := filepath.Join(home, ".claude", "model-gateway", "model-gateway.js")
	compatJSSHA := realAdTWriteFile(t, compatJSPath, []byte("// stable js wrapper\n"), 0o644)
	oldHookScript := filepath.Join(cacheOldDir, "hooks", "registry-writer.js")
	oldHookSHA := realAdTWriteFile(t, oldHookScript, []byte("// old registry writer\n"), 0o644)
	newHookScript := filepath.Join(cacheNewDir, "hooks", "session-start.sh")
	newHookSHA := realAdTWriteFile(t, newHookScript, []byte("#!/bin/sh\nexit 0\n"), 0o755)

	oldReady := fmt.Sprintf(`node "%s" readiness-gate`, compatJSPath)
	oldManifestCmd := `node "${CLAUDE_PLUGIN_ROOT}/hooks/registry-writer.js"`
	newManifestCmd := `sh "${CLAUDE_PLUGIN_ROOT}/hooks/session-start.sh"`
	enabledTrue := true

	pin := gatewaytest.RealFixturePin{
		CandidateRevision:  "0123456789abcdef0123456789abcdef01234567",
		SourceCommit:       "a8501f25175572071a0d085d34346dcf67e49b23",
		OS:                 runtime.GOOS,
		Arch:               runtime.GOARCH,
		SandboxRoot:        root,
		OldRegistryPath:    filepath.Join(home, ".claude", "plugins", "installed_plugins.json"),
		OldRegistryVersion: "0.9.0",
		OldPluginEnabled:   &enabledTrue,
		OldManifestRoot:    cacheOldDir,
		OldManifestHookCmd: oldManifestCmd,
		NewManifestRoot:    cacheNewDir,
		NewManifestHookCmd: newManifestCmd,
		SettingsReadyCmd:   oldReady,
		Roles: map[gatewaytest.RealRole]gatewaytest.PinnedFile{
			gatewaytest.RealRoleNode:          {Path: nodePath, SHA256: nodeSHA, Mode: 0o755},
			gatewaytest.RealRoleOldCLI:        {Path: oldJSPath, SHA256: oldJSSHA, Mode: 0o644},
			gatewaytest.RealRoleGoCLI:         {Path: goPath, SHA256: goSHA, Mode: 0o755},
			gatewaytest.RealRoleStableGo:      {Path: stableGoPath, SHA256: stableGoSHA, Mode: 0o755},
			gatewaytest.RealRoleShell:         {Path: shPath, SHA256: shSHA, Mode: 0o755},
			gatewaytest.RealRoleCompatJS:      {Path: compatJSPath, SHA256: compatJSSHA, Mode: 0o644},
			gatewaytest.RealRoleOldHookScript: {Path: oldHookScript, SHA256: oldHookSHA, Mode: 0o644},
			gatewaytest.RealRoleNewHookScript: {Path: newHookScript, SHA256: newHookSHA, Mode: 0o755},
		},
	}

	env := gatewaytest.NewEnv(root, nil, map[string]string{
		"HOME":                     home,
		"USERPROFILE":              home,
		"PATH":                     binDir,
		"CODEX_GATEWAY_HOSTS_FILE": hosts,
	}, nil)

	return &realAdTSandbox{
		root:          root,
		home:          home,
		cwd:           cwd,
		hosts:         hosts,
		binDir:        binDir,
		cacheOldDir:   cacheOldDir,
		cacheNewDir:   cacheNewDir,
		sentinelPath:  sentinelPath,
		sentinelSHA:   sentinelSHA,
		probeOutPath:  probeOutPath,
		journalDir:    journalDir,
		adapter:       gatewaytest.RealAdapter{Pin: pin},
		env:           env,
		oldReadyStr:   oldReady,
		oldHookCmdStr: oldManifestCmd,
		newHookCmdStr: newManifestCmd,
	}
}

func realAdTCall(t *testing.T, adapter gatewaytest.RealAdapter, ctx context.Context, env gatewaytest.Environment, req gatewaytest.RealRequest) (gatewaytest.RealObservation, error, bool) {
	t.Helper()
	var obs gatewaytest.RealObservation
	var err error
	var panicked any
	func() {
		defer func() { panicked = recover() }()
		obs, err = adapter.Run(ctx, env, req)
	}()
	if panicked != nil {
		t.Errorf("RealAdapter.Run panicked: %v", panicked)
		return gatewaytest.RealObservation{}, nil, false
	}
	return obs, err, true
}

func realAdTCmd(dir, exe string, args ...string) *exec.Cmd {
	argv := append([]string{exe}, args...)
	return &exec.Cmd{
		Path: exe,
		Args: argv,
		Dir:  dir,
	}
}

func realAdTVerifyNoSideEffects(t *testing.T, s *realAdTSandbox, obs gatewaytest.RealObservation) {
	t.Helper()
	if obs.PID != 0 || obs.Admitted || obs.Exited || obs.ExitCode != nil {
		t.Errorf("refusal observation leaked execution state: %+v", obs)
	}
	if !obs.PreStartRefusal && !obs.Suppressed {
		t.Errorf("expected PreStartRefusal or Suppressed on rejected invocation, got %+v", obs)
	}
	gotData, err := os.ReadFile(s.sentinelPath)
	if err != nil {
		t.Fatalf("read sentinel: %v", err)
	}
	if sha256.Sum256(gotData) != s.sentinelSHA {
		t.Errorf("sentinel file modified during refused invocation")
	}
	if _, statErr := os.Stat(s.probeOutPath); !os.IsNotExist(statErr) {
		t.Errorf("probe marker created despite refusal: %v", statErr)
	}
	if _, statErr := os.Stat(s.journalDir); !os.IsNotExist(statErr) {
		t.Errorf("journal directory created despite refusal: %v", statErr)
	}
}

func TestRealAdapterValidationAndRefusals(t *testing.T) {
	tests := map[string]struct {
		build      func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest)
		wantErr    error
		suppressed bool
	}{
		"error: undeclared host program outside sandbox refused before start": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeGoSetup,
					Cmd:     realAdTCmd(s.cwd, "/bin/echo", "setup"),
					Timeout: gatewaytest.LifecycleRealFixtureTimeout,
				}
				return t.Context(), nil, s.env, s.adapter, req
			},
			wantErr: gatewaytest.ErrRealAdapterPolicy,
		},
		"error: symlink alias to node binary refused before start": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				alias := filepath.Join(s.binDir, "node-alias")
				if err := os.Symlink(s.adapter.Pin.Roles[gatewaytest.RealRoleNode].Path, alias); err != nil {
					t.Fatal(err)
				}
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeNodeLifecycle,
					Cmd:     realAdTCmd(s.cwd, alias, s.adapter.Pin.Roles[gatewaytest.RealRoleOldCLI].Path, "start"),
					Timeout: gatewaytest.LifecycleRealFixtureTimeout,
				}
				return t.Context(), nil, s.env, s.adapter, req
			},
			wantErr: gatewaytest.ErrRealAdapterPolicy,
		},
		"error: wrong SHA-256 digest on candidate Go executable refused before start": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				goRole := s.adapter.Pin.Roles[gatewaytest.RealRoleGoCLI]
				_ = realAdTWriteFile(t, goRole.Path, []byte("#!/bin/sh\ntouch "+s.probeOutPath+"\n"), 0o755)
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeGoSetup,
					Cmd:     realAdTCmd(s.cwd, goRole.Path, "setup"),
					Timeout: gatewaytest.LifecycleRealFixtureTimeout,
				}
				return t.Context(), nil, s.env, s.adapter, req
			},
			wantErr: gatewaytest.ErrRealAdapterDigest,
		},
		"error: wrong SHA-256 digest on loaded OLD script refused before start": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				oldRole := s.adapter.Pin.Roles[gatewaytest.RealRoleOldCLI]
				_ = realAdTWriteFile(t, oldRole.Path, []byte("tampered js"), 0o644)
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeNodeLifecycle,
					Cmd:     realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleNode].Path, oldRole.Path, "start"),
					Timeout: gatewaytest.LifecycleRealFixtureTimeout,
				}
				return t.Context(), nil, s.env, s.adapter, req
			},
			wantErr: gatewaytest.ErrRealAdapterDigest,
		},
		"error: extra flag on Go setup rejected by exact vector allowlist": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeGoSetup,
					Cmd:     realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleGoCLI].Path, "setup", "--force"),
					Timeout: gatewaytest.LifecycleRealFixtureTimeout,
				}
				return t.Context(), nil, s.env, s.adapter, req
			},
			wantErr: gatewaytest.ErrRealAdapterVector,
		},
		"error: reordered flags on Go migrate rejected": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeGoMigrate,
					Cmd:     realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleGoCLI].Path, "migrate", "--sessions-closed", "--start"),
					Timeout: gatewaytest.LifecycleRealFixtureTimeout,
				}
				return t.Context(), nil, s.env, s.adapter, req
			},
			wantErr: gatewaytest.ErrRealAdapterVector,
		},
		"error: arbitrary Node flags or restart subcommand rejected": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeNodeLifecycle,
					Cmd:     realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleNode].Path, "--eval", "process.exit(0)"),
					Timeout: gatewaytest.LifecycleRealFixtureTimeout,
				}
				return t.Context(), nil, s.env, s.adapter, req
			},
			wantErr: gatewaytest.ErrRealAdapterVector,
		},
		"error: stable JS wrapper L disallowed on 90s lifecycle boundary": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				compatRole := s.adapter.Pin.Roles[gatewaytest.RealRoleCompatJS]
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeNodeLifecycle,
					Cmd:     realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleNode].Path, compatRole.Path, "readiness-gate"),
					Timeout: gatewaytest.LifecycleRealFixtureTimeout,
				}
				return t.Context(), nil, s.env, s.adapter, req
			},
			wantErr: gatewaytest.ErrRealAdapterVector,
		},
		"error: semantically modified shell string rejected on settings hook": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				req := gatewaytest.RealRequest{
					Kind:        gatewaytest.RealInvokeSettingsShell,
					Cmd:         realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleShell].Path, "-c", s.oldReadyStr+" "),
					Timeout:     gatewaytest.SettingsHookTimeout,
					HookEvent:   "SessionStart",
					HookMatcher: "startup|resume",
					HookTrigger: "startup",
				}
				return t.Context(), nil, s.env, s.adapter, req
			},
			wantErr: gatewaytest.ErrRealAdapterVector,
		},
		"error: arbitrary shell command with extra flag rejected on manifest hook": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeManifestNew,
					Cmd:     realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleShell].Path, "-xc", s.newHookCmdStr),
					Timeout: gatewaytest.ManifestHookTimeout,
				}
				return t.Context(), nil, realAdTManifestEnv(s, s.cacheNewDir), s.adapter, req
			},
			wantErr: gatewaytest.ErrRealAdapterVector,
		},
		"error: PATH swap with decoy node before sandbox binDir refused": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				decoyDir := filepath.Join(s.root, "decoy-bin")
				_ = realAdTWriteFile(t, filepath.Join(decoyDir, "node"), []byte("#!/bin/sh\nexit 1\n"), 0o755)
				badEnv := gatewaytest.NewEnv(s.root, nil, map[string]string{
					"HOME":                     s.home,
					"USERPROFILE":              s.home,
					"PATH":                     decoyDir + string(filepath.ListSeparator) + s.binDir,
					"CODEX_GATEWAY_HOSTS_FILE": s.hosts,
				}, nil)
				req := gatewaytest.RealRequest{
					Kind:        gatewaytest.RealInvokeSettingsShell,
					Cmd:         realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleShell].Path, "-c", s.oldReadyStr),
					Timeout:     gatewaytest.SettingsHookTimeout,
					HookEvent:   "SessionStart",
					HookMatcher: "startup|resume",
					HookTrigger: "startup",
				}
				return t.Context(), nil, badEnv, s.adapter, req
			},
			wantErr: gatewaytest.ErrRealAdapterContext,
		},
		"error: cwd escaping sandbox via symlink refused before start": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				outside := t.TempDir()
				escaped := filepath.Join(s.root, "escaped-cwd")
				if err := os.Symlink(outside, escaped); err != nil {
					t.Fatal(err)
				}
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeGoSetup,
					Cmd:     realAdTCmd(escaped, s.adapter.Pin.Roles[gatewaytest.RealRoleGoCLI].Path, "setup"),
					Timeout: gatewaytest.LifecycleRealFixtureTimeout,
				}
				return t.Context(), nil, s.env, s.adapter, req
			},
			wantErr: gatewaytest.ErrOutsideSandbox,
		},
		"error: OTLP exporter override in environment refused": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				badEnv := make(gatewaytest.Environment, len(s.env)+1)
				maps.Copy(badEnv, s.env)
				badEnv["OTEL_EXPORTER_OTLP_ENDPOINT"] = "http://127.0.0.1:4317"
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeGoSetup,
					Cmd:     realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleGoCLI].Path, "setup"),
					Timeout: gatewaytest.LifecycleRealFixtureTimeout,
				}
				return t.Context(), nil, badEnv, s.adapter, req
			},
			wantErr: gatewaytest.ErrUsageEndpoint,
		},
		"error: nonzero usage endpoint refused": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				badEnv := make(gatewaytest.Environment, len(s.env))
				maps.Copy(badEnv, s.env)
				badEnv["CODEX_GATEWAY_USAGE_ENDPOINT"] = "http://127.0.0.1:9999"
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeGoSetup,
					Cmd:     realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleGoCLI].Path, "setup"),
					Timeout: gatewaytest.LifecycleRealFixtureTimeout,
				}
				return t.Context(), nil, badEnv, s.adapter, req
			},
			wantErr: gatewaytest.ErrUsageEndpoint,
		},
		"error: caller ExtraFiles or SysProcAttr refused before start": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				cmd := realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleGoCLI].Path, "setup")
				cmd.ExtraFiles = []*os.File{os.Stdin}
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeGoSetup,
					Cmd:     cmd,
					Timeout: gatewaytest.LifecycleRealFixtureTimeout,
				}
				return t.Context(), nil, s.env, s.adapter, req
			},
			wantErr: gatewaytest.ErrRealAdapterContext,
		},
		"error: 31s timeout rejected on short compatibility probe boundary": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeCompatProbe,
					Cmd:     realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleNode].Path, s.adapter.Pin.Roles[gatewaytest.RealRoleCompatJS].Path, "readiness-gate"),
					Timeout: 31 * time.Second,
				}
				return t.Context(), nil, s.env, s.adapter, req
			},
			wantErr: gatewaytest.ErrRealAdapterPolicy,
		},
		"error: 11s timeout rejected on 10s manifest hook boundary": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				hookEnv := realAdTManifestEnv(s, s.cacheNewDir)
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeManifestNew,
					Cmd:     realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleShell].Path, "-c", s.newHookCmdStr),
					Timeout: 11 * time.Second,
				}
				return t.Context(), nil, hookEnv, s.adapter, req
			},
			wantErr: gatewaytest.ErrRealAdapterPolicy,
		},
		"error: 36s timeout rejected on 35s settings hook boundary": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				req := gatewaytest.RealRequest{
					Kind:        gatewaytest.RealInvokeSettingsExec,
					Cmd:         realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleStableGo].Path, "readiness-gate"),
					Timeout:     36 * time.Second,
					HookEvent:   "UserPromptSubmit",
					HookMatcher: "",
					HookTrigger: "",
				}
				return t.Context(), nil, s.env, s.adapter, req
			},
			wantErr: gatewaytest.ErrRealAdapterPolicy,
		},
		"error: 91s timeout rejected on 90s lifecycle boundary": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeGoMigrate,
					Cmd:     realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleGoCLI].Path, "migrate", "--start", "--sessions-closed"),
					Timeout: 91 * time.Second,
				}
				return t.Context(), nil, s.env, s.adapter, req
			},
			wantErr: gatewaytest.ErrRealAdapterPolicy,
		},
		"error: pre-cancelled caller context refuses before start": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeGoSetup,
					Cmd:     realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleGoCLI].Path, "setup"),
					Timeout: gatewaytest.LifecycleRealFixtureTimeout,
				}
				return ctx, cancel, s.env, s.adapter, req
			},
			wantErr: context.Canceled,
		},
		"success: disabled old manifest hook is suppressed without starting child": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				disabled := false
				ad := s.adapter
				ad.Pin.OldPluginEnabled = &disabled
				hookEnv := realAdTManifestEnv(s, s.cacheOldDir)
				req := gatewaytest.RealRequest{
					Kind:        gatewaytest.RealInvokeManifestOld,
					Cmd:         realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleShell].Path, "-c", s.oldHookCmdStr),
					Timeout:     gatewaytest.ManifestHookTimeout,
					HookEvent:   "SessionStart",
					HookTrigger: "startup",
				}
				return t.Context(), nil, hookEnv, ad, req
			},
			suppressed: true,
		},
		"success: unmatched SessionStart clear trigger on settings hook is suppressed without start": {
			build: func(t *testing.T, s *realAdTSandbox) (context.Context, context.CancelFunc, gatewaytest.Environment, gatewaytest.RealAdapter, gatewaytest.RealRequest) {
				req := gatewaytest.RealRequest{
					Kind:        gatewaytest.RealInvokeSettingsExec,
					Cmd:         realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleStableGo].Path, "readiness-gate"),
					Timeout:     gatewaytest.SettingsHookTimeout,
					HookEvent:   "SessionStart",
					HookMatcher: "startup|resume",
					HookTrigger: "clear",
				}
				return t.Context(), nil, s.env, s.adapter, req
			},
			suppressed: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := realAdTNewSandbox(t)
			ctx, cancel, env, ad, req := tt.build(t, s)
			if cancel != nil {
				defer cancel()
			}
			obs, err, ok := realAdTCall(t, ad, ctx, env, req)
			if !ok {
				return
			}
			realAdTVerifyNoSideEffects(t, s, obs)
			if tt.suppressed {
				if err != nil {
					t.Errorf("suppressed hook unexpected err = %v", err)
				}
				emptySHA := sha256.Sum256(nil)
				if !obs.Suppressed || obs.ExitCode != nil || obs.StdoutSHA256 != emptySHA || obs.StderrSHA256 != emptySHA {
					t.Errorf("suppressed hook observation mismatch: %+v", obs)
				}
				return
			}
			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Errorf("Run() err = %v, want errors.Is(_, %v)", err, tt.wantErr)
			}
		})
	}
}

func TestRealAdapterAbsentPinRefused(t *testing.T) {
	tests := map[string]struct {
		mutate  func(p *gatewaytest.RealFixturePin)
		wantErr error
	}{
		"error: unpinned candidate revision refused before start": {
			mutate:  func(p *gatewaytest.RealFixturePin) { p.CandidateRevision = "" },
			wantErr: gatewaytest.ErrRealAdapterPolicy,
		},
		"error: mismatched OS pin refused before start": {
			mutate:  func(p *gatewaytest.RealFixturePin) { p.OS = "plan9" },
			wantErr: gatewaytest.ErrRealAdapterPolicy,
		},
		"error: missing stable Go image when absent branch not authorized refused": {
			mutate: func(p *gatewaytest.RealFixturePin) {
				delete(p.Roles, gatewaytest.RealRoleStableGo)
				p.AllowAbsentStable = false
			},
			wantErr: gatewaytest.ErrRealAdapterPolicy,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := realAdTNewSandbox(t)
			pin := s.adapter.Pin
			tt.mutate(&pin)
			ad := gatewaytest.RealAdapter{Pin: pin}
			req := gatewaytest.RealRequest{
				Kind:    gatewaytest.RealInvokeGoSetup,
				Cmd:     realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleGoCLI].Path, "setup"),
				Timeout: gatewaytest.LifecycleRealFixtureTimeout,
			}
			obs, err, ok := realAdTCall(t, ad, t.Context(), s.env, req)
			if !ok {
				return
			}
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("Run() err = %v, want %v", err, tt.wantErr)
			}
			if diff := gocmp.Diff(true, obs.PreStartRefusal); diff != "" {
				t.Errorf("PreStartRefusal mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
