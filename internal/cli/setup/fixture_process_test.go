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

package setup_test

import (
	"bufio"
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/setup"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/readiness"
	"github.com/zchee/claude-code-model-gateway/internal/release"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
	statuscore "github.com/zchee/claude-code-model-gateway/internal/status"
)

const (
	setupCliTVersion     = "1.2.3"
	setupCliTProxyScript = "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then printf '%%s\\n' %s; exit 0; fi\nexit 0\n"
)

type setupCliTBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *setupCliTBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *setupCliTBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type setupCliTFixture struct {
	root           string
	home           string
	gatewayHome    string
	stateDir       string
	project        string
	executable     string
	userSettings   string
	localSettings  string
	sharedSettings string
	cacheRegistry  string
	proxyBin       string
	servingMarker  string
	stopMarker     string
	env            map[string]string
	jsonMode       bool
	log            setupCliTBuffer
	output         setupCliTBuffer
	errs           setupCliTBuffer
}

func setupCliTNewFixture(t *testing.T) *setupCliTFixture {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(root, "home")
	gatewayHome := filepath.Join(home, ".claude", "model-gateway")
	project := filepath.Join(root, "project")
	executable := filepath.Join(root, "source", "model-gateway")
	setupCliTWriteFile(t, executable, "#!/bin/sh\necho "+setupCliTVersion+"\n", 0o700)
	setupCliTMkdir(t, home, 0o700)
	setupCliTMkdir(t, project, 0o700)

	f := &setupCliTFixture{
		root:           root,
		home:           home,
		gatewayHome:    gatewayHome,
		stateDir:       gatewayHome,
		project:        project,
		executable:     executable,
		userSettings:   filepath.Join(home, ".claude", "settings.json"),
		localSettings:  filepath.Join(project, ".claude", "settings.local.json"),
		sharedSettings: filepath.Join(project, ".claude", "settings.json"),
		cacheRegistry:  filepath.Join(home, ".claude", "plugins", "installed_plugins.json"),
		proxyBin:       filepath.Join(gatewayHome, "bin", "claude-code-proxy"),
		servingMarker:  filepath.Join(gatewayHome, "proxy-serving-version.txt"),
		stopMarker:     filepath.Join(gatewayHome, "intentionally-stopped.json"),
		env: map[string]string{
			"HOME":        home,
			"USERPROFILE": home,
		},
	}
	return f
}

func setupCliTMkdir(t *testing.T, dir string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(dir, mode); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
}

func setupCliTWriteFile(t *testing.T, path, content string, mode os.FileMode) {
	t.Helper()
	setupCliTMkdir(t, filepath.Dir(path), 0o700)
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func setupCliTShellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\"'\"'") + "'"
}

func (f *setupCliTFixture) writeProxy(t *testing.T, path, versionLine string) {
	t.Helper()
	content := fmt.Sprintf(setupCliTProxyScript, setupCliTShellQuote(versionLine))
	setupCliTWriteFile(t, path, content, 0o700)
}

func (f *setupCliTFixture) writeLegacyRegistry(t *testing.T) {
	t.Helper()
	const legacy = `{"plugins":{"model-gateway@eigenwise-toolshed":[{"version":"0.52.0","scope":"user","installPath":"/installs/0.52.0"}]}}`
	setupCliTWriteFile(t, f.cacheRegistry, legacy, 0o600)
}

type setupCliTShimProc struct {
	pid        int
	port       string
	portNum    int
	reqLogPath string
	stdinW     *os.File
	done       <-chan error
	join       func() error
	triggerR   *os.File
	ackW       *os.File
}

func (p *setupCliTShimProc) reqs(t *testing.T) []string {
	t.Helper()
	raw, err := os.ReadFile(p.reqLogPath)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for line := range strings.SplitSeq(strings.TrimSpace(string(raw)), "\n") {
		if line != "" {
			out = append(out, line)
		}
	}
	return out
}

func (p *setupCliTShimProc) alive(ctx context.Context) bool {
	ok, err := procinfo.New(nil).Alive(ctx, p.pid)
	return err == nil && ok
}

func (f *setupCliTFixture) startOwnedGuardian(t *testing.T, tag, token string, cfg setupCliTShimCfg, writeRecord bool) *setupCliTShimProc {
	t.Helper()
	p, cleanup, err := f.spawnOwnedGuardian(tag, token, cfg, writeRecord)
	if cleanup != nil {
		t.Cleanup(cleanup)
	}
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func (f *setupCliTFixture) spawnOwnedGuardian(tag, token string, cfg setupCliTShimCfg, writeRecord bool) (*setupCliTShimProc, func(), error) {
	self, err := os.Executable()
	if err != nil {
		return nil, nil, err
	}
	exeDir := filepath.Join(f.root, "shim-bin")
	if err := os.MkdirAll(exeDir, 0o700); err != nil {
		return nil, nil, err
	}
	exeCopy := filepath.Join(exeDir, "model-gateway")
	if _, err := os.Stat(exeCopy); errors.Is(err, fs.ErrNotExist) {
		src, err := os.Open(self)
		if err != nil {
			return nil, nil, err
		}
		dst, err := os.OpenFile(exeCopy, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o700)
		if err != nil {
			_ = src.Close()
			return nil, nil, err
		}
		_, copyErr := io.Copy(dst, src)
		if err := errors.Join(copyErr, dst.Close(), src.Close()); err != nil {
			return nil, nil, err
		}
	}

	reqLogPath := filepath.Join(f.root, "shim-reqs-"+tag+".log")
	cfg.ReqLogPath = reqLogPath
	cfgPath := filepath.Join(f.root, "shim-cfg-"+tag+".json")
	cfgBytes, err := json.Marshal(cfg)
	if err != nil {
		return nil, nil, err
	}
	if err := os.MkdirAll(filepath.Dir(cfgPath), 0o700); err != nil {
		return nil, nil, err
	}
	if err := os.WriteFile(cfgPath, cfgBytes, 0o600); err != nil {
		return nil, nil, err
	}

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		return nil, nil, err
	}
	reportR, reportW, err := os.Pipe()
	if err != nil {
		_, _ = stdinR.Close(), stdinW.Close()
		return nil, nil, err
	}
	extraFiles := []*os.File{reportW}
	var triggerR, triggerW, ackR, ackW *os.File
	if cfg.HoldBefore404 || cfg.HoldBeforeDrainReply {
		triggerR, triggerW, err = os.Pipe()
		if err != nil {
			_ = errors.Join(stdinR.Close(), stdinW.Close(), reportR.Close(), reportW.Close())
			return nil, nil, err
		}
		ackR, ackW, err = os.Pipe()
		if err != nil {
			_ = errors.Join(stdinR.Close(), stdinW.Close(), reportR.Close(), reportW.Close(), triggerR.Close(), triggerW.Close())
			return nil, nil, err
		}
		extraFiles = append(extraFiles, triggerW, ackR)
	}

	var outBuf setupCliTBuffer
	cmd := &exec.Cmd{
		Path:       exeCopy,
		Args:       []string{exeCopy, "serve-shim"},
		Dir:        f.root,
		WaitDelay:  5 * time.Second,
		Stdin:      stdinR,
		Stdout:     &outBuf,
		Stderr:     &outBuf,
		ExtraFiles: extraFiles,
	}
	env := gatewaytest.NewEnv(f.root, nil, nil, map[string]string{
		"CODEX_GATEWAY_USAGE_ENDPOINT": "0",
		"SETUP_TEST_SHIM_CFG":          cfgPath,
	})
	done := make(chan error, 1)
	go func() {
		err := env.RunFixtureWithin(cmd, 25*time.Second)
		_ = reportW.Close()
		if triggerW != nil {
			_ = triggerW.Close()
		}
		if ackR != nil {
			_ = ackR.Close()
		}
		done <- err
	}()
	join := sync.OnceValue(func() error { return <-done })
	cleanup := func() {
		_ = stdinW.Close()
		if ackW != nil {
			_ = ackW.Close()
		}
		_ = join()
		_ = stdinR.Close()
		_ = reportR.Close()
		if triggerR != nil {
			_ = triggerR.Close()
		}
	}

	if err := reportR.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		cleanup()
		return nil, nil, err
	}
	line, err := bufio.NewReader(reportR).ReadString('\n')
	if err != nil {
		_ = stdinW.Close()
		cleanup()
		return nil, nil, fmt.Errorf("serve-shim fixture (%s) did not report port: %w; out=%s", tag, err, outBuf.String())
	}
	fields := strings.Fields(line)
	if len(fields) != 2 {
		cleanup()
		return nil, nil, fmt.Errorf("serve-shim fixture reported %q", line)
	}
	pid, err := strconv.Atoi(fields[0])
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	portNum, err := strconv.Atoi(fields[1])
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	if writeRecord {
		if err := f.writeOwnedRecordErr(pid, portNum, token); err != nil {
			cleanup()
			return nil, nil, err
		}
	}
	return &setupCliTShimProc{
		pid:        pid,
		port:       fields[1],
		portNum:    portNum,
		reqLogPath: reqLogPath,
		stdinW:     stdinW,
		done:       done,
		join:       join,
		triggerR:   triggerR,
		ackW:       ackW,
	}, cleanup, nil
}

func (f *setupCliTFixture) writeOwnedRecordErr(pid, portNum int, token string) error {
	if err := os.MkdirAll(f.stateDir, 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(f.stateDir, "control-token"), []byte(token+"\n"), 0o600); err != nil {
		return err
	}
	id, err := procinfo.New(nil).Identity(context.Background(), pid)
	if err != nil {
		return fmt.Errorf("probe serve-shim identity (%d): %w", pid, err)
	}
	rec := procinfo.Record{
		Role:       "supervisor",
		PID:        id.PID,
		StartedAt:  procinfo.LegacyStart(id.Birth),
		Command:    strings.Join(id.Argv, " "),
		Port:       uint16(portNum),
		StateRoot:  f.stateDir,
		Generation: "gen-1",
		StartToken: id.StartToken,
		Version:    setupCliTVersion,
		Image: procinfo.Image{
			Path:   id.Image.Path,
			Device: id.Image.Device,
			Inode:  id.Image.Inode,
		},
	}
	wire, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(f.stateDir, "guardian.pid.json"), append(wire, '\n'), 0o600); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(f.stateDir, "guardian.pid"), fmt.Appendf(nil, "%d\n", id.PID), 0o600)
}

func (f *setupCliTFixture) startDecoyNodeListener(t *testing.T, tag, scriptArg string) *setupCliTShimProc {
	t.Helper()
	reqLogPath := filepath.Join(f.root, "decoy-reqs-"+tag+".log")
	env := gatewaytest.NewEnv(f.root, nil, nil, nil)
	cmd, err := env.HelperCommand(t, "decoy-node", reqLogPath, scriptArg)
	if err != nil {
		t.Fatal(err)
	}
	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	reportR, reportW, err := os.Pipe()
	if err != nil {
		_, _ = stdinR.Close(), stdinW.Close()
		t.Fatal(err)
	}
	var outBuf setupCliTBuffer
	cmd.Stdin = stdinR
	cmd.Stdout = &outBuf
	cmd.Stderr = &outBuf
	cmd.ExtraFiles = []*os.File{reportW}
	done := make(chan error, 1)
	go func() {
		err := env.RunFixtureWithin(cmd, 25*time.Second)
		_ = reportW.Close()
		done <- err
	}()
	join := sync.OnceValue(func() error { return <-done })
	t.Cleanup(func() {
		_ = stdinW.Close()
		_ = join()
		_ = stdinR.Close()
		_ = reportR.Close()
	})
	if err := reportR.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(reportR).ReadString('\n')
	if err != nil {
		_ = stdinW.Close()
		t.Fatalf("decoy-node (%s) did not report: %v; run=%v; out=%s", tag, err, join(), outBuf.String())
	}
	fields := strings.Fields(line)
	if len(fields) != 2 {
		t.Fatalf("decoy-node reported %q", line)
	}
	pid, err := strconv.Atoi(fields[0])
	if err != nil {
		t.Fatal(err)
	}
	portNum, err := strconv.Atoi(fields[1])
	if err != nil {
		t.Fatal(err)
	}
	return &setupCliTShimProc{
		pid:        pid,
		port:       fields[1],
		portNum:    portNum,
		reqLogPath: reqLogPath,
		stdinW:     stdinW,
		done:       done,
		join:       join,
	}
}

func (f *setupCliTFixture) call() cmdctx.Call {
	lookup := func(name string) (string, bool) {
		v, ok := f.env[name]
		return v, ok
	}
	environ := make([]string, 0, len(f.env))
	for _, k := range slices.Sorted(maps.Keys(f.env)) {
		environ = append(environ, k+"="+f.env[k])
	}
	streams := argscan.Streams{Log: &f.log, Output: &f.output, Error: &f.errs}
	if f.jsonMode {
		streams.Log = &f.errs
	}
	return cmdctx.Call{
		Paths:      paths.New(lookup, func() (string, error) { return f.home, nil }, func() (string, error) { return f.project, nil }),
		Lookup:     lookup,
		Environ:    func() []string { return slices.Clone(environ) },
		Executable: func() (string, error) { return f.executable, nil },
		Version:    func() string { return setupCliTVersion },
		Cwd:        func() (string, error) { return f.project, nil },
		Streams:    streams,
	}
}

func setupCliTDefaultSnapshot() statuscore.Snapshot {
	return statuscore.Snapshot{
		Shim: shimstate.Shim{State: shimstate.Stopped},
		Codex: readiness.CodexReadiness{
			Ready: true,
			State: "ready",
			Checks: &readiness.CodexChecks{
				ProxyBinary: true,
				ProxyModels: true,
				CodexAuth:   true,
				ShimRunning: true,
			},
		},
	}
}

func setupCliTRun(t *testing.T, ctx context.Context, call cmdctx.Call, preserve bool) (int, bool) {
	t.Helper()
	var code int
	completed := false
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("setup.Run panicked: %v", r)
			}
		}()
		code = setup.Run(ctx, call, preserve)
		completed = true
	}()
	return code, completed
}

func setupCliTDefaultLifecycle(stageBinary func() string) setup.Lifecycle {
	return setup.Lifecycle{
		StageProxy: func(_ context.Context, _ release.Client, stageDir, _, _ string) (string, error) {
			out := filepath.Join(stageDir, "claude-code-proxy")
			data, err := os.ReadFile(stageBinary())
			if err != nil {
				return "", err
			}
			if err := os.WriteFile(out, data, 0o700); err != nil {
				return "", err
			}
			return out, nil
		},
		Start: func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
			return launch.Outcome{OK: true}, nil
		},
		ReadStatus: func(context.Context, cmdctx.Call) (statuscore.Snapshot, error) {
			return setupCliTDefaultSnapshot(), nil
		},
		PrintStatus: func(call cmdctx.Call, _ statuscore.Snapshot) error {
			_, err := io.WriteString(call.Streams.Log, "Codex readiness: ready\n")
			return err
		},
	}
}
