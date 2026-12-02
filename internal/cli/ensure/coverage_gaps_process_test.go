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

package ensure_test

import (
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/ensure"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/readiness"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
	statuscore "github.com/zchee/claude-code-model-gateway/internal/status"
)

func setupCliTPortFromURL(t *testing.T, rawURL string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	_, port, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatal(err)
	}
	return port
}

func TestEnsureDiscoveryCacheQuietContext(t *testing.T) {
	gtEnv := gatewaytest.NewEnv(t.TempDir(), nil, nil, nil)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/healthz":
			_, _ = io.WriteString(w, `{"ok":true,"version":"1.2.3","models":1,"proxyRecovery":true}`)
		case "/v1/models":
			_, _ = io.WriteString(w, `{"data":[{"id":"claude-gpt-6-astra[1m]","display_name":"GPT-6 Astra"}]}`)
		default:
			http.NotFound(w, r)
		}
	})
	shimURL := gtEnv.StartUpstream(t, handler)
	proxyURL := gtEnv.StartUpstream(t, handler)
	shimPort := setupCliTPortFromURL(t, shimURL)
	proxyPort := setupCliTPortFromURL(t, proxyURL)

	f := setupCliTNewEnsureFixture(t)
	f.env["CLAUDE_CONFIG_DIR"] = filepath.Join(f.home, ".claude")
	f.env["CODEX_GATEWAY_PORT"] = shimPort
	f.env["CODEX_GATEWAY_WORKER_PORT"] = shimPort
	f.env["CODEX_GATEWAY_PROXY_PORT"] = proxyPort
	setupCliTWriteFile(t, f.proxyBin, "#!/bin/sh\necho 0.2.0\n", 0o700)
	setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":`+fmt.Sprintf("%q", shimURL)+`}}`+"\n", 0o600)

	cachePath, err := f.call().Paths.DiscoveryCachePath()
	if err != nil {
		t.Fatal(err)
	}
	if _, statErr := os.Stat(cachePath); !errors.Is(statErr, fs.ErrNotExist) {
		t.Fatalf("discovery cache must start absent, stat err=%v", statErr)
	}

	lc := setupCliTBaseLifecycle()
	code, ok := setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), lc), f.call(), false)
	if !ok {
		return
	}
	if diff := gocmp.Diff(0, code); diff != "" {
		t.Fatalf("direct ensure exit code (-want +got):\n%s; stderr=%q", diff, f.stderr.String())
	}
	if _, statErr := os.Stat(cachePath); statErr != nil {
		t.Fatalf("direct ensure must populate discovery cache %s: %v", cachePath, statErr)
	}

	f.stdout.Reset()
	f.stderr.Reset()
	code, ok = setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), lc), f.call(), true)
	if !ok {
		return
	}
	if diff := gocmp.Diff(0, code); diff != "" {
		t.Fatalf("quiet ensure exit code (-want +got):\n%s; stderr=%q", diff, f.stderr.String())
	}
	var doc setupCliTQuietDoc
	if err := json.Unmarshal(f.stdout.Bytes(), &doc); err != nil {
		t.Fatalf("quiet output must be valid JSON (%v): %q", err, f.stdout.String())
	}
	if doc.SystemMessage != "" {
		t.Errorf("healthy quiet ensure must not emit systemMessage, got %q", doc.SystemMessage)
	}
	if doc.HookSpecificOutput == nil || doc.HookSpecificOutput.HookEventName != "SessionStart" {
		t.Fatalf("missing SessionStart hookSpecificOutput: %q", f.stdout.String())
	}
	if !strings.Contains(doc.HookSpecificOutput.AdditionalContext, "discovery cache: unchanged") {
		t.Errorf("additionalContext = %q; want %q", doc.HookSpecificOutput.AdditionalContext, "discovery cache: unchanged")
	}
}

func TestEnsureWiringNoticesAndBypass(t *testing.T) {
	tests := map[string]struct {
		setup        func(t *testing.T, f *setupCliTEnsureFixture)
		codexReady   bool
		wantCode     int
		wantCombined []string
		forbidAll    []string
		wantNoSysMsg bool
	}{
		"success: forced process env bypass emits conditional advice without login prompt when authed": {
			setup: func(t *testing.T, f *setupCliTEnsureFixture) {
				setupCliTWriteFile(t, f.proxyBin, "#!/bin/sh\necho 0.2.0\n", 0o700)
				setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n", 0o600)
				f.env["ANTHROPIC_BASE_URL"] = "https://api.anthropic.com"
			},
			codexReady: true,
			wantCode:   0,
			wantCombined: []string{
				"Model Gateway is bypassed: process env ANTHROPIC_BASE_URL (<redacted>) shadows wired ",
				"A user-controlled Claude Code CLI launch can correct or unset ANTHROPIC_BASE_URL, then restart.",
				"If a host replaces it, use the supported Claude Code CLI on this wired project; Desktop routing is unsupported under forced overrides on Windows and macOS.",
				"Settings, parent, and User-scope edits cannot be promised to win.",
			},
			forbidAll: []string{
				"signed in to ChatGPT",
				"Offer to run its login",
				"Correct ANTHROPIC_BASE_URL in the launching environment",
				"env --write-project",
			},
		},
		"success: forced process env bypass omits login advice even when codex is unauthenticated": {
			setup: func(t *testing.T, f *setupCliTEnsureFixture) {
				setupCliTWriteFile(t, f.proxyBin, "#!/bin/sh\necho 0.2.0\n", 0o700)
				setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n", 0o600)
				f.env["ANTHROPIC_BASE_URL"] = "https://api.anthropic.com"
			},
			codexReady: false,
			wantCode:   0,
			wantCombined: []string{
				"A user-controlled Claude Code CLI launch can correct or unset ANTHROPIC_BASE_URL, then restart.",
				"Desktop routing is unsupported under forced overrides on Windows and macOS.",
				"Settings, parent, and User-scope edits cannot be promised to win.",
			},
			forbidAll: []string{"signed in to ChatGPT", "Offer to run its login"},
		},
		"success: matching process env gateway URL does not emit bypass or unwired notice": {
			setup: func(t *testing.T, f *setupCliTEnsureFixture) {
				setupCliTWriteFile(t, f.proxyBin, "#!/bin/sh\necho 0.2.0\n", 0o700)
				setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n", 0o600)
				setupCliTWriteFile(t, filepath.Join(f.stateDir, "wired-projects.json"), fmt.Sprintf(`{"projects":[%q]}`+"\n", f.project), 0o600)
				f.env["ANTHROPIC_BASE_URL"] = "http://127.0.0.1:18764"
			},
			codexReady:   true,
			wantCode:     0,
			wantNoSysMsg: true,
			forbidAll:    []string{"bypasses model-gateway", "not wired", "wiring is not configured", "shell-only"},
		},
		"success: project-local wiring without user settings emits no unwired notice": {
			setup: func(t *testing.T, f *setupCliTEnsureFixture) {
				setupCliTWriteFile(t, f.proxyBin, "#!/bin/sh\necho 0.2.0\n", 0o700)
				setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n", 0o600)
				setupCliTWriteFile(t, filepath.Join(f.stateDir, "wired-projects.json"), fmt.Sprintf(`{"projects":[%q]}`+"\n", f.project), 0o600)
			},
			codexReady:   true,
			wantCode:     0,
			wantNoSysMsg: true,
			forbidAll:    []string{"not wired to model-gateway", "installed but not set up"},
		},
		"success: unwired project names recorded sibling project-local wiring": {
			setup: func(t *testing.T, f *setupCliTEnsureFixture) {
				setupCliTWriteFile(t, f.proxyBin, "#!/bin/sh\necho 0.2.0\n", 0o700)
				siblingDir := filepath.Join(f.root, "sibling")
				siblingLocal := filepath.Join(siblingDir, ".claude", "settings.local.json")
				setupCliTWriteFile(t, siblingLocal, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n", 0o600)
				setupCliTWriteFile(t, filepath.Join(f.stateDir, "wired-projects.json"), fmt.Sprintf(`{"projects":[%q]}`+"\n", siblingDir), 0o600)
			},
			codexReady: true,
			wantCode:   0,
			wantCombined: []string{
				"recorded project-local wiring exists at ",
				filepath.Join("sibling", ".claude", "settings.local.json"),
				"this project's .claude/settings.local.json",
				"env --write-project",
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewEnsureFixture(t)
			tt.setup(t, f)
			lc := setupCliTBaseLifecycle()
			lc.ReadStatus = func(context.Context, cmdctx.Call) (statuscore.Snapshot, error) {
				return statuscore.Snapshot{
					Shim:  shimstate.Shim{State: shimstate.Stopped},
					Codex: readiness.CodexReadiness{Ready: tt.codexReady, State: "ready"},
				}, nil
			}

			code, ok := setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), lc), f.call(), true)
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Fatalf("exit code (-want +got):\n%s; stderr=%q", diff, f.stderr.String())
			}

			var combined string
			var doc setupCliTQuietDoc
			if raw := f.stdout.String(); raw != "" {
				if err := json.Unmarshal([]byte(raw), &doc); err != nil {
					t.Fatalf("invalid quiet JSON (%v): %q", err, raw)
				}
				if tt.wantNoSysMsg && doc.SystemMessage != "" {
					t.Errorf("systemMessage = %q; want empty", doc.SystemMessage)
				}
				if doc.HookSpecificOutput != nil {
					combined += doc.HookSpecificOutput.AdditionalContext + "\n"
				}
				combined += doc.SystemMessage
			}
			combined += "\n" + f.stderr.String()

			for _, want := range tt.wantCombined {
				if !strings.Contains(combined, want) {
					t.Errorf("output missing %q\ngot stdout=%q stderr=%q", want, f.stdout.String(), f.stderr.String())
				}
			}
			for _, forbid := range tt.forbidAll {
				if strings.Contains(combined, forbid) {
					t.Errorf("output unexpectedly contained %q\ngot stdout=%q stderr=%q", forbid, f.stdout.String(), f.stderr.String())
				}
			}
		})
	}
}

func TestEnsureUserAliasLegacyMigration(t *testing.T) {
	tests := map[string]struct {
		useAlias bool
	}{
		"success: running ensure from home preserves user-scope settings and creates no local file": {
			useAlias: false,
		},
		"success: running ensure from home symlink preserves user-scope settings and creates no local file": {
			useAlias: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewEnsureFixture(t)
			userSettings := `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com","USER_UNRELATED":"keep-user"}}` + "\n"
			setupCliTWriteFile(t, f.userSettings, userSettings, 0o600)

			projectDir := f.home
			if tt.useAlias {
				aliasDir := filepath.Join(f.root, "home-alias")
				if err := os.Symlink(f.home, aliasDir); err != nil {
					t.Fatal(err)
				}
				projectDir = aliasDir
			}
			f.project = projectDir
			f.localSettings = filepath.Join(f.home, ".claude", "settings.local.json")

			code, ok := setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), setupCliTBaseLifecycle()), f.call(), true)
			if !ok {
				return
			}
			if diff := gocmp.Diff(0, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; stderr=%q", diff, f.stderr.String())
			}
			if _, err := os.Lstat(f.localSettings); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("aliased user home migration must not create %s (err=%v)", f.localSettings, err)
			}
			gotUser, err := os.ReadFile(f.userSettings)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(gotUser), `"USER_UNRELATED":"keep-user"`) || !strings.Contains(string(gotUser), "http://api.anthropic.com") {
				t.Errorf("user settings altered unexpectedly: %s", string(gotUser))
			}
		})
	}
}

func TestEnsureServingVersionMismatchClearsPreserveRunning(t *testing.T) {
	tests := map[string]struct {
		proxyOutput      string
		servingMarker    string
		quiet            bool
		restartOK        bool
		wantRestartCall  bool
		wantPrevVersion  string
		wantPreserve     bool
		wantForceRestart bool
		wantLogSubstr    string
	}{
		"success: matching v-prefixed serving version leaves PreserveRunning false without restarting proxy": {
			proxyOutput:      "v24.11.1",
			servingMarker:    "24.11.1\n",
			quiet:            true,
			wantRestartCall:  false,
			wantPreserve:     false,
			wantForceRestart: false,
		},
		"success: absent serving marker leaves PreserveRunning false without restarting proxy": {
			proxyOutput:      "0.2.0",
			servingMarker:    "",
			quiet:            true,
			wantRestartCall:  false,
			wantPreserve:     false,
			wantForceRestart: false,
		},
		"success: differing serving version restarted under live supervisor sets PreserveRunning true": {
			proxyOutput:      "v0.2.0",
			servingMarker:    "0.1.0\n",
			quiet:            false,
			restartOK:        true,
			wantRestartCall:  true,
			wantPrevVersion:  "0.1.0",
			wantPreserve:     true,
			wantForceRestart: false,
		},
		"success: differing serving version when proxy restart fails clears PreserveRunning and logs in plain mode": {
			proxyOutput:      "0.2.0",
			servingMarker:    "0.1.0\n",
			quiet:            false,
			restartOK:        false,
			wantRestartCall:  true,
			wantPrevVersion:  "0.1.0",
			wantPreserve:     false,
			wantForceRestart: false,
			wantLogSubstr:    "proxy on disk: 0.2.0   serving: 0.1.0   restarts on next `ensure`",
		},
		"success: differing serving version when proxy restart fails suppresses plain log in quiet mode": {
			proxyOutput:      "0.2.0",
			servingMarker:    "0.1.0\n",
			quiet:            true,
			restartOK:        false,
			wantRestartCall:  true,
			wantPrevVersion:  "0.1.0",
			wantPreserve:     false,
			wantForceRestart: false,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewEnsureFixture(t)
			setupCliTWriteFile(t, f.proxyBin, "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo "+tt.proxyOutput+"; exit 0; fi\nexit 0\n", 0o700)
			setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n", 0o600)
			if tt.servingMarker != "" {
				setupCliTWriteFile(t, filepath.Join(f.stateDir, "proxy-serving-version.txt"), tt.servingMarker, 0o600)
			}

			var gotReq launch.StartRequest
			var restartCalled bool
			var gotPrevVersion string
			lc := setupCliTBaseLifecycle()
			lc.ProbeVersion = nil
			lc.RestartProxy = func(_ context.Context, _ cmdctx.Call, previousVersion string) (bool, error) {
				restartCalled = true
				gotPrevVersion = previousVersion
				return tt.restartOK, nil
			}
			lc.Start = func(_ context.Context, _ cmdctx.Call, req launch.StartRequest, _ func(string)) (launch.Outcome, error) {
				gotReq = req
				return launch.Outcome{OK: true}, nil
			}

			code, ok := setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), lc), f.call(), tt.quiet)
			if !ok {
				return
			}
			if diff := gocmp.Diff(0, code); diff != "" {
				t.Fatalf("exit code (-want +got):\n%s; stderr=%q", diff, f.stderr.String())
			}
			if diff := gocmp.Diff(tt.wantRestartCall, restartCalled); diff != "" {
				t.Errorf("RestartProxy called mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.wantPrevVersion, gotPrevVersion); diff != "" {
				t.Errorf("RestartProxy previousVersion mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.wantPreserve, gotReq.PreserveRunning); diff != "" {
				t.Errorf("StartRequest.PreserveRunning mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.wantForceRestart, gotReq.ForceRestart); diff != "" {
				t.Errorf("StartRequest.ForceRestart mismatch (-want +got):\n%s", diff)
			}
			if tt.wantLogSubstr != "" {
				if !strings.Contains(f.stdout.String(), tt.wantLogSubstr) {
					t.Errorf("plain stdout missing %q: %q", tt.wantLogSubstr, f.stdout.String())
				}
			} else if strings.Contains(f.stdout.String(), "restarts on next") || strings.Contains(f.stderr.String(), "restarts on next") {
				t.Errorf("unexpected proxy restart fallback log: stdout=%q stderr=%q", f.stdout.String(), f.stderr.String())
			}
		})
	}
}

func TestEnsureLeavesUndeletableOldProxyBackup(t *testing.T) {
	if os.Geteuid() == 0 {
		return
	}
	f := setupCliTNewEnsureFixture(t)
	setupCliTWriteFile(t, f.proxyBin, "#!/bin/sh\necho 0.2.0\n", 0o700)
	oldBackup := filepath.Join(f.stateDir, "bin", "claude-code-proxy.old-0.1.30-1")
	setupCliTWriteFile(t, oldBackup, "old proxy\n", 0o600)
	setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n", 0o600)

	binDir := filepath.Join(f.stateDir, "bin")
	if err := os.Chmod(binDir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(binDir, 0o700) })

	code, ok := setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), setupCliTBaseLifecycle()), f.call(), true)
	if !ok {
		return
	}
	if diff := gocmp.Diff(0, code); diff != "" {
		t.Fatalf("exit code (-want +got):\n%s; stderr=%q", diff, f.stderr.String())
	}
	if _, err := os.Stat(oldBackup); err != nil {
		t.Errorf("undeletable backup %s must remain for a later sweep (stat err=%v)", oldBackup, err)
	}
}

func TestEnsureUnwiredMissingProxyNotice(t *testing.T) {
	const wantSetupNotice = "model-gateway is installed but not set up. Offer to run its setup (one command; needs a ChatGPT browser sign-in) to put the user's ChatGPT/Codex models in the /model picker. See the model-gateway skill."

	tests := map[string]struct {
		quiet          bool
		siblingWiring  bool
		wantNoTrailing bool
	}{
		"success: unwired missing proxy in quiet mode emits setup notice and exits zero": {
			quiet:          true,
			wantNoTrailing: true,
		},
		"success: unwired missing proxy with sibling wiring in quiet mode still emits setup notice": {
			quiet:          true,
			siblingWiring:  true,
			wantNoTrailing: true,
		},
		"success: unwired missing proxy in plain mode emits setup notice on log stream and exits zero": {
			quiet: false,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewEnsureFixture(t)
			if tt.siblingWiring {
				siblingDir := filepath.Join(f.root, "sibling")
				setupCliTWriteFile(t, filepath.Join(siblingDir, ".claude", "settings.local.json"), `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n", 0o600)
				setupCliTWriteFile(t, filepath.Join(f.stateDir, "wired-projects.json"), fmt.Sprintf(`{"projects":[%q]}`+"\n", siblingDir), 0o600)
			}

			var startCalls int
			lc := setupCliTBaseLifecycle()
			lc.Start = func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
				startCalls++
				return launch.Outcome{OK: true}, nil
			}

			code, ok := setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), lc), f.call(), tt.quiet)
			if !ok {
				return
			}
			if diff := gocmp.Diff(0, code); diff != "" {
				t.Fatalf("exit code (-want +got):\n%s; stdout=%q stderr=%q", diff, f.stdout.String(), f.stderr.String())
			}
			if startCalls != 0 {
				t.Errorf("unwired missing proxy invoked Start %d times; want 0", startCalls)
			}
			if tt.quiet {
				raw := f.stdout.String()
				if tt.wantNoTrailing && strings.HasSuffix(raw, "\n") {
					t.Errorf("quiet stdout has forbidden trailing LF: %q", raw)
				}
				var doc setupCliTQuietDoc
				if err := json.Unmarshal([]byte(raw), &doc); err != nil {
					t.Fatalf("invalid quiet JSON (%v): %q", err, raw)
				}
				if doc.HookSpecificOutput == nil || !strings.Contains(doc.HookSpecificOutput.AdditionalContext, wantSetupNotice) {
					t.Errorf("additionalContext missing %q\ngot: %+v", wantSetupNotice, doc.HookSpecificOutput)
				}
				if !strings.Contains(doc.SystemMessage, wantSetupNotice) {
					t.Errorf("systemMessage missing %q\ngot: %q", wantSetupNotice, doc.SystemMessage)
				}
				if strings.Contains(raw, "recorded project-local wiring exists") {
					t.Errorf("unwired missing proxy unexpectedly emitted sibling wiring notice: %q", raw)
				}
				return
			}
			if !strings.Contains(f.stdout.String(), wantSetupNotice) {
				t.Errorf("plain stdout missing %q\ngot: %q", wantSetupNotice, f.stdout.String())
			}
			if diff := gocmp.Diff("", f.stderr.String()); diff != "" {
				t.Errorf("plain stderr mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
