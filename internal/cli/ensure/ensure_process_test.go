// Copyright 2026 The claude-model-gateway Authors.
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
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/ensure"
	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/readiness"
	"github.com/zchee/claude-model-gateway/internal/shimstate"
	statuscore "github.com/zchee/claude-model-gateway/internal/status"
)

const setupCliTLegacyEndpointMsg = "Model Gateway cannot serve the legacy endpoint http://api.anthropic.com. Use an explicit env write to switch it, or env --remove to unwire."

type setupCliTEnsureFixture struct {
	root           string
	home           string
	gatewayHome    string
	stateDir       string
	project        string
	executable     string
	userSettings   string
	localSettings  string
	sharedSettings string
	registry       string
	proxyBin       string
	stopMarker     string
	pickerFile     string
	env            map[string]string
	jsonMode       bool
	stdout         bytes.Buffer
	stderr         bytes.Buffer
}

func setupCliTNewEnsureFixture(t *testing.T) *setupCliTEnsureFixture {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(root, "home")
	gatewayHome := filepath.Join(home, ".claude", "claude-model-gateway")
	project := filepath.Join(root, "project")
	exe := filepath.Join(root, "source", "model-gateway")
	setupCliTWriteFile(t, exe, "#!/bin/sh\necho 1.2.3\n", 0o700)
	if err := os.MkdirAll(home, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(project, 0o700); err != nil {
		t.Fatal(err)
	}
	return &setupCliTEnsureFixture{
		root:           root,
		home:           home,
		gatewayHome:    gatewayHome,
		stateDir:       gatewayHome,
		project:        project,
		executable:     exe,
		userSettings:   filepath.Join(home, ".claude", "settings.json"),
		localSettings:  filepath.Join(project, ".claude", "settings.local.json"),
		sharedSettings: filepath.Join(project, ".claude", "settings.json"),
		registry:       filepath.Join(home, ".claude", "plugins", "installed_plugins.json"),
		proxyBin:       filepath.Join(gatewayHome, "bin", "claude-code-proxy"),
		stopMarker:     filepath.Join(gatewayHome, "intentionally-stopped.json"),
		pickerFile:     filepath.Join(gatewayHome, "picker-guard.json"),
		env:            map[string]string{"HOME": home, "USERPROFILE": home},
	}
}

func setupCliTWriteFile(t *testing.T, path, content string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
}

func (f *setupCliTEnsureFixture) call() cmdctx.Call {
	lookup := func(k string) (string, bool) {
		v, ok := f.env[k]
		return v, ok
	}
	streams := argscan.Streams{Log: &f.stdout, Output: &f.stdout, Error: &f.stderr}
	if f.jsonMode {
		streams.Log = &f.stderr
	}
	return cmdctx.Call{
		Paths:      paths.New(lookup, func() (string, error) { return f.home, nil }, func() (string, error) { return f.project, nil }),
		Lookup:     lookup,
		Environ:    func() []string { return nil },
		Executable: func() (string, error) { return f.executable, nil },
		Version:    func() string { return "1.2.3" },
		Cwd:        func() (string, error) { return f.project, nil },
		Streams:    streams,
	}
}

func setupCliTBaseLifecycle() ensure.Lifecycle {
	return ensure.Lifecycle{
		Start: func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
			return launch.Outcome{OK: true}, nil
		},
		ProbeVersion:   func(context.Context, string, []string) (string, error) { return "0.2.0", nil },
		RunPickerGuard: func(context.Context, cmdctx.Call) error { return nil },
		ReadStatus: func(context.Context, cmdctx.Call) (statuscore.Snapshot, error) {
			return statuscore.Snapshot{
				Shim:  shimstate.Shim{State: shimstate.Stopped},
				Codex: readiness.CodexReadiness{Ready: true, State: "ready"},
			}, nil
		},
	}
}

func TestEnsureWrapperBeforeBuffer(t *testing.T) {
	tests := map[string]struct {
		quiet       bool
		disabled    bool
		holdLock    bool
		stopped     bool
		wantCode    int
		wantErrLine string
	}{
		"success: explicit false for model-gateway plugin exits zero before checking busy lock (quiet)": {
			quiet:       true,
			disabled:    true,
			holdLock:    true,
			wantCode:    0,
			wantErrLine: "Model Gateway recovery is explicitly disabled; re-enable model-gateway@claude-model-gateway in enabledPlugins or unwire with env --remove.\n",
		},
		"error: busy lifecycle lock emits timeout diagnostic to stderr with empty stdout (quiet)": {
			quiet:       true,
			holdLock:    true,
			wantCode:    1,
			wantErrLine: "model-gateway: gateway lifecycle is busy or ownership is unknown (",
		},
		"success: intentional stop marker preserves marker and exits zero with empty stdout": {
			quiet:       true,
			stopped:     true,
			wantCode:    0,
			wantErrLine: "model-gateway is intentionally stopped; run start to resume.\n",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewEnsureFixture(t)
			if tt.disabled {
				setupCliTWriteFile(t, f.localSettings, `{"enabledPlugins":{"model-gateway@claude-model-gateway":false}}`+"\n", 0o600)
			}
			if tt.stopped {
				setupCliTWriteFile(t, f.stopMarker, `{"stoppedAt":"2026-12-01T00:00:00Z"}`+"\n", 0o600)
			}
			if tt.holdLock {
				lock := lifecycle.Lock{StateDir: f.stateDir, PID: os.Getpid()}
				release, err := lock.Acquire(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				defer release()
			}
			var started atomic.Bool
			lc := setupCliTBaseLifecycle()
			lc.Start = func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
				started.Store(true)
				return launch.Outcome{OK: true}, nil
			}
			if tt.holdLock && !tt.disabled {
				lc.LockTimeout = new(time.Duration(0))
			}

			code, ok := setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), lc), f.call(), tt.quiet)
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; stderr=%q", diff, f.stderr.String())
			}
			if diff := gocmp.Diff("", f.stdout.String()); diff != "" {
				t.Errorf("stdout must be zero bytes even under --quiet (-want +got):\n%s", diff)
			}
			if !strings.HasPrefix(f.stderr.String(), tt.wantErrLine) {
				t.Errorf("stderr = %q; want prefix %q", f.stderr.String(), tt.wantErrLine)
			}
			if started.Load() {
				t.Error("wrapper refusal must not invoke Start")
			}
			if tt.stopped {
				if _, err := os.Stat(f.stopMarker); err != nil {
					t.Errorf("stop marker was unexpectedly removed: %v", err)
				}
			}
		})
	}
}

func TestEnsureQuietOutcomes(t *testing.T) {
	tests := map[string]struct {
		quiet       bool
		jsonMode    bool
		wired       bool
		missingBin  bool
		linkedProxy string
		proxyVer    string
		startOut    launch.Outcome
		startErr    error
		wantCode    int
		wantErrSub  string
		wantOutSub  string
		wantFlush   bool
		wantNoRawNL bool
	}{
		"success: linked proxy is probed before ensure starts": {
			wired: true, linkedProxy: "executable", proxyVer: "0.2.0",
			startOut: launch.Outcome{OK: true},
		},
		"error: dangling proxy link uses the missing diagnostic": {
			wired: true, linkedProxy: "dangling", wantCode: 1,
		},
		"success: dangling proxy link emits the missing notice in quiet mode": {
			wired: true, linkedProxy: "dangling", quiet: true, wantNoRawNL: true,
		},
		"error: group-writable proxy link target aborts before probe and start": {
			wired: true, linkedProxy: "group-writable", wantCode: 1,
		},
		"success: unwired completion skips picker guard and leaves picker-guard.json untouched": {
			quiet:      true,
			missingBin: false,
			proxyVer:   "0.2.0",
			startOut:   launch.Outcome{OK: true},
			wantCode:   0,
		},
		"error: wired missing binary fails plain stderr and returns 1": {
			quiet:      false,
			wired:      true,
			missingBin: true,
			wantCode:   1,
			wantErrSub: "Codex dispatch refused: claude-code-proxy is missing.",
		},
		"success: wired missing binary in quiet emits JSON and exits 0": {
			quiet:       true,
			wired:       true,
			missingBin:  true,
			wantCode:    0,
			wantOutSub:  "Codex dispatch refused: claude-code-proxy is missing.",
			wantNoRawNL: true,
		},
		"success: quiet with --json emits valid single JSON document with no raw trailing LF": {
			quiet:       true,
			jsonMode:    true,
			wired:       true,
			missingBin:  true,
			wantCode:    0,
			wantNoRawNL: true,
		},
		"error: unexpected start failure after non-empty buffer flushes JSON once and returns 1": {
			quiet:       true,
			wired:       true,
			proxyVer:    "0.2.0",
			startErr:    errors.New("supervisor launch crashed"),
			wantCode:    1,
			wantErrSub:  "supervisor launch crashed",
			wantFlush:   true,
			wantNoRawNL: true,
		},
		"success: old proxy version below 0.1.14 writes warning to direct stderr instead of quiet JSON": {
			quiet:       true,
			wired:       true,
			proxyVer:    "0.1.13",
			startOut:    launch.Outcome{OK: true},
			wantCode:    0,
			wantErrSub:  "older than 0.1.14",
			wantNoRawNL: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewEnsureFixture(t)
			f.jsonMode = tt.jsonMode
			public := "18764"
			if tt.linkedProxy != "" {
				root := os.TempDir()
				public = strconv.Itoa(gatewaytest.ReservePort(t, root))
				f.env["CODEX_GATEWAY_PORT"] = public
				f.env["CODEX_GATEWAY_PROXY_PORT"] = strconv.Itoa(gatewaytest.ReservePort(t, root))
				f.env["CODEX_GATEWAY_WORKER_PORT"] = strconv.Itoa(gatewaytest.ReservePort(t, root))
			}
			if tt.wired {
				setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:`+public+`"}}`+"\n", 0o600)
			}
			if tt.linkedProxy == "dangling" && tt.quiet {
				// Pre-register the project so the missing proxy is the only notice.
				registry, err := json.Marshal(struct {
					Projects []string `json:"projects"`
				}{Projects: []string{f.project}})
				if err != nil {
					t.Fatal(err)
				}
				setupCliTWriteFile(t, filepath.Join(f.stateDir, "wired-projects.json"), string(registry)+"\n", 0o600)
			}
			const proxyStub = "#!/bin/sh\necho "
			if tt.linkedProxy != "" {
				target := filepath.Join(f.root, "manual-proxy")
				if tt.linkedProxy != "dangling" {
					setupCliTWriteFile(t, target, proxyStub+tt.proxyVer+"\n", 0o700)
					if tt.linkedProxy == "group-writable" {
						if err := os.Chmod(target, 0o720); err != nil {
							t.Fatal(err)
						}
					}
				}
				if err := os.MkdirAll(filepath.Dir(f.proxyBin), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, f.proxyBin); err != nil {
					t.Fatal(err)
				}
			} else if !tt.missingBin {
				setupCliTWriteFile(t, f.proxyBin, proxyStub+tt.proxyVer+"\n", 0o700)
			}
			var pickerCalls atomic.Int32
			var events []string
			lc := setupCliTBaseLifecycle()
			lc.ProbeVersion = func(_ context.Context, path string, _ []string) (string, error) {
				events = append(events, "probe")
				if tt.linkedProxy == "executable" {
					got, err := os.ReadFile(path)
					if err != nil || string(got) != proxyStub+tt.proxyVer+"\n" {
						t.Errorf("probe path %q does not read the linked proxy stub: %q, %v", path, got, err)
					}
				}
				return tt.proxyVer, nil
			}
			lc.RunPickerGuard = func(context.Context, cmdctx.Call) error {
				pickerCalls.Add(1)
				return nil
			}
			lc.Start = func(_ context.Context, _ cmdctx.Call, req launch.StartRequest, _ func(string)) (launch.Outcome, error) {
				events = append(events, "start")
				if tt.linkedProxy != "" && (req.Operation != "ensure" || req.ResumeIntent || req.PreserveRunning || req.ForceRestart) {
					t.Errorf("unexpected ensure start request: %+v", req)
				}
				return tt.startOut, tt.startErr
			}

			code, ok := setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), lc), f.call(), tt.quiet)
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; stdout=%q stderr=%q", diff, f.stdout.String(), f.stderr.String())
			}
			if tt.linkedProxy != "" {
				var wantEvents []string
				wantStderr := ""
				switch tt.linkedProxy {
				case "executable":
					wantEvents = []string{"probe", "start"}
				case "group-writable":
					wantStderr = fmt.Sprintf("model-gateway: unsafe proxy binary %s\n", f.proxyBin)
				case "dangling":
					stable := filepath.Join(f.gatewayHome, "bin", "model-gateway")
					missing := fmt.Sprintf("Codex dispatch refused: claude-code-proxy is missing. Run `\"%s\" setup`, then retry. No Anthropic fallback was used.", stable)
					if tt.quiet {
						var notice struct {
							HookSpecificOutput struct {
								HookEventName     string `json:"hookEventName"`
								AdditionalContext string `json:"additionalContext"`
							} `json:"hookSpecificOutput"`
							SystemMessage string `json:"systemMessage"`
						}
						if err := json.Unmarshal(f.stdout.Bytes(), &notice); err != nil || notice.SystemMessage != missing ||
							notice.HookSpecificOutput.HookEventName != "SessionStart" || !strings.Contains(notice.HookSpecificOutput.AdditionalContext, missing) {
							t.Errorf("quiet missing-proxy notice = %q (%v); want SessionStart notice %q", f.stdout.String(), err, missing)
						}
					} else {
						wantStderr = missing + "\n"
					}
				}
				if diff := gocmp.Diff(wantEvents, events); diff != "" {
					t.Errorf("ensure calls (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(wantStderr, f.stderr.String()); diff != "" {
					t.Errorf("ensure stderr (-want +got):\n%s", diff)
				}
			}
			if !tt.wired {
				if pickerCalls.Load() != 0 {
					t.Errorf("unwired ensure invoked picker guard %d times; want 0", pickerCalls.Load())
				}
				if _, err := os.Lstat(f.pickerFile); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("unwired ensure wrote picker cache %s (err=%v)", f.pickerFile, err)
				}
			}
			if tt.wantFlush {
				raw := f.stdout.String()
				if raw == "" {
					t.Errorf("expected flushed quiet JSON before fatal exit; got empty stdout (stderr=%q)", f.stderr.String())
				} else {
					var flushed struct {
						HookSpecificOutput *struct {
							HookEventName     string `json:"hookEventName"`
							AdditionalContext string `json:"additionalContext"`
						} `json:"hookSpecificOutput"`
						SystemMessage string `json:"systemMessage"`
					}
					if err := json.Unmarshal([]byte(raw), &flushed); err != nil {
						t.Errorf("flushed stdout must be single valid JSON document (%v): %q", err, raw)
					} else if flushed.HookSpecificOutput == nil || flushed.SystemMessage == "" {
						t.Errorf("flushed quiet JSON missing buffered notice (%q)", raw)
					}
				}
			}
			if tt.wantNoRawNL && strings.HasSuffix(f.stdout.String(), "\n") {
				t.Errorf("quiet stdout has forbidden trailing LF: %q", f.stdout.String())
			}
			if tt.wantOutSub != "" && !strings.Contains(f.stdout.String(), tt.wantOutSub) {
				t.Errorf("stdout = %q; want %q", f.stdout.String(), tt.wantOutSub)
			}
			if tt.wantErrSub != "" && !strings.Contains(f.stderr.String(), tt.wantErrSub) {
				t.Errorf("stderr = %q; want %q", f.stderr.String(), tt.wantErrSub)
			}
		})
	}
}

func TestEnsureCutShortEvidence(t *testing.T) {
	tests := map[string]struct {
		started        []string
		wantAppendCall bool
	}{
		"success: cut-short wait after launching shim appends single SessionStart event": {
			started:        []string{"shim"},
			wantAppendCall: true,
		},
		"success: cut-short wait while joining another caller supervisor writes zero cut-short events": {
			started:        nil,
			wantAppendCall: false,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewEnsureFixture(t)
			setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n", 0o600)
			setupCliTWriteFile(t, f.proxyBin, "#!/bin/sh\necho 0.2.0\n", 0o700)

			var appendCalls atomic.Int32
			var startCalls atomic.Int32
			lc := setupCliTBaseLifecycle()
			lc.Start = func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
				startCalls.Add(1)
				return launch.Outcome{OK: false, StillStarting: true, WaitCutShort: true, Started: tt.started}, nil
			}
			lc.AppendCutShort = func(context.Context, string, int) error {
				appendCalls.Add(1)
				return nil
			}

			code, ok := setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), lc), f.call(), true)
			if !ok {
				return
			}
			if diff := gocmp.Diff(0, code); diff != "" {
				t.Errorf("quiet cut-short exit code (-want +got):\n%s", diff)
			}
			if startCalls.Load() != 1 {
				t.Errorf("Start called %d times; want 1", startCalls.Load())
			}
			wantAppends := int32(0)
			if tt.wantAppendCall {
				wantAppends = 1
			}
			if diff := gocmp.Diff(wantAppends, appendCalls.Load()); diff != "" {
				t.Errorf("AppendCutShort call count (-want +got):\n%s", diff)
			}
		})
	}
}

func TestEnsureLegacyEndpoint(t *testing.T) {
	tests := map[string]struct {
		quiet       bool
		shadowOnly  bool
		wantCode    int
		wantStarted bool
	}{
		"error: plain effective legacy endpoint fails without starting supervisor": {
			quiet:       false,
			wantCode:    1,
			wantStarted: false,
		},
		"success: quiet effective legacy endpoint outputs SessionStart JSON without trailing LF and skips start": {
			quiet:       true,
			wantCode:    0,
			wantStarted: false,
		},
		"success: shadowed legacy endpoint behind effective default leaves shadowed user settings intact": {
			quiet:       true,
			shadowOnly:  true,
			wantCode:    0,
			wantStarted: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewEnsureFixture(t)
			setupCliTWriteFile(t, f.proxyBin, "#!/bin/sh\necho 0.2.0\n", 0o700)
			if tt.shadowOnly {
				setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n", 0o600)
				setupCliTWriteFile(t, f.userSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com"}}`+"\n", 0o600)
			} else {
				setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com"}}`+"\n", 0o600)
			}

			var started atomic.Bool
			lc := setupCliTBaseLifecycle()
			lc.Start = func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
				started.Store(true)
				return launch.Outcome{OK: true}, nil
			}
			code, ok := setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), lc), f.call(), tt.quiet)
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; stdout=%q stderr=%q", diff, f.stdout.String(), f.stderr.String())
			}
			if diff := gocmp.Diff(tt.wantStarted, started.Load()); diff != "" {
				t.Errorf("Start invoked (-want +got):\n%s", diff)
			}
			if !tt.shadowOnly && tt.quiet {
				if strings.HasSuffix(f.stdout.String(), "\n") {
					t.Errorf("quiet legacy JSON must omit trailing LF: %q", f.stdout.String())
				}
				var doc setupCliTQuietDoc
				if err := json.Unmarshal(f.stdout.Bytes(), &doc); err != nil {
					t.Fatalf("parse quiet legacy JSON: %v", err)
				}
				if doc.HookSpecificOutput == nil || doc.HookSpecificOutput.AdditionalContext != setupCliTLegacyEndpointMsg || doc.SystemMessage != setupCliTLegacyEndpointMsg {
					t.Errorf("unexpected quiet legacy payload: %s", f.stdout.String())
				}
			}
			if tt.shadowOnly {
				got, err := os.ReadFile(f.userSettings)
				if err != nil {
					t.Fatal(err)
				}
				if !strings.Contains(string(got), "http://api.anthropic.com") {
					t.Errorf("shadowed legacy setting changed: %s", string(got))
				}
			}
		})
	}
}

func TestEnsureLegacyInstallAndURL(t *testing.T) {
	tests := map[string]struct {
		quiet   bool
		wantErr string
	}{
		"error: uncommitted legacy install refuses in plain ensure with empty stdout": {
			quiet:   false,
			wantErr: "model-gateway: legacy installation detected; keep using the Node plugin.\n",
		},
		"error: uncommitted legacy install refuses in quiet ensure with empty stdout": {
			quiet:   true,
			wantErr: "model-gateway: legacy installation detected; keep using the Node plugin.\n",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewEnsureFixture(t)
			setupCliTWriteFile(t, f.registry, `{"plugins":{"model-gateway@eigenwise-toolshed":[{"version":"0.52.0","scope":"user","installPath":"/installs/0.52.0"}]}}`, 0o600)
			var started atomic.Bool
			lc := setupCliTBaseLifecycle()
			lc.Start = func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
				started.Store(true)
				return launch.Outcome{OK: true}, nil
			}
			code, ok := setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), lc), f.call(), tt.quiet)
			if !ok {
				return
			}
			if diff := gocmp.Diff(1, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff("", f.stdout.String()); diff != "" {
				t.Errorf("stdout must be empty (-want +got):\n%s", diff)
			}
			want := tt.wantErr + fmt.Sprintf("model-gateway: cause: %q registers model-gateway@eigenwise-toolshed (scope user, install path \"/installs/0.52.0\" is missing).\n", f.registry)
			if diff := gocmp.Diff(want, f.stderr.String()); diff != "" {
				t.Errorf("stderr (-want +got):\n%s", diff)
			}
			if started.Load() {
				t.Error("legacy install must never invoke Start")
			}
		})
	}
}

func TestEnsureNoticeVersusWarning(t *testing.T) {
	tests := map[string]struct {
		quiet       bool
		staleNotice string
		repairURL   string
	}{
		"success: quiet routes stale-session notice through JSON while keeping stderr clean of it": {
			quiet:       true,
			staleNotice: "stale supervisor serving older build",
			repairURL:   "http://127.0.0.1:18764",
		},
		"success: plain emits stale-session notice to direct stderr without dropping log": {
			quiet:       false,
			staleNotice: "stale supervisor serving older build",
			repairURL:   "http://127.0.0.1:18764",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewEnsureFixture(t)
			setupCliTWriteFile(t, f.proxyBin, "#!/bin/sh\necho 0.2.0\n", 0o700)
			setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":`+`"`+tt.repairURL+`"`+`}}`+"\n", 0o600)

			lc := setupCliTBaseLifecycle()
			lc.Start = func(_ context.Context, _ cmdctx.Call, _ launch.StartRequest, notice func(string)) (launch.Outcome, error) {
				if notice != nil {
					notice(tt.staleNotice)
				}
				return launch.Outcome{OK: true}, nil
			}
			code, ok := setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), lc), f.call(), tt.quiet)
			if !ok {
				return
			}
			if diff := gocmp.Diff(0, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; stderr=%q", diff, f.stderr.String())
			}
			if tt.quiet {
				if !strings.Contains(f.stdout.String(), tt.staleNotice) {
					t.Errorf("quiet JSON missing stale notice %q: %q", tt.staleNotice, f.stdout.String())
				}
				if strings.Contains(f.stderr.String(), tt.staleNotice) {
					t.Errorf("quiet stderr unexpectedly received stale notice: %q", f.stderr.String())
				}
			} else if !strings.Contains(f.stderr.String(), tt.staleNotice) {
				t.Errorf("plain stderr missing stale notice %q: %q", tt.staleNotice, f.stderr.String())
			}
		})
	}
}
