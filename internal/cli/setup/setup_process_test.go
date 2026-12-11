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

package setup_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/setup"
	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/release"
	statuscore "github.com/zchee/claude-model-gateway/internal/status"
)

func TestSetupLegacyPreflight(t *testing.T) {
	tests := map[string]struct {
		prepare   func(t *testing.T, f *setupCliTFixture)
		wantErr   string
		exactErr  bool
		wantPass  bool
		wantNoDir bool
	}{
		"error: uncommitted legacy Node installation refuses before creating lock dir or calling release": {
			prepare: func(t *testing.T, f *setupCliTFixture) {
				f.writeLegacyRegistry(t)
			},
			wantErr:   "model-gateway: legacy installation detected; keep using the Node plugin.\n",
			exactErr:  true,
			wantNoDir: true,
		},
		"success: legacy URL alone without legacy installation passes preflight": {
			prepare: func(t *testing.T, f *setupCliTFixture) {
				f.env["ANTHROPIC_BASE_URL"] = "http://api.anthropic.com"
			},
			wantPass: true,
		},
		"error: symlinked gateway home refuses eligibility before touching directories": {
			prepare: func(t *testing.T, f *setupCliTFixture) {
				setupCliTMkdir(t, filepath.Dir(f.gatewayHome), 0o700)
				target := filepath.Join(f.root, "foreign-target")
				setupCliTMkdir(t, target, 0o700)
				if err := os.Symlink(target, f.gatewayHome); err != nil {
					t.Fatal(err)
				}
			},
			wantErr: "model-gateway: cannot verify model-gateway installation at ",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewFixture(t)
			stageSrc := filepath.Join(f.root, "stage-src-proxy")
			f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0")
			if tt.prepare != nil {
				tt.prepare(t, f)
			}

			var staged, started atomic.Bool
			lc := setupCliTDefaultLifecycle(func() string { return stageSrc })
			lc.StageProxy = func(_ context.Context, _ release.Client, stageDir, _, _ string) (string, error) {
				staged.Store(true)
				out := filepath.Join(stageDir, "claude-code-proxy")
				data, err := os.ReadFile(stageSrc)
				if err != nil {
					return "", err
				}
				return out, os.WriteFile(out, data, 0o700)
			}
			lc.Start = func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
				started.Store(true)
				return launch.Outcome{OK: true}, nil
			}

			code, ok := setupCliTRun(t, setup.WithLifecycle(t.Context(), lc), f.call(), false)
			if !ok {
				return
			}
			if tt.wantPass {
				if code != 0 {
					t.Fatalf("setup.Run() = %d; want 0; stderr=%q", code, f.errs.String())
				}
				return
			}
			if code != 1 {
				t.Errorf("setup.Run() = %d; want 1", code)
			}
			if diff := gocmp.Diff("", f.log.String()); diff != "" {
				t.Errorf("stdout log must stay empty on preflight refusal (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff("", f.output.String()); diff != "" {
				t.Errorf("stdout output must stay empty on preflight refusal (-want +got):\n%s", diff)
			}
			if tt.exactErr {
				want := tt.wantErr + fmt.Sprintf("model-gateway: cause: %q registers model-gateway@eigenwise-toolshed (scope user, install path \"/installs/0.52.0\" is missing).\n", f.cacheRegistry)
				if diff := gocmp.Diff(want, f.errs.String()); diff != "" {
					t.Errorf("stderr mismatch (-want +got):\n%s", diff)
				}
			} else if !strings.HasPrefix(f.errs.String(), tt.wantErr) {
				t.Errorf("stderr = %q; want prefix %q", f.errs.String(), tt.wantErr)
			}
			if staged.Load() || started.Load() {
				t.Errorf("refused preflight triggered side effects: staged=%t started=%t", staged.Load(), started.Load())
			}
			if tt.wantNoDir {
				if _, err := os.Lstat(filepath.Join(f.stateDir, "lifecycle.lock")); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("lifecycle.lock must not be created before preflight refusal, stat err=%v", err)
				}
			}
		})
	}
}

func TestSetupProxySwap(t *testing.T) {
	tests := map[string]struct {
		prepare       func(t *testing.T, f *setupCliTFixture, stageSrc string)
		preserve      bool
		jsonMode      bool
		wantCode      int
		wantLogSubstr []string
		wantErrSubstr string
		checkAfter    func(t *testing.T, f *setupCliTFixture)
		linkedProxy   string
		serving       string
	}{
		"success: linked proxy bypasses release staging": {
			linkedProxy: "executable",
		},
		"success: linked proxy keeps an older serving marker without a proxy handoff": {
			linkedProxy: "executable",
			serving:     "0.8.0\n",
		},
		"success: linked proxy preserves an intentional stop during update": {
			linkedProxy: "executable",
			preserve:    true,
		},
		"error: dangling proxy link is not downloaded over": {
			linkedProxy:   "dangling",
			wantCode:      1,
			wantErrSubstr: "not a regular file",
		},
		"error: proxy link to a directory is unsafe": {
			linkedProxy:   "directory",
			wantCode:      1,
			wantErrSubstr: "not a regular file",
		},
		"error: group-writable proxy link target is unsafe": {
			linkedProxy:   "group-writable",
			wantCode:      1,
			wantErrSubstr: "writable by group or others",
		},
		"error: non-executable proxy link target is unsafe": {
			linkedProxy:   "non-executable",
			wantCode:      1,
			wantErrSubstr: "not executable",
		},
		"error: proxy link back into gateway state is unsafe": {
			linkedProxy:   "in-state",
			wantCode:      1,
			wantErrSubstr: "symlink target is inside the gateway state directory",
		},
		"success: compares first semver triple and creates old backup + cleans staging dir": {
			prepare: func(t *testing.T, f *setupCliTFixture, stageSrc string) {
				f.writeProxy(t, f.proxyBin, "claude-code-proxy 0.8.1 (dirty)")
				f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0-rc1")
			},
			wantCode:      0,
			wantLogSubstr: []string{"Codex readiness: ready"},
			checkAfter: func(t *testing.T, f *setupCliTFixture) {
				entries, err := os.ReadDir(filepath.Join(f.stateDir, "bin"))
				if err != nil {
					t.Fatal(err)
				}
				var sawBackup, sawStage bool
				for _, e := range entries {
					if strings.HasPrefix(e.Name(), "claude-code-proxy.old-0.8.1-") {
						sawBackup = true
					}
					if strings.HasPrefix(e.Name(), "stage-") {
						sawStage = true
					}
				}
				if !sawBackup {
					t.Error("expected claude-code-proxy.old-0.8.1-<ms> backup after swap")
				}
				if sawStage {
					t.Error("staging directory must be cleaned up on return")
				}
			},
		},
		"success: identical disk version and absent serving mismatch keeps authenticated proxy": {
			prepare: func(t *testing.T, f *setupCliTFixture, stageSrc string) {
				f.writeProxy(t, f.proxyBin, "claude-code-proxy 0.9.0+build1")
				f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0+build2")
			},
			wantCode:      0,
			wantLogSubstr: []string{"model-gateway: proxy unchanged; keeping its authenticated process running."},
			checkAfter: func(t *testing.T, f *setupCliTFixture) {
				entries, err := os.ReadDir(filepath.Join(f.stateDir, "bin"))
				if err != nil {
					t.Fatal(err)
				}
				for _, e := range entries {
					if strings.HasPrefix(e.Name(), "claude-code-proxy.old-") {
						t.Errorf("unchanged proxy should not create backup %q", e.Name())
					}
				}
			},
		},
		"success: retry when disk matches stage but serving marker differs triggers handoff without re-linking": {
			prepare: func(t *testing.T, f *setupCliTFixture, stageSrc string) {
				f.writeProxy(t, f.proxyBin, "claude-code-proxy 0.9.0")
				f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0")
				setupCliTWriteFile(t, f.servingMarker, "0.8.0\n", 0o600)
			},
			wantCode: 0,
			checkAfter: func(t *testing.T, f *setupCliTFixture) {
				entries, err := os.ReadDir(filepath.Join(f.stateDir, "bin"))
				if err != nil {
					t.Fatal(err)
				}
				for _, e := range entries {
					if strings.HasPrefix(e.Name(), "claude-code-proxy.old-") {
						t.Errorf("retry handoff must not create duplicate backup %q", e.Name())
					}
				}
				if strings.Contains(f.log.String(), "keeping its authenticated process running") {
					t.Errorf("differing serving marker must not report proxy unchanged: %q", f.log.String())
				}
			},
		},
		"error: unsafe existing world-writable proxy refuses before swap": {
			prepare: func(t *testing.T, f *setupCliTFixture, stageSrc string) {
				f.writeProxy(t, f.proxyBin, "claude-code-proxy 0.8.0")
				if err := os.Chmod(f.proxyBin, 0o777); err != nil {
					t.Fatal(err)
				}
				f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0")
			},
			wantCode: 1,
		},
		"success: --json routes setup logs to stderr leaving stdout empty": {
			prepare: func(t *testing.T, f *setupCliTFixture, stageSrc string) {
				f.writeProxy(t, f.proxyBin, "claude-code-proxy 0.9.0")
				f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0")
			},
			jsonMode: true,
			wantCode: 0,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewFixture(t)
			f.jsonMode = tt.jsonMode
			stageSrc := filepath.Join(f.root, "stage-src-proxy")
			if tt.prepare != nil {
				tt.prepare(t, f, stageSrc)
			}
			lc := setupCliTDefaultLifecycle(func() string { return stageSrc })
			var checkLink func()
			if tt.linkedProxy != "" {
				checkLink = setupCliTLinkedProxy(t, f, tt.linkedProxy, tt.serving, tt.preserve)
				f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0")
				stage, start, status := lc.StageProxy, lc.Start, lc.ReadStatus
				lc.StageProxy = func(ctx context.Context, client release.Client, dir, goos, goarch string) (string, error) {
					t.Errorf("setup staged a release for a proxy link in %s", dir)
					return stage(ctx, client, dir, goos, goarch)
				}
				var calls []string
				lc.Start = func(ctx context.Context, call cmdctx.Call, req launch.StartRequest, notice func(string)) (launch.Outcome, error) {
					calls = append(calls, "start")
					if req.Operation != "setup" || !req.ResumeIntent || req.PreserveRunning {
						t.Errorf("unexpected setup start request: %+v", req)
					}
					return start(ctx, call, req, notice)
				}
				lc.ReadStatus = func(ctx context.Context, call cmdctx.Call) (statuscore.Snapshot, error) {
					calls = append(calls, "status")
					return status(ctx, call)
				}
				t.Cleanup(func() {
					var want []string
					if tt.wantCode == 0 && !tt.preserve {
						want = []string{"start", "status"}
					}
					if diff := gocmp.Diff(want, calls); diff != "" {
						t.Errorf("setup continuation (-want +got):\n%s", diff)
					}
				})
			}
			code, ok := setupCliTRun(t, setup.WithLifecycle(t.Context(), lc), f.call(), tt.preserve)
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; log=%q err=%q", diff, f.log.String(), f.errs.String())
			}
			if checkLink != nil {
				checkLink()
				wantErr := ""
				if tt.wantErrSubstr != "" {
					wantErr = fmt.Sprintf("model-gateway: unsafe proxy binary %s: %s\n", f.proxyBin, tt.wantErrSubstr)
				}
				if diff := gocmp.Diff(wantErr, f.errs.String()); diff != "" {
					t.Errorf("setup stderr (-want +got):\n%s", diff)
				}
			}
			if tt.jsonMode && f.log.String() != "" {
				t.Errorf("--json mode wrote to stdout: %q", f.log.String())
			}
			for _, sub := range tt.wantLogSubstr {
				target := f.log.String()
				if tt.jsonMode {
					target = f.errs.String()
				}
				if !strings.Contains(target, sub) {
					t.Errorf("log %q missing substring %q", target, sub)
				}
			}
			if tt.wantErrSubstr != "" && !strings.Contains(f.errs.String(), tt.wantErrSubstr) {
				t.Errorf("stderr %q missing %q", f.errs.String(), tt.wantErrSubstr)
			}
			if tt.checkAfter != nil {
				tt.checkAfter(t, f)
			}
		})
	}
}

// setupCliTLinkedProxy installs a proxy link under the unanchored state override and returns its postconditions.
func setupCliTLinkedProxy(t *testing.T, f *setupCliTFixture, kind, serving string, stopped bool) func() {
	t.Helper()
	f.stateDir = filepath.Join(f.root, "independent-state")
	f.env["MODEL_GATEWAY_STATE_DIR"] = f.stateDir
	bin := filepath.Join(f.stateDir, "bin")
	f.proxyBin = filepath.Join(bin, "claude-code-proxy")
	f.servingMarker = filepath.Join(f.stateDir, "proxy-serving-version.txt")
	f.stopMarker = filepath.Join(f.stateDir, "intentionally-stopped.json")
	setupCliTMkdir(t, bin, 0o700)

	target := filepath.Join(f.root, `cargo "proxy"`)
	if kind == "in-state" {
		target = filepath.Join(f.stateDir, "local-proxy")
	}
	var targetBytes []byte
	switch kind {
	case "dangling":
	case "directory":
		setupCliTMkdir(t, target, 0o700)
	default:
		f.writeProxy(t, target, "claude-code-proxy 0.9.0")
		mode := os.FileMode(0o700)
		switch kind {
		case "group-writable":
			mode = 0o720
		case "non-executable":
			mode = 0o600
		}
		if err := os.Chmod(target, mode); err != nil {
			t.Fatal(err)
		}
		var err error
		targetBytes, err = os.ReadFile(target)
		if err != nil {
			t.Fatal(err)
		}
	}
	link := target
	if kind == "executable" && serving == "" && !stopped {
		// The preservation line must name the final target, not the first hop.
		alias := filepath.Join(f.root, "cargo-proxy-alias")
		if err := os.Symlink(filepath.Base(target), alias); err != nil {
			t.Fatal(err)
		}
		var err error
		link, err = filepath.Rel(bin, alias)
		if err != nil {
			t.Fatal(err)
		}
	}
	if kind == "in-state" {
		// Only the final target is inside state, not the intermediate link.
		link = filepath.Join(f.root, "manual-proxy-alias")
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(link, f.proxyBin); err != nil {
		t.Fatal(err)
	}
	before, err := os.Lstat(f.proxyBin)
	if err != nil {
		t.Fatal(err)
	}

	const stopBytes = "{}\n"
	var markerBefore os.FileInfo
	if serving != "" {
		setupCliTWriteFile(t, f.servingMarker, serving, 0o600)
		markerBefore, err = os.Lstat(f.servingMarker)
		if err != nil {
			t.Fatal(err)
		}
		// Neither listener belongs to setup. An erroneous owner check or guardian handoff would refuse.
		env := gatewaytest.NewEnv(f.root, nil, nil, nil)
		for _, key := range []string{"CODEX_GATEWAY_PROXY_PORT", "CODEX_GATEWAY_PORT"} {
			url := env.StartUpstream(t, http.NotFoundHandler())
			port, ok := strings.CutPrefix(url, "http://127.0.0.1:")
			if !ok {
				t.Fatalf("unexpected fixture listener URL %q", url)
			}
			f.env[key] = port
		}
	}
	if stopped {
		setupCliTWriteFile(t, f.stopMarker, stopBytes, 0o600)
	}

	return func() {
		t.Helper()
		after, err := os.Lstat(f.proxyBin)
		if err != nil || !os.SameFile(before, after) {
			t.Errorf("proxy link entry changed: %v, %v", after, err)
		}
		if got, err := os.Readlink(f.proxyBin); err != nil || got != link {
			t.Errorf("proxy link = (%q, %v); want %q", got, err, link)
		}
		if targetBytes != nil {
			got, err := os.ReadFile(target)
			if diff := gocmp.Diff(targetBytes, got); err != nil || diff != "" {
				t.Errorf("proxy target changed: %v (-want +got):\n%s", err, diff)
			}
		}
		entries, err := os.ReadDir(bin)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), "stage-") || strings.HasPrefix(entry.Name(), "claude-code-proxy.old-") {
				t.Errorf("unexpected proxy stage or backup %q", entry.Name())
			}
		}
		markerAfter, err := os.Lstat(f.servingMarker)
		if markerBefore == nil {
			if !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("setup created serving marker: %v, %v", markerAfter, err)
			}
		} else {
			got, readErr := os.ReadFile(f.servingMarker)
			if err != nil || !os.SameFile(markerBefore, markerAfter) || !markerBefore.ModTime().Equal(markerAfter.ModTime()) || readErr != nil || string(got) != serving {
				t.Errorf("setup changed serving marker: %q, %v, %v", got, err, readErr)
			}
		}
		log := f.log.String()
		if strings.Contains(log, "model-gateway: installed:") {
			t.Errorf("setup reported a proxy install: %q", log)
		}
		if kind != "executable" {
			return
		}
		const prefix = "model-gateway: proxy is a symlink to "
		wantLine := prefix + fmt.Sprintf("%q; leaving it unchanged.", target)
		var lines []string
		for line := range strings.SplitSeq(log, "\n") {
			if strings.HasPrefix(line, prefix) {
				lines = append(lines, line)
			}
		}
		if diff := gocmp.Diff([]string{wantLine}, lines); diff != "" {
			t.Errorf("setup proxy preservation lines (-want +got):\n%s", diff)
		}
		if stopped {
			if got, err := os.ReadFile(f.stopMarker); err != nil || string(got) != stopBytes {
				t.Errorf("stop marker = (%q, %v); want %q", got, err, stopBytes)
			}
			if _, err := os.Lstat(f.localSettings); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("preserve-wiring touched project settings: %v", err)
			}
		} else if _, err := os.Stat(f.localSettings); err != nil {
			t.Errorf("setup did not wire the project: %v", err)
		}
	}
}

func TestSetupMaintenanceStopped(t *testing.T) {
	tests := map[string]struct {
		stopped       bool
		preserve      bool
		wantCode      int
		wantStart     bool
		wantLogSubstr string
		wantProject   bool
	}{
		"success: --preserve-wiring with stop marker skips start, skips cwd wiring, preserves marker": {
			stopped:       true,
			preserve:      true,
			wantCode:      0,
			wantStart:     false,
			wantLogSubstr: "Model Gateway updated; intentional stop preserved. Run start to resume.\n",
			wantProject:   false,
		},
		"success: --preserve-wiring without stop marker calls Start with ResumeIntent=false and never wires cwd": {
			stopped:       false,
			preserve:      true,
			wantCode:      0,
			wantStart:     true,
			wantLogSubstr: "update leaves wiring as recorded and never wires the directory it runs from",
			wantProject:   false,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewFixture(t)
			stageSrc := filepath.Join(f.root, "stage-src-proxy")
			f.writeProxy(t, f.proxyBin, "claude-code-proxy 0.9.0")
			f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0")
			if tt.stopped {
				setupCliTWriteFile(t, f.stopMarker, `{"stoppedAt":"2026-12-01T00:00:00Z"}`+"\n", 0o600)
			}

			var gotStartCalled atomic.Bool
			var gotResumeIntent atomic.Bool
			lc := setupCliTDefaultLifecycle(func() string { return stageSrc })
			lc.Start = func(_ context.Context, _ cmdctx.Call, req launch.StartRequest, _ func(string)) (launch.Outcome, error) {
				gotStartCalled.Store(true)
				gotResumeIntent.Store(req.ResumeIntent)
				if req.Operation != "setup" {
					t.Errorf("StartRequest.Operation = %q; want %q", req.Operation, "setup")
				}
				return launch.Outcome{OK: true}, nil
			}

			code, ok := setupCliTRun(t, setup.WithLifecycle(t.Context(), lc), f.call(), tt.preserve)
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; stderr=%q", diff, f.errs.String())
			}
			if diff := gocmp.Diff(tt.wantStart, gotStartCalled.Load()); diff != "" {
				t.Errorf("Start called mismatch (-want +got):\n%s", diff)
			}
			if gotResumeIntent.Load() {
				t.Error("preserveWiring must never set ResumeIntent=true")
			}
			if !strings.Contains(f.log.String(), tt.wantLogSubstr) {
				t.Errorf("log = %q; want substring %q", f.log.String(), tt.wantLogSubstr)
			}
			_, err := os.Lstat(f.localSettings)
			if !tt.wantProject && !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("preserveWiring unexpectedly touched %s (err=%v)", f.localSettings, err)
			}
			if tt.stopped {
				if _, err := os.Stat(f.stopMarker); err != nil {
					t.Errorf("intentional stop marker must remain preserved, stat err=%v", err)
				}
			}
		})
	}
}

func TestSetupAutomaticWiring(t *testing.T) {
	tests := map[string]struct {
		prepare       func(t *testing.T, f *setupCliTFixture)
		outcome       launch.Outcome
		snapshot      statuscore.Snapshot
		wantCode      int
		wantLogSubstr []string
		checkAfter    func(t *testing.T, f *setupCliTFixture)
	}{
		"success: absent wiring publishes stable launcher and writes project settings.local.json": {
			outcome:       launch.Outcome{OK: true},
			snapshot:      setupCliTDefaultSnapshot(),
			wantCode:      0,
			wantLogSubstr: []string{"written to ", "Restart Claude Code"},
			checkAfter: func(t *testing.T, f *setupCliTFixture) {
				if _, err := os.Stat(filepath.Join(filepath.Dir(f.gatewayHome), "model-gateway", "model-gateway.js")); err != nil {
					t.Errorf("expected published command launcher, stat err=%v", err)
				}
				if _, err := os.Stat(f.localSettings); err != nil {
					t.Errorf("expected project wiring created at %s, err=%v", f.localSettings, err)
				}
			},
		},
		"success: effective legacy endpoint stays untouched without switching mode": {
			prepare: func(t *testing.T, f *setupCliTFixture) {
				setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com"}}`+"\n", 0o600)
			},
			outcome:       launch.Outcome{OK: true},
			snapshot:      setupCliTDefaultSnapshot(),
			wantCode:      0,
			wantLogSubstr: []string{"model-gateway: legacy endpoint left unchanged; use an explicit env write to switch it."},
			checkAfter: func(t *testing.T, f *setupCliTFixture) {
				got, err := os.ReadFile(f.localSettings)
				if err != nil {
					t.Fatal(err)
				}
				if !strings.Contains(string(got), "http://api.anthropic.com") {
					t.Errorf("legacy URL in %s was unexpectedly replaced: %s", f.localSettings, string(got))
				}
			},
		},
		"success: foreign effective endpoint stays untouched": {
			prepare: func(t *testing.T, f *setupCliTFixture) {
				setupCliTWriteFile(t, f.userSettings, `{"env":{"ANTHROPIC_BASE_URL":"https://foreign.example"}}`+"\n", 0o600)
			},
			outcome:       launch.Outcome{OK: true},
			snapshot:      setupCliTDefaultSnapshot(),
			wantCode:      0,
			wantLogSubstr: []string{"model-gateway: existing endpoint left unchanged; use an explicit env write to switch it."},
		},
		"success: process-only default endpoint emits temporary wiring warning without writing file": {
			prepare: func(t *testing.T, f *setupCliTFixture) {
				f.env["ANTHROPIC_BASE_URL"] = "http://127.0.0.1:18764"
			},
			outcome:       launch.Outcome{OK: true},
			snapshot:      setupCliTDefaultSnapshot(),
			wantCode:      0,
			wantLogSubstr: []string{"already wired through ", "which has no settings file this command can write"},
			checkAfter: func(t *testing.T, f *setupCliTFixture) {
				if _, err := os.Lstat(f.localSettings); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("process-only default must not write %s, err=%v", f.localSettings, err)
				}
			},
		},
		"success: default over shadowed legacy updates only winning default and preserves shadowed legacy": {
			prepare: func(t *testing.T, f *setupCliTFixture) {
				setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n", 0o600)
				setupCliTWriteFile(t, f.userSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com","PERSONAL":"keep"}}`+"\n", 0o600)
			},
			outcome:       launch.Outcome{OK: true},
			snapshot:      setupCliTDefaultSnapshot(),
			wantCode:      0,
			wantLogSubstr: []string{"already wired; refreshed Claude alias pins. Restart Claude Code and open /model"},
			checkAfter: func(t *testing.T, f *setupCliTFixture) {
				raw, err := os.ReadFile(f.userSettings)
				if err != nil {
					t.Fatal(err)
				}
				want := `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com","PERSONAL":"keep"}}` + "\n"
				if diff := gocmp.Diff(want, string(raw)); diff != "" {
					t.Errorf("shadowed legacy user settings altered (-want +got):\n%s", diff)
				}
			},
		},
		"success: still-starting warning exits zero without automatic wiring": {
			outcome:       launch.Outcome{OK: false, StillStarting: true, Reason: "is still starting"},
			snapshot:      setupCliTDefaultSnapshot(),
			wantCode:      0,
			wantLogSubstr: []string{"model-gateway: warning: shim supervisor is still starting; check "},
			checkAfter: func(t *testing.T, f *setupCliTFixture) {
				if _, err := os.Lstat(f.localSettings); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("still-starting branch must skip automatic wiring, stat err=%v", err)
				}
			},
		},
		"success: absent wiring preserves personal socket, pins, and cap while wiring local settings": {
			prepare: func(t *testing.T, f *setupCliTFixture) {
				setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_UNIX_SOCKET":"/tmp/personal-gateway.sock","ANTHROPIC_DEFAULT_OPUS_MODEL":"custom-opus","PERSONAL_CAP":"100"}}`+"\n", 0o600)
			},
			outcome:       launch.Outcome{OK: true},
			snapshot:      setupCliTDefaultSnapshot(),
			wantCode:      0,
			wantLogSubstr: []string{"written to ", "Restart Claude Code"},
			checkAfter: func(t *testing.T, f *setupCliTFixture) {
				raw, err := os.ReadFile(f.localSettings)
				if err != nil {
					t.Fatal(err)
				}
				got := string(raw)
				for _, keep := range []string{`"ANTHROPIC_UNIX_SOCKET":"/tmp/personal-gateway.sock"`, `"ANTHROPIC_DEFAULT_OPUS_MODEL":"custom-opus"`, `"PERSONAL_CAP":"100"`} {
					if !strings.Contains(got, keep) {
						t.Errorf("local settings dropped personal entry %s: %s", keep, got)
					}
				}
				if !strings.Contains(got, "ANTHROPIC_BASE_URL") {
					t.Errorf("local settings missing wired ANTHROPIC_BASE_URL: %s", got)
				}
			},
		},
		"success: authenticated refresh logs stale override before moved pin while wiring local settings": {
			prepare: func(t *testing.T, f *setupCliTFixture) {
				fakeClaude := filepath.Join(f.root, "bin", "fake-claude")
				script := "#!/bin/sh\nfor arg in \"$@\"; do\n  if [ \"$arg\" = \"--version\" ]; then\n    echo \"claude 2.1.0\"\n    exit 0\n  fi\ndone\nprev=\"\"\nfor arg in \"$@\"; do\n  if [ \"$prev\" = \"--model\" ]; then\n    case \"$arg\" in\n      opus) echo '{\"type\":\"system\",\"subtype\":\"init\",\"model\":\"claude-opus-5-5\"}' ;;\n      sonnet) echo '{\"type\":\"system\",\"subtype\":\"init\",\"model\":\"claude-sonnet-5-6\"}' ;;\n      fable) echo '{\"type\":\"system\",\"subtype\":\"init\",\"model\":\"claude-fable-5-1\"}' ;;\n    esac\n    exit 0\n  fi\n  prev=\"$arg\"\ndone\nexit 1\n"
				setupCliTWriteFile(t, fakeClaude, script, 0o700)
				f.env["CODEX_GATEWAY_CLAUDE_BIN"] = fakeClaude

				freshMS := time.Now().Add(-time.Minute).UnixMilli()
				detected := fmt.Sprintf(`{"cliVersion":"2.1.0","updatedAt":%d,"pins":{"opus":"claude-opus-5-5[1m]","sonnet":"claude-sonnet-5-5[1m]","fable":"claude-fable-5-1[1m]"},"detectedFor":{"opus":"2.1.0","sonnet":"2.1.0","fable":"2.1.0"}}`+"\n", freshMS)
				setupCliTWriteFile(t, filepath.Join(f.stateDir, "detected-pins.json"), detected, 0o600)
				setupCliTWriteFile(t, filepath.Join(f.stateDir, "pins.json"), `{"opus":"claude-opus-5-5[1m]"}`+"\n", 0o600)
				setupCliTWriteFile(t, filepath.Join(f.stateDir, "anthropic-models.json"), `{"data":[{"id":"claude-opus-5-6","display_name":"Claude Opus 5.6"},{"id":"claude-sonnet-5-6","display_name":"Claude Sonnet 5.6"}],"updatedAt":1}`+"\n", 0o600)
			},
			outcome:  launch.Outcome{OK: true},
			snapshot: setupCliTDefaultSnapshot(),
			wantCode: 0,
			wantLogSubstr: []string{
				"opus pinned by override to claude-opus-5-5[1m]; catalog has claude-opus-5-6[1m]; pin --opus default follows the catalog",
				"model-gateway: sonnet pin moved claude-sonnet-5-5[1m] -> claude-sonnet-5-6[1m]",
				"written to ",
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewFixture(t)
			stageSrc := filepath.Join(f.root, "stage-src-proxy")
			f.writeProxy(t, f.proxyBin, "claude-code-proxy 0.9.0")
			f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0")
			if tt.prepare != nil {
				tt.prepare(t, f)
			}
			lc := setupCliTDefaultLifecycle(func() string { return stageSrc })
			lc.Start = func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
				return tt.outcome, nil
			}
			lc.ReadStatus = func(context.Context, cmdctx.Call) (statuscore.Snapshot, error) {
				return tt.snapshot, nil
			}
			code, ok := setupCliTRun(t, setup.WithLifecycle(t.Context(), lc), f.call(), false)
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; log=%q err=%q", diff, f.log.String(), f.errs.String())
			}
			combined := f.log.String() + f.errs.String()
			for _, sub := range tt.wantLogSubstr {
				if !strings.Contains(combined, sub) {
					t.Errorf("output %q missing %q", combined, sub)
				}
			}
			if tt.checkAfter != nil {
				tt.checkAfter(t, f)
			}
		})
	}
}

func TestSetupWorkerRestartExchange(t *testing.T) {
	const testToken = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	tests := map[string]struct {
		mode              string
		shimCfg           setupCliTShimCfg
		drainTimeoutMS    string
		jsonMode          bool
		startOut          *launch.Outcome
		wantCode          int
		wantRequests      []string
		wantLogSubstr     []string
		wantErrSubstr     string
		wantErrContains   []string
		wantNoErrSubstr   string
		wantRecordRetired bool
		wantRecordKept    bool
	}{
		"success: owned listener accepting POST /restart 202 skips /drain and ignores worker port": {
			mode:          "owned",
			shimCfg:       setupCliTShimCfg{RestartStatus: http.StatusAccepted},
			wantCode:      0,
			wantRequests:  []string{"POST /restart"},
			wantLogSubstr: []string{"restarting shim without dropping its listener"},
		},
		"success: --json routes restart exchange progress to stderr while keeping stdout empty": {
			mode:          "owned",
			shimCfg:       setupCliTShimCfg{RestartStatus: http.StatusAccepted},
			jsonMode:      true,
			wantCode:      0,
			wantRequests:  []string{"POST /restart"},
			wantErrSubstr: "restarting shim without dropping its listener",
		},
		"error: LegacyNode listener on public port refuses with zero HTTP requests": {
			mode:          "legacy-node",
			wantCode:      1,
			wantRequests:  nil,
			wantErrSubstr: "model-gateway: could not restart shim supervisor:",
			wantErrContains: []string{
				"Node model-gateway of this install",
			},
		},
		"error: foreign listener on public port refuses with zero HTTP requests": {
			mode:          "foreign-node",
			wantCode:      1,
			wantRequests:  nil,
			wantErrSubstr: "model-gateway: could not restart shim supervisor:",
			wantErrContains: []string{
				"belongs to a different install root",
			},
		},
		"error: POST /restart 500 refuses without calling /drain": {
			mode:          "owned",
			shimCfg:       setupCliTShimCfg{RestartStatus: http.StatusInternalServerError},
			wantCode:      1,
			wantRequests:  []string{"POST /restart"},
			wantErrSubstr: "model-gateway: could not restart shim supervisor: restart endpoint returned 500",
		},
		"error: POST /restart transport refusal reports restart request failed without calling /drain": {
			mode:          "owned",
			shimCfg:       setupCliTShimCfg{CloseRestartConn: true},
			wantCode:      1,
			wantRequests:  []string{"POST /restart"},
			wantErrSubstr: "model-gateway: could not restart shim supervisor: restart request failed",
		},
		"success: owned 404 falls back to public /drain 202 and exits cleanly": {
			mode:           "owned",
			shimCfg:        setupCliTShimCfg{RestartStatus: http.StatusNotFound, DrainStatus: http.StatusAccepted, DrainExit: true},
			drainTimeoutMS: "5000",
			wantCode:       0,
			wantRequests:   []string{"POST /restart", "POST /drain"},
			wantLogSubstr: []string{
				"upgrading the legacy shim to a supervised listener",
				"stopped accepting new requests",
				"in-flight shim requests finished; restarting shim.",
			},
		},
		"success: owned 404 with /drain 202 timeout force-stops original guardian": {
			mode:         "owned-force-stop",
			shimCfg:      setupCliTShimCfg{RestartStatus: http.StatusNotFound, DrainStatus: http.StatusAccepted, DrainExit: false},
			wantCode:     0,
			wantRequests: []string{"POST /restart", "POST /drain"},
			wantLogSubstr: []string{
				"shim drain timed out after 1s; force-stopping it.",
			},
		},
		"success: owned 404 with /drain 500 force-stops original guardian": {
			mode:         "owned-force-stop",
			shimCfg:      setupCliTShimCfg{RestartStatus: http.StatusNotFound, DrainStatus: http.StatusInternalServerError, DrainExit: false},
			wantCode:     0,
			wantRequests: []string{"POST /restart", "POST /drain"},
			wantLogSubstr: []string{
				"could not ask the shim to drain (drain endpoint returned 500); force-stopping it.",
			},
		},
		"success: owned 404 with /drain transport failure force-stops original guardian": {
			mode:         "owned-force-stop",
			shimCfg:      setupCliTShimCfg{RestartStatus: http.StatusNotFound, CloseDrainConn: true},
			wantCode:     0,
			wantRequests: []string{"POST /restart", "POST /drain"},
			wantLogSubstr: []string{
				"could not ask the shim to drain (drain request failed); force-stopping it.",
			},
		},
		"success: owned 404 when listener closes and process exits retires record without calling /drain": {
			mode:              "owned",
			shimCfg:           setupCliTShimCfg{RestartStatus: http.StatusNotFound, CloseListenerOn404: true, ExitOn404: true},
			wantCode:          0,
			wantRequests:      []string{"POST /restart"},
			wantRecordRetired: true,
		},
		"error: owned 404 when listener closes while original process persists refuses with original PID and retains record": {
			mode:           "owned-closed-alive",
			shimCfg:        setupCliTShimCfg{RestartStatus: http.StatusNotFound, CloseListenerOn404: true, ExitOn404: false},
			wantCode:       1,
			wantRequests:   []string{"POST /restart"},
			wantErrSubstr:  "model-gateway: could not restart shim supervisor:",
			wantRecordKept: true,
		},
		"error: holder changing to a different owned guardian after 404 refuses with changed-before-drain": {
			mode:           "holder-change-404",
			shimCfg:        setupCliTShimCfg{RestartStatus: http.StatusNotFound, HoldBefore404: true},
			wantCode:       1,
			wantRequests:   []string{"POST /restart"},
			wantErrSubstr:  "shim supervisor changed before drain",
			wantRecordKept: true,
		},
		"error: live guardian closed listener and owned replacement after /drain refuses without signalling replacement": {
			mode:           "replacement-after-drain",
			shimCfg:        setupCliTShimCfg{RestartStatus: http.StatusNotFound, DrainStatus: http.StatusAccepted, HoldBeforeDrainReply: true},
			wantCode:       1,
			wantRequests:   []string{"POST /restart", "POST /drain"},
			wantErrSubstr:  "model-gateway: could not restart shim supervisor:",
			wantRecordKept: true,
		},
		"error: unprefixed Gateway.Start failure reason prints once with model-gateway prefix": {
			mode:            "owned",
			shimCfg:         setupCliTShimCfg{RestartStatus: http.StatusAccepted},
			startOut:        &launch.Outcome{OK: false, Reason: "proxy missing"},
			wantCode:        1,
			wantRequests:    []string{"POST /restart"},
			wantErrSubstr:   "model-gateway: proxy missing\n",
			wantNoErrSubstr: "model-gateway: model-gateway:",
		},
		"error: pre-prefixed Gateway.Start failure reason prints once without duplicating prefix": {
			mode:            "owned",
			shimCfg:         setupCliTShimCfg{RestartStatus: http.StatusAccepted},
			startOut:        &launch.Outcome{OK: false, Reason: "model-gateway: proxy missing"},
			wantCode:        1,
			wantRequests:    []string{"POST /restart"},
			wantErrSubstr:   "model-gateway: proxy missing\n",
			wantNoErrSubstr: "model-gateway: model-gateway:",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewFixture(t)
			f.jsonMode = tt.jsonMode
			drainTimeout := tt.drainTimeoutMS
			if drainTimeout == "" {
				drainTimeout = "200"
			}
			f.env["CODEX_GATEWAY_DRAIN_TIMEOUT_MS"] = drainTimeout

			env := gatewaytest.NewEnv(f.root, nil, nil, nil)
			var workerReqs atomic.Int32
			workerPort := env.StartUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				workerReqs.Add(1)
				http.NotFound(w, nil)
			}))
			f.env["CODEX_GATEWAY_WORKER_PORT"] = strings.TrimPrefix(workerPort, "http://127.0.0.1:")

			var primary, replacement *setupCliTShimProc
			var replMu sync.Mutex
			var replCleanup func()
			var replErr error
			var wg sync.WaitGroup

			switch tt.mode {
			case "legacy-node":
				primary = f.startDecoyNodeListener(t, "legacy", filepath.Join(filepath.Dir(f.gatewayHome), "model-gateway", "bin", "model-gateway.js"))
			case "foreign-node":
				otherInstall := filepath.Join(f.root, "other-model-gateway")
				primary = f.startDecoyNodeListener(t, "foreign", filepath.Join(otherInstall, "bin", "model-gateway.js"))
			default:
				primary = f.startOwnedGuardian(t, "primary", testToken, tt.shimCfg, true)
			}
			f.env["CODEX_GATEWAY_PORT"] = primary.port

			if tt.mode == "holder-change-404" || tt.mode == "replacement-after-drain" {
				wg.Go(func() {
					line, err := bufio.NewReader(primary.triggerR).ReadString('\n')
					if err != nil || strings.TrimSpace(line) != "1" {
						return
					}
					repl, cleanup, sErr := f.spawnOwnedGuardian("replacement", testToken, setupCliTShimCfg{
						BindPort:      primary.portNum,
						RestartStatus: http.StatusAccepted,
					}, true)
					replMu.Lock()
					replacement, replCleanup, replErr = repl, cleanup, sErr
					replMu.Unlock()
					_, _ = io.WriteString(primary.ackW, "ok\n")
					_ = primary.ackW.Close()
				})
				t.Cleanup(func() {
					_ = primary.ackW.Close()
					wg.Wait()
					replMu.Lock()
					cleanup := replCleanup
					replMu.Unlock()
					if cleanup != nil {
						cleanup()
					}
				})
			}

			stageSrc := filepath.Join(f.root, "stage-src-proxy")
			f.writeProxy(t, f.proxyBin, "claude-code-proxy 0.8.0")
			f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0")
			lc := setupCliTDefaultLifecycle(func() string { return stageSrc })
			if tt.startOut != nil {
				out := *tt.startOut
				lc.Start = func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
					return out, nil
				}
			}

			code, ok := setupCliTRun(t, setup.WithLifecycle(t.Context(), lc), f.call(), false)
			if !ok {
				return
			}
			wg.Wait()
			replMu.Lock()
			repl := replacement
			rErr := replErr
			replMu.Unlock()
			if rErr != nil {
				t.Fatalf("replacement spawn failed: %v", rErr)
			}

			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; log=%q err=%q", diff, f.log.String(), f.errs.String())
			}
			if workerReqs.Load() != 0 {
				t.Errorf("worker port received %d requests; want 0 (exchange must target public port)", workerReqs.Load())
			}
			if tt.jsonMode && (f.log.String() != "" || f.output.String() != "") {
				t.Errorf("--json wrote to stdout: log=%q output=%q", f.log.String(), f.output.String())
			}
			if diff := gocmp.Diff(tt.wantRequests, primary.reqs(t)); diff != "" {
				t.Errorf("HTTP requests (-want +got):\n%s", diff)
			}
			for _, sub := range tt.wantLogSubstr {
				if !strings.Contains(f.log.String(), sub) {
					t.Errorf("log %q missing %q", f.log.String(), sub)
				}
			}
			if tt.wantErrSubstr != "" && !strings.Contains(f.errs.String(), tt.wantErrSubstr) {
				t.Errorf("stderr %q missing %q", f.errs.String(), tt.wantErrSubstr)
			}
			for _, sub := range tt.wantErrContains {
				if !strings.Contains(f.errs.String(), sub) {
					t.Errorf("stderr %q missing %q", f.errs.String(), sub)
				}
			}
			if tt.wantNoErrSubstr != "" && strings.Contains(f.errs.String(), tt.wantNoErrSubstr) {
				t.Errorf("stderr %q unexpectedly contained %q", f.errs.String(), tt.wantNoErrSubstr)
			}
			if tt.mode == "owned-force-stop" && primary.alive(t.Context()) {
				t.Errorf("original guardian PID %d stayed alive after force-stop", primary.pid)
			}
			if tt.mode == "owned-closed-alive" {
				if !strings.Contains(f.errs.String(), fmt.Sprintf("%d", primary.pid)) {
					t.Errorf("stderr %q must name original PID %d when listener closed while live", f.errs.String(), primary.pid)
				}
				if !primary.alive(t.Context()) {
					t.Errorf("original PID %d was unexpectedly terminated", primary.pid)
				}
			}
			if (tt.mode == "legacy-node" || tt.mode == "foreign-node") && !primary.alive(t.Context()) {
				t.Errorf("%s decoy PID %d was unexpectedly terminated", tt.mode, primary.pid)
			}
			if repl != nil {
				if !repl.alive(t.Context()) {
					t.Errorf("replacement guardian PID %d was unexpectedly signalled/terminated", repl.pid)
				}
				if got := repl.reqs(t); len(got) != 0 {
					t.Errorf("replacement guardian received unexpected HTTP requests: %v", got)
				}
				recBytes, err := os.ReadFile(filepath.Join(f.stateDir, "guardian.pid.json"))
				if err != nil || !strings.Contains(string(recBytes), fmt.Sprintf(`"pid":%d`, repl.pid)) {
					t.Errorf("replacement guardian record missing or overwritten: %q (err=%v)", string(recBytes), err)
				}
			}
			if tt.wantRecordRetired {
				if _, err := os.Lstat(filepath.Join(f.stateDir, "guardian.pid.json")); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("expected guardian.pid.json retired after clean 404 exit, stat err=%v", err)
				}
			}
			if tt.wantRecordKept {
				if _, err := os.Lstat(filepath.Join(f.stateDir, "guardian.pid.json")); err != nil {
					t.Errorf("expected guardian.pid.json kept on refusal, stat err=%v", err)
				}
			}
		})
	}
}
