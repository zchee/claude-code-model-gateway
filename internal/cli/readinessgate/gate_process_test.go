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

package readinessgate_test

import (
	"bufio"
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/readinessgate"
	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
	"github.com/zchee/claude-model-gateway/internal/shimstate"
	"github.com/zchee/claude-model-gateway/internal/wiring"
)

const setupCliTVersion = "1.2.3"

type setupCliTGateFixture struct {
	root          string
	home          string
	gatewayHome   string
	stateDir      string
	project       string
	executable    string
	localSettings string
	env           map[string]string
	stdinText     string
	readInput     func(context.Context) ([]byte, error)
	stdout        bytes.Buffer
	stderr        bytes.Buffer
}

func setupCliTNewGateFixture(t *testing.T) *setupCliTGateFixture {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(root, "home")
	gatewayHome := filepath.Join(home, ".claude", "claude-model-gateway")
	project := filepath.Join(root, "project")
	exe := filepath.Join(gatewayHome, "bin", "model-gateway")
	setupCliTWriteFile(t, exe, "#!/bin/sh\necho "+setupCliTVersion+"\n", 0o700)
	if err := os.MkdirAll(project, 0o700); err != nil {
		t.Fatal(err)
	}
	return &setupCliTGateFixture{
		root:          root,
		home:          home,
		gatewayHome:   gatewayHome,
		stateDir:      gatewayHome,
		project:       project,
		executable:    exe,
		localSettings: filepath.Join(project, ".claude", "settings.local.json"),
		env:           map[string]string{"HOME": home, "USERPROFILE": home},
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

func (f *setupCliTGateFixture) startGuardianShim(t *testing.T, cfg setupCliTGateShimCfg, recordVersion string) (int, string, string) {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	exeDir := filepath.Join(f.root, "shim-bin")
	if err := os.MkdirAll(exeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	exeCopy := filepath.Join(exeDir, "model-gateway")
	if _, err := os.Stat(exeCopy); errors.Is(err, fs.ErrNotExist) {
		src, err := os.Open(self)
		if err != nil {
			t.Fatal(err)
		}
		dst, err := os.OpenFile(exeCopy, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o700)
		if err != nil {
			_ = src.Close()
			t.Fatal(err)
		}
		_, copyErr := io.Copy(dst, src)
		if err := errors.Join(copyErr, dst.Close(), src.Close()); err != nil {
			t.Fatal(err)
		}
	}
	reqLogPath := filepath.Join(f.root, "shim-reqs.log")
	cfg.ReqLogPath = reqLogPath
	cfgPath := filepath.Join(f.root, "shim-cfg.json")
	cfgBytes, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	setupCliTWriteFile(t, cfgPath, string(cfgBytes), 0o600)

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	reportR, reportW, err := os.Pipe()
	if err != nil {
		_, _ = stdinR.Close(), stdinW.Close()
		t.Fatal(err)
	}
	var outBuf bytes.Buffer
	var outMu sync.Mutex
	outWriter := &setupCliTSyncWriter{mu: &outMu, buf: &outBuf}
	cmd := &exec.Cmd{
		Path:       exeCopy,
		Args:       []string{exeCopy, "serve-shim"},
		Dir:        f.root,
		WaitDelay:  5 * time.Second,
		Stdin:      stdinR,
		Stdout:     outWriter,
		Stderr:     outWriter,
		ExtraFiles: []*os.File{reportW},
	}
	env := gatewaytest.NewEnv(f.root, nil, nil, map[string]string{
		"CODEX_GATEWAY_USAGE_ENDPOINT": "0",
		"GATE_TEST_SHIM_CFG":           cfgPath,
	})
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
		outMu.Lock()
		outText := outBuf.String()
		outMu.Unlock()
		t.Fatalf("serve-shim fixture did not report port: %v; run=%v; out=%s", err, join(), outText)
	}
	fields := strings.Fields(line)
	if len(fields) != 2 {
		t.Fatalf("serve-shim fixture reported %q", line)
	}
	childPID, err := strconv.Atoi(fields[0])
	if err != nil {
		t.Fatal(err)
	}
	portNum, err := strconv.Atoi(fields[1])
	if err != nil {
		t.Fatal(err)
	}

	id, err := procinfo.New(nil).Identity(t.Context(), childPID)
	if err != nil {
		t.Fatalf("probe serve-shim identity (%d): %v", childPID, err)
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
		Version:    recordVersion,
		Image: procinfo.Image{
			Path:   id.Image.Path,
			Device: id.Image.Device,
			Inode:  id.Image.Inode,
		},
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	setupCliTWriteFile(t, filepath.Join(f.stateDir, "guardian.pid.json"), string(append(raw, '\n')), 0o600)
	setupCliTWriteFile(t, filepath.Join(f.stateDir, "guardian.pid"), fmt.Sprintf("%d\n", id.PID), 0o600)
	return id.PID, fields[1], reqLogPath
}

type setupCliTSyncWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w *setupCliTSyncWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (f *setupCliTGateFixture) call() cmdctx.Call {
	lookup := func(k string) (string, bool) {
		v, ok := f.env[k]
		return v, ok
	}
	readInput := f.readInput
	if readInput == nil {
		text := f.stdinText
		readInput = func(context.Context) ([]byte, error) {
			return []byte(text), nil
		}
	}
	return cmdctx.Call{
		Paths:      paths.New(lookup, func() (string, error) { return f.home, nil }, func() (string, error) { return f.project, nil }),
		Lookup:     lookup,
		Environ:    func() []string { return nil },
		Executable: func() (string, error) { return f.executable, nil },
		Version:    func() string { return setupCliTVersion },
		Cwd:        func() (string, error) { return f.project, nil },
		ReadInput:  readInput,
		Streams:    argscan.Streams{Log: &f.stdout, Output: &f.stdout, Error: &f.stderr},
	}
}

func setupCliTRunGate(t *testing.T, ctx context.Context, call cmdctx.Call) (int, bool) {
	t.Helper()
	var code int
	completed := false
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("readinessgate.Run panicked: %v", r)
			}
		}()
		code = readinessgate.Run(ctx, call)
		completed = true
	}()
	return code, completed
}

func TestGateInputAndCwd(t *testing.T) {
	tests := map[string]struct {
		stdin        string
		readErr      error
		wantCode     int
		wantRecovers int32
		wantErrSub   string
	}{
		"success: malformed stdin falls back to empty payload and inherited cwd without failing": {
			stdin:        `{"hook_event_name":"UserPromptSubmit", broken`,
			wantCode:     0,
			wantRecovers: 0,
		},
		"success: nonexistent cwd keeps valid UserPromptSubmit event without os.Chdir": {
			stdin:        `{"hook_event_name":"UserPromptSubmit","cwd":"/nonexistent/deleted/worktree"}`,
			wantCode:     2,
			wantRecovers: 1,
			wantErrSub:   "Model Gateway isn't ready:",
		},
		"error: uninterruptible ReadInput returns 1 without dialing or writing": {
			readErr:      errors.New("readiness input cannot be interrupted"),
			wantCode:     1,
			wantRecovers: 0,
			wantErrSub:   "model-gateway: readiness input cannot be interrupted\n",
		},
	}

	beforeCwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewGateFixture(t)
			f.stdinText = tt.stdin
			if tt.readErr != nil {
				f.readInput = func(context.Context) ([]byte, error) {
					return nil, tt.readErr
				}
			}
			var recoverCalls atomic.Int32
			lc := readinessgate.Lifecycle{
				Recover: func(context.Context, cmdctx.Call) (launch.Outcome, error) {
					recoverCalls.Add(1)
					return launch.Outcome{OK: false, Reason: "gateway down"}, nil
				},
			}
			if tt.wantCode == 2 {
				port := strconv.Itoa(gatewaytest.ReservePort(t, os.TempDir()))
				f.env["CODEX_GATEWAY_PORT"] = port
				setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:`+port+`"}}`+"\n", 0o600)
			}
			code, ok := setupCliTRunGate(t, readinessgate.WithLifecycle(t.Context(), lc), f.call())
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; stderr=%q", diff, f.stderr.String())
			}
			if diff := gocmp.Diff(tt.wantRecovers, recoverCalls.Load()); diff != "" {
				t.Errorf("recover calls (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff("", f.stdout.String()); diff != "" {
				t.Errorf("stdout must be empty (-want +got):\n%s", diff)
			}
			if tt.wantErrSub != "" && !strings.Contains(f.stderr.String(), tt.wantErrSub) {
				t.Errorf("stderr = %q; want %q", f.stderr.String(), tt.wantErrSub)
			}
			afterCwd, cwdErr := os.Getwd()
			if cwdErr != nil || afterCwd != beforeCwd {
				t.Errorf("process global cwd mutated: before=%q after=%q err=%v", beforeCwd, afterCwd, cwdErr)
			}
		})
	}
}

func TestGateDeadlines(t *testing.T) {
	tests := map[string]struct {
		event      string
		holdPipe   bool
		expireAt   string
		wantCode   int
		wantErrSub string
	}{
		"error: expired writer-held OS pipe discards partial input and still evaluates hook": {
			event:      "UserPromptSubmit",
			holdPipe:   true,
			wantCode:   1,
			wantErrSub: "Model Gateway isn't ready: gateway down.",
		},
		"error: single 25s post-input deadline expires during Store.RepairContext without admitting registry edit": {
			event:      "UserPromptSubmit",
			expireAt:   "repair",
			wantCode:   2,
			wantErrSub: "readiness deadline exceeded during repair",
		},
		"error: single post-input deadline is shared across phases without restarting at phase transitions": {
			event:      "SessionStart",
			expireAt:   "recovery",
			wantCode:   1,
			wantErrSub: "readiness deadline exceeded during recovery",
		},
	}

	for name, tt := range tests {
		run := func(t *testing.T) {
			f := setupCliTNewGateFixture(t)
			port := strconv.Itoa(gatewaytest.ReservePort(t, os.TempDir()))
			f.env["CODEX_GATEWAY_PORT"] = port
			setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:`+port+`"}}`+"\n", 0o600)
			var pipeTimedOut bool
			if tt.holdPipe {
				pipeR, pipeW, err := os.Pipe()
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					_ = pipeW.Close()
					_ = pipeR.Close()
				})
				// Buffer a valid event before the deadline starts. Keep the writer open
				// so the next read times out rather than seeing EOF.
				input := fmt.Sprintf(`{"hook_event_name":%q}`, tt.event)
				if _, err := io.WriteString(pipeW, input); err != nil {
					t.Fatal(err)
				}
				prefix := make([]byte, len(input))
				if _, err := io.ReadFull(pipeR, prefix); err != nil {
					t.Fatalf("read OS pipe prefix: %v", err)
				}
				f.readInput = func(ctx context.Context) ([]byte, error) {
					dl, ok := ctx.Deadline()
					if !ok {
						t.Fatal("writer-held OS pipe has no input deadline")
					}
					if err := pipeR.SetReadDeadline(dl); err != nil {
						t.Fatalf("set OS pipe read deadline: %v", err)
					}
					var extra [1]byte
					n, err := pipeR.Read(extra[:])
					if n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
						t.Fatalf("read from writer-held OS pipe = (%d, %v); want zero bytes and a deadline error", n, err)
					}
					pipeTimedOut = true
					return prefix, err
				}
			} else {
				f.stdinText = fmt.Sprintf(`{"hook_event_name":%q}`, tt.event)
			}

			waitForExpiry := func(ctx context.Context) {
				t.Helper()
				select {
				case <-ctx.Done():
					if err := ctx.Err(); !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("phase context ended with %v; want deadline exceeded", err)
					}
				case <-time.After(30 * time.Second):
					t.Fatal("phase context did not expire")
				}
			}
			var repairDeadline, recoveryDeadline time.Time
			lc := readinessgate.Lifecycle{
				InputBudget: new(80 * time.Millisecond),
				ReadHealth: func(context.Context, int) (*shimstate.Health, error) {
					return nil, nil // Exercise the slow path without probing a real process or endpoint.
				},
				Repair: func(ctx context.Context, store wiring.Store, report func(string)) error {
					repairDeadline, _ = ctx.Deadline()
					switch tt.expireAt {
					case "repair":
						waitForExpiry(ctx)
						return store.RepairContext(ctx, report)
					case "recovery":
						// Advance virtual time so a fresh recovery deadline would differ.
						<-time.After(time.Second)
					}
					return nil
				},
				Recover: func(ctx context.Context, _ cmdctx.Call) (launch.Outcome, error) {
					if tt.holdPipe {
						return launch.Outcome{OK: false, Reason: "gateway down"}, nil
					}
					recoveryDeadline, _ = ctx.Deadline()
					waitForExpiry(ctx)
					return launch.Outcome{}, ctx.Err()
				},
			}
			call := f.call()
			started := time.Now()
			code, ok := setupCliTRunGate(t, readinessgate.WithLifecycle(t.Context(), lc), call)
			if !ok {
				return
			}
			if tt.holdPipe && !pipeTimedOut {
				t.Fatal("writer-held OS pipe did not time out")
			}
			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; stderr=%q", diff, f.stderr.String())
			}
			if diff := gocmp.Diff("", f.stdout.String()); diff != "" {
				t.Errorf("stdout must stay empty (-want +got):\n%s", diff)
			}
			if tt.wantErrSub != "" && !strings.Contains(f.stderr.String(), tt.wantErrSub) {
				t.Errorf("stderr = %q; want substring %q", f.stderr.String(), tt.wantErrSub)
			}
			if tt.expireAt != "" {
				if repairDeadline.IsZero() {
					t.Error("repair callback did not observe a deadline")
				} else if want := started.Add(25 * time.Second); !repairDeadline.Equal(want) {
					t.Errorf("repair deadline = %v; want %v", repairDeadline, want)
				}
			}
			if tt.expireAt == "repair" {
				if _, err := os.Lstat(filepath.Join(f.stateDir, "wired-projects.json")); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("cancelled Store.RepairContext admitted wired-projects.json edit: err=%v", err)
				}
			}
			if tt.expireAt == "recovery" {
				if recoveryDeadline.IsZero() {
					t.Error("recovery callback did not observe a deadline")
				} else if !recoveryDeadline.Equal(repairDeadline) {
					t.Errorf("recovery deadline = %v; want repair deadline %v", recoveryDeadline, repairDeadline)
				}
			}
		}
		t.Run(name, func(t *testing.T) {
			if tt.holdPipe {
				// OS pipe deadlines use real time, not the synctest clock.
				run(t)
				return
			}
			synctest.Test(t, run)
		})
	}
}

func TestGateHealthyRecordedShim(t *testing.T) {
	tests := map[string]struct {
		healthVersion string
		mismatchPID   bool
		healthOK      bool
		wantRecover   bool
		wantCode      int
	}{
		"success: matching recorded PID and exact installed version on public port skips recovery silently": {
			healthVersion: setupCliTVersion,
			healthOK:      true,
			wantRecover:   false,
			wantCode:      0,
		},
		"success: newer serving version does not satisfy fast-path exact version and runs recovery": {
			healthVersion: "9.9.9",
			healthOK:      true,
			wantRecover:   true,
			wantCode:      0,
		},
		"success: mismatched supervisorPid falls through to recovery": {
			healthVersion: setupCliTVersion,
			mismatchPID:   true,
			healthOK:      true,
			wantRecover:   true,
			wantCode:      0,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewGateFixture(t)
			healthPID := 0
			if tt.mismatchPID {
				healthPID = os.Getpid()
			}
			_, pubTrim, reqLogPath := f.startGuardianShim(t, setupCliTGateShimCfg{
				HealthVersion: tt.healthVersion,
				HealthPID:     healthPID,
				HealthOK:      tt.healthOK,
			}, setupCliTVersion)

			env := gatewaytest.NewEnv(f.root, nil, nil, nil)
			var workerReqs atomic.Int32
			workerPort := env.StartUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				workerReqs.Add(1)
				http.NotFound(w, nil)
			}))
			wrkTrim := strings.TrimPrefix(workerPort, "http://127.0.0.1:")
			f.env["CODEX_GATEWAY_PORT"] = pubTrim
			f.env["CODEX_GATEWAY_WORKER_PORT"] = wrkTrim
			setupCliTWriteFile(t, f.localSettings, fmt.Sprintf(`{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:%s"}}`+"\n", pubTrim), 0o600)
			f.stdinText = `{"hook_event_name":"UserPromptSubmit"}`

			var recovered atomic.Bool
			lc := readinessgate.Lifecycle{
				Recover: func(context.Context, cmdctx.Call) (launch.Outcome, error) {
					recovered.Store(true)
					return launch.Outcome{OK: true}, nil
				},
			}
			code, ok := setupCliTRunGate(t, readinessgate.WithLifecycle(t.Context(), lc), f.call())
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; stderr=%q", diff, f.stderr.String())
			}
			if diff := gocmp.Diff(tt.wantRecover, recovered.Load()); diff != "" {
				t.Errorf("recover invoked mismatch (-want +got):\n%s", diff)
			}
			reqBytes, err := os.ReadFile(reqLogPath)
			if err != nil || !strings.Contains(string(reqBytes), "GET /healthz") {
				t.Errorf("expected GET /healthz against owned serve-shim child on public port, got %q (err=%v)", string(reqBytes), err)
			}
			if workerReqs.Load() != 0 {
				t.Errorf("fast path queried worker port %d times; want 0 (must use public port)", workerReqs.Load())
			}
			if !tt.wantRecover && (f.stdout.Len() != 0 || f.stderr.Len() != 0) {
				t.Errorf("silent fast path wrote stdout=%q stderr=%q", f.stdout.String(), f.stderr.String())
			}
		})
	}
}

func TestGateRecoveryFailure(t *testing.T) {
	tests := map[string]struct {
		event      string
		settings   string
		recoverOut launch.Outcome
		repairErr  error
		wantCode   int
		wantErrSub string
	}{
		"error: UserPromptSubmit emits guidance to stderr and returns status 2": {
			event:      "UserPromptSubmit",
			settings:   `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:PORT"}}`,
			recoverOut: launch.Outcome{OK: false, Reason: "proxy missing"},
			wantCode:   2,
			wantErrSub: "Model Gateway isn't ready: proxy missing.",
		},
		"error: SessionStart emits guidance to stderr and returns status 1": {
			event:      "SessionStart",
			settings:   `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:PORT"}}`,
			recoverOut: launch.Outcome{OK: false, Reason: "proxy missing"},
			wantCode:   1,
			wantErrSub: "Model Gateway isn't ready: proxy missing.",
		},
		"error: unknown event returns status 1 rather than status 2": {
			event:      "SubagentStop",
			settings:   `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:PORT"}}`,
			recoverOut: launch.Outcome{OK: false, Reason: "proxy missing"},
			wantCode:   1,
			wantErrSub: "Model Gateway isn't ready: proxy missing.",
		},
		"success: disabled plugin emits notice and exits 0 without starting": {
			event:      "UserPromptSubmit",
			settings:   `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:PORT"},"enabledPlugins":{"model-gateway@claude-model-gateway":false}}`,
			wantCode:   0,
			wantErrSub: "Model Gateway recovery is explicitly disabled;",
		},
		"success: failed wiring repair never holds up an unwired project": {
			event:      "UserPromptSubmit",
			settings:   `{"env":{"ANTHROPIC_BASE_URL":"https://foreign.example"}}`,
			repairErr:  errors.New("settings file is locked"),
			wantCode:   0,
			wantErrSub: "wiring repair failed: settings file is locked",
		},
		"error: wired repair failure returns rule guidance with event status": {
			event:      "UserPromptSubmit",
			settings:   `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:PORT"}}`,
			repairErr:  errors.New("settings directory unwritable"),
			wantCode:   2,
			wantErrSub: "settings directory unwritable",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewGateFixture(t)
			settings := tt.settings
			if before, after, wired := strings.Cut(settings, "PORT"); wired {
				port := strconv.Itoa(gatewaytest.ReservePort(t, os.TempDir()))
				f.env["CODEX_GATEWAY_PORT"] = port
				settings = before + port + after
			}
			setupCliTWriteFile(t, f.localSettings, settings+"\n", 0o600)
			f.stdinText = fmt.Sprintf(`{"hook_event_name":%q}`, tt.event)
			lc := readinessgate.Lifecycle{
				Repair: func(context.Context, wiring.Store, func(string)) error {
					return tt.repairErr
				},
				Recover: func(context.Context, cmdctx.Call) (launch.Outcome, error) {
					return tt.recoverOut, nil
				},
			}
			code, ok := setupCliTRunGate(t, readinessgate.WithLifecycle(t.Context(), lc), f.call())
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; stderr=%q", diff, f.stderr.String())
			}
			if diff := gocmp.Diff("", f.stdout.String()); diff != "" {
				t.Errorf("stdout must stay empty (-want +got):\n%s", diff)
			}
			if !strings.Contains(f.stderr.String(), tt.wantErrSub) {
				t.Errorf("stderr = %q; want %q", f.stderr.String(), tt.wantErrSub)
			}
		})
	}
}

var _ = shimstate.RunningOurs
