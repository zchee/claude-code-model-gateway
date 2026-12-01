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

package readinessgate_test

import (
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/readinessgate"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
	"github.com/zchee/claude-code-model-gateway/internal/wiring"
)

func TestGateFastPathFallbacks(t *testing.T) {
	tests := map[string]struct {
		event              string
		useReadHealth      bool
		healthOK           bool
		healthVersion      string
		healthPID          int
		proxyRecoveryFalse bool
		stopMarker         bool
		foreignRecord      bool
		recoverReason      string
		wantCode           int
		wantHealthHit      bool
		wantHealthSkipped  bool
	}{
		"fallback on unhealthy /healthz ok=false invokes recovery and returns event exit code": {
			event:         "UserPromptSubmit",
			healthOK:      false,
			healthVersion: setupCliTVersion,
			recoverReason: "proxy recovery failed",
			wantCode:      2,
			wantHealthHit: true,
		},
		"fallback on outdated supervisorVersion invokes recovery and returns event exit code": {
			event:         "UserPromptSubmit",
			healthOK:      true,
			healthVersion: "0.0.0",
			recoverReason: "proxy version outdated",
			wantCode:      2,
			wantHealthHit: true,
		},
		"fallback on newer supervisorVersion invokes recovery and returns event exit code": {
			event:         "UserPromptSubmit",
			healthOK:      true,
			healthVersion: "99.0.0",
			recoverReason: "proxy version newer",
			wantCode:      2,
			wantHealthHit: true,
		},
		"fallback on proxyRecovery=false invokes recovery and returns event exit code": {
			event:              "UserPromptSubmit",
			useReadHealth:      true,
			proxyRecoveryFalse: true,
			recoverReason:      "proxyRecovery disabled",
			wantCode:           2,
		},
		"fallback on mismatched supervisorPid invokes recovery and returns event exit code": {
			event:         "UserPromptSubmit",
			healthOK:      true,
			healthVersion: setupCliTVersion,
			healthPID:     -1,
			recoverReason: "supervisor PID mismatch",
			wantCode:      2,
			wantHealthHit: true,
		},
		"fallback when intentionally-stopped.json exists bypasses healthy shim and returns SessionStart exit code": {
			event:             "SessionStart",
			healthOK:          true,
			healthVersion:     setupCliTVersion,
			stopMarker:        true,
			recoverReason:     "gateway is intentionally stopped",
			wantCode:          1,
			wantHealthSkipped: true,
		},
		"fallback on foreign guardian.pid.json bypasses healthy shim and returns UserPromptSubmit exit code": {
			event:             "UserPromptSubmit",
			healthOK:          true,
			healthVersion:     setupCliTVersion,
			foreignRecord:     true,
			recoverReason:     "foreign guardian owns port",
			wantCode:          2,
			wantHealthSkipped: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewGateFixture(t)
			var pubTrim string
			var reqLogPath string

			if tt.useReadHealth {
				pubTrim = "18764"
			} else {
				_, trim, logPath := f.startGuardianShim(t, setupCliTGateShimCfg{
					HealthVersion: tt.healthVersion,
					HealthPID:     tt.healthPID,
					HealthOK:      tt.healthOK,
				}, setupCliTVersion)
				pubTrim = trim
				reqLogPath = logPath
			}

			if tt.stopMarker {
				setupCliTWriteFile(t, filepath.Join(f.stateDir, "intentionally-stopped.json"), `{"stoppedAt":"2026-12-01T00:00:00Z"}`+"\n", 0o600)
			}

			if tt.foreignRecord {
				portNum, err := strconv.Atoi(pubTrim)
				if err != nil {
					t.Fatal(err)
				}
				foreignRec := procinfo.Record{
					Role:      "supervisor",
					PID:       os.Getpid(),
					Command:   "node /foreign/bin/model-gateway.js serve-shim",
					Port:      uint16(portNum),
					StateRoot: filepath.Join(f.root, "foreign-state"),
					Image:     procinfo.Image{Path: "/foreign/bin/node"},
				}
				raw, err := json.Marshal(foreignRec)
				if err != nil {
					t.Fatal(err)
				}
				setupCliTWriteFile(t, filepath.Join(f.stateDir, "guardian.pid.json"), string(append(raw, '\n')), 0o600)
				setupCliTWriteFile(t, filepath.Join(f.stateDir, "guardian.pid"), fmt.Sprintf("%d\n", os.Getpid()), 0o600)
			}

			env := gatewaytest.NewEnv(f.root, nil, nil, nil)
			var workerReqs atomic.Int32
			workerPort := env.StartUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				workerReqs.Add(1)
				http.NotFound(w, nil)
			}))
			f.env["CODEX_GATEWAY_PORT"] = pubTrim
			f.env["CODEX_GATEWAY_WORKER_PORT"] = strings.TrimPrefix(workerPort, "http://127.0.0.1:")
			setupCliTWriteFile(t, f.localSettings, fmt.Sprintf(`{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:%s"}}`+"\n", pubTrim), 0o600)
			f.stdinText = fmt.Sprintf(`{"hook_event_name":%q}`, tt.event)

			var recoverCalls atomic.Int32
			lc := readinessgate.Lifecycle{
				Repair: func(context.Context, wiring.Store, func(string)) error {
					return nil
				},
				Recover: func(context.Context, cmdctx.Call) (launch.Outcome, error) {
					recoverCalls.Add(1)
					return launch.Outcome{OK: false, Reason: tt.recoverReason}, nil
				},
			}
			var healthCalls atomic.Int32
			if tt.proxyRecoveryFalse {
				lc.ReadHealth = func(context.Context, int) (*shimstate.Health, error) {
					healthCalls.Add(1)
					body := fmt.Sprintf(`{"ok":true,"supervisorVersion":%q,"supervisorPid":%d,"proxyRecovery":false}`, setupCliTVersion, os.Getpid())
					h, ok := shimstate.ParseHealth([]byte(body))
					if !ok {
						return nil, errors.New("failed to parse health fixture")
					}
					return &h, nil
				}
			}

			code, ok := setupCliTRunGate(t, readinessgate.WithLifecycle(t.Context(), lc), f.call())
			if !ok {
				return
			}
			if tt.proxyRecoveryFalse && healthCalls.Load() != 1 {
				t.Errorf("ReadHealth calls = %d; want 1", healthCalls.Load())
			}
			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; stderr=%q", diff, f.stderr.String())
			}
			if diff := gocmp.Diff(int32(1), recoverCalls.Load()); diff != "" {
				t.Errorf("recover calls (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff("", f.stdout.String()); diff != "" {
				t.Errorf("stdout must stay empty (-want +got):\n%s", diff)
			}
			wantErrSub := fmt.Sprintf("Model Gateway isn't ready: %s.", tt.recoverReason)
			if !strings.Contains(f.stderr.String(), wantErrSub) {
				t.Errorf("stderr = %q; want substring %q", f.stderr.String(), wantErrSub)
			}
			if workerReqs.Load() != 0 {
				t.Errorf("fast path queried worker port %d times; want 0", workerReqs.Load())
			}
			if tt.wantHealthHit {
				reqBytes, err := os.ReadFile(reqLogPath)
				if err != nil || !strings.Contains(string(reqBytes), "GET /healthz") {
					t.Errorf("expected GET /healthz probe on public port, got %q (err=%v)", string(reqBytes), err)
				}
			}
			if tt.wantHealthSkipped {
				if _, err := os.Lstat(reqLogPath); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("expected /healthz to be skipped before fast path, Lstat(%s) err=%v", reqLogPath, err)
				}
			}
		})
	}
}

func TestGateDisabledPluginExactNoticeAndNoLock(t *testing.T) {
	f := setupCliTNewGateFixture(t)
	setupCliTWriteFile(
		t,
		f.localSettings,
		`{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"},"enabledPlugins":{"model-gateway@claude-code-model-gateway":false}}`+"\n",
		0o600,
	)
	f.stdinText = `{"hook_event_name":"UserPromptSubmit"}`

	var repairCalls atomic.Int32
	var recoverCalls atomic.Int32
	lc := readinessgate.Lifecycle{
		Repair: func(context.Context, wiring.Store, func(string)) error {
			repairCalls.Add(1)
			return nil
		},
		Recover: func(context.Context, cmdctx.Call) (launch.Outcome, error) {
			recoverCalls.Add(1)
			return launch.Outcome{OK: true}, nil
		},
	}

	code, ok := setupCliTRunGate(t, readinessgate.WithLifecycle(t.Context(), lc), f.call())
	if !ok {
		return
	}
	if diff := gocmp.Diff(0, code); diff != "" {
		t.Errorf("exit code (-want +got):\n%s; stderr=%q", diff, f.stderr.String())
	}
	if diff := gocmp.Diff("", f.stdout.String()); diff != "" {
		t.Errorf("stdout must stay empty (-want +got):\n%s", diff)
	}
	const wantPrefix = "Model Gateway recovery is explicitly disabled;"
	if !strings.Contains(f.stderr.String(), wantPrefix) {
		t.Errorf("stderr = %q; want substring %q", f.stderr.String(), wantPrefix)
	}
	guidanceRe := regexp.MustCompile(`explicitly disabled.*re-enable.*env --remove`)
	if !guidanceRe.MatchString(f.stderr.String()) {
		t.Errorf("stderr = %q; must match %s", f.stderr.String(), guidanceRe.String())
	}
	if repairCalls.Load() != 0 || recoverCalls.Load() != 0 {
		t.Errorf("disabled plugin invoked repair=%d recover=%d; want 0, 0", repairCalls.Load(), recoverCalls.Load())
	}
	lockPath := filepath.Join(f.stateDir, "lifecycle.lock")
	if _, err := os.Lstat(lockPath); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("disabled plugin must not create lifecycle.lock: Lstat(%s) err=%v", lockPath, err)
	}
}

func TestGateDelayedRecoveryCompletesWithinDeadline(t *testing.T) {
	f := setupCliTNewGateFixture(t)
	setupCliTWriteFile(
		t,
		f.localSettings,
		`{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n",
		0o600,
	)
	f.stdinText = `{"hook_event_name":"UserPromptSubmit"}`

	var recoverCalls atomic.Int32
	lc := readinessgate.Lifecycle{
		Repair: func(context.Context, wiring.Store, func(string)) error {
			return nil
		},
		Recover: func(ctx context.Context, _ cmdctx.Call) (launch.Outcome, error) {
			recoverCalls.Add(1)
			timer := time.NewTimer(250 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return launch.Outcome{}, ctx.Err()
			case <-timer.C:
				return launch.Outcome{OK: true}, nil
			}
		},
	}

	code, ok := setupCliTRunGate(t, readinessgate.WithLifecycle(t.Context(), lc), f.call())
	if !ok {
		return
	}
	if diff := gocmp.Diff(0, code); diff != "" {
		t.Errorf("exit code (-want +got):\n%s; stderr=%q", diff, f.stderr.String())
	}
	if diff := gocmp.Diff(int32(1), recoverCalls.Load()); diff != "" {
		t.Errorf("recover calls (-want +got):\n%s", diff)
	}
	if diff := gocmp.Diff("", f.stdout.String()); diff != "" {
		t.Errorf("stdout must stay empty (-want +got):\n%s", diff)
	}
	if diff := gocmp.Diff("", f.stderr.String()); diff != "" {
		t.Errorf("stderr must stay empty (-want +got):\n%s", diff)
	}
}
