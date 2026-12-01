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

package launch_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

func TestStartResumeRace(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: real start fence contends across Spawn frees before readiness and admits child after marker removal": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				files := lifecycle.Files{StateDir: w.state}
				if err := files.Stop(); err != nil {
					t.Fatal(err)
				}
				childHome := t.TempDir()
				child := markTStart(t, gatewaytest.NewEnv(childHome, nil, nil, nil), w.state, markTCheckOnAcquire)
				child.expect(t, "ready")

				var fenceFreeInAwait atomic.Bool
				var probeCount atomic.Int32

				w.spawnFunc = func(string, []string, string) (int, error) {
					held, err := markTFenceHeld(w.state)
					if err != nil || !held {
						t.Errorf("start fence held during Spawn = %v, err=%v; want true", held, err)
					}
					if present, _ := files.StopMarkerPresent(); !present {
						t.Errorf("stop marker removed before Spawn returned")
					}
					if err := child.send('A'); err != nil {
						return 0, err
					}
					child.expect(t, "contended")
					return startRecTSpawnedPID, nil
				}

				g := w.gateway()
				origProbe := g.Readiness.Probe
				g.Readiness.Probe = func(ctx context.Context) bool {
					if probeCount.Add(1) == 1 {
						child.expect(t, "held")
						child.expect(t, "admitted")
						child.expect(t, "released")
						held, err := markTFenceHeld(w.state)
						if err != nil {
							t.Errorf("check fence during readiness probe: %v", err)
						}
						fenceFreeInAwait.Store(!held)
						w.setHealthy(w.version, true)
					}
					return origProbe(ctx)
				}

				var out launch.Outcome
				var err error
				var panicked any
				func() {
					defer func() { panicked = recover() }()
					out, err = g.Start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
				}()
				if panicked != nil {
					t.Fatalf("Gateway.Start panicked: %v", panicked)
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				if !out.OK {
					t.Fatalf("Start() Outcome = %+v, want OK", out)
				}
				if !fenceFreeInAwait.Load() {
					t.Errorf("start fence was still held during readiness Await")
				}
				if present, _ := files.StopMarkerPresent(); present {
					t.Errorf("stop marker stayed present after resumed start")
				}
				child.finish(t)
			},
		},
		"error: failed or pidless resumed spawn leaves marker intact and releases real fence": {
			run: func(t *testing.T) {
				errSpawn := errors.New("planted resumed spawn error")
				cases := map[string]struct {
					pid int
					err error
				}{
					"error": {pid: 0, err: errSpawn},
					"zero":  {pid: 0, err: nil},
				}
				for label, tc := range cases {
					w := startRecTNewWorld(t, true)
					files := lifecycle.Files{StateDir: w.state}
					if err := files.Stop(); err != nil {
						t.Fatal(err)
					}
					var heldDuringSpawn bool
					w.spawnFunc = func(string, []string, string) (int, error) {
						heldDuringSpawn, _ = markTFenceHeld(w.state)
						return tc.pid, tc.err
					}
					_, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
					if !ok {
						return
					}
					if err == nil {
						t.Errorf("%s: Start() err = nil, want non-nil", label)
					}
					if !heldDuringSpawn {
						t.Errorf("%s: fence was not held during Spawn", label)
					}
					heldAfter, checkErr := markTFenceHeld(w.state)
					if checkErr != nil || heldAfter {
						t.Errorf("%s: fence still held after failed spawn: held=%v err=%v", label, heldAfter, checkErr)
					}
					if present, _ := files.StopMarkerPresent(); !present {
						t.Errorf("%s: stop marker removed despite failed spawn", label)
					}
				}
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tt.run(t)
		})
	}
}

func TestStartReplaceTargetsClassifiedLifetime(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"error: Ours record A replaced by B before validation Ours reports record-changed failure without signal or spawn": {
			run: func(t *testing.T) {
				replacements := []struct {
					label string
					pid   int
					token procinfo.StartToken
					gen   string
				}{
					{label: "different-pid", pid: startRecTReplacePID, token: startRecTTokenB, gen: startRecTGenB},
					{label: "same-pid-reused", pid: startRecTGuardianPID, token: startRecTTokenC, gen: startRecTGenB},
				}
				for _, tc := range replacements {
					w := startRecTNewWorld(t, true)
					w.makeOurs(startRecTGuardianPID, startRecTTokenA, startRecTGenA, "0.9.0", true)
					rep := w.recordFor("guardian", tc.pid, tc.token, tc.gen)
					// First Identity belongs to Shim.Read classification (A); second belongs to validation Resolve.
					w.host.onIdentity = func(pid, nth int) {
						if pid == startRecTGuardianPID && nth == 1 {
							// Publish replacement right before validation resolves the port again.
							w.host.onListener = func(port uint16, lnNth int) {
								if port == w.port && lnNth == 2 {
									w.publish("guardian", rep)
									w.liveProc(rep, true)
								}
							}
						}
					}
					out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
					if !ok {
						return
					}
					if err != nil {
						t.Fatalf("%s: Start() err = %v", tc.label, err)
					}
					wantReason := fmt.Sprintf("the pid record of the shim supervisor on :%d changed since PID %d was selected; the replacement was not signalled", w.port, startRecTGuardianPID)
					if diff := gocmp.Diff(launch.Outcome{Reason: wantReason, RecoveryAttempted: true}, out); diff != "" {
						t.Errorf("%s: Outcome mismatch (-want +got):\n%s", tc.label, diff)
					}
					if len(w.host.delivered()) != 0 || len(w.spawns()) != 0 {
						t.Errorf("%s: unexpected signals=%d spawns=%d", tc.label, len(w.host.delivered()), len(w.spawns()))
					}
					stored, readErr := (ownership.Store{Root: w.state}).Read("guardian")
					if readErr != nil || stored.StartToken != rep.StartToken {
						t.Errorf("%s: replacement record B not preserved: stored=%+v err=%v", tc.label, stored, readErr)
					}
				}
			},
		},
		"error: settled Starting Unowned A replaced by B before Unowned validation reports record-changed failure without request event or spawn": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.useFakeNow = true
				w.onWait = func(context.Context, time.Duration) error {
					w.advanceClock(12 * time.Second)
					return nil
				}
				w.closeListener()
				w.makeOffPort(startRecTGuardianPID, startRecTTokenA, startRecTGenA, true)
				rep := w.recordFor("guardian", startRecTReplacePID, startRecTTokenB, startRecTGenB)
				// Third listener check occurs at replace-stop validation after the initial and settling readings.
				w.host.onListener = func(port uint16, lnNth int) {
					if port == w.port && lnNth == 3 {
						w.publish("guardian", rep)
						w.liveProc(rep, false)
					}
				}
				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				wantReason := fmt.Sprintf("the pid record of the shim supervisor on :%d changed since PID %d was selected; the replacement was not signalled", w.port, startRecTGuardianPID)
				if diff := gocmp.Diff(launch.Outcome{Reason: wantReason, RecoveryAttempted: true}, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				if len(w.spawns()) != 0 || len(w.host.delivered()) != 0 {
					t.Errorf("unexpected spawns=%d signals=%d", len(w.spawns()), len(w.host.delivered()))
				}
				for _, ev := range w.events() {
					if ev.Event == "start-supervisor-stop-requested" {
						t.Errorf("record-changed refusal before request must not write stop-requested: %+v", w.events())
					}
				}
				stored, readErr := (ownership.Store{Root: w.state}).Read("guardian")
				if readErr != nil || stored.StartToken != rep.StartToken {
					t.Errorf("replacement record B not preserved: stored=%+v err=%v", stored, readErr)
				}
			},
		},
		"error: unowned live supervisor with empty live token fails closed unconfirmed and keeps record": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.useFakeNow = true
				w.onWait = func(context.Context, time.Duration) error {
					w.advanceClock(12 * time.Second)
					return nil
				}
				w.closeListener()
				exp := w.makeOffPort(startRecTGuardianPID, startRecTTokenA, startRecTGenA, true)
				w.host.onIdentity = func(pid, nth int) {
					if pid == startRecTGuardianPID && nth == 3 {
						w.host.setTokenless(startRecTGuardianPID)
					}
				}
				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				wantReason := fmt.Sprintf("could not confirm that the shim supervisor on :%d (PID %d) exited; nothing was signalled", w.port, startRecTGuardianPID)
				if diff := gocmp.Diff(launch.Outcome{Reason: wantReason, RecoveryAttempted: true}, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				if len(w.host.delivered()) != 0 || len(w.spawns()) != 0 {
					t.Errorf("unexpected signals=%d spawns=%d", len(w.host.delivered()), len(w.spawns()))
				}
				stored, readErr := (ownership.Store{Root: w.state}).Read("guardian")
				if readErr != nil || stored.StartToken != exp.StartToken {
					t.Errorf("guardian record should remain after empty live token: stored=%+v err=%v", stored, readErr)
				}
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tt.run(t)
		})
	}
}

func TestStartRecoverLifecycleCancellation(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"error: caller cancelled during launched readiness wait returns caller error": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				w.onWait = func(ctx context.Context, d time.Duration) error {
					cancel()
					return ctx.Err()
				}
				w.spawnFunc = func(string, []string, string) (int, error) {
					return startRecTSpawnedPID, nil
				}
				out, err, ok := w.start(ctx, launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if !errors.Is(err, context.Canceled) {
					t.Errorf("Start() err = %v, want context.Canceled", err)
				}
				if diff := gocmp.Diff(launch.Outcome{}, out); diff != "" {
					t.Errorf("cancelled Outcome mismatch (-want +got):\n%s", diff)
				}
			},
		},
		"error: caller cancelled right after Shim.Read returns caller error not refusal or keep": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.makeOurs(startRecTGuardianPID, startRecTTokenA, startRecTGenA, w.version, true)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				w.mu.Lock()
				w.onHealth = func(*http.Request) {
					cancel()
				}
				w.mu.Unlock()
				out, err, ok := w.start(ctx, launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if !errors.Is(err, context.Canceled) {
					t.Errorf("Start() err = %v, want context.Canceled", err)
				}
				if diff := gocmp.Diff(launch.Outcome{}, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				if len(w.sweeps()) != 0 || len(w.spawns()) != 0 {
					t.Errorf("cancelled after Shim.Read still ran sweeps=%d spawns=%d", len(w.sweeps()), len(w.spawns()))
				}
			},
		},
		"error: caller cancelled right after Sweep returns caller error not kept success": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.version = "1.0.0"
				w.makeOurs(startRecTGuardianPID, startRecTTokenA, startRecTGenA, "2.0.0", true)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				w.sweepFunc = func(context.Context, ownership.Owner) {
					cancel()
				}
				out, err, ok := w.start(ctx, launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if !errors.Is(err, context.Canceled) {
					t.Errorf("Start() err = %v, want context.Canceled", err)
				}
				if diff := gocmp.Diff(launch.Outcome{}, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				if strings.Contains(w.errBuf.String(), "serving shim is newer") {
					t.Errorf("stale notice printed despite cancellation after Sweep: %q", w.errBuf.String())
				}
			},
		},
		"error: caller cancelled right after nil-ticket Alive returns caller error": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.useFakeNow = true
				rec := w.recordFor("guardian", startRecTGuardianPID, startRecTTokenA, startRecTGenA)
				w.publish("guardian", rec)
				w.liveProc(rec, true)
				w.setUnhealthy()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				w.onWait = func(context.Context, time.Duration) error {
					w.advanceClock(12 * time.Second)
					return nil
				}
				w.onAlive = func(context.Context, int) (bool, error) {
					cancel()
					return true, nil
				}
				out, err, ok := w.start(ctx, launch.StartRequest{Operation: "ensure", Quiet: true, PreserveRunning: true})
				if !ok {
					return
				}
				if !errors.Is(err, context.Canceled) {
					t.Errorf("Start() err = %v, want context.Canceled", err)
				}
				if diff := gocmp.Diff(launch.Outcome{}, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
			},
		},
		"error: quiet recover cancelled during Stopped orphan pass never calls Spawn": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.closeListener()
				shimRec := w.recordFor("shim", startRecTShimPID, startRecTTokenB, startRecTGenA)
				w.publish("shim", shimRec)
				w.liveProc(shimRec, false)

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				w.host.onSignal = func(pid int, sig os.Signal) {
					if pid == startRecTShimPID && sig == syscall.SIGTERM {
						cancel()
					}
				}
				out, err, ok := w.start(ctx, launch.StartRequest{Operation: "recover", Quiet: true})
				if !ok {
					return
				}
				if !errors.Is(err, context.Canceled) {
					t.Errorf("Start(recover) err = %v, want context.Canceled", err)
				}
				if diff := gocmp.Diff(launch.Outcome{}, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				if len(w.spawns()) != 0 {
					t.Errorf("Spawn called after caller ended during Stopped orphan pass")
				}
			},
		},
		"error: caller cancelled during replace-stop port-release wait returns caller error and skips Spawn": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.makeOurs(startRecTGuardianPID, startRecTTokenA, startRecTGenA, "0.9.0", true)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				// Cancel once guardian exits while public port remains open for connect probe.
				w.host.onSignal = func(pid int, sig os.Signal) {
					if pid == startRecTGuardianPID && sig == syscall.SIGTERM {
						cancel()
					}
				}
				out, err, ok := w.start(ctx, launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if !errors.Is(err, context.Canceled) {
					t.Errorf("Start() err = %v, want context.Canceled", err)
				}
				if diff := gocmp.Diff(launch.Outcome{}, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				if len(w.spawns()) != 0 {
					t.Errorf("Spawn called after cancellation in port-release wait")
				}
				// Marker and logs check ensure clean failure.
				if _, statErr := os.Stat(filepath.Join(w.state, "intentionally-stopped.json")); !os.IsNotExist(statErr) {
					t.Errorf("unexpected stop marker created: %v", statErr)
				}
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tt.run(t)
		})
	}
}
