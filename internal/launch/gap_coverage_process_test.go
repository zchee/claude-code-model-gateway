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
	json "encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

func TestOrphanSweeperIntegratedGaps(t *testing.T) {
	workerBirth := time.Date(2026, time.November, 30, 8, 30, 0, 0, time.UTC)

	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: reused parent PID proves recorded parent epoch ended and signals worker": {
			run: func(t *testing.T) {
				state, err := filepath.EvalSymlinks(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				f := startRecTBaseSweepFixture(t, state, startRecTSweepWorkerPID, startRecTTokenC, workerBirth)
				f.writeBirth(t)
				f.procs.identities[startRecTSweepParentPID] = procinfo.Identity{
					PID:        startRecTSweepParentPID,
					ParentPID:  1,
					Argv:       []string{"/bin/other"},
					Birth:      workerBirth.Add(time.Minute),
					StartToken: "reused-parent-token",
				}

				got, ok := f.sweep(t)
				if !ok {
					return
				}
				if diff := gocmp.Diff([]int{startRecTSweepWorkerPID}, got); diff != "" {
					t.Errorf("Sweep PIDs (-want +got):\n%s", diff)
				}
				if f.spy.termCount.Load() != 1 {
					t.Errorf("termCount = %d, want 1", f.spy.termCount.Load())
				}
			},
		},
		"success: worker PID reused retires obsolete birth record without signal or handle open": {
			run: func(t *testing.T) {
				state, err := filepath.EvalSymlinks(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				f := startRecTBaseSweepFixture(t, state, startRecTSweepWorkerPID, startRecTTokenC, workerBirth)
				f.writeBirth(t)
				id := f.procs.identities[startRecTSweepWorkerPID]
				id.StartToken = "reused-worker-token"
				f.procs.identities[startRecTSweepWorkerPID] = id
				row := f.procs.table[startRecTSweepWorkerPID]
				row.StartToken = "reused-worker-token"
				f.procs.table[startRecTSweepWorkerPID] = row

				got, ok := f.sweep(t)
				if !ok {
					return
				}
				if len(got) != 0 {
					t.Errorf("Sweep PIDs = %v, want empty on reused worker PID", got)
				}
				if f.spy.openCount.Load() != 0 || f.spy.termCount.Load() != 0 {
					t.Errorf("open=%d term=%d, want zero", f.spy.openCount.Load(), f.spy.termCount.Load())
				}
				if _, statErr := os.Stat(f.birthPath()); !os.IsNotExist(statErr) {
					t.Errorf("obsolete birth file not retired: %v", statErr)
				}
			},
		},
		"error: pre-signal recheck mismatch aborts terminate and closes opened handle": {
			run: func(t *testing.T) {
				state, err := filepath.EvalSymlinks(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				f := startRecTBaseSweepFixture(t, state, startRecTSweepWorkerPID, startRecTTokenC, workerBirth)
				f.writeBirth(t)
				f.procs.onIdentity = func(pid, nth int, procs *startRecTSweepProcs) {
					if pid == startRecTSweepWorkerPID && nth == 2 {
						procs.mu.Lock()
						id := procs.identities[pid]
						id.StartToken = "reused-before-term"
						procs.identities[pid] = id
						procs.mu.Unlock()
					}
				}

				got, ok := f.sweep(t)
				if !ok {
					return
				}
				if len(got) != 0 {
					t.Errorf("Sweep PIDs = %v, want empty on recheck mismatch", got)
				}
				if f.spy.openCount.Load() != 1 || f.spy.closedCount.Load() != 1 || f.spy.termCount.Load() != 0 {
					t.Errorf("open=%d close=%d term=%d, want 1/1/0", f.spy.openCount.Load(), f.spy.closedCount.Load(), f.spy.termCount.Load())
				}
				if calls := f.procs.callsFor(startRecTSweepWorkerPID); calls < 2 {
					t.Errorf("worker queries = %d, want >= 2", calls)
				}
				if _, statErr := os.Stat(f.birthPath()); statErr != nil {
					t.Errorf("retained birth missing: %v", statErr)
				}
			},
		},
		"success: newer replacement birth bytes written during terminate survive post-exit Retire": {
			run: func(t *testing.T) {
				state, err := filepath.EvalSymlinks(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				f := startRecTBaseSweepFixture(t, state, startRecTSweepWorkerPID, startRecTTokenC, workerBirth)
				f.writeBirth(t)
				replacement := f.birth
				replacement.Generation = "newer-replacement-gen"
				replacementBytes, err := json.Marshal(replacement)
				if err != nil {
					t.Fatal(err)
				}
				f.spy.onTerminate = func() {
					if writeErr := os.WriteFile(f.birthPath(), replacementBytes, 0o600); writeErr != nil {
						t.Errorf("overwrite replacement birth: %v", writeErr)
					}
					f.procs.mu.Lock()
					delete(f.procs.identities, startRecTSweepWorkerPID)
					f.procs.mu.Unlock()
				}

				got, ok := f.sweep(t)
				if !ok {
					return
				}
				if diff := gocmp.Diff([]int{startRecTSweepWorkerPID}, got); diff != "" {
					t.Errorf("Sweep PIDs (-want +got):\n%s", diff)
				}
				afterBytes, readErr := os.ReadFile(f.birthPath())
				if readErr != nil {
					t.Fatalf("replacement birth removed: %v", readErr)
				}
				if diff := gocmp.Diff(string(replacementBytes), string(afterBytes)); diff != "" {
					t.Errorf("replacement birth bytes changed (-want +got):\n%s", diff)
				}
			},
		},
		"error: parent PID changing between snapshot and sample prevents terminate": {
			run: func(t *testing.T) {
				state, err := filepath.EvalSymlinks(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				f := startRecTBaseSweepFixture(t, state, startRecTSweepWorkerPID, startRecTTokenC, workerBirth)
				f.writeBirth(t)
				id := f.procs.identities[startRecTSweepWorkerPID]
				id.ParentPID = startRecTSweepSupPID
				f.procs.identities[startRecTSweepWorkerPID] = id

				got, ok := f.sweep(t)
				if !ok {
					return
				}
				if len(got) != 0 || f.spy.termCount.Load() != 0 {
					t.Errorf("parent mismatch reaped %v (term=%d)", got, f.spy.termCount.Load())
				}
			},
		},
		"success: subdirectory in worker-births is ignored while orphaned worker is signalled": {
			run: func(t *testing.T) {
				state, err := filepath.EvalSymlinks(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				f := startRecTBaseSweepFixture(t, state, startRecTSweepWorkerPID, startRecTTokenC, workerBirth)
				f.writeBirth(t)
				sub := filepath.Join(state, "worker-births", "not-a-record")
				if err := os.Mkdir(sub, 0o700); err != nil {
					t.Fatal(err)
				}

				got, ok := f.sweep(t)
				if !ok {
					return
				}
				if diff := gocmp.Diff([]int{startRecTSweepWorkerPID}, got); diff != "" {
					t.Errorf("Sweep PIDs (-want +got):\n%s", diff)
				}
				if info, statErr := os.Stat(sub); statErr != nil || !info.IsDir() {
					t.Errorf("subdirectory modified: info=%v err=%v", info, statErr)
				}
			},
		},
		"success: missing worker-births directory yields empty cleanup without process scan": {
			run: func(t *testing.T) {
				state, err := filepath.EvalSymlinks(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				f := startRecTBaseSweepFixture(t, state, startRecTSweepWorkerPID, startRecTTokenC, workerBirth)

				got, ok := f.sweep(t)
				if !ok {
					return
				}
				if len(got) != 0 || f.spy.termCount.Load() != 0 {
					t.Errorf("got=%v term=%d, want empty/0", got, f.spy.termCount.Load())
				}
				if f.procs.tableCalls.Load() != 0 || f.procs.callsFor(startRecTSweepSupPID) != 0 {
					t.Errorf("missing worker-births still scanned processes: table=%d supID=%d",
						f.procs.tableCalls.Load(), f.procs.callsFor(startRecTSweepSupPID))
				}
				if _, statErr := os.Stat(filepath.Join(state, "worker-births")); !os.IsNotExist(statErr) {
					t.Errorf("Sweep created worker-births directory: %v", statErr)
				}
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, tt.run)
	}
}

type gapTFailListenerHost struct {
	*cmdStopTHost
	err error
}

func (h gapTFailListenerHost) ListenerEvidence(context.Context, uint16) (procinfo.Listener, error) {
	return procinfo.Listener{}, h.err
}

func TestShimLifecycleGaps(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"error: failed ownership probe classifies holder as unidentified without panic": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				g := w.gateway()
				fh := gapTFailListenerHost{cmdStopTHost: w.host, err: errors.New("probe unavailable")}
				g.Authority.Processes = fh
				g.Shim.Authority.Processes = fh
				g.Shim.Processes = fh

				out, err := g.Start(t.Context(), launch.StartRequest{Operation: "ensure", Quiet: true})
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				want := launch.Outcome{Reason: fmt.Sprintf(cmdStopTUnidentified, w.port, "unknown")}
				if diff := gocmp.Diff(want, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				if len(w.spawns()) != 0 || len(w.host.delivered()) != 0 {
					t.Errorf("unexpected spawns=%d signals=%d", len(w.spawns()), len(w.host.delivered()))
				}
				evs := w.events()
				if len(evs) != 1 || evs[0].Event != "ensure-owner-unknown" {
					t.Errorf("events = %+v, want single ensure-owner-unknown", evs)
				}
			},
		},
		"success: concurrent healthy starts retain serialized Sweep under lifecycle lock": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.makeOurs(startRecTGuardianPID, startRecTTokenA, startRecTGenA, w.version, true)
				var inFlight atomic.Int32
				var maxInFlight atomic.Int32
				var sweepCount atomic.Int32
				w.sweepFunc = func(_ context.Context, owner ownership.Owner) {
					sweepCount.Add(1)
					cur := inFlight.Add(1)
					for {
						prev := maxInFlight.Load()
						if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
							break
						}
					}
					if owner.Class != ownership.Ours {
						t.Errorf("unexpected owner in Sweep: %+v", owner)
					}
					inFlight.Add(-1)
				}

				const n = 5
				var wg sync.WaitGroup
				outcomes := make([]launch.Outcome, n)
				errs := make([]error, n)
				for i := range n {
					wg.Go(func() {
						outcomes[i], errs[i], _ = w.start(t.Context(), launch.StartRequest{Operation: "ensure", Quiet: true})
					})
				}
				wg.Wait()

				for i := range n {
					if errs[i] != nil {
						t.Errorf("call %d err = %v", i, errs[i])
					}
					if diff := gocmp.Diff(launch.Outcome{OK: true}, outcomes[i]); diff != "" {
						t.Errorf("call %d outcome (-want +got):\n%s", i, diff)
					}
				}
				if sweepCount.Load() != n {
					t.Errorf("sweepCount = %d, want %d", sweepCount.Load(), n)
				}
				if maxInFlight.Load() != 1 {
					t.Errorf("max concurrent Sweep calls = %d, want 1", maxInFlight.Load())
				}
				if len(w.spawns()) != 0 {
					t.Errorf("healthy starts spawned %d times", len(w.spawns()))
				}
			},
		},
		"success: starting stopped shim spawns once and keeps RecoveryAttempted false": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.spawnFunc = func(string, []string, string) (int, error) {
					w.setHealthy(w.version, true)
					return startRecTSpawnedPID, nil
				}

				out, err, ok := w.start(t.Context(), launch.StartRequest{Quiet: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				want := launch.Outcome{OK: true, Started: []string{"shim"}, RecoveryAttempted: false}
				if diff := gocmp.Diff(want, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				if len(w.spawns()) != 1 || len(w.host.delivered()) != 0 {
					t.Errorf("spawns=%d signals=%d, want 1/0", len(w.spawns()), len(w.host.delivered()))
				}
			},
		},
		"success: bounded Starting timeout stops stale holder and spawns replacement when PreserveRunning is false": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.useFakeNow = true
				rec := w.recordFor("guardian", startRecTGuardianPID, startRecTTokenA, startRecTGenA)
				w.publish("guardian", rec)
				w.liveProc(rec, true)
				w.setUnhealthy()
				w.host.onSignal = func(pid int, sig os.Signal) {
					if pid == rec.PID && sig == syscall.SIGTERM {
						w.closeListener()
					}
				}
				var waitCalls int
				w.onWait = func(context.Context, time.Duration) error {
					waitCalls++
					w.advanceClock(12 * time.Second)
					return nil
				}
				w.spawnFunc = func(string, []string, string) (int, error) {
					w.setHealthy(w.version, true)
					return startRecTSpawnedPID, nil
				}

				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "ensure"})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				if waitCalls != 1 {
					t.Errorf("waitCalls = %d, want 1 bounded Starting readiness wait", waitCalls)
				}
				want := launch.Outcome{OK: true, Started: []string{"shim"}, RecoveryAttempted: true}
				if diff := gocmp.Diff(want, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				wantSigs := []cmdStopTSignal{{PID: rec.PID, Signal: cmdStopTTerm}}
				if diff := gocmp.Diff(wantSigs, w.host.delivered()); diff != "" {
					t.Errorf("signals mismatch (-want +got):\n%s", diff)
				}
				if len(w.spawns()) != 1 {
					t.Errorf("spawn count = %d, want 1", len(w.spawns()))
				}
				if !strings.Contains(w.logBuf.String(), "started: shim\n") {
					t.Errorf("Log = %q, want started: shim", w.logBuf.String())
				}
				evs := w.events()
				if len(evs) < 2 || evs[0].Event != "ensure-recovery-started" || evs[len(evs)-1].Event != "ensure-recovery-finished" || evs[len(evs)-1].Outcome != "ready" {
					t.Errorf("unexpected lifecycle events: %+v", evs)
				}
			},
		},
		"error: quiet failed Start without operation returns failure record reason with RecoveryAttempted false": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				const failMsg = "cannot bind"
				w.newGenFunc = func() string { return "quiet-fail-gen" }
				w.spawnFunc = func(string, []string, string) (int, error) {
					if err := (lifecycle.Files{StateDir: w.state}).WriteStartupFailure(startRecTSpawnedPID, new("quiet-fail-gen"), failMsg); err != nil {
						return 0, err
					}
					return startRecTSpawnedPID, nil
				}

				out, err, ok := w.start(t.Context(), launch.StartRequest{Quiet: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				want := launch.Outcome{Reason: failMsg}
				if diff := gocmp.Diff(want, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
			},
		},
		"error: quiet timed-out Start sets WaitCutShort and 12s limit": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.useFakeNow = true
				w.onWait = func(context.Context, time.Duration) error {
					w.advanceClock(12 * time.Second)
					return nil
				}
				w.spawnFunc = func(string, []string, string) (int, error) {
					return startRecTSpawnedPID, nil
				}

				out, err, ok := w.start(t.Context(), launch.StartRequest{Quiet: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				want := launch.Outcome{
					Reason:       fmt.Sprintf("not healthy after 12s (check logs in %s)", filepath.Join(w.state, "logs")),
					Started:      []string{"shim"},
					WaitCutShort: true,
				}
				if diff := gocmp.Diff(want, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
			},
		},
		"error: non-quiet timed-out Start whose launched supervisor died reports failed outcome": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.useFakeNow = true
				w.onWait = func(context.Context, time.Duration) error {
					w.advanceClock(12 * time.Second)
					return nil
				}
				w.spawnFunc = func(string, []string, string) (int, error) {
					// Spawn returns PID that exits immediately (not registered in w.host).
					return startRecTSpawnedPID, nil
				}

				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "setup"})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				want := launch.Outcome{
					Reason:            fmt.Sprintf("not healthy after 12s (check logs in %s)", filepath.Join(w.state, "logs")),
					Started:           []string{"shim"},
					RecoveryAttempted: true,
				}
				if diff := gocmp.Diff(want, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				evs := w.events()
				if len(evs) != 2 || evs[1].Event != "setup-recovery-finished" || evs[1].Outcome != "failed" {
					t.Errorf("events = %+v, want setup-recovery-finished failed", evs)
				}
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, tt.run)
	}
}
