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

//go:build unix

package ownership_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
)

const (
	// budgetRowsTBudget is the configured probe budget of these rows, in the variable's own spelling and as a
	// duration.
	budgetRowsTBudget      = "50"
	budgetRowsTBudgetValue = 50 * time.Millisecond
	// budgetRowsTBusyMargin is what a loaded host may add to the configured budget before a stop that meets a held
	// record lock has returned its busy refusal.
	budgetRowsTBusyMargin = 950 * time.Millisecond
	// budgetRowsTLaterDeadline is the control caller's own deadline: far later than the budget, and later than the
	// watchdog, so that it never ends while a row decides.
	budgetRowsTLaterDeadline = 5 * time.Second
)

// TestBudgetRowsStopUnderAPassedReportedDeadline decides that a stop's wait for the record lock is capped by the
// configured probe budget even under a caller whose reported deadline has already passed while its Done and Err never
// report an end, as a context created before a forward step of the wall clock looks until its timer fires: the
// reading of the record at the start returns the store's busy refusal within the budget plus a margin, with the
// caller still live, nothing signalled and the record files as they were. Controls with an ordinary live caller, whose
// deadline is later than the budget, give the same outcome at the start and at the removal of the record of a
// process that is gone. Each row holds the lock on a file the fixture created and plants what a read or a removal
// under the held lock would change. No lower bound is set: an acquisition whose effective deadline had already passed
// may refuse at once. A reported deadline crossed during the retirement is decided by
// TestBudgetRowsStopDeadlineCrossedAtRetirement.
func TestBudgetRowsStopUnderAPassedReportedDeadline(t *testing.T) {
	terminate := []sent{{PID: workerPID, Signal: syscall.SIGTERM}}
	tests := map[string]struct {
		// retirement holds the lock from the first exit check after the terminate instead of from the start.
		retirement bool
		// stale gives the caller a deadline that has passed by the clock while the caller stays live; otherwise the
		// caller has a later, truthful deadline.
		stale bool
		// signals is every signal the stop sends in the row.
		signals []sent
	}{
		// Catches a wait at the start bounded by a timeout derived from the caller's context, which, under a parent
		// whose reported deadline is earlier, gets no timer of its own and waits for a Done that never closes.
		"error: a lock held at the start is busy within the budget under a caller whose passed deadline never ends it": {stale: true},
		// Control: the same hold under an ordinary live caller with a later deadline gives the busy refusal too, so that
		// the row above differs from it only in the caller.
		"error: a lock held at the start is busy within the budget under a live caller with a later deadline": {},
		// Control at the retirement.
		"error: a lock held at the retirement is busy within the budget under a live caller with a later deadline": {retirement: true, signals: terminate},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			path := stateRoot(t)
			root := probeBudgetTPin(t, path)
			h := newHost(workerSample(workerPID))
			expected := recordFor(path, workerSample(workerPID), roleWorker, workerPort)
			seed(t, path, workerName, expected)
			known := probeBudgetTKnow(t, root.dir, workerName+".pid.json", workerName+".pid")
			a := authorityOn(path, h)
			a.Probe = probeBudgetTProbe(budgetRowsTBudget)
			if !tt.retirement {
				probeBudgetTStaleMirror(t, root, workerName, known)
				root.take(t.Context())
				if held, _, _, err := root.state(); !held || err != nil {
					t.Fatalf("the row could not hold the record lock before the stop: %v", err)
				}
			}
			var (
				ctx    context.Context
				cancel context.CancelFunc
			)
			if tt.stale {
				// The caller is cancellable only so that the teardown can end it; nothing else ever does.
				var live context.Context
				live, cancel = context.WithCancel(t.Context())
				ctx = staleDeadlineContext{Context: live, deadline: time.Now().Add(-time.Minute)}
			} else {
				ctx, cancel = context.WithTimeout(t.Context(), budgetRowsTLaterDeadline)
			}
			defer cancel()
			if tt.retirement {
				a.Processes = probeBudgetTRetireHold{fakeHost: h, root: root, caller: ctx}
			}
			launched := time.Now()
			call := probeBudgetTStart(func() probeBudgetTStopped {
				o := capture(func() error { return a.Stop(ctx, workerName, expected) })
				return probeBudgetTStopped{outcome: o, callerErr: ctx.Err(), at: time.Now()}
			})
			release := func() {
				root.release()
				cancel()
			}
			t.Cleanup(func() { call.join(release, "Stop") })

			got, returned := call.wait(probeBudgetTWatchdog)
			held, takenAt, callerLive, _ := root.state()
			// Observed while the lock is still held: nothing may have been done under it.
			var after map[string]probeBudgetTEntry
			var afterErr error
			if held {
				after, afterErr = probeBudgetTSnapshot(root.dir, known)
			}
			signals := h.signals()
			final := call.join(release, "Stop")
			// The call is joined: every fixture failure, the release's included, is collected and reported on every
			// path from here.
			_, _, _, holdErr := root.state()
			joined, joinedErr := probeBudgetTSnapshot(root.dir, known)
			fixtureErr := errors.Join(holdErr, afterErr, joinedErr, root.lockUnchanged())
			if fixtureErr != nil {
				t.Errorf("the fixture: %v", fixtureErr)
			}
			t.Logf("Stop returned %v after launch: %v (panic %v); events: %s", final.at.Sub(launched), final.err, final.panicked, describe(h.snapshot()))
			if !returned {
				t.Fatalf("Stop was still waiting %v after it started; it returned %v (panic %v) only once the record lock was released and its caller cancelled", probeBudgetTWatchdog, final.err, final.panicked)
			}
			if fixtureErr != nil {
				t.FailNow()
			}
			if got.panicked != nil {
				t.Fatalf("Stop panicked: %v; a held record lock is an error result, never a panic", got.panicked)
			}

			busy := got.err != nil && strings.Contains(got.err.Error(), probeBudgetTBusyText)
			callerError := errors.Is(got.err, context.DeadlineExceeded) || errors.Is(got.err, context.Canceled)
			if errors.Is(got.err, ownership.ErrNotOwned) || errors.Is(got.err, ownership.ErrStillRunning) {
				t.Errorf("Stop = %v; a held record lock neither disproves ownership nor confirms a survivor", got.err)
			}
			if got.callerErr != nil {
				t.Errorf("the caller's context had ended (%v) when Stop returned; the row's caller must not have ended yet when Stop returns", got.callerErr)
			}
			if held {
				if diff := gocmp.Diff(known, after); diff != "" {
					t.Errorf("the record files changed while the lock was held (-seeded +held):\n%s", diff)
				}
			}
			if diff := gocmp.Diff(known, joined); diff != "" {
				t.Errorf("the record files changed by the time the stop was joined (-seeded +joined):\n%s", diff)
			}
			if len(signals) > len(tt.signals) || !slices.Equal(signals, tt.signals[:len(signals)]) {
				t.Errorf("Stop sent %v; it may send at most %v", signals, tt.signals)
			}
			if !held {
				t.Fatalf("Stop = %v with its caller live, before its first exit check after the terminate; the retirement was never reached", got.err)
			}
			if !callerLive {
				t.Fatalf("the caller had ended when the record lock was held, %v after launch; the row's caller must not have ended yet when the lock is held", takenAt.Sub(launched))
			}

			if diff := gocmp.Diff(tt.signals, signals); diff != "" {
				t.Errorf("signals (-want +got):\n%s", diff)
			}
			switch {
			case got.err == nil:
				t.Error("Stop succeeded while the record lock was held")
			case callerError:
				t.Errorf("Stop = %v while its caller was live; a reported deadline that has passed is not the caller's end, and the probe budget's end is the store being busy", got.err)
			case !busy:
				t.Errorf("Stop = %v; want the store's busy error, %q", got.err, probeBudgetTBusyText)
			}
			anchor := launched
			if tt.retirement {
				anchor = takenAt
			}
			if waited, ceiling := got.at.Sub(anchor), budgetRowsTBudgetValue+budgetRowsTBusyMargin; waited > ceiling {
				t.Errorf("Stop returned %v after the lock was held before its acquisition; a wait capped at the %v budget returns within %v", waited, budgetRowsTBudgetValue, ceiling)
			}
		})
	}
}

const (
	// budgetRowsTExitAfterTerm is when the fake process of the crossed-deadline row exits by itself after the
	// terminate it survives.
	budgetRowsTExitAfterTerm = 200 * time.Millisecond
	// budgetRowsTCrossedDeadline is that row's caller's reported deadline, from the launch: still ahead at every
	// observation up to the exit, and crossed while the retirement waits for the held lock, before the retirement's
	// own budget would end.
	budgetRowsTCrossedDeadline = 225 * time.Millisecond
	// budgetRowsTFakeSlack is one pause between two attempts on the record lock, for an acquisition that notices the
	// end of its bound only at its next attempt.
	budgetRowsTFakeSlack = 5 * time.Millisecond
	// budgetRowsTFakeWatchdog only turns a wait that does not end in the bubble's fake time into a failure.
	budgetRowsTFakeWatchdog = 2 * time.Second
	// budgetRowsTRealWatchdog stops the test binary when the bubble has not finished in real time.
	budgetRowsTRealWatchdog = 30 * time.Second
)

// budgetRowsTExitWatch is the retirement hold of the frozen rows that also notes when an existence check first
// answered that the process is gone.
type budgetRowsTExitWatch struct {
	probeBudgetTRetireHold
	mu     sync.Mutex
	goneAt time.Time
}

func (w *budgetRowsTExitWatch) Alive(ctx context.Context, pid int) (bool, error) {
	alive, err := w.probeBudgetTRetireHold.Alive(ctx, pid)
	if err == nil && !alive {
		w.mu.Lock()
		if w.goneAt.IsZero() {
			w.goneAt = time.Now()
		}
		w.mu.Unlock()
	}
	return alive, err
}

func (w *budgetRowsTExitWatch) gone() time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.goneAt
}

// TestBudgetRowsStopDeadlineCrossedAtRetirement decides, in fake time, the retirement of the record of a process
// that is gone under a caller whose reported deadline is a fixed instant still ahead at every observation before the
// exit, and is crossed while the retirement waits for a record lock another description holds; the caller's Done and
// Err never report that deadline. The process survives the terminate and exits by itself 200 ms after it; the first
// existence check after the terminate takes the lock; the check at 200 ms sees the exit, and the retirement then
// meets the reported deadline at 225 ms. The stop returns the store's busy refusal no later than the 50 ms budget
// after the exit was seen, with the caller still live, only the terminate sent and the record files as they were.
// An external real-time watchdog stops the test binary if the bubble never finishes.
func TestBudgetRowsStopDeadlineCrossedAtRetirement(t *testing.T) {
	terminate := []sent{{PID: workerPID, Signal: syscall.SIGTERM}}
	tests := map[string]struct{}{
		// Catches a retirement wait bounded by a timeout derived from the caller's context, which, under a parent whose
		// reported deadline is earlier than the budget's end, gets no timer of its own and waits for a Done that never
		// closes; and one that reports the crossed deadline as the caller's error while the caller lives.
		"error: a reported deadline crossed while the retirement waits for a held lock gives the busy refusal within the budget": {},
	}
	for name := range tests {
		t.Run(name, func(t *testing.T) {
			watchdog := time.AfterFunc(budgetRowsTRealWatchdog, func() {
				probeBudgetTAbort(fmt.Sprintf("the crossed-deadline row did not finish within %v of real time", budgetRowsTRealWatchdog))
			})
			defer watchdog.Stop()
			synctest.Test(t, func(t *testing.T) {
				path := stateRoot(t)
				root := probeBudgetTPin(t, path)
				h := newHost(workerSample(workerPID))
				p := h.processes[workerPID]
				p.survives[syscall.SIGTERM] = true
				p.exitAfterTerm = budgetRowsTExitAfterTerm
				expected := recordFor(path, workerSample(workerPID), roleWorker, workerPort)
				seed(t, path, workerName, expected)
				known := probeBudgetTKnow(t, root.dir, workerName+".pid.json", workerName+".pid")
				a := authorityOn(path, h)
				a.Probe = probeBudgetTProbe(budgetRowsTBudget)
				// The caller is cancellable only so that the teardown can end it; nothing else ever does.
				live, cancel := context.WithCancel(t.Context())
				defer cancel()
				launched := time.Now()
				deadline := launched.Add(budgetRowsTCrossedDeadline)
				ctx := staleDeadlineContext{Context: live, deadline: deadline}
				watch := &budgetRowsTExitWatch{fakeHost: h, root: root, caller: ctx}
				a.Processes = watch
				call := probeBudgetTStart(func() probeBudgetTStopped {
					o := capture(func() error { return a.Stop(ctx, workerName, expected) })
					return probeBudgetTStopped{outcome: o, callerErr: ctx.Err(), at: time.Now()}
				})
				release := func() {
					root.release()
					cancel()
				}
				t.Cleanup(func() { call.join(release, "Stop") })

				got, returned := call.wait(budgetRowsTFakeWatchdog)
				held, takenAt, callerLive, _ := root.state()
				var after map[string]probeBudgetTEntry
				var afterErr error
				if held {
					after, afterErr = probeBudgetTSnapshot(root.dir, known)
				}
				signals := h.signals()
				final := call.join(release, "Stop")
				_, _, _, holdErr := root.state()
				joined, joinedErr := probeBudgetTSnapshot(root.dir, known)
				fixtureErr := errors.Join(holdErr, afterErr, joinedErr, root.lockUnchanged())
				if fixtureErr != nil {
					t.Errorf("the fixture: %v", fixtureErr)
				}
				goneAt := watch.gone()
				t.Logf("Stop returned at +%v: %v (panic %v); the exit was seen at +%v; the lock was held at +%v; events: %s", final.at.Sub(launched), final.err, final.panicked, goneAt.Sub(launched), takenAt.Sub(launched), describe(h.snapshot()))
				switch {
				case !returned:
					t.Fatalf("Stop was still waiting %v of fake time after it started; it returned %v (panic %v) only once the record lock was released and its caller cancelled", budgetRowsTFakeWatchdog, final.err, final.panicked)
				case fixtureErr != nil:
					t.FailNow()
				case got.panicked != nil:
					t.Fatalf("Stop panicked: %v; a held record lock is an error result, never a panic", got.panicked)
				case !held:
					t.Fatalf("Stop = %v with its caller live, before its first exit check after the terminate; the retirement was never reached", got.err)
				case !callerLive:
					t.Fatalf("the caller had ended when the record lock was held, at +%v; it must not have ended yet then", takenAt.Sub(launched))
				case goneAt.IsZero() || !goneAt.Before(deadline):
					t.Fatalf("Stop = %v; the exit was not seen before the caller's reported deadline at +%v (seen at +%v), so the retirement could not meet that deadline under the held lock", got.err, budgetRowsTCrossedDeadline, goneAt.Sub(launched))
				}

				if diff := gocmp.Diff(terminate, signals); diff != "" {
					t.Errorf("signals (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(known, after); diff != "" {
					t.Errorf("the record files changed while the lock was held (-seeded +held):\n%s", diff)
				}
				if diff := gocmp.Diff(known, joined); diff != "" {
					t.Errorf("the record files changed by the time the stop was joined (-seeded +joined):\n%s", diff)
				}
				if got.callerErr != nil {
					t.Errorf("the caller's context had ended (%v) when Stop returned; it must not have ended yet then", got.callerErr)
				}
				busy := got.err != nil && strings.Contains(got.err.Error(), probeBudgetTBusyText)
				switch {
				case got.err == nil:
					t.Error("Stop succeeded while the record lock was held")
				case errors.Is(got.err, ownership.ErrNotOwned) || errors.Is(got.err, ownership.ErrStillRunning):
					t.Errorf("Stop = %v; a held record lock neither disproves ownership nor confirms a survivor", got.err)
				case errors.Is(got.err, context.DeadlineExceeded) || errors.Is(got.err, context.Canceled):
					t.Errorf("Stop = %v while its caller was live; a reported deadline that was crossed is not the caller's end, and the bound's end is the store being busy", got.err)
				case !busy:
					t.Errorf("Stop = %v; want the store's busy error, %q", got.err, probeBudgetTBusyText)
				}
				if ceiling := goneAt.Add(budgetRowsTBudgetValue + budgetRowsTFakeSlack); got.at.After(ceiling) {
					t.Errorf("Stop returned at +%v; a retirement capped at the %v budget from the exit seen at +%v returns by +%v", got.at.Sub(launched), budgetRowsTBudgetValue, goneAt.Sub(launched), ceiling.Sub(launched))
				}
			})
		})
	}
}
