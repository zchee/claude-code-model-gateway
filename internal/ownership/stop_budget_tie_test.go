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
	// probeTieTBudget is the configured probe budget of the rows whose caller's deadline is far earlier than the
	// budget's end, in the variable's own spelling and as a duration.
	probeTieTBudget      = "5000"
	probeTieTBudgetValue = 5 * time.Second
	// probeTieTDeadline is the caller's deadline in those rows, from the launch: later than the exit the retirement
	// rows see 200 ms after the terminate, and far earlier than the budget's end of every wait for the record lock.
	probeTieTDeadline = 500 * time.Millisecond
	// probeTieTCapDeadline is the reported deadline of the control whose budget ends less than probeTieTWatch after it,
	// from the launch, under the 50 ms budget of budgetRowsTBudget.
	probeTieTCapDeadline = 40 * time.Millisecond
)

// probeTieTEnd is how the caller of a row ends.
type probeTieTEnd int

const (
	// probeTieTOwnTimer is an ordinary context.WithDeadline: its own timer ends it at its deadline.
	probeTieTOwnTimer probeTieTEnd = iota
	// probeTieTPublished ends at its deadline only once every other goroutine of the bubble is durably blocked, so
	// that its end comes after the acquisition's own timer for the same instant has ended the wait for the lock.
	probeTieTPublished
	// probeTieTReported reports the deadline and never ends, as a context created before a forward step of the wall
	// clock looks until its timer fires.
	probeTieTReported
)

// probeTieTCaller reports its deadline from the start and ends with context.DeadlineExceeded only when end is called.
// Err is nil exactly while Done is open.
type probeTieTCaller struct {
	context.Context
	deadline time.Time
	done     chan struct{}
	mu       sync.Mutex
	err      error
}

func (c *probeTieTCaller) Deadline() (time.Time, bool) { return c.deadline, true }

func (c *probeTieTCaller) Done() <-chan struct{} { return c.done }

func (c *probeTieTCaller) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

// end ends the caller with context.DeadlineExceeded; it may run more than once.
func (c *probeTieTCaller) end() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err == nil {
		c.err = context.DeadlineExceeded
		close(c.done)
	}
}

// TestProbeTieStopAtTheCallerDeadline decides, in fake time, the tie between a caller's deadline that is earlier than
// the probe budget and the wait for a record lock another description holds, at the reading of the record at the start
// and at the retirement of the record of a process that is gone. The wait for the lock ends on a timer of its own at
// the caller's deadline, the very instant the caller's own timer ends the caller. A caller that really ends at that
// deadline gets its own error, context.DeadlineExceeded and not the store's busy one, and has ended when the stop
// returns; one that only reports the deadline and never ends gets the busy error with the caller still live, at exactly
// the earlier of probeTieTWatch past the deadline and the budget's end. Either way nothing more is signalled
// and the record files are as they were.
//
// The outcome does not depend on which of the two timers for the same instant the bubble serves first. Once the wait
// for the lock has ended, the stop watches the caller's Done until probeTieTWatch past the reported deadline, so it is
// durably blocked with a timer pending at that later instant; the bubble's clock cannot move past the caller's
// deadline while the caller's own timer for it is pending or its callback is runnable, so the caller's end is
// published before the watch's timer can fire. The published rows force the order a real clock can give, the caller's
// end coming only after the stop has stopped moving at the deadline; the own-timer rows leave the order to the bubble.
// An external real-time watchdog stops the test binary if the bubble never finishes.
func TestProbeTieStopAtTheCallerDeadline(t *testing.T) {
	terminate := []sent{{PID: workerPID, Signal: syscall.SIGTERM}}
	tests := map[string]struct {
		// retirement holds the lock from the first exit check after the terminate instead of from the start; the
		// process survives the terminate and exits by itself budgetRowsTExitAfterTerm after it.
		retirement bool
		caller     probeTieTEnd
		// budget is the configured probe budget and its value; deadline is the caller's, from the launch.
		budget      string
		budgetValue time.Duration
		deadline    time.Duration
		// signals is every signal the stop sends in the row.
		signals []sent
	}{
		// Catches a stop that classifies the end of the wait for the lock at once, as the store being busy, when the
		// acquisition's timer was served before the caller's own timer for the same instant.
		"error: a caller ended by its own timer at a deadline earlier than the budget gets its own error at the start": {
			caller: probeTieTOwnTimer, budget: probeTieTBudget, budgetValue: probeTieTBudgetValue, deadline: probeTieTDeadline,
		},
		// Catches the same fault at the retirement.
		"error: a caller ended by its own timer at a deadline earlier than the budget gets its own error at the retirement": {
			retirement: true, caller: probeTieTOwnTimer, budget: probeTieTBudget, budgetValue: probeTieTBudgetValue, deadline: probeTieTDeadline, signals: terminate,
		},
		// Catches a stop that does not wait for the caller's end after the wait for the lock ended at the caller's
		// deadline: here that end always comes after the stop has stopped moving at the deadline.
		"error: a caller whose end is published after the stop stopped at its deadline gets its own error at the start": {
			caller: probeTieTPublished, budget: probeTieTBudget, budgetValue: probeTieTBudgetValue, deadline: probeTieTDeadline,
		},
		// Catches the same fault at the retirement.
		"error: a caller whose end is published after the stop stopped at its deadline gets its own error at the retirement": {
			retirement: true, caller: probeTieTPublished, budget: probeTieTBudget, budgetValue: probeTieTBudgetValue, deadline: probeTieTDeadline, signals: terminate,
		},
		// Control: the same deadline only reported, by a caller that never ends, is the store being busy. Catches a
		// watch that reports the caller's error for a caller that has not ended, and one that waits past the deadline
		// for longer than probeTieTWatch.
		"error: a caller that only reports a deadline earlier than the budget gets the busy error at the start": {
			caller: probeTieTReported, budget: probeTieTBudget, budgetValue: probeTieTBudgetValue, deadline: probeTieTDeadline,
		},
		// Control at the retirement.
		"error: a caller that only reports a deadline earlier than the budget gets the busy error at the retirement": {
			retirement: true, caller: probeTieTReported, budget: probeTieTBudget, budgetValue: probeTieTBudgetValue, deadline: probeTieTDeadline, signals: terminate,
		},
		// Control whose budget ends less than probeTieTWatch after the reported deadline. Catches a watch that waits
		// past the budget's end.
		"error: a caller that only reports a deadline just before the budget's end gets the busy error by that end": {
			caller: probeTieTReported, budget: budgetRowsTBudget, budgetValue: budgetRowsTBudgetValue, deadline: probeTieTCapDeadline,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			watchdog := time.AfterFunc(budgetRowsTRealWatchdog, func() {
				probeBudgetTAbort(fmt.Sprintf("the caller deadline tie row did not finish within %v of real time", budgetRowsTRealWatchdog))
			})
			defer watchdog.Stop()
			synctest.Test(t, func(t *testing.T) {
				path := stateRoot(t)
				root := probeBudgetTPin(t, path)
				h := newHost(workerSample(workerPID))
				expected := recordFor(path, workerSample(workerPID), roleWorker, workerPort)
				seed(t, path, workerName, expected)
				known := probeBudgetTKnow(t, root.dir, workerName+".pid.json", workerName+".pid")
				a := authorityOn(path, h)
				a.Probe = probeBudgetTProbe(tt.budget)
				if tt.retirement {
					p := h.processes[workerPID]
					p.survives[syscall.SIGTERM] = true
					p.exitAfterTerm = budgetRowsTExitAfterTerm
				} else {
					probeBudgetTStaleMirror(t, root, workerName, known)
					root.take(t.Context())
					if held, _, _, err := root.state(); !held || err != nil {
						t.Fatalf("the row could not hold the record lock before the stop: %v", err)
					}
				}
				launched := time.Now()
				deadline := launched.Add(tt.deadline)
				var (
					ctx     context.Context
					cancel  context.CancelFunc
					publish func()
				)
				switch tt.caller {
				case probeTieTOwnTimer:
					ctx, cancel = context.WithDeadline(t.Context(), deadline)
				case probeTieTPublished:
					c := &probeTieTCaller{Context: t.Context(), deadline: deadline, done: make(chan struct{})}
					ctx, cancel, publish = c, c.end, c.end
				default:
					// The caller is cancellable only so that the teardown can end it; nothing else ever does.
					live, stop := context.WithCancel(t.Context())
					ctx, cancel = staleDeadlineContext{Context: live, deadline: deadline}, stop
				}
				defer cancel()
				watch := &budgetRowsTExitWatch{fakeHost: h, root: root, caller: ctx}
				if tt.retirement {
					a.Processes = watch
				}
				call := probeBudgetTStart(func() probeBudgetTStopped {
					o := capture(func() error { return a.Stop(ctx, workerName, expected) })
					return probeBudgetTStopped{outcome: o, callerErr: ctx.Err(), at: time.Now()}
				})
				release := func() {
					root.release()
					cancel()
				}
				t.Cleanup(func() { call.join(release, "Stop") })
				if publish != nil {
					time.Sleep(time.Until(deadline))
					synctest.Wait()
					publish()
				}

				got, returned := call.wait(budgetRowsTFakeWatchdog)
				held, takenAt, callerLive, _ := root.state()
				// Observed while the lock is still held: nothing may have been done under it.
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
				anchor := launched
				if tt.retirement {
					anchor = watch.gone()
				}
				t.Logf("Stop returned at +%v: %v (panic %v); the caller's deadline was +%v; the acquisition started at +%v; the lock was held at +%v; events: %s", final.at.Sub(launched), final.err, final.panicked, tt.deadline, anchor.Sub(launched), takenAt.Sub(launched), describe(h.snapshot()))
				switch {
				case !returned:
					t.Fatalf("Stop was still waiting %v of fake time after it started; it returned %v (panic %v) only once the record lock was released and its caller ended", budgetRowsTFakeWatchdog, final.err, final.panicked)
				case fixtureErr != nil:
					t.FailNow()
				case got.panicked != nil:
					t.Fatalf("Stop panicked: %v; a held record lock is an error result, never a panic", got.panicked)
				case !held:
					t.Fatalf("Stop = %v with its caller live, before its first exit check after the terminate; the retirement was never reached", got.err)
				case !callerLive:
					t.Fatalf("the caller had ended when the record lock was held, at +%v; it must not have ended yet then", takenAt.Sub(launched))
				case tt.retirement && (anchor.IsZero() || !anchor.Before(deadline)):
					t.Fatalf("Stop = %v; the exit was not seen before the caller's deadline at +%v (seen at +%v), so the retirement could not meet that deadline under the held lock", got.err, tt.deadline, anchor.Sub(launched))
				}

				if diff := gocmp.Diff(tt.signals, signals); diff != "" {
					t.Errorf("signals (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(known, after); diff != "" {
					t.Errorf("the record files changed while the lock was held (-seeded +held):\n%s", diff)
				}
				if diff := gocmp.Diff(known, joined); diff != "" {
					t.Errorf("the record files changed by the time the stop was joined (-seeded +joined):\n%s", diff)
				}
				busy := got.err != nil && strings.Contains(got.err.Error(), probeBudgetTBusyText)
				callerError := errors.Is(got.err, context.DeadlineExceeded) || errors.Is(got.err, context.Canceled)
				if errors.Is(got.err, ownership.ErrNotOwned) || errors.Is(got.err, ownership.ErrStillRunning) {
					t.Errorf("Stop = %v; a held record lock neither disproves ownership nor confirms a survivor", got.err)
				}
				watchEnd := deadline.Add(probeTieTWatch)

				if tt.caller == probeTieTReported {
					if got.callerErr != nil {
						t.Errorf("the caller's context had ended (%v) when Stop returned; it never ends in this row", got.callerErr)
					}
					switch {
					case got.err == nil:
						t.Error("Stop succeeded while the record lock was held")
					case callerError:
						t.Errorf("Stop = %v while its caller was live; a reported deadline that was reached is not the caller's end, and the wait's end is the store being busy", got.err)
					case !busy:
						t.Errorf("Stop = %v; want the store's busy error, %q", got.err, probeBudgetTBusyText)
					}
					// The watch ends exactly at the earlier of probeTieTWatch past the deadline and the budget's end, and
					// nothing after it waits, so in fake time the stop returns at that very instant.
					want := watchEnd
					if budgetEnd := anchor.Add(tt.budgetValue); budgetEnd.Before(want) {
						want = budgetEnd
					}
					if !got.at.Equal(want) {
						t.Errorf("Stop returned at +%v; a caller that never ends is watched until %v past its deadline at +%v, never past the budget's end at +%v, so the stop returns at exactly +%v", got.at.Sub(launched), probeTieTWatch, tt.deadline, anchor.Add(tt.budgetValue).Sub(launched), want.Sub(launched))
					}
					return
				}

				if !errors.Is(got.err, context.DeadlineExceeded) || busy {
					t.Errorf("Stop = %v; a wait that the caller's deadline ended, with the caller really ended at that deadline, has the caller's error, not the store's busy one", got.err)
				}
				if !errors.Is(got.callerErr, context.DeadlineExceeded) {
					t.Errorf("the caller's context was %v when Stop returned %v; the caller's error comes only once the caller has ended", got.callerErr, got.err)
				}
				if got.at.After(watchEnd) {
					t.Errorf("Stop returned at +%v; the caller ended at its deadline at +%v, so the stop returns by +%v", got.at.Sub(launched), tt.deadline, watchEnd.Sub(launched))
				}
			})
		})
	}
}
