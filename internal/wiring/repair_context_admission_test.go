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

package wiring

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

// repairCtxTPrunedRegistry is the registry after its only entry, a missing directory, is pruned.
const repairCtxTPrunedRegistry = "{\n  \"projects\": []\n}\n"

// The bounds of the admission rows, all in real time.
const (
	// repairCtxTStoreDeadline is the real deadline of the repair's context.
	repairCtxTStoreDeadline = 5 * time.Second
	// repairCtxTSettle ends the wait for the admission (at the deadline plus this) and is the watch kept after the
	// expiry with the write still held. The watch is a bounded observation, never a proof that the repair joins.
	repairCtxTSettle = 500 * time.Millisecond
	// repairCtxTReturnMargin is the time from the release within which the fault-free real writer is expected to let
	// the repair return. Exceeding it ends the row inconclusive for timing, not with a contract violation.
	repairCtxTReturnMargin = 5 * time.Second
	// repairCtxTJoinBound is the longest the row waits for the return after the release, and the longest the
	// teardown waits for the repair goroutine and every admitted writer call together.
	repairCtxTJoinBound = 10 * time.Second
	// repairCtxTTerminated is the status the test binary exits with when the teardown's join bound expires: a
	// possibly live writer must not return to the suite.
	repairCtxTTerminated = 3
)

// repairCtxTState is what the row observed at one moment.
type repairCtxTState struct {
	Registry string
	Shared   string
	Receipts []string
}

// repairCtxTLongest is the longest registry literal of the fixture: reads bounded by it truncate no known state.
func (f repairCtxTFixture) repairCtxTLongest() string {
	return slices.MaxFunc([]string{f.stale, repairCtxTPrunedRegistry, f.appended}, func(a, b string) int { return cmp.Compare(len(a), len(b)) })
}

// state observes the registry, the shared settings and the receipts so far.
func (f repairCtxTFixture) state(reports *repairCtxTReports) repairCtxTState {
	lines, _ := reports.snapshot()
	return repairCtxTState{
		Registry: repairCtxTObserve(f.stateDir, repairCtxTRegistryName, f.repairCtxTLongest()),
		Shared:   repairCtxTObserve(f.projectDir, repairCtxTSharedName, repairCtxTOrphan),
		Receipts: lines,
	}
}

// repairCtxTHook is one row's substitute for the store's registry writer. It refuses an unexpected destination or
// project list before anything opens it, identifies the prune and the append by their project lists (never by call
// count), holds only the first call of the selected write until the row releases it, and delegates every admitted call
// to the real writer. After the row closes it, every new call is refused without delegating.
type repairCtxTHook struct {
	registry string
	// lists maps each expected project list, as its JSON text, to the write it identifies.
	lists    map[string]string
	selected string
	deadline time.Time
	arrived  chan struct{}
	release  chan struct{}

	// mu governs everything below, the release and the closing.
	mu sync.Mutex
	// calls lists every call in order: the identified write, or a description of a refused one.
	calls            []string
	closed, held     bool
	live, holding    bool
	releasedAt       time.Time
	releaseOnce      sync.Once
	refusedSomething bool
	// active counts the admitted calls that have not yet returned from the real writer.
	active int
	// drained is made by close and closed, under mu, at the one moment when admission is closed and active is zero.
	drained chan struct{}
}

// errRepairCtxTRefused is what the hook returns for a call it does not delegate.
var errRepairCtxTRefused = errors.New("the test refused a registry replacement it did not expect")

func (h *repairCtxTHook) write(file string, projects []string) error {
	h.mu.Lock()
	list := fmt.Sprintf("%q", projects)
	kind, known := h.lists[list]
	switch {
	case h.closed:
		h.calls = append(h.calls, "refused after close: "+list)
		h.refusedSomething = true
		h.mu.Unlock()
		return errRepairCtxTRefused
	case file != h.registry || !known:
		h.calls = append(h.calls, fmt.Sprintf("refused unexpected destination %q or list %s", file, list))
		h.refusedSomething = true
		h.mu.Unlock()
		return errRepairCtxTRefused
	}
	h.calls = append(h.calls, kind)
	h.active++
	defer h.finish()
	hold := kind == h.selected && !h.holding
	if hold {
		// The acknowledgement and the held state change together, under the lock.
		h.holding, h.held, h.live = true, true, time.Now().Before(h.deadline)
		close(h.arrived)
	}
	h.mu.Unlock()
	if hold {
		<-h.release
	}
	return writeRegistry(file, projects)
}

// open releases the held write once, recording the release time at the locked transition.
func (h *repairCtxTHook) open() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.releaseOnce.Do(func() {
		h.held, h.releasedAt = false, time.Now()
		close(h.release)
	})
}

// stillHeld reports, under the hook's lock, whether the selected write is still held.
func (h *repairCtxTHook) stillHeld() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.held
}

// finish ends one admitted call after the real writer returned, and signals drained if admission is closed and it was the
// last active call.
func (h *repairCtxTHook) finish() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.active--
	if h.closed && h.active == 0 {
		close(h.drained)
	}
}

// close refuses every later call and makes the drained signal, signalling it at once when no admitted call is active.
// Calls already admitted go on delegating; the last of them signals drained. No call is admitted after close, so active
// reaches zero after close at most once and drained is closed exactly once.
func (h *repairCtxTHook) close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	h.closed, h.drained = true, make(chan struct{})
	if h.active == 0 {
		close(h.drained)
	}
}

// record reports the calls so far and whether any was refused.
func (h *repairCtxTHook) record() ([]string, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.calls), h.refusedSomething
}

// repairCtxTTimed is a repair's result with the time its own goroutine recorded when the call returned.
type repairCtxTTimed struct {
	repairCtxTResult
	at time.Time
}

// repairCtxTAwait waits for the repair's result for at most bound, and takes a result that is ready when the bound
// ends.
func repairCtxTAwait(done <-chan repairCtxTTimed, bound time.Duration) (repairCtxTTimed, bool) {
	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case result := <-done:
		return result, true
	case <-timer.C:
		select {
		case result := <-done:
			return result, true
		default:
			return repairCtxTTimed{}, false
		}
	}
}

// repairCtxTTeardown is the end of every admission row, deferred before the repair starts: it releases the held write
// once, closes the hook to new calls, and waits for both the repair goroutine and every hook call already admitted to
// finish delegating to the real writer. Only then may the row's cleanup or the next row begin. When the join bound
// expires, both signals are checked again directly; only a completion that remains unconfirmed then writes a non-passing
// INCONCLUSIVE diagnostic and ends the test binary, so that no writer that may still be live returns to the suite; the
// venue runner owns the fixture files left behind.
func repairCtxTTeardown(t *testing.T, h *repairCtxTHook, finished <-chan struct{}) {
	h.open()
	h.close()
	timer := time.NewTimer(repairCtxTJoinBound)
	defer timer.Stop()
	wait := func(signal <-chan struct{}) bool {
		select {
		case <-signal:
			return true
		case <-timer.C:
			return false
		}
	}
	if wait(finished) && wait(h.drained) {
		return
	}
	// The timer fired, possibly beside a signal that was already given: a closed channel stays ready, so check both again.
	if repairCtxTGiven(finished) && repairCtxTGiven(h.drained) {
		return
	}
	calls, _ := h.record()
	fmt.Fprintf(os.Stderr, "INCONCLUSIVE: %s: the repair goroutine or an admitted registry write did not finish within %v of the teardown; a writer may still be live, so the test binary ends here (calls so far: %q)\n", t.Name(), repairCtxTJoinBound, calls)
	os.Exit(repairCtxTTerminated)
}

// repairCtxTGiven reports, without waiting, whether signal has been closed.
func repairCtxTGiven(signal <-chan struct{}) bool {
	select {
	case <-signal:
		return true
	default:
		return false
	}
}

func TestRepairContextRegistryAdmission(t *testing.T) {
	tests := map[string]struct {
		// selected names the held write.
		selected string
		// appendHeld holds the append (the registry already pruned) instead of the prune (the registry still stale).
		appendHeld bool
	}{
		// Catches a repair that admits the append after the deadline expired during the prune, makes the append's
		// cancellation check before the prune, invents a registration receipt for a prune, returns while the admitted
		// prune is still outstanding, invokes the writer again for the refused append, or publishes the prune without
		// the selected writer.
		"success: an expiry while the prune is admitted publishes the prune and admits no append": {
			selected: "prune",
		},
		// Catches a repair that reports the registration before the append is published, loses or repeats the receipt
		// of the committed append, ignores the admitted append's result once the deadline passed, invokes the writer
		// twice for the append, edits the shared settings after the expiry, or returns while the admitted append is
		// still outstanding. The registry is inspected from inside the reporter, which the final bytes cannot replace.
		"success: an expiry while the append is admitted publishes the append and reports it once": {
			selected:   "append",
			appendHeld: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := repairCtxTNew(t, repairCtxTWiredLocal, repairCtxTOrphan)
			hold, earlier, wantRegistry, wantCalls := f.stale, []string{f.stale}, repairCtxTPrunedRegistry, []string{"prune"}
			var wantReports, wantAtReceipt []string
			if tt.appendHeld {
				hold, earlier, wantRegistry, wantCalls = repairCtxTPrunedRegistry, []string{f.stale, repairCtxTPrunedRegistry}, f.appended, []string{"prune", "append"}
				wantReports, wantAtReceipt = []string{f.registered()}, []string{f.appended}
			}

			deadline := time.Now().Add(repairCtxTStoreDeadline)
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			defer cancel()
			h := &repairCtxTHook{
				registry: filepath.Join(f.home, ".claude", "claude-model-gateway", repairCtxTRegistryName),
				lists:    map[string]string{fmt.Sprintf("%q", []string{}): "prune", fmt.Sprintf("%q", []string{f.project}): "append"},
				selected: tt.selected,
				deadline: deadline,
				arrived:  make(chan struct{}),
				release:  make(chan struct{}),
			}
			f.store.registryWriter = h.write
			reports := &repairCtxTReports{observe: func(int) string {
				return repairCtxTObserve(f.stateDir, repairCtxTRegistryName, f.repairCtxTLongest())
			}}
			done, finished := make(chan repairCtxTTimed, 1), make(chan struct{})
			defer repairCtxTTeardown(t, h, finished)
			go func() {
				defer close(finished)
				result := repairCtxTCall(func() error { return f.store.RepairContext(ctx, reports.report) })
				done <- repairCtxTTimed{result, time.Now()}
			}()

			// Wait for the admission until the deadline plus the settle time; a later admission could not be live.
			var result repairCtxTTimed
			returned, returnedWhileHeld := false, false
			bound := time.NewTimer(time.Until(deadline) + repairCtxTSettle)
			select {
			case <-h.arrived:
			case result = <-done:
				select {
				case <-h.arrived:
					// A return that races the acknowledgement of the held write is still the witness of a premature return.
					returned, returnedWhileHeld = true, h.stillHeld()
				default:
					final := repairCtxTObserve(f.stateDir, repairCtxTRegistryName, f.repairCtxTLongest())
					calls, _ := h.record()
					switch {
					case result.panicked != nil:
						t.Fatalf("the repair panicked before the %s was admitted: %v", tt.selected, result.panicked)
					case !slices.Contains(earlier, final):
						t.Fatalf("the repair changed the registry to %q without invoking the selected writer for the %s; writer calls %q", final, tt.selected, calls)
					case errors.Is(result.err, context.DeadlineExceeded):
						t.Fatalf("INCONCLUSIVE: the deadline ended the repair (%v) before the %s was admitted; writer calls %q", result.err, tt.selected, calls)
					default:
						t.Fatalf("the repair returned %v before the %s was admitted; registry %q, writer calls %q", result.err, tt.selected, final, calls)
					}
				}
			case <-bound.C:
				select {
				case <-h.arrived:
				default:
					calls, _ := h.record()
					t.Fatalf("INCONCLUSIVE: the admission window was missed: the %s was not admitted within %v of the deadline; writer calls %q", tt.selected, repairCtxTSettle, calls)
				}
			}
			bound.Stop()
			h.mu.Lock()
			live := h.live
			h.mu.Unlock()
			if !live {
				t.Fatalf("INCONCLUSIVE: the %s was admitted only after the deadline had passed, so the admission window was not exercised", tt.selected)
			}
			repairCtxTCheck(t, "state when the "+tt.selected+" is admitted", repairCtxTState{Registry: hold, Shared: repairCtxTOrphan}, f.state(reports))

			// Keep the hold through the actual expiry before observing anything that depends on it.
			if !returned {
				select {
				case <-ctx.Done():
				case result = <-done:
					returned, returnedWhileHeld = true, h.stillHeld()
				}
			}
			<-ctx.Done()
			if !returned {
				// A bounded observation: silence here proves no join.
				if result, returned = repairCtxTAwait(done, repairCtxTSettle); returned {
					returnedWhileHeld = h.stillHeld()
				}
			}
			repairCtxTCheck(t, "state after the expiry, the "+tt.selected+" still held", repairCtxTState{Registry: hold, Shared: repairCtxTOrphan}, f.state(reports))

			h.open()
			if returnedWhileHeld {
				t.Errorf("the repair returned %v while the admitted %s was still held", result.err, tt.selected)
			} else if returned {
				t.Errorf("the repair returned %v before the %s was released", result.err, tt.selected)
			}
			if !returned {
				if result, returned = repairCtxTAwait(done, repairCtxTJoinBound); !returned {
					t.Fatalf("INCONCLUSIVE: the released repair did not return within %v", repairCtxTJoinBound)
				}
				h.mu.Lock()
				since := result.at.Sub(h.releasedAt)
				h.mu.Unlock()
				if since > repairCtxTReturnMargin {
					t.Errorf("INCONCLUSIVE for timing, not a contract violation: the repair returned %v after the release, beyond the margin of %v", since, repairCtxTReturnMargin)
				}
			}
			repairCtxTCheckErr(t, result.repairCtxTResult, context.DeadlineExceeded)
			repairCtxTCheck(t, "state after the return", repairCtxTState{Registry: wantRegistry, Shared: repairCtxTOrphan, Receipts: wantReports}, f.state(reports))
			_, atReceipt := reports.snapshot()
			repairCtxTCheck(t, "registry seen by each receipt", wantAtReceipt, atReceipt)
			calls, refused := h.record()
			if refused {
				t.Errorf("the repair made a registry replacement the row refused: writer calls %q", calls)
			}
			repairCtxTCheck(t, "writer calls, one per admitted write", wantCalls, calls)
		})
	}
}
