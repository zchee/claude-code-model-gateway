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

package proxyrecovery_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery"
)

// recov2TStillRunning returns a new error of the kind a stop returns when a fresh sample after the signal shows the
// proxy still running in the same lifetime, wrapped as the authority's callers wrap it. Each call returns a distinct
// value, so that a test can check that the monitor passes on the very error the collaborator returned.
func recov2TStillRunning() error {
	return fmt.Errorf("stop the recorded proxy: %w", ownership.ErrStillRunning)
}

// recov2TRecords returns n copies of the whole record of the proxy with process number pid.
func recov2TRecords(pid, n int) []procinfo.Record {
	return slices.Repeat([]procinfo.Record{proxyRecord(pid)}, n)
}

// TestStopFailedOwnStop decides a stop of the monitor's own proxy that fails while Stop's caller is still waiting:
// the proxy is still running, so the cleanup is not finished. Stop returns the error the stop returned, a caller that
// joined the failing stop gets it too, and each later Stop tries again with the same whole record until one
// succeeds; only then does Stop report success and stop doing anything. A failed release check after a stop that
// succeeded is not such a failure: it is ignored, as TestStop decides.
func TestStopFailedOwnStop(t *testing.T) {
	tests := map[string]struct {
		// failures is how many stops of the proxy fail before one succeeds.
		failures int
		// overlap holds the first, failing stop until a second Stop caller has joined it.
		overlap bool
	}{
		"error: one failed stop is reported and the next Stop stops the proxy": {failures: 1},
		"error: two failed stops are each reported before a Stop succeeds":     {failures: 2},
		"error: a Stop that joined the failing stop gets its error as well":    {failures: 1, overlap: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				w := newWorld(t)
				w.answers(false)
				w.listens(false)
				m := newMonitor(t, w.options(true))
				tick(t, m)
				w.sequence()
				w.journal()
				h := newHeldCall(t)
				var attempts int
				// injected lists the errors the failing stops returned, in order.
				var injected []error
				w.set(func(b *behaviour) {
					b.stopOwned = func(ctx context.Context, r procinfo.Record) error {
						w.mu.Lock()
						attempts++
						n := attempts
						w.mu.Unlock()
						if n == 1 && tt.overlap {
							h.wait(ctx, false)
						}
						if n <= tt.failures {
							err := recov2TStillRunning()
							w.mu.Lock()
							injected = append(injected, err)
							w.mu.Unlock()
							return err
						}
						w.exit(r.PID)
						return nil
					}
				})
				failure := func(i int) error {
					w.mu.Lock()
					defer w.mu.Unlock()
					if i >= len(injected) {
						t.Fatalf("test precondition: only %d stops failed, want a failure for Stop %d", len(injected), i+1)
					}
					return injected[i]
				}
				for i := range tt.failures {
					first := goStop(m, t.Context())
					var second *pending[struct{}]
					if tt.overlap && i == 0 {
						await(t, h.in, "the stop of the monitor's own proxy")
						synctest.Wait()
						second = goStop(m, t.Context())
						synctest.Wait()
						if first.finished() || second.finished() {
							t.Errorf("a Stop returned while the stop of the proxy was held: first %v, second %v", first.finished(), second.finished())
						}
						h.release()
					}
					_, err := first.result(t, "Stop")
					if want := failure(i); !errors.Is(err, want) {
						t.Errorf("Stop %d, whose stop of the proxy failed with %v, returned %v; want an error that is or wraps the one the stop returned", i+1, want, err)
					}
					if second != nil {
						if _, err := second.result(t, "the Stop that joined"); !errors.Is(err, failure(i)) {
							t.Errorf("the Stop that joined the failing stop returned %v; want an error that is or wraps %v", err, failure(i))
						}
					}
					if c := w.child(900); c == nil || c.exited() {
						t.Fatal("test precondition: the proxy whose stop failed is no longer running")
					}
					if diff := gocmp.Diff(recov2TRecords(900, i+1), w.stops()); diff != "" {
						t.Errorf("records stopped after %d failing Stops (-want +got):\n%s", i+1, diff)
					}
					if diff := gocmp.Diff([]string{"stop-owned:900"}, w.sequence()); diff != "" {
						t.Errorf("calls of failing Stop %d, whose proxy is still running: no release check (-want +got):\n%s", i+1, diff)
					}
					// The monitor stays stopped: a tick asks nothing, whatever is left of the cleanup.
					if res, err := goRecover(m, t.Context()).result(t, "Recover after a failed Stop"); err != nil || res.State != proxyrecovery.Stopped {
						t.Errorf("Recover after a failed Stop = %+v, %v; want stopped", res, err)
					}
					if got := w.sequence(); len(got) != 0 {
						t.Errorf("Recover after a failed Stop called %q", got)
					}
				}
				if err := stop(t, m); err != nil {
					t.Errorf("the Stop after %d failed stops: %v", tt.failures, err)
				}
				if diff := gocmp.Diff([]string{"stop-owned:900", "wait-release"}, w.sequence()); diff != "" {
					t.Errorf("calls of the Stop that succeeds (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(recov2TRecords(900, tt.failures+1), w.stops()); diff != "" {
					t.Errorf("records stopped in all (-want +got):\n%s", diff)
				}
				if !w.child(900).exited() {
					t.Error("the proxy is still running after the Stop that succeeded")
				}
				if err := stop(t, m); err != nil {
					t.Errorf("a Stop after the cleanup finished: %v", err)
				}
				if got := w.sequence(); len(got) != 0 {
					t.Errorf("a Stop after the cleanup finished called %q", got)
				}
				if got := w.journal(); len(got) != 0 {
					t.Errorf("the Stops journaled %v", got)
				}
			})
		})
	}
}

// TestStopResumesInterruptedCleanup decides the cleanup of a Stop whose caller's context ends after the stop of the
// monitor's own proxy has succeeded and before the check of the port's release has finished. The caller returns its
// context's error at once, while the cleanup is unfinished. Its departure does not cancel the cleanup: a release
// check on a live context is made without any other Stop. A later Stop with a live context joins that work and does
// not succeed before the check has finished. Across both calls the proxy is stopped once, by its whole record,
// and one release check on a live context completes; which of the two callers was waiting when that check ran is not
// decided, so a monitor may finish the cleanup on its own after the first caller left or leave it to the next caller,
// and neither is the number of release checks on an ended context that come first; no call is assigned to either
// caller.
// The context is ended inside the stop itself, just before the stop reports success. The release check is held until
// the test lets it go; a check made on an ended context answers false at once, as a bounded check that honours its
// context does, and does not count as the completed check. A proxy whose stop succeeded may exit late, so the cleanup
// also completes for a proxy that has not exited yet, without stopping it again.
func TestStopResumesInterruptedCleanup(t *testing.T) {
	tests := map[string]struct {
		// exit is when the proxy exits: inside its stop, between the two Stops, or not before the second Stop returned.
		exit string
	}{
		"success: the proxy had not exited when the context ended and exits before the next Stop":  {exit: "between"},
		"success: the proxy had not exited when the context ended nor when the next Stop returned": {exit: "late"},
		"success: the proxy had exited when the context ended":                                     {exit: "in stop"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				w := newWorld(t)
				w.answers(false)
				w.listens(false)
				m := newMonitor(t, w.options(true))
				tick(t, m)
				w.sequence()
				w.journal()
				ctx, cancel := context.WithCancel(t.Context())
				t.Cleanup(cancel)
				held := newHeldCall(t)
				// ended counts release checks made on an ended context; completed counts live ones that finished.
				var ended, completed int
				w.set(func(b *behaviour) {
					b.stopOwned = func(_ context.Context, r procinfo.Record) error {
						if tt.exit == "in stop" {
							w.exit(r.PID)
						}
						cancel()
						return nil
					}
					b.waitRelease = func(ctx context.Context) bool {
						if ctx.Err() == nil {
							held.until(ctx)
						}
						w.mu.Lock()
						defer w.mu.Unlock()
						if ctx.Err() != nil {
							ended++
							return false
						}
						completed++
						return true
					}
				})
				counts := func() (int, int) {
					w.mu.Lock()
					defer w.mu.Unlock()
					return ended, completed
				}
				first := goStop(m, ctx)
				synctest.Wait()
				if !first.finished() {
					t.Fatal("Stop still waits after its context ended during the stop of its own proxy")
				}
				if _, err := first.result(t, "the first Stop"); !errors.Is(err, context.Canceled) {
					t.Errorf("the first Stop, whose cleanup is unfinished, returned %v; want context.Canceled", err)
				}
				firstCalls := w.sequence()
				all := slices.Clone(firstCalls)
				endedChecks, done := counts()
				t.Logf("calls of the first Stop: %q; release checks on an ended context: %d", firstCalls, endedChecks)
				if done != 0 {
					t.Fatalf("test precondition: %d release checks completed while the check was held", done)
				}
				if tt.exit == "between" {
					w.exit(900)
					synctest.Wait()
				}
				// Caller departure does not cancel the cleanup: its release check is made on a live context before any
				// other Stop is called.
				await(t, held.in, "the cleanup's release check on a live context, before any other Stop")
				second := goStop(m, t.Context())
				synctest.Wait()
				if second.finished() {
					t.Error("the second Stop returned while the release check on a live context was held")
				}
				if _, done := counts(); done != 0 {
					t.Errorf("%d release checks completed while the check was held", done)
				}
				held.release()
				if _, err := second.result(t, "the second Stop"); err != nil {
					t.Errorf("the second Stop: %v", err)
				}
				secondCalls := w.sequence()
				t.Logf("calls of the second Stop: %q", secondCalls)
				all = append(all, secondCalls...)
				if n := len(slices.DeleteFunc(slices.Clone(all), func(c string) bool { return c == "stop-owned:900" || c == "wait-release" })); n != 0 {
					t.Errorf("the two Stops made calls other than the stop of the proxy and release checks: %q", all)
				}
				if _, done := counts(); done != 1 {
					t.Errorf("release checks on a live context that completed in all = %d, want 1", done)
				}
				if diff := gocmp.Diff([]procinfo.Record{proxyRecord(900)}, w.stops()); diff != "" {
					t.Errorf("records stopped in all (-want +got):\n%s", diff)
				}
				if exited := w.child(900).exited(); exited != (tt.exit != "late") {
					t.Fatalf("test precondition: the proxy has exited = %v after the second Stop, want %v", exited, tt.exit != "late")
				}
				if err := stop(t, m); err != nil {
					t.Errorf("a Stop after the cleanup finished: %v", err)
				}
				if got := w.sequence(); len(got) != 0 {
					t.Errorf("a Stop after the cleanup finished called %q", got)
				}
				if _, done := counts(); done != 1 {
					t.Errorf("release checks on a live context that completed in all = %d after a third Stop, want 1", done)
				}
				if res, err := goRecover(m, t.Context()).result(t, "Recover after Stop"); err != nil || res.State != proxyrecovery.Stopped {
					t.Errorf("Recover after Stop = %+v, %v; want stopped", res, err)
				}
				if got := w.sequence(); len(got) != 0 {
					t.Errorf("Recover after Stop called %q", got)
				}
				if got := w.journal(); len(got) != 0 {
					t.Errorf("the Stops journaled %v", got)
				}
			})
		})
	}
}

// TestStopOwesReleaseAfterFailedStop decides a Stop whose stop of the monitor's own proxy failed, after which that
// proxy exits: the stop was tried, so the check of the port's release is still owed, although nothing is left to
// stop. The first Stop returns the stop's error; once the proxy has exited, the next Stop makes exactly one release
// check and no second stop, and succeeds whatever the check answers; a Stop after it makes no call. A proxy that
// exited before any stop was tried owes nothing, as TestStop decides.
func TestStopOwesReleaseAfterFailedStop(t *testing.T) {
	tests := map[string]struct {
		// released is the answer of the release check.
		released bool
	}{
		"success: the owed release check reports the port free":       {released: true},
		"success: the owed release check reports the port still held": {released: false},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				w := newWorld(t)
				w.answers(false)
				w.listens(false)
				m := newMonitor(t, w.options(true))
				tick(t, m)
				w.sequence()
				w.journal()
				injected := recov2TStillRunning()
				w.set(func(b *behaviour) {
					b.stopOwned = func(context.Context, procinfo.Record) error { return injected }
					b.waitRelease = func(context.Context) bool { return tt.released }
				})
				if err := stop(t, m); !errors.Is(err, injected) {
					t.Errorf("the Stop whose stop of the proxy failed returned %v; want an error that is or wraps %v", err, injected)
				}
				if diff := gocmp.Diff([]string{"stop-owned:900"}, w.sequence()); diff != "" {
					t.Errorf("calls of the failing Stop, whose proxy is still running: no release check (-want +got):\n%s", diff)
				}
				w.exit(900)
				synctest.Wait()
				// The exit alone makes no call: the owed check belongs to the next Stop.
				if got := w.sequence(); len(got) != 0 {
					t.Errorf("the proxy's exit led to calls %q before any Stop", got)
				}
				if err := stop(t, m); err != nil {
					t.Errorf("the Stop after the proxy exited: %v", err)
				}
				if diff := gocmp.Diff([]string{"wait-release"}, w.sequence()); diff != "" {
					t.Errorf("calls of the Stop after the proxy exited (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff([]procinfo.Record{proxyRecord(900)}, w.stops()); diff != "" {
					t.Errorf("records stopped in all (-want +got):\n%s", diff)
				}
				if err := stop(t, m); err != nil {
					t.Errorf("a Stop after the cleanup finished: %v", err)
				}
				if got := w.sequence(); len(got) != 0 {
					t.Errorf("a Stop after the cleanup finished called %q", got)
				}
				if got := w.journal(); len(got) != 0 {
					t.Errorf("the Stops journaled %v", got)
				}
			})
		})
	}
}

// TestStopCancelledDuringCleanupCheck decides a Stop whose caller's context ends after the cleanup's release check
// on a live context has entered. The caller returns its context's error at once; its departure does not cancel the
// cleanup. Every check's outcome is recorded: either the check continues on its own context and completes, or it is
// cut short by the caller and exactly one check on a context of its own completes later, possibly after a timer; no
// other Stop is called before that completion, which the test awaits. Nothing else is called, and a later Stop then
// returns nil and calls nothing.
func TestStopCancelledDuringCleanupCheck(t *testing.T) {
	tests := map[string]struct {
		// exits makes the stop end the proxy; otherwise it is still running after its stop.
		exits bool
	}{
		"success: the proxy exited in its stop":        {exits: true},
		"success: the proxy still runs after its stop": {},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				w := newWorld(t)
				w.answers(false)
				w.listens(false)
				m := newMonitor(t, w.options(true))
				tick(t, m)
				w.sequence()
				w.journal()
				ctx, cancel := context.WithCancel(t.Context())
				t.Cleanup(cancel)
				held := newHeldCall(t)
				// outcomes lists every release check as it returns: cut short by an ended context, or completed.
				var outcomes []string
				completed := make(chan struct{})
				var completeOnce sync.Once
				w.set(func(b *behaviour) {
					b.stopOwned = func(_ context.Context, r procinfo.Record) error {
						if tt.exits {
							w.exit(r.PID)
						}
						return nil
					}
					b.waitRelease = func(ctx context.Context) bool {
						held.until(ctx)
						w.mu.Lock()
						defer w.mu.Unlock()
						if ctx.Err() != nil {
							outcomes = append(outcomes, "cut short")
							return false
						}
						outcomes = append(outcomes, "completed")
						completeOnce.Do(func() { close(completed) })
						return true
					}
				})
				first := goStop(m, ctx)
				await(t, held.in, "the cleanup's release check")
				synctest.Wait()
				if first.finished() {
					t.Fatal("Stop returned while its cleanup's release check was held")
				}
				cancel()
				synctest.Wait()
				if !first.finished() {
					t.Fatal("Stop still waits after its context ended during the cleanup's release check")
				}
				if _, err := first.result(t, "the cancelled Stop"); !errors.Is(err, context.Canceled) {
					t.Errorf("the cancelled Stop returned %v, want context.Canceled", err)
				}
				held.release()
				// The completion is awaited before any other Stop; the bound only ends a hang, and a completion that is
				// ready when it fires is still taken.
				select {
				case <-completed:
				case <-time.After(watchdog):
					select {
					case <-completed:
					default:
						t.Fatal("no release check on a context of its own completed after the caller left")
					}
				}
				synctest.Wait()
				w.mu.Lock()
				got := slices.Clone(outcomes)
				w.mu.Unlock()
				if ok, diff := oneOf(got, []string{"completed"}, []string{"cut short", "completed"}); !ok {
					t.Errorf("outcomes of the cleanup's release checks: %s", diff)
				}
				calls := w.sequence()
				wantCalls := append([]string{"stop-owned:900"}, slices.Repeat([]string{"wait-release"}, len(got))...)
				if diff := gocmp.Diff(wantCalls, calls); diff != "" {
					t.Errorf("calls of the cleanup (-want +got):\n%s", diff)
				}
				if err := stop(t, m); err != nil {
					t.Errorf("a later Stop: %v", err)
				}
				if got := w.sequence(); len(got) != 0 {
					t.Errorf("a later Stop called %q", got)
				}
				if diff := gocmp.Diff([]procinfo.Record{proxyRecord(900)}, w.stops()); diff != "" {
					t.Errorf("records stopped in all (-want +got):\n%s", diff)
				}
			})
		})
	}
}
