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
	"slices"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery"
)

// TestStopReleasesJoinedCallers decides that Stop returns only once every caller of the tick it joined has been
// released: one caller started the tick, another joined it while it was held, Stop is called while the tick is still
// held and does not return before it, and once Stop has returned and the bubble has settled, without any further step
// of the test, both calls have returned with no error and the stopped result, and the tick journaled no finish
// after Stop was called; a child the tick already started is still stopped by the cleanup. A caller released only by a timer or by a
// later event would still be waiting here. What this cannot decide is the order of steps between the end of the tick
// and the release of its callers: a monitor that forgets the tick in flight before it notifies the tick's callers
// lets a Stop that arrives in between return first, yet every caller is released at once by a step already runnable,
// which a settled bubble cannot tell from a release in the same step. That publishing the result, forgetting the
// tick and notifying its callers happen together is left to inspection of the implementation.
func TestStopReleasesJoinedCallers(t *testing.T) {
	steps := []string{"the first probe", "the owner lookup", "the release check", "the start", "the probe after the start"}
	tests := map[string]struct{ step string }{}
	for _, s := range steps {
		tests["success: Stop while the tick is held in "+s] = struct{ step string }{s}
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				w := newWorld(t)
				g := newGate()
				t.Cleanup(g.open)
				heldAt(w, tt.step, g)
				m := newMonitor(t, w.options(true))
				early := goRecover(m, t.Context())
				reached(t, g, tt.step)
				synctest.Wait()
				late := goRecover(m, t.Context())
				synctest.Wait()
				if early.finished() || late.finished() {
					t.Fatalf("a caller returned while the tick was held in %s: first %v, joined %v", tt.step, early.finished(), late.finished())
				}
				w.sequence()
				s := goStop(m, t.Context())
				synctest.Wait()
				if s.finished() {
					t.Errorf("Stop returned while the tick it must join was held in %s", tt.step)
				}
				g.open()
				if _, err := s.result(t, "Stop"); err != nil {
					t.Fatalf("Stop: %v", err)
				}
				synctest.Wait()
				callers := map[string]*pending[proxyrecovery.Result]{"the caller that started the tick": early, "the caller that joined it": late}
				for who, p := range callers {
					if !p.finished() {
						t.Errorf("%s still waits after Stop returned", who)
					}
				}
				// A caller that still waits is joined all the same, bounded by the watchdog, so that a failing case ends
				// with its bubble instead of leaving goroutines blocked in it.
				first, err := early.result(t, "the caller that started the tick")
				if err != nil {
					t.Errorf("the caller that started the tick: %v", err)
				}
				joined, err := late.result(t, "the caller that joined it")
				if err != nil {
					t.Errorf("the caller that joined the tick: %v", err)
				}
				// Stop won the admission of the tick's next call, its finishing journal included.
				for who, res := range map[string]proxyrecovery.Result{"the caller that started the tick": first, "the caller that joined it": joined} {
					if diff := gocmp.Diff(proxyrecovery.Result{State: proxyrecovery.Stopped}, res); diff != "" {
						t.Errorf("result of %s (-want +got):\n%s", who, diff)
					}
				}
				if after := w.sequence(); slices.Contains(after, "record:proxy-recovery-finished") {
					t.Errorf("the tick journaled its finish after Stop was called: calls %q", after)
				}
			})
		})
	}
}

// TestStopAdmitsNoAttempt decides that a tick admits no new effect once Stop has marked the monitor stopped. The tick
// is held in the clock reading that immediately precedes its attempt, the last one before the attempt is journaled
// as found by a twin monitor that is not stopped; Stop is called and reaches its join; then the clock answers. Stop
// has won the admission of the tick's next call, so the tick makes no call at all, not even a read: no attempt is
// journaled, the binary is not checked, nothing is stopped or started by the tick, and the tick reports stopped, the
// state of a monitor that has been stopped. Stop then stops the monitor's own proxy, when it has one:
// that stop is held, and the tick must already have returned while it is, so the stop is Stop's and not the tick's.
// That a start already under way when Stop arrives may return, and that Stop stops the proxy it returned, is decided
// by TestStopDuringActions.
func TestStopAdmitsNoAttempt(t *testing.T) {
	tests := map[string]struct {
		setup func(w *world)
		// own makes the monitor start a proxy, which never binds, and lets its grace end before the observed tick.
		own bool
		// cleanup is every call after the clock answered, all of them Stop's; stops are the records stopped in all.
		cleanup []string
		stops   []procinfo.Record
	}{
		"success: a free port and no proxy of the monitor's own": {
			setup: func(w *world) { w.listens(false) },
		},
		"success: the monitor's own proxy past its grace, not bound": {
			setup:   func(w *world) { w.listens(false) },
			own:     true,
			cleanup: []string{"stop-owned:900", "wait-release"},
			stops:   []procinfo.Record{proxyRecord(900)},
		},
		"success: a holder this root's record names": {
			setup: func(w *world) {
				w.listens(true)
				w.owner(ownership.Owner{Class: ownership.Ours, PID: 4242}, nil)
				w.place(proxyRecord(4242))
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				prepare := func(m *proxyrecovery.Monitor) {
					if tt.own {
						tick(t, m)
						time.Sleep(30 * time.Second)
					}
				}
				// The twin finds which clock reading comes last before the attempt is journaled.
				twin := newWorld(t)
				twin.answers(false)
				tt.setup(twin)
				tm := newMonitor(t, twin.options(true))
				prepare(tm)
				attemptRead := 0
				twin.set(func(b *behaviour) {
					b.record = func(name string) {
						if name == "proxy-recovery-started" && attemptRead == 0 {
							attemptRead = twin.reads()
						}
					}
				})
				tick(t, tm)
				if err := stop(t, tm); err != nil {
					t.Fatalf("Stop of the twin: %v", err)
				}
				if attemptRead == 0 {
					t.Fatal("test precondition: the twin's tick made no attempt after reading the clock")
				}

				w := newWorld(t)
				w.answers(false)
				tt.setup(w)
				o := w.options(true)
				now := o.Now
				h := newHeldCall(t)
				var reads int
				holding := false
				o.Now = func() time.Time {
					w.mu.Lock()
					reads++
					hold := holding && reads == attemptRead
					w.mu.Unlock()
					if hold {
						h.wait(t.Context(), false)
					}
					return now()
				}
				m := newMonitor(t, o)
				prepare(m)
				// Only the row with a proxy of the monitor's own holds its stop; in the other rows an unexpected stop
				// returns at once and shows in the records stopped.
				ownStop := newHeldCall(t)
				if tt.own {
					w.set(func(b *behaviour) {
						b.stopOwned = func(ctx context.Context, r procinfo.Record) error {
							ownStop.wait(ctx, false)
							w.exit(r.PID)
							return nil
						}
					})
				}
				w.mu.Lock()
				holding = true
				w.mu.Unlock()
				w.sequence()
				w.journal()
				p := goRecover(m, t.Context())
				await(t, h.in, "the clock reading before the attempt")
				synctest.Wait()
				if got := w.sequence(); slices.Contains(got, "record:proxy-recovery-started") {
					t.Fatalf("test precondition: the attempt was journaled before the held clock reading: calls %q", got)
				}
				s := goStop(m, t.Context())
				synctest.Wait()
				if s.finished() {
					t.Errorf("Stop returned while the tick was held in its clock reading")
				}
				startsBefore, binariesBefore := w.count("start"), w.count("binary")
				h.release()
				if tt.own {
					await(t, ownStop.in, "the stop of the monitor's own proxy")
					synctest.Wait()
					if !p.finished() {
						t.Error("the tick held before its attempt had not returned while the monitor's own proxy was being stopped: the tick stopped it")
					}
					if s.finished() {
						t.Error("Stop returned while the stop of the monitor's own proxy was held")
					}
					ownStop.release()
				}
				if _, err := s.result(t, "Stop"); err != nil {
					t.Errorf("Stop: %v", err)
				}
				res, err := p.result(t, "Recover")
				if err != nil {
					t.Errorf("the tick held before its attempt returned the error %v", err)
				}
				if diff := gocmp.Diff(proxyrecovery.Result{State: proxyrecovery.Stopped}, res); diff != "" {
					t.Errorf("the tick held before its attempt (-want +got):\n%s", diff)
				}
				w.mu.Lock()
				readsAfter := reads
				w.mu.Unlock()
				if readsAfter != attemptRead {
					t.Errorf("the clock was read %d more times after the held reading", readsAfter-attemptRead)
				}
				if n := w.count("binary") - binariesBefore; n != 0 {
					t.Errorf("the binary was checked %d times after the clock answered", n)
				}
				if n := w.count("start") - startsBefore; n != 0 {
					t.Errorf("%d proxies were started after Stop marked the monitor", n)
				}
				if diff := gocmp.Diff(tt.stops, w.stops(), cmpopts.EquateEmpty()); diff != "" {
					t.Errorf("records stopped in all (-want +got):\n%s", diff)
				}
				after := w.sequence()
				if diff := gocmp.Diff(tt.cleanup, after, cmpopts.EquateEmpty()); diff != "" {
					t.Errorf("calls after the clock answered (-want +got):\n%s", diff)
				}
				if got := w.journal(); len(got) != 0 {
					t.Errorf("after Stop was called the monitor journaled %v", got)
				}
			})
		})
	}
}
