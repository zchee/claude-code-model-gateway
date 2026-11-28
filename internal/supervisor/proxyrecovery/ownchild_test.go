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
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery"
)

// recov2TIntegrationFields are the top-level fields the integration's Record function adds to every event; a monitor
// that supplies one itself is wrong.
var recov2TIntegrationFields = []string{"component", "pid"}

// recov2TJournalDiff compares a journal with the events it must hold: the same events in the same order. An event
// whose index is in relaxed is the finish of a newly covered failure: it carries every field the wanted event names,
// with the value it gives, and may carry further fields of failure detail, but none of recov2TIntegrationFields. Every
// other event must equal the wanted one exactly. It returns an empty string when the journal matches.
func recov2TJournalDiff(want, got []event, relaxed ...int) string {
	names := func(events []event) []string {
		out := make([]string, 0, len(events))
		for _, e := range events {
			out = append(out, e.Name)
		}
		return out
	}
	if diff := gocmp.Diff(names(want), names(got)); diff != "" {
		return fmt.Sprintf("events (-want +got):\n%s\njournal %v", diff, got)
	}
	var diffs []string
	for i, e := range want {
		if !slices.Contains(relaxed, i) {
			if diff := gocmp.Diff(e, got[i]); diff != "" {
				diffs = append(diffs, fmt.Sprintf("event %d %s (-want +got):\n%s", i, e.Name, diff))
			}
			continue
		}
		for k, v := range e.Fields {
			if g, ok := got[i].Fields[k]; !ok || !gocmp.Equal(v, g) {
				diffs = append(diffs, fmt.Sprintf("event %d %s: field %q = %v (present %v), want %v", i, e.Name, k, g, ok, v))
			}
		}
		for _, k := range recov2TIntegrationFields {
			if g, ok := got[i].Fields[k]; ok {
				diffs = append(diffs, fmt.Sprintf("event %d %s carries the integration's field %q = %v", i, e.Name, k, g))
			}
		}
	}
	return strings.Join(diffs, "\n")
}

// recov2TNoAttempt reports what in calls makes, journals or prepares an attempt; an empty result means none.
func recov2TNoAttempt(calls []string) []string {
	return slices.DeleteFunc(slices.Clone(calls), func(c string) bool {
		return c != "record:proxy-recovery-started" && c != "start" && c != "binary" && !strings.HasPrefix(c, "stop-owned:")
	})
}

// TestUnstoppedOwnProxyIsKept decides a replacement whose stop of the monitor's own proxy fails: the proxy never
// bound the port, its grace has ended, and its stop reports it still running, while the release check would report
// the port free. A free port is no evidence that this proxy exited, so the tick starts nothing; it reports port-stuck
// with that attempt's retry time and journals the attempt and that outcome; the retry time is kept, so a tick before
// it makes no attempt; and the monitor keeps the proxy as its own, so the next attempt and Stop stop that proxy, by
// its whole record. That a proxy whose stop succeeded may exit late, and is then no longer the monitor's, is decided
// by TestExitMatchedByIdentity.
func TestUnstoppedOwnProxyIsKept(t *testing.T) {
	tests := map[string]struct {
		// retry runs the next attempt at its retry time, with a stop that succeeds, before Stop.
		retry bool
	}{
		"success: Stop stops the proxy whose stop failed":             {},
		"success: the next attempt stops the proxy whose stop failed": {retry: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				w := newWorld(t)
				w.answers(false)
				w.listens(false)
				m := newMonitor(t, w.options(true))
				tick(t, m)
				time.Sleep(30 * time.Second)
				failing := true
				w.set(func(b *behaviour) {
					b.stopOwned = func(_ context.Context, r procinfo.Record) error {
						w.mu.Lock()
						fail := failing
						w.mu.Unlock()
						if fail {
							return recov2TStillRunning()
						}
						w.exit(r.PID)
						return nil
					}
				})
				w.sequence()
				w.journal()
				at := w.now()
				res := tick(t, m)
				calls := w.sequence()
				t.Logf("the tick whose stop failed reported %+v after calls %q", res, calls)
				if n := w.count("start"); n != 1 {
					t.Errorf("Start was called %d times in all, want only the first start", n)
				}
				if res.State != proxyrecovery.PortStuck {
					t.Errorf("the tick whose stop failed reported %q, want %q", res.State, proxyrecovery.PortStuck)
				}
				if !res.RetryAt.Equal(at.Add(2 * time.Second)) {
					t.Errorf("RetryAt = %v, want the second attempt's retry time %v", res.RetryAt, at.Add(2*time.Second))
				}
				if diff := recov2TJournalDiff([]event{attemptEvent(2), finishedEvent(proxyrecovery.PortStuck)}, w.journal(), 1); diff != "" {
					t.Errorf("journal of the tick whose stop failed: %s", diff)
				}
				if diff := gocmp.Diff([]procinfo.Record{proxyRecord(900)}, w.stops()); diff != "" {
					t.Errorf("records the tick stopped (-want +got):\n%s", diff)
				}
				if w.child(900).exited() {
					t.Fatal("test precondition: the proxy whose stop failed is no longer running")
				}
				// The retry time is the monitor's own: an unhealthy tick just before it makes no attempt.
				w.until(res.RetryAt.Add(-time.Nanosecond))
				early := tick(t, m)
				if early.State != proxyrecovery.BackingOff || !early.RetryAt.Equal(res.RetryAt) {
					t.Errorf("a tick before the retry time = %+v, want backing-off until %v", early, res.RetryAt)
				}
				if got := recov2TNoAttempt(w.sequence()); len(got) != 0 {
					t.Errorf("a tick before the retry time called %q", got)
				}
				if got := w.journal(); len(got) != 0 {
					t.Errorf("a tick before the retry time journaled %v", got)
				}
				w.mu.Lock()
				failing = false
				w.mu.Unlock()
				want := []procinfo.Record{proxyRecord(900), proxyRecord(900)}
				if tt.retry {
					w.until(res.RetryAt)
					if again := tick(t, m); again.State != proxyrecovery.Starting {
						t.Errorf("the next attempt = %+v, want starting", again)
					}
					if ok, diff := oneOf(w.sequence(), replacement(false, 900)...); !ok {
						t.Errorf("calls of the next attempt: %s", diff)
					}
					if diff := gocmp.Diff([]event{attemptEvent(3), startedEvent(901), finishedEvent(proxyrecovery.Starting)}, w.journal()); diff != "" {
						t.Errorf("journal of the next attempt (-want +got):\n%s", diff)
					}
					want = append(want, proxyRecord(901))
				}
				if err := stop(t, m); err != nil {
					t.Errorf("Stop: %v", err)
				}
				wantCalls := []string{"stop-owned:900", "wait-release"}
				if tt.retry {
					wantCalls = []string{"stop-owned:901", "wait-release"}
				}
				if diff := gocmp.Diff(wantCalls, w.sequence()); diff != "" {
					t.Errorf("calls of Stop (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(want, w.stops()); diff != "" {
					t.Errorf("records stopped in all (-want +got):\n%s", diff)
				}
				for _, pid := range w.startedPIDs() {
					if !w.child(pid).exited() {
						t.Errorf("the monitor's own proxy %d was left running", pid)
					}
				}
			})
		})
	}
}

// recov2TActs returns the calls of a tick that stop, check a release or start, in order.
func recov2TActs(calls []string) []string {
	return slices.DeleteFunc(slices.Clone(calls), func(c string) bool {
		return c != "wait-release" && c != "start" && !strings.HasPrefix(c, "stop-owned:")
	})
}

// TestRecordedHolderBesideOwnProxy decides a tick that finds the port held by a holder this root's record names while
// the monitor's own proxy, past its grace, is alive and does not hold the port. Stopping the holder does not make the
// monitor's own proxy any less its own: the recovery stops the holder by its whole record and confirms the release,
// then stops the monitor's own proxy by its whole record and confirms the release again, and only then starts a
// replacement; a later Stop stops the replacement only, and its own release check is not one of the recovery's. When
// the second check reports the port still held, nothing is started. When the stop of the monitor's own proxy fails,
// nothing is started, the tick reports port-stuck with the attempt's retry time, read before the holder's stop, and a
// later Stop stops that proxy by its whole record. The fake holder's stop takes three seconds, so that a retry time
// read again after it differs. Whether the monitor's own proxy has exited after its stop succeeded is not decided:
// its exit is never signalled here.
func TestRecordedHolderBesideOwnProxy(t *testing.T) {
	tests := map[string]struct {
		// failOwn makes the first stop of the monitor's own proxy fail with it still running.
		failOwn bool
		// heldAfterOwn makes the release check after the stop of the monitor's own proxy report the port still held.
		heldAfterOwn bool
		acts         []string
		state        proxyrecovery.State
		journal      []event
		relaxed      []int
		stop         []string
		stops        []procinfo.Record
	}{
		"success: the holder and then the monitor's own proxy are stopped and each release confirmed before the replacement starts": {
			acts:    []string{"stop-owned:4242", "wait-release", "stop-owned:900", "wait-release", "start"},
			state:   proxyrecovery.Starting,
			journal: []event{attemptEvent(2), stopRequestedEvent(4242), startedEvent(901), finishedEvent(proxyrecovery.Starting)},
			stop:    []string{"stop-owned:901", "wait-release"},
			stops:   []procinfo.Record{proxyRecord(4242), proxyRecord(900), proxyRecord(901)},
		},
		"error: a release check after the stop of the monitor's own proxy that reports the port held starts nothing": {
			heldAfterOwn: true,
			acts:         []string{"stop-owned:4242", "wait-release", "stop-owned:900", "wait-release"},
			state:        proxyrecovery.PortStuck,
			journal:      []event{attemptEvent(2), stopRequestedEvent(4242), finishedEvent(proxyrecovery.PortStuck)},
			stop:         []string{},
			stops:        []procinfo.Record{proxyRecord(4242), proxyRecord(900)},
		},
		"error: the monitor's own proxy that outlives its failed stop blocks the replacement": {
			failOwn: true,
			acts:    []string{"stop-owned:4242", "wait-release", "stop-owned:900"},
			state:   proxyrecovery.PortStuck,
			journal: []event{attemptEvent(2), stopRequestedEvent(4242), finishedEvent(proxyrecovery.PortStuck)},
			relaxed: []int{2},
			stop:    []string{"stop-owned:900", "wait-release"},
			stops:   []procinfo.Record{proxyRecord(4242), proxyRecord(900), proxyRecord(900)},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				w := newWorld(t)
				w.answers(false)
				w.listens(false)
				m := newMonitor(t, w.options(true))
				tick(t, m)
				time.Sleep(30 * time.Second)
				w.listens(true)
				w.owner(ownership.Owner{Class: ownership.Ours, PID: 4242}, nil)
				w.place(proxyRecord(4242))
				failing := tt.failOwn
				var checks int
				w.set(func(b *behaviour) {
					b.stopOwned = func(_ context.Context, r procinfo.Record) error {
						switch r.PID {
						case 4242:
							time.Sleep(3 * time.Second)
							w.listens(false)
							return nil
						case 900:
							w.mu.Lock()
							fail := failing
							w.mu.Unlock()
							if fail {
								return recov2TStillRunning()
							}
							return nil
						default:
							w.exit(r.PID)
							return nil
						}
					}
					b.waitRelease = func(context.Context) bool {
						w.mu.Lock()
						defer w.mu.Unlock()
						checks++
						return !tt.heldAfterOwn || checks != 2
					}
				})
				w.sequence()
				w.journal()
				at := w.now()
				res := tick(t, m)
				calls := w.sequence()
				t.Logf("the tick reported %+v after calls %q", res, calls)
				if diff := gocmp.Diff(tt.acts, recov2TActs(calls)); diff != "" {
					t.Errorf("stops, release checks and starts of the recovery (-want +got):\n%s\nall calls %q", diff, calls)
				}
				if res.State != tt.state {
					t.Errorf("the tick reported %q, want %q", res.State, tt.state)
				}
				if !res.RetryAt.Equal(at.Add(2 * time.Second)) {
					t.Errorf("RetryAt = %v, want the attempt's retry time %v, read before the holder's stop", res.RetryAt, at.Add(2*time.Second))
				}
				if tt.state == proxyrecovery.Starting && res.PID != 901 {
					t.Errorf("the tick = %+v, want the replacement 901", res)
				}
				if diff := recov2TJournalDiff(tt.journal, w.journal(), tt.relaxed...); diff != "" {
					t.Errorf("journal: %s", diff)
				}
				w.mu.Lock()
				failing = false
				w.mu.Unlock()
				if err := stop(t, m); err != nil {
					t.Errorf("Stop: %v", err)
				}
				if got := w.sequence(); tt.stop != nil {
					if diff := gocmp.Diff(tt.stop, got, cmpopts.EquateEmpty()); diff != "" {
						t.Errorf("calls of Stop (-want +got):\n%s", diff)
					}
				} else {
					t.Logf("calls of Stop: %q", got)
				}
				if diff := gocmp.Diff(tt.stops, w.stops()); diff != "" {
					t.Errorf("records stopped in all (-want +got):\n%s", diff)
				}
			})
		})
	}
}

// TestReleaseOwedAfterFailedStop decides a tick that follows a failed stop of the monitor's own proxy whose exit has
// since been seen: the stop was tried, so the check of the port's release is still owed. The tick does not stop the
// exited proxy again and makes the release check before any start; when the check reports the port still held, it
// starts nothing and reports port-stuck, as TestOwnChildReleaseRefused decides for a stopped proxy.
func TestReleaseOwedAfterFailedStop(t *testing.T) {
	tests := map[string]struct {
		// released is the answer of the owed release check.
		released bool
	}{
		"success: the owed release check reports the port free and the replacement starts after it": {released: true},
		"error: the owed release check reports the port still held and nothing starts":              {released: false},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				w := newWorld(t)
				w.answers(false)
				w.listens(false)
				m := newMonitor(t, w.options(true))
				tick(t, m)
				time.Sleep(30 * time.Second)
				w.set(func(b *behaviour) {
					b.stopOwned = func(context.Context, procinfo.Record) error { return recov2TStillRunning() }
				})
				failed := tick(t, m)
				if failed.State != proxyrecovery.PortStuck {
					t.Fatalf("test precondition: the tick whose stop failed = %+v, want port-stuck", failed)
				}
				w.exit(900)
				synctest.Wait()
				w.set(func(b *behaviour) {
					b.stopOwned = func(_ context.Context, r procinfo.Record) error { w.exit(r.PID); return nil }
					b.waitRelease = func(context.Context) bool { return tt.released }
				})
				w.sequence()
				w.journal()
				w.until(failed.RetryAt)
				res := tick(t, m)
				calls := w.sequence()
				t.Logf("the tick after the exit reported %+v after calls %q", res, calls)
				if slices.Contains(calls, "stop-owned:900") {
					t.Errorf("the tick stopped the exited proxy again: calls %q", calls)
				}
				check := slices.Index(calls, "wait-release")
				start := slices.Index(calls, "start")
				if check < 0 {
					t.Errorf("the tick made no release check: calls %q", calls)
				}
				if tt.released {
					if start < 0 || start < check {
						t.Errorf("calls %q: want the release check, then the start", calls)
					}
					if diff := gocmp.Diff([]int{900, 901}, w.startedPIDs()); diff != "" {
						t.Errorf("proxies started (-want +got):\n%s", diff)
					}
				} else {
					if start >= 0 {
						t.Errorf("the tick started a proxy onto a port still held: calls %q", calls)
					}
					if res.State != proxyrecovery.PortStuck {
						t.Errorf("the tick = %+v, want port-stuck", res)
					}
				}
				if diff := gocmp.Diff([]procinfo.Record{proxyRecord(900)}, w.stops()); diff != "" {
					t.Errorf("records stopped by the ticks (-want +got):\n%s", diff)
				}
				if err := stop(t, m); err != nil {
					t.Errorf("Stop: %v", err)
				}
				// A completed check leaves nothing owed to Stop; a replacement is stopped as the new instance.
				wantStop := []string{}
				if tt.released {
					wantStop = []string{"stop-owned:901", "wait-release"}
				}
				if diff := gocmp.Diff(wantStop, w.sequence(), cmpopts.EquateEmpty()); diff != "" {
					t.Errorf("calls of Stop (-want +got):\n%s", diff)
				}
				for _, pid := range w.startedPIDs() {
					if !w.child(pid).exited() {
						t.Errorf("the monitor's own proxy %d was left running", pid)
					}
				}
			})
		})
	}
}
