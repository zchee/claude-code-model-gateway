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
	"slices"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery"
)

// recov2TNamesPID reports whether fields, or a map nested in them, carry a "pid" field equal to pid.
func recov2TNamesPID(fields map[string]any, pid int) bool {
	for k, v := range fields {
		if nested, ok := v.(map[string]any); ok && recov2TNamesPID(nested, pid) {
			return true
		}
		if k == "pid" && v == any(pid) {
			return true
		}
	}
	return false
}

// TestFailedStartIsNoReplacement decides a start that fails while another listener answers every probe that follows
// it. A start fails when the collaborator returns an error, whatever child value comes with it, or a process number
// that is not positive. No proxy was started, so the tick is not a recovery: it reports starting with the attempt's
// retry time and no process, as the source does when its start gave no process; it journals the attempt and that
// outcome and nothing that names a started or recovered proxy or process number zero; and it leaves the monitor
// without a proxy of its own, so that Stop stops nothing, not even a live child value that came with an error. The
// retry time is kept: an unhealthy tick just before it makes no attempt. A later tick whose first probe answers is
// healthy. The monitor does not probe after a failed start.
func TestFailedStartIsNoReplacement(t *testing.T) {
	spawn := errors.New("the proxy could not be started")
	tests := map[string]struct {
		// held makes the port held by a holder this root's record names, which the tick stops before its start.
		held bool
		// start is what the start returns: "error" an error and no child, "error with child" an error with a live
		// child value, "zero" or "negative" a live child value with that process number and no error.
		start string
		// later is the tick after the failed one: "healthy" has its first probe answer, "backoff" comes just before
		// the retry time with nothing answering.
		later   string
		journal []event
		stopped []procinfo.Record
	}{
		"error: a failed start onto a free port is followed by a healthy tick": {
			start:   "error",
			later:   "healthy",
			journal: []event{attemptEvent(1), finishedEvent(proxyrecovery.Starting)},
		},
		"error: a failed start onto a free port keeps its retry time": {
			start:   "error",
			later:   "backoff",
			journal: []event{attemptEvent(1), finishedEvent(proxyrecovery.Starting)},
		},
		"error: a failed start after the holder was stopped": {
			held:    true,
			start:   "error",
			later:   "healthy",
			journal: []event{attemptEvent(1), stopRequestedEvent(4242), finishedEvent(proxyrecovery.Starting)},
			stopped: []procinfo.Record{proxyRecord(4242)},
		},
		"error: a start that returns an error with a live child value is failed": {
			start:   "error with child",
			later:   "backoff",
			journal: []event{attemptEvent(1), finishedEvent(proxyrecovery.Starting)},
		},
		"error: a start that returns process number zero and no error is failed": {
			start:   "zero",
			later:   "backoff",
			journal: []event{attemptEvent(1), finishedEvent(proxyrecovery.Starting)},
		},
		"error: a start that returns a negative process number and no error is failed": {
			start:   "negative",
			later:   "healthy",
			journal: []event{attemptEvent(1), finishedEvent(proxyrecovery.Starting)},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				w := newWorld(t)
				// The exit channel of a child value the start returns with its failure; it closes with the test.
				liveDone := make(chan struct{})
				t.Cleanup(func() { close(liveDone) })
				w.listens(tt.held)
				if tt.held {
					w.owner(ownership.Owner{Class: ownership.Ours, PID: 4242}, nil)
					w.place(proxyRecord(4242))
				}
				w.set(func(b *behaviour) {
					b.start = func(context.Context) (proxyrecovery.Child, error) {
						live := func(pid int) proxyrecovery.Child {
							return proxyrecovery.Child{Record: proxyRecord(pid), Done: liveDone}
						}
						switch tt.start {
						case "error with child":
							return live(950), spawn
						case "zero":
							return live(0), nil
						case "negative":
							return live(-1), nil
						default:
							return proxyrecovery.Child{}, spawn
						}
					}
					// Another listener answers every probe once the start has been tried.
					b.probe = func(context.Context) bool { return w.count("start") > 0 }
				})
				m := newMonitor(t, w.options(true))
				at := w.now()
				res := tick(t, m)
				calls := w.sequence()
				t.Logf("the tick whose start failed reported %+v after calls %q", res, calls)
				if i := slices.Index(calls, "start"); i < 0 || slices.Contains(calls[i:], "probe") {
					t.Errorf("calls of the tick whose start failed = %q, want a start and no probe after it", calls)
				}
				if n := w.count("start"); n != 1 {
					t.Fatalf("test precondition: Start was called %d times, want once", n)
				}
				want := proxyrecovery.Result{State: proxyrecovery.Starting, RetryAt: at.Add(time.Second)}
				if diff := gocmp.Diff(want, res); diff != "" {
					t.Errorf("result of the tick whose start failed (-want +got):\n%s", diff)
				}
				journal := w.journal()
				for _, e := range journal {
					if recov2TNamesPID(e.Fields, 0) {
						t.Errorf("the journal names process number zero: %v", e)
					}
					if e.Name == "proxy-started" || e.Fields["outcome"] == string(proxyrecovery.Recovered) {
						t.Errorf("the journal names a started or recovered proxy: %v", e)
					}
				}
				if diff := recov2TJournalDiff(tt.journal, journal, len(tt.journal)-1); diff != "" {
					t.Errorf("journal of the tick whose start failed: %s", diff)
				}
				switch tt.later {
				case "healthy":
					if later := tick(t, m); later.State != proxyrecovery.Healthy {
						t.Errorf("a later tick whose first probe answers = %+v, want healthy", later)
					}
					if diff := gocmp.Diff([]string{"probe"}, w.sequence()); diff != "" {
						t.Errorf("calls of the later tick (-want +got):\n%s", diff)
					}
				case "backoff":
					w.answers(false)
					w.until(res.RetryAt.Add(-time.Nanosecond))
					early := tick(t, m)
					if early.State != proxyrecovery.BackingOff || !early.RetryAt.Equal(res.RetryAt) {
						t.Errorf("an unhealthy tick before the retry time = %+v, want backing-off until %v", early, res.RetryAt)
					}
					if got := recov2TNoAttempt(w.sequence()); len(got) != 0 {
						t.Errorf("an unhealthy tick before the retry time called %q", got)
					}
					if got := w.journal(); len(got) != 0 {
						t.Errorf("an unhealthy tick before the retry time journaled %v", got)
					}
				}
				if err := stop(t, m); err != nil {
					t.Errorf("Stop: %v", err)
				}
				if got := w.sequence(); len(got) != 0 {
					t.Errorf("Stop of a monitor whose only start failed called %q", got)
				}
				if diff := gocmp.Diff(tt.stopped, w.stops(), cmpopts.EquateEmpty()); diff != "" {
					t.Errorf("records stopped in all (-want +got):\n%s", diff)
				}
			})
		})
	}
}
