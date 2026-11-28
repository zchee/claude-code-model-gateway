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
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery"
)

// recov2TReused returns a record of this root for process number pid that is not the record of the proxy the world
// started with that number: the number was given to another proxy after the first one exited.
func recov2TReused(pid int) procinfo.Record {
	r := proxyRecord(pid)
	r.Generation += "-reused"
	r.StartToken += "-reused"
	return r
}

// TestOwnProxyExitDuringLookup decides a recovery that follows a failed stop of the monitor's own proxy, which was
// alive when its stop failed, and during which that proxy exits while the recovery looks up who holds the port. The
// exit is placed inside the owner lookup, which then names a holder this root's record identifies. When that record
// is the monitor's own proxy's record, the holder is that proxy, already gone: the recovery makes no stop request
// for it and no second stop, and makes exactly one release check, the one its failed stop left owed, before it
// starts a replacement; it is not handled as a different holder followed by the monitor's own proxy. When the record
// names the same process number but is otherwise different, it is a different holder: that holder is stopped by its
// own whole record and its release checked, the check the own proxy's failed stop left owed is made as well, and
// only then the replacement starts; the monitor's own proxy is not stopped again.
func TestOwnProxyExitDuringLookup(t *testing.T) {
	tests := map[string]struct {
		// reused makes the record read for process number 900 another proxy's record.
		reused bool
	}{
		"success: the lookup names the exited proxy's own record: no stop request and only the owed release check": {},
		"success: the lookup names the same process number with another record: that holder is stopped":            {reused: true},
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
				if failed.State != proxyrecovery.PortStuck || w.child(900).exited() {
					t.Fatalf("test precondition: the tick whose stop failed = %+v with the proxy exited = %v, want port-stuck and running", failed, w.child(900).exited())
				}
				w.listens(true)
				w.set(func(b *behaviour) {
					b.resolve = func(context.Context) (ownership.Owner, error) {
						w.exit(900)
						return ownership.Owner{Class: ownership.Ours, PID: 900}, nil
					}
					b.recorded = func(ctx context.Context, pid int) (procinfo.Record, error) {
						if tt.reused && pid == 900 {
							return recov2TReused(900), nil
						}
						return w.lookup(ctx, pid)
					}
					b.stopOwned = func(_ context.Context, r procinfo.Record) error {
						w.exit(r.PID)
						w.listens(false)
						return nil
					}
				})
				w.sequence()
				w.journal()
				w.until(failed.RetryAt)
				res := tick(t, m)
				calls := w.sequence()
				t.Logf("the tick reported %+v after calls %q", res, calls)
				acts := recov2TActs(calls)
				journal := w.journal()
				if !tt.reused {
					if diff := gocmp.Diff([]string{"wait-release", "start"}, acts); diff != "" {
						t.Errorf("stops, release checks and starts of the recovery (-want +got):\n%s\nall calls %q", diff, calls)
					}
					if diff := recov2TJournalDiff([]event{attemptEvent(3), startedEvent(901), finishedEvent(proxyrecovery.Starting)}, journal); diff != "" {
						t.Errorf("journal: %s", diff)
					}
					if diff := gocmp.Diff([]procinfo.Record{proxyRecord(900)}, w.stops()); diff != "" {
						t.Errorf("records stopped in all, the failed stop only (-want +got):\n%s", diff)
					}
				} else {
					// The holder's release check does not settle the check the own proxy's failed stop left owed.
					if diff := gocmp.Diff([]string{"stop-owned:900", "wait-release", "wait-release", "start"}, acts); diff != "" {
						t.Errorf("stops, release checks and starts of the recovery (-want +got):\n%s\nall calls %q", diff, calls)
					}
					if diff := recov2TJournalDiff([]event{attemptEvent(3), stopRequestedEvent(900), startedEvent(901), finishedEvent(proxyrecovery.Starting)}, journal); diff != "" {
						t.Errorf("journal: %s", diff)
					}
					if diff := gocmp.Diff([]procinfo.Record{proxyRecord(900), recov2TReused(900)}, w.stops()); diff != "" {
						t.Errorf("records stopped in all: the failed stop, then the other holder by its own record (-want +got):\n%s", diff)
					}
				}
				if res.State != proxyrecovery.Starting || res.PID != 901 {
					t.Errorf("the tick = %+v, want starting with the replacement 901", res)
				}
				if err := stop(t, m); err != nil {
					t.Errorf("Stop: %v", err)
				}
				if diff := gocmp.Diff([]string{"stop-owned:901", "wait-release"}, w.sequence()); diff != "" {
					t.Errorf("calls of Stop (-want +got):\n%s", diff)
				}
			})
		})
	}
}

// TestOwnProxyExitBeforeItsStop decides a recovery that begins while the monitor's own proxy is alive, does not hold
// the port and is past its grace, and during which that proxy exits by itself before the recovery reaches its stop.
// The exit is placed inside the binary check or inside the tick's last listener sample. No stop was ever tried, so
// nothing is owed: the recovery makes no stop request, no stop and no release check for that proxy, and starts the
// replacement. Every release check here would report the port still held, so a check made for a stop that never
// happened would turn into port-stuck.
func TestOwnProxyExitBeforeItsStop(t *testing.T) {
	tests := map[string]struct {
		// at is the collaborator call during which the proxy exits.
		at string
	}{
		"success: the proxy exits during the binary check":                {at: "binary"},
		"success: the proxy exits during the tick's last listener sample": {at: "listening"},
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
				var samples int
				w.set(func(b *behaviour) {
					b.binary = func() bool {
						if tt.at == "binary" {
							w.exit(900)
						}
						return true
					}
					b.listening = func(context.Context) (bool, error) {
						w.mu.Lock()
						samples++
						n := samples
						w.mu.Unlock()
						if tt.at == "listening" && n == 2 {
							w.exit(900)
						}
						return false, nil
					}
					b.waitRelease = func(context.Context) bool { return false }
				})
				w.sequence()
				w.journal()
				res := tick(t, m)
				calls := w.sequence()
				t.Logf("the tick reported %+v after calls %q", res, calls)
				if !w.child(900).exited() {
					t.Fatal("test precondition: the proxy did not exit during the tick")
				}
				if diff := gocmp.Diff([]string{"start"}, recov2TActs(calls)); diff != "" {
					t.Errorf("stops, release checks and starts of the recovery (-want +got):\n%s\nall calls %q", diff, calls)
				}
				if res.State != proxyrecovery.Starting || res.PID != 901 {
					t.Errorf("the tick = %+v, want starting with the replacement 901", res)
				}
				if diff := recov2TJournalDiff([]event{attemptEvent(2), startedEvent(901), finishedEvent(proxyrecovery.Starting)}, w.journal()); diff != "" {
					t.Errorf("journal: %s", diff)
				}
				if got := w.stops(); len(got) != 0 {
					t.Errorf("records stopped: %v, want none", got)
				}
				if err := stop(t, m); err != nil {
					t.Errorf("Stop: %v", err)
				}
				if diff := gocmp.Diff([]string{"stop-owned:901", "wait-release"}, w.sequence()); diff != "" {
					t.Errorf("calls of Stop (-want +got):\n%s", diff)
				}
			})
		})
	}
}
