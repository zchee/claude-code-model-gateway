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
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery"
)

// The calls a tick makes after it has classified the holder of the port, as the world logs them. The monitor's own
// instance is process 900, another recorded holder 4242, and the replacement 901.
const (
	recov2TJ        = "record:proxy-stop-requested"
	recov2TSA       = "stop-owned:900"
	recov2TSH       = "stop-owned:4242"
	recov2TW        = "wait-release"
	recov2TStart    = "start"
	recov2TStarted  = "record:proxy-started"
	recov2TProbe    = "probe"
	recov2TFinished = "record:proxy-recovery-finished"
)

// recov2TColumn is a column of the own instance's decision table: what the port's deciding sample and the owner
// lookup report, and the calls a tick makes up to its classification, the deciding sample included.
type recov2TColumn struct {
	label  string
	prefix []string
	// holder is the process number a stop request of this column names.
	holder int
	set    func(w *world)
}

var recov2TColumns = map[string]recov2TColumn{
	"free": {
		label:  "a free port",
		prefix: []string{"probe", "listening", "record:proxy-recovery-started", "binary", "listening"},
		set:    func(w *world) { w.listens(false) },
	},
	"own": {
		label:  "the port held by the own instance",
		prefix: []string{"probe", "listening", "probe", "record:proxy-recovery-started", "binary", "listening", "resolve", "recorded:900"},
		holder: 900,
		set: func(w *world) {
			w.listens(true)
			w.owner(ownership.Owner{Class: ownership.Ours, PID: 900}, nil)
		},
	},
	"other": {
		label:  "the port held by another recorded holder",
		prefix: []string{"probe", "listening", "probe", "record:proxy-recovery-started", "binary", "listening", "resolve", "recorded:4242"},
		holder: 4242,
		set: func(w *world) {
			w.listens(true)
			w.owner(ownership.Owner{Class: ownership.Ours, PID: 4242}, nil)
			w.place(proxyRecord(4242))
			w.set(func(b *behaviour) {
				b.stopOwned = func(_ context.Context, r procinfo.Record) error {
					if r.PID == 4242 {
						w.listens(false)
						return nil
					}
					w.exit(r.PID)
					return nil
				}
			})
		},
	},
	"unidentified": {
		label:  "an unidentified holder",
		prefix: []string{"probe", "listening", "probe", "record:proxy-recovery-started", "binary", "listening", "resolve"},
		set: func(w *world) {
			w.listens(true)
			w.owner(ownership.Owner{Class: ownership.Unknown}, nil)
		},
	},
}

// recov2TDefaults restores the collaborators a row's setup changed: a stop ends the child, the port is released, and
// a start succeeds with a new child.
func recov2TDefaults(w *world) {
	w.set(func(b *behaviour) {
		b.stopOwned = func(_ context.Context, r procinfo.Record) error { w.exit(r.PID); return nil }
		b.waitRelease = func(context.Context) bool { return true }
		b.start = func(context.Context) (proxyrecovery.Child, error) { return w.spawn(), nil }
		b.record = nil
	})
}

// recov2TSetupTick runs the setup's own attempt on a free port and checks its calls and result exactly.
func recov2TSetupTick(t *testing.T, w *world, m *proxyrecovery.Monitor, tail []string, want proxyrecovery.State) proxyrecovery.Result {
	t.Helper()
	w.listens(false)
	w.sequence()
	at := w.now()
	res := tick(t, m)
	calls := append([]string{"probe", "listening", "record:proxy-recovery-started", "binary", "listening"}, tail...)
	if diff := gocmp.Diff(calls, w.sequence()); diff != "" {
		t.Fatalf("test setup: calls of the second attempt (-want +got):\n%s", diff)
	}
	if diff := gocmp.Diff(proxyrecovery.Result{State: want, RetryAt: at.Add(2 * time.Second)}, res); diff != "" {
		t.Fatalf("test setup: result of the second attempt (-want +got):\n%s", diff)
	}
	return res
}

// recov2TRow is a row of the own instance's decision table: the facts kept about the own instance when the observed
// tick is admitted, and how a fresh world and monitor are brought to them. setup returns the number of the observed
// tick's attempt.
type recov2TRow struct {
	label string
	setup func(t *testing.T, w *world, m *proxyrecovery.Monitor) int
}

var recov2TRows = map[string]recov2TRow{
	"none": {
		label: "no own instance",
		setup: func(*testing.T, *world, *proxyrecovery.Monitor) int { return 1 },
	},
	"000": {
		label: "an own instance never stopped",
		setup: func(t *testing.T, w *world, m *proxyrecovery.Monitor) int {
			tick(t, m)
			time.Sleep(30 * time.Second)
			return 2
		},
	},
	"010": {
		label: "an own instance that exited by itself",
		setup: func(t *testing.T, w *world, m *proxyrecovery.Monitor) int {
			tick(t, m)
			time.Sleep(30 * time.Second)
			w.exit(900)
			synctest.Wait()
			return 2
		},
	},
	"100 failed": {
		label: "an own instance whose stop failed, exit not observed",
		setup: func(t *testing.T, w *world, m *proxyrecovery.Monitor) int {
			tick(t, m)
			time.Sleep(30 * time.Second)
			w.set(func(b *behaviour) {
				b.stopOwned = func(context.Context, procinfo.Record) error { return recov2TStillRunning() }
			})
			res := recov2TSetupTick(t, w, m, []string{recov2TSA, recov2TFinished}, proxyrecovery.PortStuck)
			w.until(res.RetryAt)
			return 3
		},
	},
	"100 held": {
		label: "an own instance whose stop succeeded and whose completed check reported the port held",
		setup: func(t *testing.T, w *world, m *proxyrecovery.Monitor) int {
			tick(t, m)
			time.Sleep(30 * time.Second)
			w.set(func(b *behaviour) {
				b.stopOwned = func(context.Context, procinfo.Record) error { return nil }
				b.waitRelease = func(context.Context) bool { return false }
			})
			res := recov2TSetupTick(t, w, m, []string{recov2TSA, recov2TW, recov2TFinished}, proxyrecovery.PortStuck)
			w.until(res.RetryAt)
			return 3
		},
	},
	"110 owed": {
		label: "an own instance whose stop failed and which exited since, check owed",
		setup: func(t *testing.T, w *world, m *proxyrecovery.Monitor) int {
			tick(t, m)
			time.Sleep(30 * time.Second)
			w.set(func(b *behaviour) {
				b.stopOwned = func(context.Context, procinfo.Record) error { return recov2TStillRunning() }
			})
			res := recov2TSetupTick(t, w, m, []string{recov2TSA, recov2TFinished}, proxyrecovery.PortStuck)
			w.exit(900)
			synctest.Wait()
			w.until(res.RetryAt)
			return 3
		},
	},
	"110 held": {
		label: "an own instance whose failed stop saw it exit and whose completed check reported the port held",
		setup: func(t *testing.T, w *world, m *proxyrecovery.Monitor) int {
			tick(t, m)
			time.Sleep(30 * time.Second)
			w.set(func(b *behaviour) {
				b.stopOwned = func(_ context.Context, r procinfo.Record) error {
					w.exit(r.PID)
					return recov2TStillRunning()
				}
				b.waitRelease = func(context.Context) bool { return false }
			})
			// The stop's error comes with the exit already visible: the tick checks the release instead of stopping
			// again.
			res := recov2TSetupTick(t, w, m, []string{recov2TSA, recov2TW, recov2TFinished}, proxyrecovery.PortStuck)
			w.until(res.RetryAt)
			return 3
		},
	},
	"101": {
		label: "an own instance whose release was confirmed, exit not observed",
		setup: func(t *testing.T, w *world, m *proxyrecovery.Monitor) int {
			tick(t, m)
			time.Sleep(30 * time.Second)
			w.set(func(b *behaviour) {
				b.stopOwned = func(context.Context, procinfo.Record) error { return nil }
				b.start = func(context.Context) (proxyrecovery.Child, error) {
					return proxyrecovery.Child{}, errors.New("the proxy could not be started")
				}
			})
			// The failed start keeps the stopped instance and its facts.
			res := recov2TSetupTick(t, w, m, []string{recov2TSA, recov2TW, recov2TStart, recov2TFinished}, proxyrecovery.Starting)
			w.until(res.RetryAt)
			return 3
		},
	},
	"111": {
		label: "an own instance whose release was confirmed and which exited",
		setup: func(t *testing.T, w *world, m *proxyrecovery.Monitor) int {
			tick(t, m)
			time.Sleep(30 * time.Second)
			w.set(func(b *behaviour) {
				b.stopOwned = func(context.Context, procinfo.Record) error { return nil }
				b.start = func(context.Context) (proxyrecovery.Child, error) {
					return proxyrecovery.Child{}, errors.New("the proxy could not be started")
				}
			})
			res := recov2TSetupTick(t, w, m, []string{recov2TSA, recov2TW, recov2TStart, recov2TFinished}, proxyrecovery.Starting)
			w.exit(900)
			synctest.Wait()
			w.until(res.RetryAt)
			return 3
		},
	},
}

// recov2TOtherToken returns the record of the proxy the world started with process number pid, with the same
// generation and another start token: a different instance that only the start token tells apart.
func recov2TOtherToken(pid int) procinfo.Record {
	r := proxyRecord(pid)
	r.StartToken += "-other"
	return r
}

// recov2TOtherGeneration returns the record of the proxy the world started with process number pid, with the same
// start token and another generation: a different record that only the generation tells apart.
func recov2TOtherGeneration(pid int) procinfo.Record {
	r := proxyRecord(pid)
	r.Generation += "-other"
	return r
}

// recov2TCell is one cell of the decision table, or a cell with one call's outcome changed by tweak. calls are the
// calls after the column's prefix, or Stop's calls in the Stop column.
type recov2TCell struct {
	row, column string
	tweak       string
	calls       []string
	state       proxyrecovery.State
	pid         int
	retry       time.Duration
	// stop is the calls of a Stop after the observed tick.
	stop []string
}

// recov2TTweaks change one call's outcome after the column's fixture is in place.
var recov2TTweaks = map[string]func(w *world){
	"a holder's stop fails": func(w *world) {
		w.set(func(b *behaviour) {
			b.stopOwned = func(_ context.Context, r procinfo.Record) error {
				if r.PID == 4242 {
					return errors.New("the holder could not be stopped")
				}
				w.exit(r.PID)
				return nil
			}
		})
	},
	"a holder's release check reports the port held": func(w *world) {
		w.set(func(b *behaviour) { b.waitRelease = func(context.Context) bool { return false } })
	},
	"the own instance exits inside the record read": func(w *world) {
		w.set(func(b *behaviour) {
			b.recorded = func(ctx context.Context, pid int) (procinfo.Record, error) {
				w.exit(900)
				return w.lookup(ctx, pid)
			}
		})
	},
	"the own instance exits during the holder's release check": func(w *world) {
		var checks int
		w.set(func(b *behaviour) {
			b.waitRelease = func(context.Context) bool {
				w.mu.Lock()
				checks++
				first := checks == 1
				w.mu.Unlock()
				if first {
					w.exit(900)
				}
				return true
			}
		})
	},
	"the post-start probe answers": func(w *world) { w.answers(false, true) },
	"the own instance exits while its stop is journaled": func(w *world) {
		w.set(func(b *behaviour) {
			b.record = func(name string) {
				if name == "proxy-stop-requested" {
					w.exit(900)
				}
			}
		})
	},
}

// recov2TCells lists every reachable cell of the decision table and the call outcomes the tweaks stage. The cells of
// an own instance whose successful stop has a check outstanding are not here: only Stop cancels a tick, and a stopped
// monitor admits no tick, so only the Stop column is reachable, which TestStopResumesInterruptedCleanup decides.
var recov2TCells = []recov2TCell{
	{row: "none", column: "free", calls: []string{recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 900, retry: time.Second},
	{row: "none", column: "other", calls: []string{recov2TJ, recov2TSH, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 900, retry: time.Second},
	{row: "none", column: "unidentified", calls: []string{recov2TFinished}, state: proxyrecovery.OwnerUnknown, retry: time.Second},
	{row: "none", column: "stop", calls: []string{}},

	{row: "000", column: "free", calls: []string{recov2TSA, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 2 * time.Second},
	{row: "000", column: "own", calls: []string{recov2TJ, recov2TSA, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 2 * time.Second},
	{row: "000", column: "other", calls: []string{recov2TJ, recov2TSH, recov2TW, recov2TSA, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 2 * time.Second},
	{row: "000", column: "unidentified", calls: []string{recov2TFinished}, state: proxyrecovery.OwnerUnknown, retry: 2 * time.Second, stop: []string{recov2TSA, recov2TW}},
	{row: "000", column: "stop", calls: []string{recov2TSA, recov2TW}},

	{row: "010", column: "free", calls: []string{recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 2 * time.Second},
	{row: "010", column: "own", calls: []string{recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 2 * time.Second},
	{row: "010", column: "other", calls: []string{recov2TJ, recov2TSH, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 2 * time.Second},
	{row: "010", column: "unidentified", calls: []string{recov2TFinished}, state: proxyrecovery.OwnerUnknown, retry: 2 * time.Second, stop: []string{}},
	{row: "010", column: "stop", calls: []string{}},

	{row: "100 failed", column: "free", calls: []string{recov2TSA, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
	{row: "100 failed", column: "own", calls: []string{recov2TJ, recov2TSA, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
	{row: "100 failed", column: "other", calls: []string{recov2TJ, recov2TSH, recov2TW, recov2TSA, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
	{row: "100 failed", column: "unidentified", calls: []string{recov2TFinished}, state: proxyrecovery.OwnerUnknown, retry: 4 * time.Second, stop: []string{recov2TSA, recov2TW}},
	{row: "100 failed", column: "stop", calls: []string{recov2TSA, recov2TW}},

	{row: "100 held", column: "free", calls: []string{recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
	{row: "100 held", column: "own", calls: []string{recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
	{row: "100 held", column: "other", calls: []string{recov2TJ, recov2TSH, recov2TW, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
	{row: "100 held", column: "unidentified", calls: []string{recov2TFinished}, state: proxyrecovery.OwnerUnknown, retry: 4 * time.Second, stop: []string{}},
	{row: "100 held", column: "stop", calls: []string{}},

	{row: "110 owed", column: "free", calls: []string{recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
	{row: "110 owed", column: "own", calls: []string{recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
	{row: "110 owed", column: "other", calls: []string{recov2TJ, recov2TSH, recov2TW, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
	{row: "110 owed", column: "unidentified", calls: []string{recov2TFinished}, state: proxyrecovery.OwnerUnknown, retry: 4 * time.Second, stop: []string{recov2TW}},
	{row: "110 owed", column: "stop", calls: []string{recov2TW}},

	{row: "110 held", column: "free", calls: []string{recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
	{row: "110 held", column: "own", calls: []string{recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
	{row: "110 held", column: "other", calls: []string{recov2TJ, recov2TSH, recov2TW, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
	{row: "110 held", column: "unidentified", calls: []string{recov2TFinished}, state: proxyrecovery.OwnerUnknown, retry: 4 * time.Second, stop: []string{}},
	{row: "110 held", column: "stop", calls: []string{}},

	{row: "101", column: "free", calls: []string{recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
	{row: "101", column: "own", calls: []string{recov2TFinished}, state: proxyrecovery.PortStuck, retry: 4 * time.Second, stop: []string{}},
	{row: "101", column: "other", calls: []string{recov2TJ, recov2TSH, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
	{row: "101", column: "unidentified", calls: []string{recov2TFinished}, state: proxyrecovery.OwnerUnknown, retry: 4 * time.Second, stop: []string{}},
	{row: "101", column: "stop", calls: []string{}},

	{row: "111", column: "free", calls: []string{recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
	{row: "111", column: "own", calls: []string{recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
	{row: "111", column: "other", calls: []string{recov2TJ, recov2TSH, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
	{row: "111", column: "unidentified", calls: []string{recov2TFinished}, state: proxyrecovery.OwnerUnknown, retry: 4 * time.Second, stop: []string{}},
	{row: "111", column: "stop", calls: []string{}},

	{row: "000", column: "other", tweak: "a holder's stop fails", calls: []string{recov2TJ, recov2TSH, recov2TFinished}, state: proxyrecovery.PortStuck, retry: 2 * time.Second, stop: []string{recov2TSA, recov2TW}},
	{row: "000", column: "other", tweak: "a holder's release check reports the port held", calls: []string{recov2TJ, recov2TSH, recov2TW, recov2TFinished}, state: proxyrecovery.PortStuck, retry: 2 * time.Second, stop: []string{recov2TSA, recov2TW}},
	{row: "000", column: "own", tweak: "the own instance exits while its stop is journaled", calls: []string{recov2TJ, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 2 * time.Second},
	{row: "101", column: "own", tweak: "the own instance exits inside the record read", calls: []string{recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second, stop: []string{"stop-owned:901", recov2TW}},
	{row: "000", column: "other", tweak: "the own instance exits during the holder's release check", calls: []string{recov2TJ, recov2TSH, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 2 * time.Second},
	{row: "100 failed", column: "other", tweak: "the own instance exits during the holder's release check", calls: []string{recov2TJ, recov2TSH, recov2TW, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
	{row: "none", column: "free", tweak: "the post-start probe answers", calls: []string{recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Recovered, pid: 900},
	{row: "100 failed", column: "own", tweak: "the own instance exits while its stop is journaled", calls: []string{recov2TJ, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished}, state: proxyrecovery.Starting, pid: 901, retry: 4 * time.Second},
}

// recov2TJournalOf returns the events the calls journal, in order, with the fields the monitor owns: attempt n, a
// stop request naming holder, the replacement pid and the finish with state.
func recov2TJournalOf(calls []string, n, holder, pid int, state proxyrecovery.State) []event {
	var out []event
	for _, c := range calls {
		switch c {
		case "record:proxy-recovery-started":
			out = append(out, attemptEvent(n))
		case recov2TJ:
			out = append(out, stopRequestedEvent(holder))
		case recov2TStarted:
			out = append(out, startedEvent(pid))
		case recov2TFinished:
			out = append(out, finishedEvent(state))
		}
	}
	return out
}

// TestOwnChildDecisionTable decides the own instance's decision table cell by cell: each row's facts are reached
// from a fresh monitor through public calls, then one tick is observed in one column, or Stop is called. Every cell
// fixes the tick's whole call sequence, its journal, its state, its process number and its retry time, and the calls
// of a Stop after it where the cell needs them. The setup's own attempt is checked as exactly: a stop that fails with
// the instance still running ends the attempt, a stop that fails with its exit visible is followed by the release
// check instead of a second stop, a completed check that reports the port held ends the attempt, and a failed start
// after a confirmed release keeps the stopped instance.
func TestOwnChildDecisionTable(t *testing.T) {
	tests := map[string]recov2TCell{}
	for _, c := range recov2TCells {
		kind := "success"
		if c.state == proxyrecovery.PortStuck || c.state == proxyrecovery.OwnerUnknown || c.state == proxyrecovery.PortOwned {
			kind = "error"
		}
		column := "Stop"
		if c.column != "stop" {
			column = recov2TColumns[c.column].label
		}
		name := fmt.Sprintf("%s: %s, %s", kind, recov2TRows[c.row].label, column)
		if c.tweak != "" {
			name += ", " + c.tweak
		}
		if _, dup := tests[name]; dup {
			t.Fatalf("test table: two cells are named %q", name)
		}
		tests[name] = c
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				w := newWorld(t)
				w.answers(false)
				w.listens(false)
				m := newMonitor(t, w.options(true))
				n := recov2TRows[tt.row].setup(t, w, m)
				recov2TDefaults(w)
				w.sequence()
				w.journal()
				stopsBefore := len(w.stops())
				if tt.column == "stop" {
					if err := stop(t, m); err != nil {
						t.Errorf("Stop: %v", err)
					}
					if diff := gocmp.Diff(tt.calls, w.sequence(), cmpopts.EquateEmpty()); diff != "" {
						t.Errorf("calls of Stop (-want +got):\n%s", diff)
					}
					if got := w.journal(); len(got) != 0 {
						t.Errorf("Stop journaled %v", got)
					}
					return
				}
				col := recov2TColumns[tt.column]
				col.set(w)
				if tt.tweak != "" {
					recov2TTweaks[tt.tweak](w)
				}
				at := w.now()
				res := tick(t, m)
				want := append(slices.Clone(col.prefix), tt.calls...)
				if diff := gocmp.Diff(want, w.sequence()); diff != "" {
					t.Errorf("calls of the tick (-want +got):\n%s", diff)
				}
				wantRes := proxyrecovery.Result{State: tt.state, PID: tt.pid, RetryAt: at.Add(tt.retry)}
				if tt.state == proxyrecovery.Recovered {
					wantRes.RetryAt = time.Time{}
				}
				if diff := gocmp.Diff(wantRes, res); diff != "" {
					t.Errorf("result of the tick (-want +got):\n%s", diff)
				}
				if diff := recov2TJournalDiff(recov2TJournalOf(want, n, col.holder, tt.pid, tt.state), w.journal()); diff != "" {
					t.Errorf("journal of the tick: %s", diff)
				}
				var stopped []procinfo.Record
				for _, c := range tt.calls {
					switch c {
					case recov2TSA:
						stopped = append(stopped, proxyRecord(900))
					case recov2TSH:
						stopped = append(stopped, proxyRecord(4242))
					}
				}
				if diff := gocmp.Diff(stopped, w.stops()[stopsBefore:], cmpopts.EquateEmpty()); diff != "" {
					t.Errorf("records the tick stopped, each whole (-want +got):\n%s", diff)
				}
				if tt.stop != nil {
					if err := stop(t, m); err != nil {
						t.Errorf("Stop: %v", err)
					}
					if diff := gocmp.Diff(tt.stop, w.sequence(), cmpopts.EquateEmpty()); diff != "" {
						t.Errorf("calls of a Stop after the tick (-want +got):\n%s", diff)
					}
				}
			})
		})
	}
}

// TestOwnChildClassification decides how the deciding sample and the owner lookup classify the port's holder while
// an own instance, never stopped, is alive past its grace: a failed sample, whatever its boolean, and a failed
// lookup, whatever its class, are owner-unknown with no record read; an owner of this root without a positive
// process number, a Node gateway and an unknown holder are unidentified with no record read; an unresolved holder and
// a lookup that finds the port unowned are port-owned; a record read that fails or names another process number is
// unidentified. None of them stops or starts anything, and the own instance stays due for Stop. A record for the own
// process number that is not the own instance's whole record names another holder, although the own instance has
// not been seen to exit: that holder is stopped by its own record and its release confirmed, and then the own instance
// is stopped and checked as well before the replacement starts. A foreign holder is decided by
// TestForeignHaltWithOwnChild.
func TestOwnChildClassification(t *testing.T) {
	lookup := errors.New("the holder could not be looked up")
	sampleFailed := errors.New("the listener table could not be read")
	unidentifiedAfterResolve := []string{"probe", "listening", "probe", "record:proxy-recovery-started", "binary", "listening", "resolve", recov2TFinished}
	unidentifiedAfterRecorded := []string{"probe", "listening", "probe", "record:proxy-recovery-started", "binary", "listening", "resolve", "recorded:900", recov2TFinished}
	tests := map[string]struct {
		set   func(w *world)
		calls []string
		state proxyrecovery.State
		pid   int
		// holder is the process number a stop request names.
		holder int
		stops  []procinfo.Record
		stop   []string
	}{
		"error: a deciding sample that fails after a free first sample": {
			set: func(w *world) {
				var n int
				w.set(func(b *behaviour) {
					b.listening = func(context.Context) (bool, error) {
						w.mu.Lock()
						defer w.mu.Unlock()
						n++
						if n == 1 {
							return false, nil
						}
						return false, sampleFailed
					}
				})
			},
			calls: []string{"probe", "listening", "record:proxy-recovery-started", "binary", "listening", recov2TFinished},
			state: proxyrecovery.OwnerUnknown,
			stop:  []string{recov2TSA, recov2TW},
		},
		"error: a deciding sample that fails while it reports the port bound": {
			set: func(w *world) {
				var n int
				w.set(func(b *behaviour) {
					b.listening = func(context.Context) (bool, error) {
						w.mu.Lock()
						defer w.mu.Unlock()
						n++
						if n == 1 {
							return false, nil
						}
						return true, sampleFailed
					}
				})
			},
			calls: []string{"probe", "listening", "record:proxy-recovery-started", "binary", "listening", recov2TFinished},
			state: proxyrecovery.OwnerUnknown,
			stop:  []string{recov2TSA, recov2TW},
		},
		"error: a failed owner lookup that names the own process number": {
			set:   func(w *world) { w.listens(true); w.owner(ownership.Owner{Class: ownership.Ours, PID: 900}, lookup) },
			calls: unidentifiedAfterResolve,
			state: proxyrecovery.OwnerUnknown,
			stop:  []string{recov2TSA, recov2TW},
		},
		"error: an owner of this root with a negative process number": {
			set:   func(w *world) { w.listens(true); w.owner(ownership.Owner{Class: ownership.Ours, PID: -1}, nil) },
			calls: unidentifiedAfterResolve,
			state: proxyrecovery.OwnerUnknown,
			stop:  []string{recov2TSA, recov2TW},
		},
		"error: a record read that returns the kept record with an error": {
			set: func(w *world) {
				w.listens(true)
				w.owner(ownership.Owner{Class: ownership.Ours, PID: 900}, nil)
				w.set(func(b *behaviour) {
					b.recorded = func(context.Context, int) (procinfo.Record, error) { return proxyRecord(900), errNoRecord }
				})
			},
			calls: unidentifiedAfterRecorded,
			state: proxyrecovery.OwnerUnknown,
			stop:  []string{recov2TSA, recov2TW},
		},
		"success: a record for the own process number and generation with another start token is another holder": {
			set: func(w *world) {
				w.listens(true)
				w.owner(ownership.Owner{Class: ownership.Ours, PID: 900}, nil)
				w.set(func(b *behaviour) {
					b.recorded = func(ctx context.Context, pid int) (procinfo.Record, error) {
						if pid == 900 {
							return recov2TOtherToken(900), nil
						}
						return w.lookup(ctx, pid)
					}
					b.stopOwned = func(_ context.Context, r procinfo.Record) error {
						if r == recov2TOtherToken(900) {
							w.listens(false)
							return nil
						}
						w.exit(r.PID)
						return nil
					}
				})
			},
			calls: []string{
				"probe", "listening", "probe", "record:proxy-recovery-started", "binary", "listening", "resolve", "recorded:900",
				recov2TJ, recov2TSA, recov2TW, recov2TSA, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished,
			},
			state:  proxyrecovery.Starting,
			pid:    901,
			holder: 900,
			stops:  []procinfo.Record{recov2TOtherToken(900), proxyRecord(900)},
			stop:   []string{"stop-owned:901", recov2TW},
		},
		"success: a record for the own process number and start token with another generation is another holder": {
			set: func(w *world) {
				w.listens(true)
				w.owner(ownership.Owner{Class: ownership.Ours, PID: 900}, nil)
				w.set(func(b *behaviour) {
					b.recorded = func(ctx context.Context, pid int) (procinfo.Record, error) {
						if pid == 900 {
							return recov2TOtherGeneration(900), nil
						}
						return w.lookup(ctx, pid)
					}
					b.stopOwned = func(_ context.Context, r procinfo.Record) error {
						if r == recov2TOtherGeneration(900) {
							w.listens(false)
							return nil
						}
						w.exit(r.PID)
						return nil
					}
				})
			},
			calls: []string{
				"probe", "listening", "probe", "record:proxy-recovery-started", "binary", "listening", "resolve", "recorded:900",
				recov2TJ, recov2TSA, recov2TW, recov2TSA, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished,
			},
			state:  proxyrecovery.Starting,
			pid:    901,
			holder: 900,
			stops:  []procinfo.Record{recov2TOtherGeneration(900), proxyRecord(900)},
			stop:   []string{"stop-owned:901", recov2TW},
		},
		"error: an owner of this root without a positive process number": {
			set:   func(w *world) { w.listens(true); w.owner(ownership.Owner{Class: ownership.Ours}, nil) },
			calls: unidentifiedAfterResolve,
			state: proxyrecovery.OwnerUnknown,
			stop:  []string{recov2TSA, recov2TW},
		},
		"error: the Node gateway of this install": {
			set: func(w *world) {
				w.listens(true)
				w.owner(ownership.Owner{Class: ownership.LegacyNode, PID: 900, Reason: "the Node gateway of this install"}, nil)
			},
			calls: unidentifiedAfterResolve,
			state: proxyrecovery.OwnerUnknown,
			stop:  []string{recov2TSA, recov2TW},
		},
		"error: an unknown holder": {
			set:   func(w *world) { w.listens(true); w.owner(ownership.Owner{Class: ownership.Unknown, PID: 900}, nil) },
			calls: unidentifiedAfterResolve,
			state: proxyrecovery.OwnerUnknown,
			stop:  []string{recov2TSA, recov2TW},
		},
		"error: a bound port whose holder is not resolved": {
			set:   func(w *world) { w.listens(true); w.owner(ownership.Owner{Class: ownership.PortOwned}, nil) },
			calls: unidentifiedAfterResolve,
			state: proxyrecovery.PortOwned,
			stop:  []string{recov2TSA, recov2TW},
		},
		"error: a lookup that finds the port unowned": {
			set:   func(w *world) { w.listens(true); w.owner(ownership.Owner{Class: ownership.Unowned}, nil) },
			calls: unidentifiedAfterResolve,
			state: proxyrecovery.PortOwned,
			stop:  []string{recov2TSA, recov2TW},
		},
		"error: a record read that fails for the own process number": {
			set: func(w *world) {
				w.listens(true)
				w.owner(ownership.Owner{Class: ownership.Ours, PID: 900}, nil)
				w.set(func(b *behaviour) {
					b.recorded = func(context.Context, int) (procinfo.Record, error) { return procinfo.Record{}, errNoRecord }
				})
			},
			calls: unidentifiedAfterRecorded,
			state: proxyrecovery.OwnerUnknown,
			stop:  []string{recov2TSA, recov2TW},
		},
		"error: a record read that names another process number": {
			set: func(w *world) {
				w.listens(true)
				w.owner(ownership.Owner{Class: ownership.Ours, PID: 900}, nil)
				w.set(func(b *behaviour) {
					b.recorded = func(context.Context, int) (procinfo.Record, error) { return proxyRecord(901), nil }
				})
			},
			calls: unidentifiedAfterRecorded,
			state: proxyrecovery.OwnerUnknown,
			stop:  []string{recov2TSA, recov2TW},
		},
		"success: another whole record for the own process number is another holder while the own instance lives": {
			set: func(w *world) {
				w.listens(true)
				w.owner(ownership.Owner{Class: ownership.Ours, PID: 900}, nil)
				w.set(func(b *behaviour) {
					b.recorded = func(ctx context.Context, pid int) (procinfo.Record, error) {
						if pid == 900 {
							return recov2TReused(900), nil
						}
						return w.lookup(ctx, pid)
					}
					b.stopOwned = func(_ context.Context, r procinfo.Record) error {
						if r == recov2TReused(900) {
							w.listens(false)
							return nil
						}
						w.exit(r.PID)
						return nil
					}
				})
			},
			calls: []string{
				"probe", "listening", "probe", "record:proxy-recovery-started", "binary", "listening", "resolve", "recorded:900",
				recov2TJ, recov2TSA, recov2TW, recov2TSA, recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished,
			},
			state:  proxyrecovery.Starting,
			pid:    901,
			holder: 900,
			stops:  []procinfo.Record{recov2TReused(900), proxyRecord(900)},
			stop:   []string{"stop-owned:901", recov2TW},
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
				tt.set(w)
				w.sequence()
				w.journal()
				at := w.now()
				res := tick(t, m)
				if diff := gocmp.Diff(tt.calls, w.sequence()); diff != "" {
					t.Errorf("calls of the tick (-want +got):\n%s", diff)
				}
				wantRes := proxyrecovery.Result{State: tt.state, PID: tt.pid, RetryAt: at.Add(2 * time.Second)}
				if diff := gocmp.Diff(wantRes, res); diff != "" {
					t.Errorf("result of the tick (-want +got):\n%s", diff)
				}
				if diff := recov2TJournalDiff(recov2TJournalOf(tt.calls, 2, tt.holder, tt.pid, tt.state), w.journal()); diff != "" {
					t.Errorf("journal of the tick: %s", diff)
				}
				if diff := gocmp.Diff(tt.stops, w.stops(), cmpopts.EquateEmpty()); diff != "" {
					t.Errorf("records the tick stopped (-want +got):\n%s", diff)
				}
				recov2TDefaults(w)
				if err := stop(t, m); err != nil {
					t.Errorf("Stop: %v", err)
				}
				if diff := gocmp.Diff(tt.stop, w.sequence()); diff != "" {
					t.Errorf("calls of a Stop after the tick (-want +got):\n%s", diff)
				}
			})
		})
	}
}

// TestStopOwnStopErrorWithExit decides a Stop whose stop of the own instance returns an error while that instance's
// exit is already visible when the error is handled: no second stop is made, the release check runs in the same Stop
// whatever it answers, and every caller of that cleanup, the one that joined it while its check was held included,
// gets the stop's error; the instance is then discharged, so a later Stop returns nil and calls nothing. A stop error
// whose instance is still running is decided by TestStopFailedOwnStop.
func TestStopOwnStopErrorWithExit(t *testing.T) {
	tests := map[string]struct {
		released bool
		// joined holds the release check until a second Stop has joined the cleanup.
		joined bool
	}{
		"error: the release check in the same Stop reports the port free":                {released: true},
		"error: the release check in the same Stop reports the port still held":          {released: false},
		"error: a Stop that joined while the release check was held gets the same error": {released: true, joined: true},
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
				h := newHeldCall(t)
				w.set(func(b *behaviour) {
					b.stopOwned = func(_ context.Context, r procinfo.Record) error {
						w.exit(r.PID)
						return injected
					}
					b.waitRelease = func(ctx context.Context) bool {
						if tt.joined {
							h.wait(ctx, false)
						}
						return tt.released
					}
				})
				first := goStop(m, t.Context())
				var second *pending[struct{}]
				if tt.joined {
					await(t, h.in, "the cleanup's release check")
					synctest.Wait()
					second = goStop(m, t.Context())
					synctest.Wait()
					if first.finished() || second.finished() {
						t.Errorf("a Stop returned while the cleanup's release check was held: first %v, joined %v", first.finished(), second.finished())
					}
					h.release()
				}
				if _, err := first.result(t, "the Stop"); !errors.Is(err, injected) {
					t.Errorf("the Stop whose stop failed with the exit visible returned %v; want an error that is or wraps %v", err, injected)
				}
				if second != nil {
					if _, err := second.result(t, "the Stop that joined"); !errors.Is(err, injected) {
						t.Errorf("the Stop that joined the cleanup returned %v; want an error that is or wraps %v", err, injected)
					}
				}
				if diff := gocmp.Diff([]string{recov2TSA, recov2TW}, w.sequence()); diff != "" {
					t.Errorf("calls of that cleanup (-want +got):\n%s", diff)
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
				if got := w.journal(); len(got) != 0 {
					t.Errorf("the Stops journaled %v", got)
				}
			})
		})
	}
}

// TestStopDuringOwnReleaseCheck decides a Stop that arrives while a tick checks the release owed for the own
// instance, and the check returns after Stop has marked the monitor. The tick returns stopped with no process and no
// retry time, and starts nothing. A true answer is accounted for as a confirmed release, so the cleanup calls nothing.
// A false answer then is not a completed check. After the tick's own successful stop, whether the instance has
// exited or not, the check is then owed, and the cleanup makes it: once, on a context of its own, after the tick has
// returned, while Stop still waits, and with no second stop. When the held check is a retry after a check that
// already completed with false, the earlier completion stands and the cleanup calls nothing.
func TestStopDuringOwnReleaseCheck(t *testing.T) {
	tests := map[string]struct {
		// row is the row of the decision table the observed tick starts from; "000" makes the tick stop the instance
		// first.
		row string
		// live makes the tick's stop succeed without the instance exiting.
		live     bool
		released bool
		held     []string
		cleanup  []string
		stops    int
	}{
		"success: a false check after Stop, the instance live after its stop: the cleanup makes the check": {
			row: "000", live: true,
			held:    []string{"probe", "listening", "record:proxy-recovery-started", "binary", "listening", recov2TSA, recov2TW},
			cleanup: []string{recov2TW}, stops: 1,
		},
		"success: a false check after Stop, the instance exited in its stop: the cleanup makes the check": {
			row:     "000",
			held:    []string{"probe", "listening", "record:proxy-recovery-started", "binary", "listening", recov2TSA, recov2TW},
			cleanup: []string{recov2TW}, stops: 1,
		},
		"success: a true check after Stop, the instance exited in its stop, is accounted for": {
			row: "000", released: true,
			held:    []string{"probe", "listening", "record:proxy-recovery-started", "binary", "listening", recov2TSA, recov2TW},
			cleanup: []string{}, stops: 1,
		},
		"success: a true check after Stop, the instance live after its stop, is accounted for": {
			row: "000", live: true, released: true,
			held:    []string{"probe", "listening", "record:proxy-recovery-started", "binary", "listening", recov2TSA, recov2TW},
			cleanup: []string{}, stops: 1,
		},
		"success: a false retry check after Stop leaves the earlier completed check standing": {
			row:     "100 held",
			held:    []string{"probe", "listening", "record:proxy-recovery-started", "binary", "listening", recov2TW},
			cleanup: []string{}, stops: 1,
		},
		"success: a false retry check after Stop, the instance exited, leaves the earlier completed check standing": {
			row:     "110 held",
			held:    []string{"probe", "listening", "record:proxy-recovery-started", "binary", "listening", recov2TW},
			cleanup: []string{}, stops: 1,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				w := newWorld(t)
				w.answers(false)
				w.listens(false)
				m := newMonitor(t, w.options(true))
				recov2TRows[tt.row].setup(t, w, m)
				recov2TDefaults(w)
				h := newHeldCall(t)
				g := newGate()
				t.Cleanup(g.open)
				var checks int
				var tickCtx context.Context
				w.set(func(b *behaviour) {
					if tt.live {
						b.stopOwned = func(context.Context, procinfo.Record) error { return nil }
					}
					b.waitRelease = func(ctx context.Context) bool {
						w.mu.Lock()
						checks++
						first := checks == 1
						if first {
							tickCtx = ctx
						}
						w.mu.Unlock()
						if first {
							h.wait(ctx, false)
							return tt.released
						}
						_ = g.hold(ctx)
						return true
					}
				})
				w.sequence()
				p := goRecover(m, t.Context())
				await(t, h.in, "the tick's release check")
				synctest.Wait()
				if diff := gocmp.Diff(tt.held, w.sequence()); diff != "" {
					t.Errorf("calls of the tick up to its held release check (-want +got):\n%s", diff)
				}
				s := goStop(m, t.Context())
				synctest.Wait()
				if s.finished() {
					t.Error("Stop returned while the tick's release check was held")
				}
				// The tick's calls receive the cancellation once Stop has marked the monitor.
				w.mu.Lock()
				held := tickCtx
				w.mu.Unlock()
				if held == nil || held.Err() == nil {
					t.Error("the tick's held release check did not see its context end after Stop marked the monitor")
				}
				h.release()
				if len(tt.cleanup) > 0 {
					reached(t, g, "the cleanup's release check")
					synctest.Wait()
					if !p.finished() {
						t.Error("the tick had not returned when the cleanup's release check began: the tick made that check")
					}
					if s.finished() {
						t.Error("Stop returned while the cleanup's release check was held")
					}
					if err := g.heldContext().Err(); err != nil {
						t.Errorf("the cleanup's release check received an ended context: %v", err)
					}
					g.open()
				}
				if _, err := s.result(t, "Stop"); err != nil {
					t.Errorf("Stop: %v", err)
				}
				res, err := p.result(t, "Recover")
				if err != nil {
					t.Errorf("Recover: %v", err)
				}
				if diff := gocmp.Diff(proxyrecovery.Result{State: proxyrecovery.Stopped}, res); diff != "" {
					t.Errorf("result of the tick (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(tt.cleanup, w.sequence(), cmpopts.EquateEmpty()); diff != "" {
					t.Errorf("calls after the check returned, the cleanup's only (-want +got):\n%s", diff)
				}
				if n := w.count("stop-owned"); n != tt.stops {
					t.Errorf("StopOwned was called %d times in all, want %d", n, tt.stops)
				}
				if n := w.count("start"); n != 1 {
					t.Errorf("Start was called %d times in all, want only the first start", n)
				}
				if err := stop(t, m); err != nil {
					t.Errorf("a later Stop: %v", err)
				}
				if got := w.sequence(); len(got) != 0 {
					t.Errorf("a later Stop called %q", got)
				}
			})
		})
	}
}

// TestOwnChildClockOrder decides where a successful start reads the clock: once Start has returned, before the
// started proxy is journaled and before the probe that follows it, for both outcomes of that probe. Every clock read
// is traced among the calls; the calls that are not clock reads are compared whole, and from the start on the trace is
// compared exactly. Clock reads before the start are neither counted nor placed: a monitor with no child and no retry
// time may skip one.
func TestOwnChildClockOrder(t *testing.T) {
	tests := map[string]struct {
		answers bool
		want    proxyrecovery.Result
	}{
		"success: the probe after the start answers":         {answers: true, want: proxyrecovery.Result{State: proxyrecovery.Recovered, PID: 900}},
		"success: the probe after the start does not answer": {want: proxyrecovery.Result{State: proxyrecovery.Starting, PID: 900}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				w := newWorld(t)
				w.answers(false, tt.answers)
				w.listens(false)
				o := w.options(true)
				now := o.Now
				o.Now = func() time.Time {
					w.mu.Lock()
					w.calls = append(w.calls, "now")
					w.all = append(w.all, "now")
					w.mu.Unlock()
					return now()
				}
				m := newMonitor(t, o)
				at := w.now()
				res := tick(t, m)
				got := w.sequence()
				calls := slices.DeleteFunc(slices.Clone(got), func(c string) bool { return c == "now" })
				wantCalls := []string{
					"probe", "listening", "record:proxy-recovery-started", "binary", "listening",
					recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished,
				}
				if diff := gocmp.Diff(wantCalls, calls); diff != "" {
					t.Errorf("calls of the tick, clock reads left out (-want +got):\n%s", diff)
				}
				wantTail := []string{recov2TStart, "now", recov2TStarted, recov2TProbe, recov2TFinished}
				tail := got[max(len(got)-len(wantTail), 0):]
				if diff := gocmp.Diff(wantTail, tail); diff != "" {
					t.Errorf("calls and clock reads from the start on (-want +got):\n%s\nall %q", diff, got)
				}
				if !tt.answers {
					tt.want.RetryAt = at.Add(time.Second)
				}
				if diff := gocmp.Diff(tt.want, res); diff != "" {
					t.Errorf("result of the tick (-want +got):\n%s", diff)
				}
			})
		})
	}
}

// TestOwnChildOpenDone decides that the own instance's exit channel tells an exit only once it is closed: a channel
// that holds a buffered value but stays open is a live child. A tick inside the grace reports it starting; at the end
// of the grace a tick stops it by its whole record and checks the release before the replacement starts; Stop stops
// it by its whole record and checks the release. A fresh value is offered to the channel immediately before each tick
// and Stop under test, so that a value the monitor read earlier cannot hide one it reads there. The channel is closed
// when the test ends.
func TestOwnChildOpenDone(t *testing.T) {
	tests := map[string]struct {
		// tick runs the ticks of the grace and its end before Stop.
		tick bool
		stop []string
	}{
		"success: Stop stops the child whose exit channel holds a value and stays open": {stop: []string{"stop-owned:950", recov2TW}},
		"success: a tick treats the child whose exit channel holds a value and stays open as live": {
			tick: true, stop: []string{"stop-owned:900", recov2TW},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				w := newWorld(t)
				w.answers(false)
				w.listens(false)
				done := make(chan struct{}, 1)
				done <- struct{}{}
				t.Cleanup(func() { close(done) })
				w.set(func(b *behaviour) {
					b.start = func(context.Context) (proxyrecovery.Child, error) {
						return proxyrecovery.Child{Record: proxyRecord(950), Done: done}, nil
					}
				})
				m := newMonitor(t, w.options(true))
				if res := tick(t, m); res.State != proxyrecovery.Starting || res.PID != 950 {
					t.Fatalf("test setup: the first tick = %+v, want starting with PID 950", res)
				}
				recov2TDefaults(w)
				w.sequence()
				offer := func() {
					select {
					case done <- struct{}{}:
					default:
					}
				}
				if tt.tick {
					time.Sleep(5 * time.Second)
					offer()
					if res := tick(t, m); res.State != proxyrecovery.Starting || res.PID != 950 {
						t.Errorf("a tick inside the grace = %+v, want starting with the live child 950", res)
					}
					if diff := gocmp.Diff([]string{"probe"}, w.sequence()); diff != "" {
						t.Errorf("calls of a tick inside the grace (-want +got):\n%s", diff)
					}
					time.Sleep(25 * time.Second)
					offer()
					res := tick(t, m)
					want := []string{
						"probe", "listening", "record:proxy-recovery-started", "binary", "listening",
						"stop-owned:950", recov2TW, recov2TStart, recov2TStarted, recov2TProbe, recov2TFinished,
					}
					if diff := gocmp.Diff(want, w.sequence()); diff != "" {
						t.Errorf("calls of the tick at the end of the grace (-want +got):\n%s", diff)
					}
					if res.State != proxyrecovery.Starting || res.PID != 900 {
						t.Errorf("the tick at the end of the grace = %+v, want starting with the replacement 900", res)
					}
				}
				offer()
				if err := stop(t, m); err != nil {
					t.Errorf("Stop: %v", err)
				}
				if diff := gocmp.Diff(tt.stop, w.sequence()); diff != "" {
					t.Errorf("calls of Stop (-want +got):\n%s", diff)
				}
				var wantStops []procinfo.Record
				wantStops = append(wantStops, proxyRecord(950))
				if tt.tick {
					wantStops = append(wantStops, proxyRecord(900))
				}
				if diff := gocmp.Diff(wantStops, w.stops()); diff != "" {
					t.Errorf("records stopped in all (-want +got):\n%s", diff)
				}
			})
		})
	}
}
