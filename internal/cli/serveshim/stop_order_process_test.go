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

//go:build process && (darwin || linux)

package serveshim_test

import (
	"crypto/rand"
	json "encoding/json/v2"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
)

// stopTBound is the watchdog of every wait in the stop tests for an event a correct supervisor produces at once. It
// decides nothing by itself: a row fails on the event it did not see.
const stopTBound = 10 * time.Second

// stopTRecord is the part of a lifecycle record the stop tests compare.
type stopTRecord struct {
	Event  string `json:"event"`
	Signal string `json:"signal"`
	Child  struct {
		PID int `json:"pid"`
	} `json:"child"`
	ExitCode *int `json:"exitCode"`
}

// stopTJournal reads the supervisor's lifecycle journal.
func stopTJournal(t *testing.T, state string) []stopTRecord {
	t.Helper()
	var out []stopTRecord
	for _, raw := range (lifecycle.Files{StateDir: state}).Records() {
		var rec stopTRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			t.Fatalf("read a lifecycle record %q: %v", raw, err)
		}
		out = append(out, rec)
	}
	return out
}

// stopTStopEvents is the journal's stop sequence: every stop record, worker exit and supervisor exit, in order, each
// written as its event and its child's pid, signal or exit code.
func stopTStopEvents(t *testing.T, state string) []string {
	t.Helper()
	var out []string
	for _, rec := range stopTJournal(t, state) {
		switch rec.Event {
		case "supervisor-stop-requested":
			out = append(out, rec.Event+" "+rec.Signal)
		case "worker-stop-requested":
			out = append(out, fmt.Sprintf("%s %d %s", rec.Event, rec.Child.PID, rec.Signal))
		case "worker-exit":
			out = append(out, fmt.Sprintf("%s %d", rec.Event, rec.Child.PID))
		case "supervisor-exit":
			code := "none"
			if rec.ExitCode != nil {
				code = strconv.Itoa(*rec.ExitCode)
			}
			out = append(out, rec.Event+" "+code)
		}
	}
	return out
}

// stopTJournalEvents returns the event of every record in the journal of state, for use where a test cannot fail,
// such as inside a hook; a record that cannot be read is reported as "unreadable".
func stopTJournalEvents(state string) []string {
	var out []string
	for _, raw := range (lifecycle.Files{StateDir: state}).Records() {
		var rec struct {
			Event string `json:"event"`
		}
		if json.Unmarshal(raw, &rec) != nil {
			rec.Event = "unreadable"
		}
		out = append(out, rec.Event)
	}
	return out
}

// stopTCount returns how many journal records have event and, for a worker record, the child pid.
func stopTCount(t *testing.T, state, event string, pid int) int {
	t.Helper()
	n := 0
	for _, rec := range stopTJournal(t, state) {
		if rec.Event == event && (pid == 0 || rec.Child.PID == pid) {
			n++
		}
	}
	return n
}

// stopTReady waits within the watchdog for the readiness line of s and reports whether it came. Unlike awaitReady it
// also ends when the supervisor neither announces itself nor stops, so that a row holding one of its hooks can let it
// go and return.
func stopTReady(t *testing.T, s *ownedShim) bool {
	t.Helper()
	timer := time.NewTimer(stopTBound)
	defer timer.Stop()
	var port int
	select {
	case port = <-s.ready:
	case <-s.done:
	case <-timer.C:
	}
	if port == 0 {
		// Hang protection only: a readiness line that is there by now is still taken.
		select {
		case port = <-s.ready:
		default:
			// Run's result is read only once its return was observed.
			if stopTClosed(s.done) {
				t.Errorf("supervisor stopped before it was ready: %v; stderr: %s", s.result, s.stderr)
			} else {
				t.Errorf("test infrastructure: the supervisor announced no readiness; stderr: %s", s.stderr)
			}
			return false
		}
	}
	s.readyAt = time.Now()
	s.public = net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	return true
}

// stopTNextChild is nextChild within the watchdog: it returns the next worker the supervisor started, or nil once it
// failed the test because none came, so that a row holding one of the supervisor's hooks can let it go and return.
func stopTNextChild(t *testing.T, s *ownedShim) *ownedChild {
	t.Helper()
	return stopTNextCounting(t, s.children, s.done)
}

// stopTServing makes the first worker serve and report and checks that a relayed request reached it.
func stopTServing(t *testing.T, s *ownedShim) *ownedChild {
	t.Helper()
	child := (*ownedChild)(nil)
	if stopTReady(t, s) {
		child = stopTNextChild(t, s)
	}
	if child == nil {
		t.FailNow()
	}
	child.command(t, "serve", "serving")
	child.command(t, "report", "reported")
	if diff := gocmp.Diff(ownedProbeResult{Status: http.StatusOK, ChildPID: child.pid}, s.probe(t, rand.Text())); diff != "" {
		t.Fatalf("request to the reporting child (-want +got):\n%s", diff)
	}
	return child
}

// stopTFarewellAfter reads the child's next line, which must be its farewell once its supervisor went away.
func stopTFarewellAfter(t *testing.T, child *ownedChild, want string) {
	t.Helper()
	if diff := gocmp.Diff(want, child.farewell(t)); diff != "" {
		t.Errorf("the worker's farewell (-want +got):\n%s", diff)
	}
}

// TestStopRecordAndPublicationOrder checks the order a stop with stop records keeps against the work that was under way
// when it came. A pid-record write already admitted commits before the stopping worker's liveness is closed; a worker
// whose exit the supervisor had not acted on when the stop came, or that exits while the stop records are held, is
// journaled after them; a worker whose exit was acted on before the stop gets no stop record and no successor; a worker
// whose launch the stop found in progress is not disconnected before the stop lets go of it; and a record committed
// when the stop comes never makes its worker eligible. The stop is the fixture channel's shutdown message, which
// writes stop records. Each supervisor runs in a hooked helper process, which gets its own copy of the channel's
// descriptor; the report timer is held for the whole row.
func TestStopRecordAndPublicationOrder(t *testing.T) {
	start := func(t *testing.T, hooks map[string]string) *stopTHelper {
		hooks["ReportExpiring"] = stopTHoldEvery
		return stopTStartHelper(t, stopTHelperOptions{child: stopTCounting, channel: true, hooks: hooks})
	}
	finished := func(t *testing.T, h *stopTHelper) bool {
		result, ok := h.finish(t)
		if ok && result != "nil" {
			t.Errorf("Run returned %s; want nil after an orderly stop; stderr: %s", result, h.stderr())
		}
		return ok
	}
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"error: a pid-record write held when the stop comes commits before the worker's liveness is closed": {func(t *testing.T) {
			h := start(t, map[string]string{"Recording": stopTHoldFirst, "Published": stopTReport, "LivenessClosing": stopTReport})
			if !h.awaitReady(t) {
				return
			}
			child := stopTNextCounting(t, h.children.counting, h.finished)
			if child == nil {
				return
			}
			child.command(t, "serve", "serving")
			child.command(t, "report", "reported")
			if !h.awaitHook(t, "Recording") {
				return
			}
			h.shutdown()
			if !stopTHelperRecords(t, h, "supervisor-stop-requested fixture-shutdown", fmt.Sprintf("worker-stop-requested %d fixture-shutdown", child.pid)) {
				return
			}
			h.release(t, "Recording")
			if !finished(t, h) {
				return
			}
			// A liveness close before the publication join would come while the write is still held, before its commit
			// and the Published hook that follows it.
			events := h.events()
			i, j := slices.Index(events, "Published "+strconv.Itoa(child.pid)), slices.IndexFunc(events, func(e string) bool {
				return strings.HasPrefix(e, "LivenessClosing "+strconv.Itoa(child.pid)+" ")
			})
			if i < 0 || j < 0 || i > j {
				t.Errorf("hook calls %q; want Published of worker %d and then its LivenessClosing", events, child.pid)
			}
		}},
		"error: a worker that exits while the stop records are held journals its exit after them": {func(t *testing.T) {
			h := start(t, map[string]string{"StopInhibited": stopTHoldFirst, "ExitBarriers": stopTReport})
			child := stopTHelperServing(t, h)
			h.shutdown()
			if !h.awaitHook(t, "StopInhibited") {
				return
			}
			child.tell(t, "crash")
			// The exit watcher holds the stop's journal barrier: one barrier, and no exit record while it is held.
			if first, ok := h.awaitFirstCall(t, "ExitBarriers", strconv.Itoa(child.pid)+" "); ok && first != strconv.Itoa(child.pid)+" 1" {
				t.Errorf("worker %d's first barrier report is %q (all reports %q); want one barrier", child.pid, first, h.calls("ExitBarriers"))
			}
			if n := stopTCount(t, h.state, "worker-exit", child.pid); n != 0 {
				t.Errorf("the journal holds %d exit records of worker %d while the stop records are held; want none", n, child.pid)
			}
			h.release(t, "StopInhibited")
			if !finished(t, h) {
				return
			}
			want := []string{"supervisor-stop-requested fixture-shutdown", fmt.Sprintf("worker-stop-requested %d fixture-shutdown", child.pid), fmt.Sprintf("worker-exit %d", child.pid), "supervisor-exit 0"}
			if diff := gocmp.Diff(want, stopTStopEvents(t, h.state)); diff != "" {
				t.Errorf("stop sequence of the journal (-want +got):\n%s", diff)
			}
		}},
		"error: a worker whose exit was observed but not acted on when the stop came is journaled after the stop records": {func(t *testing.T) {
			h := start(t, map[string]string{"ExitObserved": stopTHoldFirst, "ExitBarriers": stopTReport})
			child := stopTHelperServing(t, h)
			child.tell(t, "crash")
			if !h.awaitCall(t, "ExitObserved", strconv.Itoa(child.pid)) {
				return
			}
			h.shutdown()
			if !stopTHelperRecords(t, h, fmt.Sprintf("worker-stop-requested %d fixture-shutdown", child.pid)) {
				return
			}
			h.release(t, "ExitObserved")
			if first, ok := h.awaitFirstCall(t, "ExitBarriers", strconv.Itoa(child.pid)+" "); ok && first != strconv.Itoa(child.pid)+" 1" {
				t.Errorf("worker %d's first barrier report is %q (all reports %q); want one barrier", child.pid, first, h.calls("ExitBarriers"))
			}
			if !finished(t, h) {
				return
			}
			want := []string{"supervisor-stop-requested fixture-shutdown", fmt.Sprintf("worker-stop-requested %d fixture-shutdown", child.pid), fmt.Sprintf("worker-exit %d", child.pid), "supervisor-exit 0"}
			if diff := gocmp.Diff(want, stopTStopEvents(t, h.state)); diff != "" {
				t.Errorf("stop sequence of the journal (-want +got):\n%s", diff)
			}
		}},
		"success: a worker whose exit was acted on before the stop gets no stop record and no successor": {func(t *testing.T) {
			h := start(t, map[string]string{"Launching": stopTHoldSecond, "Starting": stopTReport, "StopInhibited": stopTReport, "ExitBarriers": stopTReport})
			child := stopTHelperServing(t, h)
			child.tell(t, "crash")
			if !stopTPoll(t, stopTBound, "the exit record of the crashed worker", func() bool {
				return stopTCount(t, h.state, "worker-exit", child.pid) > 0 || stopTClosed(h.finished)
			}) || stopTCount(t, h.state, "worker-exit", child.pid) == 0 {
				t.Fatalf("the supervisor recorded no exit of worker %d; stderr: %s", child.pid, h.stderr())
			}
			// The exit was acted on before any stop: the exit watcher collected no barrier, and reported that before it
			// wrote the record just read.
			if diff := gocmp.Diff([]string{strconv.Itoa(child.pid) + " 0"}, h.calls("ExitBarriers")); diff != "" {
				t.Errorf("barrier reports of a worker that exited before the stop (-want +got):\n%s", diff)
			}
			if !stopTPoll(t, stopTBound, "the replacement's launch", func() bool { return len(h.calls("Launching")) >= 2 || stopTClosed(h.finished) }) {
				return
			}
			if n := len(h.calls("Launching")); n < 2 {
				// The poll ended on finished, so the launcher's result may be read.
				result, err := os.ReadFile(filepath.Join(h.home, stopTResultFile))
				t.Errorf("the hooked supervisor finished after %d launches; want it to launch a replacement for the worker whose exit was acted on before any stop; result %q (%v), launcher %v; stderr: %s", n, result, err, h.runErr, h.stderr())
				return
			}
			h.shutdown()
			if !h.awaitHook(t, "StopInhibited") {
				return
			}
			h.release(t, "Launching")
			if !finished(t, h) {
				return
			}
			if n := stopTCount(t, h.state, "worker-stop-requested", 0); n != 0 {
				t.Errorf("the journal holds %d worker stop records; want none for a worker whose exit was acted on before the stop", n)
			}
			if n := stopTCount(t, h.state, "worker-started", 0); n != 1 {
				t.Errorf("the journal holds %d worker start records; want exactly the first worker's", n)
			}
			if n := len(h.calls("Starting")); n != 1 {
				t.Errorf("a worker process was started %d times; want once, the replacement never", n)
			}
		}},
		"error: a worker started by a launch the stop found in progress is not disconnected before the stop releases it": {func(t *testing.T) {
			h := start(t, map[string]string{"Starting": stopTHoldFirst, "StopInhibited": stopTHoldFirst, "LivenessClosing": stopTReport})
			if !h.awaitReady(t) || !h.awaitHook(t, "Starting") {
				return
			}
			h.shutdown()
			if !h.awaitHook(t, "StopInhibited") {
				return
			}
			h.release(t, "Starting")
			child := stopTNextCounting(t, h.children.counting, h.finished)
			if child == nil {
				return
			}
			// The late worker is still connected to its supervisor while the stop is held before its records: its
			// liveness is open, so it answers a command instead of saying goodbye, and its report pipe is open, so its
			// report is written. A farewell in place of an answer is read once and kept.
			farewell := ""
			for _, step := range []struct{ command, want string }{{"requests", "requests 0 0 0 0"}, {"report", "reported"}} {
				if _, err := io.WriteString(child.conn, step.command+"\n"); err != nil {
					t.Errorf("command %q to the late worker: %v", step.command, err)
					break
				}
				if !child.lines.Scan() {
					t.Errorf("the late worker closed its control connection without an answer to %q: %v", step.command, child.lines.Err())
					break
				}
				reply := child.lines.Text()
				if strings.HasPrefix(reply, "parent gone ") {
					farewell = reply
					t.Errorf("the late worker said %q in answer to %q while the stop was held before its records; want it still connected", reply, step.command)
					break
				}
				if reply != step.want {
					t.Errorf("the late worker answered %q to %q while the stop was held; want %q", reply, step.command, step.want)
				}
			}
			h.release(t, "StopInhibited")
			if !finished(t, h) {
				return
			}
			// Each close is recorded with whether the journal held the supervisor's stop record at that moment.
			if diff := gocmp.Diff([]string{strconv.Itoa(child.pid) + " true"}, h.calls("LivenessClosing")); diff != "" {
				t.Errorf("liveness closes, each with whether the journal held the supervisor's stop record then (-want +got):\n%s", diff)
			}
			if farewell == "" {
				farewell = child.farewell(t)
			}
			if diff := gocmp.Diff("parent gone 0 0 0 0", farewell); diff != "" {
				t.Errorf("the late worker's farewell (-want +got):\n%s", diff)
			}
			if n := stopTCount(t, h.state, "worker-stop-requested", 0); n != 0 {
				t.Errorf("the journal holds %d worker stop records; want none for a worker that was never current", n)
			}
		}},
		"error: a record committed when the stop comes never becomes eligible": {func(t *testing.T) {
			h := start(t, map[string]string{"Published": stopTHoldFirst, "StopInhibited": stopTHoldFirst, "RelayLookup": stopTReport})
			if !h.awaitReady(t) {
				return
			}
			child := stopTNextCounting(t, h.children.counting, h.finished)
			if child == nil {
				return
			}
			child.command(t, "serve", "serving")
			child.command(t, "report", "reported")
			if !h.awaitHook(t, "Published") {
				return
			}
			h.shutdown()
			if !h.awaitHook(t, "StopInhibited") {
				return
			}
			h.release(t, "Published")
			// The listener still serves while the stop is held: a lookup completes, and none finds the worker eligible.
			probe := &ownedShim{public: h.public, token: h.token}
			if diff := gocmp.Diff(ownedRetryable, probe.probe(t, rand.Text())); diff != "" {
				t.Errorf("request while the stop is held after a record committed at the stop (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff("0 0 0 0", child.counts(t)); diff != "" {
				t.Errorf("requests the worker received (-want +got):\n%s", diff)
			}
			h.release(t, "StopInhibited")
			if !finished(t, h) {
				return
			}
			// The lookups are read only now: the helper publishes its result after the recorder that writes them has
			// drained its queue and returned, so the log is complete.
			lookups := h.calls("RelayLookup")
			if refused, eligible := slices.Index(lookups, "false"), slices.Index(lookups, "true"); refused < 0 || eligible >= 0 {
				t.Errorf("the relay's lookups %q; want at least one that found no eligible worker and none that found one", lookups)
			}
		}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			tc.run(t)
		})
	}
}
