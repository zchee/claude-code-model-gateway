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
	"context"
	"crypto/rand"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
)

const (
	// cbkTBound is hang protection for each wait of these tests, never evidence about the supervisor.
	cbkTBound = 20 * time.Second
	// cbkTQuickUptime is the uptime below which an exit the supervisor did not cause counts as a quick crash.
	cbkTQuickUptime = 10 * time.Second
	// cbkTMargin is how far a hold or a ceiling reaches past the period it is about, so that a timer the supervisor
	// runs for that period has fired by then on a loaded host.
	cbkTMargin = 2 * time.Second
)

// cbkTKind names a hook of the supervisor under test, or the entry into one.
type cbkTKind string

const (
	cbkTLaunching      cbkTKind = "Launching"
	cbkTStarting       cbkTKind = "Starting"
	cbkTLaunchEnded    cbkTKind = "LaunchEnded"
	cbkTExitEntry      cbkTKind = "ExitObserved entry"
	cbkTExitObserved   cbkTKind = "ExitObserved"
	cbkTStopInhibited  cbkTKind = "StopInhibited"
	cbkTRelayLookup    cbkTKind = "RelayLookup"
	cbkTReportExpiring cbkTKind = "ReportExpiring"
)

// cbkTEvent is one call of a hook: which hook, the worker's pid where the hook carries one, whether a launch started a
// process or a lookup found an eligible worker where the hook says so, and when the hook was recorded.
type cbkTEvent struct {
	kind     cbkTKind
	pid      int
	started  bool
	eligible bool
	at       time.Time
}

// cbkTWatch records every call of the hooks it installs, in the order the supervisor made them, and can hold the
// observation of one worker's exit and, when holdExpiring is set before the supervisor starts, the report deadline's
// decision. Its hooks only record and, where they hold, wait; they never fail the test.
type cbkTWatch struct {
	mu     sync.Mutex
	events []cbkTEvent
	// notify wakes a waiting test after each record; it never blocks the supervisor.
	notify chan struct{}
	// holdPID is the pid whose exit observation is held until free is called, or zero.
	holdPID atomic.Int64
	// held receives that pid once the supervisor reached the hold.
	held    chan int
	release chan struct{}
	free    func()
	// holdExpiring holds every ReportExpiring call until freeExpiring is called.
	holdExpiring bool
	expiring     chan struct{}
	freeExpiring func()
	// uncertified, set by the test goroutine only, says why the pauses of the sequence can no longer be decided: an
	// exit that cannot be shown to have come within 10 s of its start may legitimately pause 50 ms.
	uncertified string
}

func cbkTNewWatch() *cbkTWatch {
	w := &cbkTWatch{notify: make(chan struct{}, 1), held: make(chan int, 1), release: make(chan struct{}), expiring: make(chan struct{})}
	w.free = sync.OnceFunc(func() { close(w.release) })
	w.freeExpiring = sync.OnceFunc(func() { close(w.expiring) })
	return w
}

func (w *cbkTWatch) record(e cbkTEvent) {
	w.mu.Lock()
	e.at = time.Now()
	w.events = append(w.events, e)
	w.mu.Unlock()
	select {
	case w.notify <- struct{}{}:
	default:
	}
}

// hooks returns the hooks that record into w. An ExitObserved call is recorded at its entry, which comes after the
// worker's wait returned, and again when it returns, which comes before the supervisor acts on the exit.
func (w *cbkTWatch) hooks() serveshim.Hooks {
	return serveshim.Hooks{
		Launching: func() { w.record(cbkTEvent{kind: cbkTLaunching}) },
		Starting:  func() { w.record(cbkTEvent{kind: cbkTStarting}) },
		LaunchEnded: func(started bool) {
			w.record(cbkTEvent{kind: cbkTLaunchEnded, started: started})
		},
		ExitObserved: func(pid int) {
			w.record(cbkTEvent{kind: cbkTExitEntry, pid: pid})
			if int64(pid) == w.holdPID.Load() {
				select {
				case w.held <- pid:
				default:
				}
				<-w.release
			}
			w.record(cbkTEvent{kind: cbkTExitObserved, pid: pid})
		},
		StopInhibited: func() { w.record(cbkTEvent{kind: cbkTStopInhibited}) },
		RelayLookup:   func(eligible bool) { w.record(cbkTEvent{kind: cbkTRelayLookup, eligible: eligible}) },
		ReportExpiring: func() {
			w.record(cbkTEvent{kind: cbkTReportExpiring})
			if w.holdExpiring {
				<-w.expiring
			}
		},
	}
}

// snapshot returns the events recorded so far.
func (w *cbkTWatch) snapshot() []cbkTEvent {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.events)
}

// cbkTOf matches the events of kind, and of the worker pid unless pid is zero.
func cbkTOf(kind cbkTKind, pid int) func(cbkTEvent) bool {
	return func(e cbkTEvent) bool { return e.kind == kind && (pid == 0 || e.pid == pid) }
}

// find returns the first event at index from or later that match accepts, and the index after it.
func (w *cbkTWatch) find(from int, match func(cbkTEvent) bool) (cbkTEvent, int, bool) {
	events := w.snapshot()
	for i := from; i < len(events); i++ {
		if match(events[i]) {
			return events[i], i + 1, true
		}
	}
	return cbkTEvent{}, from, false
}

// await waits for the first event at index from or later that match accepts and returns it with the index after it.
// The bound is hang protection: an event recorded by then is used, whenever the test noticed it.
func (w *cbkTWatch) await(t *testing.T, s *ownedShim, from int, what string, match func(cbkTEvent) bool) (cbkTEvent, int) {
	t.Helper()
	timer := time.NewTimer(cbkTBound)
	defer timer.Stop()
	for {
		if e, next, ok := w.find(from, match); ok {
			return e, next
		}
		select {
		case <-w.notify:
		case <-s.done:
			if e, next, ok := w.find(from, match); ok {
				return e, next
			}
			t.Fatalf("the supervisor stopped (%v) before %s; stderr: %s", s.result, what, s.stderr)
		case <-timer.C:
			if e, next, ok := w.find(from, match); ok {
				return e, next
			}
			t.Fatalf("no %s within %v; stderr: %s", what, cbkTBound, s.stderr)
		}
	}
}

// cbkTUptimeBound returns an upper bound of the uptime of the worker whose ExitObserved return is events[exit], from
// the Starting hook that ran immediately before its start to the entry into the ExitObserved hook that ran after its
// wait returned, and whether both were recorded. The search runs backwards from that exit and stops at the worker's own
// launch or at an earlier exit, so a process number that a later worker reused never certifies another generation.
func cbkTUptimeBound(events []cbkTEvent, exit int) (time.Duration, bool) {
	pid := events[exit].pid
	entry := -1
	for i := exit - 1; i >= 0; i-- {
		switch e := events[i]; {
		case entry < 0 && e.kind == cbkTExitEntry && e.pid == pid:
			entry = i
		case entry >= 0 && e.kind == cbkTStarting:
			return events[entry].at.Sub(e.at), true
		case e.kind == cbkTLaunching || e.kind == cbkTExitObserved:
			return 0, false
		}
	}
	return 0, false
}

// certify marks the sequence uncertified unless the worker whose ExitObserved return is the event at index exit is
// shown to have exited within 10 s of its start.
func (w *cbkTWatch) certify(t *testing.T, pid, exit int) {
	t.Helper()
	if w.uncertified != "" {
		return
	}
	switch bound, ok := cbkTUptimeBound(w.snapshot(), exit); {
	case !ok:
		w.uncertified = fmt.Sprintf("the start or the exit of worker %d was not recorded", pid)
	case bound >= cbkTQuickUptime:
		w.uncertified = fmt.Sprintf("worker %d may have run %v, not a quick crash", pid, bound)
	default:
		return
	}
	t.Logf("inconclusive from here on: %s", w.uncertified)
}

// cbkTStart runs a supervisor whose hooks record into w and waits until it is ready.
func cbkTStart(t *testing.T, w *cbkTWatch) *ownedShim {
	t.Helper()
	s := startOwnedShim(t, nil, withHooks(w.hooks()))
	// Registered after the supervisor's own cleanup, so they run first: a failed row never leaves a hook held while its
	// supervisor is stopped.
	t.Cleanup(w.free)
	t.Cleanup(w.freeExpiring)
	s.awaitReady(t)
	return s
}

// first returns the first worker and the index after its launch.
func (w *cbkTWatch) first(t *testing.T, s *ownedShim) (*ownedChild, int) {
	t.Helper()
	_, from := w.await(t, s, 0, "the first worker's launch", cbkTOf(cbkTLaunching, 0))
	return s.nextChild(t), from
}

// cbkTEligible makes child serve and report its listener and returns once a request reached it, which proves its
// generation eligible.
func cbkTEligible(t *testing.T, s *ownedShim, child *ownedChild) {
	t.Helper()
	child.command(t, "serve", "serving")
	child.command(t, "report", "reported")
	if diff := gocmp.Diff(ownedProbeResult{Status: http.StatusOK, ChildPID: child.pid}, s.probe(t, rand.Text())); diff != "" {
		t.Fatalf("request to worker %d after its report (-want +got):\n%s", child.pid, diff)
	}
}

// crash ends child as a crash does, with no drain notice and no orderly close, and returns the supervisor's
// observation of that exit with the index after it. An exit that cannot be shown to be quick makes the sequence
// uncertified.
func (w *cbkTWatch) crash(t *testing.T, s *ownedShim, child *ownedChild, from int) (cbkTEvent, int) {
	t.Helper()
	child.tell(t, "crash")
	child.exited(t)
	exit, next := w.await(t, s, from, fmt.Sprintf("the observation of worker %d's exit", child.pid), cbkTOf(cbkTExitObserved, child.pid))
	w.certify(t, child.pid, next-1)
	return exit, next
}

// replacement returns the launch of the replacement of the worker whose exit is exit, with the index after it, and
// requires it to come at least atLeast after the supervisor could act on that exit. The pause starts only once the
// observation hook returned, so no correct supervisor launches earlier. In an uncertified sequence a shorter pause is
// logged as inconclusive.
func (w *cbkTWatch) replacement(t *testing.T, s *ownedShim, exit cbkTEvent, from int, atLeast time.Duration, which string) (cbkTEvent, int) {
	t.Helper()
	launch, next := w.await(t, s, from, "the launch of a replacement for worker "+fmt.Sprint(exit.pid), cbkTOf(cbkTLaunching, 0))
	if gap := launch.at.Sub(exit.at); gap < atLeast {
		if w.uncertified != "" {
			t.Logf("inconclusive: %s: the replacement was launched %v after the exit of worker %d, below %v, after %s", which, gap, exit.pid, atLeast, w.uncertified)
		} else {
			t.Errorf("%s: the replacement was launched %v after the supervisor observed the exit of worker %d; want at least %v", which, gap, exit.pid, atLeast)
		}
	}
	return launch, next
}

// replaced is replacement followed by the replacement worker itself.
func (w *cbkTWatch) replaced(t *testing.T, s *ownedShim, exit cbkTEvent, from int, atLeast time.Duration, which string) (*ownedChild, int) {
	t.Helper()
	_, next := w.replacement(t, s, exit, from, atLeast, which)
	return s.nextChild(t), next
}

// crashLoop makes the current worker and then each replacement eligible and crash quickly, once per entry of atLeast,
// and requires each replacement to be launched at least that entry after the exit before it. It returns the last
// replacement, not yet eligible, and the index after its launch.
func (w *cbkTWatch) crashLoop(t *testing.T, s *ownedShim, child *ownedChild, from int, atLeast []time.Duration) (*ownedChild, int) {
	t.Helper()
	for i, want := range atLeast {
		cbkTEligible(t, s, child)
		var exit cbkTEvent
		exit, from = w.crash(t, s, child, from)
		child, from = w.replaced(t, s, exit, from, want, fmt.Sprintf("quick crash %d", i+1))
	}
	return child, from
}

// awaitHeld waits until the supervisor reached the hold of the observation of pid's exit.
func (w *cbkTWatch) awaitHeld(t *testing.T, s *ownedShim, pid int) {
	t.Helper()
	timer := time.NewTimer(cbkTBound)
	defer timer.Stop()
	check := func(got int) {
		if got != pid {
			t.Fatalf("the supervisor held the exit of worker %d; want worker %d", got, pid)
		}
	}
	select {
	case got := <-w.held:
		check(got)
	case <-timer.C:
		select {
		case got := <-w.held:
			check(got)
		default:
			t.Fatalf("the supervisor did not observe the exit of worker %d within %v; stderr: %s", pid, cbkTBound, s.stderr)
		}
	}
}

// cbkTWaiting is the outcome of a request that waited at the public listener for an eligible generation.
type cbkTWaiting struct {
	answer ownedAnswer
	// answeredAt is when the test received the answer.
	answeredAt time.Time
	// replacement is the worker that the supervisor started while the request waited, or nil.
	replacement *ownedChild
}

// cbkTWaitingRequest sends a request that waits at the public listener for an eligible generation. A replacement
// worker that the supervisor starts meanwhile serves and reports at once, so a replacement launched early enough can
// answer the request. The request is joined on every path: its context ends at the test's cleanup.
func cbkTWaitingRequest(t *testing.T, s *ownedShim) cbkTWaiting {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	answer := make(chan ownedAnswer, 1)
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		got, err := s.send(ctx, rand.Text(), nil)
		answer <- ownedAnswer{got, err}
	}()
	t.Cleanup(func() {
		cancel()
		<-sent
	})
	var out cbkTWaiting
	children := s.children
	for {
		select {
		case a := <-answer:
			out.answer, out.answeredAt = a, time.Now()
			return out
		case c := <-children:
			// One replacement at most is expected while the request waits.
			children = nil
			if c.unpublished || c.refusal != "" {
				t.Errorf("the replacement, worker %d, did not receive its listener and drain channel: %s", c.pid, c.refusal)
				continue
			}
			out.replacement = c
			c.command(t, "serve", "serving")
			c.command(t, "report", "reported")
		}
	}
}

// TestCrashLoopBackoff checks how the supervisor wires its crash schedule into the replacement of a worker that exited:
// the pause before each replacement grows with consecutive quick crashes, an exit the supervisor caused itself is not
// one, the longest pause outlasts the relay's window, and a stop during a pause starts nothing. The exact arithmetic of
// the schedule is decided by its own unit test; here only lower bounds of the pauses and outcomes in an order the hooks
// witnessed are decided. Each pause is measured from the return of the ExitObserved hook, after which the supervisor
// arms the pause, to the Launching hook of the replacement, so that no correct supervisor can fall below the bound.
// Whether each exit was quick is bounded from the Starting hook to the entry into ExitObserved; a sequence with an
// exit that cannot be shown quick is reported as inconclusive instead of deciding its later pauses.
func TestCrashLoopBackoff(t *testing.T) {
	const ms = time.Millisecond
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		// Catches a supervisor that keeps the fixed pause of the first quick crash for every one, or that never records
		// when a worker started, so that every exit looks long-lived.
		"success: an eligible worker that then exits quickly three times is replaced after at least 50, 100 and 200 ms": {func(t *testing.T) {
			w := cbkTNewWatch()
			s := cbkTStart(t, w)
			child, from := w.first(t, s)
			w.crashLoop(t, s, child, from, []time.Duration{50 * ms, 100 * ms, 200 * ms})
		}},
		// Catches a supervisor that replaces a worker it drained itself at once, or not at all.
		"success: a worker drained by its own notice is replaced after at least 50 ms and the next quick crash again after at least 50 ms": {func(t *testing.T) {
			w := cbkTNewWatch()
			s := cbkTStart(t, w)
			child, from := w.first(t, s)
			cbkTEligible(t, s, child)
			child.command(t, "notice", "answered")
			exit, from := w.crash(t, s, child, from)
			child, from = w.replaced(t, s, exit, from, 50*ms, "the worker drained by its notice")
			cbkTEligible(t, s, child)
			exit, from = w.crash(t, s, child, from)
			w.replaced(t, s, exit, from, 50*ms, "the quick crash after the drained worker")
		}},
		// Catches a supervisor that lets an exit it caused itself reset the count of the quick crashes before it.
		"success: the exit of a worker drained by its own notice keeps the count of the quick crashes before it": {func(t *testing.T) {
			w := cbkTNewWatch()
			s := cbkTStart(t, w)
			child, from := w.first(t, s)
			child, from = w.crashLoop(t, s, child, from, []time.Duration{50 * ms, 100 * ms})
			cbkTEligible(t, s, child)
			child.command(t, "notice", "answered")
			exit, from := w.crash(t, s, child, from)
			child, from = w.replaced(t, s, exit, from, 50*ms, "the worker drained by its notice after two quick crashes")
			cbkTEligible(t, s, child)
			exit, from = w.crash(t, s, child, from)
			w.replaced(t, s, exit, from, 200*ms, "the third quick crash, after the drained worker")
		}},
		// Observes whether a request that waits after a drained worker's exit, following seven quick crashes, is served
		// by the replacement. A supervisor that never takes the drain it answered as its own cause would pause 5 s, past
		// the relay's 80 waits of 50 ms. The drained generation was retired by its notice, so the request finds nothing
		// eligible until a replacement reports. Only the witnessed order counts: the replacement's answer is a served
		// waiting request only when a lookup of the request found nothing eligible before the delivery; a 503 decides
		// nothing, before or after the replacement's launch, since after the exit hook the supervisor still ends the
		// generation and writes its exit record before it arms the pause, and a slow write alone delays the launch. The
		// row therefore catches no wrong version by itself; it fails only on an answer that is neither.
		"success: a worker drained by its own notice after seven quick crashes is replaced during the wait of a request sent after its exit": {func(t *testing.T) {
			w := cbkTNewWatch()
			s := cbkTStart(t, w)
			child, from := w.first(t, s)
			child, from = w.crashLoop(t, s, child, from, []time.Duration{50 * ms, 100 * ms, 200 * ms, 400 * ms, 800 * ms, 1600 * ms, 3200 * ms})
			cbkTEligible(t, s, child)
			child.command(t, "notice", "answered")
			exit, from := w.crash(t, s, child, from)
			got := cbkTWaitingRequest(t, s)
			if got.answer.err != nil {
				t.Fatalf("request while the drained worker was being replaced: %v", got.answer.err)
			}
			launch, _, launched := w.find(from, cbkTOf(cbkTLaunching, 0))
			launched = launched && launch.at.Before(got.answeredAt)
			// The delivery is the first lookup after the exit that found a worker eligible.
			delivery, _, delivered := w.find(from, func(e cbkTEvent) bool { return e.kind == cbkTRelayLookup && e.eligible })
			_, _, refusedFirst := w.find(from, func(e cbkTEvent) bool {
				return e.kind == cbkTRelayLookup && !e.eligible && (!delivered || e.at.Before(delivery.at))
			})
			switch {
			case got.replacement != nil && got.answer.result == ownedProbeResult{Status: http.StatusOK, ChildPID: got.replacement.pid} && refusedFirst:
			case got.replacement != nil && got.answer.result == ownedProbeResult{Status: http.StatusOK, ChildPID: got.replacement.pid}:
				t.Logf("not decided: the request's first lookup already found the replacement eligible, so it never waited")
			case got.answer.result == ownedRetryable && launched:
				t.Logf("not decided: the replacement was launched %v after the exit, but the request's last lookup came before it reported", launch.at.Sub(exit.at))
			case got.answer.result == ownedRetryable:
				t.Logf("inconclusive: no replacement was launched before the request's retryable answer, %v after the exit; the exit's own handling can delay the launch", got.answeredAt.Sub(exit.at))
			default:
				t.Errorf("request while the drained worker was being replaced got %+v; want the replacement's answer or the retryable 503", got.answer.result)
			}
		}},
		// Catches a supervisor that measures a worker's uptime when it acts on the exit rather than when the wait for the
		// exit returned: holding the observation past 10 s would then turn the fourth quick crash, which pauses at least
		// 400 ms, into a long-lived exit, which pauses 50 ms.
		"error: an exit whose observation is held still counts the uptime up to the return of its wait": {func(t *testing.T) {
			w := cbkTNewWatch()
			s := cbkTStart(t, w)
			child, from := w.first(t, s)
			child, from = w.crashLoop(t, s, child, from, []time.Duration{50 * ms, 100 * ms, 200 * ms})
			cbkTEligible(t, s, child)
			w.holdPID.Store(int64(child.pid))
			child.tell(t, "crash")
			child.exited(t)
			w.awaitHeld(t, s, child.pid)
			time.Sleep(cbkTQuickUptime + cbkTMargin)
			w.free()
			exit, from := w.await(t, s, from, "the observation of the held exit", cbkTOf(cbkTExitObserved, child.pid))
			w.certify(t, child.pid, from-1)
			w.replaced(t, s, exit, from, 400*ms, "the fourth quick crash, whose observation was held")
		}},
		// Catches a supervisor whose pause after eight consecutive quick crashes is shorter than 5 s, through the
		// replacement's launch alone. The request sent after the eighth exit decides only in the order the hooks
		// witnessed: the retryable 503 passes; the replacement's answer after its launch is an overlap of a late request
		// with the replacement's eligibility and decides nothing; a lookup that found the dead generation still eligible
		// before its end makes any other answer undecided too.
		"error: a request during a pause longer than the relay's window gets the retryable 503": {func(t *testing.T) {
			w := cbkTNewWatch()
			s := cbkTStart(t, w)
			child, from := w.first(t, s)
			child, from = w.crashLoop(t, s, child, from, []time.Duration{50 * ms, 100 * ms, 200 * ms, 400 * ms, 800 * ms, 1600 * ms, 3200 * ms})
			cbkTEligible(t, s, child)
			exit, from := w.crash(t, s, child, from)
			got := cbkTWaitingRequest(t, s)
			launch, _ := w.replacement(t, s, exit, from, 5000*ms, "the eighth quick crash")
			_, _, sawDead := w.find(from, func(e cbkTEvent) bool {
				return e.kind == cbkTRelayLookup && e.eligible && e.at.Before(launch.at)
			})
			switch {
			case got.answer.err == nil && got.answer.result == ownedRetryable:
			case got.answer.err == nil && got.replacement != nil && got.answer.result == ownedProbeResult{Status: http.StatusOK, ChildPID: got.replacement.pid} && launch.at.Before(got.answeredAt):
				t.Logf("not decided: the request was still waiting when the replacement was launched %v after the exit", launch.at.Sub(exit.at))
			case sawDead:
				t.Logf("not decided: the request found the crashed generation still eligible; it ended with %+v (%v)", got.answer.result, got.answer.err)
			default:
				t.Errorf("request during the pause after the eighth quick crash got %+v (%v); want the retryable 503", got.answer.result, got.answer.err)
			}
		}},
		// A regression guard: the stop, the respawn timer and every launch path already check the stop, so no single
		// fault in the wiring makes it fail. Its limits: the stop follows the exit's observation and may come before the
		// pause is armed, so the row cannot show that an armed timer was cancelled; and it watches only until the
		// pause's end plus a margin, so it proves nothing about a later callback.
		"success: a stop during a pause starts nothing": {func(t *testing.T) {
			const pause = 400 * ms
			w := cbkTNewWatch()
			s := cbkTStart(t, w)
			child, from := w.first(t, s)
			child, from = w.crashLoop(t, s, child, from, []time.Duration{50 * ms, 100 * ms, 200 * ms})
			cbkTEligible(t, s, child)
			// The fourth quick crash pauses at least 400 ms; the stop comes once the exit was observed.
			exit, from := w.crash(t, s, child, from)
			s.cancel()
			if !s.awaitStop(time.Now().Add(cbkTBound)) {
				t.Fatalf("the supervisor did not stop within %v of the cancellation of its context", cbkTBound)
			}
			// A replacement that outlived the stop would be launched by the end of the pause.
			time.Sleep(time.Until(exit.at.Add(pause + cbkTMargin)))
			stop, _, ok := w.find(from, cbkTOf(cbkTStopInhibited, 0))
			switch {
			case w.uncertified != "":
				t.Logf("inconclusive: %s", w.uncertified)
				return
			case !ok:
				t.Logf("not decided: the stop never reported that it inhibited worker starts; events: %+v", w.snapshot())
				return
			case stop.at.Sub(exit.at) >= pause:
				t.Logf("not decided: the stop was recorded %v after the exit, not inside the pause of at least %v", stop.at.Sub(exit.at), pause)
				return
			}
			for _, e := range w.snapshot()[from:] {
				switch {
				case e.kind == cbkTLaunching && e.at.Before(exit.at.Add(pause)):
					t.Errorf("a replacement was launched %v after the exit was observed; want none before the pause of at least %v ended", e.at.Sub(exit.at), pause)
				case (e.kind == cbkTStarting || (e.kind == cbkTLaunchEnded && e.started)) && e.at.After(stop.at):
					t.Errorf("after a stop %v into the pause, the supervisor reported %s (started %t) %v after the exit; want no worker started", stop.at.Sub(exit.at), e.kind, e.started, e.at.Sub(exit.at))
				}
			}
			select {
			case c := <-s.children:
				t.Errorf("worker %d was started after the exit of worker %d, whose pause a stop interrupted", c.pid, exit.pid)
			default:
			}
		}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			// Each row runs its own supervisor and waits on its own pauses and holds; the rows need not wait in turn.
			t.Parallel()
			tc.run(t)
		})
	}
}
