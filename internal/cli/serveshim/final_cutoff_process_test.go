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

package serveshim

import (
	"errors"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// TestFinalWaitDeadline decides the one absolute deadline of a stop: the stop's target is the worker it ends, a kill
// of which is attempted once at an instant the supervisor stores, and from that instant plus the exit wait on the
// write gate admits no new write of the supervisor's tasks, timers and watchers, whether or not the worker's exit was
// observed by then, whether or not its cleanup finished, and whether or not any timer callback ran. A write already
// admitted before the deadline may finish; Run's own records, such as its supervisor-exit record, are not admissions
// of the gate. Run returns once its bounded joins ended, and the late watcher still reaps and writes nothing. Every
// row stops Run by ending its context, which writes no stop records.
func TestFinalWaitDeadline(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"error: a worker killed after ignoring SIGTERM, its exit seen before the deadline and its cleanup held, loses its writes and Run returns at the deadline": {fcTKilledCleanupHeld},
		"error: a worker whose exit is first observed after the deadline finds the write gate closed while Run is still stopping":                                 {fcTObservedAfterDeadline},
		"error: a launch that succeeds after a stop claimed with no current worker is the stop's target and its late watcher writes nothing":                      {fcTLateLaunch},
		"error: an admission at the deadline is refused while the deadline's own callback cannot run":                                                             {fcTClockCutoff},
	}
	for name, tc := range tests {
		t.Run(name, tc.run)
	}
}

// TestFinalWaitRestartKill decides the deadline of a worker a restart killed: without a stop it bounds only the waits
// for that worker's exit, the gate stays open, the late cleanup writes and the replacement serves, and a later stop
// targets the replacement and does not wait for the old watcher; a stop claimed while the restart's kill of the current
// worker is under way takes that worker as its target and that kill's deadline as its own.
func TestFinalWaitRestartKill(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: a restart's kill with no stop leaves the gate open, the late cleanup writes and a later stop does not wait for the old watcher": {fcTRestartKillNoStop},
		"error: a stop claimed while a restart's kill of the current worker is under way takes that kill's deadline":                              {fcTStopDuringRestartKill},
	}
	for name, tc := range tests {
		t.Run(name, tc.run)
	}
}

// TestFinalWaitObservationFallback decides the reap that waits for a worker's exit only after the action that owns the
// worker's end finished it, because the exit could not be observed: the failure is reported before that wait, the
// wait begins only after the stop's termination settled at the deadline, and by then the write gate admits nothing by
// its own clock, so the fallback's cleanup writes nothing. The reap of a child proven not to be this supervisor's makes
// no wait at all; TestReapOwnershipAndWaitFailure and TestAwaitExitOwnershipLoss decide that path on an inert handle.
func TestFinalWaitObservationFallback(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"error: a reap that waits only after the stop's termination finds the write gate closed at the deadline": {fcTFallbackAtDeadline},
	}
	for name, tc := range tests {
		t.Run(name, tc.run)
	}
}

// fcTKilledCleanupHeld catches a supervisor that joins a watcher whose exit it observed after the kill through that
// watcher's whole cleanup: Run would return only once the row releases the held cleanup, long after the deadline. It
// also catches a supervisor that returns before the deadline, or whose late cleanup still journals the worker's exit,
// removes its pid record or its mirror, or retires its birth record after Run returned. The worker stays after a
// handled SIGTERM; the row holds a duplicate of its liveness write end until it read the worker's acknowledgement of
// the stop's SIGTERM, so that the end of its liveness does not end it first, and the stop kills it. The cleanup is held
// in the ExitObserved hook after the exit was published. The kill instant lies after the second Escalating call, so
// that call plus the exit wait is a lower bound of the deadline and Run may not return before it; the row's ceiling is
// the same instant plus the slack.
func fcTKilledCleanupHeld(t *testing.T) {
	r := fcTStart(t, fcTOptions{modes: []gatewaytest.NativeWorkerMode{gatewaytest.NativeStayAfterTERM}, tickets: 1, holdExitObserved: true})
	wk := r.worker(1)
	r.awaitPublished(wk)
	r.awaitEligible(wk)
	id := r.identity(wk)
	release := r.holdLiveness(wk)
	r.cancel()
	r.endLivenessOnTERM(wk, release, fcTWait)
	_, killHook := r.killOrigin(wk.id.PID, 2*fcTExitWait+fcTWait)
	pid, observedAt := r.awaitHold(r.exitObserved, fcTExitWait+fcTWait, "the worker's exit observed after its kill")
	if pid != wk.id.PID {
		t.Fatalf("inconclusive: the held exit observation is of pid %d, not of the worker %d", pid, wk.id.PID)
	}
	earliest := killHook.Add(fcTExitWait)
	if !observedAt.Before(earliest) {
		t.Fatalf("inconclusive: the worker's exit observed before the deadline's earliest instant was not established (observed %v after it)", observedAt.Sub(earliest))
	}
	upper := earliest.Add(fcTSlack)
	if !fcTAwaitClosed(r.done, time.Until(upper)) {
		t.Fatalf("observed: Run did not return within %v of the kill's Escalating call while the observed worker's cleanup was held; want by the deadline plus %v", fcTExitWait+fcTSlack, fcTSlack)
	}
	switch {
	case r.doneAt.Before(earliest):
		t.Errorf("observed: Run returned %v before the deadline's earliest instant, the kill's Escalating call plus the exit wait", earliest.Sub(r.doneAt))
	case r.doneAt.After(upper):
		t.Errorf("observed: Run returned %v after the kill's Escalating call; want at most %v", r.doneAt.Sub(killHook), fcTExitWait+fcTSlack)
	}
	if d := r.deadlineOf(wk.w); d.IsZero() {
		t.Error("observed: no deadline was stored for the killed worker")
	} else if d.Before(earliest) || r.doneAt.Before(d) || r.doneAt.After(d.Add(fcTSlack)) {
		t.Errorf("observed: the stored deadline lies %v after the kill's Escalating call and Run returned %v after it; want a deadline no earlier than that call plus the exit wait, and Run's return within %v after it", d.Sub(killHook), r.doneAt.Sub(d), fcTSlack)
	}
	if _, handled := r.handledOf(wk.id.PID); handled {
		t.Fatal("inconclusive: the worker's exit watcher returned before Run although its cleanup was held")
	}
	r.checkIdentity(id, "at Run's return")
	atReturn := r.snapshot()
	r.exitObserved.release()
	r.awaitHandled(wk.id.PID, "the late watcher's return after its cleanup was released")
	if !fcTKilled(wk.w) {
		code, sig := restartDrainTStatus(wk.w)
		t.Errorf("observed: the worker ended with status %d, signal %v; want SIGKILL", code, sig)
	}
	r.checkIdentity(id, "after the late watcher's return")
	after := r.snapshot()
	if diff := gocmp.Diff(atReturn, after); diff != "" {
		t.Errorf("observed: the late watcher changed the supervisor's files after Run returned (-at Run's return +after the watcher's return):\n%s", diff)
	}
	want := []string{"worker-started " + strconv.Itoa(wk.id.PID), "supervisor-exit"}
	if diff := gocmp.Diff(want, fcTEvents(r.records(after))); diff != "" {
		t.Errorf("observed: the journal's worker and supervisor events (-want +got):\n%s", diff)
	}
}

// fcTObservedAfterDeadline catches a supervisor whose write gate closes only when Run returns, or only once a timer's
// callback ran, rather than at the deadline: while Run is parked in the ServeEnded hook, after the stop's final wait
// and before Run joins anything, a probe of the gate must be refused. It also catches a supervisor that joins the
// watcher of an exit first observed after the deadline through that watcher's cleanup, or whose late cleanup writes.
// The worker stays after a handled SIGTERM and the row holds a duplicate of its liveness write end until it read the
// worker's acknowledgement of the stop's SIGTERM, so the stop kills it; its exit watcher is held before its observation
// from the launch on, so its exit is first observed only once the row releases it, after the deadline was shown due.
func fcTObservedAfterDeadline(t *testing.T) {
	r := fcTStart(t, fcTOptions{modes: []gatewaytest.NativeWorkerMode{gatewaytest.NativeStayAfterTERM}, tickets: 1, holdExitAwaiting: true, holdServeEnded: true, holdExitObserved: true})
	wk := r.worker(1)
	r.awaitPublished(wk)
	r.awaitEligible(wk)
	if pid, _ := r.awaitHold(r.exitAwaiting, fcTWait, "the worker's exit watcher held before its observation"); pid != wk.id.PID {
		t.Fatalf("inconclusive: the held exit watcher is of pid %d, not of the worker %d", pid, wk.id.PID)
	}
	id := r.identity(wk)
	release := r.holdLiveness(wk)
	r.cancel()
	r.endLivenessOnTERM(wk, release, fcTWait)
	_, killHook := r.killOrigin(wk.id.PID, 2*fcTExitWait+fcTWait)
	_, parkedAt := r.awaitHold(r.serveEnded, fcTExitWait+fcTWait, "Run parked in ServeEnded after the stop's final wait")
	due := killHook.Add(fcTExitWait)
	if d := r.deadlineOf(wk.w); d.IsZero() {
		t.Error("observed: no deadline was stored for the stop's target after its kill")
	} else {
		due = d
	}
	if parkedAt.Before(due) {
		t.Fatalf("inconclusive: Run was parked %v before the deadline; the deadline due before the probe was not established", due.Sub(parkedAt))
	}
	if r.probe("while Run is parked after the stop's final wait") {
		t.Error("observed: the write gate admitted a write after the deadline while Run was still stopping; want it refused from the deadline")
	}
	select {
	case <-wk.w.waited:
		t.Fatal("inconclusive: the worker's exit was observed before the row released its watcher")
	default:
	}
	r.exitAwaiting.release()
	if pid, _ := r.awaitHold(r.exitObserved, fcTWait, "the late observation of the worker's exit"); pid != wk.id.PID {
		t.Fatalf("inconclusive: the held exit observation is of pid %d, not of the worker %d", pid, wk.id.PID)
	}
	releasedAt := time.Now()
	r.serveEnded.release()
	if !fcTAwaitClosed(r.done, fcTSlack) || r.doneAt.After(releasedAt.Add(fcTSlack)) {
		t.Fatalf("observed: Run did not return within %v of its release while the late watcher's cleanup was held; want no join of a watcher past the deadline", fcTSlack)
	}
	if _, handled := r.handledOf(wk.id.PID); handled {
		t.Fatal("inconclusive: the late watcher returned before Run although its cleanup was held")
	}
	r.checkIdentity(id, "at Run's return")
	atReturn := r.snapshot()
	r.exitObserved.release()
	r.awaitHandled(wk.id.PID, "the late watcher's return after its cleanup was released")
	if !fcTKilled(wk.w) {
		code, sig := restartDrainTStatus(wk.w)
		t.Errorf("observed: the worker ended with status %d, signal %v; want SIGKILL", code, sig)
	}
	r.checkIdentity(id, "after the late watcher's return")
	after := r.snapshot()
	if diff := gocmp.Diff(atReturn, after); diff != "" {
		t.Errorf("observed: the late watcher changed the supervisor's files after Run returned (-at Run's return +after the watcher's return):\n%s", diff)
	}
	want := []string{"worker-started " + strconv.Itoa(wk.id.PID), "supervisor-exit"}
	if diff := gocmp.Diff(want, fcTEvents(r.records(after))); diff != "" {
		t.Errorf("observed: the journal's worker and supervisor events (-want +got):\n%s", diff)
	}
}

// fcTLateLaunch catches a supervisor whose stop, claimed while the first launch was admitted and held before its
// process started, has no deadline target once that launch succeeds: the gate would stay open until Run's normal end
// and Run would join the late watcher. It also catches a gate that refuses before that kill's deadline could have
// passed. The late worker is never current and is not admitted by the row; it exits at the end of its liveness or of
// its handshake budget, and its exit watcher is held before its observation, so the stop's SIGTERM and SIGKILL attempts
// both find it unobserved. Its deadline field is not reachable from the row, so the refusal is bounded from the kill's
// Escalating call: an admission answered before that call plus the exit wait must be witnessed, no refusal may be
// answered before it, and a refusal begun after it must be answered by it plus the slack, while Run is parked in
// ServeEnded.
func fcTLateLaunch(t *testing.T) {
	r := fcTStart(t, fcTOptions{tickets: 1, holdStarting: true, holdExitAwaiting: true, holdServeEnded: true})
	r.awaitHold(r.starting, fcTWait, "the first launch held immediately before its process start")
	r.s.mu.Lock()
	current, launching := r.s.current, r.s.launching
	r.s.mu.Unlock()
	if current != nil || !launching {
		t.Fatalf("inconclusive: a launch in progress with no current worker was not established (current %v, launching %v)", current != nil, launching)
	}
	r.cancel()
	if !fcTAwaitClosed(r.stopClaimed, fcTWait) {
		t.Fatalf("inconclusive: the stop's claim within %v was not established", fcTWait)
	}
	r.s.mu.Lock()
	captured := r.s.shutdown != nil && r.s.shutdown.worker != nil
	r.s.mu.Unlock()
	if captured {
		t.Fatal("inconclusive: the stop captured a current worker; a claim with none was not established")
	}
	r.starting.release()
	late, _ := r.awaitHold(r.exitAwaiting, fcTWait, "the late worker's exit watcher held before its observation")
	_, killHook := r.killOrigin(late, 2*fcTExitWait+fcTWait)
	// Each probe's decision lies between its start and the instant the gate's entry returned it. A probe whose two
	// instants lie on different sides of a bound proves nothing about that bound.
	lower := killHook.Add(fcTExitWait)
	ceiling := lower.Add(fcTSlack)
	var accepted, refused, tooEarly, tooLate bool
	var refusedAt, lateBegan time.Time
	for {
		admitted, returned, began, answered := fcTTimedProbe(r.s)
		if !returned {
			t.Fatalf("observed: the write gate's entry did not return within %v; it waits for something other than the gate's own lock", fcTProbeBound)
		}
		switch {
		case admitted && answered.Before(lower):
			accepted = true
		case admitted && !began.Before(ceiling):
			tooLate, lateBegan = true, began
		case !admitted && answered.Before(lower):
			tooEarly, refusedAt = true, answered
		case !admitted && !began.Before(lower) && !answered.After(ceiling):
			refused, refusedAt = true, answered
		}
		if refused || tooEarly || tooLate || began.After(ceiling) {
			break
		}
		time.Sleep(fcTPoll)
	}
	switch {
	case tooEarly:
		t.Errorf("observed: the write gate refused a write %v before the late worker's deadline could have passed", lower.Sub(refusedAt))
	case tooLate:
		t.Errorf("observed: the write gate still admitted a write that began %v after the late worker's kill; want it refused by %v", lateBegan.Sub(killHook), fcTExitWait+fcTSlack)
	case !accepted:
		t.Fatal("inconclusive: an admitted probe answered before the late worker's deadline could have passed was not witnessed")
	case !refused:
		t.Fatalf("inconclusive: a refused probe begun after the late worker's earliest deadline and answered by %v after its kill was not witnessed", fcTExitWait+fcTSlack)
	}
	r.awaitHold(r.serveEnded, fcTWait, "Run parked in ServeEnded after the stop")
	select {
	case <-r.done:
		t.Fatal("inconclusive: Run returned while it was held in ServeEnded")
	default:
	}
	releasedAt := time.Now()
	r.serveEnded.release()
	if !fcTAwaitClosed(r.done, fcTSlack) || r.doneAt.After(releasedAt.Add(fcTSlack)) {
		t.Fatalf("observed: Run did not return within %v of its release while the late watcher was held before its observation; want no join of a watcher past the deadline", fcTSlack)
	}
	atReturn := r.snapshot()
	r.exitAwaiting.release()
	r.awaitHandled(late, "the late watcher's return after its observation was released")
	after := r.snapshot()
	if diff := gocmp.Diff(atReturn, after); diff != "" {
		t.Errorf("observed: the late watcher changed the supervisor's files after Run returned (-at Run's return +after the watcher's return):\n%s", diff)
	}
	if slices.Contains(fcTEvents(r.records(after)), "worker-exit "+strconv.Itoa(late)) {
		t.Error("observed: the late worker's exit was journaled; want no write after the deadline")
	}
}

// fcTClockCutoff catches a write gate that closes only when the deadline's timer callback runs, and one that closes
// before the deadline: the row takes the supervisor's mutex before the deadline by bounded non-blocking attempts, which
// every closing transition takes before the gate's own, requires a probe from another goroutine to be admitted before
// the deadline, keeps the mutex across the deadline and requires a probe at or after it to be refused. The entry must
// decide by its own clock and must not wait for the supervisor's mutex. The worker exits at the end of its liveness and
// its exit watcher is held before its observation, so the stop's kill attempts find it unobserved; Run, held in
// ServeEnded once the stop's final wait ends, has not concluded, so no normal end can have closed the gate. The row
// withholds only a callback that takes the supervisor's mutex before it acts.
func fcTClockCutoff(t *testing.T) {
	r := fcTStart(t, fcTOptions{modes: []gatewaytest.NativeWorkerMode{gatewaytest.NativeStayAfterTERM}, tickets: 1, holdExitAwaiting: true, holdServeEnded: true})
	wk := r.worker(1)
	r.awaitPublished(wk)
	r.awaitEligible(wk)
	r.cancel()
	_, killHook := r.killOrigin(wk.id.PID, 2*fcTExitWait+fcTWait)
	d, stored := r.awaitDeadline(wk.w, fcTWait)
	if !stored {
		t.Fatalf("observed: no deadline was stored for the stop's target within %v of its kill", fcTWait)
	}
	// The kill instant lies after the kill's Escalating call; a deadline outside this window is not the kill instant
	// plus the exit wait, and the row does not wait for it.
	if earliest := killHook.Add(fcTExitWait); d.Before(earliest) || d.After(earliest.Add(fcTSlack)) {
		t.Fatalf("observed: the stored deadline lies %v after the kill's Escalating call; want the exit wait plus at most %v", d.Sub(killHook), fcTSlack)
	}
	lead := time.NewTimer(time.Until(d.Add(-fcTLead)))
	<-lead.C
	type probeResult struct {
		admitted, returned bool
		began, ended       time.Time
	}
	var before, at probeResult
	func() {
		lockedAt, locked := fcTTryLock(&r.s.mu, d.Add(-fcTLead/2))
		if !locked {
			t.Fatalf("inconclusive: the supervisor's mutex taken by %v before the deadline was not established", fcTLead/2)
		}
		defer r.s.mu.Unlock()
		if !lockedAt.Before(d) {
			t.Fatal("inconclusive: the supervisor's mutex taken before the deadline was not established")
		}
		before.admitted, before.returned, before.began, before.ended = fcTTimedProbe(r.s)
		cutoff := time.NewTimer(time.Until(d))
		<-cutoff.C
		at.admitted, at.returned, at.began, at.ended = fcTTimedProbe(r.s)
	}()
	switch {
	case !before.returned || !at.returned:
		t.Fatalf("observed: the write gate's entry did not return within %v while the supervisor's mutex was held; it must take no lock but its own", fcTProbeBound)
	case !before.ended.Before(d):
		t.Fatal("inconclusive: a probe that ended before the deadline was not established")
	case at.began.Before(d):
		t.Fatal("inconclusive: a probe that began at or after the deadline was not established")
	}
	if !before.admitted {
		t.Errorf("observed: the write gate refused a write %v before the deadline; want it admitting until the deadline", d.Sub(before.ended))
	}
	if at.admitted {
		t.Error("observed: the write gate admitted a write at the deadline while the deadline's callback could not run; want it refused by the clock")
	}
}

// fcTRestartKillNoStop catches a supervisor that treats a restart's kill as a stop: it closes the gate at that worker's
// deadline, or keeps no deadline for it so that a later stop waits for its watcher. The old worker stays after the
// restart's SIGTERM, which comes without the end of its liveness, so the restart kills it; its observation is held from
// the launch on past its deadline, and meanwhile the gate must admit and no replacement may start. Once released, its
// cleanup retires its birth record and journals its exit, and its replacement serves; its watcher's return is then
// held, and a stop must still return and journal the replacement's exit before the supervisor's.
func fcTRestartKillNoStop(t *testing.T) {
	r := fcTStart(t, fcTOptions{
		modes: []gatewaytest.NativeWorkerMode{gatewaytest.NativeStayAfterTERM, gatewaytest.NativeExitAfterTERM}, tickets: 2, drain: "1500",
		holdExitAwaiting: true, holdExitHandled: true,
	})
	old := r.worker(1)
	r.awaitPublished(old)
	r.awaitEligible(old)
	if pid, _ := r.awaitHold(r.exitAwaiting, fcTWait, "the old worker's exit watcher held before its observation"); pid != old.id.PID {
		t.Fatalf("inconclusive: the held exit watcher is of pid %d, not of the old worker %d", pid, old.id.PID)
	}
	oldID := r.identity(old)
	fcTRestart(t, r)
	termAt := r.awaitEvent(old, gatewaytest.NativeWorkerTERM, fcTWait+fcTWait, "the old worker's SIGTERM at the restart's drain deadline")
	d, stored := r.awaitDeadline(old.w, fcTRestartKill+fcTWait)
	if !stored {
		t.Fatalf("observed: no deadline was stored for the old worker within %v of its SIGTERM; want one at the restart's kill", fcTRestartKill+fcTWait)
	}
	// The SIGTERM was sent before the row read it, and the kill follows it by the restart's kill delay; a deadline
	// beyond this ceiling is not that kill instant plus the exit wait, and the row does not wait for it.
	if ceiling := termAt.Add(fcTRestartKill + fcTExitWait + fcTSlack); d.After(ceiling) {
		t.Fatalf("observed: the stored deadline lies %v after the old worker's SIGTERM was read; want at most %v", d.Sub(termAt), fcTRestartKill+fcTExitWait+fcTSlack)
	}
	past := time.NewTimer(time.Until(d.Add(fcTPoll)))
	<-past.C
	r.s.mu.Lock()
	current, stopped := r.s.current, r.s.stopped
	r.s.mu.Unlock()
	switch {
	case stopped:
		t.Fatal("inconclusive: a stop was claimed before the old worker's deadline passed")
	case current != old.w:
		t.Fatal("observed: the old worker is no longer current while its exit is unobserved past its deadline; want no replacement yet")
	}
	r.mu.Lock()
	launched := len(r.launched)
	r.mu.Unlock()
	if launched != 1 {
		t.Errorf("observed: %d worker launches before the old worker's exit was observed; want 1", launched)
	}
	if !r.probe("past the old worker's deadline with no stop") {
		t.Error("observed: the write gate refused a write past a restart-killed worker's deadline with no stop claimed; want it open")
	}
	r.exitAwaiting.release()
	if pid, _ := r.awaitHold(r.exitHandled, fcTWait, "the old watcher's return held after its cleanup"); pid != old.id.PID {
		t.Fatalf("inconclusive: the held watcher return is of pid %d, not of the old worker %d", pid, old.id.PID)
	}
	if !fcTKilled(old.w) {
		code, sig := restartDrainTStatus(old.w)
		t.Errorf("observed: the old worker ended with status %d, signal %v; want SIGKILL", code, sig)
	}
	// The replacement's own records are written once it is eligible; only then is anything of the state root read
	// beyond the old worker's own birth record.
	repl := r.worker(2)
	r.awaitPublished(repl)
	r.awaitEligible(repl)
	if data, kept := r.reader.read(oldID.birthName); kept {
		t.Errorf("observed: the old worker's birth record %s is still present after its cleanup (%q); want it retired with the gate open", oldID.birthName, data)
	}
	r.identity(repl)
	stopAt := time.Now()
	r.cancel()
	if !fcTAwaitClosed(r.done, fcTWait) || r.doneAt.After(stopAt.Add(fcTWait)) {
		t.Fatalf("observed: Run did not return within %v of the stop while the old watcher's return was held; want no join of the old watcher", fcTWait)
	}
	want := []string{
		"worker-started " + strconv.Itoa(old.id.PID), "worker-exit " + strconv.Itoa(old.id.PID),
		"worker-started " + strconv.Itoa(repl.id.PID), "worker-exit " + strconv.Itoa(repl.id.PID), "supervisor-exit",
	}
	if diff := gocmp.Diff(want, fcTEvents(r.records(r.snapshot()))); diff != "" {
		t.Errorf("observed: the journal's worker and supervisor events at Run's return (-want +got):\n%s", diff)
	}
}

// fcTStopDuringRestartKill catches a stop that ignores a kill a restart already attempted on the current worker: with
// no deadline of its own it leaves the gate open after the restart's deadline and joins the worker's watcher, and with
// a fresh exit budget of its own it ends its wait, and so parks Run, later than that deadline plus the slack. The
// worker stays after the restart's SIGTERM, which comes without the end of its liveness, so the restart kills it; its
// observation is held from the launch on. The row aims its cancellation at one second before the restart's deadline,
// later than the kill instant plus the slack, and Run is parked in ServeEnded once the stop's wait for the restart's
// end returned.
func fcTStopDuringRestartKill(t *testing.T) {
	r := fcTStart(t, fcTOptions{modes: []gatewaytest.NativeWorkerMode{gatewaytest.NativeStayAfterTERM}, tickets: 1, drain: "1500", holdExitAwaiting: true, holdServeEnded: true})
	wk := r.worker(1)
	r.awaitPublished(wk)
	r.awaitEligible(wk)
	if pid, _ := r.awaitHold(r.exitAwaiting, fcTWait, "the worker's exit watcher held before its observation"); pid != wk.id.PID {
		t.Fatalf("inconclusive: the held exit watcher is of pid %d, not of the worker %d", pid, wk.id.PID)
	}
	id := r.identity(wk)
	fcTRestart(t, r)
	termAt := r.awaitEvent(wk, gatewaytest.NativeWorkerTERM, fcTWait+fcTWait, "the worker's SIGTERM at the restart's drain deadline")
	d, stored := r.awaitDeadline(wk.w, fcTRestartKill+fcTWait)
	if !stored {
		t.Fatalf("observed: no deadline was stored for the worker within %v of the restart's SIGTERM; want one at the restart's kill", fcTRestartKill+fcTWait)
	}
	if ceiling := termAt.Add(fcTRestartKill + fcTExitWait + fcTSlack); d.After(ceiling) {
		t.Fatalf("observed: the stored deadline lies %v after the worker's SIGTERM was read; want at most %v", d.Sub(termAt), fcTRestartKill+fcTExitWait+fcTSlack)
	}
	// The stop is claimed inside (kill instant + slack, deadline): a stop that began a full exit wait of its own at its
	// claim would then end it later than the deadline plus the slack. The timer's aim bounds the claim from below: it
	// cannot fire before the deadline less one second, and the cancellation is invoked only after it fired. The
	// StopInhibited hook's entry, which follows the cancellation's claim, bounds it from above. The instant read after
	// the cancelling call returned is no bound on the claim, which can come before that return; it and the hook's entry
	// must both lie inside the window.
	windowStart := d.Add(-fcTExitWait + fcTSlack)
	aim := time.NewTimer(time.Until(d.Add(-time.Second)))
	<-aim.C
	r.cancel()
	cancelledAt := time.Now()
	if !fcTAwaitClosed(r.stopClaimed, fcTWait) {
		t.Fatalf("inconclusive: the stop's claim within %v was not established", fcTWait)
	}
	r.mu.Lock()
	stopAt := r.stopAt
	r.mu.Unlock()
	if !cancelledAt.After(windowStart) || !cancelledAt.Before(d) || !stopAt.After(windowStart) || !stopAt.Before(d) {
		t.Fatalf("inconclusive: a stop claimed after the kill instant plus %v and before the deadline was not established (cancelled at %v and inhibited at %v relative to the deadline; want both within (%v, 0))", fcTSlack, cancelledAt.Sub(d), stopAt.Sub(d), windowStart.Sub(d))
	}
	r.s.mu.Lock()
	dec := r.s.shutdown
	target := dec != nil && dec.worker == wk.w
	cancelled := dec != nil && dec.kind == shutdownCancelled && dec.cause == ""
	r.s.mu.Unlock()
	if !target || !cancelled {
		t.Fatalf("inconclusive: the winning stop was not the row's cancellation capturing the current worker (captured %v, cancellation %v)", target, cancelled)
	}
	_, parkedAt := r.awaitHold(r.serveEnded, time.Until(d.Add(fcTSlack))+fcTWait, "Run parked in ServeEnded after the stop's wait for the restart's end")
	switch {
	case parkedAt.Before(d):
		t.Errorf("observed: Run was parked %v before the restart's deadline; want the stop's wait to end at that deadline", d.Sub(parkedAt))
	case parkedAt.After(d.Add(fcTSlack)):
		t.Errorf("observed: Run was parked %v after the restart's deadline; want within %v, without a fresh exit budget for the stop", parkedAt.Sub(d), fcTSlack)
	}
	if !parkedAt.Before(d) && r.probe("after the restart's deadline while Run is parked after the stop") {
		t.Error("observed: the write gate admitted a write after the restart's deadline with the stop claimed; want it refused from that deadline")
	}
	releasedAt := time.Now()
	r.serveEnded.release()
	if !fcTAwaitClosed(r.done, fcTSlack) || r.doneAt.After(releasedAt.Add(fcTSlack)) {
		t.Fatalf("observed: Run did not return within %v of its release while the worker's observation was held; want no join of a watcher past the deadline", fcTSlack)
	}
	r.checkIdentity(id, "at Run's return")
	atReturn := r.snapshot()
	for _, rec := range r.records(atReturn) {
		if rec.Event == "supervisor-stop-requested" || rec.Event == "worker-stop-requested" {
			t.Errorf("observed at Run's return: unexpected stop-requested record for a cancellation: %s with signal %q", rec.Event, rec.Signal)
		}
	}
	r.exitAwaiting.release()
	r.awaitHandled(wk.id.PID, "the late watcher's return after its observation was released")
	if !fcTKilled(wk.w) {
		code, sig := restartDrainTStatus(wk.w)
		t.Errorf("observed: the worker ended with status %d, signal %v; want SIGKILL", code, sig)
	}
	r.checkIdentity(id, "after the late watcher's return")
	if diff := gocmp.Diff(atReturn, r.snapshot()); diff != "" {
		t.Errorf("observed: the late watcher changed the supervisor's files after Run returned (-at Run's return +after the watcher's return):\n%s", diff)
	}
}

// fcTFallbackAtDeadline catches a fallback reap that, woken by the stop's termination settled at the deadline, finds
// the gate still admitting because only a transition under the supervisor's mutex closes it, or whose failure report
// comes only after the wait. The exit observation of the worker fails, which hands the failure to Run and stops the
// supervisor; the worker stays after a handled SIGTERM and the row holds a duplicate of its liveness write end until it
// read the worker's acknowledgement of the stop's SIGTERM, so the stop kills it, and the reap's wait runs only once the
// stop's termination ended. The row takes the supervisor's mutex before the deadline by bounded non-blocking attempts
// and keeps it until it witnessed the wait's entry and its probe of the gate, neither of which takes that mutex; the
// wait the row puts in place then calls the command's own Wait, so the exit watcher stays the worker's only reaper.
func fcTFallbackAtDeadline(t *testing.T) {
	// The observation is refused only once the row released it, or once the row's context ended, which comes before
	// any of the row's cleanups, so that the worker is admitted before the supervisor stops.
	observe := make(chan struct{})
	freeObserve := sync.OnceFunc(func() { close(observe) })
	rowEnd := t.Context()
	var mu sync.Mutex
	entered := make(chan struct{})
	enter := sync.OnceFunc(func() { close(entered) })
	var waitAt, probeEnded time.Time
	var admitted, returned bool
	r := fcTStart(t, fcTOptions{
		modes: []gatewaytest.NativeWorkerMode{gatewaytest.NativeStayAfterTERM}, tickets: 1,
		ready: func(s *shim) {
			s.observeChild = func(int) error {
				select {
				case <-observe:
				case <-rowEnd.Done():
				}
				return errors.New("the row refuses the observation of the worker's exit")
			}
			s.waitWorker = func(cmd *exec.Cmd) error {
				ok, back, began, ended := fcTTimedProbe(s)
				mu.Lock()
				if waitAt.IsZero() {
					waitAt, probeEnded, admitted, returned = began, ended, ok, back
				}
				mu.Unlock()
				enter()
				return cmd.Wait()
			}
		},
	})
	wk := r.worker(1)
	r.awaitPublished(wk)
	r.awaitEligible(wk)
	id := r.identity(wk)
	release := r.holdLiveness(wk)
	freeObserve()
	r.endLivenessOnTERM(wk, release, fcTWait)
	_, killHook := r.killOrigin(wk.id.PID, 2*fcTExitWait+fcTWait)
	d, stored := r.awaitDeadline(wk.w, fcTWait)
	if !stored {
		t.Fatalf("observed: no deadline was stored for the stop's target within %v of its kill", fcTWait)
	}
	if earliest := killHook.Add(fcTExitWait); d.Before(earliest) || d.After(earliest.Add(fcTSlack)) {
		t.Fatalf("observed: the stored deadline lies %v after the kill's Escalating call; want the exit wait plus at most %v", d.Sub(killHook), fcTSlack)
	}
	lead := time.NewTimer(time.Until(d.Add(-fcTLead)))
	<-lead.C
	witnessed := func() bool {
		lockedAt, locked := fcTTryLock(&r.s.mu, d.Add(-fcTLead/2))
		if !locked {
			t.Fatalf("inconclusive: the supervisor's mutex taken by %v before the deadline was not established", fcTLead/2)
		}
		defer r.s.mu.Unlock()
		if !lockedAt.Before(d) {
			t.Fatal("inconclusive: the supervisor's mutex taken before the deadline was not established")
		}
		return fcTAwaitClosed(entered, time.Until(d.Add(fcTSlack+fcTProbeBound)))
	}()
	unlockedAt := time.Now()
	if !witnessed {
		t.Fatalf("inconclusive: the fallback's wait and its probe within %v of the deadline, while the supervisor's mutex was held, were not established", fcTSlack+fcTProbeBound)
	}
	mu.Lock()
	at, ended, gotAdmitted, gotReturned := waitAt, probeEnded, admitted, returned
	mu.Unlock()
	r.mu.Lock()
	stopAt := r.stopAt
	r.mu.Unlock()
	switch {
	case stopAt.IsZero() || !stopAt.Before(at):
		t.Error("observed: the stop the failure report decides was not claimed before the fallback's wait; want the report before the wait")
	case at.Before(d):
		t.Errorf("observed: the fallback waited %v before the deadline; want its wait only after the stop's termination ended at the deadline", d.Sub(at))
	}
	if !gotReturned {
		t.Fatalf("observed: the write gate's entry did not return within %v in the fallback's wait while the supervisor's mutex was held; it must take no lock but its own", fcTProbeBound)
	}
	if gotAdmitted {
		t.Errorf("observed: the write gate admitted a write %v after the deadline when the fallback's wait began, while the supervisor's mutex was held; want it refused by the clock", ended.Sub(d))
	}
	if !fcTAwaitClosed(r.done, fcTWait) || r.doneAt.After(unlockedAt.Add(fcTWait)) {
		t.Fatalf("observed: Run did not return within %v after the row released the supervisor's mutex", fcTWait)
	}
	if r.result == nil || !strings.Contains(r.result.Error(), "could not observe the exit of the shim worker") {
		t.Errorf("observed: Run returned %v; want the failed observation of the worker's exit", r.result)
	}
	// The collected status is read only once the watcher returned, which is after its reap.
	r.awaitHandled(wk.id.PID, "the fallback watcher's return")
	if !fcTKilled(wk.w) {
		code, sig := restartDrainTStatus(wk.w)
		t.Errorf("observed: the worker ended with status %d, signal %v; want SIGKILL", code, sig)
	}
	// One comparison of the worker's files, made once both Run and the fallback watcher have completed: the files the
	// row read before the stop must be unchanged then, and the journal must hold no exit of the worker.
	r.checkIdentity(id, "once Run and the fallback watcher had both completed")
	if slices.Contains(fcTEvents(r.records(r.snapshot())), "worker-exit "+strconv.Itoa(wk.id.PID)) {
		t.Error("observed once Run and the fallback watcher had both completed: the journal holds the worker's exit; want no write of the fallback's cleanup")
	}
}

// fcTRestart calls the supervisor's restart entry for the current choice, which runs no version command, on a task of
// the row that its cleanup joins, and requires the entry to return within fcTWait and the restart to be accepted. A
// stop of the supervisor ends an entry that has not returned.
func fcTRestart(t *testing.T, r *fcTRun) {
	t.Helper()
	result := make(chan error, 1)
	r.tasks.Go(func() { result <- r.s.restart(t.Context(), []byte("{}")) })
	timer := time.NewTimer(fcTWait)
	defer timer.Stop()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("observed: the restart entry returned %v; want the restart accepted", err)
		}
	case <-timer.C:
		t.Fatalf("observed: the restart entry did not return within %v", fcTWait)
	}
}
