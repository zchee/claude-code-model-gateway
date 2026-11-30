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

package serveshim

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/workerlink"
)

// wrlTBound is the hang protection of every wait outside a bubble in this file; an exit watcher that decides from
// fakes finishes at once.
const wrlTBound = 5 * time.Second

// wrlTGeneration is a generation in the form the supervisor creates for a worker: 32 lowercase hexadecimal digits.
const wrlTGeneration workerlink.Generation = "9b1e4c7a20d35f86e1c0a2b394d57e68"

var (
	// errWrlTUnobservable is what the fake observation returns when the exit cannot be observed and nothing disproves
	// ownership.
	errWrlTUnobservable = errors.New("the exit of the child cannot be observed")
	// errWrlTNoChild is a failed wait call as os.Process.Wait reports it when the kernel knows no such child.
	errWrlTNoChild = os.NewSyscallError("wait4", syscall.ECHILD)
	// errWrlTWaitInvalid is a failed wait call for another reason than a missing child, as os.Process.Wait reports it
	// for a handle it refuses.
	errWrlTWaitInvalid = os.NewSyscallError("waitid", syscall.EINVAL)
	// errWrlTReleaseFailure is a failure of the release of the process handle.
	errWrlTReleaseFailure = errors.New("the process handle could not be released")
)

// wrlTWait is what the fake Wait does, each the way (*exec.Cmd).Wait does it.
type wrlTWait int

const (
	// wrlTWaitClean reaps a child that exited with status zero: ProcessState is set and the result is nil.
	wrlTWaitClean wrlTWait = iota
	// wrlTWaitNoChild is a wait call that failed with ECHILD: no child was reaped, ProcessState is nil.
	wrlTWaitNoChild
	// wrlTWaitInvalid is a wait call that failed with EINVAL: no child was reaped, ProcessState is nil.
	wrlTWaitInvalid
)

// wrlTEvent is one step of a reap as the fakes saw it. GateClosed is whether the worker's signal gate was closed at
// that moment; Own, for a Wait or a release, whether it was called for the worker's own command or handle; Terminated,
// for a Wait, whether the action that owns the worker's end had finished it.
type wrlTEvent struct {
	Kind       string
	GateClosed bool
	Own        bool
	Terminated bool
}

// wrlTRecorder stands in for the process operations of a reap and for the supervisor's stderr, and records each call
// with the worker's gate state at that moment. A report is the line the supervisor writes for a failure it keeps.
//
// The callbacks run synchronously in the goroutine of the reap, which is the only writer of the gate, so they read
// the gate without taking sigMu: a reap may call them while it holds that lock. The test goroutine reads the gate under
// sigMu.
type wrlTRecorder struct {
	w        *workerProc
	cmd      *exec.Cmd
	handle   *os.Process
	pid      int
	observed error
	wait     wrlTWait
	release  error

	mu     sync.Mutex
	events []wrlTEvent
	pids   []int
	// waitResult is what the fake Wait returned last.
	waitResult error
}

// wrlTGateClosed reads w's signal gate under the lock that every signal to w takes: once it is closed, signal sends
// nothing. The gate stands in for the signal itself, which the inert handle would refuse without a trace.
func wrlTGateClosed(w *workerProc) bool {
	w.sigMu.Lock()
	defer w.sigMu.Unlock()
	return w.reaping
}

func (r *wrlTRecorder) record(ev wrlTEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, ev)
}

func (r *wrlTRecorder) observe(pid int) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pids = append(r.pids, pid)
	return r.observed
}

func (r *wrlTRecorder) waitCmd(cmd *exec.Cmd) error {
	terminated := false
	select {
	case <-r.w.terminated:
		terminated = true
	default:
	}
	r.record(wrlTEvent{Kind: "wait", GateClosed: r.w.reaping, Own: cmd == r.cmd, Terminated: terminated})
	var result error
	switch r.wait {
	case wrlTWaitClean:
		r.cmd.ProcessState = &os.ProcessState{}
	case wrlTWaitNoChild:
		r.cmd.ProcessState = nil
		result = errWrlTNoChild
	case wrlTWaitInvalid:
		r.cmd.ProcessState = nil
		result = errWrlTWaitInvalid
	}
	r.mu.Lock()
	r.waitResult = result
	r.mu.Unlock()
	return result
}

// releaseProcess compares the handle it is given with the worker's by identity only; it calls nothing on it.
func (r *wrlTRecorder) releaseProcess(p *os.Process) error {
	r.record(wrlTEvent{Kind: "release", GateClosed: r.w.reaping, Own: p == r.handle})
	return r.release
}

// Write is the supervisor's stderr: every line it writes is a report of a failure it keeps.
func (r *wrlTRecorder) Write(p []byte) (int, error) {
	r.record(wrlTEvent{Kind: "report", GateClosed: r.w.reaping})
	return len(p), nil
}

func (r *wrlTRecorder) snapshot() (events []wrlTEvent, pids []int, waitResult error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events), slices.Clone(r.pids), r.waitResult
}

// wrlTReports is which reports a row compares.
type wrlTReports int

const (
	// wrlTReportsAll compares every report.
	wrlTReportsAll wrlTReports = iota
	// wrlTReportsBeforeWait compares the reports written before the first Wait: nothing fixes whether a failed Wait
	// is reported too.
	wrlTReportsBeforeWait
	// wrlTReportsNone compares no report: nothing fixes whether a reaped child's status is reported.
	wrlTReportsNone
)

// wrlTSteps returns the steps of events a row compares. A report equal to an earlier one is dropped, because nothing
// fixes how many lines one failure takes; a report with another gate state is kept. With unordered, the steps are
// sorted by kind, because nothing fixes the order of the release and the report of a lost child.
func wrlTSteps(events []wrlTEvent, reports wrlTReports, unordered bool) []wrlTEvent {
	var steps []wrlTEvent
	waited := false
	for _, ev := range events {
		if ev.Kind == "wait" {
			waited = true
		}
		if ev.Kind == "report" && (reports == wrlTReportsNone || reports == wrlTReportsBeforeWait && waited || slices.Contains(steps, ev)) {
			continue
		}
		steps = append(steps, ev)
	}
	if unordered {
		slices.SortStableFunc(steps, func(a, b wrlTEvent) int { return strings.Compare(a.Kind, b.Kind) })
	}
	return steps
}

// wrlTDropCleanup removes one release of the worker's own handle with the gate closed that follows the first Wait: a
// release after a Wait that reaped the child is harmless, so a row neither requires nor forbids it.
func wrlTDropCleanup(events []wrlTEvent) []wrlTEvent {
	i := slices.IndexFunc(events, func(ev wrlTEvent) bool { return ev.Kind == "wait" })
	if i < 0 {
		return events
	}
	j := slices.Index(events[i+1:], wrlTEvent{Kind: "release", GateClosed: true, Own: true})
	if j < 0 {
		return events
	}
	return slices.Delete(slices.Clone(events), i+1+j, i+2+j)
}

// wrlTInertProcess is a process handle that names no process: it is released before use, so its Signal and Wait
// return an error before any system call even when a reap reaches it without the fakes.
func wrlTInertProcess() *os.Process {
	p := &os.Process{}
	_ = p.Release()
	return p
}

// wrlTFixture builds a supervisor whose reap of the returned worker runs on rec's fakes. The worker's cached pid is its
// handle's, so a reap may take either. Its inbox is fatal: an unbuffered channel that nobody receives from stands for
// an inbox already holding a failure, so that every failure the reap reports is kept and written to stderr, where rec
// sees it.
func wrlTFixture(t *testing.T, rec *wrlTRecorder, fatal chan error) (*shim, *workerProc) {
	t.Helper()
	handle := wrlTInertProcess()
	cmd := &exec.Cmd{Process: handle}
	w := &workerProc{cmd: cmd, pid: handle.Pid, exited: make(chan struct{}), waited: make(chan struct{}), terminated: make(chan struct{})}
	rec.w, rec.cmd, rec.handle, rec.pid = w, cmd, handle, handle.Pid
	s := &shim{lifetime: t.Context(), stderr: rec, fatal: fatal, observeChild: rec.observe, waitWorker: rec.waitCmd, releaseWorker: rec.releaseProcess}
	return s, w
}

// wrlTCheckObserved fails t unless the reap observed the exit of the worker's own pid, and only that pid.
func wrlTCheckObserved(t *testing.T, rec *wrlTRecorder, pids []int) {
	t.Helper()
	if len(pids) == 0 || slices.ContainsFunc(pids, func(pid int) bool { return pid != rec.pid }) {
		t.Errorf("observed pids %v; want the worker's pid %d only", pids, rec.pid)
	}
}

// wrlTKept returns the failures s kept, in a decision or before one.
func wrlTKept(s *shim) []error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d := s.shutdown; d != nil {
		return slices.Clone(d.losses)
	}
	return slices.Clone(s.losses)
}

// wrlTAwait waits for done within the bound. In the timeout branch a result that is ready is still taken first.
func wrlTAwait(done <-chan error) (bool, error) {
	timer := time.NewTimer(wrlTBound)
	defer timer.Stop()
	select {
	case err := <-done:
		return true, err
	case <-timer.C:
		select {
		case err := <-done:
			return true, err
		default:
			return false, nil
		}
	}
}

// wrlTReturn is what a row requires of reap's own result.
type wrlTReturn int

const (
	// wrlTReturnAny leaves the result open; reap's result on a lost child is left to reading.
	wrlTReturnAny wrlTReturn = iota
	// wrlTReturnNil requires nil, the result of a clean reap.
	wrlTReturnNil
	// wrlTReturnWait requires the error the Wait returned, wrapped or not.
	wrlTReturnWait
)

// TestReapOwnershipAndWaitFailure runs each reap in a synctest bubble, so that synctest.Wait returns only once the reap
// has returned or is parked on a channel of the bubble: the worker's end, which the row gives, or a hang, which the row
// reports.
func TestReapOwnershipAndWaitFailure(t *testing.T) {
	t.Parallel()

	lost := fmt.Errorf("%w: waitid for process 0: no child", errNotOwnChild)
	lossSteps := []wrlTEvent{{Kind: "release", GateClosed: true, Own: true}, {Kind: "report", GateClosed: true}}
	tests := map[string]struct {
		observed error
		wait     wrlTWait
		release  error
		// inbox, when set, gives the supervisor an empty inbox of one, so that a reported failure is handed to Run.
		inbox bool
		// parked, when not nil, is what the reap must have done when it parks before the worker's end: its steps then,
		// and an open gate. The row gives the worker's end only after that check.
		parked []wrlTEvent
		// want is what the reap must have done when it returned, compared as wrlTSteps returns it.
		want      []wrlTEvent
		reports   wrlTReports
		unordered bool
		// cleanup, when set, accepts one release of the worker's own handle after a Wait that reaped the child.
		cleanup bool
		// kept, when not nil, must match one failure the supervisor kept; handed, one the inbox holds.
		kept    error
		handed  error
		returns wrlTReturn
	}{
		// Catches a reap that calls Wait for a pid that is no longer its child, which may reap or block on an unrelated
		// process, one that neither waits nor releases, which leaks the process handle, and one that releases another
		// handle than the worker's. Also catches one that closes the gate only after the report or the release.
		"error: a child that is no longer ours is released, never waited for, with its gate closed first": {
			observed:  lost,
			want:      lossSteps,
			unordered: true,
			kept:      errNotOwnChild,
		},
		// Catches a reap that falls back to Wait, or stops reporting the loss, when the release of a lost child's
		// handle fails.
		"error: a lost child whose release fails is still never waited for and its loss is still reported": {
			observed:  lost,
			release:   errWrlTReleaseFailure,
			want:      lossSteps,
			unordered: true,
			kept:      errNotOwnChild,
		},
		// Catches a reap that treats os.ErrProcessDone from the release as proof of a reaped child and then waits, or
		// drops the report of the loss.
		"error: a lost child whose release reports it done is still never waited for and its loss is still reported": {
			observed:  lost,
			release:   os.ErrProcessDone,
			want:      lossSteps,
			unordered: true,
			kept:      errNotOwnChild,
		},
		// Catches a reap that keeps and prints the loss but never hands it to Run, which then never stops for it.
		"error: the loss of a child is handed to Run while its inbox has room": {
			observed: lost,
			inbox:    true,
			want:     []wrlTEvent{{Kind: "release", GateClosed: true, Own: true}},
			reports:  wrlTReportsNone,
			handed:   errNotOwnChild,
		},
		// Catches a reap that waits with the gate still open, waits twice or for another command, or turns a clean
		// reap into a failure. A release of the worker's own handle after the Wait is accepted.
		"success: an observed exit reaped cleanly is waited for once with the gate closed": {
			wait:    wrlTWaitClean,
			want:    []wrlTEvent{{Kind: "wait", GateClosed: true, Own: true}},
			reports: wrlTReportsNone,
			cleanup: true,
			returns: wrlTReturnNil,
		},
		// Catches a reap that leaves the handle of an unreaped child unreleased when its Wait fails with ECHILD, one
		// that releases before the Wait, and one that drops the failure.
		"error: an observed exit whose Wait fails with ECHILD is released once after the Wait and the failure returned": {
			wait:    wrlTWaitNoChild,
			want:    []wrlTEvent{{Kind: "wait", GateClosed: true, Own: true}, {Kind: "release", GateClosed: true, Own: true}},
			reports: wrlTReportsNone,
			returns: wrlTReturnWait,
		},
		// Catches a reap that releases the handle after a failed Wait only for ECHILD: any failed Wait reaped nothing.
		"error: an observed exit whose Wait fails otherwise is released once after the Wait and the failure returned": {
			wait:    wrlTWaitInvalid,
			want:    []wrlTEvent{{Kind: "wait", GateClosed: true, Own: true}, {Kind: "release", GateClosed: true, Own: true}},
			reports: wrlTReportsNone,
			returns: wrlTReturnWait,
		},
		// Catches a reap that closes the gate of an unobservable exit before the worker's end, before or after the
		// report, which takes the escalation's signals away from the owner of that end, and one that waits before the
		// end. A release of the worker's own handle after the Wait is accepted.
		"success: an unobservable exit keeps the gate open until the worker's end and is waited for only after it": {
			observed: errWrlTUnobservable,
			wait:     wrlTWaitClean,
			parked:   []wrlTEvent{{Kind: "report"}},
			want:     []wrlTEvent{{Kind: "report"}, {Kind: "wait", GateClosed: true, Own: true, Terminated: true}},
			reports:  wrlTReportsBeforeWait,
			cleanup:  true,
			kept:     errWrlTUnobservable,
			returns:  wrlTReturnNil,
		},
		// Catches a reap that leaves the handle unreleased when the Wait after an unobservable exit fails with ECHILD.
		"error: an unobservable exit whose Wait fails with ECHILD is released once after the Wait and the failure returned": {
			observed: errWrlTUnobservable,
			wait:     wrlTWaitNoChild,
			parked:   []wrlTEvent{{Kind: "report"}},
			want:     []wrlTEvent{{Kind: "report"}, {Kind: "wait", GateClosed: true, Own: true, Terminated: true}, {Kind: "release", GateClosed: true, Own: true}},
			reports:  wrlTReportsBeforeWait,
			kept:     errWrlTUnobservable,
			returns:  wrlTReturnWait,
		},
		// Catches a reap that, after an unobservable exit, releases the handle of a failed Wait only for ECHILD.
		"error: an unobservable exit whose Wait fails otherwise is released once after the Wait and the failure returned": {
			observed: errWrlTUnobservable,
			wait:     wrlTWaitInvalid,
			parked:   []wrlTEvent{{Kind: "report"}},
			want:     []wrlTEvent{{Kind: "report"}, {Kind: "wait", GateClosed: true, Own: true, Terminated: true}, {Kind: "release", GateClosed: true, Own: true}},
			reports:  wrlTReportsBeforeWait,
			kept:     errWrlTUnobservable,
			returns:  wrlTReturnWait,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				rec := &wrlTRecorder{observed: tt.observed, wait: tt.wait, release: tt.release}
				fatal := make(chan error)
				if tt.inbox {
					fatal = make(chan error, 1)
				}
				s, w := wrlTFixture(t, rec, fatal)
				var endOnce sync.Once
				end := func() { endOnce.Do(func() { close(w.terminated) }) }
				t.Cleanup(end)

				done := make(chan error, 1)
				go func() { done <- s.reap(w) }()
				synctest.Wait()
				if tt.parked != nil {
					events, _, _ := rec.snapshot()
					if diff := gocmp.Diff(tt.parked, wrlTSteps(events, tt.reports, false)); diff != "" {
						t.Errorf("reap steps before the worker's end mismatch (-want +got):\n%s", diff)
					}
					if wrlTGateClosed(w) {
						t.Error("the gate is closed before the worker's end: the owner of that end can no longer signal it")
					}
					end()
					synctest.Wait()
				}
				var got error
				select {
				case got = <-done:
				default:
					// A reap parked where it must not be is released by the worker's end, so that its later steps are
					// still recorded and compared below.
					t.Error("reap is parked instead of returning")
					end()
					got = <-done
				}

				events, pids, waitResult := rec.snapshot()
				if tt.cleanup {
					events = wrlTDropCleanup(events)
				}
				if diff := gocmp.Diff(wrlTSteps(tt.want, tt.reports, tt.unordered), wrlTSteps(events, tt.reports, tt.unordered)); diff != "" {
					t.Errorf("reap steps mismatch (-want +got):\n%s", diff)
				}
				wrlTCheckObserved(t, rec, pids)
				if !wrlTGateClosed(w) {
					t.Error("the gate is open after the reap returned: a later signal would reach the pid")
				}
				if tt.kept != nil {
					kept := wrlTKept(s)
					if !slices.ContainsFunc(kept, func(err error) bool { return errors.Is(err, tt.kept) }) {
						t.Errorf("kept failures %v; want one that matches %v", kept, tt.kept)
					}
				}
				if tt.handed != nil {
					select {
					case err := <-fatal:
						if !errors.Is(err, tt.handed) {
							t.Errorf("Run's inbox holds %v; want a failure that matches %v", err, tt.handed)
						}
					default:
						t.Errorf("Run's inbox is empty; want a failure that matches %v", tt.handed)
					}
				}
				switch tt.returns {
				case wrlTReturnNil:
					if got != nil {
						t.Errorf("reap returned %v; want nil", got)
					}
				case wrlTReturnWait:
					if got == nil || waitResult == nil || !errors.Is(got, waitResult) {
						t.Errorf("reap returned %v; want the Wait's %v", got, waitResult)
					}
				case wrlTReturnAny:
				}
			})
		})
	}
}

func TestAwaitExitOwnershipLoss(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		release error
	}{
		// Catches a reap whose loss path waits for the worker's end, which only this exit watcher gives here, and
		// deadlocks it, one that closes the worker's channels itself and makes the watcher close them twice, one that
		// still calls Wait, and a watcher that leaves the generation reserved.
		"error: a lost child ends its generation, without a Wait, after a stop that did not capture it": {},
		// Catches the same defects when the release of the lost child's handle fails as well.
		"error: a lost child whose release fails ends its generation, without a Wait": {
			release: errWrlTReleaseFailure,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rec := &wrlTRecorder{observed: fmt.Errorf("%w: waitid for process 0: no child", errNotOwnChild), wait: wrlTWaitClean, release: tt.release}
			s, w := wrlTFixture(t, rec, make(chan error))
			res, err := s.registry().Reserve(t.Context(), wrlTGeneration, 0)
			if errors.Is(err, errors.ErrUnsupported) {
				t.Logf("not decided on this system: a worker generation cannot be reserved here: %v", err)
				return
			}
			if err != nil {
				t.Fatalf("reserve the worker's generation: %v", err)
			}
			t.Cleanup(func() { _ = res.End() })
			w.res = res
			// The stop is decided before the exit is observed, by a cause that did not capture this worker, which is
			// not current: no replacement can be scheduled whatever the exit watcher does, and the watcher owns the
			// worker's end.
			if _, won := s.claimShutdown(selection{kind: shutdownCancelled}); !won {
				t.Fatal("the fixture's stop did not win")
			}

			done := make(chan error, 1)
			go func() {
				s.awaitExit(w)
				done <- nil
			}()
			if ok, _ := wrlTAwait(done); !ok {
				// The watcher is left blocked: ending the worker here would race its own close of the same channel.
				t.Fatalf("the exit watcher did not finish within %v", wrlTBound)
			}

			// The generation is ended by the watcher, not by the cleanup above: it can be reserved again at once.
			again, err := s.registry().Reserve(t.Context(), wrlTGeneration, 0)
			if err != nil {
				t.Errorf("reserve the generation again after the exit watcher finished: %v", err)
			} else {
				t.Cleanup(func() { _ = again.End() })
			}
			for label, ch := range map[string]chan struct{}{"waited": w.waited, "exited": w.exited, "terminated": w.terminated} {
				select {
				case <-ch:
				default:
					t.Errorf("%s is not closed after the exit watcher finished", label)
				}
			}
			if !w.ending.Load() {
				t.Error("the worker's generation is not marked ending")
			}
			if !wrlTGateClosed(w) {
				t.Error("the gate is open after the exit watcher finished: a later signal would reach the pid")
			}
			events, pids, _ := rec.snapshot()
			want := []wrlTEvent{{Kind: "release", GateClosed: true, Own: true}, {Kind: "report", GateClosed: true}}
			if diff := gocmp.Diff(wrlTSteps(want, wrlTReportsAll, true), wrlTSteps(events, wrlTReportsAll, true)); diff != "" {
				t.Errorf("steps of the exit watcher mismatch (-want +got):\n%s", diff)
			}
			wrlTCheckObserved(t, rec, pids)
			kept := wrlTKept(s)
			if !slices.ContainsFunc(kept, func(err error) bool { return errors.Is(err, errNotOwnChild) }) {
				t.Errorf("kept failures %v; want one that matches %v", kept, errNotOwnChild)
			}
			s.mu.Lock()
			respawn, current := s.respawn, s.current
			s.mu.Unlock()
			if respawn != nil || current != nil {
				t.Errorf("respawn %v, current %v after a stopped supervisor's exit; want neither", respawn, current)
			}
		})
	}
}
