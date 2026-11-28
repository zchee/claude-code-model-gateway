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
	"bytes"
	"context"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/workerlink"
)

// stopTCall runs f and returns what it panicked with, or nil, so that a declaration that only panics fails the row that
// calls it and nothing else.
func stopTCall(f func()) (panicked any) {
	defer func() { panicked = recover() }()
	f()
	return nil
}

// stopTView is what a decision holds, read under the shim's mu, with each error written as its text.
type stopTView struct {
	Kind         shutdownKind
	Err          string
	Cause        string
	Worker       int
	OwnsWorker   bool
	ListenerRead bool
	ListenerErr  string
	Losses       []string
}

func stopTText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func stopTViewOf(s *shim, d *shutdownDecision) stopTView {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := stopTView{
		Kind: d.kind, Err: stopTText(d.err), Cause: d.cause, OwnsWorker: d.ownsWorker, ListenerRead: d.listenerRead,
		ListenerErr: stopTText(d.listenerErr),
	}
	if d.worker != nil {
		v.Worker = d.worker.pid
	}
	for _, err := range d.losses {
		v.Losses = append(v.Losses, stopTText(err))
	}
	return v
}

// stopTOpen reports whether ch is made and not closed.
func stopTOpen(ch chan struct{}) bool {
	if ch == nil {
		return false
	}
	select {
	case <-ch:
		return false
	default:
		return true
	}
}

// stopTBarrierClosed reports whether the barrier ch has been closed, without waiting. Only a receive that reports the
// channel closed establishes that; a nil barrier, never made, takes the default arm and is not closed.
func stopTBarrierClosed(ch chan struct{}) bool {
	select {
	case _, ok := <-ch:
		return !ok
	default:
		return false
	}
}

// stopTWorker builds a worker as a successful launch would have made it, without a process: a real reservation of the
// supervisor's registry, the write end of a pipe as its liveness, and its completion events made and open, as for a
// worker whose exit has not been observed.
func stopTWorker(t *testing.T, s *shim, pid int, generation string) *workerProc {
	t.Helper()
	res, err := s.registry().Reserve(t.Context(), workerlink.Generation(generation), 0)
	if err != nil {
		t.Fatalf("reserve the worker's generation: %v", err)
	}
	t.Cleanup(func() { _ = res.End() })
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = r.Close()
		_ = w.Close()
	})
	worker := &workerProc{
		pid: pid, generation: generation, res: res, live: w, exited: make(chan struct{}), waited: make(chan struct{}),
		terminated: make(chan struct{}),
	}
	return worker
}

// stopTEvents returns the events of the supervisor's lifecycle journal, a worker record written with its child's pid.
func stopTEvents(t *testing.T, s *shim) []string {
	t.Helper()
	return stopTEventsOf(t, s.files.Records())
}

// stopTEventsOf returns the events of the lifecycle records raw, each written as stopTEvents writes it.
func stopTEventsOf(t *testing.T, records []jsontext.Value) []string {
	t.Helper()
	var out []string
	for _, raw := range records {
		var rec struct {
			Event  string `json:"event"`
			Signal string `json:"signal"`
			Child  struct {
				PID int `json:"pid"`
			} `json:"child"`
		}
		if err := json.Unmarshal(raw, &rec); err != nil {
			t.Fatalf("read a lifecycle record %q: %v", raw, err)
		}
		event := rec.Event + " " + rec.Signal
		if rec.Child.PID != 0 {
			event += " " + strconv.Itoa(rec.Child.PID)
		}
		out = append(out, event)
	}
	return out
}

// stopTRealBound is the watchdog of a wait in real time for an event a correct supervisor produces at once.
const stopTRealBound = 10 * time.Second

// stopTClaim is what one of several competing claims returned.
type stopTClaim struct {
	sel      selection
	decision *shutdownDecision
	won      bool
	panicked any
}

// stopTAtCancel is what the stop notice's cancellation saw when it ran.
type stopTAtCancel struct {
	Called   bool
	Locked   bool
	Stopped  bool
	Decision bool
	Barriers bool
}

// TestShutdownDecisionIsClaimedOnce checks the shutdown decision, mostly in virtual time: of competing claims exactly
// one wins, every claim returns its one decision and the decision keeps the winner's fields; a later claim changes
// nothing; the winner makes its barriers, captures the current worker and only it, and ends the stop notice inside its
// critical section, before it returns; a second stop runs no completion twice, and one that comes while the first
// completion is under way returns only after that completion; failures that lose are kept once without changing the
// winner, whether they come from the listener, from the wait that already consumed the listener's result, or from a
// task's overflow before any claim, with or without the shim's mu held; and a worker that a drain already owns is not
// escalated by the stop, which waits for the drain's end of it instead.
func TestShutdownDecisionIsClaimedOnce(t *testing.T) {
	const (
		listenerText = "model-gateway: the public listener stopped: accept failed"
		fatalText    = "model-gateway: the shim worker reported port 1 instead of its reserved port 2"
		pendingText  = "model-gateway: a failure that was pending in Run's inbox"
		overflowText = "model-gateway: a failure that found Run's inbox full"
	)
	signalWins := selection{kind: shutdownSignal, cause: "SIGTERM"}
	// overflowMoved checks, after an overflow diagnostic was kept before any claim, that a signal claim moves it to the
	// decision and that the conclusion of a cancellation prints only the pending failure, which it keeps after it.
	overflowMoved := func(t *testing.T, s *shim, stderr *bytes.Buffer) {
		t.Helper()
		d, _ := s.claimShutdown(signalWins)
		s.mu.Lock()
		left := len(s.losses)
		s.mu.Unlock()
		if diff := gocmp.Diff(stopTView{Kind: shutdownSignal, Cause: "SIGTERM", Losses: []string{overflowText}}, stopTViewOf(s, d)); diff != "" {
			t.Errorf("the decision after the claim (-want +got):\n%s", diff)
		}
		if left != 0 {
			t.Errorf("the shim still keeps %d failures after the claim moved them; want none", left)
		}
		served := make(chan error, 1)
		served <- nil
		if err := s.conclude(selection{kind: shutdownCancelled}, served, func() {}); err != nil {
			t.Errorf("conclude returned %v; want nil, the signal's", err)
		}
		if diff := gocmp.Diff(overflowText+"\n"+pendingText+"\n", stderr.String()); diff != "" {
			t.Errorf("stderr after conclude (-want +got):\n%s", diff)
		}
		want := stopTView{Kind: shutdownSignal, Cause: "SIGTERM", ListenerRead: true, Losses: []string{overflowText, pendingText}}
		if diff := gocmp.Diff(want, stopTViewOf(s, d)); diff != "" {
			t.Errorf("the decision after conclude (-want +got):\n%s", diff)
		}
	}
	tests := map[string]struct {
		// realTime runs the row in real time, outside a bubble: it waits for a completion that a second caller joins, and a
		// caller that waits on a mutex would keep a bubble from ever being idle.
		realTime bool
		run      func(t *testing.T, s *shim, stderr *bytes.Buffer)
	}{
		"success: of competing claims one wins and every claim returns its decision": {run: func(t *testing.T, s *shim, _ *bytes.Buffer) {
			sels := []selection{
				{kind: shutdownSignal, cause: "SIGTERM"},
				{kind: shutdownSignal, cause: "SIGINT"},
				{kind: shutdownFatal, err: errors.New(fatalText)},
				{kind: shutdownListener, err: errors.New(listenerText), listenerRead: true},
				{kind: shutdownCancelled},
			}
			start := make(chan struct{})
			claims := make(chan stopTClaim, len(sels))
			for _, sel := range sels {
				go func() {
					<-start
					c := stopTClaim{sel: sel}
					c.panicked = stopTCall(func() { c.decision, c.won = s.claimShutdown(sel) })
					claims <- c
				}()
			}
			close(start)
			synctest.Wait()
			var winners []stopTClaim
			decisions := make(map[*shutdownDecision]bool)
			for range sels {
				c := <-claims
				if c.panicked != nil {
					t.Errorf("a claim panicked: %v", c.panicked)
					continue
				}
				decisions[c.decision] = true
				if c.won {
					winners = append(winners, c)
				}
			}
			if len(winners) != 1 || len(decisions) != 1 || decisions[nil] {
				t.Fatalf("%d of %d competing claims won and they returned %d distinct decisions; want exactly one winner and one decision", len(winners), len(sels), len(decisions))
			}
			d, sel := winners[0].decision, winners[0].sel
			want := stopTView{Kind: sel.kind, Err: stopTText(sel.err), Cause: sel.cause}
			if sel.listenerRead {
				want.ListenerRead, want.ListenerErr = true, stopTText(sel.err)
			}
			if diff := gocmp.Diff(want, stopTViewOf(s, d)); diff != "" {
				t.Errorf("the decision against the winning claim's selection (-want +got):\n%s", diff)
			}
			if got := ctlTDecision(s); got != d {
				t.Errorf("the shim holds decision %p; want the winning one, %p", got, d)
			}
		}},
		"success: the first claim wins and a later one changes nothing": {run: func(t *testing.T, s *shim, _ *bytes.Buffer) {
			first, won := s.claimShutdown(signalWins)
			if !won {
				t.Error("the first claim did not win")
			}
			later, won := s.claimShutdown(selection{kind: shutdownFatal, err: errors.New(fatalText)})
			if won || later != first {
				t.Errorf("the later claim won %t and returned decision %p; want it lost and returned the first one, %p", won, later, first)
			}
			if diff := gocmp.Diff(stopTView{Kind: shutdownSignal, Cause: "SIGTERM"}, stopTViewOf(s, first)); diff != "" {
				t.Errorf("the decision after a later fatal claim (-want +got):\n%s", diff)
			}
		}},
		"success: a fatal claimed first is the error the decision carries": {run: func(t *testing.T, s *shim, _ *bytes.Buffer) {
			fatal := errors.New(fatalText)
			d, won := s.claimShutdown(selection{kind: shutdownFatal, err: fatal})
			if !won || d.err != fatal { //nolint:errorlint // The decision must carry the very error the claim was given.
				t.Errorf("the fatal claim won %t with the error %v; want it to win with %v itself", won, d.err, fatal)
			}
			if diff := gocmp.Diff(stopTView{Kind: shutdownFatal, Err: fatalText}, stopTViewOf(s, d)); diff != "" {
				t.Errorf("the decision of a fatal claim (-want +got):\n%s", diff)
			}
		}},
		"success: the winning claim makes its barriers before the stop is visible": {run: func(t *testing.T, s *shim, _ *bytes.Buffer) {
			d, _ := s.claimShutdown(signalWins)
			s.mu.Lock()
			defer s.mu.Unlock()
			if !s.stopped || s.shutdown != d {
				t.Errorf("after the claim stopped is %t and the shim holds decision %p; want stopped and the winning decision %p", s.stopped, s.shutdown, d)
			}
			if !stopTOpen(d.journaled) || !stopTOpen(d.released) {
				t.Errorf("the winning decision's journaled barrier is open %t and released %t; want both made and open", stopTOpen(d.journaled), stopTOpen(d.released))
			}
		}},
		"success: the claim captures the current worker and only it": {run: func(t *testing.T, s *shim, _ *bytes.Buffer) {
			current := stopTWorker(t, s, 4100001, "current-generation")
			other := stopTWorker(t, s, 4100002, "other-generation")
			s.mu.Lock()
			s.current = current
			before := []terminator{current.term, other.term}
			s.mu.Unlock()
			if diff := gocmp.Diff([]terminator{terminatorNone, terminatorNone}, before); diff != "" {
				t.Fatalf("termination owners before any claim (-want +got):\n%s", diff)
			}
			d, _ := s.claimShutdown(signalWins)
			if diff := gocmp.Diff(stopTView{Kind: shutdownSignal, Cause: "SIGTERM", Worker: current.pid, OwnsWorker: true}, stopTViewOf(s, d)); diff != "" {
				t.Errorf("the decision with a current worker (-want +got):\n%s", diff)
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			if diff := gocmp.Diff([]terminator{terminatorShutdown, terminatorNone}, []terminator{current.term, other.term}); diff != "" {
				t.Errorf("termination owners of the current worker and another one (-want +got):\n%s", diff)
			}
		}},
		"success: a second stop runs no completion twice": {run: func(t *testing.T, s *shim, _ *bytes.Buffer) {
			s.stop("SIGTERM")
			s.stop("SIGTERM")
			if diff := gocmp.Diff([]string{"supervisor-stop-requested SIGTERM"}, stopTEvents(t, s)); diff != "" {
				t.Errorf("journal after two stops (-want +got):\n%s", diff)
			}
		}},
		"success: a loss is kept without changing the winner": {run: func(t *testing.T, s *shim, _ *bytes.Buffer) {
			d, _ := s.claimShutdown(signalWins)
			s.noteListener(errors.New(listenerText), true)
			want := stopTView{Kind: shutdownSignal, Cause: "SIGTERM", ListenerRead: true, ListenerErr: listenerText, Losses: []string{listenerText}}
			if diff := gocmp.Diff(want, stopTViewOf(s, d)); diff != "" {
				t.Errorf("the decision after a losing listener failure (-want +got):\n%s", diff)
			}
		}},
		"success: a winning listener failure is the listener's value": {run: func(t *testing.T, s *shim, _ *bytes.Buffer) {
			d, _ := s.claimShutdown(selection{kind: shutdownListener, err: errors.New(listenerText), listenerRead: true})
			want := stopTView{Kind: shutdownListener, Err: listenerText, ListenerRead: true, ListenerErr: listenerText}
			if diff := gocmp.Diff(want, stopTViewOf(s, d)); diff != "" {
				t.Errorf("the decision of a winning listener failure (-want +got):\n%s", diff)
			}
		}},
		"success: a consumed nil listener result is recorded as read": {run: func(t *testing.T, s *shim, stderr *bytes.Buffer) {
			served := make(chan error, 1)
			served <- nil
			stops := 0
			if err := s.conclude(selection{kind: shutdownCancelled}, served, func() { stops++ }); err != nil {
				t.Errorf("conclude returned %v; want nil for a cancellation", err)
			}
			s.mu.Lock()
			d := s.shutdown
			s.mu.Unlock()
			if d == nil {
				t.Fatal("conclude left no decision")
			}
			if diff := gocmp.Diff(stopTView{Kind: shutdownCancelled, ListenerRead: true}, stopTViewOf(s, d)); diff != "" {
				t.Errorf("the decision after the listener's nil result was received (-want +got):\n%s", diff)
			}
			if stops != 1 || len(served) != 0 || stderr.Len() != 0 {
				t.Errorf("stopServe ran %d times, %d results are left unreceived and stderr is %q; want once, none and empty", stops, len(served), stderr)
			}
		}},
		"success: a listener result already consumed by the wait is kept and printed once, with no second receive": {run: func(t *testing.T, s *shim, stderr *bytes.Buffer) {
			d, _ := s.claimShutdown(signalWins)
			served := make(chan error, 1)
			sentinel := errors.New("a result the wait never received")
			served <- sentinel
			if err := s.conclude(selection{kind: shutdownListener, err: errors.New(listenerText), listenerRead: true}, served, func() {}); err != nil {
				t.Errorf("conclude returned %v; want nil, the signal's", err)
			}
			if diff := gocmp.Diff(listenerText+"\n", stderr.String()); diff != "" {
				t.Errorf("stderr (-want +got):\n%s", diff)
			}
			if len(served) != 1 || <-served != sentinel { //nolint:errorlint // The sentinel itself must still be there.
				t.Error("conclude received the listener's result again although the wait had consumed it")
			}
			want := stopTView{Kind: shutdownSignal, Cause: "SIGTERM", ListenerRead: true, ListenerErr: listenerText, Losses: []string{listenerText}}
			if diff := gocmp.Diff(want, stopTViewOf(s, d)); diff != "" {
				t.Errorf("the decision after the consumed listener failure (-want +got):\n%s", diff)
			}
		}},
		"success: an overflow diagnostic is kept once and moved to the winner": {run: func(t *testing.T, s *shim, stderr *bytes.Buffer) {
			s.fatal <- errors.New(pendingText)
			s.fail(errors.New(overflowText))
			if diff := gocmp.Diff(overflowText+"\n", stderr.String()); diff != "" {
				t.Errorf("stderr after a failure found Run's inbox full (-want +got):\n%s", diff)
			}
			s.mu.Lock()
			kept := make([]string, 0, len(s.losses))
			for _, err := range s.losses {
				kept = append(kept, stopTText(err))
			}
			s.mu.Unlock()
			if diff := gocmp.Diff([]string{overflowText}, kept); diff != "" {
				t.Errorf("failures kept before any claim (-want +got):\n%s", diff)
			}
			overflowMoved(t, s, stderr)
		}},
		"success: an overflow diagnostic found under mu is kept once and moved to the winner": {run: func(t *testing.T, s *shim, stderr *bytes.Buffer) {
			s.fatal <- errors.New(pendingText)
			s.mu.Lock()
			warn := s.failLocked(errors.New(overflowText))
			kept := make([]string, 0, len(s.losses))
			for _, err := range s.losses {
				kept = append(kept, stopTText(err))
			}
			printed := stderr.String()
			s.mu.Unlock()
			if diff := gocmp.Diff([]string{overflowText}, kept); diff != "" {
				t.Errorf("failures kept under mu before any claim (-want +got):\n%s", diff)
			}
			if printed != "" {
				t.Errorf("stderr while mu is held is %q; want nothing written before the unlock", printed)
			}
			warn()
			if diff := gocmp.Diff(overflowText+"\n", stderr.String()); diff != "" {
				t.Errorf("stderr once the warning ran after the unlock (-want +got):\n%s", diff)
			}
			overflowMoved(t, s, stderr)
		}},
		"success: a drain-owned worker is not escalated by the stop": {run: func(t *testing.T, s *shim, _ *bytes.Buffer) {
			var closings atomic.Int32
			s.lifetime = context.WithValue(t.Context(), hooksKey{}, testHooks{livenessClosing: func(int) { closings.Add(1) }})
			w := stopTWorker(t, s, 4100003, "drained-generation")
			s.mu.Lock()
			s.current = w
			s.mu.Unlock()
			owned := func() bool {
				s.mu.Lock()
				defer s.mu.Unlock()
				return s.claimTerminationLocked(w, terminatorDrain)
			}()
			if !owned {
				t.Fatal("the drain's claim of an unclaimed worker failed")
			}
			d, _ := s.claimShutdown(signalWins)
			if diff := gocmp.Diff(stopTView{Kind: shutdownSignal, Cause: "SIGTERM", Worker: w.pid}, stopTViewOf(s, d)); diff != "" {
				t.Errorf("the decision capturing a drain-owned worker (-want +got):\n%s", diff)
			}
			// finished is closed once the stop returned, and panicked is what it panicked with; both are read as often
			// as needed.
			finished := make(chan struct{})
			var panicked any
			go func() {
				defer close(finished)
				panicked = stopTCall(s.finishStop)
			}()
			synctest.Wait()
			select {
			case <-finished:
				t.Errorf("the stop finished (panic: %v) before the drain's end of the worker it owns; want it waiting for that end", panicked)
				return
			default:
			}
			// The drain's end of the worker is reported; the stop's wait for it then ends.
			close(w.terminated)
			synctest.Wait()
			select {
			case <-finished:
				if panicked != nil {
					t.Errorf("the stop panicked: %v", panicked)
				}
			default:
				// A stop that waits for another event would hold the bubble for ever; it fails here and is let go.
				t.Error("the stop still waits after the drain reported its end of the worker; want it finished")
				close(w.waited)
				close(w.exited)
				<-finished
			}
			if n := closings.Load(); n != 0 {
				t.Errorf("the stop closed the drain-owned worker's liveness %d times; want never", n)
			}
			if _, err := w.live.Write([]byte{0}); err != nil {
				t.Errorf("the drain-owned worker's liveness pipe after the stop: %v; want it still open", err)
			}
			if diff := gocmp.Diff([]string{"supervisor-stop-requested SIGTERM", "worker-stop-requested SIGTERM 4100003"}, stopTEvents(t, s)); diff != "" {
				t.Errorf("journal of the stop (-want +got):\n%s", diff)
			}
		}},
		"success: whoever sees the stop notice ended finds the decision": {run: func(t *testing.T, s *shim, _ *bytes.Buffer) {
			notice := s.preparation()
			// The cancellation itself reports what it found: the claimer's mu held, the stop set, and the decision with
			// its barriers made.
			var seen stopTAtCancel
			cancel := s.prepCancel
			s.prepCancel = func() {
				if !seen.Called {
					seen = stopTAtCancel{Called: true, Locked: !s.mu.TryLock()}
					if !seen.Locked {
						defer s.mu.Unlock()
					}
					d := s.shutdown
					seen.Stopped, seen.Decision = s.stopped, d != nil
					seen.Barriers = d != nil && stopTOpen(d.journaled) && stopTOpen(d.released)
				}
				cancel()
			}
			found := make(chan bool, 1)
			go func() {
				<-notice.Done()
				s.mu.Lock()
				defer s.mu.Unlock()
				found <- s.shutdown != nil
			}()
			p := stopTCall(func() {
				s.claimShutdown(signalWins)
				select {
				case <-notice.Done():
				default:
					t.Error("the stop notice had not ended when the winning claim returned")
				}
			})
			if diff := gocmp.Diff(stopTAtCancel{Called: true, Locked: true, Stopped: true, Decision: true, Barriers: true}, seen); diff != "" {
				t.Errorf("what the stop notice's cancellation found (-want +got):\n%s", diff)
			}
			// The notice ends on every path, so the reader above always finishes.
			s.cancelPreparation()
			if !<-found {
				t.Error("a reader that saw the stop notice ended found no decision")
			}
			if p != nil {
				panic(p)
			}
		}},
		"success: a stop that comes during the first one's completion returns only after it": {realTime: true, run: func(t *testing.T, _ *shim, _ *bytes.Buffer) {
			// The row runs in a helper process: a second stop that never returns would otherwise stay behind in the test
			// binary. The helper prints stopTJoinPassed only when every check of StopTJoinedStop held.
			home, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			env := gatewaytest.NewEnv(home, nil, nil, nil)
			cmd, err := env.HelperCommand(t, "stop-join")
			if err != nil {
				t.Fatal(err)
			}
			var output bytes.Buffer
			cmd.Stdout, cmd.Stderr = &output, &output
			err = env.RunFixtureWithin(cmd, 30*time.Second)
			// The launcher has joined the command's output copiers once it returns.
			if err != nil || !strings.Contains(output.String(), stopTJoinPassed) {
				t.Errorf("the joined-stop helper ended with %v; output:\n%s", err, output.String())
			}
		}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			row := func(t *testing.T) {
				var stderr bytes.Buffer
				s := startPathShim(t, func(*exec.Cmd) error { return errLaunchRefused }, &stderr)
				if p := stopTCall(func() { tc.run(t, s, &stderr) }); p != nil {
					t.Errorf("the row panicked: %v", p)
				}
			}
			if tc.realTime {
				row(t)
				return
			}
			synctest.Test(t, row)
		})
	}
}

// stopTJoinPassed is the line the joined-stop helper prints once every one of its checks held.
const stopTJoinPassed = "joined stop: every check held"

// stopTRealPoll evaluates cond in real time until it holds and reports whether it did. The bound is hang protection
// only: cond is evaluated once more after it passes, so that a pause of the test itself never fails a check.
func stopTRealPoll(cond func() bool) bool {
	deadline := time.Now().Add(stopTRealBound)
	for !cond() {
		if time.Now().After(deadline) {
			return cond()
		}
		time.Sleep(2 * time.Millisecond)
	}
	return true
}

// stopTGoroutineID returns the id of the calling goroutine, read from the first line of its own stack, which the runtime
// writes as "goroutine N [state]:".
func stopTGoroutineID() int64 {
	buf := make([]byte, 64)
	buf = buf[:runtime.Stack(buf, false)]
	field, _, _ := strings.Cut(strings.TrimPrefix(string(buf), "goroutine "), " ")
	id, err := strconv.ParseInt(field, 10, 64)
	if err != nil {
		return -1
	}
	return id
}

// stopTBlockedStates are the states of a goroutine dump's header in which a goroutine waits for another one: a channel
// operation, a select, a mutex, a condition, a wait group or a semaphore. Any other state, running and runnable
// included, is "not yet".
var stopTBlockedStates = []string{
	"chan receive", "chan send", "select", "sync.Mutex.Lock", "sync.RWMutex.Lock", "sync.RWMutex.RLock",
	"sync.Cond.Wait", "sync.WaitGroup.Wait", "semacquire",
}

// stopTWaiting reports whether the goroutine id is blocked in one of stopTBlockedStates. It finds the goroutine by its id
// alone, in the header "goroutine N [state, ...]:", and matches no frame or function name.
func stopTWaiting(id int64) bool {
	buf := make([]byte, 1<<16)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	prefix := "goroutine " + strconv.FormatInt(id, 10) + " ["
	for line := range strings.SplitSeq(string(buf), "\n") {
		rest, ok := strings.CutPrefix(line, prefix)
		if !ok {
			continue
		}
		state, _, _ := strings.Cut(rest, "]")
		state, _, _ = strings.Cut(state, ",")
		state = strings.TrimSuffix(strings.TrimSuffix(state, " (durable)"), " (scan)")
		return slices.Contains(stopTBlockedStates, state)
	}
	return false
}

// StopTJoinedStop is the body of the joined-stop helper process. A first stop captures a worker whose end a drain owns,
// writes its records, closes its decision's journaled and released barriers, and is then held at the worker's
// termination, the last hold of its completion: for a captured worker the completion ends by waiting for that worker's
// end, and nothing follows. Only then does a second stop start; its Joining hook says it is about to wait for the
// winner's completion, and its own goroutine, found by the id it took itself, must then be blocked. The test sets the
// flag "gate released" and only then lets the termination go. The verdict is taken on the return side: right after its
// call returns, the second caller reads the flag, and a false flag fails the row, wherever a correct join waits. A wrong
// join passes only if it sits in an unrelated transient wait at the instant of the check.
func StopTJoinedStop(t *testing.T) {
	var stderr bytes.Buffer
	s := startPathShim(t, func(*exec.Cmd) error { return errLaunchRefused }, &stderr)
	// Every Joining call is recorded with the id of the goroutine that made it, so a call the winner makes, or a second
	// call, cannot stand in for the one the second caller must make.
	var joinMu sync.Mutex
	var joiners []int64
	s.lifetime = context.WithValue(t.Context(), hooksKey{}, testHooks{joining: func() {
		id := stopTGoroutineID()
		joinMu.Lock()
		joiners = append(joiners, id)
		joinMu.Unlock()
	}})
	joinCalls := func() []int64 {
		joinMu.Lock()
		defer joinMu.Unlock()
		return slices.Clone(joiners)
	}
	const pid = 4100004
	w := stopTWorker(t, s, pid, "joined-generation")
	if p := stopTCall(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.current = w
		if !s.claimTerminationLocked(w, terminatorDrain) {
			t.Error("the drain's claim of an unclaimed worker failed")
		}
	}); p != nil {
		t.Errorf("the drain's claim panicked: %v", p)
		return
	}
	firstDone := make(chan any, 1)
	go func() { firstDone <- stopTCall(func() { s.stop("SIGTERM") }) }()
	// Every barrier of the winner's decision but its completion is closed first, observed on the barriers themselves.
	var d *shutdownDecision
	barriersClosed := func() bool {
		s.mu.Lock()
		d = s.shutdown
		s.mu.Unlock()
		return d != nil && stopTBarrierClosed(d.journaled) && stopTBarrierClosed(d.released)
	}
	if !stopTRealPoll(func() bool { return len(firstDone) > 0 || barriersClosed() }) || len(firstDone) > 0 {
		t.Errorf("the first stop returned (%d) or its decision's journaled and released barriers did not close while the worker's termination was held", len(firstDone))
		close(w.terminated)
		return
	}
	var released atomic.Bool
	type secondResult struct {
		releasedAtReturn bool
		panicked         any
	}
	secondID := make(chan int64, 1)
	secondDone := make(chan secondResult, 1)
	go func() {
		secondID <- stopTGoroutineID()
		p := stopTCall(func() { s.stop("SIGINT") })
		// The verdict on the return side: a correct join can never return before the gate was released.
		secondDone <- secondResult{releasedAtReturn: released.Load(), panicked: p}
	}()
	id := <-secondID
	// Hang protection only: the polls below end early once the second caller returned.
	if !stopTRealPoll(func() bool { return slices.Contains(joinCalls(), id) || len(secondDone) > 0 }) || !slices.Equal(joinCalls(), []int64{id}) {
		t.Errorf("Joining was called from goroutines %v (returned: %d); want exactly one call, from the second caller's goroutine %d", joinCalls(), len(secondDone), id)
	} else if !stopTRealPoll(func() bool { return len(secondDone) > 0 || stopTWaiting(id) }) && len(secondDone) == 0 {
		t.Errorf("the second stop's goroutine %d was never seen waiting after it reported that it joins", id)
	}
	released.Store(true)
	close(w.terminated)
	if !stopTRealPoll(func() bool { return len(firstDone) > 0 }) {
		t.Error("the first stop did not return once the worker's termination was let go")
	} else if p := <-firstDone; p != nil {
		t.Errorf("the first stop panicked: %v", p)
	}
	if !stopTRealPoll(func() bool { return len(secondDone) > 0 }) {
		t.Error("the second stop did not return once the worker's termination was let go")
	} else if got := <-secondDone; got.panicked != nil {
		t.Errorf("the second stop panicked: %v", got.panicked)
	} else if !got.releasedAtReturn {
		t.Error("the second stop returned before the winner's completion was let go; want it to join that completion")
	}
	if got := joinCalls(); !slices.Equal(got, []int64{id}) {
		t.Errorf("Joining was called from goroutines %v by the time both stops returned; want exactly one call, from the second caller's goroutine %d", got, id)
	}
	want := []string{"supervisor-stop-requested SIGTERM", "worker-stop-requested SIGTERM " + strconv.Itoa(pid)}
	if diff := gocmp.Diff(want, stopTEvents(t, s)); diff != "" {
		t.Errorf("journal after both stops (-want +got):\n%s", diff)
	}
	if !t.Failed() {
		fmt.Println(stopTJoinPassed)
	}
}
