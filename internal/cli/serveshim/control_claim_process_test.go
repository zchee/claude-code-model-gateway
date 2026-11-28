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
	"errors"
	"os/exec"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

// ctlTDecision returns the decision in force, read under mu.
func ctlTDecision(s *shim) *shutdownDecision {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.shutdown
}

// ctlTAcknowledged returns the decision's acknowledgment barrier, read under mu.
func ctlTAcknowledged(s *shim, d *shutdownDecision) chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return d.acknowledged
}

// TestControlClaimWakesRunOnce checks the control stop's claim in virtual time: a winning claim wakes Run exactly once,
// a repeated claim sends no second wake, and the winner makes the barrier Run waits on for the stop's answer; a claim
// after another winner neither wakes Run nor makes a barrier, and an acknowledgment then changes nothing and reports
// no answer; a repeated acknowledgment reports the answer and closes the barrier once; Run's conclusion does not tear
// the listener down while the barrier is open, however long that takes, and does so as soon as the barrier closes;
// and a listener result the wait already consumed, or a worker failure Run took, after a control winner is kept and
// printed once without a second receive and without changing the winner.
func TestControlClaimWakesRunOnce(t *testing.T) {
	const (
		listenerText = "model-gateway: the public listener stopped: accept failed"
		fatalText    = "model-gateway: the shim worker reported port 1 instead of its reserved port 2"
	)
	tests := map[string]struct {
		run func(t *testing.T, s *shim, stderr *bytes.Buffer, answered *atomic.Int32)
	}{
		"success: a winning control claim wakes Run exactly once and makes its acknowledgment barrier": {func(t *testing.T, s *shim, _ *bytes.Buffer, _ *atomic.Int32) {
			s.requestStop()
			if n := len(s.stopRequests); n != 1 {
				t.Fatalf("wakes waiting for Run after a winning control claim: %d; want exactly one", n)
			}
			d := ctlTDecision(s)
			if d == nil {
				t.Fatal("the winning control claim left no decision")
			}
			if diff := gocmp.Diff(stopTView{Kind: shutdownControl, Cause: "control-stop"}, stopTViewOf(s, d)); diff != "" {
				t.Errorf("the control decision (-want +got):\n%s", diff)
			}
			ack := ctlTAcknowledged(s, d)
			if !stopTOpen(ack) {
				t.Error("the control decision's acknowledgment barrier is not made and open")
			}
			// Run took the wake; a repeated claim, which loses, sends none in its place.
			<-s.stopRequests
			s.requestStop()
			if n := len(s.stopRequests); n != 0 {
				t.Errorf("wakes waiting for Run after Run took the first one and the claim was repeated: %d; want none", n)
			}
			if got := ctlTDecision(s); got != d || ctlTAcknowledged(s, d) != ack || !stopTOpen(ack) {
				t.Error("a repeated control claim replaced the decision or its acknowledgment barrier; want both unchanged and the barrier open")
			}
		}},
		"success: a control claim after another winner neither wakes Run nor creates a barrier": {func(t *testing.T, s *shim, _ *bytes.Buffer, answered *atomic.Int32) {
			d, _ := s.claimShutdown(selection{kind: shutdownSignal, cause: "SIGTERM"})
			s.requestStop()
			if n := len(s.stopRequests); n != 0 {
				t.Errorf("wakes waiting for Run after a losing control claim: %d; want none", n)
			}
			for range 2 {
				s.acknowledgeStop()
				if diff := gocmp.Diff(stopTView{Kind: shutdownSignal, Cause: "SIGTERM"}, stopTViewOf(s, d)); diff != "" {
					t.Errorf("the signal decision after an acknowledgment (-want +got):\n%s", diff)
				}
				if ack := ctlTAcknowledged(s, d); ack != nil {
					t.Error("the signal decision carries an acknowledgment barrier; want none for a winner that is not a control stop")
				}
			}
			if n := answered.Load(); n != 0 {
				t.Errorf("StopAnswered ran %d times for acknowledgments of a stop another cause won; want never", n)
			}
		}},
		"success: a repeated acknowledgment closes the barrier once": {func(t *testing.T, s *shim, _ *bytes.Buffer, answered *atomic.Int32) {
			s.requestStop()
			d := ctlTDecision(s)
			if d == nil {
				t.Fatal("the winning control claim left no decision")
			}
			s.acknowledgeStop()
			s.acknowledgeStop()
			ack := ctlTAcknowledged(s, d)
			if ack == nil || stopTOpen(ack) {
				t.Error("the acknowledgment barrier is not closed after two acknowledgments")
			}
			if n := answered.Load(); n != 1 {
				t.Errorf("StopAnswered ran %d times for two acknowledgments of the winning control stop; want once", n)
			}
		}},
		"success: Run tears the listener down only after the answer": {func(t *testing.T, s *shim, _ *bytes.Buffer, _ *atomic.Int32) {
			s.requestStop()
			d := ctlTDecision(s)
			if d == nil {
				t.Fatal("the winning control claim left no decision")
			}
			ack := ctlTAcknowledged(s, d)
			served := make(chan error, 1)
			served <- nil
			var stops atomic.Int32
			concluded := make(chan any, 1)
			go func() {
				concluded <- stopTCall(func() {
					if err := s.conclude(selection{kind: shutdownControl, cause: controlStopCause}, served, func() { stops.Add(1) }); err != nil {
						t.Errorf("conclude returned %v; want nil for a control stop", err)
					}
				})
			}()
			// Every goroutine of the bubble is now blocked: the conclusion waits for the answer, which nothing reports.
			synctest.Wait()
			if n := stops.Load(); n != 0 {
				t.Errorf("stopServe ran %d times while the winning control stop's answer was not reported; want none", n)
			}
			// Virtual time passes far beyond the five seconds the dispatcher bounds the answer by, with the answer still
			// not reported: a conclusion that waits for a timer of its own instead of the answer tears down here.
			time.Sleep(time.Hour)
			if n := stops.Load(); n != 0 {
				t.Errorf("stopServe ran %d times an hour after the conclusion began, the answer still not reported; want none", n)
			}
			if ack == nil {
				t.Fatal("the control decision has no acknowledgment barrier to close")
			}
			close(ack)
			// No time passes from here on: the conclusion must end on the barrier alone.
			synctest.Wait()
			select {
			case p := <-concluded:
				if p != nil {
					t.Errorf("conclude panicked: %v", p)
				}
			default:
				t.Error("conclude has not returned once the answer was reported, without any more time passing; want it to end on the barrier")
				select {
				case <-concluded:
				case <-time.After(24 * time.Hour):
				}
			}
			if n := stops.Load(); n != 1 {
				t.Errorf("stopServe ran %d times once the answer was reported; want once", n)
			}
		}},
		"success: an already-consumed listener result after a control winner is kept and printed once": {func(t *testing.T, s *shim, stderr *bytes.Buffer, _ *atomic.Int32) {
			s.requestStop()
			s.acknowledgeStop()
			served := make(chan error, 1)
			sentinel := errors.New("a result the wait never received")
			served <- sentinel
			if err := s.conclude(selection{kind: shutdownListener, err: errors.New(listenerText), listenerRead: true}, served, func() {}); err != nil {
				t.Errorf("conclude returned %v; want nil, the control stop's", err)
			}
			if diff := gocmp.Diff(listenerText+"\n", stderr.String()); diff != "" {
				t.Errorf("stderr (-want +got):\n%s", diff)
			}
			if len(served) != 1 || <-served != sentinel { //nolint:errorlint // The sentinel itself must still be there.
				t.Error("conclude received the listener's result again although the wait had consumed it")
			}
			if d := ctlTDecision(s); d == nil {
				t.Error("conclude left no decision")
			} else {
				want := stopTView{Kind: shutdownControl, Cause: "control-stop", ListenerRead: true, ListenerErr: listenerText, Losses: []string{listenerText}}
				if diff := gocmp.Diff(want, stopTViewOf(s, d)); diff != "" {
					t.Errorf("the control decision after the consumed listener failure (-want +got):\n%s", diff)
				}
			}
		}},
		"success: a worker failure Run took after a control winner is kept and printed once": {func(t *testing.T, s *shim, stderr *bytes.Buffer, _ *atomic.Int32) {
			s.requestStop()
			s.acknowledgeStop()
			served := make(chan error, 1)
			served <- nil
			var stops atomic.Int32
			if err := s.conclude(selection{kind: shutdownFatal, err: errors.New(fatalText)}, served, func() { stops.Add(1) }); err != nil {
				t.Errorf("conclude returned %v; want nil, the control stop's", err)
			}
			if diff := gocmp.Diff(fatalText+"\n", stderr.String()); diff != "" {
				t.Errorf("stderr (-want +got):\n%s", diff)
			}
			if n := stops.Load(); n != 1 || len(served) != 0 {
				t.Errorf("stopServe ran %d times and %d listener results are left unreceived; want once and none", n, len(served))
			}
			if d := ctlTDecision(s); d == nil {
				t.Error("conclude left no decision")
			} else {
				want := stopTView{Kind: shutdownControl, Cause: "control-stop", ListenerRead: true, Losses: []string{fatalText}}
				if diff := gocmp.Diff(want, stopTViewOf(s, d)); diff != "" {
					t.Errorf("the control decision after the losing worker failure (-want +got):\n%s", diff)
				}
			}
		}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var stderr bytes.Buffer
				var answered atomic.Int32
				s := startPathShim(t, func(*exec.Cmd) error { return errLaunchRefused }, &stderr)
				s.lifetime = context.WithValue(t.Context(), hooksKey{}, testHooks{stopAnswered: func() { answered.Add(1) }})
				// Made as Run makes it.
				s.stopRequests = make(chan struct{}, 1)
				if p := stopTCall(func() { tc.run(t, s, &stderr, &answered) }); p != nil {
					t.Errorf("the row panicked: %v", p)
				}
			})
		})
	}
}
