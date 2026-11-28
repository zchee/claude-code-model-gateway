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

//go:build process && linux

package serveshim_test

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

// stopTFailListener makes the public listener on the given address fail as a real listener failure does. Linux offers
// one; elsewhere it is nil and the hooked supervisor refuses the request.
var stopTFailListener = ownedFailListener

// stopTNextOrdered is stopTNextCounting for an ordering child.
func stopTNextOrdered(t *testing.T, ch <-chan *fixtureChild, done <-chan struct{}) *fixtureChild {
	t.Helper()
	timer := time.NewTimer(stopTBound)
	defer timer.Stop()
	var c *fixtureChild
	select {
	case c = <-ch:
	case <-done:
	case <-timer.C:
	}
	if c == nil {
		select {
		case c = <-ch:
		default:
			t.Errorf("test infrastructure: no worker greeted the test within %v", stopTBound)
		}
	}
	return c
}

// ctlTAwaitListenerFailure waits until the hooked supervisor's serving loop has returned and fails the test unless
// what it returned is the accept failure ownedFailListener causes on public, not the end of an orderly close.
func ctlTAwaitListenerFailure(t *testing.T, h *stopTHelper) bool {
	t.Helper()
	if !h.awaitHook(t, "ServeEnded") {
		return false
	}
	got := h.calls("ServeEnded")
	if diff := gocmp.Diff([]string{ownedListenerFailureText(h.public)}, []string{"model-gateway: the public listener stopped: " + got[0]}); diff != "" || len(got) != 1 {
		t.Errorf("results of the serving loop %q; want exactly the accept failure (-want +got):\n%s", got, diff)
		return false
	}
	return true
}

// TestControlStopAgainstListenerFailure checks a control stop against a real failure of the public listener: one that
// comes during the stop's completion, and one that comes while Run is held before it waits for its reason to stop, so
// that the failure races the stop's wake for Run's selection. Either way the stop decides: the status is 0, the
// listener's failure is printed exactly once, and the stop records carry the cause "control-stop". The second row does
// not show that both reasons were ready when Run selected, nor which one it took: the result must be the same either
// way. In both rows the failure is the one the serving loop itself returned, observed before anything is let go. The
// supervisor runs in a hooked helper process, which makes its own listener fail on request; the report timer is held
// until the stop's claim was observed, and the lingering worker's escalation until the test released that worker.
func TestControlStopAgainstListenerFailure(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: a listener failure during the control stop is kept and printed once and the status is 0": {func(t *testing.T) {
			h := stopTStartHelper(t, stopTHelperOptions{child: stopTOrdered, env: map[string]string{orderLingerKey: "1"}, hooks: map[string]string{
				"ServeEnded": stopTReport, "ReportExpiring": stopTHoldEvery, "Escalating": stopTHoldEvery,
			}})
			if !h.awaitReady(t) {
				return
			}
			child := stopTNextOrdered(t, h.children.ordered, h.finished)
			if child == nil || !stopTAwaitStarted(t, h.state, child.pid, h.finished) {
				return
			}
			if status, body := ctlTStop(t, h.public, h.token); status != http.StatusAccepted {
				t.Fatalf("answer to the stop: status %d, body %q; want 202", status, body)
			}
			h.release(t, "ReportExpiring")
			if diff := gocmp.Diff("parent gone", child.farewell(t)); diff != "" {
				t.Fatalf("worker's view of the stop (-want +got):\n%s", diff)
			}
			if !h.request(t, "fail-listener "+h.public) || !ctlTAwaitListenerFailure(t, h) {
				return
			}
			ownedConfirmAlive(t, child)
			ownedRelease(t, child)
			h.release(t, "Escalating")
			result, ok := h.finish(t)
			if !ok {
				return
			}
			if result != "nil" {
				t.Errorf("supervisor stopped with %s; want nil for the control stop", result)
			}
			if diff := gocmp.Diff(ownedListenerFailureText(h.public)+"\n", h.stderr()); diff != "" {
				t.Errorf("stderr: want the listener failure printed once (-want +got):\n%s", diff)
			}
			want := []string{"supervisor-stop-requested control-stop", fmt.Sprintf("worker-stop-requested %d control-stop", child.pid), fmt.Sprintf("worker-exit %d", child.pid), "supervisor-exit 0"}
			if diff := gocmp.Diff(want, stopTStopEvents(t, h.state)); diff != "" {
				t.Errorf("stop sequence of the journal (-want +got):\n%s", diff)
			}
		}},
		"success: a control stop and a listener failure ready together give one result whichever Run takes": {func(t *testing.T) {
			h := stopTStartHelper(t, stopTHelperOptions{child: stopTOrdered, hooks: map[string]string{
				"Waiting": stopTHoldFirst, "ServeEnded": stopTReport, "ReportExpiring": stopTHoldEvery,
			}})
			if !h.awaitReady(t) {
				return
			}
			child := stopTNextOrdered(t, h.children.ordered, h.finished)
			if child == nil || !stopTAwaitStarted(t, h.state, child.pid, h.finished) || !h.awaitHook(t, "Waiting") {
				return
			}
			if status, body := ctlTStop(t, h.public, h.token); status != http.StatusAccepted {
				t.Fatalf("answer to the stop: status %d, body %q; want 202", status, body)
			}
			h.release(t, "ReportExpiring")
			// The listener fails while Run is still held before its wait; its result may or may not be ready by the
			// time Run selects, but the serving loop has returned it before Run is let go.
			if !h.request(t, "fail-listener "+h.public) || !ctlTAwaitListenerFailure(t, h) {
				return
			}
			h.release(t, "Waiting")
			result, ok := h.finish(t)
			if !ok {
				return
			}
			if result != "nil" {
				t.Errorf("supervisor stopped with %s; want nil for the control stop", result)
			}
			if diff := gocmp.Diff(ownedListenerFailureText(h.public)+"\n", h.stderr()); diff != "" {
				t.Errorf("stderr: want the listener failure printed once (-want +got):\n%s", diff)
			}
			want := []string{"supervisor-stop-requested control-stop", fmt.Sprintf("worker-stop-requested %d control-stop", child.pid), fmt.Sprintf("worker-exit %d", child.pid), "supervisor-exit 0"}
			if diff := gocmp.Diff(want, stopTStopEvents(t, h.state)); diff != "" {
				t.Errorf("stop sequence of the journal (-want +got):\n%s", diff)
			}
		}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			tc.run(t)
		})
	}
}
