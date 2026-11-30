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
	"errors"
	"fmt"
	"net"
	"strconv"
	"syscall"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// stopTDialPublic reports what a connection to the public address shows now. decided is true when the connection is
// accepted or refused, and accepted tells which. A connection that is reset is not decided: a loopback connect whose
// handshake completed while the listener was being closed can end in a reset, on Darwin and on Linux, so a reset proves
// neither that the listener still accepts nor that it is closed, and the caller dials again. Any other outcome fails
// the test.
func stopTDialPublic(t *testing.T, public string) (accepted, decided bool) {
	t.Helper()
	// The connect timeout is hang protection only; a loopback connect is accepted, refused or reset at once.
	dialer := net.Dialer{Timeout: stopTBound}
	conn, err := dialer.DialContext(t.Context(), "tcp4", public)
	switch {
	case err == nil:
		_ = conn.Close()
		return true, true
	case errors.Is(err, syscall.ECONNREFUSED):
		return false, true
	case errors.Is(err, syscall.ECONNRESET):
		return false, false
	}
	t.Fatalf("dial the public port %s: %v; want it accepted, refused or reset", public, err)
	return false, false
}

// TestExitObservationIsSeparateFromCleanup checks that a stop's wait for its worker ends once the worker's exit was
// observed, not once the supervisor finished cleaning up after it, and that an exit the supervisor has not observed yet
// is neither cleaned up nor taken as observed. The supervisor's escalation after its exit wait is recorded and held,
// so each row decides between two observed events, never on elapsed time: a stop that waits for the cleanup reaches its
// escalation while the cleanup is held, and a stop that takes an unobserved exit as observed closes the listener before
// it reaches its escalation. Each supervisor runs in a hooked helper process with its own copy of the fixture channel.
func TestExitObservationIsSeparateFromCleanup(t *testing.T) {
	want := func(pid int) []string {
		return []string{"supervisor-stop-requested fixture-shutdown", fmt.Sprintf("worker-stop-requested %d fixture-shutdown", pid), fmt.Sprintf("worker-exit %d", pid), "supervisor-exit 0"}
	}
	// decided polls until the public port refuses or the stop reached its escalation, and reports which came. Only an
	// actual refusal counts as refused; a reset dial is sampled again, and the escalation is read on every iteration,
	// a reset one included.
	decided := func(t *testing.T, h *stopTHelper) (refused, escalated, ok bool) {
		resets := 0
		ok = stopTPoll(t, stopTBound, "the public port's refusal or the stop's escalation", func() bool {
			accepted, sampled := stopTDialPublic(t, h.public)
			if !sampled {
				resets++
			}
			refused = sampled && !accepted
			escalated = len(h.calls("Escalating")) > 0
			return refused || escalated
		})
		if !ok {
			t.Errorf("the public port %s was neither refused nor did the stop reach its escalation; %d of the dials were reset, neither accepted nor refused", h.public, resets)
		}
		return refused, escalated, ok
	}
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: a stop's wait for its worker ends at the observation, not at the cleanup": {func(t *testing.T) {
			h := stopTStartHelper(t, stopTHelperOptions{child: stopTCounting, channel: true, hooks: map[string]string{
				"StopInhibited": stopTHoldFirst, "ExitObserved": stopTHoldFirst, "Escalating": stopTHoldEvery, "ReportExpiring": stopTHoldEvery,
			}})
			child := stopTHelperServing(t, h)
			// The stop is held before it acts; the worker exits meanwhile and its exit is observed, its cleanup held.
			h.shutdown()
			if !h.awaitHook(t, "StopInhibited") {
				return
			}
			child.tell(t, "crash")
			if !h.awaitCall(t, "ExitObserved", strconv.Itoa(child.pid)) {
				return
			}
			h.release(t, "StopInhibited")
			// With the exit observed before the stop acts and the cleanup held, the stop either closes the listener
			// or reaches its escalation.
			refused, escalated, ok := decided(t, h)
			if !ok {
				return
			}
			if !refused || escalated {
				t.Errorf("the stop reached its escalation (%t) with the worker's exit observed and its cleanup held, the listener closed %t; want the listener closed without an escalation", escalated, refused)
			}
			if n := stopTCount(t, h.state, "worker-exit", child.pid); n != 0 {
				t.Errorf("the journal holds %d exit records of worker %d while its cleanup is held; want none", n, child.pid)
			}
			h.release(t, "ExitObserved")
			h.release(t, "Escalating")
			if result, ok := h.finish(t); !ok {
				return
			} else if result != "nil" {
				t.Errorf("Run returned %s; want nil", result)
			}
			if diff := gocmp.Diff(want(child.pid), stopTStopEvents(t, h.state)); diff != "" {
				t.Errorf("stop sequence of the journal (-want +got):\n%s", diff)
			}
		}},
		"success: an exit not yet observed is neither cleaned up nor treated as observed": {func(t *testing.T) {
			// Only the first worker's wait is held, from its start on.
			h := stopTStartHelper(t, stopTHelperOptions{child: stopTCounting, channel: true, hooks: map[string]string{
				"ExitAwaiting": stopTHoldFirst, "Escalating": stopTHoldEvery, "ReportExpiring": stopTHoldEvery,
			}})
			child := stopTHelperServing(t, h)
			if !h.awaitCall(t, "ExitAwaiting", strconv.Itoa(child.pid)) {
				return
			}
			h.shutdown()
			// The worker has exited once its control connection ends; its Wait is still held.
			stopTFarewellAfter(t, child, "parent gone 0 1 0 0")
			child.exited(t)
			// The control connection carries a deadline: only a clean end of it is the child's departure.
			if err := child.lines.Err(); err != nil {
				t.Fatalf("the worker's control connection ended with %v; want its clean end at the worker's exit", err)
			}
			// The stop still waits for an exit it has not observed, until its escalation, which is held: at that
			// point the listener still accepts and no exit is recorded.
			refused, _, ok := decided(t, h)
			if !ok {
				return
			}
			// The listener must accept: a refusal fails at once, while a reset decides nothing and is dialled again.
			accepted, resets := false, 0
			if !refused && !stopTPoll(t, stopTBound, "an accepted or refused connection to the public port", func() bool {
				var sampled bool
				accepted, sampled = stopTDialPublic(t, h.public)
				if !sampled {
					resets++
				}
				return sampled
			}) {
				t.Errorf("no dial of the public port %s was accepted or refused; %d of them were reset", h.public, resets)
			} else if refused || !accepted {
				t.Errorf("the public port %s refuses connections while the stopped worker's exit is not observed; want the stop still waiting for it", h.public)
			}
			if n := stopTCount(t, h.state, "worker-exit", child.pid); n != 0 {
				t.Errorf("the journal holds %d exit records of worker %d before its exit was observed; want none", n, child.pid)
			}
			h.release(t, "ExitAwaiting")
			h.release(t, "Escalating")
			if result, ok := h.finish(t); !ok {
				return
			} else if result != "nil" {
				t.Errorf("Run returned %s; want nil", result)
			}
			if diff := gocmp.Diff(want(child.pid), stopTStopEvents(t, h.state)); diff != "" {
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
