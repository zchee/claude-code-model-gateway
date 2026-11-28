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
	"fmt"
	"net/http"
	"strconv"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// TestControlStopAgainstLosingFailures checks a control stop against the other reasons to stop. One that wins against
// a failure Run had already taken but not yet claimed: the failure is kept and printed once, it is not what Run
// returns, and the stop's records carry the cause "control-stop". One that comes after a signal already won, while
// the listener still serves: it is answered as accepted, reports no answer to Run, and the run follows the signal,
// whose cause alone the records carry. Both supervisors run in a hooked helper process, so that one which waits for
// an acknowledgment that never comes is ended by the helper's launcher; the report timer is held until the stop's
// claim was observed.
func TestControlStopAgainstLosingFailures(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: a worker failure Run took before the control claim is kept and printed once and the status is 0": {func(t *testing.T) {
			h := stopTStartHelper(t, stopTHelperOptions{child: stopTCounting, hooks: map[string]string{
				"Selected": stopTHoldFirst, "ReportExpiring": stopTHoldEvery,
			}})
			if !h.awaitReady(t) {
				return
			}
			child := stopTNextCounting(t, h.children.counting, h.finished)
			if child == nil {
				return
			}
			// Any port but the reserved one: the report is wrong by construction, and nothing listens there.
			other := child.port%65535 + 1
			child.command(t, "report "+strconv.Itoa(other), "reported")
			if !h.awaitHook(t, "Selected") {
				return
			}
			status, body := ctlTStop(t, h.public, h.token)
			if status != http.StatusAccepted {
				t.Errorf("answer to the stop: status %d, body %q; want 202", status, body)
			}
			// The control claim has been made: the report deadline can decide nothing any more.
			h.release(t, "ReportExpiring")
			h.release(t, "Selected")
			result, ok := h.finish(t)
			if !ok {
				return
			}
			if result != "nil" {
				t.Errorf("Run returned %s; want nil, the control stop's", result)
			}
			want := fmt.Sprintf("model-gateway: the shim worker reported port %d instead of its reserved port %d\n", other, child.port)
			if diff := gocmp.Diff(want, h.stderr()); diff != "" {
				t.Errorf("stderr (-want +got):\n%s", diff)
			}
			wantEvents := []string{"supervisor-stop-requested control-stop", fmt.Sprintf("worker-stop-requested %d control-stop", child.pid), fmt.Sprintf("worker-exit %d", child.pid), "supervisor-exit 0"}
			if diff := gocmp.Diff(wantEvents, stopTStopEvents(t, h.state)); diff != "" {
				t.Errorf("stop sequence of the journal (-want +got):\n%s", diff)
			}
		}},
		"success: a control stop after a signal won is answered and changes nothing": {func(t *testing.T) {
			h := stopTStartHelper(t, stopTHelperOptions{child: stopTCounting, channel: true, hooks: map[string]string{
				"StopInhibited": stopTHoldFirst, "StopAnswered": stopTReport, "ReportExpiring": stopTHoldEvery,
			}})
			if !h.awaitReady(t) {
				return
			}
			child := stopTNextCounting(t, h.children.counting, h.finished)
			if child == nil || !stopTAwaitStarted(t, h.state, child.pid, h.finished) {
				return
			}
			child.command(t, "serve", "serving")
			child.command(t, "report", "reported")
			// The fixture shutdown claims the stop first; its completion is held before its records, while the
			// listener still serves.
			h.shutdown()
			if !h.awaitHook(t, "StopInhibited") {
				return
			}
			h.release(t, "ReportExpiring")
			status, body := ctlTStop(t, h.public, h.token)
			if status != http.StatusAccepted || body != `{"ok":true,"stopping":true}` {
				t.Errorf("answer to the control stop after the signal won: status %d, body %q; want 202 with the stop's acknowledgment", status, body)
			}
			h.release(t, "StopInhibited")
			result, ok := h.finish(t)
			if !ok {
				return
			}
			if result != "nil" {
				t.Errorf("Run returned %s; want nil, the signal's", result)
			}
			if n := len(h.calls("StopAnswered")); n != 0 {
				t.Errorf("StopAnswered ran %d times for a control stop that lost to a signal; want never", n)
			}
			if got := h.stderr(); got != "" {
				t.Errorf("stderr %q; want nothing", got)
			}
			wantEvents := []string{"supervisor-stop-requested fixture-shutdown", fmt.Sprintf("worker-stop-requested %d fixture-shutdown", child.pid), fmt.Sprintf("worker-exit %d", child.pid), "supervisor-exit 0"}
			if diff := gocmp.Diff(wantEvents, stopTStopEvents(t, h.state)); diff != "" {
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
