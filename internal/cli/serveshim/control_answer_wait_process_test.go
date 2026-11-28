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
	"net/http"
	"path/filepath"
	"sync"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// TestControlStopWaitsForItsAnswer checks that a supervisor stopped on the control route keeps its listener until the
// winning stop's answer was written or failed: with the answer's report held, the stop's completion has reached its
// wait for the answer, the listener still answers a new connection's identity request and Run has not returned; once
// the report is let go, Run returns nil. No worker was started, so the journal holds only the supervisor's stop. The
// supervisor runs in a hooked helper process, so that one which never ends its wait is ended by the helper's launcher;
// the report timer is held until the stop's claim was observed, so that the report deadline decides nothing.
func TestControlStopWaitsForItsAnswer(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: a control-stopped supervisor keeps its listener until the stop's answer was reported": {func(t *testing.T) {
			h := stopTStartHelper(t, stopTHelperOptions{hooks: map[string]string{
				"Launching": stopTHoldFirst, "StopAnswered": stopTHoldFirst, "AwaitingAnswer": stopTReport, "ReportExpiring": stopTHoldEvery,
			}})
			// The stop's own request ends before the helper is let go.
			var requests sync.WaitGroup
			t.Cleanup(requests.Wait)
			if !h.awaitReady(t) || !h.awaitHook(t, "Launching") {
				return
			}
			type stopAnswer struct {
				Status int
				Body   string
				Err    string
			}
			reply := make(chan stopAnswer, 1)
			requests.Go(func() {
				resp, body, err := ctlTExchangeErr(t.Context(), h.public, http.MethodPost, ctlTStopRequest(h.public, h.token))
				if err != nil {
					reply <- stopAnswer{Err: err.Error()}
					return
				}
				reply <- stopAnswer{Status: resp.StatusCode, Body: string(body)}
			})
			if !h.awaitHook(t, "StopAnswered") {
				return
			}
			// The control claim has been made: the report deadline can decide nothing any more, and the launch that was
			// under way when the stop came starts nothing.
			h.release(t, "ReportExpiring")
			h.release(t, "Launching")
			if !h.awaitHook(t, "AwaitingAnswer") {
				return
			}
			nonce := ctlTNonce(t)
			if resp, body := ctlTIdentity(t, h.public, nonce); resp.StatusCode != http.StatusOK {
				t.Errorf("identity request on a new connection while the answer is awaited: status %d, body %q; want 200", resp.StatusCode, body)
			}
			if stopTExists(filepath.Join(h.home, stopTResultFile)) || stopTClosed(h.finished) {
				t.Error("Run returned before the winning stop's answer was reported")
			}
			h.release(t, "StopAnswered")
			if got, ok := stopTAwait(t, (<-chan stopAnswer)(reply), stopTBound, "the stop's answer"); ok {
				if diff := gocmp.Diff(stopAnswer{Status: http.StatusAccepted, Body: `{"ok":true,"stopping":true}`}, got); diff != "" {
					t.Errorf("answer to the stop (-want +got):\n%s", diff)
				}
			}
			result, ok := h.finish(t)
			if !ok {
				return
			}
			if result != "nil" {
				t.Errorf("Run returned %s; want nil; stderr: %s", result, h.stderr())
			}
			if diff := gocmp.Diff([]string{"supervisor-stop-requested control-stop", "supervisor-exit 0"}, stopTStopEvents(t, h.state)); diff != "" {
				t.Errorf("stop sequence of the journal (-want +got):\n%s", diff)
			}
			if n := stopTCount(t, h.state, "worker-started", 0); n != 0 {
				t.Errorf("the journal holds %d worker start records; want none", n)
			}
		}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			tc.run(t)
		})
	}
}
