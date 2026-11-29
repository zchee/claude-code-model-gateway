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
	"sync"
	"sync/atomic"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
)

// lwtTLateLookups is how many lookups for a waiting request may still be reported once the stop has inhibited further
// starts. The stop notification precedes that inhibition and ends every pause between attempts; only a lookup already
// under way, or one that follows a pause whose timer and the notification were ready together, can still be reported.
// A wait that the stop does not end keeps looking every 50 ms until its attempts are spent.
const lwtTLateLookups = 1

// lwtTAttempts is the largest number of delivery attempts, and so of lookups, the relay makes for a request no worker
// takes: a first attempt and eighty more.
const lwtTAttempts = 81

// TestStopEndsDeliveryWait checks that the stop ends the relay's wait for a worker. A request that waits for a first
// worker, which is started and serves but never reports, is answered with the retryable 503, without an X-Should-Retry
// field, once a stop wins, and the relay looks for a worker for it at most once more after the stop; so is an
// authenticated public drain that waits with no lease ever handed over. No worker took either request, so nothing is
// journaled as lost, and the serving worker received nothing.
//
// The stop is the end of Run's context, one of the stops that win the supervisor's decision, made from the relay's first
// lookup that found no eligible worker, without blocking it. The landed RelayLookup hook counts the lookups, and the
// landed StopInhibited hook tells the test that the stop is in effect. Elapsed time is only hang protection. Whether a
// pause already under way is cut short, or the stop is seen only at the next pause, is not observable here.
func TestStopEndsDeliveryWait(t *testing.T) {
	tests := map[string]struct {
		path string
		body string
	}{
		// Catches a pause between delivery attempts that the stop does not end, one that the stop ends only after
		// further lookups, a retryable answer that carries an X-Should-Retry field, and a retryable answer given
		// without any lookup for a worker.
		"success: an ordinary request waiting for a first worker is answered retryable at once when a stop wins": {
			path: "/v1/messages", body: `{"probe":"waiting"}`,
		},
		// Catches a public drain whose relay pauses without the stop-aware wait the ordinary relay has.
		"success: a public drain waiting with no lease ever handed over is answered retryable at once when a stop wins": {
			path: "/drain", body: "{}",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			// The counters are what the relay and the stop did, read once Run has returned; the hooks never block.
			var refused, eligible, late atomic.Int64
			var stopping, triggered atomic.Bool
			var stop atomic.Pointer[context.CancelFunc]
			var stopOnce sync.Once
			s, journal := lwtTStart(t, serveshim.Hooks{
				RelayLookup: func(found bool) {
					if stopping.Load() {
						late.Add(1)
					}
					if found {
						eligible.Add(1)
						return
					}
					refused.Add(1)
					if cancel := stop.Load(); cancel != nil {
						stopOnce.Do(func() {
							triggered.Store(true)
							(*cancel)()
						})
					}
				},
				StopInhibited: func() { stopping.Store(true) },
			})
			if !stopTReady(t, s) {
				t.FailNow()
			}
			// The first worker is started and serves, so a request delivered to it would be counted, but it never
			// reports, so no generation becomes eligible.
			first := lwtTNextChild(t, s)
			stop.Store(&s.cancel)
			waiting := lwtTSend(t, s, tc.path, tc.body, nil)
			a, ok := stopTAwait(t, waiting, lwtTAttemptWindow+stopTBound, "the answer to the waiting request")
			if !ok {
				t.FailNow()
			}
			if a.err != nil {
				t.Fatalf("the waiting request got no complete answer: %v; stderr: %s", a.err, s.stderr)
			}
			if diff := gocmp.Diff(lwtTRetryable, a.result); diff != "" {
				t.Errorf("answer to the waiting request after the stop (-want +got):\n%s", diff)
			}
			// The stop must have come from a lookup for the waiting request that found no worker, before the answer.
			if !triggered.Load() {
				t.Errorf("the request was answered %+v before any lookup for it found no worker, so no stop ended a waiting request", a.result)
			}
			// A supervisor that never refused a lookup was never stopped by the hook; this ends it for the cleanup.
			s.cancel()
			if _, ok := stopTAwait(t, (<-chan struct{})(s.done), 2*stopTBound, "the return of Run after its context ended"); !ok {
				return
			}
			if !stopping.Load() {
				t.Fatalf("test infrastructure: the supervisor returned without its stop inhibiting further starts; stderr: %s", s.stderr)
			}
			total, after := refused.Load()+eligible.Load(), late.Load()
			before := total - after
			if after > lwtTLateLookups {
				t.Errorf("the relay looked for a worker %d times after the stop was in effect, which came after %d lookups; want at most %d, as the stop ends the wait", after, before, lwtTLateLookups)
			} else if total >= lwtTAttempts {
				// Every attempt was made: the run is compatible with attempts that ran out on their own, and it decides
				// nothing about whether the stop ends the wait.
				t.Logf("inconclusive: the request made all %d of its lookups, %d before the stop was in effect and %d after", total, before, after)
			}
			if n := eligible.Load(); n != 0 {
				t.Errorf("the relay found an eligible worker %d times; want none", n)
			}
			data, err := journal.snapshot()
			if j, ok := lwtTParse(t, "after the supervisor returned,", data, err); ok && len(j.lost) != 0 {
				t.Errorf("the journal holds worker-request-lost records for a request no worker took: %v", j.lost)
			}
			// No request reached the serving worker: answered, taken, drains.
			if diff := gocmp.Diff("0 0 0", first.counts(t)); diff != "" {
				t.Errorf("requests the first worker received (-want +got):\n%s", diff)
			}
		})
	}
}
