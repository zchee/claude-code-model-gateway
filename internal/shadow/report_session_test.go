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

package shadow

import (
	"fmt"
	"slices"
	"testing"
)

// Targets of the session rows: the members backend, provider and model of a final record or a submission.
const (
	// The picker alias of the native Anthropic passthrough row: a selector, not a model.
	srepTNativeSelector = `"backend":"anthropic","provider":null,"model":"claude-anthropic"`
	// A Codex row's ID on the native Grok route, and on the proxy with a provider class other than Codex.
	srepTGrokCodexModel  = `"backend":"grok","provider":null,"model":"gpt-6.1-sol"`
	srepTOtherCodexModel = `"backend":"proxy","provider":"other","model":"gpt-6.1-sol"`
	srepTCodexNull       = `"backend":"proxy","provider":"codex","model":null`
	// A model the proxy lists under its Grok provider; it is in no static row.
	srepTListedOther = `"backend":"proxy","provider":"other","model":"grok-composer-2.5-fast"`
	srepTOtherNull   = `"backend":"proxy","provider":"other","model":null`
	// A local model in no static row.
	srepTLocalModel    = `"backend":"local","provider":null,"model":"some-local-model"`
	srepTLocalNull     = `"backend":"local","provider":null,"model":null`
	srepTAnthropicNull = `"backend":"anthropic","provider":null,"model":null`
	// Anthropic has no provider, so these routes are invalid whatever the model; claude-sonnet-4-5 is in no
	// static row.
	srepTAnthropicCodexNull    = `"backend":"anthropic","provider":"codex","model":null`
	srepTAnthropicCodexListing = `"backend":"anthropic","provider":"codex","model":"claude-sonnet-4-5"`
	// claude-muse-spark-1.3[1m] is the picker alias the static table gives the measured Muse row
	// muse-spark-1.3, which the proxy serves under a provider other than Codex.
	srepTAliasOnGrok  = `"backend":"grok","provider":null,"model":"claude-muse-spark-1.3[1m]"`
	srepTAliasOnOther = `"backend":"proxy","provider":"other","model":"claude-muse-spark-1.3[1m]"`

	// The client left before the head and before any submission.
	srepTEarlyAbort = `"status":null,"outcome":"client-abort","stopReason":null,"inputTokens":null,"outputTokens":null`

	// A sentry summary on the Grok messages route, enabled and keyed, with no event: the client left before
	// any admission.
	srepTGrokUnobserved = `{"key":"<key-a>","modelKey":"grok-4.7","route":"grok-messages","enabled":true,"trigger":null,"before":"absent","after":"absent","refused":false,"events":[]}`
	// The same summary after one admission on worker-a at order 14 that found the state absent and forwarded
	// the request.
	srepTGrokObserved = `{"key":"<key-a>","modelKey":"grok-4.7","route":"grok-messages","enabled":true,"trigger":1000,"before":"absent","after":"absent","refused":false,"events":[` +
		`{"order":14,"worker":"<worker-a>","key":"<key-a>","modelKey":"grok-4.7","route":"grok-messages","enabled":true,"event":"admission","u":null,"completed":false,"trigger":1000,"before":"absent","after":"absent","refused":false}]}`
)

// srepTCountLog is one run of supervisor sup over exactly 72 hours: the head with its Anthropic request in
// session-01 and its Codex request and compaction both in session-02, the scenario, and the tail that stops
// worker from order on. Every head request has a confirmed first submission with a usable target, so the head
// alone proves two sessions with three requests; the scenario completes one request more.
func srepTCountLog(scenario []srepTRecord, worker string, order int) string {
	return srepTLog("<run>", slices.Concat(srepTHead("<sup>", "<session-01>", "<session-02>", "<session-02>"), scenario,
		srepTTail("<sup>", worker, srepTDay3, srepTDay4, order, 4, 12+len(scenario)))...)
}

// srepTCandidate is the final record of request extra in session-03, a session no other request of the run
// has, with finish as its own target.
func srepTCandidate(finish, result, trace, deliveries, submissions string) srepTRecord {
	return srepTRecord{"<sup>", srepTMid, "request", srepTMembers("<extra>", "<session-03>", finish, "ordinary", result, trace, deliveries, submissions)}
}

// srepTSubmitted is request extra delivered to worker-a at order 13 and submitted there as first to target at
// order 14, with the sentry disabled; the shape of the frozen ok row.
func srepTSubmitted(finish, target string) string {
	return srepTCountLog([]srepTRecord{
		srepTOpen("<sup>", srepTMid, "<extra>", 12),
		srepTCandidate(finish, srepTOK, srepTOff, srepTDel("<worker-a>", 13), srepTSub("<worker-a>", 14, "first", target)),
	}, "<worker-a>", 15)
}

// srepTUnsubmitted is request extra delivered to worker-a at order 13 and left by its client before any
// submission, the shape of the frozen unsent Codex request, with the sentry summary trace; its sentry
// events take the orders from 14 on, and the tail follows them.
func srepTUnsubmitted(finish, trace string, events int) string {
	return srepTCountLog([]srepTRecord{
		srepTOpen("<sup>", srepTMid, "<extra>", 12),
		srepTCandidate(finish, srepTEarlyAbort, trace, srepTDel("<worker-a>", 13), ""),
	}, "<worker-a>", 14+events)
}

// srepTTwoLegs is request extra delivered to worker-a and submitted there as first to first, then, after
// worker-a's requested restart and exit, delivered to worker-b and resent there to second; its own target is
// finish. Orders as in the frozen redelivery after a submission.
func srepTTwoLegs(finish, first, second string) string {
	return srepTCountLog([]srepTRecord{
		srepTLife("<sup>", srepTMid, "worker-start", "<worker-b>", "", 12),
		srepTOpen("<sup>", srepTMid, "<extra>", 13),
		srepTLife("<sup>", srepTMid, "restart-request", "<worker-a>", "", 16),
		srepTLife("<sup>", srepTMid, "worker-exit", "<worker-a>", "requested", 17),
		srepTCandidate(finish, srepTOK, srepTOff, srepTDel("<worker-a>", 14)+","+srepTDel("<worker-b>", 18),
			srepTSub("<worker-a>", 15, "first", first)+","+srepTSub("<worker-b>", 19, "relay-resend", second)),
	}, "<worker-b>", 20)
}

// TestReportSessionEvidence pins which completed requests prove their session for the PASS line. The base of
// every row is two sessions and three requests, and every row adds one request alone in a third session, so a
// row prints sessions=3 when that request proves its session and sessions=2 when it does not, and requests=4
// either way. A reader that counts requests, or that is off by one, prints neither.
func TestReportSessionEvidence(t *testing.T) {
	// codexOnly moves the head's Codex request to another proxy provider, so that the row's own submission is
	// the only one to Codex.
	codexOnly := func(log string) string {
		log = srepTEdit(t, log, 1, `"id":"<id-02>","session":"<session-02>","agent":null,`+srepTCodex, `"id":"<id-02>","session":"<session-02>","agent":null,`+srepTOther)
		return srepTEdit(t, log, 1, srepTSub("<worker-a>", 8, "first", srepTCodex), srepTSub("<worker-a>", 8, "first", srepTOther))
	}

	tests := map[string]struct {
		log      string
		sessions int
		// uncovered, when set, is the row's evidence after codexOnly; it must fail coverage. covered is the
		// same evidence with the row's submission naming a recognized Codex model; it must pass, which shows
		// that uncovered fails for its model alone.
		uncovered, covered string
	}{
		// The native passthrough selector names no model, in the finish and in the only submission. A reader
		// that takes any non-null model on a valid route as proof, or that treats the selector as a
		// listing-only model, counts it.
		"success: native selector in the finish and the only submission does not count": {
			log:      srepTSubmitted(srepTNativeSelector, srepTNativeSelector),
			sessions: 2,
		},
		// The control for the next two rows: two legs that both submit the native selector. A reader that
		// takes a resend or a second delivery as proof counts it.
		"success: native selector on both legs does not count": {
			log:      srepTTwoLegs(srepTNativeSelector, srepTNativeSelector, srepTNativeSelector),
			sessions: 2,
		},
		// The second leg's submission names a model in no static row on the Anthropic route, which is usable;
		// the first leg and the finish keep the native selector. A reader that checks only the first
		// submission, or that lets an unusable leg veto the request, misses it.
		"success: a usable second leg counts beside a native selector": {
			log:      srepTTwoLegs(srepTNativeSelector, srepTNativeSelector, srepTAnthropic),
			sessions: 3,
		},
		// The mirror: the usable submission is the first and the native selector the second. A reader that
		// checks only the last submission, or that lets a later unusable leg veto an earlier proof, misses it.
		"success: a usable first leg counts beside a native selector": {
			log:      srepTTwoLegs(srepTNativeSelector, srepTAnthropic, srepTNativeSelector),
			sessions: 3,
		},
		// The finish names the static Codex row gpt-6.1-sol on the native Grok route, which does not serve
		// it; no submission and the sentry disabled. A reader that checks the route and the model apart, or
		// that accepts any model it recognizes, counts it.
		"success: a Codex row on the Grok route does not count": {
			log:      srepTUnsubmitted(srepTGrokCodexModel, srepTOff, 0),
			sessions: 2,
		},
		// The same finish on the route the row serves. A reader that needs a submission or a sentry event
		// and ignores the finish misses it.
		"success: a Codex row on its own route counts from the finish": {
			log:      srepTUnsubmitted(srepTCodex, srepTOff, 0),
			sessions: 3,
		},
		// The previous finish with only its provider changed to other: the proxy transport agrees with the
		// Codex row, its provider class does not. A reader that compares only the serving transport counts
		// it.
		"success: a Codex row under another proxy provider does not count": {
			log:      srepTUnsubmitted(srepTOtherCodexModel, srepTOff, 0),
			sessions: 2,
		},
		// The finish of the Codex row on its own route with its model null and nothing else. A reader that
		// takes a valid route alone, or a null model in the finish, as proof counts it.
		"success: a finish with a null model does not count": {
			log:      srepTUnsubmitted(srepTCodexNull, srepTOff, 0),
			sessions: 2,
		},
		// A submission to a model the proxy lists under another provider but no static row names, with the
		// sentry disabled and a finish whose model is null. A reader that needs the model in the static
		// table, or a sentry event, misses it.
		"success: a listing-only model on another proxy provider counts": {
			log:      srepTSubmitted(srepTOtherNull, srepTListedOther),
			sessions: 3,
		},
		// A Codex submission with a null model on a valid route proves the session, with the sentry disabled
		// and a finish whose model is null. It gives no Codex model coverage: the same request as the only
		// Codex submission fails coverage, and passes once that submission names gpt-6.1-sol. A reader that
		// needs a non-null submitted model misses the session; one that lets the session proof grant
		// coverage passes uncovered.
		"success: a Codex submission with a null model counts without coverage": {
			log:       srepTSubmitted(srepTCodexNull, srepTCodexNull),
			sessions:  3,
			uncovered: codexOnly(srepTSubmitted(srepTCodexNull, srepTCodexNull)),
			covered:   codexOnly(srepTSubmitted(srepTCodexNull, srepTCodex)),
		},
		// A local submission to a model in no static row, with a finish whose model is null. A reader that
		// knows only the proxy and native routes, or only static models, misses it.
		"success: a local model in no static row counts": {
			log:      srepTSubmitted(srepTLocalNull, srepTLocalModel),
			sessions: 3,
		},
		// The only submission pairs the Anthropic backend with the Codex provider, an invalid route; its
		// model is null, and so is the finish's. A reader that checks the route only when the model is
		// non-null, or that accepts any provider beside a known backend, counts it.
		"success: an invalid route with a null model does not count": {
			log:      srepTSubmitted(srepTAnthropicNull, srepTAnthropicCodexNull),
			sessions: 2,
		},
		// The previous row with only the submitted model changed to claude-sonnet-4-5, which is in no static
		// row. A reader that accepts a listing-only model before it validates the route counts it.
		"success: an invalid route with a listing-only model does not count": {
			log:      srepTSubmitted(srepTAnthropicNull, srepTAnthropicCodexListing),
			sessions: 2,
		},
		// The control: the same listing-only model on the valid Anthropic route, only the provider changed
		// back to null. A reader that refuses listing-only models on the native route misses it, which shows
		// that the previous row fails for its route alone.
		"success: a listing-only model on the Anthropic route counts": {
			log:      srepTSubmitted(srepTAnthropicNull, srepTAnthropic),
			sessions: 3,
		},
		// The finish names claude-muse-spark-1.3[1m], the explicit picker alias of the measured Muse row
		// muse-spark-1.3, on the native Grok route. That row is served by the proxy under a provider other
		// than Codex, so the Grok route contradicts it. No submission and the sentry disabled. A reader that
		// looks static rows up by ID only, and takes every other alias for a listing-only model, counts it.
		"success: a Muse row's alias on the Grok route does not count": {
			log:      srepTUnsubmitted(srepTAliasOnGrok, srepTOff, 0),
			sessions: 2,
		},
		// The same alias on the route its row serves. A reader that treats every claude- spelling as a
		// native selector, or that refuses aliases, misses it.
		"success: a Muse row's alias on its own route counts": {
			log:      srepTUnsubmitted(srepTAliasOnOther, srepTOff, 0),
			sessions: 3,
		},
		// The Codex row on the Grok route again, with an enabled, keyed sentry summary on the Grok messages
		// route and no sentry event: the sentry was ready but observed nothing. A reader that takes the
		// enabled flag or a non-null key for an observation counts it.
		"success: an enabled sentry without an event does not count": {
			log:      srepTUnsubmitted(srepTGrokCodexModel, srepTGrokUnobserved, 0),
			sessions: 2,
		},
		// The previous row with the sentry's admission of the request on worker-a, on the Grok messages route
		// the finish's backend uses. The bad finish supplies no proof and vetoes nothing. A reader that
		// ignores the sentry, or that lets a contradicting finish veto it, misses it.
		"success: a sentry observation counts despite a contradicting finish": {
			log:      srepTUnsubmitted(srepTGrokCodexModel, srepTGrokObserved, 1),
			sessions: 3,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			srepTRun(t, tt.log, []srepTOutcome{srepTPassed(fmt.Sprintf("shadow report: PASS sessions=%d requests=4\n", tt.sessions))})
			if tt.uncovered == "" {
				return
			}
			t.Run("coverage", func(t *testing.T) {
				srepTRun(t, tt.uncovered, []srepTOutcome{srepTFailed("shadow report: FAIL coverage\n")})
			})
			t.Run("control", func(t *testing.T) {
				srepTRun(t, tt.covered, []srepTOutcome{srepTPassed(fmt.Sprintf("shadow report: PASS sessions=%d requests=4\n", tt.sessions))})
			})
		})
	}
}
