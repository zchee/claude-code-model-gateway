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
	"strconv"
	"strings"
	"testing"
)

// srepTTwoWorker is the hand-written evidence of one request whose first leg ran on one worker and model key
// and whose second leg ran on another. Every line, seq and order is typed here; only the bracketed
// identifiers are expanded. One session over exactly 72 hours.
//
// Two workers run at once. An earlier request leaves the session high on the first worker under the model
// key gpt-5.6-luna, and another leaves it high on the second worker under gpt-6-astra. The request
// under test is admitted on the first worker under gpt-6.1-sol, submitted there as first, and observes a
// positive usage below the trigger; the first worker is stopped on request and exits without a finish;
// the request is delivered to the second worker, whose admission under gpt-6-astra fires and refuses.
// The final record keeps the first worker's submission and the events of both legs, while its summary
// fields describe the second leg.
const srepTTwoWorker = `{"v":1,"run":"<run>","supervisor":"<sup>","seq":1,"time":"2026-11-01T00:00:00Z","kind":"lifecycle","event":"run-open","worker":null,"cause":null,"order":1}
{"v":1,"run":"<run>","supervisor":"<sup>","seq":2,"time":"2026-11-01T00:00:01Z","kind":"lifecycle","event":"worker-start","worker":"<worker-a>","cause":null,"order":2}
{"v":1,"run":"<run>","supervisor":"<sup>","seq":3,"time":"2026-11-01T00:00:02Z","kind":"lifecycle","event":"worker-start","worker":"<worker-b>","cause":null,"order":3}
{"v":1,"run":"<run>","supervisor":"<sup>","seq":4,"time":"2026-11-01T00:00:03Z","kind":"lifecycle","event":"request-open","worker":null,"cause":null,"order":4,"id":"<id-01>"}
{"v":1,"run":"<run>","supervisor":"<sup>","seq":5,"time":"2026-11-01T00:00:04Z","kind":"request","id":"<id-01>","session":"<session-01>","agent":null,"backend":"anthropic","provider":null,"model":"claude-sonnet-4-5","phase":"ordinary","status":200,"outcome":"ok","stopReason":"end_turn","inputTokens":12,"outputTokens":3,"compaction":null,"sentry":{"key":null,"modelKey":null,"route":"other","enabled":false,"trigger":null,"before":"absent","after":"absent","refused":false,"events":[]},"deliveries":[{"worker":"<worker-a>","order":5}],"submissions":[{"worker":"<worker-a>","order":6,"cause":"first","backend":"anthropic","provider":null,"model":"claude-sonnet-4-5"}]}
{"v":1,"run":"<run>","supervisor":"<sup>","seq":6,"time":"2026-11-01T00:00:05Z","kind":"lifecycle","event":"request-open","worker":null,"cause":null,"order":7,"id":"<id-03>"}
{"v":1,"run":"<run>","supervisor":"<sup>","seq":7,"time":"2026-11-01T00:00:06Z","kind":"request","id":"<id-03>","session":"<session-01>","agent":null,"backend":"grok","provider":null,"model":"grok-4.7","phase":"compaction","status":200,"outcome":"ok","stopReason":"end_turn","inputTokens":12,"outputTokens":3,"compaction":"completed","sentry":{"key":null,"modelKey":null,"route":"other","enabled":false,"trigger":null,"before":"absent","after":"absent","refused":false,"events":[]},"deliveries":[{"worker":"<worker-a>","order":8}],"submissions":[{"worker":"<worker-a>","order":9,"cause":"first","backend":"grok","provider":null,"model":"grok-4.7"}]}
{"v":1,"run":"<run>","supervisor":"<sup>","seq":8,"time":"2026-11-02T00:00:00Z","kind":"lifecycle","event":"request-open","worker":null,"cause":null,"order":10,"id":"<seed-a>"}
{"v":1,"run":"<run>","supervisor":"<sup>","seq":9,"time":"2026-11-02T00:00:00Z","kind":"request","id":"<seed-a>","session":"<session-01>","agent":null,"backend":"proxy","provider":"codex","model":"gpt-5.6-luna","phase":"ordinary","status":200,"outcome":"ok","stopReason":"end_turn","inputTokens":1500,"outputTokens":3,"compaction":null,"sentry":{"key":"<key-a>","modelKey":"gpt-5.6-luna","route":"proxy-messages","enabled":true,"trigger":1000,"before":"absent","after":"armed-high","refused":false,"events":[{"order":12,"worker":"<worker-a>","key":"<key-a>","modelKey":"gpt-5.6-luna","route":"proxy-messages","enabled":true,"event":"admission","u":null,"completed":false,"trigger":1000,"before":"absent","after":"absent","refused":false},{"order":14,"worker":"<worker-a>","key":"<key-a>","modelKey":"gpt-5.6-luna","route":"proxy-messages","enabled":true,"event":"usage","u":1500,"completed":true,"trigger":1000,"before":"absent","after":"armed-high","refused":false}]},"deliveries":[{"worker":"<worker-a>","order":11}],"submissions":[{"worker":"<worker-a>","order":13,"cause":"first","backend":"proxy","provider":"codex","model":"gpt-5.6-luna"}]}
{"v":1,"run":"<run>","supervisor":"<sup>","seq":10,"time":"2026-11-02T00:00:00Z","kind":"lifecycle","event":"request-open","worker":null,"cause":null,"order":15,"id":"<seed-b>"}
{"v":1,"run":"<run>","supervisor":"<sup>","seq":11,"time":"2026-11-02T00:00:00Z","kind":"request","id":"<seed-b>","session":"<session-01>","agent":null,"backend":"proxy","provider":"codex","model":"gpt-6-astra","phase":"ordinary","status":200,"outcome":"ok","stopReason":"end_turn","inputTokens":1500,"outputTokens":3,"compaction":null,"sentry":{"key":"<key-a>","modelKey":"gpt-6-astra","route":"proxy-messages","enabled":true,"trigger":1000,"before":"absent","after":"armed-high","refused":false,"events":[{"order":17,"worker":"<worker-b>","key":"<key-a>","modelKey":"gpt-6-astra","route":"proxy-messages","enabled":true,"event":"admission","u":null,"completed":false,"trigger":1000,"before":"absent","after":"absent","refused":false},{"order":19,"worker":"<worker-b>","key":"<key-a>","modelKey":"gpt-6-astra","route":"proxy-messages","enabled":true,"event":"usage","u":1500,"completed":true,"trigger":1000,"before":"absent","after":"armed-high","refused":false}]},"deliveries":[{"worker":"<worker-b>","order":16}],"submissions":[{"worker":"<worker-b>","order":18,"cause":"first","backend":"proxy","provider":"codex","model":"gpt-6-astra"}]}
{"v":1,"run":"<run>","supervisor":"<sup>","seq":12,"time":"2026-11-02T00:00:00Z","kind":"lifecycle","event":"request-open","worker":null,"cause":null,"order":20,"id":"<two-leg>"}
{"v":1,"run":"<run>","supervisor":"<sup>","seq":13,"time":"2026-11-02T00:00:01Z","kind":"lifecycle","event":"stop-request","worker":"<worker-a>","cause":null,"order":25}
{"v":1,"run":"<run>","supervisor":"<sup>","seq":14,"time":"2026-11-02T00:00:01Z","kind":"lifecycle","event":"worker-exit","worker":"<worker-a>","cause":"requested","order":26}
{"v":1,"run":"<run>","supervisor":"<sup>","seq":15,"time":"2026-11-02T00:00:01Z","kind":"request","id":"<two-leg>","session":"<session-01>","agent":null,"backend":"proxy","provider":"codex","model":"gpt-6-astra","phase":"ordinary","status":413,"outcome":"sentry-413","stopReason":null,"inputTokens":null,"outputTokens":null,"compaction":null,"sentry":{"key":"<key-a>","modelKey":"gpt-6-astra","route":"proxy-messages","enabled":true,"trigger":1000,"before":"absent","after":"fired","refused":true,"events":[{"order":22,"worker":"<worker-a>","key":"<key-a>","modelKey":"gpt-6.1-sol","route":"proxy-messages","enabled":true,"event":"admission","u":null,"completed":false,"trigger":1000,"before":"absent","after":"absent","refused":false},{"order":24,"worker":"<worker-a>","key":"<key-a>","modelKey":"gpt-6.1-sol","route":"proxy-messages","enabled":true,"event":"usage","u":400,"completed":false,"trigger":1000,"before":"absent","after":"armed-low","refused":false},{"order":28,"worker":"<worker-b>","key":"<key-a>","modelKey":"gpt-6-astra","route":"proxy-messages","enabled":true,"event":"admission","u":null,"completed":false,"trigger":1000,"before":"armed-high","after":"fired","refused":true}]},"deliveries":[{"worker":"<worker-a>","order":21},{"worker":"<worker-b>","order":27}],"submissions":[{"worker":"<worker-a>","order":23,"cause":"first","backend":"proxy","provider":"codex","model":"gpt-6.1-sol"}]}
{"v":1,"run":"<run>","supervisor":"<sup>","seq":16,"time":"2026-11-03T00:00:00Z","kind":"lifecycle","event":"stop-request","worker":"<worker-b>","cause":null,"order":29}
{"v":1,"run":"<run>","supervisor":"<sup>","seq":17,"time":"2026-11-03T00:00:00Z","kind":"lifecycle","event":"worker-exit","worker":"<worker-b>","cause":"requested","order":30}
{"v":1,"run":"<run>","supervisor":"<sup>","seq":18,"time":"2026-11-03T00:00:00Z","kind":"lifecycle","event":"stop-request","worker":null,"cause":null,"order":31}
{"v":1,"run":"<run>","supervisor":"<sup>","seq":19,"time":"2026-11-04T00:00:00Z","kind":"lifecycle","event":"supervisor-exit","worker":null,"cause":"clean","order":32,"requests":5,"records":19,"open":0}
`

// srepTEvent is one sentry event on the proxy messages route with the sentry enabled; u is the typed JSON
// value of the usage sum.
func srepTEvent(order int, worker, key, modelKey, event, u string, completed bool, trigger int, before, after string, refused bool) string {
	return fmt.Sprintf(`{"order":%d,"worker":"%s","key":"%s","modelKey":"%s","route":"proxy-messages","enabled":true,"event":"%s","u":%s,"completed":%t,"trigger":%d,"before":"%s","after":"%s","refused":%t}`,
		order, worker, key, modelKey, event, u, completed, trigger, before, after, refused)
}

// srepTAdm is an admission on worker-a for session key key-a and model key gpt-6.1-sol at trigger 1000.
func srepTAdm(order int, before, after string, refused bool) string {
	return srepTEvent(order, "<worker-a>", "<key-a>", "gpt-6.1-sol", "admission", "null", false, 1000, before, after, refused)
}

// srepTUse is a usage observation on worker-a for key-a and gpt-6.1-sol at trigger 1000.
func srepTUse(order, u int, completed bool, before, after string) string {
	return srepTEvent(order, "<worker-a>", "<key-a>", "gpt-6.1-sol", "usage", strconv.Itoa(u), completed, 1000, before, after, false)
}

// srepTTrace is a request's sentry summary for key-a and gpt-6.1-sol on the proxy messages route.
func srepTTrace(trigger int, before, after string, refused bool, events ...string) string {
	return fmt.Sprintf(`{"key":"<key-a>","modelKey":"gpt-6.1-sol","route":"proxy-messages","enabled":true,"trigger":%d,"before":"%s","after":"%s","refused":%t,"events":[%s]}`,
		trigger, before, after, refused, strings.Join(events, ","))
}

// srepTEmpty is the summary of a request on which the sentry recorded no event, on the given route.
func srepTEmpty(route string) string {
	return `{"key":"<key-a>","modelKey":"gpt-6.1-sol","route":"` + route + `","enabled":true,"trigger":null,"before":"absent","after":"absent","refused":false,"events":[]}`
}

// srepTSentryReq is a final Codex request record on worker-a with the given result, trace, delivery and
// submission; a submission order of zero means the request was never submitted.
func srepTSentryReq(id, phase, result, trace string, delivery, submission int) srepTRecord {
	var subs string
	if submission != 0 {
		subs = srepTSub("<worker-a>", submission, "first", srepTCodex)
	}
	return srepTRequest(id, srepTCodex, phase, result, trace, srepTDel("<worker-a>", delivery), subs)
}

// srepTHigh is request req-1 on worker-a: admitted while absent, submitted, and observing a completed usage of 1001
// above the trigger 1000, which leaves the latch armed-high. Orders 12 to 16.
func srepTHigh() []srepTRecord {
	return []srepTRecord{
		srepTOpen("<sup>", srepTMid, "<req-1>", 12),
		srepTSentryReq("<req-1>", "ordinary", srepTOK, srepTTrace(1000, "absent", "armed-high", false, srepTAdm(14, "absent", "absent", false), srepTUse(16, 1001, true, "absent", "armed-high")), 13, 15),
	}
}

// srepTRefusal is request id opened at order, delivered at order+1 and refused there from armed-high.
func srepTRefusal(id string, order int) []srepTRecord {
	return []srepTRecord{
		srepTOpen("<sup>", srepTMid, id, order),
		srepTSentryReq(id, "ordinary", srepT413, srepTTrace(1000, "armed-high", "fired", true, srepTAdm(order+2, "armed-high", "fired", true)), order+1, 0),
	}
}

// srepTForward is request id opened at order and forwarded from the latch state given, which it leaves as
// it is: delivery at order+1, admission at order+2, submission at order+3.
func srepTForward(id string, order int, state string) []srepTRecord {
	return []srepTRecord{
		srepTOpen("<sup>", srepTMid, id, order),
		srepTSentryReq(id, "ordinary", srepTOK, srepTTrace(1000, state, state, false, srepTAdm(order+2, state, state, false)), order+1, order+3),
	}
}

// srepTRearm is req-1 high, req-2 refused, and req-3 forwarded while fired and then observing usage u with the
// completed flag given, which leaves the latch in state after; req-3 orders 20 to 24.
func srepTRearm(u int, completed bool, after string) []srepTRecord {
	return slices.Concat(srepTHigh(), srepTRefusal("<req-2>", 17), []srepTRecord{
		srepTOpen("<sup>", srepTMid, "<req-3>", 20),
		srepTSentryReq("<req-3>", "ordinary", srepTOK, srepTTrace(1000, "fired", after, false, srepTAdm(22, "fired", "fired", false), srepTUse(24, u, completed, "fired", after)), 21, 23),
	})
}

// srepTCapped is req-1 high at trigger 200000, req-2 refused, req-3 forwarded while fired and observing
// usage 155000, below the capped low watermark 160000, which rearms the latch low, and req-4 forwarded
// from armed-low. Orders 12 to 28.
func srepTCapped() []srepTRecord {
	ev := func(order int, kind, u string, completed bool, before, after string, refused bool) string {
		return srepTEvent(order, "<worker-a>", "<key-a>", "gpt-6.1-sol", kind, u, completed, 200000, before, after, refused)
	}
	return []srepTRecord{
		srepTOpen("<sup>", srepTMid, "<req-1>", 12),
		srepTSentryReq("<req-1>", "ordinary", srepTOK, srepTTrace(200000, "absent", "armed-high", false, ev(14, "admission", "null", false, "absent", "absent", false), ev(16, "usage", "200001", true, "absent", "armed-high", false)), 13, 15),
		srepTOpen("<sup>", srepTMid, "<req-2>", 17),
		srepTSentryReq("<req-2>", "ordinary", srepT413, srepTTrace(200000, "armed-high", "fired", true, ev(19, "admission", "null", false, "armed-high", "fired", true)), 18, 0),
		srepTOpen("<sup>", srepTMid, "<req-3>", 20),
		srepTSentryReq("<req-3>", "ordinary", srepTOK, srepTTrace(200000, "fired", "armed-low", false, ev(22, "admission", "null", false, "fired", "fired", false), ev(24, "usage", "155000", false, "fired", "armed-low", false)), 21, 23),
		srepTOpen("<sup>", srepTMid, "<req-4>", 25),
		srepTSentryReq("<req-4>", "ordinary", srepTOK, srepTTrace(200000, "armed-low", "armed-low", false, ev(27, "admission", "null", false, "armed-low", "armed-low", false)), 26, 28),
	}
}

// srepTHighCompaction is req-1 high, req-2 a compaction with the given result delivered at order 18 and
// never submitted, and req-3 refused at orders 19 to 21.
func srepTHighCompaction(result string) []srepTRecord {
	members := srepTMembers("<req-2>", "<session-01>", srepTCodex, "compaction", result, srepTEmpty("proxy-messages"), srepTDel("<worker-a>", 18), "")
	if strings.Contains(result, "client-abort") {
		members = strings.Replace(members, `"compaction":"completed"`, `"compaction":"aborted"`, 1)
	}
	return slices.Concat(srepTHigh(), []srepTRecord{
		srepTOpen("<sup>", srepTMid, "<req-2>", 17),
		{"<sup>", srepTMid, "request", members},
	}, srepTRefusal("<req-3>", 19))
}

func TestSentryReportReplay(t *testing.T) {
	failSentry := []srepTOutcome{srepTFailed("shadow report: FAIL sentry\n")}
	// pass is the verdict of passing evidence in one session; requests= is the cumulative count of unique
	// completions, requests refused before any submission included.
	pass := func(completed int) []srepTOutcome {
		return []srepTOutcome{srepTPassed(fmt.Sprintf("shadow report: PASS sessions=1 requests=%d\n", completed))}
	}
	// Request req-1 admitted while absent and forwarded with no usage, which leaves the state absent.
	absent := srepTBase([]srepTRecord{
		srepTOpen("<sup>", srepTMid, "<req-1>", 12),
		srepTSentryReq("<req-1>", "ordinary", srepTOK, srepTTrace(1000, "absent", "absent", false, srepTAdm(14, "absent", "absent", false)), 13, 15),
	}, "<worker-a>", 16, 4, 14)
	// req-1 high, req-2 refused, req-3 forwarded while fired.
	once := srepTBase(slices.Concat(srepTHigh(), srepTRefusal("<req-2>", 17), srepTForward("<req-3>", 20, "fired")), "<worker-a>", 24, 6, 18)
	// bypass is req-1 high, req-2 a compaction with no sentry event, and req-3 refused.
	bypass := srepTBase(slices.Concat(srepTHigh(), []srepTRecord{
		srepTOpen("<sup>", srepTMid, "<req-2>", 17),
		srepTRequest("<req-2>", srepTCodex, "compaction", srepTOK, srepTEmpty("proxy-messages"), srepTDel("<worker-a>", 18), srepTSub("<worker-a>", 19, "first", srepTCodex)),
	}, srepTRefusal("<req-3>", 20)), "<worker-a>", 23, 6, 18)
	// otherRoute is req-1 high, req-2 on a route the sentry does not cover with no event, and req-3 refused.
	otherRoute := srepTBase(slices.Concat(srepTHigh(), []srepTRecord{
		srepTOpen("<sup>", srepTMid, "<req-2>", 17),
		srepTRequest("<req-2>", srepTCodex, "ordinary", srepTOK, srepTEmpty("other"), srepTDel("<worker-a>", 18), srepTSub("<worker-a>", 19, "first", srepTCodex)),
	}, srepTRefusal("<req-3>", 20)), "<worker-a>", 23, 6, 18)
	// lowWatermark is req-1 high, req-2 refused, req-3 observing u while fired, and req-4 forwarded in the state left.
	lowWatermark := func(u int, after string) string {
		return srepTBase(slices.Concat(srepTRearm(u, false, after), srepTForward("<req-4>", 25, after)), "<worker-a>", 29, 7, 20)
	}
	// twoWorker edits the hand-written two-worker fixture.
	twoWorker := func(pairs ...string) string {
		log := srepTTwoWorker
		for i := 0; i < len(pairs); i += 2 {
			log = srepTEdit(t, log, 1, pairs[i], pairs[i+1])
		}
		return log
	}

	tests := map[string]struct {
		log  string
		want []srepTOutcome
	}{
		// Absent. An ordinary first admission without usage allocates no latch on landed Go, so the state
		// stays absent. A reader that replays the source's empty allocation expects armed-low and fails it.
		"success: an ordinary first admission leaves the state absent": {log: absent, want: pass(4)},
		// The same request recorded with the source's allocation. A reader that replays that allocation passes it.
		"error: an ordinary first admission recorded as armed-low": {
			log: srepTEdit(t, srepTEdit(t, absent, 1, `"before":"absent","after":"absent","refused":false}]`, `"before":"absent","after":"armed-low","refused":false}]`),
				1, `"before":"absent","after":"absent","refused":false,"events":[{"order":14`, `"before":"absent","after":"armed-low","refused":false,"events":[{"order":14`),
			want: failSentry,
		},

		// Low and the exact trigger. Usage equal to the trigger is not above it: the latch stays armed-low and
		// the next admission is forwarded. A reader that compares with >= expects a refusal and fails it.
		"success: usage equal to the trigger stays armed-low": {
			log: srepTBase(slices.Concat([]srepTRecord{
				srepTOpen("<sup>", srepTMid, "<req-1>", 12),
				srepTSentryReq("<req-1>", "ordinary", srepTOK, srepTTrace(1000, "absent", "armed-low", false, srepTAdm(14, "absent", "absent", false), srepTUse(16, 1000, true, "absent", "armed-low")), 13, 15),
			}, srepTForward("<req-2>", 17, "armed-low")), "<worker-a>", 21, 5, 16),
			want: pass(5),
		},

		// High and fired. Usage above the trigger arms high, the next ordinary admission is refused exactly
		// once with no submission, and the admission after it is forwarded while fired. A reader that never
		// refuses, or that refuses again while fired, fails it.
		"success: usage above the trigger refuses once": {log: once, want: pass(6)},
		// Each recorded state and the refusal flipped on its own, with its summary. A reader that does not
		// replay that transition passes the row.
		"error: refusal flipped to forwarded": {
			log: srepTEdit(t, srepTEdit(t, once, 1, `"before":"armed-high","after":"fired","refused":true}]`, `"before":"armed-high","after":"armed-high","refused":false}]`),
				1, `"before":"armed-high","after":"fired","refused":true,"events"`, `"before":"armed-high","after":"armed-high","refused":false,"events"`),
			want: failSentry,
		},
		"error: usage state flipped to armed-low": {
			log: srepTEdit(t, srepTEdit(t, once, 1, `"u":1001,"completed":true,"trigger":1000,"before":"absent","after":"armed-high"`, `"u":1001,"completed":true,"trigger":1000,"before":"absent","after":"armed-low"`),
				1, `"before":"absent","after":"armed-high","refused":false,"events"`, `"before":"absent","after":"armed-low","refused":false,"events"`),
			want: failSentry,
		},
		"error: state before the refusal flipped to armed-low": {
			log: srepTEdit(t, srepTEdit(t, once, 1, `"before":"armed-high","after":"fired","refused":true}]`, `"before":"armed-low","after":"fired","refused":true}]`),
				1, `"before":"armed-high","after":"fired","refused":true,"events"`, `"before":"armed-low","after":"fired","refused":true,"events"`),
			want: failSentry,
		},
		"error: fired state flipped to armed-high": {
			log: srepTEdit(t, srepTEdit(t, once, 1, `"before":"fired","after":"fired","refused":false}]`, `"before":"armed-high","after":"armed-high","refused":false}]`),
				1, `"before":"fired","after":"fired","refused":false,"events"`, `"before":"armed-high","after":"armed-high","refused":false,"events"`),
			want: failSentry,
		},
		// The summary on its own, with the events unchanged. The contract fixes the summary's before as the
		// first event's, its after as the last event's and refused as the OR of the admission refusals, and a
		// wrong summary as sentry. A reader that checks only the events, or only the summary trigger, passes
		// each of these three rows.
		"error: summary before differs from its first event": {
			log:  srepTEdit(t, once, 1, `"before":"armed-high","after":"fired","refused":true,"events"`, `"before":"armed-low","after":"fired","refused":true,"events"`),
			want: failSentry,
		},
		"error: summary after differs from its last event": {
			log:  srepTEdit(t, once, 1, `"before":"armed-high","after":"fired","refused":true,"events"`, `"before":"armed-high","after":"armed-high","refused":true,"events"`),
			want: failSentry,
		},
		"error: summary refused differs from its refusals": {
			log:  srepTEdit(t, once, 1, `"before":"armed-high","after":"fired","refused":true,"events"`, `"before":"armed-high","after":"fired","refused":false,"events"`),
			want: failSentry,
		},
		// A request with no sentry event must carry a null trigger, absent before and after, and refused false.
		// A reader that compares summaries only with events it has accepts an empty trace that claims a trigger
		// or a latch state.
		"error: empty trace with a trigger": {
			log:  srepTEdit(t, otherRoute, 1, `"route":"other","enabled":true,"trigger":null,`, `"route":"other","enabled":true,"trigger":1000,`),
			want: failSentry,
		},
		"error: empty trace with a latch state": {
			log:  srepTEdit(t, bypass, 1, `"enabled":true,"trigger":null,"before":"absent","after":"absent"`, `"enabled":true,"trigger":null,"before":"absent","after":"armed-low"`),
			want: failSentry,
		},
		// The other two empty-trace fields, each changed alone. A reader that checks an empty trace's trigger
		// and after but not its before, or not its refused flag, passes one of these rows.
		"error: empty trace with a before state": {
			log:  srepTEdit(t, bypass, 1, `"enabled":true,"trigger":null,"before":"absent","after":"absent"`, `"enabled":true,"trigger":null,"before":"armed-low","after":"absent"`),
			want: failSentry,
		},
		"error: empty trace marked refused": {
			log:  srepTEdit(t, bypass, 1, `"enabled":true,"trigger":null,"before":"absent","after":"absent","refused":false`, `"enabled":true,"trigger":null,"before":"absent","after":"absent","refused":true`),
			want: failSentry,
		},
		// A second refusal while fired. A reader that refuses whenever the usage is above the trigger passes it.
		"error: refused again while fired": {
			log: srepTBase(slices.Concat(srepTHigh(), srepTRefusal("<req-2>", 17), []srepTRecord{
				srepTOpen("<sup>", srepTMid, "<req-3>", 20),
				srepTSentryReq("<req-3>", "ordinary", srepT413, srepTTrace(1000, "fired", "fired", true, srepTAdm(22, "fired", "fired", true)), 21, 0),
			}), "<worker-a>", 23, 6, 18),
			want: failSentry,
		},
		// A synthetic 413 needs a recorded refusal. A reader that trusts the outcome passes it.
		"error: sentry-413 without a refusal": {
			log: srepTBase([]srepTRecord{
				srepTOpen("<sup>", srepTMid, "<req-1>", 12),
				srepTSentryReq("<req-1>", "ordinary", srepT413, srepTTrace(1000, "absent", "absent", false, srepTAdm(14, "absent", "absent", false)), 13, 0),
			}, "<worker-a>", 15, 4, 14),
			want: failSentry,
		},

		// The low watermark of trigger 1000 is 750. Usage equal to it keeps the latch fired; usage below it
		// rearms. A reader that rearms at equality fails the first row, one that never rearms on a low
		// usage fails the second.
		"success: usage at the low watermark stays fired": {log: lowWatermark(750, "fired"), want: pass(7)},
		"success: usage below the low watermark rearms":   {log: lowWatermark(749, "armed-low"), want: pass(7)},
		// A completed ordinary turn above the trigger rearms high, so the next admission is refused again. A
		// reader that ignores the completed flag fails the first row; one that rearms at equality fails
		// the second.
		"success: completed turn above the trigger rearms high": {
			log:  srepTBase(slices.Concat(srepTRearm(1001, true, "armed-high"), srepTRefusal("<req-4>", 25)), "<worker-a>", 28, 7, 20),
			want: pass(7),
		},
		"success: completed turn at the trigger stays fired": {
			log:  srepTBase(slices.Concat(srepTRearm(1000, true, "fired"), srepTForward("<req-4>", 25, "fired")), "<worker-a>", 29, 7, 20),
			want: pass(7),
		},
		// A usage sum that is not positive is ignored. A reader that applies it as zero usage lowers the
		// latch and expects the next admission to be forwarded.
		"success: nonpositive usage is ignored": {
			log: srepTBase(slices.Concat([]srepTRecord{
				srepTOpen("<sup>", srepTMid, "<req-1>", 12),
				srepTSentryReq("<req-1>", "ordinary", srepTOK, srepTTrace(1000, "absent", "armed-high", false, srepTAdm(14, "absent", "absent", false), srepTUse(16, 1001, true, "absent", "armed-high"), srepTUse(17, 0, true, "armed-high", "armed-high")), 13, 15),
			}, srepTRefusal("<req-2>", 18)), "<worker-a>", 21, 5, 16),
			want: pass(5),
		},
		// A signed negative usage sum is ignored as well. A reader that ignores only zero and applies a
		// negative sum lowers the latch and expects the next admission to be forwarded.
		"success: negative usage is ignored": {
			log: srepTBase(slices.Concat([]srepTRecord{
				srepTOpen("<sup>", srepTMid, "<req-1>", 12),
				srepTSentryReq("<req-1>", "ordinary", srepTOK, srepTTrace(1000, "absent", "armed-high", false, srepTAdm(14, "absent", "absent", false), srepTUse(16, 1001, true, "absent", "armed-high"), srepTUse(17, -5, true, "armed-high", "armed-high")), 13, 15),
			}, srepTRefusal("<req-2>", 18)), "<worker-a>", 21, 5, 16),
			want: pass(5),
		},
		// The low watermark's headroom is capped at 40000: at trigger 200000 it is 160000, not 150000, so a
		// usage of 155000 while fired rearms. A reader that subtracts a quarter of the trigger without the
		// cap keeps the latch fired and fails it.
		"success: capped headroom rearms below 160000": {
			log:  srepTBase(srepTCapped(), "<worker-a>", 29, 7, 20),
			want: pass(7),
		},

		// Compaction is exempt: a compaction request while armed-high records no admission, and the next
		// ordinary admission is still refused. A reader that lets the compaction consume or rearm the latch
		// expects the next request forwarded and fails it.
		"success: compaction bypasses an armed-high latch": {
			log:  bypass,
			want: pass(6),
		},
		// A compaction refused by the latch. A reader without the exemption passes it.
		"error: compaction refused by the latch": {
			log: srepTEdit(t, srepTBase(slices.Concat(srepTHigh(), []srepTRecord{
				srepTOpen("<sup>", srepTMid, "<req-2>", 17),
				srepTSentryReq("<req-2>", "compaction", srepT413, srepTTrace(1000, "armed-high", "fired", true, srepTAdm(19, "armed-high", "fired", true)), 18, 0),
			}, srepTForward("<req-3>", 20, "fired")), "<worker-a>", 24, 6, 18), 1,
				`"outputTokens":null,"compaction":"completed"`, `"outputTokens":null,"compaction":"unknown"`),
			want: failSentry,
		},

		// A compaction forwarded while the latch is high must show its submission unless the client left
		// first. The same evidence as the bypass row with only that compaction's submission removed and the
		// later orders moved up must not pass; the head's own submitted compaction still gives compaction
		// credit, so no coverage failure hides it. A reader that requires no submission for a forwarded
		// compaction passes it; the contract fixes the refusal, not its code.
		"error: compaction forwarded while high without a submission": {
			log:  srepTBase(srepTHighCompaction(srepTOK), "<worker-a>", 22, 6, 18),
			want: srepTAnyRefusal,
		},
		// The control: the client left before the compaction was submitted. A reader that demands a
		// submission even after a proved departure fails it.
		"success: compaction aborted before submission while high": {
			log:  srepTBase(srepTHighCompaction(`"status":null,"outcome":"client-abort","stopReason":null,"inputTokens":null,"outputTokens":null`), "<worker-a>", 22, 6, 18),
			want: pass(6),
		},

		// Coverage of an admission. A request on a route the sentry does not cover records no admission and
		// leaves the latch armed-high for the next covered request. A reader that lets an uncovered request
		// consume the latch fails it.
		"success: a request on another route leaves the latch": {
			log:  otherRoute,
			want: pass(6),
		},
		// A refusal recorded on the uncovered route. A reader that does not check the route passes it.
		"error: refusal on another route": {
			log: srepTBase(slices.Concat(srepTHigh(), []srepTRecord{
				srepTOpen("<sup>", srepTMid, "<req-2>", 17),
				srepTRequest("<req-2>", srepTCodex, "ordinary", srepT413,
					strings.ReplaceAll(srepTTrace(1000, "armed-high", "fired", true, srepTAdm(19, "armed-high", "fired", true)), `"route":"proxy-messages"`, `"route":"other"`),
					srepTDel("<worker-a>", 18), ""),
			}, srepTForward("<req-3>", 20, "fired")), "<worker-a>", 24, 6, 18),
			want: failSentry,
		},
		// A refusal recorded with the sentry disabled. A reader that does not check the enabled flag passes
		// it. A disabled event with a non-null key is itself inconsistent, so the contract fixes only the
		// refusal here, not its code.
		"error: refusal with the sentry disabled": {
			log: srepTBase(slices.Concat(srepTHigh(), []srepTRecord{
				srepTOpen("<sup>", srepTMid, "<req-2>", 17),
				srepTRequest("<req-2>", srepTCodex, "ordinary", srepT413,
					strings.ReplaceAll(srepTTrace(1000, "armed-high", "fired", true, srepTAdm(19, "armed-high", "fired", true)), `"enabled":true`, `"enabled":false`),
					srepTDel("<worker-a>", 18), ""),
			}, srepTForward("<req-3>", 20, "fired")), "<worker-a>", 24, 6, 18),
			want: srepTAnyRefusal,
		},

		// A client abort keeps its measured usage: the aborted request leaves the latch armed-high and the
		// next admission is refused. A reader that skips aborted requests fails it.
		"success: an aborted request's usage counts": {
			log: srepTBase(slices.Concat([]srepTRecord{
				srepTOpen("<sup>", srepTMid, "<req-1>", 12),
				srepTSentryReq("<req-1>", "ordinary", `"status":200,"outcome":"client-abort","stopReason":null,"inputTokens":1001,"outputTokens":null`,
					srepTTrace(1000, "absent", "armed-high", false, srepTAdm(14, "absent", "absent", false), srepTUse(16, 1001, false, "absent", "armed-high")), 13, 15),
			}, srepTRefusal("<req-2>", 17)), "<worker-a>", 20, 5, 16),
			want: pass(5),
		},

		// A genuine overflow creates a fired latch; the next admission is forwarded. A reader that ignores
		// overflow events expects absent.
		"success: a genuine overflow fires the latch": {
			log: srepTBase(slices.Concat([]srepTRecord{
				srepTOpen("<sup>", srepTMid, "<req-1>", 12),
				srepTSentryReq("<req-1>", "ordinary", `"status":400,"outcome":"upstream-error-relayed","stopReason":null,"inputTokens":null,"outputTokens":null`,
					srepTTrace(1000, "absent", "fired", false, srepTAdm(14, "absent", "absent", false), srepTEvent(16, "<worker-a>", "<key-a>", "gpt-6.1-sol", "overflow", "null", false, 1000, "absent", "fired", false)), 13, 15),
			}, srepTForward("<req-2>", 17, "fired")), "<worker-a>", 21, 5, 16),
			want: pass(5),
		},

		// A changed or learned trigger relabels the state without a new observation: usage 900 is armed-low at
		// trigger 1000 and armed-high at 800, so the admission at 800 is refused. A reader that labels from the
		// last recorded state or the earlier trigger fails it.
		"success: a lower trigger relabels the latch high": {
			log: srepTBase([]srepTRecord{
				srepTOpen("<sup>", srepTMid, "<req-1>", 12),
				srepTSentryReq("<req-1>", "ordinary", srepTOK, srepTTrace(1000, "absent", "armed-low", false, srepTAdm(14, "absent", "absent", false), srepTUse(16, 900, true, "absent", "armed-low")), 13, 15),
				srepTOpen("<sup>", srepTMid, "<req-2>", 17),
				srepTSentryReq("<req-2>", "ordinary", srepT413, srepTTrace(800, "armed-high", "fired", true,
					srepTEvent(19, "<worker-a>", "<key-a>", "gpt-6.1-sol", "admission", "null", false, 800, "armed-high", "fired", true)), 18, 0),
			}, "<worker-a>", 20, 5, 16),
			want: pass(5),
		},

		// Sentry memory is local to a worker: after worker-a exits, the same session and model key on worker-b start
		// absent. A reader that keeps one state across worker generations expects a refusal.
		"success: a new worker generation starts absent": {
			log: srepTBase(slices.Concat(srepTHigh(), []srepTRecord{
				srepTLife("<sup>", srepTMid, "restart-request", "<worker-a>", "", 17),
				srepTLife("<sup>", srepTMid, "worker-exit", "<worker-a>", "requested", 18),
				srepTLife("<sup>", srepTMid, "worker-start", "<worker-b>", "", 19),
				srepTOpen("<sup>", srepTMid, "<req-2>", 20),
				srepTRequest("<req-2>", srepTCodex, "ordinary", srepTOK,
					`{"key":"<key-a>","modelKey":"gpt-6.1-sol","route":"proxy-messages","enabled":true,"trigger":1000,"before":"absent","after":"absent","refused":false,"events":[`+
						srepTEvent(22, "<worker-b>", "<key-a>", "gpt-6.1-sol", "admission", "null", false, 1000, "absent", "absent", false)+`]}`,
					srepTDel("<worker-b>", 21), srepTSub("<worker-b>", 23, "first", srepTCodex)),
			}), "<worker-b>", 24, 5, 19),
			want: pass(5),
		},

		// Interleaved requests of one key replay in logical order, not in completion order. req-2 completes
		// first, but req-1's usage of 1001 came before req-2's usage of 500, which leaves the latch armed-low; req-3 is
		// forwarded. A reader that replays request by request in seq order expects a refusal.
		"success: interleaved requests replay in logical order": {
			log: srepTBase(slices.Concat([]srepTRecord{
				srepTOpen("<sup>", srepTMid, "<req-1>", 12),
				srepTOpen("<sup>", srepTMid, "<req-2>", 13),
				srepTSentryReq("<req-2>", "ordinary", srepTOK, srepTTrace(1000, "absent", "armed-low", false, srepTAdm(17, "absent", "absent", false), srepTUse(21, 500, true, "armed-high", "armed-low")), 16, 19),
				srepTSentryReq("<req-1>", "ordinary", srepTOK, srepTTrace(1000, "absent", "armed-high", false, srepTAdm(15, "absent", "absent", false), srepTUse(20, 1001, true, "absent", "armed-high")), 14, 18),
			}, srepTForward("<req-3>", 22, "armed-low")), "<worker-a>", 26, 6, 18),
			want: pass(6),
		},

		// Different agents of one session have different session keys. req-1 under agent agent-a leaves key key-a
		// high; req-2 under agent agent-b uses key-b, which is absent. A reader that keys the latch by the session hash
		// alone expects a refusal.
		"success: different agents keep separate latches": {
			log: srepTBase(slices.Concat(
				[]srepTRecord{srepTOpen("<sup>", srepTMid, "<req-1>", 12), {"<sup>", srepTMid, "request", strings.Replace(srepTHigh()[1].members, `"agent":null`, `"agent":"<agent-a>"`, 1)}},
				[]srepTRecord{
					srepTOpen("<sup>", srepTMid, "<req-2>", 17),
					{"<sup>", srepTMid, "request", strings.Replace(strings.ReplaceAll(srepTForward("<req-2>", 17, "absent")[1].members, "<key-a>", "<key-b>"), `"agent":null`, `"agent":"<agent-b>"`, 1)},
				},
			), "<worker-a>", 21, 5, 16),
			want: pass(5),
		},

		// The two-worker request: replay uses each event's own worker and model key, never the final leg's
		// summary. The hand-written evidence passes. A reader that replays every event under the final leg's
		// worker or model key, or that refuses a 413 request holding an earlier leg's submission, fails it.
		"success: two-worker request with different model keys": {
			log:  srepTTwoWorker,
			want: []srepTOutcome{srepTPassed("shadow report: PASS sessions=1 requests=5\n")},
		},
		// Only the first leg's model key changed to gpt-5.6-luna, which an earlier request left high on
		// worker-a; the summary and the exit proofs are unchanged. The first leg's admission should then have been
		// refused. A reader that projects the final leg's summary onto every event passes it.
		"error: two-worker first leg under a high model key": {
			log: twoWorker(
				`{"order":22,"worker":"<worker-a>","key":"<key-a>","modelKey":"gpt-6.1-sol"`, `{"order":22,"worker":"<worker-a>","key":"<key-a>","modelKey":"gpt-5.6-luna"`,
				`{"order":24,"worker":"<worker-a>","key":"<key-a>","modelKey":"gpt-6.1-sol"`, `{"order":24,"worker":"<worker-a>","key":"<key-a>","modelKey":"gpt-5.6-luna"`,
			),
			want: failSentry,
		},
		// The second leg's refusal flipped to forwarded. A reader that copies the state from the first leg passes it.
		"error: two-worker second leg not refused": {
			log: twoWorker(
				`"before":"armed-high","after":"fired","refused":true}]`, `"before":"armed-high","after":"armed-high","refused":false}]`,
				`"before":"absent","after":"fired","refused":true,"events"`, `"before":"absent","after":"armed-high","refused":false,"events"`,
			),
			want: failSentry,
		},
		// The first leg's usage recorded as high. A reader that does not replay the first leg passes it.
		"error: two-worker first leg usage flipped": {
			log:  twoWorker(`"u":400,"completed":false,"trigger":1000,"before":"absent","after":"armed-low"`, `"u":400,"completed":false,"trigger":1000,"before":"absent","after":"armed-high"`),
			want: failSentry,
		},
		// A submission on the refusing delivery, with the later orders moved up by one. The contract requires
		// zero submissions there and fixes the refusal, not its code. A reader that allows a submission after
		// a refusal passes it.
		"error: two-worker submission on the refusing delivery": {
			log: twoWorker(
				`"submissions":[{"worker":"<worker-a>","order":23,"cause":"first","backend":"proxy","provider":"codex","model":"gpt-6.1-sol"}]`,
				`"submissions":[{"worker":"<worker-a>","order":23,"cause":"first","backend":"proxy","provider":"codex","model":"gpt-6.1-sol"},{"worker":"<worker-b>","order":29,"cause":"relay-resend","backend":"proxy","provider":"codex","model":"gpt-6-astra"}]`,
				`"event":"stop-request","worker":"<worker-b>","cause":null,"order":29}`, `"event":"stop-request","worker":"<worker-b>","cause":null,"order":30}`,
				`"event":"worker-exit","worker":"<worker-b>","cause":"requested","order":30}`, `"event":"worker-exit","worker":"<worker-b>","cause":"requested","order":31}`,
				`"event":"stop-request","worker":null,"cause":null,"order":31}`, `"event":"stop-request","worker":null,"cause":null,"order":32}`,
				`"order":32,"requests":5`, `"order":33,"requests":5`,
			),
			want: srepTAnyRefusal,
		},
		// A covered, enabled first leg with measured usage and a final leg on a backend the sentry does not
		// cover. Two-leg is admitted on worker-a under key-a on the proxy messages route, submitted to Codex,
		// and observes usage 1500 above the trigger. Request extra is then refused on worker-a from that
		// armed-high state. Worker-a exits on a requested restart and two-leg is resent to worker-b, whose
		// routing snapshot no longer lists the proxy model: the landed classifier
		// (internal/worker/route/route.go, Snapshot.Classify) takes the proxy branch only when ProxyID
		// resolves the model and otherwise sends a /v1/messages body to the Anthropic branch, and the sentry
		// never observes the Anthropic backend. So the resend is an Anthropic submission with no recognized
		// model, and the final fields name backend anthropic, route other, a null key and the sentry
		// disabled; the path is unchanged. Anthropic, Codex and compaction coverage still come from the
		// head's untouched requests. The first leg's usage transition must be replayed under its own key,
		// route and flag, which is what makes the later refusal valid. A reader that takes the key, the route
		// or the enabled flag of an event from the final summary treats the first leg as untracked and
		// fails it.
		"success: first leg replayed under its own coverage after an uncovered final leg": {
			log: srepTBase([]srepTRecord{
				srepTLife("<sup>", srepTMid, "worker-start", "<worker-b>", "", 12),
				srepTOpen("<sup>", srepTMid, "<two-leg>", 13),
				srepTOpen("<sup>", srepTMid, "<extra>", 18),
				srepTSentryReq("<extra>", "ordinary", srepT413, srepTTrace(1000, "armed-high", "fired", true, srepTAdm(20, "armed-high", "fired", true)), 19, 0),
				srepTLife("<sup>", srepTMid, "restart-request", "<worker-a>", "", 21),
				srepTLife("<sup>", srepTMid, "worker-exit", "<worker-a>", "requested", 22),
				srepTRequest("<two-leg>", `"backend":"anthropic","provider":null,"model":null`, "ordinary", srepTOK,
					`{"key":null,"modelKey":null,"route":"other","enabled":false,"trigger":1000,"before":"absent","after":"armed-high","refused":false,"events":[`+
						srepTAdm(15, "absent", "absent", false)+","+srepTUse(17, 1500, false, "absent", "armed-high")+`]}`,
					srepTDel("<worker-a>", 14)+","+srepTDel("<worker-b>", 23),
					srepTSub("<worker-a>", 16, "first", srepTCodex)+","+srepTSub("<worker-b>", 24, "relay-resend", `"backend":"anthropic","provider":null,"model":null`)),
			}, "<worker-b>", 25, 5, 19),
			want: pass(5),
		},
		// The same two-worker evidence with seed-a moved to the final leg's model key gpt-6-astra, so that
		// key is high on both workers. The first leg's own key is still absent on worker-a and the evidence
		// passes. A reader that replays earlier events under the final leg's descriptive key expects the
		// first leg refused and fails it.
		"success: two-worker request whose final key is high on the first worker": {
			log:  srepTEdit(t, srepTTwoWorker, 5, "gpt-5.6-luna", "gpt-6-astra"),
			want: pass(5),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			srepTRun(t, tt.log, tt.want)
		})
	}
}
