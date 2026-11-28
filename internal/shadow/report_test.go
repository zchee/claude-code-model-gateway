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
	"bytes"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// Fixtures in this file are hand-written evidence text. A record is typed as the members that follow its
// envelope; srepTLog adds the fixed envelope members and numbers seq by position. Orders, counters, times
// and every other value are typed by hand. Bracketed tokens such as <worker-a> stand for valid identifiers and
// are expanded just before the reader is called, like the placeholders of the evidence format itself.

// srepTRecord is one hand-written record: its supervisor, its time, its kind and the members after the
// envelope.
type srepTRecord struct{ sup, time, kind, members string }

// srepTLog writes the records of one run, numbering seq from 1 by position.
func srepTLog(run string, records ...srepTRecord) string {
	var b strings.Builder
	for i, r := range records {
		b.WriteString(`{"v":1,"run":"` + run + `","supervisor":"` + r.sup + `","seq":` + strconv.Itoa(i+1) +
			`,"time":"` + r.time + `","kind":"` + r.kind + `",` + r.members + "}\n")
	}
	return b.String()
}

// srepTTokenPairs lists every bracketed token and the identifier it stands for.
func srepTTokenPairs() []string {
	pairs := []string{
		"<run>", "5a1b2c3d4e5f60718293a4b5c6d7e8f9",
		"<old-run>", "6b2c3d4e5f60718293a4b5c6d7e8f90a",
		"<sup>", strings.Repeat("a1", 16),
		"<next-sup>", strings.Repeat("a2", 16),
		"<worker-a>", strings.Repeat("b1", 16),
		"<worker-b>", strings.Repeat("b2", 16),
		"<worker-c>", strings.Repeat("b3", 16),
		"<key-a>", strings.Repeat("e1", 32),
		"<key-b>", strings.Repeat("e2", 32),
		"<agent-a>", strings.Repeat("c1", 32),
		"<agent-b>", strings.Repeat("c2", 32),
		"<seed-a>", fmt.Sprintf("%032x", 0x200),
		"<seed-b>", fmt.Sprintf("%032x", 0x201),
		"<two-leg>", fmt.Sprintf("%032x", 0x300),
		"<extra>", fmt.Sprintf("%032x", 0x400),
	}
	for n := 1; n <= 30; n++ {
		pairs = append(pairs, fmt.Sprintf("<session-%02d>", n), fmt.Sprintf("d%063x", n), fmt.Sprintf("<id-%02d>", n), fmt.Sprintf("%032x", n))
	}
	for n := 1; n <= 9; n++ {
		pairs = append(pairs, fmt.Sprintf("<req-%d>", n), fmt.Sprintf("%032x", 0x100+n))
	}
	return pairs
}

var srepTTokens = strings.NewReplacer(srepTTokenPairs()...)

// srepTExpand replaces the bracketed tokens; a token left unexpanded is a mistake in the fixture.
func srepTExpand(t *testing.T, s string) string {
	t.Helper()
	out := srepTTokens.Replace(s)
	if i := strings.IndexAny(out, "<>"); i >= 0 {
		t.Fatalf("fixture holds an unexpanded token near %q", out[max(i-20, 0):min(i+20, len(out))])
	}
	return out
}

// srepTEdit replaces old by new in a fixture; old must occur exactly count times, so that a row derived from
// a valid fixture never silently equals it.
func srepTEdit(t *testing.T, s string, count int, old, new string) string {
	t.Helper()
	if n := strings.Count(s, old); n != count {
		t.Fatalf("fixture edit: %q occurs %d times, want %d", old, n, count)
	}
	return strings.ReplaceAll(s, old, new)
}

// srepTRecover runs call and turns a panic of the code under test into a failure of the current row only.
func srepTRecover(t *testing.T, call func()) (completed bool) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("the call panicked: %v", r)
		}
	}()
	call()
	return true
}

// srepTOutcome is what one call of the reader returned and printed.
type srepTOutcome struct {
	Code           int
	Stdout, Stderr string
}

func srepTPassed(stdout string) srepTOutcome  { return srepTOutcome{Code: 0, Stdout: stdout} }
func srepTFailed(stdout string) srepTOutcome  { return srepTOutcome{Code: 1, Stdout: stdout} }
func srepTInvalid(stderr string) srepTOutcome { return srepTOutcome{Code: 1, Stderr: stderr} }

// srepTAnyRefusal stands for every outcome the contract allows for evidence that must not pass when the
// contract names neither the code nor whether the refusal is structural or a failed predicate: exit 1 with
// either a FAIL line or a diagnostic.
var srepTAnyRefusal = []srepTOutcome{{Code: -1}}

// srepTStructural stands for every outcome the contract allows for unambiguously malformed input whose
// code it does not name: exit 1, empty stdout and one structural diagnostic on stderr.
var srepTStructural = []srepTOutcome{{Code: -2}}

const (
	srepTPredicates = `(?:coverage|duration-or-sessions|exits|fault|relay|sentry|submissions)`
	srepTSyntax     = `(?:empty|framing|schema|sequence|incomplete)`
)

var (
	srepTPassLine    = regexp.MustCompile(`\Ashadow report: PASS sessions=(?:0|[1-9][0-9]*) requests=(?:0|[1-9][0-9]*)\n\z`)
	srepTFailLine    = regexp.MustCompile(`\Ashadow report: FAIL (` + srepTPredicates + `(?:,` + srepTPredicates + `)*)\n\z`)
	srepTInvalidLine = regexp.MustCompile(`\Amodel-gateway: invalid shadow evidence: ` + srepTSyntax + `\n\z`)
)

// srepTWellFormed checks the shape every verdict has: exit 0 with one PASS line on stdout, or exit 1 with
// either one FAIL line of distinct sorted predicate codes on stdout or one diagnostic on stderr.
func srepTWellFormed(t *testing.T, got srepTOutcome) {
	t.Helper()
	switch {
	case got.Code == 0 && got.Stderr == "" && srepTPassLine.MatchString(got.Stdout):
	case got.Code == 1 && got.Stdout == "" && srepTInvalidLine.MatchString(got.Stderr):
	case got.Code == 1 && got.Stderr == "" && srepTFailLine.MatchString(got.Stdout):
		codes := strings.Split(srepTFailLine.FindStringSubmatch(got.Stdout)[1], ",")
		if !slices.IsSorted(codes) || len(slices.Compact(slices.Clone(codes))) != len(codes) {
			t.Errorf("FAIL codes are not distinct and sorted bytewise: %q", got.Stdout)
		}
	default:
		t.Errorf("verdict is not one of the three allowed shapes: %+v", got)
	}
}

// srepTCheck asserts the shape of the verdict and that it is one of the outcomes the row allows.
func srepTCheck(t *testing.T, got srepTOutcome, want []srepTOutcome) {
	t.Helper()
	srepTWellFormed(t, got)
	if slices.Equal(want, srepTAnyRefusal) {
		if got.Code != 1 {
			t.Errorf("evidence that must not pass was accepted: %+v", got)
		}
		return
	}
	if slices.Equal(want, srepTStructural) {
		if got.Code != 1 || got.Stdout != "" || !srepTInvalidLine.MatchString(got.Stderr) {
			t.Errorf("malformed evidence did not get exit 1, empty stdout and one structural diagnostic on stderr: %+v", got)
		}
		return
	}
	if !slices.Contains(want, got) {
		t.Errorf("verdict is none of the %d allowed outcomes; diff against the first (-want +got):\n%s\nall allowed: %+v",
			len(want), gocmp.Diff(want[0], got), want)
	}
}

// srepTReport runs Report over the expanded fixture.
func srepTReport(t *testing.T, log string) (srepTOutcome, bool) {
	t.Helper()
	input := srepTExpand(t, log)
	var stdout, stderr bytes.Buffer
	var got srepTOutcome
	ok := srepTRecover(t, func() { got.Code = Report(strings.NewReader(input), &stdout, &stderr) })
	got.Stdout, got.Stderr = stdout.String(), stderr.String()
	return got, ok
}

// srepTRun runs one row of a verdict table.
func srepTRun(t *testing.T, log string, want []srepTOutcome) {
	t.Helper()
	got, ok := srepTReport(t, log)
	if !ok {
		return
	}
	srepTCheck(t, got, want)
}

// Hand-written member fragments shared by the fixtures.
const (
	srepTDay1  = "2026-11-01T00:00:00Z"
	srepTMid   = "2026-11-02T00:00:00Z"
	srepTDay3  = "2026-11-03T00:00:00Z"
	srepTDay4  = "2026-11-04T00:00:00Z"
	srepTShort = "2026-11-03T23:59:59.999999999Z"

	srepTOff       = `{"key":null,"modelKey":null,"route":"other","enabled":false,"trigger":null,"before":"absent","after":"absent","refused":false,"events":[]}`
	srepTAnthropic = `"backend":"anthropic","provider":null,"model":"claude-sonnet-4-5"`
	srepTCodex     = `"backend":"proxy","provider":"codex","model":"gpt-6.1-sol"`
	srepTOther     = `"backend":"proxy","provider":"other","model":"muse-spark-1.3"`
	srepTGrok      = `"backend":"grok","provider":null,"model":"grok-4.7"`
	srepTOK        = `"status":200,"outcome":"ok","stopReason":"end_turn","inputTokens":12,"outputTokens":3`
	srepT413       = `"status":413,"outcome":"sentry-413","stopReason":null,"inputTokens":null,"outputTokens":null`
)

// srepTNull writes a JSON string, or null for the empty string.
func srepTNull(s string) string {
	if s == "" {
		return "null"
	}
	return `"` + s + `"`
}

// srepTLife is a lifecycle record without the request-open id and without checkpoint counters.
func srepTLife(sup, time, event, worker, cause string, order int) srepTRecord {
	return srepTRecord{sup, time, "lifecycle", `"event":"` + event + `","worker":` + srepTNull(worker) + `,"cause":` + srepTNull(cause) + `,"order":` + strconv.Itoa(order)}
}

// srepTOpen is a request-open record.
func srepTOpen(sup, time, id string, order int) srepTRecord {
	return srepTRecord{sup, time, "lifecycle", `"event":"request-open","worker":null,"cause":null,"order":` + strconv.Itoa(order) + `,"id":"` + id + `"`}
}

// srepTCheckpoint is an orderly supervisor-exit with its three counters.
func srepTCheckpoint(sup, time string, order, requests, records, open int) srepTRecord {
	return srepTRecord{sup, time, "lifecycle", fmt.Sprintf(`"event":"supervisor-exit","worker":null,"cause":"clean","order":%d,"requests":%d,"records":%d,"open":%d`, order, requests, records, open)}
}

// srepTMembers writes the members of a final request record; the compaction value is completed for a
// compaction request and null otherwise.
func srepTMembers(id, session, target, phase, result, trace, deliveries, submissions string) string {
	compaction := "null"
	if phase == "compaction" {
		compaction = `"completed"`
	}
	return `"id":"` + id + `","session":` + srepTNull(session) + `,"agent":null,` + target + `,"phase":"` + phase + `",` + result +
		`,"compaction":` + compaction + `,"sentry":` + trace + `,"deliveries":[` + deliveries + `],"submissions":[` + submissions + `]`
}

// srepTRequest is a final request record of the supervisor sup at the middle of the run, in session-01.
func srepTRequest(id, target, phase, result, trace, deliveries, submissions string) srepTRecord {
	return srepTRecord{"<sup>", srepTMid, "request", srepTMembers(id, "<session-01>", target, phase, result, trace, deliveries, submissions)}
}

// srepTDel is one delivery.
func srepTDel(worker string, order int) string {
	return `{"worker":"` + worker + `","order":` + strconv.Itoa(order) + `}`
}

// srepTSub is one confirmed submission.
func srepTSub(worker string, order int, cause, target string) string {
	return `{"worker":"` + worker + `","order":` + strconv.Itoa(order) + `,"cause":"` + cause + `",` + target + `}`
}

// srepTHead opens a run of supervisor sup, starts worker-a and completes one Anthropic request, one Codex request
// and one Grok compaction, each with one delivery and one first submission: eight records, orders 1 to 11.
func srepTHead(sup, s1, s2, s3 string) []srepTRecord {
	return []srepTRecord{
		srepTLife(sup, "2026-11-01T00:00:00Z", "run-open", "", "", 1),
		srepTLife(sup, "2026-11-01T00:00:01Z", "worker-start", "<worker-a>", "", 2),
		srepTOpen(sup, "2026-11-01T00:00:02Z", "<id-01>", 3),
		{sup, "2026-11-01T00:00:03Z", "request", srepTMembers("<id-01>", s1, srepTAnthropic, "ordinary", srepTOK, srepTOff, srepTDel("<worker-a>", 4), srepTSub("<worker-a>", 5, "first", srepTAnthropic))},
		srepTOpen(sup, "2026-11-01T00:00:04Z", "<id-02>", 6),
		{sup, "2026-11-01T00:00:05Z", "request", srepTMembers("<id-02>", s2, srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-a>", 7), srepTSub("<worker-a>", 8, "first", srepTCodex))},
		srepTOpen(sup, "2026-11-01T00:00:06Z", "<id-03>", 9),
		{sup, "2026-11-01T00:00:07Z", "request", srepTMembers("<id-03>", s3, srepTGrok, "compaction", srepTOK, srepTOff, srepTDel("<worker-a>", 10), srepTSub("<worker-a>", 11, "first", srepTGrok))},
	}
}

// srepTTail stops worker and then the supervisor: a stop-request for the worker, its requested exit, a
// stop-request for the supervisor at time at, and the checkpoint at time end; orders order to order+3.
func srepTTail(sup, worker, at, end string, order, requests, records int) []srepTRecord {
	return []srepTRecord{
		srepTLife(sup, at, "stop-request", worker, "", order),
		srepTLife(sup, at, "worker-exit", worker, "requested", order+1),
		srepTLife(sup, at, "stop-request", "", "", order+2),
		srepTCheckpoint(sup, end, order+3, requests, records, 0),
	}
}

// srepTBase is one run of supervisor sup over exactly 72 hours in one session: the head, the scenario
// records, and the tail that stops worker.
func srepTBase(scenario []srepTRecord, worker string, order, requests, records int) string {
	return srepTLog("<run>", slices.Concat(srepTHead("<sup>", "<session-01>", "<session-01>", "<session-01>"), scenario, srepTTail("<sup>", worker, srepTDay3, srepTDay4, order, requests, records))...)
}

// srepTValid is the smallest passing evidence: one session over exactly 72 hours, one Anthropic, one Codex
// and one compaction request.
func srepTValid() string { return srepTBase(nil, "<worker-a>", 12, 3, 12) }

// srepTSessions is a run of the given identifier with n completed requests in the n distinct sessions
// starting at first, ending at end. The three head requests are followed by Anthropic requests, each with
// a request-open, one delivery and one first submission, in steps of three orders.
func srepTSessions(run string, first, n int, end string) string {
	session := func(k int) string { return fmt.Sprintf("<session-%02d>", first+k-1) }
	records := srepTHead("<sup>", session(1), session(2), session(3))
	order := 12
	for k := 4; k <= n; k++ {
		id := fmt.Sprintf("<id-%02d>", k)
		records = append(records,
			srepTOpen("<sup>", "2026-11-01T00:10:00Z", id, order),
			srepTRecord{"<sup>", "2026-11-01T00:10:00Z", "request", srepTMembers(id, session(k), srepTAnthropic, "ordinary", srepTOK, srepTOff, srepTDel("<worker-a>", order+1), srepTSub("<worker-a>", order+2, "first", srepTAnthropic))})
		order += 3
	}
	records = append(records, srepTTail("<sup>", "<worker-a>", "2026-11-01T00:20:00Z", end, order, n, len(records)+4)...)
	return srepTLog(run, records...)
}

// srepTSimple is a scenario of one Codex request extra on worker-a with the given result and submissions, delivered at
// order 13 after its request-open at 12, with submissions starting at order 14.
func srepTSimple(target, phase, result string, submissions ...string) []srepTRecord {
	return []srepTRecord{
		srepTOpen("<sup>", srepTMid, "<extra>", 12),
		srepTRequest("<extra>", target, phase, result, srepTOff, srepTDel("<worker-a>", 13), strings.Join(submissions, ",")),
	}
}

// srepTLarge is the smallest passing evidence plus Codex request extra, whose sentry trace holds an
// admission and then ignored zero usage observations in legal logical order, as many as keep the expanded
// request record at or below size; adding one more observation would exceed it, so the record is less than
// one additional observation below size. Every observation leaves the latch absent.
func srepTLarge(size int) string {
	build := func(n int) (string, int) {
		events := []string{srepTAdm(14, "absent", "absent", false)}
		for i := range n {
			events = append(events, srepTEvent(16+i, "<worker-a>", "<key-a>", "gpt-6.1-sol", "usage", "0", false, 1000, "absent", "absent", false))
		}
		log := srepTBase([]srepTRecord{
			srepTOpen("<sup>", srepTMid, "<extra>", 12),
			srepTRequest("<extra>", srepTCodex, "ordinary", srepTOK, srepTTrace(1000, "absent", "absent", false, events...), srepTDel("<worker-a>", 13), srepTSub("<worker-a>", 15, "first", srepTCodex)),
		}, "<worker-a>", 16+n, 4, 14)
		// The request is the tenth record: eight head records and its request-open come first.
		return log, len(strings.Split(srepTTokens.Replace(log), "\n")[9])
	}
	_, one := build(1)
	_, two := build(2)
	n := 1 + (size-one)/(two-one)
	log, length := build(n)
	for length > size {
		n--
		log, length = build(n)
	}
	for {
		next, l := build(n + 1)
		if l > size {
			return log
		}
		n, log = n+1, next
	}
}

func TestReport(t *testing.T) {
	valid := srepTValid()
	pass3 := []srepTOutcome{srepTPassed("shadow report: PASS sessions=1 requests=3\n")}
	pass4 := []srepTOutcome{srepTPassed("shadow report: PASS sessions=1 requests=4\n")}
	failCoverage := []srepTOutcome{srepTFailed("shadow report: FAIL coverage\n")}
	failDuration := []srepTOutcome{srepTFailed("shadow report: FAIL duration-or-sessions\n")}
	failExits := []srepTOutcome{srepTFailed("shadow report: FAIL exits\n")}
	failRelay := []srepTOutcome{srepTFailed("shadow report: FAIL relay\n")}
	failSubmissions := []srepTOutcome{srepTFailed("shadow report: FAIL submissions\n")}
	invalid := func(code string) []srepTOutcome {
		return []srepTOutcome{srepTInvalid("model-gateway: invalid shadow evidence: " + code + "\n")}
	}
	// A restart: supervisor sup stops at a checkpoint with no open request, and supervisor next-sup continues the
	// same run with the next seq and order and completes one more request.
	restart := func(second string) string {
		return srepTLog("<run>", slices.Concat(
			srepTHead("<sup>", "<session-01>", "<session-01>", "<session-01>"),
			srepTTail("<sup>", "<worker-a>", "2026-11-02T00:00:00Z", "2026-11-02T00:00:01Z", 12, 3, 12),
			[]srepTRecord{
				srepTLife(second, srepTDay3, "worker-start", "<worker-b>", "", 16),
				srepTOpen(second, srepTDay3, "<extra>", 17),
				{second, srepTDay3, "request", srepTMembers("<extra>", "<session-01>", srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-b>", 18), srepTSub("<worker-b>", 19, "first", srepTCodex))},
			},
			srepTTail(second, "<worker-b>", srepTDay3, srepTDay4, 20, 4, 19),
		)...)
	}
	// A relay scenario: worker-b starts, request extra is delivered to worker-a and later to worker-b, with the given records
	// between and after.
	relay := func(records ...srepTRecord) []srepTRecord {
		return slices.Concat([]srepTRecord{srepTLife("<sup>", srepTMid, "worker-start", "<worker-b>", "", 12)}, records)
	}

	// lone, when set, is the input of the row with one defect removed; its verdict must be a structural
	// refusal, and the row's own input must yield the higher-ranked of that code and schema.
	tests := map[string]struct {
		log  string
		want []srepTOutcome
		lone string
	}{
		// Session and duration threshold. One session over exactly 72 hours passes, because the threshold
		// is inclusive; a reader that requires more than 72 hours fails here.
		"success: one session over exactly 72 hours": {log: valid, want: pass3},
		// One nanosecond less is below the threshold; a reader that rounds the elapsed time to seconds or
		// counts calendar days passes it.
		"error: one session just below 72 hours": {
			log:  srepTLog("<run>", slices.Concat(srepTHead("<sup>", "<session-01>", "<session-01>", "<session-01>"), srepTTail("<sup>", "<worker-a>", srepTDay3, srepTShort, 12, 3, 12))...),
			want: failDuration,
		},
		// Twenty distinct sessions pass without the duration. A reader that demands both branches fails.
		"success: twenty sessions within one hour": {
			log:  srepTSessions("<run>", 1, 20, "2026-11-01T01:00:00Z"),
			want: []srepTOutcome{srepTPassed("shadow report: PASS sessions=20 requests=20\n")},
		},
		// Twenty sessions with a gateway fault: the session branch replaces only the duration, every other
		// predicate still applies. A reader that passes on twenty sessions alone passes it.
		"error: twenty sessions with a gateway fault": {
			log: srepTEdit(t, srepTSessions("<run>", 1, 20, "2026-11-01T01:00:00Z"), 1, `"id":"<id-20>","session":"<session-20>","agent":null,`+srepTAnthropic+`,"phase":"ordinary","status":200,"outcome":"ok"`,
				`"id":"<id-20>","session":"<session-20>","agent":null,`+srepTAnthropic+`,"phase":"ordinary","status":502,"outcome":"gateway-fault"`),
			want: []srepTOutcome{srepTFailed("shadow report: FAIL fault\n")},
		},
		// Nineteen sessions just below 72 hours meet neither branch. A reader whose session threshold is off
		// by one passes it.
		"error: nineteen sessions just below 72 hours": {log: srepTSessions("<run>", 1, 19, srepTShort), want: failDuration},
		// Nineteen sessions at exactly 72 hours pass on the duration branch alone.
		"success: nineteen sessions over exactly 72 hours": {
			log:  srepTSessions("<run>", 1, 19, srepTDay4),
			want: []srepTOutcome{srepTPassed("shadow report: PASS sessions=19 requests=19\n")},
		},
		// Twenty requests in nineteen distinct sessions. A reader that counts requests instead of unique
		// session hashes passes it.
		"error: twenty requests in nineteen sessions": {
			log:  srepTEdit(t, srepTSessions("<run>", 1, 20, "2026-11-01T01:00:00Z"), 1, `"id":"<id-20>","session":"<session-20>"`, `"id":"<id-20>","session":"<session-19>"`),
			want: failDuration,
		},
		// A request without a session hash does not count. A reader that counts null as a session passes it.
		"error: a null session does not count": {
			log:  srepTEdit(t, srepTSessions("<run>", 1, 20, "2026-11-01T01:00:00Z"), 1, `"id":"<id-20>","session":"<session-20>"`, `"id":"<id-20>","session":null`),
			want: failDuration,
		},

		// Coverage. Each required kind of request is removed on its own; a reader that does not require it
		// passes the row.
		"error: no Anthropic model request": {log: srepTEdit(t, valid, 2, srepTAnthropic, srepTGrok), want: failCoverage},
		"error: no Codex model request":     {log: srepTEdit(t, valid, 2, srepTCodex, srepTAnthropic), want: failCoverage},
		"error: no compaction": {
			log:  srepTEdit(t, srepTEdit(t, valid, 1, `"phase":"compaction"`, `"phase":"ordinary"`), 1, `"compaction":"completed"`, `"compaction":null`),
			want: failCoverage,
		},
		// A proxy request to a provider other than Codex is not Codex coverage. A reader that credits any
		// proxy request passes it.
		"error: proxy request not to Codex": {log: srepTEdit(t, valid, 2, srepTCodex, srepTOther), want: failCoverage},

		// Outcomes. A relayed upstream error and a client abort are not gateway faults; a reader that fails
		// them, or that passes a gateway fault, fails a row.
		"success: upstream error relayed": {
			log: srepTBase(srepTSimple(srepTCodex, "ordinary", `"status":500,"outcome":"upstream-error-relayed","stopReason":null,"inputTokens":null,"outputTokens":null`,
				srepTSub("<worker-a>", 14, "first", srepTCodex)), "<worker-a>", 15, 4, 14),
			want: pass4,
		},
		"success: ok": {
			log:  srepTBase(srepTSimple(srepTCodex, "ordinary", srepTOK, srepTSub("<worker-a>", 14, "first", srepTCodex)), "<worker-a>", 15, 4, 14),
			want: pass4,
		},
		"error: gateway fault": {
			log: srepTBase(srepTSimple(srepTCodex, "ordinary", `"status":502,"outcome":"gateway-fault","stopReason":null,"inputTokens":null,"outputTokens":null`,
				srepTSub("<worker-a>", 14, "first", srepTCodex)), "<worker-a>", 15, 4, 14),
			want: []srepTOutcome{srepTFailed("shadow report: FAIL fault\n")},
		},
		// Zero tokens are a value, not an absence. A reader that treats zero as missing refuses it.
		"success: zero token counts": {
			log: srepTBase(srepTSimple(srepTCodex, "ordinary", `"status":200,"outcome":"ok","stopReason":"end_turn","inputTokens":0,"outputTokens":0`,
				srepTSub("<worker-a>", 14, "first", srepTCodex)), "<worker-a>", 15, 4, 14),
			want: pass4,
		},

		// Submission causes on one delivery. A second first is not an allowed later cause; a reader that
		// only checks the first submission passes it. The contract fixes the refusal, not its code.
		"error: a second first submission": {
			log:  srepTBase(srepTSimple(srepTCodex, "ordinary", srepTOK, srepTSub("<worker-a>", 14, "first", srepTCodex), srepTSub("<worker-a>", 15, "first", srepTCodex)), "<worker-a>", 16, 4, 14),
			want: srepTAnyRefusal,
		},
		// The first submission must be first. A reader that accepts any allowlisted cause first passes it.
		// The contract fixes the refusal, not its code.
		"error: the first submission is a retry": {
			log:  srepTBase(srepTSimple(srepTCodex, "ordinary", srepTOK, srepTSub("<worker-a>", 14, "upgrade-retry", srepTCodex)), "<worker-a>", 15, 4, 14),
			want: srepTAnyRefusal,
		},
		// A cause outside the closed wire list is a schema error, which ranks before every predicate. A reader
		// that treats an unknown cause as an ordinary retry, or reports it as a failed predicate, fails it.
		"error: an unknown retry cause": {
			log:  srepTBase(srepTSimple(srepTCodex, "ordinary", srepTOK, srepTSub("<worker-a>", 14, "first", srepTCodex), srepTSub("<worker-a>", 15, "retry", srepTCodex)), "<worker-a>", 16, 4, 14),
			want: invalid("schema"),
		},
		// The proxy's upgrade and compaction retries stay on the delivery of the first submission. A reader
		// that refuses every retry cause, or every retry on the proxy, fails these two rows.
		"success: proxy upgrade retry on the same delivery": {
			log:  srepTBase(srepTSimple(srepTCodex, "ordinary", srepTOK, srepTSub("<worker-a>", 14, "first", srepTCodex), srepTSub("<worker-a>", 15, "upgrade-retry", srepTCodex)), "<worker-a>", 16, 4, 14),
			want: pass4,
		},
		"success: proxy compaction retry on the same delivery": {
			log:  srepTBase(srepTSimple(srepTCodex, "compaction", srepTOK, srepTSub("<worker-a>", 14, "first", srepTCodex), srepTSub("<worker-a>", 15, "compaction-retry", srepTCodex)), "<worker-a>", 16, 4, 14),
			want: pass4,
		},
		// Native Grok and Anthropic have no upgrade or compaction retry. A reader that allows a retry cause
		// on every backend passes these.
		"error: upgrade retry on native Grok": {
			log:  srepTBase(srepTSimple(srepTGrok, "ordinary", srepTOK, srepTSub("<worker-a>", 14, "first", srepTGrok), srepTSub("<worker-a>", 15, "upgrade-retry", srepTGrok)), "<worker-a>", 16, 4, 14),
			want: failSubmissions,
		},
		"error: upgrade retry on Anthropic": {
			log:  srepTBase(srepTSimple(srepTAnthropic, "ordinary", srepTOK, srepTSub("<worker-a>", 14, "first", srepTAnthropic), srepTSub("<worker-a>", 15, "upgrade-retry", srepTAnthropic)), "<worker-a>", 16, 4, 14),
			want: failSubmissions,
		},
		"error: compaction retry on native Grok": {
			log:  srepTBase(srepTSimple(srepTGrok, "compaction", srepTOK, srepTSub("<worker-a>", 14, "first", srepTGrok), srepTSub("<worker-a>", 15, "compaction-retry", srepTGrok)), "<worker-a>", 16, 4, 14),
			want: failSubmissions,
		},
		"error: compaction retry on Anthropic": {
			log:  srepTBase(srepTSimple(srepTAnthropic, "compaction", srepTOK, srepTSub("<worker-a>", 14, "first", srepTAnthropic), srepTSub("<worker-a>", 15, "compaction-retry", srepTAnthropic)), "<worker-a>", 16, 4, 14),
			want: failSubmissions,
		},
		// A compaction retry needs a compaction request. A reader that checks only the backend passes it.
		"error: compaction retry on an ordinary proxy request": {
			log:  srepTBase(srepTSimple(srepTCodex, "ordinary", srepTOK, srepTSub("<worker-a>", 14, "first", srepTCodex), srepTSub("<worker-a>", 15, "compaction-retry", srepTCodex)), "<worker-a>", 16, 4, 14),
			want: failSubmissions,
		},
		// An upgrade retry on a later delivery leaves its delivery. A reader that checks only the cause name
		// passes it. The contract fixes the refusal, not its code.
		"error: upgrade retry on a later delivery": {
			log: srepTBase(relay(
				srepTOpen("<sup>", srepTMid, "<extra>", 13),
				srepTLife("<sup>", srepTMid, "restart-request", "<worker-a>", "", 16),
				srepTLife("<sup>", srepTMid, "worker-exit", "<worker-a>", "requested", 17),
				srepTRequest("<extra>", srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-a>", 14)+","+srepTDel("<worker-b>", 18),
					srepTSub("<worker-a>", 15, "first", srepTCodex)+","+srepTSub("<worker-b>", 19, "upgrade-retry", srepTCodex)),
			), "<worker-b>", 20, 4, 17),
			want: srepTAnyRefusal,
		},

		// Relay resends. A resend needs an exit of the first delivery's worker strictly between the two
		// deliveries. A reader that accepts the cause without the exit passes the first row.
		"error: relay resend without an exit": {
			log: srepTBase(relay(
				srepTOpen("<sup>", srepTMid, "<extra>", 13),
				srepTRequest("<extra>", srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-a>", 14)+","+srepTDel("<worker-b>", 16),
					srepTSub("<worker-a>", 15, "first", srepTCodex)+","+srepTSub("<worker-b>", 17, "relay-resend", srepTCodex)),
				srepTLife("<sup>", srepTMid, "stop-request", "<worker-a>", "", 18),
				srepTLife("<sup>", srepTMid, "worker-exit", "<worker-a>", "requested", 19),
			), "<worker-b>", 20, 4, 17),
			want: failRelay,
		},
		// The exit between the deliveries is another worker's. A reader that accepts any exit passes it.
		"error: relay resend after another worker's exit": {
			log: srepTBase(relay(
				srepTLife("<sup>", srepTMid, "worker-start", "<worker-c>", "", 13),
				srepTOpen("<sup>", srepTMid, "<extra>", 14),
				srepTLife("<sup>", srepTMid, "stop-request", "<worker-c>", "", 17),
				srepTLife("<sup>", srepTMid, "worker-exit", "<worker-c>", "requested", 18),
				srepTRequest("<extra>", srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-a>", 15)+","+srepTDel("<worker-b>", 19),
					srepTSub("<worker-a>", 16, "first", srepTCodex)+","+srepTSub("<worker-b>", 20, "relay-resend", srepTCodex)),
				srepTLife("<sup>", srepTMid, "stop-request", "<worker-a>", "", 21),
				srepTLife("<sup>", srepTMid, "worker-exit", "<worker-a>", "requested", 22),
			), "<worker-b>", 23, 4, 20),
			want: failRelay,
		},
		// The first worker exits after the second delivery. A reader that only requires the exit before the
		// resend submission passes it.
		"error: relay resend with the exit after the second delivery": {
			log: srepTBase(relay(
				srepTOpen("<sup>", srepTMid, "<extra>", 13),
				srepTLife("<sup>", srepTMid, "restart-request", "<worker-a>", "", 17),
				srepTLife("<sup>", srepTMid, "worker-exit", "<worker-a>", "requested", 18),
				srepTRequest("<extra>", srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-a>", 14)+","+srepTDel("<worker-b>", 16),
					srepTSub("<worker-a>", 15, "first", srepTCodex)+","+srepTSub("<worker-b>", 19, "relay-resend", srepTCodex)),
			), "<worker-b>", 20, 4, 17),
			want: failRelay,
		},
		// Both deliveries went to the same worker generation. A reader that does not require a distinct
		// worker passes it.
		"error: relay resend to the same worker": {
			log: srepTBase([]srepTRecord{
				srepTOpen("<sup>", srepTMid, "<extra>", 12),
				srepTRequest("<extra>", srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-a>", 13)+","+srepTDel("<worker-a>", 15),
					srepTSub("<worker-a>", 14, "first", srepTCodex)+","+srepTSub("<worker-a>", 16, "relay-resend", srepTCodex)),
			}, "<worker-a>", 17, 4, 14),
			want: failRelay,
		},

		// Exits and their intents. An intent recorded after the exit does not precede it; a reader that only
		// looks for an intent anywhere in the generation passes it.
		"error: stop intent after the worker exit": {
			log: srepTLog("<run>", slices.Concat(srepTHead("<sup>", "<session-01>", "<session-01>", "<session-01>"), []srepTRecord{
				srepTLife("<sup>", srepTDay3, "worker-exit", "<worker-a>", "requested", 12),
				srepTLife("<sup>", srepTDay3, "stop-request", "<worker-a>", "", 13),
				srepTLife("<sup>", srepTDay3, "stop-request", "", "", 14),
				srepTCheckpoint("<sup>", srepTDay4, 15, 3, 12, 0),
			})...),
			want: failExits,
		},
		// A restart intent consumed by one exit cannot excuse a later crash. A reader that does not consume
		// intents, or that ignores the worker an intent names, passes it.
		"error: stale consumed restart before a crash": {
			log: srepTLog("<run>", slices.Concat(srepTHead("<sup>", "<session-01>", "<session-01>", "<session-01>"), []srepTRecord{
				srepTLife("<sup>", srepTMid, "restart-request", "<worker-a>", "", 12),
				srepTLife("<sup>", srepTMid, "worker-exit", "<worker-a>", "requested", 13),
				srepTLife("<sup>", srepTMid, "worker-start", "<worker-b>", "", 14),
				srepTLife("<sup>", srepTDay3, "worker-exit", "<worker-b>", "crash", 15),
				srepTLife("<sup>", srepTDay3, "stop-request", "", "", 16),
				srepTCheckpoint("<sup>", srepTDay4, 17, 3, 14, 0),
			})...),
			want: failExits,
		},
		// worker-a exits after an intent that names worker-b; worker-a's own intent comes only after its exit, before worker-b's
		// exit. A reader that ignores the named worker pairs each exit with the other's intent and passes it.
		"error: stop intent for another worker": {
			log: srepTLog("<run>", slices.Concat(srepTHead("<sup>", "<session-01>", "<session-01>", "<session-01>"), []srepTRecord{
				srepTLife("<sup>", srepTMid, "worker-start", "<worker-b>", "", 12),
				srepTLife("<sup>", srepTDay3, "stop-request", "<worker-b>", "", 13),
				srepTLife("<sup>", srepTDay3, "worker-exit", "<worker-a>", "requested", 14),
				srepTLife("<sup>", srepTDay3, "stop-request", "<worker-a>", "", 15),
				srepTLife("<sup>", srepTDay3, "worker-exit", "<worker-b>", "requested", 16),
				srepTLife("<sup>", srepTDay3, "stop-request", "", "", 17),
				srepTCheckpoint("<sup>", srepTDay4, 18, 3, 15, 0),
			})...),
			want: failExits,
		},
		// A supervisor exit while its worker never exited. A reader that does not require every worker of
		// the generation to have exited passes it.
		"error: supervisor exit with a live worker": {
			log: srepTLog("<run>", slices.Concat(srepTHead("<sup>", "<session-01>", "<session-01>", "<session-01>"), []srepTRecord{
				srepTLife("<sup>", srepTDay3, "stop-request", "", "", 12),
				srepTCheckpoint("<sup>", srepTDay4, 13, 3, 10, 0),
			})...),
			want: failExits,
		},
		// A supervisor exit without its own intent. A reader that lets the worker's intent cover the
		// supervisor passes it.
		"error: supervisor exit without an intent": {
			log: srepTLog("<run>", slices.Concat(srepTHead("<sup>", "<session-01>", "<session-01>", "<session-01>"), []srepTRecord{
				srepTLife("<sup>", srepTDay3, "stop-request", "<worker-a>", "", 12),
				srepTLife("<sup>", srepTDay3, "worker-exit", "<worker-a>", "requested", 13),
				srepTCheckpoint("<sup>", srepTDay4, 14, 3, 11, 0),
			})...),
			want: failExits,
		},
		// The intent of an earlier generation does not cover an exit in the next one. sup leaves an unused
		// supervisor intent; next-sup exits without one. A reader that matches intents across generations passes it.
		"error: stop intent from an earlier generation": {
			log: srepTLog("<run>", slices.Concat(srepTHead("<sup>", "<session-01>", "<session-01>", "<session-01>"), []srepTRecord{
				srepTLife("<sup>", srepTMid, "stop-request", "<worker-a>", "", 12),
				srepTLife("<sup>", srepTMid, "worker-exit", "<worker-a>", "requested", 13),
				srepTLife("<sup>", srepTMid, "stop-request", "", "", 14),
				srepTLife("<sup>", srepTMid, "restart-request", "", "", 15),
				srepTCheckpoint("<sup>", "2026-11-02T00:00:01Z", 16, 3, 13, 0),
				srepTLife("<next-sup>", srepTDay3, "worker-start", "<worker-b>", "", 17),
				srepTLife("<next-sup>", srepTDay3, "stop-request", "<worker-b>", "", 18),
				srepTLife("<next-sup>", srepTDay3, "worker-exit", "<worker-b>", "requested", 19),
				srepTCheckpoint("<next-sup>", srepTDay4, 20, 3, 17, 0),
			})...),
			want: failExits,
		},

		// Restart. After a checkpoint with no open request a fresh supervisor generation continues the same
		// run, seq and order. A reader that requires one generation per run, or a new run-open, refuses it.
		"success: restart after a checkpoint with no open request": {log: restart("<next-sup>"), want: pass4},
		// The restart reuses the stopped generation. A reader that does not track closed generations passes it.
		"error: restart reuses the supervisor generation": {log: restart("<sup>"), want: failExits},
		// sup ends without a supervisor exit and next-sup continues. A reader that accepts an unsealed earlier
		// generation passes it.
		"error: restart without the earlier supervisor exit": {
			log: srepTLog("<run>", slices.Concat(srepTHead("<sup>", "<session-01>", "<session-01>", "<session-01>"), []srepTRecord{
				srepTLife("<sup>", srepTMid, "stop-request", "<worker-a>", "", 12),
				srepTLife("<sup>", srepTMid, "worker-exit", "<worker-a>", "requested", 13),
				srepTLife("<next-sup>", srepTDay3, "worker-start", "<worker-b>", "", 14),
				srepTOpen("<next-sup>", srepTDay3, "<extra>", 15),
				{"<next-sup>", srepTDay3, "request", srepTMembers("<extra>", "<session-01>", srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-b>", 16), srepTSub("<worker-b>", 17, "first", srepTCodex))},
			}, srepTTail("<next-sup>", "<worker-b>", srepTDay3, srepTDay4, 18, 4, 17))...),
			want: failExits,
		},
		// The second generation starts seq again at 1. A reader that checks seq per generation passes it.
		"error: restart restarts the sequence": {
			log: srepTLog("<run>", slices.Concat(srepTHead("<sup>", "<session-01>", "<session-01>", "<session-01>"), srepTTail("<sup>", "<worker-a>", srepTMid, "2026-11-02T00:00:01Z", 12, 3, 12))...) +
				srepTLog("<run>", slices.Concat([]srepTRecord{
					srepTLife("<next-sup>", srepTDay3, "worker-start", "<worker-b>", "", 16),
				}, srepTTail("<next-sup>", "<worker-b>", srepTDay3, srepTDay4, 17, 3, 5))...),
			want: invalid("sequence"),
		},

		// Completeness. The final record is not a checkpoint; a reader that accepts a log without an orderly
		// end passes it.
		"error: final record is not a checkpoint": {
			log:  srepTLog("<run>", slices.Concat(srepTHead("<sup>", "<session-01>", "<session-01>", "<session-01>"), srepTTail("<sup>", "<worker-a>", srepTDay3, srepTDay4, 12, 3, 12)[:3])...),
			want: invalid("incomplete"),
		},
		// A request-open without its final record, with a checkpoint that counts it as open. A reader that
		// only checks the last record's shape passes it.
		"error: unmatched request-open counted open": {
			log:  srepTEdit(t, srepTBase([]srepTRecord{srepTOpen("<sup>", srepTMid, "<extra>", 12)}, "<worker-a>", 13, 3, 13), 1, `"open":0}`, `"open":1}`),
			want: invalid("incomplete"),
		},
		// The same, with a checkpoint that claims no open request. A reader that trusts the counter passes it.
		"error: unmatched request-open counted closed": {
			log:  srepTBase([]srepTRecord{srepTOpen("<sup>", srepTMid, "<extra>", 12)}, "<worker-a>", 13, 3, 13),
			want: invalid("incomplete"),
		},
		// Corrupt checkpoint counters. A reader that does not recount completions or records passes them.
		"error: checkpoint counts one request too many": {
			log:  srepTEdit(t, valid, 1, `"requests":3,"records":12`, `"requests":4,"records":12`),
			want: invalid("incomplete"),
		},
		"error: checkpoint records differ from its seq": {
			log:  srepTEdit(t, valid, 1, `"records":12,`, `"records":11,`),
			want: invalid("incomplete"),
		},

		// Schema. Required members, members admitted only by one event, allowed values and unknown members.
		// A reader that decodes into a struct and ignores what does not fit passes these.
		"error: checkpoint without its open counter": {log: srepTEdit(t, valid, 1, `,"open":0}`, `}`), want: invalid("schema")},
		"error: counter on a worker exit": {
			log:  srepTEdit(t, valid, 1, `"worker-exit","worker":"<worker-a>","cause":"requested","order":13`, `"worker-exit","worker":"<worker-a>","cause":"requested","order":13,"requests":3`),
			want: invalid("schema"),
		},
		"error: id on run-open": {
			log:  srepTEdit(t, valid, 1, `"event":"run-open","worker":null,"cause":null,"order":1`, `"event":"run-open","worker":null,"cause":null,"order":1,"id":"<req-1>"`),
			want: invalid("schema"),
		},
		"error: cause on a worker start": {
			log:  srepTEdit(t, valid, 1, `"event":"worker-start","worker":"<worker-a>","cause":null`, `"event":"worker-start","worker":"<worker-a>","cause":"clean"`),
			want: invalid("schema"),
		},
		"error: unknown member":       {log: srepTEdit(t, valid, 1, `"kind":"request","id":"<id-01>"`, `"kind":"request","note":"x","id":"<id-01>"`), want: invalid("schema")},
		"error: unknown event":        {log: srepTEdit(t, valid, 1, `"event":"worker-start"`, `"event":"worker-pause"`), want: invalid("schema")},
		"error: unknown kind":         {log: srepTEdit(t, valid, 1, `"kind":"lifecycle","event":"worker-start"`, `"kind":"heartbeat","event":"worker-start"`), want: invalid("schema")},
		"error: unknown version":      {log: srepTEdit(t, valid, 1, `{"v":1,"run":"<run>","supervisor":"<sup>","seq":1,`, `{"v":2,"run":"<run>","supervisor":"<sup>","seq":1,`), want: invalid("schema")},
		"error: negative token count": {log: srepTEdit(t, valid, 3, `"inputTokens":12,`, `"inputTokens":-1,`), want: invalid("schema")},
		"error: status as a string":   {log: srepTEdit(t, valid, 3, `"status":200,`, `"status":"200",`), want: invalid("schema")},
		"error: unknown backend":      {log: srepTEdit(t, valid, 2, srepTGrok, `"backend":"openai","provider":null,"model":"grok-4.7"`), want: invalid("schema")},

		// Sequence. A gap and a repeat in seq. A reader that does not check contiguity passes them; the gap
		// also makes the checkpoint's records counter disagree, and sequence ranks before incomplete.
		"error: gap in seq":   {log: srepTEdit(t, valid, 1, `"seq":12,`, `"seq":13,`), want: invalid("sequence")},
		"error: repeated seq": {log: srepTEdit(t, valid, 1, `"seq":12,`, `"seq":11,`), want: invalid("sequence")},
		// An absent required seq member is a schema error. A reader that numbers records by position, or
		// reports a continuity break, fails it.
		"error: missing seq": {
			log:  srepTEdit(t, valid, 1, `"seq":3,`, ``),
			want: invalid("schema"),
		},

		// Framing. An empty file has its own code. A final line without its newline, cut or not, is a partial
		// final line; the contract refuses it as malformed input without naming the code, and every row here
		// classifies it the same way: exit 1, empty stdout and one structural diagnostic. A reader that
		// accepts a torn or unparseable line, reports one as a failed predicate, or reports an empty file as
		// anything but empty, fails one of these rows.
		"error: empty file": {log: "", want: invalid("empty")},
		"error: final line without its newline": {
			log:  strings.TrimSuffix(valid, "\n"),
			want: srepTStructural,
		},
		"error: final line cut inside the record": {
			log:  valid[:len(valid)-20],
			want: srepTStructural,
		},
		"error: line that is not JSON": {
			log:  srepTEdit(t, valid, 1, "\n"+`{"v":1,"run":"<run>","supervisor":"<sup>","seq":5,`, "\n"+`{"v":1,`+"\n"+`{"v":1,"run":"<run>","supervisor":"<sup>","seq":5,`),
			want: srepTStructural,
		},
		// Record size. One request record of valid compact JSON, its sentry trace padded with ignored zero
		// usage observations in legal order, is between 512 and 812 bytes above one mebibyte; its control is
		// between 512 and 812 bytes below, so neither depends on whether the limit counts the newline. A
		// reader with no record-size limit passes the first; one that refuses large valid records fails the
		// second. An exceeded limit is malformed input; the contract does not name its code.
		"error: valid record just above one mebibyte":   {log: srepTLarge(1<<20 + 812), want: srepTStructural},
		"success: valid record just below one mebibyte": {log: srepTLarge(1<<20 - 512), want: pass4},

		// Decoding of nested members, nullable members, arrays, identifiers and times. A permissive decoder
		// passes each error row. Each is malformed input, so the refusal is structural; the contract does not
		// name its code. A supervisor generation in
		// canonical UUID form is valid, and a reader that accepts only 32 hex digits fails that row.
		"error: duplicate member inside the sentry trace": {
			log:  srepTEdit(t, valid, 1, `"compaction":"completed","sentry":{"key":null,"modelKey":null,"route":"other"`, `"compaction":"completed","sentry":{"key":null,"modelKey":null,"route":"other","route":"other"`),
			want: srepTStructural,
		},
		"error: required nullable member omitted": {
			log:  srepTEdit(t, valid, 1, `"outcome":"ok","stopReason":"end_turn","inputTokens":12,"outputTokens":3,"compaction":"completed"`, `"outcome":"ok","inputTokens":12,"outputTokens":3,"compaction":"completed"`),
			want: srepTStructural,
		},
		"error: null array": {
			log:  srepTEdit(t, valid, 1, `"compaction":"completed","sentry":`+srepTOff, `"compaction":"completed","sentry":`+strings.Replace(srepTOff, `"events":[]`, `"events":null`, 1)),
			want: srepTStructural,
		},
		"error: malformed session hash": {
			log:  srepTEdit(t, valid, 1, `"id":"<id-01>","session":"<session-01>"`, `"id":"<id-01>","session":"`+strings.Repeat("d", 63)+`"`),
			want: srepTStructural,
		},
		"error: malformed worker generation": {
			log:  strings.ReplaceAll(valid, "<worker-a>", strings.Repeat("b", 31)),
			want: srepTStructural,
		},
		"error: time not in UTC": {
			log:  srepTEdit(t, valid, 1, `"time":"2026-11-01T00:00:03Z"`, `"time":"2026-11-01T09:00:03+09:00"`),
			want: srepTStructural,
		},
		"success: supervisor generation as a canonical UUID": {
			log:  strings.ReplaceAll(valid, "<sup>", "123e4567-e89b-42d3-a456-426614174000"),
			want: pass3,
		},

		// Structural priority. A repeated seq early and an unknown member late report schema, which ranks
		// before sequence; a reader that reports the first problem it meets prints sequence.
		"error: schema ranks before sequence": {
			log:  srepTEdit(t, srepTEdit(t, valid, 1, `"seq":2,`, `"seq":3,`), 1, `"open":0}`, `"open":0,"note":"x"}`),
			want: invalid("schema"),
		},
		// A final line without its newline alone, and the same input with an unknown member as well. The
		// contract leaves open which structural code the partial final line alone yields; whatever it is, the
		// structural priority empty, framing, schema, sequence, incomplete decides the combined input: it
		// yields the higher-ranked of that code and schema. A reader that reports the lower-ranked defect of
		// the two fails it.
		"error: partial final line with a schema defect reports the higher-ranked code": {
			log:  strings.TrimSuffix(srepTEdit(t, valid, 1, `"kind":"request","id":"<id-01>"`, `"kind":"request","note":"x","id":"<id-01>"`), "\n"),
			lone: strings.TrimSuffix(valid, "\n"),
		},
		// A gateway fault in evidence that is incomplete: structural corruption takes priority over a
		// failed predicate, so stdout stays empty.
		"error: incomplete ranks before a failed predicate": {
			log: srepTBase([]srepTRecord{
				srepTOpen("<sup>", srepTMid, "<extra>", 12),
				srepTRequest("<extra>", srepTCodex, "ordinary", `"status":502,"outcome":"gateway-fault","stopReason":null,"inputTokens":null,"outputTokens":null`, srepTOff, srepTDel("<worker-a>", 13), srepTSub("<worker-a>", 14, "first", srepTCodex)),
				srepTOpen("<sup>", srepTMid, "<req-1>", 15),
			}, "<worker-a>", 16, 4, 15),
			want: invalid("incomplete"),
		},
		// Several failed predicates are printed once each, sorted bytewise. A reader that prints them in the
		// order it found them prints another line.
		"error: three failed predicates sorted": {
			log: srepTEdit(t, srepTBase(srepTSimple(srepTGrok, "ordinary", `"status":502,"outcome":"gateway-fault","stopReason":null,"inputTokens":null,"outputTokens":null`,
				srepTSub("<worker-a>", 14, "first", srepTGrok), srepTSub("<worker-a>", 15, "upgrade-retry", srepTGrok)), "<worker-a>", 16, 4, 14), 2, srepTAnthropic, srepTGrok),
			want: []srepTOutcome{srepTFailed("shadow report: FAIL coverage,fault,submissions\n")},
		},
		// Completion, order and identity rules whose refusal the contract fixes without naming the code. Each
		// row changes one thing in otherwise valid evidence.
		//
		// A checkpoint before a restart that counts one completion too few, with the final checkpoint right.
		// A reader that checks only the final checkpoint passes it.
		"error: intermediate checkpoint counts one request too few": {
			log:  srepTEdit(t, restart("<next-sup>"), 1, `"order":15,"requests":3,"records":12`, `"order":15,"requests":2,"records":12`),
			want: srepTAnyRefusal,
		},
		// Two concurrent requests whose submissions carry the same logical order, every other order present
		// once. A reader that does not check orders for uniqueness across requests passes it.
		"error: one logical order used by two requests": {
			log: srepTBase([]srepTRecord{
				srepTOpen("<sup>", srepTMid, "<extra>", 12),
				srepTOpen("<sup>", srepTMid, "<req-1>", 13),
				srepTRequest("<extra>", srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-a>", 14), srepTSub("<worker-a>", 16, "first", srepTCodex)),
				srepTRequest("<req-1>", srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-a>", 15), srepTSub("<worker-a>", 16, "first", srepTCodex)),
			}, "<worker-a>", 17, 5, 16),
			want: srepTAnyRefusal,
		},
		// A request closed twice after one request-open, the checkpoint counting unique completions. A reader
		// that counts unique IDs and ignores the repeat passes it.
		"error: request closed twice": {
			log: srepTBase([]srepTRecord{
				srepTOpen("<sup>", srepTMid, "<extra>", 12),
				srepTRequest("<extra>", srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-a>", 13), srepTSub("<worker-a>", 14, "first", srepTCodex)),
				srepTRequest("<extra>", srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-a>", 15), srepTSub("<worker-a>", 16, "first", srepTCodex)),
			}, "<worker-a>", 17, 4, 15),
			want: srepTAnyRefusal,
		},
		// A final request record without a request-open, the checkpoint counting only opened requests. A
		// reader that skips records it cannot match passes it.
		"error: request completed without an open": {
			log: srepTBase([]srepTRecord{
				srepTRequest("<extra>", srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-a>", 12), srepTSub("<worker-a>", 13, "first", srepTCodex)),
			}, "<worker-a>", 14, 3, 13),
			want: srepTAnyRefusal,
		},
		// Its twin, with a checkpoint that counts the orphan among four completions. A reader that rejects
		// the orphan only through the counter, and otherwise accepts a completion without an open, passes it.
		"error: request completed without an open and counted": {
			log: srepTBase([]srepTRecord{
				srepTRequest("<extra>", srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-a>", 12), srepTSub("<worker-a>", 13, "first", srepTCodex)),
			}, "<worker-a>", 14, 4, 13),
			want: srepTAnyRefusal,
		},
		// A request ID opened and closed, then opened and closed again, the checkpoint counting unique
		// completions. A reader that forbids a second close without a reopen but accepts the reuse of an ID
		// after its close passes it.
		"error: request ID reopened after its close": {
			log: srepTBase([]srepTRecord{
				srepTOpen("<sup>", srepTMid, "<extra>", 12),
				srepTRequest("<extra>", srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-a>", 13), srepTSub("<worker-a>", 14, "first", srepTCodex)),
				srepTOpen("<sup>", srepTMid, "<extra>", 15),
				srepTRequest("<extra>", srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-a>", 16), srepTSub("<worker-a>", 17, "first", srepTCodex)),
			}, "<worker-a>", 18, 4, 16),
			want: srepTAnyRefusal,
		},
		// A request left open at a checkpoint and completed by the next supervisor generation, with every
		// counter consistent. An unmatched open stays incomplete for good; a reader that matches opens across
		// generations passes it.
		"error: later generation completes an earlier open": {
			log: srepTLog("<run>", slices.Concat(
				srepTHead("<sup>", "<session-01>", "<session-01>", "<session-01>"),
				[]srepTRecord{srepTOpen("<sup>", srepTMid, "<extra>", 12)},
				srepTTail("<sup>", "<worker-a>", srepTMid, "2026-11-02T00:00:01Z", 13, 3, 13)[:3],
				[]srepTRecord{
					srepTCheckpoint("<sup>", "2026-11-02T00:00:01Z", 16, 3, 13, 1),
					srepTLife("<next-sup>", srepTDay3, "worker-start", "<worker-b>", "", 17),
					{"<next-sup>", srepTDay3, "request", srepTMembers("<extra>", "<session-01>", srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-b>", 18), srepTSub("<worker-b>", 19, "first", srepTCodex))},
				},
				srepTTail("<next-sup>", "<worker-b>", srepTDay3, srepTDay4, 20, 4, 19),
			)...),
			want: srepTAnyRefusal,
		},
		// An intent and a requested exit for a worker that never started. A reader that does not track
		// started workers passes it.
		"error: exit of a worker that never started": {
			log: srepTBase([]srepTRecord{
				srepTLife("<sup>", srepTMid, "stop-request", "<worker-c>", "", 12),
				srepTLife("<sup>", srepTMid, "worker-exit", "<worker-c>", "requested", 13),
			}, "<worker-a>", 14, 3, 14),
			want: srepTAnyRefusal,
		},
		// A submission by a live worker the request was never delivered to. A reader that ties a
		// submission to any earlier delivery passes it.
		"error: submission by an undelivered worker": {
			log: srepTBase(relay(
				srepTOpen("<sup>", srepTMid, "<extra>", 13),
				srepTRequest("<extra>", srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-a>", 14), srepTSub("<worker-b>", 15, "first", srepTCodex)),
				srepTLife("<sup>", srepTMid, "stop-request", "<worker-b>", "", 16),
				srepTLife("<sup>", srepTMid, "worker-exit", "<worker-b>", "requested", 17),
			), "<worker-a>", 18, 4, 17),
			want: srepTAnyRefusal,
		},
		// A sentry event from a live worker the request was never delivered to. A reader that replays an
		// event without checking its worker against the deliveries passes it.
		"error: sentry event from an undelivered worker": {
			log: srepTBase(relay(
				srepTOpen("<sup>", srepTMid, "<extra>", 13),
				srepTRequest("<extra>", srepTCodex, "ordinary", srepTOK,
					`{"key":"<key-a>","modelKey":"gpt-6.1-sol","route":"proxy-messages","enabled":true,"trigger":1000,"before":"absent","after":"absent","refused":false,"events":[`+
						`{"order":15,"worker":"<worker-b>","key":"<key-a>","modelKey":"gpt-6.1-sol","route":"proxy-messages","enabled":true,"event":"admission","u":null,"completed":false,"trigger":1000,"before":"absent","after":"absent","refused":false}]}`,
					srepTDel("<worker-a>", 14), srepTSub("<worker-a>", 16, "first", srepTCodex)),
				srepTLife("<sup>", srepTMid, "stop-request", "<worker-b>", "", 17),
				srepTLife("<sup>", srepTMid, "worker-exit", "<worker-b>", "requested", 18),
			), "<worker-a>", 19, 4, 17),
			want: srepTAnyRefusal,
		},

		// Runs. The latest run, chosen by the last physical record, is reported alone: an earlier run with a
		// gateway fault does not fail it. A reader that aggregates runs prints FAIL fault.
		"success: an earlier run with a fault is not pooled": {
			log: strings.ReplaceAll(srepTEdit(t, valid, 1, `"id":"<id-02>","session":"<session-01>","agent":null,`+srepTCodex+`,"phase":"ordinary","status":200,"outcome":"ok"`,
				`"id":"<id-02>","session":"<session-01>","agent":null,`+srepTCodex+`,"phase":"ordinary","status":502,"outcome":"gateway-fault"`), `"run":"<run>"`, `"run":"<old-run>"`) + valid,
			want: pass3,
		},
		// Two runs of ten sessions each. A reader that pools runs counts twenty and passes it.
		"error: two runs of ten sessions are not pooled": {
			log:  srepTSessions("<old-run>", 1, 10, "2026-11-01T01:00:00Z") + srepTSessions("<run>", 11, 10, "2026-11-01T01:00:00Z"),
			want: failDuration,
		},
		// One run split around another: its seq stays continuous and nothing repeats, but its records are
		// not contiguous in the file. The contract's structural rules refuse a recurring noncontiguous run
		// without naming the code. A reader that groups records by run ID instead of by position passes it.
		"error: a run split around another": {
			log:  strings.Join(strings.SplitAfter(valid, "\n")[:8], "") + strings.ReplaceAll(valid, `"run":"<run>"`, `"run":"<old-run>"`) + strings.Join(strings.SplitAfter(valid, "\n")[8:], ""),
			want: srepTStructural,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if tt.lone == "" {
				srepTRun(t, tt.log, tt.want)
				return
			}
			single, ok := srepTReport(t, tt.lone)
			if !ok {
				return
			}
			srepTCheck(t, single, srepTStructural)
			code, found := strings.CutPrefix(strings.TrimSuffix(single.Stderr, "\n"), "model-gateway: invalid shadow evidence: ")
			if !found {
				return
			}
			// The contract's structural priority, highest first.
			priority := []string{"empty", "framing", "schema", "sequence", "incomplete"}
			if slices.Index(priority, "schema") < slices.Index(priority, code) {
				code = "schema"
			}
			srepTRun(t, tt.log, invalid(code))
		})
	}
}

func TestSubmissionAndCoverage(t *testing.T) {
	valid := srepTValid()
	pass4 := []srepTOutcome{srepTPassed("shadow report: PASS sessions=1 requests=4\n")}
	pass5 := []srepTOutcome{srepTPassed("shadow report: PASS sessions=1 requests=5\n")}
	failCoverage := []srepTOutcome{srepTFailed("shadow report: FAIL coverage\n")}
	// redelivery is request extra delivered to worker-a and, after worker-a's requested restart and exit, to worker-b.
	redelivery := func(first, second string) string {
		w1, w2 := srepTDel("<worker-a>", 14), srepTDel("<worker-b>", 17)
		var subs string
		order := 15
		if first != "" {
			subs = srepTSub("<worker-a>", 15, first, srepTCodex) + ","
			order = 16
			w2 = srepTDel("<worker-b>", 18)
		}
		subs += srepTSub("<worker-b>", order+3, second, srepTCodex)
		return srepTBase([]srepTRecord{
			srepTLife("<sup>", srepTMid, "worker-start", "<worker-b>", "", 12),
			srepTOpen("<sup>", srepTMid, "<extra>", 13),
			srepTLife("<sup>", srepTMid, "restart-request", "<worker-a>", "", order),
			srepTLife("<sup>", srepTMid, "worker-exit", "<worker-a>", "requested", order+1),
			srepTRequest("<extra>", srepTCodex, "ordinary", srepTOK, srepTOff, w1+","+w2, subs),
		}, "<worker-b>", order+4, 4, 17)
	}
	// providers is the two-leg request two-leg without a finish of its first leg: worker-a admits it under mk1 and
	// submits it as first to target1, worker-a exits on a requested restart, and worker-b refuses it under the key
	// muse-spark-1.3 that request seed-a left high on worker-b. two-leg's own fields describe the final leg, target2. The head's
	// Codex request is replaced by a non-Codex proxy request, so only two-leg can give Codex credit.
	providers := func(target1, mk1, target2 string) string {
		event := func(order int, worker, mk, kind, u string, completed bool, before, after string, refused bool) string {
			return fmt.Sprintf(`{"order":%d,"worker":"%s","key":"<key-a>","modelKey":"%s","route":"proxy-messages","enabled":true,"event":"%s","u":%s,"completed":%t,"trigger":1000,"before":"%s","after":"%s","refused":%t}`,
				order, worker, mk, kind, u, completed, before, after, refused)
		}
		p := `{"key":"<key-a>","modelKey":"muse-spark-1.3","route":"proxy-messages","enabled":true,"trigger":1000,"before":"absent","after":"armed-high","refused":false,"events":[` +
			event(15, "<worker-b>", "muse-spark-1.3", "admission", "null", false, "absent", "absent", false) + "," +
			event(17, "<worker-b>", "muse-spark-1.3", "usage", "1500", true, "absent", "armed-high", false) + `]}`
		q := `{"key":"<key-a>","modelKey":"muse-spark-1.3","route":"proxy-messages","enabled":true,"trigger":1000,"before":"absent","after":"fired","refused":true,"events":[` +
			event(20, "<worker-a>", mk1, "admission", "null", false, "absent", "absent", false) + "," +
			event(22, "<worker-a>", mk1, "usage", "400", false, "absent", "armed-low", false) + "," +
			event(26, "<worker-b>", "muse-spark-1.3", "admission", "null", false, "armed-high", "fired", true) + `]}`
		log := srepTBase([]srepTRecord{
			srepTLife("<sup>", srepTMid, "worker-start", "<worker-b>", "", 12),
			srepTOpen("<sup>", srepTMid, "<seed-a>", 13),
			srepTRequest("<seed-a>", srepTOther, "ordinary", srepTOK, p, srepTDel("<worker-b>", 14), srepTSub("<worker-b>", 16, "first", srepTOther)),
			srepTOpen("<sup>", srepTMid, "<two-leg>", 18),
			srepTLife("<sup>", srepTMid, "restart-request", "<worker-a>", "", 23),
			srepTLife("<sup>", srepTMid, "worker-exit", "<worker-a>", "requested", 24),
			srepTRequest("<two-leg>", target2, "ordinary", srepT413, q, srepTDel("<worker-a>", 19)+","+srepTDel("<worker-b>", 25), srepTSub("<worker-a>", 21, "first", target1)),
		}, "<worker-b>", 27, 5, 19)
		log = srepTEdit(t, log, 1, `"id":"<id-02>","session":"<session-01>","agent":null,`+srepTCodex, `"id":"<id-02>","session":"<session-01>","agent":null,`+srepTOther)
		return srepTEdit(t, log, 1, srepTSub("<worker-a>", 8, "first", srepTCodex), srepTSub("<worker-a>", 8, "first", srepTOther))
	}
	// unsent is the head with either its Codex request or its compaction ended by a client departure
	// before any submission; the orders after it stay contiguous.
	unsent := func(codex bool) string {
		abort := `"status":null,"outcome":"client-abort","stopReason":null,"inputTokens":null,"outputTokens":null`
		head := srepTHead("<sup>", "<session-01>", "<session-01>", "<session-01>")[:4]
		if codex {
			head = append(head,
				srepTOpen("<sup>", "2026-11-01T00:00:04Z", "<id-02>", 6),
				srepTRecord{"<sup>", "2026-11-01T00:00:05Z", "request", srepTMembers("<id-02>", "<session-01>", srepTCodex, "ordinary", abort, srepTOff, srepTDel("<worker-a>", 7), "")},
				srepTOpen("<sup>", "2026-11-01T00:00:06Z", "<id-03>", 8),
				srepTRecord{"<sup>", "2026-11-01T00:00:07Z", "request", srepTMembers("<id-03>", "<session-01>", srepTGrok, "compaction", srepTOK, srepTOff, srepTDel("<worker-a>", 9), srepTSub("<worker-a>", 10, "first", srepTGrok))})
		} else {
			members := strings.Replace(srepTMembers("<id-03>", "<session-01>", srepTGrok, "compaction", abort, srepTOff, srepTDel("<worker-a>", 10), ""), `"compaction":"completed"`, `"compaction":"aborted"`, 1)
			head = append(head,
				srepTOpen("<sup>", "2026-11-01T00:00:04Z", "<id-02>", 6),
				srepTRecord{"<sup>", "2026-11-01T00:00:05Z", "request", srepTMembers("<id-02>", "<session-01>", srepTCodex, "ordinary", srepTOK, srepTOff, srepTDel("<worker-a>", 7), srepTSub("<worker-a>", 8, "first", srepTCodex))},
				srepTOpen("<sup>", "2026-11-01T00:00:06Z", "<id-03>", 9),
				srepTRecord{"<sup>", "2026-11-01T00:00:07Z", "request", members})
		}
		return srepTLog("<run>", slices.Concat(head, srepTTail("<sup>", "<worker-a>", srepTDay3, srepTDay4, 11, 3, 12))...)
	}
	// trigger is request req-1 whose admission saw trigger 1000 and whose later usage saw 800, with the summary
	// trigger given.
	trigger := func(summary string) string {
		trace := `{"key":"<key-a>","modelKey":"gpt-6.1-sol","route":"proxy-messages","enabled":true,"trigger":` + summary + `,"before":"absent","after":"armed-high","refused":false,"events":[` +
			`{"order":14,"worker":"<worker-a>","key":"<key-a>","modelKey":"gpt-6.1-sol","route":"proxy-messages","enabled":true,"event":"admission","u":null,"completed":false,"trigger":1000,"before":"absent","after":"absent","refused":false},` +
			`{"order":16,"worker":"<worker-a>","key":"<key-a>","modelKey":"gpt-6.1-sol","route":"proxy-messages","enabled":true,"event":"usage","u":900,"completed":false,"trigger":800,"before":"absent","after":"armed-high","refused":false}]}`
		return srepTBase([]srepTRecord{
			srepTOpen("<sup>", srepTMid, "<req-1>", 12),
			srepTRequest("<req-1>", srepTCodex, "ordinary", srepTOK, trace, srepTDel("<worker-a>", 13), srepTSub("<worker-a>", 15, "first", srepTCodex)),
		}, "<worker-a>", 17, 4, 14)
	}

	tests := map[string]struct {
		log  string
		want []srepTOutcome
	}{
		// The first observed submission is first even after a redelivery when the earlier delivery sent
		// nothing. A reader that demands relay-resend after any redelivery, or first on the first delivery,
		// refuses it.
		"success: first submission after an unsent delivery": {log: redelivery("", "first"), want: pass4},
		// A true resend: an actual prior submission, a distinct later delivery and the first worker's exit
		// between the deliveries. A reader that refuses every relay resend, or that counts the exit only
		// when it follows the second delivery, fails it.
		"success: relay resend after a submission and an exit": {log: redelivery("first", "relay-resend"), want: pass4},
		// A resend with no prior submission is the request's first submission, so first is required. The
		// contract fixes the refusal, not whether the cause rule or the resend rule reports it. A reader that
		// accepts relay-resend after any redelivery passes it.
		"error: relay resend without a prior submission": {
			log:  redelivery("", "relay-resend"),
			want: srepTAnyRefusal,
		},
		// After an actual submission a second first is not an allowed later cause, even on another worker.
		// A reader that accepts first on every new delivery passes it; the contract fixes no code.
		"error: second first after a submission and an exit": {
			log:  redelivery("first", "first"),
			want: srepTAnyRefusal,
		},
		// An uncertain submission leaves the request without its final record. A reader that downgrades the
		// open request to an outcome passes it.
		"error: uncertain submission leaves the request open": {
			log:  srepTEdit(t, srepTBase([]srepTRecord{srepTOpen("<sup>", srepTMid, "<extra>", 12)}, "<worker-a>", 13, 3, 13), 1, `"open":0}`, `"open":1}`),
			want: []srepTOutcome{srepTInvalid("model-gateway: invalid shadow evidence: incomplete\n")},
		},

		// Coverage needs a recognized model. A Codex submission with model null gives no credit; a reader
		// that credits the provider alone passes it.
		"error: Codex submission with a null model": {
			log:  srepTEdit(t, valid, 2, srepTCodex, `"backend":"proxy","provider":"codex","model":null`),
			want: failCoverage,
		},
		// The two model fields varied apart. Credit comes from the submitted model only: a null final model
		// with a recognized submitted model passes, and a recognized final model with a null submitted one
		// fails. A reader that needs both non-null fails the first row; one that takes either passes the
		// second.
		"success: null final model with a recognized submitted model": {
			log:  srepTEdit(t, valid, 1, `"id":"<id-02>","session":"<session-01>","agent":null,`+srepTCodex, `"id":"<id-02>","session":"<session-01>","agent":null,"backend":"proxy","provider":"codex","model":null`),
			want: []srepTOutcome{srepTPassed("shadow report: PASS sessions=1 requests=3\n")},
		},
		"error: recognized final model with a null submitted model": {
			log:  srepTEdit(t, valid, 1, srepTSub("<worker-a>", 8, "first", srepTCodex), srepTSub("<worker-a>", 8, "first", `"backend":"proxy","provider":"codex","model":null`)),
			want: failCoverage,
		},
		// Only the submitted model of the one Codex request changed, to gpt-5.7-sol: a syntactically valid
		// identifier that is not in the pinned catalog. Checked by searching the pinned source's model
		// table (lib/runtime.js), the whole pinned plugin tree and internal/policy/rows.go for the string:
		// no match in any of them. The final model stays the recognized gpt-6.1-sol. Coverage credit needs a
		// catalog-recognized submitted model, so the evidence must not pass. A reader that validates only the
		// final model, or that checks only the spelling of the submitted one, passes it. The contract fixes
		// the refusal, not its code or its channel.
		"error: submitted model absent from the catalog": {
			log:  srepTEdit(t, valid, 1, srepTSub("<worker-a>", 8, "first", srepTCodex), srepTSub("<worker-a>", 8, "first", `"backend":"proxy","provider":"codex","model":"gpt-5.7-sol"`)),
			want: srepTAnyRefusal,
		},
		// A Codex request that never reached the upstream: the client left before any submission. A reader
		// that credits the request's own fields passes it.
		"error: Codex request without a confirmed submission": {log: unsent(true), want: failCoverage},
		// A compaction that was never submitted gives no compaction credit.
		"error: compaction without a confirmed submission": {log: unsent(false), want: failCoverage},

		// The public outcome of a departure: before the head the status is null, after it the committed
		// status stays. Neither is a gateway fault. A reader that counts a departure as a fault, or that
		// requires a status on every request, fails one of these rows.
		"success: client abort before the head": {
			log: srepTBase(srepTSimple(srepTCodex, "ordinary", `"status":null,"outcome":"client-abort","stopReason":null,"inputTokens":null,"outputTokens":null`,
				srepTSub("<worker-a>", 14, "first", srepTCodex)), "<worker-a>", 15, 4, 14),
			want: pass4,
		},
		"success: client abort after the head": {
			log: srepTBase(srepTSimple(srepTCodex, "ordinary", `"status":200,"outcome":"client-abort","stopReason":null,"inputTokens":40,"outputTokens":null`,
				srepTSub("<worker-a>", 14, "first", srepTCodex)), "<worker-a>", 15, 4, 14),
			want: pass4,
		},
		// A present status is 100 to 599. A reader that accepts any integer passes these.
		"error: status below 100": {
			log:  srepTBase(srepTSimple(srepTCodex, "ordinary", `"status":99,"outcome":"ok","stopReason":"end_turn","inputTokens":12,"outputTokens":3`, srepTSub("<worker-a>", 14, "first", srepTCodex)), "<worker-a>", 15, 4, 14),
			want: []srepTOutcome{srepTInvalid("model-gateway: invalid shadow evidence: schema\n")},
		},
		"error: status above 599": {
			log:  srepTBase(srepTSimple(srepTCodex, "ordinary", `"status":600,"outcome":"ok","stopReason":"end_turn","inputTokens":12,"outputTokens":3`, srepTSub("<worker-a>", 14, "first", srepTCodex)), "<worker-a>", 15, 4, 14),
			want: []srepTOutcome{srepTInvalid("model-gateway: invalid shadow evidence: schema\n")},
		},

		// The summary trigger is the first event's, even when a later event saw a changed trigger. A reader
		// that takes the last event's trigger refuses the first row and passes the second.
		"success: summary keeps the first trigger": {log: trigger("1000"), want: pass4},
		"error: summary takes the changed trigger": {
			log:  trigger("800"),
			want: []srepTOutcome{srepTFailed("shadow report: FAIL sentry\n")},
		},

		// Codex credit follows the confirmed submission of the first leg only, never the final leg's summary.
		// With the first leg to Codex and a final leg to another provider the evidence passes; a reader that
		// credits the request's own fields fails it.
		"success: Codex credit from the first leg": {log: providers(srepTCodex, "gpt-6.1-sol", srepTOther), want: pass5},
		// With the first leg to another provider and a final leg that names Codex there is no Codex credit; a
		// reader that credits the final leg passes it.
		"error: no Codex credit from the final leg": {log: providers(srepTOther, "muse-spark-1.3", srepTCodex), want: failCoverage},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			srepTRun(t, tt.log, tt.want)
		})
	}
}
