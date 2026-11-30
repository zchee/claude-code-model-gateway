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
	"encoding/json/jsontext"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Decoded evidence records. The reader decodes each record member by member in the frozen wire order, so a
// missing, repeated, reordered or unknown member, a value of the wrong JSON kind or a value outside its domain
// is a schema error before any predicate looks at the record.

// evidenceRecord is one decoded record: its envelope and either its lifecycle members or its request.
type evidenceRecord struct {
	run, supervisor string
	seq             uint64
	time            time.Time
	lifecycle       bool

	event, id               string
	worker, cause           *string
	order                   uint64
	requests, records, open uint64

	request *evidenceRequest
}

// evidenceRequest is the body of a final request record.
type evidenceRequest struct {
	id                        string
	session, agent            *string
	backend                   string
	provider, model           *string
	phase, outcome            string
	status                    *uint64
	stopReason, compaction    *string
	inputTokens, outputTokens *uint64
	sentry                    evidenceTrace
	deliveries                []evidenceDelivery
	submissions               []evidenceSubmission
}

// evidenceTrace is a request's sentry summary with its events.
type evidenceTrace struct {
	key, modelKey *string
	route         string
	enabled       bool
	trigger       *float64
	before, after string
	refused       bool
	events        []evidenceEvent
}

// evidenceEvent is one sentry observation with the fields that observation itself carried.
type evidenceEvent struct {
	order         uint64
	worker        string
	key, modelKey *string
	route         string
	enabled       bool
	event         string
	u             *float64
	completed     bool
	trigger       *float64
	before, after string
	refused       bool
}

// evidenceDelivery is one delivery of a request to a worker generation.
type evidenceDelivery struct {
	worker string
	order  uint64
}

// evidenceSubmission is one confirmed upstream submission.
type evidenceSubmission struct {
	worker          string
	order           uint64
	cause, backend  string
	provider, model *string
}

// Closed value domains of the wire format.
var (
	evidenceLifecycleEvents = []string{"run-open", "request-open", "worker-start", "worker-exit", "stop-request", "restart-request", "supervisor-exit"}
	evidenceExitCauses      = []string{"clean", "signal", "crash", "requested", "startup-failure", "unknown"}
	evidenceBackends        = []string{"anthropic", "proxy", "grok", "local"}
	evidenceProviders       = []string{"codex", "other"}
	evidencePhases          = []string{"ordinary", "compaction"}
	evidenceOutcomes        = []string{"ok", "upstream-error-relayed", "client-abort", "sentry-413", "gateway-fault"}
	evidenceStopReasons     = []string{"end_turn", "stop_sequence", "tool_use", "max_tokens", "pause_turn", "refusal", "unknown"}
	evidenceCompactions     = []string{"completed", "empty_summary", "aborted", "incomplete", "unknown_error", "upstream_error", "unknown"}
	evidenceRoutes          = []string{"proxy-messages", "grok-messages", "other"}
	evidenceLatches         = []string{"absent", "armed-low", "armed-high", "fired"}
	evidenceSentryEvents    = []string{"admission", "usage", "overflow"}
	evidenceCauses          = []string{"first", "upgrade-retry", "compaction-retry", "relay-resend"}
)

// evidenceMaxIdentifier bounds a model or model-state identifier; the catalog's identifiers are far shorter.
const evidenceMaxIdentifier = 256

// evidenceSyntax reports whether line is one syntactically valid, compact JSON value in UTF-8. Duplicate member
// names are left to the decoder, which reports them as a schema error.
func evidenceSyntax(line []byte) bool {
	if !jsontext.Value(line).IsValid(jsontext.AllowDuplicateNames(true)) {
		return false
	}
	compact := jsontext.Value(bytes.Clone(line))
	if err := compact.Compact(); err != nil {
		return false
	}
	return bytes.Equal(compact, line)
}

// decodeEvidenceRecord decodes a syntactically valid line. It reports false for any schema error.
func decodeEvidenceRecord(line []byte) (evidenceRecord, bool) {
	d := evidenceDecoder{dec: jsontext.NewDecoder(bytes.NewReader(line))}
	var rec evidenceRecord
	d.begin('{')
	d.name("v")
	d.check(d.uint() == 1)
	d.name("run")
	rec.run = d.str()
	d.check(evidenceHex(rec.run, 32))
	d.name("supervisor")
	rec.supervisor = d.str()
	d.check(evidenceHex(rec.supervisor, 32) || evidenceUUID(rec.supervisor))
	d.name("seq")
	rec.seq = d.uint()
	d.check(rec.seq >= 1)
	d.name("time")
	rec.time = d.time()
	d.name("kind")
	switch d.str() {
	case "lifecycle":
		rec.lifecycle = true
		d.lifecycle(&rec)
	case "request":
		rec.request = d.request()
	default:
		d.fail()
	}
	d.end('}')
	if !d.bad {
		if _, err := d.dec.ReadToken(); err == nil {
			d.fail()
		}
	}
	return rec, !d.bad
}

// evidenceDecoder reads the tokens of one record. The first mismatch marks the record bad and makes every later
// read a no-op, so the decoding functions can be written as straight-line code.
type evidenceDecoder struct {
	dec *jsontext.Decoder
	bad bool
}

func (d *evidenceDecoder) fail() { d.bad = true }

func (d *evidenceDecoder) check(ok bool) {
	if !ok {
		d.bad = true
	}
}

// token reads the next token and returns its kind and its string or raw number text.
func (d *evidenceDecoder) token() (jsontext.Kind, string) {
	if d.bad {
		return 0, ""
	}
	tok, err := d.dec.ReadToken()
	if err != nil {
		d.bad = true
		return 0, ""
	}
	k := tok.Kind()
	switch k {
	case '"', '0':
		return k, tok.String()
	}
	return k, ""
}

func (d *evidenceDecoder) begin(kind jsontext.Kind) {
	k, _ := d.token()
	d.check(k == kind)
}

func (d *evidenceDecoder) end(kind jsontext.Kind) {
	k, _ := d.token()
	d.check(k == kind)
}

// more reports whether the current array or object holds another element.
func (d *evidenceDecoder) more() bool {
	if d.bad {
		return false
	}
	k := d.dec.PeekKind()
	return k != ']' && k != '}' && k != 0
}

func (d *evidenceDecoder) name(want string) {
	k, s := d.token()
	d.check(k == '"' && s == want)
}

func (d *evidenceDecoder) str() string {
	k, s := d.token()
	d.check(k == '"')
	return s
}

// peekNull consumes and reports a null at the current position.
func (d *evidenceDecoder) peekNull() bool {
	if d.bad || d.dec.PeekKind() != 'n' {
		return false
	}
	d.token()
	return true
}

func (d *evidenceDecoder) boolean() bool {
	k, _ := d.token()
	d.check(k == 't' || k == 'f')
	return k == 't'
}

// uint reads a nonnegative integer written without sign, fraction, exponent or leading zero.
func (d *evidenceDecoder) uint() uint64 {
	k, s := d.token()
	if k != '0' || s == "" || s[0] == '-' || len(s) > 1 && s[0] == '0' {
		d.fail()
		return 0
	}
	for _, c := range []byte(s) {
		if c < '0' || c > '9' {
			d.fail()
			return 0
		}
	}
	n, err := strconv.ParseUint(s, 10, 64)
	d.check(err == nil)
	return n
}

func (d *evidenceDecoder) uintOrNull() *uint64 {
	if d.peekNull() {
		return nil
	}
	n := d.uint()
	return &n
}

// number reads a finite JSON number.
func (d *evidenceDecoder) number() float64 {
	k, s := d.token()
	if k != '0' {
		d.fail()
		return 0
	}
	f, err := strconv.ParseFloat(s, 64)
	d.check(err == nil && !math.IsInf(f, 0) && !math.IsNaN(f))
	return f
}

func (d *evidenceDecoder) numberOrNull() *float64 {
	if d.peekNull() {
		return nil
	}
	f := d.number()
	return &f
}

// time reads a UTC time in the canonical RFC 3339 form with optional fractional seconds that Go writes.
func (d *evidenceDecoder) time() time.Time {
	s := d.str()
	if d.bad {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	d.check(err == nil && strings.HasSuffix(s, "Z") && t.UTC().Format(time.RFC3339Nano) == s)
	return t.UTC()
}

// oneOf reads a string from a closed set.
func (d *evidenceDecoder) oneOf(set []string) string {
	s := d.str()
	d.check(slices.Contains(set, s))
	return s
}

func (d *evidenceDecoder) oneOfOrNull(set []string) *string {
	if d.peekNull() {
		return nil
	}
	s := d.oneOf(set)
	return &s
}

// hexOrNull reads a lowercase hexadecimal digest of n digits, or null.
func (d *evidenceDecoder) hexOrNull(n int) *string {
	if d.peekNull() {
		return nil
	}
	s := d.str()
	d.check(evidenceHex(s, n))
	return &s
}

// identifierOrNull reads a model or model-state identifier, or null.
func (d *evidenceDecoder) identifierOrNull() *string {
	if d.peekNull() {
		return nil
	}
	s := d.str()
	d.check(evidenceIdentifier(s))
	return &s
}

// worker reads a worker generation.
func (d *evidenceDecoder) worker() string {
	s := d.str()
	d.check(evidenceHex(s, 32))
	return s
}

// lifecycle decodes the members of a lifecycle record after its envelope.
func (d *evidenceDecoder) lifecycle(rec *evidenceRecord) {
	d.name("event")
	rec.event = d.oneOf(evidenceLifecycleEvents)
	d.name("worker")
	if !d.peekNull() {
		w := d.worker()
		rec.worker = &w
	}
	d.name("cause")
	rec.cause = d.oneOfOrNull(evidenceExitCauses)
	d.name("order")
	rec.order = d.uint()
	d.check(rec.order >= 1)
	exit := rec.event == "worker-exit" || rec.event == "supervisor-exit"
	d.check(exit == (rec.cause != nil))
	switch rec.event {
	case "worker-start", "worker-exit":
		d.check(rec.worker != nil)
	case "run-open", "request-open", "supervisor-exit":
		d.check(rec.worker == nil)
	}
	switch rec.event {
	case "request-open":
		d.name("id")
		rec.id = d.str()
		d.check(evidenceHex(rec.id, 32))
	case "supervisor-exit":
		d.name("requests")
		rec.requests = d.uint()
		d.name("records")
		rec.records = d.uint()
		d.name("open")
		rec.open = d.uint()
	}
}

// request decodes the members of a final request record after its envelope.
func (d *evidenceDecoder) request() *evidenceRequest {
	r := new(evidenceRequest)
	d.name("id")
	r.id = d.str()
	d.check(evidenceHex(r.id, 32))
	d.name("session")
	r.session = d.hexOrNull(64)
	d.name("agent")
	r.agent = d.hexOrNull(64)
	d.name("backend")
	r.backend = d.oneOf(evidenceBackends)
	d.name("provider")
	r.provider = d.oneOfOrNull(evidenceProviders)
	d.name("model")
	r.model = d.identifierOrNull()
	d.name("phase")
	r.phase = d.oneOf(evidencePhases)
	d.name("status")
	r.status = d.uintOrNull()
	d.check(r.status == nil || *r.status >= 100 && *r.status <= 599)
	d.name("outcome")
	r.outcome = d.oneOf(evidenceOutcomes)
	// The public status agrees with the outcome: a forwarded success has a 2xx head, a relayed upstream failure
	// has a head, and the synthetic refusal is a 413. A client departure has no status before a head was
	// committed and keeps the committed one after it; a gateway fault may come before or after a head.
	switch r.outcome {
	case "ok":
		d.check(r.status != nil && *r.status >= 200 && *r.status <= 299)
	case "upstream-error-relayed":
		d.check(r.status != nil)
	case "sentry-413":
		d.check(r.status != nil && *r.status == 413)
	}
	d.name("stopReason")
	r.stopReason = d.oneOfOrNull(evidenceStopReasons)
	d.name("inputTokens")
	r.inputTokens = d.uintOrNull()
	d.name("outputTokens")
	r.outputTokens = d.uintOrNull()
	d.name("compaction")
	r.compaction = d.oneOfOrNull(evidenceCompactions)
	d.check((r.phase == "compaction") == (r.compaction != nil))
	d.name("sentry")
	d.trace(&r.sentry)
	d.name("deliveries")
	d.begin('[')
	for d.more() {
		var del evidenceDelivery
		d.begin('{')
		d.name("worker")
		del.worker = d.worker()
		d.name("order")
		del.order = d.uint()
		d.check(del.order >= 1)
		d.end('}')
		r.deliveries = append(r.deliveries, del)
	}
	d.end(']')
	d.name("submissions")
	d.begin('[')
	for d.more() {
		var sub evidenceSubmission
		d.begin('{')
		d.name("worker")
		sub.worker = d.worker()
		d.name("order")
		sub.order = d.uint()
		d.check(sub.order >= 1)
		d.name("cause")
		sub.cause = d.oneOf(evidenceCauses)
		d.name("backend")
		sub.backend = d.oneOf(evidenceBackends)
		d.name("provider")
		sub.provider = d.oneOfOrNull(evidenceProviders)
		d.name("model")
		sub.model = d.identifierOrNull()
		d.end('}')
		r.submissions = append(r.submissions, sub)
	}
	d.end(']')
	return r
}

// trace decodes a request's sentry summary and its events.
func (d *evidenceDecoder) trace(t *evidenceTrace) {
	d.begin('{')
	d.name("key")
	t.key = d.hexOrNull(64)
	d.name("modelKey")
	t.modelKey = d.identifierOrNull()
	d.name("route")
	t.route = d.oneOf(evidenceRoutes)
	d.name("enabled")
	t.enabled = d.boolean()
	d.name("trigger")
	t.trigger = d.numberOrNull()
	d.check(t.trigger == nil || *t.trigger > 0)
	d.name("before")
	t.before = d.oneOf(evidenceLatches)
	d.name("after")
	t.after = d.oneOf(evidenceLatches)
	d.name("refused")
	t.refused = d.boolean()
	d.name("events")
	d.begin('[')
	for d.more() {
		var e evidenceEvent
		d.begin('{')
		d.name("order")
		e.order = d.uint()
		d.check(e.order >= 1)
		d.name("worker")
		e.worker = d.worker()
		d.name("key")
		e.key = d.hexOrNull(64)
		d.name("modelKey")
		e.modelKey = d.identifierOrNull()
		d.name("route")
		e.route = d.oneOf(evidenceRoutes)
		d.name("enabled")
		e.enabled = d.boolean()
		d.name("event")
		e.event = d.oneOf(evidenceSentryEvents)
		d.name("u")
		e.u = d.numberOrNull()
		// A usage observation always carries its usage sum; another event may carry one, which replay ignores.
		d.check(e.event != "usage" || e.u != nil)
		d.name("completed")
		e.completed = d.boolean()
		d.name("trigger")
		e.trigger = d.numberOrNull()
		d.check(e.trigger == nil || *e.trigger > 0)
		d.name("before")
		e.before = d.oneOf(evidenceLatches)
		d.name("after")
		e.after = d.oneOf(evidenceLatches)
		d.name("refused")
		e.refused = d.boolean()
		d.end('}')
		t.events = append(t.events, e)
	}
	d.end(']')
	d.end('}')
}

// evidenceHex reports whether s is exactly n lowercase hexadecimal digits.
func evidenceHex(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for _, c := range []byte(s) {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// evidenceUUID reports whether s is a UUID in canonical lowercase form.
func evidenceUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, c := range []byte(s) {
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
				return false
			}
		}
	}
	return true
}

// evidenceIdentifier reports whether s can be a catalog identifier: nonempty, bounded and free of control
// characters. Whether the catalog actually recognizes it is a separate, later question.
func evidenceIdentifier(s string) bool {
	if s == "" || len(s) > evidenceMaxIdentifier {
		return false
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}
