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
	"container/heap"
	"slices"
	"sort"
	"time"
)

// reportMinDuration is the elapsed time of one run that passes without twenty sessions.
const reportMinDuration = 72 * time.Hour

// reportMinSessions is the number of distinct session hashes that passes without the duration.
const reportMinSessions = 20

// reportEvaluator consumes the records of a file in physical order.
//
// Framing is checked for every line of the file, and schema for every record until the first schema defect,
// after which only framing can still change the verdict. Only the run of the physically last record is judged
// beyond that: the state of a run is discarded when the next run begins, so runs are never pooled, and a
// run identifier that returns after another run's records refuses the file as a sequence error.
type reportEvaluator struct {
	schema   bool
	recurred bool
	ended    map[string]bool
	run      *reportRun
}

// line evaluates one record without its line feed. It reports false when the line is not one compact JSON
// value in UTF-8, which is framing.
func (e *reportEvaluator) line(b []byte) bool {
	if !evidenceSyntax(b) {
		return false
	}
	if e.schema {
		// Nothing below schema can change the verdict now; only framing of later lines still can.
		return true
	}
	rec, ok := decodeEvidenceRecord(b)
	if !ok {
		e.schema = true
		e.run = nil
		return true
	}
	if e.run == nil || rec.run != e.run.id {
		if e.run != nil {
			if e.ended == nil {
				e.ended = make(map[string]bool)
			}
			e.ended[e.run.id] = true
		}
		if e.ended[rec.run] {
			e.recurred = true
		}
		e.run = newReportRun(rec.run)
	}
	e.run.record(rec)
	return true
}

// finish returns the verdict once every line has been evaluated.
func (e *reportEvaluator) finish() reportVerdict {
	switch {
	case e.schema:
		return reportVerdict{structural: reportSchema}
	case e.recurred:
		return reportVerdict{structural: reportSequence}
	}
	return e.run.verdict()
}

// reportRun is the state of the run being read. It holds per-generation, per-worker and per-request state, not
// the records themselves, except that the decoded sentry events of completed requests wait in a queue until no
// request still open can hold an earlier event; that queue is bounded only by the events in the file.
type reportRun struct {
	id         string
	structural reportStructural
	failed     reportPredicate

	nextSeq        uint64
	earliest       time.Time
	latest         time.Time
	lastCheckpoint bool

	orders   reportOrders
	maxOrder uint64

	generations map[string]*reportGeneration
	current     *reportGeneration
	workers     map[string]*reportWorker

	opened map[string]bool
	open   map[string]reportOpen
	// queue lists the current generation's request-opens in increasing order; head skips those closed since.
	queue []reportOpenRef
	head  int

	completions                     uint64
	sessions                        map[string]bool
	anthropic, codex, compactionRun bool

	replay reportReplay
}

// reportGeneration is one supervisor generation of the run.
type reportGeneration struct {
	id      string
	closed  bool
	intents map[string]int // Pending stop or restart decisions by worker; the empty key is the supervisor.
	workers []*reportWorker
}

// consume uses one pending intent for target and reports whether there was one.
func (g *reportGeneration) consume(target string) bool {
	if g.intents[target] == 0 {
		return false
	}
	g.intents[target]--
	return true
}

// reportWorker is one worker generation: the generation that started it and the orders of its start and exit.
type reportWorker struct {
	generation  *reportGeneration
	start, exit uint64 // exit is zero while no exit has been read.
}

// reportOpen is an admitted request that has no final record yet.
type reportOpen struct {
	generation *reportGeneration
	order      uint64
}

type reportOpenRef struct {
	id    string
	order uint64
}

func newReportRun(id string) *reportRun {
	return &reportRun{
		id:          id,
		nextSeq:     1,
		generations: make(map[string]*reportGeneration),
		workers:     make(map[string]*reportWorker),
		opened:      make(map[string]bool),
		open:        make(map[string]reportOpen),
		sessions:    make(map[string]bool),
	}
}

func (r *reportRun) refuse(s reportStructural) { r.structural = max(r.structural, s) }

// record applies one record of the run.
func (r *reportRun) record(rec evidenceRecord) {
	if r.structural >= reportSequence {
		// Only framing or schema in a later line can still change the verdict.
		return
	}
	if rec.seq != r.nextSeq || (rec.seq == 1) != (rec.lifecycle && rec.event == "run-open") {
		r.refuse(reportSequence)
		return
	}
	r.nextSeq++
	if rec.seq == 1 || rec.time.Before(r.earliest) {
		r.earliest = rec.time
	}
	if rec.seq == 1 || rec.time.After(r.latest) {
		r.latest = rec.time
	}
	r.lastCheckpoint = false
	r.generation(rec.supervisor)
	if rec.lifecycle {
		r.lifecycle(rec)
	} else {
		r.request(rec.request)
	}
	if r.structural < reportSequence {
		r.drain(false)
	}
}

// generation makes supervisor the current generation. A generation that ends without its supervisor-exit, or
// one that appears again after its supervisor-exit or after another generation, fails exits.
func (r *reportRun) generation(supervisor string) {
	if r.current != nil && r.current.id == supervisor {
		if r.current.closed {
			r.failed |= reportExits
		}
		return
	}
	if r.current != nil && !r.current.closed {
		r.failed |= reportExits
	}
	// A process generation is either a supervisor or a worker, never both.
	if r.workers[supervisor] != nil {
		r.failed |= reportExits
	}
	g, ok := r.generations[supervisor]
	if ok {
		r.failed |= reportExits
	} else {
		g = &reportGeneration{id: supervisor, intents: make(map[string]int)}
		r.generations[supervisor] = g
	}
	r.current = g
	// Requests a previous generation left open can never be completed by this one, so they no longer hold
	// back the replay of sentry events.
	r.queue, r.head = r.queue[:0], 0
}

// lifecycle applies a lifecycle record.
func (r *reportRun) lifecycle(rec evidenceRecord) {
	// A lifecycle record takes its order when it is written, so it follows every order already in the file.
	if rec.order <= r.maxOrder || !r.orders.add(rec.order) {
		r.refuse(reportSequence)
		return
	}
	r.maxOrder = rec.order
	g := r.current
	switch rec.event {
	case "request-open":
		if r.opened[rec.id] {
			r.refuse(reportSequence)
			return
		}
		r.opened[rec.id] = true
		r.open[rec.id] = reportOpen{generation: g, order: rec.order}
		r.queue = append(r.queue, reportOpenRef{id: rec.id, order: rec.order})
	case "worker-start":
		if r.workers[*rec.worker] != nil {
			r.failed |= reportExits
			return
		}
		if r.generations[*rec.worker] != nil {
			r.failed |= reportExits
		}
		w := &reportWorker{generation: g, start: rec.order}
		r.workers[*rec.worker] = w
		g.workers = append(g.workers, w)
	case "worker-exit":
		w := r.workers[*rec.worker]
		if w == nil || w.generation != g || w.exit != 0 {
			r.failed |= reportExits
			return
		}
		w.exit = rec.order
		if !g.consume(*rec.worker) {
			r.failed |= reportExits
		}
	case "stop-request", "restart-request":
		target := ""
		if rec.worker != nil {
			target = *rec.worker
			if w := r.workers[target]; w == nil || w.generation != g || w.exit != 0 {
				r.failed |= reportExits
				return
			}
		}
		g.intents[target]++
	case "supervisor-exit":
		if !g.consume("") {
			r.failed |= reportExits
		}
		for _, w := range g.workers {
			if w.exit == 0 {
				r.failed |= reportExits
			}
		}
		g.closed = true
		if rec.requests != r.completions || rec.records != rec.seq || rec.open != uint64(len(r.open)) {
			r.refuse(reportIncomplete)
		}
		r.lastCheckpoint = true
	}
}

// request applies a final request record.
func (r *reportRun) request(req *evidenceRequest) {
	o, ok := r.open[req.id]
	if !ok || o.generation != r.current {
		// A second close, a close without an admission, or a close by another generation.
		r.refuse(reportSequence)
		return
	}
	delete(r.open, req.id)
	r.completions++
	if !r.requestOrders(req, o.order) {
		r.refuse(reportSequence)
		return
	}
	// A uniquely completed request with a session hash counts for the session threshold when the evidence shows
	// it was a model request; an admission without its final record never reaches this point.
	if req.session != nil && reportModelRequest(req) {
		r.sessions[*req.session] = true
	}
	if req.outcome == "gateway-fault" {
		r.failed |= reportFault
	}
	r.judge(req)
}

// reportModelRequest reports whether a completed request is evidenced as a model request: the sentry observed it,
// any of its confirmed submissions has usable routing fields (its model may be null), or its finish has usable
// routing fields with a non-null model. A submission or finish that is not usable supplies no evidence and does
// not cancel evidence from another leg; a request answered locally without any of it, such as a health or
// catalog probe, is not evidenced.
func reportModelRequest(req *evidenceRequest) bool {
	if len(req.sentry.events) != 0 || req.model != nil && reportUsable(req.backend, req.provider, req.model) {
		return true
	}
	return slices.ContainsFunc(req.submissions, func(s evidenceSubmission) bool {
		return reportUsable(s.backend, s.provider, s.model)
	})
}

// requestOrders checks that each ordered array of a request is strictly increasing after the request's own
// admission and that no order is used twice in the run, and records the orders.
func (r *reportRun) requestOrders(req *evidenceRequest, admitted uint64) bool {
	prev := admitted
	for _, d := range req.deliveries {
		if d.order <= prev || !r.orders.add(d.order) {
			return false
		}
		prev = d.order
	}
	prev = admitted
	for _, s := range req.submissions {
		if s.order <= prev || !r.orders.add(s.order) {
			return false
		}
		prev = s.order
	}
	prev = admitted
	for _, e := range req.sentry.events {
		if e.order <= prev || !r.orders.add(e.order) {
			return false
		}
		prev = e.order
	}
	r.maxOrder = max(r.maxOrder, r.orders.max)
	return true
}

// judge applies the relay, submission, coverage and sentry rules to a request whose orders are sound.
func (r *reportRun) judge(req *evidenceRequest) {
	dels := req.deliveries
	// span returns the delivery an order belongs to: the last one before it, or -1.
	span := func(order uint64) int {
		return sort.Search(len(dels), func(i int) bool { return dels[i].order > order }) - 1
	}

	// Each delivery goes to a live worker of the request's generation, and the relay never delivers a request
	// to the same worker generation twice in a row.
	for k, d := range dels {
		if !r.liveAt(d.worker, d.order) {
			r.failed |= reportRelay
		}
		if k > 0 && dels[k-1].worker == d.worker {
			r.failed |= reportRelay
		}
	}

	// handoffs[k] lists the confirmed submissions attributed to delivery k, in order.
	handoffs := make([][]evidenceSubmission, len(dels))
	earlier := false
	submitter := -1 // The delivery of the latest submission so far.
	for _, s := range req.submissions {
		k := span(s.order)
		// A submission is made by the worker of its delivery while that worker is alive.
		if k < 0 || dels[k].worker != s.worker || !r.liveAt(s.worker, s.order) {
			r.failed |= reportSubmissions
			continue
		}
		onDelivery := handoffs[k]
		switch s.cause {
		case "first":
			if earlier {
				r.failed |= reportSubmissions
			}
		case "upgrade-retry", "compaction-retry":
			// The source retries a proxy handoff only, on the same delivery and the same upstream branch.
			if len(onDelivery) == 0 || !reportSameBranch(onDelivery[len(onDelivery)-1], s) || s.backend != "proxy" ||
				s.cause == "compaction-retry" && req.phase != "compaction" {
				r.failed |= reportSubmissions
			}
		case "relay-resend":
			// A resend follows an actual submission on an earlier delivery, goes to another worker, and that
			// submitting worker exited strictly between the two deliveries.
			if !earlier {
				r.failed |= reportSubmissions
			} else if len(onDelivery) != 0 || submitter == k || !r.exitedBetween(dels[submitter], dels[k]) {
				r.failed |= reportRelay
			}
		}
		handoffs[k] = append(onDelivery, s)
		earlier = true
		submitter = k
		if s.backend == "anthropic" && reportAnthropicModel(s.model) {
			r.anthropic = true
		}
		if s.backend == "proxy" && s.provider != nil && *s.provider == "codex" && reportCodexModel(s.model) {
			r.codex = true
		}
		if req.phase == "compaction" {
			r.compactionRun = true
		}
	}

	final := len(dels) - 1
	// A compaction that reached the upstream shows its submission on the delivery that answered it.
	if req.phase == "compaction" && (req.outcome == "ok" || req.outcome == "upstream-error-relayed") && (final < 0 || len(handoffs[final]) == 0) {
		r.failed |= reportSubmissions
	}

	r.judgeSentry(req, span, handoffs)
}

// liveAt reports whether worker was started by the current generation before order and had not exited by then.
func (r *reportRun) liveAt(worker string, order uint64) bool {
	w := r.workers[worker]
	return w != nil && w.generation == r.current && w.start < order && (w.exit == 0 || w.exit > order)
}

// reportSameBranch reports whether a retry goes to the upstream branch of the handoff it repeats.
func reportSameBranch(handoff, retry evidenceSubmission) bool {
	return handoff.backend == retry.backend && reportSameString(handoff.provider, retry.provider) && reportSameString(handoff.model, retry.model)
}

func reportSameString(a, b *string) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}

// exitedBetween reports whether the worker of the earlier delivery exited strictly between it and the later
// delivery, which went to a different worker.
func (r *reportRun) exitedBetween(earlier, later evidenceDelivery) bool {
	w := r.workers[earlier.worker]
	return earlier.worker != later.worker && w != nil && w.exit > earlier.order && w.exit < later.order
}

// judgeSentry checks a request's sentry events and summary and queues the events for replay.
//
// An event belongs to the delivery of its order and must come from that delivery's worker while it is alive.
// An admission precedes the first handoff of its delivery and occurs at most once on it; a usage or overflow
// observation is derived from an upstream response, so it follows a confirmed handoff on its own delivery. A
// refused admission answers the client with the synthetic 413 on the final delivery, which then has no handoff
// and so no later observation.
func (r *reportRun) judgeSentry(req *evidenceRequest, span func(uint64) int, handoffs [][]evidenceSubmission) {
	dels := req.deliveries
	final := len(dels) - 1
	t := req.sentry
	admitted := make([]bool, len(dels))
	refused, finalRefusal := false, false
	for _, e := range t.events {
		k := span(e.order)
		if k < 0 || dels[k].worker != e.worker || !r.liveAt(e.worker, e.order) || !reportCovered(e) {
			r.failed |= reportSentry
			continue
		}
		handedOff := len(handoffs[k]) != 0 && handoffs[k][0].order < e.order
		switch e.event {
		case "admission":
			// Compaction bypasses the latch, so it records no admission.
			if req.phase == "compaction" || e.completed || admitted[k] || handedOff {
				r.failed |= reportSentry
				continue
			}
			admitted[k] = true
			if e.refused {
				refused = true
				if k != final || len(handoffs[k]) != 0 || req.outcome != "sentry-413" && req.outcome != "client-abort" ||
					req.status != nil && *req.status != 413 {
					r.failed |= reportSentry
				}
				finalRefusal = finalRefusal || k == final
			}
		case "usage":
			if e.refused || e.completed && req.phase == "compaction" || !handedOff {
				r.failed |= reportSentry
				continue
			}
		case "overflow":
			if e.refused || e.completed || !handedOff {
				r.failed |= reportSentry
				continue
			}
		}
		r.replay.push(r.current.id, e)
	}
	if req.outcome == "sentry-413" && !finalRefusal {
		r.failed |= reportSentry
	}

	// The summary's key, model key, route and enabled flag describe the final delivery: each observation of
	// that delivery carries the same four fields, and earlier deliveries are not compared with them. A sentry
	// key is derived from the session, so it needs one. Only the summary's trigger, states and refusal flag are
	// derived from the events of all deliveries.
	if t.key != nil && (!t.enabled || req.session == nil) {
		r.failed |= reportSentry
	}
	for _, e := range t.events {
		if span(e.order) == final && (!reportSameString(e.key, t.key) || !reportSameString(e.modelKey, t.modelKey) ||
			e.route != t.route || e.enabled != t.enabled) {
			r.failed |= reportSentry
		}
		if e.key != nil && req.session == nil {
			r.failed |= reportSentry
		}
	}
	if len(t.events) == 0 {
		if t.trigger != nil || t.before != "absent" || t.after != "absent" || t.refused {
			r.failed |= reportSentry
		}
		return
	}
	first, last := t.events[0], t.events[len(t.events)-1]
	if !reportSameTrigger(t.trigger, first.trigger) || t.before != first.before || t.after != last.after || t.refused != refused {
		r.failed |= reportSentry
	}
}

// reportCovered reports whether the sentry observes a request as the event describes it: enabled, with a
// session key, a recognized model state and a route the sentry guards.
func reportCovered(e evidenceEvent) bool {
	return e.enabled && e.key != nil && e.modelKey != nil && (e.route == "proxy-messages" || e.route == "grok-messages") &&
		reportModelKey(*e.modelKey)
}

func reportSameTrigger(a, b *float64) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}

// drain replays the queued sentry events that no unread record can precede: every event of a request still open
// in the current generation has a larger order than that request's admission, and every later admission has a
// larger order than all orders read so far. At the end of the run, all reports that every event is final.
func (r *reportRun) drain(all bool) {
	for r.head < len(r.queue) {
		ref := r.queue[r.head]
		if o, ok := r.open[ref.id]; ok && o.generation == r.current {
			break
		}
		r.head++
	}
	if r.head > len(r.queue)/2 {
		r.queue = append(r.queue[:0], r.queue[r.head:]...)
		r.head = 0
	}
	limit, bounded := uint64(0), false
	if !all && r.head < len(r.queue) {
		limit, bounded = r.queue[r.head].order, true
	}
	if !r.replay.run(limit, bounded) {
		r.failed |= reportSentry
	}
}

// verdict returns the run's verdict once all of its records have been read.
func (r *reportRun) verdict() reportVerdict {
	if r.structural >= reportSequence {
		return reportVerdict{structural: r.structural}
	}
	r.drain(true)
	// The run must end at a checkpoint, with every admission closed and every order from 1 to the largest one
	// recorded; a missing order is a reservation whose effect never reached the evidence.
	if !r.lastCheckpoint || len(r.open) != 0 || r.orders.count != r.orders.max {
		r.refuse(reportIncomplete)
	}
	if r.structural != reportSound {
		return reportVerdict{structural: r.structural}
	}
	failed := r.failed
	if !r.anthropic || !r.codex || !r.compactionRun {
		failed |= reportCoverage
	}
	if len(r.sessions) < reportMinSessions && r.latest.Sub(r.earliest) < reportMinDuration {
		failed |= reportDuration
	}
	return reportVerdict{failed: failed, sessions: uint64(len(r.sessions)), requests: r.completions}
}

// reportOrders is the set of logical orders used in a run, kept as a sparse bitmap of 64-order words.
type reportOrders struct {
	words      map[uint64]uint64
	count, max uint64
}

// add records n and reports false when it was already used.
func (o *reportOrders) add(n uint64) bool {
	if o.words == nil {
		o.words = make(map[uint64]uint64)
	}
	word, bit := n>>6, uint64(1)<<(n&63)
	if o.words[word]&bit != 0 {
		return false
	}
	o.words[word] |= bit
	o.count++
	o.max = max(o.max, n)
	return true
}

// reportReplay recomputes the sentry latches from the events in logical order. A latch belongs to one supervisor
// generation, one worker generation, one session key and one model state, as the worker's memory does.
type reportReplay struct {
	pending reportPendingEvents
	latches map[reportLatchKey]reportLatch
}

type reportLatchKey struct{ supervisor, worker, key, modelKey string }

// reportLatch is an allocated latch: the last positive usage sum and whether it has fired.
type reportLatch struct {
	usage float64
	fired bool
}

type reportPending struct {
	supervisor string
	event      evidenceEvent
}

// reportPendingEvents is a min-heap of events by order.
type reportPendingEvents []reportPending

func (h reportPendingEvents) Len() int           { return len(h) }
func (h reportPendingEvents) Less(i, j int) bool { return h[i].event.order < h[j].event.order }
func (h reportPendingEvents) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *reportPendingEvents) Push(x any)        { *h = append(*h, x.(reportPending)) }

func (h *reportPendingEvents) Pop() any {
	old := *h
	x := old[len(old)-1]
	old[len(old)-1] = reportPending{} // Release the event's strings and pointers held by the backing array.
	*h = old[:len(old)-1]
	return x
}

func (p *reportReplay) push(supervisor string, e evidenceEvent) {
	heap.Push(&p.pending, reportPending{supervisor: supervisor, event: e})
}

// run replays every queued event, or only those below limit when bounded, and reports whether each recorded
// transition matched the replayed one.
func (p *reportReplay) run(limit uint64, bounded bool) bool {
	ok := true
	for len(p.pending) > 0 && (!bounded || p.pending[0].event.order < limit) {
		next := heap.Pop(&p.pending).(reportPending)
		if !p.apply(next.supervisor, next.event) {
			ok = false
		}
	}
	return ok
}

// apply replays one event with the landed worker's rules and reports whether its recorded states and refusal
// match. Labels come from the event's own trigger, never from a recorded state: absent before any allocation,
// fired while fired, otherwise armed-high when the usage is above the trigger and armed-low when it is not.
func (p *reportReplay) apply(supervisor string, e evidenceEvent) bool {
	if p.latches == nil {
		p.latches = make(map[reportLatchKey]reportLatch)
	}
	k := reportLatchKey{supervisor, e.worker, *e.key, *e.modelKey}
	l, allocated := p.latches[k]
	before := reportLabel(l, allocated, e.trigger)
	refused := false
	switch e.event {
	case "admission":
		// An ordinary admission refuses once when the usage is above the trigger and the latch has not fired; an
		// absent latch is not allocated.
		if allocated && !l.fired && e.trigger != nil && l.usage > *e.trigger {
			l.fired, refused = true, true
			p.latches[k] = l
		}
	case "usage":
		// A sum that is not positive, or one for a model without a trigger, is ignored. A fired latch rearms
		// below the low watermark, or on a completed ordinary turn above the trigger.
		if *e.u > 0 && e.trigger != nil {
			if allocated && l.fired {
				trigger := *e.trigger
				low := trigger - min(40000, trigger*0.25)
				l.fired = !(*e.u < low || e.completed && *e.u > trigger)
			}
			l.usage, allocated = *e.u, true
			p.latches[k] = l
		}
	case "overflow":
		l.fired, allocated = true, true
		p.latches[k] = l
	}
	return before == e.before && reportLabel(l, allocated, e.trigger) == e.after && refused == e.refused
}

// reportLabel names a latch state; an allocated latch that has not fired has no label without a trigger.
func reportLabel(l reportLatch, allocated bool, trigger *float64) string {
	switch {
	case !allocated:
		return "absent"
	case l.fired:
		return "fired"
	case trigger == nil:
		return ""
	case l.usage > *trigger:
		return "armed-high"
	}
	return "armed-low"
}
