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

package ownership

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strconv"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// unknownKind is why an Unknown holder could not be established; each kind has the source's own refusal text
// (lib/process-supervision.js:606-614).
type unknownKind int

const (
	unidentified unknownKind = iota
	timedOut
	hiddenCommand
)

// finding is the outcome of one inspection of the port.
type finding struct {
	class  Class
	pid    int
	image  string
	kind   unknownKind
	reason string
	// record is the stored record an Ours classification compared; the zero record for every other class.
	record procinfo.Record
	// root is the install root Legacy returned for a Foreign or LegacyNode holder.
	root string
	// affirmative is set only on a finding that classify made from one readable sample of the holder, its command line
	// included, before the deadline: the holder of this very inspection, positively observed. It is never inferred from
	// the other fields, and it is false on every refusal, timeout and holder kept from an earlier inspection.
	affirmative bool
}

// resolver inspects one port within one deadline, fixed on entry to Resolve or ResolveReadOnly: the earlier of the
// caller's deadline and the start plus the authority's probe budget. Every evidence call, the record's read and its
// lock wait included, runs under ctx, which derives from the caller's context and ends at that deadline.
type resolver struct {
	a Authority
	// readOnly reads the record as Store.ReadAuthoritativeReadOnly does, without the store's exclusion and writing
	// nothing, a snapshot as of its last matching look; otherwise, as for Resolve, it is read under the exclusion and
	// the read repairs the decimal mirror.
	readOnly bool
	// caller is the context Resolve was given; its cancellation is reported even after ctx's own deadline has passed.
	caller   context.Context
	ctx      context.Context
	name     string
	port     uint16
	deadline time.Time
	// budget is the time from the start to deadline, the figure a timeout refusal names.
	budget time.Duration
}

func (a Authority) resolve(ctx context.Context, name string, port uint16, readOnly bool) (Owner, error) {
	owner, _, err := a.observe(ctx, name, port, readOnly)
	return owner, err
}

// observe is resolve that also reports whether the Owner rests on affirmative evidence of the current holder: the
// final inspection's own readable sample of it, classified before the deadline, and not reduced by the caller's
// cancellation. The Owner and the error are exactly resolve's; the flag grants nothing.
func (a Authority) observe(ctx context.Context, name string, port uint16, readOnly bool) (Owner, bool, error) {
	// The start is the first thing taken, so that neither the validation nor a slow configuration lookup moves the
	// deadline: the time they take is spent from the budget.
	entry := time.Now()
	if port == 0 {
		return Owner{Class: Unknown}, false, fmt.Errorf("resolve the owner of port 0: %w", fs.ErrInvalid)
	}
	// The read-only resolution also refuses a NUL byte in the root or the name, at this same point; Resolve keeps the
	// store's ordinary validation.
	validate := a.Records.validate
	if readOnly {
		validate = a.Records.validateReadOnly
	}
	if err := validate(name); err != nil {
		return Owner{Class: Unknown}, false, fmt.Errorf("resolve the owner of :%d against record %q: %w", port, name, err)
	}
	// The configuration is read only once the request is known to be valid. One absolute deadline covers both
	// inspections; the retry never derives a new one.
	budget := a.NativeProbe().Timeout()
	limit := entry.Add(budget)
	caller := ctx
	ctx, cancel := timedChild(caller, limit)
	defer cancel()
	deadline, _ := ctx.Deadline()
	if deadline.Before(limit) {
		// The caller's earlier deadline bounds the resolution, and the refusal names that time instead.
		budget = deadline.Sub(entry)
	}
	r := &resolver{a: a, readOnly: readOnly, caller: caller, ctx: ctx, name: name, port: port, deadline: deadline, budget: budget}
	// One inspection, and one retry of an inconclusive answer while budget is left, as the source does
	// (lib/process-supervision.js:589-596). The retry's Ours counts only for the holder the first inspection saw.
	first := r.inspect()
	if first.class != Unknown {
		return r.observed(first)
	}
	if r.expired() {
		// An inconclusive inspection with no budget left for its retry ends as the budget's end, not as what the
		// inspection could not tell.
		first.kind, first.affirmative = timedOut, false
		return r.observed(first)
	}
	retry := r.inspect()
	switch retry.class {
	case Unowned, Foreign, LegacyNode, PortOwned:
		return r.observed(retry)
	case Ours:
		if retry.pid == first.pid {
			return r.observed(retry)
		}
	}
	combined := finding{class: Unknown, pid: first.pid, image: first.image}
	if retry.pid != 0 {
		combined.pid, combined.image = retry.pid, retry.image
	}
	if retry.class == Unknown {
		// Only the retry's own reading of the holder it found is evidence of the current holder; a holder the first
		// inspection saw, or one the retry classified as ours under another number, is not.
		combined.kind, combined.affirmative = retry.kind, retry.affirmative
	}
	return r.observed(combined)
}

// observed renders f as owner does and reports whether the rendered Owner is f's affirmative finding: a finding that
// owner reduced because the caller was cancelled is not.
func (r *resolver) observed(f finding) (Owner, bool, error) {
	o, err := r.owner(f)
	return o, f.affirmative && err == nil, err
}

// expired reports whether the caller's context or the resolution's own has ended, or the clock has reached the
// resolution's deadline before its timer recorded it: evidence that arrives at or after that moment proves nothing.
func (r *resolver) expired() bool {
	return r.caller.Err() != nil || r.ctx.Err() != nil || !time.Now().Before(r.deadline)
}

func (r *resolver) unknown(pid int, kind unknownKind) finding {
	return finding{class: Unknown, pid: pid, kind: kind}
}

// inspect observes the port's holder once. Every evidence call is followed by a check of the budget, so that an
// answer that came after it ended is never taken for evidence, and no further call is made.
func (r *resolver) inspect() finding {
	if r.expired() {
		return r.unknown(0, timedOut)
	}
	p := r.a.processes()
	l, err := p.ListenerEvidence(r.ctx, r.port)
	if r.expired() {
		return r.unknown(0, timedOut)
	}
	if err != nil {
		return r.unknown(0, listenerKind(l, err))
	}
	switch l.State {
	case procinfo.ListenerAbsent:
		return finding{class: Unowned}
	case procinfo.ListenerUnresolved:
		return finding{class: PortOwned}
	case procinfo.ListenerIdentified:
		if l.PID > 0 {
			break
		}
		return r.unknown(0, unidentified)
	default:
		// Denied, ambiguous, timed out or inconclusive evidence is never absence.
		return r.unknown(0, listenerKind(l, nil))
	}
	pid := l.PID
	id, err := p.Identity(r.ctx, pid)
	if r.expired() {
		return r.unknown(pid, timedOut)
	}
	switch {
	case errors.Is(err, os.ErrNotExist):
		return r.confirmAbsence(pid)
	case errors.Is(err, context.DeadlineExceeded):
		return r.unknown(pid, timedOut)
	case err != nil:
		return r.unreadable(pid)
	}
	// A classification that completes after the deadline, by a late record read or install comparison, is discarded:
	// only the holder it observed is kept.
	f := r.classify(id)
	if r.expired() {
		late := r.unknown(id.PID, timedOut)
		late.image = id.Image.Path
		return late
	}
	return f
}

func listenerKind(l procinfo.Listener, err error) unknownKind {
	if l.State == procinfo.ListenerTimedOut || errors.Is(err, context.DeadlineExceeded) {
		return timedOut
	}
	return unidentified
}

// confirmAbsence asks the port once more after its holder vanished: a port still bound is held by someone this
// inspection could not identify. An inconclusive identity is never followed by this question.
func (r *resolver) confirmAbsence(pid int) finding {
	if r.expired() {
		return r.unknown(pid, timedOut)
	}
	l, err := r.a.processes().ListenerEvidence(r.ctx, r.port)
	switch {
	case r.expired():
		return r.unknown(pid, timedOut)
	case err == nil && l.State == procinfo.ListenerAbsent:
		return finding{class: Unowned, pid: pid}
	case err != nil || l.State == procinfo.ListenerTimedOut:
		return r.unknown(pid, listenerKind(l, err))
	}
	return r.unknown(pid, unidentified)
}

// unreadable tells a holder whose command line is hidden, as a protected process's is, from one whose sample was
// merely inconclusive: only the first has a process-table row without arguments.
func (r *resolver) unreadable(pid int) finding {
	if r.expired() {
		return r.unknown(pid, timedOut)
	}
	table, err := r.a.processes().Table(r.ctx)
	if r.expired() {
		return r.unknown(pid, timedOut)
	}
	if row, ok := table[pid]; err == nil && ok && len(row.Argv) == 0 {
		return r.unknown(pid, hiddenCommand)
	}
	return r.unknown(pid, unidentified)
}

// classify judges a readable holder. Only this root's record naming the holder's number can make it Ours, and a
// record that names it but contradicts the sample makes it Unknown: a reused number is not another install. Only a
// Node gateway's command line names an install root, so only it can be Foreign or this install's LegacyNode. The
// record is read once, and an Ours finding carries that very record, so the record returned is the one judged, as of
// that read.
func (r *resolver) classify(id procinfo.Identity) finding {
	if len(id.Argv) == 0 {
		return finding{class: Unknown, pid: id.PID, image: id.Image.Path, kind: hiddenCommand}
	}
	unknown := finding{class: Unknown, pid: id.PID, image: id.Image.Path, kind: unidentified, affirmative: true}
	var record procinfo.Record
	var err error
	if r.readOnly {
		record, err = r.a.Records.ReadAuthoritativeReadOnly(r.ctx, r.name)
	} else {
		record, err = r.a.Records.load(r.ctx, r.name)
	}
	// Once the budget has expired nothing more is started: not the comparison, and not the Legacy reading, which has
	// no context and may itself read the file system.
	if r.expired() {
		return finding{class: Unknown, pid: id.PID, image: id.Image.Path, kind: timedOut}
	}
	if err == nil && record.PID == id.PID {
		if contradiction(record, id) == "" && record.Port == r.port {
			return finding{class: Ours, pid: id.PID, image: id.Image.Path, record: record, affirmative: true}
		}
		return unknown
	}
	if r.a.Legacy == nil {
		return unknown
	}
	root, current, ours := r.a.Legacy(id.Argv)
	switch {
	case root == "":
		return unknown
	case ours:
		reason := fmt.Sprintf("refusing to stop PID %d on :%d; it is the Node model-gateway of this install, not this gateway; stop it with its own command; left the listener untouched", id.PID, r.port)
		return finding{class: LegacyNode, pid: id.PID, image: id.Image.Path, reason: reason, root: root, affirmative: true}
	}
	reason := fmt.Sprintf("refusing to stop PID %d on :%d; it belongs to a different install root (%s), not %s", id.PID, r.port, root, current)
	return finding{class: Foreign, pid: id.PID, image: id.Image.Path, reason: reason, root: root, affirmative: true}
}

// owner renders a finding. A cancelled caller is reported as an error beside an Unknown owner, also when it was
// cancelled after the resolution's own deadline had passed, and a definitive finding is then reduced to the holder it
// observed; a deadline, the caller's or the budget's, is the budget's end and is reported only in the refusal text.
// Evidence accepted before the deadline is not discarded because the deadline passes while it is rendered.
func (r *resolver) owner(f finding) (Owner, error) {
	o := Owner{Class: f.class, PID: f.pid, Image: f.image, Reason: f.reason, Record: f.record}
	switch f.class {
	case Foreign, LegacyNode:
		o.Root = f.root
	case Unknown:
		o.Reason = r.unknownReason(f)
		o.Cause = f.kind.cause()
	case PortOwned:
		o.Reason = r.unknownReason(finding{kind: unidentified})
		o.Cause = unidentified.cause()
	}
	if err := r.caller.Err(); errors.Is(err, context.Canceled) {
		if f.class != Unknown {
			// A cancelled caller gets no definitive owner beside its error, only the holder last observed.
			return r.owner(finding{class: Unknown, pid: f.pid, image: f.image, kind: timedOut})
		}
		return o, err
	}
	return o, nil
}

// cause is the source's short spelling of the kind.
func (k unknownKind) cause() string {
	switch k {
	case timedOut:
		return "timeout"
	case hiddenCommand:
		return "unreadable-command"
	}
	return "unidentified"
}

func (r *resolver) unknownReason(f finding) string {
	observed := "unknown"
	if f.pid != 0 {
		observed = strconv.Itoa(f.pid)
	}
	prefix := fmt.Sprintf("could not confirm the owner of :%d (last observed PID %s); ", r.port, observed)
	switch f.kind {
	case timedOut:
		// The ceiling in whole milliseconds, as quotient plus one for a remainder: adding before dividing overflows for
		// the longest budget, which an infinite configuration saturates to.
		budget := max(r.budget, 0)
		ms := budget / time.Millisecond
		if budget%time.Millisecond != 0 {
			ms++
		}
		return prefix + fmt.Sprintf("the ownership probe exhausted its %dms budget (set CODEX_GATEWAY_PROBE_TIMEOUT_MS to override); left the listener untouched", int64(ms))
	case hiddenCommand:
		return prefix + "the owning process did not expose its command line. It may be elevated or otherwise protected, so run stop or setup from a session with the same privileges; left the listener untouched"
	}
	return unidentifiedRefusal(r.port, f.pid)
}
