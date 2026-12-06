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

package main

import (
	"bytes"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/zchee/claude-code-model-gateway/internal/migrate"
)

// observeRefusal is the fixed class of an observer refusal. There are exactly ten classes: "admission" (a socket peer
// whose UID, cgroup or image does not match), "transport" (a listener fault, a peer over the connection limit or a
// missed I/O deadline), "stream" (an unterminated record, or a record, byte or row count over its limit), "fence" (a
// fence frame that does not decode or that the state machine does not admit, or a ledger left open), "identity" (a
// process sample that is missing, unreadable or inconsistent), "health" (a health answer or endpoint that is not the
// strict one), "journal" (a migration history that is invalid, over budget, ambiguous, unreadable or torn), "path" (a
// stage path whose rooted traversal fails other than by absence), "launch" (an invalid unit, account or identity) and
// "unit" (a launched unit that failed, was interrupted or whose teardown is not confirmed). The class is the only
// refusal text the observer prints or returns to a fence peer; the cause stays private.
type observeRefusal string

// observeRefusalError is a refusal of one class. Its text names only the class; the cause is reachable through
// errors.Is and errors.As and is never printed by the observer.
type observeRefusalError struct {
	class observeRefusal
	cause error
}

func (e *observeRefusalError) Error() string { return "observe refused: " + string(e.class) }

func (e *observeRefusalError) Unwrap() error { return e.cause }

// newObserveRefusal returns an error of class whose private cause is cause. observeRefusalOf finds class in it and in
// every error that wraps it.
func newObserveRefusal(class observeRefusal, cause error) error {
	return &observeRefusalError{class: class, cause: cause}
}

// observeRefusalOf returns the refusal class err carries anywhere in its chain, and false when it carries none. When
// refusals wrap refusals, the outermost class is the one the operation reports.
func observeRefusalOf(err error) (observeRefusal, bool) {
	var refusal *observeRefusalError
	if !errors.As(err, &refusal) {
		return "", false
	}
	return refusal.class, true
}

// observeRefusalLine returns the complete public refusal line for class, exactly "migration-evidence: observe
// refused: " followed by the class and one LF.
func observeRefusalLine(class observeRefusal) string {
	return "migration-evidence: observe refused: " + string(class) + "\n"
}

// observerPeer is what the kernel and procfs report about one connected socket peer before any byte of its payload
// is read: the SO_PEERCRED UID and PID, the process birth in clock ticks, the unified cgroup path read from
// /proc/PID/cgroup, and the hex SHA-256 digest of the executable image. PID and birth are sampled facts that later
// samples recheck for consistency; they are not part of the admission.
type observerPeer struct {
	UID    uint32
	PID    int32
	Birth  uint64
	Cgroup string
	Image  string
}

// observerAdmission is the exact identity a socket peer must present before its payload is read: a UID, the exact
// unified cgroup path of the launched unit as systemd reports it (never a suffix, never a name with a unit type
// appended) and the hex SHA-256 digest of the admitted executable image.
type observerAdmission struct {
	UID    uint32
	Cgroup string
	Image  string
}

// admitObserverPeer returns nil only when peer matches admit exactly: equal UID, byte-equal cgroup path and equal
// image digest. An admission with an empty cgroup or image admits no peer. Any mismatch is an admission refusal.
func admitObserverPeer(admit observerAdmission, peer observerPeer) error {
	switch {
	case admit.Cgroup == "" || admit.Image == "":
		return newObserveRefusal("admission", errors.New("the admission names no cgroup or no image"))
	case peer.UID != admit.UID:
		return newObserveRefusal("admission", errors.New("the peer runs as another uid"))
	case peer.Cgroup != admit.Cgroup:
		return newObserveRefusal("admission", errors.New("the peer is in another cgroup"))
	case peer.Image != admit.Image:
		return newObserveRefusal("admission", errors.New("the peer runs another executable image"))
	}
	return nil
}

// fenceFrame is the portable identity of one admitted fence frame, as the observer decoded it from the socket. Op is
// one of "slot_begin", "step_begin", "step_end" and "slot_end". A slot is named by Case, Branch and Slot together.
// Epoch is carried by slot_begin and slot_end frames only: the fence peer's own count of the openings of that slot,
// starting at 1, so that a stale slot frame of an earlier opening is told apart from a frame of the current one. A
// step is named by its slot and Seq; begin and end frames of one step both carry Seq, Step, Operation and Cwd. Exit
// and Signal are what a step_end frame reports about the step's command, never an observation of it. Hooks are the
// claims reportedClaim made from the step_end frame's hooks, in frame order: a hook's reported dispatch and exit, never
// a wait the observer saw.
type fenceFrame struct {
	Op        string
	Case      string
	Branch    string
	Slot      string
	Epoch     uint64
	Seq       uint64
	Step      string
	Operation string
	Cwd       string
	Exit      *uint64
	Signal    *uint64
	Hooks     []privateClaim
}

// fenceEdge is what one admitted frame did to the ledger: the epoch of the slot the frame belongs to and, for a
// step_end, the window it closed.
type fenceEdge struct {
	Epoch  uint64
	Closed *privateWindowRecord
}

// fenceLedger is the observer's strict fence state machine. It is not safe for concurrent use; the observer applies
// frames under its own lock.
//
// Invariants: a slot_begin opens a slot that is not open, and its Epoch must be one more than the slot's previous
// epoch (1 for a first opening); a step_begin needs its slot open with no step open in it, a positive Seq and a
// nonempty Step, and a (Case, Branch, Seq) never used before in the run, in any slot or epoch; a step_end must name
// the open step of its own slot with equal Seq, Step, Operation and Cwd, and closes one window whose span runs from
// the begin tick to the end tick; a slot_end needs its slot open with no step open and an Epoch equal to the open
// slot's. Any other frame, including an unknown operation, is a fence refusal. After finish, every frame is refused.
type fenceLedger struct {
	finished bool
	// openings counts every committed slot_begin of the run, reopenings included.
	openings uint64
	// epochs holds the epoch of the latest opening of every slot ever opened.
	epochs map[fenceSlotKey]uint64
	// open holds the open slots.
	open map[fenceSlotKey]*fenceOpenSlot
	// seqs holds every (Case, Branch, Seq) a step_begin used.
	seqs map[fenceSeqKey]struct{}
	// windows are the closed windows in closing order.
	windows []privateWindowRecord
}

// fenceSlotKey names a slot.
type fenceSlotKey struct {
	Case, Branch, Slot string
}

// fenceSeqKey names a step sequence number of one cycle.
type fenceSeqKey struct {
	Case, Branch string
	Seq          uint64
}

// fenceOpenSlot is an open slot and its open step, nil when no step is open.
type fenceOpenSlot struct {
	epoch uint64
	step  *fenceOpenStep
}

// fenceOpenStep is the begin frame of an open step and the tick it was admitted at.
type fenceOpenStep struct {
	seq                  uint64
	step, operation, cwd string
	begin                uint64
}

// newFenceLedger returns an empty ledger with no open slot or step.
func newFenceLedger() *fenceLedger {
	return &fenceLedger{
		epochs: make(map[fenceSlotKey]uint64),
		open:   make(map[fenceSlotKey]*fenceOpenSlot),
		seqs:   make(map[fenceSeqKey]struct{}),
	}
}

// fenceRefusal is a fence refusal with the fixed private reason text.
func fenceRefusal(reason string) error {
	return newObserveRefusal("fence", errors.New(reason))
}

// The run-wide fence bounds, kept across reconnections: at most observeMaxFenceSlots slot openings, reopenings of a
// slot included, and so at most that many distinct slots and closed slot records, and observeMaxFenceSteps step
// sequences, and so closed windows, in one run. Closing a slot that was admitted is never refused by them. The real
// run has eight cycles (four cases in two branches), each with a handful of slots and tens of steps; 4096 is also the
// private object ceiling.
const (
	observeMaxFenceSlots = 256
	observeMaxFenceSteps = 4096
)

// apply admits frame f at observer tick at, which increases from frame to frame, and returns its edge.
func (l *fenceLedger) apply(f fenceFrame, at uint64) (fenceEdge, error) {
	return l.transition(f, at, true)
}

// transition checks f against the ledger and, only when commit is true and f is admitted, records it. A refused frame
// changes nothing: no epoch or sequence is consumed and no window is closed.
func (l *fenceLedger) transition(f fenceFrame, at uint64, commit bool) (fenceEdge, error) {
	if l.finished {
		return fenceEdge{}, fenceRefusal("a frame after the ledger finished")
	}
	if f.Case == "" || f.Branch == "" || f.Slot == "" {
		return fenceEdge{}, fenceRefusal("a frame without its slot identity")
	}
	k := fenceSlotKey{Case: f.Case, Branch: f.Branch, Slot: f.Slot}
	slot := l.open[k]
	switch f.Op {
	case "slot_begin":
		prev := l.epochs[k]
		switch {
		case slot != nil:
			return fenceEdge{}, fenceRefusal("slot_begin of an open slot")
		case f.Epoch != prev+1:
			return fenceEdge{}, fenceRefusal("slot_begin whose epoch does not follow the slot's previous opening")
		case l.openings >= observeMaxFenceSlots:
			return fenceEdge{}, fenceRefusal("more slot openings than the run admits")
		}
		if commit {
			// A zero ledger reads as empty; its maps are made only when its first slot_begin commits, and every other
			// committing transition needs an open slot.
			if l.epochs == nil {
				l.epochs, l.open, l.seqs = make(map[fenceSlotKey]uint64), make(map[fenceSlotKey]*fenceOpenSlot), make(map[fenceSeqKey]struct{})
			}
			l.openings++
			l.epochs[k] = f.Epoch
			l.open[k] = &fenceOpenSlot{epoch: f.Epoch}
		}
		return fenceEdge{Epoch: f.Epoch}, nil
	case "step_begin":
		switch {
		case f.Epoch != 0:
			return fenceEdge{}, fenceRefusal("a step frame that carries an epoch")
		case slot == nil:
			return fenceEdge{}, fenceRefusal("step_begin without an open slot")
		case slot.step != nil:
			return fenceEdge{}, fenceRefusal("step_begin while a step of the slot is open")
		case f.Seq == 0 || f.Step == "":
			return fenceEdge{}, fenceRefusal("step_begin without a positive seq and a step name")
		}
		sk := fenceSeqKey{Case: f.Case, Branch: f.Branch, Seq: f.Seq}
		if _, used := l.seqs[sk]; used {
			return fenceEdge{}, fenceRefusal("step_begin reuses a seq of its cycle")
		}
		if len(l.seqs) >= observeMaxFenceSteps {
			return fenceEdge{}, fenceRefusal("more steps than the run admits")
		}
		if commit {
			l.seqs[sk] = struct{}{}
			slot.step = &fenceOpenStep{seq: f.Seq, step: f.Step, operation: f.Operation, cwd: f.Cwd, begin: at}
		}
		return fenceEdge{Epoch: slot.epoch}, nil
	case "step_end":
		switch {
		case f.Epoch != 0:
			return fenceEdge{}, fenceRefusal("a step frame that carries an epoch")
		case slot == nil || slot.step == nil:
			return fenceEdge{}, fenceRefusal("step_end without an open step in its slot")
		}
		open := slot.step
		if f.Seq != open.seq || f.Step != open.step || f.Operation != open.operation || f.Cwd != open.cwd {
			return fenceEdge{}, fenceRefusal("step_end that does not name the open step of its slot")
		}
		if !commit {
			return fenceEdge{Epoch: slot.epoch}, nil
		}
		hooks := make([]privateClaim, 0, len(f.Hooks))
		for _, h := range f.Hooks {
			hooks = append(hooks, cloneClaim(h))
		}
		w := privateWindowRecord{
			Case: f.Case, Branch: f.Branch, Slot: f.Slot, Epoch: slot.epoch,
			Seq: open.seq, Step: open.step, Operation: open.operation, Cwd: open.cwd,
			Span:  privateSpan{Begin: open.begin, End: at},
			Claim: reportedClaim(true, f.Exit, f.Signal),
			Hooks: hooks,
		}
		slot.step = nil
		l.windows = append(l.windows, w)
		return fenceEdge{Epoch: slot.epoch, Closed: &w}, nil
	case "slot_end":
		switch {
		case slot == nil:
			return fenceEdge{}, fenceRefusal("slot_end of a slot that is not open")
		case slot.step != nil:
			return fenceEdge{}, fenceRefusal("slot_end while a step of the slot is open")
		case f.Epoch != slot.epoch:
			return fenceEdge{}, fenceRefusal("slot_end whose epoch is not the open slot's")
		}
		if commit {
			delete(l.open, k)
		}
		return fenceEdge{Epoch: slot.epoch}, nil
	}
	return fenceEdge{}, fenceRefusal("an unknown fence operation")
}

// finish ends the ledger and returns every closed window in closing order. Any open slot or step is a fence refusal:
// an open window is never discarded.
func (l *fenceLedger) finish() ([]privateWindowRecord, error) {
	l.finished = true
	if len(l.open) != 0 {
		return nil, fenceRefusal("the ledger finished with an open slot or step")
	}
	return slices.Clone(l.windows), nil
}

// cloneClaim returns c with its own copies of the reported values.
func cloneClaim(c privateClaim) privateClaim {
	if c.Exit != nil {
		c.Exit = new(*c.Exit)
	}
	if c.Signal != nil {
		c.Signal = new(*c.Signal)
	}
	return c
}

// privateClaim is what the fence peer reported about a wait. It is a claim, never an observation of a child, and the
// observer never fills in a missing exit status. Kind is "reported" (an exit status or a signal was reported),
// "unknown" (a dispatched command whose wait nobody reported) or "logical" (a command the peer declares was not
// dispatched, so it has no wait).
type privateClaim struct {
	Kind   string  `json:"kind"`
	Exit   *uint64 `json:"exit"`
	Signal *uint64 `json:"signal"`
}

// reportedClaim classifies a reported wait. A command that was not dispatched is logical with no exit or signal; a
// dispatched one with an exit status or a signal is reported with exactly those values; a dispatched one with neither
// is unknown.
func reportedClaim(dispatched bool, exit, signal *uint64) privateClaim {
	switch {
	case !dispatched:
		return privateClaim{Kind: "logical"}
	case exit == nil && signal == nil:
		return privateClaim{Kind: "unknown"}
	}
	return cloneClaim(privateClaim{Kind: "reported", Exit: exit, Signal: signal})
}

// privateWindowsName is the name reserved for the private window stream: one privateWindowRecord line per closed
// window, in closing order. In this unit the windows are kept in the fence ledger's memory only; no such file is
// written, because the verifier lists the observation directory's exact files.
const privateWindowsName = "windows.jsonl"

// privateWindowRecord is one closed observer window, one line of the private window stream. It names the slot with
// its explicit epoch, the step with its Seq, Step, Operation and Cwd exactly as the begin and end frames carried them,
// the observer ticks of its begin and end frames, the reported claim of its end frame and the end frame's Hooks, in
// frame order (an empty list, never null, for a frame without hooks). Like every private observation stream, a window line carries no version of its own: the
// private schema version is the schema member of original.json.
type privateWindowRecord struct {
	Case      string         `json:"case"`
	Branch    string         `json:"branch"`
	Slot      string         `json:"slot"`
	Epoch     uint64         `json:"epoch"`
	Seq       uint64         `json:"seq"`
	Step      string         `json:"step"`
	Operation string         `json:"operation"`
	Cwd       string         `json:"cwd"`
	Span      privateSpan    `json:"span"`
	Claim     privateClaim   `json:"claim"`
	Hooks     []privateClaim `json:"hooks"`
}

// privateContainmentLabel labels one containment fact and keeps where the fact came from. Label is "unproved" for
// every fact this unit can see: an independent proof of a detached child and of teardown is held with the privileged
// part. Source is "none" (no fact was given), "fence-peer" (the fact names the admitted fence peer itself),
// "reported" (the fact is an identity or a tick the observer was told, not one it sampled) or "after-wait" (a tick
// taken at or after the unit's wait returned).
type privateContainmentLabel struct {
	Label  string `json:"label"`
	Source string `json:"source"`
}

// privateContainmentLabels labels the detached fixture child and the pre-return inventory.
type privateContainmentLabels struct {
	Detached  privateContainmentLabel `json:"detached"`
	PreReturn privateContainmentLabel `json:"preReturn"`
}

// labelContainment labels the detached child and the pre-return inventory. It never labels a fact measured: detached
// is a reported process and test the admitted fence peer; inventoryAt is the tick of a reported inventory and waitAt
// the tick at which the unit's wait returned. The detached source is "none" for PID zero, "fence-peer" for the fence
// peer's own PID and birth, and "reported" otherwise; the pre-return source is "none" for tick zero, "after-wait" for
// a tick at or after waitAt, and "reported" otherwise.
func labelContainment(test, detached privateProc, inventoryAt, waitAt uint64) privateContainmentLabels {
	labels := privateContainmentLabels{
		Detached:  privateContainmentLabel{Label: "unproved", Source: "reported"},
		PreReturn: privateContainmentLabel{Label: "unproved", Source: "reported"},
	}
	switch {
	case detached.PID == 0:
		labels.Detached.Source = "none"
	case detached.PID == test.PID && detached.Birth == test.Birth:
		labels.Detached.Source = "fence-peer"
	}
	switch {
	case inventoryAt == 0:
		labels.PreReturn.Source = "none"
	case inventoryAt >= waitAt:
		labels.PreReturn.Source = "after-wait"
	}
	return labels
}

// parseHealthGeneration is the strict reading of a /healthz body for the observer's helper callers; the verifier keeps
// its own reader, and the observer's inherited host probe reads through parseHealthBodyAndGeneration. The
// body must be at most 1 MiB (1048576 bytes) of valid UTF-8 holding exactly one JSON object and nothing after it but
// insignificant whitespace; no object in it may repeat a member name, also when two spellings decode to one name. Its
// top-level supervisorGeneration member, matched exactly, must be a JSON string holding a lowercase version-4 UUID,
// which is returned. A worker's generation member is never read in its place. Every other body is a health refusal.
func parseHealthGeneration(raw []byte) (string, error) {
	refuse := func(reason string) (string, error) {
		return "", newObserveRefusal("health", errors.New(reason))
	}
	if len(raw) > observeMaxHealthBody {
		return refuse("the health body is over its limit")
	}
	// IsValid also refuses invalid UTF-8 and a member name repeated in any object, two spellings of one name included.
	if !utf8.Valid(raw) || !jsontext.Value(raw).IsValid() {
		return refuse("the health body is not one strict JSON value")
	}
	if v := bytes.TrimSpace(raw); len(v) == 0 || v[0] != '{' {
		return refuse("the health body is not a JSON object")
	}
	var members map[string]jsontext.Value
	if err := json.Unmarshal(raw, &members); err != nil {
		return refuse("the health body does not decode as one object")
	}
	value, ok := members["supervisorGeneration"]
	if !ok || value.Kind() != '"' {
		return refuse("the health body has no string supervisorGeneration")
	}
	var gen string
	if err := json.Unmarshal(value, &gen); err != nil || !uuidV4(gen) {
		return refuse("the supervisorGeneration is not a lowercase version-4 UUID")
	}
	return gen, nil
}

// observeMaxHealthBody is the largest /healthz body the observer reads, 1 MiB.
const observeMaxHealthBody = 1 << 20

// The observer's migration journal limits, part of its contract: a published journal's manifest.json holds at most
// observeMaxJournalManifest bytes and its events.jsonl at most observeMaxJournalEvents bytes, and a migration root
// lists at most observeMaxJournalEntries names, the maxEntries a caller passes to selectJournalHistory. A file over its
// limit, or a listing over the budget, is a journal refusal. The inherited host journal reader does not use the
// selector or these limits yet.
const (
	observeMaxJournalManifest = 1 << 20
	observeMaxJournalEvents   = 16 << 20
	observeMaxJournalEntries  = 64
)

// journalHistory is the replay-validated history of one migration root. Absent is true only when the root holds no
// published journal; every other field then has its zero value.
type journalHistory struct {
	// Absent reports that no published journal exists.
	Absent bool
	// Name is the canonical UTC name of the latest published journal.
	Name string
	// State is migrate.InspectJournal's replay of the latest journal; it is never torn.
	State migrate.JournalState
	// Generation is the generation of the start intent in the validated events, or empty when they hold none.
	Generation string
	// Manifest and Events are the exact bytes the replay validated, of the latest journal only.
	Manifest []byte
	Events   []byte
}

// selectJournalHistory validates a whole migration root listing and returns its latest published history. names is
// the root's complete listing; more than maxEntries names is a journal refusal before anything is read. Entries whose
// name starts with ".preparing-" are skipped and not read; every other entry must be a journal named by a canonical
// UTC timestamp in the migration journal layout. read returns the exact manifest.json and events.jsonl bytes of one
// published journal; a read error is an invalid history, never an absent one. Every published journal is checked with
// migrate.InspectJournal. A torn journal, an invalid one, or an older journal that is unfinished while a later one
// exists is a journal refusal; an older committed or rolled-back journal is finished. The latest journal is the one
// with the greatest timestamp. No published journal is an absent history, not an error. Nothing in the result comes
// from outside names and the bytes read returns.
func selectJournalHistory(names []string, maxEntries int, read func(name string) (manifest, events []byte, err error)) (journalHistory, error) {
	refuse := func(err error) (journalHistory, error) {
		return journalHistory{}, newObserveRefusal("journal", err)
	}
	if len(names) > maxEntries {
		return refuse(fmt.Errorf("the migration root lists %d names, over its budget of %d", len(names), maxEntries))
	}
	journals := make([]string, 0, len(names))
	for _, name := range names {
		if strings.HasPrefix(name, ".preparing-") {
			continue
		}
		at, err := time.Parse(observeJournalNameLayout, name)
		if err != nil || at.UTC().Format(observeJournalNameLayout) != name {
			return refuse(errors.New("a migration root entry is not a canonical journal name"))
		}
		journals = append(journals, name)
	}
	if len(journals) == 0 {
		return journalHistory{Absent: true}, nil
	}
	// Canonical names have one fixed width, so their byte order is their time order.
	slices.Sort(journals)
	if len(slices.Compact(slices.Clone(journals))) != len(journals) {
		return refuse(errors.New("the migration root lists one journal twice"))
	}
	var latest journalHistory
	for i, name := range journals {
		manifest, events, err := read(name)
		if err != nil {
			return refuse(fmt.Errorf("read a published journal: %w", err))
		}
		if len(manifest) > observeMaxJournalManifest || len(events) > observeMaxJournalEvents {
			return refuse(errors.New("a published journal is over its size limit"))
		}
		state, err := migrate.InspectJournal(manifest, events)
		if err != nil {
			return refuse(fmt.Errorf("replay a published journal: %w", err))
		}
		if state.Torn {
			return refuse(errors.New("a published journal is torn"))
		}
		finished := state.Phase == "committed" || state.Phase == "rolled-back"
		if i < len(journals)-1 && !finished {
			return refuse(errors.New("an unfinished journal is older than another published journal"))
		}
		latest = journalHistory{
			Name: name, State: state, Generation: journalStartGeneration(events[:state.ValidBytes]),
			Manifest: manifest, Events: events,
		}
	}
	return latest, nil
}

// observeJournalNameLayout is the canonical UTC name of a published migration journal.
const observeJournalNameLayout = "20060102T150405.000000000Z"

// journalStartGeneration returns the generation of the last start intent of events, which the replay already
// validated, or the empty string when they hold none.
func journalStartGeneration(events []byte) string {
	var gen string
	for line := range bytes.Lines(events) {
		var ev struct {
			Action     string  `json:"action"`
			Op         string  `json:"op"`
			Generation *string `json:"generation"`
		}
		if json.Unmarshal(bytes.TrimSuffix(line, []byte{'\n'}), &ev) != nil {
			continue
		}
		if ev.Action == "intent" && ev.Op == "start" && ev.Generation != nil {
			gen = *ev.Generation
		}
	}
	return gen
}

// pidRecord is one decoded guardian or shim PID record of a slot's state directory.
type pidRecord struct {
	PID        int
	Generation string
}

// resolveOwner returns the one live process that the PID records name with exactly generation gen, with its
// Generation set to gen. gen must be nonempty; a record with an empty or different generation names no owner. Records
// that name the same live PID count once. No matching record, a matching record whose PID is not live, or matching
// records that name two live processes is an identity refusal: there is no fallback to another live process. A
// matching live record is necessary for an owner; it does not prove that the process owns the listening socket.
func resolveOwner(records []pidRecord, live []privateProc, gen string) (privateProc, error) {
	refuse := func(reason string) (privateProc, error) {
		return privateProc{}, newObserveRefusal("identity", errors.New(reason))
	}
	if gen == "" {
		return refuse("no generation to resolve an owner by")
	}
	var owner *privateProc
	for _, rec := range records {
		if rec.Generation != gen {
			continue
		}
		i := slices.IndexFunc(live, func(p privateProc) bool { return rec.PID > 0 && p.PID == uint64(rec.PID) })
		if i < 0 {
			return refuse("a matching pid record names no live process")
		}
		if owner != nil && *owner != live[i] {
			return refuse("matching pid records name two live processes")
		}
		owner = &live[i]
	}
	if owner == nil {
		return refuse("no pid record carries the generation")
	}
	found := *owner
	found.Generation = new(gen)
	return found, nil
}
