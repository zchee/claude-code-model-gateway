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
	"errors"

	"github.com/zchee/claude-code-model-gateway/internal/migrate"
)

// errObserveNotImplemented is returned by every observer entry point declared ahead of its implementation.
var errObserveNotImplemented = errors.New("observer behaviour is not implemented")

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

// newObserveRefusal returns an error of class whose private cause is cause. observeRefusalOf finds class in it and in
// every error that wraps it.
func newObserveRefusal(class observeRefusal, cause error) error {
	return errObserveNotImplemented
}

// observeRefusalOf returns the refusal class err carries anywhere in its chain, and false when it carries none.
func observeRefusalOf(err error) (observeRefusal, bool) {
	return "", false
}

// observeRefusalLine returns the complete public refusal line for class, exactly "migration-evidence: observe
// refused: " followed by the class and one LF.
func observeRefusalLine(class observeRefusal) string {
	return ""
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
	return errObserveNotImplemented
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
type fenceLedger struct{}

// newFenceLedger returns an empty ledger with no open slot or step.
func newFenceLedger() *fenceLedger {
	return &fenceLedger{}
}

// apply admits frame f at observer tick at, which increases from frame to frame, and returns its edge.
func (l *fenceLedger) apply(f fenceFrame, at uint64) (fenceEdge, error) {
	return fenceEdge{}, errObserveNotImplemented
}

// finish ends the ledger and returns every closed window in closing order. Any open slot or step is a fence refusal:
// an open window is never discarded.
func (l *fenceLedger) finish() ([]privateWindowRecord, error) {
	return nil, errObserveNotImplemented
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
	return privateClaim{}
}

// privateWindowsName is the name of the private window stream in the observation directory: one
// privateWindowRecord line per closed window, in closing order.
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
	return privateContainmentLabels{}
}

// parseHealthGeneration is the one strict reading of a /healthz body, shared by the observer and the verifier. The
// body must be at most 1 MiB (1048576 bytes) of valid UTF-8 holding exactly one JSON object and nothing after it but
// insignificant whitespace; no object in it may repeat a member name, also when two spellings decode to one name. Its
// top-level supervisorGeneration member, matched exactly, must be a JSON string holding a lowercase version-4 UUID,
// which is returned. A worker's generation member is never read in its place. Every other body is a health refusal.
func parseHealthGeneration(raw []byte) (string, error) {
	return "", errObserveNotImplemented
}

// The observer's migration journal limits, part of its contract: a published journal's manifest.json holds at most
// observeMaxJournalManifest bytes and its events.jsonl at most observeMaxJournalEvents bytes, and a migration root
// lists at most observeMaxJournalEntries names, the maxEntries the observer passes to selectJournalHistory. A file
// over its limit, or a listing over the budget, is a journal refusal before the over-limit read completes.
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
	return journalHistory{}, errObserveNotImplemented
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
	return privateProc{}, errObserveNotImplemented
}
