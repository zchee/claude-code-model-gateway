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

//go:build unix

package migrate_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

const (
	// rbrDeadline bounds every engine call a row makes in process, including the calls that build its fixture.
	// It exceeds the longest bounded wait the engine may take on its own. The engine calls that today's engine
	// never finishes run in a reaped child instead (rollback_terminal_process_test.go).
	rbrDeadline = 60 * time.Second
	// rbrProbeCause is the cause an observation error carries; a probe refusal must report it.
	rbrProbeCause = "guardian record unreadable: permission denied"
	// rbrOtherGeneration is a valid generation that is not the journal's.
	rbrOtherGeneration = "0b1d6f3e-5c2a-4e8b-9f10-2a3b4c5d6e7f"
	// rbrTorn is an unacknowledged partial event line.
	rbrTorn = `{"seq":99,"action":"intent","op":"st`
	// rbrOperatorMarker is a stop marker the operator's Node stop wrote before the migration.
	rbrOperatorMarker = `{"stoppedAt":"2026-12-01T00:00:00.000Z"}`
	// rbrSecretMarker starts every start token the observer returns. A token is a secret, so no output may carry it.
	rbrSecretMarker = "rbr-secret-start-token-"
)

// rbrThird is content that is neither the preimage nor the postimage of any item and carries neither hook string,
// so no owned-entry merge applies to it.
var rbrThird = []byte(`{"edited":"by hand"}` + "\n")

// rbrCommands are the commands a rollback prints for the operator, with their quoting, as the plan fixes them.
func rbrCommands(projectDir, oldCLI string) []string {
	qp, qc := engTPosixQuote(projectDir), engTPosixQuote(oldCLI)
	return []string{
		"claude plugin enable model-gateway@eigenwise-toolshed --scope user",
		"cd -- " + qp + " && claude plugin enable model-gateway@eigenwise-toolshed --scope project",
		"cd -- " + qp + " && claude plugin enable model-gateway@eigenwise-toolshed --scope local",
		"node " + qc + " start",
	}
}

// rbrItem is the part of a manifest item the rows read.
type rbrItem struct {
	ID        uint64   `json:"id"`
	Role      string   `json:"role"`
	Path      string   `json:"path"`
	Target    string   `json:"target"`
	LinkGroup uint64   `json:"linkGroup"`
	Before    rbrImage `json:"before"`
	After     rbrImage `json:"after"`
}

// rbrImage is a journaled image: absent, or a regular file with its permission bits and digest.
type rbrImage struct {
	Kind   string  `json:"kind"`
	Mode   uint32  `json:"mode"`
	SHA256 *string `json:"sha256"`
}

func (a rbrImage) same(b rbrImage) bool {
	return a.Kind == b.Kind && a.Mode == b.Mode && (a.SHA256 == nil) == (b.SHA256 == nil) && (a.SHA256 == nil || *a.SHA256 == *b.SHA256)
}

// rbrRoleOp is the forward operation that applies an item of each role.
var rbrRoleOp = map[string]string{
	"stable":     "install",
	"launcher":   "publish",
	"updater":    "publish",
	"breadcrumb": "publish",
	"settings":   "settings",
	"marker":     "marker",
}

// rbrEvent is one events.jsonl record, in the journal's field order.
type rbrEvent struct {
	Seq        uint64  `json:"seq"`
	Action     string  `json:"action"`
	Op         string  `json:"op"`
	Item       uint64  `json:"item"`
	Pre        *string `json:"pre"`
	Post       *string `json:"post"`
	Generation *string `json:"generation"`
}

// rbrStep is the part of an appended event a row compares.
type rbrStep struct {
	Action string
	Op     string
	Item   uint64
}

func rbrIntent(op string, item uint64) rbrStep { return rbrStep{Action: "intent", Op: op, Item: item} }

func rbrDone(op string, item uint64) rbrStep { return rbrStep{Action: "done", Op: op, Item: item} }

func rbrJoin(parts ...[]rbrStep) []rbrStep { return slices.Concat(parts...) }

func rbrOneOf(alts ...[]rbrStep) [][]rbrStep { return alts }

// rbrRestores is one exact restore pair per item, in the order given.
func rbrRestores(ids ...uint64) []rbrStep {
	var steps []rbrStep
	for _, id := range ids {
		steps = append(steps, rbrIntent("restore", id), rbrDone("restore", id))
	}
	return steps
}

var (
	rbrReverse  = []rbrStep{rbrIntent("reverse", 0), rbrDone("reverse", 0)}
	rbrStopPair = []rbrStep{rbrIntent("stop", 0), rbrDone("stop", 0)}
	rbrFinish   = []rbrStep{rbrIntent("rolled-back", 0), rbrDone("rolled-back", 0)}
)

// rbrEntry is the inventory record of one path: every stable metadata field and the content, never the access
// time.
type rbrEntry struct {
	Dev    uint64
	Mode   uint32
	UID    uint32
	GID    uint32
	Size   int64
	Digest string
	Link   string
	Ino    uint64
	Nlink  uint64
	Mtime  int64
	Ctime  int64
}

// rbrInventory records every entry under root without following links or opening anything but regular files.
func rbrInventory(t *testing.T, root string) map[string]rbrEntry {
	t.Helper()
	inv := make(map[string]rbrEntry)
	err := filepath.WalkDir(root, func(path string, _ fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		var st unix.Stat_t
		if err := unix.Lstat(path, &st); err != nil {
			return err
		}
		e := rbrEntry{
			Dev:   uint64(st.Dev),
			Mode:  uint32(st.Mode),
			UID:   st.Uid,
			GID:   st.Gid,
			Size:  st.Size,
			Ino:   st.Ino,
			Nlink: uint64(st.Nlink),
			Mtime: st.Mtim.Nano(),
			Ctime: st.Ctim.Nano(),
		}
		switch uint32(st.Mode) & unix.S_IFMT {
		case unix.S_IFREG:
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(data)
			e.Digest = hex.EncodeToString(sum[:])
		case unix.S_IFLNK:
			link, err := os.Readlink(path)
			if err != nil {
				return err
			}
			e.Link = link
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		inv[rel] = e
		return nil
	})
	if err != nil {
		t.Fatalf("inventory of %s: %v", root, err)
	}
	return inv
}

// rbrObservation is the generation and journal directory one observation was made for.
type rbrObservation struct {
	Generation string `json:"generation"`
	JournalDir string `json:"journalDir"`
}

// rbrAnswer is one observer answer.
type rbrAnswer struct {
	state string
	rec   procinfo.Record
	err   error
}

// rbrWorld scripts what the observer reports. Scripted answers come first, one per call; then a stopped process is
// absent; then a gate, when set, answers whenever it accepts the journal's events at the moment of the call;
// otherwise the steady answer holds. The world never gives up on its own, so a valid polling policy is never cut
// short by the row.
type rbrWorld struct {
	state           string
	rec             procinfo.Record
	err             error
	script          []rbrAnswer
	gate            func(events []byte) (rbrAnswer, bool)
	stopTurnsAbsent bool
	// cancelAt cancels the call's context during that observation (1-based).
	cancelAt int
	cancel   context.CancelFunc

	stopped  bool
	calls    int
	observed []rbrObservation
	// events holds the journal's events at each observation, and answers the answer given to it ("state
	// generation").
	events  []string
	answers []string
	// readErr is the first failure to read the journal at an observation; the observation then reports an error.
	readErr error
}

// rbrAnswerLog is how an answer is logged: its state and the generation of its record.
func rbrAnswerLog(state string, rec procinfo.Record) string { return state + " " + rec.Generation }

func (w *rbrWorld) install(h *rbrHome) {
	f := h.f
	f.onObserve = func(_ context.Context, generation, journalDir string) (string, procinfo.Record, error) {
		w.calls++
		w.observed = append(w.observed, rbrObservation{Generation: generation, JournalDir: journalDir})
		data, err := os.ReadFile(filepath.Join(h.jDir, "events.jsonl"))
		if err != nil {
			if w.readErr == nil {
				w.readErr = err
			}
			w.events = append(w.events, "")
			w.answers = append(w.answers, "unreadable journal")
			return "unknown", procinfo.Record{}, fmt.Errorf("the fixture could not read the journal: %w", err)
		}
		w.events = append(w.events, string(data))
		if w.cancelAt == w.calls && w.cancel != nil {
			w.cancel()
		}
		a := rbrAnswer{state: w.state, rec: w.rec, err: w.err}
		switch {
		case len(w.script) > 0:
			a = w.script[0]
			w.script = w.script[1:]
		case w.stopped:
			a = rbrAnswer{state: "absent"}
		case w.gate != nil:
			if g, ok := w.gate(data); ok {
				a = g
			}
		}
		w.answers = append(w.answers, rbrAnswerLog(a.state, a.rec))
		return a.state, a.rec, a.err
	}
	f.onStop = func(context.Context, procinfo.Record) error {
		if w.stopTurnsAbsent {
			w.stopped = true
		}
		return nil
	}
	f.onStart = func(context.Context, string, string) error {
		return errors.New("a rollback must not start a gateway")
	}
	f.startCalls, f.stopCalls, f.hookCalls, f.restoreCalls, f.installCalls = nil, nil, nil, nil, nil
}

// rbrColumn names one observation column of the decision table.
type rbrColumn string

const (
	rbrEmpty        rbrColumn = "empty"
	rbrMatch        rbrColumn = "match"
	rbrOther        rbrColumn = "other"
	rbrOtherPending rbrColumn = "other pending"
	rbrForeign      rbrColumn = "foreign"
	rbrPending      rbrColumn = "pending"
	rbrError        rbrColumn = "error"
	rbrUnknown      rbrColumn = "unknown"
)

var rbrColumns = []rbrColumn{rbrEmpty, rbrMatch, rbrOther, rbrOtherPending, rbrForeign, rbrPending, rbrError, rbrUnknown}

// rbrColumnName names the input a column carries. Without a journal generation no observation can be a true
// match or a pending launch of the journal; those columns then carry defensive inputs and say so. The match column
// then carries the other column's input, and so shares its expectation.
func rbrColumnName(col rbrColumn, hasGen bool) string {
	switch {
	case !hasGen && col == rbrMatch:
		return "a serving owner of another generation where the journal has none (the other column's input)"
	case !hasGen && col == rbrPending:
		return "a pending launch without a record or a journal generation"
	case col == rbrOtherPending:
		return "a pending owner of another generation"
	case col == rbrUnknown:
		return "an unidentified holder without an error"
	}
	return string(col)
}

// rbrRecord is a supervisor record of generation gen.
func rbrRecord(stateDir, gen string, pid int) procinfo.Record {
	return procinfo.Record{
		PID:        pid,
		Command:    "guardian",
		StartedAt:  "2026-12-02T00:00:00Z",
		Role:       "supervisor",
		StateRoot:  stateDir,
		Generation: gen,
		Port:       18764,
		Version:    "0.57.0",
		StartToken: procinfo.StartToken(rbrSecretMarker + strconv.Itoa(pid)),
	}
}

// rbrWorldFor is the world of one column for a journal whose generation is gen (empty when the journal has none)
// and whose started supervisor was h.rec.
func rbrWorldFor(col rbrColumn, h *rbrHome, gen string) *rbrWorld {
	other := rbrRecord(h.f.opts.StateDir, rbrOtherGeneration, 5151)
	switch col {
	case rbrEmpty:
		return &rbrWorld{state: "absent", stopTurnsAbsent: true}
	case rbrMatch:
		if gen == "" {
			return &rbrWorld{state: "serving", rec: other}
		}
		return &rbrWorld{state: "serving", rec: h.rec, stopTurnsAbsent: true}
	case rbrOther:
		return &rbrWorld{state: "serving", rec: other}
	case rbrOtherPending:
		return &rbrWorld{state: "pending", rec: other}
	case rbrForeign:
		return &rbrWorld{state: "foreign"}
	case rbrPending:
		if gen == "" {
			return &rbrWorld{state: "pending"}
		}
		return &rbrWorld{state: "pending", rec: h.rec, stopTurnsAbsent: true}
	case rbrError:
		return &rbrWorld{state: "unknown", err: errors.New(rbrProbeCause)}
	default:
		return &rbrWorld{state: "unknown"}
	}
}

// rbrFamily is what a cell expects: continue, the recorded receipt, or a refusal of one reason family.
type rbrFamily string

const (
	rbrContinue   rbrFamily = "continue"
	rbrReceipt    rbrFamily = "receipt"
	rbrPreStart   rbrFamily = "pre-start"
	rbrAfterStop  rbrFamily = "after-stop"
	rbrOtherFam   rbrFamily = "other"
	rbrForeignFam rbrFamily = "foreign"
	rbrProbe      rbrFamily = "probe"
)

// rbrCols spells out the expected family of every observation column of one interruption point.
type rbrCols struct {
	Empty, Match, Other, OtherPending, Foreign, Pending, Error, Unknown rbrFamily
}

func (c rbrCols) of(col rbrColumn) rbrFamily {
	switch col {
	case rbrEmpty:
		return c.Empty
	case rbrMatch:
		return c.Match
	case rbrOther:
		return c.Other
	case rbrOtherPending:
		return c.OtherPending
	case rbrForeign:
		return c.Foreign
	case rbrPending:
		return c.Pending
	case rbrError:
		return c.Error
	case rbrUnknown:
		return c.Unknown
	}
	return ""
}

// The decision-table rows, one literal per observation column.
var (
	// rbrNoGenCols: no journal generation, so the port must be empty (design rows 30, 32, 34 and 37, and the
	// restores of a keep-stopped migration under row 41). The match column carries the other column's input, so it
	// expects the same. Row 41 names after-stop for a pending launch, a family defined by a durable stop result that
	// a keep-stopped journal never has; its cell asserts what both families share, a refusal that names the port.
	rbrNoGenCols = rbrCols{
		Empty: rbrContinue, Match: rbrOtherFam, Other: rbrOtherFam, OtherPending: rbrOtherFam,
		Foreign: rbrForeignFam, Pending: rbrPreStart, Error: rbrProbe, Unknown: rbrProbe,
	}
	// rbrLiveCols: a journaled generation not yet stopped (design rows 31, 33, 35, 36, 38 and 39).
	rbrLiveCols = rbrCols{
		Empty: rbrContinue, Match: rbrContinue, Other: rbrOtherFam, OtherPending: rbrOtherFam,
		Foreign: rbrForeignFam, Pending: rbrContinue, Error: rbrProbe, Unknown: rbrProbe,
	}
	// rbrStoppedCols: the stop result is durable, so the port must stay empty (design rows 40 to 43).
	rbrStoppedCols = rbrCols{
		Empty: rbrContinue, Match: rbrAfterStop, Other: rbrOtherFam, OtherPending: rbrOtherFam,
		Foreign: rbrForeignFam, Pending: rbrAfterStop, Error: rbrProbe, Unknown: rbrProbe,
	}
	// rbrReceiptCols: a completed rollback reports its recorded outcome on every column (design row 44).
	rbrReceiptCols = rbrCols{
		Empty: rbrReceipt, Match: rbrReceipt, Other: rbrReceipt, OtherPending: rbrReceipt,
		Foreign: rbrReceipt, Pending: rbrReceipt, Error: rbrReceipt, Unknown: rbrReceipt,
	}
)

// rbrFacts are the evidence a refusal of a family must state, taken from the contract's reason definitions (design
// line 49): the unmet condition, both generations, the holder's category, the cause. The wording of the advice is
// not pinned. They are matched without regard to case, never as whole sentences.
func rbrFacts(fam rbrFamily, col rbrColumn, gen string) []string {
	switch fam {
	case rbrPreStart:
		return []string{"port"}
	case rbrAfterStop:
		return []string{"port", "stop"}
	case rbrOtherFam:
		if gen != "" {
			return []string{gen, rbrOtherGeneration}
		}
		return []string{rbrOtherGeneration}
	case rbrForeignFam:
		return []string{"foreign"}
	case rbrProbe:
		switch col {
		case rbrError:
			return []string{rbrProbeCause}
		case rbrUnknown:
			return []string{"holder identity could not be established"}
		}
	}
	return nil
}

// rbrExpectedCues and rbrObservedCues are the word stems that label a generation in a refusal as the one the
// journal expects or the one the observation returned (design line 49: "report expected UUID and observed UUID").
var (
	rbrExpectedCues = []string{"expect", "journal", "recorded", "want"}
	rbrObservedCues = []string{"observ", "found", "return", "serving", "running", "listen", "held", "hold", "own", "actual", "seen", "saw", "got"}
)

// rbrContrastWords end a clause inside a sentence, as in "X was expected but Y was observed".
var rbrContrastWords = []string{"but", "while", "whereas", "and", "instead", "rather", "not"}

// rbrClauses splits text into the word lists of its clauses: text between commas, semicolons, newlines, sentence
// ends and contrast words, lowercased, with words made of letters, digits and hyphens.
func rbrClauses(text string) [][]string {
	var clauses [][]string
	for part := range strings.FieldsFuncSeq(strings.ReplaceAll(text, ". ", "\n"), func(r rune) bool { return r == ',' || r == ';' || r == '\n' }) {
		var clause []string
		for w := range strings.FieldsFuncSeq(strings.ToLower(part), func(r rune) bool {
			return (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '-'
		}) {
			if slices.Contains(rbrContrastWords, w) {
				clauses = append(clauses, clause)
				clause = nil
				continue
			}
			clause = append(clause, w)
		}
		clauses = append(clauses, clause)
	}
	return clauses
}

// rbrRoleOf is the role the nearest cue word gives the generation id in text: "expected", "observed", or "" when
// id is missing or no cue labels it. A cue labels an id only within its clause (rbrClauses); the nearest cue by
// word distance wins, and a tie goes to the cue before the id.
func rbrRoleOf(text, id string) string {
	for _, words := range rbrClauses(text) {
		at := slices.Index(words, strings.ToLower(id))
		if at < 0 {
			continue
		}
		role, best := "", math.MaxInt
		for i, w := range words {
			dist := i - at
			if dist < 0 {
				dist = -dist*2 - 1
			} else {
				dist *= 2
			}
			if dist == 0 || dist >= best {
				continue
			}
			switch {
			case slices.ContainsFunc(rbrExpectedCues, func(c string) bool { return strings.HasPrefix(w, c) }):
				role, best = "expected", dist
			case slices.ContainsFunc(rbrObservedCues, func(c string) bool { return strings.HasPrefix(w, c) }):
				role, best = "observed", dist
			}
		}
		return role
	}
	return ""
}

// rbrAssertDirection checks that a refusal labels the journaled generation as the expected one and the observed
// generation as the one the observation returned.
func rbrAssertDirection(t *testing.T, text, journaled, observed string) {
	t.Helper()
	if got := rbrRoleOf(text, journaled); got != "expected" {
		t.Errorf("report %q labels the journaled generation %s as %q, want expected", text, journaled, got)
	}
	if got := rbrRoleOf(text, observed); got != "observed" {
		t.Errorf("report %q labels the observed generation %s as %q, want observed", text, observed, got)
	}
}

// rbrFileState is the state of one target before the migration, written by the fixture, not by the engine.
type rbrFileState struct {
	Exists bool
	Data   string
	Mode   uint32
}

// rbrStateOf reads the state of path without following a link. Only a path that does not exist is absent; any
// other stat or read failure, or an entry that is not a regular file, fails the row.
func rbrStateOf(t *testing.T, path string) (rbrFileState, unix.Stat_t) {
	t.Helper()
	var st unix.Stat_t
	err := unix.Lstat(path, &st)
	if errors.Is(err, fs.ErrNotExist) {
		return rbrFileState{}, st
	}
	if err != nil {
		t.Fatalf("Lstat(%s): %v", path, err)
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG {
		t.Fatalf("%s is not a regular file (mode %o)", path, st.Mode)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", path, err)
	}
	return rbrFileState{Exists: true, Data: string(data), Mode: uint32(st.Mode) & 0o7777}, st
}

// rbrSlot is one manifest item a fixture shape must produce: its role, the fixture path it targets (a key of
// rbrHome.path) and whether its preimage and postimage differ.
type rbrSlot struct {
	role   string
	path   string
	differ bool
}

// rbrShapes is the ordered manifest inventory of every fixture shape, written from the fixture, not read from the
// engine: the stable binary and the legacy launcher exist before the migration, the updater and the breadcrumb do
// not, the user and project-local settings carry the legacy hook (the project's shared settings do not exist), a
// link group adds the registered project's shared settings as a hard link of the project-local ones, and the stop
// marker is written by keep-stopped and removed by start unless the operator's own marker already says so. Items
// are numbered from 1 in this order.
var rbrShapes = map[string][]rbrSlot{
	"keep-stopped": {
		{role: "stable", path: "stable binary", differ: true},
		{role: "launcher", path: "launcher", differ: true},
		{role: "updater", path: "updater", differ: true},
		{role: "breadcrumb", path: "breadcrumb", differ: true},
		{role: "settings", path: "user settings", differ: true},
		{role: "settings", path: "project local settings", differ: true},
		{role: "marker", path: "stop marker", differ: true},
	},
	"keep-stopped with an operator marker": {
		{role: "stable", path: "stable binary", differ: true},
		{role: "launcher", path: "launcher", differ: true},
		{role: "updater", path: "updater", differ: true},
		{role: "breadcrumb", path: "breadcrumb", differ: true},
		{role: "settings", path: "user settings", differ: true},
		{role: "settings", path: "project local settings", differ: true},
		{role: "marker", path: "stop marker", differ: false},
	},
	"keep-stopped with a link group": {
		{role: "stable", path: "stable binary", differ: true},
		{role: "launcher", path: "launcher", differ: true},
		{role: "updater", path: "updater", differ: true},
		{role: "breadcrumb", path: "breadcrumb", differ: true},
		{role: "settings", path: "user settings", differ: true},
		{role: "settings", path: "registered shared settings", differ: true},
		{role: "settings", path: "project local settings", differ: true},
		{role: "marker", path: "stop marker", differ: true},
	},
	"start": {
		{role: "stable", path: "stable binary", differ: true},
		{role: "launcher", path: "launcher", differ: true},
		{role: "updater", path: "updater", differ: true},
		{role: "breadcrumb", path: "breadcrumb", differ: true},
		{role: "settings", path: "user settings", differ: true},
		{role: "settings", path: "project local settings", differ: true},
		{role: "marker", path: "stop marker", differ: false},
	},
	"start with an operator marker": {
		{role: "stable", path: "stable binary", differ: true},
		{role: "launcher", path: "launcher", differ: true},
		{role: "updater", path: "updater", differ: true},
		{role: "breadcrumb", path: "breadcrumb", differ: true},
		{role: "settings", path: "user settings", differ: true},
		{role: "settings", path: "project local settings", differ: true},
		{role: "marker", path: "stop marker", differ: true},
	},
}

// rbrHome is a fixture home whose migration journal was produced by the engine itself.
type rbrHome struct {
	f *engTFixture
	// slots is the literal inventory of the home's shape; the manifest is checked against it before any item id is
	// used.
	slots    []rbrSlot
	jDir     string
	manifest []byte
	items    []rbrItem
	// first holds the event lines of the forward run; full those of a complete explicit rollback; auto an
	// automatic reversal built from the same restore plans without running the automatic path.
	first, full, auto []string
	// gen is the generation of the forward run's start intent; rec is the record of the supervisor it started.
	gen string
	rec procinfo.Record
	// pre is every target's state before the migration, and links the targets that shared one file then.
	pre   map[string]rbrFileState
	links [][]string
}

// shape names the literal inventory of the home these options prepare.
func (o rbrHomeOptions) shape() string {
	s := o.endState
	if o.operatorMarker {
		s += " with an operator marker"
	}
	if o.linkGroup {
		s += " with a link group"
	}
	return s
}

// rbrHomeOptions selects how a home is prepared.
type rbrHomeOptions struct {
	endState string
	// linkGroup hard-links the project's local settings to a registered project's shared settings.
	linkGroup bool
	// operatorMarker writes the stop marker an operator's Node stop leaves before the migration.
	operatorMarker bool
	// full runs a complete explicit rollback after the forward run, to harvest its events and restore plans.
	full bool
	// drift edits the user settings by hand, and thirdLauncher replaces the launcher by a third image, after the
	// forward run and before the complete rollback.
	drift, thirdLauncher bool
	// automatic also builds an automatic reversal of the forward run's open start (requires a start migration and
	// full).
	automatic bool
}

// path is the fixture path an inventory key names.
func (h *rbrHome) path(key string) string {
	f := h.f
	switch key {
	case "stable binary":
		return f.opts.StableBinary
	case "launcher":
		return f.launcherPath
	case "updater":
		return f.updaterPath
	case "breadcrumb":
		return f.breadPath
	case "user settings":
		return f.userSettings
	case "project local settings":
		return f.projLocal
	case "registered shared settings":
		return f.regShared
	case "stop marker":
		return f.markerPath
	}
	return ""
}

// targets lists every path a migration of the home may touch: the inventory's targets in item order, then the
// fixture's other settings files, which no manifest of the shape names and which must end as they began.
func (h *rbrHome) targets() []string {
	var paths []string
	for _, s := range h.slots {
		paths = append(paths, h.path(s.path))
	}
	for _, p := range []string{h.f.projShared, h.f.regShared, h.f.regLocal} {
		if !slices.Contains(paths, p) {
			paths = append(paths, p)
		}
	}
	return paths
}

// checkManifest requires the engine's manifest to hold exactly the inventory's items, in order.
func (h *rbrHome) checkManifest(t *testing.T) {
	t.Helper()
	if len(h.items) != len(h.slots) {
		t.Fatalf("manifest has %d items, the inventory %d:\n%s", len(h.items), len(h.slots), h.manifest)
	}
	for i, s := range h.slots {
		it := h.items[i]
		if it.ID != uint64(i+1) || it.Role != s.role || it.Target != h.path(s.path) || it.Before.same(it.After) == s.differ {
			t.Fatalf("manifest item %d = %+v, want %s at %s with images that differ: %t", i+1, it, s.role, h.path(s.path), s.differ)
		}
	}
}

// rbrCall runs one setup engine call within rbrDeadline and requires its exit code.
func rbrCall(t *testing.T, want int, label string, call func(ctx context.Context, out, errOut io.Writer) int) {
	t.Helper()
	res, ok := rbrInvoke(t, t.Context(), rbrDeadline, call)
	if !ok {
		t.Fatalf("%s did not finish", label)
	}
	if res.code != want {
		t.Fatalf("%s = %d, want %d (stderr=%q)", label, res.code, want, res.stderr)
	}
}

func rbrNewHome(t *testing.T, o rbrHomeOptions) *rbrHome {
	t.Helper()
	f := engTNewFixture(t, o.endState)
	h := &rbrHome{f: f, slots: rbrShapes[o.shape()]}
	if h.slots == nil {
		t.Fatalf("no inventory for fixture shape %q", o.shape())
	}
	if o.linkGroup {
		if err := os.MkdirAll(filepath.Dir(f.regShared), 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.Link(f.projLocal, f.regShared); err != nil {
			t.Fatalf("Link(%s, %s): %v", f.projLocal, f.regShared, err)
		}
		f.snapshotSettings = []string{f.userSettings, f.projLocal, f.regShared}
	}
	if o.operatorMarker {
		engTWriteFile(t, f.markerPath, []byte(rbrOperatorMarker), 0o600)
	}
	h.pre = make(map[string]rbrFileState)
	inodes := make(map[[2]uint64][]string)
	for _, p := range h.targets() {
		state, st := rbrStateOf(t, p)
		h.pre[p] = state
		if state.Exists {
			id := [2]uint64{uint64(st.Dev), st.Ino}
			inodes[id] = append(inodes[id], p)
		}
	}
	for _, group := range inodes {
		if len(group) > 1 {
			h.links = append(h.links, group)
		}
	}

	effects := f.effects()
	rbrCall(t, 0, "forward run", func(ctx context.Context, out, errOut io.Writer) int {
		return migrate.Forward(ctx, f.opts, effects, out, errOut)
	})
	var events []byte
	h.jDir, h.manifest, events, _ = engTLatestJournal(t, f.opts.StateDir)
	var m struct {
		Items []rbrItem `json:"items"`
	}
	if err := json.Unmarshal(h.manifest, &m); err != nil {
		t.Fatalf("decode manifest: %v", err)
	}
	h.items = m.Items
	h.checkManifest(t)
	h.first = rbrSplit(events)
	for _, l := range h.first {
		if e := rbrParse(t, l); e.Action == "intent" && e.Op == "start" && e.Generation != nil {
			h.gen = *e.Generation
			break
		}
	}
	if o.endState == "start" {
		h.rec = f.observeRecord
		if h.rec.Generation != h.gen || h.gen == "" {
			t.Fatalf("started record generation %q, journal start intent %q", h.rec.Generation, h.gen)
		}
		h.rec.StartToken = procinfo.StartToken(rbrSecretMarker + "started")
	}
	if !o.full {
		return h
	}
	if o.drift {
		cur, err := os.ReadFile(f.userSettings)
		if err != nil {
			t.Fatalf("ReadFile(user settings): %v", err)
		}
		rbrWriteRegular(t, f.userSettings, bytes.ReplaceAll(cur, []byte("solarized"), []byte("nord")), fs.FileMode(h.pre[f.userSettings].Mode))
	}
	want := 0
	if o.thirdLauncher {
		rbrWriteRegular(t, f.launcherPath, rbrThird, 0o600)
		want = 1
	}
	rbrCall(t, want, "complete rollback", func(ctx context.Context, out, errOut io.Writer) int {
		return migrate.Rollback(ctx, f.opts, effects, out, errOut)
	})
	_, _, full, _ := engTLatestJournal(t, f.opts.StateDir)
	h.full = rbrSplit(full)
	if o.automatic {
		h.buildAutomatic(t)
	}
	return h
}

// buildAutomatic writes, from the complete explicit rollback of a start migration, the journal an automatic
// reversal of its open start leaves: the forward events through the start intent, the automatic reversal pair,
// the start skipped, then the same restore and terminal events renumbered, with their restore plans renamed to
// the new sequence numbers. No automatic path runs to build it.
func (h *rbrHome) buildAutomatic(t *testing.T) {
	t.Helper()
	s := rbrFind(t, h.first, "intent", "start", 0)
	auto := slices.Clone(h.first[:s+1])
	auto = rbrAppend(t, auto, "intent", "reverse-auto")
	auto = rbrAppend(t, auto, "done", "reverse-auto")
	auto = rbrAppendResult(t, auto, "skip", s)
	r0 := slices.IndexFunc(h.full, func(l string) bool {
		e := rbrParse(t, l)
		return e.Action == "intent" && e.Op == "restore"
	})
	if r0 < 0 {
		t.Fatalf("no restore in the complete rollback")
	}
	offset := uint64(r0 - len(auto))
	for _, l := range h.full[r0:] {
		e := rbrParse(t, l)
		e.Seq -= offset
		auto = append(auto, rbrLine(t, e))
	}
	dir := filepath.Join(h.jDir, "restore")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	for _, e := range entries {
		base, ext, _ := strings.Cut(e.Name(), ".")
		seq, err := strconv.ParseUint(base, 10, 64)
		if err != nil {
			t.Fatalf("restore plan %s is not named by a sequence number", e.Name())
		}
		if err := os.Rename(filepath.Join(dir, e.Name()), filepath.Join(dir, strconv.FormatUint(seq-offset, 10)+"."+ext)); err != nil {
			t.Fatalf("Rename(%s): %v", e.Name(), err)
		}
	}
	if _, err := migrate.InspectJournal(h.manifest, []byte(strings.Join(auto, "\n")+"\n")); err != nil {
		t.Fatalf("automatic journal is invalid: %v", err)
	}
	h.auto = auto
	h.full = nil
}

func rbrSplit(data []byte) []string {
	s := strings.TrimSuffix(string(data), "\n")
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}

func rbrParse(t *testing.T, line string) rbrEvent {
	t.Helper()
	var e rbrEvent
	if err := json.Unmarshal([]byte(line), &e); err != nil {
		t.Fatalf("decode event %q: %v", line, err)
	}
	return e
}

func rbrLine(t *testing.T, e rbrEvent) string {
	t.Helper()
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatalf("encode event %+v: %v", e, err)
	}
	return string(b)
}

// rbrFind is the index of the first line with the action, operation and item.
func rbrFind(t *testing.T, lines []string, action, op string, item uint64) int {
	t.Helper()
	for i, l := range lines {
		if e := rbrParse(t, l); e.Action == action && e.Op == op && e.Item == item {
			return i
		}
	}
	t.Fatalf("no %s %s event for item %d in:\n%s", action, op, item, strings.Join(lines, "\n"))
	return -1
}

// rbrAppend appends a global event with the next sequence number.
func rbrAppend(t *testing.T, lines []string, action, op string) []string {
	t.Helper()
	return append(lines, rbrLine(t, rbrEvent{Seq: uint64(len(lines) + 1), Action: action, Op: op}))
}

// rbrAppendResult appends a result that repeats the item, digests and generation of the intent at line i.
func rbrAppendResult(t *testing.T, lines []string, op string, i int) []string {
	t.Helper()
	e := rbrParse(t, lines[i])
	e.Seq, e.Action, e.Op = uint64(len(lines)+1), "done", op
	return append(lines, rbrLine(t, e))
}

// rbrAppendStop appends a stop event of generation gen.
func rbrAppendStop(t *testing.T, lines []string, action, gen string) []string {
	t.Helper()
	return append(lines, rbrLine(t, rbrEvent{Seq: uint64(len(lines) + 1), Action: action, Op: "stop", Generation: &gen}))
}

func rbrSteps(t *testing.T, data []byte) []rbrStep {
	t.Helper()
	var steps []rbrStep
	for _, l := range rbrSplit(data) {
		e := rbrParse(t, l)
		steps = append(steps, rbrStep{Action: e.Action, Op: e.Op, Item: e.Item})
	}
	return steps
}

func (h *rbrHome) id(t *testing.T, target string) uint64 {
	t.Helper()
	for _, it := range h.items {
		if it.Target == target {
			return it.ID
		}
	}
	t.Fatalf("no manifest item for %s", target)
	return 0
}

// down lists the ids from item id back to the first item, the order in which they are restored.
func (h *rbrHome) down(t *testing.T, id uint64) []uint64 {
	t.Helper()
	var ids []uint64
	for _, it := range h.items {
		ids = append(ids, it.ID)
		if it.ID == id {
			slices.Reverse(ids)
			return ids
		}
	}
	t.Fatalf("no manifest item %d", id)
	return nil
}

// all is every restore pair of a complete rollback followed by the terminal pair.
func (h *rbrHome) all(t *testing.T) []rbrStep {
	t.Helper()
	return rbrJoin(rbrRestores(h.down(t, h.items[len(h.items)-1].ID)...), rbrFinish)
}

func (h *rbrHome) events(t *testing.T) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(h.jDir, "events.jsonl"))
	if err != nil {
		t.Fatalf("read events: %v", err)
	}
	return data
}

// prune removes every restore plan named by a sequence number greater than keep.
func (h *rbrHome) prune(t *testing.T, keep uint64) {
	t.Helper()
	dir := filepath.Join(h.jDir, "restore")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	for _, e := range entries {
		base, _, _ := strings.Cut(e.Name(), ".")
		if seq, err := strconv.ParseUint(base, 10, 64); err == nil && seq > keep {
			if err := os.Remove(filepath.Join(dir, e.Name())); err != nil {
				t.Fatalf("Remove(%s): %v", e.Name(), err)
			}
		}
	}
}

// plans reads every restore plan by name.
func (h *rbrHome) plans(t *testing.T) map[string]string {
	t.Helper()
	dir := filepath.Join(h.jDir, "restore")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	files := make(map[string]string, len(entries))
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", e.Name(), err)
		}
		files[e.Name()] = string(data)
	}
	return files
}

// rbrWriteRegular replaces path by a new regular file with data and mode.
func rbrWriteRegular(t *testing.T, path string, data []byte, mode fs.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("MkdirAll(%s): %v", filepath.Dir(path), err)
	}
	tmp := path + ".rbr-tmp"
	if err := os.WriteFile(tmp, data, mode); err != nil {
		t.Fatalf("WriteFile(%s): %v", tmp, err)
	}
	if err := os.Chmod(tmp, mode); err != nil {
		t.Fatalf("Chmod(%s): %v", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatalf("Rename(%s): %v", path, err)
	}
}

// setImage writes the preimage ("before") or the postimage ("after") of an item from the journal's own copies.
func (h *rbrHome) setImage(t *testing.T, it rbrItem, which string) {
	t.Helper()
	img := it.Before
	if which == "after" {
		img = it.After
	}
	if img.Kind == "absent" {
		if err := os.Remove(it.Target); err != nil && !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Remove(%s): %v", it.Target, err)
		}
		return
	}
	blob := filepath.Join(h.jDir, which, strconv.FormatUint(it.ID, 10))
	data, err := os.ReadFile(blob)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", blob, err)
	}
	if sum := sha256.Sum256(data); img.SHA256 == nil || hex.EncodeToString(sum[:]) != *img.SHA256 {
		t.Fatalf("journal copy %s does not carry the %s image of item %d", blob, which, it.ID)
	}
	rbrWriteRegular(t, it.Target, data, fs.FileMode(img.Mode))
}

// stage writes lines (and an optional torn tail) as the journal's events and puts every item target at the image
// those events imply: the postimage while a forward effect is recorded and its restore result is not, the
// preimage once restored exactly, and the entry as the complete rollback left it after a preserved or conflict
// result. override chooses "before" or "after" for the items it names.
func (h *rbrHome) stage(t *testing.T, lines []string, torn string, override map[uint64]string) []byte {
	t.Helper()
	data := []byte(strings.Join(lines, "\n") + "\n" + torn)
	engTWriteFile(t, filepath.Join(h.jDir, "events.jsonl"), data, 0o600)
	if _, err := migrate.InspectJournal(h.manifest, data); err != nil {
		t.Fatalf("staged journal is invalid: %v\n%s", err, data)
	}
	applied, restored, asIs := make(map[uint64]bool), make(map[uint64]bool), make(map[uint64]bool)
	for _, l := range lines {
		e := rbrParse(t, l)
		if e.Action != "done" {
			continue
		}
		switch e.Op {
		case "install", "publish", "settings", "marker":
			applied[e.Item] = true
		case "restore":
			restored[e.Item] = true
		case "preserved", "conflict":
			asIs[e.Item] = true
		}
	}
	for _, it := range h.items {
		which := "before"
		if applied[it.ID] && !restored[it.ID] {
			which = "after"
		}
		o, ok := override[it.ID]
		if !ok && asIs[it.ID] {
			continue
		}
		if ok {
			which = o
		}
		h.setImage(t, it, which)
	}
	return data
}

// rbrResult is what one engine call returned and printed.
type rbrResult struct {
	code           int
	stdout, stderr string
}

// rbrInvoke runs one engine call synchronously under a context that expires after d, so the call has returned
// before the row goes on: nothing it ran is left running. A call that reaches the deadline fails the row. These rows
// do not contain a body that ignores cancellation; the engine calls today's engine never finishes run in a reaped
// child instead (rollback_terminal_process_test.go), and the venue runs the package in a bounded invocation.
func rbrInvoke(t *testing.T, ctx context.Context, d time.Duration, call func(ctx context.Context, out, errOut io.Writer) int) (rbrResult, bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	var out, errOut bytes.Buffer
	code, panicked := func() (code int, panicked any) {
		defer func() { panicked = recover() }()
		return call(ctx, &out, &errOut), nil
	}()
	if panicked != nil {
		t.Errorf("engine call panicked: %v", panicked)
		return rbrResult{}, false
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Errorf("engine call did not finish within %v; it returned only after its context expired (exit %d, stderr %q)", d, code, errOut.String())
		return rbrResult{}, false
	}
	res := rbrResult{code: code, stdout: out.String(), stderr: errOut.String()}
	rbrAssertNoSecret(t, res)
	return res, true
}

// rbrAssertNoSecret checks that no output carries a start token.
func rbrAssertNoSecret(t *testing.T, res rbrResult) {
	t.Helper()
	if strings.Contains(res.stdout+res.stderr, rbrSecretMarker) {
		t.Errorf("output carries a start token:\nstdout: %q\nstderr: %q", res.stdout, res.stderr)
	}
}

// rbrRunner runs one rollback (or forward-flag) call against a home whose world is installed.
type rbrRunner func(t *testing.T, h *rbrHome, w *rbrWorld, forward bool) (rbrResult, bool)

// rbrInProcess runs the call in this process within rbrDeadline.
func rbrInProcess(t *testing.T, h *rbrHome, _ *rbrWorld, forward bool) (rbrResult, bool) {
	t.Helper()
	return rbrInvoke(t, t.Context(), rbrDeadline, func(ctx context.Context, out, errOut io.Writer) int {
		if forward {
			return migrate.Forward(ctx, h.f.opts, h.f.effects(), out, errOut)
		}
		return migrate.Rollback(ctx, h.f.opts, h.f.effects(), out, errOut)
	})
}

// rbrAssertObserved checks that every observation named the journal's generation (empty without one) and its
// directory.
func rbrAssertObserved(t *testing.T, h *rbrHome, w *rbrWorld, gen string) {
	t.Helper()
	if w.readErr != nil {
		t.Errorf("the observer could not read the journal: %v", w.readErr)
	}
	for i, o := range w.observed {
		if o != (rbrObservation{Generation: gen, JournalDir: h.jDir}) {
			t.Errorf("observation %d = %+v, want generation %q and journal %s", i+1, o, gen, h.jDir)
		}
	}
}

// rbrAssertNoEffects checks that no effect but observation was called.
func rbrAssertNoEffects(t *testing.T, h *rbrHome) {
	t.Helper()
	f := h.f
	if len(f.startCalls)+len(f.stopCalls)+len(f.hookCalls)+len(f.restoreCalls)+len(f.installCalls) != 0 {
		t.Errorf("effects called: Start %v, Stop %+v, HookImage %v, RestoreHooks %v, Install %v", f.startCalls, f.stopCalls, f.hookCalls, f.restoreCalls, f.installCalls)
	}
}

// rbrAssertRefused checks a refusal: exit 1, nothing on stdout, the facts of its reason family, no effect but
// observation, and the complete inventory of the fixture as it was.
func rbrAssertRefused(t *testing.T, h *rbrHome, res rbrResult, before map[string]rbrEntry, facts ...string) {
	t.Helper()
	if res.code != 1 {
		t.Errorf("exit code = %d, want 1 (stderr=%q)", res.code, res.stderr)
	}
	if diff := gocmp.Diff("", res.stdout); diff != "" {
		t.Errorf("stdout mismatch (-want +got):\n%s", diff)
	}
	rbrAssertFacts(t, res.stderr, facts...)
	rbrAssertNoEffects(t, h)
	if diff := gocmp.Diff(before, rbrInventory(t, h.f.root)); diff != "" {
		t.Errorf("a refusal changed the home (-before +after):\n%s", diff)
	}
}

// rbrAssertFacts checks that text reports something and states every fact, without regard to case.
func rbrAssertFacts(t *testing.T, text string, facts ...string) {
	t.Helper()
	if strings.TrimSpace(text) == "" {
		t.Errorf("no reason was reported")
	}
	for _, f := range facts {
		if !strings.Contains(strings.ToLower(text), strings.ToLower(f)) {
			t.Errorf("report %q does not state %q", text, f)
		}
	}
}

// rbrAssertNotice checks that a line of the output names path and the notice kind.
func rbrAssertNotice(t *testing.T, output, path, kind string) {
	t.Helper()
	for line := range strings.SplitSeq(output, "\n") {
		if strings.Contains(line, path) && strings.Contains(strings.ToLower(line), kind) {
			return
		}
	}
	t.Errorf("output %q has no %s notice for %s", output, kind, path)
}

// rbrAssertInstructions checks the operator report of an explicit rollback: the plan's commands as complete lines
// in their order with their quoting, the outcome, and a conflict exactly when one is recorded.
func rbrAssertInstructions(t *testing.T, h *rbrHome, stdout string, conflict bool) {
	t.Helper()
	lines := strings.Split(stdout, "\n")
	at := 0
	for _, cmd := range rbrCommands(h.f.opts.ProjectDir, h.f.oldCLI) {
		i := slices.Index(lines[at:], cmd)
		if i < 0 {
			t.Errorf("stdout %q lacks the command line %q after line %d", stdout, cmd, at)
			return
		}
		at += i + 1
	}
	facts := []string{"rolled back"}
	if conflict {
		facts = append(facts, "conflict")
	}
	rbrAssertFacts(t, stdout, facts...)
	if !conflict && strings.Contains(strings.ToLower(stdout), "conflict") {
		t.Errorf("stdout %q reports a conflict, want none", stdout)
	}
}

// rbrWant is what a completed reversal must show beyond its appended events.
type rbrWant struct {
	alts      [][]rbrStep
	stops     []procinfo.Record
	automatic bool
	// conflicts and preserved list the paths whose conflict or preserved edits the journal records.
	conflicts, preserved []string
	// restoreCalls lists, in order, the settings paths RestoreHooks must be called for.
	restoreCalls []string
	// anyRestoreCalls leaves the RestoreHooks calls unchecked, for a row whose contract does not say whether the
	// engine consults RestoreHooks before it keeps a third image.
	anyRestoreCalls bool
	// final gives the expected end state of targets that do not end at their pre-migration state.
	final map[string]rbrFileState
}

// rbrAssertAutomaticCause checks the report of an automatic reversal on stderr: its last non-empty line states the
// outcome (a failure and the rollback) without the cause, and an earlier line of its own states the cause, the
// failed operation op and the generation gen it concerned. Words are matched without regard to case or order.
func rbrAssertAutomaticCause(t *testing.T, stderr, op, gen string) {
	t.Helper()
	var lines []string
	for line := range strings.SplitSeq(stderr, "\n") {
		if strings.TrimSpace(line) != "" {
			lines = append(lines, strings.ToLower(line))
		}
	}
	if len(lines) == 0 {
		t.Errorf("automatic reversal wrote nothing to stderr")
		return
	}
	outcome := lines[len(lines)-1]
	if !strings.Contains(outcome, "fail") || !strings.Contains(outcome, "rolled back") {
		t.Errorf("last stderr line %q does not state the failure and the rollback (stderr=%q)", outcome, stderr)
	}
	if strings.Contains(outcome, strings.ToLower(gen)) {
		t.Errorf("last stderr line %q carries the cause; the cause belongs on its own earlier line (stderr=%q)", outcome, stderr)
	}
	for _, line := range lines[:len(lines)-1] {
		if strings.Contains(line, strings.ToLower(op)) && strings.Contains(line, strings.ToLower(gen)) {
			return
		}
	}
	t.Errorf("no stderr line before the outcome names the failed operation %q and generation %s (stderr=%q)", op, gen, stderr)
}

// rbrAssertRolledBack checks a completed reversal: the report; the effects (Stop with exactly the expected
// records, no Start, Install or HookImage, RestoreHooks only for the expected merges); a journal that only grew
// by one of the admitted event lists and ends rolled back without a torn tail; every item target at its
// pre-migration state as the fixture wrote it, with its hard links, unless final says otherwise; and every
// restore plan the journal referenced before the call kept byte for byte.
func rbrAssertRolledBack(t *testing.T, h *rbrHome, res rbrResult, prefix []byte, plans map[string]string, want rbrWant) {
	t.Helper()
	if want.automatic {
		if res.code != 1 {
			t.Errorf("automatic reversal exit code = %d, want 1 (stderr=%q)", res.code, res.stderr)
		}
		// The automatic journals reverse an open start, so the failure names that operation and its generation.
		rbrAssertAutomaticCause(t, res.stderr, "start", h.gen)
		if strings.Contains(res.stdout, "migration committed") {
			t.Errorf("automatic reversal reported success: %q", res.stdout)
		}
	} else {
		wantCode := 0
		if len(want.conflicts) > 0 {
			wantCode = 1
		}
		if res.code != wantCode {
			t.Errorf("exit code = %d, want %d (stderr=%q)", res.code, wantCode, res.stderr)
		}
		rbrAssertInstructions(t, h, res.stdout, len(want.conflicts) > 0)
	}
	for _, p := range want.conflicts {
		rbrAssertNotice(t, res.stdout+"\n"+res.stderr, p, "conflict")
	}
	for _, p := range want.preserved {
		rbrAssertNotice(t, res.stdout+"\n"+res.stderr, p, "preserved")
	}
	f := h.f
	if len(f.startCalls)+len(f.installCalls)+len(f.hookCalls) != 0 {
		t.Errorf("effects called: Start %v, Install %v, HookImage %v", f.startCalls, f.installCalls, f.hookCalls)
	}
	if diff := gocmp.Diff(want.stops, f.stopCalls, cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("Stop calls mismatch (-want +got):\n%s", diff)
	}
	if diff := gocmp.Diff(want.restoreCalls, f.restoreCalls, cmpopts.EquateEmpty()); !want.anyRestoreCalls && diff != "" {
		t.Errorf("RestoreHooks calls mismatch (-want +got):\n%s", diff)
	}
	events := h.events(t)
	if !bytes.HasPrefix(events, prefix) {
		t.Fatalf("journal was rewritten, not appended:\nbefore:\n%s\nafter:\n%s", prefix, events)
	}
	st, err := migrate.InspectJournal(h.manifest, events)
	if err != nil || st.Phase != "rolled-back" || st.Torn {
		t.Errorf("final journal = (%+v, %v), want rolled-back without a torn tail", st, err)
	}
	got := rbrSteps(t, events[len(prefix):])
	if !slices.ContainsFunc(want.alts, func(a []rbrStep) bool { return gocmp.Equal(a, got) }) {
		t.Errorf("appended events mismatch (-want +got):\n%s\nadmitted alternatives: %d", gocmp.Diff(want.alts[0], got), len(want.alts))
	}
	rbrAssertTargets(t, h, want.final)
	for _, seq := range rbrRestoreIntents(t, prefix) {
		for _, ext := range []string{".json", ".bin"} {
			name := strconv.FormatUint(seq, 10) + ext
			want, ok := plans[name]
			if !ok {
				continue
			}
			got, err := os.ReadFile(filepath.Join(h.jDir, "restore", name))
			if err != nil || string(got) != want {
				t.Errorf("restore plan %s referenced by the journal was not kept (err=%v)", name, err)
			}
		}
	}
}

// rbrAssertTargets checks every target of the home's inventory, and the fixture's settings files no manifest of
// the shape names, against the state the fixture wrote before the migration, or final where given, and that
// targets which shared one file before still do unless final names one of them.
func rbrAssertTargets(t *testing.T, h *rbrHome, final map[string]rbrFileState) {
	t.Helper()
	for _, p := range h.targets() {
		want, ok := final[p]
		if !ok {
			want = h.pre[p]
		}
		got, _ := rbrStateOf(t, p)
		if diff := gocmp.Diff(want, got); diff != "" {
			t.Errorf("%s end state mismatch (-want +got):\n%s", p, diff)
		}
	}
	for _, group := range h.links {
		if slices.ContainsFunc(group, func(p string) bool { _, ok := final[p]; return ok }) {
			continue
		}
		var ids [][2]uint64
		for _, p := range group {
			state, st := rbrStateOf(t, p)
			if !state.Exists {
				t.Errorf("%s of the hard-linked targets %v is missing", p, group)
				break
			}
			ids = append(ids, [2]uint64{uint64(st.Dev), st.Ino})
		}
		if len(slices.Compact(ids)) != 1 {
			t.Errorf("targets %v shared one file before the migration and no longer do", group)
		}
	}
}

// rbrRestoreIntents lists the sequence numbers of the restore intents in data.
func rbrRestoreIntents(t *testing.T, data []byte) []uint64 {
	t.Helper()
	var seqs []uint64
	for _, l := range rbrSplit(data) {
		if e := rbrParse(t, l); e.Action == "intent" && e.Op == "restore" {
			seqs = append(seqs, e.Seq)
		}
	}
	return seqs
}

// rbrPoint is one interruption point of a rollback with the expected family of every observation column and the
// event lists a continuing column admits.
type rbrPoint struct {
	opts  rbrHomeOptions
	uuid  bool
	cols  rbrCols
	build func(t *testing.T, h *rbrHome)
	// empty, match and pending give the admitted event lists of those columns when they continue.
	empty, match, pending func(t *testing.T, h *rbrHome) [][]rbrStep
	// extra adds what a continuing cell must show beyond its events, Stop calls and pre-migration end states.
	extra func(h *rbrHome, w *rbrWant)
	// receipt lists, for a completed rollback, the paths whose conflicts the fixture recorded: nil for a clean one.
	receipt func(h *rbrHome) []string
}

// rbrRunCell runs one cell: a rollback from point p on observation column col, through run.
func rbrRunCell(t *testing.T, p rbrPoint, col rbrColumn, run rbrRunner) {
	t.Helper()
	fam := p.cols.of(col)
	if fam == "" {
		t.Fatalf("point has no expected family for column %q", col)
	}
	h := rbrNewHome(t, p.opts)
	p.build(t, h)
	gen := ""
	if p.uuid {
		gen = h.gen
	}
	world := rbrWorldFor(col, h, gen)
	world.install(h)
	prefix := h.events(t)
	plans := h.plans(t)
	before := rbrInventory(t, h.f.root)

	res, ok := run(t, h, world, false)
	if !ok {
		return
	}
	rbrAssertObserved(t, h, world, gen)

	switch fam {
	case rbrReceipt:
		if p.receipt == nil {
			t.Fatalf("a receipt point does not declare its recorded conflicts")
		}
		conflicts := p.receipt(h)
		wantCode := 0
		if len(conflicts) > 0 {
			wantCode = 1
		}
		if res.code != wantCode {
			t.Errorf("exit code = %d, want the recorded %d (stderr=%q)", res.code, wantCode, res.stderr)
		}
		rbrAssertInstructions(t, h, res.stdout, len(conflicts) > 0)
		for _, c := range conflicts {
			rbrAssertNotice(t, res.stdout+"\n"+res.stderr, c, "conflict")
		}
		if world.calls != 0 {
			t.Errorf("terminal receipt observed the runtime %d times, want none", world.calls)
		}
		rbrAssertNoEffects(t, h)
		if diff := gocmp.Diff(before, rbrInventory(t, h.f.root)); diff != "" {
			t.Errorf("terminal receipt changed the home (-before +after):\n%s", diff)
		}
	case rbrContinue:
		var alts func(t *testing.T, h *rbrHome) [][]rbrStep
		var stops []procinfo.Record
		switch col {
		case rbrEmpty:
			alts = p.empty
		case rbrMatch:
			alts, stops = p.match, []procinfo.Record{h.rec}
		case rbrPending:
			alts, stops = p.pending, []procinfo.Record{h.rec}
		}
		if alts == nil {
			t.Fatalf("column %q continues but the point admits no event list for it", col)
		}
		want := rbrWant{alts: alts(t, h), stops: stops}
		if p.extra != nil {
			p.extra(h, &want)
		}
		rbrAssertRolledBack(t, h, res, prefix, plans, want)
	default:
		if world.calls == 0 {
			t.Errorf("refused without observing the holder")
		}
		rbrAssertRefused(t, h, res, before, rbrFacts(fam, col, gen)...)
		if fam == rbrOtherFam && gen != "" {
			rbrAssertDirection(t, res.stderr, gen, rbrOtherGeneration)
		}
	}
}

// rbrStopOpen records a reversal of the committed start migration with an open stop intent.
func rbrStopOpen(t *testing.T, h *rbrHome) []string {
	t.Helper()
	lines := slices.Clone(h.first)
	lines = rbrAppend(t, lines, "intent", "reverse")
	lines = rbrAppend(t, lines, "done", "reverse")
	return rbrAppendStop(t, lines, "intent", h.gen)
}

// Fixtures of the matrix.
var (
	rbrKeepStopped       = rbrHomeOptions{endState: "keep-stopped"}
	rbrKeepStoppedMarker = rbrHomeOptions{endState: "keep-stopped", operatorMarker: true}
	rbrKeepStoppedFull   = rbrHomeOptions{endState: "keep-stopped", full: true}
	rbrStart             = rbrHomeOptions{endState: "start"}
	rbrStartMarker       = rbrHomeOptions{endState: "start", operatorMarker: true}
	rbrStartFull         = rbrHomeOptions{endState: "start", full: true}
	rbrStartMarkerFull   = rbrHomeOptions{endState: "start", full: true, operatorMarker: true}
)

// rbrLabel names the inventory item at index i by role, id and fixture path.
func rbrLabel(i int, s rbrSlot) string {
	return fmt.Sprintf("%s item %d (the %s)", s.role, i+1, s.path)
}

// rbrFilePoints are the points of a reversal that resolves an interrupted forward effect of item it (design row
// 34): the open effect at its preimage and at its postimage, which share their journal bytes and differ only in
// the target, or one point when both images are equal; then the effect recorded as skipped and as effected.
func rbrFilePoints(o rbrHomeOptions, tag string, i int, s rbrSlot) map[string]rbrPoint {
	op := rbrRoleOp[s.role]
	k := uint64(i + 1)
	label := rbrLabel(i, s) + " of a " + tag
	base := func(t *testing.T, h *rbrHome) ([]string, int) {
		i := rbrFind(t, h.first, "intent", op, k)
		return rbrAppend(t, slices.Clone(h.first[:i+1]), "intent", "reverse"), i
	}
	effected := func(t *testing.T, h *rbrHome) [][]rbrStep {
		return rbrOneOf(rbrJoin([]rbrStep{rbrDone("reverse", 0), rbrDone(op, k)}, rbrRestores(h.down(t, k)...), rbrFinish))
	}
	points := map[string]rbrPoint{
		"reversal with the open " + label + " recorded as skipped": {
			opts: o, cols: rbrNoGenCols,
			build: func(t *testing.T, h *rbrHome) {
				lines, i := base(t, h)
				lines = rbrAppend(t, lines, "done", "reverse")
				h.stage(t, rbrAppendResult(t, lines, "skip", i), "", map[uint64]string{k: "before"})
			},
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin(rbrRestores(h.down(t, k)[1:]...), rbrFinish))
			},
		},
		"reversal with the open " + label + " recorded as effected": {
			opts: o, cols: rbrNoGenCols,
			build: func(t *testing.T, h *rbrHome) {
				lines, i := base(t, h)
				lines = rbrAppend(t, lines, "done", "reverse")
				h.stage(t, rbrAppendResult(t, lines, op, i), "", map[uint64]string{k: "after"})
			},
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin(rbrRestores(h.down(t, k)...), rbrFinish))
			},
		},
	}
	if !s.differ {
		points["reversal over the open "+label+", its preimage and postimage equal (intent and effect identical)"] = rbrPoint{
			opts: o, cols: rbrNoGenCols,
			build: func(t *testing.T, h *rbrHome) {
				lines, _ := base(t, h)
				h.stage(t, lines, "", map[uint64]string{k: "after"})
			},
			empty: effected,
		}
		return points
	}
	points["reversal over the open "+label+" at its preimage (shares its journal bytes with the postimage point)"] = rbrPoint{
		opts: o, cols: rbrNoGenCols,
		build: func(t *testing.T, h *rbrHome) {
			lines, _ := base(t, h)
			h.stage(t, lines, "", map[uint64]string{k: "before"})
		},
		empty: func(t *testing.T, h *rbrHome) [][]rbrStep {
			return rbrOneOf(rbrJoin([]rbrStep{rbrDone("reverse", 0), rbrDone("skip", k)}, rbrRestores(h.down(t, k)[1:]...), rbrFinish))
		},
	}
	points["reversal over the open "+label+" at its postimage (shares its journal bytes with the preimage point)"] = rbrPoint{
		opts: o, cols: rbrNoGenCols,
		build: func(t *testing.T, h *rbrHome) {
			lines, _ := base(t, h)
			h.stage(t, lines, "", map[uint64]string{k: "after"})
		},
		empty: effected,
	}
	return points
}

// rbrRestorePoints are the points of the restore of the inventory item at index i after the stop result, or after
// the reversal of a keep-stopped migration (design row 41): its plan durable before its intent, the open intent
// with the target at its input and at its output (which share their journal bytes, or are one point when input
// and output are equal), and its exact result recorded. uuid tells whether the journal has a generation.
func rbrRestorePoints(o rbrHomeOptions, tag string, i int, s rbrSlot, uuid bool, cols rbrCols) map[string]rbrPoint {
	k := uint64(i + 1)
	label := rbrLabel(i, s) + " of a " + tag
	resumed := func(t *testing.T, h *rbrHome) [][]rbrStep {
		return rbrOneOf(rbrJoin([]rbrStep{rbrDone("restore", k)}, rbrRestores(h.down(t, k)[1:]...), rbrFinish))
	}
	open := func(which string) func(t *testing.T, h *rbrHome) {
		return func(t *testing.T, h *rbrHome) {
			i := rbrFind(t, h.full, "intent", "restore", k)
			h.prune(t, uint64(i+1))
			h.stage(t, h.full[:i+1], "", map[uint64]string{k: which})
		}
	}
	points := map[string]rbrPoint{
		"restore plan of " + label + " durable before its intent": {
			opts: o, uuid: uuid, cols: cols,
			build: func(t *testing.T, h *rbrHome) {
				i := rbrFind(t, h.full, "intent", "restore", k)
				h.prune(t, uint64(i+1))
				h.stage(t, h.full[:i], "", nil)
			},
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin(rbrRestores(h.down(t, k)...), rbrFinish))
			},
		},
		"restore result of " + label + " recorded": {
			opts: o, uuid: uuid, cols: cols,
			build: func(t *testing.T, h *rbrHome) {
				d := rbrFind(t, h.full, "done", "restore", k)
				h.prune(t, uint64(d+1))
				h.stage(t, h.full[:d+1], "", nil)
			},
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin(rbrRestores(h.down(t, k)[1:]...), rbrFinish))
			},
		},
	}
	if !s.differ {
		points["restore intent of "+label+" open, its input and output equal (intent and effect identical)"] = rbrPoint{
			opts: o, uuid: uuid, cols: cols, build: open("after"), empty: resumed,
		}
		return points
	}
	points["restore intent of "+label+" open with the target at its input (shares its journal bytes with the output point)"] = rbrPoint{
		opts: o, uuid: uuid, cols: cols, build: open("after"), empty: resumed,
	}
	points["restore intent of "+label+" open with the target at its output (shares its journal bytes with the input point)"] = rbrPoint{
		opts: o, uuid: uuid, cols: cols, build: open("before"), empty: resumed,
	}
	return points
}

// rbrMatrixPointCount is the number of interruption points of the matrix: 23 whole-migration points, then from
// the literal inventories 28 forward-effect points of a keep-stopped migration (7 items whose images differ, 4
// points each), 3 for the operator's marker of a keep-stopped migration (equal images, 3 points) and 4 for that of
// a start migration, then 27 restore points of a start migration (6 items with 4 points, the marker with 3), 4 for
// the operator's marker of a start migration and 28 of a keep-stopped migration (7 items with 4 points).
const rbrMatrixPointCount = 23 + 28 + 3 + 4 + 27 + 4 + 28

// rbrMatrixPoints is every interruption point of the matrix: the reversal and stop points of a whole migration,
// one set of forward-effect points and one set of restore points per item of the literal inventories, the
// restore results other than exact, and the completed rollback.
func rbrMatrixPoints(t *testing.T) map[string]rbrPoint {
	t.Helper()
	points := map[string]rbrPoint{
		"keep-stopped commit recorded, no reversal yet": {
			opts: rbrKeepStopped, cols: rbrNoGenCols,
			build: func(t *testing.T, h *rbrHome) { h.stage(t, h.first, "", nil) },
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep { return rbrOneOf(rbrJoin(rbrReverse, h.all(t))) },
		},
		"start migration with every file effect and no start intent, no reversal yet": {
			opts: rbrStart, cols: rbrNoGenCols,
			build: func(t *testing.T, h *rbrHome) {
				h.stage(t, h.first[:rbrFind(t, h.first, "intent", "start", 0)], "", nil)
			},
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep { return rbrOneOf(rbrJoin(rbrReverse, h.all(t))) },
		},
		"start intent open, no reversal yet (intent and effect share these bytes)": {
			opts: rbrStart, uuid: true, cols: rbrLiveCols,
			build: func(t *testing.T, h *rbrHome) {
				h.stage(t, h.first[:rbrFind(t, h.first, "intent", "start", 0)+1], "", nil)
			},
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(
					rbrJoin(rbrReverse, []rbrStep{rbrDone("skip", 0)}, h.all(t)),
					rbrJoin(rbrReverse, []rbrStep{rbrDone("skip", 0)}, rbrStopPair, h.all(t)),
				)
			},
			match: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin(rbrReverse, []rbrStep{rbrDone("start", 0)}, rbrStopPair, h.all(t)))
			},
			pending: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin(rbrReverse, []rbrStep{rbrDone("skip", 0)}, rbrStopPair, h.all(t)))
			},
		},
		"start result recorded, commit intent not yet written, no reversal yet": {
			opts: rbrStart, uuid: true, cols: rbrLiveCols,
			build: func(t *testing.T, h *rbrHome) {
				h.stage(t, h.first[:rbrFind(t, h.first, "done", "start", 0)+1], "", nil)
			},
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin(rbrReverse, rbrStopPair, h.all(t)))
			},
			match: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin(rbrReverse, rbrStopPair, h.all(t)))
			},
			pending: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin(rbrReverse, rbrStopPair, h.all(t)))
			},
		},
		"start migration committed, no reversal yet": {
			opts: rbrStart, uuid: true, cols: rbrLiveCols,
			build: func(t *testing.T, h *rbrHome) { h.stage(t, h.first, "", nil) },
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin(rbrReverse, rbrStopPair, h.all(t)))
			},
			match: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin(rbrReverse, rbrStopPair, h.all(t)))
			},
			pending: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin(rbrReverse, rbrStopPair, h.all(t)))
			},
		},
		"reversal intent without a generation (intent and effect share these bytes)": {
			opts: rbrKeepStopped, cols: rbrNoGenCols,
			build: func(t *testing.T, h *rbrHome) {
				h.stage(t, rbrAppend(t, slices.Clone(h.first), "intent", "reverse"), "", nil)
			},
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin([]rbrStep{rbrDone("reverse", 0)}, h.all(t)))
			},
		},
		"reversal result without a generation": {
			opts: rbrKeepStopped, cols: rbrNoGenCols,
			build: func(t *testing.T, h *rbrHome) {
				h.stage(t, rbrAppend(t, rbrAppend(t, slices.Clone(h.first), "intent", "reverse"), "done", "reverse"), "", nil)
			},
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep { return rbrOneOf(h.all(t)) },
		},
		"reversal intent with a generation not stopped (intent and effect share these bytes)": {
			opts: rbrStart, uuid: true, cols: rbrLiveCols,
			build: func(t *testing.T, h *rbrHome) {
				h.stage(t, rbrAppend(t, slices.Clone(h.first), "intent", "reverse"), "", nil)
			},
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin([]rbrStep{rbrDone("reverse", 0)}, rbrStopPair, h.all(t)))
			},
			match: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin([]rbrStep{rbrDone("reverse", 0)}, rbrStopPair, h.all(t)))
			},
			pending: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin([]rbrStep{rbrDone("reverse", 0)}, rbrStopPair, h.all(t)))
			},
		},
		"reversal result with a generation not stopped": {
			opts: rbrStart, uuid: true, cols: rbrLiveCols,
			build: func(t *testing.T, h *rbrHome) {
				h.stage(t, rbrAppend(t, rbrAppend(t, slices.Clone(h.first), "intent", "reverse"), "done", "reverse"), "", nil)
			},
			empty:   func(t *testing.T, h *rbrHome) [][]rbrStep { return rbrOneOf(rbrJoin(rbrStopPair, h.all(t))) },
			match:   func(t *testing.T, h *rbrHome) [][]rbrStep { return rbrOneOf(rbrJoin(rbrStopPair, h.all(t))) },
			pending: func(t *testing.T, h *rbrHome) [][]rbrStep { return rbrOneOf(rbrJoin(rbrStopPair, h.all(t))) },
		},
		"reversal over an open start intent (intent and effect share these bytes)": {
			opts: rbrStart, uuid: true, cols: rbrLiveCols,
			build: func(t *testing.T, h *rbrHome) {
				i := rbrFind(t, h.first, "intent", "start", 0)
				h.stage(t, rbrAppend(t, slices.Clone(h.first[:i+1]), "intent", "reverse"), "", nil)
			},
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(
					rbrJoin([]rbrStep{rbrDone("reverse", 0), rbrDone("skip", 0)}, h.all(t)),
					rbrJoin([]rbrStep{rbrDone("reverse", 0), rbrDone("skip", 0)}, rbrStopPair, h.all(t)),
				)
			},
			match: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin([]rbrStep{rbrDone("reverse", 0), rbrDone("start", 0)}, rbrStopPair, h.all(t)))
			},
			pending: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin([]rbrStep{rbrDone("reverse", 0), rbrDone("skip", 0)}, rbrStopPair, h.all(t)))
			},
		},
		"reversal with the open start skipped": {
			opts: rbrStart, uuid: true, cols: rbrLiveCols,
			build: func(t *testing.T, h *rbrHome) {
				i := rbrFind(t, h.first, "intent", "start", 0)
				lines := rbrAppend(t, rbrAppend(t, slices.Clone(h.first[:i+1]), "intent", "reverse"), "done", "reverse")
				h.stage(t, rbrAppendResult(t, lines, "skip", i), "", nil)
			},
			empty:   func(t *testing.T, h *rbrHome) [][]rbrStep { return rbrOneOf(h.all(t), rbrJoin(rbrStopPair, h.all(t))) },
			match:   func(t *testing.T, h *rbrHome) [][]rbrStep { return rbrOneOf(rbrJoin(rbrStopPair, h.all(t))) },
			pending: func(t *testing.T, h *rbrHome) [][]rbrStep { return rbrOneOf(rbrJoin(rbrStopPair, h.all(t))) },
		},
		"reversal with the open start recorded as started": {
			opts: rbrStart, uuid: true, cols: rbrLiveCols,
			build: func(t *testing.T, h *rbrHome) {
				i := rbrFind(t, h.first, "intent", "start", 0)
				lines := rbrAppend(t, rbrAppend(t, slices.Clone(h.first[:i+1]), "intent", "reverse"), "done", "reverse")
				h.stage(t, rbrAppendResult(t, lines, "start", i), "", nil)
			},
			empty:   func(t *testing.T, h *rbrHome) [][]rbrStep { return rbrOneOf(rbrJoin(rbrStopPair, h.all(t))) },
			match:   func(t *testing.T, h *rbrHome) [][]rbrStep { return rbrOneOf(rbrJoin(rbrStopPair, h.all(t))) },
			pending: func(t *testing.T, h *rbrHome) [][]rbrStep { return rbrOneOf(rbrJoin(rbrStopPair, h.all(t))) },
		},
		"reversal over an open start commit (intent and effect share these bytes)": {
			opts: rbrStart, uuid: true, cols: rbrLiveCols,
			build: func(t *testing.T, h *rbrHome) {
				i := rbrFind(t, h.first, "intent", "commit", 0)
				h.stage(t, rbrAppend(t, slices.Clone(h.first[:i+1]), "intent", "reverse"), "", nil)
			},
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin([]rbrStep{rbrDone("reverse", 0), rbrDone("skip", 0)}, rbrStopPair, h.all(t)))
			},
			match: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin([]rbrStep{rbrDone("reverse", 0), rbrDone("skip", 0)}, rbrStopPair, h.all(t)))
			},
			pending: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin([]rbrStep{rbrDone("reverse", 0), rbrDone("skip", 0)}, rbrStopPair, h.all(t)))
			},
		},
		"reversal with the open start commit skipped": {
			opts: rbrStart, uuid: true, cols: rbrLiveCols,
			build: func(t *testing.T, h *rbrHome) {
				i := rbrFind(t, h.first, "intent", "commit", 0)
				lines := rbrAppend(t, rbrAppend(t, slices.Clone(h.first[:i+1]), "intent", "reverse"), "done", "reverse")
				h.stage(t, rbrAppendResult(t, lines, "skip", i), "", nil)
			},
			empty:   func(t *testing.T, h *rbrHome) [][]rbrStep { return rbrOneOf(rbrJoin(rbrStopPair, h.all(t))) },
			match:   func(t *testing.T, h *rbrHome) [][]rbrStep { return rbrOneOf(rbrJoin(rbrStopPair, h.all(t))) },
			pending: func(t *testing.T, h *rbrHome) [][]rbrStep { return rbrOneOf(rbrJoin(rbrStopPair, h.all(t))) },
		},
		"reversal over an open keep-stopped commit (intent and effect share these bytes)": {
			opts: rbrKeepStopped, cols: rbrNoGenCols,
			build: func(t *testing.T, h *rbrHome) {
				i := rbrFind(t, h.first, "intent", "commit", 0)
				h.stage(t, rbrAppend(t, slices.Clone(h.first[:i+1]), "intent", "reverse"), "", nil)
			},
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin([]rbrStep{rbrDone("reverse", 0), rbrDone("skip", 0)}, h.all(t)))
			},
		},
		"reversal with the open keep-stopped commit skipped": {
			opts: rbrKeepStopped, cols: rbrNoGenCols,
			build: func(t *testing.T, h *rbrHome) {
				i := rbrFind(t, h.first, "intent", "commit", 0)
				lines := rbrAppend(t, rbrAppend(t, slices.Clone(h.first[:i+1]), "intent", "reverse"), "done", "reverse")
				h.stage(t, rbrAppendResult(t, lines, "skip", i), "", nil)
			},
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep { return rbrOneOf(h.all(t)) },
		},
		"stop intent open (intent and effect share these bytes; the observation tells them apart)": {
			opts: rbrStart, uuid: true, cols: rbrLiveCols,
			build: func(t *testing.T, h *rbrHome) { h.stage(t, rbrStopOpen(t, h), "", nil) },
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin([]rbrStep{rbrDone("stop", 0)}, h.all(t)))
			},
			match: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin([]rbrStep{rbrDone("stop", 0)}, h.all(t)))
			},
			pending: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin([]rbrStep{rbrDone("stop", 0)}, h.all(t)))
			},
		},
		"stop result recorded, no restore yet": {
			opts: rbrStart, uuid: true, cols: rbrStoppedCols,
			build: func(t *testing.T, h *rbrHome) {
				h.stage(t, rbrAppendStop(t, rbrStopOpen(t, h), "done", h.gen), "", nil)
			},
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep { return rbrOneOf(h.all(t)) },
		},
		"restore result preserved for the user settings, restores remaining": {
			opts: rbrHomeOptions{endState: "start", full: true, drift: true}, uuid: true, cols: rbrStoppedCols,
			build: func(t *testing.T, h *rbrHome) {
				d := rbrFind(t, h.full, "done", "preserved", h.id(t, h.f.userSettings))
				h.prune(t, uint64(d+1))
				h.stage(t, h.full[:d+1], "", nil)
			},
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin(rbrRestores(h.down(t, h.id(t, h.f.userSettings))[1:]...), rbrFinish))
			},
			extra: func(h *rbrHome, w *rbrWant) {
				pre := h.pre[h.f.userSettings]
				pre.Data = strings.ReplaceAll(pre.Data, "solarized", "nord")
				w.final = map[string]rbrFileState{h.f.userSettings: pre}
				w.preserved = []string{h.f.userSettings}
			},
		},
		"restore result conflict for the launcher, restores remaining": {
			opts: rbrHomeOptions{endState: "start", full: true, thirdLauncher: true}, uuid: true, cols: rbrStoppedCols,
			build: func(t *testing.T, h *rbrHome) {
				d := rbrFind(t, h.full, "done", "conflict", h.id(t, h.f.launcherPath))
				h.prune(t, uint64(d+1))
				h.stage(t, h.full[:d+1], "", nil)
			},
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin(rbrRestores(h.down(t, h.id(t, h.f.launcherPath))[1:]...), rbrFinish))
			},
			extra: func(h *rbrHome, w *rbrWant) {
				w.final = map[string]rbrFileState{h.f.launcherPath: {Exists: true, Data: string(rbrThird), Mode: 0o600}}
				w.conflicts = []string{h.f.launcherPath}
			},
		},
		"restore of the user settings superseded, its new plan not yet made": {
			opts: rbrStartFull, uuid: true, cols: rbrStoppedCols,
			build: func(t *testing.T, h *rbrHome) {
				id := h.id(t, h.f.userSettings)
				i := rbrFind(t, h.full, "intent", "restore", id)
				h.prune(t, uint64(i+1))
				h.stage(t, rbrAppendResult(t, slices.Clone(h.full[:i+1]), "superseded", i), "", map[uint64]string{id: "after"})
			},
			empty: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin(rbrRestores(h.down(t, h.id(t, h.f.userSettings))...), rbrFinish))
			},
		},
		"rolled-back result recorded": {
			opts: rbrStartFull, uuid: true, cols: rbrReceiptCols,
			build:   func(t *testing.T, h *rbrHome) { h.stage(t, h.full, "", nil) },
			receipt: func(*rbrHome) []string { return nil },
		},
		"rolled-back result with a recorded conflict": {
			opts: rbrHomeOptions{endState: "start", full: true, thirdLauncher: true}, uuid: true, cols: rbrReceiptCols,
			build:   func(t *testing.T, h *rbrHome) { h.stage(t, h.full, "", nil) },
			receipt: func(h *rbrHome) []string { return []string{h.f.launcherPath} },
		},
	}
	add := func(more map[string]rbrPoint) {
		for name, p := range more {
			if _, dup := points[name]; dup {
				t.Fatalf("duplicate point %q", name)
			}
			points[name] = p
		}
	}
	for i, s := range rbrShapes[rbrKeepStopped.shape()] {
		add(rbrFilePoints(rbrKeepStopped, "keep-stopped migration", i, s))
	}
	for i, s := range rbrShapes[rbrKeepStoppedMarker.shape()] {
		if s.role == "marker" {
			add(rbrFilePoints(rbrKeepStoppedMarker, "keep-stopped migration with an operator marker", i, s))
		}
	}
	for i, s := range rbrShapes[rbrStartMarker.shape()] {
		if s.role == "marker" {
			add(rbrFilePoints(rbrStartMarker, "start migration with an operator marker", i, s))
		}
	}
	for i, s := range rbrShapes[rbrStart.shape()] {
		add(rbrRestorePoints(rbrStartFull, "start migration", i, s, true, rbrStoppedCols))
	}
	for i, s := range rbrShapes[rbrStartMarker.shape()] {
		if s.role == "marker" {
			add(rbrRestorePoints(rbrStartMarkerFull, "start migration with an operator marker", i, s, true, rbrStoppedCols))
		}
	}
	for i, s := range rbrShapes[rbrKeepStopped.shape()] {
		add(rbrRestorePoints(rbrKeepStoppedFull, "keep-stopped migration", i, s, false, rbrNoGenCols))
	}
	if len(points) != rbrMatrixPointCount {
		t.Fatalf("matrix has %d interruption points, want %d", len(points), rbrMatrixPointCount)
	}
	return points
}

// TestRollbackResumeMatrix runs an explicit rollback from every interruption point against every observation
// column. Each point spells out the expected family of all eight columns. A continuing cell compares the appended
// events, the effects and the end state of every target; a refusing cell requires an observation, the facts of its
// reason family and the complete inventory unchanged; a receipt cell reports the recorded outcome without
// observing. The cells of the open rolled-back intent run in TestRollbackReplaysTerminalIntent.
func TestRollbackResumeMatrix(t *testing.T) {
	tests := make(map[string]struct {
		point rbrPoint
		col   rbrColumn
	})
	for name, p := range rbrMatrixPoints(t) {
		for _, col := range rbrColumns {
			verdict := "error"
			if fam := p.cols.of(col); fam == rbrContinue || fam == rbrReceipt {
				verdict = "success"
			}
			tests[fmt.Sprintf("%s: %s observed at %s", verdict, rbrColumnName(col, p.uuid), name)] = struct {
				point rbrPoint
				col   rbrColumn
			}{point: p, col: col}
		}
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rbrRunCell(t, tt.point, tt.col, rbrInProcess)
		})
	}
}

// rbrRunWith installs w, runs one call in process and returns what the row compares.
func rbrRunWith(t *testing.T, h *rbrHome, w *rbrWorld, forward bool) (res rbrResult, prefix []byte, plans map[string]string, before map[string]rbrEntry, ok bool) {
	t.Helper()
	w.install(h)
	prefix, plans, before = h.events(t), h.plans(t), rbrInventory(t, h.f.root)
	ctx := t.Context()
	if w.cancelAt > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		t.Cleanup(cancel)
		w.cancel = cancel
	}
	res, ok = rbrInvoke(t, ctx, rbrDeadline, func(ctx context.Context, out, errOut io.Writer) int {
		if forward {
			return migrate.Forward(ctx, h.f.opts, h.f.effects(), out, errOut)
		}
		return migrate.Rollback(ctx, h.f.opts, h.f.effects(), out, errOut)
	})
	return res, prefix, plans, before, ok
}

// rbrAfterOf is the postimage of a settings file as the fixture's hook rewrite produces it from its preimage.
func rbrAfterOf(pre rbrFileState) rbrFileState {
	pre.Data = strings.ReplaceAll(pre.Data, "node legacy-hook", "go-readiness-gate")
	return pre
}

func rbrDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// TestRollbackResumesUnpublishedPlanAndPreservesDrift interrupts a restore after its plan is durable and before its
// intent, after its intent, and after its effect. A plan no intent references is validated or regenerated, never
// trusted by its sequence number; an edit made separately to a settings file survives through a new plan.
func TestRollbackResumesUnpublishedPlanAndPreservesDrift(t *testing.T) {
	tests := map[string]struct {
		build func(t *testing.T, h *rbrHome, id uint64, i int) rbrWant
		// keepsInode requires the target to stay the file staged before the call.
		keepsInode bool
		// replan requires the new restore intent of the item to plan from the edited bytes to the merge.
		replan bool
	}{
		"success: a durable plan without its intent is validated or regenerated": {
			build: func(t *testing.T, h *rbrHome, id uint64, i int) rbrWant {
				h.prune(t, uint64(i+1))
				h.stage(t, h.full[:i], "", nil)
				return rbrWant{alts: rbrOneOf(rbrJoin(rbrRestores(h.down(t, id)...), rbrFinish))}
			},
		},
		"success: a plan of another item under the next sequence number is not trusted": {
			build: func(t *testing.T, h *rbrHome, id uint64, i int) rbrWant {
				h.prune(t, uint64(i+1))
				j := rbrFind(t, h.full, "intent", "restore", h.id(t, h.f.projLocal))
				dir := filepath.Join(h.jDir, "restore")
				for _, ext := range []string{".json", ".bin"} {
					data, err := os.ReadFile(filepath.Join(dir, strconv.Itoa(j+1)+ext))
					if err != nil {
						t.Fatalf("read the plan of another item: %v", err)
					}
					rbrWriteRegular(t, filepath.Join(dir, strconv.Itoa(i+1)+ext), data, 0o600)
				}
				h.stage(t, h.full[:i], "", nil)
				return rbrWant{alts: rbrOneOf(rbrJoin(rbrRestores(h.down(t, id)...), rbrFinish))}
			},
		},
		"success: a restore payload left without its plan is regenerated": {
			build: func(t *testing.T, h *rbrHome, id uint64, i int) rbrWant {
				h.prune(t, uint64(i+1))
				if err := os.Remove(filepath.Join(h.jDir, "restore", strconv.Itoa(i+1)+".json")); err != nil {
					t.Fatalf("remove the plan: %v", err)
				}
				h.stage(t, h.full[:i], "", nil)
				return rbrWant{alts: rbrOneOf(rbrJoin(rbrRestores(h.down(t, id)...), rbrFinish))}
			},
		},
		"success: a restore interrupted after its intent completes from its durable plan": {
			build: func(t *testing.T, h *rbrHome, id uint64, i int) rbrWant {
				h.prune(t, uint64(i+1))
				h.stage(t, h.full[:i+1], "", map[uint64]string{id: "after"})
				return rbrWant{alts: rbrOneOf(rbrJoin([]rbrStep{rbrDone("restore", id)}, rbrRestores(h.down(t, id)[1:]...), rbrFinish))}
			},
		},
		"success: a restore interrupted after its effect records its result without rewriting": {
			build: func(t *testing.T, h *rbrHome, id uint64, i int) rbrWant {
				h.prune(t, uint64(i+1))
				h.stage(t, h.full[:i+1], "", map[uint64]string{id: "before"})
				return rbrWant{alts: rbrOneOf(rbrJoin([]rbrStep{rbrDone("restore", id)}, rbrRestores(h.down(t, id)[1:]...), rbrFinish))}
			},
			keepsInode: true,
		},
		"success: an edit made by hand before an interrupted restore is kept through a new plan": {
			build: func(t *testing.T, h *rbrHome, id uint64, i int) rbrWant {
				h.prune(t, uint64(i+1))
				h.stage(t, h.full[:i+1], "", map[uint64]string{id: "after"})
				pre := h.pre[h.f.userSettings]
				edited := rbrAfterOf(pre)
				edited.Data = strings.ReplaceAll(edited.Data, "solarized", "nord")
				rbrWriteRegular(t, h.f.userSettings, []byte(edited.Data), fs.FileMode(edited.Mode))
				merged := pre
				merged.Data = strings.ReplaceAll(pre.Data, "solarized", "nord")
				return rbrWant{
					alts: rbrOneOf(rbrJoin(
						[]rbrStep{rbrDone("superseded", id), rbrIntent("restore", id), rbrDone("preserved", id)},
						rbrRestores(h.down(t, id)[1:]...), rbrFinish,
					)),
					preserved:    []string{h.f.userSettings},
					restoreCalls: []string{h.f.userSettings},
					final:        map[string]rbrFileState{h.f.userSettings: merged},
				}
			},
			replan: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rbrNewHome(t, rbrStartFull)
			id := h.id(t, h.f.userSettings)
			i := rbrFind(t, h.full, "intent", "restore", id)
			want := tt.build(t, h, id, i)
			staged, err := os.ReadFile(h.f.userSettings)
			if err != nil {
				t.Fatalf("ReadFile(user settings): %v", err)
			}
			world := &rbrWorld{state: "absent", stopTurnsAbsent: true}
			res, prefix, plans, before, ok := rbrRunWith(t, h, world, false)
			if !ok {
				return
			}
			rbrAssertObserved(t, h, world, h.gen)
			rbrAssertRolledBack(t, h, res, prefix, plans, want)
			rel, err := filepath.Rel(h.f.root, h.f.userSettings)
			if err != nil {
				t.Fatalf("Rel: %v", err)
			}
			if after := rbrInventory(t, h.f.root)[rel]; tt.keepsInode && after.Ino != before[rel].Ino {
				t.Errorf("a target already at the planned output was rewritten: inode %d, want %d", after.Ino, before[rel].Ino)
			}
			if tt.replan {
				var replan *rbrEvent
				for _, l := range rbrSplit(h.events(t)[len(prefix):]) {
					if e := rbrParse(t, l); e.Action == "intent" && e.Op == "restore" && e.Item == id {
						replan = &e
						break
					}
				}
				final, err := os.ReadFile(h.f.userSettings)
				if err != nil {
					t.Fatalf("ReadFile(user settings): %v", err)
				}
				switch {
				case replan == nil:
					t.Errorf("no new restore plan for item %d", id)
				case replan.Pre == nil || *replan.Pre != rbrDigest(staged) || replan.Post == nil || *replan.Post != rbrDigest(final):
					t.Errorf("new plan %+v does not lead from the edited bytes to the merge", *replan)
				}
			}
		})
	}
}

// TestRollbackKeepsThirdImage resumes restores, or the reversal of an open publish, whose target holds neither the
// planned input nor the planned output, by its bytes or by its link topology. The entry is never written: a restore
// ends in a conflict that names the file, an unresolvable open forward effect refuses before anything is written,
// and a durable conflict-only plan stays a conflict even when the target later looks restorable.
func TestRollbackKeepsThirdImage(t *testing.T) {
	tests := map[string]struct {
		opts rbrHomeOptions
		// prepare stages the journal and the entries and returns the expectations; nil alts means a refusal.
		prepare func(t *testing.T, h *rbrHome) (rbrWant, []string)
	}{
		"error: open restore of a published launcher keeps its third image and reports a conflict": {
			opts: rbrStartFull,
			prepare: func(t *testing.T, h *rbrHome) (rbrWant, []string) {
				return rbrThirdOpenRestore(t, h, h.f.launcherPath)
			},
		},
		"error: open removal of a created updater keeps its third image and reports a conflict": {
			opts: rbrStartFull,
			prepare: func(t *testing.T, h *rbrHome) (rbrWant, []string) {
				return rbrThirdOpenRestore(t, h, h.f.updaterPath)
			},
		},
		"error: open restore of the first link-group member keeps its third image and reports a conflict": {
			opts: rbrHomeOptions{endState: "keep-stopped", full: true, linkGroup: true},
			prepare: func(t *testing.T, h *rbrHome) (rbrWant, []string) {
				want, kept := rbrThirdOpenRestore(t, h, h.f.projLocal)
				reg := h.id(t, h.f.regShared)
				want.alts = rbrOneOf(rbrJoin(want.alts[0][:3], []rbrStep{rbrIntent("restore", reg), rbrDone("conflict", reg)}, rbrRestores(h.down(t, reg)[1:]...), rbrFinish))
				want.conflicts = append(want.conflicts, h.f.regShared)
				want.final[h.f.regShared] = rbrAfterOf(h.pre[h.f.regShared])
				return want, append(kept, h.f.regShared)
			},
		},
		"error: open restore of a later link-group member keeps its third image and reports a conflict": {
			opts: rbrHomeOptions{endState: "keep-stopped", full: true, linkGroup: true},
			prepare: func(t *testing.T, h *rbrHome) (rbrWant, []string) {
				// The contract requires the third image kept and the conflict recorded; it does not say whether a
				// third settings image of a later member is first offered to RestoreHooks.
				want, kept := rbrThirdOpenRestore(t, h, h.f.regShared)
				want.anyRestoreCalls = true
				return want, kept
			},
		},
		"error: open restore of a link-group member whose bytes match but whose link is broken records conflicts": {
			opts: rbrHomeOptions{endState: "keep-stopped", full: true, linkGroup: true},
			prepare: func(t *testing.T, h *rbrHome) (rbrWant, []string) {
				local, reg := h.id(t, h.f.projLocal), h.id(t, h.f.regShared)
				i := rbrFind(t, h.full, "intent", "restore", local)
				h.prune(t, uint64(i+1))
				h.stage(t, h.full[:i+1], "", nil)
				return rbrWant{
					alts: rbrOneOf(rbrJoin(
						[]rbrStep{rbrDone("superseded", local), rbrIntent("restore", local), rbrDone("conflict", local), rbrIntent("restore", reg), rbrDone("conflict", reg)},
						rbrRestores(h.down(t, reg)[1:]...), rbrFinish,
					)),
					conflicts: []string{h.f.projLocal, h.f.regShared},
					final: map[string]rbrFileState{
						h.f.projLocal: rbrAfterOf(h.pre[h.f.projLocal]),
						h.f.regShared: rbrAfterOf(h.pre[h.f.regShared]),
					},
				}, []string{h.f.projLocal, h.f.regShared}
			},
		},
		"error: open restore of a later link-group member whose bytes equal the output but whose link is broken records a conflict": {
			opts: rbrHomeOptions{endState: "keep-stopped", full: true, linkGroup: true},
			prepare: func(t *testing.T, h *rbrHome) (rbrWant, []string) {
				reg := h.id(t, h.f.regShared)
				i := rbrFind(t, h.full, "intent", "restore", reg)
				h.prune(t, uint64(i+1))
				// The first member is restored; the later one holds the restored bytes as a file of its own.
				h.stage(t, h.full[:i+1], "", map[uint64]string{reg: "before"})
				return rbrWant{
					alts: rbrOneOf(rbrJoin(
						[]rbrStep{rbrDone("superseded", reg), rbrIntent("restore", reg), rbrDone("conflict", reg)},
						rbrRestores(h.down(t, reg)[1:]...), rbrFinish,
					)),
					conflicts: []string{h.f.regShared},
					final:     map[string]rbrFileState{h.f.regShared: h.pre[h.f.regShared]},
				}, []string{h.f.regShared}
			},
		},
		"success: open restore of an intact link group resumed at its first member keeps the hard link": {
			opts: rbrHomeOptions{endState: "keep-stopped", full: true, linkGroup: true},
			prepare: func(t *testing.T, h *rbrHome) (rbrWant, []string) {
				local := h.id(t, h.f.projLocal)
				i := rbrFind(t, h.full, "intent", "restore", local)
				h.prune(t, uint64(i+1))
				h.stage(t, h.full[:i+1], "", nil)
				if err := os.Remove(h.f.regShared); err != nil {
					t.Fatalf("Remove(%s): %v", h.f.regShared, err)
				}
				if err := os.Link(h.f.projLocal, h.f.regShared); err != nil {
					t.Fatalf("Link: %v", err)
				}
				return rbrWant{alts: rbrOneOf(rbrJoin([]rbrStep{rbrDone("restore", local)}, rbrRestores(h.down(t, local)[1:]...), rbrFinish))}, nil
			},
		},
		"error: reversal over an open publish holding a third image refuses before writing": {
			opts: rbrKeepStopped,
			prepare: func(t *testing.T, h *rbrHome) (rbrWant, []string) {
				id := h.id(t, h.f.updaterPath)
				i := rbrFind(t, h.first, "intent", "publish", id)
				h.stage(t, rbrAppend(t, slices.Clone(h.first[:i+1]), "intent", "reverse"), "", map[uint64]string{id: "before"})
				rbrWriteRegular(t, h.f.updaterPath, rbrThird, 0o600)
				return rbrWant{}, []string{h.f.updaterPath}
			},
		},
		"error: a durable conflict-only plan stays a conflict when its target later looks restorable": {
			opts: rbrHomeOptions{endState: "start", full: true, thirdLauncher: true},
			prepare: func(t *testing.T, h *rbrHome) (rbrWant, []string) {
				id := h.id(t, h.f.launcherPath)
				i := rbrFind(t, h.full, "intent", "restore", id)
				if !strings.Contains(h.full[i+1], `"op":"conflict"`) {
					t.Fatalf("the complete rollback did not record a conflict-only plan for the launcher:\n%s", strings.Join(h.full, "\n"))
				}
				h.prune(t, uint64(i+1))
				h.stage(t, h.full[:i+1], "", map[uint64]string{id: "after"})
				data, err := os.ReadFile(h.f.launcherPath)
				if err != nil {
					t.Fatalf("ReadFile: %v", err)
				}
				return rbrWant{
					alts:      rbrOneOf(rbrJoin([]rbrStep{rbrDone("conflict", id)}, rbrRestores(h.down(t, id)[1:]...), rbrFinish)),
					conflicts: []string{h.f.launcherPath},
					final:     map[string]rbrFileState{h.f.launcherPath: {Exists: true, Data: string(data), Mode: 0o600}},
				}, []string{h.f.launcherPath}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rbrNewHome(t, tt.opts)
			want, kept := tt.prepare(t, h)
			world := &rbrWorld{state: "absent", stopTurnsAbsent: true}
			res, prefix, plans, before, ok := rbrRunWith(t, h, world, false)
			if !ok {
				return
			}
			gen := ""
			if tt.opts.endState == "start" {
				gen = h.gen
			}
			rbrAssertObserved(t, h, world, gen)
			if want.alts == nil {
				rbrAssertRefused(t, h, res, before, kept...)
				return
			}
			rbrAssertRolledBack(t, h, res, prefix, plans, want)
			after := rbrInventory(t, h.f.root)
			for _, p := range kept {
				rel, err := filepath.Rel(h.f.root, p)
				if err != nil {
					t.Fatalf("Rel: %v", err)
				}
				if diff := gocmp.Diff(before[rel], after[rel]); diff != "" {
					t.Errorf("the kept entry %s was written (-before +after):\n%s", p, diff)
				}
			}
		})
	}
}

// rbrThirdOpenRestore stages the open restore of target with a third image in place and returns the conflict the
// resumed rollback must record for it.
func rbrThirdOpenRestore(t *testing.T, h *rbrHome, target string) (rbrWant, []string) {
	t.Helper()
	id := h.id(t, target)
	i := rbrFind(t, h.full, "intent", "restore", id)
	h.prune(t, uint64(i+1))
	h.stage(t, h.full[:i+1], "", nil)
	rbrWriteRegular(t, target, rbrThird, 0o600)
	return rbrWant{
		alts: rbrOneOf(rbrJoin(
			[]rbrStep{rbrDone("superseded", id), rbrIntent("restore", id), rbrDone("conflict", id)},
			rbrRestores(h.down(t, id)[1:]...), rbrFinish,
		)),
		conflicts: []string{target},
		final:     map[string]rbrFileState{target: {Exists: true, Data: string(rbrThird), Mode: 0o600}},
	}, []string{target}
}

// TestRollbackNeverStarts resumes automatic reversals on the forward flag that selected them. The journals are
// built from an explicit rollback's restore plans, not by the automatic path. No reversal launches a gateway, and an
// automatic reversal reports its failure and the rollback, never success.
func TestRollbackNeverStarts(t *testing.T) {
	tests := map[string]struct {
		build func(t *testing.T, h *rbrHome) [][]rbrStep
	}{
		"error: automatic reversal over an open start intent fails without launching": {
			build: func(t *testing.T, h *rbrHome) [][]rbrStep {
				i := rbrFind(t, h.auto, "intent", "reverse-auto", 0)
				h.prune(t, uint64(i+1))
				h.stage(t, h.auto[:i+1], "", nil)
				return rbrOneOf(
					rbrJoin([]rbrStep{rbrDone("reverse-auto", 0), rbrDone("skip", 0)}, h.all(t)),
					rbrJoin([]rbrStep{rbrDone("reverse-auto", 0), rbrDone("skip", 0)}, rbrStopPair, h.all(t)),
				)
			},
		},
		"error: automatic reversal interrupted during its restores fails, not succeeds": {
			build: func(t *testing.T, h *rbrHome) [][]rbrStep {
				id := h.id(t, h.f.userSettings)
				i := rbrFind(t, h.auto, "intent", "restore", id)
				h.prune(t, uint64(i+1))
				h.stage(t, h.auto[:i+1], "", map[uint64]string{id: "after"})
				return rbrOneOf(rbrJoin([]rbrStep{rbrDone("restore", id)}, rbrRestores(h.down(t, id)[1:]...), rbrFinish))
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rbrNewHome(t, rbrHomeOptions{endState: "start", full: true, automatic: true})
			alts := tt.build(t, h)
			world := &rbrWorld{state: "absent", stopTurnsAbsent: true}
			res, prefix, plans, _, ok := rbrRunWith(t, h, world, true)
			if !ok {
				return
			}
			rbrAssertObserved(t, h, world, h.gen)
			rbrAssertRolledBack(t, h, res, prefix, plans, rbrWant{alts: alts, automatic: true})
		})
	}
}

// rbrStopIntentNeedle is how a durable stop intent appears in the journal.
const rbrStopIntentNeedle = `"action":"intent","op":"stop"`

// rbrAfterStopIntent answers a once the journal holds a durable stop intent, whatever the call count.
func rbrAfterStopIntent(a rbrAnswer) func([]byte) (rbrAnswer, bool) {
	return func(events []byte) (rbrAnswer, bool) {
		return a, bytes.Contains(events, []byte(rbrStopIntentNeedle))
	}
}

// rbrReborn is the journal generation's supervisor after a restart: same generation, another process.
func rbrReborn(h *rbrHome) procinfo.Record {
	reborn := h.rec
	reborn.PID, reborn.StartedAt, reborn.StartToken = 4343, "2026-12-02T09:00:00Z", procinfo.StartToken(rbrSecretMarker+"reborn")
	return reborn
}

// TestRollbackStopTargets checks whom a reversal signals: only a record of the journaled generation observed once
// the stop intent is durable, never one proved only before it, never a process seen after the stop result, and
// never before proof that the stopped process is gone. Fresh evidence that disqualifies the target stops the
// reversal before any signal or stop result. A launch without a record is awaited read-only, and abandoning that
// wait writes nothing.
func TestRollbackStopTargets(t *testing.T) {
	type stage int
	const (
		stopOpen stage = iota
		stopDone
		reversed
	)
	tests := map[string]struct {
		at    stage
		world func(h *rbrHome) *rbrWorld
		// alts is nil for a call that must refuse with facts; stops lists the records Stop must receive.
		alts  func(t *testing.T, h *rbrHome) [][]rbrStep
		stops func(h *rbrHome) []procinfo.Record
		facts func(h *rbrHome) []string
		// stillPresent marks the admitted stop whose process stays: Stop is called once and nothing is recorded.
		stillPresent bool
		// disqualified marks a stop intent written on admitted evidence whose fresh observation then disqualifies the
		// target: the stop intent is the only event appended, and nothing is signalled.
		disqualified bool
		// readOnlyWait requires every observation answered without a record to see the journal as staged.
		readOnlyWait bool
	}{
		"error: a recycled identity seen after the recorded stop is not signalled": {
			at: stopDone,
			world: func(h *rbrHome) *rbrWorld {
				recycled := h.rec
				recycled.StartedAt = "2026-12-02T08:00:00Z"
				recycled.StartToken = procinfo.StartToken(rbrSecretMarker + "recycled")
				return &rbrWorld{state: "pending", rec: recycled}
			},
			facts: func(*rbrHome) []string { return []string{"port", "stop"} },
		},
		"success: a stop intent whose process already exited is recorded without signalling its stale record": {
			at:    stopOpen,
			world: func(h *rbrHome) *rbrWorld { return &rbrWorld{state: "absent", rec: h.rec, stopTurnsAbsent: true} },
			alts: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin([]rbrStep{rbrDone("stop", 0)}, h.all(t)))
			},
			stops: func(*rbrHome) []procinfo.Record { return nil },
		},
		"success: a launch without a record at a reversed running generation is awaited read-only and then stopped exactly": {
			at: reversed,
			world: func(h *rbrHome) *rbrWorld {
				return &rbrWorld{state: "pending", rec: h.rec, stopTurnsAbsent: true, script: []rbrAnswer{{state: "pending"}, {state: "pending"}}}
			},
			alts: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin(rbrStopPair, h.all(t)))
			},
			stops:        func(h *rbrHome) []procinfo.Record { return []procinfo.Record{h.rec} },
			readOnlyWait: true,
		},
		"error: abandoning the wait for a launch without a record writes nothing": {
			at: reversed,
			world: func(*rbrHome) *rbrWorld {
				return &rbrWorld{state: "pending", cancelAt: 3}
			},
			facts: func(*rbrHome) []string { return []string{"cancel"} },
		},
		"success: the stop signals the record observed once its intent is durable, not the one admitted before it": {
			at: reversed,
			world: func(h *rbrHome) *rbrWorld {
				return &rbrWorld{state: "serving", rec: h.rec, stopTurnsAbsent: true, gate: rbrAfterStopIntent(rbrAnswer{state: "serving", rec: rbrReborn(h)})}
			},
			alts: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin(rbrStopPair, h.all(t)))
			},
			stops: func(h *rbrHome) []procinfo.Record { return []procinfo.Record{rbrReborn(h)} },
		},
		"error: another generation observed once the stop intent is durable is not signalled": {
			at: reversed,
			world: func(h *rbrHome) *rbrWorld {
				other := rbrRecord(h.f.opts.StateDir, rbrOtherGeneration, 5151)
				return &rbrWorld{state: "serving", rec: h.rec, stopTurnsAbsent: true, gate: rbrAfterStopIntent(rbrAnswer{state: "serving", rec: other})}
			},
			facts:        func(h *rbrHome) []string { return []string{h.gen, rbrOtherGeneration} },
			disqualified: true,
		},
		"error: a foreign holder observed once the stop intent is durable is not signalled": {
			at: reversed,
			world: func(h *rbrHome) *rbrWorld {
				return &rbrWorld{state: "serving", rec: h.rec, stopTurnsAbsent: true, gate: rbrAfterStopIntent(rbrAnswer{state: "foreign"})}
			},
			facts:        func(*rbrHome) []string { return []string{"foreign"} },
			disqualified: true,
		},
		"error: a failed observation once the stop intent is durable is not signalled": {
			at: reversed,
			world: func(h *rbrHome) *rbrWorld {
				return &rbrWorld{state: "serving", rec: h.rec, stopTurnsAbsent: true, gate: rbrAfterStopIntent(rbrAnswer{state: "unknown", err: errors.New(rbrProbeCause)})}
			},
			facts:        func(*rbrHome) []string { return []string{rbrProbeCause} },
			disqualified: true,
		},
		"error: a process still present after its stop is not recorded as stopped": {
			at:           stopOpen,
			world:        func(h *rbrHome) *rbrWorld { return &rbrWorld{state: "serving", rec: h.rec} },
			stillPresent: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rbrNewHome(t, rbrStart)
			var lines []string
			switch tt.at {
			case reversed:
				lines = rbrAppend(t, rbrAppend(t, slices.Clone(h.first), "intent", "reverse"), "done", "reverse")
			case stopDone:
				lines = rbrAppendStop(t, rbrStopOpen(t, h), "done", h.gen)
			default:
				lines = rbrStopOpen(t, h)
			}
			h.stage(t, lines, "", nil)
			world := tt.world(h)
			res, prefix, plans, before, ok := rbrRunWith(t, h, world, false)
			if !ok {
				return
			}
			rbrAssertObserved(t, h, world, h.gen)
			switch {
			case tt.stillPresent:
				if res.code != 1 || res.stdout != "" {
					t.Errorf("result = (%d, %q, %q), want exit 1 and empty stdout", res.code, res.stdout, res.stderr)
				}
				rbrAssertFacts(t, res.stderr)
				if diff := gocmp.Diff([]procinfo.Record{h.rec}, h.f.stopCalls, cmpopts.EquateEmpty()); diff != "" {
					t.Errorf("Stop calls mismatch (-want +got):\n%s", diff)
				}
				if len(h.f.startCalls)+len(h.f.restoreCalls)+len(h.f.hookCalls)+len(h.f.installCalls) != 0 {
					t.Errorf("unexpected effects: Start %v, RestoreHooks %v, HookImage %v, Install %v", h.f.startCalls, h.f.restoreCalls, h.f.hookCalls, h.f.installCalls)
				}
				if diff := gocmp.Diff(before, rbrInventory(t, h.f.root)); diff != "" {
					t.Errorf("a stop without proof of exit was recorded or the home changed (-before +after):\n%s", diff)
				}
			case tt.disqualified:
				rbrAssertDisqualifiedStop(t, h, world, res, prefix, before, tt.facts(h))
			case tt.alts == nil:
				if world.calls == 0 {
					t.Errorf("refused without observing the holder")
				}
				rbrAssertRefused(t, h, res, before, tt.facts(h)...)
			default:
				rbrAssertRolledBack(t, h, res, prefix, plans, rbrWant{alts: tt.alts(t, h), stops: tt.stops(h)})
			}
			if tt.readOnlyWait {
				for i := range 2 {
					if i >= len(world.events) || world.events[i] != string(prefix) {
						t.Errorf("observation %d of the launch without a record saw a journal changed before the wait resolved", i+1)
					}
				}
			}
		})
	}
}

// rbrAssertDisqualifiedStop checks a reversal whose stop target was disqualified once the stop intent was durable:
// the observation that saw the intent was answered by the gate, exit 1 and empty stdout with the facts of the
// refusal, no effect but observation, exactly the stop intent appended, and the rest of the home unchanged.
func rbrAssertDisqualifiedStop(t *testing.T, h *rbrHome, w *rbrWorld, res rbrResult, prefix []byte, before map[string]rbrEntry, facts []string) {
	t.Helper()
	gated := slices.IndexFunc(w.events, func(e string) bool { return strings.Contains(e, rbrStopIntentNeedle) })
	if gated < 0 {
		t.Errorf("no observation was made once the stop intent was durable; answers %q", w.answers)
	} else if g, _ := w.gate(nil); w.answers[gated] != rbrAnswerLog(g.state, g.rec) {
		t.Errorf("the observation made once the stop intent was durable was answered %q, want %q", w.answers[gated], rbrAnswerLog(g.state, g.rec))
	}
	if res.code != 1 || res.stdout != "" {
		t.Errorf("result = (%d, %q, %q), want exit 1 and empty stdout", res.code, res.stdout, res.stderr)
	}
	rbrAssertFacts(t, res.stderr, facts...)
	if slices.Contains(facts, rbrOtherGeneration) {
		rbrAssertDirection(t, res.stderr, h.gen, rbrOtherGeneration)
	}
	rbrAssertNoEffects(t, h)
	events := h.events(t)
	if !bytes.HasPrefix(events, prefix) {
		t.Fatalf("journal was rewritten, not appended:\n%s", events)
	}
	if diff := gocmp.Diff([]rbrStep{rbrIntent("stop", 0)}, rbrSteps(t, events[len(prefix):])); diff != "" {
		t.Errorf("events appended mismatch (-want +got):\n%s", diff)
	}
	rel, err := filepath.Rel(h.f.root, filepath.Join(h.jDir, "events.jsonl"))
	if err != nil {
		t.Fatalf("Rel: %v", err)
	}
	after := rbrInventory(t, h.f.root)
	delete(after, rel)
	delete(before, rel)
	if diff := gocmp.Diff(before, after); diff != "" {
		t.Errorf("the home changed beyond the stop intent (-before +after):\n%s", diff)
	}
}

// TestRollbackRevalidatesVacancy lets a listener appear after the admission: before a later restore, and before
// the terminal record. Writes admitted before it stay; the next mutation is refused and the listener is reported.
func TestRollbackRevalidatesVacancy(t *testing.T) {
	tests := map[string]struct {
		// after is the restore, counted in restore order, whose result makes the listener appear.
		after int
		// alts lists the event lists admitted before the refusal; restored counts the targets restored by then.
		alts     func(t *testing.T, h *rbrHome, order []uint64) [][]rbrStep
		restored int
	}{
		"error: a listener appearing between two restores blocks the next restore": {
			after: 2,
			alts: func(_ *testing.T, _ *rbrHome, order []uint64) [][]rbrStep {
				return rbrOneOf(rbrRestores(order[:2]...), rbrJoin(rbrRestores(order[:2]...), []rbrStep{rbrIntent("restore", order[2])}))
			},
			restored: 2,
		},
		"error: a listener appearing after the last restore blocks the terminal record": {
			after: 0,
			alts: func(_ *testing.T, _ *rbrHome, order []uint64) [][]rbrStep {
				return rbrOneOf(rbrRestores(order...))
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rbrNewHome(t, rbrStart)
			h.stage(t, rbrAppendStop(t, rbrStopOpen(t, h), "done", h.gen), "", nil)
			order := h.down(t, h.items[len(h.items)-1].ID)
			trigger := order[len(order)-1]
			restored := len(order)
			if tt.after > 0 {
				trigger, restored = order[tt.after-1], tt.restored
			}
			other := rbrRecord(h.f.opts.StateDir, rbrOtherGeneration, 5151)
			needle := []byte(fmt.Sprintf(`"action":"done","op":"restore","item":%d,`, trigger))
			world := &rbrWorld{state: "absent", gate: func(events []byte) (rbrAnswer, bool) {
				return rbrAnswer{state: "serving", rec: other}, bytes.Contains(events, needle)
			}}
			staged := make(map[string]rbrFileState)
			for _, it := range h.items {
				staged[it.Target], _ = rbrStateOf(t, it.Target)
			}
			res, prefix, _, _, ok := rbrRunWith(t, h, world, false)
			if !ok {
				return
			}
			rbrAssertObserved(t, h, world, h.gen)
			if res.code != 1 || res.stdout != "" {
				t.Errorf("result = (%d, %q, %q), want exit 1 and empty stdout", res.code, res.stdout, res.stderr)
			}
			rbrAssertFacts(t, res.stderr, h.gen, rbrOtherGeneration)
			rbrAssertDirection(t, res.stderr, h.gen, rbrOtherGeneration)
			if len(h.f.stopCalls)+len(h.f.startCalls)+len(h.f.hookCalls)+len(h.f.installCalls) != 0 {
				t.Errorf("unexpected effects: Stop %+v, Start %v, HookImage %v, Install %v", h.f.stopCalls, h.f.startCalls, h.f.hookCalls, h.f.installCalls)
			}
			events := h.events(t)
			if !bytes.HasPrefix(events, prefix) {
				t.Fatalf("journal was rewritten, not appended:\n%s", events)
			}
			got := rbrSteps(t, events[len(prefix):])
			alts := tt.alts(t, h, order)
			if !slices.ContainsFunc(alts, func(a []rbrStep) bool { return gocmp.Equal(a, got) }) {
				t.Errorf("events appended before the refusal mismatch (-want +got):\n%s", gocmp.Diff(alts[0], got))
			}
			final := make(map[string]rbrFileState)
			for n, id := range order {
				for _, it := range h.items {
					if it.ID == id && n >= restored {
						final[it.Target] = staged[it.Target]
					}
				}
			}
			rbrAssertTargets(t, h, final)
		})
	}
}

// rbrAssertLateRefusal checks a refusal made at the check after admission: the first observation was answered
// empty; every later one was answered with the column's input while the journal held exactly the staged events;
// the refusal states the evidence of the column's family at a stopped generation; and nothing was written, so the
// whole home is as it was before the call.
func rbrAssertLateRefusal(t *testing.T, h *rbrHome, w *rbrWorld, res rbrResult, prefix []byte, before map[string]rbrEntry, col rbrColumn) {
	t.Helper()
	if len(w.answers) < 2 || w.answers[0] != rbrAnswerLog("absent", procinfo.Record{}) {
		t.Errorf("answers %q, want the admission answered empty and a later check", w.answers)
		return
	}
	for i := 1; i < len(w.answers); i++ {
		if want := rbrAnswerLog(w.state, w.rec); w.answers[i] != want {
			t.Errorf("observation %d was answered %q, want %q", i+1, w.answers[i], want)
		}
		if w.events[i] != string(prefix) {
			t.Errorf("observation %d saw the journal changed after the admission:\n%s", i+1, w.events[i])
		}
	}
	fam := rbrStoppedCols.of(col)
	rbrAssertRefused(t, h, res, before, rbrFacts(fam, col, h.gen)...)
	if fam == rbrOtherFam {
		rbrAssertDirection(t, res.stderr, h.gen, rbrOtherGeneration)
	}
}

// rbrLateWorld answers the admission with an empty port and every later observation with the input of col at the
// journal's stopped generation. Nothing durable is written between the admission and the check before an open
// intent is replayed, so the answer changes by call order.
func rbrLateWorld(col rbrColumn, h *rbrHome) *rbrWorld {
	w := rbrWorldFor(col, h, h.gen)
	w.stopTurnsAbsent = false
	w.script = []rbrAnswer{{state: "absent"}}
	return w
}

// TestRollbackRechecksOpenRestore admits a rollback whose last event is an open restore intent on an empty port,
// then reports an occupied port at the next observation. The replay of the open restore must check the port again
// and stop there, with nothing written; a refusal at the admission does not satisfy these rows.
func TestRollbackRechecksOpenRestore(t *testing.T) {
	tests := map[string]struct {
		col rbrColumn
	}{
		"error: another generation observed after the admission stops the replay of an open restore":               {col: rbrOther},
		"error: the journal's stopped generation observed after the admission stops the replay of an open restore": {col: rbrMatch},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rbrNewHome(t, rbrStartFull)
			id := h.id(t, h.f.userSettings)
			i := rbrFind(t, h.full, "intent", "restore", id)
			h.prune(t, uint64(i+1))
			h.stage(t, h.full[:i+1], "", map[uint64]string{id: "after"})
			world := rbrLateWorld(tt.col, h)
			res, prefix, _, before, ok := rbrRunWith(t, h, world, false)
			if !ok {
				return
			}
			rbrAssertObserved(t, h, world, h.gen)
			rbrAssertLateRefusal(t, h, world, res, prefix, before, tt.col)
		})
	}
}

// TestRollbackRefusalNamesGenerations refuses on an owner of another generation, then refuses again on the same
// home with the journaled and the observed generation exchanged. Each report labels the journaled generation as
// the expected one and the observed generation as the one the observation returned, and the second report is the
// first with the two generations swapped, which also makes them differ.
func TestRollbackRefusalNamesGenerations(t *testing.T) {
	tests := map[string]struct {
		state string
		lines func(t *testing.T, h *rbrHome) []string
	}{
		"error: a serving owner of another generation at a committed start migration": {
			state: "serving",
			lines: func(_ *testing.T, h *rbrHome) []string { return slices.Clone(h.first) },
		},
		"error: a pending owner of another generation after the stop result": {
			state: "pending",
			lines: func(t *testing.T, h *rbrHome) []string { return rbrAppendStop(t, rbrStopOpen(t, h), "done", h.gen) },
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rbrNewHome(t, rbrStart)
			h.stage(t, tt.lines(t, h), "", nil)
			refuse := func(journaled, observed string) (string, bool) {
				t.Helper()
				world := &rbrWorld{state: tt.state, rec: rbrRecord(h.f.opts.StateDir, observed, 5151)}
				res, _, _, before, ok := rbrRunWith(t, h, world, false)
				if !ok {
					return "", false
				}
				rbrAssertObserved(t, h, world, journaled)
				rbrAssertRefused(t, h, res, before, journaled, observed)
				rbrAssertDirection(t, res.stderr, journaled, observed)
				return res.stderr, true
			}
			first, ok := refuse(h.gen, rbrOtherGeneration)
			if !ok {
				return
			}
			swapped := strings.NewReplacer(h.gen, rbrOtherGeneration, rbrOtherGeneration, h.gen)
			events := []byte(swapped.Replace(string(h.events(t))))
			if _, err := migrate.InspectJournal(h.manifest, events); err != nil {
				t.Fatalf("journal with the generations exchanged is invalid: %v", err)
			}
			engTWriteFile(t, filepath.Join(h.jDir, "events.jsonl"), events, 0o600)
			second, ok := refuse(rbrOtherGeneration, h.gen)
			if !ok {
				return
			}
			if diff := gocmp.Diff(swapped.Replace(first), second); diff != "" {
				t.Errorf("the report with the generations exchanged is not the first with them swapped (-want +got):\n%s", diff)
			}
			if first == second {
				t.Errorf("both reports are %q; exchanging the generations must change the report", first)
			}
		})
	}
}

// TestRollbackTornTail keeps a torn tail through every refusal, including the terminal refusal that must not
// observe, and repairs it only once the decision admits a write.
func TestRollbackTornTail(t *testing.T) {
	tests := map[string]struct {
		opts    rbrHomeOptions
		col     rbrColumn
		lines   func(t *testing.T, h *rbrHome) []string
		forward bool
		// refuse lists the facts a refusal must state; nil means the rollback continues.
		refuse func(h *rbrHome) []string
		// observes reports whether the decision observes the runtime before refusing.
		observes bool
	}{
		"error: a foreign holder leaves the torn tail of a reversed journal in place": {
			opts: rbrStart,
			col:  rbrForeign,
			lines: func(t *testing.T, h *rbrHome) []string {
				return rbrAppend(t, rbrAppend(t, slices.Clone(h.first), "intent", "reverse"), "done", "reverse")
			},
			refuse:   func(*rbrHome) []string { return []string{"foreign"} },
			observes: true,
		},
		"error: another generation leaves the torn tail of a committed journal in place": {
			opts:     rbrStart,
			col:      rbrOther,
			lines:    func(_ *testing.T, h *rbrHome) []string { return slices.Clone(h.first) },
			refuse:   func(h *rbrHome) []string { return []string{h.gen, rbrOtherGeneration} },
			observes: true,
		},
		"error: a probe failure leaves the torn tail of an automatic reversal in place on the forward flag": {
			opts: rbrHomeOptions{endState: "start", full: true, automatic: true},
			col:  rbrError,
			lines: func(t *testing.T, h *rbrHome) []string {
				return slices.Clone(h.auto[:rbrFind(t, h.auto, "intent", "reverse-auto", 0)+1])
			},
			forward:  true,
			refuse:   func(*rbrHome) []string { return []string{rbrProbeCause} },
			observes: true,
		},
		"error: a rolled-back journal with a torn tail refuses without observing": {
			opts:   rbrStartFull,
			col:    rbrEmpty,
			lines:  func(_ *testing.T, h *rbrHome) []string { return slices.Clone(h.full) },
			refuse: func(*rbrHome) []string { return nil },
		},
		"success: an admitted rollback repairs the torn tail and appends after the valid prefix": {
			opts: rbrStart,
			col:  rbrEmpty,
			lines: func(t *testing.T, h *rbrHome) []string {
				return rbrAppend(t, rbrAppend(t, slices.Clone(h.first), "intent", "reverse"), "done", "reverse")
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rbrNewHome(t, tt.opts)
			lines := tt.lines(t, h)
			h.prune(t, uint64(len(lines)))
			data := h.stage(t, lines, rbrTorn, nil)
			valid := data[:len(data)-len(rbrTorn)]
			world := rbrWorldFor(tt.col, h, h.gen)
			res, _, plans, before, ok := rbrRunWith(t, h, world, tt.forward)
			if !ok {
				return
			}
			rbrAssertObserved(t, h, world, h.gen)
			if tt.refuse == nil {
				rbrAssertRolledBack(t, h, res, valid, plans, rbrWant{alts: rbrOneOf(rbrJoin(rbrStopPair, h.all(t)))})
				return
			}
			if tt.observes != (world.calls > 0) {
				t.Errorf("observations = %d, want observing %t", world.calls, tt.observes)
			}
			rbrAssertRefused(t, h, res, before, tt.refuse(h)...)
			if tt.col == rbrOther {
				rbrAssertDirection(t, res.stderr, h.gen, rbrOtherGeneration)
			}
		})
	}
}

// TestRollbackFlagDispatch checks which flag may resume which reversal: the original forward flag only an
// automatic reversal, --rollback either kind. A flag that may not resume refuses before observing anything.
func TestRollbackFlagDispatch(t *testing.T) {
	tests := map[string]struct {
		opts    rbrHomeOptions
		lines   func(t *testing.T, h *rbrHome) []string
		forward bool
		// endState overrides the flag of the call.
		endState string
		// alts is nil for a refusal.
		alts func(t *testing.T, h *rbrHome) [][]rbrStep
	}{
		"error: the other forward flag during an automatic reversal refuses before observing": {
			opts: rbrHomeOptions{endState: "start", full: true, automatic: true},
			lines: func(t *testing.T, h *rbrHome) []string {
				return slices.Clone(h.auto[:rbrFind(t, h.auto, "intent", "restore", h.id(t, h.f.userSettings))])
			},
			forward:  true,
			endState: "keep-stopped",
		},
		"error: the original forward flag through an explicit reversal refuses before observing": {
			opts: rbrStart,
			lines: func(t *testing.T, h *rbrHome) []string {
				return rbrAppend(t, rbrAppend(t, slices.Clone(h.first), "intent", "reverse"), "done", "reverse")
			},
			forward: true,
		},
		"success: --rollback finishes an interrupted automatic reversal": {
			opts: rbrHomeOptions{endState: "start", full: true, automatic: true},
			lines: func(t *testing.T, h *rbrHome) []string {
				return slices.Clone(h.auto[:rbrFind(t, h.auto, "intent", "restore", h.id(t, h.f.userSettings))])
			},
			alts: func(t *testing.T, h *rbrHome) [][]rbrStep {
				return rbrOneOf(rbrJoin(rbrRestores(h.down(t, h.id(t, h.f.userSettings))...), rbrFinish))
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rbrNewHome(t, tt.opts)
			lines := tt.lines(t, h)
			h.prune(t, uint64(len(lines)))
			h.stage(t, lines, "", nil)
			if tt.endState != "" {
				h.f.opts.EndState = tt.endState
			}
			world := &rbrWorld{state: "absent", stopTurnsAbsent: true}
			res, prefix, plans, before, ok := rbrRunWith(t, h, world, tt.forward)
			if !ok {
				return
			}
			rbrAssertObserved(t, h, world, h.gen)
			if tt.alts == nil {
				if world.calls != 0 {
					t.Errorf("observed the runtime %d times before refusing a flag that may not resume, want none", world.calls)
				}
				rbrAssertRefused(t, h, res, before)
				return
			}
			rbrAssertRolledBack(t, h, res, prefix, plans, rbrWant{alts: tt.alts(t, h)})
		})
	}
}

// TestRollbackThenForwardStartsNewMigration runs the forward flag after a completed rollback, explicit or
// automatic: it is a new migration that runs the fresh checks, publishes its own journal and leaves the rolled-back
// one as it was.
func TestRollbackThenForwardStartsNewMigration(t *testing.T) {
	tests := map[string]struct {
		opts rbrHomeOptions
		// automatic stages the completed automatic reversal as the history.
		automatic bool
	}{
		"success: the keep-stopped flag after a completed explicit rollback publishes a new journal": {
			opts: rbrHomeOptions{endState: "keep-stopped", full: true},
		},
		"success: the start flag after a completed explicit rollback starts a new generation": {
			opts: rbrStartFull,
		},
		"success: the start flag after a completed automatic reversal starts a new generation": {
			opts:      rbrHomeOptions{endState: "start", full: true, automatic: true},
			automatic: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rbrNewHome(t, tt.opts)
			if tt.automatic {
				h.stage(t, h.auto, "", nil)
			}
			world := &rbrWorld{state: "absent"}
			world.install(h)
			started := ""
			h.f.onStart = func(_ context.Context, generation, _ string) error {
				started = generation
				world.state, world.rec = "serving", rbrRecord(h.f.opts.StateDir, generation, 6262)
				return nil
			}
			effects := h.f.effects()
			checks := 0
			check := effects.Check
			effects.Check = func(ctx context.Context, o migrate.Options, stage string) (migrate.Snapshot, error) {
				checks++
				return check(ctx, o, stage)
			}
			old := rbrInventory(t, h.jDir)
			res, ok := rbrInvoke(t, t.Context(), rbrDeadline, func(ctx context.Context, out, errOut io.Writer) int {
				return migrate.Forward(ctx, h.f.opts, effects, out, errOut)
			})
			if !ok {
				return
			}
			if want := "migration committed: " + tt.opts.endState + "\n"; res.code != 0 || res.stdout != want {
				t.Errorf("forward after rollback = (%d, %q, stderr %q), want (0, %q)", res.code, res.stdout, res.stderr, want)
			}
			if checks != 1 || len(h.f.hookCalls) == 0 {
				t.Errorf("fresh checks = %d and settings rewrites = %d, want the fresh checks once and the settings prepared again", checks, len(h.f.hookCalls))
			}
			wantStarts := 0
			if tt.opts.endState == "start" {
				wantStarts = 1
				if started == "" || started == h.gen {
					t.Errorf("started generation %q, want a new one (the old one was %q)", started, h.gen)
				}
			}
			if len(h.f.startCalls) != wantStarts || len(h.f.stopCalls) != 0 {
				t.Errorf("Start %v and Stop %+v, want %d starts and no stop", h.f.startCalls, h.f.stopCalls, wantStarts)
			}
			if diff := gocmp.Diff(old, rbrInventory(t, h.jDir)); diff != "" {
				t.Errorf("the rolled-back journal changed (-before +after):\n%s", diff)
			}
			if dirs := engTJournalDirs(t, h.f.opts.StateDir); len(dirs) != 2 {
				t.Errorf("journals = %v, want the rolled-back one and a new one", dirs)
			}
			if _, _, _, st := engTLatestJournal(t, h.f.opts.StateDir); st.Phase != "committed" {
				t.Errorf("new journal phase = %q, want committed", st.Phase)
			}
		})
	}
}
