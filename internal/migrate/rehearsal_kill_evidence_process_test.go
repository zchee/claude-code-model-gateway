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

//go:build process && linux

package migrate_test

// The evidence rules of the migrate crash rows that need no process of their own: the journal grammar, the plan, the
// classification of a row's containment, invocation and launch attempts, the kernel census of a supervisor's
// lifetimes, the listener that serves its public port, the pending answer, the held link topology and the release
// order of a held start fence. The rows in rehearsal_kill_process_test.go apply them to real processes; the direct
// tests at the end of this file pin each rule on fixed inputs, so that the process tier checks them without starting
// anything.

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
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/migrate"
)

// krkCanonicalGeneration is the spelling of a generation the migration creates: a lowercase version 4 UUID.
var krkCanonicalGeneration = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func krkDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

type krkImage struct {
	Kind   string  `json:"kind"`
	Mode   uint32  `json:"mode"`
	SHA256 *string `json:"sha256"`
}

type krkItem struct {
	ID        uint64     `json:"id"`
	Role      string     `json:"role"`
	Path      string     `json:"path"`
	Target    string     `json:"target"`
	Link      *string    `json:"link"`
	Aliases   []krkAlias `json:"aliases"`
	LinkGroup uint64     `json:"linkGroup"`
	Before    krkImage   `json:"before"`
	After     krkImage   `json:"after"`
}

// krkAlias is a further settings entry of an item that reaches the same destination.
type krkAlias struct {
	Path string  `json:"path"`
	Link *string `json:"link"`
}

type krkManifest struct {
	EndState   string    `json:"endState"`
	OldCLI     string    `json:"oldCLI"`
	ProjectDir string    `json:"projectDir"`
	Items      []krkItem `json:"items"`
}

type krkEvent struct {
	Seq        uint64  `json:"seq"`
	Action     string  `json:"action"`
	Op         string  `json:"op"`
	Item       uint64  `json:"item"`
	Pre        *string `json:"pre"`
	Post       *string `json:"post"`
	Generation *string `json:"generation"`
}

// krkFileID is the identity of the file that holds a path's bytes.
type krkFileID struct {
	Dev, Ino uint64
	Mtime    int64
}

// krkFullID is the identity of a file with both of its change times: a rewrite with equal bytes, in place or by
// replacement, changes at least one of them.
type krkFullID struct {
	Dev, Ino     uint64
	Mtime, Ctime int64
}

type krkJournal struct {
	Name        string
	Dir         string
	RawManifest []byte
	RawEvents   []byte
	ManifestID  krkFileID
	EventsID    krkFileID
	Manifest    krkManifest
	Events      []krkEvent
	State       migrate.JournalState
}

// generation returns the generation of the journal's start intent, or "".
func (j krkJournal) generation() string {
	for _, e := range j.Events {
		if e.Action == "intent" && e.Op == "start" && e.Generation != nil {
			return *e.Generation
		}
	}
	return ""
}

// krkLaunch is one supervisor launch the migrate command recorded in the lifecycle log.
type krkLaunch struct {
	PID       int
	StartedAt time.Time
}

func krkLaunchesBy(launches []krkLaunch, pid int) []krkLaunch {
	return slices.DeleteFunc(slices.Clone(launches), func(l krkLaunch) bool { return l.PID != pid })
}

type krkEv struct {
	Action, Op string
	Item       uint64
	// Gen is the journal's grammar: a start or stop intent carries its transaction's generation, a result repeats its
	// intent's (so the skip of an interrupted start carries it and the skip of a file or commit intent does not), and
	// every other line carries none.
	Gen bool
}

// krkCarriesGen is the grammar's rule for the intent of op.
func krkCarriesGen(op string) bool { return op == "start" || op == "stop" }

// krkCheckpoint is one frame a command must report, its row label, and the number of event lines durable there.
type krkCheckpoint struct {
	Frame   gatewaytest.MigrationCrashFrame
	Label   string
	Durable int
}

// krkPlan is a command's complete expected run: every event line of the journal at its end, the lines an arrangement
// wrote first included, and every checkpoint the command reports, in order.
type krkPlan struct {
	mode   string
	events []krkEv
	cps    []krkCheckpoint
}

func (p *krkPlan) checkpoint(op string, item, seq uint64, label, phase string) {
	p.cps = append(p.cps, krkCheckpoint{Frame: gatewaytest.MigrationCrashFrame{Mode: p.mode, Op: op, Item: item, Seq: seq, Phase: phase}, Label: label, Durable: len(p.events)})
}

// step is an intent the command writes, its effect and its result line.
func (p *krkPlan) step(op string, item uint64, label, result string) {
	seq := uint64(len(p.events) + 1)
	p.checkpoint(op, item, seq, label, "prepared")
	p.events = append(p.events, krkEv{Action: "intent", Op: op, Item: item, Gen: krkCarriesGen(op)})
	p.checkpoint(op, item, seq, label, "intent-durable")
	p.checkpoint(op, item, seq, label, "effect-done")
	p.events = append(p.events, krkEv{Action: "done", Op: result, Item: item, Gen: krkCarriesGen(op)})
	p.checkpoint(op, item, seq, label, "result-durable")
}

// startIntent returns the index of the plan's start intent line, or -1.
func (p krkPlan) startIntent() int {
	return slices.IndexFunc(p.events, func(e krkEv) bool { return e.Action == "intent" && e.Op == "start" })
}

// krkGenerations checks every line of j against the grammar of the plan events it must equal: a line whose intent
// carries the generation carries exactly gen, every other line carries none.
func krkGenerations(j krkJournal, events []krkEv, gen string) error {
	var errs []error
	for i, e := range j.Events {
		if i >= len(events) {
			break
		}
		switch got := e.Generation; {
		case events[i].Gen && (got == nil || *got != gen):
			errs = append(errs, fmt.Errorf("line %d %s/%s carries generation %v, want %q", e.Seq, e.Action, e.Op, krkGenText(got), gen))
		case !events[i].Gen && got != nil:
			errs = append(errs, fmt.Errorf("line %d %s/%s carries generation %q, want none", e.Seq, e.Action, e.Op, *got))
		}
	}
	return errors.Join(errs...)
}

func krkGenText(g *string) string {
	if g == nil {
		return "none"
	}
	return strconv.Quote(*g)
}

// krkTransactionGeneration returns the generation of a transaction's start intent in j: the journaled one when the
// intent was durable before the rerun (prefix lines of the plan), otherwise the one the rerun itself created, which must
// be a new canonical generation. A plan without a start intent has none.
func krkTransactionGeneration(p krkPlan, durable int, pre, post krkJournal) (string, error) {
	at := p.startIntent()
	switch {
	case at < 0:
		return "", nil
	case at < durable:
		if pre.generation() == "" {
			return "", fmt.Errorf("fixture failure: the durable start intent of %s holds no generation", pre.Name)
		}
		return pre.generation(), nil
	}
	gen := post.generation()
	if !krkCanonicalGeneration.MatchString(gen) {
		return gen, fmt.Errorf("the start intent the rerun wrote carries %q, want a new canonical generation", gen)
	}
	return gen, nil
}

// krkRecord is the supervisor's authoritative record, read with a plain read.
type krkRecord struct {
	Present    bool
	Raw        []byte
	PID        int
	Generation string
	StartToken string
}

func (e krkEv) String() string { return fmt.Sprintf("%s/%s/%d", e.Action, e.Op, e.Item) }

// ---- containment, invocation and launch attempts ----------------------------------------------------------------

// krkContainmentVerdict classifies how a row's containment ended. It is nil only for a containment that was entered
// and whose end proved an empty tree without an error; otherwise it is the fixture failure that gives the row no
// verdict: a containment that was never entered, an incomplete cleanup, or a proven end that still reported an error.
func krkContainmentVerdict(entered bool, report gatewaytest.ContainmentReport, err error) error {
	switch {
	case !entered:
		return fmt.Errorf("fixture failure: containment not entered: %s", krkErrText(err))
	case !report.Proven:
		return fmt.Errorf("fixture failure: containment cleanup incomplete (survivors %v, children %+v): %s", report.Survivors, report.Children, krkErrText(err))
	case err != nil:
		return fmt.Errorf("fixture failure: containment cleanup reported an error (survivors %v): %w", report.Survivors, err)
	}
	return nil
}

// krkObservationVerdict classifies one bounded invocation of the shipped binary. Only an admitted invocation that ended
// with an exit status inside its bound is a result a row may score; a refusal, a timeout, a cancellation or a missing
// status is a fixture failure with no verdict, never a red of the behaviour.
func krkObservationVerdict(obs gatewaytest.RealObservation, err error) error {
	switch {
	case err != nil || !obs.Admitted:
		return fmt.Errorf("fixture failure: the invocation was not admitted (admitted=%t): %s", obs.Admitted, krkErrText(err))
	case obs.TimedOut || obs.Canceled:
		return fmt.Errorf("fixture failure: timed observation: the invocation reached its bound (timedOut=%t canceled=%t)", obs.TimedOut, obs.Canceled)
	case obs.ExitCode == nil:
		return fmt.Errorf("fixture failure: the invocation has no exit status (signal %d)", obs.Signal)
	}
	return nil
}

// krkAttemptVerdict requires exactly want launch attempts recorded by the process pid. The stock launch records its
// attempt in the lifecycle log before it opens the supervisor's log and spawns, so a start that fails on that open
// leaves its attempt although nothing forked; a missing or an extra attempt means the arrangement did not reach the
// launch it calibrates.
func krkAttemptVerdict(launches []krkLaunch, pid, want int) error {
	got := krkLaunchesBy(launches, pid)
	switch {
	case len(got) < want:
		return fmt.Errorf("fixture failure: expected attempt missing: process %d recorded %d launch attempts, want %d (all: %+v)", pid, len(got), want, launches)
	case len(got) > want:
		return fmt.Errorf("fixture failure: process %d recorded %d launch attempts, want %d (all: %+v)", pid, len(got), want, launches)
	}
	return nil
}

// krkVersionVerdict requires one version on both sides of a row: crash is the version line the crash child's binary
// printed, plugin the version the publication root carries, and shipped the admitted version probe of the pinned
// shipped binary.
func krkVersionVerdict(crash, plugin string, shipped gatewaytest.RealObservation, err error) error {
	switch {
	case crash == "" || plugin != crash:
		return fmt.Errorf("fixture failure: the crash child reports version %q but the publication root carries %q", crash, plugin)
	case err != nil || !shipped.Admitted || shipped.ExitCode == nil || *shipped.ExitCode != 0:
		return fmt.Errorf("fixture failure: the version probe of the shipped binary did not complete: admitted %t, exit %v, %s", shipped.Admitted, shipped.ExitCode, krkErrText(err))
	case string(shipped.Stdout) != crash+"\n":
		return fmt.Errorf("fixture failure: crash version differs: the pinned shipped binary reports %q, the crash child %q", shipped.Stdout, crash)
	}
	return nil
}

// krkHeldTopology is the rule for the linked settings at a held checkpoint: the leader and its follower are one file
// exactly when both hold the same image, both before or both after their effects. A follower that holds equal bytes
// in a file of its own is not shared, and the two epochs of a half-done pair never share one file.
func krkHeldTopology(leaderAfter, followerAfter bool, leader, follower krkFileID) error {
	shared := leader.Dev == follower.Dev && leader.Ino == follower.Ino
	if want := leaderAfter == followerAfter; shared != want {
		return fmt.Errorf("the leader and its follower share one file: %t, want %t (leader after image %t, follower after image %t)", shared, want, leaderAfter, followerAfter)
	}
	return nil
}

// ---- the kernel's processes --------------------------------------------------------------------------------------

// krkLife is one kernel lifetime: a process number and the start token the kernel gave that process.
type krkLife struct {
	PID   int
	Birth string
}

func (l krkLife) String() string { return fmt.Sprintf("%d@%s", l.PID, l.Birth) }

// krkErrText is the text of err for a diagnostic, also when there is none.
func krkErrText(err error) string {
	if err == nil {
		return "no error"
	}
	return err.Error()
}

// krkProcStat is one read of /proc/<pid>/stat: the parent, the state letter and the start token.
type krkProcStat struct {
	PPID  int
	State string
	Birth string
}

// krkProcFS is the part of procfs the evidence reads: the rows read the kernel's, the direct tests fixed tables.
type krkProcFS interface {
	// PIDs lists the processes.
	PIDs() ([]int, error)
	// Stat reads one process; a process that is gone matches fs.ErrNotExist.
	Stat(pid int) (krkProcStat, error)
	// FDLinks reads the targets of the process's open descriptors.
	FDLinks(pid int) ([]string, error)
}

// krkCensusTries bounds the snapshots a census takes to find two equal consecutive closures.
const krkCensusTries = 8

// krkSnapshot reads every process of fsys once. A process that was listed and is gone at its read is skipped; any
// other read error makes the snapshot unknown.
func krkSnapshot(fsys krkProcFS) (map[int]krkProcStat, error) {
	pids, err := fsys.PIDs()
	if err != nil {
		return nil, err
	}
	snap := make(map[int]krkProcStat, len(pids))
	for _, pid := range pids {
		st, err := fsys.Stat(pid)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read process %d: %w", pid, err)
		}
		snap[pid] = st
	}
	return snap, nil
}

// krkClosure returns every live lifetime reachable from root through parent links in snap, root included. The root
// must be in snap, alive, with its own start token: a missing or changed root is an error, never an empty set.
func krkClosure(snap map[int]krkProcStat, root krkLife) (map[int]string, error) {
	st, ok := snap[root.PID]
	switch {
	case root.PID <= 1 || root.Birth == "":
		return nil, fmt.Errorf("no authenticated root: %s", root)
	case !ok:
		return nil, fmt.Errorf("the root %s is not in the snapshot", root)
	case st.Birth != root.Birth || st.State == "Z" || st.State == "X":
		return nil, fmt.Errorf("the root %s is not alive with its start token: state %s, token %s", root, st.State, st.Birth)
	}
	out := map[int]string{root.PID: root.Birth}
	for grew := true; grew; {
		grew = false
		for pid, s := range snap {
			if _, in := out[pid]; in || s.State == "Z" || s.State == "X" {
				continue
			}
			if _, parent := out[s.PPID]; parent {
				out[pid] = s.Birth
				grew = true
			}
		}
	}
	return out, nil
}

// krkCensus returns the lifetimes of the authenticated root and its descendants once two consecutive snapshots give
// the same closure, within krkCensusTries snapshots. A snapshot that hit a read error (a process that exited while it
// was read) is taken again; a missing root, and a tree that never settles or is never read whole, are errors, never a
// smaller set.
func krkCensus(fsys krkProcFS, root krkLife) (map[int]string, error) {
	var prev map[int]string
	var readErr error
	for range krkCensusTries {
		snap, err := krkSnapshot(fsys)
		if err != nil {
			prev, readErr = nil, err
			continue
		}
		cur, err := krkClosure(snap, root)
		if err != nil {
			return nil, err
		}
		if prev != nil && maps.Equal(prev, cur) {
			return cur, nil
		}
		prev = cur
	}
	return nil, fmt.Errorf("the process tree of %s did not settle in %d snapshots (last read error: %s)", root, krkCensusTries, krkErrText(readErr))
}

// krkLiveness is what a captured lifetime is now.
type krkLiveness string

const (
	// krkAlive is the same process number with the same start token.
	krkAlive krkLiveness = "live"
	// krkGone is a process that is gone, a zombie or dead process, or a process number reused by another start.
	krkGone krkLiveness = "gone"
	// krkUnknown is a lifetime whose state could not be read.
	krkUnknown krkLiveness = "unknown"
)

// krkLifeOf classifies one captured lifetime now: its own token is alive; a stat that reports the process gone, a
// zombie or dead state, or another nonempty start token is gone; every other read error, and an empty token, is
// unknown.
func krkLifeOf(fsys krkProcFS, life krkLife) (krkLiveness, error) {
	st, err := fsys.Stat(life.PID)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return krkGone, nil
	case err != nil:
		return krkUnknown, err
	case st.State == "Z" || st.State == "X":
		return krkGone, nil
	case st.Birth == "":
		return krkUnknown, fmt.Errorf("process %d has an empty start token", life.PID)
	case st.Birth != life.Birth:
		return krkGone, nil
	}
	return krkAlive, nil
}

// krkLiveOf returns the lifetimes of want that are alive now. A lifetime whose state cannot be read is an error, so
// that unreadable evidence is never taken for a stopped process.
func krkLiveOf(fsys krkProcFS, want map[int]string) (map[int]string, error) {
	out := make(map[int]string)
	for pid, birth := range want {
		state, err := krkLifeOf(fsys, krkLife{PID: pid, Birth: birth})
		switch state {
		case krkAlive:
			out[pid] = birth
		case krkUnknown:
			return nil, fmt.Errorf("the state of %s is unknown: %w", krkLife{PID: pid, Birth: birth}, err)
		}
	}
	return out, nil
}

// krkReplacementVerdict requires that every lifetime of the original owner is gone before a replacement of the same
// generation is arranged, and that the replacement is none of them.
func krkReplacementVerdict(fsys krkProcFS, original map[int]string, replacement krkLife) error {
	live, err := krkLiveOf(fsys, original)
	switch {
	case err != nil:
		return fmt.Errorf("fixture failure: the original owner's lifetimes cannot be read: %w", err)
	case len(live) != 0:
		return fmt.Errorf("fixture failure: changed owner: the original owner's lifetimes %v still run beside the replacement", live)
	case original[replacement.PID] == replacement.Birth:
		return fmt.Errorf("fixture failure: changed owner: the replacement %s is a lifetime of the original owner", replacement)
	}
	return nil
}

// ---- the public listener ---------------------------------------------------------------------------------------

// krkPublicListener returns the socket inode of the one TCP listener bound to exactly 127.0.0.1:port, from the IPv4
// listen table (tables["tcp"], the content of /proc/net/tcp). A listener on another address, or in the IPv6 table, is
// not the public listener; none or several are an error.
func krkPublicListener(tables map[string][]byte, port uint16) (string, error) {
	want := fmt.Sprintf("0100007F:%04X", port)
	var inodes []string
	for line := range strings.SplitSeq(string(tables["tcp"]), "\n") {
		f := strings.Fields(line)
		if len(f) > 9 && f[1] == want && f[3] == "0A" {
			inodes = append(inodes, f[9])
		}
	}
	if len(inodes) != 1 {
		return "", fmt.Errorf("the IPv4 listen table holds %d listeners on 127.0.0.1:%d, want exactly one", len(inodes), port)
	}
	return inodes[0], nil
}

// krkGuardianHolds requires the guardian lifetime itself to hold the socket inode open, alive with its own start
// token before and after its descriptors are read. A descendant that holds the socket does not count.
//
// A state or descriptor table that cannot be read is reported as errKrkUnknown: an unknown observation, never a wrong
// holder.
func krkGuardianHolds(fsys krkProcFS, guardian krkLife, inode string) error {
	if state, err := krkLifeOf(fsys, guardian); state != krkAlive {
		if state == krkUnknown {
			return fmt.Errorf("%w: the guardian %s before its descriptors are read: %s", errKrkUnknown, guardian, krkErrText(err))
		}
		return fmt.Errorf("the guardian %s is %s before its descriptors are read", guardian, state)
	}
	links, err := fsys.FDLinks(guardian.PID)
	if err != nil {
		return fmt.Errorf("%w: read the descriptors of the guardian %s: %w", errKrkUnknown, guardian, err)
	}
	if !slices.Contains(links, "socket:["+inode+"]") {
		return fmt.Errorf("the listening socket %s is not a descriptor of the guardian %s", inode, guardian)
	}
	if state, err := krkLifeOf(fsys, guardian); state != krkAlive {
		if state == krkUnknown {
			return fmt.Errorf("%w: the guardian %s after its descriptors are read: %s", errKrkUnknown, guardian, krkErrText(err))
		}
		return fmt.Errorf("the guardian %s is %s after its descriptors are read", guardian, state)
	}
	return nil
}

// errKrkUnknown marks an observation that could not be made: unreadable or unstable procfs. A row turns it into no
// verdict, never into a red of the behaviour.
var errKrkUnknown = errors.New("observation unknown")

// krkExchangeUnknown reports whether a health exchange ended at its own bound or its context's: such an exchange
// observed nothing about the supervisor and is unknown, unlike a refused or reset connection, which is an observed
// answer.
func krkExchangeUnknown(err error) bool {
	if errors.Is(err, context.Canceled) {
		return true
	}
	var ne net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout())
}

// ---- the rows' routing seam ----------------------------------------------------------------------------------------
//
// The rows call these functions for every observation they score, so that the direct tests can drive the same routing
// with injected observations: an unknown observation gives no verdict, a proved wrong one is a red, and a frame that
// never came is a red only for a proved ordinary completion of a scored child.

// krkSampleUnknown joins the unknown parts of one observation of the public port: an unreadable holder, an exchange
// that reached its bound or was canceled, and an identity read that failed other than by the process being gone.
func krkSampleUnknown(holder []error, health error, identity []error) error {
	errs := slices.Clone(holder)
	if krkExchangeUnknown(health) {
		errs = append(errs, fmt.Errorf("the health exchange did not complete: %w", health))
	}
	for _, err := range identity {
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			errs = append(errs, fmt.Errorf("read the recorded supervisor's identity: %w", err))
		}
	}
	return errors.Join(errs...)
}

// krkRouteUnknown gives the row no verdict when an observation of what is unknown, and reports whether it did.
func krkRouteUnknown(t testing.TB, unknown error, what string) bool {
	t.Helper()
	if unknown == nil {
		return false
	}
	krkNoVerdict(t, "fixture failure: the observation of %s is unknown: %v", what, unknown)
	return true
}

// krkRouteProved scores a proved observation: a wrong one, with the stimulus in place, is a red.
func krkRouteProved(t testing.TB, prefix string, wrong error) {
	t.Helper()
	if wrong != nil {
		t.Fatalf("%s: %v", prefix, wrong)
	}
}

// krkRouteMismatch routes a frame that differs from the plan: a red for a scored child, no verdict for an
// arrangement's own child.
func krkRouteMismatch(t testing.TB, arrangement bool, msg string) {
	t.Helper()
	if arrangement {
		krkNoVerdict(t, "fixture failure: arrangement: %s", msg)
		return
	}
	t.Fatalf("%s", msg)
}

// krkEntryLine is the line the crash helper writes on its standard error once its harness channel is open and before
// it runs the command: the independent evidence that a child which ended before its first frame entered the command.
// Nothing else writes it.
const krkEntryLine = "migrate-crash: entered the migrate command"

// krkEntered reports whether stderr, a crash child's captured standard error, holds the crash helper's entry line as a
// whole line.
func krkEntered(stderr []byte) bool {
	for line := range strings.SplitSeq(string(stderr), "\n") {
		if line == krkEntryLine {
			return true
		}
	}
	return false
}

// krkRouteMissingFrame routes a Next that delivered no frame before checkpoint at. A hold whose context had ended
// (canceled) when the end arrived is unknown, whatever the end was: bounded cleanup and no verdict; a detached context
// serves only the cleanup. Otherwise only the bare end-of-pipe sentinel can mean that the child completed: the row then
// waits for it with the bounded reap, before any abort. A confirmed ordinary exit without the lifetime limit or a
// teardown error is a red for a scored child (a missing required checkpoint) and no verdict for an arrangement's own
// child, once the command is proved entered: by a frame accepted before (framed) or, at checkpoint zero, by the crash
// helper's entry line on the child's standard error (krkEntered). A child that ended before either, such as one whose
// helper failed before it ran the command, gives no verdict. A wrapped read error, a deadline, a malformed frame, a
// kill or an unconfirmed exit proves nothing: bounded cleanup and no verdict.
func krkRouteMissingFrame(t testing.TB, arrangement, framed bool, next, canceled error, at string, wait, cleanup func() (gatewaytest.MigrationCrashResult, error)) {
	t.Helper()
	if canceled != nil {
		cres, cerr := cleanup()
		krkNoVerdict(t, "fixture failure: the hold's context had ended (%v) when the child's end before %s arrived (%v): the end is unknown; cleanup %v; frames %v", canceled, at, next, krkErrText(cerr), cres.Frames)
		return
	}
	if next == gatewaytest.ErrMigrationCrashEnded { //nolint:errorlint // Only the bare sentinel the harness delivers at end of pipe is proof; a wrapped read error is not.
		res, err := wait()
		if err == nil && res.Exit() >= 0 && !res.TimedOut {
			if !framed && !krkEntered(res.Stderr) {
				krkNoVerdict(t, "fixture failure: the child ended with exit %d before %s without a frame or the crash helper's entry line: the command is not proved entered\nstderr:\n%s", res.Exit(), at, res.Stderr)
				return
			}
			if arrangement {
				krkNoVerdict(t, "fixture failure: arrangement: the child completed with exit %d before %s; frames %v", res.Exit(), at, res.Frames)
				return
			}
			t.Fatalf("the command completed with exit %d before %s; frames %v\nstdout:\n%s\nstderr:\n%s", res.Exit(), at, res.Frames, res.Stdout, res.Stderr)
			return
		}
		cres, cerr := cleanup()
		krkNoVerdict(t, "fixture failure: the child's end before %s is not a confirmed completion: wait %v (exit %d, timed out %t); cleanup %v; frames %v", at, krkErrText(err), res.Exit(), res.TimedOut, krkErrText(cerr), cres.Frames)
		return
	}
	cres, cerr := cleanup()
	krkNoVerdict(t, "fixture failure before %s: %v; cleanup %v; exit %d; frames %v\nstdout:\n%s\nstderr:\n%s", at, next, krkErrText(cerr), cres.Exit(), cres.Frames, cres.Stdout, cres.Stderr)
}

// krkFixtureTB routes the fatal failures of a reused helper to the fixture-failure protocol: called in a survey or
// another qualification, a helper's Fatal is an arrangement that did not hold, which gives no verdict.
type krkFixtureTB struct{ testing.TB }

func (f krkFixtureTB) Fatal(args ...any) {
	f.Helper()
	f.TB.Fatalf("fixture failure: %s; NO VERDICT", fmt.Sprint(args...))
}

func (f krkFixtureTB) Fatalf(format string, args ...any) {
	f.Helper()
	f.TB.Fatalf("fixture failure: %s; NO VERDICT", fmt.Sprintf(format, args...))
}

// krkBeforeInvoke runs observe, one observation or setup step a row makes before it invokes the rerun, with the
// fixture adapter: a watched file that disappears between the walk and its stat, a walk or read that fails, or a setup
// write that fails there is the arrangement's, never the product's, and gives no verdict. The rows' pre-invoke
// recovery-state inventories, the absent owner's pre-replay journal list, the other owner's baseline inventory and its
// inert-claim write go through it; every comparison after the invoke stays scored.
func krkBeforeInvoke(t testing.TB, observe func(t testing.TB)) {
	t.Helper()
	observe(krkFixtureTB{TB: t})
}

// krkStateReads are the two reads a recovery-state inventory makes of each path it keeps: its inventory entry and its
// modification and change times. The rows read the file system; the direct tests inject a read that fails.
type krkStateReads struct {
	Entry func(path string) (string, error)
	Times func(path string) (mtime, ctime int64, err error)
}

// krkStateInventory is what a recovery could scrub before replaying, under the state directory stateDir: the journal's
// files and every process record, mirror, claim and socket, with the identity of the file that holds each. The
// journal's entries carry their change times, since nothing may write them between a kill and the rerun; records
// carry them only with recordTimes, that is when no supervisor runs whose own documented activity may touch them. A
// walk, entry or stat that fails ends the test through t: a red where t is the test, no verdict where t is the
// fixture adapter of krkBeforeInvoke.
func krkStateInventory(t testing.TB, stateDir string, recordTimes bool, reads krkStateReads) map[string]string {
	t.Helper()
	out := make(map[string]string)
	err := filepath.WalkDir(stateDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(stateDir, path)
		base := d.Name()
		inJournal := rel == "migration" || strings.HasPrefix(rel, "migration"+string(filepath.Separator))
		record := !strings.Contains(rel, string(filepath.Separator)) &&
			(strings.HasSuffix(base, ".pid") || strings.HasSuffix(base, ".pid.json") || strings.HasSuffix(base, ".sock") || strings.Contains(base, "claim"))
		if !inJournal && !record {
			return nil
		}
		entry, err := reads.Entry(path)
		if err != nil {
			return err
		}
		if inJournal || recordTimes {
			mtime, ctime, err := reads.Times(path)
			if err != nil {
				return err
			}
			entry += fmt.Sprintf(" mtime=%d ctime=%d", mtime, ctime)
		}
		out[rel] = entry
		return nil
	})
	if err != nil {
		t.Fatalf("recovery state of %s: %v", stateDir, err)
	}
	return out
}

// krkVanishingState is a state directory with a journal file and a supervisor record, and reads of it whose timed stat
// finds the record gone, as when a file disappears between the walk's entry and its stat.
func krkVanishingState(t testing.TB) (string, krkStateReads) {
	dir := t.TempDir()
	if err := errors.Join(os.Mkdir(filepath.Join(dir, "migration"), 0o700), os.WriteFile(filepath.Join(dir, "migration", "events.jsonl"), []byte("{}\n"), 0o600), os.WriteFile(filepath.Join(dir, "guardian.pid.json"), []byte("{}\n"), 0o600)); err != nil {
		t.Fatalf("arrange the state directory: %v", err)
	}
	return dir, krkStateReads{
		Entry: func(string) (string, error) { return "file", nil },
		Times: func(path string) (int64, int64, error) {
			if filepath.Base(path) == "guardian.pid.json" {
				return 0, 0, &fs.PathError{Op: "lstat", Path: path, Err: fs.ErrNotExist}
			}
			return 1, 1, nil
		},
	}
}

// krkStageInputs are the inputs the reused stage loader requires before it copies anything: its environment and the
// files and commands it copies from.
var krkStageInputs = []string{"REHEARSAL_STAGE", "REHEARSAL_EVIDENCE", "REHEARSAL_UNIT", "REHEARSAL_NODE"}

// krkStagePrecheck proves the inputs of the reused stage loader before it runs, so that a missing input is a fixture
// failure with no verdict rather than the loader's own failure: every variable of krkStageInputs is set, and every
// path in files (the shipped binary, the Node runtime, the legacy tree, /bin/sh, the plugin sources) exists.
func krkStagePrecheck(lookup func(string) (string, bool), exists func(string) error, files []string) error {
	var errs []error
	for _, name := range krkStageInputs {
		if v, ok := lookup(name); !ok || strings.TrimSpace(v) == "" {
			errs = append(errs, fmt.Errorf("%s is not set", name))
		}
	}
	for _, path := range files {
		if err := exists(path); err != nil {
			errs = append(errs, fmt.Errorf("stage input %s: %w", path, err))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("fixture failure: the stage inputs are incomplete: %w", err)
	}
	return nil
}

// krkSameHolder requires the listener's holder now to be the very lifetime retained earlier: the same process number
// with the same start token.
func krkSameHolder(retained, now krkLife) error {
	if now != retained {
		return fmt.Errorf("the public listener is held by %s, not by the retained holder %s", now, retained)
	}
	return nil
}

// ---- one observation of the public port --------------------------------------------------------------------------

// krkHealth is one /healthz exchange: the status, the X-Should-Retry header, the body as read and the members a ready
// answer carries.
type krkHealth struct {
	Status      int
	ShouldRetry string
	Body        []byte
	OK          *bool
	Generation  string
	PID         int
	Err         error
}

// krkSample is one observation of the public port: the kernel's listen tables, the supervisor record, the kernel
// identity of the record's process and the listener's holder, read before and after one health exchange.
type krkSample struct {
	Listening bool
	// Inode and InodeAfter are the public listener's socket inode before and after the exchange.
	Inode, InodeAfter string
	// Holder and HolderAfter are the record's guardian when it holds the public listener itself, before and after
	// the exchange, or the zero lifetime.
	Holder, HolderAfter krkLife
	Health              krkHealth
	// Record and RecordAfter are the supervisor record read before and after the exchange.
	Record, RecordAfter krkRecord
	Before, After       string
	BeforeErr, AfterE   error
}

func (s krkSample) String() string {
	ok := "absent"
	if s.Health.OK != nil {
		ok = strconv.FormatBool(*s.Health.OK)
	}
	return fmt.Sprintf("listening=%t inode=%s/%s holder=%s/%s health(status=%d retry=%q ok=%s generation=%q pid=%d body=%q err=%v) record=%q then %q kernel=%q/%v then %q/%v",
		s.Listening, s.Inode, s.InodeAfter, s.Holder, s.HolderAfter, s.Health.Status, s.Health.ShouldRetry, ok, s.Health.Generation, s.Health.PID, s.Health.Body, s.Health.Err, s.Record.Raw, s.RecordAfter.Raw, s.Before, s.BeforeErr, s.After, s.AfterE)
}

// owner checks that the record names gen and its live guardian, which itself held the same public listener, before
// and after the exchange.
func (s krkSample) owner(gen string) error {
	guardian := krkLife{PID: s.Record.PID, Birth: s.Record.StartToken}
	switch {
	case gen == "":
		return errors.New("no generation to prove")
	case !s.Listening || s.Inode == "" || s.InodeAfter != s.Inode:
		return fmt.Errorf("the public listener changed or is missing across the exchange: %s", s)
	case s.Record.Generation != gen || s.Record.StartToken == "" || s.Before != s.Record.StartToken || s.After != s.Before:
		return fmt.Errorf("the record is not the live supervisor of %q: %s", gen, s)
	case !bytes.Equal(s.Record.Raw, s.RecordAfter.Raw):
		return fmt.Errorf("changed owner: the record changed across the exchange: %s", s)
	case s.Holder != guardian || s.HolderAfter != guardian:
		return fmt.Errorf("changed owner: the public listener is not held by the record's guardian across the exchange: %s", s)
	}
	return nil
}

// krkUndeliveredMessage is the message of the relay's retryable answer to a request that no worker took, as the
// source writes it.
const krkUndeliveredMessage = "model-gateway could not deliver this request to the shim worker; retry it shortly"

// pending proves an authenticated supervisor of gen whose worker is not serving: its owner is proven, and the one
// answer is complete and is the relay's retryable 503: no X-Should-Retry false, and exactly the error document of an
// undelivered request, with no member a ready answer carries.
func (s krkSample) pending(gen string) error {
	if err := s.owner(gen); err != nil {
		return err
	}
	switch {
	case s.Health.Err != nil:
		return fmt.Errorf("the exchange did not complete: %s", s)
	case s.Health.Status != http.StatusServiceUnavailable:
		return fmt.Errorf("status %d, want the retryable 503: %s", s.Health.Status, s)
	case s.Health.ShouldRetry == "false":
		return fmt.Errorf("the 503 forbids a retry: %s", s)
	}
	var doc any
	if err := json.Unmarshal(s.Health.Body, &doc); err != nil {
		return fmt.Errorf("malformed body: %w: %s", err, s)
	}
	want := map[string]any{"type": "error", "error": map[string]any{"type": "api_error", "message": krkUndeliveredMessage}}
	if diff := gocmp.Diff(any(want), doc); diff != "" {
		return fmt.Errorf("the 503 body is not the undelivered-request error (-want +got):\n%s", diff)
	}
	return nil
}

// ---- the start fence -----------------------------------------------------------------------------------------------

// krkFenceHeldToEnd is the log line of a fence teardown that cannot prove the guardian gone. The rows never release
// the fence then; the kernel releases it when the test binary exits, which may let a worker start inside the confined
// run boundary before that boundary is destroyed. Such a leaf has no verdict and its boundary is disposed as a whole.
const krkFenceHeldToEnd = "the start fence could not be held to the guardian's end; the kernel releases it when this test binary exits, so the run boundary must be disposed as a whole and proved empty"

// krkFenceTeardown ends a held start fence in containment order: end the containment that holds the pending owner,
// which also ends its blocked worker start, prove the owner gone, and only then release the fence synchronously. An
// unproven end, or an owner that may still run, keeps the fence held: the run boundary's disposal then ends both, and
// the fence is never released into a live blocked owner. Every failure is returned, a release error included.
func krkFenceTeardown(end func() (gatewaytest.ContainmentReport, error), ownerGone, release func() error) error {
	report, err := end()
	if !report.Proven {
		return fmt.Errorf("fixture failure: %s: the containment end is unproven: %s", krkFenceHeldToEnd, krkErrText(err))
	}
	if err := ownerGone(); err != nil {
		return fmt.Errorf("fixture failure: %s: the pending owner is not proven gone: %w", krkFenceHeldToEnd, err)
	}
	if err := release(); err != nil {
		return fmt.Errorf("fixture failure: release the start fence: %w", err)
	}
	return nil
}

// ---- direct tests ----------------------------------------------------------------------------------------------

// krkFixedProc is a fixed procfs: every PIDs call takes the next snapshot (the last one repeats), and Stat and FDLinks
// read the snapshot taken last.
type krkFixedProc struct {
	snaps   []map[int]krkProcStat
	taken   int
	statErr map[int]error
	fds     map[int][]string
	fdErr   map[int]error
}

func (f *krkFixedProc) current() map[int]krkProcStat {
	return f.snaps[min(max(f.taken-1, 0), len(f.snaps)-1)]
}

func (f *krkFixedProc) PIDs() ([]int, error) {
	f.taken++
	return slices.Sorted(maps.Keys(f.current())), nil
}

func (f *krkFixedProc) Stat(pid int) (krkProcStat, error) {
	if err := f.statErr[pid]; err != nil {
		return krkProcStat{}, err
	}
	st, ok := f.current()[pid]
	if !ok {
		return krkProcStat{}, fs.ErrNotExist
	}
	return st, nil
}

func (f *krkFixedProc) FDLinks(pid int) ([]string, error) { return f.fds[pid], f.fdErr[pid] }

// krkListenLine is one line of a kernel TCP listen table for local address addr, state LISTEN and socket inode.
func krkListenLine(addr, inode string) string {
	return fmt.Sprintf("   0: %s 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 %s 1 0000000000000000 100 0 0 10 0", addr, inode)
}

// krkWantErr reports how err differs from a wanted outcome: nil when want is empty, an error holding want otherwise.
func krkWantErr(err error, want string) error {
	switch {
	case want == "" && err != nil:
		return fmt.Errorf("unexpected error: %w", err)
	case want != "" && err == nil:
		return fmt.Errorf("no error, want one holding %q", want)
	case want != "" && !strings.Contains(err.Error(), want):
		return fmt.Errorf("error %q, want one holding %q", err.Error(), want)
	}
	return nil
}

// TestCrashRowEvidence pins the evidence rules of the crash rows on fixed inputs: the kernel census of a supervisor's
// lifetimes, the public listener and its holder, the pending answer, and the classification of a row's containment,
// invocation, launch attempts and versions.
func TestCrashRowEvidence(t *testing.T) {
	const port = uint16(0x1F90)
	guardian := krkLife{PID: 10, Birth: "boot/100"}
	tree := map[int]krkProcStat{
		1:  {PPID: 0, State: "S", Birth: "boot/1"},
		10: {PPID: 1, State: "S", Birth: "boot/100"},
		11: {PPID: 10, State: "S", Birth: "boot/110"},
	}
	settled := maps.Clone(tree)
	settled[12] = krkProcStat{PPID: 10, State: "S", Birth: "boot/120"}
	settled[13] = krkProcStat{PPID: 12, State: "S", Birth: "boot/130"}
	settled[14] = krkProcStat{PPID: 1, State: "S", Birth: "boot/140"}
	undelivered := []byte(`{"type":"error","error":{"type":"api_error","message":"` + krkUndeliveredMessage + `"}}`)
	lost := []byte(`{"type":"error","error":{"type":"api_error","message":"model-gateway lost the shim worker connection after this request reached the model; that answer cannot be recovered, and retrying automatically would pay for a second inference, so send it again yourself if you still want one"}}`)
	record := krkRecord{Present: true, Raw: []byte(`{"pid":10,"generation":"g","startToken":"boot/100"}`), PID: 10, Generation: "g", StartToken: "boot/100"}
	pending := func(edit func(s *krkSample)) krkSample {
		s := krkSample{
			Listening: true, Inode: "500", InodeAfter: "500", Holder: guardian, HolderAfter: guardian,
			Health: krkHealth{Status: http.StatusServiceUnavailable, Body: undelivered},
			Record: record, RecordAfter: record, Before: "boot/100", After: "boot/100",
		}
		if edit != nil {
			edit(&s)
		}
		return s
	}
	exit := func(code int) *int { return &code }
	tests := map[string]struct {
		check func() error
		want  string
	}{
		"error: root is mandatory: a census without its authenticated root is an error, never an empty owner set": {
			check: func() error {
				lives, err := krkCensus(&krkFixedProc{snaps: []map[int]krkProcStat{{1: tree[1], 11: tree[11]}}}, guardian)
				if err == nil && len(lives) == 0 {
					return errors.New("an empty owner set")
				}
				return err
			},
			want: "is not in the snapshot",
		},
		"success: transient snapshot retries until two equal closures name every sibling subtree": {
			check: func() error {
				lives, err := krkCensus(&krkFixedProc{snaps: []map[int]krkProcStat{tree, settled, settled}}, guardian)
				if err != nil {
					return err
				}
				want := map[int]string{10: "boot/100", 11: "boot/110", 12: "boot/120", 13: "boot/130"}
				if diff := gocmp.Diff(want, lives); diff != "" {
					return fmt.Errorf("census (-want +got):\n%s", diff)
				}
				return nil
			},
		},
		"error: read error is unknown: an unreadable lifetime is never taken for a stopped one": {
			check: func() error {
				fsys := &krkFixedProc{snaps: []map[int]krkProcStat{tree}, statErr: map[int]error{11: fs.ErrPermission}}
				if state, _ := krkLifeOf(fsys, krkLife{PID: 11, Birth: "boot/110"}); state != krkUnknown {
					return fmt.Errorf("an unreadable lifetime is %s, want %s", state, krkUnknown)
				}
				_, err := krkLiveOf(fsys, map[int]string{11: "boot/110"})
				return err
			},
			want: "is unknown",
		},
		"success: reused token is gone, as are a missing and a zombie process": {
			check: func() error {
				fsys := &krkFixedProc{snaps: []map[int]krkProcStat{{11: {PPID: 10, State: "S", Birth: "boot/999"}, 12: {PPID: 10, State: "Z", Birth: "boot/120"}}}}
				var errs []error
				for _, life := range []krkLife{{11, "boot/110"}, {12, "boot/120"}, {13, "boot/130"}} {
					if state, err := krkLifeOf(fsys, life); state != krkGone || err != nil {
						errs = append(errs, fmt.Errorf("%s is %s (%s), want %s", life, state, krkErrText(err), krkGone))
					}
				}
				return errors.Join(errs...)
			},
		},
		"error: fd must belong to guardian: a descendant holding the exact IPv4 listener does not prove the owner": {
			check: func() error {
				tables := map[string][]byte{
					"tcp":  []byte("  sl  local_address rem_address   st\n" + krkListenLine(fmt.Sprintf("0100007F:%04X", port), "500") + "\n" + krkListenLine(fmt.Sprintf("0100007F:%04X", port+1), "501") + "\n"),
					"tcp6": []byte("  sl  local_address rem_address   st\n" + krkListenLine(fmt.Sprintf("00000000000000000000000000000000:%04X", port), "600") + "\n"),
				}
				inode, err := krkPublicListener(tables, port)
				if err != nil || inode != "500" {
					return fmt.Errorf("public listener %q (%s), want the one IPv4 127.0.0.1 listener 500", inode, krkErrText(err))
				}
				fsys := &krkFixedProc{snaps: []map[int]krkProcStat{tree}, fds: map[int][]string{10: {"pipe:[1]"}, 11: {"socket:[500]"}}}
				if err := krkGuardianHolds(fsys, guardian, inode); err != nil {
					return err
				}
				return errors.New("the guardian was accepted although only its descendant holds the listener")
			},
			want: "is not a descriptor of the guardian",
		},
		"error: sibling holder must retain lifetime: the same process number with another start token is another holder": {
			check: func() error { return krkSameHolder(guardian, krkLife{PID: 10, Birth: "boot/101"}) },
			want:  "not by the retained holder",
		},
		"success: pending accepts the retryable 503 of an undelivered request from the authenticated owner": {
			check: func() error { return pending(nil).pending("g") },
		},
		"error: pending rejects a transport error, even with the whole body read": {
			check: func() error { return pending(func(s *krkSample) { s.Health.Err = io.ErrUnexpectedEOF }).pending("g") },
			want:  "the exchange did not complete",
		},
		"error: pending rejects a malformed body": {
			check: func() error {
				return pending(func(s *krkSample) { s.Health.Body = []byte(`{"type":"error"`) }).pending("g")
			},
			want: "malformed body",
		},
		"error: pending rejects a wrong status": {
			check: func() error {
				return pending(func(s *krkSample) { s.Health.Status = http.StatusInternalServerError }).pending("g")
			},
			want: "want the retryable 503",
		},
		"error: pending rejects the lost-response body": {
			check: func() error { return pending(func(s *krkSample) { s.Health.Body = lost }).pending("g") },
			want:  "not the undelivered-request error",
		},
		"error: pending rejects a changed owner across the exchange": {
			check: func() error {
				return pending(func(s *krkSample) {
					s.RecordAfter.Raw = []byte(`{"pid":12,"generation":"g","startToken":"boot/120"}`)
				}).pending("g")
			},
			want: "changed owner",
		},
		"error: changed owner: the original owner still runs beside its replacement": {
			check: func() error {
				fsys := &krkFixedProc{snaps: []map[int]krkProcStat{settled}}
				return krkReplacementVerdict(fsys, map[int]string{14: "boot/140"}, guardian)
			},
			want: "still run beside the replacement",
		},
		"error: containment not entered": {
			check: func() error {
				return krkContainmentVerdict(false, gatewaytest.ContainmentReport{}, errors.New("set up the subreaper"))
			},
			want: "containment not entered",
		},
		"error: timed observation has no verdict": {
			check: func() error {
				return krkObservationVerdict(gatewaytest.RealObservation{Admitted: true, Exited: true, ExitCode: exit(1), TimedOut: true}, nil)
			},
			want: "timed observation",
		},
		"error: expected attempt missing": {
			check: func() error { return krkAttemptVerdict([]krkLaunch{{PID: 41}}, 42, 1) },
			want:  "expected attempt missing",
		},
		"success: one version on both sides of a row": {
			check: func() error {
				return krkVersionVerdict("0.57.0", "0.57.0", gatewaytest.RealObservation{Admitted: true, Exited: true, ExitCode: exit(0), Stdout: []byte("0.57.0\n")}, nil)
			},
		},
		"error: crash version differs from the admitted version of the shipped binary": {
			check: func() error {
				return krkVersionVerdict("0.57.0", "0.57.0", gatewaytest.RealObservation{Admitted: true, Exited: true, ExitCode: exit(0), Stdout: []byte("0.57.1\n")}, nil)
			},
			want: "crash version differs",
		},
		"success: held links share one file exactly when both images are equal": {
			check: func() error {
				one, other := krkFileID{Dev: 1, Ino: 7}, krkFileID{Dev: 1, Ino: 8}
				return errors.Join(krkHeldTopology(true, true, one, one), krkHeldTopology(false, false, one, one), krkHeldTopology(true, false, one, other))
			},
		},
		"error: a follower replaced with equal bytes is not shared": {
			check: func() error { return krkHeldTopology(true, true, krkFileID{Dev: 1, Ino: 7}, krkFileID{Dev: 1, Ino: 8}) },
			want:  "share one file: false, want true",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if err := krkWantErr(tt.check(), tt.want); err != nil {
				t.Error(err)
			}
		})
	}
}

// TestCrashRowGrammar pins the journal grammar the rows check, on decoded journals that no InspectJournal preceded: a
// start or stop intent and its result carry the transaction's generation and every other line carries none, and a
// start intent the rerun itself wrote carries a new generation in the canonical spelling of a lowercase version 4 UUID.
func TestCrashRowGrammar(t *testing.T) {
	const gen = "0f8fad5b-d9cb-469f-a165-70867728950e"
	plan := krkPlan{mode: "start"}
	plan.step("settings", 5, "settings-5", "settings")
	plan.step("start", 0, "start", "start")
	plan.step("commit", 0, "commit", "commit")
	journal := func(gens ...string) krkJournal {
		var j krkJournal
		for i, e := range plan.events {
			ev := krkEvent{Seq: uint64(i + 1), Action: e.Action, Op: e.Op, Item: e.Item}
			if gens[i] != "-" {
				ev.Generation = &gens[i]
			}
			j.Events = append(j.Events, ev)
		}
		return j
	}
	written := func(g string) krkJournal { return journal("-", "-", g, g, "-", "-") }
	tests := map[string]struct {
		check func() error
		want  string
	}{
		"success: a start intent and its result carry the generation and every other line none": {
			check: func() error { return krkGenerations(journal("-", "-", gen, gen, "-", "-"), plan.events, gen) },
		},
		"error: a file intent that carries a generation is refused": {
			check: func() error { return krkGenerations(journal(gen, "-", gen, gen, "-", "-"), plan.events, gen) },
			want:  "want none",
		},
		"error: a commit result that carries a generation is refused": {
			check: func() error { return krkGenerations(journal("-", "-", gen, gen, "-", gen), plan.events, gen) },
			want:  "want none",
		},
		"error: a start intent without a generation is refused": {
			check: func() error { return krkGenerations(journal("-", "-", "-", gen, "-", "-"), plan.events, gen) },
			want:  "carries generation none",
		},
		"error: a start result of another generation is refused": {
			check: func() error {
				return krkGenerations(journal("-", "-", gen, "1f8fad5b-d9cb-469f-a165-70867728950e", "-", "-"), plan.events, gen)
			},
			want: "want \"" + gen + "\"",
		},
		"success: a durable start intent keeps the journaled generation": {
			check: func() error {
				got, err := krkTransactionGeneration(plan, plan.startIntent()+1, written(gen), krkJournal{})
				if err == nil && got != gen {
					err = fmt.Errorf("generation %q, want the journaled %q", got, gen)
				}
				return err
			},
		},
		"success: a start intent the rerun wrote carries a new canonical generation": {
			check: func() error {
				_, err := krkTransactionGeneration(plan, 0, krkJournal{}, written(gen))
				return err
			},
		},
		"error: a noncanonical start generation is refused": {
			check: func() error {
				_, err := krkTransactionGeneration(plan, 0, krkJournal{}, written(strings.ToUpper(gen)))
				return err
			},
			want: "want a new canonical generation",
		},
		"error: a start generation of another UUID version is refused": {
			check: func() error {
				_, err := krkTransactionGeneration(plan, 0, krkJournal{}, written("0f8fad5b-d9cb-169f-a165-70867728950e"))
				return err
			},
			want: "want a new canonical generation",
		},
		"error: a start generation with other variant bits is refused": {
			check: func() error {
				_, err := krkTransactionGeneration(plan, 0, krkJournal{}, written("0f8fad5b-d9cb-469f-c165-70867728950e"))
				return err
			},
			want: "want a new canonical generation",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if err := krkWantErr(tt.check(), tt.want); err != nil {
				t.Error(err)
			}
		})
	}
}

// TestCrashRowFenceRelease pins the teardown order of a start fence held for a pending owner, on a real fence and an
// in-process blocked start: the containment end comes first and cancels the blocked start, the owner is proven gone,
// and only then is the fence released, which a fresh acquisition then proves. An unproven end, an owner not proven
// gone and a failed release keep or report the fence; no process is started.
func TestCrashRowFenceRelease(t *testing.T) {
	tests := map[string]struct {
		proven     bool
		ownerErr   error
		releaseErr error
		wantOrder  []string
		wantErr    string
		released   bool
	}{
		"success: the fence is released only after the end canceled the blocked start and the owner is gone": {
			proven: true, wantOrder: []string{"end", "owner", "release"}, released: true,
		},
		"error: an unproven containment end keeps the fence held": {
			wantOrder: []string{"end"}, wantErr: "the containment end is unproven",
		},
		"error: an owner not proven gone keeps the fence held": {
			proven: true, ownerErr: errors.New("the pending owner's lifetimes still run"), wantOrder: []string{"end", "owner"}, wantErr: "the pending owner is not proven gone",
		},
		"error: a failed release is reported": {
			proven: true, releaseErr: errors.New("unlock refused"), wantOrder: []string{"end", "owner", "release"}, wantErr: "unlock refused",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			fence, err := lifecycle.NewStartFence(dir)
			if err != nil {
				t.Fatal(err)
			}
			acquire := func(bound time.Duration) (func() error, error) {
				ctx, cancel := context.WithTimeout(t.Context(), bound)
				defer cancel()
				return fence.Acquire(ctx)
			}
			release, err := acquire(5 * time.Second)
			if err != nil {
				t.Fatalf("hold the fence: %v", err)
			}
			t.Cleanup(func() { _ = release() })
			// The owner's worker start waits on the fence until its own context ends.
			startCtx, cancelStart := context.WithCancel(t.Context())
			defer cancelStart()
			blocked := make(chan error, 1)
			go func() {
				r, err := fence.Acquire(startCtx)
				if err == nil {
					err = errors.Join(errors.New("the blocked start took the fence"), r())
				}
				blocked <- err
			}()
			var order []string
			end := func() (gatewaytest.ContainmentReport, error) {
				order = append(order, "end")
				cancelStart()
				if err := <-blocked; !errors.Is(err, context.Canceled) {
					return gatewaytest.ContainmentReport{}, fmt.Errorf("the blocked start ended with %w, want its cancellation", err)
				}
				return gatewaytest.ContainmentReport{Proven: tt.proven}, nil
			}
			ownerGone := func() error {
				order = append(order, "owner")
				return tt.ownerErr
			}
			rel := func() error {
				order = append(order, "release")
				if tt.releaseErr != nil {
					return tt.releaseErr
				}
				return release()
			}
			if err := krkWantErr(krkFenceTeardown(end, ownerGone, rel), tt.wantErr); err != nil {
				t.Error(err)
			}
			if diff := gocmp.Diff(tt.wantOrder, order); diff != "" {
				t.Errorf("teardown order (-want +got):\n%s", diff)
			}
			again, err := acquire(time.Second)
			switch {
			case tt.released && err != nil:
				t.Errorf("the fence cannot be taken again after its release: %v", err)
			case !tt.released && err == nil:
				t.Errorf("the fence was released although the teardown had to keep it")
			}
			if err == nil {
				if err := again(); err != nil {
					t.Errorf("release the fresh acquisition: %v", err)
				}
			}
		})
	}
}

// ---- restore sidecars and staged blobs ----------------------------------------------------------------------------

// krkOpened is one file opened without following a link: its bytes and the identity of the opened file.
type krkOpened struct {
	Data []byte
	Perm fs.FileMode
	ID   krkFullID
}

// krkOpenPrivate opens path without following a link, requires the opened file to be a regular file of mode perm, and
// reads its bytes from that same descriptor, so that every observation belongs to one file.
func krkOpenPrivate(path string, perm fs.FileMode) (krkOpened, error) {
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC|syscall.O_NONBLOCK, 0)
	if errors.Is(err, syscall.ELOOP) {
		return krkOpened{}, fmt.Errorf("%s is a symbolic link, want a regular file", path)
	}
	if err != nil {
		return krkOpened{}, &fs.PathError{Op: "open", Path: path, Err: err}
	}
	f := os.NewFile(uintptr(fd), path)
	defer func() { _ = f.Close() }()
	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		return krkOpened{}, &fs.PathError{Op: "fstat", Path: path, Err: err}
	}
	if st.Mode&syscall.S_IFMT != syscall.S_IFREG {
		return krkOpened{}, fmt.Errorf("%s is of type %#o, want a regular file", path, st.Mode&syscall.S_IFMT)
	}
	got := fs.FileMode(st.Mode & 0o7777)
	if got != perm {
		return krkOpened{}, fmt.Errorf("%s has mode %#o, want %#o", path, got, perm)
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return krkOpened{}, err
	}
	return krkOpened{Data: data, Perm: got, ID: krkFullID{Dev: uint64(st.Dev), Ino: st.Ino, Mtime: st.Mtim.Nano(), Ctime: st.Ctim.Nano()}}, nil
}

// krkPlantedResult checks the durable result line of a planted decision: its own operation, item and sequence, and
// its pre and post digests against the planted image's digest and the independently verified output's digest.
func krkPlantedResult(ev krkEvent, op string, item, seq uint64, pre, post string) error {
	switch {
	case ev.Action != "done" || ev.Op != op || ev.Item != item || ev.Seq != seq:
		return fmt.Errorf("result line %d %s/%s/%d, want done/%s/%d at %d", ev.Seq, ev.Action, ev.Op, ev.Item, op, item, seq)
	case ev.Pre == nil || *ev.Pre != pre:
		return fmt.Errorf("result line %d pre %v, want the planted image %.12s", ev.Seq, krkGenText(ev.Pre), pre)
	case ev.Post == nil || *ev.Post != post:
		return fmt.Errorf("result line %d post %v, want the verified output %.12s", ev.Seq, krkGenText(ev.Post), post)
	}
	return nil
}

// TestCrashRowStagedEvidence pins the opener every sidecar and staged blob observation goes through, and the matcher
// of a planted decision's durable result, on files and lines made here: a link, another type or another mode is refused
// before any byte is read, and the result line must carry its own operation and the planted and verified digests.
func TestCrashRowStagedEvidence(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, data []byte, perm fs.FileMode) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, data, perm); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, perm); err != nil {
			t.Fatal(err)
		}
		return p
	}
	private := write("private", []byte("payload"), 0o600)
	open := write("open", []byte("payload"), 0o644)
	link := filepath.Join(dir, "link")
	if err := os.Symlink("private", link); err != nil {
		t.Fatal(err)
	}
	sub := filepath.Join(dir, "sub")
	if err := os.Mkdir(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	planted, verified := krkDigest([]byte("planted")), krkDigest([]byte("verified"))
	line := func(op, pre, post string) krkEvent {
		return krkEvent{Seq: 37, Action: "done", Op: op, Item: 5, Pre: &pre, Post: &post}
	}
	tests := map[string]struct {
		check func() error
		want  string
	}{
		"success: a private regular file is read from the descriptor that was checked": {
			check: func() error {
				got, err := krkOpenPrivate(private, 0o600)
				if err == nil && string(got.Data) != "payload" {
					err = fmt.Errorf("read %q", got.Data)
				}
				return err
			},
		},
		"error: a sidecar or blob that is a symbolic link is refused": {
			check: func() error { _, err := krkOpenPrivate(link, 0o600); return err },
			want:  "is a symbolic link",
		},
		"error: a sidecar or blob of another mode is refused": {
			check: func() error { _, err := krkOpenPrivate(open, 0o600); return err },
			want:  "want 0600",
		},
		"error: a sidecar or blob that is not a regular file is refused": {
			check: func() error { _, err := krkOpenPrivate(sub, 0o700); return err },
			want:  "want a regular file",
		},
		"success: a planted result names the planted and the verified digests": {
			check: func() error {
				return krkPlantedResult(line("preserved", planted, verified), "preserved", 5, 37, planted, verified)
			},
		},
		"error: a planted result with another pre digest is refused": {
			check: func() error {
				return krkPlantedResult(line("preserved", verified, verified), "preserved", 5, 37, planted, verified)
			},
			want: "want the planted image",
		},
		"error: a planted result with another post digest is refused": {
			check: func() error {
				return krkPlantedResult(line("preserved", planted, planted), "preserved", 5, 37, planted, verified)
			},
			want: "want the verified output",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if err := krkWantErr(tt.check(), tt.want); err != nil {
				t.Error(err)
			}
		})
	}
}

// krkRecordTB records the failure a helper reports instead of ending the test, so that the routing of that failure
// can be checked.
type krkRecordTB struct {
	testing.TB
	msg string
}

func (r *krkRecordTB) Helper() {}

func (r *krkRecordTB) Fatalf(format string, args ...any) { r.msg = fmt.Sprintf(format, args...) }

// TestCrashRowObservation pins how the rows tell an unknown observation from an observed result, on fixed inputs: an
// unreadable descriptor table or a timed-out exchange is unknown, a missing socket or a refused connection is an
// answer; a frame that never came is a behavioural result only when the child is proved to have completed on its own;
// and the failures of reused helpers and missing stage inputs are fixture failures with no verdict.
func TestCrashRowObservation(t *testing.T) {
	guardian := krkLife{PID: 10, Birth: "boot/100"}
	tree := map[int]krkProcStat{10: {PPID: 1, State: "S", Birth: "boot/100"}}
	env := map[string]string{"REHEARSAL_STAGE": "/s", "REHEARSAL_EVIDENCE": "/e", "REHEARSAL_UNIT": "u", "REHEARSAL_NODE": "/n"}
	lookup := func(env map[string]string) func(string) (string, bool) {
		return func(k string) (string, bool) { v, ok := env[k]; return v, ok }
	}
	present := func(string) error { return nil }
	tests := map[string]struct {
		check func() error
		want  string
	}{
		"error: an unreadable guardian descriptor table is unknown, not a wrong holder": {
			check: func() error {
				fsys := &krkFixedProc{snaps: []map[int]krkProcStat{tree}, fdErr: map[int]error{10: fs.ErrPermission}}
				err := krkGuardianHolds(fsys, guardian, "500")
				if err != nil && !errors.Is(err, errKrkUnknown) {
					return fmt.Errorf("classified as an observed holder: %w", err)
				}
				return err
			},
			want: "observation unknown",
		},
		"error: a guardian that does not hold the socket is an observed wrong holder, not unknown": {
			check: func() error {
				fsys := &krkFixedProc{snaps: []map[int]krkProcStat{tree}, fds: map[int][]string{10: {"pipe:[1]"}}}
				err := krkGuardianHolds(fsys, guardian, "500")
				if errors.Is(err, errKrkUnknown) {
					return fmt.Errorf("classified as unknown: %w", err)
				}
				return err
			},
			want: "is not a descriptor of the guardian",
		},
		"success: a canceled exchange is unknown": {
			check: func() error {
				if !krkExchangeUnknown(fmt.Errorf("get: %w", context.Canceled)) {
					return errors.New("a canceled exchange was taken for an answer")
				}
				return nil
			},
		},
		"success: an exchange past its socket deadline is unknown": {
			check: func() error {
				if !krkExchangeUnknown(fmt.Errorf("get: %w", os.ErrDeadlineExceeded)) {
					return errors.New("an exchange past its socket deadline was taken for an answer")
				}
				return nil
			},
		},
		"success: an exchange past its context deadline is unknown": {
			check: func() error {
				if !krkExchangeUnknown(fmt.Errorf("get: %w", context.DeadlineExceeded)) {
					return errors.New("an exchange past its context deadline was taken for an answer")
				}
				return nil
			},
		},
		"success: a refused connection is an answer": {
			check: func() error {
				if krkExchangeUnknown(&net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}) {
					return errors.New("a refused connection was taken for an unknown exchange")
				}
				return nil
			},
		},
		"error: a reused helper's fatal failure gives no verdict": {
			check: func() error {
				rec := &krkRecordTB{TB: t}
				krkFixtureTB{TB: rec}.Fatalf("published journals %q, want exactly one", []string{})
				return errors.New(rec.msg)
			},
			want: "published journals [], want exactly one; NO VERDICT",
		},
		"error: a missing stage variable is a fixture failure": {
			check: func() error {
				short := maps.Clone(env)
				delete(short, "REHEARSAL_NODE")
				return krkStagePrecheck(lookup(short), present, nil)
			},
			want: "REHEARSAL_NODE is not set",
		},
		"error: a missing stage file is a fixture failure": {
			check: func() error {
				return krkStagePrecheck(lookup(env), func(p string) error {
					if p == "/s/legacy" {
						return fs.ErrNotExist
					}
					return nil
				}, []string{"/s/claude-code-model-gateway", "/s/legacy"})
			},
			want: "stage input /s/legacy",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if err := krkWantErr(tt.check(), tt.want); err != nil {
				t.Error(err)
			}
		})
	}
}

// krkNoVerdict ends the row as a fixture failure: a broken arrangement, a calibration that did not hold, a containment
// that was not entered, an incomplete cleanup or a timed observation. Its text carries NO VERDICT, so the row is
// neither green nor red.
func krkNoVerdict(t testing.TB, format string, args ...any) {
	t.Helper()
	t.Fatalf("%s; NO VERDICT", fmt.Sprintf(format, args...))
}

// TestCrashRowRouting drives the rows' routing seam with injected observations and records which exit it takes and in
// which order it waits and cleans up: a forced unknown observation gives no verdict, a proved wrong one is a red, and
// a frame that never came is a red only after the bounded wait confirmed an ordinary completion of a scored child,
// never after an abort, a wrapped read error, a kill or an unconfirmed end. No process is started.
func TestCrashRowRouting(t *testing.T) {
	ended := gatewaytest.ErrMigrationCrashEnded
	exited := func(code int) gatewaytest.MigrationCrashResult {
		return gatewaytest.MigrationCrashResult{PID: 42, Status: syscall.WaitStatus(code << 8), StatusKnown: true}
	}
	killed := gatewaytest.MigrationCrashResult{PID: 42, Status: syscall.WaitStatus(syscall.SIGKILL), StatusKnown: true}
	tests := map[string]struct {
		route     func(t testing.TB, order *[]string)
		wantOrder []string
		want      string
		verdict   bool
	}{
		"error: a confirmed completion before the checkpoint is a red, waited for before any cleanup": {
			route: func(t testing.TB, order *[]string) {
				krkRouteMissingFrame(t, false, true, ended, nil, "start/prepared", krkStep(order, "wait", exited(1), nil), krkStep(order, "cleanup", killed, nil))
			},
			wantOrder: []string{"wait"}, want: "the command completed with exit 1 before start/prepared", verdict: true,
		},
		"error: a wrapped read error at end of pipe is no proof": {
			route: func(t testing.TB, order *[]string) {
				krkRouteMissingFrame(t, false, true, fmt.Errorf("%w: read: %w", ended, syscall.EIO), nil, "start/prepared", krkStep(order, "wait", exited(1), nil), krkStep(order, "cleanup", exited(1), nil))
			},
			wantOrder: []string{"cleanup"}, want: "NO VERDICT",
		},
		"error: an end whose wait reports a teardown failure gives no verdict after the wait": {
			route: func(t testing.TB, order *[]string) {
				krkRouteMissingFrame(t, false, true, ended, nil, "start/prepared", krkStep(order, "wait", exited(0), gatewaytest.ErrMigrationCrashTeardown), krkStep(order, "cleanup", killed, nil))
			},
			wantOrder: []string{"wait", "cleanup"}, want: "NO VERDICT",
		},
		"error: a killed end gives no verdict": {
			route: func(t testing.TB, order *[]string) {
				krkRouteMissingFrame(t, false, true, ended, nil, "start/prepared", krkStep(order, "wait", killed, nil), krkStep(order, "cleanup", killed, nil))
			},
			wantOrder: []string{"wait", "cleanup"}, want: "NO VERDICT",
		},
		"error: an arrangement's child that completed early gives no verdict": {
			route: func(t testing.TB, order *[]string) {
				krkRouteMissingFrame(t, true, true, ended, nil, "start/result-durable", krkStep(order, "wait", exited(0), nil), krkStep(order, "cleanup", killed, nil))
			},
			wantOrder: []string{"wait"}, want: "NO VERDICT",
		},
		"error: an arrangement's frame mismatch gives no verdict": {
			route:     func(t testing.TB, _ *[]string) { krkRouteMismatch(t, true, "checkpoint inventory mismatch at index 3") },
			wantOrder: nil, want: "NO VERDICT",
		},
		"error: a scored frame mismatch is a red": {
			route: func(t testing.TB, _ *[]string) {
				krkRouteMismatch(t, false, "checkpoint inventory mismatch at index 3")
			},
			wantOrder: nil, want: "checkpoint inventory mismatch at index 3", verdict: true,
		},
		"error: a forced unknown observation gives no verdict": {
			route: func(t testing.TB, _ *[]string) {
				krkRouteUnknown(t, krkSampleUnknown([]error{fmt.Errorf("%w: descriptors", errKrkUnknown)}, nil, nil), "the public port")
			},
			wantOrder: nil, want: "NO VERDICT",
		},
		"error: a recovery-state read that fails before the invoke gives no verdict": {
			route: func(t testing.TB, _ *[]string) {
				dir, reads := krkVanishingState(t)
				krkBeforeInvoke(t, func(t testing.TB) { krkStateInventory(t, dir, true, reads) })
			},
			wantOrder: nil, want: "guardian.pid.json: file does not exist; NO VERDICT",
		},
		"error: a recovery-state read that fails after the invoke is a red": {
			route: func(t testing.TB, _ *[]string) {
				dir, reads := krkVanishingState(t)
				krkStateInventory(t, dir, true, reads)
			},
			wantOrder: nil, want: "guardian.pid.json: file does not exist", verdict: true,
		},
		"error: a proved wrong sample is a red": {
			route: func(t testing.TB, _ *[]string) {
				if !krkRouteUnknown(t, krkSampleUnknown(nil, &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, []error{fs.ErrNotExist}), "the public port") {
					krkRouteProved(t, "pre-kill state", errors.New("the listening socket 500 is not a descriptor of the guardian"))
				}
			},
			wantOrder: nil, want: "pre-kill state: the listening socket 500", verdict: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			rec := &krkRecordTB{TB: t}
			var order []string
			tt.route(rec, &order)
			if diff := gocmp.Diff(tt.wantOrder, order); diff != "" {
				t.Errorf("wait and cleanup order (-want +got):\n%s", diff)
			}
			if !strings.Contains(rec.msg, tt.want) || strings.Contains(rec.msg, "NO VERDICT") == tt.verdict {
				t.Errorf("routed to %q, want a message holding %q with a verdict %t", rec.msg, tt.want, tt.verdict)
			}
		})
	}
}

// krkStep is an injected wait or cleanup that records its name and returns res and err.
func krkStep(order *[]string, name string, res gatewaytest.MigrationCrashResult, err error) func() (gatewaytest.MigrationCrashResult, error) {
	return func() (gatewaytest.MigrationCrashResult, error) {
		*order = append(*order, name)
		return res, err
	}
}

// krkFrameSource is the part of a held crash child the hold reads; *gatewaytest.MigrationCrashChild is one.
type krkFrameSource interface {
	Next(ctx context.Context, wait time.Duration) (gatewaytest.MigrationCrashFrame, error)
	Ack() error
	Abort() (gatewaytest.MigrationCrashResult, error)
	Reap(ctx context.Context) (gatewaytest.MigrationCrashResult, error)
}

// krkHoldRouted acknowledges frames up to checkpoint k of p and holds it, routing every frame that differs or never
// came through the routing seam (arrangement selects the arrangement's routing). seen is called at every checkpoint
// before it is acknowledged. frameWait bounds each frame and reapWait the wait for a child whose pipe ended; the rows
// pass krkFrameWait and krkReapBound and hold every crash child through it.
func krkHoldRouted(t testing.TB, ctx context.Context, child krkFrameSource, p krkPlan, k int, seen func(i int), arrangement bool, frameWait, reapWait time.Duration) {
	t.Helper()
	for i := 0; i <= k; i++ {
		want := p.cps[i]
		f, err := child.Next(ctx, frameWait)
		if err != nil {
			reached := "none"
			if i > 0 {
				reached = p.cps[i-1].Label + "/" + p.cps[i-1].Frame.Phase
			}
			wait := func() (gatewaytest.MigrationCrashResult, error) {
				reapCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reapWait)
				defer cancel()
				return child.Reap(reapCtx)
			}
			krkRouteMissingFrame(t, arrangement, i > 0, err, ctx.Err(), fmt.Sprintf("checkpoint %d (%s); last checkpoint reached: %s", i, want.Frame, reached), wait, child.Abort)
			return
		}
		if f != want.Frame {
			res, _ := child.Abort()
			krkRouteMismatch(t, arrangement, fmt.Sprintf("checkpoint inventory mismatch at index %d: got %s, want %s (op=%s item=%d phase=%s seq=%d)\nstderr:\n%s", i, f, want.Frame, want.Frame.Op, want.Frame.Item, want.Frame.Phase, want.Frame.Seq, res.Stderr))
			return
		}
		if seen != nil {
			seen(i)
		}
		if i < k {
			if err := child.Ack(); err != nil {
				krkNoVerdict(t, "fixture failure: acknowledge %s: %v", f, err)
			}
		}
	}
}

// krkPortProbe is what one observation of the public port reads; the rows read the kernel and the fixture's health
// probe (krkKernelPort), the direct tests fixed answers.
type krkPortProbe interface {
	Record() krkRecord
	Token(pid int) (string, error)
	Listening() (bool, error)
	Holder(rec krkRecord) (krkLife, string, error)
	Health(bound time.Duration) krkHealth
}

// krkObservePort is one observation of the public port: the record, the kernel identity of its process and the
// listener's holder, read before and after one health exchange bounded by bound. An unknown part of it (an unreadable
// holder or identity, an exchange that reached its bound or was canceled) gives the row no verdict through the routing
// seam; the sample it returns is a proved observation the row may score.
func krkObservePort(t testing.TB, probe krkPortProbe, bound time.Duration) krkSample {
	t.Helper()
	s := krkSample{Record: probe.Record()}
	if s.Record.PID > 1 {
		s.Before, s.BeforeErr = probe.Token(s.Record.PID)
	}
	listening, err := probe.Listening()
	if err != nil {
		krkNoVerdict(t, "fixture failure: read the kernel listen tables: %v", err)
		return s
	}
	s.Listening = listening
	var holder []error
	if listening {
		var err error
		s.Holder, s.Inode, err = probe.Holder(s.Record)
		holder = append(holder, err)
		s.Health = probe.Health(bound)
		s.RecordAfter = probe.Record()
		s.HolderAfter, s.InodeAfter, err = probe.Holder(s.RecordAfter)
		holder = append(holder, err)
	}
	if s.Record.PID > 1 {
		s.After, s.AfterE = probe.Token(s.Record.PID)
	}
	krkRouteUnknown(t, krkSampleUnknown(holder, s.Health.Err, []error{s.BeforeErr, s.AfterE}), "the public port "+s.String())
	return s
}

// krkFakeChild is a crash child of fixed answers that records the calls the hold makes. With gate set its Reap is
// gated: it closes reaping, then returns what gate delivers; a context that ends first aborts the child and returns
// the deadline error, as the harness's Reap does; late bounds a gate that never opens, after which Reap returns reap as
// if the child had completed late.
type krkFakeChild struct {
	next    []error
	order   []string
	reap    gatewaytest.MigrationCrashResult
	reaping chan struct{}
	gate    chan gatewaytest.MigrationCrashResult
	late    time.Duration
}

func (c *krkFakeChild) Next(context.Context, time.Duration) (gatewaytest.MigrationCrashFrame, error) {
	c.order = append(c.order, "next")
	err := c.next[0]
	c.next = c.next[1:]
	return gatewaytest.MigrationCrashFrame{}, err
}

func (c *krkFakeChild) Ack() error { c.order = append(c.order, "ack"); return nil }

func (c *krkFakeChild) Abort() (gatewaytest.MigrationCrashResult, error) {
	c.order = append(c.order, "abort")
	return gatewaytest.MigrationCrashResult{PID: 42, Status: syscall.WaitStatus(syscall.SIGKILL), StatusKnown: true}, nil
}

func (c *krkFakeChild) Reap(ctx context.Context) (gatewaytest.MigrationCrashResult, error) {
	c.order = append(c.order, "reap")
	if c.gate == nil {
		return c.reap, nil
	}
	close(c.reaping)
	expired := func() (gatewaytest.MigrationCrashResult, error) {
		res, err := c.Abort()
		return res, errors.Join(fmt.Errorf("%w: child %d did not exit: %w", gatewaytest.ErrMigrationCrashDeadline, res.PID, ctx.Err()), err)
	}
	if ctx.Err() != nil {
		return expired()
	}
	late := time.NewTimer(c.late)
	defer late.Stop()
	select {
	case res := <-c.gate:
		return res, nil
	case <-ctx.Done():
		return expired()
	case <-late.C:
		return c.reap, nil
	}
}

// krkGatedHold runs the actual hold of checkpoint 0 of p on the gated fake child c in a goroutine and joins it on every
// path. Once the hold waits in Reap it must still be waiting; the gate then delivers res, or, with res nil, stays shut,
// so that only the hold's own reap bound reapWait can end the wait. It returns the calls the hold made.
func krkGatedHold(t testing.TB, ctx context.Context, c *krkFakeChild, p krkPlan, res *gatewaytest.MigrationCrashResult, reapWait time.Duration) []string {
	done := make(chan struct{})
	go func() {
		defer close(done)
		krkHoldRouted(t, ctx, c, p, 0, nil, false, time.Second, reapWait)
	}()
	select {
	case <-c.reaping:
	case <-done:
	}
	if res != nil {
		select {
		case c.gate <- *res:
		case <-done:
			t.Errorf("the hold returned before the wait it began delivered the child's status")
		}
	}
	<-done
	return c.order
}

// krkFakePort is a public port of fixed answers.
type krkFakePort struct {
	rec       krkRecord
	holder    krkLife
	holderErr error
	health    krkHealth
}

func (p krkFakePort) Record() krkRecord                         { return p.rec }
func (p krkFakePort) Token(int) (string, error)                 { return p.rec.StartToken, nil }
func (p krkFakePort) Listening() (bool, error)                  { return true, nil }
func (p krkFakePort) Holder(krkRecord) (krkLife, string, error) { return p.holder, "500", p.holderErr }
func (p krkFakePort) Health(time.Duration) krkHealth            { return p.health }

// TestCrashRowWiring drives the very functions the rows hold, observe and score through (krkHoldRouted, krkObservePort,
// krkScorePreKill) with a fake child and a fake port, and records which exit they take. The hold waits for a child
// whose pipe ended before any abort and scores the status that wait returns only for an entered child; a child with
// neither a frame nor the entry line, an end that won against a canceled context, a wait without a known status, a
// wait that outlives the reap bound and a frame deadline take no verdict; a forced unknown holder gives no verdict,
// and a proved wrong holder is a red of the row. The gated cases run the hold in a goroutine they join.
func TestCrashRowWiring(t *testing.T) {
	plan := krkPlan{mode: "start"}
	plan.step("settings", 5, "settings-5", "settings")
	rec := krkRecord{Present: true, Raw: []byte(`{"pid":10}`), PID: 10, Generation: "g", StartToken: "boot/100"}
	guardian := krkLife{PID: 10, Birth: "boot/100"}
	ready := krkHealth{Status: http.StatusOK, OK: new(true), Generation: "g", PID: 10}
	ended := gatewaytest.ErrMigrationCrashEnded
	entry := []byte("fixture preamble\n" + krkEntryLine + "\nmigrate output\n")
	exited := func(code int, stderr []byte) gatewaytest.MigrationCrashResult {
		return gatewaytest.MigrationCrashResult{PID: 42, Status: syscall.WaitStatus(code << 8), StatusKnown: true, Stderr: stderr}
	}
	gated := func(late gatewaytest.MigrationCrashResult) *krkFakeChild {
		return &krkFakeChild{next: []error{ended}, reap: late, reaping: make(chan struct{}), gate: make(chan gatewaytest.MigrationCrashResult), late: 5 * time.Second}
	}
	tests := map[string]struct {
		run       func(t testing.TB) []string
		wantOrder []string
		want      string
		verdict   bool
	}{
		"error: the hold waits for an entered child whose pipe ended, before any abort, and scores the status its wait returns": {
			run: func(t testing.TB) []string {
				res := exited(3, entry)
				return krkGatedHold(t, t.Context(), gated(exited(0, entry)), plan, &res, 5*time.Second)
			},
			wantOrder: []string{"next", "reap"}, want: "the command completed with exit 3 before checkpoint 0", verdict: true,
		},
		"error: a child that ended before its first frame without the entry line gives no verdict": {
			run: func(t testing.TB) []string {
				c := &krkFakeChild{next: []error{ended}, reap: exited(1, []byte("gateway fixture helper: chdir: permission denied\n"))}
				krkHoldRouted(t, t.Context(), c, plan, 0, nil, false, time.Second, time.Second)
				return c.order
			},
			wantOrder: []string{"next", "reap"}, want: "the command is not proved entered",
		},
		"error: an end of pipe that won against a canceled context gives no verdict": {
			run: func(t testing.TB) []string {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				c := &krkFakeChild{next: []error{ended}, reap: exited(1, entry)}
				krkHoldRouted(t, ctx, c, plan, 0, nil, false, time.Second, time.Second)
				return c.order
			},
			wantOrder: []string{"next", "abort"}, want: "the end is unknown",
		},
		"error: an end whose wait returns no known status gives no verdict": {
			run: func(t testing.TB) []string {
				res := exited(1, entry)
				res.StatusKnown = false
				return krkGatedHold(t, t.Context(), gated(exited(0, entry)), plan, &res, 5*time.Second)
			},
			wantOrder: []string{"next", "reap", "abort"}, want: "is not a confirmed completion",
		},
		"error: a wait that outlives the reap bound gives no verdict": {
			run: func(t testing.TB) []string {
				return krkGatedHold(t, t.Context(), gated(exited(1, entry)), plan, nil, 50*time.Millisecond)
			},
			wantOrder: []string{"next", "reap", "abort", "abort"}, want: "is not a confirmed completion",
		},
		"error: the hold gives a frame deadline cleanup and no verdict": {
			run: func(t testing.TB) []string {
				c := &krkFakeChild{next: []error{gatewaytest.ErrMigrationCrashDeadline}}
				krkHoldRouted(t, t.Context(), c, plan, 0, nil, false, time.Second, time.Second)
				return c.order
			},
			wantOrder: []string{"next", "abort"}, want: "NO VERDICT",
		},
		"error: a forced unknown holder gives the observation no verdict": {
			run: func(t testing.TB) []string {
				krkObservePort(t, krkFakePort{rec: rec, holderErr: fmt.Errorf("%w: descriptors", errKrkUnknown), health: ready}, time.Second)
				return nil
			},
			want: "NO VERDICT",
		},
		"error: a proved wrong holder is a red of the row": {
			run: func(t testing.TB) []string {
				krkScorePreKill(t, krkFakePort{rec: rec, health: ready}, "mode=start op=settings item=5 seq=3 phase=prepared", "g", true, false)
				return nil
			},
			want: "a ready supervisor of the journaled generation must serve: changed owner: the public listener is not held by the record's guardian", verdict: true,
		},
		"success: a proved ready guardian passes": {
			run: func(t testing.TB) []string {
				krkScorePreKill(t, krkFakePort{rec: rec, holder: guardian, health: ready}, "mode=start op=settings item=5 seq=3 phase=prepared", "g", true, false)
				return nil
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			rec := &krkRecordTB{TB: t}
			order := tt.run(rec)
			if diff := gocmp.Diff(tt.wantOrder, order); diff != "" {
				t.Errorf("calls on the child (-want +got):\n%s", diff)
			}
			switch {
			case tt.want == "" && rec.msg != "":
				t.Errorf("routed to %q, want no exit", rec.msg)
			case tt.want != "" && (!strings.Contains(rec.msg, tt.want) || strings.Contains(rec.msg, "NO VERDICT") == tt.verdict):
				t.Errorf("routed to %q, want a message holding %q with a verdict %t", rec.msg, tt.want, tt.verdict)
			}
		})
	}
}

// krkHealthBound bounds one ordinary health exchange; krkPendingBound bounds the exchange that must see a pending
// supervisor's answer, which the relay gives only after its whole delivery schedule (a first attempt and eighty more,
// 50 ms apart) found no worker.
const (
	krkHealthBound  = 3 * time.Second
	krkPendingBound = 8 * time.Second
)

// krkScorePreKill is the row's scored observation of the public port at the held checkpoint at: it observes through
// probe (krkObservePort) and requires what the checkpoint leaves running. With live and pending, an authenticated, not
// ready supervisor of gen must hold the port, answered within krkPendingBound; with live alone, a ready supervisor of
// gen must serve; otherwise nothing may serve. An unknown observation gives no verdict, a proved wrong one is a red.
// The rows and the direct wiring tests score through this one function.
func krkScorePreKill(t testing.TB, probe krkPortProbe, at, gen string, live, pending bool) krkSample {
	t.Helper()
	bound := krkHealthBound
	if pending && live {
		bound = krkPendingBound
	}
	sample := krkObservePort(t, probe, bound)
	switch {
	case pending && live:
		if err := sample.pending(gen); err != nil {
			krkRouteProved(t, "pre-kill state at "+at, fmt.Errorf("an authenticated, not ready supervisor of the journaled generation must hold the port: %w", err))
		}
	case live:
		if err := sample.ready(gen); err != nil {
			krkRouteProved(t, "pre-kill state at "+at, fmt.Errorf("a ready supervisor of the journaled generation must serve: %w", err))
		}
	default:
		if err := sample.vacant(); err != nil {
			krkRouteProved(t, "pre-kill state at "+at, fmt.Errorf("nothing may serve: %w", err))
		}
	}
	return sample
}

// vacant proves that nothing serves: no listener on the public port in either listen table and no live process
// behind the record.
func (s krkSample) vacant() error {
	if s.Listening {
		return fmt.Errorf("the public port is listening: %s", s)
	}
	if s.Record.Present && s.Record.PID > 1 && s.BeforeErr == nil && s.Before == s.Record.StartToken {
		return fmt.Errorf("the recorded supervisor still runs: %s", s)
	}
	if s.BeforeErr != nil && !errors.Is(s.BeforeErr, fs.ErrNotExist) {
		return fmt.Errorf("the recorded supervisor's identity could not be read: %s", s)
	}
	return nil
}

// ready proves a ready supervisor of gen: its owner is proven, and the one answer is 200 with ok true, gen and the
// guardian's process number.
func (s krkSample) ready(gen string) error {
	if err := s.owner(gen); err != nil {
		return err
	}
	switch {
	case s.Health.Err != nil || s.Health.Status != http.StatusOK || s.Health.OK == nil || !*s.Health.OK:
		return fmt.Errorf("no ready answer: %s", s)
	case s.Health.Generation != gen || s.Health.PID != s.Record.PID:
		return fmt.Errorf("the ready answer names generation %q and process %d, not %q and %d: %s", s.Health.Generation, s.Health.PID, gen, s.Record.PID, s)
	}
	return nil
}
