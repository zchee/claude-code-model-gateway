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

//go:build linux || darwin

package ownership

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// The read-only reads keep the result types of the reads they stand in for, so that a caller can switch.
var (
	_ func(Authority, context.Context, string, uint16) (Owner, error) = Authority.ResolveReadOnly
	_ func(Store, context.Context, string) (procinfo.Record, error)   = Store.ReadAuthoritativeReadOnly
	_ func(Authority, context.Context, string, uint16) (Owner, error) = Authority.Resolve
	_ func(Store, context.Context, string) (procinfo.Record, error)   = Store.ReadAuthoritativeContext
	_ func(Authority, context.Context, string, procinfo.Record) error = Authority.StopExact
)

const (
	// roTName is the guardian record the rows read; roTTarget is the record a symbolic link at roTName points at.
	roTName   = "guardian"
	roTTarget = "target"
	// roTPort is the public port the guardian records and holds.
	roTPort uint16 = 18764
	// roTHolder is the recorded supervisor, roTOther a live process that no record names, and roTExited a process
	// number that no longer exists.
	roTHolder = 701
	roTOther  = 702
	roTExited = 703
	// roTExe is the gateway executable every gateway sample runs; roTNode is the Node executable of a Node gateway.
	roTExe  = "/opt/model-gateway/bin/model-gateway"
	roTNode = "/usr/bin/node"
	// roTThisInstall and roTOtherInstall are Node gateway install roots: this plugin's, and one of another marketplace.
	roTThisInstall  = "/home/user/.claude/plugins/cache/eigenwise-toolshed/model-gateway/0.50.0"
	roTOtherInstall = "/home/user/.claude/plugins/cache/other-marketplace/model-gateway/0.49.0"
	// roTBudget is the probe budget pinned on every fixture that does not pin its own; nothing is read from the
	// ambient configuration.
	roTBudget = 5 * time.Second
	// roTOpLimit is the deadline of each operation of a row, derived from t.Context(); roTGrace is how long past it an
	// operation may take to return before the row gives up on it.
	roTOpLimit = 15 * time.Second
	roTGrace   = 5 * time.Second
	// roTLockedLimit is the deadline of an operation that runs while another holder keeps the record lock.
	roTLockedLimit = 2 * time.Second
	// roTHeldLockLimit bounds a stop that waits for a record lock another holder keeps.
	roTHeldLockLimit = 250 * time.Millisecond
	// roTCeiling stops a call inside the store's fault hook at this many looks at the entry, far above the declared
	// bound, so that a read that re-checks without bound ends instead of running on.
	roTCeiling = 16 * ReadOnlyLooks
)

var (
	roTBirth = time.Date(2026, time.September, 9, 23, 24, 12, 0, time.Local)
	roTImage = procinfo.Image{Path: roTExe, Device: 64769, Inode: 4242}
	// roTAged is the modification time every entry of a fixture is given before its inventory is taken, so that a
	// write, a creation or a removal during the call, a temporary file's included, moves a modification time.
	roTAged = time.Date(2001, time.February, 3, 4, 5, 6, 0, time.UTC)
	// errRoTInconclusive is the shape of the native probe's inconclusive identity answer.
	errRoTInconclusive = fmt.Errorf("%w: pid sample incomplete", procinfo.ErrUnknown)
	// errRoTLockFree is what the lock probe reports when it took the record lock: nobody held it.
	errRoTLockFree = errors.New("the record lock was free")
	// errRoTPoison is what the store's fault hook returns for a look at the decimal mirror where a row poisons it.
	errRoTPoison = errors.New("the decimal mirror was looked at")
)

// roTSample is a complete live sample of the supervisor pid as the native probe returns it.
func roTSample(pid int) procinfo.Identity {
	return procinfo.Identity{
		PID:        pid,
		ParentPID:  1,
		Argv:       []string{roTExe, "serve-shim"},
		Birth:      roTBirth,
		Image:      procinfo.ImageEvidence{Image: roTImage, DirectFromExecutable: true},
		StartToken: procinfo.StartToken(fmt.Sprintf("2b1c0f9e-6d1a-4c0b-9a51-1f2e3d4c5b6a/%d", 880000+pid)),
	}
}

// roTNodeSample is a live sample of a Node gateway pid of the install root.
func roTNodeSample(pid int, root string) procinfo.Identity {
	id := roTSample(pid)
	id.Argv = []string{roTNode, root + "/bin/model-gateway.js", "serve-shim"}
	id.Image = procinfo.ImageEvidence{Path: roTNode, Device: 64769, Inode: 77, DirectFromExecutable: true}
	return id
}

// roTLegacy reads a command line as a Node gateway's the way the source does: the install root is two directories
// above bin/model-gateway.js, and it belongs to this plugin when it is roTThisInstall.
func roTLegacy(argv []string) (root, current string, ours bool) {
	for _, arg := range argv {
		if strings.HasSuffix(arg, "/bin/model-gateway.js") {
			root := filepath.Dir(filepath.Dir(arg))
			return root, roTThisInstall, root == roTThisInstall
		}
	}
	return "", roTThisInstall, false
}

// roTRecord is the record a supervisor publishes in root for the sampled process pid.
func roTRecord(root string, pid int) procinfo.Record {
	id := roTSample(pid)
	return procinfo.Record{
		PID:        pid,
		Command:    strings.Join(id.Argv, " "),
		StartedAt:  procinfo.LegacyStart(id.Birth),
		Role:       "supervisor",
		StateRoot:  root,
		Generation: "generation-1",
		Port:       roTPort,
		Version:    "1.2.3",
		Image:      roTImage,
		StartToken: id.StartToken,
	}
}

// roTObserved is how a refusal names the last observed process number.
func roTObserved(pid int) string {
	if pid == 0 {
		return "unknown"
	}
	return strconv.Itoa(pid)
}

// roTUnidentified is the source's generic refusal for a holder no record of this root establishes.
func roTUnidentified(pid int) string {
	return fmt.Sprintf("could not confirm the owner of :%d (last observed PID %s); the owning process could not be identified as this model-gateway install; left the listener untouched", roTPort, roTObserved(pid))
}

// roTTimedOut is the source's refusal for an exhausted probe budget of ms milliseconds.
func roTTimedOut(pid int, ms int64) string {
	return fmt.Sprintf("could not confirm the owner of :%d (last observed PID %s); the ownership probe exhausted its %dms budget (set CODEX_GATEWAY_PROBE_TIMEOUT_MS to override); left the listener untouched", roTPort, roTObserved(pid), ms)
}

// roTHiddenCommand is the source's refusal for a holder that does not expose its command line.
func roTHiddenCommand(pid int) string {
	return fmt.Sprintf("could not confirm the owner of :%d (last observed PID %s); the owning process did not expose its command line. It may be elevated or otherwise protected, so run stop or setup from a session with the same privileges; left the listener untouched", roTPort, roTObserved(pid))
}

// roTNotEstablished is the Owner of a readable gateway holder that the record does not establish.
func roTNotEstablished(pid int) Owner {
	return Owner{Class: Unknown, PID: pid, Image: roTExe, Reason: roTUnidentified(pid), Cause: "unidentified"}
}

// roTOurs is the Owner of the holder pid that the record r establishes.
func roTOurs(pid int, r procinfo.Record) Owner {
	return Owner{Class: Ours, PID: pid, Image: roTExe, Record: r}
}

// roTProbe returns a native probe whose budget is pinned to budget, whatever the ambient configuration says.
func roTProbe(budget time.Duration) *procinfo.Probe {
	ms := strconv.FormatInt(budget.Milliseconds(), 10)
	p := procinfo.New(func(key string) (string, bool) {
		if key == "CODEX_GATEWAY_PROBE_TIMEOUT_MS" {
			return ms, true
		}
		return "", false
	})
	return &p
}

// roTSignal is one signal the authority delivered.
type roTSignal struct {
	PID    int
	Signal os.Signal
}

// roTHost is a process table and the listener of roTPort. Unless the listener is scripted, it names holder while
// holder is alive; a signal ends the process it is delivered to.
type roTHost struct {
	mu   sync.Mutex
	live map[int]procinfo.Identity
	// inconclusive answers an identity sample of a live pid as the native probe's inconclusive answer; hidden does the
	// same and lists the pid in the table without arguments, as a protected process looks.
	inconclusive map[int]bool
	hidden       map[int]bool
	holder       int
	// listener, when set, answers the listener queries in order, the last answer repeating.
	listener []procinfo.Listener
	// identityDelays is slept, in the caller's goroutine, before the identity sample of the same index (from 0).
	identityDelays []time.Duration
	// onSample runs with the lock held before the n-th identity sample (from 1) is answered.
	onSample func(h *roTHost, n int)
	// onSignal runs with the lock held inside the delivery of each signal, before the signal takes effect.
	onSignal func()
	samples  int
	queries  int
	tables   int
	alives   int
	signals  []roTSignal
}

// roTNewHost returns a host on which the sampled processes are alive and holder, while alive, holds the port.
func roTNewHost(holder int, ids ...procinfo.Identity) *roTHost {
	h := &roTHost{live: map[int]procinfo.Identity{}, inconclusive: map[int]bool{}, hidden: map[int]bool{}, holder: holder}
	for _, id := range ids {
		h.live[id.PID] = id
	}
	return h
}

func (h *roTHost) Identity(_ context.Context, pid int) (procinfo.Identity, error) {
	h.mu.Lock()
	n := h.samples
	h.samples++
	var delay time.Duration
	if n < len(h.identityDelays) {
		delay = h.identityDelays[n]
	}
	h.mu.Unlock()
	if delay > 0 {
		// The scripted latency of the evidence, not a synchronisation: the answer arrives this late.
		time.Sleep(delay)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.onSample != nil {
		h.onSample(h, n+1)
	}
	id, ok := h.live[pid]
	switch {
	case !ok:
		return procinfo.Identity{}, os.ErrNotExist
	case h.inconclusive[pid] || h.hidden[pid]:
		return procinfo.Identity{}, errRoTInconclusive
	}
	id.Argv = slices.Clone(id.Argv)
	return id, nil
}

func (h *roTHost) Table(context.Context) (map[int]procinfo.Identity, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.tables++
	table := maps.Clone(h.live)
	for pid := range h.hidden {
		if row, ok := table[pid]; ok {
			row.Argv = nil
			table[pid] = row
		}
	}
	return table, nil
}

func (h *roTHost) Alive(_ context.Context, pid int) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.alives++
	_, ok := h.live[pid]
	return ok, nil
}

func (h *roTHost) ListenerEvidence(context.Context, uint16) (procinfo.Listener, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := h.queries
	h.queries++
	if len(h.listener) > 0 {
		return h.listener[min(n, len(h.listener)-1)], nil
	}
	if _, ok := h.live[h.holder]; ok {
		return procinfo.Listener{State: procinfo.ListenerIdentified, PID: h.holder}, nil
	}
	return procinfo.Listener{State: procinfo.ListenerAbsent}, nil
}

// signal records the signal and ends the process it names.
func (h *roTHost) signal(_ context.Context, id procinfo.Identity, sig os.Signal) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.onSignal != nil {
		h.onSignal()
	}
	h.signals = append(h.signals, roTSignal{PID: id.PID, Signal: sig})
	delete(h.live, id.PID)
	return nil
}

func (h *roTHost) sent() []roTSignal {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.signals)
}

// calls returns the identity samples and listener queries made so far.
func (h *roTHost) calls() (samples, queries int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.samples, h.queries
}

// evidence returns every process-evidence call made so far: identity samples, listener queries, table listings and
// existence checks.
func (h *roTHost) evidence() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.samples + h.queries + h.tables + h.alives
}

// roTTryLock makes one non-blocking exclusive attempt on the record lock file at path through a descriptor of its own,
// as another process would, and closes that descriptor whatever the outcome. It returns the attempt's error: would-block
// when someone holds the lock, and errRoTLockFree, after giving the lock up again, when the attempt took it.
func roTTryLock(path string) (err error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return err
	}
	return errors.Join(errRoTLockFree, unix.Flock(int(f.Fd()), unix.LOCK_UN))
}

func (h *roTHost) alive(pid int) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok := h.live[pid]
	return ok
}

// roTRunaway is the panic with which the store's fault hook stops a call past roTCeiling looks at the entry.
type roTRunaway struct{ looks int }

// roTFixture is one row's state root inside a test-owned parent, the host it is resolved against, and an authority
// whose store reports every step to the row and whose probe budget is pinned.
type roTFixture struct {
	*storeOutTFixture
	host *roTHost
	auth Authority

	lookMu sync.Mutex
	// looks counts the looks at the guardian's record entry that the store reported; before, when set, runs before
	// each of them is made, with its number counted from 1.
	looks  int
	before func(n int)
}

// roTNewFixture returns a fixture with an empty state root whose authority resolves against host, signals through it
// and has the probe budget roTBudget.
func roTNewFixture(t *testing.T, host *roTHost) *roTFixture {
	t.Helper()
	fx := &roTFixture{storeOutTFixture: storeOutTNewFixture(t), host: host}
	fx.observe = fx.count
	fx.auth = Authority{Records: fx.store(fx.root), Processes: host, Probe: roTProbe(roTBudget), Signal: host.signal}
	return fx
}

// count observes one step of the store: it counts the looks at the guardian's record entry, stops a call past the
// ceiling, and runs the row's before hook ahead of each look.
func (fx *roTFixture) count(at storeOutTAt) {
	if at.step != storeLookup || at.name != roTName+".pid.json" {
		return
	}
	fx.lookMu.Lock()
	fx.looks++
	n, before := fx.looks, fx.before
	fx.lookMu.Unlock()
	if n > roTCeiling {
		panic(roTRunaway{looks: n})
	}
	if before != nil {
		before(n)
	}
}

// looked returns the looks at the guardian's record entry reported so far.
func (fx *roTFixture) looked() int {
	fx.lookMu.Lock()
	defer fx.lookMu.Unlock()
	return fx.looks
}

// mirrorSteps returns the steps the store reported at the guardian's decimal mirror.
func (fx *roTFixture) mirrorSteps() []storeOutTAt {
	var steps []storeOutTAt
	for _, at := range fx.seen() {
		if at.name == roTName+".pid" {
			steps = append(steps, at)
		}
	}
	return steps
}

// roTCtx returns a context for one operation of the row: derived from t.Context(), with its own deadline limit from
// now.
func roTCtx(t *testing.T, limit time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	t.Cleanup(cancel)
	return ctx
}

type roTOutcomeOf[T any] struct {
	value    T
	panicked any
}

// roTRun runs call on a goroutine of its own under ctx and returns its result. A call that has not returned by ctx's
// deadline plus roTGrace fails the row with a message saying so; its context is then cancelled and every hold the row
// took on the record lock given up, and roTRun waits for it before it ends the row, so no call outlives its row. A
// panic of the call, a stop by the look ceiling included, fails the row too.
func roTRun[T any](t *testing.T, fx *roTFixture, what string, ctx context.Context, call func(context.Context) T) T {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan roTOutcomeOf[T], 1)
	go func() {
		var o roTOutcomeOf[T]
		defer func() {
			o.panicked = recover()
			done <- o
		}()
		o.value = call(ctx)
	}()
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(roTOpLimit)
	}
	watchdog := time.NewTimer(time.Until(deadline) + roTGrace)
	defer watchdog.Stop()
	var o roTOutcomeOf[T]
	select {
	case o = <-done:
	case <-watchdog.C:
		t.Errorf("%s did not return within %v of its deadline: it neither finished nor ended with its context; the row cancels it, gives up every hold it took and waits for it", what, roTGrace)
		cancel()
		fx.releaseHolds()
		<-done
		t.FailNow()
	}
	switch p := o.panicked.(type) {
	case nil:
	case roTRunaway:
		t.Fatalf("%s did not bound its re-checks: the store's fault hook stopped it at look %d at %s.pid.json (ReadOnlyLooks is %d)", what, p.looks, roTName, ReadOnlyLooks)
	default:
		t.Fatalf("%s panicked: %v", what, p)
	}
	return o.value
}

type roTResolved struct {
	owner Owner
	err   error
}

type roTRead struct {
	record procinfo.Record
	err    error
}

func (fx *roTFixture) resolveReadOnly(t *testing.T, ctx context.Context, port uint16) (Owner, error) {
	t.Helper()
	r := roTRun(t, fx, "ResolveReadOnly", ctx, func(ctx context.Context) roTResolved {
		owner, err := fx.auth.ResolveReadOnly(ctx, roTName, port)
		return roTResolved{owner, err}
	})
	return r.owner, r.err
}

func (fx *roTFixture) resolve(t *testing.T, ctx context.Context) (Owner, error) {
	t.Helper()
	r := roTRun(t, fx, "Resolve", ctx, func(ctx context.Context) roTResolved {
		owner, err := fx.auth.Resolve(ctx, roTName, roTPort)
		return roTResolved{owner, err}
	})
	return r.owner, r.err
}

func (fx *roTFixture) readReadOnly(t *testing.T, ctx context.Context, name string) (procinfo.Record, error) {
	t.Helper()
	r := roTRun(t, fx, "ReadAuthoritativeReadOnly", ctx, func(ctx context.Context) roTRead {
		record, err := fx.auth.Records.ReadAuthoritativeReadOnly(ctx, name)
		return roTRead{record, err}
	})
	return r.record, r.err
}

func (fx *roTFixture) readAuthoritative(t *testing.T, ctx context.Context) (procinfo.Record, error) {
	t.Helper()
	r := roTRun(t, fx, "ReadAuthoritativeContext", ctx, func(ctx context.Context) roTRead {
		record, err := fx.auth.Records.ReadAuthoritativeContext(ctx, roTName)
		return roTRead{record, err}
	})
	return r.record, r.err
}

func (fx *roTFixture) readRepairing(t *testing.T, ctx context.Context) (procinfo.Record, error) {
	t.Helper()
	r := roTRun(t, fx, "ReadContext", ctx, func(ctx context.Context) roTRead {
		record, err := fx.auth.Records.ReadContext(ctx, roTName)
		return roTRead{record, err}
	})
	return r.record, r.err
}

func (fx *roTFixture) stopExact(t *testing.T, ctx context.Context, expected procinfo.Record) error {
	t.Helper()
	return roTRun(t, fx, "StopExact", ctx, func(ctx context.Context) error {
		return fx.auth.StopExact(ctx, roTName, expected)
	})
}

// roTPublish replaces the guardian record of root with r through the existing record writer, as a concurrent
// publisher would. It may run inside a call under test, so a failure is reported without ending the row there.
func roTPublish(t *testing.T, root string, r procinfo.Record) {
	if err := procinfo.WriteRecord(root, roTName, r); err != nil {
		t.Errorf("publish the replacement record: %v", err)
	}
}

// roTStored decodes the guardian record entry of root as it is on disk.
func roTStored(t *testing.T, root string) procinfo.Record {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, roTName+".pid.json"))
	if err != nil {
		t.Fatalf("read the stored record: %v", err)
	}
	var r procinfo.Record
	if err := json.Unmarshal(data, &r); err != nil {
		t.Fatalf("decode the stored record %q: %v", data, err)
	}
	return r
}

// roTRetire removes the guardian record and its mirror, so that no record names the holder.
func roTRetire(t *testing.T, fx *roTFixture) {
	t.Helper()
	for _, file := range []string{roTName + ".pid.json", roTName + ".pid"} {
		if err := os.Remove(filepath.Join(fx.root, file)); err != nil {
			t.Fatal(err)
		}
	}
}

// roTEntry is one entry of a directory tree as lstat and its bytes show it. Access times are left out: a read may
// move them.
type roTEntry struct {
	Kind   string
	Mode   fs.FileMode
	Size   int64
	Digest string
	Link   string
	Inode  uint64
	MTime  int64
}

// roTInventory returns every entry under top, top included, keyed by its path relative to top.
func roTInventory(t *testing.T, top string) map[string]roTEntry {
	t.Helper()
	inventory := map[string]roTEntry{}
	err := filepath.WalkDir(top, func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(top, path)
		if err != nil {
			return err
		}
		e := roTEntry{Mode: info.Mode(), Size: info.Size(), MTime: info.ModTime().UnixNano()}
		if st, ok := info.Sys().(*syscall.Stat_t); ok {
			e.Inode = st.Ino
		}
		switch mode := info.Mode(); {
		case mode.IsDir():
			e.Kind = "directory"
		case mode.IsRegular():
			e.Kind = "file"
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(data)
			e.Digest = hex.EncodeToString(sum[:])
		case mode&fs.ModeSymlink != 0:
			e.Kind = "symlink"
			if e.Link, err = os.Readlink(path); err != nil {
				return err
			}
		default:
			e.Kind = "other"
		}
		inventory[rel] = e
		return nil
	})
	if err != nil {
		t.Fatalf("inventory of %s: %v", top, err)
	}
	return inventory
}

// roTAge gives every entry under top, top included, the access and modification time roTAged; a symbolic link keeps
// its own, which nothing but its replacement changes.
func roTAge(t *testing.T, top string) {
	t.Helper()
	err := filepath.WalkDir(top, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.Type()&fs.ModeSymlink != 0 {
			return err
		}
		return os.Chtimes(path, roTAged, roTAged)
	})
	if err != nil {
		t.Fatalf("age the entries under %s: %v", top, err)
	}
}

// roTKind names the kind of a read's error that the rows compare: none, a missing state root or entry, an entry that
// is not a regular file, bytes that do not decode as a record, a record the root's validation refuses, or anything
// else.
func roTKind(err error) string {
	switch {
	case err == nil:
		return "none"
	case errors.Is(err, procinfo.ErrRecordEntry):
		return "not a regular file"
	case errors.Is(err, fs.ErrNotExist):
		return "missing"
	case errors.Is(err, io.ErrUnexpectedEOF):
		return "undecodable"
	}
	if _, ok := errors.AsType[*jsontext.SyntacticError](err); ok {
		return "undecodable"
	}
	if errors.Is(err, fs.ErrInvalid) {
		return "invalid"
	}
	return "unusable"
}

// roTOwner is the part of an Owner that a state decides: the class, the observed process number and the record.
type roTOwner struct {
	Class  Class
	PID    int
	Record procinfo.Record
}

// roTAnswer is what a record read answered: the record and the kind of its error.
type roTAnswer struct {
	Record procinfo.Record
	Kind   string
}

// roTState is one starting state of a state root and of the processes it is resolved against.
type roTState struct {
	// host returns the processes of the state: the listener's holder and the live processes.
	host func() *roTHost
	// legacy reads the holder's command line as a Node gateway's.
	legacy bool
	// prepare writes the entries of the state root; the record lock file is already present or absent as the row
	// decides, except in a state without a state root.
	prepare func(t *testing.T, fx *roTFixture)
	// noRoot marks the state without a state root, in which no record lock file can be present.
	noRoot bool
	// repairs marks a state in which the ordinary Resolve writes (it repairs the decimal mirror), so that Resolve is
	// no oracle for it.
	repairs bool
	// owner is the resolution the contract gives for the state; record and kind are what the authoritative entry
	// gives a read of it.
	owner  func(root string) roTOwner
	record func(root string) procinfo.Record
	kind   string
}

// roTStates returns the starting states that the writes-nothing and same-answer rows share, keyed by the read's
// outcome and the state. The two rows build their tables from it instead of a literal map so that they run on the same
// states.
func roTStates() map[string]roTState {
	holding := func() *roTHost { return roTNewHost(roTHolder, roTSample(roTHolder), roTSample(roTOther)) }
	free := func() *roTHost { return roTNewHost(0, roTSample(roTHolder), roTSample(roTOther)) }
	unrecorded := func() *roTHost { return roTNewHost(roTOther, roTSample(roTHolder), roTSample(roTOther)) }
	node := func(root string) func() *roTHost {
		return func() *roTHost { return roTNewHost(roTHolder, roTNodeSample(roTHolder, root)) }
	}
	seed := func(pid int, mutate func(*procinfo.Record)) func(t *testing.T, fx *roTFixture) {
		return func(t *testing.T, fx *roTFixture) {
			r := roTRecord(fx.root, pid)
			if mutate != nil {
				mutate(&r)
			}
			storeOutTSeed(t, fx.root, roTName, r)
		}
	}
	mirror := func(data string) func(t *testing.T, fx *roTFixture) {
		return func(t *testing.T, fx *roTFixture) { storeOutTWrite(t, fx.root, roTName+".pid", data) }
	}
	// raw writes r's encoding as the record entry without validating it, with the mirror naming the holder.
	raw := func(mutate func(fx *roTFixture, r *procinfo.Record)) func(t *testing.T, fx *roTFixture) {
		return func(t *testing.T, fx *roTFixture) {
			r := roTRecord(fx.root, roTHolder)
			mutate(fx, &r)
			storeOutTWrite(t, fx.root, roTName+".pid.json", storeOutTEncode(t, r))
			storeOutTWrite(t, fx.root, roTName+".pid", strconv.Itoa(roTHolder))
		}
	}
	torn := func(t *testing.T, fx *roTFixture) {
		whole := storeOutTEncode(t, roTRecord(fx.root, roTHolder))
		storeOutTWrite(t, fx.root, roTName+".pid.json", whole[:len(whole)/2])
		storeOutTWrite(t, fx.root, roTName+".pid", strconv.Itoa(roTHolder))
	}
	steps := func(steps ...func(*testing.T, *roTFixture)) func(*testing.T, *roTFixture) {
		return func(t *testing.T, fx *roTFixture) {
			for _, step := range steps {
				step(t, fx)
			}
		}
	}
	recorded := func(pid int) func(root string) procinfo.Record {
		return func(root string) procinfo.Record { return roTRecord(root, pid) }
	}
	none := func(string) procinfo.Record { return procinfo.Record{} }
	ours := func(root string) roTOwner { return roTOwner{Ours, roTHolder, roTRecord(root, roTHolder)} }
	class := func(c Class, pid int) func(string) roTOwner {
		return func(string) roTOwner { return roTOwner{c, pid, procinfo.Record{}} }
	}
	laterBirth := func(r *procinfo.Record) { r.StartedAt = procinfo.LegacyStart(roTBirth.Add(time.Hour)) }
	return map[string]roTState{
		"success: records complete": {
			host: holding, prepare: seed(roTHolder, nil),
			owner: ours, record: recorded(roTHolder), kind: "none",
		},
		"success: the decimal mirror missing": {
			host: holding, repairs: true,
			prepare: steps(seed(roTHolder, nil), func(t *testing.T, fx *roTFixture) {
				if err := os.Remove(filepath.Join(fx.root, roTName+".pid")); err != nil {
					t.Fatal(err)
				}
			}),
			owner: ours, record: recorded(roTHolder), kind: "none",
		},
		"success: the decimal mirror stale, naming a number the record does not": {
			host: holding, repairs: true, prepare: steps(seed(roTHolder, nil), mirror("999")),
			owner: ours, record: recorded(roTHolder), kind: "none",
		},
		"success: the decimal mirror naming the holder while the record names an exited process": {
			host: holding, repairs: true, prepare: steps(seed(roTExited, nil), mirror(strconv.Itoa(roTHolder))),
			owner: class(Unknown, roTHolder), record: recorded(roTExited), kind: "none",
		},
		"success: a record of an exited process with the port free": {
			host: free, prepare: seed(roTExited, nil),
			owner: class(Unowned, 0), record: recorded(roTExited), kind: "none",
		},
		"success: a record of an exited process with the port held by a process no record names": {
			host: unrecorded, prepare: seed(roTExited, nil),
			owner: class(Unknown, roTOther), record: recorded(roTExited), kind: "none",
		},
		"success: a record whose birth does not match the live process": {
			host: holding, prepare: seed(roTHolder, laterBirth),
			owner: class(Unknown, roTHolder),
			record: func(root string) procinfo.Record {
				r := roTRecord(root, roTHolder)
				laterBirth(&r)
				return r
			},
			kind: "none",
		},
		"error: a torn record": {
			host: holding, prepare: torn,
			owner: class(Unknown, roTHolder), record: none, kind: "undecodable",
		},
		"error: a record that parses but names another state root": {
			host: holding,
			prepare: raw(func(fx *roTFixture, r *procinfo.Record) {
				r.StateRoot = filepath.Join(fx.parent, "elsewhere")
			}),
			owner: class(Unknown, roTHolder), record: none, kind: "invalid",
		},
		"error: a record that parses but lacks a required field": {
			host:    holding,
			prepare: raw(func(_ *roTFixture, r *procinfo.Record) { r.Generation = "" }),
			owner:   class(Unknown, roTHolder), record: none, kind: "invalid",
		},
		"error: an unreadable record that is a symbolic link to a valid record": {
			host: holding,
			prepare: func(t *testing.T, fx *roTFixture) {
				storeOutTSeed(t, fx.root, roTTarget, roTRecord(fx.root, roTHolder))
				if err := os.Symlink(roTTarget+".pid.json", filepath.Join(fx.root, roTName+".pid.json")); err != nil {
					t.Fatal(err)
				}
				storeOutTWrite(t, fx.root, roTName+".pid", strconv.Itoa(roTHolder))
			},
			owner: class(Unknown, roTHolder), record: none, kind: "not a regular file",
		},
		"error: an unreadable record that is a directory": {
			host: holding,
			prepare: func(t *testing.T, fx *roTFixture) {
				if err := os.Mkdir(filepath.Join(fx.root, roTName+".pid.json"), 0o700); err != nil {
					t.Fatal(err)
				}
				storeOutTWrite(t, fx.root, roTName+".pid", strconv.Itoa(roTHolder))
			},
			owner: class(Unknown, roTHolder), record: none, kind: "not a regular file",
		},
		"error: only the decimal mirror and no record": {
			host: holding, prepare: mirror(strconv.Itoa(roTHolder)),
			owner: class(Unknown, roTHolder), record: none, kind: "missing",
		},
		"error: no state directory at all": {
			host: holding, noRoot: true,
			prepare: func(t *testing.T, fx *roTFixture) {
				if err := os.Remove(fx.root); err != nil {
					t.Fatal(err)
				}
			},
			owner: class(Unknown, roTHolder), record: none, kind: "missing",
		},
		"error: a torn record while this install's Node gateway holds the port": {
			host: node(roTThisInstall), legacy: true, prepare: torn,
			owner: class(LegacyNode, roTHolder), record: none, kind: "undecodable",
		},
		"error: no record while another install's Node gateway holds the port": {
			host: node(roTOtherInstall), legacy: true, prepare: mirror(strconv.Itoa(roTHolder)),
			owner: class(Foreign, roTHolder), record: none, kind: "missing",
		},
	}
}

// roTSetUp builds the state on a fresh fixture, with the record lock file present when withLock is set, and ages every
// entry under the fixture's parent.
func roTSetUp(t *testing.T, s roTState, withLock bool) *roTFixture {
	t.Helper()
	fx := roTNewFixture(t, s.host())
	if s.legacy {
		fx.auth.Legacy = roTLegacy
	}
	if withLock && !s.noRoot {
		fx.seedLock()
	}
	s.prepare(t, fx)
	roTAge(t, fx.parent)
	return fx
}

// roTRecordsComplete returns a fixture whose guardian record names the live holder, with its mirror and the record
// lock file in place, and the record.
func roTRecordsComplete(t *testing.T) (*roTFixture, procinfo.Record) {
	t.Helper()
	fx := roTNewFixture(t, roTNewHost(roTHolder, roTSample(roTHolder), roTSample(roTOther)))
	fx.seedLock()
	r := roTRecord(fx.root, roTHolder)
	storeOutTSeed(t, fx.root, roTName, r)
	return fx, r
}

// TestResolveReadOnlyWritesNothing decides that the read-only resolution and the read-only record read leave every
// entry of the state root and of its parent as it was (kind, mode, size, bytes, link target, inode and modification
// time) and add none, the record lock file and any temporary file included, in every starting state, with the record
// lock file present or absent, and also when the read fails; that neither signals; that the resolution answers; and
// that the record read fails, if at all, with the kind of error the state gives.
func TestResolveReadOnlyWritesNothing(t *testing.T) {
	tests := roTStates()
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			locks := []bool{true, false}
			if tt.noRoot {
				locks = []bool{false}
			}
			for _, withLock := range locks {
				lock := "the record lock file present"
				if !withLock {
					lock = "the record lock file missing"
				}
				t.Run(lock+"/resolution", func(t *testing.T) {
					fx := roTSetUp(t, tt, withLock)
					before := roTInventory(t, fx.parent)
					if _, err := fx.resolveReadOnly(t, roTCtx(t, roTOpLimit), roTPort); err != nil {
						t.Errorf("ResolveReadOnly: %v; a resolution of a valid request answers", err)
					}
					if diff := gocmp.Diff(before, roTInventory(t, fx.parent)); diff != "" {
						t.Errorf("ResolveReadOnly changed the state root or its parent (-before +after):\n%s", diff)
					}
					if sent := fx.host.sent(); len(sent) != 0 {
						t.Errorf("ResolveReadOnly signalled %v; it never signals", sent)
					}
				})
				t.Run(lock+"/record read", func(t *testing.T) {
					fx := roTSetUp(t, tt, withLock)
					before := roTInventory(t, fx.parent)
					if _, err := fx.readReadOnly(t, roTCtx(t, roTOpLimit), roTName); roTKind(err) != tt.kind {
						t.Errorf("ReadAuthoritativeReadOnly: %v, an error of kind %q; the state gives %q", err, roTKind(err), tt.kind)
					}
					if diff := gocmp.Diff(before, roTInventory(t, fx.parent)); diff != "" {
						t.Errorf("ReadAuthoritativeReadOnly changed the state root or its parent (-before +after):\n%s", diff)
					}
				})
			}
		})
	}
}

// TestResolveReadOnlyAnswersAsResolve decides that in every starting state the read-only resolution returns what the
// contract gives for the state (class, observed process number and record: the authoritative entry, never a number
// from the decimal mirror, and Unknown with no record where nothing establishes the holder, except a holder a Node
// gateway's command line identifies), and, where the ordinary Resolve writes nothing, the very Owner Resolve returns on
// the same state; and that the read-only record read returns the record and the kind of error the state gives and that
// ReadAuthoritativeContext returns. Each read-only read runs before the read it is compared with.
func TestResolveReadOnlyAnswersAsResolve(t *testing.T) {
	tests := roTStates()
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Run("resolution", func(t *testing.T) {
				fx := roTSetUp(t, tt, true)
				got, err := fx.resolveReadOnly(t, roTCtx(t, roTOpLimit), roTPort)
				if err != nil {
					t.Fatalf("ResolveReadOnly: %v", err)
				}
				if diff := gocmp.Diff(tt.owner(fx.root), roTOwner{got.Class, got.PID, got.Record}); diff != "" {
					t.Errorf("ResolveReadOnly class, holder and record (-contract +got):\n%s", diff)
				}
				if tt.repairs {
					// The ordinary Resolve repairs the mirror here, so it is no oracle for a read that must not.
					return
				}
				resolved, err := fx.resolve(t, roTCtx(t, roTOpLimit))
				if err != nil {
					t.Fatalf("Resolve: %v", err)
				}
				if diff := gocmp.Diff(resolved, got); diff != "" {
					t.Errorf("ResolveReadOnly answered otherwise than Resolve on the same state (-Resolve +ResolveReadOnly):\n%s", diff)
				}
			})
			t.Run("record read", func(t *testing.T) {
				fx := roTSetUp(t, tt, true)
				record, err := fx.readReadOnly(t, roTCtx(t, roTOpLimit), roTName)
				got := roTAnswer{record, roTKind(err)}
				if diff := gocmp.Diff(roTAnswer{tt.record(fx.root), tt.kind}, got); diff != "" {
					t.Errorf("ReadAuthoritativeReadOnly record and error kind (-contract +got):\n%s\nerror: %v", diff, err)
				}
				stored, serr := fx.readAuthoritative(t, roTCtx(t, roTOpLimit))
				if diff := gocmp.Diff(roTAnswer{stored, roTKind(serr)}, got); diff != "" {
					t.Errorf("ReadAuthoritativeReadOnly answered otherwise than ReadAuthoritativeContext (-ReadAuthoritativeContext +ReadAuthoritativeReadOnly):\n%s\nerrors: %v; %v", diff, serr, err)
				}
			})
		})
	}
}

// TestResolveReadOnlyNeverLooksAtTheMirror decides that the read-only reads make no step at all at the decimal mirror,
// by the store's step log: the mirror names another number and a look at it is poisoned by the fault hook, and both
// reads still answer from the authoritative entry with no step at the mirror. The repairing read on the same fixture
// is the negative control that shows the log and the poison are live.
func TestResolveReadOnlyNeverLooksAtTheMirror(t *testing.T) {
	tests := map[string]struct {
		// call runs the read and returns what it gave, compared with want(record).
		call func(t *testing.T, fx *roTFixture) any
		want func(r procinfo.Record) any
		// looksAtMirror is what the read is expected to do at the mirror.
		looksAtMirror bool
	}{
		"success: the read-only record read": {
			call: func(t *testing.T, fx *roTFixture) any {
				r, err := fx.readReadOnly(t, roTCtx(t, roTOpLimit), roTName)
				return roTAnswer{r, roTKind(err)}
			},
			want: func(r procinfo.Record) any { return roTAnswer{r, "none"} },
		},
		"success: the read-only resolution": {
			call: func(t *testing.T, fx *roTFixture) any {
				o, err := fx.resolveReadOnly(t, roTCtx(t, roTOpLimit), roTPort)
				if err != nil {
					t.Errorf("ResolveReadOnly: %v", err)
				}
				return o
			},
			want: func(r procinfo.Record) any { return roTOurs(roTHolder, r) },
		},
		"error: the repairing read, as the control, looks at the mirror and meets the poison": {
			call: func(t *testing.T, fx *roTFixture) any {
				r, err := fx.readRepairing(t, roTCtx(t, roTOpLimit))
				if !errors.Is(err, procinfo.ErrMirrorRepair) || !errors.Is(err, errRoTPoison) {
					t.Errorf("ReadContext: %v; the control's look at the poisoned mirror fails its repair", err)
				}
				return roTAnswer{r, "none"}
			},
			want:          func(r procinfo.Record) any { return roTAnswer{r, "none"} },
			looksAtMirror: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			fx, original := roTRecordsComplete(t)
			storeOutTWrite(t, fx.root, roTName+".pid", "999")
			fx.faults = []storeOutTFault{{at: storeOutTAt{storeLookup, roTName + ".pid"}, err: errRoTPoison}}
			got := tt.call(t, fx)
			if diff := gocmp.Diff(tt.want(original), got); diff != "" {
				t.Errorf("answer (-want +got):\n%s", diff)
			}
			steps := fx.mirrorSteps()
			switch {
			case tt.looksAtMirror && len(steps) == 0:
				t.Errorf("the control reported no step at %s.pid; the step log is not live, so the read-only rows prove nothing", roTName)
			case !tt.looksAtMirror && len(steps) != 0:
				t.Errorf("the read made steps at the decimal mirror %v; a read-only read never looks at it", steps)
			}
		})
	}
}

// TestResolveReadOnlyReadsPastAHeldLock decides that the read-only reads need no record lock: while another holder
// keeps the existing record lock exclusively, both answer, well within a short deadline, what they answer without it.
func TestResolveReadOnlyReadsPastAHeldLock(t *testing.T) {
	tests := map[string]struct {
		resolve bool
	}{
		"success: the read-only record read": {},
		"success: the read-only resolution":  {resolve: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			fx, original := roTRecordsComplete(t)
			fx.hold()
			ctx := roTCtx(t, roTLockedLimit)
			if tt.resolve {
				got, err := fx.resolveReadOnly(t, ctx, roTPort)
				if diff := gocmp.Diff(roTOurs(roTHolder, original), got); diff != "" || err != nil {
					t.Errorf("ResolveReadOnly while another holder keeps the record lock: %v (-want +got):\n%s", err, diff)
				}
				return
			}
			got, err := fx.readReadOnly(t, ctx, roTName)
			if diff := gocmp.Diff(roTAnswer{original, "none"}, roTAnswer{got, roTKind(err)}); diff != "" {
				t.Errorf("ReadAuthoritativeReadOnly while another holder keeps the record lock: %v (-want +got):\n%s", err, diff)
			}
		})
	}
}

// TestResolveReadOnlyEndedContext decides that a context that has already ended, cancelled or past its deadline, takes
// precedence over everything a read-only read would do: no look at the entry, no evidence call, nothing changed (the
// record lock file and the mirror are missing, so a lock or a repair would show). The record read returns the
// context's error and the zero record. The resolution answers as Resolve's contract gives for an ended context: a
// cancelled context's error beside an Unknown owner with no record, and a passed deadline as a timeout refusal, an
// Unknown owner with the cause "timeout", no record and no error.
func TestResolveReadOnlyEndedContext(t *testing.T) {
	tests := map[string]struct {
		resolve bool
		expired bool
		// noRoot removes the state root, so that a read that opened it before checking the context would fail otherwise.
		noRoot bool
	}{
		"error: a record read with a cancelled context":                         {},
		"error: a record read with an expired context":                          {expired: true},
		"error: a record read with a cancelled context on a missing state root": {noRoot: true},
		"error: a record read with an expired context on a missing state root":  {noRoot: true, expired: true},
		"error: a resolution with a cancelled context":                          {resolve: true},
		"error: a resolution with an expired context":                           {resolve: true, expired: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			fx := roTNewFixture(t, roTNewHost(roTHolder, roTSample(roTHolder)))
			if tt.noRoot {
				if err := os.Remove(fx.root); err != nil {
					t.Fatal(err)
				}
			} else {
				storeOutTSeed(t, fx.root, roTName, roTRecord(fx.root, roTHolder))
				if err := os.Remove(filepath.Join(fx.root, roTName+".pid")); err != nil {
					t.Fatal(err)
				}
			}
			roTAge(t, fx.parent)
			before := roTInventory(t, fx.parent)
			var ctx context.Context
			var cancel context.CancelFunc
			want := context.Canceled
			if tt.expired {
				ctx, cancel = context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
				want = context.DeadlineExceeded
			} else {
				ctx, cancel = context.WithTimeout(t.Context(), roTOpLimit)
				cancel()
			}
			defer cancel()
			if tt.resolve {
				got, err := fx.resolveReadOnly(t, ctx, roTPort)
				if got.Class != Unknown || got.Record != (procinfo.Record{}) {
					t.Errorf("ResolveReadOnly with an ended context: %+v; want Unknown with no record", got)
				}
				switch {
				case tt.expired && (err != nil || got.Cause != "timeout"):
					t.Errorf("ResolveReadOnly with a passed deadline: %v, cause %q; want a timeout refusal and no error", err, got.Cause)
				case !tt.expired && !errors.Is(err, want):
					t.Errorf("ResolveReadOnly with a cancelled context: %v; want an error matching %v", err, want)
				}
				if samples, queries := fx.host.calls(); samples != 0 || queries != 0 {
					t.Errorf("ResolveReadOnly with an ended context made %d identity samples and %d listener queries; want none", samples, queries)
				}
			} else {
				got, err := fx.readReadOnly(t, ctx, roTName)
				if !errors.Is(err, want) || got != (procinfo.Record{}) {
					t.Errorf("ReadAuthoritativeReadOnly with an ended context = %+v, %v; want the zero record and an error matching %v", got, err, want)
				}
				if tt.noRoot && errors.Is(err, fs.ErrNotExist) {
					t.Errorf("ReadAuthoritativeReadOnly with an ended context on a missing state root: %v; the context's error precedes the missing root", err)
				}
			}
			if n := fx.looked(); n != 0 {
				t.Errorf("the call looked at the entry %d times; an ended context precedes every look", n)
			}
			if diff := gocmp.Diff(before, roTInventory(t, fx.parent)); diff != "" {
				t.Errorf("the call changed the state root or its parent (-before +after):\n%s", diff)
			}
		})
	}
}

// TestResolveReadOnlyInvalidRequest decides that a request the read-only reads cannot answer, an invalid record name,
// a state root that is not clean, or port zero, is refused with an error matching its sentinel before any look at the
// entry and any evidence call, with no record, no definitive owner and nothing changed: the store's complete step log
// is empty (no step at any entry), no process-evidence method was called (identity, listener, table and existence all
// counted), and a resolution's class beside its error is Unknown.
func TestResolveReadOnlyInvalidRequest(t *testing.T) {
	tests := map[string]struct {
		resolve bool
		name    string
		port    uint16
		// unclean replaces the state root by an unclean spelling of it.
		unclean bool
		want    error
	}{
		"error: a record read of a name with a path": {name: "../" + roTName, want: fs.ErrInvalid},
		"error: a record read of an empty name":      {name: "", want: fs.ErrInvalid},
		"error: a record read in an unclean root":    {name: roTName, unclean: true, want: procinfo.ErrStateRoot},
		"error: a resolution of port zero":           {resolve: true, name: roTName, port: 0, want: fs.ErrInvalid},
		"error: a resolution in an unclean root":     {resolve: true, name: roTName, port: roTPort, unclean: true, want: procinfo.ErrStateRoot},
		"error: a resolution of a name with a path":  {resolve: true, name: "../" + roTName, port: roTPort, want: fs.ErrInvalid},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			fx, _ := roTRecordsComplete(t)
			if tt.unclean {
				fx.auth.Records.Root = fx.root + string(filepath.Separator) + "."
			}
			roTAge(t, fx.parent)
			before := roTInventory(t, fx.parent)
			if tt.resolve {
				got := roTRun(t, fx, "ResolveReadOnly", roTCtx(t, roTOpLimit), func(ctx context.Context) roTResolved {
					owner, err := fx.auth.ResolveReadOnly(ctx, tt.name, tt.port)
					return roTResolved{owner, err}
				})
				if !errors.Is(got.err, tt.want) || got.owner.Class != Unknown || got.owner.Record != (procinfo.Record{}) {
					t.Errorf("ResolveReadOnly(%q, %d) = %+v, %v; want an error matching %v beside an Unknown owner with no record", tt.name, tt.port, got.owner, got.err, tt.want)
				}
			} else {
				got, err := fx.readReadOnly(t, roTCtx(t, roTOpLimit), tt.name)
				if !errors.Is(err, tt.want) || got != (procinfo.Record{}) {
					t.Errorf("ReadAuthoritativeReadOnly(%q) = %+v, %v; want the zero record and an error matching %v", tt.name, got, err, tt.want)
				}
			}
			if steps := fx.seen(); len(steps) != 0 {
				t.Errorf("the store reported the steps %v; an invalid request is refused before any step at any entry", steps)
			}
			if n := fx.host.evidence(); n != 0 {
				t.Errorf("the call made %d process-evidence calls; an invalid request is refused before any", n)
			}
			if diff := gocmp.Diff(before, roTInventory(t, fx.parent)); diff != "" {
				t.Errorf("the call changed the state root or its parent (-before +after):\n%s", diff)
			}
		})
	}
}

// roTOutcome is what a read-only call gave, reduced to what the consistency row judges: an error, or the Owner or
// the record it returned.
type roTOutcome struct {
	Failed bool
	Owner  Owner
	Record procinfo.Record
}

// TestResolveReadOnlySnapshotIsConsistent decides what the read-only reads give when the record entry changes between
// a read and its re-check.
//
// Single replacement: an undisturbed call must first give the expected answer and report at least two looks at the
// entry (none, or one, is a distinct failure: the instrumentation was not exercised, or nothing was re-checked); the
// entry is then replaced before each later look in turn, and a replacement that never happened is a distinct failure.
// The outcome is an error, or the record now stored, or (for the resolution) the holder not established; never the
// replaced record, and never a verdict on one record returned with another, the same process's re-publication
// included. A re-publication of the same bytes is no change.
//
// Churn: the entry is replaced by a record never seen before ahead of every look after the first, so every round is
// invalidated; the outcome is the fail-closed one, an error or the holder not established, never a record, old or new,
// and an undisturbed call is not enough to pass: fewer than two looks is the distinct failure again. Identical churn
// republishes the same bytes ahead of every look after the first: byte equality is the rule, so the read settles on
// that record within ReadOnlyLooks looks, however often the entry is replaced. Both churn modes run on virtual time
// (testing/synctest), so no time passes while a loop spins and only the look bound can end one.
//
// A resolution that returns an error carries class Unknown and no record. Every call stays within the declared bound:
// ReadOnlyLooks looks for a record read, twice that for a resolution unless the entry says otherwise.
func TestResolveReadOnlySnapshotIsConsistent(t *testing.T) {
	other := func(root string) procinfo.Record { return roTRecord(root, roTOther) }
	regenerated := func(root string) procinfo.Record {
		r := roTRecord(root, roTHolder)
		r.Generation = "generation-2"
		return r
	}
	relaunched := func(root string) procinfo.Record {
		r := roTRecord(root, roTHolder)
		r.Generation = "generation-2"
		r.StartToken = "2b1c0f9e-6d1a-4c0b-9a51-1f2e3d4c5b6a/990701"
		return r
	}
	same := func(root string) procinfo.Record { return roTRecord(root, roTHolder) }
	failed := roTOutcome{Failed: true}
	unestablished := roTOutcome{Owner: roTNotEstablished(roTHolder)}
	tests := map[string]struct {
		resolve bool
		// replacement is the record the entry is replaced with; churn replaces it ahead of every look after the first,
		// with a record never seen before ("changed") or with the original's very bytes ("identical").
		replacement func(root string) procinfo.Record
		churn       string
		// bound, when set, replaces the declared bound of the call.
		bound int
		// allowed returns the outcomes the contract allows, given the replacement.
		allowed func(replacement procinfo.Record) []roTOutcome
	}{
		"success: a record read across a publication for another process": {
			replacement: other,
			allowed:     func(r procinfo.Record) []roTOutcome { return []roTOutcome{failed, {Record: r}} },
		},
		"success: a record read across a re-publication of the same process with a new generation": {
			replacement: regenerated,
			allowed:     func(r procinfo.Record) []roTOutcome { return []roTOutcome{failed, {Record: r}} },
		},
		"success: a record read across a re-publication of the same number with a new start token": {
			replacement: relaunched,
			allowed:     func(r procinfo.Record) []roTOutcome { return []roTOutcome{failed, {Record: r}} },
		},
		"success: a record read across a re-publication of the same bytes": {
			replacement: same,
			allowed:     func(r procinfo.Record) []roTOutcome { return []roTOutcome{{Record: r}} },
		},
		"success: a resolution across a publication for another process": {
			resolve: true, replacement: other,
			allowed: func(procinfo.Record) []roTOutcome { return []roTOutcome{failed, unestablished} },
		},
		"success: a resolution across a re-publication of the same process with a new generation": {
			resolve: true, replacement: regenerated,
			allowed: func(r procinfo.Record) []roTOutcome {
				return []roTOutcome{failed, unestablished, {Owner: roTOurs(roTHolder, r)}}
			},
		},
		"success: a resolution across a re-publication of the same number with a new start token": {
			resolve: true, replacement: relaunched,
			allowed: func(procinfo.Record) []roTOutcome { return []roTOutcome{failed, unestablished} },
		},
		"success: a resolution across a re-publication of the same bytes": {
			resolve: true, replacement: same,
			allowed: func(r procinfo.Record) []roTOutcome { return []roTOutcome{{Owner: roTOurs(roTHolder, r)}} },
		},
		"error: a record read of an entry that changes ahead of every look": {
			churn:   "changed",
			allowed: func(procinfo.Record) []roTOutcome { return []roTOutcome{failed} },
		},
		"error: a resolution of an entry that changes ahead of every look": {
			resolve: true, churn: "changed",
			allowed: func(procinfo.Record) []roTOutcome { return []roTOutcome{failed, unestablished} },
		},
		"success: a record read of an entry republished with identical bytes ahead of every look": {
			churn: "identical", bound: ReadOnlyLooks,
			allowed: func(r procinfo.Record) []roTOutcome { return []roTOutcome{{Record: r}} },
		},
		"success: a resolution of an entry republished with identical bytes ahead of every look": {
			resolve: true, churn: "identical", bound: ReadOnlyLooks,
			allowed: func(r procinfo.Record) []roTOutcome { return []roTOutcome{{Owner: roTOurs(roTHolder, r)}} },
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			what, bound := "ReadAuthoritativeReadOnly", ReadOnlyLooks
			if tt.resolve {
				what, bound = "ResolveReadOnly", 2*ReadOnlyLooks
			}
			if tt.bound > 0 {
				bound = tt.bound
			}
			call := func(t *testing.T, fx *roTFixture) roTOutcome {
				t.Helper()
				if tt.resolve {
					owner, err := fx.resolveReadOnly(t, roTCtx(t, roTOpLimit), roTPort)
					if err != nil {
						if owner.Class != Unknown || owner.Record != (procinfo.Record{}) {
							t.Errorf("%s returned %+v beside its error %v; an error comes with class Unknown and no record", what, owner, err)
						}
						return roTOutcome{Failed: true}
					}
					return roTOutcome{Owner: owner}
				}
				record, err := fx.readReadOnly(t, roTCtx(t, roTOpLimit), roTName)
				if err != nil {
					if record != (procinfo.Record{}) {
						t.Errorf("%s returned %+v beside its error %v; a read that obtained no record returns the zero record", what, record, err)
					}
					return roTOutcome{Failed: true}
				}
				return roTOutcome{Record: record}
			}
			judge := func(t *testing.T, fx *roTFixture, got roTOutcome, allowed []roTOutcome) {
				t.Helper()
				if !slices.ContainsFunc(allowed, func(a roTOutcome) bool { return gocmp.Equal(a, got) }) {
					t.Errorf("%s gave an outcome the contract does not allow after %d looks at the entry:\n    got: %+v\nallowed: %+v", what, fx.looked(), got, allowed)
				}
				if n := fx.looked(); n > bound {
					t.Errorf("%s looked at the entry %d times; the declared bound is %d", what, n, bound)
				}
				if sent := fx.host.sent(); len(sent) != 0 {
					t.Errorf("%s signalled %v; it never signals", what, sent)
				}
			}
			unexercised := func(t *testing.T, mode string, looks int) {
				t.Helper()
				switch looks {
				case 0:
					t.Fatalf("instrumentation not exercised (%s): %s reported no look at %s.pid.json to the store's fault hook, so no change can be placed between its read and its re-check; every look at the entry is reported as a lookup", mode, what, roTName)
				case 1:
					t.Fatalf("nothing re-checked (%s): %s looked at %s.pid.json once; a read without the store's exclusion is re-checked", mode, what, roTName)
				}
			}
			if tt.churn != "" {
				synctest.Test(t, func(t *testing.T) {
					fx, original := roTRecordsComplete(t)
					fx.before = func(n int) {
						if n < 2 {
							return
						}
						if tt.churn == "identical" {
							// The original's very bytes, published again as a new entry.
							roTPublish(t, fx.root, original)
							return
						}
						// A record never published before, so that no two looks ever see the same bytes.
						r := roTRecord(fx.root, roTOther)
						r.Generation = fmt.Sprintf("churn-%d", n)
						roTPublish(t, fx.root, r)
					}
					got := call(t, fx)
					unexercised(t, tt.churn+" churn", fx.looked())
					judge(t, fx, got, tt.allowed(original))
				})
				return
			}
			quiet, original := roTRecordsComplete(t)
			want := roTOutcome{Record: original}
			if tt.resolve {
				want = roTOutcome{Owner: roTOurs(roTHolder, original)}
			}
			if diff := gocmp.Diff(want, call(t, quiet)); diff != "" {
				t.Fatalf("the undisturbed %s did not give the expected answer, so its trace proves nothing (-want +got):\n%s", what, diff)
			}
			looks := quiet.looked()
			unexercised(t, "single replacement", looks)
			if looks > bound {
				t.Fatalf("the undisturbed %s looked at the entry %d times; the declared bound is %d", what, looks, bound)
			}
			for k := 2; k <= looks; k++ {
				t.Run(fmt.Sprintf("replaced before look %d of %d", k, looks), func(t *testing.T) {
					fx, _ := roTRecordsComplete(t)
					replacement := tt.replacement(fx.root)
					fx.before = func(n int) {
						if n == k {
							roTPublish(t, fx.root, replacement)
						}
					}
					got := call(t, fx)
					if n := fx.looked(); n < k {
						t.Fatalf("instrumentation not exercised (single replacement): %s looked at the entry %d times, so the replacement before look %d never happened", what, n, k)
					}
					judge(t, fx, got, tt.allowed(replacement))
				})
			}
		})
	}
}

// TestResolveReadOnlyBudgetAndRetry decides the read-only resolution's budget and retry with scripted evidence and a
// pinned probe budget, each row inside a synctest bubble so that the scripted latencies order the evidence exactly, and its classes for holders no record decides, all against values the contract gives rather
// than against the ordinary Resolve: one deadline covers both inspections, so evidence that arrives after it,
// in the first inspection or in the retry, classifies nothing and the record is never looked at; an inconclusive first
// inspection is retried exactly once; a holder that changed between the inspection and its retry is not established;
// and an unresolved holder, a hidden command line, another install's Node gateway and this install's Node gateway get
// their own class, refusal and cause.
func TestResolveReadOnlyBudgetAndRetry(t *testing.T) {
	type counts struct {
		Samples, Queries int
	}
	tests := map[string]struct {
		budget time.Duration
		// host and prepare build the state; the guardian record names the holder unless prepare replaces it.
		host    func() *roTHost
		legacy  bool
		prepare func(t *testing.T, fx *roTFixture)
		want    func(root string) Owner
		// calls are the identity samples and listener queries the contract fixes, when it fixes them.
		calls *counts
		// noLook requires that the record entry was never looked at.
		noLook bool
	}{
		"error: an identity sample that arrives after the budget classifies nothing": {
			budget: 100 * time.Millisecond,
			host: func() *roTHost {
				h := roTNewHost(roTHolder, roTSample(roTHolder))
				h.identityDelays = []time.Duration{250 * time.Millisecond}
				return h
			},
			want: func(string) Owner {
				return Owner{Class: Unknown, PID: roTHolder, Reason: roTTimedOut(roTHolder, 100), Cause: "timeout"}
			},
			calls:  &counts{Samples: 1, Queries: 1},
			noLook: true,
		},
		"error: a retry whose evidence arrives after the one shared deadline classifies nothing": {
			budget: 600 * time.Millisecond,
			host: func() *roTHost {
				h := roTNewHost(roTHolder, roTSample(roTHolder))
				h.identityDelays = []time.Duration{400 * time.Millisecond, 400 * time.Millisecond}
				h.onSample = func(h *roTHost, n int) { h.inconclusive[roTHolder] = n == 1 }
				return h
			},
			want: func(string) Owner {
				return Owner{Class: Unknown, PID: roTHolder, Reason: roTTimedOut(roTHolder, 600), Cause: "timeout"}
			},
			calls:  &counts{Samples: 2, Queries: 2},
			noLook: true,
		},
		"success: an inconclusive first inspection is retried once and then classifies": {
			budget: roTBudget,
			host: func() *roTHost {
				h := roTNewHost(roTHolder, roTSample(roTHolder))
				h.onSample = func(h *roTHost, n int) { h.inconclusive[roTHolder] = n == 1 }
				return h
			},
			want:  func(root string) Owner { return roTOurs(roTHolder, roTRecord(root, roTHolder)) },
			calls: &counts{Samples: 2, Queries: 2},
		},
		"error: an identity that stays inconclusive is retried exactly once": {
			budget: roTBudget,
			host: func() *roTHost {
				h := roTNewHost(roTHolder, roTSample(roTHolder))
				h.inconclusive[roTHolder] = true
				return h
			},
			want: func(string) Owner {
				return Owner{Class: Unknown, PID: roTHolder, Reason: roTUnidentified(roTHolder), Cause: "unidentified"}
			},
			calls:  &counts{Samples: 2, Queries: 2},
			noLook: true,
		},
		"error: a holder that changed between the inspection and its retry is not established": {
			budget: roTBudget,
			host: func() *roTHost {
				h := roTNewHost(roTHolder, roTSample(roTHolder), roTSample(roTOther))
				h.onSample = func(h *roTHost, n int) {
					if n == 1 {
						// The first holder is gone when it is sampled, and the recorded process holds the port from then on.
						delete(h.live, roTHolder)
						h.holder = roTOther
					}
				}
				return h
			},
			prepare: func(t *testing.T, fx *roTFixture) {
				storeOutTSeed(t, fx.root, roTName, roTRecord(fx.root, roTOther))
			},
			want: func(string) Owner { return roTNotEstablished(roTOther) },
		},
		"success: a bound port whose holder cannot be resolved is port-owned": {
			budget: roTBudget,
			host: func() *roTHost {
				h := roTNewHost(roTHolder, roTSample(roTHolder))
				h.listener = []procinfo.Listener{{State: procinfo.ListenerUnresolved}}
				return h
			},
			want: func(string) Owner {
				return Owner{Class: PortOwned, Reason: roTUnidentified(0), Cause: "unidentified"}
			},
			calls:  &counts{Samples: 0, Queries: 1},
			noLook: true,
		},
		"error: a holder that does not expose its command line": {
			budget: roTBudget,
			host: func() *roTHost {
				h := roTNewHost(roTHolder, roTSample(roTHolder))
				h.hidden[roTHolder] = true
				return h
			},
			want: func(string) Owner {
				return Owner{Class: Unknown, PID: roTHolder, Reason: roTHiddenCommand(roTHolder), Cause: "unreadable-command"}
			},
			noLook: true,
		},
		"error: another install's Node gateway is foreign": {
			budget:  roTBudget,
			host:    func() *roTHost { return roTNewHost(roTHolder, roTNodeSample(roTHolder, roTOtherInstall)) },
			legacy:  true,
			prepare: roTRetire,
			want: func(string) Owner {
				return Owner{
					Class: Foreign, PID: roTHolder, Image: roTNode, Root: roTOtherInstall,
					Reason: fmt.Sprintf("refusing to stop PID %d on :%d; it belongs to a different install root (%s), not %s", roTHolder, roTPort, roTOtherInstall, roTThisInstall),
				}
			},
		},
		"success: this install's Node gateway is legacy": {
			budget:  roTBudget,
			host:    func() *roTHost { return roTNewHost(roTHolder, roTNodeSample(roTHolder, roTThisInstall)) },
			legacy:  true,
			prepare: roTRetire,
			want: func(string) Owner {
				return Owner{
					Class: LegacyNode, PID: roTHolder, Image: roTNode, Root: roTThisInstall,
					Reason: fmt.Sprintf("refusing to stop PID %d on :%d; it is the Node model-gateway of this install, not this gateway; stop it with its own command; left the listener untouched", roTHolder, roTPort),
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fx := roTNewFixture(t, tt.host())
				fx.auth.Probe = roTProbe(tt.budget)
				if tt.legacy {
					fx.auth.Legacy = roTLegacy
				}
				fx.seedLock()
				storeOutTSeed(t, fx.root, roTName, roTRecord(fx.root, roTHolder))
				if tt.prepare != nil {
					tt.prepare(t, fx)
				}
				got, err := fx.resolveReadOnly(t, roTCtx(t, roTOpLimit), roTPort)
				if err != nil {
					t.Errorf("ResolveReadOnly: %v; a live context gets an owner and no error", err)
				}
				if diff := gocmp.Diff(tt.want(fx.root), got); diff != "" {
					t.Errorf("ResolveReadOnly (-contract +got):\n%s", diff)
				}
				if tt.calls != nil {
					samples, queries := fx.host.calls()
					if diff := gocmp.Diff(*tt.calls, counts{samples, queries}); diff != "" {
						t.Errorf("identity samples and listener queries (-contract +got):\n%s", diff)
					}
				}
				if n := fx.looked(); tt.noLook && n != 0 {
					t.Errorf("the record entry was looked at %d times; nothing was left to classify", n)
				}
			})
		})
	}
}

// TestResolveReadOnlyGrantsNoAuthority decides that a read-only resolution grants no authority to stop, and which of
// the stop's own guards refuses when the stored state no longer grants the snapshot's record: the load under the
// store's exclusion (a record replaced by another process's publication, a record that drifted within the same
// lifetime, a retired record, a record lock another holder keeps), the decision on a fresh sample (a live sample that
// no longer matches), and the check under the exclusion just before the signal (a record replaced after the stop had
// loaded it). Each refusal signals nothing and leaves the holder alive; the guard shows in how many samples the stop
// took and in what its error names. In these fixtures the decimal mirror already agrees with the stored record, so a
// refused stop here also leaves the state root and its parent as they were; this is not a claim that a refused stop
// never writes. An unchanged record is stopped through the stop's own locked reading, which takes the record lock that
// the snapshot did not create.
func TestResolveReadOnlyGrantsNoAuthority(t *testing.T) {
	tests := map[string]struct {
		withLock bool
		// after changes the state between the snapshot and the stop.
		after func(t *testing.T, fx *roTFixture, original procinfo.Record)
		// during runs with the host's lock held before the stop's n-th own identity sample (from 1).
		during func(t *testing.T, fx *roTFixture, original procinfo.Record, n int)
		limit  time.Duration
		// want is the sentinel the refusal matches, when the contract names one; names is what its text names.
		want  []error
		names string
		// samples is how many identity samples the stop took before the guard refused.
		samples int
		// unchanged requires the state root and its parent unchanged by the stop; keeps, when set, is the record that
		// must be stored after the refused stop.
		unchanged bool
		keeps     func(original procinfo.Record) procinfo.Record
		stopped   bool
		// probeLock attempts the record lock, without blocking and through a descriptor of its own, inside the signal's
		// delivery; the stop holds its exclusion there, so the attempt must be refused as would-block.
		probeLock bool
	}{
		"error: a record replaced by another process's publication is refused by the load": {
			withLock: true,
			after: func(t *testing.T, fx *roTFixture, _ procinfo.Record) {
				storeOutTSeed(t, fx.root, roTName, roTRecord(fx.root, roTOther))
			},
			want: []error{ErrNotOwned}, names: "differs from the expected record", unchanged: true,
		},
		"error: a record that drifted within the same lifetime is refused by the load": {
			withLock: true,
			after: func(t *testing.T, fx *roTFixture, original procinfo.Record) {
				// A field outside the process number, generation and start token: only the whole-record comparison
				// tells it apart.
				drifted := original
				drifted.Version = "1.2.4"
				storeOutTSeed(t, fx.root, roTName, drifted)
			},
			want: []error{ErrNotOwned}, names: "differs from the expected record", unchanged: true,
		},
		"error: a retired record is refused by the load": {
			withLock: true,
			after:    func(t *testing.T, fx *roTFixture, _ procinfo.Record) { roTRetire(t, fx) },
			want:     []error{ErrNotOwned, fs.ErrNotExist}, unchanged: true,
		},
		"error: a record lock another holder keeps stops the load before anything is read": {
			withLock: true,
			after:    func(t *testing.T, fx *roTFixture, _ procinfo.Record) { fx.hold() },
			limit:    roTHeldLockLimit,
			names:    "its record was to be read and nothing was signalled", unchanged: true,
		},
		"error: a live sample that no longer matches is refused by the decision": {
			withLock: true,
			after: func(_ *testing.T, fx *roTFixture, _ procinfo.Record) {
				fx.host.mu.Lock()
				defer fx.host.mu.Unlock()
				id := fx.host.live[roTHolder]
				id.Birth = roTBirth.Add(time.Minute)
				fx.host.live[roTHolder] = id
			},
			want: []error{ErrNotOwned}, names: "the live process has another birth", samples: 1, unchanged: true,
		},
		"error: a record replaced after the stop loaded it is refused by the check before the signal": {
			withLock: true,
			during: func(t *testing.T, fx *roTFixture, original procinfo.Record, n int) {
				if n == 2 {
					drifted := original
					drifted.Generation = "generation-2"
					roTPublish(t, fx.root, drifted)
				}
			},
			want: []error{ErrNotOwned}, names: "was replaced before the", samples: 2,
			keeps: func(original procinfo.Record) procinfo.Record {
				drifted := original
				drifted.Generation = "generation-2"
				return drifted
			},
		},
		"success: an unchanged record is stopped through the stop's own locked reading": {
			stopped: true,
		},
		"success: the signal is delivered while the stop holds the record lock": {
			stopped: true, probeLock: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			fx := roTNewFixture(t, roTNewHost(roTHolder, roTSample(roTHolder), roTSample(roTOther)))
			if tt.withLock {
				fx.seedLock()
			}
			original := roTRecord(fx.root, roTHolder)
			storeOutTSeed(t, fx.root, roTName, original)
			snapshot, err := fx.resolveReadOnly(t, roTCtx(t, roTOpLimit), roTPort)
			if err != nil {
				t.Fatalf("ResolveReadOnly of the recorded holder: %v", err)
			}
			if diff := gocmp.Diff(roTOurs(roTHolder, original), snapshot); diff != "" {
				t.Fatalf("ResolveReadOnly of the recorded holder (-want +got):\n%s", diff)
			}
			if tt.after != nil {
				tt.after(t, fx, original)
			}
			roTAge(t, fx.parent)
			before := roTInventory(t, fx.parent)
			base, _ := fx.host.calls()
			if tt.during != nil {
				fx.host.mu.Lock()
				fx.host.onSample = func(_ *roTHost, n int) { tt.during(t, fx, original, n-base) }
				fx.host.mu.Unlock()
			}
			var probes []error
			if tt.probeLock {
				path := filepath.Join(fx.root, recordLockName)
				fx.host.mu.Lock()
				fx.host.onSignal = func() { probes = append(probes, roTTryLock(path)) }
				fx.host.mu.Unlock()
			}
			limit := roTOpLimit
			if tt.limit > 0 {
				limit = tt.limit
			}
			err = fx.stopExact(t, roTCtx(t, limit), snapshot.Record)
			after := roTInventory(t, fx.parent)
			samples, _ := fx.host.calls()
			samples -= base
			if !tt.stopped {
				if err == nil {
					t.Fatalf("StopExact with the snapshot's record succeeded; the stored state no longer grants it")
				}
				for _, want := range tt.want {
					if !errors.Is(err, want) {
						t.Errorf("StopExact: %v; want an error matching %v", err, want)
					}
				}
				if tt.names != "" && !strings.Contains(err.Error(), tt.names) {
					t.Errorf("StopExact: %v; the guard that refuses names %q", err, tt.names)
				}
				if samples != tt.samples {
					t.Errorf("the stop took %d identity samples before it refused; the guard that refuses comes after %d", samples, tt.samples)
				}
				if sent := fx.host.sent(); len(sent) != 0 {
					t.Errorf("StopExact signalled %v on the snapshot's record; want no signal", sent)
				}
				if !fx.host.alive(roTHolder) {
					t.Errorf("process %d is gone after a refused stop", roTHolder)
				}
				if tt.unchanged {
					if diff := gocmp.Diff(before, after); diff != "" {
						t.Errorf("a refused StopExact changed the state root or its parent in this fixture (-before +after):\n%s", diff)
					}
				}
				if tt.keeps != nil {
					if diff := gocmp.Diff(tt.keeps(original), roTStored(t, fx.root)); diff != "" {
						t.Errorf("stored record after the refused stop (-replacement +stored):\n%s", diff)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("StopExact of an unchanged record: %v", err)
			}
			if diff := gocmp.Diff([]roTSignal{{PID: roTHolder, Signal: syscall.SIGTERM}}, fx.host.sent()); diff != "" {
				t.Errorf("signals of the stop (-want +got):\n%s", diff)
			}
			if samples < 2 {
				t.Errorf("the stop took %d samples of the process; it decides on two of its own, not on the snapshot", samples)
			}
			if tt.probeLock {
				fx.host.mu.Lock()
				got := slices.Clone(probes)
				fx.host.mu.Unlock()
				if len(got) != 1 || !errors.Is(got[0], unix.EWOULDBLOCK) {
					t.Errorf("lock attempts inside the signal's delivery: %v; want exactly one, refused as would-block, because the final check and the signal run under the store's exclusion", got)
				}
			}
			lock := filepath.Join(filepath.Base(fx.root), recordLockName)
			if _, ok := before[lock]; ok {
				t.Errorf("the record lock file existed before the stop; the read-only resolution must not create it")
			}
			if e, ok := after[lock]; !ok || e.Kind != "file" || e.Mode.Perm()&0o077 != 0 || e.Mode.Perm()&0o600 != 0o600 {
				t.Errorf("record lock file after the stop: %+v (present %t); the stop takes the store's exclusion, creating a regular file of mode 0600", e, ok)
			}
			for _, file := range []string{roTName + ".pid.json", roTName + ".pid"} {
				if e, ok := after[filepath.Join(filepath.Base(fx.root), file)]; ok {
					t.Errorf("%s is still present after the stop: %+v; the record of a stopped process is retired", file, e)
				}
			}
		})
	}
}

// TestResolveStillRepairsOwnerRecords pins the existing resolver: Resolve reads the record under the store's exclusion,
// creating a missing record lock file as a regular file of mode 0600, and that read repairs a missing or stale decimal
// mirror to the record's process number; the record itself is not written and nothing else is added.
func TestResolveStillRepairsOwnerRecords(t *testing.T) {
	tests := map[string]struct {
		withLock bool
		prepare  func(t *testing.T, root string)
	}{
		"success: a missing decimal mirror is written": {
			withLock: true,
			prepare: func(t *testing.T, root string) {
				if err := os.Remove(filepath.Join(root, roTName+".pid")); err != nil {
					t.Fatal(err)
				}
			},
		},
		"success: a stale decimal mirror is rewritten": {
			withLock: true,
			prepare:  func(t *testing.T, root string) { storeOutTWrite(t, root, roTName+".pid", "999") },
		},
		"success: a missing record lock file is created": {},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			fx := roTNewFixture(t, roTNewHost(roTHolder, roTSample(roTHolder), roTSample(roTOther)))
			if tt.withLock {
				fx.seedLock()
			}
			original := roTRecord(fx.root, roTHolder)
			storeOutTSeed(t, fx.root, roTName, original)
			if tt.prepare != nil {
				tt.prepare(t, fx.root)
			}
			roTAge(t, fx.parent)
			before := roTInventory(t, fx.parent)
			got, err := fx.resolve(t, roTCtx(t, roTOpLimit))
			if err != nil {
				t.Fatalf("Resolve: %v", err)
			}
			if diff := gocmp.Diff(roTOurs(roTHolder, original), got); diff != "" {
				t.Errorf("Resolve of the recorded holder (-want +got):\n%s", diff)
			}
			after := roTInventory(t, fx.parent)
			state := filepath.Base(fx.root)
			record := filepath.Join(state, roTName+".pid.json")
			if diff := gocmp.Diff(before[record], after[record]); diff != "" {
				t.Errorf("Resolve wrote the authoritative record (-before +after):\n%s", diff)
			}
			mirror := filepath.Join(state, roTName+".pid")
			data, err := os.ReadFile(filepath.Join(fx.parent, mirror))
			if err != nil || string(data) != strconv.Itoa(roTHolder) {
				t.Errorf("decimal mirror after Resolve: %q, %v; want %q", data, err, strconv.Itoa(roTHolder))
			}
			if e := after[mirror]; e.Kind != "file" || e.Mode.Perm()&0o077 != 0 || e.Mode.Perm()&0o600 != 0o600 {
				t.Errorf("decimal mirror after Resolve: %+v; want a regular file of mode 0600", e)
			}
			lock := filepath.Join(state, recordLockName)
			if e, ok := after[lock]; !ok || e.Kind != "file" || e.Size != 0 || e.Mode.Perm()&0o077 != 0 || e.Mode.Perm()&0o600 != 0o600 {
				t.Errorf("record lock file after Resolve: %+v (present %t); want an empty regular file of mode 0600", e, ok)
			}
			want := slices.Sorted(maps.Keys(before))
			want = append(want, mirror, lock)
			slices.Sort(want)
			want = slices.Compact(want)
			if diff := gocmp.Diff(want, slices.Sorted(maps.Keys(after))); diff != "" {
				t.Errorf("entries after Resolve (-want +got): only the mirror and the record lock file may be added:\n%s", diff)
			}
		})
	}
}
