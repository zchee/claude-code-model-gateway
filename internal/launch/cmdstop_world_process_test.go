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

//go:build process && (linux || darwin)

package launch_test

import (
	"bytes"
	"context"
	"crypto/rand"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/controlauth"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor"
)

// The simulated processes of the stop rows carry process numbers that no kernel assigns: Linux never assigns a number
// above 4194304 and Darwin none above 99999, while a record accepts any number up to 2147483647. A stop that bypassed
// the evidence the test supplies and signalled one of these numbers itself would reach no process at all. A row whose
// point is that a holder survives uses a native stand-in it started instead, whose real number is the evidence.
const (
	cmdStopTGuardianPID    = 1900000011
	cmdStopTShimPID        = 1900000012
	cmdStopTProxyPID       = 1900000013
	cmdStopTReplacementPID = 1900000021
	cmdStopTHolderPID      = 1900000031
	cmdStopTChildPID       = 1900000041
)

const (
	// cmdStopTExe is the recorded executable of the supervisor and the worker; cmdStopTProxyExe the proxy's.
	cmdStopTExe      = "/opt/model-gateway/bin/model-gateway"
	cmdStopTProxyExe = "/opt/model-gateway/bin/claude-code-proxy"
	// cmdStopTProxyPort is the proxy record's port; no socket is opened for it, only its evidence is simulated.
	cmdStopTProxyPort = 18765
	// cmdStopTThisRoot and cmdStopTOtherRoot are the install roots the Node-gateway predicate of the rows names.
	cmdStopTThisRoot  = "/opt/model-gateway"
	cmdStopTOtherRoot = "/srv/foreign-install/model-gateway"
	// cmdStopTTokenA, cmdStopTTokenB and cmdStopTTokenC are start tokens of three different lifetimes.
	cmdStopTTokenA = procinfo.StartToken("5d3c2b1a-0f9e-4d8c-8b7a-6f5e4d3c2b1a/1001")
	cmdStopTTokenB = procinfo.StartToken("5d3c2b1a-0f9e-4d8c-8b7a-6f5e4d3c2b1a/2002")
	cmdStopTTokenC = procinfo.StartToken("5d3c2b1a-0f9e-4d8c-8b7a-6f5e4d3c2b1a/3003")
	// cmdStopTUnconfirmed is the fixed result after a proven self-stop, without its prefix and final period.
	cmdStopTUnconfirmed = "stop completion unconfirmed"
	// cmdStopTWatchdog only aborts a stop that never returns; it is never evidence about the product. The rows that
	// wait out the thirty-second observation deadline use cmdStopTLongWatchdog.
	cmdStopTWatchdog     = 45 * time.Second
	cmdStopTLongWatchdog = 90 * time.Second
	// cmdStopTJoinLimit bounds the wait, when a row ends, for a stop call that its watchdog abandoned and cancelled.
	cmdStopTJoinLimit = 30 * time.Second
	// cmdStopTDecoyLimit bounds each handshake with a native stand-in. The stand-in's own alarm ends it after its short
	// life; a row that needs it alive at the end releases it well inside that life.
	cmdStopTDecoyLimit = 10 * time.Second
	// cmdStopTRetryWindow is how long a self-stop fixture keeps the public port bound after its stop action ran, so
	// that a stop that repeats its request would reach the same listener again.
	cmdStopTRetryWindow = 2 * time.Second
	// cmdStopTMaxRead bounds every read of a file the stop wrote: the journal, the marker, the records and the mirror.
	cmdStopTMaxRead = 2 << 20
	// cmdStopTRecordLock is the store's retained record lock in the state root.
	cmdStopTRecordLock = "process-records.lock"
	// cmdStopTFixtureLockLimit bounds a fixture's wait for the record lock; cmdStopTFixtureLockRetry is its retry
	// interval. A fixture never waits on the lock without this bound.
	cmdStopTFixtureLockLimit = 5 * time.Second
	cmdStopTFixtureLockRetry = 10 * time.Millisecond
)

// cmdStopTBirth is the birth of every simulated process; records carry its legacy start text.
var cmdStopTBirth = time.Date(2026, time.November, 30, 9, 15, 42, 0, time.Local)

var cmdStopTImage = procinfo.Image{Path: cmdStopTExe, Device: 64769, Inode: 4242}

// cmdStopTProc is one simulated process.
type cmdStopTProc struct {
	id procinfo.Identity
	// stubborn makes the process ignore every signal.
	stubborn bool
	// port is a port the process holds alone; its exit releases it.
	port uint16
}

// cmdStopTSignal is one delivery the stop asked for through Authority.Signal.
type cmdStopTSignal struct {
	PID    int
	Signal string
}

// cmdStopTCall is one evidence call the stop made, with the time it started.
type cmdStopTCall struct {
	at   time.Time
	kind string
	pid  int
	port uint16
	// deadline is the deadline of the context the call was made under, zero when it had none.
	deadline time.Time
}

// cmdStopTHost answers the evidence calls of the stop: the classification's, the stop primitive's and the command's
// own samples all go through it. Every evidence call and every signal is logged. The hooks run before the answer,
// without the lock, in the caller's goroutine; nth counts the calls for that pid or port from one.
type cmdStopTHost struct {
	mu         sync.Mutex
	procs      map[int]*cmdStopTProc
	listeners  map[uint16]procinfo.Listener
	signals    []cmdStopTSignal
	calls      []cmdStopTCall
	identities map[int]int
	ports      map[uint16]int
	onIdentity func(pid, nth int)
	onListener func(port uint16, nth int)
	onSignal   func(pid int, sig os.Signal)
	// tokenless makes every identity sample of these numbers succeed without a start token.
	tokenless map[int]bool
	// pendingExit ends a process right after the sample that is being answered, so that this sample still shows it.
	pendingExit map[int]bool
	// journal reads the state root's journal; every delivery must follow its own request event immediately, and a
	// delivery that does not is kept in misplaced.
	journal   func() ([]cmdStopTEvent, error)
	misplaced []string
}

func cmdStopTNewHost() *cmdStopTHost {
	return &cmdStopTHost{procs: map[int]*cmdStopTProc{}, listeners: map[uint16]procinfo.Listener{}, identities: map[int]int{}, ports: map[uint16]int{}, tokenless: map[int]bool{}, pendingExit: map[int]bool{}}
}

func (h *cmdStopTHost) logCall(ctx context.Context, kind string, pid int, port uint16) {
	deadline, _ := ctx.Deadline()
	h.calls = append(h.calls, cmdStopTCall{at: time.Now(), kind: kind, pid: pid, port: port, deadline: deadline})
}

func (h *cmdStopTHost) Identity(ctx context.Context, pid int) (procinfo.Identity, error) {
	h.mu.Lock()
	h.logCall(ctx, "identity", pid, 0)
	h.identities[pid]++
	nth, hook := h.identities[pid], h.onIdentity
	h.mu.Unlock()
	if hook != nil {
		hook(pid, nth)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	p, ok := h.procs[pid]
	if !ok {
		return procinfo.Identity{}, os.ErrNotExist
	}
	id := p.id
	id.Argv = slices.Clone(p.id.Argv)
	if h.tokenless[pid] {
		id.StartToken = ""
	}
	if h.pendingExit[pid] {
		delete(h.pendingExit, pid)
		h.exitLocked(pid)
	}
	return id, nil
}

func (h *cmdStopTHost) Table(ctx context.Context) (map[int]procinfo.Identity, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.logCall(ctx, "table", 0, 0)
	table := map[int]procinfo.Identity{}
	for pid, p := range h.procs {
		table[pid] = p.id
	}
	return table, nil
}

func (h *cmdStopTHost) Alive(ctx context.Context, pid int) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.logCall(ctx, "alive", pid, 0)
	_, ok := h.procs[pid]
	return ok, nil
}

func (h *cmdStopTHost) ListenerEvidence(ctx context.Context, port uint16) (procinfo.Listener, error) {
	h.mu.Lock()
	h.logCall(ctx, "listener", 0, port)
	h.ports[port]++
	nth, hook := h.ports[port], h.onListener
	h.mu.Unlock()
	if hook != nil {
		hook(port, nth)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if l, ok := h.listeners[port]; ok {
		return l, nil
	}
	return procinfo.Listener{State: procinfo.ListenerAbsent}, nil
}

// signal is the Authority's delivery. A process that is not stubborn ends at once on a terminate or a kill, and the
// port it held is released with it. The journal's last entry at that moment must be this process's request event.
func (h *cmdStopTHost) signal(_ context.Context, id procinfo.Identity, sig os.Signal) error {
	var misplaced string
	if h.journal != nil {
		events, err := h.journal()
		switch {
		case err != nil:
			misplaced = fmt.Sprintf("the journal could not be read at the %v to PID %d: %v", sig, id.PID, err)
		case len(events) == 0:
			misplaced = fmt.Sprintf("the %v to PID %d was delivered with an empty journal, want its request event first", sig, id.PID)
		default:
			last := events[len(events)-1]
			if !strings.HasSuffix(last.Event, "-stop-requested") || last.Child == nil || last.Child.PID != id.PID {
				misplaced = fmt.Sprintf("the %v to PID %d followed the journal entry %+v, want its own request event immediately before it", sig, id.PID, last)
			}
		}
	}
	h.mu.Lock()
	h.signals = append(h.signals, cmdStopTSignal{PID: id.PID, Signal: sig.String()})
	if misplaced != "" {
		h.misplaced = append(h.misplaced, misplaced)
	}
	if p, ok := h.procs[id.PID]; ok && !p.stubborn && (sig == syscall.SIGTERM || sig == syscall.SIGKILL) {
		h.exitLocked(id.PID)
	}
	hook := h.onSignal
	h.mu.Unlock()
	if hook != nil {
		hook(id.PID, sig)
	}
	return nil
}

// exitLocked ends a simulated process and releases the port it held; h.mu is held.
func (h *cmdStopTHost) exitLocked(pid int) {
	if p, ok := h.procs[pid]; ok && p.port != 0 {
		delete(h.listeners, p.port)
	}
	delete(h.procs, pid)
}

func (h *cmdStopTHost) add(p *cmdStopTProc) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.procs[p.id.PID] = p
}

// exit ends a simulated process as if it had exited on its own.
func (h *cmdStopTHost) exit(pid int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.exitLocked(pid)
}

// exitAfterSample ends pid right after the sample being answered.
func (h *cmdStopTHost) exitAfterSample(pid int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pendingExit[pid] = true
}

func (h *cmdStopTHost) setTokenless(pid int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.tokenless[pid] = true
}

func (h *cmdStopTHost) hold(port uint16, l procinfo.Listener) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.listeners[port] = l
}

func (h *cmdStopTHost) delivered() []cmdStopTSignal {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.signals)
}

// after returns the evidence calls that started after tc, except those about exceptPID.
func (h *cmdStopTHost) after(tc time.Time, exceptPID int) []cmdStopTCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	var late []cmdStopTCall
	for _, c := range h.calls {
		if c.at.After(tc) && (exceptPID == 0 || c.pid != exceptPID) {
			late = append(late, c)
		}
	}
	return late
}

// listenerCalls returns how often the listener evidence of port was asked for so far.
func (h *cmdStopTHost) listenerCalls(port uint16) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.ports[port]
}

// callLog returns every evidence call so far, in order.
func (h *cmdStopTHost) callLog() []cmdStopTCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.calls)
}

// cmdStopTHook is one change a row plants at a named point of the stop; a row whose hook never fired, or fired at the
// wrong point, is inconclusive and fails.
type cmdStopTHook struct {
	name  string
	fired bool
	wrong string
}

// cmdStopTSelfStop is one call of the self-stop exchange the stop made.
type cmdStopTSelfStop struct {
	err      error
	returned time.Time
}

// cmdStopTWorld is one stop row's state root, simulated host and public listener.
type cmdStopTWorld struct {
	t     *testing.T
	state string
	// root is the state root's descriptor, opened before the stop runs and kept until the row ends. Every record the
	// fixtures publish, replace, remove or read, and every file they plant or inspect, is reached through it.
	root *os.Root
	host *cmdStopTHost
	// recordLock is the store's retained record lock, opened once through root before the stop runs, with its
	// identity in recordLockInfo; a fixture that changes a record holds the store's exclusion on this descriptor, and
	// recordLockTurn gives it to one fixture at a time, since a flock does not exclude its own open file description.
	recordLock     *os.File
	recordLockInfo fs.FileInfo
	recordLockTurn chan struct{}
	// published holds, by file name, an open descriptor of every record file the fixture published and still owns,
	// with its identity. The descriptor keeps the file's inode allocated, so the identity cannot pass to another file
	// while it authorizes a replacement or removal; an entry is retired when the fixture unlinks or replaces its
	// file. publishedMu guards the map.
	publishedMu sync.Mutex
	published   map[string]cmdStopTOwned
	// fence is an open descriptor of the start fence's file, pinned before the stop runs, and fenceInfo its identity;
	// both are nil once a fixture planted a directory at its name.
	fence     *os.File
	fenceInfo fs.FileInfo
	// public is the row's loopback listener; its port is the public port. Only a self-stop fixture serves it; the
	// row closes it to release the port.
	public      net.Listener
	port        uint16
	closeOnce   sync.Once
	output, log bytes.Buffer
	errw        bytes.Buffer
	// firstEvidence records the stop marker's state at the first evidence call of the stop.
	firstMu       sync.Mutex
	firstSeen     bool
	firstMarker   bool
	firstMarkerOK error

	mu      sync.Mutex
	hooks   []*cmdStopTHook
	pending []chan struct{}
	timers  []*time.Timer
	// selfStops is every call of the self-stop exchange; onSelfStop runs right after each returns.
	selfStops  []cmdStopTSelfStop
	selfCalls  int
	onSelfStop func(err error)
}

func cmdStopTNewWorld(t *testing.T) *cmdStopTWorld {
	t.Helper()
	state, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(state)
	if err != nil {
		t.Fatal(err)
	}
	// Registered first, so that it runs last: after every blocker is released and every stop call is joined.
	t.Cleanup(func() { _ = root.Close() })
	var cfg net.ListenConfig
	public, err := cfg.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	w := &cmdStopTWorld{t: t, state: state, root: root, host: cmdStopTNewHost(), recordLockTurn: make(chan struct{}, 1), published: map[string]cmdStopTOwned{}, public: public, port: uint16(public.Addr().(*net.TCPAddr).Port)}
	w.pinRecordLock()
	w.pinFence()
	// Registered before the join, so that it runs after every stop call ended or was given up on.
	t.Cleanup(func() {
		w.publishedMu.Lock()
		defer w.publishedMu.Unlock()
		for name, owned := range w.published {
			_ = owned.f.Close()
			delete(w.published, name)
		}
	})
	w.host.journal = w.events
	t.Cleanup(w.join)
	t.Cleanup(w.release)
	t.Cleanup(func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		for _, timer := range w.timers {
			timer.Stop()
		}
	})
	return w
}

// release closes the public listener once; a dial of the port is refused afterwards.
func (w *cmdStopTWorld) release() {
	w.closeOnce.Do(func() { _ = w.public.Close() })
}

// releaseAfter returns an action that releases the public port d after it runs.
func (w *cmdStopTWorld) releaseAfter(d time.Duration) func() {
	return func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.timers = append(w.timers, time.AfterFunc(d, w.release))
	}
}

// join waits for every stop call the row started, within cmdStopTJoinLimit each; a call that has not ended by then
// is reported as not returned, never as joined.
func (w *cmdStopTWorld) join() {
	w.mu.Lock()
	pending := slices.Clone(w.pending)
	w.mu.Unlock()
	for _, done := range pending {
		timer := time.NewTimer(cmdStopTJoinLimit)
		select {
		case <-done:
		case <-timer.C:
			w.t.Errorf("the call did not return: a stop call had not ended %v after the row ended and cancelled it, so it is not joined", cmdStopTJoinLimit)
		}
		timer.Stop()
	}
}

// hook registers a planted change; check fails the row unless it fired at its point.
func (w *cmdStopTWorld) hook(name string) *cmdStopTHook {
	w.mu.Lock()
	defer w.mu.Unlock()
	h := &cmdStopTHook{name: name}
	w.hooks = append(w.hooks, h)
	return h
}

func (w *cmdStopTWorld) fire(h *cmdStopTHook, wrong string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if wrong != "" {
		h.wrong = wrong
		return
	}
	h.fired = true
}

// observeFirst keeps the stop marker's state at the first evidence call.
func (w *cmdStopTWorld) observeFirst() {
	w.firstMu.Lock()
	defer w.firstMu.Unlock()
	if w.firstSeen {
		return
	}
	w.firstSeen = true
	w.firstMarker, w.firstMarkerOK = w.markerPresent()
}

func (w *cmdStopTWorld) legacy(argv []string) (root, current string, ours bool) {
	for _, arg := range argv {
		if strings.HasSuffix(arg, "/bin/model-gateway.js") {
			root := filepath.Dir(filepath.Dir(arg))
			return root, cmdStopTThisRoot, root == cmdStopTThisRoot
		}
	}
	return "", cmdStopTThisRoot, false
}

// selfStop is the Gateway's StopSelf: the real exchange, counted, with its result and return time kept.
func (w *cmdStopTWorld) selfStop(ctx context.Context, port uint16, token string) (int, error) {
	w.mu.Lock()
	w.selfCalls++
	w.mu.Unlock()
	pid, err := ownership.StopSelf(ctx, port, token)
	w.mu.Lock()
	w.selfStops = append(w.selfStops, cmdStopTSelfStop{err: err, returned: time.Now()})
	hook := w.onSelfStop
	w.mu.Unlock()
	if hook != nil {
		hook(err)
	}
	return pid, err
}

// selfStopCalls returns how often the stop entered the exchange and what each call returned.
func (w *cmdStopTWorld) selfStopCalls() (int, []cmdStopTSelfStop) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.selfCalls, slices.Clone(w.selfStops)
}

// gateway returns the Gateway under test for the world. Every evidence call is routed through the simulated host,
// every signal through its log, and the self-stop through the counting wrapper of the real exchange.
func (w *cmdStopTWorld) gateway() launch.Gateway {
	h := w.host
	authority := ownership.Authority{Records: ownership.Store{Root: w.state}, Processes: cmdStopTObserved{h: h, first: w.observeFirst}, Signal: h.signal, Legacy: w.legacy}
	return launch.Gateway{
		StateDir:      w.state,
		PublicPort:    w.port,
		Executable:    cmdStopTExe,
		StableCommand: cmdStopTExe,
		Version:       "0.50.0",
		Authority:     authority,
		Lock:          lifecycle.Lock{StateDir: w.state, PID: os.Getpid(), Host: "cmdstop-test"},
		Shim:          shimstate.Reader{Authority: authority, Processes: authority.Processes, PublicPort: w.port, HealthPort: w.port, Warn: &w.errw},
		StopSelf:      w.selfStop,
		Log:           &w.log,
		Output:        &w.output,
		Error:         &w.errw,
	}
}

// cmdStopTObserved forwards to the host and records the marker's state at the first call.
type cmdStopTObserved struct {
	h     *cmdStopTHost
	first func()
}

func (o cmdStopTObserved) Identity(ctx context.Context, pid int) (procinfo.Identity, error) {
	o.first()
	return o.h.Identity(ctx, pid)
}

func (o cmdStopTObserved) Table(ctx context.Context) (map[int]procinfo.Identity, error) {
	o.first()
	return o.h.Table(ctx)
}

func (o cmdStopTObserved) Alive(ctx context.Context, pid int) (bool, error) {
	o.first()
	return o.h.Alive(ctx, pid)
}

func (o cmdStopTObserved) ListenerEvidence(ctx context.Context, port uint16) (procinfo.Listener, error) {
	o.first()
	return o.h.ListenerEvidence(ctx, port)
}

// record is the published record of name for a process of pid with token.
func (w *cmdStopTWorld) record(name string, pid int, token procinfo.StartToken) procinfo.Record {
	r := procinfo.Record{
		PID:        pid,
		StartedAt:  procinfo.LegacyStart(cmdStopTBirth),
		StateRoot:  w.state,
		Generation: "generation-" + strconv.Itoa(pid) + "-" + string(token[len(token)-4:]),
		Version:    "0.50.0",
		Image:      cmdStopTImage,
		StartToken: token,
	}
	switch name {
	case "guardian":
		r.Role, r.Command, r.Port = "supervisor", cmdStopTExe+" serve-shim", w.port
	case "shim":
		r.Role, r.Command = "worker", cmdStopTExe+" serve-worker"
	case "proxy":
		r.Role, r.Command, r.Port = "proxy", cmdStopTProxyExe+" --port "+strconv.Itoa(cmdStopTProxyPort), cmdStopTProxyPort
		r.Image = procinfo.Image{Path: cmdStopTProxyExe, Device: 64769, Inode: 4343}
	default:
		w.t.Fatalf("fixture error: no record shape for %q", name)
	}
	return r
}

// live is the simulated process a record names, as a sample shows it.
func (w *cmdStopTWorld) live(r procinfo.Record) *cmdStopTProc {
	p := &cmdStopTProc{id: procinfo.Identity{
		PID:        r.PID,
		ParentPID:  1,
		Argv:       strings.Fields(r.Command),
		Birth:      cmdStopTBirth,
		Image:      procinfo.ImageEvidence{Image: r.Image, DirectFromExecutable: true},
		StartToken: r.StartToken,
	}}
	if r.Role != "worker" {
		p.port = r.Port
	}
	return p
}

// publish stores r as the record name before the stop runs.
func (w *cmdStopTWorld) publish(name string, r procinfo.Record) {
	w.t.Helper()
	if err := w.publishRecord(name, r); err != nil {
		w.t.Fatalf("fixture error: publish %s: %v", name, err)
	}
}

// pinRecordLock opens the store's record lock through the root's descriptor, creating it as the store would, checks
// that it is a regular file and keeps the descriptor and its identity until the row ends.
func (w *cmdStopTWorld) pinRecordLock() {
	t := w.t
	t.Helper()
	f, err := w.root.OpenFile(cmdStopTRecordLock, os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0o600)
	if err != nil {
		t.Fatalf("fixture error: open the record lock: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })
	info, err := f.Stat()
	switch {
	case err != nil:
		t.Fatalf("fixture error: inspect the record lock: %v", err)
	case !info.Mode().IsRegular():
		t.Fatalf("fixture error: the record lock is a %v, not a regular file", info.Mode().Type())
	}
	w.recordLock, w.recordLockInfo = f, info
}

// takeRecordLock takes the store's exclusion on the pinned record lock, after checking that the name still names the
// pinned file. Every attempt, an interrupted one included, is made before one absolute deadline, set
// cmdStopTFixtureLockLimit ahead, for another fixture and for the stop alike: a fixture that cannot take the lock by
// then reports it instead of waiting on. The release gives the lock up and returns the fixture's turn; an unlock that fails keeps the turn, so
// that no fixture takes a lock that may still be held, and is returned.
func (w *cmdStopTWorld) takeRecordLock() (release func() error, err error) {
	deadline := time.Now().Add(cmdStopTFixtureLockLimit)
	timer := time.NewTimer(cmdStopTFixtureLockLimit)
	defer timer.Stop()
	select {
	case w.recordLockTurn <- struct{}{}:
	case <-timer.C:
		return nil, fmt.Errorf("another fixture held the record lock for %v", cmdStopTFixtureLockLimit)
	}
	turn := func() { <-w.recordLockTurn }
	info, err := w.root.Lstat(cmdStopTRecordLock)
	switch {
	case err != nil:
		turn()
		return nil, fmt.Errorf("inspect the record lock: %w", err)
	case !os.SameFile(info, w.recordLockInfo):
		turn()
		return nil, errors.New("the record lock is no longer the file the fixture pinned before the stop")
	}
	fd := int(w.recordLock.Fd())
	for {
		if !time.Now().Before(deadline) {
			turn()
			return nil, fmt.Errorf("the record lock could not be taken within %v", cmdStopTFixtureLockLimit)
		}
		err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB)
		switch {
		case err == nil:
			return sync.OnceValue(func() error {
				if err := cmdStopTUnlock(fd, deadline.Add(cmdStopTFixtureLockLimit)); err != nil {
					return fmt.Errorf("fixture error: give up the record lock: %w; the fixture's turn is kept", err)
				}
				turn()
				return nil
			}), nil
		case errors.Is(err, unix.EINTR):
			continue
		case !errors.Is(err, unix.EWOULDBLOCK):
			turn()
			return nil, fmt.Errorf("lock the record lock: %w", err)
		}
		select {
		case <-timer.C:
			turn()
			return nil, fmt.Errorf("the stop held the record lock for %v", cmdStopTFixtureLockLimit)
		case <-time.After(cmdStopTFixtureLockRetry):
		}
	}
}

// cmdStopTUnlock gives up a flock on fd, retrying an interrupted call only before deadline.
func cmdStopTUnlock(fd int, deadline time.Time) error {
	for {
		err := unix.Flock(fd, unix.LOCK_UN)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("unlock interrupted until its deadline: %w", err)
		}
	}
}

// cmdStopTOwned is a file the fixture made and still owns: an open descriptor of it and its identity.
type cmdStopTOwned struct {
	f    *os.File
	info fs.FileInfo
}

// sameEntry requires that name, looked up without following a link, is the file info identifies.
func (w *cmdStopTWorld) sameEntry(name string, info fs.FileInfo) error {
	got, err := w.root.Lstat(name)
	switch {
	case err != nil:
		return fmt.Errorf("inspect %s: %w", name, err)
	case !os.SameFile(got, info):
		return fmt.Errorf("%s no longer names the file the fixture created", name)
	}
	return nil
}

// removeStaged removes the staged entry only once it is verified to still be the file the fixture created; otherwise
// it leaves the entry alone and reports why.
func (w *cmdStopTWorld) removeStaged(staged string, made fs.FileInfo) error {
	if err := w.sameEntry(staged, made); err != nil {
		return fmt.Errorf("the staged entry is left in place: %w", err)
	}
	return w.root.Remove(staged)
}

// expectFixtureFile requires that name is absent or is the file the fixture last made under that name, holding want
// when want is not nil. It runs under the record lock.
func (w *cmdStopTWorld) expectFixtureFile(name string, want []byte) error {
	info, err := w.root.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect %s: %w", name, err)
	}
	w.publishedMu.Lock()
	owned, ok := w.published[name]
	w.publishedMu.Unlock()
	if !ok || !os.SameFile(info, owned.info) {
		return fmt.Errorf("%s is not the file the fixture published", name)
	}
	data, err := cmdStopTReadRegular(w.root, name, owned.info)
	if err != nil {
		return err
	}
	if want != nil && !bytes.Equal(data, want) {
		return fmt.Errorf("%s holds %q, not the fixture's publication %q", name, data, want)
	}
	return nil
}

// writeFixtureFile publishes data as name through the root's descriptor: a staged entry is created exclusively, its
// identity is taken from the open descriptor, it is written and synced, the staged name is verified to still be that
// file and it is renamed over name. The descriptor stays open as the fixture's ownership of the publication, and the
// ownership of the file it replaced is retired. A staged entry whose identity cannot be established, or that no
// longer names the created file, is left alone and the fixture fails. It runs under the record lock.
func (w *cmdStopTWorld) writeFixtureFile(name string, data []byte) error {
	staged := ".cmdstop-staged-" + name
	f, err := w.root.OpenFile(staged, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return fmt.Errorf("stage %s: %w", name, err)
	}
	made, err := f.Stat()
	if err != nil {
		return errors.Join(fmt.Errorf("stage %s: the created file's identity cannot be established, so the staged entry is left in place: %w", name, err), f.Close())
	}
	_, werr := f.Write(data)
	if err := errors.Join(werr, f.Sync()); err != nil {
		return errors.Join(fmt.Errorf("stage %s: %w", name, err), w.removeStaged(staged, made), f.Close())
	}
	if err := w.sameEntry(staged, made); err != nil {
		return errors.Join(fmt.Errorf("publish %s: %w; the staged entry is left in place", name, err), f.Close())
	}
	if err := w.root.Rename(staged, name); err != nil {
		return errors.Join(fmt.Errorf("publish %s: %w", name, err), w.removeStaged(staged, made), f.Close())
	}
	w.publishedMu.Lock()
	old, replaced := w.published[name]
	w.published[name] = cmdStopTOwned{f: f, info: made}
	w.publishedMu.Unlock()
	if replaced {
		return old.f.Close()
	}
	return nil
}

// unlinkOwned removes name, which the caller verified to be the fixture's own publication, and retires its
// ownership once the unlink succeeded.
func (w *cmdStopTWorld) unlinkOwned(name string) error {
	if err := w.root.Remove(name); err != nil {
		return err
	}
	w.publishedMu.Lock()
	owned, ok := w.published[name]
	delete(w.published, name)
	w.publishedMu.Unlock()
	if ok {
		return owned.f.Close()
	}
	return nil
}

// publishRecord stores r as the record name and its decimal mirror through the root's descriptor, under the store's
// exclusion. It replaces only an absent entry or the fixture's own earlier publication.
func (w *cmdStopTWorld) publishRecord(name string, r procinfo.Record) (err error) {
	if err := r.Validate(w.state); err != nil {
		return err
	}
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	release, err := w.takeRecordLock()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, release()) }()
	if err := errors.Join(w.expectFixtureFile(name+".pid.json", nil), w.expectFixtureFile(name+".pid", nil)); err != nil {
		return err
	}
	if err := w.writeFixtureFile(name+".pid.json", data); err != nil {
		return err
	}
	return w.writeFixtureFile(name+".pid", []byte(strconv.Itoa(r.PID)))
}

// removeRecord removes the record name and its mirror through the root's descriptor, under the store's exclusion,
// after verifying that both are the fixture's own publication of expected.
func (w *cmdStopTWorld) removeRecord(name string, expected procinfo.Record) (err error) {
	data, err := json.Marshal(expected)
	if err != nil {
		return err
	}
	release, err := w.takeRecordLock()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, release()) }()
	for _, file := range []string{name + ".pid.json", name + ".pid"} {
		if _, err := w.root.Lstat(file); err != nil {
			return fmt.Errorf("inspect %s: %w", file, err)
		}
	}
	if err := errors.Join(w.expectFixtureFile(name+".pid.json", data), w.expectFixtureFile(name+".pid", []byte(strconv.Itoa(expected.PID)))); err != nil {
		return err
	}
	return errors.Join(w.unlinkOwned(name+".pid.json"), w.unlinkOwned(name+".pid"))
}

// running publishes the record name for pid and token and starts its simulated process; a supervisor or proxy holds
// its port alone. It returns the record.
func (w *cmdStopTWorld) running(name string, pid int, token procinfo.StartToken) procinfo.Record {
	w.t.Helper()
	r := w.record(name, pid, token)
	w.publish(name, r)
	p := w.live(r)
	w.host.add(p)
	if p.port != 0 {
		w.host.hold(p.port, procinfo.Listener{State: procinfo.ListenerIdentified, PID: r.PID})
	}
	return r
}

// gone publishes the record name for a process that is not running.
func (w *cmdStopTWorld) gone(name string, pid int, token procinfo.StartToken) procinfo.Record {
	w.t.Helper()
	r := w.record(name, pid, token)
	w.publish(name, r)
	return r
}

// offPort publishes a guardian record whose supervisor lives but does not hold the public port: the port is
// Unowned.
func (w *cmdStopTWorld) offPort(pid int, token procinfo.StartToken) procinfo.Record {
	w.t.Helper()
	r := w.record("guardian", pid, token)
	w.publish("guardian", r)
	p := w.live(r)
	p.port = 0
	w.host.add(p)
	return r
}

// holder makes the public port's holder a process running argv that no record of this root names.
func (w *cmdStopTWorld) holder(pid int, argv ...string) {
	w.host.add(&cmdStopTProc{id: procinfo.Identity{PID: pid, ParentPID: 1, Argv: argv, Birth: cmdStopTBirth, Image: procinfo.ImageEvidence{Image: procinfo.Image{Path: argv[0], Device: 1, Inode: 7}, DirectFromExecutable: true}, StartToken: cmdStopTTokenC}, port: w.port})
	w.host.hold(w.port, procinfo.Listener{State: procinfo.ListenerIdentified, PID: pid})
}

// token writes this root's control token and returns it.
func (w *cmdStopTWorld) token() string {
	w.t.Helper()
	token, err := controlauth.EnsureToken(filepath.Join(w.state, "control-token"), rand.Reader)
	if err != nil {
		w.t.Fatalf("fixture error: control token: %v", err)
	}
	return token
}

// otherToken returns a valid control token of another state root.
func (w *cmdStopTWorld) otherToken() string {
	w.t.Helper()
	other, err := filepath.EvalSymlinks(w.t.TempDir())
	if err != nil {
		w.t.Fatal(err)
	}
	token, err := controlauth.EnsureToken(filepath.Join(other, "control-token"), rand.Reader)
	if err != nil {
		w.t.Fatalf("fixture error: control token: %v", err)
	}
	return token
}

// stored reads the record name as the stop left it, directly through the root's descriptor: bounded, without
// following a link and without taking the record lock, so that a stop that returned with the lock held cannot hold
// the row. It is called only after the stop is known to have returned. Only "no such file" is absence; any other
// error, a record that does not decode or one that is not valid for this root fails the row.
func (w *cmdStopTWorld) stored(name string) (procinfo.Record, bool) {
	w.t.Helper()
	data, err := cmdStopTReadRegular(w.root, name+".pid.json", nil)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return procinfo.Record{}, false
	case err != nil:
		w.t.Fatalf("read the stored record %s: %v", name, err)
	}
	var r procinfo.Record
	if err := json.Unmarshal(data, &r); err != nil {
		w.t.Fatalf("the stored record %s %q does not decode: %v", name, data, err)
	}
	if err := r.Validate(w.state); err != nil {
		w.t.Fatalf("the stored record %s is not valid: %v", name, err)
	}
	return r, true
}

// cmdStopTReadRegular reads the regular file name through root: it is opened without following a final link and
// without blocking on a special file, its type is checked on the open descriptor, and the read is bounded by its size
// plus one. A missing file is reported as an error matching fs.ErrNotExist; when want is not nil, the open file must
// be that file.
func cmdStopTReadRegular(root *os.Root, name string, want fs.FileInfo) ([]byte, error) {
	f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	switch {
	case err != nil:
		return nil, err
	case !info.Mode().IsRegular():
		return nil, fmt.Errorf("%s is a %v, not a regular file", name, info.Mode().Type())
	case want != nil && !os.SameFile(info, want):
		return nil, fmt.Errorf("%s is no longer the file the fixture made", name)
	case info.Size() > cmdStopTMaxRead:
		return nil, fmt.Errorf("%s holds %d bytes, more than the %d a row reads", name, info.Size(), cmdStopTMaxRead)
	}
	data, err := io.ReadAll(io.LimitReader(f, info.Size()+1))
	switch {
	case err != nil:
		return nil, err
	case int64(len(data)) != info.Size():
		return nil, fmt.Errorf("%s changed size while it was read (%d bytes, %d expected)", name, len(data), info.Size())
	}
	return data, nil
}

// cmdStopTEvent is the part of a journal entry the stop rows compare; the timestamp is not compared.
type cmdStopTEvent struct {
	Event     string         `json:"event"`
	Component string         `json:"component,omitzero"`
	PID       int            `json:"pid,omitzero"`
	Outcome   string         `json:"outcome,omitzero"`
	Signal    string         `json:"signal,omitzero"`
	Child     *cmdStopTChild `json:"child,omitzero"`
}

type cmdStopTChild struct {
	Component string `json:"component"`
	PID       int    `json:"pid"`
}

// events reads the state root's journal strictly through the root's descriptor: only a missing logs directory or
// journal is an empty journal; any other lookup error, a non-regular file, a line without its line end or a line
// that is not one event is an error.
func (w *cmdStopTWorld) events() ([]cmdStopTEvent, error) {
	return cmdStopTReadJournal(w.root)
}

func cmdStopTReadJournal(root *os.Root) ([]cmdStopTEvent, error) {
	info, err := root.Lstat("logs")
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, nil
	case err != nil:
		return nil, err
	case !info.IsDir():
		return nil, fmt.Errorf("logs is a %v, not a directory", info.Mode().Type())
	}
	data, err := cmdStopTReadRegular(root, "logs/lifecycle.jsonl", nil)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, nil
	case err != nil:
		return nil, err
	case len(data) == 0:
		return nil, nil
	case data[len(data)-1] != '\n':
		return nil, errors.New("the journal's last line has no line end")
	}
	var events []cmdStopTEvent
	for line := range bytes.SplitSeq(data[:len(data)-1], []byte("\n")) {
		var e cmdStopTEvent
		if err := json.Unmarshal(line, &e); err != nil {
			return nil, fmt.Errorf("journal line %q: %w", line, err)
		}
		if e.Event == "" {
			return nil, fmt.Errorf("journal line %q names no event", line)
		}
		events = append(events, e)
	}
	return events, nil
}

// journal returns the state root's journal entries in file order and fails the row when it cannot be read strictly.
func (w *cmdStopTWorld) journal() []cmdStopTEvent {
	w.t.Helper()
	events, err := w.events()
	if err != nil {
		w.t.Fatalf("read the journal: %v", err)
	}
	return events
}

// requested is the journal entry of the stop's intent to ask for the stop of component's process pid.
func cmdStopTRequested(component string, pid int) cmdStopTEvent {
	return cmdStopTEvent{Event: "stop-" + component + "-stop-requested", Component: "controller", PID: os.Getpid(), Signal: "SIGTERM", Child: &cmdStopTChild{Component: component, PID: pid}}
}

// cmdStopTOwnerUnknown is the journal entry of a refused stop of an unidentified holder.
func cmdStopTOwnerUnknown() cmdStopTEvent {
	return cmdStopTEvent{Event: "stop-owner-unknown", Component: "stop", PID: os.Getpid(), Outcome: "owner-unknown"}
}

// markerPresent inspects the stop marker through the root's descriptor: only "no such file" is absence, and a present
// marker is a regular file holding one JSON object with its stoppedAt.
func (w *cmdStopTWorld) markerPresent() (bool, error) {
	data, err := cmdStopTReadRegular(w.root, "intentionally-stopped.json", nil)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return false, nil
	case err != nil:
		return true, err
	}
	var marker struct {
		StoppedAt string `json:"stoppedAt"`
	}
	if err := json.Unmarshal(data, &marker); err != nil {
		return true, fmt.Errorf("the stop marker %q is not a stop record: %w", data, err)
	}
	if marker.StoppedAt == "" {
		return true, fmt.Errorf("the stop marker %q has no stoppedAt", data)
	}
	return true, nil
}

// pinFence makes the start fence's file through the root's descriptor when the world is made, before any open
// watch and any stop, as the fence itself would (it creates the file once and never replaces or removes it), and
// keeps its identity. A row that plants a directory at the name removes the pinned file first.
func (w *cmdStopTWorld) pinFence() {
	t := w.t
	t.Helper()
	f, err := w.root.OpenFile("worker-start.lock", os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0o600)
	if err != nil {
		t.Fatalf("fixture error: make the start fence's file: %v", err)
	}
	// The descriptor stays open until the row ends, so that the pinned identity cannot pass to another file.
	t.Cleanup(func() {
		if w.fence != nil {
			_ = w.fence.Close()
		}
	})
	info, err := f.Stat()
	switch {
	case err != nil:
		_ = f.Close()
		t.Fatalf("fixture error: inspect the start fence's file: %v", err)
	case !info.Mode().IsRegular():
		_ = f.Close()
		t.Fatalf("fixture error: the start fence is a %v, not a regular file", info.Mode().Type())
	}
	w.fence, w.fenceInfo = f, info
}

// fenceHeld reports whether some holder has the start fence, by one nonblocking exclusive flock on a fresh open file
// description of the fence file, opened through the root's descriptor without following a link or blocking. The
// opened file must be the file pinned before the stop.
func (w *cmdStopTWorld) fenceHeld() (bool, error) {
	if w.fenceInfo == nil {
		return false, errors.New("no start fence file was pinned before the stop")
	}
	f, err := w.root.OpenFile("worker-start.lock", os.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	switch {
	case err != nil:
		return false, err
	case !info.Mode().IsRegular():
		return false, fmt.Errorf("the start fence is a %v, not a regular file", info.Mode().Type())
	case !os.SameFile(info, w.fenceInfo):
		return false, errors.New("the start fence's file is no longer the file pinned before the stop")
	}
	deadline := time.Now().Add(cmdStopTFixtureLockLimit)
	for {
		if !time.Now().Before(deadline) {
			return false, fmt.Errorf("the attempt on the start fence was interrupted until its %v deadline", cmdStopTFixtureLockLimit)
		}
		err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		switch {
		case errors.Is(err, unix.EINTR):
			continue
		case errors.Is(err, unix.EWOULDBLOCK):
			return true, nil
		case err != nil:
			return false, err
		}
		return false, cmdStopTUnlock(int(f.Fd()), deadline)
	}
}

// cmdStopTPlant is a directory a fixture made through the root's descriptor, with the identities of the directory and
// of every entry it put into it.
type cmdStopTPlant struct {
	name    string
	dir     fs.FileInfo
	entries map[string]fs.FileInfo
	content map[string]string
}

// plant makes the directory name through the root's descriptor and puts the given regular files into it.
func (w *cmdStopTWorld) plant(name string, files map[string]string) *cmdStopTPlant {
	w.t.Helper()
	if name == "worker-start.lock" {
		// The fence file pinned when the world was made gives way to the planted directory, once verified to be it.
		info, err := w.root.Lstat(name)
		if err != nil || !os.SameFile(info, w.fenceInfo) {
			w.t.Fatalf("fixture error: the start fence's name is not the file pinned when the world was made (%v)", err)
		}
		if err := w.root.Remove(name); err != nil {
			w.t.Fatalf("fixture error: remove the pinned start fence file: %v", err)
		}
		// The pinned file is unlinked: its ownership is retired.
		err = w.fence.Close()
		w.fence, w.fenceInfo = nil, nil
		if err != nil {
			w.t.Fatalf("fixture error: close the pinned start fence file: %v", err)
		}
	}
	if err := w.root.Mkdir(name, 0o700); err != nil {
		w.t.Fatalf("fixture error: plant %s: %v", name, err)
	}
	// The directory and every entry stay open until the row ends, so that the identities the verification compares
	// cannot pass to other files.
	d, err := w.root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_DIRECTORY, 0)
	if err != nil {
		w.t.Fatalf("fixture error: open the planted %s: %v", name, err)
	}
	w.t.Cleanup(func() { _ = d.Close() })
	dir, err := d.Stat()
	if err != nil {
		w.t.Fatalf("fixture error: the planted %s's identity cannot be established: %v", name, err)
	}
	if err := w.sameEntry(name, dir); err != nil {
		w.t.Fatalf("fixture error: %v", err)
	}
	p := &cmdStopTPlant{name: name, dir: dir, entries: map[string]fs.FileInfo{}, content: files}
	for entry, content := range files {
		path := name + "/" + entry
		f, err := w.root.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o600)
		if err != nil {
			w.t.Fatalf("fixture error: plant %s: %v", path, err)
		}
		w.t.Cleanup(func() { _ = f.Close() })
		info, err := f.Stat()
		if err != nil {
			w.t.Fatalf("fixture error: the planted %s's identity cannot be established: %v", path, err)
		}
		if _, err := f.WriteString(content); err != nil {
			w.t.Fatalf("fixture error: plant %s: %v", path, err)
		}
		p.entries[entry] = info
	}
	return p
}

// verifyPlant requires that the planted directory and its entries are still the fixture's own, unchanged, and that
// nothing was added to it.
func (w *cmdStopTWorld) verifyPlant(p *cmdStopTPlant) {
	t := w.t
	t.Helper()
	dir, err := w.root.Lstat(p.name)
	switch {
	case err != nil:
		t.Errorf("the planted %s: %v, want it left in place", p.name, err)
		return
	case !dir.IsDir() || !os.SameFile(dir, p.dir):
		t.Errorf("the planted directory %s was replaced, want it left unchanged", p.name)
		return
	}
	f, err := w.root.OpenFile(p.name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_DIRECTORY, 0)
	if err != nil {
		t.Errorf("open the planted %s: %v", p.name, err)
		return
	}
	opened, serr := f.Stat()
	names, rerr := f.Readdirnames(-1)
	_ = f.Close()
	switch {
	case serr != nil || rerr != nil:
		t.Errorf("list the planted %s: %v", p.name, errors.Join(serr, rerr))
		return
	case !os.SameFile(opened, p.dir):
		t.Errorf("the planted directory %s was replaced while it was listed", p.name)
		return
	}
	slices.Sort(names)
	want := slices.Sorted(func(yield func(string) bool) {
		for name := range p.entries {
			if !yield(name) {
				return
			}
		}
	})
	if !slices.Equal(want, names) {
		t.Errorf("the planted %s holds %q, want only the fixture's entries %q", p.name, names, want)
	}
	for entry, info := range p.entries {
		data, err := cmdStopTReadRegular(w.root, p.name+"/"+entry, info)
		if err != nil {
			t.Errorf("the planted %s/%s: %v", p.name, entry, err)
			continue
		}
		if got := string(data); got != p.content[entry] {
			t.Errorf("the planted %s/%s holds %q, want %q", p.name, entry, got, p.content[entry])
		}
	}
}

// cmdStopTResult is what one call of Gateway.Stop returned.
type cmdStopTResult struct {
	text     string
	err      error
	panicked any
	// returned is when Stop returned.
	returned time.Time
	// timedOut reports that the watchdog fired before Stop returned; the call was cancelled and the row joins it when
	// it ends.
	timedOut bool
}

// cmdStopTCallHandle is a running call of Gateway.Stop.
type cmdStopTCallHandle struct {
	finished chan struct{}
	result   cmdStopTResult
	cancel   context.CancelFunc
}

// begin starts one call of Stop under a context derived from ctx, in its own goroutine. A panic is kept as the
// result. The row joins the call when it ends.
func (w *cmdStopTWorld) begin(ctx context.Context) *cmdStopTCallHandle {
	ctx, cancel := context.WithCancel(ctx)
	c := &cmdStopTCallHandle{finished: make(chan struct{}), cancel: cancel}
	g := w.gateway()
	w.mu.Lock()
	w.pending = append(w.pending, c.finished)
	w.mu.Unlock()
	go func() {
		defer close(c.finished)
		defer cancel()
		defer func() {
			if p := recover(); p != nil {
				c.result.panicked = p
			}
			c.result.returned = time.Now()
		}()
		c.result.text, c.result.err = g.Stop(ctx)
	}()
	return c
}

// wait returns the call's result, or, when the watchdog fires first, cancels the call and returns a result marked
// timedOut. A result that is ready when the watchdog fires is still used. It never stops the calling goroutine.
func (c *cmdStopTCallHandle) wait(watchdog time.Duration) cmdStopTResult {
	timer := time.NewTimer(watchdog)
	defer timer.Stop()
	select {
	case <-c.finished:
		return c.result
	case <-timer.C:
		select {
		case <-c.finished:
			return c.result
		default:
		}
		c.cancel()
		return cmdStopTResult{timedOut: true}
	}
}

// run is begin and wait.
func (w *cmdStopTWorld) run(ctx context.Context, watchdog time.Duration) cmdStopTResult {
	return w.begin(ctx).wait(watchdog)
}

// cmdStopTWant is what a row expects of one stop.
type cmdStopTWant struct {
	// text is the returned text.
	text string
	// errText is the whole text of the error the stop must return, and errIs an error it must match; both empty
	// require a nil error unless errMatch is set. errMatch judges the error itself and returns why it is not the one
	// the row arranged, or the empty string.
	errText  string
	errIs    error
	errMatch func(error) string
	// output is everything the stop wrote to its Output stream.
	output string
	// journal is the whole journal after the stop.
	journal []cmdStopTEvent
	// signals is every delivery the stop asked for, in order.
	signals []cmdStopTSignal
	// records holds the expected stored record of each name; a name missing from the map must be absent.
	records map[string]procinfo.Record
	// markerAbsent requires that no stop marker was published.
	markerAbsent bool
	// noEvidence requires that the stop made no evidence call at all.
	noEvidence bool
	// plantedMarker and plantedFence are fixture directories at the marker's and the fence's names that must be left
	// as they were; the marker and fence inspections are replaced by their verification.
	plantedMarker, plantedFence *cmdStopTPlant
}

// requireReturned ends the row in its own goroutine, before anything of the world is inspected, unless the stop
// returned without a panic.
func (w *cmdStopTWorld) requireReturned(res cmdStopTResult) {
	t := w.t
	t.Helper()
	if res.timedOut {
		t.Fatalf("the call did not return: Stop did not return within its watchdog, so it was cancelled and no final state is inspected; whether it ends is checked when the row ends")
	}
	if res.panicked != nil {
		t.Fatalf("Stop panicked: %v", res.panicked)
	}
}

// check compares a stop's result and the world it left with want. A timed-out or panicked call ends the row here, in
// the row's own goroutine.
func (w *cmdStopTWorld) check(res cmdStopTResult, want cmdStopTWant) {
	t := w.t
	t.Helper()
	w.requireReturned(res)
	w.checkHooks()
	if diff := gocmp.Diff(want.text, res.text); diff != "" {
		t.Errorf("returned text mismatch (-want +got):\n%s", diff)
	}
	switch {
	case want.errMatch != nil:
		if why := want.errMatch(res.err); why != "" {
			t.Errorf("returned error = %s", why)
		}
	case want.errText == "" && want.errIs == nil:
		if res.err != nil {
			t.Errorf("returned error = %v, want nil", res.err)
		}
	default:
		if want.errIs != nil && !errors.Is(res.err, want.errIs) {
			t.Errorf("returned error = %v, want one matching %v", res.err, want.errIs)
		}
		if want.errText != "" && (res.err == nil || res.err.Error() != want.errText) {
			t.Errorf("returned error = %v, want exactly %q", res.err, want.errText)
		}
	}
	if diff := gocmp.Diff(want.output, w.output.String()); diff != "" {
		t.Errorf("Output stream mismatch (-want +got):\n%s", diff)
	}
	if res.text != "" || res.err != nil {
		if got := w.log.String(); got != "" {
			t.Errorf("Log stream = %q after a stop that did not complete, want nothing", got)
		}
	}
	if diff := gocmp.Diff(want.journal, w.journal()); diff != "" {
		t.Errorf("journal mismatch (-want +got):\n%s", diff)
	}
	if diff := gocmp.Diff(want.signals, w.host.delivered()); diff != "" {
		t.Errorf("signal deliveries mismatch (-want +got):\n%s", diff)
	}
	w.host.mu.Lock()
	misplaced := slices.Clone(w.host.misplaced)
	w.host.mu.Unlock()
	for _, m := range misplaced {
		t.Error(m)
	}
	for _, name := range []string{"guardian", "shim", "proxy"} {
		got, present := w.stored(name)
		wantRec, wantPresent := want.records[name]
		switch {
		case wantPresent && !present:
			t.Errorf("record %s is absent, want it kept as %+v", name, wantRec)
		case !wantPresent && present:
			t.Errorf("record %s = %+v, want it absent", name, got)
		case wantPresent:
			if diff := gocmp.Diff(wantRec, got); diff != "" {
				t.Errorf("record %s mismatch (-want +got):\n%s", name, diff)
			}
		}
	}
	if want.plantedMarker != nil {
		w.verifyPlant(want.plantedMarker)
	} else {
		present, err := w.markerPresent()
		switch {
		case err != nil:
			t.Errorf("inspect the stop marker: %v", err)
		case present == want.markerAbsent:
			t.Errorf("stop marker present = %v, want %v", present, !want.markerAbsent)
		}
	}
	w.firstMu.Lock()
	seen, marker, markerErr := w.firstSeen, w.firstMarker, w.firstMarkerOK
	w.firstMu.Unlock()
	switch {
	case want.noEvidence && seen:
		t.Errorf("the stop made evidence calls, want none")
	case seen && (!marker || markerErr != nil):
		t.Errorf("at the stop's first evidence call the stop marker was present = %v (inspection error %v), want it published before the classification", marker, markerErr)
	}
	if want.plantedFence != nil {
		w.verifyPlant(want.plantedFence)
	} else if held, err := w.fenceHeld(); err != nil || held {
		t.Errorf("start fence held after the stop returned = %v (%v), want it released", held, err)
	}
}

// checkHooks fails the row when a planted change never fired or met its point in the wrong place.
func (w *cmdStopTWorld) checkHooks() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, h := range w.hooks {
		switch {
		case h.wrong != "":
			w.t.Errorf("inconclusive: the planted change %q met its point in the wrong place (%s) and was not made", h.name, h.wrong)
		case !h.fired:
			w.t.Errorf("inconclusive: the planted change %q never reached its point", h.name)
		}
	}
}

// cmdStopTGateway is a self-stop fixture: supervisor.NewGateway on the world's public listener, with this or another
// root's token. Its relay answers /healthz with healthPID as the supervisor's process number. Requests are counted
// before the dispatcher sees them; an accepted connection is reported to onConn.
type cmdStopTGateway struct {
	mu         sync.Mutex
	identities int
	stopPosts  int
	actions    int
	health     int
	// onStop runs inside the dispatcher's stop action; onAcknowledged after the acknowledgment was written; before
	// runs before the dispatcher sees a request; onConn runs when a connection is accepted.
	onStop         func()
	onAcknowledged func()
	before         func(r *http.Request)
	onConn         func()
	srv            *http.Server
}

func (w *cmdStopTWorld) serveGateway(token string, healthPID int, gw *cmdStopTGateway) {
	t := w.t
	t.Helper()
	dispatcher, err := supervisor.NewGateway(supervisor.Options{
		PublicPort: int(w.port),
		Token:      token,
		Relay: http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/healthz" {
				gw.mu.Lock()
				gw.health++
				gw.mu.Unlock()
				rw.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(rw, `{"ok":true,"supervisorPid":%d,"supervisorVersion":"0.50.0"}`, healthPID)
				return
			}
			http.NotFound(rw, r)
		}),
		Stop: func() {
			gw.mu.Lock()
			gw.actions++
			gw.mu.Unlock()
			if gw.onStop != nil {
				gw.onStop()
			}
		},
		StopAcknowledged: func() {
			if gw.onAcknowledged != nil {
				gw.onAcknowledged()
			}
		},
		StartupGeneration: "cmdstop-fixture-generation",
		SignIdentity:      controlauth.SignSupervisorIdentity,
	})
	if err != nil {
		t.Fatalf("fixture error: supervisor.NewGateway: %v", err)
	}
	gw.srv = &http.Server{
		Handler: http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			// The control path is the request target up to its query, exactly as the dispatcher takes it.
			path, _, _ := strings.Cut(r.RequestURI, "?")
			gw.mu.Lock()
			switch {
			case path == "/internal/identity":
				gw.identities++
			case r.Method == http.MethodPost && path == "/internal/stop":
				gw.stopPosts++
			}
			gw.mu.Unlock()
			if gw.before != nil {
				gw.before(r)
			}
			dispatcher.ServeHTTP(rw, r)
		}),
		ConnState: func(_ net.Conn, state http.ConnState) {
			if state != http.StateNew {
				return
			}
			if gw.onConn != nil {
				gw.onConn()
			}
		},
		ReadHeaderTimeout: 5 * time.Second,
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = gw.srv.Serve(w.public)
	}()
	t.Cleanup(func() {
		_ = gw.srv.Close()
		w.release()
		<-served
	})
}

// counts returns the identity challenges, the stop requests and the health requests the fixture received.
func (gw *cmdStopTGateway) counts() (identities, stopPosts, health int) {
	gw.mu.Lock()
	defer gw.mu.Unlock()
	return gw.identities, gw.stopPosts, gw.health
}

// cmdStopTDecoy is a native stand-in a row started to stand for a process that must survive the stop. The row owns it
// from its start to its reap: it alone signals it, only through its process handle and only in the cleanup of a row
// that did not finish it, and it alone waits for it.
type cmdStopTDecoy struct {
	cmd    *exec.Cmd
	peer   *gatewaytest.NativePeer
	waited bool
}

// cmdStopTStartDecoy stages and starts a native stand-in, authenticates it as the process it started, admits it and
// waits for it to be ready. Its number is real and alive until the row releases it. The fixture's private socket
// lives under the trial's own directory in /tmp, which the trial removes when it is closed.
func cmdStopTStartDecoy(t *testing.T) *cmdStopTDecoy {
	t.Helper()
	image := os.Getenv(gatewaytest.NativeImageKey)
	if image == "" {
		t.Fatalf("infrastructure: the native fixture image is missing; run the process tier through make")
	}
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	stage, work := filepath.Join(home, "stage"), filepath.Join(home, "work")
	for _, dir := range []string{stage, work} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	env := gatewaytest.NewEnv(home, nil, nil, map[string]string{gatewaytest.NativeImageKey: image})
	trial, err := gatewaytest.PrepareNativeFixture(env, stage, gatewaytest.NativeStandIn, false)
	if err != nil {
		t.Fatalf("fixture error: PrepareNativeFixture: %v", err)
	}
	t.Cleanup(func() {
		if err := trial.Close(); err != nil {
			t.Errorf("trial Close: %v", err)
		}
	})
	path, err := trial.VerifiedPath()
	if err != nil {
		t.Fatalf("fixture error: VerifiedPath: %v", err)
	}
	d := &cmdStopTDecoy{}
	// A sibling row's fork may still hold the image's staging writer; the start retries only that refusal, on the
	// same verified image.
	if d.cmd, err = trial.StartVerified(t.Context(), &exec.Cmd{Path: path, Args: []string{path}, Env: []string{}, Dir: work}); err != nil {
		t.Fatalf("fixture error: start the stand-in: %v", err)
	}
	// Registered before the peer's cleanup, so it runs after the connection is closed: a stand-in whose connection
	// ended is already ending, and its owner waits for it before it would signal it.
	t.Cleanup(func() { d.reap(t) })
	ctx, cancel := context.WithTimeout(t.Context(), cmdStopTDecoyLimit)
	defer cancel()
	d.peer, err = trial.Accept(ctx, gatewaytest.NativeStandIn)
	if err != nil {
		t.Fatalf("infrastructure: Accept: %v (the row needs working Unix peer credentials)", err)
	}
	t.Cleanup(func() { _ = d.peer.Close() })
	if d.peer.PID() != d.cmd.Process.Pid {
		t.Fatalf("fixture error: peer process %d is not the started stand-in %d", d.peer.PID(), d.cmd.Process.Pid)
	}
	if err := d.peer.Admit(d.cmd.Process.Pid); err != nil {
		t.Fatalf("infrastructure: Admit: %v", err)
	}
	if _, err := d.peer.ReadReady(ctx); err != nil {
		t.Fatalf("infrastructure: ReadReady: %v", err)
	}
	t.Logf("stand-in PID %d admitted and ready", d.cmd.Process.Pid)
	return d
}

func (d *cmdStopTDecoy) pid() int { return d.cmd.Process.Pid }

// survived releases the stand-in and requires that it answered and then exited with status zero: a stand-in that any
// signal ended cannot answer the release and does not exit with zero.
func (d *cmdStopTDecoy) survived(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), cmdStopTDecoyLimit)
	defer cancel()
	releaseErr := d.peer.Release(ctx)
	d.waited = true
	state, waitErr := d.cmd.Process.Wait()
	switch {
	case releaseErr != nil:
		t.Errorf("the stand-in did not answer its release (%v; its status: %v), want it alive after the stop", releaseErr, state)
	case waitErr != nil:
		t.Errorf("wait for the stand-in: %v", waitErr)
	case state.ExitCode() != 0:
		t.Errorf("the stand-in ended with %v, want it to exit with status zero after its release", state)
	default:
		t.Logf("stand-in PID %d answered its release and exited with %v", d.pid(), state)
	}
}

// reap ends a stand-in the row did not finish: it waits for the exit that the closed connection causes, within the
// stand-in's own life, and kills it through its handle only when that wait fails. Every wait error is reported.
func (d *cmdStopTDecoy) reap(t *testing.T) {
	if d.waited {
		return
	}
	d.waited = true
	exited := make(chan error, 1)
	go func() {
		_, err := d.cmd.Process.Wait()
		exited <- err
	}()
	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	select {
	case err := <-exited:
		if err != nil {
			t.Errorf("wait for the stand-in: %v", err)
		}
		return
	case <-timer.C:
	}
	select {
	case err := <-exited:
		if err != nil {
			t.Errorf("wait for the stand-in: %v", err)
		}
		return
	default:
	}
	t.Errorf("the stand-in did not end after its connection closed; its owner kills it through its handle")
	if err := d.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Errorf("kill the owned stand-in: %v", err)
	}
	if err := <-exited; err != nil {
		t.Errorf("wait for the killed stand-in: %v", err)
	}
}

// lockRecords holds the store's exclusion on the record lock pinned before the stop, so that a store operation of
// the stop waits for it; it is taken before the stop runs. The release gives the lock up once.
func (w *cmdStopTWorld) lockRecords() (release func()) {
	t := w.t
	t.Helper()
	held, err := w.takeRecordLock()
	if err != nil {
		t.Fatalf("fixture error: take the record lock: %v", err)
	}
	// held is idempotent: the row's own release and the cleanup report one failure at most.
	release = func() {
		if err := held(); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(release)
	return release
}

// cmdStopTMirror is the decimal mirror of the guardian record as a fixture left it: absent, or a file the fixture
// made holding bytes.
type cmdStopTMirror struct {
	// info is the identity of the fixture's stale file; its open descriptor is kept in the world's published map.
	info  fs.FileInfo
	bytes string
}

// replaceMirror verifies that the guardian mirror is the store's mirror of the record pid (a regular file holding
// that number, opened through the root's descriptor), removes it, and, unless stale is empty, makes a new file of the
// fixture's own in its place holding stale. It reports failures as text, because it runs inside a fixture callback.
func (w *cmdStopTWorld) replaceMirror(pid int, stale string) (mirror cmdStopTMirror, err error) {
	release, err := w.takeRecordLock()
	if err != nil {
		return cmdStopTMirror{}, err
	}
	defer func() { err = errors.Join(err, release()) }()
	info, err := w.root.Lstat("guardian.pid")
	if err != nil {
		return cmdStopTMirror{}, fmt.Errorf("inspect the store's mirror: %w", err)
	}
	w.publishedMu.Lock()
	owned, ok := w.published["guardian.pid"]
	w.publishedMu.Unlock()
	if !ok || !os.SameFile(info, owned.info) {
		return cmdStopTMirror{}, errors.New("the guardian mirror is not the file the fixture published")
	}
	data, err := cmdStopTReadRegular(w.root, "guardian.pid", info)
	if err != nil {
		return cmdStopTMirror{}, fmt.Errorf("read the store's mirror: %w", err)
	}
	if string(data) != strconv.Itoa(pid) {
		return cmdStopTMirror{}, fmt.Errorf("the store's mirror holds %q, want the replacement's %d", data, pid)
	}
	if err := w.unlinkOwned("guardian.pid"); err != nil {
		return cmdStopTMirror{}, fmt.Errorf("remove the store's mirror: %w", err)
	}
	if stale == "" {
		return cmdStopTMirror{}, nil
	}
	// The stale mirror becomes the fixture's own file at the mirror's name: its descriptor stays open in published,
	// so that its identity stays its own until the row ends.
	f, err := w.root.OpenFile("guardian.pid", os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return cmdStopTMirror{}, fmt.Errorf("make the stale mirror: %w", err)
	}
	made, err := f.Stat()
	if err != nil {
		return cmdStopTMirror{}, errors.Join(fmt.Errorf("make the stale mirror: its identity cannot be established, so it is left in place: %w", err), f.Close())
	}
	if _, err := f.WriteString(stale); err != nil {
		return cmdStopTMirror{}, errors.Join(fmt.Errorf("make the stale mirror: %w", err), w.removeStaged("guardian.pid", made), f.Close())
	}
	w.publishedMu.Lock()
	w.published["guardian.pid"] = cmdStopTOwned{f: f, info: made}
	w.publishedMu.Unlock()
	return cmdStopTMirror{info: made, bytes: stale}, nil
}

// verifyMirror requires that the guardian mirror is as the fixture left it: absent, where only "no such file" proves
// absence, or the fixture's own file holding exactly its bytes.
func (w *cmdStopTWorld) verifyMirror(want cmdStopTMirror) {
	t := w.t
	t.Helper()
	info, err := w.root.Lstat("guardian.pid")
	switch {
	case want.info == nil && errors.Is(err, fs.ErrNotExist):
		return
	case want.info == nil && err == nil:
		t.Errorf("the guardian mirror exists (%v), want it left absent", info.Mode().Type())
		return
	case err != nil:
		t.Errorf("inspect the guardian mirror: %v", err)
		return
	case !os.SameFile(info, want.info):
		t.Errorf("the guardian mirror was replaced, want the fixture's stale file left in place")
		return
	}
	data, err := cmdStopTReadRegular(w.root, "guardian.pid", want.info)
	if err != nil {
		t.Errorf("read the guardian mirror: %v", err)
		return
	}
	if got := string(data); got != want.bytes {
		t.Errorf("the guardian mirror holds %q, want its bytes %q unchanged", got, want.bytes)
	}
}
