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

//go:build process && (darwin || linux)

package serveshim_test

import (
	"bufio"
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

const (
	// xroTDrainTimeout is the drain timeout, in milliseconds, of the row that lets a restart's drain deadline expire.
	// It is the window in which that row's second restart must be accepted after the row saw the deadline armed.
	xroTDrainTimeout = 4000
	// xroTRecordLimit bounds one read of the worker's pid record; a valid record is a few hundred bytes.
	xroTRecordLimit = 1 << 16
	// xroTQuickCrashes is how many quick crashes precede the crash whose replacement a restart supersedes: the
	// supervisor's pause before a replacement doubles from 50 ms with each consecutive quick crash, so the crash after
	// these seven waits 5 s for its replacement.
	xroTQuickCrashes = 7
	// xroTStartFailure starts every line the supervisor prints for a worker start that failed, an exclusive bind of
	// the fixed port that another generation still holds included.
	xroTStartFailure = "could not start the shim worker"
)

// xroTRecord is the part of a lifecycle record these rows compare. Child is nil when the record names no child.
type xroTRecord struct {
	Event   string `json:"event"`
	Outcome string `json:"outcome"`
	Signal  string `json:"signal"`
	Child   *struct {
		Component string `json:"component"`
		PID       int    `json:"pid"`
	} `json:"child"`
}

// String writes a worker record as its event and child pid, and a restart record with its outcome, its signal and
// the child it names, if any.
func (r xroTRecord) String() string {
	child := ""
	if r.Child != nil {
		child = " " + r.Child.Component + " " + strconv.Itoa(r.Child.PID)
	}
	switch r.Event {
	case "restart-worker-requested":
		return r.Event + " " + r.Outcome + child
	case "restart-worker-stop-requested":
		return r.Event + child + " " + r.Signal + " " + r.Outcome
	default:
		return r.Event + child
	}
}

// xroTRecords returns every complete record of j, in order, through the descriptors j holds, under the checks of
// xrsTJournal.records: the logs entry must still be the directory the row created and the journal entry the file it
// created, the journal at most xrsTJournalLimit bytes, and every complete line a record with an event. It does not use
// a testing.T, so a hook may call it.
func xroTRecords(j *xrsTJournal) ([]xroTRecord, error) {
	var logs unix.Stat_t
	if err := unix.Fstatat(int(j.state.Fd()), "logs", &logs, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return nil, fmt.Errorf("look up the logs directory's entry: %w", err)
	}
	if logs.Mode&unix.S_IFMT != unix.S_IFDIR || logs.Dev != j.logsID.Dev || logs.Ino != j.logsID.Ino {
		return nil, errors.New("the state directory's logs entry is no longer the directory the row created")
	}
	var named unix.Stat_t
	if err := unix.Fstatat(int(j.dir.Fd()), xrsTJournalName, &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return nil, fmt.Errorf("look up the journal's entry: %w", err)
	}
	if named.Mode&unix.S_IFMT != unix.S_IFREG || named.Dev != j.id.Dev || named.Ino != j.id.Ino {
		return nil, errors.New("the journal's entry is no longer the regular file the row created")
	}
	buf := make([]byte, xrsTJournalLimit+1)
	n, err := j.file.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("read the journal: %w", err)
	}
	if n > xrsTJournalLimit {
		return nil, fmt.Errorf("the journal holds more than %d bytes", xrsTJournalLimit)
	}
	lines := bytes.Split(buf[:n], []byte("\n"))
	var out []xroTRecord
	for i, line := range lines[:len(lines)-1] {
		var rec xroTRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			return nil, fmt.Errorf("the journal's line %d %q is not a lifecycle record: %w", i+1, line, err)
		}
		if rec.Event == "" {
			return nil, fmt.Errorf("the journal's line %d %q is a record without an event", i+1, line)
		}
		out = append(out, rec)
	}
	return out, nil
}

// xroTOrder returns the worker and restart records of recs, in order, each as its String.
func xroTOrder(recs []xroTRecord) []string {
	var out []string
	for _, rec := range recs {
		switch rec.Event {
		case "worker-started", "worker-exit", "restart-worker-requested", "restart-worker-stop-requested":
			out = append(out, rec.String())
		}
	}
	return out
}

// xroTWorker writes the record of event for the worker pid as xroTRecord.String does.
func xroTWorker(event string, pid int) string { return event + " worker " + strconv.Itoa(pid) }

// xroTState is the supervisor's state directory as a handle the row opened before Run started; the worker's pid
// record is looked up and read only through it.
type xroTState struct {
	root *os.Root
}

// shimPID returns the pid the worker's pid record names, and false when there is no record. Only "no such file"
// proves the record absent; an entry that is not a regular file, that is replaced between its lookup and its open,
// that holds more than xroTRecordLimit bytes or that does not decode is an error. It does not use a testing.T, so a
// hook may call it.
func (st *xroTState) shimPID() (int, bool, error) {
	const name = "shim.pid.json"
	before, err := st.root.Lstat(name)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return 0, false, nil
	case err != nil:
		return 0, false, fmt.Errorf("look up %s: %w", name, err)
	case !before.Mode().IsRegular():
		return 0, false, fmt.Errorf("%s is %v, not a regular file", name, before.Mode())
	}
	f, err := st.root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if errors.Is(err, fs.ErrNotExist) {
		// Removed between the lookup and the open.
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("open %s: %w", name, err)
	}
	defer func() { _ = f.Close() }()
	opened, err := f.Stat()
	if err != nil {
		return 0, false, fmt.Errorf("describe the open %s: %w", name, err)
	}
	if !os.SameFile(before, opened) {
		return 0, false, fmt.Errorf("%s was replaced between its lookup and its open", name)
	}
	data, err := io.ReadAll(io.LimitReader(f, xroTRecordLimit+1))
	if err != nil {
		return 0, false, fmt.Errorf("read %s: %w", name, err)
	}
	if len(data) > xroTRecordLimit {
		return 0, false, fmt.Errorf("%s holds more than %d bytes", name, xroTRecordLimit)
	}
	var rec struct {
		PID int `json:"pid"`
	}
	if err := json.Unmarshal(data, &rec); err != nil {
		return 0, false, fmt.Errorf("decode %s: %w", name, err)
	}
	return rec.PID, true, nil
}

// xroTAtStart is what the row saw when the supervisor was about to start a worker's process: the journal, and the pid
// the worker's pid record named, if there was one.
type xroTAtStart struct {
	records    []xroTRecord
	err        error
	shimPID    int
	shimRecord bool
	shimErr    error
}

// xroTHold holds the first call of a hook after the row armed it until free is called; every other call passes. The
// row registers free as a cleanup after the supervisor's own, so that it runs first and a failed row never leaves the
// supervisor held while it is stopped.
type xroTHold struct {
	armed   atomic.Bool
	taken   atomic.Bool
	entered chan struct{}
	release chan struct{}
	enter   func()
	free    func()
}

func xroTNewHold() *xroTHold {
	h := &xroTHold{entered: make(chan struct{}), release: make(chan struct{})}
	h.enter = sync.OnceFunc(func() { close(h.entered) })
	h.free = sync.OnceFunc(func() { close(h.release) })
	return h
}

// pass holds the call when it is the first since the row armed h.
func (h *xroTHold) pass() {
	if !h.armed.Load() || !h.taken.CompareAndSwap(false, true) {
		return
	}
	h.enter()
	<-h.release
}

// xroTWatch records what the supervisor under test does at its hooks and holds the hooks the row arms. Its hooks never
// fail the row and never use a testing.T: they record, and where they hold, wait.
type xroTWatch struct {
	j     *xrsTJournal
	state *xroTState

	mu sync.Mutex
	// launches are the times of the Launching calls, and starts what each Starting call saw, in order.
	launches []time.Time
	starts   []xroTAtStart
	// ends are the LivenessClosing and ExitObserved calls, in order, each as xroTClosing or xroTExitObserved of its
	// worker's pid.
	ends []string

	launchCheck, starting *xroTHold
	// exit holds the ExitObserved call of the worker exitPID once armed.
	exit    *xroTHold
	exitPID atomic.Int64
}

func xroTNewWatch(j *xrsTJournal, state *xroTState) *xroTWatch {
	return &xroTWatch{j: j, state: state, launchCheck: xroTNewHold(), starting: xroTNewHold(), exit: xroTNewHold()}
}

// xroTClosing and xroTExitObserved write the LivenessClosing and the ExitObserved call of the worker pid as the
// watch records them.
func xroTClosing(pid int) string      { return "liveness-closing " + strconv.Itoa(pid) }
func xroTExitObserved(pid int) string { return "exit-observed " + strconv.Itoa(pid) }

func (w *xroTWatch) hooks() serveshim.Hooks {
	return serveshim.Hooks{
		Launching: func() {
			w.mu.Lock()
			w.launches = append(w.launches, time.Now())
			w.mu.Unlock()
		},
		LaunchCheck: w.launchCheck.pass,
		Starting: func() {
			seen := xroTAtStart{}
			seen.records, seen.err = xroTRecords(w.j)
			seen.shimPID, seen.shimRecord, seen.shimErr = w.state.shimPID()
			w.mu.Lock()
			w.starts = append(w.starts, seen)
			w.mu.Unlock()
			w.starting.pass()
		},
		ExitObserved: func(pid int) {
			w.mu.Lock()
			w.ends = append(w.ends, xroTExitObserved(pid))
			w.mu.Unlock()
			if int64(pid) == w.exitPID.Load() {
				w.exit.pass()
			}
		},
		LivenessClosing: func(pid int) {
			w.mu.Lock()
			w.ends = append(w.ends, xroTClosing(pid))
			w.mu.Unlock()
		},
	}
}

// launchTimes returns the times of the Launching calls so far.
func (w *xroTWatch) launchTimes() []time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.launches)
}

// startCount returns how many Starting calls there were so far.
func (w *xroTWatch) startCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.starts)
}

// atStart returns what the Starting call of index i saw, or false when there was no such call.
func (w *xroTWatch) atStart(i int) (xroTAtStart, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if i >= len(w.starts) {
		return xroTAtStart{}, false
	}
	return w.starts[i], true
}

// endsOf returns the LivenessClosing and ExitObserved calls of the worker pid so far, in order.
func (w *xroTWatch) endsOf(pid int) []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(w.ends), func(e string) bool { return e != xroTClosing(pid) && e != xroTExitObserved(pid) })
}

// xroTRun is one row's supervisor: started with a fixed worker port, its configured worker the counting child behind
// the configured launcher, and a stable binary that runs the counting child too but greets the test on a second
// control socket, so that the socket a worker greets on tells which file it was started from. probe reads the
// supervisor's worker slot under its mutex.
type xroTRun struct {
	s          *ownedShim
	j          *xrsTJournal
	watch      *xroTWatch
	probe      *serveshim.RestartProbe
	port       int
	first      *ownedChild
	stable     string
	fromStable *stopTChildren
}

// xroTStart runs the supervisor of a row with the fixed worker port it reserves for the row and env added to the
// environment, and returns once its first worker serves, has reported and is journaled as started. Should the row
// fail, the first worker's control connection is closed before the join, so that the worker exits even when the
// supervisor no longer acts on it.
func xroTStart(t *testing.T, env map[string]string) *xroTRun {
	t.Helper()
	r := xroTLaunch(t, env, nil)
	r.first = stopTServing(t, r.s)
	t.Cleanup(func() {
		if t.Failed() {
			_ = r.first.conn.Close()
		}
	})
	if r.first.port != r.port {
		t.Fatalf("the first worker inherited port %d; want the configured port %d", r.first.port, r.port)
	}
	if !r.j.awaitStarted(t, r.first.pid, r.s.done) {
		t.FailNow()
	}
	return r
}

// xroTLaunch runs the supervisor of a row as xroTStart does and returns at once. With gate set, the supervisor's
// standard output passes through gate. The watch's holds and the gate are freed in cleanup before the supervisor is
// joined.
func xroTLaunch(t *testing.T, env map[string]string, gate *xroTReadyGate) *xroTRun {
	t.Helper()
	r := &xroTRun{j: new(xrsTJournal), probe: new(serveshim.RestartProbe), port: configuredPort(t)}
	ln, control := stopTControlSocket(t)
	r.fromStable = stopTAcceptChildren(t, ln, stopTCounting)
	state := new(xroTState)
	r.watch = xroTNewWatch(r.j, state)
	overrides := map[string]string{"CODEX_GATEWAY_WORKER_PORT": strconv.Itoa(r.port)}
	maps.Copy(overrides, env)
	prepare := func(dir string) {
		r.j.open(t, dir)
		root, err := os.OpenRoot(dir)
		if err != nil {
			t.Fatalf("test infrastructure: open the state directory: %v", err)
		}
		t.Cleanup(func() { _ = root.Close() })
		state.root = root
		r.stable = xrsTStable(xrsTHome(dir))
		xrsTWriteWorker(t, r.stable, xrsTNewer, control)
	}
	hooks := r.probe.Install(r.watch.hooks())
	if gate == nil {
		r.s = stopTStartOwned(t, overrides, hooks, prepare)
	} else {
		r.s = xroTStartGated(t, overrides, hooks, gate, prepare)
		t.Cleanup(gate.free)
	}
	// Registered after the supervisor's own cleanup, so that they run first.
	t.Cleanup(r.watch.launchCheck.free)
	t.Cleanup(r.watch.starting.free)
	t.Cleanup(r.watch.exit.free)
	return r
}

// xroTReadyPrefix starts the supervisor's readiness line; the bound port follows it.
const xroTReadyPrefix = "model-gateway shim supervisor listening on 127.0.0.1:"

// xroTReadyGate is the supervisor's standard output for a row that holds Run at its readiness line. Run writes that
// line once it serves its public listener and before it schedules the first worker's start, whose ticket it reserved
// before; the write of that line, and so Run, is held until free is called, and the bound port is sent on held.
// Every other write passes.
type xroTReadyGate struct {
	out     io.Writer
	held    chan int
	release chan struct{}
	taken   atomic.Bool
	free    func()
}

func xroTNewReadyGate() *xroTReadyGate {
	g := &xroTReadyGate{held: make(chan int, 1), release: make(chan struct{})}
	g.free = sync.OnceFunc(func() { close(g.release) })
	return g
}

func (g *xroTReadyGate) Write(p []byte) (int, error) {
	if v, ok := strings.CutPrefix(string(p), xroTReadyPrefix); ok && g.taken.CompareAndSwap(false, true) {
		port, err := strconv.Atoi(strings.TrimSuffix(v, "\n"))
		if err != nil {
			port = 0
		}
		g.held <- port
		<-g.release
	}
	return g.out.Write(p)
}

// xroTStartGated runs serveshim.Run in this process as stopTStartOwned does, with the same control socket, launcher,
// held report decision and cleanup, but with its standard output written through gate.
func xroTStartGated(t *testing.T, env map[string]string, hooks serveshim.Hooks, gate *xroTReadyGate, prepare func(state string)) *ownedShim {
	t.Helper()
	home, state, token := stopTNewState(t)
	prepare(state)
	ln, controlPath := stopTControlSocket(t)
	children := stopTAcceptChildren(t, ln, stopTCounting)
	launcher := stopTLauncher(t, home, stopTCounting)

	report := make(chan struct{})
	hooks.ReportExpiring = func() { <-report }
	// Registered before the join below, so that it runs after it.
	t.Cleanup(func() { close(report) })

	s := &ownedShim{state: state, token: token, ready: make(chan int, 1), done: make(chan struct{}), stderr: new(ownedBuffer), children: children.counting}
	overrides := map[string]string{"MODEL_GATEWAY_STATE_DIR": state}
	maps.Copy(overrides, env)
	fixture := gatewaytest.NewEnv(home, nil, map[string]string{ownedControlKey: controlPath}, overrides)
	entries := make([]string, 0, len(fixture))
	for k, v := range fixture {
		entries = append(entries, k+"="+v)
	}
	pr, pw := io.Pipe()
	gate.out = pw
	ctx, cancel := context.WithCancel(t.Context())
	s.cancel = cancel
	var watched sync.WaitGroup
	s.watched = &watched
	var watchErr error
	watched.Go(func() {
		lines := bufio.NewScanner(pr)
		for lines.Scan() {
			if v, ok := strings.CutPrefix(lines.Text(), xroTReadyPrefix); ok {
				if n, err := strconv.Atoi(v); err == nil {
					select {
					case s.ready <- n:
					default:
					}
				}
			}
		}
		watchErr = lines.Err()
		_ = pr.Close()
	})
	s.startedAt = time.Now()
	go func() {
		defer close(s.done)
		s.result = serveshim.Run(serveshim.WithHooks(ctx, hooks), serveshim.Options{
			Environment: entries, Home: func() (string, error) { return home, nil }, Executable: launcher,
			Version: fixtureVersion, Stdout: gate, Stderr: s.stderr,
		})
		s.doneAt = time.Now()
		_ = pw.Close()
	}()
	t.Cleanup(func() {
		cancel()
		if _, ok := stopTAwait(t, (<-chan struct{})(s.done), 2*stopTBound, "the return of Run after its context ended"); !ok {
			return
		}
		watched.Wait()
		if watchErr != nil {
			t.Errorf("read the supervisor's stdout: %v", watchErr)
		}
	})
	return s
}

// restartStable sends the authenticated restart that names the stable binary and requires that it is accepted.
func (r *xroTRun) restartStable(t *testing.T) {
	t.Helper()
	xrsTRestart(t, r.s, `{"script":`+xrsTString(t, r.stable)+`}`)
}

// order returns the worker and restart records of the journal, in order.
func (r *xroTRun) order(t *testing.T) []string {
	t.Helper()
	recs, err := xroTRecords(r.j)
	if err != nil {
		t.Fatal(err)
	}
	return xroTOrder(recs)
}

// fromStableBinary returns the next worker started from the stable binary, or nil once it failed the row. A worker
// that greets on the configured launcher's socket meanwhile is reported.
func (r *xroTRun) fromStableBinary(t *testing.T) *ownedChild {
	t.Helper()
	next := stopTNextCounting(t, r.fromStable.counting, r.s.done)
	if next == nil {
		select {
		case c := <-r.s.children:
			t.Errorf("worker %d was started from the configured launcher, not from the stable binary the newest restart chose", c.pid)
		default:
		}
	}
	return next
}

// noConfiguredStart fails the row when a worker greeted on the configured launcher's socket since the row last took
// one from it.
func (r *xroTRun) noConfiguredStart(t *testing.T, while string) {
	t.Helper()
	select {
	case c := <-r.s.children:
		t.Errorf("%s: worker %d was started from the configured launcher", while, c.pid)
		_ = c.conn.Close()
	default:
	}
}

// replaced checks the replacement next of the worker whose pid is old: it inherited the configured port, the supervisor was about to
// start its process (the Starting call of index start) only once the journal held old's exit record and the worker pid
// record no longer named old, and the supervisor reported no start failure, which a port still held by old would have
// caused.
func (r *xroTRun) replaced(t *testing.T, old int, next *ownedChild, start int) {
	t.Helper()
	if next.port != r.port {
		t.Errorf("the replacement %d inherited port %d; want the configured port %d", next.pid, next.port, r.port)
	}
	seen, ok := r.watch.atStart(start)
	switch {
	case !ok:
		t.Errorf("test infrastructure: the supervisor made no Starting call of index %d for the replacement %d", start, next.pid)
	case seen.err != nil:
		t.Errorf("read the journal when the replacement's process was about to start: %v", seen.err)
	case !slices.ContainsFunc(seen.records, func(rec xroTRecord) bool { return rec.String() == xroTWorker("worker-exit", old) }):
		t.Errorf("the replacement's process was about to start while the journal held no exit record of worker %d; journal then %q", old, xroTOrder(seen.records))
	}
	switch {
	case !ok:
	case seen.shimErr != nil:
		t.Errorf("read the worker pid record when the replacement's process was about to start: %v", seen.shimErr)
	case seen.shimRecord && seen.shimPID == old:
		t.Errorf("the replacement's process was about to start while the worker pid record still named worker %d", old)
	}
	if out := r.s.stderr.String(); strings.Contains(out, xroTStartFailure) {
		t.Errorf("the supervisor reported a failed worker start; stderr: %s", out)
	}
}

// awaitRecord waits until the journal holds a record whose String is want and reports whether it did; it ends early,
// failing the row, when the supervisor has stopped.
func (r *xroTRun) awaitRecord(t *testing.T, bound time.Duration, want string) bool {
	t.Helper()
	found := false
	if !stopTPoll(t, bound, "the record "+want, func() bool {
		recs, err := xroTRecords(r.j)
		if err != nil {
			t.Fatal(err)
		}
		found = slices.ContainsFunc(recs, func(rec xroTRecord) bool { return rec.String() == want })
		return found || stopTClosed(r.s.done)
	}) {
		return false
	}
	if !found {
		t.Errorf("the supervisor stopped before it journaled %s; stderr: %s", want, r.s.stderr)
	}
	return found
}

// xroTAwaitDrained waits until worker has received a drain request.
func xroTAwaitDrained(t *testing.T, worker *ownedChild) {
	t.Helper()
	if !stopTPoll(t, stopTBound, "a drain request reaching worker "+strconv.Itoa(worker.pid), func() bool {
		return xrsTCounts(t, worker)[3] != "0"
	}) {
		t.FailNow()
	}
}

// finish joins the supervisor and requires that Run returned nil after the orderly stop its cancellation made.
func (r *xroTRun) finish(t *testing.T) {
	t.Helper()
	if xrsTJoin(t, r.s) && r.s.result != nil {
		t.Errorf("Run returned %v after its context ended; want nil; stderr: %s", r.s.result, r.s.stderr)
	}
}

// xroTRequests returns the restart request records among order, in order.
func xroTRequests(order []string) []string {
	return slices.DeleteFunc(slices.Clone(order), func(e string) bool { return !strings.HasPrefix(e, "restart-worker-requested ") })
}

// xroTCrashScheduled reports whether slot holds a crash-scheduled replacement that is still pending: the timer and its
// ticket, with no worker, no launch and no exit cleanup under way.
func xroTCrashScheduled(slot serveshim.RestartSlot) bool {
	return slot.Ready && !slot.Stopped && slot.CrashTimer && slot.Pending != 0 && !slot.Immediate &&
		slot.Current == 0 && slot.Ending == 0 && !slot.Launching
}

// TestRestartOutcomes checks, through the restart route of a running supervisor, the action a restart takes in each
// state it can find the worker slot in, its journal outcome, and the worker it leads to. Every supervisor here binds
// one fixed worker port, so two generations that overlapped would fail the second one's start.
//
//   - A restart while no worker exists, no launch runs, no crash timer is armed and no exit is being cleaned up
//     journals "start" without a child and launches its choice; the start Run had reserved for its first worker
//     starts nothing.
//   - A restart while the exit of the current worker is being cleaned up journals "start" without a child; the
//     replacement starts once that cleanup ends, from the restart's choice.
//   - A restart while the replacement of a crashed worker waits for its crash pause journals "start" without a child,
//     stops and drops the crash timer and launches the replacement from the restart's choice.
//   - A restart while a launch is under way and has not passed the start fence journals "drain" without a child; that
//     attempt starts no process, and the restart's choice is launched instead.
//   - A restart while a launch has passed the start fence journals "drain" without a child; the worker that launch
//     starts is the one the restart ends, and as it never became eligible its liveness is closed at once and the
//     drain-unavailable record is journaled; its replacement runs the restart's choice.
//   - A restart of the current worker journals "drain" naming it and the worker receives a drain request; its
//     replacement runs the restart's choice.
//   - A second restart of a worker whose drain is under way journals "drain" naming it again, keeps the first
//     restart's action, and its choice, the newest one, is the replacement's.
//   - A second restart accepted for a worker whose first restart's deadline is armed leaves that action and that
//     deadline as they were, and the deadline's expiry ends the worker.
//
// Wherever a replacement starts, it inherits the fixed port, and its process is started only after the journal holds
// the exit record of the worker before it and the worker pid record no longer names that worker. The slot is read
// in-package, under the supervisor's mutex, through serveshim.RestartProbe.
//
// What these rows read of a worker's drain requests is a count at one point in time; they do not decide the form of
// a drain request, that exactly one is sent per action, or the deadline's timing. Those are decided by the landed
// rows of TestRestartDrainTransaction, TestRestartDrainTimeout and TestRestartSlots that each row names.
func TestRestartOutcomes(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		// Catches a restart that journals a drain or names a child for a slot without a worker, or that does not
		// supersede the reserved first start. The row observes the request record in the journal by the time the
		// restart's worker is about to start; that this start waits for the record is decided by TestRestartSlots
		// "success: the start an idle slot claims begins only after the request record".
		"success: a restart while no worker exists and no start is scheduled journals a start without a child and launches its choice": {xroTIdle},
		// Catches a restart that waits for, or claims a drain of, a worker whose exit was already observed, and a start
		// released before the old worker's exit cleanup or from the choice before the restart.
		"success: a restart while the old worker's exit is cleaned up journals a start without a child and its choice replaces the worker after that cleanup": {xroTEnding},
		// Catches a restart that leaves the replacement of a crashed worker to its crash timer.
		"success: a restart while a crash-scheduled replacement waits journals a start without a child and launches its choice at once": {xroTCrashPending},
		// Catches a launch that a restart superseded before the start fence but that still starts its process.
		"success: a restart while a launch waits before the start fence journals a drain without a child and that launch starts no process": {xroTBeforeFence},
		// Catches a restart whose drain is lost when the launch it claimed makes its worker current, and a drain
		// action that waits for a report that worker never gives.
		"success: a restart while an admitted launch starts its process journals a drain without a child and ends that worker": {xroTAfterFence},
		// Catches a restart of the current worker that does not name it, sends it no drain request, or replaces it
		// with the choice before the restart.
		"success: a restart of the current worker journals a drain naming it, drains it and replaces it with its choice": {xroTCurrent},
		// Catches a second restart that claims a new action for the same worker, and a replacement that runs the
		// choice of the restart that claimed the drain instead of the newest one.
		"success: a second restart of a draining worker journals a drain naming it, keeps its action and the newest choice replaces it": {xroTRepeated},
		// Catches a second restart that replaces the first restart's drain action or its deadline timer. A reset of
		// that same timer is decided by TestRestartDrainTimeout and TestRestartDrainTransaction "success: a second
		// restart after the deadline was armed neither renews it nor sends another request".
		"success: a second restart of a draining worker leaves the first restart's deadline as it was": {xroTRepeatedDeadline},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			tc.run(t)
		})
	}
}

// xroTIdle holds Run at its readiness line, which Run writes once its public listener serves and before it schedules
// the start of the first worker, whose ticket it reserved earlier: no worker exists, no launch runs, no crash timer is
// armed and no exit is being cleaned up. The restart sent then prepares the configured launch itself, journals
// "start" without a child, supersedes the reserved start and launches its choice; once Run goes on, the reserved
// start starts nothing, which the row reads once Run has returned and every task it ran has ended. A running
// supervisor has no slot without any ticket or timer: every exit leaves one or the other, so the reserved first start
// is the idle slot this row can stage.
func xroTIdle(t *testing.T) {
	gate := xroTNewReadyGate()
	r := xroTLaunch(t, nil, gate)
	port, ok := stopTAwait(t, (<-chan int)(gate.held), stopTBound, "the supervisor's readiness line")
	if !ok {
		return
	}
	r.s.public = net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	before := r.probe.Read()
	if !before.Ready || before.Stopped || before.Current != 0 || before.Ending != 0 || before.Launching || before.CrashTimer || before.Pending == 0 || !before.Immediate {
		t.Fatalf("test infrastructure: at the readiness line the slot was %+v; want no worker, no launch, no crash timer, no exit cleanup and the reserved first start", before)
	}
	if n := len(r.watch.launchTimes()); n != 0 {
		t.Fatalf("test infrastructure: the supervisor launched %d workers before its readiness line", n)
	}
	r.restartStable(t)
	if after := r.probe.Read(); after.Pending == before.Pending {
		t.Errorf("once the restart was accepted the reserved first start (ticket %d) was still pending; want it superseded", before.Pending)
	}
	if got := xroTRequests(r.order(t)); !slices.Equal(got, []string{"restart-worker-requested start"}) {
		t.Errorf("once the restart was accepted the journal held the request records %q; want one with the outcome start and no child", got)
	}
	next := r.fromStableBinary(t)
	if next == nil || !r.j.awaitStarted(t, next.pid, r.s.done) {
		return
	}
	if next.port != r.port {
		t.Errorf("the restart's worker %d inherited port %d; want the configured port %d", next.pid, next.port, r.port)
	}
	switch seen, ok := r.watch.atStart(0); {
	case !ok:
		t.Errorf("test infrastructure: the supervisor made no Starting call for the restart's worker %d", next.pid)
	case seen.err != nil:
		t.Errorf("read the journal when the restart's worker was about to start: %v", seen.err)
	case !slices.Contains(xroTOrder(seen.records), "restart-worker-requested start"):
		t.Errorf("the restart's worker was about to start while the journal held %q; want the request record first", xroTOrder(seen.records))
	}
	want := []string{"restart-worker-requested start", xroTWorker("worker-started", next.pid)}
	if diff := gocmp.Diff(want, r.order(t)); diff != "" {
		t.Errorf("worker and restart records of the journal (-want +got):\n%s", diff)
	}
	gate.free()
	r.finish(t)
	if n := r.watch.startCount(); n != 1 {
		t.Errorf("the supervisor started %d worker processes; want 1, the restart's choice", n)
	}
	if got := r.order(t); len(slices.DeleteFunc(slices.Clone(got), func(e string) bool { return !strings.HasPrefix(e, "worker-started ") })) != 1 {
		t.Errorf("once Run returned the journal held %q; want one start record, the restart's worker's", got)
	}
	if out := r.s.stderr.String(); strings.Contains(out, xroTStartFailure) {
		t.Errorf("the supervisor reported a failed worker start; stderr: %s", out)
	}
	r.noConfiguredStart(t, "once Run returned")
}

// xroTEnding holds the observation of the first worker's exit, which keeps that worker's exit cleanup from starting,
// and sends the restart while it is held. It does not decide whether the start released after the cleanup waits for
// a crash pause; TestRestartSlots "success: an ending slot's start does not wait for the crash pause" decides that.
func xroTEnding(t *testing.T) {
	r := xroTStart(t, nil)
	old := r.first
	starts := r.watch.startCount()
	r.watch.exitPID.Store(int64(old.pid))
	r.watch.exit.armed.Store(true)
	old.command(t, "exit", "closed")
	old.exited(t)
	if _, ok := stopTAwait(t, (<-chan struct{})(r.watch.exit.entered), stopTBound, "the observation of the first worker's exit"); !ok {
		return
	}
	r.restartStable(t)
	if got := r.order(t); !slices.Contains(got, "restart-worker-requested start") {
		t.Errorf("while the old worker's exit was held the journal held %q; want the restart's request record with the outcome start and no child", got)
	}
	r.watch.exit.free()
	next := r.fromStableBinary(t)
	if next == nil || !r.j.awaitStarted(t, next.pid, r.s.done) {
		return
	}
	r.replaced(t, old.pid, next, starts)
	want := []string{
		xroTWorker("worker-started", old.pid),
		"restart-worker-requested start",
		xroTWorker("worker-exit", old.pid),
		xroTWorker("worker-started", next.pid),
	}
	if diff := gocmp.Diff(want, r.order(t)); diff != "" {
		t.Errorf("worker and restart records of the journal (-want +got):\n%s", diff)
	}
	r.noConfiguredStart(t, "after the restart")
	r.finish(t)
}

// xroTCrashPending makes the workers crash quickly until the next crash's replacement waits 5 s, crashes the last
// one, and reads the supervisor's slot under its mutex until it holds that replacement's crash timer and pending
// ticket, with no worker, no launch and no exit cleanup under way; only then is the restart sent. The restart must
// journal "start" without a child and, by the time its acceptance is answered, have stopped and dropped the timer and
// superseded its ticket; its choice replaces the worker. No clock is compared: the pending state and the acceptance
// are observed.
//
// Should the timer's launch be admitted before the restart commits, the restart finds a launch under way or the worker
// it made current and journals a drain; the crash-scheduled ticket is then no longer pending when the row reads the
// slot after the acceptance. That, and a launch before the row saw the replacement pending, end the row as
// inconclusive, which is evidence neither for nor against the supervisor. A drain journaled while that ticket is still
// pending is a failure. TestRestartSlots "success: a pending
// replacement is superseded by a new immediate ticket journaled without a child" decides the slot on its own.
func xroTCrashPending(t *testing.T) {
	r := xroTStart(t, nil)
	worker := r.first
	for i := range xroTQuickCrashes {
		worker.tell(t, "crash")
		worker.exited(t)
		next := stopTNextChild(t, r.s)
		if next == nil {
			t.Fatalf("no replacement after quick crash %d", i+1)
		}
		worker = next
	}
	last := worker
	launched := len(r.watch.launchTimes())
	starts := r.watch.startCount()
	last.tell(t, "crash")
	last.exited(t)
	var pending serveshim.RestartSlot
	if !stopTPoll(t, stopTBound, "the crash-scheduled replacement of worker "+strconv.Itoa(last.pid)+" pending", func() bool {
		pending = r.probe.Read()
		return xroTCrashScheduled(pending) || len(r.watch.launchTimes()) > launched || stopTClosed(r.s.done)
	}) {
		t.FailNow()
	}
	switch {
	case stopTClosed(r.s.done):
		t.Fatalf("the supervisor stopped after worker %d crashed: %v; stderr: %s", last.pid, r.s.result, r.s.stderr)
	case !xroTCrashScheduled(pending):
		t.Fatalf("inconclusive: the crash-scheduled replacement of worker %d was launched before the row saw it pending; slot %+v", last.pid, pending)
	}
	r.restartStable(t)
	accepted := r.probe.Read()
	got := xroTRequests(r.order(t))
	drained := len(got) == 1 && strings.HasPrefix(got[0], "restart-worker-requested drain")
	switch {
	case drained && accepted.Pending != pending.Pending:
		t.Fatalf("inconclusive: the crash timer's launch was admitted before the restart committed, so the restart journaled %q; slot when the replacement was pending %+v, after the acceptance %+v", got[0], pending, accepted)
	case !slices.Equal(got, []string{"restart-worker-requested start"}):
		t.Errorf("the journal held the request records %q while the crash-scheduled ticket %d was pending; want one with the outcome start and no child", got, pending.Pending)
	}
	if accepted.CrashTimer {
		t.Errorf("once the restart was accepted the supervisor still held the crash timer of the replacement; want it stopped and dropped; slot %+v", accepted)
	}
	if accepted.Pending == pending.Pending {
		t.Errorf("once the restart was accepted the crash-scheduled ticket %d was still pending; want it superseded", pending.Pending)
	}
	next := r.fromStableBinary(t)
	if next == nil || !r.j.awaitStarted(t, next.pid, r.s.done) {
		return
	}
	r.replaced(t, last.pid, next, starts)
	want := []string{
		xroTWorker("worker-exit", last.pid),
		"restart-worker-requested start",
		xroTWorker("worker-started", next.pid),
	}
	order := r.order(t)
	if i := slices.Index(order, want[0]); i >= 0 {
		order = order[i:]
	}
	if diff := gocmp.Diff(want, order); diff != "" {
		t.Errorf("worker and restart records of the journal from the last crash on (-want +got):\n%s", diff)
	}
	r.noConfiguredStart(t, "after the restart")
	r.finish(t)
}

// xroTBeforeFence holds the replacement of the first worker before the start fence decides it and sends the restart
// while it is held. The row decides that the superseded attempt starts no process. Its count of the replacement's
// drain requests is read once, before the stop; it does not exclude an action moved to the replacement later, which
// TestRestartSlots "success: a launch not yet admitted is superseded, discarded without a failure and launched again"
// decides.
func xroTBeforeFence(t *testing.T) {
	r := xroTStart(t, nil)
	old := r.first
	starts := r.watch.startCount()
	r.watch.launchCheck.armed.Store(true)
	old.command(t, "exit", "closed")
	old.exited(t)
	if _, ok := stopTAwait(t, (<-chan struct{})(r.watch.launchCheck.entered), stopTBound, "the replacement's launch reaching the start fence"); !ok {
		return
	}
	r.restartStable(t)
	if got := r.order(t); !slices.Contains(got, "restart-worker-requested drain") {
		t.Errorf("while the launch was held before the fence the journal held %q; want the restart's request record with the outcome drain and no child", got)
	}
	r.watch.launchCheck.free()
	next := r.fromStableBinary(t)
	if next == nil || !r.j.awaitStarted(t, next.pid, r.s.done) {
		return
	}
	r.replaced(t, old.pid, next, starts)
	if n := r.watch.startCount() - starts; n != 1 {
		t.Errorf("the supervisor started %d worker processes after the first worker's exit; want 1, the restart's choice", n)
	}
	want := []string{
		xroTWorker("worker-started", old.pid),
		xroTWorker("worker-exit", old.pid),
		"restart-worker-requested drain",
		xroTWorker("worker-started", next.pid),
	}
	if diff := gocmp.Diff(want, r.order(t)); diff != "" {
		t.Errorf("worker and restart records of the journal (-want +got):\n%s", diff)
	}
	if counts := xrsTCounts(t, next); counts[3] != "0" {
		t.Errorf("by the time it was asked, the replacement %d had received %s drain requests; want 0", next.pid, counts[3])
	}
	r.noConfiguredStart(t, "after the restart")
	r.finish(t)
}

// xroTAdmittedPID returns the pid of the first worker the journal records as started after the restart's request
// record, other than old, or 0 once it failed the row.
func xroTAdmittedPID(t *testing.T, r *xroTRun, old int) int {
	t.Helper()
	recs, err := xroTRecords(r.j)
	if err != nil {
		t.Fatal(err)
	}
	requested := false
	for _, rec := range recs {
		switch {
		case rec.Event == "restart-worker-requested":
			requested = true
		case requested && rec.Event == "worker-started" && rec.Child != nil && rec.Child.PID != old:
			return rec.Child.PID
		}
	}
	t.Errorf("the journal %q records no worker started after the restart's request other than worker %d", xroTOrder(recs), old)
	return 0
}

// xroTAfterFence holds the replacement of the first worker after the start fence admitted it, immediately before its
// process starts, and sends the restart while it is held. The worker that launch starts is never told to report, so
// it never becomes eligible.
//
// The row decides that worker's end from the supervisor alone: the journal's start, drain-unavailable and exit
// records of its pid, and the supervisor's LivenessClosing call for that pid before its ExitObserved call. The
// worker's greeting is not required: the supervisor signals it exitWait, 3 s, after closing its liveness pipe, and a
// worker that has not greeted the test by then ends without a greeting. Only when it did greet are its inherited port
// and its farewell's drain count checked, and a count of zero from a worker never told to serve is not proof that no
// exchange was attempted; TestRestartDrainTransaction "error: a worker that never became eligible is disconnected at
// once and is never published eligible later" decides that.
func xroTAfterFence(t *testing.T) {
	r := xroTStart(t, nil)
	old := r.first
	starts := r.watch.startCount()
	r.watch.starting.armed.Store(true)
	old.command(t, "exit", "closed")
	old.exited(t)
	if _, ok := stopTAwait(t, (<-chan struct{})(r.watch.starting.entered), stopTBound, "the admitted replacement's start"); !ok {
		return
	}
	r.restartStable(t)
	if got := r.order(t); !slices.Contains(got, "restart-worker-requested drain") {
		t.Errorf("while the admitted launch was held the journal held %q; want the restart's request record with the outcome drain and no child", got)
	}
	r.watch.starting.free()
	next := r.fromStableBinary(t)
	if next == nil || !r.j.awaitStarted(t, next.pid, r.s.done) {
		return
	}
	admitted := xroTAdmittedPID(t, r, old.pid)
	if admitted == 0 || admitted == next.pid {
		if admitted == next.pid {
			t.Errorf("the first worker started after the restart's request was the stable binary's %d; want the admitted launch's worker first", next.pid)
		}
		return
	}
	r.replaced(t, admitted, next, starts+1)
	// The admitted worker's start record and its drain-unavailable record each follow the request record and precede
	// its exit record; their order between themselves is not fixed here.
	started := xroTWorker("worker-started", admitted)
	unavailable := "restart-worker-stop-requested worker " + strconv.Itoa(admitted) + " liveness drain-unavailable"
	want := []string{
		xroTWorker("worker-started", old.pid),
		xroTWorker("worker-exit", old.pid),
		"restart-worker-requested drain",
		started,
		unavailable,
		xroTWorker("worker-exit", admitted),
		xroTWorker("worker-started", next.pid),
	}
	got := r.order(t)
	if i, j := slices.Index(got, unavailable), slices.Index(got, started); i >= 0 && j == i+1 {
		got[i], got[j] = got[j], got[i]
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("worker and restart records of the journal, the admitted worker's start and drain-unavailable records taken in either order (-want +got):\n%s", diff)
	}
	if diff := gocmp.Diff([]string{xroTClosing(admitted), xroTExitObserved(admitted)}, r.watch.endsOf(admitted)); diff != "" {
		t.Errorf("the supervisor's liveness close and exit observation of the admitted worker %d, in order (-want +got):\n%s", admitted, diff)
	}
	greeted := false
	for drained := false; !drained; {
		select {
		case c := <-r.s.children:
			if c.pid != admitted {
				t.Errorf("after the restart worker %d was started from the configured launcher", c.pid)
				_ = c.conn.Close()
				continue
			}
			greeted = true
			xroTAdmittedSaid(t, c, r.port)
		default:
			drained = true
		}
	}
	if !greeted {
		t.Logf("conditional, not observed in this run: the admitted worker %d had not greeted the test when the row looked; its port and its drain count are not checked", admitted)
	}
	r.finish(t)
}

// xroTAdmittedSaid checks what the admitted worker c said, as far as it said it before it ended: the port it
// inherited, and, in its farewell, that it received no drain request.
func xroTAdmittedSaid(t *testing.T, c *ownedChild, port int) {
	t.Helper()
	switch {
	case c.unpublished:
		t.Logf("conditional, not observed in this run: the admitted worker %d ended before it published what it adopted (%s)", c.pid, c.refusal)
		return
	case c.refusal != "":
		t.Errorf("the admitted worker %d did not receive its listener and drain channel from the supervisor: %s", c.pid, c.refusal)
		return
	case c.port != port:
		t.Errorf("the admitted worker %d inherited port %d; want the configured port %d", c.pid, c.port, port)
	}
	// The worker's exit is journaled, so its end of the connection is closed and the read ends.
	if !c.lines.Scan() {
		t.Logf("conditional, not observed in this run: the admitted worker %d ended without its farewell", c.pid)
		return
	}
	farewell := c.lines.Text()
	if v, ok := strings.CutPrefix(farewell, "parent gone "); !ok || len(strings.Fields(v)) != 4 || strings.Fields(v)[3] != "0" {
		t.Errorf("the admitted worker %d said %q when it ended; want its farewell with no drain request received", c.pid, farewell)
	}
}

// xroTCurrent restarts the serving first worker and makes it exit once it received the drain, as a worker does. The
// row reads the worker's count of drain requests once, before the worker exits; that count is any request on the
// worker's drain path at that moment, so it decides neither the request's form nor that no later one follows.
// TestRestartDrainTransaction "success: the eligible worker receives one drain request with the raw timeout and the
// run's token" decides both.
func xroTCurrent(t *testing.T) {
	r := xroTStart(t, nil)
	old := r.first
	starts := r.watch.startCount()
	r.restartStable(t)
	xroTAwaitDrained(t, old)
	if counts := xrsTCounts(t, old); counts[3] != "1" {
		t.Errorf("when it was asked, the restarted worker %d had received %s drain requests; want 1", old.pid, counts[3])
	}
	old.command(t, "exit", "closed")
	old.exited(t)
	next := r.fromStableBinary(t)
	if next == nil || !r.j.awaitStarted(t, next.pid, r.s.done) {
		return
	}
	r.replaced(t, old.pid, next, starts)
	want := []string{
		xroTWorker("worker-started", old.pid),
		"restart-worker-requested drain worker " + strconv.Itoa(old.pid),
		xroTWorker("worker-exit", old.pid),
		xroTWorker("worker-started", next.pid),
	}
	if diff := gocmp.Diff(want, r.order(t)); diff != "" {
		t.Errorf("worker and restart records of the journal (-want +got):\n%s", diff)
	}
	r.noConfiguredStart(t, "after the restart")
	r.finish(t)
}

// xroTRepeated restarts the serving first worker with the current choice, then, once the worker received that
// restart's drain, again with the stable binary, and makes the worker exit. The second restart must leave the first
// restart's action as the worker's only one, read under the supervisor's mutex before and after the second
// acceptance; a drain transaction belongs to an action, so no second one is claimed. The count of drain requests is
// read once and does not exclude a later one; TestRestartDrainTransaction "success: a second restart after the
// deadline was armed neither renews it nor sends another request" and "success: a second restart while the drain
// request's answer is held changes only the choice" decide that.
func xroTRepeated(t *testing.T) {
	r := xroTStart(t, nil)
	old := r.first
	starts := r.watch.startCount()
	xrsTRestart(t, r.s, "{}")
	xroTAwaitDrained(t, old)
	first := r.probe.Read()
	if first.Current != old.pid || first.Action == nil {
		t.Fatalf("once worker %d received the first restart's drain the slot was %+v; want the worker current with the first restart's action", old.pid, first)
	}
	r.restartStable(t)
	if second := r.probe.Read(); second.Current == old.pid && second.Action != first.Action {
		t.Errorf("the second restart replaced the drain action of worker %d; want the first restart's action kept", old.pid)
	}
	requested := "restart-worker-requested drain worker " + strconv.Itoa(old.pid)
	if got := xroTRequests(r.order(t)); !slices.Equal(got, []string{requested, requested}) {
		t.Errorf("after the second restart the journal held the request records %q; want two with the outcome drain naming worker %d", got, old.pid)
	}
	if counts := xrsTCounts(t, old); counts[3] != "1" {
		t.Errorf("when it was asked after the second restart, worker %d had received %s drain requests; want 1", old.pid, counts[3])
	}
	old.command(t, "exit", "closed")
	old.exited(t)
	next := r.fromStableBinary(t)
	if next == nil || !r.j.awaitStarted(t, next.pid, r.s.done) {
		return
	}
	r.replaced(t, old.pid, next, starts)
	want := []string{
		xroTWorker("worker-started", old.pid),
		requested,
		requested,
		xroTWorker("worker-exit", old.pid),
		xroTWorker("worker-started", next.pid),
	}
	if diff := gocmp.Diff(want, r.order(t)); diff != "" {
		t.Errorf("worker and restart records of the journal (-want +got):\n%s", diff)
	}
	r.noConfiguredStart(t, "after the restarts")
	r.finish(t)
}

// xroTRepeatedDeadline runs with a drain timeout of xroTDrainTimeout. It reads the supervisor's slot under its mutex
// until the first restart's action has its deadline armed, sends the second restart, and reads the slot again once
// that restart is answered: the worker must still be current with the same action and the same deadline, not yet
// expired. That read follows the second restart's commit, so the second restart was accepted for the old worker
// before the expiry, and neither the action nor its deadline timer was replaced. A reset of that same timer is not
// visible to this identity check; the paired timing rows named below decide it. Should the deadline have expired by
// that read, the row is inconclusive, as it is when the deadline expired and ended the worker before the row first
// read the slot. The expiry then ends the worker: one SIGTERM drain-timeout record, the one timeout
// line, the exit record after it and the replacement from the newest choice, all read once Run has returned. The
// counting child does not catch SIGTERM.
//
// The deadline is armed only after the first restart was sent, so it cannot expire sooner than the drain timeout after
// that moment: a slot read that finds the deadline expired, or the worker gone, before then fails the row. No other
// clock is compared; TestRestartDrainTimeout and TestRestartDrainTransaction "success: a second restart after the
// deadline was armed neither renews it nor sends another request" decide the deadline's timing.
func xroTRepeatedDeadline(t *testing.T) {
	r := xroTStart(t, map[string]string{"CODEX_GATEWAY_DRAIN_TIMEOUT_MS": strconv.Itoa(xroTDrainTimeout)})
	old := r.first
	starts := r.watch.startCount()
	timeout := xroTDrainTimeout * time.Millisecond
	sent := time.Now()
	// premature reports a slot, read before at, that shows the first restart's end of the worker sooner than its
	// deadline could have expired.
	premature := func(slot serveshim.RestartSlot, at time.Time) bool {
		return (slot.Current != old.pid || slot.Expired) && at.Before(sent.Add(timeout))
	}
	xrsTRestart(t, r.s, "{}")
	var armed serveshim.RestartSlot
	if !stopTPoll(t, stopTBound, "the first restart's deadline armed for worker "+strconv.Itoa(old.pid), func() bool {
		armed = r.probe.Read()
		return armed.Current != old.pid || armed.Deadline != nil || stopTClosed(r.s.done)
	}) {
		t.FailNow()
	}
	if premature(armed, time.Now()) {
		t.Fatalf("less than the drain timeout %v after the first restart was sent the slot was %+v; want worker %d current and its deadline not expired", timeout, armed, old.pid)
	}
	expired := "restart-worker-stop-requested worker " + strconv.Itoa(old.pid) + " SIGTERM drain-timeout"
	if armed.Current != old.pid && !stopTClosed(r.s.done) {
		// The worker is no longer current. Its exit record waits for the record of an expiry that ended it, so once
		// either is journaled the row knows whether the first restart's deadline ended the worker before the row
		// first read the slot: a missed window, not a verdict. Any other end is the failure below.
		ended := false
		if !stopTPoll(t, stopTBound, "the journal's account of the end of worker "+strconv.Itoa(old.pid), func() bool {
			order := r.order(t)
			ended = slices.Contains(order, expired)
			return ended || slices.Contains(order, xroTWorker("worker-exit", old.pid)) || stopTClosed(r.s.done)
		}) {
			t.FailNow()
		}
		if ended {
			t.Fatalf("inconclusive: the first restart's deadline expired and ended worker %d before the row first read the slot; slot %+v", old.pid, armed)
		}
	}
	if armed.Current != old.pid || armed.Action == nil || armed.Deadline == nil {
		t.Fatalf("waiting for the first restart's deadline, the slot was %+v; want worker %d current with its action's deadline armed", armed, old.pid)
	}
	if armed.Expired {
		t.Fatalf("inconclusive: the first restart's deadline had already expired when the row first saw it armed")
	}
	r.restartStable(t)
	second := r.probe.Read()
	read := time.Now()
	switch {
	case premature(second, read):
		t.Errorf("less than the drain timeout %v after the first restart was sent the slot was %+v; want worker %d current and its deadline not expired", timeout, second, old.pid)
	case second.Current == old.pid && second.Action != armed.Action:
		t.Errorf("the second restart replaced the drain action of worker %d; want the first restart's action kept", old.pid)
	case second.Current == old.pid && second.Deadline != armed.Deadline:
		t.Errorf("the second restart replaced or re-armed the deadline of worker %d; want the first restart's deadline kept", old.pid)
	case second.Current != old.pid || second.Expired:
		t.Fatalf("inconclusive: the first restart's deadline expired before the row read the slot after the second restart; slot %+v", second)
	}
	requested := "restart-worker-requested drain worker " + strconv.Itoa(old.pid)
	if got := xroTRequests(r.order(t)); !slices.Equal(got, []string{requested, requested}) {
		t.Errorf("after the second restart the journal held the request records %q; want two with the outcome drain naming worker %d", got, old.pid)
	}
	if !r.awaitRecord(t, timeout+stopTBound, expired) {
		return
	}
	old.exited(t)
	next := r.fromStableBinary(t)
	if next == nil || !r.j.awaitStarted(t, next.pid, r.s.done) {
		return
	}
	r.replaced(t, old.pid, next, starts)
	r.noConfiguredStart(t, "after the restarts")
	r.finish(t)
	// The stop that ends the row may journal the replacement's own end after its start record; that is not compared.
	want := []string{
		xroTWorker("worker-started", old.pid),
		requested,
		requested,
		expired,
		xroTWorker("worker-exit", old.pid),
		xroTWorker("worker-started", next.pid),
	}
	got := r.order(t)
	if n := len(slices.DeleteFunc(slices.Clone(got), func(e string) bool { return e != expired })); n != 1 {
		t.Errorf("once Run returned the journal held %d drain-timeout records of worker %d; want 1; journal %q", n, old.pid, got)
	}
	if i := slices.Index(got, want[len(want)-1]); i >= 0 {
		got = got[:i+1]
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("worker and restart records of the journal once Run returned, up to the replacement's start (-want +got):\n%s", diff)
	}
	line := "model-gateway: shim drain timed out after " + strconv.Itoa(xroTDrainTimeout/1000) + "s; force-stopping it.\n"
	if n := strings.Count(r.s.stderr.String(), line); n != 1 {
		t.Errorf("the supervisor printed the drain timeout line %d times; want once; stderr: %s", n, r.s.stderr)
	}
}
