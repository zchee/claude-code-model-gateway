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

package serveshim

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
	"github.com/zchee/claude-code-model-gateway/internal/workerlink"
)

// Process ownership in the rows of TestRestartSlots. No code of these rows signals, probes, waits for or reaps a
// process by its number.
//   - The rows that build a supervisor by hand start no process at all and run in virtual time (testing/synctest). Their
//     worker start is a function of the row that starts nothing, and the worker whose exit a row needs is a record
//     with a process handle that was released before use, so that it names no process; its reap runs on the row's
//     stand-ins for the observation, the Wait and the release, which make no system call. Its pid is a number no
//     system gives a process, and nothing is sent to it. The only processes of the package these rows reach are none:
//     a supervisor built by hand runs no version command, its launch being prepared by useConfiguredLaunch.
//   - The rows that run serveshim.Run start no process themselves; see restart_slots_run_process_test.go.
// Files: every directory these rows write or read is created by the row under its own temporary directory and read
// or written through a descriptor of it the row holds: the journal through the held logs directory, the pid record and
// the record store's lock through the held state root.

const (
	// restartSlotTBound bounds a wait whose expiry is the row's failure; it is hang protection only. In virtual time it
	// passes only once every goroutine of the row is blocked.
	restartSlotTBound = 10 * time.Second
	// restartSlotTQuiet is how long a row of the process tier watches for an event that a correct supervisor never
	// produces at that point and the wrong version it catches produces at once. It only ever lets a wrong version pass,
	// never fails a correct one.
	restartSlotTQuiet = time.Second
	// restartSlotTVersion is the version every launch of these rows runs at.
	restartSlotTVersion = "1.2.3"
	// restartSlotTFakePID is the pid of a worker that is no process: no system gives a process this number.
	restartSlotTFakePID = 2_100_000_000
	// restartSlotTPrimedPause is the crash schedule's longest pause, which a row primes before the exit it observes,
	// so that a replacement that waited for the crash pause comes no earlier than this after the exit's cleanup.
	restartSlotTPrimedPause = 5 * time.Second
	// restartSlotTRunBound bounds the return of a Run after its context ended: the stop's waits for a worker that
	// ignores the end of its liveness (two waits of 3 s before SIGKILL) and a margin.
	restartSlotTRunBound = 30 * time.Second
	// restartSlotTFileLimit bounds a read of a record of the state root.
	restartSlotTFileLimit = 64 << 10
	// restartSlotTRequested is the journal event of an accepted restart.
	restartSlotTRequested = "restart-worker-requested"
	// restartSlotTJournalName is the journal's name in the logs directory of the state root.
	restartSlotTJournalName = "lifecycle.jsonl"
	// restartSlotTJournalLimit bounds a read of the journal: the store keeps it near 1 MiB.
	restartSlotTJournalLimit = 2 << 20
	// restartSlotTRecordName is the worker's authoritative pid record in the state root.
	restartSlotTRecordName = "shim.pid.json"
	// restartSlotTRecordLock is the record store's own lock file in the state root, which every publication and
	// removal of a pid record takes; a row that holds it holds the removal of the old worker's record.
	restartSlotTRecordLock = "process-records.lock"
	// restartSlotTLockRetry is longer than the record store's retry of a busy lock, so that a sleep of it lets a
	// waiting removal take the lock once the row gave it up.
	restartSlotTLockRetry = 20 * time.Millisecond
)

var (
	// errRestartSlotTRefused is what the hand-built supervisors' start function returns: it starts no process.
	errRestartSlotTRefused = errors.New("the row's start function starts no process")
	// errRestartSlotTPanicked marks a call that panicked, as a declaration without its implementation does.
	errRestartSlotTPanicked = errors.New("the call panicked")
)

// restartSlotTLog is the ordered list of the events a row observed, with a wait for a condition on it.
type restartSlotTLog struct {
	mu      sync.Mutex
	events  []string
	changed chan struct{}
}

func restartSlotTNewLog() *restartSlotTLog { return &restartSlotTLog{changed: make(chan struct{})} }

func (l *restartSlotTLog) add(event string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, event)
	close(l.changed)
	l.changed = make(chan struct{})
}

func (l *restartSlotTLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events)
}

// await waits until cond holds for the events, for at most bound, and returns the events it last saw and whether cond
// held. When the bound passes, cond is evaluated once more, so that a pause of the row itself never fails it.
func (l *restartSlotTLog) await(bound time.Duration, cond func([]string) bool) ([]string, bool) {
	timer := time.NewTimer(bound)
	defer timer.Stop()
	for {
		l.mu.Lock()
		events, changed := slices.Clone(l.events), l.changed
		l.mu.Unlock()
		if cond(events) {
			return events, true
		}
		select {
		case <-changed:
		case <-timer.C:
			events = l.snapshot()
			return events, cond(events)
		}
	}
}

// restartSlotTHas returns the condition that event was observed at least n times.
func restartSlotTHas(event string, n int) func([]string) bool {
	return func(events []string) bool { return restartSlotTCount(events, event) >= n }
}

func restartSlotTCount(events []string, event string) int {
	n := 0
	for _, e := range events {
		if e == event {
			n++
		}
	}
	return n
}

// restartSlotTIndex returns the position of the nth (from 1) occurrence of event, or -1.
func restartSlotTIndex(events []string, event string, nth int) int {
	for i, e := range events {
		if e == event {
			nth--
			if nth == 0 {
				return i
			}
		}
	}
	return -1
}

// restartSlotTHold holds the first call that passes it until it is released; every later call passes at once.
type restartSlotTHold struct {
	once     sync.Once
	entered  chan struct{}
	released chan struct{}
	release  func()
}

func restartSlotTNewHold() *restartSlotTHold {
	h := &restartSlotTHold{entered: make(chan struct{}), released: make(chan struct{})}
	var once sync.Once
	h.release = func() { once.Do(func() { close(h.released) }) }
	return h
}

func (h *restartSlotTHold) pass() {
	first := false
	h.once.Do(func() { first = true })
	if !first {
		return
	}
	close(h.entered)
	<-h.released
}

// restartSlotTEntered waits until the hold holds a call and reports whether it did within the bound.
func restartSlotTEntered(t *testing.T, h *restartSlotTHold, what string) bool {
	t.Helper()
	if _, ok := restartSlotTAwait(h.entered, restartSlotTBound); !ok {
		t.Errorf("%s was not reached within %v", what, restartSlotTBound)
		return false
	}
	return true
}

// restartSlotTAwait receives from ch within bound; in the timeout branch a value that is ready is still taken.
func restartSlotTAwait[T any](ch <-chan T, bound time.Duration) (T, bool) {
	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case v := <-ch:
		return v, true
	case <-timer.C:
		select {
		case v := <-ch:
			return v, true
		default:
		}
	}
	var zero T
	return zero, false
}

// restartSlotTReturned takes a result that is ready without waiting.
func restartSlotTReturned[T any](ch <-chan T) (T, bool) {
	select {
	case v := <-ch:
		return v, true
	default:
		var zero T
		return zero, false
	}
}

// restartSlotTJournal is the journal's append as the rows observe it. The append must name the journal of the row's
// state root; it is made through the logs directory the row holds, with the store's own append. Every append is logged
// as "appending:<event>" before it is made and "appended:<event>" once it returned, and an armed hold holds the first
// append of its event, recognised by the event the appended bytes carry, until it is released.
type restartSlotTJournal struct {
	log  *restartSlotTLog
	dir  *atomicfile.Dir
	path string

	mu        sync.Mutex
	holdEvent string
	hold      *restartSlotTHold
}

// restartSlotTNewJournal opens the logs directory, which the row created, and holds it until the row's end.
func restartSlotTNewJournal(t *testing.T, log *restartSlotTLog, logs string) *restartSlotTJournal {
	t.Helper()
	dir, err := atomicfile.OpenDir(logs)
	if err != nil {
		t.Fatalf("fixture error: open the logs directory %s: %v", logs, err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	return &restartSlotTJournal{log: log, dir: dir, path: filepath.Join(logs, restartSlotTJournalName)}
}

// restartSlotTArm holds the next append of event; the hold is released by a cleanup registered here, which runs before
// the cleanup of the fixture that owns the journal.
func restartSlotTArm(t *testing.T, j *restartSlotTJournal, event string) *restartSlotTHold {
	t.Helper()
	h := restartSlotTNewHold()
	t.Cleanup(h.release)
	j.mu.Lock()
	defer j.mu.Unlock()
	j.holdEvent, j.hold = event, h
	return h
}

func (j *restartSlotTJournal) append(path string, data []byte, mode fs.FileMode) error {
	var rec struct {
		Event string `json:"event"`
	}
	if err := json.Unmarshal(data, &rec); err != nil {
		rec.Event = "unreadable"
	}
	if path != j.path {
		j.log.add("append-elsewhere:" + path)
		return fmt.Errorf("the journal append named %s; want %s", path, j.path)
	}
	j.mu.Lock()
	h := j.hold
	if h != nil && rec.Event == j.holdEvent {
		j.hold = nil
	} else {
		h = nil
	}
	j.mu.Unlock()
	j.log.add("appending:" + rec.Event)
	if h != nil {
		h.pass()
	}
	err := j.dir.AppendFile(restartSlotTJournalName, data, mode)
	if err != nil {
		j.log.add("append-failed:" + rec.Event)
	}
	j.log.add("appended:" + rec.Event)
	return err
}

// records returns the journal's records in file order, read through the held logs directory without following a link
// or waiting on a special file. A missing journal has no records; any other failure of the read, an append that named
// another path or failed, and a record that does not decode fail the row.
func (j *restartSlotTJournal) records(t *testing.T) []restartSlotTRecord {
	t.Helper()
	for _, e := range j.log.snapshot() {
		if strings.HasPrefix(e, "append-elsewhere:") || strings.HasPrefix(e, "append-failed:") {
			t.Errorf("fixture error: %s", e)
		}
	}
	data, cut, err := j.dir.ReadFileTail(restartSlotTJournalName, restartSlotTJournalLimit)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		t.Errorf("fixture error: read the journal: %v", err)
		return nil
	case cut:
		t.Errorf("fixture error: the journal is longer than %d bytes", restartSlotTJournalLimit)
	}
	var recs []restartSlotTRecord
	for line := range bytes.SplitSeq(data, []byte("\n")) {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var rec restartSlotTRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			t.Errorf("fixture error: decode the journal record %s: %v", line, err)
			continue
		}
		recs = append(recs, rec)
	}
	return recs
}

// restartSlotTRecord is what the rows compare of a journal record. The journal adds its timestamp, which no row reads.
type restartSlotTRecord struct {
	Event     string             `json:"event"`
	Component string             `json:"component,omitzero"`
	PID       int                `json:"pid,omitzero"`
	Outcome   string             `json:"outcome,omitzero"`
	Child     *restartSlotTChild `json:"child,omitzero"`
}

type restartSlotTChild struct {
	Component string `json:"component"`
	PID       int    `json:"pid"`
}

// restartSlotTEvents returns the records of event.
func restartSlotTEvents(recs []restartSlotTRecord, event string) []restartSlotTRecord {
	var out []restartSlotTRecord
	for _, rec := range recs {
		if rec.Event == event {
			out = append(out, rec)
		}
	}
	return out
}

// restartSlotTRequest is the request record a restart journals: the supervisor's own pid, the outcome, and the
// worker it concerns when there is one.
func restartSlotTRequest(pid int, outcome string, child int) restartSlotTRecord {
	rec := restartSlotTRecord{Event: restartSlotTRequested, Component: "supervisor", PID: pid, Outcome: outcome}
	if child != 0 {
		rec.Child = &restartSlotTChild{Component: "worker", PID: child}
	}
	return rec
}

// restartSlotTBody is the restart body that names script, encoded so that any path is quoted correctly.
func restartSlotTBody(t *testing.T, script string) string {
	t.Helper()
	data, err := json.Marshal(map[string]string{"script": script})
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// restartSlotTRestart calls the supervisor's restart entry with body under the requester's context ctx and turns a
// panic into an error, so that a declaration without its implementation fails only the row.
func restartSlotTRestart(ctx context.Context, s *shim, body string) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: restart: %v", errRestartSlotTPanicked, r)
		}
	}()
	return s.restart(ctx, []byte(body))
}

// restartSlotTStartTicket calls the ticketed start and turns a panic into an error.
func restartSlotTStartTicket(s *shim, ticket uint64) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: startWorkerTicket: %v", errRestartSlotTPanicked, r)
		}
	}()
	s.startWorkerTicket(ticket)
	return nil
}

// restartSlotTCalls are the calls a row runs on goroutines of their own; their owner joins them in its cleanup, after
// it released every hold and stopped the supervisor.
type restartSlotTCalls struct {
	mu   sync.Mutex
	done []chan struct{}
}

// run runs call on its own goroutine and returns its result channel.
func (c *restartSlotTCalls) run(call func() error) <-chan error {
	result := make(chan error, 1)
	done := make(chan struct{})
	c.mu.Lock()
	c.done = append(c.done, done)
	c.mu.Unlock()
	go func() {
		defer close(done)
		result <- call()
	}()
	return result
}

// async runs a restart of s with body on its own goroutine and returns its result channel.
func (c *restartSlotTCalls) async(ctx context.Context, s *shim, body string) <-chan error {
	return c.run(func() error { return restartSlotTRestart(ctx, s, body) })
}

// join waits for every call; a call that does not return within the bound is reported.
func (c *restartSlotTCalls) join(t *testing.T) {
	t.Helper()
	c.mu.Lock()
	done := slices.Clone(c.done)
	c.mu.Unlock()
	for _, d := range done {
		if _, ok := restartSlotTAwait((<-chan struct{})(d), restartSlotTBound); !ok {
			t.Errorf("fixture error: a call of the row did not return within %v after the row ended", restartSlotTBound)
		}
	}
}

// restartSlotTFixture is a supervisor built by hand, without Run, inside the row's bubble. Its worker starts reach the
// row's start function, which starts no process and returns only once the row ends. Its journal goes through the
// row's append, its hooks log the launch's steps, and its reap of a worker runs on stand-ins that make no system call.
type restartSlotTFixture struct {
	t        *testing.T
	s        *shim
	log      *restartSlotTLog
	journal  *restartSlotTJournal
	stateDir *atomicfile.Dir
	// checks and starts are the holds of the LaunchCheck and Starting points, by the order of the calls; a call
	// beyond them passes.
	checks, starts []*restartSlotTHold
	nCheck, nStart atomic.Int32
	startGate      chan struct{}
	// reportGate holds the report deadline's decision until the row ends: no worker of these rows ever reports.
	reportGate chan struct{}
	// firstLaunch is the instant of the first launch, taken at its hook.
	firstLaunch atomic.Pointer[time.Time]
	fakes       []*workerProc
	calls       restartSlotTCalls
	// after releases, in reverse order, what the row acquired for fake workers; each entry is added right after its
	// acquisition.
	after []func()
}

// restartSlotTOptions configures a hand-built supervisor.
type restartSlotTOptions struct {
	// checks and starts are how many of the first launch checks and starts are held.
	checks, starts int
	// unprepared leaves the configured launch unprepared, with an executable that does not exist.
	unprepared bool
}

// restartSlotTNew builds the supervisor; it must be called inside the row's bubble.
func restartSlotTNew(t *testing.T, opts restartSlotTOptions) *restartSlotTFixture {
	t.Helper()
	state, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	logs := filepath.Join(state, "logs")
	if err := os.Mkdir(logs, 0o700); err != nil {
		t.Fatal(err)
	}
	stateDir, err := atomicfile.OpenDir(state)
	if err != nil {
		t.Fatalf("fixture error: open the state root: %v", err)
	}
	t.Cleanup(func() { _ = stateDir.Close() })
	f := &restartSlotTFixture{t: t, log: restartSlotTNewLog(), stateDir: stateDir, startGate: make(chan struct{}), reportGate: make(chan struct{})}
	f.journal = restartSlotTNewJournal(t, f.log, logs)
	for range opts.checks {
		f.checks = append(f.checks, restartSlotTNewHold())
	}
	for range opts.starts {
		f.starts = append(f.starts, restartSlotTNewHold())
	}
	hooks := testHooks{
		launching: func() {
			now := time.Now()
			f.firstLaunch.CompareAndSwap(nil, &now)
			f.log.add("launching")
			f.log.add("launching-record:" + f.recordState())
		},
		launchCheck: func() {
			f.log.add("check")
			if i := int(f.nCheck.Add(1)) - 1; i < len(f.checks) {
				f.checks[i].pass()
			}
		},
		starting: func() {
			f.log.add("starting")
			if i := int(f.nStart.Add(1)) - 1; i < len(f.starts) {
				f.starts[i].pass()
			}
		},
		launchEnded:    func(started bool) { f.log.add(fmt.Sprintf("ended:%v", started)) },
		exitBarriers:   func(_, count int) { f.log.add(fmt.Sprintf("barriers:%d", count)) },
		reportExpiring: func() { <-f.reportGate },
	}
	f.s = &shim{
		lifetime: context.WithValue(t.Context(), hooksKey{}, hooks), state: state, version: restartSlotTVersion,
		stderr: io.Discard, pid: os.Getpid(), fatal: make(chan error, 1),
		files:    lifecycle.Files{StateDir: state, AppendFile: f.journal.append},
		startCmd: f.start,
		// Run makes the slot empty, with capacity one, before it exposes the supervisor; a supervisor built by hand
		// makes it here.
		restartSlot: make(chan struct{}, 1),
		// The reap of a worker of these rows decides from stand-ins: its exit is observed at once, its Wait collects
		// a clean exit, and its release does nothing.
		observeChild:  func(int) error { return nil },
		waitWorker:    func(cmd *exec.Cmd) error { cmd.ProcessState = &os.ProcessState{}; return nil },
		releaseWorker: func(*os.Process) error { return nil },
	}
	t.Cleanup(f.cleanup)
	if opts.unprepared {
		f.s.executable = filepath.Join(state, "missing-worker-executable")
	} else {
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		useConfiguredLaunch(t, f.s, exe)
	}
	return f
}

// start is the supervisor's start function: it logs the start and returns, without starting anything, only once the
// row has ended.
func (f *restartSlotTFixture) start(*exec.Cmd) error {
	f.log.add("start")
	<-f.startGate
	return errRestartSlotTRefused
}

// cleanup releases every launch hold, detaches a fake worker that is still current, stops the supervisor, lets a held
// start return and joins every call and task; the journal holds were released by their own cleanups before it.
func (f *restartSlotTFixture) cleanup() {
	for _, h := range slices.Concat(f.checks, f.starts) {
		h.release()
	}
	f.s.mu.Lock()
	if slices.Contains(f.fakes, f.s.current) {
		// A fake worker is never handed to the stop: there is no process to disconnect.
		f.s.current = nil
	}
	f.s.mu.Unlock()
	f.s.stop("")
	// The stop has moved the report deadline's epoch on: a callback released now decides nothing.
	close(f.reportGate)
	close(f.startGate)
	f.calls.join(f.t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.s.wait()
	}()
	if _, ok := restartSlotTAwait((<-chan struct{})(done), restartSlotTBound); !ok {
		f.t.Errorf("fixture error: the supervisor's tasks did not finish within %v of its stop", restartSlotTBound)
	}
	for _, fn := range slices.Backward(f.after) {
		fn()
	}
}

// recordState reports whether the worker's pid record exists in the state root, read through the held state root
// without following a link or waiting on a special file.
func (f *restartSlotTFixture) recordState() string {
	_, _, err := f.stateDir.ReadFileTail(restartSlotTRecordName, restartSlotTFileLimit)
	switch {
	case err == nil:
		return "present"
	case errors.Is(err, fs.ErrNotExist):
		return "absent"
	default:
		return "error:" + err.Error()
	}
}

// holdRecords takes the record store's lock through the held state root and returns its release, which a cleanup
// registered here also runs. While it is held, a removal of a pid record waits on the store's retry timer.
func (f *restartSlotTFixture) holdRecords() func() {
	f.t.Helper()
	file, err := f.stateDir.OpenFile(restartSlotTRecordLock, os.O_RDWR|os.O_CREATE|unix.O_NONBLOCK|unix.O_NOCTTY, 0o600)
	if err != nil {
		f.t.Fatalf("fixture error: open the record store's lock: %v", err)
	}
	if info, err := file.Stat(); err != nil || !info.Mode().IsRegular() {
		_ = file.Close()
		f.t.Fatalf("fixture error: the record store's lock is not a regular file (%v)", err)
	}
	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = file.Close()
		f.t.Fatalf("fixture error: take the record store's lock: %v", err)
	}
	release := sync.OnceFunc(func() {
		_ = unix.Flock(int(file.Fd()), unix.LOCK_UN)
		_ = file.Close()
	})
	f.t.Cleanup(release)
	return release
}

// fakeWorker returns a worker record that names no process, with a real reservation and pipes, as the supervisor's
// spawn would have left it; it is made current when current is set. With record set, its pid record is published in
// the state root through the record store, as its publication would have left it.
func (f *restartSlotTFixture) fakeWorker(current, record bool) *workerProc {
	f.t.Helper()
	handle := &os.Process{}
	// Released before use: the handle names no process, so its Signal and Wait fail before any system call.
	_ = handle.Release()
	generation := newGeneration()
	res, err := f.s.registry().Reserve(f.t.Context(), workerlink.Generation(generation), 0)
	if err != nil {
		f.t.Fatalf("fixture error: reserve the fake worker's generation: %v", err)
	}
	f.after = append(f.after, func() { _ = res.End() })
	pipe := func() (*os.File, *os.File) {
		r, w, err := os.Pipe()
		if err != nil {
			f.t.Fatal(err)
		}
		f.after = append(f.after, func() { _ = r.Close(); _ = w.Close() })
		return r, w
	}
	reportR, _ := pipe()
	_, liveW := pipe()
	recorded := make(chan struct{})
	close(recorded)
	f.s.mu.Lock()
	launch := f.s.choice
	f.s.mu.Unlock()
	w := &workerProc{
		cmd: &exec.Cmd{Process: handle}, pid: restartSlotTFakePID, generation: generation, launch: launch, res: res,
		live: liveW, report: reportR, started: time.Now(), exited: make(chan struct{}), waited: make(chan struct{}),
		terminated: make(chan struct{}), startRecorded: recorded,
	}
	if record {
		rec := procinfo.Record{
			PID: restartSlotTFakePID, Command: launch.Image().Path + " serve-worker", StartedAt: procinfo.LegacyStart(time.Now()),
			Role: "worker", StateRoot: f.s.state, Generation: generation, Version: restartSlotTVersion, Image: launch.Image(),
			StartToken: "restart-slots-fake-worker",
		}
		if err := (ownership.Store{Root: f.s.state}).Publish("shim", rec); err != nil {
			f.t.Fatalf("fixture error: publish the fake worker's pid record: %v", err)
		}
		w.record = &rec
	}
	f.fakes = append(f.fakes, w)
	if current {
		f.s.mu.Lock()
		f.s.current = w
		f.s.mu.Unlock()
	}
	return w
}

// requests returns the request records of the fixture's journal.
func (f *restartSlotTFixture) requests() []restartSlotTRecord {
	f.t.Helper()
	return restartSlotTEvents(f.journal.records(f.t), restartSlotTRequested)
}

// noFatal fails the row if a failure was handed to Run.
func (f *restartSlotTFixture) noFatal() {
	f.t.Helper()
	select {
	case err := <-f.s.fatal:
		f.t.Errorf("a failure was handed to Run: %v", err)
	default:
	}
}

// restartSlotTLocked runs read under the supervisor's mutex when the mutex is free. It is called once every goroutine
// of the row is blocked: a mutex held then fails the row instead of freezing it.
func restartSlotTLocked(t *testing.T, s *shim, read func()) bool {
	t.Helper()
	if !s.mu.TryLock() {
		t.Error("the supervisor's mutex is held while every goroutine of the row is blocked")
		return false
	}
	defer s.mu.Unlock()
	read()
	return true
}

// restartSlotTSafe reads one value of the supervisor under its mutex.
func restartSlotTSafe[T any](s *shim, read func() T) T {
	s.mu.Lock()
	defer s.mu.Unlock()
	return read()
}

func restartSlotTClosed(ch chan struct{}) bool {
	if ch == nil {
		return false
	}
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// restartSlotTPoll evaluates cond until it holds, for at most bound, and once more after the bound.
func restartSlotTPoll(bound time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(bound)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return cond()
}

// restartSlotTVirtual runs row in a bubble of its own: its clock is virtual and synctest.Wait returns once every other
// goroutine of the row is blocked on the row's own channels, timers or wait groups.
func restartSlotTVirtual(row func(t *testing.T)) func(t *testing.T) {
	return func(t *testing.T) { synctest.Test(t, row) }
}

// restartSlotTSettled checks, once every goroutine of the row is blocked, that exactly one launch began and is held
// in its start and that no other start is pending, so that no further launch can begin.
func restartSlotTSettled(t *testing.T, f *restartSlotTFixture) {
	t.Helper()
	events := f.log.snapshot()
	if n := restartSlotTCount(events, "launching"); n != 1 || !slices.Contains(events, "start") {
		t.Errorf("%d launches began and the start was reached: %v; want exactly one launch held in its start: %q", n, slices.Contains(events, "start"), events)
	}
	restartSlotTLocked(t, f.s, func() {
		if f.s.pendingStart != 0 || !f.s.launching {
			t.Errorf("pending ticket %d and a launch under way %v; want no pending ticket beside the one launch", f.s.pendingStart, f.s.launching)
		}
	})
}

// TestRestartSlots decides how the supervisor accepts a restart request: the slot the request finds decides the
// journaled outcome and what is claimed, a start is admitted only for the newest pending ticket, acceptances are
// serialized through their request records, the request record precedes the start and exit records of the worker it
// concerns, a stop wins over every step of the acceptance until its commit, and the launch choice the request commits
// is prepared once and supersedes an attempt that captured an older one. The restart is called directly; the route
// that would call it is not enabled, and no drain is sent.
func TestRestartSlots(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		// An idle slot (no worker, no launch, no ending worker) is answered with a start and no child.
		// Wrong version caught: an acceptance that journals "drain", or names a child, for a slot without a worker.
		"success: an idle slot journals a start without a child and launches one worker": {run: restartSlotTVirtual(restartSlotTIdle)},
		// The start an idle slot claims waits for the request record.
		// Wrong version caught: the start task does not wait for the request's barrier before the start.
		"success: the start an idle slot claims begins only after the request record": {run: restartSlotTVirtual(restartSlotTIdleWaitsForRecord)},
		// A pending crash-scheduled replacement is superseded by a new immediate ticket.
		// Wrong version caught: the acceptance leaves the pending replacement to its crash timer, or starts it at once
		// under its old ticket.
		"success: a pending replacement is superseded by a new immediate ticket journaled without a child": {run: restartSlotTVirtual(restartSlotTReplacementPending)},
		// An ending worker's successor is released only once its exit record is written and its pid record removed.
		// Wrong version caught: the start is admitted while the old worker's exit cleanup is still under way.
		"success: an ending slot releases one start only after the old worker's exit record and pid record removal": {run: restartSlotTVirtual(restartSlotTEnding)},
		// The same, for the pause: the start released after the cleanup does not wait for the crash schedule.
		// Wrong version caught: the release arms the crash-scheduled timer instead of starting at once.
		"success: an ending slot's start does not wait for the crash pause": {run: restartSlotTVirtual(restartSlotTEndingNoPause)},
		// A launch held before the start fence admitted it is superseded and discarded; a new attempt follows.
		// Wrong version caught: the acceptance does not advance the choice epoch, so the held attempt is admitted.
		"success: a launch not yet admitted is superseded, discarded without a failure and launched again": {run: restartSlotTVirtual(restartSlotTLaunchingNotAdmitted)},
		// A launch the fence already admitted is claimed for a drain and no other start is scheduled for the request.
		// Wrong version caught: an acceptance during an admitted launch journals a start, or schedules another start.
		"success: a launch already admitted journals a drain without a child and is not launched again": {run: restartSlotTVirtual(restartSlotTLaunchingAdmitted)},
		// A current worker without an action is claimed for a drain, journaled with the worker. The row uses the empty
		// body and does not decide which choice is kept.
		// Wrong version caught: the request record of a current worker omits the worker or journals a start.
		"success: a current worker journals a drain naming it and is claimed once": {run: restartSlotTVirtual(restartSlotTCurrent)},
		// A second acceptance commits again and moves only the latest barrier; the first action stays. The row uses the
		// empty body and does not decide which choice is kept.
		// Wrong version caught: a later restart renews the worker's action.
		"success: a second restart of a claimed worker keeps its action and moves only its latest barrier": {run: restartSlotTVirtual(restartSlotTCurrentAgain)},
		// The exit record of a worker waits for the latest request that concerns it.
		// Wrong version caught: the exit record waits for the first request's barrier instead of the latest one.
		"success: the worker's exit record follows the latest request that concerns it": {run: restartSlotTVirtual(restartSlotTLatestBeforeExit)},
		// A second acceptance waits for the slot while the first one's request record is being appended.
		// Wrong version caught: the acceptance takes no slot, so the second request commits during the first one's
		// record.
		"success: a second acceptance waits for the first one's request record": {run: restartSlotTVirtual(restartSlotTContention)},
		// A stale ticket starts nothing and leaves the newer pending ticket admissible.
		// Wrong version caught: the admission does not compare the ticket with the newest pending one.
		"error: a superseded ticket starts nothing and leaves the newer one pending": {run: restartSlotTVirtual(restartSlotTStaleTicket)},
		// The zero ticket never admits a start.
		// Wrong version caught: a zero ticket is admitted while no start is pending.
		"error: the zero ticket starts nothing": {run: restartSlotTVirtual(restartSlotTZeroTicket)},
		// A stop while the request waits for the slot ends the wait.
		// Wrong version caught: the wait for the slot ignores the stop.
		"error: a stop during the wait for the slot gives the stopping error and no record": {run: restartSlotTVirtual(restartSlotTStopInSlotWait)},
		// A stop that has already won refuses the acceptance even with the slot free.
		// Wrong version caught: an acceptance with no check of the stop commits and journals.
		"error: a request after the stop gives the stopping error and no record": {run: restartSlotTVirtual(restartSlotTStopFirst)},
		// A stop while the request waits for another caller's preparation ends the wait.
		// Wrong version caught: the wait for the preparation ignores the stop.
		"error: a stop during the wait for the preparation gives the stopping error and no record": {run: restartSlotTVirtual(restartSlotTStopInPreparation)},
		// The configured launch is prepared before the candidate is chosen.
		// Wrong version caught: the chooser runs on an unprepared supervisor and an empty request commits the zero launch.
		"error: a request before any preparation prepares first and returns its failure without a record": {run: restartSlotTVirtual(restartSlotTPreparesFirst)},
		// A refused candidate is returned as the chooser's refusal and commits nothing.
		// Wrong version caught: a refused candidate journals a request record.
		"error: a refused candidate returns the refusal and journals nothing": {run: restartSlotTVirtual(restartSlotTRefusedCandidate)},
		// The acceptance listens to the supervisor's stop, not to the requester: a requester that already went away
		// does not refuse a request the supervisor can accept.
		// Wrong version caught: the acceptance takes the requester's context for its stop.
		"success: a requester whose context already ended is still accepted": {run: restartSlotTVirtual(restartSlotTRequesterGone)},
		// Once the acceptance committed, a stop that comes while its request record is being appended does not undo it:
		// the request names the configured executable against a distinct current choice, and exactly the configured
		// launch is the choice while the record is held and after the stop.
		// Wrong version caught: the acceptance checks the stop again after its record and returns the stopping error.
		"success: a stop after the commit leaves the request accepted and journaled": {run: restartSlotTVirtual(restartSlotTStopAfterCommit)},
		// The rows below run serveshim.Run and reach the supervisor it built through SupervisorReady.
		// Wrong version caught: an attempt that captured the configured launch is admitted after a restart chose the
		// stable binary at the same version.
		"success: a choice superseded by the stable binary is discarded and the stable binary is launched": {run: restartSlotTSupersededToStable},
		// Wrong version caught: a restart back to the configured executable at the same version does not supersede an
		// attempt that captured the stable binary.
		"success: a choice superseded by the configured executable is discarded and it is launched": {run: restartSlotTSupersededToConfigured},
		// Wrong version caught: a restart runs the configured executable's version command again after its preparation
		// failed.
		"error: a failed preparation is returned to a restart without a second version command": {run: restartSlotTCachedFailure},
		// Wrong version caught: a restart that finds the preparation under way runs a version command of its own and
		// the row's count of version commands sees two.
		"success: one preparation serves the first launch and an overlapping restart": {run: restartSlotTOnePreparation},
		// Wrong version caught: the chooser's refusal, which wraps the cancellation of its version command, is returned
		// instead of the stopping error, or the version command is left to its own limit.
		"error: a stop during the candidate's version command gives the stopping error and no record": {run: restartSlotTStopInChooser},
		// The row claims only the observable order of the records: the start record of a launch admitted before the
		// acceptance follows the request record. Whether the launch waited on the request's barrier is decided by
		// reading; a start record that skips that wait is not definitively caught here.
		"success: a launch admitted before the request journals its start after the request": {run: restartSlotTStartAfterRequestAdmittedBefore},
		// The same order, for a launch admitted after the acceptance; the barrier wait is decided by reading.
		"success: a launch admitted after the request journals its start after the request": {run: restartSlotTStartAfterRequestAdmittedAfter},
		// Wrong version caught: the action claimed for an admitted launch is dropped, or replaced by another one,
		// instead of moving to the worker it made current.
		"success: the action claimed for an admitted launch moves to the worker it made current": {run: restartSlotTActionMoves},
	}
	for name, tc := range tests {
		t.Run(name, tc.run)
	}
}

func restartSlotTIdle(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{})
	if err := restartSlotTRestart(t.Context(), f.s, "{}"); err != nil {
		t.Fatalf("restart(%q) = %v; want nil", "{}", err)
	}
	if diff := gocmp.Diff([]restartSlotTRecord{restartSlotTRequest(f.s.pid, "start", 0)}, f.requests()); diff != "" {
		t.Errorf("request records (-want +got):\n%s", diff)
	}
	synctest.Wait()
	restartSlotTSettled(t, f)
	f.noFatal()
}

func restartSlotTIdleWaitsForRecord(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{})
	hold := restartSlotTArm(t, f.journal, restartSlotTRequested)
	result := f.calls.async(t.Context(), f.s, "{}")
	synctest.Wait()
	if !restartSlotTClosed(hold.entered) {
		err, _ := restartSlotTReturned(result)
		t.Fatalf("the request record's append was not reached; the restart returned %v", err)
	}
	// Every goroutine is blocked: a start task that did not wait for the request record has reached the start.
	if events := f.log.snapshot(); restartSlotTCount(events, "launching") != 0 {
		t.Errorf("a worker launch began while the request record was still being appended; events %q", events)
	}
	restartSlotTLocked(t, f.s, func() {
		if f.s.pendingStart == 0 {
			t.Error("no start is pending while the request record is being appended; want the claimed start's ticket")
		}
	})
	hold.release()
	synctest.Wait()
	if err, ok := restartSlotTReturned(result); !ok || err != nil {
		t.Fatalf("restart returned %v (returned: %v); want nil", err, ok)
	}
	events := f.log.snapshot()
	if appended, launching := restartSlotTIndex(events, "appended:"+restartSlotTRequested, 1), restartSlotTIndex(events, "launching", 1); appended < 0 || launching < appended {
		t.Errorf("the launch began at event %d and the request record was appended at %d; want the launch after the record: %q", launching, appended, events)
	}
	restartSlotTSettled(t, f)
}

func restartSlotTReplacementPending(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{})
	// A replacement scheduled by the crash schedule, as the exit of a worker leaves it: its ticket is pending and its
	// timer would start it only after a pause far longer than the row.
	f.s.mu.Lock()
	f.s.startSeq++
	old := f.s.startSeq
	f.s.pendingStart, f.s.pendingImmediate = old, false
	f.s.respawn = time.AfterFunc(time.Hour, func() { _ = restartSlotTStartTicket(f.s, old) })
	f.s.mu.Unlock()
	hold := restartSlotTArm(t, f.journal, restartSlotTRequested)
	result := f.calls.async(t.Context(), f.s, "{}")
	synctest.Wait()
	if !restartSlotTClosed(hold.entered) {
		err, _ := restartSlotTReturned(result)
		t.Fatalf("the request record's append was not reached; the restart returned %v", err)
	}
	restartSlotTLocked(t, f.s, func() {
		if f.s.pendingStart != old+1 || !f.s.pendingImmediate {
			t.Errorf("while the request record is appended, pending ticket %d (immediate %v); want the new immediate ticket %d replacing the crash replacement's ticket %d", f.s.pendingStart, f.s.pendingImmediate, old+1, old)
		}
	})
	hold.release()
	synctest.Wait()
	if err, ok := restartSlotTReturned(result); !ok || err != nil {
		t.Fatalf("restart returned %v (returned: %v); want nil", err, ok)
	}
	if diff := gocmp.Diff([]restartSlotTRecord{restartSlotTRequest(f.s.pid, "start", 0)}, f.requests()); diff != "" {
		t.Errorf("request records (-want +got):\n%s", diff)
	}
	// No virtual time passed: the replacement's timer has not fired, so the launch is the new ticket's.
	restartSlotTSettled(t, f)
}

// restartSlotTEndingSetup makes a fake current worker with a published pid record exit, holds its exit record's
// append, accepts a restart in the ending slot and checks that nothing launched yet. It returns the exit record's hold
// and false when the row cannot continue.
func restartSlotTEndingSetup(t *testing.T, f *restartSlotTFixture) (*restartSlotTHold, bool) {
	t.Helper()
	// The crash schedule is primed so that its next pause is its longest one.
	f.s.mu.Lock()
	for range 8 {
		f.s.crash.Exit(0, false)
	}
	f.s.mu.Unlock()
	w := f.fakeWorker(true, true)
	hold := restartSlotTArm(t, f.journal, "worker-exit")
	f.s.tasks.Go(func() { f.s.awaitExit(w) })
	synctest.Wait()
	if !restartSlotTClosed(hold.entered) {
		t.Errorf("the append of the worker's exit record was not reached; events %q", f.log.snapshot())
		return hold, false
	}
	if err := restartSlotTRestart(t.Context(), f.s, "{}"); err != nil {
		t.Errorf("restart(%q) = %v; want nil", "{}", err)
		return hold, false
	}
	if diff := gocmp.Diff([]restartSlotTRecord{restartSlotTRequest(f.s.pid, "start", 0)}, f.requests()); diff != "" {
		t.Errorf("request records (-want +got):\n%s", diff)
	}
	synctest.Wait()
	if events := f.log.snapshot(); restartSlotTCount(events, "launching") != 0 {
		t.Errorf("a worker launch began while the old worker's exit record was still being appended; events %q", events)
	}
	return hold, true
}

func restartSlotTEnding(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{})
	hold, ok := restartSlotTEndingSetup(t, f)
	if !ok {
		return
	}
	// The removal of the old worker's pid record waits for the record store's lock, which the row holds.
	unlock := f.holdRecords()
	hold.release()
	synctest.Wait()
	events := f.log.snapshot()
	if !slices.Contains(events, "appended:worker-exit") {
		t.Fatalf("the old worker's exit record was not appended after its release; events %q", events)
	}
	if n := restartSlotTCount(events, "launching"); n != 0 {
		t.Errorf("a worker launch began before the old worker's pid record was removed; events %q", events)
	}
	if got := f.recordState(); got != "present" {
		t.Errorf("the old worker's pid record is %s while the record store's lock is held; want present", got)
	}
	unlock()
	// The removal retries the lock on its own timer; sleeping past it lets virtual time reach the retry.
	time.Sleep(restartSlotTLockRetry)
	synctest.Wait()
	events = f.log.snapshot()
	if got := f.recordState(); got != "absent" {
		t.Errorf("the old worker's pid record is %s after the record store's lock was given up; want absent", got)
	}
	exit, launching := restartSlotTIndex(events, "appended:worker-exit", 1), restartSlotTIndex(events, "launching", 1)
	if exit < 0 || launching < exit {
		t.Errorf("the launch began at event %d and the old worker's exit record was appended at %d; want the launch after it: %q", launching, exit, events)
	}
	if i := slices.IndexFunc(events, func(e string) bool { return strings.HasPrefix(e, "launching-record:") }); i < 0 || events[i] != "launching-record:absent" {
		t.Errorf("at the launch's hook the old worker's pid record was not absent; events %q", events)
	}
	restartSlotTSettled(t, f)
}

func restartSlotTEndingNoPause(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{})
	hold, ok := restartSlotTEndingSetup(t, f)
	if !ok {
		return
	}
	// The release instant is taken before the release, and the launch instant at the launch's own hook. Virtual time
	// is then advanced to just before the primed crash pause would end: a start that waited for the crash pause has
	// not launched by then.
	released := time.Now()
	hold.release()
	time.Sleep(restartSlotTPrimedPause - time.Nanosecond)
	synctest.Wait()
	at := f.firstLaunch.Load()
	if at == nil {
		t.Fatalf("no worker launch began within %v of the release of the old worker's exit record: the start waited for the crash pause; events %q", restartSlotTPrimedPause-time.Nanosecond, f.log.snapshot())
	}
	if elapsed := at.Sub(released); elapsed >= restartSlotTPrimedPause {
		t.Errorf("the launch began %v after the old worker's exit record was released; want it before the crash pause of %v", elapsed, restartSlotTPrimedPause)
	}
	restartSlotTSettled(t, f)
}

func restartSlotTLaunchingNotAdmitted(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{checks: 1})
	f.s.tasks.Go(f.s.startWorker)
	synctest.Wait()
	if !restartSlotTClosed(f.checks[0].entered) {
		t.Fatalf("the first launch's check before the start fence admits it was not reached; events %q", f.log.snapshot())
	}
	if err := restartSlotTRestart(t.Context(), f.s, "{}"); err != nil {
		t.Fatalf("restart(%q) = %v; want nil", "{}", err)
	}
	if diff := gocmp.Diff([]restartSlotTRecord{restartSlotTRequest(f.s.pid, "drain", 0)}, f.requests()); diff != "" {
		t.Errorf("request records (-want +got):\n%s", diff)
	}
	f.checks[0].release()
	synctest.Wait()
	events := f.log.snapshot()
	var steps []string
	for _, e := range events {
		if e == "check" || e == "start" {
			steps = append(steps, e)
		}
	}
	if diff := gocmp.Diff([]string{"check", "check", "start"}, steps); diff != "" {
		t.Errorf("launch steps (-want +got): the held attempt must be discarded and a new one reach the start:\n%s", diff)
	}
	if !slices.Contains(events, "ended:false") {
		t.Errorf("the held attempt did not end without a process; events %q", events)
	}
	restartSlotTLocked(t, f.s, func() {
		if f.s.pendingStart != 0 || !f.s.launching {
			t.Errorf("pending ticket %d and a launch under way %v; want only the new attempt, held in its start", f.s.pendingStart, f.s.launching)
		}
	})
	f.noFatal()
}

func restartSlotTLaunchingAdmitted(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{starts: 1})
	f.s.tasks.Go(f.s.startWorker)
	synctest.Wait()
	if !restartSlotTClosed(f.starts[0].entered) {
		t.Fatalf("the first launch's start after the start fence admitted it was not reached; events %q", f.log.snapshot())
	}
	if err := restartSlotTRestart(t.Context(), f.s, "{}"); err != nil {
		t.Fatalf("restart(%q) = %v; want nil", "{}", err)
	}
	if diff := gocmp.Diff([]restartSlotTRecord{restartSlotTRequest(f.s.pid, "drain", 0)}, f.requests()); diff != "" {
		t.Errorf("request records (-want +got):\n%s", diff)
	}
	synctest.Wait()
	restartSlotTLocked(t, f.s, func() {
		if f.s.pendingStart != 0 {
			t.Errorf("the acceptance during an admitted launch left ticket %d pending; want no other start", f.s.pendingStart)
		}
		if a := f.s.launchAction; a == nil || !restartSlotTClosed(a.requested) {
			t.Errorf("the admitted launch carries action %v; want the request's action, its barrier closed", a)
		}
	})
	f.starts[0].release()
	synctest.Wait()
	restartSlotTSettled(t, f)
}

func restartSlotTCurrent(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{})
	w := f.fakeWorker(true, false)
	if err := restartSlotTRestart(t.Context(), f.s, "{}"); err != nil {
		t.Fatalf("restart(%q) = %v; want nil", "{}", err)
	}
	if diff := gocmp.Diff([]restartSlotTRecord{restartSlotTRequest(f.s.pid, "drain", restartSlotTFakePID)}, f.requests()); diff != "" {
		t.Errorf("request records (-want +got):\n%s", diff)
	}
	synctest.Wait()
	restartSlotTLocked(t, f.s, func() {
		action, latest := w.restart, w.lastRequested
		switch {
		case action == nil:
			t.Error("the current worker carries no restart action after the acceptance")
		case !restartSlotTClosed(action.requested) || latest != action.requested:
			t.Errorf("the action's barrier is closed: %v, and it is the worker's latest request barrier: %v; want both once the request was journaled", restartSlotTClosed(action.requested), latest == action.requested)
		}
		if f.s.choiceEpoch != 1 {
			t.Errorf("the choice epoch is %d after one acceptance; want 1", f.s.choiceEpoch)
		}
	})
}

func restartSlotTCurrentAgain(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{})
	w := f.fakeWorker(true, false)
	if err := restartSlotTRestart(t.Context(), f.s, "{}"); err != nil {
		t.Fatalf("the first restart = %v; want nil", err)
	}
	first, _ := restartSlotTWorkerState(f.s, w)
	if first == nil {
		t.Fatal("the current worker carries no restart action after the first acceptance")
	}
	firstRequested := first.requested
	if err := restartSlotTRestart(t.Context(), f.s, "{}"); err != nil {
		t.Fatalf("the second restart = %v; want nil", err)
	}
	want := restartSlotTRequest(f.s.pid, "drain", restartSlotTFakePID)
	if diff := gocmp.Diff([]restartSlotTRecord{want, want}, f.requests()); diff != "" {
		t.Errorf("request records (-want +got):\n%s", diff)
	}
	synctest.Wait()
	restartSlotTLocked(t, f.s, func() {
		second, latest := w.restart, w.lastRequested
		if second == nil {
			t.Error("the worker's action was cleared by the second restart; want it untouched")
		} else if second != first || second.requested != firstRequested {
			t.Errorf("the worker's action changed with the second restart (same action: %v, same barrier: %v); want it untouched", second == first, second.requested == firstRequested)
		}
		if latest == firstRequested || !restartSlotTClosed(latest) || f.s.lastRequested != latest {
			t.Errorf("the worker's latest request barrier is the first one: %v, closed: %v, the supervisor's latest: %v; want the second request's, closed once it was journaled", latest == firstRequested, restartSlotTClosed(latest), f.s.lastRequested == latest)
		}
		if f.s.choiceEpoch != 2 {
			t.Errorf("the choice epoch is %d after two acceptances; want 2, one commit each", f.s.choiceEpoch)
		}
	})
}

// restartSlotTWorkerState returns the restart action of w and the barrier of the newest request that concerns w.
func restartSlotTWorkerState(s *shim, w *workerProc) (*restartAction, chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return w.restart, w.lastRequested
}

func restartSlotTLatestBeforeExit(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{})
	w := f.fakeWorker(true, false)
	if err := restartSlotTRestart(t.Context(), f.s, "{}"); err != nil {
		t.Fatalf("the first restart = %v; want nil", err)
	}
	// The second request is held in its append; it is recognised by its event, armed only once the first returned.
	hold := restartSlotTArm(t, f.journal, restartSlotTRequested)
	result := f.calls.async(t.Context(), f.s, "{}")
	synctest.Wait()
	if !restartSlotTClosed(hold.entered) {
		err, _ := restartSlotTReturned(result)
		t.Fatalf("the append of the second request record was not reached; the restart returned %v", err)
	}
	f.s.tasks.Go(func() { f.s.awaitExit(w) })
	synctest.Wait()
	events := f.log.snapshot()
	if !slices.Contains(events, "barriers:1") {
		t.Errorf("the exit watcher collected %q; want one barrier, the latest request's", events)
	}
	if restartSlotTCount(events, "appending:worker-exit") != 0 {
		t.Errorf("the exit record was appended while the latest request record was still being appended; events %q", events)
	}
	hold.release()
	synctest.Wait()
	if err, ok := restartSlotTReturned(result); !ok || err != nil {
		t.Fatalf("the second restart returned %v (returned: %v); want nil", err, ok)
	}
	events = f.log.snapshot()
	if second, exit := restartSlotTIndex(events, "appended:"+restartSlotTRequested, 2), restartSlotTIndex(events, "appending:worker-exit", 1); second < 0 || exit < second {
		t.Errorf("the exit record was appended at event %d and the second request record at %d; want the exit after it: %q", exit, second, events)
	}
}

func restartSlotTContention(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{})
	w := f.fakeWorker(true, false)
	hold := restartSlotTArm(t, f.journal, restartSlotTRequested)
	first := f.calls.async(t.Context(), f.s, "{}")
	synctest.Wait()
	if !restartSlotTClosed(hold.entered) {
		err, _ := restartSlotTReturned(first)
		t.Fatalf("the first request record's append was not reached; the restart returned %v", err)
	}
	var action *restartAction
	var barrier chan struct{}
	restartSlotTLocked(t, f.s, func() {
		action, barrier = w.restart, f.s.lastRequested
		if f.s.choiceEpoch != 1 || action == nil || barrier == nil || action.requested != barrier || restartSlotTClosed(barrier) {
			t.Errorf("while the first request record is appended: epoch %d, action %v, latest barrier set %v; want epoch 1 and the first request's action with its open barrier as the latest", f.s.choiceEpoch, action, barrier != nil)
		}
	})
	second := f.calls.async(t.Context(), f.s, "{}")
	synctest.Wait()
	if err, done := restartSlotTReturned(second); done {
		t.Errorf("the second restart returned %v while the first one's request record was being appended; want it waiting for the slot", err)
	}
	restartSlotTLocked(t, f.s, func() {
		if f.s.choiceEpoch != 1 || f.s.lastRequested != barrier || w.lastRequested != barrier {
			t.Errorf("while the first request record is appended the second request committed (epoch %d); want epoch 1 and the first request's barrier as the latest", f.s.choiceEpoch)
		}
	})
	if recs := f.requests(); len(recs) != 0 {
		t.Errorf("request records %+v while the first one is being appended; want none", recs)
	}
	hold.release()
	synctest.Wait()
	for i, result := range []<-chan error{first, second} {
		if err, ok := restartSlotTReturned(result); !ok || err != nil {
			t.Errorf("restart %d returned %v (returned: %v); want nil", i+1, err, ok)
		}
	}
	want := restartSlotTRequest(f.s.pid, "drain", restartSlotTFakePID)
	if diff := gocmp.Diff([]restartSlotTRecord{want, want}, f.requests()); diff != "" {
		t.Errorf("request records (-want +got):\n%s", diff)
	}
	events := f.log.snapshot()
	if appended, appending := restartSlotTIndex(events, "appended:"+restartSlotTRequested, 1), restartSlotTIndex(events, "appending:"+restartSlotTRequested, 2); appended < 0 || appending < appended {
		t.Errorf("the second request record was appended at event %d and the first one's append ended at %d; want the second after the first: %q", appending, appended, events)
	}
	restartSlotTLocked(t, f.s, func() {
		if f.s.choiceEpoch != 2 || w.restart != action || w.lastRequested == barrier || !restartSlotTClosed(w.lastRequested) || f.s.lastRequested != w.lastRequested {
			t.Errorf("after both acceptances: epoch %d, first action kept %v, latest barrier moved %v and closed %v; want epoch 2, the first action, and the second request's closed barrier as the latest", f.s.choiceEpoch, w.restart == action, w.lastRequested != barrier, restartSlotTClosed(w.lastRequested))
		}
	})
}

// restartSlotTTicket runs the ticketed start with ticket on a call of its own, lets every goroutine block and reports
// whether the call returned. A call that runs its launch itself stays in the row's start until the row's cleanup,
// which opens the start and joins the call.
func restartSlotTTicket(t *testing.T, f *restartSlotTFixture, ticket uint64) bool {
	t.Helper()
	result := f.calls.run(func() error { return restartSlotTStartTicket(f.s, ticket) })
	synctest.Wait()
	err, returned := restartSlotTReturned(result)
	if returned && err != nil {
		t.Fatal(err)
	}
	return returned
}

func restartSlotTStaleTicket(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{})
	// Two starts were scheduled; only the newer one is pending, and the slot would otherwise admit a start.
	f.s.mu.Lock()
	f.s.startSeq += 2
	stale, newer := f.s.startSeq-1, f.s.startSeq
	f.s.pendingStart, f.s.pendingImmediate = newer, true
	f.s.mu.Unlock()
	if !restartSlotTTicket(t, f, stale) {
		t.Fatalf("the stale ticket's start did not return: it was admitted and is held in the start; events %q", f.log.snapshot())
	}
	if n := restartSlotTCount(f.log.snapshot(), "launching"); n != 0 {
		t.Errorf("the stale ticket began %d worker launches; want none", n)
	}
	restartSlotTLocked(t, f.s, func() {
		if f.s.pendingStart != newer || f.s.launching {
			t.Errorf("after the stale ticket: pending ticket %d, a launch under way %v; want the newer ticket %d still pending and no launch", f.s.pendingStart, f.s.launching, newer)
		}
	})
	// Whether the newer ticket's call returns before or after its launch runs is not judged: once every goroutine is
	// blocked, its launch was observed, the stand-in is at its start, and no ticket is pending.
	restartSlotTTicket(t, f, newer)
	restartSlotTSettled(t, f)
}

func restartSlotTZeroTicket(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{})
	if !restartSlotTTicket(t, f, 0) {
		t.Fatalf("the zero ticket's start did not return: it was admitted and is held in the start; events %q", f.log.snapshot())
	}
	if n := restartSlotTCount(f.log.snapshot(), "launching"); n != 0 {
		t.Errorf("the zero ticket began %d worker launches; want none", n)
	}
	restartSlotTLocked(t, f.s, func() {
		if f.s.launching {
			t.Error("a launch is under way after the zero ticket; want none")
		}
	})
}

// restartSlotTStopped checks that err is the stopping error and that nothing was journaled or committed.
func restartSlotTStopped(t *testing.T, f *restartSlotTFixture, err error, epoch uint64) {
	t.Helper()
	if !errors.Is(err, supervisor.ErrRestartStopping) {
		t.Errorf("restart = %v; want an error matching supervisor.ErrRestartStopping", err)
	}
	if recs := f.requests(); len(recs) != 0 {
		t.Errorf("request records %+v; want none", recs)
	}
	if got := restartSlotTSafe(f.s, func() uint64 { return f.s.choiceEpoch }); got != epoch {
		t.Errorf("the choice epoch is %d; want %d, unchanged", got, epoch)
	}
}

func restartSlotTStopInSlotWait(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{})
	// The slot is taken by an acceptance in progress, which the row stands for; the row's cleanup frees it.
	f.s.restartSlot <- struct{}{}
	t.Cleanup(func() {
		select {
		case <-f.s.restartSlot:
		default:
		}
	})
	result := f.calls.async(t.Context(), f.s, "{}")
	synctest.Wait()
	if err, done := restartSlotTReturned(result); done {
		t.Fatalf("restart returned %v while the slot was taken; want it waiting for the slot", err)
	}
	f.s.stop("")
	synctest.Wait()
	err, done := restartSlotTReturned(result)
	if !done {
		t.Fatal("restart did not return after the stop while it waited for the slot")
	}
	restartSlotTStopped(t, f, err, 0)
}

func restartSlotTStopFirst(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{})
	f.s.stop("")
	err := restartSlotTRestart(t.Context(), f.s, "{}")
	restartSlotTStopped(t, f, err, 0)
}

func restartSlotTStopInPreparation(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{unprepared: true})
	// Another caller's preparation is under way, as prepareConfigured marks it; it never ends during the row. The
	// row's cleanup ends it, so that a wait that ignores the stop returns.
	running := make(chan struct{})
	f.s.mu.Lock()
	f.s.configuring = running
	f.s.mu.Unlock()
	t.Cleanup(func() {
		f.s.mu.Lock()
		if f.s.configuring == running {
			f.s.configuring = nil
		}
		f.s.mu.Unlock()
		close(running)
	})
	result := f.calls.async(t.Context(), f.s, "{}")
	synctest.Wait()
	if err, done := restartSlotTReturned(result); done {
		t.Fatalf("restart returned %v while another caller's preparation was under way; want it waiting for the preparation", err)
	}
	if n := len(f.s.restartSlot); n != 1 {
		t.Errorf("the blocked restart holds %d slots; want it past the slot, waiting for the preparation", n)
	}
	f.s.stop("")
	synctest.Wait()
	err, done := restartSlotTReturned(result)
	if !done {
		t.Fatal("restart did not return after the stop while it waited for the preparation")
	}
	restartSlotTStopped(t, f, err, 0)
}

func restartSlotTPreparesFirst(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{unprepared: true})
	result := f.calls.async(t.Context(), f.s, "{}")
	synctest.Wait()
	err, ok := restartSlotTReturned(result)
	switch {
	case !ok:
		t.Errorf("restart(%q) on a supervisor whose configured launch was never prepared did not return", "{}")
	case err == nil:
		t.Errorf("restart(%q) on a supervisor whose configured executable does not exist = nil; want its preparation failure", "{}")
	case errors.Is(err, errRestartSlotTPanicked), errors.Is(err, workerproc.ErrCandidate), errors.Is(err, supervisor.ErrRestartStopping):
		t.Errorf("restart(%q) = %v; want the preparation's failure, neither a candidate refusal nor the stopping error", "{}", err)
	case !strings.Contains(err.Error(), "the worker executable "+f.s.executable+" did not report its version: "):
		t.Errorf("restart(%q) = %v; want the preparation's failure naming %s", "{}", err, f.s.executable)
	}
	if recs := f.requests(); len(recs) != 0 {
		t.Errorf("request records %+v; want none", recs)
	}
	if got := restartSlotTSafe(f.s, func() uint64 { return f.s.choiceEpoch }); got != 0 {
		t.Errorf("the choice epoch is %d after a failed preparation; want 0", got)
	}
}

func restartSlotTRefusedCandidate(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{})
	before := restartSlotTSafe(f.s, func() workerproc.Launch { return f.s.choice })
	body := restartSlotTBody(t, filepath.Join(f.s.state, "no-such-candidate"))
	err := restartSlotTRestart(t.Context(), f.s, body)
	if !errors.Is(err, workerproc.ErrCandidate) {
		t.Errorf("restart(%s) = %v; want an error matching workerproc.ErrCandidate", body, err)
	}
	if recs := f.requests(); len(recs) != 0 {
		t.Errorf("request records %+v; want none", recs)
	}
	epoch, choice := restartSlotTSafe(f.s, func() uint64 { return f.s.choiceEpoch }), restartSlotTSafe(f.s, func() workerproc.Launch { return f.s.choice })
	if epoch != 0 || choice != before {
		t.Errorf("after a refused candidate the choice epoch is %d and the choice changed: %v; want epoch 0 and the configured choice", epoch, choice != before)
	}
}

func restartSlotTRequesterGone(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := restartSlotTRestart(ctx, f.s, "{}"); err != nil {
		t.Fatalf("restart(%q) under a requester context that had ended = %v; want nil", "{}", err)
	}
	if diff := gocmp.Diff([]restartSlotTRecord{restartSlotTRequest(f.s.pid, "start", 0)}, f.requests()); diff != "" {
		t.Errorf("request records (-want +got):\n%s", diff)
	}
	synctest.Wait()
	restartSlotTSettled(t, f)
}

func restartSlotTStopAfterCommit(t *testing.T) {
	f := restartSlotTNew(t, restartSlotTOptions{})
	// The current choice before the request is a distinct, prepared launch at the same version: another regular file
	// of the row's state root. The request names the configured executable by its path, which the chooser selects
	// without a version command, so the committed choice differs from the current one.
	seed, err := f.stateDir.OpenFile("restart-slots-current", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o700)
	if err != nil {
		t.Fatalf("fixture error: create the seeded current executable: %v", err)
	}
	if err := seed.Close(); err != nil {
		t.Fatalf("fixture error: close the seeded current executable: %v", err)
	}
	found, err := inspect(filepath.Join(f.s.state, "restart-slots-current"))
	if err != nil {
		t.Fatalf("fixture error: inspect the seeded current executable: %v", err)
	}
	current, err := workerproc.NewConfiguredLaunch(found, restartSlotTVersion)
	if err != nil {
		t.Fatalf("fixture error: make the seeded current launch: %v", err)
	}
	f.s.mu.Lock()
	configured := f.s.configured
	f.s.choice = current
	f.s.mu.Unlock()
	if current == configured {
		t.Fatal("fixture error: the seeded current launch is the configured one")
	}
	body := restartSlotTBody(t, configured.Image().Path)
	hold := restartSlotTArm(t, f.journal, restartSlotTRequested)
	result := f.calls.async(t.Context(), f.s, body)
	synctest.Wait()
	if !restartSlotTClosed(hold.entered) {
		err, _ := restartSlotTReturned(result)
		t.Fatalf("the request record's append was not reached; the restart returned %v", err)
	}
	// The record is appended only after the commit: the commit is checked now, and the stop comes after it.
	restartSlotTLocked(t, f.s, func() {
		if f.s.choiceEpoch != 1 || f.s.pendingStart == 0 || f.s.lastRequested == nil || restartSlotTClosed(f.s.lastRequested) {
			t.Errorf("while the request record is appended: epoch %d, pending ticket %d, open latest barrier %v; want the committed acceptance", f.s.choiceEpoch, f.s.pendingStart, f.s.lastRequested != nil && !restartSlotTClosed(f.s.lastRequested))
		}
		if f.s.choice != configured {
			t.Errorf("while the request record is appended the choice is the configured launch: %v, the seeded current one: %v; want exactly the configured launch", f.s.choice == configured, f.s.choice == current)
		}
	})
	f.s.stop("")
	hold.release()
	synctest.Wait()
	err, ok := restartSlotTReturned(result)
	if !ok {
		t.Fatal("restart did not return after the release of its request record")
	}
	if err != nil {
		t.Errorf("restart(%s) = %v; want nil: the request was committed before the stop", body, err)
	}
	if diff := gocmp.Diff([]restartSlotTRecord{restartSlotTRequest(f.s.pid, "start", 0)}, f.requests()); diff != "" {
		t.Errorf("request records (-want +got):\n%s", diff)
	}
	if got := restartSlotTSafe(f.s, func() uint64 { return f.s.choiceEpoch }); got != 1 {
		t.Errorf("the choice epoch is %d after the stop; want 1, the commit kept", got)
	}
	if got := restartSlotTSafe(f.s, func() workerproc.Launch { return f.s.choice }); got != configured {
		t.Errorf("after the stop the choice is the configured launch: %v, the seeded current one: %v; want exactly the configured launch, the commit kept", got == configured, got == current)
	}
}
