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

package serveshim

import (
	"context"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// Process ownership in FinalWaitCommittedBirth. No code of this row signals, probes, waits for or reaps a process by
// its number.
//   - The supervisor: Run itself, called in this test process with the native fixture's staged image as its worker
//     executable and stopped by ending its context, as the rows of TestStopFinalWorkerWait stop theirs. Its stop,
//     its join and everything else it does on the way out are its own.
//   - The version command: the native fixture's version role, started, read and reaped by Run's own preparation of
//     its configured launch. The row accepts its connection on the version ticket and admits it bound to the process
//     ID the fixture's connection carries in the kernel's peer credentials, as the configured-launch rows of
//     launch_choice_harness_process_test.go do: the test started no process it could bind the peer to. The row then
//     releases and acknowledges its version line, on which the role exits.
//   - The worker: the native fixture's worker role on the worker ticket, started, signalled and reaped only by Run's
//     supervisor and admitted by the row from the supervisor's own current worker, as TestBirthRecordLifecycle's rows
//     admit theirs (see the ownership notes of birth_record_lifecycle_process_test.go). The row holds the
//     supervisor's exit watcher before it waits for the worker, so the worker, which exits with status zero once the
//     stop closed its liveness pipe, stays an unreaped child of this test process until the hold is released; the
//     watcher then reaps it. Its own 60 s alarm ends it should every other owner be gone.
//   - The macOS identity helper: as in TestBirthRecordLifecycle. The venue guard runs once in the package's TestMain.
//
// Files: the row writes nothing in the state root. It reads the birth directory through the held state root, without
// following a link, after a type check, at most fwbTBirthEntries entries and at most the largest birth encoding plus
// one byte per entry.
//
// Bounds: every wait of the row body ends by the row context's deadline, birthRecordTRowBound from the row's start,
// each taking the earlier of its own bound and that deadline, with one exception: the version peer's admission runs
// under that peer's own finite absolute deadline, fixed when the fixture accepted its connection, and not under the
// row's context. The cleanup's joins are outside it: Run's return within birthRecordTJoin of the cleanup's
// cancellation and the let-go watcher's ExitHandled call within birthRecordTWait after that. File system calls have no
// wall-clock bound of their own.

const (
	// fwbTExitWait is the supervisor's bound on each wait for a stopping worker's exit, three seconds
	// (lib/commands.js:2544), the last of which follows the SIGKILL attempt (lib/commands.js:2590-2592).
	fwbTExitWait = 3 * time.Second
	// fwbTSlack is the margin of the elapsed-time ceiling, half an exit wait, as in TestStopFinalWorkerWait: a join
	// that waits once more for the worker by the same bound is at least twice the slack late.
	fwbTSlack = fwbTExitWait / 2
	// fwbTEscalations is the number of escalations a stop makes against a worker that does not exit: SIGTERM, then
	// the SIGKILL attempt.
	fwbTEscalations = 2
	// fwbTBirthEntries is the most entries the birth directory may hold for a snapshot, its lock file included.
	fwbTBirthEntries = 64
)

// fwbTEntry is what the row saw of one entry of the birth directory: its identity, times and bytes.
type fwbTEntry struct {
	Ino          uint64
	Size         int64
	Mtime, Ctime int64
	Data         string
}

// fwbTBirths is what the row saw of the birth directory: absent, or the directory's own identity and times and every
// entry but the store's lock file. A record created in or removed from the directory changes its entries and its
// times.
type fwbTBirths struct {
	Absent       bool
	Ino          uint64
	Mtime, Ctime int64
	Entries      map[string]fwbTEntry
}

// fwbTSnapshot reads the birth directory through r's held state root: it opens the directory without following a link
// and checks that the opened directory is the entry it looked up, lists at most fwbTBirthEntries+1 names, examines
// each entry but the lock file through that descriptor without following a link, and reads each with r.read, which
// checks the entry's type and identity and reads at most the largest birth encoding plus one byte. Only "no such
// file" proves the directory absent; any other failure, a replaced directory or too many entries fails the row.
func fwbTSnapshot(r *birthRecordTRow) fwbTBirths {
	r.t.Helper()
	info, err := r.root.Lstat(birthRecordTDir)
	if errors.Is(err, os.ErrNotExist) {
		return fwbTBirths{Absent: true}
	}
	if err != nil {
		r.t.Fatalf("look up the birth directory: %v", err)
	}
	if !info.IsDir() {
		r.t.Fatalf("the birth directory is %v, not a directory", info.Mode())
	}
	d, err := r.root.OpenFile(birthRecordTDir, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		r.t.Fatalf("open the birth directory: %v", err)
	}
	defer func() { _ = d.Close() }()
	if opened, err := d.Stat(); err != nil || !os.SameFile(info, opened) {
		r.t.Fatalf("the birth directory was replaced between its lookup and its open (%v)", err)
	}
	fd := int(d.Fd())
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		r.t.Fatalf("examine the birth directory: %v", err)
	}
	names, err := d.Readdirnames(fwbTBirthEntries + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		r.t.Fatalf("list the birth directory: %v", err)
	}
	if len(names) > fwbTBirthEntries {
		r.t.Fatalf("the birth directory holds more than %d entries", fwbTBirthEntries)
	}
	b := fwbTBirths{Ino: st.Ino, Mtime: st.Mtim.Nano(), Ctime: st.Ctim.Nano(), Entries: make(map[string]fwbTEntry, len(names))}
	for _, name := range names {
		if name == birthRecordTLock {
			continue
		}
		var est unix.Stat_t
		if err := unix.Fstatat(fd, name, &est, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			r.t.Fatalf("examine the birth directory's entry %s: %v", name, err)
		}
		data, ok := r.read(filepath.Join(birthRecordTDir, name))
		if !ok {
			r.t.Fatalf("the birth directory's entry %s vanished while it was read", name)
		}
		b.Entries[name] = fwbTEntry{Ino: est.Ino, Size: est.Size, Mtime: est.Mtim.Nano(), Ctime: est.Ctim.Nano(), Data: string(data)}
	}
	return b
}

// fwbTCall is one call of a hook that names a worker: the pid it named and the time the hook took as its last step.
type fwbTCall struct {
	pid int
	at  time.Time
}

// fwbTWatch is what the row observes through the ExitAwaiting, Escalating and ExitHandled hooks. Every hook records
// its call before it does anything that could wait, and none waits for the row except the held ExitAwaiting call.
type fwbTWatch struct {
	// held receives the pid of the first ExitAwaiting call, which waits until release is called; later calls pass.
	held    chan int
	gate    chan struct{}
	release func()
	// changed is signalled after every recorded call.
	changed chan struct{}

	mu          sync.Mutex
	heldPID     int
	escalations []fwbTCall
	handled     []int
}

func fwbTNewWatch() *fwbTWatch {
	w := &fwbTWatch{held: make(chan int, 1), gate: make(chan struct{}), changed: make(chan struct{}, 1)}
	w.release = sync.OnceFunc(func() { close(w.gate) })
	return w
}

// note wakes a waiter of changed.
func (w *fwbTWatch) note() {
	select {
	case w.changed <- struct{}{}:
	default:
	}
}

// hold is the ExitAwaiting hook: it holds its first call until release, recording the pid first.
func (w *fwbTWatch) hold(pid int) {
	w.mu.Lock()
	first := w.heldPID == 0
	if first {
		w.heldPID = pid
	}
	w.mu.Unlock()
	if !first {
		return
	}
	w.held <- pid
	<-w.gate
}

// escalate is the Escalating hook. It records the pid and the time, taken under the row's mutex as the hook's last
// step; it never waits for the row.
func (w *fwbTWatch) escalate(pid int) {
	w.mu.Lock()
	w.escalations = append(w.escalations, fwbTCall{pid: pid, at: time.Now()})
	w.mu.Unlock()
	w.note()
}

// handle is the ExitHandled hook.
func (w *fwbTWatch) handle(pid int) {
	w.mu.Lock()
	w.handled = append(w.handled, pid)
	w.mu.Unlock()
	w.note()
}

// escalationsOf returns the times of the escalations made for pid, in order, and the pids of every other call.
func (w *fwbTWatch) escalationsOf(pid int) (times []time.Time, others []int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, c := range w.escalations {
		if c.pid == pid {
			times = append(times, c.at)
		} else {
			others = append(others, c.pid)
		}
	}
	return times, others
}

// handledOf reports whether the exit watcher of pid returned, and the pids of every other ExitHandled call.
func (w *fwbTWatch) handledOf(pid int) (seen bool, others []int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, p := range w.handled {
		if p == pid {
			seen = true
		} else {
			others = append(others, p)
		}
	}
	return seen, others
}

// until waits until cond holds or by is reached, and reports whether cond held; cond is checked once more at the end.
func (w *fwbTWatch) until(by time.Time, cond func() bool) bool {
	for !cond() {
		wait := time.Until(by)
		if wait <= 0 {
			return cond()
		}
		timer := time.NewTimer(wait)
		select {
		case <-w.changed:
		case <-timer.C:
		}
		timer.Stop()
	}
	return true
}

// fwbTRun is the row's Run: its cancellation, the channel closed once it returned, what it returned and the time
// taken in its goroutine immediately after it returned, before done is closed.
type fwbTRun struct {
	cancel context.CancelFunc
	done   chan struct{}
	result error
	doneAt time.Time
}

// fwbTStart stages the native fixture's image with one version ticket and one worker ticket, runs Run on it in this
// process with the harness's hooks of TestBirthRecordLifecycle and w's, admits the version command of Run's own
// preparation and starts the admissions of the worker launch. The cleanup that runs first cancels Run, releases w's
// hold and the report timer's, waits for Run's return and then for the let-go exit watcher's ExitHandled call, each
// within its bound; the harness's cleanups follow, as birthRecordTStart orders them.
func fwbTStart(t *testing.T, w *fwbTWatch) (*birthRecordTRow, *fwbTRun) {
	t.Helper()
	o := birthRecordTOptions{workers: 1}
	image := os.Getenv(gatewaytest.NativeImageKey)
	if image == "" {
		t.Fatalf("infrastructure: the native fixture image is missing; run the process tier through make")
	}
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	stage, state := filepath.Join(home, "stage"), filepath.Join(home, "state")
	for _, dir := range []string{stage, state, filepath.Join(state, "logs")} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	trial, err := gatewaytest.PrepareNativeWorker(gatewaytest.NewEnv(home, nil, nil, map[string]string{gatewaytest.NativeImageKey: image}), stage, 1, o.workers)
	if err != nil {
		t.Fatalf("fixture error: PrepareNativeWorker: %v", err)
	}
	t.Cleanup(func() {
		if err := trial.Close(); err != nil {
			t.Errorf("fixture error: close the native fixture trial: %v", err)
		}
	})
	path, err := trial.VerifiedPath()
	if err != nil {
		t.Fatalf("fixture error: VerifiedPath: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), birthRecordTRowBound)
	t.Cleanup(cancel)
	r := &birthRecordTRow{
		t: t, ctx: ctx, trial: trial, path: path, state: state, token: birthRecordTToken(t), stderr: new(birthRecordTBuffer),
		workers: o.workers, launches: make(chan *birthRecordTEpoch, o.workers+2), admitted: make(chan *birthRecordTWorker, o.workers),
		failed: make(chan struct{}), reportGate: make(chan struct{}), stopDone: make(chan struct{}),
		changed: make(chan struct{}, 1), admitDone: make(chan struct{}),
	}
	r.openReport = sync.OnceFunc(func() { close(r.reportGate) })
	r.image = birthRecordTImageOf(t, stage, path)
	if r.root, err = os.OpenRoot(state); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.root.Close() })

	fixture := gatewaytest.NewEnv(home, nil, nil, map[string]string{"MODEL_GATEWAY_STATE_DIR": state})
	entries := make([]string, 0, len(fixture))
	for k, v := range fixture {
		entries = append(entries, k+"="+v)
	}
	hooks := r.hooks(o)
	// The supervisor Run made is the harness's: its LaunchEnded hook and the admissions read its current worker. The
	// hook runs before Run starts its first task, which every later reader follows.
	hooks.SupervisorReady = func(s *shim) { r.s = s }
	hooks.ExitAwaiting, hooks.Escalating, hooks.ExitHandled = w.hold, w.escalate, w.handle

	admitCtx, stopAdmits := context.WithCancel(ctx)
	r.stopAdmits = stopAdmits
	go r.admit(admitCtx)
	t.Cleanup(r.endAdmissions)

	runCtx, cancelRun := context.WithCancel(t.Context())
	run := &fwbTRun{cancel: cancelRun, done: make(chan struct{})}
	go func() {
		defer close(run.done)
		run.result = Run(WithHooks(runCtx, hooks), Options{
			Environment: entries, Home: func() (string, error) { return home, nil }, Executable: path,
			Version: birthRecordTVersion, Stdout: io.Discard, Stderr: r.stderr,
		})
		run.doneAt = time.Now()
	}()
	// Registered after the harness's cleanups, so that it runs before them: a row that ends early stops Run, lets the
	// held watcher go and confirms that watcher's end through its ExitHandled call before the admissions end and the
	// trial is closed. Whether Run returned or not, the acknowledgment is checked on its own.
	t.Cleanup(func() {
		run.cancel()
		w.release()
		r.openReport()
		timer := time.NewTimer(birthRecordTJoin)
		select {
		case <-run.done:
		case <-timer.C:
			select {
			case <-run.done:
			default:
				t.Errorf("Run did not return within %v of the cleanup's cancellation and the release of the held exit watcher", birthRecordTJoin)
			}
		}
		timer.Stop()
		w.mu.Lock()
		pid := w.heldPID
		w.mu.Unlock()
		if pid == 0 {
			return
		}
		if !w.until(time.Now().Add(birthRecordTWait), func() bool { seen, _ := w.handledOf(pid); return seen }) {
			t.Errorf("test infrastructure: the reap of worker %d by its let-go exit watcher is unconfirmed: no ExitHandled call for it within %v; the watcher may outlive the row", pid, birthRecordTWait)
		}
	})

	// Run's preparation runs the configured executable's version command, the fixture's version role, whose answer
	// the row releases; the worker launch comes only after it.
	peer, err := trial.AcceptLaunch(ctx, gatewaytest.NativeVersion, 0)
	if err != nil {
		t.Fatalf("fixture error: the version command of Run's preparation did not connect on its ticket: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	// Admit takes no context: its write is bounded by the peer's own finite absolute deadline, not by the row's.
	if err := peer.Admit(peer.PID()); err != nil {
		t.Fatalf("fixture error: admit the version command: %v", err)
	}
	if err := peer.ReadAnnounce(ctx); err != nil {
		t.Fatalf("fixture error: the version command's announcement: %v", err)
	}
	if err := peer.RequestVersion(ctx); err != nil {
		t.Fatalf("fixture error: release the version command's line: %v", err)
	}
	if err := peer.Acknowledge(ctx); err != nil {
		t.Fatalf("fixture error: acknowledge the version command's line: %v", err)
	}
	return r, run
}

// FinalWaitCommittedBirth is a leaf of TestStopFinalWorkerWait that decides, with a birth the supervisor committed,
// that an exit watcher which completes after Run returned leaves the birth directory as it was at Run's return. The
// worker is the native fixture's worker role, whose running image is the launched file on every system, so its birth
// is committed wherever the supervisor samples its own process. The row holds the exit watcher before it observes the
// worker's exit, ends Run's context, and requires Run to return by the SIGKILL attempt plus one exit wait, measured
// from the return's own timestamp; the origin is the admitted worker's Escalating call that precedes the attempt,
// because the signal leaves no trace on an unreaped child. It then lets the watcher go and, once ExitHandled reported
// that watcher's end, compares the birth directory and stderr with what they were at Run's return.
func FinalWaitCommittedBirth(t *testing.T) {
	w := fwbTNewWatch()
	r, run := fwbTStart(t, w)
	wk := r.worker(1)
	select {
	case pid := <-w.held:
		if pid != wk.id.PID {
			t.Fatalf("the held exit watcher is for pid %d; want the admitted worker %d", pid, wk.id.PID)
		}
	case <-r.failed:
		t.Fatal(r.failure)
	case <-r.deadline():
		t.Fatalf("the hold of the worker's exit watcher before its observation did not happen within the row's wait; a missed window decides nothing")
	}
	// The eligible publication has run once Published is traced: no publication of the worker is left to race the stop.
	r.awaitEvent(wk, birthRecordTEvent{Hook: birthRecordTOnPublished})
	if n := birthRecordTCount(r.trace(wk), birthRecordTOnBirth); n != 1 {
		t.Fatalf("BirthRecorded calls of worker %d: %d; want one, so that the row decides about a committed birth", wk.id.PID, n)
	}
	rec := r.workerRecord(wk, wk.port())
	name := birthRecordTName(wk.id.PID, rec.StartToken)
	// The pre-stop check reads the directory through the row's own bounded snapshot, so that one entry-count policy
	// covers the row.
	if pre := fwbTSnapshot(r); pre.Absent {
		t.Errorf("once the worker is eligible: the birth directory is absent; want %q", []string{name})
	} else if diff := gocmp.Diff([]string{name}, slices.Sorted(maps.Keys(pre.Entries))); diff != "" {
		t.Errorf("once the worker is eligible: birth directory entries (-want +got):\n%s", diff)
	}
	rowEnd, _ := r.ctx.Deadline()

	run.cancel()
	// The worker exits once its liveness pipe ends and stays unreaped; the stop sends SIGTERM one exit wait later and
	// attempts SIGKILL one exit wait after that. The admitted worker's second Escalating call is the origin.
	var times []time.Time
	var others []int
	w.until(fwbTEarliest(time.Now().Add(fwbTEscalations*fwbTExitWait+birthRecordTWait), rowEnd), func() bool {
		times, others = w.escalationsOf(wk.id.PID)
		return len(others) > 0 || len(times) >= fwbTEscalations
	})
	if len(others) > 0 {
		t.Fatalf("test infrastructure: Escalating calls for pids %v, which are not the admitted worker %d", others, wk.id.PID)
	}
	if len(times) < fwbTEscalations {
		t.Fatalf("test infrastructure: the stop made %d escalations against worker %d, whose exit is unobserved, within the row's wait; the SIGKILL attempt's origin is unknown", len(times), wk.id.PID)
	}
	origin := times[fwbTEscalations-1]
	ceiling := fwbTExitWait + fwbTSlack
	by := origin.Add(ceiling)
	timer := time.NewTimer(time.Until(fwbTEarliest(by, rowEnd)))
	returned := false
	select {
	case <-run.done:
		returned = true
	case <-timer.C:
		select {
		case <-run.done:
			returned = true
		default:
		}
	}
	timer.Stop()
	switch {
	case !returned && rowEnd.Before(by):
		t.Fatalf("test infrastructure: the row's bound ended %v after the Escalating call that precedes the SIGKILL attempt, before the ceiling %v; Run's return is undecided", rowEnd.Sub(origin), ceiling)
	case !returned:
		t.Fatalf("Run had not returned %v after the Escalating call that precedes the SIGKILL attempt (the origin is that hook, not the signal), with the worker's exit unobserved; the ceiling is %v (the exit wait %v plus the slack %v)", time.Since(origin), ceiling, fwbTExitWait, fwbTSlack)
	}
	if late := run.doneAt.Sub(origin); late > ceiling {
		t.Errorf("Run returned %v after the Escalating call that precedes the SIGKILL attempt (the origin is that hook, not the signal), with the worker's exit unobserved; the ceiling is %v (the exit wait %v plus the slack %v)", late, ceiling, fwbTExitWait, fwbTSlack)
	}
	if run.result != nil {
		t.Errorf("Run returned %v; want nil", run.result)
	}

	at := fwbTSnapshot(r)
	stderr := r.stderr.String()
	if _, present := at.Entries[name]; at.Absent || !present {
		t.Fatalf("the committed birth %s of worker %d is missing from the birth directory at Run's return (directory absent %t, entries %q), before any observation of the worker's exit: a committed birth is retired only in the cleanup after that observation, and Run's own final writes do not include its retirement", name, wk.id.PID, at.Absent, slices.Sorted(maps.Keys(at.Entries)))
	}

	// The late watcher is let go; it reaps the worker and returns.
	w.release()
	var handled bool
	w.until(fwbTEarliest(time.Now().Add(birthRecordTWait), rowEnd), func() bool {
		handled, others = w.handledOf(wk.id.PID)
		return handled || len(others) > 0
	})
	switch {
	case len(others) > 0:
		t.Fatalf("test infrastructure: ExitHandled came for pids %v, not for the worker %d", others, wk.id.PID)
	case !handled:
		t.Fatalf("test infrastructure: the late exit watcher's end was not observed within the row's wait, so whether it changed the birth directory is undecided")
	}
	if diff := gocmp.Diff(at, fwbTSnapshot(r)); diff != "" {
		t.Errorf("the late exit watcher changed the birth directory, whose committed birth %s it must leave (-at Run's return +after the watcher):\n%s", name, diff)
	}
	if got := r.stderr.String(); got != stderr {
		t.Errorf("the late exit watcher wrote on stderr after Run returned: %q", strings.TrimPrefix(got, stderr))
	}
}

// fwbTEarliest returns the earlier of a and b.
func fwbTEarliest(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}
