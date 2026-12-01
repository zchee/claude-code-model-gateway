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
	"crypto/rand"
	json "encoding/json/v2"
	"errors"
	"io"
	"io/fs"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

const (
	// recTWatch bounds every wait of the record tests. It is hang protection only: a row passes or fails on the event
	// it waits for, never on the time it took.
	recTWatch = 15 * time.Second
	// recTRecordLimit bounds a record read; a record is far smaller, and the one byte beyond it proves an oversized file.
	recTRecordLimit = 64 << 10
	// recTMirrorLimit bounds a decimal mirror read: a process number has at most ten digits.
	recTMirrorLimit = 16
	// recTJournalLimit bounds a read of the lifecycle journal, which a row's supervisor writes only a few lines to.
	recTJournalLimit = 1 << 20
	// recTProvisionalWarning starts the line the supervisor prints when a worker's provisional record publication
	// fails, and when an eligible publication of a worker that is no longer current fails.
	recTProvisionalWarning = "model-gateway: could not publish the worker pid record: "
	// recTTrackingFatal starts the error Run returns when the current worker's eligible record publication fails.
	recTTrackingFatal = "model-gateway: the shim worker could not be tracked: "
	// recTGuardianFatal starts the error Run returns when the supervisor's own record publication fails.
	recTGuardianFatal = "model-gateway: shim supervisor could not publish its pid record: "
)

// recTState is the supervisor's state directory as the record tests observe it: a handle opened before Run started,
// through which every record is looked up, read and deliberately replaced, so that no operation of the test follows a
// path the supervisor could have replaced meanwhile.
type recTState struct {
	root *os.Root
	// dir is the directory's path, which a record names as its state root.
	dir string
	// lock is the record store's lock file, created exclusively by the test before Run and kept open, or nil. A
	// stand-in is published only under a flock on this descriptor.
	lock *os.File
}

// recTLockName is the record store's retained lock file in the state directory.
const recTLockName = "process-records.lock"

// recTLock returns a prepare function, to run after recTStateRoot's, that creates the record store's lock file
// exclusively in the fresh state directory before Run starts and keeps its descriptor until the supervisor has stopped.
// The supervisor's store opens and locks the same file; it never replaces or removes it.
func recTLock(t *testing.T, st *recTState) func(string) {
	t.Helper()
	return func(string) {
		f, err := st.root.OpenFile(recTLockName, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatalf("create the record lock before the supervisor starts: %v", err)
		}
		t.Cleanup(func() { _ = f.Close() })
		st.lock = f
	}
}

// verifyLock fails the test unless the entry named recTLockName is, without following a link, the very file the test
// created and holds open, with no second link to it.
func (st *recTState) verifyLock(t *testing.T) {
	t.Helper()
	held, err := st.lock.Stat()
	if err != nil {
		t.Fatalf("stat the held record lock: %v", err)
	}
	named := st.entry(t, recTLockName)
	if named == nil || !named.Mode().IsRegular() || !os.SameFile(held, named) {
		t.Fatalf("%s is no longer the lock file the test created before the supervisor started", recTLockName)
	}
	if sys, ok := held.Sys().(*syscall.Stat_t); !ok || sys.Nlink != 1 {
		t.Fatalf("the record lock the test created has %v links; want exactly one", held.Sys())
	}
}

// recTStateRoot returns the state handle and the prepare function that opens it. startOwnedShim runs that function
// before it starts the supervisor; the handle is closed after the supervisor's own cleanup has stopped it.
func recTStateRoot(t *testing.T) (*recTState, func(state string)) {
	t.Helper()
	st := new(recTState)
	return st, func(state string) {
		root, err := os.OpenRoot(state)
		if err != nil {
			t.Fatalf("open the state directory before the supervisor starts: %v", err)
		}
		t.Cleanup(func() { _ = root.Close() })
		st.root, st.dir = root, state
	}
}

// entry returns what is at name, or nil when nothing is. Only "no such file" proves absence; any other lookup error
// fails the test.
func (st *recTState) entry(t *testing.T, name string) fs.FileInfo {
	t.Helper()
	info, err := st.root.Lstat(name)
	switch {
	case err == nil:
		return info
	case errors.Is(err, fs.ErrNotExist):
		return nil
	}
	t.Fatalf("look up %s in the state directory: %v", name, err)
	return nil
}

// read returns the bytes of the regular file name, reporting false when nothing is there. The entry must be a regular
// file before it is opened and the same file once it is open, and the read is bounded by limit.
func (st *recTState) read(t *testing.T, name string, limit int) ([]byte, bool) {
	t.Helper()
	before := st.entry(t, name)
	if before == nil {
		return nil, false
	}
	if !before.Mode().IsRegular() {
		t.Fatalf("%s in the state directory is %v, not a regular file", name, before.Mode())
	}
	f, err := st.root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("open %s in the state directory: %v", name, err)
	}
	defer func() { _ = f.Close() }()
	opened, err := f.Stat()
	if err != nil {
		t.Fatalf("stat the open %s: %v", name, err)
	}
	if !opened.Mode().IsRegular() || !os.SameFile(before, opened) {
		t.Fatalf("%s in the state directory was replaced between its lookup and its open", name)
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(limit)+1))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	if len(data) > limit {
		t.Fatalf("%s is longer than %d bytes", name, limit)
	}
	return data, true
}

// record reads and decodes the record file name, reporting false when nothing is there.
func (st *recTState) record(t *testing.T, name string) (procinfo.Record, bool) {
	t.Helper()
	data, ok := st.read(t, name, recTRecordLimit)
	if !ok {
		return procinfo.Record{}, false
	}
	var rec procinfo.Record
	if err := json.Unmarshal(data, &rec); err != nil {
		t.Fatalf("decode %s: %v (%q)", name, err, data)
	}
	return rec, true
}

// mirror returns the content of the decimal mirror name, reporting false when nothing is there.
func (st *recTState) mirror(t *testing.T, name string) (string, bool) {
	t.Helper()
	data, ok := st.read(t, name, recTMirrorLimit)
	return string(data), ok
}

// replace publishes rec as the record name the way another publisher does: under the record store's exclusive lock,
// the authoritative JSON first and then, when withMirror is set, its decimal mirror, each written under a fresh name
// and renamed into place. Every operation goes through the directory held from before Run, and the lock is the file
// recTLock created before Run, verified before every attempt to take it. It is the one deliberate replacement of the
// supervisor's own files, and only of an entry that is a regular file or absent.
func (st *recTState) replace(t *testing.T, name string, rec procinfo.Record, withMirror bool) {
	t.Helper()
	if rec.StartToken == "" {
		t.Fatal("a stand-in record needs a start token, as every store publication does")
	}
	if err := rec.Validate(st.dir); err != nil {
		t.Fatalf("the stand-in record is not a valid record: %v", err)
	}
	data, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	if st.lock == nil {
		t.Fatal("a stand-in is published only under the record lock the test created before the supervisor started")
	}
	fd := int(st.lock.Fd())
	deadline := time.Now().Add(recTWatch)
	for {
		st.verifyLock(t)
		err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			break
		}
		if !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EINTR) {
			t.Fatalf("take the record lock: %v", err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("the record lock stayed held for %v", recTWatch)
		}
		time.Sleep(5 * time.Millisecond)
	}
	defer func() { _ = unix.Flock(fd, unix.LOCK_UN) }()
	st.verifyLock(t)
	st.put(t, name+".pid.json", data)
	if withMirror {
		st.put(t, name+".pid", []byte(strconv.Itoa(rec.PID)))
	}
}

// put replaces the regular file name, or creates it, with data: the bytes go to a fresh name in the same directory
// that no supervisor uses, which is then renamed over name.
func (st *recTState) put(t *testing.T, name string, data []byte) {
	t.Helper()
	if info := st.entry(t, name); info != nil && !info.Mode().IsRegular() {
		t.Fatalf("%s is %v; a stand-in replaces only a regular file", name, info.Mode())
	}
	staging := ".stand-in-" + rand.Text()
	f, err := st.root.OpenFile(staging, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("create the stand-in's staging file: %v", err)
	}
	_, werr := f.Write(data)
	if err := errors.Join(werr, f.Close()); err != nil {
		_ = st.root.Remove(staging)
		t.Fatalf("write the stand-in's staging file: %v", err)
	}
	if err := st.root.Rename(staging, name); err != nil {
		_ = st.root.Remove(staging)
		t.Fatalf("rename the stand-in into %s: %v", name, err)
	}
}

// exitJournaled reports whether the lifecycle journal holds the worker-exit record of the worker pid. Only complete
// lines count.
func (st *recTState) exitJournaled(t *testing.T, pid int) bool {
	t.Helper()
	data, ok := st.read(t, "logs/lifecycle.jsonl", recTJournalLimit)
	if !ok {
		return false
	}
	lines := strings.Split(string(data), "\n")
	for _, line := range lines[:len(lines)-1] {
		var rec struct {
			Event string `json:"event"`
			Child struct {
				PID int `json:"pid"`
			} `json:"child"`
		}
		if json.Unmarshal([]byte(line), &rec) == nil && rec.Event == "worker-exit" && rec.Child.PID == pid {
			return true
		}
	}
	return false
}

// recTAwaitExitJournal returns once the supervisor journaled the exit of the worker pid, which it does only after it
// stopped treating that worker as its current one.
func recTAwaitExitJournal(t *testing.T, s *ownedShim, st *recTState, pid int) {
	t.Helper()
	deadline := time.Now().Add(recTWatch)
	for !st.exitJournaled(t, pid) {
		if time.Now().After(deadline) {
			t.Fatalf("the supervisor did not journal the exit of worker %d within %v; stderr: %s", pid, recTWatch, s.stderr)
		}
		select {
		case <-s.done:
			if !st.exitJournaled(t, pid) {
				t.Fatalf("the supervisor stopped before it journaled the exit of worker %d: %v; stderr: %s", pid, s.result, s.stderr)
			}
			return
		case <-time.After(2 * time.Millisecond):
		}
	}
}

// recTToken returns the start token of the live process pid, observed independently of the supervisor. The caller
// probes only the test process itself, or a worker whose exit watcher it holds at the ExitAwaiting hook, which proves
// that the worker is not reaped and its process number cannot be reused while the hold lasts.
func recTToken(t *testing.T, pid int) procinfo.StartToken {
	t.Helper()
	probe := procinfo.New(func(key string) (string, bool) { return "30000", key == "CODEX_GATEWAY_PROBE_TIMEOUT_MS" })
	token, err := probe.StartToken(t.Context(), pid)
	if err != nil || token == "" {
		t.Fatalf("observe the start token of the live process %d: %q, %v", pid, token, err)
	}
	return token
}

// recTCall is one call of a held hook: what it was called with, and the channel that lets it return.
type recTCall struct {
	pid, port int
	release   chan struct{}
}

// recTHold holds every call of the hooks it serves until the test releases that call or the hold is freed. Its hooks
// only send on channels and wait; they never fail the test themselves.
type recTHold struct {
	calls chan recTCall
	freed chan struct{}
	once  sync.Once
}

func recTNewHold() *recTHold {
	return &recTHold{calls: make(chan recTCall, 32), freed: make(chan struct{})}
}

// hold is a hook with a pid and a port; it returns once the test released this call or the hold was freed.
func (h *recTHold) hold(pid, port int) {
	c := recTCall{pid: pid, port: port, release: make(chan struct{})}
	select {
	case h.calls <- c:
	case <-h.freed:
		return
	}
	select {
	case <-c.release:
	case <-h.freed:
	}
}

// holdPid is hold for a hook that has only a pid.
func (h *recTHold) holdPid(pid int) { h.hold(pid, 0) }

// holdBare is hold for a hook without arguments.
func (h *recTHold) holdBare() { h.hold(0, 0) }

// free lets every held call and every later one return.
func (h *recTHold) free() { h.once.Do(func() { close(h.freed) }) }

// recTNotify returns a hook that reports each pid it is called with on ch without ever blocking.
func recTNotify(ch chan<- int) func(pid int) {
	return func(pid int) {
		select {
		case ch <- pid:
		default:
		}
	}
}

// recTStart starts the supervisor under test with hooks and the prepare functions, and frees every hold in holds
// before the supervisor's own cleanup stops it. A report deadline that expires is held until the supervisor begins
// to stop, so that no report timeout the row did not ask for can decide anything while the row holds the supervisor;
// once the stop has begun, the expired deadline is let go and decides nothing.
func recTStart(t *testing.T, hooks serveshim.Hooks, holds []*recTHold, prepare ...func(state string)) *ownedShim {
	t.Helper()
	return recTStartWithEnv(t, nil, hooks, holds, prepare...)
}

// recTStartWithEnv is recTStart with env added to the supervisor's environment, over the fixture's own settings.
func recTStartWithEnv(t *testing.T, env map[string]string, hooks serveshim.Hooks, holds []*recTHold, prepare ...func(state string)) *ownedShim {
	t.Helper()
	stopping := make(chan struct{})
	var once sync.Once
	stopBegun := func() { once.Do(func() { close(stopping) }) }
	inhibited := hooks.StopInhibited
	hooks.StopInhibited = func() {
		stopBegun()
		if inhibited != nil {
			inhibited()
		}
	}
	hooks.ReportExpiring = func() { <-stopping }
	s := startOwnedShim(t, env, withHooks(hooks), prepare...)
	t.Cleanup(stopBegun)
	for _, h := range holds {
		t.Cleanup(h.free)
	}
	return s
}

// recTAwait returns the next value from ch, failing the test when the supervisor stops first or when the watchdog
// passes. In either case a value that is already there is taken first: the bound is hang protection, not evidence.
func recTAwait[T any](t *testing.T, s *ownedShim, ch <-chan T, what string) T {
	t.Helper()
	timer := time.NewTimer(recTWatch)
	defer timer.Stop()
	select {
	case v := <-ch:
		return v
	case <-s.done:
		select {
		case v := <-ch:
			return v
		default:
		}
		t.Fatalf("the supervisor stopped before %s: %v; stderr: %s", what, s.result, s.stderr)
	case <-timer.C:
		select {
		case v := <-ch:
			return v
		default:
		}
		t.Fatalf("%s did not happen within %v; stderr: %s", what, recTWatch, s.stderr)
	}
	var zero T
	return zero
}

// recTNextCall returns the next held call for pid and lets every call for another pid return at once.
func recTNextCall(t *testing.T, s *ownedShim, h *recTHold, pid int, what string) recTCall {
	t.Helper()
	for {
		c := recTAwait(t, s, h.calls, what)
		if c.pid == pid {
			return c
		}
		close(c.release)
	}
}

// recTReplacement returns the replacement worker's first record publication, held at the Recording hook. It is
// identified by what it is, not by its process number, which may be the exited worker's reused one: the first call
// once the supervisor began its second launch, carrying the provisional port 0 and the process number the replacement
// announced itself. The caller has taken the first launch from launches and holds no other worker's publication.
func recTReplacement(t *testing.T, s *ownedShim, rec *recTHold, launches <-chan int) recTCall {
	t.Helper()
	recTAwait(t, s, launches, "the replacement's launch")
	c := recTAwait(t, s, rec.calls, "the replacement's first record publication reaching the Recording hook")
	if c.port != 0 {
		t.Fatalf("the first record publication after the replacement's launch carries port %d; want its provisional port 0", c.port)
	}
	if second := s.nextChild(t); second.pid != c.pid {
		t.Fatalf("the first record publication after the replacement's launch names pid %d; the replacement announced %d", c.pid, second.pid)
	}
	return c
}

// recTReported has child write its listening report, by command cmd, and acknowledge it while the supervisor's
// provisional publication for child is held at the Recording hook, and only then lets that publication go. The report
// is then in its pipe before the supervisor begins to wait for it, so no read deadline of the supervisor can pass
// before the report was written, however the test is scheduled.
func recTReported(t *testing.T, s *ownedShim, rec *recTHold, child *ownedChild, cmd string) {
	t.Helper()
	provisional := recTNextCall(t, s, rec, child.pid, "the worker's provisional record publication reaching the Recording hook")
	if provisional.port != 0 {
		t.Fatalf("the worker's first record publication carries port %d; want the provisional port 0", provisional.port)
	}
	child.command(t, cmd, "reported")
	close(provisional.release)
}

// recTAwaitStop waits for Run to return, failing the test when the watchdog passes first. A return that is ready when
// the watchdog passes is taken.
func recTAwaitStop(t *testing.T, s *ownedShim, why string) {
	t.Helper()
	timer := time.NewTimer(recTWatch)
	defer timer.Stop()
	select {
	case <-s.done:
	case <-timer.C:
		select {
		case <-s.done:
		default:
			t.Fatalf("the supervisor was still running %v after %s; stderr: %s", recTWatch, why, s.stderr)
		}
	}
}

// recTLines returns the lines the supervisor printed on stderr, without the final newline's empty remainder.
func recTLines(s *ownedShim) []string {
	out := s.stderr.String()
	if out == "" {
		return nil
	}
	return strings.Split(strings.TrimSuffix(out, "\n"), "\n")
}

// recTCountPrefix returns how many of lines start with prefix.
func recTCountPrefix(lines []string, prefix string) int {
	n := 0
	for _, line := range lines {
		if strings.HasPrefix(line, prefix) {
			n++
		}
	}
	return n
}

// recTOtherPort returns a port number that differs from port, for a report that names another port than the reserved
// one.
func recTOtherPort(port int) string {
	if port < 65535 {
		return strconv.Itoa(port + 1)
	}
	return strconv.Itoa(port - 1)
}

// recTBlock returns a prepare function that puts a directory at name in the state directory, with one file of the
// test's own inside it, so that no record operation can replace the entry and none can remove it either.
func recTBlock(t *testing.T, st *recTState, name string) func(string) {
	t.Helper()
	return func(string) {
		if err := st.root.Mkdir(name, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := st.root.WriteFile(name+"/blocker", []byte("held by the test\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}
