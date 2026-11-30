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
	"context"
	"crypto/rand"
	json "encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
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
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

const (
	// sfwTControlKey names the Unix socket on which the signal-recording worker greets the test and reports what it
	// saw. It is set only in the environment of a worker the supervisor under test starts.
	sfwTControlKey = "SERVESHIM_FINAL_WAIT_FIXTURE_CONTROL"
	// sfwTWorkerArg is the argument the launcher script passes after the test flags; together with sfwTControlKey and
	// the fixture sandbox it, and only it, makes this test binary the worker.
	sfwTWorkerArg = "sfwt-final-wait-worker"
	// sfwTSandboxKey is the variable every fixture environment carries (gatewaytest.NewEnv).
	sfwTSandboxKey = "MODEL_GATEWAY_TEST_SANDBOX"
	// sfwTExitWait is the supervisor's bound on each wait for a stopping worker's exit, three seconds
	// (lib/commands.js:2544), the last of which follows the SIGKILL attempt (lib/commands.js:2590-2592).
	sfwTExitWait = 3 * time.Second
	// sfwTSlack is the margin of the two elapsed-time ceilings, half an exit wait. These are the one place where the
	// stop tests bound elapsed time, because the rule itself is a deadline; they are checks for the venue, not proof
	// against arbitrary scheduler or file system stalls. A supervisor that waits once more for the worker, by the same
	// bound, is at least one exit wait late, twice the slack, and cannot pass. What a correct supervisor still does
	// inside either ceiling (closing the worker's descriptors, joining tasks that then end at once, one journal line,
	// cancelling its listener) takes milliseconds; the rest covers a venue loaded by the race detector and other runs.
	sfwTSlack = sfwTExitWait / 2
	// sfwTTermStatus is the exit status of the worker when it ends on SIGTERM. A worker that SIGKILL ended has no exit
	// status, only the signal.
	sfwTTermStatus = 5
	// sfwTWorkerBound is the worker's own lifetime bound, longer than any row needs it and shorter than the control
	// connection's hang protection.
	sfwTWorkerBound = 45 * time.Second
	// sfwTTermLine is what the worker says on SIGTERM, before it exits.
	sfwTTermLine = "signal SIGTERM"
	// sfwTJournalName is the supervisor's lifecycle journal in the state directory's logs directory.
	sfwTJournalName = "lifecycle.jsonl"
	// sfwTJournalLimit bounds a read of the journal: the journal keeps at most 200 lines (internal/lifecycle trimJournal),
	// and a record of these rows carries only names, numbers and timestamps, no path and no free text, so one line
	// stays far below 1024 bytes.
	sfwTJournalLimit = 200 * 1024
	// sfwTStartTokenWidth bounds the start token a pid record may carry: a boot identifier or a kernel start time and
	// the start ticks, each well below this width.
	sfwTStartTokenWidth = 128
	// sfwTSocketRoot is the short root of the control socket's private directory where the socket needs a path.
	sfwTSocketRoot = "/tmp"
	// sfwTSocketPathLimit is the longest Unix socket path darwin accepts (sun_path holds 104 bytes with its NUL).
	sfwTSocketPathLimit = 103
	// sfwTBirthsDir is the birth directory in the state directory, and sfwTBirthsLock the birth store's lock file in it,
	// which the fixture neither reads nor compares.
	sfwTBirthsDir  = "worker-births"
	sfwTBirthsLock = "births.lock"
	// sfwTBirthLimit bounds a read of one entry of the birth directory: the largest valid birth encoding.
	sfwTBirthLimit = 65_536
	// sfwTBirthEntries bounds the entries of the birth directory the fixture lists; a supervisor of these rows records
	// at most one birth.
	sfwTBirthEntries = 64
)

// sfwTWorker is the worker the supervisor under test starts through the launcher script, which runs this test binary
// again. It greets the test as the counting child of the eligibility tests does ("hello", then "inherited" with the
// port and generation it adopted, or "refused" with the reason), reports its listener to its supervisor at once, and
// then only records what happens to it: it says "liveness ended" when its liveness pipe ends and keeps running, and
// on SIGTERM it says sfwTTermLine and exits with sfwTTermStatus. It exits when its control connection ends, so that
// it never outlives the test, and at its own bound at the latest. It writes no file.
func sfwTWorker(ctx context.Context, control string) {
	time.AfterFunc(sfwTWorkerBound, func() { os.Exit(2) })
	terms := make(chan os.Signal, 1)
	signal.Notify(terms, syscall.SIGTERM)
	generation := os.Getenv("MODEL_GATEWAY_WORKER_GENERATION")
	report, live := os.NewFile(3, "port report"), os.NewFile(4, "parent liveness")
	if generation == "" || os.Getenv("MODEL_GATEWAY_CONTROL_FDS") != "3,4" || report == nil || live == nil {
		os.Exit(3)
	}
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unix", control)
	if err != nil {
		os.Exit(3)
	}
	var writes sync.Mutex
	send := func(format string, args ...any) {
		writes.Lock()
		defer writes.Unlock()
		_, _ = fmt.Fprintf(conn, format+"\n", args...)
	}
	send("hello %d", os.Getpid())
	ln, drain, err := adoptHandoff()
	if err != nil {
		send("refused %v", err)
		_, _ = io.Copy(io.Discard, conn)
		os.Exit(0)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	send("inherited %d %s", port, generation)
	line, err := json.Marshal(map[string]any{"type": "listening", "port": port, "generation": generation})
	if err == nil {
		_, err = report.Write(append(line, '\n'))
	}
	if err = errors.Join(err, report.Close()); err != nil {
		send("report failed %v", err)
	}
	go func() {
		_, _ = io.Copy(io.Discard, live)
		send("liveness ended")
	}()
	go func() {
		<-terms
		send("%s", sfwTTermLine)
		os.Exit(sfwTTermStatus)
	}()
	_, _ = io.Copy(io.Discard, conn)
	// The listener and the drain channel stay open until the worker exits.
	runtime.KeepAlive(ln)
	runtime.KeepAlive(drain)
	os.Exit(0)
}

// sfwTShellQuote quotes s as one single-quoted word of a POSIX shell, whatever it contains.
func sfwTShellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// sfwTControlSocket returns a listening Unix socket for the worker to greet the test on, and the name it dials. On
// Linux it is an abstract socket, which has no path. Elsewhere it lives in a private directory under sfwTSocketRoot,
// never under TMPDIR, whose length the test does not control; a path that still exceeds the platform's limit fails as
// test infrastructure. The listener and the directory are released in cleanup from the moment they exist.
func sfwTControlSocket(t *testing.T) (net.Listener, string) {
	t.Helper()
	name := "@sfw-" + rand.Text()
	if runtime.GOOS != "linux" {
		dir, err := os.MkdirTemp(sfwTSocketRoot, "sfw-")
		if err != nil {
			t.Fatalf("test infrastructure: create the control socket's directory under %s: %v", sfwTSocketRoot, err)
		}
		t.Cleanup(func() {
			if err := os.RemoveAll(dir); err != nil {
				t.Error(err)
			}
		})
		name = filepath.Join(dir, "c")
		if len(name) > sfwTSocketPathLimit {
			t.Fatalf("test infrastructure: the control socket path %q is longer than the %d bytes a Unix socket address holds here", name, sfwTSocketPathLimit)
		}
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "unix", name)
	if err != nil {
		t.Fatalf("test infrastructure: listen on the control socket %q: %v", name, err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln, name
}

// sfwTID is the identity of a directory entry: its device and inode.
type sfwTID struct{ Dev, Ino uint64 }

// sfwTFixture is a supervisor under test with the descriptors the fixture holds on its state: the state directory, and
// the logs directory and journal the fixture created there before Run started, with their identities. The journal's
// descriptor is kept open until cleanup, so its inode cannot be reused while the row runs.
type sfwTFixture struct {
	*ownedShim
	stateFD, logsFD   int
	logsID, journalID sfwTID
	journalFile       *os.File
	// recordBound is the longest the worker's pid record can be for this fixture's paths.
	recordBound int
}

// sfwTRecordBound returns the longest JSON pid record the supervisor can write for its worker under this fixture: the
// record with its fixed fields at their widest, plus the three path-valued fields (the command, the state root and the
// image path) at their worst JSON escaping, six bytes for each byte.
func sfwTRecordBound(t *testing.T, launcher, state string) int {
	t.Helper()
	widest, err := json.Marshal(procinfo.Record{
		PID: math.MaxInt32, StartedAt: strings.Repeat("x", len(time.ANSIC)), Role: "worker", Generation: strings.Repeat("x", 32),
		Port: math.MaxUint16, Version: fixtureVersion, Image: procinfo.Image{Device: math.MaxUint64, Inode: math.MaxUint64},
		StartToken: procinfo.StartToken(strings.Repeat("x", sfwTStartTokenWidth)),
	})
	if err != nil {
		t.Fatalf("test infrastructure: encode the widest pid record: %v", err)
	}
	return len(widest) + 6*(len(launcher+" serve-worker")+len(state)+len(launcher))
}

// sfwTStart runs serveshim.Run in this process under hooks, as stopTStartOwned does, with the signal-recording worker
// as its worker. Before Run starts it opens the state directory, creates the logs directory and an empty journal in it
// and holds the logs directory open, so that every journal read goes through descriptors the fixture holds. The
// report timer's decision is held for the whole row unless hooks sets ReportExpiring. Everything it acquires is
// released in cleanup, registered from the moment it exists; the cleanup ends Run's context and joins Run.
func sfwTStart(t *testing.T, hooks serveshim.Hooks) *sfwTFixture {
	t.Helper()
	home, state, token := stopTNewState(t)
	f := &sfwTFixture{}
	var err error
	if f.stateFD, err = unix.Open(state, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0); err != nil {
		t.Fatalf("test infrastructure: open the state directory: %v", err)
	}
	t.Cleanup(func() { _ = unix.Close(f.stateFD) })
	if err := unix.Mkdirat(f.stateFD, "logs", 0o700); err != nil {
		t.Fatalf("test infrastructure: create the logs directory: %v", err)
	}
	if f.logsFD, err = unix.Openat(f.stateFD, "logs", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0); err != nil {
		t.Fatalf("test infrastructure: open the logs directory: %v", err)
	}
	t.Cleanup(func() { _ = unix.Close(f.logsFD) })
	var st unix.Stat_t
	if err := unix.Fstat(f.logsFD, &st); err != nil {
		t.Fatalf("test infrastructure: examine the logs directory: %v", err)
	}
	f.logsID = sfwTID{uint64(st.Dev), st.Ino}
	journal, err := unix.Openat(f.logsFD, sfwTJournalName, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		t.Fatalf("test infrastructure: create the journal: %v", err)
	}
	f.journalFile = os.NewFile(uintptr(journal), sfwTJournalName)
	t.Cleanup(func() { _ = f.journalFile.Close() })
	if err := unix.Fstat(journal, &st); err != nil {
		t.Fatalf("test infrastructure: examine the journal: %v", err)
	}
	f.journalID = sfwTID{uint64(st.Dev), st.Ino}

	ln, controlPath := sfwTControlSocket(t)
	children := stopTAcceptChildren(t, ln, stopTCounting)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	launcher := filepath.Join(home, "worker-launcher")
	script := "#!/bin/sh\n" + verFirstTScriptGuard + "exec " + sfwTShellQuote(exe) + " -test.run='^TestStopFinalWorkerWait$' " + sfwTWorkerArg + "\n"
	if err := os.WriteFile(launcher, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	f.recordBound = sfwTRecordBound(t, launcher, state)
	if hooks.ReportExpiring == nil {
		gate := make(chan struct{})
		hooks.ReportExpiring = func() { <-gate }
		// Registered before the join below, so that it runs after it: the gate opens only once Run has returned.
		t.Cleanup(func() { close(gate) })
	}

	s := &ownedShim{state: state, token: token, ready: make(chan int, 1), done: make(chan struct{}), stderr: new(ownedBuffer), children: children.counting}
	f.ownedShim = s
	fixture := gatewaytest.NewEnv(home, nil, map[string]string{sfwTControlKey: controlPath}, map[string]string{"MODEL_GATEWAY_STATE_DIR": state})
	entries := make([]string, 0, len(fixture))
	for k, v := range fixture {
		entries = append(entries, k+"="+v)
	}
	pr, pw := io.Pipe()
	ctx, cancel := context.WithCancel(t.Context())
	s.cancel = cancel
	var watched sync.WaitGroup
	s.watched = &watched
	var watchErr error
	watched.Go(func() {
		lines := bufio.NewScanner(pr)
		for lines.Scan() {
			if v, ok := strings.CutPrefix(lines.Text(), "model-gateway shim supervisor listening on 127.0.0.1:"); ok {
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
			Version: fixtureVersion, Stdout: pw, Stderr: s.stderr,
		})
		s.doneAt = time.Now()
		_ = pw.Close()
	}()
	t.Cleanup(func() {
		cancel()
		// Hang protection: a supervisor that does not end on cancellation is reported and left behind rather than
		// holding the test binary.
		if _, ok := stopTAwait(t, (<-chan struct{})(s.done), 2*stopTBound, "the return of Run after its context ended"); !ok {
			return
		}
		watched.Wait()
		if watchErr != nil {
			t.Errorf("read the supervisor's stdout: %v", watchErr)
		}
	})
	return f
}

// sfwTEntry is what the test saw of one entry of a directory: absent, or a regular file with its identity, times and
// bytes.
type sfwTEntry struct {
	Absent       bool
	Dev, Ino     uint64
	Size         int64
	Mtime, Ctime int64
	Data         string
}

// sfwTReadEntry reads the entry name of the directory dirFD without following a link: it checks the entry's type
// before it opens it, checks that the opened file is the entry it examined, and reads at most limit+1 bytes. Only
// "no such file" proves the entry absent; any other failure, or more than limit bytes, fails the row.
func sfwTReadEntry(t *testing.T, dirFD int, name string, limit int) (sfwTEntry, bool) {
	t.Helper()
	var st unix.Stat_t
	err := unix.Fstatat(dirFD, name, &st, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return sfwTEntry{Absent: true}, true
	}
	if err != nil {
		t.Errorf("examine %s: %v", name, err)
		return sfwTEntry{}, false
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		t.Errorf("%s is not a regular file (mode %o)", name, st.Mode)
		return sfwTEntry{}, false
	}
	fd, err := unix.Openat(dirFD, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		t.Errorf("open %s: %v", name, err)
		return sfwTEntry{}, false
	}
	defer func() { _ = unix.Close(fd) }()
	var opened unix.Stat_t
	if err := unix.Fstat(fd, &opened); err != nil || uint64(opened.Dev) != uint64(st.Dev) || opened.Ino != st.Ino {
		t.Errorf("%s was replaced while it was read (%v)", name, err)
		return sfwTEntry{}, false
	}
	buf := make([]byte, limit+1)
	n := 0
	for n < len(buf) {
		m, err := unix.Read(fd, buf[n:])
		if err != nil {
			t.Errorf("read %s: %v", name, err)
			return sfwTEntry{}, false
		}
		if m == 0 {
			break
		}
		n += m
	}
	if n > limit {
		t.Errorf("%s is longer than %d bytes", name, limit)
		return sfwTEntry{}, false
	}
	return sfwTEntry{
		Dev: uint64(st.Dev), Ino: st.Ino, Size: st.Size, Mtime: st.Mtim.Nano(), Ctime: st.Ctim.Nano(), Data: string(buf[:n]),
	}, true
}

// workerRecord reads both files of the worker's pid record, its JSON and its decimal mirror, through the state
// directory's descriptor.
func (f *sfwTFixture) workerRecord(t *testing.T) ([2]sfwTEntry, bool) {
	t.Helper()
	var out [2]sfwTEntry
	for i, entry := range []struct {
		name  string
		limit int
	}{{"shim.pid.json", f.recordBound}, {"shim.pid", len(strconv.Itoa(math.MaxInt32))}} {
		e, ok := sfwTReadEntry(t, f.stateFD, entry.name, entry.limit)
		if !ok {
			return out, false
		}
		out[i] = e
	}
	return out, true
}

// sfwTBirths is what the test saw of the birth directory: absent, or the directory's own identity and times and every
// entry but the store's lock file, by name, as sfwTReadEntry saw it. A record created in or removed from the directory
// changes its entries and its times.
type sfwTBirths struct {
	Absent       bool
	Dev, Ino     uint64
	Mtime, Ctime int64
	Entries      map[string]sfwTEntry
}

// births reads the birth directory through the state directory's descriptor without following a link: it checks the
// entry's type before it opens it, checks that the opened directory is the entry it examined, lists at most
// sfwTBirthEntries+1 names and reads each entry but the lock file with sfwTReadEntry. Only "no such file" proves the
// directory absent; any other failure, a replaced directory or too many entries fails the row.
func (f *sfwTFixture) births(t *testing.T) (sfwTBirths, bool) {
	t.Helper()
	var st unix.Stat_t
	err := unix.Fstatat(f.stateFD, sfwTBirthsDir, &st, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return sfwTBirths{Absent: true}, true
	}
	if err != nil {
		t.Errorf("examine the birth directory: %v", err)
		return sfwTBirths{}, false
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR {
		t.Errorf("the birth directory is not a directory (mode %o)", st.Mode)
		return sfwTBirths{}, false
	}
	fd, err := unix.Openat(f.stateFD, sfwTBirthsDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Errorf("open the birth directory: %v", err)
		return sfwTBirths{}, false
	}
	dir := os.NewFile(uintptr(fd), sfwTBirthsDir)
	defer func() { _ = dir.Close() }()
	var opened unix.Stat_t
	if err := unix.Fstat(fd, &opened); err != nil || opened.Dev != st.Dev || opened.Ino != st.Ino {
		t.Errorf("the birth directory was replaced while it was read (%v)", err)
		return sfwTBirths{}, false
	}
	names, err := dir.Readdirnames(sfwTBirthEntries + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Errorf("list the birth directory: %v", err)
		return sfwTBirths{}, false
	}
	if len(names) > sfwTBirthEntries {
		t.Errorf("the birth directory holds more than %d entries", sfwTBirthEntries)
		return sfwTBirths{}, false
	}
	b := sfwTBirths{
		Dev: uint64(opened.Dev), Ino: opened.Ino, Mtime: opened.Mtim.Nano(), Ctime: opened.Ctim.Nano(), Entries: make(map[string]sfwTEntry, len(names)),
	}
	for _, name := range names {
		if name == sfwTBirthsLock {
			continue
		}
		e, ok := sfwTReadEntry(t, fd, name, sfwTBirthLimit)
		if !ok {
			return sfwTBirths{}, false
		}
		b.Entries[name] = e
	}
	return b, true
}

// birthOf reports whether the snapshot holds a birth record of the worker pid: an entry named after pid, a hyphen and
// the record's own suffix, that decodes to a birth of that pid.
func (b sfwTBirths) birthOf(pid int) bool {
	for name, e := range b.Entries {
		if !strings.HasPrefix(name, strconv.Itoa(pid)+"-") || !strings.HasSuffix(name, ".json") {
			continue
		}
		var rec struct {
			PID int `json:"pid"`
		}
		if json.Unmarshal([]byte(e.Data), &rec) == nil && rec.PID == pid {
			return true
		}
	}
	return false
}

// sfwTJournal is one bounded snapshot of the journal: its lines as written and each line parsed.
type sfwTJournal struct {
	lines   []string
	records []stopTRecord
}

// journal reads one bounded snapshot of the journal. It first checks, without opening anything, that the state
// directory's logs entry is still the directory the fixture created and holds, and that the journal's name in it is a
// regular file that is the very file whose descriptor the fixture keeps (the device and inode comparison os.SameFile
// makes); a missing or replaced entry fails the row as test infrastructure and is never read. Only then does it read
// the kept descriptor itself from offset zero, at most sfwTJournalLimit+1 bytes. The snapshot must consist of complete
// lines, each a record that parses. Anything else fails the row: an unreadable journal is never read as an empty one.
func (f *sfwTFixture) journal(t *testing.T) (sfwTJournal, bool) {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Fstatat(f.stateFD, "logs", &st, unix.AT_SYMLINK_NOFOLLOW); err != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR || (sfwTID{uint64(st.Dev), st.Ino}) != f.logsID {
		t.Errorf("test infrastructure: the state directory's logs entry is no longer the directory the fixture created (%v)", err)
		return sfwTJournal{}, false
	}
	var pinned unix.Stat_t
	if err := unix.Fstat(int(f.journalFile.Fd()), &pinned); err != nil {
		t.Errorf("test infrastructure: examine the journal the fixture keeps open: %v", err)
		return sfwTJournal{}, false
	}
	if err := unix.Fstatat(f.logsFD, sfwTJournalName, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG || uint64(st.Dev) != uint64(pinned.Dev) || st.Ino != pinned.Ino {
		t.Errorf("test infrastructure: the journal's name is missing or no longer names the file the fixture created (%v); it is not read", err)
		return sfwTJournal{}, false
	}
	buf := make([]byte, sfwTJournalLimit+1)
	n := 0
	for n < len(buf) {
		m, err := f.journalFile.ReadAt(buf[n:], int64(n))
		n += m
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Errorf("read the journal: %v", err)
			return sfwTJournal{}, false
		}
	}
	if n > sfwTJournalLimit {
		t.Errorf("the journal is longer than %d bytes", sfwTJournalLimit)
		return sfwTJournal{}, false
	}
	data := string(buf[:n])
	var j sfwTJournal
	if data == "" {
		return j, true
	}
	body, complete := strings.CutSuffix(data, "\n")
	if !complete {
		t.Errorf("the journal ends in a partial line: %q", data)
		return sfwTJournal{}, false
	}
	for line := range strings.SplitSeq(body, "\n") {
		var rec stopTRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Errorf("the journal line %q does not parse: %v", line, err)
			return sfwTJournal{}, false
		}
		j.lines = append(j.lines, line)
		j.records = append(j.records, rec)
	}
	return j, true
}

// stopEvents is the snapshot's stop sequence: every stop record, worker exit and supervisor exit, in order, each
// written as its event and its child's pid, signal or exit code.
func (j sfwTJournal) stopEvents() []string {
	var out []string
	for _, rec := range j.records {
		switch rec.Event {
		case "supervisor-stop-requested":
			out = append(out, rec.Event+" "+rec.Signal)
		case "worker-stop-requested":
			out = append(out, fmt.Sprintf("%s %d %s", rec.Event, rec.Child.PID, rec.Signal))
		case "worker-exit":
			out = append(out, fmt.Sprintf("%s %d", rec.Event, rec.Child.PID))
		case "supervisor-exit":
			code := "none"
			if rec.ExitCode != nil {
				code = strconv.Itoa(*rec.ExitCode)
			}
			out = append(out, rec.Event+" "+code)
		}
	}
	return out
}

// exits returns the exit records of the worker pid, each as its exit code (-1 for none) and signal.
func (j sfwTJournal) exits(pid int) []sfwTExit {
	var out []sfwTExit
	for _, rec := range j.records {
		if rec.Event == "worker-exit" && rec.Child.PID == pid {
			e := sfwTExit{ExitCode: -1, Signal: rec.Signal}
			if rec.ExitCode != nil {
				e.ExitCode = *rec.ExitCode
			}
			out = append(out, e)
		}
	}
	return out
}

// sfwTExit is one worker-exit record as the rows compare it.
type sfwTExit struct {
	ExitCode int
	Signal   string
}

// sfwTWatch is what a row observes of its supervisor and its worker through the hooks and the worker's control
// connection. Every hook records its call before it does anything that could wait, so no call can be missed.
type sfwTWatch struct {
	// worker is the pid of the worker the test talks to, once it greeted.
	worker atomic.Int64
	// published receives the pid of every worker whose eligible pid record was written.
	published chan int
	// held receives the pid of the first call of the held hook, which waits until release is closed; heldAt is the
	// time that call entered the hook.
	held    chan int
	heldOne atomic.Bool
	release chan struct{}
	free    func()
	// handled receives the pid of every exit watcher that returned; handledWorker is set once the worker's did.
	handled       chan int
	handledWorker atomic.Bool
	// served is closed when the public listener's serving loop ended.
	served chan struct{}
	// termSeen is closed when the worker said sfwTTermLine; departed is closed at a clean end of its control
	// connection and broken when the reading ended any other way, whose error is readErr.
	termSeen chan struct{}
	departed chan struct{}
	broken   chan struct{}

	mu          sync.Mutex
	heldAt      time.Time
	servedAt    time.Time
	escalations []sfwTEscalation
	// birthPIDs are the pids the BirthRecorded hook was called with, in order.
	birthPIDs []int
	lines     []string
	readErr   error
	followed  sync.WaitGroup
}

// sfwTEscalation is one call of the Escalating hook: the pid and the time taken in the call.
type sfwTEscalation struct {
	pid int
	at  time.Time
}

func sfwTNewWatch() *sfwTWatch {
	w := &sfwTWatch{
		published: make(chan int, 8), held: make(chan int, 1), release: make(chan struct{}), handled: make(chan int, 8),
		served: make(chan struct{}), termSeen: make(chan struct{}), departed: make(chan struct{}), broken: make(chan struct{}),
	}
	w.free = sync.OnceFunc(func() { close(w.release) })
	return w
}

// publish is the Published hook.
func (w *sfwTWatch) publish(pid int) {
	select {
	case w.published <- pid:
	default:
	}
}

// hold holds its first call until release is closed, recording the time it entered; later calls pass.
func (w *sfwTWatch) hold(pid int) {
	if !w.heldOne.CompareAndSwap(false, true) {
		return
	}
	at := time.Now()
	w.mu.Lock()
	w.heldAt = at
	w.mu.Unlock()
	w.held <- pid
	<-w.release
}

// handle is the ExitHandled hook.
func (w *sfwTWatch) handle(pid int) {
	if int64(pid) == w.worker.Load() {
		w.handledWorker.Store(true)
	}
	select {
	case w.handled <- pid:
	default:
	}
}

// birth is the BirthRecorded hook: it records the pid and never waits for the test.
func (w *sfwTWatch) birth(pid int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.birthPIDs = append(w.birthPIDs, pid)
}

// birthRecorded reports whether the birth store reported a published birth record of pid.
func (w *sfwTWatch) birthRecorded(pid int) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Contains(w.birthPIDs, pid)
}

// serveEnded is the ServeEnded hook: it records the time the public listener's serving loop ended.
func (w *sfwTWatch) serveEnded(error) {
	at := time.Now()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.servedAt.IsZero() {
		w.servedAt = at
		close(w.served)
	}
}

// escalate is the Escalating hook. It records the call and its time, taken as its last step; it never waits for the
// test.
func (w *sfwTWatch) escalate(pid int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.escalations = append(w.escalations, sfwTEscalation{pid: pid, at: time.Now()})
}

// escalationsOf returns the times of the escalations made for pid, in order.
func (w *sfwTWatch) escalationsOf(pid int) []time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []time.Time
	for _, e := range w.escalations {
		if e.pid == pid {
			out = append(out, e.at)
		}
	}
	return out
}

// follow takes over the reading of the worker's control connection: it records every line and closes termSeen at
// sfwTTermLine. A clean end of the connection closes departed; a timeout or a read error is no departure: it closes
// broken. The reading ends with the connection, which the cleanup it registers closes before it joins the reader.
func (w *sfwTWatch) follow(t *testing.T, child *ownedChild) {
	t.Helper()
	w.worker.Store(int64(child.pid))
	w.followed.Go(func() {
		for child.lines.Scan() {
			line := child.lines.Text()
			w.mu.Lock()
			w.lines = append(w.lines, line)
			w.mu.Unlock()
			if line == sfwTTermLine {
				close(w.termSeen)
			}
		}
		if err := child.lines.Err(); err != nil {
			w.mu.Lock()
			w.readErr = err
			w.mu.Unlock()
			close(w.broken)
			return
		}
		close(w.departed)
	})
	t.Cleanup(func() {
		_ = child.conn.Close()
		w.followed.Wait()
	})
}

// awaitDeparture waits for the worker's clean departure and reports whether it came; a reading that ended otherwise
// leaves the departure unobserved and fails the row as test infrastructure.
func (w *sfwTWatch) awaitDeparture(t *testing.T, bound time.Duration) bool {
	t.Helper()
	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case <-w.departed:
		return true
	case <-w.broken:
	case <-timer.C:
		if stopTClosed(w.departed) {
			return true
		}
	}
	w.mu.Lock()
	err := w.readErr
	w.mu.Unlock()
	t.Errorf("test infrastructure: the worker's departure was not observed as a clean end of its control connection within %v (reading ended with %v); the observation is inconclusive", bound, err)
	return false
}

// signals returns the signals the worker said it received.
func (w *sfwTWatch) signals() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []string
	for _, line := range w.lines {
		if v, ok := strings.CutPrefix(line, "signal "); ok {
			out = append(out, v)
		}
	}
	return out
}

// sfwTAwaitPID waits for the value pid on ch and reports whether it came; another pid fails the row as test
// infrastructure.
func sfwTAwaitPID(t *testing.T, ch <-chan int, bound time.Duration, pid int, what string) bool {
	t.Helper()
	got, ok := stopTAwait(t, ch, bound, what)
	if !ok {
		return false
	}
	if got != pid {
		t.Errorf("test infrastructure: %s came for pid %d, not for the worker %d", what, got, pid)
		return false
	}
	return true
}

// TestStopFinalWorkerWait checks the one deadline a stop promises for its worker's exit. When the escalation attempted
// SIGKILL while the exit observation was withheld, the deadline is that attempt plus one exit wait: Run returns by
// then, waiting for nothing more of the worker, and the exit watcher, once it is let go, writes nothing: no journal
// record, no line on stderr, no change to the worker's pid record, and no change to its birth record or to the birth
// directory that holds it. When the exit was observed before any SIGKILL,
// there is no such deadline: the stop sends no SIGKILL, does not wait for the worker again, and joins the observed
// exit's cleanup, whose exit record comes once and before the supervisor's. Each row's supervisor runs in this process
// with a worker that keeps running when its liveness pipe ends, exits on SIGTERM and says which signals it received;
// it is stopped by ending Run's context. That the escalation actually sent or attempted SIGKILL, and the exact moment
// the deadline counts from, leave no trace a test can read once the worker is an unreaped zombie: they are decided by
// reading the implementation, and the ceilings here are measured from the Escalating hook.
func TestStopFinalWorkerWait(t *testing.T) {
	asWorker := slices.Equal(flag.Args(), []string{sfwTWorkerArg})
	control, controlSet := os.LookupEnv(sfwTControlKey)
	_, sandboxed := os.LookupEnv(sfwTSandboxKey)
	switch {
	case asWorker && control != "" && sandboxed:
		// This process is a worker the supervisor under test started, not the test itself.
		sfwTWorker(t.Context(), control)
		return
	case asWorker || controlSet:
		// A worker needs its argument, its control socket and the fixture sandbox together; the test none of the first
		// two. Anything else is refused before the worker is entered.
		t.Fatalf("test infrastructure: worker argument %t, %s set %t, fixture sandbox %t; refusing to run as either the test or its worker", asWorker, sfwTControlKey, controlSet, sandboxed)
	}
	// start starts a supervisor under the row's hooks and returns it and its worker, whose eligible pid record was
	// written; it fails the row as test infrastructure unless all of that happened.
	start := func(t *testing.T, w *sfwTWatch, hooks serveshim.Hooks) (*sfwTFixture, *ownedChild) {
		t.Helper()
		hooks.Published = w.publish
		hooks.Escalating = w.escalate
		hooks.ExitHandled = w.handle
		hooks.ServeEnded = w.serveEnded
		f := sfwTStart(t, hooks)
		// Registered after the supervisor's own cleanup, so that it runs first: a failed row never leaves the held
		// hook holding while the supervisor is stopped.
		t.Cleanup(w.free)
		if !stopTReady(t, f.ownedShim) {
			t.FailNow()
		}
		child := stopTNextChild(t, f.ownedShim)
		if child == nil {
			t.FailNow()
		}
		w.follow(t, child)
		if !sfwTAwaitPID(t, w.published, stopTBound, child.pid, "the write of the worker's eligible pid record") {
			t.FailNow()
		}
		return f, child
	}
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: with the exit observation withheld, Run returns by the SIGKILL attempt plus one exit wait and the late watcher writes nothing": {func(t *testing.T) {
			// Catches a supervisor that joins its exit watcher without a bound (it returns only once the watcher is let
			// go), one that waits for the worker again after the deadline, and a late watcher that writes past the
			// supervisor's exit: a worker-exit record, a warning, a change to the worker's pid record, or the retirement
			// of the worker's birth record.
			w := sfwTNewWatch()
			f, child := start(t, w, serveshim.Hooks{ExitAwaiting: w.hold, BirthRecorded: w.birth})
			// A row that ends early still stops the supervisor, lets the held watcher go and joins it through its
			// ExitHandled call; this cleanup runs before every other one of the row.
			t.Cleanup(func() {
				f.cancel()
				w.free()
				// Whether Run returned or not, the worker's own ExitHandled acknowledgment is checked on its own.
				stopTAwait(t, (<-chan struct{})(f.done), 2*stopTBound, "the return of Run once the held watcher was let go")
				if !w.heldOne.Load() || w.handledWorker.Load() {
					return
				}
				if !stopTPoll(t, stopTBound, "the ExitHandled call of the let-go exit watcher", w.handledWorker.Load) {
					t.Errorf("test infrastructure: the reap of worker %d by its let-go exit watcher is unconfirmed; the watcher may outlive the row", child.pid)
				}
			})
			// The exit watcher is held before it observes the worker's exit or reaps it, so the exit is never observed
			// and the worker stays signalable.
			if !sfwTAwaitPID(t, w.held, stopTBound, child.pid, "the hold of the worker's exit watcher before its observation") {
				return
			}
			f.cancel()
			// The worker ignores the end of its liveness pipe; SIGTERM, one exit wait later, ends it, and it stays
			// unreaped.
			if _, ok := stopTAwait(t, (<-chan struct{})(w.termSeen), sfwTExitWait+stopTBound, "the worker's report that it received SIGTERM"); !ok {
				return
			}
			if !w.awaitDeparture(t, stopTBound) {
				return
			}
			// The worker reported the SIGTERM the first escalation sent; the escalation for it that follows is the
			// SIGKILL attempt. Its Escalating call is the origin of the ceiling: the signal itself leaves no trace.
			var calls []time.Time
			if !stopTPoll(t, sfwTExitWait+stopTBound, "an Escalating call after the one that sent SIGTERM", func() bool {
				calls = w.escalationsOf(child.pid)
				return len(calls) >= 2
			}) {
				t.Errorf("test infrastructure: the escalation after SIGTERM was never called, so the deadline's origin is unknown; Escalating calls for worker %d: %d", child.pid, len(calls))
				return
			}
			origin := calls[1]
			timer := time.NewTimer(time.Until(origin.Add(sfwTExitWait + sfwTSlack)))
			returned := false
			select {
			case <-f.done:
				returned = true
			case <-timer.C:
				returned = stopTClosed(f.done)
			}
			timer.Stop()
			if !returned {
				t.Errorf("Run had not returned %v after the Escalating call that precedes the SIGKILL attempt (the origin is that hook, not the signal), with the worker's exit unobserved; the ceiling is %v (the exit wait %v plus the slack %v)", time.Since(origin), sfwTExitWait+sfwTSlack, sfwTExitWait, sfwTSlack)
				return
			}
			if late := f.doneAt.Sub(origin); late > sfwTExitWait+sfwTSlack {
				t.Errorf("Run returned %v after the Escalating call that precedes the SIGKILL attempt (the origin is that hook, not the signal), with the worker's exit unobserved; the ceiling is %v (the exit wait %v plus the slack %v)", late, sfwTExitWait+sfwTSlack, sfwTExitWait, sfwTSlack)
			}
			if f.result != nil {
				t.Errorf("Run returned %v; want nil", f.result)
			}
			journal, ok := f.journal(t)
			if !ok {
				return
			}
			stderr := f.stderr.String()
			record, ok := f.workerRecord(t)
			if !ok {
				return
			}
			if events := journal.stopEvents(); len(events) == 0 || events[len(events)-1] != "supervisor-exit 0" {
				t.Errorf("the journal's stop sequence at Run's return is %q; want it to end with the supervisor's exit", events)
			}
			if n := len(journal.exits(child.pid)); n != 0 {
				t.Errorf("the journal holds %d exit records of worker %d at Run's return, with its exit never observed; want none", n, child.pid)
			}
			births, ok := f.births(t)
			if !ok {
				return
			}
			// The birth comparison below decides something only about a birth the supervisor committed. Where the
			// worker's running image is read directly (Linux), it is the test binary and not the launcher script the
			// supervisor launched, so no birth is committed there and the comparison is no evidence.
			birthCommitted := w.birthRecorded(child.pid)
			switch {
			case !birthCommitted:
				t.Logf("NOT DECIDED on this system: the birth store reported no published birth record of worker %d, so an unchanged birth directory is no evidence that the late exit watcher leaves a committed birth in place", child.pid)
			case !births.birthOf(child.pid):
				t.Errorf("the committed birth of worker %d is missing from the birth directory at Run's return, before any observation of the worker's exit: a committed birth is retired only in the cleanup after that observation, and Run's own final writes do not include its retirement", child.pid)
			}

			// The late watcher is let go; it reaps the worker and returns.
			w.free()
			if !sfwTAwaitPID(t, w.handled, stopTBound, child.pid, "the ExitHandled call of the worker's late exit watcher") {
				t.Errorf("test infrastructure: the late exit watcher's end was not observed, so whether it wrote anything is undecided")
				return
			}
			if after, ok := f.journal(t); ok {
				if diff := gocmp.Diff(journal.lines, after.lines); diff != "" {
					t.Errorf("the late exit watcher changed the journal after the supervisor's exit (-at Run's return +after the watcher):\n%s", diff)
				}
			}
			if got := f.stderr.String(); got != stderr {
				t.Errorf("the late exit watcher wrote on stderr after Run returned: %q", strings.TrimPrefix(got, stderr))
			}
			if after, ok := f.workerRecord(t); ok {
				if diff := gocmp.Diff(record, after); diff != "" {
					t.Errorf("the late exit watcher touched the worker's pid record (-at Run's return +after the watcher):\n%s", diff)
				}
			}
			if after, ok := f.births(t); ok {
				if diff := gocmp.Diff(births, after); diff != "" {
					t.Errorf("the late exit watcher changed the birth directory, committed birth of worker %d %t (-at Run's return +after the watcher):\n%s", child.pid, birthCommitted, diff)
				}
			}
		}},
		"success: with the exit observed on SIGTERM, the stop sends no SIGKILL, does not wait again and joins the held cleanup": {func(t *testing.T) {
			// Catches a stop that waits for the cleanup after SIGTERM, whether it then escalates or not (its listener
			// ends an exit wait after the observation, beyond the ceiling), one that sends SIGKILL to an exit it
			// observed, and one that applies a deadline to an observed exit: Run returns while the cleanup is held, or
			// its exit record is lost or repeated.
			w := sfwTNewWatch()
			f, child := start(t, w, serveshim.Hooks{ExitObserved: w.hold})
			f.cancel()
			if !sfwTAwaitPID(t, w.held, sfwTExitWait+stopTBound, child.pid, "the hold of the cleanup of the worker's observed exit") {
				return
			}
			if _, ok := stopTAwait(t, (<-chan struct{})(w.termSeen), stopTBound, "the worker's report that it received SIGTERM"); !ok {
				t.Errorf("test infrastructure: the worker's observed exit was not its exit on SIGTERM")
				return
			}
			// With the exit observed and its cleanup held, the stop either ends its listener, having waited for nothing
			// more, or reaches a further escalation.
			if !stopTPoll(t, sfwTExitWait+stopTBound, "the end of the public listener or a further escalation", func() bool {
				return stopTClosed(w.served) || len(w.escalationsOf(child.pid)) > 1
			}) {
				return
			}
			w.mu.Lock()
			heldAt, servedAt := w.heldAt, w.servedAt
			w.mu.Unlock()
			if n := len(w.escalationsOf(child.pid)); n > 1 || servedAt.IsZero() {
				t.Errorf("the stop escalated %d times against worker %d, whose exit on SIGTERM it observed while the cleanup is held, its listener ended %t; want one escalation and the listener ended", n, child.pid, !servedAt.IsZero())
			} else if gap := servedAt.Sub(heldAt); gap > sfwTSlack {
				t.Errorf("the public listener ended %v after the held ExitObserved hook was entered; the ceiling is the slack %v", gap, sfwTSlack)
			}
			if journal, ok := f.journal(t); ok {
				if n := len(journal.exits(child.pid)); n != 0 {
					t.Errorf("the journal holds %d exit records of worker %d while its cleanup is held; want none", n, child.pid)
				}
			}
			// An observed exit has no deadline: the cleanup stays held through a window longer than one more exit wait,
			// counted from the listener's end, which precedes the join, and Run must not return within it. A stop that
			// joins the held cleanup for an exit wait and then drops it returns inside the window.
			window := sfwTExitWait + sfwTSlack
			// A listener that did not end, already reported above, starts the window now.
			start := servedAt
			if start.IsZero() {
				start = time.Now()
			}
			holdTimer := time.NewTimer(time.Until(start.Add(window)))
			select {
			case <-f.done:
				holdTimer.Stop()
				t.Errorf("Run returned (%v) %v after the public listener ended, while the cleanup of its worker's observed exit was held; want the stop to join that cleanup without a deadline through the window %v", f.result, f.doneAt.Sub(start), window)
				return
			case <-holdTimer.C:
			}
			if stopTClosed(f.done) {
				t.Errorf("Run returned (%v) %v after the public listener ended, while the cleanup of its worker's observed exit was held; want the stop to join that cleanup without a deadline through the window %v", f.result, f.doneAt.Sub(start), window)
				return
			}
			w.free()
			if _, ok := stopTAwait(t, (<-chan struct{})(f.done), stopTBound, "the return of Run once the cleanup was let go"); !ok {
				return
			}
			if f.result != nil {
				t.Errorf("Run returned %v; want nil", f.result)
			}
			if journal, ok := f.journal(t); ok {
				if diff := gocmp.Diff([]string{fmt.Sprintf("worker-exit %d", child.pid), "supervisor-exit 0"}, journal.stopEvents()); diff != "" {
					t.Errorf("stop sequence of the journal (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff([]sfwTExit{{ExitCode: sfwTTermStatus}}, journal.exits(child.pid)); diff != "" {
					t.Errorf("the worker's exit record (-want +got):\n%s", diff)
				}
			}
			if n := len(w.escalationsOf(child.pid)); n != 1 {
				t.Errorf("the stop escalated %d times against worker %d, which exited on SIGTERM; want once", n, child.pid)
			}
			if w.awaitDeparture(t, stopTBound) {
				if diff := gocmp.Diff([]string{"SIGTERM"}, w.signals()); diff != "" {
					t.Errorf("signals the worker received (-want +got):\n%s", diff)
				}
			}
		}},
		// The native fixture's worker, whose birth the supervisor commits on every system, decides the late watcher's
		// effect on the birth directory where the signal-recording worker above has no committed birth.
		"success: with a committed birth and the exit observation withheld, a watcher that completes after the join leaves the birth directory as it was": {serveshim.FinalWaitCommittedBirth},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			tc.run(t)
		})
	}
}
