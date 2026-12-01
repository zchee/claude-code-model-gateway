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
	"bytes"
	"crypto/rand"
	json "encoding/json/v2"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

const (
	// grcTInterval is the reconciliation interval most rows configure: the shortest one the configuration accepts.
	grcTInterval = time.Second
	// grcTOverflow is a configured interval above the longest timer delay; it gives the normal cadence of
	// grcTOverflowCadence and one configuration warning, grcTOverflowWarning.
	grcTOverflow        = "2147483648"
	grcTOverflowCadence = 5 * time.Second
	grcTOverflowWarning = "model-gateway: CODEX_GATEWAY_PROXY_RECOVERY_INTERVAL_MS is too large; using 5000 ms"
	// grcTMargin is what a row allows beyond one interval for a tick to act and for its result to become visible on a
	// loaded venue. It is a ceiling only; no row asserts that anything happens later than a given time.
	grcTMargin = 3 * time.Second
	// grcTStopBound bounds an orderly or fatal stop of the supervisor and its one worker.
	grcTStopBound = 15 * time.Second
	// grcTLockWait bounds the fixture's wait for the record lock, which every holder keeps only for a few file
	// operations.
	grcTLockWait = 10 * time.Second
	// grcTRecord and grcTMirror are the supervisor's own pid record and its decimal mirror in the state root.
	grcTRecord = "guardian.pid.json"
	grcTMirror = "guardian.pid"
	// grcTLock is the record lock file the store retains in the state root.
	grcTLock = "process-records.lock"
	// grcTStaging is the directory the fixture creates beside the state root, before the supervisor starts, to prepare
	// files in.
	grcTStaging = "grcT-staging"
	// grcTReadCeiling is the largest record or mirror the fixture reads; a read is bounded by the size of the verified
	// descriptor, which must not exceed it.
	grcTReadCeiling = 1 << 20
	// grcTFatal is the start of the error Run returns when a required repair of the record could not be written.
	grcTFatal = "model-gateway: the supervisor could not restore its pid record: "
)

// grcTState is one supervisor under test with its first worker serving and eligible, and the descriptors through which
// the row changes the state root. Both descriptors are opened before Run starts and stay open until after the
// supervisor's teardown; every change goes through them, never through a path resolved again by name.
type grcTState struct {
	shim *ownedShim
	// cadence is the reconciliation interval the row configured.
	cadence time.Duration
	// dir is the state root and mode its permission bits when the fixture opened it.
	dir  int
	mode uint32
	// lockID is the record lock file the fixture created before the supervisor started; every lock the fixture takes
	// is on that file.
	lockID unix.Stat_t
	// staging is the directory the fixture created beside the state root; files are prepared in it and renamed into the
	// state root. staged numbers its files.
	staging int
	staged  int
	// published is the guardian record the supervisor published before it reported ready, publishedData its bytes and
	// mirrorData the bytes of its decimal mirror.
	published     procinfo.Record
	publishedData []byte
	mirrorData    []byte
}

// grcTStart runs a supervisor with proxy management disabled (proxy port 0) and the configured reconciliation interval
// cadence (milliseconds as the environment spells them), waits until its first worker is eligible, and reads the
// guardian record and mirror it published. The record's fields the test knows are checked against literals, so that
// every later comparison with it compares with a known record.
func grcTStart(t *testing.T, interval string, cadence time.Duration) *grcTState {
	t.Helper()
	st := &grcTState{cadence: cadence}
	s := startOwnedShim(t, map[string]string{
		"CODEX_GATEWAY_PROXY_PORT":                 "0",
		"CODEX_GATEWAY_PROXY_RECOVERY_INTERVAL_MS": interval,
	}, nil, func(state string) { st.open(t, state) })
	st.shim = s
	s.awaitReady(t)
	// The worker reports and becomes eligible, so that no report deadline and no later publication of the worker's own
	// record interferes with a row.
	child := s.nextChild(t)
	child.command(t, "serve", "serving")
	child.command(t, "report", "reported")
	if diff := gocmp.Diff(ownedProbeResult{Status: http.StatusOK, ChildPID: child.pid}, s.probe(t, rand.Text())); diff != "" {
		t.Fatalf("request to the reporting worker (-want +got):\n%s", diff)
	}
	_, portText, err := net.SplitHostPort(s.public)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}

	data, f, err := st.readEntry(grcTRecord)
	if err != nil {
		t.Fatalf("the guardian record the supervisor published before it reported ready: %v", err)
	}
	_ = f.Close()
	rec, err := st.decode(data)
	if err != nil {
		t.Fatalf("the guardian record the supervisor published before it reported ready: %v", err)
	}
	known := grcTKnown{PID: rec.PID, Role: rec.Role, StateRoot: rec.StateRoot, Port: rec.Port, Version: rec.Version}
	want := grcTKnown{PID: os.Getpid(), Role: "supervisor", StateRoot: s.state, Port: uint16(port), Version: fixtureVersion}
	if diff := gocmp.Diff(want, known); diff != "" {
		t.Fatalf("the guardian record published before readiness (-want +got):\n%s", diff)
	}
	st.published, st.publishedData, st.mirrorData = rec, data, []byte(strconv.Itoa(rec.PID))
	if !st.mirrorRepaired() {
		t.Fatalf("test infrastructure: the guardian record's mirror does not hold %q after readiness", st.mirrorData)
	}
	return st
}

// grcTKnown is the part of the guardian record the test knows without reading it.
type grcTKnown struct {
	PID       int
	Role      string
	StateRoot string
	Port      uint16
	Version   string
}

// open runs before the supervisor starts, on the state root startOwnedShim has just created: it opens the state root,
// creates the store's record lock file in it and keeps that file open, and creates and opens the staging directory
// beside it. Each descriptor's cleanup is registered as soon as it is open, before startOwnedShim registers its own, so
// the descriptors stay open until the supervisor's teardown has finished.
func (st *grcTState) open(t *testing.T, state string) {
	t.Helper()
	const flags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	closeAt := func(fd int, what string) {
		t.Cleanup(func() {
			if err := unix.Close(fd); err != nil {
				t.Errorf("close %s: %v", what, err)
			}
		})
	}
	home, err := unix.Open(filepath.Dir(state), flags, 0)
	if err != nil {
		t.Fatalf("open the test's home directory: %v", err)
	}
	defer func() { _ = unix.Close(home) }()
	if st.dir, err = unix.Openat(home, filepath.Base(state), flags, 0); err != nil {
		t.Fatalf("open the state root: %v", err)
	}
	closeAt(st.dir, "the state root")
	var root unix.Stat_t
	if err := unix.Fstat(st.dir, &root); err != nil {
		t.Fatalf("fstat of the state root: %v", err)
	}
	st.mode = uint32(root.Mode) & 0o7777
	lock, err := unix.Openat(st.dir, grcTLock, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		t.Fatalf("create the record lock file before the supervisor starts: %v", err)
	}
	closeAt(lock, "the record lock file")
	if err := unix.Fstat(lock, &st.lockID); err != nil {
		t.Fatalf("fstat of the record lock file: %v", err)
	}
	if err := unix.Mkdirat(home, grcTStaging, 0o700); err != nil {
		t.Fatalf("create the staging directory: %v", err)
	}
	if st.staging, err = unix.Openat(home, grcTStaging, flags, 0); err != nil {
		t.Fatalf("open the staging directory: %v", err)
	}
	closeAt(st.staging, "the staging directory")
}

// grcTKind returns the file type bits of a stat result.
func grcTKind(s *unix.Stat_t) uint32 { return uint32(s.Mode) & unix.S_IFMT }

// grcTSame reports whether two stat results describe the same file.
func grcTSame(a, b *unix.Stat_t) bool { return a.Dev == b.Dev && a.Ino == b.Ino }

// stat describes the entry name of the state root without following a symbolic link. Only a missing entry is
// reported as os.ErrNotExist; any other failure is returned as it is.
func (st *grcTState) stat(name string) (unix.Stat_t, error) {
	var s unix.Stat_t
	err := unix.Fstatat(st.dir, name, &s, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return s, os.ErrNotExist
	}
	return s, err
}

// readEntry reads the regular file name of the state root and returns its bytes and the open file, which the caller
// closes or keeps to pin the file's identity. The file is opened without following a symbolic link and without
// blocking; it is accepted only when the opened descriptor and the directory entry are the same file, a regular file
// with exactly one link, no larger than the fixture's ceiling; the read is bounded by the verified descriptor's size
// plus one byte, and a file that grew meanwhile is refused.
func (st *grcTState) readEntry(name string) ([]byte, *os.File, error) {
	fd, err := unix.Openat(st.dir, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, err
	}
	f := os.NewFile(uintptr(fd), name)
	var opened unix.Stat_t
	if err := unix.Fstat(fd, &opened); err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	entry, err := st.stat(name)
	switch {
	case err != nil:
		_ = f.Close()
		return nil, nil, err
	case !grcTSame(&opened, &entry) || grcTKind(&opened) != unix.S_IFREG || opened.Nlink != 1:
		_ = f.Close()
		return nil, nil, errors.New(name + " is not a regular file with one link that its directory entry names")
	case opened.Size > grcTReadCeiling:
		_ = f.Close()
		return nil, nil, errors.New(name + " is larger than the fixture reads")
	}
	data, err := io.ReadAll(io.LimitReader(f, opened.Size+1))
	if err == nil && int64(len(data)) > opened.Size {
		err = errors.New(name + " grew while it was read")
	}
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	return data, f, nil
}

// decode decodes and validates record bytes.
func (st *grcTState) decode(data []byte) (procinfo.Record, error) {
	var rec procinfo.Record
	if err := json.Unmarshal(data, &rec); err != nil {
		return procinfo.Record{}, err
	}
	if err := rec.Validate(st.shim.state); err != nil {
		return procinfo.Record{}, err
	}
	return rec, nil
}

// restored reports whether the record holds the published record, and what it saw otherwise.
func (st *grcTState) restored() (bool, string) {
	data, f, err := st.readEntry(grcTRecord)
	if err != nil {
		return false, err.Error()
	}
	_ = f.Close()
	rec, err := st.decode(data)
	if err != nil {
		return false, err.Error()
	}
	if diff := gocmp.Diff(st.published, rec); diff != "" {
		return false, "a record that differs from the published one (-want +got):\n" + diff
	}
	return true, ""
}

// mirrorRepaired reports whether the mirror holds the published record's process number.
func (st *grcTState) mirrorRepaired() bool {
	data, f, err := st.readEntry(grcTMirror)
	if err != nil {
		return false
	}
	_ = f.Close()
	return bytes.Equal(data, st.mirrorData)
}

// lock takes the store's record lock on an open file description of its own, so that no reconciliation runs between
// the operations of a fault the row plants, and returns its release. The lock file is opened afresh and locked only
// when the opened descriptor is the file the fixture created before the supervisor started, with one link. A lock
// still held when the row ends is released at cleanup.
func (st *grcTState) lock(t *testing.T) (unlock func()) {
	t.Helper()
	fd, err := unix.Openat(st.dir, grcTLock, unix.O_RDWR|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open the record lock file: %v", err)
	}
	release := sync.OnceFunc(func() { _ = unix.Close(fd) })
	t.Cleanup(release)
	var s unix.Stat_t
	if err := unix.Fstat(fd, &s); err != nil {
		t.Fatalf("fstat of the record lock file: %v", err)
	}
	if !grcTSame(&s, &st.lockID) || grcTKind(&s) != unix.S_IFREG || s.Nlink != 1 {
		t.Fatalf("the record lock file is no longer the one-link regular file the fixture created (inode %d, mode %o, %d links); the row locks nothing else", s.Ino, s.Mode, s.Nlink)
	}
	deadline := time.Now().Add(grcTLockWait)
	for {
		err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			return release
		}
		if !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EINTR) {
			t.Fatalf("take the record lock: %v", err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("test infrastructure: the record lock was not free within %v", grcTLockWait)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// removeFile unlinks the regular file name with one link from the state root; the caller holds the record lock. It
// fails the row when the entry is missing or is anything else.
func (st *grcTState) removeFile(t *testing.T, name string) {
	t.Helper()
	s, err := st.stat(name)
	if err != nil {
		t.Fatalf("stat %s before its removal: %v", name, err)
	}
	if grcTKind(&s) != unix.S_IFREG || s.Nlink != 1 {
		t.Fatalf("%s is not a regular file with one link (mode %o, %d links); the row does not remove it", name, s.Mode, s.Nlink)
	}
	if err := unix.Unlinkat(st.dir, name, 0); err != nil {
		t.Fatalf("remove %s: %v", name, err)
	}
}

// makeDir creates a directory at name in the state root and returns it open, so that its identity stays pinned; the
// caller holds the record lock.
func (st *grcTState) makeDir(t *testing.T, name string) *os.File {
	t.Helper()
	if err := unix.Mkdirat(st.dir, name, 0o700); err != nil {
		t.Fatalf("create a directory at %s: %v", name, err)
	}
	fd, err := unix.Openat(st.dir, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open the directory at %s: %v", name, err)
	}
	f := os.NewFile(uintptr(fd), name)
	t.Cleanup(func() { _ = f.Close() })
	return f
}

// place prepares a file with data and permission bits mode in the staging directory, renames it to name in the state
// root and returns it still open, so that its identity stays pinned.
func (st *grcTState) place(t *testing.T, name string, data []byte, mode uint32) *os.File {
	t.Helper()
	st.staged++
	staged := "file-" + strconv.Itoa(st.staged)
	fd, err := unix.Openat(st.staging, staged, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		t.Fatalf("create a staged file: %v", err)
	}
	f := os.NewFile(uintptr(fd), staged)
	t.Cleanup(func() { _ = f.Close() })
	if _, err := f.Write(data); err != nil {
		t.Fatalf("write the staged file: %v", err)
	}
	if err := unix.Fchmod(fd, mode); err != nil {
		t.Fatalf("set the staged file's mode: %v", err)
	}
	if err := unix.Renameat(st.staging, staged, st.dir, name); err != nil {
		t.Fatalf("rename the staged file to %s: %v", name, err)
	}
	return f
}

// placeRecord encodes rec and places it as the record, readable as the supervisor writes it.
func (st *grcTState) placeRecord(t *testing.T, rec procinfo.Record) {
	t.Helper()
	data, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	st.place(t, grcTRecord, data, 0o600)
}

// same checks that name is still the file held open, of type kind.
func (st *grcTState) same(t *testing.T, name string, held *os.File, kind uint32, when string) unix.Stat_t {
	t.Helper()
	var h unix.Stat_t
	if err := unix.Fstat(int(held.Fd()), &h); err != nil {
		t.Fatalf("fstat of the held %s: %v", name, err)
	}
	s, err := st.stat(name)
	if err != nil {
		t.Fatalf("stat %s %s: %v", name, when, err)
	}
	if !grcTSame(&h, &s) || grcTKind(&s) != kind {
		t.Errorf("%s %s is another entry (inode %d, type %o); want the entry left in place (inode %d, type %o)", name, when, s.Ino, grcTKind(&s), h.Ino, kind)
	}
	return s
}

// running fails the row when the supervisor has stopped.
func (st *grcTState) running(t *testing.T, while string) {
	t.Helper()
	select {
	case <-st.shim.done:
		t.Fatalf("the supervisor stopped %s: %v; stderr: %q", while, st.shim.result, st.shim.stderr)
	default:
	}
}

// await polls cond until it holds or the ceiling of one interval plus the margin passes; the row fails when the
// supervisor stops first or when cond still does not hold at the ceiling. cond reports what it saw.
func (st *grcTState) await(t *testing.T, what string, cond func() (bool, string)) {
	t.Helper()
	ceiling := st.cadence + grcTMargin
	deadline := time.Now().Add(ceiling)
	for {
		if ok, _ := cond(); ok {
			return
		}
		st.running(t, "while waiting until "+what)
		if time.Now().After(deadline) {
			// A last look, so that a result that became visible while the poll was descheduled is used.
			ok, seen := cond()
			if ok {
				return
			}
			t.Fatalf("not within %v, with no evidence of progress (either the supervisor never acted or the venue stalled it; "+
				"a run on an idle venue tells them apart): %s; last seen: %s; stderr: %q", ceiling, what, seen, st.shim.stderr)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// awaitRestored waits until the record holds the published record again.
func (st *grcTState) awaitRestored(t *testing.T, what string) {
	t.Helper()
	st.await(t, what, st.restored)
}

// witnessTick removes the mirror while the record equals the published one and waits until a tick has repaired it.
// Ticks run one after another, so everything an earlier tick printed has been printed once this returns.
func (st *grcTState) witnessTick(t *testing.T, what string) {
	t.Helper()
	unlock := st.lock(t)
	st.removeFile(t, grcTMirror)
	unlock()
	st.await(t, "a tick repairs the removed mirror "+what, func() (bool, string) {
		return st.mirrorRepaired(), "the mirror not yet repaired"
	})
}

// warnings returns the supervisor's stderr as lines; it fails the row on a blank or incomplete line.
func (st *grcTState) warnings(t *testing.T) []string {
	t.Helper()
	out := st.shim.stderr.String()
	if out == "" {
		return nil
	}
	text, complete := strings.CutSuffix(out, "\n")
	lines := strings.Split(text, "\n")
	for _, line := range lines {
		if strings.TrimSpace(line) == "" {
			t.Errorf("stderr %q holds a blank line; want every warning to say something", out)
		}
	}
	if !complete {
		t.Errorf("stderr %q ends with an incomplete line", out)
	}
	return lines
}

// awaitWarnings waits until the supervisor printed at least n complete lines.
func (st *grcTState) awaitWarnings(t *testing.T, n int, what string) {
	t.Helper()
	st.await(t, what, func() (bool, string) {
		out := st.shim.stderr.String()
		return strings.Count(out, "\n") >= n, strconv.Itoa(strings.Count(out, "\n")) + " complete lines"
	})
}

// silent witnesses a tick after the observation that preceded it and checks that the supervisor printed nothing.
func (st *grcTState) silent(t *testing.T, after string) {
	t.Helper()
	st.witnessTick(t, after)
	if out := st.shim.stderr.String(); out != "" {
		t.Errorf("stderr %q %s; want nothing", out, after)
	}
}

// awaitDone waits until Run returned, within bound.
func (st *grcTState) awaitDone(t *testing.T, bound time.Duration, while string) {
	t.Helper()
	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case <-st.shim.done:
	case <-timer.C:
		select {
		case <-st.shim.done:
		default:
			t.Fatalf("supervisor still running %v %s; stderr: %q", bound, while, st.shim.stderr)
		}
	}
}

// grcTRoot reports, for a row whose fault is a permission, that a process with uid 0 cannot decide it: permission bits
// do not stop it. The row then decides nothing on this venue and says so.
func grcTRoot(t *testing.T) bool {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Log("NOT DECIDED on this venue: it runs as uid 0, for which permission bits deny nothing; this row needs a non-root venue")
		return true
	}
	return false
}

// TestGuardianRecordReconciled decides the supervisor's scheduled reconciliation of its own pid record while proxy
// management is disabled: a missing, differing or readable but invalid record is restored from the record the
// supervisor published, silently; a record it cannot read, an entry that is not a regular file and a mirror it cannot
// repair leave everything in place with a warning; a failure after a committed repair keeps the supervisor running
// with the repaired record; a repair that cannot be written stops the supervisor with exit status 1 and
// the repair text; the stop ends the reconciliation before the record is retired; and an interval too large for a
// timer is warned about once.
func TestGuardianRecordReconciled(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T, st *grcTState)
		// permission marks a row whose fault is a permission, which only a non-root venue decides.
		permission bool
		// interval and cadence configure the reconciliation; empty means the shortest interval.
		interval string
		cadence  time.Duration
	}{
		"success: a record equal to the published one is left in place and nothing is printed": {
			// Catches a supervisor that writes its record on every tick whatever it holds: after a witnessed tick the
			// record held open since before it would no longer be the file at its name.
			run: func(t *testing.T, st *grcTState) {
				_, held, err := st.readEntry(grcTRecord)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = held.Close() }()
				st.witnessTick(t, "while the record equals the published one")
				st.same(t, grcTRecord, held, unix.S_IFREG, "after a tick with an equal record")
				if out := st.shim.stderr.String(); out != "" {
					t.Errorf("stderr %q while the record was equal; want nothing", out)
				}
			},
		},
		"success: a deleted record is back after one interval": {
			// Catches a supervisor that never reconciles its record while proxy management is disabled, and one that
			// announces a repair on stderr.
			run: func(t *testing.T, st *grcTState) {
				unlock := st.lock(t)
				st.removeFile(t, grcTRecord)
				unlock()
				st.awaitRestored(t, "the deleted record is restored")
				st.silent(t, "after the deleted record was restored")
			},
		},
		"success: a record deleted again after its repair is restored again": {
			// Catches a supervisor that reconciles once and never again: the second removal stays.
			run: func(t *testing.T, st *grcTState) {
				for i := range 2 {
					unlock := st.lock(t)
					st.removeFile(t, grcTRecord)
					unlock()
					st.awaitRestored(t, "the record removed "+strconv.Itoa(i+1)+" time(s) is restored")
				}
				st.silent(t, "after the record was restored twice")
			},
		},
		"success: a record that names another port is replaced": {
			// Catches a supervisor that checks only that a valid record exists, or that compares only its process
			// number, generation or start token: a valid record of the same process with another port would be kept.
			run: func(t *testing.T, st *grcTState) {
				rec := st.published
				rec.Port = uint16(int(rec.Port)%65535 + 1)
				st.placeRecord(t, rec)
				st.awaitRestored(t, "the record that names another port is replaced")
				st.silent(t, "after the record that named another port was replaced")
			},
		},
		"success: a record that names another version is replaced": {
			// Catches a supervisor that compares only identity fields: a valid record of the same process with another
			// version would be kept.
			run: func(t *testing.T, st *grcTState) {
				rec := st.published
				rec.Version = "9.9.9"
				st.placeRecord(t, rec)
				st.awaitRestored(t, "the record that names another version is replaced")
				st.silent(t, "after the record that named another version was replaced")
			},
		},
		"success: a record of invalid JSON is repaired": {
			// Catches a supervisor that treats bytes it read but cannot decode as a failed read and writes nothing.
			run: func(t *testing.T, st *grcTState) {
				st.place(t, grcTRecord, []byte(`{"pid":`), 0o600)
				st.awaitRestored(t, "the record of invalid JSON is repaired")
				st.silent(t, "after the record of invalid JSON was repaired")
			},
		},
		"success: a decodable record with invalid fields is repaired": {
			// Catches a supervisor that repairs only undecodable bytes and keeps a decodable record that fails
			// validation, here one without a valid process number.
			run: func(t *testing.T, st *grcTState) {
				rec := st.published
				rec.PID = 0
				st.placeRecord(t, rec)
				st.awaitRestored(t, "the record with invalid fields is repaired")
				st.silent(t, "after the record with invalid fields was repaired")
			},
		},
		"error: an unreadable record is left in place with a warning": {
			// Catches a supervisor that takes a failed read for a missing or invalid record and replaces the file, one
			// that stops on a failed read as if a repair had failed, and one that is silent about it.
			permission: true,
			run: func(t *testing.T, st *grcTState) {
				// The published record's own bytes in a file nobody may read: the read is the only thing that fails.
				held := st.place(t, grcTRecord, st.publishedData, 0)
				st.awaitWarnings(t, 1, "the supervisor warns that it could not read its record")
				st.running(t, "after its warning about the unreadable record")
				if lines := st.warnings(t); len(lines) != 1 {
					t.Errorf("stderr lines %q when the first warning appeared; want exactly one", lines)
				}
				s := st.same(t, grcTRecord, held, unix.S_IFREG, "after the tick that warned")
				if mode := uint32(s.Mode) & 0o7777; mode != 0 {
					t.Errorf("the unreadable record's mode is %o; want it left at 0", mode)
				}
			},
		},
		"error: a directory in place of the record is left with a warning": {
			// Catches a supervisor that removes or replaces an entry that is not a regular file, one that stops on it,
			// and one that is silent about it.
			run: func(t *testing.T, st *grcTState) {
				unlock := st.lock(t)
				st.removeFile(t, grcTRecord)
				held := st.makeDir(t, grcTRecord)
				unlock()
				st.awaitWarnings(t, 1, "the supervisor warns about the entry that is not a regular file")
				st.running(t, "after its warning about the entry that is not a regular file")
				if lines := st.warnings(t); len(lines) != 1 {
					t.Errorf("stderr lines %q when the first warning appeared; want exactly one", lines)
				}
				st.same(t, grcTRecord, held, unix.S_IFDIR, "after the tick that warned")
			},
		},
		"error: a mirror that cannot be repaired is a warning and the record is left in place": {
			// Catches a supervisor that ignores the failed repair of the mirror, one that stops on it, and one that
			// rewrites its equal record because of it.
			run: func(t *testing.T, st *grcTState) {
				_, record, err := st.readEntry(grcTRecord)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = record.Close() }()
				unlock := st.lock(t)
				st.removeFile(t, grcTMirror)
				mirror := st.makeDir(t, grcTMirror)
				unlock()
				st.awaitWarnings(t, 1, "the supervisor warns that it could not repair the mirror")
				st.running(t, "after its warning about the mirror")
				if lines := st.warnings(t); len(lines) != 1 {
					t.Errorf("stderr lines %q when the first warning appeared; want exactly one", lines)
				}
				st.same(t, grcTMirror, mirror, unix.S_IFDIR, "after the tick that warned")
				st.same(t, grcTRecord, record, unix.S_IFREG, "while only its mirror failed")
			},
		},
		"error: a failure after a committed repair keeps the supervisor running and the repaired record in place": {
			// Catches a supervisor that stops on an error returned after the record was written, and one that is silent
			// about that failure.
			run: func(t *testing.T, st *grcTState) {
				// A required repair while the mirror cannot be written: the record coming back witnesses the repair; the
				// failure after it is the mirror's.
				unlock := st.lock(t)
				st.removeFile(t, grcTMirror)
				st.makeDir(t, grcTMirror)
				st.removeFile(t, grcTRecord)
				unlock()
				st.awaitRestored(t, "the record is restored while its mirror cannot be written")
				st.running(t, "after a committed repair whose mirror failed")
				// The mirror stays a directory, so ticks with the equal record now fail at the mirror, as they may. The
				// record deleted again makes the committed repair and its mirror failure recur; its restoration
				// witnesses a later tick, so whatever the first repair's tick printed has been printed.
				unlock = st.lock(t)
				st.removeFile(t, grcTRecord)
				unlock()
				st.awaitRestored(t, "the record is restored again while its mirror cannot be written")
				st.running(t, "after the committed repair and its mirror failure recurred")
				if lines := st.warnings(t); len(lines) == 0 {
					t.Error("stderr is empty after a committed repair whose mirror failed; want a warning")
				}
			},
		},
		"error: a record that cannot be restored stops the supervisor with the repair text": {
			// Catches a supervisor that prints a failed repair as a warning and keeps serving untracked, one that stops
			// with another text or without the actual cause, and one that prints the error it also returns.
			permission: true,
			run: func(t *testing.T, st *grcTState) {
				// The mode is restored through the descriptor opened before the supervisor started, before the
				// supervisor's own teardown and the temporary directory's removal.
				t.Cleanup(func() {
					if err := unix.Fchmod(st.dir, st.mode); err != nil {
						t.Errorf("restore the state root's mode: %v", err)
					}
				})
				// Under the record lock, whose file the fixture created before the supervisor started, so that the repair
				// fails at its write and not at the lock, and no tick runs between the two changes.
				unlock := st.lock(t)
				st.removeFile(t, grcTRecord)
				if err := unix.Fchmod(st.dir, 0o500); err != nil {
					t.Fatalf("make the state root read-only: %v", err)
				}
				unlock()
				st.awaitDone(t, st.cadence+grcTMargin+grcTStopBound, "after its record was deleted in a read-only state root")
				if st.shim.result == nil {
					t.Fatalf("supervisor stopped with exit status 0; want 1 when its record cannot be restored; stderr: %q", st.shim.stderr)
				}
				got := st.shim.result.Error()
				if cause, ok := strings.CutPrefix(got, grcTFatal); !ok || strings.TrimSpace(cause) == "" {
					t.Errorf("supervisor stopped with %q; want the repair text %q followed by a cause", got, grcTFatal+"<cause>")
				}
				if out := st.shim.stderr.String(); strings.Contains(out, strings.TrimSuffix(grcTFatal, ": ")) {
					t.Errorf("stderr %q repeats the fatal error Run returns", out)
				}
			},
		},
		"success: the stop ends the reconciliation before the record is retired": {
			// Catches a supervisor that reconciles after it retired its record at the stop, and one that reports the
			// stop's cancellation as a failure or a warning.
			run: func(t *testing.T, st *grcTState) {
				st.shim.cancel()
				st.awaitDone(t, grcTStopBound, "after its context ended")
				if st.shim.result != nil {
					t.Errorf("supervisor stopped with %q; want exit status 0 for a stop", st.shim.result)
				}
				switch _, err := st.stat(grcTRecord); {
				case err == nil:
					t.Error("the guardian record exists after Run returned from an orderly stop; want it retired")
				case !errors.Is(err, os.ErrNotExist):
					t.Errorf("stat the record after Run returned: %v", err)
				}
				if out := st.shim.stderr.String(); out != "" {
					t.Errorf("stderr %q after a stop; want nothing", out)
				}
			},
		},
		"success: an interval too large for a timer is warned about once and the reconciliation runs": {
			// Catches a supervisor whose reconciliation ignores the configured interval, and one that prints the
			// configuration warning on every tick.
			interval: grcTOverflow,
			cadence:  grcTOverflowCadence,
			run: func(t *testing.T, st *grcTState) {
				// The third witnessed repair comes after the first two ticks have finished, whatever they printed.
				for i := range 3 {
					st.witnessTick(t, "with an interval too large for a timer, "+strconv.Itoa(i+1)+" time(s)")
				}
				if diff := gocmp.Diff([]string{grcTOverflowWarning}, st.warnings(t)); diff != "" {
					t.Errorf("stderr lines after two completed ticks (-want +got):\n%s", diff)
				}
			},
		},
	}
	for name, tc := range tests {
		// The cases run one after another: each runs a supervisor and a worker, and several of them compare the
		// supervisor's progress with its interval.
		t.Run(name, func(t *testing.T) {
			if tc.permission && grcTRoot(t) {
				return
			}
			interval, cadence := tc.interval, tc.cadence
			if interval == "" {
				interval, cadence = strconv.Itoa(int(grcTInterval/time.Millisecond)), grcTInterval
			}
			tc.run(t, grcTStart(t, interval, cadence))
		})
	}
}
