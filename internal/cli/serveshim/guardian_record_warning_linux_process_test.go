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

package serveshim_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

const (
	// grwTReads is how many complete reads of the authoritative record a phase witnesses while its fault is active.
	// Reconciliations run one after another, so once the last of them has begun, every earlier one has finished
	// printing whatever it printed.
	grwTReads = 4
	// grwTProbe is the entry the fixture tries to create in the read-only state root, to prove that the permission
	// bits deny this process the creation the supervisor's repair needs.
	grwTProbe = "grwT-probe"
	// grwTUndetermined starts the failure of a row whose stimulus or witness could not be established; such a row
	// decides nothing about the supervisor.
	grwTUndetermined = "UNDETERMINED: "
)

// grwTEvent is one read-side event on the authoritative record: its open or its close without a write.
type grwTEvent string

const (
	grwTOpened grwTEvent = "open"
	grwTClosed grwTEvent = "close"
)

// grwTObserver watches the held state root for opens and closes without a write of the authoritative record, and
// counts complete reads: an open followed by its close. Directory events and those of other entries, the record lock
// among them, are not counted; other users touch them.
type grwTObserver struct {
	fd int
	// open is set between a counted open and its close.
	open bool
	// reads is the number of complete reads since the epoch began.
	reads int
}

// grwTWatch starts the observer on the state root through the descriptor the fixture opened before the supervisor
// started, so that it watches that directory even if its path were replaced. The watch is closed at cleanup.
func grwTWatch(t *testing.T, st *grcTState) *grwTObserver {
	t.Helper()
	fd, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	if err != nil {
		t.Fatalf(grwTUndetermined+"no directory watch on this venue: %v", err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	const mask = unix.IN_OPEN | unix.IN_CLOSE_NOWRITE | unix.IN_ONLYDIR
	if _, err := unix.InotifyAddWatch(fd, "/proc/self/fd/"+strconv.Itoa(st.dir), mask); err != nil {
		t.Fatalf(grwTUndetermined+"cannot watch the held state root: %v", err)
	}
	return &grwTObserver{fd: fd}
}

// events returns what the watch queued so far for the authoritative record. A queue overflow, the end of the watch or
// a truncated event fails the row as undetermined: the events would be incomplete.
func (o *grwTObserver) events(t *testing.T) []grwTEvent {
	t.Helper()
	var got []grwTEvent
	buf := make([]byte, 64*1024)
	for {
		n, err := unix.Read(o.fd, buf)
		switch {
		case errors.Is(err, unix.EINTR):
			continue
		case errors.Is(err, unix.EAGAIN):
			return got
		case err != nil:
			t.Fatalf(grwTUndetermined+"read the directory watch: %v", err)
		}
		for off := 0; off < n; {
			if off+unix.SizeofInotifyEvent > n {
				t.Fatal(grwTUndetermined + "a truncated directory event")
			}
			raw := buf[off:]
			m := binary.NativeEndian.Uint32(raw[4:8])
			size := int(binary.NativeEndian.Uint32(raw[12:16]))
			end := off + unix.SizeofInotifyEvent + size
			if end > n {
				t.Fatal(grwTUndetermined + "a truncated directory event")
			}
			name := string(bytes.TrimRight(buf[off+unix.SizeofInotifyEvent:end], "\x00"))
			off = end
			switch {
			case m&unix.IN_Q_OVERFLOW != 0:
				t.Fatal(grwTUndetermined + "the directory watch overflowed; its events are incomplete")
			case m&(unix.IN_IGNORED|unix.IN_UNMOUNT) != 0:
				t.Fatal(grwTUndetermined + "the directory watch ended; its events are incomplete")
			case name != grcTRecord || m&unix.IN_ISDIR != 0:
			case m&unix.IN_OPEN != 0:
				got = append(got, grwTOpened)
			case m&unix.IN_CLOSE_NOWRITE != 0:
				got = append(got, grwTClosed)
			}
		}
	}
}

// epoch discards every event queued so far and starts counting afresh. The caller holds the record lock, so every
// earlier reader that takes it has closed the record before the lock was given up and left no open behind.
func (o *grwTObserver) epoch(t *testing.T) {
	t.Helper()
	o.events(t)
	o.open, o.reads = false, 0
}

// control checks the observer with a read of the fixture's own: the caller holds the record lock, so the open and the
// close of that read must be exactly what the watch reports. It leaves a fresh epoch behind.
func (o *grwTObserver) control(t *testing.T, st *grcTState) {
	t.Helper()
	o.epoch(t)
	_, f, err := st.readEntry(grcTRecord)
	if err != nil {
		t.Fatalf("read the guardian record to check the observer: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close the guardian record read to check the observer: %v", err)
	}
	if diff := gocmp.Diff([]grwTEvent{grwTOpened, grwTClosed}, o.events(t)); diff != "" {
		t.Fatalf(grwTUndetermined+"the observer did not report exactly the fixture's own read of the guardian record (-want +got):\n%s", diff)
	}
	o.open, o.reads = false, 0
}

// count adds events to the epoch's complete reads. Opens and closes alternate for one reader at a time; anything
// else means a reader the row cannot account for or a lost event, and the row is undetermined.
func (o *grwTObserver) count(t *testing.T, events []grwTEvent) {
	t.Helper()
	for _, e := range events {
		switch {
		case e == grwTOpened && !o.open:
			o.open = true
		case e == grwTClosed && o.open:
			o.open = false
			o.reads++
		default:
			t.Fatalf(grwTUndetermined+"an unmatched %s of the guardian record after %d complete reads; the observation is incomplete", e, o.reads)
		}
	}
}

// await waits until the epoch has counted grwTReads complete reads of the authoritative record, through the watch and
// never by reading the record itself. The bound is generous: on an established fixture with a healthy observer, a
// supervisor that has not read its record that often by then does not reconcile it. The row fails when the supervisor
// stops first.
func (o *grwTObserver) await(t *testing.T, st *grcTState, while string) {
	t.Helper()
	bound := grwTReads * (st.cadence + grcTMargin)
	deadline := time.Now().Add(bound)
	for {
		o.count(t, o.events(t))
		if o.reads >= grwTReads {
			return
		}
		st.running(t, "while "+while)
		left := time.Until(deadline)
		if left <= 0 {
			// A last look, so that events queued while the wait was descheduled are used.
			if o.count(t, o.events(t)); o.reads >= grwTReads {
				return
			}
			t.Fatalf("%d of %d complete reads of the guardian record within %v while %s: the supervisor does not reconcile its record on its interval of %v; stderr: %q",
				o.reads, grwTReads, bound, while, st.cadence, st.shim.stderr)
		}
		fds := []unix.PollFd{{Fd: int32(o.fd), Events: unix.POLLIN}}
		if _, err := unix.Poll(fds, int(min(left, 100*time.Millisecond)/time.Millisecond)+1); err != nil && !errors.Is(err, unix.EINTR) {
			t.Fatalf(grwTUndetermined+"wait on the directory watch: %v", err)
		}
	}
}

// grwTWarning names what a warning line of the supervisor reports, by its stable subject and cause.
type grwTWarning string

const (
	grwTStageDenied grwTWarning = "the denied creation of a temporary file for guardian.pid"
	grwTReadDenied  grwTWarning = "the denied read of guardian.pid"
)

// grwTClassify names each stderr line by the store's error it carries: the denied creation of a temporary sibling of
// the mirror, whose random part differs on every attempt and is not compared, or the denied read of the mirror itself.
// Any other line is returned as it is.
func grwTClassify(state string, lines []string) []grwTWarning {
	denied := ": " + unix.EACCES.Error()
	stage := regexp.MustCompile(regexp.QuoteMeta("open "+state+"/"+grcTMirror+".") + `[^/\s:]+` + regexp.QuoteMeta(".tmp"+denied))
	read := "open " + state + "/" + grcTMirror + denied
	got := make([]grwTWarning, 0, len(lines))
	for _, line := range lines {
		switch {
		case stage.MatchString(line):
			got = append(got, grwTStageDenied)
		case strings.Contains(line, read):
			got = append(got, grwTReadDenied)
		default:
			got = append(got, grwTWarning(line))
		}
	}
	return got
}

// TestGuardianRecordWarnedOncePerCondition decides how the supervisor reports a scheduled repair of its own record
// that keeps failing, while proxy management is disabled: once per distinct condition, not once per attempt, also when
// every attempt fails on another temporary file; and a different condition that fails with the same system error gets
// its own warning.
func TestGuardianRecordWarnedOncePerCondition(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T, st *grcTState)
	}{
		"error: a mirror repair that keeps failing warns once, and a denied read of the mirror warns once more": {
			// Catches a supervisor that warns on every failed attempt, one that tells conditions apart by the whole error
			// text and so warns again for every new temporary name, one that is silent about the failure, one that stops
			// on it, and one that tells conditions apart by the system error alone and so stays silent about the denied
			// read.
			run: func(t *testing.T, st *grcTState) {
				// The mode is restored through the descriptor opened before the supervisor started, before the
				// supervisor's own teardown and the temporary directory's removal.
				t.Cleanup(func() {
					if err := unix.Fchmod(st.dir, st.mode); err != nil {
						t.Errorf("restore the state root's mode: %v", err)
					}
				})
				o := grwTWatch(t, st)

				// The authoritative record stays the published one and its mirror is missing in a state root nobody may
				// create in: every reconciliation reads the record, finds it equal, and fails to create the temporary file
				// that would repair the mirror.
				unlock := st.lock(t)
				o.control(t, st)
				st.removeFile(t, grcTMirror)
				if err := unix.Fchmod(st.dir, 0o500); err != nil {
					t.Fatalf("make the state root read-only: %v", err)
				}
				grwTCheckMode(t, st, 0o500)
				if _, err := st.stat(grcTMirror); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("the mirror after its removal: %v; want it missing", err)
				}
				grwTCheckCreateDenied(t, st)
				o.epoch(t)
				unlock()
				o.await(t, st, "the mirror cannot be repaired in a read-only state root")
				if diff := gocmp.Diff([]grwTWarning{grwTStageDenied}, grwTClassify(st.shim.state, st.warnings(t))); diff != "" {
					t.Errorf("stderr lines after %d failed mirror repairs (-want +got):\n%s\nstderr: %q", grwTReads, diff, st.shim.stderr)
				}
				st.running(t, "after the failed mirror repairs")
				// A verdict already reached ends the row here, so that nothing the second phase cannot establish turns it
				// into an undetermined one as well.
				if t.Failed() {
					t.FailNow()
				}

				// The state root is writable again and, without a reconciliation in between, the mirror is a file nobody
				// may read: the same system error, now on the read of the mirror and not on a temporary file.
				unlock = st.lock(t)
				if err := unix.Fchmod(st.dir, st.mode); err != nil {
					t.Fatalf("restore the state root's mode: %v", err)
				}
				held := st.place(t, grcTMirror, st.mirrorData, 0)
				grwTCheckMode(t, st, st.mode)
				if s := st.same(t, grcTMirror, held, unix.S_IFREG, "once it was placed"); s.Mode&0o7777 != 0 {
					t.Fatalf("the placed mirror's mode is %o; want 0", s.Mode&0o7777)
				}
				grwTCheckReadDenied(t, st)
				o.epoch(t)
				unlock()
				o.await(t, st, "the mirror cannot be read")
				if diff := gocmp.Diff([]grwTWarning{grwTStageDenied, grwTReadDenied}, grwTClassify(st.shim.state, st.warnings(t))); diff != "" {
					t.Errorf("stderr lines after %d failed reads of the mirror (-want +got):\n%s\nstderr: %q", grwTReads, diff, st.shim.stderr)
				}
				st.running(t, "after the failed reads of the mirror")
				if ok, seen := st.restored(); !ok {
					t.Errorf("the guardian record after both faults: %s; want the published record", seen)
				}
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			if os.Geteuid() == 0 {
				t.Fatal(grwTUndetermined + "this venue runs as uid 0, for which permission bits deny nothing; the row needs a non-root venue")
			}
			tc.run(t, grcTStart(t, strconv.Itoa(int(grcTInterval/time.Millisecond)), grcTInterval))
		})
	}
}

// grwTCheckMode fails the row unless the held state root has the permission bits mode.
func grwTCheckMode(t *testing.T, st *grcTState, mode uint32) {
	t.Helper()
	var s unix.Stat_t
	if err := unix.Fstat(st.dir, &s); err != nil {
		t.Fatalf("fstat of the state root: %v", err)
	}
	if got := uint32(s.Mode) & 0o7777; got != mode {
		t.Fatalf("the state root's mode is %o; want %o", got, mode)
	}
}

// grwTCheckCreateDenied proves that this process may not create an entry in the read-only state root; a venue that
// lets it decides nothing.
func grwTCheckCreateDenied(t *testing.T, st *grcTState) {
	t.Helper()
	fd, err := unix.Openat(st.dir, grwTProbe, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err == nil {
		_ = unix.Close(fd)
		if err := unix.Unlinkat(st.dir, grwTProbe, 0); err != nil {
			t.Errorf("remove the probe the venue let the fixture create: %v", err)
		}
		t.Fatal(grwTUndetermined + "this venue lets the fixture create an entry in a state root of mode 0500")
	}
	if !errors.Is(err, unix.EACCES) {
		t.Fatalf("create a probe in the read-only state root: %v; want %v", err, unix.EACCES)
	}
}

// grwTCheckReadDenied proves that this process may not open the mirror of mode 0 for reading; a venue that lets it
// decides nothing.
func grwTCheckReadDenied(t *testing.T, st *grcTState) {
	t.Helper()
	fd, err := unix.Openat(st.dir, grcTMirror, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err == nil {
		_ = unix.Close(fd)
		t.Fatal(grwTUndetermined + "this venue lets the fixture read a file of mode 0")
	}
	if !errors.Is(err, unix.EACCES) {
		t.Fatalf("open the mirror of mode 0: %v; want %v", err, unix.EACCES)
	}
}
