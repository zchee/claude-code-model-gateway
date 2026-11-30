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
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"golang.org/x/sys/unix"
)

const (
	// xrsTJournalName is the supervisor's lifecycle journal in its state directory's logs directory.
	xrsTJournalName = "lifecycle.jsonl"
	// xrsTJournalLimit bounds one read of a row's journal. A row writes a few dozen records of a few hundred bytes;
	// a journal larger than this is not one the row's supervisor wrote, and fails the row.
	xrsTJournalLimit = 1 << 16
)

// xrsTRecord is the part of a lifecycle record the restart rows compare.
type xrsTRecord struct {
	Event string `json:"event"`
	Child struct {
		PID int `json:"pid"`
	} `json:"child"`
}

// xrsTJournal is the lifecycle journal of one row's supervisor. The row creates the logs directory and the journal
// itself before the supervisor starts, keeps a descriptor of the state directory, the logs directory and the journal,
// and reads the journal only through its own descriptor, after checking, without following links, that the state
// directory's logs entry is still the directory it created and that entry's journal still the regular file it created.
// The supervisor appends to that file. The zero value is not open; open fills it.
type xrsTJournal struct {
	state *os.File
	dir   *os.File
	file  *os.File
	// logsID and id are the logs directory's and the journal's identities when the row created them.
	logsID unix.Stat_t
	id     unix.Stat_t
}

// open creates the logs directory of state and an empty journal in it, both new, and keeps their descriptors until
// the row ends. It runs before the supervisor starts, which creates neither when they exist.
func (j *xrsTJournal) open(t *testing.T, state string) {
	t.Helper()
	sfd, err := unix.Open(state, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("test infrastructure: open the state directory: %v", err)
	}
	j.state = os.NewFile(uintptr(sfd), state)
	t.Cleanup(func() { _ = j.state.Close() })
	logs := filepath.Join(state, "logs")
	if err := unix.Mkdirat(sfd, "logs", 0o700); err != nil {
		t.Fatalf("test infrastructure: create the logs directory: %v", err)
	}
	dfd, err := unix.Openat(sfd, "logs", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("test infrastructure: open the logs directory: %v", err)
	}
	j.dir = os.NewFile(uintptr(dfd), logs)
	t.Cleanup(func() { _ = j.dir.Close() })
	if err := unix.Fstat(dfd, &j.logsID); err != nil {
		t.Fatalf("test infrastructure: describe the logs directory: %v", err)
	}
	ffd, err := unix.Openat(dfd, xrsTJournalName, unix.O_RDONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		t.Fatalf("test infrastructure: create the journal: %v", err)
	}
	j.file = os.NewFile(uintptr(ffd), filepath.Join(logs, xrsTJournalName))
	t.Cleanup(func() { _ = j.file.Close() })
	if err := unix.Fstat(ffd, &j.id); err != nil {
		t.Fatalf("test infrastructure: describe the journal: %v", err)
	}
	if j.id.Mode&unix.S_IFMT != unix.S_IFREG {
		t.Fatalf("test infrastructure: the journal created is not a regular file (mode %#o)", j.id.Mode)
	}
}

// records returns every complete record of the journal, in order. It fails when the state directory's logs entry is
// no longer the directory the row created, or that directory's entry no longer the file the row created, when the
// journal holds more than xrsTJournalLimit bytes, on any read error, and on a complete line that is not a record with
// an event. The last line counts only once its newline is written, so an
// append in progress is not read. It does not use the testing.T, so a hook may call it.
func (j *xrsTJournal) records() ([]xrsTRecord, error) {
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
	var out []xrsTRecord
	for i, line := range lines[:len(lines)-1] {
		var rec xrsTRecord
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

// mustRecords is records for the test goroutine: a failed read fails the row.
func (j *xrsTJournal) mustRecords(t *testing.T) []xrsTRecord {
	t.Helper()
	recs, err := j.records()
	if err != nil {
		t.Fatal(err)
	}
	return recs
}

// count returns how many records of the journal have event.
func (j *xrsTJournal) count(t *testing.T, event string) int {
	t.Helper()
	n := 0
	for _, rec := range j.mustRecords(t) {
		if rec.Event == event {
			n++
		}
	}
	return n
}

// xrsTHas reports whether recs hold a record of event for the worker pid.
func xrsTHas(recs []xrsTRecord, event string, pid int) bool {
	return slices.ContainsFunc(recs, func(rec xrsTRecord) bool { return rec.Event == event && rec.Child.PID == pid })
}

// awaitStarted waits until the journal holds the start record of the worker pid, which the supervisor writes once
// that worker is its current one; done ends the wait early when the supervisor has stopped.
func (j *xrsTJournal) awaitStarted(t *testing.T, pid int, done <-chan struct{}) bool {
	t.Helper()
	started := func() bool { return xrsTHas(j.mustRecords(t), "worker-started", pid) }
	if !stopTPoll(t, stopTBound, "the start record of worker "+strconv.Itoa(pid), func() bool { return started() || stopTClosed(done) }) {
		return false
	}
	if !started() {
		t.Errorf("the supervisor stopped before it journaled the start of worker %d", pid)
		return false
	}
	return true
}

// order returns the journal's restart request records and worker start and exit records, in order, each written as
// its event and, for a worker record, its child's pid.
func (j *xrsTJournal) order(t *testing.T) []string {
	t.Helper()
	var out []string
	for _, rec := range j.mustRecords(t) {
		switch rec.Event {
		case "restart-worker-requested":
			out = append(out, rec.Event)
		case "worker-started", "worker-exit":
			out = append(out, fmt.Sprintf("%s %d", rec.Event, rec.Child.PID))
		}
	}
	return out
}
