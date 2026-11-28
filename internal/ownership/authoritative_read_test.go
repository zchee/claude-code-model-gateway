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

//go:build unix

package ownership_test

import (
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// authRStored is what the fixture writes at the authoritative record before the call.
type authRStored int

const (
	// authRValid is the encoding of a complete record of the state root.
	authRValid authRStored = iota
	// authRMissing writes nothing.
	authRMissing
	// authRUndecodable is bytes that are not a JSON record.
	authRUndecodable
	// authROtherRoot is the encoding of a complete record whose state root is another directory.
	authROtherRoot
	// authRLinkRecord is a symbolic link to a regular file outside the state root that holds the encoding of a
	// complete record of the state root.
	authRLinkRecord
)

// authRMirror is what the fixture puts at the decimal mirror before the call.
type authRMirror int

const (
	// authRNoMirror writes nothing.
	authRNoMirror authRMirror = iota
	// authRCurrentMirror holds the stored record's process number.
	authRCurrentMirror
	// authRStaleMirror holds another process number.
	authRStaleMirror
	// authRLinkMirror is a symbolic link to a regular file outside the state root that holds another process number.
	authRLinkMirror
)

// authRContext is the context the call receives.
type authRContext int

const (
	// authRLive is the test's own context.
	authRLive authRContext = iota
	// authRCancelled is a context cancelled before the call.
	authRCancelled
	// authRExpired is a context whose deadline passed before the call.
	authRExpired
	// authRHeldCancelled is a live context that is cancelled while the call waits for the store's lock, which a real
	// RemoveIf of the stored record holds from before the call until after it.
	authRHeldCancelled
)

const (
	// authRGuardian is the record name the named-selection row reads, beside a different record under workerName.
	authRGuardian = "guardian"
	// authRStaleNumber is a process number that is not the stored record's.
	authRStaleNumber = "999"
	// authRUndecodableBytes is a truncated JSON object.
	authRUndecodableBytes = `{"pid":702,"role":`
	// authRTargetName is the regular file outside the state root that a symbolic link mirror names.
	authRTargetName = "mirror-target"
	// authRRecordTargetName is the regular file outside the state root that a symbolic link record names.
	authRRecordTargetName = "record-target"
	// authRMirrorAnchorName and authRRecordAnchorName are hard links, outside the state root, to the symbolic links
	// the fixture creates in it; they keep each link's inode alive for the whole row.
	authRMirrorAnchorName = "mirror-link-anchor"
	authRRecordAnchorName = "record-link-anchor"
	// authRHeldLimit bounds, in the bubble's fake time, how long a read cancelled during its lock wait may take to
	// return; it only turns a read that ignores its context into a failure instead of a hang.
	authRHeldLimit = time.Minute
)

// authREntry is one directory entry as the fixture sees it through a directory descriptor it held before the call.
type authREntry struct {
	Present bool
	// Kind is the file type bits of the entry itself, never of what a link names; Perm is its permission bits.
	Kind uint32
	Perm uint32
	Dev  uint64
	Ino  uint64
	// Data is a regular file's content or a symbolic link's target, read no further than the fixture's limit, and
	// only from the entry the fixture itself created.
	Data string
}

// authRID is the identity of an entry.
type authRID struct {
	dev, ino uint64
}

// authROwned is an entry the fixture created, pinned for the whole row: a regular file by the descriptor it was
// created through; a symbolic link by a descriptor of the link itself where the system has one, otherwise by a hard
// link to it outside the state root. While the pin holds the inode alive, no other file can take its identity, so an
// entry with that identity is the fixture's own. A link that no pin can hold has no authROwned: its content is never
// read, and the row logs that its identity is not decided.
type authROwned struct {
	id authRID
	// fd is the regular file's descriptor, or -1 for a symbolic link.
	fd int
}

// authRDir is a directory the fixture created, held open by descriptor for the whole row, so that every write and
// every observation of the fixture resolves in that directory and never through a path the call could replace.
type authRDir struct {
	path string
	fd   int
}

// authROpenDir opens the directory path, which the row created, refusing a symbolic link at its leaf.
func authROpenDir(t *testing.T, path string) authRDir {
	t.Helper()
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open directory %s: %v", path, err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	return authRDir{path: path, fd: fd}
}

// create writes data to the new regular file name, failing if anything already stands there, and keeps the
// descriptor it wrote through open for the rest of the row as the file's pin.
func (d authRDir) create(t *testing.T, name, data string) *authROwned {
	t.Helper()
	fd, err := unix.Openat(d.fd, name, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		t.Fatalf("create %s in %s: %v", name, d.path, err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	for rest := []byte(data); len(rest) > 0; {
		n, err := unix.Write(fd, rest)
		if err != nil {
			t.Fatalf("write %s in %s: %v", name, d.path, err)
		}
		rest = rest[n:]
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		t.Fatalf("fstat %s in %s: %v", name, d.path, err)
	}
	return &authROwned{id: authRID{dev: uint64(st.Dev), ino: st.Ino}, fd: fd}
}

// link creates the symbolic link name holding target and pins it: with a descriptor of the link itself where the
// system has one, otherwise with the hard link anchorName in anchor, which must turn out to be the link itself and not
// what it names. Where the file system refuses both, it returns nil and logs that the link's identity is not decided.
// Any other failure fails the row.
func (d authRDir) link(t *testing.T, name, target string, anchor authRDir, anchorName string) *authROwned {
	t.Helper()
	if err := unix.Symlinkat(target, d.fd, name); err != nil {
		t.Fatalf("symlink %s in %s: %v", name, d.path, err)
	}
	var st unix.Stat_t
	if err := unix.Fstatat(d.fd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		t.Fatalf("lstat %s in %s: %v", name, d.path, err)
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFLNK {
		t.Fatalf("%s in %s is not the symbolic link the fixture just created", name, d.path)
	}
	own := &authROwned{id: authRID{dev: uint64(st.Dev), ino: st.Ino}, fd: -1}
	pin, err := authROpenLinkPin(d.fd, name)
	switch {
	case err == nil:
		t.Cleanup(func() { _ = unix.Close(pin) })
		var pinned unix.Stat_t
		if err := unix.Fstat(pin, &pinned); err != nil {
			t.Fatalf("fstat the pin of %s in %s: %v", name, d.path, err)
		}
		if uint32(pinned.Mode)&unix.S_IFMT != unix.S_IFLNK || pinned.Dev != st.Dev || pinned.Ino != st.Ino {
			t.Fatalf("the pin of %s in %s is not the symbolic link itself", name, d.path)
		}
		return own
	case !errors.Is(err, errors.ErrUnsupported):
		t.Fatalf("open the symbolic link %s in %s itself: %v", name, d.path, err)
	}
	if err := unix.Linkat(d.fd, name, anchor.fd, anchorName, 0); err != nil {
		if errors.Is(err, unix.EPERM) || errors.Is(err, errors.ErrUnsupported) {
			t.Logf("this file system can neither open nor hard-link the symbolic link %s (%v): its identity after the call is not decided here, and its target is never read", name, err)
			return nil
		}
		t.Fatalf("hard link %s in %s to %s in %s: %v", anchorName, anchor.path, name, d.path, err)
	}
	var pinned unix.Stat_t
	if err := unix.Fstatat(anchor.fd, anchorName, &pinned, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		t.Fatalf("lstat %s in %s: %v", anchorName, anchor.path, err)
	}
	if uint32(pinned.Mode)&unix.S_IFMT != unix.S_IFLNK || pinned.Dev != st.Dev || pinned.Ino != st.Ino {
		t.Fatalf("%s in %s is not a hard link to the symbolic link %s in %s", anchorName, anchor.path, name, d.path)
	}
	return own
}

// observe returns the entry name as it is now. Only "no such file" proves the entry absent; any other failure of the
// lookup fails the row. The content is read only when the entry has the identity of own, the fixture's pinned entry:
// a regular file through own's descriptor, never by opening the name, and a symbolic link with readlinkat. Any other
// entry is described by its type, mode and identity alone. A read stops at limit bytes, so a file that grew shows as
// different without reading it all.
func (d authRDir) observe(t *testing.T, name string, limit int, own *authROwned) authREntry {
	t.Helper()
	var st unix.Stat_t
	err := unix.Fstatat(d.fd, name, &st, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return authREntry{}
	}
	if err != nil {
		t.Fatalf("lstat %s in %s: %v", name, d.path, err)
	}
	e := authREntry{
		Present: true,
		Kind:    uint32(st.Mode) & unix.S_IFMT,
		Perm:    uint32(st.Mode) & 0o7777,
		Dev:     uint64(st.Dev),
		Ino:     st.Ino,
	}
	if own == nil || own.id != (authRID{dev: e.Dev, ino: e.Ino}) {
		return e
	}
	buf := make([]byte, limit)
	switch {
	case e.Kind == unix.S_IFLNK:
		n, err := unix.Readlinkat(d.fd, name, buf)
		if err != nil {
			t.Fatalf("readlink %s in %s: %v", name, d.path, err)
		}
		e.Data = string(buf[:n])
	case e.Kind == unix.S_IFREG && own.fd >= 0:
		n := 0
		for n < limit {
			m, err := unix.Pread(own.fd, buf[n:], int64(n))
			if err != nil {
				t.Fatalf("read %s in %s through its pinned descriptor: %v", name, d.path, err)
			}
			if m == 0 {
				break
			}
			n += m
		}
		e.Data = string(buf[:n])
	}
	return e
}

// authRWatched is one entry the row observes before and after the call, with the length of what the fixture wrote and,
// when the fixture created the entry, its pin.
type authRWatched struct {
	dir  authRDir
	name string
	size int
	own  *authROwned
}

// authREvent is one event the operating system reported in a watched directory during the call.
type authREvent struct {
	// dir is the watched directory's path; name is the entry the event concerns, empty for the directory itself.
	dir, name string
	// what describes the event for a failure message.
	what string
	// changes reports a change of the entry: a write, a metadata change, a creation, a removal or a rename.
	changes bool
	// overflow reports that events were lost, so that the observation is inconclusive.
	overflow bool
}

// authRResult is the result of one call.
type authRResult struct {
	record procinfo.Record
	err    error
}

// authROutcome is what a row observed of its call.
type authROutcome struct {
	authRResult
	// ctxErr is the context's error once the call has returned.
	ctxErr error
	// early reports that a call made while another holder kept the store's lock returned before its context ended;
	// stuck reports that it had not returned authRHeldLimit after its context ended.
	early, stuck bool
	// holderErr is the error of the RemoveIf that held the lock.
	holderErr error
	// events are the watched directories' events during the call alone; observed is false where they cannot be
	// observed.
	events   []authREvent
	observed bool
	// after is the fixture's entries observed once the call has returned and before the lock holder is let go.
	after []authREntry
	// completed reports that the bubble ran to its end; a failure that stopped it early has already been reported.
	completed bool
}

// authRRead calls ReadAuthoritativeContext and turns a panic into a failure of the row alone.
func authRRead(t *testing.T, s ownership.Store, ctx context.Context, name string) authRResult {
	t.Helper()
	return noPanic(t, "Store.ReadAuthoritativeContext", func() authRResult {
		r, err := s.ReadAuthoritativeContext(ctx, name)
		return authRResult{r, err}
	})
}

// authRCall runs ReadAuthoritativeContext in a synctest bubble with a context of the given kind, watches dirs during
// the call alone, and observes the fixture with after as soon as the call has returned. For authRHeldCancelled, a real
// RemoveIf of held, stopped between its match and its unlink, holds the store's lock first; the call is cancelled once
// it and the holder are both blocked, and the holder is let go and joined only after the observation. Every exit
// cancels the call, lets the holder go and joins both.
func authRCall(t *testing.T, s ownership.Store, name string, kind authRContext, held procinfo.Record, dirs []authRDir, after func(t *testing.T) []authREntry) authROutcome {
	t.Helper()
	var out authROutcome
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		switch kind {
		case authRCancelled:
			cancel()
		case authRExpired:
			var cancelDeadline context.CancelFunc
			ctx, cancelDeadline = context.WithDeadline(ctx, time.Now().Add(-time.Second))
			defer cancelDeadline()
		}
		if kind != authRHeldCancelled {
			watch := authRWatchStart(t, dirs)
			out.authRResult = authRRead(t, s, ctx, name)
			out.events, out.observed = watch.stop(t)
			out.ctxErr = ctx.Err()
			out.after = after(t)
			out.completed = true
			return
		}

		release, removed := holdRemover(t, s, held)
		done := make(chan authRResult, 1)
		started, joined := false, false
		defer func() {
			cancel()
			release()
			if started && !joined {
				<-done
			}
			out.holderErr = <-removed
		}()
		watch := authRWatchStart(t, dirs)
		started = true
		go func() {
			var res authRResult
			defer func() {
				if p := recover(); p != nil {
					res = authRResult{err: fmt.Errorf("Store.ReadAuthoritativeContext panicked: %v", p)}
				}
				done <- res
			}()
			res.record, res.err = s.ReadAuthoritativeContext(ctx, name)
		}()
		synctest.Wait()
		select {
		case out.authRResult = <-done:
			out.early, joined = true, true
			cancel()
		default:
			cancel()
			limit := time.NewTimer(authRHeldLimit)
			defer limit.Stop()
			select {
			case out.authRResult = <-done:
				joined = true
			case <-limit.C:
				select {
				case out.authRResult = <-done:
					joined = true
				default:
					out.stuck = true
				}
			}
		}
		out.events, out.observed = watch.stop(t)
		out.ctxErr = ctx.Err()
		out.after = after(t)
		out.completed = true
	})
	return out
}

// TestStoreReadAuthoritativeContext decides the store's non-repairing read: it returns the requested authoritative
// record exactly as stored, a historical one without a start token included, whatever stands at its decimal mirror;
// it changes neither the record nor the mirror, nor anything a link names, and where the system can show it, it does
// not even open the mirror; a missing record does not exist; bytes that are not a valid record fail and are never
// replaced by what the mirror says; a context that has ended, before the call or while the call waits for another
// holder of the store's lock, ends the call with its own error and no record; and no result is ever the mirror's
// repair error.
func TestStoreReadAuthoritativeContext(t *testing.T) {
	tests := map[string]struct {
		stored authRStored
		mirror authRMirror
		ctx    authRContext
		// guardian stores the record under authRGuardian, beside a different valid record with its current mirror under
		// workerName, and reads authRGuardian.
		guardian bool
		// tokenless stores a historical record without a start token.
		tokenless bool
		// name, when set, is the record name passed instead of the stored record's.
		name *string
		// wantErr, when set, is the error the result must match; wantFailure accepts any error.
		wantErr     error
		wantFailure bool
	}{
		// Catches the repairing read (Read itself, or Read with its repair error ignored): it writes the mirror.
		"success: a valid record with no decimal mirror is returned and the mirror stays absent": {
			stored: authRValid, mirror: authRNoMirror,
		},
		// Catches the repairing read, which rewrites a stale mirror; a read that applies publication's start token
		// requirement; and, where opens and writes are observed, a read that opens the mirror or rewrites it in place,
		// changes its mode, or replaces it with an equal file.
		"success: a historical record without a start token, with a stale decimal mirror, is returned and the mirror keeps its file, mode and bytes": {
			stored: authRValid, mirror: authRStaleMirror, tokenless: true,
		},
		// Catches a read that looks up the mirror and fails on an entry that is not a regular file (Read reports a
		// failed repair there), and one that replaces the link or writes through it.
		"success: a valid record whose decimal mirror is a symbolic link is returned and the link and its target stay as they were": {
			stored: authRValid, mirror: authRLinkMirror,
		},
		// Catches a read that validates the requested name and then reads another, fixed one.
		"success: the requested guardian record is returned, not the different shim record beside it, and no mirror is touched": {
			stored: authRValid, mirror: authRCurrentMirror, guardian: true,
		},
		// Catches a read that reports a missing record as anything but "does not exist".
		"error: a missing record with no decimal mirror does not exist": {
			stored: authRMissing, mirror: authRNoMirror, wantErr: fs.ErrNotExist,
		},
		// Catches a read that answers from the decimal mirror, or removes it, when the record is missing.
		"error: a missing record beside a decimal mirror does not exist and the mirror stays as it was": {
			stored: authRMissing, mirror: authRCurrentMirror, wantErr: fs.ErrNotExist,
		},
		// Catches a read that, when the record does not decode, returns a record built from the decimal mirror, or
		// repairs or removes the record.
		"error: record bytes that do not decode fail and do not fall back to the decimal mirror": {
			stored: authRUndecodable, mirror: authRCurrentMirror, wantFailure: true,
		},
		// Catches a read that decodes the record without validating it against the store's state root.
		"error: a decodable record of another state root fails validation and does not fall back to the decimal mirror": {
			stored: authROtherRoot, mirror: authRCurrentMirror, wantFailure: true,
		},
		// Catches a read that opens the record by a path that follows a symbolic link instead of refusing an entry that
		// is not a regular file.
		"error: a symbolic link at the record fails even though it names a valid record": {
			stored: authRLinkRecord, mirror: authRCurrentMirror, wantFailure: true,
		},
		// Catches a read that ignores its context; one that reads first and reports the ended context beside the record
		// it read; and, where opens are observed, one that reads the record before it reports the ended context.
		"error: a cancelled context ends the call with its error and no record": {
			stored: authRValid, mirror: authRCurrentMirror, ctx: authRCancelled, wantErr: context.Canceled,
		},
		// Catches a read that reports every ended context as cancelled instead of with the context's own error.
		"error: a context past its deadline ends the call with its error and no record": {
			stored: authRValid, mirror: authRCurrentMirror, ctx: authRExpired, wantErr: context.DeadlineExceeded,
		},
		// Catches a read that checks its context on entry and then reads without the store's lock, and one whose lock
		// wait does not end with its context.
		"error: a context cancelled while another holder keeps the store's lock ends the wait with its error and no record": {
			stored: authRValid, mirror: authRCurrentMirror, ctx: authRHeldCancelled, wantErr: context.Canceled,
		},
		// Catches a read that skips the store's name validation: the empty name would read the entry ".pid.json".
		"error: an empty record name is refused as invalid": {
			stored: authRValid, mirror: authRCurrentMirror, name: new(""), wantErr: fs.ErrInvalid,
		},
		// Catches a read that skips the store's name validation for a name that leaves the state root.
		"error: a record name with a parent component is refused as invalid": {
			stored: authRValid, mirror: authRCurrentMirror, name: new("../" + workerName), wantErr: fs.ErrInvalid,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			root := stateRoot(t)
			state := authROpenDir(t, root)
			outside := authROpenDir(t, stateRoot(t))
			// Link targets are relative to the state root, so that a link's payload stays short whatever the temporary
			// directory's path.
			toOutside, err := filepath.Rel(root, outside.path)
			if err != nil {
				t.Fatal(err)
			}

			recordName := workerName
			record := recordFor(root, workerSample(workerPID), roleWorker, workerPort)
			if tt.guardian {
				recordName = authRGuardian
				record = recordFor(root, supervisorSample(workerPID), roleSupervisor, workerPort)
			}
			if tt.tokenless {
				record.StartToken = ""
			}

			var watched []authRWatched
			watchCreated := func(dir authRDir, file, data string) {
				watched = append(watched, authRWatched{dir, file, len(data), dir.create(t, file, data)})
			}
			watchLink := func(file, targetName, targetData, anchorName string) {
				target := filepath.Join(toOutside, targetName)
				targetPin := outside.create(t, targetName, targetData)
				linkPin := state.link(t, file, target, outside, anchorName)
				watched = append(watched,
					authRWatched{state, file, len(target), linkPin},
					authRWatched{outside, targetName, len(targetData), targetPin},
				)
			}
			encode := func(r procinfo.Record) string {
				data, err := json.Marshal(r)
				if err != nil {
					t.Fatal(err)
				}
				return string(data)
			}

			recordFile := recordName + ".pid.json"
			switch tt.stored {
			case authRValid:
				watchCreated(state, recordFile, encode(record))
			case authROtherRoot:
				other := record
				other.StateRoot = "/elsewhere/state"
				watchCreated(state, recordFile, encode(other))
			case authRUndecodable:
				watchCreated(state, recordFile, authRUndecodableBytes)
			case authRLinkRecord:
				watchLink(recordFile, authRRecordTargetName, encode(record), authRRecordAnchorName)
			case authRMissing:
				watched = append(watched, authRWatched{state, recordFile, 0, nil})
			}

			mirrorFile := recordName + ".pid"
			switch tt.mirror {
			case authRNoMirror:
				watched = append(watched, authRWatched{state, mirrorFile, 0, nil})
			case authRCurrentMirror:
				watchCreated(state, mirrorFile, strconv.Itoa(record.PID))
			case authRStaleMirror:
				watchCreated(state, mirrorFile, authRStaleNumber)
			case authRLinkMirror:
				watchLink(mirrorFile, authRTargetName, authRStaleNumber, authRMirrorAnchorName)
			}

			if tt.guardian {
				decoy := recordFor(root, workerSample(decoyPID), roleWorker, workerPort)
				watchCreated(state, workerName+".pid.json", encode(decoy))
				watchCreated(state, workerName+".pid", strconv.Itoa(decoy.PID))
			}

			observeAll := func(t *testing.T) []authREntry {
				t.Helper()
				entries := make([]authREntry, len(watched))
				for i, w := range watched {
					entries[i] = w.dir.observe(t, w.name, w.size+1, w.own)
				}
				return entries
			}
			before := observeAll(t)

			readName := recordName
			if tt.name != nil {
				readName = *tt.name
			}

			out := authRCall(t, ownership.Store{Root: root}, readName, tt.ctx, record, []authRDir{state, outside}, observeAll)
			if !out.completed {
				t.Fatalf("the call's bubble stopped before the row could judge it; its failure is reported above")
			}

			switch {
			case tt.wantErr != nil:
				if !errors.Is(out.err, tt.wantErr) {
					t.Errorf("ReadAuthoritativeContext error = %v; want an error matching %v", out.err, tt.wantErr)
				}
			case tt.wantFailure:
				if out.err == nil {
					t.Errorf("ReadAuthoritativeContext error = nil; want a failure")
				}
			default:
				if out.err != nil {
					t.Errorf("ReadAuthoritativeContext error = %v; want nil", out.err)
				}
			}
			if errors.Is(out.err, procinfo.ErrMirrorRepair) {
				t.Errorf("ReadAuthoritativeContext error = %v; it matches procinfo.ErrMirrorRepair, which this read never returns", out.err)
			}
			if tt.ctx != authRLive && !errors.Is(out.err, out.ctxErr) {
				t.Errorf("ReadAuthoritativeContext error = %v; want an error matching the context's error %v", out.err, out.ctxErr)
			}
			if out.early {
				t.Errorf("ReadAuthoritativeContext returned while another holder kept the store's lock and before its context ended")
			}
			if out.stuck {
				t.Errorf("ReadAuthoritativeContext had not returned %v after its context was cancelled during its lock wait", authRHeldLimit)
			}
			if out.holderErr != nil {
				t.Errorf("the RemoveIf that held the store's lock: %v", out.holderErr)
			}
			want := procinfo.Record{}
			if tt.wantErr == nil && !tt.wantFailure {
				want = record
			}
			if diff := gocmp.Diff(want, out.record); diff != "" {
				t.Errorf("ReadAuthoritativeContext record (-want +got):\n%s", diff)
			}
			for i, w := range watched {
				if diff := gocmp.Diff(before[i], out.after[i]); diff != "" {
					t.Errorf("%s in %s changed during the call (-before +after):\n%s", w.name, w.dir.path, diff)
				}
			}

			if !out.observed {
				t.Logf("on %s the call's opens, reads and writes are not observed: whether it opened the mirror, rewrote an entry in place with equal bytes, or read the record under an ended context is not decided here", runtime.GOOS)
			}
			// The one fixture entry the call may open is the requested record, read without change, and only with a
			// valid name and a live context. Entries the fixture did not create, such as the store's own lock file, are
			// not judged.
			readable := ""
			if readName == recordName && tt.ctx == authRLive {
				readable = recordFile
			}
			owned, targets := map[string]bool{}, map[string]bool{}
			for _, w := range watched {
				switch w.dir {
				case state:
					owned[w.name] = true
				case outside:
					targets[w.name] = true
				}
			}
			for _, e := range out.events {
				switch {
				case e.overflow:
					t.Errorf("events of the call were lost; its observation is inconclusive")
				case e.dir == outside.path:
					// Only the link targets the fixture made there are judged; the directory itself and other names are
					// not evidence that the call followed a link.
					if targets[e.name] {
						t.Errorf("the call touched the link target %s (%s) outside the state root", e.name, e.what)
					}
				case e.name == "" || !owned[e.name]:
				case e.name == readable && !e.changes:
				default:
					t.Errorf("the call touched %s (%s) in the state root, which it must leave alone", e.name, e.what)
				}
			}
		})
	}
}
