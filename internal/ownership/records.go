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

package ownership

import (
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strconv"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/configanchor"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// recordLockName is the retained lock file in the state root that every Store operation of every process holds while
// it touches a record. It is never removed: its presence says nothing about whether it is held.
const recordLockName = "process-records.lock"

// errNoStartToken refuses a publication that could never be matched against a live process.
var errNoStartToken = errors.New("a process record without a start token cannot be published")

// errRecordsBusy means another operation held the record lock when an operation that must not wait tried to take it.
var errRecordsBusy = errors.New("the ownership records were busy")

// errLockWait means the wait for the record lock ended with its context before the lock was free; nothing was read or
// changed.
var errLockWait = errors.New("the wait for the record lock ended before the lock was free")

// lockWaitEnded is the error of a lock wait that ctx ended: it matches errLockWait and ctx's error.
func lockWaitEnded(ctx context.Context) error { return fmt.Errorf("%w: %w", errLockWait, ctx.Err()) }

// Store publishes, reads and conditionally removes the process records of one state root. Its operations exclude
// one another across processes, not only within one.
//
// Every operation opens the state root once and does everything through that one directory: it takes the lock, reads
// and writes the record and its decimal mirror, and unlinks them. A state root renamed or replaced while an operation
// runs therefore cannot make it compare one directory's record and remove another's. The exclusion is an advisory
// lock on a retained regular file in the state root, taken on a fresh open file description for every operation, so
// that two operations exclude each other within one process as well as between the supervisor that publishes and a
// command that reads or removes. It is held only for the file operations themselves, never while waiting for a
// process or a network answer, and the kernel releases it when its holder dies. An operation waits for another
// holder on a timer, never in a blocking system call.
//
// ReadAuthoritativeReadOnly is the one operation outside the exclusion: it opens the state root once as well, but
// takes no lock and writes nothing, and it re-checks what it read instead.
type Store struct {
	// Root is the clean absolute state root.
	Root string
	// AdmitMutation, when set, authorizes each imminent filesystem mutation of an operation on that operation's context;
	// nil preserves the ordinary behaviour.
	AdmitMutation MutationAdmission
	// beforeRemove, when the package's own tests set it on their store, runs inside RemoveIf after the stored record
	// has matched the expected one and before anything is unlinked, while the store's exclusion is held.
	beforeRemove func()
	// fault, when the package's own tests set it on their store, is called at every step of a Store operation that
	// storeStep names, with that step and the name in the state root of the entry it concerns: the authoritative record
	// (such as "worker.pid.json"), its decimal mirror (such as "worker.pid") or, at the release, the record lock. It
	// is nil otherwise, and then nothing differs. At a lookup or a write it is called before the step; an error it
	// returns is that step's error, and the step does not happen. At a release it is called after the release; an
	// error it returns is joined to the operation's error as an error of that release.
	fault  func(step storeStep, name string) error
	anchor *configanchor.Anchor
}

// WithConfigAnchor scopes migration's record exclusion to the held state directory.
func (s Store) WithConfigAnchor(anchor *configanchor.Anchor) Store {
	s.anchor = anchor
	return s
}

// MutationAdmission authorizes one imminent filesystem mutation on its action context and returns its release.
type MutationAdmission func(ctx context.Context) (release func(), err error)

// storeStep is a step of a Store operation that the package's own tests observe or fail through Store.fault.
type storeStep int

const (
	// storeLookup is a lookup of a record entry: finding out whether the entry exists, whether it is a regular file and
	// what it holds. Every lookup of the authoritative record or of its mirror is one, also one that finds the entry
	// missing; how many lookups an operation makes is not fixed.
	storeLookup storeStep = iota + 1
	// storeWrite is the replacement of a record entry, the authoritative record or its mirror.
	storeWrite
	// storeRelease is the release of the store's exclusion, after the lock was given up.
	storeRelease
)

// Publish replaces the record name with r. A record without a start token is refused and nothing is written.
func (s Store) Publish(name string, r procinfo.Record) error {
	_, err := s.PublishContext(context.Background(), name, r)
	return err
}

// PublishContext is Publish with a lock wait that ends with ctx; published reports whether the authoritative record was replaced.
func (s Store) PublishContext(ctx context.Context, name string, r procinfo.Record) (published bool, err error) {
	data, err := s.encode(name, r)
	if err != nil {
		return false, err
	}
	err = s.locked(ctx, true, func(dir *atomicfile.Dir) error {
		// The authoritative record first, then its mirror, each refusing to replace anything but a regular file.
		if err := s.replaceEntry(ctx, dir, name+".pid.json", data); err != nil {
			return err
		}
		// The record is committed: published stays true whatever fails after this point, the mirror, the release of
		// the lock or the close of the directory, and that failure is returned beside it.
		published = true
		if err := s.replaceEntry(ctx, dir, name+".pid", []byte(strconv.Itoa(r.PID))); err != nil {
			return fmt.Errorf("%w: %w", procinfo.ErrMirrorPublish, err)
		}
		return nil
	})
	return published, err
}

// encode refuses, before any file is opened, what a publication of r as the record name must not write: an invalid
// root or name, a record without a start token, an invalid record, or one that cannot be encoded. It returns the
// record's encoding otherwise.
func (s Store) encode(name string, r procinfo.Record) ([]byte, error) {
	if err := s.validate(name); err != nil {
		return nil, err
	}
	if r.StartToken == "" {
		return nil, errNoStartToken
	}
	if err := r.Validate(s.Root); err != nil {
		return nil, err
	}
	// Encode the typed record directly, as procinfo.WriteRecord does: a JavaScript number cannot hold every inode.
	return json.Marshal(r)
}

// Read returns the record name and repairs a stale or missing decimal mirror; a missing record is an error matching
// fs.ErrNotExist. The mirror is repaired under the store's exclusion, so a repair never overwrites the mirror of a
// publication that came after the record it read. A record that is valid but whose mirror could not be repaired is
// returned with an error matching procinfo.ErrMirrorRepair.
func (s Store) Read(name string) (procinfo.Record, error) {
	return s.read(context.Background(), name)
}

// ReadContext is Read with a lock wait that ends with ctx.
func (s Store) ReadContext(ctx context.Context, name string) (procinfo.Record, error) {
	return s.read(ctx, name)
}

// read is Read with a lock wait that ends with ctx.
func (s Store) read(ctx context.Context, name string) (procinfo.Record, error) {
	if err := s.validate(name); err != nil {
		return procinfo.Record{}, err
	}
	var r procinfo.Record
	err := s.locked(ctx, true, func(dir *atomicfile.Dir) error {
		var err error
		if r, err = s.readEntry(dir, name); err != nil {
			r = procinfo.Record{}
			return err
		}
		return s.repairMirror(ctx, dir, name, r.PID)
	})
	return r, err
}

// repairMirror makes the decimal mirror of the record name in dir hold pid, writing it only when it holds anything
// else or is missing. A failure is an error matching procinfo.ErrMirrorRepair. The caller holds the exclusion
// through dir; a write is admitted on ctx, the operation's context.
func (s Store) repairMirror(ctx context.Context, dir *atomicfile.Dir, name string, pid int) error {
	want := []byte(strconv.Itoa(pid))
	old, err := s.lookup(dir, name+".pid")
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("%w: %w", procinfo.ErrMirrorRepair, err)
	}
	if string(old) != string(want) {
		if err := s.write(ctx, dir, name+".pid", want); err != nil {
			return fmt.Errorf("%w: %w", procinfo.ErrMirrorRepair, err)
		}
	}
	return nil
}

// RemoveIf removes the record name only while it names the expected process number, generation and start token,
// and reports whether it removed it. The comparison and the unlink are one operation under the store's exclusion and
// in the same directory, so a record published after the comparison is never the one removed.
func (s Store) RemoveIf(name string, expected procinfo.Record) (bool, error) {
	return s.removeIf(context.Background(), name, expected, sameRecord)
}

// RemoveIfContext is RemoveIf with a lock wait that ends with ctx.
func (s Store) RemoveIfContext(ctx context.Context, name string, expected procinfo.Record) (removed bool, err error) {
	return s.removeIf(ctx, name, expected, sameRecord)
}

// RemoveExactContext is RemoveIfContext that removes the record only while, under the exclusion taken for the
// removal, the stored record equals expected in every field, not only in process number, generation and start token.
func (s Store) RemoveExactContext(ctx context.Context, name string, expected procinfo.Record) (removed bool, err error) {
	return s.removeIf(ctx, name, expected, func(stored, expected procinfo.Record) bool { return stored == expected })
}

// ErrRepair reports that a missing, differing, or readable but invalid record was established and its replacement could not be written.
var ErrRepair = errors.New("model-gateway: a required repair of a process record could not be written")

// Reconcile replaces the record name with r unless it already equals r, and reports whether it replaced the authoritative record.
func (s Store) Reconcile(ctx context.Context, name string, r procinfo.Record) (wrote bool, err error) {
	data, err := s.encode(name, r)
	if err != nil {
		return false, err
	}
	file := name + ".pid.json"
	err = s.locked(ctx, true, func(dir *atomicfile.Dir) error {
		// One lookup decides. Only a record confirmed missing, or bytes read from a regular file, are judged against r;
		// a failure to read the entry, or an entry that is not a regular file, leaves it as it is.
		stored, err := s.lookup(dir, file)
		switch {
		case errors.Is(err, fs.ErrNotExist):
		case err != nil:
			return err
		default:
			var current procinfo.Record
			if json.Unmarshal(stored, &current) == nil && current.Validate(s.Root) == nil && current == r {
				return s.repairMirror(ctx, dir, name, r.PID)
			}
		}
		// A missing record, a valid one that differs from r, or bytes that do not make a valid record must be replaced
		// with r. The lookup above already refused anything but a regular file under this exclusion, so the write
		// follows it directly; its failure is the one failure that leaves a required repair undone.
		if err := s.write(ctx, dir, file, data); err != nil {
			return fmt.Errorf("%w: %w", ErrRepair, err)
		}
		// The record is committed: wrote stays true whatever fails after this point, and that failure is returned
		// beside it, never as ErrRepair.
		wrote = true
		if err := s.replaceEntry(ctx, dir, name+".pid", []byte(strconv.Itoa(r.PID))); err != nil {
			return fmt.Errorf("%w: %w", procinfo.ErrMirrorPublish, err)
		}
		return nil
	})
	return wrote, err
}

// removeIf is RemoveIf with a lock wait that ends with ctx, removing the record only while same reports the stored
// record to be the expected one; the comparison is made under the store's exclusion, after the lock was taken. Each
// unlink, the authoritative record's and then its mirror's, is admitted on its own: a refused unlink of the mirror
// after the authoritative record was removed still reports the record removed.
func (s Store) removeIf(ctx context.Context, name string, expected procinfo.Record, same func(stored, expected procinfo.Record) bool) (bool, error) {
	if err := s.validate(name); err != nil {
		return false, err
	}
	removed := false
	err := s.locked(ctx, true, func(dir *atomicfile.Dir) error {
		current, err := s.readEntry(dir, name)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return nil
		case err != nil:
			return err
		case !same(current, expected):
			return nil
		}
		if s.beforeRemove != nil {
			s.beforeRemove()
		}
		// The authoritative record goes first: a mirror left behind by a failure below names nothing on its own.
		if err := s.remove(ctx, dir, name+".pid.json"); err != nil {
			return err
		}
		removed = true
		if err := s.remove(ctx, dir, name+".pid"); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("record %s removed but its process ID mirror was not: %w", name, err)
		}
		return nil
	})
	return removed, err
}

// load reads the record name under the store's exclusion, waiting for it no longer than ctx. A mirror that could not
// be repaired does not make the authoritative record unusable.
func (s Store) load(ctx context.Context, name string) (procinfo.Record, error) {
	r, err := s.read(ctx, name)
	if errors.Is(err, procinfo.ErrMirrorRepair) {
		err = nil
	}
	return r, err
}

// stillStored reports whether the record name in dir is still exactly r, reading only the authoritative file and
// never repairing the mirror. The caller holds the exclusion through dir. r was validated when it was first read, so
// bytes that decode to an equal record are valid too; anything else, a missing record included, is not r.
func stillStored(dir *atomicfile.Dir, name string, r procinfo.Record) bool {
	data, err := readEntry(dir, name+".pid.json")
	if err != nil {
		return false
	}
	var current procinfo.Record
	return json.Unmarshal(data, &current) == nil && current == r
}

// readEntry decodes and validates the authoritative record name in dir.
func (s Store) readEntry(dir *atomicfile.Dir, name string) (procinfo.Record, error) {
	data, err := s.lookup(dir, name+".pid.json")
	if err != nil {
		return procinfo.Record{}, err
	}
	return s.decode(data)
}

// decode decodes the bytes of an authoritative record and validates the record against the store's root.
func (s Store) decode(data []byte) (procinfo.Record, error) {
	var r procinfo.Record
	if err := json.Unmarshal(data, &r); err != nil {
		return procinfo.Record{}, err
	}
	if err := r.Validate(s.Root); err != nil {
		return procinfo.Record{}, err
	}
	return r, nil
}

// readEntry reads one record file, refusing a symbolic link or special file the way procinfo's record reader does.
func readEntry(dir *atomicfile.Dir, name string) ([]byte, error) {
	data, err := dir.ReadFile(name)
	if _, ok := errors.AsType[*atomicfile.NonRegularError](err); ok {
		return nil, fmt.Errorf("%w: %w", procinfo.ErrRecordEntry, err)
	}
	return data, err
}

// replaceEntry replaces one record file atomically. A symbolic link or special file in its place is refused rather
// than replaced, as procinfo's record writer refuses it. Only the write is admitted on ctx, not the lookup before it.
func (s Store) replaceEntry(ctx context.Context, dir *atomicfile.Dir, name string, data []byte) error {
	if _, err := s.lookup(dir, name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return s.write(ctx, dir, name, data)
}

// lookup is readEntry of the entry name in dir, reported to the fault hook first.
func (s Store) lookup(dir *atomicfile.Dir, name string) ([]byte, error) {
	if err := s.step(storeLookup, name); err != nil {
		return nil, err
	}
	return readEntry(dir, name)
}

// write replaces the entry name in dir with data atomically, reported to the fault hook first and then admitted on
// ctx immediately around the replacement; a refused admission is the write's error and nothing is replaced.
func (s Store) write(ctx context.Context, dir *atomicfile.Dir, name string, data []byte) error {
	if err := s.step(storeWrite, name); err != nil {
		return err
	}
	release, err := s.admit(ctx)
	if err != nil {
		return err
	}
	defer release()
	return dir.WriteFile(name, data, 0o600)
}

// remove unlinks the entry name in dir, admitted on ctx immediately around the unlink; a refused admission is the
// unlink's error and nothing is removed.
func (s Store) remove(ctx context.Context, dir *atomicfile.Dir, name string) error {
	release, err := s.admit(ctx)
	if err != nil {
		return err
	}
	defer release()
	return dir.Remove(name)
}

// admit authorizes one imminent mutation on ctx through AdmitMutation and returns its release; without AdmitMutation
// every mutation is authorized and the release does nothing.
func (s Store) admit(ctx context.Context) (func(), error) {
	if s.anchor != nil {
		if err := s.anchor.Check(); err != nil {
			return nil, err
		}
	}
	if s.AdmitMutation == nil {
		return func() {}, nil
	}
	return s.AdmitMutation(ctx)
}

// step reports the step at the entry name to the fault hook of the package's tests and returns its error; without a
// hook it does nothing.
func (s Store) step(step storeStep, name string) error {
	if s.fault == nil {
		return nil
	}
	return s.fault(step, name)
}

// sameRecord reports whether two records name the same publication: the same process number, generation and start
// token. No other field decides.
func sameRecord(a, b procinfo.Record) bool {
	return a.PID == b.PID && a.Generation == b.Generation && a.StartToken == b.StartToken
}

// validate refuses a root or record name that the store must not resolve, before any file is opened.
func (s Store) validate(name string) error {
	if !filepath.IsAbs(s.Root) || filepath.Clean(s.Root) != s.Root {
		return procinfo.ErrStateRoot
	}
	if name == "" || name == "." || !filepath.IsLocal(name) || filepath.Base(name) != name {
		return fs.ErrInvalid
	}
	return nil
}

// locked opens the state root once and runs op on that directory while holding the store's exclusion, taken through
// the same directory. With wait, it waits for another holder until ctx ends; without, it fails at once with
// errRecordsBusy. The release is deferred as soon as the lock is held, so an op that panics or exits its goroutine
// still gives the lock up. op must not call another Store operation: the exclusion is not reentrant, and a second
// acquisition in the same process waits for the first.
func (s Store) locked(ctx context.Context, wait bool, op func(dir *atomicfile.Dir) error) (err error) {
	// A context that has already ended wins before the state root is opened, so a root that is missing or cannot be
	// opened does not hide it; lockRecords checks the context again during the acquisition.
	if ctx.Err() != nil {
		return lockWaitEnded(ctx)
	}
	var dir *atomicfile.Dir
	if s.anchor == nil {
		dir, err = atomicfile.OpenDir(s.Root)
	} else {
		if s.Root != s.anchor.GatewayPath() {
			return procinfo.ErrStateRoot
		}
		if err := s.anchor.Check(); err != nil {
			return err
		}
		if s.anchor.Gateway() == nil {
			return fs.ErrNotExist
		}
		dir, err = atomicfile.DupDir(s.anchor.Gateway())
	}
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, dir.Close()) }()
	admit := s.AdmitMutation
	if s.anchor != nil {
		admit = s.admit
	}
	release, err := lockRecords(ctx, dir, s.Root, wait, admit)
	if err != nil {
		return err
	}
	// The release runs only once op has returned, so every lookup, write and unlink op made has ended before the lock
	// is given up. The fault hook hears of the release after the lock was really given up.
	defer func() {
		released := release()
		reported := s.step(storeRelease, recordLockName)
		err = errors.Join(err, released, reported)
	}()
	if s.anchor != nil {
		if err := s.anchor.Check(); err != nil {
			return err
		}
		opErr := op(dir)
		return errors.Join(opErr, s.anchor.Check())
	}
	return op(dir)
}
