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

package workerproc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
)

const (
	// birthsDirName is the birth directory's name in the state root.
	birthsDirName = "worker-births"
	// birthsLockName is the lock file's name in the birth directory.
	birthsLockName = "births.lock"
	// birthsLockRetry is the pause between two attempts on a lock another holder has. A holder keeps the lock for the
	// file operations of one call, which for Read means every entry of the directory, so a short pause keeps a waiting
	// call prompt without spinning.
	birthsLockRetry = 5 * time.Millisecond
)

// Births stores the worker birth records of one state root in its worker-births directory.
//
// The record of a birth b is named after b.PID in decimal, a hyphen, the lowercase hexadecimal SHA-256 of b.StartToken
// and ".json", and holds exactly the encoding of b. Every method holds an exclusive advisory lock on the directory's
// births.lock file for its file operations. The directory must be owned by the effective user and grant no group or
// other permission; a directory that is not is refused, never repaired. On systems without Unix file operations,
// and on AIX and Solaris, whose standard library has no flock, every method returns an error matching
// errors.ErrUnsupported once it has checked Root and the context.
type Births struct {
	// Root is the clean absolute state root.
	Root string
}

// Stored is one entry of the birth directory as Read found it.
type Stored struct {
	// Name is the entry's name in the directory.
	Name string
	// Birth is the decoded record; it is meaningful only when Err is nil.
	Birth Birth
	// Err says why the entry is not a usable birth record, or is nil.
	Err error
}

// Record writes b as a new birth record, creating the private birth directory when it is missing, and reports whether this call committed the record's name.
//
// An existing entry of the record's name is left unchanged and gives an error matching fs.ErrExist with published
// false. published is true when the name was linked, also when a later cleanup, a release of the lock or a close of a
// directory failed; the caller keeps b for Retire exactly when published is true.
func (s Births) Record(ctx context.Context, b Birth) (published bool, err error) {
	if err := s.begin(ctx); err != nil {
		return false, err
	}
	data, err := encodeBirth(b, s.Root)
	if err != nil {
		return false, err
	}
	err = s.locked(ctx, true, true, func(dir *atomicfile.Dir) error {
		// CreateExclusive refuses an existing entry of the name, stages the record in a sibling whose name it draws
		// at random, and links it to the final name; once the link is made it reports nothing but a failed removal
		// of the sibling.
		err := dir.CreateExclusive(recordName(b), data, 0o600)
		sce, cleanup := errors.AsType[*atomicfile.StageCleanupError](err)
		published = err == nil || cleanup && sce.Published
		return err
	})
	return published, err
}

// Retire removes b's record only while it holds exactly b's encoding, and reports whether it removed it.
//
// A missing record, a record with other bytes and an entry that is not a regular file are left as they are. No other
// entry is ever touched.
func (s Births) Retire(ctx context.Context, b Birth) (bool, error) {
	if err := s.begin(ctx); err != nil {
		return false, err
	}
	data, err := encodeBirth(b, s.Root)
	if err != nil {
		return false, err
	}
	removed := false
	err = s.locked(ctx, false, true, func(dir *atomicfile.Dir) error {
		name := recordName(b)
		same, err := holdsExactly(dir, name, data)
		if err != nil || !same {
			return err
		}
		if err := dir.Remove(name); err != nil {
			return err
		}
		removed = true
		return nil
	})
	return removed, err
}

// Read returns every entry of the birth directory, each with its decoded birth or the reason it is not usable.
//
// The entries come in ascending byte order of their names, without the lock file. A missing directory gives no
// entries and no error.
func (s Births) Read(ctx context.Context) ([]Stored, error) {
	if err := s.begin(ctx); err != nil {
		return nil, err
	}
	var entries []Stored
	err := s.locked(ctx, false, true, func(dir *atomicfile.Dir) error {
		names, err := dir.Names()
		if err != nil {
			// A listing that failed while the context ended reports both, so that a caller can match either.
			return errors.Join(err, ctx.Err())
		}
		slices.Sort(names)
		for _, name := range names {
			if name == birthsLockName {
				continue
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			b, err := s.judge(dir, name)
			entries = append(entries, Stored{Name: name, Birth: b, Err: err})
		}
		// A context that ended during the listing or the last entry ends the whole Read, as one that ended earlier does.
		return ctx.Err()
	})
	if err != nil {
		return nil, err
	}
	return entries, nil
}

// Signal calls send once while it holds the birth directory's exclusion, taken without waiting, and b's record still holds exactly b's encoding, and reports whether it called send.
//
// A lock held by another holder, or a record that is missing or changed, gives attempted false and send is not
// called. After an attempted send, err is send's error joined with any failure to release the lock or close a
// directory. The lock is released on every return, and a panic of send propagates after the release. send must
// neither wait nor call a method of Births: the exclusion is not reentrant.
func (s Births) Signal(ctx context.Context, b Birth, send func() error) (attempted bool, err error) {
	if err := s.begin(ctx); err != nil {
		return false, err
	}
	data, err := encodeBirth(b, s.Root)
	if err != nil {
		return false, err
	}
	if send == nil {
		return false, fmt.Errorf("%w: nil send for the birth of worker %d", fs.ErrInvalid, b.PID)
	}
	// A lock another holder has runs nothing: attempted stays false.
	err = s.locked(ctx, false, false, func(dir *atomicfile.Dir) error {
		same, err := holdsExactly(dir, recordName(b), data)
		if err != nil || !same {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		attempted = true
		return send()
	})
	return attempted, err
}

// begin refuses a Root that is not a clean absolute path with an error matching fs.ErrInvalid, then an ended ctx with
// its error, then, on a system without the store's file operations, every call with errors.ErrUnsupported.
func (s Births) begin(ctx context.Context) error {
	if !validPath(s.Root) {
		return fmt.Errorf("%w: birth store root %q is not a clean absolute path", fs.ErrInvalid, s.Root)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !birthsSupported {
		return fmt.Errorf("worker birth store: %w", errors.ErrUnsupported)
	}
	return nil
}

// locked opens the existing Root, opens its birth directory through it, making the directory with mode 0o700 when
// create is set and it is missing, refuses a directory that is not private, takes the exclusive lock of its lock file
// and runs op with the held directory while it holds the lock. Without create, a missing Root or birth directory
// (a dangling link at its name included) runs nothing and gives nil. With wait, a lock another holder has is tried
// again on a timer until ctx ends; without it, the lock is tried once and a lock another holder has runs nothing and
// gives nil. The lock is released and every descriptor closed when locked returns or op panics; a failure to release
// or close is joined into the result.
func (s Births) locked(ctx context.Context, create, wait bool, op func(dir *atomicfile.Dir) error) (err error) {
	var h birthsHold
	defer func() {
		if releaseErr := h.release(); releaseErr != nil {
			err = errors.Join(err, releaseErr)
		}
	}()
	path := filepath.Join(s.Root, birthsDirName)
	if h.root, err = atomicfile.OpenDir(s.Root); err != nil {
		if !create && errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	perm := fs.FileMode(0)
	if create {
		perm = 0o700
	}
	if h.dir, err = h.root.OpenChildDir(birthsDirName, create, perm); err != nil {
		if !create && errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	// Privacy is the owner and the POSIX mode of the directory actually held, judged before the lock file is made; an
	// extended ACL is not examined.
	info, err := h.dir.Stat()
	if err != nil {
		return err
	}
	if !ownedByEffectiveUser(info) || info.Mode().Perm()&0o077 != 0 {
		return &fs.PathError{Op: "open birth directory", Path: path, Err: fs.ErrPermission}
	}
	taken, err := h.lock(ctx, filepath.Join(path, birthsLockName), wait)
	if err != nil || !taken {
		return err
	}
	return op(h.dir)
}

// birthsHold is what one store call holds: the state root, its birth directory and the lock file, each nil until it
// is opened, and whether the lock is taken.
type birthsHold struct {
	root, dir *atomicfile.Dir
	lockFile  *os.File
	held      bool
}

// lock opens the lock file at path in the held birth directory, creating it with mode 0o600 when it is missing and
// never truncating it, refuses it unless fstat shows a regular file, and takes its exclusive lock, reporting whether
// it took it. Each call opens its own open file description, so two calls of one process exclude each other as two
// processes do. The lock is only ever tried without blocking. Without wait it is tried exactly once: a lock another
// holder has gives false and no error, and any other failure of the attempt, an interrupted one included, its error.
// With wait, a held lock or an interrupted attempt is tried again after a pause on a timer until the lock is taken or
// ctx ends, which gives ctx's error, and a lock taken after ctx ended is reported as ctx's error too.
func (h *birthsHold) lock(ctx context.Context, path string, wait bool) (bool, error) {
	f, err := h.dir.OpenFile(birthsLockName, os.O_RDWR|os.O_CREATE|lockOpenFlags, 0o600)
	if err != nil {
		return false, err
	}
	h.lockFile = f
	info, err := f.Stat()
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, fmt.Errorf("birth lock %s is not a regular file (mode %v)", path, info.Mode())
	}
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		held, err := tryLock(f)
		switch {
		case held:
			h.held = true
			// A waiting call reports a context that ended while it waited. Signal does not wait: it compares the record
			// first and checks its context immediately before send.
			if wait {
				return true, ctx.Err()
			}
			return true, nil
		case err != nil && (!wait || !interrupted(err)):
			return false, &fs.PathError{Op: "lock", Path: path, Err: err}
		case err == nil && !wait:
			return false, nil
		}
		if timer == nil {
			timer = time.NewTimer(birthsLockRetry)
		} else {
			timer.Reset(birthsLockRetry)
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-timer.C:
		}
	}
}

// release gives the lock up, then closes the lock file and the directories, and joins every failure. Unlocking
// before the close gives the lock up even while a forked child that has not yet executed shares the open file
// description. A close is never repeated: after a failed close the descriptor number may belong to another file.
func (h *birthsHold) release() error {
	var errs []error
	if h.held {
		errs = append(errs, unlock(h.lockFile))
	}
	if h.lockFile != nil {
		errs = append(errs, h.lockFile.Close())
	}
	if h.dir != nil {
		errs = append(errs, h.dir.Close())
	}
	if h.root != nil {
		errs = append(errs, h.root.Close())
	}
	*h = birthsHold{}
	return errors.Join(errs...)
}

// recordName is the name of b's record in the birth directory: b.PID in decimal, a hyphen, the lowercase hexadecimal
// SHA-256 of b.StartToken and ".json".
func recordName(b Birth) string {
	sum := sha256.Sum256([]byte(b.StartToken))
	return strconv.Itoa(b.PID) + "-" + hex.EncodeToString(sum[:]) + ".json"
}

// readEntry opens the entry name of dir as a regular file, without following a link or blocking, and reads at most
// one byte more than the largest valid encoding, so that a longer entry is seen as such without being read whole.
// openErr is the error of the open, which alone tells a missing or nonregular entry; err is the error of the read or
// of the close.
func readEntry(dir *atomicfile.Dir, name string) (data []byte, openErr, err error) {
	f, openErr := dir.OpenRegular(name)
	if openErr != nil {
		return nil, openErr, nil
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	data, err = io.ReadAll(io.LimitReader(f, maxBirthEncoding+1))
	return data, nil, err
}

// holdsExactly reports whether dir lists an entry whose name is exactly name, byte for byte, and that entry is a
// regular file whose bytes are exactly data. It lists the whole directory because an open cannot tell the stored
// spelling of a name on a file system that folds case or Unicode normalization, where it opens the entry of another
// spelling under name; Read refuses that spelling, so no caller may act on it. An entry that is not listed, one that
// the open finds missing and one that is not a regular file give false and no error; any other failure to list, open,
// read or close gives its error.
func holdsExactly(dir *atomicfile.Dir, name string, data []byte) (bool, error) {
	names, err := dir.Names()
	if err != nil {
		return false, err
	}
	if !slices.Contains(names, name) {
		return false, nil
	}
	got, openErr, err := readEntry(dir, name)
	if openErr != nil {
		if _, nonregular := errors.AsType[*atomicfile.NonRegularError](openErr); nonregular || errors.Is(openErr, fs.ErrNotExist) {
			return false, nil
		}
		return false, openErr
	}
	if err != nil {
		return false, err
	}
	return bytes.Equal(got, data), nil
}

// judge decodes the entry name of the birth directory dir and returns its birth, or the first reason it is not a usable
// record: an error matching fs.ErrInvalid for an entry that is not a regular file, an entry longer than the largest
// valid encoding, one that is not exactly the encoding of a Birth, or one that is not under its record's name; an
// error matching ErrBirth for a birth that is not valid against s.Root; and the error of a failure to open or read it.
func (s Births) judge(dir *atomicfile.Dir, name string) (Birth, error) {
	data, openErr, err := readEntry(dir, name)
	if _, nonregular := errors.AsType[*atomicfile.NonRegularError](openErr); nonregular {
		return Birth{}, fmt.Errorf("%w: %w", fs.ErrInvalid, openErr)
	}
	if openErr != nil {
		return Birth{}, openErr
	}
	if err != nil {
		return Birth{}, err
	}
	if len(data) > maxBirthEncoding {
		return Birth{}, fmt.Errorf("%w: birth record %s is longer than %d bytes", fs.ErrInvalid, name, maxBirthEncoding)
	}
	var b Birth
	if err := json.Unmarshal(data, &b, json.RejectUnknownMembers(true)); err != nil {
		return Birth{}, fmt.Errorf("%w: birth record %s: %w", fs.ErrInvalid, name, err)
	}
	if again, err := json.Marshal(b); err != nil || !bytes.Equal(again, data) {
		return Birth{}, fmt.Errorf("%w: birth record %s is not the exact encoding of its birth", fs.ErrInvalid, name)
	}
	if _, err := encodeBirth(b, s.Root); err != nil {
		return Birth{}, err
	}
	if recordName(b) != name {
		return Birth{}, fmt.Errorf("%w: birth record %s is not under its own name %s", fs.ErrInvalid, name, recordName(b))
	}
	return b, nil
}
