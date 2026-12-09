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

//go:build linux || darwin

package release

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"golang.org/x/sys/unix"
)

// fileID is the device and inode of a file.
type fileID struct{ dev, ino uint64 }

func idOf(st *unix.Stat_t) fileID {
	return fileID{dev: uint64(st.Dev), ino: st.Ino} //nolint:gosec,unconvert // A device number is compared, never computed with; its type differs by platform.
}

// stage is the caller's staging directory, held open from validation to return. Every lookup, creation, rename,
// unlink and sync inside it goes through this descriptor; the one pathname operation after validation is the
// final check that the path still names this directory before the path is returned.
//
// The directory is verified on this descriptor to be a directory owned by the effective user with mode exactly
// 0700, so only processes of that user can change its entries. Processes of the same user that create, replace
// or remove entries in it while a call runs are outside what this code guarantees: it relies on their
// cooperation, takes no lock and claims none. Inside that boundary it creates every file exclusively, checks
// each file's identity on its descriptor, and checks by lookup through this descriptor which inode a name holds
// before it renames or removes that name.
type stage struct {
	path  string
	dir   *os.File
	fd    int
	id    fileID
	guard func() error
}

// tempFile is a file this call created in the stage. f is its writable descriptor until it is closed; name is
// the stage entry that names it while that entry is this call's; guard is a read-only descriptor that keeps the
// inode from being freed, so that an identity match cannot be a reused inode number.
type tempFile struct {
	f     *os.File
	name  string
	id    fileID
	guard *os.File
}

// retryEINTR repeats call while it is interrupted by a signal.
func retryEINTR(call func() error) error {
	for {
		if err := call(); !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

// openStage opens an existing, clean absolute directory path whose final component is not a symbolic link, and
// requires the opened directory to be owned by the effective user with mode exactly 0700.
func openStage(path string) (*stage, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == string(filepath.Separator) {
		return nil, errInvalidStage
	}
	var fd int
	err := retryEINTR(func() (err error) {
		fd, err = unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		return err
	})
	if err != nil {
		return nil, errInvalidStage
	}
	var st unix.Stat_t
	if err := retryEINTR(func() error { return unix.Fstat(fd, &st) }); err != nil ||
		st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Uid != uint32(unix.Geteuid()) || st.Mode&0o7777 != 0o700 { //nolint:gosec // A user ID is never negative.
		_ = unix.Close(fd)
		return nil, errInvalidStage
	}
	return &stage{path: path, dir: os.NewFile(uintptr(fd), path), fd: fd, id: idOf(&st)}, nil
}

func openHeldStage(dir *os.File, guard func() error) (*stage, error) {
	if err := guard(); err != nil {
		return nil, err
	}
	var fd int
	err := retryEINTR(func() (err error) {
		fd, err = unix.FcntlInt(dir.Fd(), unix.F_DUPFD_CLOEXEC, 0)
		return err
	})
	runtime.KeepAlive(dir)
	if err != nil {
		return nil, err
	}
	var st unix.Stat_t
	if err := retryEINTR(func() error { return unix.Fstat(fd, &st) }); err != nil || st.Nlink == 0 ||
		st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Uid != uint32(unix.Geteuid()) || st.Mode&0o7777 != 0o700 { //nolint:gosec // A user ID is never negative.
		_ = unix.Close(fd)
		return nil, errInvalidStage
	}
	return &stage{path: dir.Name(), dir: os.NewFile(uintptr(fd), dir.Name()), fd: fd, id: idOf(&st), guard: guard}, nil
}

func (s *stage) close() { _ = s.dir.Close() }

func (s *stage) checkBinding() error {
	if s.guard != nil {
		return s.guard()
	}
	var st unix.Stat_t
	if err := retryEINTR(func() error { return unix.Lstat(s.path, &st) }); err != nil || idOf(&st) != s.id {
		return errStageChanged
	}
	return nil
}

// lstat reads the binding of name in the stage without following a link.
func (s *stage) lstat(name string, st *unix.Stat_t) error {
	return retryEINTR(func() error { return unix.Fstatat(s.fd, name, st, unix.AT_SYMLINK_NOFOLLOW) })
}

// checkAbsent requires that nothing, not even a dangling link, is named claude-code-proxy in the stage. Only
// "no such file" is absence.
func (s *stage) checkAbsent() error {
	var st unix.Stat_t
	err := s.lstat(proxyName, &st)
	switch {
	case err == nil:
		return errStagedExists
	case errors.Is(err, unix.ENOENT):
		return nil
	}
	return fmt.Errorf("inspect proxy staging directory: %w", err)
}

// createTemp creates a new private file in the stage under prefix and a random suffix. The creation itself asks
// for mode 0600, refuses an existing name and does not follow a link; the opened descriptor must be a regular
// file with one link that the effective user owns.
func (s *stage) createTemp(prefix string) (*tempFile, error) {
	for range 16 {
		if s.guard != nil {
			if err := s.guard(); err != nil {
				return nil, err
			}
		}
		name := prefix + hex.EncodeToString(randomBytes())
		var fd int
		err := retryEINTR(func() (err error) {
			fd, err = unix.Openat(s.fd, name, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
			return err
		})
		if errors.Is(err, unix.EEXIST) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("create staging file: %w", err)
		}
		t := &tempFile{f: os.NewFile(uintptr(fd), filepath.Join(s.path, name)), name: name}
		var st unix.Stat_t
		if err := retryEINTR(func() error { return unix.Fstat(fd, &st) }); err != nil {
			// Without an identity the name cannot be proven this call's, so it is left in place.
			t.name = ""
			_ = s.discard(t)
			return nil, fmt.Errorf("inspect staging file: %w", err)
		}
		t.id = idOf(&st)
		if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Nlink != 1 || st.Uid != uint32(unix.Geteuid()) { //nolint:gosec // A user ID is never negative.
			_ = s.discard(t)
			return nil, errStageChanged
		}
		return t, nil
	}
	return nil, errors.New("create staging file: no unused name")
}

func randomBytes() []byte {
	b := make([]byte, 12)
	_, _ = rand.Read(b) // crypto/rand.Read never returns an error.
	return b
}

// removeOwned unlinks name from the stage only when a lookup through the held descriptor shows it names the
// inode id. A name that is already gone is not an error; a name that refers to another inode is left alone and
// reported. The lookup and the unlink are two operations: a process that replaces the name between them is not a
// cooperating process, and that case is outside the guarantee.
func (s *stage) removeOwned(name string, id fileID) error {
	var st unix.Stat_t
	err := s.lstat(name, &st)
	switch {
	case errors.Is(err, unix.ENOENT):
		return nil
	case err != nil:
		return err
	case idOf(&st) != id:
		return errStageChanged
	}
	err = retryEINTR(func() error { return unix.Unlinkat(s.fd, name, 0) })
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	return err
}

// discard removes t's stage entry if it still names t's inode, then closes t's descriptors. The descriptors are
// closed last, so the inode stays allocated while its identity is compared. It is idempotent and accepts nil.
func (s *stage) discard(t *tempFile) error {
	if t == nil {
		return nil
	}
	var err error
	if t.name != "" {
		err = s.removeOwned(t.name, t.id)
		t.name = ""
	}
	for _, f := range []**os.File{&t.f, &t.guard} {
		if *f != nil {
			if cerr := (*f).Close(); err == nil {
				err = cerr
			}
			*f = nil
		}
	}
	return err
}

// publish makes the complete candidate the stage's claude-code-proxy. Through the descriptor it holds, it sets
// mode 0755 and syncs the file with its contents complete, opens a read-only guard of the same inode, and closes
// the writable descriptor. Immediately before the rename it looks the candidate's name up through the held
// directory, which must still be the guard's inode; it then moves the candidate to claude-code-proxy with a rename
// that never replaces an entry, and syncs the stage. After that sync, claude-code-proxy looked up through the held
// directory must be the guard's inode, a regular file with mode 0755 and one link, and the path must still name
// the held directory. A failure before the rename publishes nothing; a failure after it removes the published name
// only when a lookup shows the candidate's inode, and removes nothing it cannot identify. An ended parent is a
// failure at either point. All of this holds within the cooperative boundary described on stage.
func (s *stage) publish(ctx context.Context, t *tempFile, syncFile func(*os.File) error) (string, error) {
	if s.guard != nil {
		if err := s.guard(); err != nil {
			return "", err
		}
	}
	if err := t.f.Chmod(0o755); err != nil {
		return "", fmt.Errorf("set staged proxy mode: %w", err)
	}
	if err := syncFile(t.f); err != nil {
		return "", fmt.Errorf("sync staged proxy: %w", err)
	}
	var gfd int
	err := retryEINTR(func() (err error) {
		gfd, err = unix.Openat(s.fd, t.name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		return err
	})
	if err != nil {
		return "", fmt.Errorf("hold staged proxy: %w", err)
	}
	t.guard = os.NewFile(uintptr(gfd), t.f.Name())
	var st unix.Stat_t
	if err := retryEINTR(func() error { return unix.Fstat(gfd, &st) }); err != nil || idOf(&st) != t.id {
		return "", errStageChanged
	}
	err = t.f.Close()
	t.f = nil
	if err != nil {
		return "", fmt.Errorf("close staged proxy: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if s.guard != nil {
		if err := s.guard(); err != nil {
			return "", err
		}
	}
	if err := s.lstat(t.name, &st); err != nil || idOf(&st) != t.id {
		return "", errStageChanged
	}
	if err := retryEINTR(func() error { return renameNoReplace(s.fd, t.name, proxyName) }); err != nil {
		if errors.Is(err, unix.EEXIST) {
			return "", errStagedExists
		}
		return "", fmt.Errorf("publish staged proxy: %w", err)
	}
	// The candidate's entry is now claude-code-proxy; from here a rollback removes that name, and only while it
	// is still the candidate's inode, which the guard keeps allocated.
	t.name = ""
	if err := s.lstat(proxyName, &st); err != nil || idOf(&st) != t.id {
		return "", errStageChanged
	}
	rollback := func(cause error) (string, error) {
		_ = s.removeOwned(proxyName, t.id)
		return "", cause
	}
	if s.guard != nil {
		if err := s.guard(); err != nil {
			return rollback(err)
		}
	}
	if err := syncFile(s.dir); err != nil {
		return rollback(fmt.Errorf("sync proxy staging directory: %w", err))
	}
	if err := ctx.Err(); err != nil {
		return rollback(err)
	}
	// The published name must still be the candidate's inode, complete and executable, before success is returned.
	if err := s.lstat(proxyName, &st); err != nil || idOf(&st) != t.id {
		return "", errStageChanged
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&0o7777 != 0o755 || st.Nlink != 1 {
		return rollback(errStageChanged)
	}
	// The returned path must still lead to the directory that received the executable.
	if err := s.checkBinding(); err != nil {
		return rollback(err)
	}
	return filepath.Join(s.path, proxyName), nil
}
