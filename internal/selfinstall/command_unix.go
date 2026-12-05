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

package selfinstall

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
)

type homeLock struct {
	file        *os.File
	home        string
	gatewayHome string
	id          identity
	released    atomic.Bool
}

// readBoundedRegular opens path without following a final symlink or blocking on a FIFO, verifies it is a regular
// file, and reads at most limit bytes. ENOENT returns found=false and a nil error.
func readBoundedRegular(path string, limit int64) (data []byte, found bool, err error) {
	fd, err := retryEINTR(func() (int, error) {
		return unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	})
	if errors.Is(err, unix.ENOENT) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, &fs.PathError{Op: "open", Path: path, Err: err}
	}
	var st unix.Stat_t
	if _, err := retryEINTR(func() (int, error) { return 0, unix.Fstat(fd, &st) }); err != nil {
		return nil, false, errors.Join(&fs.PathError{Op: "stat", Path: path, Err: err}, unix.Close(fd))
	}
	if fileType(&st) != unix.S_IFREG {
		return nil, false, errors.Join(&fs.PathError{Op: "open", Path: path, Err: fmt.Errorf("not a regular file (mode %#o)", st.Mode)}, unix.Close(fd))
	}
	if err := unix.SetNonblock(fd, false); err != nil {
		return nil, false, errors.Join(&fs.PathError{Op: "fcntl", Path: path, Err: err}, unix.Close(fd))
	}
	file := os.NewFile(uintptr(fd), path)
	defer func() { _ = file.Close() }()

	if st.Size > limit {
		return nil, false, &fs.PathError{Op: "read", Path: path, Err: fmt.Errorf("file exceeds %d bytes", limit)}
	}
	data, err = io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return nil, false, &fs.PathError{Op: "read", Path: path, Err: err}
	}
	if int64(len(data)) > limit {
		return nil, false, &fs.PathError{Op: "read", Path: path, Err: fmt.Errorf("file exceeds %d bytes", limit)}
	}
	return data, true, nil
}

// acquireHomeLock opens the existing user home directory without following a symlink, verifies ownership and
// permissions, and acquires a nonblocking exclusive flock on it.
func acquireHomeLock(home, gatewayHome string) (*homeLock, error) {
	lockFail := func(op string, err error) (*homeLock, error) {
		return nil, &prefixedPathError{prefix: diagLockPrefix, err: &fs.PathError{Op: op, Path: home, Err: err}}
	}
	if !filepath.IsAbs(home) || filepath.Clean(home) != home {
		return lockFail("lock", errors.New("home directory is not a clean absolute path"))
	}
	fd, err := retryEINTR(func() (int, error) {
		return unix.Open(home, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	})
	if err != nil {
		return lockFail("open", err)
	}
	if err := unix.SetNonblock(fd, false); err != nil {
		_ = unix.Close(fd)
		return lockFail("fcntl", err)
	}
	file := os.NewFile(uintptr(fd), home)
	st, err := fstatFile(file)
	if err == nil {
		err = checkOwned(&st, home, "home directory", unix.S_IFDIR)
	}
	if err == nil && st.Nlink == 0 {
		err = errors.New("home directory is unlinked")
	}
	if err != nil {
		_ = file.Close()
		return lockFail("verify", err)
	}
	_, err = retryEINTR(func() (int, error) { return 0, unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB) })
	if err != nil {
		_ = file.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, &prefixedPathError{prefix: diagBusyPrefix, err: &fs.PathError{Op: "lock", Path: home, Err: err}}
		}
		return lockFail("lock", err)
	}
	return &homeLock{
		file:        file,
		home:        home,
		gatewayHome: gatewayHome,
		id:          identityOf(&st),
	}, nil
}

// releaseHomeLock marks the lock released, unlocks the flock on the descriptor that took it and then closes that
// descriptor. A child forked while the lock was held shares the descriptor's open file description, and closing
// alone would leave the flock held until every reference to that description is closed: the child drops its copy
// only when it closes it or, the descriptor being close-on-exec, when it executes. The explicit unlock frees the
// flock at once. A failed unlock is returned with its cause, because the lock may then still be held.
func releaseHomeLock(lock *homeLock) error {
	if lock == nil {
		return nil
	}
	lock.released.Store(true)
	if lock.file == nil {
		return nil
	}
	var unlockErr error
	if _, err := retryEINTR(func() (int, error) { return 0, unix.Flock(int(lock.file.Fd()), unix.LOCK_UN) }); err != nil {
		unlockErr = &prefixedPathError{prefix: diagReleasePrefix, err: &fs.PathError{Op: "unlock", Path: lock.home, Err: err}}
	}
	_ = lock.file.Close()
	return unlockErr
}

// revalidateHomeLock verifies that lock is still active, matches home and gatewayHome, and refers to the same
// live directory inode with trusted ownership and permissions.
func revalidateHomeLock(lock *homeLock, home, gatewayHome string) bool {
	if lock == nil || lock.released.Load() || lock.file == nil {
		return false
	}
	if lock.home != home || lock.gatewayHome != gatewayHome {
		return false
	}
	heldSt, err := fstatFile(lock.file)
	if err != nil || heldSt.Nlink == 0 || identityOf(&heldSt) != lock.id {
		return false
	}
	if checkOwned(&heldSt, home, "home directory", unix.S_IFDIR) != nil {
		return false
	}
	var diskSt unix.Stat_t
	_, err = retryEINTR(func() (int, error) { return 0, unix.Lstat(home, &diskSt) })
	if err != nil || identityOf(&diskSt) != lock.id {
		return false
	}
	return checkOwned(&diskSt, home, "home directory", unix.S_IFDIR) == nil
}

// publishImagesAt verifies or atomically writes each launcher image inside gatewayHome and syncs gatewayHome once
// when any file is written, while the home publication lock remains held.
func publishImagesAt(lock *homeLock, gatewayHome string, images []Image) error {
	if len(images) == 0 {
		return nil
	}
	dir, err := atomicfile.OpenDirCreate(gatewayHome, 0o700)
	if err != nil {
		if !revalidateHomeLock(lock, lock.home, lock.gatewayHome) {
			return errPublicationLockNotHeld
		}
		return publishFailure(images[0].Path, err)
	}
	defer func() { _ = dir.Close() }()

	dirInfo, err := dir.Stat()
	if err != nil {
		return publishFailure(images[0].Path, err)
	}
	dirStat, ok := dirInfo.Sys().(*syscall.Stat_t)
	if !ok || !dirInfo.IsDir() || dirStat.Uid != uint32(os.Geteuid()) || dirStat.Mode&0o022 != 0 {
		return publishFailure(images[0].Path, fs.ErrPermission)
	}

	var pending []Image
	for _, img := range images {
		if filepath.Dir(img.Path) != gatewayHome {
			return publishFailure(img.Path, errors.New("unexpected launcher directory"))
		}
		unchanged, err := commandLauncherMatches(dir, img.Path, filepath.Base(img.Path), img.Data, img.Mode)
		if err != nil {
			return publishFailure(img.Path, err)
		}
		if !unchanged {
			pending = append(pending, img)
		}
	}
	if !revalidateHomeLock(lock, lock.home, lock.gatewayHome) {
		return errPublicationLockNotHeld
	}
	if len(pending) == 0 {
		return nil
	}
	for _, img := range pending {
		if err := dir.WriteFile(filepath.Base(img.Path), img.Data, img.Mode); err != nil {
			return publishFailure(img.Path, err)
		}
	}
	if err := syncDirectory(gatewayHome, dirInfo); err != nil {
		return publishFailure(pending[len(pending)-1].Path, err)
	}
	return nil
}

// commandLauncherMatches reports whether base in dir is already an owned regular file with the exact mode and bytes.
func commandLauncherMatches(dir *atomicfile.Dir, target, base string, data []byte, mode fs.FileMode) (bool, error) {
	f, err := dir.OpenRegular(base)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return false, err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st.Uid != uint32(os.Geteuid()) {
		return false, fs.ErrPermission
	}
	if info.Mode() != mode || info.Size() != int64(len(data)) {
		return false, nil
	}
	existing, err := io.ReadAll(io.LimitReader(f, int64(len(data))+1))
	if err != nil {
		return false, err
	}
	if !bytes.Equal(existing, data) {
		return false, nil
	}
	var lstat unix.Stat_t
	_, err = retryEINTR(func() (int, error) { return 0, unix.Lstat(target, &lstat) })
	if err != nil {
		return false, nil
	}
	return uint64(lstat.Dev) == uint64(st.Dev) && lstat.Ino == st.Ino, nil
}

// syncDirectory fsyncs path after verifying it still names the directory described by wantInfo.
func syncDirectory(path string, wantInfo fs.FileInfo) error {
	fd, err := retryEINTR(func() (int, error) {
		return unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	})
	if err != nil {
		return &fs.PathError{Op: "open", Path: path, Err: err}
	}
	f := os.NewFile(uintptr(fd), path)
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(info, wantInfo) {
		return fmt.Errorf("%s changed during publication", path)
	}
	return f.Sync()
}
