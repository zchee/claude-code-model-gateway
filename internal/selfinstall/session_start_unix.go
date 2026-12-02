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
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
)

// publishBreadcrumbAt verifies or creates <home>/.claude/toolshed/registry without following symlinks, inspects any
// existing regular breadcrumb file, preserves future-schema breadcrumbs untouched, and otherwise writes img atomically.
func publishBreadcrumbAt(lock *homeLock, img Image) (written bool, reason string, err error) {
	if !revalidateHomeLock(lock, lock.home, lock.gatewayHome) {
		return false, "", errPublicationLockNotHeld
	}
	wantPath := filepath.Join(lock.home, ".claude", "toolshed", "registry", "model-gateway.json")
	if img.Path != wantPath {
		return false, "", &fs.PathError{Op: "publish", Path: img.Path, Err: errors.New("unexpected registry breadcrumb path")}
	}
	regFile, regSt, err := openRegistryDir(lock)
	if err != nil {
		return false, "", err
	}
	defer func() { _ = regFile.Close() }()

	base := filepath.Base(img.Path)
	existing, found, err := readExistingBreadcrumb(regFile, base, img.Path)
	if err != nil {
		return false, "", err
	}
	if found && FutureBreadcrumb(existing) {
		return false, breadcrumbFutureReason, nil
	}
	if !revalidateHomeLock(lock, lock.home, lock.gatewayHome) {
		return false, "", errPublicationLockNotHeld
	}

	regPath := filepath.Dir(img.Path)
	dir, err := atomicfile.OpenDir(regPath)
	if err != nil {
		return false, "", err
	}
	defer func() { _ = dir.Close() }()

	dirInfo, err := dir.Stat()
	if err != nil {
		return false, "", err
	}
	dirStat, ok := dirInfo.Sys().(*syscall.Stat_t)
	if !ok || uint64(dirStat.Dev) != uint64(regSt.Dev) || dirStat.Ino != regSt.Ino {
		return false, "", &fs.PathError{Op: "verify", Path: regPath, Err: errors.New("registry directory changed during publication")}
	}
	if err := dir.WriteFile(base, img.Data, img.Mode); err != nil {
		return false, "", err
	}
	if err := regFile.Sync(); err != nil {
		return false, "", &fs.PathError{Op: "sync", Path: regPath, Err: err}
	}
	return true, "", nil
}

// openRegistryDir walks from the locked home descriptor through .claude/toolshed/registry with O_NOFOLLOW at every step,
// creating missing directories as 0700 and verifying each is a real owned directory not writable by group or others.
func openRegistryDir(lock *homeLock) (*os.File, unix.Stat_t, error) {
	cur := lock.file
	var st unix.Stat_t
	for _, component := range []string{".claude", "toolshed", "registry"} {
		next, nextSt, err := openNoFollowSubdirCreate(cur, component)
		if cur != lock.file {
			_ = cur.Close()
		}
		if err != nil {
			return nil, unix.Stat_t{}, err
		}
		cur, st = next, nextSt
	}
	runtime.KeepAlive(lock)
	return cur, st, nil
}

func openNoFollowSubdirCreate(parent *os.File, name string) (*os.File, unix.Stat_t, error) {
	path := filepath.Join(parent.Name(), name)
	open := func() (int, error) {
		return retryEINTR(func() (int, error) {
			return unix.Openat(int(parent.Fd()), name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		})
	}
	fd, err := open()
	if errors.Is(err, unix.ENOENT) {
		_, mkdirErr := retryEINTR(func() (int, error) { return 0, unix.Mkdirat(int(parent.Fd()), name, 0o700) })
		if mkdirErr != nil && !errors.Is(mkdirErr, unix.EEXIST) {
			return nil, unix.Stat_t{}, &os.PathError{Op: "mkdir", Path: path, Err: mkdirErr}
		}
		fd, err = open()
	}
	if err != nil {
		return nil, unix.Stat_t{}, &os.PathError{Op: "open directory", Path: path, Err: err}
	}
	if err := unix.SetNonblock(fd, false); err != nil {
		return nil, unix.Stat_t{}, errors.Join(&os.PathError{Op: "fcntl", Path: path, Err: err}, unix.Close(fd))
	}
	dir := os.NewFile(uintptr(fd), path)
	st, err := fstatFile(dir)
	if err == nil {
		err = checkOwned(&st, path, "registry directory", unix.S_IFDIR)
	}
	if err == nil && st.Nlink == 0 {
		err = &os.PathError{Op: "verify", Path: path, Err: errors.New("registry directory is unlinked")}
	}
	if err != nil {
		return nil, unix.Stat_t{}, errors.Join(err, dir.Close())
	}
	return dir, st, nil
}

func readExistingBreadcrumb(regDir *os.File, base, path string) ([]byte, bool, error) {
	imgFile, err := openImage(int(regDir.Fd()), base, path, "registry breadcrumb")
	runtime.KeepAlive(regDir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = imgFile.file.Close() }()

	if imgFile.size > registryReadLimit {
		return nil, false, &fs.PathError{Op: "read", Path: path, Err: fmt.Errorf("file exceeds %d bytes", registryReadLimit)}
	}
	data, err := io.ReadAll(io.LimitReader(imgFile.file, registryReadLimit+1))
	if err != nil {
		return nil, false, &fs.PathError{Op: "read", Path: path, Err: err}
	}
	if int64(len(data)) > registryReadLimit {
		return nil, false, &fs.PathError{Op: "read", Path: path, Err: fmt.Errorf("file exceeds %d bytes", registryReadLimit)}
	}
	return data, true, nil
}
