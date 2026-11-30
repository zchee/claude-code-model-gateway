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

package shadow

import (
	"errors"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// errReportTree reports a state root, logs directory or evidence file that the reader refuses.
var errReportTree = errors.New("evidence tree is not private")

// reportOpenEvidence opens stateDir/logs/soak.jsonl for reading and returns it with its size at open time.
//
// stateDir must be absolute and clean. Each of the three components is first examined with lstat (the root by
// its path, the others relative to the verified parent descriptor) and must have the expected type before it is
// opened, so that a device or FIFO found there is refused without being opened; it is then opened with
// O_NOFOLLOW, relative to the parent descriptor for logs and the leaf, and its fstat must show the same file, so
// that an entry swapped for another between the lstat and the open is refused before any byte is read. The
// ancestors of the root are resolved by the kernel as the caller's validated path. The directories must be owned
// by the effective user with no group or other permission bits; the leaf is opened read-only and nonblocking and
// must be a regular file owned by the effective user, with one link and mode 0600. Nothing is created, locked or
// changed.
func reportOpenEvidence(stateDir string) (*os.File, int64, error) {
	if !filepath.IsAbs(stateDir) || filepath.Clean(stateDir) != stateDir || filepath.Dir(stateDir) == stateDir {
		return nil, 0, errReportTree
	}
	var st unix.Stat_t
	if err := reportRetry(func() error { return unix.Lstat(stateDir, &st) }); err != nil {
		return nil, 0, err
	}
	root, err := reportOpenDirectory(unix.AT_FDCWD, stateDir, &st)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = unix.Close(root) }()
	if err := reportRetry(func() error { return unix.Fstatat(root, "logs", &st, unix.AT_SYMLINK_NOFOLLOW) }); err != nil {
		return nil, 0, err
	}
	logs, err := reportOpenDirectory(root, "logs", &st)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = unix.Close(logs) }()
	if err := reportRetry(func() error { return unix.Fstatat(logs, "soak.jsonl", &st, unix.AT_SYMLINK_NOFOLLOW) }); err != nil {
		return nil, 0, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, 0, errReportTree
	}
	examined := st
	var fd int
	err = reportRetry(func() (err error) {
		fd, err = unix.Openat(logs, "soak.jsonl", unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		return err
	})
	if err != nil {
		return nil, 0, err
	}
	if err := reportRetry(func() error { return unix.Fstat(fd, &st) }); err != nil {
		_ = unix.Close(fd)
		return nil, 0, err
	}
	if st.Dev != examined.Dev || st.Ino != examined.Ino || st.Mode&unix.S_IFMT != unix.S_IFREG ||
		st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 || st.Mode&0o7777 != 0o600 || st.Size < 0 {
		_ = unix.Close(fd)
		return nil, 0, errReportTree
	}
	return os.NewFile(uintptr(fd), filepath.Join(stateDir, "logs", "soak.jsonl")), st.Size, nil
}

// reportOpenDirectory opens the directory name relative to dir, which examined must describe, without following
// a symbolic link, and checks that it is the examined private directory of the effective user.
func reportOpenDirectory(dir int, name string, examined *unix.Stat_t) (int, error) {
	if examined.Mode&unix.S_IFMT != unix.S_IFDIR {
		return -1, errReportTree
	}
	want := *examined
	var fd int
	err := reportRetry(func() (err error) {
		fd, err = unix.Openat(dir, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		return err
	})
	if err != nil {
		return -1, err
	}
	var st unix.Stat_t
	if err := reportRetry(func() error { return unix.Fstat(fd, &st) }); err != nil {
		_ = unix.Close(fd)
		return -1, err
	}
	if st.Dev != want.Dev || st.Ino != want.Ino || st.Mode&unix.S_IFMT != unix.S_IFDIR ||
		st.Uid != uint32(os.Geteuid()) || st.Mode&0o077 != 0 {
		_ = unix.Close(fd)
		return -1, errReportTree
	}
	return fd, nil
}

// reportRetry repeats call while it is interrupted by a signal.
func reportRetry(call func() error) error {
	for {
		if err := call(); !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}
