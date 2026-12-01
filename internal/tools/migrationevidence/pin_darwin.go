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

package main

import (
	"errors"

	"golang.org/x/sys/unix"
)

// openRegularAt opens name in the directory dirfd for reading and returns the descriptor and the file's status. This
// system has no path-only descriptor, so the entry is examined without following a link and refused unless it is a
// regular file; it is then opened without following a link and without waiting, and the descriptor must be the
// examined object and still regular before any byte is read.
//
// Between the examination and the open another object could take the name, and this open is not a primitive that
// excludes every kind of object from being opened. The check on the descriptor refuses whatever was opened if it is
// not the examined regular file, and the no-follow, non-blocking open of a FIFO, socket, directory or link returns at
// once or fails. The reader relies on the directory being closed and quiescent: private to the effective user, with
// the producer that wrote it exited, so the name does not change between the examination and the open.
func openRegularAt(dirfd int, name string) (int, unix.Stat_t, error) {
	var st unix.Stat_t
	if err := unix.Fstatat(dirfd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return -1, st, errors.New("cannot be examined")
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG {
		return -1, st, errors.New("is not a regular file")
	}
	fd, err := openat(dirfd, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, st, errors.New("cannot be opened without following a link")
	}
	var opened unix.Stat_t
	if err := unix.Fstat(fd, &opened); err != nil || uint32(opened.Mode)&unix.S_IFMT != unix.S_IFREG || opened.Dev != st.Dev || opened.Ino != st.Ino {
		_ = unix.Close(fd)
		return -1, st, errors.New("changed between examination and open")
	}
	return fd, opened, nil
}

// renameNoReplace renames from to to in the directory dirfd, atomically, and fails with EEXIST instead of replacing an
// existing entry.
func renameNoReplace(dirfd int, from, to string) error {
	for {
		err := unix.RenameatxNp(dirfd, from, dirfd, to, unix.RENAME_EXCL)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}
