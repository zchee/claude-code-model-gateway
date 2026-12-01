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
	"strconv"

	"golang.org/x/sys/unix"
)

// procDir is where the kernel's process file system shows this process's own descriptors.
const procDir = "/proc"

// openRegularAt opens name in the directory dirfd for reading and returns the descriptor and the file's status. It
// first takes a path-only descriptor of the entry without following a link: that pins one object without running
// its open routine, so a FIFO, a device or any other special file is never opened. Only when the pinned object is a
// regular file is the same object opened for reading, through this process's own descriptor of it under /proc. The
// type of an object never changes, and the reopened descriptor is checked to be the pinned object.
func openRegularAt(dirfd int, name string) (int, unix.Stat_t, error) {
	var st unix.Stat_t
	pin, err := openat(dirfd, name, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, st, errors.New("cannot be found without following a link")
	}
	defer func() { _ = unix.Close(pin) }()
	if err := unix.Fstat(pin, &st); err != nil {
		return -1, st, errors.New("cannot be examined")
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG {
		return -1, st, errors.New("is not a regular file")
	}
	proc, err := openat(unix.AT_FDCWD, procDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, st, errors.New("cannot be reopened: the process file system is not available")
	}
	defer func() { _ = unix.Close(proc) }()
	var fs unix.Statfs_t
	if err := unix.Fstatfs(proc, &fs); err != nil || fs.Type != unix.PROC_SUPER_MAGIC {
		return -1, st, errors.New("cannot be reopened: /proc is not the kernel's process file system")
	}
	fd, err := openat(proc, "self/fd/"+strconv.Itoa(pin), unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, st, errors.New("cannot be opened for reading")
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
		err := unix.Renameat2(dirfd, from, dirfd, to, unix.RENAME_NOREPLACE)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}
