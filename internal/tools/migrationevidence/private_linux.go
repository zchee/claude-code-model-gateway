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

//go:build linux && !android

package main

import (
	"errors"
	"fmt"
	"strconv"

	"golang.org/x/sys/unix"
)

// privateReadChunk is the size of one read of a pinned record; the record is gathered chunk by chunk.
const privateReadChunk = 4096

// privateReadOwnedAt returns the bytes of the entry name directly below source.root, the borrowed observation root.
// Of source it selects only the root and the expected owner, source.observerUID.
//
// The root must be a directory of exactly mode 0700 owned by owner. The entry is first pinned with O_PATH and
// without following a link, which opens no driver and reads nothing; through that pin it must be a regular file of
// exactly mode 0600 with one link, owned by owner, and anything else is refused before any data open. The data is
// then opened from the pinned object itself, through the pin's entry in the kernel's /proc/self/fd, never by name
// again: the /proc/self/fd directory is opened first and must be a genuine procfs, or the read is refused. The data
// descriptor must name the pinned object (same device and inode) and is checked again for type, mode, owner and link
// count before any read.
//
// The read is bounded by the size the data descriptor reports: exactly that many bytes are read, and one further
// read must find the end of the file, so a record shorter or longer than its admitted size is refused. This is a
// consistency check, not a policy on how large a valid record may be; no such limit is decided here.
//
// It opens three descriptors, the pin, the /proc/self/fd directory and the data, each closed by a deferred close
// registered right after it was opened, so each is closed on every return and on a panic; the pin stays open until
// the data has been opened and checked. root is borrowed and neither closed nor retained.
func privateReadOwnedAt(source observationSource, name string) ([]byte, error) {
	root, owner := source.root, source.observerUID
	if root == nil {
		return nil, errors.New("no observation root")
	}
	var data []byte
	err := privateBorrow(root, func(dirfd int) error {
		var dir unix.Stat_t
		if err := unix.Fstat(dirfd, &dir); err != nil {
			return fmt.Errorf("examine the observation root: %w", err)
		}
		switch {
		case dir.Mode&unix.S_IFMT != unix.S_IFDIR:
			return errors.New("the observation root is not a directory")
		case dir.Mode&0o7777 != 0o700:
			return errors.New("the observation root is not exactly mode 0700")
		case dir.Uid != owner:
			return errors.New("the observation root has another owner")
		}

		pin, err := privateRetry(func() (int, error) {
			return unix.Openat(dirfd, name, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		})
		if err != nil {
			return fmt.Errorf("pin %s: %w", name, err)
		}
		defer func() { _ = unix.Close(pin) }()
		var pinned unix.Stat_t
		if err := unix.Fstat(pin, &pinned); err != nil {
			return fmt.Errorf("examine the pinned %s: %w", name, err)
		}
		if err := privateCheckRecord(name, &pinned, owner); err != nil {
			return err
		}

		procfd, err := privateRetry(func() (int, error) {
			return unix.Open("/proc/self/fd", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		})
		if err != nil {
			return fmt.Errorf("open /proc/self/fd: %w", err)
		}
		defer func() { _ = unix.Close(procfd) }()
		var procfs unix.Statfs_t
		if err := unix.Fstatfs(procfd, &procfs); err != nil {
			return fmt.Errorf("examine /proc/self/fd: %w", err)
		}
		if procfs.Type != unix.PROC_SUPER_MAGIC {
			return errors.New("/proc/self/fd is not on the kernel's procfs")
		}

		fd, err := privateRetry(func() (int, error) {
			return unix.Openat(procfd, strconv.Itoa(pin), unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		})
		if err != nil {
			return fmt.Errorf("open the pinned %s: %w", name, err)
		}
		defer func() { _ = unix.Close(fd) }()
		var opened unix.Stat_t
		if err := unix.Fstat(fd, &opened); err != nil {
			return fmt.Errorf("examine the opened %s: %w", name, err)
		}
		if uint64(opened.Dev) != uint64(pinned.Dev) || opened.Ino != pinned.Ino {
			return fmt.Errorf("the opened %s is not the pinned object", name)
		}
		if err := privateCheckRecord(name, &opened, owner); err != nil {
			return err
		}
		if opened.Size < 0 {
			return fmt.Errorf("%s reports a negative size", name)
		}

		remaining := opened.Size
		chunk := make([]byte, privateReadChunk)
		for remaining > 0 {
			want := min(int64(len(chunk)), remaining)
			n, err := privateRetry(func() (int, error) { return unix.Read(fd, chunk[:want]) })
			if err != nil {
				return fmt.Errorf("read %s: %w", name, err)
			}
			if n == 0 {
				return fmt.Errorf("%s is shorter than its size", name)
			}
			data = append(data, chunk[:n]...)
			remaining -= int64(n)
		}
		n, err := privateRetry(func() (int, error) { return unix.Read(fd, chunk[:1]) })
		if err != nil {
			return fmt.Errorf("read %s: %w", name, err)
		}
		if n != 0 {
			return fmt.Errorf("%s is longer than its size", name)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return data, nil
}

// privateCheckRecord checks one examination of the record: a regular file of exactly mode 0600 with one link,
// owned by owner.
func privateCheckRecord(name string, st *unix.Stat_t, owner uint32) error {
	switch {
	case st.Mode&unix.S_IFMT != unix.S_IFREG:
		return fmt.Errorf("%s is not a regular file", name)
	case st.Mode&0o7777 != 0o600:
		return fmt.Errorf("%s is not exactly mode 0600", name)
	case st.Uid != owner:
		return fmt.Errorf("%s has another owner", name)
	case uint64(st.Nlink) != 1:
		return fmt.Errorf("%s does not have exactly one link", name)
	}
	return nil
}
