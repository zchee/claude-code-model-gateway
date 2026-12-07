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

package main

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// privateBorrow runs use with the descriptor of the borrowed directory root. The file stays referenced for the whole
// call, so a concurrent close by the caller cannot recycle the descriptor number underneath; root is neither closed
// nor retained.
func privateBorrow(root *os.File, use func(dirfd int) error) error {
	if root == nil {
		return errors.New("no directory descriptor")
	}
	conn, err := root.SyscallConn()
	if err != nil {
		return fmt.Errorf("borrow the directory descriptor: %w", err)
	}
	var useErr error
	if err := conn.Control(func(fd uintptr) { useErr = use(int(fd)) }); err != nil {
		return fmt.Errorf("borrow the directory descriptor: %w", err)
	}
	return useErr
}

// privateCreateExclusiveAt publishes the entry name directly below the borrowed root with exactly data. In order it
// creates the entry, exclusively and without following a link, writes all of data, syncs the file, closes the new
// file's descriptor and syncs the borrowed root itself; only when every step succeeds does it return nil. An existing
// entry of any type, a symbolic link included, refuses the creation and is left as it was. The new file ends at
// exactly mode 0600 whatever the process umask. The creating open, the write, the file sync, the close and the
// directory sync go through ops; the new file's descriptor is opened once and closed once on every path, and a close
// that fails is never retried.
//
// Entry precondition, established by the caller and not checked here: from before the creating open until the
// publication or its withdrawal has finished, including any retry, no writer other than this call can change the
// root's entries or the new file. The root's mode, the held descriptor or an inode do not establish that; a caller
// that cannot exclude other writers must not call this function, and the root is then not eligible for promotion.
//
// When a step after the creation fails, it withdraws the entry this call created, and only that entry: it unlinks
// name below the same borrowed root, never by a path, only when name still names the created file's device and inode.
// An entry that has taken the name since is left as it is, and so is the created entry when its identity cannot be
// established. The returned error says that the root holds no verified publication whatever its entries show, also
// when the withdrawal could not be completed: the caller discards the root and does not retry it. An owned duplicate
// of the new file's descriptor, closed directly and not through ops, keeps its inode allocated until that decision, so
// the identity cannot be reused by another file after the close. The check of the name and the unlink are two system
// calls; only the entry precondition keeps another entry from taking the name between them.
func privateCreateExclusiveAt(root *os.File, name string, data []byte, ops privateStatusOps) error {
	return privateBorrow(root, func(dirfd int) error {
		fd, err := privateRetry(func() (int, error) {
			return ops.open(dirfd, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
		})
		if err != nil {
			return fmt.Errorf("create %s: %w", name, err)
		}
		closed := false
		closeOnce := func() error {
			if closed {
				return nil
			}
			closed = true
			return ops.close(fd)
		}
		// keep pins the created inode until the withdrawal decision; -1 when no duplicate could be made, in which case
		// the withdrawal runs while fd itself is still open.
		keep := -1
		withdraw := func(cause error) error {
			ref := keep
			if ref < 0 {
				ref = fd
			}
			var created, current unix.Stat_t
			if unix.Fstat(ref, &created) == nil &&
				unix.Fstatat(dirfd, name, &current, unix.AT_SYMLINK_NOFOLLOW) == nil &&
				current.Dev == created.Dev && current.Ino == created.Ino {
				_, _ = privateRetry(func() (int, error) { return 0, unix.Unlinkat(dirfd, name, 0) })
			}
			_ = closeOnce()
			if keep >= 0 {
				_ = unix.Close(keep)
			}
			return cause
		}

		keep, err = unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 3)
		if err != nil {
			keep = -1
			return withdraw(fmt.Errorf("hold %s: %w", name, err))
		}
		if _, err := privateRetry(func() (int, error) { return 0, unix.Fchmod(fd, 0o600) }); err != nil {
			return withdraw(fmt.Errorf("set the mode of %s: %w", name, err))
		}
		for written := 0; written < len(data); {
			n, err := privateRetry(func() (int, error) { return ops.write(fd, data[written:]) })
			if err != nil {
				return withdraw(fmt.Errorf("write %s: %w", name, err))
			}
			if n == 0 {
				return withdraw(fmt.Errorf("write %s: no progress", name))
			}
			written += n
		}
		if _, err := privateRetry(func() (int, error) { return 0, ops.fsync(fd) }); err != nil {
			return withdraw(fmt.Errorf("sync %s: %w", name, err))
		}
		if err := closeOnce(); err != nil {
			return withdraw(fmt.Errorf("close %s: %w", name, err))
		}
		if _, err := privateRetry(func() (int, error) { return 0, ops.syncDir(dirfd) }); err != nil {
			return withdraw(fmt.Errorf("sync the directory of %s: %w", name, err))
		}
		_ = unix.Close(keep)
		return nil
	})
}

// defaultPrivateStatusOps returns the system calls the status publication performs in production.
func defaultPrivateStatusOps() privateStatusOps {
	return privateStatusOps{open: unix.Openat, write: unix.Write, fsync: unix.Fsync, close: unix.Close, syncDir: unix.Fsync}
}

// privateRetry repeats call while it is interrupted by a signal.
func privateRetry(call func() (int, error)) (int, error) {
	for {
		n, err := call()
		if !errors.Is(err, unix.EINTR) {
			return n, err
		}
	}
}
