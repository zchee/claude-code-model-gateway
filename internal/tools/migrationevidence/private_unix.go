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

// privateCreateExclusiveAt creates the entry name directly below the borrowed root and writes data to it. The
// creation is exclusive and does not follow a link, so an existing entry of any type, a symbolic link included, is
// refused and left as it was; nothing is ever replaced or removed. The new file ends at exactly mode 0600 whatever
// the process umask, and its bytes are synced before it is closed. The only descriptor it opens is the new file's,
// closed exactly once on every path. The creating open, the write, the sync and the close go through ops.
func privateCreateExclusiveAt(root *os.File, name string, data []byte, ops privateStatusOps) error {
	return privateBorrow(root, func(dirfd int) error {
		fd, err := privateRetry(func() (int, error) {
			return ops.open(dirfd, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
		})
		if err != nil {
			return fmt.Errorf("create %s: %w", name, err)
		}
		closed := false
		defer func() {
			if !closed {
				_ = ops.close(fd)
			}
		}()

		if _, err := privateRetry(func() (int, error) { return 0, unix.Fchmod(fd, 0o600) }); err != nil {
			return fmt.Errorf("set the mode of %s: %w", name, err)
		}
		for written := 0; written < len(data); {
			n, err := privateRetry(func() (int, error) { return ops.write(fd, data[written:]) })
			if err != nil {
				return fmt.Errorf("write %s: %w", name, err)
			}
			if n == 0 {
				return fmt.Errorf("write %s: no progress", name)
			}
			written += n
		}
		if _, err := privateRetry(func() (int, error) { return 0, ops.fsync(fd) }); err != nil {
			return fmt.Errorf("sync %s: %w", name, err)
		}
		closed = true
		if err := ops.close(fd); err != nil {
			return fmt.Errorf("close %s: %w", name, err)
		}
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
