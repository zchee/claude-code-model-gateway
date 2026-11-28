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

// The standard library offers flock on these systems; AIX and Solaris have no syscall.Flock.

//go:build unix && !aix && !solaris

package workerproc

import (
	"errors"
	"io/fs"
	"os"
	"syscall"
)

// birthsSupported reports whether this system has the file operations the birth store needs.
const birthsSupported = true

// lockOpenFlags are added to the open of the lock file: O_NONBLOCK keeps the open from waiting on a named pipe at the
// name, which fstat then refuses, and O_NOCTTY keeps a terminal device there from becoming the controlling terminal.
const lockOpenFlags = syscall.O_NONBLOCK | syscall.O_NOCTTY

// tryLock makes one attempt, without blocking, at the exclusive flock of f. It returns true when the lock is taken,
// false and no error when another open file description holds it, and false and the error of any other failure.
func tryLock(f *os.File) (bool, error) {
	conn, err := f.SyscallConn()
	if err != nil {
		return false, err
	}
	var lockErr error
	if err := conn.Control(func(fd uintptr) { lockErr = syscall.Flock(int(fd), syscall.LOCK_EX|syscall.LOCK_NB) }); err != nil {
		return false, err
	}
	if errors.Is(lockErr, syscall.EWOULDBLOCK) {
		return false, nil
	}
	return lockErr == nil, lockErr
}

// interrupted reports whether err says that a system call was interrupted before it did anything.
func interrupted(err error) bool {
	return errors.Is(err, syscall.EINTR)
}

// unlock gives up the flock of f, repeating the call only while it is interrupted.
func unlock(f *os.File) error {
	conn, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var unlockErr error
	if err := conn.Control(func(fd uintptr) {
		for {
			unlockErr = syscall.Flock(int(fd), syscall.LOCK_UN)
			if !errors.Is(unlockErr, syscall.EINTR) {
				return
			}
		}
	}); err != nil {
		return err
	}
	if unlockErr != nil {
		return &fs.PathError{Op: "unlock", Path: f.Name(), Err: unlockErr}
	}
	return nil
}

// ownedByEffectiveUser reports whether info, from fstat, shows a file owned by the effective user of this process.
func ownedByEffectiveUser(info fs.FileInfo) bool {
	st, ok := info.Sys().(*syscall.Stat_t)
	return ok && st.Uid == uint32(os.Geteuid())
}
