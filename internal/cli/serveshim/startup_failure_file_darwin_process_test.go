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

//go:build process && darwin

package serveshim_test

import (
	"fmt"
	"net"
	"testing"

	"golang.org/x/sys/unix"
)

// sffTPeerPID returns the pid the kernel recorded for the peer of the Unix connection conn when it connected.
func sffTPeerPID(conn net.Conn) (int, error) {
	uc, ok := conn.(*net.UnixConn)
	if !ok {
		return 0, fmt.Errorf("a %T is not a Unix connection", conn)
	}
	raw, err := uc.SyscallConn()
	if err != nil {
		return 0, err
	}
	var pid int
	var credErr error
	if err := raw.Control(func(fd uintptr) {
		pid, credErr = unix.GetsockoptInt(int(fd), unix.SOL_LOCAL, unix.LOCAL_PEERPID)
	}); err != nil {
		return 0, err
	}
	return pid, credErr
}

// sffTWatchState returns nil: this system offers the fixture no watch of completed renames in a directory, so the
// rows that need one say that the point is not decided here.
func sffTWatchState(*testing.T, *sffTScope, int) func(t *testing.T) []sffTDirEvent { return nil }

// sffTPlatformRows registers nothing here and says why.
func sffTPlatformRows() (map[string]struct{ run func(t *testing.T) }, string) {
	return nil, "the rows of a timed-out and of a planted holder lookup (they need the process root a context names, which only Linux offers)"
}
