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

//go:build process && linux

package selfinstall

import (
	"errors"
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

// sinsTChildState reports what waitid over all children of this test process sees. It only looks: WNOWAIT neither
// reaps nor names a process. ECHILD means no child is left; success with a zero signal number means a child exists
// that is not waitable yet; any other success is an ended, unreaped child.
func sinsTChildState(t *testing.T) int {
	t.Helper()
	var info unix.Siginfo
	err := unix.Waitid(unix.P_ALL, 0, &info, unix.WEXITED|unix.WNOHANG|unix.WNOWAIT, nil)
	switch {
	case errors.Is(err, unix.ECHILD):
		return sinsTChildNone
	case err != nil:
		t.Errorf("look at the children of this process: %v", err)
		return sinsTChildUndecided
	case info.Signo == 0:
		return sinsTChildPending
	default:
		return sinsTChildWaitable
	}
}

// sinsTPipeCapacity returns the capacity of a fresh pipe of this process. Linux does not guarantee 64 KiB: a user
// over the soft pipe page limit gets one-page pipes, so the capacity is measured, not assumed.
func sinsTPipeCapacity(t *testing.T) (capacity int, probed bool) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("fixture precondition: create a pipe: %v", err)
	}
	defer func() { _ = r.Close(); _ = w.Close() }()
	raw, err := w.SyscallConn()
	if err != nil {
		t.Fatalf("fixture precondition: pipe descriptor: %v", err)
	}
	var size int
	var sizeErr error
	if err := raw.Control(func(fd uintptr) { size, sizeErr = unix.FcntlInt(fd, unix.F_GETPIPE_SZ, 0) }); err != nil || sizeErr != nil {
		t.Fatalf("fixture precondition: pipe capacity: %v %v", err, sizeErr)
	}
	return size, true
}
