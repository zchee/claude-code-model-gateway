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

//go:build linux

package selfinstall

import (
	"errors"

	"golang.org/x/sys/unix"
)

// descriptorExecPath names descriptor 3 of the child as an executable path.
func descriptorExecPath() (string, bool) { return "/proc/self/fd/3", true }

// renameNoReplace renames from to to inside dir and fails with EEXIST rather than replace an entry at to. A
// filesystem without the no-replace rename fails the call; nothing falls back to a replacing rename.
func renameNoReplace(dir int, from, to string) error {
	return unix.Renameat2(dir, from, dir, to, unix.RENAME_NOREPLACE)
}

// childExited reports whether the direct child pid, which this process has not reaped, has exited. waitid with
// WNOWAIT observes the exit without consuming it, so the child stays unreaped and its process ID stays its own.
func childExited(pid int) (bool, error) {
	var info unix.Siginfo
	err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOWAIT|unix.WNOHANG, nil)
	if errors.Is(err, unix.EINTR) {
		return false, nil
	}
	return err == nil && info.Signo != 0, err
}
