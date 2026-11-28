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

//go:build darwin

package selfinstall

import (
	"fmt"

	"golang.org/x/sys/unix"
)

// descriptorExecPath names descriptor 3 of the child as an executable path.
func descriptorExecPath() (string, bool) { return "/dev/fd/3", true }

// renameNoReplace renames from to to inside dir and fails with EEXIST rather than replace an entry at to. A
// filesystem without the exclusive rename fails the call; nothing falls back to a replacing rename.
func renameNoReplace(dir int, from, to string) error {
	return unix.RenameatxNp(dir, from, dir, to, unix.RENAME_EXCL)
}

// childExited reports whether the direct child pid, which this process has not reaped, has exited. The kernel's
// process table keeps an exited child as a zombie until it is reaped, so reading its state observes the exit without
// consuming it, and the process ID stays the child's own.
func childExited(pid int) (bool, error) {
	p, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return false, err
	}
	if int(p.Proc.P_pid) != pid || int(p.Eproc.Ppid) != unix.Getpid() {
		return false, unix.ECHILD
	}
	switch p.Proc.P_stat { // The states of sys/proc.h.
	case 1, 2, 3, 4: // SIDL, SRUN, SSLEEP, SSTOP.
		return false, nil
	case 5: // SZOMB.
		return true, nil
	default:
		return false, fmt.Errorf("process %d has the unknown state %d", pid, p.Proc.P_stat)
	}
}
