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

package release

import (
	"errors"
	"fmt"

	"golang.org/x/sys/unix"
)

// leaderExited reports whether the child pid has exited, without consuming its wait status. Darwin's
// kern.proc.pid includes zombies: reading SZOMB observes the exit while the child still holds its process and
// group IDs. A record that is not this process's child is an error.
func leaderExited(pid int) (bool, error) {
	p, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return false, err
	}
	if int(p.Proc.P_pid) != pid || int(p.Eproc.Ppid) != unix.Getpid() {
		return false, unix.ECHILD
	}
	switch p.Proc.P_stat { // sys/proc.h.
	case 1, 2, 3, 4: // SIDL, SRUN, SSLEEP, SSTOP.
		return false, nil
	case 5: // SZOMB.
		return true, nil
	}
	return false, fmt.Errorf("unknown process state %d", p.Proc.P_stat)
}

// signalGroup sends signal to the process group -group. XNU skips zombie members and answers EPERM when no
// member could be signalled; that answer counts as success only when a fresh census shows this process's unreaped
// zombie leader as the group's one member.
func signalGroup(group int, signal unix.Signal) error {
	err := unix.Kill(group, signal)
	if !errors.Is(err, unix.EPERM) {
		return err
	}
	pid := -group
	members, queryErr := unix.SysctlKinfoProcSlice("kern.proc.pgrp", pid)
	if queryErr != nil {
		return fmt.Errorf("%w; kern.proc.pgrp recheck: %s", err, queryErr.Error())
	}
	if len(members) == 1 {
		p := members[0]
		if int(p.Proc.P_pid) == pid && int(p.Eproc.Ppid) == unix.Getpid() && int(p.Eproc.Pgid) == pid && p.Proc.P_stat == 5 {
			return nil
		}
	}
	return fmt.Errorf("%w; kern.proc.pgrp did not confirm a lone zombie leader (%d records)", err, len(members))
}

// renameNoReplace renames from to to within the directory dirfd and fails with EEXIST instead of replacing an
// existing entry, so the destination never shows anything but the complete file.
func renameNoReplace(dirfd int, from, to string) error {
	return unix.RenameatxNp(dirfd, from, dirfd, to, unix.RENAME_EXCL)
}
