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

package pins

import (
	"errors"
	"fmt"

	"golang.org/x/sys/unix"
)

// errProbeState reports a kernel process state that is neither running nor a zombie.
var errProbeState = errors.New("pins: probe child in an unknown process state")

// leaderExited reports whether the child pid has exited, without reaping it. Darwin's kern.proc.pid
// includes zombies, so reading SZOMB observes the exit without consuming the wait status or releasing
// the process group ID. A process that is not this process's child is an error.
func leaderExited(pid int) (bool, error) {
	// SysctlKinfoProc rejects an empty or short kernel result with EIO.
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
	default:
		return false, errProbeState
	}
}

// signalGroup sends sig to the process group led by the caller's unreaped child pid. XNU's killpg
// skips zombie members and answers EPERM when no member can be signalled; that answer counts as
// success only when a fresh kernel census shows the group's one member is that unreaped zombie leader.
func signalGroup(pid int, sig unix.Signal) error {
	err := unix.Kill(-pid, sig)
	if err == nil || errors.Is(err, unix.ESRCH) {
		return nil
	}
	if !errors.Is(err, unix.EPERM) {
		return err
	}
	members, queryErr := unix.SysctlKinfoProcSlice("kern.proc.pgrp", pid)
	if queryErr != nil {
		return fmt.Errorf("%w; kern.proc.pgrp recheck: %w", err, queryErr)
	}
	if len(members) == 1 {
		p := members[0]
		if int(p.Proc.P_pid) == pid && int(p.Eproc.Ppid) == unix.Getpid() && int(p.Eproc.Pgid) == pid && p.Proc.P_stat == 5 {
			return nil
		}
	}
	return fmt.Errorf("%w; kern.proc.pgrp did not confirm a lone zombie leader (%d records)", err, len(members))
}
