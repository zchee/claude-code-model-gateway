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

package pickerguard

import (
	"errors"
	"fmt"

	"golang.org/x/sys/unix"
)

// loneZombieLeader accepts a failed group signal as a completed stop only when it is EPERM and a fresh kernel
// census of the group (kern.proc.pgrp) lists exactly one member: the leader pid itself, a child of this process,
// in group pid, in the zombie state. XNU's killpg skips zombie members and returns EPERM when none can be
// signalled, so that state has nothing left alive. Any other error, a failed census or any other census returns
// the signal error. The census reads; it neither reaps nor signals.
func loneZombieLeader(err error, pid int) error {
	if !errors.Is(err, unix.EPERM) {
		return err
	}
	members, queryErr := unix.SysctlKinfoProcSlice("kern.proc.pgrp", pid)
	if queryErr != nil {
		return fmt.Errorf("%w; kern.proc.pgrp recheck: %s", err, queryErr.Error())
	}
	if len(members) == 1 {
		p := members[0]
		if int(p.Proc.P_pid) == pid && int(p.Eproc.Ppid) == unix.Getpid() && int(p.Eproc.Pgid) == pid && p.Proc.P_stat == 5 { // SZOMB, sys/proc.h.
			return nil
		}
	}
	return fmt.Errorf("%w; kern.proc.pgrp did not confirm a lone zombie leader (%d records)", err, len(members))
}
