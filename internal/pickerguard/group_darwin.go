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

// zombieState is SZOMB in sys/proc.h: the process has exited and waits only to be reaped.
const zombieState = 5

// groupLook takes one kernel census of the group that pid leads (kern.proc.pgrp) after the group signal failed with
// err, and gives the stop's verdict or reports it pending. Only EPERM is looked at; any other error is the verdict
// at once. XNU's killpg does not signal zombie members and returns EPERM when it signals none, so a census that
// lists exactly one member, the leader pid itself, a child of this process, in group pid, in the zombie state, has
// nothing left alive: the verdict is nil. The group signal also fails with EPERM while the leader is still in the
// middle of its exit, and the census then lists it alone but not yet a zombie: the verdict is pending, err is
// returned with it, and a later look can settle it. A failed query and every other census give err as the verdict.
// The census reads; it neither reaps nor signals.
func groupLook(err error, pid int) (pending bool, verdict error) {
	if !errors.Is(err, unix.EPERM) {
		return false, err
	}
	members, queryErr := unix.SysctlKinfoProcSlice("kern.proc.pgrp", pid)
	if queryErr != nil {
		return false, fmt.Errorf("%w; kern.proc.pgrp recheck: %s", err, queryErr.Error())
	}
	settled, pending := groupCensus(members, pid, unix.Getpid())
	switch {
	case settled:
		return false, nil
	case pending:
		return true, err
	default:
		return false, fmt.Errorf("%w; kern.proc.pgrp did not confirm a lone zombie leader (%d records)", err, len(members))
	}
}

// groupCensus classifies a census of the process group that pid leads, taken after a signal to the group failed with
// EPERM. It reports settled when the census lists exactly one member and that member is the leader itself, a child of
// self, in its own group and a zombie: nothing is left alive. It reports pending when that one member is the same
// owned leader and is not yet a zombie: the leader is exiting and a later census can settle. For every other census,
// an empty one included, it reports neither: a member other than the owned leader may still be running.
func groupCensus(members []unix.KinfoProc, pid, self int) (settled, pending bool) {
	if len(members) != 1 {
		return false, false
	}
	p := members[0]
	if int(p.Proc.P_pid) != pid || int(p.Eproc.Ppid) != self || int(p.Eproc.Pgid) != pid {
		return false, false
	}
	zombie := p.Proc.P_stat == zombieState
	return zombie, !zombie
}
