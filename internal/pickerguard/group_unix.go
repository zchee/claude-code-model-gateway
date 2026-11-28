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

package pickerguard

import (
	"errors"
	"os"
	"os/exec"
	"syscall"

	"golang.org/x/sys/unix"
)

// processGroups reports that a listing can run in a process group of its own, so that stopping it reaches every
// process it started in that group.
const processGroups = true

// startGroup starts cmd as the leader of a new process group whose ID is the leader's process ID.
func startGroup(cmd *exec.Cmd) error {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return cmd.Start()
}

// killGroup sends SIGKILL to the process group that leader, started by [startGroup], leads. The caller has not
// yet reaped leader. "No such process" means the group is gone and counts as success. Any other error is returned,
// because members of the group may still be running, unless [loneZombieLeader] finds that the kernel reports the
// unreaped, exited leader as the group's only member: on macOS the group signal fails with EPERM in exactly that
// state, although nothing is left alive.
func killGroup(leader *os.Process) error {
	err := unix.Kill(-leader.Pid, unix.SIGKILL)
	if err == nil || errors.Is(err, unix.ESRCH) {
		return nil
	}
	return loneZombieLeader(err, leader.Pid)
}
