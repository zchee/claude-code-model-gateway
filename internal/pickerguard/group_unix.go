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
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"time"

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

// signalGroup sends SIGKILL, once, to the process group that leader, started by [startGroup], leads, and gives the
// stop's verdict or reports it pending. The caller has not yet reaped leader. The signal is always sent; its delivery
// and "no such process", which means the group is gone, are successes. Any other error is looked at once with
// [recheckGroup], under the same bound by as every later look: on macOS a refused signal (EPERM) can leave nothing
// alive, or leave a verdict that is pending while the leader is still exiting. Every other outcome is the verdict.
func signalGroup(leader *os.Process, by time.Time) (pending bool, err error) {
	err = unix.Kill(-leader.Pid, unix.SIGKILL)
	if err == nil || errors.Is(err, unix.ESRCH) {
		return false, nil
	}
	return recheckGroup(err, leader.Pid, by)
}

// recheckGroup looks at the group that pid leads, after the group signal failed with signalErr, through [groupLook].
// A look is taken only before by, and a settled or pending result counts only when the look also returned before
// by; otherwise the stop has failed and signalErr is the verdict, even when the census taken meanwhile settled it.
// A failure the look found stays the verdict whenever it returns. It sends no signal and reaps nothing.
func recheckGroup(signalErr error, pid int, by time.Time) (pending bool, err error) {
	if !time.Now().Before(by) {
		return false, fmt.Errorf("%w; the confirmation time ended before a kernel census settled the stop", signalErr)
	}
	pending, err = groupLook(signalErr, pid)
	if (pending || err == nil) && !time.Now().Before(by) {
		return false, fmt.Errorf("%w; the confirmation time ended before a kernel census settled the stop", signalErr)
	}
	return pending, err
}

// killGroup is the stop's verdict from [signalGroup], waited for in the caller's goroutine, for a stop whose bound
// is censusBound after the signal: while the verdict is pending, the group is looked at again with [recheckGroup]
// after pauses of censusPause, until a look settles it or the bound ends. [listing.stop] uses it for a listing
// without a budget of its own; Run's listings always have one and take the same steps from its select.
func killGroup(leader *os.Process) error {
	by := time.Now().Add(censusBound)
	pending, err := signalGroup(leader, by)
	for pending {
		time.Sleep(min(censusPause, time.Until(by)))
		pending, err = recheckGroup(err, leader.Pid, by)
	}
	return err
}
