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

package gatewaytest

import (
	"errors"
	"fmt"
	"time"

	"golang.org/x/sys/unix"
)

const pgroupExitPoll = 250 * time.Millisecond

// observeChildExit waits until pid reaches zombie state without reaping it so its PGID stays pinned until Wait.
func observeChildExit(pid int) error {
	kq, err := unix.Kqueue()
	if err != nil {
		kq = -1
	} else {
		defer func() {
			if kq >= 0 {
				_ = unix.Close(kq)
			}
		}()
		var change unix.Kevent_t
		unix.SetKevent(&change, pid, unix.EVFILT_PROC, unix.EV_ADD|unix.EV_ONESHOT)
		change.Fflags = unix.NOTE_EXIT
		if _, err := unix.Kevent(kq, []unix.Kevent_t{change}, nil, nil); err != nil {
			_ = unix.Close(kq)
			kq = -1
		}
	}
	events := make([]unix.Kevent_t, 1)
	for {
		exited, err := childLeaderExited(pid)
		if err != nil || exited {
			return err
		}
		if kq < 0 {
			timer := time.NewTimer(pgroupExitPoll)
			<-timer.C
			continue
		}
		timeout := unix.NsecToTimespec(pgroupExitPoll.Nanoseconds())
		if _, err := unix.Kevent(kq, nil, events, &timeout); err != nil && !errors.Is(err, unix.EINTR) {
			_ = unix.Close(kq)
			kq = -1
		}
	}
}

func childLeaderExited(pid int) (bool, error) {
	p, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return false, err
	}
	if int(p.Proc.P_pid) != pid || int(p.Eproc.Ppid) != unix.Getpid() {
		return false, unix.ECHILD
	}
	switch p.Proc.P_stat {
	case 1, 2, 3, 4:
		return false, nil
	case 5:
		return true, nil
	default:
		return false, fmt.Errorf("process %d has unknown state %d", pid, p.Proc.P_stat)
	}
}

func signalProcessGroup(pgid int) error {
	err := unix.Kill(-pgid, unix.SIGKILL)
	if err == nil || errors.Is(err, unix.ESRCH) {
		return nil
	}
	if !errors.Is(err, unix.EPERM) {
		return err
	}
	// XNU killpg1 returns EPERM when only our own unreaped SZOMB leader remains in the group.
	members, queryErr := unix.SysctlKinfoProcSlice("kern.proc.pgrp", pgid)
	if queryErr != nil {
		return fmt.Errorf("%w; kern.proc.pgrp recheck: %w", err, queryErr)
	}
	if len(members) == 1 {
		p := members[0]
		if int(p.Proc.P_pid) == pgid && int(p.Eproc.Ppid) == unix.Getpid() && int(p.Eproc.Pgid) == pgid && p.Proc.P_stat == 5 {
			return nil
		}
	}
	return fmt.Errorf("%w; kern.proc.pgrp found %d members", err, len(members))
}
