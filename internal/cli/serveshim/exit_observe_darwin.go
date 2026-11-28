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

package serveshim

import (
	"errors"
	"fmt"
	"time"

	"golang.org/x/sys/unix"
)

// exitPoll bounds each wait for the kernel's exit notice before the child's state is read again, so that an exit
// whose notice was missed is still observed.
const exitPoll = 250 * time.Millisecond

// observeExit blocks until the child pid has exited, without reaping it. The kernel's process table lists an unreaped
// child as a zombie (kern.proc.pid includes zombies), and only the child's owner reaps it, so the pid stays the
// child's until then. The wait is woken by the kqueue exit notice and re-reads the state at least every exitPoll; when
// the notice cannot be registered or waited for, the reads alone continue, every exitPoll. Only a read of the process
// table ends the observation with an error, and its two errors mean different things: errNotOwnChild, ownership
// disproven, or any other error, the observation unavailable.
func observeExit(pid int) error {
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
			// A child that is already a zombie cannot be registered; the state read below observes it.
			_ = unix.Close(kq)
			kq = -1
		}
	}
	events := make([]unix.Kevent_t, 1)
	for {
		exited, err := childExited(pid)
		if err != nil || exited {
			return err
		}
		if kq < 0 {
			time.Sleep(exitPoll)
			continue
		}
		timeout := unix.NsecToTimespec(exitPoll.Nanoseconds())
		if _, err := unix.Kevent(kq, nil, events, &timeout); err != nil && !errors.Is(err, unix.EINTR) {
			// The notice is only a wake-up; the observation goes on with the reads alone.
			_ = unix.Close(kq)
			kq = -1
		}
	}
}

// childExited reads the state of the child pid from the kernel's process table and reports whether it is a zombie.
// A record that names another pid or another parent disproves that pid is still this process's child: that error
// wraps errNotOwnChild. A failed read, or a record of our child in a state this code does not know, proves nothing
// about ownership; that error only says the exit could not be observed.
func childExited(pid int) (bool, error) {
	p, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return false, err
	}
	if int(p.Proc.P_pid) != pid || int(p.Eproc.Ppid) != unix.Getpid() {
		return false, fmt.Errorf("%w: kern.proc.pid lists process %d with parent %d", errNotOwnChild, p.Proc.P_pid, p.Eproc.Ppid)
	}
	switch p.Proc.P_stat { // sys/proc.h.
	case 1, 2, 3, 4: // SIDL, SRUN, SSLEEP, SSTOP.
		return false, nil
	case 5: // SZOMB.
		return true, nil
	default:
		return false, fmt.Errorf("process %d is in the unknown state %d", pid, p.Proc.P_stat)
	}
}
