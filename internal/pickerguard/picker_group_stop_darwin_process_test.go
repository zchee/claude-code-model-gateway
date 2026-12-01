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

//go:build process && darwin

package pickerguard

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// pkdTZombieState is the process state of an exited, unreaped process (SZOMB in sys/proc.h).
const pkdTZombieState = 5

// pkdTGroupCensus describes the process group the row's own unreaped leader leads, from the kernel's census of
// that one group (kern.proc.pgrp): whether the query succeeded, its errno if not, the record count, and per record
// only whether its process is the leader, whether its parent is this test process, whether its group is the
// leader's, its numeric state and whether that is the zombie state. It prints no command name, no argument, no
// environment and no whole record.
func pkdTGroupCensus(pid int) string {
	records, err := unix.SysctlKinfoProcSlice("kern.proc.pgrp", pid)
	if err != nil {
		return "query failed: " + pkdTErrno(err)
	}
	parts := []string{fmt.Sprintf("query succeeded, %d records", len(records))}
	for i, p := range records {
		parts = append(parts, fmt.Sprintf("record %d: pid is the leader %t, parent is this test process %t, group is the leader's %t, state %d, zombie %t",
			i+1, int(p.Proc.P_pid) == pid, int(p.Eproc.Ppid) == unix.Getpid(), int(p.Eproc.Pgid) == pid, p.Proc.P_stat, p.Proc.P_stat == pkdTZombieState))
	}
	return strings.Join(parts, "; ")
}

// pkdTWaitidPID is P_PID of sys/wait.h: waitid selects the one process whose ID it is given.
const pkdTWaitidPID = 1

// pkdTWaitable reports whether pid, the row's own unreaped child, is waitable as an exited process, without
// reaping it: waitid with WEXITED, WNOHANG and WNOWAIT, which leaves the child waitable. The kernel posts the exit
// note before the process is waitable, so only this establishes a settled exit. It neither signals nor uses the
// group census; a call that fails returns its errno.
func pkdTWaitable(pid int) (bool, string, error) {
	// The SDK's siginfo_t is 104 bytes; the buffer is larger and zeroed, so that nothing waitable reads as a
	// zero process ID.
	var info [128]byte
	for {
		//nolint:staticcheck // x/sys offers no libSystem wrapper of waitid on macOS, and only waitid asks about one child without reaping it.
		_, _, errno := unix.Syscall6(unix.SYS_WAITID, pkdTWaitidPID, uintptr(pid), uintptr(unsafe.Pointer(&info[0])), unix.WEXITED|unix.WNOHANG|unix.WNOWAIT, 0, 0)
		if errno == unix.EINTR {
			continue
		}
		if errno != 0 {
			return false, "", errno
		}
		break
	}
	// si_code, si_pid and si_status follow si_signo and si_errno, each a 32-bit integer.
	code := int32(binary.NativeEndian.Uint32(info[8:12]))
	got := int32(binary.NativeEndian.Uint32(info[12:16]))
	status := int32(binary.NativeEndian.Uint32(info[20:24]))
	switch {
	case got == 0:
		return false, "not yet waitable", nil
	case int(got) != pid:
		return false, "", errors.New("waitid reported another process")
	}
	return true, fmt.Sprintf("waitable without reaping (waitid with WNOWAIT): code %d, status %d", code, status), nil
}

// pkdTExitWake registers, right after the start, a kernel note for the exit of pid, the row's own unreaped child
// (kqueue, EVFILT_PROC with NOTE_EXIT), used only to wake the row early: the returned function waits at most d
// for the note, and returns at once once it has arrived. It neither reaps nor signals; release closes the queue.
func pkdTExitWake(pid int) (func(d time.Duration), func(), error) {
	kq, err := unix.Kqueue()
	if err != nil {
		return nil, nil, err
	}
	var change unix.Kevent_t
	unix.SetKevent(&change, pid, unix.EVFILT_PROC, unix.EV_ADD|unix.EV_ONESHOT)
	change.Fflags = unix.NOTE_EXIT
	if _, err := unix.Kevent(kq, []unix.Kevent_t{change}, nil, nil); err != nil {
		_ = unix.Close(kq)
		return nil, nil, err
	}
	fired := false
	wake := func(d time.Duration) {
		if fired {
			time.Sleep(d)
			return
		}
		events := make([]unix.Kevent_t, 1)
		timeout := unix.NsecToTimespec(max(d, 0).Nanoseconds())
		if n, err := unix.Kevent(kq, nil, events, &timeout); err == nil && n == 1 {
			fired = true
		}
	}
	return wake, func() { _ = unix.Close(kq) }, nil
}
