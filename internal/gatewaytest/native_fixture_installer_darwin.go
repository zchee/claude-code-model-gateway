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

package gatewaytest

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// The Darwin proc_info system call lists a process's open descriptors. The numbers are those of <sys/syscall.h>,
// <sys/proc_info.h> and xnu's proc_info_private.h; the golang.org/x/sys module has no wrapper for the call.
const (
	darwinSysProcInfo  = 336 // SYS_proc_info.
	darwinCallPIDInfo  = 2   // PROC_INFO_CALL_PIDINFO.
	darwinListFDs      = 1   // PROC_PIDLISTFDS.
	darwinFDInfoLength = 8   // sizeof(struct proc_fdinfo): an int32 descriptor and a uint32 type.
)

// openProcessFDSlots returns every open descriptor of this process from one complete kernel list. The kernel copies
// at most the buffer's capacity, so a list that fills its buffer may be truncated and is fetched again larger.
func openProcessFDSlots() ([]int, int, error) {
	pid := uintptr(os.Getpid())
	estimate, _, errno := syscall.Syscall6(darwinSysProcInfo, darwinCallPIDInfo, pid, darwinListFDs, 0, 0, 0)
	if errno != 0 {
		return nil, -1, fmt.Errorf("size the descriptor list: %w", errno)
	}
	capacity := int(estimate)/darwinFDInfoLength + 64
	for range 4 {
		buf := make([]byte, capacity*darwinFDInfoLength)
		n, _, errno := syscall.Syscall6(darwinSysProcInfo, darwinCallPIDInfo, pid, darwinListFDs, 0, uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)))
		if errno != 0 {
			return nil, -1, fmt.Errorf("list descriptors: %w", errno)
		}
		if int(n) > len(buf) || int(n)%darwinFDInfoLength != 0 {
			return nil, -1, fmt.Errorf("malformed descriptor list of %d bytes", n)
		}
		if int(n) == len(buf) {
			capacity *= 2
			continue
		}
		slots := make([]int, 0, int(n)/darwinFDInfoLength)
		for rec := buf[:n]; len(rec) > 0; rec = rec[darwinFDInfoLength:] {
			slots = append(slots, int(int32(binary.NativeEndian.Uint32(rec))))
		}
		return slots, -1, nil
	}
	return nil, -1, errors.New("the descriptor list stayed truncated")
}

func directParentPID(pid int) (int, error) {
	kp, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return 0, err
	}
	if int(kp.Proc.P_pid) != pid {
		return 0, fmt.Errorf("sysctl returned process %d for %d", kp.Proc.P_pid, pid)
	}
	return int(kp.Eproc.Ppid), nil
}
