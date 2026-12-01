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

//go:build process

package launch_test

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// containTPeerCredentials returns the kernel's user and process ID of a connected Unix socket peer.
func containTPeerCredentials(conn *net.UnixConn) (uid, pid int, err error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return 0, 0, err
	}
	var cred *unix.Xucred
	var peer int
	var credErr, pidErr error
	if err := raw.Control(func(fd uintptr) {
		cred, credErr = unix.GetsockoptXucred(int(fd), unix.SOL_LOCAL, unix.LOCAL_PEERCRED)
		peer, pidErr = unix.GetsockoptInt(int(fd), unix.SOL_LOCAL, unix.LOCAL_PEERPID)
	}); err != nil {
		return 0, 0, err
	}
	if credErr != nil || pidErr != nil {
		return 0, 0, errors.Join(credErr, pidErr)
	}
	if cred.Version != 0 {
		return 0, 0, errors.New("unexpected peer credential version")
	}
	return int(cred.Uid), peer, nil
}

// The Darwin proc_info system call lists a process's open descriptors. The numbers are those of <sys/syscall.h>,
// <sys/proc_info.h> and xnu's proc_info_private.h; the golang.org/x/sys module has no wrapper for the call.
const (
	containTSysProcInfo  = 336 // SYS_proc_info.
	containTCallPIDInfo  = 2   // PROC_INFO_CALL_PIDINFO.
	containTListFDs      = 1   // PROC_PIDLISTFDS.
	containTFDInfoLength = 8   // sizeof(struct proc_fdinfo): an int32 descriptor and a uint32 type.
)

// containTOpenSlots returns every open descriptor of this process from one complete kernel list. The kernel copies at
// most the buffer's capacity, so a list that fills its buffer may be truncated and is fetched again larger.
func containTOpenSlots() ([]int, error) {
	pid := uintptr(os.Getpid())
	estimate, _, errno := syscall.Syscall6(containTSysProcInfo, containTCallPIDInfo, pid, containTListFDs, 0, 0, 0)
	if errno != 0 {
		return nil, fmt.Errorf("size the descriptor list: %w", errno)
	}
	capacity := int(estimate)/containTFDInfoLength + 64
	for range 4 {
		buf := make([]byte, capacity*containTFDInfoLength)
		n, _, errno := syscall.Syscall6(containTSysProcInfo, containTCallPIDInfo, pid, containTListFDs, 0, uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)))
		if errno != 0 {
			return nil, fmt.Errorf("list descriptors: %w", errno)
		}
		if int(n) > len(buf) || int(n)%containTFDInfoLength != 0 {
			return nil, fmt.Errorf("malformed descriptor list of %d bytes", n)
		}
		if int(n) == len(buf) {
			capacity *= 2
			continue
		}
		slots := make([]int, 0, int(n)/containTFDInfoLength)
		for rec := buf[:n]; len(rec) > 0; rec = rec[containTFDInfoLength:] {
			slots = append(slots, int(int32(binary.NativeEndian.Uint32(rec))))
		}
		return slots, nil
	}
	return nil, errors.New("the descriptor list stayed truncated")
}

// containTFileID is the device, inode and mode of a stat result, as the native fixture reports them.
func containTFileID(st *syscall.Stat_t) (dev, ino uint64, mode uint32) {
	return uint64(uint32(st.Dev)), st.Ino, uint32(st.Mode)
}
