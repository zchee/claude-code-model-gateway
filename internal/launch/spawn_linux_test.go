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
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"syscall"

	"golang.org/x/sys/unix"
)

// containTPeerCredentials returns the kernel's user and process ID of a connected Unix socket peer.
func containTPeerCredentials(conn *net.UnixConn) (uid, pid int, err error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return 0, 0, err
	}
	var cred *unix.Ucred
	var credErr error
	if err := raw.Control(func(fd uintptr) {
		cred, credErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	}); err != nil {
		return 0, 0, err
	}
	if credErr != nil {
		return 0, 0, credErr
	}
	return int(cred.Uid), int(cred.Pid), nil
}

// containTOpenSlots returns every open descriptor of this process from procfs, without the listing's own.
func containTOpenSlots() ([]int, error) {
	fd, err := unix.Open("/proc/self/fd", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	dir := os.NewFile(uintptr(fd), "/proc/self/fd")
	names, err := dir.Readdirnames(-1)
	if err := errors.Join(err, dir.Close()); err != nil {
		return nil, err
	}
	slots := make([]int, 0, len(names))
	for _, name := range names {
		slot, err := strconv.Atoi(name)
		if err != nil || slot < 0 || strconv.Itoa(slot) != name {
			return nil, fmt.Errorf("unexpected descriptor entry %q", name)
		}
		if slot != fd {
			slots = append(slots, slot)
		}
	}
	return slots, nil
}

// containTFileID is the device, inode and mode of a stat result, as the native fixture reports them.
func containTFileID(st *syscall.Stat_t) (dev, ino uint64, mode uint32) {
	return st.Dev, st.Ino, st.Mode
}
