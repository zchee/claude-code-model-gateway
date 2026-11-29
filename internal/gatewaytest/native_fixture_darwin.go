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

package gatewaytest

import (
	"errors"
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

// xucredVersion is XUCRED_VERSION of <sys/ucred.h>.
const xucredVersion = 0

// peerCredentials returns the effective user ID and process ID the kernel recorded for the connected peer.
func peerCredentials(conn *net.UnixConn) (uid, pid int, err error) {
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
	if cred.Version != xucredVersion {
		return 0, 0, errors.New("unexpected peer credential version")
	}
	return int(cred.Uid), peer, nil
}

// Darwin's dev_t is a signed 32-bit value; the fixture and the build recipe report its bit pattern.
func statIdentity(st *syscall.Stat_t) nativeFileIdentity {
	return nativeFileIdentity{mode: uint32(st.Mode), dev: uint64(uint32(st.Dev)), ino: st.Ino, rdev: uint64(uint32(st.Rdev)), uid: st.Uid, size: st.Size}
}
