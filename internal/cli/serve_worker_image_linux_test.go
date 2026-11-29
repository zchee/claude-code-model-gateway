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

//go:build linux

package cli_test

import (
	"errors"
	"fmt"
	"os"
	"strconv"

	"golang.org/x/sys/unix"
)

// cliWTImageKey names the inherited datagram socket on which a dedicated serve-worker invocation sends a descriptor
// for its own executable image, and cliWTImageIDKey the device and inode, as "device:inode", that the row process
// read from that socket when it parked it. Only the row process of TestServeShimRunsServeWorker sets them, on Linux.
const (
	cliWTImageKey   = "CLI_REAL_SERVE_WORKER_IMAGE_FD"
	cliWTImageIDKey = "CLI_REAL_SERVE_WORKER_IMAGE_ID"
)

// cliWTSendImage sends a descriptor for this process's own executable, opened through /proc/self/exe, on the socket
// cliWTImageKey names, then closes that socket. Before it sends or closes anything it checks that the descriptor is
// the endpoint the row process parked for it: a Unix datagram socket with the device and inode cliWTImageIDKey gives,
// whose peer is this process's parent under this user. A descriptor that fails any check is left untouched. The send
// does not block. The receiver learns the image from the descriptor and the sender from the kernel's credentials, so
// nothing in the message is this process's own account of itself; a failure is printed and the worker starts all
// the same.
func cliWTSendImage() {
	raw, ok := os.LookupEnv(cliWTImageKey)
	if !ok {
		return
	}
	fd, err := strconv.Atoi(raw)
	if err != nil || fd <= 2 || strconv.Itoa(fd) != raw {
		fmt.Fprintf(os.Stderr, "cli test binary: %s=%q is not a descriptor number\n", cliWTImageKey, raw)
		return
	}
	if err := cliWTCheckImageEndpoint(fd); err != nil {
		fmt.Fprintf(os.Stderr, "cli test binary: %s=%d is not the parked image socket: %v\n", cliWTImageKey, fd, err)
		return
	}
	defer func() { _ = unix.Close(fd) }()
	exe, err := unix.Open("/proc/self/exe", unix.O_PATH|unix.O_CLOEXEC, 0)
	if err != nil {
		fmt.Fprintf(os.Stderr, "cli test binary: open /proc/self/exe: %v\n", err)
		return
	}
	defer func() { _ = unix.Close(exe) }()
	if err := unix.Sendmsg(fd, []byte{1}, unix.UnixRights(exe), nil, unix.MSG_DONTWAIT); err != nil {
		fmt.Fprintf(os.Stderr, "cli test binary: send the executable image: %v\n", err)
	}
}

// cliWTCheckImageEndpoint checks, without changing it, that fd is a Unix datagram socket with the identity the row
// process announced, and that its peer is this process's parent running as this user.
func cliWTCheckImageEndpoint(fd int) error {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFSOCK {
		return errors.New("not a socket")
	}
	if want, got := os.Getenv(cliWTImageIDKey), fmt.Sprintf("%d:%d", st.Dev, st.Ino); want == "" || want != got {
		return fmt.Errorf("identity %s, announced %q", got, want)
	}
	kind, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_TYPE)
	if err != nil {
		return err
	}
	if kind != unix.SOCK_DGRAM {
		return fmt.Errorf("socket type %d, want a datagram socket", kind)
	}
	sa, err := unix.Getsockname(fd)
	if err != nil {
		return err
	}
	if _, ok := sa.(*unix.SockaddrUnix); !ok {
		return errors.New("not a Unix socket")
	}
	peer, err := unix.GetsockoptUcred(fd, unix.SOL_SOCKET, unix.SO_PEERCRED)
	if err != nil {
		return err
	}
	if int(peer.Pid) != os.Getppid() || int(peer.Uid) != os.Getuid() {
		return fmt.Errorf("peer pid %d uid %d, want the parent %d under uid %d", peer.Pid, peer.Uid, os.Getppid(), os.Getuid())
	}
	return nil
}
