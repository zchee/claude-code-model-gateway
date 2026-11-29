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

package readiness_test

import (
	"net"
	"strconv"
	"syscall"
	"testing"
)

// sprTReservedAddress binds a TCP socket to a loopback port the system chooses and never listens on
// it. The socket does not ask for address reuse, so on Linux no other socket can bind that port while
// it is held, and a connection to the port is refused. The socket is closed when the row ends.
func sprTReservedAddress(t *testing.T) (authority string, ok bool) {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open the reserving socket: %v", err)
	}
	t.Cleanup(func() {
		if err := syscall.Close(fd); err != nil {
			t.Errorf("close the reserving socket: %v", err)
		}
	})
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatalf("bind the reserving socket to loopback: %v", err)
	}
	sa, err := syscall.Getsockname(fd)
	if err != nil {
		t.Fatalf("read the reserved address: %v", err)
	}
	in4, isInet4 := sa.(*syscall.SockaddrInet4)
	if !isInet4 || in4.Addr != [4]byte{127, 0, 0, 1} || in4.Port == 0 {
		t.Fatalf("test precondition: the reserving socket is bound to %#v, want 127.0.0.1 and a nonzero port", sa)
	}
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(in4.Port)), true
}
