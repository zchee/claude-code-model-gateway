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

package cli_test

import (
	"errors"
	"fmt"

	"golang.org/x/sys/unix"
)

// cliWTTCPListen is the TCP state of a listening socket, TCPS_LISTEN (xnu bsd/netinet/tcp_fsm.h:76).
const cliWTTCPListen = 1

// errCliWTNotStream marks a socket that is not a stream socket, which has no TCP state to ask for.
var errCliWTNotStream = errors.New("not a stream socket")

// cliWTListening reports whether the socket fd listens, for the descriptor inventory of a failure report. The query
// is asked only of an IPv4 socket; any other socket is reported as an error, not as a state.
func cliWTListening(fd int) (bool, error) {
	sa, err := unix.Getsockname(fd)
	if err != nil {
		return false, cliWTOpError("getsockname", fd, err)
	}
	if _, ok := sa.(*unix.SockaddrInet4); !ok {
		return false, errors.New("not an IPv4 socket")
	}
	return cliWTTCPListening(fd)
}

// cliWTListens reports whether fd is a listening socket bound to 127.0.0.1:port. A stream socket bound there whose
// TCP state the system did not answer is undecided: the error names the query, the descriptor and the errno.
func cliWTListens(fd, port int) (bool, error) {
	if !cliWTBoundTo(fd, port) {
		return false, nil
	}
	listening, err := cliWTTCPListening(fd)
	if errors.Is(err, errCliWTNotStream) {
		return false, nil
	}
	return listening, err
}

// cliWTTCPListening reports whether the IPv4 socket fd is a listening TCP socket. macOS does not implement the
// SO_ACCEPTCONN socket option and fails it with ENOPROTOOPT (xnu tests/sockopt_sol_socket.c:879-891). Its TCP layer
// reports the state of every TCP socket, a listening one included, through TCP_CONNECTION_INFO: the answer carries
// the socket's TCP state (bsd/netinet/tcp_usrreq.c:2931-2936 and 2059-2064), which listen sets to TCPS_LISTEN
// (tcp_usrreq.c:398 and 428). An IPv4 stream socket is TCP on macOS: the IPv4 domain has exactly one stream protocol
// (bsd/netinet/in_proto.c:141-143), and MPTCP sockets belong to their own domain (mp_proto.c:60).
func cliWTTCPListening(fd int) (bool, error) {
	typ, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_TYPE)
	if err != nil {
		return false, cliWTOpError("getsockopt(SOL_SOCKET, SO_TYPE)", fd, err)
	}
	if typ != unix.SOCK_STREAM {
		return false, errCliWTNotStream
	}
	info, err := unix.GetsockoptTCPConnectionInfo(fd, unix.IPPROTO_TCP, unix.TCP_CONNECTION_INFO)
	if err != nil {
		return false, cliWTOpError("getsockopt(IPPROTO_TCP, TCP_CONNECTION_INFO)", fd, err)
	}
	return info.State == cliWTTCPListen, nil
}

// cliWTOpError names the failed operation, the descriptor it was asked of and the errno's symbolic name.
func cliWTOpError(op string, fd int, err error) error {
	if errno, ok := errors.AsType[unix.Errno](err); ok && unix.ErrnoName(errno) != "" {
		return fmt.Errorf("descriptor %d: %s: %s (%w)", fd, op, unix.ErrnoName(errno), err)
	}
	return fmt.Errorf("descriptor %d: %s: %w", fd, op, err)
}
