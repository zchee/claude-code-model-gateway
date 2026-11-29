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

package serveshim_test

import (
	"fmt"

	"golang.org/x/sys/unix"
)

// fcpTTCPListen is the TCP state of a listening socket, TCPS_LISTEN (xnu bsd/netinet/tcp_fsm.h:76).
const fcpTTCPListen = 1

// fcpTListening reports whether the TCP socket fd listens. macOS does not implement the SO_ACCEPTCONN socket option
// and fails it with ENOPROTOOPT (xnu tests/sockopt_sol_socket.c:879-891); its TCP layer reports the state of every
// TCP socket, a listening one included, through TCP_CONNECTION_INFO: the answer carries the socket's TCP state
// (bsd/netinet/tcp_usrreq.c:2931-2936 and 2064), which listen sets to TCPS_LISTEN (tcp_usrreq.c:398 and 428). The
// IPv4 and IPv6 domains each have exactly one stream protocol, TCP, and both answer the query through tcp_ctloutput
// (bsd/netinet/in_proto.c:141-149, bsd/netinet6/in6_proto.c:188-196); MPTCP sockets belong to their own domain
// (mp_proto.c:60). So the query decides every IPv4 and IPv6 stream socket. The error of a failed query is returned
// with its descriptor; the caller decides what it means.
func fcpTListening(fd int) (bool, error) {
	info, err := unix.GetsockoptTCPConnectionInfo(fd, unix.IPPROTO_TCP, unix.TCP_CONNECTION_INFO)
	if err != nil {
		return false, fmt.Errorf("getsockopt(IPPROTO_TCP, TCP_CONNECTION_INFO) of descriptor %d: %w", fd, err)
	}
	return info.State == fcpTTCPListen, nil
}
