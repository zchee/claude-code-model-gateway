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

//go:build process && linux

package cli_test

import "golang.org/x/sys/unix"

// cliWTListening reports whether the socket fd listens. Linux answers through the SO_ACCEPTCONN socket option
// (socket(7)).
func cliWTListening(fd int) (bool, error) {
	accepting, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_ACCEPTCONN)
	if err != nil {
		return false, err
	}
	return accepting != 0, nil
}

// cliWTListens reports whether fd is a listening socket bound to 127.0.0.1:port. A socket whose SO_ACCEPTCONN query
// fails does not listen, so Linux leaves no candidate undecided and the error is always nil.
func cliWTListens(fd, port int) (bool, error) {
	if !cliWTBoundTo(fd, port) {
		return false, nil
	}
	accepting, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_ACCEPTCONN)
	return err == nil && accepting != 0, nil
}
