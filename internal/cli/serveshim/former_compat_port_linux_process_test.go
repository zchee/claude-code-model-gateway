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

package serveshim_test

import (
	"fmt"

	"golang.org/x/sys/unix"
)

// fcpTListening reports whether the socket fd listens, from its SO_ACCEPTCONN option, which Linux documents as whether
// the socket was marked to accept connections with listen (socket(7)). The error of a failed query is returned with
// its descriptor; the caller decides what it means.
func fcpTListening(fd int) (bool, error) {
	v, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_ACCEPTCONN)
	if err != nil {
		return false, fmt.Errorf("getsockopt(SOL_SOCKET, SO_ACCEPTCONN) of descriptor %d: %w", fd, err)
	}
	return v != 0, nil
}
