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

package serveshim

import (
	"errors"
	"fmt"

	"golang.org/x/sys/unix"
)

// childExited reports whether the direct child pid, which this process has not reaped, has exited. waitid with
// WNOWAIT observes the exit without consuming it, so the child stays unreaped and its process ID stays its own, and
// WNOHANG returns at once when it has not exited. An interrupted call reports that no exit was observed. ECHILD, the
// kernel's answer that pid is not a child of this process, disproves ownership: that error wraps errNotOwnChild.
func childExited(pid int) (bool, error) {
	var info unix.Siginfo
	err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOWAIT|unix.WNOHANG, nil)
	switch {
	case errors.Is(err, unix.EINTR):
		return false, nil
	case errors.Is(err, unix.ECHILD):
		return false, fmt.Errorf("%w: waitid for process %d: %w", errNotOwnChild, pid, err)
	case err != nil:
		return false, fmt.Errorf("waitid for process %d: %w", pid, err)
	}
	return info.Signo != 0, nil
}
