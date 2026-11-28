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

// observeExit blocks until the child pid has exited, without reaping it: waitid with WNOWAIT leaves the exit status
// in place, so the child stays a zombie that pins its pid until its owner calls Wait. ECHILD, the kernel's answer that
// pid is not a child of this process, disproves ownership.
func observeExit(pid int) error {
	for {
		var info unix.Siginfo
		err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOWAIT, nil)
		switch {
		case errors.Is(err, unix.EINTR):
			continue
		case errors.Is(err, unix.ECHILD):
			return fmt.Errorf("%w: waitid for process %d: %w", errNotOwnChild, pid, err)
		case err != nil:
			return fmt.Errorf("waitid for process %d: %w", pid, err)
		}
		return nil
	}
}
