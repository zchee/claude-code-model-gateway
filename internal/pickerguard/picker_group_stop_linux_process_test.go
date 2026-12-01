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

package pickerguard

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"time"

	"golang.org/x/sys/unix"
)

// pkdTLeaderState returns the state letter of the leader's own entry in the process table, or why it could not
// be read. A missing entry is reported as such, never taken for an exited process.
func pkdTLeaderState(pid int) string {
	f, err := os.Open("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return "unreadable: " + pkdTErrno(err)
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, 4096))
	if err != nil {
		return "unreadable: " + pkdTErrno(err)
	}
	// The command name is in parentheses and may contain any byte; the state follows the last closing one.
	i := bytes.LastIndexByte(data, ')')
	if i < 0 || i+2 >= len(data) {
		return "unparsable"
	}
	return string(data[i+2])
}

// pkdTGroupCensus describes the process group the row's own unreaped leader leads by the leader's own entry
// only: counting the other members would read every process's entry.
func pkdTGroupCensus(pid int) string {
	return "leader state " + pkdTLeaderState(pid) + " (other members not counted on this system)"
}

// pkdTWaitable reports whether pid, the row's own unreaped child, is waitable as an exited process, without
// reaping it: waitid with WEXITED, WNOHANG and WNOWAIT, which leaves the child waitable. It neither signals nor
// uses the group census; a call that fails returns its errno.
func pkdTWaitable(pid int) (bool, string, error) {
	var info unix.Siginfo
	for {
		err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOHANG|unix.WNOWAIT, nil)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return false, "", err
		}
		break
	}
	// With WNOHANG and nothing waitable the kernel leaves the signal number zero.
	if info.Signo != int32(unix.SIGCHLD) {
		return false, "not yet waitable", nil
	}
	return true, fmt.Sprintf("waitable without reaping (waitid with WNOWAIT): code %d", info.Code), nil
}

// pkdTExitWake has no exit note to wait for on this system: the returned function sleeps d.
func pkdTExitWake(int) (func(d time.Duration), func(), error) {
	return time.Sleep, func() {}, nil
}
