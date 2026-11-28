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

package release

import "golang.org/x/sys/unix"

// leaderExited reports whether the child pid has exited, without consuming its wait status: the child stays a
// zombie that holds its process and group IDs until it is reaped.
func leaderExited(pid int) (bool, error) {
	var info unix.Siginfo
	err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOWAIT|unix.WNOHANG, nil)
	return info.Signo != 0, err
}

// signalGroup sends signal to the process group -group.
func signalGroup(group int, signal unix.Signal) error { return unix.Kill(group, signal) }

// renameNoReplace renames from to to within the directory dirfd and fails with EEXIST instead of replacing an
// existing entry, so the destination never shows anything but the complete file.
func renameNoReplace(dirfd int, from, to string) error {
	return unix.Renameat2(dirfd, from, dirfd, to, unix.RENAME_NOREPLACE)
}
