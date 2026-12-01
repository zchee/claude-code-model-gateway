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

package gatewaytest

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// openProcessFDSlots returns every open descriptor of this process from procfs, and the descriptor of the listing
// itself, which the caller excludes.
func openProcessFDSlots() ([]int, int, error) {
	fd, err := unix.Open("/proc/self/fd", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, -1, err
	}
	dir := os.NewFile(uintptr(fd), "/proc/self/fd")
	names, err := dir.Readdirnames(-1)
	if err := errors.Join(err, dir.Close()); err != nil {
		return nil, -1, err
	}
	slots := make([]int, 0, len(names))
	for _, name := range names {
		slot, err := strconv.Atoi(name)
		if err != nil || slot < 0 || strconv.Itoa(slot) != name {
			return nil, -1, fmt.Errorf("unexpected descriptor entry %q", name)
		}
		slots = append(slots, slot)
	}
	return slots, fd, nil
}

func directParentPID(pid int) (int, error) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0, err
	}
	_, after, ok := bytes.CutLast(data, []byte{')'})
	if !ok {
		return 0, fmt.Errorf("malformed /proc/%d/stat", pid)
	}
	fields := strings.Fields(string(after))
	if len(fields) < 2 {
		return 0, fmt.Errorf("short /proc/%d/stat", pid)
	}
	ppid, err := strconv.Atoi(fields[1])
	if err != nil || ppid < 0 {
		return 0, fmt.Errorf("invalid parent process ID in /proc/%d/stat", pid)
	}
	return ppid, nil
}
