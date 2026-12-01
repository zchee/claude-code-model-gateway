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

package gatewaytest

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"

	"golang.org/x/sys/unix"
)

func directChildPIDs() ([]int, error) {
	first, err := readDarwinChildrenSnapshot()
	if err != nil {
		return nil, err
	}
	second, err := readDarwinChildrenSnapshot()
	if err != nil {
		return nil, err
	}
	if !slices.Equal(first, second) {
		return nil, errors.New("unstable direct child set during process table observation")
	}
	return first, nil
}

func readDarwinChildrenSnapshot() ([]int, error) {
	procs, err := unix.SysctlKinfoProcSlice("kern.proc.all")
	if err != nil {
		return nil, err
	}
	if len(procs) == 0 {
		return nil, errors.New("empty kern.proc.all process table snapshot")
	}

	self := int32(os.Getpid())
	selfCount := 0
	seen := make(map[int]struct{})
	for _, p := range procs {
		if p.Proc.P_pid == self {
			selfCount++
			if p.Eproc.Ppid == self {
				return nil, fmt.Errorf("process %d listed itself as its own parent", self)
			}
			continue
		}
		if p.Eproc.Ppid != self {
			continue
		}
		// Include all direct children regardless of P_stat, including unreaped SZOMB zombies.
		pid := int(p.Proc.P_pid)
		if pid <= 0 {
			return nil, fmt.Errorf("invalid child PID %d in kern.proc.all snapshot", pid)
		}
		if _, dup := seen[pid]; dup {
			return nil, fmt.Errorf("duplicate child PID %d in kern.proc.all snapshot", pid)
		}
		seen[pid] = struct{}{}
	}
	if selfCount != 1 {
		return nil, fmt.Errorf("incomplete or ambiguous kern.proc.all snapshot: caller PID %d appeared %d times", self, selfCount)
	}

	return slices.Sorted(maps.Keys(seen)), nil
}
