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
	"os"

	"golang.org/x/sys/unix"
)

// launchChoiceTZombie is the process state of one that ended and was not reaped (SZOMB).
const launchChoiceTZombie = 5

// launchChoiceTChildState observes, from the kernel's process table and without consuming a status, whether this
// process has no child, only live ones, or one that ended and was not reaped. It names no process and reads no
// arguments.
func launchChoiceTChildState() (launchChoiceTChildren, error) {
	procs, err := unix.SysctlKinfoProcSlice("kern.proc.all")
	if err != nil {
		return "", err
	}
	self, state := int32(os.Getpid()), launchChoiceTNoChild
	for _, p := range procs {
		switch {
		case p.Eproc.Ppid != self:
		case p.Proc.P_stat == launchChoiceTZombie:
			return launchChoiceTUnreapedChild, nil
		default:
			state = launchChoiceTLiveChild
		}
	}
	return state, nil
}
