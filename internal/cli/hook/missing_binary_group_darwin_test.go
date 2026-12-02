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

//go:build process

package hook

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

const (
	hookaTCensusBound = time.Second
	hookaTCensusPause = 5 * time.Millisecond
)

// hookaTLoneZombieLeader accepts a refused group signal only when a kernel census of
// the group (kern.proc.pgrp), taken while the caller has not reaped the leader,
// lists exactly one member: the leader pid itself, a child of this process, in group
// pid, in the zombie state. XNU's group signal skips zombie members and answers EPERM
// when none can be signalled, so that census has nothing left alive. On XNU a child
// that just closed its descriptors inside exit1() can briefly appear as a lone owned
// leader in a non-zombie state while the signal still returns EPERM, so a lone owned
// leader is polled within hookaTCensusBound until it reaches zombie state. It returns
// the census on acceptance. Any other error is returned unchanged; a failed census or
// any other census returns the refusal with the members, each by pid, parent, group,
// command name and state, never by its arguments. The census reads; it neither reaps
// nor signals.
func hookaTLoneZombieLeader(err error, pid int) (string, error) {
	if !errors.Is(err, unix.EPERM) {
		return "", err
	}
	self := unix.Getpid()
	deadline := time.Now().Add(hookaTCensusBound)
	for {
		members, queryErr := unix.SysctlKinfoProcSlice("kern.proc.pgrp", pid)
		if queryErr != nil {
			return "", fmt.Errorf("%w; kern.proc.pgrp census: %w", err, queryErr)
		}
		descriptions := make([]string, 0, len(members))
		for _, p := range members {
			comm, _, _ := bytes.Cut(p.Proc.P_comm[:], []byte{0})
			state := fmt.Sprintf("state %d", p.Proc.P_stat)
			if p.Proc.P_stat == 5 { // SZOMB, sys/proc.h.
				state = "zombie"
			}
			descriptions = append(descriptions, fmt.Sprintf("pid %d parent %d group %d %q %s", p.Proc.P_pid, p.Eproc.Ppid, p.Eproc.Pgid, comm, state))
		}
		census := fmt.Sprintf("%d members [%s]", len(members), strings.Join(descriptions, ", "))
		if len(members) == 1 {
			p := members[0]
			if int(p.Proc.P_pid) == pid && int(p.Eproc.Ppid) == self && int(p.Eproc.Pgid) == pid {
				if p.Proc.P_stat == 5 { // SZOMB, sys/proc.h.
					return census, nil
				}
				if remaining := time.Until(deadline); remaining > 0 {
					time.Sleep(min(hookaTCensusPause, remaining))
					continue
				}
			}
		}
		return "", fmt.Errorf("%w; kern.proc.pgrp census is not this test's lone zombie leader: %s", err, census)
	}
}
