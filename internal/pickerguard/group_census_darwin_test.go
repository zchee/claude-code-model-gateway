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

//go:build darwin

package pickerguard

import (
	"fmt"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// Process states of an XNU process record (p_stat), from the SDK's sys/proc.h. The zombie state's number is the
// one the landed census check compares against (SZOMB); the other four are the states a process has before it exits.
const (
	groupCensusTIdle     int8 = 1 // SIDL: being created by fork.
	groupCensusTRunnable int8 = 2 // SRUN: currently runnable.
	groupCensusTSleeping int8 = 3 // SSLEEP: sleeping on an address.
	groupCensusTStopped  int8 = 4 // SSTOP: stopped for debugging or suspension.
	groupCensusTZombie   int8 = 5 // SZOMB: exited, awaiting collection by its parent.
)

// The process IDs of the rows. They are made up and never addressed: the census is built by hand, so no row reads
// or signals a real process.
const (
	groupCensusTLeader    = 4242 // The group's leader, whose group ID is its own process ID.
	groupCensusTSelf      = 1717 // The process that started the leader and asks for the census.
	groupCensusTOther     = 4243 // Another process ID.
	groupCensusTStranger  = 1718 // Another parent.
	groupCensusTElsewhere = 4300 // Another process group.
)

// groupCensusTResult is what groupCensus reports for one census.
type groupCensusTResult struct {
	Settled bool
	Pending bool
}

// groupCensusTMember is one census record with only the fields the census check reads set: the process ID, the
// parent's process ID, the process group ID and the process state.
func groupCensusTMember(pid, ppid, pgid int32, stat int8) unix.KinfoProc {
	var p unix.KinfoProc
	p.Proc.P_pid = pid
	p.Proc.P_stat = stat
	p.Eproc.Ppid = ppid
	p.Eproc.Pgid = pgid
	return p
}

// groupCensusTOwned is the leader itself, a child of the asking process, in its own group, in the given state.
func groupCensusTOwned(stat int8) unix.KinfoProc {
	return groupCensusTMember(groupCensusTLeader, groupCensusTSelf, groupCensusTLeader, stat)
}

// groupCensusTCall runs groupCensus and turns a panic into a failure of the calling row only.
func groupCensusTCall(t *testing.T, members []unix.KinfoProc) (got groupCensusTResult, ok bool) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("groupCensus panicked: %v", r)
			ok = false
		}
	}()
	settled, pending := groupCensus(members, groupCensusTLeader, groupCensusTSelf)
	return groupCensusTResult{Settled: settled, Pending: pending}, true
}

// groupCensusTString renders the fields of a census that the check reads, so that a failure names the census.
func groupCensusTString(members []unix.KinfoProc) string {
	if len(members) == 0 {
		return "no member"
	}
	parts := make([]string, 0, len(members))
	for _, p := range members {
		parts = append(parts, fmt.Sprintf("{pid %d ppid %d pgid %d stat %d}", p.Proc.P_pid, p.Eproc.Ppid, p.Eproc.Pgid, p.Proc.P_stat))
	}
	return strings.Join(parts, " ")
}

// TestGroupCensus decides how a census of the leader's process group, taken after the group signal failed with
// EPERM, is classified: only the lone owned leader as a zombie is settled, only the lone owned leader not yet a
// zombie is pending, and every other census is neither. The two results are never both true.
func TestGroupCensus(t *testing.T) {
	settled := groupCensusTResult{Settled: true}
	pending := groupCensusTResult{Pending: true}
	neither := groupCensusTResult{}
	tests := map[string]struct {
		members []unix.KinfoProc
		want    groupCensusTResult
	}{
		"success: the lone owned leader as a zombie is settled": {
			members: []unix.KinfoProc{groupCensusTOwned(groupCensusTZombie)},
			want:    settled,
		},
		"success: the lone owned leader being created is pending": {
			members: []unix.KinfoProc{groupCensusTOwned(groupCensusTIdle)},
			want:    pending,
		},
		"success: the lone owned leader runnable is pending": {
			members: []unix.KinfoProc{groupCensusTOwned(groupCensusTRunnable)},
			want:    pending,
		},
		"success: the lone owned leader sleeping is pending": {
			members: []unix.KinfoProc{groupCensusTOwned(groupCensusTSleeping)},
			want:    pending,
		},
		"success: the lone owned leader stopped is pending": {
			members: []unix.KinfoProc{groupCensusTOwned(groupCensusTStopped)},
			want:    pending,
		},
		"error: a census with no member is neither": {
			members: nil,
			want:    neither,
		},
		"error: the owned zombie leader and a running member are neither": {
			members: []unix.KinfoProc{
				groupCensusTOwned(groupCensusTZombie),
				groupCensusTMember(groupCensusTOther, groupCensusTLeader, groupCensusTLeader, groupCensusTRunnable),
			},
			want: neither,
		},
		"error: the owned zombie leader and another zombie member are neither": {
			members: []unix.KinfoProc{
				groupCensusTOwned(groupCensusTZombie),
				groupCensusTMember(groupCensusTOther, groupCensusTLeader, groupCensusTLeader, groupCensusTZombie),
			},
			want: neither,
		},
		"error: a lone zombie with another process ID is neither": {
			members: []unix.KinfoProc{groupCensusTMember(groupCensusTOther, groupCensusTSelf, groupCensusTLeader, groupCensusTZombie)},
			want:    neither,
		},
		"error: a lone running member with another process ID is neither": {
			members: []unix.KinfoProc{groupCensusTMember(groupCensusTOther, groupCensusTSelf, groupCensusTLeader, groupCensusTRunnable)},
			want:    neither,
		},
		"error: a lone zombie leader whose parent is not this process is neither": {
			members: []unix.KinfoProc{groupCensusTMember(groupCensusTLeader, groupCensusTStranger, groupCensusTLeader, groupCensusTZombie)},
			want:    neither,
		},
		"error: a lone running leader whose parent is not this process is neither": {
			members: []unix.KinfoProc{groupCensusTMember(groupCensusTLeader, groupCensusTStranger, groupCensusTLeader, groupCensusTRunnable)},
			want:    neither,
		},
		"error: a lone zombie leader in another group is neither": {
			members: []unix.KinfoProc{groupCensusTMember(groupCensusTLeader, groupCensusTSelf, groupCensusTElsewhere, groupCensusTZombie)},
			want:    neither,
		},
		"error: a lone running leader in another group is neither": {
			members: []unix.KinfoProc{groupCensusTMember(groupCensusTLeader, groupCensusTSelf, groupCensusTElsewhere, groupCensusTRunnable)},
			want:    neither,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, ok := groupCensusTCall(t, tt.members)
			if !ok {
				return
			}
			if got.Settled && got.Pending {
				t.Errorf("groupCensus reported both settled and pending for %s; the two are never both true", groupCensusTString(tt.members))
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("groupCensus(pid %d, self %d) (-want +got):\n%s\ncensus: %s", groupCensusTLeader, groupCensusTSelf, diff, groupCensusTString(tt.members))
			}
		})
	}
}
