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

//go:build process && (darwin || linux)

package serveshim

import "sync/atomic"

// RestartProbe reads the worker slot of a supervisor Run built, in one critical section of the supervisor's mutex,
// for the external rows that drive that supervisor through its restart route. It learns the supervisor through
// SupervisorReady, before Run serves or launches anything, and never changes it.
type RestartProbe struct {
	s atomic.Pointer[shim]
}

// RestartSlot is the worker slot as one read of a RestartProbe found it.
type RestartSlot struct {
	// Ready reports that Run exposed its supervisor; every other member is zero until then.
	Ready   bool
	Stopped bool
	// Current is the pid of the current worker and Ending that of the worker whose exit cleanup has not finished;
	// 0 for none.
	Current, Ending int
	// Launching reports a launch under way.
	Launching bool
	// CrashTimer reports that the supervisor holds the timer of a crash-scheduled replacement, fired or not. A restart
	// that supersedes that replacement stops the timer and drops it.
	CrashTimer bool
	// Pending is the ticket of the pending start, 0 for none, and Immediate whether that start runs without the crash
	// pause.
	Pending   uint64
	Immediate bool
	// Action identifies the drain action a restart claimed for the current worker, nil for none: two reads of the same
	// action compare equal with ==, and reads of different actions do not. Deadline identifies that action's deadline
	// timer the same way, nil while it is not armed, and Expired reports that the deadline's expiry claimed the action.
	Action, Deadline any
	Expired          bool
}

// Install returns hooks with the probe's SupervisorReady. hooks must not set SupervisorReady itself.
func (p *RestartProbe) Install(hooks Hooks) Hooks {
	hooks.SupervisorReady = func(s *shim) { p.s.Store(s) }
	return hooks
}

// Read returns the worker slot as it is now.
func (p *RestartProbe) Read() RestartSlot {
	s := p.s.Load()
	if s == nil {
		return RestartSlot{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	slot := RestartSlot{
		Ready: true, Stopped: s.stopped, Launching: s.launching, CrashTimer: s.respawn != nil,
		Pending: s.pendingStart, Immediate: s.pendingImmediate,
	}
	if w := s.ending; w != nil {
		slot.Ending = w.pid
	}
	if w := s.current; w != nil {
		slot.Current = w.pid
		if a := w.restart; a != nil {
			slot.Action, slot.Expired = a, a.expired
			if a.deadline != nil {
				slot.Deadline = a.deadline
			}
		}
	}
	return slot
}
