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

package serveshim

import (
	"sync"
	"time"
)

// writeGate admits the writes that the supervisor's tasks, timers and exit watchers make: journal records, warning
// lines, pid-record writes and removals and birth-record mutations. It stops admitting at the first of two events: it
// was closed, or the clock reached the stop's exit deadline installed in it. Once it refuses it never admits again, and
// its closer can wait for the writers it admitted before. The zero value is open and has no deadline.
//
// mu is held only to read or set closed and deadline, to read the clock and to count an admitted writer, never across a
// write, a wait, a signal or a hook. It is the last lock of every order it takes part in: the signal gate, then the
// supervisor's mu, then mu; publishMu, then mu; and nothing is locked while mu is held.
type writeGate struct {
	mu     sync.Mutex
	closed bool
	// deadline is the stop's exit deadline once installed: the kill instant of the stop's target plus exitWait. It is
	// zero until then and set at most once; from it on no writer is admitted, whether or not anything closed the gate.
	deadline time.Time
	// inside counts the writers admitted and not yet left. It is added to only under mu while the gate admits, and
	// waited for only once the gate is closed, so no admission races the wait.
	inside sync.WaitGroup
}

// beginTaskWrite admits one write of a task, a timer or an exit watcher to the supervisor-wide gate. It returns false,
// and nothing to call, once the gate is closed or the clock has reached the stop's exit deadline installed in it: the
// caller then writes nothing. Otherwise the caller writes and then calls leave, once; a further call of leave does
// nothing. It takes only the gate's own mutex, so it may be called with the supervisor's mu or publishMu held. The
// admission covers the write alone: no caller holds it across a probe, a wait for another task, a hook or another
// write's admission.
func (s *shim) beginTaskWrite() (leave func(), ok bool) {
	g := &s.writes
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed || (!g.deadline.IsZero() && !time.Now().Before(g.deadline)) {
		return nil, false
	}
	g.inside.Add(1)
	return sync.OnceFunc(g.inside.Done), true
}

// cutLocked installs deadline as the stop's exit deadline unless one is installed already; the caller holds g.mu.
func (g *writeGate) cutLocked(deadline time.Time) {
	if g.deadline.IsZero() {
		g.deadline = deadline
	}
}

// stopDeadline returns the stop's exit deadline installed in the gate, or the zero Time when none is.
func (s *shim) stopDeadline() time.Time {
	s.writes.mu.Lock()
	defer s.writes.mu.Unlock()
	return s.writes.deadline
}

// closeWriteGate closes the gate: no writer is admitted after it returns. Writers admitted before keep writing; it
// does not wait for them. Closing a closed gate does nothing.
func (s *shim) closeWriteGate() {
	s.writes.mu.Lock()
	s.writes.closed = true
	s.writes.mu.Unlock()
}

// endTaskWrites closes the gate and returns once every writer it admitted has left. A writer inside can only be
// prolonged by the write itself, a file system or a stderr that blocks.
func (s *shim) endTaskWrites() {
	s.closeWriteGate()
	s.writes.inside.Wait()
}

// record appends one lifecycle record for a task, a timer or an exit watcher through the write gate, and appends
// nothing once the gate refuses.
func (s *shim) record(event string, fields map[string]any) {
	leave, ok := s.beginTaskWrite()
	if !ok {
		return
	}
	defer leave()
	s.files.Record(event, fields)
}
