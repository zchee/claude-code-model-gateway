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
	"bytes"
	"errors"
	"io"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

const (
	// swoTMutexLockFunc is the frame of a sync.Mutex acquisition as the pinned toolchain prints it.
	swoTMutexLockFunc = "sync.(*Mutex).Lock"
	// swoTMutexLockState is the scheduler wait state of a goroutine parked in sync.Mutex.Lock.
	swoTMutexLockState = "sync.Mutex.Lock"
	// swoTWaitGroupFunc is the frame of a sync.WaitGroup wait as the pinned toolchain prints it.
	swoTWaitGroupFunc = "sync.(*WaitGroup).Wait"
	// swoTWaitGroupState is the scheduler wait state of a goroutine parked in sync.WaitGroup.Wait.
	swoTWaitGroupState = "sync.WaitGroup.Wait"
	// swoTMaxStackWaitPolls bounds one poll loop waiting for a goroutine to return or park on a sync primitive.
	swoTMaxStackWaitPolls = 20_000
	// swoTMaxDumpBytes bounds the goroutine stack dump buffer.
	swoTMaxDumpBytes = 16 << 20
	// swoTAwaitBound is the hang protection ceiling when awaiting a signal channel in this file.
	swoTAwaitBound = 5 * time.Second
)

var (
	// swoTQueueEntry identifies the goroutine running a queued warning call in stack dumps.
	swoTQueueEntry = runtime.FuncForPC(reflect.ValueOf(swoTQueueCall).Pointer()).Name()
	// swoTEndEntry identifies the goroutine running endTaskWrites in stack dumps.
	swoTEndEntry = runtime.FuncForPC(reflect.ValueOf(swoTEndCall).Pointer()).Name()
)

// swoTCaller selects one of the supervisor's warning helpers under test.
type swoTCaller int

const (
	swoTCallerLogf swoTCaller = iota
	swoTCallerWarnLine
	swoTCallerWarnRemoval
	swoTCallerGuardianLine
	swoTCallerRunLogf
)

// call invokes the selected warning helper on s with deterministic test arguments.
func (c swoTCaller) call(s *shim) {
	switch c {
	case swoTCallerLogf:
		s.logf("model-gateway: queued %s %d\n", "warning", 7)
	case swoTCallerWarnLine:
		s.warnLine("could not retire the shim worker's birth record", errors.New("first\nsecond"))
	case swoTCallerWarnRemoval:
		s.warnRemoval("shim", errors.New("locked\nheld"))
	case swoTCallerGuardianLine:
		s.guardianLine("model-gateway: guardian queued warning\n")
	case swoTCallerRunLogf:
		s.runLogf("model-gateway: run %s\n", "note")
	}
}

// wantLine returns the single formatted line expected from call.
func (c swoTCaller) wantLine() string {
	switch c {
	case swoTCallerLogf:
		return "model-gateway: queued warning 7\n"
	case swoTCallerWarnLine:
		return "model-gateway: could not retire the shim worker's birth record: first; second\n"
	case swoTCallerWarnRemoval:
		return "model-gateway: could not remove the shim pid record: locked; held\n"
	case swoTCallerGuardianLine:
		return "model-gateway: guardian queued warning\n"
	case swoTCallerRunLogf:
		return "model-gateway: run note\n"
	default:
		return ""
	}
}

// swoTWriteGate holds one matching Write call inside swoTStderr until release closes.
type swoTWriteGate struct {
	enterEvent string
	exitEvent  string
	entered    chan struct{}
	release    <-chan struct{}
}

// swoTStderr records every Write and WriteString call on Stderr and optionally blocks selected Write calls.
type swoTStderr struct {
	mu           sync.Mutex
	gates        []swoTWriteGate
	nextGate     int
	writes       []string
	writeStrings []string
	events       []string
}

var _ io.StringWriter = (*swoTStderr)(nil)

// Write records the payload once released and returns len(p).
func (w *swoTStderr) Write(p []byte) (int, error) {
	w.mu.Lock()
	var gate *swoTWriteGate
	if w.nextGate < len(w.gates) {
		gate = &w.gates[w.nextGate]
		w.nextGate++
	}
	if gate != nil && gate.enterEvent != "" {
		w.events = append(w.events, gate.enterEvent)
	}
	w.mu.Unlock()

	if gate != nil {
		if gate.entered != nil {
			close(gate.entered)
		}
		if gate.release != nil {
			<-gate.release
		}
	}

	w.mu.Lock()
	w.writes = append(w.writes, string(p))
	if gate != nil && gate.exitEvent != "" {
		w.events = append(w.events, gate.exitEvent)
	}
	w.mu.Unlock()
	return len(p), nil
}

// WriteString records calls made through io.StringWriter instead of io.Writer.Write.
func (w *swoTStderr) WriteString(s string) (int, error) {
	w.mu.Lock()
	w.writeStrings = append(w.writeStrings, s)
	w.mu.Unlock()
	return len(s), nil
}

func (w *swoTStderr) recordEvent(ev string) {
	w.mu.Lock()
	w.events = append(w.events, ev)
	w.mu.Unlock()
}

func (w *swoTStderr) snapshot() (writes, writeStrings, events []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.writes), slices.Clone(w.writeStrings), slices.Clone(w.events)
}

// swoTActiveKind selects which writer holds s.stderrWrites while the queued warning waits.
type swoTActiveKind int

const (
	swoTActiveRunLogf swoTActiveKind = iota
	swoTActiveGuardianLine
)

// swoTGateCloseMode selects how the task write gate stops admitting while the warning is queued.
type swoTGateCloseMode int

const (
	swoTEndTaskWrites swoTGateCloseMode = iota
	swoTCloseWriteGate
	swoTDeadlineCutoff
)

// swoTSyncWait identifies the goroutine entry and scheduler wait state a stack poll waits for.
type swoTSyncWait struct {
	entry     string
	waitState string
	syncFunc  string
}

func swoTQueueCall(s *shim, caller swoTCaller, done chan struct{}) {
	defer close(done)
	caller.call(s)
}

func swoTEndCall(s *shim, w *swoTStderr, done chan struct{}) {
	defer close(done)
	s.endTaskWrites()
	if w != nil {
		w.recordEvent("endTaskWrites-returned")
	}
}

func swoTStartActive(s *shim, active swoTActiveKind, done chan struct{}) {
	go func() {
		defer close(done)
		switch active {
		case swoTActiveRunLogf:
			s.runLogf("model-gateway: active\n")
		case swoTActiveGuardianLine:
			s.guardianLine("model-gateway: active\n")
		}
	}()
}

// swoTAwaitClosed waits for ch to close within swoTAwaitBound and fails the test otherwise.
func swoTAwaitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	timer := time.NewTimer(swoTAwaitBound)
	defer timer.Stop()
	select {
	case <-ch:
		return
	case <-timer.C:
		select {
		case <-ch:
			return
		default:
			t.Fatalf("timed out after %v waiting for %s", swoTAwaitBound, what)
		}
	}
}

// swoTAwaitReturnOrSyncWait polls until done closes or a goroutine matching w is parked in w.waitState, and reports
// whether done closed.
func swoTAwaitReturnOrSyncWait(t *testing.T, done <-chan struct{}, w swoTSyncWait) bool {
	t.Helper()
	buf := make([]byte, 64<<10)
	var dump []byte
	for range swoTMaxStackWaitPolls {
		select {
		case <-done:
			return true
		default:
		}
		dump, buf = swoTGoroutineDump(buf)
		if swoTParkedOnSync(dump, w) {
			return false
		}
		runtime.Gosched()
	}
	t.Fatalf("after %d polls the goroutine entered at %s neither returned nor waited in %s (%s); last goroutine dump:\n%s",
		swoTMaxStackWaitPolls, w.entry, w.waitState, w.syncFunc, dump)
	return false
}

func swoTGoroutineDump(buf []byte) (dump, reuse []byte) {
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) || len(buf) >= swoTMaxDumpBytes {
			return buf[:n], buf
		}
		buf = make([]byte, min(2*len(buf), swoTMaxDumpBytes))
	}
}

func swoTParkedOnSync(dump []byte, w swoTSyncWait) bool {
	for g := range bytes.SplitSeq(dump, []byte("\n\n")) {
		header, stack, _ := bytes.Cut(g, []byte("\n"))
		if swoTWaitState(header) != w.waitState {
			continue
		}
		frames := swoTFrameFuncs(stack)
		if slices.Contains(frames, w.entry) && slices.Contains(frames, w.syncFunc) {
			return true
		}
	}
	return false
}

func swoTWaitState(header []byte) string {
	_, rest, ok := bytes.Cut(header, []byte(" ["))
	if !ok {
		return ""
	}
	end := bytes.IndexAny(rest, ",]")
	if end < 0 {
		return ""
	}
	return string(rest[:end])
}

func swoTFrameFuncs(stack []byte) []string {
	var funcs []string
	for line := range bytes.Lines(stack) {
		line = bytes.TrimRight(line, "\n")
		if len(line) == 0 || line[0] == '\t' || bytes.HasPrefix(line, []byte("created by ")) {
			continue
		}
		if open := bytes.LastIndexByte(line, '('); open > 0 && line[len(line)-1] == ')' {
			funcs = append(funcs, string(line[:open]))
		}
	}
	return funcs
}

func TestSharedWarningGateRefusalWhenQueued(t *testing.T) {
	tests := map[string]struct {
		caller    swoTCaller
		active    swoTActiveKind
		closeMode swoTGateCloseMode
	}{
		"error: logf queued behind active writer completes endTaskWrites without waiting and writes zero bytes": {
			caller:    swoTCallerLogf,
			active:    swoTActiveRunLogf,
			closeMode: swoTEndTaskWrites,
		},
		"error: warnLine queued behind active writer completes endTaskWrites without waiting and writes zero bytes": {
			caller:    swoTCallerWarnLine,
			active:    swoTActiveRunLogf,
			closeMode: swoTEndTaskWrites,
		},
		"error: warnRemoval queued behind active writer completes endTaskWrites without waiting and writes zero bytes": {
			caller:    swoTCallerWarnRemoval,
			active:    swoTActiveRunLogf,
			closeMode: swoTEndTaskWrites,
		},
		"error: logf queued behind active guardianLine when write gate closes writes zero bytes": {
			caller:    swoTCallerLogf,
			active:    swoTActiveGuardianLine,
			closeMode: swoTCloseWriteGate,
		},
		"error: warnLine queued behind active writer when write gate closes writes zero bytes": {
			caller:    swoTCallerWarnLine,
			active:    swoTActiveRunLogf,
			closeMode: swoTCloseWriteGate,
		},
		"error: warnRemoval queued behind active writer when write gate closes writes zero bytes": {
			caller:    swoTCallerWarnRemoval,
			active:    swoTActiveRunLogf,
			closeMode: swoTCloseWriteGate,
		},
		"error: logf queued behind active writer when stop deadline has elapsed writes zero bytes": {
			caller:    swoTCallerLogf,
			active:    swoTActiveRunLogf,
			closeMode: swoTDeadlineCutoff,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			activeEntered := make(chan struct{})
			activeRelease := make(chan struct{})
			var releaseOnce sync.Once
			releaseActive := func() { releaseOnce.Do(func() { close(activeRelease) }) }
			t.Cleanup(releaseActive)

			w := &swoTStderr{
				gates: []swoTWriteGate{{entered: activeEntered, release: activeRelease}},
			}
			s := &shim{lifetime: t.Context(), stderr: w}

			activeDone := make(chan struct{})
			t.Cleanup(func() {
				releaseActive()
				swoTAwaitClosed(t, activeDone, "active writer cleanup")
			})
			swoTStartActive(s, tt.active, activeDone)
			swoTAwaitClosed(t, activeEntered, "active writer to enter Stderr.Write")

			queuedDone := make(chan struct{})
			t.Cleanup(func() {
				releaseActive()
				swoTAwaitClosed(t, queuedDone, "queued warning cleanup")
			})
			go swoTQueueCall(s, tt.caller, queuedDone)
			if swoTAwaitReturnOrSyncWait(t, queuedDone, swoTSyncWait{
				entry:     swoTQueueEntry,
				waitState: swoTMutexLockState,
				syncFunc:  swoTMutexLockFunc,
			}) {
				t.Fatal("queued warning returned before stderrWrites was released")
			}

			switch tt.closeMode {
			case swoTEndTaskWrites:
				endDone := make(chan struct{})
				t.Cleanup(func() {
					releaseActive()
					swoTAwaitClosed(t, endDone, "endTaskWrites cleanup")
				})
				go swoTEndCall(s, nil, endDone)
				if !swoTAwaitReturnOrSyncWait(t, endDone, swoTSyncWait{
					entry:     swoTEndEntry,
					waitState: swoTWaitGroupState,
					syncFunc:  swoTWaitGroupFunc,
				}) {
					t.Error("endTaskWrites waited for stderrWrites to clear a queued warning")
				}
			case swoTCloseWriteGate:
				s.closeWriteGate()
			case swoTDeadlineCutoff:
				s.writes.mu.Lock()
				s.writes.cutLocked(time.Now().Add(-time.Second))
				s.writes.mu.Unlock()
			}

			releaseActive()
			swoTAwaitClosed(t, activeDone, "active writer to return")
			swoTAwaitClosed(t, queuedDone, "queued warning to return")
			if tt.closeMode != swoTEndTaskWrites {
				s.endTaskWrites()
			}

			writes, writeStrings, _ := w.snapshot()
			if diff := gocmp.Diff([]string{"model-gateway: active\n"}, writes); diff != "" {
				t.Errorf("Stderr.Write calls mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff([]string(nil), writeStrings); diff != "" {
				t.Errorf("Stderr.WriteString calls mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestSharedWarningOpenGateAdmissionOrder(t *testing.T) {
	tests := map[string]struct {
		caller swoTCaller
	}{
		"success: logf queued behind active writer takes admission before its single Write and releases before endTaskWrites returns": {
			caller: swoTCallerLogf,
		},
		"success: warnLine queued behind active writer takes admission before its single Write and releases before endTaskWrites returns": {
			caller: swoTCallerWarnLine,
		},
		"success: warnRemoval queued behind active writer takes admission before its single Write and releases before endTaskWrites returns": {
			caller: swoTCallerWarnRemoval,
		},
		"success: guardianLine queued behind active writer takes admission before its single Write and releases before endTaskWrites returns": {
			caller: swoTCallerGuardianLine,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			activeEntered := make(chan struct{})
			activeRelease := make(chan struct{})
			queuedEntered := make(chan struct{})
			queuedRelease := make(chan struct{})
			var activeOnce, queuedOnce sync.Once
			releaseActive := func() { activeOnce.Do(func() { close(activeRelease) }) }
			releaseQueued := func() { queuedOnce.Do(func() { close(queuedRelease) }) }
			t.Cleanup(func() {
				releaseActive()
				releaseQueued()
			})

			w := &swoTStderr{
				gates: []swoTWriteGate{
					{entered: activeEntered, release: activeRelease},
					{
						enterEvent: "queued-write-entered",
						exitEvent:  "queued-write-complete",
						entered:    queuedEntered,
						release:    queuedRelease,
					},
				},
			}
			s := &shim{lifetime: t.Context(), stderr: w}

			activeDone := make(chan struct{})
			t.Cleanup(func() {
				releaseActive()
				swoTAwaitClosed(t, activeDone, "active writer cleanup")
			})
			swoTStartActive(s, swoTActiveRunLogf, activeDone)
			swoTAwaitClosed(t, activeEntered, "active writer to enter Stderr.Write")

			queuedDone := make(chan struct{})
			t.Cleanup(func() {
				releaseActive()
				releaseQueued()
				swoTAwaitClosed(t, queuedDone, "queued warning cleanup")
			})
			go swoTQueueCall(s, tt.caller, queuedDone)
			if swoTAwaitReturnOrSyncWait(t, queuedDone, swoTSyncWait{
				entry:     swoTQueueEntry,
				waitState: swoTMutexLockState,
				syncFunc:  swoTMutexLockFunc,
			}) {
				t.Fatal("queued warning returned before stderrWrites was released")
			}

			releaseActive()
			swoTAwaitClosed(t, activeDone, "active writer to return")
			swoTAwaitClosed(t, queuedEntered, "queued warning to enter Stderr.Write")

			endDone := make(chan struct{})
			t.Cleanup(func() {
				releaseQueued()
				swoTAwaitClosed(t, endDone, "endTaskWrites cleanup")
			})
			go swoTEndCall(s, w, endDone)
			if swoTAwaitReturnOrSyncWait(t, endDone, swoTSyncWait{
				entry:     swoTEndEntry,
				waitState: swoTWaitGroupState,
				syncFunc:  swoTWaitGroupFunc,
			}) {
				t.Error("endTaskWrites returned before queued warning's Stderr.Write completed")
			} else {
				w.recordEvent("endTaskWrites-parked")
			}

			releaseQueued()
			swoTAwaitClosed(t, queuedDone, "queued warning to return")
			swoTAwaitClosed(t, endDone, "endTaskWrites to return after queued write")

			writes, writeStrings, events := w.snapshot()
			if diff := gocmp.Diff([]string{"model-gateway: active\n", tt.caller.wantLine()}, writes); diff != "" {
				t.Errorf("Stderr.Write calls mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff([]string(nil), writeStrings); diff != "" {
				t.Errorf("Stderr.WriteString calls mismatch (-want +got):\n%s", diff)
			}
			wantEvents := []string{
				"queued-write-entered",
				"endTaskWrites-parked",
				"queued-write-complete",
				"endTaskWrites-returned",
			}
			if diff := gocmp.Diff(wantEvents, events); diff != "" {
				t.Errorf("admission and write event order mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestSharedWarningDirectWrite(t *testing.T) {
	tests := map[string]struct {
		call       func(s *shim)
		wantWrites []string
	}{
		"success: logf calls Stderr.Write directly once when Stderr implements io.StringWriter": {
			call:       swoTCallerLogf.call,
			wantWrites: []string{swoTCallerLogf.wantLine()},
		},
		"success: warnLine calls Stderr.Write directly once when Stderr implements io.StringWriter": {
			call:       swoTCallerWarnLine.call,
			wantWrites: []string{swoTCallerWarnLine.wantLine()},
		},
		"success: warnLine with nil error writes nothing": {
			call: func(s *shim) { s.warnLine("ignored", nil) },
		},
		"success: warnRemoval calls Stderr.Write directly once when Stderr implements io.StringWriter": {
			call:       swoTCallerWarnRemoval.call,
			wantWrites: []string{swoTCallerWarnRemoval.wantLine()},
		},
		"success: warnRemoval with nil error writes nothing": {
			call: func(s *shim) { s.warnRemoval("shim", nil) },
		},
		"success: guardianLine calls Stderr.Write directly once when Stderr implements io.StringWriter": {
			call:       swoTCallerGuardianLine.call,
			wantWrites: []string{swoTCallerGuardianLine.wantLine()},
		},
		"success: runLogf calls Stderr.Write directly once when Stderr implements io.StringWriter": {
			call:       swoTCallerRunLogf.call,
			wantWrites: []string{swoTCallerRunLogf.wantLine()},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			w := &swoTStderr{}
			s := &shim{lifetime: t.Context(), stderr: w}
			tt.call(s)
			s.endTaskWrites()

			writes, writeStrings, _ := w.snapshot()
			if diff := gocmp.Diff(tt.wantWrites, writes); diff != "" {
				t.Errorf("Stderr.Write calls mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff([]string(nil), writeStrings); diff != "" {
				t.Errorf("Stderr.WriteString calls mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
