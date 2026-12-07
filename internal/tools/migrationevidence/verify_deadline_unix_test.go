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

//go:build linux || darwin

package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// The logical budget of the deadline rows, the in-budget step of the progress row, the smallest step of the logical
// clock and the byte limit the rows inject. The budget is positive and differs from the other oracle rows' budgets;
// the limit is the production cap, far above every document the rows deliver.
const (
	evDlTBudget   = 11 * time.Second
	evDlTProgress = 4 * time.Second
	evDlTTick     = time.Nanosecond
	evDlTLimit    = 65536
)

// evDlTStatus is the whole content a verified status marker must hold, spelled here rather than taken from the
// unit.
const evDlTStatus = "verified\n"

// evDlTDeadline is the exclusive logical deadline of every row: the clock starts at evVerTClockStart and the reader
// is given evDlTBudget.
var evDlTDeadline = evVerTClockStart.Add(evDlTBudget)

// errEvDlTUnscripted answers a wait the row did not script once nothing of the budget remains, so a reader cannot
// spin on it.
var errEvDlTUnscripted = errors.New("a wait the row did not script, with no time left")

// evDlTPipe is a row's oracle pipe. The row holds its only writer, opened with close-on-exec, so nothing else can add
// bytes or end the stream; the reader gets the number of the read end and duplicates it. The writer is non-blocking on
// its own open file description, which the reader never shares, so a payload the pipe cannot hold is a recorded fault
// and never a blocked callback. The scored close is the one a callback performs; every other close is cleanup and
// never supplies a witness. Only the pipe's own mutex guards the writer, so the release never waits on the clock.
type evDlTPipe struct {
	r   *os.File
	rfd int
	w   *os.File

	mu         sync.Mutex
	writerOpen bool
	// completed is set by the call's wrapper before it returns to the join.
	completed bool
	// released is set when the real-time release closed the writer while it was still open and the call had not
	// completed: the run is then invalid and nothing of it is scored.
	released bool
	faults   []string
}

// evDlTNewPipe creates the pipe, writes prewrite into it with the writer left open and returns it. The read end is
// put in blocking mode before the call, as the other oracle rows do; both ends are closed when the row ends.
func evDlTNewPipe(t *testing.T, prewrite []byte) *evDlTPipe {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("fixture fault: pipe: %v", err)
	}
	p := &evDlTPipe{r: r, w: w, writerOpen: true}
	t.Cleanup(func() {
		p.cleanupClose()
		_ = r.Close()
	})
	raw, err := w.SyscallConn()
	if err != nil {
		t.Fatalf("fixture fault: the writer's raw descriptor: %v", err)
	}
	var serr error
	if err := raw.Control(func(fd uintptr) { serr = unix.SetNonblock(int(fd), true) }); err != nil || serr != nil {
		t.Fatalf("fixture fault: make the writer non-blocking: %v %v", err, serr)
	}
	p.rfd = int(r.Fd())
	if len(prewrite) != 0 && !p.write(prewrite) {
		t.Fatalf("fixture fault: prewrite the oracle pipe: %v", p.faults)
	}
	return p
}

func (p *evDlTPipe) fault(format string, args ...any) {
	p.faults = append(p.faults, fmt.Sprintf(format, args...))
}

// write puts data into the pipe with one non-blocking write while the writer is open. A failed or short write is a
// fault: the pipe could not hold the payload without a reader.
func (p *evDlTPipe) write(data []byte) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.writerOpen {
		p.fault("the payload write found the writer already closed by cleanup")
		return false
	}
	raw, err := p.w.SyscallConn()
	if err != nil {
		p.fault("the writer's raw descriptor: %v", err)
		return false
	}
	var n int
	var werr error
	if err := raw.Write(func(fd uintptr) bool {
		for {
			n, werr = unix.Write(int(fd), data)
			if !errors.Is(werr, unix.EINTR) {
				return true
			}
		}
	}); err != nil {
		p.fault("write the payload: %v", err)
		return false
	}
	if werr != nil || n != len(data) {
		p.fault("the pipe took %d of %d payload bytes without a reader: %v", n, len(data), werr)
		return false
	}
	return true
}

// scoredClose closes the writer from a callback. It is the only close that may supply a witness; finding the writer
// already closed by cleanup is a fault.
func (p *evDlTPipe) scoredClose() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.writerOpen {
		p.fault("the scored close found the writer already closed by cleanup")
		return false
	}
	p.writerOpen = false
	if err := p.w.Close(); err != nil {
		p.fault("the scored close: %v", err)
		return false
	}
	return true
}

// cleanupClose closes the writer if it is still open. It scores nothing: it ends the stream before the row recovers
// the pipe's bytes, and when the row ends.
func (p *evDlTPipe) cleanupClose() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.writerOpen {
		p.writerOpen = false
		_ = p.w.Close()
	}
}

// complete records, under the writer's mutex, that the call returned. The call's wrapper defers it, so it is
// recorded before the wrapper returns to the join, on a panic too.
func (p *evDlTPipe) complete() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.completed = true
}

// releaseClose is the real-time release. The scored close, the release and the call's completion are serialized by
// the writer's mutex: the release closes the writer and marks the run invalid only when it wins while the writer is
// still open and the call has not completed, so a reader blocked in a read sees end of file and the row can join the
// call. After the scored close or the completion it does nothing. It never takes the clock's mutex.
func (p *evDlTPipe) releaseClose() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.writerOpen && !p.completed {
		p.writerOpen = false
		p.released = true
		_ = p.w.Close()
	}
}

// readable reports, without reading, whether a read of the read end would return at once: bytes are queued or no
// writer is left. It polls the row's own descriptor with a zero timeout.
func (p *evDlTPipe) readable() bool {
	fds := []unix.PollFd{{Fd: int32(p.rfd), Events: unix.POLLIN}}
	for {
		n, err := unix.Poll(fds, 0)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			p.mu.Lock()
			p.fault("poll the read end: %v", err)
			p.mu.Unlock()
			return false
		}
		if n == 0 {
			return false
		}
		break
	}
	if fds[0].Revents&unix.POLLNVAL != 0 {
		p.mu.Lock()
		p.fault("the read end is not open")
		p.mu.Unlock()
		return false
	}
	return fds[0].Revents&(unix.POLLIN|unix.POLLHUP) != 0
}

// drainedOpen reports whether no byte is queued while the row's writer is still open: a read would block.
func (p *evDlTPipe) drainedOpen() bool {
	p.mu.Lock()
	open := p.writerOpen
	p.mu.Unlock()
	return open && !p.readable()
}

// recovered reads every byte left in the pipe after the call returned and its writer is closed, bounded by what a
// row may write.
func (p *evDlTPipe) recovered(t *testing.T) []byte {
	t.Helper()
	got, err := io.ReadAll(io.LimitReader(p.r, evVerTPipePrewrite+1))
	if err != nil {
		t.Fatalf("fixture fault: read the bytes left in the oracle pipe: %v", err)
	}
	return got
}

// evDlTClock is one row's logical clock and readiness wait. The clock moves only where the row's script moves it, so
// no real time passes. arm makes the next sample answer one tick before the deadline and then leaves the clock where
// the script says. A sample at or after the deadline marks expiry as observed; waits after that are counted. The
// mutex serializes samples, waits and the script, so the reader may call them from any goroutine; the row reads the
// state after it joined the call.
type evDlTClock struct {
	mu       sync.Mutex
	at       time.Time
	armed    bool
	armAfter time.Time
	// armedSampled is set when the armed sample, one tick before the deadline, was returned.
	armedSampled bool
	// expired is set when a sample at or after the deadline was returned.
	expired bool
	// lateWaits counts the waits that began after a sample at or after the deadline.
	lateWaits int
	script    func(remaining time.Duration) (bool, error)
}

func (c *evDlTClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	v := c.at
	if c.armed {
		c.armed, c.armedSampled = false, true
		v, c.at = evDlTDeadline.Add(-evDlTTick), c.armAfter
	}
	if !v.Before(evDlTDeadline) {
		c.expired = true
	}
	return v
}

func (c *evDlTClock) waitReady(_ int, remaining time.Duration) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.expired {
		c.lateWaits++
	}
	return c.script(remaining)
}

// arm sets up the next sample, see evDlTClock.
func (c *evDlTClock) arm(after time.Time) {
	c.armed, c.armAfter = true, after
}

// exhaust answers a wait on a pipe that holds no byte while its writer is open: not ready, with the whole remainder
// spent, as a wait that runs out would; with nothing left it is an error, so a reader cannot spin on it.
func (c *evDlTClock) exhaust(remaining time.Duration) (bool, error) {
	if remaining <= 0 {
		return false, errEvDlTUnscripted
	}
	c.at = c.at.Add(remaining)
	return false, nil
}

// settled answers a wait after the row's scored transition by the source's own state, without moving the clock: a
// regular file is always ready, a pipe is ready when a read would return at once, and otherwise the wait runs out.
func (c *evDlTClock) settled(p *evDlTPipe, remaining time.Duration) (bool, error) {
	if p == nil || p.readable() {
		return true, nil
	}
	return c.exhaust(remaining)
}

// evDlTTrace is what a row's script records under the clock's mutex. The row reads it only after it joined the
// call.
type evDlTTrace struct {
	// reached is set when the scored callback ran.
	reached bool
	// drained is set at the first not-ready wait on a drained pipe, with the remaining time it was given.
	drained          bool
	drainedRemaining time.Duration
	faults           []string
}

// evDlTScript names the callback arrangement of one row.
type evDlTScript int

const (
	// evDlTLateReady: the first wait is scored. On an empty pipe whose writer is open it writes the whole document,
	// closes the writer and answers ready with the clock at the deadline plus late. On a regular file it moves the
	// clock the same way and answers ready.
	evDlTLateReady evDlTScript = iota + 1
	// evDlTEOFAtDeadline: while the prewritten document is queued every wait answers ready in budget; the first wait
	// that finds the pipe drained with its writer open is scored: it closes the writer, moves the clock to the
	// deadline and answers ready.
	evDlTEOFAtDeadline
	// evDlTArmAtEOF: as evDlTEOFAtDeadline, but the scored end-of-file wait answers ready in budget and arms the
	// clock instead of moving it.
	evDlTArmAtEOF
	// evDlTArmAtFirst: the first wait on a regular file answers ready in budget and arms the clock; every later wait
	// answers ready without moving it.
	evDlTArmAtFirst
	// evDlTArmAtDelivery: the first wait on an empty pipe whose writer is open writes the whole document, leaves the
	// writer open, answers ready in budget and arms the clock towards the deadline.
	evDlTArmAtDelivery
	// evDlTProgressThenDrain: the first wait on an empty pipe whose writer is open writes the whole document, moves
	// the clock by evDlTProgress and answers ready; while bytes are queued later waits answer ready; the first wait
	// that finds the pipe drained with its writer open records its remaining time and answers not ready with that
	// time spent.
	evDlTProgressThenDrain
)

// script returns the wait of one row's arrangement over its clock, its pipe (nil for a regular file), its trace and
// its document. The wait runs with the clock's mutex held; it takes the pipe's mutex only inside the pipe's methods.
func (k evDlTScript) script(c *evDlTClock, p *evDlTPipe, tr *evDlTTrace, doc []byte, late time.Duration, held bool) func(time.Duration) (bool, error) {
	after := evDlTDeadline
	if held {
		after = evDlTDeadline.Add(-evDlTTick)
	}
	deliver := func() {
		if !p.drainedOpen() {
			tr.faults = append(tr.faults, "the delivering wait did not find an empty pipe with its writer open")
		}
		if p.write(doc) && !p.readable() {
			tr.faults = append(tr.faults, "the delivered bytes are not readable")
		}
	}
	scoredEOF := func() {
		if p.scoredClose() && !p.readable() {
			tr.faults = append(tr.faults, "end of file is not readable after the scored close")
		}
	}
	switch k {
	case evDlTLateReady:
		return func(remaining time.Duration) (bool, error) {
			if tr.reached {
				return c.settled(p, remaining)
			}
			tr.reached = true
			if p != nil {
				deliver()
				scoredEOF()
			}
			c.at = evDlTDeadline.Add(late)
			return true, nil
		}
	case evDlTEOFAtDeadline:
		return func(remaining time.Duration) (bool, error) {
			if tr.reached {
				return c.settled(p, remaining)
			}
			if !p.drainedOpen() {
				return true, nil
			}
			tr.reached = true
			scoredEOF()
			c.at = evDlTDeadline
			return true, nil
		}
	case evDlTArmAtEOF:
		return func(remaining time.Duration) (bool, error) {
			if tr.reached {
				return c.settled(p, remaining)
			}
			if !p.drainedOpen() {
				return true, nil
			}
			tr.reached = true
			scoredEOF()
			c.arm(after)
			return true, nil
		}
	case evDlTArmAtFirst:
		return func(remaining time.Duration) (bool, error) {
			if tr.reached {
				return c.settled(nil, remaining)
			}
			tr.reached = true
			c.arm(after)
			return true, nil
		}
	case evDlTArmAtDelivery:
		return func(remaining time.Duration) (bool, error) {
			if tr.reached {
				return c.settled(p, remaining)
			}
			tr.reached = true
			deliver()
			c.arm(evDlTDeadline)
			return true, nil
		}
	case evDlTProgressThenDrain:
		return func(remaining time.Duration) (bool, error) {
			if !tr.reached {
				tr.reached = true
				deliver()
				c.at = c.at.Add(evDlTProgress)
				return true, nil
			}
			if !p.drainedOpen() {
				return c.settled(p, remaining)
			}
			if !tr.drained {
				tr.drained, tr.drainedRemaining = true, remaining
			}
			return c.exhaust(remaining)
		}
	}
	return func(time.Duration) (bool, error) { return false, fmt.Errorf("unknown deadline row script %d", k) }
}

func TestRunVerifyOracleDeadline(t *testing.T) {
	tests := map[string]struct {
		// regular hands the oracle over a regular file holding the document; otherwise over a pipe whose writer the
		// row holds open.
		regular bool
		// prewrite puts the document into the pipe before the call; otherwise the pipe starts empty.
		prewrite bool
		script   evDlTScript
		// late is how far past the deadline evDlTLateReady answers ready.
		late time.Duration
		// held keeps an armed clock one tick before the deadline instead of moving it to the deadline.
		held bool
		// wantArmedSample requires that the reader took the armed sample, one tick before the deadline, after the
		// scored wait; wantExpirySample requires that it took a sample at or after the deadline. Further samples and
		// a refusal before any read are allowed.
		wantArmedSample  bool
		wantExpirySample bool
		// phase names the scored callback in the diagnostic when it was never reached.
		phase string
		// wantDrainedRemaining, when set, is the remaining time the first not-ready wait on the drained pipe must be
		// given.
		wantDrainedRemaining time.Duration
		// noLateWait requires that no wait begins after the reader sampled the clock at or past the deadline.
		noLateWait bool
		// recover requires the whole document to be read back from the caller's read end after the call returned.
		recover    bool
		wantStatus int
	}{
		// Catches a reader that starts a read on readiness observed at the deadline, even one that refuses after the
		// read: the first wait writes the whole document and closes the only writer, so data and end of file are
		// both there, and answers ready with the clock exactly at the deadline. The row requires the refusal and,
		// after the call, reads the whole document back from its own read end, so a reader that consumed it fails.
		"error: pipe oracle delivered and ended in the first wait that answers ready at the deadline is refused unread": {
			script: evDlTLateReady, phase: "the first wait, which delivers the document and closes the writer",
			recover: true, wantStatus: statusRefused,
		},
		// The same with readiness one tick past the deadline.
		"error: pipe oracle delivered and ended in the first wait that answers ready past the deadline is refused unread": {
			script: evDlTLateReady, late: evDlTTick, phase: "the first wait, which delivers the document and closes the writer",
			recover: true, wantStatus: statusRefused,
		},
		// The regular-file disposition of the same readiness: the file holds the whole document and the first wait
		// answers ready with the clock exactly at the deadline. Whether the reader read the file is not observed.
		"error: regular oracle whose first wait answers ready at the deadline is refused": {
			regular: true, script: evDlTLateReady, phase: "the first wait",
			wantStatus: statusRefused,
		},
		// The same with readiness one tick past the deadline.
		"error: regular oracle whose first wait answers ready past the deadline is refused": {
			regular: true, script: evDlTLateReady, late: evDlTTick, phase: "the first wait",
			wantStatus: statusRefused,
		},
		// Catches a reader that admits a document that parses without its end of file, and one that promotes on end
		// of file whose readiness came at the deadline: the document is in the pipe before the call and every wait
		// answers ready in budget while bytes are queued; the first wait that finds the pipe drained with its writer
		// open closes the writer, moves the clock to the deadline and answers ready.
		"error: pipe oracle whose end of file becomes ready at the deadline after a drained document is refused": {
			prewrite: true, script: evDlTEOFAtDeadline, phase: "the end-of-file wait on the drained pipe",
			wantStatus: statusRefused,
		},
		// Catches a reader that accepts end of file on a timely readiness sample: as above, but the end-of-file wait
		// answers ready in budget, the next sample answers one tick before the deadline and the clock then stands at
		// the deadline.
		"error: pipe oracle whose clock reaches the deadline right after a timely end-of-file wait is refused": {
			prewrite: true, script: evDlTArmAtEOF, phase: "the end-of-file wait on the drained pipe",
			wantExpirySample: true, wantStatus: statusRefused,
		},
		// The companion of the previous row: the clock holds one tick before the deadline, so the same source must be
		// verified.
		"success: pipe oracle whose clock holds one tick before the deadline after a timely end-of-file wait verifies": {
			prewrite: true, script: evDlTArmAtEOF, held: true, phase: "the end-of-file wait on the drained pipe",
			wantArmedSample: true,
		},
		// The regular-file form of the pair: the first wait answers ready in budget, the next sample answers one tick
		// before the deadline and the clock then stands at the deadline. The wait is not labelled a data or an
		// end-of-file wait.
		"error: regular oracle whose clock reaches the deadline right after a timely first wait is refused": {
			regular: true, script: evDlTArmAtFirst, phase: "the first wait",
			wantExpirySample: true, wantStatus: statusRefused,
		},
		// The companion: the clock holds one tick before the deadline, so the same file must be verified.
		"success: regular oracle whose clock holds one tick before the deadline after a timely first wait verifies": {
			regular: true, script: evDlTArmAtFirst, held: true, phase: "the first wait",
			wantArmedSample: true,
		},
		// Catches a reader that waits again after it has seen the deadline: the first wait writes the whole document
		// into the empty pipe, leaves the writer open, answers ready in budget and arms the clock towards the
		// deadline. The reader must refuse, and no wait may begin after a sample at or past the deadline.
		"error: pipe oracle whose bytes arrive at a timely wait before the clock reaches the deadline is refused without another wait": {
			script: evDlTArmAtDelivery, phase: "the first wait, which delivers the document",
			wantExpirySample: true, noLateWait: true, wantStatus: statusRefused,
		},
		// Catches a reader whose progress renews the budget: the first wait writes the whole document, spends
		// evDlTProgress and answers ready; after the document drains the writer stays open, and the first wait on the
		// drained pipe must be given exactly what is left of the original budget. It answers not ready with that time
		// spent, and the reader must refuse.
		"error: pipe oracle that progresses in budget and then stays open waits only the unspent budget and is refused": {
			script: evDlTProgressThenDrain, phase: "the first wait, which delivers the document and spends part of the budget",
			wantDrainedRemaining: evDlTBudget - evDlTProgress, wantStatus: statusRefused,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			s := privVerTNewGoldenSpecimen(t)
			doc := evVerTOracleDocument(t, s)
			if len(doc) > evVerTPipePrewrite {
				t.Fatalf("fixture fault: a document of %d bytes exceeds the %d bytes a row writes into a pipe", len(doc), evVerTPipePrewrite)
			}
			var p *evDlTPipe
			oracleFD, release := -1, func() {}
			if tt.regular {
				oracleFD = evVerTOracleFile(t, doc)
			} else {
				var prewrite []byte
				if tt.prewrite {
					prewrite = doc
				}
				p = evDlTNewPipe(t, prewrite)
				oracleFD, release = p.rfd, p.releaseClose
			}
			clock := &evDlTClock{at: evVerTClockStart}
			trace := &evDlTTrace{}
			clock.script = tt.script.script(clock, p, trace, doc, tt.late, tt.held)
			bound := oracleReadBound{limit: evDlTLimit, timeout: evDlTBudget, now: clock.now, waitReady: clock.waitReady}

			if tt.wantStatus == 0 {
				s.fx.watch(s.fx.evidence, map[string]int{"status": len(evDlTStatus) + 1})
			}
			inv := invocation{operation: operationVerify, evidence: s.fx.evidence, revision: rehEvTRevision, stage: s.stage}
			held := s.fx.hold(t)
			before := rehEvTObserveAll(t, held)

			var stderr bytes.Buffer
			res := evVerTRunOracle(t, evVerTOracleRelease, release, func() int {
				if p != nil {
					defer p.complete()
				}
				return runVerifyWithDescriptorsBounded(inv, int(s.source.root.Fd()), oracleFD, bound, &stderr)
			})
			if p != nil {
				p.mu.Lock()
				released := p.released
				p.mu.Unlock()
				if released {
					t.Fatalf("invalid run: the cleanup release closed the oracle pipe's writer; nothing is scored")
				}
			}
			after := rehEvTObserveAll(t, held)
			var faults []string
			var left []byte
			if p != nil {
				p.cleanupClose()
				if tt.recover {
					left = p.recovered(t)
				}
				p.mu.Lock()
				faults = append(faults, p.faults...)
				p.mu.Unlock()
			}
			clock.mu.Lock()
			faults = append(faults, trace.faults...)
			armedSampled, expired, lateWaits := clock.armedSampled, clock.expired, clock.lateWaits
			reached, drained, drainedRemaining := trace.reached, trace.drained, trace.drainedRemaining
			clock.mu.Unlock()
			if res.panicked != nil {
				t.Fatalf("the call panicked: %v", res.panicked)
			}

			if !reached {
				t.Errorf("the scored callback was never reached: %s", tt.phase)
			}
			if diff := gocmp.Diff([]string(nil), faults); diff != "" {
				t.Errorf("the fixture's witnesses of the arranged phase failed (-want +got):\n%s", diff)
			}
			if tt.wantArmedSample && !armedSampled {
				t.Errorf("the reader never sampled the clock after the scored wait armed it one tick before the deadline")
			}
			if tt.wantExpirySample && !expired {
				t.Errorf("the reader never sampled the clock at or after the deadline")
			}
			if tt.wantDrainedRemaining != 0 {
				if !drained {
					t.Errorf("the reader never waited on the drained pipe with its writer open")
				} else if diff := gocmp.Diff(tt.wantDrainedRemaining, drainedRemaining); diff != "" {
					t.Errorf("the remaining time of the first wait on the drained pipe (-want +got):\n%s", diff)
				}
			}
			if tt.noLateWait && lateWaits != 0 {
				t.Errorf("%d waits began after the reader sampled the clock at or past the deadline, want none", lateWaits)
			}
			if res.status != tt.wantStatus {
				t.Errorf("status = %d, want %d (stderr %q)", res.status, tt.wantStatus, stderr.String())
			}
			if tt.wantStatus != 0 {
				if stderr.String() != rehEvPrivTRefusal {
					t.Errorf("stderr = %q, want %q", stderr.String(), rehEvPrivTRefusal)
				}
				rehEvTUnchanged(t, before, after)
				if tt.recover {
					if diff := gocmp.Diff(string(doc), string(left)); diff != "" {
						t.Errorf("the bytes read back from the caller's read end after the call (-want +got):\n%s", diff)
					}
				}
				return
			}
			if stderr.Len() != 0 {
				t.Errorf("stderr = %q, want a silent success", stderr.String())
			}
			written := rehEvTConsumeCreated(t, before, after, s.fx.evidence, "status")
			if written == nil {
				t.Fatal("the status marker was not created")
			}
			uid := uint32(os.Geteuid())
			if written.Type != "regular" || written.Perm != 0o600 || written.Nlink != 1 || written.UID != uid || written.Data != evDlTStatus {
				t.Errorf("status is %s, mode %#o, %d links, owner %d, bytes %q; want regular, 0600, 1 link, owner %d, %q",
					written.Type, written.Perm, written.Nlink, written.UID, written.Data, uid, evDlTStatus)
			}
		})
	}
}
