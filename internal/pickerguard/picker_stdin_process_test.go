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

//go:build process && (linux || darwin)

package pickerguard

import (
	"bufio"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// pickSTRealAttempts bounds how often the control's real poll is repeated when a signal of the runner interrupts
// it, so that only the row's script decides what the observation sees.
const pickSTRealAttempts = 100

// pickSTStep is one poll of a row's script. A step with err returns it in place of a poll; a step with revents
// reports that state without polling; any other step polls the row's pipe for real. advance moves the row's
// clock forward during the call, so the observation sees that much of its time used by the poll.
type pickSTStep struct {
	err     error
	revents int16
	advance time.Duration
}

// pickSTPoller is the poll and the clock of one observation. It takes the steps of its script in order, records
// the timeout of every call, and fails the row at once on a call that asks to wait or that goes beyond its
// script, so that a wrong observation that waits or retries without end stops at a named assertion.
type pickSTPoller struct {
	t      *testing.T
	script []pickSTStep
	clock  time.Time
	calls  int
}

// now is the observation's clock: it moves only when a step advances it.
func (p *pickSTPoller) now() time.Time {
	return p.clock
}

// poll stands in for unix.Poll.
func (p *pickSTPoller) poll(fds []unix.PollFd, timeout int) (int, error) {
	p.calls++
	if timeout != 0 {
		p.t.Fatalf("poll %d asked to wait %d ms; the observation must sample without waiting", p.calls, timeout)
	}
	if p.calls > len(p.script) {
		p.t.Fatalf("attempt guard: poll %d is beyond the row's script of %d polls", p.calls, len(p.script))
	}
	step := p.script[p.calls-1]
	p.clock = p.clock.Add(step.advance)
	switch {
	case step.err != nil:
		return 0, step.err
	case step.revents != 0:
		fds[0].Revents = step.revents
		return 1, nil
	}
	for range pickSTRealAttempts {
		n, err := unix.Poll(fds, 0)
		if !errors.Is(err, unix.EINTR) {
			return n, err
		}
	}
	p.t.Fatalf("fixture precondition not established, no verdict: the real poll of the row's pipe was interrupted %d times in a row", pickSTRealAttempts)
	return 0, nil
}

// pickSTObservation is what one observation gave and how many polls it made.
type pickSTObservation struct {
	State string
	Polls int
}

// TestPickerStdinObservation decides how the stand-in observes its standard input when it answers, through the
// observation it calls, on a private pipe of this process: an interrupted poll is made again only while the
// stand-in's deadline leaves time, and never waits; any other failure is reported as an error; open, end of
// input and unread data are told apart. The interruptions are poll results this test returns in place of a poll;
// no signal is sent and the process's own standard input is not touched.
func TestPickerStdinObservation(t *testing.T) {
	interrupted := "error: " + unix.EINTR.Error() + ", with no time left before the stand-in's deadline to poll again"
	polled := pickSTStep{}
	tests := map[string]struct {
		buffered string        // bytes the reader already holds
		written  string        // bytes written to the pipe and not read
		closed   bool          // the pipe's writer is closed before the observation
		left     time.Duration // the deadline, from the clock at the call
		script   []pickSTStep
		want     pickSTObservation
	}{
		// Catches an observation that reports a single interrupted poll as the state of its input.
		"success: an interrupted first poll is made again and sees the open, empty pipe": {
			left:   time.Second,
			script: []pickSTStep{{err: unix.EINTR}, polled},
			want:   pickSTObservation{State: "open", Polls: 2},
		},
		// Catches an observation that polls more than once without an interruption.
		"success: a poll that is not interrupted sees the open, empty pipe once": {
			left:   time.Second,
			script: []pickSTStep{polled},
			want:   pickSTObservation{State: "open", Polls: 1},
		},
		// Catches a deadline check before the first poll: the stand-in may reach its answer with its deadline
		// spent waiting for its peer, and it still samples its input once.
		"success: a deadline already passed does not prevent the first poll": {
			left:   -time.Second,
			script: []pickSTStep{polled},
			want:   pickSTObservation{State: "open", Polls: 1},
		},
		// Catches a poll error other than an interruption that is retried, or reported as another error.
		"error: a poll error other than an interruption is reported without another poll": {
			left:   time.Second,
			script: []pickSTStep{{err: unix.ENOMEM}, polled},
			want:   pickSTObservation{State: "error: " + unix.ENOMEM.Error(), Polls: 1},
		},
		// Catches retries that ignore the deadline, a deadline renewed by each interruption, and an
		// interruption at the deadline accepted as open input.
		"error: interruptions that use up the stand-in's remaining time end the observation with an error": {
			left: time.Second,
			script: []pickSTStep{
				{err: unix.EINTR, advance: 400 * time.Millisecond},
				{err: unix.EINTR, advance: 400 * time.Millisecond},
				{err: unix.EINTR, advance: 400 * time.Millisecond},
				polled,
			},
			want: pickSTObservation{State: interrupted, Polls: 3},
		},
		// Catches a poll made after the deadline has passed.
		"error: an interruption that ends at the deadline is not followed by another poll": {
			left:   time.Second,
			script: []pickSTStep{{err: unix.EINTR, advance: time.Second}, polled},
			want:   pickSTObservation{State: interrupted, Polls: 1},
		},
		// Catches end of input reported as open input or as data.
		"success: a pipe whose writer has closed is end of input": {
			closed: true,
			left:   time.Second,
			script: []pickSTStep{polled},
			want:   pickSTObservation{State: "eof", Polls: 1},
		},
		// Catches unread data on the pipe reported as open input or as end of input.
		"success: a byte written and not yet read is data": {
			written: "x",
			left:    time.Second,
			script:  []pickSTStep{polled},
			want:    pickSTObservation{State: "data", Polls: 1},
		},
		// Catches data the reader buffered after the initialize line reported from the pipe's state instead.
		"success: data the reader already holds is data, without a poll": {
			buffered: "x",
			left:     time.Second,
			script:   nil,
			want:     pickSTObservation{State: "data", Polls: 0},
		},
		// Catches a read that fails on a readable input reported as end of input.
		"error: a readable state whose read fails is an error, not end of input": {
			left:   time.Second,
			script: []pickSTStep{{revents: unix.POLLIN}},
			want:   pickSTObservation{State: "error: read: " + unix.EAGAIN.Error(), Polls: 1},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// os.Pipe opens both ends close-on-exec, and both are released on every path from here on, a fatal
			// one included. Closing an end a row already closed only returns an error, which is ignored.
			readEnd, writeEnd, err := os.Pipe()
			if err != nil {
				t.Fatalf("pipe: %v", err)
			}
			t.Cleanup(func() {
				_ = readEnd.Close()
				_ = writeEnd.Close()
			})
			// Fd leaves the descriptor in blocking mode; a read of the empty pipe must fail at once instead.
			readFD := int(readEnd.Fd())
			if err := unix.SetNonblock(readFD, true); err != nil {
				t.Fatalf("nonblocking read end: %v", err)
			}
			if tt.written != "" {
				if n, err := writeEnd.WriteString(tt.written); err != nil || n != len(tt.written) {
					t.Fatalf("writing %q to the pipe: wrote %d bytes: %v", tt.written, n, err)
				}
			}
			if tt.closed {
				if err := writeEnd.Close(); err != nil {
					t.Fatalf("closing the writer: %v", err)
				}
			}
			reader := bufio.NewReader(strings.NewReader(tt.buffered))
			if tt.buffered != "" {
				if _, err := reader.Peek(len(tt.buffered)); err != nil {
					t.Fatalf("filling the reader: %v", err)
				}
			}
			start := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
			poller := &pickSTPoller{t: t, script: tt.script, clock: start}

			state := pickTStdinState(reader, readFD, start.Add(tt.left), poller.now, poller.poll)

			got := pickSTObservation{State: state, Polls: poller.calls}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("observation of the pipe (-want +got):\n%s", diff)
			}
		})
	}
}
