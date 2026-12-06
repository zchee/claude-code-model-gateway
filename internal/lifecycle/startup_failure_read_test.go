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

//go:build unix

package lifecycle_test

import (
	"context"
	json "encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
)

// sfrTCap is the size of the largest whole serialized startup-failure record the bounded lookup accepts: a record of
// this many bytes is decoded, one of a byte more is not. How many bytes the lookup consumes, at most sfrTCap+1, is not
// observable through these rows.
const sfrTCap = 65536

// sfrTFile is the startup-failure record's name in the state directory.
const sfrTFile = "shim-supervisor-failure.txt"

// errSfrTCallerGone is the cause a test gives its caller's end, so that its retention can be checked.
var errSfrTCallerGone = errors.New("the caller of the lookup went away")

// errSfrTCallerDeadline is the cause a test gives its caller's own deadline.
var errSfrTCallerDeadline = errors.New("the caller's own deadline passed")

// sfrTState returns a fresh state directory and the files over it.
func sfrTState(t *testing.T) (string, lifecycle.Files) {
	t.Helper()
	state := filepath.Join(t.TempDir(), "state")
	if err := os.MkdirAll(state, 0o700); err != nil {
		t.Fatal(err)
	}
	return state, lifecycle.Files{StateDir: state}
}

// sfrTRecord returns the bytes the supervisor's writer produces for a record, padding its message with 'x' until the
// whole record is exactly size bytes when size is positive.
func sfrTRecord(t *testing.T, pid int, generation, message string, size int) []byte {
	t.Helper()
	encode := func(message string) []byte {
		b, err := json.Marshal(struct {
			PID        int    `json:"supervisorPid"`
			Generation string `json:"generation"`
			Message    string `json:"message"`
		}{pid, generation, message})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	b := encode(message)
	if size <= 0 {
		return b
	}
	if len(b) > size {
		t.Fatalf("fixture error: a record of %d bytes cannot be shrunk to %d", len(b), size)
	}
	b = encode(message + strings.Repeat("x", size-len(b)))
	if len(b) != size {
		t.Fatalf("fixture error: the padded record is %d bytes, not %d", len(b), size)
	}
	return b
}

func sfrTWrite(t *testing.T, state string, data []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(state, sfrTFile), data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// sfrTOutcome classifies one answer of the lookup. A nil error is "match". Otherwise it lists, joined by "+", every
// class the answer shows: "message-with-error" for a message beside an error, "no-match" for ErrNoStartupFailure,
// "cutoff" for ErrStartupFailureCutoff, "deadline" for context.DeadlineExceeded and "canceled" for context.Canceled;
// "other" when it shows none. Rows compare the whole list, so an answer that claims two outcomes, or a cutoff without
// its DeadlineExceeded, never passes.
func sfrTOutcome(msg string, err error) string {
	if err == nil {
		return "match"
	}
	var classes []string
	for _, c := range []struct {
		name string
		ok   bool
	}{
		{"message-with-error", msg != ""},
		{"no-match", errors.Is(err, lifecycle.ErrNoStartupFailure)},
		{"cutoff", errors.Is(err, lifecycle.ErrStartupFailureCutoff)},
		{"deadline", errors.Is(err, context.DeadlineExceeded)},
		{"canceled", errors.Is(err, context.Canceled)},
	} {
		if c.ok {
			classes = append(classes, c.name)
		}
	}
	if len(classes) == 0 {
		return "other"
	}
	return strings.Join(classes, "+")
}

// TestStartupFailureWithinMatchesExactLifetime decides which records the bounded lookup takes for a failure of the
// asked process: only one naming the exact process number and the exact nonempty generation, read whole within the
// byte bound, while the caller is live and before the deadline.
func TestStartupFailureWithinMatchesExactLifetime(t *testing.T) {
	const pid, generation, message = 41, "0123456789abcdef0123456789abcdef", "owned failure"
	cap1 := func(t *testing.T) []byte {
		// The first sfrTCap bytes are a whole matching record; one more byte follows. A reader that keeps only the
		// first sfrTCap bytes would take it.
		return append(sfrTRecord(t, pid, generation, message, sfrTCap), '\n')
	}
	tests := map[string]struct {
		// write prepares the state directory; nil leaves no record.
		write func(t *testing.T, state string, f lifecycle.Files)
		pid   int
		gen   string
		// want is the outcome class; wantMsg is the message of a match.
		want    string
		wantMsg string
	}{
		"success: the exact process and generation return the recorded cause": {
			write: func(t *testing.T, _ string, f lifecycle.Files) {
				g := generation
				if err := f.WriteStartupFailure(pid, &g, message); err != nil {
					t.Fatal(err)
				}
			},
			pid: pid, gen: generation, want: "match", wantMsg: message,
		},
		"success: a matching record of exactly the byte bound is read whole": {
			write: func(t *testing.T, state string, _ lifecycle.Files) {
				sfrTWrite(t, state, sfrTRecord(t, pid, generation, message, sfrTCap))
			},
			pid: pid, gen: generation, want: "match",
			wantMsg: message + strings.Repeat("x", sfrTCap-len(sfrTRecord(t, pid, generation, message, 0))),
		},
		"error: no record is no match": {
			pid: pid, gen: generation, want: "no-match",
		},
		"error: a record of another process is no match": {
			write: func(t *testing.T, _ string, f lifecycle.Files) {
				g := generation
				if err := f.WriteStartupFailure(pid+1, &g, message); err != nil {
					t.Fatal(err)
				}
			},
			pid: pid, gen: generation, want: "no-match",
		},
		"error: a record of another generation is no match": {
			write: func(t *testing.T, _ string, f lifecycle.Files) {
				g := "fedcba9876543210fedcba9876543210"
				if err := f.WriteStartupFailure(pid, &g, message); err != nil {
					t.Fatal(err)
				}
			},
			pid: pid, gen: generation, want: "no-match",
		},
		"error: an empty asked generation matches no record": {
			write: func(t *testing.T, _ string, f lifecycle.Files) {
				g := generation
				if err := f.WriteStartupFailure(pid, &g, message); err != nil {
					t.Fatal(err)
				}
			},
			pid: pid, gen: "", want: "no-match",
		},
		"error: a record without a generation does not match an asked generation": {
			write: func(t *testing.T, _ string, f lifecycle.Files) {
				if err := f.WriteStartupFailure(pid, nil, message); err != nil {
					t.Fatal(err)
				}
			},
			pid: pid, gen: generation, want: "no-match",
		},
		"error: a matching record one byte over the bound is not a match": {
			write: func(t *testing.T, state string, _ lifecycle.Files) {
				sfrTWrite(t, state, sfrTRecord(t, pid, generation, message, sfrTCap+1))
			},
			pid: pid, gen: generation, want: "no-match",
		},
		"error: a whole matching record within the bound followed by one more byte is not a match": {
			write: func(t *testing.T, state string, _ lifecycle.Files) { sfrTWrite(t, state, cap1(t)) },
			pid:   pid, gen: generation, want: "no-match",
		},
		"error: a malformed record is not a match": {
			write: func(t *testing.T, state string, _ lifecycle.Files) {
				sfrTWrite(t, state, []byte(`{"supervisorPid":41,`))
			},
			pid: pid, gen: generation, want: "no-match",
		},
		"error: a record whose generation is the empty string does not match an asked generation": {
			write: func(t *testing.T, state string, _ lifecycle.Files) {
				sfrTWrite(t, state, sfrTRecord(t, pid, "", message, 0))
			},
			pid: pid, gen: generation, want: "no-match",
		},
		"error: a record that is not a regular file is no match": {
			write: func(t *testing.T, state string, _ lifecycle.Files) {
				if err := os.Mkdir(filepath.Join(state, sfrTFile), 0o700); err != nil {
					t.Fatal(err)
				}
			},
			pid: pid, gen: generation, want: "no-match",
		},
		"success: a short matching record followed by a line feed is read": {
			write: func(t *testing.T, state string, _ lifecycle.Files) {
				sfrTWrite(t, state, append(sfrTRecord(t, pid, generation, message, 0), '\n'))
			},
			pid: pid, gen: generation, want: "match", wantMsg: message,
		},
		"success: a matching record and its line feed that together fill the byte bound are read": {
			write: func(t *testing.T, state string, _ lifecycle.Files) {
				sfrTWrite(t, state, append(sfrTRecord(t, pid, generation, message, sfrTCap-1), '\n'))
			},
			pid: pid, gen: generation, want: "match",
			wantMsg: message + strings.Repeat("x", sfrTCap-1-len(sfrTRecord(t, pid, generation, message, 0))),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			state, f := sfrTState(t)
			if tt.write != nil {
				tt.write(t, state, f)
			}
			msg, err := f.StartupFailureWithin(t.Context(), time.Now().Add(time.Minute), tt.pid, tt.gen)
			got := sfrTOutcome(msg, err)
			if got != tt.want || msg != tt.wantMsg {
				t.Fatalf("StartupFailureWithin(%d, %q) = (%.80q, %v), class %s; want (%.80q), class %s", tt.pid, tt.gen, msg, err, got, tt.wantMsg, tt.want)
			}
		})
	}
}

// TestStartupFailureWithinRefusesEndedCallerOrBudget decides the answers of a lookup whose caller or deadline had
// already ended when it was asked, on the real clock: the caller's end with its cause first, then the deadline, and
// neither is ever a match or a no match, whatever the record holds.
func TestStartupFailureWithinRefusesEndedCallerOrBudget(t *testing.T) {
	const pid, generation = 41, "0123456789abcdef0123456789abcdef"
	tests := map[string]struct {
		record bool
		// cancel ends the caller with errSfrTCallerGone before the call; callerDeadline gives the caller a deadline
		// that has passed instead.
		cancel, callerDeadline bool
		// past puts the supplied deadline a second in the past instead of a minute ahead.
		past bool
		want string
		// cause requires the caller's cause in the error.
		cause bool
	}{
		"error: a caller that ended before the lookup gets its own cause, not the recorded match": {
			record: true, cancel: true, want: "canceled", cause: true,
		},
		"error: a caller that ended before the lookup gets its own cause, not no match": {
			cancel: true, want: "canceled", cause: true,
		},
		"error: a passed deadline with a live caller is a cutoff, not the recorded match": {
			record: true, past: true, want: "cutoff+deadline",
		},
		"error: a passed deadline with a live caller is a cutoff, not no match": {
			past: true, want: "cutoff+deadline",
		},
		"error: an ended caller wins over a passed deadline": {
			record: true, cancel: true, past: true, want: "canceled", cause: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			state, f := sfrTState(t)
			if tt.record {
				sfrTWrite(t, state, sfrTRecord(t, pid, generation, "owned failure", 0))
			}
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			if tt.cancel {
				cancel(errSfrTCallerGone)
			}
			deadline := time.Now().Add(time.Minute)
			if tt.past {
				deadline = time.Now().Add(-time.Second)
			}
			msg, err := f.StartupFailureWithin(ctx, deadline, pid, generation)
			if got := sfrTOutcome(msg, err); got != tt.want {
				t.Fatalf("StartupFailureWithin = (%q, %v), class %s; want class %s", msg, err, got, tt.want)
			}
			if tt.cause && !errors.Is(err, errSfrTCallerGone) {
				t.Fatalf("StartupFailureWithin error %v does not keep the caller's cause %v", err, errSfrTCallerGone)
			}
		})
	}

	t.Run("error: the caller's own passed deadline is the caller's end, not the lookup's cutoff", func(t *testing.T) {
		state, f := sfrTState(t)
		sfrTWrite(t, state, sfrTRecord(t, pid, generation, "owned failure", 0))
		ctx, cancel := context.WithDeadlineCause(t.Context(), time.Now().Add(-time.Second), errSfrTCallerDeadline)
		defer cancel()
		msg, err := f.StartupFailureWithin(ctx, time.Now().Add(time.Minute), pid, generation)
		if got := sfrTOutcome(msg, err); got != "deadline" || !errors.Is(err, errSfrTCallerDeadline) {
			t.Fatalf("StartupFailureWithin = (%q, %v), class %s; want class deadline, the caller's own, with its cause %v", msg, err, got, errSfrTCallerDeadline)
		}
	})
}

// sfrTClock is a Files clock whose first reading is before the deadline. Every later reading runs after, which first
// ends the caller when end is set, and then answers late or still before the deadline.
type sfrTClock struct {
	mu       sync.Mutex
	readings int
	deadline time.Time
	late     bool
	end      context.CancelCauseFunc
}

func (c *sfrTClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.readings++
	if c.readings == 1 {
		return c.deadline.Add(-time.Hour)
	}
	if c.end != nil {
		c.end(errSfrTCallerGone)
	}
	if c.late {
		return c.deadline
	}
	return c.deadline.Add(-time.Hour)
}

// TestStartupFailureWithinChecksAfterRead decides how the lookup qualifies and hands back its answer at the clock
// reading it takes after its first one: a reading at the deadline is a cutoff, and a caller that has ended by that
// reading wins with its cause, over a match, over no match and over the cutoff. The clock contract is ratified: the
// deadline is compared with Files clock readings and the caller is checked after each reading. What these rows sample
// is that second reading, not the read itself: they do not show that it follows the actual I/O, that the caller ended
// while bytes were being read, or how many readings an implementation takes. Those remain static-only.
func TestStartupFailureWithinChecksAfterRead(t *testing.T) {
	const pid, generation = 41, "0123456789abcdef0123456789abcdef"
	tests := map[string]struct {
		record    bool
		late, end bool
		want      string
		cause     bool
	}{
		// The second clock reading is at the deadline; a record matches.
		"error: a matching read that completes at the deadline is a cutoff, not a match": {
			record: true, late: true, want: "cutoff+deadline",
		},
		// The second clock reading is at the deadline; there is no record.
		"error: an absent record found at the deadline is a cutoff, not no match": {
			late: true, want: "cutoff+deadline",
		},
		// The caller ends at the second clock reading, before the deadline; a record matches.
		"error: a caller that ends during the read gets its own cause, not the match": {
			record: true, end: true, want: "canceled", cause: true,
		},
		// The caller ends at the second clock reading, before the deadline; there is no record.
		"error: a caller that ends during the read gets its own cause, not no match": {
			end: true, want: "canceled", cause: true,
		},
		// The caller ends at the second clock reading, which is at the deadline.
		"error: a caller end and a deadline both after the read give the caller's cause": {
			record: true, end: true, late: true, want: "canceled", cause: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			state, f := sfrTState(t)
			if tt.record {
				sfrTWrite(t, state, sfrTRecord(t, pid, generation, "owned failure", 0))
			}
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			c := &sfrTClock{deadline: time.Now().Add(time.Minute), late: tt.late}
			if tt.end {
				c.end = cancel
			}
			f.Now = c.now
			msg, err := f.StartupFailureWithin(ctx, c.deadline, pid, generation)
			if got := sfrTOutcome(msg, err); got != tt.want {
				t.Fatalf("StartupFailureWithin = (%q, %v), class %s after %d clock readings; want class %s", msg, err, got, c.readings, tt.want)
			}
			if tt.cause && !errors.Is(err, errSfrTCallerGone) {
				t.Fatalf("StartupFailureWithin error %v does not keep the caller's cause %v", err, errSfrTCallerGone)
			}
		})
	}
}

// TestStartupFailureKeepsItsPolicy decides that the existing lookup is unchanged beside the bounded one: an empty
// generation still matches a record of the process whatever its generation.
func TestStartupFailureKeepsItsPolicy(t *testing.T) {
	_, f := sfrTState(t)
	g := "0123456789abcdef0123456789abcdef"
	if err := f.WriteStartupFailure(41, &g, "owned failure"); err != nil {
		t.Fatal(err)
	}
	if msg, ok := f.StartupFailure(41, ""); !ok || msg != "owned failure" {
		t.Fatalf(`StartupFailure(41, "") = (%q, %t); want ("owned failure", true)`, msg, ok)
	}
	if msg, ok := f.StartupFailure(41, g); !ok || msg != "owned failure" {
		t.Fatalf("StartupFailure(41, %q) = (%q, %t); want (\"owned failure\", true)", g, msg, ok)
	}
}
