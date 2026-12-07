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

package doctor_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
)

// The reasons a proof fails other than the caller's context ending. errors.Is finds exactly one of them in every
// such error.
var (
	// errDocLstTHolderMismatch means that a sample settled the proof against the row.
	errDocLstTHolderMismatch = errors.New("the holder is not the one the row arranged")
	// errDocLstTHolderEnded means that the process expected to hold the port ended before the proof succeeded.
	errDocLstTHolderEnded = errors.New("the holder ended before it could be proved")
	// errDocLstTHolderUnproved means that the bound passed while the holder was still not visible.
	errDocLstTHolderUnproved = errors.New("the holder did not become provable within the bound")
)

// docLstTHolderWait describes one proof that the holder of a port is the one a row arranged.
type docLstTHolderWait struct {
	// port is the port whose holder is proved; it is used in diagnostics only.
	port string
	// want is the class the holder must have and wantPID, when it is not zero, the process it must be.
	want    ownership.Class
	wantPID int
	// sample makes one ownership resolution of the port.
	sample func(context.Context) (ownership.Owner, error)
	// ended is closed once the process expected to hold the port has ended. It is nil when that process is not a
	// child the row started.
	ended <-chan struct{}
	// bound limits when another sample may start, measured from the call; a sample in flight keeps its own budget.
	// pause separates the return of one sample from the start of the next.
	bound time.Duration
	pause time.Duration
}

// docLstTHolderError is the error of a failed proof, except when the caller's context ended.
type docLstTHolderError struct {
	// reason is one of the three reasons above.
	reason error
	// port, want and wantPID repeat what the proof asked for.
	port    string
	want    ownership.Class
	wantPID int
	// owner and probeErr are the result of the last sample made; they are the zero owner and nil when none was.
	owner    ownership.Owner
	probeErr error
	// samples counts the samples made, and bound repeats the proof's bound.
	samples int
	bound   time.Duration
}

// Error renders every field, so that a fixture error shows what was found and what was wanted.
func (e *docLstTHolderError) Error() string {
	return fmt.Sprintf("%v: the holder of :%s is class %q PID %d (cause %q, reason %q, err %v), want class %q PID %d, after %d samples within %v", e.reason, e.port, e.owner.Class, e.owner.PID, e.owner.Cause, e.owner.Reason, e.probeErr, e.want, e.wantPID, e.samples, e.bound)
}

// Unwrap exposes the reason and the last sample's error to errors.Is.
func (e *docLstTHolderError) Unwrap() []error {
	if e.probeErr == nil {
		return []error{e.reason}
	}
	return []error{e.reason, e.probeErr}
}

// docLstTAwaitHolder returns nil when the holder of w.port is of class w.want and, when w.wantPID is not zero, is
// that process, and otherwise what it found.
func docLstTAwaitHolder(ctx context.Context, w docLstTHolderWait) error {
	deadline := time.Now().Add(w.bound)
	last := docLstTHolderError{port: w.port, want: w.want, wantPID: w.wantPID, bound: w.bound}
	interrupted := func() error {
		select {
		case <-w.ended:
			last.reason = errDocLstTHolderEnded
			return &last
		default:
			return ctx.Err()
		}
	}
	for {
		if err := interrupted(); err != nil {
			return err
		}
		if last.samples > 0 && time.Until(deadline) <= 0 {
			last.reason = errDocLstTHolderUnproved
			return &last
		}
		last.owner, last.probeErr = w.sample(ctx)
		pauseEnd := time.Now().Add(w.pause)
		last.samples++
		// A sample can finish after the child has exited or the caller has canceled.
		if err := interrupted(); err != nil {
			return err
		}
		owner := last.owner
		if last.probeErr == nil && owner.Class == w.want && (w.wantPID == 0 || owner.PID == w.wantPID) {
			return nil
		}
		if last.probeErr != nil || owner.Class != ownership.Unknown || owner.PID != 0 || owner.Cause != "unidentified" {
			last.reason = errDocLstTHolderMismatch
			return &last
		}
		if deadline.Before(pauseEnd) {
			pauseEnd = deadline
		}
		if remaining := time.Until(pauseEnd); remaining > 0 {
			timer := time.NewTimer(remaining)
			select {
			case <-w.ended:
			case <-ctx.Done():
			case <-timer.C:
			}
			timer.Stop()
			// Recheck both interruption and the deadline even if the timer won the select.
		}
	}
}
