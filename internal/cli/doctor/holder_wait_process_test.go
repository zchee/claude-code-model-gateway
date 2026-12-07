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
	// bound limits the whole proof, measured from the call, and pause separates two samples.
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
	owner, err := w.sample(ctx)
	if err != nil || owner.Class != w.want || (w.wantPID != 0 && owner.PID != w.wantPID) {
		return &docLstTHolderError{reason: errDocLstTHolderMismatch, port: w.port, want: w.want, wantPID: w.wantPID, owner: owner, probeErr: err, samples: 1, bound: w.bound}
	}
	return nil
}
