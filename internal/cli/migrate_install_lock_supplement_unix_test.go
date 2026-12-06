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

package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

// errSupplementWatchdog is the cause the watchdog cancels a call with; a call
// it ends never matches an expected outcome.
var errSupplementWatchdog = errors.New("install lock supplement watchdog ended the call")

// supplementCaller is a caller's context whose published state (Done, Err and
// Value) comes from an ordinary context, while the row sets the deadline it
// advertises and the virtual instant at which a deadline lookup returns.
type supplementCaller struct {
	context.Context
	deadline    time.Time
	hasDeadline bool
	// lookupUntil is the virtual instant before which Deadline does not
	// return. It is absolute, so a second lookup adds no delay of its own.
	lookupUntil time.Time
}

func (c *supplementCaller) Deadline() (time.Time, bool) {
	time.Sleep(time.Until(c.lookupUntil))
	return c.deadline, c.hasDeadline
}

// supplementResult is the raw result of one acquisition.
type supplementResult struct {
	lock     *os.File
	err      error
	elapsed  time.Duration
	watchdog bool
}

// supplementAcquire runs acquireBinInstallLock inside the bubble and measures
// the virtual time it took. end must end ctx; the watchdog uses it only after
// installLockWatchdog. An acquired lock is closed at cleanup.
func supplementAcquire(t *testing.T, ctx context.Context, end func(), fx lockFixture) supplementResult {
	t.Helper()
	done := make(chan struct{})
	fired := make(chan bool, 1)
	go func() {
		timer := time.NewTimer(installLockWatchdog)
		defer timer.Stop()
		select {
		case <-done:
			fired <- false
		case <-timer.C:
			end()
			fired <- true
		}
	}()
	start := time.Now()
	lock, err := acquireBinInstallLock(ctx, fx.bin)
	elapsed := time.Since(start)
	close(done)
	res := supplementResult{lock: lock, err: err, elapsed: elapsed, watchdog: <-fired}
	if lock != nil {
		t.Cleanup(func() { _ = lock.Close() })
	}
	if err != nil {
		t.Logf("acquisition error after %v: %v", elapsed, err)
	}
	return res
}

// supplementShape is what every row asserts about one acquisition: whether it
// returned a lock or the watchdog ended it, and which values its raw error
// matches.
type supplementShape struct {
	Acquired bool
	Watchdog bool
	// Busy, CallerCanceled, CallerDeadline and IODeadline: the error matches
	// errInstallLockBusy, context.Canceled, context.DeadlineExceeded and
	// os.ErrDeadlineExceeded respectively.
	Busy           bool
	CallerCanceled bool
	CallerDeadline bool
	IODeadline     bool
	// SuppliedCause: the error matches the exact cause the row's caller
	// supplied.
	SuppliedCause bool
	// PathIODeadline: the error tree holds a path error on the lock path
	// whose own error is os.ErrDeadlineExceeded itself.
	PathIODeadline bool
}

func supplementShapeOf(res supplementResult, lockPath string, cause error) supplementShape {
	err := res.err
	got := supplementShape{
		Acquired:       res.lock != nil,
		Watchdog:       res.watchdog,
		Busy:           errors.Is(err, errInstallLockBusy),
		CallerCanceled: errors.Is(err, context.Canceled),
		CallerDeadline: errors.Is(err, context.DeadlineExceeded),
		IODeadline:     errors.Is(err, os.ErrDeadlineExceeded),
		SuppliedCause:  cause != nil && errors.Is(err, cause),
	}
	lockErrorNodes(err, func(node error) {
		if pe, ok := any(node).(*os.PathError); ok && pe.Path == lockPath && pe.Err == os.ErrDeadlineExceeded { //nolint:errorlint // The path error must bind the I/O deadline value itself, not a wrapper of it.
			got.PathIODeadline = true
		}
	})
	return got
}

// supplementDirectDeadline reports whether err is the standard caller deadline
// error directly: context.DeadlineExceeded by itself, or inside transparent
// singleton joins, each holding exactly one child and reading exactly as that
// child, as errors.Join leaves it when every other error it is given is nil.
// A wrapper that adds text, a path error around the value, and any separately
// joined error, close-shaped or not, are not direct.
//
// The fixtures' closes succeed and they induce no close failure, so these
// rows prove only that a clean-close return carries the standard deadline
// error and nothing else. They do not prove how a body preserves an authentic
// close error, nor how it formats a real multi-component result; both stay
// static-only. The lock path is not consulted.
func supplementDirectDeadline(err error, _ string) bool {
	if err == context.DeadlineExceeded { //nolint:errorlint // Only the standard value itself is direct; a wrapper of it is not.
		return true
	}
	join, ok := any(err).(interface{ Unwrap() []error })
	if !ok {
		return false
	}
	children := join.Unwrap()
	if len(children) != 1 {
		return false
	}
	return supplementDirectDeadline(children[0], "") && err.Error() == children[0].Error()
}

// supplementEntryStart is the state of the lock entry before the call.
type supplementEntryStart int

const (
	// supplementEntryAbsent: no lock entry and no holder.
	supplementEntryAbsent supplementEntryStart = iota
	// supplementEntryFree: a private regular lock entry with contents and no
	// holder.
	supplementEntryFree
	// supplementEntryHeld: the same entry, exclusively locked by a separate open.
	supplementEntryHeld
)

// supplementEntryContents makes a truncation or rewrite of an existing lock
// entry visible in its size and digest.
var supplementEntryContents = []byte("install lock entry written before the call\n")

// TestInstallLockSupplement pins, with real locks on separate opens, virtual
// time and test-side callers, how an acquisition of the migration install
// lock reports a caller that ended with a cause of its own, a caller deadline
// that passed without being published, and a budget that ran out during the
// caller's deadline lookup without any observed contention.
func TestInstallLockSupplement(t *testing.T) {
	// Polls fall on multiples of installLockPollCadence after the start.
	const (
		cancelBetweenPolls    = 3010 * time.Millisecond // between the 3.00 s and 3.02 s polls
		nextPollAfterCancel   = 3020 * time.Millisecond
		advertisedDeadline    = 1230 * time.Millisecond // between the 1.22 s and 1.24 s polls
		slowLookupReturns     = 2 * time.Second
		lateDeadlinePublished = 3 * time.Second
		publishedAfterPoll    = 1250 * time.Millisecond // strictly after the 1.24 s poll
	)
	distinctCancel := errors.New("operator stopped the migration")
	wrappingCancel := fmt.Errorf("operator stopped the migration: %w", context.Canceled)
	distinctDeadline := errors.New("migration window closed")

	tests := map[string]struct {
		entry supplementEntryStart
		// cause is the caller's own cause; causeMatches is the one standard
		// status it matches itself, nil for none.
		cause        error
		causeMatches error
		// cancelAt: the caller is canceled with cause at this instant.
		cancelAt time.Duration
		// expired: the caller's deadline has passed and is published, with
		// cause, before the call.
		expired bool
		// wrapped: the caller is a supplementCaller that advertises the
		// deadline advertise (zero: none), answers a deadline lookup no
		// earlier than lookupUntil and publishes the standard deadline status
		// at publishAt (zero: never).
		wrapped     bool
		advertise   time.Duration
		lookupUntil time.Duration
		publishAt   time.Duration
		want        supplementShape
		// wantDirectDeadline: the error must also be the standard caller
		// deadline error directly (see supplementDirectDeadline).
		wantDirectDeadline bool
		wantTiming         lockTiming
	}{
		"error: caller cancellation preserves a distinct cause during contention": {
			entry:      supplementEntryHeld,
			cause:      distinctCancel,
			cancelAt:   cancelBetweenPolls,
			want:       supplementShape{CallerCanceled: true, SuppliedCause: true},
			wantTiming: lockTiming{At: cancelBetweenPolls, Window: true, Before: nextPollAfterCancel},
		},
		"error: caller cancellation preserves a cause that wraps the cancellation status": {
			entry:        supplementEntryHeld,
			cause:        wrappingCancel,
			causeMatches: context.Canceled,
			cancelAt:     cancelBetweenPolls,
			want:         supplementShape{CallerCanceled: true, SuppliedCause: true},
			wantTiming:   lockTiming{At: cancelBetweenPolls, Window: true, Before: nextPollAfterCancel},
		},
		"error: a published caller deadline preserves its distinct cause": {
			entry:      supplementEntryFree,
			cause:      distinctDeadline,
			expired:    true,
			want:       supplementShape{CallerDeadline: true, SuppliedCause: true},
			wantTiming: lockTiming{At: 0},
		},
		"error: uncontended budget expiry during deadline lookup is a path io timeout": {
			entry:       supplementEntryFree,
			wrapped:     true,
			lookupUntil: installLockDefaultBudget,
			want:        supplementShape{IODeadline: true, PathIODeadline: true},
			wantTiming:  lockTiming{At: installLockDefaultBudget},
		},
		"error: a deadline crossed during lookup refuses a free existing lock": {
			entry:              supplementEntryFree,
			wrapped:            true,
			advertise:          advertisedDeadline,
			lookupUntil:        slowLookupReturns,
			publishAt:          lateDeadlinePublished,
			want:               supplementShape{CallerDeadline: true},
			wantDirectDeadline: true,
			wantTiming:         lockTiming{At: slowLookupReturns},
		},
		"error: a deadline crossed during lookup does not create a lock entry": {
			entry:              supplementEntryAbsent,
			wrapped:            true,
			advertise:          advertisedDeadline,
			lookupUntil:        slowLookupReturns,
			publishAt:          lateDeadlinePublished,
			want:               supplementShape{CallerDeadline: true},
			wantDirectDeadline: true,
			wantTiming:         lockTiming{At: slowLookupReturns},
		},
		"error: an unpublished caller deadline between polls ends the wait on time": {
			entry:              supplementEntryHeld,
			wrapped:            true,
			advertise:          advertisedDeadline,
			publishAt:          publishedAfterPoll,
			want:               supplementShape{CallerDeadline: true},
			wantDirectDeadline: true,
			wantTiming:         lockTiming{At: advertisedDeadline},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fx := newLockFixture(t)
				root := filepath.Dir(fx.dir)
				lockRel, err := filepath.Rel(root, fx.lockPath)
				if err != nil {
					t.Fatalf("relative lock path: %v", err)
				}

				// Preconditions on disk, each established on its own.
				var holder *os.File
				switch tt.entry {
				case supplementEntryFree:
					writeExact(t, fx.lockPath, supplementEntryContents, 0o600)
					if !installLockFree(t, fx.lockPath) {
						t.Fatalf("precondition: a separate open could not take the free lock entry")
					}
				case supplementEntryHeld:
					writeExact(t, fx.lockPath, supplementEntryContents, 0o600)
					holder = holdInstallLock(t, fx.lockPath)
					if installLockFree(t, fx.lockPath) {
						t.Fatalf("precondition: a separate open took the lock from its holder")
					}
				}
				before := inventory(t, root)
				if _, exists := before[lockRel]; exists != (tt.entry != supplementEntryAbsent) {
					t.Fatalf("precondition: lock entry present=%t, want %t", exists, tt.entry != supplementEntryAbsent)
				}

				// Preconditions on the caller's cause.
				if tt.cause != nil {
					for _, status := range []error{context.Canceled, context.DeadlineExceeded, os.ErrDeadlineExceeded, errInstallLockBusy} {
						if got, want := errors.Is(tt.cause, status), status == tt.causeMatches; got != want { //nolint:errorlint // Selects the one standard value the cause is meant to match.
							t.Fatalf("precondition: the caller's cause matches %v: %t, want %t", status, got, want)
						}
					}
				}

				start := time.Now()
				base, endBase := context.WithCancelCause(t.Context())
				t.Cleanup(func() { endBase(nil) })
				ctx := context.Context(base)
				switch {
				case tt.cancelAt > 0:
					caller, cancelCaller := context.WithCancelCause(base)
					t.Cleanup(func() { cancelCaller(nil) })
					eventDone := make(chan struct{})
					t.Cleanup(func() { <-eventDone })
					go func() {
						defer close(eventDone)
						time.Sleep(time.Until(start.Add(tt.cancelAt)))
						cancelCaller(tt.cause)
					}()
					if err := caller.Err(); err != nil {
						t.Fatalf("precondition: the caller ended before the call: %v", err)
					}
					ctx = caller
				case tt.expired:
					caller, cancelCaller := context.WithDeadlineCause(base, start.Add(-time.Second), tt.cause)
					t.Cleanup(cancelCaller)
					if err := caller.Err(); !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("precondition: the caller has not published its expired deadline: %v", err)
					}
					if got := context.Cause(caller); got != tt.cause { //nolint:errorlint // The published cause must be the supplied value itself.
						t.Fatalf("precondition: the caller published cause %v, want %v", got, tt.cause)
					}
					ctx = caller
				case tt.wrapped:
					published := context.Context(base)
					if tt.publishAt > 0 {
						p, cancelPublished := context.WithDeadline(base, start.Add(tt.publishAt))
						t.Cleanup(cancelPublished)
						published = p
					}
					if err := published.Err(); err != nil {
						t.Fatalf("precondition: the caller published an end before the call: %v", err)
					}
					caller := &supplementCaller{Context: published, lookupUntil: start.Add(tt.lookupUntil)}
					if tt.advertise > 0 {
						caller.deadline, caller.hasDeadline = start.Add(tt.advertise), true
					}
					ctx = caller
				}

				res := supplementAcquire(t, ctx, func() { endBase(errSupplementWatchdog) }, fx)
				if diff := gocmp.Diff(tt.want, supplementShapeOf(res, fx.lockPath, tt.cause)); diff != "" {
					t.Errorf("acquisition outcome mismatch (-want +got):\n%s", diff)
				}
				if tt.wantDirectDeadline && !supplementDirectDeadline(res.err, fx.lockPath) {
					t.Errorf("the error is not the standard caller deadline error directly: %v", res.err)
				}
				tt.wantTiming.check(t, res.elapsed)
				if res.lock != nil {
					// Released at once, so the disk and lock checks below
					// still describe what the call left behind.
					if err := res.lock.Close(); err != nil {
						t.Errorf("close the unexpectedly acquired lock: %v", err)
					}
				}

				after := inventory(t, root)
				if diff := gocmp.Diff(before, after); diff != "" {
					if tt.entry == supplementEntryAbsent {
						t.Errorf("a lock entry appeared or the private directory changed (-want +got):\n%s", diff)
					} else {
						t.Errorf("the original lock entry or its contents changed (-want +got):\n%s", diff)
					}
				}

				_, entryExists := after[lockRel]
				switch {
				case holder != nil:
					if diff := gocmp.Diff(pathID(t, fx.lockPath), openFileID(t, holder)); diff != "" {
						t.Errorf("the holder's open file is not the lock path's file (-want +got):\n%s", diff)
					}
					if installLockFree(t, fx.lockPath) {
						t.Errorf("the holder no longer excludes a separate open after the call")
					}
					releaseInstallLock(t, holder)
					if !installLockFree(t, fx.lockPath) {
						t.Errorf("the lock entry is not available after its holder released it")
					}
				case entryExists:
					if !installLockFree(t, fx.lockPath) {
						t.Errorf("the lock entry is held after a call that returned without a holder")
					}
				}
			})
		})
	}
}
