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

package ownership_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
)

const (
	// probeBudgetTLockFile is the record lock file every Store operation of a state root holds while it touches a
	// record.
	probeBudgetTLockFile = "process-records.lock"
	// probeBudgetTWatchdog only turns a wait that does not end into a failure; it proves nothing about the product.
	probeBudgetTWatchdog = 2 * time.Second
	// probeBudgetTJoinBound bounds a row's whole teardown, the release, the cancellation and the wait for the call
	// together; a call still running then stops the test binary.
	probeBudgetTJoinBound = 2 * time.Second
	// probeBudgetTCallerMargin is the least time a row's caller must still have when the record lock is held, so that
	// the wait under the held lock is a real one and not an instant before the caller's end. It is fixture headroom,
	// not evidence that a wait began.
	probeBudgetTCallerMargin = 100 * time.Millisecond
	// probeBudgetTBusyWithin is the ceiling for a stop that meets a held record lock under a 50 ms probe budget: the
	// budget plus a margin for a loaded host.
	probeBudgetTBusyWithin = time.Second
	// probeBudgetTReadLimit bounds a read of a record file the fixture has just seeded; later reads are bounded by the
	// seeded size.
	probeBudgetTReadLimit = 64 << 10
)

// probeBudgetTAbort stops the test binary from a goroutine of its own and never returns, so that the testing package
// runs no later cleanup and no later row while a call a row started is still running.
func probeBudgetTAbort(why string) {
	go func() { panic("probe budget rows: " + why) }()
	select {}
}

// probeBudgetTCall is a call under test running on its own goroutine. finished closes once its result is stored.
type probeBudgetTCall[T any] struct {
	finished chan struct{}
	result   T
}

func probeBudgetTStart[T any](call func() T) *probeBudgetTCall[T] {
	c := &probeBudgetTCall[T]{finished: make(chan struct{})}
	go func() {
		defer close(c.finished)
		c.result = call()
	}()
	return c
}

// wait waits for the result up to d; a result that is ready when d has passed is still taken.
func (c *probeBudgetTCall[T]) wait(d time.Duration) (T, bool) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-c.finished:
		return c.result, true
	case <-timer.C:
		select {
		case <-c.finished:
			return c.result, true
		default:
			var zero T
			return zero, false
		}
	}
}

// join is a row's teardown. Its bound is armed before release runs, so that one bound covers the release, the
// cancellation and the wait for the call together; a call still running when it ends stops the test binary. It may
// run more than once; release must be idempotent.
func (c *probeBudgetTCall[T]) join(release func(), what string) T {
	bound := time.NewTimer(probeBudgetTJoinBound)
	defer bound.Stop()
	release()
	select {
	case <-c.finished:
	case <-bound.C:
		select {
		case <-c.finished:
		default:
			probeBudgetTAbort(fmt.Sprintf("%s did not return within %v of the start of its release", what, probeBudgetTJoinBound))
		}
	}
	return c.result
}

// probeBudgetTEntry is one record file as the fixture saw it: absent, or present with its identity and size and,
// when it is the regular file the fixture knows, its bytes.
type probeBudgetTEntry struct {
	Present bool
	// Replaced marks an entry whose type or identity is not the one the fixture knows; its content is not read.
	Replaced bool
	Data     string
	Size     int64
	Dev, Ino uint64
}

// probeBudgetTDescribe opens name relative to the state root dir pins, without following a link, and checks its type
// and identity before anything is read. Against known, only the known regular file is read, bounded by its known size
// plus one byte; anything else is described by identity only. Without known, which is the seeding, a regular file is
// read up to probeBudgetTReadLimit. It never fails the test itself.
func probeBudgetTDescribe(dir int, name string, known *probeBudgetTEntry) (e probeBudgetTEntry, err error) {
	fd, err := unix.Openat(dir, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	switch {
	case errors.Is(err, unix.ENOENT):
		return probeBudgetTEntry{}, nil
	case errors.Is(err, unix.ELOOP):
		// A symbolic link in place of a record file replaced it; it is not followed.
		return probeBudgetTEntry{Present: true, Replaced: true}, nil
	case err != nil:
		return probeBudgetTEntry{}, fmt.Errorf("open %s: %w", name, err)
	}
	f := os.NewFile(uintptr(fd), name)
	defer func() {
		if cerr := f.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close %s: %w", name, cerr))
		}
	}()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return probeBudgetTEntry{}, fmt.Errorf("examine %s: %w", name, err)
	}
	e = probeBudgetTEntry{Present: true, Size: st.Size, Dev: uint64(st.Dev), Ino: st.Ino}
	limit := int64(probeBudgetTReadLimit)
	switch {
	case st.Mode&unix.S_IFMT != unix.S_IFREG:
		e.Replaced = true
		return e, nil
	case known != nil && (!known.Present || known.Replaced || known.Dev != e.Dev || known.Ino != e.Ino):
		e.Replaced = true
		return e, nil
	case known != nil:
		limit = known.Size
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return probeBudgetTEntry{}, fmt.Errorf("read %s: %w", name, err)
	}
	if known == nil && int64(len(data)) > limit {
		return probeBudgetTEntry{}, fmt.Errorf("%s is larger than %d bytes", name, limit)
	}
	e.Data = string(data)
	return e, nil
}

// probeBudgetTKnow describes the named entries just after the fixture seeded them: these are the entries, identities
// and sizes every later snapshot is checked against.
func probeBudgetTKnow(t *testing.T, dir int, names ...string) map[string]probeBudgetTEntry {
	t.Helper()
	known := make(map[string]probeBudgetTEntry, len(names))
	for _, name := range names {
		e, err := probeBudgetTDescribe(dir, name, nil)
		if err != nil {
			t.Fatalf("describe the seeded %s: %v", name, err)
		}
		if !e.Present || e.Replaced {
			t.Fatalf("the seeded %s is %+v, not a regular file", name, e)
		}
		known[name] = e
	}
	return known
}

// probeBudgetTSnapshot describes every entry of known as it is now; see probeBudgetTDescribe.
func probeBudgetTSnapshot(dir int, known map[string]probeBudgetTEntry) (map[string]probeBudgetTEntry, error) {
	s := make(map[string]probeBudgetTEntry, len(known))
	for name, k := range known {
		e, err := probeBudgetTDescribe(dir, name, &k)
		if err != nil {
			return nil, err
		}
		s[name] = e
	}
	return s, nil
}

// probeBudgetTRoot is a state root pinned by a descriptor opened before any call under test, with a record lock file
// the fixture created itself, exclusively, relative to that descriptor. The fixture takes the lock on its own open
// file description, as an operation of another process would, and never writes, truncates or removes the lock file.
// The lock can be taken from a goroutine of the product: a failure is kept for the test goroutine to report. Once
// released it is never taken again. The mutex guards no I/O but the lock's own system calls, which never block.
type probeBudgetTRoot struct {
	path     string
	dir      int
	lock     *os.File
	lockDev  uint64
	lockIno  uint64
	once     sync.Once
	mu       sync.Mutex
	held     bool
	released bool
	err      error
	// takenAt and callerLive are when the hold was taken and whether the row's caller was live then.
	takenAt    time.Time
	callerLive bool
}

// probeBudgetTPin pins the state root path and creates its record lock file; the descriptors are closed at cleanup,
// which runs after the row's teardown joined every call.
func probeBudgetTPin(t *testing.T, path string) *probeBudgetTRoot {
	t.Helper()
	dir, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("pin the state root %s: %v", path, err)
	}
	t.Cleanup(func() {
		if err := unix.Close(dir); err != nil {
			t.Errorf("close the pinned state root %s: %v", path, err)
		}
	})
	var pinned, named unix.Stat_t
	if err := errors.Join(unix.Fstat(dir, &pinned), unix.Lstat(path, &named)); err != nil {
		t.Fatalf("examine the state root %s: %v", path, err)
	}
	if pinned.Dev != named.Dev || pinned.Ino != named.Ino {
		t.Fatalf("the state root %s is not the directory the row pinned", path)
	}
	fd, err := unix.Openat(dir, probeBudgetTLockFile, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		t.Fatalf("create the record lock of %s: %v", path, err)
	}
	r := &probeBudgetTRoot{path: path, dir: dir, lock: os.NewFile(uintptr(fd), probeBudgetTLockFile)}
	t.Cleanup(func() {
		if err := r.lock.Close(); err != nil {
			t.Errorf("close the record lock of %s: %v", path, err)
		}
	})
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		t.Fatalf("examine the record lock of %s: %v", path, err)
	}
	r.lockDev, r.lockIno = uint64(st.Dev), st.Ino
	return r
}

// take takes the lock without waiting, at most once and not after the release, and notes whether caller was live.
func (r *probeBudgetTRoot) take(caller context.Context) {
	r.once.Do(func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.released {
			return
		}
		if err := unix.Flock(int(r.lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
			r.err = fmt.Errorf("take the record lock of %s: %w", r.path, err)
			return
		}
		r.held, r.takenAt, r.callerLive = true, time.Now(), caller.Err() == nil
	})
}

// release gives the lock up; it may run more than once, and keeps the first failure to give it up.
func (r *probeBudgetTRoot) release() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.released {
		return
	}
	r.released = true
	if r.held {
		if err := unix.Flock(int(r.lock.Fd()), unix.LOCK_UN); err != nil {
			r.err = errors.Join(r.err, fmt.Errorf("give up the record lock of %s: %w", r.path, err))
		}
	}
}

// state reports whether and when the hold was taken, whether the caller was live then, and any failure to take or
// give it up.
func (r *probeBudgetTRoot) state() (held bool, takenAt time.Time, callerLive bool, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.held, r.takenAt, r.callerLive, r.err
}

// lockUnchanged fails unless the record lock file is still the one the fixture created, so that the product's
// acquisitions contended on the fixture's own file.
func (r *probeBudgetTRoot) lockUnchanged() error {
	var st unix.Stat_t
	if err := unix.Fstatat(r.dir, probeBudgetTLockFile, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return fmt.Errorf("examine the record lock of %s: %w", r.path, err)
	}
	if uint64(st.Dev) != r.lockDev || st.Ino != r.lockIno {
		return fmt.Errorf("the record lock of %s is no longer the file the fixture created", r.path)
	}
	return nil
}

// probeBudgetTStaleMirror overwrites the decimal mirror of the record name with a number the record does not hold,
// through a descriptor whose type and identity were checked against the seeded mirror first, and updates known with
// the mirror's new size and bytes. Any read of the record repairs the mirror by replacing it, so a read under the held
// lock changes its identity.
func probeBudgetTStaleMirror(t *testing.T, r *probeBudgetTRoot, name string, known map[string]probeBudgetTEntry) {
	t.Helper()
	mirror := name + ".pid"
	seeded := known[mirror]
	fd, err := unix.Openat(r.dir, mirror, unix.O_WRONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("open the mirror of %s: %v", name, err)
	}
	f := os.NewFile(uintptr(fd), mirror)
	defer func() {
		if err := f.Close(); err != nil {
			t.Errorf("close the mirror of %s: %v", name, err)
		}
	}()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		t.Fatalf("examine the mirror of %s: %v", name, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || uint64(st.Dev) != seeded.Dev || st.Ino != seeded.Ino {
		t.Fatalf("the mirror of %s is not the regular file the fixture seeded", name)
	}
	if err := unix.Ftruncate(fd, 0); err != nil {
		t.Fatalf("truncate the mirror of %s: %v", name, err)
	}
	if _, err := io.WriteString(f, "1"); err != nil {
		t.Fatalf("make the mirror of %s stale: %v", name, err)
	}
	if err := unix.Fstat(fd, &st); err != nil {
		t.Fatalf("examine the stale mirror of %s: %v", name, err)
	}
	known[mirror] = probeBudgetTEntry{Present: true, Data: "1", Size: st.Size, Dev: uint64(st.Dev), Ino: st.Ino}
}

// probeBudgetTRetireHold is the stop's evidence with one addition: the first existence check after a terminate was
// sent takes the record lock, so that the lock is held by another description exactly when the stop comes to retire
// the record of a process that is gone.
type probeBudgetTRetireHold struct {
	*fakeHost
	root   *probeBudgetTRoot
	caller context.Context
}

func (p probeBudgetTRetireHold) Alive(ctx context.Context, pid int) (bool, error) {
	if len(p.signals()) > 0 {
		p.root.take(p.caller)
	}
	return p.fakeHost.Alive(ctx, pid)
}

// probeBudgetTStopped is what one stop returned, with the caller's context error observed as soon as it returned.
type probeBudgetTStopped struct {
	outcome
	callerErr error
	at        time.Time
}

// TestProbeBudgetStopLockWait decides that each waiting acquisition of the record lock by a stop is capped
// separately by the earlier of the caller's deadline and the configured probe budget: the reading of the record at
// the start, and the removal of the record of a process that is gone. When the budget ends first, the stop reports
// the store busy while its caller still lives, sends nothing more and leaves the record files as they were; when the
// caller's deadline ends first, the result is the caller's own error, returned only once the caller has ended. On a
// real clock the caller's own timer for that deadline can publish the caller's end later than the stop's watch of the
// caller, probeTieTWatch past the deadline: a busy result that carries no caller error and was observed returned at or
// after that instant is accepted as the legal result of the tie and logged; any other busy result of those rows fails.
// TestProbeTieStopAtTheCallerDeadline decides the precedence in fake time. Each row holds the lock on a file the
// fixture created and plants what a read or a removal under the held lock would change. How long an acquisition
// itself waited is not observed: the rows only bound when the stop returned.
func TestProbeBudgetStopLockWait(t *testing.T) {
	terminate := []sent{{PID: workerPID, Signal: syscall.SIGTERM}}
	const capped = 50 * time.Millisecond
	tests := map[string]struct {
		// retirement holds the lock from the first exit check after the terminate instead of from the start.
		retirement bool
		budget     string
		parent     time.Duration
		// busy expects the store busy; otherwise the caller's error.
		busy bool
		// signals is every signal the stop sends in the row.
		signals []sent
	}{
		// Catches a wait for the lock at the start that is bounded by the live caller's later deadline only, and one
		// that reports its own expiry as the caller's error or as a panic.
		"error: a lock held at the start is busy at the configured budget while the caller lives": {budget: "50", parent: 5 * time.Second, busy: true},
		// Catches the same faults at the retirement, and a stop that returns before its exit check with a live caller.
		"error: a lock held at the retirement is busy at the configured budget while the caller lives": {retirement: true, budget: "50", parent: 5 * time.Second, busy: true, signals: terminate},
		// Catches a configured budget that displaces an earlier caller deadline at the start, and a caller's error
		// reported before the caller ended.
		"error: a caller deadline earlier than the configured budget ends the wait at the start with its own error": {budget: "5000", parent: 500 * time.Millisecond},
		// Catches the same faults at the retirement, and a stop that returns before its exit check with a live caller.
		"error: a caller deadline earlier than the configured budget ends the wait at the retirement with its own error": {retirement: true, budget: "5000", parent: 500 * time.Millisecond, signals: terminate},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			path := stateRoot(t)
			root := probeBudgetTPin(t, path)
			h := newHost(workerSample(workerPID))
			expected := recordFor(path, workerSample(workerPID), roleWorker, workerPort)
			seed(t, path, workerName, expected)
			known := probeBudgetTKnow(t, root.dir, workerName+".pid.json", workerName+".pid")
			a := authorityOn(path, h)
			a.Probe = probeBudgetTProbe(tt.budget)
			if !tt.retirement {
				probeBudgetTStaleMirror(t, root, workerName, known)
				root.take(t.Context())
				if held, _, _, err := root.state(); !held || err != nil {
					t.Fatalf("the row could not hold the record lock before the stop: %v", err)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), tt.parent)
			defer cancel()
			if tt.retirement {
				a.Processes = probeBudgetTRetireHold{fakeHost: h, root: root, caller: ctx}
			}
			launched := time.Now()
			call := probeBudgetTStart(func() probeBudgetTStopped {
				o := capture(func() error { return a.Stop(ctx, workerName, expected) })
				// at is read first, before the caller's Err: an observed upper bound of the return, not its exact
				// instant.
				at := time.Now()
				return probeBudgetTStopped{outcome: o, callerErr: ctx.Err(), at: at}
			})
			release := func() {
				root.release()
				cancel()
			}
			t.Cleanup(func() { call.join(release, "Stop") })

			got, returned := call.wait(probeBudgetTWatchdog)
			held, takenAt, callerLive, _ := root.state()
			// Observed while the lock is still held: nothing may have been done under it.
			var after map[string]probeBudgetTEntry
			var afterErr error
			if held {
				after, afterErr = probeBudgetTSnapshot(root.dir, known)
			}
			signals := h.signals()
			final := call.join(release, "Stop")
			// The call is joined: every fixture failure, the release's included, is collected and reported on every
			// path from here.
			_, _, _, holdErr := root.state()
			joined, joinedErr := probeBudgetTSnapshot(root.dir, known)
			fixtureErr := errors.Join(holdErr, afterErr, joinedErr, root.lockUnchanged())
			if fixtureErr != nil {
				t.Errorf("the fixture: %v", fixtureErr)
			}
			t.Logf("Stop returned %v after launch: %v (panic %v); events: %s", final.at.Sub(launched), final.err, final.panicked, describe(h.snapshot()))
			if !returned {
				t.Fatalf("Stop was still waiting %v after it started; it returned %v (panic %v) only once the record lock was released and its caller cancelled", probeBudgetTWatchdog, final.err, final.panicked)
			}
			if fixtureErr != nil {
				t.FailNow()
			}
			if got.panicked != nil {
				t.Fatalf("Stop panicked: %v; a held record lock is an error result, never a panic", got.panicked)
			}

			// Checked on every outcome, before anything is left undecided.
			busy := got.err != nil && strings.Contains(got.err.Error(), probeBudgetTBusyText)
			callerError := errors.Is(got.err, context.DeadlineExceeded) || errors.Is(got.err, context.Canceled)
			if errors.Is(got.err, ownership.ErrNotOwned) || errors.Is(got.err, ownership.ErrStillRunning) {
				t.Errorf("Stop = %v; a held record lock neither disproves ownership nor confirms a survivor", got.err)
			}
			// A caller deadline earlier than the budget ends the wait for the lock on a timer of its own at the instant the
			// caller's own timer ends the caller, and the stop watches the caller only until probeTieTWatch past that
			// deadline: a caller whose end a real clock published later than that leaves the store's busy error a legal
			// result, only when it carries no caller error. A busy result observed returned before that instant, or one
			// that also carries a caller error, stays a failure. TestProbeTieStopAtTheCallerDeadline decides the
			// precedence in fake time.
			deadline, _ := ctx.Deadline()
			tie := !tt.busy && busy && !callerError && !got.at.Before(deadline.Add(probeTieTWatch))
			if busy && got.callerErr != nil && !tie {
				t.Errorf("Stop = %v once its caller had ended (%v); an ended caller's wait has the caller's error", got.err, got.callerErr)
			}
			if callerError && got.callerErr == nil {
				t.Errorf("Stop = %v while its caller was still live; the caller's error comes only once the caller has ended", got.err)
			}
			if held {
				if diff := gocmp.Diff(known, after); diff != "" {
					t.Errorf("the record files changed while the lock was held (-seeded +held):\n%s", diff)
				}
			}
			if diff := gocmp.Diff(known, joined); diff != "" {
				t.Errorf("the record files changed by the time the stop was joined (-seeded +joined):\n%s", diff)
			}
			if len(signals) > len(tt.signals) || !slices.Equal(signals, tt.signals[:len(signals)]) {
				t.Errorf("Stop sent %v; it may send at most %v", signals, tt.signals)
			}

			// Left undecided only on measured evidence: a caller that ended before the retirement was reached, or one
			// that had less than the margin left when the lock was held.
			anchor := launched
			if tt.retirement {
				anchor = takenAt
			}
			switch {
			case !held && got.callerErr != nil && errors.Is(got.err, got.callerErr):
				t.Logf("not decided on this system: the caller's deadline ended %v after launch, before the stop reached its retirement", deadline.Sub(launched))
				return
			case !held:
				t.Fatalf("Stop = %v with its caller live, before its first exit check after the terminate; the retirement was never reached", got.err)
			case !callerLive || deadline.Sub(anchor) < probeBudgetTCallerMargin:
				t.Logf("not decided on this system: the caller had %v left when the record lock was held (%v after launch; at least %v needed)", deadline.Sub(anchor), anchor.Sub(launched), probeBudgetTCallerMargin)
				return
			}

			if diff := gocmp.Diff(tt.signals, signals); diff != "" {
				t.Errorf("signals (-want +got):\n%s", diff)
			}
			if !tt.busy {
				if tie {
					t.Logf("Stop = %v %v after the caller's deadline, with the caller's context %v: arbitrated as busy at the tie (legal)", got.err, got.at.Sub(deadline), got.callerErr)
					return
				}
				if !errors.Is(got.err, context.DeadlineExceeded) || busy {
					t.Errorf("Stop = %v; a wait that the caller's earlier deadline ended has the caller's error, not the store's busy one", got.err)
				}
				if !errors.Is(got.callerErr, context.DeadlineExceeded) {
					t.Errorf("Stop returned %v at %v after the hold while its caller was still live (%v); the caller's error comes only once the caller has ended", got.err, got.at.Sub(anchor), got.callerErr)
				}
				return
			}
			switch {
			case got.err == nil:
				t.Error("Stop succeeded while the record lock was held")
			case callerError:
				t.Errorf("Stop = %v; the probe budget's end is the store being busy, not the caller's error", got.err)
			case !busy:
				t.Errorf("Stop = %v; want the store's busy error, %q", got.err, probeBudgetTBusyText)
			}
			if got.callerErr != nil {
				t.Errorf("the caller's context had ended (%v) when Stop returned; the row needs a live caller", got.callerErr)
			}
			// A control against a refusal that does not wait, never proof of the time spent in the acquisition: the
			// anchor comes before the acquisition starts, so a wait capped at the budget never ends sooner, while a
			// refusal that does not wait passes only when the host stalled the stop for the whole cap first.
			if waited := got.at.Sub(anchor); waited < capped || waited > probeBudgetTBusyWithin {
				t.Errorf("Stop returned %v after the lock was held before its acquisition; a wait capped at %v ends within [%v, %v]", waited, capped, capped, probeBudgetTBusyWithin)
			}
		})
	}
}

// TestProbeBudgetStopKeepsItsGrace decides that the configured probe budget bounds waits for the record lock and
// native observations only, never the stop as a whole, its grace or its settle period after the kill: a process that
// outlives one probe interval after the terminate is still waited for through the three-second grace, one that
// survives it is killed when the grace ends, and one that outlives one probe interval after the kill is still waited
// for through the settle period. Signals and pauses are injected; nothing is delivered natively.
func TestProbeBudgetStopKeepsItsGrace(t *testing.T) {
	term := sent{PID: workerPID, Signal: syscall.SIGTERM}
	kill := sent{PID: workerPID, Signal: syscall.SIGKILL}
	tests := map[string]struct {
		// exitAfterTerm, when positive, makes the process exit by itself that long after the terminate.
		exitAfterTerm time.Duration
		// survivesKill keeps the process alive after the kill until exitAfterTerm.
		survivesKill bool
		want         []sent
	}{
		// Catches a stop bounded as a whole by one probe interval, and a grace cut to it, which give up before the exit.
		"success: a process that exits four probe intervals after the terminate is waited for": {exitAfterTerm: 200 * time.Millisecond, want: []sent{term}},
		// Catches a stop bounded as a whole by one probe interval, which never reaches the kill.
		"success: a process that survives the terminate is killed when the grace ends": {want: []sent{term, kill}},
		// Catches a settle period after the kill cut to one probe interval, which reports the process still running.
		"success: a process that exits six probe intervals after the kill is waited for": {exitAfterTerm: terminateGrace + 300*time.Millisecond, survivesKill: true, want: []sent{term, kill}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				path := stateRoot(t)
				root := probeBudgetTPin(t, path)
				h := newHost(workerSample(workerPID))
				p := h.processes[workerPID]
				p.survives[syscall.SIGTERM] = true
				p.survives[syscall.SIGKILL] = tt.survivesKill
				p.exitAfterTerm = tt.exitAfterTerm
				expected := recordFor(path, workerSample(workerPID), roleWorker, workerPort)
				seed(t, path, workerName, expected)
				known := probeBudgetTKnow(t, root.dir, workerName+".pid.json", workerName+".pid")
				a := authorityOn(path, h)
				a.Probe = probeBudgetTProbe("50")
				if err := stop(t, a, t.Context(), workerName, expected); err != nil {
					t.Errorf("Stop = %v; want the process stopped; events: %s", err, describe(h.snapshot()))
				}
				if diff := gocmp.Diff(tt.want, h.signals()); diff != "" {
					t.Errorf("signals (-want +got):\n%s", diff)
				}
				var termAt, killAt time.Time
				for _, e := range h.snapshot() {
					switch {
					case e.kind == "signal" && e.signal == syscall.SIGTERM:
						termAt = e.at
					case e.kind == "signal" && e.signal == syscall.SIGKILL:
						killAt = e.at
					}
				}
				if !killAt.IsZero() && !killAt.Equal(termAt.Add(terminateGrace)) {
					t.Errorf("the kill came %v after the terminate; want the whole grace of %v", killAt.Sub(termAt), terminateGrace)
				}
				got, err := probeBudgetTSnapshot(root.dir, known)
				if err != nil {
					t.Fatal(err)
				}
				if diff := gocmp.Diff(map[string]probeBudgetTEntry{workerName + ".pid.json": {}, workerName + ".pid": {}}, got); diff != "" {
					t.Errorf("the record of the stopped process is still stored (-want +got):\n%s", diff)
				}
			})
		})
	}
}

// The injected evidence of these rows is never the native probe, so the built-in delivery would refuse it; every row
// supplies its own Signal and nothing reaches a real process.
var _ ownership.Processes = probeBudgetTRetireHold{}
