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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// installLockDefaultBudget is the acquisition budget a caller without its own
// deadline gets for the install lock: the lifecycle lock default of 15 s.
const installLockDefaultBudget = 15 * time.Second

// installLockPollCadence is the retry cadence of a contended acquisition, part
// of the lock contract: attempts at every multiple of 20 ms after the start, so
// the last attempt the budget admits is at 14.98 s and the next wake is the
// budget's end at 15 s.
const installLockPollCadence = 20 * time.Millisecond

// installLockWatchdog ends, by cancellation only, a call that is still waiting
// long after every budget in these rows. A call it ends is reported as such and
// never matches an expected outcome.
const installLockWatchdog = 60 * time.Second

// Causes of an acquisition outcome. The busy class is contention at the
// budget's end: a non-context error that matches errInstallLockBusy and holds,
// anywhere in its tree, a path error whose own error is that value and whose
// path is the lock path. Outer context and a separately joined error such as a
// close failure neither make nor break it; the sentinel on another path, or
// without a path, is not busy. The two hard classes are the refusals of an
// unsafe lock entry and never match the sentinel: a path error on the lock
// path that wraps ELOOP, and a diagnostic wrapping nothing that names the lock
// path and itself calls the lock file unsafe. No message text is frozen.
const (
	lockCauseNone     = "no error"
	lockCauseCanceled = "caller canceled"
	lockCauseDeadline = "caller deadline exceeded"
	lockCauseBusy     = "install lock busy, naming the lock path"
	lockCauseLink     = "symlinked lock entry rejected, naming the lock path"
	lockCauseUnsafe   = "unsafe lock file rejected, naming the lock path"
)

// lockOutcome is what one acquisition observably did, apart from its timing.
type lockOutcome struct {
	Acquired bool
	Cause    string
	Watchdog bool
}

// lockTiming is the expected virtual duration of a call: exactly At, or with
// Window anywhere from At up to, but excluding, Before, which defaults to the
// budget.
type lockTiming struct {
	At     time.Duration
	Window bool
	Before time.Duration
}

func (w lockTiming) check(t *testing.T, got time.Duration) {
	t.Helper()
	before := w.Before
	if before == 0 {
		before = installLockDefaultBudget
	}
	switch {
	case !w.Window && got != w.At:
		t.Errorf("call took %v of virtual time, want exactly %v", got, w.At)
	case w.Window && (got < w.At || got >= before):
		t.Errorf("call took %v of virtual time, want at least %v and less than %v", got, w.At, before)
	}
}

// lockFixture is a private bin directory opened the way the installer opens it,
// and the path of its install lock.
type lockFixture struct {
	dir      string
	lockPath string
	bin      *os.File
}

// fileID is the device and inode an entry names.
type fileID struct {
	Dev uint64
	Ino uint64
}

func newLockFixture(t *testing.T) lockFixture {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("resolve temp root: %v", err)
	}
	dir := filepath.Join(root, "bin")
	mkdirExact(t, dir, 0o700)
	bin, err := openOwnedDir(dir)
	if err != nil {
		t.Fatalf("open bin directory %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = bin.Close() })
	return lockFixture{dir: dir, lockPath: filepath.Join(dir, installLockName), bin: bin}
}

func mkdirExact(t *testing.T, dir string, mode os.FileMode) {
	t.Helper()
	if err := os.Mkdir(dir, mode); err != nil {
		t.Fatalf("create directory %s: %v", dir, err)
	}
	if err := os.Chmod(dir, mode); err != nil {
		t.Fatalf("chmod directory %s: %v", dir, err)
	}
}

// holdInstallLock takes the install lock on its own open of path, as a
// concurrent installer holds it, and returns that open file.
func holdInstallLock(t *testing.T, path string) *os.File {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatalf("open lock holder %s: %v", path, err)
	}
	t.Cleanup(func() { _ = f.Close() })
	if err := f.Chmod(0o600); err != nil {
		t.Fatalf("chmod lock holder %s: %v", path, err)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatalf("lock holder could not take %s: %v", path, err)
	}
	return f
}

func releaseInstallLock(t *testing.T, holder *os.File) {
	t.Helper()
	if err := unix.Flock(int(holder.Fd()), unix.LOCK_UN); err != nil {
		t.Errorf("release lock holder %s: %v", holder.Name(), err)
	}
}

// installLockFree reports whether a separate open of path can take the lock
// now; it releases the lock again at once.
func installLockFree(t *testing.T, path string) bool {
	t.Helper()
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open lock probe %s: %v", path, err)
	}
	defer func() { _ = unix.Close(fd) }()
	switch err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); {
	case err == nil:
		return true
	case errors.Is(err, unix.EWOULDBLOCK):
		return false
	default:
		t.Fatalf("probe lock %s: %v", path, err)
		return false
	}
}

func pathID(t *testing.T, path string) fileID {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		t.Fatalf("lstat %s: %v", path, err)
	}
	return fileID{Dev: uint64(st.Dev), Ino: st.Ino}
}

func openFileID(t *testing.T, f *os.File) fileID {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		t.Fatalf("fstat %s: %v", f.Name(), err)
	}
	return fileID{Dev: uint64(st.Dev), Ino: st.Ino}
}

var unsafeWord = regexp.MustCompile(`(?i)\bunsafe\b`)

// lockErrorNodes calls visit for err and for every error in its tree, through
// both single and joined unwrapping. It visits each node itself, since
// errors.As would stop at the first match.
func lockErrorNodes(err error, visit func(error)) {
	if err == nil {
		return
	}
	visit(err)
	switch node := any(err).(type) {
	case interface{ Unwrap() []error }:
		for _, c := range node.Unwrap() {
			lockErrorNodes(c, visit)
		}
	case interface{ Unwrap() error }:
		lockErrorNodes(node.Unwrap(), visit)
	}
}

func classifyLockError(err error, lockPath string) string {
	if err == nil {
		return lockCauseNone
	}
	switch {
	case errors.Is(err, context.Canceled):
		return lockCauseCanceled
	case errors.Is(err, context.DeadlineExceeded):
		return lockCauseDeadline
	}
	var busy, link, unsafe bool
	lockErrorNodes(err, func(node error) {
		if pe, ok := any(node).(*os.PathError); ok && pe.Path == lockPath {
			busy = busy || pe.Err == errInstallLockBusy //nolint:errorlint // The node must bind the sentinel itself, not a wrapper of it.
			link = link || errors.Is(pe.Err, unix.ELOOP)
		}
		if _, wraps := any(node).(interface{ Unwrap() error }); wraps {
			return
		}
		if _, joins := any(node).(interface{ Unwrap() []error }); joins {
			return
		}
		// A diagnostic that wraps nothing, read on its own text without the
		// lock path, which carries the test's name.
		if text := node.Error(); strings.Contains(text, lockPath) {
			unsafe = unsafe || unsafeWord.MatchString(strings.ReplaceAll(text, lockPath, ""))
		}
	})
	switch {
	case busy && errors.Is(err, errInstallLockBusy):
		return lockCauseBusy
	case errors.Is(err, errInstallLockBusy):
		return "other error: the busy sentinel is not bound to the lock path: " + err.Error()
	case link:
		return lockCauseLink
	case unsafe:
		return lockCauseUnsafe
	default:
		return "other error: " + err.Error()
	}
}

// acquireUnderWatchdog runs acquireBinInstallLock inside the bubble and
// measures the virtual time it took. cancel must cancel ctx; the watchdog uses
// it only after installLockWatchdog, and its firing is part of the outcome. An
// acquired lock is closed at cleanup.
func acquireUnderWatchdog(t *testing.T, ctx context.Context, cancel context.CancelFunc, fx lockFixture) (*os.File, lockOutcome, time.Duration) {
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
			cancel()
			fired <- true
		}
	}()
	start := time.Now()
	lock, err := acquireBinInstallLock(ctx, fx.bin)
	elapsed := time.Since(start)
	close(done)
	out := lockOutcome{Acquired: lock != nil, Cause: classifyLockError(err, fx.lockPath), Watchdog: <-fired}
	if lock != nil {
		t.Cleanup(func() { _ = lock.Close() })
		if err != nil {
			t.Errorf("acquisition returned both a lock and an error: %v", err)
		}
	}
	if err != nil {
		t.Logf("acquisition error after %v: %v", elapsed, err)
	}
	return lock, out, elapsed
}

// TestInstallLockBudget pins the bounded acquisition of the migration install
// lock with real locks on separate opens and virtual time: the 15 s default
// budget, the caller's deadline and cancellation, and the lock's identity.
func TestInstallLockBudget(t *testing.T) {
	type event struct {
		at time.Duration
		// release unlocks the holder; cancel ends the caller. Both happen in
		// one goroutine at one virtual instant, release first.
		release, cancel bool
	}
	tests := map[string]struct {
		holder         bool
		preCanceled    bool
		callerDeadline time.Duration // zero: no caller deadline
		event          *event
		want           lockOutcome
		wantTiming     lockTiming
		// wantHolderOwns: the holder still holds the lock after the call.
		wantHolderOwns bool
	}{
		"success: a lock freed between the penultimate and the final eligible poll is acquired on the final eligible poll": {
			holder: true,
			// One millisecond after the attempt at 14.96 s; the next attempt the
			// ratified cadence makes is at 14.98 s, the last the budget admits.
			event:      &event{at: installLockDefaultBudget - 2*installLockPollCadence + time.Millisecond, release: true},
			want:       lockOutcome{Acquired: true, Cause: lockCauseNone},
			wantTiming: lockTiming{At: installLockDefaultBudget - installLockPollCadence},
		},
		"error: default budget ends a contended wait at exactly 15 s as busy with the install lock path": {
			holder:         true,
			want:           lockOutcome{Cause: lockCauseBusy},
			wantTiming:     lockTiming{At: installLockDefaultBudget},
			wantHolderOwns: true,
		},
		"error: a lock freed between the last eligible poll and the budget's end is not acquired on the boundary retry": {
			holder: true,
			// Half a poll interval after the last attempt the budget admits.
			event:      &event{at: installLockDefaultBudget - installLockPollCadence/2, release: true},
			want:       lockOutcome{Cause: lockCauseBusy},
			wantTiming: lockTiming{At: installLockDefaultBudget},
		},
		"error: a shorter caller deadline between poll ticks ends the wait exactly at that deadline": {
			holder:         true,
			callerDeadline: 1234567891 * time.Nanosecond,
			want:           lockOutcome{Cause: lockCauseDeadline},
			wantTiming:     lockTiming{At: 1234567891 * time.Nanosecond},
			wantHolderOwns: true,
		},
		"error: a caller deadline equal to the default budget reports the caller deadline at exactly 15 s": {
			holder:         true,
			callerDeadline: installLockDefaultBudget,
			want:           lockOutcome{Cause: lockCauseDeadline},
			wantTiming:     lockTiming{At: installLockDefaultBudget},
			wantHolderOwns: true,
		},
		"error: a longer caller deadline does not extend the default budget": {
			holder:         true,
			callerDeadline: 40 * time.Second,
			want:           lockOutcome{Cause: lockCauseBusy},
			wantTiming:     lockTiming{At: installLockDefaultBudget},
			wantHolderOwns: true,
		},
		"error: cancellation during established contention returns the caller cancellation without the lock": {
			holder:         true,
			event:          &event{at: 150*installLockPollCadence + installLockPollCadence/2, cancel: true},
			want:           lockOutcome{Cause: lockCauseCanceled},
			wantTiming:     lockTiming{At: 150*installLockPollCadence + installLockPollCadence/2, Window: true},
			wantHolderOwns: true,
		},
		"error: an already ended caller is refused although the lock is available": {
			preCanceled: true,
			want:        lockOutcome{Cause: lockCauseCanceled},
			wantTiming:  lockTiming{Window: true},
		},
		"error: a lock freed at the instant the caller ends between poll ticks is not acquired by the next retry": {
			holder:     true,
			event:      &event{at: 150*installLockPollCadence + installLockPollCadence/2, release: true, cancel: true},
			want:       lockOutcome{Cause: lockCauseCanceled},
			wantTiming: lockTiming{At: 150*installLockPollCadence + installLockPollCadence/2, Window: true},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fx := newLockFixture(t)
				var holder *os.File
				if tt.holder {
					holder = holdInstallLock(t, fx.lockPath)
				} else {
					f, err := os.OpenFile(fx.lockPath, os.O_RDWR|os.O_CREATE, 0o600)
					if err != nil {
						t.Fatalf("create lock file: %v", err)
					}
					if err := errors.Join(f.Chmod(0o600), f.Close()); err != nil {
						t.Fatalf("prepare lock file: %v", err)
					}
				}
				before := pathID(t, fx.lockPath)

				base, cancelBase := context.WithCancel(t.Context())
				t.Cleanup(cancelBase)
				ctx := base
				if tt.callerDeadline > 0 {
					var cancelDeadline context.CancelFunc
					ctx, cancelDeadline = context.WithDeadline(base, time.Now().Add(tt.callerDeadline))
					t.Cleanup(cancelDeadline)
				}
				if tt.preCanceled {
					cancelBase()
				}
				eventDone := make(chan struct{})
				if ev := tt.event; ev != nil {
					go func() {
						defer close(eventDone)
						time.Sleep(ev.at)
						if ev.release {
							releaseInstallLock(t, holder)
						}
						if ev.cancel {
							cancelBase()
						}
					}()
				} else {
					close(eventDone)
				}

				lock, got, elapsed := acquireUnderWatchdog(t, ctx, cancelBase, fx)
				if diff := gocmp.Diff(tt.want, got); diff != "" {
					t.Errorf("acquisition outcome mismatch (-want +got):\n%s", diff)
				}
				tt.wantTiming.check(t, elapsed)
				// A row whose event lies after the call's end still waits for it,
				// so no goroutine outlives the bubble.
				<-eventDone
				if lock != nil {
					// An acquired lock is the original entry, excludes a separate
					// open while it is held and leaves the lock free once closed.
					if diff := gocmp.Diff(before, openFileID(t, lock)); diff != "" {
						t.Errorf("acquired lock is not the original lock entry (-want +got):\n%s", diff)
					}
					if installLockFree(t, fx.lockPath) {
						t.Errorf("a separate open took the install lock while the acquired lock was open")
					}
					if err := lock.Close(); err != nil {
						t.Fatalf("close acquired lock: %v", err)
					}
				}

				if diff := gocmp.Diff(before, pathID(t, fx.lockPath)); diff != "" {
					t.Errorf("install lock path no longer names the original file (-want +got):\n%s", diff)
				}
				if holder != nil {
					if diff := gocmp.Diff(before, openFileID(t, holder)); diff != "" {
						t.Errorf("holder's open file is not the lock path's file (-want +got):\n%s", diff)
					}
				}
				free := installLockFree(t, fx.lockPath)
				if tt.wantHolderOwns && free {
					t.Errorf("the original holder no longer owns the install lock after the call")
				}
				if !tt.wantHolderOwns && !free {
					t.Errorf("the install lock is still held after a call that returned without it")
				}
			})
		})
	}
}

// TestInstallLockLifecycle pins that a timed-out call leaves the holder and the
// lock entry alone, that a fresh call then acquires a lock that excludes a
// second open until it is closed, and that an unsafe lock entry is still a hard
// error of its own class naming the lock path, returned before the first retry
// poll.
func TestInstallLockLifecycle(t *testing.T) {
	// A standalone case: two calls in sequence on one fixture.
	t.Run("success: after a timed-out call and the holder's release a fresh call acquires an exclusive lock within the budget", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fx := newLockFixture(t)
			holder := holdInstallLock(t, fx.lockPath)
			before := pathID(t, fx.lockPath)

			ctx, cancel := context.WithCancel(t.Context())
			t.Cleanup(cancel)
			_, got, elapsed := acquireUnderWatchdog(t, ctx, cancel, fx)
			if diff := gocmp.Diff(lockOutcome{Cause: lockCauseBusy}, got); diff != "" {
				t.Fatalf("contended call outcome mismatch (-want +got):\n%s", diff)
			}
			lockTiming{At: installLockDefaultBudget}.check(t, elapsed)
			if diff := gocmp.Diff(before, pathID(t, fx.lockPath)); diff != "" {
				t.Fatalf("timed-out call replaced the contended lock entry (-want +got):\n%s", diff)
			}
			// A failed probe ends the row before any further acquisition.
			if installLockFree(t, fx.lockPath) {
				t.Fatalf("the holder lost the install lock to a timed-out call")
			}

			if err := holder.Close(); err != nil {
				t.Fatalf("close holder: %v", err)
			}
			if !installLockFree(t, fx.lockPath) {
				t.Fatalf("the install lock is still held after the holder closed it")
			}
			ctx2, cancel2 := context.WithCancel(t.Context())
			t.Cleanup(cancel2)
			lock, got, elapsed := acquireUnderWatchdog(t, ctx2, cancel2, fx)
			if diff := gocmp.Diff(lockOutcome{Acquired: true, Cause: lockCauseNone}, got); diff != "" {
				t.Fatalf("fresh call outcome mismatch (-want +got):\n%s", diff)
			}
			lockTiming{Window: true}.check(t, elapsed)
			if diff := gocmp.Diff(before, openFileID(t, lock)); diff != "" {
				t.Errorf("acquired lock is not the original lock entry (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(before, pathID(t, fx.lockPath)); diff != "" {
				t.Errorf("acquisition replaced the lock entry (-want +got):\n%s", diff)
			}
			if installLockFree(t, fx.lockPath) {
				t.Errorf("a separate open took the install lock while the acquired lock was open")
			}
			if err := lock.Close(); err != nil {
				t.Fatalf("close acquired lock: %v", err)
			}
			if !installLockFree(t, fx.lockPath) {
				t.Errorf("the install lock is still held after the acquired lock was closed")
			}
		})
	})

	tests := map[string]struct {
		prepare func(t *testing.T, fx lockFixture)
		want    lockOutcome
	}{
		"error: a symlinked lock entry is rejected as a link naming the lock path before the first retry poll": {
			prepare: func(t *testing.T, fx lockFixture) {
				decoy := filepath.Join(filepath.Dir(fx.dir), "decoy.lock")
				writeExact(t, decoy, nil, 0o600)
				if err := os.Symlink(decoy, fx.lockPath); err != nil {
					t.Fatalf("create symlinked lock entry: %v", err)
				}
			},
			want: lockOutcome{Cause: lockCauseLink},
		},
		"error: a group-writable lock file is rejected as unsafe naming the lock path before the first retry poll": {
			prepare: func(t *testing.T, fx lockFixture) { writeExact(t, fx.lockPath, nil, 0o620) },
			want:    lockOutcome{Cause: lockCauseUnsafe},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fx := newLockFixture(t)
				tt.prepare(t, fx)
				root := filepath.Dir(fx.dir)
				before := inventory(t, root)

				ctx, cancel := context.WithCancel(t.Context())
				t.Cleanup(cancel)
				_, got, elapsed := acquireUnderWatchdog(t, ctx, cancel, fx)
				if diff := gocmp.Diff(tt.want, got); diff != "" {
					t.Errorf("unsafe lock entry outcome mismatch (-want +got):\n%s", diff)
				}
				// A hard refusal waits for no retry: it returns strictly before the
				// first retry poll.
				lockTiming{Window: true, Before: installLockPollCadence}.check(t, elapsed)
				if diff := gocmp.Diff(before, inventory(t, root)); diff != "" {
					t.Errorf("unsafe lock refusal changed the fixture (-want +got):\n%s", diff)
				}
			})
		})
	}
}

// inventoryEntry is the observable state of one entry below a fixture root.
type inventoryEntry struct {
	Kind   string
	Mode   os.FileMode
	Size   int64
	SHA256 string
	Link   string
	Ino    uint64
}

// inventory lists every entry below root without following symlinks, keyed by
// its path relative to root.
func inventory(t *testing.T, root string) map[string]inventoryEntry {
	t.Helper()
	out := make(map[string]inventoryEntry)
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == root {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		var st unix.Stat_t
		if err := unix.Lstat(path, &st); err != nil {
			return &os.PathError{Op: "lstat", Path: path, Err: err}
		}
		e := inventoryEntry{Mode: os.FileMode(st.Mode & 0o7777), Ino: st.Ino}
		switch uint32(st.Mode) & unix.S_IFMT {
		case unix.S_IFDIR:
			e.Kind = "dir"
		case unix.S_IFREG:
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			e.Kind, e.Size, e.SHA256 = "file", int64(len(data)), digestHex(data)
		case unix.S_IFLNK:
			target, err := os.Readlink(path)
			if err != nil {
				return err
			}
			e.Kind, e.Link = "symlink", target
		default:
			e.Kind = "other"
		}
		out[rel] = e
		return nil
	})
	if err != nil {
		t.Fatalf("inventory %s: %v", root, err)
	}
	return out
}

func digestHex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// writeExact creates path with data and exactly mode, whatever the umask.
func writeExact(t *testing.T, path string, data []byte, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}
