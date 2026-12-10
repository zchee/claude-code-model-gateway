// Copyright 2026 The claude-model-gateway Authors.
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

//go:build process && unix

package selfinstall

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

// hlrTInheritorHelper names the child that keeps the duplicates of the home lock's descriptors it was started with.
const hlrTInheritorHelper = "home-lock-inheritor"

// hlrTTakerHelper names the child that makes the WithEligibleHome calls a row would otherwise make itself while the
// lock may be held elsewhere, so that a call that waits is ended by the child's runner instead of blocking the row.
const hlrTTakerHelper = "home-lock-taker"

// Modes of the taker child.
const (
	// hlrTModePublish: one call whose operation reports "ran operation" and publishes the command launcher.
	hlrTModePublish = "publish"
	// hlrTModeWitness: one call whose operation reports "ran operation" and "witness <result>" of a fresh flock of the
	// home, which the call's own lock must refuse.
	hlrTModeWitness = "witness"
	// hlrTModeHoldThenTake: one call whose operation reports "holding <pid>", makes the publish call from inside with
	// its reports prefixed "inner ", reports "inner done" and reads its input until it ends.
	hlrTModeHoldThenTake = "hold-then-take"
)

var errHlrTOperation = errors.New("operation failed while a child kept a duplicate of the lock")

// hlrTPanicValue is what the panicking operation panics with.
const hlrTPanicValue = "operation panicked while a child kept a duplicate of the lock"

// hlrTPublishedMode is the mode the publication gives the command launcher.
const hlrTPublishedMode fs.FileMode = 0o600

// hlrTExit is how a release row leaves WithEligibleHome.
type hlrTExit int

const (
	// hlrTReturn: the operation returns nil.
	hlrTReturn hlrTExit = iota
	// hlrTFail: the operation returns errHlrTOperation.
	hlrTFail
	// hlrTPanic: the operation panics with hlrTPanicValue.
	hlrTPanic
	// hlrTCancelInside: the operation cancels the call's context and returns the context's error.
	hlrTCancelInside
	// hlrTCancelUnderLock: the context is cancelled under the lock, at the first lookup of the eligibility check that
	// is repeated there, before the operation; the operation must not run.
	hlrTCancelUnderLock
	// hlrTWithdrawnUnderLock: the pinned Node command launcher appears under the lock at the same point, so that the
	// repeated eligibility check refuses the home.
	hlrTWithdrawnUnderLock
	// hlrTCheckErrorUnderLock: history that cannot be read appears under the lock at the same point, so that the
	// repeated eligibility check fails with an error.
	hlrTCheckErrorUnderLock
	// hlrTNilOperation: the call is given no operation, which it refuses under the lock today.
	hlrTNilOperation
	// hlrTPublishDeferred: the operation publishes the command launcher, and its own deferred work, which runs after
	// the publication, probes the home.
	hlrTPublishDeferred
)

// TestHomeLockReleasedDespiteInheritedDescriptor covers the release of the home publication lock. A child forked while
// the lock is held shares the open file description of the lock's descriptor; a release that only closes the
// descriptor leaves the flock in place for as long as that child keeps its copy, and the next command is refused as
// busy although nobody is inside the critical section. In every row a child started under the lock keeps duplicates of
// the lock's descriptors from before WithEligibleHome returns until the row has made all of its observations. After
// the call has returned, whichever way it left, a fresh flock of the home must be granted at once, this process must
// no longer have any descriptor of the home, and, where the home is still eligible, the next WithEligibleHome, made
// in a process of its own, must run its operation under a held lock.
//
// The calls made in this process start while nobody holds the lock, so they cannot wait for it. Every call made while
// the lock may be held elsewhere runs in a taker child whose runner ends and reaps it at cpeTContenderLimit.
func TestHomeLockReleasedDespiteInheritedDescriptor(t *testing.T) {
	tests := map[string]struct {
		exit hlrTExit
	}{
		// Catches a release that closes the descriptor without unlocking it first.
		"success: the lock is free at once after the operation returns while a child forked under the lock keeps its duplicate": {
			exit: hlrTReturn,
		},
		// Catches an unlock skipped when the operation fails.
		"error: the lock is free at once after the operation fails while a child forked under the lock keeps its duplicate": {
			exit: hlrTFail,
		},
		// Catches an unlock that only an orderly return reaches; the panic itself must pass through unchanged.
		"error: the lock is free at once after the operation panics while a child forked under the lock keeps its duplicate": {
			exit: hlrTPanic,
		},
		// Catches an unlock skipped when the operation ends on its cancelled context.
		"error: the lock is free at once after the operation ends on its cancelled context while a child forked under the lock keeps its duplicate": {
			exit: hlrTCancelInside,
		},
		// Catches an unlock skipped on the cancellation found under the lock, and a body that runs the operation on a
		// context that was cancelled before it.
		"error: the operation does not run and the lock is free at once after the context is cancelled under the lock before the operation while a child forked under the lock keeps its duplicate": {
			exit: hlrTCancelUnderLock,
		},
		// Catches an unlock skipped when the eligibility check repeated under the lock refuses the home.
		"error: the lock is free at once after eligibility is withdrawn under the lock while a child forked under the lock keeps its duplicate": {
			exit: hlrTWithdrawnUnderLock,
		},
		// Catches an unlock skipped when the eligibility check repeated under the lock fails with an error.
		"error: the lock is free at once after the eligibility check fails under the lock while a child forked under the lock keeps its duplicate": {
			exit: hlrTCheckErrorUnderLock,
		},
		// Catches an unlock skipped when the call refuses a missing operation under the lock. A body that refuses it
		// before taking the lock leaves nothing to release and passes. The row does not prove that the refusal comes
		// before the lock is taken: a body that takes the lock and refuses before any further lookup starts no child
		// here, so even a release that only closes passes; the body review covers that order.
		"error: the lock is free at once after a missing operation is refused while a child forked under the lock keeps its duplicate": {
			exit: hlrTNilOperation,
		},
		// Catches a lock given up when the publication ends instead of when the operation returns.
		"success: the lock is held through the operation's deferred work after publication and is free at once after it returns while a child forked under the lock keeps its duplicate": {
			exit: hlrTPublishDeferred,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			sandbox := hlrTSandbox(t, h)
			if tt.exit == hlrTWithdrawnUnderLock || tt.exit == hlrTCheckErrorUnderLock {
				// Only the legacy launcher or the migration history, not the directories that hold them, should
				// appear under lock: a legacy gateway home that appears after the anchor observed the home is a
				// topology change, which the anchor refuses before the check the row is about can run.
				sinsTMkdir(t, filepath.Dir(h.gatewayHome), 0o700)
				sinsTMkdir(t, h.gatewayHome, 0o700)
			}
			cpeTAge(t, h.root)
			want := cpeTTree(t, h.root)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var child *hlrTInheritor
			resolver := h.resolver()
			switch tt.exit {
			case hlrTCancelUnderLock:
				resolver = hlrTGatedResolver(h, func() {
					child = hlrTInherit(t, sandbox, h.home)
					cancel()
				})
			case hlrTWithdrawnUnderLock:
				resolver = hlrTGatedResolver(h, func() {
					child = hlrTInherit(t, sandbox, h.home)
					if err := os.WriteFile(h.launcher, h.imageBytes(t, cpeTNodeCommand), 0o600); err != nil {
						t.Fatalf("fixture: write the legacy launcher under the home lock: %v", err)
					}
					want = cpeTTree(t, h.root)
				})
			case hlrTCheckErrorUnderLock:
				resolver = hlrTGatedResolver(h, func() {
					child = hlrTInherit(t, sandbox, h.home)
					cpeTPlaceHistory(t, h.gatewayHome, cpeTInvalid)
					want = cpeTTree(t, h.root)
				})
			case hlrTNilOperation:
				resolver = hlrTGatedResolver(h, func() { child = hlrTInherit(t, sandbox, h.home) })
			}
			ran := false
			var deferred error
			operation := func(ctx context.Context) error {
				ran = true
				switch tt.exit {
				case hlrTReturn:
					child = hlrTInherit(t, sandbox, h.home)
					return nil
				case hlrTFail:
					child = hlrTInherit(t, sandbox, h.home)
					return errHlrTOperation
				case hlrTPanic:
					child = hlrTInherit(t, sandbox, h.home)
					panic(hlrTPanicValue)
				case hlrTCancelInside:
					child = hlrTInherit(t, sandbox, h.home)
					cancel()
					return ctx.Err()
				case hlrTPublishDeferred:
					child = hlrTInherit(t, sandbox, h.home)
					defer func() {
						deferred = hlrTProbe(h.home)
						want = cpeTTree(t, h.root)
					}()
					return cpeTPublishCommandCall(t, ctx, resolver, h.publication())
				default:
					// The under-lock exits must not reach the operation; it honours the cancellation if it is reached.
					return ctx.Err()
				}
			}
			if tt.exit == hlrTNilOperation {
				operation = nil
			}

			var err error
			var panicked any
			func() {
				defer func() { panicked = recover() }()
				err = WithEligibleHome(ctx, resolver, operation)
			}()
			if child == nil && tt.exit == hlrTNilOperation && !ran && panicked == nil && err != nil && strings.Contains(err.Error(), "missing operation") {
				// The body refused the missing operation before taking the lock: there is no release to observe, and
				// none may be left behind.
				if err := hlrTProbe(h.home); err != nil {
					t.Errorf("fresh flock of the home after a missing operation was refused = %v; want it granted", err)
				}
				hlrTNoDescriptors(t, h)
				cpeTUnchanged(t, "WithEligibleHome() without an operation", h.root, want)
				return
			}
			if child == nil {
				t.Fatalf("UNDETERMINED: no child inherited the home lock while it was held (ran=%v, err=%v, panic=%v); the release is unobserved", ran, err, panicked)
			}

			if tt.exit != hlrTPanic && panicked != nil {
				t.Errorf("WithEligibleHome() panicked with %v; want it to return", panicked)
			}
			switch tt.exit {
			case hlrTReturn:
				if err != nil || !ran {
					t.Errorf("WithEligibleHome() = %v (ran %v); want nil after running the operation", err, ran)
				}
			case hlrTFail:
				if !errors.Is(err, errHlrTOperation) {
					t.Errorf("WithEligibleHome() = %v; want the operation's error %v", err, errHlrTOperation)
				}
			case hlrTPanic:
				if panicked != any(hlrTPanicValue) {
					t.Errorf("WithEligibleHome() panicked with %v and returned %v; want the operation's panic %q passed on", panicked, err, hlrTPanicValue)
				}
			case hlrTCancelInside:
				if !errors.Is(err, context.Canceled) || !ran {
					t.Errorf("WithEligibleHome() = %v (ran %v); want the cancellation %v after running the operation", err, ran, context.Canceled)
				}
			case hlrTCancelUnderLock:
				if !errors.Is(err, context.Canceled) || ran {
					t.Errorf("WithEligibleHome() = %v (ran %v); want the cancellation %v without running the operation", err, ran, context.Canceled)
				}
			case hlrTWithdrawnUnderLock:
				if ran {
					t.Errorf("WithEligibleHome() ran the operation on a home that became ineligible under the lock")
				}
				cpeTCheckRefusal(t, "WithEligibleHome() after eligibility was withdrawn under the lock", err)
			case hlrTCheckErrorUnderLock:
				if ran || err == nil {
					t.Errorf("WithEligibleHome() = %v (ran %v); want the eligibility check's error without running the operation", err, ran)
				}
				h.checkInput(t, "WithEligibleHome() after the eligibility check failed under the lock", err, cpeTInputHistory)
			case hlrTNilOperation:
				if err == nil || !strings.Contains(err.Error(), "missing operation") {
					t.Errorf("WithEligibleHome() without an operation = %v; want its missing-operation error", err)
				}
			case hlrTPublishDeferred:
				if err != nil || !ran {
					t.Errorf("WithEligibleHome(PublishCommand) = %v (ran %v); want nil after running the operation", err, ran)
				}
				if !errors.Is(deferred, unix.EWOULDBLOCK) {
					t.Errorf("fresh flock of the home from the operation's deferred work after publication = %v; want it refused while the operation has not returned", deferred)
				}
				hlrTCheckPublished(t, h)
			}

			// The call has returned, and the child keeps its duplicates until it is joined below.
			if err := hlrTProbe(h.home); err != nil {
				t.Errorf("fresh flock of the home after WithEligibleHome() returned, while a child forked under the lock keeps a duplicate of its descriptor = %v; want it granted at once", err)
			}
			hlrTNoDescriptors(t, h)
			if tt.exit != hlrTWithdrawnUnderLock && tt.exit != hlrTCheckErrorUnderLock {
				hlrTTakeAgain(t, sandbox, h)
			}
			child.check(t)
			cpeTUnchanged(t, "WithEligibleHome() and its release", h.root, want)
		})
	}
}

// TestHomeLockRefusesLiveHolder covers the refusal that the release must keep. While another WithEligibleHome is inside
// its critical section, a taker in a process of its own and a second taker inside the holder's own process are both
// refused as busy without waiting, run nothing and change nothing in the home; after the refusal the holder still
// excludes a fresh open, and once it has left, a publication succeeds. Every call that could wait runs in a child whose
// runner ends and reaps it at its limit.
func TestHomeLockRefusesLiveHolder(t *testing.T) {
	tests := map[string]struct {
		// inside makes the second taker inside the holder's own process instead of in a process of its own.
		inside bool
	}{
		// Catches a taker that waits for the holder, and a busy refusal turned into a success without publication.
		"error: a taker in a process of its own is refused as busy at once, runs nothing and changes nothing while another process is inside the critical section": {},
		// Catches the same for a lock that only excludes other processes, such as a record lock, or a lock the holder's
		// process would take again.
		"error: a second taker inside the holder's own process is refused as busy at once, runs nothing and changes nothing": {
			inside: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			sandbox := hlrTSandbox(t, h)
			cpeTAge(t, h.root)
			before := cpeTTree(t, h.root)

			var holder *hlrTChild
			var wantHolder []string
			if tt.inside {
				holder = hlrTStart(t, sandbox, hlrTTakerHelper, nil, cpeTHolderLimit, hlrTTakerArgs(h, hlrTModeHoldThenTake)...)
				if !holder.await(func(_ int, line string) bool { return line == "inner done" }) {
					err := holder.join()
					t.Fatalf("the holder did not report its inner call (lines=%q, run=%v, stderr=%s)", holder.lines, err, holder.stderr.String())
				}
				var inner []string
				for _, report := range hlrTReports(holder.lines) {
					if strings.HasPrefix(report, "inner ") && report != "inner done" {
						inner = append(inner, report)
					}
				}
				hlrTCheckBusy(t, "the second WithEligibleHome inside the holder's process", inner, "inner ", h)
				wantHolder = []string{fmt.Sprintf("holding %d", holder.cmd.Process.Pid), "returned <nil>"}
			} else {
				holder = hlrTStart(t, sandbox, "home-lock-holder", nil, cpeTHolderLimit, h.home)
				if !holder.await(func(pid int, line string) bool { return line == fmt.Sprintf("holding %d", pid) }) {
					err := holder.join()
					t.Fatalf("UNDETERMINED: the holder did not report holding the home lock (lines=%q, run=%v, stderr=%s)", holder.lines, err, holder.stderr.String())
				}
				if err := hlrTProbe(h.home); !errors.Is(err, unix.EWOULDBLOCK) {
					t.Fatalf("UNDETERMINED: fresh flock of the home while the holder is inside its critical section = %v; want it refused", err)
				}
				taker := hlrTStart(t, sandbox, hlrTTakerHelper, nil, cpeTContenderLimit, hlrTTakerArgs(h, hlrTModePublish)...)
				if runErr := taker.join(); runErr != nil {
					t.Errorf("the taker ended with %v; want it to return by itself within %v\nlines: %q\nstderr: %s", runErr, cpeTContenderLimit, taker.lines, taker.stderr.String())
				}
				hlrTCheckBusy(t, "the taker's WithEligibleHome while another process was inside the critical section", hlrTReports(taker.lines), "", h)
				wantHolder = []string{fmt.Sprintf("holding %d", holder.cmd.Process.Pid), "returned <nil>"}
			}

			// After the refusal and before the holder leaves, the holder still excludes a fresh open.
			if err := hlrTProbe(h.home); !errors.Is(err, unix.EWOULDBLOCK) {
				t.Errorf("fresh flock of the home after the refusal, while the holder has not left = %v; want it refused", err)
			}
			cpeTUnchanged(t, "a taker refused while another call was inside the critical section", h.root, before)

			// The holder leaves its critical section: its call returns nil, and the lock is free.
			runErr := holder.join()
			var holderReports []string
			for _, report := range hlrTReports(holder.lines) {
				if !strings.HasPrefix(report, "inner ") {
					holderReports = append(holderReports, report)
				}
			}
			if diff := gocmp.Diff(wantHolder, holderReports); diff != "" || runErr != nil {
				t.Fatalf("the holder's reports (-want +got):\n%s\nall lines: %q\nrun: %v\nstderr: %s", diff, holder.lines, runErr, holder.stderr.String())
			}
			if err := hlrTProbe(h.home); err != nil {
				t.Errorf("fresh flock of the home after the holder left its critical section = %v; want it granted", err)
			}
			publisher := hlrTStart(t, sandbox, hlrTTakerHelper, nil, cpeTContenderLimit, hlrTTakerArgs(h, hlrTModePublish)...)
			runErr = publisher.join()
			if diff := gocmp.Diff([]string{"ran operation", "returned <nil>"}, hlrTReports(publisher.lines)); diff != "" || runErr != nil {
				t.Errorf("publication after the holder left (-want +got reports):\n%s\nall lines: %q\nrun: %v\nstderr: %s", diff, publisher.lines, runErr, publisher.stderr.String())
			}
			hlrTCheckPublished(t, h)
		})
	}
}

// hlrTSandboxKey names the variable that gatewaytest sets to a helper child's sandbox.
const hlrTSandboxKey = "MODEL_GATEWAY_TEST_SANDBOX"

// hlrTSandbox returns the scenario's private enclosing sandbox: the directory holding the root of h, which is the
// subtest's own temporary directory. When the scenario starts it must be owned by this user, closed to others and hold
// the root alone, so that every helper child of the scenario shares it with the home and with nobody else. Each
// child's scratch directory is created beside the root, outside the inventory the rows compare.
func hlrTSandbox(t *testing.T, h *cpeTHome) string {
	t.Helper()
	sandbox := filepath.Dir(h.root)
	var st unix.Stat_t
	if err := unix.Stat(sandbox, &st); err != nil {
		t.Fatalf("fixture: stat the sandbox %s: %v", sandbox, err)
	}
	entries, err := os.ReadDir(sandbox)
	if err != nil {
		t.Fatalf("fixture: list the sandbox %s: %v", sandbox, err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	if diff := gocmp.Diff([]string{filepath.Base(h.root)}, names); diff != "" || st.Uid != uint32(os.Geteuid()) || st.Mode&0o077 != 0 {
		t.Fatalf("UNDETERMINED: the directory %s holding the scenario's root is not private to the scenario (owner %d, mode %#o; -want +got entries):\n%s", sandbox, st.Uid, st.Mode&0o777, diff)
	}
	if err := hlrTInside(sandbox, h.root); err != nil {
		t.Fatalf("UNDETERMINED: %v", err)
	}
	return sandbox
}

// hlrTInside returns an error unless path is a clean absolute path strictly below the clean absolute directory sandbox.
// The comparison is lexical: the rows resolve every fixture path before they hand it on.
func hlrTInside(sandbox, path string) error {
	if !filepath.IsAbs(sandbox) || filepath.Clean(sandbox) != sandbox || !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return fmt.Errorf("sandbox %q or path %q is not a clean absolute path", sandbox, path)
	}
	if rel, err := filepath.Rel(sandbox, path); err != nil || rel == "." || !filepath.IsLocal(rel) {
		return fmt.Errorf("path %s lies outside the sandbox %s", path, sandbox)
	}
	return nil
}

// hlrTCheckPublished requires the command launcher of h to be a regular file with the publication's mode.
func hlrTCheckPublished(t *testing.T, h *cpeTHome) {
	t.Helper()
	info, err := os.Lstat(h.launcher)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != hlrTPublishedMode {
		t.Errorf("published launcher %s = %v, %v; want a regular file with mode %v", h.launcher, info, err, hlrTPublishedMode)
	}
}

// hlrTCheckBusy requires reports, each led by prefix, to be exactly the busy refusal of the home of h: the busy
// diagnostic followed by the whole home and then nothing or ": " and a cause naming no other path of h, the home as
// the path of the *fs.PathError, EWOULDBLOCK as the cause, and no operation run.
func hlrTCheckBusy(t *testing.T, call string, reports []string, prefix string, h *cpeTHome) {
	t.Helper()
	want := []string{prefix + "returned " + cpeTBusy + h.home, prefix + "path " + h.home, prefix + "wouldblock"}
	got := slices.Clone(reports)
	if len(got) > 0 {
		if rest, ok := strings.CutPrefix(got[0], want[0]); ok && (rest == "" || strings.HasPrefix(rest, ": ")) {
			for _, other := range h.competitors() {
				// The home itself may be named again by the cause, as cpeTCheckPath allows.
				if !strings.Contains(h.home, other) && strings.Contains(rest, other) {
					t.Errorf("%s: busy diagnostic %q names %s after the home", call, got[0], other)
				}
			}
			got[0] = want[0]
		}
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("%s reports (-want +got, the busy line compared up to the home):\n%s\nall reports: %q", call, diff, reports)
	}
}

// hlrTNoDescriptors requires this process to have no descriptor of the home of h left. A descriptor number reused by
// another open refers to another file, so only a descriptor of the home itself can fail this.
func hlrTNoDescriptors(t *testing.T, h *cpeTHome) {
	t.Helper()
	left, err := hlrTDescriptorsOf(h.home)
	if err != nil {
		t.Fatalf("fixture: list this process's descriptors of the home: %v", err)
	}
	if len(left) != 0 {
		t.Errorf("this process still has descriptors %v of the home after WithEligibleHome() returned; want the lock's descriptor closed", left)
	}
}

// hlrTProbe tries a nonblocking exclusive flock of dir on a fresh descriptor, as the next command would. A flock it is
// granted is unlocked before the descriptor is closed, so that a child forked meanwhile cannot keep it.
func hlrTProbe(dir string) error {
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	if err := hlrTFlock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return err
	}
	return hlrTFlock(fd, unix.LOCK_UN)
}

// hlrTFlock calls flock, repeating the call only while it is interrupted.
func hlrTFlock(fd, how int) error {
	for {
		if err := unix.Flock(fd, how); !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

// hlrTDescriptorsOf returns the numbers of this process's descriptors that refer to the directory dir.
func hlrTDescriptorsOf(dir string) ([]int, error) {
	var want unix.Stat_t
	if err := unix.Stat(dir, &want); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir("/dev/fd")
	if err != nil {
		return nil, err
	}
	var numbers []int
	for _, entry := range entries {
		fd, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		// The listing's own descriptor is closed by now and fails here, as does any other number closed meanwhile.
		var st unix.Stat_t
		if unix.Fstat(fd, &st) == nil && st.Dev == want.Dev && st.Ino == want.Ino {
			numbers = append(numbers, fd)
		}
	}
	return numbers, nil
}

// hlrTLockHolders returns the numbers of this process's descriptors that refer to dir and hold its flock. It is called
// only while a fresh flock of dir is refused: a duplicate of the holder's open file description is then granted the
// flock that description already holds, without waiting and without any change, and a duplicate of any other
// description of dir is refused, so the probe takes nothing.
func hlrTLockHolders(t *testing.T, dir string) []int {
	t.Helper()
	numbers, err := hlrTDescriptorsOf(dir)
	if err != nil {
		t.Fatalf("fixture: list this process's descriptors of %s: %v", dir, err)
	}
	var holders []int
	for _, fd := range numbers {
		dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			continue
		}
		if hlrTFlock(dup, unix.LOCK_EX|unix.LOCK_NB) == nil {
			holders = append(holders, fd)
		}
		// Another descriptor of the same description remains, so closing this one releases nothing.
		_ = unix.Close(dup)
	}
	return holders
}

// hlrTGatedResolver resolves like the resolver of h and runs gate once, at the first lookup made while a fresh flock of
// the home is refused. In WithEligibleHome that is the first lookup of the eligibility check repeated under the lock.
func hlrTGatedResolver(h *cpeTHome, gate func()) paths.Resolver {
	fired := false
	lookup := func(key string) (string, bool) {
		if !fired && errors.Is(hlrTProbe(h.home), unix.EWOULDBLOCK) {
			fired = true
			gate()
		}
		value, ok := h.env[key]
		return value, ok
	}
	home := func() (string, error) { return "", errors.New("no account home lookup in tests") }
	return paths.New(lookup, home, func() (string, error) { return "/", nil })
}

// hlrTChild is a helper child started through gatewaytest whose input the row ends and whose output lines it reads.
type hlrTChild struct {
	cmd     *exec.Cmd
	input   *os.File
	feed    *os.File
	recv    *io.PipeReader
	scanner *bufio.Scanner
	stderr  bytes.Buffer
	done    chan error
	lines   []string
	joined  bool
	runErr  error
}

// hlrTStart starts the helper in the scenario's sandbox with args, the extra descriptors after the fixture's working
// directory and the runner's limit, at which the runner kills and reaps the child, and registers its join as a cleanup
// at once. gatewaytest creates the child's scratch directory directly in the sandbox, beside the scenario's root.
func hlrTStart(t *testing.T, sandbox, helper string, extra []*os.File, limit time.Duration, args ...string) *hlrTChild {
	t.Helper()
	env := gatewaytest.NewEnv(sandbox, nil, nil, nil)
	cmd, err := env.HelperCommand(t, helper, args...)
	if err != nil {
		t.Fatal(err)
	}
	input, feed, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	recv, out := io.Pipe()
	c := &hlrTChild{cmd: cmd, input: input, feed: feed, recv: recv, scanner: bufio.NewScanner(recv), done: make(chan error, 1)}
	cmd.Stdin, cmd.Stdout, cmd.Stderr, cmd.ExtraFiles = input, out, &c.stderr, extra
	go func() {
		err := env.RunFixtureWithin(cmd, limit)
		_ = out.Close()
		c.done <- err
	}()
	t.Cleanup(func() { _ = c.join() })
	return c
}

// await reads output lines until match accepts one for the started process and reports whether it came. A child that
// never sends it ends at its runner's limit, which ends the output.
func (c *hlrTChild) await(match func(pid int, line string) bool) bool {
	for c.scanner.Scan() {
		line := c.scanner.Text()
		c.lines = append(c.lines, line)
		// The output arrives only after the runner started the child, so its process is known by now.
		if c.cmd.Process != nil && match(c.cmd.Process.Pid, line) {
			return true
		}
	}
	return false
}

// join ends the child's input, reads the rest of its output and waits for its runner, which returns by the child's
// limit. Later calls return the result of the first.
func (c *hlrTChild) join() error {
	if !c.joined {
		c.joined = true
		_ = c.feed.Close()
		for c.scanner.Scan() {
			c.lines = append(c.lines, c.scanner.Text())
		}
		_, _ = io.Copy(io.Discard, c.recv)
		c.runErr = <-c.done
		_ = c.recv.Close()
		_ = c.input.Close()
	}
	return c.runErr
}

// hlrTReports keeps the lines a helper of these rows reports, dropping what the test binary itself prints after the
// helper returns, such as its PASS line.
func hlrTReports(lines []string) []string {
	var reports []string
	for _, line := range lines {
		for _, prefix := range []string{"holding ", "kept ", "inherited ", "returned ", "path ", "wouldblock", "ran operation", "witness ", "inner "} {
			if strings.HasPrefix(line, prefix) {
				reports = append(reports, line)
				break
			}
		}
	}
	return reports
}

// hlrTInheritor is a child started while the home lock was held, with duplicates of the descriptors that held it, the
// way a child forked at that moment inherits them.
type hlrTInheritor struct {
	*hlrTChild
	count int
}

// hlrTInherit starts the inheriting child while the lock of dir is held and waits until it reports holding its
// duplicates. This process's own duplicates are closed before it returns, so that from then on only the lock's owner
// and the child refer to the lock's open file description.
func hlrTInherit(t *testing.T, sandbox, dir string) *hlrTInheritor {
	t.Helper()
	if err := hlrTProbe(dir); !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("UNDETERMINED: fresh flock of %s where the lock should be held = %v; want it refused", dir, err)
	}
	var dups []*os.File
	defer func() {
		for _, f := range dups {
			_ = f.Close()
		}
	}()
	for _, fd := range hlrTLockHolders(t, dir) {
		dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			t.Fatalf("fixture: duplicate descriptor %d: %v", fd, err)
		}
		dups = append(dups, os.NewFile(uintptr(dup), fmt.Sprintf("duplicate of descriptor %d", fd)))
	}
	if len(dups) == 0 {
		t.Fatalf("UNDETERMINED: no descriptor of this process holds the flock of %s while it is held", dir)
	}
	c := hlrTStart(t, sandbox, hlrTInheritorHelper, dups, cpeTHolderLimit, dir, strconv.Itoa(len(dups)))
	if !c.await(func(pid int, line string) bool { return line == fmt.Sprintf("holding %d %d", pid, len(dups)) }) {
		err := c.join()
		t.Fatalf("UNDETERMINED: the child did not report holding %d duplicates of the lock of %s (lines=%q, run=%v, stderr=%s)", len(dups), dir, c.lines, err, c.stderr.String())
	}
	return &hlrTInheritor{hlrTChild: c, count: len(dups)}
}

// check joins the child and requires it to have kept every duplicate until its input ended: only then did the lock's
// open file description still have a second holder while the row made its observations.
func (in *hlrTInheritor) check(t *testing.T) {
	t.Helper()
	pid := in.cmd.Process.Pid
	err := in.join()
	want := []string{fmt.Sprintf("holding %d %d", pid, in.count), fmt.Sprintf("kept %d", in.count)}
	if diff := gocmp.Diff(want, hlrTReports(in.lines)); diff != "" || err != nil {
		t.Errorf("UNDETERMINED: the child did not keep its duplicates until the row ended its input (-want +got reports):\n%s\nall lines: %q\nrun: %v\nstderr: %s", diff, in.lines, err, in.stderr.String())
	}
}

// hlrTTakerArgs returns the taker child's arguments for mode in h: the mode and the resolver's environment of h.
func hlrTTakerArgs(h *cpeTHome, mode string) []string {
	args := []string{mode}
	for _, name := range slices.Sorted(maps.Keys(h.env)) {
		args = append(args, name+"="+h.env[name])
	}
	return args
}

// hlrTTakeAgain makes the next command's WithEligibleHome for h in a taker child, while the inheriting child still
// keeps its duplicates, and requires it to run its operation under a held lock and return nil. A call that waits is
// ended by the taker's runner at cpeTContenderLimit.
func hlrTTakeAgain(t *testing.T, sandbox string, h *cpeTHome) {
	t.Helper()
	taker := hlrTStart(t, sandbox, hlrTTakerHelper, nil, cpeTContenderLimit, hlrTTakerArgs(h, hlrTModeWitness)...)
	runErr := taker.join()
	want := []string{"ran operation", "witness refused", "returned <nil>"}
	if diff := gocmp.Diff(want, hlrTReports(taker.lines)); diff != "" || runErr != nil {
		t.Errorf("the next command's WithEligibleHome, made in a process of its own while a child forked under the earlier lock keeps its duplicate (-want +got reports):\n%s\nall lines: %q\nrun: %v\nstderr: %s", diff, taker.lines, runErr, taker.stderr.String())
	}
}

// hlrTInheritorChild is the child of the release rows. Its arguments are a directory and a count. It finds the
// descriptors it was started with that refer to the directory and, only if there are count of them, reports
// "holding <pid> <count>" and reads its input until it ends. It then reports "kept <count>" if the same descriptors
// still refer to the directory, and closes them. It takes no lock and starts no process.
func hlrTInheritorChild(t testing.TB, args []string) {
	if len(args) != 2 {
		t.Fatalf("%s arguments = %q", hlrTInheritorHelper, args)
	}
	count, err := strconv.Atoi(args[1])
	if err != nil {
		t.Fatal(err)
	}
	held, err := hlrTDescriptorsOf(args[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(held) != count {
		if _, err := fmt.Fprintf(os.Stdout, "inherited %d descriptors of %s; want %d\n", len(held), args[0], count); err != nil {
			t.Fatal(err)
		}
		return
	}
	if _, err := fmt.Fprintf(os.Stdout, "holding %d %d\n", os.Getpid(), count); err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
		t.Fatal(err)
	}
	still, err := hlrTDescriptorsOf(args[0])
	if err != nil {
		t.Fatal(err)
	}
	if slices.Equal(still, held) {
		if _, err := fmt.Fprintf(os.Stdout, "kept %d\n", count); err != nil {
			t.Fatal(err)
		}
	}
	for _, fd := range held {
		_ = unix.Close(fd)
	}
}

// hlrTTakerChild is the taker child. Its first argument is one of the hlrTMode modes and the rest are the resolver's
// environment as NAME=value. After each WithEligibleHome call it reports "returned <error>" and, when the error
// carries them, "path <the *fs.PathError's path>" and "wouldblock" for EWOULDBLOCK, each led by the call's prefix.
func hlrTTakerChild(t testing.TB, args []string) {
	if len(args) < 2 {
		t.Fatalf("%s arguments = %q", hlrTTakerHelper, args)
	}
	env := map[string]string{}
	for _, pair := range args[1:] {
		name, value, ok := strings.Cut(pair, "=")
		if !ok {
			t.Fatalf("%s environment entry %q", hlrTTakerHelper, pair)
		}
		env[name] = value
	}
	resolver := sinsTResolver(env)
	home := env["HOME"]
	// Before any call, every path the child is given, and the gateway home it publishes into, must lie inside its
	// sandbox.
	gatewayHome, err := resolver.LegacyGatewayHome()
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range append(slices.Sorted(maps.Values(env)), gatewayHome) {
		if err := hlrTInside(os.Getenv(hlrTSandboxKey), path); err != nil {
			t.Fatalf("%s: %v", hlrTTakerHelper, err)
		}
	}
	report := func(line string) {
		if _, err := fmt.Fprintln(os.Stdout, line); err != nil {
			t.Fatal(err)
		}
	}
	call := func(prefix string, operation func(context.Context) error) {
		err := WithEligibleHome(t.Context(), resolver, operation)
		report(fmt.Sprintf("%sreturned %v", prefix, err))
		if pathErr, ok := errors.AsType[*fs.PathError](err); ok {
			report(prefix + "path " + pathErr.Path)
		}
		if errors.Is(err, unix.EWOULDBLOCK) {
			report(prefix + "wouldblock")
		}
	}
	publish := func(prefix string) func(context.Context) error {
		return func(ctx context.Context) error {
			report(prefix + "ran operation")
			return PublishCommand(ctx, resolver, Publication{Home: home, Version: cpeTVersion})
		}
	}
	switch args[0] {
	case hlrTModePublish:
		call("", publish(""))
	case hlrTModeWitness:
		call("", func(context.Context) error {
			report("ran operation")
			switch err := hlrTProbe(home); {
			case errors.Is(err, unix.EWOULDBLOCK):
				report("witness refused")
			case err == nil:
				report("witness granted")
			default:
				report("witness " + err.Error())
			}
			return nil
		})
	case hlrTModeHoldThenTake:
		call("", func(context.Context) error {
			report(fmt.Sprintf("holding %d", os.Getpid()))
			call("inner ", publish("inner "))
			report("inner done")
			_, err := io.Copy(io.Discard, os.Stdin)
			return err
		})
	default:
		t.Fatalf("%s mode = %q", hlrTTakerHelper, args[0])
	}
}
