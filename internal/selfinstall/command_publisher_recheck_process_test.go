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

//go:build process && unix

package selfinstall

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// Diagnostics of the home publication lock. The busy and invalid-home diagnostics are followed by the home, which
// their *fs.PathError also reports.
const (
	cpeTBusy       = "model-gateway publication is busy at "
	cpeTLockFailed = "cannot lock model-gateway publication at "
	cpeTNotHeld    = "model-gateway publication lock is not held"
)

// cpeTContenderLimit bounds how long a row waits for a call made while another holder has the lock. A call that
// waits for the holder fails the row and the holder is then released; a call that does not return even after the
// release is bounded only by the venue's outer test deadline.
const cpeTContenderLimit = 10 * time.Second

// cpeTTryLock tries a nonblocking flock of kind how on a fresh descriptor of dir and releases it at once.
func cpeTTryLock(dir string, how int) error {
	fd, err := syscall.Open(dir, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() { _ = syscall.Close(fd) }()
	return syscall.Flock(fd, how|syscall.LOCK_NB)
}

// cpeTHold takes a flock of kind how on a fresh descriptor of dir, as another holder would, and returns its release.
func cpeTHold(t *testing.T, dir string, how int) (release func()) {
	t.Helper()
	fd, err := syscall.Open(dir, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("fixture: open %s: %v", dir, err)
	}
	if err := syscall.Flock(fd, how|syscall.LOCK_NB); err != nil {
		_ = syscall.Close(fd)
		t.Fatalf("fixture: hold %s: %v", dir, err)
	}
	released := false
	release = func() {
		if !released {
			released = true
			_ = syscall.Close(fd)
		}
	}
	t.Cleanup(release)
	return release
}

// cpeTOperation is what a row's operation does under the lock.
type cpeTOperation int

const (
	// cpeTOpWitness checks that the home directory itself is exclusively locked and that the tree is as it was.
	cpeTOpWitness cpeTOperation = iota
	// cpeTOpFail returns errCpeTOperation.
	cpeTOpFail
	// cpeTOpReplaceHome moves the home directory aside, creates a new empty one at its path and then publishes.
	cpeTOpReplaceHome
	// cpeTOpOtherHome publishes into a second eligible home, resolver and publication both, with this home's context.
	cpeTOpOtherHome
	// cpeTOpOtherPublication publishes with this home's context and resolver but a publication naming a second home.
	cpeTOpOtherPublication
	// cpeTOpLeak keeps the lock context, which the row uses after WithEligibleHome returned.
	cpeTOpLeak
	// cpeTOpDirect calls PublishCommand without WithEligibleHome at all.
	cpeTOpDirect
	// cpeTOpHolderDies runs WithEligibleHome in a child process that holds the lock until the row kills it.
	cpeTOpHolderDies
)

var errCpeTOperation = errors.New("operation failed under the lock")

func TestCommandPublisherRecheck(t *testing.T) {
	tests := map[string]struct {
		history  cpeTHistory
		launcher cpeTImage
		// missingHome removes the home directory before the call.
		missingHome bool
		// hold is the flock another holder takes on the home directory before the call; zero takes none.
		hold int
		// withdrawBefore publishes a later rolled-back journal after an Eligible call allowed publication and before
		// WithEligibleHome.
		withdrawBefore bool
		operation      cpeTOperation
		// wantRan is whether the operation runs; wantErr is the fixed diagnostic the error must hold.
		wantRan bool
		wantErr string
		// wantHistoryErr requires an error whose *fs.PathError reports the gateway home.
		wantHistoryErr bool
	}{
		// Catches a lock taken before eligibility is known, which would report busy for a legacy home.
		"error: a legacy home is refused by the read-only preflight while another holder has the lock": {
			launcher: cpeTNodeCommand, hold: syscall.LOCK_EX, wantErr: cpeTRefusal,
		},
		// Catches the same order for history that cannot be classified.
		"error: invalid history is reported by the preflight while another holder has the lock": {
			history: cpeTInvalid, hold: syscall.LOCK_EX, wantHistoryErr: true,
		},
		// Catches a lock that waits for the holder, a lock kept in a sidecar file, and a process-local mutex.
		"error: an exclusive holder of the home directory is not ignored": {
			hold: syscall.LOCK_EX, wantErr: cpeTBusy,
		},
		// Catches a shared lock, which another shared holder would not refuse.
		"error: a shared holder of the home directory is not ignored": {
			hold: syscall.LOCK_SH, wantErr: cpeTBusy,
		},
		// Catches a home that is created to be locked, or a missing home taken for a busy one.
		"error: a missing home cannot be locked and is not created": {
			missingHome: true, wantErr: cpeTLockFailed,
		},
		// Catches an operation run without the lock, a lock on another directory, and a lock not released on return.
		"success: the operation runs while the home directory itself is exclusively locked": {
			operation: cpeTOpWitness, wantRan: true,
		},
		// Catches a lock leaked on the failure branch and the operation's error replaced.
		"error: the lock is released when the operation fails": {
			operation: cpeTOpFail, wantRan: true, wantErr: errCpeTOperation.Error(),
		},
		// Catches eligibility remembered from an earlier answer. This row does not reach the re-read under the lock.
		"error: eligibility withdrawn before the call is seen": {
			history: cpeTCommitted, withdrawBefore: true, wantErr: cpeTRefusal,
		},
		// Catches a publication that trusts the path of the home instead of the identity it locked: the live context
		// holds the moved inode, not the new directory at the home's path.
		"error: a home replaced under the lock is not published into": {
			operation: cpeTOpReplaceHome, wantRan: true, wantErr: cpeTNotHeld,
		},
		// Catches a lock context accepted for a home it does not lock.
		"error: a context holding another home's lock is refused": {
			operation: cpeTOpOtherHome, wantRan: true, wantErr: cpeTNotHeld,
		},
		// Catches a publication that checks the resolver against the lock but writes where the publication points.
		"error: a publication naming another home is refused under this home's lock": {
			operation: cpeTOpOtherPublication, wantRan: true, wantErr: cpeTNotHeld,
		},
		// Catches a publication that needs no lock context.
		"error: a context without any lock is refused": {
			operation: cpeTOpDirect, wantErr: cpeTNotHeld,
		},
		// Catches a lock context that still authorizes after its lock was released.
		"error: the lock context is refused after WithEligibleHome returns": {
			operation: cpeTOpLeak, wantRan: true, wantErr: cpeTNotHeld,
		},
		// Catches a holder in another process ignored, and a lock that outlives its holder, such as a lock file or a
		// marker that only an orderly return removes.
		"success: the home lock drops when its holder dies": {
			operation: cpeTOpHolderDies,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			cpeTPlaceHistory(t, h.gatewayHome, tt.history)
			h.place(t, h.launcher, tt.launcher)
			if tt.missingHome {
				if err := os.Remove(h.home); err != nil {
					t.Fatalf("fixture: remove the home: %v", err)
				}
			}
			cpeTAge(t, h.root)
			p := h.publication()
			resolver := h.resolver()
			if tt.withdrawBefore {
				if allowed, err := cpeTEligibleCall(t, resolver); !allowed || err != nil {
					t.Fatalf("Eligible() before the change = %v, %v; want true, nil", allowed, err)
				}
				cpeTJournal(t, h.gatewayHome, cpeTLatest, cpeTKeepManifest, cpeTRolledBackEvents())
			}
			before := cpeTTree(t, h.root)

			switch tt.operation {
			case cpeTOpHolderDies:
				cpeTHolderDies(t, h)
				return
			case cpeTOpDirect:
				err := cpeTPublishCommandCall(t, t.Context(), resolver, p)
				if err == nil || !strings.Contains(err.Error(), cpeTNotHeld) {
					t.Errorf("PublishCommand() without WithEligibleHome = %v; want %q", err, cpeTNotHeld)
				}
				cpeTUnchanged(t, "PublishCommand() without WithEligibleHome", h.root, before)
				return
			}

			release := func() {}
			if tt.hold != 0 {
				release = cpeTHold(t, h.home, tt.hold)
			}
			var other *cpeTHome
			var otherBefore map[string]cpeTEntry
			if tt.operation == cpeTOpOtherHome || tt.operation == cpeTOpOtherPublication {
				other = cpeTNewHome(t)
				cpeTAge(t, other.root)
				otherBefore = cpeTTree(t, other.root)
			}

			ran := false
			var leaked context.Context
			var opErr error
			// moved is the tree as the fixture's own move of the home left it, inside the operation.
			var moved map[string]cpeTEntry
			var witness struct {
				exclusive, shared error
				tree              map[string]cpeTEntry
			}
			operation := func(ctx context.Context) error {
				ran = true
				switch tt.operation {
				case cpeTOpWitness:
					witness.exclusive = cpeTTryLock(h.home, syscall.LOCK_EX)
					witness.shared = cpeTTryLock(h.home, syscall.LOCK_SH)
					witness.tree = cpeTTree(t, h.root)
				case cpeTOpFail:
					return errCpeTOperation
				case cpeTOpReplaceHome:
					if err := os.Rename(h.home, h.home+".moved"); err != nil {
						t.Errorf("fixture: move the home: %v", err)
						return err
					}
					if err := os.Mkdir(h.home, 0o700); err != nil {
						t.Errorf("fixture: replace the home: %v", err)
						return err
					}
					moved = cpeTTree(t, h.root)
					opErr = cpeTPublishCommandCall(t, ctx, resolver, p)
					return opErr
				case cpeTOpOtherHome:
					opErr = cpeTPublishCommandCall(t, ctx, other.resolver(), other.publication())
					return opErr
				case cpeTOpOtherPublication:
					opErr = cpeTPublishCommandCall(t, ctx, resolver, other.publication())
					return opErr
				case cpeTOpLeak:
					leaked = ctx
				}
				return nil
			}

			var err error
			if tt.hold == 0 {
				err = cpeTWithEligibleHomeCall(t, t.Context(), resolver, operation)
			} else {
				// Against another holder the call runs beside a watchdog: a call that waits for the holder fails the
				// row, and the holder is then released so that the call can return.
				done := make(chan error, 1)
				go func() { done <- cpeTWithEligibleHomeCall(t, t.Context(), resolver, operation) }()
				select {
				case err = <-done:
				case <-time.After(cpeTContenderLimit):
					t.Errorf("WithEligibleHome() did not return within %v while another holder had the lock; want a nonblocking answer", cpeTContenderLimit)
					release()
					err = <-done
				}
				release()
			}

			if ran != tt.wantRan {
				t.Errorf("WithEligibleHome() ran the operation: %v; want %v", ran, tt.wantRan)
			}
			switch {
			case tt.wantHistoryErr:
				if err == nil {
					t.Errorf("WithEligibleHome() = nil; want an error reporting the gateway home %s", h.gatewayHome)
				}
				h.checkInput(t, "WithEligibleHome()", err, cpeTInputHistory)
			case tt.wantErr == cpeTBusy || tt.wantErr == cpeTLockFailed:
				cpeTCheckDiagnostic(t, "WithEligibleHome()", err, tt.wantErr, h.home, h.competitors()...)
			case tt.wantErr == cpeTRefusal:
				cpeTCheckRefusal(t, "WithEligibleHome()", err)
			case tt.operation == cpeTOpFail:
				if !errors.Is(err, errCpeTOperation) {
					t.Errorf("WithEligibleHome() = %v; want the operation's error %v", err, errCpeTOperation)
				}
			case tt.operation == cpeTOpReplaceHome || tt.operation == cpeTOpOtherHome || tt.operation == cpeTOpOtherPublication:
				// The publication's path-free diagnosis is what WithEligibleHome returns.
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Errorf("WithEligibleHome() = %v; want the publication's %q", err, tt.wantErr)
				}
			case err != nil:
				t.Errorf("WithEligibleHome() = %v; want nil", err)
			}
			if tt.wantErr != cpeTBusy && err != nil && strings.Contains(err.Error(), cpeTBusy) {
				t.Errorf("WithEligibleHome() = %v; the preflight answer must come before any lock attempt", err)
			}

			// What the home must look like after the call, and which directories must be unlocked.
			want, unlocked := before, []string{h.home}
			if ran {
				switch tt.operation {
				case cpeTOpWitness:
					if !errors.Is(witness.exclusive, syscall.EWOULDBLOCK) || !errors.Is(witness.shared, syscall.EWOULDBLOCK) {
						t.Errorf("nonblocking flocks of the home inside the operation = %v (exclusive), %v (shared); want both refused", witness.exclusive, witness.shared)
					}
					// The tree inside the operation equals the tree before the call: no lock or sidecar entry existed while
					// the lock was held.
					if diff := gocmp.Diff(before, witness.tree); witness.tree != nil && diff != "" {
						t.Errorf("taking the lock changed the fixture (-before +inside the operation):\n%s", diff)
					}
				case cpeTOpReplaceHome:
					if opErr == nil || !strings.Contains(opErr.Error(), tt.wantErr) {
						t.Errorf("PublishCommand() into a replaced home = %v; want %q", opErr, tt.wantErr)
					}
					if moved == nil {
						t.Fatalf("the operation did not replace the home")
					}
					// Neither the moved home, whose inode was locked, nor the new one at its path received anything.
					want, unlocked = moved, []string{h.home + ".moved", h.home}
				case cpeTOpOtherHome, cpeTOpOtherPublication:
					if opErr == nil {
						t.Errorf("PublishCommand() with this home's context into another home = nil; want an error")
					}
					if tt.wantErr != "" && (opErr == nil || !strings.Contains(opErr.Error(), tt.wantErr)) {
						t.Errorf("PublishCommand() into another home = %v; want %q", opErr, tt.wantErr)
					}
					cpeTUnchanged(t, "PublishCommand() into another home", other.root, otherBefore)
				case cpeTOpLeak:
					if leaked == nil {
						t.Fatalf("the operation kept no context")
					}
					err := cpeTPublishCommandCall(t, leaked, resolver, p)
					if err == nil || !strings.Contains(err.Error(), cpeTNotHeld) {
						t.Errorf("PublishCommand() with a context kept past WithEligibleHome = %v; want %q", err, cpeTNotHeld)
					}
				}
			}
			if tt.missingHome {
				unlocked = nil
			}

			// Every branch leaves the lock free and the fixture as it was.
			for _, dir := range unlocked {
				if err := cpeTTryLock(dir, syscall.LOCK_EX); err != nil {
					t.Errorf("nonblocking exclusive flock of %s after the call = %v; want it free", dir, err)
				}
			}
			cpeTUnchanged(t, "WithEligibleHome()", h.root, want)
		})
	}
}

// cpeTHomeLockHolder is the child of the holder-death row. Its one argument is the home. It enters WithEligibleHome
// for that home and, inside the operation, reports "holding <pid>" on stdout and reads its standard input until it
// ends. The row kills it while it reads; if the row goes away instead, the input ends and the child returns.
func cpeTHomeLockHolder(t testing.TB, args []string) {
	if len(args) != 1 {
		t.Fatalf("home-lock-holder arguments = %q", args)
	}
	resolver := sinsTResolver(map[string]string{"HOME": args[0]})
	err := WithEligibleHome(t.Context(), resolver, func(context.Context) error {
		if _, err := fmt.Fprintf(os.Stdout, "holding %d\n", os.Getpid()); err != nil {
			return err
		}
		_, err := io.Copy(io.Discard, os.Stdin)
		return err
	})
	if _, werr := fmt.Fprintf(os.Stdout, "returned %v\n", err); werr != nil {
		t.Fatal(werr)
	}
}

// cpeTHolderLimit is the fixture limit of the holder child: the runner ends it if the row has not killed it by then,
// and its result then reports the deadline.
const cpeTHolderLimit = 28 * time.Second

// cpeTHolderDies runs the holder-death row in the eligible home h.
//
// A child started through gatewaytest holds the home lock. Its line "holding <pid>" must name the process the
// fixture started, and a fresh nonblocking flock of the home must be refused while this process holds none: without
// both, the row is undetermined. While the child holds the lock, WithEligibleHome here must report busy without
// running its operation. The row then kills the child, and the kill must succeed. The runner's result must be
// neither a deadline nor a cancellation, and its wait status must be SIGKILL. Afterwards the home must be as it was
// before the child started, a fresh flock must succeed, and WithEligibleHome must run its operation while holding
// the lock again. Every path out of the row closes the child's input, drains its output and joins its runner. A
// contender that stays blocked even after the holder is killed is bounded only by the venue's outer test deadline.
func cpeTHolderDies(t *testing.T, h *cpeTHome) {
	t.Helper()
	sandbox, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	env := gatewaytest.NewEnv(sandbox, nil, nil, nil)
	cmd, err := env.HelperCommand(t, "home-lock-holder", h.home)
	if err != nil {
		t.Fatal(err)
	}
	stdin, feed, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	recv, out := io.Pipe()
	var stderr bytes.Buffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = stdin, out, &stderr
	homeBefore := cpeTTree(t, h.root)

	started := time.Now()
	done := make(chan error, 1)
	go func() {
		err := env.RunFixtureWithin(cmd, cpeTHolderLimit)
		_ = out.Close()
		done <- err
	}()
	// join ends the child's input, so that a child still alive returns, drains its output and waits for its runner.
	// It is deferred as soon as the runner exists, so that every path out of the row reaches it.
	var runErr error
	joined := false
	join := func() error {
		if !joined {
			joined = true
			_ = feed.Close()
			_, _ = io.Copy(io.Discard, recv)
			runErr = <-done
			_ = recv.Close()
			_ = stdin.Close()
		}
		return runErr
	}
	// The deferred join's error is read again below on the normal path; on an early return it is only cleanup.
	defer func() { _ = join() }()

	var lines []string
	var reported, witnessed, killed, contenderRan bool
	var witness, busy, killErr error
	scanner := bufio.NewScanner(recv)
	for scanner.Scan() {
		line := scanner.Text()
		lines = append(lines, line)
		if !strings.HasPrefix(line, "holding ") {
			continue
		}
		// The output arrives only after the runner started the child, so its process is known by now.
		if reported = cmd.Process != nil && line == fmt.Sprintf("holding %d", cmd.Process.Pid); !reported {
			break
		}
		witness = cpeTTryLock(h.home, syscall.LOCK_EX)
		if witnessed = errors.Is(witness, syscall.EWOULDBLOCK); !witnessed {
			break
		}
		contended := make(chan error, 1)
		go func() {
			contended <- cpeTWithEligibleHomeCall(t, t.Context(), h.resolver(), func(context.Context) error {
				contenderRan = true
				return nil
			})
		}()
		select {
		case busy = <-contended:
		case <-time.After(cpeTContenderLimit):
			t.Errorf("WithEligibleHome() did not return within %v while the child held the lock; want a nonblocking answer", cpeTContenderLimit)
			// Ending the holder frees the lock, so that a waiting call can return. A call that stays blocked even
			// then is bounded only by the venue's outer test deadline.
			_ = cmd.Process.Kill()
			busy = <-contended
		}
		// The child waits on its input; this row, not the child, ends it.
		killErr = cmd.Process.Kill()
		killed = killErr == nil
		break
	}
	pid := 0
	if cmd.Process != nil {
		pid = cmd.Process.Pid
	}
	err = join()
	elapsed := time.Since(started)

	if !reported || !witnessed {
		t.Fatalf("UNDETERMINED: the child was not shown to hold the home lock (a holding line naming started pid %d: %v; "+
			"fresh flock of the home: %v); the release on its death is unobserved\nstdout: %q\nrun: %v\nstderr: %s",
			pid, reported, witness, lines, err, stderr.String())
	}
	if !killed {
		t.Fatalf("the row could not kill the holder: %v\nstdout: %q\nrun: %v\nstderr: %s", killErr, lines, err, stderr.String())
	}
	if contenderRan {
		t.Errorf("WithEligibleHome() while the child held the lock ran the operation; want none")
	}
	cpeTCheckDiagnostic(t, "WithEligibleHome() while the child held the lock", busy, cpeTBusy, h.home, h.competitors()...)
	// The elapsed time is reported only: it includes this process's own scheduling and draining.
	exit, ok := errors.AsType[*exec.ExitError](err)
	if !ok || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		t.Fatalf("the holder ended with %v after %v; want this row's SIGKILL, not the runner's deadline or a cancellation", err, elapsed)
	}
	if status, ok := exit.Sys().(syscall.WaitStatus); !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("the holder ended with %v; want SIGKILL", exit)
	}

	// The holder has been reaped: nothing of it remains in the home and its lock went with it.
	cpeTUnchanged(t, "the holder's life and death", h.root, homeBefore)
	if err := cpeTTryLock(h.home, syscall.LOCK_EX); err != nil {
		t.Errorf("nonblocking exclusive flock of the home after its holder died = %v; want it free", err)
	}
	// A call that does not return here is bounded only by the venue's outer test deadline.
	ran := false
	var held error
	err = cpeTWithEligibleHomeCall(t, t.Context(), h.resolver(), func(context.Context) error {
		ran = true
		held = cpeTTryLock(h.home, syscall.LOCK_EX)
		return nil
	})
	if err != nil || !ran || !errors.Is(held, syscall.EWOULDBLOCK) {
		t.Errorf("WithEligibleHome() after the holder died ran the operation: %v (fresh flock inside it: %v), returned %v; want it run under the lock and nil", ran, held, err)
	}
}
