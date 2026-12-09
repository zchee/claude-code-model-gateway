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

//go:build process && linux

package selfinstall

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// hlrmTReleasePrefix starts the report of a failed release of the publication lock; the home follows it.
const hlrmTReleasePrefix = "cannot release model-gateway publication at "

// hlrmTBogusEntry names an entry of the migration root that is not a journal. The eligibility check lists the root and
// refuses such a name before it reads anything else, so the check fails with hlrmTBogusCause.
const hlrmTBogusEntry = "not-a-journal"

// hlrmTBogusCause is the cause the eligibility check reports for hlrmTBogusEntry.
const hlrmTBogusCause = `migration root entry "not-a-journal" is not a journal named by a valid UTC timestamp`

// hlrmTVerifyOp is the operation the eligibility check's own path error names before the gateway home.
const hlrmTVerifyOp = "verify"

var errHlrmTOperation = errors.New("operation failed under the publication lock")

// hlrmTExit is the way WithEligibleHome leaves after the release has been made to fail.
type hlrmTExit int

const (
	// hlrmTReturn: the operation returns nil.
	hlrmTReturn hlrmTExit = iota
	// hlrmTFail: the operation returns errHlrmTOperation.
	hlrmTFail
	// hlrmTCancelUnderLock: the context is cancelled under the lock, before the operation.
	hlrmTCancelUnderLock
	// hlrmTCheckErrorUnderLock: the eligibility check repeated under the lock fails with an error.
	hlrmTCheckErrorUnderLock
)

// TestHomeLockReleaseFailureText covers the error WithEligibleHome returns when the unlock of the publication lock
// fails on a returning path. That text is what the commands print, so it is compared whole: the failed release comes
// first, as "cannot release model-gateway publication at <home>: <the unlock's errno>", and the error of whatever else
// failed on the way out follows it after one LF, with no LF at the end. The error values are checked as well: the
// unlock's errno and the other failure are reachable with errors.Is, the release is a path error of the home with that
// errno, and when something else failed the error is a join of exactly two branches, the release and then that
// failure, whose own identity, or for the eligibility check whose verify operation, gateway home and cause, the second
// branch keeps.
//
// The unlock is made to fail as in TestHomeLockUnlockFailureReported, but from the first lookup of the eligibility
// check repeated under the lock, so that the cancellation and the eligibility error found under the lock can follow
// it: a path-only descriptor of the home replaces the lock's descriptor at the same number, and Linux refuses flock
// on a path-only descriptor with EBADF.
func TestHomeLockReleaseFailureText(t *testing.T) {
	tests := map[string]struct {
		exit hlrmTExit
	}{
		// Catches a failed release reported in the unlock's own words, without naming the release, a release message
		// that drops the unlock's cause, and a release that names another path than the home.
		"error: a failed release after the operation returned nil names the release of the publication with the unlock's cause": {
			exit: hlrmTReturn,
		},
		// Catches a failed release that is dropped, or not named, when the operation's own error is returned, and a
		// join that puts the operation's error first.
		"error: a failed release after the operation failed names the release with the unlock's cause beside the operation's error": {
			exit: hlrmTFail,
		},
		// Catches a failed release that is dropped, or not named, when the cancellation found under the lock is
		// returned, and a join that puts the cancellation first.
		"error: a failed release after the context was cancelled under the lock names the release with the unlock's cause beside the cancellation": {
			exit: hlrmTCancelUnderLock,
		},
		// Catches a failed release that is dropped, or not named, when the eligibility check under the lock fails, a
		// join that puts the check's error first, and a check's error that loses its operation or its path.
		"error: a failed release after the eligibility check failed under the lock names the release with the unlock's cause beside the check's error": {
			exit: hlrmTCheckErrorUnderLock,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			if tt.exit == hlrmTCheckErrorUnderLock {
				// Keep the configuration mapping fixed; only the malformed history may appear under lock.
				for _, dir := range []string{filepath.Dir(h.gatewayHome), h.gatewayHome, filepath.Join(h.gatewayHome, "migration")} {
					sinsTMkdir(t, dir, 0o700)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var fixtureErr error
			swapped := false
			resolver := hlrTGatedResolver(h, func() {
				if fixtureErr = hlrmTSwapLock(t, h.home); fixtureErr != nil {
					return
				}
				swapped = true
				switch tt.exit {
				case hlrmTCancelUnderLock:
					cancel()
				case hlrmTCheckErrorUnderLock:
					fixtureErr = hlrmTPlaceBogusEntry(h.gatewayHome)
				}
			})
			ran := false
			err := cpeTWithEligibleHomeCall(t, ctx, resolver, func(context.Context) error {
				ran = true
				if tt.exit == hlrmTFail {
					return errHlrmTOperation
				}
				return nil
			})
			if fixtureErr != nil {
				t.Fatalf("UNDETERMINED: the gate under the lock did not set up the row: %v; WithEligibleHome() = %v", fixtureErr, err)
			}
			if !swapped {
				t.Fatalf("UNDETERMINED: no lookup was made while the home lock was held, so its descriptor was not replaced; WithEligibleHome() = %v", err)
			}
			if (tt.exit == hlrmTReturn || tt.exit == hlrmTFail) && !ran {
				t.Fatalf("UNDETERMINED: the operation did not run; WithEligibleHome() = %v", err)
			}
			if (tt.exit == hlrmTCancelUnderLock || tt.exit == hlrmTCheckErrorUnderLock) && ran {
				t.Fatalf("UNDETERMINED: the operation ran, so WithEligibleHome did not leave on the failure found under the lock; WithEligibleHome() = %v", err)
			}

			release := hlrmTReleasePrefix + h.home + ": " + unix.EBADF.Error()
			want := release
			switch tt.exit {
			case hlrmTFail:
				want = release + "\n" + errHlrmTOperation.Error()
			case hlrmTCancelUnderLock:
				want = release + "\n" + context.Canceled.Error()
			case hlrmTCheckErrorUnderLock:
				want = release + "\n" + hlrmTVerifyOp + " " + h.gatewayHome + ": " + hlrmTBogusCause
			}
			if err == nil {
				t.Fatalf("WithEligibleHome() with a failing unlock = nil; want the error %q", want)
			}
			if diff := gocmp.Diff(want, err.Error()); diff != "" {
				t.Errorf("WithEligibleHome() with a failing unlock returned an error whose text differs (-want +got):\n%s", diff)
			}
			if !errors.Is(err, unix.EBADF) {
				t.Errorf("errors.Is(WithEligibleHome() = %v, unix.EBADF) = false; want the unlock's errno reachable", err)
			}
			hlrmTCheckRelease(t, "WithEligibleHome()", err, h.home)
			if tt.exit == hlrmTReturn {
				return
			}

			// Something else failed: the error is the release joined with that failure, in this order.
			var branches []error
			if multi, ok := err.(interface{ Unwrap() []error }); ok {
				branches = multi.Unwrap()
			}
			if len(branches) != 2 {
				t.Fatalf("WithEligibleHome() = %v unwraps to %d branches (%v); want exactly two, the failed release and then the other failure", err, len(branches), branches)
			}
			hlrmTCheckRelease(t, "the first branch of WithEligibleHome()", branches[0], h.home)
			switch tt.exit {
			case hlrmTFail:
				hlrmTCheckIs(t, err, branches[1], errHlrmTOperation)
			case hlrmTCancelUnderLock:
				hlrmTCheckIs(t, err, branches[1], context.Canceled)
			case hlrmTCheckErrorUnderLock:
				var verifyErr *fs.PathError
				if !errors.As(branches[1], &verifyErr) {
					t.Fatalf("the second branch of WithEligibleHome() = %v holds no *fs.PathError; want the eligibility check's path error", branches[1])
				}
				got := hlrmTPathFacts{Op: verifyErr.Op, Path: verifyErr.Path, HasErr: verifyErr.Err != nil}
				if verifyErr.Err != nil {
					got.Err = verifyErr.Err.Error()
				}
				wantFacts := hlrmTPathFacts{Op: hlrmTVerifyOp, Path: h.gatewayHome, HasErr: true, Err: hlrmTBogusCause}
				if diff := gocmp.Diff(wantFacts, got); diff != "" {
					t.Fatalf("the path error in the second branch of WithEligibleHome() differs from the eligibility check's (-want +got):\n%s", diff)
				}
				if !errors.Is(err, verifyErr.Err) {
					t.Errorf("errors.Is(WithEligibleHome() = %v, the eligibility check's cause) = false; want it reachable", err)
				}
			}
		})
	}
}

// hlrmTPathFacts are the fields of a path error that a row compares.
type hlrmTPathFacts struct {
	Op, Path string
	HasErr   bool
	Err      string
}

// hlrmTCheckRelease fails the row unless the first *fs.PathError in err's chain is the failed release of home: its
// path is home and its error is the unlock's errno. The operation it names is not compared.
func hlrmTCheckRelease(t *testing.T, what string, err error, home string) {
	t.Helper()
	var pathErr *fs.PathError
	if !errors.As(err, &pathErr) {
		t.Errorf("%s = %v holds no *fs.PathError; want the failed release of %s", what, err, home)
		return
	}
	if pathErr.Path != home || !errors.Is(pathErr.Err, unix.EBADF) {
		t.Errorf("the first path error in %s has the path %q and the error %v; want the path %q and the error %v", what, pathErr.Path, pathErr.Err, home, unix.EBADF)
	}
}

// hlrmTCheckIs fails the row unless both the whole error and its second branch reach target, the injected failure.
func hlrmTCheckIs(t *testing.T, err, second, target error) {
	t.Helper()
	if !errors.Is(second, target) {
		t.Errorf("errors.Is(the second branch of WithEligibleHome() = %v, %v) = false; want the other failure there", second, target)
	}
	if !errors.Is(err, target) {
		t.Errorf("errors.Is(WithEligibleHome() = %v, %v) = false; want the other failure reachable", err, target)
	}
}

// hlrmTSwapLock puts a path-only descriptor of home at the number of the one descriptor of this process that holds
// home's flock. Replacing the number closes the lock's only open file description, and every later flock on that
// number fails with EBADF. It is called only while a fresh flock of home is refused.
func hlrmTSwapLock(t *testing.T, home string) error {
	t.Helper()
	holders := hlrTLockHolders(t, home)
	if len(holders) != 1 {
		return fmt.Errorf("%d descriptors of this process hold the home lock (%v); want exactly the lock's own", len(holders), holders)
	}
	path, err := unix.Open(home, unix.O_PATH|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open the home path-only: %w", err)
	}
	defer func() { _ = unix.Close(path) }()
	if err := unix.Dup3(path, holders[0], unix.O_CLOEXEC); err != nil {
		return fmt.Errorf("put the path-only descriptor at %d: %w", holders[0], err)
	}
	return nil
}

// hlrmTPlaceBogusEntry creates only hlrmTBogusEntry in the existing migration root of gatewayHome.
func hlrmTPlaceBogusEntry(gatewayHome string) error {
	return os.Mkdir(filepath.Join(gatewayHome, "migration", hlrmTBogusEntry), 0o700)
}
