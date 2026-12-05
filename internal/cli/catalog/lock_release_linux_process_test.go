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

package catalog

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
)

// TestCatalogLockUnlockFailureReported covers an unlock of the catalog lock that fails. At the first consultation of
// the context made under the lock, right after the flock is granted and on the publication's own goroutine, the row
// puts a path-only descriptor of the lock file at the number of the lock's descriptor. Replacing the number closes the
// lock's only open file description, so the lock itself is gone, and Linux refuses flock on a path-only descriptor
// with EBADF, so the release's unlock fails. The publication must return that failure, with EBADF reachable, whose
// text is exactly clrTReleasePrefix, the lock's path, ": " and EBADF's text; when the publication failed on its own
// too, the release comes first, then one newline and the publication's own error text, and that error stays
// reachable by its identity. The same publication made first in the same state directory without the swap must fail
// with exactly that own error. The descriptor must still be closed.
//
// No row combines a failing unlock with a panicking log write: the panic propagates unchanged, and an unlock failure
// on that path has no return value to appear in, so it is not observable.
func TestCatalogLockUnlockFailureReported(t *testing.T) {
	tests := map[string]struct {
		// stage is what makes the publication fail on its own: nothing; a directory put at the stored catalog
		// before the call, so that reading it under the lock fails; or the context cancelled at the grant, after
		// the swap.
		stage string
	}{
		// Catches an unlock whose error is dropped, a release that never unlocks, and a release text with another
		// path, another cause or no path.
		"error: an unlock that fails after a subset publication is reported": {},
		// Catches an unlock failure of the release after the stored catalog is read that replaces the publication's
		// own error, or is joined after it.
		"error: an unlock that fails after the stored catalog could not be read under the lock is reported first beside the read's error": {
			stage: "unreadable",
		},
		// Catches the same for the release at the grant, when the context has ended there.
		"error: an unlock that fails after the context ended at the grant of the lock is reported first beside the cancellation": {
			stage: "cancel",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			_, stateDir := clrTNewState(t)
			lockPath := filepath.Join(stateDir, clrTLockName)
			stored := filepath.Join(stateDir, catalogFileName)
			if tt.stage == "unreadable" {
				if err := os.Remove(stored); err != nil {
					t.Fatalf("fixture: remove the stored catalog: %v", err)
				}
				if err := os.Mkdir(stored, 0o700); err != nil {
					t.Fatalf("fixture: put a directory at the stored catalog: %v", err)
				}
			}
			// publish makes the subset publication once. Its observation at the grant swaps the lock's descriptor
			// when swap is set, then cancels the context for the cancel stage. The observation's own failures come
			// back apart from the publication's result and are reported before it is read.
			publish := func(swap bool) error {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var swapErr error
				swapped := false
				lockCtx := clrTUnderLock(ctx, lockPath, func() error {
					if swap {
						if swapErr = clrTSwapForPathOnly(lockPath); swapErr != nil {
							return swapErr
						}
						swapped = true
					}
					if tt.stage == "cancel" {
						cancel()
					}
					return nil
				})
				_, err := publishCatalog(lockCtx, stateDir, clrTSubset(""), &clrTLog{})
				ran, observeErr := lockCtx.(*clrTLockCtx).state()
				if observeErr != nil || swapErr != nil {
					t.Fatalf("UNDETERMINED: fixture: observing the catalog lock = %v, swapping its descriptor = %v; publishCatalog() = %v", observeErr, swapErr, err)
				}
				if !ran || swapped != swap {
					t.Fatalf("UNDETERMINED: the observation at the grant ran = %t, swapped = %t; want true, %t; publishCatalog() = %v", ran, swapped, swap, err)
				}
				return err
			}

			want := clrTReleasePrefix + lockPath + ": " + unix.EBADF.Error()
			var isOwn func(error) bool
			switch tt.stage {
			case "unreadable":
				own := stored + ": not a regular file"
				isOwn = func(err error) bool {
					nonRegular, ok := errors.AsType[*atomicfile.NonRegularError](err)
					return ok && nonRegular.Path == stored
				}
				if clean := publish(false); !isOwn(clean) || errors.Is(clean, unix.EBADF) || clean.Error() != own {
					t.Fatalf("the same publication without the swap = %v; want exactly %q, a non-regular file at %s, with no EBADF in its chain", clean, own, stored)
				}
				want += "\n" + own
			case "cancel":
				isOwn = func(err error) bool { return errors.Is(err, context.Canceled) }
				if clean := publish(false); !isOwn(clean) || errors.Is(clean, unix.EBADF) || clean.Error() != context.Canceled.Error() {
					t.Fatalf("the same publication without the swap = %v; want exactly %q, with no EBADF in its chain", clean, context.Canceled.Error())
				}
				want += "\n" + context.Canceled.Error()
			}
			err := publish(true)
			if !errors.Is(err, unix.EBADF) {
				t.Errorf("publishCatalog() after the lock's descriptor stopped accepting flock = %v; want the failed unlock reported with EBADF in its chain", err)
			}
			if isOwn != nil {
				if !isOwn(err) {
					t.Errorf("publishCatalog() = %v; want the publication's own error kept beside the failed unlock", err)
				}
			} else {
				clrTCheckMerged(t, stateDir)
			}
			if err == nil || err.Error() != want {
				t.Errorf("publishCatalog() text = %q; want exactly %q", fmt.Sprint(err), want)
			}
			if err := clrTProbe(lockPath); err != nil {
				t.Errorf("fresh flock of the catalog lock after publishCatalog() returned = %v; want it granted", err)
			}
			clrTNoDescriptors(t, lockPath)
		})
	}
}

// clrTReleasePrefix starts the text of a failed release of the catalog lock, which goes on with the lock's path, ": "
// and the cause.
const clrTReleasePrefix = "cannot release model-gateway catalog lock at "

// clrTSwapForPathOnly puts a path-only descriptor of the lock file at path at the number of the one descriptor of this
// process that holds its flock, which closes the lock's open file description. It runs on the lock owner's goroutine,
// inside the publication, so the descriptor it replaces cannot be closed meanwhile. It returns its own failures
// instead of failing the row, so that the publication unwinds its lock before the row reports them; the path-only
// descriptor it opened is closed on every path, and the lock's descriptor number is left for the publication to close.
func clrTSwapForPathOnly(path string) error {
	switch err := clrTProbe(path); {
	case err == nil:
		return fmt.Errorf("fresh flock of %s inside the publication was granted; want it refused", path)
	case !errors.Is(err, unix.EWOULDBLOCK):
		return fmt.Errorf("fresh flock of %s inside the publication: %w; want it refused", path, err)
	}
	holders, err := clrTHolders(path)
	if err != nil {
		return fmt.Errorf("list this process's descriptors of %s: %w", path, err)
	}
	if len(holders) != 1 {
		return fmt.Errorf("%d descriptors of this process hold the catalog lock inside the publication (%v); want exactly the lock's own", len(holders), holders)
	}
	pathOnly, err := unix.Open(path, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open the catalog lock path-only: %w", err)
	}
	defer func() { _ = unix.Close(pathOnly) }()
	if err := unix.Dup3(pathOnly, holders[0], unix.O_CLOEXEC); err != nil {
		return fmt.Errorf("put the path-only descriptor at %d: %w", holders[0], err)
	}
	return nil
}

// CatalogLockGrantObserver gives the command rows of package catalog_test the observation of the catalog lock that
// the rows of this package use: it returns parent with hook attached as clrTLockCtx describes, and a report of whether
// the hook ran and of the failure of the observation itself, if it had one.
func CatalogLockGrantObserver(parent context.Context, lockPath string, hook func() error) (context.Context, func() (bool, error)) {
	c := &clrTLockCtx{Context: parent, path: lockPath, hook: hook}
	return c, c.state
}

// CatalogLockSwapForPathOnly gives the command rows of package catalog_test the swap of clrTSwapForPathOnly.
func CatalogLockSwapForPathOnly(lockPath string) error {
	return clrTSwapForPathOnly(lockPath)
}

// CatalogLockProbe gives the command rows of package catalog_test the fresh flock of clrTProbe.
func CatalogLockProbe(lockPath string) error {
	return clrTProbe(lockPath)
}

// CatalogLockDescriptorsOf gives the command rows of package catalog_test the descriptor listing of clrTDescriptorsOf.
func CatalogLockDescriptorsOf(lockPath string) ([]int, error) {
	return clrTDescriptorsOf(lockPath)
}
