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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

// TestInstallLockUnlockFailureReported covers an unlock of the install lock that fails. At the sync of the staged copy
// the row puts a path-only descriptor of the lock file at the number of the lock's descriptor. Replacing the number
// closes the lock's only open file description, so the lock itself is gone, and Linux refuses flock on a path-only
// descriptor with EBADF, so the release's unlock fails. The installation must return that failure, with EBADF
// reachable, whose text is exactly ilrTReleasePrefix, the lock's path, ": " and EBADF's text; when a step under the
// lock failed too, the release comes first, then one newline and the step's own error text, and the step's error stays
// reachable. The descriptor must still be closed.
//
// No row combines a failing unlock with a panicking step: the panic propagates unchanged, and an unlock failure on
// that path has no return value to appear in, so it is not observable.
func TestInstallLockUnlockFailureReported(t *testing.T) {
	tests := map[string]struct {
		// operationErr is what the barrier after the publication's rename returns, after the swap; nil lets the
		// installation finish.
		operationErr error
	}{
		// Catches an unlock whose error is dropped, and a release that never unlocks.
		"error: an unlock that fails after a published installation is reported": {},
		// Catches an unlock failure that replaces the installation's own error, or is joined after it.
		"error: an unlock that fails after a step under the lock failed is reported first beside the step's error": {
			operationErr: errIlrTOperation,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := sinsTNewFixture(t)
			source := f.image("model-gateway", sinsTRelease("B", ilrTVersion))
			lockPath := filepath.Join(f.bin, ilrTLockName)

			swapped := false
			syncs := 0
			syncFile := func(file *os.File) error {
				syncs++
				if syncs > 1 {
					return file.Sync()
				}
				ilrTSwapForPathOnly(t, lockPath)
				swapped = true
				return file.Sync()
			}
			transition := func(point string) error {
				if point == "after-rename" {
					return tt.operationErr
				}
				return nil
			}
			replaced, err := sinsTTransactionCall(t, t.Context(), f.options(source, ilrTVersion), transition, syncFile)
			if !swapped {
				t.Fatalf("UNDETERMINED: the installation never synced its staged copy under the lock; install() = %v, %v", replaced, err)
			}
			if !errors.Is(err, unix.EBADF) {
				t.Errorf("install() after the lock's descriptor stopped accepting flock = %v, %v; want the failed unlock reported with EBADF in its chain", replaced, err)
			}
			want := ilrTReleasePrefix + lockPath + ": " + unix.EBADF.Error()
			if tt.operationErr != nil {
				if !errors.Is(err, tt.operationErr) {
					t.Errorf("install() = %v, %v; want the step's error %v kept beside the failed unlock", replaced, err, tt.operationErr)
				}
				want += "\n" + tt.operationErr.Error()
			}
			if !replaced {
				t.Errorf("install() = %v, %v; want the replacement still reported beside the failed unlock", replaced, err)
			}
			if err == nil || err.Error() != want {
				t.Errorf("install() text = %q; want exactly %q", fmt.Sprint(err), want)
			}
			ilrTNoStage(t, f)
			if err := ilrTProbe(lockPath); err != nil {
				t.Errorf("fresh flock of the install lock after install() returned = %v; want it granted", err)
			}
			ilrTNoDescriptors(t, lockPath)
		})
	}
}

// ilrTReleasePrefix starts the text of a failed release of the install lock, which goes on with the lock's path, ": "
// and the cause.
const ilrTReleasePrefix = "cannot release model-gateway install lock at "

// ilrTSwapForPathOnly puts a path-only descriptor of the lock file at path at the number of the one descriptor of this
// process that holds its flock, which closes the lock's open file description.
func ilrTSwapForPathOnly(t *testing.T, path string) {
	t.Helper()
	if err := ilrTProbe(path); !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("UNDETERMINED: fresh flock of %s inside the installation = %v; want it refused", path, err)
	}
	holders := hlrTLockHolders(t, path)
	if len(holders) != 1 {
		t.Fatalf("UNDETERMINED: %d descriptors of this process hold the install lock inside the installation (%v); want exactly the lock's own", len(holders), holders)
	}
	pathOnly, err := unix.Open(path, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("fixture: open the install lock path-only: %v", err)
	}
	defer func() { _ = unix.Close(pathOnly) }()
	if err := unix.Dup3(pathOnly, holders[0], unix.O_CLOEXEC); err != nil {
		t.Fatalf("fixture: put the path-only descriptor at %d: %v", holders[0], err)
	}
}
