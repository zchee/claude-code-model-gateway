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
	"testing"

	"golang.org/x/sys/unix"
)

// TestHomeLockUnlockFailureReported covers an unlock of the home publication lock that fails. Inside the operation the
// row puts a path-only descriptor of the home at the number of the lock's descriptor. Replacing the number closes the
// lock's only open file description, so the lock itself is gone, and Linux refuses flock on a path-only descriptor
// with EBADF, so the release's unlock fails. On every path that returns, the release must return that failure with its
// cause, joined with the operation's own error, and still close the descriptor.
//
// No row combines a failing unlock with a panicking operation: the operation's panic propagates unchanged, and an
// unlock failure on that path has no return value to appear in, so it is not observable.
func TestHomeLockUnlockFailureReported(t *testing.T) {
	tests := map[string]struct {
		// operationErr is what the operation returns after the swap.
		operationErr error
	}{
		// Catches an unlock whose error is dropped, and a release that never unlocks.
		"error: an unlock that fails after the operation returned nil is reported": {},
		// Catches an unlock failure that replaces the operation's own error instead of joining it.
		"error: an unlock that fails after the operation failed is reported beside the operation's error": {
			operationErr: errHlrTOperation,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			cpeTAge(t, h.root)
			before := cpeTTree(t, h.root)

			swapped := false
			err := cpeTWithEligibleHomeCall(t, t.Context(), h.resolver(), func(context.Context) error {
				if err := hlrTProbe(h.home); !errors.Is(err, unix.EWOULDBLOCK) {
					t.Fatalf("UNDETERMINED: fresh flock of the home inside the operation = %v; want it refused", err)
				}
				holders := hlrTLockHolders(t, h.home)
				if len(holders) != 1 {
					t.Fatalf("UNDETERMINED: %d descriptors of this process hold the home lock inside the operation (%v); want exactly the lock's own", len(holders), holders)
				}
				path, err := unix.Open(h.home, unix.O_PATH|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
				if err != nil {
					t.Fatalf("fixture: open the home path-only: %v", err)
				}
				defer func() { _ = unix.Close(path) }()
				if err := unix.Dup3(path, holders[0], unix.O_CLOEXEC); err != nil {
					t.Fatalf("fixture: put the path-only descriptor at %d: %v", holders[0], err)
				}
				swapped = true
				return tt.operationErr
			})
			if !swapped {
				t.Fatalf("UNDETERMINED: the operation did not replace the lock's descriptor; WithEligibleHome() = %v", err)
			}
			if !errors.Is(err, unix.EBADF) {
				t.Errorf("WithEligibleHome() after the lock's descriptor stopped accepting flock = %v; want the failed unlock reported with EBADF in its chain", err)
			}
			if tt.operationErr != nil && !errors.Is(err, tt.operationErr) {
				t.Errorf("WithEligibleHome() = %v; want the operation's error %v kept beside the failed unlock", err, tt.operationErr)
			}
			if err := hlrTProbe(h.home); err != nil {
				t.Errorf("fresh flock of the home after WithEligibleHome() returned = %v; want it granted", err)
			}
			hlrTNoDescriptors(t, h)
			cpeTUnchanged(t, "WithEligibleHome() with a failing unlock", h.root, before)
		})
	}
}
