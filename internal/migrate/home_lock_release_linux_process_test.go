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

package migrate_test

import (
	"bytes"
	"errors"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/migrate"
)

// TestMigrationHomeLockUnlockFailureReported covers an unlock of the migration's home lock that fails. At the first
// effect the migration calls under the lock, on the migration's own goroutine, the row puts a path-only descriptor of
// the home at the number of the lock's descriptor. Replacing the number closes the lock's only open file description,
// so the lock itself is gone, and Linux refuses flock on a path-only descriptor with EBADF, so the release's unlock
// fails.
//
// The migration reports through its exit code and its two streams. A failed release adds exactly one line at the end
// of stderr: elrTReleasePrefix, the home the migration locked, ": ", EBADF's text and a newline; stdout and every
// earlier byte of stderr are those of the run without the fault, and the exit code is 1 where that run exits 0 and
// that run's own code otherwise. Each row first runs the same migration in a fresh fixture without the swap and
// requires exactly the fixture's normal outcome, built from literals of the fixture; the faulted run, in another
// fresh fixture, is compared with the same literals built for its own fixture plus the release line. The lock must be
// free afterwards and the home's descriptor closed.
func TestMigrationHomeLockUnlockFailureReported(t *testing.T) {
	tests := map[string]struct {
		// checkErr makes the check fail after the swap, so that the migration has its own refusal to keep.
		checkErr error
		// rollback runs a rollback of a committed forward migration instead of the forward migration.
		rollback bool
		// want returns the normal outcome of the fixture f: exit code, stdout and stderr.
		want func(f *engTFixture) (int, string, string)
	}{
		// Catches an unlock whose failure is dropped from a migration that otherwise commits, a release that never
		// unlocks, a release line with another path, another cause or no path, and an exit code left at 0.
		"error: an unlock that fails after a forward migration commits is reported": {
			want: func(*engTFixture) (int, string, string) { return 0, "migration committed: keep-stopped\n", "" },
		},
		// Catches an unlock failure that replaces the migration's own refusal, is dropped beside it, is written before
		// it, or is reported only when the migration would otherwise have succeeded.
		"error: an unlock that fails after the check under the lock failed is reported beside the migration's refusal": {
			checkErr: errElrTOperation,
			want: func(*engTFixture) (int, string, string) {
				return 1, "", "model-gateway: migration refused: " + errElrTOperation.Error() + ".\n"
			},
		},
		// Catches an unlock failure that only the forward migration reports.
		"error: an unlock that fails after a rollback completes is reported": {
			rollback: true,
			want: func(f *engTFixture) (int, string, string) {
				return 0, engTWantRollbackStdout("migration rolled back; no gateway was started.", f.opts.ProjectDir, f.oldCLI), ""
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			type outcome struct {
				Code           int
				Stdout, Stderr string
			}
			run := func(swap bool) (*engTFixture, outcome) {
				f := engTNewFixture(t, "keep-stopped")
				f.checkErr = tt.checkErr
				if tt.rollback {
					var out, errOut bytes.Buffer
					if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
						t.Fatalf("fixture: Forward() before the rollback = %d (stdout %q, stderr %q); want 0", code, out.String(), errOut.String())
					}
				}
				home := f.opts.Home
				swapped := false
				fx := elrTAtFirstEffect(f.effects(), func() {
					if swap {
						elrTSwapForPathOnly(t, home)
						swapped = true
					}
				})
				var out, errOut bytes.Buffer
				var code int
				if tt.rollback {
					code = migrate.Rollback(t.Context(), f.opts, fx, &out, &errOut)
				} else {
					code = migrate.Forward(t.Context(), f.opts, fx, &out, &errOut)
				}
				if swap && !swapped {
					t.Fatalf("UNDETERMINED: the migration called no effect under the lock; code %d (stdout %q, stderr %q)", code, out.String(), errOut.String())
				}
				return f, outcome{Code: code, Stdout: out.String(), Stderr: errOut.String()}
			}

			clean, cleanGot := run(false)
			var cleanWant outcome
			cleanWant.Code, cleanWant.Stdout, cleanWant.Stderr = tt.want(clean)
			if diff := gocmp.Diff(cleanWant, cleanGot); diff != "" {
				t.Fatalf("UNDETERMINED: the migration without the swap (-want +got):\n%s", diff)
			}

			faulted, got := run(true)
			var want outcome
			want.Code, want.Stdout, want.Stderr = tt.want(faulted)
			home := faulted.opts.Home
			if want.Code == 0 {
				want.Code = 1
			}
			want.Stderr += elrTReleasePrefix + home + ": " + unix.EBADF.Error() + "\n"
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("the migration with a failing unlock (-want +got):\n%s", diff)
			}
			if err := elrTProbe(home); err != nil {
				t.Errorf("fresh flock of the home after the migration returned = %v; want it granted", err)
			}
			elrTNoDescriptors(t, home)
		})
	}
}

// elrTReleasePrefix starts the one line a failed release of the home lock adds at the end of stderr, which goes on
// with the home, ": ", the cause and a newline.
const elrTReleasePrefix = "migration root lock release failed: "

// elrTSwapForPathOnly puts a path-only descriptor of the directory dir at the number of the one descriptor of this
// process that holds its flock, which closes the lock's open file description. It runs inside an effect, on the
// migration's own goroutine, so the descriptor it replaces cannot be closed meanwhile.
func elrTSwapForPathOnly(t *testing.T, dir string) {
	t.Helper()
	if err := elrTProbe(dir); !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("UNDETERMINED: fresh flock of %s inside the migration = %v; want it refused", dir, err)
	}
	holders := elrTLockHolders(t, dir)
	if len(holders) != 1 {
		t.Fatalf("UNDETERMINED: %d descriptors of this process hold the home lock inside the migration (%v); want exactly the lock's own", len(holders), holders)
	}
	pathOnly, err := unix.Open(dir, unix.O_PATH|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("fixture: open the home path-only: %v", err)
	}
	defer func() { _ = unix.Close(pathOnly) }()
	if err := unix.Dup3(pathOnly, holders[0], unix.O_CLOEXEC); err != nil {
		t.Fatalf("fixture: put the path-only descriptor at %d: %v", holders[0], err)
	}
}
