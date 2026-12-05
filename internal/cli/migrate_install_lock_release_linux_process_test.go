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

package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	climigrate "github.com/zchee/claude-code-model-gateway/internal/cli/migrate"
	engmigrate "github.com/zchee/claude-code-model-gateway/internal/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// TestMigrateInstallLockUnlockFailureReported covers an unlock of the install lock of the migrate command's
// installation that fails. At the first consultation of the context made under the lock, on the installation's own
// goroutine, the row puts a path-only descriptor of the lock file at the number of the lock's descriptor. Replacing
// the number closes the lock's only open file description, so the lock itself is gone, and Linux refuses flock on a
// path-only descriptor with EBADF, so the release's unlock fails. The installation must return that failure, with
// EBADF reachable, whose text is exactly mclTReleasePrefix, the lock's path, ": " and EBADF's text; when the step under
// the lock failed too, the release comes first, then one newline and the step's own error text, and the step's error
// stays reachable. The descriptor must still be closed.
func TestMigrateInstallLockUnlockFailureReported(t *testing.T) {
	tests := map[string]struct {
		// operationErr is what the step under the lock returns after the swap; nil lets the installation publish.
		operationErr error
	}{
		// Catches an unlock whose error is dropped, and a release that never unlocks.
		"error: an unlock that fails after the migrate installation published is reported": {},
		// Catches an unlock failure that replaces the installation's own error, or is joined after it.
		"error: an unlock that fails after a step of the migrate installation under the lock failed is reported first beside the step's error": {
			operationErr: errMclTOperation,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := mclTNewFixture(t)
			swapped := false
			var swapErr error
			lockCtx := mclTUnderLock(t.Context(), f.lock, func() error {
				if swapErr = mclTSwapForPathOnly(f.lock); swapErr != nil {
					return swapErr
				}
				swapped = true
				return tt.operationErr
			})
			err := installBinary(lockCtx, f.source, f.stable, f.journal, nil, mclTVersion)
			// The observation's own failures are reported before anything the installation returned is read.
			if observeErr := mclTObservation(lockCtx); observeErr != nil || swapErr != nil {
				t.Fatalf("UNDETERMINED: fixture: observing the install lock = %v, swapping its descriptor = %v; installBinary() = %v", observeErr, swapErr, err)
			}
			if !swapped {
				t.Fatalf("UNDETERMINED: installBinary() consulted its context under the lock nowhere; installBinary() = %v", err)
			}

			if !errors.Is(err, unix.EBADF) {
				t.Errorf("installBinary() after the lock's descriptor stopped accepting flock = %v; want the failed unlock reported with EBADF in its chain", err)
			}
			want := mclTReleasePrefix + f.lock + ": " + unix.EBADF.Error()
			if tt.operationErr != nil {
				if !errors.Is(err, tt.operationErr) {
					t.Errorf("installBinary() = %v; want the step's error %v kept beside the failed unlock", err, tt.operationErr)
				}
				want += "\n" + tt.operationErr.Error()
				mclTNoStable(t, f)
			} else if got := mclTDigest(t, f.stable); got != f.sourceDigest {
				t.Errorf("stable binary digest = %s; want the source's %s published before the failed unlock", got, f.sourceDigest)
			}
			if err == nil || err.Error() != want {
				t.Errorf("installBinary() text = %q; want exactly %q", fmt.Sprint(err), want)
			}
			mclTNoStage(t, f)
			if err := mclTProbe(f.lock); err != nil {
				t.Errorf("fresh flock of the install lock after installBinary() returned = %v; want it granted", err)
			}
			mclTNoDescriptors(t, f.lock)
		})
	}
}

// TestMigrateCommandInstallLockUnlockFailureReported covers the same failed unlock where the operator sees it: the
// migrate command to keep-stopped, run through the command's own runner with the command's real install effect, on a
// legacy home with no stable binary, no settings and an empty gateway port. The install is the migration's first item.
// At the install's first consultation of its context under the bin directory's install lock the row swaps the lock's
// descriptor as TestMigrateInstallLockUnlockFailureReported does, and the step either goes on and publishes or fails
// with errMclTOperation. Either way the install fails, so the engine reverses the migration on its own and reports
// that outcome last. The failed release must be shown once, on its own line, before that outcome; the step's own error
// is not a line of the command's output. The command exits 1 and writes nothing to stdout.
//
// Each row first runs its control in a fresh fixture: the same command without the swap, which must reach the same
// point under the lock and then commit (the step goes on) or report only the automatic reversal (the step fails).
func TestMigrateCommandInstallLockUnlockFailureReported(t *testing.T) {
	tests := map[string]struct {
		// operationErr is what the step under the lock returns; nil lets the installation publish.
		operationErr error
		// control is the outcome of the same command without the swap.
		control mclTOutcome
	}{
		// Catches a failed release that the automatic reversal drops, prints after its outcome or turns into a
		// success, and a release that never unlocks.
		"error: keep-stopped reports a failed install unlock before the rollback outcome": {
			control: mclTOutcome{Code: 0, Stdout: "migration committed: keep-stopped\n"},
		},
		// Catches the same when the step failed too, and the command printing the step's own error as a new line.
		"error: keep-stopped reports a failed install unlock when copy also fails": {
			operationErr: errMclTOperation,
			control:      mclTOutcome{Code: 1, Stderr: mclTRolledBack},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			control := mclTRunMigrate(t, false, tt.operationErr)
			control.requireObserved(t, false)
			if diff := gocmp.Diff(tt.control, control.outcome); diff != "" {
				t.Fatalf("the same migration without the swap (-want +got):\n%s", diff)
			}

			run := mclTRunMigrate(t, true, tt.operationErr)
			run.requireObserved(t, true)

			// The install effect's own return, as the engine received it.
			release := mclTReleasePrefix + run.f.lock + ": " + unix.EBADF.Error()
			wantInstall := release
			if !errors.Is(run.installErr, unix.EBADF) {
				t.Errorf("install effect after the lock's descriptor stopped accepting flock = %v; want the failed unlock with EBADF in its chain", run.installErr)
			}
			if tt.operationErr != nil {
				if !errors.Is(run.installErr, tt.operationErr) {
					t.Errorf("install effect = %v; want the step's error %v kept beside the failed unlock", run.installErr, tt.operationErr)
				}
				wantInstall += "\n" + tt.operationErr.Error()
			}
			if run.installErr == nil || run.installErr.Error() != wantInstall {
				t.Errorf("install effect text = %q; want exactly %q", fmt.Sprint(run.installErr), wantInstall)
			}
			wantStable := "absent"
			if tt.operationErr == nil {
				wantStable = "sha256 " + run.f.sourceDigest
			}
			if run.stableAtReturn != wantStable {
				t.Errorf("stable binary when the install effect returned = %s; want %s", run.stableAtReturn, wantStable)
			}

			want := mclTOutcome{Code: 1, Stderr: release + "\n" + mclTRolledBack}
			if diff := gocmp.Diff(want, run.outcome); diff != "" {
				t.Errorf("migrate --keep-stopped --sessions-closed with a failed unlock of the install lock (-want +got):\n%s", diff)
			}
			run.requireRolledBack(t)
			if err := mclTProbe(run.f.lock); err != nil {
				t.Errorf("fresh flock of the install lock after the command returned = %v; want it granted", err)
			}
			mclTNoDescriptors(t, run.f.lock)
		})
	}
}

// mclTReleasePrefix starts the text of a failed release of the install lock, which goes on with the lock's path, ": "
// and the cause.
const mclTReleasePrefix = "cannot release model-gateway install lock at "

// mclTRolledBack is the whole stderr of a migration that the engine reversed on its own without any notice.
const mclTRolledBack = "model-gateway: migration failed; changes rolled back.\n"

// mclTOutcome is what one command run returned and wrote.
type mclTOutcome struct {
	Code           int
	Stdout, Stderr string
}

// mclTCommandFixture is a private legacy home for the migrate command: the normal state directory with an empty bin
// directory, a project, a legacy CLI and a small source image outside the home.
type mclTCommandFixture struct {
	opts         engmigrate.Options
	lock         string
	legacyCLI    string
	sourceDigest string
}

// mclTNewCommandFixture creates the fixture.
func mclTNewCommandFixture(t *testing.T) *mclTCommandFixture {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("fixture: resolve the root: %v", err)
	}
	home := filepath.Join(root, "home")
	stateDir := filepath.Join(home, ".claude", "model-gateway")
	bin := filepath.Join(stateDir, "bin")
	project := filepath.Join(root, "project")
	work := filepath.Join(root, "work")
	legacy := filepath.Join(root, "legacy")
	for _, dir := range []string{bin, project, work, legacy} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("fixture: create %s: %v", dir, err)
		}
	}
	f := &mclTCommandFixture{
		opts: engmigrate.Options{
			Home:         home,
			ProjectDir:   project,
			StateDir:     stateDir,
			StableBinary: filepath.Join(bin, "model-gateway"),
			SourceBinary: filepath.Join(work, "model-gateway"),
			Version:      mclTVersion,
		},
		lock:      filepath.Join(bin, mclTLockName),
		legacyCLI: filepath.Join(legacy, "cli.js"),
	}
	if err := os.WriteFile(f.opts.SourceBinary, []byte(mclTSource), 0o755); err != nil {
		t.Fatalf("fixture: write the source image: %v", err)
	}
	if err := os.WriteFile(f.legacyCLI, []byte("#!/usr/bin/env node\n"), 0o644); err != nil {
		t.Fatalf("fixture: write the legacy CLI: %v", err)
	}
	f.sourceDigest = mclTDigest(t, f.opts.SourceBinary)
	return f
}

// mclTMigrateRun is one run of the migrate command and what its install effect saw.
type mclTMigrateRun struct {
	f       *mclTCommandFixture
	outcome mclTOutcome
	// reached and swapped tell whether the hook ran under the install lock and whether the swap succeeded; swapErr
	// and observeErr are the fixture's own failures, apart from anything the product returned.
	reached, swapped    bool
	swapErr, observeErr error
	installCalls        int
	installErr          error
	stableAtReturn      string
	tripped             []string
}

// mclTRunMigrate runs migrate --keep-stopped --sessions-closed in a fresh fixture through the command's runner. Only
// the install effect is the command's own; it runs under a context whose hook fires at the install's first
// consultation of its context while this process holds the install lock, swaps the lock's descriptor when swap is set,
// and returns operationErr. Every other effect stays inside the fixture: the check reports the legacy CLI and nothing
// else, the gateway port is empty, and starting, stopping or editing hooks is a tripwire.
func mclTRunMigrate(t *testing.T, swap bool, operationErr error) *mclTMigrateRun {
	t.Helper()
	f := mclTNewCommandFixture(t)
	run := &mclTMigrateRun{f: f}
	trip := func(name string) error {
		run.tripped = append(run.tripped, name)
		return fmt.Errorf("the fixture does not %s", name)
	}
	install := buildMigrateEffects(Process{}, f.opts).Install
	fx := engmigrate.Effects{
		Check: func(context.Context, engmigrate.Options, string) (engmigrate.Snapshot, error) {
			return engmigrate.Snapshot{NodeCLI: f.legacyCLI}, nil
		},
		HookImage: func(string, []byte) ([]byte, error) { return nil, trip("edit hooks") },
		RestoreHooks: func(string, []byte, []byte, []byte) ([]byte, bool, error) {
			return nil, false, trip("restore hooks")
		},
		Install: func(ctx context.Context, sourceBinary, stableBinary, journalDir string) error {
			run.installCalls++
			lockCtx := mclTUnderLock(ctx, f.lock, func() error {
				run.reached = true
				if swap {
					if run.swapErr = mclTSwapForPathOnly(f.lock); run.swapErr != nil {
						return run.swapErr
					}
					run.swapped = true
				}
				return operationErr
			})
			run.installErr = install(lockCtx, sourceBinary, stableBinary, journalDir)
			run.observeErr = mclTObservation(lockCtx)
			run.stableAtReturn = mclTEntry(f.opts.StableBinary)
			return run.installErr
		},
		Start: func(context.Context, string, string) error { return trip("start") },
		Observe: func(context.Context, string, string) (string, procinfo.Record, error) {
			return "absent", procinfo.Record{}, nil
		},
		Stop: func(context.Context, procinfo.Record) error { return trip("stop") },
	}
	ctx, cancel := context.WithTimeout(t.Context(), mclTTakeLimit)
	defer cancel()
	var stdout, stderr bytes.Buffer
	code := climigrate.Run(ctx, []string{"--keep-stopped", "--sessions-closed"}, f.opts, fx, &stdout, &stderr)
	run.outcome = mclTOutcome{Code: code, Stdout: stdout.String(), Stderr: stderr.String()}
	return run
}

// requireObserved fails the row when the fixture itself failed or did not reach the install lock as planned. It runs
// before any result of the command is read.
func (r *mclTMigrateRun) requireObserved(t *testing.T, swap bool) {
	t.Helper()
	if r.observeErr != nil || r.swapErr != nil {
		t.Fatalf("UNDETERMINED: fixture: observing the install lock = %v, swapping its descriptor = %v; outcome %+v", r.observeErr, r.swapErr, r.outcome)
	}
	if r.installCalls != 1 || !r.reached || r.swapped != swap {
		t.Fatalf("UNDETERMINED: install effect calls = %d, reached a step under the install lock = %t, swapped = %t; want 1, true, %t (install = %v, outcome %+v)", r.installCalls, r.reached, r.swapped, swap, r.installErr, r.outcome)
	}
	if len(r.tripped) != 0 {
		t.Fatalf("UNDETERMINED: the migration called effects outside the fixture: %q (outcome %+v)", r.tripped, r.outcome)
	}
}

// requireRolledBack requires the migration's one journal to be rolled back and the stable binary to be absent again.
func (r *mclTMigrateRun) requireRolledBack(t *testing.T) {
	t.Helper()
	if got := mclTEntry(r.f.opts.StableBinary); got != "absent" {
		t.Errorf("stable binary after the reversal = %s; want absent", got)
	}
	root := filepath.Join(r.f.opts.StateDir, "migration")
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatalf("list the migration journals: %v", err)
	}
	if len(entries) != 1 || strings.HasPrefix(entries[0].Name(), ".") {
		t.Fatalf("migration root holds %v; want exactly one published journal", entries)
	}
	dir := filepath.Join(root, entries[0].Name())
	manifest, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatalf("read the journal manifest: %v", err)
	}
	events, err := os.ReadFile(filepath.Join(dir, "events.jsonl"))
	if err != nil {
		t.Fatalf("read the journal events: %v", err)
	}
	state, err := engmigrate.InspectJournal(manifest, events)
	if err != nil || state.Phase != "rolled-back" || state.Torn {
		t.Errorf("journal state = %+v, %v; want phase rolled-back, not torn", state, err)
	}
}

// mclTEntry describes the entry at path as "absent", as "sha256 <digest>" of a regular file, or by what else it is.
func mclTEntry(path string) string {
	info, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return "absent"
	}
	if err != nil {
		return err.Error()
	}
	if !info.Mode().IsRegular() {
		return info.Mode().String()
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err.Error()
	}
	return "sha256 " + mclTSum(data)
}

// mclTSum returns the hexadecimal SHA-256 of data.
func mclTSum(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// mclTSwapForPathOnly puts a path-only descriptor of the lock file at path at the number of the one descriptor of this
// process that holds its flock, which closes the lock's open file description. It runs on the lock owner's goroutine,
// inside the installation, so the descriptor it replaces cannot be closed meanwhile. It returns its own failures
// instead of failing the row, so that the installation unwinds before the row reports them; the path-only descriptor
// it opened is closed on every path, and the lock's descriptor number is left for the installation to close.
func mclTSwapForPathOnly(path string) error {
	switch err := mclTProbe(path); {
	case err == nil:
		return fmt.Errorf("fresh flock of %s inside the installation was granted; want it refused", path)
	case !errors.Is(err, unix.EWOULDBLOCK):
		return fmt.Errorf("fresh flock of %s inside the installation: %w; want it refused", path, err)
	}
	holders, err := mclTHolders(path)
	if err != nil {
		return fmt.Errorf("list this process's descriptors of %s: %w", path, err)
	}
	if len(holders) != 1 {
		return fmt.Errorf("%d descriptors of this process hold the install lock inside the installation (%v); want exactly the lock's own", len(holders), holders)
	}
	pathOnly, err := unix.Open(path, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open the install lock path-only: %w", err)
	}
	defer func() { _ = unix.Close(pathOnly) }()
	if err := unix.Dup3(pathOnly, holders[0], unix.O_CLOEXEC); err != nil {
		return fmt.Errorf("put the path-only descriptor at %d: %w", holders[0], err)
	}
	return nil
}
