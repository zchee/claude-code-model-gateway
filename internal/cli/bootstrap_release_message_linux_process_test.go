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

//go:build process && linux

package cli_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// bhTUnderLock is what else happens while ensure's bootstrap holds the home lock, beside the replaced lock descriptor.
type bhTUnderLock int

const (
	// bhTNothing: nothing else happens; the bootstrap goes on and only the release fails.
	bhTNothing bhTUnderLock = iota
	// bhTCancel: the command's context is cancelled under the lock.
	bhTCancel
	// bhTCheckError: an entry that is not a journal appears in the migration root under the lock, so the eligibility
	// check repeated there fails.
	bhTCheckError
)

// TestBootstrapReleaseFailureDiagnostics covers what ensure prints when the unlock fails of the short home lock its
// bootstrap takes to create the absent gateway directories. That release is reported as the publication lock's is:
// the command exits 1, prints nothing on stdout, and prints on stderr exactly one line, "model-gateway: cannot release
// model-gateway publication at <home>: <the unlock's errno>", followed, when something else failed under the lock, by
// "; " and that failure's complete error, and ended by one LF. An eligibility error found under the lock keeps its own
// "verify <compatibility directory>: <cause>" there, and the default state directory is not created.
//
// The unlock is made to fail from the first lookup the command makes while a fresh flock of the home is refused, as in
// TestPublicationReleaseFailureDiagnostics. The default state directory is absent in every case, so the bootstrap takes
// the home lock; that the gate fired under the bootstrap's hold, and not under the publication's, is checked by that
// directory being still absent when the gate fires, because eligibility is decided under the lock before anything is
// created.
func TestBootstrapReleaseFailureDiagnostics(t *testing.T) {
	tests := map[string]struct {
		underLock bhTUnderLock
		// legacyPresent pre-creates the configuration directory, the compatibility directory and its empty migration
		// root. Otherwise the home is empty.
		legacyPresent bool
	}{
		// Catches the failed release printed as the bare errno, without the release prefix or the home.
		"error: ensure names the failed release of the bootstrap's home lock with the unlock's cause": {
			underLock: bhTNothing,
		},
		// Catches the failed release printed after the cancellation, or without the release prefix or the home.
		"error: ensure names the failed release of the bootstrap's home lock beside the cancellation found under it": {
			underLock: bhTCancel,
		},
		// Catches a failed release that vanishes behind the eligibility check's own path error, an eligibility error
		// that loses its operation or its path, and a default state directory created after the refusal.
		"error: ensure names the failed release of the bootstrap's home lock beside the eligibility error found under it": {
			underLock:     bhTCheckError,
			legacyPresent: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := plmTNewFixture(t)
			goHome := filepath.Join(f.home, ".claude", "claude-model-gateway")
			migrationRoot := filepath.Join(f.gatewayHome, "migration")
			if tt.legacyPresent {
				for _, dir := range []string{filepath.Join(f.home, ".claude"), f.gatewayHome, migrationRoot} {
					if err := os.Mkdir(dir, 0o700); err != nil {
						t.Fatalf("fixture: create %s: %v", dir, err)
					}
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var fixtureErr error
			goHomeAbsentAtGate := false
			gate := &plmTGate{home: f.home, action: func() {
				_, err := os.Lstat(goHome)
				goHomeAbsentAtGate = errors.Is(err, fs.ErrNotExist)
				if fixtureErr = plmTSwapLock(f.home); fixtureErr != nil {
					return
				}
				switch tt.underLock {
				case bhTCancel:
					cancel()
				case bhTCheckError:
					fixtureErr = os.Mkdir(filepath.Join(migrationRoot, plmTBogusEntry), 0o700)
				}
			}}

			got := f.run(t, ctx, "ensure", gate.lookup(f.env), func() string { return plmTVersion })

			// Reading the gate under its lock orders the action's writes before the reads below.
			fired := gate.fired()
			if fixtureErr != nil {
				t.Fatalf("fixture: the gate under the home lock did not set up the case: %v; ensure printed %+v", fixtureErr, got)
			}
			if !fired {
				t.Fatalf("fixture: ensure made no lookup while the home lock was held, so the case was not set up; it printed %+v", got)
			}
			if !goHomeAbsentAtGate {
				t.Fatalf("fixture: %s existed when the gate fired, so it fired under the publication's hold of the home lock and not under the bootstrap's; ensure printed %+v", goHome, got)
			}

			stderr := plmTDiagPrefix + plmTReleasePrefix + f.home + ": " + unix.EBADF.Error()
			switch tt.underLock {
			case bhTCancel:
				stderr += "; " + context.Canceled.Error()
			case bhTCheckError:
				stderr += "; " + plmTVerifyOp + " " + f.gatewayHome + ": " + plmTBogusCause
			}
			want := plmTOutcome{Code: 1, Stderr: stderr + "\n"}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("ensure with a failing unlock of the bootstrap's home lock (-want +got):\n%s", diff)
			}
			if tt.underLock == bhTCheckError {
				if _, err := os.Lstat(goHome); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("default state directory %s after the refusal: lstat error %v; want it not created", goHome, err)
				}
			}
		})
	}
}
