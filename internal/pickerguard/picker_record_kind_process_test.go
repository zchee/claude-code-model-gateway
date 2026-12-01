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

//go:build process && (linux || darwin)

package pickerguard

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// pickRAnswering is a plan whose listings both answer at once, so that a unit which probes although the saved
// record is unusable leaves launched listings for the row to count, contained like those of any other row.
var pickRAnswering = pickTPlan{
	Native: pickTScript{Stdout: pickTResponse(pickTNativeModels) + "\n"},
	Wired:  pickTScript{Stdout: pickTResponse(pickTWiredModels) + "\n"},
}

// TestPickRSavedRecordKind decides what ForCLI does when the saved record's path names something that is not a
// regular file: it returns an error, starts no listing, and does not wait on what it found there.
//
// Every row runs the unit in the row process of picker_process_test.go, exactly as the version record rows do;
// this file starts no process of its own. The test never opens the record path: a FIFO without a writer would
// block an open for reading in the test itself. A unit that blocks on that FIFO is ended by the row process's own
// lifetime and leaves no result, so the row fails; that is the only witness a blocking read allows.
func TestPickRSavedRecordKind(t *testing.T) {
	tests := map[string]struct {
		place    func(path string) error // puts the non-regular entry at the record path
		wantType fs.FileMode             // the type the test placed, checked before the call
	}{
		// Catches a unit that reads the record with a blocking open or read, and one that opens it without
		// blocking, finds no bytes, takes that as an unusable record and probes again.
		"error: a FIFO with no writer at the record path returns an error without a listing or a wait": {
			place:    func(path string) error { return unix.Mkfifo(path, 0o600) },
			wantType: fs.ModeNamedPipe,
		},
		// Catches a unit that takes a read error on a directory for a missing or undecodable record and probes
		// again.
		"error: a directory at the record path returns an error without a listing": {
			place:    func(path string) error { return os.Mkdir(path, 0o700) },
			wantType: fs.ModeDir,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := pickTNewFixture(t, pickRAnswering)
			state := filepath.Join(t.TempDir(), "state")
			file := filepath.Join(state, "picker-guard.json")
			if err := os.Mkdir(state, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := tt.place(file); err != nil {
				t.Fatal(err)
			}
			placed, err := os.Lstat(file)
			if err != nil {
				t.Fatal(err)
			}
			if diff := gocmp.Diff(tt.wantType, placed.Mode().Type()); diff != "" {
				t.Fatalf("type of the entry placed at the record path (-want +got):\n%s", diff)
			}

			// A non-empty version, so that the call consults the saved record instead of returning before it.
			spec := f.spec("forcli", 15*time.Second)
			spec.File, spec.Version = file, "2.1.0"
			start := time.Now()
			res, ok := f.run(spec)
			if !ok {
				// f.run also reports false for a unit that panicked, which leaves a result.
				if _, err := os.Lstat(filepath.Join(f.row, "result.json")); errors.Is(err, fs.ErrNotExist) {
					t.Logf("the row process ended after %v without a result; a unit that blocks on the entry at the record path ends this way", time.Since(start).Round(time.Millisecond))
				}
				return
			}
			if res.Err == "" {
				t.Errorf("ForCLI error = nil (result %+v), want an error for a record path that is not a regular file", res.Result)
			}
			if res.Canceled {
				t.Errorf("ForCLI error = %q, a cancellation; the caller did not cancel", res.Err)
			}
			// No listing may start: a unit that probes and then fails to publish onto the entry also returns an
			// error, so the listing count is what tells it apart.
			f.assertStopped(res, 0, false)
			f.assertProbeDirEmpty()
		})
	}
}
