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

package pins_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/pins"
)

// TestAtomicPinOverrides decides WriteOverrides: the whole batch is validated before anything is
// created, the saved overrides are taken in alias order, each edit replaces in place, deletes, or
// appends at its own position, and the result replaces the document in one private atomic write
// whose bytes are the source's two-space JSON with one trailing LF: one arrival by rename over an
// existing document, none for a rejected batch.
func TestAtomicPinOverrides(t *testing.T) {
	tests := map[string]struct {
		prior        *string // the overrides document before the call; nil means none
		missingState bool
		setup        func(t *testing.T, state string)
		edits        []pins.Entry
		// want is the document after the call; nil means no document exists.
		want    *string
		wantErr bool
	}{
		// Wrong: replaces an existing document by more than one rename, or by none.
		"success: a batch over an existing document is published by one rename": {
			prior: new(`{"opus":"claude-opus-9"}`),
			edits: []pins.Entry{{Key: "sonnet", Value: "claude-sonnet-9"}, {Key: "fable", Value: "claude-fable-9"}, {Key: "sonnet", Value: "claude-sonnet-10"}},
			want: new(`{
  "opus": "claude-opus-9",
  "sonnet": "claude-sonnet-10",
  "fable": "claude-fable-9"
}
`),
		},
		// Wrong: moves a repeated alias to its last position, keeps its first value, or leaves the
		// created state directory or document readable by others.
		"success: a repeated alias keeps its first position and takes its last value": {
			missingState: true,
			edits:        []pins.Entry{{Key: "sonnet", Value: "A"}, {Key: "opus", Value: "B"}, {Key: "sonnet", Value: "C"}},
			want: new(`{
  "sonnet": "C",
  "opus": "B"
}
`),
		},
		// Wrong: gives a deleted and re-added alias its old position back.
		"success: an alias deleted and then set again moves to its new position": {
			prior: new(`{"opus":"claude-opus-9","sonnet":"claude-sonnet-9"}`),
			edits: []pins.Entry{{Key: "opus", Value: "default"}, {Key: "opus", Value: "claude-opus-10"}},
			want: new(`{
  "sonnet": "claude-sonnet-9",
  "opus": "claude-opus-10"
}
`),
		},
		// Wrong: keeps the order the saved document happens to have on disk.
		"success: saved overrides are taken in alias order, not disk order": {
			prior: new(`{"fable":"claude-fable-9","opus":"claude-opus-9"}`),
			edits: []pins.Entry{{Key: "sonnet", Value: "claude-sonnet-9"}},
			want: new(`{
  "opus": "claude-opus-9",
  "fable": "claude-fable-9",
  "sonnet": "claude-sonnet-9"
}
`),
		},
		// Wrong: carries an invalid saved value, a non-string value or an unknown key forward.
		"success: invalid saved values and unknown keys are dropped": {
			prior: new(`{"opus":"has space","haiku":"claude-haiku-9","sonnet":"claude-sonnet-9","fable":7}`),
			edits: []pins.Entry{{Key: "fable", Value: "claude-fable-9"}},
			want: new(`{
  "sonnet": "claude-sonnet-9",
  "fable": "claude-fable-9"
}
`),
		},
		// Wrong: refuses to write over a corrupt document.
		"success: a malformed saved document is replaced as if empty": {
			prior: new(`{"opus":`),
			edits: []pins.Entry{{Key: "opus", Value: "claude-opus-9"}},
			want: new(`{
  "opus": "claude-opus-9"
}
`),
		},
		// Wrong: takes an array document's elements as overrides.
		"success: an array saved document is replaced as if empty": {
			prior: new(`["claude-opus-8"]`),
			edits: []pins.Entry{{Key: "opus", Value: "claude-opus-9"}},
			want: new(`{
  "opus": "claude-opus-9"
}
`),
		},
		// Wrong: fails on a null document.
		"success: a null saved document is replaced as if empty": {
			prior: new(`null`),
			edits: []pins.Entry{{Key: "fable", Value: "claude-fable-9"}},
			want: new(`{
  "fable": "claude-fable-9"
}
`),
		},
		// Wrong: deletes the document, or writes null or no trailing LF, when every alias is reset.
		"success: resetting every saved alias writes an empty object": {
			prior: new(`{"opus":"claude-opus-9"}`),
			edits: []pins.Entry{{Key: "opus", Value: "default"}, {Key: "sonnet", Value: "default"}},
			want:  new("{}\n"),
		},
		// Wrong: escapes non-ASCII text as \u sequences.
		"success: a non-ASCII model ID is written as UTF-8": {
			edits: []pins.Entry{{Key: "opus", Value: "claude-opus-é"}},
			want: new(`{
  "opus": "claude-opus-é"
}
`),
		},
		// Wrong: writes the valid edits that precede an invalid one.
		"error: an invalid model ID rejects the whole batch": {
			prior:   new(`{"opus":"claude-opus-9"}`),
			edits:   []pins.Entry{{Key: "sonnet", Value: "claude-sonnet-9"}, {Key: "opus", Value: "bad value"}},
			want:    new(`{"opus":"claude-opus-9"}`),
			wantErr: true,
		},
		// Wrong: creates the state directory before the batch is validated.
		"error: an empty model ID creates nothing": {
			missingState: true,
			edits:        []pins.Entry{{Key: "opus", Value: ""}},
			wantErr:      true,
		},
		// Wrong: accepts the option spelling or an alias that has no pin.
		"error: a key that is not an alias name rejects the batch before anything is created": {
			missingState: true,
			edits:        []pins.Entry{{Key: "opus", Value: "claude-opus-9"}, {Key: "--sonnet", Value: "claude-sonnet-9"}},
			wantErr:      true,
		},
		// Wrong: accepts an alias the gateway does not pin.
		"error: an unknown alias rejects the batch": {
			prior:   new(`{"opus":"claude-opus-9"}`),
			edits:   []pins.Entry{{Key: "haiku", Value: "claude-haiku-9"}},
			want:    new(`{"opus":"claude-opus-9"}`),
			wantErr: true,
		},
		// Wrong: removes whatever is at the document's path to make room for the new document.
		"error: a directory at the document's path is left in place": {
			setup:   func(t *testing.T, state string) { pinsTMkdir(t, state, pinsTOverridesFile) },
			edits:   []pins.Entry{{Key: "opus", Value: "claude-opus-9"}},
			wantErr: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			state := filepath.Join(home, "state")
			path := filepath.Join(state, pinsTOverridesFile)
			// The prior document is linked under a second name, so a write through the original inode,
			// which is not one atomic replacement, shows in the linked copy.
			link := filepath.Join(home, "prior-link")
			if !tt.missingState {
				if err := os.Mkdir(state, 0o755); err != nil {
					t.Fatal(err)
				}
				if tt.prior != nil {
					if err := os.WriteFile(path, []byte(*tt.prior), 0o644); err != nil {
						t.Fatal(err)
					}
					if err := os.Link(path, link); err != nil {
						t.Fatal(err)
					}
				}
				if tt.setup != nil {
					tt.setup(t, state)
				}
			}
			// Over an existing document the batch must arrive by exactly one rename, and a rejected
			// batch by none. A first document's creation is not counted and runs without the watch,
			// which would create the private staging subdirectory for the writer.
			var watch *pinsTWatcher
			var wantMoves *int
			if !tt.missingState && (tt.wantErr || tt.prior != nil) {
				watch = pinsTWatch(t, state, pinsTOverridesFile)
				wantMoves = new(1)
				if tt.wantErr {
					wantMoves = new(0)
				}
			}
			hold := pinsTHoldStaging(t, home, "state")
			before := pinsTListing(t, hold)
			var err error
			if !pinsTCall(t, "WriteOverrides", func() { err = pins.WriteOverrides(state, tt.edits) }) {
				return
			}
			if gotErr := err != nil; gotErr != tt.wantErr {
				t.Errorf("WriteOverrides error = %v, want error %v", err, tt.wantErr)
			}
			if watch != nil {
				pinsTCheckMoves(t, watch, wantMoves)
			}
			if tt.wantErr {
				if diff := gocmp.Diff(before, pinsTListing(t, hold)); diff != "" {
					t.Errorf("a rejected or failed write changed the state directory (-before +after):\n%s", diff)
				}
				return
			}
			data, present := pinsTReadAt(t, hold, pinsTOverridesFile)
			if !present {
				t.Fatalf("WriteOverrides left no document")
			}
			if diff := gocmp.Diff(*tt.want, data); diff != "" {
				t.Errorf("document after the write (-want +got):\n%s", diff)
			}
			if e, err := pinsTLstatAt(t, hold, pinsTOverridesFile); err != nil || !e.mode.IsRegular() || e.mode.Perm() != 0o600 {
				t.Errorf("document = %v (%v), want a regular file with mode 0600", e.mode, err)
			}
			if tt.missingState {
				// Described through the held home, after open verified it is the directory it holds.
				if e, err := hold.home.lstat("state"); err != nil || e.mode.Perm() != 0o700 {
					t.Errorf("created state directory = %v (%v), want mode 0700", e.mode, err)
				}
			}
			if tt.prior != nil {
				// The row's own second name, outside the state directory, read through the held home.
				old, _, err := hold.home.readFile(filepath.Base(link))
				if err != nil {
					t.Fatal(err)
				}
				if diff := gocmp.Diff(*tt.prior, string(old)); diff != "" {
					t.Errorf("the prior document's inode was rewritten in place (-prior +now):\n%s", diff)
				}
			}
			dir, _ := hold.open(t)
			entries, err := dir.names()
			if err != nil {
				t.Fatal(err)
			}
			// The writer's private staging subdirectory is optional: it may remain, empty and private;
			// nothing else may.
			pinsTCheckStagingDir(t, hold)
			names := make([]string, 0, len(entries))
			for _, e := range entries {
				if e != atomicfile.StagingDirName {
					names = append(names, e)
				}
			}
			if !slices.Equal(names, []string{pinsTOverridesFile}) {
				t.Errorf("state directory holds %q besides the staging subdirectory, want only the document", names)
			}
		})
	}
}
