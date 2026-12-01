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

package modeldata_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/pins"
)

// mparTSizeLimit is the largest native catalog the pin reader accepts, in bytes.
const mparTSizeLimit = 16 << 20

// mparTSizedCatalog is a valid one-row native catalog followed by JSON spaces up to exactly size bytes.
func mparTSizedCatalog(t *testing.T, size int) []byte {
	t.Helper()
	doc := []byte(`{"data":[{"id":"claude-opus-6","display_name":"Six"}]}`)
	if len(doc) > size {
		t.Fatalf("catalog of %d bytes does not fit in %d", len(doc), size)
	}
	return append(doc, bytes.Repeat([]byte(" "), size-len(doc))...)
}

// mparTPinOutcome is what pins.ReadInputs returns, with the error reduced to whether there was one and
// whether it carries the injected open failure.
type mparTPinOutcome struct {
	Inputs pins.Inputs
	Failed bool
	Cause  bool
}

// TestPinParentReads decides what the pin package's strict reader returns for a native catalog it
// must refuse: exactly the zero Inputs, even after a valid override was read, with the cause of a failed
// open kept. It also decides the strict size bound at the limit and one byte above it. A row with open
// replaces the open of the native catalog only, and counts those opens.
func TestPinParentReads(t *testing.T) {
	seedOverride := func(t *testing.T, dir string) {
		mparTWrite(t, dir, "pins.json", []byte(`{"opus":"claude-opus-9"}`))
	}
	tests := map[string]struct {
		setup func(t *testing.T, dir string)
		open  func() (*os.File, error)
		// keep reduces the Inputs to the part the row decides; nil keeps all of them.
		keep func(pins.Inputs) pins.Inputs
		want mparTPinOutcome
	}{
		// Wrong: returns the override it already read, or allocated empty maps, beside the error.
		"error: directory returns exactly zero pin inputs": {
			setup: func(t *testing.T, dir string) {
				seedOverride(t, dir)
				if err := os.Mkdir(filepath.Join(dir, "anthropic-models.json"), 0o700); err != nil {
					t.Fatal(err)
				}
			},
			want: mparTPinOutcome{Inputs: pins.Inputs{}, Failed: true},
		},
		// Wrong: swallows the failed open, replaces its cause with an error of its own, or returns the
		// override it already read.
		"error: pin reader propagates the native open cause": {
			setup: func(t *testing.T, dir string) {
				seedOverride(t, dir)
				mparTWrite(t, dir, "anthropic-models.json", []byte(`{"data":[{"id":"claude-opus-6","display_name":"Six"}],"updatedAt":7}`))
			},
			open: func() (*os.File, error) { return nil, errMparTOpen },
			want: mparTPinOutcome{Inputs: pins.Inputs{}, Failed: true, Cause: true},
		},
		// Wrong: refuses a catalog of exactly the limit, treating the bound as exclusive.
		"success: pin catalog at the size limit is accepted": {
			setup: func(t *testing.T, dir string) {
				mparTWrite(t, dir, "anthropic-models.json", mparTSizedCatalog(t, mparTSizeLimit))
			},
			keep: func(in pins.Inputs) pins.Inputs { return pins.Inputs{Catalog: in.Catalog} },
			want: mparTPinOutcome{Inputs: pins.Inputs{Catalog: []pins.Candidate{{ID: "claude-opus-6", Lifecycle: ""}}}},
		},
		// Wrong: drops the strict bound so that the pin reader accepts what only the worker may read.
		"error: pin catalog one byte over the limit is refused": {
			setup: func(t *testing.T, dir string) {
				mparTWrite(t, dir, "anthropic-models.json", mparTSizedCatalog(t, mparTSizeLimit+1))
			},
			want: mparTPinOutcome{Inputs: pins.Inputs{}, Failed: true},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			tt.setup(t, dir)
			var targetOpens func() int
			if tt.open != nil {
				targetOpens = mparTRedirectOpens(t, filepath.Join(dir, "anthropic-models.json"), tt.open)
			}
			got := mparTCall(t, "pins.ReadInputs", func() mparTPinOutcome {
				in, err := pins.ReadInputs(dir)
				if err != nil {
					t.Logf("pins.ReadInputs error: %v", err)
				}
				return mparTPinOutcome{Inputs: in, Failed: err != nil, Cause: errors.Is(err, errMparTOpen)}
			})
			if tt.keep != nil {
				got.Inputs = tt.keep(got.Inputs)
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("pins.ReadInputs(%q) (-want +got):\n%s", dir, diff)
			}
			if targetOpens != nil {
				if n := targetOpens(); n != 1 {
					t.Errorf("opens of the native catalog through the shared opener = %d, want 1", n)
				}
			}
		})
	}
}
