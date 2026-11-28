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
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/pins"
)

// File names below the state directory, as the source names them (lib/runtime.js:544-545,
// lib/anthropic-catalog.js:10).
const (
	pinsTOverridesFile = "pins.json"
	pinsTDetectedFile  = "detected-pins.json"
	pinsTCatalogFile   = "anthropic-models.json"
)

// pinsTCall runs f, turning a panic into a failure of the calling row, so that every row fails on its
// own while the unit is only declared and the package's other tests still run.
func pinsTCall(t *testing.T, name string, f func()) (ok bool) {
	t.Helper()
	defer func() {
		if p := recover(); p != nil {
			t.Errorf("%s panicked: %v", name, p)
			ok = false
		}
	}()
	f()
	return true
}

// pinsTWrite creates dir/name with content and mode 0600.
func pinsTWrite(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

// pinsTMkdir creates dir/name as a directory holding one file, so that nothing can replace it with
// a plain rename.
func pinsTMkdir(t *testing.T, dir, name string) {
	t.Helper()
	if err := os.Mkdir(filepath.Join(dir, name), 0o700); err != nil {
		t.Fatal(err)
	}
	pinsTWrite(t, filepath.Join(dir, name), "evidence", "kept")
}

// pinsTID is the device and inode of a filesystem entry.
type pinsTID struct{ dev, ino uint64 }

// pinsTEntry describes a directory entry without following a link: its mode, its identity, and
// whether the effective user owns it.
type pinsTEntry struct {
	mode  fs.FileMode
	id    pinsTID
	owned bool
}

// pinsTListing returns every path in the held state directory with its type and, for a regular file,
// its content, so that a call that must not create, remove or change files can be checked against the
// tree before it. A state directory that is absent, and was absent before the writer ran, lists as
// nil. Every entry is described without being opened, every descent and every file read is a
// single-component, no-follow, non-blocking open checked on its descriptor, a link is recorded with
// its target, and a file that is not regular (a FIFO, a device) is recorded by its type and never
// opened.
func pinsTListing(t *testing.T, h *pinsTStagingHold) map[string]string {
	t.Helper()
	dir, ok := h.open(t)
	if !ok {
		return nil
	}
	out := map[string]string{".": "directory"}
	if err := pinsTWalk(dir, "", out); err != nil {
		t.Fatal(err)
	}
	return out
}

// pinsTWalk records the entries of dir under prefix in out, descending into subdirectories through
// descriptors opened with the identity their entry showed.
func pinsTWalk(dir *pinsTDir, prefix string, out map[string]string) error {
	names, err := dir.names()
	if err != nil {
		return err
	}
	for _, name := range names {
		path := name
		if prefix != "" {
			path = prefix + "/" + name
		}
		e, err := dir.lstat(name)
		if err != nil {
			return err
		}
		switch {
		case e.mode&fs.ModeSymlink != 0:
			target, err := dir.readlink(name)
			if err != nil {
				return err
			}
			out[path] = "symlink to " + target
		case e.mode.IsDir():
			out[path] = "directory"
			sub, err := dir.openDir(name, &e.id)
			if err != nil {
				return err
			}
			err = pinsTWalk(sub, path, out)
			if cerr := sub.Close(); err == nil {
				err = cerr
			}
			if err != nil {
				return err
			}
		case e.mode.IsRegular():
			data, present, err := dir.readFile(name)
			if err != nil {
				return err
			}
			if !present {
				return fmt.Errorf("%s was listed as a regular file and was gone when it was opened", path)
			}
			out[path] = "file " + string(data)
		default:
			out[path] = "other " + e.mode.Type().String()
		}
	}
	return nil
}

// pinsTReadAt reads the regular file name in the held state directory through a single-component,
// no-follow, non-blocking open, stopping the row on anything but a regular file or its absence.
func pinsTReadAt(t *testing.T, h *pinsTStagingHold, name string) (string, bool) {
	t.Helper()
	dir, ok := h.open(t)
	if !ok {
		return "", false
	}
	data, present, err := dir.readFile(name)
	if err != nil {
		t.Fatalf("reading %s in the state directory: %v", name, err)
	}
	return string(data), present
}

// pinsTLstatAt describes the entry name in the held state directory, without following a link.
func pinsTLstatAt(t *testing.T, h *pinsTStagingHold, name string) (pinsTEntry, error) {
	t.Helper()
	dir, ok := h.open(t)
	if !ok {
		return pinsTEntry{}, fs.ErrNotExist
	}
	return dir.lstat(name)
}

// pinsTCanonCache drops empty retired lists, which a reader may or may not keep per alias, and lets
// nil and empty maps compare equal through cmpopts.EquateEmpty.
func pinsTCanonCache(c pins.Cache) pins.Cache {
	c.Retired = maps.Clone(c.Retired)
	maps.DeleteFunc(c.Retired, func(_ string, list []string) bool { return len(list) == 0 })
	return c
}

// pinsTStagingHold is a descriptor on the row's own temporary home and, once it exists, one on its
// state directory, with the identity that directory had when it was first held. The home and a state
// directory that already existed are held before the writer runs. Every test-side access to the state
// directory after the writer started goes through these descriptors.
type pinsTStagingHold struct {
	home  *pinsTDir
	state string
	dir   *pinsTDir
}

// pinsTHoldStaging holds home, which the row made and which contains the state directory named state,
// and that directory itself when it exists, before the writer runs.
func pinsTHoldStaging(t *testing.T, home, state string) *pinsTStagingHold {
	t.Helper()
	root, err := pinsTOpenDirPath(home)
	if err != nil {
		t.Fatal(err)
	}
	h := &pinsTStagingHold{home: root, state: state}
	t.Cleanup(func() {
		if h.dir != nil {
			_ = h.dir.Close()
		}
		_ = root.Close()
	})
	switch e, err := root.lstat(state); {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		t.Fatal(err)
	case !e.mode.IsDir():
		t.Fatalf("the state directory %s is %v before the writer runs", state, e.mode.Type())
	default:
		h.attach(t, e)
	}
	return h
}

// attach opens the state directory from the held home through a single-component, no-follow,
// non-blocking open whose descriptor must be the directory e describes.
func (h *pinsTStagingHold) attach(t *testing.T, e pinsTEntry) {
	t.Helper()
	dir, err := h.home.openDir(h.state, &e.id)
	if err != nil {
		t.Fatalf("the state directory %s changed while it was opened: %v", h.state, err)
	}
	h.dir = dir
}

// open returns the held state directory, or ok false when it is absent and was absent before the
// writer ran. A directory the writer created is opened from the held home and verified the first
// time. The row stops, before any content is inspected, when the state directory is no longer the
// real directory that was held: a link, another directory, or removed.
func (h *pinsTStagingHold) open(t *testing.T) (*pinsTDir, bool) {
	t.Helper()
	e, err := h.home.lstat(h.state)
	switch {
	case h.dir != nil:
		if err != nil || !e.mode.IsDir() || e.id != h.dir.id {
			t.Fatalf("the state directory %s was replaced while the writer ran (%v, error %v); its contents are not examined", h.state, e.mode, err)
		}
	case errors.Is(err, fs.ErrNotExist):
		return nil, false
	case err != nil || !e.mode.IsDir():
		t.Fatalf("the state directory %s the writer created is not a real directory (%v, error %v); its contents are not examined", h.state, e.mode, err)
	default:
		h.attach(t, e)
	}
	return h.dir, true
}

// pinsTCheckStagingDir accepts the optional private staging subdirectory a writer may leave in the
// state directory: absent, or a real directory (not a link) owned by the effective user with no group
// or other permission bits, and empty. It works only through the held state directory. Emptiness is
// shown by a non-recursive removal, which needs no read permission on the directory itself; the row
// owns the tree, so the removal loses nothing.
func pinsTCheckStagingDir(t *testing.T, h *pinsTStagingHold) {
	t.Helper()
	dir, ok := h.open(t)
	if !ok {
		return
	}
	name := atomicfile.StagingDirName
	e, err := dir.lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	if err != nil || !e.mode.IsDir() || e.mode.Perm()&0o077 != 0 || !e.owned {
		t.Errorf("%s = %v (%v), want it absent or a directory of the effective user with no group or other permission", name, e.mode, err)
		return
	}
	if err := dir.removeDir(name); err != nil {
		t.Errorf("%s is not an empty directory: %v", name, err)
	}
}

// pinsTCheckMoves compares the arrivals by rename that w saw with want; a nil want decides nothing.
func pinsTCheckMoves(t *testing.T, w *pinsTWatcher, want *int) {
	t.Helper()
	got, decided := w.arrivals(t)
	switch {
	case want == nil:
	case !decided:
		t.Logf("the number of publications is not decided on this platform")
	case got != *want:
		t.Errorf("the document arrived by rename %d times, want %d", got, *want)
	}
}

func pinsTCanonInputs(in pins.Inputs) pins.Inputs {
	in.Cache = pinsTCanonCache(in.Cache)
	return in
}

// TestReadInputs decides what ReadInputs makes of the three state documents: overrides and the
// detection record normalized as the source reads them, native catalog candidates from the shared
// reader, and an error, never an empty value, for anything other than a missing or corrupt document.
func TestReadInputs(t *testing.T) {
	shipped := map[string]string{"opus": "claude-opus-5-5[1m]", "sonnet": "claude-sonnet-5-5[1m]", "fable": "claude-fable-5-1[1m]"}
	tests := map[string]struct {
		missingState bool
		setup        func(t *testing.T, state string)
		want         pins.Inputs
		// wantValues, when set, are the effective values the read inputs select.
		wantValues map[string]string
		wantErr    bool
	}{
		// Wrong: creates the state directory or a document while reading.
		"success: a missing state directory reads as empty and stays missing": {
			missingState: true,
			wantValues:   shipped,
		},
		// Wrong: writes an empty document for each one that is missing.
		"success: an empty state directory reads as empty and stays empty": {
			setup:      func(*testing.T, string) {},
			wantValues: shipped,
		},
		// Wrong: keeps an invalid value, a non-string value or a key that names no alias.
		"success: overrides keep only valid string values of the three aliases": {
			setup: func(t *testing.T, state string) {
				pinsTWrite(t, state, pinsTOverridesFile, `{"opus":"claude-opus-9","sonnet":"bad value","fable":3,"haiku":"claude-haiku-9"}`)
			},
			want:       pins.Inputs{Overrides: map[string]string{"opus": "claude-opus-9"}},
			wantValues: map[string]string{"opus": "claude-opus-9", "sonnet": "claude-sonnet-5-5[1m]", "fable": "claude-fable-5-1[1m]"},
		},
		// Wrong: reports a corrupt overrides document as an error.
		"success: a malformed overrides document reads as no override": {
			setup: func(t *testing.T, state string) { pinsTWrite(t, state, pinsTOverridesFile, `{"opus":`) },
		},
		// Wrong: reads the elements of an array document as overrides.
		"success: an array overrides document reads as no override": {
			setup: func(t *testing.T, state string) { pinsTWrite(t, state, pinsTOverridesFile, `["claude-opus-9"]`) },
		},
		// Wrong: fails on a null document.
		"success: a null overrides document reads as no override": {
			setup: func(t *testing.T, state string) { pinsTWrite(t, state, pinsTOverridesFile, `null`) },
		},
		// Wrong: keeps pins for another alias, keeps detection versions of dropped pins, drops a
		// non-string detection version instead of inheriting the CLI version, keeps a retired value
		// that is not a pin of its alias, or keeps a saved catalog pin that ranks below or equals a
		// retired shipped pin.
		"success: the detection record is normalized per alias": {
			setup: func(t *testing.T, state string) {
				pinsTWrite(t, state, pinsTDetectedFile, `{"cliVersion":"2.0","updatedAt":5,`+
					`"pins":{"opus":"CLAUDE-OPUS-6[1M]","sonnet":"claude-opus-6","fable":"claude-fable-6"},`+
					`"detectedFor":{"opus":"1.0","sonnet":"2.0","fable":7},`+
					`"retired":{"opus":"claude-opus-4","sonnet":["claude-sonnet-4[1m]","not-claude",7],"fable":3},`+
					`"catalogPins":{"opus":"claude-opus-9","sonnet":"claude-sonnet-5","fable":"claude-fable-5-2"}}`)
			},
			want: pins.Inputs{Cache: pins.Cache{
				CLIVersion:  "2.0",
				Detected:    map[string]string{"opus": "CLAUDE-OPUS-6[1m]", "fable": "claude-fable-6[1m]"},
				DetectedFor: map[string]string{"opus": "1.0", "fable": "2.0"},
				CatalogPins: map[string]string{"opus": "claude-opus-9[1m]", "fable": "claude-fable-5-2[1m]"},
				Retired:     map[string][]string{"opus": {"claude-opus-4[1m]"}, "sonnet": {"claude-sonnet-4[1m]"}},
			}},
			wantValues: map[string]string{"opus": "claude-opus-9[1m]", "sonnet": "claude-sonnet-5-5[1m]", "fable": "claude-fable-6[1m]"},
		},
		// Wrong: leaves an alias without a detection version as never detected.
		"success: a missing detection version inherits the saved CLI version": {
			setup: func(t *testing.T, state string) {
				pinsTWrite(t, state, pinsTDetectedFile, `{"cliVersion":"2.0","pins":{"opus":"claude-opus-6"}}`)
			},
			want: pins.Inputs{Cache: pins.Cache{
				CLIVersion:  "2.0",
				Detected:    map[string]string{"opus": "claude-opus-6[1m]"},
				DetectedFor: map[string]string{"opus": "2.0"},
			}},
			wantValues: map[string]string{"opus": "claude-opus-6[1m]", "sonnet": "claude-sonnet-5-5[1m]", "fable": "claude-fable-5-1[1m]"},
		},
		// Wrong: reads a missing CLI version as the literal unknown, which then matches the
		// inherited detection version and lets the saved detection replace the shipped pin.
		"success: a saved detection without a CLI version never overrides the shipped pin": {
			setup: func(t *testing.T, state string) {
				pinsTWrite(t, state, pinsTDetectedFile, `{"cliVersion":null,"pins":{"opus":"claude-opus-6"}}`)
			},
			want: pins.Inputs{Cache: pins.Cache{
				Detected:    map[string]string{"opus": "claude-opus-6[1m]"},
				DetectedFor: map[string]string{"opus": ""},
			}},
			wantValues: shipped,
		},
		// Wrong: reads an absent CLI version as the literal unknown, which then matches the inherited
		// detection version.
		"success: a saved detection with no CLI version member never overrides the shipped pin": {
			setup: func(t *testing.T, state string) {
				pinsTWrite(t, state, pinsTDetectedFile, `{"pins":{"opus":"claude-opus-6"}}`)
			},
			want: pins.Inputs{Cache: pins.Cache{
				Detected:    map[string]string{"opus": "claude-opus-6[1m]"},
				DetectedFor: map[string]string{"opus": ""},
			}},
			wantValues: shipped,
		},
		// Wrong: treats two empty decoded versions as a match.
		"success: an empty CLI version and an empty detection version never override the shipped pin": {
			setup: func(t *testing.T, state string) {
				pinsTWrite(t, state, pinsTDetectedFile, `{"cliVersion":"","pins":{"opus":"claude-opus-6"},"detectedFor":{"opus":""}}`)
			},
			want: pins.Inputs{Cache: pins.Cache{
				Detected:    map[string]string{"opus": "claude-opus-6[1m]"},
				DetectedFor: map[string]string{"opus": ""},
			}},
			wantValues: shipped,
		},
		// Wrong: reports a corrupt detection record as an error.
		"success: a malformed detection record reads as empty": {
			setup: func(t *testing.T, state string) { pinsTWrite(t, state, pinsTDetectedFile, `{"pins":`) },
		},
		// Wrong: fails on a null record.
		"success: a null detection record reads as empty": {
			setup: func(t *testing.T, state string) { pinsTWrite(t, state, pinsTDetectedFile, `null`) },
		},
		// Wrong: reads an array record's elements.
		"success: an array detection record reads as empty": {
			setup: func(t *testing.T, state string) {
				pinsTWrite(t, state, pinsTDetectedFile, `[{"pins":{"opus":"claude-opus-6"}}]`)
			},
		},
		// Wrong: drops the lifecycle, reorders rows, keeps a row with an uppercase or a non-string
		// display name, or reads the worker's value-only catalog instead of the native one.
		"success: native catalog rows become candidates in row order with their lifecycle": {
			setup: func(t *testing.T, state string) {
				pinsTWrite(t, state, pinsTCatalogFile, `{"data":[`+
					`{"id":"claude-opus-9","display_name":"Opus 9","lifecycle":"active"},`+
					`{"id":"Claude-Opus-10","display_name":"Opus 10"},`+
					`{"id":"claude-sonnet-9","display_name":7},`+
					`{"id":"claude-fable-9","display_name":"Fable 9"},`+
					`{"id":"claude-sonnet-8","display_name":"Sonnet 8","lifecycle":"deprecated"}],"updatedAt":1}`)
				pinsTWrite(t, state, "catalog.json", `{"data":[{"id":"claude-opus-11","display_name":"Opus 11"}]}`)
			},
			want: pins.Inputs{Catalog: []pins.Candidate{
				{ID: "claude-opus-9", Lifecycle: "active"},
				{ID: "claude-fable-9"},
				{ID: "claude-sonnet-8", Lifecycle: "deprecated"},
			}},
		},
		// Wrong: reports a corrupt native catalog as an error.
		"success: a malformed native catalog gives no candidates": {
			setup: func(t *testing.T, state string) { pinsTWrite(t, state, pinsTCatalogFile, `{"data":[`) },
		},
		// Wrong: reads a native catalog that is a directory as an empty one.
		"error: a native catalog that is not a regular file is an error": {
			setup: func(t *testing.T, state string) {
				pinsTWrite(t, state, pinsTOverridesFile, `{"opus":"claude-opus-9"}`)
				pinsTMkdir(t, state, pinsTCatalogFile)
			},
			wantErr: true,
		},
		// Wrong: treats every failure to open the native catalog as a missing file.
		"error: a native catalog path through a regular file is an error": {
			setup: func(t *testing.T, state string) {
				pinsTWrite(t, state, "plain", "not a directory")
				if err := os.Symlink(filepath.Join("plain", "catalog"), filepath.Join(state, pinsTCatalogFile)); err != nil {
					t.Fatal(err)
				}
			},
			wantErr: true,
		},
		// Wrong: reads an overrides path that is a directory as no override, which lets a later
		// write replace it.
		"error: an overrides document that is not a regular file is an error": {
			setup:   func(t *testing.T, state string) { pinsTMkdir(t, state, pinsTOverridesFile) },
			wantErr: true,
		},
		// Wrong: reads a detection path that is a directory as an empty record.
		"error: a detection record that is not a regular file is an error": {
			setup:   func(t *testing.T, state string) { pinsTMkdir(t, state, pinsTDetectedFile) },
			wantErr: true,
		},
		// Wrong: treats a symbolic-link loop at the overrides path as a missing file.
		"error: an overrides path that cannot be opened is an error": {
			setup: func(t *testing.T, state string) {
				if err := os.Symlink(pinsTOverridesFile, filepath.Join(state, pinsTOverridesFile)); err != nil {
					t.Fatal(err)
				}
			},
			wantErr: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			state := filepath.Join(home, "state")
			if !tt.missingState {
				if err := os.Mkdir(state, 0o700); err != nil {
					t.Fatal(err)
				}
				if tt.setup != nil {
					tt.setup(t, state)
				}
			}
			hold := pinsTHoldStaging(t, home, "state")
			before := pinsTListing(t, hold)
			var got pins.Inputs
			var err error
			if !pinsTCall(t, "ReadInputs", func() { got, err = pins.ReadInputs(state) }) {
				return
			}
			if gotErr := err != nil; gotErr != tt.wantErr {
				t.Errorf("ReadInputs error = %v, want error %v", err, tt.wantErr)
			}
			if diff := gocmp.Diff(pinsTCanonInputs(tt.want), pinsTCanonInputs(got), cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("ReadInputs inputs (-want +got):\n%s", diff)
			}
			if tt.wantValues != nil {
				values := map[string]string{}
				for alias, pin := range got.Effective() {
					values[alias] = pin.Value
				}
				if diff := gocmp.Diff(tt.wantValues, values); diff != "" {
					t.Errorf("effective values of the read inputs (-want +got):\n%s", diff)
				}
			}
			if diff := gocmp.Diff(before, pinsTListing(t, hold)); diff != "" {
				t.Errorf("ReadInputs changed the state directory (-before +after):\n%s", diff)
			}
		})
	}
}

// TestRefreshCatalogPins decides the record a native catalog refresh writes and the cache it returns:
// only usable newer catalog models move a default, the saved detection fields are carried as they
// were read (an empty version stays empty, a missing or non-string one becomes null, the timestamp is
// normalized and never advances), a saved usable catalog pin is rewritten in normalized form, a first
// record carries no detection fields, every rewrite of an existing record is one rename, and an
// unreadable catalog writes nothing.
func TestRefreshCatalogPins(t *testing.T) {
	const allNewer = `{"data":[` +
		`{"id":"claude-opus-6","display_name":"Opus 6"},` +
		`{"id":"claude-sonnet-6","display_name":"Sonnet 6"},` +
		`{"id":"claude-fable-6","display_name":"Fable 6"}],"updatedAt":1}`
	const opusNewer = `{"data":[{"id":"claude-opus-6","display_name":"Opus 6"}],"updatedAt":1}`
	const fableNewer = `{"data":[{"id":"claude-fable-6","display_name":"Fable 6"}],"updatedAt":1}`
	const unchanged = `{"cliVersion":"fixture 2.0","updatedAt":5,"pins":{"opus":"claude-opus-5-6"},"retired":{"sonnet":["claude-sonnet-6"]}}`
	tests := map[string]struct {
		detected *string // the record before the refresh; nil means none
		catalog  string
		setup    func(t *testing.T, state string)
		// want is the record after the refresh; nil means no record exists.
		want *string
		// wantCache is the cache the refresh returns.
		wantCache pins.Cache
		// wantMoves is how often the record arrives by rename; nil decides nothing (a first record).
		wantMoves *int
		wantErr   bool
	}{
		// Wrong: presents the catalog refresh as an alias probe by writing a CLI version or a
		// timestamp, leaves out the empty detection maps, or returns a cache other than the one saved.
		"success: a first catalog-only record carries no detection fields": {
			catalog: allNewer,
			want: new(`{
  "pins": {},
  "detectedFor": {},
  "retired": {
    "opus": [
      "claude-opus-5-5[1m]"
    ],
    "sonnet": [
      "claude-sonnet-5-5[1m]"
    ],
    "fable": [
      "claude-fable-5-1[1m]"
    ]
  },
  "catalogPins": {
    "opus": "claude-opus-6[1m]",
    "sonnet": "claude-sonnet-6[1m]",
    "fable": "claude-fable-6[1m]"
  }
}
`),
			wantCache: pins.Cache{
				CatalogPins: map[string]string{"opus": "claude-opus-6[1m]", "sonnet": "claude-sonnet-6[1m]", "fable": "claude-fable-6[1m]"},
				Retired:     map[string][]string{"opus": {"claude-opus-5-5[1m]"}, "sonnet": {"claude-sonnet-5-5[1m]"}, "fable": {"claude-fable-5-1[1m]"}},
			},
		},
		// Wrong: writes the empty saved version as null, or advances the timestamp.
		"success: an existing record keeps an empty saved CLI version and its timestamp": {
			detected: new(`{"cliVersion":"","updatedAt":5,"pins":{"opus":"claude-opus-5-6","sonnet":"claude-sonnet-5-6"},"detectedFor":{"opus":""}}`),
			catalog:  opusNewer,
			want: new(`{
  "cliVersion": "",
  "updatedAt": 5,
  "pins": {
    "opus": "claude-opus-5-6[1m]",
    "sonnet": "claude-sonnet-5-6[1m]"
  },
  "detectedFor": {
    "opus": "",
    "sonnet": ""
  },
  "retired": {
    "opus": [
      "claude-opus-5-5[1m]"
    ],
    "sonnet": [],
    "fable": []
  },
  "catalogPins": {
    "opus": "claude-opus-6[1m]"
  }
}
`),
			wantCache: pins.Cache{
				Detected:    map[string]string{"opus": "claude-opus-5-6[1m]", "sonnet": "claude-sonnet-5-6[1m]"},
				DetectedFor: map[string]string{"opus": "", "sonnet": ""},
				CatalogPins: map[string]string{"opus": "claude-opus-6[1m]"},
				Retired:     map[string][]string{"opus": {"claude-opus-5-5[1m]"}},
			},
			wantMoves: new(1),
		},
		// Wrong: writes a missing saved version as an empty string or as unknown, or gives a pin
		// whose detection version is not a string its own empty version.
		"success: an existing record without a saved CLI version writes null for it and for an inherited detection version": {
			detected: new(`{"pins":{"fable":"claude-fable-5-2"},"detectedFor":{"fable":3}}`),
			catalog:  opusNewer,
			want: new(`{
  "cliVersion": null,
  "updatedAt": 0,
  "pins": {
    "fable": "claude-fable-5-2[1m]"
  },
  "detectedFor": {
    "fable": null
  },
  "retired": {
    "opus": [
      "claude-opus-5-5[1m]"
    ],
    "sonnet": [],
    "fable": []
  },
  "catalogPins": {
    "opus": "claude-opus-6[1m]"
  }
}
`),
			wantCache: pins.Cache{
				Detected:    map[string]string{"fable": "claude-fable-5-2[1m]"},
				DetectedFor: map[string]string{"fable": ""},
				CatalogPins: map[string]string{"opus": "claude-opus-6[1m]"},
				Retired:     map[string][]string{"opus": {"claude-opus-5-5[1m]"}},
			},
			wantMoves: new(1),
		},
		// Wrong: writes a non-string saved version back as it was, or as a string.
		"success: a non-string saved CLI version is written as null": {
			detected: new(`{"cliVersion":7,"updatedAt":3,"pins":{"opus":"claude-opus-5-6"}}`),
			catalog:  opusNewer,
			want: new(`{
  "cliVersion": null,
  "updatedAt": 3,
  "pins": {
    "opus": "claude-opus-5-6[1m]"
  },
  "detectedFor": {
    "opus": null
  },
  "retired": {
    "opus": [
      "claude-opus-5-5[1m]"
    ],
    "sonnet": [],
    "fable": []
  },
  "catalogPins": {
    "opus": "claude-opus-6[1m]"
  }
}
`),
			wantCache: pins.Cache{
				Detected:    map[string]string{"opus": "claude-opus-5-6[1m]"},
				DetectedFor: map[string]string{"opus": ""},
				CatalogPins: map[string]string{"opus": "claude-opus-6[1m]"},
				Retired:     map[string][]string{"opus": {"claude-opus-5-5[1m]"}},
			},
			wantMoves: new(1),
		},
		// Wrong: writes a numeric-string timestamp back as a string or as zero; the source writes
		// Number(saved.updatedAt) || 0.
		"success: a numeric-string timestamp is written as its number": {
			detected: new(`{"cliVersion":"2.0","updatedAt":"42","pins":{}}`),
			catalog:  fableNewer,
			want: new(`{
  "cliVersion": "2.0",
  "updatedAt": 42,
  "pins": {},
  "detectedFor": {},
  "retired": {
    "opus": [],
    "sonnet": [],
    "fable": [
      "claude-fable-5-1[1m]"
    ]
  },
  "catalogPins": {
    "fable": "claude-fable-6[1m]"
  }
}
`),
			wantCache: pins.Cache{
				CLIVersion:  "2.0",
				CatalogPins: map[string]string{"fable": "claude-fable-6[1m]"},
				Retired:     map[string][]string{"fable": {"claude-fable-5-1[1m]"}},
			},
			wantMoves: new(1),
		},
		// Wrong: drops a saved usable catalog pin, moves it back to an older catalog model, or skips
		// the rewrite because no default moved.
		"success: a saved usable catalog pin with no newer candidate is rewritten unchanged in normalized form": {
			detected: new(`{"cliVersion":"2.0","updatedAt":9,"catalogPins":{"opus":"claude-opus-9"}}`),
			catalog:  `{"data":[{"id":"claude-opus-7","display_name":"Opus 7"}],"updatedAt":1}`,
			want: new(`{
  "cliVersion": "2.0",
  "updatedAt": 9,
  "pins": {},
  "detectedFor": {},
  "retired": {
    "opus": [],
    "sonnet": [],
    "fable": []
  },
  "catalogPins": {
    "opus": "claude-opus-9[1m]"
  }
}
`),
			wantCache: pins.Cache{CLIVersion: "2.0", CatalogPins: map[string]string{"opus": "claude-opus-9[1m]"}},
			wantMoves: new(1),
		},
		// Wrong: replaces a valid pin's explicit empty detection version with the saved CLI
		// version, or gives a pin without one an empty version instead of the saved CLI version.
		"success: an explicit empty detection version stays empty and a missing one inherits the saved CLI version": {
			detected: new(`{"cliVersion":"2.0","updatedAt":7,"pins":{"opus":"claude-opus-5-6","sonnet":"claude-sonnet-5-6"},"detectedFor":{"opus":""}}`),
			catalog:  fableNewer,
			want: new(`{
  "cliVersion": "2.0",
  "updatedAt": 7,
  "pins": {
    "opus": "claude-opus-5-6[1m]",
    "sonnet": "claude-sonnet-5-6[1m]"
  },
  "detectedFor": {
    "opus": "",
    "sonnet": "2.0"
  },
  "retired": {
    "opus": [],
    "sonnet": [],
    "fable": [
      "claude-fable-5-1[1m]"
    ]
  },
  "catalogPins": {
    "fable": "claude-fable-6[1m]"
  }
}
`),
			wantCache: pins.Cache{
				CLIVersion:  "2.0",
				Detected:    map[string]string{"opus": "claude-opus-5-6[1m]", "sonnet": "claude-sonnet-5-6[1m]"},
				DetectedFor: map[string]string{"opus": "", "sonnet": "2.0"},
				CatalogPins: map[string]string{"fable": "claude-fable-6[1m]"},
				Retired:     map[string][]string{"fable": {"claude-fable-5-1[1m]"}},
			},
			wantMoves: new(1),
		},
		// Wrong: adopts a deprecated or retired catalog model, or one in the retired history, or one
		// that equals the current default, or rewrites the record when no default moved.
		"success: no usable newer catalog model leaves the record untouched": {
			detected: new(unchanged),
			catalog: `{"data":[` +
				`{"id":"claude-opus-5-6","display_name":"Opus 5.6"},` +
				`{"id":"claude-opus-7","display_name":"Opus 7","lifecycle":"deprecated"},` +
				`{"id":"claude-opus-8","display_name":"Opus 8","lifecycle":"retired"},` +
				`{"id":"claude-sonnet-6","display_name":"Sonnet 6"},` +
				`{"id":"claude-sonnet-5-5","display_name":"Sonnet 5.5"}],"updatedAt":1}`,
			want: new(unchanged),
			wantCache: pins.Cache{
				CLIVersion:  "fixture 2.0",
				Detected:    map[string]string{"opus": "claude-opus-5-6[1m]"},
				DetectedFor: map[string]string{"opus": "fixture 2.0"},
				Retired:     map[string][]string{"sonnet": {"claude-sonnet-6[1m]"}},
			},
			wantMoves: new(0),
		},
		// Wrong: writes a first record although no default moved.
		"success: no usable newer catalog model writes no first record": {
			catalog:   `{"data":[{"id":"claude-fable-5-1","display_name":"Fable 5.1"},{"id":"claude-fable-7","display_name":"Fable 7","lifecycle":"retired"}],"updatedAt":1}`,
			wantMoves: new(0),
		},
		// Wrong: refreshes from the Sidequest catalog document instead of the native catalog.
		"success: the Sidequest catalog is not a source of catalog pins": {
			catalog: `{"data":[],"updatedAt":1}`,
			setup: func(t *testing.T, state string) {
				pinsTWrite(t, state, "catalog.json", `{"data":[{"id":"claude-opus-9","display_name":"Opus 9"}],"models":["claude-opus-9"]}`)
			},
			wantMoves: new(0),
		},
		// Wrong: reads an unreadable catalog as empty and writes the record anyway.
		"error: a native catalog that is not a regular file writes nothing": {
			setup:   func(t *testing.T, state string) { pinsTMkdir(t, state, pinsTCatalogFile) },
			wantErr: true,
		},
		// Wrong: replaces a detection path that is a directory.
		"error: a detection record that is not a regular file is left in place": {
			catalog: allNewer,
			setup:   func(t *testing.T, state string) { pinsTMkdir(t, state, pinsTDetectedFile) },
			wantErr: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			state := filepath.Join(home, "state")
			if err := os.Mkdir(state, 0o700); err != nil {
				t.Fatal(err)
			}
			if tt.detected != nil {
				pinsTWrite(t, state, pinsTDetectedFile, *tt.detected)
			}
			if tt.catalog != "" {
				pinsTWrite(t, state, pinsTCatalogFile, tt.catalog)
			}
			if tt.setup != nil {
				tt.setup(t, state)
			}
			// A first publication runs without the watch, which would create the private staging
			// subdirectory for the writer.
			var watch *pinsTWatcher
			if tt.wantErr || tt.wantMoves != nil {
				watch = pinsTWatch(t, state, pinsTDetectedFile)
			}
			hold := pinsTHoldStaging(t, home, "state")
			before := pinsTListing(t, hold)
			var got pins.Cache
			var err error
			if !pinsTCall(t, "RefreshCatalogPins", func() { got, err = pins.RefreshCatalogPins(state) }) {
				return
			}
			if gotErr := err != nil; gotErr != tt.wantErr {
				t.Errorf("RefreshCatalogPins error = %v, want error %v", err, tt.wantErr)
			}
			if tt.wantErr {
				if watch != nil {
					pinsTCheckMoves(t, watch, new(0))
				}
				if diff := gocmp.Diff(before, pinsTListing(t, hold)); diff != "" {
					t.Errorf("a failed refresh changed the state directory (-before +after):\n%s", diff)
				}
				return
			}
			if watch != nil {
				pinsTCheckMoves(t, watch, tt.wantMoves)
			}
			if diff := gocmp.Diff(pinsTCanonCache(tt.wantCache), pinsTCanonCache(got), cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("returned cache (-want +got):\n%s", diff)
			}
			data, present := pinsTReadAt(t, hold, pinsTDetectedFile)
			switch {
			case tt.want == nil:
				if present {
					t.Errorf("RefreshCatalogPins left a record:\n%s", data)
				}
			case !present:
				t.Errorf("RefreshCatalogPins left no record")
			default:
				if diff := gocmp.Diff(*tt.want, data); diff != "" {
					t.Errorf("record after the refresh (-want +got):\n%s", diff)
				}
				if e, err := pinsTLstatAt(t, hold, pinsTDetectedFile); err == nil && e.mode.Perm() != 0o600 {
					t.Errorf("record mode = %v, want 0600", e.mode.Perm())
				}
			}
			// After a publication the writer's private staging subdirectory is optional: validated (and
			// removed) here, and left out of both trees, so that a writer may keep, create or remove it.
			// Without a publication the trees stay whole.
			if tt.want != nil && (tt.wantMoves == nil || *tt.wantMoves > 0) {
				pinsTCheckStagingDir(t, hold)
				delete(before, atomicfile.StagingDirName)
			}
			others := pinsTListing(t, hold)
			delete(others, pinsTDetectedFile)
			delete(before, pinsTDetectedFile)
			if diff := gocmp.Diff(before, others); diff != "" {
				t.Errorf("RefreshCatalogPins changed other state or left staging files (-before +after):\n%s", diff)
			}
		})
	}
}
