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
	"encoding/json/jsontext"
	"errors"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/anthropiccatalog"
	"github.com/zchee/claude-code-model-gateway/internal/anthropiccatalog/modeldata"
	"github.com/zchee/claude-code-model-gateway/internal/pins"
)

// mparTModule is the module path that the import scan prefixes to the packages it looks for.
const mparTModule = "github.com/zchee/claude-code-model-gateway"

// mparTEmpty is the compact catalog object a reader yields for a missing, malformed or unreadable
// catalog; its timestamp is zero.
const mparTEmpty = `{"data":[],"updatedAt":0}`

// errMparTOpen is the error a row injects into the open of its catalog file.
var errMparTOpen = errors.New("injected open failure")

// errMparTReopen is what a redirected open returns when the same path is opened a second time.
var errMparTReopen = errors.New("catalog path opened a second time")

// mparTOpen is the signature of the open call the shared reader makes through its seam.
type mparTOpen = func(name string, flag int, perm os.FileMode) (*os.File, error)

// mparTCall runs f and turns a panic into a failure of the calling row only.
func mparTCall[T any](t *testing.T, what string, f func() T) (got T) {
	t.Helper()
	defer func() {
		if p := recover(); p != nil {
			t.Fatalf("%s panicked: %v", what, p)
		}
	}()
	return f()
}

// mparTWrite creates name in dir with body and returns its path.
func mparTWrite(t *testing.T, dir, name string, body []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// mparTRedirectOpens replaces, for the rest of the row, the open call of the shared reader: an open of
// target returns what inject gives, and an open of any other name goes to the open call it replaced.
// It returns the number of opens of target so far.
func mparTRedirectOpens(t *testing.T, target string, inject func() (*os.File, error)) func() int {
	t.Helper()
	var others []string
	targetOpens := 0
	modeldata.MdatTReplaceOpenInput(t, func(previous mparTOpen) mparTOpen {
		return func(name string, flag int, perm os.FileMode) (*os.File, error) {
			if filepath.Clean(name) != target {
				others = append(others, name)
				return previous(name, flag, perm)
			}
			targetOpens++
			return inject()
		}
	})
	t.Cleanup(func() {
		if len(others) > 0 {
			t.Logf("other paths opened through the shared reader: %q", others)
		}
	})
	return func() int { return targetOpens }
}

// mparTImports returns, for every package imported by a non-test Go file directly in dir, the files
// that import it. Files for every build target are included; a directory without any is a failure.
func mparTImports(t *testing.T, dir string) map[string][]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	imports := map[string][]string{}
	files := 0
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		files++
		f, err := parser.ParseFile(token.NewFileSet(), filepath.Join(dir, name), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, spec := range f.Imports {
			path, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			imports[path] = append(imports[path], name)
		}
	}
	if files == 0 {
		t.Fatalf("no non-test Go files in %s", dir)
	}
	return imports
}

// TestCatalogParentImports checks direct imports only: the catalog package and the pin package each
// use the shared model data package and neither imports the other.
func TestCatalogParentImports(t *testing.T) {
	catalogDir := ".."
	pinsDir := filepath.Join("..", "..", "pins")
	tests := map[string]struct {
		dir      string
		imported string
		want     bool
	}{
		// Wrong: the catalog package still asks the pin package to parse, compare and name model IDs.
		"success: catalog does not import pins": {
			dir:      catalogDir,
			imported: mparTModule + "/internal/pins",
			want:     false,
		},
		// Wrong: the pin package reaches up into the catalog package for the reader or the ID helpers.
		"success: pins does not import catalog": {
			dir:      pinsDir,
			imported: mparTModule + "/internal/anthropiccatalog",
			want:     false,
		},
		// Wrong: the catalog package drops the pin import but keeps its own copy of the reader and of the
		// ID operations instead of using the shared ones.
		"success: catalog imports shared model data": {
			dir:      catalogDir,
			imported: mparTModule + "/internal/anthropiccatalog/modeldata",
			want:     true,
		},
		// Wrong: the pin package stops using the shared package and reads or parses on its own.
		"success: pins imports shared model data": {
			dir:      pinsDir,
			imported: mparTModule + "/internal/anthropiccatalog/modeldata",
			want:     true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			imports := mparTImports(t, tt.dir)
			files, got := imports[tt.imported]
			if got != tt.want {
				slices.Sort(files)
				t.Errorf("%s imports %s = %v, want %v (importing files: %v)", tt.dir, tt.imported, got, tt.want, files)
			}
		})
	}
}

// mparTSnapshot is the catalog package's snapshot in a form go-cmp compares byte for byte: the object
// as its exact bytes and the timestamp held beside it.
type mparTSnapshot struct {
	Object    string
	UpdatedAt float64
}

// TestCatalogParentReads decides what the catalog package hands the worker for a file it cannot use:
// the exact empty object and a separate zero timestamp, never a nil object or a stale time. It also
// decides that the worker reads through the shared opener and consumes the one handle it was given.
// A row with open replaces the open of the catalog file only, and counts those opens.
func TestCatalogParentReads(t *testing.T) {
	empty := mparTSnapshot{Object: mparTEmpty, UpdatedAt: 0}
	tests := map[string]struct {
		setup func(t *testing.T, dir string) string
		// open prepares what an open of the catalog path returns; a nil result means the row cannot
		// decide its point on this system and ends after saying so.
		open func(t *testing.T) func() (*os.File, error)
		want mparTSnapshot
	}{
		// Wrong: changes the empty bytes or reports a nonzero time for a catalog that does not exist.
		"success: missing catalog snapshot": {
			setup: func(_ *testing.T, dir string) string {
				return filepath.Join(dir, "anthropic-models.json")
			},
			want: empty,
		},
		// Wrong: forwards the unparsable bytes or a stale time instead of the empty snapshot.
		"success: malformed catalog snapshot": {
			setup: func(t *testing.T, dir string) string {
				return mparTWrite(t, dir, "anthropic-models.json", []byte(`{`))
			},
			want: empty,
		},
		// Wrong: hands the worker a nil object when the catalog path names a directory.
		"success: directory becomes empty worker snapshot": {
			setup: func(t *testing.T, dir string) string {
				path := filepath.Join(dir, "anthropic-models.json")
				if err := os.Mkdir(path, 0o700); err != nil {
					t.Fatal(err)
				}
				return path
			},
			want: empty,
		},
		// Wrong: opens the catalog without the shared opener, so the injected failure never happens and
		// the file's own time of 7 is returned; or exposes the failed read instead of the empty snapshot.
		"success: other open failure becomes empty worker snapshot": {
			setup: func(t *testing.T, dir string) string {
				return mparTWrite(t, dir, "anthropic-models.json", []byte(`{"data":[],"updatedAt":7}`))
			},
			open: func(*testing.T) func() (*os.File, error) {
				return func() (*os.File, error) { return nil, errMparTOpen }
			},
			want: empty,
		},
		// Wrong: asks the shared opener only to learn whether the open fails, then reads the path again
		// and returns the named file's time of 7 instead of the opened handle's 11; or reads the handed
		// file again by its own name instead of through the handle.
		"success: worker reads the redirected regular descriptor": {
			setup: func(t *testing.T, dir string) string {
				return mparTWrite(t, dir, "anthropic-models.json", []byte(`{"data":[],"updatedAt":7}`))
			},
			open: func(t *testing.T) func() (*os.File, error) {
				// The substitute lives in its own directory, created before the handle so that the handle is
				// reclaimed first when the row ends. It is opened before the reader runs.
				path := mparTWrite(t, t.TempDir(), "substitute.json", []byte(`{"data":[],"updatedAt":11}`))
				f, err := os.Open(path)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := f.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
						t.Errorf("close the substitute handle: %v", err)
					}
				})
				// Only the handle may still reach the substitute's content: its name is removed before the
				// handle is handed out, so a reader that opens that name again finds nothing.
				if err := os.Remove(path); err != nil {
					if runtime.GOOS == "windows" {
						t.Logf("this system cannot remove an open file (%v); whether the reader consumes the handed handle is not decided here", err)
						return nil
					}
					t.Fatal(err)
				}
				if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("substitute name still resolves after removal: %v", err)
				}
				handed := false
				return func() (*os.File, error) {
					if handed {
						return nil, errMparTReopen
					}
					handed = true
					return f, nil
				}
			},
			want: mparTSnapshot{Object: `{"data":[],"updatedAt":11}`, UpdatedAt: 11},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			path := tt.setup(t, t.TempDir())
			var targetOpens func() int
			if tt.open != nil {
				inject := tt.open(t)
				if inject == nil {
					return
				}
				targetOpens = mparTRedirectOpens(t, path, inject)
			}
			got := mparTCall(t, "anthropiccatalog.Read", func() mparTSnapshot {
				s := anthropiccatalog.Read(path)
				return mparTSnapshot{Object: string(s.Object), UpdatedAt: s.UpdatedAt}
			})
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("anthropiccatalog.Read(%q) (-want +got):\n%s", path, diff)
			}
			if targetOpens != nil {
				if n := targetOpens(); n != 1 {
					t.Errorf("opens of %q through the shared opener = %d, want 1", path, n)
				}
			}
		})
	}
}

// mparTPinResult is what the pin package's version operations return, in one comparable form.
type mparTPinResult struct {
	Version pins.Version
	Sign    float64
	OK      bool
}

// TestPinOperationCompatibility decides the first results the pin package's version operations return
// when they fail: nothing left over from a partial parse and a zero sign. Each row checks two inputs.
func TestPinOperationCompatibility(t *testing.T) {
	tests := map[string]struct {
		call func() []mparTPinResult
		want []mparTPinResult
	}{
		// Wrong: returns the fields it managed to split or build from the ID together with false. The
		// first ID fails before a version is built; the second fails only when its major does not
		// round-trip, after the fields were filled.
		"error: invalid parse has no residual version": {
			call: func() []mparTPinResult {
				var got []mparTPinResult
				for _, id := range []string{"other-opus-5", "claude-opus-05"} {
					v, ok := pins.ParseVersion(id)
					got = append(got, mparTPinResult{Version: v, OK: ok})
				}
				return got
			},
			want: []mparTPinResult{{Version: pins.Version{}, OK: false}, {Version: pins.Version{}, OK: false}},
		},
		// Wrong: returns the sign of the numeric difference together with false. The first pair has equal
		// numbers, so only the second, whose majors differ, shows a nonzero difference.
		"error: unrelated families have zero sign": {
			call: func() []mparTPinResult {
				var got []mparTPinResult
				for _, pair := range [][2]string{{"claude-opus-5", "claude-sonnet-5"}, {"claude-opus-6", "claude-sonnet-5"}} {
					sign, ok := pins.Compare(pair[0], pair[1])
					got = append(got, mparTPinResult{Sign: sign, OK: ok})
				}
				return got
			},
			want: []mparTPinResult{{Sign: float64(0), OK: false}, {Sign: float64(0), OK: false}},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got := mparTCall(t, "the pin operation", tt.call)
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("result (-want +got):\n%s", diff)
			}
		})
	}
}

// TestPreviousRowBytes decides the exact bytes of a relabelled older server row whose ID writes an
// explicit zero minor and carries the one-million-token suffix.
func TestPreviousRowBytes(t *testing.T) {
	tests := map[string]struct {
		models, server string
		current        map[string]string
		want           string
	}{
		// Wrong: reorders the row's fields, strips the suffix from the ID, or names the model as if the
		// zero minor had been omitted.
		"success: previous label retains explicit zero": {
			models:  `[]`,
			server:  `[{"value":"claude-opus-5-0[1m]"}]`,
			current: map[string]string{"opus": "claude-opus-6"},
			want:    `[{"id":"claude-opus-5-0[1m]","display_name":"Opus 5.0 (previous)"}]`,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got := mparTCall(t, "anthropiccatalog.WithPrevious", func() string {
				return string(anthropiccatalog.WithPrevious(jsontext.Value(tt.models), jsontext.Value(tt.server), tt.current))
			})
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("anthropiccatalog.WithPrevious bytes (-want +got):\n%s", diff)
			}
		})
	}
}
