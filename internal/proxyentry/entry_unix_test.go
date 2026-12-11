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

//go:build unix

package proxyentry

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestInspect(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		mode    os.FileMode
		layout  string
		foreign string
		want    Kind
		reason  string
	}{
		"success: absolute target":                   {mode: 0o700, want: Accepted},
		"success: relative target":                   {mode: 0o700, layout: "relative", want: Accepted},
		"success: two hops":                          {mode: 0o700, layout: "two hops", want: Accepted},
		"success: relative target with a raw hop":    {mode: 0o700, layout: "raw hop", want: Accepted},
		"success: ordinary entry":                    {layout: "ordinary", want: NonLink},
		"success: no entry":                          {layout: "absent", want: Missing},
		"error: dangling target":                     {layout: "dangling", want: Dangling},
		"error: directory target":                    {layout: "directory", want: Refused, reason: "not a regular file"},
		"error: group writable target":               {mode: 0o720, want: Refused, reason: "writable by group or others"},
		"error: other writable target":               {mode: 0o702, want: Refused, reason: "writable by group or others"},
		"error: no execute bit":                      {mode: 0o600, want: Refused, reason: "not executable"},
		"error: foreign owner of target":             {mode: 0o700, foreign: "target", want: Refused, reason: "not owned by current user"},
		"error: foreign owner of link":               {mode: 0o700, foreign: "link", want: Refused, reason: "not owned by current user"},
		"error: target inside state via outside hop": {mode: 0o700, layout: "inside", want: Refused, reason: "symlink target is inside the gateway state directory"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			root, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			state := filepath.Join(root, "state")
			mkdir(t, filepath.Join(state, "bin"))
			logicalState := filepath.Join(root, "state-alias")
			link(t, state, logicalState)
			path := filepath.Join(logicalState, "bin", "claude-code-proxy")
			target := filepath.Join(root, "manual-proxy")
			if tt.layout == "inside" {
				target = filepath.Join(state, "manual-proxy")
			}
			if tt.mode != 0 {
				writeMode(t, target, tt.mode)
			}
			switch tt.layout {
			case "ordinary":
				// Even permissive, non-executable ordinary files are left to the callers.
				writeMode(t, path, 0o666)
			case "absent":
			case "directory":
				mkdir(t, target)
				link(t, target, path)
			case "relative":
				link(t, "../../manual-proxy", path)
			case "two hops", "inside":
				alias := filepath.Join(root, "manual-alias")
				link(t, target, alias)
				link(t, alias, path)
			case "raw hop":
				child := filepath.Join(root, "child")
				mkdir(t, child)
				link(t, child, filepath.Join(state, "bin", "hop"))
				link(t, "hop/../manual-proxy", path)
			default:
				link(t, target, path)
			}

			gateway, err := os.Open(state)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = gateway.Close() }()
			bin, err := OpenBin(gateway)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = bin.Close() }()
			foreignPath := map[string]string{"link": path, "target": target}[tt.foreign]
			for _, parent := range []*os.File{nil, bin} {
				got, err := inspect(path, logicalState, parent, func(name string, uid uint32) uint32 {
					if name == foreignPath {
						return uid ^ 1
					}
					return uid
				})
				var reason string
				if err != nil {
					reason = err.Error()
				}
				if diff := gocmp.Diff(tt.want, got.Kind); diff != "" {
					t.Fatalf("entry kind (-want +got):\n%s; reason=%q", diff, reason)
				}
				if diff := gocmp.Diff(tt.reason, reason); diff != "" {
					t.Errorf("refusal reason (-want +got):\n%s", diff)
				}
				if tt.want != Accepted {
					if got.Info != nil || got.Target != "" {
						t.Errorf("non-admitted entry reports a target: %+v", got)
					}
					continue
				}
				if diff := gocmp.Diff(target, got.Target); diff != "" {
					t.Errorf("resolved path (-want +got):\n%s", diff)
				}
				wantInfo, err := os.Lstat(target)
				if err != nil {
					t.Fatal(err)
				}
				if !os.SameFile(wantInfo, got.Info) || got.Info.Mode() != wantInfo.Mode() {
					t.Errorf("target metadata: got %v, want %v", got.Info, wantInfo)
				}
			}
		})
	}
}

func TestSameLink(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		change func(t *testing.T, path, target string)
		want   bool
	}{
		"success: unchanged observation": {want: true},
		"error: replacement link": {change: func(t *testing.T, path, target string) {
			link(t, target, path+".new")
			rename(t, path+".new", path)
		}},
		"error: replacement target": {change: func(t *testing.T, _, target string) {
			writeMode(t, target+".new", 0o700)
			rename(t, target+".new", target)
		}},
		"error: target mode changed but still executable": {change: func(t *testing.T, _, target string) {
			if err := os.Chmod(target, 0o710); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			state := filepath.Join(root, "state")
			target := filepath.Join(root, "target")
			path := filepath.Join(state, "bin", "claude-code-proxy")
			mkdir(t, filepath.Dir(path))
			writeMode(t, target, 0o700)
			link(t, target, path)
			before, err := Inspect(path, state, nil)
			if err != nil || before.Kind != Accepted {
				t.Fatalf("first observation: %+v, %v", before, err)
			}
			if tt.change != nil {
				tt.change(t, path, target)
			}
			after, err := Inspect(path, state, nil)
			if err != nil || after.Kind != Accepted {
				t.Fatalf("second observation: %+v, %v", after, err)
			}
			if diff := gocmp.Diff(tt.want, before.SameLink(after)); diff != "" {
				t.Errorf("unchanged identity (-want +got):\n%s", diff)
			}
		})
	}
}

func TestInsideStateStatError(t *testing.T) {
	tests := map[string]struct {
		parent string
	}{
		"error: missing target parent is quoted and retains its cause": {parent: "missing\nparent"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			state := filepath.Join(root, "state")
			mkdir(t, state)
			parent := filepath.Join(root, tt.parent)

			inside, err := insideState(filepath.Join(parent, "proxy"), state)

			if inside || !errors.Is(err, syscall.ENOENT) {
				t.Fatalf("containment check = (%t, %v); want false and ENOENT", inside, err)
			}
			want := fmt.Sprintf("stat %q: %v", parent, syscall.ENOENT)
			if diff := gocmp.Diff(want, err.Error()); diff != "" {
				t.Errorf("containment error (-want +got):\n%s", diff)
			}
		})
	}
}

func mkdir(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0o700); err != nil {
		t.Fatal(err)
	}
}

func link(t *testing.T, target, path string) {
	t.Helper()
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
}

func writeMode(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

func rename(t *testing.T, from, to string) {
	t.Helper()
	if err := os.Rename(from, to); err != nil {
		t.Fatal(err)
	}
}
