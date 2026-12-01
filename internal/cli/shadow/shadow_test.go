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

//go:build darwin || linux

package shadow_test

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	clishadow "github.com/zchee/claude-code-model-gateway/internal/cli/shadow"
	policy "github.com/zchee/claude-code-model-gateway/internal/shadow"
)

type shadowTEntry struct {
	mode   fs.FileMode
	size   int64
	data   string
	target string
}

func shadowTSnapshot(t *testing.T, root string) map[string]shadowTEntry {
	t.Helper()
	tree := make(map[string]shadowTEntry)
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		e := shadowTEntry{mode: info.Mode()}
		switch {
		case info.Mode().IsRegular():
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			e.size, e.data = info.Size(), string(data)
		case info.Mode()&fs.ModeSymlink != 0:
			if e.target, err = os.Readlink(path); err != nil {
				return err
			}
		}
		tree[path] = e
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot %s: %v", root, err)
	}
	return tree
}

func shadowTRoots(t *testing.T) (base, shadowRoot, normalRoot string) {
	t.Helper()
	resolved, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s := filepath.Join(resolved, "s")
	n := filepath.Join(resolved, "n")
	for _, dir := range []string{s, n} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	return resolved, s, n
}

func TestRun(t *testing.T) {
	tests := map[string]struct {
		args       []string
		setup      func(t *testing.T, shadowRoot, normalRoot string) policy.Resources
		wantCode   int
		wantStdout func(shadowRoot string) string
		wantStderr func(normalRoot string) string
		useReport  bool
	}{
		"success: preflight prints sorted inventory without creating writes": {
			args: []string{"preflight"},
			setup: func(_ *testing.T, shadowRoot, normalRoot string) policy.Resources {
				return policy.Resources{
					StateRoot:   shadowRoot,
					DefaultRoot: normalRoot,
					ProxyDial:   "127.0.0.1:18765",
					Writes:      []string{filepath.Join(shadowRoot, "logs"), filepath.Join(shadowRoot, "logs")},
					Binds:       []string{"127.0.0.1:21001", "127.0.0.1:21002"},
					Upstreams:   []string{"api.anthropic.com:443"},
				}
			},
			wantCode: 0,
			wantStdout: func(shadowRoot string) string {
				return "state " + shadowRoot + "\n" +
					"write " + filepath.Join(shadowRoot, "logs") + "\n" +
					"bind 127.0.0.1:21001\n" +
					"bind 127.0.0.1:21002\n" +
					"dial 127.0.0.1:18765\n" +
					"dial api.anthropic.com:443\n"
			},
			wantStderr: func(string) string { return "" },
		},
		"error: preflight refuses invalid resource without creating writes": {
			args: []string{"preflight"},
			setup: func(_ *testing.T, shadowRoot, normalRoot string) policy.Resources {
				return policy.Resources{
					StateRoot:   shadowRoot,
					DefaultRoot: normalRoot,
					ProxyDial:   "127.0.0.1:18765",
					Writes:      []string{filepath.Join(shadowRoot, "logs"), filepath.Join(normalRoot, "a")},
					Binds:       []string{"127.0.0.1:80", "127.0.0.1:21002"},
					Upstreams:   []string{"api.anthropic.com:443"},
				}
			},
			wantCode:   1,
			wantStdout: func(string) string { return "" },
			wantStderr: func(normalRoot string) string {
				return "model-gateway: shadow preflight refused: write " + filepath.Join(normalRoot, "a") + ".\n"
			},
		},
		"error: report fails on empty state without creating evidence or writer files": {
			args: []string{"report"},
			setup: func(_ *testing.T, shadowRoot, _ string) policy.Resources {
				return policy.Resources{StateRoot: shadowRoot}
			},
			useReport: true,
		},
		"error: report refuses symlinked soak file without modifying it": {
			args: []string{"report"},
			setup: func(t *testing.T, shadowRoot, normalRoot string) policy.Resources {
				logsDir := filepath.Join(shadowRoot, "logs")
				if err := os.Mkdir(logsDir, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(logsDir, 0o700); err != nil {
					t.Fatal(err)
				}
				outside := filepath.Join(normalRoot, "soak.jsonl")
				if err := os.WriteFile(outside, []byte("{}\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(outside, filepath.Join(logsDir, "soak.jsonl")); err != nil {
					t.Fatal(err)
				}
				return policy.Resources{StateRoot: shadowRoot}
			},
			useReport: true,
		},
		"error: nil args refused without writes": {
			args: nil,
			setup: func(_ *testing.T, shadowRoot, normalRoot string) policy.Resources {
				return policy.Resources{StateRoot: shadowRoot, DefaultRoot: normalRoot}
			},
			wantCode:   1,
			wantStdout: func(string) string { return "" },
		},
		"error: unknown subcommand refused without writes": {
			args: []string{"status"},
			setup: func(_ *testing.T, shadowRoot, normalRoot string) policy.Resources {
				return policy.Resources{StateRoot: shadowRoot, DefaultRoot: normalRoot}
			},
			wantCode:   1,
			wantStdout: func(string) string { return "" },
		},
		"error: extra token after preflight refused without writes": {
			args: []string{"preflight", "--json"},
			setup: func(_ *testing.T, shadowRoot, normalRoot string) policy.Resources {
				return policy.Resources{StateRoot: shadowRoot, DefaultRoot: normalRoot}
			},
			wantCode:   1,
			wantStdout: func(string) string { return "" },
		},
		"error: extra token after report refused without writes": {
			args: []string{"report", "/tmp/soak.jsonl"},
			setup: func(_ *testing.T, shadowRoot, normalRoot string) policy.Resources {
				return policy.Resources{StateRoot: shadowRoot, DefaultRoot: normalRoot}
			},
			wantCode:   1,
			wantStdout: func(string) string { return "" },
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			base, shadowRoot, normalRoot := shadowTRoots(t)
			res := tt.setup(t, shadowRoot, normalRoot)
			before := shadowTSnapshot(t, base)

			var gotOut, gotErr bytes.Buffer
			gotCode := clishadow.Run(tt.args, res, &gotOut, &gotErr)

			if tt.useReport {
				var wantOut, wantErr bytes.Buffer
				wantCode := policy.ReportFile(res.StateRoot, &wantOut, &wantErr)
				if diff := gocmp.Diff(wantCode, gotCode); diff != "" {
					t.Errorf("exit code mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(wantOut.String(), gotOut.String()); diff != "" {
					t.Errorf("stdout mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(wantErr.String(), gotErr.String()); diff != "" {
					t.Errorf("stderr mismatch (-want +got):\n%s", diff)
				}
			} else {
				if tt.wantCode == 0 {
					if diff := gocmp.Diff(0, gotCode); diff != "" {
						t.Errorf("exit code mismatch (-want +got):\n%s", diff)
					}
				} else if gotCode == 0 {
					t.Errorf("exit code = 0, want nonzero")
				}
				if tt.wantStdout != nil {
					if diff := gocmp.Diff(tt.wantStdout(shadowRoot), gotOut.String()); diff != "" {
						t.Errorf("stdout mismatch (-want +got):\n%s", diff)
					}
				}
				if tt.wantStderr != nil {
					if diff := gocmp.Diff(tt.wantStderr(normalRoot), gotErr.String()); diff != "" {
						t.Errorf("stderr mismatch (-want +got):\n%s", diff)
					}
				}
			}

			after := shadowTSnapshot(t, base)
			if diff := gocmp.Diff(before, after, gocmp.AllowUnexported(shadowTEntry{})); diff != "" {
				t.Errorf("filesystem changed (-before +after):\n%s", diff)
			}
		})
	}
}
