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

package serveshim

import (
	"bytes"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/shadow"
)

func shimTBase(t *testing.T) (base, shadowRoot, normalRoot, homeDir string) {
	t.Helper()
	resolved, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return resolved, filepath.Join(resolved, "s"), filepath.Join(resolved, "n"), filepath.Join(resolved, "h")
}

func shimTTree(t *testing.T, root string) []string {
	t.Helper()
	var entries []string
	err := filepath.WalkDir(root, func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		entries = append(entries, path)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(entries)
	return entries
}

func shimTRecover(t *testing.T, call func()) (completed bool) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("the call panicked: %v", r)
		}
	}()
	call()
	return true
}

func TestShadowResources(t *testing.T) {
	t.Run("success: declares public bind and supervisor writes without touching disk", func(t *testing.T) {
		baseDir, shadowRoot, normalRoot, homeDir := shimTBase(t)
		before := shimTTree(t, baseDir)

		var stdout, stderr bytes.Buffer
		opts := Options{
			Environment: []string{
				"MODEL_GATEWAY_STATE_DIR=" + shadowRoot,
				"CODEX_GATEWAY_PORT=21001",
				"CODEX_GATEWAY_PROXY_PORT=18765",
			},
			Home:       func() (string, error) { return homeDir, nil },
			Executable: filepath.Join(baseDir, "bin", "model-gateway"),
			Version:    "test-version",
			Stdout:     &stdout,
			Stderr:     &stderr,
		}
		var res shadow.Resources
		var err error
		if !shimTRecover(t, func() { err = ShadowResources(opts, &res) }) {
			return
		}
		if err != nil {
			t.Fatalf("ShadowResources error: %v", err)
		}
		if diff := gocmp.Diff([]string{"127.0.0.1:21001"}, res.Binds); diff != "" {
			t.Errorf("Binds mismatch (-want +got):\n%s", diff)
		}
		if len(res.Writes) == 0 {
			t.Error("Writes is empty, want supervisor and recorder destinations")
		}
		for _, w := range res.Writes {
			if w != shadowRoot && !strings.HasPrefix(w, shadowRoot+string(filepath.Separator)) {
				t.Errorf("write %q is outside shadow root %q", w, shadowRoot)
			}
		}
		soakPath := filepath.Join(shadowRoot, "logs", "soak.jsonl")
		if !slices.Contains(res.Writes, soakPath) {
			t.Errorf("Writes %q does not include %q", res.Writes, soakPath)
		}
		for _, wantName := range []string{"soak.key", "soak.order"} {
			wantPath := filepath.Join(shadowRoot, wantName)
			if !slices.Contains(res.Writes, wantPath) {
				t.Errorf("Writes %q does not include %q", res.Writes, wantPath)
			}
		}
		if diff := gocmp.Diff(before, shimTTree(t, baseDir)); diff != "" {
			t.Errorf("filesystem changed (-before +after):\n%s", diff)
		}

		// When combined with a valid worker contributor, Assemble passes cleanly.
		base := shadow.Resources{
			StateRoot:   shadowRoot,
			DefaultRoot: normalRoot,
			ProxyDial:   "127.0.0.1:18765",
			Upstreams:   []string{"api.anthropic.com:443"},
		}
		assembled, err := shadow.Assemble(
			base,
			func(r *shadow.Resources) error { return ShadowResources(opts, r) },
			func(r *shadow.Resources) error {
				r.Binds = append(r.Binds, "127.0.0.1:21002")
				return nil
			},
		)
		if err != nil {
			t.Fatalf("Assemble error: %v", err)
		}
		if diff := gocmp.Diff([]string{"127.0.0.1:21001", "127.0.0.1:21002"}, assembled.Binds); diff != "" {
			t.Errorf("assembled.Binds mismatch (-want +got):\n%s", diff)
		}
		if diff := gocmp.Diff(before, shimTTree(t, baseDir)); diff != "" {
			t.Errorf("Assemble changed filesystem (-before +after):\n%s", diff)
		}
	})

	t.Run("error: nil destination returns error", func(t *testing.T) {
		_, shadowRoot, _, homeDir := shimTBase(t)
		opts := Options{
			Environment: []string{"MODEL_GATEWAY_STATE_DIR=" + shadowRoot, "CODEX_GATEWAY_PORT=21001"},
			Home:        func() (string, error) { return homeDir, nil },
		}
		if err := ShadowResources(opts, nil); err == nil {
			t.Error("ShadowResources(opts, nil) = nil, want error")
		}
	})

	refusalTests := map[string]struct {
		env      func(shadowRoot string) []string
		wantBind string
	}{
		"error: default public port 18764 is refused": {
			env: func(shadowRoot string) []string {
				return []string{"MODEL_GATEWAY_STATE_DIR=" + shadowRoot, "CODEX_GATEWAY_PORT=18764"}
			},
			wantBind: "127.0.0.1:18764",
		},
		"error: unset public port defaults to 18764 and is refused": {
			env: func(shadowRoot string) []string {
				return []string{"MODEL_GATEWAY_STATE_DIR=" + shadowRoot}
			},
			wantBind: "127.0.0.1:18764",
		},
		"error: port 80 is refused": {
			env: func(shadowRoot string) []string {
				return []string{"MODEL_GATEWAY_STATE_DIR=" + shadowRoot, "CODEX_GATEWAY_PORT=80"}
			},
			wantBind: "127.0.0.1:80",
		},
		"error: public port equal to proxy port is refused": {
			env: func(shadowRoot string) []string {
				return []string{"MODEL_GATEWAY_STATE_DIR=" + shadowRoot, "CODEX_GATEWAY_PORT=19500", "CODEX_GATEWAY_PROXY_PORT=19500"}
			},
			wantBind: "127.0.0.1:19500",
		},
	}
	for name, tt := range refusalTests {
		t.Run(name, func(t *testing.T) {
			baseDir, shadowRoot, normalRoot, homeDir := shimTBase(t)
			before := shimTTree(t, baseDir)
			opts := Options{
				Environment: tt.env(shadowRoot),
				Home:        func() (string, error) { return homeDir, nil },
			}
			proxyDial := "127.0.0.1:18765"
			if slices.Contains(opts.Environment, "CODEX_GATEWAY_PROXY_PORT=19500") {
				proxyDial = "127.0.0.1:19500"
			}
			base := shadow.Resources{
				StateRoot:   shadowRoot,
				DefaultRoot: normalRoot,
				ProxyDial:   proxyDial,
				Upstreams:   []string{"api.anthropic.com:443"},
			}
			_, err := shadow.Assemble(
				base,
				func(r *shadow.Resources) error { return ShadowResources(opts, r) },
				func(r *shadow.Resources) error {
					r.Binds = append(r.Binds, "127.0.0.1:21002")
					return nil
				},
			)
			want := "model-gateway: shadow preflight refused: bind " + tt.wantBind + "."
			if err == nil || err.Error() != want {
				t.Errorf("Assemble error = %v, want %q", err, want)
			}
			if diff := gocmp.Diff(before, shimTTree(t, baseDir)); diff != "" {
				t.Errorf("filesystem changed (-before +after):\n%s", diff)
			}
		})
	}

	t.Run("error: invalid shim bind is outranked by invalid worker write regardless of order", func(t *testing.T) {
		baseDir, shadowRoot, normalRoot, homeDir := shimTBase(t)
		before := shimTTree(t, baseDir)
		opts := Options{
			Environment: []string{"MODEL_GATEWAY_STATE_DIR=" + shadowRoot, "CODEX_GATEWAY_PORT=18764"},
			Home:        func() (string, error) { return homeDir, nil },
		}
		badWrite := filepath.Join(normalRoot, "usage")
		base := shadow.Resources{
			StateRoot:   shadowRoot,
			DefaultRoot: normalRoot,
			ProxyDial:   "127.0.0.1:18765",
			Upstreams:   []string{"api.anthropic.com:443"},
		}
		shimPart := func(r *shadow.Resources) error { return ShadowResources(opts, r) }
		workerPart := func(r *shadow.Resources) error {
			r.Binds = append(r.Binds, "127.0.0.1:21002")
			r.Writes = append(r.Writes, badWrite)
			return nil
		}
		want := "model-gateway: shadow preflight refused: write " + badWrite + "."
		for label, parts := range map[string][]func(*shadow.Resources) error{
			"shim first":   {shimPart, workerPart},
			"worker first": {workerPart, shimPart},
		} {
			_, err := shadow.Assemble(base, parts...)
			if err == nil || err.Error() != want {
				t.Errorf("%s: Assemble error = %v, want %q", label, err, want)
			}
		}
		if diff := gocmp.Diff(before, shimTTree(t, baseDir)); diff != "" {
			t.Errorf("filesystem changed (-before +after):\n%s", diff)
		}
	})

	t.Run("error: non-numeric public port refuses without writes", func(t *testing.T) {
		baseDir, shadowRoot, normalRoot, homeDir := shimTBase(t)
		before := shimTTree(t, baseDir)
		opts := Options{
			Environment: []string{"MODEL_GATEWAY_STATE_DIR=" + shadowRoot, "CODEX_GATEWAY_PORT=notaport"},
			Home:        func() (string, error) { return homeDir, nil },
		}
		base := shadow.Resources{
			StateRoot:   shadowRoot,
			DefaultRoot: normalRoot,
			ProxyDial:   "127.0.0.1:18765",
			Upstreams:   []string{"api.anthropic.com:443"},
		}
		_, err := shadow.Assemble(
			base,
			func(r *shadow.Resources) error { return ShadowResources(opts, r) },
			func(r *shadow.Resources) error {
				r.Binds = append(r.Binds, "127.0.0.1:21002")
				return nil
			},
		)
		if err == nil {
			t.Error("Assemble error = nil, want error for non-numeric public port")
		}
		if diff := gocmp.Diff(before, shimTTree(t, baseDir)); diff != "" {
			t.Errorf("filesystem changed (-before +after):\n%s", diff)
		}
	})
}
