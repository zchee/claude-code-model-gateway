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

package serveworker_test

import (
	"bytes"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveworker"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/shadow"
)

func swTBase(t *testing.T) (base, shadowRoot, normalRoot, homeDir string) {
	t.Helper()
	resolved, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return resolved, filepath.Join(resolved, "s"), filepath.Join(resolved, "n"), filepath.Join(resolved, "h")
}

func swTTree(t *testing.T, root string) []string {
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

func swTLookup(env map[string]string) config.LookupEnv {
	return func(key string) (string, bool) {
		v, ok := env[key]
		return v, ok
	}
}

func TestShadowResources(t *testing.T) {
	t.Run("success: declares worker bind, writes, UDS, and effective upstreams without Grok credentials", func(t *testing.T) {
		baseDir, shadowRoot, normalRoot, homeDir := swTBase(t)
		before := swTTree(t, baseDir)
		socketPath := filepath.Join(shadowRoot, "gateway.sock")

		var stdout, stderr bytes.Buffer
		opts := serveworker.Options{
			Lookup: swTLookup(map[string]string{
				"MODEL_GATEWAY_STATE_DIR":   shadowRoot,
				"CODEX_GATEWAY_PORT":        "21001",
				"CODEX_GATEWAY_WORKER_PORT": "21002",
				"CODEX_GATEWAY_PROXY_PORT":  "18765",
				"CODEX_GATEWAY_SOCKET_PATH": socketPath,
			}),
			Home:    func() (string, error) { return homeDir, nil },
			Version: "test-version",
			Stdout:  &stdout,
			Stderr:  &stderr,
		}
		var res shadow.Resources
		if err := serveworker.ShadowResources(opts, &res); err != nil {
			t.Fatalf("ShadowResources error: %v", err)
		}
		if diff := gocmp.Diff([]string{"127.0.0.1:21002"}, res.Binds); diff != "" {
			t.Errorf("Binds mismatch (-want +got):\n%s", diff)
		}
		if len(res.Writes) == 0 {
			t.Error("Writes is empty, want worker files and directories")
		}
		for _, w := range res.Writes {
			if w != shadowRoot && !strings.HasPrefix(w, shadowRoot+string(filepath.Separator)) {
				t.Errorf("write %q is outside shadow root %q", w, shadowRoot)
			}
		}
		if !slices.Contains(res.Writes, socketPath) {
			t.Errorf("Writes %q does not include socket path %q", res.Writes, socketPath)
		}
		if !slices.Contains(res.Dials, "unix:"+socketPath) {
			t.Errorf("Dials %q does not include %q", res.Dials, "unix:"+socketPath)
		}
		for _, wantUpstream := range []string{"api.anthropic.com:443", "cli-chat-proxy.grok.com:443"} {
			if !slices.Contains(res.Upstreams, wantUpstream) {
				t.Errorf("Upstreams %q missing effective authority %q", res.Upstreams, wantUpstream)
			}
		}
		if diff := gocmp.Diff(before, swTTree(t, baseDir)); diff != "" {
			t.Errorf("filesystem changed (-before +after):\n%s", diff)
		}

		// Validated assembly with a shim bind passes preflight cleanly.
		base := shadow.Resources{
			StateRoot:   shadowRoot,
			DefaultRoot: normalRoot,
			ProxyDial:   "127.0.0.1:18765",
		}
		_, err := shadow.Assemble(
			base,
			func(r *shadow.Resources) error {
				r.Binds = append(r.Binds, "127.0.0.1:21001")
				return nil
			},
			func(r *shadow.Resources) error { return serveworker.ShadowResources(opts, r) },
		)
		if err != nil {
			t.Fatalf("Assemble error: %v", err)
		}
	})

	t.Run("success: explicit overrides under shadow root are included", func(t *testing.T) {
		baseDir, shadowRoot, normalRoot, homeDir := swTBase(t)
		before := swTTree(t, baseDir)
		routeLog := filepath.Join(shadowRoot, "custom", "routes.jsonl")
		bodyDir := filepath.Join(shadowRoot, "custom", "body")
		dispatchCache := filepath.Join(shadowRoot, "custom", "dispatch.json")

		opts := serveworker.Options{
			Lookup: swTLookup(map[string]string{
				"MODEL_GATEWAY_STATE_DIR":           shadowRoot,
				"CODEX_GATEWAY_PORT":                "21001",
				"CODEX_GATEWAY_WORKER_PORT":         "21002",
				"CODEX_GATEWAY_PROXY_PORT":          "18765",
				"CODEX_GATEWAY_REQUEST_LOG_PATH":    routeLog,
				"MODEL_GATEWAY_REQUEST_BODY_DIR":    bodyDir,
				"CODEX_GATEWAY_DISPATCH_CACHE_PATH": dispatchCache,
			}),
			Home: func() (string, error) { return homeDir, nil },
		}
		var res shadow.Resources
		if err := serveworker.ShadowResources(opts, &res); err != nil {
			t.Fatalf("ShadowResources error: %v", err)
		}
		for _, wantPath := range []string{routeLog, bodyDir, dispatchCache} {
			if !slices.Contains(res.Writes, wantPath) {
				t.Errorf("Writes %q missing explicit override %q", res.Writes, wantPath)
			}
		}
		base := shadow.Resources{StateRoot: shadowRoot, DefaultRoot: normalRoot, ProxyDial: "127.0.0.1:18765"}
		if _, err := shadow.Assemble(
			base,
			func(r *shadow.Resources) error { r.Binds = append(r.Binds, "127.0.0.1:21001"); return nil },
			func(r *shadow.Resources) error { return serveworker.ShadowResources(opts, r) },
		); err != nil {
			t.Fatalf("Assemble error: %v", err)
		}
		if diff := gocmp.Diff(before, swTTree(t, baseDir)); diff != "" {
			t.Errorf("filesystem changed (-before +after):\n%s", diff)
		}
	})

	t.Run("success: upstream URL userinfo, path, and query are stripped to canonical authority", func(t *testing.T) {
		_, shadowRoot, normalRoot, homeDir := swTBase(t)
		const secret = "secret-userinfo-token"
		opts := serveworker.Options{
			Lookup: swTLookup(map[string]string{
				"MODEL_GATEWAY_STATE_DIR":          shadowRoot,
				"CODEX_GATEWAY_PORT":               "21001",
				"CODEX_GATEWAY_WORKER_PORT":        "21002",
				"CODEX_GATEWAY_PROXY_PORT":         "18765",
				"CODEX_GATEWAY_ANTHROPIC_UPSTREAM": "https://user:" + secret + "@Anthropic.Example:8443/v1/messages?key=val",
			}),
			Home: func() (string, error) { return homeDir, nil },
		}
		base := shadow.Resources{StateRoot: shadowRoot, DefaultRoot: normalRoot, ProxyDial: "127.0.0.1:18765"}
		assembled, err := shadow.Assemble(
			base,
			func(r *shadow.Resources) error { r.Binds = append(r.Binds, "127.0.0.1:21001"); return nil },
			func(r *shadow.Resources) error { return serveworker.ShadowResources(opts, r) },
		)
		if err != nil {
			t.Fatalf("Assemble error: %v", err)
		}
		var out, errOut bytes.Buffer
		if code := shadow.Preflight(assembled, &out, &errOut); code != 0 {
			t.Fatalf("Preflight code = %d, stderr = %q", code, errOut.String())
		}
		listing := out.String()
		if !strings.Contains(listing, "dial anthropic.example:8443\n") {
			t.Errorf("listing missing canonical authority:\n%s", listing)
		}
		if strings.Contains(listing, secret) || strings.Contains(listing, "/v1/messages") || strings.Contains(listing, "key=val") {
			t.Errorf("listing leaked URL userinfo, path, or query:\n%s", listing)
		}
	})

	t.Run("error: nil destination returns error", func(t *testing.T) {
		_, shadowRoot, _, homeDir := swTBase(t)
		opts := serveworker.Options{
			Lookup: swTLookup(map[string]string{"MODEL_GATEWAY_STATE_DIR": shadowRoot, "CODEX_GATEWAY_WORKER_PORT": "21002"}),
			Home:   func() (string, error) { return homeDir, nil },
		}
		if err := serveworker.ShadowResources(opts, nil); err == nil {
			t.Error("ShadowResources(opts, nil) = nil, want error")
		}
	})

	refusalTests := map[string]struct {
		env     func(shadowRoot, normalRoot string) map[string]string
		wantErr func(normalRoot string) string
	}{
		"error: unset worker port is refused": {
			env: func(shadowRoot, _ string) map[string]string {
				return map[string]string{"MODEL_GATEWAY_STATE_DIR": shadowRoot, "CODEX_GATEWAY_PORT": "21001"}
			},
		},
		"error: explicit zero worker port is refused": {
			env: func(shadowRoot, _ string) map[string]string {
				return map[string]string{"MODEL_GATEWAY_STATE_DIR": shadowRoot, "CODEX_GATEWAY_PORT": "21001", "CODEX_GATEWAY_WORKER_PORT": "0"}
			},
		},
		"error: unsafe request log override outside shadow root is refused": {
			env: func(shadowRoot, normalRoot string) map[string]string {
				return map[string]string{
					"MODEL_GATEWAY_STATE_DIR":        shadowRoot,
					"CODEX_GATEWAY_PORT":             "21001",
					"CODEX_GATEWAY_WORKER_PORT":      "21002",
					"CODEX_GATEWAY_REQUEST_LOG_PATH": filepath.Join(normalRoot, "routes.jsonl"),
				}
			},
			wantErr: func(normalRoot string) string {
				return "model-gateway: shadow preflight refused: write " + filepath.Join(normalRoot, "routes.jsonl") + "."
			},
		},
		"error: unsafe socket path override outside shadow root is refused": {
			env: func(shadowRoot, normalRoot string) map[string]string {
				return map[string]string{
					"MODEL_GATEWAY_STATE_DIR":   shadowRoot,
					"CODEX_GATEWAY_PORT":        "21001",
					"CODEX_GATEWAY_WORKER_PORT": "21002",
					"CODEX_GATEWAY_SOCKET_PATH": filepath.Join(normalRoot, "gateway.sock"),
				}
			},
			wantErr: func(normalRoot string) string {
				return "model-gateway: shadow preflight refused: write " + filepath.Join(normalRoot, "gateway.sock") + "."
			},
		},
		"error: explicit LM Studio enable on default 127.0.0.1:1234 is refused": {
			env: func(shadowRoot, _ string) map[string]string {
				return map[string]string{
					"MODEL_GATEWAY_STATE_DIR":   shadowRoot,
					"CODEX_GATEWAY_PORT":        "21001",
					"CODEX_GATEWAY_WORKER_PORT": "21002",
					"CCP_LMSTUDIO_ENABLED":      "1",
				}
			},
			wantErr: func(string) string {
				return "model-gateway: shadow preflight refused: dial 127.0.0.1:1234."
			},
		},
	}

	for name, tt := range refusalTests {
		t.Run(name, func(t *testing.T) {
			baseDir, shadowRoot, normalRoot, homeDir := swTBase(t)
			before := swTTree(t, baseDir)
			opts := serveworker.Options{
				Lookup: swTLookup(tt.env(shadowRoot, normalRoot)),
				Home:   func() (string, error) { return homeDir, nil },
			}
			base := shadow.Resources{StateRoot: shadowRoot, DefaultRoot: normalRoot, ProxyDial: "127.0.0.1:18765"}
			_, err := shadow.Assemble(
				base,
				func(r *shadow.Resources) error { r.Binds = append(r.Binds, "127.0.0.1:21001"); return nil },
				func(r *shadow.Resources) error { return serveworker.ShadowResources(opts, r) },
			)
			if err == nil {
				t.Fatal("Assemble error = nil, want refusal")
			}
			if tt.wantErr != nil {
				if diff := gocmp.Diff(tt.wantErr(normalRoot), err.Error()); diff != "" {
					t.Errorf("Assemble error mismatch (-want +got):\n%s", diff)
				}
			}
			if diff := gocmp.Diff(before, swTTree(t, baseDir)); diff != "" {
				t.Errorf("filesystem changed (-before +after):\n%s", diff)
			}
		})
	}
}
