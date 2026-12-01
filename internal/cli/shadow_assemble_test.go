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

package cli_test

import (
	"bytes"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/cli/serveworker"
	"github.com/zchee/claude-code-model-gateway/internal/shadow"
)

func cliShadowTree(t *testing.T, root string) []string {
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

func TestShadowAssembleFromCommandOptions(t *testing.T) {
	resolved, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	makeOptions := func(env map[string]string, homeDir string) (serveshim.Options, serveworker.Options) {
		var entries []string
		for k, v := range env {
			entries = append(entries, k+"="+v)
		}
		slices.Sort(entries)
		home := func() (string, error) { return homeDir, nil }
		lookup := func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		}
		return serveshim.Options{
			Environment: entries,
			Home:        home,
			Executable:  filepath.Join(resolved, "bin", "model-gateway"),
			Version:     "test-version",
		}, serveworker.Options{
			Lookup:  lookup,
			Home:    home,
			Version: "test-version",
		}
	}

	t.Run("success: serveshim and serveworker assemble cleanly with public before worker bind", func(t *testing.T) {
		caseDir := filepath.Join(resolved, "ok")
		shadowRoot := filepath.Join(caseDir, "s")
		normalRoot := filepath.Join(caseDir, "n")
		homeDir := filepath.Join(caseDir, "h")
		shimOpts, workerOpts := makeOptions(map[string]string{
			"MODEL_GATEWAY_STATE_DIR":   shadowRoot,
			"CODEX_GATEWAY_PORT":        "21001",
			"CODEX_GATEWAY_WORKER_PORT": "21002",
			"CODEX_GATEWAY_PROXY_PORT":  "18765",
		}, homeDir)

		base := shadow.Resources{
			StateRoot:   shadowRoot,
			DefaultRoot: normalRoot,
			ProxyDial:   "127.0.0.1:18765",
		}
		assembled, err := shadow.Assemble(
			base,
			func(r *shadow.Resources) error { return serveshim.ShadowResources(shimOpts, r) },
			func(r *shadow.Resources) error { return serveworker.ShadowResources(workerOpts, r) },
		)
		if err != nil {
			t.Fatalf("Assemble error: %v", err)
		}
		if diff := gocmp.Diff([]string{"127.0.0.1:21001", "127.0.0.1:21002"}, assembled.Binds); diff != "" {
			t.Errorf("Binds order mismatch (-want +got):\n%s", diff)
		}
		var stdout, stderr bytes.Buffer
		if code := shadow.Preflight(assembled, &stdout, &stderr); code != 0 || stderr.Len() != 0 {
			t.Fatalf("Preflight code=%d stderr=%q, want 0/empty", code, stderr.String())
		}
		listing := stdout.String()
		for _, wantLine := range []string{
			"state " + shadowRoot + "\n",
			"bind 127.0.0.1:21001\n",
			"bind 127.0.0.1:21002\n",
			"dial 127.0.0.1:18765\n",
			"dial api.anthropic.com:443\n",
			"dial cli-chat-proxy.grok.com:443\n",
		} {
			if !strings.Contains(listing, wantLine) {
				t.Errorf("preflight listing missing %q:\n%s", wantLine, listing)
			}
		}
		if diff := gocmp.Diff([]string{resolved}, cliShadowTree(t, resolved)); diff != "" {
			t.Errorf("filesystem changed (-before +after):\n%s", diff)
		}
	})

	t.Run("error: invalid worker write outranks invalid shim bind in both orders", func(t *testing.T) {
		caseDir := filepath.Join(resolved, "order")
		shadowRoot := filepath.Join(caseDir, "s")
		normalRoot := filepath.Join(caseDir, "n")
		homeDir := filepath.Join(caseDir, "h")
		badWrite := filepath.Join(normalRoot, "routes.jsonl")
		shimOpts, workerOpts := makeOptions(map[string]string{
			"MODEL_GATEWAY_STATE_DIR":        shadowRoot,
			"CODEX_GATEWAY_PORT":             "18764",
			"CODEX_GATEWAY_WORKER_PORT":      "21002",
			"CODEX_GATEWAY_PROXY_PORT":       "18765",
			"CODEX_GATEWAY_REQUEST_LOG_PATH": badWrite,
		}, homeDir)

		base := shadow.Resources{
			StateRoot:   shadowRoot,
			DefaultRoot: normalRoot,
			ProxyDial:   "127.0.0.1:18765",
		}
		shimPart := func(r *shadow.Resources) error { return serveshim.ShadowResources(shimOpts, r) }
		workerPart := func(r *shadow.Resources) error { return serveworker.ShadowResources(workerOpts, r) }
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
		if diff := gocmp.Diff([]string{resolved}, cliShadowTree(t, resolved)); diff != "" {
			t.Errorf("filesystem changed (-before +after):\n%s", diff)
		}
	})

	t.Run("error: duplicate public and worker port is refused", func(t *testing.T) {
		caseDir := filepath.Join(resolved, "dup")
		shadowRoot := filepath.Join(caseDir, "s")
		normalRoot := filepath.Join(caseDir, "n")
		homeDir := filepath.Join(caseDir, "h")
		shimOpts, workerOpts := makeOptions(map[string]string{
			"MODEL_GATEWAY_STATE_DIR":   shadowRoot,
			"CODEX_GATEWAY_PORT":        "21001",
			"CODEX_GATEWAY_WORKER_PORT": "21001",
			"CODEX_GATEWAY_PROXY_PORT":  "18765",
		}, homeDir)
		base := shadow.Resources{
			StateRoot:   shadowRoot,
			DefaultRoot: normalRoot,
			ProxyDial:   "127.0.0.1:18765",
		}
		_, err := shadow.Assemble(
			base,
			func(r *shadow.Resources) error { return serveshim.ShadowResources(shimOpts, r) },
			func(r *shadow.Resources) error { return serveworker.ShadowResources(workerOpts, r) },
		)
		want := "model-gateway: shadow preflight refused: bind 127.0.0.1:21001."
		if err == nil || err.Error() != want {
			t.Errorf("Assemble error = %v, want %q", err, want)
		}
		if diff := gocmp.Diff([]string{resolved}, cliShadowTree(t, resolved)); diff != "" {
			t.Errorf("filesystem changed (-before +after):\n%s", diff)
		}
	})
}
