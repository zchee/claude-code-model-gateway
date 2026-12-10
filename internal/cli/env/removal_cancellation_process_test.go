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

//go:build process && unix

package env_test

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/env"
	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

// envCancelTSocketKey is consulted when the removal decides whether the project's socket setting is the gateway's,
// which happens inside the edit of the settings file, before its replacement.
const envCancelTSocketKey = "CODEX_GATEWAY_SOCKET_PATH"

func TestEnvRemovalObservesCancellation(t *testing.T) {
	tests := map[string]struct {
		file func(f *envCLITFixture) string
	}{
		"error: cancellation inside the local settings edit leaves no write": {
			file: func(f *envCLITFixture) string { return f.localSettings },
		},
		"error: cancellation inside the shared settings edit leaves no write": {
			file: func(f *envCLITFixture) string { return f.sharedSettings },
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := envCLITNewFixture(t)
			port := strconv.Itoa(gatewaytest.ReservePort(t, os.TempDir()))
			settings := fmt.Sprintf(`{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:%s","ANTHROPIC_UNIX_SOCKET":%q,"UNRELATED":"keep-me"}}`+"\n", port, filepath.Join(f.gatewayHome, "gateway.sock"))
			target := tc.file(f)
			f.writeFile(t, target, settings, 0o600)
			registry := `{"projects":[` + strconv.Quote(f.proj) + `]}` + "\n"
			f.writeFile(t, f.registry, registry, 0o600)

			envMap := map[string]string{
				"HOME":                         f.home,
				"CLAUDE_CONFIG_DIR":            filepath.Join(f.home, ".claude"),
				"CLAUDE_CODE_PLUGIN_CACHE_DIR": filepath.Join(f.root, "plugin-cache"),
				"CODEX_GATEWAY_CLAUDE_BIN":     filepath.Join(f.root, "bin", "missing-claude"),
				"CODEX_GATEWAY_HOSTS_FILE":     f.hosts,
				"CODEX_GATEWAY_PORT":           port,
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var atCancel map[string]envCLITEntry
			reached := 0
			lookup := func(key string) (string, bool) {
				if key == envCancelTSocketKey {
					reached++
					if reached == 1 {
						// Everything written before this point is legitimate; nothing may be written after it.
						atCancel = f.tree(t)
						cancel()
					}
				}
				v, ok := envMap[key]
				return v, ok
			}
			cwd := func() (string, error) { return f.proj, nil }
			var stdout, stderr bytes.Buffer
			call := cmdctx.Call{
				Paths:   paths.New(lookup, func() (string, error) { return f.home, nil }, cwd),
				Lookup:  lookup,
				Version: func() string { return "1.2.3" },
				Stdin:   strings.NewReader(""),
				Environ: func() []string {
					entries := make([]string, 0, len(envMap))
					for _, key := range slices.Sorted(maps.Keys(envMap)) {
						entries = append(entries, key+"="+envMap[key])
					}
					return entries
				},
				Executable: func() (string, error) { return filepath.Join(f.root, "bin", "model-gateway"), nil },
				Cwd:        cwd,
				ReadInput:  func(context.Context) ([]byte, error) { return nil, nil },
				Streams:    argscan.Scan(nil).Streams(&stdout, &stderr),
			}

			code := env.Run(ctx, call, map[string]bool{"--remove": true})
			if reached == 0 {
				t.Fatalf("the removal never consulted %s, so the cancellation point was not reached; exit %d, stdout %q, stderr %q", envCancelTSocketKey, code, &stdout, &stderr)
			}
			if diff := gocmp.Diff(settings, string(f.readBytes(t, target))); diff != "" {
				t.Errorf("settings changed after cancellation (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(registry, string(f.readBytes(t, f.registry))); diff != "" {
				t.Errorf("registry changed after cancellation (-want +got):\n%s", diff)
			}
			after := f.tree(t)
			for path, entry := range after {
				was, ok := atCancel[path]
				if !ok {
					t.Errorf("%s was created after cancellation", path)
				} else if diff := gocmp.Diff(was, entry); diff != "" {
					t.Errorf("%s changed after cancellation (-at cancel +after):\n%s", path, diff)
				}
			}
			if code != 1 || !strings.Contains(stderr.String(), context.Canceled.Error()) {
				t.Errorf("env --remove = exit %d, stderr %q; want exit 1 reporting %q", code, &stderr, context.Canceled)
			}
			if strings.Contains(stdout.String(), "removed from ") {
				t.Errorf("stdout reports a removal after cancellation: %q", &stdout)
			}
		})
	}
}
