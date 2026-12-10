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

//go:build darwin || linux

package cli_test

import (
	"bytes"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli"
)

const (
	shadowStateOverrideKey      = "MODEL_GATEWAY_STATE_DIR"
	shadowLegacyOverrideRefusal = "model-gateway: MODEL_GATEWAY_STATE_DIR must not name the legacy model-gateway directory.\n"
)

type shadowPathHome struct {
	home, publicConfig, physicalConfig, state string
}

func newShadowPathHome(t *testing.T) shadowPathHome {
	t.Helper()
	base := shadowTrustedFixtureBase(t)
	f := shadowPathHome{home: filepath.Join(base, "home"), physicalConfig: filepath.Join(base, "config"), state: filepath.Join(base, "state")}
	f.publicConfig = filepath.Join(f.home, ".claude")
	for _, path := range []string{f.home, f.physicalConfig, f.state, filepath.Join(f.physicalConfig, "claude-model-gateway")} {
		shadowPathMkdir(t, path)
	}
	shadowPathLink(t, f.physicalConfig, f.publicConfig)
	return f
}

func shadowPathMkdir(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0o700); err != nil {
		t.Fatal(err)
	}
}

func shadowPathLink(t *testing.T, target, link string) {
	t.Helper()
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
}

func (f shadowPathHome) process(state string, extra map[string]string) cli.Process {
	env := map[string]string{
		"MODEL_GATEWAY_SHADOW":             "1",
		shadowStateOverrideKey:             state,
		"CODEX_GATEWAY_PORT":               "21001",
		"CODEX_GATEWAY_WORKER_PORT":        "21002",
		"CODEX_GATEWAY_PROXY_PORT":         "21003",
		"CODEX_GATEWAY_ANTHROPIC_UPSTREAM": "http://127.0.0.1:21004",
		"CODEX_GATEWAY_GROK_ENDPOINT":      "http://127.0.0.1:21004/v1/responses",
		"CODEX_GATEWAY_REQUEST_LOG":        "1",
	}
	maps.Copy(env, extra)
	return cli.Process{
		Home: func() (string, error) { return f.home, nil },
		Cwd:  func() (string, error) { return f.home, nil },
		Lookup: func(key string) (string, bool) {
			v, ok := env[key]
			return v, ok
		},
		Environ: func() []string {
			entries := make([]string, 0, len(env))
			for key, value := range env {
				entries = append(entries, key+"="+value)
			}
			return entries
		},
	}
}

func shadowPathWantInventory(root string) string {
	writes := []string{
		"control-token", "soak.key", "soak.order", "logs", "logs/shim.log", "logs/lifecycle.jsonl", "logs/soak.jsonl",
		"guardian.pid", "guardian.pid.json", "shim.pid", "shim.pid.json", "process-records.lock", "worker-start.lock",
		"shim-supervisor-failure.txt", "intentionally-stopped.json", "worker-births", "worker-births/births.lock",
		"anthropic-models.json", "gateway.sock", "dispatch-routes.json", "request-body", "logs/request-routes.jsonl",
	}
	slices.Sort(writes)
	var out strings.Builder
	fmt.Fprintln(&out, "state", root)
	for _, name := range writes {
		fmt.Fprintln(&out, "write", filepath.Join(root, name))
	}
	out.WriteString("bind 127.0.0.1:21001\nbind 127.0.0.1:21002\ndial 127.0.0.1:21003\ndial 127.0.0.1:21004\n")
	fmt.Fprintln(&out, "dial unix:"+filepath.Join(root, "gateway.sock"))
	return out.String()
}

func TestShadowRejectsEitherNormalTree(t *testing.T) {
	tests := map[string]struct {
		leaf      string
		physical  bool
		resource  string
		oneLookup bool
	}{
		"success: independent root and socket":                     {},
		"success: preflight derives resources from admitted state": {oneLookup: true},
		"error: state below public legacy tree":                    {leaf: "model-gateway", resource: "state"},
		"error: state below physical legacy tree":                  {leaf: "model-gateway", physical: true, resource: "state"},
		"error: state below public Go tree":                        {leaf: "claude-model-gateway", resource: "state"},
		"error: state below physical Go tree":                      {leaf: "claude-model-gateway", physical: true, resource: "state"},
		"error: write alias into legacy tree":                      {leaf: "model-gateway", resource: "write"},
		"error: write alias into Go tree":                          {leaf: "claude-model-gateway", resource: "write"},
		"error: legacy socket alias inside independent state":      {leaf: "model-gateway", resource: "socket"},
		"error: Go socket alias inside independent state":          {leaf: "claude-model-gateway", resource: "socket"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newShadowPathHome(t)
			shadowPathMkdir(t, filepath.Join(f.physicalConfig, "model-gateway"))
			root, conflict := f.state, ""
			overrides := make(map[string]string)
			config := f.publicConfig
			if tc.physical {
				config = f.physicalConfig
			}
			normal := filepath.Join(config, tc.leaf)
			switch tc.resource {
			case "state":
				// A descendant exercises preflight's tree policy, not the exact-root override refusal.
				root = filepath.Join(normal, "candidate")
				conflict = "state " + root
			case "write":
				alias := filepath.Join(root, "normal")
				shadowPathLink(t, normal, alias)
				write := filepath.Join(alias, "dispatch-routes.json")
				overrides["CODEX_GATEWAY_DISPATCH_CACHE_PATH"] = write
				conflict = "write " + write
			case "socket":
				// Each normal socket resolves inside otherwise valid shadow state. Checking
				// write containment alone cannot refuse either of these destinations.
				for _, leaf := range []string{"model-gateway", "claude-model-gateway"} {
					shadowPathLink(t, filepath.Join(root, leaf+".sock"), filepath.Join(f.physicalConfig, leaf, "gateway.sock"))
				}
				socket := filepath.Join(root, tc.leaf+".sock")
				overrides["CODEX_GATEWAY_SOCKET_PATH"] = socket
				conflict = "write " + socket
			}
			p := f.process(root, overrides)
			lookups := 0
			if tc.oneLookup {
				legacy := filepath.Join(f.physicalConfig, "model-gateway")
				p.Environ = f.process(legacy, overrides).Environ
				lookup := p.Lookup
				p.Lookup = func(key string) (string, bool) {
					if key == shadowStateOverrideKey {
						lookups++
						if lookups > 1 {
							return legacy, true
						}
					}
					return lookup(key)
				}
			}
			before := cliShadowTree(t, filepath.Dir(f.home))
			var stdout, stderr bytes.Buffer
			code := cli.RunProcessContext(t.Context(), []string{"model-gateway", "shadow", "preflight"}, nil, &stdout, &stderr, p)
			if tc.oneLookup && lookups != 1 {
				t.Errorf("state override read %d times, want once", lookups)
			}
			if conflict != "" {
				want := "model-gateway: shadow preflight refused: " + conflict + ".\n"
				if code != 1 || stdout.Len() != 0 {
					t.Errorf("preflight exit = %d, stdout = %q; want refusal and no listing", code, stdout.String())
				}
				if diff := gocmp.Diff(want, stderr.String()); diff != "" {
					t.Errorf("stderr (-want +got):\n%s", diff)
				}
			} else {
				if code != 0 || stderr.Len() != 0 {
					t.Errorf("preflight exit = %d, stderr = %q; want success", code, stderr.String())
				}
				if diff := gocmp.Diff(shadowPathWantInventory(root), stdout.String()); diff != "" {
					t.Errorf("preflight inventory (-want +got):\n%s", diff)
				}
			}
			if diff := gocmp.Diff(before, cliShadowTree(t, filepath.Dir(f.home))); diff != "" {
				t.Errorf("tree changed (-before +after):\n%s", diff)
			}
		})
	}
}
