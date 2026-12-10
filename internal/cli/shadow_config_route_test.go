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
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

func shadowTrustedFixtureBase(t *testing.T) string {
	t.Helper()
	// Linked configuration checks the ancestor modes; a shared temporary directory is not suitable.
	account, err := user.LookupId(strconv.Itoa(os.Geteuid()))
	if err != nil {
		t.Fatalf("resolve trusted fixture parent: %v", err)
	}
	if !filepath.IsAbs(account.HomeDir) || account.HomeDir == "/" {
		t.Fatalf("resolve trusted fixture parent: invalid account home %q", account.HomeDir)
	}
	root, err := os.MkdirTemp(account.HomeDir, ".gateway-shadow-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(root); err != nil {
			t.Error(err)
		}
	})
	base, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	return base
}

func TestShadowDispatchConfigurationRoute(t *testing.T) {
	const (
		direct   = "direct configuration directory"
		linked   = "trusted configuration link"
		absent   = "absent configuration directory"
		dangling = "dangling configuration link"
		unsafe   = "group-writable configuration target"
	)
	tests := map[string]struct {
		route, wantCause string
		public, unset    bool
	}{
		"success: independent override with direct configuration":                 {route: direct},
		"success: independent override with trusted link":                         {route: linked},
		"success: independent override with absent configuration":                 {route: absent},
		"error: independent override with dangling link":                          {route: dangling, wantCause: "configuration link target is missing"},
		"error: independent override with untrusted linked target":                {route: unsafe, wantCause: "configuration path is not trusted"},
		"error: public legacy spelling with dangling link":                        {route: dangling, public: true},
		"error: public legacy spelling with untrusted linked target":              {route: unsafe, public: true},
		"success: unset override bypasses admission with dangling link":           {route: dangling, unset: true},
		"success: unset override bypasses admission with untrusted linked target": {route: unsafe, unset: true},
	}
	for _, command := range []string{"report", "preflight"} {
		t.Run(command, func(t *testing.T) {
			for name, tc := range tests {
				t.Run(name, func(t *testing.T) {
					base := shadowTrustedFixtureBase(t)
					f := shadowPathHome{
						home:           filepath.Join(base, "home"),
						physicalConfig: filepath.Join(base, "config"),
						state:          filepath.Join(base, "state"),
					}
					f.publicConfig = filepath.Join(f.home, ".claude")
					shadowPathMkdir(t, f.home)
					shadowPathMkdir(t, f.state)
					switch tc.route {
					case direct:
						shadowPathMkdir(t, f.publicConfig)
					case linked, unsafe:
						shadowPathMkdir(t, f.physicalConfig)
						if tc.route == unsafe {
							if err := os.Chmod(f.physicalConfig, 0o770); err != nil {
								t.Fatal(err)
							}
						}
						shadowPathLink(t, f.physicalConfig, f.publicConfig)
					case dangling:
						shadowPathLink(t, f.physicalConfig, f.publicConfig)
					case absent:
						// Do not create an entry for the configuration directory.
					}

					state := f.state
					if tc.public {
						state = filepath.Join(f.publicConfig, "model-gateway")
					}
					p := f.process(state, nil)
					if tc.unset {
						var err error
						state, err = paths.New(nil, p.Home, p.Cwd).GatewayHome()
						if err != nil {
							t.Fatal(err)
						}
					}
					refuseAdmission := tc.public || tc.wantCause != ""
					wantEvidence := !refuseAdmission && command == "report"
					wantResources := !refuseAdmission && command == "preflight"
					lookups, opens := 0, 0
					resources := false
					lookup := p.Lookup
					// Dispatch calls these spies synchronously. They fail at the effect boundary,
					// so a refusal emitted after an effect cannot pass and no sleep is needed.
					p.Lookup = func(key string) (string, bool) {
						switch key {
						case shadowStateOverrideKey:
							lookups++
							if tc.unset {
								return "", false
							}
						case "CODEX_GATEWAY_PORT", "CODEX_GATEWAY_WORKER_PORT", "CODEX_GATEWAY_PROXY_PORT":
							if !wantResources || lookups != 1 {
								t.Fatalf("looked up resource %s before admission or during report", key)
							}
							resources = true
						}
						return lookup(key)
					}
					p.Environ = func() []string {
						t.Fatal("enumerated environment during shadow dispatch")
						return nil
					}
					p.OpenShadowEvidence = func(dir string) (*os.File, int64, error) {
						if !wantEvidence || lookups != 1 || dir != state {
							t.Fatalf("opened evidence at %q after %d state lookups; want open=%t at %q after one lookup", dir, lookups, wantEvidence, state)
						}
						opens++
						file, err := os.Open("testdata/shadow-report-pass.jsonl")
						if err != nil {
							t.Fatal(err)
						}
						t.Cleanup(func() { _ = file.Close() })
						info, err := file.Stat()
						if err != nil {
							t.Fatal(err)
						}
						return file, info.Size(), nil
					}

					wantCode, wantOut, wantErr := 0, "", ""
					switch {
					case tc.public:
						wantCode, wantErr = 1, shadowLegacyOverrideRefusal
					case tc.wantCause != "":
						wantCode = 1
					case command == "report":
						wantOut = "shadow report: PASS sessions=1 requests=3\n"
					case tc.unset:
						// The default still reaches assembly. Policy, not admission, rejects its normal-tree overlap.
						wantCode, wantErr = 1, "model-gateway: shadow preflight refused: state "+state+".\n"
					default:
						wantOut = shadowPathWantInventory(state)
					}
					before := cliShadowTree(t, base)
					var stdout, stderr bytes.Buffer
					code := cli.RunProcessContext(t.Context(), []string{"model-gateway", "shadow", command}, nil, &stdout, &stderr, p)
					if code != wantCode {
						t.Errorf("exit = %d, want %d; stderr = %q", code, wantCode, stderr.String())
					}
					if diff := gocmp.Diff(wantOut, stdout.String()); diff != "" {
						t.Errorf("stdout (-want +got):\n%s", diff)
					}
					if tc.wantCause != "" {
						if got := stderr.String(); !strings.HasPrefix(got, "model-gateway: ") || !strings.Contains(got, tc.wantCause) || strings.Contains(got, shadowLegacyOverrideRefusal) {
							t.Errorf("stderr = %q, want configuration error containing %q", got, tc.wantCause)
						}
					} else if diff := gocmp.Diff(wantErr, stderr.String()); diff != "" {
						t.Errorf("stderr (-want +got):\n%s", diff)
					}
					wantOpens := 0
					if wantEvidence {
						wantOpens = 1
					}
					if lookups != 1 || opens != wantOpens || resources != wantResources {
						t.Errorf("state lookups=%d, evidence opens=%d, resources=%t; want 1, %d, %t", lookups, opens, resources, wantOpens, wantResources)
					}
					if diff := gocmp.Diff(before, cliShadowTree(t, base)); diff != "" {
						t.Errorf("tree changed (-before +after):\n%s", diff)
					}
				})
			}
		})
	}
}
