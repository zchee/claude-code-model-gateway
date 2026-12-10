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

//go:build process && (darwin || linux)

package cli_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli"
	"github.com/zchee/claude-model-gateway/internal/migrate"
)

func TestPublisherCommandsRefuseNodeBeforeMutation(t *testing.T) {
	tests := map[string]struct{ legacy, committed, existingState bool }{
		"success: no Node evidence reaches publication":                   {},
		"error: registered Node blocks publication before creating state": {legacy: true},
		"error: registered Node leaves existing state unchanged":          {legacy: true, existingState: true},
		"error: committed history does not clear the Node registration":   {legacy: true, committed: true, existingState: true},
	}
	for name, tt := range tests {
		for _, args := range [][]string{{"env", "--write-user"}, {"ensure"}, {"hook", "session-start"}} {
			t.Run(name+"/"+args[0], func(t *testing.T) {
				f := newConfigLinkHome(t, true)
				state := filepath.Join(f.base, "state-override")
				f.env["MODEL_GATEWAY_STATE_DIR"] = state
				f.installManifest(t)
				if tt.committed {
					f.seedJournal(t, true, false)
					// Keep the committed record and Node registration, but remove other evidence
					// seeded for historical replay so it cannot mask a registry check bypass.
					for _, name := range []string{"model-gateway.js", "update.js", "intentionally-stopped.json"} {
						if err := os.Remove(filepath.Join(f.gateway, name)); err != nil {
							t.Fatal(err)
						}
					}
				} else if tt.legacy {
					f.legacyInstall(t, true)
				}
				configLinkWrite(t, f.localSettings(), f.wiredBody(), 0o600)
				if tt.legacy {
					configLinkWrite(t, filepath.Join(f.physical, "cache", "gateway-models.json"), "{}\n", 0o600)
					configLinkWrite(t, filepath.Join(f.physical, "toolshed", "registry", "model-gateway.json"), "{\"schemaVersion\":1}\n", 0o600)
					configLinkWrite(t, filepath.Join(f.physicalGoGateway(), "bin", "model-gateway"), "stable canary\n", 0o700)
					configLinkWrite(t, filepath.Join(f.physicalGoGateway(), "pins.json"), "{}\n", 0o600)
				}
				if tt.existingState {
					configLinkWrite(t, filepath.Join(state, "pins.json"), "{\"opus\":\"state-canary\"}\n", 0o600)
				} else {
					configLinkAbsent(t, state)
				}
				// Hold the clean ensure control at its missing-proxy outcome, after launcher publication,
				// so public dispatch exercises the responsible effect without starting a service.
				before := configLinkSnapshot(t, f.base)
				p := f.process()
				executable := p.Executable
				var selections int
				p.Executable = func() (string, error) {
					selections++
					return executable()
				}
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				var out, stderr bytes.Buffer
				code := cli.RunProcessContext(ctx, append([]string{"model-gateway"}, args...), strings.NewReader(""), &out, &stderr, p)
				if tt.legacy {
					want := migrate.LegacyInstallationMessage + "\n"
					if code != 1 || out.Len() != 0 || stderr.String() != want {
						t.Errorf("exit=%d stdout=%q stderr=%q; want refusal and %q", code, out.String(), stderr.String(), want)
					}
					if selections != 0 {
						t.Errorf("executable selection reached before refusal: %d calls", selections)
					}
					if diff := gocmp.Diff(before, configLinkSnapshot(t, f.base), gocmp.AllowUnexported(configLinkTreeEntry{})); diff != "" {
						t.Errorf("legacy publication changed the fixture (-before +after):\n%s", diff)
					}
					return
				}
				if args[0] == "ensure" {
					if code != 1 || !strings.Contains(stderr.String(), "claude-code-proxy is missing") {
						t.Errorf("clean ensure exit=%d stdout=%q stderr=%q; want later missing proxy", code, out.String(), stderr.String())
					}
				} else {
					configLinkSuccess(t, code, out.String(), stderr.String())
				}
				configLinkLauncher(t, filepath.Join(f.gateway, "model-gateway.js"))
				if args[0] == "hook" {
					configLinkFile(t, filepath.Join(f.physical, "toolshed", "registry", "model-gateway.json"), 0o600)
				}
				configLinkNoServeInvocations(t, f, args[0])
			})
		}
	}
}
