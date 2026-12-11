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
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/zchee/claude-model-gateway/internal/cli/version"
)

func TestServiceIngressRefusesNodeBeforeControlState(t *testing.T) {
	tests := map[string]struct {
		command string
		node    bool
		parent  bool
	}{
		"error: shim sees legacy proxy":               {command: "serve-shim", node: true},
		"error: worker sees legacy proxy":             {command: "serve-worker", node: true},
		"success: clean shim reaches control token":   {command: "serve-shim"},
		"success: clean worker reaches control token": {command: "serve-worker"},
		"success: shim with proven Go on public port": {command: "serve-shim", parent: true},
		"success: worker with proven Go parent":       {command: "serve-worker", parent: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, true)
			state := filepath.Join(f.base, "state")
			f.env["MODEL_GATEWAY_STATE_DIR"] = state
			if tc.parent {
				// The handshake confirms the same state holds the live public generation.
				child, _ := cliPhase4StartShimProc(t, f.base, state, f.env["CODEX_GATEWAY_PORT"], "", version.String())
				t.Cleanup(func() { assertLegacyProcessLive(t, child.pid, child.done) })
				if err := os.Remove(filepath.Join(state, "control-token")); err != nil {
					t.Fatal(err)
				}
			}
			// A directory cannot be read as a control token. This stops either service before
			// it can bind a port; the shim would already have created logs by this point.
			configLinkMkdir(t, filepath.Join(state, "control-token"))
			if tc.node {
				configLinkWrite(t, filepath.Join(f.gateway, "bin", "claude-code-proxy"), "old proxy\n", 0o700)
			}
			before := configLinkSnapshot(t, f.base)
			code, out, stderr := f.run(t.Context(), tc.command)
			if tc.node {
				want := legacyRefusalWithCause(legacyRuntimeCause(f, "bin/claude-code-proxy"))
				if code != 1 || out != "" || stderr != want {
					t.Errorf("%s = (%d, %q, %q); want legacy refusal before control state", tc.command, code, out, stderr)
				}
				configLinkUnchanged(t, f.base, before)
				return
			}
			if code != 1 || !strings.Contains(stderr, "could not load the local control token") {
				t.Errorf("%s = (%d, %q, %q); want deliberate control-token failure", tc.command, code, out, stderr)
			}
			if tc.command == "serve-worker" {
				configLinkAbsent(t, filepath.Join(state, "logs"))
			}
			configLinkAbsent(t, f.gateway)
			configLinkAbsent(t, f.serveInvocations())
		})
	}
}
