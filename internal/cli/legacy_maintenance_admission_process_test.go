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
)

func TestMaintenanceChecksResidueBeforeInitializingDefaultState(t *testing.T) {
	tests := map[string]struct {
		command string
		legacy  bool
	}{
		"error: public setup sees only one legacy record":  {command: "setup", legacy: true},
		"success: public setup reaches pre-fetch trap":     {command: "setup"},
		"error: offline setup sees only one legacy record": {command: "offline setup", legacy: true},
		"success: offline setup stages and starts":         {command: "offline setup"},
		"error: wired ensure sees only one legacy record":  {command: "ensure", legacy: true},
		"success: wired ensure reaches publication":        {command: "ensure"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, true)
			delete(f.env, "MODEL_GATEWAY_STATE_DIR")
			configLinkWrite(t, f.localSettings(), f.wiredBody(), 0o600)
			state := filepath.Join(f.physical, "claude-model-gateway")
			if tc.legacy {
				configLinkWrite(t, filepath.Join(f.gateway, "guardian.pid.json"), "{incomplete\n", 0o600)
			}
			configLinkAbsent(t, state)
			before := configLinkSnapshot(t, f.base)
			var code, executableCalls, stages int
			var out, stderr string
			var started bool
			switch tc.command {
			case "setup":
				code, out, stderr, executableCalls = runSetupBeforeFetch(t, f)
			case "offline setup":
				// StageProxy writes only the version-reporting fake proxy. Start is an
				// injected effect; neither the release client nor a gateway ever runs.
				code, out, stderr = configLinkSetup(t, f, false, func(string) { stages++ }, &started)
			case "ensure":
				code, out, stderr = f.run(t.Context(), "ensure")
			}
			launcher := filepath.Join(f.gateway, "model-gateway.js")
			if tc.legacy {
				want := legacyRefusalWithCause(legacyRuntimeCause(f, "guardian.pid.json"))
				if code != 1 || stderr != want || executableCalls != 0 || stages != 0 || started {
					t.Errorf("%s = (%d, %q, %q); executable=%d stage=%d start=%t; want only legacy refusal", tc.command, code, out, stderr, executableCalls, stages, started)
				}
				configLinkAbsent(t, state)
				configLinkAbsent(t, launcher)
				configLinkUnchanged(t, f.base, before)
				return
			}
			switch tc.command {
			case "setup":
				if code != 1 || executableCalls != 1 || !strings.Contains(stderr, "fixture stopped setup before fetching a release") {
					t.Errorf("setup = (%d, %q, %q); executable=%d; want the pre-fetch trap", code, out, stderr, executableCalls)
				}
				configLinkAbsent(t, launcher)
			case "offline setup":
				if code != 0 || stages != 1 || !started {
					t.Errorf("offline setup = (%d, %q, %q); stage=%d start=%t; want one stage and start", code, out, stderr, stages, started)
				}
			case "ensure":
				// Publication is the first semantic maintenance write; requiring the actual
				// new image avoids counting a temporary lock's directory mtime as progress.
				if body := configLinkFile(t, launcher, 0o600); !strings.Contains(body, "const args = process.argv.slice(2);") {
					t.Errorf("maintenance did not publish a command launcher: %q", body)
				}
				if code != 1 || !strings.Contains(stderr, "claude-code-proxy is missing") {
					t.Errorf("wired ensure = (%d, %q, %q); want publication then missing proxy", code, out, stderr)
				}
				if info, err := os.Stat(state); err != nil || !info.IsDir() {
					t.Errorf("default Go state = %v, %v; want initialized directory", info, err)
				}
			}
			configLinkAbsent(t, f.serveInvocations())
		})
	}
}
