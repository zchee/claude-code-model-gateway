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

package env_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/pins"
	"github.com/zchee/claude-model-gateway/internal/wiring"
)

const (
	envCLITBothWritesMsg    = "model-gateway: env accepts either --write-project or --write-user, not both\n"
	envCLITReconcileOnlyMsg = "model-gateway: env --reconcile only applies to --write-user\n"
)

func envCLITExpectedPrint(port, opus, sonnet, fable, desc string) string {
	return `add this to the "env" block of this project's .claude/settings.local.json:
{
  "env": {
    "ANTHROPIC_BASE_URL": "http://127.0.0.1:` + port + `",
    "CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY": "1",
    "CLAUDE_CODE_DISABLE_NONSTREAMING_FALLBACK": "1",
    "ENABLE_TOOL_SEARCH": "true",
    "CLAUDE_CODE_MAX_OUTPUT_TOKENS": "64000",
    "ANTHROPIC_DEFAULT_OPUS_MODEL": "` + opus + `",
    "ANTHROPIC_DEFAULT_SONNET_MODEL": "` + sonnet + `",
    "ANTHROPIC_DEFAULT_FABLE_MODEL": "` + fable + `",
    "ANTHROPIC_CUSTOM_MODEL_OPTION": "` + fable + `",
    "ANTHROPIC_CUSTOM_MODEL_OPTION_NAME": "Fable",
    "ANTHROPIC_CUSTOM_MODEL_OPTION_DESCRIPTION": "` + desc + `"
  }
}

or use /model-gateway:model-gateway to run its env --write-project command

Project wiring is the default: this local block keeps this project and its executor worktrees routed after restart.
Use env --write-user only when you deliberately want the same fallback URL in every project.
`
}

func envCLITVerifyBlockOrder(t *testing.T, gatewayHome string, extraEnv map[string]string, printed string) {
	t.Helper()
	lookup := func(k string) (string, bool) {
		v, ok := extraEnv[k]
		return v, ok
	}
	in, err := pins.ReadInputs(gatewayHome)
	if err != nil {
		t.Fatal(err)
	}
	pinEntries := in.PinEnv()
	wiringPins := make([]wiring.Entry, len(pinEntries))
	for i, e := range pinEntries {
		wiringPins[i] = wiring.Entry{Key: e.Key, Value: e.Value}
	}
	store := wiring.Store{
		Paths:  paths.New(lookup, nil, nil),
		Lookup: lookup,
		Pins:   wiring.Pins{Current: wiringPins},
	}
	block := store.EnvBlock("default")
	var b strings.Builder
	for i, e := range block {
		if i > 0 {
			b.WriteString(",\n")
		}
		b.WriteString(`    "` + e.Key + `": "` + e.Value + `"`)
	}
	if !strings.Contains(printed, b.String()) {
		t.Errorf("printed env JSON block did not preserve EnvBlock(\"default\") slice order:\nwant substring:\n%s\ngot:\n%s", b.String(), printed)
	}
}

func TestEnvUsageAndPrint(t *testing.T) {
	defaultPrint := envCLITExpectedPrint(
		"18764",
		"claude-opus-5-5[1m]",
		"claude-sonnet-5-5[1m]",
		"claude-fable-5-1[1m]",
		"Fable 5.1 · current Fable, through the gateway",
	)
	customPrint := envCLITExpectedPrint(
		"19876",
		"claude-opus-6-0",
		"claude-sonnet-5-5[1m]",
		"claude-fable-5-2",
		"Fable 5.2 · current Fable, through the gateway",
	)

	tests := map[string]struct {
		extraEnv  map[string]string
		pinsJSON  string
		legacy    bool
		args      []string
		flags     map[string]bool
		nilFacts  bool
		want      envCLITOutcome
		checkNoRC bool
	}{
		"error: --mode is rejected with usage and status 2 without executable or cwd facts": {
			flags:    map[string]bool{"--mode": true},
			nilFacts: true,
			want:     envCLITOutcome{Code: 2, Stderr: "model-gateway: env --mode was removed. Use env --write-project for this project, env --write-user for a shared fallback, or env --remove to unwire this project.\n"},
		},
		"error: --show-mode is rejected with usage and status 2": {
			flags: map[string]bool{"--show-mode": true},
			want:  envCLITOutcome{Code: 2, Stderr: "model-gateway: env --show-mode was removed. Use env --write-project for this project, env --write-user for a shared fallback, or env --remove to unwire this project.\n"},
		},
		"error: --mode precedes --show-mode and pair validation": {
			flags: map[string]bool{"--mode": true, "--show-mode": true, "--write-project": true, "--write-user": true},
			want:  envCLITOutcome{Code: 2, Stderr: "model-gateway: env --mode was removed. Use env --write-project for this project, env --write-user for a shared fallback, or env --remove to unwire this project.\n"},
		},
		"error: --show-mode precedes pair validation": {
			flags: map[string]bool{"--show-mode": true, "--reconcile": true},
			want:  envCLITOutcome{Code: 2, Stderr: "model-gateway: env --show-mode was removed. Use env --write-project for this project, env --write-user for a shared fallback, or env --remove to unwire this project.\n"},
		},
		"error: --write-project and --write-user together are rejected": {
			flags: map[string]bool{"--write-project": true, "--write-user": true},
			want:  envCLITOutcome{Code: 2, Stderr: envCLITBothWritesMsg},
		},
		"error: --reconcile alone is rejected even on a legacy home": {
			legacy: true,
			flags:  map[string]bool{"--reconcile": true},
			want:   envCLITOutcome{Code: 2, Stderr: envCLITReconcileOnlyMsg},
		},
		"error: --reconcile with --write-project is rejected": {
			flags: map[string]bool{"--reconcile": true, "--write-project": true},
			want:  envCLITOutcome{Code: 2, Stderr: envCLITReconcileOnlyMsg},
		},
		"success: --remove with --write-user selects user removal without failing syntax": {
			flags: map[string]bool{"--remove": true, "--write-user": true},
			want:  envCLITOutcome{Code: 0},
		},
		"success: --remove with --reconcile lets removal win over reconciliation": {
			flags: map[string]bool{"--remove": true, "--reconcile": true},
			want:  envCLITOutcome{Code: 0},
		},
		"success: no mutation prints exact env block and guidance on stdout without RC advice": {
			legacy:    true,
			want:      envCLITOutcome{Code: 0, Stdout: defaultPrint},
			checkNoRC: true,
		},
		"success: no mutation honors configured port and state pins in EnvBlock slice order": {
			extraEnv:  map[string]string{"CODEX_GATEWAY_PORT": "19876"},
			pinsJSON:  `{"opus":"claude-opus-6-0","fable":"claude-fable-5-2"}` + "\n",
			want:      envCLITOutcome{Code: 0, Stdout: customPrint},
			checkNoRC: true,
		},
		"success: --json routes the entire print including the JSON example to stderr": {
			args:      []string{"--json"},
			want:      envCLITOutcome{Code: 0, Stderr: defaultPrint},
			checkNoRC: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			base := envCLITTempBase(t)
			home := filepath.Join(base, "home")
			if err := os.MkdirAll(home, 0o700); err != nil {
				t.Fatal(err)
			}
			gatewayHome := filepath.Join(home, ".claude", "claude-model-gateway")
			legacyHome := filepath.Join(home, ".claude", "model-gateway")
			if tt.pinsJSON != "" {
				if err := os.MkdirAll(gatewayHome, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(gatewayHome, "pins.json"), []byte(tt.pinsJSON), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if tt.legacy {
				regDir := filepath.Join(base, "plugin-cache")
				if err := os.MkdirAll(regDir, 0o700); err != nil {
					t.Fatal(err)
				}
				reg := `{"plugins":{"model-gateway@eigenwise-toolshed":[{"version":"0.52.0","scope":"user","installPath":"/installs/0.52.0"}]}}`
				if err := os.WriteFile(filepath.Join(regDir, "installed_plugins.json"), []byte(reg), 0o600); err != nil {
					t.Fatal(err)
				}
			}

			got := envCLITRun(t, base, tt.extraEnv, tt.args, tt.flags, tt.nilFacts)
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("Run() outcome (-want +got):\n%s", diff)
			}
			if tt.checkNoRC {
				combined := got.Stdout + got.Stderr
				if strings.Contains(combined, "compat") || strings.Contains(combined, "remote-control") {
					t.Errorf("env print unexpectedly mentioned compatibility/remote-control advice:\n%s", combined)
				}
				envCLITVerifyBlockOrder(t, gatewayHome, tt.extraEnv, combined)
			}
			if _, err := os.Stat(filepath.Join(home, ".claude", "settings.json")); err == nil {
				t.Errorf("unexpectedly created user settings.json")
			}
			if _, err := os.Stat(filepath.Join(base, "proj")); err == nil {
				t.Errorf("unexpectedly created project directory")
			}
			for _, root := range []string{legacyHome, gatewayHome} {
				for _, name := range []string{"model-gateway.js", "wiring.json"} {
					path := filepath.Join(root, name)
					if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
						t.Errorf("lstat %s: %v, want fs.ErrNotExist", path, err)
					}
				}
			}
		})
	}
}
