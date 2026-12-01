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

//go:build process && (linux || darwin)

package doctor_test

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func docCliTExecHooksJSON(baseURL, gatewayHome string) string {
	bin := filepath.Join(gatewayHome, "bin", "model-gateway")
	return fmt.Sprintf(`{"env":{"ANTHROPIC_BASE_URL":%q},"hooks":{"SessionStart":[{"matcher":"startup|resume","hooks":[{"type":"command","command":%q,"args":["readiness-gate"],"timeout":35}]}],"UserPromptSubmit":[{"hooks":[{"type":"command","command":%q,"args":["readiness-gate"],"timeout":35}]}]}}`+"\n", baseURL, bin, bin)
}

func docCliTLegacyHooksJSON(baseURL, gatewayHome string) string {
	cmd := `node "` + filepath.Join(gatewayHome, "model-gateway.js") + `" readiness-gate`
	return fmt.Sprintf(`{"env":{"ANTHROPIC_BASE_URL":%q},"hooks":{"SessionStart":[{"matcher":"startup|resume","hooks":[{"type":"command","command":%q,"timeout":35}]}],"UserPromptSubmit":[{"hooks":[{"type":"command","command":%q,"timeout":35}]}]}}`+"\n", baseURL, cmd, cmd)
}

func docCliTHookOnlyExec(gatewayHome string) string {
	bin := filepath.Join(gatewayHome, "bin", "model-gateway")
	return fmt.Sprintf(`{"hooks":{"SessionStart":[{"hooks":[{"type":"command","command":%q,"args":["readiness-gate"]}]}]}}`+"\n", bin)
}

func docCliTHookOnlyLegacy(gatewayHome string) string {
	cmd := `node "` + filepath.Join(gatewayHome, "model-gateway.js") + `" readiness-gate`
	return fmt.Sprintf(`{"hooks":{"UserPromptSubmit":[{"hooks":[{"type":"command","command":%q}]}]}}`+"\n", cmd)
}

// TestDoctorBuildAndHookForm checks build/state metadata lines, state override separation from
// install root, readiness hook form classification across local/shared/user settings (excluding
// plugin registries and unknown commands), the Claude 2.1.139 warning threshold with and without
// --json, and zero credential leaks.
func TestDoctorBuildAndHookForm(t *testing.T) {
	const (
		secretGrok     = "xai-hook-secret-sentinel"
		secretOpenCode = "oc-hook-secret-sentinel"
		secretLMStudio = "lm-hook-secret-sentinel"
	)

	tests := map[string]struct {
		opts         docCliTOptions
		setup        func(t *testing.T, f *docCliTFixture)
		wantHookForm string
		wantStateTag string
		wantOldWarn  bool
		forbidAll    []string
	}{
		"success: default state dir, exec hook form, and Claude 2.1.332 omits warning": {
			opts: docCliTOptions{claudeVersion: "2.1.332 (Claude Code)"},
			setup: func(t *testing.T, f *docCliTFixture) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTExecHooksJSON(f.defaultURL(), f.gatewayHome), 0o600)
			},
			wantHookForm: "exec",
			wantStateTag: "default",
		},
		"success: state override does not move install root for exec hook recognition": {
			opts: docCliTOptions{stateDirOverride: true, claudeVersion: "2.1.139 (Claude Code)"},
			setup: func(t *testing.T, f *docCliTFixture) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTExecHooksJSON(f.defaultURL(), f.gatewayHome), 0o600)
			},
			wantHookForm: "exec",
			wantStateTag: "override",
		},
		"success: hook pointing only at state override dir is ignored as unknown command": {
			opts: docCliTOptions{stateDirOverride: true, claudeVersion: "2.1.139 (Claude Code)"},
			setup: func(t *testing.T, f *docCliTFixture) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTExecHooksJSON(f.defaultURL(), f.stateDir), 0o600)
			},
			wantHookForm: "absent",
			wantStateTag: "override",
		},
		"success: legacy shell hook in shared settings reports legacy shell": {
			opts: docCliTOptions{claudeVersion: "2.1.139 (Claude Code)"},
			setup: func(t *testing.T, f *docCliTFixture) {
				docCliTWriteFile(t, f.sharedSettingsPath(), docCliTLegacyHooksJSON(f.defaultURL(), f.gatewayHome), 0o600)
			},
			wantHookForm: "legacy shell",
			wantStateTag: "default",
		},
		"success: exec in local and legacy shell in user settings reports mixed": {
			opts: docCliTOptions{claudeVersion: "2.1.139 (Claude Code)"},
			setup: func(t *testing.T, f *docCliTFixture) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				docCliTWriteFile(t, f.sharedSettingsPath(), docCliTHookOnlyExec(f.gatewayHome), 0o600)
				docCliTWriteFile(t, f.userSettingsPath(), docCliTHookOnlyLegacy(f.gatewayHome), 0o600)
			},
			wantHookForm: "mixed",
			wantStateTag: "default",
		},
		"success: plugin registry hooks and unknown commands do not count as installed readiness hooks": {
			opts: docCliTOptions{claudeVersion: "2.1.139 (Claude Code)"},
			setup: func(t *testing.T, f *docCliTFixture) {
				docCliTWriteFile(t, f.localSettingsPath(), fmt.Sprintf(`{"env":{"ANTHROPIC_BASE_URL":%q},"hooks":{"SessionStart":[{"hooks":[{"type":"command","command":"echo personal"}]}]}}`+"\n", f.defaultURL()), 0o600)
				docCliTWriteFile(t, filepath.Join(f.home, ".claude", "plugins", "installed_plugins.json"), docCliTHookOnlyExec(f.gatewayHome), 0o600)
			},
			wantHookForm: "absent",
			wantStateTag: "default",
		},
		"success: Claude below 2.1.139 emits warning to stderr after hook form without failing": {
			opts: docCliTOptions{claudeVersion: "2.1.138 (Claude Code)"},
			setup: func(t *testing.T, f *docCliTFixture) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTExecHooksJSON(f.defaultURL(), f.gatewayHome), 0o600)
			},
			wantHookForm: "exec",
			wantStateTag: "default",
			wantOldWarn:  true,
		},
		"success: Claude below 2.1.139 with --json routes report and warning to stderr in order and leaves stdout empty": {
			opts: docCliTOptions{claudeVersion: "2.1.138 (Claude Code)", jsonMode: true},
			setup: func(t *testing.T, f *docCliTFixture) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTExecHooksJSON(f.defaultURL(), f.gatewayHome), 0o600)
			},
			wantHookForm: "exec",
			wantStateTag: "default",
			wantOldWarn:  true,
		},
		"success: Claude at 2.1.139 with --json omits warning and routes plain text to stderr": {
			opts: docCliTOptions{claudeVersion: "2.1.139 (Claude Code)", jsonMode: true},
			setup: func(t *testing.T, f *docCliTFixture) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTExecHooksJSON(f.defaultURL(), f.gatewayHome), 0o600)
			},
			wantHookForm: "exec",
			wantStateTag: "default",
		},
		"success: unknown or missing Claude version omits exec-form warning": {
			opts: docCliTOptions{claudeVersion: "custom-dev-build"},
			setup: func(t *testing.T, f *docCliTFixture) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTExecHooksJSON(f.defaultURL(), f.gatewayHome), 0o600)
			},
			wantHookForm: "exec",
			wantStateTag: "default",
		},
		"success: missing Claude binary omits exec-form warning": {
			opts: docCliTOptions{missingClaudeBin: true},
			setup: func(t *testing.T, f *docCliTFixture) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTExecHooksJSON(f.defaultURL(), f.gatewayHome), 0o600)
			},
			wantHookForm: "exec",
			wantStateTag: "default",
		},
		"success: credential secrets in auth and proxy config never leak to output streams": {
			opts: docCliTOptions{
				claudeVersion:   "2.1.332 (Claude Code)",
				proxyModelsBody: `{"object":"list","data":[{"id":"opencode/model-1","display_name":"opencode/model-1 (opencode)"},{"id":"lmstudio/qwen","display_name":"lmstudio/qwen (lmstudio)"}]}`,
			},
			setup: func(t *testing.T, f *docCliTFixture) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTExecHooksJSON(f.defaultURL(), f.gatewayHome), 0o600)
				docCliTWriteFile(t, filepath.Join(f.env["CODEX_GATEWAY_GROK_HOME"], "auth.json"), fmt.Sprintf(`{"https://auth.x.ai::user":{"key":%q}}`+"\n", secretGrok), 0o600)
				cfgDir := filepath.Join(f.root, "proxy-cfg")
				f.env["CCP_CONFIG_DIR"] = cfgDir
				f.env["CCP_OPENCODE_API_KEY"] = secretOpenCode
				f.env["CCP_LMSTUDIO_API_KEY"] = secretLMStudio
				docCliTWriteFile(t, filepath.Join(cfgDir, "config.json"), fmt.Sprintf(`{"opencode":{"apiKey":%q},"lmstudio":{"apiKey":%q}}`+"\n", secretOpenCode, secretLMStudio), 0o600)
			},
			wantHookForm: "exec",
			wantStateTag: "default",
			forbidAll:    []string{secretGrok, secretOpenCode, secretLMStudio},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := docCliTNewFixture(t, tt.opts)
			tt.setup(t, f)

			code, ok := docCliTRun(t, t.Context(), f.call())
			if !ok {
				return
			}
			if diff := gocmp.Diff(0, code); diff != "" {
				t.Errorf("exit code mismatch (-want +got):\n%s\nlog:\n%s\nstderr:\n%s", diff, f.log.String(), f.errs.String())
			}
			if got := f.output.String(); got != "" {
				t.Errorf("stdout / direct output = %q, want empty", got)
			}

			reportStream := f.log.String()
			errStream := f.errs.String()
			if f.jsonMode {
				reportStream = errStream
				if strings.HasPrefix(strings.TrimSpace(reportStream), "{") {
					t.Errorf("--json must not convert doctor findings to JSON; got stderr:\n%s", reportStream)
				}
			}

			wantBuild := "gateway build: " + docCliTVersion
			wantState := fmt.Sprintf("state directory: %s (%s)", f.stateDir, tt.wantStateTag)
			wantHook := "readiness hook form: " + tt.wantHookForm

			buildIdx := strings.Index(reportStream, wantBuild+"\n")
			stateIdx := strings.Index(reportStream, wantState+"\n")
			hookIdx := strings.Index(reportStream, wantHook+"\n")
			if buildIdx < 0 || stateIdx < 0 || hookIdx < 0 {
				t.Errorf("missing expected opening metadata lines (%q, %q, %q)\ngot stream:\n%s", wantBuild, wantState, wantHook, reportStream)
			} else if buildIdx >= stateIdx || stateIdx >= hookIdx {
				t.Errorf("opening metadata out of order (build=%d state=%d hook=%d)\ngot stream:\n%s", buildIdx, stateIdx, hookIdx, reportStream)
			}

			if tt.wantOldWarn {
				if !strings.Contains(errStream, docCliTOldClaudeWarn+"\n") {
					t.Errorf("stderr missing old Claude warning %q\ngot stderr:\n%s", docCliTOldClaudeWarn, errStream)
				}
				if !f.jsonMode && strings.Contains(f.log.String(), docCliTOldClaudeWarn) {
					t.Errorf("old Claude warning leaked onto stdout log stream without --json:\n%s", f.log.String())
				}
				if f.jsonMode && hookIdx >= 0 {
					warnIdx := strings.Index(errStream, docCliTOldClaudeWarn+"\n")
					if warnIdx <= hookIdx {
						t.Errorf("in --json mode, warning (idx=%d) must follow readiness hook form line (idx=%d)\nstderr:\n%s", warnIdx, hookIdx, errStream)
					}
				}
			} else {
				if strings.Contains(errStream, docCliTOldClaudeWarn) || strings.Contains(f.log.String(), docCliTOldClaudeWarn) {
					t.Errorf("unexpected old Claude warning\nlog:\n%s\nstderr:\n%s", f.log.String(), errStream)
				}
			}

			for _, secret := range tt.forbidAll {
				for streamName, text := range map[string]string{"log": f.log.String(), "output": f.output.String(), "stderr": errStream} {
					if strings.Contains(text, secret) {
						t.Errorf("%s leaked credential %q", streamName, secret)
					}
				}
			}
		})
	}
}
