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
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/pins"
)

func TestDoctorPolicyTableAndLiveMatch(t *testing.T) {
	var pinInputs pins.Inputs
	effective := pinInputs.Effective()

	tests := map[string]struct {
		opts          docCliTOptions
		wantCode      int
		wantLogSubstr []string
		forbidLogSub  []string
	}{
		"success: default policy table omits proxy-only rows and includes grok, haiku, and effective pins": {
			opts:     docCliTOptions{},
			wantCode: 0,
			wantLogSubstr: []string{
				"grok-4.7 | claude-grok-4.7[1m] | ",
				"grok-4.6 | claude-grok-4.6[1m] | ",
				"grok-4.5 | claude-grok-4.5[1m] | ",
				"claude-haiku-4-5 | claude-haiku-4-5 | upstream-managed | upstream-managed | 200000 | unverified (native engine headroom) | none | none | ",
				strings.TrimSuffix(effective["opus"].Value, "[1m]") + " | " + effective["opus"].Value + " | ",
				strings.TrimSuffix(effective["sonnet"].Value, "[1m]") + " | " + effective["sonnet"].Value + " | ",
				strings.TrimSuffix(effective["fable"].Value, "[1m]") + " | " + effective["fable"].Value + " | ",
			},
			forbidLogSub: []string{
				"grok-4.7-fast",
				"grok-4.7-build-fast",
				"muse-",
				"vertex/",
				"gemini-",
			},
		},
		"success: live shim listing adds proxy-only grok, muse, and vertex rows and passes live id check": {
			opts: docCliTOptions{
				listingModelsStatus: http.StatusOK,
				listingModelsBody:   `{"object":"list","data":[{"id":"claude-gpt-6-astra[1m]"},{"id":"claude-grok-4.7[1m]"},{"id":"claude-grok-4.7-fast[1m]"},{"id":"claude-muse-spark-1.3[1m]"},{"id":"claude-gemini-4-argon[1m]"},{"id":"claude-vertex/anthropic/claude-opus-5-5[1m]"}]}`,
			},
			wantCode: 0,
			wantLogSubstr: []string{
				"live shim model ids: PASS (match the installed policy)",
				"grok-4.7-fast | claude-grok-4.7-fast[1m] | ",
				"muse-spark-1.3 | claude-muse-spark-1.3[1m] | ",
				"gemini-4-argon | claude-gemini-4-argon[1m] | ",
				"vertex/anthropic/claude-opus-5-5 | claude-vertex/anthropic/claude-opus-5-5[1m] | ",
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := docCliTNewFixture(t, tt.opts)
			docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)

			code, ok := docCliTRun(t, t.Context(), f.call())
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Errorf("exit code mismatch (-want +got):\n%s\nlog:\n%s\nstderr:\n%s", diff, f.log.String(), f.errs.String())
			}
			logText := f.log.String()
			for _, want := range tt.wantLogSubstr {
				if !strings.Contains(logText, want) {
					t.Errorf("log missing %q\ngot log:\n%s", want, logText)
				}
			}
			for _, forbid := range tt.forbidLogSub {
				if strings.Contains(logText, forbid) {
					t.Errorf("log unexpectedly contained %q\ngot log:\n%s", forbid, logText)
				}
			}
		})
	}
}

func TestDoctorServingVersionMismatchAndStableRemedy(t *testing.T) {
	tests := map[string]struct {
		createLauncher bool
	}{
		"error: advises stable executable ensure path even when launcher binary is absent": {
			createLauncher: false,
		},
		"error: advises stable executable ensure path when launcher binary exists": {
			createLauncher: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := docCliTNewFixture(t, docCliTOptions{
				listingHealthBody: `{"ok":true,"version":"0.0.0","supervisorVersion":"0.0.0","models":0,"proxyRecovery":true}`,
			})
			docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
			stableCmd := filepath.Join(f.gatewayHome, "bin", "model-gateway")
			if tt.createLauncher {
				docCliTWriteFile(t, stableCmd, "#!/bin/sh\nexit 0\n", 0o700)
			}

			code, ok := docCliTRun(t, t.Context(), f.call())
			if !ok {
				return
			}
			if diff := gocmp.Diff(1, code); diff != "" {
				t.Errorf("exit code mismatch (-want +got):\n%s\nlog:\n%s\nstderr:\n%s", diff, f.log.String(), f.errs.String())
			}
			logText := f.log.String()
			wantLines := []string{
				"serving shim version: 0.0.0",
				"lifecycle evidence: " + filepath.Join(f.stateDir, "logs", "lifecycle.jsonl"),
				"lifecycle exit evidence: no observed exit record",
				fmt.Sprintf("model-gateway: VERSION MISMATCH: CLI %s, serving shim 0.0.0. Run %q ensure to replace the stale supervisor.", docCliTVersion, stableCmd),
			}
			for _, want := range wantLines {
				if !strings.Contains(logText, want) {
					t.Errorf("log missing %q\ngot log:\n%s", want, logText)
				}
			}
			if strings.Contains(logText, "model-gateway.js") {
				t.Errorf("doctor advised legacy JS launcher instead of stable binary:\n%s", logText)
			}
		})
	}
}

func TestDoctorLocalWindowMismatch(t *testing.T) {
	tests := map[string]struct {
		llamaWindow       string
		listingModelsBody string
		wantLogSubstr     string
		forbidLogSub      string
	}{
		"success: matching measured window emits no mismatch": {
			llamaWindow:       "40960",
			listingModelsBody: `{"object":"list","data":[{"id":"claude-local/gguf","max_input_tokens":40960},{"id":"claude-gpt-6-astra[1m]","max_input_tokens":1000000}]}`,
			forbidLogSub:      "proxy local window:",
		},
		"success: absent local row emits no mismatch": {
			llamaWindow:       "40960",
			listingModelsBody: `{"object":"list","data":[{"id":"claude-gpt-6-astra[1m]","max_input_tokens":1000000}]}`,
			forbidLogSub:      "proxy local window:",
		},
		"success: mismatched llama window reports gateway vs process tokens and CCP_LLAMA_PORT": {
			llamaWindow:       "40960",
			listingModelsBody: `{"object":"list","data":[{"id":"claude-local/gguf","max_input_tokens":65536},{"id":"claude-gpt-6-astra[1m]","max_input_tokens":1000000}]}`,
			wantLogSubstr:     "proxy local window: MISMATCH: the running gateway advertises 65536 tokens but this process measured 40960 tokens; CCP_LLAMA_PORT is ",
		},
		"success: unmeasured process reports no window when CCP_LLAMA_PORT is unset": {
			llamaWindow:       "",
			listingModelsBody: `{"object":"list","data":[{"id":"claude-local/gguf","max_input_tokens":40960},{"id":"claude-gpt-6-astra[1m]","max_input_tokens":1000000}]}`,
			wantLogSubstr:     "proxy local window: MISMATCH: the running gateway advertises 40960 tokens but this process measured no window; CCP_LLAMA_PORT is unset or not a port here",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := docCliTNewFixture(t, docCliTOptions{
				proxyModelsBody:     `{"object":"list","data":[{"id":"local/gguf","display_name":"local/gguf (local)"},{"id":"gpt-6-astra","display_name":"gpt-6-astra (codex)"}]}`,
				listingModelsStatus: http.StatusOK,
				listingModelsBody:   tt.listingModelsBody,
			})
			docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
			if tt.llamaWindow != "" {
				llama := docCliTStartListener(t, f.env, docCliTJSONHandler(map[string]struct {
					status int
					body   string
				}{
					"GET /props": {status: http.StatusOK, body: `{"default_generation_settings":{"n_ctx":` + tt.llamaWindow + `}}`},
				}))
				f.env["CCP_LLAMA_PORT"] = llama.port
			}

			code, ok := docCliTRun(t, t.Context(), f.call())
			if !ok {
				return
			}
			if diff := gocmp.Diff(0, code); diff != "" {
				t.Errorf("exit code mismatch (-want +got):\n%s\nlog:\n%s\nstderr:\n%s", diff, f.log.String(), f.errs.String())
			}
			logText := f.log.String()
			if tt.wantLogSubstr != "" && !strings.Contains(logText, tt.wantLogSubstr) {
				t.Errorf("log missing %q\ngot log:\n%s", tt.wantLogSubstr, logText)
			}
			if tt.forbidLogSub != "" && strings.Contains(logText, tt.forbidLogSub) {
				t.Errorf("log unexpectedly contained %q\ngot log:\n%s", tt.forbidLogSub, logText)
			}
		})
	}
}

func TestDoctorWiringSourceAndProcessEnvModes(t *testing.T) {
	tests := map[string]struct {
		setup        func(t *testing.T, f *docCliTFixture) (wantLogs, wantErrs []string)
		wantCode     int
		forbidAll    []string
		forbidStderr []string
	}{
		"success: project-local wiring reports full effective source and unwired user settings": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				return []string{
					"wiring: effective project settings.local.json (" + f.localSettingsPath() + ") [model-gateway]",
					"default wiring target: this project's .claude/settings.local.json",
					"project settings.local.json: wired [default mode] (" + f.localSettingsPath() + ") [effective] [default write target]",
					"user settings.json: not wired (" + f.userSettingsPath() + ")",
				}, nil
			},
			wantCode: 0,
		},
		"success: matching process env gateway URL exits zero without bypass error": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				f.env["ANTHROPIC_BASE_URL"] = f.defaultURL()
				return []string{
					"wiring: effective process env [model-gateway]",
				}, nil
			},
			wantCode:     0,
			forbidAll:    []string{"bypasses model-gateway", "wiring is not configured"},
			forbidStderr: []string{"ERROR:"},
		},
		"error: process env default mode shadowing local legacy URL retains mode conflict": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(docCliTLegacyURL), 0o600)
				f.env["ANTHROPIC_BASE_URL"] = f.defaultURL()
				return nil, []string{
					"model-gateway: ERROR: effective process env ANTHROPIC_BASE_URL uses default mode, but shadowed project settings.local.json uses legacy mode. Process env wins. Update or remove its ANTHROPIC_BASE_URL before changing settings. Restart Claude Code.",
				}
			},
			wantCode:  1,
			forbidAll: []string{"bypasses model-gateway"},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := docCliTNewFixture(t, docCliTOptions{})
			wantLogs, wantErrs := tt.setup(t, f)

			code, ok := docCliTRun(t, t.Context(), f.call())
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Errorf("exit code mismatch (-want +got):\n%s\nlog:\n%s\nstderr:\n%s", diff, f.log.String(), f.errs.String())
			}
			logText := f.log.String()
			errText := f.errs.String()
			for _, want := range wantLogs {
				if !strings.Contains(logText, want) {
					t.Errorf("log missing %q\ngot log:\n%s", want, logText)
				}
			}
			for _, want := range wantErrs {
				if !strings.Contains(errText, want) {
					t.Errorf("stderr missing %q\ngot stderr:\n%s", want, errText)
				}
			}
			for _, forbid := range tt.forbidAll {
				if strings.Contains(logText, forbid) || strings.Contains(errText, forbid) {
					t.Errorf("output unexpectedly contained %q\nlog:\n%s\nstderr:\n%s", forbid, logText, errText)
				}
			}
			for _, forbid := range tt.forbidStderr {
				if strings.Contains(errText, forbid) {
					t.Errorf("stderr unexpectedly contained %q\nstderr:\n%s", forbid, errText)
				}
			}
		})
	}
}

func TestDoctorRetainsLiveReplacementWorkerAndProxyRecords(t *testing.T) {
	f := docCliTNewFixture(t, docCliTOptions{})
	docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)

	pidText := fmt.Sprintf("%d\n", os.Getpid())
	shimPID := filepath.Join(f.stateDir, "shim.pid")
	shimJSON := filepath.Join(f.stateDir, "shim.pid.json")
	proxyPID := filepath.Join(f.stateDir, "proxy.pid")
	proxyJSON := filepath.Join(f.stateDir, "proxy.pid.json")
	docCliTWriteFile(t, shimPID, pidText, 0o600)
	docCliTWriteFile(t, shimJSON, fmt.Sprintf(`{"pid":%d,"command":"replaced worker"}`+"\n", os.Getpid()), 0o600)
	docCliTWriteFile(t, proxyPID, pidText, 0o600)
	docCliTWriteFile(t, proxyJSON, fmt.Sprintf(`{"pid":%d,"command":"replaced proxy"}`+"\n", os.Getpid()), 0o600)

	before := docCliTTakeSnaps(t, shimPID, shimJSON, proxyPID, proxyJSON)
	code, ok := docCliTRun(t, t.Context(), f.call())
	if !ok {
		return
	}
	if diff := gocmp.Diff(0, code); diff != "" {
		t.Fatalf("exit code mismatch (-want +got):\n%s\nlog:\n%s\nstderr:\n%s", diff, f.log.String(), f.errs.String())
	}
	docCliTAssertSnapsUnchanged(t, before)
	for _, stream := range []string{f.log.String(), f.output.String(), f.errs.String()} {
		if strings.Contains(stream, "model-gateway: stale pid file") {
			t.Errorf("live replacement records unexpectedly produced stale pid file warning:\n%s", stream)
		}
	}
}

func TestDoctorGoogleAIAndGeminiFast(t *testing.T) {
	const (
		proxyBody   = `{"object":"list","data":[{"id":"google-ai/gemini-4-carbon","display_name":"google-ai/gemini-4-carbon (google-ai)"},{"id":"google-ai/gemini-4-neon","display_name":"google-ai/gemini-4-neon (google-ai)"},{"id":"gemini-4-carbon-fast","display_name":"gemini-4-carbon-fast (vertex)"}]}`
		listingBody = `{"object":"list","data":[{"id":"claude-gpt-6-astra[1m]"},{"id":"claude-google-ai/gemini-4-carbon[1m]"},{"id":"claude-google-ai/gemini-4-neon[1m]"},{"id":"claude-gemini-4-carbon-fast[1m]"}]}`
	)
	tests := map[string]struct {
		googleAIAuthExit int
		wantLogSubstr    []string
	}{
		"success: authenticated google-ai and Gemini 4 -fast policy rows match live shim": {
			googleAIAuthExit: 0,
			wantLogSubstr: []string{
				"proxy google-ai auth: authenticated",
				"proxy vertex auth: authenticated",
				"live shim model ids: PASS (match the installed policy)",
				"google-ai/gemini-4-carbon | claude-google-ai/gemini-4-carbon[1m] | 1048576 | 1000000 | 1000000 | unverified (native engine headroom) | synthetic-413 | 1008576 (derived) | 2026-11-29",
				"google-ai/gemini-4-neon | claude-google-ai/gemini-4-neon[1m] | 512000 | 512000 | 1000000 | unverified (native engine headroom) | synthetic-413 | 472000 (derived) | 2026-11-29",
				"gemini-4-carbon-fast | claude-gemini-4-carbon-fast[1m] | 1048576 | 1000000 | 1000000 | unverified (native engine headroom) | synthetic-413 | 1008576 (derived) | 2026-11-12",
			},
		},
		"success: missing google-ai sign-in reports Google AI Ultra plan label": {
			googleAIAuthExit: 1,
			wantLogSubstr: []string{
				"proxy google-ai auth: MISSING (claude-code-proxy has no Google AI Ultra plan sign-in.",
				"google-ai auth login",
			},
		},
		"success: config-invalid google-ai reports OAuth client and googleAi guidance": {
			googleAIAuthExit: 2,
			wantLogSubstr: []string{
				"proxy google-ai auth: NOT CONFIGURED (claude-code-proxy reports a stored Google AI Ultra plan sign-in it cannot use",
				"google-ai auth status",
				"CCP_GOOGLE_AI_CLIENT_ID",
				"googleAi section of",
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := docCliTNewFixture(t, docCliTOptions{
				googleAIAuthExit:    tt.googleAIAuthExit,
				proxyModelsBody:     proxyBody,
				listingModelsStatus: http.StatusOK,
				listingModelsBody:   listingBody,
			})
			f.env["CCP_VERTEX_PROJECT"] = "test-project"
			docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)

			code, ok := docCliTRun(t, t.Context(), f.call())
			if !ok {
				return
			}
			if diff := gocmp.Diff(0, code); diff != "" {
				t.Errorf("exit code mismatch (-want +got):\n%s\nlog:\n%s\nstderr:\n%s", diff, f.log.String(), f.errs.String())
			}
			logText := f.log.String()
			for _, want := range tt.wantLogSubstr {
				if !strings.Contains(logText, want) {
					t.Errorf("log missing %q\ngot log:\n%s", want, logText)
				}
			}
		})
	}
}

func TestDoctorPreMigrationLegacyShim(t *testing.T) {
	const (
		legacyProxyBody   = `{"object":"list","data":[{"id":"google-ai/gemini-4-carbon","display_name":"google-ai/gemini-4-carbon (google-ai)"}]}`
		legacyListingBody = `{"object":"list","data":[{"id":"claude-gpt-6-astra[1m]"},{"id":"claude-legacy/pre-migration-only[1m]"}]}`
		legacyHealthBody  = `{"ok":true,"version":"0.56.3","supervisorVersion":"0.56.3","models":1,"proxyRecovery":true}`
	)

	writeLegacyRegistry := func(t *testing.T, f *docCliTFixture) {
		t.Helper()
		regPath := filepath.Join(f.home, ".claude", "plugins", "installed_plugins.json")
		installPath := filepath.Join(f.root, "legacy-plugin")
		payload := fmt.Sprintf(`{"version":2,"plugins":{"model-gateway@eigenwise-toolshed":[{"installPath":%q}]}}`+"\n", installPath)
		docCliTWriteFile(t, regPath, payload, 0o600)
	}

	tests := map[string]struct {
		opts            docCliTOptions
		legacyRegistry  bool
		proxyDown       bool
		wantCode        int
		wantLogSubstrs  []string
		wantErrSubstrs  []string
		forbidErrSubstr []string
	}{
		"success: pre-migration legacy home with stale 0.56.3 shim serving older models exits zero": {
			opts: docCliTOptions{
				proxyModelsBody:     legacyProxyBody,
				listingHealthBody:   legacyHealthBody,
				listingModelsStatus: http.StatusOK,
				listingModelsBody:   legacyListingBody,
			},
			legacyRegistry: true,
			wantCode:       0,
			wantLogSubstrs: []string{
				"Codex readiness: serving-version-mismatch",
				"serving shim version: 0.56.3",
				"model-gateway: VERSION MISMATCH: CLI " + docCliTVersion + ", serving shim 0.56.3.",
				"live shim model ids: pre-migration shim differs from installed policy;",
			},
			forbidErrSubstr: []string{
				"model-gateway: FAIL: live shim model ids differ from policy",
			},
		},
		"error: pre-migration legacy home with proxy-down still exits one": {
			opts: docCliTOptions{
				proxyModelsBody:     legacyProxyBody,
				listingHealthBody:   legacyHealthBody,
				listingModelsStatus: http.StatusOK,
				listingModelsBody:   legacyListingBody,
			},
			legacyRegistry: true,
			proxyDown:      true,
			wantCode:       1,
			wantLogSubstrs: []string{
				"Codex readiness: proxy-down",
				"serving shim version: 0.56.3",
			},
		},
		"error: eligible home with stale 0.56.3 shim and mismatched live models still exits one": {
			opts: docCliTOptions{
				proxyModelsBody:     legacyProxyBody,
				listingHealthBody:   legacyHealthBody,
				listingModelsStatus: http.StatusOK,
				listingModelsBody:   legacyListingBody,
			},
			legacyRegistry: false,
			wantCode:       1,
			wantLogSubstrs: []string{
				"Codex readiness: serving-version-mismatch",
			},
			wantErrSubstrs: []string{
				"model-gateway: FAIL: live shim model ids differ from policy;",
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := docCliTNewFixture(t, tt.opts)
			docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
			if tt.legacyRegistry {
				writeLegacyRegistry(t, f)
			}
			if tt.proxyDown {
				downProxy := docCliTStartListener(t, f.env, docCliTJSONHandler(map[string]struct {
					status int
					body   string
				}{
					"GET /v1/models": {status: http.StatusServiceUnavailable},
				}))
				f.env["CODEX_GATEWAY_PROXY_PORT"] = downProxy.port
			}

			code, ok := docCliTRun(t, t.Context(), f.call())
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Errorf("exit code mismatch (-want +got):\n%s\nlog:\n%s\nstderr:\n%s", diff, f.log.String(), f.errs.String())
			}
			logText := f.log.String()
			errText := f.errs.String()
			for _, want := range tt.wantLogSubstrs {
				if !strings.Contains(logText, want) {
					t.Errorf("log missing %q\ngot log:\n%s", want, logText)
				}
			}
			for _, want := range tt.wantErrSubstrs {
				if !strings.Contains(errText, want) {
					t.Errorf("stderr missing %q\ngot stderr:\n%s", want, errText)
				}
			}
			for _, forbid := range tt.forbidErrSubstr {
				if strings.Contains(errText, forbid) {
					t.Errorf("stderr unexpectedly contained %q\ngot stderr:\n%s", forbid, errText)
				}
			}
		})
	}
}
