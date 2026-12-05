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
	"slices"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/pins"
)

// docCovTPolicyRows projects the model window policy table from the report: every line of exactly nine " | "
// separated columns, as its columns. This is a projection of a fixed table shape, not a reading of prose.
func docCovTPolicyRows(log string) [][]string {
	var rows [][]string
	for line := range strings.Lines(log) {
		if cols := strings.Split(strings.TrimSuffix(line, "\n"), " | "); len(cols) == 9 {
			rows = append(rows, cols)
		}
	}
	return rows
}

// TestDoctorPolicyTableAndLiveMatch checks the policy table by its backend and picker columns: the expected
// backend/picker pairs, haiku's first eight columns, and no prohibited backend id or prefix in the backend column; and
// the complete PASS record of a matching live listing.
func TestDoctorPolicyTableAndLiveMatch(t *testing.T) {
	var pinInputs pins.Inputs
	effective := pinInputs.Effective()
	pair := func(picker string) [2]string { return [2]string{strings.TrimSuffix(picker, "[1m]"), picker} }

	tests := map[string]struct {
		opts     docCliTOptions
		wantCode int
		// wantPairs are backend and picker columns of rows the table must hold.
		wantPairs [][2]string
		// wantHaiku requires haiku's row with these first eight columns.
		wantHaiku []string
		// forbidBackends and forbidBackendPrefixes are backend columns no row may have.
		forbidBackends        []string
		forbidBackendPrefixes []string
		// wantLogLines are complete report lines.
		wantLogLines []string
	}{
		"success: default policy table omits proxy-only rows and includes grok, haiku, and effective pins": {
			opts:     docCliTOptions{},
			wantCode: 0,
			wantPairs: [][2]string{
				{"grok-4.7", "claude-grok-4.7[1m]"},
				{"grok-4.6", "claude-grok-4.6[1m]"},
				{"grok-4.5", "claude-grok-4.5[1m]"},
				pair(effective["opus"].Value),
				pair(effective["sonnet"].Value),
				pair(effective["fable"].Value),
			},
			wantHaiku:             []string{"claude-haiku-4-5", "claude-haiku-4-5", "upstream-managed", "upstream-managed", "200000", "unverified (native engine headroom)", "none", "none"},
			forbidBackends:        []string{"grok-4.7-fast", "grok-4.7-build-fast"},
			forbidBackendPrefixes: []string{"muse-", "vertex/", "gemini-"},
		},
		"success: live shim listing adds proxy-only grok, muse, and vertex rows and passes live id check": {
			opts: docCliTOptions{
				listingModelsStatus: http.StatusOK,
				listingModelsBody:   `{"object":"list","data":[{"id":"claude-gpt-6-astra[1m]"},{"id":"claude-grok-4.7[1m]"},{"id":"claude-grok-4.7-fast[1m]"},{"id":"claude-muse-spark-1.3[1m]"},{"id":"claude-gemini-4-argon[1m]"},{"id":"claude-vertex/anthropic/claude-opus-5-5[1m]"}]}`,
			},
			wantCode: 0,
			wantPairs: [][2]string{
				{"grok-4.7-fast", "claude-grok-4.7-fast[1m]"},
				{"muse-spark-1.3", "claude-muse-spark-1.3[1m]"},
				{"gemini-4-argon", "claude-gemini-4-argon[1m]"},
				{"vertex/anthropic/claude-opus-5-5", "claude-vertex/anthropic/claude-opus-5-5[1m]"},
			},
			wantLogLines: []string{docLstTPolicyPass},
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
			logText := f.log.String()
			docLstTAssert(t, docLstTResult{code: code, log: logText, errs: f.errs.String()}, docLstTExpect{code: tt.wantCode}.with(docLstTLog, tt.wantLogLines...))
			rows := docCovTPolicyRows(logText)
			for _, p := range tt.wantPairs {
				if !slices.ContainsFunc(rows, func(cols []string) bool { return cols[0] == p[0] && cols[1] == p[1] }) {
					t.Errorf("policy table lacks the row with backend %q and picker %q\ngot log:\n%s", p[0], p[1], logText)
				}
			}
			if tt.wantHaiku != nil && !slices.ContainsFunc(rows, func(cols []string) bool { return slices.Equal(cols[:8], tt.wantHaiku) }) {
				t.Errorf("policy table lacks haiku's row %q\ngot log:\n%s", tt.wantHaiku, logText)
			}
			for _, cols := range rows {
				if slices.Contains(tt.forbidBackends, cols[0]) || slices.ContainsFunc(tt.forbidBackendPrefixes, func(p string) bool { return strings.HasPrefix(cols[0], p) }) {
					t.Errorf("policy table has a row with the prohibited backend %q", cols[0])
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
			// The version record is the only one of its family: a second remedy, such as the legacy JS launcher, fails.
			docLstTAssert(t, docLstTResult{code: code, log: f.log.String(), errs: f.errs.String()}, docLstTExpect{code: 1}.with(docLstTLog,
				"serving shim version: 0.0.0",
				"lifecycle evidence: "+filepath.Join(f.stateDir, "logs", "lifecycle.jsonl"),
				"lifecycle exit evidence: no observed exit record. A force-killed supervisor or OS termination may leave no final record.",
			).also(docLstTExact("version verdict", docLstTHeadVersion, docLstTLog, 1,
				fmt.Sprintf("model-gateway: VERSION MISMATCH: CLI %s, serving shim 0.0.0. Run %q ensure to replace the stale supervisor.", docCliTVersion, stableCmd))))
		})
	}
}

func TestDoctorLocalWindowMismatch(t *testing.T) {
	tests := map[string]struct {
		llamaWindow       string
		listingModelsBody string
		// advertised and measured are the slots of the mismatch record, or "" when no mismatch record is printed.
		advertised, measured string
	}{
		"success: matching measured window emits no mismatch": {
			llamaWindow:       "40960",
			listingModelsBody: `{"object":"list","data":[{"id":"claude-local/gguf","max_input_tokens":40960},{"id":"claude-gpt-6-astra[1m]","max_input_tokens":1000000}]}`,
		},
		"success: absent local row emits no mismatch": {
			llamaWindow:       "40960",
			listingModelsBody: `{"object":"list","data":[{"id":"claude-gpt-6-astra[1m]","max_input_tokens":1000000}]}`,
		},
		"success: mismatched llama window reports gateway vs process tokens and CCP_LLAMA_PORT": {
			llamaWindow:       "40960",
			listingModelsBody: `{"object":"list","data":[{"id":"claude-local/gguf","max_input_tokens":65536},{"id":"claude-gpt-6-astra[1m]","max_input_tokens":1000000}]}`,
			advertised:        "65536",
			measured:          "40960 tokens",
		},
		"success: unmeasured process reports no window when CCP_LLAMA_PORT is unset": {
			llamaWindow:       "",
			listingModelsBody: `{"object":"list","data":[{"id":"claude-local/gguf","max_input_tokens":40960},{"id":"claude-gpt-6-astra[1m]","max_input_tokens":1000000}]}`,
			advertised:        "40960",
			measured:          "no window",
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
			portText := "unset or not a port"
			if tt.llamaWindow != "" {
				llama := docCliTStartListener(t, f.env, docCliTJSONHandler(map[string]struct {
					status int
					body   string
				}{
					"GET /props": {status: http.StatusOK, body: `{"default_generation_settings":{"n_ctx":` + tt.llamaWindow + `}}`},
				}))
				f.env["CCP_LLAMA_PORT"] = llama.port
				portText = llama.port
			}

			code, ok := docCliTRun(t, t.Context(), f.call())
			if !ok {
				return
			}
			const head = "proxy local window:"
			window := docLstTNone("local window mismatch", head, docLstTLog)
			if tt.advertised != "" {
				window = docLstTExact("local window mismatch", head, docLstTLog, 1, head+" MISMATCH: the running gateway advertises "+tt.advertised+" tokens but this process measured "+tt.measured+"; CCP_LLAMA_PORT is "+portText+" here, so it likely differs from the gateway's environment. Run doctor where the gateway starts, or set the same CCP_LLAMA_PORT in both.")
			}
			docLstTAssert(t, docLstTResult{code: code, log: f.log.String(), errs: f.errs.String()}, docLstTExpect{code: 0}.also(window))
		})
	}
}

// docCovTHeadBypass is the head of the record of a process environment URL that bypasses the gateway.
const docCovTHeadBypass = "model-gateway: ERROR: process env ANTHROPIC_BASE_URL ("

func TestDoctorWiringSourceAndProcessEnvModes(t *testing.T) {
	tests := map[string]struct {
		// setup returns the complete report lines and the complete stderr lines the row requires.
		setup    func(t *testing.T, f *docCliTFixture) (wantLogs, wantErrs []string)
		wantCode int
		// forbidHeads are the heads of stderr records that must not be printed on either stream.
		forbidHeads []string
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
			wantCode:    0,
			forbidHeads: []string{docCovTHeadBypass, docLstTHeadUnwired, docLstTHeadAnyError},
		},
		"error: process env default mode shadowing local legacy URL retains mode conflict": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(docCliTLegacyURL), 0o600)
				f.env["ANTHROPIC_BASE_URL"] = f.defaultURL()
				return nil, []string{
					"model-gateway: ERROR: effective process env ANTHROPIC_BASE_URL uses default mode, but shadowed project settings.local.json uses legacy mode. Process env wins. Update or remove its ANTHROPIC_BASE_URL before changing settings. Restart Claude Code.",
				}
			},
			wantCode:    1,
			forbidHeads: []string{docCovTHeadBypass},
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
			e := docLstTExpect{code: tt.wantCode}.with(docLstTLog, wantLogs...).with(docLstTErr, wantErrs...)
			for _, head := range tt.forbidHeads {
				e = e.also(docLstTNone("record "+strconv.Quote(head), head, docLstTErr))
			}
			// Every line that starts with the mode conflict head must be the row's own mode conflict record.
			e = e.also(docLstTWantedFamily("mode conflict", docLstTHeadMode, docLstTErr, wantErrs)...)
			docLstTAssert(t, docLstTResult{code: code, log: f.log.String(), errs: f.errs.String()}, e)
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
	// No stale-record warning and no record retirement starts a line of any stream.
	retirement := []docLstTFamily{
		docLstTNone("stale pid warning", docLstTHeadStalePID, docLstTErr),
		docLstTNone("record retirement", docLstTHeadRetired, docLstTErr),
	}
	for _, res := range []docLstTResult{{log: f.log.String(), errs: f.errs.String()}, {log: f.output.String()}} {
		for _, p := range docLstTJudge(res, docLstTExpect{families: retirement}) {
			t.Error(p)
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
		// wantLogLines returns the complete report lines, given the staged proxy binary and its config file.
		wantLogLines func(proxyBin, configFile string) []string
	}{
		"success: authenticated google-ai and Gemini 4 -fast policy rows match live shim": {
			googleAIAuthExit: 0,
			wantLogLines: func(string, string) []string {
				return []string{
					"proxy google-ai auth: authenticated",
					"proxy vertex auth: authenticated",
					"live shim model ids: PASS (match the installed policy)",
					"google-ai/gemini-4-carbon | claude-google-ai/gemini-4-carbon[1m] | 1048576 | 1000000 | 1000000 | unverified (native engine headroom) | synthetic-413 | 1008576 (derived) | 2026-11-29",
					"google-ai/gemini-4-neon | claude-google-ai/gemini-4-neon[1m] | 512000 | 512000 | 1000000 | unverified (native engine headroom) | synthetic-413 | 472000 (derived) | 2026-11-29",
					"gemini-4-carbon-fast | claude-gemini-4-carbon-fast[1m] | 1048576 | 1000000 | 1000000 | unverified (native engine headroom) | synthetic-413 | 1008576 (derived) | 2026-11-12",
				}
			},
		},
		"success: missing google-ai sign-in reports Google AI Ultra plan label": {
			googleAIAuthExit: 1,
			wantLogLines: func(proxyBin, _ string) []string {
				return []string{"proxy google-ai auth: MISSING (claude-code-proxy has no Google AI Ultra plan sign-in. Run `\"" + proxyBin + "\" google-ai auth login`.)"}
			},
		},
		"success: config-invalid google-ai reports OAuth client and googleAi guidance": {
			googleAIAuthExit: 2,
			wantLogLines: func(proxyBin, configFile string) []string {
				return []string{"proxy google-ai auth: NOT CONFIGURED (claude-code-proxy reports a stored Google AI Ultra plan sign-in it cannot use (issued to another OAuth client than the one in use, or from an older proxy version) or an invalid Google AI Ultra plan setting. Run `\"" + proxyBin + "\" google-ai auth status` to see which: sign in again with `\"" + proxyBin + "\" google-ai auth login`, or correct CCP_GOOGLE_AI_CLIENT_ID, CCP_GOOGLE_AI_CLIENT_SECRET, CCP_GOOGLE_AI_BASE_URL or CCP_GOOGLE_AI_USER_AGENT where the gateway starts, or the googleAi section of " + configFile + ".)"}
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
			// The staged proxy binary and its config file are the fixture's own paths, as doctor passes them.
			configDir, err := f.call().Paths.ProxyConfigDir()
			if err != nil {
				t.Fatalf("fixture error: the proxy config directory: %v", err)
			}
			want := tt.wantLogLines(filepath.Join(f.stateDir, "bin", "claude-code-proxy"), filepath.Join(configDir, "config.json"))
			docLstTAssert(t, docLstTResult{code: code, log: f.log.String(), errs: f.errs.String()}, docLstTExpect{code: 0}.with(docLstTLog, want...))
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
		opts           docCliTOptions
		legacyRegistry bool
		proxyDown      bool
		wantCode       int
		// wantLogLines and wantErrLines are complete lines of the report and of stderr.
		wantLogLines []string
		wantErrLines []string
	}{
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
			wantLogLines: []string{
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
			wantLogLines: []string{
				"Codex readiness: serving-version-mismatch",
			},
			wantErrLines: []string{
				"model-gateway: FAIL: live shim model ids differ from policy; missing: none; extra: claude-legacy/pre-migration-only[1m]. Restart the shim through the normal ensure/setup path, then restart Claude Code sessions so the picker re-discovers.",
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
			docLstTAssert(t, docLstTResult{code: code, log: f.log.String(), errs: f.errs.String()}, docLstTExpect{code: tt.wantCode}.with(docLstTLog, tt.wantLogLines...).with(docLstTErr, tt.wantErrLines...))
		})
	}
}
