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
)

// TestDoctorFailurePredicates verifies that each of the six source failure predicates
// independently triggers exit status 1, while picker failures/unverified, grok auth info,
// unavailable live model list, and old-Claude warning alone leave exit status 0. It also
// verifies exact section ordering, single status.Read snapshot (one GET /healthz), and
// fresh uncached pickerguard execution without modifying picker-guard.json.
func TestDoctorFailurePredicates(t *testing.T) {
	const (
		grokSecret      = "xai-secret-token-sentinel"
		bypassSentinel1 = "bypass-user"
		bypassSentinel2 = "bypass-pass"
		bypassSentinel3 = "foreign.invalid"
		bypassSentinel4 = "bypass-query"
	)

	seedValidGrokAuth := func(t *testing.T, f *docCliTFixture) {
		t.Helper()
		authPath := filepath.Join(f.env["CODEX_GATEWAY_GROK_HOME"], "auth.json")
		docCliTWriteFile(t, authPath, fmt.Sprintf(`{"https://auth.x.ai::user":{"key":%q}}`+"\n", grokSecret), 0o600)
	}

	seedPickerCache := func(t *testing.T, f *docCliTFixture) string {
		t.Helper()
		p := filepath.Join(f.stateDir, "picker-guard.json")
		docCliTWriteFile(t, p, `{"cliVersion":"2.1.332","checkedAt":1700000000000,"failures":[],"previous":[],"gatewayRows":1}`+"\n", 0o600)
		return p
	}

	tests := map[string]struct {
		opts           docCliTOptions
		setup          func(t *testing.T, f *docCliTFixture) (tracked, wantErrLines, wantLogSubstrs, forbidAll []string)
		wantCode       int
		checkSection   bool
		checkOneHealth bool
		checkPickerRan bool
	}{
		"success: healthy fixture checks section order, single healthz request, and fresh uncached picker run": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				seedValidGrokAuth(t, f)
				cachePath := seedPickerCache(t, f)
				return []string{cachePath}, nil, []string{
					"grok auth: present",
					"live shim model ids: unavailable (",
					"model fallback diagnostic: if dispatch and served models appear different, reproduce in a throwaway session with CLAUDE_CODE_NO_MODEL_FALLBACK=true; unset it afterwards. It turns silent fallback into a thrown error identifying the call site, while normal operation should keep graceful fallback for transient 5xx errors.",
				}, []string{grokSecret}
			},
			wantCode:       0,
			checkSection:   true,
			checkOneHealth: true,
			checkPickerRan: true,
		},
		"error: live shim model IDs mismatch exits one": {
			opts: docCliTOptions{
				listingModelsStatus: http.StatusOK,
				listingModelsBody:   `{"object":"list","data":[{"id":"claude-codex-extra-unexpected[1m]"}]}`,
			},
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				return nil, []string{
					"model-gateway: FAIL: live shim model ids differ from policy; missing: ",
					"; extra: claude-codex-extra-unexpected[1m]. Restart the shim through the normal ensure/setup path, then restart Claude Code sessions so the picker re-discovers.",
				}, nil, nil
			},
			wantCode:       1,
			checkOneHealth: true,
		},
		"error: registered pin disagreement exits one and reports pruned projects before disagreements": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				missingProj := filepath.Join(f.root, "missing-project")
				otherProj := filepath.Join(f.root, "registered-project")
				otherLocal := filepath.Join(otherProj, ".claude", "settings.local.json")
				docCliTWriteFile(t, otherLocal, fmt.Sprintf(`{"env":{"ANTHROPIC_BASE_URL":%q,"ANTHROPIC_DEFAULT_OPUS_MODEL":"claude-opus-4-6[1m]","ANTHROPIC_DEFAULT_SONNET_MODEL":"claude-sonnet-5-5[1m]","ANTHROPIC_DEFAULT_FABLE_MODEL":"claude-fable-5-1[1m]"}}`+"\n", f.defaultURL()), 0o600)
				docCliTWriteFile(t, f.registryPath(), fmt.Sprintf(`{"projects":[%q,%q]}`+"\n", missingProj, otherProj), 0o600)
				return []string{f.registryPath(), otherLocal}, []string{
					"model-gateway: ERROR: registered project pin disagrees in " + otherLocal + ": ANTHROPIC_DEFAULT_OPUS_MODEL=claude-opus-4-6[1m] (expected claude-opus-5-5[1m]).",
				}, []string{
					"pruned registered project " + missingProj + ": ",
				}, nil
			},
			wantCode:       1,
			checkOneHealth: true,
		},
		"error: foreign process env bypasses wiring with redacted URL and exits one": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				f.env["ANTHROPIC_BASE_URL"] = "https://" + bypassSentinel1 + ":" + bypassSentinel2 + "@" + bypassSentinel3 + "/v1?secret=" + bypassSentinel4
				return nil, []string{
					"model-gateway: ERROR: process env ANTHROPIC_BASE_URL (<redacted>) bypasses model-gateway and shadows wired " + f.localSettingsPath() + ". A user-controlled Claude Code CLI launch can correct or unset ANTHROPIC_BASE_URL, then restart. If a host replaces it, use the supported Claude Code CLI on this wired project; Desktop routing is unsupported under forced overrides on Windows and macOS. Settings, parent, and User-scope edits cannot be promised to win.",
				}, nil, []string{bypassSentinel1, bypassSentinel2, bypassSentinel3, bypassSentinel4}
			},
			wantCode:       1,
			checkOneHealth: true,
		},
		"error: unwired without bypass exits one": {
			setup: func(_ *testing.T, _ *docCliTFixture) ([]string, []string, []string, []string) {
				return nil, []string{
					"model-gateway: ERROR: wiring is not configured. Run /model-gateway:model-gateway, then use its env --write-project command and restart Claude Code.",
				}, nil, nil
			},
			wantCode:       1,
			checkOneHealth: true,
		},
		"error: effective default shadowed by legacy mode exits one": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				docCliTWriteFile(t, f.userSettingsPath(), docCliTSettingsJSON(docCliTLegacyURL), 0o600)
				return nil, []string{
					"model-gateway: ERROR: effective project settings.local.json uses default mode, but shadowed user settings.json uses legacy mode. Project settings.local.json wins. Make the modes agree with env --write-project or remove ANTHROPIC_BASE_URL from user settings.json. Restart Claude Code.",
				}, nil, nil
			},
			wantCode:       1,
			checkOneHealth: true,
		},
		"error: codex not ready exits one": {
			opts: docCliTOptions{codexUnauth: true},
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				return nil, nil, []string{"Codex readiness: auth-missing"}, nil
			},
			wantCode:       1,
			checkOneHealth: true,
		},
		"success: picker mismatch and untouched picker cache do not force exit one": {
			opts: docCliTOptions{pickerMismatch: true},
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				cachePath := seedPickerCache(t, f)
				return []string{cachePath}, nil, []string{`model-gateway: /model "Opus" row runs `}, nil
			},
			wantCode:       0,
			checkPickerRan: true,
		},
		"success: picker unverified does not force exit one": {
			opts: docCliTOptions{pickerUnverified: true},
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				return nil, nil, []string{"model-gateway: /model check UNVERIFIED: "}, nil
			},
			wantCode:       0,
			checkPickerRan: true,
		},
		"success: grok auth missing info does not force exit one": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				return nil, nil, []string{"grok auth: "}, nil
			},
			wantCode:       0,
			checkOneHealth: true,
		},
	}

	sectionPrefixes := []string{
		"gateway build: ",
		"state directory: ",
		"readiness hook form: ",
		"readiness gate installed: ",
		"intentional stop: ",
		"explicit plugin disable: ",
		"recovery diagnostics: ",
		"binary: ",
		"version: ",
		"codex auth: ",
		"grok auth: ",
		"proxy (claude-code-proxy) on :",
		"Codex readiness: ",
		"Anthropic catalog: ",
		"serving shim version: ",
		"model-gateway: /model ",
		"lifecycle evidence: ",
		"lifecycle exit evidence: ",
		"model fallback diagnostic: ",
		"catalog: ",
		"discovery cache: ",
		"Claude opus pin: ",
		"model window policy: ",
		"backend id | picker/client id | backend window | advertised window | client window | client compact point | sentry | effective trigger | evidence date",
		"wiring: effective ",
		"default wiring target: ",
		"install scope: ",
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := docCliTNewFixture(t, tt.opts)
			tracked, wantErrSubstrs, wantLogSubstrs, forbidAll := tt.setup(t, f)
			before := docCliTTakeSnaps(t, tracked...)

			code, ok := docCliTRun(t, t.Context(), f.call())
			if !ok {
				return
			}
			docCliTAssertSnapsUnchanged(t, before)

			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Errorf("exit code mismatch (-want +got):\n%s\nlog:\n%s\nstderr:\n%s", diff, f.log.String(), f.errs.String())
			}
			if got := f.output.String(); got != "" {
				t.Errorf("unexpected direct output %q, want empty", got)
			}
			if tt.checkOneHealth {
				if got := f.listing.count("GET /healthz"); got != 1 {
					t.Errorf("listing GET /healthz count = %d, want 1 (single status.Read snapshot); all requests=%v", got, f.listing.handled())
				}
			}
			if tt.checkPickerRan {
				data, err := os.ReadFile(f.witnessFile)
				if err != nil {
					t.Fatalf("read picker witness %s: %v", f.witnessFile, err)
				}
				if runs := strings.Count(string(data), "ran\n"); runs < 2 {
					t.Errorf("fresh pickerguard invocations = %d, want >= 2 (native and wired)", runs)
				}
			}

			logText := f.log.String()
			errText := f.errs.String()
			for _, want := range wantErrSubstrs {
				if !strings.Contains(errText, want) {
					t.Errorf("stderr missing %q\ngot stderr:\n%s", want, errText)
				}
			}
			for _, want := range wantLogSubstrs {
				if !strings.Contains(logText, want) {
					t.Errorf("log missing %q\ngot log:\n%s", want, logText)
				}
			}
			for _, secret := range forbidAll {
				for streamName, text := range map[string]string{"log": logText, "output": f.output.String(), "stderr": errText} {
					if strings.Contains(text, secret) {
						t.Errorf("%s leaked credential/secret %q", streamName, secret)
					}
				}
			}
			if tt.checkSection {
				lines := strings.Split(strings.TrimSuffix(logText, "\n"), "\n")
				pos := -1
				for _, prefix := range sectionPrefixes {
					found := -1
					for i := pos + 1; i < len(lines); i++ {
						if strings.HasPrefix(lines[i], prefix) {
							found = i
							break
						}
					}
					if found < 0 {
						t.Errorf("section prefix %q not found in order after line %d\nlog:\n%s", prefix, pos, logText)
						continue
					}
					pos = found
				}
			}
		})
	}
}
