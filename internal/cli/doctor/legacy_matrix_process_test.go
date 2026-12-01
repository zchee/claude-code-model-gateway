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
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func docCliTHostsBlockRemedy(hostsFile string) string {
	return "model-gateway: ERROR: Node-managed hosts block in " + hostsFile + "; run the Node gateway's remote-control disable --confirm before stopping it, or remove the marked block by hand."
}

func docCliTLegacyFileRemedy(file, state, scope string) string {
	return "model-gateway: ERROR: legacy ANTHROPIC_BASE_URL in " + file + " [" + state + "]; use env --write-" + scope + " to replace it with the default URL, or env --remove to clear owned wiring. Before migration use the Node CLI after removing the hosts block."
}

const docCliTLegacyProcessRemedy = "model-gateway: ERROR: legacy ANTHROPIC_BASE_URL in process env; unset or correct it in your shell before relaunching."

// TestDoctorLegacyMatrix verifies all four legacy combinations with otherwise healthy fixtures,
// unreadable hosts/settings precedence unknown reporting, shadowed and registered-project URLs,
// non-mistaking of legacy URL for readiness, exit status, and zero writes to hosts, settings,
// or registry files.
func TestDoctorLegacyMatrix(t *testing.T) {
	hostsWithBlock := strings.Join([]string{
		"127.0.0.1 localhost",
		docCliTHostsStart,
		"127.0.0.1 api.anthropic.com",
		docCliTHostsEnd,
		"",
	}, "\n")

	tests := map[string]struct {
		opts          docCliTOptions
		setup         func(t *testing.T, f *docCliTFixture) (extraTracked, wantErrLines, forbidErrSubstrs []string)
		wantCode      int
		wantSubstrs   []string
		forbidSubstrs []string
	}{
		"success: neither hosts block nor legacy URL with healthy wiring exits zero": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				return nil, nil, []string{"Node-managed hosts block", "legacy ANTHROPIC_BASE_URL"}
			},
			wantCode: 0,
		},
		"success: missing hosts override with healthy wiring exits zero without host fallback": {
			opts: docCliTOptions{omitHosts: true},
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				return nil, nil, []string{"Node-managed hosts block", "cannot read hosts file"}
			},
			wantCode: 0,
		},
		"error: hosts block only triggers independent remedy and exits one": {
			opts: docCliTOptions{hostsContent: hostsWithBlock},
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				return nil, []string{docCliTHostsBlockRemedy(f.hostsFile)}, []string{"legacy ANTHROPIC_BASE_URL"}
			},
			wantCode: 1,
		},
		"error: legacy URL only triggers independent remedy and exits one": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(docCliTLegacyURL), 0o600)
				return nil, []string{docCliTLegacyFileRemedy(f.localSettingsPath(), "effective", "project")}, []string{"Node-managed hosts block"}
			},
			wantCode: 1,
		},
		"error: hosts block and legacy URL together print both independent remedies in order": {
			opts: docCliTOptions{hostsContent: hostsWithBlock},
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				docCliTWriteFile(t, f.userSettingsPath(), docCliTSettingsJSON(docCliTLegacyURL), 0o600)
				return nil, []string{
					docCliTHostsBlockRemedy(f.hostsFile),
					docCliTLegacyFileRemedy(f.userSettingsPath(), "effective", "user"),
				}, nil
			},
			wantCode: 1,
		},
		"error: unreadable hosts override keeps healthy wiring and reports hosts read error": {
			opts: docCliTOptions{hostsIsDir: true},
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				return nil, []string{
					"model-gateway: ERROR: cannot read hosts file " + f.hostsFile + ".",
				}, []string{"Node-managed hosts block", "legacy ANTHROPIC_BASE_URL"}
			},
			wantCode: 1,
		},
		"error: unreadable higher-precedence file above shared legacy URL uses precedence unknown": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				if err := os.MkdirAll(f.localSettingsPath(), 0o700); err != nil {
					t.Fatalf("mkdir unreadable local settings: %v", err)
				}
				docCliTWriteFile(t, f.sharedSettingsPath(), docCliTSettingsJSON(docCliTLegacyURL), 0o600)
				return nil, []string{
					"model-gateway: ERROR: cannot inspect gateway wiring in " + f.localSettingsPath() + ".",
					docCliTLegacyFileRemedy(f.sharedSettingsPath(), "precedence unknown", "project"),
				}, []string{"[effective]"}
			},
			wantCode: 1,
		},
		"error: shadowed current and registered-project legacy URLs report separate remedies": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				otherProject := filepath.Join(f.root, "other-project")
				otherShared := filepath.Join(otherProject, ".claude", "settings.json")
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				docCliTWriteFile(t, f.sharedSettingsPath(), docCliTSettingsJSON(docCliTLegacyURL), 0o600)
				docCliTWriteFile(t, otherShared, docCliTSettingsJSON(docCliTLegacyURL), 0o600)
				docCliTWriteFile(t, f.registryPath(), fmt.Sprintf(`{"projects":[%q]}`+"\n", otherProject), 0o600)
				return []string{otherShared}, []string{
					docCliTLegacyFileRemedy(f.sharedSettingsPath(), "shadowed", "project"),
					docCliTLegacyFileRemedy(otherShared, "effective", "project"),
				}, nil
			},
			wantCode: 1,
		},
		"error: process env legacy URL prints process remedy": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				f.env["ANTHROPIC_BASE_URL"] = docCliTLegacyURL
				return nil, []string{docCliTLegacyProcessRemedy}, nil
			},
			wantCode: 1,
		},
		"error: legacy URL with down shim reports both readiness and legacy error without mistaking legacy for ready": {
			opts: docCliTOptions{
				listingHealthBody: `{"ok":false,"version":"1.2.3","models":0,"proxyRecovery":true}`,
			},
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(docCliTLegacyURL), 0o600)
				return nil, []string{docCliTLegacyFileRemedy(f.localSettingsPath(), "effective", "project")}, nil
			},
			wantCode:    1,
			wantSubstrs: []string{"Codex readiness: shim-down"},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := docCliTNewFixture(t, tt.opts)
			extraTracked, wantErrLines, forbidErrSubstrs := tt.setup(t, f)

			tracked := append([]string{
				f.hostsFile,
				f.localSettingsPath(),
				f.sharedSettingsPath(),
				f.userSettingsPath(),
				f.registryPath(),
			}, extraTracked...)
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

			errText := f.errs.String()
			lastIdx := -1
			for _, wantLine := range wantErrLines {
				idx := strings.Index(errText, wantLine+"\n")
				if idx < 0 {
					t.Errorf("stderr missing exact line %q\ngot stderr:\n%s", wantLine, errText)
					continue
				}
				if idx <= lastIdx {
					t.Errorf("stderr line %q out of expected order (idx=%d <= prev=%d)\ngot stderr:\n%s", wantLine, idx, lastIdx, errText)
				}
				lastIdx = idx
			}
			for _, forbid := range forbidErrSubstrs {
				if strings.Contains(errText, forbid) {
					t.Errorf("stderr unexpectedly contained %q\ngot stderr:\n%s", forbid, errText)
				}
			}

			logText := f.log.String()
			for _, want := range tt.wantSubstrs {
				if !strings.Contains(logText, want) {
					t.Errorf("log missing %q\ngot log:\n%s", want, logText)
				}
			}
			for _, forbid := range tt.forbidSubstrs {
				if strings.Contains(logText, forbid) {
					t.Errorf("log unexpectedly contained %q\ngot log:\n%s", forbid, logText)
				}
			}
		})
	}
}
