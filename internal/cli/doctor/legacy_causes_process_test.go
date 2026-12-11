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

package doctor_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestDoctorLegacyCauses(t *testing.T) {
	tests := map[string]struct{ evidence, blockedAnchor bool }{
		"success: lists registrations, launchers and runtime files in admission order": {evidence: true},
		"success: no causes means no new findings":                                     {},
		"success: registry causes survive an unobservable home anchor":                 {evidence: true, blockedAnchor: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := docCliTNewFixture(t, docCliTOptions{})
			registry := filepath.Join(f.home, ".claude", "plugins", "installed_plugins.json")
			installPath := filepath.Join(f.root, "missing-install")
			launcher := filepath.Join(f.legacyHome, "model-gateway.js")
			marker := filepath.Join(f.legacyHome, "intentionally-stopped.json")
			if tc.blockedAnchor {
				// A regular file at the Go directory prevents retaining a home anchor. Keep the cache elsewhere.
				if err := os.RemoveAll(f.gatewayHome); err != nil {
					t.Fatal(err)
				}
				docCliTWriteFile(t, f.gatewayHome, "not a directory\n", 0o600)
				f.env["CLAUDE_CODE_PLUGIN_CACHE_DIR"] = filepath.Join(f.root, "independent-cache")
				registry = filepath.Join(f.env["CLAUDE_CODE_PLUGIN_CACHE_DIR"], "installed_plugins.json")
			}
			var want []string
			if tc.evidence {
				docCliTWriteFile(t, registry, fmt.Sprintf(`{"plugins":{"model-gateway@eigenwise-toolshed":[{"scope":"user","installPath":%q}]}}`, installPath), 0o600)
				image, err := os.ReadFile(filepath.Join("..", "..", "selfinstall", "testdata", "node-command-launcher.js"))
				if err != nil {
					t.Fatal(err)
				}
				docCliTWriteFile(t, launcher, string(image), 0o600)
				docCliTWriteFile(t, marker, "{}\n", 0o600)
				want = []string{
					fmt.Sprintf("%q registers model-gateway@eigenwise-toolshed (scope user, install path %q is missing).", registry, installPath),
					fmt.Sprintf("%q is the Node plugin's launcher.", launcher),
					fmt.Sprintf("%q is a Node gateway runtime file.", marker),
				}
			}
			if tc.blockedAnchor {
				want = want[:1]
			}
			before := docCliTTakeSnaps(t, registry, launcher, marker)
			if _, ok := docCliTRun(t, t.Context(), f.call()); !ok {
				return
			}
			log := f.log.String()
			var got []string
			for line := range strings.SplitSeq(log, "\n") {
				if _, body, ok := strings.Cut(line, `migration history at "`); ok {
					got = append(got, `migration history at "`+body)
					continue
				}
				if !strings.Contains(line, " registers model-gateway@eigenwise-toolshed (") &&
					!strings.Contains(line, " is the Node plugin's launcher.") &&
					!strings.Contains(line, " is a Node gateway runtime file.") {
					continue
				}
				// Match the full cause, including punctuation, without dictating the list's indentation or bullet style.
				_, body, _ := strings.Cut(line, `"`)
				got = append(got, `"`+body)
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("legacy findings (-want +got):\n%s\nreport:\n%s", diff, log)
			}
			if !tc.evidence && strings.Contains(strings.ToLower(log), "legacy installation causes:") {
				t.Errorf("doctor printed an empty legacy findings heading: %q", log)
			}
			if tc.evidence && !strings.Contains(log, fmt.Sprintf("legacy launcher %q is not the trampoline", launcher)) {
				t.Errorf("doctor dropped the existing launcher finding: %q", log)
			}
			if diff := gocmp.Diff(before, docCliTTakeSnaps(t, registry, launcher, marker)); diff != "" {
				t.Errorf("doctor changed legacy evidence (-before +after):\n%s", diff)
			}
		})
	}
}
