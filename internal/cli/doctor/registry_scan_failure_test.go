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

package doctor_test

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// docScanTToken is in the malformed registry's bytes; a bounded diagnostic names the file, not its contents.
const docScanTToken = "fixture-registry-bytes-are-not-echoed"

// docScanTMaxLine bounds the one diagnostic line about a registry that could not be scanned.
const docScanTMaxLine = 1024

func TestDoctorReportsIncompleteRegistryScan(t *testing.T) {
	tests := map[string]struct {
		// plant makes the legacy registry unusable, or leaves it absent when nil.
		plant func(t *testing.T, file string)
	}{
		"error: a malformed legacy registry is reported once and the active projects are still scanned": {
			plant: func(t *testing.T, file string) {
				if err := os.WriteFile(file, []byte(`{"projects":[`+docScanTToken), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		"error: an unreadable legacy registry is reported once and the active projects are still scanned": {
			plant: func(t *testing.T, file string) {
				// A directory at the registry's name cannot be read as a file, whatever the account's privileges.
				if err := os.Mkdir(file, 0o700); err != nil {
					t.Fatal(err)
				}
			},
		},
		"success: an absent legacy registry is silent": {},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newDoctorReadinessSplitFixture(t)
			legacyCmd := `node "` + filepath.Join(f.legacyHome, "model-gateway.js") + `" readiness-gate`
			active := filepath.Join(f.root, "active-only")
			settings := filepath.Join(active, ".claude", "settings.local.json")
			f.write(t, settings, readinessSplitSettings(nil, map[string]any{"type": "command", "command": legacyCmd}))
			f.write(t, filepath.Join(f.state, "wired-projects.json"), map[string][]string{"projects": {active}})
			registry := filepath.Join(f.legacyHome, "wired-projects.json")
			if tc.plant != nil {
				tc.plant(t, registry)
			}

			log, diagnostics := f.run(t)
			lines := strings.Split(log+"\n"+diagnostics, "\n")
			var naming []string
			for _, line := range lines {
				if strings.Contains(line, registry) {
					naming = append(naming, line)
				}
			}
			if tc.plant == nil {
				if len(naming) != 0 {
					t.Errorf("an absent legacy registry was reported: %q", naming)
				}
			} else {
				if len(naming) != 1 {
					t.Errorf("lines naming the legacy registry = %q; want exactly one diagnostic\nstdout:\n%s\nstderr:\n%s", naming, log, diagnostics)
				}
				for _, line := range naming {
					if len(line) > docScanTMaxLine || strings.Contains(line, docScanTToken) {
						t.Errorf("registry diagnostic is not bounded to the path and its cause: %q", line)
					}
				}
			}
			want := "legacy hook string in " + strconv.Quote(settings) + ": " + strconv.Quote(legacyCmd)
			var found []string
			for _, line := range lines {
				if strings.HasPrefix(line, "legacy hook string in ") {
					found = append(found, line)
				}
			}
			if diff := gocmp.Diff([]string{want}, found); diff != "" {
				t.Errorf("legacy hooks of the readable registry's projects (-want +got):\n%s", diff)
			}
		})
	}
}
