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

package venue

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"testing/fstest"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/paths"
)

func TestGatewayDirectoryNamesAgreeAcrossVenueGuards(t *testing.T) {
	want := []string{paths.LegacyGatewayDirName, paths.GoGatewayDirName}
	if want[0] == "" || want[1] == "" || want[0] == want[1] {
		t.Fatalf("paths does not declare two different gateway names: %q", want)
	}

	tests := map[string]struct {
		observe func(*testing.T) []string
	}{
		"success: Go venue guard inspects both declared siblings": {
			observe: func(t *testing.T) []string {
				t.Helper()
				home := filepath.Join(t.TempDir(), "uncreated-home")
				marker := filepath.Join(home, ".model-gateway-test-venue")
				parent := filepath.Join(home, ".claude")
				var seen []string
				lstat := func(path string) (fs.FileInfo, error) {
					if path == marker {
						return fs.Stat(fstest.MapFS{"marker": {}}, "marker")
					}
					if filepath.Dir(path) != parent {
						t.Fatalf("gateway check inspected %q outside %q", path, parent)
					}
					seen = append(seen, filepath.Base(path))
					return nil, fs.ErrNotExist
				}
				if got := check(func() (string, error) { return home, nil }, lstat, func(string) (bool, error) { return false, nil }); got != "" {
					t.Fatalf("attested unused fixture refused: %s", got)
				}
				return seen
			},
		},
		"success: shell venue guard names both declared siblings": {
			observe: func(t *testing.T) []string {
				t.Helper()
				script, err := os.ReadFile(filepath.Join("..", "..", "hack", "venue-check"))
				if err != nil {
					t.Fatal(err)
				}
				// Read only the inspected arguments inside the function, not comments or other commands.
				_, body, found := strings.Cut(string(script), "\nvenue_state_clear() {\n")
				if !found {
					t.Fatal("venue_state_clear not found")
				}
				body, _, found = strings.Cut(body, "\n}")
				if !found {
					t.Fatal("venue_state_clear is unterminated")
				}
				probe := regexp.MustCompile(`(?m)^\s*kind=\$\(venue_file_kind "\$1/\.claude/([^/"\n]+)"\)`)
				var seen []string
				for _, match := range probe.FindAllStringSubmatch(body, -1) {
					seen = append(seen, match[1])
				}
				return seen
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if diff := gocmp.Diff(want, tt.observe(t)); diff != "" {
				t.Errorf("guard paths (-declared +observed):\n%s", diff)
			}
		})
	}
}
