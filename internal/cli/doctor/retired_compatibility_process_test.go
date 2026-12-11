// Copyright 2026 The claude-model-gateway Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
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
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestDoctorReportsRetiredCompatibilityFiles(t *testing.T) {
	tests := map[string]struct {
		launchers, stateOverride bool
		breadcrumb               string
	}{
		"success: default Go catalog and both release launchers": {launchers: true, breadcrumb: "default"},
		"success: default Go catalog when an override is active": {stateOverride: true, breadcrumb: "default"},
		"success: active Go catalog without launcher directory":  {stateOverride: true, breadcrumb: "active"},
		"success: Node catalog is not a retired Go file":         {breadcrumb: "node"},
		"success: unknown catalog is not a retired Go file":      {breadcrumb: "unknown"},
		"success: malformed breadcrumb is not a retired Go file": {breadcrumb: "malformed"},
		"success: future breadcrumb is not a retired Go file":    {breadcrumb: "future"},
		"success: symlink is not a retired Go file":              {breadcrumb: "symlink"},
		"success: absent files are silent":                       {},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := docCliTNewFixture(t, docCliTOptions{stateDirOverride: tc.stateOverride})
			if err := os.Remove(f.legacyHome); err != nil {
				t.Fatal(err)
			}
			baselineCode, ok := docCliTRun(t, t.Context(), f.call())
			if !ok {
				return
			}
			baselineLog := f.log.String()
			var files, want []string
			if tc.launchers {
				for name, role := range map[string]string{"model-gateway.js": "command", "update.js": "update"} {
					image, err := os.ReadFile(filepath.Join("..", "..", "selfinstall", "testdata", "go-0.57.0-"+role+"-launcher.js"))
					if err != nil {
						t.Fatal(err)
					}
					launcher := filepath.Join(f.legacyHome, name)
					docCliTWriteFile(t, launcher, string(image), 0o600)
					files = append(files, launcher)
					want = append(want, doctorRetiredCompatibilityLine(launcher))
				}
			}
			if tc.breadcrumb != "" {
				catalogDir := f.gatewayHome
				switch tc.breadcrumb {
				case "active":
					catalogDir = f.stateDir
				case "node":
					catalogDir = f.legacyHome
				case "unknown":
					catalogDir = filepath.Join(f.root, "unrelated-state")
				}
				breadcrumb := filepath.Join(f.home, ".claude", "toolshed", "registry", "model-gateway.json")
				body := fmt.Sprintf("{\"schemaVersion\":1,\"name\":\"model-gateway\",\"version\":\"0.57.0\",\"root\":%q,\"capabilities\":[\"model-catalog\"],\"catalog\":{\"path\":%q,\"schemaVersion\":4}}\n", filepath.Join(f.root, "plugin"), filepath.Join(catalogDir, "catalog.json"))
				switch tc.breadcrumb {
				case "malformed":
					body = "not JSON\n"
				case "future":
					body = strings.Replace(body, `"schemaVersion":1`, `"schemaVersion":2`, 1)
				}
				if tc.breadcrumb == "symlink" {
					target := filepath.Join(f.root, "external-breadcrumb")
					docCliTWriteFile(t, target, body, 0o600)
					if err := os.MkdirAll(filepath.Dir(breadcrumb), 0o700); err != nil {
						t.Fatal(err)
					}
					if err := os.Symlink(target, breadcrumb); err != nil {
						t.Fatal(err)
					}
					files = append(files, target)
				} else {
					docCliTWriteFile(t, breadcrumb, body, 0o600)
				}
				files = append(files, breadcrumb)
				if tc.breadcrumb == "default" || tc.breadcrumb == "active" {
					want = append(want, doctorRetiredCompatibilityLine(breadcrumb))
				}
			}
			snaps := docCliTTakeSnaps(t, files...)
			identities := make(map[string]os.FileInfo, len(files))
			for _, file := range files {
				info, err := os.Lstat(file)
				if err != nil {
					t.Fatal(err)
				}
				identities[file] = info
			}

			code, ok := docCliTRun(t, t.Context(), f.call())
			if !ok {
				return
			}
			if code != baselineCode {
				t.Errorf("doctor exit = %d, want unchanged status %d", code, baselineCode)
			}
			log := strings.TrimPrefix(f.log.String(), baselineLog)
			var got []string
			for line := range strings.SplitSeq(log, "\n") {
				if strings.Contains(line, "is a retired compatibility file") {
					_, quoted, _ := strings.Cut(line, `"`)
					got = append(got, `"`+quoted)
				}
			}
			slices.Sort(want)
			slices.Sort(got)
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("retired file findings (-want +got):\n%s\nreport:\n%s", diff, log)
			}
			if strings.Contains(log, "is the Node plugin's launcher") || strings.Contains(log, "is not the trampoline") {
				t.Errorf("doctor misclassified compatibility files as Node launchers:\n%s", log)
			}
			docCliTAssertSnapsUnchanged(t, snaps)
			for file, before := range identities {
				if after, err := os.Lstat(file); err != nil || !os.SameFile(before, after) {
					t.Errorf("doctor replaced %s: %v, %v", file, after, err)
				}
			}
		})
	}
}

func doctorRetiredCompatibilityLine(path string) string {
	return fmt.Sprintf("%q is a retired compatibility file; you can delete it once no settings file names it.", path)
}
