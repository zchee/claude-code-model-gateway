// Copyright 2026 The claude-model-gateway Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//     http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build unix

package selfinstall

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/migrate"
)

func TestCheckLegacyClassifiesOldLauncherNames(t *testing.T) {
	tests := map[string]struct {
		entry   string
		wantErr string
		legacy  bool
	}{
		"success: absent":             {},
		"success: retired own file":   {entry: "retired"},
		"error: pinned Node file":     {entry: "node", legacy: true},
		"error: other role's Go file": {entry: "swapped", wantErr: "unrecognized launcher image"},
		"error: one byte differs":     {entry: "corrupt", wantErr: "unrecognized launcher image"},
		"error: wrong mode":           {entry: "mode", wantErr: "permission denied"},
		"error: symlink":              {entry: "symlink", wantErr: "not a linked regular file"},
		"error: nonregular entry":     {entry: "directory", wantErr: "not a linked regular file"},
	}
	roles := map[string]struct{ name, role, other string }{
		"success: command role": {name: "model-gateway.js", role: "command", other: "update"},
		"success: updater role": {name: "update.js", role: "update", other: "command"},
	}
	for roleName, role := range roles {
		t.Run(roleName, func(t *testing.T) {
			for name, tc := range tests {
				t.Run(name, func(t *testing.T) {
					h := racePublicationHome(t, true)
					sinsTMkdir(t, h.gatewayHome, 0o700)
					path := filepath.Join(h.gatewayHome, role.name)
					mode := fs.FileMode(0o600)
					fixture := "go-0.57.0-" + role.role + "-launcher.js"
					switch tc.entry {
					case "node":
						fixture = "node-" + role.role + "-launcher.js"
					case "swapped":
						fixture = "go-0.57.0-" + role.other + "-launcher.js"
					case "mode":
						mode = 0o640
					}
					switch tc.entry {
					case "":
					case "directory":
						sinsTMkdir(t, path, 0o700)
					default:
						body, err := os.ReadFile(filepath.Join("testdata", fixture))
						if err != nil {
							t.Fatal(err)
						}
						if tc.entry == "corrupt" {
							body[len(body)-1] = ' '
						}
						if tc.entry == "symlink" {
							target := filepath.Join(h.root, "otherwise valid")
							sinsTWrite(t, target, body, mode)
							if err := os.Symlink(target, path); err != nil {
								t.Fatal(err)
							}
						} else {
							sinsTWrite(t, path, body, mode)
						}
					}

					err := CheckLegacy(t.Context(), h.resolver())
					switch {
					case tc.legacy:
						if !errors.Is(err, migrate.ErrLegacy) || err.Error() != migrate.LegacyInstallationMessage {
							t.Fatalf("CheckLegacy() = %v, want legacy refusal", err)
						}
						cause, more := FormatLegacyCause(err)
						if diff := gocmp.Diff(fmt.Sprintf("%q is the Node plugin's launcher", path), cause); diff != "" || more {
							t.Errorf("legacy cause (-want +got):\n%s; more=%v", diff, more)
						}
					case tc.wantErr != "":
						if err == nil || errors.Is(err, migrate.ErrLegacy) || !strings.Contains(err.Error(), tc.wantErr) || !strings.Contains(err.Error(), path) {
							t.Errorf("CheckLegacy() = %v, want a nonlegacy error naming %s and %q", err, path, tc.wantErr)
						}
					case err != nil:
						t.Errorf("CheckLegacy() = %v, want nil", err)
					}
					if tc.entry == "retired" {
						if kind, err := RecognizeLauncher(path); err != nil || kind != "retired" {
							t.Errorf("RecognizeLauncher() = %q, %v; want retired", kind, err)
						}
					}
				})
			}
		})
	}
}
