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

//go:build unix

package selfinstall

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// cpeTAged is the modification time every fixture entry is given before a row observes it, so that a rewrite with
// the same bytes within the file system's coarse timestamp tick still shows.
var cpeTAged = time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC)

// cpeTAge gives every entry below root, root included and symbolic links excluded, the aged modification time.
func cpeTAge(t *testing.T, root string) {
	t.Helper()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.Type()&fs.ModeSymlink != 0 {
			return err
		}
		return os.Chtimes(path, cpeTAged, cpeTAged)
	})
	if err != nil {
		t.Fatalf("age %s: %v", root, err)
	}
}

func TestCommandLauncherAdmission(t *testing.T) {
	tests := map[string]struct {
		command     cpeTImage
		mode        fs.FileMode
		nodeUpdater bool
		legacy      bool
	}{
		"error: identical bytes with mode 0644":           {command: cpeTGoCommand, mode: 0o644},
		"error: identical bytes with mode 0700":           {command: cpeTGoCommand, mode: 0o700},
		"error: identical bytes with mode 0400":           {command: cpeTGoCommand, mode: 0o400},
		"error: Node launcher after a commit":             {command: cpeTNodeCommand, legacy: true},
		"error: partial Go bytes":                         {command: cpeTGoCommandPart},
		"error: Node updater and registry after a commit": {nodeUpdater: true, legacy: true},
		"error: symlinked command after a commit":         {command: cpeTLinkToGoCommand},
		"error: directory at the command name":            {command: cpeTDirectory},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			cpeTPlaceHistory(t, h.gatewayHome, cpeTCommitted)
			h.place(t, h.launcher, tc.command)
			if tc.mode != 0 {
				if err := os.Chmod(h.launcher, tc.mode); err != nil {
					t.Fatal(err)
				}
			}
			if tc.nodeUpdater {
				h.place(t, h.updater, cpeTNodeUpdater)
				h.placeRegistry(t, h.cacheRegistry, cpeTRegistry{data: cpeTRegistryLegacy})
			}
			before := cpeTTree(t, h.root)
			err := CheckLegacy(t.Context(), h.resolver())
			if tc.legacy {
				cpeTCheckRefusal(t, "admission", err)
			} else {
				h.checkInput(t, "admission", err, cpeTInputLauncher)
			}
			cpeTUnchanged(t, "admission", h.root, before)
		})
	}
}
