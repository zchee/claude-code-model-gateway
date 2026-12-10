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
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/migrate"
)

func TestSessionStartRefusesExistingUpdaterBeforeCreatingCommand(t *testing.T) {
	tests := map[string]struct{ updater cpeTImage }{
		"error: pinned Node updater": {updater: cpeTNodeUpdater},
		"error: unknown updater":     {updater: cpeTUnknown},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			sinsTMkdir(t, h.gatewayHome, 0o700)
			r, p := h.resolver(), legacyTestPluginPublication(h)
			var before map[string]cpeTEntry
			var res SessionStartResult
			// Admit and lock the clean home first. A writer ignoring the home flock leaves a conflicting
			// updater before either publication slot is inspected, so the command must never be created.
			err := WithEligibleHome(t.Context(), r, func(ctx context.Context) error {
				h.place(t, h.updater, tt.updater)
				cpeTAge(t, h.root)
				before = cpeTTree(t, h.root)
				var err error
				res, err = PublishSessionStart(ctx, r, p)
				return err
			})
			if before == nil {
				t.Fatalf("clean home did not reach the publication callback: %v", err)
			}
			if err == nil || res.BreadcrumbWritten {
				t.Errorf("publication = %+v, %v; want refusal and no breadcrumb", res, err)
			}
			if _, err := os.Lstat(h.launcher); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("command launcher exists after updater conflict: lstat = %v", err)
			}
			cpeTUnchanged(t, "updater refusal before command publication", h.root, before)
		})
	}
}

func legacyTestPluginPublication(h *cpeTHome) Publication {
	p := h.publication()
	p.PluginRoot = filepath.Join(h.root, "plugin")
	p.Manifest = []byte(`{"name":"model-gateway","version":"` + cpeTVersion + `"}`)
	p.CatalogPath = filepath.Join(h.stateOverride, "catalog.json")
	return p
}

func TestPublisherRefusesNodeEvidenceWithHistory(t *testing.T) {
	tests := map[string]struct {
		launcher, updater cpeTImage
		cache, config     cpeTRegistry
		wantInput         string
		wantLegacy        bool
	}{
		"success: both exact Go images leave the home eligible": {launcher: cpeTGoCommand, updater: cpeTGoUpdater},
		"error: pinned Node command alone":                      {launcher: cpeTNodeCommand, wantLegacy: true},
		"error: pinned Node updater alone":                      {updater: cpeTNodeUpdater, wantLegacy: true},
		"error: former Go command alone":                        {launcher: cpeTFormerGoCommand, wantInput: cpeTInputLauncher},
		"error: former Go updater alone":                        {updater: cpeTFormerGoUpdater, wantInput: cpeTInputUpdater},
		"error: unknown command alone":                          {launcher: cpeTUnknown, wantInput: cpeTInputLauncher},
		"error: unknown updater alone":                          {updater: cpeTUnknown, wantInput: cpeTInputUpdater},
		"error: command cannot be read as a regular file":       {launcher: cpeTDirectory, wantInput: cpeTInputLauncher},
		"error: updater cannot be read as a regular file":       {updater: cpeTDirectory, wantInput: cpeTInputUpdater},
		"error: symlinked command is not followed":              {launcher: cpeTLinkToGoCommand, wantInput: cpeTInputLauncher},
		"error: symlinked updater is not followed":              {updater: cpeTLinkToGoUpdater, wantInput: cpeTInputUpdater},
		"error: registered Node without any scripts in cache":   {cache: cpeTRegistry{data: cpeTRegistryLegacy}, wantLegacy: true},
		"error: registered Node without any scripts in config":  {config: cpeTRegistry{data: cpeTRegistryLegacy}, wantLegacy: true},
		"error: malformed cache registry":                       {cache: cpeTRegistry{data: cpeTRegistryTruncated}, wantInput: cpeTInputCache},
		"error: malformed config registry":                      {config: cpeTRegistry{data: cpeTRegistryTruncated}, wantInput: cpeTInputConfig},
	}
	layouts := []struct {
		name     string
		history  cpeTHistory
		goHome   bool
		noLegacy bool
	}{
		{"legacy only", cpeTNoHistory, false, false},
		{"legacy only with a commit", cpeTCommitted, false, false},
		{"both homes", cpeTNoHistory, true, false},
		{"both homes with a legacy commit", cpeTCommitted, true, false},
		{"legacy directory absent", cpeTNoHistory, false, true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			for _, layout := range layouts {
				if layout.noLegacy && tt.config.data != cpeTRegistryLegacy {
					continue // Only the registry-only row exercises the absent legacy directory.
				}
				t.Run(layout.name, func(t *testing.T) {
					h := cpeTNewHome(t)
					if !layout.noLegacy {
						sinsTMkdir(t, h.gatewayHome, 0o700)
					}
					cpeTPlaceHistory(t, h.gatewayHome, layout.history)
					h.place(t, h.launcher, tt.launcher)
					h.place(t, h.updater, tt.updater)
					h.placeRegistry(t, h.cacheRegistry, tt.cache)
					h.placeRegistry(t, h.configRegistry, tt.config)
					if layout.goHome {
						goHome := filepath.Join(h.home, ".claude", "claude-model-gateway")
						sinsTWrite(t, filepath.Join(goHome, "bin", "model-gateway"), []byte("stable canary\n"), 0o755)
						// Even invalid history at the Go child cannot veto an eligible legacy observation.
						cpeTPlaceHistory(t, goHome, cpeTInvalid)
					}
					sinsTWrite(t, filepath.Join(h.home, ".claude", "settings.json"), []byte("{}\n"), 0o600)
					sinsTWrite(t, h.breadcrumb, []byte("{}\n"), 0o600)
					cpeTAge(t, h.root)
					before := cpeTTree(t, h.root)
					r := h.resolver()

					allowed, err := Eligible(r)
					wantAllowed := !tt.wantLegacy && tt.wantInput == ""
					if allowed != wantAllowed || (err != nil) != (tt.wantInput != "") {
						t.Errorf("Eligible() = %v, %v; want allow=%v, error=%v", allowed, err, wantAllowed, tt.wantInput != "")
					}
					if tt.wantInput != "" {
						h.checkInput(t, "Eligible()", err, tt.wantInput)
					}
					cpeTUnchanged(t, "read-only eligibility", h.root, before)

					ran := false
					err = WithEligibleHome(t.Context(), r, func(context.Context) error {
						ran = true
						return nil
					})
					if diff := gocmp.Diff(wantAllowed, ran); diff != "" {
						t.Errorf("authorization callback (-want +got):\n%s", diff)
					}
					switch {
					case tt.wantInput != "":
						if _, ok := errors.AsType[*fs.PathError](err); !ok {
							t.Errorf("WithEligibleHome() = %v; want an input error", err)
						}
						h.checkInput(t, "WithEligibleHome()", err, tt.wantInput)
					case tt.wantLegacy:
						if !errors.Is(err, migrate.ErrLegacy) {
							t.Errorf("WithEligibleHome() = %v; want ErrLegacy", err)
						}
					case err != nil:
						t.Errorf("WithEligibleHome() = %v", err)
					}
					cpeTUnchanged(t, "authorization", h.root, before)
				})
			}
		})
	}
}
