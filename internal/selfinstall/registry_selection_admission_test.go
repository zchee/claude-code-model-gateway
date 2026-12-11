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

//go:build darwin || linux

package selfinstall

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
)

func TestGoStateInitializationRechecksRegistrySelection(t *testing.T) {
	const cacheKey = "CLAUDE_CODE_PLUGIN_CACHE_DIR"
	const cleanRegistry = `{"plugins":{}}`
	tests := map[string]struct {
		linked, add, remove, swap, hardlink bool
	}{
		"success: unchanged selection":                                           {},
		"success: unchanged selection under linked config":                       {linked: true},
		"error: selection gains a clean cache registry":                          {add: true},
		"error: selection loses the cache registry under linked config":          {linked: true, remove: true},
		"error: selection changes to a hard link to the same clean registry":     {swap: true, hardlink: true},
		"error: selection changes to another clean registry under linked config": {linked: true, swap: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := racePublicationHome(t, tc.linked)
			h.placeRegistry(t, h.cacheRegistry, cpeTRegistry{data: cleanRegistry})
			h.placeRegistry(t, h.configRegistry, cpeTRegistry{data: cleanRegistry})
			cacheDir := filepath.Dir(h.cacheRegistry)
			if tc.add {
				delete(h.env, cacheKey)
			}
			otherCache := filepath.Join(h.root, "other-cache", filepath.Base(h.cacheRegistry))
			if tc.swap {
				if tc.hardlink {
					sinsTMkdir(t, filepath.Dir(otherCache), 0o700)
					if err := os.Link(h.cacheRegistry, otherCache); err != nil {
						t.Fatal(err)
					}
				} else {
					h.placeRegistry(t, otherCache, cpeTRegistry{data: cleanRegistry})
				}
			}
			before := cpeTTree(t, h.root)
			r := h.resolver()
			err := WithEligibleHome(t.Context(), r, func(ctx context.Context) error {
				switch {
				case tc.add:
					h.env[cacheKey] = cacheDir
				case tc.remove:
					delete(h.env, cacheKey)
				case tc.swap:
					h.env[cacheKey] = filepath.Dir(otherCache)
				}
				return cpeTInitializeGoState(ctx, r)
			})
			if tc.add || tc.remove || tc.swap {
				if !errors.Is(err, configanchor.ErrChanged) {
					t.Errorf("initialize Go state = %v; want changed registry selection", err)
				}
				cpeTUnchanged(t, "changed registry selection", h.root, before)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			goHome, err := r.GoGatewayHome()
			if err != nil {
				t.Fatal(err)
			}
			if info, err := os.Lstat(goHome); err != nil || !info.IsDir() || info.Mode().Perm() != 0o700 {
				t.Errorf("Go state directory = %v, %v; want real mode 0700 directory", info, err)
			}
			for _, path := range []string{h.gatewayHome, h.breadcrumb} {
				if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("compatibility path %s = %v; want absent", path, err)
				}
			}
		})
	}
}
