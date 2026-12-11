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
	"errors"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

// bndTRegistryVariable is the environment variable that only the plugin-registry path lookup reads.
const bndTRegistryVariable = "CLAUDE_CODE_PLUGIN_CACHE_DIR"

// bndTResolver resolves paths from env alone, like sinsTResolver, and calls onRegistryLookup each time the
// plugin-registry path lookup reads its cache variable.
func bndTResolver(env map[string]string, onRegistryLookup func()) paths.Resolver {
	lookup := func(key string) (string, bool) {
		if key == bndTRegistryVariable {
			onRegistryLookup()
		}
		value, ok := env[key]
		return value, ok
	}
	home := func() (string, error) { return "", errors.New("no account home lookup in tests") }
	return paths.New(lookup, home, func() (string, error) { return "/", nil })
}

func TestLegacyHistoryVetoSkipsRegistryLookup(t *testing.T) {
	tests := map[string]struct{}{"error: rolled-back history stops before resolving the registries": {}}
	for name := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			cpeTPlaceHistory(t, h.gatewayHome, cpeTRolledBack)
			h.placeRegistry(t, h.cacheRegistry, cpeTRegistry{data: `{"plugins":{"model-gateway@eigenwise-toolshed":[{"installPath":"/installs/node"}]}}`})
			var lookups int
			r := bndTResolver(h.env, func() { lookups++ })
			if err := CheckLegacy(t.Context(), r); !errors.Is(err, migrate.ErrLegacy) {
				t.Errorf("CheckLegacy() = %v; want legacy refusal", err)
			}
			if diff := gocmp.Diff(0, lookups); diff != "" {
				t.Errorf("registry resolver calls (-want +got):\n%s", diff)
			}
		})
	}
}

func TestLegacyRegistryErrorPrecedence(t *testing.T) {
	tests := map[string]struct{}{"error: first registry's malformed root wins over the second registry's malformed plugins": {}}
	for name := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			h.placeRegistry(t, h.cacheRegistry, cpeTRegistry{data: cpeTRegistryNotObject})
			h.placeRegistry(t, h.configRegistry, cpeTRegistry{data: cpeTRegistryPluginsArray})
			err := CheckLegacy(t.Context(), h.resolver())
			if err == nil {
				t.Fatal("CheckLegacy() succeeded despite a malformed first registry")
			}
			want := "verify " + h.cacheRegistry + ": plugin registry root is not a JSON object"
			if diff := gocmp.Diff(want, err.Error()); diff != "" {
				t.Errorf("registry error (-want +got):\n%s", diff)
			}
		})
	}
}

// bndTFixture is a home whose configuration directory holds the Go directory and no compatibility directory.
type bndTFixture struct {
	root, home string
	gateway    string // the Go directory, by its lexical path below the home
	legacy     string // the compatibility directory, by its lexical path below the home
}

// bndTMkdir creates one directory with exactly mode 0700, whatever the creation mask.
func bndTMkdir(path string) error {
	if err := os.Mkdir(path, 0o700); err != nil {
		return err
	}
	return os.Chmod(path, 0o700)
}

// TestBootstrapHomeAdoptsDirectoryCreatedDuringPrecheck changes the home while BootstrapHome decides the legacy
// evidence read-only, at the plugin-registry path lookup that decision makes, as a cooperating command that creates
// the compatibility directory at that moment would. A directory that was absent and is now present is adopted by a
// fresh observation and the bootstrap succeeds; the same retry still refuses a replaced Go directory or a retargeted
// configuration link with the changed-binding error, and decides a Node launcher found in the new directory as the
// legacy installation. A refusal creates nothing.
func TestBootstrapHomeAdoptsDirectoryCreatedDuringPrecheck(t *testing.T) {
	type outcome int
	const (
		adopted outcome = iota
		changed
		legacyInstallation
	)
	tests := map[string]struct {
		linked bool
		change func(f bndTFixture) error
		want   outcome
	}{
		"success: a compatibility directory created during the precheck is adopted": {
			change: func(f bndTFixture) error { return bndTMkdir(f.legacy) },
			want:   adopted,
		},
		"success: a compatibility directory created through a linked configuration directory is adopted": {
			linked: true,
			change: func(f bndTFixture) error { return bndTMkdir(f.legacy) },
			want:   adopted,
		},
		"error: a Go directory replaced by a renamed directory is refused as changed": {
			change: func(f bndTFixture) error {
				replacement := filepath.Join(f.root, "replacement")
				if err := bndTMkdir(replacement); err != nil {
					return err
				}
				if err := os.Rename(f.gateway, filepath.Join(f.root, "replaced")); err != nil {
					return err
				}
				return os.Rename(replacement, f.gateway)
			},
			want: changed,
		},
		"error: a retargeted configuration link is refused as changed": {
			linked: true,
			change: func(f bndTFixture) error {
				storage := filepath.Join(f.root, "other-storage")
				if err := bndTMkdir(storage); err != nil {
					return err
				}
				if err := bndTMkdir(filepath.Join(storage, paths.GoGatewayDirName)); err != nil {
					return err
				}
				next := filepath.Join(f.home, ".claude.next")
				if err := os.Symlink("../other-storage", next); err != nil {
					return err
				}
				return os.Rename(next, filepath.Join(f.home, ".claude"))
			},
			want: changed,
		},
		"error: a Node launcher in the new compatibility directory is the legacy installation": {
			change: func(f bndTFixture) error {
				if err := bndTMkdir(f.legacy); err != nil {
					return err
				}
				path := filepath.Join(f.legacy, commandLauncherName)
				if err := os.WriteFile(path, nodeCommandLauncherImage, 0o600); err != nil {
					return err
				}
				return os.Chmod(path, 0o600)
			},
			want: legacyInstallation,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// A linked configuration directory is observed only through a trusted route, which the package's
			// linked fixture provides; its unlinked form is a home below the test's temporary directory.
			h := racePublicationHome(t, tt.linked)
			f := bndTFixture{
				root:    h.root,
				home:    h.home,
				gateway: filepath.Join(h.home, ".claude", paths.GoGatewayDirName),
				legacy:  filepath.Join(h.home, ".claude", paths.LegacyGatewayDirName),
			}
			if !tt.linked {
				sinsTMkdir(t, filepath.Join(f.home, ".claude"), 0o700)
			}
			sinsTMkdir(t, f.gateway, 0o700)
			if _, err := os.Lstat(f.legacy); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("fixture: compatibility directory before the run: Lstat err=%v; want it absent", err)
			}

			var (
				lookups     int
				changeErr   error
				afterChange map[string]sinsTEntry
			)
			resolver := bndTResolver(map[string]string{
				"HOME":               f.home,
				bndTRegistryVariable: filepath.Join(f.root, "plugin-cache"),
			}, func() {
				lookups++
				if lookups != 1 {
					return
				}
				if changeErr = tt.change(f); changeErr == nil {
					afterChange = sinsTTree(t, f.root)
				}
			})

			ctx, release, err := BootstrapHome(t.Context(), resolver)
			defer release()

			if lookups == 0 || changeErr != nil {
				t.Fatalf("fixture: plugin-registry lookups=%d change err=%v; want the change made at the first lookup", lookups, changeErr)
			}
			if diff := gocmp.Diff(afterChange, sinsTTree(t, f.root)); diff != "" {
				t.Errorf("tree after BootstrapHome differs from the tree the change left (-changed +got):\n%s", diff)
			}
			switch tt.want {
			case adopted:
				if err != nil {
					t.Fatalf("BootstrapHome() = %v; want the new compatibility directory adopted", err)
				}
				anchor := configanchor.From(ctx, f.gateway)
				if anchor == nil {
					t.Fatal("BootstrapHome() context scopes no observation of the Go directory")
				}
				if anchor.LegacyGateway() == nil {
					t.Fatal("observation the bootstrap returned holds no compatibility directory")
				}
				held, err := anchor.LegacyGateway().Stat()
				if err != nil {
					t.Fatalf("stat the held compatibility directory: %v", err)
				}
				created, err := os.Stat(f.legacy)
				if err != nil {
					t.Fatalf("stat the created compatibility directory: %v", err)
				}
				if !os.SameFile(held, created) {
					t.Error("observation the bootstrap returned holds a compatibility directory other than the one created")
				}
			case changed:
				if !errors.Is(err, configanchor.ErrChanged) {
					t.Errorf("BootstrapHome() = %v; want the changed-binding refusal", err)
				}
			case legacyInstallation:
				if !errors.Is(err, migrate.ErrLegacy) {
					t.Errorf("BootstrapHome() = %v; want the legacy installation refusal", err)
				}
			}
		})
	}
}
