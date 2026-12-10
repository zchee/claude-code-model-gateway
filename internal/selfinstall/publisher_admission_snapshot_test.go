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
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/paths"
)

func TestPublisherUsesAdmittedRegistries(t *testing.T) {
	const clean = `{"plugins":{}}` + " "
	const otherClean = `{"plugins":{}}` + "\t"
	alternateCache := func(h *cpeTHome) string {
		return filepath.Join(h.root, "other-cache", filepath.Base(h.cacheRegistry))
	}
	tests := map[string]struct {
		configAbsent bool
		prepare      func(*testing.T, *cpeTHome)
		change       func(*testing.T, *cpeTHome)
	}{
		"success: unchanged registries": {},
		"error: identical config registry at a new inode": {
			change: func(t *testing.T, h *cpeTHome) {
				before := cpeTStat(t, h.configRegistry)
				replaceRegistryFixture(t, h.configRegistry, clean)
				after := cpeTStat(t, h.configRegistry)
				if before.Dev != after.Dev || before.Inode == after.Inode || before.Mode != after.Mode ||
					before.Digest != after.Digest || !before.ModTime.Equal(cpeTAged) || !after.ModTime.Equal(cpeTAged) {
					t.Fatal("fixture must change only registry identity while preserving bytes, mode and fixed mtime")
				}
			},
		},
		"error: config registry replaced by a Node registration": {
			change: func(t *testing.T, h *cpeTHome) {
				replaceRegistryFixture(t, h.configRegistry, cpeTRegistryLegacy)
			},
		},
		"error: a previously absent config registry appears": {
			configAbsent: true,
			change: func(t *testing.T, h *cpeTHome) {
				h.placeRegistry(t, h.configRegistry, cpeTRegistry{data: clean})
			},
		},
		"error: the lookup switches between hard links to one clean registry": {
			prepare: func(t *testing.T, h *cpeTHome) {
				other := alternateCache(h)
				sinsTMkdir(t, filepath.Dir(other), 0o700)
				if err := os.Link(h.cacheRegistry, other); err != nil {
					t.Fatal(err)
				}
			},
			change: func(t *testing.T, h *cpeTHome) {
				other := alternateCache(h)
				if got, want := cpeTStat(t, other), cpeTStat(t, h.cacheRegistry); got != want {
					t.Fatalf("alternate registry must name the same unchanged inode: %+v vs %+v", got, want)
				}
				h.env["CLAUDE_CODE_PLUGIN_CACHE_DIR"] = filepath.Dir(other)
			},
		},
		"error: registry bytes change in place at the same size, inode, mode and mtime": {
			change: func(t *testing.T, h *cpeTHome) {
				before := cpeTStat(t, h.configRegistry)
				beforeBytes, err := os.ReadFile(h.configRegistry)
				if err != nil {
					t.Fatal(err)
				}
				if len(beforeBytes) != len(otherClean) {
					t.Fatalf("fixture registry byte lengths differ: %d vs %d", len(beforeBytes), len(otherClean))
				}
				sinsTWrite(t, h.configRegistry, []byte(otherClean), 0o600)
				if err := os.Chtimes(h.configRegistry, cpeTAged, cpeTAged); err != nil {
					t.Fatal(err)
				}
				after := cpeTStat(t, h.configRegistry)
				if before.Dev != after.Dev || before.Inode != after.Inode || before.Mode != after.Mode ||
					before.Digest == after.Digest || !before.ModTime.Equal(after.ModTime) {
					t.Fatal("fixture must change registry bytes without replacing its inode or metadata")
				}
			},
		},
		"error: registry mode changes without replacing the file": {
			change: func(t *testing.T, h *cpeTHome) {
				if err := os.Chmod(h.configRegistry, 0o400); err != nil {
					t.Fatal(err)
				}
			},
		},
		"error: admitted registry disappears": {
			change: func(t *testing.T, h *cpeTHome) {
				if err := os.Remove(h.configRegistry); err != nil {
					t.Fatal(err)
				}
			},
		},
		"error: the admitted cache gains Node while the lookup points to a clean cache": {
			change: func(t *testing.T, h *cpeTHome) {
				otherCache := filepath.Join(h.root, "other-cache", filepath.Base(h.cacheRegistry))
				h.placeRegistry(t, otherCache, cpeTRegistry{data: clean})
				replaceRegistryFixture(t, h.cacheRegistry, cpeTRegistryLegacy)
				h.env["CLAUDE_CODE_PLUGIN_CACHE_DIR"] = filepath.Dir(otherCache)
			},
		},
	}
	for name, tt := range tests {
		for _, publisher := range []string{"PublishCommand", "PublishSessionStart"} {
			t.Run(name+"/"+publisher, func(t *testing.T) {
				h := cpeTNewHome(t)
				h.placeRegistry(t, h.cacheRegistry, cpeTRegistry{data: clean})
				// Keep the configuration binding present even when its registry is absent.
				sinsTMkdir(t, filepath.Dir(h.configRegistry), 0o700)
				if !tt.configAbsent {
					h.placeRegistry(t, h.configRegistry, cpeTRegistry{data: clean})
					sinsTWrite(t, h.breadcrumb, []byte("{\"schemaVersion\":1,\"name\":\"model-gateway\"}\n"), 0o600)
				}
				if tt.prepare != nil {
					tt.prepare(t, h)
				}
				cpeTAge(t, h.root)
				_ = publishFromAdmission(t, h, publisher, tt.change)
			})
		}
	}
}

func replaceRegistryFixture(t *testing.T, path, data string) {
	t.Helper()
	staged := path + ".replacement"
	sinsTWrite(t, staged, []byte(data), 0o600)
	if err := os.Chtimes(staged, cpeTAged, cpeTAged); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(staged, path); err != nil {
		t.Fatal(err)
	}
}

func TestPublisherRereadsAdmittedHistory(t *testing.T) {
	tests := map[string]struct {
		history cpeTHistory
	}{
		"success: unchanged committed history": {},
		"error: history rolls back":            {history: cpeTRolledBack},
		"error: an unfinished journal appears": {history: cpeTPending},
		"error: a malformed journal appears":   {history: cpeTInvalid},
	}
	for name, tt := range tests {
		for _, publisher := range []string{"PublishCommand", "PublishSessionStart"} {
			t.Run(name+"/"+publisher, func(t *testing.T) {
				h := cpeTNewHome(t)
				cpeTPlaceHistory(t, h.gatewayHome, cpeTCommitted)
				cpeTAge(t, h.root)

				var change func(*testing.T, *cpeTHome)
				if tt.history != cpeTNoHistory {
					change = func(t *testing.T, h *cpeTHome) {
						cpeTPlaceHistory(t, h.gatewayHome, tt.history)
					}
				}
				err := publishFromAdmission(t, h, publisher, change)
				if change == nil || err == nil {
					return
				}
				// Ask admission about the same history after the first operation has released the lock.
				admissionErr := WithEligibleHome(t.Context(), h.resolver(), func(context.Context) error {
					t.Fatal("fixture: admission accepted changed history")
					return nil
				})
				if tt.history != cpeTInvalid {
					cpeTCheckRefusal(t, "admission with changed history", admissionErr)
					cpeTCheckRefusal(t, publisher, err)
					return
				}
				for _, historyErr := range []error{admissionErr, err} {
					h.checkInput(t, publisher, historyErr, cpeTInputHistory)
					if historyErr == nil || !strings.Contains(historyErr.Error(), "does not end in an LF") {
						t.Errorf("malformed history diagnostic = %v; want its truncated-manifest cause", historyErr)
					}
				}
			})
		}
	}
}

func TestPublisherReadsHistoryAfterResolvingRegistries(t *testing.T) {
	tests := map[string]struct{ sessionStart bool }{
		"error: command publication observes the rollback":       {},
		"error: session-start publication observes the rollback": {sessionStart: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			cpeTPlaceHistory(t, h.gatewayHome, cpeTCommitted)
			p := legacyTestPluginPublication(h)
			var armed bool
			var before map[string]cpeTEntry
			r := paths.New(func(key string) (string, bool) {
				// Arm inside locked admission, then change history on the first publication-time registry lookup.
				if armed && key == "CLAUDE_CODE_PLUGIN_CACHE_DIR" {
					armed = false
					cpeTPlaceHistory(t, h.gatewayHome, cpeTRolledBack)
					before = cpeTTree(t, h.root)
				}
				value, ok := h.env[key]
				return value, ok
			}, func() (string, error) { return h.home, nil }, func() (string, error) { return h.root, nil })
			err := WithEligibleHome(t.Context(), r, func(ctx context.Context) error {
				armed = true
				if tt.sessionStart {
					_, err := PublishSessionStart(ctx, r, p)
					return err
				}
				return PublishCommand(ctx, r, p)
			})
			if before == nil {
				t.Fatalf("publisher never resolved the registry after locked admission: %v", err)
			}
			cpeTCheckRefusal(t, "publication after rollback", err)
			cpeTUnchanged(t, "publication after rollback", h.root, before)
		})
	}
}

func publishFromAdmission(t *testing.T, h *cpeTHome, publisher string, change func(*testing.T, *cpeTHome)) error {
	t.Helper()
	p, r := legacyTestPluginPublication(h), h.resolver()
	var before map[string]cpeTEntry
	var result SessionStartResult
	err := WithEligibleHome(t.Context(), r, func(ctx context.Context) error {
		// The synchronous callback begins after locked admission. Change the fixture here so
		// publication sees the later state without relying on a concurrent writer or a sleep.
		if change != nil {
			change(t, h)
		}
		for _, path := range []string{h.launcher, h.updater} {
			if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("fixture: launcher %s must be absent before publication, lstat = %v", path, err)
			}
		}
		before = cpeTTree(t, h.root)
		if publisher == "PublishCommand" {
			return PublishCommand(ctx, r, p)
		}
		var err error
		result, err = PublishSessionStart(ctx, r, p)
		return err
	})
	if before == nil {
		t.Fatalf("publication was not reached after locked admission: %v", err)
	}
	if change != nil {
		if err == nil || result.BreadcrumbWritten {
			t.Errorf("%s = %+v, %v; want refusal before writing any image", publisher, result, err)
		}
		cpeTUnchanged(t, publisher, h.root, before)
		return err
	}
	if err != nil {
		t.Fatalf("%s with unchanged inputs: %v", publisher, err)
	}
	if publisher != "PublishCommand" {
		if !result.BreadcrumbWritten {
			t.Errorf("%s did not write a breadcrumb: %+v", publisher, result)
		}
		assertRacePublicationImages(t, h, p)
		return nil
	}
	command, _ := h.goImages(t)
	assertRaceImage(t, command)
	for _, path := range []string{h.updater, h.breadcrumb} {
		rel, err := filepath.Rel(h.root, path)
		if err != nil {
			t.Fatal(err)
		}
		if want, ok := before[rel]; ok {
			if diff := gocmp.Diff(want, cpeTStat(t, path)); diff != "" {
				t.Errorf("%s changed %s (-before +after):\n%s", publisher, path, diff)
			}
		} else if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s = %v after %s; want absent", path, err, publisher)
		}
	}
	return nil
}
