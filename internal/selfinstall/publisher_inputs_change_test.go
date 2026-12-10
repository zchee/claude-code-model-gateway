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
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/paths"
)

// pubChangeCacheKey is the variable that selects the plugin cache registry, the first registry in search order.
const pubChangeCacheKey = "CLAUDE_CODE_PLUGIN_CACHE_DIR"

// pubChangeCleanRegistry is a registry that registers no plugin.
const pubChangeCleanRegistry = `{"plugins":{}}`

// pubChangeInterval names a stretch of one session-start publication by the file system state that marks it, so that
// a row does not depend on how often or in which order the publisher consults its collaborators.
type pubChangeInterval int

const (
	// pubChangeBeforeSecondLink starts when the command launcher has been linked and lasts while the updater is
	// still absent.
	pubChangeBeforeSecondLink pubChangeInterval = iota
	// pubChangeBeforeBreadcrumb starts when both launchers are linked and the breadcrumb's registry directory exists,
	// and lasts while the breadcrumb is still absent.
	pubChangeBeforeBreadcrumb
)

func (i pubChangeInterval) String() string {
	if i == pubChangeBeforeSecondLink {
		return "after the command link and before the updater link"
	}
	return "after both launcher links and before the breadcrumb"
}

// pubChangeWatch observes a publication through the collaborators the test injects, the resolver's environment lookup
// and the context. The first observation made inside its interval runs act once and records the launchers as they are
// then. Observations may come from any goroutine, so nothing in here fails the test directly: failures are collected
// in errs and reported by the test goroutine once publication has returned.
type pubChangeWatch struct {
	h        *cpeTHome
	interval pubChangeInterval
	act      func() error

	mu       sync.Mutex
	armed    bool
	fired    bool
	captured map[string]cpeTEntry
	errs     []error
}

func newPubChangeWatch(h *cpeTHome, interval pubChangeInterval, act func() error) *pubChangeWatch {
	return &pubChangeWatch{h: h, interval: interval, act: act, armed: true}
}

// observe reports whether the interval has been reached, evaluating it while the watch is armed.
func (w *pubChangeWatch) observe() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.fired || !w.armed || !w.inInterval() {
		return w.fired
	}
	w.fired = true
	if w.act != nil {
		if err := w.act(); err != nil {
			w.errs = append(w.errs, err)
		}
	}
	w.captured = map[string]cpeTEntry{}
	names := []string{w.h.launcher}
	if w.interval == pubChangeBeforeBreadcrumb {
		names = append(names, w.h.updater)
	}
	for _, path := range names {
		entry, err := pubChangeEntry(path)
		if err != nil {
			w.errs = append(w.errs, err)
			continue
		}
		w.captured[path] = entry
	}
	return true
}

func (w *pubChangeWatch) inInterval() bool {
	launcher, updater, breadcrumb := pubChangeExists(w.h.launcher), pubChangeExists(w.h.updater), pubChangeExists(w.h.breadcrumb)
	if w.interval == pubChangeBeforeSecondLink {
		return launcher && !updater
	}
	info, err := os.Lstat(filepath.Dir(w.h.breadcrumb))
	return launcher && updater && !breadcrumb && err == nil && info.IsDir()
}

// disarm stops evaluating the interval. A watch that already fired keeps reporting it.
func (w *pubChangeWatch) disarm() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.armed = false
}

// result returns what the watch saw, for the test goroutine.
func (w *pubChangeWatch) result() (fired bool, captured map[string]cpeTEntry, errs []error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.fired, maps.Clone(w.captured), slices.Clone(w.errs)
}

// resolver resolves paths from admitted until the interval is reached and from changed afterwards; a nil changed
// keeps admitted throughout. Every lookup is an observation.
func (w *pubChangeWatch) resolver(admitted, changed map[string]string) paths.Resolver {
	lookup := func(key string) (string, bool) {
		env := admitted
		if w.observe() && changed != nil {
			env = changed
		}
		value, ok := env[key]
		return value, ok
	}
	home := func() (string, error) { return "", errors.New("no account home lookup in tests") }
	return paths.New(lookup, home, func() (string, error) { return "/", nil })
}

// pubChangeContext makes every Err and Value call on the publication's context an observation of watch. The context
// is the one collaborator the publisher consults inside every interval, before and after a defensive recheck.
type pubChangeContext struct {
	context.Context
	watch *pubChangeWatch
}

func (c pubChangeContext) Err() error {
	c.watch.observe()
	return c.Context.Err()
}

func (c pubChangeContext) Value(key any) any {
	c.watch.observe()
	return c.Context.Value(key)
}

func pubChangeExists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

// pubChangeEntry is cpeTStat for a regular file, returning its failure instead of ending the test.
func pubChangeEntry(path string) (cpeTEntry, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return cpeTEntry{}, err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.Mode().IsRegular() {
		return cpeTEntry{}, fmt.Errorf("%s is not a regular file with a stat_t", path)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return cpeTEntry{}, err
	}
	return cpeTEntry{Mode: info.Mode(), Dev: uint64(st.Dev), Inode: st.Ino, ModTime: info.ModTime(), Digest: sinsTDigest(data)}, nil
}

// pubChangeNames lists the entry names in dir, or nil when dir is absent.
func pubChangeNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

// pubChangeAbsent fails unless path is absent.
func pubChangeAbsent(t *testing.T, what, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("%s %s: lstat = %v; want absent", what, path, err)
	}
}

// pubChangeHome returns a home, linked or not, with both registries clean and the launcher directory present, as the
// neighbouring publication tests arrange it.
func pubChangeHome(t *testing.T, linked bool) *cpeTHome {
	t.Helper()
	h := racePublicationHome(t, linked)
	h.placeRegistry(t, h.cacheRegistry, cpeTRegistry{data: pubChangeCleanRegistry})
	h.placeRegistry(t, h.configRegistry, cpeTRegistry{data: pubChangeCleanRegistry})
	sinsTMkdir(t, h.gatewayHome, 0o700)
	return h
}

// pubChangePublish runs one session-start publication under locked admission with watch observing it, and returns
// once the watch is disarmed.
func pubChangePublish(t *testing.T, h *cpeTHome, watch *pubChangeWatch, r paths.Resolver) (SessionStartResult, error) {
	t.Helper()
	for _, path := range []string{h.launcher, h.updater, filepath.Dir(filepath.Dir(h.breadcrumb))} {
		if pubChangeExists(path) {
			t.Fatalf("fixture: %s must be absent before publication", path)
		}
	}
	p := legacyTestPluginPublication(h)
	var res SessionStartResult
	ctx := pubChangeContext{Context: t.Context(), watch: watch}
	err := cpeTWithEligibleHomeCall(t, ctx, r, func(ctx context.Context) error {
		var err error
		res, err = PublishSessionStart(ctx, r, p)
		return err
	})
	watch.disarm()
	return res, err
}

// pubChangeCheckCaptured fails unless every launcher recorded when the interval was reached is still the same entry:
// the same inode, bytes, mode and modification time.
func pubChangeCheckCaptured(t *testing.T, captured map[string]cpeTEntry) {
	t.Helper()
	for path, want := range captured {
		if diff := gocmp.Diff(want, cpeTStat(t, path)); diff != "" {
			t.Errorf("%s changed after the interval was reached (-then +now):\n%s", path, diff)
		}
	}
}

// pubChangeStats records the registry files a row must leave untouched.
func pubChangeStats(t *testing.T, files []string) []cpeTEntry {
	t.Helper()
	entries := make([]cpeTEntry, 0, len(files))
	for _, path := range files {
		entries = append(entries, cpeTStat(t, path))
	}
	return entries
}

// TestPublisherRechecksRegistrySelection changes only which registry paths the resolver selects, after locked
// admission compared them, while the files at the admitted paths stay inode- and byte-identical. A publisher that
// compares the current selection with the admitted one inside each commit guard refuses at the next commit: the updater
// link when the change lands between the two launcher links, the breadcrumb when it lands after both. A publisher that
// compared the selection once, before the first link, publishes the rest.
func TestPublisherRechecksRegistrySelection(t *testing.T) {
	otherCache := func(h *cpeTHome) string {
		return filepath.Join(h.root, "other-cache", filepath.Base(h.cacheRegistry))
	}
	tests := map[string]struct {
		linked bool
		// selection returns the environment admission sees and the one the resolver answers from once the interval is
		// reached. A nil changed environment is the unchanged control.
		selection func(*testing.T, *cpeTHome) (admitted, changed map[string]string)
	}{
		"success: unchanged selection": {
			selection: func(_ *testing.T, h *cpeTHome) (map[string]string, map[string]string) {
				return maps.Clone(h.env), nil
			},
		},
		"success: unchanged selection under linked config": {
			linked: true,
			selection: func(_ *testing.T, h *cpeTHome) (map[string]string, map[string]string) {
				return maps.Clone(h.env), nil
			},
		},
		"error: a clean cache registry path is added to the selection": {
			selection: func(_ *testing.T, h *cpeTHome) (map[string]string, map[string]string) {
				admitted := maps.Clone(h.env)
				delete(admitted, pubChangeCacheKey)
				return admitted, maps.Clone(h.env)
			},
		},
		"error: the cache registry path is removed from the selection under linked config": {
			linked: true,
			selection: func(_ *testing.T, h *cpeTHome) (map[string]string, map[string]string) {
				changed := maps.Clone(h.env)
				delete(changed, pubChangeCacheKey)
				return maps.Clone(h.env), changed
			},
		},
		"error: the cache path is swapped for a hard link to the same clean registry": {
			selection: func(t *testing.T, h *cpeTHome) (map[string]string, map[string]string) {
				other := otherCache(h)
				sinsTMkdir(t, filepath.Dir(other), 0o700)
				if err := os.Link(h.cacheRegistry, other); err != nil {
					t.Fatal(err)
				}
				changed := maps.Clone(h.env)
				changed[pubChangeCacheKey] = filepath.Dir(other)
				return maps.Clone(h.env), changed
			},
		},
		"error: the cache path is swapped for another clean registry under linked config": {
			linked: true,
			selection: func(t *testing.T, h *cpeTHome) (map[string]string, map[string]string) {
				other := otherCache(h)
				h.placeRegistry(t, other, cpeTRegistry{data: pubChangeCleanRegistry})
				changed := maps.Clone(h.env)
				changed[pubChangeCacheKey] = filepath.Dir(other)
				return maps.Clone(h.env), changed
			},
		},
	}
	for name, tt := range tests {
		for _, interval := range []pubChangeInterval{pubChangeBeforeSecondLink, pubChangeBeforeBreadcrumb} {
			t.Run(fmt.Sprintf("%s/%s", name, interval), func(t *testing.T) {
				h := pubChangeHome(t, tt.linked)
				admitted, changed := tt.selection(t, h)
				registryFiles := []string{h.cacheRegistry, h.configRegistry}
				if other := otherCache(h); pubChangeExists(other) {
					registryFiles = append(registryFiles, other)
				}
				registries := pubChangeStats(t, registryFiles)
				if changed != nil {
					// The row is only meaningful while the two environments select different registry paths.
					selected := func(env map[string]string) []string {
						got, err := sinsTResolver(env).PluginRegistryPaths()
						if err != nil {
							t.Fatal(err)
						}
						return got
					}
					if before, after := selected(admitted), selected(changed); slices.Equal(before, after) {
						t.Fatalf("fixture: both environments select %v", before)
					}
				}

				watch := newPubChangeWatch(h, interval, nil)
				res, err := pubChangePublish(t, h, watch, watch.resolver(admitted, changed))
				fired, captured, errs := watch.result()
				if !fired {
					t.Fatalf("publication never reached the interval %s: %+v, %v", interval, res, err)
				}
				if len(errs) != 0 {
					t.Fatalf("fixture: observing the interval failed: %v", errors.Join(errs...))
				}

				if changed == nil {
					if err != nil || !res.BreadcrumbWritten {
						t.Fatalf("publication with an unchanged selection = %+v, %v; want success and breadcrumb", res, err)
					}
					assertRacePublicationImages(t, h, legacyTestPluginPublication(h))
					pubChangeCheckCaptured(t, captured)
					return
				}
				wantLaunchers := []string{filepath.Base(h.launcher), filepath.Base(h.updater)}
				if interval == pubChangeBeforeSecondLink {
					pubChangeAbsent(t, "updater linked after the registry selection changed:", h.updater)
					wantLaunchers = wantLaunchers[:1]
				}
				pubChangeAbsent(t, "breadcrumb published after the registry selection changed:", h.breadcrumb)
				if err == nil || res.BreadcrumbWritten {
					t.Errorf("publication after the registry selection changed = %+v, %v; want refusal", res, err)
				}
				pubChangeCheckCaptured(t, captured)
				if diff := gocmp.Diff(wantLaunchers, pubChangeNames(t, h.gatewayHome)); diff != "" {
					t.Errorf("launcher directory entries (-want +got):\n%s", diff)
				}
				if names := pubChangeNames(t, filepath.Dir(h.breadcrumb)); len(names) != 0 {
					t.Errorf("breadcrumb directory holds %v; want no entry", names)
				}
				if diff := gocmp.Diff(registries, pubChangeStats(t, registryFiles)); diff != "" {
					t.Errorf("registry files changed (-before +after):\n%s", diff)
				}
			})
		}
	}
}

// TestPublisherRechecksSiblingLauncherBeforeLink replaces the command launcher this publication has just linked, after
// the pair was classified and before the updater link, with bytes of the same length at the same mode and modification
// time. A publisher that checks both launcher roles before each link refuses without linking the updater and leaves the
// replacement as it found it. A publisher that only verifies the pair after both links has already linked the updater.
func TestPublisherRechecksSiblingLauncherBeforeLink(t *testing.T) {
	// altered returns data with one byte changed, so that only the bytes differ.
	altered := func(data []byte) []byte {
		out := slices.Clone(data)
		out[len(out)/2] ^= 0x01
		return out
	}
	tests := map[string]struct {
		linked bool
		// replace changes the linked command at path, whose current entry is before and content data.
		replace func(path string, before cpeTEntry, data []byte) error
	}{
		"success: the linked command stays as published": {},
		"error: the linked command is replaced by a new file of equal length, mode and modification time": {
			replace: func(path string, before cpeTEntry, data []byte) error {
				staged := path + ".replacement"
				if err := os.WriteFile(staged, altered(data), before.Mode.Perm()); err != nil {
					return err
				}
				if err := os.Chmod(staged, before.Mode.Perm()); err != nil {
					return err
				}
				if err := os.Chtimes(staged, before.ModTime, before.ModTime); err != nil {
					return err
				}
				return os.Rename(staged, path)
			},
		},
		"error: the linked command is rewritten in place at equal length, mode and modification time under linked config": {
			linked: true,
			replace: func(path string, before cpeTEntry, data []byte) error {
				f, err := os.OpenFile(path, os.O_WRONLY, 0)
				if err != nil {
					return err
				}
				_, writeErr := f.WriteAt(altered(data), 0)
				if err := errors.Join(writeErr, f.Close()); err != nil {
					return err
				}
				return os.Chtimes(path, before.ModTime, before.ModTime)
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := pubChangeHome(t, tt.linked)
			var act func() error
			if tt.replace != nil {
				act = func() error {
					before, err := pubChangeEntry(h.launcher)
					if err != nil {
						return err
					}
					data, err := os.ReadFile(h.launcher)
					if err != nil {
						return err
					}
					if err := tt.replace(h.launcher, before, data); err != nil {
						return err
					}
					after, err := pubChangeEntry(h.launcher)
					if err != nil {
						return err
					}
					info, err := os.Lstat(h.launcher)
					if err != nil {
						return err
					}
					if after.Mode != before.Mode || !after.ModTime.Equal(before.ModTime) || after.Digest == before.Digest ||
						info.Size() != int64(len(data)) {
						return fmt.Errorf("fixture: replacement must keep length, mode and modification time and change bytes: %+v -> %+v", before, after)
					}
					return nil
				}
			}
			watch := newPubChangeWatch(h, pubChangeBeforeSecondLink, act)
			res, err := pubChangePublish(t, h, watch, watch.resolver(maps.Clone(h.env), nil))
			fired, captured, errs := watch.result()
			if !fired {
				t.Fatalf("publication never reached the interval %s: %+v, %v", pubChangeBeforeSecondLink, res, err)
			}
			if len(errs) != 0 {
				t.Fatalf("fixture: changing the linked command failed: %v", errors.Join(errs...))
			}
			if tt.replace == nil {
				if err != nil || !res.BreadcrumbWritten {
					t.Fatalf("publication with an unchanged command = %+v, %v; want success and breadcrumb", res, err)
				}
				assertRacePublicationImages(t, h, legacyTestPluginPublication(h))
				pubChangeCheckCaptured(t, captured)
				return
			}
			pubChangeAbsent(t, "updater linked after the command was replaced:", h.updater)
			pubChangeAbsent(t, "breadcrumb published after the command was replaced:", h.breadcrumb)
			if err == nil || res.BreadcrumbWritten {
				t.Errorf("publication after the command was replaced = %+v, %v; want refusal", res, err)
			}
			// The replacement is not the publisher's to repair or remove.
			pubChangeCheckCaptured(t, captured)
			if diff := gocmp.Diff([]string{filepath.Base(h.launcher)}, pubChangeNames(t, h.gatewayHome)); diff != "" {
				t.Errorf("launcher directory entries (-want +got):\n%s", diff)
			}
		})
	}
}
