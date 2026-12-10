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
	"os/user"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestLauncherCreatedDuringPublicationIsPreserved(t *testing.T) {
	tests := map[string]struct {
		updater     bool
		matching    bool
		badMode     bool
		linked      bool
		commandOnly bool
	}{
		"error: Node command wins the vacant name during command-only publication": {commandOnly: true},
		"error: Node command wins the vacant command name":                         {},
		"error: Node updater wins the vacant updater name under linked config":     {updater: true, linked: true},
		"error: matching bytes at a wrong mode are not repaired":                   {updater: true, matching: true, badMode: true},
		"success: concurrent exact command is accepted without replacement":        {matching: true, linked: true},
		"success: concurrent exact updater is accepted without replacement":        {updater: true, matching: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := racePublicationHome(t, tt.linked)
			sinsTMkdir(t, h.gatewayHome, 0o700)
			stable := filepath.Join(h.home, ".claude", "claude-model-gateway", "bin", "model-gateway")
			settings := filepath.Join(h.home, ".claude", "settings.json")
			sinsTWrite(t, stable, []byte("Go binary canary"), 0o755)
			sinsTWrite(t, settings, []byte("{}\n"), 0o600)
			beforeStable, beforeSettings := cpeTStat(t, stable), cpeTStat(t, settings)
			command, updater := h.goImages(t)
			target, node := command, cpeTNodeCommand
			if tt.updater {
				target, node = updater, cpeTNodeUpdater
			}
			winnerBytes, winnerMode := target.Data, target.Mode
			switch {
			case !tt.matching:
				winnerBytes = h.imageBytes(t, node)
			case tt.badMode:
				winnerMode = 0o644
			}
			var winner, first cpeTEntry
			injected := false
			// Publish observes the target absent first. At the final create boundary a writer that ignores
			// the home flock claims the name. For an updater race the first launcher must already exist.
			inject := func(path string) {
				if path != target.Path {
					return
				}
				if injected {
					t.Fatal("publication attempted to create the target again after the competitor won")
				}
				if tt.updater {
					first = cpeTStat(t, command.Path)
				}
				f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, winnerMode)
				if err != nil {
					t.Fatalf("fixture: claim expected vacant launcher name %s: %v", path, err)
				}
				_, writeErr := f.Write(winnerBytes)
				if err := errors.Join(writeErr, f.Chmod(winnerMode), f.Close()); err != nil {
					t.Fatal(err)
				}
				winner = cpeTStat(t, path)
				injected = true
			}
			p := legacyTestPluginPublication(h)
			r := h.resolver()
			publish := func(ctx context.Context) (res SessionStartResult, err error) {
				err = WithEligibleHome(ctx, r, func(ctx context.Context) error {
					if tt.commandOnly {
						return PublishCommand(ctx, r, p)
					}
					var err error
					res, err = PublishSessionStart(ctx, r, p)
					return err
				})
				return res, err
			}
			res, err := publish(context.WithValue(t.Context(), beforeLauncherCreateKey{}, inject))
			if !injected {
				t.Fatalf("publication did not reach the create boundary for %s: %v", target.Path, err)
			}
			if diff := gocmp.Diff(winner, cpeTStat(t, target.Path)); diff != "" {
				t.Errorf("competing launcher changed (-want +got):\n%s", diff)
			}
			wantSuccess := tt.matching && !tt.badMode
			if wantSuccess {
				if err != nil || !res.BreadcrumbWritten {
					t.Errorf("publication of exact images = %+v, %v; want success and breadcrumb", res, err)
				}
				assertRacePublicationImages(t, h, p)
			} else {
				if err == nil || res.BreadcrumbWritten {
					t.Errorf("publication of conflicting image = %+v, %v; want refusal and no breadcrumb", res, err)
				}
				if _, err := os.Lstat(h.breadcrumb); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("breadcrumb after conflict: lstat = %v; want absent", err)
				}
				if !tt.updater {
					if _, err := os.Lstat(updater.Path); !errors.Is(err, fs.ErrNotExist) {
						t.Errorf("updater after command conflict: lstat = %v; want absent", err)
					}
				}
			}
			if tt.updater {
				if diff := gocmp.Diff(first, cpeTStat(t, command.Path)); diff != "" {
					t.Errorf("command changed after publication reached the updater (-want +got):\n%s", diff)
				}
				if !wantSuccess {
					assertRaceImage(t, command)
					// After the competing writer removes its own entry, only the missing updater needs publishing.
					if err := os.Remove(updater.Path); err != nil {
						t.Fatal(err)
					}
					res, err := publish(t.Context())
					if err != nil || !res.BreadcrumbWritten {
						t.Fatalf("retry after conflict = %+v, %v; want success and breadcrumb", res, err)
					}
					assertRacePublicationImages(t, h, p)
					if diff := gocmp.Diff(first, cpeTStat(t, command.Path)); diff != "" {
						t.Errorf("retry replaced a good command (-want +got):\n%s", diff)
					}
				}
			}
			if diff := gocmp.Diff([]cpeTEntry{beforeStable, beforeSettings}, []cpeTEntry{cpeTStat(t, stable), cpeTStat(t, settings)}); diff != "" {
				t.Errorf("unrelated Go binary or Claude settings changed (-want +got):\n%s", diff)
			}
		})
	}
}

func assertRacePublicationImages(t *testing.T, h *cpeTHome, p Publication) {
	t.Helper()
	images, err := PublisherFiles(p)
	if err != nil {
		t.Fatal(err)
	}
	var paths []string
	for _, img := range images {
		paths = append(paths, img.Path)
	}
	if diff := gocmp.Diff([]string{h.launcher, h.updater, h.breadcrumb}, paths); diff != "" {
		t.Fatalf("publication destinations (-want +got):\n%s", diff)
	}
	for _, img := range images {
		assertRaceImage(t, img)
	}
}

func assertRaceImage(t *testing.T, want Image) {
	t.Helper()
	if got := cpeTStat(t, want.Path).Mode; got != want.Mode {
		t.Errorf("%s mode = %v; want %v", want.Path, got, want.Mode)
	}
	got, err := os.ReadFile(want.Path)
	if err != nil {
		t.Fatal(err)
	}
	if diff := gocmp.Diff(want.Data, got); diff != "" {
		t.Errorf("%s bytes (-want +got):\n%s", want.Path, diff)
	}
}

func TestPublisherRechecksBeforeBreadcrumb(t *testing.T) {
	const cleanRegistry = `{"plugins":{}}`
	registryModTime := time.Unix(1_700_000_000, 0)
	tests := map[string]struct {
		replace func(*testing.T, *cpeTHome) string
	}{
		"success: unchanged inputs allow breadcrumb publication": {},
		"error: a clean registry is replaced with the same bytes": {
			replace: func(t *testing.T, h *cpeTHome) string {
				before := cpeTStat(t, h.configRegistry)
				if err := os.Rename(h.configRegistry, h.configRegistry+".old"); err != nil {
					t.Fatal(err)
				}
				h.placeRegistry(t, h.configRegistry, cpeTRegistry{data: cleanRegistry})
				if err := os.Chtimes(h.configRegistry, registryModTime, registryModTime); err != nil {
					t.Fatal(err)
				}
				after := cpeTStat(t, h.configRegistry)
				if (after.Dev == before.Dev && after.Inode == before.Inode) || after.Digest != before.Digest || after.Mode != before.Mode ||
					!after.ModTime.Equal(before.ModTime) || !after.ModTime.Equal(registryModTime) {
					t.Fatal("fixture must change registry identity without changing bytes, mode, or fixed modification time")
				}
				return h.configRegistry
			},
		},
		"error: the previously published command is replaced by Node": {
			replace: func(t *testing.T, h *cpeTHome) string {
				if err := os.Rename(h.launcher, h.launcher+".old"); err != nil {
					t.Fatal(err)
				}
				h.place(t, h.launcher, cpeTNodeCommand)
				return h.launcher
			},
		},
		"error: a previously clean registry is replaced by one that registers Node": {
			replace: func(t *testing.T, h *cpeTHome) string {
				if err := os.Rename(h.configRegistry, h.configRegistry+".old"); err != nil {
					t.Fatal(err)
				}
				h.placeRegistry(t, h.configRegistry, cpeTRegistry{data: cpeTRegistryLegacy})
				return h.configRegistry
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			h.placeRegistry(t, h.configRegistry, cpeTRegistry{data: cleanRegistry})
			if err := os.Chtimes(h.configRegistry, registryModTime, registryModTime); err != nil {
				t.Fatal(err)
			}
			before := []byte(`{"schemaVersion":1,"name":"model-gateway"}` + "\n")
			sinsTWrite(t, h.breadcrumb, before, 0o600)
			breadcrumb := cpeTStat(t, h.breadcrumb)
			p := legacyTestPluginPublication(h)
			reached := false
			var changedPath string
			var replacement cpeTEntry
			// The pair preflight and command publication finish first. Replace a checked input without
			// taking the home lock just before the updater commits, without contending for its entry.
			inject := func(path string) {
				if path != h.updater {
					return
				}
				if reached {
					t.Fatal("publication attempted updater creation more than once")
				}
				reached = true
				if tt.replace != nil {
					changedPath = tt.replace(t, h)
					replacement = cpeTStat(t, changedPath)
				}
			}
			r := h.resolver()
			var res SessionStartResult
			ctx := context.WithValue(t.Context(), beforeLauncherCreateKey{}, inject)
			err := WithEligibleHome(ctx, r, func(ctx context.Context) error {
				var err error
				res, err = PublishSessionStart(ctx, r, p)
				return err
			})
			if !reached {
				t.Fatalf("publication did not reach updater create boundary: %v", err)
			}
			if tt.replace == nil {
				if err != nil || !res.BreadcrumbWritten {
					t.Errorf("publication with unchanged inputs = %+v, %v; want success and breadcrumb", res, err)
				}
				assertRacePublicationImages(t, h, p)
				return
			}
			if err == nil || res.BreadcrumbWritten {
				t.Errorf("late input replacement = %+v, %v; want refusal and no breadcrumb write", res, err)
			}
			if diff := gocmp.Diff(breadcrumb, cpeTStat(t, h.breadcrumb)); diff != "" {
				t.Errorf("breadcrumb changed after the late conflict (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(replacement, cpeTStat(t, changedPath)); diff != "" {
				t.Errorf("concurrent replacement changed (-want +got):\n%s", diff)
			}
		})
	}
}

func racePublicationHome(t *testing.T, linked bool) *cpeTHome {
	t.Helper()
	if !linked {
		return cpeTNewHome(t)
	}
	account, err := user.LookupId(strconv.Itoa(os.Geteuid()))
	if err != nil || !filepath.IsAbs(account.HomeDir) || account.HomeDir == "/" {
		t.Fatalf("resolve trusted fixture parent: %v", err)
	}
	base, err := os.MkdirTemp(account.HomeDir, ".gateway-publish-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(base); err != nil {
			t.Error(err)
		}
	})
	h := cpeTNewHomeAt(t, base)
	sinsTMkdir(t, filepath.Join(h.root, "storage"), 0o700)
	if err := os.Symlink("../storage", filepath.Join(h.home, ".claude")); err != nil {
		t.Fatal(err)
	}
	return h
}
