// Copyright 2026 The claude-code-model-gateway Authors.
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

//go:build process && unix

package selfinstall

import (
	"context"
	json "encoding/json/v2"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
)

type sinsTSessionStartCatalog struct {
	Path          string `json:"path"`
	SchemaVersion int    `json:"schemaVersion"`
}

type sinsTSessionStartBreadcrumb struct {
	SchemaVersion int                      `json:"schemaVersion"`
	Name          string                   `json:"name"`
	Version       string                   `json:"version"`
	Root          string                   `json:"root"`
	Capabilities  []string                 `json:"capabilities"`
	Catalog       sinsTSessionStartCatalog `json:"catalog"`
}

func sinsTPublishSessionStartCall(t *testing.T, ctx context.Context, resolver paths.Resolver, p Publication) (res SessionStartResult, err error) {
	defer sinsTRecover(t, "PublishSessionStart", &err)
	return PublishSessionStart(ctx, resolver, p)
}

func (h *cpeTHome) pluginPublication(t *testing.T) Publication {
	t.Helper()
	p := h.publication()
	p.PluginRoot = filepath.Join(h.root, "plugin")
	p.Manifest = []byte(`{"name":"model-gateway","version":"` + cpeTVersion + `"}`)
	return p
}

func sinsTAssertPublishedLaunchers(t *testing.T, h *cpeTHome, p Publication) {
	t.Helper()
	images, err := PublisherFiles(p)
	if err != nil {
		t.Fatalf("PublisherFiles() = %v", err)
	}
	if len(images) < 2 {
		t.Fatalf("PublisherFiles() returned %d images; want at least 2", len(images))
	}
	tree := sinsTTree(t, h.gatewayHome)
	for _, want := range images[:2] {
		rel, err := filepath.Rel(h.gatewayHome, want.Path)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := tree[rel]
		if !ok {
			t.Errorf("launcher %s was not published", want.Path)
			continue
		}
		if got.Mode != 0o600 || got.Digest != sinsTDigest(want.Data) {
			t.Errorf("published %s = mode %v digest %s; want mode 0600 digest %s",
				want.Path, got.Mode, got.Digest, sinsTDigest(want.Data))
		}
	}
}

func sinsTAssertRegistryDirOnly(t *testing.T, dir, name string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	names := make([]string, len(entries))
	for i, entry := range entries {
		names[i] = entry.Name()
	}
	if diff := gocmp.Diff([]string{name}, names); diff != "" {
		t.Errorf("registry dir %s entries (-want +got):\n%s", dir, diff)
	}
}

func sinsTAssertSchemaV1Breadcrumb(t *testing.T, h *cpeTHome, p Publication, path string) {
	t.Helper()
	if entry := sinsTStat(t, path); entry.Mode != 0o600 {
		t.Errorf("breadcrumb %s mode = %v; want 0600", path, entry.Mode)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read breadcrumb %s: %v", path, err)
	}
	var got sinsTSessionStartBreadcrumb
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("decode breadcrumb %s: %v (%q)", path, err, string(raw))
	}
	want := sinsTSessionStartBreadcrumb{
		SchemaVersion: breadcrumbSchema,
		Name:          pluginName,
		Version:       p.Version,
		Root:          p.PluginRoot,
		Capabilities:  []string{"model-catalog"},
		Catalog: sinsTSessionStartCatalog{
			Path:          filepath.Join(h.gatewayHome, "catalog.json"),
			SchemaVersion: catalogSchema,
		},
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("breadcrumb %s (-want +got):\n%s", path, diff)
	}
}

func TestPublishSessionStart(t *testing.T) {
	t.Run("success: writes atomic launchers and schemaVersion 1 breadcrumb on empty home", func(t *testing.T) {
		h := cpeTNewHome(t)
		p := h.pluginPublication(t)
		resolver := h.resolver()

		var res SessionStartResult
		if err := cpeTWithEligibleHomeCall(t, t.Context(), resolver, func(ctx context.Context) error {
			var perr error
			res, perr = sinsTPublishSessionStartCall(t, ctx, resolver, p)
			return perr
		}); err != nil {
			t.Fatalf("PublishSessionStart() = %v; want nil", err)
		}

		wantResult := SessionStartResult{
			BreadcrumbPath:    h.breadcrumb,
			BreadcrumbWritten: true,
			BreadcrumbReason:  "",
		}
		if diff := gocmp.Diff(wantResult, res); diff != "" {
			t.Errorf("result (-want +got):\n%s", diff)
		}
		sinsTAssertSchemaV1Breadcrumb(t, h, p, h.breadcrumb)
		sinsTAssertRegistryDirOnly(t, filepath.Dir(h.breadcrumb), "model-gateway.json")
		sinsTAssertPublishedLaunchers(t, h, p)
	})

	t.Run("success: preserves existing future-schema breadcrumb untouched", func(t *testing.T) {
		h := cpeTNewHome(t)
		p := h.pluginPublication(t)
		resolver := h.resolver()

		seed := []byte(`{"schemaVersion":2,"name":"codex-gateway"}`)
		sinsTWrite(t, h.breadcrumb, seed, 0o600)
		cpeTAge(t, h.root)
		before := cpeTTree(t, h.root)

		var res SessionStartResult
		if err := cpeTWithEligibleHomeCall(t, t.Context(), resolver, func(ctx context.Context) error {
			var perr error
			res, perr = sinsTPublishSessionStartCall(t, ctx, resolver, p)
			return perr
		}); err != nil {
			t.Fatalf("PublishSessionStart() = %v; want nil", err)
		}

		wantResult := SessionStartResult{
			BreadcrumbPath:    h.breadcrumb,
			BreadcrumbWritten: false,
			BreadcrumbReason:  "future-schema",
		}
		if diff := gocmp.Diff(wantResult, res); diff != "" {
			t.Errorf("result (-want +got):\n%s", diff)
		}
		gotBytes, err := os.ReadFile(h.breadcrumb)
		if err != nil {
			t.Fatalf("read preserved breadcrumb: %v", err)
		}
		if diff := gocmp.Diff(seed, gotBytes); diff != "" {
			t.Errorf("future-schema breadcrumb bytes changed (-want +got):\n%s", diff)
		}
		after := cpeTTree(t, h.root)
		rel, err := filepath.Rel(h.root, h.breadcrumb)
		if err != nil {
			t.Fatal(err)
		}
		if diff := gocmp.Diff(before[rel], after[rel]); diff != "" {
			t.Errorf("future-schema breadcrumb entry metadata changed (-before +after):\n%s", diff)
		}
		sinsTAssertRegistryDirOnly(t, filepath.Dir(h.breadcrumb), "model-gateway.json")
		sinsTAssertPublishedLaunchers(t, h, p)
	})

	t.Run("success: omits breadcrumb when PluginRoot and Manifest are empty", func(t *testing.T) {
		h := cpeTNewHome(t)
		p := h.publication()
		resolver := h.resolver()

		var res SessionStartResult
		if err := cpeTWithEligibleHomeCall(t, t.Context(), resolver, func(ctx context.Context) error {
			var perr error
			res, perr = sinsTPublishSessionStartCall(t, ctx, resolver, p)
			return perr
		}); err != nil {
			t.Fatalf("PublishSessionStart() = %v; want nil", err)
		}

		if diff := gocmp.Diff(SessionStartResult{}, res); diff != "" {
			t.Errorf("result (-want +got):\n%s", diff)
		}
		for _, absent := range []string{h.breadcrumb, filepath.Dir(h.breadcrumb)} {
			if _, err := os.Lstat(absent); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("empty-plugin publication created %s (err=%v); want absent", absent, err)
			}
		}
		sinsTAssertPublishedLaunchers(t, h, p)
	})

	t.Run("error: refuses uncommitted legacy home with ErrLegacy and writes nothing", func(t *testing.T) {
		h := cpeTNewHome(t)
		h.placeRegistry(t, h.configRegistry, cpeTRegistry{data: cpeTRegistryLegacy})
		h.place(t, h.launcher, cpeTNodeCommand)
		p := h.pluginPublication(t)
		cpeTAge(t, h.root)
		before := cpeTTree(t, h.root)
		resolver := h.resolver()

		ran := false
		err := cpeTWithEligibleHomeCall(t, t.Context(), resolver, func(ctx context.Context) error {
			ran = true
			_, perr := sinsTPublishSessionStartCall(t, ctx, resolver, p)
			return perr
		})
		if ran {
			t.Errorf("WithEligibleHome ran SessionStart publication on an uncommitted legacy home")
		}
		if !errors.Is(err, migrate.ErrLegacy) {
			t.Errorf("PublishSessionStart() on legacy home err = %v; want errors.Is(_, migrate.ErrLegacy)", err)
		}
		cpeTUnchanged(t, "uncommitted legacy home refusal", h.root, before)
	})

	t.Run("success: publishes after committed migration", func(t *testing.T) {
		h := cpeTNewHome(t)
		cpeTPlaceHistory(t, h.gatewayHome, cpeTCommitted)
		h.placeRegistry(t, h.cacheRegistry, cpeTRegistry{data: cpeTRegistryLegacy})
		h.place(t, h.launcher, cpeTNodeCommand)
		p := h.pluginPublication(t)
		resolver := h.resolver()

		var res SessionStartResult
		if err := cpeTWithEligibleHomeCall(t, t.Context(), resolver, func(ctx context.Context) error {
			var perr error
			res, perr = sinsTPublishSessionStartCall(t, ctx, resolver, p)
			return perr
		}); err != nil {
			t.Fatalf("PublishSessionStart() after committed migration = %v; want nil", err)
		}

		wantResult := SessionStartResult{
			BreadcrumbPath:    h.breadcrumb,
			BreadcrumbWritten: true,
			BreadcrumbReason:  "",
		}
		if diff := gocmp.Diff(wantResult, res); diff != "" {
			t.Errorf("result (-want +got):\n%s", diff)
		}
		sinsTAssertSchemaV1Breadcrumb(t, h, p, h.breadcrumb)
		sinsTAssertRegistryDirOnly(t, filepath.Dir(h.breadcrumb), "model-gateway.json")
		sinsTAssertPublishedLaunchers(t, h, p)
	})

	t.Run("error: refuses symlinked breadcrumb file or registry directory fail-closed", func(t *testing.T) {
		t.Run("symlinked breadcrumb file", func(t *testing.T) {
			h := cpeTNewHome(t)
			p := h.pluginPublication(t)
			resolver := h.resolver()

			target := filepath.Join(h.root, "outside-target.json")
			targetSeed := []byte("outside sentinel\n")
			sinsTWrite(t, target, targetSeed, 0o600)
			sinsTMkdir(t, filepath.Dir(h.breadcrumb), 0o700)
			if err := os.Symlink(target, h.breadcrumb); err != nil {
				t.Fatal(err)
			}
			cpeTAge(t, h.root)
			beforeTarget := cpeTStat(t, target)
			beforeLink := cpeTStat(t, h.breadcrumb)

			err := cpeTWithEligibleHomeCall(t, t.Context(), resolver, func(ctx context.Context) error {
				_, perr := sinsTPublishSessionStartCall(t, ctx, resolver, p)
				return perr
			})
			if err == nil {
				t.Fatalf("PublishSessionStart() with symlinked breadcrumb = nil; want refusal error")
			}
			if diff := gocmp.Diff(beforeTarget, cpeTStat(t, target)); diff != "" {
				t.Errorf("symlink target changed (-before +after):\n%s", diff)
			}
			if diff := gocmp.Diff(beforeLink, cpeTStat(t, h.breadcrumb)); diff != "" {
				t.Errorf("breadcrumb symlink changed (-before +after):\n%s", diff)
			}
			gotTargetBytes, readErr := os.ReadFile(target)
			if readErr != nil || !gocmp.Equal(targetSeed, gotTargetBytes) {
				t.Errorf("target bytes = (%q, %v); want %q", gotTargetBytes, readErr, targetSeed)
			}
		})

		t.Run("symlinked registry directory", func(t *testing.T) {
			h := cpeTNewHome(t)
			p := h.pluginPublication(t)
			resolver := h.resolver()

			outsideDir := filepath.Join(h.root, "outside-registry")
			sinsTMkdir(t, outsideDir, 0o700)
			outsideSentinel := filepath.Join(outsideDir, "sentinel.json")
			sinsTWrite(t, outsideSentinel, []byte("keep\n"), 0o600)

			registryDir := filepath.Dir(h.breadcrumb)
			sinsTMkdir(t, filepath.Dir(registryDir), 0o700)
			if err := os.Symlink(outsideDir, registryDir); err != nil {
				t.Fatal(err)
			}
			cpeTAge(t, h.root)
			beforeDir := cpeTTree(t, outsideDir)
			beforeLink := cpeTStat(t, registryDir)

			err := cpeTWithEligibleHomeCall(t, t.Context(), resolver, func(ctx context.Context) error {
				_, perr := sinsTPublishSessionStartCall(t, ctx, resolver, p)
				return perr
			})
			if err == nil {
				t.Fatalf("PublishSessionStart() with symlinked registry dir = nil; want refusal error")
			}
			if diff := gocmp.Diff(beforeDir, cpeTTree(t, outsideDir)); diff != "" {
				t.Errorf("symlinked registry target dir changed (-before +after):\n%s", diff)
			}
			if diff := gocmp.Diff(beforeLink, cpeTStat(t, registryDir)); diff != "" {
				t.Errorf("registry dir symlink changed (-before +after):\n%s", diff)
			}
		})
	})
}
