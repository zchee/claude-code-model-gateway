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

package selfinstall

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"unicode/utf8"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

type legacyInstallationError struct {
	first legacyCause
	more  bool
}

func (*legacyInstallationError) Error() string { return migrate.LegacyInstallationMessage }

func (*legacyInstallationError) Unwrap() error { return migrate.ErrLegacy }

type legacyCauseKind uint8

const (
	legacyHistory legacyCauseKind = iota + 1
	legacyRegistry
	legacyLauncher
	legacyRuntime
)

type legacyCause struct {
	kind  legacyCauseKind
	path  string
	entry legacyPluginEntry
	state migrate.HistoryState
}

type legacyPluginEntry struct {
	scope, projectPath, installPath string
	scopeRecorded                   bool
}

type legacyCauseSummary struct {
	first legacyCause
	more  bool
}

func (s *legacyCauseSummary) add(cause legacyCause) {
	if cause.kind == 0 {
		return
	}
	if s.first.kind == 0 {
		s.first = cause
	} else {
		s.more = true
	}
}

func (s *legacyCauseSummary) merge(other legacyCauseSummary) {
	s.add(other.first)
	s.more = s.more || other.more
}

func (s legacyCauseSummary) refusal() error {
	return &legacyInstallationError{first: s.first, more: s.more}
}

// FormatLegacyCause describes the first evaluated cause, without a terminal period, and whether admission saw more.
// A registry install path is checked here for display only, never while deciding admission.
func FormatLegacyCause(err error) (string, bool) {
	if refusal, ok := errors.AsType[*legacyInstallationError](err); ok {
		return refusal.first.describe(), refusal.more
	}
	return "", false
}

func (c legacyCause) describe() string {
	switch c.kind {
	case legacyHistory:
		return fmt.Sprintf("migration history at %q is %s", c.path, c.state)
	case legacyRegistry:
		return c.entry.describe(c.path)
	case legacyLauncher:
		return fmt.Sprintf("%q is the Node plugin's launcher", c.path)
	case legacyRuntime:
		return fmt.Sprintf("%q is a Node gateway runtime file", c.path)
	default:
		return ""
	}
}

func (row legacyPluginEntry) describe(registry string) string {
	scope := row.scope
	switch {
	case !row.scopeRecorded:
		scope = "not recorded"
	case scope == "user" || scope == "project" || scope == "local" || scope == "managed":
	default:
		scope = quoteRegistryField(scope)
	}
	project := ""
	if row.projectPath != "" {
		project = ", project " + quoteRegistryField(row.projectPath)
	}
	return fmt.Sprintf("%q registers %s (scope %s%s, install path %s %s)", registry, legacyPluginID, scope, project, quoteRegistryField(row.installPath), legacyInstallPathStatus(row.installPath))
}

// legacyInstallPathObserver is nil in production and records every install-path status lookup in tests.
var legacyInstallPathObserver atomic.Pointer[func(string)]

func legacyInstallPathStatus(path string) string {
	if observe := legacyInstallPathObserver.Load(); observe != nil {
		(*observe)(path)
	}
	_, err := os.Lstat(path)
	switch {
	case err == nil:
		return "is present"
	case errors.Is(err, fs.ErrNotExist):
		return "is missing"
	default:
		return "could not be checked"
	}
}

func quoteRegistryField(field string) string {
	const limit = 256
	if len(field) <= limit {
		return strconv.Quote(field)
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(field[cut]) {
		cut--
	}
	return strconv.Quote(field[:cut]) + " (truncated)"
}

// CollectLegacyCauses describes positively observed legacy evidence for doctor. It neither grants admission nor
// changes the filesystem; existing doctor checks report observation errors independently. Registry paths are
// resolved together: if either cannot be resolved, no registry causes are listed.
func CollectLegacyCauses(ctx context.Context, resolver paths.Resolver) []string {
	anchor, err := observeHome(resolver)
	var out []string
	if err == nil {
		defer func() { _ = anchor.Close() }()
		ctx = configanchor.With(ctx, anchor)
		if cause, err := legacyHistoryVeto(ctx, anchor); err == nil && cause.kind != 0 {
			out = append(out, cause.describe())
		}
	}
	out = collectRegistryCauses(ctx, resolver, out)
	if anchor == nil || ctx.Err() != nil || anchor.Check() != nil {
		return out
	}
	if parent := anchor.LegacyGateway(); parent != nil {
		home := filepath.Dir(filepath.Dir(anchor.LegacyGatewayPath()))
		if images, err := PublisherFiles(Publication{Home: home, Version: "0.0.0"}); err == nil {
			for _, img := range images {
				if ctx.Err() != nil {
					return out
				}
				if _, err := inspectLauncher(parent, img); errors.Is(err, migrate.ErrLegacy) {
					out = append(out, (legacyCause{kind: legacyLauncher, path: img.Path}).describe())
				}
			}
		}
	}
	if ctx.Err() == nil && anchor.Check() == nil {
		for _, path := range collectLegacyRuntime(ctx, anchor) {
			out = append(out, (legacyCause{kind: legacyRuntime, path: path}).describe())
		}
	}
	return out
}

func collectRegistryCauses(ctx context.Context, resolver paths.Resolver, out []string) []string {
	registries, err := resolver.WithContext(ctx).PluginRegistryPaths()
	if err != nil {
		return out
	}
	for _, path := range registries {
		if ctx.Err() != nil {
			return out
		}
		data, info, err := loadRegistry(ctx, path)
		if err != nil || info == nil {
			continue
		}
		var rows []legacyPluginEntry
		if err := inspectRegistryJSON(data, func(row legacyPluginEntry) { rows = append(rows, row) }); err != nil {
			continue
		}
		for _, row := range rows {
			out = append(out, row.describe(path))
		}
	}
	return out
}
