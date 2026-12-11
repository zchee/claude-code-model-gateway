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

package selfinstall_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
)

func TestLegacyRefusalBoundary(t *testing.T) {
	tests := map[string]struct {
		firstError error
		short      bool
		join       bool
	}{
		"error: a failed first write neither probes nor attempts the cause line": {firstError: errors.New("first write failed")},
		"error: a short first write neither probes nor attempts the cause line":  {short: true},
		"success: a complete first write triggers exactly one status lookup":     {},
		"success: a one-child join with canonical text includes the cause line":  {join: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			root, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			cache := filepath.Join(root, "cache")
			if err := os.Mkdir(cache, 0o700); err != nil {
				t.Fatal(err)
			}
			registry := filepath.Join(cache, "installed_plugins.json")
			first := filepath.Join(root, "first")
			second := filepath.Join(root, "second")
			data := fmt.Sprintf(`{"plugins":{"model-gateway@eigenwise-toolshed":[{"installPath":%q},{"installPath":%q}]}}`, first, second)
			if err := os.WriteFile(registry, []byte(data), 0o600); err != nil {
				t.Fatal(err)
			}
			env := map[string]string{"HOME": root, "CLAUDE_CODE_PLUGIN_CACHE_DIR": cache}
			resolver := paths.New(func(key string) (string, bool) {
				v, ok := env[key]
				return v, ok
			}, nil, nil)
			w := refusalBoundaryWriter{firstError: tc.firstError, short: tc.short}
			var checked []string
			t.Cleanup(selfinstall.ObserveLegacyInstallPathsForTest(func(path string) {
				const line = migrate.LegacyInstallationMessage + "\n"
				if w.out.String() != line {
					t.Errorf("lookup ran before the complete first line: %q", w.out.String())
				}
				checked = append(checked, path)
			}))
			err = selfinstall.CheckLegacy(t.Context(), resolver)
			if !errors.Is(err, migrate.ErrLegacy) || err.Error() != migrate.LegacyInstallationMessage {
				t.Fatalf("admission = %v; want evaluated refusal", err)
			}
			if len(checked) != 0 {
				t.Fatalf("admission probed install paths: %v", checked)
			}
			if tc.join {
				err = errors.Join(err)
			}
			if writeErr := os.WriteFile(first, nil, 0o600); writeErr != nil {
				t.Fatal(writeErr)
			}
			if !cmdctx.WriteLegacyRefusal(&w, err) {
				t.Fatal("the boundary declined a canonical refusal")
			}
			const firstLine = migrate.LegacyInstallationMessage + "\n"
			want, writes := firstLine, 1
			var wantPaths []string
			switch {
			case tc.firstError != nil:
				want = ""
			case tc.short:
				want = firstLine[:len(firstLine)-1]
			default:
				want += fmt.Sprintf("model-gateway: cause: %q registers model-gateway@eigenwise-toolshed (scope not recorded, install path %q is present) (more causes exist; \"model-gateway doctor\" lists every cause).\n", registry, first)
				wantPaths = []string{first}
				writes++
			}
			if diff := gocmp.Diff(want, w.out.String()); diff != "" {
				t.Errorf("refusal output (-want +got):\n%s", diff)
			}
			if w.writes != writes {
				t.Errorf("write attempts = %d, want %d", w.writes, writes)
			}
			if diff := gocmp.Diff(wantPaths, checked); diff != "" {
				t.Errorf("install path lookups (-want +got):\n%s", diff)
			}
		})
	}
}

type refusalBoundaryWriter struct {
	out        bytes.Buffer
	firstError error
	writes     int
	short      bool
}

func (w *refusalBoundaryWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.writes == 1 {
		if w.firstError != nil {
			return 0, w.firstError
		}
		if w.short {
			p = p[:len(p)-1]
		}
	}
	return w.out.Write(p)
}
