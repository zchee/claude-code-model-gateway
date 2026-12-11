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

//go:build process && (darwin || linux)

package cli

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
)

func TestFatalDiagnosticsForWrappedLegacyPublication(t *testing.T) {
	tests := map[string]struct{}{"error: late Node launcher keeps the original cannot publish diagnostic": {}}
	for name := range tests {
		t.Run(name, func(t *testing.T) {
			home, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			legacy := filepath.Join(home, ".claude", "model-gateway")
			if err := os.MkdirAll(legacy, 0o700); err != nil {
				t.Fatal(err)
			}
			launcher := filepath.Join(legacy, "model-gateway.js")
			image, err := os.ReadFile(filepath.Join("..", "selfinstall", "testdata", "node-command-launcher.js"))
			if err != nil {
				t.Fatal(err)
			}
			var publishing bool
			var registryLookups int
			lookup := func(name string) (string, bool) {
				switch name {
				case "HOME":
					return home, true
				case "CLAUDE_CODE_PLUGIN_CACHE_DIR":
					if publishing {
						registryLookups++
						// The first check precedes the publication guard. Change the launcher during the guard.
						if registryLookups == 2 {
							if err := os.WriteFile(launcher, image, 0o600); err != nil {
								t.Fatal(err)
							}
						}
					}
				}
				return "", false
			}
			resolver := paths.New(lookup, func() (string, error) { return home, nil }, func() (string, error) { return home, nil })
			err = selfinstall.WithEligibleHome(t.Context(), resolver, func(ctx context.Context) error {
				publishing = true
				return selfinstall.PublishCommand(ctx, resolver, selfinstall.Publication{Home: home, Version: "0.57.0"})
			})
			if !errors.Is(err, migrate.ErrLegacy) {
				t.Fatalf("PublishCommand() = %v; want a wrapped legacy refusal", err)
			}
			var stderr bytes.Buffer
			if err := reportFatal(&stderr, err); !errors.Is(err, errReported) {
				t.Errorf("reportFatal() = %v; want errReported", err)
			}
			want := "model-gateway: cannot publish model-gateway command launcher at " + launcher + ": model-gateway: legacy installation detected; keep using the Node plugin.\n"
			if diff := gocmp.Diff(want, stderr.String()); diff != "" {
				t.Errorf("publication diagnostic (-want +got):\n%s", diff)
			}
		})
	}
}
