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

	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/migrate"
)

// TestInitializeHomeRechecksEvidenceUnderHomeLock bootstraps the default directory of a home whose legacy directory
// exists and is quiet, as setup and ensure do after their own eligibility check. Node runtime residue that appears in
// the legacy directory after that check and before the short home lock must refuse the bootstrap and leave the default
// directory absent.
func TestInitializeHomeRechecksEvidenceUnderHomeLock(t *testing.T) {
	tests := map[string]struct {
		residue bool
	}{
		"success: quiet legacy directory lets the default directory be created": {},
		"error: runtime residue before the home lock keeps the default directory absent": {
			residue: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			root, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			home := filepath.Join(root, "home")
			legacy := filepath.Join(home, ".claude", "model-gateway")
			gateway := filepath.Join(home, ".claude", "claude-model-gateway")
			sinsTMkdir(t, home, 0o700)
			sinsTMkdir(t, filepath.Join(home, ".claude"), 0o700)
			sinsTMkdir(t, legacy, 0o700)
			resolver := sinsTResolver(map[string]string{
				"HOME":                         home,
				"CLAUDE_CODE_PLUGIN_CACHE_DIR": filepath.Join(root, "plugin-cache"),
			})
			anchor, err := configanchor.Observe(home)
			if err != nil {
				t.Fatalf("fixture: observe home: %v", err)
			}
			t.Cleanup(func() { _ = anchor.Close() })
			if anchor.GoGateway() != nil || anchor.LegacyGateway() == nil {
				t.Fatal("fixture: want the legacy directory present and the default directory absent")
			}
			ctx := configanchor.With(t.Context(), anchor)
			// The caller's own check passes on this home before the bootstrap starts.
			if eligible, err := EligibleIn(ctx, resolver); err != nil || !eligible {
				t.Fatalf("fixture: precheck = (%t, %v); want an eligible home", eligible, err)
			}

			var (
				calls      int
				residueErr error
			)
			ctx = context.WithValue(ctx, beforeInitializeHomeLockKey{}, func() error {
				calls++
				if tt.residue {
					residueErr = os.WriteFile(filepath.Join(legacy, "guardian.pid"), []byte("fixture residue\n"), 0o600)
				}
				return nil
			})

			err = InitializeHome(ctx, anchor)

			if calls != 1 || residueErr != nil {
				t.Fatalf("fixture: hook calls=%d residue write=%v; want one call", calls, residueErr)
			}
			_, statErr := os.Lstat(gateway)
			if tt.residue {
				if !errors.Is(err, migrate.ErrLegacy) {
					t.Errorf("InitializeHome() = %v; want the legacy installation refusal", err)
				}
				if !errors.Is(statErr, fs.ErrNotExist) {
					t.Errorf("default directory after refusal: Lstat err=%v; want it absent", statErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("InitializeHome() = %v; want nil", err)
			}
			if statErr != nil {
				t.Errorf("default directory was not created: %v", statErr)
			}
		})
	}
}
