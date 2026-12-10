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
	"errors"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/paths"
)

func TestStableCommandPath(t *testing.T) {
	// Every path below is written relative to a fresh temporary root, spelled {root}. Decoys are executables at the
	// places a wrong resolver might prefer once they exist; the stable path itself never exists.
	decoys := []string{
		"home/.claude/model-gateway/model-gateway.js",
		"home/.claude/model-gateway/model-gateway",
		"home/.claude/model-gateway/bin/model-gateway",
		"claude-config/claude-model-gateway/bin/model-gateway",
		"state/bin/model-gateway",
		"state/model-gateway",
	}
	errLookup := errors.New("account lookup failed in the fixture")
	tests := map[string]struct {
		env     map[string]string
		lookup  error
		want    string
		wantErr error
	}{
		// Catches a resolver that stats the stable path and falls back to another command when it is missing.
		"success: missing stable executable among decoys": {
			env:  map[string]string{"HOME": "{root}/home"},
			want: "{root}/home/.claude/claude-model-gateway/bin/model-gateway",
		},
		// Catches a resolver that places the executable below the Claude configuration override.
		"success: Claude configuration override does not move the stable parent": {
			env:  map[string]string{"HOME": "{root}/home", "CLAUDE_CONFIG_DIR": "{root}/claude-config"},
			want: "{root}/home/.claude/claude-model-gateway/bin/model-gateway",
		},
		// Catches a resolver that places the executable below the state root.
		"success: state override does not move the stable parent": {
			env:  map[string]string{"HOME": "{root}/home", "MODEL_GATEWAY_STATE_DIR": "{root}/state"},
			want: "{root}/home/.claude/claude-model-gateway/bin/model-gateway",
		},
		// Catches a resolver that lets either override win when both are set.
		"success: both overrides together": {
			env:  map[string]string{"HOME": "{root}/home", "CLAUDE_CONFIG_DIR": "{root}/claude-config", "MODEL_GATEWAY_STATE_DIR": "{root}/state"},
			want: "{root}/home/.claude/claude-model-gateway/bin/model-gateway",
		},
		// Catches a resolver that requires the home, or any ancestor of the stable path, to exist.
		"success: home that does not exist": {
			env:  map[string]string{"HOME": "{root}/absent-home"},
			want: "{root}/absent-home/.claude/claude-model-gateway/bin/model-gateway",
		},
		// Catches a resolver that ignores an explicitly empty HOME and resolves something else.
		"error: empty HOME": {
			env: map[string]string{"HOME": ""},
		},
		// Catches a resolver that swallows the gateway home error instead of propagating it.
		"error: home lookup failure is propagated": {
			env:     map[string]string{},
			lookup:  errLookup,
			wantErr: errLookup,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			for _, decoy := range decoys {
				sinsTWrite(t, filepath.Join(root, decoy), []byte("decoy\n"), 0o755)
			}
			env := map[string]string{}
			for key, value := range tt.env {
				env[key] = strings.ReplaceAll(value, "{root}", root)
			}
			resolver := sinsTResolver(env)
			if tt.lookup != nil {
				lookup := func(key string) (string, bool) { value, ok := env[key]; return value, ok }
				resolver = paths.New(lookup, func() (string, error) { return "", tt.lookup }, func() (string, error) { return "/", nil })
			}
			before := sinsTTree(t, root)
			got, err := sinsTStableCommandPathCall(t, resolver)
			want := strings.ReplaceAll(tt.want, "{root}", root)
			if tt.want == "" {
				if err == nil {
					t.Errorf("StableCommandPath() = %q, nil; want an error", got)
				}
				if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
					t.Errorf("StableCommandPath() error = %v; want it to wrap %v", err, tt.wantErr)
				}
				if got != "" {
					t.Errorf("StableCommandPath() path = %q with an error; want empty", got)
				}
			} else {
				if err != nil {
					t.Fatalf("StableCommandPath() error = %v", err)
				}
				if got != want {
					t.Errorf("StableCommandPath() = %q; want %q", got, want)
				}
			}
			if diff := gocmp.Diff(before, sinsTTree(t, root)); diff != "" {
				t.Errorf("StableCommandPath() changed the filesystem (-before +after):\n%s", diff)
			}
		})
	}
}
