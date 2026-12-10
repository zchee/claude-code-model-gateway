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

package cli_test

import (
	"bytes"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli"
)

func TestHookSessionStartStateDiagnostics(t *testing.T) {
	home := filepath.Join(shadowTrustedFixtureBase(t), "home")
	shadowPathMkdir(t, home)
	tests := map[string]struct {
		home       string
		state      *string
		wantStderr string
	}{
		"error: empty HOME with no override uses the generic publication diagnostic": {
			wantStderr: "model-gateway: cannot publish.\n",
		},
		"error: empty HOME with explicit state keeps the state admission diagnostic": {
			state:      new(filepath.Join(filepath.Dir(home), "state")),
			wantStderr: "model-gateway: resolve home directory: HOME is set but empty\n",
		},
		"error: explicit reserved state keeps its punctuated diagnostic": {
			home:       home,
			state:      new(filepath.Join(home, ".claude", "model-gateway")),
			wantStderr: stateAdmissionMessage,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			p := cli.Process{
				Lookup: func(key string) (string, bool) {
					switch key {
					case "HOME":
						return tt.home, true
					case stateAdmissionKey:
						if tt.state != nil {
							return *tt.state, true
						}
					}
					return "", false
				},
				Home: func() (string, error) { return "", errors.New("fixture has no fallback home") },
			}
			var stdout, stderr bytes.Buffer
			args := []string{"model-gateway", "hook", "session-start"}
			code := cli.RunProcessContext(t.Context(), args, strings.NewReader(""), &stdout, &stderr, p)
			if code != 1 {
				t.Errorf("exit = %d, want 1", code)
			}
			if diff := gocmp.Diff("", stdout.String()); diff != "" {
				t.Errorf("stdout (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.wantStderr, stderr.String()); diff != "" {
				t.Errorf("stderr (-want +got):\n%s", diff)
			}
		})
	}
}
