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

package cli

import (
	"bytes"
	"errors"
	"io/fs"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/migrate"
)

func TestHookSessionStartAdmissionDiagnostics(t *testing.T) {
	const (
		anchorPath       = "/home/u/.claude/claude-model-gateway"
		anchorChangedMsg = "model-gateway: configuration anchor changed; retry after initialization finishes if the layout is unchanged.\n"
		verifyChangedMsg = "model-gateway: verify " + anchorPath + ": configuration anchor changed\n"
	)
	wrappedChanged := &fs.PathError{Op: "verify", Path: anchorPath, Err: configanchor.ErrChanged}

	tests := map[string]struct {
		admitErr   error
		wantStderr string
		implicit   bool
	}{
		"error: explicit state gives retry guidance for bare ErrChanged": {
			admitErr:   configanchor.ErrChanged,
			wantStderr: anchorChangedMsg,
		},
		"error: explicit state gives retry guidance for ErrChanged without leaking paths": {
			admitErr:   wrappedChanged,
			wantStderr: anchorChangedMsg,
		},
		"error: explicit state keeps the admission diagnostic when legacy is refused too": {
			admitErr:   errors.Join(wrappedChanged, migrate.ErrLegacy),
			wantStderr: verifyChangedMsg + "model-gateway: legacy installation detected; keep using the Node plugin\n",
		},
		"error: explicit state keeps the admission diagnostic for an unrelated error with the same text": {
			admitErr:   &fs.PathError{Op: "verify", Path: anchorPath, Err: errors.New("configuration anchor changed")},
			wantStderr: verifyChangedMsg,
		},
		"error: explicit state gives retry guidance for ErrChanged joined with an observation failure": {
			admitErr:   &fs.PathError{Op: "verify", Path: anchorPath, Err: errors.Join(configanchor.ErrChanged, errors.New("observation failed"))},
			wantStderr: anchorChangedMsg,
		},
		"error: implicit state keeps the generic diagnostic for wrapped ErrChanged": {
			admitErr:   wrappedChanged,
			wantStderr: "model-gateway: cannot publish.\n",
			implicit:   true,
		},
		"error: explicit state keeps the admission diagnostic for a bare unrelated error with the same text": {
			admitErr:   errors.New("configuration anchor changed"),
			wantStderr: "model-gateway: configuration anchor changed\n",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			var calls int
			cmd := newHookCommand(Process{
				admitStateDir: func(func() (string, error), func(string) string) (string, bool, error) {
					calls++
					return "", !tt.implicit, tt.admitErr
				},
			})
			cmd.SetArgs([]string{"session-start"})
			cmd.SetOut(&stdout)
			cmd.SetErr(&stderr)

			err := cmd.ExecuteContext(t.Context())
			if status, ok := errors.AsType[statusError](err); !ok || status != 1 {
				t.Errorf("hook error = %v (%T), want statusError(1)", err, err)
			}
			if diff := gocmp.Diff(1, calls); diff != "" {
				t.Errorf("admission call count (-want +got):\n%s", diff)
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
