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

package migrate_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	climigrate "github.com/zchee/claude-model-gateway/internal/cli/migrate"
	engine "github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
)

const migrateUsage = "usage: model-gateway migrate (--start | --keep-stopped | --rollback) [--sessions-closed]\n"

func migrateTRoot(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks(TempDir): %v", err)
	}
	return dir
}

func TestHistoricalMigrateRunUsage(t *testing.T) {
	tests := map[string]struct {
		args []string
	}{
		"error: nil args":                    {args: nil},
		"error: empty args":                  {args: []string{}},
		"error: help flag":                   {args: []string{"--help"}},
		"error: short help flag":             {args: []string{"-h"}},
		"error: unknown flag":                {args: []string{"--dry-run"}},
		"error: sessions-closed alone":       {args: []string{"--sessions-closed"}},
		"error: start and keep-stopped":      {args: []string{"--start", "--keep-stopped"}},
		"error: start and rollback":          {args: []string{"--start", "--rollback"}},
		"error: keep-stopped and rollback":   {args: []string{"--keep-stopped", "--rollback"}},
		"error: duplicate start":             {args: []string{"--start", "--start"}},
		"error: duplicate keep-stopped":      {args: []string{"--keep-stopped", "--keep-stopped"}},
		"error: duplicate rollback":          {args: []string{"--rollback", "--rollback"}},
		"error: duplicate sessions-closed":   {args: []string{"--start", "--sessions-closed", "--sessions-closed"}},
		"error: positional after start":      {args: []string{"--start", "extra"}},
		"error: positional alone":            {args: []string{"start"}},
		"error: double-dash before start":    {args: []string{"--", "--start"}},
		"error: start with explicit boolean": {args: []string{"--start=true"}},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			home := migrateTRoot(t)
			projectDir := filepath.Join(home, "project")
			stateDir := filepath.Join(home, ".claude", "model-gateway")
			opts := engine.Options{
				Home:         home,
				ProjectDir:   projectDir,
				StateDir:     stateDir,
				StableBinary: filepath.Join(stateDir, "bin", "model-gateway"),
				SourceBinary: filepath.Join(home, "source-bin"),
				Version:      "0.57.0",
				EndState:     "unchanged",
			}
			origOpts := opts

			var calls []string
			fx := engine.Effects{
				Check: func(context.Context, engine.Options, string) (engine.Snapshot, error) {
					calls = append(calls, "Check")
					return engine.Snapshot{}, nil
				},
				HookImage: func(string, []byte) ([]byte, error) {
					calls = append(calls, "HookImage")
					return nil, nil
				},
				RestoreHooks: func(string, []byte, []byte, []byte) ([]byte, bool, error) {
					calls = append(calls, "RestoreHooks")
					return nil, false, nil
				},
				Install: func(context.Context, string, string, string) error {
					calls = append(calls, "Install")
					return nil
				},
				Start: func(context.Context, string, string) error {
					calls = append(calls, "Start")
					return nil
				},
				Observe: func(context.Context, string, string) (string, procinfo.Record, error) {
					calls = append(calls, "Observe")
					return "", procinfo.Record{}, nil
				},
				Stop: func(context.Context, procinfo.Record) error {
					calls = append(calls, "Stop")
					return nil
				},
			}

			var out, errOut bytes.Buffer
			code := climigrate.Run(t.Context(), tt.args, opts, fx, &out, &errOut)

			if code != 2 {
				t.Errorf("exit code = %d, want 2", code)
			}
			if diff := gocmp.Diff("", out.String()); diff != "" {
				t.Errorf("stdout mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(migrateUsage, errOut.String()); diff != "" {
				t.Errorf("stderr mismatch (-want +got):\n%s", diff)
			}
			if len(calls) != 0 {
				t.Errorf("unexpected Effects calls on usage error: %v", calls)
			}
			if diff := gocmp.Diff(origOpts, opts); diff != "" {
				t.Errorf("caller Options mutated (-want +got):\n%s", diff)
			}
			entries, err := os.ReadDir(home)
			if err != nil {
				t.Fatalf("ReadDir(%s): %v", home, err)
			}
			if len(entries) != 0 {
				t.Errorf("home modified on usage error: %v", entries)
			}
		})
	}
}

func TestHistoricalMigrateRunDispatch(t *testing.T) {
	tests := map[string]struct {
		args               []string
		initialClosed      bool
		wantForward        bool
		wantEndState       string
		wantSessionsClosed bool
	}{
		"success: start dispatches to Forward": {
			args:         []string{"--start"},
			wantForward:  true,
			wantEndState: "start",
		},
		"success: keep-stopped dispatches to Forward": {
			args:         []string{"--keep-stopped"},
			wantForward:  true,
			wantEndState: "keep-stopped",
		},
		"success: start with sessions-closed after mode": {
			args:               []string{"--start", "--sessions-closed"},
			wantForward:        true,
			wantEndState:       "start",
			wantSessionsClosed: true,
		},
		"success: sessions-closed before keep-stopped": {
			args:               []string{"--sessions-closed", "--keep-stopped"},
			wantForward:        true,
			wantEndState:       "keep-stopped",
			wantSessionsClosed: true,
		},
		"success: start clears stale caller SessionsClosed when flag absent": {
			args:               []string{"--start"},
			initialClosed:      true,
			wantForward:        true,
			wantEndState:       "start",
			wantSessionsClosed: false,
		},
		"success: rollback dispatches to Rollback": {
			args:        []string{"--rollback"},
			wantForward: false,
		},
		"success: rollback with sessions-closed after mode": {
			args:        []string{"--rollback", "--sessions-closed"},
			wantForward: false,
		},
		"success: sessions-closed before rollback": {
			args:        []string{"--sessions-closed", "--rollback"},
			wantForward: false,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			home := migrateTRoot(t)
			projectDir := filepath.Join(home, "project")
			if err := os.MkdirAll(projectDir, 0o700); err != nil {
				t.Fatalf("MkdirAll(%s): %v", projectDir, err)
			}
			stateDir := filepath.Join(home, ".claude", "model-gateway")
			opts := engine.Options{
				Home:           home,
				ProjectDir:     projectDir,
				StateDir:       stateDir,
				StableBinary:   filepath.Join(stateDir, "bin", "model-gateway"),
				SourceBinary:   filepath.Join(home, "source-bin"),
				Version:        "0.57.0",
				EndState:       "stale",
				SessionsClosed: tt.initialClosed,
			}
			origOpts := opts

			var checkCalls int
			var seenOpts engine.Options
			sentinel := errors.New("gateway port is occupied")
			fx := engine.Effects{
				Check: func(_ context.Context, o engine.Options, _ string) (engine.Snapshot, error) {
					checkCalls++
					seenOpts = o
					return engine.Snapshot{}, sentinel
				},
				HookImage: func(_ string, data []byte) ([]byte, error) { return data, nil },
				RestoreHooks: func(_ string, cur, _, _ []byte) ([]byte, bool, error) {
					return cur, false, nil
				},
				Install: func(context.Context, string, string, string) error { return nil },
				Start:   func(context.Context, string, string) error { return nil },
				Observe: func(context.Context, string, string) (string, procinfo.Record, error) {
					return "absent", procinfo.Record{}, nil
				},
				Stop: func(context.Context, procinfo.Record) error { return nil },
			}

			var out, errOut bytes.Buffer
			code := climigrate.Run(t.Context(), tt.args, opts, fx, &out, &errOut)

			if diff := gocmp.Diff(origOpts, opts); diff != "" {
				t.Errorf("caller Options mutated (-want +got):\n%s", diff)
			}
			if code != 1 {
				t.Errorf("exit code = %d, want 1 (stdout=%q stderr=%q)", code, out.String(), errOut.String())
			}
			if diff := gocmp.Diff("", out.String()); diff != "" {
				t.Errorf("stdout mismatch (-want +got):\n%s", diff)
			}
			if tt.wantForward {
				if checkCalls != 1 {
					t.Fatalf("Check calls = %d, want 1", checkCalls)
				}
				if diff := gocmp.Diff(tt.wantEndState, seenOpts.EndState); diff != "" {
					t.Errorf("forwarded EndState mismatch (-want +got):\n%s", diff)
				}
				if seenOpts.SessionsClosed != tt.wantSessionsClosed {
					t.Errorf("forwarded SessionsClosed = %t, want %t", seenOpts.SessionsClosed, tt.wantSessionsClosed)
				}
				wantErr := "model-gateway: migration refused: gateway port is occupied.\n"
				if diff := gocmp.Diff(wantErr, errOut.String()); diff != "" {
					t.Errorf("stderr mismatch (-want +got):\n%s", diff)
				}
			} else {
				if checkCalls != 0 {
					t.Errorf("Check calls = %d, want 0 on Rollback", checkCalls)
				}
				wantErr := "model-gateway: migration refused: no migration journal.\n"
				if diff := gocmp.Diff(wantErr, errOut.String()); diff != "" {
					t.Errorf("stderr mismatch (-want +got):\n%s", diff)
				}
			}
		})
	}
}
