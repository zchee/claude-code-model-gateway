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

package serveworker_test

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/serveworker"
	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
)

func TestWorkerTokenObservesCancellation(t *testing.T) {
	tests := map[string]struct {
		explicit bool
	}{
		"error: cancellation while an explicit state root is resolved creates no control token": {explicit: true},
		"error: cancellation while the default state root is resolved creates no control token": {},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			home, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			state, overrides := filepath.Join(home, ".claude", "claude-model-gateway"), map[string]string(nil)
			if tc.explicit {
				state = filepath.Join(home, "state")
				overrides = map[string]string{"MODEL_GATEWAY_STATE_DIR": state}
			}
			if err := os.MkdirAll(state, 0o700); err != nil {
				t.Fatal(err)
			}
			// Valid JSON that the window settings refuse: a worker that went past the token stops right after it,
			// before any listener, instead of serving.
			if err := os.WriteFile(filepath.Join(state, "context-window.json"), []byte(`{"compactAt":null}`), 0o600); err != nil {
				t.Fatal(err)
			}
			before := workerCancelTTree(t, home)
			env := gatewaytest.NewEnv(home, nil, nil, overrides)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			reached := 0
			lookup := func(key string) (string, bool) {
				if key == "MODEL_GATEWAY_STATE_DIR" {
					reached++
					// The worker ends here, after its stop watchers are armed and before the token step.
					cancel()
				}
				v, ok := env[key]
				return v, ok
			}
			var stdout, stderr bytes.Buffer
			runErr := serveworker.Run(ctx, serveworker.Options{
				Lookup: lookup,
				Home:   func() (string, error) { return home, nil },
				Cwd:    func() (string, error) { return home, nil },
				Stdout: &stdout,
				Stderr: &stderr,
			})
			if reached == 0 {
				t.Fatalf("the worker never resolved MODEL_GATEWAY_STATE_DIR, so the cancellation point was not reached; Run = %v", runErr)
			}
			if _, err := os.Lstat(filepath.Join(state, "control-token")); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("control token after cancellation: %v; want no token", err)
			}
			if diff := gocmp.Diff(before, workerCancelTTree(t, home)); diff != "" {
				t.Errorf("the worker wrote after cancellation (-before +after):\n%s", diff)
			}
			if !errors.Is(runErr, context.Canceled) && (runErr == nil || !strings.Contains(runErr.Error(), context.Canceled.Error())) {
				t.Errorf("Run = %v; want the cancellation reported", runErr)
			}
			if strings.Contains(stdout.String(), "listening") {
				t.Errorf("the worker reported a listener after cancellation: %q", &stdout)
			}
		})
	}
}

// workerCancelTTree lists every entry below base with its mode and, for a regular file, its bytes.
func workerCancelTTree(t *testing.T, base string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(base, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		value := info.Mode().String()
		if info.Mode().IsRegular() {
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			value += " " + string(data)
		}
		out[path] = value
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}
