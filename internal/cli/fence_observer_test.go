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

//go:build darwin || linux

package cli_test

import (
	"bytes"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli"
	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
)

func TestRunProcessObserverNotPassedToOtherRoutes(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		args       []string
		env        map[string]string
		wantStatus int
	}{
		"success: version does not invoke ObserveWorkerStartFence": {
			args:       []string{"model-gateway", "version"},
			wantStatus: 0,
		},
		"error: unknown command does not invoke ObserveWorkerStartFence": {
			args:       []string{"model-gateway", "not-a-command"},
			wantStatus: 1,
		},
		"error: status error does not invoke ObserveWorkerStartFence": {
			args:       []string{"model-gateway", "status"},
			env:        map[string]string{"CODEX_GATEWAY_PORT": "not-a-port"},
			wantStatus: 1,
		},
		"error: stop does not invoke ObserveWorkerStartFence": {
			args:       []string{"model-gateway", "stop"},
			env:        map[string]string{"MODEL_GATEWAY_STATE_DIR": "relative/state"},
			wantStatus: 1,
		},
		"error: serve-worker does not invoke ObserveWorkerStartFence": {
			args:       []string{"model-gateway", "serve-worker"},
			env:        map[string]string{"MODEL_GATEWAY_CONTROL_FDS": "3"},
			wantStatus: 1,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			home := t.TempDir()
			env := map[string]string{"HOME": home}
			maps.Copy(env, tc.env)
			environ := make([]string, 0, len(env))
			for _, k := range slices.Sorted(maps.Keys(env)) {
				environ = append(environ, k+"="+env[k])
			}
			var calls atomic.Int32
			var stdout, stderr bytes.Buffer
			got := cli.RunProcess(tc.args, strings.NewReader(""), &stdout, &stderr, cli.Process{
				Lookup: func(key string) (string, bool) {
					v, ok := env[key]
					return v, ok
				},
				Environ:    func() []string { return environ },
				Home:       func() (string, error) { return home, nil },
				Cwd:        func() (string, error) { return home, nil },
				Executable: func() (string, error) { return "", nil },
				ObserveWorkerStartFence: func(serveshim.WorkerStartFencePhase, int) {
					calls.Add(1)
				},
			})
			if diff := gocmp.Diff(tc.wantStatus, got); diff != "" {
				t.Errorf("exit status mismatch (-want +got):\n%s\nstderr: %s", diff, stderr.String())
			}
			if n := calls.Load(); n != 0 {
				t.Errorf("ObserveWorkerStartFence called %d times on route %q; want 0", n, tc.args[1])
			}
		})
	}
}
