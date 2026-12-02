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

//go:build unix

package cli

import (
	"bytes"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
)

func TestLaunchGatewayWithHealthPortSelection(t *testing.T) {
	tests := map[string]struct {
		workerPort string
		setWorker  bool
		wantHealth uint16
	}{
		"success: unset worker port defaults health port to public port": {
			wantHealth: 18764,
		},
		"success: separate valid worker port sets health port independently": {
			workerPort: "19123",
			setWorker:  true,
			wantHealth: 19123,
		},
		"success: zero worker port falls back to public port": {
			workerPort: "0",
			setWorker:  true,
			wantHealth: 18764,
		},
		"success: negative worker port falls back to public port": {
			workerPort: "-1",
			setWorker:  true,
			wantHealth: 18764,
		},
		"success: non-numeric worker port falls back to public port": {
			workerPort: "not-a-port",
			setWorker:  true,
			wantHealth: 18764,
		},
		"success: fractional worker port falls back to public port": {
			workerPort: "19123.5",
			setWorker:  true,
			wantHealth: 18764,
		},
		"success: out-of-range worker port falls back to public port": {
			workerPort: "65536",
			setWorker:  true,
			wantHealth: 18764,
		},
		"success: NaN worker port falls back to public port": {
			workerPort: "NaN",
			setWorker:  true,
			wantHealth: 18764,
		},
		"success: Infinity worker port falls back to public port": {
			workerPort: "Infinity",
			setWorker:  true,
			wantHealth: 18764,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			home := filepath.Join(t.TempDir(), "home")
			env := testEnv{
				"HOME":               home,
				"CODEX_GATEWAY_PORT": "18764",
			}
			if tt.setWorker {
				env["CODEX_GATEWAY_WORKER_PORT"] = tt.workerPort
			}
			resolver := paths.New(env.lookup, func() (string, error) { return home, nil }, func() (string, error) { return home, nil })
			var logBuf, outBuf, errBuf bytes.Buffer
			gw, err := launchGatewayWith(
				env.lookup,
				resolver,
				argscan.Streams{Log: &logBuf, Output: &outBuf, Error: &errBuf},
				func() (string, error) {
					return filepath.Join(home, ".claude", "model-gateway", "bin", "model-gateway"), nil
				},
				func() []string { return nil },
				"1.2.3",
				nil,
				false,
			)
			if err != nil {
				t.Fatalf("launchGatewayWith() error = %v", err)
			}
			if diff := gocmp.Diff(uint16(18764), gw.PublicPort); diff != "" {
				t.Errorf("PublicPort mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(uint16(18764), gw.Shim.PublicPort); diff != "" {
				t.Errorf("Shim.PublicPort mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.wantHealth, gw.Shim.HealthPort); diff != "" {
				t.Errorf("Shim.HealthPort mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
