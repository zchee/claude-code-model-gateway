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

//go:build process && (linux || darwin)

package setup_test

import (
	"context"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/setup"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
)

// TestSetupRefusesUnknownGatewayOwner verifies that setup refuses an unidentified gateway-port listener without sending any /restart or /drain HTTP requests.
func TestSetupRefusesUnknownGatewayOwner(t *testing.T) {
	tests := map[string]struct {
		seedWrongRecord bool
	}{
		"error: unidentified listener without guardian record refuses before any HTTP request": {},
		"error: unidentified listener with mismatched guardian record refuses before any HTTP request": {
			seedWrongRecord: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewFixture(t)
			f.env["CODEX_GATEWAY_DRAIN_TIMEOUT_MS"] = "200"

			gwEnv := gatewaytest.NewEnv(f.root, nil, nil, nil)
			var workerReqs atomic.Int32
			workerURL := gwEnv.StartUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				workerReqs.Add(1)
				http.NotFound(w, nil)
			}))
			f.env["CODEX_GATEWAY_WORKER_PORT"] = strings.TrimPrefix(workerURL, "http://127.0.0.1:")

			holder := f.startDecoyNodeListener(t, "unknown-owner", "unrelated-listener")
			f.env["CODEX_GATEWAY_PORT"] = holder.port

			if tt.seedWrongRecord {
				if err := f.writeOwnedRecordErr(os.Getpid(), holder.portNum, "mismatch-token"); err != nil {
					t.Fatal(err)
				}
			}

			stageSrc := filepath.Join(f.root, "stage-src-proxy")
			f.writeProxy(t, f.proxyBin, "claude-code-proxy 0.8.0")
			f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0")

			var startCalls atomic.Int32
			lc := setupCliTDefaultLifecycle(func() string { return stageSrc })
			lc.Start = func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
				startCalls.Add(1)
				return launch.Outcome{OK: true}, nil
			}

			code, ok := setupCliTRun(t, setup.WithLifecycle(t.Context(), lc), f.call(), false)
			if !ok {
				return
			}
			if diff := gocmp.Diff(1, code); diff != "" {
				t.Errorf("exit code mismatch (-want +got):\n%s\nlog=%s\nerr=%s", diff, f.log.String(), f.errs.String())
			}
			if !strings.Contains(f.errs.String(), "could not confirm the owner") {
				t.Errorf("stderr = %q, want substring %q", f.errs.String(), "could not confirm the owner")
			}
			if startCalls.Load() != 0 {
				t.Errorf("lc.Start called %d times, want 0", startCalls.Load())
			}
			if raw, err := os.ReadFile(holder.reqLogPath); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("unknown listener received unexpected HTTP requests: err=%v, log=%q", err, string(raw))
			}
			if workerReqs.Load() != 0 {
				t.Errorf("worker port received %d requests, want 0", workerReqs.Load())
			}
			if tt.seedWrongRecord {
				if _, err := os.Stat(filepath.Join(f.stateDir, "guardian.pid.json")); err != nil {
					t.Errorf("existing guardian.pid.json must stay intact on refusal: %v", err)
				}
			}
		})
	}
}
