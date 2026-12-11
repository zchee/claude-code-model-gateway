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

//go:build process && (linux || darwin)

package ensure_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/ensure"
	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-model-gateway/internal/launch"
)

func TestEnsureRefusesProxyLinkBeforeWiringRepair(t *testing.T) {
	tests := map[string]struct{ mode os.FileMode }{
		"error: group-writable target in an unwired project": {mode: 0o720},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewEnsureFixture(t)
			for _, key := range []string{"CODEX_GATEWAY_PORT", "CODEX_GATEWAY_PROXY_PORT", "CODEX_GATEWAY_WORKER_PORT"} {
				f.env[key] = strconv.Itoa(gatewaytest.ReservePort(t, os.TempDir()))
			}
			const orphan = `{"env":{"CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY":"1"}}` + "\n"
			setupCliTWriteFile(t, f.localSettings, orphan, 0o600)
			target := filepath.Join(f.root, "manual-proxy")
			setupCliTWriteFile(t, target, "#!/bin/sh\nprintf '%s\\n' 'claude-code-proxy 1.2.3'\n", 0o700)
			if err := os.Chmod(target, tt.mode); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Dir(f.proxyBin), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, f.proxyBin); err != nil {
				t.Fatal(err)
			}
			var probeCalls, startCalls int
			lc := setupCliTBaseLifecycle()
			lc.ProbeVersion = func(context.Context, string, []string) (string, error) {
				probeCalls++
				return "1.2.3", nil
			}
			lc.Start = func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
				startCalls++
				return launch.Outcome{OK: true}, nil
			}

			code := ensure.Run(ensure.WithLifecycle(t.Context(), lc), f.call(), false)

			if diff := gocmp.Diff(1, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; stdout=%q stderr=%q", diff, f.stdout.String(), f.stderr.String())
			}
			if diff := gocmp.Diff(fmt.Sprintf("model-gateway: unsafe proxy binary %s\n", f.proxyBin), f.stderr.String()); diff != "" {
				t.Errorf("stderr (-want +got):\n%s", diff)
			}
			if probeCalls != 0 || startCalls != 0 {
				t.Errorf("ensure called probe %d times and start %d times; want neither", probeCalls, startCalls)
			}
			if strings.Contains(f.stdout.String(), "repaired leftover gateway settings") {
				t.Errorf("unexpected wiring repair receipt: %q", f.stdout.String())
			}
			got, err := os.ReadFile(f.localSettings)
			if err != nil {
				t.Fatal(err)
			}
			if diff := gocmp.Diff(orphan, string(got)); diff != "" {
				t.Errorf("project-local settings (-want +got):\n%s", diff)
			}
		})
	}
}
