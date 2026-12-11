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

//go:build (linux || darwin) && process

package setup_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/setup"
	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/migrate"
	statuscore "github.com/zchee/claude-model-gateway/internal/status"
)

// TestSetupRechecksEvidenceAfterHandoffWaits runs setup's restart fallback against an owned guardian whose control
// exchange is answered by an in-process transport, and lands Node runtime residue in the legacy directory at one of
// the two waits of the exchange: inside the reply to POST /restart, and inside the drain wait (on the first ownership
// probe budget lookup after the /drain reply, which the drain poll makes before it samples the guardian). Neither may
// be followed by another control request or by a force-stop.
func TestSetupRechecksEvidenceAfterHandoffWaits(t *testing.T) {
	const token = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	tests := map[string]struct {
		arrival string
		posts   []string
	}{
		"success: clean restart fallback drains and starts": {
			posts: []string{"POST /restart", "POST /drain"},
		},
		"error: residue in the restart reply forbids the drain request": {
			arrival: "restart-reply",
			posts:   []string{"POST /restart"},
		},
		"error: residue during the drain wait forbids the force-stop": {
			arrival: "drain-wait",
			posts:   []string{"POST /restart", "POST /drain"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewFixture(t)
			legacy := filepath.Join(f.home, ".claude", "model-gateway")
			setupCliTMkdir(t, legacy, 0o700)
			guardian := f.startOwnedGuardian(t, "handoff", token, setupCliTShimCfg{}, true)
			f.env["CODEX_GATEWAY_PORT"] = guardian.port
			f.env["CODEX_GATEWAY_PROXY_PORT"] = strconv.Itoa(int(setupMatTFreePort(t)))
			f.env["CODEX_GATEWAY_DRAIN_TIMEOUT_MS"] = "1"
			stageSrc := filepath.Join(f.root, "staged-proxy")
			f.writeProxy(t, f.proxyBin, "claude-code-proxy 0.8.0")
			f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0")
			record := filepath.Join(f.stateDir, "guardian.pid.json")

			residue := filepath.Join(legacy, "guardian.pid")
			var (
				landOnce sync.Once
				landed   atomic.Bool
				landErr  error
			)
			land := func() {
				landOnce.Do(func() {
					landErr = os.WriteFile(residue, []byte("fixture residue\n"), 0o600)
					landed.Store(true)
				})
			}
			var drainReplied atomic.Bool
			call := f.call()
			lookup := call.Lookup
			call.Lookup = func(key string) (string, bool) {
				if tt.arrival == "drain-wait" && key == "CODEX_GATEWAY_PROBE_TIMEOUT_MS" && drainReplied.Load() {
					land()
				}
				return lookup(key)
			}

			lc := setupCliTDefaultLifecycle(func() string { return stageSrc })
			lc.ReadStatus = func(context.Context, cmdctx.Call) (statuscore.Snapshot, error) { return statuscore.Snapshot{}, nil }
			var (
				postsMu sync.Mutex
				posts   []string
			)
			lc.HTTPClient = &http.Client{Transport: setupCliTRoundTripFunc(func(r *http.Request) (*http.Response, error) {
				postsMu.Lock()
				posts = append(posts, r.Method+" "+r.URL.Path)
				postsMu.Unlock()
				if r.URL.Host != "127.0.0.1:"+guardian.port || r.Method != http.MethodPost {
					return nil, fmt.Errorf("unexpected handoff request %s %s", r.Method, r.URL)
				}
				var status int
				switch r.URL.Path {
				case "/restart":
					status = http.StatusNotFound
					if tt.arrival == "restart-reply" {
						land()
					}
				case "/drain":
					status = http.StatusAccepted
					if tt.arrival == "" {
						// The clean guardian finishes its drain and exits before the reply is read.
						if err := errors.Join(guardian.stdinW.Close(), guardian.join()); err != nil {
							return nil, err
						}
					}
					drainReplied.Store(true)
				default:
					return nil, fmt.Errorf("unexpected handoff path %s", r.URL.Path)
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(""))}, nil
			})}
			var starts atomic.Int32
			lc.Start = func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
				starts.Add(1)
				return launch.Outcome{OK: true}, nil
			}

			code, ok := setupCliTRun(t, setup.WithLifecycle(t.Context(), lc), call, true)
			if !ok {
				return
			}

			postsMu.Lock()
			gotPosts := posts
			postsMu.Unlock()
			if tt.arrival == "" {
				if diff := gocmp.Diff(tt.posts, gotPosts); diff != "" {
					t.Errorf("handoff requests (-want +got):\n%s", diff)
				}
				if code != 0 || starts.Load() != 1 || guardian.alive(t.Context()) {
					t.Errorf("clean fallback did not start after the drain: exit=%d starts=%d stderr=%q", code, starts.Load(), f.errs.String())
				}
				return
			}
			if !landed.Load() || landErr != nil {
				t.Fatalf("fixture: residue did not land at %s: landed=%t err=%v; posts=%v stderr=%q", tt.arrival, landed.Load(), landErr, gotPosts, f.errs.String())
			}
			if diff := gocmp.Diff(tt.posts, gotPosts); diff != "" {
				t.Errorf("handoff requests after the residue (-want +got):\n%s", diff)
			}
			if !guardian.alive(t.Context()) {
				t.Errorf("setup stopped the proven guardian PID %d after new legacy evidence", guardian.pid)
			}
			if _, err := os.Lstat(record); errors.Is(err, fs.ErrNotExist) {
				t.Error("setup retired the guardian record after new legacy evidence")
			}
			want := migrate.LegacyInstallationMessage + "\n" + fmt.Sprintf("model-gateway: cause: %q is a Node gateway runtime file.\n", residue)
			if code != 1 || starts.Load() != 0 || !strings.Contains(f.errs.String(), want) {
				t.Errorf("setup did not refuse at the handoff boundary: exit=%d starts=%d stderr=%q", code, starts.Load(), f.errs.String())
			}
		})
	}
}
