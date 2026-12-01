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

package status_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/readiness"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
	"github.com/zchee/claude-code-model-gateway/internal/status"
)

// statusRowsTRunning is the listing's health document of the rows that sample a running supervisor.
const statusRowsTRunning = `{"ok":true,"version":"1.2.3"}`

// statusRowsTReadWith runs Read under ctx and returns its error; a panic is returned as panicked, never re-raised,
// so that it fails only its row.
func statusRowsTReadWith(ctx context.Context, call cmdctx.Call) (snapshot status.Snapshot, panicked any, err error) {
	defer func() {
		if p := recover(); p != nil {
			panicked = p
		}
	}()
	snapshot, err = status.Read(ctx, call)
	return snapshot, nil, err
}

func TestStatusRegressionStableCommandPath(t *testing.T) {
	tests := map[string]struct {
		// env is added to the call's environment; HOME and USERPROFILE are removed from it, so that the resolver asks
		// the injected home lookup.
		env map[string]string
	}{
		// Rejects a sample that substitutes the running executable, an empty path or a second home lookup for a stable
		// command path it could not resolve and goes on to probe. The home lookup refuses only its first call and
		// answers every later one, so a sample that asks again goes on; the state root, the plugin root and the Claude
		// and proxy configuration directories are all given, so that only the stable path, which no override moves,
		// asks the home lookup.
		"error: an unresolvable stable command path is returned before any probe": {
			env: map[string]string{
				"CLAUDE_PLUGIN_ROOT":      "{root}/plugin/model-gateway",
				"CLAUDE_CONFIG_DIR":       "{root}/claude",
				"CCP_CONFIG_DIR":          "{root}/proxy-config",
				"XDG_CONFIG_HOME":         "{root}/config",
				"MODEL_GATEWAY_STATE_DIR": "{state}",
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := statCoreTNewFixture(t)
			proxy := statCoreTServe(t, statCoreTAnswer("/v1/models", `{"object":"list","data":[]}`))
			listing := statCoreTServe(t, statCoreTAnswer("/healthz", statusRowsTRunning))
			delete(f.env, "HOME")
			delete(f.env, "USERPROFILE")
			dirs := strings.NewReplacer("{root}", f.root, "{state}", f.state)
			for key, value := range tt.env {
				f.env[key] = filepath.FromSlash(dirs.Replace(value))
			}
			f.env["CODEX_GATEWAY_PROXY_PORT"] = proxy.port
			f.env["CODEX_GATEWAY_PORT"] = listing.port
			// An installed proxy, so that a sample that goes on would ask its /v1/models; it cannot execute.
			f.writeState(t, "bin/"+statCoreTProxyName(), "")

			// homeRefused is the error the injected home lookup returns on its first call.
			homeRefused := errors.New("the fixture's home lookup refuses its first call")
			var homeCalls, executableCalls atomic.Int64
			call := f.call()
			call.Paths = paths.New(call.Lookup, func() (string, error) {
				if homeCalls.Add(1) == 1 {
					return "", homeRefused
				}
				return f.home, nil
			}, call.Cwd)
			call.Executable = func() (string, error) {
				executableCalls.Add(1)
				return "", errors.New("the running executable is not the stable command path")
			}

			_, panicked, err := statusRowsTReadWith(t.Context(), call)
			if panicked != nil {
				t.Errorf("Read panicked: %v", panicked)
				return
			}
			if !errors.Is(err, homeRefused) {
				t.Errorf("Read() error = %v, want the stable command path's error, which wraps the home lookup's %q (home lookup called %d times)", err, homeRefused, homeCalls.Load())
			}
			if n := executableCalls.Load(); n != 0 {
				t.Errorf("Read asked for the running executable %d times, want 0: it is never a substitute for the stable command path", n)
			}
			for _, s := range []struct {
				role   string
				server *statCoreTServer
			}{{"proxy", proxy}, {"listing", listing}} {
				if n := s.server.conns.Load(); n != 0 {
					t.Errorf("the %s port :%s accepted %d connections before this check, want 0: no probe follows the failed path", s.role, s.server.port, n)
				}
			}
		})
	}
}

// statusRowsTReportErr runs Report and returns its error; a panic is returned as panicked, never re-raised, so that
// it fails only its row.
func statusRowsTReportErr(call cmdctx.Call, snapshot status.Snapshot) (panicked any, err error) {
	defer func() {
		if p := recover(); p != nil {
			panicked = p
		}
	}()
	return nil, status.Report(call, snapshot)
}

func TestStatusRegressionJavaScriptConversion(t *testing.T) {
	const updated = `,"updatedAt":` + statCoreTFutureMillis
	tests := map[string]struct {
		// health is the running supervisor's health document.
		health string
		// files are written below the state root before the report, by slash-separated name.
		files map[string]string
	}{
		// Rejects a report that prints an object's default text for a model count whose own toString is not a
		// function: JavaScript's string conversion of it throws, so the source's status fails there.
		"error: a model count that is an object with its own non-callable toString": {
			health: `{"ok":true,"version":"1.2.3","models":{"toString":null},"proxyRecovery":true}`,
		},
		// Rejects a report that checks the count itself but joins an array's elements with their default text: an
		// array converts each element, and the element's conversion throws.
		"error: a model count that is an array holding such an object": {
			health: `{"ok":true,"version":"1.2.3","models":[{"toString":null}],"proxyRecovery":true}`,
		},
		// Rejects a report that looks up the catalog note under an object's default text: the lookup converts the key
		// to a string first, and that conversion throws.
		"error: a catalog key that is an object with its own non-callable toString": {
			health: `{"ok":true,"version":"1.2.3","models":12,"catalog":{"toString":null},"proxyRecovery":true}`,
		},
		// Rejects a report that prints an object's default text for a failed refresh's error: the catalog sentence
		// interpolates it, and that conversion throws. The document is otherwise valid, so that the source's reader
		// keeps the error member.
		"error: a catalog error text that is an object with its own non-callable toString": {
			health: `{"ok":true,"version":"1.2.3","models":12,"proxyRecovery":true}`,
			files:  map[string]string{"anthropic-models.json": `{"data":[]` + updated + `,"error":{"toString":null}}`},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := statCoreTNewFixture(t)
			for file, body := range tt.files {
				f.writeState(t, file, body)
			}
			snapshot := status.Snapshot{
				Shim: shimstate.Decide(shimstate.Evidence{Owner: ownership.Owner{Class: ownership.Ours, PID: 4242}, Health: statCoreTHealth(t, tt.health)}),
				Codex: readiness.CodexReadiness{
					Ready:   true,
					State:   "ready",
					Message: statCoreTReadyMessage,
					Checks:  statCoreTChecks(true, true, true),
				},
			}

			panicked, err := statusRowsTReportErr(f.call(), snapshot)
			if panicked != nil {
				t.Errorf("Report panicked: %v", panicked)
				return
			}
			if err == nil {
				t.Errorf("Report() error = nil, want a formatting error: the value cannot be converted to text")
			}
			for _, s := range []struct {
				stream string
				text   string
			}{{"log", f.log.String()}, {"direct output", f.output.String()}, {"diagnostics", f.errs.String()}} {
				if strings.Contains(s.text, "[object Object]") {
					t.Errorf("Report() wrote [object Object] to the %s:\n%s", s.stream, s.text)
				}
			}
			t.Logf("Report() error: %v; log:\n%s", err, f.log.String())
		})
	}
}
