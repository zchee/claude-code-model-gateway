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

//go:build process && (darwin || linux)

package cli

import (
	"bytes"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func shadowCLITRecover(t *testing.T, call func()) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("the call panicked: %v", r)
		}
	}()
	call()
}

func TestShadowCommandGate(t *testing.T) {
	tests := map[string]struct {
		env        map[string]string
		argv       []string
		wantCode   int
		wantStdout string
		wantStderr string
		wantCalls  int
	}{
		"error: empty argv in shadow mode refused before resolution": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "1"},
			argv:       []string{"model-gateway"},
			wantCode:   1,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
		"error: start in shadow mode refused before resolution": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "1"},
			argv:       []string{"model-gateway", "start"},
			wantCode:   1,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
		"error: setup in shadow mode refused before resolution": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "1"},
			argv:       []string{"model-gateway", "setup"},
			wantCode:   1,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
		"error: login in shadow mode refused before resolution": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "1"},
			argv:       []string{"model-gateway", "login"},
			wantCode:   1,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
		"error: ensure in shadow mode refused before resolution": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "1"},
			argv:       []string{"model-gateway", "ensure"},
			wantCode:   1,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
		"error: recover in shadow mode refused before resolution": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "1"},
			argv:       []string{"model-gateway", "recover"},
			wantCode:   1,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
		"error: models in shadow mode refused before resolution": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "1"},
			argv:       []string{"model-gateway", "models"},
			wantCode:   1,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
		"error: catalog in shadow mode refused before resolution": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "1"},
			argv:       []string{"model-gateway", "catalog"},
			wantCode:   1,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
		"error: pin in shadow mode refused before resolution": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "1"},
			argv:       []string{"model-gateway", "pin"},
			wantCode:   1,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
		"error: context-window in shadow mode refused before resolution": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "1"},
			argv:       []string{"model-gateway", "context-window"},
			wantCode:   1,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
		"error: env in shadow mode refused before resolution": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "1"},
			argv:       []string{"model-gateway", "env"},
			wantCode:   1,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
		"error: readiness-gate in shadow mode refused before resolution": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "1"},
			argv:       []string{"model-gateway", "readiness-gate"},
			wantCode:   1,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
		"error: version in shadow mode refused before resolution": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "1"},
			argv:       []string{"model-gateway", "version"},
			wantCode:   1,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
		"error: completion in shadow mode refused before resolution": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "1"},
			argv:       []string{"model-gateway", "completion", "zsh"},
			wantCode:   1,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
		"error: cobra __complete in shadow mode refused before resolution": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "1"},
			argv:       []string{"model-gateway", "__complete", ""},
			wantCode:   1,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
		"error: doctor with extra arg in shadow mode refused before resolution": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "1"},
			argv:       []string{"model-gateway", "doctor", "--json"},
			wantCode:   1,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
		"error: status --json with extra arg in shadow mode refused before resolution": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "1"},
			argv:       []string{"model-gateway", "status", "--json", "--extra"},
			wantCode:   1,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
		"error: bare shadow in shadow mode refused before resolution": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "1"},
			argv:       []string{"model-gateway", "shadow"},
			wantCode:   1,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
		"error: shadow preflight outside shadow mode refused": {
			env:        map[string]string{},
			argv:       []string{"model-gateway", "shadow", "preflight"},
			wantCode:   1,
			wantStderr: "model-gateway: shadow mode is not enabled.\n",
		},
		"error: shadow report outside shadow mode with non-1 value refused": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "true"},
			argv:       []string{"model-gateway", "shadow", "report"},
			wantCode:   1,
			wantStderr: "model-gateway: shadow mode is not enabled.\n",
		},
		"error: bare shadow outside shadow mode prints usage and exits two": {
			env:        map[string]string{},
			argv:       []string{"model-gateway", "shadow"},
			wantCode:   2,
			wantStderr: "usage: model-gateway shadow (preflight | report)\n",
		},
		"error: shadow unknown outside shadow mode prints usage and exits two": {
			env:        map[string]string{"MODEL_GATEWAY_SHADOW": "0"},
			argv:       []string{"model-gateway", "shadow", "other"},
			wantCode:   2,
			wantStderr: "usage: model-gateway shadow (preflight | report)\n",
		},
		"error: shadow preflight with extra arg outside shadow mode prints usage and exits two": {
			env:        map[string]string{},
			argv:       []string{"model-gateway", "shadow", "preflight", "--extra"},
			wantCode:   2,
			wantStderr: "usage: model-gateway shadow (preflight | report)\n",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			shadowCLITRecover(t, func() {
				var factCalls atomic.Int32
				var stdout, stderr bytes.Buffer
				got := RunProcess(tt.argv, strings.NewReader(""), &stdout, &stderr, Process{
					Lookup: func(k string) (string, bool) {
						v, ok := tt.env[k]
						return v, ok
					},
					Environ: func() []string {
						factCalls.Add(1)
						return nil
					},
					Home: func() (string, error) {
						factCalls.Add(1)
						return "", errNoHome
					},
					Cwd: func() (string, error) {
						factCalls.Add(1)
						return "", errNoCwd
					},
					Executable: func() (string, error) {
						factCalls.Add(1)
						return "", errNoExecutable
					},
				})
				if diff := gocmp.Diff(tt.wantCode, got); diff != "" {
					t.Errorf("exit status mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(tt.wantStdout, stdout.String()); diff != "" {
					t.Errorf("stdout mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(tt.wantStderr, stderr.String()); diff != "" {
					t.Errorf("stderr mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(int32(tt.wantCalls), factCalls.Load()); diff != "" {
					t.Errorf("process fact callback count mismatch (-want +got):\n%s", diff)
				}
			})
		})
	}

	t.Run("success: shadow preflight dispatches through cli.RunProcess without creating writes", func(t *testing.T) {
		shadowCLITRecover(t, func() {
			resolved, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			shadowRoot := filepath.Join(resolved, "shadow-state")
			homeDir := filepath.Join(resolved, "home")
			env := map[string]string{
				"MODEL_GATEWAY_SHADOW":      "1",
				"MODEL_GATEWAY_STATE_DIR":   shadowRoot,
				"CODEX_GATEWAY_PORT":        "21001",
				"CODEX_GATEWAY_WORKER_PORT": "21002",
				"CODEX_GATEWAY_PROXY_PORT":  "18765",
			}
			var entries []string
			for k, v := range env {
				entries = append(entries, k+"="+v)
			}
			var stdout, stderr bytes.Buffer
			got := RunProcess([]string{"model-gateway", "shadow", "preflight"}, strings.NewReader(""), &stdout, &stderr, Process{
				Lookup:     func(k string) (string, bool) { v, ok := env[k]; return v, ok },
				Environ:    func() []string { return entries },
				Home:       func() (string, error) { return homeDir, nil },
				Executable: func() (string, error) { return filepath.Join(resolved, "bin", "model-gateway"), nil },
			})
			if diff := gocmp.Diff(0, got); diff != "" {
				t.Errorf("exit status mismatch (-want +got):\n%s; stderr=%q", diff, stderr.String())
			}
			if diff := gocmp.Diff("", stderr.String()); diff != "" {
				t.Errorf("stderr mismatch (-want +got):\n%s", diff)
			}
			for _, wantLine := range []string{
				"state " + shadowRoot + "\n",
				"write " + filepath.Join(shadowRoot, "soak.key") + "\n",
				"write " + filepath.Join(shadowRoot, "soak.order") + "\n",
				"bind 127.0.0.1:21001\n",
				"bind 127.0.0.1:21002\n",
				"dial 127.0.0.1:18765\n",
			} {
				if !strings.Contains(stdout.String(), wantLine) {
					t.Errorf("preflight stdout missing %q:\n%s", wantLine, stdout.String())
				}
			}
			for _, dir := range []string{shadowRoot, homeDir} {
				if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("shadow preflight created or touched %s (stat err = %v)", dir, err)
				}
			}
		})
	})
}

func TestShadowHealthConsumer(t *testing.T) {
	tests := map[string]struct {
		verb       string
		jsonOutput bool
		status     int
		body       string
		redirect   bool
		closed     bool
		wantCode   int
		wantStdout string
		wantStderr string
		wantHits   int32
	}{
		"success: status ready writes stdout and exits zero": {
			verb:       "status",
			status:     http.StatusOK,
			body:       `{"ok":true,"proxyRecovery":false,"codexReadiness":{"ready":true,"state":"ready","message":"Proxy /v1/models is answering; authentication was not checked.","checks":{"proxyModels":true,"codexAuth":"unknown"}}}`,
			wantCode:   0,
			wantStdout: "shadow status: ready; auth=unknown; proxyRecovery=false\n",
			wantHits:   1,
		},
		"success: doctor ready writes stdout and exits zero": {
			verb:       "doctor",
			status:     http.StatusOK,
			body:       `{"ok":true,"proxyRecovery":false,"codexReadiness":{"ready":true,"state":"ready","message":"Proxy /v1/models is answering; authentication was not checked.","checks":{"proxyModels":true,"codexAuth":"unknown"}}}`,
			wantCode:   0,
			wantStdout: "shadow doctor: ready; auth=unknown; proxyRecovery=false\n",
			wantHits:   1,
		},
		"success: status --json ready routes human line to stderr with empty stdout and exits zero": {
			verb:       "status",
			jsonOutput: true,
			status:     http.StatusOK,
			body:       `{"ok":true,"proxyRecovery":false,"codexReadiness":{"ready":true,"state":"ready","message":"Proxy /v1/models is answering; authentication was not checked.","checks":{"proxyModels":true,"codexAuth":"unknown"}}}`,
			wantCode:   0,
			wantStderr: "shadow status: ready; auth=unknown; proxyRecovery=false\n",
			wantHits:   1,
		},
		"error: status checking consumes first response without retry and exits one": {
			verb:       "status",
			status:     http.StatusOK,
			body:       `{"ok":true,"proxyRecovery":false,"codexReadiness":{"ready":false,"state":"checking","message":"Checking the proxy /v1/models endpoint.","checks":{"proxyModels":null,"codexAuth":"unknown"}}}`,
			wantCode:   1,
			wantStdout: "shadow status: checking; auth=unknown; proxyRecovery=false\n",
			wantHits:   1,
		},
		"error: status --json checking routes line to stderr without retry and exits one": {
			verb:       "status",
			jsonOutput: true,
			status:     http.StatusOK,
			body:       `{"ok":true,"proxyRecovery":false,"codexReadiness":{"ready":false,"state":"checking","message":"Checking the proxy /v1/models endpoint.","checks":{"proxyModels":null,"codexAuth":"unknown"}}}`,
			wantCode:   1,
			wantStderr: "shadow status: checking; auth=unknown; proxyRecovery=false\n",
			wantHits:   1,
		},
		"error: doctor proxy-down writes stdout and exits one": {
			verb:       "doctor",
			status:     http.StatusOK,
			body:       `{"ok":true,"proxyRecovery":false,"codexReadiness":{"ready":false,"state":"proxy-down","message":"Proxy /v1/models is unavailable; shadow mode does not start a proxy.","checks":{"proxyModels":false,"codexAuth":"unknown"}}}`,
			wantCode:   1,
			wantStdout: "shadow doctor: proxy-down; auth=unknown; proxyRecovery=false\n",
			wantHits:   1,
		},
		"error: ordinary boolean codexAuth in 200 body maps to proxy-down on single request": {
			verb:       "status",
			status:     http.StatusOK,
			body:       `{"ok":true,"proxyRecovery":true,"codexReadiness":{"ready":true,"state":"ready","message":"Proxy /v1/models is answering; authentication was not checked.","checks":{"proxyModels":true,"codexAuth":true}}}`,
			wantCode:   1,
			wantStdout: "shadow status: proxy-down; auth=unknown; proxyRecovery=false\n",
			wantHits:   1,
		},
		"error: non-200 health status maps to proxy-down on single request": {
			verb:       "status",
			jsonOutput: true,
			status:     http.StatusInternalServerError,
			body:       `{"error":"internal"}`,
			wantCode:   1,
			wantStderr: "shadow status: proxy-down; auth=unknown; proxyRecovery=false\n",
			wantHits:   1,
		},
		"error: malformed JSON maps to proxy-down": {
			verb:       "doctor",
			status:     http.StatusOK,
			body:       `{not-json`,
			wantCode:   1,
			wantStdout: "shadow doctor: proxy-down; auth=unknown; proxyRecovery=false\n",
			wantHits:   1,
		},
		"error: redirect is not followed and maps to proxy-down": {
			verb:       "status",
			redirect:   true,
			wantCode:   1,
			wantStdout: "shadow status: proxy-down; auth=unknown; proxyRecovery=false\n",
			wantHits:   1,
		},
		"error: unanswering health endpoint maps to proxy-down": {
			verb:       "status",
			closed:     true,
			wantCode:   1,
			wantStdout: "shadow status: proxy-down; auth=unknown; proxyRecovery=false\n",
			wantHits:   0,
		},
		"error: omitted proxyRecovery maps to proxy-down on single request": {
			verb:       "status",
			status:     http.StatusOK,
			body:       `{"ok":true,"codexReadiness":{"ready":true,"state":"ready","message":"Proxy /v1/models is answering; authentication was not checked.","checks":{"proxyModels":true,"codexAuth":"unknown"}}}`,
			wantCode:   1,
			wantStdout: "shadow status: proxy-down; auth=unknown; proxyRecovery=false\n",
			wantHits:   1,
		},
		"error: null proxyRecovery maps to proxy-down on single request": {
			verb:       "status",
			status:     http.StatusOK,
			body:       `{"ok":true,"proxyRecovery":null,"codexReadiness":{"ready":true,"state":"ready","message":"Proxy /v1/models is answering; authentication was not checked.","checks":{"proxyModels":true,"codexAuth":"unknown"}}}`,
			wantCode:   1,
			wantStdout: "shadow status: proxy-down; auth=unknown; proxyRecovery=false\n",
			wantHits:   1,
		},
		"error: ok false maps to proxy-down on single request": {
			verb:       "status",
			status:     http.StatusOK,
			body:       `{"ok":false,"proxyRecovery":false,"codexReadiness":{"ready":true,"state":"ready","message":"Proxy /v1/models is answering; authentication was not checked.","checks":{"proxyModels":true,"codexAuth":"unknown"}}}`,
			wantCode:   1,
			wantStdout: "shadow status: proxy-down; auth=unknown; proxyRecovery=false\n",
			wantHits:   1,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			shadowCLITRecover(t, func() {
				var targetHits atomic.Int32
				redirectTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					targetHits.Add(1)
					w.WriteHeader(http.StatusOK)
				}))
				defer redirectTarget.Close()

				var hits atomic.Int32
				baseURL := ""
				if tt.closed {
					var cfg net.ListenConfig
					ln, err := cfg.Listen(t.Context(), "tcp4", "127.0.0.1:0")
					if err != nil {
						t.Fatal(err)
					}
					port := ln.Addr().(*net.TCPAddr).Port
					_ = ln.Close()
					baseURL = "http://127.0.0.1:" + strconv.Itoa(port)
				} else {
					srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						hits.Add(1)
						if r.URL.Path != "/healthz" {
							w.WriteHeader(http.StatusNotFound)
							return
						}
						if tt.redirect {
							http.Redirect(w, r, redirectTarget.URL+"/healthz", http.StatusFound)
							return
						}
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(tt.status)
						_, _ = io.WriteString(w, tt.body)
					}))
					defer srv.Close()
					baseURL = srv.URL
				}

				var stdout, stderr bytes.Buffer
				got := ShadowHealth(t.Context(), tt.verb, tt.jsonOutput, baseURL, http.DefaultClient, &stdout, &stderr)
				if diff := gocmp.Diff(tt.wantCode, got); diff != "" {
					t.Errorf("exit status mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(tt.wantStdout, stdout.String()); diff != "" {
					t.Errorf("stdout mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(tt.wantStderr, stderr.String()); diff != "" {
					t.Errorf("stderr mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(tt.wantHits, hits.Load()); diff != "" {
					t.Errorf("/healthz request count mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(int32(0), targetHits.Load()); diff != "" {
					t.Errorf("redirect target hits mismatch (-want +got):\n%s", diff)
				}
			})
		})
	}
}
