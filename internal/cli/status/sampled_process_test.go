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

//go:build process

package status

import (
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// statusCliTAuthPrefix is how the readiness message of a sample without a signed-in account begins; the rest names
// the stable command path, which the sampled rows do not fix.
const statusCliTAuthPrefix = "Codex dispatch refused: ChatGPT sign-in is required. Run "

// statusCliTEndpoint is one loopback HTTP listener of the shared fixture that the row owns. It records every request
// it handled as "<method> <path>"; the shared fixture shuts it down, reports its serving errors and joins it in the
// row's cleanup. A record read after the command returned covers only the requests handled before that read.
type statusCliTEndpoint struct {
	port     string
	mu       sync.Mutex
	requests []string
}

// statusCliTStart serves body as JSON for "GET path" and 404 for every other method and path.
func statusCliTStart(t *testing.T, env gatewaytest.Environment, path, body string) *statusCliTEndpoint {
	t.Helper()
	e := new(statusCliTEndpoint)
	base := env.StartUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		e.mu.Lock()
		e.requests = append(e.requests, r.Method+" "+r.URL.Path)
		e.mu.Unlock()
		if r.Method != http.MethodGet || r.URL.Path != path {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	}))
	u, err := url.Parse(base)
	if err != nil {
		t.Fatalf("fixture error: the shared listener's address %q: %v", base, err)
	}
	_, port, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatalf("fixture error: the shared listener's address %q: %v", base, err)
	}
	e.port = port
	return e
}

// handled returns the requests the endpoint handled, sorted, so that a comparison covers the complete multiset.
func (e *statusCliTEndpoint) handled() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Sorted(slices.Values(e.requests))
}

// statusCliTProxyName is the installed proxy's file name on the running system.
func statusCliTProxyName() string {
	if runtime.GOOS == "windows" {
		return "claude-code-proxy.exe"
	}
	return "claude-code-proxy"
}

// statusCliTRequests is the complete set of requests each endpoint of a sampled row handled, by role.
type statusCliTRequests struct {
	Listing, Public, Proxy []string
}

// statusCliTTestSampled runs the command on its own sample of listeners the row owns. No fixture can sign in an
// account, so no sampled row is ready. The holder of the public port is the test process itself, whose classification
// depends on the system's process inspection, so the shim and ownership lines are located, not compared.
func statusCliTTestSampled(t *testing.T) {
	const (
		// cachedReady is a running supervisor's health whose own cached readiness says ready.
		cachedReady = `{"ok":true,"version":"1.2.3","models":7,"proxyRecovery":true,"codexReadiness":{"ready":true,"state":"ready","message":"cached","checks":{"proxyBinary":true,"proxyModels":true,"codexAuth":true,"shimRunning":true,"servingVersion":"1.2.3","installedVersion":"1.2.3","servingVersionMatches":true}}}`
		// withRemoteControl is a running supervisor's health that still carries the retired remote-control listener.
		withRemoteControl = `{"ok":true,"version":"1.2.3","models":7,"proxyRecovery":true,"compat":{"hostsDetected":true,"hostsLine":"127.0.0.1 api.anthropic.com","port80Bound":true,"reason":"fixture"}}`
		// notRunning is a supervisor's health that does not answer ok.
		notRunning = `{"ok":false,"version":"1.2.3","models":7,"proxyRecovery":true}`
	)
	sampledOnce := statusCliTRequests{Listing: []string{"GET /healthz"}, Proxy: []string{"GET /v1/models"}}
	tests := map[string]struct {
		// listing is the health document the listing port serves.
		listing string
		// env replaces settings of the call's environment after the ports were set.
		env map[string]string
		// running requires the report of a running shim (the model and recovery lines); otherwise the report of a shim
		// that is not running. Both are auth-missing reports. Ignored when refused is set.
		running bool
		// refused requires a refusal: nothing on the log and one diagnostic.
		refused bool
		// wantRequests is the complete set of requests each endpoint handled.
		wantRequests statusCliTRequests
	}{
		// Rejects a command that succeeds because the shim and the proxy answer, or because the shim's own cached
		// readiness says ready: the installed proxy cannot run, so no account is signed in.
		"error: an answering shim and proxy without a signed-in account exit one after the report": {
			listing:      cachedReady,
			running:      true,
			wantRequests: sampledOnce,
		},
		// Rejects a command that asks the listing's health or the proxy's model list a second time, for example once
		// for the report and once for the exit status, asks the public port for anything, or sends any other request
		// to any of the three listeners.
		"success: one invocation asks the listing's health once and the proxy's model list once": {
			listing:      cachedReady,
			running:      true,
			wantRequests: sampledOnce,
		},
		// Rejects a command that prints the retired remote-control listener section, which the source printed from
		// the live health document's compat member.
		"success: the health's remote-control listener fields add no lines": {
			listing:      withRemoteControl,
			running:      true,
			wantRequests: sampledOnce,
		},
		// Rejects a command that prints the model and recovery lines whatever the live sample says, or that leaves out
		// the message of a readiness that is not ready.
		"success: a shim that is not running drops the model and recovery lines and explains the readiness": {
			listing:      notRunning,
			wantRequests: sampledOnce,
		},
		// Rejects a command that reports success, or prints a report, for a call that cannot be sampled: the public
		// port setting is not a number.
		"error: a call that cannot be sampled exits one before anything is asked": {
			listing: cachedReady,
			env:     map[string]string{"CODEX_GATEWAY_PORT": "16x"},
			refused: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := statusCliTNewFixture(t)
			env := gatewaytest.NewEnv(f.root, nil, nil, nil)
			proxy := statusCliTStart(t, env, "/v1/models", `{"object":"list","data":[]}`)
			public := statusCliTStart(t, env, "/healthz", `{"ok":false,"version":"0.0.1","models":1}`)
			listing := statusCliTStart(t, env, "/healthz", tt.listing)
			f.env["CODEX_GATEWAY_PROXY_PORT"] = proxy.port
			f.env["CODEX_GATEWAY_PORT"] = public.port
			f.env["CODEX_GATEWAY_WORKER_PORT"] = listing.port
			maps.Copy(f.env, tt.env)
			// The installed proxy exists, so that the proxy's model list is asked, and cannot run, so that its auth
			// status command fails and no process is started for it.
			f.writeState(t, "bin/"+statusCliTProxyName(), "")

			code, ok := statusCliTRun(t, t.Context(), f.call())
			if !ok {
				return
			}
			report := f.log.String()
			t.Logf("listing :%s, public :%s, proxy :%s; exit %d; log %q; direct output %q; diagnostics %q", listing.port, public.port, proxy.port, code, report, f.output.String(), f.errs.String())
			if code != 1 {
				t.Errorf("Run() = %d, want 1: no sampled row is ready", code)
			}
			if got := f.output.String(); got != "" {
				t.Errorf("Run() wrote %q to the direct output, want nothing", got)
			}
			gotRequests := statusCliTRequests{Listing: listing.handled(), Public: public.handled(), Proxy: proxy.handled()}
			if diff := gocmp.Diff(tt.wantRequests, gotRequests); diff != "" {
				t.Errorf("requests the listeners handled mismatch (-want +got):\n%s", diff)
			}
			if tt.refused {
				if report != "" {
					t.Errorf("Run() logged %q for a call that cannot be sampled, want nothing", report)
				}
				statusCliTCheckDiagnostic(t, f.errs.String())
				return
			}
			statusCliTCheckSampledReport(t, statusCliTLines(report), tt.running, proxy.port, listing.port)
		})
	}
}

// statusCliTCheckSampledReport requires the report of an auth-missing sample: the proxy line; for a running shim the
// model and recovery lines; the shim line on the listing port; only ownership notes before the readiness line; the
// readiness and its message; then the default tail.
func statusCliTCheckSampledReport(t *testing.T, lines []string, running bool, proxyPort, listingPort string) {
	t.Helper()
	head := []string{"proxy (claude-code-proxy) on :" + proxyPort + ": answering /v1/models"}
	if running {
		head = append(head,
			"models advertised to Claude Code: 7",
			"proxy recovery: shim supervisor probes /healthz and restarts a proxy that stops answering it, with bounded backoff")
	}
	report := strings.Join(lines, "\n")
	if len(lines) < len(head)+1 {
		t.Errorf("Run() logged %d lines, want the proxy line, the model and recovery lines of a running shim and the shim line first:\n%s", len(lines), report)
		return
	}
	if diff := gocmp.Diff(head, lines[:len(head)]); diff != "" {
		t.Errorf("Run() report head mismatch (-want +got):\n%s", diff)
	}
	if shim := lines[len(head)]; !strings.HasPrefix(shim, "shim (model router) on :"+listingPort+": ") {
		t.Errorf("Run() line %d = %q, want the shim line on the listing port :%s", len(head)+1, shim, listingPort)
	}
	at := slices.Index(lines, "Codex readiness: auth-missing")
	if at < 0 {
		t.Errorf("Run() report has no line %q:\n%s", "Codex readiness: auth-missing", report)
		return
	}
	for i, line := range lines[len(head)+1 : max(at, len(head)+1)] {
		if !strings.HasPrefix(line, "shim supervisor ") {
			t.Errorf("Run() line %d = %q between the shim line and the readiness, want only ownership notes there", len(head)+2+i, line)
		}
	}
	if at+1 >= len(lines) || !strings.HasPrefix(lines[at+1], statusCliTAuthPrefix) {
		t.Errorf("Run() report does not follow the readiness with its message, which begins %q:\n%s", statusCliTAuthPrefix, report)
		return
	}
	if diff := gocmp.Diff(statusCliTTail(), lines[at+2:]); diff != "" {
		t.Errorf("Run() report tail mismatch (-want +got):\n%s", diff)
	}
}

// statusCliTLines splits a report into its lines; a report that does not end with a line ending keeps its last part.
func statusCliTLines(report string) []string {
	if report == "" {
		return nil
	}
	return strings.Split(strings.TrimSuffix(report, "\n"), "\n")
}
