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
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf16"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/readiness"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
	"github.com/zchee/claude-code-model-gateway/internal/status"
)

const (
	// statCoreTVersion is the installed version every fixture call reports.
	statCoreTVersion = "1.2.3"
	// statCoreTFutureMillis is an updatedAt in the year 2100, so that the catalog's age clamps at zero.
	statCoreTFutureMillis = "4102444800000"
	// statCoreTCommand and statCoreTLogs are the command path and logs directory the fixture readiness messages name.
	statCoreTCommand = "/fixture/bin/model-gateway"
	statCoreTLogs    = "/fixture/logs"
)

// The readiness messages the report rows carry in their snapshots, in the words the readiness package uses.
const (
	statCoreTReadyMessage     = "Codex readiness confirms local binary, /v1/models, authentication, shim, and serving-version checks. It does not prove a streaming request will succeed."
	statCoreTShimDownMessage  = "Codex dispatch refused: the model-gateway shim is down. Run `\"" + statCoreTCommand + "\" ensure`, then retry. No Anthropic fallback was used."
	statCoreTProxyDownMessage = "Codex dispatch refused: claude-code-proxy did not list its models on /v1/models within 2 s. The running shim supervisor restarts the proxy with bounded backoff only when its /healthz stops answering, so a listing slowed by a live model catalog (LM Studio, Ollama Cloud) clears without a restart once the catalog answers; check " + statCoreTLogs + "/guardian.log if /healthz is down too. No Anthropic fallback was used."
)

// statCoreTBuffer is an output stream that the unit may write from more than one goroutine.
type statCoreTBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *statCoreTBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *statCoreTBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// statCoreTFixture is one row's own home, project directory, state root, environment and streams. Nothing is read
// from the test process's environment.
type statCoreTFixture struct {
	root, home, project, state string
	env                        map[string]string
	log, output, errs          statCoreTBuffer
}

func statCoreTNewFixture(t *testing.T) *statCoreTFixture {
	t.Helper()
	root := t.TempDir()
	f := &statCoreTFixture{root: root, home: filepath.Join(root, "home"), project: filepath.Join(root, "project")}
	f.state = filepath.Join(f.home, ".claude", "model-gateway")
	for _, dir := range []string{f.project, f.state} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("create the fixture directory %s: %v", dir, err)
		}
	}
	f.env = map[string]string{"HOME": f.home, "USERPROFILE": f.home}
	return f
}

// call returns the invocation the unit receives. The environment must not change while the unit runs.
func (f *statCoreTFixture) call() cmdctx.Call {
	lookup := func(name string) (string, bool) {
		value, ok := f.env[name]
		return value, ok
	}
	cwd := func() (string, error) { return f.project, nil }
	noHome := func() (string, error) { return "", errors.New("the fixture's home comes only from its environment") }
	return cmdctx.Call{
		Paths:  paths.New(lookup, noHome, cwd),
		Lookup: lookup,
		Environ: func() []string {
			environ := make([]string, 0, len(f.env))
			for _, name := range slices.Sorted(maps.Keys(f.env)) {
				environ = append(environ, name+"="+f.env[name])
			}
			return environ
		},
		Executable: func() (string, error) { return filepath.Join(f.root, "bin", "model-gateway"), nil },
		Version:    func() string { return statCoreTVersion },
		Cwd:        cwd,
		Stdin:      strings.NewReader(""),
		ReadInput:  func(context.Context) ([]byte, error) { return nil, errors.New("status reads no input") },
		Streams:    argscan.Streams{Log: &f.log, Output: &f.output, Error: &f.errs},
	}
}

// writeState creates one file below the fixture's state root, which the fixture itself created.
func (f *statCoreTFixture) writeState(t *testing.T, name, body string) {
	t.Helper()
	path := filepath.Join(f.state, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("create the directory of %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// statCoreTServer is a loopback HTTP listener the row owns. It counts every connection it has accepted and every
// request, by path. A count read after the unit returned covers only what was accepted before that read: it says
// nothing about a connection attempt that had not been accepted yet or about work the unit left running.
type statCoreTServer struct {
	port  string
	conns atomic.Int64
	mu    sync.Mutex
	paths map[string]int
}

// statCoreTServe starts a listener on a free loopback port. Its cleanup closes the listener, waits for every handler
// in progress (each ends within its own bound) and for the serving goroutine.
func statCoreTServe(t *testing.T, handler http.HandlerFunc) *statCoreTServer {
	t.Helper()
	ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on a loopback port: %v", err)
	}
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		_ = ln.Close()
		t.Fatalf("listener address %v is not TCP", ln.Addr())
	}
	s := &statCoreTServer{port: strconv.Itoa(addr.Port), paths: map[string]int{}}
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.mu.Lock()
			s.paths[r.URL.Path]++
			s.mu.Unlock()
			handler(w, r)
		}),
		ReadHeaderTimeout: 10 * time.Second,
		ConnState: func(_ net.Conn, state http.ConnState) {
			if state == http.StateNew {
				s.conns.Add(1)
			}
		},
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		_ = srv.Close()
		<-served
	})
	return s
}

// requests returns how many requests for path the listener answered.
func (s *statCoreTServer) requests(path string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.paths[path]
}

// statCoreTAnswer serves body as JSON on path and 404 on every other path.
func statCoreTAnswer(path, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != path {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	}
}

// statCoreTProxyName is the installed proxy's file name on the running system.
func statCoreTProxyName() string {
	if runtime.GOOS == "windows" {
		return "claude-code-proxy.exe"
	}
	return "claude-code-proxy"
}

// statCoreTRead runs Read and fails the row, not the package, when it panics or returns an error.
func statCoreTRead(t *testing.T, call cmdctx.Call) (snapshot status.Snapshot, ok bool) {
	t.Helper()
	defer func() {
		if p := recover(); p != nil {
			t.Errorf("Read panicked: %v", p)
			ok = false
		}
	}()
	snapshot, err := status.Read(t.Context(), call)
	if err != nil {
		t.Errorf("Read() error = %v, want nil", err)
		return snapshot, false
	}
	return snapshot, true
}

// statCoreTReport runs Report and fails the row, not the package, when it panics or returns an error.
func statCoreTReport(t *testing.T, call cmdctx.Call, snapshot status.Snapshot) (ok bool) {
	t.Helper()
	defer func() {
		if p := recover(); p != nil {
			t.Errorf("Report panicked: %v", p)
			ok = false
		}
	}()
	if err := status.Report(call, snapshot); err != nil {
		t.Errorf("Report() error = %v, want nil", err)
		return false
	}
	return true
}

// statCoreTReadiness is the part of a sampled Codex readiness that the sample decides. The message, the check time
// and the age are not compared: they depend on the command path and on the clock.
type statCoreTReadiness struct {
	Ready  bool
	State  string
	Checks *readiness.CodexChecks
}

// statCoreTHealth parses a health document as the shim reader does, or returns nil for an empty body.
func statCoreTHealth(t *testing.T, body string) *shimstate.Health {
	t.Helper()
	if body == "" {
		return nil
	}
	h, ok := shimstate.ParseHealth([]byte(body))
	if !ok {
		t.Fatalf("fixture health %q is not one JSON document", body)
	}
	return &h
}

// statCoreTListing is what the second Read row requires of the carried health document.
type statCoreTListing struct {
	OK             bool
	ServingVersion string
	Models         statCoreTNumber
}

// statCoreTNumber is a JSON member read without the shim reader's parser: its kind and, for a number, its value.
type statCoreTNumber struct {
	Kind  string
	Value float64
}

// statCoreTMember returns the last top-level member named name of a decoded object, as JSON.parse keeps it.
func statCoreTMember(doc jsonx.WireValue, name string) statCoreTNumber {
	found := statCoreTNumber{Kind: "absent"}
	for _, m := range doc.Members {
		if string(utf16.Decode(m.Name)) != name {
			continue
		}
		found = statCoreTNumber{Kind: "other"}
		if m.Value.Kind == '0' {
			found = statCoreTNumber{Kind: "number", Value: m.Value.Number}
		}
	}
	return found
}

// statCoreTChecks returns the checks of a readiness whose proxy binary is installed and whose installed version is
// statCoreTVersion; a running shim serves that same version.
func statCoreTChecks(proxyModels, codexAuth, shimRunning bool) *readiness.CodexChecks {
	checks := &readiness.CodexChecks{
		ProxyBinary:      true,
		ProxyModels:      proxyModels,
		CodexAuth:        codexAuth,
		ShimRunning:      shimRunning,
		InstalledVersion: statCoreTVersion,
	}
	if shimRunning {
		checks.ServingVersion = new(statCoreTVersion)
		checks.ServingVersionMatches = true
	}
	return checks
}

// statCoreTDefaultWindows are the three context-window lines of a state root with no saved window, an environment
// without window settings and no Claude settings files.
func statCoreTDefaultWindows() []string {
	return []string{
		"context window claude: full (1M through the [1m] alias pins) [default]; native window 1000000; exact compaction trigger unverified (native engine headroom applies)",
		"context window codex: 272000 cap [default]; compacts past 187000; OpenAI bills input above 272k tokens at 2x; the crossing turn and compaction request can still exceed 272k and pay double",
		"context window grok: full (each model's backend window, compacting 40000 below it) [default]",
	}
}

// statCoreTNotCached is the catalog sentence of a state root without an Anthropic catalog.
const statCoreTNotCached = "Anthropic catalog: not cached; 0 models; populates on the next Anthropic request through the gateway; serving Codex/Grok only"

// statCoreTDefaultPins are the three pin lines of a state root without detections, overrides or catalog rows.
func statCoreTDefaultPins() []string {
	return []string{
		"opus: claude-opus-5-5[1m] (shipped fallback, not detected for this CLI); newest catalog: unavailable",
		"sonnet: claude-sonnet-5-5[1m] (shipped fallback, not detected for this CLI); newest catalog: unavailable",
		"fable: claude-fable-5-1[1m] (shipped fallback, not detected for this CLI); newest catalog: unavailable",
	}
}

// statCoreTDefaultTail is everything a report prints after the readiness lines for an empty state root.
func statCoreTDefaultTail() []string {
	return slices.Concat(statCoreTDefaultWindows(), []string{statCoreTNotCached}, statCoreTDefaultPins())
}

func TestStatusSnapshotAndReport(t *testing.T) {
	t.Run("Read", statCoreTTestRead)
	t.Run("Report", statCoreTTestReport)
}

func statCoreTTestRead(t *testing.T) {
	const (
		listingHealth = `{"ok":true,"version":"1.3.0","models":7}`
		publicHealth  = `{"ok":false,"version":"0.0.1","models":1}`
		cachedHealth  = `{"ok":true,"version":"1.2.3","codexReadiness":{"ready":true,"state":"ready","message":"cached","checks":{"proxyBinary":true,"proxyModels":true,"codexAuth":true,"shimRunning":true,"servingVersion":"1.2.3","installedVersion":"1.2.3","servingVersionMatches":true}}}`
	)
	tests := map[string]struct {
		// listing is the health document the listing port serves.
		listing string
		// public, when set, makes the listing port a separate worker port named by CODEX_GATEWAY_WORKER_PORT; the
		// public port then serves this document. When empty, the public port is the listing port.
		public string
		// proxyFile places an empty file that is not executable at the installed proxy path.
		proxyFile bool
		// want is the sampled readiness.
		want statCoreTReadiness
		// wantListing requires the snapshot to carry the listing's document: ok, serving version 1.3.0 and the model
		// count 7, checked member by member against literals.
		wantListing bool
		// wantPublicOwner requires the ownership refusal to name the public port and not the listing port.
		wantPublicOwner bool
		// wantOneHealth requires exactly one /healthz request on the listing port and none on the public port.
		wantOneHealth bool
	}{
		// Rejects a reader that counts the installed proxy only when it can be executed (the source asks only whether
		// the path exists), one that skips the proxy's /v1/models when its auth check fails, and one that takes the
		// shared readiness cache's first answer, whose state is "checking". The proxy file cannot run, so the auth
		// check fails, and both endpoints answer at once. Whether the two samples are launched together and joined is
		// decided by reading the implementation, not by this row.
		"success: an installed proxy that answers without a signed-in account is auth-missing beside the listing's health": {
			listing:   `{"ok":true,"version":"1.2.3"}`,
			proxyFile: true,
			want: statCoreTReadiness{
				State: "auth-missing",
				Checks: &readiness.CodexChecks{
					ProxyBinary:           true,
					ProxyModels:           true,
					ShimRunning:           true,
					ServingVersion:        new("1.2.3"),
					InstalledVersion:      statCoreTVersion,
					ServingVersionMatches: true,
				},
			},
		},
		// Rejects a reader that reads the health, and with it the model count and the serving version, on the
		// public port when a separate worker port is configured (the public document is not ok and serves 0.0.1); one
		// that asks the listing's health a second time; and one that takes the installed version from the serving
		// version: the listing serves 1.3.0 while the call's installed version is 1.2.3.
		"success: one health request on the listing port supplies the health, the model count and the serving version": {
			listing: listingHealth,
			public:  publicHealth,
			want: statCoreTReadiness{
				State: "binary-missing",
				Checks: &readiness.CodexChecks{
					ShimRunning:           true,
					ServingVersion:        new("1.3.0"),
					InstalledVersion:      "1.2.3",
					ServingVersionMatches: true,
				},
			},
			wantListing:   true,
			wantOneHealth: true,
		},
		// Rejects a reader that judges the ownership of the listing port instead of the public port: the refusal for
		// a holder that is not this install names the port that was judged.
		"success: ownership is judged on the public port": {
			listing: listingHealth,
			public:  publicHealth,
			want: statCoreTReadiness{
				State: "binary-missing",
				Checks: &readiness.CodexChecks{
					ShimRunning:           true,
					ServingVersion:        new("1.3.0"),
					InstalledVersion:      statCoreTVersion,
					ServingVersionMatches: true,
				},
			},
			wantPublicOwner: true,
		},
		// Rejects a reader that copies the readiness the shim's /healthz already reports, or the shared readiness
		// cache's first "checking" answer, instead of classifying its own sample: with no proxy installed the state
		// is binary-missing whatever the shim cached.
		"success: readiness is classified from this sample, not copied from the shim's cached answer": {
			listing: cachedHealth,
			want: statCoreTReadiness{
				State: "binary-missing",
				Checks: &readiness.CodexChecks{
					ShimRunning:           true,
					ServingVersion:        new("1.2.3"),
					InstalledVersion:      statCoreTVersion,
					ServingVersionMatches: true,
				},
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := statCoreTNewFixture(t)
			proxy := statCoreTServe(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/models" {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"object":"list","data":[]}`)
			})
			listing := statCoreTServe(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/healthz" {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, tt.listing)
			})
			f.env["CODEX_GATEWAY_PROXY_PORT"] = proxy.port
			f.env["CODEX_GATEWAY_PORT"] = listing.port
			public := listing
			if tt.public != "" {
				public = statCoreTServe(t, statCoreTAnswer("/healthz", tt.public))
				f.env["CODEX_GATEWAY_PORT"] = public.port
				f.env["CODEX_GATEWAY_WORKER_PORT"] = listing.port
			}
			if tt.proxyFile {
				f.writeState(t, "bin/"+statCoreTProxyName(), "")
			}

			got, ok := statCoreTRead(t, f.call())
			if !ok {
				return
			}
			sampled := statCoreTReadiness{Ready: got.Codex.Ready, State: got.Codex.State, Checks: got.Codex.Checks}
			if diff := gocmp.Diff(tt.want, sampled); diff != "" {
				t.Errorf("Read() readiness mismatch (-want +got):\n%s", diff)
			}
			if tt.wantListing {
				if h := got.Shim.Health; h == nil {
					t.Errorf("Read() carries no health document, want the listing's %s", tt.listing)
				} else {
					gotListing := statCoreTListing{OK: h.OK, ServingVersion: h.ServingVersion, Models: statCoreTMember(h.Document, "models")}
					wantListing := statCoreTListing{OK: true, ServingVersion: "1.3.0", Models: statCoreTNumber{Kind: "number", Value: 7}}
					if diff := gocmp.Diff(wantListing, gotListing); diff != "" {
						t.Errorf("Read() health document mismatch (-want +got):\n%s", diff)
					}
				}
			}
			if tt.wantOneHealth {
				if n := listing.requests("/healthz"); n != 1 {
					t.Errorf("the listing port :%s was asked for /healthz %d times, want exactly 1", listing.port, n)
				}
				if n := public.requests("/healthz"); n != 0 {
					t.Errorf("the public port :%s was asked for /healthz %d times, want 0 (the listing port is :%s)", public.port, n, listing.port)
				}
			}
			if tt.wantPublicOwner {
				reason := got.Shim.Owner.Reason
				if !strings.Contains(reason, ":"+public.port+" (") || strings.Contains(reason, ":"+listing.port+" (") {
					t.Errorf("Read() ownership refusal %q, want it to name the public port :%s and not the listing port :%s (owner class %q)", reason, public.port, listing.port, got.Shim.Owner.Class)
				}
			}
			t.Logf("listing :%s, public :%s, proxy :%s; shim state %q; stdout %q; stderr %q", listing.port, public.port, proxy.port, got.Shim.State, f.output.String(), f.errs.String())
		})
	}
}

func statCoreTTestReport(t *testing.T) {
	const (
		running           = `{"ok":true,"version":"1.2.3","models":12,"proxyRecovery":true}`
		hiddenReason      = "could not confirm the owner of :{public} (last observed PID 6161); the owning process did not expose its command line. It may be elevated or otherwise protected, so run stop or setup from a session with the same privileges; left the listener untouched"
		unidentified      = "could not confirm the owner of :{public} (last observed PID 7171); the owning process could not be identified as this model-gateway install; left the listener untouched"
		unidentifiedOther = "could not confirm the owner of :{public} (last observed PID 7272); the owning process could not be identified as this model-gateway install; left the listener untouched"
	)
	ready := readiness.CodexReadiness{Ready: true, State: "ready", Message: statCoreTReadyMessage, Checks: statCoreTChecks(true, true, true)}
	shimDown := readiness.CodexReadiness{State: "shim-down", Message: statCoreTShimDownMessage, Checks: statCoreTChecks(true, true, false)}
	ours := ownership.Owner{Class: ownership.Ours, PID: 4242}
	tests := map[string]struct {
		// env is added to the call's environment.
		env map[string]string
		// files are written below the state root before the report, by slash-separated name.
		files map[string]string
		// owner and health are the evidence the snapshot's shim reading is decided on; an empty health is none.
		owner  ownership.Owner
		health string
		// codex is the snapshot's readiness.
		codex readiness.CodexReadiness
		// want is the report, line by line, with {proxy}, {public} and {listing} standing for the row's ports.
		want []string
	}{
		// Rejects a report that drops the model and recovery lines of a running shim, prints the ready message, names
		// the public port in the shim line, or reorders the window, catalog and pin sections.
		"success: a running shim adds the model and recovery lines and a ready report adds no message": {
			owner:  ours,
			health: running,
			codex:  ready,
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :{proxy}: answering /v1/models",
				"models advertised to Claude Code: 12",
				"proxy recovery: shim supervisor probes /healthz and restarts a proxy that stops answering it, with bounded backoff",
				"shim (model router) on :{listing}: running-ours (serving 1.2.3)",
				"Codex readiness: ready",
			}, statCoreTDefaultTail()),
		},
		// Rejects a report that prints the model and recovery lines when the shim is not running, or that leaves out
		// the message of a readiness that is not ready.
		"success: a shim that does not answer drops the model and recovery lines and explains the readiness": {
			owner: ownership.Owner{Class: ownership.Unowned},
			codex: shimDown,
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :{proxy}: answering /v1/models",
				"shim (model router) on :{listing}: stopped",
				"Codex readiness: shim-down",
				statCoreTShimDownMessage,
			}, statCoreTDefaultTail()),
		},
		// Rejects a report that asks the proxy again before it returns: the row's proxy port answers /v1/models, while
		// the snapshot found it down.
		"success: a proxy the snapshot found down is reported down without asking it again": {
			owner:  ours,
			health: running,
			codex:  readiness.CodexReadiness{State: "proxy-down", Message: statCoreTProxyDownMessage, Checks: statCoreTChecks(false, true, true)},
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :{proxy}: DOWN",
				"models advertised to Claude Code: 12",
				"proxy recovery: shim supervisor probes /healthz and restarts a proxy that stops answering it, with bounded backoff",
				"shim (model router) on :{listing}: running-ours (serving 1.2.3)",
				"Codex readiness: proxy-down",
				statCoreTProxyDownMessage,
			}, statCoreTDefaultTail()),
		},
		// Rejects a report that leaves out the note of the fallback catalog a shim serves while its proxy is away.
		"success: the fallback catalog note follows the model count": {
			owner:  ours,
			health: `{"ok":true,"version":"1.2.3","models":12,"catalog":"fallback","proxyRecovery":true}`,
			codex:  ready,
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :{proxy}: answering /v1/models",
				"models advertised to Claude Code: 12; fallback catalog (proxy unreachable)",
				"proxy recovery: shim supervisor probes /healthz and restarts a proxy that stops answering it, with bounded backoff",
				"shim (model router) on :{listing}: running-ours (serving 1.2.3)",
				"Codex readiness: ready",
			}, statCoreTDefaultTail()),
		},
		// Rejects a report that knows only the fallback note and leaves out the models.json one.
		"success: the models.json catalog note follows the model count": {
			owner:  ours,
			health: `{"ok":true,"version":"1.2.3","models":12,"catalog":"models.json","proxyRecovery":true}`,
			codex:  ready,
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :{proxy}: answering /v1/models",
				"models advertised to Claude Code: 12; models.json catalog (proxy unreachable)",
				"proxy recovery: shim supervisor probes /healthz and restarts a proxy that stops answering it, with bounded backoff",
				"shim (model router) on :{listing}: running-ours (serving 1.2.3)",
				"Codex readiness: ready",
			}, statCoreTDefaultTail()),
		},
		// Rejects a report that prints the recovery line of a supervisor that does not offer proxy recovery, or that
		// prints anything but "unavailable" for a missing model count.
		"success: a supervisor without a model count or proxy recovery says both are unavailable": {
			owner:  ours,
			health: `{"ok":true,"version":"1.2.3"}`,
			codex:  ready,
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :{proxy}: answering /v1/models",
				"models advertised to Claude Code: unavailable",
				"proxy recovery: unavailable until the shim supervisor is refreshed",
				"shim (model router) on :{listing}: running-ours (serving 1.2.3)",
				"Codex readiness: ready",
			}, statCoreTDefaultTail()),
		},
		// Rejects a report that leaves out the conflict line of another install's supervisor, or names the listing
		// port in it instead of the public port the holder owns.
		"success: a foreign holder adds the conflict line, which names the public port": {
			owner: ownership.Owner{Class: ownership.Foreign, PID: 5151, Root: "/opt/other/model-gateway", Reason: "refusing to stop PID 5151 on :{public}; it belongs to a different install root (/opt/other/model-gateway), not /fixture/plugin"},
			codex: shimDown,
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :{proxy}: answering /v1/models",
				"shim (model router) on :{listing}: running-foreign (PID 5151, /opt/other/model-gateway)",
				"shim supervisor conflict: PID 5151 owns :{public} from a different install root (/opt/other/model-gateway).",
				"Codex readiness: shim-down",
				statCoreTShimDownMessage,
			}, statCoreTDefaultTail()),
		},
		// Rejects a report that leaves out the ownership line of a holder whose command line is hidden, or that adds
		// any other ownership line beside it. The snapshot cannot carry a record for a holder that is not this
		// install's, so this row proves the formatting only; a holder whose number a record names is the command's
		// own test's case.
		"success: a holder whose command line is hidden is formatted with the ownership line only": {
			owner: ownership.Owner{Class: ownership.Unknown, PID: 6161, Cause: "unreadable-command", Reason: hiddenReason},
			codex: shimDown,
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :{proxy}: answering /v1/models",
				"shim (model router) on :{listing}: running-foreign (PID 6161, owner unidentified: unreadable-command)",
				"shim supervisor ownership: " + hiddenReason + ".",
				"Codex readiness: shim-down",
				statCoreTShimDownMessage,
			}, statCoreTDefaultTail()),
		},
		// Rejects a report that prints the ownership line for every holder it could not establish.
		"success: an unidentified holder adds no ownership line": {
			owner: ownership.Owner{Class: ownership.Unknown, PID: 7171, Cause: "unidentified", Reason: unidentified},
			codex: shimDown,
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :{proxy}: answering /v1/models",
				"shim (model router) on :{listing}: running-foreign (PID 7171, owner unidentified: unidentified)",
				"Codex readiness: shim-down",
				statCoreTShimDownMessage,
			}, statCoreTDefaultTail()),
		},
		// Rejects a report that prints the model and recovery lines only for a supervisor established as this
		// install's: they follow the listing's health, which answers ok here although the public port's holder could
		// not be established.
		"success: a healthy listing behind an unestablished holder still lists the advertised models": {
			owner:  ownership.Owner{Class: ownership.Unknown, PID: 7272, Cause: "unidentified", Reason: unidentifiedOther},
			health: running,
			codex:  ready,
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :{proxy}: answering /v1/models",
				"models advertised to Claude Code: 12",
				"proxy recovery: shim supervisor probes /healthz and restarts a proxy that stops answering it, with bounded backoff",
				"shim (model router) on :{listing}: running-foreign (PID 7272, owner unidentified: unidentified)",
				"Codex readiness: ready",
			}, statCoreTDefaultTail()),
		},
		// Rejects a report that prints the conflict line for every holder with an install root: this install's own
		// Node gateway is not another install.
		"success: this install's Node gateway adds no conflict line": {
			owner: ownership.Owner{Class: ownership.LegacyNode, PID: 8181, Root: "/fixture/plugin/model-gateway", Reason: "refusing to stop PID 8181 on :{public}; it is the Node model-gateway of this install, not this gateway; stop it with its own command; left the listener untouched"},
			codex: shimDown,
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :{proxy}: answering /v1/models",
				"shim (model router) on :{listing}: running-foreign (PID 8181, /fixture/plugin/model-gateway)",
				"Codex readiness: shim-down",
				statCoreTShimDownMessage,
			}, statCoreTDefaultTail()),
		},
		// Rejects a report that still prints the retired remote-control listener section from the health document.
		"success: the health's remote-control listener fields add no lines": {
			owner:  ours,
			health: `{"ok":true,"version":"1.2.3","models":12,"proxyRecovery":true,"compat":{"hostsDetected":true,"hostsLine":"127.0.0.1 api.anthropic.com","port80Bound":true}}`,
			codex:  ready,
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :{proxy}: answering /v1/models",
				"models advertised to Claude Code: 12",
				"proxy recovery: shim supervisor probes /healthz and restarts a proxy that stops answering it, with bounded backoff",
				"shim (model router) on :{listing}: running-ours (serving 1.2.3)",
				"Codex readiness: ready",
			}, statCoreTDefaultTail()),
		},
		// Rejects a report that formats the windows without the session's own autoCompactWindow.
		"success: the session's autoCompactWindow narrows the Claude window line": {
			env:    map[string]string{"CLAUDE_CODE_AUTO_COMPACT_WINDOW": "200000"},
			owner:  ours,
			health: running,
			codex:  ready,
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :{proxy}: answering /v1/models",
				"models advertised to Claude Code: 12",
				"proxy recovery: shim supervisor probes /healthz and restarts a proxy that stops answering it, with bounded backoff",
				"shim (model router) on :{listing}: running-ours (serving 1.2.3)",
				"Codex readiness: ready",
				"context window claude: full (1M through the [1m] alias pins) [default]; autoCompactWindow 200000 from CLAUDE_CODE_AUTO_COMPACT_WINDOW caps this session; native window 200000; exact compaction trigger unverified (native engine headroom applies)",
				"context window codex: 272000 cap [default]; compacts past 187000; OpenAI bills input above 272k tokens at 2x; the crossing turn and compaction request can still exceed 272k and pay double",
				"context window grok: full (each model's backend window, compacting 40000 below it) [default]",
				statCoreTNotCached,
			}, statCoreTDefaultPins()),
		},
		// Rejects a report that formats the default windows instead of the saved ones.
		"success: a saved Codex window replaces the default in its line": {
			files:  map[string]string{"context-window.json": `{"codex":400000}`},
			owner:  ours,
			health: running,
			codex:  ready,
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :{proxy}: answering /v1/models",
				"models advertised to Claude Code: 12",
				"proxy recovery: shim supervisor probes /healthz and restarts a proxy that stops answering it, with bounded backoff",
				"shim (model router) on :{listing}: running-ours (serving 1.2.3)",
				"Codex readiness: ready",
				"context window claude: full (1M through the [1m] alias pins) [default]; native window 1000000; exact compaction trigger unverified (native engine headroom applies)",
				"context window codex: 400000 cap [saved]; compacts past 315000; OpenAI bills input above 272k tokens at 2x; requests past 272k pay double",
				"context window grok: full (each model's backend window, compacting 40000 below it) [default]",
				statCoreTNotCached,
			}, statCoreTDefaultPins()),
		},
		// Rejects a report that prints an outdated override's notice anywhere but directly after its own alias's pin
		// line, for example after all three pin lines.
		"success: an outdated override's notice follows its own pin line": {
			files: map[string]string{
				"pins.json":             `{"opus":"claude-opus-5-1[1m]"}`,
				"anthropic-models.json": `{"data":[{"id":"claude-opus-6","display_name":"Claude Opus 6"}],"updatedAt":` + statCoreTFutureMillis + `}`,
			},
			owner:  ours,
			health: running,
			codex:  ready,
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :{proxy}: answering /v1/models",
				"models advertised to Claude Code: 12",
				"proxy recovery: shim supervisor probes /healthz and restarts a proxy that stops answering it, with bounded backoff",
				"shim (model router) on :{listing}: running-ours (serving 1.2.3)",
				"Codex readiness: ready",
			}, statCoreTDefaultWindows(), []string{
				"Anthropic catalog: 0s old; 1 models",
				"opus: claude-opus-5-1[1m] (overridden; without it claude-opus-5-5[1m]); newest catalog: claude-opus-6[1m]",
				"opus pinned by override to claude-opus-5-1[1m]; catalog has claude-opus-6[1m]; pin --opus default follows the catalog",
				"sonnet: claude-sonnet-5-5[1m] (shipped fallback, not detected for this CLI); newest catalog: unavailable",
				"fable: claude-fable-5-1[1m] (shipped fallback, not detected for this CLI); newest catalog: unavailable",
			}),
		},
		// Rejects a report that omits a failed catalog refresh, or claims cached rows when none are cached.
		"success: a failed catalog refresh without rows serves Codex and Grok only": {
			files:  map[string]string{"anthropic-models.json": `{"data":[],"updatedAt":` + statCoreTFutureMillis + `,"error":"upstream HTTP 401"}`},
			owner:  ours,
			health: running,
			codex:  ready,
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :{proxy}: answering /v1/models",
				"models advertised to Claude Code: 12",
				"proxy recovery: shim supervisor probes /healthz and restarts a proxy that stops answering it, with bounded backoff",
				"shim (model router) on :{listing}: running-ours (serving 1.2.3)",
				"Codex readiness: ready",
			}, statCoreTDefaultWindows(), []string{"Anthropic catalog: 0s old; 0 models; upstream HTTP 401; serving Codex/Grok only"}, statCoreTDefaultPins()),
		},
		// Rejects a report that says Codex and Grok only while cached Anthropic rows are still served.
		"success: a failed catalog refresh with cached rows serves them": {
			files:  map[string]string{"anthropic-models.json": `{"data":[{"id":"claude-haiku-4-5","display_name":"Claude Haiku 4.5"}],"updatedAt":` + statCoreTFutureMillis + `,"error":"catalog timeout"}`},
			owner:  ours,
			health: running,
			codex:  ready,
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :{proxy}: answering /v1/models",
				"models advertised to Claude Code: 12",
				"proxy recovery: shim supervisor probes /healthz and restarts a proxy that stops answering it, with bounded backoff",
				"shim (model router) on :{listing}: running-ours (serving 1.2.3)",
				"Codex readiness: ready",
			}, statCoreTDefaultWindows(), []string{"Anthropic catalog: 0s old; 1 models; catalog timeout; serving cached Anthropic rows"}, statCoreTDefaultPins()),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := statCoreTNewFixture(t)
			// Every port answers, and answers differently from the snapshot, so that a report that asks again before it
			// returns is seen both in its lines and in the accepted connections. The counts prove only that no
			// connection was accepted before they are read; a background dial or a command is decided by reading.
			proxy := statCoreTServe(t, statCoreTAnswer("/v1/models", `{"object":"list","data":[]}`))
			public := statCoreTServe(t, statCoreTAnswer("/healthz", `{"ok":true,"version":"9.9.9","models":99,"proxyRecovery":true}`))
			listing := statCoreTServe(t, statCoreTAnswer("/healthz", `{"ok":true,"version":"9.9.9","models":99,"proxyRecovery":true}`))
			maps.Copy(f.env, tt.env)
			f.env["CODEX_GATEWAY_PROXY_PORT"] = proxy.port
			f.env["CODEX_GATEWAY_PORT"] = public.port
			f.env["CODEX_GATEWAY_WORKER_PORT"] = listing.port
			for file, body := range tt.files {
				f.writeState(t, file, body)
			}
			ports := strings.NewReplacer("{proxy}", proxy.port, "{public}", public.port, "{listing}", listing.port)
			owner := tt.owner
			owner.Reason = ports.Replace(owner.Reason)
			snapshot := status.Snapshot{
				Shim:  shimstate.Decide(shimstate.Evidence{Owner: owner, Health: statCoreTHealth(t, tt.health)}),
				Codex: tt.codex,
			}

			if !statCoreTReport(t, f.call(), snapshot) {
				return
			}
			want := ports.Replace(strings.Join(tt.want, "\n") + "\n")
			if diff := gocmp.Diff(want, f.log.String()); diff != "" {
				t.Errorf("Report() log mismatch (-want +got):\n%s", diff)
			}
			if got := f.output.String(); got != "" {
				t.Errorf("Report() wrote %q to the direct output, want nothing", got)
			}
			if got := f.errs.String(); got != "" {
				t.Errorf("Report() wrote %q to the diagnostics, want nothing", got)
			}
			for _, s := range []struct {
				role   string
				server *statCoreTServer
			}{{"proxy", proxy}, {"public", public}, {"listing", listing}} {
				if n := s.server.conns.Load(); n != 0 {
					t.Errorf("the %s port :%s accepted %d connections before this check, want 0: Report formats the snapshot it is given", s.role, s.server.port, n)
				}
			}
		})
	}
}
