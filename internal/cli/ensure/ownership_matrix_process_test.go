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

package ensure_test

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/ensure"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery"
)

const (
	ensureMatDecoyLimit = 10 * time.Second
	ensureMatSpawnedPID = 1910000015
	ensureMatTokenA     = procinfo.StartToken("7a6b5c4d-1111-4222-8333-444455556666/1001")
	ensureMatTokenB     = procinfo.StartToken("7a6b5c4d-1111-4222-8333-444455556666/2002")
	ensureMatTokenDecoy = procinfo.StartToken("7a6b5c4d-1111-4222-8333-444455556666/3003")
)

type ensureMatProc struct {
	id   procinfo.Identity
	port uint16
}

type ensureMatSignal struct {
	PID    int
	Signal string
}

type ensureMatHost struct {
	mu        sync.Mutex
	procs     map[int]*ensureMatProc
	listeners map[uint16]procinfo.Listener
	signals   []ensureMatSignal
}

func ensureMatNewHost() *ensureMatHost {
	return &ensureMatHost{
		procs:     map[int]*ensureMatProc{},
		listeners: map[uint16]procinfo.Listener{},
	}
}

func (h *ensureMatHost) add(p *ensureMatProc) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.procs[p.id.PID] = p
}

func (h *ensureMatHost) hold(port uint16, l procinfo.Listener) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.listeners[port] = l
}

func (h *ensureMatHost) delivered() []ensureMatSignal {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]ensureMatSignal, len(h.signals))
	copy(out, h.signals)
	return out
}

func (h *ensureMatHost) Identity(_ context.Context, pid int) (procinfo.Identity, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	p, ok := h.procs[pid]
	if !ok {
		return procinfo.Identity{}, os.ErrNotExist
	}
	id := p.id
	id.Argv = append([]string(nil), p.id.Argv...)
	return id, nil
}

func (h *ensureMatHost) Table(_ context.Context) (map[int]procinfo.Identity, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	table := make(map[int]procinfo.Identity, len(h.procs))
	for pid, p := range h.procs {
		id := p.id
		id.Argv = append([]string(nil), p.id.Argv...)
		table[pid] = id
	}
	return table, nil
}

func (h *ensureMatHost) Alive(_ context.Context, pid int) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok := h.procs[pid]
	return ok, nil
}

func (h *ensureMatHost) ListenerEvidence(_ context.Context, port uint16) (procinfo.Listener, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if l, ok := h.listeners[port]; ok {
		return l, nil
	}
	return procinfo.Listener{State: procinfo.ListenerAbsent}, nil
}

func (h *ensureMatHost) signal(_ context.Context, id procinfo.Identity, sig os.Signal) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.signals = append(h.signals, ensureMatSignal{PID: id.PID, Signal: sig.String()})
	return nil
}

type ensureMatDecoy struct {
	cmd    *exec.Cmd
	peer   *gatewaytest.NativePeer
	waited bool
}

func ensureMatStartDecoy(t *testing.T) (*ensureMatDecoy, procinfo.Identity) {
	t.Helper()
	image := os.Getenv(gatewaytest.NativeImageKey)
	if image == "" {
		t.Fatalf("infrastructure: missing %s; run the process tier through make", gatewaytest.NativeImageKey)
	}
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	stage, work := filepath.Join(home, "stage"), filepath.Join(home, "work")
	for _, dir := range []string{stage, work} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	env := gatewaytest.NewEnv(home, nil, nil, map[string]string{gatewaytest.NativeImageKey: image})
	trial, err := gatewaytest.PrepareNativeFixture(env, stage, gatewaytest.NativeStandIn, false)
	if err != nil {
		t.Fatalf("PrepareNativeFixture: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := trial.Close(); closeErr != nil {
			t.Errorf("trial Close: %v", closeErr)
		}
	})
	path, err := trial.VerifiedPath()
	if err != nil {
		t.Fatalf("VerifiedPath: %v", err)
	}
	d := &ensureMatDecoy{}
	// A sibling row's fork may still hold the image's staging writer; the start retries only that refusal, on the
	// same verified image.
	if d.cmd, err = trial.StartVerified(t.Context(), &exec.Cmd{Path: path, Args: []string{path}, Env: []string{}, Dir: work}); err != nil {
		t.Fatalf("start stand-in decoy: %v", err)
	}
	t.Cleanup(func() { d.reap(t) })

	ctx, cancel := context.WithTimeout(t.Context(), ensureMatDecoyLimit)
	defer cancel()
	d.peer, err = trial.Accept(ctx, gatewaytest.NativeStandIn)
	if err != nil {
		t.Fatalf("Accept stand-in: %v", err)
	}
	t.Cleanup(func() { _ = d.peer.Close() })
	if d.peer.PID() != d.cmd.Process.Pid {
		t.Fatalf("peer PID %d != decoy PID %d", d.peer.PID(), d.cmd.Process.Pid)
	}
	if err := d.peer.Admit(d.cmd.Process.Pid); err != nil {
		t.Fatalf("Admit stand-in: %v", err)
	}
	if _, err := d.peer.ReadReady(ctx); err != nil {
		t.Fatalf("ReadReady stand-in: %v", err)
	}
	id, err := procinfo.New(nil).Identity(ctx, d.cmd.Process.Pid)
	if err != nil {
		t.Fatalf("sample decoy identity (%d): %v", d.cmd.Process.Pid, err)
	}
	return d, id
}

func (d *ensureMatDecoy) pid() int { return d.cmd.Process.Pid }

func (d *ensureMatDecoy) assertSurvived(t *testing.T, before procinfo.Identity) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), ensureMatDecoyLimit)
	defer cancel()
	after, err := procinfo.New(nil).Identity(ctx, d.pid())
	if err != nil {
		t.Errorf("decoy PID %d did not remain inspectable after ensure: %v", d.pid(), err)
	} else if !after.Birth.Equal(before.Birth) {
		t.Errorf("decoy PID %d birth time changed: before=%v after=%v", d.pid(), before.Birth, after.Birth)
	}

	releaseErr := d.peer.Release(ctx)
	d.waited = true
	state, waitErr := d.cmd.Process.Wait()
	switch {
	case releaseErr != nil:
		t.Errorf("decoy PID %d did not answer release (%v; status: %v)", d.pid(), releaseErr, state)
	case waitErr != nil:
		t.Errorf("wait decoy PID %d: %v", d.pid(), waitErr)
	case state.ExitCode() != 0:
		t.Errorf("decoy PID %d exited %v; want status 0", d.pid(), state)
	}
}

func (d *ensureMatDecoy) reap(t *testing.T) {
	if d.waited {
		return
	}
	d.waited = true
	exited := make(chan error, 1)
	go func() {
		_, err := d.cmd.Process.Wait()
		exited <- err
	}()
	timer := time.NewTimer(ensureMatDecoyLimit)
	defer timer.Stop()
	select {
	case err := <-exited:
		if err != nil {
			t.Errorf("decoy PID %d cleanup wait: %v", d.pid(), err)
		}
		return
	case <-timer.C:
	}
	_ = d.cmd.Process.Kill()
	if err := <-exited; err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Errorf("decoy PID %d killed wait: %v", d.pid(), err)
	}
}

type ensureMatWorld struct {
	t           *testing.T
	root        string
	home        string
	project     string
	stateDir    string
	executable  string
	proxyBin    string
	foreignRoot string
	host        *ensureMatHost

	shimPort   uint16
	shimMu     sync.Mutex
	shimStatus int
	shimModels int

	proxyPort        uint16
	proxyHealthy     bool
	manageProxy      bool
	proxySpawns      atomic.Int32
	proxyStops       atomic.Int32
	proxyResult      proxyrecovery.Result
	proxyResultReady bool

	env        map[string]string
	spawnCalls atomic.Int32
	stdout     bytes.Buffer
	stderr     bytes.Buffer
}

func ensureMatNewWorld(t *testing.T, proxyStatus int) *ensureMatWorld {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(root, "home")
	project := filepath.Join(root, "project")
	stateDir := filepath.Join(home, ".claude", "model-gateway")
	executable := filepath.Join(root, "source", "model-gateway")
	proxyBin := filepath.Join(stateDir, "bin", "claude-code-proxy")
	foreignRoot := filepath.Join(root, "foreign-install", "model-gateway")

	for _, dir := range []string{home, project, stateDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	setupCliTWriteFile(t, executable, "#!/bin/sh\necho 1.2.3\n", 0o700)
	setupCliTWriteFile(t, proxyBin, "#!/bin/sh\nif [ \"$1\" = \"codex\" ] && [ \"$2\" = \"auth\" ] && [ \"$3\" = \"status\" ]; then\n  echo \"account: test@example.com\"\n  exit 0\nfi\necho 0.2.0\n", 0o700)

	shimLn, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	shimPort := uint16(shimLn.Addr().(*net.TCPAddr).Port)

	proxyLn, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		_ = shimLn.Close()
		t.Fatal(err)
	}
	proxyPort := uint16(proxyLn.Addr().(*net.TCPAddr).Port)

	w := &ensureMatWorld{
		t:            t,
		root:         root,
		home:         home,
		project:      project,
		stateDir:     stateDir,
		executable:   executable,
		proxyBin:     proxyBin,
		foreignRoot:  foreignRoot,
		host:         ensureMatNewHost(),
		shimPort:     shimPort,
		shimStatus:   http.StatusServiceUnavailable,
		proxyPort:    proxyPort,
		proxyHealthy: proxyStatus == http.StatusOK,
	}

	shimSrv := &http.Server{
		ReadHeaderTimeout: 5 * time.Second,
		Handler: http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			w.shimMu.Lock()
			st := w.shimStatus
			mc := w.shimModels
			w.shimMu.Unlock()
			rw.Header().Set("Content-Type", "application/json")
			switch req.URL.Path {
			case "/healthz":
				rw.WriteHeader(st)
				_, _ = fmt.Fprintf(rw, `{"ok":%t,"version":"1.2.3","supervisorVersion":"1.2.3","models":%d,"proxyRecovery":true}`, st == http.StatusOK, mc)
			case "/v1/models":
				if st != http.StatusOK || !w.proxyHealthy {
					rw.WriteHeader(http.StatusServiceUnavailable)
					_, _ = io.WriteString(rw, `{"error":"proxy unavailable"}`)
					return
				}
				_, _ = io.WriteString(rw, `{"data":[{"id":"gpt-6-astra","display_name":"gpt-6-astra (codex)"}]}`)
			default:
				http.NotFound(rw, req)
			}
		}),
	}
	shimDone := make(chan struct{})
	go func() {
		defer close(shimDone)
		_ = shimSrv.Serve(shimLn)
	}()
	t.Cleanup(func() {
		_ = shimSrv.Close()
		_ = shimLn.Close()
		<-shimDone
	})

	proxySrv := &http.Server{
		ReadHeaderTimeout: 5 * time.Second,
		Handler: http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			if req.URL.Path == "/healthz" && proxyStatus == http.StatusOK {
				rw.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(rw, `{"ok":true}`)
				return
			}
			if req.URL.Path == "/v1/models" && proxyStatus == http.StatusOK {
				rw.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(rw, `{"data":[{"id":"gpt-6-astra","display_name":"gpt-6-astra (codex)"}]}`)
				return
			}
			rw.WriteHeader(proxyStatus)
		}),
	}
	proxyDone := make(chan struct{})
	go func() {
		defer close(proxyDone)
		_ = proxySrv.Serve(proxyLn)
	}()
	t.Cleanup(func() {
		_ = proxySrv.Close()
		_ = proxyLn.Close()
		<-proxyDone
	})

	localSettings := filepath.Join(project, ".claude", "settings.local.json")
	settingsBody := fmt.Sprintf(
		"{\"env\":{\"ANTHROPIC_BASE_URL\":\"http://127.0.0.1:%d\"},\"enabledPlugins\":{\"model-gateway@claude-code-model-gateway\":true}}\n",
		shimPort,
	)
	setupCliTWriteFile(t, localSettings, settingsBody, 0o600)
	setupCliTWriteFile(t, filepath.Join(stateDir, "wired-projects.json"), fmt.Sprintf(`{"projects":[%q]}`+"\n", project), 0o600)

	stopMarker := filepath.Join(stateDir, "intentionally-stopped.json")
	if _, statErr := os.Lstat(stopMarker); !errors.Is(statErr, fs.ErrNotExist) {
		t.Fatalf("precondition failed: stop marker must be absent (err=%v)", statErr)
	}

	w.env = map[string]string{
		"HOME":                              home,
		"USERPROFILE":                       home,
		"PATH":                              "/usr/bin:/bin",
		"CLAUDE_CONFIG_DIR":                 filepath.Join(home, ".claude"),
		"CODEX_HOME":                        filepath.Join(home, ".codex"),
		"MODEL_GATEWAY_STATE_DIR":           stateDir,
		"CODEX_GATEWAY_HOSTS_FILE":          filepath.Join(home, "hosts"),
		"CODEX_GATEWAY_CLAUDE_BIN":          filepath.Join(home, "missing-claude"),
		"CODEX_GATEWAY_DISPATCH_CACHE_PATH": filepath.Join(home, "dispatch-routes.json"),
		"CODEX_GATEWAY_PORT":                strconv.Itoa(int(shimPort)),
		"CODEX_GATEWAY_WORKER_PORT":         strconv.Itoa(int(shimPort)),
		"CODEX_GATEWAY_PROXY_PORT":          strconv.Itoa(int(proxyPort)),
		"CODEX_GATEWAY_PROBE_TIMEOUT_MS":    "5000",
	}
	return w
}

func (w *ensureMatWorld) lookup(k string) (string, bool) {
	v, ok := w.env[k]
	return v, ok
}

func (w *ensureMatWorld) environ() []string {
	out := make([]string, 0, len(w.env))
	for k, v := range w.env {
		out = append(out, k+"="+v)
	}
	return out
}

func (w *ensureMatWorld) call(quiet bool) cmdctx.Call {
	_ = quiet
	return cmdctx.Call{
		Paths:      paths.New(w.lookup, func() (string, error) { return w.home, nil }, func() (string, error) { return w.project, nil }),
		Lookup:     w.lookup,
		Environ:    w.environ,
		Executable: func() (string, error) { return w.executable, nil },
		Version:    func() string { return "1.2.3" },
		Cwd:        func() (string, error) { return w.project, nil },
		Streams:    argscan.Streams{Log: &w.stdout, Output: &w.stdout, Error: &w.stderr},
	}
}

func (w *ensureMatWorld) runProxyRecovery(ctx context.Context) proxyrecovery.Result {
	w.t.Helper()
	proxyProbe := procinfo.New(w.lookup)
	proxyAuth := ownership.Authority{
		Records:   ownership.Store{Root: w.stateDir},
		Processes: w.host,
		Probe:     &proxyProbe,
		Signal:    w.host.signal,
		Legacy:    ownership.NodeGateway(w.root, nil),
	}
	listening := func(lctx context.Context) (bool, error) {
		l, err := w.host.ListenerEvidence(lctx, w.proxyPort)
		if err != nil {
			return false, err
		}
		switch l.State {
		case procinfo.ListenerIdentified, procinfo.ListenerUnresolved:
			return true, nil
		case procinfo.ListenerAbsent:
			return false, nil
		default:
			return false, procinfo.ErrUnknown
		}
	}
	mon, err := proxyrecovery.New(proxyrecovery.Options{
		Managed:      true,
		Port:         w.proxyPort,
		Now:          time.Now,
		Probe:        proxyrecovery.ModelsProbe(w.proxyPort),
		Listening:    listening,
		BinaryExists: func() bool { return true },
		Resolve: func(rctx context.Context) (ownership.Owner, error) {
			return proxyAuth.Resolve(rctx, "proxy", w.proxyPort)
		},
		Start: func(context.Context) (proxyrecovery.Child, error) {
			w.proxySpawns.Add(1)
			return proxyrecovery.Child{}, errors.New("unexpected proxy spawn during refusal")
		},
		StopOwned: func(context.Context, procinfo.Record) error {
			w.proxyStops.Add(1)
			return nil
		},
		Recorded: func(context.Context, int) (procinfo.Record, error) {
			return procinfo.Record{}, os.ErrNotExist
		},
		WaitRelease: func(context.Context) bool { return false },
		Record: func(event string, fields map[string]any) {
			(lifecycle.Files{StateDir: w.stateDir}).Record(event, fields)
		},
	})
	if err != nil {
		w.t.Fatalf("proxyrecovery.New: %v", err)
	}
	w.t.Cleanup(func() { _ = mon.Stop(context.WithoutCancel(w.t.Context())) })
	res, recErr := mon.Recover(ctx)
	if recErr != nil {
		w.t.Fatalf("proxyrecovery.Recover: %v", recErr)
	}
	stopErr := mon.Stop(ctx)
	if stopErr != nil {
		w.t.Fatalf("proxyrecovery.Stop: %v", stopErr)
	}
	return res
}

func (w *ensureMatWorld) runEnsure(ctx context.Context, quiet bool) (int, bool) {
	w.t.Helper()
	shimProbe := procinfo.New(w.lookup)
	files := lifecycle.Files{StateDir: w.stateDir}
	store := ownership.Store{Root: w.stateDir}
	auth := ownership.Authority{
		Records:   store,
		Processes: w.host,
		Probe:     &shimProbe,
		Signal:    w.host.signal,
		Legacy:    ownership.NodeGateway(w.root, nil),
	}

	healthProbe := func(pctx context.Context) bool {
		url := fmt.Sprintf("http://127.0.0.1:%d/healthz", w.shimPort)
		req, err := http.NewRequestWithContext(pctx, http.MethodGet, url, http.NoBody)
		if err != nil {
			return false
		}
		tr := &http.Transport{Proxy: nil, DisableKeepAlives: true}
		defer tr.CloseIdleConnections()
		resp, err := (&http.Client{Transport: tr}).Do(req)
		if err != nil {
			return false
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != http.StatusOK {
			return false
		}
		h, ok := shimstate.ParseHealth(body)
		return ok && h.OK
	}

	gw := launch.Gateway{
		StateDir:      w.stateDir,
		PublicPort:    w.shimPort,
		ProxyBinary:   w.proxyBin,
		Executable:    w.executable,
		StableCommand: w.executable,
		Version:       "1.2.3",
		Environ:       w.environ(),
		Authority:     auth,
		Lock:          lifecycle.Lock{StateDir: w.stateDir, PID: os.Getpid(), Host: ""},
		Readiness: launch.Readiness{
			Files: files,
			Probe: healthProbe,
			Alive: w.host.Alive,
			Now:   time.Now,
			Wait: func(wctx context.Context, d time.Duration) error {
				timer := time.NewTimer(min(d, 5*time.Millisecond))
				defer timer.Stop()
				select {
				case <-wctx.Done():
					return wctx.Err()
				case <-timer.C:
					return nil
				}
			},
		},
		Shim: shimstate.Reader{
			PublicPort: w.shimPort,
			HealthPort: w.shimPort,
			Authority:  auth,
			Processes:  w.host,
			Warn:       &w.stderr,
		},
		Spawn: func(_ string, _ []string, _ string) (int, error) {
			w.spawnCalls.Add(1)
			modelsCount := 0
			if w.proxyHealthy {
				modelsCount = 1
			}
			w.shimMu.Lock()
			w.shimStatus = http.StatusOK
			w.shimModels = modelsCount
			w.shimMu.Unlock()

			now := time.Now()
			rec := procinfo.Record{
				PID:        ensureMatSpawnedPID,
				StartedAt:  procinfo.LegacyStart(now),
				Command:    w.executable + " serve-shim",
				Port:       w.shimPort,
				StateRoot:  w.stateDir,
				Role:       "supervisor",
				Version:    "1.2.3",
				Generation: "ensure-mat-spawned",
				StartToken: ensureMatTokenB,
				Image: procinfo.Image{
					Path:   w.executable,
					Device: 1,
					Inode:  1,
				},
			}
			if err := store.Publish("guardian", rec); err != nil {
				return 0, err
			}
			w.host.add(&ensureMatProc{
				id: procinfo.Identity{
					PID:        rec.PID,
					Argv:       []string{w.executable, "serve-shim"},
					Birth:      now,
					StartToken: rec.StartToken,
					Image: procinfo.ImageEvidence{
						DirectFromExecutable: true,
						Device:               rec.Image.Device,
						Inode:                rec.Image.Inode,
					},
				},
				port: w.shimPort,
			})
			w.host.hold(w.shimPort, procinfo.Listener{State: procinfo.ListenerIdentified, PID: rec.PID})
			if w.manageProxy {
				w.proxyResult = w.runProxyRecovery(ctx)
				w.proxyResultReady = true
			}
			return ensureMatSpawnedPID, nil
		},
		Log:    &w.stdout,
		Output: &w.stdout,
		Error:  &w.stderr,
	}

	lc := ensure.Lifecycle{
		Start: func(sctx context.Context, _ cmdctx.Call, req launch.StartRequest, _ func(string)) (launch.Outcome, error) {
			return gw.Start(sctx, req)
		},
		RunPickerGuard: func(context.Context, cmdctx.Call) error { return nil },
	}
	return setupCliTRunSafe(w.t, ensure.WithLifecycle(ctx, lc), w.call(quiet), quiet)
}

func ensureMatHasLifecycleEvent(t *testing.T, stateDir, wantEvent, wantOutcome string) bool {
	t.Helper()
	for _, raw := range (lifecycle.Files{StateDir: stateDir}).Records() {
		var ev struct {
			Event   string `json:"event"`
			Outcome string `json:"outcome"`
		}
		if json.Unmarshal(raw, &ev) == nil && ev.Event == wantEvent && ev.Outcome == wantOutcome {
			return true
		}
	}
	return false
}

func ensureMatQuietDoc(t *testing.T, raw string) setupCliTQuietDoc {
	t.Helper()
	if strings.HasSuffix(raw, "\n") {
		t.Errorf("quiet stdout must have no trailing LF: %q", raw)
	}
	var doc setupCliTQuietDoc
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		t.Fatalf("quiet stdout invalid JSON (%v): %q", err, raw)
	}
	if doc.HookSpecificOutput == nil || doc.HookSpecificOutput.HookEventName != "SessionStart" {
		t.Errorf("missing SessionStart hookSpecificOutput: %q", raw)
	}
	return doc
}

func (w *ensureMatWorld) assertRefusal(t *testing.T, quiet bool, code int, wantSubstrs ...string) {
	t.Helper()
	if quiet {
		if diff := gocmp.Diff(0, code); diff != "" {
			t.Errorf("quiet exit code (-want +got):\n%s; stderr=%q", diff, w.stderr.String())
		}
		doc := ensureMatQuietDoc(t, w.stdout.String())
		if !strings.Contains(doc.SystemMessage, "model-gateway could not start:") {
			t.Errorf("quiet systemMessage = %q; want %q", doc.SystemMessage, "model-gateway could not start:")
		}
		for _, sub := range wantSubstrs {
			if !strings.Contains(doc.SystemMessage, sub) {
				t.Errorf("quiet systemMessage = %q; want substring %q", doc.SystemMessage, sub)
			}
		}
	} else {
		if diff := gocmp.Diff(1, code); diff != "" {
			t.Errorf("plain exit code (-want +got):\n%s; stderr=%q", diff, w.stderr.String())
		}
		errOut := w.stderr.String()
		if !strings.Contains(errOut, "model-gateway could not start:") {
			t.Errorf("plain stderr = %q; want %q", errOut, "model-gateway could not start:")
		}
		for _, sub := range wantSubstrs {
			if !strings.Contains(errOut, sub) {
				t.Errorf("plain stderr = %q; want substring %q", errOut, sub)
			}
		}
	}
	if got := w.spawnCalls.Load(); got != 0 {
		t.Errorf("spawn count = %d; want 0", got)
	}
	if sigs := w.host.delivered(); len(sigs) != 0 {
		t.Errorf("delivered signals = %+v; want none", sigs)
	}
}

func TestEnsureOwnershipMatrix(t *testing.T) {
	modes := []struct {
		name  string
		quiet bool
	}{
		{name: "plain", quiet: false},
		{name: "quiet", quiet: true},
	}

	rows := map[string]struct {
		proxyStatus int
		manageProxy bool
		run         func(t *testing.T, w *ensureMatWorld, decoy *ensureMatDecoy, beforeID procinfo.Identity, quiet bool)
	}{
		"error: identified foreign gateway listener refused without signal and decoy survives": {
			proxyStatus: http.StatusOK,
			run: func(t *testing.T, w *ensureMatWorld, decoy *ensureMatDecoy, beforeID procinfo.Identity, quiet bool) {
				w.host.add(&ensureMatProc{
					id: procinfo.Identity{
						PID:        decoy.pid(),
						Argv:       []string{"/usr/bin/node", filepath.Join(w.foreignRoot, "bin", "model-gateway.js"), "serve-shim"},
						Birth:      beforeID.Birth,
						StartToken: ensureMatTokenA,
						Image:      beforeID.Image,
					},
					port: w.shimPort,
				})
				w.host.hold(w.shimPort, procinfo.Listener{State: procinfo.ListenerIdentified, PID: decoy.pid()})

				code, ok := w.runEnsure(t.Context(), quiet)
				if !ok {
					return
				}
				wantReason := fmt.Sprintf("PID %d owns :%d from a different install root (%s)", decoy.pid(), w.shimPort, w.foreignRoot)
				w.assertRefusal(t, quiet, code, wantReason)
			},
		},
		"error: second instance of same binary with different state root refused without signal and decoy survives": {
			proxyStatus: http.StatusOK,
			run: func(t *testing.T, w *ensureMatWorld, decoy *ensureMatDecoy, beforeID procinfo.Identity, quiet bool) {
				otherState := filepath.Join(w.root, "other-state")
				if err := os.MkdirAll(otherState, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := (ownership.Store{Root: otherState}).Publish("guardian", procinfo.Record{
					PID:        decoy.pid(),
					StartedAt:  procinfo.LegacyStart(beforeID.Birth),
					Command:    w.executable + " serve-shim",
					Port:       w.shimPort,
					StateRoot:  otherState,
					Role:       "supervisor",
					Version:    "1.2.3",
					Generation: "other-gen",
					StartToken: ensureMatTokenA,
					Image: procinfo.Image{
						Path:   w.executable,
						Device: beforeID.Image.Device,
						Inode:  beforeID.Image.Inode,
					},
				}); err != nil {
					t.Fatal(err)
				}
				w.host.add(&ensureMatProc{
					id: procinfo.Identity{
						PID:        decoy.pid(),
						Argv:       []string{w.executable, "serve-shim"},
						Birth:      beforeID.Birth,
						StartToken: ensureMatTokenA,
						Image: procinfo.ImageEvidence{
							DirectFromExecutable: true,
							Path:                 w.executable,
							Device:               beforeID.Image.Device,
							Inode:                beforeID.Image.Inode,
						},
					},
					port: w.shimPort,
				})
				w.host.hold(w.shimPort, procinfo.Listener{State: procinfo.ListenerIdentified, PID: decoy.pid()})

				code, ok := w.runEnsure(t.Context(), quiet)
				if !ok {
					return
				}
				w.assertRefusal(t, quiet, code, strconv.Itoa(decoy.pid()), "could not be identified as this model-gateway install")
				if !ensureMatHasLifecycleEvent(t, w.stateDir, "ensure-owner-unknown", "owner-unknown") {
					t.Errorf("lifecycle.jsonl missing ensure-owner-unknown owner-unknown event")
				}
			},
		},
		"error: gateway listener with unresolvable pid refused without signal and decoy survives": {
			proxyStatus: http.StatusOK,
			run: func(t *testing.T, w *ensureMatWorld, _ *ensureMatDecoy, _ procinfo.Identity, quiet bool) {
				w.host.hold(w.shimPort, procinfo.Listener{State: procinfo.ListenerUnresolved})
				code, ok := w.runEnsure(t.Context(), quiet)
				if !ok {
					return
				}
				w.assertRefusal(t, quiet, code, "could not be identified as this model-gateway install")
				if !ensureMatHasLifecycleEvent(t, w.stateDir, "ensure-owner-unknown", "owner-unknown") {
					t.Errorf("lifecycle.jsonl missing ensure-owner-unknown owner-unknown event")
				}
			},
		},
		"error: gateway listener with timed-out probe refused without signal and decoy survives": {
			proxyStatus: http.StatusOK,
			run: func(t *testing.T, w *ensureMatWorld, _ *ensureMatDecoy, _ procinfo.Identity, quiet bool) {
				w.host.hold(w.shimPort, procinfo.Listener{State: procinfo.ListenerTimedOut})
				code, ok := w.runEnsure(t.Context(), quiet)
				if !ok {
					return
				}
				w.assertRefusal(t, quiet, code, "the ownership probe exhausted its")
				if !ensureMatHasLifecycleEvent(t, w.stateDir, "ensure-owner-unknown", "owner-unknown") {
					t.Errorf("lifecycle.jsonl missing ensure-owner-unknown owner-unknown event")
				}
			},
		},
		"success: healthy foreign listener on proxy port leaves gateway ready and uses proxy": {
			proxyStatus: http.StatusOK,
			manageProxy: true,
			run: func(t *testing.T, w *ensureMatWorld, decoy *ensureMatDecoy, beforeID procinfo.Identity, quiet bool) {
				w.host.add(&ensureMatProc{
					id: procinfo.Identity{
						PID:        decoy.pid(),
						Argv:       []string{"/usr/bin/node", filepath.Join(w.foreignRoot, "bin", "model-gateway.js"), "serve-proxy"},
						Birth:      beforeID.Birth,
						StartToken: ensureMatTokenA,
						Image:      beforeID.Image,
					},
					port: w.proxyPort,
				})
				w.host.hold(w.proxyPort, procinfo.Listener{State: procinfo.ListenerIdentified, PID: decoy.pid()})

				code, ok := w.runEnsure(t.Context(), quiet)
				if !ok {
					return
				}
				if diff := gocmp.Diff(0, code); diff != "" {
					t.Errorf("exit code (-want +got):\n%s; stderr=%q", diff, w.stderr.String())
				}
				if got := w.spawnCalls.Load(); got != 1 {
					t.Errorf("shim spawn count = %d; want 1", got)
				}
				if !w.proxyResultReady || w.proxyResult.State != proxyrecovery.Healthy {
					t.Errorf("proxy recovery = %+v (ready=%t); want healthy", w.proxyResult, w.proxyResultReady)
				}
				if w.proxySpawns.Load() != 0 || w.proxyStops.Load() != 0 {
					t.Errorf("proxy spawns=%d stops=%d; want 0/0", w.proxySpawns.Load(), w.proxyStops.Load())
				}
				if quiet {
					doc := ensureMatQuietDoc(t, w.stdout.String())
					if doc.SystemMessage != "" {
						t.Errorf("ready healthy proxy must leave systemMessage empty, got %q", doc.SystemMessage)
					}
				} else if out := w.stdout.String(); !strings.Contains(out, "answering /v1/models") || !strings.Contains(out, "Codex readiness: ready") {
					t.Errorf("plain stdout = %q; want proxy answering /v1/models and Codex readiness: ready", out)
				}
				if sigs := w.host.delivered(); len(sigs) != 0 {
					t.Errorf("delivered signals = %+v; want none", sigs)
				}
			},
		},
		"success: unhealthy identified foreign proxy leaves gateway ready with foreign-port-owner recovery": {
			proxyStatus: http.StatusServiceUnavailable,
			manageProxy: true,
			run: func(t *testing.T, w *ensureMatWorld, decoy *ensureMatDecoy, beforeID procinfo.Identity, quiet bool) {
				w.host.add(&ensureMatProc{
					id: procinfo.Identity{
						PID:        decoy.pid(),
						Argv:       []string{"/usr/bin/node", filepath.Join(w.foreignRoot, "bin", "model-gateway.js"), "serve-proxy"},
						Birth:      beforeID.Birth,
						StartToken: ensureMatTokenA,
						Image:      beforeID.Image,
					},
					port: w.proxyPort,
				})
				w.host.hold(w.proxyPort, procinfo.Listener{State: procinfo.ListenerIdentified, PID: decoy.pid()})
				w.verifyUnhealthyProxyRecovery(t, quiet, proxyrecovery.ForeignPortOwner, "foreign-port-owner")
			},
		},
		"success: unhealthy proxy without pid leaves gateway ready with port-owned recovery": {
			proxyStatus: http.StatusServiceUnavailable,
			manageProxy: true,
			run: func(t *testing.T, w *ensureMatWorld, _ *ensureMatDecoy, _ procinfo.Identity, quiet bool) {
				w.host.hold(w.proxyPort, procinfo.Listener{State: procinfo.ListenerUnresolved})
				w.verifyUnhealthyProxyRecovery(t, quiet, proxyrecovery.PortOwned, "port-owned")
			},
		},
		"success: unhealthy proxy probe timeout leaves gateway ready with owner-unknown recovery": {
			proxyStatus: http.StatusServiceUnavailable,
			manageProxy: true,
			run: func(t *testing.T, w *ensureMatWorld, _ *ensureMatDecoy, _ procinfo.Identity, quiet bool) {
				w.host.hold(w.proxyPort, procinfo.Listener{State: procinfo.ListenerTimedOut})
				w.verifyUnhealthyProxyRecovery(t, quiet, proxyrecovery.OwnerUnknown, "owner-unknown")
			},
		},
		"success: stale guardian record whose pid belongs to unrelated decoy retires record and starts": {
			proxyStatus: http.StatusOK,
			run: func(t *testing.T, w *ensureMatWorld, decoy *ensureMatDecoy, beforeID procinfo.Identity, quiet bool) {
				decoyID := beforeID
				decoyID.StartToken = ensureMatTokenDecoy
				w.host.add(&ensureMatProc{id: decoyID, port: 0})
				if err := (ownership.Store{Root: w.stateDir}).Publish("guardian", procinfo.Record{
					PID:        decoy.pid(),
					StartedAt:  procinfo.LegacyStart(beforeID.Birth.Add(-2 * time.Hour)),
					Command:    w.executable + " serve-shim",
					Port:       w.shimPort,
					StateRoot:  w.stateDir,
					Role:       "supervisor",
					Version:    "1.2.3",
					Generation: "stale-reused-gen",
					StartToken: ensureMatTokenA,
					Image: procinfo.Image{
						Path:   w.executable,
						Device: beforeID.Image.Device,
						Inode:  beforeID.Image.Inode,
					},
				}); err != nil {
					t.Fatal(err)
				}

				code, ok := w.runEnsure(t.Context(), quiet)
				if !ok {
					return
				}
				if diff := gocmp.Diff(0, code); diff != "" {
					t.Errorf("exit code (-want +got):\n%s; stderr=%q", diff, w.stderr.String())
				}
				wantWarn := fmt.Sprintf("model-gateway: pid record guardian retired because PID %d no longer belongs to this gateway", decoy.pid())
				if !strings.Contains(w.stderr.String(), wantWarn) {
					t.Errorf("stderr = %q; want retirement notice %q", w.stderr.String(), wantWarn)
				}
				if got := w.spawnCalls.Load(); got != 1 {
					t.Errorf("shim spawn count = %d; want 1", got)
				}
				rec, err := (ownership.Store{Root: w.stateDir}).Read("guardian")
				if err != nil {
					t.Fatalf("read replaced guardian record: %v", err)
				}
				if rec.PID != ensureMatSpawnedPID || rec.PID == decoy.pid() {
					t.Errorf("guardian record PID = %d; want %d (decoy PID %d retired)", rec.PID, ensureMatSpawnedPID, decoy.pid())
				}
				if quiet {
					_ = ensureMatQuietDoc(t, w.stdout.String())
				}
				if sigs := w.host.delivered(); len(sigs) != 0 {
					t.Errorf("delivered signals = %+v; want none", sigs)
				}
			},
		},
	}

	for name, row := range rows {
		for _, mode := range modes {
			t.Run(mode.name+"/"+name, func(t *testing.T) {
				w := ensureMatNewWorld(t, row.proxyStatus)
				w.manageProxy = row.manageProxy
				decoy, beforeID := ensureMatStartDecoy(t)
				row.run(t, w, decoy, beforeID, mode.quiet)
				decoy.assertSurvived(t, beforeID)
			})
		}
	}
}

func (w *ensureMatWorld) verifyUnhealthyProxyRecovery(t *testing.T, quiet bool, wantState proxyrecovery.State, wantOutcome string) {
	t.Helper()
	code, ok := w.runEnsure(t.Context(), quiet)
	if !ok {
		return
	}
	if diff := gocmp.Diff(0, code); diff != "" {
		t.Errorf("exit code (-want +got):\n%s; stderr=%q", diff, w.stderr.String())
	}
	if got := w.spawnCalls.Load(); got != 1 {
		t.Errorf("shim spawn count = %d; want 1", got)
	}
	if !w.proxyResultReady || w.proxyResult.State != wantState {
		t.Errorf("proxy recovery = %+v (ready=%t); want %q", w.proxyResult, w.proxyResultReady, wantState)
	}
	if !ensureMatHasLifecycleEvent(t, w.stateDir, "proxy-recovery-finished", wantOutcome) {
		t.Errorf("lifecycle.jsonl missing proxy-recovery-finished with outcome %q", wantOutcome)
	}
	if w.proxySpawns.Load() != 0 || w.proxyStops.Load() != 0 {
		t.Errorf("proxy spawns=%d stops=%d; want 0/0", w.proxySpawns.Load(), w.proxyStops.Load())
	}
	if quiet {
		_ = ensureMatQuietDoc(t, w.stdout.String())
	} else {
		out := w.stdout.String()
		for _, want := range []string{
			"started: shim",
			"shim (model router) on :",
			"proxy recovery:",
			"Codex readiness: proxy-down",
		} {
			if !strings.Contains(out, want) {
				t.Errorf("plain stdout = %q; want %q", out, want)
			}
		}
	}
	if sigs := w.host.delivered(); len(sigs) != 0 {
		t.Errorf("delivered signals = %+v; want none", sigs)
	}
}
