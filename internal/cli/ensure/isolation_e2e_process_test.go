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

package ensure_test

import (
	"bufio"
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	cliDoctor "github.com/zchee/claude-code-model-gateway/internal/cli/doctor"
	"github.com/zchee/claude-code-model-gateway/internal/cli/ensure"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/pins"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
	"github.com/zchee/claude-code-model-gateway/internal/wiring"
)

type ensureTE2EFixture struct {
	root          string
	home          string
	project       string
	stateDir      string
	exeBin        string
	proxyBin      string
	localSettings string
	shimPort      string
	proxyPort     string
	env           gatewaytest.Environment
	spawnMu       sync.Mutex
	spawnWG       sync.WaitGroup
	spawnPIDs     []int
}

func ensureTFreePort(t *testing.T) string {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return port
}

func ensureTCopySelf(t *testing.T, dst string) {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		t.Fatal(err)
	}
	src, err := os.Open(self)
	if err != nil {
		t.Fatal(err)
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o700)
	if err != nil {
		_ = src.Close()
		t.Fatal(err)
	}
	_, cpErr := io.Copy(out, src)
	if err := errors.Join(cpErr, out.Close(), src.Close(), os.Chmod(dst, 0o700)); err != nil {
		t.Fatal(err)
	}
}

func ensureTBuildMockProxy(t *testing.T, dst string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), "go", "build", "-race=false", "-mod=readonly", "-o", dst, "./testdata/mockproxy")
	var env []string
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "GOFLAGS=") || strings.HasPrefix(entry, "GORACE=") {
			continue
		}
		env = append(env, entry)
	}
	cmd.Env = env
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build mockproxy: %v\n%s", err, out)
	}
	if err := os.Chmod(dst, 0o700); err != nil {
		t.Fatal(err)
	}
}

func ensureTNewE2EFixture(t *testing.T, shimVer, proxyVer string, extra map[string]string) *ensureTE2EFixture {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(root, "home")
	project := filepath.Join(root, "project")
	stateDir := filepath.Join(home, ".claude", "model-gateway")
	for _, dir := range []string{home, project, stateDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	exeBin := filepath.Join(stateDir, "bin", "model-gateway")
	proxyBin := filepath.Join(stateDir, "bin", "claude-code-proxy")
	ensureTCopySelf(t, exeBin)
	ensureTBuildMockProxy(t, proxyBin)

	shimPort := ensureTFreePort(t)
	proxyPort := ensureTFreePort(t)

	overrides := map[string]string{
		"HOME":                      home,
		"USERPROFILE":               home,
		"CLAUDE_CONFIG_DIR":         filepath.Join(home, ".claude"),
		"CODEX_GATEWAY_PORT":        shimPort,
		"CODEX_GATEWAY_WORKER_PORT": "",
		"CODEX_GATEWAY_PROXY_PORT":  proxyPort,
		"CODEX_GATEWAY_PROXY_RECOVERY_INTERVAL_MS": "1000",
		"CODEX_GATEWAY_PROBE_TIMEOUT_MS":           "5000",
		"ENSURE_REAL_SHIM_HELPER":                  "1",
		"ENSURE_TEST_SHIM_VERSION":                 shimVer,
		"ENSURE_TEST_PROXY_VERSION":                proxyVer,
	}
	maps.Copy(overrides, extra)

	env := gatewaytest.NewEnv(root, nil, overrides, nil)
	setupCliTWriteFile(t, env["CODEX_GATEWAY_HOSTS_FILE"], "127.0.0.1 localhost\n", 0o600)

	localSettings := filepath.Join(project, ".claude", "settings.local.json")
	f := &ensureTE2EFixture{
		root:          root,
		home:          home,
		project:       project,
		stateDir:      stateDir,
		exeBin:        exeBin,
		proxyBin:      proxyBin,
		localSettings: localSettings,
		shimPort:      shimPort,
		proxyPort:     proxyPort,
		env:           env,
	}
	pinIn, _ := pins.ReadInputs(stateDir)
	store := wiring.Store{
		Paths:   paths.New(f.lookup, func() (string, error) { return home, nil }, func() (string, error) { return project, nil }),
		Project: project,
		Lookup:  f.lookup,
		Pins:    ensureTToWiringPins(pinIn),
	}
	if err := store.WriteEnv("project", "default", false); err != nil {
		t.Fatalf("wire project settings: %v", err)
	}
	t.Cleanup(f.waitChildren)
	return f
}

func ensureTToWiringPins(in pins.Inputs) wiring.Pins {
	entries := in.PinEnv()
	current := make([]wiring.Entry, len(entries))
	for i, e := range entries {
		current[i] = wiring.Entry{Key: e.Key, Value: e.Value}
	}
	owned := in.Owned()
	ownedLists := make(map[string][]string, len(owned))
	for key, values := range owned {
		ownedLists[key] = slices.Sorted(maps.Keys(values))
	}
	return wiring.Pins{Current: current, Owned: ownedLists}
}

func (f *ensureTE2EFixture) environ() []string {
	entries := make([]string, 0, len(f.env))
	for _, k := range slices.Sorted(maps.Keys(f.env)) {
		entries = append(entries, k+"="+f.env[k])
	}
	return entries
}

func (f *ensureTE2EFixture) lookup(k string) (string, bool) {
	v, ok := f.env[k]
	return v, ok
}

func (f *ensureTE2EFixture) call(outBuf, errBuf, logBuf *bytes.Buffer) cmdctx.Call {
	return cmdctx.Call{
		Paths:      paths.New(f.lookup, func() (string, error) { return f.home, nil }, func() (string, error) { return f.project, nil }),
		Lookup:     f.lookup,
		Environ:    f.environ,
		Executable: func() (string, error) { return f.exeBin, nil },
		Version:    func() string { return f.env["ENSURE_TEST_SHIM_VERSION"] },
		Cwd:        func() (string, error) { return f.project, nil },
		Streams:    argscan.Streams{Output: outBuf, Error: errBuf, Log: logBuf},
	}
}

func (f *ensureTE2EFixture) gateway(ver string, errOut io.Writer, requireHost bool) launch.Gateway {
	probe := procinfo.New(f.lookup)
	portNum, _ := strconv.Atoi(f.shimPort)
	host := ""
	if requireHost {
		host = "ensure-e2e-host"
	}
	auth := ownership.Authority{
		Records:   ownership.Store{Root: f.stateDir},
		Processes: probe,
		Probe:     &probe,
		Legacy:    ownership.NodeGateway(f.stateDir, nil),
	}
	return launch.Gateway{
		StateDir:       f.stateDir,
		PublicPort:     uint16(portNum),
		Authority:      auth,
		Lock:           lifecycle.Lock{StateDir: f.stateDir, PID: os.Getpid(), Host: host},
		Log:            io.Discard,
		Output:         io.Discard,
		Error:          errOut,
		ProxyBinary:    f.proxyBin,
		Executable:     f.exeBin,
		StableCommand:  f.exeBin,
		Version:        ver,
		Environ:        f.environ(),
		DrainTimeoutMS: config.DrainTimeout.Get(f.lookup),
		Spawn:          f.spawnDetached,
		Readiness: launch.Readiness{
			Files: lifecycle.Files{StateDir: f.stateDir},
			Probe: func(ctx context.Context) bool {
				h := shimstate.FetchHealth(ctx, uint16(portNum))
				return h != nil && h.OK
			},
			Alive: probe.Alive,
			Now:   time.Now,
			Wait:  ensureTPauseFor,
		},
		Shim: shimstate.Reader{
			Authority:  auth,
			Processes:  probe,
			PublicPort: uint16(portNum),
			HealthPort: uint16(portNum),
			Warn:       io.Discard,
		},
		Sweep: func(ctx context.Context, supervisor ownership.Owner) {
			launch.OrphanSweeper{
				StateDir:    f.stateDir,
				Version:     ver,
				Executables: []string{f.exeBin},
				Processes:   probe,
			}.Sweep(ctx, supervisor)
		},
	}
}

func (f *ensureTE2EFixture) spawnDetached(exe string, env []string, logPath string) (int, error) {
	logFile, err := os.OpenFile(logPath, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return 0, fmt.Errorf("guardian launch produced no process id for %s; see %s: %w", exe, logPath, err)
	}
	cmd := &exec.Cmd{
		Path:        exe,
		Args:        []string{exe, "serve-shim"},
		Env:         env,
		Stdin:       nil,
		Stdout:      logFile,
		Stderr:      logFile,
		SysProcAttr: &syscall.SysProcAttr{Setsid: true},
	}
	if err := cmd.Start(); err != nil {
		_, _ = fmt.Fprintf(logFile, "launch error: %s\n", err.Error())
		_ = logFile.Close()
		return 0, fmt.Errorf("guardian launch produced no process id for %s; see %s", exe, logPath)
	}
	_ = logFile.Close()
	pid := cmd.Process.Pid
	f.spawnMu.Lock()
	f.spawnPIDs = append(f.spawnPIDs, pid)
	f.spawnWG.Add(1)
	f.spawnMu.Unlock()
	go func() {
		defer f.spawnWG.Done()
		_ = cmd.Wait()
	}()
	return pid, nil
}

func (f *ensureTE2EFixture) waitChildren() {
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.spawnWG.Wait()
	}()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-done:
		return
	case <-timer.C:
	}
	f.spawnMu.Lock()
	pids := append([]int(nil), f.spawnPIDs...)
	f.spawnMu.Unlock()
	for _, pid := range pids {
		if pid > 0 {
			_ = syscall.Kill(-pid, syscall.SIGKILL)
		}
	}
	<-done
}

func ensureTPauseFor(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (f *ensureTE2EFixture) lifecycle(ver string) ensure.Lifecycle {
	return ensure.Lifecycle{
		Start: func(ctx context.Context, _ cmdctx.Call, req launch.StartRequest, notice func(string)) (launch.Outcome, error) {
			var errBuf bytes.Buffer
			gw := f.gateway(ver, &errBuf, false)
			out, err := gw.Start(ctx, req)
			if notice != nil {
				for line := range strings.SplitSeq(strings.TrimRight(errBuf.String(), "\r\n"), "\n") {
					if trimmed := strings.TrimSpace(line); trimmed != "" {
						notice(trimmed)
					}
				}
			}
			return out, err
		},
		RunPickerGuard: func(context.Context, cmdctx.Call) error { return nil },
	}
}

func ensureTAwaitPIDFile(t *testing.T, path string, rejectPID int, timeout time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if raw, err := os.ReadFile(path); err == nil {
			if pid, perr := strconv.Atoi(strings.TrimSpace(string(raw))); perr == nil && pid > 0 && pid != rejectPID {
				return pid
			}
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("timed out waiting for %s (rejectPID=%d)", path, rejectPID)
		}
		if err := ensureTPauseFor(t.Context(), 50*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
}

func ensureTAwaitProcessGone(t *testing.T, pid int, timeout time.Duration) {
	t.Helper()
	probe := procinfo.New(nil)
	deadline := time.Now().Add(timeout)
	for {
		alive, err := probe.Alive(t.Context(), pid)
		if err == nil && !alive {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("process %d did not exit within %v (alive=%t last err=%v)", pid, timeout, alive, err)
		}
		if err := ensureTPauseFor(t.Context(), 50*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
}

func ensureTSpawnDeadPID(t *testing.T, f *ensureTE2EFixture) int {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), f.exeBin, "version")
	cmd.Env = f.environ()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	if err := cmd.Wait(); err != nil {
		t.Fatalf("version child %d wait: %v", pid, err)
	}
	return pid
}

func ensureTAwaitFileAbsent(t *testing.T, path string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		_, err := os.Stat(path)
		if errors.Is(err, fs.ErrNotExist) {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("file %s still present after %v (stat err=%v)", path, timeout, err)
		}
		if err := ensureTPauseFor(t.Context(), 50*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
}

func ensureTAwaitFileText(t *testing.T, path, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last string
	var lastErr error
	for {
		raw, err := os.ReadFile(path)
		lastErr = err
		if err == nil {
			last = strings.TrimSpace(string(raw))
			if last == want {
				return
			}
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("%s = %q (err=%v), want %q within %v", path, last, lastErr, want, timeout)
		}
		if err := ensureTPauseFor(t.Context(), 50*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
}

func ensureTAwaitHealth(t *testing.T, port string, wantCodexReady bool, timeout time.Duration) {
	t.Helper()
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	defer client.CloseIdleConnections()
	deadline := time.Now().Add(timeout)
	var lastBody string
	for {
		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://127.0.0.1:"+port+"/healthz", nil)
		if reqErr == nil {
			if resp, doErr := client.Do(req); doErr == nil {
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				lastBody = string(body)
				var doc struct {
					Catalog        string `json:"catalog"`
					CodexReadiness struct {
						Ready bool `json:"ready"`
					} `json:"codexReadiness"`
				}
				if json.Unmarshal(body, &doc) == nil && doc.Catalog == "proxy" && (!wantCodexReady || doc.CodexReadiness.Ready) {
					return
				}
			}
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("timed out waiting for /healthz (wantCodexReady=%t): last=%q", wantCodexReady, lastBody)
		}
		if err := ensureTPauseFor(t.Context(), 50*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
}

// TestEnsureParallelHealthyReapsStaleOrphanWhileStreamSurvives verifies concurrent quiet ensure calls reap a real
// owned stale-version orphan worker while keeping the live supervisor, current worker birth, and active SSE stream intact.
func TestEnsureParallelHealthyReapsStaleOrphanWhileStreamSurvives(t *testing.T) {
	var holdStream atomic.Bool
	streamStarted := make(chan struct{}, 2)
	streamRelease := make(chan struct{})
	var releaseOnce sync.Once
	releaseSSE := func() { releaseOnce.Do(func() { close(streamRelease) }) }

	// We need upstreamURL before ensureTNewE2EFixture finalizes overrides, so allocate an upstream first on a temp dir.
	upstreamRoot, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	upEnv := gatewaytest.NewEnv(upstreamRoot, nil, nil, nil)
	upstreamURL := upEnv.StartUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"data":[{"id":"gpt-6-astra"}]}`)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_held\",\"type\":\"message\",\"model\":\"gpt-6-astra\",\"usage\":{\"input_tokens\":10}}}\n\n")
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		if holdStream.Load() {
			select {
			case streamStarted <- struct{}{}:
			default:
			}
			<-streamRelease
		}
		_, _ = io.WriteString(w, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
	}))

	f := ensureTNewE2EFixture(t, "1.0.0", "0.2.0", map[string]string{
		"ENSURE_TEST_UPSTREAM_URL": upstreamURL,
	})
	// Register Stop before releaseSSE so LIFO cleanup releases any held SSE request before draining the supervisor.
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = f.gateway("1.0.0", io.Discard, true).Stop(stopCtx)
	})
	t.Cleanup(releaseSSE)

	// Launch stale 0.9.0 orphan worker from a real parent that immediately exits.
	reportR, reportW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	parentCmd := exec.CommandContext(t.Context(), f.exeBin, "orphan-parent", f.stateDir, f.exeBin, "0.9.0")
	parentCmd.Env = f.environ()
	parentCmd.ExtraFiles = []*os.File{reportW}
	var parentErr bytes.Buffer
	parentCmd.Stderr = &parentErr
	if err := parentCmd.Start(); err != nil {
		_ = errors.Join(reportR.Close(), reportW.Close())
		t.Fatal(err)
	}
	_ = reportW.Close()
	_ = reportR.SetReadDeadline(time.Now().Add(10 * time.Second))
	line, readErr := bufio.NewReader(reportR).ReadString('\n')
	_ = reportR.Close()
	if waitErr := parentCmd.Wait(); waitErr != nil || readErr != nil {
		t.Fatalf("orphan-parent failed (readErr=%v waitErr=%v stderr=%q)", readErr, waitErr, parentErr.String())
	}
	fields := strings.Fields(line)
	if len(fields) != 3 {
		t.Fatalf("orphan-parent output = %q", line)
	}
	orphanPID, err := strconv.Atoi(fields[0])
	if err != nil {
		t.Fatal(err)
	}
	parentPID, err := strconv.Atoi(fields[2])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(orphanPID, syscall.SIGKILL) })
	ensureTAwaitProcessGone(t, parentPID, 5*time.Second)

	// Start healthy 1.0.0 supervisor + worker + proxy.
	startCtx, cancelStart := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancelStart()
	gw := f.gateway("1.0.0", io.Discard, true)
	out, startErr := gw.Start(startCtx, launch.StartRequest{Operation: "start", ResumeIntent: true})
	if startErr != nil || !out.OK {
		t.Fatalf("initial Start = (%+v, %v)", out, startErr)
	}
	supPID := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "guardian.pid"), 0, 10*time.Second)
	workerPID := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "shim.pid"), 0, 10*time.Second)

	streamClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	defer streamClient.CloseIdleConnections()

	// Wait until the worker publishes catalog=="proxy" so claude-gpt-6-astra[1m] routes to our proxy/upstream.
	ensureTAwaitHealth(t, f.shimPort, false, 10*time.Second)

	doMessage := func() (int, string, error) {
		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://127.0.0.1:"+f.shimPort+"/v1/messages", strings.NewReader(`{"model":"claude-gpt-6-astra[1m]","max_tokens":16,"stream":true,"messages":[{"role":"user","content":"hello"}]}`))
		if reqErr != nil {
			return 0, "", reqErr
		}
		resp, doErr := streamClient.Do(req)
		if doErr != nil {
			return 0, "", doErr
		}
		defer func() { _ = resp.Body.Close() }()
		body, rErr := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body), rErr
	}

	holdStream.Store(true)
	type streamRes struct {
		status int
		body   string
		err    error
	}
	streamCh := make(chan streamRes, 1)
	go func() {
		st, b, sErr := doMessage()
		streamCh <- streamRes{st, b, sErr}
	}()
	select {
	case <-streamStarted:
	case sr := <-streamCh:
		t.Fatalf("SSE stream completed before Ensure ran: status=%d err=%v body=%q", sr.status, sr.err, sr.body)
	case <-time.After(10 * time.Second):
		releaseSSE()
		t.Fatal("timed out waiting for SSE stream to open")
	}

	// Run 5 parallel quiet ensures while the SSE stream stays held.
	const workers = 5
	var wg sync.WaitGroup
	codes := make([]int, workers)
	errs := make([]string, workers)
	for i := range workers {
		wg.Go(func() {
			var oBuf, eBuf, lBuf bytes.Buffer
			call := f.call(&oBuf, &eBuf, &lBuf)
			codes[i] = ensure.Run(ensure.WithLifecycle(t.Context(), f.lifecycle("1.0.0")), call, true)
			errs[i] = eBuf.String()
		})
	}
	wg.Wait()
	for i := range workers {
		if codes[i] != 0 {
			releaseSSE()
			t.Fatalf("parallel ensure #%d exited %d: stderr=%q", i, codes[i], errs[i])
		}
	}

	ensureTAwaitProcessGone(t, orphanPID, 5*time.Second)

	releaseSSE()
	holdStream.Store(false)
	sr := <-streamCh
	if sr.err != nil || sr.status != http.StatusOK || !strings.Contains(sr.body, "event: message_start") || !strings.Contains(sr.body, "event: message_stop") {
		t.Fatalf("held SSE stream mismatch: status=%d err=%v body=%q", sr.status, sr.err, sr.body)
	}

	gotSup := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "guardian.pid"), 0, 2*time.Second)
	gotWorker := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "shim.pid"), 0, 2*time.Second)
	if gotSup != supPID || gotWorker != workerPID {
		t.Errorf("supervisor/worker changed across parallel ensures: got (%d,%d), want (%d,%d)", gotSup, gotWorker, supPID, workerPID)
	}
	births, readBirthsErr := (workerproc.Births{Root: f.stateDir}).Read(t.Context())
	if readBirthsErr != nil {
		t.Fatalf("Births.Read: %v", readBirthsErr)
	}
	var sawOrphan, sawWorker bool
	for _, b := range births {
		if b.Err != nil {
			continue
		}
		if b.Birth.PID == orphanPID {
			sawOrphan = true
		}
		if b.Birth.PID == workerPID {
			sawWorker = true
		}
	}
	if sawOrphan || !sawWorker {
		t.Errorf("birth directory mismatch after sweep: sawOrphan=%t (want false), sawWorker=%t (want true)", sawOrphan, sawWorker)
	}
	if _, statErr := os.Stat(filepath.Join(f.stateDir, "shim-supervisor-failure.txt")); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("unexpected shim-supervisor-failure.txt: err=%v", statErr)
	}
	if st, _, msgErr := doMessage(); msgErr != nil || st != http.StatusOK {
		t.Errorf("follow-up POST /v1/messages = (%d, %v), want (200, nil)", st, msgErr)
	}
}

// TestEnsureSiblingRetiresDeadRecordsWithoutDeletingReplacement verifies ensure retires dead PID records when
// upgrading an older sibling supervisor, and subsequent doctor runs preserve live replacement records without stale warnings.
func TestEnsureSiblingRetiresDeadRecordsWithoutDeletingReplacement(t *testing.T) {
	f := ensureTNewE2EFixture(t, "0.9.0", "0.2.0", nil)
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = f.gateway("1.0.0", io.Discard, true).Stop(stopCtx)
	})

	startCtx, cancelStart := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancelStart()
	oldOut, oldErr := f.gateway("0.9.0", io.Discard, true).Start(startCtx, launch.StartRequest{Operation: "start", ResumeIntent: true})
	if oldErr != nil || !oldOut.OK {
		t.Fatalf("older Start = (%+v, %v)", oldOut, oldErr)
	}
	oldSupPID := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "guardian.pid"), 0, 10*time.Second)
	_ = ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "shim.pid"), 0, 10*time.Second)
	_ = ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "proxy.pid"), 0, 10*time.Second)
	ensureTAwaitFileText(t, filepath.Join(f.stateDir, "proxy-serving-version.txt"), "0.2.0", 15*time.Second)
	ensureTAwaitHealth(t, f.shimPort, true, 25*time.Second)

	// Write confirmed-dead PIDs into decimal mirror files before running the newer ensure.
	deadGuardian := ensureTSpawnDeadPID(t, f)
	deadWorker := ensureTSpawnDeadPID(t, f)
	deadProxy := ensureTSpawnDeadPID(t, f)
	setupCliTWriteFile(t, filepath.Join(f.stateDir, "guardian.pid"), strconv.Itoa(deadGuardian)+"\n", 0o600)
	setupCliTWriteFile(t, filepath.Join(f.stateDir, "shim.pid"), strconv.Itoa(deadWorker)+"\n", 0o600)
	setupCliTWriteFile(t, filepath.Join(f.stateDir, "proxy.pid"), strconv.Itoa(deadProxy)+"\n", 0o600)

	f.env["ENSURE_TEST_SHIM_VERSION"] = "1.0.0"
	var ensOut, ensErr, ensLog bytes.Buffer
	ensCode := ensure.Run(ensure.WithLifecycle(t.Context(), f.lifecycle("1.0.0")), f.call(&ensOut, &ensErr, &ensLog), true)
	if diff := gocmp.Diff(0, ensCode); diff != "" {
		t.Fatalf("ensure upgrade exit code (-want +got):\n%s; out=%q stderr=%q log=%q\nguardian.log:\n%s",
			diff, ensOut.String(), ensErr.String(), ensLog.String(), ensureTReadGuardianLog(f.stateDir))
	}
	if strings.Contains(ensOut.String(), "could not start") {
		t.Fatalf("ensure upgrade quiet output reported failure:\nout=%s\nerr=%s\nlog=%s\nguardian.log:\n%s",
			ensOut.String(), ensErr.String(), ensLog.String(), ensureTReadGuardianLog(f.stateDir))
	}

	ensureTAwaitProcessGone(t, oldSupPID, 5*time.Second)
	repSupPID := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "guardian.pid"), deadGuardian, 10*time.Second)
	repWorkerPID := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "shim.pid"), deadWorker, 10*time.Second)
	repProxyPID := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "proxy.pid"), deadProxy, 10*time.Second)
	if repSupPID == oldSupPID {
		t.Fatalf("replacement guardian PID remained at older PID %d", oldSupPID)
	}

	// Simulate an externally rewritten worker record command while worker PID stays live, then verify doctor preserves it.
	setupCliTWriteFile(t, filepath.Join(f.stateDir, "shim.pid.json"), fmt.Sprintf(`{"pid":%d,"command":"replaced worker"}`+"\n", repWorkerPID), 0o600)
	ensureTAwaitHealth(t, f.shimPort, true, 25*time.Second)

	var docOut, docErr, docLog bytes.Buffer
	docCode := cliDoctor.Run(t.Context(), f.call(&docOut, &docErr, &docLog))
	if diff := gocmp.Diff(0, docCode); diff != "" {
		t.Fatalf("doctor exit code (-want +got):\n%s\nlog:\n%s\nstderr:\n%s", diff, docLog.String(), docErr.String())
	}
	for _, stream := range []string{ensErr.String(), docErr.String(), docLog.String()} {
		if strings.Contains(stream, "model-gateway: stale pid file") {
			t.Errorf("live replacement records produced stale pid file warning:\n%s", stream)
		}
	}
	if got := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "shim.pid"), 0, time.Second); got != repWorkerPID {
		t.Errorf("doctor altered shim.pid: got %d, want %d", got, repWorkerPID)
	}
	if got := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "proxy.pid"), 0, time.Second); got != repProxyPID {
		t.Errorf("doctor altered proxy.pid: got %d, want %d", got, repProxyPID)
	}
}

// TestEnsureVersionChangeRestartReplacementProxy verifies that a proxy-serving-version mismatch keeps the live
// supervisor running, stops only the outdated proxy so the supervisor spawns a replacement proxy underneath itself,
// updates proxy-serving-version.txt, and preserves those assertions when initial proxy readiness is delayed.
func TestEnsureVersionChangeRestartReplacementProxy(t *testing.T) {
	tests := map[string]struct {
		delayMS int
	}{
		"success: version-change restart leaves replacement proxy under live supervisor": {
			delayMS: 0,
		},
		"success: version-change restart preserves assertions after delayed initial proxy readiness": {
			delayMS: 350,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			extra := map[string]string{}
			var delayFlag string
			if tt.delayMS > 0 {
				root, err := filepath.EvalSymlinks(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				delayFlag = filepath.Join(root, "proxy-delay-once.flag")
				setupCliTWriteFile(t, delayFlag, "delay\n", 0o600)
				extra["ENSURE_TEST_PROXY_DELAY_MS"] = strconv.Itoa(tt.delayMS)
				extra["ENSURE_TEST_PROXY_DELAY_FLAG"] = delayFlag
			}
			f := ensureTNewE2EFixture(t, "1.0.0", "0.2.0", extra)
			t.Cleanup(func() {
				stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_, _ = f.gateway("1.0.0", io.Discard, true).Stop(stopCtx)
			})

			startCtx, cancelStart := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancelStart()
			out, startErr := f.gateway("1.0.0", io.Discard, true).Start(startCtx, launch.StartRequest{Operation: "start", ResumeIntent: true})
			if startErr != nil || !out.OK {
				t.Fatalf("initial Start = (%+v, %v)", out, startErr)
			}
			origSupPID := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "guardian.pid"), 0, 10*time.Second)
			origProxyPID := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "proxy.pid"), 0, 10*time.Second)
			if delayFlag != "" {
				ensureTAwaitFileAbsent(t, delayFlag, 10*time.Second)
			}
			ensureTAwaitFileText(t, filepath.Join(f.stateDir, "proxy-serving-version.txt"), "0.2.0", 15*time.Second)
			ensureTAwaitHealth(t, f.shimPort, true, 25*time.Second)

			// Force a serving-version mismatch against the on-disk proxy's 0.2.0.
			setupCliTWriteFile(t, filepath.Join(f.stateDir, "proxy-serving-version.txt"), "0.0.0\n", 0o600)

			var ensOut, ensErr, ensLog bytes.Buffer
			ensCode := ensure.Run(ensure.WithLifecycle(t.Context(), f.lifecycle("1.0.0")), f.call(&ensOut, &ensErr, &ensLog), true)
			if diff := gocmp.Diff(0, ensCode); diff != "" {
				t.Fatalf("ensure restart exit code (-want +got):\n%s; out=%q stderr=%q log=%q\nguardian.log:\n%s",
					diff, ensOut.String(), ensErr.String(), ensLog.String(), ensureTReadGuardianLog(f.stateDir))
			}
			if strings.Contains(ensOut.String(), "could not start") {
				t.Fatalf("ensure restart quiet output reported failure:\nout=%s\nerr=%s\nlog=%s\nguardian.log:\n%s",
					ensOut.String(), ensErr.String(), ensLog.String(), ensureTReadGuardianLog(f.stateDir))
			}

			newProxyPID := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "proxy.pid"), origProxyPID, 10*time.Second)
			ensureTAwaitFileText(t, filepath.Join(f.stateDir, "proxy-serving-version.txt"), "0.2.0", 10*time.Second)

			rawSupPID, err := os.ReadFile(filepath.Join(f.stateDir, "guardian.pid"))
			if err != nil {
				t.Fatalf("read guardian.pid: %v", err)
			}
			gotSupPID, err := strconv.Atoi(strings.TrimSpace(string(rawSupPID)))
			if err != nil {
				t.Fatalf("parse guardian.pid %q: %v", string(rawSupPID), err)
			}
			if diff := gocmp.Diff(origSupPID, gotSupPID); diff != "" {
				t.Fatalf("guardian.pid changed across proxy version-change restart (-want +got):\n%s", diff)
			}

			table, err := procinfo.New(nil).Table(t.Context())
			if err != nil {
				t.Fatalf("procinfo.Table: %v", err)
			}
			if !ensureTIsDescendant(table, newProxyPID, origSupPID) {
				t.Errorf("replacement proxy %d is not a descendant of live supervisor %d", newProxyPID, origSupPID)
			}

			stopCtx, cancelStop := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancelStop()
			if stopText, stopErr := f.gateway("1.0.0", io.Discard, true).Stop(stopCtx); stopErr != nil || stopText != "" {
				t.Fatalf("Stop failed: text=%q err=%v", stopText, stopErr)
			}
			ensureTAwaitProcessGone(t, origSupPID, 5*time.Second)
			ensureTAwaitProcessGone(t, newProxyPID, 5*time.Second)
		})
	}
}

func ensureTReadGuardianLog(stateDir string) string {
	path := filepath.Join(stateDir, "logs", "guardian.log")
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Sprintf("(unreadable %s: %v)", path, err)
	}
	return string(raw)
}

func ensureTIsDescendant(table map[int]procinfo.Identity, childPID, ancestorPID int) bool {
	cur := childPID
	for range len(table) + 1 {
		id, ok := table[cur]
		if !ok || id.ParentPID <= 1 {
			return false
		}
		if id.ParentPID == ancestorPID {
			return true
		}
		cur = id.ParentPID
	}
	return false
}
