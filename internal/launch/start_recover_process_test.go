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

package launch_test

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
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
)

const (
	startRecTThisRoot    = "/opt/model-gateway"
	startRecTOtherRoot   = "/srv/foreign/model-gateway"
	startRecTExe         = "/opt/model-gateway/bin/model-gateway"
	startRecTStableCmd   = "/opt/model-gateway/bin/model-gateway"
	startRecTProxyExe    = "/opt/model-gateway/bin/claude-code-proxy"
	startRecTGuardianPID = 1910000011
	startRecTShimPID     = 1910000012
	startRecTProxyPID    = 1910000013
	startRecTReplacePID  = 1910000021
	startRecTHolderPID   = 1910000031
	startRecTSpawnedPID  = 1910000041
	startRecTProxyPort   = 18765
	startRecTTokenA      = procinfo.StartToken("7a1b2c3d-0001-4000-8000-000000000001/101")
	startRecTTokenB      = procinfo.StartToken("7a1b2c3d-0001-4000-8000-000000000002/202")
	startRecTTokenC      = procinfo.StartToken("7a1b2c3d-0001-4000-8000-000000000003/303")
	startRecTGenA        = "gen-a-1111"
	startRecTGenB        = "gen-b-2222"
	startRecTWatchdog    = 20 * time.Second
)

var (
	startRecTBirth = time.Date(2026, time.November, 30, 10, 0, 0, 0, time.Local)
	startRecTImage = procinfo.Image{Path: startRecTExe, Device: 64770, Inode: 8181}
)

type startRecTSpawnCall struct {
	exe     string
	env     []string
	logPath string
}

type startRecTSweepCall struct {
	owner ownership.Owner
}

type startRecTEvent struct {
	Event     string `json:"event"`
	Component string `json:"component"`
	Outcome   string `json:"outcome"`
	PID       int    `json:"pid"`
	StartedAt string `json:"startedAt"`
	Signal    string `json:"signal"`
	Child     *struct {
		Component string `json:"component"`
		PID       int    `json:"pid"`
	} `json:"child"`
}

type startRecTWorld struct {
	t           *testing.T
	rootDir     string
	state       string
	proxyBinary string
	executable  string
	stableCmd   string
	version     string
	environ     []string
	drainMS     float64

	host         *cmdStopTHost
	listenMu     sync.Mutex
	listener     net.Listener
	port         uint16
	healthServer *http.Server

	mu           sync.Mutex
	healthStatus int
	healthBody   []byte
	onHealth     func(*http.Request)

	nowMu      sync.Mutex
	clockNow   time.Time
	useFakeNow bool
	onWait     func(ctx context.Context, d time.Duration) error
	onAlive    func(ctx context.Context, pid int) (bool, error)
	spawnCalls []startRecTSpawnCall
	spawnFunc  func(exe string, env []string, logPath string) (int, error)
	sweepCalls []startRecTSweepCall
	sweepFunc  func(ctx context.Context, owner ownership.Owner)
	newGenFunc func() string
	genSeq     atomic.Int32

	logBuf bytes.Buffer
	outBuf bytes.Buffer
	errBuf bytes.Buffer
}

func startRecTNewWorld(t *testing.T, installProxy bool) *startRecTWorld {
	t.Helper()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(base, "state")
	if err := os.MkdirAll(state, 0o700); err != nil {
		t.Fatal(err)
	}
	proxyPath := filepath.Join(base, "bin", "claude-code-proxy")
	if installProxy {
		if err := os.MkdirAll(filepath.Dir(proxyPath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(proxyPath, []byte("proxy"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// The public port is reserved for the whole test, not taken from a port-zero listener: rows close this listener
	// and bind the same number again, and a number from the ephemeral range could be handed to another socket in that
	// gap. The reservation's lock is released by a cleanup registered before the one below, so the listener is closed
	// first and an explicit closeListener never gives the number up.
	port := uint16(gatewaytest.ReservePort(t, os.TempDir()))
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatalf("bind the reserved public port 127.0.0.1:%d: %v", port, err)
	}
	w := &startRecTWorld{
		t:            t,
		rootDir:      base,
		state:        state,
		proxyBinary:  proxyPath,
		executable:   startRecTExe,
		stableCmd:    startRecTStableCmd,
		version:      "1.0.0",
		environ:      []string{"KEEP_ENV=yes"},
		host:         cmdStopTNewHost(),
		listener:     ln,
		port:         port,
		healthStatus: http.StatusServiceUnavailable,
		healthBody:   []byte(`{"ok":false}`),
		clockNow:     time.Date(2026, time.November, 30, 12, 0, 0, 0, time.UTC),
	}
	srv := &http.Server{Handler: w.healthHandler()}
	w.healthServer = srv
	go func() {
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		w.closeListener()
	})
	return w
}

func (w *startRecTWorld) healthHandler() http.Handler {
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		w.mu.Lock()
		hook := w.onHealth
		status := w.healthStatus
		body := slices.Clone(w.healthBody)
		w.mu.Unlock()
		if hook != nil {
			hook(r)
		}
		if r.URL.Path != "/healthz" {
			http.NotFound(rw, r)
			return
		}
		rw.Header().Set("Content-Type", "application/json")
		rw.WriteHeader(status)
		_, _ = rw.Write(body)
	})
}

func (w *startRecTWorld) closeListener() {
	w.listenMu.Lock()
	defer w.listenMu.Unlock()
	if w.healthServer != nil {
		_ = w.healthServer.Close()
		w.healthServer = nil
	}
	if w.listener != nil {
		_ = w.listener.Close()
		w.listener = nil
	}
}

func (w *startRecTWorld) reopenListener() {
	w.t.Helper()
	w.listenMu.Lock()
	defer w.listenMu.Unlock()
	if w.listener != nil {
		return
	}
	ln, err := (&net.ListenConfig{}).Listen(w.t.Context(), "tcp4", fmt.Sprintf("127.0.0.1:%d", w.port))
	if err != nil {
		w.t.Errorf("reopen listener on 127.0.0.1:%d: %v", w.port, err)
		return
	}
	srv := &http.Server{Handler: w.healthHandler()}
	w.listener = ln
	w.healthServer = srv
	go func() {
		_ = srv.Serve(ln)
	}()
}

func (w *startRecTWorld) setHealthy(ver string, proxyRecovery bool) {
	w.mu.Lock()
	w.healthStatus = http.StatusOK
	w.healthBody = []byte(fmt.Sprintf(`{"ok":true,"supervisorVersion":%q,"proxyRecovery":%t}`, ver, proxyRecovery))
	w.mu.Unlock()
	w.reopenListener()
}

func (w *startRecTWorld) setUnhealthy() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.healthStatus = http.StatusServiceUnavailable
	w.healthBody = []byte(`{"ok":false}`)
}

func (w *startRecTWorld) recordFor(name string, pid int, token procinfo.StartToken, gen string) procinfo.Record {
	cmd := startRecTExe + " serve-shim"
	role := "supervisor"
	port := w.port
	switch name {
	case "shim":
		cmd = startRecTExe + " serve-worker"
		role = "worker"
		port = 0
	case "proxy":
		cmd = startRecTProxyExe
		role = "proxy"
		port = startRecTProxyPort
	}
	ver := w.version
	if ver == "" {
		ver = "1.0.0"
	}
	return procinfo.Record{
		PID:        pid,
		StartedAt:  procinfo.LegacyStart(startRecTBirth),
		Command:    cmd,
		Port:       port,
		StateRoot:  w.state,
		Role:       role,
		Version:    ver,
		Generation: gen,
		StartToken: token,
		Image:      startRecTImage,
	}
}

func (w *startRecTWorld) publish(name string, rec procinfo.Record) {
	w.t.Helper()
	if err := (ownership.Store{Root: w.state}).Publish(name, rec); err != nil {
		w.t.Fatalf("publish %s: %v", name, err)
	}
}

func (w *startRecTWorld) liveProc(rec procinfo.Record, onPort bool) *cmdStopTProc {
	port := uint16(0)
	if onPort {
		port = rec.Port
	}
	p := &cmdStopTProc{
		id: procinfo.Identity{
			PID:        rec.PID,
			Argv:       strings.Fields(rec.Command),
			Birth:      startRecTBirth,
			StartToken: rec.StartToken,
			Image: procinfo.ImageEvidence{
				DirectFromExecutable: true,
				Device:               startRecTImage.Device,
				Inode:                startRecTImage.Inode,
			},
		},
		port: port,
	}
	w.host.add(p)
	if onPort && port != 0 {
		w.host.hold(port, procinfo.Listener{
			State: procinfo.ListenerIdentified,
			PID:   rec.PID,
		})
	}
	return p
}

func (w *startRecTWorld) makeOurs(pid int, token procinfo.StartToken, gen, ver string, proxyRecovery bool) procinfo.Record {
	rec := w.recordFor("guardian", pid, token, gen)
	w.publish("guardian", rec)
	w.liveProc(rec, true)
	w.setHealthy(ver, proxyRecovery)
	return rec
}

func (w *startRecTWorld) makeOffPort(pid int, token procinfo.StartToken, gen string, live bool) procinfo.Record {
	rec := w.recordFor("guardian", pid, token, gen)
	w.publish("guardian", rec)
	if live {
		w.liveProc(rec, false)
	}
	return rec
}

func (w *startRecTWorld) now() time.Time {
	w.nowMu.Lock()
	defer w.nowMu.Unlock()
	if w.useFakeNow {
		return w.clockNow
	}
	return time.Now()
}

func (w *startRecTWorld) advanceClock(d time.Duration) {
	w.nowMu.Lock()
	defer w.nowMu.Unlock()
	w.useFakeNow = true
	w.clockNow = w.clockNow.Add(d)
}

func (w *startRecTWorld) gateway() launch.Gateway {
	store := ownership.Store{Root: w.state}
	files := lifecycle.Files{StateDir: w.state}
	auth := ownership.Authority{
		Records:   store,
		Processes: w.host,
		Signal:    w.host.signal,
		Legacy:    ownership.NodeGateway(startRecTThisRoot, nil),
	}
	probe := func(ctx context.Context) bool {
		url := fmt.Sprintf("http://127.0.0.1:%d/healthz", w.port)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return false
		}
		resp, err := (&http.Client{Transport: &http.Transport{Proxy: nil}}).Do(req)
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
	return launch.Gateway{
		StateDir:       w.state,
		PublicPort:     w.port,
		ProxyBinary:    w.proxyBinary,
		Executable:     w.executable,
		StableCommand:  w.stableCmd,
		Version:        w.version,
		Environ:        slices.Clone(w.environ),
		DrainTimeoutMS: w.drainMS,
		Authority:      auth,
		Lock:           lifecycle.Lock{StateDir: w.state, PID: os.Getpid(), Host: "test-host"},
		Readiness: launch.Readiness{
			Files: files,
			Probe: probe,
			Alive: func(ctx context.Context, pid int) (bool, error) {
				if w.onAlive != nil {
					return w.onAlive(ctx, pid)
				}
				return w.host.Alive(ctx, pid)
			},
			Now: w.now,
			Wait: func(ctx context.Context, d time.Duration) error {
				if w.onWait != nil {
					return w.onWait(ctx, d)
				}
				timer := time.NewTimer(min(d, 5*time.Millisecond))
				defer timer.Stop()
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-timer.C:
					return nil
				}
			},
		},
		Shim: shimstate.Reader{
			PublicPort: w.port,
			HealthPort: w.port,
			Authority:  auth,
			Processes:  w.host,
			Warn:       &w.errBuf,
		},
		Spawn: func(exe string, env []string, logPath string) (int, error) {
			w.mu.Lock()
			w.spawnCalls = append(w.spawnCalls, startRecTSpawnCall{exe: exe, env: slices.Clone(env), logPath: logPath})
			fn := w.spawnFunc
			w.mu.Unlock()
			if fn != nil {
				return fn(exe, env, logPath)
			}
			w.setHealthy(w.version, true)
			rec := w.recordFor("guardian", startRecTSpawnedPID, startRecTTokenC, "spawned-gen")
			w.liveProc(rec, true)
			w.publish("guardian", rec)
			return startRecTSpawnedPID, nil
		},
		Sweep: func(ctx context.Context, supervisor ownership.Owner) {
			w.mu.Lock()
			w.sweepCalls = append(w.sweepCalls, startRecTSweepCall{owner: supervisor})
			fn := w.sweepFunc
			w.mu.Unlock()
			if fn != nil {
				fn(ctx, supervisor)
			}
		},
		NewGeneration: func() string {
			if w.newGenFunc != nil {
				return w.newGenFunc()
			}
			n := w.genSeq.Add(1)
			return fmt.Sprintf("gen-seq-%d", n)
		},
		Log:    &w.logBuf,
		Output: &w.outBuf,
		Error:  &w.errBuf,
	}
}

func (w *startRecTWorld) start(ctx context.Context, req launch.StartRequest) (launch.Outcome, error, bool) {
	w.t.Helper()
	var out launch.Outcome
	var err error
	var panicked any
	func() {
		defer func() { panicked = recover() }()
		out, err = w.gateway().Start(ctx, req)
	}()
	if panicked != nil {
		w.t.Errorf("Gateway.Start panicked: %v", panicked)
		return launch.Outcome{}, nil, false
	}
	return out, err, true
}

func (w *startRecTWorld) events() []startRecTEvent {
	w.t.Helper()
	raw := lifecycle.Files{StateDir: w.state}.Records()
	out := make([]startRecTEvent, 0, len(raw))
	for _, r := range raw {
		var ev startRecTEvent
		if err := json.Unmarshal(r, &ev); err != nil {
			w.t.Fatalf("decode lifecycle event %s: %v", r, err)
		}
		out = append(out, ev)
	}
	return out
}

func (w *startRecTWorld) spawns() []startRecTSpawnCall {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.spawnCalls)
}

func (w *startRecTWorld) sweeps() []startRecTSweepCall {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.sweepCalls)
}

func startRecTStartDecoy(t *testing.T) *cmdStopTDecoy {
	t.Helper()
	return cmdStopTStartDecoy(t)
}

func TestStartLaunchesAndWaits(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: stopped state launches once filters spawn env and logs status then started shim": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.environ = []string{
					"NODE_CHANNEL_FD=3",
					"MODEL_GATEWAY_CONTROL_FDS=4,5",
					"MODEL_GATEWAY_WORKER_LISTENER_FD=6",
					"MODEL_GATEWAY_WORKER_DRAIN_FD=7",
					"MODEL_GATEWAY_WORKER_GENERATION=old-worker",
					"MODEL_GATEWAY_STARTUP_GENERATION=old-startup",
					"KEEP_VAR=preserve-me",
				}
				w.newGenFunc = func() string { return "fresh-gen-1" }
				if err := (lifecycle.Files{StateDir: w.state}).WriteStartupFailure(startRecTSpawnedPID, new("fresh-gen-1"), "stale failure"); err != nil {
					t.Fatal(err)
				}
				var failureClearedBeforeSpawn bool
				w.spawnFunc = func(exe string, env []string, logPath string) (int, error) {
					_, ok := (lifecycle.Files{StateDir: w.state}).StartupFailure(startRecTSpawnedPID, "")
					failureClearedBeforeSpawn = !ok
					w.setHealthy(w.version, true)
					return startRecTSpawnedPID, nil
				}

				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() unexpected err = %v", err)
				}
				want := launch.Outcome{OK: true, Started: []string{"shim"}, RecoveryAttempted: true}
				if diff := gocmp.Diff(want, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				if !failureClearedBeforeSpawn {
					t.Errorf("startup failure record was not cleared before Spawn")
				}
				spawns := w.spawns()
				if len(spawns) != 1 {
					t.Fatalf("spawn count = %d, want 1", len(spawns))
				}
				wantEnv := []string{"KEEP_VAR=preserve-me", "MODEL_GATEWAY_STARTUP_GENERATION=fresh-gen-1"}
				if diff := gocmp.Diff(wantEnv, spawns[0].env); diff != "" {
					t.Errorf("spawn env mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(filepath.Join(w.state, "logs", "guardian.log"), spawns[0].logPath); diff != "" {
					t.Errorf("spawn logPath mismatch (-want +got):\n%s", diff)
				}
				wantLog := fmt.Sprintf("shim (model router) on :%d: stopped\nstarted: shim\n", w.port)
				if diff := gocmp.Diff(wantLog, w.logBuf.String()); diff != "" {
					t.Errorf("Log mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff("", w.outBuf.String()); diff != "" {
					t.Errorf("Output mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff("", w.errBuf.String()); diff != "" {
					t.Errorf("Error mismatch (-want +got):\n%s", diff)
				}
				for _, sub := range []string{"logs", "bin"} {
					info, statErr := os.Stat(filepath.Join(w.state, sub))
					if statErr != nil || !info.IsDir() {
						t.Errorf("expected subdirectory %s to exist, err=%v", sub, statErr)
					}
				}
				evs := w.events()
				if len(evs) != 2 || evs[0].Event != "start-recovery-started" || evs[0].Component != "start" || evs[0].PID != os.Getpid() || evs[0].StartedAt == "" ||
					evs[1].Event != "start-recovery-finished" || evs[1].Component != "start" || evs[1].PID != os.Getpid() || evs[1].Outcome != "ready" {
					t.Errorf("unexpected journal events: %+v", evs)
				}
			},
		},
		"success: quiet recover suppresses status and started lines and caps timeout at 12s": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.drainMS = 60000
				w.onWait = func(context.Context, time.Duration) error {
					w.advanceClock(12 * time.Second)
					return nil
				}
				w.spawnFunc = func(string, []string, string) (int, error) {
					w.setHealthy(w.version, true)
					return startRecTSpawnedPID, nil
				}
				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "recover", Quiet: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start(recover) err = %v", err)
				}
				want := launch.Outcome{OK: true, Started: []string{"shim"}, RecoveryAttempted: true}
				if diff := gocmp.Diff(want, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff("", w.logBuf.String()); diff != "" {
					t.Errorf("quiet Log mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff("", w.outBuf.String()); diff != "" {
					t.Errorf("quiet Output mismatch (-want +got):\n%s", diff)
				}
				evs := w.events()
				if len(evs) != 2 || evs[0].Event != "recover-recovery-started" || evs[1].Event != "recover-recovery-finished" || evs[1].Outcome != "ready" {
					t.Errorf("unexpected recover journal events: %+v", evs)
				}
			},
		},
		"success: kept current healthy supervisor sweeps once prints status line only with nothing started": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				rec := w.makeOurs(startRecTGuardianPID, startRecTTokenA, startRecTGenA, w.version, true)
				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				want := launch.Outcome{OK: true}
				if diff := gocmp.Diff(want, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				if len(w.spawns()) != 0 {
					t.Errorf("kept supervisor still called Spawn")
				}
				sweeps := w.sweeps()
				if len(sweeps) != 1 || sweeps[0].owner.Class != ownership.Ours || sweeps[0].owner.Record.PID != rec.PID || sweeps[0].owner.Record.StartToken != rec.StartToken {
					t.Errorf("unexpected sweeps: %+v", sweeps)
				}
				if len(w.events()) != 0 {
					t.Errorf("kept supervisor wrote recovery events: %+v", w.events())
				}
				if strings.Contains(w.logBuf.String(), "started:") || !strings.Contains(w.logBuf.String(), "running") {
					t.Errorf("unexpected Log %q", w.logBuf.String())
				}
			},
		},
		"success: kept newer healthy supervisor prints stale session notice on Error even when quiet": {
			run: func(t *testing.T) {
				for _, quiet := range []bool{false, true} {
					w := startRecTNewWorld(t, true)
					w.version = "1.0.0"
					w.makeOurs(startRecTGuardianPID, startRecTTokenA, startRecTGenA, "2.0.0", true)
					out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "recover", Quiet: quiet})
					if !ok {
						return
					}
					if err != nil {
						t.Fatalf("quiet=%t err = %v", quiet, err)
					}
					if diff := gocmp.Diff(launch.Outcome{OK: true}, out); diff != "" {
						t.Errorf("quiet=%t Outcome mismatch (-want +got):\n%s", quiet, diff)
					}
					wantErr := "model-gateway: this session loaded 1.0.0, but the serving shim is newer (2.0.0). Reload plugins with /reload-plugins or restart Claude Code; the newer shim was left running."
					if !strings.Contains(w.errBuf.String(), wantErr) {
						t.Errorf("quiet=%t Error = %q, want %q", quiet, w.errBuf.String(), wantErr)
					}
					if diff := gocmp.Diff("", w.outBuf.String()); diff != "" {
						t.Errorf("quiet=%t stale notice leaked to Output: %s", quiet, diff)
					}
				}
			},
		},
		"success: resumed start clears stop marker only after successful launch": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				files := lifecycle.Files{StateDir: w.state}
				if err := files.Stop(); err != nil {
					t.Fatal(err)
				}
				var markerSeenInSpawn bool
				w.spawnFunc = func(string, []string, string) (int, error) {
					present, _ := files.StopMarkerPresent()
					markerSeenInSpawn = present
					w.setHealthy(w.version, true)
					return startRecTSpawnedPID, nil
				}
				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				if !markerSeenInSpawn {
					t.Errorf("stop marker was removed before Spawn completed")
				}
				if present, _ := files.StopMarkerPresent(); present {
					t.Errorf("stop marker stayed present after resumed start")
				}
				if diff := gocmp.Diff(launch.Outcome{OK: true, Started: []string{"shim"}, RecoveryAttempted: true}, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
			},
		},
		"error: unnamed operation replacement writes restart stop event and keeps RecoveryAttempted false": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.makeOurs(startRecTGuardianPID, startRecTTokenA, startRecTGenA, "0.9.0", true)
				w.host.onSignal = func(pid int, sig os.Signal) {
					if pid == startRecTGuardianPID && sig == syscall.SIGTERM {
						w.closeListener()
					}
				}
				w.spawnFunc = func(string, []string, string) (int, error) {
					w.setHealthy(w.version, true)
					return startRecTSpawnedPID, nil
				}
				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "", ResumeIntent: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				if diff := gocmp.Diff(launch.Outcome{OK: true, Started: []string{"shim"}, RecoveryAttempted: false}, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				evs := w.events()
				if len(evs) != 1 || evs[0].Event != "restart-supervisor-stop-requested" {
					t.Errorf("unnamed operation journal events = %+v, want only restart-supervisor-stop-requested", evs)
				}
			},
		},
		"error: stop marker refuses non-resumed start before proxy check or creating state subdirectories": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, false)
				files := lifecycle.Files{StateDir: w.state}
				if err := files.Stop(); err != nil {
					t.Fatal(err)
				}
				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "recover", Quiet: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() unexpected err = %v", err)
				}
				want := launch.Outcome{Reason: "gateway intentionally stopped; run start to resume"}
				if diff := gocmp.Diff(want, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				for _, sub := range []string{"logs", "bin"} {
					if _, statErr := os.Stat(filepath.Join(w.state, sub)); !errors.Is(statErr, fs.ErrNotExist) {
						t.Errorf("refused start should not create %s", sub)
					}
				}
				if len(w.spawns()) != 0 || len(w.events()) != 0 {
					t.Errorf("refused start spawned (%d) or wrote events (%d)", len(w.spawns()), len(w.events()))
				}
			},
		},
		"error: stop marker as directory fails instead of reading not stopped": {
			run: func(t *testing.T) {
				for _, resume := range []bool{false, true} {
					w := startRecTNewWorld(t, true)
					if err := os.MkdirAll(filepath.Join(w.state, "intentionally-stopped.json"), 0o700); err != nil {
						t.Fatal(err)
					}
					out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: resume})
					if !ok {
						return
					}
					if err == nil {
						t.Errorf("resume=%t: Start() err = nil, want non-nil for directory marker", resume)
					}
					if diff := gocmp.Diff(launch.Outcome{}, out); diff != "" {
						t.Errorf("resume=%t: Outcome = %+v, want zero", resume, out)
					}
					if len(w.spawns()) != 0 {
						t.Errorf("resume=%t: directory marker reached Spawn", resume)
					}
				}
			},
		},
		"error: missing proxy binary refuses before marker removal or creating dirs": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, false)
				files := lifecycle.Files{StateDir: w.state}
				if err := files.Stop(); err != nil {
					t.Fatal(err)
				}
				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				if diff := gocmp.Diff(launch.Outcome{Reason: "proxy binary missing (run setup)"}, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				if present, _ := files.StopMarkerPresent(); !present {
					t.Errorf("stop marker removed despite missing proxy refusal")
				}
				if len(w.spawns()) != 0 {
					t.Errorf("Spawn called when proxy missing")
				}
			},
		},
		"error: ticket matched startup failure file ends readiness early with verbatim message": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.newGenFunc = func() string { return "ticket-fail-gen" }
				const bindMsg = "model-gateway: shim supervisor cannot bind 127.0.0.1:18764"
				w.onWait = func(context.Context, time.Duration) error {
					t.Errorf("Wait called after failure file written; should end immediately")
					return nil
				}
				w.spawnFunc = func(string, []string, string) (int, error) {
					if err := (lifecycle.Files{StateDir: w.state}).WriteStartupFailure(startRecTSpawnedPID, new("ticket-fail-gen"), bindMsg); err != nil {
						return 0, err
					}
					return startRecTSpawnedPID, nil
				}
				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				want := launch.Outcome{Reason: bindMsg, RecoveryAttempted: true}
				if diff := gocmp.Diff(want, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				evs := w.events()
				if len(evs) != 2 || evs[1].Event != "start-recovery-finished" || evs[1].Outcome != "failed" {
					t.Errorf("unexpected journal events: %+v", evs)
				}
			},
		},
		"error: still alive launched supervisor reports still starting rather than not healthy": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.useFakeNow = true
				w.drainMS = 30000
				w.onWait = func(context.Context, time.Duration) error {
					w.advanceClock(42 * time.Second)
					return nil
				}
				w.spawnFunc = func(string, []string, string) (int, error) {
					rec := w.recordFor("guardian", startRecTSpawnedPID, startRecTTokenC, "slow-gen")
					w.liveProc(rec, false)
					return startRecTSpawnedPID, nil
				}
				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				want := launch.Outcome{
					Reason:            fmt.Sprintf("still starting after 42s; supervisor pid %d is running", startRecTSpawnedPID),
					Started:           []string{"shim"},
					StillStarting:     true,
					SupervisorPID:     startRecTSpawnedPID,
					RecoveryAttempted: true,
				}
				if diff := gocmp.Diff(want, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				evs := w.events()
				if len(evs) != 2 || evs[1].Event != "start-recovery-finished" || evs[1].Outcome != "starting" {
					t.Errorf("unexpected journal events: %+v", evs)
				}
			},
		},
		"error: invalid or empty startup generation fails before spawn and keeps marker": {
			run: func(t *testing.T) {
				for _, badGen := range []string{"", string([]byte{0xff, 0xfe})} {
					if badGen != "" && utf8.ValidString(badGen) {
						t.Fatal("test fixture requires invalid UTF-8")
					}
					w := startRecTNewWorld(t, true)
					files := lifecycle.Files{StateDir: w.state}
					if err := files.Stop(); err != nil {
						t.Fatal(err)
					}
					w.newGenFunc = func() string { return badGen }
					out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
					if !ok {
						return
					}
					if err == nil || !strings.Contains(err.Error(), "the startup generation is empty or not valid UTF-8") {
						t.Errorf("gen=%q: err = %v, want startup generation validation error", badGen, err)
					}
					if diff := gocmp.Diff(launch.Outcome{}, out); diff != "" {
						t.Errorf("gen=%q: Outcome = %+v, want zero", badGen, out)
					}
					if len(w.spawns()) != 0 {
						t.Errorf("gen=%q: Spawn called despite invalid generation", badGen)
					}
					if present, _ := files.StopMarkerPresent(); !present {
						t.Errorf("gen=%q: stop marker removed despite generation error", badGen)
					}
				}
			},
		},
		"error: nonpositive spawn pid with nil error fails before marker removal and readiness wait": {
			run: func(t *testing.T) {
				for _, badPID := range []int{0, -1} {
					w := startRecTNewWorld(t, true)
					files := lifecycle.Files{StateDir: w.state}
					if err := files.Stop(); err != nil {
						t.Fatal(err)
					}
					w.onWait = func(context.Context, time.Duration) error {
						t.Errorf("readiness Wait called after bad spawn PID %d", badPID)
						return nil
					}
					w.spawnFunc = func(string, []string, string) (int, error) { return badPID, nil }
					out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
					if !ok {
						return
					}
					if err == nil || !strings.Contains(err.Error(), "guardian launch produced no process id for "+w.executable) {
						t.Errorf("pid=%d: err = %v, want guardian launch produced no process id", badPID, err)
					}
					if diff := gocmp.Diff(launch.Outcome{RecoveryAttempted: false}, out); diff != "" {
						t.Errorf("pid=%d: unexpected Outcome mismatch (-want +got):\n%s", badPID, diff)
					}
					if present, _ := files.StopMarkerPresent(); !present {
						t.Errorf("pid=%d: stop marker removed after nonpositive pid", badPID)
					}
				}
			},
		},
		"error: separate public and worker listeners never substitute private worker health for public service": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				// Private worker HTTP listener without proxyRecovery on a distinct port; public port stays stopped.
				workerLn, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				workerSrv := &http.Server{Handler: http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
					rw.Header().Set("Content-Type", "application/json")
					_, _ = fmt.Fprintf(rw, `{"ok":true,"version":%q}`, w.version)
				})}
				go func() { _ = workerSrv.Serve(workerLn) }()
				t.Cleanup(func() { _ = workerSrv.Close() })

				w.spawnFunc = func(string, []string, string) (int, error) {
					w.setHealthy(w.version, true)
					return startRecTSpawnedPID, nil
				}
				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				if len(w.spawns()) != 1 || !out.OK || !slices.Equal(out.Started, []string{"shim"}) {
					t.Errorf("stopped public port with healthy private worker should launch once; got spawns=%d out=%+v", len(w.spawns()), out)
				}

				// Public listeners with proxyRecovery: false, missing supervisorVersion, or unparseable
				// supervisorVersion are each replaced, never kept.
				for _, tc := range []struct {
					name string
					body string
				}{
					{name: "proxyRecovery_false", body: fmt.Sprintf(`{"ok":true,"supervisorVersion":%q,"proxyRecovery":false}`, w.version)},
					{name: "missing_supervisorVersion", body: `{"ok":true,"proxyRecovery":true}`},
					{name: "unparseable_supervisorVersion", body: `{"ok":true,"supervisorVersion":"dev-snapshot","proxyRecovery":true}`},
				} {
					w2 := startRecTNewWorld(t, true)
					rec2 := w2.makeOurs(startRecTGuardianPID, startRecTTokenA, startRecTGenA, w2.version, false)
					w2.mu.Lock()
					w2.healthStatus = http.StatusOK
					w2.healthBody = []byte(tc.body)
					w2.mu.Unlock()
					w2.host.onSignal = func(pid int, sig os.Signal) {
						if pid == startRecTGuardianPID && sig == syscall.SIGTERM {
							w2.closeListener()
						}
					}
					w2.spawnFunc = func(string, []string, string) (int, error) {
						w2.setHealthy(w2.version, true)
						return startRecTSpawnedPID, nil
					}
					out2, err2, ok2 := w2.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
					if !ok2 {
						return
					}
					if err2 != nil {
						t.Fatalf("%s: Start() err = %v", tc.name, err2)
					}
					want := launch.Outcome{OK: true, Started: []string{"shim"}, RecoveryAttempted: true}
					if diff := gocmp.Diff(want, out2); diff != "" {
						t.Errorf("%s: Outcome mismatch (-want +got):\n%s", tc.name, diff)
					}
					if len(w2.spawns()) != 1 {
						t.Errorf("%s: spawns = %d, want 1", tc.name, len(w2.spawns()))
					}
					wantSigs := []cmdStopTSignal{{PID: rec2.PID, Signal: cmdStopTTerm}}
					if diff := gocmp.Diff(wantSigs, w2.host.delivered()); diff != "" {
						t.Errorf("%s: signals mismatch (-want +got):\n%s", tc.name, diff)
					}
				}
			},
		},
		"success: PreserveRunning settles Starting and WaitForRunning ignores failure record and calls Alive once on timeout": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.useFakeNow = true
				rec := w.recordFor("guardian", startRecTGuardianPID, startRecTTokenA, startRecTGenA)
				w.publish("guardian", rec)
				w.liveProc(rec, true)
				w.setUnhealthy()
				// Failure file for this existing supervisor must be ignored by nil-ticket WaitForRunning.
				if err := (lifecycle.Files{StateDir: w.state}).WriteStartupFailure(startRecTGuardianPID, new(startRecTGenA), "must be ignored"); err != nil {
					t.Fatal(err)
				}
				var waitCalls, aliveCalls int
				w.onWait = func(context.Context, time.Duration) error {
					waitCalls++
					w.advanceClock(12 * time.Second)
					return nil
				}
				w.onAlive = func(ctx context.Context, pid int) (bool, error) {
					aliveCalls++
					if pid != startRecTGuardianPID {
						t.Errorf("Alive called with pid %d, want %d", pid, startRecTGuardianPID)
					}
					return true, nil
				}
				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "ensure", Quiet: true, PreserveRunning: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				if len(w.spawns()) != 0 {
					t.Errorf("PreserveRunning WaitForRunning must never fall through to Spawn")
				}
				if aliveCalls != 1 {
					t.Errorf("WaitForRunning timeout Alive calls = %d, want 1", aliveCalls)
				}
				want := launch.Outcome{
					Reason:        fmt.Sprintf("still starting after 12s; supervisor pid %d is running", startRecTGuardianPID),
					StillStarting: true,
					SupervisorPID: startRecTGuardianPID,
					WaitCutShort:  true,
				}
				if diff := gocmp.Diff(want, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				if waitCalls == 0 {
					t.Errorf("expected readiness Wait calls during settling/WaitForRunning")
				}
				if len(w.events()) != 0 {
					t.Errorf("WaitForRunning must write no recovery events: %+v", w.events())
				}
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tt.run(t)
		})
	}
}

func TestReplaceStopsStaleSupervisor(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: older serving version stops via Authority.Stop waits port release prints Output line and spawns": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.makeOurs(startRecTGuardianPID, startRecTTokenA, startRecTGenA, "0.9.0", true)
				w.publish("shim", w.recordFor("shim", startRecTShimPID, startRecTTokenB, startRecTGenA))
				w.liveProc(w.recordFor("shim", startRecTShimPID, startRecTTokenB, startRecTGenA), false)
				w.publish("proxy", w.recordFor("proxy", startRecTProxyPID, startRecTTokenC, startRecTGenA))
				w.liveProc(w.recordFor("proxy", startRecTProxyPID, startRecTTokenC, startRecTGenA), true)

				w.host.onSignal = func(pid int, sig os.Signal) {
					if pid == startRecTGuardianPID && sig == syscall.SIGTERM {
						w.closeListener()
					}
				}
				w.spawnFunc = func(string, []string, string) (int, error) {
					w.setHealthy(w.version, true)
					return startRecTSpawnedPID, nil
				}
				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				if diff := gocmp.Diff(launch.Outcome{OK: true, Started: []string{"shim"}, RecoveryAttempted: true}, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				wantOut := fmt.Sprintf("model-gateway: stopped stale shim supervisor (PID %d).\n", startRecTGuardianPID)
				if diff := gocmp.Diff(wantOut, w.outBuf.String()); diff != "" {
					t.Errorf("Output mismatch (-want +got):\n%s", diff)
				}
				sigs := w.host.delivered()
				wantSigs := []cmdStopTSignal{
					{PID: startRecTGuardianPID, Signal: cmdStopTTerm},
					{PID: startRecTShimPID, Signal: cmdStopTTerm},
					{PID: startRecTProxyPID, Signal: cmdStopTTerm},
				}
				if diff := gocmp.Diff(wantSigs, sigs); diff != "" {
					t.Errorf("signals mismatch (-want +got):\n%s", diff)
				}
				if len(w.spawns()) != 1 {
					t.Errorf("spawns = %d, want 1", len(w.spawns()))
				}
			},
		},
		"success: quiet recover suppresses stopped stale shim supervisor Output line": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.makeOurs(startRecTGuardianPID, startRecTTokenA, startRecTGenA, "0.9.0", true)
				w.host.onSignal = func(pid int, sig os.Signal) {
					if pid == startRecTGuardianPID && sig == syscall.SIGTERM {
						w.closeListener()
					}
				}
				w.spawnFunc = func(string, []string, string) (int, error) {
					w.setHealthy(w.version, true)
					return startRecTSpawnedPID, nil
				}
				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "recover", Quiet: true})
				if !ok {
					return
				}
				if err != nil || !out.OK {
					t.Fatalf("err=%v out=%+v", err, out)
				}
				if diff := gocmp.Diff("", w.outBuf.String()); diff != "" {
					t.Errorf("quiet recover Output mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff("", w.logBuf.String()); diff != "" {
					t.Errorf("quiet recover Log mismatch (-want +got):\n%s", diff)
				}
			},
		},
		"error: stubborn stale supervisor reports ErrStillRunning without spawning and journals recovery-finished failed": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.makeOurs(startRecTGuardianPID, startRecTTokenA, startRecTGenA, "0.9.0", true)
				w.host.mu.Lock()
				w.host.procs[startRecTGuardianPID].stubborn = true
				w.host.mu.Unlock()

				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				want := launch.Outcome{
					Reason:            fmt.Sprintf("could not stop the shim supervisor on :%d (PID %d); it is still running after the stop request", w.port, startRecTGuardianPID),
					RecoveryAttempted: true,
				}
				if diff := gocmp.Diff(want, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				if len(w.spawns()) != 0 {
					t.Errorf("Spawn called after failed replace-stop")
				}
				evs := w.events()
				if len(evs) < 2 || evs[0].Event != "start-recovery-started" || evs[len(evs)-1].Event != "start-recovery-finished" || evs[len(evs)-1].Outcome != "failed" {
					t.Errorf("unexpected events: %+v", evs)
				}
			},
		},
		"error: ErrNotOwned during replace-stop never reports still running and never spawns": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.makeOurs(startRecTGuardianPID, startRecTTokenA, startRecTGenA, "0.9.0", true)
				// Replace stored record inside Authority.Stop (nth 3, after Shim.Read 1 and validation Resolve 2).
				w.host.onIdentity = func(pid, nth int) {
					if pid == startRecTGuardianPID && nth == 3 {
						w.publish("guardian", w.recordFor("guardian", startRecTReplacePID, startRecTTokenB, startRecTGenB))
					}
				}
				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				if out.OK || strings.Contains(out.Reason, "still running") || !strings.Contains(out.Reason, "could not establish the ownership") {
					t.Errorf("unexpected Outcome %+v; want unestablished ownership text without 'still running'", out)
				}
				if len(w.spawns()) != 0 || len(w.host.delivered()) != 0 {
					t.Errorf("unexpected spawns=%d signals=%d", len(w.spawns()), len(w.host.delivered()))
				}
			},
		},
		"error: unreleased port after stop reports StableCommand remedy without spawning": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.makeOurs(startRecTGuardianPID, startRecTTokenA, startRecTGenA, "0.9.0", true)
				// Keep w.listener open even after simulated guardian exits so port-release probe times out.
				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				wantReason := fmt.Sprintf("could not stop the shim supervisor on :%d (PID %d); run %q stop, then ensure", w.port, startRecTGuardianPID, w.stableCmd)
				want := launch.Outcome{Reason: wantReason, RecoveryAttempted: true}
				if diff := gocmp.Diff(want, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				if len(w.spawns()) != 0 {
					t.Errorf("Spawn called while port unreleased")
				}
				evs := w.events()
				if len(evs) < 2 || evs[len(evs)-1].Event != "start-recovery-finished" || evs[len(evs)-1].Outcome != "failed" {
					t.Errorf("unexpected events: %+v", evs)
				}
			},
		},
		"success: unowned off-port supervisor self-retires record during closed-listener wait without signal": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.useFakeNow = true
				w.onWait = func(context.Context, time.Duration) error {
					w.advanceClock(12 * time.Second)
					return nil
				}
				// Listener is closed on port (no listener holding w.port), off-port live guardian record exists.
				w.closeListener()
				exp := w.makeOffPort(startRecTGuardianPID, startRecTTokenA, startRecTGenA, true)
				// Deterministic self-removal and exit during the closed-listener wait (nth 3, after both Shim.Read calls).
				w.host.onIdentity = func(pid, nth int) {
					if pid == startRecTGuardianPID && nth == 3 {
						_, _ = (ownership.Store{Root: w.state}).RemoveIf("guardian", exp)
						w.host.exit(startRecTGuardianPID)
					}
				}
				w.spawnFunc = func(string, []string, string) (int, error) {
					w.setHealthy(w.version, true)
					return startRecTSpawnedPID, nil
				}
				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start() err = %v", err)
				}
				if !out.OK || !slices.Equal(out.Started, []string{"shim"}) {
					t.Errorf("self-retired off-port guardian during 3.4.2 wait must succeed and spawn; got %+v", out)
				}
				if len(w.host.delivered()) != 0 {
					t.Errorf("closed-listener wait must deliver zero signals, got %+v", w.host.delivered())
				}
				for _, ev := range w.events() {
					if ev.Event == "start-supervisor-stop-requested" {
						t.Errorf("closed-listener wait must not journal stop-requested, got %+v", w.events())
					}
				}
			},
		},
		"success: trailing orphan pass stops shim and proxy without touching newly published guardian": {
			run: func(t *testing.T) {
				w := startRecTNewWorld(t, true)
				w.closeListener()
				w.publish("shim", w.recordFor("shim", startRecTShimPID, startRecTTokenB, startRecTGenA))
				w.liveProc(w.recordFor("shim", startRecTShimPID, startRecTTokenB, startRecTGenA), false)
				w.publish("proxy", w.recordFor("proxy", startRecTProxyPID, startRecTTokenC, startRecTGenA))
				w.liveProc(w.recordFor("proxy", startRecTProxyPID, startRecTTokenC, startRecTGenA), true)

				newGuardian := w.recordFor("guardian", startRecTReplacePID, startRecTTokenC, startRecTGenB)
				// Publish a new guardian during shim stop without blocking on records.lock inside Stop("shim");
				// trailing orphan pass must never visit it.
				var pubOnce sync.Once
				pubStarted := make(chan struct{})
				pubDone := make(chan struct{})
				var pubErr error
				t.Cleanup(func() {
					select {
					case <-pubStarted:
						<-pubDone
					default:
					}
				})
				w.host.onSignal = func(pid int, sig os.Signal) {
					if pid == startRecTShimPID && sig == syscall.SIGTERM {
						pubOnce.Do(func() {
							close(pubStarted)
							go func() {
								defer close(pubDone)
								pubErr = (ownership.Store{Root: w.state}).Publish("guardian", newGuardian)
								if pubErr == nil {
									w.liveProc(newGuardian, false)
								}
							}()
						})
					}
				}
				w.spawnFunc = func(string, []string, string) (int, error) {
					select {
					case <-pubStarted:
						<-pubDone
					default:
						return 0, fmt.Errorf("new guardian publisher was not triggered before Spawn")
					}
					if pubErr != nil {
						return 0, pubErr
					}
					w.setHealthy(w.version, true)
					return startRecTSpawnedPID, nil
				}
				out, err, ok := w.start(t.Context(), launch.StartRequest{Operation: "start", ResumeIntent: true})
				if !ok {
					return
				}
				if err != nil || !out.OK {
					t.Fatalf("err=%v out=%+v", err, out)
				}
				for _, sig := range w.host.delivered() {
					if sig.PID == startRecTReplacePID {
						t.Errorf("trailing orphan pass signalled newly appeared guardian PID %d", startRecTReplacePID)
					}
				}
				got, readErr := (ownership.Store{Root: w.state}).Read("guardian")
				if readErr != nil || got.StartToken != newGuardian.StartToken {
					t.Errorf("newly appeared guardian record altered: got=%+v err=%v", got, readErr)
				}
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tt.run(t)
		})
	}
}

func TestStartRecoverOwnershipMatrix(t *testing.T) {
	ops := []launch.StartRequest{
		{Operation: "start", ResumeIntent: true},
		{Operation: "recover", Quiet: true},
	}
	tests := map[string]struct {
		run func(t *testing.T, req launch.StartRequest)
	}{
		"error: foreign install decoy refused without signal and survives": {
			run: func(t *testing.T, req launch.StartRequest) {
				w := startRecTNewWorld(t, true)
				decoy := startRecTStartDecoy(t)
				w.host.add(&cmdStopTProc{
					id: procinfo.Identity{
						PID:        decoy.pid(),
						Argv:       []string{"/usr/bin/node", startRecTOtherRoot + "/bin/model-gateway.js", "serve-shim"},
						Birth:      startRecTBirth,
						StartToken: startRecTTokenA,
					},
					port: w.port,
				})
				w.host.hold(w.port, procinfo.Listener{State: procinfo.ListenerIdentified, PID: decoy.pid()})

				out, err, ok := w.start(t.Context(), req)
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start(%s) err = %v", req.Operation, err)
				}
				wantReason := fmt.Sprintf("PID %d owns :%d from a different install root (%s)", decoy.pid(), w.port, startRecTOtherRoot)
				if diff := gocmp.Diff(launch.Outcome{Reason: wantReason}, out); diff != "" {
					t.Errorf("Outcome mismatch (-want +got):\n%s", diff)
				}
				if len(w.spawns()) != 0 || len(w.host.delivered()) != 0 {
					t.Errorf("foreign refusal spawned (%d) or signalled (%d)", len(w.spawns()), len(w.host.delivered()))
				}
				decoy.survived(t)
			},
		},
		"error: legacy node gateway refused without signal and survives": {
			run: func(t *testing.T, req launch.StartRequest) {
				w := startRecTNewWorld(t, true)
				decoy := startRecTStartDecoy(t)
				w.host.add(&cmdStopTProc{
					id: procinfo.Identity{
						PID:        decoy.pid(),
						Argv:       []string{"/usr/bin/node", startRecTThisRoot + "/bin/model-gateway.js", "serve-shim"},
						Birth:      startRecTBirth,
						StartToken: startRecTTokenA,
					},
					port: w.port,
				})
				w.host.hold(w.port, procinfo.Listener{State: procinfo.ListenerIdentified, PID: decoy.pid()})

				out, err, ok := w.start(t.Context(), req)
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Start(%s) err = %v", req.Operation, err)
				}
				if out.OK || out.Reason == "" || len(w.spawns()) != 0 || len(w.host.delivered()) != 0 {
					t.Errorf("legacy node not cleanly refused: out=%+v spawns=%d signals=%d", out, len(w.spawns()), len(w.host.delivered()))
				}
				decoy.survived(t)
			},
		},
		"error: unknown or port-owned holder refused and journals op-owner-unknown": {
			run: func(t *testing.T, req launch.StartRequest) {
				for _, listenerState := range []procinfo.ListenerState{procinfo.ListenerUnresolved, procinfo.ListenerUnknown} {
					w := startRecTNewWorld(t, true)
					w.host.hold(w.port, procinfo.Listener{State: listenerState})
					out, err, ok := w.start(t.Context(), req)
					if !ok {
						return
					}
					if err != nil {
						t.Fatalf("state=%v Start(%s) err = %v", listenerState, req.Operation, err)
					}
					wantReason := fmt.Sprintf(cmdStopTUnidentified, w.port, "unknown")
					if diff := gocmp.Diff(launch.Outcome{Reason: wantReason}, out); diff != "" {
						t.Errorf("state=%v Outcome mismatch (-want +got):\n%s", listenerState, diff)
					}
					if len(w.spawns()) != 0 || len(w.host.delivered()) != 0 {
						t.Errorf("state=%v refused owner spawned (%d) or signalled (%d)", listenerState, len(w.spawns()), len(w.host.delivered()))
					}
					evs := w.events()
					wantEvent := req.Operation + "-owner-unknown"
					if len(evs) != 1 || evs[0].Event != wantEvent || evs[0].Outcome != "owner-unknown" {
						t.Errorf("state=%v events = %+v, want [%s owner-unknown]", listenerState, evs, wantEvent)
					}
				}
			},
		},
		"success: unowned gone guardian record retires on Error and launches new supervisor": {
			run: func(t *testing.T, req launch.StartRequest) {
				w := startRecTNewWorld(t, true)
				// Saved before the listener closes: the readiness answer is held to the endpoint this world reserved,
				// never to whatever w.port says after the reopen.
				saved := fmt.Sprintf("127.0.0.1:%d", w.port)
				w.closeListener()
				gone := w.makeOffPort(startRecTGuardianPID, startRecTTokenA, startRecTGenA, false)
				// Every request this world's own handler serves after the launch, with the local endpoint that
				// accepted it. The launch's readiness wait is the only reader after the spawn; it may retry a probe
				// whose answer was lost, so at least one request is expected and each must have reached this
				// world's handler at the saved endpoint.
				var servedMu sync.Mutex
				var spawned bool
				var served []string
				w.mu.Lock()
				w.onHealth = func(r *http.Request) {
					local := "unknown"
					if addr, ok := r.Context().Value(http.LocalAddrContextKey).(net.Addr); ok {
						local = addr.String()
					}
					servedMu.Lock()
					defer servedMu.Unlock()
					if spawned {
						served = append(served, r.Method+" "+r.URL.Path+" at "+local)
					}
				}
				w.mu.Unlock()
				w.spawnFunc = func(string, []string, string) (int, error) {
					servedMu.Lock()
					spawned = true
					servedMu.Unlock()
					w.setHealthy(w.version, true)
					return startRecTSpawnedPID, nil
				}
				out, err, ok := w.start(t.Context(), req)
				if !ok {
					return
				}
				if err != nil || !out.OK || !slices.Equal(out.Started, []string{"shim"}) {
					t.Fatalf("Start(%s) err=%v out=%+v", req.Operation, err, out)
				}
				if n := len(w.spawns()); n != 1 {
					t.Errorf("Start(%s) spawns = %d, want exactly 1", req.Operation, n)
				}
				wantWarn := fmt.Sprintf("model-gateway: pid record guardian retired because PID %d is gone\n", gone.PID)
				if diff := gocmp.Diff(wantWarn, w.errBuf.String()); diff != "" {
					t.Errorf("Error mismatch, want only the retirement notice (-want +got):\n%s", diff)
				}
				if _, readErr := (ownership.Store{Root: w.state}).Read("guardian"); !errors.Is(readErr, fs.ErrNotExist) {
					t.Errorf("stale gone guardian record remained after retirement (err=%v)", readErr)
				}
				if len(w.host.delivered()) != 0 {
					t.Errorf("gone guardian must not be signalled: %+v", w.host.delivered())
				}
				servedMu.Lock()
				gotServed := slices.Clone(served)
				servedMu.Unlock()
				wantServed := "GET /healthz at " + saved
				if len(gotServed) == 0 || slices.ContainsFunc(gotServed, func(s string) bool { return s != wantServed }) {
					t.Errorf("readiness after the launch was not answered by this world's handler at its reserved endpoint (moved or wrong responder): got %q, want one or more requests, each %q", gotServed, wantServed)
				}
			},
		},
	}

	for name, tt := range tests {
		for _, req := range ops {
			t.Run(req.Operation+"/"+name, func(t *testing.T) {
				t.Parallel()
				tt.run(t, req)
			})
		}
	}
}

// startRecTReply is one GET of /healthz at an address as the test observed it.
type startRecTReply struct {
	Status int
	Body   string
	Err    string
}

// startRecTGetHealth makes one GET of /healthz at addr, bounded to five seconds, on a new connection without a proxy,
// and closes the response body before it returns.
func startRecTGetHealth(t *testing.T, addr string) startRecTReply {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/healthz", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := (&http.Client{Transport: &http.Transport{Proxy: nil, DisableKeepAlives: true}}).Do(req)
	if err != nil {
		return startRecTReply{Err: err.Error()}
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return startRecTReply{Status: resp.StatusCode, Err: err.Error()}
	}
	return startRecTReply{Status: resp.StatusCode, Body: string(body)}
}

// startRecTDial makes one TCP over IPv4 connect to addr, bounded to five seconds. It reports "refused" for a
// connection refusal, "connected" for a connect that succeeded, whose connection it closes, and the error's text for
// any other result.
func startRecTDial(t *testing.T, addr string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp4", addr)
	switch {
	case err == nil:
		_ = conn.Close()
		return "connected"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "refused"
	default:
		return err.Error()
	}
}

// startRecTLock reports the reservation lock of port in the lock directory every package's process tests share:
// "held", "free", or the error that kept it from being read.
func startRecTLock(port uint16) string {
	held, err := gatewaytest.PortLockHeld(os.TempDir(), int(port))
	switch {
	case err != nil:
		return "error: " + err.Error()
	case held:
		return "held"
	default:
		return "free"
	}
}

// listenAddr returns the address the world's public listener is bound to now, or "closed".
func (w *startRecTWorld) listenAddr() string {
	w.listenMu.Lock()
	defer w.listenMu.Unlock()
	if w.listener == nil {
		return "closed"
	}
	return w.listener.Addr().String()
}

// TestStartRecTWorldKeepsReservedPublicPort checks the world's public port through the close and reopen that rows
// perform: each world binds a distinct reserved number of the shared block, an explicit close keeps the reservation
// and really stops listening, and the reopen answers with the world's own handler at the address saved before the
// close, while another live world is untouched throughout.
func TestStartRecTWorldKeepsReservedPublicPort(t *testing.T) {
	tests := map[string]struct{}{
		"success: two live worlds keep distinct reserved public ports through an explicit close and reopen": {},
	}
	for name := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			type allocation struct {
				World   string
				InBlock bool
				Lock    string
			}
			type observed struct {
				World    string
				Listener string
				Reply    startRecTReply
				Lock     string
			}
			a := startRecTNewWorld(t, true)
			b := startRecTNewWorld(t, true)
			// Saved once, before any close or reopen; every later check is held to these, never to w.port.
			portA, portB := a.port, b.port
			addrA := fmt.Sprintf("127.0.0.1:%d", portA)
			addrB := fmt.Sprintf("127.0.0.1:%d", portB)
			inBlock := func(port uint16) bool {
				return gatewaytest.PortBlockFirst <= int(port) && int(port) <= gatewaytest.PortBlockLast
			}
			observe := func(world string, w *startRecTWorld, port uint16) observed {
				addr := fmt.Sprintf("127.0.0.1:%d", port)
				return observed{World: world, Listener: w.listenAddr(), Reply: startRecTGetHealth(t, addr), Lock: startRecTLock(port)}
			}
			// healthy makes the world answer with a body no other world or phase produces and returns that body.
			healthy := func(w *startRecTWorld, ver string) string {
				w.setHealthy(ver, true)
				return fmt.Sprintf(`{"ok":true,"supervisorVersion":%q,"proxyRecovery":true}`, ver)
			}

			gotAlloc := []allocation{
				{World: "A", InBlock: inBlock(portA), Lock: startRecTLock(portA)},
				{World: "B", InBlock: inBlock(portB), Lock: startRecTLock(portB)},
			}
			wantAlloc := []allocation{
				{World: "A", InBlock: true, Lock: "held"},
				{World: "B", InBlock: true, Lock: "held"},
			}
			if diff := gocmp.Diff(wantAlloc, gotAlloc); diff != "" || portA == portB {
				t.Fatalf("allocation: public ports A=%d B=%d are not two distinct numbers of the block %d-%d whose shared lock this test holds (-want +got):\n%s", portA, portB, gatewaytest.PortBlockFirst, gatewaytest.PortBlockLast, diff)
			}

			// Observed before any setter runs: setHealthy reopens a missing listener, so a constructor that bound
			// nothing, or bound elsewhere, must be caught here, while each world still serves its initial unhealthy
			// answer from the listener the constructor opened.
			gotFirst := []observed{observe("A", a, portA), observe("B", b, portB)}
			wantFirst := []observed{
				{World: "A", Listener: addrA, Reply: startRecTReply{Status: http.StatusServiceUnavailable, Body: `{"ok":false}`}, Lock: "held"},
				{World: "B", Listener: addrB, Reply: startRecTReply{Status: http.StatusServiceUnavailable, Body: `{"ok":false}`}, Lock: "held"},
			}
			if diff := gocmp.Diff(wantFirst, gotFirst); diff != "" {
				t.Fatalf("initial endpoint: a world's constructor did not leave its first listener bound to the reserved address, answering there with the initial unhealthy reply (-want +got):\n%s", diff)
			}

			bodyA := healthy(a, fmt.Sprintf("1.0.0+world-a.%d.initial", portA))
			bodyB := healthy(b, fmt.Sprintf("1.0.0+world-b.%d.initial", portB))
			gotInitial := []observed{observe("A", a, portA), observe("B", b, portB)}
			wantInitial := []observed{
				{World: "A", Listener: addrA, Reply: startRecTReply{Status: http.StatusOK, Body: bodyA}, Lock: "held"},
				{World: "B", Listener: addrB, Reply: startRecTReply{Status: http.StatusOK, Body: bodyB}, Lock: "held"},
			}
			if diff := gocmp.Diff(wantInitial, gotInitial); diff != "" {
				t.Fatalf("tagged reply: a world's listener at its reserved address does not answer with its own tagged reply (-want +got):\n%s", diff)
			}

			a.closeListener()
			if lock := startRecTLock(portA); lock != "held" {
				t.Fatalf("lost lease: after world A's explicit close the reservation of %d is %q, want held until the test ends", portA, lock)
			}
			if dial := startRecTDial(t, addrA); dial != "refused" {
				t.Fatalf("retained listener: connect to %s after world A's explicit close = %q, want refused", addrA, dial)
			}
			if diff := gocmp.Diff(wantInitial[1], observe("B", b, portB)); diff != "" {
				t.Fatalf("other world disturbed while world A is closed (-want +got):\n%s", diff)
			}

			bodyA = healthy(a, fmt.Sprintf("1.0.0+world-a.%d.reopened", portA))
			wantReopened := observed{World: "A", Listener: addrA, Reply: startRecTReply{Status: http.StatusOK, Body: bodyA}, Lock: "held"}
			if diff := gocmp.Diff(wantReopened, observe("A", a, portA)); diff != "" {
				t.Fatalf("moved or wrong responder: world A's reopened listener does not answer with its own reply at the address saved before the close (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(wantInitial[1], observe("B", b, portB)); diff != "" {
				t.Fatalf("other world disturbed after world A reopened (-want +got):\n%s", diff)
			}
		})
	}
}
