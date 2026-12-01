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
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/cli"
	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/controlauth"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

const (
	// stopRespawnTHelper selects the child helper registered in TestGatewayFixtureHelper.
	stopRespawnTHelper = "stop-respawn-helper"
	// stopRespawnTModeInitialHold parks the first serve-shim worker start on BeforeExec and Started under the fence.
	stopRespawnTModeInitialHold = "hold-initial-start"
	// stopRespawnTModeRefusalHold parks the crash-replacement serve-shim MarkerRefused callback under the fence.
	stopRespawnTModeRefusalHold = "hold-marker-refusal"
	// stopRespawnTFixtureLimit matches RunFixtureWithin's maximum allowed lifetime bound.
	stopRespawnTFixtureLimit = 30 * time.Second
	// stopRespawnTHeldTimeout bounds any helper-side fence hold if the parent exits early.
	stopRespawnTHeldTimeout = 25 * time.Second
	// stopRespawnTWait bounds each synchronous step inside a row.
	stopRespawnTWait = 20 * time.Second
	// stopRespawnTPoll sets the polling interval when awaiting kernel or file transitions.
	stopRespawnTPoll = 10 * time.Millisecond
	// stopRespawnTProxyBinary names the expected proxy basename checked by ownership evidence.
	stopRespawnTProxyBinary = "claude-code-proxy"
	// stopRespawnTReadPrefix is the prefix printed by serve-shim once its listener is bound.
	stopRespawnTReadPrefix = "model-gateway shim supervisor listening on 127.0.0.1:"
	// stopRespawnTEventsFD and stopRespawnTGateFD follow gatewaytest's reserved FD 3 sandbox directory descriptor.
	stopRespawnTEventsFD = 4
	stopRespawnTGateFD   = 5
)

type stopRespawnTHelperEvent struct {
	Phase   string `json:"phase"`
	Attempt int    `json:"attempt,omitzero"`
	PID     int    `json:"pid,omitzero"`
	Port    uint16 `json:"port,omitzero"`
	Status  int    `json:"status,omitzero"`
}

// stopRespawnTRunHelper dispatches child helper modes registered under TestGatewayFixtureHelper.
func stopRespawnTRunHelper(t testing.TB, args []string) {
	if len(args) == 0 {
		t.Fatal("stop-respawn helper requires a mode argument")
	}
	switch args[0] {
	case "serve-shim":
		stopRespawnTRunShim(t, args[1:])
	case "proxy":
		stopRespawnTRunProxy(t)
	default:
		t.Fatalf("unknown stop-respawn helper mode %q", args[0])
	}
}

// stopRespawnTRunShim runs the production serve-shim CLI in a helper child with synchronous fence phase IPC.
func stopRespawnTRunShim(t testing.TB, args []string) {
	if len(args) != 2 {
		t.Fatalf("serve-shim helper requires worker executable and hold mode, got %q", args)
	}
	workerExe, mode := args[0], args[1]
	eventF := os.NewFile(stopRespawnTEventsFD, "stoprespawn-events")
	gateF := os.NewFile(stopRespawnTGateFD, "stoprespawn-gate")
	if eventF == nil || gateF == nil {
		t.Fatal("missing event or gate descriptor in serve-shim helper")
	}
	defer func() { _ = eventF.Close() }()
	defer func() { _ = gateF.Close() }()

	// serveshim.publishSelf reads os.Args directly when recording guardian.pid.json Command; normalize it before RunProcess.
	origArgs := os.Args
	os.Args = []string{origArgs[0], "serve-shim"}
	t.Cleanup(func() { os.Args = origArgs })

	var sendMu sync.Mutex
	sendEvent := func(ev stopRespawnTHelperEvent) {
		data, err := json.Marshal(ev)
		if err != nil {
			t.Errorf("marshal helper event: %v", err)
			return
		}
		sendMu.Lock()
		defer sendMu.Unlock()
		if _, err := eventF.Write(append(data, '\n')); err != nil {
			t.Errorf("write helper event: %v", err)
		}
	}
	sendEvent(stopRespawnTHelperEvent{Phase: "shim-ready", PID: os.Getpid()})

	gateLines := make(chan string, 8)
	go func() {
		defer close(gateLines)
		scanner := bufio.NewScanner(gateF)
		for scanner.Scan() {
			gateLines <- scanner.Text()
		}
	}()
	waitGate := func(want string) {
		timer := time.NewTimer(stopRespawnTHeldTimeout)
		defer timer.Stop()
		for {
			select {
			case line, ok := <-gateLines:
				if !ok || line == want {
					return
				}
			case <-timer.C:
				t.Errorf("serve-shim helper fence hold timed out waiting for %q", want)
				return
			}
		}
	}

	var attemptMu sync.Mutex
	attempts := 0
	currentAttempt := 0

	observeFence := func(phase serveshim.WorkerStartFencePhase, pid int) {
		switch phase {
		case serveshim.WorkerStartFenceBeforeExec:
			attemptMu.Lock()
			attempts++
			attempt := attempts
			currentAttempt = attempt
			attemptMu.Unlock()
			sendEvent(stopRespawnTHelperEvent{Phase: "before-exec", Attempt: attempt, PID: pid})
			if mode == stopRespawnTModeInitialHold && attempt == 1 {
				waitGate("release-before-exec")
			}
		case serveshim.WorkerStartFenceStarted:
			attemptMu.Lock()
			attempt := currentAttempt
			attemptMu.Unlock()
			sendEvent(stopRespawnTHelperEvent{Phase: "started", Attempt: attempt, PID: pid})
			if mode == stopRespawnTModeInitialHold && attempt == 1 {
				waitGate("release-started")
			}
		case serveshim.WorkerStartFenceMarkerRefused:
			attemptMu.Lock()
			attempt := attempts + 1
			attemptMu.Unlock()
			sendEvent(stopRespawnTHelperEvent{Phase: "marker-refused", Attempt: attempt, PID: pid})
			if mode == stopRespawnTModeRefusalHold {
				waitGate("release-marker-refusal")
			}
		}
	}

	envValues := map[string]string{}
	for _, entry := range os.Environ() {
		if k, v, ok := strings.Cut(entry, "="); ok {
			envValues[k] = v
		}
	}
	process := cli.Process{
		Lookup: func(key string) (string, bool) {
			v, ok := envValues[key]
			return v, ok
		},
		Environ:    os.Environ,
		Home:       os.UserHomeDir,
		Executable: func() (string, error) { return workerExe, nil },
		Exit:       os.Exit,
		Cwd: func() (string, error) {
			dir, err := os.Getwd()
			if err != nil {
				return "", err
			}
			return filepath.EvalSymlinks(dir)
		},
		ObserveWorkerStartFence: observeFence,
	}

	status := cli.RunProcess(os.Args, os.Stdin, os.Stdout, os.Stderr, process)
	sendEvent(stopRespawnTHelperEvent{Phase: "run-exit", Status: status})
	if status != 0 {
		t.Fatalf("serve-shim helper exited with status %d", status)
	}
}

// stopRespawnTRunProxy runs a waitable loopback-listening proxy stand-in for recorded-stop verification.
func stopRespawnTRunProxy(t testing.TB) {
	eventF := os.NewFile(stopRespawnTEventsFD, "stoprespawn-proxy-events")
	if eventF == nil {
		t.Fatal("missing event descriptor in proxy helper")
	}
	defer func() { _ = eventF.Close() }()

	ctx, stopSignals := signal.NotifyContext(t.Context(), syscall.SIGTERM, syscall.SIGINT)
	defer stopSignals()

	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy helper listen: %v", err)
	}
	defer func() { _ = listener.Close() }()

	port := uint16(listener.Addr().(*net.TCPAddr).Port)
	data, err := json.Marshal(stopRespawnTHelperEvent{Phase: "proxy-ready", PID: os.Getpid(), Port: port})
	if err != nil {
		t.Fatalf("marshal proxy-ready event: %v", err)
	}
	if _, err := eventF.Write(append(data, '\n')); err != nil {
		t.Fatalf("write proxy-ready event: %v", err)
	}

	stdinClosed := make(chan struct{})
	go func() {
		defer close(stdinClosed)
		_, _ = io.Copy(io.Discard, os.Stdin)
	}()

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()

	timer := time.NewTimer(stopRespawnTHeldTimeout)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-stdinClosed:
	case <-timer.C:
		t.Error("proxy helper timed out waiting for shutdown signal")
	}
}

// stopRespawnTParseWorkerEnvEntries parses generation and worker port from NUL-delimited environment entries.
func stopRespawnTParseWorkerEnvEntries(entries [][]byte) (generation string, port uint16, ok bool, err error) {
	var hasGen, hasPort bool
	for _, entry := range entries {
		if len(entry) == 0 {
			continue
		}
		k, v, cut := bytes.Cut(entry, []byte{'='})
		if !cut {
			continue
		}
		switch string(k) {
		case "MODEL_GATEWAY_WORKER_GENERATION":
			generation = string(v)
			hasGen = true
		case "CODEX_GATEWAY_WORKER_PORT":
			n, parseErr := strconv.ParseUint(string(v), 10, 16)
			if parseErr != nil || n == 0 {
				return "", 0, false, fmt.Errorf("invalid worker port %q: %w", v, parseErr)
			}
			port = uint16(n)
			hasPort = true
		}
	}
	if !hasGen || !hasPort || generation == "" {
		return "", 0, false, nil
	}
	return generation, port, true, nil
}

type stopRespawnTSignalRecord struct {
	PID    int
	Signal string
}

type stopRespawnTOrderEntry struct {
	Kind string
	PID  int
}

// stopRespawnTObserver forwards Processes and Signal calls against the real probe and records timeline order.
type stopRespawnTObserver struct {
	probe    procinfo.Probe
	shimPID  int
	proxyPID int
	proxyCmd string

	mu             sync.Mutex
	allowed        map[int]procinfo.StartToken
	evidenceCount  int
	signals        []stopRespawnTSignalRecord
	timeline       []stopRespawnTOrderEntry
	violations     []string
	listenerParked bool
	onFirstListen  func()
	parkedCh       chan struct{}
	unparkCh       chan struct{}
	parkOnce       sync.Once
}

func stopRespawnTNewObserver(probe procinfo.Probe, proxyPID int, proxyCmd string, proxyToken procinfo.StartToken) *stopRespawnTObserver {
	return &stopRespawnTObserver{
		probe:    probe,
		proxyPID: proxyPID,
		proxyCmd: proxyCmd,
		allowed:  map[int]procinfo.StartToken{proxyPID: proxyToken},
		parkedCh: make(chan struct{}),
		unparkCh: make(chan struct{}),
	}
}

func (o *stopRespawnTObserver) allow(pid int, token procinfo.StartToken) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.allowed[pid] = token
}

func (o *stopRespawnTObserver) armFirstListenerPark(fn func()) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.listenerParked = true
	o.onFirstListen = fn
}

func (o *stopRespawnTObserver) unparkListener() {
	select {
	case <-o.unparkCh:
	default:
		close(o.unparkCh)
	}
}

func (o *stopRespawnTObserver) productionShape(pid int, argv []string) []string {
	if len(argv) < 4 || argv[1] != "-test.run=^TestGatewayFixtureHelper$" || argv[2] != "--" || !strings.HasPrefix(argv[3], "--gatewaytest-helper=") {
		return argv
	}
	o.mu.Lock()
	shimPID, proxyPID, proxyCmd := o.shimPID, o.proxyPID, o.proxyCmd
	o.mu.Unlock()
	if pid == shimPID && len(argv) >= 5 && argv[4] == "serve-shim" {
		return []string{argv[0], "serve-shim"}
	}
	if pid == proxyPID {
		return []string{proxyCmd}
	}
	return argv
}

func (o *stopRespawnTObserver) noteEvidence() {
	o.mu.Lock()
	o.evidenceCount++
	o.mu.Unlock()
}

func (o *stopRespawnTObserver) evidenceCalls() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.evidenceCount
}

func (o *stopRespawnTObserver) Identity(ctx context.Context, pid int) (procinfo.Identity, error) {
	o.noteEvidence()
	id, err := o.probe.Identity(ctx, pid)
	id.Argv = o.productionShape(pid, id.Argv)
	return id, err
}

func (o *stopRespawnTObserver) Table(ctx context.Context) (map[int]procinfo.Identity, error) {
	o.noteEvidence()
	table, err := o.probe.Table(ctx)
	for pid, row := range table {
		row.Argv = o.productionShape(pid, row.Argv)
		table[pid] = row
	}
	return table, err
}

func (o *stopRespawnTObserver) Alive(ctx context.Context, pid int) (bool, error) {
	o.noteEvidence()
	return o.probe.Alive(ctx, pid)
}

func (o *stopRespawnTObserver) ListenerEvidence(ctx context.Context, port uint16) (procinfo.Listener, error) {
	o.noteEvidence()
	o.mu.Lock()
	shouldPark := o.listenerParked
	hook := o.onFirstListen
	o.mu.Unlock()
	if shouldPark {
		o.parkOnce.Do(func() {
			if hook != nil {
				hook()
			}
			close(o.parkedCh)
			select {
			case <-o.unparkCh:
			case <-ctx.Done():
			}
		})
	}
	if err := ctx.Err(); err != nil {
		return procinfo.Listener{State: procinfo.ListenerTimedOut}, err
	}
	return o.probe.ListenerEvidence(ctx, port)
}

// deliverSignal validates that id names an owned process with a matching start token, logs the delivery, and sends sig.
func (o *stopRespawnTObserver) deliverSignal(_ context.Context, id procinfo.Identity, sig os.Signal) error {
	sysSig, ok := sig.(syscall.Signal)
	if !ok {
		return fmt.Errorf("unexpected non-syscall signal %T", sig)
	}
	o.mu.Lock()
	wantToken, known := o.allowed[id.PID]
	shimPID, proxyPID := o.shimPID, o.proxyPID
	if !known || id.StartToken == "" || id.StartToken != wantToken {
		o.violations = append(o.violations, fmt.Sprintf("signal %v to unowned or mismatched identity PID %d (token=%q)", sig, id.PID, id.StartToken))
		o.mu.Unlock()
		return fmt.Errorf("refusing to signal unowned PID %d", id.PID)
	}
	component := "worker"
	switch id.PID {
	case shimPID:
		component = "guardian"
	case proxyPID:
		component = "proxy"
	}
	o.signals = append(o.signals, stopRespawnTSignalRecord{PID: id.PID, Signal: sig.String()})
	o.timeline = append(o.timeline, stopRespawnTOrderEntry{Kind: "signal:" + component, PID: id.PID})
	o.mu.Unlock()
	return unix.Kill(id.PID, sysSig)
}

func (o *stopRespawnTObserver) stopSelf(ctx context.Context, port uint16, token string) (int, error) {
	o.mu.Lock()
	o.timeline = append(o.timeline, stopRespawnTOrderEntry{Kind: "stop-self", PID: o.shimPID})
	o.mu.Unlock()
	pid, err := ownership.StopSelf(ctx, port, token)
	o.mu.Lock()
	o.timeline = append(o.timeline, stopRespawnTOrderEntry{Kind: "stop-self-done", PID: pid})
	o.mu.Unlock()
	return pid, err
}

func (o *stopRespawnTObserver) snapshot() (signals []stopRespawnTSignalRecord, timeline []stopRespawnTOrderEntry, violations []string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.signals), slices.Clone(o.timeline), slices.Clone(o.violations)
}

type stopRespawnTChild struct {
	t      *testing.T
	stdinW *os.File
	gateW  *os.File
	events <-chan stopRespawnTHelperEvent
	stdout bytes.Buffer
	stderr bytes.Buffer
	outMu  sync.Mutex
	done   <-chan error
	join   func() error
	pid    int
}

func (c *stopRespawnTChild) stdoutString() string {
	c.outMu.Lock()
	defer c.outMu.Unlock()
	return c.stdout.String()
}

func (c *stopRespawnTChild) stderrString() string {
	c.outMu.Lock()
	defer c.outMu.Unlock()
	return c.stderr.String()
}

type stopRespawnTLockedWriter struct {
	mu *sync.Mutex
	b  *bytes.Buffer
}

func (w stopRespawnTLockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.Write(p)
}

func (c *stopRespawnTChild) sendGate(msg string) {
	c.t.Helper()
	if c.gateW == nil {
		return
	}
	if _, err := io.WriteString(c.gateW, msg+"\n"); err != nil {
		c.t.Fatalf("fixture error: send gate message %q: %v", msg, err)
	}
}

func (c *stopRespawnTChild) nextEvent(phase string) stopRespawnTHelperEvent {
	c.t.Helper()
	timer := time.NewTimer(stopRespawnTWait)
	defer timer.Stop()
	for {
		select {
		case ev, ok := <-c.events:
			if !ok {
				c.t.Fatalf("helper event stream closed before phase %q (stderr=%q)", phase, c.stderrString())
			}
			if ev.Phase == phase {
				return ev
			}
			if ev.Phase == "before-exec" && phase != "before-exec" {
				c.t.Fatalf("unexpected extra before-exec event %+v while waiting for %q", ev, phase)
			}
		case <-timer.C:
			c.t.Fatalf("timed out waiting for helper event phase %q (stdout=%q, stderr=%q)", phase, c.stdoutString(), c.stderrString())
		}
	}
}

type stopRespawnTRig struct {
	t            *testing.T
	home         string
	state        string
	root         *os.Root
	token        string
	probe        procinfo.Probe
	trial        *gatewaytest.NativeTrial
	proxy        *stopRespawnTChild
	proxyPort    uint16
	proxyCmd     string
	shim         *stopRespawnTChild
	shimPort     uint16
	guardian     procinfo.Record
	obs          *stopRespawnTObserver
	gw           launch.Gateway
	logBuf       bytes.Buffer
	outBuf       bytes.Buffer
	errBuf       bytes.Buffer
	spareDone    chan struct{}
	spareStop    context.CancelFunc
	sparePeerPID int
	spareErr     error
}

func stopRespawnTSetup(t *testing.T, mode string) *stopRespawnTRig {
	t.Helper()
	image := os.Getenv(gatewaytest.NativeImageKey)
	if image == "" {
		t.Fatalf("infrastructure: %s is missing; run the process tier through make", gatewaytest.NativeImageKey)
	}
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	state, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	stage := filepath.Join(home, "stage")
	for _, dir := range []string{stage, filepath.Join(state, "logs")} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	root, err := os.OpenRoot(state)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })

	token, err := controlauth.EnsureToken(filepath.Join(state, "control-token"), rand.Reader)
	if err != nil {
		t.Fatalf("fixture error: control token: %v", err)
	}
	trial, err := gatewaytest.PrepareNativeWorker(gatewaytest.NewEnv(home, nil, nil, map[string]string{gatewaytest.NativeImageKey: image}), stage, 1, 2)
	if err != nil {
		t.Fatalf("fixture error: PrepareNativeWorker: %v", err)
	}
	t.Cleanup(func() {
		if err := trial.Close(); err != nil {
			t.Errorf("fixture error: close trial: %v", err)
		}
	})
	workerPath, err := trial.VerifiedPath()
	if err != nil {
		t.Fatalf("fixture error: VerifiedPath: %v", err)
	}

	probe := procinfo.New(func(key string) (string, bool) {
		return "30000", key == "CODEX_GATEWAY_PROBE_TIMEOUT_MS"
	})

	rig := &stopRespawnTRig{t: t, home: home, state: state, root: root, token: token, probe: probe, trial: trial}
	rig.proxy = stopRespawnTStartChild(t, gatewaytest.NewEnv(home, nil, nil, nil), false, "proxy")
	readyEv := rig.proxy.nextEvent("proxy-ready")
	if readyEv.PID <= 0 || readyEv.Port == 0 {
		t.Fatalf("invalid proxy-ready event: %+v", readyEv)
	}
	rig.proxy.pid = readyEv.PID
	rig.proxyPort = readyEv.Port
	rig.publishProxyRecord(readyEv.PID, readyEv.Port)

	shimEnv := gatewaytest.NewEnv(home, nil, nil, map[string]string{
		"MODEL_GATEWAY_STATE_DIR":                  state,
		"CODEX_GATEWAY_PORT":                       "0",
		"CODEX_GATEWAY_PROXY_RECOVERY_INTERVAL_MS": "250",
	})
	rig.shim = stopRespawnTStartChild(t, shimEnv, true, "serve-shim", workerPath, mode)
	shimReadyEv := rig.shim.nextEvent("shim-ready")
	if shimReadyEv.PID <= 0 {
		t.Fatalf("invalid shim-ready event: %+v", shimReadyEv)
	}
	rig.shim.pid = shimReadyEv.PID
	rig.handleVersionTicket()

	rig.shimPort = rig.waitShimReady()
	rig.guardian = rig.waitGuardianRecord(rig.shim.pid)
	rig.obs.shimPID = rig.shim.pid
	rig.obs.allow(rig.shim.pid, rig.guardian.StartToken)

	host, err := os.Hostname()
	if err != nil || host == "" {
		t.Fatalf("fixture error: os.Hostname: %v (%q)", err, host)
	}
	authority := ownership.Authority{
		Records:   ownership.Store{Root: state},
		Processes: rig.obs,
		Probe:     &probe,
		Signal:    rig.obs.deliverSignal,
	}
	rig.gw = launch.Gateway{
		StateDir:   state,
		PublicPort: rig.shimPort,
		Authority:  authority,
		Lock:       lifecycle.Lock{StateDir: state, PID: os.Getpid(), Host: host},
		StopSelf:   rig.obs.stopSelf,
		Shim:       shimstate.Reader{Authority: authority, Processes: authority.Processes, PublicPort: rig.shimPort, HealthPort: rig.shimPort, Warn: &rig.errBuf},
		Log:        &rig.logBuf,
		Output:     &rig.outBuf,
		Error:      &rig.errBuf,
	}
	return rig
}

func stopRespawnTStartChild(t *testing.T, env gatewaytest.Environment, withGate bool, args ...string) *stopRespawnTChild {
	t.Helper()
	cmd, err := env.HelperCommand(t, stopRespawnTHelper, args...)
	if err != nil {
		t.Fatalf("HelperCommand(%q): %v", args, err)
	}
	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	eventR, eventW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	extraFiles := []*os.File{eventW}
	var gateR, gateW *os.File
	if withGate {
		gateR, gateW, err = os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		extraFiles = append(extraFiles, gateR)
	}

	child := &stopRespawnTChild{t: t, stdinW: stdinW, gateW: gateW}
	cmd.Stdin = stdinR
	cmd.Stdout = stopRespawnTLockedWriter{mu: &child.outMu, b: &child.stdout}
	cmd.Stderr = stopRespawnTLockedWriter{mu: &child.outMu, b: &child.stderr}
	cmd.ExtraFiles = extraFiles

	events := make(chan stopRespawnTHelperEvent, 16)
	child.events = events
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		defer close(events)
		scanner := bufio.NewScanner(eventR)
		for scanner.Scan() {
			var ev stopRespawnTHelperEvent
			if err := json.Unmarshal(scanner.Bytes(), &ev); err != nil {
				t.Errorf("unmarshal helper event %q: %v", scanner.Text(), err)
				return
			}
			events <- ev
		}
	}()

	done := make(chan error, 1)
	child.done = done
	go func() {
		err := env.RunFixtureWithin(cmd, stopRespawnTFixtureLimit)
		_ = eventW.Close()
		if gateR != nil {
			_ = gateR.Close()
		}
		done <- err
	}()

	child.join = sync.OnceValue(func() error { return <-done })
	t.Cleanup(func() {
		if gateW != nil {
			_ = gateW.Close()
		}
		_ = stdinW.Close()
		_ = child.join()
		_ = stdinR.Close()
		_ = eventR.Close()
		<-readDone
	})

	return child
}

func (r *stopRespawnTRig) publishProxyRecord(pid int, port uint16) {
	r.t.Helper()
	id, err := r.probe.Identity(r.t.Context(), pid)
	if err != nil {
		r.t.Fatalf("sample proxy identity: %v", err)
	}
	if id.StartToken == "" || id.Birth.IsZero() {
		r.t.Fatalf("proxy identity missing token or birth: %+v", id)
	}
	r.proxyCmd = filepath.Join(filepath.Dir(id.Image.Path), stopRespawnTProxyBinary)
	rec := procinfo.Record{
		PID:        pid,
		Command:    r.proxyCmd,
		StartedAt:  procinfo.LegacyStart(id.Birth),
		Role:       "proxy",
		StateRoot:  r.state,
		Generation: "stoprespawn-proxy-gen",
		Port:       port,
		Version:    "1.0.0",
		Image:      id.Image.Image,
		StartToken: id.StartToken,
	}
	if _, err := (ownership.Store{Root: r.state}).PublishContext(r.t.Context(), "proxy", rec); err != nil {
		r.t.Fatalf("publish proxy record: %v", err)
	}
	r.obs = stopRespawnTNewObserver(r.probe, pid, r.proxyCmd, id.StartToken)
}

func (r *stopRespawnTRig) handleVersionTicket() {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(r.t.Context(), stopRespawnTWait)
	defer cancel()
	peer, err := r.trial.AcceptLaunch(ctx, gatewaytest.NativeVersion, 0)
	if err != nil {
		r.t.Fatalf("fixture error: AcceptLaunch version: %v", err)
	}
	defer func() { _ = peer.Close() }()
	if err := peer.Admit(peer.PID()); err != nil {
		r.t.Fatalf("fixture error: admit version command: %v", err)
	}
	if err := peer.ReadAnnounce(ctx); err != nil {
		r.t.Fatalf("fixture error: version announcement: %v", err)
	}
	if err := peer.RequestVersion(ctx); err != nil {
		r.t.Fatalf("fixture error: request version: %v", err)
	}
	if err := peer.Acknowledge(ctx); err != nil {
		r.t.Fatalf("fixture error: acknowledge version: %v", err)
	}
}

func (r *stopRespawnTRig) waitShimReady() uint16 {
	r.t.Helper()
	timer := time.NewTimer(stopRespawnTWait)
	defer timer.Stop()
	ticker := time.NewTicker(stopRespawnTPoll)
	defer ticker.Stop()
	for {
		out := r.shim.stdoutString()
		if _, after, ok := strings.Cut(out, stopRespawnTReadPrefix); ok {
			if line, _, hasNL := strings.Cut(after, "\n"); hasNL {
				p, err := strconv.ParseUint(strings.TrimSpace(line), 10, 16)
				if err != nil || p == 0 {
					r.t.Fatalf("invalid serve-shim readiness line %q: %v", out, err)
				}
				return uint16(p)
			}
		}
		select {
		case <-timer.C:
			r.t.Fatalf("timed out waiting for serve-shim readiness (stdout=%q, stderr=%q)", out, r.shim.stderrString())
		case <-ticker.C:
		}
	}
}

func (r *stopRespawnTRig) waitGuardianRecord(shimPID int) procinfo.Record {
	r.t.Helper()
	store := ownership.Store{Root: r.state}
	timer := time.NewTimer(stopRespawnTWait)
	defer timer.Stop()
	ticker := time.NewTicker(stopRespawnTPoll)
	defer ticker.Stop()
	for {
		rec, err := store.ReadContext(r.t.Context(), "guardian")
		if err == nil && rec.PID == shimPID && rec.StartToken != "" {
			id, idErr := r.probe.Identity(r.t.Context(), shimPID)
			if idErr == nil && id.StartToken == rec.StartToken && procinfo.LegacyStart(id.Birth) == rec.StartedAt {
				return rec
			}
		}
		select {
		case <-timer.C:
			r.t.Fatalf("timed out waiting for guardian record for PID %d", shimPID)
		case <-ticker.C:
		}
	}
}

func (r *stopRespawnTRig) markerPresent() (bool, error) {
	return (lifecycle.Files{StateDir: r.state}).StopMarkerPresent()
}

func (r *stopRespawnTRig) assertMarker(want bool, label string) {
	r.t.Helper()
	present, err := r.markerPresent()
	if err != nil {
		r.t.Fatalf("%s: inspect stop marker: %v", label, err)
	}
	if present != want {
		r.t.Fatalf("%s: stop marker present = %v, want %v", label, present, want)
	}
}

func (r *stopRespawnTRig) assertFenceHeld(want bool, label string) {
	r.t.Helper()
	held, err := markTFenceHeld(r.state)
	if err != nil {
		r.t.Fatalf("%s: probe worker-start.lock: %v", label, err)
	}
	if held != want {
		r.t.Fatalf("%s: worker-start.lock held = %v, want %v", label, held, want)
	}
}

func (r *stopRespawnTRig) awaitWatchedContention() {
	r.t.Helper()
	fence, err := lifecycle.NewStartFence(r.state)
	if err != nil {
		r.t.Fatalf("NewStartFence: %v", err)
	}
	ctx, cancel := context.WithTimeout(r.t.Context(), stopRespawnTWait)
	defer cancel()
	waited := make(chan struct{})
	var once sync.Once
	release, acquireErr := markTAcquireWatched(ctx, fence, func() {
		once.Do(func() { close(waited) })
		cancel()
	})
	if release != nil {
		_ = release()
		r.t.Fatal("markTAcquireWatched acquired worker-start.lock unexpectedly while helper held it")
	}
	select {
	case <-waited:
	default:
		r.t.Fatalf("expected EWOULDBLOCK contention on worker-start.lock, got err=%v", acquireErr)
	}
}

func (r *stopRespawnTRig) waitLifecycleLockHeld(stopDone <-chan struct{}) {
	r.t.Helper()
	timer := time.NewTimer(stopRespawnTWait)
	defer timer.Stop()
	ticker := time.NewTicker(stopRespawnTPoll)
	defer ticker.Stop()
	for {
		if _, err := r.root.Lstat("lifecycle.lock"); err == nil {
			r.assertFenceHeld(true, "while controller holds lifecycle lock")
			r.assertMarker(false, "while controller contends on worker-start.lock")
			if got := r.obs.evidenceCalls(); got != 0 {
				r.t.Fatalf("controller made %d evidence calls before worker-start.lock released", got)
			}
			return
		}
		select {
		case <-stopDone:
			r.t.Fatal("Gateway.Stop returned while worker-start.lock was still held")
		case <-timer.C:
			r.t.Fatal("timed out waiting for Gateway.Stop to enter lifecycle.lock contention")
		case <-ticker.C:
		}
	}
}

func (r *stopRespawnTRig) admitWorkerZero(workerPID int) (*gatewaytest.NativePeer, string) {
	r.t.Helper()
	timer := time.NewTimer(stopRespawnTWait)
	defer timer.Stop()
	ticker := time.NewTicker(stopRespawnTPoll)
	defer ticker.Stop()
	var gen string
	var port uint16
	for {
		var ok bool
		var err error
		gen, port, ok, err = stopRespawnTWorkerEnv(workerPID)
		if err != nil {
			r.t.Fatalf("read worker PID %d environment: %v", workerPID, err)
		}
		if ok {
			break
		}
		select {
		case <-timer.C:
			r.t.Fatalf("timed out reading environment for worker PID %d", workerPID)
		case <-ticker.C:
		}
	}

	ctx, cancel := context.WithTimeout(r.t.Context(), stopRespawnTWait)
	defer cancel()
	peer, err := r.trial.AcceptLaunch(ctx, gatewaytest.NativeWorker, 0)
	if err != nil {
		r.t.Fatalf("fixture error: AcceptLaunch worker 0: %v", err)
	}
	r.t.Cleanup(func() { _ = peer.Close() })
	if peer.PID() != workerPID {
		r.t.Fatalf("AcceptLaunch worker 0 PID = %d, want %d", peer.PID(), workerPID)
	}
	id := gatewaytest.NativeWorkerID{Generation: gen, PID: workerPID, Port: port}
	if err := peer.AdmitWorker(ctx, id, gatewaytest.NativeExitAfterTERM, r.token); err != nil {
		r.t.Fatalf("fixture error: AdmitWorker: %v", err)
	}
	ev, err := peer.ReadWorkerEvent(ctx)
	if err != nil {
		r.t.Fatalf("fixture error: ReadWorkerEvent ready: %v", err)
	}
	wantReady := gatewaytest.NativeWorkerEvent{Kind: gatewaytest.NativeWorkerReady, Generation: gen, PID: workerPID, Sequence: 1}
	if diff := gocmp.Diff(wantReady, ev); diff != "" {
		r.t.Fatalf("worker ready event mismatch (-want +got):\n%s", diff)
	}
	return peer, gen
}

func (r *stopRespawnTRig) waitWorkerRecordsAndBirth(workerPID int) procinfo.Identity {
	r.t.Helper()
	store := ownership.Store{Root: r.state}
	births := workerproc.Births{Root: r.state}
	timer := time.NewTimer(stopRespawnTWait)
	defer timer.Stop()
	ticker := time.NewTicker(stopRespawnTPoll)
	defer ticker.Stop()
	for {
		workerID, idErr := r.probe.Identity(r.t.Context(), workerPID)
		rec, recErr := store.ReadContext(r.t.Context(), "shim")
		stored, birthErr := births.Read(r.t.Context())
		events, jErr := cmdStopTReadJournal(r.root)
		hasStarted := jErr == nil && slices.ContainsFunc(events, func(e cmdStopTEvent) bool {
			return e.Event == "worker-started" && e.Child != nil && e.Child.PID == workerPID
		})
		hasBirth := birthErr == nil && idErr == nil && workerID.StartToken != "" && slices.ContainsFunc(stored, func(s workerproc.Stored) bool {
			return s.Err == nil && s.Birth.PID == workerPID && s.Birth.StartToken == workerID.StartToken &&
				s.Birth.Parent.PID == r.shim.pid && s.Birth.Parent.StartToken == r.guardian.StartToken
		})
		if hasStarted && hasBirth && recErr == nil && rec.PID == workerPID && rec.StartToken == workerID.StartToken {
			r.obs.allow(workerPID, workerID.StartToken)
			return workerID
		}
		select {
		case <-timer.C:
			r.t.Fatalf("timed out waiting for worker %d record, birth, and journal entry", workerPID)
		case <-ticker.C:
		}
	}
}

func (r *stopRespawnTRig) armSpareWorkerTicket() {
	ctx, cancel := context.WithCancel(r.t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		peer, err := r.trial.AcceptLaunch(ctx, gatewaytest.NativeWorker, 1)
		if peer != nil {
			r.sparePeerPID = peer.PID()
			_ = peer.Close()
		}
		r.spareErr = err
	}()
	r.spareCtxCancel(cancel, done)
}

func (r *stopRespawnTRig) spareCtxCancel(cancel context.CancelFunc, done chan struct{}) {
	r.spareStop = cancel
	r.spareDone = done
	r.t.Cleanup(func() {
		cancel()
		timer := time.NewTimer(stopRespawnTWait)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			r.t.Error("spare AcceptLaunch did not return after cleanup cancel")
		}
	})
}

func (r *stopRespawnTRig) verifySpareUnusedAfterShimExit() {
	r.t.Helper()
	select {
	case <-r.spareDone:
		r.t.Fatalf("spare worker launch returned before cancellation (peerPID=%d, err=%v)", r.sparePeerPID, r.spareErr)
	default:
	}
	r.spareStop()
	timer := time.NewTimer(stopRespawnTWait)
	defer timer.Stop()
	select {
	case <-r.spareDone:
		if r.sparePeerPID != 0 || r.spareErr == nil || (!errors.Is(r.spareErr, context.Canceled) && !errors.Is(r.spareErr, os.ErrDeadlineExceeded)) {
			r.t.Fatalf("spare worker launch ticket failed with peerPID=%d, err=%v instead of clean cancellation (possible rogue start)", r.sparePeerPID, r.spareErr)
		}
	case <-timer.C:
		r.t.Fatal("timed out waiting for spare AcceptLaunch cancellation")
	}
}

func (r *stopRespawnTRig) startStop() (<-chan struct{}, <-chan error, <-chan string) {
	done := make(chan struct{})
	errCh := make(chan error, 1)
	textCh := make(chan string, 1)
	ctx, cancel := context.WithTimeout(r.t.Context(), stopRespawnTWait)
	r.t.Cleanup(func() {
		r.obs.unparkListener()
		cancel()
		timer := time.NewTimer(stopRespawnTWait)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			r.t.Error("Gateway.Stop did not return after test cleanup cancellation")
		}
	})
	go func() {
		defer close(done)
		text, err := r.gw.Stop(ctx)
		textCh <- text
		errCh <- err
	}()
	return done, errCh, textCh
}

func (r *stopRespawnTRig) waitProcessDead(pid int, label string) {
	r.t.Helper()
	timer := time.NewTimer(stopRespawnTWait)
	defer timer.Stop()
	ticker := time.NewTicker(stopRespawnTPoll)
	defer ticker.Stop()
	for {
		alive, err := r.probe.Alive(r.t.Context(), pid)
		if err == nil && !alive {
			return
		}
		select {
		case <-timer.C:
			r.t.Fatalf("%s: PID %d still alive at timeout", label, pid)
		case <-ticker.C:
		}
	}
}

func (r *stopRespawnTRig) waitWorkerExitJournal(workerPID int) {
	r.t.Helper()
	timer := time.NewTimer(stopRespawnTWait)
	defer timer.Stop()
	ticker := time.NewTicker(stopRespawnTPoll)
	defer ticker.Stop()
	for {
		events, err := cmdStopTReadJournal(r.root)
		if err == nil && slices.ContainsFunc(events, func(e cmdStopTEvent) bool {
			return e.Event == "worker-exit" && e.Child != nil && e.Child.PID == workerPID
		}) {
			return
		}
		select {
		case <-timer.C:
			r.t.Fatalf("timed out waiting for worker-exit journal entry for PID %d", workerPID)
		case <-ticker.C:
		}
	}
}

func (r *stopRespawnTRig) verifyCommonPostStop(workerPID int, expectNoWorkerRequest bool) {
	r.t.Helper()
	r.assertMarker(true, "after Gateway.Stop")
	for _, name := range []string{"guardian", "shim", "proxy"} {
		_, err := r.root.Lstat(name + ".pid.json")
		if !errors.Is(err, fs.ErrNotExist) {
			r.t.Errorf("record %s.pid.json after stop err=%v, want absent", name, err)
		}
	}
	births, err := (workerproc.Births{Root: r.state}).Read(r.t.Context())
	if err != nil {
		r.t.Errorf("read birth directory after stop: %v", err)
	} else if len(births) != 0 {
		r.t.Errorf("expected all worker birth records retired after stop, got %+v", births)
	}
	if err := r.shim.join(); err != nil {
		r.t.Fatalf("serve-shim exit err=%v (stderr=%q)", err, r.shim.stderrString())
	}
	if err := r.proxy.join(); err != nil {
		r.t.Fatalf("proxy exit err=%v (stderr=%q)", err, r.proxy.stderrString())
	}
	r.verifySpareUnusedAfterShimExit()

	events, err := cmdStopTReadJournal(r.root)
	if err != nil {
		r.t.Fatalf("read final journal: %v", err)
	}
	var startedPIDs []int
	var exitPIDs []int
	shimReqIdx, proxyReqIdx, supStopIdx := -1, -1, -1
	for i, ev := range events {
		switch ev.Event {
		case "worker-started":
			if ev.Child != nil {
				startedPIDs = append(startedPIDs, ev.Child.PID)
			}
		case "worker-exit":
			if ev.Child != nil {
				exitPIDs = append(exitPIDs, ev.Child.PID)
			}
		case "stop-supervisor-stop-requested":
			if supStopIdx < 0 {
				supStopIdx = i
			}
		case "stop-shim-stop-requested":
			shimReqIdx = i
		case "stop-proxy-stop-requested":
			proxyReqIdx = i
		}
	}
	if diff := gocmp.Diff([]int{workerPID}, startedPIDs); diff != "" {
		r.t.Errorf("worker-started PIDs mismatch (-want +got):\n%s", diff)
	}
	if diff := gocmp.Diff([]int{workerPID}, exitPIDs); diff != "" {
		r.t.Errorf("worker-exit PIDs mismatch (-want +got):\n%s", diff)
	}
	if supStopIdx < 0 {
		r.t.Errorf("missing stop-supervisor-stop-requested journal entry in %+v", events)
	}
	if expectNoWorkerRequest && shimReqIdx >= 0 {
		r.t.Errorf("unexpected stop-shim-stop-requested journal entry at %d after worker %d was already gone", shimReqIdx, workerPID)
	}
	if proxyReqIdx < 0 {
		r.t.Errorf("missing stop-proxy-stop-requested journal entry in %+v", events)
	}
	if supStopIdx >= 0 && proxyReqIdx >= 0 && supStopIdx >= proxyReqIdx {
		r.t.Errorf("stop-supervisor-stop-requested (%d) must precede stop-proxy-stop-requested (%d)", supStopIdx, proxyReqIdx)
	}
	if shimReqIdx >= 0 && proxyReqIdx >= 0 && shimReqIdx > proxyReqIdx {
		r.t.Errorf("stop-shim-stop-requested (%d) appeared after stop-proxy-stop-requested (%d)", shimReqIdx, proxyReqIdx)
	}
	if supStopIdx >= 0 && shimReqIdx >= 0 && shimReqIdx < supStopIdx {
		r.t.Errorf("stop-shim-stop-requested (%d) appeared before stop-supervisor-stop-requested (%d)", shimReqIdx, supStopIdx)
	}

	signals, timeline, violations := r.obs.snapshot()
	if len(violations) != 0 {
		r.t.Errorf("signal observer violations: %v", violations)
	}
	if !slices.Contains(signals, stopRespawnTSignalRecord{PID: r.proxy.pid, Signal: syscall.SIGTERM.String()}) {
		r.t.Errorf("expected SIGTERM delivered to proxy PID %d; got %+v", r.proxy.pid, signals)
	}
	if expectNoWorkerRequest {
		for _, s := range signals {
			if s.PID == workerPID {
				r.t.Errorf("unexpected controller signal %+v delivered to already-dead worker PID %d", s, workerPID)
			}
		}
	}
	supIdx, workerSigIdx, proxySigIdx := -1, -1, -1
	for i, entry := range timeline {
		switch entry.Kind {
		case "signal:guardian", "stop-self":
			if supIdx < 0 {
				supIdx = i
			}
		case "signal:worker":
			if workerSigIdx < 0 {
				workerSigIdx = i
			}
		case "signal:proxy":
			proxySigIdx = i
		}
	}
	if supIdx < 0 || proxySigIdx < 0 || proxySigIdx <= supIdx {
		r.t.Errorf("expected supervisor stop before proxy SIGTERM in timeline %+v", timeline)
	}
	if expectNoWorkerRequest && workerSigIdx >= 0 {
		r.t.Errorf("unexpected controller worker signal in timeline %+v after worker %d was already gone", timeline, workerPID)
	}
	if workerSigIdx >= 0 && (workerSigIdx <= supIdx || workerSigIdx >= proxySigIdx) {
		r.t.Errorf("expected controller worker signal strictly between supervisor (%d) and proxy (%d) in timeline %+v", supIdx, proxySigIdx, timeline)
	}
}

func TestStopPreventsWorkerRespawn(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: worker start holding fence finishes admission before marker publication and teardown": {
			run: runStopPreventsRespawnInitialHold,
		},
		"success: published stop marker refuses crash replacement after original worker exit": {
			run: runStopPreventsRespawnMarkerRefusal,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			tt.run(t)
		})
	}
}

func runStopPreventsRespawnInitialHold(t *testing.T) {
	rig := stopRespawnTSetup(t, stopRespawnTModeInitialHold)
	evBefore := rig.shim.nextEvent("before-exec")
	if evBefore.Attempt != 1 {
		t.Fatalf("expected initial before-exec attempt 1, got %+v", evBefore)
	}
	rig.assertMarker(false, "while before-exec holds fence")
	rig.assertFenceHeld(true, "while before-exec holds fence")
	rig.awaitWatchedContention()

	stopDone, stopErrCh, stopTextCh := rig.startStop()
	rig.waitLifecycleLockHeld(stopDone)

	rig.shim.sendGate("release-before-exec")
	evStarted := rig.shim.nextEvent("started")
	workerPID := evStarted.PID
	if workerPID <= 0 {
		t.Fatalf("expected positive worker PID in started event, got %+v", evStarted)
	}
	rig.assertMarker(false, "while started holds fence")
	rig.assertFenceHeld(true, "while started holds fence")
	if got := rig.obs.evidenceCalls(); got != 0 {
		t.Fatalf("expected 0 controller evidence calls while started holds fence, got %d", got)
	}

	var parkedEvidenceErr string
	rig.obs.armFirstListenerPark(func() {
		present, err := rig.markerPresent()
		if err != nil {
			parkedEvidenceErr = fmt.Sprintf("inspect stop marker at first evidence call: %v", err)
			return
		}
		if !present {
			parkedEvidenceErr = "stop marker absent at controller first evidence call"
			return
		}
		sigs, _, _ := rig.obs.snapshot()
		if len(sigs) != 0 {
			parkedEvidenceErr = fmt.Sprintf("controller sent signals %+v before classification", sigs)
		}
	})

	rig.shim.sendGate("release-started")
	parkTimer := time.NewTimer(stopRespawnTWait)
	defer parkTimer.Stop()
	select {
	case <-rig.obs.parkedCh:
	case <-parkTimer.C:
		t.Fatal("timed out waiting for Gateway.Stop to park at first evidence call")
	}
	if parkedEvidenceErr != "" {
		t.Fatal(parkedEvidenceErr)
	}

	_, _ = rig.admitWorkerZero(workerPID)
	_ = rig.waitWorkerRecordsAndBirth(workerPID)
	rig.armSpareWorkerTicket()
	rig.obs.unparkListener()

	waitStopTimer := time.NewTimer(stopRespawnTWait)
	defer waitStopTimer.Stop()
	select {
	case <-stopDone:
	case <-waitStopTimer.C:
		t.Fatal("timed out waiting for Gateway.Stop to complete")
	}
	if err := <-stopErrCh; err != nil {
		t.Fatalf("Gateway.Stop() err = %v, want nil (out=%q err=%q)", err, rig.outBuf.String(), rig.errBuf.String())
	}
	if text := <-stopTextCh; text != "" {
		t.Fatalf("Gateway.Stop() text = %q, want empty", text)
	}

	rig.waitProcessDead(workerPID, "after controller stop")
	rig.waitWorkerExitJournal(workerPID)
	rig.verifyCommonPostStop(workerPID, false)
}

func runStopPreventsRespawnMarkerRefusal(t *testing.T) {
	rig := stopRespawnTSetup(t, stopRespawnTModeRefusalHold)
	_ = rig.shim.nextEvent("before-exec")
	evStarted := rig.shim.nextEvent("started")
	workerPID := evStarted.PID
	if workerPID <= 0 {
		t.Fatalf("expected positive worker PID in started event, got %+v", evStarted)
	}
	peer, workerGen := rig.admitWorkerZero(workerPID)
	_ = rig.waitWorkerRecordsAndBirth(workerPID)
	rig.armSpareWorkerTicket()

	var parkedEvidenceErr string
	rig.obs.armFirstListenerPark(func() {
		present, err := rig.markerPresent()
		if err != nil {
			parkedEvidenceErr = fmt.Sprintf("inspect stop marker at first evidence call: %v", err)
			return
		}
		if !present {
			parkedEvidenceErr = "stop marker absent at controller first evidence call"
			return
		}
		sigs, timeline, _ := rig.obs.snapshot()
		if len(sigs) != 0 || len(timeline) != 0 {
			parkedEvidenceErr = fmt.Sprintf("controller acted before classification: signals=%+v timeline=%+v", sigs, timeline)
		}
	})

	stopDone, stopErrCh, stopTextCh := rig.startStop()
	parkTimer := time.NewTimer(stopRespawnTWait)
	defer parkTimer.Stop()
	select {
	case <-rig.obs.parkedCh:
	case <-parkTimer.C:
		t.Fatal("timed out waiting for Gateway.Stop to park at first public-port evidence call")
	}
	if parkedEvidenceErr != "" {
		t.Fatal(parkedEvidenceErr)
	}

	ctx, cancel := context.WithTimeout(t.Context(), stopRespawnTWait)
	defer cancel()
	if err := peer.ExitWorker(ctx, workerGen, rig.token, 0); err != nil {
		t.Fatalf("fixture error: ExitWorker: %v", err)
	}
	evExiting, err := peer.ReadWorkerEvent(ctx)
	if err != nil {
		t.Fatalf("fixture error: ReadWorkerEvent exiting: %v", err)
	}
	if evExiting.Kind != gatewaytest.NativeWorkerExiting {
		t.Fatalf("worker exit ack event = %+v, want NativeWorkerExiting", evExiting)
	}
	rig.waitProcessDead(workerPID, "after voluntary worker exit")
	rig.waitWorkerExitJournal(workerPID)

	evRefused := rig.shim.nextEvent("marker-refused")
	if evRefused.PID != 0 || evRefused.Attempt != 2 {
		t.Fatalf("unexpected marker-refused event: %+v", evRefused)
	}
	rig.assertFenceHeld(true, "while MarkerRefused holds worker-start.lock")
	sigs, timeline, _ := rig.obs.snapshot()
	if len(sigs) != 0 || len(timeline) != 0 {
		t.Fatalf("controller acted before marker refusal release: signals=%+v timeline=%+v", sigs, timeline)
	}

	rig.shim.sendGate("release-marker-refusal")
	rig.obs.unparkListener()

	waitStopTimer := time.NewTimer(stopRespawnTWait)
	defer waitStopTimer.Stop()
	select {
	case <-stopDone:
	case <-waitStopTimer.C:
		t.Fatal("timed out waiting for Gateway.Stop to complete")
	}
	if err := <-stopErrCh; err != nil {
		t.Fatalf("Gateway.Stop() err = %v, want nil (out=%q err=%q)", err, rig.outBuf.String(), rig.errBuf.String())
	}
	if text := <-stopTextCh; text != "" {
		t.Fatalf("Gateway.Stop() text = %q, want empty", text)
	}

	rig.verifyCommonPostStop(workerPID, true)
}
