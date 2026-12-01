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

// Package serveshim runs the foreground supervisor command.
package serveshim

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/controlauth"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
	"github.com/zchee/claude-code-model-gateway/internal/workerlink"
)

// Options supplies the command's environment, home lookup, child executable, version and output streams.
type Options struct {
	Environment []string
	Home        func() (string, error)
	Executable  string
	Version     string
	Stdout      io.Writer
	Stderr      io.Writer

	// PluginRoot, RegistryDirs and ProxyPathsErr are the plugin root and the plugin registry directories that grant
	// a managed proxy its legacy authority, and the failure to resolve them. Nothing reads them yet.
	PluginRoot    string
	RegistryDirs  []string
	ProxyPathsErr error
}

// Run serves until cancellation, an orderly stop, or a startup failure.
//
// It publishes the control token and its own pid record, binds the public listener, prints exactly one readiness line
// on Stdout and starts the worker with the report and liveness pipes and the listener and drain channel it reserved
// for the worker's generation; the relay reaches the worker only through that listener. SIGTERM, SIGINT and, under the test guard,
// the fixture channel's shutdown message stop it in order: the stop is recorded, the worker is disconnected and
// awaited, then the listener closes (lib/commands.js:2547-2575,2895-2905). The supervisor answers its identity proof,
// an authenticated restart and an authenticated stop on the public listener itself; such a stop is the same ordered
// stop, and the listener closes only once the stop's answer was written or failed. Every reason to stop competes for
// one decision: the first claim decides the records and the exit status, and a failure that lost is printed once. A
// failure of the public listener is reported by the serving loop before it joins its request handlers, and that notice
// competes with the other reasons to stop from then on; a handler may still finish before the claim, a restart that
// committed before the claim is not undone, and once that notice's claim has won no restart commits. Run still returns
// only once the serving loop has joined its handlers. Run returns nil after an orderly stop and an error when the
// supervisor stops with exit status 1. It prints only non-fatal diagnostics on Stderr; the caller reports the returned
// error.
//
// Once its own pid record is committed, immediately before the readiness line, it removes the startup-failure record
// an earlier supervisor left. Every return after the startup generation is chosen writes that record once, with this
// supervisor's pid and that generation: the text of the error Run returns, a bind failure's with its remedy, or, after
// an orderly stop, the text of a listener failure that lost to it. An orderly stop without one writes nothing. Neither
// a failed removal nor a failed write stops the supervisor or changes what Run returns; each is one warning line.
func Run(ctx context.Context, opts Options) (runErr error) {
	env := newEnvironment(opts.Environment)
	stdout, stderr := writerOr(opts.Stdout), writerOr(opts.Stderr)
	resolver := paths.New(env.lookup, opts.Home, func() (string, error) {
		return "", errors.New("the supervisor does not resolve paths against a working directory")
	})
	state, err := resolver.StateDir()
	if err != nil {
		return fmt.Errorf("model-gateway: could not resolve the gateway state directory: %w", err)
	}
	if !filepath.IsAbs(state) || filepath.Clean(state) != state {
		return fmt.Errorf("model-gateway: the gateway state directory %q must be a clean absolute path", state)
	}
	if err := os.MkdirAll(filepath.Join(state, "logs"), 0o777); err != nil {
		return fmt.Errorf("model-gateway: could not create the gateway state directory: %w", err)
	}
	token, err := controlauth.EnsureToken(filepath.Join(state, "control-token"), rand.Reader)
	if err != nil {
		return fmt.Errorf("model-gateway: could not load the local control token: %w", err)
	}
	executable := opts.Executable
	if executable == "" || !filepath.IsAbs(executable) {
		return errors.New("model-gateway: the supervisor needs the absolute path of the worker executable")
	}
	publicPort, err := portSetting(config.PublicPort.Get(env.lookup), "CODEX_GATEWAY_PORT")
	if err != nil {
		return err
	}
	workerPort, err := portSetting(config.SupervisorWorkerPort(env.lookup), "CODEX_GATEWAY_WORKER_PORT")
	if err != nil {
		return err
	}
	if workerPort != 0 && workerPort == publicPort {
		return samePortError(workerPort)
	}
	// The one startup generation, for the supervisor's pid record and its identity proofs, is chosen and validated
	// before anything is bound or published.
	startupGeneration, err := startupGenerationOf(env)
	if err != nil {
		return err
	}

	s := &shim{
		lifetime: context.WithoutCancel(ctx), env: env, state: state, executable: executable, version: opts.Version, stderr: stderr,
		pid: os.Getpid(), startedAt: isoNow(), files: lifecycle.Files{StateDir: state},
		configuredPort: workerPort, fatal: make(chan error, 1), startupGeneration: startupGeneration,
		stopRequests: make(chan struct{}, 1), token: token,
	}
	// A restart candidate is judged against the stable binary under the gateway home, wherever the state directory is;
	// without a gateway home there is no stable binary.
	if home, err := resolver.GatewayHome(); err == nil {
		s.stable = filepath.Join(home, "bin", "model-gateway")
	}
	// The stop notice exists before the first task, so that every launch prepares under it.
	s.preparation()
	s.files.Record("supervisor-started", map[string]any{"component": "supervisor", "pid": s.pid, "startedAt": s.startedAt})
	exitCode := 1
	defer func() {
		s.files.Record("supervisor-exit", map[string]any{"component": "supervisor", "pid": s.pid, "startedAt": s.startedAt, "exitCode": exitCode})
	}()
	// Registered before every other cleanup of Run, so that it runs after them: the record is written once the guardian
	// record is removed and the listener closed, and before the supervisor-exit record.
	defer func() { s.recordFailure(runErr) }()

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(signals)
	fixture, err := s.watchFixtureChannel()
	if err != nil {
		return err
	}
	defer fixture.close()

	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(publicPort)))
	if err != nil {
		return s.bindFailure(ctx, resolver, publicPort, err)
	}
	defer func() { _ = listener.Close() }()
	bound := listener.Addr().(*net.TCPAddr).Port
	if workerPort == bound {
		// The public listener would relay to itself, or the worker could never bind its port.
		return samePortError(bound)
	}
	handler, err := supervisor.NewPublic(supervisor.PublicOptions{
		PublicPort: bound, Workers: relayWorkers{s}, Token: token, Version: opts.Version, SupervisorPID: s.pid,
		Lost: s.journalLost, Wait: s.waitAttempt, BeforeDrain: s.retireForDrain,
		StartupGeneration: s.startupGeneration,
	})
	if err != nil {
		return err
	}
	// The control routes are answered by the supervisor itself, outermost; every other request reaches the relay.
	gateway, err := supervisor.NewGateway(supervisor.Options{
		PublicPort: bound, Token: token, Relay: handler, Restart: s.restart, Stop: s.requestStop, StopAcknowledged: s.acknowledgeStop,
		StartupGeneration: s.startupGeneration, SignIdentity: controlauth.SignSupervisorIdentity,
	})
	if err != nil {
		return err
	}
	// Every return from here on, the failed publication's included, removes the guardian record publishSelf committed,
	// before the deferred supervisor-exit record; on the orderly path that is after conclude returned, which is after
	// the shutdown barrier and the join of every task.
	defer s.retireGuardian()
	if err := s.publishSelf(ctx, bound); err != nil {
		// A supervisor that cannot publish its own record does not serve untracked.
		return fmt.Errorf("model-gateway: shim supervisor could not publish its pid record: %w", err)
	}
	// The empty restart slot and the first launch's ticket exist before the supervisor is exposed to anything that could
	// accept a restart, so that a restart accepted from then on supersedes that ticket instead of being overwritten by
	// it. No lock is held while the readiness hook runs.
	s.mu.Lock()
	s.restartSlot = make(chan struct{}, 1)
	first := s.reserveStartLocked(true)
	s.mu.Unlock()
	if hook := hooksOf(s.lifetime).supervisorReady; hook != nil {
		hook(s)
	}

	serveCtx, stopServe := context.WithCancel(context.WithoutCancel(ctx))
	defer stopServe()
	served := make(chan error, 1)
	// The serving loop sends its listener failure here before it waits for its request handlers, so that the failure
	// can claim the stop, and end the restarts those handlers run under it, while they still run. It sends at most
	// once, into room for one, so the send never blocks, whether or not the wait still receives.
	failed := make(chan error, 1)
	go func() {
		err := supervisor.ServeNotify(serveCtx, listener, gateway, func(err error) { failed <- err })
		if hook := hooksOf(s.lifetime).serveEnded; hook != nil {
			hook(err)
		}
		served <- err
	}()
	if err := s.files.ClearStartupFailure(); err != nil {
		// A stale record that cannot be removed does not stop a supervisor that serves.
		s.runLogf("model-gateway: could not remove the earlier startup-failure record: %s\n", strings.ReplaceAll(err.Error(), "\n", "; "))
	}
	_, _ = fmt.Fprintf(stdout, "model-gateway shim supervisor listening on 127.0.0.1:%d\n", bound)
	if hook := hooksOf(s.lifetime).restartChooser; hook != nil {
		// The decision is bound to the supervisor's stop notice and never to its requester's context.
		hook(func(_ context.Context, body []byte) (workerproc.Launch, error) {
			return s.chooseRestart(s.preparation(), body)
		})
	}
	// The first launch runs as one of the supervisor's tasks, so that a stop is acted on while it is under way.
	s.tasks.Go(func() { s.startWorkerTicket(first) })

	var sel selection
	for waiting := true; waiting; {
		if hook := hooksOf(s.lifetime).waiting; hook != nil {
			hook()
		}
		select {
		case <-ctx.Done():
			sel, waiting = selection{kind: shutdownCancelled}, false
		case sig := <-signals:
			sel, waiting = selection{kind: shutdownSignal, cause: signalLabel(sig)}, false
		case stop := <-fixture.result:
			if stop {
				sel, waiting = selection{kind: shutdownSignal, cause: "fixture-shutdown"}, false
			}
		case err := <-failed:
			sel, waiting = selection{kind: shutdownListener, err: listenerStopped(err), listenerNoticed: true}, false
		case err := <-served:
			sel, waiting = selection{kind: shutdownListener, err: listenerStopped(err), listenerRead: true}, false
		case err := <-s.fatal:
			sel, waiting = selection{kind: shutdownFatal, err: err}, false
		case <-s.stopRequests:
			sel, waiting = selection{kind: shutdownControl, cause: controlStopCause}, false
		}
	}
	if hook := hooksOf(s.lifetime).selected; hook != nil {
		hook()
	}
	if err := s.conclude(sel, served, stopServe); err != nil {
		return err
	}
	exitCode = 0
	return nil
}

// conclude claims the decision for sel, carries it out, tears the listener down and returns what Run returns.
//
// The decision is the first claim's, whichever reason Run took: a reason that lost is kept and printed once and decides
// nothing. The listener's result is received exactly once, by the wait or here after the teardown, and a failure in it
// that lost is printed once. A winning control stop's answer is awaited, without a timer of Run's own, before the
// listener is torn down; the teardown waits for the serving loop, which waits for its request handlers. Only the
// winner's error is returned. The stop records finishStop writes and the lines conclude prints itself are Run's own
// and pass no write gate. The gate is closed once wait returned, unless the stop's release at its exit deadline closed
// it already; from that deadline on it refuses by its own clock check either way.
func (s *shim) conclude(sel selection, served <-chan error, stopServe func()) error {
	d, won := s.claimShutdown(sel)
	switch {
	case !won && sel.err != nil:
		// The reason Run took lost: it is kept and printed once and decides nothing.
		if sel.listenerRead {
			s.noteListener(sel.err, true)
		} else {
			s.mu.Lock()
			s.keepLossLocked(sel.err)
			s.mu.Unlock()
		}
		s.runLogf("%s", fatalLine(sel.err))
	case !won && sel.listenerRead:
		s.noteListener(nil, true)
	}
	s.finishStop()
	if d.acknowledged != nil {
		if hook := hooksOf(s.lifetime).awaitingAnswer; hook != nil {
			hook()
		}
		<-d.acknowledged
	}
	stopServe()
	switch {
	case sel.listenerNoticed:
		// The one receive from served. Its result is the failure the wait took from the notice, which the claim above
		// already accounted, as the winner or as a loss kept and printed once; it is recorded as the listener's result
		// and is no second failure.
		<-served
		s.noteListener(sel.err, false)
	case !sel.listenerRead:
		// The one receive from served that the wait did not make, nil included.
		var err error
		if got := <-served; got != nil {
			err = listenerStopped(got)
		}
		s.noteListener(err, true)
		if err != nil {
			s.runLogf("%s", fatalLine(err))
		}
	}
	s.wait()
	// Every task has ended, every exit watcher has returned or passed the deadline that bounds its join, and the stop's
	// release is disarmed or has run: the write gate closes, if that release has not closed it already, and the writers
	// it admitted are waited for, outside every lock. From here on only Run writes, outside the gate, and its
	// supervisor-exit record comes last.
	s.endTaskWrites()
	select {
	case err := <-s.fatal:
		s.mu.Lock()
		s.keepLossLocked(err)
		s.mu.Unlock()
		s.runLogf("%s", fatalLine(err))
	default:
	}
	return d.err
}

// bindFailure is the error of a public listener that could not bind port, formed as the source forms it with the
// stable command in place of the script: the code, which is the errno's symbolic name for a system error and the
// error's own text otherwise, then the remedy. Only when the code is EADDRINUSE and the listener lookup, through the
// probe the supervisor's environment configures and under ctx, identifies one holder does the remedy start with that
// holder's pid; every other lookup result leaves it out. A stable command that cannot be resolved ends the message
// after the code, without a lookup. Neither the lookup nor the resolution replaces the code.
func (s *shim) bindFailure(ctx context.Context, resolver paths.Resolver, port int, err error) error {
	code := bindCode(err)
	message := fmt.Sprintf("model-gateway: shim supervisor cannot bind 127.0.0.1:%d: %s", port, code)
	home, homeErr := resolver.GatewayHome()
	if homeErr != nil {
		return errors.New(message)
	}
	stable := filepath.Join(home, "bin", "model-gateway")
	remedy := fmt.Sprintf(`run "%s" stop, then "%s" ensure.`, stable, stable)
	if code == "EADDRINUSE" {
		if holder := procinfo.New(s.env.lookup).Listener(ctx, uint16(port)); holder.State == procinfo.ListenerIdentified && holder.PID > 0 {
			remedy = fmt.Sprintf("PID %d owns 127.0.0.1:%d; %s", holder.PID, port, remedy)
		}
	}
	return errors.New(message + "; " + remedy)
}

// recordFailure writes the startup-failure record for a Run that returns err, with the supervisor's pid and its one
// startup generation: err's text, or, when err is nil, the text of the listener failure the winning orderly decision
// kept, whether Run's wait or its teardown received it. Nothing is written when neither exists. A failed write is one
// warning line and changes nothing Run returns.
func (s *shim) recordFailure(err error) {
	if err == nil {
		s.mu.Lock()
		if d := s.shutdown; d != nil {
			err = d.listenerErr
		}
		s.mu.Unlock()
		if err == nil {
			return
		}
	}
	if werr := s.files.WriteStartupFailure(s.pid, &s.startupGeneration, err.Error()); werr != nil {
		s.runLogf("model-gateway: could not write the startup-failure record: %s\n", strings.ReplaceAll(werr.Error(), "\n", "; "))
	}
}

// startupGenerationOf returns the startup generation the environment supplies, or a fresh one, and refuses a supplied value that is not valid UTF-8.
func startupGenerationOf(env environment) (string, error) {
	g := env.startupGeneration()
	if g == nil || *g == "" {
		return newGeneration(), nil
	}
	if !utf8.ValidString(*g) {
		return "", errors.New("model-gateway: MODEL_GATEWAY_STARTUP_GENERATION is not valid UTF-8")
	}
	return *g, nil
}

func samePortError(port int) error {
	return fmt.Errorf("model-gateway: CODEX_GATEWAY_WORKER_PORT %d is the public port; the worker needs a port of its own", port)
}

func listenerStopped(err error) error {
	return fmt.Errorf("model-gateway: the public listener stopped: %w", err)
}

func writerOr(w io.Writer) io.Writer {
	if w == nil {
		return io.Discard
	}
	return w
}

func isoNow() string { return time.Now().UTC().Format("2006-01-02T15:04:05.000Z") }

func signalLabel(sig os.Signal) string {
	if sig == syscall.SIGINT {
		return "SIGINT"
	}
	return "SIGTERM"
}

func portSetting(value float64, name string) (int, error) {
	if math.IsNaN(value) || value < 0 || value > 65535 || value != math.Trunc(value) {
		return 0, fmt.Errorf("model-gateway: %s is not a valid port", name)
	}
	return int(value), nil
}

// environment is the command's environment as given; the last entry for a name wins, as in a process environment.
type environment struct {
	entries []string
	values  map[string]string
}

func newEnvironment(entries []string) environment {
	values := make(map[string]string, len(entries))
	for _, entry := range entries {
		if name, value, ok := strings.Cut(entry, "="); ok && name != "" {
			values[name] = value
		}
	}
	return environment{entries: entries, values: values}
}

func (e environment) lookup(name string) (string, bool) {
	v, ok := e.values[name]
	return v, ok
}

// guarded reports whether the test guard is active: either marker is present, whatever its value.
func (e environment) guarded() bool {
	_, sandbox := e.values["MODEL_GATEWAY_TEST_SANDBOX"]
	_, runner := e.values["NODE_TEST_CONTEXT"]
	return sandbox || runner
}

// workerEnvironment removes the fixture channel and any inherited handoff settings, then adds the worker's own: its
// reserved port, the report and liveness descriptors, the listener and drain channel descriptors and its generation.
func (e environment) workerEnvironment(port int, generation string) []string {
	drop := map[string]bool{
		"NODE_CHANNEL_FD": true, "MODEL_GATEWAY_CONTROL_FDS": true, "MODEL_GATEWAY_WORKER_GENERATION": true, "CODEX_GATEWAY_WORKER_PORT": true,
		workerlink.ListenerFDEnv: true, workerlink.DrainFDEnv: true,
	}
	out := make([]string, 0, len(e.entries)+5)
	for _, entry := range e.entries {
		if name, _, _ := strings.Cut(entry, "="); !drop[name] {
			out = append(out, entry)
		}
	}
	return append(out,
		"CODEX_GATEWAY_WORKER_PORT="+strconv.Itoa(port),
		"MODEL_GATEWAY_CONTROL_FDS="+strconv.Itoa(workerlink.ReportFD)+","+strconv.Itoa(workerlink.LivenessFD),
		workerlink.ListenerFDEnv+"="+strconv.Itoa(workerlink.ListenerFD),
		workerlink.DrainFDEnv+"="+strconv.Itoa(workerlink.DrainFD),
		"MODEL_GATEWAY_WORKER_GENERATION="+generation,
	)
}

func newGeneration() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// configureProxy validates configuration and registers an idle nonzero-port monitor before exposure.
//
// It is to validate the proxy port, refuse an unsupported managed configuration before any spawn and register the
// monitor of a nonzero port. Nothing calls it yet; until then it registers nothing and returns nil.
func (s *shim) configureProxy(opts Options) error { return nil }

// startProxyTicks elects the tick barrier's closer and launches the caller only if startup still owns it.
//
// It is to start the recovery ticks of a registered monitor once the supervisor is ready. Nothing calls it yet;
// until then it does nothing.
func (s *shim) startProxyTicks(interval time.Duration) {}

// runProxyTicks recovers immediately and on interval ticks until the registered caller context ends.
//
// It is to run the monitor's recovery at once and then at interval. Nothing calls it yet; until then it does nothing.
func (s *shim) runProxyTicks(ctx context.Context, interval time.Duration) {}
