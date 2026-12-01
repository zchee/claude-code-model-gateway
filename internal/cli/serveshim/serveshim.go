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
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/controlauth"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
	"github.com/zchee/claude-code-model-gateway/internal/workerlink"
)

// WorkerStartFencePhase identifies the phase of a worker start-fence attempt reported to ObserveWorkerStartFence.
type WorkerStartFencePhase uint8

const (
	// WorkerStartFenceBeforeExec is reported synchronously under the start fence immediately before invoking the
	// child start function, with PID zero.
	WorkerStartFenceBeforeExec WorkerStartFencePhase = iota + 1
	// WorkerStartFenceStarted is reported synchronously under the start fence only when the child start succeeded,
	// with the child process ID.
	WorkerStartFenceStarted
	// WorkerStartFenceMarkerRefused is reported synchronously under the start fence immediately before returning
	// the stop-marker refusal, with PID zero.
	WorkerStartFenceMarkerRefused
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
	// a managed proxy its legacy authority, and the failure to resolve them. A caller may leave the roots empty, which
	// grants no legacy authority. Only a managed proxy, with a nonzero proxy port outside shadow mode, needs them:
	// ProxyPathsErr refuses its start then, and is ignored otherwise.
	PluginRoot    string
	RegistryDirs  []string
	ProxyPathsErr error

	// ObserveWorkerStartFence, when non-nil, is called synchronously under the worker start fence without the
	// supervisor mutex held.
	ObserveWorkerStartFence func(WorkerStartFencePhase, int)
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
//
// From readiness until the stop, on the proxy recovery interval and whether or not proxy management is enabled, it
// restores its own pid record when that record is missing, differs, or is a readable regular file whose bytes are not
// a valid record; a record it cannot read and an entry that is not a regular file are left in place. A restoration
// that cannot be written stops the supervisor with exit status 1, unless a decision to stop was already made, which
// prevails. Any other failure to reconcile the record is one warning line per distinct condition, for at most 64
// conditions, and one summary line when a further one occurs. The stop prevents new restorations; one already under
// way finishes, and the reconciliation ends before the record is retired. An interval too large for a timer gives the
// 5000 ms cadence and one warning line.
//
// Once its own pid record is committed and before it serves, it validates the proxy port, in shadow mode too. A
// nonzero port gets a proxy recovery monitor: managed outside shadow mode, where an unsupported system or a failure to
// resolve the plugin paths stops the supervisor before any proxy starts, and unmanaged in shadow mode, where it only
// probes. After readiness and the first worker's scheduling it recovers the proxy at once and then on the recovery
// interval, and prints a recovery that failed for another reason than the stop as one line with its time. Every stop
// ends the proxy before it releases the worker's disconnect: it stops the monitor and every proxy this supervisor
// started within one deadline, 18 s after the stop reached the proxy. A proxy stop that cannot be completed by then
// is journaled once, before the worker is released, and makes the run fail: an orderly stop returns what is known of
// the proxy's pid record, and any other failure is returned as it was, with the proxy's one warning line printed.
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
		stopRequests: make(chan struct{}, 1), token: token, observeWorkerStartFence: opts.ObserveWorkerStartFence,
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
	// The proxy is configured before anything is exposed; a configuration it refuses is a startup failure after the
	// guardian record was committed, which the deferred retirement removes.
	if err := s.configureProxy(opts); err != nil {
		return err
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
	// The recovery cadence is calculated once per run, and every recovery task of the run uses this one value.
	recovery, replaced := recoveryInterval(config.ProxyRecovery.Get(env.lookup))
	if replaced {
		s.runLogf("model-gateway: CODEX_GATEWAY_PROXY_RECOVERY_INTERVAL_MS is too large; using %d ms\n", recovery.Milliseconds())
	}
	if s.guardian != nil {
		// The reconciliation runs on the stop notice, whether or not proxy management is enabled; the stop ends it and
		// conclude joins it with every other task, before the deferred retirement removes the record.
		expected, stopping := *s.guardian, s.preparation()
		s.tasks.Go(func() { s.reconcileGuardian(stopping, expected, recovery) })
	}
	if hook := hooksOf(s.lifetime).restartChooser; hook != nil {
		// The decision is bound to the supervisor's stop notice and never to its requester's context.
		hook(func(_ context.Context, body []byte) (workerproc.Launch, error) {
			return s.chooseRestart(s.preparation(), body)
		})
	}
	// The first launch runs as one of the supervisor's tasks, so that a stop is acted on while it is under way.
	s.tasks.Go(func() { s.startWorkerTicket(first) })
	// The proxy's recovery starts only once the supervisor is ready and its first worker is scheduled, on the same
	// cadence as the guardian's reconciliation but on its own context and barrier.
	s.startProxyTicks(recovery)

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
// winner's error is returned, or, after an orderly winner, the proxy stop's failure when it could not be completed;
// after any other winner that failure is printed once instead, and the winner's error is returned. The stop records
// finishStop writes and the lines conclude prints itself are Run's own and pass no write gate. The gate is closed once
// wait returned, unless the stop's release at its exit deadline closed it already; from that deadline on it refuses by
// its own clock check either way.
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
	if f := d.proxyFailure; f != nil {
		if d.err == nil {
			return f
		}
		s.runLogf("%s", fatalLine(f))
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

// guardianRestoreFailed formats the error Run returns when a required repair of its own pid record could not be
// written, around the store's error.
const guardianRestoreFailed = "model-gateway: the supervisor could not restore its pid record: %w"

// errStoreWritesRefused is the refusal of one record-store mutation of a task, made at its admission once the stop has
// begun or the write gate refuses: that mutation does not happen. It says nothing about mutations of the same store
// operation that were admitted and committed before it.
var errStoreWritesRefused = errors.New("model-gateway: the supervisor is stopping and refused a process record change")

// guardianConditionLimit is how many distinct failure conditions of the reconciliation are reported in one run.
const guardianConditionLimit = 64

// reconcileGuardian keeps the supervisor's own pid record equal to expected, the record publishSelf committed, until
// ctx, the stop notice, ends; every is the recovery cadence.
//
// On each tick it reconciles the record through the record store, which reads it once under its lock and replaces it
// only when it is missing, differs from expected in any field, or is a readable regular file whose bytes do not decode
// to a valid record; a failed read and an entry that is not a regular file are left as they are. An equal or a replaced
// record prints nothing, also when the store repaired only the decimal mirror. A replacement that could not be written
// is fatal: it is handed to Run's shutdown decision and the task ends; a decision that was already made prevails, and
// the failure is then kept as a loss. Every other failure, a mirror that could not be written after the record was
// replaced included, is reported once per distinct condition (see guardianConditions), at most for
// guardianConditionLimit conditions in a run. An outcome the stop caused, the end of the lock wait or a mutation
// refused at its admission, is silent and ends the task. The stop prevents new mutations; a file operation admitted
// before it finishes. Each mutation of the store, the creation of a missing lock file and each replacement of the
// record or of its mirror, is admitted on its own; the store's lookups and its lock wait run outside any admission,
// and an admitted replacement covers the whole atomic replacement, from its staged file to its rename and the cleanup
// of stale staged files of the same destination.
func (s *shim) reconcileGuardian(ctx context.Context, expected procinfo.Record, every time.Duration) {
	store := ownership.Store{Root: s.state, AdmitMutation: s.admitStoreMutation}
	conditions := guardianConditions{seen: map[[sha256.Size]byte]struct{}{}}
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		_, err := store.Reconcile(ctx, "guardian", expected)
		switch {
		case err == nil:
		case errors.Is(err, errStoreWritesRefused) || ctx.Err() != nil && errors.Is(err, ctx.Err()):
			// Checked before the repair error: the store reports a refused replacement as a repair it could not write.
			return
		case errors.Is(err, ownership.ErrRepair):
			s.failGuardian(fmt.Errorf(guardianRestoreFailed, err))
			return
		default:
			conditions.report(s, err)
		}
	}
}

// admitStoreMutation admits one imminent mutation of the record store for a task whose action context is ctx, and
// returns its release, which the store calls once the mutation returned. It refuses once the write gate refuses or ctx
// has ended: the store's file operations under its lock do not watch ctx, so the stop prevents new mutations here. It
// takes only the write gate's mutex.
func (s *shim) admitStoreMutation(ctx context.Context) (release func(), err error) {
	leave, ok := s.beginTaskWrite()
	if !ok {
		return nil, errStoreWritesRefused
	}
	if err := ctx.Err(); err != nil {
		leave()
		return nil, fmt.Errorf("%w: %w", errStoreWritesRefused, err)
	}
	return leave, nil
}

// failGuardian hands the reconciliation's fatal error to Run as fail does, and prints it with guardianLine when
// another failure is already pending, so that the line is admitted only once it can be written.
func (s *shim) failGuardian(err error) {
	select {
	case s.fatal <- err:
	default:
		s.mu.Lock()
		s.keepLossLocked(err)
		s.mu.Unlock()
		s.guardianLine(fatalLine(err))
	}
}

// guardianLine writes one line of the reconciliation on stderr with one Write call. The line's bytes are prepared
// first; then it waits for the serialization of stderr and takes the write gate's admission only then, directly before
// the write: a line that waited while the gate stopped admitting is not written. A write that was admitted finishes;
// its result is not examined.
func (s *shim) guardianLine(line string) {
	s.writeStderr([]byte(line), true)
}

// guardianConditions reports each distinct failure condition of the reconciliation once. A condition is identified by
// conditionKey, not by the error's text, so that a failure whose text names a randomly named staged file is one
// condition however often it recurs. The first guardianConditionLimit conditions are kept for the whole run and none
// is evicted; the first condition beyond them prints one summary line, and nothing is reported after it. Only the
// reconciliation task's goroutine uses it.
type guardianConditions struct {
	seen       map[[sha256.Size]byte]struct{}
	suppressed bool
}

// report prints err once for its condition, as the error's own text on one line.
func (c *guardianConditions) report(s *shim, err error) {
	if c.suppressed {
		return
	}
	key := conditionKey(err)
	if _, ok := c.seen[key]; ok {
		return
	}
	if len(c.seen) >= guardianConditionLimit {
		c.suppressed = true
		s.guardianLine(fmt.Sprintf("model-gateway: the supervisor reported %d distinct failures to reconcile its pid record; further ones are not reported\n", guardianConditionLimit))
		return
	}
	c.seen[key] = struct{}{}
	s.guardianLine("model-gateway: could not reconcile the supervisor's pid record: " + strings.ReplaceAll(err.Error(), "\n", "; ") + "\n")
}

var (
	// joinType is the concrete type of a nonempty errors.Join result.
	joinType = reflect.TypeOf(errors.Join(errors.New("cause")))
	// envelopeType is the concrete type of a fmt.Errorf result with two %w verbs, the record store's envelope.
	envelopeType = reflect.TypeOf(fmt.Errorf("%w: %w", errors.New("sentinel"), errors.New("cause")))
	// storeSentinels are the sentinels the record store puts first in its envelope, each with its tag.
	storeSentinels = []struct {
		err error
		tag string
	}{
		{procinfo.ErrMirrorRepair, "mirror repair"},
		{procinfo.ErrMirrorPublish, "mirror publication"},
		{procinfo.ErrRecordEntry, "record entry"},
		{ownership.ErrRepair, "repair"},
	}
)

// stagedOperand is the role and the destination of a staged file that an enclosing replacement reported.
type stagedOperand struct {
	role        atomicfile.StageRole
	destination string
}

// conditionKey is the fixed-size identity of the condition err describes: the SHA-256 of a length-prefixed encoding of
// err's tree, node by node in child order. No text of any error is edited.
//
// Each kind of node has its own tag and a fixed or encoded number of children. A path error encodes its operation and
// its path operand, then its cause; a link error its operation and both operands, then its cause; a syscall error its
// call, then its cause; an errno its number; the atomic file errors their type tag and typed fields, then their cause.
// A path operand is encoded as the role and destination of a staged file only when the whole path equals a staged
// path that an enclosing replacement recorded, and as the exact path otherwise, so a stable path, an operation and an
// errno always distinguish conditions while the random part of a staged file's name does not. The replacement's own
// node adds nothing; it only scopes its staged paths to its cause. A standard errors.Join node encodes its number of
// children and each child. The record store's envelope, a two-cause wrapper whose first cause is one of the store's
// sentinels and whose text is exactly the two causes joined by ": ", encodes that sentinel and both causes. Any other
// error encodes its concrete type and a digest of its complete text, then its causes.
//
// Two consequences follow. An unrecognized wrapper whose own text names a randomly named staged file gives a new key
// on every attempt; guardianConditionLimit and the one summary line bound how much that prints. And the mirror repair
// error around the same failed lstat of the mirror is one condition whether the store's own lookup or the replacement's
// lookup before it stages anything failed, because no metadata the errors carry tells the two apart.
func conditionKey(err error) [sha256.Size]byte {
	h := sha256.New()
	put := func(parts ...string) {
		var n [8]byte
		for _, p := range parts {
			binary.BigEndian.PutUint64(n[:], uint64(len(p)))
			_, _ = h.Write(n[:])
			_, _ = h.Write([]byte(p))
		}
	}
	var walk func(err error, scope map[string]stagedOperand)
	walk = func(err error, scope map[string]stagedOperand) {
		operand := func(path string) {
			if st, ok := scope[path]; ok {
				put("staged operand", strconv.Itoa(int(st.role)), st.destination)
				return
			}
			put("literal path", path)
		}
		switch e := err.(type) { //nolint:errorlint // Each node of the tree is visited in turn; only that node itself is matched here.
		case nil:
			put("nil")
		case *atomicfile.StagedOperandError:
			inner := make(map[string]stagedOperand, len(scope)+len(e.Staged))
			maps.Copy(inner, scope)
			for _, st := range e.Staged {
				inner[st.Path] = stagedOperand{role: st.Role, destination: e.Destination}
			}
			walk(e.Err, inner)
		case *fs.PathError:
			put("path error", e.Op)
			operand(e.Path)
			walk(e.Err, scope)
		case *os.LinkError:
			put("link error", e.Op)
			operand(e.Old)
			operand(e.New)
			walk(e.Err, scope)
		case *os.SyscallError:
			put("syscall error", e.Syscall)
			walk(e.Err, scope)
		case syscall.Errno:
			put("errno", strconv.FormatUint(uint64(e), 10))
		case *atomicfile.StageCleanupError:
			put("staged cleanup error", strconv.FormatBool(e.Published))
			operand(e.Staged)
			walk(e.Err, scope)
		case *atomicfile.NonRegularError:
			put("not regular error")
			operand(e.Path)
		case *atomicfile.DestinationError:
			put("destination error")
			operand(e.Path)
		case *atomicfile.OwnershipError:
			put("ownership error")
			operand(e.Path)
			walk(e.Err, scope)
		default:
			if reflect.TypeOf(err) == joinType {
				children := e.(interface{ Unwrap() []error }).Unwrap()
				put("join", strconv.Itoa(len(children)))
				for _, child := range children {
					walk(child, scope)
				}
				return
			}
			if tag, children, ok := storeEnvelope(err); ok {
				put("store envelope", tag)
				walk(children[0], scope)
				walk(children[1], scope)
				return
			}
			var children []error
			switch u := e.(type) { //nolint:errorlint // Only this node's own causes are read here.
			case interface{ Unwrap() []error }:
				children = u.Unwrap()
			case interface{ Unwrap() error }:
				children = []error{u.Unwrap()}
			}
			text := sha256.Sum256([]byte(err.Error()))
			put("other", typeIdentity(reflect.TypeOf(err)), string(text[:]), strconv.Itoa(len(children)))
			for _, child := range children {
				walk(child, scope)
			}
		}
	}
	walk(err, nil)
	var key [sha256.Size]byte
	h.Sum(key[:0])
	return key
}

// storeEnvelope reports whether err is the record store's envelope: a fmt.Errorf result with two %w verbs, exactly two
// non-nil causes, the first of them one of the store's sentinels, and a text that is exactly the two causes' texts
// joined by ": ". It returns the sentinel's tag and the two causes. The text is only compared, never used in a key.
func storeEnvelope(err error) (string, []error, bool) {
	if reflect.TypeOf(err) != envelopeType {
		return "", nil, false
	}
	u, ok := err.(interface{ Unwrap() []error })
	if !ok {
		return "", nil, false
	}
	children := u.Unwrap()
	if len(children) != 2 || children[0] == nil || children[1] == nil {
		return "", nil, false
	}
	for _, sentinel := range storeSentinels {
		if children[0] == sentinel.err && err.Error() == fmt.Sprintf("%v: %v", children[0], children[1]) { //nolint:errorlint // The first cause must be the sentinel itself, not a wrapper of it.
			return sentinel.tag, children, true
		}
	}
	return "", nil, false
}

// typeIdentity names a concrete type by its package path and name, with one "*" per pointer level.
func typeIdentity(t reflect.Type) string {
	var prefix strings.Builder
	for t.Kind() == reflect.Pointer {
		prefix.WriteString("*")
		t = t.Elem()
	}
	if t.Name() == "" {
		return prefix.String() + t.String()
	}
	return prefix.String() + t.PkgPath() + "." + t.Name()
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
// The proxy port is validated in every mode; an invalid one is refused with exactly the message of ProxyPort. A port
// of zero registers nothing: no owner, no monitor, no tick and no proxy stop. A nonzero port gets one owner and its
// monitor, built from the owner's collaborators. A managed owner, outside shadow mode, is refused before any start
// when this system cannot own a proxy child or when opts carries ProxyPathsErr; shadow mode ignores both, and its
// monitor only probes. The tick caller's context, its cancellation and its completion barrier are registered with the
// monitor, idle, before anything is exposed; nothing runs until startProxyTicks.
func (s *shim) configureProxy(opts Options) error {
	port, err := ProxyPort(s.env.lookup)
	if err != nil {
		return err
	}
	if port == 0 {
		return nil
	}
	p := newProxyOwner(s, port, opts)
	if p.managed {
		if err := proxyProcessSupported(); err != nil {
			p.cancelEffects()
			return fmt.Errorf("model-gateway: proxy recovery cannot own a proxy process on this system: %w", err)
		}
		if opts.ProxyPathsErr != nil {
			p.cancelEffects()
			return fmt.Errorf("model-gateway: proxy recovery could not resolve the plugin paths that identify this installation: %w", opts.ProxyPathsErr)
		}
	}
	m, err := proxyrecovery.New(p.options())
	if err != nil {
		p.cancelEffects()
		return fmt.Errorf("model-gateway: %w", err)
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(s.lifetime))
	s.mu.Lock()
	s.proxy, s.proxyMonitor = p, m
	s.proxyTickCtx, s.proxyTickCancel, s.proxyTickDone = ctx, cancel, make(chan struct{})
	s.mu.Unlock()
	return nil
}

// startProxyTicks elects the tick barrier's closer and launches the caller only if startup still owns it.
//
// Under mu exactly one side closes the barrier: a stop that won first claimed it and closed it with no caller
// launched, and then this does nothing. Otherwise startup claims it here and launches the one caller, counted as an
// effect root of the owner until it physically returns, the reference taken in the same section; the caller alone
// closes the barrier, after its reference was released. A supervisor already stopped, or an owner whose roots are
// sealed, launches nothing, and the barrier is closed here. Without a monitor it does nothing.
func (s *shim) startProxyTicks(interval time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.proxyMonitor == nil || s.proxyTickClaimed {
		return
	}
	s.proxyTickClaimed = true
	done := s.proxyTickDone
	if s.stopped {
		close(done)
		return
	}
	work, ok := s.proxy.rootWork()
	if !ok {
		close(done)
		return
	}
	ctx := s.proxyTickCtx
	go func() {
		defer close(done)
		defer work.finish()
		s.runProxyTicks(ctx, interval)
	}()
}

// runProxyTicks recovers immediately and on interval ticks until the registered caller context ends.
//
// Each tick waits for the monitor's recovery on ctx; when ctx ends the wait ends, which is not the end of the
// monitor's work. A recovery that returns an error while ctx is live is printed as one line,
// `<ISO time> model-gateway: proxy recovery failed: <message>`, admitted as the owner's warning (warnLine); an error the
// end of ctx caused prints nothing.
func (s *shim) runProxyTicks(ctx context.Context, interval time.Duration) {
	s.mu.Lock()
	p, m := s.proxy, s.proxyMonitor
	s.mu.Unlock()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if _, err := m.Recover(ctx); err != nil && ctx.Err() == nil {
			p.warnLine(nil, isoNow()+" model-gateway: proxy recovery failed: "+strings.ReplaceAll(err.Error(), "\n", "; ")+"\n")
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
