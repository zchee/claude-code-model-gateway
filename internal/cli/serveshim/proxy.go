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

package serveshim

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/install"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery"
)

// proxyChildren owns every proxy process this supervisor started: start admissions, the one Wait of each child, its
// one escalation, its exit record, and the authority to write proxy state.
type proxyChildren struct {
	mu sync.Mutex
	// closed refuses every further Start admission.
	closed bool
	// admitted counts Starts admitted and not yet returned.
	admitted int
	// settled is closed once closed is set and admitted is zero.
	settled chan struct{}
	// inhibited is set when a child's exit could not be confirmed; no Start is admitted after it.
	inhibited bool
	// writable is false once proxy write authority was revoked; no proxy record or journal write starts after that.
	writable bool
	// nextSerial numbers child lifetimes.
	nextSerial uint64
	// children holds every child lifetime whose cleanup has not finished, keyed by its serial, never by its pid.
	children map[uint64]*proxyChild
}

// proxyChild is one started proxy process lifetime.
type proxyChild struct {
	serial uint64
	cmd    *exec.Cmd
	pid    int
	token  procinfo.StartToken
	// done is closed by the only goroutine that calls cmd.Wait, as soon as Wait returns.
	done chan struct{}
	// record is the committed record, valid once published is true.
	record    procinfo.Record
	published bool
	// started is closed after the monitor's proxy-started record for this child was appended to the journal.
	started chan struct{}
	// noStart is closed when no proxy-started will ever be journaled for this child.
	noStart chan struct{}
	// escalate starts the one escalation every stopper shares.
	escalate sync.Once
	// stopped is closed when the escalation ended: done closed within its bound, or the bound passed.
	stopped chan struct{}
	// lastSignal is the last signal the escalation attempted, empty before the first.
	lastSignal string
	// cleaned is closed when the child's exit task finished its exit record and its record removal.
	cleaned chan struct{}
}

// proxyOwner binds one monitor's operations and children to one supervisor.
type proxyOwner struct {
	proxyChildren
	shim                                      *shim
	port                                      uint16
	managed                                   bool
	binary                                    string
	probe                                     procinfo.Probe
	store                                     ownership.Store
	authority                                 ownership.Authority
	effects                                   context.Context
	cancelEffects                             context.CancelFunc
	runs                                      map[*proxyChild]*proxyRun
	pending                                   uint64
	failed                                    *proxyRun
	adopting                                  bool
	failure, revoked, idle, late, workChanged chan struct{}
	writers, work                             int
	workSealed, lateClosed                    bool
	// adoptCancel cancels the action context of the adopted stop that holds the slot, nil while none does.
	adoptCancel context.CancelFunc
	// revocation is the failure the first revokeWrites froze; every later call returns it.
	revocation *proxyStopFailure
}

// proxyRun holds the dispatch protocol and retained evidence for one child serial.
type proxyRun struct {
	child                                            *proxyChild
	dispatch                                         sync.Mutex
	dispatchClosed                                   bool
	killAt, expiresAt                                time.Time
	outcome                                          proxyEscalationOutcome
	requests                                         [2]proxyRequest
	wake                                             chan struct{}
	attempted                                        []string
	identityRead, unusable                           chan struct{}
	observerErr, ownerErr                            error
	observationReturned, observed                    bool
	delivered, publishing, removing, removed, retain bool
	exitCode, signal                                 any
	// publicationErr is the error the store's publication of the record returned beside its commit fact.
	publicationErr error
	// untracked is the first proof that the child can no longer be tracked: the observer's proof that it is not this
	// process's child, or a Wait that failed without reaping it. It is written once, under r.dispatch and then p.mu, at
	// the decision that records that proof and before the handle is released, so a check under p.mu alone sees it.
	untracked error
}

// proxyEscalationOutcome is latched once; delivery after expiry cannot replace failure with success.
type proxyEscalationOutcome uint8

const (
	proxyNotStopping proxyEscalationOutcome = iota
	proxyStopping
	proxyStopped
	proxyStopFailed
)

// proxyRequest is one durable signal request and its attempt-or-refusal acknowledgement.
type proxyRequest struct {
	queued, resolved, attempted bool
	err                         error
	ack                         chan struct{}
}

// proxyWork is a noncopyable-by-convention reference to work that has not physically returned.
type proxyWork struct {
	owner *proxyOwner
	live  bool
}

// proxyRecordState describes this lifetime's authoritative pid record, not a journal append.
type proxyRecordState uint8

const (
	proxyRecordUnknown proxyRecordState = iota
	proxyRecordAbsent
	proxyRecordKept
)

// proxyStopFailure is immutable; serial zero denotes a join failure without an identified failing child.
type proxyStopFailure struct {
	serial     uint64
	pid        int
	token      procinfo.StartToken
	lastSignal string
	record     proxyRecordState
}

// proxyPublicationPhase identifies the two sides of the publication-result transition.
type proxyPublicationPhase uint8

const (
	proxyPublicationReturning proxyPublicationPhase = iota
	proxyPublicationFixed
)

// errTrackedProxyMismatch refuses a stale or inconsistent request about a registered process number.
var errTrackedProxyMismatch = errors.New("proxy stop record does not match the registered lifetime")

// errProxyAdoptionBusy refuses a second adopted stop while the first job still owns its slot.
var errProxyAdoptionBusy = errors.New("an adopted proxy stop is already in progress")

// Error describes only what was established at revocation.
//
// For a child whose exit could not be confirmed and whose record was known at revocation it names the child's process
// number and says whether its pid record is kept or it has none. For a join that failed, without an identified child,
// and for a child whose publication or removal was still unresolved, it is generic, names no process number and says
// that whether a proxy is still running is unknown.
func (f *proxyStopFailure) Error() string {
	switch {
	case f.serial != 0 && f.record == proxyRecordKept:
		return fmt.Sprintf("model-gateway: could not confirm that the proxy (PID %d) exited; its pid record is kept", f.pid)
	case f.serial != 0 && f.record == proxyRecordAbsent:
		return fmt.Sprintf("model-gateway: could not confirm that the proxy (PID %d) exited; it has no pid record", f.pid)
	}
	return "model-gateway: proxy recovery did not finish stopping; whether a proxy is still running is unknown"
}

// ProxyPort validates the configured port before converting it to the wire type.
func ProxyPort(lookup config.LookupEnv) (uint16, error) {
	n, err := portSetting(config.ProxyPort.Get(lookup), "CODEX_GATEWAY_PROXY_PORT")
	return uint16(n), err
}

// newProxyOwner creates an idle owner with open start and write admissions.
//
// Serial zero is never a lifetime's: the first registered child gets serial one, so a pending serial of zero means no
// start is waiting for its proxy-started record. The owner's store admits each of its mutations through
// admitMutation, and its authority reads and retires records through that store and reads a command line as a Node
// gateway's against the plugin root and registry directories of opts. Proxy management needs a nonzero port and a
// supervisor that is not a shadow. The effect context ends only at the revocation of write authority, not at the
// first stop, so that the cleanup a stop still owes keeps its context.
func newProxyOwner(s *shim, port uint16, opts Options) *proxyOwner {
	shadow, _ := s.env.lookup("MODEL_GATEWAY_SHADOW")
	p := &proxyOwner{
		shim: s, port: port, managed: port != 0 && shadow != "1", binary: paths.ProxyBinary(s.state),
		probe: procinfo.New(s.env.lookup), runs: map[*proxyChild]*proxyRun{},
		failure: make(chan struct{}), revoked: make(chan struct{}), idle: make(chan struct{}),
		late: make(chan struct{}), workChanged: make(chan struct{}),
	}
	p.settled = make(chan struct{})
	p.writable = true
	p.children = map[uint64]*proxyChild{}
	close(p.idle)
	p.effects, p.cancelEffects = context.WithCancel(context.WithoutCancel(s.lifetime))
	p.store = ownership.Store{Root: s.state, AdmitMutation: p.admitMutation}
	p.authority = ownership.Authority{Records: p.store, Processes: p.probe, Probe: &p.probe, Legacy: ownership.NodeGateway(opts.PluginRoot, opts.RegistryDirs)}
	return p
}

// options binds all recovery collaborators to this owner's root and port.
func (p *proxyOwner) options() proxyrecovery.Options {
	return proxyrecovery.Options{
		Managed: p.managed, Port: p.port, Now: time.Now, Probe: proxyrecovery.ModelsProbe(p.port),
		Listening: p.listening, BinaryExists: p.binaryExists, Resolve: p.resolve, Start: p.start,
		StopOwned: p.stopOwned, Recorded: p.recorded, WaitRelease: p.waitRelease, Record: p.record,
		Log: p.logRecovery,
	}
}

// logRecovery writes one timestamped proxy recovery diagnostic on stderr through warnLine.
func (p *proxyOwner) logRecovery(msg string) {
	p.warnLine(nil, isoNow()+" "+msg+"\n")
}

const (
	// proxyRecord is the name of the proxy's pid record in the state root.
	proxyRecord = "proxy"
	// proxyUnknownVersion is the version of a proxy whose version query gave no X.Y.Z.
	proxyUnknownVersion = "unknown"
	// proxyServingVersion is the file under the state root that names the version of the proxy last started.
	proxyServingVersion = "proxy-serving-version.txt"
	// proxyEscalationStep is the time from the start of a child's escalation to its SIGKILL, and from its SIGKILL to
	// the escalation's expiry.
	proxyEscalationStep = 3 * time.Second
	// proxyStopBound bounds a StopOwned caller's whole operation, the validation of its record included.
	proxyStopBound = 10 * time.Second
	// proxyVersionWait bounds the wait of a start for its child's version.
	proxyVersionWait = 5 * time.Second
	// proxyReleaseBudget, proxyReleasePause and proxyReleasePauses bound WaitRelease: at most proxyReleasePauses
	// pauses of proxyReleasePause, an observation before each and one after the last, all within proxyReleaseBudget.
	proxyReleaseBudget = 4 * time.Second
	proxyReleasePause  = 100 * time.Millisecond
	proxyReleasePauses = 20
	// proxyIdentityRetry is the pause between two identity samples of a fresh child.
	proxyIdentityRetry = 10 * time.Millisecond
)

var (
	// errProxyStartRefused refuses a start that the owner does not admit: proxy management is off, the admissions are
	// closed, an earlier child's exit could not be confirmed, an adopted stop holds its slot, or write authority was
	// revoked.
	errProxyStartRefused = errors.New("model-gateway: the supervisor does not start a proxy now")
	// errProxyWritesRevoked refuses a proxy write or an effect after the proxy's write authority was revoked.
	errProxyWritesRevoked = errors.New("model-gateway: the supervisor no longer writes proxy state")
	// errProxyDispatchClosed resolves a signal request that was never attempted: the child's exit was observed, its
	// ownership was lost or its escalation expired before the request could be served.
	errProxyDispatchClosed = errors.New("the proxy's signal dispatch is closed")
	// errProxyStartInFlight refuses to adopt a record while a start may be about to register a child with its number.
	errProxyStartInFlight = fmt.Errorf("%w: a proxy start is in progress", ownership.ErrNotOwned)
)

// closeOpen closes ch unless it is closed already. The caller holds the lock that guards every close of ch.
func closeOpen(ch chan struct{}) {
	select {
	case <-ch:
	default:
		close(ch)
	}
}

// rootWork registers an effect root unless roots have been sealed.
func (p *proxyOwner) rootWork() (*proxyWork, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.rootWorkLocked()
}

// rootWorkLocked is rootWork with p.mu held.
func (p *proxyOwner) rootWorkLocked() (*proxyWork, bool) {
	if p.workSealed {
		return nil, false
	}
	p.work++
	p.workChangedLocked()
	return &proxyWork{owner: p, live: true}, true
}

// childWork registers required work before its live parent returns.
//
// It is counted even after the roots were sealed: it is the cleanup or the bookkeeping of work that is already
// counted, and the live parent it is registered under keeps the count from reaching zero in between. A parent that was
// finished registers nothing: the reference returned is not live, counts nothing and releases nothing, and its caller
// starts no work under it.
func (w *proxyWork) childWork() *proxyWork {
	w.owner.mu.Lock()
	defer w.owner.mu.Unlock()
	return w.childWorkLocked()
}

// childWorkLocked is childWork with the owner's mu held.
func (w *proxyWork) childWorkLocked() *proxyWork {
	p := w.owner
	if !w.live {
		return &proxyWork{owner: p}
	}
	p.work++
	p.workChangedLocked()
	return &proxyWork{owner: p, live: true}
}

// finish releases the reference once its physical work has returned.
//
// A reference is released exactly once: its live bit is cleared in the same section as the count's decrement. A
// second release, which the work protocol forbids, finds the bit cleared and changes no count, so a double release
// cannot end the count of other work early; a reference that was never live releases nothing either.
func (w *proxyWork) finish() {
	p := w.owner
	p.mu.Lock()
	defer p.mu.Unlock()
	if !w.live {
		return
	}
	w.live = false
	p.work--
	p.workChangedLocked()
}

// workChangedLocked wakes every watcher of the work count and closes late once the roots are sealed and no counted
// work is left. The caller holds p.mu.
func (p *proxyOwner) workChangedLocked() {
	close(p.workChanged)
	p.workChanged = make(chan struct{})
	if p.workSealed && p.work == 0 && !p.lateClosed {
		p.lateClosed = true
		close(p.late)
	}
}

// writerStartLocked registers one write, or one unresolved publication or removal result, in the barrier writesIdle
// returns. The caller holds p.mu.
func (p *proxyOwner) writerStartLocked() {
	if p.writers == 0 {
		p.idle = make(chan struct{})
	}
	p.writers++
}

// writerDoneLocked releases one registration of writerStartLocked. The caller holds p.mu.
func (p *proxyOwner) writerDoneLocked() {
	p.writers--
	if p.writers == 0 {
		close(p.idle)
	}
}

// failLocked keeps r as the first lifetime whose exit could not be confirmed, if none was kept before. The caller
// holds r.dispatch and p.mu.
func (p *proxyOwner) failLocked(r *proxyRun) {
	if p.failed == nil {
		p.failed = r
		close(p.failure)
	}
}

// settleLocked latches outcome, a terminal one, as r's escalation outcome and closes stopped, unless a terminal
// outcome was latched before. The caller holds r.dispatch and p.mu.
func (p *proxyOwner) settleLocked(r *proxyRun, outcome proxyEscalationOutcome) {
	if r.outcome == proxyStopped || r.outcome == proxyStopFailed {
		return
	}
	r.outcome = outcome
	close(r.child.stopped)
}

// listening distinguishes confirmed absence, visible occupancy and inconclusive evidence.
//
// An identified, ambiguous or unresolved holder is a listener. Only an absent one, with no error, is a free port;
// denied, timed-out or unknown evidence, any other state and a failed query are an error, never a free port.
func (p *proxyOwner) listening(ctx context.Context) (bool, error) {
	l, err := p.probe.ListenerEvidence(ctx, p.port)
	if err != nil {
		return false, fmt.Errorf("model-gateway: the listener on the proxy port %d could not be established: %w", p.port, err)
	}
	switch l.State {
	case procinfo.ListenerIdentified, procinfo.ListenerAmbiguous, procinfo.ListenerUnresolved:
		return true, nil
	case procinfo.ListenerAbsent:
		return false, nil
	}
	return false, fmt.Errorf("model-gateway: the listener on the proxy port %d could not be established (%s)", p.port, l.State)
}

// binaryExists reports whether the installed path names a regular file.
func (p *proxyOwner) binaryExists() bool {
	info, err := os.Stat(p.binary)
	return err == nil && info.Mode().IsRegular()
}

// resolve classifies the listener using this root's proxy authority.
//
// It runs on revocableContext(ctx): a mirror repair or a lock-file creation it reaches is a mutation, so its waits end
// at revocation as well as with ctx.
func (p *proxyOwner) resolve(ctx context.Context) (ownership.Owner, error) {
	ctx, cancel := p.revocableContext(ctx)
	defer cancel()
	p.mu.Lock()
	authority := p.authority
	p.mu.Unlock()
	return authority.Resolve(ctx, proxyRecord, p.port)
}

// revocableContext returns a child of ctx that the revocation of write authority cancels as well, and its cancel,
// which also removes that link. A mutation admitted on it is refused at revocation under p.mu whether or not the
// cancellation has reached it yet; the link ends the waits of the operation, a lock wait included.
func (p *proxyOwner) revocableContext(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	stopRevocation := context.AfterFunc(p.effects, cancel)
	return ctx, func() {
		stopRevocation()
		cancel()
	}
}

// recorded returns a freshly read proxy record only when its pid matches.
//
// The record is read through the owner's store on revocableContext(ctx), since the read may repair the mirror; any
// error of the read, a mirror that could not be repaired included, and a record of another process number are refused
// with the zero record.
func (p *proxyOwner) recorded(ctx context.Context, pid int) (procinfo.Record, error) {
	ctx, cancel := p.revocableContext(ctx)
	defer cancel()
	rec, err := p.store.ReadContext(ctx, proxyRecord)
	if err != nil {
		return procinfo.Record{}, err
	}
	if rec.PID != pid {
		return procinfo.Record{}, fmt.Errorf("model-gateway: the proxy record names process %d, not %d", rec.PID, pid)
	}
	return rec, nil
}

// waitRelease returns true only on observed absence within its finite budget.
//
// It observes the port, then pauses, at most proxyReleasePauses times, and observes it once more after the last pause,
// all within proxyReleaseBudget and ctx. Only an observation that shows the port absent without an error is a release,
// and only when it returned before the whole budget, or ctx's earlier deadline, was used and before ctx ended.
func (p *proxyOwner) waitRelease(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, proxyReleaseBudget)
	defer cancel()
	pause := time.NewTimer(proxyReleasePause)
	defer pause.Stop()
	for i := 0; ; i++ {
		if l, err := p.probe.ListenerEvidence(ctx, p.port); err == nil && l.State == procinfo.ListenerAbsent {
			return contextEnded(ctx) == nil
		}
		if i == proxyReleasePauses {
			return false
		}
		pause.Reset(proxyReleasePause)
		select {
		case <-ctx.Done():
			return false
		case <-pause.C:
		}
	}
}

// startRefusalLocked returns why a start is not admitted now, or nil. The caller holds p.mu.
func (p *proxyOwner) startRefusalLocked(ctx context.Context) error {
	switch {
	case !p.managed, p.closed, p.inhibited, p.adopting, !p.writable, p.workSealed:
		return errProxyStartRefused
	}
	return p.startEnded(ctx)
}

// startEnded returns why a start on ctx has ended, read from each source of its end directly: ctx itself with its
// deadline, the supervisor's preparation and the owner's effect context. A start context learns of the last two only
// through a callback that runs in a goroutine of its own, so a check that must see a stop made just before it asks the
// sources.
func (p *proxyOwner) startEnded(ctx context.Context) error {
	return cmp.Or(contextEnded(ctx), p.shim.preparation().Err(), p.effects.Err())
}

// contextEnded returns ctx's error, or context.DeadlineExceeded once the clock has reached ctx's deadline even before
// ctx delivers its own expiry, or nil.
func contextEnded(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// proxyStartAction marks the context of an admitted start, so that a mutation admitted on it, or on a context derived
// from it, asks the start's sources (startEnded) and not only the context.
type proxyStartAction struct{}

// startContext returns the context of an admitted start: it ends when ctx, the monitor's work, ends, when the
// supervisor's preparation is cancelled by a stop, or when write authority is revoked; a Recover caller that stops
// waiting does not end it. Its callbacks wake the start's waits; its checks, the admission of its mutations included,
// use startEnded.
func (p *proxyOwner) startContext(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.WithValue(ctx, proxyStartAction{}, true))
	stopPreparation := context.AfterFunc(p.shim.preparation(), cancel)
	stopEffects := context.AfterFunc(p.effects, cancel)
	return ctx, func() {
		stopPreparation()
		stopEffects()
		cancel()
	}
}

// childEnvironment is the proxy child's environment: the supervisor's, with PORT replaced by the proxy port and, when
// the proxy's own compression variable is unset, the gateway's compression override, even an empty one, copied to it.
func (p *proxyOwner) childEnvironment() []string {
	const compression = "CCP_CODEX_REQUEST_COMPRESSION"
	out := make([]string, 0, len(p.shim.env.entries)+2)
	for _, entry := range p.shim.env.entries {
		if name, _, _ := strings.Cut(entry, "="); name == "PORT" || name == compression {
			continue
		}
		out = append(out, entry)
	}
	out = append(out, "PORT="+strconv.Itoa(int(p.port)))
	if v := config.ProxyRequestCompression(p.shim.env.lookup); v != nil {
		out = append(out, compression+"="+*v)
	}
	return out
}

// start admits, spawns and tracks one child or transfers no child to the monitor.
//
// The admission and its work reference are taken together under p.mu, and the admission is counted until start
// returns; the starting hook runs after that, outside every lock, and the admission is checked again after it. The
// launch image is taken before the spawn. The child runs `<binary> serve --no-monitor` with the child environment,
// standard input from the null device and both outputs appended to logs/proxy.log, whose descriptor the supervisor
// closes once the spawn returned. A successful spawn is registered at once, before its identity, its version or its
// publication; from then on every failure rolls the start back, which starts the child's escalation and transfers no
// child. Only a start whose record was published, whose child had not exited when the publication's result was fixed
// and whose context is still live hands its child over. The hand-over is one section under p.mu: the start's sources,
// the lifetime's registration and its terminal state (a failed owner, a retained lifetime) are read there, and the
// serial is reserved for the proxy-started record there, only when none of them refuses.
func (p *proxyOwner) start(ctx context.Context) (proxyrecovery.Child, error) {
	if err := proxyProcessSupported(); err != nil {
		return proxyrecovery.Child{}, fmt.Errorf("model-gateway: the supervisor cannot own a proxy child here: %w", err)
	}
	p.mu.Lock()
	err := p.startRefusalLocked(ctx)
	var work *proxyWork
	if err == nil {
		work, _ = p.rootWorkLocked()
		p.admitted++
	}
	p.mu.Unlock()
	if err != nil {
		return proxyrecovery.Child{}, err
	}
	defer func() {
		p.mu.Lock()
		p.admitted--
		if p.closed && p.admitted == 0 {
			closeOpen(p.settled)
		}
		p.mu.Unlock()
		work.finish()
	}()
	if hook := hooksOf(p.shim.lifetime).proxyStarting; hook != nil {
		hook()
	}
	startCtx, cancel := p.startContext(ctx)
	defer cancel()
	p.mu.Lock()
	err = p.startRefusalLocked(startCtx)
	p.mu.Unlock()
	if err != nil {
		return proxyrecovery.Child{}, err
	}

	image, err := imageOf(p.binary)
	if err != nil {
		return proxyrecovery.Child{}, fmt.Errorf("model-gateway: the proxy executable %s: %w", p.binary, err)
	}
	log, err := openLog(filepath.Join(p.shim.state, "logs", "proxy.log"))
	if err != nil {
		return proxyrecovery.Child{}, fmt.Errorf("model-gateway: could not open the proxy log: %w", err)
	}
	// The proxy's lifetime is ended by its escalation, never by cancelling the command's context: a context that cannot
	// be cancelled gives os/exec no watcher of its own that could signal or reap the child.
	cmd := exec.CommandContext(context.WithoutCancel(p.shim.lifetime), p.binary, "serve", "--no-monitor")
	cmd.Env = p.childEnvironment()
	cmd.Stdout, cmd.Stderr = log, log
	err = cmd.Start()
	_ = log.Close()
	if err != nil {
		return proxyrecovery.Child{}, fmt.Errorf("model-gateway: could not start the proxy: %w", err)
	}
	r := p.register(cmd, work)
	if err := p.track(startCtx, r, image, work); err != nil {
		return proxyrecovery.Child{}, p.rollback(startCtx, r, err, work)
	}
	p.mu.Lock()
	err = cmp.Or(p.startEnded(startCtx), p.lifetimeRefusalLocked(r))
	if err == nil {
		p.pending = r.child.serial
	}
	child := proxyrecovery.Child{Record: r.child.record, Done: r.child.done}
	p.mu.Unlock()
	if err != nil {
		return proxyrecovery.Child{}, p.rollback(startCtx, r, err, work)
	}
	return child, nil
}

// closeAdmissions refuses new starts and returns the barrier for admitted starts to return.
func (p *proxyOwner) closeAdmissions() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	if p.admitted == 0 {
		closeOpen(p.settled)
	}
	return p.settled
}

// register assigns a new serial and starts process ownership, observation and exit cleanup.
//
// The lifetime enters children and runs in one section, and its owner, its observer and its exit task are counted
// under parent before any of them runs.
func (p *proxyOwner) register(cmd *exec.Cmd, parent *proxyWork) *proxyRun {
	p.mu.Lock()
	p.nextSerial++
	c := &proxyChild{
		serial: p.nextSerial, cmd: cmd, pid: cmd.Process.Pid, done: make(chan struct{}), started: make(chan struct{}),
		noStart: make(chan struct{}), stopped: make(chan struct{}), cleaned: make(chan struct{}),
	}
	r := &proxyRun{child: c, wake: make(chan struct{}, 1), identityRead: make(chan struct{}), unusable: make(chan struct{})}
	for i := range r.requests {
		r.requests[i].ack = make(chan struct{})
	}
	p.children[c.serial] = c
	p.runs[c] = r
	owner, observer, exit := parent.childWorkLocked(), parent.childWorkLocked(), parent.childWorkLocked()
	p.mu.Unlock()
	go p.ownProcess(r, owner)
	go func() {
		defer observer.finish()
		p.publishObservation(r, observeExit(c.pid))
	}()
	go p.finishExit(r, exit)
	return r
}

// wakeOwner wakes r's owner without waiting; a wake already pending covers this one.
func (r *proxyRun) wakeOwner() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// ownProcess alone signals, waits for or releases this direct child.
//
// It serves the signal requests in order, TERM before KILL, until the observer's result arrives. A confirmed exit is
// reaped once the identity reader has returned. A proven loss of the child releases the handle without a signal or a
// Wait. An observation that is merely unavailable starts the child's escalation; the owner keeps serving its requests
// and reaps only once the KILL was attempted, or refused at the escalation's expiry, and the dispatch is closed.
func (p *proxyOwner) ownProcess(r *proxyRun, work *proxyWork) {
	defer work.finish()
	escalated := false
	for range r.wake {
		p.serveSignals(r)
		r.dispatch.Lock()
		returned, observed, err := r.observationReturned, r.observed, r.observerErr
		if returned && !observed && r.requests[1].attempted {
			r.closeDispatchLocked()
		}
		closed := r.dispatchClosed
		r.dispatch.Unlock()
		switch {
		case !returned:
			continue
		case observed:
			p.reap(r, work)
			return
		case errors.Is(err, errNotOwnChild):
			p.lose(r, err, work)
			return
		}
		if !escalated {
			escalated = true
			p.warn(work, fmt.Errorf("model-gateway: could not observe the exit of the proxy %d; it is ended by escalation: %w", r.child.pid, err))
			p.beginEscalation(r, work)
		}
		if closed {
			p.reap(r, work)
			return
		}
	}
}

// serveSignals attempts every queued and unresolved signal request of r, in order, under r.dispatch. The escalation's
// expiry is checked before each attempt, so a signal that is due after it is refused instead of sent.
func (p *proxyOwner) serveSignals(r *proxyRun) {
	for i := range r.requests {
		r.dispatch.Lock()
		q := &r.requests[i]
		if !q.queued || q.resolved {
			r.dispatch.Unlock()
			continue
		}
		p.mu.Lock()
		p.advanceLocked(r, time.Now())
		p.mu.Unlock()
		if r.dispatchClosed {
			r.dispatch.Unlock()
			continue
		}
		sig, name := syscall.SIGTERM, "SIGTERM"
		if i == 1 {
			sig, name = syscall.SIGKILL, "SIGKILL"
		}
		err := r.child.cmd.Process.Signal(sig)
		q.attempted, q.resolved, q.err = true, true, err
		r.attempted = append(r.attempted, name)
		p.mu.Lock()
		r.child.lastSignal = name
		p.mu.Unlock()
		close(q.ack)
		r.dispatch.Unlock()
	}
}

// reap waits for r's child once, after its identity reader returned, and delivers its exit. A Wait that fails reaped
// nothing: it is recorded as the lifetime's untracked proof at once, then the handle is released and the owner fails
// instead, without claiming an exit; the failure is reported by a
// diagnostic counted under work, the owner's live reference, after the failure was settled.
func (p *proxyOwner) reap(r *proxyRun, work *proxyWork) {
	<-r.identityRead
	cmd := r.child.cmd
	err := cmd.Wait()
	if _, reaped := errors.AsType[*exec.ExitError](err); err != nil && !reaped {
		err = fmt.Errorf("model-gateway: the wait for the proxy %d failed: %w", r.child.pid, err)
		// The failed Wait is made visible to the start's tracking before the handle is released; no lock is held over
		// the release.
		r.dispatch.Lock()
		p.markUntrackedLocked(r, err)
		r.dispatch.Unlock()
		if releaseErr := releaseProcess(cmd); releaseErr != nil {
			err = fmt.Errorf("%w; its process handle could not be released: %w", err, releaseErr)
		}
		p.failOwner(r, err)
		p.warn(work, err)
		return
	}
	r.exitCode, r.signal = exitStatus(cmd.ProcessState, err)
	if hook := hooksOf(p.shim.lifetime).proxyExitDelivered; hook != nil {
		hook(r.child.pid)
	}
	p.deliverExit(r)
}

// lose releases the handle of a child that is proven no longer this process's, without a signal or a Wait, and fails
// the owner with that loss, reported by a diagnostic counted under work, the owner's live reference.
func (p *proxyOwner) lose(r *proxyRun, cause error, work *proxyWork) {
	err := fmt.Errorf("model-gateway: the proxy %d is no longer this supervisor's child, so it is neither signalled nor waited for: %w", r.child.pid, cause)
	if releaseErr := releaseProcess(r.child.cmd); releaseErr != nil {
		err = fmt.Errorf("%w; its process handle could not be released: %w", err, releaseErr)
	}
	p.failOwner(r, err)
	p.warn(work, err)
}

// releaseProcess releases cmd's process handle in place of a reap and detaches it from cmd, so that os/exec never
// treats the command as one started and left unwaited. Only a lifetime's owner calls it, once its dispatch is closed.
func releaseProcess(cmd *exec.Cmd) error {
	err := cmd.Process.Release()
	cmd.Process = nil
	return err
}

// warn writes err as one warning line from a goroutine of its own, counted under parent, so that a stderr that blocks
// delays no release, no signal and no terminal notification. A parent that was finished starts no diagnostic. The line
// is admitted by warnLine.
func (p *proxyOwner) warn(parent *proxyWork, err error) {
	diagnostic := parent.childWork()
	if !diagnostic.live {
		return
	}
	go func() {
		defer diagnostic.finish()
		p.warnLine(diagnostic, fatalLine(err))
	}()
}

// warnLine writes line, one warning of this owner, on stderr with one Write call.
//
// The line's bytes are prepared first; then it waits for the serialization of stderr and only then admits the write,
// directly before it, against the supervisor's write gate and against this owner's write authority: a line that waited
// while either stopped admitting is not written. An admitted line is counted as this owner's work until its write
// returned, as a child of parent, a live reference of the caller, or, with a nil parent, as an effect root of its own,
// which sealed roots refuse. A write that was admitted finishes; its result is not examined.
func (p *proxyOwner) warnLine(parent *proxyWork, line string) {
	b := []byte(line)
	s := p.shim
	s.stderrWrites.Lock()
	defer s.stderrWrites.Unlock()
	leave, ok := s.beginTaskWrite()
	if !ok {
		return
	}
	defer leave()
	p.mu.Lock()
	var write *proxyWork
	switch {
	case !p.writable:
	case parent != nil:
		write = parent.childWorkLocked()
	default:
		write, _ = p.rootWorkLocked()
	}
	p.mu.Unlock()
	if write == nil || !write.live {
		return
	}
	defer write.finish()
	_, _ = s.stderr.Write(b)
}

// publishObservation orders the observer's result against dispatch.
//
// A confirmed exit and a proven loss close the dispatch before the owner is woken: no signal is sent after either. A
// proven loss is also recorded as the lifetime's untracked proof in the same section, under r.dispatch and then p.mu,
// so that the start's tracking refuses it from then on, before the owner has released the handle and failed. Any other
// error proves neither and leaves the dispatch open.
func (p *proxyOwner) publishObservation(r *proxyRun, err error) {
	r.dispatch.Lock()
	r.observationReturned, r.observerErr = true, err
	switch {
	case err == nil:
		r.observed = true
		r.closeDispatchLocked()
	case errors.Is(err, errNotOwnChild):
		r.closeDispatchLocked()
		p.markUntrackedLocked(r, err)
	}
	r.dispatch.Unlock()
	r.wakeOwner()
}

// markUntrackedLocked records err as r's untracked proof unless one was recorded before. The caller holds r.dispatch;
// p.mu is taken here, after it.
func (p *proxyOwner) markUntrackedLocked(r *proxyRun, err error) {
	p.mu.Lock()
	if r.untracked == nil {
		r.untracked = err
	}
	p.mu.Unlock()
}

// requestSignal queues one durable signal request and returns its unique acknowledgement.
//
// The TERM slot or, with kill, the KILL slot is queued once; a repeated request shares the first one's
// acknowledgement. A slot the closed dispatch resolved is never queued again: its closed acknowledgement is returned.
func (r *proxyRun) requestSignal(kill bool) <-chan struct{} {
	r.dispatch.Lock()
	defer r.dispatch.Unlock()
	q := &r.requests[0]
	if kill {
		q = &r.requests[1]
	}
	if !q.queued && !q.resolved {
		q.queued = true
		r.wakeOwner()
	}
	return q.ack
}

// closeDispatchLocked refuses all unattempted slots before reap, release or escalation expiry.
//
// The closure is irreversible: every slot not yet resolved is resolved as refused and acknowledged once, and the
// owner is woken. The caller holds r.dispatch.
func (r *proxyRun) closeDispatchLocked() {
	if r.dispatchClosed {
		return
	}
	r.dispatchClosed = true
	for i := range r.requests {
		if q := &r.requests[i]; !q.resolved {
			q.resolved, q.err = true, errProxyDispatchClosed
			close(q.ack)
		}
	}
	r.wakeOwner()
}

// advanceLocked fixes any due escalation outcome under dispatch and registry exclusion.
//
// While the escalation is stopping, a delivered exit settles it as stopped; otherwise, once now has reached the stored
// expiry, the dispatch is closed, the failure is latched, the lifetime is retained, the owner is inhibited, the first
// failed lifetime is kept, and only then is stopped closed. The caller holds r.dispatch and then p.mu and samples now
// after taking both.
func (p *proxyOwner) advanceLocked(r *proxyRun, now time.Time) {
	if r.outcome != proxyStopping {
		return
	}
	if r.delivered {
		p.settleLocked(r, proxyStopped)
		return
	}
	if now.Before(r.expiresAt) {
		return
	}
	r.closeDispatchLocked()
	r.retain = true
	p.inhibited = true
	p.failLocked(r)
	p.settleLocked(r, proxyStopFailed)
}

// deliverExit publishes confirmed exit after enforcing the deadline against the delivery itself.
//
// The expiry is decided first, in the same section: an exit delivered after it closes done but leaves the failure,
// the retention and the inhibition as they are, and the failure's stopped was closed before. An exit delivered before
// it is published, its facts and the close of done, before an active escalation is settled as stopped and stopped is
// closed, all in that one section: whoever sees a successful stopped sees done closed.
func (p *proxyOwner) deliverExit(r *proxyRun) {
	r.dispatch.Lock()
	p.mu.Lock()
	p.advanceLocked(r, time.Now())
	r.closeDispatchLocked()
	r.delivered = true
	close(r.child.done)
	if r.outcome == proxyStopping {
		p.settleLocked(r, proxyStopped)
	}
	p.mu.Unlock()
	r.dispatch.Unlock()
}

// signalAttempts returns an ordered copy of the OS signal calls actually attempted.
func (r *proxyRun) signalAttempts() []string {
	r.dispatch.Lock()
	defer r.dispatch.Unlock()
	return slices.Clone(r.attempted)
}

// failOwner retains the failed owner's evidence and wakes cleanup without claiming an exit.
//
// It closes the dispatch, keeps err, retains the lifetime, inhibits further starts, keeps the first failed lifetime,
// settles any escalation, an active one or one not yet begun, as failed, and closes unusable, never done, all in one
// section. Its caller, the lifetime's owner, reports err after it returned, through a diagnostic counted under the
// owner's own live reference.
func (p *proxyOwner) failOwner(r *proxyRun, err error) {
	r.dispatch.Lock()
	p.mu.Lock()
	r.closeDispatchLocked()
	r.ownerErr = err
	r.retain = true
	p.inhibited = true
	p.failLocked(r)
	p.settleLocked(r, proxyStopFailed)
	closeOpen(r.unusable)
	p.mu.Unlock()
	r.dispatch.Unlock()
}

// track samples pinned identity and attempts the record publication.
//
// The record names the launch image taken before the spawn, never an image correlated from the live process. The
// publication is admitted, then made on ctx, the start's context, with no further deadline for its lock wait; the
// store's result is fixed together with whether the child's exit was delivered before it. A record that was not
// committed, a commitment with an error, an exit delivered before the result and an ended start are failures, the end
// read through startEnded. A known version is then written to the serving-version file through an admitted mutation; a
// failure to write it is one warning and no failure; the start's hand-over checks its end again after it. A start that
// already ended when the child was registered, a late spawn after revocation included, takes no identity sample and
// returns at once, so that its rollback starts the escalation; the reaper's wait for the identity reader is settled
// then. Every refusal caused by the lifetime's own state, a failed owner or a retained lifetime, says so.
func (p *proxyOwner) track(ctx context.Context, r *proxyRun, image procinfo.Image, parent *proxyWork) error {
	if err := p.startEnded(ctx); err != nil {
		p.settleIdentity(r)
		return err
	}
	id, err := p.identity(ctx, r, parent)
	if err != nil {
		return err
	}
	p.mu.Lock()
	r.child.token = id.StartToken
	p.mu.Unlock()
	cmd := r.child.cmd
	version := p.proxyVersion(ctx, parent, p.binary, cmd.Env)
	rec := procinfo.Record{
		PID: r.child.pid, Role: proxyRecord, Command: strings.Join(cmd.Args, " "), StartedAt: procinfo.LegacyStart(id.Birth),
		StateRoot: p.shim.state, Generation: newGeneration(), Port: p.port, Version: version, Image: image,
		StartToken: id.StartToken,
	}
	if !p.beginPublication(ctx, r) {
		p.mu.Lock()
		refusal := p.publicationRefusalLocked(ctx, r)
		p.mu.Unlock()
		return cmp.Or(refusal, fmt.Errorf("model-gateway: the record of the proxy %d was not published", r.child.pid))
	}
	committed, err := p.store.PublishContext(ctx, proxyRecord, rec)
	hook := hooksOf(p.shim.lifetime).proxyPublication
	if hook != nil {
		hook(proxyPublicationReturning, r.child.pid, committed, err)
	}
	ended := p.publicationReturned(r, rec, committed, err)
	if hook != nil {
		hook(proxyPublicationFixed, r.child.pid, committed, err)
	}
	switch {
	case err != nil:
		return fmt.Errorf("model-gateway: could not publish the record of the proxy %d: %w", r.child.pid, err)
	case !committed:
		return fmt.Errorf("model-gateway: the record of the proxy %d was not published", r.child.pid)
	case ended:
		p.mu.Lock()
		refusal := p.lifetimeRefusalLocked(r)
		p.mu.Unlock()
		return cmp.Or(refusal, fmt.Errorf("model-gateway: the proxy %d exited before its record was published", r.child.pid))
	}
	p.mu.Lock()
	err = cmp.Or(p.startEnded(ctx), p.lifetimeRefusalLocked(r))
	p.mu.Unlock()
	if err != nil {
		return err
	}
	if version != proxyUnknownVersion {
		p.writeServingVersion(ctx, version, parent)
	}
	return nil
}

// lifetimeRefusalLocked returns why r's child cannot be handed over as a started child whatever its record, or nil:
// its owner failed, or a proof that it cannot be tracked was already recorded (a proven loss or a failed Wait) before
// the owner released the handle and failed, its lifetime is retained because its exit could not be confirmed, or it is
// no longer registered. Each of these is final once it holds. A confirmed exit is not among them, observed or
// delivered: a start whose publication's result was fixed before the delivery hands its exited child over. The caller
// holds p.mu.
func (p *proxyOwner) lifetimeRefusalLocked(r *proxyRun) error {
	pid := r.child.pid
	switch {
	case r.ownerErr != nil, r.untracked != nil:
		return fmt.Errorf("model-gateway: the supervisor no longer owns the proxy %d: %w", pid, cmp.Or(r.ownerErr, r.untracked))
	case r.retain, isClosed(r.unusable):
		return fmt.Errorf("model-gateway: the exit of the proxy %d could not be confirmed", pid)
	case p.runs[r.child] != r:
		return fmt.Errorf("model-gateway: the proxy %d is no longer registered", pid)
	}
	return nil
}

// settleIdentity closes r's identityRead once, under p.mu: the identity reader has returned, or none will run.
func (p *proxyOwner) settleIdentity(r *proxyRun) {
	p.mu.Lock()
	closeOpen(r.identityRead)
	p.mu.Unlock()
}

// identity samples r's child within birthWait or until ctx ends. The sampling job is counted under parent and keeps
// the child's number pinned until it physically returns: it settles identityRead, and the owner reaps only after
// that. A sample must show this process's child with its number and a start token; a failed one is retried until the
// bound. Each sample is admitted by identityRefusal, and a matching sample is used only when identityRefusal still
// admits it after it returned, so a sample that returns late never stands for a child whose owner failed meanwhile.
func (p *proxyOwner) identity(ctx context.Context, r *proxyRun, parent *proxyWork) (procinfo.Identity, error) {
	type sample struct {
		id  procinfo.Identity
		err error
	}
	job := parent.childWork()
	if !job.live {
		p.settleIdentity(r)
		return procinfo.Identity{}, fmt.Errorf("model-gateway: could not identify the proxy %d: its start has returned", r.child.pid)
	}
	ctx, cancel := context.WithTimeout(ctx, birthWait)
	defer cancel()
	samples := make(chan sample, 1)
	go func() {
		defer job.finish()
		defer p.settleIdentity(r)
		id, err := p.sampleIdentity(ctx, r)
		samples <- sample{id, err}
	}()
	var got sample
	select {
	case got = <-samples:
	case <-ctx.Done():
		got.err = ctx.Err()
	}
	if got.err == nil {
		got.err = p.identityRefusal(ctx, r)
	}
	if got.err != nil {
		return procinfo.Identity{}, fmt.Errorf("model-gateway: could not identify the proxy %d: %w", r.child.pid, got.err)
	}
	return got.id, nil
}

// sampleIdentity is the sampling loop of identity: every sample, the first included, is admitted by identityRefusal
// before it is taken, and a matching one is checked by it again after it returned.
func (p *proxyOwner) sampleIdentity(ctx context.Context, r *proxyRun) (procinfo.Identity, error) {
	pid := r.child.pid
	var last error
	for {
		if refusal := p.identityRefusal(ctx, r); refusal != nil {
			if last != nil {
				return procinfo.Identity{}, fmt.Errorf("%w; the last sample: %w", refusal, last)
			}
			return procinfo.Identity{}, refusal
		}
		id, err := p.probe.Identity(ctx, pid)
		if err == nil {
			if id.PID == pid && id.ParentPID == os.Getpid() && id.StartToken != "" {
				if refusal := p.identityRefusal(ctx, r); refusal != nil {
					return procinfo.Identity{}, refusal
				}
				return id, nil
			}
			err = fmt.Errorf("the sample of process %d does not show this supervisor's child with a start token", pid)
		}
		last = err
		select {
		case <-ctx.Done():
		case <-r.unusable:
		case <-time.After(proxyIdentityRetry):
		}
	}
}

// identityRefusal returns why no identity sample of r's child may be taken or used now, or nil: the start ended (read
// from its sources by startEnded, the sampling bound included), the observer proved that the child is no longer this
// process's, or its owner failed. It reads the observation under r.dispatch, which orders it with the observer's
// result and the owner's failure; no lock is held over a sample.
func (p *proxyOwner) identityRefusal(ctx context.Context, r *proxyRun) error {
	r.dispatch.Lock()
	defer r.dispatch.Unlock()
	switch {
	case r.observationReturned && errors.Is(r.observerErr, errNotOwnChild):
		return fmt.Errorf("it is no longer this supervisor's child: %w", r.observerErr)
	case isClosed(r.unusable):
		return errors.New("its owner failed")
	}
	return p.startEnded(ctx)
}

// writeServingVersion writes version and a newline to the serving-version file through one admitted mutation. A
// refused admission writes nothing; a failed write is one warning, admitted by warnLine under parent, the start's live
// reference.
func (p *proxyOwner) writeServingVersion(ctx context.Context, version string, parent *proxyWork) {
	release, err := p.admitMutation(ctx)
	if err != nil {
		return
	}
	dir, err := atomicfile.OpenDir(p.shim.state)
	if err == nil {
		err = errors.Join(dir.WriteFile(proxyServingVersion, []byte(version+"\n"), 0o644), dir.Close())
	}
	release()
	if err != nil {
		p.warnLine(parent, "model-gateway: could not write the proxy serving version: "+strings.ReplaceAll(err.Error(), "\n", "; ")+"\n")
	}
}

// proxyVersion bounds this caller's wait while a registered job owns the synchronous version query.
//
// One absolute deadline is fixed at entry: proxyVersionWait from then, or ctx's deadline when that is earlier. The job
// is counted under parent before it starts and runs `<path> --version` under env through runVersion, on a context
// with that deadline, until that physically returns, its child's disposal included. The caller waits until the
// deadline or until ctx ends, then cancels the query and returns "unknown" while the job may still own its child. An
// answer taken at or after the deadline or after ctx ended is "unknown" as well, and so are a failed or overlong
// query and output without X.Y.Z.
func (p *proxyOwner) proxyVersion(ctx context.Context, parent *proxyWork, path string, env []string) string {
	type answer struct {
		out []byte
		err error
	}
	deadline := time.Now().Add(proxyVersionWait)
	if callerDeadline, ok := ctx.Deadline(); ok && callerDeadline.Before(deadline) {
		deadline = callerDeadline
	}
	job := parent.childWork()
	if !job.live {
		return proxyUnknownVersion
	}
	jobCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	answers := make(chan answer, 1)
	go func() {
		defer job.finish()
		out, err := runVersion(jobCtx, path, "--version", env)
		answers <- answer{out, err}
	}()
	select {
	case a := <-answers:
		if a.err != nil || contextEnded(jobCtx) != nil {
			return proxyUnknownVersion
		}
		return normalizeProxyVersion(a.out)
	case <-jobCtx.Done():
	}
	return proxyUnknownVersion
}

// normalizeProxyVersion is the first ASCII X.Y.Z of the trimmed output, each part spelled as JavaScript's String of
// its Number, or "unknown" when the output holds none.
func normalizeProxyVersion(out []byte) string {
	parts, ok := install.ParseVersion(strings.TrimSpace(string(out)))
	if !ok {
		return proxyUnknownVersion
	}
	text := make([]string, len(parts))
	for i, n := range parts {
		if math.IsInf(n, 1) {
			text[i] = "Infinity"
			continue
		}
		b, err := jsonx.EncodeWire(jsonx.WireValue{Kind: '0', Number: n})
		if err != nil {
			return proxyUnknownVersion
		}
		text[i] = string(b)
	}
	return strings.Join(text, ".")
}

// beginPublication atomically admits and registers an unresolved publication.
//
// It refuses, registering nothing, when publicationRefusalLocked gives a reason. Otherwise the unresolved result is
// counted in the writes barrier and the lifetime is marked publishing, in one section.
func (p *proxyOwner) beginPublication(ctx context.Context, r *proxyRun) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.publicationRefusalLocked(ctx, r) != nil {
		return false
	}
	p.writerStartLocked()
	r.publishing = true
	return true
}

// publicationRefusalLocked returns why r's record may not be published now, or nil: the start ended (startEnded),
// write authority was revoked, the lifetime's owner failed, it is retained or no longer registered, or its exit was
// already delivered. Each reason is final once it holds. The caller holds p.mu.
func (p *proxyOwner) publicationRefusalLocked(ctx context.Context, r *proxyRun) error {
	if err := p.startEnded(ctx); err != nil {
		return err
	}
	if !p.writable {
		return fmt.Errorf("model-gateway: the record of the proxy %d was not published: %w", r.child.pid, errProxyWritesRevoked)
	}
	if err := p.lifetimeRefusalLocked(r); err != nil {
		return err
	}
	if r.delivered {
		return fmt.Errorf("model-gateway: the proxy %d exited before its record was published", r.child.pid)
	}
	return nil
}

// publicationReturned publishes the store result and fixes whether the child can still be handed over.
//
// In one section it keeps a committed record as the lifetime's, keeps the error the store returned beside that commit
// fact, samples whether the exit was delivered before this result or the lifetime's owner failed or it was retained,
// clears publishing and only then releases the result's registration. It returns true when the child cannot be
// handed over for one of those reasons.
func (p *proxyOwner) publicationReturned(r *proxyRun, rec procinfo.Record, committed bool, err error) (ended bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if committed {
		r.child.record, r.child.published = rec, true
	}
	r.publicationErr = err
	ended = r.delivered || p.lifetimeRefusalLocked(r) != nil
	r.publishing = false
	p.writerDoneLocked()
	return ended
}

// admitMutation admits one imminent mutation against its action context and both write gates.
//
// It takes the supervisor's write gate first, without waiting, and then, under p.mu, refuses an ended ctx or a revoked
// write authority, giving the gate's admission back. The end of ctx is read from its sources: ctx itself with its
// deadline, and for a start's context the supervisor's preparation and the owner's effect context as well (startEnded),
// so a stop made just before the admission is never missed. An admitted mutation is counted twice in the same section:
// in the writes barrier, and as physical work, so that late cannot close while it is writing. The returned release
// ends both counts in one section, then the gate's admission, once; it is called when the mutation has returned.
func (p *proxyOwner) admitMutation(ctx context.Context) (func(), error) {
	leave, ok := p.shim.beginTaskWrite()
	if !ok {
		return nil, fmt.Errorf("%w: the supervisor's writes are closed", errProxyWritesRevoked)
	}
	p.mu.Lock()
	err := contextEnded(ctx)
	if ctx.Value(proxyStartAction{}) != nil {
		err = p.startEnded(ctx)
	}
	if err == nil && (!p.writable || p.workSealed) {
		err = errProxyWritesRevoked
	}
	if err != nil {
		p.mu.Unlock()
		leave()
		return nil, err
	}
	p.writerStartLocked()
	p.work++
	p.workChangedLocked()
	p.mu.Unlock()
	return sync.OnceFunc(func() {
		p.mu.Lock()
		p.writerDoneLocked()
		p.work--
		p.workChangedLocked()
		p.mu.Unlock()
		leave()
	}), nil
}

// rollback seals an unreported start and requests escalation even if the caller can no longer wait.
//
// It closes noStart first, then starts or joins the lifetime's one escalation, and waits for it to end or for ctx. It
// removes nothing: the exit task alone retires a committed record. It returns cause.
func (p *proxyOwner) rollback(ctx context.Context, r *proxyRun, cause error, parent *proxyWork) error {
	p.mu.Lock()
	if c := r.child; !isClosed(c.started) {
		closeOpen(c.noStart)
	}
	p.mu.Unlock()
	select {
	case <-p.beginEscalation(r, parent):
	case <-ctx.Done():
	}
	return cause
}

// isClosed reports whether ch is closed, without waiting.
func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// beginEscalation starts or joins the one coordinator for the lifetime.
//
// The first call, through escalate with no admission check, fixes the escalation's start E from the clock, its SIGKILL
// at E plus proxyEscalationStep and its expiry one step later, and counts its coordinator under parent, a live
// reference of the caller, all under r.dispatch and p.mu. An exit already
// delivered settles it as stopped with no signal; a lifetime whose owner failed has a failed, closed barrier already.
// Otherwise the TERM is queued and the coordinator queues the KILL when it is due and the exit is still not
// delivered, and fixes the outcome at the expiry. Every call returns the lifetime's stopped barrier; a caller that
// stops waiting cancels nothing.
func (p *proxyOwner) beginEscalation(r *proxyRun, parent *proxyWork) <-chan struct{} {
	_ = p.escalate(r, parent, nil)
	return r.child.stopped
}

// escalate decides under r.dispatch and p.mu whether r's one escalation begins now, and begins it when it does.
//
// admit, when it is not nil, is asked first in that section, and its error refuses the call: nothing is begun or
// latched, an escalation begun before goes on, and a later call may still begin one. Without a refusal an escalation
// already begun or settled is joined; otherwise E is sampled from the clock after both locks were taken, the outcome
// becomes stopping and the coordinator is counted under parent, a live reference of the caller, in the same section.
// Only that call then queues the TERM and starts the coordinator, once, through the lifetime's escalate.
func (p *proxyOwner) escalate(r *proxyRun, parent *proxyWork, admit func() error) error {
	c := r.child
	r.dispatch.Lock()
	p.mu.Lock()
	if admit != nil {
		if err := admit(); err != nil {
			p.mu.Unlock()
			r.dispatch.Unlock()
			return err
		}
	}
	if r.outcome != proxyNotStopping {
		p.mu.Unlock()
		r.dispatch.Unlock()
		return nil
	}
	start := time.Now()
	r.killAt, r.expiresAt = start.Add(proxyEscalationStep), start.Add(2*proxyEscalationStep)
	if r.delivered {
		p.settleLocked(r, proxyStopped)
		p.mu.Unlock()
		r.dispatch.Unlock()
		return nil
	}
	r.outcome = proxyStopping
	coordinator := parent.childWorkLocked()
	p.mu.Unlock()
	r.dispatch.Unlock()
	c.escalate.Do(func() {
		r.requestSignal(false)
		go p.coordinate(r, coordinator)
	})
	return nil
}

// coordinate is a lifetime's escalation coordinator. It queues the KILL at its time when the escalation is still
// stopping, and decides the expiry at its time; it never signals and never waits for an acknowledgement.
func (p *proxyOwner) coordinate(r *proxyRun, work *proxyWork) {
	defer work.finish()
	stopped := r.child.stopped
	timer := time.NewTimer(time.Until(r.killAt))
	defer timer.Stop()
	select {
	case <-stopped:
		return
	case <-timer.C:
	}
	r.dispatch.Lock()
	p.mu.Lock()
	p.advanceLocked(r, time.Now())
	kill := r.outcome == proxyStopping
	p.mu.Unlock()
	r.dispatch.Unlock()
	if kill {
		r.requestSignal(true)
	}
	for {
		timer.Reset(time.Until(r.expiresAt))
		select {
		case <-stopped:
			return
		case <-timer.C:
		}
		r.dispatch.Lock()
		p.mu.Lock()
		p.advanceLocked(r, time.Now())
		p.mu.Unlock()
		r.dispatch.Unlock()
	}
}

// stopOwned distinguishes a tracked match, a refused tracked request and an exact adopted stop.
//
// The caller's whole operation is bounded by the earlier of its deadline and proxyStopBound. A record whose process
// number a registered lifetime holds is stopped only when it is that lifetime's published record exactly; any other
// such record is refused, never adopted. A record of no registered lifetime is adopted only while no start is in
// flight and no other adopted stop holds its slot, which is refused as busy at once.
func (p *proxyOwner) stopOwned(ctx context.Context, rec procinfo.Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	opCtx, cancel := context.WithTimeout(ctx, proxyStopBound)
	defer cancel()
	p.mu.Lock()
	var tracked *proxyRun
	registered := p.failed != nil && p.failed.child.pid == rec.PID
	for c, r := range p.runs {
		if c.pid != rec.PID {
			continue
		}
		registered = true
		if c.published && c.record == rec && rec.StartToken != "" {
			tracked = r
		}
	}
	switch {
	case tracked != nil:
		work, ok := p.rootWorkLocked()
		p.mu.Unlock()
		if !ok {
			return errProxyWritesRevoked
		}
		defer work.finish()
		return p.stopTracked(opCtx, tracked, work)
	case registered:
		p.mu.Unlock()
		return errTrackedProxyMismatch
	case p.adopting:
		p.mu.Unlock()
		return errProxyAdoptionBusy
	case p.admitted > 0:
		p.mu.Unlock()
		return errProxyStartInFlight
	case !p.writable:
		p.mu.Unlock()
		return errProxyWritesRevoked
	}
	work, ok := p.rootWorkLocked()
	if !ok {
		p.mu.Unlock()
		return errProxyWritesRevoked
	}
	// The action is a child of the caller's operation context, so the caller's cancellation and its return reach it
	// synchronously; revokeWrites cancels it through adoptCancel in its own section.
	action, cancelAction := context.WithCancel(opCtx)
	p.adopting, p.adoptCancel = true, cancelAction
	authority := p.authority
	p.mu.Unlock()
	return p.stopAdopted(opCtx, action, cancelAction, rec, authority, work)
}

// stopTracked stops the registered lifetime r whose published record the caller named, on ctx. The stored record is
// read fresh by a job counted under work, on an action context that is a child of ctx, which the caller's
// cancellation and its return reach synchronously, and that revocation cancels as well. The decision to start or join
// r's one escalation is made by escalate under r.dispatch and p.mu, in the same section as its checks: ctx still live,
// write authority not revoked, r still registered and the fresh record still exactly r's. It returns nil when the
// escalation ended with the exit delivered, an error when it failed, and ctx's error when the caller stops waiting
// first, which ends no escalation already begun.
func (p *proxyOwner) stopTracked(ctx context.Context, r *proxyRun, work *proxyWork) error {
	type read struct {
		rec procinfo.Record
		err error
	}
	action, cancelAction := p.revocableContext(ctx)
	defer cancelAction()
	job := work.childWork()
	if !job.live {
		return errProxyWritesRevoked
	}
	reads := make(chan read, 1)
	go func() {
		defer job.finish()
		rec, err := p.store.ReadContext(action, proxyRecord)
		reads <- read{rec, err}
	}()
	var got read
	select {
	case got = <-reads:
	case <-action.Done():
		if err := ctx.Err(); err != nil {
			return err
		}
		return errProxyWritesRevoked
	}
	if got.err != nil && !errors.Is(got.err, procinfo.ErrMirrorRepair) {
		if err := contextEnded(ctx); err != nil {
			return err
		}
		return fmt.Errorf("%w: its stored record could not be read: %w", errTrackedProxyMismatch, got.err)
	}
	err := p.escalate(r, work, func() error {
		switch {
		case contextEnded(ctx) != nil:
			return contextEnded(ctx)
		case !p.writable:
			return errProxyWritesRevoked
		case p.runs[r.child] != r || got.rec != r.child.record:
			return fmt.Errorf("%w: its stored record was replaced", errTrackedProxyMismatch)
		}
		return nil
	})
	if err != nil {
		return err
	}
	select {
	case <-r.child.stopped:
	case <-ctx.Done():
		return ctx.Err()
	}
	r.dispatch.Lock()
	outcome := r.outcome
	r.dispatch.Unlock()
	if outcome != proxyStopped {
		return fmt.Errorf("model-gateway: could not confirm that the proxy (PID %d) exited", r.child.pid)
	}
	return nil
}

// stopAdopted runs the one adopted stop of rec as a job counted under work, on action, a child of ctx that revokeWrites
// cancels as well. A caller that stops waiting cancels action itself before it returns its own context's error. The
// job alone gives the adopted slot up: once the stop has physically returned it cancels action and, in one section,
// clears the slot and its cancel, and only then sends the stop's result, so that a caller that has the result finds
// the slot free.
func (p *proxyOwner) stopAdopted(ctx, action context.Context, cancelAction context.CancelFunc, rec procinfo.Record, authority ownership.Authority, work *proxyWork) error {
	results := make(chan error, 1)
	go func() {
		defer work.finish()
		err := p.adopt(action, rec, authority)
		cancelAction()
		p.mu.Lock()
		p.adopting, p.adoptCancel = false, nil
		p.mu.Unlock()
		results <- err
	}()
	select {
	case err := <-results:
		return err
	case <-ctx.Done():
		cancelAction()
		return ctx.Err()
	}
}

// adopt stops the process of an adopted record: the stored proxy record, read fresh, must be rec in every field and
// name this state root, this port and a start token, and the stop compares the whole record wherever it compares one.
func (p *proxyOwner) adopt(ctx context.Context, rec procinfo.Record, authority ownership.Authority) error {
	stored, err := p.store.ReadContext(ctx, proxyRecord)
	if err != nil && !errors.Is(err, procinfo.ErrMirrorRepair) {
		return err
	}
	if stored != rec || rec.Role != proxyRecord || rec.StateRoot != p.shim.state || rec.Port != p.port || rec.StartToken == "" {
		return fmt.Errorf("%w: the stored proxy record is not the record to stop", ownership.ErrNotOwned)
	}
	return authority.StopExact(ctx, proxyRecord, rec)
}

// record adds supervisor identity and pairs a start append attempt with its pending child serial.
//
// Every event gets the supervisor's component, process number and start time and its append is attempted through one
// admitted mutation. A proxy-started record consumes the pending serial; when its nested child names that lifetime's process
// number and the lifetime has no disposition yet, started is closed once the append attempt returned, unless write
// authority was revoked meanwhile or the lifetime was sealed without a start.
func (p *proxyOwner) record(event string, fields map[string]any) {
	var pending *proxyChild
	if event == "proxy-started" {
		p.mu.Lock()
		if c := p.children[p.pending]; c != nil && p.pending != 0 && childPID(fields) == c.pid && !isClosed(c.started) && !isClosed(c.noStart) {
			pending = c
		}
		p.pending = 0
		p.mu.Unlock()
	}
	p.journal(event, fields)
	if pending == nil {
		return
	}
	p.mu.Lock()
	if p.writable && !isClosed(pending.noStart) {
		closeOpen(pending.started)
	}
	p.mu.Unlock()
}

// childPID is the process number of the nested proxy child of a journal record's fields, or zero.
func childPID(fields map[string]any) int {
	child, _ := fields["child"].(map[string]any)
	pid, _ := child["pid"].(int)
	return pid
}

// journal appends event with fields and the supervisor's identity through one admitted mutation, and appends nothing
// when the admission is refused.
func (p *proxyOwner) journal(event string, fields map[string]any) {
	out := make(map[string]any, len(fields)+3)
	maps.Copy(out, fields)
	out["component"], out["pid"], out["startedAt"] = "supervisor", p.shim.pid, p.shim.startedAt
	release, err := p.admitMutation(p.effects)
	if err != nil {
		return
	}
	defer release()
	p.shim.files.Record(event, out)
}

// finishExit performs permitted cleanup or retires the registry entry without writing.
//
// It waits for the child's delivered exit or its owner's failure. A failed owner or a retained lifetime is retired
// with no write. Otherwise it waits for the lifetime's disposition or the revocation of write authority: after
// started it attempts to append proxy-exit with the child's exit code and signal, after noStart it appends nothing;
// then, unless authority was revoked, it removes the lifetime's committed record while it is still that record in
// every field, on a fresh context bounded by birthWait, and publishes whether it removed it before it releases that
// registration. Last it removes the lifetime from the registry and closes cleaned, whichever of these dispositions it
// took.
func (p *proxyOwner) finishExit(r *proxyRun, work *proxyWork) {
	defer work.finish()
	c := r.child
	select {
	case <-c.done:
	case <-r.unusable:
	}
	p.mu.Lock()
	writes := isClosed(c.done) && !r.retain
	p.mu.Unlock()
	if writes {
		select {
		case <-c.started:
		case <-c.noStart:
		case <-p.revoked:
		}
		p.mu.Lock()
		writes = p.writable
		started := isClosed(c.started)
		p.mu.Unlock()
		if writes && started {
			p.journal("proxy-exit", map[string]any{
				"child": map[string]any{"component": "proxy", "pid": c.pid}, "exitCode": r.exitCode, "signal": r.signal,
			})
		}
	}
	if writes {
		p.removeRecord(r, work)
	}
	p.mu.Lock()
	delete(p.children, c.serial)
	delete(p.runs, c)
	if p.pending == c.serial {
		p.pending = 0
	}
	p.mu.Unlock()
	close(c.cleaned)
}

// removeRecord removes r's committed record while it is still that record, compared in every field under the
// exclusion taken for the removal, registering the removal's result in the writes barrier until removed is published.
// Nothing is removed without a committed record or write authority; a failed removal is warned via warnLine under
// parent.
func (p *proxyOwner) removeRecord(r *proxyRun, parent *proxyWork) {
	c := r.child
	p.mu.Lock()
	remove := p.writable && c.published && !r.retain
	if remove {
		r.removing = true
		p.writerStartLocked()
	}
	rec := c.record
	p.mu.Unlock()
	if !remove {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(p.shim.lifetime), birthWait)
	removed, err := p.store.RemoveExactContext(ctx, proxyRecord, rec)
	cancel()
	p.mu.Lock()
	r.removed, r.removing = removed, false
	p.writerDoneLocked()
	p.mu.Unlock()
	if err != nil {
		p.warnLine(parent, fmt.Sprintf(removalWarning, proxyRecord, strings.ReplaceAll(err.Error(), "\n", "; ")))
	}
}

// snapshot returns the registered lifetimes in serial order without holding a lock for the caller.
func (p *proxyOwner) snapshot() []*proxyRun {
	p.mu.Lock()
	runs := slices.Collect(maps.Values(p.runs))
	p.mu.Unlock()
	slices.SortFunc(runs, func(a, b *proxyRun) int { return cmp.Compare(a.child.serial, b.child.serial) })
	return runs
}

// sealStarts resolves unreported starts after joining the monitor and all admitted starts.
//
// Each of runs without a disposition gets noStart, and a pending serial among them is dropped. Its precondition, which
// its caller establishes before it calls: the admissions are closed and every admitted start has returned (settled is
// closed), and the monitor's flight has been joined, its Record call included, so that every proxy-started append it
// attempted has returned. A waiter of the monitor's tick that returned is not such a join. A proxy-started append still
// being attempted when sealStarts runs would leave that lifetime with noStart, and no proxy-exit would follow the
// record.
func (p *proxyOwner) sealStarts(runs []*proxyRun) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, r := range runs {
		c := r.child
		if !isClosed(c.started) {
			closeOpen(c.noStart)
		}
		if p.pending == c.serial {
			p.pending = 0
		}
	}
}

// revokeWrites inhibits starts, seals effect roots, wakes cleanup and freezes the preferred failure.
//
// In one section it revokes write authority, inhibits starts, seals the effect roots, closes revoked, cancels the
// effect context of every evidence job and the action context of the adopted stop, and builds the failure from what is
// established there: the first lifetime whose exit could not be confirmed, with its process number, start token, last
// attempted signal and whether its record is kept, has none or is still unresolved; without one, a failure with
// serial zero whose record is unknown. A publication or removal still in flight leaves the record unknown. The first
// call's failure is frozen: every later call returns that same failure and changes nothing.
func (p *proxyOwner) revokeWrites() *proxyStopFailure {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.revocation != nil {
		return p.revocation
	}
	p.writable, p.inhibited, p.workSealed = false, true, true
	p.workChangedLocked()
	closeOpen(p.revoked)
	p.cancelEffects()
	if p.adoptCancel != nil {
		p.adoptCancel()
	}
	p.revocation = &proxyStopFailure{record: proxyRecordUnknown}
	if r := p.failed; r != nil {
		c := r.child
		state := proxyRecordAbsent
		switch {
		case r.publishing, r.removing:
			state = proxyRecordUnknown
		case c.published && !r.removed:
			state = proxyRecordKept
		}
		p.revocation = &proxyStopFailure{serial: c.serial, pid: c.pid, token: c.token, lastSignal: c.lastSignal, record: state}
	}
	return p.revocation
}

// quiesce seals the effect roots and waits until stop, the stop's own live root reference, is the only counted work
// left, or until deadline. It reports whether only stop is left. Sealing refuses every new root and every new
// mutation; work already counted, and the cleanup it registers under its own live reference, goes on and is waited
// for. The caller releases stop afterwards, which closes late.
func (p *proxyOwner) quiesce(stop *proxyWork, deadline time.Time) bool {
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.workSealed {
		p.workSealed = true
		p.workChangedLocked()
	}
	for {
		if stop.live && p.work == 1 {
			return true
		}
		changed := p.workChanged
		p.mu.Unlock()
		select {
		case <-changed:
		case <-timer.C:
			p.mu.Lock()
			return stop.live && p.work == 1
		}
		p.mu.Lock()
	}
}

// writesIdle returns the current barrier for admitted mutations and publication or removal results.
func (p *proxyOwner) writesIdle() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.idle
}
