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
	"context"
	"errors"
	"os/exec"
	"sync"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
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
// It is to give one of two forms. For a child whose exit could not be confirmed it names the child's process number
// and says whether its pid record is kept or it has none. For a join that failed or a state that is unresolved it is
// generic, names no process number and says that whether a proxy is still running is unknown. No failure value is
// created yet and nothing calls it; until then it returns the empty string.
func (f *proxyStopFailure) Error() string { return "" }

// ProxyPort validates the configured port before converting it to the wire type.
func ProxyPort(lookup config.LookupEnv) (uint16, error) {
	n, err := portSetting(config.ProxyPort.Get(lookup), "CODEX_GATEWAY_PROXY_PORT")
	return uint16(n), err
}

// newProxyOwner creates an idle owner with open start and write admissions.
func newProxyOwner(s *shim, port uint16, opts Options) *proxyOwner { panic("not implemented") }

// options binds all recovery collaborators to this owner's root and port.
func (p *proxyOwner) options() proxyrecovery.Options {
	return proxyrecovery.Options{
		Managed: p.managed, Port: p.port, Now: time.Now, Probe: proxyrecovery.ModelsProbe(p.port),
		Listening: p.listening, BinaryExists: p.binaryExists, Resolve: p.resolve, Start: p.start,
		StopOwned: p.stopOwned, Recorded: p.recorded, WaitRelease: p.waitRelease, Record: p.record,
	}
}

// rootWork registers an effect root unless roots have been sealed.
func (p *proxyOwner) rootWork() (*proxyWork, bool) { panic("not implemented") }

// childWork registers required work before its live parent returns.
func (w *proxyWork) childWork() *proxyWork { panic("not implemented") }

// finish releases the reference once its physical work has returned.
func (w *proxyWork) finish() { panic("not implemented") }

// listening distinguishes confirmed absence, visible occupancy and inconclusive evidence.
func (p *proxyOwner) listening(ctx context.Context) (bool, error) { panic("not implemented") }

// binaryExists reports whether the installed path names a regular file.
func (p *proxyOwner) binaryExists() bool { panic("not implemented") }

// resolve classifies the listener using this root's proxy authority.
func (p *proxyOwner) resolve(ctx context.Context) (ownership.Owner, error) { panic("not implemented") }

// recorded returns a freshly read proxy record only when its pid matches.
func (p *proxyOwner) recorded(ctx context.Context, pid int) (procinfo.Record, error) {
	panic("not implemented")
}

// waitRelease returns true only on observed absence within its finite budget.
func (p *proxyOwner) waitRelease(ctx context.Context) bool { panic("not implemented") }

// start admits, spawns and tracks one child or transfers no child to the monitor.
func (p *proxyOwner) start(ctx context.Context) (proxyrecovery.Child, error) {
	panic("not implemented")
}

// closeAdmissions refuses new starts and returns the barrier for admitted starts to return.
func (p *proxyOwner) closeAdmissions() <-chan struct{} { panic("not implemented") }

// register assigns a new serial and starts process ownership, observation and exit cleanup.
func (p *proxyOwner) register(cmd *exec.Cmd, parent *proxyWork) *proxyRun { panic("not implemented") }

// ownProcess alone signals, waits for or releases this direct child.
func (p *proxyOwner) ownProcess(r *proxyRun, work *proxyWork) { panic("not implemented") }

// publishObservation orders the observer's result against dispatch.
func (p *proxyOwner) publishObservation(r *proxyRun, err error) { panic("not implemented") }

// requestSignal queues one durable signal request and returns its unique acknowledgement.
func (r *proxyRun) requestSignal(kill bool) <-chan struct{} { panic("not implemented") }

// closeDispatchLocked refuses all unattempted slots before reap, release or escalation expiry.
func (r *proxyRun) closeDispatchLocked() { panic("not implemented") }

// advanceLocked fixes any due escalation outcome under dispatch and registry exclusion.
func (p *proxyOwner) advanceLocked(r *proxyRun, now time.Time) { panic("not implemented") }

// deliverExit publishes confirmed exit after enforcing the deadline against the delivery itself.
func (p *proxyOwner) deliverExit(r *proxyRun) { panic("not implemented") }

// signalAttempts returns an ordered copy of the OS signal calls actually attempted.
func (r *proxyRun) signalAttempts() []string { panic("not implemented") }

// failOwner retains the failed owner's evidence and wakes cleanup without claiming an exit.
func (p *proxyOwner) failOwner(r *proxyRun, err error) { panic("not implemented") }

// track samples pinned identity and attempts the record publication.
func (p *proxyOwner) track(ctx context.Context, r *proxyRun, image procinfo.Image, parent *proxyWork) error {
	panic("not implemented")
}

// proxyVersion bounds this caller's wait while a registered job owns the synchronous version query.
func (p *proxyOwner) proxyVersion(ctx context.Context, parent *proxyWork, path string, env []string) string {
	panic("not implemented")
}

// beginPublication atomically admits and registers an unresolved publication.
func (p *proxyOwner) beginPublication(ctx context.Context, r *proxyRun) bool {
	panic("not implemented")
}

// publicationReturned publishes the store result and fixes whether delivered exit preceded it.
func (p *proxyOwner) publicationReturned(r *proxyRun, rec procinfo.Record, committed bool, err error) (exitBefore bool) {
	panic("not implemented")
}

// admitMutation admits one imminent mutation against its action context and both write gates.
func (p *proxyOwner) admitMutation(ctx context.Context) (func(), error) { panic("not implemented") }

// rollback seals an unreported start and requests escalation even if the caller can no longer wait.
func (p *proxyOwner) rollback(ctx context.Context, r *proxyRun, cause error, parent *proxyWork) error {
	panic("not implemented")
}

// beginEscalation starts or joins the one coordinator for the lifetime.
func (p *proxyOwner) beginEscalation(r *proxyRun, parent *proxyWork) <-chan struct{} {
	panic("not implemented")
}

// stopOwned distinguishes a tracked match, a refused tracked request and an exact adopted stop.
func (p *proxyOwner) stopOwned(ctx context.Context, rec procinfo.Record) error {
	panic("not implemented")
}

// record adds supervisor identity and pairs a start append attempt with its pending child serial.
func (p *proxyOwner) record(event string, fields map[string]any) { panic("not implemented") }

// finishExit performs permitted cleanup or retires the registry entry without writing.
func (p *proxyOwner) finishExit(r *proxyRun, work *proxyWork) { panic("not implemented") }

// snapshot returns the registered lifetimes in serial order without holding a lock for the caller.
func (p *proxyOwner) snapshot() []*proxyRun { panic("not implemented") }

// sealStarts resolves unreported starts after joining the monitor and all admitted starts.
func (p *proxyOwner) sealStarts(runs []*proxyRun) { panic("not implemented") }

// revokeWrites inhibits starts, seals effect roots, wakes cleanup and freezes the preferred failure.
func (p *proxyOwner) revokeWrites() *proxyStopFailure { panic("not implemented") }

// writesIdle returns the current barrier for admitted mutations and publication or removal results.
func (p *proxyOwner) writesIdle() <-chan struct{} { panic("not implemented") }
