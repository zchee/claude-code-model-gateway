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

// The proxy's child owner and the ordered stop are not called by the supervisor until it starts a proxy monitor.
// Every build of the package's tests refers to their declarations here, with their declared types, so that no build
// reports them as unused before that and every build fails when a declaration changes.

package serveshim

import (
	"context"
	"os/exec"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery"
)

var (
	_ func() error                                                                    = proxyProcessSupported
	_ func(*shim, uint16, Options) *proxyOwner                                        = newProxyOwner
	_ func(*proxyOwner) proxyrecovery.Options                                         = (*proxyOwner).options
	_ func(*proxyOwner) (*proxyWork, bool)                                            = (*proxyOwner).rootWork
	_ func(*proxyWork) *proxyWork                                                     = (*proxyWork).childWork
	_ func(*proxyWork)                                                                = (*proxyWork).finish
	_ func(*proxyOwner, context.Context) (bool, error)                                = (*proxyOwner).listening
	_ func(*proxyOwner) bool                                                          = (*proxyOwner).binaryExists
	_ func(*proxyOwner, context.Context) (ownership.Owner, error)                     = (*proxyOwner).resolve
	_ func(*proxyOwner, context.Context, int) (procinfo.Record, error)                = (*proxyOwner).recorded
	_ func(*proxyOwner, context.Context) bool                                         = (*proxyOwner).waitRelease
	_ func(*proxyOwner, context.Context) (proxyrecovery.Child, error)                 = (*proxyOwner).start
	_ func(*proxyOwner) <-chan struct{}                                               = (*proxyOwner).closeAdmissions
	_ func(*proxyOwner, *exec.Cmd, *proxyWork) *proxyRun                              = (*proxyOwner).register
	_ func(*proxyOwner, *proxyRun, *proxyWork)                                        = (*proxyOwner).ownProcess
	_ func(*proxyOwner, *proxyRun, error)                                             = (*proxyOwner).publishObservation
	_ func(*proxyRun, bool) <-chan struct{}                                           = (*proxyRun).requestSignal
	_ func(*proxyRun)                                                                 = (*proxyRun).closeDispatchLocked
	_ func(*proxyOwner, *proxyRun, time.Time)                                         = (*proxyOwner).advanceLocked
	_ func(*proxyOwner, *proxyRun)                                                    = (*proxyOwner).deliverExit
	_ func(*proxyRun) []string                                                        = (*proxyRun).signalAttempts
	_ func(*proxyOwner, *proxyRun, error)                                             = (*proxyOwner).failOwner
	_ func(*proxyOwner, context.Context, *proxyRun, procinfo.Image, *proxyWork) error = (*proxyOwner).track
	_ func(*proxyOwner, context.Context, *proxyWork, string, []string) string         = (*proxyOwner).proxyVersion
	_ func(*proxyOwner, context.Context, *proxyRun) bool                              = (*proxyOwner).beginPublication
	_ func(*proxyOwner, *proxyRun, procinfo.Record, bool, error) bool                 = (*proxyOwner).publicationReturned
	_ func(*proxyOwner, context.Context) (func(), error)                              = (*proxyOwner).admitMutation
	_ func(*proxyOwner, context.Context, *proxyRun, error, *proxyWork) error          = (*proxyOwner).rollback
	_ func(*proxyOwner, *proxyRun, *proxyWork) <-chan struct{}                        = (*proxyOwner).beginEscalation
	_ func(*proxyOwner, context.Context, procinfo.Record) error                       = (*proxyOwner).stopOwned
	_ func(*proxyOwner, string, map[string]any)                                       = (*proxyOwner).record
	_ func(*proxyOwner, *proxyRun, *proxyWork)                                        = (*proxyOwner).finishExit
	_ func(*proxyOwner) []*proxyRun                                                   = (*proxyOwner).snapshot
	_ func(*proxyOwner, []*proxyRun)                                                  = (*proxyOwner).sealStarts
	_ func(*proxyOwner) *proxyStopFailure                                             = (*proxyOwner).revokeWrites
	_ func(*proxyOwner) <-chan struct{}                                               = (*proxyOwner).writesIdle
	_ func(*proxyStopFailure) string                                                  = (*proxyStopFailure).Error
	_ func(*shim, Options) error                                                      = (*shim).configureProxy
	_ func(*shim, time.Duration)                                                      = (*shim).startProxyTicks
	_ func(*shim, context.Context, time.Duration)                                     = (*shim).runProxyTicks
	_ func(*shim, *shutdownDecision) *proxyStopFailure                                = (*shim).stopProxy
	_ func(*shim, *proxyWork) *proxyStopFailure                                       = (*shim).incompleteProxyStop
	_ func(*shim) (func(), bool)                                                      = (*shim).beginTaskWrite
	_ func(proxyPublicationPhase, int, bool, error)                                   = testHooks{}.proxyPublication
	_ func(time.Time, time.Time, <-chan struct{}, <-chan struct{})                    = testHooks{}.proxyStopWindow
	_ func(int)                                                                       = testHooks{}.proxyExitDelivered
	_ func()                                                                          = testHooks{}.proxyStarting
	_                                                                                 = [...]proxyEscalationOutcome{proxyNotStopping, proxyStopping, proxyStopped, proxyStopFailed}
	_                                                                                 = [...]proxyRecordState{proxyRecordUnknown, proxyRecordAbsent, proxyRecordKept}
	_                                                                                 = [...]proxyPublicationPhase{proxyPublicationReturning, proxyPublicationFixed}
	_                                                                                 = [...]error{errTrackedProxyMismatch, errProxyAdoptionBusy}
)

// Every field of the owner's state is referred to as well.
var _ = func(s *shim, d *shutdownDecision, c *proxyChildren, ch *proxyChild, p *proxyOwner, r *proxyRun, q *proxyRequest, w *proxyWork, f *proxyStopFailure) []any {
	return []any{
		s.proxy, s.proxyMonitor, s.proxyTickCtx, s.proxyTickCancel, s.proxyTickDone, s.proxyTickClaimed, d.proxyFailure,
		&c.mu, c.closed, c.admitted, c.settled, c.inhibited, c.writable, c.nextSerial, c.children,
		ch.serial, ch.cmd, ch.pid, ch.token, ch.done, ch.record, ch.published, ch.started, ch.noStart, &ch.escalate,
		ch.stopped, ch.lastSignal, ch.cleaned,
		&p.proxyChildren, p.shim, p.port, p.managed, p.binary, p.probe, p.store, p.authority, p.effects, p.cancelEffects, p.runs,
		p.pending, p.failed, p.adopting, p.failure, p.revoked, p.idle, p.late, p.workChanged, p.writers, p.work,
		p.workSealed, p.lateClosed,
		r.child, &r.dispatch, r.dispatchClosed, r.killAt, r.expiresAt, r.outcome, r.requests, r.wake, r.attempted,
		r.identityRead, r.unusable, r.observerErr, r.ownerErr, r.observationReturned, r.observed, r.delivered,
		r.publishing, r.removing, r.removed, r.retain, r.exitCode, r.signal,
		q.queued, q.resolved, q.attempted, q.err, q.ack,
		w.owner, w.live,
		f.serial, f.pid, f.token, f.lastSignal, f.record,
	}
}
