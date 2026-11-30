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

package gatewaytest

import "context"

// NativeWorker is the supervised worker role of the native fixture.
//
// One staged image of this role answers both the exact invocation "version" and the exact invocation "serve-worker",
// so an original worker and its replacements run from the same path. Any other argument list exits 64 silently.
const NativeWorker NativeRole = 'w'

// NativeWorkerMode selects the worker's behavior after its first handled TERM.
type NativeWorkerMode byte

const (
	// NativeExitAfterTERM acknowledges the first handled TERM and then exits with status zero without waiting for
	// the controller.
	NativeExitAfterTERM NativeWorkerMode = 1
	// NativeStayAfterTERM acknowledges the first handled TERM and keeps running, across the end of its liveness
	// pipe too; it then ends only by an authenticated voluntary exit, KILL, its alarm or fixture failure.
	NativeStayAfterTERM NativeWorkerMode = 2
)

// NativeWorkerID identifies one independently witnessed worker launch.
//
// Generation is the launch's MODEL_GATEWAY_WORKER_GENERATION, 32 lowercase hexadecimal digits; PID is the process
// the consumer itself started or observed; Port is the port of the listener the launch inherited.
type NativeWorkerID struct {
	Generation string
	PID        int
	Port       uint16
}

// NativeWorkerEventKind names one kind of event in a worker launch's ordered stream.
type NativeWorkerEventKind byte

const (
	// NativeWorkerReady follows the complete listening report and the installed TERM handler; it is the first event,
	// with sequence 1.
	NativeWorkerReady NativeWorkerEventKind = iota + 1
	// NativeWorkerTERM acknowledges the first TERM the worker handled; it is sent once.
	NativeWorkerTERM
	// NativeWorkerRetired follows the supervisor's matching retirement reply on the inherited drain channel; it is
	// sent once.
	NativeWorkerRetired
	// NativeWorkerRefused reports a refused handoff after admission; it is the only event of its launch, which then
	// exits 64.
	NativeWorkerRefused
	// NativeWorkerExiting accepts an authenticated exit command for the worker's own generation; the worker exits
	// with the commanded status right after it. It answers one outstanding command and ends the stream: no event
	// follows it. It does not prove the exit, which only the collected wait status proves.
	NativeWorkerExiting
	// NativeWorkerDenied refuses an exit command for another generation or with another token; it answers one
	// outstanding command, is not terminal, and the worker keeps running.
	NativeWorkerDenied
)

// NativeWorkerRefusal is the reason a worker gives for refusing its handoff.
//
// The values are wire values. When a handoff has several defects the worker reports the first by precedence:
// the environment, then a missing or unusable slot, then an alias, then a role-specific defect of a slot, then an
// admitted identity that differs from the inherited one.
type NativeWorkerRefusal byte

const (
	// NativeRefusedEnvironment is a missing, repeated or malformed handoff setting, or a forbidden or missing
	// environment entry.
	NativeRefusedEnvironment NativeWorkerRefusal = 1
	// NativeRefusedReport is a missing or unusable report slot, descriptor 3.
	NativeRefusedReport NativeWorkerRefusal = 2
	// NativeRefusedLiveness is a missing or unusable liveness slot, descriptor 4.
	NativeRefusedLiveness NativeWorkerRefusal = 3
	// NativeRefusedListener is a missing or unusable listener slot, descriptor 5.
	NativeRefusedListener NativeWorkerRefusal = 4
	// NativeRefusedDrain is a missing or unusable drain slot, descriptor 6.
	NativeRefusedDrain NativeWorkerRefusal = 5
	// NativeRefusedAlias is one file identity, by device and inode, inherited in two of the slots 3 to 6.
	NativeRefusedAlias NativeWorkerRefusal = 6
	// NativeRefusedIdentity is an admitted generation or port that differs from the inherited one.
	NativeRefusedIdentity NativeWorkerRefusal = 7
)

// NativeWorkerEvent identifies an authenticated event in one launch's ordered stream.
//
// Every event but a refusal carries the launch's generation, its kernel process ID and its sequence number, which
// counts emitted events from 1. A refusal carries Kind and Reason only; its other fields are zero.
type NativeWorkerEvent struct {
	Kind       NativeWorkerEventKind
	Generation string
	PID        int
	Sequence   uint64
	Reason     NativeWorkerRefusal
}

// PrepareNativeWorker stages one launcher with separate finite version and worker admission budgets.
//
// The image is verified and staged as PrepareNativeFixture does. Beside it, in the same private directory, a file
// named tickets holds versions version tickets and then workers worker tickets, each 16 random bytes, after the two
// counts as single bytes; it is created exclusively by this controller with mode 0400. Each count is 0 to 16 and
// their sum is at least 1; any other budget is refused before anything is created. The staged basename is
// mgwf1.w.<controller-pid>.<trial-id>.<tickets-dev>.<tickets-ino>, in canonical decimal for the numbers and 32
// lowercase hexadecimal digits for the trial ID, so it discloses no ticket. Close removes only the entries whose
// identity is still the one the trial created, the tickets file included.
func PrepareNativeWorker(env Environment, dir string, versions, workers int) (*NativeTrial, error) {
	panic("not implemented")
}

// AcceptLaunch authenticates and consumes one indexed ticket without admitting or owning the child.
//
// role is NativeVersion or NativeWorker and index is zero-based within that role's bank. A ticket authorizes one
// authentication attempt: it is consumed when a connection is accepted for it, before authentication, and a failed
// authentication never restores it; a later call for it returns ErrNativeCapabilityConsumed before any listener
// I/O. When no connection arrives before ctx ends or the accept limit passes, the ticket is cancelled for good and a
// later call for it also returns ErrNativeCapabilityConsumed. A role or index outside the trial's budget is refused
// with ErrNativeProtocol before any listener I/O, so a connection that is waiting stays queued. Every refused
// authentication wraps ErrNativeProtocol. The returned peer is not admitted.
func (t *NativeTrial) AcceptLaunch(ctx context.Context, role NativeRole, index int) (*NativePeer, error) {
	panic("not implemented")
}

// AdmitWorker binds the authenticated peer to the observed launch and selects its TERM behavior.
//
// id.PID must be the peer's kernel process ID, or the peer is refused with ErrNativeUnbound and closed; its ticket
// stays consumed. A generation that is not 32 lowercase hexadecimal digits, a zero port, an unknown mode or a token
// that is not 64 lowercase hexadecimal digits is refused with ErrNativeProtocol, and no ADMIT frame is sent. Only a
// peer accepted for NativeWorker may be admitted this way; Admit refuses such a peer.
func (p *NativePeer) AdmitWorker(ctx context.Context, id NativeWorkerID, mode NativeWorkerMode, token string) error {
	panic("not implemented")
}

// ReadWorkerEvent receives the next event of an admitted worker launch, in the order the worker emitted it.
//
// The reader checks each frame's header, kind, exact payload length, process ID, generation and exactly-next
// sequence number against the admitted launch and the events already delivered: READY or a refusal comes first,
// TERM and RETIRED at most once each, EXITING or DENIED only in answer to an outstanding ExitWorker command, and
// nothing after a refusal or EXITING. No frame is skipped. A malformed, truncated,
// unknown or out-of-order frame, an end of stream and an ended ctx each return an error wrapping ErrNativeProtocol
// and close the peer; every later call fails as well. Close interrupts a blocked read.
func (p *NativePeer) ReadWorkerEvent(ctx context.Context) (NativeWorkerEvent, error) {
	panic("not implemented")
}

// ExitWorker commands the ready worker to exit at once with status, naming its generation and run token.
//
// ExitWorker writes the command and proves nothing else. A well-formed generation and token are sent as given,
// even when they are not the launch's own, so that the worker itself decides: it answers NativeWorkerExiting and
// exits with status when both equal the values it was admitted with, and NativeWorkerDenied otherwise, after which
// it keeps running. Each command has exactly one answer, read with ReadWorkerEvent; only the collected wait status
// proves the exit. A generation that is not 32 lowercase hexadecimal digits or a token that is not 64 is refused
// locally with ErrNativeProtocol before anything is sent. The command is neither a signal nor the end of the
// control connection.
func (p *NativePeer) ExitWorker(ctx context.Context, generation, token string, status uint8) error {
	panic("not implemented")
}
