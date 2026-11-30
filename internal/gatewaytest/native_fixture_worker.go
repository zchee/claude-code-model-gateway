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

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"syscall"
	"time"
)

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
	if versions < 0 || workers < 0 || versions > nativeMaxBank || workers > nativeMaxBank || versions+workers < 1 {
		return nil, fmt.Errorf("%w: a budget of %d version and %d worker tickets", ErrNativeImage, versions, workers)
	}
	return stageNativeTrial(env, dir, NativeWorker, nativeFixtureIdentity, func(t *NativeTrial, trialID string) (string, error) {
		id, err := t.writeTickets(trialID, versions, workers)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("mgwf1.%c.%d.%s.%d.%d", rune(NativeWorker), os.Getpid(), trialID, id.dev, id.ino), nil
	})
}

// AcceptLaunch authenticates and consumes one indexed ticket without admitting or owning the child.
//
// role is NativeVersion or NativeWorker in a worker trial and NativeScriptedVersion in a scripted trial, and index
// is zero-based within that role's bank; a trial holds no bank for any other role. A ticket authorizes one
// authentication attempt: it is consumed when a connection is accepted for it, before authentication, and a failed
// authentication never restores it; a later call for it returns ErrNativeCapabilityConsumed before any listener
// I/O. When no connection arrives before ctx ends or the accept limit passes, the ticket is cancelled for good and a
// later call for it also returns ErrNativeCapabilityConsumed. A role or index outside the trial's budget is refused
// with ErrNativeProtocol before any listener I/O, so a connection that is waiting stays queued. Every refused
// authentication wraps ErrNativeProtocol. The returned peer is not admitted.
func (t *NativeTrial) AcceptLaunch(ctx context.Context, role NativeRole, index int) (*NativePeer, error) {
	t.op.Lock()
	defer t.op.Unlock()
	t.mu.Lock()
	closed := t.closed
	bank := t.tickets[role]
	inBudget := (role == NativeVersion || role == NativeWorker || role == NativeScriptedVersion) && index >= 0 && index < len(bank)
	var ticket [nativeSecretLen]byte
	burned := false
	if inBudget {
		ticket, burned = bank[index], t.burned[role][index]
	}
	t.mu.Unlock()
	switch {
	case closed:
		return nil, fmt.Errorf("%w: trial closed", ErrNativeProtocol)
	case !inBudget:
		return nil, fmt.Errorf("%w: role %q has no ticket %d in this trial", ErrNativeProtocol, rune(role), index)
	case burned:
		return nil, ErrNativeCapabilityConsumed
	}
	// A context that already ended cancels the expectation here, synchronously: the callback that would cut the
	// accept short runs on its own goroutine, and a connection already queued could win the race against it.
	if err := ctx.Err(); err != nil {
		t.mu.Lock()
		t.burned[role][index] = true
		t.mu.Unlock()
		return nil, fmt.Errorf("%w: accept: %w", ErrNativeProtocol, err)
	}

	deadline := time.Now().Add(nativeAcceptLimit)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	var conn *net.UnixConn
	err := t.listener.SetDeadline(deadline)
	if err == nil {
		release := watchContext(ctx, func() { _ = t.listener.SetDeadline(time.Unix(1, 0)) })
		conn, err = t.listener.AcceptUnix()
		release()
	}
	// The expectation ends here whatever happened: a ticket is burned by the connection accepted for it, and an
	// accept that acquired none cancels it, so a later child can never complete it.
	t.mu.Lock()
	t.burned[role][index] = true
	if err != nil {
		t.mu.Unlock()
		return nil, fmt.Errorf("%w: accept: %w", ErrNativeProtocol, redact(err))
	}
	// A connection accepted after ctx ended gets no CHALLENGE: it is closed here and its ticket stays burned. A
	// cancellation after this check is left to the check that decides publication, after authentication.
	if err := ctx.Err(); err != nil {
		t.mu.Unlock()
		return nil, errors.Join(fmt.Errorf("%w: accept: %w", ErrNativeProtocol, err), redact(conn.Close()))
	}
	accepted := time.Now()
	peer := &NativePeer{trial: t, conn: conn, role: role, end: accepted.Add(lifetime(role) + nativeLifeMargin)}
	t.peers = append(t.peers, peer)
	t.mu.Unlock()
	if err := peer.authenticatePrefixed(ctx, []byte{byte(index)}, ticket, accepted.Add(nativeHandshake)); err != nil {
		if !errors.Is(err, ErrNativeProtocol) {
			err = fmt.Errorf("%w: %w", ErrNativeProtocol, redact(err))
		}
		return nil, errors.Join(err, peer.Close())
	}
	// An authentication that completed after ctx ended is not published: the caller gave up on this launch.
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(fmt.Errorf("%w: %w", ErrNativeProtocol, err), peer.Close())
	}
	return peer, nil
}

// AdmitWorker binds the authenticated peer to the observed launch and selects its TERM behavior.
//
// id.PID must be the peer's kernel process ID, or the peer is refused with ErrNativeUnbound and closed; its ticket
// stays consumed. A generation that is not 32 lowercase hexadecimal digits, a zero port, an unknown mode or a token
// that is not 64 lowercase hexadecimal digits is refused with ErrNativeProtocol, and no ADMIT frame is sent. Only a
// peer accepted for NativeWorker may be admitted this way; Admit refuses such a peer.
func (p *NativePeer) AdmitWorker(ctx context.Context, id NativeWorkerID, mode NativeWorkerMode, token string) error {
	return p.transition(p.role == NativeWorker, []nativeState{nativeAuthenticated}, func() error {
		var generation [nativeSecretLen]byte
		var secret [2 * nativeSecretLen]byte
		switch {
		case !decodeLowerHex(generation[:], id.Generation):
			return fmt.Errorf("%w: generation is not 32 lowercase hexadecimal digits", ErrNativeProtocol)
		case id.Port == 0:
			return fmt.Errorf("%w: port zero", ErrNativeProtocol)
		case mode != NativeExitAfterTERM && mode != NativeStayAfterTERM:
			return fmt.Errorf("%w: unknown worker mode", ErrNativeProtocol)
		case !decodeLowerHex(secret[:], token):
			return fmt.Errorf("%w: run token is not 64 lowercase hexadecimal digits", ErrNativeProtocol)
		}
		if err := p.bind(id.PID); err != nil {
			return err
		}
		payload := make([]byte, 0, nativeWorkerAdmitLen)
		payload = append(payload, byte(mode))
		payload = append(payload, generation[:]...)
		payload = binary.BigEndian.AppendUint16(payload, id.Port)
		payload = append(payload, secret[:]...)
		if err := p.send(ctx, p.end, nativeOpAdmit, payload); err != nil {
			return err
		}
		p.worker = &nativeWorkerState{generation: generation, text: id.Generation}
		p.state = nativeAdmitted
		return nil
	})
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
	var ev NativeWorkerEvent
	allowed := []nativeState{nativeAdmitted, nativeReady, nativeFinished}
	err := p.transition(p.role == NativeWorker, allowed, func() error {
		op, payload, err := p.receiveWorkerFrame(ctx)
		if err != nil {
			return err
		}
		ev, err = p.worker.accept(p.state, p.pid, op, payload)
		if err != nil {
			return err
		}
		switch ev.Kind {
		case NativeWorkerReady:
			p.state = nativeReady
		case NativeWorkerRefused, NativeWorkerExiting:
			p.state = nativeFinished
		}
		return nil
	})
	if err != nil {
		return NativeWorkerEvent{}, err
	}
	return ev, nil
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
	payload := make([]byte, nativeWorkerExitLen)
	if !decodeLowerHex(payload[:nativeSecretLen], generation) || !decodeLowerHex(payload[nativeSecretLen:3*nativeSecretLen], token) {
		return fmt.Errorf("%w: exit command with a malformed generation or run token", ErrNativeProtocol)
	}
	payload[3*nativeSecretLen] = status
	return p.transition(p.role == NativeWorker, []nativeState{nativeReady}, func() error {
		if p.worker.outstanding {
			return fmt.Errorf("%w: an exit command is already outstanding", ErrNativeProtocol)
		}
		if err := p.send(ctx, p.end, nativeOpWorkerExit, payload); err != nil {
			return err
		}
		p.worker.outstanding = true
		return nil
	})
}

const (
	nativeTicketsName    = "tickets"
	nativeMaxBank        = 16
	nativeWorkerEventLen = nativeSecretLen + 4 + 8
	nativeWorkerAdmitLen = 1 + nativeSecretLen + 2 + 2*nativeSecretLen
	nativeWorkerExitLen  = 3*nativeSecretLen + 1
)

// The worker role's opcodes follow the fixed ones. EXIT is the controller's command; EXITING and DENIED answer it.
const (
	nativeOpWorkerTERM    byte = 15
	nativeOpWorkerRefused byte = 16
	nativeOpWorkerRetired byte = 17
	nativeOpWorkerExit    byte = 18
	nativeOpWorkerExiting byte = 19
	nativeOpWorkerDenied  byte = 20
)

// nativeWorkerState is what an admitted worker peer knows about its launch's stream; the peer's mu guards it.
type nativeWorkerState struct {
	generation  [nativeSecretLen]byte
	text        string // The generation as admitted, 32 lowercase hexadecimal digits.
	sequence    uint64 // The sequence number of the last delivered event.
	term        bool
	retired     bool
	outstanding bool // An exit command was sent and its answer not yet delivered.
}

// accept decides whether a received frame is the next legal event of the stream in state and returns it. The
// error names only the rule that failed, never a received value.
func (w *nativeWorkerState) accept(state nativeState, pid int, op byte, payload []byte) (NativeWorkerEvent, error) {
	if state == nativeFinished {
		return NativeWorkerEvent{}, fmt.Errorf("%w: a frame after the end of the worker's stream", ErrNativeProtocol)
	}
	if op == nativeOpWorkerRefused {
		reason := NativeWorkerRefusal(payload[0])
		if state != nativeAdmitted || reason < NativeRefusedEnvironment || reason > NativeRefusedIdentity {
			return NativeWorkerEvent{}, fmt.Errorf("%w: a refusal out of order or with an unknown reason", ErrNativeProtocol)
		}
		return NativeWorkerEvent{Kind: NativeWorkerRefused, Reason: reason}, nil
	}
	var kind NativeWorkerEventKind
	var legal bool
	switch op {
	case nativeOpReady:
		kind, legal = NativeWorkerReady, state == nativeAdmitted
	case nativeOpWorkerTERM:
		kind, legal = NativeWorkerTERM, state == nativeReady && !w.term
	case nativeOpWorkerRetired:
		kind, legal = NativeWorkerRetired, state == nativeReady && !w.retired
	case nativeOpWorkerExiting:
		kind, legal = NativeWorkerExiting, state == nativeReady && w.outstanding
	case nativeOpWorkerDenied:
		kind, legal = NativeWorkerDenied, state == nativeReady && w.outstanding
	}
	switch {
	case !legal:
		return NativeWorkerEvent{}, fmt.Errorf("%w: an event out of order", ErrNativeProtocol)
	case !bytes.Equal(payload[:nativeSecretLen], w.generation[:]):
		return NativeWorkerEvent{}, fmt.Errorf("%w: an event of another generation", ErrNativeProtocol)
	case int64(binary.BigEndian.Uint32(payload[nativeSecretLen:])) != int64(pid):
		return NativeWorkerEvent{}, fmt.Errorf("%w: an event of another process", ErrNativeProtocol)
	case binary.BigEndian.Uint64(payload[nativeSecretLen+4:]) != w.sequence+1:
		return NativeWorkerEvent{}, fmt.Errorf("%w: an event out of sequence", ErrNativeProtocol)
	}
	w.sequence++
	switch kind {
	case NativeWorkerTERM:
		w.term = true
	case NativeWorkerRetired:
		w.retired = true
	case NativeWorkerExiting, NativeWorkerDenied:
		w.outstanding = false
	}
	return NativeWorkerEvent{Kind: kind, Generation: w.text, PID: pid, Sequence: w.sequence}, nil
}

// receiveWorkerFrame reads one worker frame under the peer's end and ctx. The header's fixed fields, the opcode and
// its exact payload length are checked before any payload byte is read. Every failure wraps ErrNativeProtocol; when
// ctx ended, the error carries ctx's own error and not the read deadline that interrupted the read.
func (p *NativePeer) receiveWorkerFrame(ctx context.Context) (byte, []byte, error) {
	op, payload, err := p.readWorkerFrame(ctx)
	if err != nil && ctx.Err() != nil {
		return 0, nil, fmt.Errorf("%w: receive: %w", ErrNativeProtocol, ctx.Err())
	}
	return op, payload, err
}

func (p *NativePeer) readWorkerFrame(ctx context.Context) (byte, []byte, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	if err := p.conn.SetReadDeadline(p.deadline(ctx, p.end)); err != nil {
		return 0, nil, fmt.Errorf("%w: receive: %w", ErrNativeProtocol, redact(err))
	}
	defer watchContext(ctx, func() { _ = p.conn.SetReadDeadline(time.Unix(1, 0)) })()
	var header [nativeFrameHeader]byte
	if _, err := io.ReadFull(p.conn, header[:]); err != nil {
		return 0, nil, fmt.Errorf("%w: receive: %w", ErrNativeProtocol, redact(err))
	}
	if string(header[:4]) != "MGWF" || header[4] != 1 || header[5] != byte(NativeWorker) || header[7] != 0 {
		return 0, nil, fmt.Errorf("%w: malformed frame header", ErrNativeProtocol)
	}
	op, size := header[6], int(binary.BigEndian.Uint16(header[8:]))
	want := nativeWorkerEventLen
	switch op {
	case nativeOpWorkerRefused:
		want = 1
	case nativeOpReady, nativeOpWorkerTERM, nativeOpWorkerRetired, nativeOpWorkerExiting, nativeOpWorkerDenied:
	default:
		return 0, nil, fmt.Errorf("%w: an opcode the worker never sends", ErrNativeProtocol)
	}
	if size != want {
		return 0, nil, fmt.Errorf("%w: a payload of %d bytes, want %d", ErrNativeProtocol, size, want)
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(p.conn, payload); err != nil {
		return 0, nil, fmt.Errorf("%w: receive: %w", ErrNativeProtocol, redact(err))
	}
	return op, payload, nil
}

// writeTickets draws the trial's two banks and writes them, after their counts, to a new tickets file in the still
// writable image directory: created exclusively, read-only for its owner. It then keeps a separately opened read
// descriptor, checked to be that single-link regular file of the expected length and content, and returns its
// identity. Every ticket is nonzero, differs from every other and from the trial ID, so the basename discloses none.
func (t *NativeTrial) writeTickets(trialID string, versions, workers int) (nativeFileIdentity, error) {
	var id [nativeSecretLen]byte
	if !decodeLowerHex(id[:], trialID) {
		return nativeFileIdentity{}, fmt.Errorf("%w: malformed trial ID", ErrNativeImage)
	}
	seen := map[[nativeSecretLen]byte]bool{{}: true, id: true}
	data := []byte{byte(versions), byte(workers)}
	t.tickets = make(map[NativeRole][][nativeSecretLen]byte)
	t.burned = make(map[NativeRole][]bool)
	for _, bank := range []struct {
		role  NativeRole
		count int
	}{{NativeVersion, versions}, {NativeWorker, workers}} {
		tickets := make([][nativeSecretLen]byte, 0, bank.count)
		for len(tickets) < bank.count {
			var ticket [nativeSecretLen]byte
			if _, err := rand.Read(ticket[:]); err != nil {
				return nativeFileIdentity{}, err
			}
			if seen[ticket] {
				continue
			}
			seen[ticket] = true
			tickets = append(tickets, ticket)
			data = append(data, ticket[:]...)
		}
		t.tickets[bank.role] = tickets
		t.burned[bank.role] = make([]bool, bank.count)
	}

	w, err := t.imageRoot.OpenFile(nativeTicketsName, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o400)
	if err != nil {
		return nativeFileIdentity{}, err
	}
	t.ticketsFile = w // From here on Close recognizes the entry by this descriptor.
	_, err = w.Write(data)
	if err := errors.Join(err, w.Chmod(0o400)); err != nil {
		return nativeFileIdentity{}, err
	}
	written, err := w.Stat()
	if err != nil {
		return nativeFileIdentity{}, err
	}
	r, err := t.imageRoot.OpenFile(nativeTicketsName, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nativeFileIdentity{}, err
	}
	t.ticketsFile = r
	if err := w.Close(); err != nil {
		return nativeFileIdentity{}, err
	}
	info, err := r.Stat()
	if err != nil {
		return nativeFileIdentity{}, err
	}
	got, ok := identityOf(info)
	st, isStat := info.Sys().(*syscall.Stat_t)
	switch {
	case !ok || !isStat || !info.Mode().IsRegular() || !os.SameFile(info, written):
		return nativeFileIdentity{}, fmt.Errorf("%w: tickets entry is not the file written", ErrNativeImage)
	case got.uid != uint32(os.Geteuid()) || info.Mode().Perm() != 0o400 || uint64(st.Nlink) != 1 || got.size != int64(len(data)):
		return nativeFileIdentity{}, fmt.Errorf("%w: tickets file is not a private read-only single-link file of its length", ErrNativeImage)
	}
	back, err := io.ReadAll(io.NewSectionReader(r, 0, int64(len(data))+1))
	if err != nil {
		return nativeFileIdentity{}, err
	}
	if subtle.ConstantTimeCompare(back, data) != 1 {
		return nativeFileIdentity{}, fmt.Errorf("%w: tickets file does not hold what was written", ErrNativeImage)
	}
	return got, nil
}
