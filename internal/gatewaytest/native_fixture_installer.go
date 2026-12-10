// Copyright 2026 The claude-model-gateway Authors.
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
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// nativeInstallerIdentities is linked by the process-tier recipe as comma-separated
// "<variant>:<tag>:<sha256>:<dev>:<ino>" entries for the signed installer fixture variants.
var nativeInstallerIdentities string

// NativeInstallerImagesKey names the Environment entry locating the colon-separated compiled installer variants.
const NativeInstallerImagesKey = "MODEL_GATEWAY_TEST_NATIVE_INSTALLER_IMAGES"

// NativeInstallerTokenKey names the environment variable that carries the installer controller's opaque token.
const NativeInstallerTokenKey = "SINST_FIXTURE_TOKEN"

// NativeVariant identifies one compiled native installer fixture binary.
type NativeVariant uint8

const (
	// NativeVariantA is compiled variant 1 (typically prior image A).
	NativeVariantA NativeVariant = 1
	// NativeVariantB is compiled variant 2 (typically staged image B).
	NativeVariantB NativeVariant = 2
	// NativeVariantC is compiled variant 3 (contender image C).
	NativeVariantC NativeVariant = 3
	// NativeVariantDecoy is compiled variant 4 (decoy image).
	NativeVariantDecoy NativeVariant = 4
)

const nativeInstallerVariantCount = 4

// NativeInstallerACL reports the child's current working directory extended ACL state on macOS.
type NativeInstallerACL uint8

const (
	// NativeACLNotApplicable means the platform does not use Darwin extended ACLs.
	NativeACLNotApplicable NativeInstallerACL = 0
	// NativeACLEmpty means no extended ACL entries are present on the child working directory.
	NativeACLEmpty NativeInstallerACL = 1
	// NativeACLNonempty means at least one extended ACL entry is present on the child working directory.
	NativeACLNonempty NativeInstallerACL = 2
	// NativeACLError means inspecting the extended ACL on the child working directory failed.
	NativeACLError NativeInstallerACL = 3
)

// NativeInstallerPlan specifies how the controller instructs one authenticated variant invocation to respond.
type NativeInstallerPlan struct {
	Stdout   []byte
	ExitCode uint8
	Hold     time.Duration
	NoDiag   bool
}

// NativeInstallerEvent captures what one authenticated installer child observed and reported over the control socket.
type NativeInstallerEvent struct {
	Variant    NativeVariant
	PID        int
	Refusal    string
	ArgsOK     bool
	AmbientSet bool
	Argc       uint32
	HasFD3     bool
	FD3Dev     uint64
	FD3Ino     uint64
	HasExe     bool
	ExeDev     uint64
	ExeIno     uint64
	HasCwd     bool
	CwdMode    uint32
	CwdUID     uint32
	CwdDev     uint64
	CwdIno     uint64
	CwdACL     NativeInstallerACL
	OpenFDs    []uint32
	FDOverflow bool
	Ready      bool
	Printed    bool
	Completed  bool
	// Ended reports that the controller recorded the final DONE or COMPLETED frame. It is set before attempting
	// the final acknowledgement and stays true if sending it fails. It does not imply the session or child exited.
	Ended bool
}

// NativeInstallerBytes reads and verifies the compiled binary bytes for variant using env and the linked identities.
func NativeInstallerBytes(env Environment, variant NativeVariant) ([]byte, error) {
	if variant < NativeVariantA || variant > NativeVariantDecoy {
		return nil, fmt.Errorf("%w: unsupported installer variant %d", ErrNativeImage, variant)
	}
	rawPaths, ok := env[NativeInstallerImagesKey]
	if !ok || rawPaths == "" || nativeInstallerIdentities == "" {
		return nil, fmt.Errorf("%w: missing installer variant image configuration", ErrNativeImage)
	}
	paths := strings.Split(rawPaths, ":")
	idParts := strings.Split(nativeInstallerIdentities, ",")
	if len(paths) != nativeInstallerVariantCount || len(idParts) != nativeInstallerVariantCount {
		return nil, fmt.Errorf("%w: expected %d installer variant images, got %d/%d", ErrNativeImage, nativeInstallerVariantCount, len(paths), len(idParts))
	}

	var commonTag [nativeSecretLen]byte
	if nativeFixtureIdentity != "" {
		baseID, err := parseNativeIdentity(nativeFixtureIdentity)
		if err != nil {
			return nil, err
		}
		commonTag = baseID.tag
	}

	var result []byte
	seenDigests := make(map[[32]byte]struct{}, nativeInstallerVariantCount)
	for i := range nativeInstallerVariantCount {
		wantVar := i + 1
		prefix := strconv.Itoa(wantVar) + ":"
		if !strings.HasPrefix(idParts[i], prefix) {
			return nil, fmt.Errorf("%w: malformed variant prefix in %q", ErrNativeImage, idParts[i])
		}
		id, err := parseNativeIdentity(strings.TrimPrefix(idParts[i], prefix))
		if err != nil {
			return nil, err
		}
		if i == 0 && nativeFixtureIdentity == "" {
			commonTag = id.tag
		} else if id.tag != commonTag {
			return nil, fmt.Errorf("%w: installer variant %d job tag mismatch", ErrNativeImage, wantVar)
		}
		if _, dup := seenDigests[id.digest]; dup {
			return nil, fmt.Errorf("%w: duplicate digest across installer variants", ErrNativeImage)
		}
		seenDigests[id.digest] = struct{}{}

		file, data, err := openAndVerifyNativeImage(paths[i], id)
		if err != nil {
			return nil, err
		}
		_ = file.Close()
		if NativeVariant(wantVar) == variant {
			result = bytes.Clone(data)
		}
	}
	if len(result) == 0 {
		return nil, fmt.Errorf("%w: variant %d missing", ErrNativeImage, variant)
	}
	return result, nil
}

// NativeInstallerController runs a per-test control socket authenticating compiled installer variant children.
type NativeInstallerController struct {
	trial       *NativeTrial
	token       string
	allowHelper bool

	mu       sync.Mutex
	closed   bool
	plans    map[NativeVariant]NativeInstallerPlan
	queues   map[NativeVariant][]NativeInstallerPlan
	sessions []*installerSession
	failures []error
	// hold, when set, stops every session after it read the frame hold.op and before it records it.
	hold *installerHold
	// afterCut, when set, is called by Drain once it has taken the sessions it joins, before it waits for any.
	afterCut func()
	// closing is closed by Close; a held session stops waiting then.
	closing chan struct{}
	wg      sync.WaitGroup
}

// installerHold stops sessions between reading one frame and recording it, until it is released.
type installerHold struct {
	op      byte
	reached chan struct{}
	at      time.Time // when a session first stopped; written before reached is closed
	reach   func()
	gate    chan struct{}
	release func()
}

type installerSession struct {
	eof chan struct{}

	mu sync.Mutex
	ev NativeInstallerEvent
}

// PrepareNativeInstaller opens a private control socket for compiled installer variant images and starts accepting
// authenticated children until Close is called.
func PrepareNativeInstaller(env Environment) (*NativeInstallerController, error) {
	if env == nil {
		return nil, fmt.Errorf("%w: nil environment", ErrNativeImage)
	}
	// Validate the linked identities up front so unlinked builds fail fast.
	if _, err := NativeInstallerBytes(env, NativeVariantA); err != nil {
		return nil, err
	}
	var commonTag [nativeSecretLen]byte
	firstID := strings.TrimPrefix(strings.Split(nativeInstallerIdentities, ",")[0], "1:")
	id, err := parseNativeIdentity(firstID)
	if err != nil {
		return nil, err
	}
	commonTag = id.tag

	var trialID, capSecret [nativeSecretLen]byte
	if _, err := rand.Read(trialID[:]); err != nil {
		return nil, err
	}
	if _, err := rand.Read(capSecret[:]); err != nil {
		return nil, err
	}
	trial := &NativeTrial{
		role:     NativeInstaller,
		id:       nativeIdentity{tag: commonTag},
		pending:  make(map[NativeRole][nativeSecretLen]byte),
		consumed: make(map[NativeRole]bool),
	}
	trial.pending[NativeInstaller] = capSecret
	if err := trial.listen(hex.EncodeToString(trialID[:])); err != nil {
		return nil, errors.Join(err, trial.Close())
	}

	c := &NativeInstallerController{
		trial:   trial,
		token:   fmt.Sprintf("%d.%s.%s", os.Getpid(), hex.EncodeToString(trialID[:]), hex.EncodeToString(capSecret[:])),
		plans:   make(map[NativeVariant]NativeInstallerPlan),
		queues:  make(map[NativeVariant][]NativeInstallerPlan),
		closing: make(chan struct{}),
	}
	c.wg.Add(1)
	go c.acceptLoop(capSecret)
	return c, nil
}

// Token returns the opaque controller locator and per-trial authentication token placed in NativeInstallerTokenKey.
func (c *NativeInstallerController) Token() string { return c.token }

// SetAllowHelperGrandchildren permits children launched by a direct child helper process of the test process.
func (c *NativeInstallerController) SetAllowHelperGrandchildren(allow bool) {
	c.mu.Lock()
	c.allowHelper = allow
	c.mu.Unlock()
}

// SetPlan sets the persistent response plan for future invocations of variant.
func (c *NativeInstallerController) SetPlan(variant NativeVariant, plan NativeInstallerPlan) {
	c.mu.Lock()
	c.plans[variant] = cloneInstallerPlan(plan)
	c.mu.Unlock()
}

// EnqueuePlan appends a single-use plan to the ordered queue for variant; queued plans are consumed before SetPlan.
func (c *NativeInstallerController) EnqueuePlan(variant NativeVariant, plan NativeInstallerPlan) {
	c.mu.Lock()
	c.queues[variant] = append(c.queues[variant], cloneInstallerPlan(plan))
	c.mu.Unlock()
}

func cloneInstallerPlan(p NativeInstallerPlan) NativeInstallerPlan {
	p.Stdout = bytes.Clone(p.Stdout)
	return p
}

func (c *NativeInstallerController) nextPlan(variant NativeVariant) (NativeInstallerPlan, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if q := c.queues[variant]; len(q) > 0 {
		plan := q[0]
		c.queues[variant] = q[1:]
		return cloneInstallerPlan(plan), true
	}
	plan, ok := c.plans[variant]
	if !ok {
		return NativeInstallerPlan{}, false
	}
	return cloneInstallerPlan(plan), true
}

// HoldBeforeReady makes every later session of c stop after it read its child's READY and before it records and
// acknowledges it, so that the child, which writes nothing to stdout before that acknowledgement, waits too. reached
// is closed when a session first stops there; heldAt then returns the monotonic time at which it stopped, taken by
// the session before reached was closed (the zero time before that). A held session goes on when release is called,
// when c is closed or when the session's own deadline passes, whichever is first. release may be called any number
// of times; a caller calls it on every path, typically from a cleanup.
func (c *NativeInstallerController) HoldBeforeReady() (reached <-chan struct{}, heldAt func() time.Time, release func()) {
	return c.holdBefore(nativeOpReady)
}

func (c *NativeInstallerController) holdBefore(op byte) (reached <-chan struct{}, heldAt func() time.Time, release func()) {
	h := &installerHold{op: op, reached: make(chan struct{}), gate: make(chan struct{})}
	h.reach = sync.OnceFunc(func() {
		h.at = time.Now()
		close(h.reached)
	})
	h.release = sync.OnceFunc(func() { close(h.gate) })
	heldAt = func() time.Time {
		select {
		case <-h.reached:
			return h.at
		default:
			return time.Time{}
		}
	}
	c.mu.Lock()
	c.hold = h
	c.mu.Unlock()
	return h.reached, heldAt, h.release
}

// Events returns an immutable snapshot of every installer invocation recorded so far without waiting for sessions to
// finish. An event's Ended field reports that the controller recorded the final frame, not whether its
// acknowledgement was sent; a final frame that was read but is still held is not recorded yet.
func (c *NativeInstallerController) Events() []NativeInstallerEvent {
	c.mu.Lock()
	sessions := slices.Clone(c.sessions)
	c.mu.Unlock()
	return sessionEvents(sessions)
}

func sessionEvents(sessions []*installerSession) []NativeInstallerEvent {
	out := make([]NativeInstallerEvent, len(sessions))
	for i, s := range sessions {
		s.mu.Lock()
		ev := s.ev
		ev.OpenFDs = slices.Clone(s.ev.OpenFDs)
		s.mu.Unlock()
		out[i] = ev
	}
	return out
}

// CheckEnded copies the list of recorded sessions and waits, one after another and with one timer for all of them,
// for those that have Ready set when their turn comes to finish handling their control sockets. It returns the
// number of ready sessions it reached, and false if the timer case is selected in one of those waits; when both a
// handler's end and the timer are ready for a wait, either case can be selected. It does not check the event's Ended
// field, acknowledgement delivery, or child exit.
func (c *NativeInstallerController) CheckEnded(timeout time.Duration) (readyCount int, endedAll bool) {
	c.mu.Lock()
	sessions := slices.Clone(c.sessions)
	c.mu.Unlock()

	deadline := time.NewTimer(timeout)
	defer deadline.Stop()

	for _, s := range sessions {
		s.mu.Lock()
		ready := s.ev.Ready
		s.mu.Unlock()
		if !ready {
			continue
		}
		readyCount++
		select {
		case <-s.eof:
		case <-deadline.C:
			return readyCount, false
		}
	}
	return readyCount, true
}

// Drain takes the sessions in the controller's list at the moment it copies that list, ready or not, waits for
// their control handlers to finish, and returns the events of exactly those sessions. A session recorded after that
// cut is neither waited for nor returned. In these events Ended reports that the handler recorded the final frame,
// not that it sent the acknowledgement successfully. A handler can finish after its final send attempt, on a
// protocol or socket error, or at its deadline. Finishing is not proof that the child exited. If a wait selects the
// end of ctx, Drain returns no events and an error wrapping ctx's cause, and leaves the sessions as they are. If both
// a handler's end and the end of ctx are ready for a wait, either case can be selected; with no session to wait for,
// Drain does not check ctx.
func (c *NativeInstallerController) Drain(ctx context.Context) ([]NativeInstallerEvent, error) {
	c.mu.Lock()
	sessions := slices.Clone(c.sessions)
	afterCut := c.afterCut
	c.mu.Unlock()
	if afterCut != nil {
		afterCut()
	}

	for _, s := range sessions {
		select {
		case <-s.eof:
		case <-ctx.Done():
			return nil, fmt.Errorf("drain installer sessions: %w", context.Cause(ctx))
		}
	}
	return sessionEvents(sessions), nil
}

// Close closes the controller listener and all active sessions, waits for handler goroutines, and cleans up the socket.
func (c *NativeInstallerController) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	close(c.closing)
	c.mu.Unlock()

	err := c.trial.Close()
	c.wg.Wait()
	return err
}

func (c *NativeInstallerController) acceptLoop(capSecret [nativeSecretLen]byte) {
	defer c.wg.Done()
	for {
		conn, err := c.trial.listener.AcceptUnix()
		if err != nil {
			return
		}
		c.mu.Lock()
		closed := c.closed
		allowHelper := c.allowHelper
		c.mu.Unlock()
		if closed {
			_ = conn.Close()
			return
		}
		peer := &NativePeer{
			trial: c.trial,
			conn:  conn,
			role:  NativeInstaller,
			end:   time.Now().Add(nativeLongLife + nativeLifeMargin),
		}
		c.trial.mu.Lock()
		c.trial.peers = append(c.trial.peers, peer)
		c.trial.mu.Unlock()

		c.wg.Add(1)
		go c.servePeer(peer, capSecret, allowHelper)
	}
}

func (c *NativeInstallerController) recordSession(s *installerSession) {
	c.mu.Lock()
	c.sessions = append(c.sessions, s)
	c.mu.Unlock()
}

func (c *NativeInstallerController) recordFailure(err error) {
	if err == nil {
		return
	}
	c.mu.Lock()
	c.failures = append(c.failures, err)
	c.mu.Unlock()
}

// holdAt stops the calling session while a hold for op is set, until it is released, c is closed or end passes.
func (c *NativeInstallerController) holdAt(op byte, end time.Time) {
	c.mu.Lock()
	h := c.hold
	c.mu.Unlock()
	if h == nil || h.op != op {
		return
	}
	h.reach()
	timer := time.NewTimer(time.Until(end))
	defer timer.Stop()
	select {
	case <-h.gate:
	case <-c.closing:
	case <-timer.C:
	}
}

func (c *NativeInstallerController) servePeer(peer *NativePeer, capSecret [nativeSecretLen]byte, allowHelper bool) {
	defer c.wg.Done()
	sess := &installerSession{eof: make(chan struct{})}
	defer close(sess.eof)
	defer func() { _ = peer.Close() }()

	ctx := context.Background()
	if err := peer.authenticate(ctx, capSecret, time.Now().Add(nativeHandshake)); err != nil {
		sess.mu.Lock()
		sess.ev = NativeInstallerEvent{PID: peer.pid, Refusal: "unauthenticated"}
		sess.mu.Unlock()
		c.recordSession(sess)
		c.recordFailure(err)
		return
	}
	if err := verifyInstallerChildPID(peer.pid, allowHelper); err != nil {
		sess.mu.Lock()
		sess.ev = NativeInstallerEvent{PID: peer.pid, Refusal: "unauthenticated"}
		sess.mu.Unlock()
		c.recordSession(sess)
		c.recordFailure(err)
		return
	}
	if err := peer.send(ctx, peer.end, nativeOpAdmit, nil); err != nil {
		c.recordFailure(err)
		return
	}
	peer.state = nativeAdmitted

	rawAnn, err := peer.receive(ctx, peer.end, nativeOpAnnounce, -1)
	if err != nil {
		c.recordFailure(err)
		return
	}
	ev, err := decodeInstallerAnnounce(peer.pid, rawAnn)
	if err != nil {
		c.recordFailure(err)
		return
	}
	sess.mu.Lock()
	sess.ev = ev
	sess.mu.Unlock()
	c.recordSession(sess)

	var plan NativeInstallerPlan
	switch {
	case !ev.ArgsOK:
		sess.setRefusal("refused-arguments")
		plan = NativeInstallerPlan{ExitCode: 3, NoDiag: true}
	case ev.AmbientSet:
		sess.setRefusal("ambient-environment")
		plan = NativeInstallerPlan{ExitCode: 4, NoDiag: true}
	default:
		p, ok := c.nextPlan(ev.Variant)
		if !ok {
			plan = NativeInstallerPlan{ExitCode: 65, NoDiag: true}
		} else {
			plan = p
		}
	}

	if err := c.sendReleasePlan(ctx, peer, ev.ArgsOK && !ev.AmbientSet, plan); err != nil {
		c.recordFailure(err)
		return
	}
	if !ev.ArgsOK || ev.AmbientSet {
		if _, err := peer.receive(ctx, peer.end, nativeOpDone, 0); err != nil {
			return
		}
		sess.markEnded()
		_ = peer.send(ctx, peer.end, nativeOpReceived, nil)
		return
	}

	if _, err := peer.receive(ctx, peer.end, nativeOpReady, 0); err != nil {
		return
	}
	c.holdAt(nativeOpReady, peer.end)
	sess.markReady()
	// RECEIVED acknowledges READY only now that it is recorded: the child writes nothing to stdout before this
	// frame. It is the one frame sent between READY and the final RECEIVED, so it cannot end a hold.
	if err := peer.send(ctx, peer.end, nativeOpReceived, nil); err != nil {
		return
	}

	if _, err := peer.receive(ctx, peer.end, nativeOpPrinted, 0); err != nil {
		return
	}
	sess.markPrinted()

	if plan.Hold > 0 {
		if _, err := peer.receive(ctx, peer.end, nativeOpCompleted, 0); err != nil {
			return
		}
		c.holdAt(nativeOpCompleted, peer.end)
		sess.markCompleted()
	} else {
		if _, err := peer.receive(ctx, peer.end, nativeOpDone, 0); err != nil {
			return
		}
	}
	// Publish the end before the acknowledgement lets the child return.
	sess.markEnded()
	_ = peer.send(ctx, peer.end, nativeOpReceived, nil)
}

func (c *NativeInstallerController) sendReleasePlan(ctx context.Context, peer *NativePeer, sendStdout bool, plan NativeInstallerPlan) error {
	if sendStdout {
		for off := 0; off < len(plan.Stdout); off += nativeMaxPayload {
			end := min(off+nativeMaxPayload, len(plan.Stdout))
			if err := peer.send(ctx, peer.end, nativeOpOutput, plan.Stdout[off:end]); err != nil {
				return err
			}
		}
	}
	var rel [6]byte
	if !plan.NoDiag {
		rel[0] = 1
	}
	rel[1] = plan.ExitCode
	holdMS := uint32(0)
	if plan.Hold > 0 {
		ms := plan.Hold.Milliseconds()
		if ms <= 0 {
			ms = 1
		}
		if ms > int64(^uint32(0)) {
			ms = int64(^uint32(0))
		}
		holdMS = uint32(ms)
	}
	binary.BigEndian.PutUint32(rel[2:], holdMS)
	return peer.send(ctx, peer.end, nativeOpRelease, rel[:])
}

func (s *installerSession) setRefusal(r string) {
	s.mu.Lock()
	s.ev.Refusal = r
	s.mu.Unlock()
}

func (s *installerSession) markReady() {
	s.mu.Lock()
	s.ev.Ready = true
	s.mu.Unlock()
}

func (s *installerSession) markPrinted() {
	s.mu.Lock()
	s.ev.Printed = true
	s.mu.Unlock()
}

func (s *installerSession) markCompleted() {
	s.mu.Lock()
	s.ev.Completed = true
	s.mu.Unlock()
}

func (s *installerSession) markEnded() {
	s.mu.Lock()
	s.ev.Ended = true
	s.mu.Unlock()
}

func verifyInstallerChildPID(pid int, allowHelper bool) error {
	self := os.Getpid()
	ppid, err := directParentPID(pid)
	if err != nil {
		return err
	}
	if ppid == self {
		return nil
	}
	if allowHelper && ppid > 1 {
		gppid, err := directParentPID(ppid)
		if err == nil && gppid == self {
			return nil
		}
	}
	return fmt.Errorf("%w: peer %d (parent %d) is not owned by %d", ErrNativeProtocol, pid, ppid, self)
}

func decodeInstallerAnnounce(pid int, b []byte) (NativeInstallerEvent, error) {
	var ev NativeInstallerEvent
	if len(b) < 72 {
		return ev, fmt.Errorf("%w: short installer announce (%d bytes)", ErrNativeProtocol, len(b))
	}
	variant := NativeVariant(b[0])
	if variant < NativeVariantA || variant > NativeVariantDecoy {
		return ev, fmt.Errorf("%w: invalid installer variant %d", ErrNativeProtocol, variant)
	}
	argsOK, err := nativeBool(b[1])
	if err != nil {
		return ev, err
	}
	ambientSet, err := nativeBool(b[2])
	if err != nil {
		return ev, err
	}
	hasFD3, err := nativeBool(b[3])
	if err != nil {
		return ev, err
	}
	hasExe, err := nativeBool(b[4])
	if err != nil {
		return ev, err
	}
	hasCwd, err := nativeBool(b[5])
	if err != nil {
		return ev, err
	}
	aclState := NativeInstallerACL(b[6])
	if aclState > NativeACLError {
		return ev, fmt.Errorf("%w: invalid ACL state %d", ErrNativeProtocol, aclState)
	}
	fdOverflow, err := nativeBool(b[7])
	if err != nil {
		return ev, err
	}
	be := binary.BigEndian
	fdCount := be.Uint32(b[68:])
	if uint64(len(b)) != 72+4*uint64(fdCount) {
		return ev, fmt.Errorf("%w: announce length %d does not match fd count %d", ErrNativeProtocol, len(b), fdCount)
	}
	fds := make([]uint32, fdCount)
	for i := range fdCount {
		fds[i] = be.Uint32(b[72+4*i:])
		if i > 0 && fds[i] <= fds[i-1] {
			return ev, fmt.Errorf("%w: non-ascending descriptor %d", ErrNativeProtocol, fds[i])
		}
	}
	ev = NativeInstallerEvent{
		Variant:    variant,
		PID:        pid,
		ArgsOK:     argsOK,
		AmbientSet: ambientSet,
		Argc:       be.Uint32(b[8:]),
		HasFD3:     hasFD3,
		HasExe:     hasExe,
		HasCwd:     hasCwd,
		CwdACL:     aclState,
		FDOverflow: fdOverflow,
		CwdMode:    be.Uint32(b[12:]),
		CwdUID:     be.Uint32(b[16:]),
		CwdDev:     be.Uint64(b[20:]),
		CwdIno:     be.Uint64(b[28:]),
		ExeDev:     be.Uint64(b[36:]),
		ExeIno:     be.Uint64(b[44:]),
		FD3Dev:     be.Uint64(b[52:]),
		FD3Ino:     be.Uint64(b[60:]),
		OpenFDs:    fds,
	}
	return ev, nil
}

// Failures returns a snapshot of protocol or authentication errors observed by the controller.
func (c *NativeInstallerController) Failures() []error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.failures)
}

// NativeParentNonCLOEXECFDs returns sorted open descriptors at or above minFD without close-on-exec in this process.
func NativeParentNonCLOEXECFDs(minFD int) ([]uint32, error) {
	slots, enumeration, err := openProcessFDSlots()
	if err != nil {
		return nil, err
	}
	var out []uint32
	for _, fd := range slots {
		if fd == enumeration || fd < minFD {
			continue
		}
		if uint64(fd) > math.MaxUint32 {
			return nil, fmt.Errorf("descriptor %d exceeds uint32 range", fd)
		}
		flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
		if err != nil {
			return nil, fmt.Errorf("flags of descriptor %d: %w", fd, err)
		}
		if flags&unix.FD_CLOEXEC == 0 {
			out = append(out, uint32(fd))
		}
	}
	slices.Sort(out)
	return out, nil
}

// NativeCheckOpenFDs verifies that observed holds 0..3 without overflow and contains no descriptor >= 4 outside inherited.
func NativeCheckOpenFDs(observed []uint32, overflow bool, inherited []uint32) error {
	if overflow {
		return fmt.Errorf("descriptor report overflowed (%v)", observed)
	}
	var missing, leaked []uint32
	for req := range uint32(4) {
		if !slices.Contains(observed, req) {
			missing = append(missing, req)
		}
	}
	for _, fd := range observed {
		if fd >= 4 && !slices.Contains(inherited, fd) {
			leaked = append(leaked, fd)
		}
	}
	if len(missing) > 0 || len(leaked) > 0 {
		return fmt.Errorf("open descriptors %v (missing=%v leaked=%v inherited=%v)", observed, missing, leaked, inherited)
	}
	return nil
}
