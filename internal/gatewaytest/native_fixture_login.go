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
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/zchee/claude-model-gateway/internal/paths"
)

// NativeLoginProxy selects the login proxy role of the native test fixture.
const NativeLoginProxy NativeRole = 'p'

// NativeLoginTail identifies the validated three-word command tail reported by the login fixture.
type NativeLoginTail uint8

const (
	// NativeLoginTailLogin reports the default ["codex", "auth", "login"] tail.
	NativeLoginTailLogin NativeLoginTail = 1
	// NativeLoginTailDevice reports the headless ["codex", "auth", "device"] tail.
	NativeLoginTailDevice NativeLoginTail = 2
)

const (
	nativeOpLoginExit   byte = 15
	nativeOpLoginKill   byte = 16
	nativeOpLoginHold   byte = 17
	nativeOpLoginArmed  byte = 18
	nativeOpLoginInput  byte = 19
	nativeOpLoginMark   byte = 20
	nativeOpLoginMarked byte = 21

	nativeLoginReportHeader = 9
	nativeLoginMaxInput     = 64
)

// NativeLoginReport carries the startup arguments, parent PID and inherited stdio descriptors
// observed by the login fixture before any stdio read or write occurs.
type NativeLoginReport struct {
	Argc        uint32
	Tail        NativeLoginTail
	ParentPID   uint32
	Descriptors [3]NativeDescriptor
}

// StatDescriptor reads descriptor-only metadata from file using the fixture's normalized identity encoding.
func StatDescriptor(file *os.File, access uint8, appendMode bool) (NativeDescriptor, error) {
	if file == nil {
		return NativeDescriptor{}, fmt.Errorf("%w: nil file", ErrNativeProtocol)
	}
	if access > 2 {
		return NativeDescriptor{}, fmt.Errorf("%w: invalid access mode %d", ErrNativeProtocol, access)
	}
	id, err := fileIdentity(file)
	if err != nil {
		return NativeDescriptor{}, err
	}
	return NativeDescriptor{
		FD:     uint32(file.Fd()),
		Mode:   id.mode,
		Dev:    id.dev,
		Ino:    id.ino,
		Rdev:   id.rdev,
		Access: access,
		Append: appendMode,
	}, nil
}

// NativeLoginTrial owns one staged login proxy home, fixed-name binary, one-use ticket and control socket.
type NativeLoginTrial struct {
	op         sync.Mutex
	mu         sync.Mutex
	id         nativeIdentity
	parent     *os.Root
	homeName   string
	homePath   string
	binDir     *os.File
	binRoot    *os.Root
	binDirID   nativeFileIdentity
	staged     *os.File
	stagedID   nativeFileIdentity
	ticketFile *os.File
	ticketID   nativeFileIdentity
	sockPath   string
	sockRoot   *os.Root
	sockDir    fs.FileInfo
	sockEntry  fs.FileInfo
	listener   *net.UnixListener
	ticket     [nativeSecretLen]byte
	pending    bool
	consumed   bool
	peers      []*NativeLoginPeer
	closed     bool
}

// PrepareNativeLoginProxy stages the verified proxy and its one-use ticket bank in the Go
// installation's bin directory under a locator-named home in dir.
func PrepareNativeLoginProxy(env Environment, dir string) (_ *NativeLoginTrial, err error) {
	if _, explicit := env[sandboxKey]; !explicit {
		return nil, ErrOutsideSandbox
	}
	if env[usageEndpointKey] != "0" {
		return nil, ErrUsageEndpoint
	}
	id, err := parseNativeIdentity(nativeFixtureIdentity)
	if err != nil {
		return nil, err
	}
	_, image, data, err := openNativeBuildImage(env, id)
	if err != nil {
		return nil, err
	}
	if err := image.Close(); err != nil {
		return nil, err
	}

	t := &NativeLoginTrial{id: id, pending: true}
	defer func() {
		if err != nil {
			err = errors.Join(err, t.Close())
		}
	}()
	if t.parent, err = env.openSandboxDir(dir, false); err != nil {
		return nil, err
	}
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return nil, errors.Join(ErrOutsideSandbox, err)
	}
	if err := privateDirectory(t.parent, resolved); err != nil {
		return nil, err
	}

	var secrets [3][nativeSecretLen]byte
	for i := range secrets {
		if _, err := rand.Read(secrets[i][:]); err != nil {
			return nil, err
		}
	}
	trialID, dirID := secrets[0], secrets[2]
	t.ticket = secrets[1]

	if err := t.listen(hex.EncodeToString(trialID[:])); err != nil {
		return nil, redact(err)
	}

	tmpBinName := "mgwf-login-bin-" + hex.EncodeToString(dirID[:8])
	if err := t.parent.Mkdir(tmpBinName, 0o700); err != nil {
		return nil, err
	}
	tmpBinRoot, err := t.parent.OpenRoot(tmpBinName)
	if err != nil {
		_ = t.parent.Remove(tmpBinName)
		return nil, err
	}

	if err := t.stageTicket(tmpBinRoot); err != nil {
		_ = errors.Join(tmpBinRoot.Close(), t.parent.RemoveAll(tmpBinName))
		return nil, redact(err)
	}

	t.homeName = fmt.Sprintf("mgwf1.p.%d.%s.%d.%d", os.Getpid(), hex.EncodeToString(trialID[:]), t.ticketID.dev, t.ticketID.ino)
	t.homePath = filepath.Join(resolved, t.homeName)
	if err := t.parent.MkdirAll(filepath.Join(t.homeName, ".claude", paths.GoGatewayDirName), 0o700); err != nil {
		_ = errors.Join(tmpBinRoot.Close(), t.parent.RemoveAll(tmpBinName))
		return nil, err
	}
	if err := tmpBinRoot.Close(); err != nil {
		_ = t.parent.RemoveAll(tmpBinName)
		return nil, err
	}
	binRel := filepath.Join(t.homeName, ".claude", paths.GoGatewayDirName, "bin")
	if err := t.parent.Rename(tmpBinName, binRel); err != nil {
		_ = t.parent.RemoveAll(tmpBinName)
		return nil, redact(err)
	}
	if t.binRoot, err = t.parent.OpenRoot(binRel); err != nil {
		return nil, err
	}
	if t.binDir, err = t.binRoot.Open("."); err != nil {
		return nil, err
	}
	if t.binDirID, err = fileIdentity(t.binDir); err != nil {
		return nil, err
	}
	if err := t.stageBinary(data); err != nil {
		return nil, redact(err)
	}
	if err := t.binDir.Chmod(0o500); err != nil {
		return nil, err
	}
	if t.binDirID, err = fileIdentity(t.binDir); err != nil {
		return nil, err
	}
	return t, nil
}

// Home returns the trial's verified locator-named home directory.
func (t *NativeLoginTrial) Home() string { return t.homePath }

// BinaryPath returns the fixed installed proxy path under Home().
func (t *NativeLoginTrial) BinaryPath() string {
	return filepath.Join(t.homePath, ".claude", paths.GoGatewayDirName, "bin", "claude-code-proxy")
}

func (t *NativeLoginTrial) listen(trialID string) error {
	path := "/tmp/mgwf-" + trialID
	if err := os.Mkdir(path, 0o700); err != nil {
		return err
	}
	t.sockPath = path
	root, err := os.OpenRoot(path)
	if err != nil {
		return err
	}
	t.sockRoot = root
	if t.sockDir, err = root.Stat("."); err != nil {
		return err
	}
	named, err := os.Lstat(path)
	if err != nil {
		return err
	}
	id, ok := identityOf(t.sockDir)
	if !ok || !os.SameFile(t.sockDir, named) || id.uid != uint32(os.Geteuid()) || id.mode&0o077 != 0 {
		return fmt.Errorf("%w: socket directory is not private", ErrNativeImage)
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "unix", path+"/s")
	if err != nil {
		return err
	}
	listener, ok := ln.(*net.UnixListener)
	if !ok {
		return errors.Join(fmt.Errorf("%w: unexpected listener type", ErrNativeImage), ln.Close())
	}
	listener.SetUnlinkOnClose(false)
	t.listener = listener
	entry, err := root.Lstat("s")
	if err != nil {
		return err
	}
	if entry.Mode()&fs.ModeSocket == 0 {
		return fmt.Errorf("%w: bound entry is not a socket", ErrNativeImage)
	}
	t.sockEntry = entry
	return nil
}

func (t *NativeLoginTrial) stageTicket(binRoot *os.Root) error {
	w, err := binRoot.OpenFile("tickets", os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o400)
	if err != nil {
		return err
	}
	_, writeErr := w.Write(t.ticket[:])
	if err := errors.Join(writeErr, w.Chmod(0o400), w.Close()); err != nil {
		return err
	}
	f, err := binRoot.OpenFile("tickets", os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	t.ticketFile = f
	info, err := f.Stat()
	if err != nil {
		return err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("%w: no ticket stat", ErrNativeImage)
	}
	if st.Nlink != 1 {
		return fmt.Errorf("%w: ticket file has multiple links", ErrNativeImage)
	}
	id := statIdentity(st)
	if id.mode&syscall.S_IFMT != syscall.S_IFREG || id.uid != uint32(os.Geteuid()) || id.mode&0o377 != 0 || id.size != nativeSecretLen {
		return fmt.Errorf("%w: invalid staged ticket identity", ErrNativeImage)
	}
	t.ticketID = id
	return nil
}

func (t *NativeLoginTrial) stageBinary(data []byte) error {
	w, err := t.binRoot.OpenFile("claude-code-proxy", os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o700)
	if err != nil {
		return err
	}
	_, err = w.Write(data)
	if err := errors.Join(err, w.Chmod(0o500), w.Close()); err != nil {
		return err
	}
	if t.staged, err = t.binRoot.OpenFile("claude-code-proxy", os.O_RDONLY|syscall.O_NOFOLLOW, 0); err != nil {
		return err
	}
	if t.stagedID, err = fileIdentity(t.staged); err != nil {
		return err
	}
	if t.stagedID.mode&syscall.S_IFMT != syscall.S_IFREG || t.stagedID.mode&0o222 != 0 || t.stagedID.mode&0o100 == 0 || t.stagedID.size != int64(len(data)) {
		return fmt.Errorf("%w: staged proxy copy is not a read-only, owner-executable regular file", ErrNativeImage)
	}
	_, err = readVerified(t.staged, t.stagedID.size, t.id.digest)
	return err
}

// SameEntries checks without following symlinks that the staged binary, ticket bank and bin directory
// match the retained identities.
func (t *NativeLoginTrial) SameEntries() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return fmt.Errorf("%w: trial closed", ErrNativeImage)
	}
	return t.sameEntriesLocked()
}

func (t *NativeLoginTrial) sameEntriesLocked() error {
	heldBin, err := t.staged.Stat()
	if err != nil {
		return errors.Join(ErrNativeImage, err)
	}
	heldTicket, err := t.ticketFile.Stat()
	if err != nil {
		return errors.Join(ErrNativeImage, err)
	}
	heldDir, err := t.binDir.Stat()
	if err != nil {
		return errors.Join(ErrNativeImage, err)
	}
	heldDirID, err := fileIdentity(t.binDir)
	if err != nil {
		return errors.Join(ErrNativeImage, err)
	}
	namedBin, err := t.binRoot.Lstat("claude-code-proxy")
	if err != nil {
		return errors.Join(ErrNativeImage, redact(err))
	}
	namedTicket, err := t.binRoot.Lstat("tickets")
	if err != nil {
		return errors.Join(ErrNativeImage, redact(err))
	}
	if !namedBin.Mode().IsRegular() || !os.SameFile(namedBin, heldBin) {
		return fmt.Errorf("%w: staged proxy entry replaced", ErrNativeImage)
	}
	if !namedTicket.Mode().IsRegular() || !os.SameFile(namedTicket, heldTicket) {
		return fmt.Errorf("%w: staged ticket entry replaced", ErrNativeImage)
	}
	if !heldDir.IsDir() || heldDirID.dev != t.binDirID.dev || heldDirID.ino != t.binDirID.ino || heldDir.Mode().Perm()&0o222 != 0 {
		return fmt.Errorf("%w: bin directory replaced or became writable", ErrNativeImage)
	}
	return nil
}

// Accept waits for the staged login proxy connection, consumes its one-use ticket, verifies kernel
// peer credentials, challenge, ticket, claimed PID, job tag and executed image dev/ino, and returns
// the authenticated peer prior to admission.
func (t *NativeLoginTrial) Accept(ctx context.Context) (*NativeLoginPeer, error) {
	t.op.Lock()
	defer t.op.Unlock()
	t.mu.Lock()
	pending, consumed, closed := t.pending, t.consumed, t.closed
	t.mu.Unlock()
	switch {
	case closed:
		return nil, fmt.Errorf("%w: trial closed", ErrNativeProtocol)
	case consumed || !pending:
		return nil, ErrNativeCapabilityConsumed
	}

	deadline := time.Now().Add(nativeAcceptLimit)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err := t.listener.SetDeadline(deadline); err != nil {
		return nil, redact(err)
	}
	release := watchContext(ctx, func() { _ = t.listener.SetDeadline(time.Unix(1, 0)) })
	conn, err := t.listener.AcceptUnix()
	release()
	if err != nil {
		return nil, fmt.Errorf("%w: accept: %w", ErrNativeProtocol, redact(err))
	}
	accepted := time.Now()
	peer := &NativeLoginPeer{trial: t, conn: conn, end: accepted.Add(nativeLongLife + nativeLifeMargin)}
	t.mu.Lock()
	t.pending = false
	t.consumed = true
	t.peers = append(t.peers, peer)
	t.mu.Unlock()
	if err := peer.authenticate(ctx, t.ticket, accepted.Add(nativeHandshake)); err != nil {
		return nil, errors.Join(err, peer.Close())
	}
	return peer, nil
}

// Close closes owned descriptors and removes verified trial-owned files while preserving foreign entries.
func (t *NativeLoginTrial) Close() error {
	t.op.Lock()
	defer t.op.Unlock()
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	peers := t.peers
	t.peers = nil
	t.mu.Unlock()

	var errs []error
	for _, peer := range peers {
		errs = append(errs, peer.Close())
	}
	if t.listener != nil {
		errs = append(errs, t.listener.Close())
	}
	if t.sockRoot != nil {
		if t.sockEntry != nil {
			if info, err := t.sockRoot.Lstat("s"); err == nil && os.SameFile(info, t.sockEntry) {
				errs = append(errs, redact(t.sockRoot.Remove("s")))
			}
		}
		errs = append(errs, t.sockRoot.Close())
		if named, err := os.Lstat(t.sockPath); err == nil && os.SameFile(named, t.sockDir) {
			errs = append(errs, redact(os.Remove(t.sockPath)))
		}
	}
	if t.binDir != nil {
		errs = append(errs, t.binDir.Chmod(0o700))
	}
	if t.staged != nil {
		if info, err := t.binRoot.Lstat("claude-code-proxy"); err == nil {
			if held, err := t.staged.Stat(); err == nil && os.SameFile(info, held) {
				errs = append(errs, redact(t.binRoot.Remove("claude-code-proxy")))
			}
		}
		errs = append(errs, redact(t.staged.Close()))
	}
	if t.ticketFile != nil {
		if info, err := t.binRoot.Lstat("tickets"); err == nil {
			if held, err := t.ticketFile.Stat(); err == nil && os.SameFile(info, held) {
				errs = append(errs, redact(t.binRoot.Remove("tickets")))
			}
		}
		errs = append(errs, redact(t.ticketFile.Close()))
	}
	if t.binRoot != nil {
		errs = append(errs, t.binRoot.Close())
	}
	if t.binDir != nil {
		errs = append(errs, t.binDir.Close())
	}
	if t.parent != nil && t.homeName != "" {
		// Remove empty trial-owned directories; preserve foreign/caller files if present.
		for _, rel := range []string{
			filepath.Join(t.homeName, ".claude", paths.GoGatewayDirName, "bin"),
			filepath.Join(t.homeName, ".claude", paths.GoGatewayDirName),
			filepath.Join(t.homeName, ".claude"),
			t.homeName,
		} {
			if err := t.parent.Remove(rel); err != nil && !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, syscall.ENOTEMPTY) && !errors.Is(err, fs.ErrExist) {
				errs = append(errs, err)
			}
		}
	}
	if t.parent != nil {
		errs = append(errs, t.parent.Close())
	}
	return errors.Join(errs...)
}

type nativeLoginState int

const (
	nativeLoginAuthenticated nativeLoginState = iota + 1
	nativeLoginAdmitted
	nativeLoginReported
	nativeLoginReady
	nativeLoginHeld
	nativeLoginInputRead
	nativeLoginMarked
	nativeLoginFinished
	nativeLoginFailed
)

// NativeLoginPeer is one authenticated NativeLoginProxy connection.
type NativeLoginPeer struct {
	trial  *NativeLoginTrial
	conn   *net.UnixConn
	pid    int
	end    time.Time
	closed atomic.Bool
	mu     sync.Mutex
	state  nativeLoginState
}

// PID returns the kernel peer PID observed on connection acceptance.
func (p *NativeLoginPeer) PID() int { return p.pid }

// Close closes the peer socket immediately without signaling or waiting for the child process.
func (p *NativeLoginPeer) Close() error {
	p.closed.Store(true)
	if err := p.conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		return redact(err)
	}
	return nil
}

func (p *NativeLoginPeer) authenticate(ctx context.Context, ticket [nativeSecretLen]byte, deadline time.Time) error {
	uid, pid, err := peerCredentials(p.conn)
	if err != nil {
		return fmt.Errorf("%w: peer credentials: %w", ErrNativeProtocol, err)
	}
	if uid != os.Geteuid() || pid <= 1 {
		return fmt.Errorf("%w: peer credentials refused", ErrNativeProtocol)
	}
	var challenge [nativeSecretLen]byte
	if _, err := rand.Read(challenge[:]); err != nil {
		return err
	}
	if err := p.send(ctx, deadline, nativeOpChallenge, challenge[:]); err != nil {
		return err
	}
	// Payload: [challenge:16][ticket:16][pid:u32][tag:16][dev:u64][ino:u64] = 68 bytes.
	auth, err := p.receive(ctx, deadline, nativeOpAuth, 3*nativeSecretLen+20)
	if err != nil {
		return err
	}
	claimed := binary.BigEndian.Uint32(auth[2*nativeSecretLen:])
	execDev := binary.BigEndian.Uint64(auth[3*nativeSecretLen+4:])
	execIno := binary.BigEndian.Uint64(auth[3*nativeSecretLen+12:])
	switch {
	case subtle.ConstantTimeCompare(auth[:nativeSecretLen], challenge[:]) != 1:
		return fmt.Errorf("%w: challenge mismatch", ErrNativeProtocol)
	case subtle.ConstantTimeCompare(auth[nativeSecretLen:2*nativeSecretLen], ticket[:]) != 1:
		return fmt.Errorf("%w: ticket mismatch", ErrNativeProtocol)
	case int64(claimed) != int64(pid):
		return fmt.Errorf("%w: reported PID differs from kernel peer", ErrNativeProtocol)
	case !bytes.Equal(auth[2*nativeSecretLen+4:3*nativeSecretLen+4], p.trial.id.tag[:]):
		return fmt.Errorf("%w: job tag mismatch", ErrNativeProtocol)
	case execDev != p.trial.stagedID.dev || execIno != p.trial.stagedID.ino:
		return fmt.Errorf("%w: executed image identity mismatch", ErrNativeProtocol)
	}
	p.pid = pid
	p.state = nativeLoginAuthenticated
	return nil
}

// Admit verifies the independently observed direct child PID matches this peer and sends ADMIT.
func (p *NativeLoginPeer) Admit(boundPID int) error {
	return p.transition([]nativeLoginState{nativeLoginAuthenticated}, func() error {
		if boundPID != p.pid {
			return ErrNativeUnbound
		}
		if err := p.trial.SameEntries(); err != nil {
			return err
		}
		if err := p.send(context.Background(), p.end, nativeOpAdmit, nil); err != nil {
			return err
		}
		p.state = nativeLoginAdmitted
		return nil
	})
}

// ReadReport receives REPORT containing argc, validated tail, parent PID and stdio descriptors 0..2.
func (p *NativeLoginPeer) ReadReport(ctx context.Context) (NativeLoginReport, error) {
	var rep NativeLoginReport
	err := p.transition([]nativeLoginState{nativeLoginAdmitted}, func() error {
		payload, err := p.receive(ctx, p.end, nativeOpReport, nativeLoginReportHeader+3*nativeReportRecord)
		if err != nil {
			return err
		}
		be := binary.BigEndian
		rep.Argc = be.Uint32(payload[0:4])
		rep.Tail = NativeLoginTail(payload[4])
		rep.ParentPID = be.Uint32(payload[5:9])
		if rep.Tail != NativeLoginTailLogin && rep.Tail != NativeLoginTailDevice {
			return fmt.Errorf("%w: invalid login tail %d", ErrNativeProtocol, payload[4])
		}
		for i := range 3 {
			rec := payload[nativeLoginReportHeader+i*nativeReportRecord:]
			appendMode, err := nativeBool(rec[33])
			if err != nil {
				return err
			}
			d := NativeDescriptor{
				FD:     be.Uint32(rec[0:4]),
				Mode:   be.Uint32(rec[4:8]),
				Dev:    be.Uint64(rec[8:16]),
				Ino:    be.Uint64(rec[16:24]),
				Rdev:   be.Uint64(rec[24:32]),
				Access: rec[32],
				Append: appendMode,
			}
			if d.FD != uint32(i) || d.Access > 2 {
				return fmt.Errorf("%w: invalid stdio descriptor record slot %d", ErrNativeProtocol, i)
			}
			rep.Descriptors[i] = d
		}
		p.state = nativeLoginReported
		return nil
	})
	return rep, err
}

// ReadReady receives the empty READY announcement after ReadReport.
func (p *NativeLoginPeer) ReadReady(ctx context.Context) error {
	return p.transition([]nativeLoginState{nativeLoginReported}, func() error {
		if _, err := p.receive(ctx, p.end, nativeOpReady, 0); err != nil {
			return err
		}
		p.state = nativeLoginReady
		return nil
	})
}

// Exit requests intentional exit with code and waits for DONE before the fixture calls _exit(code).
func (p *NativeLoginPeer) Exit(ctx context.Context, code uint8) error {
	return p.transition([]nativeLoginState{nativeLoginReady, nativeLoginInputRead, nativeLoginMarked}, func() error {
		if err := p.send(ctx, p.end, nativeOpLoginExit, []byte{code}); err != nil {
			return err
		}
		if _, err := p.receive(ctx, p.end, nativeOpDone, 0); err != nil {
			return err
		}
		p.state = nativeLoginFinished
		return nil
	})
}

// Kill requests the fixture to raise SIGKILL against itself without sending DONE.
func (p *NativeLoginPeer) Kill(ctx context.Context, sig syscall.Signal) error {
	return p.transition([]nativeLoginState{nativeLoginReady}, func() error {
		if sig != syscall.SIGKILL || sig <= 0 || sig > 0xff {
			return fmt.Errorf("%w: login KILL accepts SIGKILL only", ErrNativeProtocol)
		}
		if err := p.send(ctx, p.end, nativeOpLoginKill, []byte{byte(sig)}); err != nil {
			return err
		}
		p.state = nativeLoginFinished
		return nil
	})
}

// StartHold sends HOLD(dev, ino) authorizing fd 0 read and returns once ARMED confirms pre-read readiness.
func (p *NativeLoginPeer) StartHold(ctx context.Context, dev, ino uint64) error {
	return p.transition([]nativeLoginState{nativeLoginReady}, func() error {
		payload := make([]byte, 16)
		binary.BigEndian.PutUint64(payload[0:8], dev)
		binary.BigEndian.PutUint64(payload[8:16], ino)
		if err := p.send(ctx, p.end, nativeOpLoginHold, payload); err != nil {
			return err
		}
		if _, err := p.receive(ctx, p.end, nativeOpLoginArmed, 0); err != nil {
			return err
		}
		p.state = nativeLoginHeld
		return nil
	})
}

// ReadInput receives INPUT(len:u8, bytes[len]) once the held stdin FIFO reaches completion or EOF.
func (p *NativeLoginPeer) ReadInput(ctx context.Context) ([]byte, error) {
	var out []byte
	err := p.transition([]nativeLoginState{nativeLoginHeld}, func() error {
		payload, err := p.receive(ctx, p.end, nativeOpLoginInput, -1)
		if err != nil {
			return err
		}
		if len(payload) < 1 || len(payload)-1 != int(payload[0]) || int(payload[0]) > nativeLoginMaxInput {
			return fmt.Errorf("%w: malformed login INPUT frame", ErrNativeProtocol)
		}
		out = append([]byte(nil), payload[1:]...)
		p.state = nativeLoginInputRead
		return nil
	})
	return out, err
}

// Mark sends MARK(dev, ino) authorizing exact "mgwf stdout\n" write to matching regular fd 1.
func (p *NativeLoginPeer) Mark(ctx context.Context, dev, ino uint64) (bool, error) {
	var wrote bool
	err := p.transition([]nativeLoginState{nativeLoginReady}, func() error {
		payload := make([]byte, 16)
		binary.BigEndian.PutUint64(payload[0:8], dev)
		binary.BigEndian.PutUint64(payload[8:16], ino)
		if err := p.send(ctx, p.end, nativeOpLoginMark, payload); err != nil {
			return err
		}
		resp, err := p.receive(ctx, p.end, nativeOpLoginMarked, 1)
		if err != nil {
			return err
		}
		wrote, err = nativeBool(resp[0])
		if err != nil {
			return err
		}
		p.state = nativeLoginMarked
		return nil
	})
	return wrote, err
}

func (p *NativeLoginPeer) transition(allowed []nativeLoginState, step func() error) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed.Load() {
		return fmt.Errorf("%w: peer closed", ErrNativeProtocol)
	}
	valid := false
	for _, s := range allowed {
		valid = valid || p.state == s
	}
	if !valid {
		return fmt.Errorf("%w: invalid login peer state transition", ErrNativeProtocol)
	}
	if err := step(); err != nil {
		p.state = nativeLoginFailed
		if closeErr := p.conn.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			return errors.Join(err, closeErr)
		}
		return err
	}
	return nil
}

func (p *NativeLoginPeer) deadline(ctx context.Context, limit time.Time) time.Time {
	if d, ok := ctx.Deadline(); ok && d.Before(limit) {
		return d
	}
	return limit
}

func (p *NativeLoginPeer) send(ctx context.Context, deadline time.Time, op byte, payload []byte) error {
	frame := make([]byte, nativeFrameHeader+len(payload))
	copy(frame, "MGWF")
	frame[4], frame[5], frame[6] = 1, byte(NativeLoginProxy), op
	binary.BigEndian.PutUint16(frame[8:], uint16(len(payload)))
	copy(frame[nativeFrameHeader:], payload)
	if err := p.conn.SetWriteDeadline(p.deadline(ctx, deadline)); err != nil {
		return redact(err)
	}
	defer watchContext(ctx, func() { _ = p.conn.SetWriteDeadline(time.Unix(1, 0)) })()
	if _, err := p.conn.Write(frame); err != nil {
		return fmt.Errorf("%w: send: %w", ErrNativeProtocol, redact(err))
	}
	return nil
}

func (p *NativeLoginPeer) receive(ctx context.Context, deadline time.Time, op byte, length int) ([]byte, error) {
	if err := p.conn.SetReadDeadline(p.deadline(ctx, deadline)); err != nil {
		return nil, redact(err)
	}
	defer watchContext(ctx, func() { _ = p.conn.SetReadDeadline(time.Unix(1, 0)) })()
	var header [nativeFrameHeader]byte
	if _, err := io.ReadFull(p.conn, header[:]); err != nil {
		return nil, fmt.Errorf("%w: receive: %w", ErrNativeProtocol, redact(err))
	}
	size := int(binary.BigEndian.Uint16(header[8:]))
	if string(header[:4]) != "MGWF" || header[4] != 1 || header[5] != byte(NativeLoginProxy) || header[7] != 0 || size > nativeMaxPayload {
		return nil, fmt.Errorf("%w: malformed frame header", ErrNativeProtocol)
	}
	if header[6] != op || (length >= 0 && size != length) {
		return nil, fmt.Errorf("%w: got opcode %d with %d bytes, want opcode %d", ErrNativeProtocol, header[6], size, op)
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(p.conn, payload); err != nil {
		return nil, fmt.Errorf("%w: receive: %w", ErrNativeProtocol, redact(err))
	}
	return payload, nil
}
