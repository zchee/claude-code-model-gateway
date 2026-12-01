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
	"crypto/sha256"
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
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// nativeFixtureIdentity is linked by the process-tier recipe as "tag:sha256:dev:ino": the job tag compiled into the
// fixture, the image's SHA-256 digest in lowercase hexadecimal, and its device and inode in decimal. It is empty in
// every other build, which refuses the fixture.
var nativeFixtureIdentity string

// NativeImageKey names the Environment entry that locates the job's fixture build output. The locator only finds
// the image; the linked identity decides whether it may run. The controller keeps it: it never belongs in the
// environment a fixture is started with.
const NativeImageKey = "MODEL_GATEWAY_TEST_NATIVE_IMAGE"

// NativeRole selects one role of the native test fixture.
type NativeRole byte

const (
	// NativeDetached reports its process, descriptor and environment state and writes authorized log markers.
	NativeDetached NativeRole = 'd'
	// NativeStandIn holds until released and, when prepared for it, creates one session-leading grandchild.
	NativeStandIn NativeRole = 's'
	// NativeGrandchild is the role of the stand-in's forked branch; it is never staged or started directly.
	NativeGrandchild NativeRole = 'g'
	// NativeVersion prints its version line on request and exits after the controller acknowledges it.
	NativeVersion NativeRole = 'v'
	// NativeVersionHang announces itself and then stays silent until its own alarm ends it.
	NativeVersionHang NativeRole = 'h'
	// NativeInstaller runs signed installer-variant binaries without basename or env behavior selectors.
	NativeInstaller NativeRole = 'i'
)

var (
	// ErrNativeImage identifies a fixture image or staged copy refused before it could run.
	ErrNativeImage = errors.New("native fixture image refused")
	// ErrNativeProtocol identifies a failed authentication or a malformed, unexpected or late fixture frame.
	ErrNativeProtocol = errors.New("native fixture protocol failure")
	// ErrNativeUnbound identifies a peer whose kernel process ID is not the process its consumer launched.
	ErrNativeUnbound = errors.New("native fixture peer is not the launched process")
)

// ErrNativeCapabilityConsumed identifies a role whose one-use capability was consumed by an earlier accepted connection.
var ErrNativeCapabilityConsumed = fmt.Errorf("%w: capability already consumed", ErrNativeProtocol)

const (
	nativeMaxImage     = 4 << 20
	nativeSecretLen    = 16
	nativeFrameHeader  = 10
	nativeMaxPayload   = 4096
	nativeHandshake    = 3 * time.Second
	nativeAcceptLimit  = 10 * time.Second
	nativeShortLife    = 15 * time.Second
	nativeLongLife     = 20 * time.Second
	nativeWorkerLife   = 60 * time.Second
	nativeLifeMargin   = time.Second
	nativeReportFixed  = 57
	nativeReportRecord = 34
	nativeImageIDLen   = 16 // The scripted AUTH's executed-image device and inode, big-endian.
)

const (
	nativeOpChallenge byte = iota + 1
	nativeOpAuth
	nativeOpAdmit
	nativeOpReport
	nativeOpReady
	nativeOpRelease
	nativeOpDone
	nativeOpSpawn
	nativeOpSpawned
	nativeOpJoin
	nativeOpJoined
	nativeOpAnnounce
	nativeOpPrinted
	nativeOpReceived
	nativeOpOutput
	nativeOpCompleted
)

type nativeIdentity struct {
	tag      [nativeSecretLen]byte
	digest   [sha256.Size]byte
	dev, ino uint64
}

func decodeLowerHex(dst []byte, text string) bool {
	if len(text) != 2*len(dst) {
		return false
	}
	for i := 0; i < len(text); i++ {
		if c := text[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	_, err := hex.Decode(dst, []byte(text))
	return err == nil
}

func parseCanonicalUint(text string) (uint64, bool) {
	if text == "" || (len(text) > 1 && text[0] == '0') || strings.TrimLeft(text, "0123456789") != "" {
		return 0, false
	}
	value, err := strconv.ParseUint(text, 10, 64)
	return value, err == nil
}

func parseNativeIdentity(text string) (nativeIdentity, error) {
	var id nativeIdentity
	fields := strings.Split(text, ":")
	if len(fields) != 4 || !decodeLowerHex(id.tag[:], fields[0]) || !decodeLowerHex(id.digest[:], fields[1]) {
		return id, fmt.Errorf("%w: missing or malformed linked identity", ErrNativeImage)
	}
	var okDev, okIno bool
	id.dev, okDev = parseCanonicalUint(fields[2])
	id.ino, okIno = parseCanonicalUint(fields[3])
	if !okDev || !okIno {
		return id, fmt.Errorf("%w: missing or malformed linked identity", ErrNativeImage)
	}
	return id, nil
}

// redact removes the path or address from a filesystem or network error: staged names and socket paths carry the
// trial's identifiers and capabilities, which are never logged.
func redact(err error) error {
	var pathErr *fs.PathError
	var linkErr *os.LinkError
	var opErr *net.OpError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &pathErr):
		return fmt.Errorf("%s: %w", pathErr.Op, pathErr.Err)
	case errors.As(err, &linkErr):
		return fmt.Errorf("%s: %w", linkErr.Op, linkErr.Err)
	case errors.As(err, &opErr):
		return fmt.Errorf("%s: %w", opErr.Op, opErr.Err)
	default:
		return err
	}
}

type nativeFileIdentity struct {
	mode     uint32
	dev, ino uint64
	rdev     uint64
	uid      uint32
	size     int64
}

func identityOf(info fs.FileInfo) (nativeFileIdentity, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return nativeFileIdentity{}, false
	}
	return statIdentity(st), true
}

func fileIdentity(file *os.File) (nativeFileIdentity, error) {
	info, err := file.Stat()
	if err != nil {
		return nativeFileIdentity{}, redact(err)
	}
	id, ok := identityOf(info)
	if !ok {
		return nativeFileIdentity{}, fmt.Errorf("%w: no file identity", ErrNativeImage)
	}
	return id, nil
}

// readVerified reads exactly size bytes from the start of file, bounded by size plus one, and checks their digest.
func readVerified(file *os.File, size int64, digest [sha256.Size]byte) ([]byte, error) {
	data, err := io.ReadAll(io.NewSectionReader(file, 0, size+1))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNativeImage, redact(err))
	}
	if int64(len(data)) != size || sha256.Sum256(data) != digest {
		return nil, fmt.Errorf("%w: content does not match the linked digest", ErrNativeImage)
	}
	return data, nil
}

// openNativeBuildImage opens the job's build image without following a final symlink and verifies it on that
// descriptor alone: regular, owned, executable, not group or world writable, bounded in size, with the linked
// device, inode and digest. It returns the image path, the open descriptor and the verified bytes.
func openNativeBuildImage(env Environment, id nativeIdentity) (string, *os.File, []byte, error) {
	path, ok := env[NativeImageKey]
	if !ok || !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return "", nil, nil, fmt.Errorf("%w: no absolute clean image locator", ErrNativeImage)
	}
	file, data, err := openAndVerifyNativeImage(path, id)
	if err != nil {
		return "", nil, nil, err
	}
	return path, file, data, nil
}

func openAndVerifyNativeImage(path string, id nativeIdentity) (*os.File, []byte, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, nil, fmt.Errorf("%w: no absolute clean image locator", ErrNativeImage)
	}
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %w", ErrNativeImage, err)
	}
	file := os.NewFile(uintptr(fd), path)
	got, err := fileIdentity(file)
	if err == nil {
		switch {
		case got.mode&syscall.S_IFMT != syscall.S_IFREG:
			err = errors.New("not a regular file")
		case got.uid != uint32(os.Geteuid()):
			err = errors.New("not owned by the test user")
		case got.mode&0o100 == 0 || got.mode&0o022 != 0:
			err = errors.New("not owner-executable or writable by others")
		case got.size < 1 || got.size > nativeMaxImage:
			err = errors.New("size out of range")
		case got.dev != id.dev || got.ino != id.ino:
			err = errors.New("not the linked image")
		}
	}
	var data []byte
	if err == nil {
		data, err = readVerified(file, got.size, id.digest)
	}
	if err != nil {
		return nil, nil, errors.Join(fmt.Errorf("%w: %w", ErrNativeImage, err), file.Close())
	}
	return file, data, nil
}

// NativeTrial is one staged fixture role with its private socket directory and one-use capabilities.
//
// Accept and Close hold op for their whole run, so they are serialized; mu guards the state they and the peers share
// and is never held while a peer is closed.
type NativeTrial struct {
	op         sync.Mutex
	mu         sync.Mutex
	role       NativeRole
	id         nativeIdentity
	parent     *os.Root
	imageName  string
	imageDir   *os.File
	imageRoot  *os.Root
	imagePath  string
	stagedName string
	staged     *os.File
	stagedID   nativeFileIdentity
	sockPath   string
	sockRoot   *os.Root
	sockDir    fs.FileInfo
	sockEntry  fs.FileInfo // The bound socket's directory entry, recorded right after the bind.
	listener   *net.UnixListener
	pending    map[NativeRole][nativeSecretLen]byte
	consumed   map[NativeRole]bool
	// tickets holds a worker or scripted trial's banks by role and burned marks each ticket an accept consumed or
	// cancelled; ticketsFile is the trial's own tickets file, by which Close recognizes the entry. All three are nil
	// in other trials.
	tickets     map[NativeRole][][nativeSecretLen]byte
	burned      map[NativeRole][]bool
	ticketsFile *os.File
	grandchild  bool
	spawned     int
	peers       []*NativePeer
	closed      bool
	// probes is a scripted trial's environment selection, fixed when it is staged and never changed after; every
	// ADMIT of the trial carries it.
	probes NativeVersionEnv
}

// PrepareNativeFixture verifies the job image and stages one role in a private sandbox directory.
//
// env must name the sandbox explicitly, disable usage reporting and carry NativeImageKey; dir must be an existing,
// private directory inside that sandbox. The image is opened without following a final symlink and checked on its
// descriptor against the identity linked into the test binary; only those verified bytes are copied into a new
// read-only directory under dir, whose staged basename encodes the role, this controller's process ID and one-use
// capabilities. withGrandchild is valid only for NativeStandIn and adds the grandchild's secondary capability.
// A missing or malformed identity, a stale, replaced or symlinked image, or an unexpected lookup error is refused
// before anything runs. The accessor neither starts a process nor edits an environment; the caller starts the
// image from VerifiedPath with an environment that does not contain NativeImageKey.
//
// Connections are authenticated by kernel peer credentials, a fresh challenge, the one-use capability and the job
// tag. A deliberate impersonation by another process of the same user, which can read the staged name or rewrite
// its own namespace, is outside what the fixture defends against.
func PrepareNativeFixture(env Environment, dir string, role NativeRole, withGrandchild bool) (*NativeTrial, error) {
	return prepareNativeFixture(env, dir, role, withGrandchild, nativeFixtureIdentity)
}

func prepareNativeFixture(env Environment, dir string, role NativeRole, withGrandchild bool, linked string) (*NativeTrial, error) {
	switch role {
	case NativeDetached, NativeStandIn, NativeVersion, NativeVersionHang:
	default:
		return nil, fmt.Errorf("%w: role %q cannot be staged", ErrNativeImage, rune(role))
	}
	if withGrandchild && role != NativeStandIn {
		return nil, fmt.Errorf("%w: only the stand-in may create a grandchild", ErrNativeImage)
	}
	return stageNativeTrial(env, dir, role, linked, func(t *NativeTrial, trialID string) (string, error) {
		var capability, secondary [nativeSecretLen]byte
		for _, secret := range []*[nativeSecretLen]byte{&capability, &secondary} {
			if _, err := rand.Read(secret[:]); err != nil {
				return "", err
			}
		}
		t.pending[role] = capability
		name := fmt.Sprintf("mgwf1.%c.%d.%s.%s", rune(role), os.Getpid(), trialID, hex.EncodeToString(capability[:]))
		if withGrandchild {
			t.grandchild = true
			t.pending[NativeGrandchild] = secondary
			name += "." + hex.EncodeToString(secondary[:])
		}
		return name, nil
	})
}

// stageNativeTrial verifies the job image and creates the trial's private socket directory, its listener and its
// dedicated image directory. name then adds the role's capabilities and any entry of its own to the still writable
// image directory and returns the staged basename; the verified bytes are staged under it and the directory is made
// read-only. On any failure Close undoes what was created.
func stageNativeTrial(env Environment, dir string, role NativeRole, linked string, name func(t *NativeTrial, trialID string) (string, error)) (_ *NativeTrial, err error) {
	if _, explicit := env[sandboxKey]; !explicit {
		return nil, ErrOutsideSandbox
	}
	if env[usageEndpointKey] != "0" {
		return nil, ErrUsageEndpoint
	}
	id, err := parseNativeIdentity(linked)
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

	t := &NativeTrial{role: role, id: id, pending: make(map[NativeRole][nativeSecretLen]byte), consumed: make(map[NativeRole]bool)}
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

	var trialID, dirID [nativeSecretLen]byte
	for _, secret := range []*[nativeSecretLen]byte{&trialID, &dirID} {
		if _, err := rand.Read(secret[:]); err != nil {
			return nil, err
		}
	}
	if err := t.listen(hex.EncodeToString(trialID[:])); err != nil {
		return nil, redact(err)
	}

	t.imageName = "mgwf-image-" + hex.EncodeToString(dirID[:8])
	if err := t.parent.Mkdir(t.imageName, 0o700); err != nil {
		return nil, err
	}
	if t.imageRoot, err = t.parent.OpenRoot(t.imageName); err != nil {
		return nil, err
	}
	if t.imageDir, err = t.imageRoot.Open("."); err != nil {
		return nil, err
	}
	t.imagePath = filepath.Join(resolved, t.imageName)
	if t.stagedName, err = name(t, hex.EncodeToString(trialID[:])); err != nil {
		return nil, redact(err)
	}
	if err := t.stage(data); err != nil {
		return nil, redact(err)
	}
	// The dedicated directory stays read and search only until Close.
	if err := t.imageDir.Chmod(0o500); err != nil {
		return nil, err
	}
	return t, nil
}

func privateDirectory(root *os.Root, resolved string) error {
	held, err := root.Stat(".")
	if err != nil {
		return err
	}
	named, err := os.Lstat(resolved)
	if err != nil {
		return err
	}
	id, ok := identityOf(held)
	if !ok || !held.IsDir() || !os.SameFile(held, named) || id.uid != uint32(os.Geteuid()) || id.mode&0o022 != 0 {
		return fmt.Errorf("%w: fixture directory is not a private directory of the test user", ErrOutsideSandbox)
	}
	return nil
}

// listen creates the short private socket directory exclusively and binds the trial's listener inside it.
func (t *NativeTrial) listen(trialID string) error {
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
	listener.SetUnlinkOnClose(false) // Close removes the verified entry through the held directory.
	t.listener = listener
	// Record the filesystem identity of the entry the bind created, not of the listening descriptor. Without it Close
	// leaves the entry alone.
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

// stage copies the verified bytes into an exclusive file, removes its write permission, closes the writer and
// retains a separately verified read descriptor.
func (t *NativeTrial) stage(data []byte) error {
	w, err := t.imageRoot.OpenFile(t.stagedName, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o700)
	if err != nil {
		return err
	}
	_, err = w.Write(data)
	if err := errors.Join(err, w.Chmod(0o500), w.Close()); err != nil {
		return err
	}
	if t.staged, err = t.imageRoot.OpenFile(t.stagedName, os.O_RDONLY|syscall.O_NOFOLLOW, 0); err != nil {
		return err
	}
	if t.stagedID, err = fileIdentity(t.staged); err != nil {
		return err
	}
	if t.stagedID.mode&syscall.S_IFMT != syscall.S_IFREG || t.stagedID.mode&0o222 != 0 || t.stagedID.mode&0o100 == 0 || t.stagedID.size != int64(len(data)) {
		return fmt.Errorf("%w: staged copy is not a read-only, owner-executable regular file", ErrNativeImage)
	}
	_, err = readVerified(t.staged, t.stagedID.size, t.id.digest)
	return err
}

// VerifiedPath rechecks the staged executable's original size, digest, owner-execute permission, read-only mode and retained file identity before returning its verified path.
//
// The checks run on the retained descriptor first; the size is compared before any byte is read, and the digest is
// computed over at most the original size plus one byte. The anchored directory entry and the full path must then
// name that same file without following a final symlink. Every refusal wraps ErrNativeImage.
func (t *NativeTrial) VerifiedPath() (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return "", fmt.Errorf("%w: trial closed", ErrNativeImage)
	}
	held, err := fileIdentity(t.staged)
	if err != nil {
		return "", errors.Join(ErrNativeImage, err)
	}
	switch {
	case held.mode&syscall.S_IFMT != syscall.S_IFREG || held.dev != t.stagedID.dev || held.ino != t.stagedID.ino:
		return "", fmt.Errorf("%w: staged descriptor changed", ErrNativeImage)
	case held.size != t.stagedID.size:
		return "", fmt.Errorf("%w: staged size changed", ErrNativeImage)
	case held.mode&0o222 != 0:
		return "", fmt.Errorf("%w: staged copy is writable", ErrNativeImage)
	case held.mode&0o100 == 0:
		return "", fmt.Errorf("%w: staged copy is not owner-executable", ErrNativeImage)
	}
	if _, err := readVerified(t.staged, t.stagedID.size, t.id.digest); err != nil {
		return "", err
	}
	path := filepath.Join(t.imagePath, t.stagedName)
	if err := t.sameEntries(path); err != nil {
		return "", err
	}
	return path, nil
}

// sameEntries checks, without following a final symlink, that the anchored entry and the full path both name the
// retained staged file, and that the directory is still the dedicated read-only one.
func (t *NativeTrial) sameEntries(path string) error {
	stagedInfo, err := t.staged.Stat()
	if err != nil {
		return errors.Join(ErrNativeImage, err)
	}
	dirInfo, err := t.imageDir.Stat()
	if err != nil {
		return errors.Join(ErrNativeImage, err)
	}
	anchored, err := t.imageRoot.Lstat(t.stagedName)
	if err != nil {
		return errors.Join(ErrNativeImage, redact(err))
	}
	named, err := os.Lstat(path)
	if err != nil {
		return errors.Join(ErrNativeImage, redact(err))
	}
	entry, err := t.parent.Lstat(t.imageName)
	if err != nil {
		return errors.Join(ErrNativeImage, err)
	}
	if !anchored.Mode().IsRegular() || !os.SameFile(anchored, stagedInfo) || !named.Mode().IsRegular() || !os.SameFile(named, stagedInfo) {
		return fmt.Errorf("%w: staged entry replaced", ErrNativeImage)
	}
	if !entry.IsDir() || !os.SameFile(entry, dirInfo) || dirInfo.Mode().Perm()&0o222 != 0 {
		return fmt.Errorf("%w: staging directory replaced or writable", ErrNativeImage)
	}
	return nil
}

func lifetime(role NativeRole) time.Duration {
	switch role {
	case NativeWorker:
		return nativeWorkerLife
	case NativeVersion, NativeVersionHang, NativeScriptedVersion, NativeInstaller:
		return nativeLongLife
	default:
		return nativeShortLife
	}
}

// watchContext runs expire once ctx is done. The returned release must be called when the guarded operation ends;
// after it returns, expire is neither running nor will it run, so it cannot change a later operation's deadline.
func watchContext(ctx context.Context, expire func()) (release func()) {
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		expire()
	})
	return func() {
		if !stop() {
			<-done
		}
	}
}

// Accept authenticates one pending role without admitting it; calls to Accept and Close on the same trial are serialized.
//
// On an open trial the role's capability is consumed when a connection is accepted, before authentication, and a
// failed authentication or binding never restores it. A later call for that role returns ErrNativeCapabilityConsumed
// before any listener I/O. A role that was never authorized, a closed trial and an accept that acquired no
// connection (a timeout or cancellation) are other protocol failures; the last leaves the capability pending. The
// returned peer is not admitted: the consumer binds NativePeer.PID to the launch it intended and then calls Admit or
// AdmitDetached, or Close. The peer is registered with the trial before authentication, so Close never misses it.
func (t *NativeTrial) Accept(ctx context.Context, role NativeRole) (*NativePeer, error) {
	t.op.Lock()
	defer t.op.Unlock()
	t.mu.Lock()
	capability, pending := t.pending[role]
	consumed, closed := t.consumed[role], t.closed
	t.mu.Unlock()
	switch {
	case closed:
		return nil, fmt.Errorf("%w: trial closed", ErrNativeProtocol)
	case consumed:
		return nil, ErrNativeCapabilityConsumed
	case !pending:
		return nil, fmt.Errorf("%w: role %q was never authorized", ErrNativeProtocol, rune(role))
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
	peer := &NativePeer{trial: t, conn: conn, role: role, end: accepted.Add(lifetime(role) + nativeLifeMargin)}
	t.mu.Lock()
	delete(t.pending, role)
	t.consumed[role] = true
	t.peers = append(t.peers, peer)
	t.mu.Unlock()
	if err := peer.authenticate(ctx, capability, accepted.Add(nativeHandshake)); err != nil {
		return nil, errors.Join(err, peer.Close())
	}
	return peer, nil
}

func (p *NativePeer) authenticate(ctx context.Context, capability [nativeSecretLen]byte, deadline time.Time) error {
	return p.authenticatePrefixed(ctx, nil, capability, deadline)
}

// authenticatePrefixed is the one AUTH comparison of every role: the CHALLENGE carries prefix before the fresh
// nonce (a ticket index in a worker or scripted trial, nothing for the other roles), and the AUTH must return that
// nonce, the capability, the kernel's process ID of the peer and the linked job tag. The scripted role's AUTH also
// carries the device and inode of the image it executes, which must be the trial's retained staged file.
func (p *NativePeer) authenticatePrefixed(ctx context.Context, prefix []byte, capability [nativeSecretLen]byte, deadline time.Time) error {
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
	if err := p.send(ctx, deadline, nativeOpChallenge, slices.Concat(prefix, challenge[:])); err != nil {
		return err
	}
	length := 3*nativeSecretLen + 4
	if p.role == NativeScriptedVersion {
		length += nativeImageIDLen
	}
	auth, err := p.receive(ctx, deadline, nativeOpAuth, length)
	if err != nil {
		return err
	}
	claimed := binary.BigEndian.Uint32(auth[2*nativeSecretLen:])
	image := auth[3*nativeSecretLen+4:]
	switch {
	case subtle.ConstantTimeCompare(auth[:nativeSecretLen], challenge[:]) != 1:
		return fmt.Errorf("%w: challenge mismatch", ErrNativeProtocol)
	case subtle.ConstantTimeCompare(auth[nativeSecretLen:2*nativeSecretLen], capability[:]) != 1:
		return fmt.Errorf("%w: capability mismatch", ErrNativeProtocol)
	case int64(claimed) != int64(pid):
		return fmt.Errorf("%w: reported process differs from the kernel peer", ErrNativeProtocol)
	case !bytes.Equal(auth[2*nativeSecretLen+4:3*nativeSecretLen+4], p.trial.id.tag[:]):
		return fmt.Errorf("%w: job tag differs from the linked tag", ErrNativeProtocol)
	case p.role == NativeScriptedVersion && (binary.BigEndian.Uint64(image) != p.trial.stagedID.dev || binary.BigEndian.Uint64(image[8:]) != p.trial.stagedID.ino):
		return fmt.Errorf("%w: executed image is not the staged image", ErrNativeProtocol)
	}
	p.pid = pid
	p.state = nativeAuthenticated
	return nil
}

// Close serializes with Accept, closes trial descriptors and removes only verified trial-owned entries; it never signals or waits.
//
// An entry whose identity is not the one the trial recorded, including a socket or staged file put in place of the
// trial's own, is left where it is and reported.
func (t *NativeTrial) Close() error {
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
			info, err := t.sockRoot.Lstat("s")
			switch {
			case err == nil && os.SameFile(info, t.sockEntry):
				errs = append(errs, redact(t.sockRoot.Remove("s")))
			case err == nil:
				errs = append(errs, fmt.Errorf("%w: socket entry replaced; left in place", ErrNativeImage))
			case !errors.Is(err, fs.ErrNotExist):
				errs = append(errs, redact(err))
			}
		}
		errs = append(errs, t.sockRoot.Close())
		if named, err := os.Lstat(t.sockPath); err != nil {
			errs = append(errs, redact(err))
		} else if !os.SameFile(named, t.sockDir) {
			errs = append(errs, fmt.Errorf("%w: socket directory replaced", ErrNativeImage))
		} else {
			errs = append(errs, redact(os.Remove(t.sockPath)))
		}
	}
	if t.imageDir != nil {
		errs = append(errs, t.imageDir.Chmod(0o700))
	}
	if t.ticketsFile != nil {
		if info, err := t.imageRoot.Lstat(nativeTicketsName); err == nil {
			if held, err := t.ticketsFile.Stat(); err == nil && os.SameFile(info, held) {
				errs = append(errs, redact(t.imageRoot.Remove(nativeTicketsName)))
			} else {
				errs = append(errs, redact(err), fmt.Errorf("%w: tickets entry replaced; left in place", ErrNativeImage))
			}
		} else if !errors.Is(err, fs.ErrNotExist) {
			errs = append(errs, redact(err))
		}
		errs = append(errs, redact(t.ticketsFile.Close()))
	}
	if t.staged != nil {
		if info, err := t.imageRoot.Lstat(t.stagedName); err == nil {
			if held, err := t.staged.Stat(); err == nil && os.SameFile(info, held) {
				errs = append(errs, redact(t.imageRoot.Remove(t.stagedName)))
			} else {
				errs = append(errs, redact(err), fmt.Errorf("%w: staged entry replaced; left in place", ErrNativeImage))
			}
		} else if !errors.Is(err, fs.ErrNotExist) {
			errs = append(errs, redact(err))
		}
		errs = append(errs, redact(t.staged.Close()))
	}
	if t.imageRoot != nil {
		errs = append(errs, t.imageRoot.Close())
	}
	if t.imageDir != nil {
		if info, err := t.parent.Lstat(t.imageName); err != nil {
			errs = append(errs, err)
		} else if held, err := t.imageDir.Stat(); err != nil || !os.SameFile(info, held) {
			errs = append(errs, err, fmt.Errorf("%w: staging directory replaced; left in place", ErrNativeImage))
		} else {
			errs = append(errs, t.parent.Remove(t.imageName))
		}
		errs = append(errs, t.imageDir.Close())
	}
	if t.parent != nil {
		errs = append(errs, t.parent.Close())
	}
	return errors.Join(errs...)
}

type nativeState int

const (
	nativeAuthenticated nativeState = iota + 1
	nativeAdmitted
	nativeReported
	nativeReady
	nativeSpawned
	nativeJoined
	nativeAnnounced
	nativePrinted
	nativeFinished
	nativeFailed
	nativeReleased // A scripted exit script was released; its PRINTED is due.
	nativeHeld     // A scripted hold was released; nothing more is read or sent.
)

// NativePeer is one authenticated fixture connection. Its methods are the protocol's typed transitions; an operation
// that is not valid for its role and state is refused without touching the connection. Any failed transition
// closes the connection.
type NativePeer struct {
	trial  *NativeTrial
	conn   *net.UnixConn
	role   NativeRole
	pid    int
	end    time.Time
	closed atomic.Bool // Set by Close without the transition lock, so closing never waits for a transition.
	mu     sync.Mutex
	state  nativeState
	worker *nativeWorkerState // Set by AdmitWorker; guarded by mu like state.
	hold   bool               // Set by AdmitScripted for a hold script; guarded by mu like state.
}

// NativeReport is the detached role's observation of its own process.
type NativeReport struct {
	PID, SID, PGID  uint32
	CwdDev, CwdIno  uint64
	Argc            uint32
	Argv0Matches    bool
	ArgvTailMatches bool
	EnvTotal        uint32
	EnvMatched      uint32
	EnvMissing      uint32
	EnvUnexpected   uint32
	StdinNull       bool
	StdinReadable   bool
	StdinEOF        bool
	Descriptors     []NativeDescriptor
}

// NativeDescriptor is one open descriptor slot the detached role inherited, in ascending descriptor order.
type NativeDescriptor struct {
	FD     uint32
	Mode   uint32 // POSIX file type and permission bits.
	Dev    uint64
	Ino    uint64
	Rdev   uint64
	Access uint8 // 0 read only, 1 write only, 2 read and write.
	Append bool
}

// NativeReady is the grandchild's READY payload.
type NativeReady struct {
	PID, SID, PGID uint32
}

// NativeJoin is the stand-in's account of its grandchild's consumed wait status.
type NativeJoin struct {
	PID      uint32
	ExitCode uint8 // Only a normal exit with status zero is reported as 0.
}

// PID returns the kernel's process ID of the authenticated peer.
func (p *NativePeer) PID() int { return p.pid }

// Role returns the role the peer authenticated as.
func (p *NativePeer) Role() NativeRole { return p.role }

// Close closes the connection, interrupting a transition in progress, and refuses every later transition. It never
// signals or waits for the fixture.
func (p *NativePeer) Close() error {
	p.closed.Store(true)
	if err := p.conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		return redact(err)
	}
	return nil
}

func (p *NativePeer) fail(err error) error {
	p.state = nativeFailed
	if closeErr := p.conn.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
		return errors.Join(err, closeErr)
	}
	return err
}

// transition runs one step under the peer lock when the peer is in one of the allowed states.
func (p *NativePeer) transition(valid bool, allowed []nativeState, step func() error) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	inState := false
	for _, s := range allowed {
		inState = inState || p.state == s
	}
	if p.closed.Load() {
		return fmt.Errorf("%w: peer closed", ErrNativeProtocol)
	}
	if !valid || !inState {
		return fmt.Errorf("%w: operation not valid for role %q in its current state", ErrNativeProtocol, rune(p.role))
	}
	if err := step(); err != nil {
		return p.fail(err)
	}
	return nil
}

func (p *NativePeer) deadline(ctx context.Context, limit time.Time) time.Time {
	if d, ok := ctx.Deadline(); ok && d.Before(limit) {
		return d
	}
	return limit
}

func (p *NativePeer) send(ctx context.Context, deadline time.Time, op byte, payload []byte) error {
	frame := make([]byte, nativeFrameHeader+len(payload))
	copy(frame, "MGWF")
	frame[4], frame[5], frame[6] = 1, byte(p.role), op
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

// receive reads one frame and requires the given opcode and exact payload length.
func (p *NativePeer) receive(ctx context.Context, deadline time.Time, op byte, length int) ([]byte, error) {
	if err := p.conn.SetReadDeadline(p.deadline(ctx, deadline)); err != nil {
		return nil, redact(err)
	}
	defer watchContext(ctx, func() { _ = p.conn.SetReadDeadline(time.Unix(1, 0)) })()
	var header [nativeFrameHeader]byte
	if _, err := io.ReadFull(p.conn, header[:]); err != nil {
		return nil, fmt.Errorf("%w: receive: %w", ErrNativeProtocol, redact(err))
	}
	size := int(binary.BigEndian.Uint16(header[8:]))
	if string(header[:4]) != "MGWF" || header[4] != 1 || header[5] != byte(p.role) || header[7] != 0 || size > nativeMaxPayload {
		return nil, fmt.Errorf("%w: malformed frame header", ErrNativeProtocol)
	}
	if header[6] != op || (length >= 0 && size != length) {
		// The received opcode is not quoted: errors carry counts and classes, never a byte the peer chose.
		return nil, fmt.Errorf("%w: unexpected opcode or a payload of %d bytes, want opcode %d", ErrNativeProtocol, size, op)
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(p.conn, payload); err != nil {
		return nil, fmt.Errorf("%w: receive: %w", ErrNativeProtocol, redact(err))
	}
	return payload, nil
}

func (p *NativePeer) bind(bound int) error {
	if bound != p.pid {
		return ErrNativeUnbound
	}
	if p.role == NativeGrandchild {
		p.trial.mu.Lock()
		spawned := p.trial.spawned
		p.trial.mu.Unlock()
		if spawned != p.pid {
			return ErrNativeUnbound
		}
	}
	return nil
}

// Admit admits a non-detached peer after the consumer bound it to the launch it intended. bound is the process ID
// the consumer owns: its still-owned child, or for the grandchild the PID the stand-in reported by Spawn. A peer
// whose kernel process ID differs is refused and closed, and its capability stays consumed. A worker peer is
// admitted only by AdmitWorker and a scripted peer only by AdmitScripted.
func (p *NativePeer) Admit(bound int) error {
	return p.transition(p.role != NativeDetached && p.role != NativeWorker && p.role != NativeScriptedVersion, []nativeState{nativeAuthenticated}, func() error {
		if err := p.bind(bound); err != nil {
			return err
		}
		if err := p.send(context.Background(), p.end, nativeOpAdmit, nil); err != nil {
			return err
		}
		p.state = nativeAdmitted
		return nil
	})
}

// AdmitDetached admits a detached peer bound like Admit. With writeMarkers it authorizes the marker writes to
// inherited descriptors that match the regular log with device logDev and inode logIno; without it both must be
// zero.
func (p *NativePeer) AdmitDetached(bound int, writeMarkers bool, logDev, logIno uint64) error {
	return p.transition(p.role == NativeDetached, []nativeState{nativeAuthenticated}, func() error {
		if !writeMarkers && (logDev != 0 || logIno != 0) {
			return fmt.Errorf("%w: a log identity without markers", ErrNativeProtocol)
		}
		if err := p.bind(bound); err != nil {
			return err
		}
		payload := make([]byte, 17)
		if writeMarkers {
			payload[0] = 1
		}
		binary.BigEndian.PutUint64(payload[1:], logDev)
		binary.BigEndian.PutUint64(payload[9:], logIno)
		if err := p.send(context.Background(), p.end, nativeOpAdmit, payload); err != nil {
			return err
		}
		p.state = nativeAdmitted
		return nil
	})
}

func nativeBool(b byte) (bool, error) {
	switch b {
	case 0:
		return false, nil
	case 1:
		return true, nil
	default:
		return false, fmt.Errorf("%w: boolean byte %d", ErrNativeProtocol, b)
	}
}

// ReadReport receives the detached role's REPORT.
func (p *NativePeer) ReadReport(ctx context.Context) (NativeReport, error) {
	var report NativeReport
	err := p.transition(p.role == NativeDetached, []nativeState{nativeAdmitted}, func() error {
		payload, err := p.receive(ctx, p.end, nativeOpReport, -1)
		if err != nil {
			return err
		}
		report, err = decodeNativeReport(payload)
		if err != nil {
			return err
		}
		if int64(report.PID) != int64(p.pid) {
			return fmt.Errorf("%w: report names another process", ErrNativeProtocol)
		}
		p.state = nativeReported
		return nil
	})
	return report, err
}

func decodeNativeReport(b []byte) (NativeReport, error) {
	var r NativeReport
	if len(b) < nativeReportFixed {
		return r, fmt.Errorf("%w: short report", ErrNativeProtocol)
	}
	be := binary.BigEndian
	r.PID, r.SID, r.PGID = be.Uint32(b), be.Uint32(b[4:]), be.Uint32(b[8:])
	r.CwdDev, r.CwdIno = be.Uint64(b[12:]), be.Uint64(b[20:])
	r.Argc = be.Uint32(b[28:])
	r.EnvTotal, r.EnvMatched, r.EnvMissing, r.EnvUnexpected = be.Uint32(b[34:]), be.Uint32(b[38:]), be.Uint32(b[42:]), be.Uint32(b[46:])
	flags := make([]bool, 5)
	for i, at := range []int{32, 33, 50, 51, 52} {
		v, err := nativeBool(b[at])
		if err != nil {
			return r, err
		}
		flags[i] = v
	}
	r.Argv0Matches, r.ArgvTailMatches, r.StdinNull, r.StdinReadable, r.StdinEOF = flags[0], flags[1], flags[2], flags[3], flags[4]
	count := be.Uint32(b[53:])
	if uint64(len(b)) != nativeReportFixed+uint64(count)*nativeReportRecord {
		return r, fmt.Errorf("%w: report length does not match its descriptor count", ErrNativeProtocol)
	}
	r.Descriptors = make([]NativeDescriptor, 0, count)
	for rec := b[nativeReportFixed:]; len(rec) > 0; rec = rec[nativeReportRecord:] {
		d := NativeDescriptor{FD: be.Uint32(rec), Mode: be.Uint32(rec[4:]), Dev: be.Uint64(rec[8:]), Ino: be.Uint64(rec[16:]), Rdev: be.Uint64(rec[24:]), Access: rec[32]}
		appendMode, err := nativeBool(rec[33])
		if err != nil {
			return r, err
		}
		d.Append = appendMode
		if d.Access > 2 || (len(r.Descriptors) > 0 && d.FD <= r.Descriptors[len(r.Descriptors)-1].FD) {
			return r, fmt.Errorf("%w: malformed descriptor record", ErrNativeProtocol)
		}
		r.Descriptors = append(r.Descriptors, d)
	}
	return r, nil
}

// ReadReady receives READY: from the detached role after its report, from an admitted stand-in, or from an admitted
// grandchild, whose READY carries its process, session and process group IDs.
func (p *NativePeer) ReadReady(ctx context.Context) (NativeReady, error) {
	var ready NativeReady
	allowed := []nativeState{nativeAdmitted}
	if p.role == NativeDetached {
		allowed = []nativeState{nativeReported}
	}
	valid := p.role == NativeDetached || p.role == NativeStandIn || p.role == NativeGrandchild
	err := p.transition(valid, allowed, func() error {
		length := 0
		if p.role == NativeGrandchild {
			length = 12
		}
		payload, err := p.receive(ctx, p.end, nativeOpReady, length)
		if err != nil {
			return err
		}
		if p.role == NativeGrandchild {
			ready = NativeReady{PID: binary.BigEndian.Uint32(payload), SID: binary.BigEndian.Uint32(payload[4:]), PGID: binary.BigEndian.Uint32(payload[8:])}
			if int64(ready.PID) != int64(p.pid) {
				return fmt.Errorf("%w: grandchild reported another process", ErrNativeProtocol)
			}
		}
		p.state = nativeReady
		return nil
	})
	return ready, err
}

// Release sends RELEASE and receives DONE: to a ready detached role, stand-in or grandchild, or to a stand-in that
// reported its joined grandchild. A stand-in that created a grandchild is released only after Join.
func (p *NativePeer) Release(ctx context.Context) error {
	allowed := []nativeState{nativeReady}
	if p.role == NativeStandIn {
		allowed = []nativeState{nativeReady, nativeJoined}
	}
	valid := p.role == NativeDetached || p.role == NativeStandIn || p.role == NativeGrandchild
	return p.transition(valid, allowed, func() error {
		if err := p.send(ctx, p.end, nativeOpRelease, nil); err != nil {
			return err
		}
		if _, err := p.receive(ctx, p.end, nativeOpDone, 0); err != nil {
			return err
		}
		p.state = nativeFinished
		return nil
	})
}

// Spawn asks a ready stand-in prepared with a grandchild to fork it once and returns the PID it reports.
func (p *NativePeer) Spawn(ctx context.Context) (int, error) {
	var pid int
	err := p.transition(p.role == NativeStandIn && p.trial.grandchild, []nativeState{nativeReady}, func() error {
		if err := p.send(ctx, p.end, nativeOpSpawn, nil); err != nil {
			return err
		}
		payload, err := p.receive(ctx, p.end, nativeOpSpawned, 4)
		if err != nil {
			return err
		}
		pid = int(binary.BigEndian.Uint32(payload))
		if pid <= 1 || pid == p.pid {
			return fmt.Errorf("%w: implausible grandchild process ID", ErrNativeProtocol)
		}
		p.trial.mu.Lock()
		p.trial.spawned = pid
		p.trial.mu.Unlock()
		p.state = nativeSpawned
		return nil
	})
	return pid, err
}

// Join asks the stand-in to consume its released grandchild's wait status and returns its account. Only an exit
// code of zero for the spawned PID lets the stand-in be released.
func (p *NativePeer) Join(ctx context.Context) (NativeJoin, error) {
	var joined NativeJoin
	err := p.transition(p.role == NativeStandIn, []nativeState{nativeSpawned}, func() error {
		if err := p.send(ctx, p.end, nativeOpJoin, nil); err != nil {
			return err
		}
		payload, err := p.receive(ctx, p.end, nativeOpJoined, 5)
		if err != nil {
			return err
		}
		joined = NativeJoin{PID: binary.BigEndian.Uint32(payload), ExitCode: payload[4]}
		p.trial.mu.Lock()
		spawned := p.trial.spawned
		p.trial.mu.Unlock()
		if int64(joined.PID) != int64(spawned) || joined.ExitCode != 0 {
			return fmt.Errorf("%w: grandchild %d joined with exit code %d", ErrNativeProtocol, joined.PID, joined.ExitCode)
		}
		p.state = nativeJoined
		return nil
	})
	return joined, err
}

// ReadAnnounce receives ANNOUNCE from an admitted version or hang role.
func (p *NativePeer) ReadAnnounce(ctx context.Context) error {
	return p.transition(p.role == NativeVersion || p.role == NativeVersionHang, []nativeState{nativeAdmitted}, func() error {
		if _, err := p.receive(ctx, p.end, nativeOpAnnounce, 0); err != nil {
			return err
		}
		p.state = nativeAnnounced
		return nil
	})
}

// RequestVersion sends RELEASE to an announced version role and receives PRINTED, which the fixture sends only after
// its version line was written in full. The caller records PRINTED before it calls Acknowledge.
func (p *NativePeer) RequestVersion(ctx context.Context) error {
	return p.transition(p.role == NativeVersion, []nativeState{nativeAnnounced}, func() error {
		if err := p.send(ctx, p.end, nativeOpRelease, nil); err != nil {
			return err
		}
		if _, err := p.receive(ctx, p.end, nativeOpPrinted, 0); err != nil {
			return err
		}
		p.state = nativePrinted
		return nil
	})
}

// Acknowledge sends RECEIVED to a version role, or to a scripted exit script, that reported PRINTED; only then may
// the fixture exit. A scripted hold never reports PRINTED and is never acknowledged.
func (p *NativePeer) Acknowledge(ctx context.Context) error {
	return p.transition(p.role == NativeVersion || p.role == NativeScriptedVersion, []nativeState{nativePrinted}, func() error {
		if err := p.send(ctx, p.end, nativeOpReceived, nil); err != nil {
			return err
		}
		p.state = nativeFinished
		return nil
	})
}
