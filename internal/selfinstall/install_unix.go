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

//go:build unix

package selfinstall

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"time"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
)

const (
	// versionDeadline bounds a version child from its start to its reaping.
	versionDeadline = 5 * time.Second
	// versionLimit is the largest accepted version answer in bytes, its line end included.
	versionLimit = 4096
	// lockPoll is the pause between two nonblocking attempts to take the install lock.
	lockPoll = 20 * time.Millisecond
	// copyChunk is the largest piece of the source copied between two context checks.
	copyChunk = 1 << 20
	// sweepBatch is the number of directory entries the sweep reads at a time.
	sweepBatch = 256
)

// errUnverified is the refusal of an image whose version answer is not accepted, or that could not be run.
var errUnverified = errors.New("could not verify model-gateway version")

// errSubstituted reports an entry that no longer names what the transaction opened and verified.
var errSubstituted = errors.New("an installation entry changed while the installation ran")

// identity is the device and inode of an opened file or of a directory entry.
type identity struct{ dev, ino uint64 }

// identityOf converts the device number, which is narrower than uint64 on Darwin.
func identityOf(st *unix.Stat_t) identity { return identity{dev: uint64(st.Dev), ino: st.Ino} }

// fileType is the type bits of a mode, whose width differs between platforms.
func fileType(st *unix.Stat_t) uint32 { return uint32(st.Mode) & unix.S_IFMT }

// permBits is the permission, set-id and sticky bits of a mode.
func permBits(st *unix.Stat_t) uint32 { return uint32(st.Mode) & 0o7777 }

// image is an opened regular file: the source, the prior stable image or the staged copy.
type image struct {
	file *os.File
	id   identity
	size int64
}

// retryEINTR repeats call while it is interrupted by a signal.
func retryEINTR(call func() (int, error)) (int, error) {
	for {
		n, err := call()
		if !errors.Is(err, unix.EINTR) {
			return n, err
		}
	}
}

// fstatFile describes the opened file f.
func fstatFile(f *os.File) (unix.Stat_t, error) {
	var st unix.Stat_t
	_, err := retryEINTR(func() (int, error) { return 0, unix.Fstat(int(f.Fd()), &st) })
	if err != nil {
		return st, &os.PathError{Op: "fstat", Path: f.Name(), Err: err}
	}
	return st, nil
}

// entryIdentity describes the entry name of dir without following a symbolic link.
func entryIdentity(dir *os.File, name string) (identity, error) {
	var st unix.Stat_t
	_, err := retryEINTR(func() (int, error) {
		return 0, unix.Fstatat(int(dir.Fd()), name, &st, unix.AT_SYMLINK_NOFOLLOW)
	})
	if err != nil {
		return identity{}, &os.PathError{Op: "lstat", Path: filepath.Join(dir.Name(), name), Err: err}
	}
	return identityOf(&st), nil
}

// expectEntry requires the entry name of dir to be the inode want.
func expectEntry(dir *os.File, name string, want identity) error {
	id, err := entryIdentity(dir, name)
	if err != nil {
		return errors.Join(errSubstituted, err)
	}
	if id != want {
		return fmt.Errorf("%w: %s", errSubstituted, filepath.Join(dir.Name(), name))
	}
	return nil
}

// checkOwned refuses an entry that the effective user does not own or that its group or others may write.
func checkOwned(st *unix.Stat_t, path, kind string, want uint32) error {
	if fileType(st) != want {
		return fmt.Errorf("install: %s %s is not a %s", kind, path, typeName(want))
	}
	if st.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("install: %s %s is not owned by the current user", kind, path)
	}
	if st.Mode&0o022 != 0 {
		return fmt.Errorf("install: %s %s is writable by its group or others", kind, path)
	}
	return nil
}

func typeName(fileType uint32) string {
	if fileType == unix.S_IFDIR {
		return "directory"
	}
	return "regular file"
}

// openImage opens the regular file name relative to dir (unix.AT_FDCWD for an absolute name) without following a
// final symbolic link and without waiting for a FIFO peer, and checks the opened file before anything reads or runs
// it.
func openImage(dir int, name, path, kind string) (*image, error) {
	fd, err := retryEINTR(func() (int, error) {
		return unix.Openat(dir, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	})
	if err != nil {
		return nil, &os.PathError{Op: "open " + kind, Path: path, Err: err}
	}
	// Reads of a regular file never wait; the flag only kept the open from waiting, and it is cleared before the
	// descriptor becomes a file so that no poller takes it.
	if err := unix.SetNonblock(fd, false); err != nil {
		return nil, errors.Join(&os.PathError{Op: "fcntl", Path: path, Err: err}, unix.Close(fd))
	}
	file := os.NewFile(uintptr(fd), path)
	st, err := fstatFile(file)
	if err == nil {
		err = checkOwned(&st, path, kind, unix.S_IFREG)
	}
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return &image{file: file, id: identityOf(&st), size: st.Size}, nil
}

// openInstallDirs opens the bin directory under the resolved gateway home, one component at a time below the home
// that contains gatewayHome. Each install directory beneath the home (the Claude directory, the gateway home and
// bin) is checked through its opened descriptor before anything is created inside it; a missing one is created by
// mkdirat with mode 0700 and must have exactly 0700 rwx permission bits after the creation mask.
func openInstallDirs(gatewayHome string) (*os.File, error) {
	claude := filepath.Dir(gatewayHome)
	home := filepath.Dir(claude)
	fd, err := retryEINTR(func() (int, error) {
		return unix.Open(home, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	})
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: home, Err: err}
	}
	dir := os.NewFile(uintptr(fd), home)
	for _, name := range []string{filepath.Base(claude), filepath.Base(gatewayHome), binDirName} {
		next, err := openInstallDir(dir, name)
		if closeErr := dir.Close(); err == nil && closeErr != nil {
			err = errors.Join(closeErr, next.Close())
		}
		if err != nil {
			return nil, err
		}
		dir = next
	}
	return dir, nil
}

// openInstallDir opens or creates the directory name inside parent and checks it. A directory that exists at the
// first lookup may be reached through a symbolic link, as the landed directory walker permits; once the name was
// missing, only a real directory is accepted there, whichever caller created it.
func openInstallDir(parent *os.File, name string, strict ...bool) (*os.File, error) {
	path := filepath.Join(parent.Name(), name)
	open := func(flags int) (int, error) {
		return retryEINTR(func() (int, error) {
			return unix.Openat(int(parent.Fd()), name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|flags, 0)
		})
	}
	created := false
	flags := 0
	if len(strict) != 0 && strict[0] {
		flags = unix.O_NOFOLLOW
	}
	fd, err := open(flags)
	if errors.Is(err, unix.ENOENT) {
		_, err = retryEINTR(func() (int, error) { return 0, unix.Mkdirat(int(parent.Fd()), name, 0o700) })
		created = err == nil
		if err == nil || errors.Is(err, unix.EEXIST) {
			fd, err = open(unix.O_NOFOLLOW)
		}
	}
	if err != nil {
		return nil, &os.PathError{Op: "open directory", Path: path, Err: err}
	}
	dir := os.NewFile(uintptr(fd), path)
	st, err := fstatFile(dir)
	if err == nil {
		err = checkOwned(&st, path, "install directory", unix.S_IFDIR)
	}
	if err != nil {
		return nil, errors.Join(err, dir.Close())
	}
	// No directory is chmodded, because the opened directory need not be the one mkdirat made. When this call's
	// mkdirat succeeded, the creation mask must have left exactly rwx for the owner alone; anything narrower fails
	// here, before anything is created inside it. A set-group-ID bit inherited from the parent is not a permission
	// and is allowed. A directory that existed, or that another caller created first, keeps its mode.
	if bits := permBits(&st) & 0o777; created && bits != 0o700 {
		return nil, errors.Join(fmt.Errorf("install: new install directory %s has mode %#o; want 0700", path, bits), dir.Close())
	}
	return dir, nil
}

// acquireLock opens the permanent install lock of bin on a fresh descriptor and takes an exclusive flock on it,
// retrying a nonblocking attempt until it succeeds or ctx ends. A lock this call creates is made 0600; an existing
// lock must already be exactly 0600. The lock name is never unlinked. It returns the held lock and its inode.
func acquireLock(ctx context.Context, bin *os.File, checks ...func() error) (*os.File, identity, error) {
	check := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(checks) != 0 {
			return checks[0]()
		}
		return nil
	}
	path := filepath.Join(bin.Name(), lockName)
	flags := unix.O_RDWR | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_CLOEXEC
	var fd int
	var err error
	created := false
	for range 8 {
		if err := check(); err != nil {
			return nil, identity{}, err
		}
		fd, err = retryEINTR(func() (int, error) {
			return unix.Openat(int(bin.Fd()), lockName, flags|unix.O_CREAT|unix.O_EXCL, 0o600)
		})
		if err == nil {
			created = true
			break
		}
		if !errors.Is(err, unix.EEXIST) {
			break
		}
		fd, err = retryEINTR(func() (int, error) { return unix.Openat(int(bin.Fd()), lockName, flags, 0) })
		// An entry removed between the two opens is created again.
		if !errors.Is(err, unix.ENOENT) {
			break
		}
	}
	if err != nil {
		return nil, identity{}, &os.PathError{Op: "open install lock", Path: path, Err: err}
	}
	if err := unix.SetNonblock(fd, false); err != nil {
		return nil, identity{}, errors.Join(&os.PathError{Op: "fcntl", Path: path, Err: err}, unix.Close(fd))
	}
	lock := os.NewFile(uintptr(fd), path)
	fail := func(err error) (*os.File, identity, error) { return nil, identity{}, errors.Join(err, lock.Close()) }
	st, err := fstatFile(lock)
	if err != nil {
		return fail(err)
	}
	if err := checkOwned(&st, path, "install lock", unix.S_IFREG); err != nil {
		return fail(err)
	}
	if bits := permBits(&st); bits != 0o600 {
		if !created || bits&^0o600 != 0 {
			return fail(fmt.Errorf("install: install lock %s has mode %#o; want 0600", path, bits))
		}
		// The creation mask removed bits from the lock this call created.
		if err := lock.Chmod(0o600); err != nil {
			return fail(err)
		}
	}
	for {
		if err := check(); err != nil {
			return fail(err)
		}
		_, err := retryEINTR(func() (int, error) { return 0, unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB) })
		if err == nil {
			break
		}
		if !errors.Is(err, unix.EWOULDBLOCK) {
			return fail(&os.PathError{Op: "lock", Path: path, Err: err})
		}
		timer := time.NewTimer(lockPoll)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fail(fmt.Errorf("install: wait for the install lock %s: %w", path, context.Cause(ctx)))
		case <-timer.C:
		}
	}
	// The kernel lock serializes only holders of one inode: the name must still be the locked file.
	id := identityOf(&st)
	if err := expectEntry(bin, lockName, id); err != nil {
		return fail(err)
	}
	return lock, id, nil
}

type versionTimeoutKey struct{}

type versionTimeoutFactory = func(context.Context, time.Duration) (context.Context, context.CancelFunc)

// withVersionTimeout sets the deadline factory for version children verified under ctx.
func withVersionTimeout(ctx context.Context, start func(context.Context, time.Duration) (context.Context, context.CancelFunc)) context.Context {
	return context.WithValue(ctx, versionTimeoutKey{}, start)
}

// runVersion executes the opened image through its inherited read-only descriptor 3 with the single argument
// version, exactly environ as given (nil is the empty environment), the null device as stdin and stderr, and a pipe
// as stdout, and returns the release it answers. Every failure is errUnverified, and so is a child whose deadline or
// ctx ended before it was reaped, whatever it wrote.
//
// One deadline of versionDeadline is taken before anything starts and is installed as the pipe's read deadline
// before any process or reader is started; if it cannot be installed, nothing is started. A cancellation of ctx moves
// that read deadline to the past at once. The calling goroutine is the only one that signals the child and the only
// one that reaps it. It watches the child's exit without reaping it, and attempts to kill the child through its
// process handle when the answer overflows versionLimit, when reading fails, when observing the exit fails, or when
// the deadline or ctx ends. It calls Wait once, after that attempt or after the observed exit, and never returns
// before that Wait. The supported runtime lets a process signal its own child. After a delivered kill the Wait
// returns when the kernel has ended the child. Where the signal is denied the verification fails and the Wait lasts
// until the child exits by itself: that wait has no bound, and the install lock is held for it. The start itself
// (os.StartProcess and the at most 50 retry sleeps of 1.275 s in all) is not interrupted by ctx. The PID stays the
// child's until that Wait as long as the process runs no wait-for-any-child reaper and does not ignore SIGCHLD. A
// reader goroutine only reads the pipe and its result is collected before this returns. The image stays open until
// then.
func runVersion(ctx context.Context, bin *os.File, entryName string, img *image, environ []string) (string, error) {
	target, err := prepareVersionTarget(bin, entryName, img)
	if err != nil {
		return "", errUnverified
	}
	env := slices.Clone(environ)
	if env == nil {
		env = []string{}
	}
	// The transaction binds the default factory unless its caller supplied one.
	start := ctx.Value(versionTimeoutKey{}).(versionTimeoutFactory)
	childCtx, cancel := start(ctx, versionDeadline)
	defer cancel()
	stdin, err := os.Open(os.DevNull)
	if err != nil {
		_ = target.cleanup()
		return "", errUnverified
	}
	defer func() { _ = stdin.Close() }()
	stderr, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		_ = target.cleanup()
		return "", errUnverified
	}
	defer func() { _ = stderr.Close() }()
	reader, writer, err := os.Pipe()
	if err != nil {
		_ = target.cleanup()
		return "", errUnverified
	}
	defer func() { _ = reader.Close() }()
	// The read deadline is the child's own deadline, installed before anything starts. A pipe that does not take
	// a deadline could leave the reader's join unbounded, so it ends the verification here.
	deadline, _ := childCtx.Deadline()
	if err := reader.SetReadDeadline(deadline); err != nil {
		_ = writer.Close()
		_ = target.cleanup()
		return "", errUnverified
	}
	// A cancellation of ctx moves the read deadline to the past at once, whatever the calling goroutine is doing.
	// The callback touches only the pipe's read end, never the process. This deferred cleanup is the one caller of
	// stopWake: when stopWake reports the callback will not run, nothing waits; otherwise the callback has started
	// and is joined. Deferred after the reader's close, it runs before it on every return path.
	woken := make(chan struct{})
	stopWake := context.AfterFunc(ctx, func() {
		defer close(woken)
		_ = reader.SetReadDeadline(time.Unix(1, 0))
	})
	defer func() {
		if !stopWake() {
			<-woken
		}
	}()
	attr := &os.ProcAttr{Env: env, Files: []*os.File{stdin, writer, stderr, img.file}}
	proc, resetFailed, err := target.start(childCtx, []string{stableName, "version"}, attr)
	// The parent's write end is closed on every path, before the read and whether or not a child started.
	closeErr := writer.Close()
	if resetFailed {
		if proc != nil {
			_ = proc.Kill()
			_, _ = proc.Wait()
		}
		_ = target.cleanup()
		return "", errUnverified
	}
	if err != nil {
		_ = target.cleanup()
		return "", errUnverified
	}

	type readResult struct {
		answer []byte
		err    error
	}
	readCh := make(chan readResult, 1)
	go func() {
		answer, err := io.ReadAll(io.LimitReader(reader, versionLimit+1))
		readCh <- readResult{answer, err}
	}()
	var read readResult
	haveRead, stopped, observeFailed := false, false, false
	// signalErr is the result of the one signal: nil when it was delivered. The signal can fail while the child
	// lives, for instance when a sandbox policy denies it; the verification then fails and the one Wait below still
	// reaps the child, however long that child takes to exit.
	var signalErr error
	// stop ends the loop with a kill through the process handle, strictly before the one Wait below.
	stop := func() {
		stopped = true
		signalErr = proc.Kill()
	}
	tick := time.NewTicker(5 * time.Millisecond)
	// Until the child has exited or is stopped, this loop watches its output, its exit and the deadline.
	for !stopped {
		select {
		case read = <-readCh:
			readCh, haveRead = nil, true
			if len(read.answer) > versionLimit || read.err != nil {
				stop()
				continue
			}
		case <-childCtx.Done():
			stop()
			continue
		case <-tick.C:
		}
		exited, err := childExited(proc.Pid)
		if err != nil {
			// The verification has failed; the child is still this goroutine's to stop.
			observeFailed = true
			stop()
			continue
		}
		if exited {
			break
		}
	}
	tick.Stop()
	// The one reap, after the last signal this function can send.
	state, waitErr := proc.Wait()
	cleanupErr := target.cleanup()
	if !haveRead {
		// The child is gone; its output is drained unless a descendant still holds the pipe, in which case the
		// installed read deadline ends the read, or the cancellation callback ends it earlier.
		read = <-readCh
	}
	// Expiry is a terminal outcome of its own: a child that outlived the deadline fails whatever it wrote.
	if childCtx.Err() != nil || stopped || observeFailed || signalErr != nil || waitErr != nil || !state.Success() || read.err != nil || len(read.answer) > versionLimit || closeErr != nil || cleanupErr != nil {
		return "", errUnverified
	}
	release, found := bytes.CutSuffix(read.answer, []byte("\n"))
	if !found || !isRelease(string(release)) {
		return "", errUnverified
	}
	return string(release), nil
}

// sameBytes reports whether two opened images hold equal bytes.
func sameBytes(a, b *image) (bool, error) {
	if a.size != b.size {
		return false, nil
	}
	bufA, bufB := make([]byte, 1<<16), make([]byte, 1<<16)
	for offset := int64(0); offset < a.size; {
		n := int(min(int64(len(bufA)), a.size-offset))
		if _, err := a.file.ReadAt(bufA[:n], offset); err != nil {
			return false, err
		}
		if _, err := b.file.ReadAt(bufB[:n], offset); err != nil {
			return false, err
		}
		if !bytes.Equal(bufA[:n], bufB[:n]) {
			return false, nil
		}
		offset += int64(n)
	}
	return true, nil
}

// transaction is one installation under the held lock.
type transaction struct {
	opts    Options
	anchor  *configanchor.Anchor
	binPath string
	bin     *os.File
	binID   identity
	source  *image
	lockID  identity
	prior   *image
	// stageName is the staging entry this transaction created; stageID is its inode, and pin is an open descriptor
	// of that inode whenever it is set, so that the inode cannot be freed and its number reused while the name is
	// compared with it.
	stageName string
	stageID   identity
	pin       *os.File
	stage     *image
	// backup is the backup name linked to the prior inode, once linked.
	backup     string
	transition func(point string) error
	syncFile   func(*os.File) error
}

// transact runs the installation transaction for a release version.
func transact(ctx context.Context, opts Options, transition func(point string) error, syncFile func(*os.File) error) (replaced bool, err error) {
	if opts.Executable == "" || !filepath.IsAbs(opts.Executable) {
		return false, fmt.Errorf("install: source executable %q is not an absolute path", opts.Executable)
	}
	gatewayHome, err := opts.Paths.GoGatewayHome()
	if err != nil {
		return false, err
	}
	if !filepath.IsAbs(gatewayHome) {
		return false, fmt.Errorf("install: gateway home %q is not an absolute path", gatewayHome)
	}
	// A publication admits the legacy evidence under the home lock before its callers run; this is the first
	// effect after them (the gateway directory may be created next), so the admitted evidence is checked again.
	// A standalone install carries no admission and only observes cancellation here.
	if err := CheckAdmittedEvidence(ctx); err != nil {
		return false, err
	}
	anchor := configanchor.From(ctx, gatewayHome)
	t := &transaction{opts: opts, anchor: anchor, binPath: filepath.Join(gatewayHome, binDirName), transition: transition, syncFile: syncFile}

	if t.source, err = openImage(unix.AT_FDCWD, opts.Executable, opts.Executable, "source executable"); err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, t.source.file.Close()) }()

	if anchor == nil {
		t.bin, err = openInstallDirs(gatewayHome)
	} else {
		if err := anchor.InitializeGoGateway(); err != nil {
			return false, err
		}
		for _, parent := range []*os.File{anchor.Config(), anchor.GoGateway()} {
			st, err := fstatFile(parent)
			if err != nil {
				return false, err
			}
			if err := checkOwned(&st, parent.Name(), "install directory", unix.S_IFDIR); err != nil {
				return false, err
			}
		}
		t.bin, err = openInstallDir(anchor.GoGateway(), binDirName, anchor.Linked())
	}
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, t.bin.Close()) }()
	binStat, err := fstatFile(t.bin)
	if err != nil {
		return false, err
	}
	t.binID = identityOf(&binStat)
	if err := t.checkParent(); err != nil {
		return false, err
	}

	lock, lockID, err := acquireLock(ctx, t.bin, t.checkParent)
	if err != nil {
		return false, err
	}
	t.lockID = lockID
	defer func() {
		_, unlockErr := retryEINTR(func() (int, error) { return 0, unix.Flock(int(lock.Fd()), unix.LOCK_UN) })
		err = errors.Join(err, unlockErr, lock.Close())
	}()
	if err := t.checkParent(); err != nil {
		return false, err
	}

	t.prior, err = openImage(int(t.bin.Fd()), stableName, filepath.Join(t.binPath, stableName), "installed executable")
	switch {
	case errors.Is(err, unix.ENOENT):
		t.prior, err = nil, nil
	case err != nil:
		return false, err
	default:
		defer func() { err = errors.Join(err, t.prior.file.Close()) }()
	}

	if start, _ := ctx.Value(versionTimeoutKey{}).(versionTimeoutFactory); start == nil {
		ctx = withVersionTimeout(ctx, context.WithTimeout)
	}
	if t.prior != nil {
		same := t.prior.id == t.source.id
		if !same {
			if same, err = sameBytes(t.source, t.prior); err != nil {
				return false, err
			}
		}
		if same {
			return false, t.keep(ctx)
		}
	}
	return t.replace(ctx)
}

// keep verifies the installed image, which is the source or holds its bytes, and leaves it as it is. It succeeds
// only if the image answers the claimed release and, after that, bin, the source and the stable entry still name
// what was opened.
func (t *transaction) keep(ctx context.Context) error {
	if err := t.checkParent(); err != nil {
		return err
	}
	release, err := runVersion(ctx, t.bin, stableName, t.prior, t.opts.Environ)
	if err := errors.Join(err, t.checkParent()); err != nil {
		return err
	}
	if release != t.opts.Version {
		return errUnverified
	}
	if err := t.checkParent(); err != nil {
		return err
	}
	if err := t.checkSource(); err != nil {
		return err
	}
	return expectEntry(t.bin, stableName, t.prior.id)
}

// replace stages, verifies and publishes a copy of the source, keeping a prior image under a backup name.
func (t *transaction) replace(ctx context.Context) (replaced bool, err error) {
	// Registered before staging, so that every failure after the staging entry exists removes it. Once published,
	// the entry is the stable executable and only the pinning descriptor is closed.
	published := false
	defer func() {
		if published {
			if t.pin != nil {
				err = errors.Join(err, t.pin.Close())
			}
			return
		}
		err = errors.Join(err, t.removeStage())
	}()
	if err := t.stageCopy(ctx); err != nil {
		return false, err
	}

	if err := t.checkParent(); err != nil {
		return false, err
	}
	release, err := runVersion(ctx, t.bin, t.stageName, t.stage, t.opts.Environ)
	if err := errors.Join(err, t.checkParent()); err != nil {
		return false, err
	}
	if release != t.opts.Version {
		return false, errUnverified
	}
	if t.prior != nil {
		priorRelease, err := runVersion(ctx, t.bin, stableName, t.prior, t.opts.Environ)
		if err := errors.Join(err, t.checkParent()); err != nil {
			return false, err
		}
		if err := t.linkBackup(ctx, priorRelease); err != nil {
			return false, err
		}
	}

	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := t.publish(ctx); err != nil {
		return false, err
	}
	published = true
	if err := errors.Join(t.transition("after-rename"), t.checkParent()); err != nil {
		return true, err
	}
	if err := errors.Join(t.syncFile(t.bin), t.checkParent()); err != nil {
		return true, fmt.Errorf("install: sync %s after publication: %w", t.binPath, err)
	}
	return true, nil
}

// publish renames the staging entry to the stable name. Right before the rename it checks that bin, the source, the
// lock, the staging entry, and for a replacement the stable entry and its backup still name what the transaction
// opened; an absent stable name is then published with a rename that never replaces an entry.
//
// The exclusion is cooperative: every writer of the gateway's bin directory takes the install lock, and a writer
// that does not is outside this contract. Against such a writer the checks and the rename that replaces a prior are
// separate calls, and only the publication over an absent name is a single conditional operation.
//
// The version children can outlast the admission a publication made under the home lock, so the admitted evidence
// is checked again before the live bindings and the rename.
func (t *transaction) publish(ctx context.Context) error {
	if err := CheckAdmittedEvidence(ctx); err != nil {
		return err
	}
	if err := t.checkLive(); err != nil {
		return err
	}
	from, to := filepath.Join(t.binPath, t.stageName), filepath.Join(t.binPath, stableName)
	var err error
	if t.prior == nil {
		_, err = retryEINTR(func() (int, error) { return 0, renameNoReplace(int(t.bin.Fd()), t.stageName, stableName) })
	} else {
		_, err = retryEINTR(func() (int, error) {
			return 0, unix.Renameat(int(t.bin.Fd()), t.stageName, int(t.bin.Fd()), stableName)
		})
	}
	if err != nil {
		return &os.LinkError{Op: "rename", Old: from, New: to, Err: err}
	}
	return nil
}

// stageCopy creates the staging entry in bin, copies exactly the recorded size of the opened source into it, makes
// it exactly 0755, syncs it, opens a read-only guard of it, closes the writable descriptor, and reopens it read-only
// as the image that is verified and published. From the moment its inode is known until cleanup or publication, an
// open descriptor pins it.
func (t *transaction) stageCopy(ctx context.Context) error {
	name := stagePrefix + rand.Text()
	path := filepath.Join(t.binPath, name)
	fd, err := retryEINTR(func() (int, error) {
		return unix.Openat(int(t.bin.Fd()), name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	})
	if err != nil {
		return &os.PathError{Op: "create", Path: path, Err: err}
	}
	writable := os.NewFile(uintptr(fd), path)
	st, err := fstatFile(writable)
	if err != nil {
		// The inode the name holds is unknown, so the entry is left in place rather than unlinked.
		return errors.Join(fmt.Errorf("install: staging entry %s is left in place", path), err, writable.Close())
	}
	// The writable descriptor pins the inode through the copy, the chmod and the sync.
	t.stageName, t.stageID, t.pin = name, identityOf(&st), writable
	if err := copyExact(ctx, writable, t.source, t.opts.Executable); err != nil {
		return err
	}
	if err := writable.Chmod(0o755); err != nil {
		return err
	}
	if err := t.syncFile(writable); err != nil {
		return fmt.Errorf("install: sync %s: %w", path, err)
	}
	// A read-only descriptor of the same inode, opened once the mode is 0755 and while the writable one is still
	// open, takes over the pin across the close of the writable descriptor.
	guard, err := openImage(int(t.bin.Fd()), name, path, "staged executable")
	if err == nil && guard.id != t.stageID {
		err = errors.Join(fmt.Errorf("%w: %s", errSubstituted, path), guard.file.Close())
	}
	if err != nil {
		return err
	}
	// The writable descriptor is closed before the image is executed or published.
	t.pin = guard.file
	if err := writable.Close(); err != nil {
		return err
	}
	staged, err := openImage(int(t.bin.Fd()), name, path, "staged executable")
	if err != nil {
		return err
	}
	if staged.id != t.stageID {
		return errors.Join(fmt.Errorf("%w: %s", errSubstituted, path), staged.file.Close())
	}
	t.pin, t.stage = staged.file, staged
	return guard.file.Close()
}

// copyExact writes exactly src.size bytes of the opened source to dst. A source that ends before that size, or that
// holds a byte at it, is refused; ctx is checked between chunks.
func copyExact(ctx context.Context, dst *os.File, src *image, path string) error {
	buf := make([]byte, min(copyChunk, max(src.size, 1)))
	for offset := int64(0); offset < src.size; {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := int(min(int64(len(buf)), src.size-offset))
		if m, err := src.file.ReadAt(buf[:n], offset); m < n {
			return fmt.Errorf("install: source %s ended at %d bytes of the recorded %d: %w", path, offset+int64(m), src.size, err)
		}
		if _, err := dst.Write(buf[:n]); err != nil {
			return err
		}
		offset += int64(n)
	}
	var probe [1]byte
	m, err := src.file.ReadAt(probe[:], src.size)
	if m != 0 {
		return fmt.Errorf("install: source %s grew beyond its recorded %d bytes while it was copied", path, src.size)
	}
	if !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// removeStage unlinks the staging entry only when it is proven to be the staged inode: the pin keeps that inode
// alive, so an entry with its device and inode is that file. An absent entry needs nothing; an entry that is
// another file is left; a lookup that fails otherwise is reported and nothing is unlinked. The pin is closed after
// the unlink. A writer that changes the entry between the lookup and the unlink without the install lock is outside
// the cooperative exclusion that publish describes.
func (t *transaction) removeStage() error {
	if t.pin == nil {
		return nil
	}
	defer func() { t.pin = nil }()
	id, err := entryIdentity(t.bin, t.stageName)
	switch {
	case errors.Is(err, unix.ENOENT):
		return t.pin.Close()
	case err != nil:
		return errors.Join(fmt.Errorf("install: staging entry %s is left in place", filepath.Join(t.binPath, t.stageName)), err, t.pin.Close())
	case id != t.stageID:
		return t.pin.Close()
	}
	_, err = retryEINTR(func() (int, error) { return 0, unix.Unlinkat(int(t.bin.Fd()), t.stageName, 0) })
	if err != nil {
		err = &os.PathError{Op: "unlink", Path: filepath.Join(t.binPath, t.stageName), Err: err}
	}
	return errors.Join(err, t.pin.Close())
}

// linkBackup hard-links the prior image under the first free positive backup counter of its release, never over an
// existing entry, and syncs bin. The barriers before the link and after its sync are reported to transition.
func (t *transaction) linkBackup(ctx context.Context, priorRelease string) error {
	if err := t.transition("before-link"); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for n := 1; ; n++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		// The admitted evidence is checked before the live bindings, which are then observed after any external
		// code that check runs, on every attempt to link.
		if err := CheckAdmittedEvidence(ctx); err != nil {
			return err
		}
		if err := t.checkLive(); err != nil {
			return err
		}
		name := backupName(priorRelease, n)
		_, err := retryEINTR(func() (int, error) {
			return 0, unix.Linkat(int(t.bin.Fd()), stableName, int(t.bin.Fd()), name, 0)
		})
		if err == nil {
			t.backup = name
			break
		}
		if !errors.Is(err, unix.EEXIST) {
			return &os.LinkError{Op: "link", Old: filepath.Join(t.binPath, stableName), New: filepath.Join(t.binPath, name), Err: err}
		}
		if n == math.MaxInt {
			return fmt.Errorf("install: every backup counter of release %s in %s is in use", priorRelease, t.binPath)
		}
	}
	// The backup is kept whatever it names; a link of another inode than the verified prior stops the replacement.
	if err := expectEntry(t.bin, t.backup, t.prior.id); err != nil {
		return err
	}
	if err := t.syncFile(t.bin); err != nil {
		return fmt.Errorf("install: sync %s after the backup link: %w", t.binPath, err)
	}
	return t.transition("after-link-sync")
}

// checkParent requires the bin path to name the held bin directory.
func (t *transaction) checkParent() error {
	var st unix.Stat_t
	var err error
	if t.anchor == nil {
		err = unix.Stat(t.binPath, &st)
	} else {
		if err := t.anchor.Check(); err != nil {
			return err
		}
		flags := 0
		if t.anchor.Linked() {
			flags = unix.AT_SYMLINK_NOFOLLOW
		}
		_, err = retryEINTR(func() (int, error) {
			return 0, unix.Fstatat(int(t.anchor.GoGateway().Fd()), binDirName, &st, flags)
		})
	}
	if err != nil {
		return errors.Join(errSubstituted, err)
	}
	if identityOf(&st) != t.binID || st.Nlink == 0 || fileType(&st) != unix.S_IFDIR {
		return fmt.Errorf("%w: %s", errSubstituted, t.binPath)
	}
	return checkOwned(&st, t.binPath, "install directory", unix.S_IFDIR)
}

// checkSource requires the source path to name the opened source.
func (t *transaction) checkSource() error {
	var st unix.Stat_t
	if err := unix.Lstat(t.opts.Executable, &st); err != nil {
		return errors.Join(errSubstituted, err)
	}
	if identityOf(&st) != t.source.id {
		return fmt.Errorf("%w: %s", errSubstituted, t.opts.Executable)
	}
	return nil
}

// checkLive compares the named entries with what the transaction opened: bin by its path, the source by its path,
// the lock, the staging entry, the stable entry or its absence, and the backup once it is linked.
func (t *transaction) checkLive() error {
	if err := t.checkParent(); err != nil {
		return err
	}
	if err := t.checkSource(); err != nil {
		return err
	}
	if err := expectEntry(t.bin, lockName, t.lockID); err != nil {
		return err
	}
	if err := expectEntry(t.bin, t.stageName, t.stageID); err != nil {
		return err
	}
	if t.prior == nil {
		_, err := entryIdentity(t.bin, stableName)
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		return fmt.Errorf("%w: %s appeared", errors.Join(errSubstituted, err), filepath.Join(t.binPath, stableName))
	}
	if err := expectEntry(t.bin, stableName, t.prior.id); err != nil {
		return err
	}
	if t.backup != "" {
		return expectEntry(t.bin, t.backup, t.prior.id)
	}
	return nil
}

// sweep lists the backup entries of the publication directory bin that are regular files, sorted bytewise. It reads
// the directory in batches, filters each batch as it is read, and checks ctx between batches and, after sorting,
// immediately before it reports success.
// It opens no entry and changes nothing.
func sweep(ctx context.Context, bin string) ([]string, error) {
	fd, err := retryEINTR(func() (int, error) {
		return unix.Open(bin, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	})
	if errors.Is(err, unix.ENOENT) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return []string{}, nil
	}
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: bin, Err: err}
	}
	if err := unix.SetNonblock(fd, false); err != nil {
		return nil, errors.Join(&os.PathError{Op: "fcntl", Path: bin, Err: err}, unix.Close(fd))
	}
	dir := os.NewFile(uintptr(fd), bin)
	defer func() { _ = dir.Close() }()
	found := []string{}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		names, readErr := dir.Readdirnames(sweepBatch)
		for _, name := range names {
			if !isBackupName(name) {
				continue
			}
			var st unix.Stat_t
			_, err := retryEINTR(func() (int, error) { return 0, unix.Fstatat(fd, name, &st, unix.AT_SYMLINK_NOFOLLOW) })
			if errors.Is(err, unix.ENOENT) {
				// Gone since it was listed.
				continue
			}
			if err != nil {
				return nil, &os.PathError{Op: "lstat", Path: filepath.Join(bin, name), Err: err}
			}
			if fileType(&st) == unix.S_IFREG {
				found = append(found, name)
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return nil, readErr
		}
	}
	slices.Sort(found)
	// Checked after the sort, immediately before success.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return found, nil
}
