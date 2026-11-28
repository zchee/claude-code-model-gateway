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

//go:build process && (darwin || linux)

package serveshim

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

// Process ownership in the readVersion cases. No test code signals or probes a process by its number. Every process
// a row starts is one of:
//   - the row process: this test binary, entered through TestLaunchAdapterFixtureChild, started, bounded and reaped
//     by ladTRunRow alone. It calls readVersion, so a call that never returns ends with it. Before it writes its
//     result and exits it reaps all of its children, so no stand-in outlives it whatever readVersion did;
//   - a stand-in: started by readVersion inside the row process. readVersion owns its stop and its wait; the row
//     process completes the wait when readVersion did not.
// A stand-in is a script the kernel runs directly: printf in a POSIX shell, an awk program, or a shell that prints
// and then execs /bin/sleep. None of them starts a process; the only one that waits is the sleep, which is its own
// exit timer. None of them opens or writes a file.
//
// The row process runs the venue guard of the package's TestMain before its own code; the guard starts system
// queries and bounds them itself (ladTGuardBound). Its launcher's kill bound exceeds that bound plus the row's own
// lifetime, so the launcher never ends it inside the guard.
//
// The row process runs its own entry rather than gatewaytest's fixture runner because that runner starts only the
// package's single TestGatewayFixtureHelper entry, which this file may not change. The entry acts only on its exact
// selector and argument shape, and the row only with the capability its launcher hands it: the result file at
// descriptor 3, whose identity is in its arguments. The row writes its result there and nowhere else; it writes
// nothing when its admission fails.

const (
	// ladTChildEntry selects the entry of the row process.
	ladTChildEntry = "-test.run=^TestLaunchAdapterFixtureChild$"
	// ladTRowArg tells the entry that it is the row process.
	ladTRowArg = "ladt-row"
	// ladTOwnBound is the bound readVersion puts on one version command by itself.
	ladTOwnBound = 5 * time.Second
	// ladTMargin is the scheduling margin a ceiling allows beyond the moment at which readVersion must give up.
	ladTMargin = 3 * time.Second
	// ladTPromptCeiling is how long a call that has its answer early may take, counted from its start: well inside
	// the own bound, so that an implementation that acts only when its bound expires is caught.
	ladTPromptCeiling = ladTOwnBound - 2*time.Second
	// ladTCtxBound is the deadline of a caller's context that ends before the own bound, and ladTCancelAfter how long
	// after the call started the row process cancels a caller's context.
	ladTCtxBound    = 500 * time.Millisecond
	ladTCancelAfter = 500 * time.Millisecond
	// ladTLimit is the most standard output a version command may print.
	ladTLimit = 4096
	// ladTGuardBound bounds the venue guard this test binary runs before its own code: three system queries, each
	// bounded at 10 s plus a 1 s wait delay.
	ladTGuardBound = 33 * time.Second
	// ladTStandInLife is how long a sleeping stand-in sleeps: its exit timer.
	ladTStandInLife = 20 * time.Second
	// ladTJoinBound bounds the row process's wait for readVersion to return. It exceeds the lifetime of a sleeping
	// stand-in, so a call that waits for one to end by itself still returns and only fails its row.
	ladTJoinBound = 22 * time.Second
	// ladTReapBound bounds the row process's wait for all of its children to end and be reaped.
	ladTReapBound = ladTStandInLife + 5*time.Second
	// ladTRowLife is the row process's lifetime, counted from its own code's start: its waits for the call and for its
	// children, and a margin.
	ladTRowLife = ladTCancelAfter + ladTJoinBound + ladTReapBound + 5*time.Second
	// ladTRowLimit is when the launcher kills the row process: after its guard and its whole lifetime. The launcher
	// then waits at most ladTRowWaitDelay more for its output.
	ladTRowLimit     = ladTGuardBound + ladTRowLife + 5*time.Second
	ladTRowWaitDelay = time.Second
	// ladTFileLimit bounds the result the row process writes.
	ladTFileLimit = 1 << 20
	// ladTResultFD is the descriptor at which the row process finds its result file.
	ladTResultFD = 3
)

// ladTDir is a directory the test created, held open so that every fixture is created and observed relative to it.
type ladTDir struct {
	// path is the directory's resolved absolute path.
	path string
	// fd is the directory, opened before any fixture in it was created.
	fd int
}

// ladTNewDir returns a new empty directory of the test, resolved and held open until the test ends.
func ladTNewDir(t *testing.T) ladTDir {
	t.Helper()
	path, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open the test's directory %s: %v", path, err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	return ladTDir{path: path, fd: fd}
}

// file creates name in d with content and exactly the permission bits perm, and returns its path. It refuses a name
// that already exists, so it never writes to a file it did not create.
func (d ladTDir) file(t *testing.T, name, content string, perm uint32) string {
	t.Helper()
	fd, err := unix.Openat(d.fd, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		t.Fatalf("create %s in the test's directory: %v", name, err)
	}
	defer func() { _ = unix.Close(fd) }()
	for rest := []byte(content); len(rest) > 0; {
		n, err := unix.Write(fd, rest)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		rest = rest[n:]
	}
	if err := unix.Fchmod(fd, perm); err != nil {
		t.Fatalf("set the mode of %s: %v", name, err)
	}
	return filepath.Join(d.path, name)
}

// dir creates the directory name in d with exactly the permission bits perm and returns it, held open.
func (d ladTDir) dir(t *testing.T, name string, perm uint32) ladTDir {
	t.Helper()
	if err := unix.Mkdirat(d.fd, name, 0o700); err != nil {
		t.Fatalf("create the directory %s: %v", name, err)
	}
	fd, err := unix.Openat(d.fd, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open the directory %s: %v", name, err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	// An exact mode also clears a set-group-ID bit inherited from the parent directory.
	if err := unix.Fchmod(fd, perm); err != nil {
		t.Fatalf("set the mode of %s: %v", name, err)
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil || uint32(st.Mode)&0o7777 != perm {
		t.Fatalf("the directory %s did not take the mode %o (it has %o): %v", name, perm, st.Mode, err)
	}
	return ladTDir{path: filepath.Join(d.path, name), fd: fd}
}

// link creates name in d as a symbolic link to target.
func (d ladTDir) link(t *testing.T, target, name string) {
	t.Helper()
	if err := unix.Symlinkat(target, d.fd, name); err != nil {
		t.Fatalf("create the link %s: %v", name, err)
	}
}

// describe is what an inspection of the entry name of d must report, observed by the test without following a link:
// its path, device, inode and owner, with mode, the type and permission bits the fixture gave it.
func (d ladTDir) describe(t *testing.T, name string, mode fs.FileMode) workerproc.Executable {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Fstatat(d.fd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		t.Fatalf("observe %s: %v", name, err)
	}
	return workerproc.Executable{
		Image: procinfo.Image{Path: filepath.Join(d.path, name), Device: uint64(st.Dev), Inode: st.Ino}, //nolint:gosec,unconvert // Stat_t.Dev is signed on some platforms.
		Mode:  mode,
		UID:   int(st.Uid),
	}
}

// ladTInspected is the result of one call of inspect, or the value it panicked with.
type ladTInspected struct {
	exe      workerproc.Executable
	err      error
	panicked any
}

// ladTInspect calls inspect and recovers a panic, so that a missing implementation fails only the row that calls it.
func ladTInspect(path string) (res ladTInspected) {
	defer func() { res.panicked = recover() }()
	res.exe, res.err = inspect(path)
	return res
}

// TestConfiguredLaunchPreparation checks the two launch adapters: inspect, which resolves an executable path and
// describes the file it names, and readVersion, which runs an executable's version command under a bounded,
// fully supplied environment and returns its standard output.
func TestConfiguredLaunchPreparation(t *testing.T) {
	t.Run("inspect", ladTInspectCases)
	t.Run("readVersion", ladTReadVersionCases)
}

// TestLaunchAdapterFixtureChild is the entry of the row process of TestConfiguredLaunchPreparation. It acts only on
// its exact selector and argument shape, and otherwise returns at once, as it does in an ordinary test run. The row
// process never returns to the test runner.
func TestLaunchAdapterFixtureChild(t *testing.T) {
	args := os.Args
	if len(args) == 7 && args[1] == ladTChildEntry && args[2] == "--" && args[3] == ladTRowArg {
		ladTRow(args[4], args[5], args[6])
	}
}

// ladTInspectCases checks that inspect resolves every symbolic link of a path and then describes the resolved file
// as lstat reports it.
func ladTInspectCases(t *testing.T) {
	// fixture holds, in one new directory: worker, a regular file; link, a link to it; sub, a directory with the
	// regular file inner; linkdir, a link to sub; sticky, a directory with the sticky bit; dangling, a link to a name
	// that does not exist.
	type fixture struct {
		root, sub ladTDir
	}
	setup := func(t *testing.T) fixture {
		root := ladTNewDir(t)
		root.file(t, "worker", "#!/bin/sh\n", 0o750)
		root.link(t, "worker", "link")
		sub := root.dir(t, "sub", 0o750)
		sub.file(t, "inner", "#!/bin/sh\n", 0o750)
		root.link(t, "sub", "linkdir")
		root.dir(t, "sticky", 0o1750)
		root.link(t, "absent", "dangling")
		return fixture{root: root, sub: sub}
	}
	tests := map[string]struct {
		input func(t *testing.T, f fixture) string
		// want is the description inspect must give; nil when it must refuse.
		want func(t *testing.T, f fixture) *workerproc.Executable
		// mayRefuse accepts a refusal in place of want.
		mayRefuse bool
	}{
		// Catches a description that leaves out or invents the device, inode, mode or owner, or a path other than
		// the resolved one.
		"success: a regular file at a clean absolute path is described by lstat": {
			input: func(_ *testing.T, f fixture) string { return filepath.Join(f.root.path, "worker") },
			want: func(t *testing.T, f fixture) *workerproc.Executable {
				e := f.root.describe(t, "worker", 0o750)
				return &e
			},
		},
		// Catches an lstat of the path as given, which describes the link itself, and a path that keeps the link's
		// name.
		"success: a symbolic link is described as the file it names": {
			input: func(_ *testing.T, f fixture) string { return filepath.Join(f.root.path, "link") },
			want: func(t *testing.T, f fixture) *workerproc.Executable {
				e := f.root.describe(t, "worker", 0o750)
				return &e
			},
		},
		// Catches resolving only the final name, which keeps a linked directory in the path.
		"success: a link in a directory of the path is resolved": {
			input: func(_ *testing.T, f fixture) string { return filepath.Join(f.root.path, "linkdir", "inner") },
			want: func(t *testing.T, f fixture) *workerproc.Executable {
				e := f.sub.describe(t, "inner", 0o750)
				return &e
			},
		},
		// Catches a path kept as given rather than cleaned. An inspection may instead require a clean input.
		"success: an unclean absolute path gives the clean resolved path": {
			input: func(_ *testing.T, f fixture) string { return f.root.path + "/sub/.//../worker" },
			want: func(t *testing.T, f fixture) *workerproc.Executable {
				e := f.root.describe(t, "worker", 0o750)
				return &e
			},
			mayRefuse: true,
		},
		// Catches a relative path in the description: a relative input is either refused or made absolute.
		"success: a relative path is refused or described by its absolute resolved path": {
			input: func(t *testing.T, f fixture) string {
				wd, err := os.Getwd()
				if err != nil {
					t.Fatal(err)
				}
				rel, err := filepath.Rel(wd, filepath.Join(f.root.path, "worker"))
				if err != nil || filepath.IsAbs(rel) {
					t.Fatalf("no relative path from %s to the fixture (%q): %v", wd, rel, err)
				}
				return rel
			},
			want: func(t *testing.T, f fixture) *workerproc.Executable {
				e := f.root.describe(t, "worker", 0o750)
				return &e
			},
			mayRefuse: true,
		},
		// Catches a mode reduced to its permission bits, which makes a directory look like a regular file, and a mode
		// reduced to its type and permission bits, which drops the sticky bit.
		"success: a directory is described with its whole mode": {
			input: func(_ *testing.T, f fixture) string { return filepath.Join(f.root.path, "sticky") },
			want: func(t *testing.T, f fixture) *workerproc.Executable {
				e := f.root.describe(t, "sticky", fs.ModeDir|fs.ModeSticky|0o750)
				return &e
			},
		},
		// Catches a description built from the given path when nothing exists there.
		"error: a path that names nothing is refused": {
			input: func(_ *testing.T, f fixture) string { return filepath.Join(f.root.path, "missing") },
			want:  func(*testing.T, fixture) *workerproc.Executable { return nil },
		},
		// Catches a fall back to describing the link itself when its target does not exist.
		"error: a link to nothing is refused": {
			input: func(_ *testing.T, f fixture) string { return filepath.Join(f.root.path, "dangling") },
			want:  func(*testing.T, fixture) *workerproc.Executable { return nil },
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setup(t)
			input := tt.input(t, f)
			want := tt.want(t, f)
			res := ladTInspect(input)
			if res.panicked != nil {
				t.Fatalf("inspect(%q) panicked: %v", input, res.panicked)
			}
			switch {
			case want == nil:
				if res.err == nil {
					t.Errorf("inspect(%q) = %+v, want an error", input, res.exe)
				}
			case res.err != nil && tt.mayRefuse:
				t.Logf("inspect(%q) refused: %v", input, res.err)
			case res.err != nil:
				t.Errorf("inspect(%q) returned an error: %v", input, res.err)
			default:
				if diff := gocmp.Diff(*want, res.exe); diff != "" {
					t.Errorf("inspect(%q) (-want +got):\n%s", input, diff)
				}
			}
		})
	}
}

// ladTRowSpec is one row's call of readVersion, which the launcher hands the row process as an argument.
type ladTRowSpec struct {
	// StandIn is the path of the stand-in script readVersion runs with an empty supplied environment.
	StandIn string `json:"standIn"`
	// End is how the caller's context ends: "cancel" ladTCancelAfter after the call started, "deadline"
	// ladTCtxBound after it started, or never.
	End string `json:"end,omitzero"`
}

// ladTRowResult is what the row process observed about its call.
type ladTRowResult struct {
	Panic    string `json:"panic,omitzero"`
	Returned bool   `json:"returned"`
	Out      []byte `json:"out"`
	// HasError reports that readVersion returned a non-nil error; Err is its text, which may be empty.
	HasError         bool   `json:"hasError,omitzero"`
	Err              string `json:"err,omitzero"`
	Canceled         bool   `json:"canceled,omitzero"`
	DeadlineExceeded bool   `json:"deadlineExceeded,omitzero"`
	// CtxEnd is how the caller's context had ended when the call returned: "canceled", "deadline", or "" when it had
	// not ended.
	CtxEnd string `json:"ctxEnd,omitzero"`
	// ElapsedNS is the time from the call's start to its return; SinceEndNS from the context's end to the return.
	ElapsedNS  int64 `json:"elapsedNs"`
	SinceEndNS int64 `json:"sinceEndNs,omitzero"`
	// Children is what the row process found among its children as the call returned: "none" when every child it
	// had was reaped, "running" when one had not exited, "unreaped" when one had exited and was not reaped.
	Children string   `json:"children,omitzero"`
	Problems []string `json:"problems,omitzero"`
}

// ladTIdentity is the device and inode of a file.
type ladTIdentity struct {
	dev, ino uint64
}

// ladTIdentityOf returns the identity st describes.
func ladTIdentityOf(st *unix.Stat_t) ladTIdentity {
	return ladTIdentity{dev: uint64(st.Dev), ino: st.Ino} //nolint:gosec,unconvert // Stat_t.Dev is signed on some platforms.
}

// args spells id as two decimal arguments.
func (id ladTIdentity) args() []string {
	return []string{strconv.FormatUint(id.dev, 10), strconv.FormatUint(id.ino, 10)}
}

// ladTParseIdentity reads an identity spelled by args.
func ladTParseIdentity(dev, ino string) (ladTIdentity, bool) {
	d, derr := strconv.ParseUint(dev, 10, 64)
	i, ierr := strconv.ParseUint(ino, 10, 64)
	return ladTIdentity{dev: d, ino: i}, derr == nil && ierr == nil
}

// ladTCall is the outcome of the row process's call of readVersion.
type ladTCall struct {
	out      []byte
	err      error
	ctxErr   error
	panicked string
	at       time.Time
}

// ladTRow runs one row's call of readVersion and writes what it observed to its result file. It ends itself
// ladTRowLife after its own code started, whatever the call is doing. It acts only when descriptor 3 is the empty
// regular file whose identity its launcher passed; otherwise, and when the spec does not decode, it exits without
// writing anything.
func ladTRow(specArg, devArg, inoArg string) {
	time.AfterFunc(ladTRowLife, func() { syscall.Exit(5) })
	want, ok := ladTParseIdentity(devArg, inoArg)
	var st unix.Stat_t
	if !ok || unix.Fstat(ladTResultFD, &st) != nil || uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG ||
		ladTIdentityOf(&st) != want || st.Size != 0 {
		syscall.Exit(3)
	}
	// No process started from here inherits the result file.
	syscall.ForkLock.Lock()
	unix.CloseOnExec(ladTResultFD)
	syscall.ForkLock.Unlock()
	var spec ladTRowSpec
	if err := json.Unmarshal([]byte(specArg), &spec); err != nil {
		syscall.Exit(3)
	}

	var res ladTRowResult
	var ctx context.Context
	var cancel context.CancelFunc
	if spec.End == "deadline" {
		ctx, cancel = context.WithTimeout(context.Background(), ladTCtxBound)
	} else {
		ctx, cancel = context.WithCancel(context.Background())
	}
	defer cancel()
	deadline, _ := ctx.Deadline()
	start := time.Now()
	done := make(chan ladTCall, 1)
	go func() {
		var call ladTCall
		defer func() {
			if r := recover(); r != nil {
				call.panicked = fmt.Sprint(r)
			}
			call.at = time.Now()
			done <- call
		}()
		call.out, call.err = readVersion(ctx, spec.StandIn, []string{})
		// The context's state when the call returned, before anything here cancels it.
		call.ctxErr = ctx.Err()
	}()

	var call *ladTCall
	var endAt time.Time
	if spec.End == "cancel" {
		timer := time.NewTimer(ladTCancelAfter)
		select {
		case <-timer.C:
			endAt = time.Now()
			cancel()
		case c := <-done:
			call = &c
		}
		timer.Stop()
	}
	if call == nil {
		timer := time.NewTimer(ladTJoinBound)
		select {
		case c := <-done:
			call = &c
		case <-timer.C:
			select {
			case c := <-done:
				call = &c
			default:
			}
		}
		timer.Stop()
	}
	if call == nil {
		res.Problems = append(res.Problems, fmt.Sprintf("readVersion did not return within %v", ladTJoinBound))
		ladTFinish(res)
		return
	}
	// Sampled as soon as the call returned, before anything here waits for a child.
	res.Children = ladTChildren()
	res.Returned = true
	res.Panic = call.panicked
	res.Out = call.out
	res.ElapsedNS = int64(call.at.Sub(start))
	if call.err != nil {
		res.HasError = true
		res.Err = call.err.Error()
		res.Canceled = errors.Is(call.err, context.Canceled)
		res.DeadlineExceeded = errors.Is(call.err, context.DeadlineExceeded)
	}
	switch {
	case errors.Is(call.ctxErr, context.Canceled):
		res.CtxEnd = "canceled"
	case errors.Is(call.ctxErr, context.DeadlineExceeded):
		res.CtxEnd = "deadline"
	}
	switch {
	case spec.End == "cancel" && !endAt.IsZero():
		res.SinceEndNS = int64(call.at.Sub(endAt))
	case spec.End == "deadline":
		res.SinceEndNS = int64(call.at.Sub(deadline))
	}
	ladTFinish(res)
}

// ladTFinish completes the row process: it reaps every child it has within ladTReapBound, writes res to the result
// file and exits. The observations in res were made before that.
func ladTFinish(res ladTRowResult) {
	if !ladTReapAll(time.Now().Add(ladTReapBound)) {
		res.Problems = append(res.Problems, fmt.Sprintf("a child of the row process was still running %v after the call", ladTReapBound))
	}
	encoded, err := json.Marshal(res)
	if err != nil || len(encoded) > ladTFileLimit {
		syscall.Exit(4)
	}
	for off := 0; off < len(encoded); {
		n, err := unix.Pwrite(ladTResultFD, encoded[off:], int64(off))
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			syscall.Exit(4)
		}
		off += n
	}
	syscall.Exit(0)
}

// ladTChildren reports whether this process has any child left: "none" when every child it started has been
// reaped, "running" for a child that has not exited, "unreaped" for one that exited and was not reaped (this call
// reaps it). It names no process: it asks about the children of this process as a set.
func ladTChildren() string {
	var status unix.WaitStatus
	pid, err := unix.Wait4(-1, &status, unix.WNOHANG, nil)
	switch {
	case errors.Is(err, unix.ECHILD):
		return "none"
	case err != nil:
		return "error: " + err.Error()
	case pid == 0:
		return "running"
	default:
		return "unreaped"
	}
}

// ladTReapAll reaps the children of this process, as a set, until none is left, and reports whether that happened
// by deadline. It names no process.
func ladTReapAll(deadline time.Time) bool {
	for {
		var status unix.WaitStatus
		pid, err := unix.Wait4(-1, &status, unix.WNOHANG, nil)
		switch {
		case errors.Is(err, unix.ECHILD):
			return true
		case errors.Is(err, unix.EINTR), err == nil && pid > 0:
			continue
		case err != nil:
			return false
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// ladTPrintf is a shell command that prints exactly b with printf: every byte other than a letter, a digit or a dot
// is spelled as an octal escape, so the format holds no conversion and no quote.
func ladTPrintf(b []byte) string {
	var format strings.Builder
	for _, c := range b {
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' {
			format.WriteByte(c)
			continue
		}
		fmt.Fprintf(&format, `\%03o`, c)
	}
	return "printf '" + format.String() + "'\n"
}

// ladTStatusFor returns the exit status of the status row: the first of a fixed list whose decimal spelling occurs
// neither in the fixture directory's path nor in its quoted spelling, so that only a diagnostic that names the
// status can contain it. When every candidate occurs there, it returns the first one and reports that the
// diagnostic must be masked: the path and the interior of its quoted spelling removed before the status is sought.
func ladTStatusFor(fixtures string) (status int, mask bool) {
	quoted := strconv.Quote(fixtures)
	candidates := []int{47, 59, 73, 86, 94, 61, 83, 97}
	for _, status := range candidates {
		s := strconv.Itoa(status)
		if !strings.Contains(fixtures, s) && !strings.Contains(quoted, s) {
			return status, false
		}
	}
	return candidates[0], true
}

// ladTMaskFixtures removes from msg every spelling of the fixture directory: its path, and the interior of its
// quoted spelling.
func ladTMaskFixtures(msg, fixtures string) string {
	quoted := strconv.Quote(fixtures)
	msg = strings.ReplaceAll(msg, quoted[1:len(quoted)-1], "")
	return strings.ReplaceAll(msg, fixtures, "")
}

// ladTReadResult reads the row's result back through the descriptor the launcher created, bounded by
// ladTFileLimit.
func ladTReadResult(f *os.File) ([]byte, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > ladTFileLimit {
		return nil, fmt.Errorf("the result is not a regular file of at most %d bytes", ladTFileLimit)
	}
	buf := make([]byte, info.Size()+1)
	n, err := f.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if int64(n) != info.Size() {
		return nil, errors.New("the result changed while it was read")
	}
	return buf[:n], nil
}

// ladTRunRow runs one row: it writes the stand-in script that script returns for the row's fixture directory, creates
// the result file, runs the row process, and returns what the row process observed with the row's fixture directory. It reports false, after failing
// the row, when the row process failed or left no usable result, or readVersion panicked or did not return.
func ladTRunRow(t *testing.T, script func(t *testing.T, fixtures string) string, spec ladTRowSpec) (ladTRowResult, string, bool) {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	root := ladTNewDir(t)
	row := root.dir(t, "row", 0o700)
	bin := root.dir(t, "bin", 0o700)
	spec.StandIn = bin.file(t, "stand-in", script(t, root.path), 0o700)
	encoded, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}

	fd, err := unix.Openat(row.fd, "result", unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		t.Fatalf("create the result file: %v", err)
	}
	result := os.NewFile(uintptr(fd), "result")
	t.Cleanup(func() { _ = result.Close() })
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		t.Fatal(err)
	}
	resultID := ladTIdentityOf(&st)

	ctx, cancel := context.WithTimeout(t.Context(), ladTRowLimit)
	defer cancel()
	cmd := exec.CommandContext(ctx, self, append([]string{ladTChildEntry, "--", ladTRowArg, string(encoded)}, resultID.args()...)...)
	cmd.Dir = row.path
	cmd.Env = []string{}
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	cmd.ExtraFiles = []*os.File{result}
	cmd.WaitDelay = ladTRowWaitDelay
	// Run has reaped the row process when it returns.
	if err := cmd.Run(); err != nil {
		t.Errorf("the row process failed (%v); its output: %q", err, output.String())
		return ladTRowResult{}, root.path, false
	}
	data, err := ladTReadResult(result)
	if err != nil {
		t.Errorf("the row process left no usable result (output %q): %v", output.String(), err)
		return ladTRowResult{}, root.path, false
	}
	var res ladTRowResult
	if err := json.Unmarshal(data, &res); err != nil {
		t.Errorf("decode the row's result %q: %v", data, err)
		return ladTRowResult{}, root.path, false
	}
	for _, p := range res.Problems {
		t.Errorf("row process: %s", p)
	}
	if res.Panic != "" {
		t.Errorf("readVersion panicked: %s", res.Panic)
		return res, root.path, false
	}
	return res, root.path, res.Returned
}

// ladTReadVersionCases checks how readVersion runs a version command: its argument, its standard error, the limit on
// its output, its exit status, and how it ends the command on an overflow, on its own bound and when the caller's
// context ends. After every call the command must have been reaped.
func ladTReadVersionCases(t *testing.T) {
	verbatim := []byte("1.2.3\xff\x00\n")
	full := []byte(strings.Repeat("v", ladTLimit))
	over := []byte(strings.Repeat("v", ladTLimit+1))
	shell := func(body string) func(*testing.T, string) string {
		return func(*testing.T, string) string { return "#!/bin/sh\n" + body }
	}
	sleeper := shell("exec /bin/sleep " + strconv.Itoa(int(ladTStandInLife/time.Second)) + "\n")
	tests := map[string]struct {
		// script returns the stand-in for the row's fixture directory; spec is the rest of the row's call.
		script func(t *testing.T, fixtures string) string
		spec   ladTRowSpec
		// want is the exact standard output of a call that must succeed.
		want []byte
		// wantErr marks a call that must fail; ctxEnd, when set, is "canceled" or "deadline": the context error the
		// failure must match and how the caller's context ended. A cancelled context must have ended by the time the
		// call returned; for a deadline the call must have returned at or after it, since a correct call can see the
		// deadline pass on the clock before the context's own timer has run. status marks the row whose failure must
		// name the stand-in's exit status.
		wantErr bool
		ctxEnd  string
		status  bool
		// ceiling bounds the return: from the call's start, or from the context's end when spec.End is set.
		ceiling time.Duration
	}{
		// Catches output altered on its way back: a trimmed line end, bytes cut at a NUL, or invalid UTF-8 replaced.
		"success: standard output is returned byte for byte": {
			script: shell(ladTPrintf(verbatim)),
			want:   verbatim,
		},
		// Catches a command run without the argument, with more than it, or behind an option terminator. The stand-in
		// is a shell script that reports its positional arguments with the shell's own printf, so it sees exactly the
		// arguments readVersion passed.
		"success: the only argument is version": {
			script: shell("printf '%s' \"$#\"\nfor arg in \"$@\"; do printf '|%s' \"$arg\"; done\n"),
			want:   []byte("1|version"),
		},
		// Catches standard error read into the result.
		"success: standard error is not part of the result": {
			script: shell("printf 'err' >&2\nprintf 'out'\n"),
			want:   []byte("out"),
		},
		// Catches a limit one byte too small, which refuses output that fits.
		"success: 4096 bytes of output are accepted": {
			script: shell(ladTPrintf(full)),
			want:   full,
		},
		// Catches output cut at the limit and returned as if it were complete.
		"error: a 4097th byte is an overflow": {
			script:  shell(ladTPrintf(over)),
			wantErr: true,
		},
		// Catches an exit status that is not checked, and a failure that does not name the status: the output alone
		// looks valid. The status occurs in no spelling of the fixture's path.
		"error: a nonzero exit status is refused and named": {
			script: func(_ *testing.T, fixtures string) string {
				status, _ := ladTStatusFor(fixtures)
				return "#!/bin/sh\nprintf '1.2.3\\n'\nexit " + strconv.Itoa(status) + "\n"
			},
			wantErr: true,
			status:  true,
		},
		// Catches an overflow noticed only when the own bound expires, and a command left running or unreaped after
		// it. The stand-in prints 4097 bytes and then sleeps with its standard output open.
		"error: an overflow ends the read and the command at once": {
			script:  shell(ladTPrintf(over) + "exec /bin/sleep " + strconv.Itoa(int(ladTStandInLife/time.Second)) + "\n"),
			wantErr: true,
			ceiling: ladTPromptCeiling,
		},
		// Catches a call without a bound of its own and a command left running or unreaped after it.
		"error: the own bound ends a command that never finishes": {
			script:  sleeper,
			wantErr: true,
			ceiling: ladTOwnBound + ladTMargin,
		},
		// Catches a cancelled context ignored until the own bound or reported with another error, an end invented
		// before the cancellation, and a command left running or unreaped.
		"error: a cancelled context ends the command with its error": {
			script:  sleeper,
			spec:    ladTRowSpec{End: "cancel"},
			wantErr: true, ctxEnd: "canceled",
			ceiling: ladTMargin,
		},
		// Catches a caller's deadline ignored in favour of the own bound or reported with another error, an expiry
		// invented before the deadline, and a command left running or unreaped.
		"error: a context deadline before the own bound ends the command with its error": {
			script:  sleeper,
			spec:    ladTRowSpec{End: "deadline"},
			wantErr: true, ctxEnd: "deadline",
			ceiling: ladTMargin,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			res, fixtures, ok := ladTRunRow(t, tt.script, tt.spec)
			if !ok {
				return
			}
			switch {
			case !tt.wantErr && res.HasError:
				t.Errorf("readVersion returned an error: %q (output %q)", res.Err, res.Out)
			case !tt.wantErr:
				if diff := gocmp.Diff(tt.want, res.Out); diff != "" {
					t.Errorf("standard output (-want +got):\n%s", diff)
				}
			case !res.HasError:
				t.Errorf("readVersion succeeded with %d bytes of output, want an error", len(res.Out))
			case tt.ctxEnd == "canceled" && !res.Canceled:
				t.Errorf("readVersion error %q does not match context.Canceled", res.Err)
			case tt.ctxEnd == "deadline" && !res.DeadlineExceeded:
				t.Errorf("readVersion error %q does not match context.DeadlineExceeded", res.Err)
			case tt.status:
				status, mask := ladTStatusFor(fixtures)
				msg := res.Err
				if mask {
					msg = ladTMaskFixtures(msg, fixtures)
				}
				if !regexp.MustCompile(`(^|[^0-9])` + strconv.Itoa(status) + `([^0-9]|$)`).MatchString(msg) {
					t.Errorf("readVersion error %q does not name the exit status %d", res.Err, status)
				}
			}
			switch {
			case tt.ctxEnd == "canceled" && res.CtxEnd != "canceled":
				t.Errorf("when readVersion returned, the caller's context had ended as %q, want %q", res.CtxEnd, "canceled")
			case tt.ctxEnd == "deadline" && res.SinceEndNS < 0:
				t.Errorf("readVersion returned %v before the caller's deadline", -time.Duration(res.SinceEndNS))
			}
			if res.Children != "none" {
				t.Errorf("as readVersion returned, its command was %q: it was not ended and reaped", res.Children)
			}
			if tt.ceiling > 0 {
				took, from := time.Duration(res.ElapsedNS), "its start"
				if tt.spec.End != "" {
					took, from = time.Duration(res.SinceEndNS), "the end of its context"
				}
				if took > tt.ceiling {
					t.Errorf("readVersion returned %v after %s, more than the ceiling %v", took, from, tt.ceiling)
				}
			}
		})
	}
}
