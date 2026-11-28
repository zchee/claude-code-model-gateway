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

//go:build process && unix

package selfinstall

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// Two kinds of fixture image run as the installer's version child.
//
// Script images, for the version protocol rows, are /bin/sh scripts, or /bin/bash when they hold, that use shell
// builtins only. They make no claim about how they were executed. They start no process and end by themselves: a
// plain answer exits right after it is written, and a hold is a builtin read with a timeout on the row's private
// release FIFO, which the row may end early and which ends on its own when nobody writes.
//
// Native images, for the rows about descriptor execution only, are copies of this test binary with a trailer. In
// them TestMain runs the guard and then image mode, which can only exit (main_test.go). Each reports the identity of
// descriptor 3 and, on Linux, of the executing image.
//
// Every image writes only to destinations written into its own bytes when the row creates it, inside the row's
// temporary directory (the log, and for script images the witness FIFO), and to the stdout and stderr it was given.
// It never takes a destination from its environment.

// The unit's version deadline and the overflow image's hold. The overflow row relies on the hold being clearly
// shorter than the deadline; it is the one row whose verdict depends on time.
const (
	sinsTVersionDeadlineSeconds = 5
	sinsTOverflowHoldSeconds    = 2
	// sinsTSilentHoldSeconds bounds an image that never answers; it is longer than the deadline.
	sinsTSilentHoldSeconds = 10
)

// sinsTImageSpec is what a script image does when it is run.
type sinsTImageSpec struct {
	// Tag names the image in the execution log.
	Tag string
	// Stdout is written once, as the answer.
	Stdout string
	// Exit is the exit status.
	Exit int
	// Witness has the image open the fixture's witness FIFO and write one byte before it answers. The row holds
	// the only other reader, so end-of-file there means the image process has ended.
	Witness bool
	// HoldSeconds keeps the image after its answer for at most that long, then records "completed" in the log.
	HoldSeconds int
}

// sinsTDiagnostics is the one line a script image writes to stderr. An installer that merged stderr into the answer
// would read it as part of the answer.
const sinsTDiagnostics = "fixture diagnostics\n"

// sinsTRelease is a script image that answers version with one release line.
func sinsTRelease(tag, version string) sinsTImageSpec {
	return sinsTImageSpec{Tag: tag, Stdout: version + "\n"}
}

// sinsTFixture is one private home with a work directory for images, the execution log and the FIFOs, all below one
// root that belongs to the row.
type sinsTFixture struct {
	t       *testing.T
	root    string
	home    string
	bin     string
	stable  string
	work    string
	source  string
	log     string
	witness string
	release string
	token   string
	env     map[string]string
}

func sinsTNewFixture(t *testing.T) *sinsTFixture {
	t.Helper()
	t.Setenv(sinsTAmbient, "set")
	root := t.TempDir()
	f := &sinsTFixture{t: t, root: root, home: filepath.Join(root, "home"), work: filepath.Join(root, "work"), token: rand.Text()}
	f.bin = filepath.Join(f.home, ".claude", "model-gateway", "bin")
	f.stable = filepath.Join(f.bin, "model-gateway")
	f.source = filepath.Join(f.work, "model-gateway")
	f.log = filepath.Join(f.work, "executions.log")
	f.witness = filepath.Join(f.work, "witness.fifo")
	f.release = filepath.Join(f.work, "release.fifo")
	f.env = map[string]string{"HOME": f.home}
	sinsTMkdir(t, f.home, 0o700)
	sinsTMkdir(t, f.work, 0o700)
	if capacity, probed := sinsTPipeCapacity(t); probed && capacity < sinsTImageOutputLimit {
		t.Fatalf("fixture precondition: pipe capacity %d bytes is below the image output limit %d", capacity, sinsTImageOutputLimit)
	}
	return f
}

// sinsTQuote quotes a value for the shell. Fixture paths and tags never hold a single quote.
func sinsTQuote(t *testing.T, value string) string {
	t.Helper()
	if strings.ContainsAny(value, "'\x00\n") {
		t.Fatalf("fixture value %q cannot be quoted", value)
	}
	return "'" + value + "'"
}

// sinsTPrintfFormat returns a printf format that writes data byte for byte.
func sinsTPrintfFormat(data string) string {
	var b strings.Builder
	for i := range len(data) {
		c := data[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '-' || c == '+' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "\\%03o", c)
		}
	}
	return b.String()
}

// imageBytes returns the script of an image of this fixture. Its bytes depend only on spec and the fixture, not on
// where the image is written, so two images of one spec have equal bytes.
func (f *sinsTFixture) imageBytes(spec sinsTImageSpec) []byte {
	t := f.t
	t.Helper()
	tag := sinsTQuote(t, spec.Tag)
	// Everything the image writes to stdout and stderr together: the diagnostics line and the answer.
	if planned := len(sinsTDiagnostics) + len(spec.Stdout); planned >= sinsTImageOutputLimit {
		t.Fatalf("image %s would write %d bytes to its pipes; the bound is %d", spec.Tag, planned, sinsTImageOutputLimit)
	}
	var s strings.Builder
	if spec.HoldSeconds > 0 {
		// A timed wait needs read -t, which bash has as a builtin and dash does not. Privileged mode keeps bash from
		// reading BASH_ENV, so a wrong installer that merges its environment cannot run code before the checks.
		s.WriteString("#!/bin/bash -p\n")
	} else {
		s.WriteString("#!/bin/sh\n")
	}
	s.WriteString("# Fixture image " + spec.Tag + ": shell builtins only; it ends by itself.\n")
	s.WriteString("log=" + sinsTQuote(t, f.log) + "\n")
	s.WriteString("if [ \"$#\" -ne 1 ] || [ \"$1\" != version ]; then printf '%s refused-arguments\\n' " + tag + " >>\"$log\"; exit 3; fi\n")
	s.WriteString("if [ -n \"${" + sinsTAmbient + "+set}\" ]; then printf '%s ambient-environment\\n' " + tag + " >>\"$log\"; exit 4; fi\n")
	s.WriteString("if [ \"${" + sinsTTokenKey + "-}\" != " + sinsTQuote(t, f.token) + " ]; then printf '%s missing-environment\\n' " + tag + " >>\"$log\"; exit 4; fi\n")
	s.WriteString("printf '%s run\\n' " + tag + " >>\"$log\"\n")
	s.WriteString("printf '" + sinsTPrintfFormat(sinsTDiagnostics) + "' >&2\n")
	if spec.Witness {
		// Read-write, so that the open never waits for a peer.
		s.WriteString("exec 4<>" + sinsTQuote(t, f.witness) + "\n")
		s.WriteString("printf w >&4\n")
	}
	s.WriteString("printf '" + sinsTPrintfFormat(spec.Stdout) + "'\n")
	if spec.HoldSeconds > 0 {
		// Read-write again: the open never waits, and the read ends after HoldSeconds unless the row writes a line.
		s.WriteString("exec 5<>" + sinsTQuote(t, f.release) + "\n")
		s.WriteString("read -r -t " + strconv.Itoa(spec.HoldSeconds) + " -u 5 _\n")
		s.WriteString("printf '%s completed\\n' " + tag + " >>\"$log\"\n")
	}
	s.WriteString("exit " + strconv.Itoa(spec.Exit) + "\n")
	return []byte(s.String())
}

// image writes an executable script image into the work directory and returns its path.
func (f *sinsTFixture) image(name string, spec sinsTImageSpec) string {
	f.t.Helper()
	path := filepath.Join(f.work, name)
	sinsTWrite(f.t, path, f.imageBytes(spec), 0o755)
	return path
}

// placeStable puts a script image at the stable path directly, as an earlier installation would have left it.
func (f *sinsTFixture) placeStable(spec sinsTImageSpec) sinsTEntry {
	f.t.Helper()
	return f.placeStableBytes(f.imageBytes(spec))
}

func (f *sinsTFixture) placeStableBytes(data []byte) sinsTEntry {
	f.t.Helper()
	sinsTMkdir(f.t, filepath.Join(f.home, ".claude"), 0o700)
	sinsTMkdir(f.t, filepath.Dir(f.bin), 0o700)
	sinsTMkdir(f.t, f.bin, 0o700)
	sinsTWrite(f.t, f.stable, data, 0o755)
	return sinsTStat(f.t, f.stable)
}

// sinsTProgram holds the bytes of this test binary, from which every native image is built.
var sinsTProgram struct {
	once sync.Once
	data []byte
	err  error
}

// nativeBytes returns a native image: this test binary with a trailer that fixes its answer, its log and the token
// it must be given.
func (f *sinsTFixture) nativeBytes(tag, version string) []byte {
	t := f.t
	t.Helper()
	sinsTProgram.once.Do(func() {
		exe, err := os.Executable()
		if err != nil {
			sinsTProgram.err = err
			return
		}
		sinsTProgram.data, sinsTProgram.err = os.ReadFile(exe)
	})
	if sinsTProgram.err != nil {
		t.Fatalf("read the test binary: %v", sinsTProgram.err)
	}
	answer := version + "\n"
	// A native image writes only its answer to its pipes.
	if len(answer) >= sinsTImageOutputLimit {
		t.Fatalf("native image %s would write %d bytes to its pipes; the bound is %d", tag, len(answer), sinsTImageOutputLimit)
	}
	payload, err := json.Marshal(sinsTNativeSpec{Tag: tag, Stdout: answer, Log: f.log, Token: f.token})
	if err != nil {
		t.Fatal(err)
	}
	var image bytes.Buffer
	image.Grow(len(sinsTProgram.data) + len(payload) + 16)
	image.Write(sinsTProgram.data)
	image.Write(payload)
	image.Write(binary.BigEndian.AppendUint64(nil, uint64(len(payload))))
	image.WriteString(sinsTNativeMagic)
	return image.Bytes()
}

func (f *sinsTFixture) options(source, version string) Options {
	return Options{
		Paths:      sinsTResolver(f.env),
		Executable: source,
		Version:    version,
		Environ:    []string{sinsTTokenKey + "=" + f.token},
	}
}

// entries returns the execution log as lines.
func (f *sinsTFixture) entries() []string {
	f.t.Helper()
	data, err := os.ReadFile(f.log)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		f.t.Fatal(err)
	}
	return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
}

// refusals returns every line that reports an image refusing its run.
func (f *sinsTFixture) refusals() []string {
	f.t.Helper()
	var found []string
	for _, line := range f.entries() {
		if fields := strings.Fields(line); len(fields) == 2 && (strings.HasSuffix(fields[1], "-arguments") || strings.HasSuffix(fields[1], "-environment")) {
			found = append(found, line)
		}
	}
	return found
}

// logged reports whether the log holds the line "<tag> <kind>".
func (f *sinsTFixture) logged(tag, kind string) bool {
	f.t.Helper()
	return slices.Contains(f.entries(), tag+" "+kind)
}

// ran reports whether an image with tag was started at all, whether or not it accepted the run.
func (f *sinsTFixture) ran(tag string) bool {
	for _, line := range f.entries() {
		if strings.HasPrefix(line, tag+" ") {
			return true
		}
	}
	return false
}

// checkRan requires an accepted run of the script image tag and no refused run of any image.
func (f *sinsTFixture) checkRan(tag string) {
	f.t.Helper()
	if refusals := f.refusals(); len(refusals) != 0 {
		f.t.Errorf("images refused their run: %q", refusals)
	}
	if !f.logged(tag, "run") {
		f.t.Errorf("image %s never ran (log %q)", tag, f.entries())
	}
}

// sinsTIdentity is a device and inode as a native image reports them.
func sinsTIdentity(e sinsTEntry) string { return fmt.Sprintf("%d:%d", e.Dev, e.Inode) }

// nativeRuns returns the descriptor 3 and executing-image identities of every accepted run of the native image tag.
func (f *sinsTFixture) nativeRuns(tag string) (fd3, exe []string) {
	f.t.Helper()
	for _, line := range f.entries() {
		if fields := strings.Fields(line); len(fields) == 4 && fields[0] == tag && fields[1] == "native" {
			fd3, exe = append(fd3, fields[2]), append(exe, fields[3])
		}
	}
	return fd3, exe
}

// checkNative requires at least one accepted run of the native image tag, every one with descriptor 3 naming want
// and, on Linux, the executing image being want as well. On Darwin the executing image is not decided here: only
// descriptor 3 is.
func (f *sinsTFixture) checkNative(tag string, want sinsTEntry) {
	f.t.Helper()
	if refusals := f.refusals(); len(refusals) != 0 {
		f.t.Errorf("images refused their run: %q", refusals)
	}
	fd3, exe := f.nativeRuns(tag)
	if len(fd3) == 0 {
		f.t.Errorf("native image %s never ran (log %q)", tag, f.entries())
	}
	id := sinsTIdentity(want)
	for i := range fd3 {
		if fd3[i] != id {
			f.t.Errorf("native image %s: descriptor 3 named %s; want %s", tag, fd3[i], id)
		}
		wantExe := id
		if runtime.GOOS != "linux" {
			wantExe = "undecided"
		}
		if exe[i] != wantExe {
			f.t.Errorf("native image %s: the executing image was %s; want %s", tag, exe[i], wantExe)
		}
	}
}

// openWitness creates the witness FIFO and opens the row's reader without blocking. It is read with raw nonblocking
// reads, because Darwin does not poll FIFOs and so allows no read deadline on them.
func (f *sinsTFixture) openWitness() int {
	f.t.Helper()
	if err := syscall.Mkfifo(f.witness, 0o600); err != nil {
		f.t.Fatal(err)
	}
	fd, err := syscall.Open(f.witness, syscall.O_RDONLY|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { _ = syscall.Close(fd) })
	return fd
}

// openRelease creates the release FIFO of a holding image. Cleanup writes one line to it without blocking, which
// ends the image's hold at once; with no image holding it the write fails at once and nothing waits. An image whose
// row is gone still ends when its timed read does.
func (f *sinsTFixture) openRelease() {
	f.t.Helper()
	if err := syscall.Mkfifo(f.release, 0o600); err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() {
		fd, err := syscall.Open(f.release, syscall.O_WRONLY|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
		if err != nil {
			return
		}
		_, _ = syscall.Write(fd, []byte("\n"))
		_ = syscall.Close(fd)
	})
}

// checkEnded requires, right after the installer returned, that the image it ran has ended: end-of-file on the
// witness after the image's one byte. Only once the witness shows that, and only in a row whose process has no
// unrelated children (isolated), does it look at reaping, and then only to decide what needs no clock: an ended,
// unreaped child fails the row; ECHILD (no child left) passes. A child that exists but is not waitable yet is looked
// at again for a short bounded time; if it is still not waitable then, the observation is logged as inconclusive and
// decides nothing. In any other row reaping is not looked at. No process is waited for, reaped or signalled here.
func (f *sinsTFixture) checkEnded(reader int, isolated bool) {
	f.t.Helper()
	var data []byte
	buf := make([]byte, 16)
	ended := false
	for {
		n, err := syscall.Read(reader, buf)
		if n > 0 {
			data = append(data, buf[:n]...)
			continue
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		switch {
		case errors.Is(err, syscall.EAGAIN):
			f.t.Errorf("the installer returned while its version child still held the witness open (read %q)", data)
		case err != nil:
			f.t.Errorf("read the witness: %v", err)
		case string(data) != "w":
			f.t.Errorf("witness bytes = %q; want the image's one byte before end-of-file", data)
		default:
			ended = true
		}
		break
	}
	if !ended {
		return
	}
	if !isolated {
		f.t.Log("reaping is not looked at in a row with other children")
		return
	}
	state := sinsTChildState(f.t)
	for range 200 {
		if state != sinsTChildPending {
			break
		}
		time.Sleep(10 * time.Millisecond)
		state = sinsTChildState(f.t)
	}
	switch state {
	case sinsTChildNone:
	case sinsTChildWaitable:
		f.t.Errorf("the installer returned without reaping its version child")
	case sinsTChildPending:
		f.t.Log("inconclusive: a child of this process was still not waitable when the bounded re-look ended")
	default:
		f.t.Log("reaping is not decided on this platform")
	}
}

// What waitid over all children reports, without reaping or naming any of them.
const (
	// sinsTChildNone: no child is left (ECHILD).
	sinsTChildNone = iota
	// sinsTChildWaitable: a child has ended and is not reaped.
	sinsTChildWaitable
	// sinsTChildPending: a child exists and is not waitable yet.
	sinsTChildPending
	// sinsTChildUndecided: this platform offers no way to look.
	sinsTChildUndecided
)

// backups lists the backup-named entries of the publication directory.
func (f *sinsTFixture) backups() []string {
	f.t.Helper()
	return sinsTBackupsIn(f.t, f.bin)
}

func sinsTBackupsIn(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "model-gateway.old-") {
			names = append(names, entry.Name())
		}
	}
	return names
}

// stableDigest returns the digest of the regular file at the stable path, or "" if there is none.
func (f *sinsTFixture) stableDigest() string {
	f.t.Helper()
	return sinsTDigestAt(f.t, f.stable)
}

func sinsTDigestAt(t *testing.T, path string) string {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return ""
	}
	return sinsTStat(t, path).Digest
}

// stagingEntries returns the staging entries of the publication directory.
func (f *sinsTFixture) stagingEntries() []string {
	f.t.Helper()
	entries, err := os.ReadDir(f.bin)
	if err != nil {
		f.t.Fatal(err)
	}
	var found []string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".model-gateway-stage-") {
			found = append(found, filepath.Join(f.bin, entry.Name()))
		}
	}
	return found
}

// stagingName returns the path of the one staging entry in the publication directory.
func (f *sinsTFixture) stagingName() string {
	f.t.Helper()
	found := f.stagingEntries()
	if len(found) != 1 {
		f.t.Fatalf("staging entries = %q; want exactly one", found)
	}
	return found[0]
}

// sinsTSameInode reports whether two entries name one inode.
func sinsTSameInode(a, b sinsTEntry) bool { return a.Dev == b.Dev && a.Inode == b.Inode }

func sinsTChmod(t *testing.T, path string, mode fs.FileMode) {
	t.Helper()
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

func sinsTRename(t *testing.T, from, to string) {
	t.Helper()
	if err := os.Rename(from, to); err != nil {
		t.Fatal(err)
	}
}

func sinsTRel(t *testing.T, base, path string) string {
	t.Helper()
	rel, err := filepath.Rel(base, path)
	if err != nil {
		t.Fatal(err)
	}
	return rel
}
