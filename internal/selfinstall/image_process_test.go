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

//go:build process && unix

package selfinstall

import (
	"bytes"
	"context"
	"encoding/binary"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
)

// Two kinds of native fixture image run as the installer's version child.
//
// Installer variant images, for the version protocol and replacement rows, are signed native binaries built from
// the shared native fixture C source with distinct compiled variant identities (A, B, C, decoy). Each locates its
// controller through the trial's opaque token in the supplied environment, sends startup observations, and writes
// exact controller-planned output to stdout and diagnostics to stderr without writing files by pathname.
//
// Descriptor-execution native images, for TestInstallDescriptorExecution, are copies of this test binary with a
// JSON trailer. Each reports the identity of descriptor 3 and, on Linux, of the executing image (main_test.go).

// The unit's version deadline and the overflow image's hold. The overflow row relies on the hold being clearly
// shorter than the deadline; it is the one row whose verdict depends on time.
const (
	sinsTVersionDeadlineSeconds = 5
	sinsTOverflowHoldSeconds    = 2
	// sinsTSilentHoldSeconds bounds an image that never answers; it is longer than the deadline.
	sinsTSilentHoldSeconds = 10
	// sinsTJoinBound bounds checkEnded's join once no child of this process is left: the join then only drains
	// what the image sent, and the bound only keeps a broken controller from holding the row.
	sinsTJoinBound = 10 * time.Second
)

// sinsTImageSpec is the plan the native controller gives an installer variant image when it is run.
type sinsTImageSpec struct {
	// Tag names the compiled variant (A, B, C, decoy), and the image's entries in entries().
	Tag string
	// Stdout is written once, as the answer, after the controller has recorded and acknowledged the image's READY.
	Stdout string
	// Exit is the exit status.
	Exit int
	// Witness marks an image that is still running when the installer must end it. A row that runs one calls
	// checkEnded right after the installer returned: on Linux it looks at the children of this process without
	// reaping, then it joins the image's control session and requires readiness and no natural completion. The end
	// of that session alone is not proof that the image process exited: a controller deadline or a protocol error
	// ends it too.
	Witness bool
	// HoldSeconds keeps the image after its answer for at most that long; when the hold runs out the image reports
	// its natural completion over its control session, which entries() lists as "<tag> completed". A kill during
	// the hold ends it without that report.
	HoldSeconds int
}

// sinsTDiagnostics is the one line an installer variant image writes to stderr. An installer that merged stderr
// into the answer would read it as part of the answer.
const sinsTDiagnostics = "fixture diagnostics\n"

// sinsTRelease is an installer variant image that answers version with one release line.
func sinsTRelease(tag, version string) sinsTImageSpec {
	return sinsTImageSpec{Tag: tag, Stdout: version + "\n"}
}

// sinsTFixture is one private home with a work directory for images, a per-trial native controller, and an
// execution log for descriptor-execution trailers, all below one root owned by the test row.
type sinsTFixture struct {
	t      *testing.T
	root   string
	home   string
	bin    string
	stable string
	work   string
	source string
	log    string
	token  string
	env    map[string]string
	ctrl   *gatewaytest.NativeInstallerController
}

func sinsTNativeHostEnv() gatewaytest.Environment {
	return gatewaytest.Environment{
		gatewaytest.NativeImageKey:           os.Getenv(gatewaytest.NativeImageKey),
		gatewaytest.NativeInstallerImagesKey: os.Getenv(gatewaytest.NativeInstallerImagesKey),
	}
}

func sinsTNewFixture(t *testing.T) *sinsTFixture {
	t.Helper()
	return sinsTNewFixtureAt(t, t.TempDir)
}

// sinsTNewFixtureAt builds the fixture below the root that newRoot returns. newRoot runs after the controller is
// prepared, where sinsTNewFixture has always created its root, so the order of the cleanups is unchanged.
func sinsTNewFixtureAt(t *testing.T, newRoot func() string) *sinsTFixture {
	t.Helper()
	t.Setenv(sinsTAmbient, "set")
	ctrl, err := gatewaytest.PrepareNativeInstaller(sinsTNativeHostEnv())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := ctrl.Close(); err != nil {
			t.Errorf("close native installer controller: %v", err)
		}
	})
	root := newRoot()
	f := &sinsTFixture{
		t:     t,
		root:  root,
		home:  filepath.Join(root, "home"),
		work:  filepath.Join(root, "work"),
		token: ctrl.Token(),
		ctrl:  ctrl,
	}
	f.bin = filepath.Join(f.home, ".claude", "claude-model-gateway", "bin")
	f.stable = filepath.Join(f.bin, "model-gateway")
	f.source = filepath.Join(f.work, "model-gateway")
	f.log = filepath.Join(f.work, "executions.log")
	f.env = map[string]string{"HOME": f.home}
	sinsTMkdir(t, f.home, 0o700)
	sinsTMkdir(t, f.work, 0o700)
	if capacity, probed := sinsTPipeCapacity(t); probed && capacity < sinsTImageOutputLimit {
		t.Fatalf("fixture precondition: pipe capacity %d bytes is below the image output limit %d", capacity, sinsTImageOutputLimit)
	}
	return f
}

func sinsTVariantForTag(t *testing.T, tag string) gatewaytest.NativeVariant {
	t.Helper()
	switch tag {
	case "A":
		return gatewaytest.NativeVariantA
	case "B":
		return gatewaytest.NativeVariantB
	case "C":
		return gatewaytest.NativeVariantC
	case "decoy":
		return gatewaytest.NativeVariantDecoy
	default:
		t.Fatalf("unsupported fixture image tag %q", tag)
		return 0
	}
}

func sinsTTagForVariant(v gatewaytest.NativeVariant) string {
	switch v {
	case gatewaytest.NativeVariantA:
		return "A"
	case gatewaytest.NativeVariantB:
		return "B"
	case gatewaytest.NativeVariantC:
		return "C"
	case gatewaytest.NativeVariantDecoy:
		return "decoy"
	default:
		return "unknown"
	}
}

func (f *sinsTFixture) registerSpec(spec sinsTImageSpec) {
	f.t.Helper()
	f.ctrl.SetPlan(sinsTVariantForTag(f.t, spec.Tag), gatewaytest.NativeInstallerPlan{
		Stdout:   []byte(spec.Stdout),
		ExitCode: uint8(spec.Exit),
		Hold:     time.Duration(spec.HoldSeconds) * time.Second,
	})
}

// imageBytes returns the signed native image bytes for spec.Tag. Two calls with the same tag produce equal bytes.
func (f *sinsTFixture) imageBytes(spec sinsTImageSpec) []byte {
	f.t.Helper()
	if planned := len(sinsTDiagnostics) + len(spec.Stdout); planned >= sinsTImageOutputLimit {
		f.t.Fatalf("image %s would write %d bytes to its pipes; the bound is %d", spec.Tag, planned, sinsTImageOutputLimit)
	}
	data, err := gatewaytest.NativeInstallerBytes(sinsTNativeHostEnv(), sinsTVariantForTag(f.t, spec.Tag))
	if err != nil {
		f.t.Fatal(err)
	}
	return data
}

// image writes the signed native variant binary into the work directory, configures its plan, and returns its path.
func (f *sinsTFixture) image(name string, spec sinsTImageSpec) string {
	f.t.Helper()
	f.registerSpec(spec)
	path := filepath.Join(f.work, name)
	sinsTWrite(f.t, path, f.imageBytes(spec), 0o755)
	return path
}

// placeStable places the signed native variant binary at the stable path and configures its plan.
func (f *sinsTFixture) placeStable(spec sinsTImageSpec) sinsTEntry {
	f.t.Helper()
	f.registerSpec(spec)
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

// entries returns the combined descriptor-execution log lines and controller-recorded events.
func (f *sinsTFixture) entries() []string {
	f.t.Helper()
	var lines []string
	data, err := os.ReadFile(f.log)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		f.t.Fatal(err)
	}
	if err == nil {
		if trimmed := strings.TrimSuffix(string(data), "\n"); trimmed != "" {
			lines = append(lines, strings.Split(trimmed, "\n")...)
		}
	}
	for _, ev := range f.ctrl.Events() {
		tag := sinsTTagForVariant(ev.Variant)
		if ev.Refusal != "" {
			lines = append(lines, tag+" "+ev.Refusal)
			continue
		}
		lines = append(lines, tag+" run")
		if ev.Completed {
			lines = append(lines, tag+" completed")
		}
	}
	return lines
}

// refusals returns every entry reporting an image or handshake refusal.
func (f *sinsTFixture) refusals() []string {
	f.t.Helper()
	var found []string
	for _, line := range f.entries() {
		if fields := strings.Fields(line); len(fields) == 2 && (strings.HasSuffix(fields[1], "-arguments") || strings.HasSuffix(fields[1], "-environment") || fields[1] == "unauthenticated") {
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

// checkRan requires an accepted run of the installer variant image tag and no refused run of any image.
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

// checkEnded is called right after the installer returned from running a witness image, an image that holds past
// the point where the installer must end it. In an isolated row, one without unrelated children, it first looks at
// the children of this process at once, without reaping or waiting: the installer reaps its version child before it
// returns, so any child still there, ended or running, fails the row. Then it joins the image's control sessions to
// their end, so that everything the image reported before it ended is recorded, and on that record requires that
// the image reached readiness and never recorded its natural completion: only an installer that did not end it lets
// the hold complete. Where the look showed that no child is left, the join is bounded by sinsTJoinBound. Otherwise
// (another platform, a row with other children, or a look that already failed) the end of the image's control
// session soon after the return is the only sign available that the image had ended by then, so the join is
// bounded by the same 100 ms window as before and fails the row when it expires. That sign is a proxy, not proof:
// a controller deadline or protocol error also ends a session, a kill inside the window looks the same as one
// before the return, and the image's reaping is not shown.
func (f *sinsTFixture) checkEnded(isolated bool) {
	f.t.Helper()
	state := sinsTChildUndecided
	if isolated {
		state = sinsTChildState(f.t)
	} else {
		f.t.Log("reaping is not looked at in a row with other children")
	}
	f.checkEndedObserved(state)
}

// checkEndedObserved is checkEnded for a look at the children that was already taken, right after the installer
// returned and before anything else was done, by whoever called the installer (sinsTChildUndecided when none was
// taken). It judges that look and then joins and judges the image's control sessions as checkEnded describes.
func (f *sinsTFixture) checkEndedObserved(state int) {
	f.t.Helper()
	switch state {
	case sinsTChildNone:
	case sinsTChildWaitable:
		f.t.Errorf("the installer returned without reaping its version child")
	case sinsTChildPending:
		f.t.Errorf("the installer returned while its version child was still running")
	default:
		f.t.Log("reaping is not decided here")
	}
	bound := 100 * time.Millisecond
	if state == sinsTChildNone {
		bound = sinsTJoinBound
	}
	ctx, cancel := context.WithTimeout(f.t.Context(), bound)
	defer cancel()
	events, err := f.ctrl.Drain(ctx)
	if err != nil {
		if state == sinsTChildNone {
			f.t.Errorf("the version child's control session never reached its end after no child was left: %v", err)
		} else {
			f.t.Errorf("the installer returned while its version child still held the witness open: %v", err)
		}
		return
	}
	ready, completed := 0, 0
	for _, ev := range events {
		if ev.Ready {
			ready++
		}
		if ev.Completed {
			completed++
		}
	}
	if ready == 0 {
		f.t.Errorf("witness never reported ready before installer returned (log %q)", f.entries())
	}
	if completed != 0 {
		f.t.Errorf("a witness image recorded its natural completion: the installer did not end it (log %q)", f.entries())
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
