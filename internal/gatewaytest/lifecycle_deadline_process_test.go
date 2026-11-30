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

//go:build process && linux

package gatewaytest_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

const (
	// lifTHelperName is the designated helper that waits for its parent's release.
	lifTHelperName = "lifecycle-release"
	// lifTReleaseAfter keeps the released helper waiting past the 30-second short-budget ceiling.
	lifTReleaseAfter = 31 * time.Second
	// lifTCeiling is the lifecycle fixture's fixed ceiling.
	lifTCeiling = 90 * time.Second
	// lifTMargin is the harness tolerance for a kill, the one-second wait delay and scheduling on a
	// loaded venue. It is not a property of the product.
	lifTMargin = 10 * time.Second
	// lifTStartWait bounds the wait for the helper's start line.
	lifTStartWait = 30 * time.Second
	// lifTHelperLifetime is the helper's own exit timer. It lies beyond the ceiling and its margin,
	// so it ends only a child that its launcher failed to stop and never decides a correct row.
	lifTHelperLifetime = 120 * time.Second
	// lifTSelfExitCode marks a helper that ended on its own exit timer.
	lifTSelfExitCode = 86
	lifTOutputCap    = 1 << 20
	lifTStderrCap    = 64 << 10

	// Every line of the helper's protocol starts with lifTLinePrefix; other output of the test binary is ignored.
	lifTLinePrefix   = "lifecycle "
	lifTStarted      = lifTLinePrefix + "started"
	lifTReleased     = lifTLinePrefix + "released"
	lifTStderrMarker = lifTLinePrefix + "standard-error"
	lifTAbsent       = "absent"
	lifTReleaseByte  = 'R'

	// lifTMarkerKey is an innocuous fixture-only variable set in the launcher's environment.
	lifTMarkerKey   = "GATEWAYTEST_LIFECYCLE_MARKER"
	lifTMarkerValue = "fixture-only"
	// lifTDecoyKey is set only in the command's own environment, which the launcher must replace.
	lifTDecoyKey   = "GATEWAYTEST_LIFECYCLE_DECOY"
	lifTDecoyValue = "command-only"
)

func lifTLine(kind, value string) string { return lifTLinePrefix + kind + " " + value }

func lifTLookup(key string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return lifTAbsent
}

// lifTWaitForRelease runs in the child. It reports the identity of its working directory and the two
// marker variables, writes a marker on standard error, reports its start, waits on standard input for
// the parent's single release byte and reports the release. Its arguments select nothing: no duration,
// program or shell text comes from them, and any argument fails the helper.
func lifTWaitForRelease(t testing.TB, args []string) {
	time.AfterFunc(lifTHelperLifetime, func() { os.Exit(lifTSelfExitCode) })
	cwd, err := os.Open(".")
	if err != nil {
		t.Fatal(err)
	}
	info, err := cwd.Stat()
	if err := errors.Join(err, cwd.Close()); err != nil {
		t.Fatal(err)
	}
	report := []string{
		lifTLine("cwd", lifTIdentity(info)),
		lifTLine("marker", lifTLookup(lifTMarkerKey)),
		lifTLine("decoy", lifTLookup(lifTDecoyKey)),
	}
	if _, err := os.Stderr.WriteString(lifTStderrMarker + "\n"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stdout.WriteString(strings.Join(append(report, lifTStarted), "\n") + "\n"); err != nil {
		t.Fatal(err)
	}
	if len(args) != 0 {
		t.Fatalf("lifecycle helper received arguments %q, want none", args)
	}
	var release [1]byte
	if n, err := os.Stdin.Read(release[:]); n != 1 || release[0] != lifTReleaseByte {
		t.Fatalf("lifecycle helper was not released: read %d bytes %q, err=%v", n, release[:n], err)
	}
	if _, err := os.Stdout.WriteString(lifTReleased + "\n"); err != nil {
		t.Fatal(err)
	}
}

type lifTMode int

const (
	// lifTRefuse expects the launcher to return before any process exists.
	lifTRefuse lifTMode = iota
	// lifTRelease releases the started helper after lifTReleaseAfter.
	lifTRelease
	// lifTExpire never releases the started helper.
	lifTExpire
	// lifTCancel cancels the command's own context as soon as the helper has started.
	lifTCancel
)

type lifTResult struct {
	err      error
	panicked any
	entered  time.Time // Taken in the launching goroutine immediately before the launcher call.
	at       time.Time
}

type lifTOutcome struct {
	lifTResult
	returned    bool
	elapsed     time.Duration // From the launcher's entry to its return.
	sinceCancel time.Duration // From the early cancellation to the launcher's return.
	lines       []string      // Protocol lines the child wrote on standard output, in order.
	stderr      string
}

// lifTCommand prepares the designated helper and returns the same dispatch bound to a context the row
// can cancel. It differs from the prepared command only in that context and in a decoy variable in its
// own environment. It also returns the identity of the prepared directory, read through a descriptor
// held from before the launch.
func lifTCommand(t *testing.T, env gatewaytest.Environment) (*exec.Cmd, context.CancelFunc, string) {
	t.Helper()
	prepared, err := env.HelperCommand(t, lifTHelperName)
	if err != nil {
		t.Fatal(err)
	}
	dir, err := os.Open(prepared.Dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	info, err := dir.Stat()
	if err != nil || !info.IsDir() {
		t.Fatalf("prepared directory: info=%v err=%v, want a directory", info, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, prepared.Path, prepared.Args[1:]...)
	cmd.Dir, cmd.WaitDelay, cmd.Err = prepared.Dir, prepared.WaitDelay, prepared.Err
	cmd.Env = []string{lifTDecoyKey + "=" + lifTDecoyValue}
	return cmd, cancel, lifTIdentity(info)
}

func lifTPipe(t *testing.T) (r, w *os.File) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = r.Close()
		_ = w.Close()
	})
	return r, w
}

// lifTReadLines keeps the protocol lines from the child's standard output and announces the first start line.
func lifTReadLines(r io.Reader, started chan<- struct{}) []string {
	lines := []string{}
	announced := false
	br := bufio.NewReader(io.LimitReader(r, lifTOutputCap))
	for {
		line, err := br.ReadString('\n')
		if text, complete := strings.CutSuffix(line, "\n"); complete && strings.HasPrefix(text, lifTLinePrefix) {
			lines = append(lines, text)
			if text == lifTStarted && !announced {
				announced = true
				close(started)
			}
		}
		if err != nil {
			break
		}
	}
	_, _ = io.Copy(io.Discard, r) // Keep a talkative child from blocking on a full pipe.
	return lines
}

func lifTReadText(r io.Reader) string {
	data, _ := io.ReadAll(io.LimitReader(r, lifTStderrCap))
	_, _ = io.Copy(io.Discard, r)
	return string(data)
}

// lifTJoin waits for a reader of a pipe the child shares. Closing the parent's read end only
// unblocks that reader; it never touches the process.
func lifTJoin[T any](t *testing.T, ch <-chan T, r *os.File, what string) T {
	t.Helper()
	timer := time.NewTimer(lifTMargin)
	defer timer.Stop()
	select {
	case v := <-ch:
		return v
	case <-timer.C:
		select {
		case v := <-ch:
			return v
		default:
		}
		t.Errorf("%s stayed open %v after the launcher returned: a process still holds it", what, lifTMargin)
		_ = r.Close()
		return <-ch
	}
}

// lifTRun launches cmd with fresh pipes for standard input (the one-shot release channel), standard
// output (the protocol lines) and standard error, drives the row's mode and joins every goroutine it
// started, except a launcher that never returns even after the command's own context is cancelled.
func lifTRun(t *testing.T, env gatewaytest.Environment, cmd *exec.Cmd, cancel context.CancelFunc, launch func(gatewaytest.Environment, *exec.Cmd) error, mode lifTMode) lifTOutcome {
	t.Helper()
	releaseR, releaseW := lifTPipe(t)
	outR, outW := lifTPipe(t)
	errR, errW := lifTPipe(t)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = releaseR, outW, errW
	if mode == lifTRefuse {
		// A wrongly launched helper reads end of input at once and fails instead of waiting.
		_ = releaseW.Close()
	}

	started := make(chan struct{})
	linesDone := make(chan []string, 1)
	go func() { linesDone <- lifTReadLines(outR, started) }()
	stderrDone := make(chan string, 1)
	go func() { stderrDone <- lifTReadText(errR) }()

	done := make(chan lifTResult, 1)
	begin := time.Now()
	go func() {
		var res lifTResult
		defer func() {
			res.panicked = recover()
			res.at = time.Now()
			done <- res
		}()
		res.entered = time.Now()
		res.err = launch(env, cmd)
	}()

	var out lifTOutcome
	startSeen := false
	startTimer := time.NewTimer(lifTStartWait)
	select {
	case <-started:
		startSeen = true
	case out.lifTResult = <-done:
		out.returned = true
	case <-startTimer.C:
		select {
		case out.lifTResult = <-done:
			out.returned = true
		case <-started:
			startSeen = true
		default:
			if mode != lifTRefuse {
				t.Errorf("no start line within %v; cancelling the command's own context", lifTStartWait)
			}
			cancel()
		}
	}
	startTimer.Stop()

	var cancelAt time.Time
	if !out.returned && startSeen {
		switch mode {
		case lifTRelease:
			releaseTimer := time.NewTimer(lifTReleaseAfter)
			select {
			case <-releaseTimer.C:
				if _, err := releaseW.Write([]byte{lifTReleaseByte}); err != nil {
					t.Errorf("release the helper: %v", err)
				}
				_ = releaseW.Close()
			case out.lifTResult = <-done:
				out.returned = true
			}
			releaseTimer.Stop()
		case lifTCancel:
			cancelAt = time.Now()
			cancel()
		case lifTRefuse, lifTExpire:
		}
	}

	if !out.returned {
		bound := lifTHelperLifetime + lifTMargin
		returnTimer := time.NewTimer(time.Until(begin.Add(bound)))
		select {
		case out.lifTResult = <-done:
			out.returned = true
		case <-returnTimer.C:
			select {
			case out.lifTResult = <-done:
				out.returned = true
			default:
				t.Errorf("launcher did not return within %v; cancelling the command's own context", bound)
				cancel()
				lastTimer := time.NewTimer(lifTMargin)
				select {
				case out.lifTResult = <-done:
					out.returned = true
				case <-lastTimer.C:
					select {
					case out.lifTResult = <-done:
						out.returned = true
					default:
					}
				}
				lastTimer.Stop()
			}
		}
		returnTimer.Stop()
	}

	_ = releaseW.Close()
	_ = releaseR.Close()
	_ = outW.Close()
	_ = errW.Close()
	if !out.returned {
		// The launcher may still use these pipes; leave them to cleanup and report what was seen so far.
		return out
	}
	out.elapsed = out.at.Sub(out.entered)
	if !cancelAt.IsZero() {
		out.sinceCancel = out.at.Sub(cancelAt)
	}
	out.lines = lifTJoin(t, linesDone, outR, "child standard output")
	out.stderr = lifTJoin(t, stderrDone, errR, "child standard error")
	return out
}

// lifTCopyExecutable copies an approved read-only source into a new file created relative to the held
// private directory dir, whose path is dirPath, and returns the copy's path. The source must be the
// object recorded before it was opened, a regular file, and exactly its recorded size; the copy reads
// at most that size plus one byte.
func lifTCopyExecutable(t *testing.T, src string, dir *os.Root, dirPath, name string) string {
	t.Helper()
	recorded, err := os.Stat(src)
	if err != nil {
		t.Fatal(err)
	}
	if !recorded.Mode().IsRegular() {
		t.Fatalf("copy source %q is %v, want a regular file", src, recorded.Mode())
	}
	in, err := os.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = in.Close() }()
	opened, err := in.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(recorded, opened) || !opened.Mode().IsRegular() || opened.Size() != recorded.Size() {
		t.Fatalf("copy source %q changed between record and open: recorded %v size %d, opened %v size %d", src, recorded.Mode(), recorded.Size(), opened.Mode(), opened.Size())
	}
	out, err := dir.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o700)
	if err != nil {
		t.Fatal(err)
	}
	copied, err := io.Copy(out, io.LimitReader(in, recorded.Size()+1))
	if err := errors.Join(err, out.Close()); err != nil {
		t.Fatal(err)
	}
	if copied != recorded.Size() {
		t.Fatalf("copied %d bytes from %q, want its recorded size %d", copied, src, recorded.Size())
	}
	return filepath.Join(dirPath, name)
}

// lifTOpenRoot opens a directory the test created and closes it at cleanup.
func lifTOpenRoot(t *testing.T, dir string) *os.Root {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return root
}

// lifTProtocolLines keeps the helper's protocol lines from text and ignores other diagnostics of the test binary.
func lifTProtocolLines(text string) []string {
	lines := []string{}
	for line := range strings.SplitSeq(text, "\n") {
		if strings.HasPrefix(line, lifTLinePrefix) {
			lines = append(lines, line)
		}
	}
	return lines
}

func TestLifecycleFixtureDeadline(t *testing.T) {
	lifecycle := func(env gatewaytest.Environment, cmd *exec.Cmd) error { return env.RunLifecycleFixture(cmd) }
	tests := map[string]struct {
		// plant changes the prepared helper command or its environment into the row's one refused input.
		plant     func(t *testing.T, env gatewaytest.Environment, cmd *exec.Cmd)
		launch    func(gatewaytest.Environment, *exec.Cmd) error
		mode      lifTMode
		wantLines []string // After the helper's report lines, which every started row expects.
	}{
		// Catches a launcher that keeps the 30-second short-budget ceiling, and one that hands the child
		// a standard input other than the caller's (the release never arrives).
		"success: helper released after 31 seconds finishes and is reaped": {
			launch: lifecycle, mode: lifTRelease, wantLines: []string{lifTStarted, lifTReleased},
		},
		// Catches a launcher without a ceiling, one whose ceiling is shorter than ninety seconds, and one
		// that stops the child at the ceiling without completing the command's wait.
		"error: helper never released is stopped at the 90-second ceiling and reaped": {
			launch: lifecycle, mode: lifTExpire, wantLines: []string{lifTStarted},
		},
		// Catches a launcher that runs the child detached from the command's own context, so that only
		// the ceiling stops it.
		"error: early cancellation stops the helper before the ceiling and reaps it": {
			launch: lifecycle, mode: lifTCancel, wantLines: []string{lifTStarted},
		},
		// Catches raising the shared short-budget ceiling instead of adding a separate lifecycle entry.
		"error: short-budget launcher refuses a 31-second budget before launch": {
			launch: func(env gatewaytest.Environment, cmd *exec.Cmd) error {
				return env.RunFixtureWithin(cmd, lifTReleaseAfter)
			},
			mode: lifTRefuse, wantLines: []string{},
		},
		// Catches accepting the helper dispatch by its prefix instead of comparing the whole argument vector.
		"error: argument after the designated helper is refused before launch": {
			plant: func(_ *testing.T, _ gatewaytest.Environment, cmd *exec.Cmd) {
				cmd.Args = append(cmd.Args, "31s")
			},
			launch: lifecycle, mode: lifTRefuse, wantLines: []string{},
		},
		// Catches accepting any registered no-argument helper instead of the one designated release helper.
		"error: another registered helper with no arguments is refused before launch": {
			plant: func(_ *testing.T, _ gatewaytest.Environment, cmd *exec.Cmd) {
				cmd.Args[len(cmd.Args)-1] = helperPrefix + "report-args9"
			},
			launch: lifecycle, mode: lifTRefuse, wantLines: []string{},
		},
		// Catches a launcher that skips the environment validation of the short-budget runner: without
		// the usage setting the fixture would report usage to the default collector.
		"error: environment without the usage setting is refused before launch": {
			plant: func(_ *testing.T, env gatewaytest.Environment, _ *exec.Cmd) {
				delete(env, fixtureUsageKey)
			},
			launch: lifecycle, mode: lifTRefuse, wantLines: []string{},
		},
		// Catches checking the argument vector without the executable's identity: a copy of the test
		// binary outside the sandbox is a host program, not the designated helper.
		"error: helper dispatch through a host program is refused before launch": {
			plant: func(t *testing.T, _ gatewaytest.Environment, cmd *exec.Cmd) {
				self, err := os.Executable()
				if err != nil {
					t.Fatal(err)
				}
				dir := t.TempDir()
				host := lifTCopyExecutable(t, self, lifTOpenRoot(t, dir), dir, "lifecycle-host-program")
				cmd.Path, cmd.Args[0] = host, host
			},
			launch: lifecycle, mode: lifTRefuse, wantLines: []string{},
		},
		// Catches reusing the short-budget rule that admits any executable inside the sandbox with any
		// arguments: a shell copied into the sandbox still may not run arbitrary text.
		"error: sandbox shell with arbitrary text is refused before launch": {
			plant: func(t *testing.T, env gatewaytest.Environment, cmd *exec.Cmd) {
				home := lifTOpenRoot(t, env["HOME"])
				if err := home.Mkdir("lifecycle-shell", 0o700); err != nil {
					t.Fatal(err)
				}
				shellDir, err := home.OpenRoot("lifecycle-shell")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = shellDir.Close() })
				shell := lifTCopyExecutable(t, "/bin/sh", shellDir, filepath.Join(env["HOME"], "lifecycle-shell"), "sh")
				cmd.Path, cmd.Args = shell, []string{shell, "-c", "echo " + lifTStarted}
			},
			launch: lifecycle, mode: lifTRefuse, wantLines: []string{},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			env := gatewaytest.NewEnv(t.TempDir(), nil, nil, nil)
			env[lifTMarkerKey] = lifTMarkerValue
			cmd, cancel, cwd := lifTCommand(t, env)
			if tt.plant != nil {
				tt.plant(t, env, cmd)
			}
			got := lifTRun(t, env, cmd, cancel, tt.launch, tt.mode)
			if got.panicked != nil {
				t.Fatalf("launcher panicked: %v", got.panicked)
			}
			if !got.returned {
				t.Fatal("launcher did not return; the command's own context was cancelled")
			}
			want := tt.wantLines
			if tt.mode != lifTRefuse {
				// The child runs in the prepared directory, sees the launcher's environment and not the
				// command's own, and reports before it starts waiting.
				want = append([]string{lifTLine("cwd", cwd), lifTLine("marker", lifTMarkerValue), lifTLine("decoy", lifTAbsent)}, want...)
				// Standard error carries exactly the helper's own marker: not discarded, and not a copy of standard output.
				if diff := gocmp.Diff([]string{lifTStderrMarker}, lifTProtocolLines(got.stderr)); diff != "" {
					t.Errorf("child protocol lines on standard error (-want +got):\n%s\nchild standard error:\n%s", diff, got.stderr)
				}
			}
			if diff := gocmp.Diff(want, got.lines); diff != "" {
				t.Errorf("child protocol lines on standard output (-want +got):\n%s\nlauncher error: %v\nchild standard error:\n%s", diff, got.err, got.stderr)
			}
			switch tt.mode {
			case lifTRefuse:
				if got.err == nil || cmd.Process != nil {
					t.Errorf("launch: error=%v process=%v, want a refusal before process creation", got.err, cmd.Process)
				}
			case lifTRelease:
				if got.err != nil || cmd.Process == nil || cmd.ProcessState == nil || !cmd.ProcessState.Success() {
					t.Errorf("launch: error=%v process=%v state=%v, want a started child reaped after its own successful exit", got.err, cmd.Process, cmd.ProcessState)
				}
			case lifTExpire, lifTCancel:
				if got.err == nil || cmd.Process == nil || cmd.ProcessState == nil || cmd.ProcessState.Success() || cmd.ProcessState.ExitCode() == lifTSelfExitCode {
					t.Errorf("launch: error=%v process=%v state=%v, want a started child stopped by its launcher and reaped", got.err, cmd.Process, cmd.ProcessState)
				}
			}
			switch tt.mode {
			case lifTExpire:
				if got.elapsed < lifTCeiling {
					t.Errorf("launch returned %v after the launcher's entry, before the fixed %v ceiling: the launcher's ceiling is shorter", got.elapsed, lifTCeiling)
				}
				if got.elapsed > lifTCeiling+lifTMargin {
					t.Errorf("launch returned %v after the launcher's entry, beyond the %v ceiling plus the %v harness margin: either the configured ceiling is longer or the host stalled this test; read the configured duration before counting this as a product fault", got.elapsed, lifTCeiling, lifTMargin)
				}
			case lifTCancel:
				if got.sinceCancel <= 0 || got.sinceCancel > lifTMargin {
					t.Errorf("launch returned %v after the cancellation, beyond the %v harness margin: either the launcher ignores the command's own context (it then returns near the %v ceiling) or the host stalled this test", got.sinceCancel, lifTMargin, lifTCeiling)
				}
			case lifTRefuse, lifTRelease:
			}
		})
	}
}
