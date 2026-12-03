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
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

func hostInstallerEnv(t *testing.T) Environment {
	t.Helper()
	return Environment{
		NativeImageKey:           os.Getenv(NativeImageKey),
		NativeInstallerImagesKey: os.Getenv(NativeInstallerImagesKey),
	}
}

func writeInstallerCopy(t *testing.T, dir, name string, data []byte) (string, *os.File, nativeFileIdentity) {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, data, 0o700); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	id, err := fileIdentity(f)
	if err != nil {
		t.Fatal(err)
	}
	return path, f, id
}

func runInstallerInvocation(t *testing.T, dir, binPath string, fd3 *os.File, args, env []string) (stdout, stderr string, exitCode int, sig syscall.Signal) {
	t.Helper()
	var outBuf, errBuf bytes.Buffer
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	cmd := &exec.Cmd{
		Path:   binPath,
		Args:   args,
		Dir:    dir,
		Env:    env,
		Stdout: &outBuf,
		Stderr: &errBuf,
	}
	if fd3 != nil {
		cmd.ExtraFiles = []*os.File{fd3}
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", binPath, err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	var waitErr error
	select {
	case waitErr = <-done:
	case <-ctx.Done():
		_ = cmd.Process.Kill()
		waitErr = <-done
		t.Fatalf("timed out waiting for %s: %v", binPath, waitErr)
	}
	if waitErr != nil {
		exitErr, ok := errors.AsType[*exec.ExitError](waitErr)
		if !ok {
			t.Fatalf("unexpected wait error for %s: %v", binPath, waitErr)
		}
		if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok {
			if ws.Signaled() {
				sig = ws.Signal()
			}
			exitCode = ws.ExitStatus()
		}
	}
	return outBuf.String(), errBuf.String(), exitCode, sig
}

func TestNativeInstallerVariants(t *testing.T) {
	env := hostInstallerEnv(t)
	variants := []NativeVariant{NativeVariantA, NativeVariantB, NativeVariantC, NativeVariantDecoy}
	seen := make(map[string]NativeVariant, len(variants))
	for _, v := range variants {
		b1, err := NativeInstallerBytes(env, v)
		if err != nil {
			t.Fatalf("NativeInstallerBytes(%d) = %v", v, err)
		}
		b2, err := NativeInstallerBytes(env, v)
		if err != nil {
			t.Fatalf("second NativeInstallerBytes(%d) = %v", v, err)
		}
		if !bytes.Equal(b1, b2) {
			t.Fatalf("NativeInstallerBytes(%d) returned differing bytes on repeat read", v)
		}
		key := string(b1)
		if prev, dup := seen[key]; dup {
			t.Fatalf("variant %d and variant %d produced identical binaries", prev, v)
		}
		seen[key] = v
	}
	for _, bad := range []NativeVariant{0, 5} {
		if _, err := NativeInstallerBytes(env, bad); !errors.Is(err, ErrNativeImage) {
			t.Errorf("NativeInstallerBytes(%d) = %v; want ErrNativeImage", bad, err)
		}
	}
	if _, err := NativeInstallerBytes(Environment{}, NativeVariantA); !errors.Is(err, ErrNativeImage) {
		t.Errorf("NativeInstallerBytes(empty) = %v; want ErrNativeImage", err)
	}
}

func TestNativeInstallerProtocol(t *testing.T) {
	env := hostInstallerEnv(t)
	cases := map[string]struct {
		variant NativeVariant
		name    string
		plan    NativeInstallerPlan
	}{
		"variant A simple release": {
			variant: NativeVariantA,
			name:    ".model-gateway-stage-a",
			plan:    NativeInstallerPlan{Stdout: []byte("1.0.0\n")},
		},
		"variant B 4096 bytes": {
			variant: NativeVariantB,
			name:    "model-gateway",
			plan:    NativeInstallerPlan{Stdout: append(bytes.Repeat([]byte{'b'}, 4095), '\n')},
		},
		"variant C 8192 bytes multi-frame and nonzero exit": {
			variant: NativeVariantC,
			name:    "leaf",
			plan:    NativeInstallerPlan{Stdout: bytes.Repeat([]byte{'c'}, 8192), ExitCode: 2},
		},
		"variant decoy empty stdout without diagnostics": {
			variant: NativeVariantDecoy,
			name:    "decoy-copy",
			plan:    NativeInstallerPlan{ExitCode: 0, NoDiag: true},
		},
		"variant B raw CRLF preserved": {
			variant: NativeVariantB,
			name:    ".stage-crlf",
			plan:    NativeInstallerPlan{Stdout: []byte("2.0.0\r\n")},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctrl, err := PrepareNativeInstaller(env)
			if err != nil {
				t.Fatalf("PrepareNativeInstaller: %v", err)
			}
			defer func() {
				if err := ctrl.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			}()
			ctrl.SetPlan(tc.variant, tc.plan)

			work := t.TempDir()
			if err := os.Chmod(work, 0o700); err != nil {
				t.Fatal(err)
			}
			data, err := NativeInstallerBytes(env, tc.variant)
			if err != nil {
				t.Fatal(err)
			}
			binPath, fd3, id := writeInstallerCopy(t, work, tc.name, data)
			inherited, err := NativeParentNonCLOEXECFDs(4)
			if err != nil {
				t.Fatalf("NativeParentNonCLOEXECFDs: %v", err)
			}
			dirInfo, err := os.Stat(work)
			if err != nil {
				t.Fatal(err)
			}
			dirID, ok := identityOf(dirInfo)
			if !ok {
				t.Fatal("missing directory identity")
			}

			stdout, stderr, code, sig := runInstallerInvocation(t, work, binPath, fd3, []string{"model-gateway", "version"}, []string{NativeInstallerTokenKey + "=" + ctrl.Token()})
			if sig != 0 || code != int(tc.plan.ExitCode) {
				t.Fatalf("exit = (%d, sig %v); want (%d, 0)", code, sig, tc.plan.ExitCode)
			}
			if stdout != string(tc.plan.Stdout) {
				t.Errorf("stdout len=%d; want len=%d", len(stdout), len(tc.plan.Stdout))
			}
			wantErr := "fixture diagnostics\n"
			if tc.plan.NoDiag {
				wantErr = ""
			}
			if stderr != wantErr {
				t.Errorf("stderr = %q; want %q", stderr, wantErr)
			}
			if fails := ctrl.Failures(); len(fails) != 0 {
				t.Errorf("unexpected controller failures: %v", fails)
			}
			events := ctrl.Events()
			if len(events) != 1 {
				t.Fatalf("events count = %d; want 1", len(events))
			}
			ev := events[0]
			if ev.Variant != tc.variant || ev.Refusal != "" || !ev.ArgsOK || ev.AmbientSet {
				t.Errorf("unexpected invocation header: %+v", ev)
			}
			if !ev.HasFD3 || ev.FD3Dev != id.dev || ev.FD3Ino != id.ino {
				t.Errorf("fd3 = (%v %d:%d); want (%d:%d)", ev.HasFD3, ev.FD3Dev, ev.FD3Ino, id.dev, id.ino)
			}
			if !ev.HasExe || ev.ExeDev != id.dev || ev.ExeIno != id.ino {
				t.Errorf("exe = (%v %d:%d); want (%d:%d)", ev.HasExe, ev.ExeDev, ev.ExeIno, id.dev, id.ino)
			}
			if !ev.HasCwd || ev.CwdMode != 0o700 || ev.CwdUID != uint32(os.Geteuid()) || ev.CwdDev != dirID.dev || ev.CwdIno != dirID.ino {
				t.Errorf("cwd = %+v; want mode 0700 uid %d dir %d:%d", ev, os.Geteuid(), dirID.dev, dirID.ino)
			}
			if err := NativeCheckOpenFDs(ev.OpenFDs, ev.FDOverflow, inherited); err != nil {
				t.Errorf("unexpected open descriptors: %v", err)
			}
			if !ev.Ready || !ev.Printed || !ev.Ended || ev.Completed {
				t.Errorf("lifecycle flags = (ready=%v printed=%v ended=%v completed=%v)", ev.Ready, ev.Printed, ev.Ended, ev.Completed)
			}
		})
	}
}

func TestNativeInstallerRefusals(t *testing.T) {
	env := hostInstallerEnv(t)
	ctrl, err := PrepareNativeInstaller(env)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ctrl.Close() }()
	ctrl.SetPlan(NativeVariantB, NativeInstallerPlan{Stdout: []byte("2.0.0\n")})

	work := t.TempDir()
	data, err := NativeInstallerBytes(env, NativeVariantB)
	if err != nil {
		t.Fatal(err)
	}
	binPath, fd3, _ := writeInstallerCopy(t, work, "model-gateway", data)

	t.Run("refused-arguments", func(t *testing.T) {
		for _, argv := range [][]string{{"model-gateway"}, {"model-gateway", "--version"}, {"model-gateway", "version", "extra"}} {
			stdout, stderr, code, _ := runInstallerInvocation(t, work, binPath, fd3, argv, []string{NativeInstallerTokenKey + "=" + ctrl.Token()})
			if code != 3 || stdout != "" || stderr != "" {
				t.Errorf("argv=%q -> exit=%d out=%q err=%q; want exit=3 empty output", argv, code, stdout, stderr)
			}
		}
		events := ctrl.Events()
		if len(events) != 3 {
			t.Fatalf("events = %d; want 3", len(events))
		}
		for i, ev := range events {
			if ev.Refusal != "refused-arguments" || ev.ArgsOK {
				t.Errorf("event[%d] = %+v; want refused-arguments", i, ev)
			}
		}
	})

	t.Run("ambient-environment", func(t *testing.T) {
		stdout, stderr, code, _ := runInstallerInvocation(t, work, binPath, fd3, []string{"model-gateway", "version"}, []string{
			NativeInstallerTokenKey + "=" + ctrl.Token(),
			"SINST_AMBIENT_SENTINEL=1",
		})
		if code != 4 || stdout != "" || stderr != "" {
			t.Errorf("ambient env -> exit=%d out=%q err=%q; want exit=4 empty output", code, stdout, stderr)
		}
		events := ctrl.Events()
		last := events[len(events)-1]
		if last.Refusal != "ambient-environment" || !last.AmbientSet {
			t.Errorf("last event = %+v; want ambient-environment", last)
		}
	})

	t.Run("missing-token-unadmitted", func(t *testing.T) {
		stdout, stderr, code, _ := runInstallerInvocation(t, work, binPath, fd3, []string{"model-gateway", "version"}, []string{})
		if code != 64 || stdout != "" || stderr != "" {
			t.Errorf("missing token -> exit=%d out=%q err=%q; want exit=64", code, stdout, stderr)
		}
	})

	t.Run("wrong-capability", func(t *testing.T) {
		parts := strings.Split(ctrl.Token(), ".")
		badToken := parts[0] + "." + parts[1] + "." + strings.Repeat("0", 32)
		stdout, stderr, code, _ := runInstallerInvocation(t, work, binPath, fd3, []string{"model-gateway", "version"}, []string{
			NativeInstallerTokenKey + "=" + badToken,
		})
		if code == 0 || stdout != "" || stderr != "" {
			t.Errorf("wrong cap -> exit=%d out=%q err=%q; want nonzero empty", code, stdout, stderr)
		}
		events := ctrl.Events()
		last := events[len(events)-1]
		if last.Refusal != "unauthenticated" {
			t.Errorf("last event = %+v; want unauthenticated", last)
		}
	})

	t.Run("rejects-unrelated-parent", func(t *testing.T) {
		if err := verifyInstallerChildPID(os.Getppid(), false); err == nil {
			t.Errorf("verifyInstallerChildPID(ppid) succeeded; want refusal")
		}
		if err := verifyInstallerChildPID(os.Getppid(), true); err == nil {
			t.Errorf("verifyInstallerChildPID(ppid, allowHelper=true) succeeded; want refusal")
		}
	})
}

func TestNativeInstallerHoldAndWitness(t *testing.T) {
	env := hostInstallerEnv(t)
	work := t.TempDir()
	data, err := NativeInstallerBytes(env, NativeVariantA)
	if err != nil {
		t.Fatal(err)
	}
	binPath, fd3, _ := writeInstallerCopy(t, work, "hold-image", data)

	t.Run("natural-hold-completion", func(t *testing.T) {
		ctrl, err := PrepareNativeInstaller(env)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ctrl.Close() }()
		ctrl.SetPlan(NativeVariantA, NativeInstallerPlan{
			Stdout: []byte("1.0.0\n"),
			Hold:   150 * time.Millisecond,
		})
		stdout, _, code, _ := runInstallerInvocation(t, work, binPath, fd3, []string{"model-gateway", "version"}, []string{NativeInstallerTokenKey + "=" + ctrl.Token()})
		if code != 0 || stdout != "1.0.0\n" {
			t.Fatalf("exit=%d stdout=%q; want 0, 1.0.0\\n", code, stdout)
		}
		ready, endedAll := ctrl.CheckEnded(100 * time.Millisecond)
		if ready != 1 || !endedAll {
			t.Errorf("CheckEnded = (%d, %v); want (1, true)", ready, endedAll)
		}
		ev := ctrl.Events()[0]
		if !ev.Ready || !ev.Printed || !ev.Completed || !ev.Ended {
			t.Errorf("event = %+v; want Completed and Ended", ev)
		}
	})

	t.Run("killed-during-hold", func(t *testing.T) {
		ctrl, err := PrepareNativeInstaller(env)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ctrl.Close() }()
		ctrl.SetPlan(NativeVariantA, NativeInstallerPlan{
			Hold: 10 * time.Second,
		})

		var outBuf, errBuf bytes.Buffer
		cmd := &exec.Cmd{
			Path:       binPath,
			Args:       []string{"model-gateway", "version"},
			Dir:        work,
			Env:        []string{NativeInstallerTokenKey + "=" + ctrl.Token()},
			Stdout:     &outBuf,
			Stderr:     &errBuf,
			ExtraFiles: []*os.File{fd3},
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if evs := ctrl.Events(); len(evs) == 1 && evs[0].Ready {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		readyBeforeKill, endedBeforeKill := ctrl.CheckEnded(5 * time.Millisecond)
		if readyBeforeKill != 1 || endedBeforeKill {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
			t.Fatalf("before kill CheckEnded = (%d, %v); want (1, false)", readyBeforeKill, endedBeforeKill)
		}
		if err := cmd.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		_ = cmd.Wait()
		readyAfterKill, endedAfterKill := ctrl.CheckEnded(100 * time.Millisecond)
		if readyAfterKill != 1 || !endedAfterKill {
			t.Errorf("after kill CheckEnded = (%d, %v); want (1, true)", readyAfterKill, endedAfterKill)
		}
		if ev := ctrl.Events()[0]; ev.Completed {
			t.Errorf("killed child unexpectedly marked Completed")
		}
	})
}

// installerVersionLimit is the installer's bound on a version answer: it ends a child that writes more at once, and
// that answer is not verified.
const installerVersionLimit = 4096

// installerRowDeadline bounds every wait of one row below: the controller reading a held frame, the child's result
// and every join. t.Context() alone is canceled only when the row's cleanup starts, so it bounds nothing in the row.
const installerRowDeadline = 30 * time.Second

// readyHeldWindow is how long a row keeps the controller stopped between reading READY and recording it while it
// watches the child. It is a finite window: a fixture that writes without waiting for the acknowledgement turns the
// row red only when the child is scheduled and writes within it, so such a red is qualified by load; a fixture that
// waits for the acknowledgement writes nothing in it, however long it is, so it can never be red by it. A fixture
// that gives up waiting after this long or longer is not detected. It stays well below the installer's five-second
// version deadline.
const readyHeldWindow = time.Second

// drainProbe bounds a join that is expected not to end because a session is held. No length of it lets a correct
// join end while the session is held, so it decides nothing by timing; it only bounds the probe.
const drainProbe = 200 * time.Millisecond

// installerRowContext returns the row's own deadline, canceled at the row's end at the latest.
func installerRowContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), installerRowDeadline)
	t.Cleanup(cancel)
	return ctx
}

// holdInstallerAt makes every session of c stop after it read a frame with opcode op and before it records it,
// until release is called. reached is closed when a session first stops there. release is also registered as a
// cleanup; a row registers the controller's Close before calling this, so that release runs first. The controller
// also ends the hold at Close and at the session's own deadline, so a forgotten release cannot hold it forever.
func holdInstallerAt(t *testing.T, c *NativeInstallerController, op byte) (reached <-chan struct{}, release func()) {
	t.Helper()
	reached, _, release = c.holdBefore(op)
	t.Cleanup(release)
	return reached, release
}

// installerConsumerResult is how a consumer that applies the installer's rule to one child ended.
type installerConsumerResult struct {
	// Stdout is what the consumer read, at most installerVersionLimit+1 bytes.
	Stdout []byte
	// Overflow means the child wrote more than installerVersionLimit bytes and was killed for it.
	Overflow bool
	// Unverified means the answer is not accepted: an overflow, a signal or a nonzero exit.
	Unverified bool
	// Exit is the exit status, -1 when a signal ended the child.
	Exit int
	// Signal is the signal that ended the child, 0 when it exited.
	Signal syscall.Signal
}

// installerConsumer runs one installer variant child under the installer's rule for its version child: its stdout
// is a pipe read up to installerVersionLimit+1 bytes, the child is killed as soon as the answer overflows, and it is
// reaped before the result is published. It is the rows' own reader for fixture protocol controls, not the
// installer: what it reports is evidence about the fixture, never about Install.
type installerConsumer struct {
	cmd    *exec.Cmd
	first  chan struct{} // closed at the first byte the child writes to stdout
	done   chan struct{} // closed once the child was reaped and res is set
	res    installerConsumerResult
	resErr error
}

// startInstallerConsumer starts binPath with token and registers a cleanup that kills a child still running and
// joins the consumer.
func startInstallerConsumer(t *testing.T, dir, binPath string, fd3 *os.File, token string) *installerConsumer {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	c := &installerConsumer{
		cmd: &exec.Cmd{
			Path:       binPath,
			Args:       []string{"model-gateway", "version"},
			Dir:        dir,
			Env:        []string{NativeInstallerTokenKey + "=" + token},
			Stdout:     w,
			ExtraFiles: []*os.File{fd3},
		},
		first: make(chan struct{}),
		done:  make(chan struct{}),
	}
	startErr := c.cmd.Start()
	// The parent's write end is closed on every path, so that the child's end is the pipe's only writer.
	if err := w.Close(); err != nil && startErr == nil {
		startErr = err
	}
	if startErr != nil {
		_ = r.Close()
		if c.cmd.Process != nil {
			_ = c.cmd.Process.Kill()
			_ = c.cmd.Wait()
		}
		t.Fatalf("start %s: %v", binPath, startErr)
	}
	go c.run(r)
	t.Cleanup(func() {
		select {
		case <-c.done:
		default:
			// The consumer has not reaped the child yet; ending it ends its stdout, and the consumer then reaps it.
			_ = c.cmd.Process.Kill()
		}
		<-c.done
	})
	return c
}

func (c *installerConsumer) run(r *os.File) {
	defer close(c.done)
	var out []byte
	chunk := make([]byte, installerVersionLimit+1)
	limited := io.LimitReader(r, installerVersionLimit+1)
	var readErr error
	for {
		n, err := limited.Read(chunk)
		if n > 0 && len(out) == 0 {
			close(c.first)
		}
		out = append(out, chunk[:n]...)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				readErr = err
			}
			break
		}
	}
	overflow := len(out) > installerVersionLimit
	var killErr error
	if overflow {
		killErr = c.cmd.Process.Kill()
	}
	waitErr := c.cmd.Wait()
	_ = r.Close()
	if c.cmd.ProcessState == nil {
		c.res, c.resErr = installerConsumerResult{Stdout: out, Overflow: overflow}, errors.Join(readErr, killErr, waitErr)
		return
	}
	res := installerConsumerResult{Stdout: out, Overflow: overflow, Exit: c.cmd.ProcessState.ExitCode()}
	if ws, ok := c.cmd.ProcessState.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		res.Signal = ws.Signal()
	}
	res.Unverified = overflow || res.Signal != 0 || res.Exit != 0
	if _, isExit := errors.AsType[*exec.ExitError](waitErr); waitErr != nil && !isExit {
		readErr = errors.Join(readErr, waitErr)
	}
	c.res, c.resErr = res, errors.Join(readErr, killErr)
}

// result waits until the consumer has reaped the child, or ctx ends.
func (c *installerConsumer) result(ctx context.Context) (installerConsumerResult, error) {
	select {
	case <-c.done:
		return c.res, c.resErr
	case <-ctx.Done():
		return installerConsumerResult{}, fmt.Errorf("the consumer has not reaped its child: %w", context.Cause(ctx))
	}
}

// stop kills the child if the consumer has not reaped it yet, and returns the result once it has, or when ctx ends.
func (c *installerConsumer) stop(ctx context.Context) (installerConsumerResult, error) {
	select {
	case <-c.done:
	default:
		_ = c.cmd.Process.Kill()
	}
	return c.result(ctx)
}

// awaitHeld waits until a session stopped at its held frame, failing the row if the child ended first or the row's
// deadline passed.
func awaitHeld(t *testing.T, ctx context.Context, reached <-chan struct{}, child *installerConsumer) {
	t.Helper()
	select {
	case <-reached:
	case <-child.done:
		t.Fatalf("the child ended before the controller read the held frame: %+v %v", child.res, child.resErr)
	case <-ctx.Done():
		t.Fatalf("row deadline: the controller never read the held frame: %v", context.Cause(ctx))
	}
}

// installerLifecycle is the part of a NativeInstallerEvent a lifecycle row decides.
type installerLifecycle struct {
	Ready, Printed, Completed, Ended bool
}

func lifecycleOf(ev NativeInstallerEvent) installerLifecycle {
	return installerLifecycle{Ready: ev.Ready, Printed: ev.Printed, Completed: ev.Completed, Ended: ev.Ended}
}

// TestNativeInstallerOutputFollowsRecordedReady is a fixture protocol control, not evidence about Install: the
// gated row through the real installer is TestInstallVersionOverflowAfterRecordedReady in internal/selfinstall. It
// stops the controller after it read READY and before it records it, runs the child under the rows' own consumer,
// and requires that while the controller is stopped the child writes nothing to stdout and no result exists. After
// the release the overflow row must end with an overflow kill and the child reaped by the consumer, READY recorded
// and no natural completion, and the release row with the exact answer of a child that exited by itself. A stdout
// byte or a result inside readyHeldWindow is a witnessed failure; the window's end is the passing outcome, and the
// row's deadline is a failure of its own.
func TestNativeInstallerOutputFollowsRecordedReady(t *testing.T) {
	env := hostInstallerEnv(t)
	tests := map[string]struct {
		plan NativeInstallerPlan
		want installerConsumerResult
		// wantLifecycle is compared after the join, for the flags the row decides: a killed child may or may not
		// have sent PRINTED before the kill arrived, and Ended is the controller's own bookkeeping after a frame,
		// so a row leaves out of the comparison what it does not decide.
		wantLifecycle  installerLifecycle
		printedDecided bool
		endedDecided   bool
	}{
		"error: overflow from a child that keeps running": {
			plan: NativeInstallerPlan{Stdout: bytes.Repeat([]byte{'a'}, 2*installerVersionLimit), Hold: 2 * time.Second},
			want: installerConsumerResult{
				Stdout:     bytes.Repeat([]byte{'a'}, installerVersionLimit+1),
				Overflow:   true,
				Unverified: true,
				Exit:       -1,
				Signal:     syscall.SIGKILL,
			},
			wantLifecycle: installerLifecycle{Ready: true},
		},
		"success: release line from a child that exits": {
			plan:           NativeInstallerPlan{Stdout: []byte("1.0.0\n")},
			want:           installerConsumerResult{Stdout: []byte("1.0.0\n")},
			wantLifecycle:  installerLifecycle{Ready: true, Printed: true, Ended: true},
			printedDecided: true,
			endedDecided:   true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ctx := installerRowContext(t)
			ctrl, err := PrepareNativeInstaller(env)
			if err != nil {
				t.Fatalf("PrepareNativeInstaller: %v", err)
			}
			t.Cleanup(func() {
				if err := ctrl.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			})
			ctrl.SetPlan(NativeVariantB, tt.plan)
			reached, release := holdInstallerAt(t, ctrl, nativeOpReady)

			work := t.TempDir()
			data, err := NativeInstallerBytes(env, NativeVariantB)
			if err != nil {
				t.Fatal(err)
			}
			binPath, fd3, _ := writeInstallerCopy(t, work, "model-gateway", data)
			child := startInstallerConsumer(t, work, binPath, fd3, ctrl.Token())
			awaitHeld(t, ctx, reached, child)

			held := time.NewTimer(readyHeldWindow)
			defer held.Stop()
			var witnessed string
			select {
			case <-child.first:
				witnessed = "stdout"
			case <-child.done:
				witnessed = "result"
			case <-held.C:
				// An event that is ready when the window ends was witnessed inside it.
				select {
				case <-child.first:
					witnessed = "stdout"
				case <-child.done:
					witnessed = "result"
				default:
				}
			case <-ctx.Done():
				t.Fatalf("row deadline while the controller held READY: %v", context.Cause(ctx))
			}
			switch witnessed {
			case "stdout":
				t.Errorf("the child wrote to stdout while the controller had not recorded its READY")
			case "result":
				t.Errorf("a result was returned while the controller had not recorded READY: %+v %v", child.res, child.resErr)
			}
			if evs := ctrl.Events(); len(evs) != 1 || evs[0].Ready {
				t.Errorf("events while held = %+v; want one session with READY not recorded", evs)
			}

			release()
			got, err := child.result(ctx)
			if err != nil {
				t.Errorf("consumer: %v", err)
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("consumer result (-want +got):\n%s", diff)
			}

			events, err := ctrl.Drain(ctx)
			if err != nil {
				t.Fatalf("Drain: %v", err)
			}
			if len(events) != 1 {
				t.Fatalf("events = %+v; want one session", events)
			}
			gotLifecycle := lifecycleOf(events[0])
			if !tt.printedDecided {
				gotLifecycle.Printed = false
			}
			if !tt.endedDecided {
				gotLifecycle.Ended = false
			}
			if diff := gocmp.Diff(tt.wantLifecycle, gotLifecycle); diff != "" {
				t.Errorf("lifecycle after the join (-want +got):\n%s", diff)
			}
			if fails := ctrl.Failures(); len(fails) != 0 {
				t.Errorf("unexpected controller failures: %v", fails)
			}
		})
	}
}

// TestNativeInstallerDrain stops the controller after it read a frame and before it records it, then kills and reaps
// the child, so that the frame was sent by a child that has ended and is still unrecorded. While the session is held
// the join must not end, whatever the session's readiness; once released, the joined events must hold the frame.
func TestNativeInstallerDrain(t *testing.T) {
	env := hostInstallerEnv(t)
	tests := map[string]struct {
		op            byte
		plan          NativeInstallerPlan
		wantLifecycle installerLifecycle
	}{
		"success: a completion read before the child was killed is in the joined events": {
			op:            nativeOpCompleted,
			plan:          NativeInstallerPlan{Stdout: []byte("1.0.0\n"), Hold: time.Millisecond},
			wantLifecycle: installerLifecycle{Ready: true, Printed: true, Completed: true},
		},
		"success: a READY read before the child was killed is in the joined events": {
			op:            nativeOpReady,
			plan:          NativeInstallerPlan{Stdout: []byte("1.0.0\n")},
			wantLifecycle: installerLifecycle{Ready: true},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ctx := installerRowContext(t)
			ctrl, err := PrepareNativeInstaller(env)
			if err != nil {
				t.Fatalf("PrepareNativeInstaller: %v", err)
			}
			t.Cleanup(func() {
				if err := ctrl.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			})
			ctrl.SetPlan(NativeVariantA, tt.plan)
			reached, release := holdInstallerAt(t, ctrl, tt.op)

			work := t.TempDir()
			data, err := NativeInstallerBytes(env, NativeVariantA)
			if err != nil {
				t.Fatal(err)
			}
			binPath, fd3, _ := writeInstallerCopy(t, work, "model-gateway", data)
			child := startInstallerConsumer(t, work, binPath, fd3, ctrl.Token())
			awaitHeld(t, ctx, reached, child)

			// The child waits for the controller's next frame, which the held session cannot send: only the kill
			// ends it.
			res, err := child.stop(ctx)
			if err != nil {
				t.Errorf("consumer: %v", err)
			}
			if res.Signal != syscall.SIGKILL {
				t.Errorf("the child ended with %+v before it was killed; want it ended by SIGKILL", res)
			}

			probe, cancel := context.WithTimeout(ctx, drainProbe)
			defer cancel()
			if events, err := ctrl.Drain(probe); !errors.Is(err, context.DeadlineExceeded) || events != nil {
				t.Errorf("Drain while the session is held = %+v, %v; want no events and %v", events, err, context.DeadlineExceeded)
			}

			release()
			events, err := ctrl.Drain(ctx)
			if err != nil {
				t.Fatalf("Drain: %v", err)
			}
			if len(events) != 1 {
				t.Fatalf("events = %+v; want one session", events)
			}
			got := lifecycleOf(events[0])
			// Ended reports how the controller left the session after the frame, not what the child did, and is not
			// decided here.
			got.Ended = false
			if diff := gocmp.Diff(tt.wantLifecycle, got); diff != "" {
				t.Errorf("lifecycle after the join (-want +got):\n%s", diff)
			}
		})
	}
}

// TestNativeInstallerDrainCut holds a first session after it read COMPLETED, so that a join taken then blocks on it,
// and records a second session while that join waits. The join must return the events of exactly the sessions it
// joined: the first, completed once released, and not the second, which it neither waited for nor took.
func TestNativeInstallerDrainCut(t *testing.T) {
	env := hostInstallerEnv(t)
	tests := map[string]struct {
		heldPlan, laterPlan NativeInstallerPlan
		want                []NativeVariant
		wantLifecycle       installerLifecycle
	}{
		"success: a session recorded while the join waits is not in the joined events": {
			heldPlan:      NativeInstallerPlan{Stdout: []byte("1.0.0\n"), Hold: time.Millisecond},
			laterPlan:     NativeInstallerPlan{Stdout: []byte("2.0.0\n")},
			want:          []NativeVariant{NativeVariantA},
			wantLifecycle: installerLifecycle{Ready: true, Printed: true, Completed: true, Ended: true},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ctx := installerRowContext(t)
			ctrl, err := PrepareNativeInstaller(env)
			if err != nil {
				t.Fatalf("PrepareNativeInstaller: %v", err)
			}
			t.Cleanup(func() {
				if err := ctrl.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			})
			ctrl.SetPlan(NativeVariantA, tt.heldPlan)
			ctrl.SetPlan(NativeVariantB, tt.laterPlan)
			cut := make(chan struct{})
			ctrl.mu.Lock()
			ctrl.afterCut = sync.OnceFunc(func() { close(cut) })
			ctrl.mu.Unlock()

			work := t.TempDir()
			images := make(map[NativeVariant]string, 2)
			fds := make(map[NativeVariant]*os.File, 2)
			for v, file := range map[NativeVariant]string{NativeVariantA: "held", NativeVariantB: "later"} {
				data, err := NativeInstallerBytes(env, v)
				if err != nil {
					t.Fatal(err)
				}
				images[v], fds[v], _ = writeInstallerCopy(t, work, file, data)
			}

			// The release is registered before the join's own cleanup, so that it runs after it: the join's
			// cleanup releases first and then waits for the join.
			reached, release := holdInstallerAt(t, ctrl, nativeOpCompleted)
			held := startInstallerConsumer(t, work, images[NativeVariantA], fds[NativeVariantA], ctrl.Token())
			awaitHeld(t, ctx, reached, held)

			type joined struct {
				events []NativeInstallerEvent
				err    error
			}
			joinDone := make(chan joined, 1)
			joinEnded := make(chan struct{})
			go func() {
				defer close(joinEnded)
				events, err := ctrl.Drain(ctx)
				joinDone <- joined{events, err}
			}()
			t.Cleanup(func() {
				release()
				<-joinEnded
			})
			select {
			case <-cut:
			case <-ctx.Done():
				t.Fatalf("row deadline: the join never took its sessions: %v", context.Cause(ctx))
			}

			// The later child exits only after the controller answered its DONE, so its session is recorded by then.
			later := startInstallerConsumer(t, work, images[NativeVariantB], fds[NativeVariantB], ctrl.Token())
			if res, err := later.result(ctx); err != nil || res.Exit != 0 || !bytes.Equal(res.Stdout, []byte("2.0.0\n")) {
				t.Fatalf("later child = %+v, %v; want exit 0 with its answer", res, err)
			}
			if all := ctrl.Events(); len(all) != 2 {
				t.Fatalf("sessions recorded while the join waits = %+v; want the held one and the later one", all)
			}
			select {
			case j := <-joinDone:
				t.Fatalf("the join ended while its session was held: %+v, %v", j.events, j.err)
			default:
			}

			release()
			var j joined
			select {
			case j = <-joinDone:
			case <-ctx.Done():
				t.Fatalf("row deadline: the join never ended after the release: %v", context.Cause(ctx))
			}
			if j.err != nil {
				t.Fatalf("Drain: %v", j.err)
			}
			var variants []NativeVariant
			for _, ev := range j.events {
				variants = append(variants, ev.Variant)
			}
			if diff := gocmp.Diff(tt.want, variants); diff != "" {
				t.Fatalf("variants of the joined events (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.wantLifecycle, lifecycleOf(j.events[0])); diff != "" {
				t.Errorf("lifecycle of the joined session (-want +got):\n%s", diff)
			}
		})
	}
}
