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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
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
