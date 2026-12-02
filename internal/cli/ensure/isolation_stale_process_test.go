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

package ensure_test

import (
	"bufio"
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
	"strings"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/ensure"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
)

func ensureTSpawnBackgroundScript(t *testing.T, binPath, arg1, scriptBody string, waitReady bool) int {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(binPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(binPath, []byte(scriptBody), 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := &exec.Cmd{
		Path:        binPath,
		Args:        []string{binPath},
		SysProcAttr: &syscall.SysProcAttr{Setpgid: true},
	}
	if arg1 != "" {
		cmd.Args = append(cmd.Args, arg1)
	}
	var stdout io.ReadCloser
	if waitReady {
		var err error
		stdout, err = cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", binPath, err)
	}
	pid := cmd.Process.Pid
	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()
	t.Cleanup(func() {
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		<-done
	})
	if waitReady {
		readDone := make(chan string, 1)
		readErr := make(chan error, 1)
		go func() {
			line, err := bufio.NewReader(stdout).ReadString('\n')
			if err != nil {
				readErr <- err
				return
			}
			readDone <- line
		}()
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		select {
		case line := <-readDone:
			if strings.TrimSpace(line) != "ready" {
				t.Fatalf("foreign script %s wrote %q; want ready", binPath, line)
			}
		case err := <-readErr:
			t.Fatalf("read ready from %s: %v", binPath, err)
		case <-timer.C:
			t.Fatalf("timed out waiting for %s ready line", binPath)
		}
	}
	return pid
}

func ensureTWriteAuthoritativeGuardian(t *testing.T, stateDir string, pid int, command, startToken, generation string, port uint16) {
	t.Helper()
	id, err := procinfo.New(nil).Identity(t.Context(), pid)
	if err != nil {
		t.Fatalf("Identity(%d): %v", pid, err)
	}
	rec := procinfo.Record{
		Role:       "supervisor",
		PID:        pid,
		StartedAt:  procinfo.LegacyStart(id.Birth),
		Command:    command,
		Port:       port,
		StateRoot:  stateDir,
		Generation: generation,
		StartToken: procinfo.StartToken(startToken),
		Version:    "1.0.0",
		Image: procinfo.Image{
			Path:   id.Image.Path,
			Device: id.Image.Device,
			Inode:  id.Image.Inode,
		},
	}
	wire, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	setupCliTWriteFile(t, filepath.Join(stateDir, "guardian.pid.json"), string(append(wire, '\n')), 0o600)
	setupCliTWriteFile(t, filepath.Join(stateDir, "guardian.pid"), fmt.Sprintf("%d\n", pid), 0o600)
}

func ensureTPortZeroLifecycle(f *ensureTE2EFixture, ver string, rejectPID int, warnOut io.Writer) ensure.Lifecycle {
	return ensure.Lifecycle{
		Start: func(ctx context.Context, _ cmdctx.Call, req launch.StartRequest, notice func(string)) (launch.Outcome, error) {
			var errBuf bytes.Buffer
			gw := f.gateway(ver, &errBuf, false)
			gw.PublicPort = 0
			gw.Shim.PublicPort = 0
			gw.Shim.HealthPort = 0
			gw.Shim.Warn = warnOut
			gw.Readiness.Probe = func(probeCtx context.Context) bool {
				rec, err := (ownership.Store{Root: f.stateDir}).ReadContext(probeCtx, "guardian")
				if err != nil || rec.Port == 0 || rec.PID == rejectPID {
					return false
				}
				h := shimstate.FetchHealth(probeCtx, rec.Port)
				return h != nil && h.OK
			}
			out, err := gw.Start(ctx, req)
			if notice != nil {
				for line := range strings.SplitSeq(strings.TrimRight(errBuf.String(), "\r\n"), "\n") {
					if trimmed := strings.TrimSpace(line); trimmed != "" {
						notice(trimmed)
					}
				}
			}
			return out, err
		},
		RunPickerGuard: func(context.Context, cmdctx.Call) error { return nil },
	}
}

// TestEnsureIsolatedPreservesForeignServeShimAndCleansOwnSupervisor verifies that isolated ensure
// preserves a foreign serve-shim process and that stopping its own supervisor retires its guardian records.
func TestEnsureIsolatedPreservesForeignServeShimAndCleansOwnSupervisor(t *testing.T) {
	f := ensureTNewE2EFixture(t, "1.0.0", "0.2.0", nil)
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = f.gateway("1.0.0", io.Discard, true).Stop(stopCtx)
	})

	foreignBin := filepath.Join(f.home, "foreign-install", "model-gateway", "bin", "model-gateway")
	foreignPID := ensureTSpawnBackgroundScript(t, foreignBin, "serve-shim", "#!/bin/sh\nprintf 'ready\\n'\ntrap 'exit 0' TERM INT\nwhile :; do sleep 1; done\n", true)

	var outBuf, errBuf, logBuf bytes.Buffer
	code := ensure.Run(ensure.WithLifecycle(t.Context(), f.lifecycle("1.0.0")), f.call(&outBuf, &errBuf, &logBuf), true)
	if diff := gocmp.Diff(0, code); diff != "" {
		t.Fatalf("ensure --quiet exit code (-want +got):\n%s\nout=%q\nstderr=%q\nlog=%q", diff, outBuf.String(), errBuf.String(), logBuf.String())
	}

	probe := procinfo.New(nil)
	if alive, err := probe.Alive(t.Context(), foreignPID); err != nil || !alive {
		t.Fatalf("foreign serve-shim PID %d did not survive ensure (alive=%t err=%v)", foreignPID, alive, err)
	}

	supPID := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "guardian.pid"), 0, 10*time.Second)
	if _, err := os.Stat(filepath.Join(f.stateDir, "guardian.pid.json")); err != nil {
		t.Fatalf("guardian.pid.json missing after ensure: %v", err)
	}

	stopCtx, cancelStop := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancelStop()
	var stopErrBuf bytes.Buffer
	text, err := f.gateway("1.0.0", &stopErrBuf, true).Stop(stopCtx)
	if err != nil || text != "" {
		t.Fatalf("Stop() = (%q, %v); stderr=%q", text, err, stopErrBuf.String())
	}
	ensureTAwaitProcessGone(t, supPID, 5*time.Second)
	ensureTAwaitFileAbsent(t, filepath.Join(f.stateDir, "guardian.pid"), 5*time.Second)
	ensureTAwaitFileAbsent(t, filepath.Join(f.stateDir, "guardian.pid.json"), 5*time.Second)

	if alive, err := probe.Alive(t.Context(), foreignPID); err != nil || !alive {
		t.Errorf("foreign serve-shim PID %d did not survive supervisor stop (alive=%t err=%v)", foreignPID, alive, err)
	}
}

// TestEnsureAndStopRetireStaleGuardianRecordWithoutKillingReusedProcess verifies that ensure and stop
// with PublicPort=0 retire an authoritative guardian record whose PID now belongs to a different process
// without signalling that process, emitting the retirement warning on stderr.
func TestEnsureAndStopRetireStaleGuardianRecordWithoutKillingReusedProcess(t *testing.T) {
	ensureFx := ensureTNewE2EFixture(t, "1.0.0", "0.2.0", map[string]string{
		"CODEX_GATEWAY_PORT":        "0",
		"CODEX_GATEWAY_WORKER_PORT": "0",
	})
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		gw := ensureFx.gateway("1.0.0", io.Discard, true)
		gw.PublicPort = 0
		gw.Shim.PublicPort = 0
		gw.Shim.HealthPort = 0
		if rec, err := (ownership.Store{Root: ensureFx.stateDir}).ReadContext(stopCtx, "guardian"); err == nil && rec.Port != 0 {
			gw.PublicPort = rec.Port
			gw.Shim.PublicPort = rec.Port
			gw.Shim.HealthPort = rec.Port
		}
		_, _ = gw.Stop(stopCtx)
	})

	stopFx := ensureTNewE2EFixture(t, "1.0.0", "0.2.0", map[string]string{
		"CODEX_GATEWAY_PORT":        "0",
		"CODEX_GATEWAY_WORKER_PORT": "0",
	})

	sleeperScript := "#!/bin/sh\nprintf 'ready\\n'\ntrap 'exit 0' TERM INT\nwhile :; do sleep 1; done\n"
	ensureSleeperPID := ensureTSpawnBackgroundScript(t, filepath.Join(ensureFx.root, "ensure-sleeper.sh"), "", sleeperScript, true)
	stopSleeperPID := ensureTSpawnBackgroundScript(t, filepath.Join(stopFx.root, "stop-sleeper.sh"), "", sleeperScript, true)

	ensureTWriteAuthoritativeGuardian(t, ensureFx.stateDir, ensureSleeperPID, ensureFx.exeBin+" serve-shim", "stale-ensure-token", "stale-ensure-gen", 0)
	ensureTWriteAuthoritativeGuardian(t, stopFx.stateDir, stopSleeperPID, stopFx.exeBin+" serve-shim", "stale-stop-token", "stale-stop-gen", 0)

	var ensOut, ensErr, ensLog, ensWarn bytes.Buffer
	ensCode := ensure.Run(
		ensure.WithLifecycle(t.Context(), ensureTPortZeroLifecycle(ensureFx, "1.0.0", ensureSleeperPID, &ensWarn)),
		ensureFx.call(&ensOut, &ensErr, &ensLog),
		true,
	)
	if diff := gocmp.Diff(0, ensCode); diff != "" {
		t.Fatalf("ensure --quiet exit code (-want +got):\n%s\nout=%q\nstderr=%q\nlog=%q", diff, ensOut.String(), ensErr.String(), ensLog.String())
	}

	probe := procinfo.New(nil)
	if alive, err := probe.Alive(t.Context(), ensureSleeperPID); err != nil || !alive {
		t.Errorf("ensure killed reused non-gateway PID %d (alive=%t err=%v)", ensureSleeperPID, alive, err)
	}
	wantEnsWarn := fmt.Sprintf("pid record guardian retired because PID %d no longer belongs to this gateway", ensureSleeperPID)
	if !strings.Contains(ensWarn.String(), wantEnsWarn) {
		t.Errorf("ensure retirement warning = %q; want substring %q", ensWarn.String(), wantEnsWarn)
	}
	repPID := ensureTAwaitPIDFile(t, filepath.Join(ensureFx.stateDir, "guardian.pid"), ensureSleeperPID, 10*time.Second)
	if repPID == ensureSleeperPID {
		t.Errorf("guardian.pid remained at stale PID %d", ensureSleeperPID)
	}

	stopCtx, cancelStop := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancelStop()
	var stopErrBuf bytes.Buffer
	stopGW := stopFx.gateway("1.0.0", &stopErrBuf, true)
	stopGW.PublicPort = 0
	stopGW.Shim.PublicPort = 0
	stopGW.Shim.HealthPort = 0
	stopGW.Error = &stopErrBuf
	text, err := stopGW.Stop(stopCtx)
	if err != nil || text != "" {
		t.Fatalf("Stop() = (%q, %v); stderr=%q", text, err, stopErrBuf.String())
	}
	wantStopWarn := fmt.Sprintf("pid record guardian retired because PID %d no longer belongs to this gateway", stopSleeperPID)
	if !strings.Contains(stopErrBuf.String(), wantStopWarn) {
		t.Errorf("stop stderr = %q; want substring %q", stopErrBuf.String(), wantStopWarn)
	}
	if _, statErr := os.Lstat(filepath.Join(stopFx.stateDir, "guardian.pid")); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("guardian.pid remained after Stop: err=%v", statErr)
	}
	if _, statErr := os.Lstat(filepath.Join(stopFx.stateDir, "guardian.pid.json")); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("guardian.pid.json remained after Stop: err=%v", statErr)
	}
	if alive, err := probe.Alive(t.Context(), stopSleeperPID); err != nil || !alive {
		t.Errorf("stop killed reused non-gateway PID %d (alive=%t err=%v)", stopSleeperPID, alive, err)
	}
}
