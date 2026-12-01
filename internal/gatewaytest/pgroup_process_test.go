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

package gatewaytest_test

import (
	"bufio"
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

type pgroupTIdentityReport struct {
	ChildPID       int `json:"childPid"`
	ChildPGID      int `json:"childPgid"`
	GrandchildPID  int `json:"grandchildPid,omitzero"`
	GrandchildPGID int `json:"grandchildPgid,omitzero"`
}

func pgroupTRegisterHelpers(helpers map[string]gatewaytest.HelperFunc) {
	helpers["pgroup-report"] = func(t testing.TB, args []string) {
		rep := pgroupTIdentityReport{
			ChildPID:  os.Getpid(),
			ChildPGID: unix.Getpgrp(),
		}
		if len(args) > 0 && args[0] == "block" {
			data, err := json.Marshal(rep)
			if err != nil {
				t.Fatal(err)
			}
			readyW := os.NewFile(4, "ready")
			if readyW == nil {
				t.Fatal("missing ready pipe descriptor")
			}
			if _, err := readyW.Write(append(data, '\n')); err != nil {
				t.Fatal(err)
			}
			_ = readyW.Close()
			var buf [1]byte
			_, _ = os.Stdin.Read(buf[:])
			return
		}
		data, err := json.Marshal(rep)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stdout.Write(append(data, '\n')); err != nil {
			t.Fatal(err)
		}
	}

	helpers["pgroup-spawn-grandchild"] = func(t testing.TB, args []string) {
		if len(args) != 1 {
			t.Fatalf("pgroup-spawn-grandchild requires mode arg, got %v", args)
		}
		mode := args[0]
		readyW := os.NewFile(4, "ready")
		if readyW == nil {
			t.Fatal("missing ready pipe descriptor")
		}
		gcLiveW := os.NewFile(5, "gc-live")
		if gcLiveW == nil {
			t.Fatal("missing grandchild liveness pipe descriptor")
		}

		// Spawn a lightweight non-test grandchild in the inherited process group holding both stdout and gcLiveW open.
		gc := exec.CommandContext(context.Background(), "/bin/sleep", "30")
		gc.Stdout = os.Stdout
		gc.Stderr = os.Stderr
		gc.ExtraFiles = []*os.File{gcLiveW}
		if err := gc.Start(); err != nil {
			t.Fatalf("start grandchild: %v", err)
		}
		_ = gcLiveW.Close()

		gcPID := gc.Process.Pid
		gcPGID, err := unix.Getpgid(gcPID)
		if err != nil {
			_ = gc.Process.Kill()
			_ = gc.Wait()
			t.Fatalf("Getpgid(%d): %v", gcPID, err)
		}

		rep := pgroupTIdentityReport{
			ChildPID:       os.Getpid(),
			ChildPGID:      unix.Getpgrp(),
			GrandchildPID:  gcPID,
			GrandchildPGID: gcPGID,
		}
		data, err := json.Marshal(rep)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := readyW.Write(append(data, '\n')); err != nil {
			t.Fatal(err)
		}
		_ = readyW.Close()

		switch mode {
		case "block":
			var buf [1]byte
			_, _ = os.Stdin.Read(buf[:])
			_ = gc.Process.Kill()
			_ = gc.Wait()
		case "exit0":
			// Release handle without waiting so launcher teardown must reap the grandchild via its PGID.
			_ = gc.Process.Release()
		case "exit7":
			_ = gc.Process.Release()
			os.Exit(7)
		default:
			t.Fatalf("unknown pgroup-spawn-grandchild mode %q", mode)
		}
	}
}

func pgroupTAssertNoDirectChildren(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		pids, err := gatewaytest.DirectChildPIDs()
		if err != nil {
			t.Errorf("DirectChildPIDs: %v", err)
			return
		}
		if len(pids) != 0 {
			t.Errorf("left surviving direct child processes %v after cleanup", pids)
		}
	})
}

func pgroupTConfirmDead(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	for {
		if pgroupTIsZombieOrGone(pid) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("process %d is still alive after process-group termination", pid)
		}
		select {
		case <-t.Context().Done():
			t.Fatalf("context canceled while waiting for process %d termination: %v", pid, t.Context().Err())
		case <-ticker.C:
		}
	}
}

func pgroupTReadReportLine(t *testing.T, r *os.File, timeout time.Duration) pgroupTIdentityReport {
	t.Helper()
	if err := r.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(r).ReadString('\n')
	if err != nil {
		t.Fatalf("read helper identity report: %v", err)
	}
	var rep pgroupTIdentityReport
	if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &rep); err != nil {
		t.Fatalf("decode helper report %q: %v", line, err)
	}
	return rep
}

func pgroupTExpectEOF(t *testing.T, r *os.File, timeout time.Duration) {
	t.Helper()
	if err := r.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		t.Fatal(err)
	}
	var buf [64]byte
	n, err := r.Read(buf[:])
	if !errors.Is(err, io.EOF) || n != 0 {
		t.Fatalf("grandchild liveness pipe Read = (%d, %v), want (0, io.EOF)", n, err)
	}
}

type pgroupTSibling struct {
	cmd  *exec.Cmd
	pid  int
	pgid int
	done chan error
}

func pgroupTStartSibling(t *testing.T, separateGroup bool) *pgroupTSibling {
	t.Helper()
	cmd := exec.CommandContext(context.Background(), "/bin/sleep", "30")
	if separateGroup {
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	}
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	// Hold an extra descriptor until sibling exits so liveness is directly observable without polling.
	cmd.ExtraFiles = []*os.File{pw}
	if err := cmd.Start(); err != nil {
		_ = pr.Close()
		_ = pw.Close()
		t.Fatal(err)
	}
	_ = pw.Close()
	_ = pr.Close()

	pid := cmd.Process.Pid
	pgid, err := unix.Getpgid(pid)
	if err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("Getpgid(sibling %d): %v", pid, err)
	}
	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()
	s := &pgroupTSibling{cmd: cmd, pid: pid, pgid: pgid, done: done}
	t.Cleanup(func() {
		if separateGroup && pid > 1 && pgid != unix.Getpgrp() {
			_ = unix.Kill(-pgid, unix.SIGKILL)
		} else {
			_ = cmd.Process.Kill()
		}
		<-done
	})
	return s
}

func (s *pgroupTSibling) assertAlive(t *testing.T) {
	t.Helper()
	select {
	case err := <-s.done:
		t.Fatalf("unrelated sibling pid=%d pgid=%d exited unexpectedly: %v", s.pid, s.pgid, err)
	default:
	}
	if err := unix.Kill(s.pid, 0); err != nil {
		t.Fatalf("unrelated sibling pid=%d pgid=%d probe failed: %v", s.pid, s.pgid, err)
	}
}

func pgroupTWriteGrandchildScript(t *testing.T, home string) string {
	t.Helper()
	bin := filepath.Join(home, "pgroup-gc-script")
	script := "#!/bin/sh\nset +m\n/bin/sleep 30 &\ngc=$!\nprintf '%d %d\\n' \"$$\" \"$gc\"\nwait \"$gc\"\n"
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return bin
}

func pgroupTWriteReportScript(t *testing.T, home string) string {
	t.Helper()
	bin := filepath.Join(home, "pgroup-report-script")
	script := "#!/bin/sh\npgid=$(/bin/ps -o pgid= -p \"$$\" | tr -d ' ')\nprintf '%d %s\\n' \"$$\" \"$pgid\"\n"
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return bin
}

func TestFixtureProcessGroupIsolation(t *testing.T) {
	pgroupTAssertNoDirectChildren(t)
	parentPGID := unix.Getpgrp()

	tests := map[string]struct {
		within    bool
		collector bool
		sandbox   bool
	}{
		"success: Environment.RunFixture creates dedicated child process group": {
			within: false,
		},
		"success: Environment.RunFixtureWithin creates dedicated child process group": {
			within: true,
		},
		"success: UsageCollector.RunFixture creates dedicated child process group": {
			collector: true,
		},
		"success: UsageCollector.RunFixtureWithin creates dedicated child process group": {
			within:    true,
			collector: true,
		},
		"success: sandbox executable without HelperCommand creates dedicated child process group": {
			sandbox: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			pgroupTAssertNoDirectChildren(t)
			home := t.TempDir()
			env := gatewaytest.NewEnv(home, nil, nil, nil)

			var c *gatewaytest.UsageCollector
			if tt.collector {
				c = env.StartUsageCollector(t)
				env[fixtureUsageKey] = c.URL
			}

			var cmd *exec.Cmd
			var err error
			if tt.sandbox {
				bin := pgroupTWriteReportScript(t, home)
				cmd = exec.CommandContext(t.Context(), bin)
			} else {
				cmd, err = env.HelperCommand(t, "pgroup-report")
				if err != nil {
					t.Fatal(err)
				}
			}

			var stdout, stderr bytes.Buffer
			cmd.Stdout, cmd.Stderr = &stdout, &stderr

			switch {
			case tt.collector && tt.within:
				err = c.RunFixtureWithin(env, cmd, 15*time.Second)
			case tt.collector:
				err = c.RunFixture(env, cmd)
			case tt.within:
				err = env.RunFixtureWithin(cmd, 15*time.Second)
			default:
				err = env.RunFixture(cmd)
			}
			if err != nil {
				t.Fatalf("fixture run failed: %v\nstdout=%s\nstderr=%s", err, stdout.String(), stderr.String())
			}

			var childPID, childPGID int
			if tt.sandbox {
				fields := strings.Fields(strings.TrimSpace(stdout.String()))
				if len(fields) != 2 {
					t.Fatalf("unexpected sandbox output %q", stdout.String())
				}
				childPID, err = strconv.Atoi(fields[0])
				if err != nil {
					t.Fatal(err)
				}
				childPGID, err = strconv.Atoi(fields[1])
				if err != nil {
					t.Fatal(err)
				}
			} else {
				var rep pgroupTIdentityReport
				line, _, _ := strings.Cut(stdout.String(), "\n")
				if err := json.Unmarshal([]byte(line), &rep); err != nil {
					t.Fatalf("decode report %q (stderr=%s): %v", stdout.String(), stderr.String(), err)
				}
				childPID, childPGID = rep.ChildPID, rep.ChildPGID
			}

			if childPID <= 1 || childPGID != childPID || childPGID == parentPGID {
				t.Fatalf("child=(pid=%d, pgid=%d), parentPgid=%d; want pgid == pid != parentPgid", childPID, childPGID, parentPGID)
			}
		})
	}
}

func TestFixtureProcessGroupTerminatesGrandchildren(t *testing.T) {
	pgroupTAssertNoDirectChildren(t)
	parentPGID := unix.Getpgrp()

	t.Run("error: fixture deadline kills child and detached grandchild in process group", func(t *testing.T) {
		pgroupTAssertNoDirectChildren(t)
		home := t.TempDir()
		env := gatewaytest.NewEnv(home, nil, nil, nil)
		bin := pgroupTWriteGrandchildScript(t, home)

		cmd := exec.CommandContext(t.Context(), bin)
		pr, pw := io.Pipe()
		var stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = pw, &stderr

		ready := make(chan string, 1)
		scanDone := make(chan error, 1)
		go func() {
			defer func() { _ = pr.Close() }()
			s := bufio.NewScanner(pr)
			if s.Scan() {
				ready <- s.Text()
			}
			_, _ = io.Copy(io.Discard, pr)
			scanDone <- s.Err()
		}()

		const limit = 800 * time.Millisecond
		started := time.Now()
		runDone := make(chan error, 1)
		go func() {
			err := env.RunFixtureWithin(cmd, limit)
			_ = pw.Close()
			runDone <- err
		}()

		var line string
		select {
		case line = <-ready:
		case err := <-runDone:
			t.Fatalf("script ended before reporting pids: err=%v stderr=%s", err, stderr.String())
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for script pids")
		}

		fields := strings.Fields(line)
		if len(fields) != 2 {
			t.Fatalf("unexpected script line %q", line)
		}
		childPID, err := strconv.Atoi(fields[0])
		if err != nil {
			t.Fatal(err)
		}
		gcPID, err := strconv.Atoi(fields[1])
		if err != nil {
			t.Fatal(err)
		}

		childPGID, err := unix.Getpgid(childPID)
		if err != nil {
			t.Fatalf("Getpgid(child %d): %v", childPID, err)
		}
		gcPGID, err := unix.Getpgid(gcPID)
		if err != nil {
			t.Fatalf("Getpgid(grandchild %d): %v", gcPID, err)
		}
		if childPGID != childPID || gcPGID != childPID || childPGID == parentPGID {
			t.Fatalf("pgids child=%d gc=%d parent=%d, want both == %d != %d", childPGID, gcPGID, parentPGID, childPID, parentPGID)
		}

		var runErr error
		select {
		case runErr = <-runDone:
		case <-time.After(limit + 3*time.Second):
			t.Fatalf("RunFixtureWithin did not end promptly after %v", limit)
		}
		if err := <-scanDone; err != nil {
			t.Fatalf("stdout scan: %v", err)
		}
		if elapsed := time.Since(started); elapsed > limit+3*time.Second {
			t.Errorf("RunFixtureWithin elapsed %v, expected prompt teardown near %v", elapsed, limit)
		}
		if _, ok := errors.AsType[*exec.ExitError](runErr); !errors.Is(runErr, context.DeadlineExceeded) || !ok {
			t.Fatalf("RunFixtureWithin err=%v, want DeadlineExceeded + ExitError", runErr)
		}
		pgroupTConfirmDead(t, gcPID)
	})

	t.Run("error: caller command context cancel kills child and grandchild in process group", func(t *testing.T) {
		pgroupTAssertNoDirectChildren(t)
		home := t.TempDir()
		env := gatewaytest.NewEnv(home, nil, nil, nil)
		bin := pgroupTWriteGrandchildScript(t, home)

		callerCtx, cancel := context.WithCancel(t.Context())
		defer cancel()

		cmd := exec.CommandContext(callerCtx, bin)
		pr, pw := io.Pipe()
		var stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = pw, &stderr

		ready := make(chan string, 1)
		scanDone := make(chan error, 1)
		go func() {
			defer func() { _ = pr.Close() }()
			s := bufio.NewScanner(pr)
			if s.Scan() {
				ready <- s.Text()
			}
			_, _ = io.Copy(io.Discard, pr)
			scanDone <- s.Err()
		}()

		runDone := make(chan error, 1)
		go func() {
			err := env.RunFixtureWithin(cmd, 15*time.Second)
			_ = pw.Close()
			runDone <- err
		}()

		var line string
		select {
		case line = <-ready:
		case err := <-runDone:
			t.Fatalf("script ended before ready: err=%v stderr=%s", err, stderr.String())
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for script ready")
		}

		fields := strings.Fields(line)
		if len(fields) != 2 {
			t.Fatalf("unexpected script line %q", line)
		}
		childPID, err := strconv.Atoi(fields[0])
		if err != nil {
			t.Fatal(err)
		}
		gcPID, err := strconv.Atoi(fields[1])
		if err != nil {
			t.Fatal(err)
		}
		gcPGID, err := unix.Getpgid(gcPID)
		if err != nil {
			t.Fatalf("Getpgid(%d): %v", gcPID, err)
		}
		if gcPGID != childPID || gcPGID == parentPGID {
			t.Fatalf("grandchild pgid=%d, want %d != %d", gcPGID, childPID, parentPGID)
		}

		cancel()
		var runErr error
		select {
		case runErr = <-runDone:
		case <-time.After(3 * time.Second):
			t.Fatal("caller context cancel did not kill child and grandchild promptly")
		}
		if err := <-scanDone; err != nil {
			t.Fatalf("stdout scan: %v", err)
		}
		if !errors.Is(runErr, context.Canceled) {
			t.Fatalf("RunFixtureWithin err=%v, want context.Canceled", runErr)
		}
		pgroupTConfirmDead(t, gcPID)
	})

	t.Run("error: UsageCollector cleanup cancels child and grandchild in process group", func(t *testing.T) {
		pgroupTAssertNoDirectChildren(t)
		home := t.TempDir()
		env := gatewaytest.NewEnv(home, nil, nil, nil)

		stdinR, stdinW, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		readyR, readyW, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		gcLiveR, gcLiveW, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = stdinW.Close()
			_ = stdinR.Close()
			_ = readyR.Close()
			_ = readyW.Close()
			_ = gcLiveR.Close()
			_ = gcLiveW.Close()
		})

		var cmd *exec.Cmd
		var rep pgroupTIdentityReport
		var runErr error
		var launched atomic.Bool
		finished := make(chan struct{})
		t.Cleanup(func() {
			if launched.Load() {
				_ = stdinW.Close()
				select {
				case <-finished:
				case <-time.After(5 * time.Second):
				}
			}
		})
		if !t.Run("start collector and fixture", func(t *testing.T) {
			collector := env.StartUsageCollector(t)
			env[fixtureUsageKey] = collector.URL
			var prepErr error
			cmd, prepErr = env.HelperCommand(t, "pgroup-spawn-grandchild", "block")
			if prepErr != nil {
				t.Fatal(prepErr)
			}
			var output bytes.Buffer
			cmd.Stdin = stdinR
			cmd.Stdout, cmd.Stderr = &output, &output
			cmd.ExtraFiles = []*os.File{readyW, gcLiveW}

			launched.Store(true)
			go func() {
				runErr = collector.RunFixtureWithin(env, cmd, 20*time.Second)
				close(finished)
			}()
			rep = pgroupTReadReportLine(t, readyR, 10*time.Second)
			if rep.ChildPGID != rep.ChildPID || rep.GrandchildPGID != rep.ChildPID || rep.ChildPGID == parentPGID {
				t.Fatalf("unexpected pgid report %+v (parent=%d)", rep, parentPGID)
			}
		}) {
			t.FailNow()
		}

		select {
		case <-finished:
		case <-time.After(4 * time.Second):
			t.Fatal("collector cleanup did not terminate child and grandchild within 4s")
		}
		_ = readyW.Close()
		_ = gcLiveW.Close()
		if !errors.Is(runErr, context.Canceled) {
			t.Fatalf("RunFixtureWithin err=%v, want context.Canceled", runErr)
		}
		pgroupTExpectEOF(t, gcLiveR, 2*time.Second)
		pgroupTConfirmDead(t, rep.GrandchildPID)
	})

	exitCases := map[string]struct {
		mode     string
		wantCode int
	}{
		"success: normal child exit terminates detached grandchild before return":               {mode: "exit0", wantCode: 0},
		"error: failing child exit preserves exit status while terminating detached grandchild": {mode: "exit7", wantCode: 7},
	}
	for name, tc := range exitCases {
		t.Run(name, func(t *testing.T) {
			pgroupTAssertNoDirectChildren(t)
			home := t.TempDir()
			env := gatewaytest.NewEnv(home, nil, nil, nil)
			readyR, readyW, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			gcLiveR, gcLiveW, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				_ = readyR.Close()
				_ = readyW.Close()
				_ = gcLiveR.Close()
				_ = gcLiveW.Close()
			})

			cmd, err := env.HelperCommand(t, "pgroup-spawn-grandchild", tc.mode)
			if err != nil {
				t.Fatal(err)
			}
			var output bytes.Buffer
			cmd.Stdout, cmd.Stderr = &output, &output
			cmd.ExtraFiles = []*os.File{readyW, gcLiveW}

			var runErr error
			finished := make(chan struct{})
			t.Cleanup(func() {
				select {
				case <-finished:
				case <-time.After(5 * time.Second):
				}
			})
			go func() {
				runErr = env.RunFixtureWithin(cmd, 15*time.Second)
				close(finished)
			}()
			rep := pgroupTReadReportLine(t, readyR, 10*time.Second)

			if rep.ChildPGID != rep.ChildPID || rep.GrandchildPGID != rep.ChildPID || rep.ChildPGID == parentPGID {
				t.Fatalf("unexpected pgid report %+v (parent=%d)", rep, parentPGID)
			}

			select {
			case <-finished:
			case <-time.After(5 * time.Second):
				t.Fatal("RunFixtureWithin blocked waiting on detached grandchild")
			}
			_ = readyW.Close()
			_ = gcLiveW.Close()

			if tc.wantCode == 0 {
				if runErr != nil {
					t.Fatalf("RunFixtureWithin err=%v, want nil (output=%s)", runErr, output.String())
				}
			} else {
				exitErr, ok := errors.AsType[*exec.ExitError](runErr)
				if !ok || exitErr.ExitCode() != tc.wantCode {
					t.Fatalf("RunFixtureWithin err=%v, want exit code %d (output=%s)", runErr, tc.wantCode, output.String())
				}
			}
			pgroupTExpectEOF(t, gcLiveR, 2*time.Second)
			pgroupTConfirmDead(t, rep.GrandchildPID)
		})
	}
}

func TestFixtureProcessGroupSafetyGuards(t *testing.T) {
	pgroupTAssertNoDirectChildren(t)
	parentPGID := unix.Getpgrp()

	t.Run("success: explicit SysProcAttr Setpgid false keeps parent PGID and does not kill parent group", func(t *testing.T) {
		pgroupTAssertNoDirectChildren(t)
		sibling := pgroupTStartSibling(t, false)
		if sibling.pgid != parentPGID {
			t.Fatalf("control sibling pgid=%d, want parentPgid %d", sibling.pgid, parentPGID)
		}

		home := t.TempDir()
		env := gatewaytest.NewEnv(home, nil, nil, nil)
		stdinR, stdinW, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		readyR, readyW, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = stdinW.Close()
			_ = stdinR.Close()
			_ = readyR.Close()
			_ = readyW.Close()
		})

		cmd, err := env.HelperCommand(t, "pgroup-report", "block")
		if err != nil {
			t.Fatal(err)
		}
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: false}
		cmd.Stdin = stdinR
		cmd.ExtraFiles = []*os.File{readyW}
		var output bytes.Buffer
		cmd.Stdout, cmd.Stderr = &output, &output

		var runErr error
		finished := make(chan struct{})
		t.Cleanup(func() {
			_ = stdinW.Close()
			select {
			case <-finished:
			case <-time.After(5 * time.Second):
			}
		})
		go func() {
			runErr = env.RunFixtureWithin(cmd, 2*time.Second)
			close(finished)
		}()
		rep := pgroupTReadReportLine(t, readyR, 5*time.Second)
		if rep.ChildPGID != parentPGID {
			t.Fatalf("opt-out child pgid=%d, want parentPgid=%d", rep.ChildPGID, parentPGID)
		}

		<-finished
		_ = readyW.Close()
		if !errors.Is(runErr, context.DeadlineExceeded) {
			t.Fatalf("RunFixtureWithin err=%v, want DeadlineExceeded", runErr)
		}
		sibling.assertAlive(t)
	})

	t.Run("error: joining runner PGID refuses negative-PGID kill and spares runner group", func(t *testing.T) {
		pgroupTAssertNoDirectChildren(t)
		sibling := pgroupTStartSibling(t, false)

		home := t.TempDir()
		env := gatewaytest.NewEnv(home, nil, nil, nil)
		bin := filepath.Join(home, "stay-in-parent-pgid")
		if err := os.WriteFile(bin, []byte("#!/bin/sh\nexec /bin/sleep 30\n"), 0o700); err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), bin)
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: parentPGID}
		err := env.RunFixtureWithin(cmd, 300*time.Millisecond)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("RunFixtureWithin err=%v, want DeadlineExceeded", err)
		}
		sibling.assertAlive(t)
	})

	t.Run("error: failed executable start sends zero signals and preserves sibling PGID", func(t *testing.T) {
		pgroupTAssertNoDirectChildren(t)
		sibling := pgroupTStartSibling(t, true)

		home := t.TempDir()
		env := gatewaytest.NewEnv(home, nil, nil, nil)
		missing := filepath.Join(home, "no-such-fixture")
		cmd := exec.CommandContext(t.Context(), missing)
		err := env.RunFixture(cmd)
		if !errors.Is(err, fs.ErrNotExist) || cmd.Process != nil {
			t.Fatalf("missing executable: process=%v err=%v, want fs.ErrNotExist and nil process", cmd.Process, err)
		}
		sibling.assertAlive(t)
	})

	t.Run("success: unrelated sibling process group survives fixture timeout and teardown", func(t *testing.T) {
		pgroupTAssertNoDirectChildren(t)
		sibling := pgroupTStartSibling(t, true)
		if sibling.pgid == parentPGID {
			t.Fatalf("sibling pgid=%d must differ from parentPgid=%d", sibling.pgid, parentPGID)
		}

		home := t.TempDir()
		env := gatewaytest.NewEnv(home, nil, nil, nil)
		bin := pgroupTWriteGrandchildScript(t, home)
		cmd := exec.CommandContext(t.Context(), bin)
		var out bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &out
		err := env.RunFixtureWithin(cmd, 500*time.Millisecond)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("RunFixtureWithin err=%v, want DeadlineExceeded", err)
		}
		sibling.assertAlive(t)
	})

	t.Run("success: pre-launch limit refusal preserves clean SysProcAttr for retry", func(t *testing.T) {
		pgroupTAssertNoDirectChildren(t)
		home := t.TempDir()
		env := gatewaytest.NewEnv(home, nil, nil, nil)
		cmd, err := env.HelperCommand(t, "pgroup-report")
		if err != nil {
			t.Fatal(err)
		}
		if err := env.RunFixtureWithin(cmd, 0); !errors.Is(err, gatewaytest.ErrInvalidFixtureLimit) || cmd.Process != nil || cmd.SysProcAttr != nil {
			t.Fatalf("pre-launch refusal: err=%v process=%v sys=%v, want ErrInvalidFixtureLimit and untouched cmd", err, cmd.Process, cmd.SysProcAttr)
		}
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		if err := env.RunFixture(cmd); err != nil {
			t.Fatalf("retry RunFixture: %v (stderr=%s)", err, stderr.String())
		}
		var rep pgroupTIdentityReport
		line, rest, _ := strings.Cut(stdout.String(), "\n")
		if err := json.Unmarshal([]byte(line), &rep); err != nil {
			t.Fatalf("decode report %q (stderr=%s): %v", stdout.String(), stderr.String(), err)
		}
		if strings.TrimSpace(rest) != "PASS" {
			t.Fatalf("unexpected trailing output %q in %q", rest, stdout.String())
		}
		if rep.ChildPGID != rep.ChildPID || rep.ChildPGID == parentPGID {
			t.Fatalf("retried helper pgid=%d pid=%d parent=%d", rep.ChildPGID, rep.ChildPID, parentPGID)
		}
	})

	t.Run("success: caller context cancel after reap sends no post-reap PGID signal", func(t *testing.T) {
		pgroupTAssertNoDirectChildren(t)
		sibling := pgroupTStartSibling(t, true)

		home := t.TempDir()
		env := gatewaytest.NewEnv(home, nil, nil, nil)
		bin := pgroupTWriteReportScript(t, home)

		// Exercise rapid completion vs short deadline boundaries sequentially without leaking or post-reap signaling.
		var wg sync.WaitGroup
		for range 8 {
			ctx, cancel := context.WithCancel(t.Context())
			cmd := exec.CommandContext(ctx, bin)
			var stdout bytes.Buffer
			cmd.Stdout, cmd.Stderr = &stdout, &stdout
			err := env.RunFixtureWithin(cmd, 2*time.Second)
			if err != nil {
				cancel()
				t.Fatalf("RunFixtureWithin: %v (output=%s)", err, stdout.String())
			}
			if cmd.ProcessState == nil || !cmd.ProcessState.Exited() {
				cancel()
				t.Fatalf("expected reaped exited ProcessState, got %v", cmd.ProcessState)
			}
			// Canceling caller context after RunFixture returns must not touch any group or panic.
			wg.Go(cancel)
		}
		wg.Wait()
		sibling.assertAlive(t)
	})
}
