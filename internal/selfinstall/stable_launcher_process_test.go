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
	"bufio"
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

const (
	// slTWaitBound bounds each Node launcher execution in this file.
	slTWaitBound = 10 * time.Second
	// slTSandboxDir includes a space and an apostrophe to reject unquoted launcher paths.
	slTSandboxDir = "sandbox with space and 'apostrophe'"
	// slTMissingBinaryStderr is the exact error diagnostic emitted when the stable binary cannot spawn.
	slTMissingBinaryStderr = "model-gateway: could not run the stable binary; run claude-code-model-gateway setup.\n"
	// slTForwardExitStatus is the exit code the fixture exits with after catching a forwarded signal.
	slTForwardExitStatus = 29
)

// slTFixtureScript is the Node fixture executed by the stable binary wrapper. It records argv and stdin, writes
// separate stdout and stderr, exits with the requested status, or exercises signal forwarding and self-signaling.
const slTFixtureScript = `'use strict';
const fs = require('node:fs');

const mode = process.env.SL_MODE || 'record';
const logPath = process.env.SL_LOG;

if (mode === 'record') {
  const chunks = [];
  process.stdin.on('data', (chunk) => chunks.push(chunk));
  process.stdin.on('end', () => {
    const rec = {
      argv: process.argv.slice(2),
      stdinBytes: Array.from(Buffer.concat(chunks)),
    };
    fs.writeFileSync(logPath, JSON.stringify(rec));
    if (process.env.SL_STDOUT) {
      fs.writeSync(1, process.env.SL_STDOUT);
    }
    if (process.env.SL_STDERR) {
      fs.writeSync(2, process.env.SL_STDERR);
    }
    process.exitCode = Number(process.env.SL_EXIT || '0');
  });
} else if (mode === 'forward') {
  for (const sig of ['SIGHUP', 'SIGINT', 'SIGTERM', 'SIGQUIT']) {
    process.on(sig, () => {
      fs.writeFileSync(logPath, 'caught:' + sig + '\n');
      process.exit(29);
    });
  }
  process.stdin.on('data', () => {});
  process.stdin.on('end', () => process.exit(98));
  fs.writeSync(1, 'ready\n');
} else if (mode === 'mirror') {
  const sig = process.env.SL_SIGNAL;
  process.stdin.on('data', () => {});
  process.stdin.on('end', () => {
    fs.writeFileSync(logPath, 'self:' + sig + '\n');
    process.kill(process.pid, sig);
  });
  fs.writeSync(1, 'ready\n');
}
`

// slTSandbox holds one row's isolated home, generated launchers, fixture script, and PATH trap.
type slTSandbox struct {
	home         string
	launcher     string
	updater      string
	stable       string
	node         string
	fixtureJS    string
	log          string
	maliciousDir string
	maliciousLog string
	cwd          string
}

type slTRecord struct {
	Argv       []string `json:"argv"`
	StdinBytes []byte   `json:"stdinBytes"`
}

type slTOutcome struct {
	Status int
	Signal syscall.Signal
	Stdout string
	Stderr string
	Record *slTRecord
	Log    string
}

func slTPrepare(t *testing.T, withStable bool) slTSandbox {
	t.Helper()
	nodePath, err := exec.LookPath("node")
	if err != nil {
		t.Fatalf("node must be on PATH in process tier: %v", err)
	}
	nodePath, err = filepath.Abs(nodePath)
	if err != nil {
		t.Fatalf("resolve node path: %v", err)
	}

	root := filepath.Join(t.TempDir(), slTSandboxDir)
	home := filepath.Join(root, "home")
	work := filepath.Join(root, "work")
	cwd := filepath.Join(root, "cwd")
	maliciousDir := filepath.Join(root, "malicious-bin")
	sinsTMkdir(t, home, 0o700)
	sinsTMkdir(t, work, 0o700)
	sinsTMkdir(t, cwd, 0o700)
	sinsTMkdir(t, maliciousDir, 0o700)

	images, err := PublisherFiles(Publication{Home: home, Version: "0.57.0"})
	if err != nil {
		t.Fatalf("PublisherFiles: %v", err)
	}
	if len(images) != 2 {
		t.Fatalf("PublisherFiles returned %d images, want 2", len(images))
	}
	for _, img := range images {
		sinsTWrite(t, img.Path, img.Data, img.Mode)
	}

	fixtureJS := filepath.Join(work, "fixture.js")
	sinsTWrite(t, fixtureJS, []byte(slTFixtureScript), 0o600)

	maliciousLog := filepath.Join(work, "malicious.log")
	maliciousBin := filepath.Join(maliciousDir, "model-gateway")
	maliciousScript := "#!/bin/sh\nprintf 'ran\\n' > \"$SL_MALICIOUS_LOG\"\nexit 99\n"
	sinsTWrite(t, maliciousBin, []byte(maliciousScript), 0o700)

	stable := filepath.Join(home, ".claude", "model-gateway", "bin", "model-gateway")
	if withStable {
		wrapper := "#!/bin/sh\nexec \"$SL_NODE\" \"$SL_FIXTURE_JS\" \"$@\"\n"
		sinsTWrite(t, stable, []byte(wrapper), 0o700)
	}

	return slTSandbox{
		home:         home,
		launcher:     images[0].Path,
		updater:      images[1].Path,
		stable:       stable,
		node:         nodePath,
		fixtureJS:    fixtureJS,
		log:          filepath.Join(work, "fixture.log"),
		maliciousDir: maliciousDir,
		maliciousLog: maliciousLog,
		cwd:          cwd,
	}
}

func slTChildEnv(sb slTSandbox, extra map[string]string) []string {
	path := sb.maliciousDir + string(os.PathListSeparator) + filepath.Dir(sb.node)
	overrides := map[string]string{
		"PATH":             path,
		"SL_NODE":          sb.node,
		"SL_FIXTURE_JS":    sb.fixtureJS,
		"SL_LOG":           sb.log,
		"SL_MALICIOUS_LOG": sb.maliciousLog,
	}
	maps.Copy(overrides, extra)
	env := gatewaytest.NewEnv(sb.home, nil, overrides, nil)
	entries := make([]string, 0, len(env))
	for k, v := range env {
		entries = append(entries, k+"="+v)
	}
	slices.Sort(entries)
	return entries
}

// slTRunRecord runs script under node with stdin and extra environment variables, and reads the JSON record written by
// the fixture if present. gatewaytest.RunFixtureWithin cannot launch node because node resolves outside the sandbox
// root, so this local helper isolates env via gatewaytest.NewEnv and bounds the process group.
func slTRunRecord(t *testing.T, sb slTSandbox, script string, args []string, stdin []byte, extra map[string]string) slTOutcome {
	t.Helper()
	cmdArgs := append([]string{script}, args...)
	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(context.WithoutCancel(t.Context()), sb.node, cmdArgs...)
	cmd.Dir = sb.cwd
	cmd.Env = slTChildEnv(sb, extra)
	cmd.Stdin = bytes.NewReader(stdin)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	cmd.WaitDelay = time.Second

	if err := cmd.Start(); err != nil {
		t.Fatalf("start node %s: %v", script, err)
	}
	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()

	var waitErr error
	var waited bool
	stop := sync.OnceFunc(func() {
		if waited {
			return
		}
		group := cmd.Process.Pid
		if err := syscall.Kill(-group, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			t.Errorf("kill process group %d: %v", group, err)
		}
		waitErr = <-waitCh
		waited = true
	})
	defer stop()

	timer := time.NewTimer(slTWaitBound)
	select {
	case waitErr = <-waitCh:
		waited = true
	case <-timer.C:
		select {
		case waitErr = <-waitCh:
			waited = true
		default:
			stop()
			t.Fatalf("node launcher %s timed out after %v", script, slTWaitBound)
		}
	}
	timer.Stop()

	var exitErr *exec.ExitError
	if waitErr != nil && !errors.As(waitErr, &exitErr) {
		t.Fatalf("wait for node launcher %s: %v", script, waitErr)
	}
	ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus)
	if !ok {
		t.Fatalf("unexpected WaitStatus type %T", cmd.ProcessState.Sys())
	}

	out := slTOutcome{
		Status: cmd.ProcessState.ExitCode(),
		Stdout: stdout.String(),
		Stderr: stderr.String(),
	}
	if ws.Signaled() {
		out.Signal = ws.Signal()
	}
	if _, err := os.Stat(sb.maliciousLog); err == nil {
		t.Fatalf("malicious PATH binary was executed (%s exists)", sb.maliciousLog)
	} else if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("stat malicious log: %v", err)
	}
	if data, err := os.ReadFile(sb.log); err == nil {
		var raw struct {
			Argv       []string `json:"argv"`
			StdinBytes []int    `json:"stdinBytes"`
		}
		if err := json.Unmarshal(data, &raw); err != nil {
			t.Fatalf("decode fixture record %q: %v", data, err)
		}
		stdinBytes := make([]byte, len(raw.StdinBytes))
		for i, b := range raw.StdinBytes {
			if b < 0 || b > 255 {
				t.Fatalf("fixture stdin byte[%d] = %d out of range in %q", i, b, data)
			}
			stdinBytes[i] = byte(b)
		}
		out.Record = &slTRecord{Argv: raw.Argv, StdinBytes: stdinBytes}
	} else if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("read fixture log: %v", err)
	}
	return out
}

// slTRunSignal starts script under node, waits deterministically via stdout pipe for the child fixture to report ready,
// either forwards sig to node (forward=true) or closes stdin to trigger self-signaling in the child (forward=false),
// and returns the actual parent wait status/signal and child receipt log.
func slTRunSignal(t *testing.T, sb slTSandbox, script string, sig syscall.Signal, sigName string, forward bool) slTOutcome {
	t.Helper()
	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		t.Fatal(err)
	}

	mode := "mirror"
	if forward {
		mode = "forward"
	}
	var stderr bytes.Buffer
	cmd := exec.CommandContext(context.WithoutCancel(t.Context()), sb.node, script)
	cmd.Dir = sb.cwd
	cmd.Env = slTChildEnv(sb, map[string]string{
		"SL_MODE":   mode,
		"SL_SIGNAL": sigName,
	})
	cmd.Stdin = stdinR
	cmd.Stdout = stdoutW
	cmd.Stderr = &stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	cmd.WaitDelay = time.Second

	if err := cmd.Start(); err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		t.Fatalf("start node %s: %v", script, err)
	}
	_ = stdinR.Close()
	_ = stdoutW.Close()

	var stdinOnce sync.Once
	closeStdin := func() { stdinOnce.Do(func() { _ = stdinW.Close() }) }
	t.Cleanup(func() {
		closeStdin()
		_ = stdoutR.Close()
	})

	type readyMsg struct {
		line string
		err  error
	}
	readyCh := make(chan readyMsg, 1)
	restStdout := make(chan string, 1)
	go func() {
		reader := bufio.NewReader(stdoutR)
		line, readErr := reader.ReadString('\n')
		readyCh <- readyMsg{line: line, err: readErr}
		tail, _ := io.ReadAll(reader)
		restStdout <- string(tail)
	}()

	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()

	var waitErr error
	var waited bool
	stop := sync.OnceFunc(func() {
		closeStdin()
		if waited {
			return
		}
		group := cmd.Process.Pid
		if err := syscall.Kill(-group, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			t.Errorf("kill process group %d: %v", group, err)
		}
		waitErr = <-waitCh
		waited = true
	})
	defer stop()

	readyTimer := time.NewTimer(slTWaitBound)
	select {
	case msg := <-readyCh:
		readyTimer.Stop()
		if msg.err != nil || msg.line != "ready\n" {
			stop()
			t.Fatalf("child readiness = (%q, %v), want %q; stderr: %q", msg.line, msg.err, "ready\n", stderr.String())
		}
	case <-readyTimer.C:
		stop()
		t.Fatalf("timed out waiting for child fixture readiness; stderr: %q", stderr.String())
	}

	if forward {
		if err := cmd.Process.Signal(sig); err != nil {
			t.Fatalf("signal node %s with %s: %v", script, sigName, err)
		}
	} else {
		closeStdin()
	}

	waitTimer := time.NewTimer(slTWaitBound)
	select {
	case waitErr = <-waitCh:
		waited = true
	case <-waitTimer.C:
		select {
		case waitErr = <-waitCh:
			waited = true
		default:
			stop()
			t.Fatalf("node launcher %s did not exit after %s within %v; stderr: %q", script, sigName, slTWaitBound, stderr.String())
		}
	}
	waitTimer.Stop()
	closeStdin()

	var exitErr *exec.ExitError
	if waitErr != nil && !errors.As(waitErr, &exitErr) {
		t.Fatalf("wait for node launcher %s: %v", script, waitErr)
	}
	ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus)
	if !ok {
		t.Fatalf("unexpected WaitStatus type %T", cmd.ProcessState.Sys())
	}

	if _, err := os.Stat(sb.maliciousLog); err == nil {
		t.Fatalf("malicious PATH binary was executed (%s exists)", sb.maliciousLog)
	} else if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("stat malicious log: %v", err)
	}
	var sigOut syscall.Signal
	if ws.Signaled() {
		sigOut = ws.Signal()
	}
	logBytes, err := os.ReadFile(sb.log)
	if err != nil {
		t.Fatalf("read child receipt %s: %v", sb.log, err)
	}
	var stdoutTail string
	stdoutTimer := time.NewTimer(slTWaitBound)
	select {
	case stdoutTail = <-restStdout:
		stdoutTimer.Stop()
	case <-stdoutTimer.C:
		_ = stdoutR.Close()
		t.Fatalf("timed out draining child stdout after %v (a descendant may still hold stdout)", slTWaitBound)
	}
	return slTOutcome{
		Status: cmd.ProcessState.ExitCode(),
		Signal: sigOut,
		Stdout: stdoutTail,
		Stderr: stderr.String(),
		Log:    string(logBytes),
	}
}

func TestStableLauncher(t *testing.T) {
	t.Run("argv and stdio", func(t *testing.T) {
		tests := map[string]struct {
			updater bool
			args    []string
			stdin   []byte
			stdout  string
			stderr  string
			exit    int
			want    slTOutcome
		}{
			"success: model-gateway.js forwards spaces quotes empty args NUL stdin separate streams and exit 0": {
				args:   []string{"first arg", "", `quote'and"double`, "$(touch nope)", "--flag=val"},
				stdin:  []byte("alpha\x00beta\ngamma\x00"),
				stdout: "fixture stdout\n",
				stderr: "fixture stderr\n",
				exit:   0,
				want: slTOutcome{
					Status: 0,
					Stdout: "fixture stdout\n",
					Stderr: "fixture stderr\n",
					Record: &slTRecord{
						Argv:       []string{"first arg", "", `quote'and"double`, "$(touch nope)", "--flag=val"},
						StdinBytes: []byte("alpha\x00beta\ngamma\x00"),
					},
				},
			},
			"success: model-gateway.js forwards empty argv and nonzero exit 1": {
				args:   nil,
				stdin:  []byte("one"),
				stdout: "out1\n",
				stderr: "err1\n",
				exit:   1,
				want: slTOutcome{
					Status: 1,
					Stdout: "out1\n",
					Stderr: "err1\n",
					Record: &slTRecord{Argv: []string{}, StdinBytes: []byte("one")},
				},
			},
			"success: model-gateway.js mirrors exit 2": {
				args: []string{"readiness-gate"},
				exit: 2,
				want: slTOutcome{
					Status: 2,
					Record: &slTRecord{Argv: []string{"readiness-gate"}, StdinBytes: []byte{}},
				},
			},
			"success: model-gateway.js mirrors arbitrary nonzero exit 42": {
				args: []string{"status"},
				exit: 42,
				want: slTOutcome{
					Status: 42,
					Record: &slTRecord{Argv: []string{"status"}, StdinBytes: []byte{}},
				},
			},
			"success: update.js passes fixed setup args and ignores caller extra args": {
				updater: true,
				args:    []string{"--extra", "readiness-gate", "ignored"},
				stdin:   []byte("nul\x00input"),
				stdout:  "updater stdout\n",
				stderr:  "updater stderr\n",
				exit:    42,
				want: slTOutcome{
					Status: 42,
					Stdout: "updater stdout\n",
					Stderr: "updater stderr\n",
					Record: &slTRecord{
						Argv:       []string{"setup", "--preserve-wiring"},
						StdinBytes: []byte("nul\x00input"),
					},
				},
			},
			"success: update.js passes fixed setup args with no caller args and exits 0": {
				updater: true,
				exit:    0,
				want: slTOutcome{
					Status: 0,
					Record: &slTRecord{
						Argv:       []string{"setup", "--preserve-wiring"},
						StdinBytes: []byte{},
					},
				},
			},
		}

		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				sb := slTPrepare(t, true)
				script := sb.launcher
				if tt.updater {
					script = sb.updater
				}
				got := slTRunRecord(t, sb, script, tt.args, tt.stdin, map[string]string{
					"SL_MODE":   "record",
					"SL_STDOUT": tt.stdout,
					"SL_STDERR": tt.stderr,
					"SL_EXIT":   strconv.Itoa(tt.exit),
				})
				if diff := gocmp.Diff(tt.want, got); diff != "" {
					t.Errorf("launcher outcome mismatch (-want +got):\n%s", diff)
				}
			})
		}
	})

	t.Run("missing binary", func(t *testing.T) {
		tests := map[string]struct {
			updater bool
			args    []string
			want    slTOutcome
		}{
			"error: model-gateway.js ordinary command exits 1 with missing binary diagnostic and ignores PATH": {
				args: []string{"status"},
				want: slTOutcome{Status: 1, Stderr: slTMissingBinaryStderr},
			},
			"error: model-gateway.js readiness-gate exits 2 with missing binary diagnostic and ignores PATH": {
				args: []string{"readiness-gate"},
				want: slTOutcome{Status: 2, Stderr: slTMissingBinaryStderr},
			},
			"error: model-gateway.js checks only args[0] for readiness-gate and exits 1 otherwise": {
				args: []string{"status", "readiness-gate"},
				want: slTOutcome{Status: 1, Stderr: slTMissingBinaryStderr},
			},
			"error: update.js exits 1 with missing binary diagnostic even when caller passes readiness-gate": {
				updater: true,
				args:    []string{"readiness-gate"},
				want:    slTOutcome{Status: 1, Stderr: slTMissingBinaryStderr},
			},
		}

		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				sb := slTPrepare(t, false)
				script := sb.launcher
				if tt.updater {
					script = sb.updater
				}
				got := slTRunRecord(t, sb, script, tt.args, nil, nil)
				if diff := gocmp.Diff(tt.want, got); diff != "" {
					t.Errorf("missing binary outcome mismatch (-want +got):\n%s", diff)
				}
			})
		}
	})

	for _, entry := range []struct {
		name    string
		updater bool
	}{
		{name: "model-gateway.js", updater: false},
		{name: "update.js", updater: true},
	} {
		t.Run(entry.name, func(t *testing.T) {
			tests := map[string]struct {
				sig     syscall.Signal
				sigName string
				forward bool
			}{
				"success: forwards SIGHUP":       {sig: syscall.SIGHUP, sigName: "SIGHUP", forward: true},
				"success: mirrors child SIGHUP":  {sig: syscall.SIGHUP, sigName: "SIGHUP", forward: false},
				"success: forwards SIGINT":       {sig: syscall.SIGINT, sigName: "SIGINT", forward: true},
				"success: mirrors child SIGINT":  {sig: syscall.SIGINT, sigName: "SIGINT", forward: false},
				"success: forwards SIGTERM":      {sig: syscall.SIGTERM, sigName: "SIGTERM", forward: true},
				"success: mirrors child SIGTERM": {sig: syscall.SIGTERM, sigName: "SIGTERM", forward: false},
				"success: forwards SIGQUIT":      {sig: syscall.SIGQUIT, sigName: "SIGQUIT", forward: true},
				"success: mirrors child SIGQUIT": {sig: syscall.SIGQUIT, sigName: "SIGQUIT", forward: false},
			}

			for name, tt := range tests {
				t.Run(name, func(t *testing.T) {
					sb := slTPrepare(t, true)
					script := sb.launcher
					if entry.updater {
						script = sb.updater
					}
					got := slTRunSignal(t, sb, script, tt.sig, tt.sigName, tt.forward)
					want := slTOutcome{
						Status: slTForwardExitStatus,
						Log:    "caught:" + tt.sigName + "\n",
					}
					if !tt.forward {
						want = slTOutcome{
							Status: -1,
							Signal: tt.sig,
							Log:    "self:" + tt.sigName + "\n",
						}
					}
					if diff := gocmp.Diff(want, got); diff != "" {
						t.Errorf("signal outcome mismatch (-want +got):\n%s", diff)
					}
				})
			}
		})
	}
}
