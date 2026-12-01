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
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

func realAdTLookupShell(t *testing.T) []byte {
	t.Helper()
	data, err := os.ReadFile("/bin/sh")
	if err != nil {
		t.Fatalf("read /bin/sh for staged fixture shell: %v", err)
	}
	return data
}

func realAdTStageShellFixture(t *testing.T, scriptBody string) (*realAdTSandbox, gatewaytest.Environment) {
	t.Helper()
	s := realAdTNewSandbox(t)
	shBytes := realAdTLookupShell(t)
	shRole := s.adapter.Pin.Roles[gatewaytest.RealRoleShell]
	shRole.SHA256 = realAdTWriteFile(t, shRole.Path, shBytes, 0o755)
	s.adapter.Pin.Roles[gatewaytest.RealRoleShell] = shRole

	hookPath := s.adapter.Pin.Roles[gatewaytest.RealRoleNewHookScript].Path
	hookSHA := realAdTWriteFile(t, hookPath, []byte(scriptBody), 0o755)
	hookRole := s.adapter.Pin.Roles[gatewaytest.RealRoleNewHookScript]
	hookRole.SHA256 = hookSHA
	s.adapter.Pin.Roles[gatewaytest.RealRoleNewHookScript] = hookRole

	hookEnv := gatewaytest.NewEnv(s.root, nil, map[string]string{
		"HOME":                     s.home,
		"USERPROFILE":              s.home,
		"PATH":                     s.binDir,
		"CODEX_GATEWAY_HOSTS_FILE": s.hosts,
		"CLAUDE_PLUGIN_ROOT":       s.cacheNewDir,
	}, nil)
	return s, hookEnv
}

func realAdTStatDevIno(t *testing.T, path string) (uint64, uint64) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("stat %s missing *syscall.Stat_t", path)
	}
	return st.Dev, st.Ino
}

func TestRealAdapterLinuxObservation(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: positive real execution captures PID start token exe cwd separate streams stdin EOF and reap": {
			run: func(t *testing.T) {
				script := "#!/bin/sh\n" +
					"in_val=$(cat)\n" +
					"printf 'out:%s' \"$in_val\"\n" +
					"printf 'err:line\\n' >&2\n" +
					"exit 7\n"
				s, hookEnv := realAdTStageShellFixture(t, script)
				wantCwdDev, wantCwdIno := realAdTStatDevIno(t, s.cwd)
				wantExeDev, wantExeIno := realAdTStatDevIno(t, s.adapter.Pin.Roles[gatewaytest.RealRoleShell].Path)

				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeManifestNew,
					Cmd:     &exec.Cmd{Path: s.adapter.Pin.Roles[gatewaytest.RealRoleShell].Path, Args: []string{s.adapter.Pin.Roles[gatewaytest.RealRoleShell].Path, "-c", s.newHookCmdStr}, Dir: s.cwd},
					Timeout: gatewaytest.ManifestHookTimeout,
					Stdin:   []byte(`{"session_id":"abc"}`),
				}
				obs, err, ok := realAdTCall(t, s.adapter, t.Context(), hookEnv, req)
				if !ok {
					return
				}
				if err != nil {
					t.Fatalf("Run() unexpected err = %v", err)
				}
				if !obs.Admitted || !obs.Exited || !obs.Reaped || obs.PID <= 0 || obs.StartToken == "" {
					t.Fatalf("incomplete Linux observation: %+v", obs)
				}
				if obs.ExitCode == nil || *obs.ExitCode != 7 {
					t.Errorf("ExitCode = %v, want 7", obs.ExitCode)
				}
				if obs.ExeDev != wantExeDev || obs.ExeInode != wantExeIno || obs.ExeSHA256 != s.adapter.Pin.Roles[gatewaytest.RealRoleShell].SHA256 {
					t.Errorf("exe identity mismatch: got (%d,%d,%x) want (%d,%d,%x)",
						obs.ExeDev, obs.ExeInode, obs.ExeSHA256, wantExeDev, wantExeIno, s.adapter.Pin.Roles[gatewaytest.RealRoleShell].SHA256)
				}
				if obs.CwdDev != wantCwdDev || obs.CwdInode != wantCwdIno {
					t.Errorf("cwd identity mismatch: got (%d,%d) want (%d,%d)", obs.CwdDev, obs.CwdInode, wantCwdDev, wantCwdIno)
				}
				wantOut := []byte(`out:{"session_id":"abc"}`)
				wantErr := []byte("err:line\n")
				if diff := gocmp.Diff(wantOut, obs.Stdout); diff != "" {
					t.Errorf("Stdout mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(wantErr, obs.Stderr); diff != "" {
					t.Errorf("Stderr mismatch (-want +got):\n%s", diff)
				}
				if obs.StdoutSHA256 != sha256.Sum256(wantOut) || obs.StderrSHA256 != sha256.Sum256(wantErr) {
					t.Errorf("stream SHA256 mismatch: out=%x err=%x", obs.StdoutSHA256, obs.StderrSHA256)
				}
				if _, statErr := os.Stat(fmt.Sprintf("/proc/%d", obs.PID)); !os.IsNotExist(statErr) {
					t.Errorf("reaped child /proc/%d still present: err=%v", obs.PID, statErr)
				}
			},
		},
		"error: timeout expiry kills hanging child and reaps before Run returns": {
			run: func(t *testing.T) {
				s, hookEnv := realAdTStageShellFixture(t, "#!/bin/sh\ntrap '' TERM\nread _ < \"${GATEWAYTEST_FIFO}\"\n")
				fifo := filepath.Join(s.root, "hang.fifo")
				if err := unix.Mkfifo(fifo, 0o600); err != nil {
					t.Fatal(err)
				}
				holdFD, err := os.OpenFile(fifo, os.O_RDWR, 0)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = holdFD.Close() })
				hookEnv["GATEWAYTEST_FIFO"] = fifo
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeManifestNew,
					Cmd:     &exec.Cmd{Path: s.adapter.Pin.Roles[gatewaytest.RealRoleShell].Path, Args: []string{s.adapter.Pin.Roles[gatewaytest.RealRoleShell].Path, "-c", s.newHookCmdStr}, Dir: s.cwd},
					Timeout: 200 * time.Millisecond,
				}
				obs, err, ok := realAdTCall(t, s.adapter, t.Context(), hookEnv, req)
				if !ok {
					return
				}
				if err == nil || !obs.TimedOut || !obs.Reaped || obs.PID <= 0 {
					t.Errorf("expected timed-out & reaped child: obs=%+v err=%v", obs, err)
				}
				if _, statErr := os.Stat(fmt.Sprintf("/proc/%d", obs.PID)); !os.IsNotExist(statErr) {
					t.Errorf("timed-out child /proc/%d not reaped: err=%v", obs.PID, statErr)
				}
			},
		},
		"error: caller cancellation stops running child and reaps before Run returns": {
			run: func(t *testing.T) {
				s, hookEnv := realAdTStageShellFixture(t, "#!/bin/sh\necho started\nread _ < \"${GATEWAYTEST_FIFO}\"\n")
				fifo := filepath.Join(s.root, "cancel.fifo")
				if err := unix.Mkfifo(fifo, 0o600); err != nil {
					t.Fatal(err)
				}
				holdFD, err := os.OpenFile(fifo, os.O_RDWR, 0)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = holdFD.Close() })
				hookEnv["GATEWAYTEST_FIFO"] = fifo
				ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
				defer cancel()
				req := gatewaytest.RealRequest{
					Kind:    gatewaytest.RealInvokeManifestNew,
					Cmd:     &exec.Cmd{Path: s.adapter.Pin.Roles[gatewaytest.RealRoleShell].Path, Args: []string{s.adapter.Pin.Roles[gatewaytest.RealRoleShell].Path, "-c", s.newHookCmdStr}, Dir: s.cwd},
					Timeout: gatewaytest.ManifestHookTimeout,
				}
				obs, err, ok := realAdTCall(t, s.adapter, ctx, hookEnv, req)
				if !ok {
					return
				}
				if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
					t.Errorf("expected context error on cancellation, got err=%v obs=%+v", err, obs)
				}
				if !obs.Canceled || !obs.Reaped || obs.PID <= 0 {
					t.Errorf("expected Canceled && Reaped && PID>0, got %+v", obs)
				}
				if _, statErr := os.Stat(fmt.Sprintf("/proc/%d", obs.PID)); !os.IsNotExist(statErr) {
					t.Errorf("cancelled child /proc/%d not reaped: err=%v", obs.PID, statErr)
				}
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tt.run(t)
		})
	}
}
