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

package cli_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/cli"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

const cmdStopJunctionLimit = 10 * time.Second

// TestStopPreservesCacheJunctionForeignOwner verifies that model-gateway stop treats a listener launched through a
// symlink/junction inside the local plugin cache whose physical target lies outside the cache as a foreign install
// root, exiting 1, reporting "belongs to a different install root", and leaving the listener unsignaled.
func TestStopPreservesCacheJunctionForeignOwner(t *testing.T) {
	image := os.Getenv(gatewaytest.NativeImageKey)
	if image == "" {
		t.Fatalf("infrastructure: missing %s", gatewaytest.NativeImageKey)
	}
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(home, "state")
	stage := filepath.Join(home, "stage")
	work := filepath.Join(home, "work")
	foreignRoot := filepath.Join(home, "dev", "foreign-model-gateway")
	cacheDir := filepath.Join(home, ".claude", "plugins", "cache", "eigenwise-toolshed", "model-gateway")
	junctionRoot := filepath.Join(cacheDir, "0.48.0")
	newerRoot := filepath.Join(cacheDir, "0.50.0")
	for _, d := range []string{state, stage, work, filepath.Join(foreignRoot, "bin"), filepath.Join(newerRoot, "bin")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for _, script := range []string{
		filepath.Join(foreignRoot, "bin", "model-gateway.js"),
		filepath.Join(newerRoot, "bin", "model-gateway.js"),
	} {
		if err := os.WriteFile(script, []byte("// fixture\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(foreignRoot, junctionRoot); err != nil {
		t.Fatal(err)
	}

	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	lnFile, err := ln.(*net.TCPListener).File()
	_ = ln.Close()
	if err != nil {
		t.Fatal(err)
	}

	env := gatewaytest.NewEnv(home, nil, nil, map[string]string{gatewaytest.NativeImageKey: image})
	trial, err := gatewaytest.PrepareNativeFixture(env, stage, gatewaytest.NativeStandIn, false)
	if err != nil {
		_ = lnFile.Close()
		t.Fatalf("PrepareNativeFixture: %v", err)
	}
	t.Cleanup(func() {
		if err := trial.Close(); err != nil {
			t.Errorf("trial Close: %v", err)
		}
	})
	path, err := trial.VerifiedPath()
	if err != nil {
		_ = lnFile.Close()
		t.Fatalf("VerifiedPath: %v", err)
	}

	cmd := &exec.Cmd{
		Path:       path,
		Args:       []string{"node", filepath.Join(junctionRoot, "bin", "model-gateway.js"), "serve-shim"},
		Env:        []string{},
		Dir:        work,
		ExtraFiles: []*os.File{lnFile},
	}
	if err := cmd.Start(); err != nil {
		_ = lnFile.Close()
		t.Fatalf("start foreign listener fixture: %v", err)
	}
	_ = lnFile.Close()
	waited := false
	t.Cleanup(func() {
		if !waited {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	})

	ctx, cancel := context.WithTimeout(t.Context(), cmdStopJunctionLimit)
	defer cancel()
	peer, err := trial.Accept(ctx, gatewaytest.NativeStandIn)
	if err != nil {
		t.Fatalf("Accept foreign fixture: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	if peer.PID() != cmd.Process.Pid {
		t.Fatalf("peer PID %d != started PID %d", peer.PID(), cmd.Process.Pid)
	}
	if err := peer.Admit(cmd.Process.Pid); err != nil {
		t.Fatalf("Admit: %v", err)
	}
	if _, err := peer.ReadReady(ctx); err != nil {
		t.Fatalf("ReadReady: %v", err)
	}

	stopEnv := map[string]string{
		"HOME":                           home,
		"MODEL_GATEWAY_STATE_DIR":        state,
		"CLAUDE_PLUGIN_ROOT":             newerRoot,
		"CODEX_GATEWAY_PORT":             strconv.Itoa(port),
		"CODEX_GATEWAY_PROBE_TIMEOUT_MS": "10000",
	}
	environ := make([]string, 0, len(stopEnv))
	for k, v := range stopEnv {
		environ = append(environ, k+"="+v)
	}
	var stdout, stderr bytes.Buffer
	status := cli.RunProcess([]string{"model-gateway", "stop"}, strings.NewReader(""), &stdout, &stderr, cli.Process{
		Lookup:     func(k string) (string, bool) { v, ok := stopEnv[k]; return v, ok },
		Environ:    func() []string { return environ },
		Home:       func() (string, error) { return home, nil },
		Cwd:        func() (string, error) { return home, nil },
		Executable: func() (string, error) { return filepath.Join(newerRoot, "bin", "model-gateway"), nil },
	})

	if status != 1 {
		t.Errorf("stop exit status = %d; want 1 (stdout=%q stderr=%q)", status, stdout.String(), stderr.String())
	}
	wantPrefix := fmt.Sprintf("model-gateway: refusing to stop PID %d on :%d; it belongs to a different install root (", cmd.Process.Pid, port)
	if !strings.HasPrefix(stdout.String(), wantPrefix) {
		t.Errorf("stop stdout = %q; want prefix %q", stdout.String(), wantPrefix)
	}
	if stdout.String() != stderr.String() {
		t.Errorf("stdout %q != stderr %q", stdout.String(), stderr.String())
	}

	releaseErr := peer.Release(ctx)
	waited = true
	ps, waitErr := cmd.Process.Wait()
	if releaseErr != nil || waitErr != nil || !ps.Exited() || ps.ExitCode() != 0 {
		t.Errorf("foreign listener did not survive unsignaled: release=%v wait=%v state=%v", releaseErr, waitErr, ps)
	}
}
