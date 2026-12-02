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

package cli

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
)

func TestLaunchGatewayWithSeparateWorkerHealthPort(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(base, "home")
	project := filepath.Join(base, "project")
	stateDir := filepath.Join(home, ".claude", "model-gateway")
	emptyBin := filepath.Join(base, "empty-bin")
	for _, dir := range []string{home, project, filepath.Join(stateDir, "bin"), emptyBin} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	exePath := filepath.Join(stateDir, "bin", "model-gateway")
	if err := os.WriteFile(exePath, []byte("#!/bin/sh\necho 1.2.3\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	proxyPath := filepath.Join(stateDir, "bin", "claude-code-proxy")
	if err := os.WriteFile(proxyPath, []byte("#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo \"claude-code-proxy 0.2.0\"; fi\nexit 0\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	hostsFile := filepath.Join(base, "hosts")
	if err := os.WriteFile(hostsFile, []byte("127.0.0.1 localhost\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Bind an inert TCP listener on the public port so any connection attempt is counted and never reaches /healthz.
	var lc net.ListenConfig
	publicLn, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var publicConns atomic.Int32
	var acceptWG sync.WaitGroup
	acceptWG.Go(func() {
		for {
			conn, aErr := publicLn.Accept()
			if aErr != nil {
				return
			}
			publicConns.Add(1)
			_ = conn.Close()
		}
	})
	t.Cleanup(func() {
		_ = publicLn.Close()
		acceptWG.Wait()
	})
	publicPort := publicLn.Addr().(*net.TCPAddr).Port

	workerLn, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var workerHealthReqs atomic.Int32
	workerSrv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/healthz" {
				http.NotFound(w, r)
				return
			}
			workerHealthReqs.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"ok":true,"version":"1.2.3","supervisorVersion":"1.2.3","proxyRecovery":true}`)
		}),
	}
	workerServeDone := make(chan error, 1)
	go func() {
		workerServeDone <- workerSrv.Serve(workerLn)
	}()
	t.Cleanup(func() {
		_ = workerSrv.Close()
		<-workerServeDone
	})
	workerPort := workerLn.Addr().(*net.TCPAddr).Port

	if err := os.MkdirAll(filepath.Join(project, ".claude"), 0o700); err != nil {
		t.Fatal(err)
	}
	settings := fmt.Sprintf(`{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:%d"}}`+"\n", publicPort)
	if err := os.WriteFile(filepath.Join(project, ".claude", "settings.local.json"), []byte(settings), 0o600); err != nil {
		t.Fatal(err)
	}

	env := testEnv{
		"HOME":                           home,
		"USERPROFILE":                    home,
		"PATH":                           emptyBin + ":/usr/bin:/bin",
		"MODEL_GATEWAY_STATE_DIR":        stateDir,
		"CODEX_GATEWAY_HOSTS_FILE":       hostsFile,
		"CODEX_GATEWAY_CLAUDE_BIN":       filepath.Join(base, "missing-claude"),
		"CODEX_GATEWAY_PORT":             strconv.Itoa(publicPort),
		"CODEX_GATEWAY_WORKER_PORT":      strconv.Itoa(workerPort),
		"CODEX_GATEWAY_PROBE_TIMEOUT_MS": "500",
		"CODEX_GATEWAY_DRAIN_TIMEOUT_MS": "200",
	}
	environ := func() []string {
		out := make([]string, 0, len(env))
		for k, v := range env {
			out = append(out, k+"="+v)
		}
		return out
	}

	t.Run("success: launchGatewayWith readiness probe targets worker port", func(t *testing.T) {
		workerHealthReqs.Store(0)
		publicConns.Store(0)

		resolver := paths.New(env.lookup, func() (string, error) { return home, nil }, func() (string, error) { return project, nil })
		var logBuf, outBuf, errBuf bytes.Buffer
		gw, err := launchGatewayWith(
			env.lookup,
			resolver,
			argscan.Streams{Log: &logBuf, Output: &outBuf, Error: &errBuf},
			func() (string, error) { return exePath, nil },
			environ,
			"1.2.3",
			nil,
			false,
		)
		if err != nil {
			t.Fatalf("launchGatewayWith() error = %v", err)
		}
		if diff := gocmp.Diff(uint16(publicPort), gw.PublicPort); diff != "" {
			t.Errorf("PublicPort mismatch (-want +got):\n%s", diff)
		}
		if diff := gocmp.Diff(uint16(workerPort), gw.Shim.HealthPort); diff != "" {
			t.Errorf("Shim.HealthPort mismatch (-want +got):\n%s", diff)
		}
		probeCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if !gw.Readiness.Probe(probeCtx) {
			t.Fatal("Readiness.Probe() = false; want true from worker /healthz")
		}
		if workerHealthReqs.Load() != 1 {
			t.Errorf("worker /healthz requests = %d; want 1", workerHealthReqs.Load())
		}
		if publicConns.Load() != 0 {
			t.Errorf("inert public port connections = %d; want 0", publicConns.Load())
		}
	})

	t.Run("success: ensure probes worker port without connecting to inert public port", func(t *testing.T) {
		workerHealthReqs.Store(0)
		publicConns.Store(0)

		var stdout, stderr bytes.Buffer
		status := RunProcess(
			[]string{"model-gateway", "ensure"},
			strings.NewReader(""),
			&stdout,
			&stderr,
			Process{
				Lookup:     env.lookup,
				Environ:    environ,
				Home:       func() (string, error) { return home, nil },
				Cwd:        func() (string, error) { return project, nil },
				Executable: func() (string, error) { return exePath, nil },
			},
		)
		if status != 1 {
			t.Fatalf("ensure exit = %d; want 1 (unknown owner on public port); stdout=%q stderr=%q", status, stdout.String(), stderr.String())
		}
		if !strings.Contains(stderr.String(), "could not confirm the owner") {
			t.Errorf("ensure stderr = %q; want unknown-owner refusal", stderr.String())
		}
		if workerHealthReqs.Load() < 1 {
			t.Errorf("worker /healthz requests = %d; want >= 1", workerHealthReqs.Load())
		}
		if publicConns.Load() != 0 {
			t.Errorf("inert public port connections = %d; want 0", publicConns.Load())
		}
	})
}
