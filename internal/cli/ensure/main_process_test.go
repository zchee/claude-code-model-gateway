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
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/cli/serveworker"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
	"github.com/zchee/claude-code-model-gateway/internal/venue"
)

func TestMain(m *testing.M) {
	venue.Require()
	if os.Getenv("MODEL_GATEWAY_TEST_SANDBOX") != "" && os.Getenv("ENSURE_REAL_SHIM_HELPER") == "1" {
		os.Exit(ensureTRunSubprocessDispatch())
	}
	goleak.VerifyTestMain(m)
}

func ensureTRunSubprocessDispatch() int {
	args := os.Args[1:]
	switch {
	case slices.Equal(args, []string{"--version"}):
		_, _ = fmt.Fprintln(os.Stdout, cmp.Or(os.Getenv("ENSURE_TEST_PROXY_VERSION"), "0.2.0"))
		return 0
	case slices.Equal(args, []string{"codex", "auth", "status"}):
		_, _ = io.WriteString(os.Stdout, "Signed in with a ChatGPT account\n")
		return 0
	case slices.Equal(args, []string{"serve", "--no-monitor"}):
		return ensureTRunProxyServe()
	case slices.Equal(args, []string{"version"}):
		_, _ = fmt.Fprintln(os.Stdout, cmp.Or(os.Getenv("ENSURE_TEST_SHIM_VERSION"), "1.0.0"))
		return 0
	case slices.Equal(args, []string{"serve-shim"}):
		return ensureTRunServeShim()
	case slices.Equal(args, []string{"serve-worker"}):
		if os.Getenv("ENSURE_TEST_SHIM_HOLD") == "1" {
			return ensureTRunHoldWorker()
		}
		return ensureTRunServeWorker()
	case len(args) == 4 && args[0] == "orphan-parent":
		return ensureTRunOrphanParent(args[1], args[2], args[3])
	default:
		_, _ = fmt.Fprintf(os.Stderr, "unexpected ensure subprocess args: %v\n", args)
		return 2
	}
}

func ensureTInstallationRoot() string {
	resolver := paths.New(os.LookupEnv, os.UserHomeDir, func() (string, error) {
		return "", errors.New("cwd unused")
	})
	if config.PluginRoot.Get(os.LookupEnv) != "" {
		if root, err := resolver.PluginRoot(""); err == nil {
			return root
		}
	}
	root, _ := resolver.GatewayHome()
	return root
}

func ensureTRunServeShim() int {
	ver := cmp.Or(os.Getenv("ENSURE_TEST_SHIM_VERSION"), "1.0.0")
	exe, err := os.Executable()
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	err = serveshim.Run(context.Background(), serveshim.Options{
		Environment: os.Environ(),
		Home:        os.UserHomeDir,
		Executable:  exe,
		Version:     ver,
		Stdout:      os.Stdout,
		Stderr:      os.Stderr,
		PluginRoot:  ensureTInstallationRoot(),
	})
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

func ensureTRunServeWorker() int {
	ver := cmp.Or(os.Getenv("ENSURE_TEST_SHIM_VERSION"), "1.0.0")
	err := serveworker.Run(context.Background(), serveworker.Options{
		Lookup:  os.LookupEnv,
		Home:    os.UserHomeDir,
		Cwd:     os.Getwd,
		Version: ver,
		Stdout:  os.Stdout,
		Stderr:  os.Stderr,
		Exit:    os.Exit,
	})
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

func ensureTRunProxyServe() int {
	portStr := cmp.Or(os.Getenv("PORT"), os.Getenv("CODEX_GATEWAY_PROXY_PORT"))
	if portStr == "" {
		_, _ = io.WriteString(os.Stderr, "proxy missing PORT\n")
		return 1
	}
	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	var lc net.ListenConfig
	ln, err := lc.Listen(sigCtx, "tcp4", "127.0.0.1:"+portStr)
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "proxy listen %s: %v\n", portStr, err)
		return 1
	}
	defer func() { _ = ln.Close() }()

	relayClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	defer relayClient.CloseIdleConnections()

	upstreamURL := os.Getenv("ENSURE_TEST_UPSTREAM_URL")
	delayFlag := os.Getenv("ENSURE_TEST_PROXY_DELAY_FLAG")
	delayMS, _ := strconv.Atoi(os.Getenv("ENSURE_TEST_PROXY_DELAY_MS"))

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/models" {
				if delayFlag != "" && delayMS > 0 && os.Remove(delayFlag) == nil {
					timer := time.NewTimer(time.Duration(delayMS) * time.Millisecond)
					select {
					case <-timer.C:
					case <-sigCtx.Done():
						timer.Stop()
						return
					case <-r.Context().Done():
						timer.Stop()
						return
					}
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"data":[{"id":"gpt-6-astra","display_name":"gpt-6-astra (codex)"}]}`)
				return
			}
			if r.URL.Path == "/v1/messages" && upstreamURL != "" {
				ensureTRelaySSE(w, r, relayClient, upstreamURL+"/v1/messages")
				return
			}
			http.NotFound(w, r)
		}),
	}
	srv.SetKeepAlivesEnabled(false)
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()
	select {
	case <-sigCtx.Done():
		_ = srv.Close()
		<-errCh
		return 0
	case serveErr := <-errCh:
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			_, _ = fmt.Fprintln(os.Stderr, serveErr)
			return 1
		}
		return 0
	}
}

func ensureTRelaySSE(w http.ResponseWriter, r *http.Request, client *http.Client, target string) {
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, target, r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	resp, err := client.Do(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer func() { _ = resp.Body.Close() }()
	for k, vv := range resp.Header {
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	buf := make([]byte, 1024)
	for {
		n, rErr := resp.Body.Read(buf)
		if n > 0 {
			_, _ = w.Write(buf[:n])
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
		}
		if rErr != nil {
			break
		}
	}
}

func ensureTRunHoldWorker() int {
	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	var lc net.ListenConfig
	ln, err := lc.Listen(sigCtx, "tcp4", "127.0.0.1:0")
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = ln.Close() }()
	port := ln.Addr().(*net.TCPAddr).Port

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	}
	srv.SetKeepAlivesEnabled(false)
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()

	report := os.NewFile(3, "report")
	_, _ = fmt.Fprintf(report, "%d %d\n", os.Getpid(), port)
	_ = report.Close()

	select {
	case <-sigCtx.Done():
		_ = srv.Close()
		<-errCh
		return 0
	case <-errCh:
		return 0
	}
}

func ensureTRunOrphanParent(stateDir, exeBin, ver string) int {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	parentID, err := procinfo.New(nil).Identity(ctx, os.Getpid())
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}

	reportR, reportW, err := os.Pipe()
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	cmd := exec.CommandContext(context.WithoutCancel(ctx), exeBin, "serve-worker")
	cmd.Env = append(slices.Clone(os.Environ()), "ENSURE_TEST_SHIM_HOLD=1", "ENSURE_TEST_SHIM_VERSION="+ver)
	cmd.ExtraFiles = []*os.File{reportW}
	if err := cmd.Start(); err != nil {
		_ = errors.Join(reportR.Close(), reportW.Close())
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	_ = reportW.Close()

	_ = reportR.SetReadDeadline(time.Now().Add(5 * time.Second))
	line, readErr := bufio.NewReader(reportR).ReadString('\n')
	_ = reportR.Close()
	if readErr != nil {
		_ = cmd.Process.Kill()
		_, _ = fmt.Fprintln(os.Stderr, readErr)
		return 1
	}
	fields := strings.Fields(line)
	if len(fields) != 2 {
		_ = cmd.Process.Kill()
		return 1
	}
	orphanPID, perr := strconv.Atoi(fields[0])
	if perr != nil || orphanPID <= 0 {
		_ = cmd.Process.Kill()
		return 1
	}
	orphanID, err := procinfo.New(nil).Identity(ctx, orphanPID)
	if err != nil {
		_ = cmd.Process.Kill()
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	_, recErr := workerproc.Births{Root: stateDir}.Record(ctx, workerproc.Birth{
		SchemaVersion: 1,
		PID:           orphanPID,
		StartToken:    orphanID.StartToken,
		StartedAt:     procinfo.LegacyStart(orphanID.Birth),
		Argv:          orphanID.Argv,
		StateRoot:     stateDir,
		Generation:    "stale-orphan-gen",
		Version:       ver,
		Image: procinfo.Image{
			Path:   exeBin,
			Device: orphanID.Image.Device,
			Inode:  orphanID.Image.Inode,
		},
		Parent: workerproc.BirthParent{
			PID:        parentID.PID,
			StartToken: parentID.StartToken,
			StartedAt:  procinfo.LegacyStart(parentID.Birth),
			Argv:       parentID.Argv,
		},
	})
	if recErr != nil {
		_ = cmd.Process.Kill()
		_, _ = fmt.Fprintln(os.Stderr, recErr)
		return 1
	}
	outReport := os.NewFile(3, "parent-report")
	_, _ = fmt.Fprintf(outReport, "%d %s %d\n", orphanPID, fields[1], parentID.PID)
	_ = outReport.Close()
	return 0
}
