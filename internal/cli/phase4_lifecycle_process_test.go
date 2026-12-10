// Copyright 2026 The claude-model-gateway Authors.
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
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	cliDoctor "github.com/zchee/claude-model-gateway/internal/cli/doctor"
	cliEnsure "github.com/zchee/claude-model-gateway/internal/cli/ensure"
	cliGate "github.com/zchee/claude-model-gateway/internal/cli/readinessgate"
	cliSetup "github.com/zchee/claude-model-gateway/internal/cli/setup"
	cliStatus "github.com/zchee/claude-model-gateway/internal/cli/status"
	"github.com/zchee/claude-model-gateway/internal/controlauth"
	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
	"github.com/zchee/claude-model-gateway/internal/release"
	"github.com/zchee/claude-model-gateway/internal/upstreamstate"
)

func cliPhase4RunShimChild() int {
	stateDir := os.Getenv("PHASE4_SHIM_STATE_DIR")
	wantPort := os.Getenv("PHASE4_SHIM_PORT")
	upstreamURL := os.Getenv("PHASE4_SHIM_UPSTREAM")
	ver := os.Getenv("PHASE4_SHIM_VERSION")
	healthTrace := os.Getenv("PHASE4_SHIM_HEALTH_TRACE")
	if stateDir == "" || wantPort == "" || ver == "" {
		_, _ = io.WriteString(os.Stderr, "phase4 shim child requires stateDir, port, and version\n")
		return 1
	}
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	token, err := controlauth.EnsureToken(filepath.Join(stateDir, "control-token"), rand.Reader)
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}

	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp4", "127.0.0.1:"+wantPort)
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = ln.Close() }()
	actualPort := ln.Addr().(*net.TCPAddr).Port

	id, err := procinfo.New(nil).Identity(context.Background(), os.Getpid())
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	rec := procinfo.Record{
		Role:       "supervisor",
		PID:        id.PID,
		StartedAt:  procinfo.LegacyStart(id.Birth),
		Command:    strings.Join(id.Argv, " "),
		Port:       uint16(actualPort),
		StateRoot:  stateDir,
		Generation: "phase4-gen",
		StartToken: id.StartToken,
		Version:    ver,
		Image: procinfo.Image{
			Path:   id.Image.Path,
			Device: id.Image.Device,
			Inode:  id.Image.Inode,
		},
	}
	wire, err := json.Marshal(rec)
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := os.WriteFile(filepath.Join(stateDir, "guardian.pid.json"), append(wire, '\n'), 0o600); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := os.WriteFile(filepath.Join(stateDir, "guardian.pid"), fmt.Appendf(nil, "%d\n", id.PID), 0o600); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}

	relayClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	defer relayClient.CloseIdleConnections()

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/healthz":
				if healthTrace != "" {
					trace, err := os.OpenFile(healthTrace, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
					if err != nil {
						http.Error(w, err.Error(), http.StatusInternalServerError)
						return
					}
					_, writeErr := io.WriteString(trace, "health\n")
					if err := errors.Join(writeErr, trace.Close()); err != nil {
						http.Error(w, err.Error(), http.StatusInternalServerError)
						return
					}
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(w, `{"ok":true,"version":%q,"supervisorVersion":%q,"models":1,"proxyRecovery":true,"supervisorPid":%d}`, ver, ver, os.Getpid())
			case "/v1/models":
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"object":"list","data":[{"id":"claude-gpt-6-astra[1m]"}]}`)
			case "/restart":
				if !controlauth.Authenticated(r, token, []int{actualPort}, false) {
					http.Error(w, "unauthorized", http.StatusUnauthorized)
					return
				}
				w.WriteHeader(http.StatusAccepted)
				_, _ = io.WriteString(w, `{"restarting":true}`)
			case "/v1/messages":
				if upstreamURL == "" {
					http.Error(w, "no upstream configured", http.StatusBadGateway)
					return
				}
				req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, upstreamURL+"/v1/messages", r.Body)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadGateway)
					return
				}
				resp, err := relayClient.Do(req)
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
			default:
				http.NotFound(w, r)
			}
		}),
	}
	go func() { _ = srv.Serve(ln) }()

	// Direct RunFixtureWithin (without DispatchHelper) attaches ExtraFiles[0] at fd 3.
	report := os.NewFile(3, "report")
	_, _ = fmt.Fprintf(report, "%d %d\n", id.PID, actualPort)
	_ = report.Close()

	_, _ = io.Copy(io.Discard, os.Stdin)
	_ = srv.Shutdown(context.Background())
	return 0
}

func cliPhase4CopySelf(t *testing.T, dst string) {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		t.Fatal(err)
	}
	src, err := os.Open(self)
	if err != nil {
		t.Fatal(err)
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o700)
	if err != nil {
		_ = src.Close()
		t.Fatal(err)
	}
	_, cpErr := io.Copy(out, src)
	if err := errors.Join(cpErr, out.Close(), src.Close(), os.Chmod(dst, 0o700)); err != nil {
		t.Fatal(err)
	}
}

type cliPhase4ShimProc struct {
	pid    int
	port   string
	stdinW *os.File
	done   <-chan struct{}
	join   func() error
}

func cliPhase4StartShimProc(t *testing.T, root, stateDir, wantPort, upstreamURL, ver string, healthTrace ...string) (*cliPhase4ShimProc, func()) {
	t.Helper()
	binDir, err := os.MkdirTemp(root, "phase4-shim-*")
	if err != nil {
		t.Fatal(err)
	}
	shimExe := filepath.Join(binDir, "model-gateway")
	cliPhase4CopySelf(t, shimExe)
	env := gatewaytest.NewEnv(root, nil, nil, map[string]string{
		"PHASE4_SHIM_HELPER":    "1",
		"PHASE4_SHIM_STATE_DIR": stateDir,
		"PHASE4_SHIM_PORT":      wantPort,
		"PHASE4_SHIM_UPSTREAM":  upstreamURL,
		"PHASE4_SHIM_VERSION":   ver,
	})
	if len(healthTrace) != 0 {
		env["PHASE4_SHIM_HEALTH_TRACE"] = healthTrace[0]
	}
	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	reportR, reportW, err := os.Pipe()
	if err != nil {
		_, _ = stdinR.Close(), stdinW.Close()
		t.Fatal(err)
	}
	var outBuf bytes.Buffer
	cmd := &exec.Cmd{
		Path:       shimExe,
		Args:       []string{shimExe, "serve-shim"},
		Dir:        root,
		WaitDelay:  5 * time.Second,
		Stdin:      stdinR,
		Stdout:     &outBuf,
		Stderr:     &outBuf,
		ExtraFiles: []*os.File{reportW},
	}
	var runErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		runErr = env.RunFixtureWithin(cmd, 30*time.Second)
		_ = reportW.Close()
	}()
	join := sync.OnceValue(func() error {
		<-done
		return runErr
	})
	cleanup := sync.OnceFunc(func() {
		_ = stdinW.Close()
		_ = join()
		_ = stdinR.Close()
		_ = reportR.Close()
	})
	t.Cleanup(cleanup)

	if err := reportR.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		cleanup()
		t.Fatal(err)
	}
	line, err := bufio.NewReader(reportR).ReadString('\n')
	if err != nil {
		cleanup()
		t.Fatalf("phase4 shim helper failed to report: %v (run=%v out=%q)", err, join(), outBuf.String())
	}
	fields := strings.Fields(line)
	if len(fields) != 2 {
		cleanup()
		t.Fatalf("phase4 shim helper line = %q, want pid port", line)
	}
	pid, err := strconv.Atoi(fields[0])
	if err != nil {
		cleanup()
		t.Fatal(err)
	}
	return &cliPhase4ShimProc{
		pid:    pid,
		port:   fields[1],
		stdinW: stdinW,
		done:   done,
		join:   join,
	}, cleanup
}

func cliPhase4WriteFile(t *testing.T, path, content string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
}

func cliPhase4FreePort(t *testing.T) string {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
	_ = ln.Close()
	return port
}

func cliPhase4PortFromURL(t *testing.T, rawURL string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	_, port, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatal(err)
	}
	return port
}

func cliPhase4ShellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", "'\"'\"'") + "'" }

func cliPhase4BuildCall(env gatewaytest.Environment, home, project, exe, ver string, stdin io.Reader, logBuf, outBuf, errBuf *bytes.Buffer) cmdctx.Call {
	lookup := func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}
	environ := make([]string, 0, len(env))
	for _, k := range slices.Sorted(maps.Keys(env)) {
		environ = append(environ, k+"="+env[k])
	}
	return cmdctx.Call{
		Paths:      paths.New(lookup, func() (string, error) { return home, nil }, func() (string, error) { return project, nil }),
		Lookup:     lookup,
		Environ:    func() []string { return slices.Clone(environ) },
		Executable: func() (string, error) { return exe, nil },
		Version:    func() string { return ver },
		Cwd:        func() (string, error) { return project, nil },
		Stdin:      stdin,
		ReadInput: func(context.Context) ([]byte, error) {
			if stdin == nil {
				return nil, nil
			}
			return io.ReadAll(stdin)
		},
		Streams: argscan.Streams{Log: logBuf, Output: outBuf, Error: errBuf},
	}
}

func TestPhase4ShimStateConsistentAcrossCommands(t *testing.T) {
	const testVer = "1.2.3"
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(root, "home")
	project := filepath.Join(root, "project")
	stateDir := filepath.Join(home, ".claude", "claude-model-gateway")
	exe := filepath.Join(stateDir, "bin", "model-gateway")
	cliPhase4WriteFile(t, exe, "#!/bin/sh\necho "+testVer+"\n", 0o700)
	if err := os.MkdirAll(project, 0o700); err != nil {
		t.Fatal(err)
	}

	gtEnv := gatewaytest.NewEnv(home, nil, nil, nil)
	proxySrv := gtEnv.StartUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"object":"list","data":[]}`)
	}))
	proxyPort := cliPhase4PortFromURL(t, proxySrv)

	shim, _ := cliPhase4StartShimProc(t, root, stateDir, "0", "", testVer)
	gtEnv["CODEX_GATEWAY_PORT"] = shim.port
	gtEnv["CODEX_GATEWAY_WORKER_PORT"] = shim.port
	gtEnv["CODEX_GATEWAY_PROXY_PORT"] = proxyPort
	cliPhase4WriteFile(t, gtEnv["CODEX_GATEWAY_HOSTS_FILE"], "127.0.0.1 localhost\n", 0o600)

	proxyScript := "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo \"claude-code-proxy 0.2.0\"; exit 0; fi\nif [ \"$1\" = \"codex\" ]; then echo \"Signed in with a ChatGPT account\"; exit 0; fi\nexit 0\n"
	cliPhase4WriteFile(t, filepath.Join(stateDir, "bin", "claude-code-proxy"), proxyScript, 0o700)

	nativeResp := `{"type":"control_response","response":{"response":{"models":[{"value":"opus","displayName":"Opus","resolvedModel":"claude-opus-5-5[1m]"},{"value":"sonnet","displayName":"Sonnet","resolvedModel":"claude-sonnet-5-5[1m]"},{"value":"fable","displayName":"Fable","resolvedModel":"claude-fable-5-1[1m]"}]}}}`
	wiredResp := `{"type":"control_response","response":{"response":{"models":[{"value":"opus","displayName":"Opus","resolvedModel":"claude-opus-5-5[1m]"},{"value":"sonnet","displayName":"Sonnet","resolvedModel":"claude-sonnet-5-5[1m]"},{"value":"fable","displayName":"Fable","resolvedModel":"claude-fable-5-1[1m]"},{"value":"claude-codex-gpt-6.1-sol[1m]","displayName":"GPT-6.1-sol","resolvedModel":"claude-codex-gpt-6.1-sol[1m]"}]}}}`
	claudeBin := filepath.Join(home, "bin", "fake-claude")
	claudeScript := fmt.Sprintf("#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo \"2.1.332 (Claude Code)\"; exit 0; fi\nif [ -n \"$ANTHROPIC_BASE_URL\" ]; then printf '%%s\\n' %s; else printf '%%s\\n' %s; fi\n", cliPhase4ShellQuote(wiredResp), cliPhase4ShellQuote(nativeResp))
	cliPhase4WriteFile(t, claudeBin, claudeScript, 0o700)
	gtEnv["CODEX_GATEWAY_CLAUDE_BIN"] = claudeBin

	shimURL := "http://127.0.0.1:" + shim.port
	cliPhase4WriteFile(t, filepath.Join(project, ".claude", "settings.local.json"), fmt.Sprintf(`{"env":{"ANTHROPIC_BASE_URL":%q}}`+"\n", shimURL), 0o600)

	var statusLog, statusOut, statusErr bytes.Buffer
	statusCode := cliStatus.Run(t.Context(), cliPhase4BuildCall(gtEnv, home, project, exe, testVer, nil, &statusLog, &statusOut, &statusErr))
	if diff := gocmp.Diff(0, statusCode); diff != "" {
		t.Fatalf("status exit (-want +got):\n%s; log=%q err=%q", diff, statusLog.String(), statusErr.String())
	}

	var docLog, docOut, docErr bytes.Buffer
	docCode := cliDoctor.Run(t.Context(), cliPhase4BuildCall(gtEnv, home, project, exe, testVer, nil, &docLog, &docOut, &docErr))
	if diff := gocmp.Diff(0, docCode); diff != "" {
		t.Errorf("doctor exit (-want +got):\n%s; log=%q err=%q", diff, docLog.String(), docErr.String())
	}

	var ensLog, ensOut, ensErr bytes.Buffer
	ensLC := cliEnsure.Lifecycle{
		Start: func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
			return launch.Outcome{OK: true}, nil
		},
		RunPickerGuard: func(context.Context, cmdctx.Call) error { return nil },
	}
	ensCode := cliEnsure.Run(cliEnsure.WithLifecycle(t.Context(), ensLC), cliPhase4BuildCall(gtEnv, home, project, exe, testVer, nil, &ensLog, &ensOut, &ensErr), false)
	if diff := gocmp.Diff(0, ensCode); diff != "" {
		t.Fatalf("ensure exit (-want +got):\n%s; log=%q err=%q", diff, ensLog.String(), ensErr.String())
	}

	wantLine := fmt.Sprintf("shim (model router) on :%s: running-ours (serving %s)", shim.port, testVer)
	for cmdName, output := range map[string]string{
		"status": statusLog.String() + statusOut.String(),
		"doctor": docLog.String() + docOut.String(),
		"ensure": ensLog.String() + ensOut.String(),
	} {
		if !strings.Contains(output, wantLine) {
			t.Errorf("%s output missing %q\ngot:\n%s", cmdName, wantLine, output)
		}
	}
}

func TestPhase4InstalledRecoveryAndSetupLifecycle(t *testing.T) {
	const testVer = "1.2.3"
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(root, "home")
	project := filepath.Join(root, "project")
	stateDir := filepath.Join(home, ".claude", "claude-model-gateway")
	exe := filepath.Join(stateDir, "bin", "model-gateway")
	cliPhase4WriteFile(t, exe, "#!/bin/sh\necho "+testVer+"\n", 0o700)
	if err := os.MkdirAll(project, 0o700); err != nil {
		t.Fatal(err)
	}

	var holdStream atomic.Bool
	streamStarted := make(chan struct{}, 4)
	streamRelease := make(chan struct{})
	var releaseOnce sync.Once
	gtEnv := gatewaytest.NewEnv(home, nil, nil, nil)
	upstreamSrv := gtEnv.StartUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"data":[{"id":"gpt-6-astra"}]}`)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "event: message_start\ndata: {\"type\":\"message_start\"}\n\n")
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		if holdStream.Load() {
			select {
			case streamStarted <- struct{}{}:
			default:
			}
			<-streamRelease
		}
		_, _ = io.WriteString(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"recovered fixture stream\"}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
	}))

	shimPort := cliPhase4FreePort(t)
	gtEnv["CODEX_GATEWAY_PORT"] = shimPort
	gtEnv["CODEX_GATEWAY_WORKER_PORT"] = shimPort
	gtEnv["CODEX_GATEWAY_PROXY_PORT"] = cliPhase4PortFromURL(t, upstreamSrv)
	gtEnv["ANTHROPIC_BASE_URL"] = "http://127.0.0.1:" + shimPort
	cliPhase4WriteFile(t, gtEnv["CODEX_GATEWAY_HOSTS_FILE"], "127.0.0.1 localhost\n", 0o600)

	proxyV1 := filepath.Join(root, "stage-proxy-v1")
	proxyV2 := filepath.Join(root, "stage-proxy-v2")
	cliPhase4WriteFile(t, proxyV1, "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo \"claude-code-proxy 1.0.0\"; exit 0; fi\nif [ \"$1\" = \"codex\" ]; then echo \"Signed in with a ChatGPT account\"; exit 0; fi\nexit 0\n", 0o700)
	cliPhase4WriteFile(t, proxyV2, "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo \"claude-code-proxy 2.0.0\"; exit 0; fi\nif [ \"$1\" = \"codex\" ]; then echo \"Signed in with a ChatGPT account\"; exit 0; fi\nexit 0\n", 0o700)
	proxyBin := filepath.Join(stateDir, "bin", "claude-code-proxy")
	v1Bytes, err := os.ReadFile(proxyV1)
	if err != nil {
		t.Fatal(err)
	}
	cliPhase4WriteFile(t, proxyBin, string(v1Bytes), 0o700)
	cliPhase4WriteFile(t, filepath.Join(project, ".claude", "settings.local.json"), fmt.Sprintf(`{"env":{"ANTHROPIC_BASE_URL":%q}}`+"\n", gtEnv["ANTHROPIC_BASE_URL"]), 0o600)

	cliPhase4WriteFile(t, filepath.Join(stateDir, "guardian.pid"), "2147483647\n", 0o600)
	cliPhase4WriteFile(t, filepath.Join(stateDir, "shim-supervisor-failure.txt"), `{"supervisorPid":2147483647,"generation":"old-boot","message":"old failure"}`+"\n", 0o600)

	var supMu sync.Mutex
	var currentSup *cliPhase4ShimProc
	var currentCleanup func()
	startSupervisor := func() (*cliPhase4ShimProc, error) {
		supMu.Lock()
		defer supMu.Unlock()
		if currentSup != nil {
			select {
			case <-currentSup.done:
				currentSup = nil
			default:
				return currentSup, nil
			}
		}
		proc, cleanup := cliPhase4StartShimProc(t, root, stateDir, shimPort, upstreamSrv, testVer)
		currentSup = proc
		currentCleanup = cleanup
		return proc, nil
	}
	stopSupervisor := func() {
		supMu.Lock()
		cleanup := currentCleanup
		currentSup = nil
		currentCleanup = nil
		supMu.Unlock()
		if cleanup != nil {
			cleanup()
		}
	}

	runGate := func(event string) (int, string) {
		lc := cliGate.Lifecycle{
			Recover: func(context.Context, cmdctx.Call) (launch.Outcome, error) {
				stopped, err := lifecycle.Files{StateDir: stateDir}.StopMarkerPresent()
				if err != nil {
					return launch.Outcome{}, err
				}
				if stopped {
					return launch.Outcome{OK: false, Reason: launch.Admit(launch.StartRequest{Operation: "recover"}, true, true)}, nil
				}
				if _, err := startSupervisor(); err != nil {
					return launch.Outcome{}, err
				}
				return launch.Outcome{OK: true}, nil
			},
		}
		var lBuf, oBuf, eBuf bytes.Buffer
		call := cliPhase4BuildCall(gtEnv, home, project, exe, testVer, strings.NewReader(fmt.Sprintf(`{"hook_event_name":%q}`, event)), &lBuf, &oBuf, &eBuf)
		return cliGate.Run(cliGate.WithLifecycle(t.Context(), lc), call), eBuf.String()
	}

	var gateWG sync.WaitGroup
	gateRes := make(chan struct {
		code   int
		stderr string
	}, 2)
	for _, ev := range []string{"SessionStart", "UserPromptSubmit"} {
		gateWG.Go(func() {
			c, e := runGate(ev)
			gateRes <- struct {
				code   int
				stderr string
			}{c, e}
		})
	}
	gateWG.Wait()
	close(gateRes)
	for r := range gateRes {
		if r.code != 0 {
			t.Fatalf("concurrent cold readiness-gate exited %d: %s", r.code, r.stderr)
		}
	}

	sup1Raw, err := os.ReadFile(filepath.Join(stateDir, "guardian.pid"))
	if err != nil {
		t.Fatal(err)
	}
	sup1Str := strings.TrimSpace(string(sup1Raw))
	if sup1Str == "2147483647" || sup1Str == "" {
		t.Fatalf("guardian.pid remained stale: %q", sup1Str)
	}

	streamClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	defer streamClient.CloseIdleConnections()

	readStream := func() string {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, gtEnv["ANTHROPIC_BASE_URL"]+"/v1/messages", strings.NewReader(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := streamClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("stream status = %d, want 200", resp.StatusCode)
		}
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}

	holdStream.Store(true)
	streamBodyCh := make(chan string, 1)
	go func() { streamBodyCh <- readStream() }()
	select {
	case <-streamStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for held SSE stream")
	}

	if c, e := runGate("UserPromptSubmit"); c != 0 {
		releaseOnce.Do(func() { close(streamRelease) })
		t.Fatalf("healthy prompt readiness-gate failed (%d): %s", c, e)
	}
	releaseOnce.Do(func() { close(streamRelease) })
	holdStream.Store(false)
	if body := <-streamBodyCh; !strings.Contains(body, "recovered fixture stream") {
		t.Fatalf("SSE stream missing body: %q", body)
	}

	sup1PID, err := strconv.Atoi(sup1Str)
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(sup1PID, syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL(%d): %v", sup1PID, err)
	}
	select {
	case <-currentSup.done:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for supervisor PID %d exit after SIGKILL", sup1PID)
	}

	if c, e := runGate("UserPromptSubmit"); c != 0 {
		t.Fatalf("post-SIGKILL recovery readiness-gate exited %d: %s", c, e)
	}
	sup2Raw, err := os.ReadFile(filepath.Join(stateDir, "guardian.pid"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(sup2Raw)) == sup1Str {
		t.Fatalf("guardian.pid stayed at dead PID %s after SIGKILL recovery", sup1Str)
	}
	if body := readStream(); !strings.Contains(body, "recovered fixture stream") {
		t.Fatalf("post-SIGKILL stream missing body: %q", body)
	}

	upStore := upstreamstate.Store{Dir: stateDir, Now: time.Now}
	if _, err := upStore.SetBlocked(http.StatusUnauthorized, "fixture expired login", nil); err != nil {
		t.Fatal(err)
	}
	if c, e := runGate("UserPromptSubmit"); c != 0 {
		t.Fatalf("auth-latched Codex must not block healthy gate (%d): %s", c, e)
	}
	if b := upStore.ReadBlocked(); b == nil || b.StatusCode != http.StatusUnauthorized {
		t.Fatalf("gate must preserve 401 auth latch, got %+v", b)
	}
	upStore.ClearBlocked()

	if _, err := upStore.SetUnavailable(http.StatusServiceUnavailable); err != nil {
		t.Fatal(err)
	}
	if c, e := runGate("UserPromptSubmit"); c != 0 {
		t.Fatalf("503 latch must not block healthy gate (%d): %s", c, e)
	}
	if u := upStore.ReadUnavailable(); u == nil || u.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("gate must preserve 503 latch, got %+v", u)
	}
	upStore.ClearUnavailable()

	stopSupervisor()
	stopFile := lifecycle.Files{StateDir: stateDir}
	if err := os.WriteFile(filepath.Join(stateDir, "intentionally-stopped.json"), []byte(`{"stoppedAt":"2026-12-01T00:00:00Z"}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(filepath.Join(stateDir, "guardian.pid"))
	_ = os.Remove(filepath.Join(stateDir, "guardian.pid.json"))

	if c, e := runGate("UserPromptSubmit"); c != 2 || !strings.Contains(e, "intentionally stopped") {
		t.Fatalf("stopped gate = (%d, %q); want (2, intentionally stopped)", c, e)
	}

	makeSetupLC := func(stageFile string) cliSetup.Lifecycle {
		return cliSetup.Lifecycle{
			StageProxy: func(_ context.Context, _ release.Client, stageDir, _, _ string) (string, error) {
				out := filepath.Join(stageDir, "claude-code-proxy")
				data, err := os.ReadFile(stageFile)
				if err != nil {
					return "", err
				}
				return out, os.WriteFile(out, data, 0o700)
			},
			Start: func(_ context.Context, _ cmdctx.Call, req launch.StartRequest, _ func(string)) (launch.Outcome, error) {
				if req.ResumeIntent {
					_ = os.Remove(filepath.Join(stateDir, "intentionally-stopped.json"))
				}
				if _, err := startSupervisor(); err != nil {
					return launch.Outcome{}, err
				}
				return launch.Outcome{OK: true}, nil
			},
		}
	}

	var maintLog, maintOut, maintErr bytes.Buffer
	maintCode := cliSetup.Run(cliSetup.WithLifecycle(t.Context(), makeSetupLC(proxyV1)), cliPhase4BuildCall(gtEnv, home, project, exe, testVer, nil, &maintLog, &maintOut, &maintErr), true)
	if diff := gocmp.Diff(0, maintCode); diff != "" {
		t.Fatalf("maintenance setup exit (-want +got):\n%s; log=%q err=%q", diff, maintLog.String(), maintErr.String())
	}
	if stopped, err := stopFile.StopMarkerPresent(); err != nil || !stopped {
		t.Fatalf("maintenance setup must preserve stop marker (stopped=%t err=%v)", stopped, err)
	}
	if _, err := os.Stat(filepath.Join(stateDir, "guardian.pid")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("maintenance setup must create no guardian.pid, stat err=%v", err)
	}

	var resLog, resOut, resErr bytes.Buffer
	resCode := cliSetup.Run(cliSetup.WithLifecycle(t.Context(), makeSetupLC(proxyV1)), cliPhase4BuildCall(gtEnv, home, project, exe, testVer, nil, &resLog, &resOut, &resErr), false)
	if diff := gocmp.Diff(0, resCode); diff != "" {
		t.Fatalf("resume setup exit (-want +got):\n%s; log=%q err=%q", diff, resLog.String(), resErr.String())
	}
	if stopped, err := stopFile.StopMarkerPresent(); err != nil || stopped {
		t.Fatalf("explicit setup must clear stop marker (stopped=%t err=%v)", stopped, err)
	}
	if body := readStream(); !strings.Contains(body, "recovered fixture stream") {
		t.Fatalf("resumed stream missing body: %q", body)
	}

	// The proxy swap makes setup hand off, and a handoff refuses a proxy port held by a listener it cannot prove its
	// own, such as this in-process upstream. The shim reaches the upstream through PHASE4_SHIM_UPSTREAM, so the
	// configured proxy port moves to a reserved vacant one for the upgrade.
	gtEnv["CODEX_GATEWAY_PROXY_PORT"] = strconv.Itoa(gatewaytest.ReservePort(t, os.TempDir()))
	var upgLog, upgOut, upgErr bytes.Buffer
	upgCode := cliSetup.Run(cliSetup.WithLifecycle(t.Context(), makeSetupLC(proxyV2)), cliPhase4BuildCall(gtEnv, home, project, exe, testVer, nil, &upgLog, &upgOut, &upgErr), false)
	if diff := gocmp.Diff(0, upgCode); diff != "" {
		t.Fatalf("upgrade setup exit (-want +got):\n%s; log=%q err=%q", diff, upgLog.String(), upgErr.String())
	}
	if !strings.Contains(upgLog.String(), "restarting shim without dropping its listener") {
		t.Errorf("upgrade setup log missing restart exchange progress: %q", upgLog.String())
	}
	if body := readStream(); !strings.Contains(body, "recovered fixture stream") {
		t.Fatalf("post-upgrade stream missing body: %q", body)
	}
}
