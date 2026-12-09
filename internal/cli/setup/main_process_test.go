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

package setup_test

import (
	"bufio"
	"context"
	json "encoding/json/v2"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"slices"
	"sync"
	"testing"

	"go.uber.org/goleak"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/venue"
)

type setupCliTShimCfg struct {
	BindPort             int    `json:"bindPort"`
	RestartStatus        int    `json:"restartStatus"`
	DrainStatus          int    `json:"drainStatus"`
	DrainExit            bool   `json:"drainExit"`
	HealthOK             bool   `json:"healthOk,omitempty"`
	CloseRestartConn     bool   `json:"closeRestartConn"`
	CloseDrainConn       bool   `json:"closeDrainConn"`
	CloseListenerOn404   bool   `json:"closeListenerOn404"`
	ExitOn404            bool   `json:"exitOn404"`
	HoldBefore404        bool   `json:"holdBefore404"`
	HoldBeforeDrainReply bool   `json:"holdBeforeDrainReply"`
	ReqLogPath           string `json:"reqLogPath"`
}

func TestMain(m *testing.M) {
	venue.Require()
	if slices.Equal(os.Args[1:], []string{"serve-shim"}) &&
		os.Getenv("MODEL_GATEWAY_TEST_SANDBOX") != "" &&
		os.Getenv("SETUP_TEST_SHIM_CFG") != "" {
		if err := setupCliTRunShimHelper(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	goleak.VerifyTestMain(m)
}

func TestGatewayFixtureHelper(t *testing.T) {
	gatewaytest.DispatchHelper(t, map[string]gatewaytest.HelperFunc{
		"decoy-node": func(t testing.TB, args []string) {
			setupCliTRunDecoyHelper(t, args, http.StatusNotFound, "")
		},
		"decoy-proxy-healthy": func(t testing.TB, args []string) {
			setupCliTRunDecoyHelper(t, args, http.StatusOK, `{"object":"list","data":[{"id":"gpt-5.4"}]}`)
		},
		"decoy-proxy-unhealthy": func(t testing.TB, args []string) {
			setupCliTRunDecoyHelper(t, args, http.StatusServiceUnavailable, "")
		},
	})
}

func setupCliTRunDecoyHelper(t testing.TB, args []string, status int, body string) {
	if len(args) < 1 {
		t.Fatal("decoy helper requires request log path argument")
	}
	reqLogPath := args[0]
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	var mu sync.Mutex
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			f, err := os.OpenFile(reqLogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
			if err == nil {
				_, _ = io.WriteString(f, r.Method+" "+r.URL.Path+"\n")
				_ = f.Close()
			}
			mu.Unlock()
			response := body
			if status == http.StatusOK && r.Method == http.MethodGet && r.URL.Path == "/healthz" {
				response = `{"ok":true}`
			}
			if response != "" {
				w.Header().Set("Content-Type", "application/json")
			}
			w.WriteHeader(status)
			if response != "" {
				_, _ = io.WriteString(w, response)
			}
		}),
	}
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ln)
	}()
	if _, err := io.WriteString(os.Stdout, "started\n"); err != nil {
		t.Fatal(err)
	}
	// DispatchHelper reserves fd 3 for cwd; fd 4 is the report pipe.
	report := os.NewFile(4, "report")
	if report == nil {
		t.Fatal("missing report fd")
	}
	if _, err := fmt.Fprintf(report, "%d %d\n", os.Getpid(), ln.Addr().(*net.TCPAddr).Port); err != nil {
		t.Fatal(err)
	}
	_ = report.Close()
	_, _ = io.Copy(io.Discard, os.Stdin)
	_ = srv.Close()
	<-serveErr
}

func setupCliTRunShimHelper() error {
	raw, err := os.ReadFile(os.Getenv("SETUP_TEST_SHIM_CFG"))
	if err != nil {
		return err
	}
	var cfg setupCliTShimCfg
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return err
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp4", fmt.Sprintf("127.0.0.1:%d", cfg.BindPort))
	if err != nil {
		return err
	}
	var closeOnce sync.Once
	closeListener := func() {
		closeOnce.Do(func() { _ = ln.Close() })
	}
	defer closeListener()

	var logMu sync.Mutex
	appendReq := func(entry string) {
		if cfg.ReqLogPath == "" {
			return
		}
		logMu.Lock()
		defer logMu.Unlock()
		f, err := os.OpenFile(cfg.ReqLogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return
		}
		_, _ = io.WriteString(f, entry+"\n")
		_ = f.Close()
	}

	handoffPipe := func() {
		closeListener()
		trigger := os.NewFile(4, "trigger")
		ack := os.NewFile(5, "ack")
		if trigger != nil {
			_, _ = io.WriteString(trigger, "1\n")
			_ = trigger.Close()
		}
		if ack != nil {
			_, _ = bufio.NewReader(ack).ReadString('\n')
			_ = ack.Close()
		}
	}

	exitSelf := make(chan struct{})
	var exitOnce sync.Once
	requestExit := func() {
		exitOnce.Do(func() { close(exitSelf) })
	}

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			appendReq(r.Method + " " + r.URL.Path)
			switch r.URL.Path {
			case "/restart":
				if cfg.CloseRestartConn {
					if hj, ok := w.(http.Hijacker); ok {
						if conn, _, err := hj.Hijack(); err == nil {
							_ = conn.Close()
							return
						}
					}
					return
				}
				if cfg.HoldBefore404 {
					handoffPipe()
				} else if cfg.CloseListenerOn404 {
					closeListener()
				}
				w.WriteHeader(cfg.RestartStatus)
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				if cfg.ExitOn404 {
					requestExit()
				}
			case "/drain":
				if cfg.CloseDrainConn {
					if hj, ok := w.(http.Hijacker); ok {
						if conn, _, err := hj.Hijack(); err == nil {
							_ = conn.Close()
							return
						}
					}
					return
				}
				if cfg.HoldBeforeDrainReply {
					handoffPipe()
				}
				w.WriteHeader(cfg.DrainStatus)
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				if cfg.DrainExit {
					requestExit()
				}
			case "/healthz":
				if cfg.HealthOK {
					w.Header().Set("Content-Type", "application/json")
					_, _ = fmt.Fprintf(w, "{\"ok\":true,\"version\":\"1.2.3\",\"supervisorVersion\":\"1.2.3\",\"proxyRecovery\":true,\"supervisorPid\":%d}\n", os.Getpid())
					return
				}
				http.NotFound(w, r)
			default:
				http.NotFound(w, r)
			}
		}),
	}
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ln)
	}()

	report := os.NewFile(3, "report")
	if report != nil {
		port := ln.Addr().(*net.TCPAddr).Port
		_, err = fmt.Fprintf(report, "%d %d\n", os.Getpid(), port)
		_ = report.Close()
		if err != nil {
			_ = srv.Close()
			return err
		}
	}

	stdinDone := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		close(stdinDone)
	}()
	select {
	case <-stdinDone:
	case <-exitSelf:
	}
	_ = srv.Close()
	<-serveErr
	return nil
}
