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

package readinessgate_test

import (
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

	"github.com/zchee/claude-code-model-gateway/internal/venue"
)

type setupCliTGateShimCfg struct {
	HealthVersion string `json:"healthVersion"`
	HealthPID     int    `json:"healthPID"`
	HealthOK      bool   `json:"healthOK"`
	ReqLogPath    string `json:"reqLogPath"`
}

func TestMain(m *testing.M) {
	venue.Require()
	if slices.Equal(os.Args[1:], []string{"serve-shim"}) &&
		os.Getenv("MODEL_GATEWAY_TEST_SANDBOX") != "" &&
		os.Getenv("GATE_TEST_SHIM_CFG") != "" {
		if err := setupCliTRunGateShimHelper(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	goleak.VerifyTestMain(m)
}

func setupCliTRunGateShimHelper() error {
	raw, err := os.ReadFile(os.Getenv("GATE_TEST_SHIM_CFG"))
	if err != nil {
		return err
	}
	var cfg setupCliTGateShimCfg
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return err
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp4", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer func() { _ = ln.Close() }()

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

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			appendReq(r.Method + " " + r.URL.Path)
			if r.URL.Path != "/healthz" {
				http.NotFound(w, r)
				return
			}
			pid := cfg.HealthPID
			if pid == 0 {
				pid = os.Getpid()
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"ok":%t,"supervisorVersion":%q,"supervisorPid":%d,"proxyRecovery":true}`, cfg.HealthOK, cfg.HealthVersion, pid)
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

	_, _ = io.Copy(io.Discard, os.Stdin)
	_ = srv.Close()
	<-serveErr
	return nil
}
