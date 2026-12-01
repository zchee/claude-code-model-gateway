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

package readiness_test

import (
	"context"
	json "encoding/json/v2"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/venue"
)

func TestMain(m *testing.M) {
	venue.Require()
	if slices.Equal(os.Args[1:], []string{"serve-shim"}) &&
		os.Getenv("MODEL_GATEWAY_TEST_SANDBOX") != "" &&
		os.Getenv("READINESS_FAST_PATH_SHIM") == "1" {
		os.Exit(runReadinessFastPathShimChild())
	}
	os.Exit(m.Run())
}

func runReadinessFastPathShimChild() int {
	stateDir := os.Getenv("READINESS_FAST_PATH_STATE_DIR")
	ver := os.Getenv("READINESS_FAST_PATH_VERSION")
	if stateDir == "" || ver == "" {
		_, _ = io.WriteString(os.Stderr, "readiness fast-path shim requires stateDir and version\n")
		return 1
	}
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}

	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp4", "127.0.0.1:0")
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = ln.Close() }()
	port := ln.Addr().(*net.TCPAddr).Port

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
		Port:       uint16(port),
		StateRoot:  stateDir,
		Generation: "readiness-fast-path-gen",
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

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/healthz" {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"ok":true,"version":%q,"supervisorVersion":%q,"proxyRecovery":true,"supervisorPid":%d}`, ver, ver, os.Getpid())
		}),
	}
	go func() { _ = srv.Serve(ln) }()

	// Direct RunFixtureWithin (without DispatchHelper) attaches ExtraFiles[0] at fd 3.
	report := os.NewFile(3, "report")
	_, _ = fmt.Fprintf(report, "%d %d\n", id.PID, port)
	_ = report.Close()

	_, _ = io.Copy(io.Discard, os.Stdin)
	_ = srv.Shutdown(context.Background())
	return 0
}
