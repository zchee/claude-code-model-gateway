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

//go:build unix

package launch_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
)

type portZeroStubProcesses struct {
	t        *testing.T
	identity func(context.Context, int) (procinfo.Identity, error)
}

func (p portZeroStubProcesses) Identity(ctx context.Context, pid int) (procinfo.Identity, error) {
	if p.identity == nil {
		return procinfo.Identity{}, os.ErrNotExist
	}
	return p.identity(ctx, pid)
}

func (portZeroStubProcesses) Table(context.Context) (map[int]procinfo.Identity, error) {
	return nil, nil
}

func (portZeroStubProcesses) Alive(context.Context, int) (bool, error) {
	return false, nil
}

func (p portZeroStubProcesses) ListenerEvidence(_ context.Context, port uint16) (procinfo.Listener, error) {
	p.t.Fatalf("ListenerEvidence unexpectedly called on port %d", port)
	return procinfo.Listener{}, nil
}

func newPortZeroGateway(
	t *testing.T,
	stateDir string,
	procs ownership.Processes,
	errBuf *bytes.Buffer,
	ready *atomic.Bool,
	spawned *int,
) launch.Gateway {
	t.Helper()
	proxyPath := filepath.Join(stateDir, "bin", "claude-code-proxy")
	if err := os.MkdirAll(filepath.Dir(proxyPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(proxyPath, []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	auth := ownership.Authority{
		Records:   ownership.Store{Root: stateDir},
		Processes: procs,
		Probe:     new(procinfo.New(nil)),
	}
	return launch.Gateway{
		StateDir:       stateDir,
		PublicPort:     0,
		ProxyBinary:    proxyPath,
		Executable:     "/opt/model-gateway/bin/model-gateway",
		StableCommand:  "/opt/model-gateway/bin/model-gateway",
		Version:        "1.0.0",
		DrainTimeoutMS: 200,
		Authority:      auth,
		Lock:           lifecycle.Lock{StateDir: stateDir, PID: os.Getpid(), Host: "port-zero-host"},
		Log:            io.Discard,
		Output:         io.Discard,
		Error:          errBuf,
		Readiness: launch.Readiness{
			Files: lifecycle.Files{StateDir: stateDir},
			Probe: func(context.Context) bool { return ready.Load() },
			Alive: func(context.Context, int) (bool, error) { return true, nil },
			Now:   time.Now,
			Wait: func(ctx context.Context, d time.Duration) error {
				timer := time.NewTimer(d)
				defer timer.Stop()
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-timer.C:
					return nil
				}
			},
		},
		Shim: shimstate.Reader{
			Authority:  auth,
			Processes:  procs,
			PublicPort: 0,
			HealthPort: 0,
			Warn:       errBuf,
		},
		Spawn: func(string, []string, string) (int, error) {
			if spawned != nil {
				*spawned = 54321
			}
			ready.Store(true)
			return 54321, nil
		},
	}
}

func seedStaleGuardian(t *testing.T, stateDir string, pid int) {
	t.Helper()
	store := ownership.Store{Root: stateDir}
	rec := procinfo.Record{
		Role:       "supervisor",
		PID:        pid,
		StartedAt:  procinfo.LegacyStart(time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)),
		Command:    "/opt/model-gateway/bin/model-gateway serve-shim",
		StateRoot:  stateDir,
		Generation: "stale-gen",
		StartToken: "original-token",
		Version:    "1.0.0",
		Image: procinfo.Image{
			Path:  "/opt/model-gateway/bin/model-gateway",
			Inode: 1001,
		},
	}
	if err := store.Publish("guardian", rec); err != nil {
		t.Fatalf("Publish stale guardian: %v", err)
	}
}

func TestPortZeroRetiresStaleGuardianRecord(t *testing.T) {
	tests := map[string]struct {
		id          procinfo.Identity
		idErr       error
		wantWarnSub string
	}{
		"success: stop and start retire reused PID guardian record and emit notice": {
			id: procinfo.Identity{
				PID:        99999,
				StartToken: "reused-token",
				Argv:       []string{"/bin/sleep", "60"},
			},
			wantWarnSub: "model-gateway: pid record guardian retired because PID 99999 no longer belongs to this gateway: /bin/sleep 60\n",
		},
		"success: stop and start retire gone PID guardian record and emit notice": {
			idErr:       os.ErrNotExist,
			wantWarnSub: "model-gateway: pid record guardian retired because PID 99999 is gone\n",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			procs := portZeroStubProcesses{
				t: t,
				identity: func(context.Context, int) (procinfo.Identity, error) {
					return tt.id, tt.idErr
				},
			}

			t.Run("stop", func(t *testing.T) {
				stateDir := t.TempDir()
				seedStaleGuardian(t, stateDir, 99999)
				var errBuf bytes.Buffer
				var ready atomic.Bool
				gw := newPortZeroGateway(t, stateDir, procs, &errBuf, &ready, nil)

				text, err := gw.Stop(t.Context())
				if err != nil || text != "" {
					t.Fatalf("Stop() = (%q, %v); want (\"\", nil)", text, err)
				}
				if !strings.Contains(errBuf.String(), tt.wantWarnSub) {
					t.Errorf("Error = %q; want substring %q", errBuf.String(), tt.wantWarnSub)
				}
				if _, readErr := (ownership.Store{Root: stateDir}).ReadContext(t.Context(), "guardian"); !errors.Is(readErr, fs.ErrNotExist) {
					t.Errorf("guardian record still present after Stop: err=%v", readErr)
				}
			})

			t.Run("start", func(t *testing.T) {
				stateDir := t.TempDir()
				seedStaleGuardian(t, stateDir, 99999)
				var errBuf bytes.Buffer
				var ready atomic.Bool
				var spawned int
				gw := newPortZeroGateway(t, stateDir, procs, &errBuf, &ready, &spawned)

				out, err := gw.Start(t.Context(), launch.StartRequest{Operation: "ensure", Quiet: true})
				if err != nil || !out.OK {
					t.Fatalf("Start() = (%+v, %v); want OK=true, nil", out, err)
				}
				if spawned != 54321 {
					t.Errorf("spawned PID = %d; want 54321", spawned)
				}
				if !strings.Contains(errBuf.String(), tt.wantWarnSub) {
					t.Errorf("Error = %q; want substring %q", errBuf.String(), tt.wantWarnSub)
				}
				if _, readErr := (ownership.Store{Root: stateDir}).ReadContext(t.Context(), "guardian"); !errors.Is(readErr, fs.ErrNotExist) {
					t.Errorf("stale guardian record not retired before spawn: err=%v", readErr)
				}
			})
		})
	}
}
