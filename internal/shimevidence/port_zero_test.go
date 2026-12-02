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

package shimevidence

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"go.uber.org/goleak"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/venue"
)

func TestMain(m *testing.M) {
	venue.Require()
	goleak.VerifyTestMain(m)
}

type stubPortZeroProcesses struct {
	identity func(context.Context, int) (procinfo.Identity, error)
	listener func(context.Context, uint16) (procinfo.Listener, error)
}

func (s stubPortZeroProcesses) Identity(ctx context.Context, pid int) (procinfo.Identity, error) {
	if s.identity == nil {
		return procinfo.Identity{}, os.ErrNotExist
	}
	return s.identity(ctx, pid)
}

func (stubPortZeroProcesses) Table(context.Context) (map[int]procinfo.Identity, error) {
	return nil, nil
}

func (stubPortZeroProcesses) Alive(context.Context, int) (bool, error) {
	return false, nil
}

func (s stubPortZeroProcesses) ListenerEvidence(ctx context.Context, port uint16) (procinfo.Listener, error) {
	if s.listener != nil {
		return s.listener(ctx, port)
	}
	return procinfo.Listener{}, fmt.Errorf("unexpected ListenerEvidence call on port %d", port)
}

func TestCollectPortZeroSkipsResolveAndRetiresStaleRecord(t *testing.T) {
	tests := map[string]struct {
		healthPort   uint16
		id           procinfo.Identity
		idErr        error
		wantWarnSub  string
		wantHealthOK bool
	}{
		"success: public port zero skips resolve and retires reused PID record": {
			id: procinfo.Identity{
				PID:        4242,
				StartToken: "reused-token",
				Argv:       []string{"/usr/bin/sleep", "60"},
			},
			wantWarnSub: "model-gateway: pid record guardian retired because PID 4242 no longer belongs to this gateway: /usr/bin/sleep 60\n",
		},
		"success: public port zero skips resolve and retires gone PID record": {
			idErr:       os.ErrNotExist,
			wantWarnSub: "model-gateway: pid record guardian retired because PID 4242 is gone\n",
		},
		"success: public port zero with nonzero health port still fetches health": {
			healthPort:   19001,
			idErr:        os.ErrNotExist,
			wantWarnSub:  "model-gateway: pid record guardian retired because PID 4242 is gone\n",
			wantHealthOK: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			stateDir := t.TempDir()
			store := ownership.Store{Root: stateDir}
			rec := procinfo.Record{
				Role:       "supervisor",
				PID:        4242,
				StartedAt:  procinfo.LegacyStart(time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)),
				Command:    "/opt/model-gateway/bin/model-gateway serve-shim",
				StateRoot:  stateDir,
				Generation: "gen-stale",
				StartToken: "original-token",
				Version:    "1.0.0",
				Image: procinfo.Image{
					Path:  "/opt/model-gateway/bin/model-gateway",
					Inode: 1001,
				},
			}
			if err := store.Publish(recordName, rec); err != nil {
				t.Fatalf("Publish: %v", err)
			}

			procs := stubPortZeroProcesses{
				identity: func(context.Context, int) (procinfo.Identity, error) {
					return tt.id, tt.idErr
				},
				listener: func(_ context.Context, port uint16) (procinfo.Listener, error) {
					t.Fatalf("ListenerEvidence unexpectedly called for port %d", port)
					return procinfo.Listener{}, nil
				},
			}
			auth := ownership.Authority{
				Records:   store,
				Processes: procs,
				Probe:     new(procinfo.New(nil)),
			}

			var fetchCalls int
			var fetchPort uint16
			var warn bytes.Buffer
			type healthDoc struct{ ok bool }
			res := Collect(t.Context(), Reader[healthDoc]{
				Authority:  auth,
				Processes:  procs,
				PublicPort: 0,
				HealthPort: tt.healthPort,
				Warn:       &warn,
				FetchHealth: func(_ context.Context, port uint16) *healthDoc {
					fetchCalls++
					fetchPort = port
					if tt.healthPort == 0 {
						t.Fatalf("FetchHealth unexpectedly called with port %d", port)
					}
					return &healthDoc{ok: true}
				},
				HealthOK: func(h *healthDoc) bool { return h != nil && h.ok },
			})

			if diff := gocmp.Diff(ownership.Unowned, res.Owner.Class); diff != "" {
				t.Errorf("Owner.Class mismatch (-want +got):\n%s", diff)
			}
			if res.Expected != (procinfo.Record{}) {
				t.Errorf("Expected = %+v; want zero record after retirement", res.Expected)
			}
			if !strings.Contains(warn.String(), tt.wantWarnSub) {
				t.Errorf("Warn = %q; want substring %q", warn.String(), tt.wantWarnSub)
			}
			if tt.wantHealthOK {
				if fetchCalls != 1 || fetchPort != tt.healthPort || res.Health == nil || !res.Health.ok {
					t.Errorf("FetchHealth calls=%d port=%d health=%+v; want 1 call on port %d", fetchCalls, fetchPort, res.Health, tt.healthPort)
				}
			} else if fetchCalls != 0 {
				t.Errorf("FetchHealth calls = %d; want 0 when HealthPort == 0", fetchCalls)
			}

			readCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if _, err := store.ReadContext(readCtx, recordName); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("ReadContext after retirement err = %v; want fs.ErrNotExist", err)
			}
		})
	}
}
