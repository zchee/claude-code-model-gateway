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

// The rows name POSIX paths and a linked configuration directory, so the file is built only on unix systems. It needs
// the read-only sweep observation that the orphan sweep closure consults before it runs.

//go:build unix

package cli

import (
	"bytes"
	"context"
	"os"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/ownership"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

func TestSweepRecognizesPhysicalStableExecutable(t *testing.T) {
	tests := map[string]struct {
		linked      bool
		independent bool
	}{
		"success: a linked configuration adds the physical stable executable":                    {linked: true},
		"success: an independent state directory's binary is never a stable executable":          {linked: true, independent: true},
		"success: an unlinked configuration lists the stable executable once under its spelling": {},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			base := sweepPhysTBase(t)
			home := filepath.Join(base, "home")
			config := filepath.Join(home, ".claude")
			physicalConfig := config
			if tc.linked {
				physicalConfig = filepath.Join(base, "config-store")
			}
			stableFile := func(dir string) string { return filepath.Join(dir, "claude-model-gateway", "bin", "model-gateway") }
			sweepPhysTWrite(t, stableFile(physicalConfig))
			if tc.linked {
				if err := os.MkdirAll(home, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(physicalConfig, config); err != nil {
					t.Fatal(err)
				}
			}
			outside := filepath.Join(base, "outside", "bin", "model-gateway")
			sweepPhysTWrite(t, outside)
			env := map[string]string{"HOME": home, "CODEX_GATEWAY_PORT": "0", "CODEX_GATEWAY_PROXY_PORT": "0"}
			state := filepath.Join(config, "claude-model-gateway")
			if tc.independent {
				state = filepath.Join(base, "state")
				env["MODEL_GATEWAY_STATE_DIR"] = state
				sweepPhysTWrite(t, filepath.Join(state, "bin", "model-gateway"))
			}
			lookup := func(key string) (string, bool) { v, ok := env[key]; return v, ok }
			resolver := paths.New(lookup, func() (string, error) { return home, nil }, func() (string, error) { return home, nil })
			var logs, out, diagnostics bytes.Buffer
			gateway, err := launchGatewayWith(lookup, resolver, argscan.Streams{Log: &logs, Output: &out, Error: &diagnostics},
				func() (string, error) { return outside, nil }, func() []string { return nil }, "1.2.3", nil, false)
			if err != nil {
				t.Fatalf("launchGatewayWith: %v", err)
			}
			if gateway.Sweep == nil {
				t.Fatal("the gateway has no orphan sweep")
			}
			var observed []launch.OrphanSweeper
			ctx := context.WithValue(t.Context(), observeOrphanSweeperKey{}, func(s launch.OrphanSweeper) { observed = append(observed, s) })
			// The state root has no birth records, so the sweep that follows the observation judges and signals nothing.
			gateway.Sweep(ctx, ownership.Owner{Class: ownership.Ours})
			if len(observed) != 1 {
				t.Fatalf("observed %d sweeps, want one", len(observed))
			}
			execs := observed[0].Executables

			want := []string{outside, stableFile(config)}
			if tc.linked {
				want = append(want, stableFile(physicalConfig))
			}
			for _, path := range want {
				if !slices.Contains(execs, path) {
					t.Errorf("sweep executables %q lack %q", execs, path)
				}
			}
			if tc.independent && slices.Contains(execs, filepath.Join(state, "bin", "model-gateway")) {
				t.Errorf("sweep executables %q include the state directory's binary", execs)
			}
			if diff := gocmp.Diff(len(want), len(execs)); diff != "" {
				t.Errorf("sweep executables %q, want exactly %q in any order (-want +got count):\n%s", execs, want, diff)
			}
			if got := observed[0].StateDir; got != state {
				t.Errorf("sweep state root = %q, want %q", got, state)
			}
		})
	}
}

// sweepPhysTBase returns a private directory below the account's home, as the linked configuration fixtures use: the
// linked route checks the owner and mode of every ancestor, which a shared temporary directory does not satisfy.
func sweepPhysTBase(t *testing.T) string {
	t.Helper()
	account, err := user.LookupId(strconv.Itoa(os.Geteuid()))
	if err != nil {
		t.Fatalf("resolve trusted fixture parent: %v", err)
	}
	if !filepath.IsAbs(account.HomeDir) || account.HomeDir == "/" {
		t.Fatalf("resolve trusted fixture parent: invalid account home %q", account.HomeDir)
	}
	root, err := os.MkdirTemp(account.HomeDir, ".gateway-sweep-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove trusted fixture %s: %v", root, err)
		}
	})
	base, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	return base
}

func sweepPhysTWrite(t *testing.T, name string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil {
		t.Fatal(err)
	}
}
