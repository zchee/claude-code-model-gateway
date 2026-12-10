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

//go:build unix

package selfinstall

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

func TestPublisherRechecksInputsUnderHomeLock(t *testing.T) {
	tests := map[string]struct {
		change    func(*testing.T, *cpeTHome)
		wantErr   error
		wantInput string
	}{
		"error: a Node command arrives after preflight": {
			change:  func(t *testing.T, h *cpeTHome) { h.place(t, h.launcher, cpeTNodeCommand) },
			wantErr: migrate.ErrLegacy,
		},
		"error: a Node updater arrives after preflight": {
			change:  func(t *testing.T, h *cpeTHome) { h.place(t, h.updater, cpeTNodeUpdater) },
			wantErr: migrate.ErrLegacy,
		},
		"error: Node is registered after preflight": {
			change: func(t *testing.T, h *cpeTHome) {
				h.placeRegistry(t, h.configRegistry, cpeTRegistry{data: cpeTRegistryLegacy})
			},
			wantErr: migrate.ErrLegacy,
		},
		"error: rollback history arrives after preflight": {
			change: func(t *testing.T, h *cpeTHome) {
				cpeTJournal(t, h.gatewayHome, cpeTLatest, cpeTKeepManifest, cpeTRolledBackEvents())
			},
			wantErr: migrate.ErrLegacy,
		},
		"error: a registry becomes malformed after preflight": {
			change: func(t *testing.T, h *cpeTHome) {
				h.placeRegistry(t, h.configRegistry, cpeTRegistry{data: cpeTRegistryTruncated})
			},
			wantInput: cpeTInputConfig,
		},
		"error: the Go directory is replaced during the locked reread": {
			change: func(t *testing.T, h *cpeTHome) {
				path := filepath.Join(h.home, ".claude", "claude-model-gateway")
				if err := os.Rename(path, path+".old"); err != nil {
					t.Fatal(err)
				}
				sinsTWrite(t, filepath.Join(path, "canary"), []byte("new Go directory"), 0o600)
			},
			wantErr: configanchor.ErrChanged,
		},
		"error: the legacy directory is replaced during the locked reread": {
			change: func(t *testing.T, h *cpeTHome) {
				if err := os.Rename(h.gatewayHome, h.gatewayHome+".old"); err != nil {
					t.Fatal(err)
				}
				sinsTWrite(t, filepath.Join(h.gatewayHome, "canary"), []byte("new legacy directory"), 0o600)
			},
			wantErr: configanchor.ErrChanged,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			cpeTPlaceHistory(t, h.gatewayHome, cpeTCommitted)
			sinsTMkdir(t, filepath.Join(h.home, ".claude", "claude-model-gateway"), 0o700)
			sinsTMkdir(t, filepath.Dir(h.configRegistry), 0o700)
			var atChange map[string]cpeTEntry
			r := paths.New(func(name string) (string, bool) {
				if name == "CLAUDE_CODE_PLUGIN_CACHE_DIR" && atChange == nil {
					// The unlocked preflight reads the original inputs. Change them during registry resolution only
					// after a separate descriptor observes that the home flock is held, before authorization.
					fd, err := os.Open(h.home)
					if err != nil {
						t.Fatal(err)
					}
					lockErr := syscall.Flock(int(fd.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
					if err := fd.Close(); err != nil {
						t.Fatal(err)
					}
					switch {
					case errors.Is(lockErr, syscall.EWOULDBLOCK):
						tt.change(t, h)
						cpeTAge(t, h.root)
						atChange = cpeTTree(t, h.root)
					case lockErr != nil:
						t.Fatalf("fixture: probe home flock: %v", lockErr)
					}
				}
				value, ok := h.env[name]
				return value, ok
			}, nil, nil)

			if allowed, err := Eligible(r); !allowed || err != nil || atChange != nil {
				t.Fatalf("preflight allowed = %v, err = %v, injected change = %v; want true, nil, false", allowed, err, atChange != nil)
			}
			ran := false
			err := WithEligibleHome(t.Context(), r, func(context.Context) error {
				ran = true
				return nil
			})
			if atChange == nil {
				t.Fatalf("no locked registry lookup: authorization ran = %v, err = %v", ran, err)
			}
			cpeTUnchanged(t, "locked refusal", h.root, atChange)
			if ran || err == nil || tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Errorf("authorization ran = %v, err = %v; want no operation and refusal (%v)", ran, err, tt.wantErr)
			}
			if tt.wantInput != "" {
				h.checkInput(t, "locked refusal", err, tt.wantInput)
			}
		})
	}
}
