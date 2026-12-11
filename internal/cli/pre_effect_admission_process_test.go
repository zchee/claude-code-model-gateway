// Copyright 2026 The claude-model-gateway Authors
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

package cli_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/ensure"
	gatewayenv "github.com/zchee/claude-model-gateway/internal/cli/env"
	"github.com/zchee/claude-model-gateway/internal/cli/setup"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/release"
)

func TestSessionStartPreservesHomeAdmission(t *testing.T) {
	tests := map[string]struct{ trailing, missing, writable, busy bool }{
		"error: original home spelling ends in a slash":            {trailing: true},
		"error: home does not exist":                               {missing: true},
		"error: direct home is group writable":                     {writable: true},
		"success: read-only hook does not wait for the home flock": {busy: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, false)
			diagnostic := f.home
			switch {
			case tc.trailing:
				f.env["HOME"] = f.home + "/"
				diagnostic = f.logicalGateway()
			case tc.missing:
				f.env["HOME"] = filepath.Join(f.base, "missing")
				diagnostic = f.env["HOME"]
			case tc.writable:
				configLinkChmod(t, f.home, 0o770)
			case tc.busy:
				holdConfigLinkHome(t, f.home)
			}
			before := configLinkSnapshot(t, f.base)
			code, out, stderr := f.run(t.Context(), "hook", "session-start")
			if tc.busy {
				if code != 0 || out != "" || stderr != "" {
					t.Errorf("hook = (%d, %q, %q); want silent success", code, out, stderr)
				}
			} else if want := fmt.Sprintf("model-gateway: cannot publish %s.\n", diagnostic); code != 1 || out != "" || stderr != want {
				t.Errorf("hook = (%d, %q, %q); want (1, empty, %q)", code, out, stderr, want)
			}
			configLinkUnchanged(t, f.base, before)
		})
	}
}

func TestEnvRemoveWithTargetRespectsBusyHomeFlock(t *testing.T) {
	f := newConfigLinkHome(t, true)
	configLinkWrite(t, f.localSettings(), f.wiredBody(), 0o600)
	holdConfigLinkHome(t, f.home)
	before := configLinkSnapshot(t, f.base)
	code, out, stderr := f.run(t.Context(), "env", "--remove")
	want := fmt.Sprintf("model-gateway: model-gateway publication is busy at %s: verify %s: %v\n", f.home, f.home, syscall.EWOULDBLOCK)
	if code != 1 || out != "" || stderr != want {
		t.Errorf("env --remove = (%d, %q, %q); want (1, empty, %q)", code, out, stderr, want)
	}
	configLinkUnchanged(t, f.base, before)
}

func holdConfigLinkHome(t *testing.T, path string) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
}

func TestCommandsRecheckAdmittedRegistryBeforeSettings(t *testing.T) {
	tests := map[string]struct {
		command      string
		registryRead int
		noExecutable bool
		installed    bool
	}{
		"error: ensure checks before readiness hook repair":             {command: "ensure", registryRead: 2},
		"error: independent env write checks before wiring":             {command: "write", registryRead: 2},
		"error: env remove checks before unwiring a real target":        {command: "remove", registryRead: 2},
		"error: setup checks when executable selection is absent":       {command: "setup", registryRead: 2, noExecutable: true},
		"error: setup checks again after an empty executable selection": {command: "setup", registryRead: 3},
		"error: setup checks after the stable binary is installed":      {command: "setup", installed: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, true)
			f.env["CONFIG_LINK_FIXTURE_VERSION"] = "1.2.3"
			stable := filepath.Join(f.physicalGoGateway(), "bin", "model-gateway")
			configLinkMkdir(t, f.physicalGoGateway())
			if tc.command == "write" {
				f.env["MODEL_GATEWAY_STATE_DIR"] = filepath.Join(f.base, "other-state")
			}
			oldHook := fmt.Sprintf("node %q readiness-gate", filepath.Join(f.logicalGateway(), "model-gateway.js"))
			settings := fmt.Sprintf("{\"env\":{\"ANTHROPIC_BASE_URL\":%q},\"hooks\":{\"SessionStart\":[{\"hooks\":[{\"type\":\"command\",\"command\":%q}]}]}}\n", f.publicURL(), oldHook)
			for _, file := range []string{f.localSettings(), f.userSettings()} {
				configLinkWrite(t, file, settings, 0o600)
			}
			cleanRegistry := func(dir string) {
				configLinkWrite(t, filepath.Join(dir, "installed_plugins.json"), "{\"plugins\":{}}\n", 0o600)
			}
			admitted, replacement := filepath.Join(f.base, "admitted-registry"), filepath.Join(f.base, "replacement-registry")
			cleanRegistry(admitted)
			cleanRegistry(replacement)
			var out, stderr bytes.Buffer
			call := f.call(&out, &stderr)
			p := f.process()
			lockedReads := 0
			lookup := func(key string) (string, bool) {
				if key != "CLAUDE_CODE_PLUGIN_CACHE_DIR" {
					return p.Lookup(key)
				}
				if err := configLinkTryHomeLock(f.home); errors.Is(err, syscall.EWOULDBLOCK) {
					lockedReads++
					if tc.installed {
						if _, err := os.Stat(stable); err == nil {
							return replacement, true
						}
					} else if lockedReads >= tc.registryRead {
						return replacement, true
					}
				} else if err != nil {
					t.Fatalf("observe home flock: %v", err)
				}
				return admitted, true
			}
			call.Paths = paths.New(lookup, p.Home, p.Cwd)
			ctx := t.Context()
			var code int
			switch tc.command {
			case "ensure":
				code = ensure.Run(ctx, call, false)
			case "write":
				code = gatewayenv.Run(ctx, call, map[string]bool{"--write-project": true})
			case "remove":
				code = gatewayenv.Run(ctx, call, map[string]bool{"--remove": true})
			case "setup":
				if tc.noExecutable {
					call.Executable = nil
				} else if !tc.installed {
					call.Executable = func() (string, error) { return "", nil }
				}
				ctx = setup.WithLifecycle(ctx, setup.Lifecycle{StageProxy: func(context.Context, release.Client, string, string, string) (string, error) {
					return "", errors.New("terminal fixture stage trap")
				}})
				code = setup.Run(ctx, call, false)
			}
			if code != 1 || lockedReads < tc.registryRead || !strings.Contains(stderr.String(), "configuration anchor changed") {
				t.Errorf("%s = (%d, %q, %q), %d locked registry reads; want changed admission refusal on read %d", tc.command, code, out.String(), stderr.String(), lockedReads, tc.registryRead)
			}
			for _, file := range []string{f.localSettings(), f.userSettings()} {
				configLinkBytes(t, file, settings, 0o600)
			}
			configLinkNoCompatibilityDirs(t, f)
		})
	}
}

func TestMaintenanceRequiresTrustForExistingLegacyDirectory(t *testing.T) {
	tests := map[string]struct {
		args                       []string
		independent, setup, ensure bool
	}{
		"success: hook":                         {args: []string{"hook", "session-start"}},
		"success: ensure":                       {args: []string{"ensure"}, ensure: true},
		"success: env writes default state":     {args: []string{"env", "--write-project"}},
		"success: env writes independent state": {args: []string{"env", "--write-project"}, independent: true},
		"success: env removes real wiring":      {args: []string{"env", "--remove"}},
		"success: setup":                        {setup: true},
	}
	for name, tc := range tests {
		t.Run(strings.TrimPrefix(name, "success: "), func(t *testing.T) {
			layouts := map[string]struct{ writable bool }{
				"success: absent directory is not required":           {},
				"error: existing group-writable directory is refused": {writable: true},
			}
			for layout, tt := range layouts {
				t.Run(layout, func(t *testing.T) {
					f := newConfigLinkHome(t, false)
					configLinkMkdir(t, f.physicalGoGateway())
					if tc.independent {
						f.env["MODEL_GATEWAY_STATE_DIR"] = filepath.Join(f.base, "independent-state")
					}
					configLinkWrite(t, f.localSettings(), f.wiredBody(), 0o600)
					if tt.writable {
						configLinkMkdir(t, f.gateway)
						configLinkChmod(t, f.gateway, 0o770)
					}
					// Setup and ensure take a temporary lifecycle lock before their maintenance check.
					snapshot := func() map[string]configLinkTreeEntry {
						entries := configLinkSnapshot(t, f.base)
						if tc.setup || tc.ensure {
							item := entries[f.physicalGoGateway()]
							item.mtime = time.Time{}
							entries[f.physicalGoGateway()] = item
						}
						return entries
					}
					before := snapshot()
					var code int
					var out, stderr string
					switch {
					case tc.setup && tt.writable:
						var log, diagnostics bytes.Buffer
						call := f.call(&log, &diagnostics)
						// No executable needs installing for this maintenance-only refusal.
						call.Executable = nil
						ctx := setup.WithLifecycle(t.Context(), setup.Lifecycle{StageProxy: func(context.Context, release.Client, string, string, string) (string, error) {
							return "", errors.New("fixture must not reach proxy staging")
						}})
						code = setup.Run(ctx, call, true)
						out, stderr = log.String(), diagnostics.String()
					case tc.setup:
						var started bool
						code, out, stderr = configLinkSetup(t, f, true, nil, &started)
						if !started {
							t.Error("setup did not reach start")
						}
					default:
						code, out, stderr = f.run(t.Context(), tc.args...)
					}
					if !tt.writable {
						if tc.ensure {
							if code != 1 || !strings.Contains(stderr, "claude-code-proxy is missing") {
								t.Errorf("ensure = (%d, %q, %q); want later missing-proxy diagnostic", code, out, stderr)
							}
						} else {
							configLinkSuccess(t, code, out, stderr)
						}
						configLinkNoCompatibilityDirs(t, f)
						return
					}
					if tc.args != nil && tc.args[0] == "hook" {
						want := fmt.Sprintf("model-gateway: cannot publish %s.\n", filepath.Join(f.logicalGateway(), "model-gateway.js"))
						if code != 1 || out != "" || stderr != want {
							t.Errorf("hook = (%d, %q, %q); want fail with %q", code, out, stderr, want)
						}
					} else if code != 1 || !strings.Contains(stderr, "launcher directory "+f.logicalGateway()+" is writable by its group or others") {
						t.Errorf("command = (%d, %q, %q); want legacy directory trust refusal", code, out, stderr)
					}
					if diff := gocmp.Diff(before, snapshot(), gocmp.AllowUnexported(configLinkTreeEntry{})); diff != "" {
						t.Errorf("refusal changed the fixture (-before +after):\n%s", diff)
					}
				})
			}
		})
	}
}

func TestSessionStartNamesFailingEvidencePath(t *testing.T) {
	tests := map[string]struct{ registry bool }{
		"error: malformed plugin inventory": {registry: true},
		"error: unknown launcher image":     {},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, false)
			path, body := filepath.Join(f.logicalGateway(), "model-gateway.js"), "not a known image\n"
			if tc.registry {
				path, body = filepath.Join(f.config, "plugins", "installed_plugins.json"), "{\"plugins\":\n"
			}
			configLinkWrite(t, path, body, 0o600)
			before := configLinkSnapshot(t, f.base)
			code, out, stderr := f.run(t.Context(), "hook", "session-start")
			want := fmt.Sprintf("model-gateway: cannot publish %s.\n", path)
			if code != 1 || out != "" || stderr != want {
				t.Errorf("hook = (%d, %q, %q); want (1, empty, %q)", code, out, stderr, want)
			}
			configLinkUnchanged(t, f.base, before)
		})
	}
}

func TestStoppedEnsureDoesNotNeedLegacyDirectory(t *testing.T) {
	var code [2]int
	var out, stderr [2]string
	for i, oldDirectory := range []bool{true, false} {
		f := newConfigLinkHome(t, false)
		marker := filepath.Join(f.physicalGoGateway(), "intentionally-stopped.json")
		configLinkWrite(t, marker, "{}\n", 0o600)
		if oldDirectory {
			configLinkMkdir(t, f.gateway)
		}
		code[i], out[i], stderr[i] = f.run(t.Context(), "ensure")
		configLinkBytes(t, marker, "{}\n", 0o600)
		if oldDirectory {
			if entries, err := os.ReadDir(f.gateway); err != nil || len(entries) != 0 {
				t.Errorf("legacy directory = %v, %v; want untouched empty directory", entries, err)
			}
		} else {
			configLinkNoCompatibilityDirs(t, f)
		}
	}
	if code != [2]int{0, 0} || out != [2]string{} || stderr[0] != stderr[1] || !strings.Contains(stderr[0], "intentionally stopped") {
		t.Errorf("stopped ensure depends on old directory: exit=%v stdout=%q stderr=%q", code, out, stderr)
	}
}
