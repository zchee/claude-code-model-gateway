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
	json "encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/ensure"
	"github.com/zchee/claude-model-gateway/internal/launch"
	statuscore "github.com/zchee/claude-model-gateway/internal/status"
)

func TestSessionStartIsReadOnly(t *testing.T) {
	tests := map[string]struct{ manifest string }{
		"success: valid manifest":   {manifest: "valid"},
		"success: missing manifest": {manifest: "missing"},
		"success: invalid manifest": {manifest: "invalid"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			for topologyName, topology := range configLinkTopologies(true, true) {
				t.Run(topologyName, func(t *testing.T) {
					f := newConfigLinkHome(t, topology.linked)
					configLinkWrite(t, f.userSettings(), "{}\n", 0o600)
					switch tc.manifest {
					case "valid":
						f.installManifest(t)
					case "missing", "invalid":
						root := filepath.Join(f.base, "plugin")
						configLinkMkdir(t, root)
						f.env["CLAUDE_PLUGIN_ROOT"] = root
						if tc.manifest == "invalid" {
							configLinkWrite(t, filepath.Join(root, ".claude-plugin", "plugin.json"), "not JSON\n", 0o600)
						}
					}
					config, err := os.Lstat(f.config)
					if err != nil {
						t.Fatal(err)
					}
					configLinkAssertSilentSessionStart(t, f)
					configLinkNoCompatibilityDirs(t, f)
					configLinkAbsent(t, f.physicalGoGateway())
					configLinkBytes(t, f.userSettings(), "{}\n", 0o600)
					checkConfigEntryUnchanged(t, f, config)
				})
			}
		})
	}
}

func TestCommandsLeaveRetiredCompatibilityFilesUntouched(t *testing.T) {
	commands := map[string]struct {
		args     []string
		setup    bool
		preserve bool
		ensure   bool
	}{
		"success: setup":                  {setup: true},
		"success: setup preserve wiring":  {setup: true, preserve: true},
		"success: ensure maintenance":     {ensure: true},
		"success: write project":          {args: []string{"env", "--write-project"}},
		"success: write user":             {args: []string{"env", "--write-user"}},
		"success: remove existing wiring": {args: []string{"env", "--remove"}},
		"success: session start":          {args: []string{"hook", "session-start"}},
	}
	variants := map[string]struct{ body string }{
		"success: no breadcrumb":        {},
		"success: Go breadcrumb":        {},
		"success: future breadcrumb":    {body: " {\"schemaVersion\":99,\"foreign\":true}\n"},
		"success: malformed breadcrumb": {body: "not a JSON document\n"},
	}
	for name, tc := range commands {
		t.Run(name, func(t *testing.T) {
			for row, variant := range variants {
				t.Run(row, func(t *testing.T) {
					f := newConfigLinkHome(t, true)
					pluginRoot := f.installManifest(t)
					config, err := os.Lstat(f.config)
					if err != nil {
						t.Fatal(err)
					}
					images := map[string]string{
						"model-gateway.js": "go-0.57.0-command-launcher.js",
						"update.js":        "go-0.57.0-update-launcher.js",
					}
					before := map[string]os.FileInfo{}
					bodies := map[string]string{}
					for name, fixture := range images {
						body, err := os.ReadFile(filepath.Join("..", "selfinstall", "testdata", fixture))
						if err != nil {
							t.Fatal(err)
						}
						bodies[filepath.Join(f.gateway, name)] = string(body)
					}
					bodies[filepath.Join(f.physical, "settings-canary")] = "unrelated entry\n"
					for path, body := range bodies {
						configLinkWrite(t, path, body, 0o600)
					}
					for path := range bodies {
						entry, err := os.Lstat(path)
						if err != nil {
							t.Fatal(err)
						}
						before[path] = entry
					}
					breadcrumb := filepath.Join(f.physical, "toolshed", "registry", "model-gateway.json")
					body := variant.body
					if row == "success: Go breadcrumb" {
						// Noncanonical formatting distinguishes an existing entry from a rewritten copy.
						body = fmt.Sprintf(" {\"schemaVersion\":1,\"name\":\"model-gateway\",\"version\":\"0.57.0\",\"root\":%q,\"capabilities\":[\"model-catalog\"],\"catalog\":{\"path\":%q,\"schemaVersion\":4}}\n", pluginRoot, filepath.Join(f.logicalGoGateway(), "catalog.json"))
					}
					if body != "" {
						configLinkWrite(t, breadcrumb, body, 0o600)
					}
					var oldBreadcrumb os.FileInfo
					if body != "" {
						var err error
						oldBreadcrumb, err = os.Lstat(breadcrumb)
						if err != nil {
							t.Fatal(err)
						}
					}
					switch {
					case tc.setup:
						configLinkWrite(t, filepath.Join(f.physicalGoGateway(), "bin", "model-gateway"), "#!/bin/sh\nprintf '%s\\n' '0.9.0'\n", 0o700)
						started := false
						code, out, stderr := configLinkSetup(t, f, tc.preserve, nil, &started)
						configLinkSuccess(t, code, out, stderr)
						if !started {
							t.Error("setup did not reach gateway start")
						}
					case tc.ensure:
						configLinkWrite(t, f.localSettings(), f.wiredBody(), 0o600)
						configLinkRunEnsuredMaintenance(t, f)
					case tc.args[0] == "hook":
						configLinkAssertSilentSessionStart(t, f)
					default:
						if tc.args[1] == "--remove" {
							configLinkWrite(t, f.localSettings(), f.ownedWiredBody(t, f.publicURL()), 0o600)
						}
						code, out, stderr := f.run(t.Context(), tc.args...)
						configLinkSuccess(t, code, out, stderr)
					}
					for path, old := range before {
						configLinkBytes(t, path, bodies[path], old.Mode().Perm())
						if after, err := os.Lstat(path); err != nil || !os.SameFile(old, after) || !old.ModTime().Equal(after.ModTime()) {
							t.Errorf("file identity changed for %s: %v, %v", path, after, err)
						}
					}
					if oldBreadcrumb == nil {
						configLinkAbsent(t, filepath.Join(f.physical, "toolshed"))
					} else {
						configLinkBytes(t, breadcrumb, body, 0o600)
						if after, err := os.Lstat(breadcrumb); err != nil || !os.SameFile(oldBreadcrumb, after) || !oldBreadcrumb.ModTime().Equal(after.ModTime()) {
							t.Errorf("breadcrumb identity changed: %v, %v", after, err)
						}
					}
					checkConfigEntryUnchanged(t, f, config)
				})
			}
		})
	}
}

func TestEnsureRepairsRegisteredNodeFormReadinessWithoutCompatibilityFiles(t *testing.T) {
	for name, topology := range configLinkTopologies(true, true) {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, topology.linked)
			stable := filepath.Join(f.logicalGoGateway(), "bin", "model-gateway")
			oldCommand := `node "` + filepath.Join(f.logicalGateway(), "model-gateway.js") + `" readiness-gate`
			usersHooks := map[string]any{}
			for _, event := range []string{"SessionStart", "UserPromptSubmit"} {
				usersHooks[event] = []any{map[string]any{"hooks": []any{
					map[string]any{"type": "command", "command": oldCommand},
					map[string]any{"type": "command", "command": "echo personal"},
				}}}
			}
			body, err := json.Marshal(map[string]any{
				"theme": "dark", "env": map[string]string{"ANTHROPIC_BASE_URL": f.publicURL(), "PERSONAL": "retain"}, "hooks": usersHooks,
			})
			if err != nil {
				t.Fatal(err)
			}
			registered, unregistered := filepath.Join(f.base, "registered"), filepath.Join(f.base, "unregistered")
			registeredSettings := filepath.Join(registered, ".claude", "settings.local.json")
			unregisteredSettings := filepath.Join(unregistered, ".claude", "settings.local.json")
			for _, path := range []string{f.userSettings(), registeredSettings, unregisteredSettings} {
				configLinkWrite(t, path, string(body), 0o600)
			}
			configLinkWrite(t, filepath.Join(f.physicalGoGateway(), "wired-projects.json"), fmt.Sprintf("{\"projects\":[%q]}\n", registered), 0o600)
			configLinkRunEnsuredMaintenance(t, f)
			for _, path := range []string{f.userSettings(), registeredSettings} {
				var got struct {
					Theme string            `json:"theme"`
					Env   map[string]string `json:"env"`
					Hooks map[string]any    `json:"hooks"`
				}
				raw := configLinkFile(t, path, 0o600)
				if err := json.Unmarshal([]byte(raw), &got); err != nil {
					t.Fatalf("decode %s: %v", path, err)
				}
				for _, event := range []string{"SessionStart", "UserPromptSubmit"} {
					if !hookMigrateTHasExecHook(got.Hooks, event, stable) {
						t.Errorf("%s %s missing stable readiness hook: %s", path, event, raw)
					}
				}
				if strings.Contains(raw, "model-gateway.js") || strings.Count(raw, "echo personal") != 2 || got.Theme != "dark" || got.Env["PERSONAL"] != "retain" {
					t.Errorf("%s retains old hooks or dropped unrelated settings: %s", path, raw)
				}
			}
			configLinkBytes(t, unregisteredSettings, string(body), 0o600)
			configLinkNoCompatibilityDirs(t, f)
		})
	}
}

func configLinkRunEnsuredMaintenance(t *testing.T, f configLinkHome) {
	t.Helper()
	configLinkWrite(t, filepath.Join(f.physicalGoGateway(), "bin", "claude-code-proxy"), configLinkProxy, 0o700)
	var out, stderr bytes.Buffer
	started := false
	lc := ensure.Lifecycle{
		Start: func(_ context.Context, _ cmdctx.Call, req launch.StartRequest, _ func(string)) (launch.Outcome, error) {
			started = req.Operation == "ensure" && !req.ResumeIntent
			return launch.Outcome{OK: true}, nil
		},
		ReadStatus: func(context.Context, cmdctx.Call) (statuscore.Snapshot, error) {
			return statuscore.Snapshot{}, nil
		},
	}
	code := ensure.Run(ensure.WithLifecycle(t.Context(), lc), f.call(&out, &stderr), false)
	configLinkSuccess(t, code, out.String(), stderr.String())
	if !started {
		t.Error("ensure did not reach gateway start")
	}
}

func configLinkAssertSilentSessionStart(t *testing.T, f configLinkHome) {
	t.Helper()
	code, stdout, stderr := f.run(t.Context(), "hook", "session-start")
	if code != 0 || stdout != "" || stderr != "" {
		t.Fatalf("hook session-start: exit=%d stdout=%q stderr=%q; want exit 0 with empty streams", code, stdout, stderr)
	}
}

func checkConfigEntryUnchanged(t *testing.T, f configLinkHome, before os.FileInfo) {
	t.Helper()
	if after, err := os.Lstat(f.config); err != nil || !os.SameFile(before, after) || before.Mode() != after.Mode() {
		t.Errorf("configuration entry changed: %v, %v", after, err)
	}
	if f.config != f.physical {
		if target, err := os.Readlink(f.config); err != nil || target != "../storage" {
			t.Errorf("configuration link = %q, %v; want ../storage", target, err)
		}
	}
}

func configLinkNoCompatibilityDirs(t *testing.T, f configLinkHome) {
	t.Helper()
	for _, root := range []string{f.config, f.physical} {
		for _, rel := range []string{"model-gateway", "toolshed", filepath.Join("toolshed", "registry")} {
			configLinkAbsent(t, filepath.Join(root, rel))
		}
	}
}
