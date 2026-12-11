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
	"bytes"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli"
	"github.com/zchee/claude-model-gateway/internal/cli/version"
	"github.com/zchee/claude-model-gateway/internal/migrate"
)

type hookMigrateTWorld struct {
	root      string
	home      string
	project   string
	stateDir  string
	hostsFile string
	exe       string
	env       map[string]string
}

func hookMigrateTNewWorld(t *testing.T) *hookMigrateTWorld {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(root, "home")
	project := filepath.Join(root, "project")
	hostsFile := filepath.Join(root, "hosts")
	for _, dir := range []string{home, project} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(hostsFile, []byte("127.0.0.1 localhost\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("resolve test executable: %v", err)
	}
	return &hookMigrateTWorld{
		root:      root,
		home:      home,
		project:   project,
		stateDir:  filepath.Join(home, ".claude", "model-gateway"),
		hostsFile: hostsFile,
		exe:       exe,
		env: map[string]string{
			"HOME":                     home,
			"CODEX_GATEWAY_HOSTS_FILE": hostsFile,
		},
	}
}

func (w *hookMigrateTWorld) process() cli.Process {
	return cli.Process{
		Lookup: func(name string) (string, bool) {
			v, ok := w.env[name]
			return v, ok
		},
		Environ: func() []string {
			out := make([]string, 0, len(w.env))
			for _, k := range slices.Sorted(maps.Keys(w.env)) {
				out = append(out, k+"="+w.env[k])
			}
			return out
		},
		Home:       func() (string, error) { return w.home, nil },
		Cwd:        func() (string, error) { return w.project, nil },
		Executable: func() (string, error) { return w.exe, nil },
	}
}

func (w *hookMigrateTWorld) run(argv ...string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	code := cli.RunProcess(argv, strings.NewReader(""), &stdout, &stderr, w.process())
	return code, stdout.String(), stderr.String()
}

func (w *hookMigrateTWorld) runHistoricalMigration(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := cli.RunHistoricalMigrationForTest(t.Context(), args, &stdout, &stderr, w.process())
	return code, stdout.String(), stderr.String()
}

func hookMigrateTWriteFile(t *testing.T, path string, data []byte, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatal(err)
	}
}

func hookMigrateTUnusedPort(t *testing.T) int {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate closed port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	if err := ln.Close(); err != nil {
		t.Fatalf("close allocated port: %v", err)
	}
	return port
}

func hookMigrateTSetupLegacyInstall(t *testing.T, w *hookMigrateTWorld) (legacyRoot, oldCLI string) {
	t.Helper()
	legacyRoot = filepath.Join(w.root, "legacy-plugin")
	oldCLI = filepath.Join(legacyRoot, "bin", "model-gateway.js")
	hookMigrateTWriteFile(t, oldCLI, []byte("#!/usr/bin/env node\n"), 0o755)
	hookMigrateTWriteFile(t, filepath.Join(legacyRoot, ".claude-plugin", "plugin.json"), []byte(`{"name":"model-gateway","version":"0.52.0"}`+"\n"), 0o600)

	type pluginEntry struct {
		Version     string `json:"version"`
		Scope       string `json:"scope"`
		InstallPath string `json:"installPath"`
	}
	regData, err := json.Marshal(struct {
		Plugins map[string][]pluginEntry `json:"plugins"`
	}{
		Plugins: map[string][]pluginEntry{
			"model-gateway@eigenwise-toolshed": {{
				Version:     "0.52.0",
				Scope:       "user",
				InstallPath: legacyRoot,
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	regData = append(regData, '\n')
	hookMigrateTWriteFile(t, filepath.Join(w.home, ".claude", "plugins", "installed_plugins.json"), regData, 0o600)
	return legacyRoot, oldCLI
}

func TestHookLegacyRegistryCause(t *testing.T) {
	tests := map[string]struct {
		secondRegistry bool
		scope          string
		project        bool
		install        string
		wantStatus     string
		severalRows    bool
		longProject    bool
		wantScope      string
		longInstall    bool
	}{
		"error: an installed user registration still refuses": {
			scope: "user", install: "directory", wantStatus: "is present",
		},
		"error: a project registration in the second registry names its missing install": {
			secondRegistry: true, scope: "project", project: true, wantStatus: "is missing",
		},
		"error: a dangling install link is present even without scope": {
			install: "link", wantStatus: "is present",
		},
		"error: an unobservable install path does not clear a registration": {
			scope: "user", install: "loop", wantStatus: "could not be checked",
		},
		"error: first of six registration rows wins and the stop marker is counted": {
			scope: "local", project: true, wantStatus: "is missing", severalRows: true,
		},
		"error: project path truncates before a split rune and escapes a control character": {
			scope: "project", longProject: true, wantStatus: "is missing",
		},
		"error: unknown scope is quoted and truncated": {
			scope: "unknown\n" + strings.Repeat("x", 256), wantScope: "\"unknown\\n" + strings.Repeat("x", 248) + "\" (truncated)", wantStatus: "is missing",
		},
		"error: managed scope is not quoted": {
			scope: "managed", wantStatus: "is missing",
		},
		"error: install path is truncated for display but checked in full": {
			scope: "user", longInstall: true, wantStatus: "is present",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			w := hookMigrateTNewWorld(t)
			w.env["CLAUDE_CODE_PLUGIN_CACHE_DIR"] = filepath.Join(w.root, "plugin-cache")
			registry := filepath.Join(w.env["CLAUDE_CODE_PLUGIN_CACHE_DIR"], "installed_plugins.json")
			if tc.secondRegistry {
				hookMigrateTWriteFile(t, registry, []byte(`{"plugins":{}}`), 0o600)
				registry = filepath.Join(w.home, ".claude", "plugins", "installed_plugins.json")
			}
			installPath := filepath.Join(w.root, "plugin-install")
			if tc.longInstall {
				installPath = filepath.Join(installPath, strings.Repeat("a", 150), strings.Repeat("b", 150), "leaf")
				hookMigrateTWriteFile(t, installPath, nil, 0o600)
			}
			switch tc.install {
			case "directory":
				if err := os.Mkdir(installPath, 0o700); err != nil {
					t.Fatal(err)
				}
			case "link":
				if err := os.Symlink(filepath.Join(w.root, "missing-target"), installPath); err != nil {
					t.Fatal(err)
				}
			case "loop":
				if err := os.Symlink(installPath, installPath); err != nil {
					t.Fatal(err)
				}
				installPath = filepath.Join(installPath, "child")
			}
			row := map[string]string{"installPath": installPath}
			rowText := "scope not recorded"
			if tc.scope != "" {
				row["scope"] = tc.scope
				rowText = "scope " + tc.scope
				if tc.wantScope != "" {
					rowText = "scope " + tc.wantScope
				}
			}
			if tc.project {
				project := filepath.Join(w.root, `project "name"`)
				row["projectPath"] = project
				rowText += fmt.Sprintf(", project %q", project)
			}
			if tc.longProject {
				prefix := "/project\n" + strings.Repeat("a", 246)
				row["projectPath"] = prefix + "界" + strings.Repeat("b", 742)
				rowText += fmt.Sprintf(", project %q (truncated)", prefix)
			}
			rows := []map[string]string{row}
			if tc.severalRows {
				for i := range 5 {
					rows = append(rows, map[string]string{"scope": "project", "installPath": filepath.Join(w.root, "other", strconv.Itoa(i))})
				}
				hookMigrateTWriteFile(t, filepath.Join(w.stateDir, "intentionally-stopped.json"), []byte("{}\n"), 0o600)
			}
			data, err := json.Marshal(map[string]any{"plugins": map[string][]map[string]string{"model-gateway@eigenwise-toolshed": rows}})
			if err != nil {
				t.Fatal(err)
			}
			hookMigrateTWriteFile(t, registry, data, 0o600)

			var stdout, stderr bytes.Buffer
			code := cli.RunProcessContext(t.Context(), []string{"model-gateway", "hook", "session-start"}, nil, &stdout, &stderr, w.process())
			if code != 1 || stdout.Len() != 0 {
				t.Errorf("hook = (%d, %q, %q); want exit 1 and empty stdout", code, stdout.String(), stderr.String())
			}
			installText := strconv.Quote(installPath)
			if tc.longInstall {
				installText = strconv.Quote(installPath[:256]) + " (truncated)"
			}
			cause := legacyRegistryCause(registry, rowText+fmt.Sprintf(", install path %s %s", installText, tc.wantStatus))
			if tc.severalRows {
				cause += legacyMoreCausesHint
			}
			if diff := gocmp.Diff(legacyRefusalWithCause(cause), stderr.String()); diff != "" {
				t.Errorf("stderr (-want +got):\n%s", diff)
			}
		})
	}
}

func TestHookSessionStartCLI(t *testing.T) {
	tests := map[string]struct {
		argv  []string
		setup func(t *testing.T, w *hookMigrateTWorld)
		check func(t *testing.T, w *hookMigrateTWorld, code int, stdout, stderr string)
	}{
		"success: valid CLAUDE_PLUGIN_ROOT writes launchers and breadcrumb": {
			argv: []string{"model-gateway", "hook", "session-start"},
			setup: func(t *testing.T, w *hookMigrateTWorld) {
				t.Helper()
				pluginRoot := filepath.Join(w.root, "plugin-stage")
				manifest, err := json.Marshal(struct {
					Name    string `json:"name"`
					Version string `json:"version"`
				}{
					Name:    "model-gateway",
					Version: version.String(),
				})
				if err != nil {
					t.Fatal(err)
				}
				hookMigrateTWriteFile(t, filepath.Join(pluginRoot, ".claude-plugin", "plugin.json"), append(manifest, '\n'), 0o600)
				w.env["CLAUDE_PLUGIN_ROOT"] = pluginRoot
			},
			check: func(t *testing.T, w *hookMigrateTWorld, code int, stdout, stderr string) {
				t.Helper()
				if code != 0 || stdout != "" || stderr != "" {
					t.Fatalf("got code=%d stdout=%q stderr=%q, want code=0 empty stdout/stderr", code, stdout, stderr)
				}
				for _, rel := range []string{"model-gateway.js", "update.js"} {
					if _, err := os.Stat(filepath.Join(w.stateDir, rel)); err != nil {
						t.Errorf("missing published launcher %s: %v", rel, err)
					}
				}
				breadPath := filepath.Join(w.home, ".claude", "toolshed", "registry", "model-gateway.json")
				raw, err := os.ReadFile(breadPath)
				if err != nil {
					t.Fatalf("read breadcrumb %s: %v", breadPath, err)
				}
				var got struct {
					SchemaVersion int    `json:"schemaVersion"`
					Name          string `json:"name"`
					Version       string `json:"version"`
					Root          string `json:"root"`
				}
				if err := json.Unmarshal(raw, &got); err != nil {
					t.Fatalf("unmarshal breadcrumb: %v", err)
				}
				wantRoot := w.env["CLAUDE_PLUGIN_ROOT"]
				if got.SchemaVersion != 1 || got.Name != "model-gateway" || got.Version != version.String() || got.Root != wantRoot {
					t.Errorf("breadcrumb = %+v, want schemaVersion=1 name=model-gateway version=%q root=%q", got, version.String(), wantRoot)
				}
			},
		},
		"success: missing CLAUDE_PLUGIN_ROOT writes launchers only": {
			argv: []string{"model-gateway", "hook", "session-start"},
			check: func(t *testing.T, w *hookMigrateTWorld, code int, stdout, stderr string) {
				t.Helper()
				if code != 0 || stdout != "" || stderr != "" {
					t.Fatalf("got code=%d stdout=%q stderr=%q, want code=0 empty stdout/stderr", code, stdout, stderr)
				}
				for _, rel := range []string{"model-gateway.js", "update.js"} {
					if _, err := os.Stat(filepath.Join(w.stateDir, rel)); err != nil {
						t.Errorf("missing published launcher %s: %v", rel, err)
					}
				}
				breadPath := filepath.Join(w.home, ".claude", "toolshed", "registry", "model-gateway.json")
				if _, err := os.Lstat(breadPath); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("expected no breadcrumb when CLAUDE_PLUGIN_ROOT missing, stat err=%v", err)
				}
			},
		},
		"success: unreadable CLAUDE_PLUGIN_ROOT writes launchers only": {
			argv: []string{"model-gateway", "hook", "session-start"},
			setup: func(t *testing.T, w *hookMigrateTWorld) {
				t.Helper()
				w.env["CLAUDE_PLUGIN_ROOT"] = filepath.Join(w.root, "missing-plugin-root")
			},
			check: func(t *testing.T, w *hookMigrateTWorld, code int, stdout, stderr string) {
				t.Helper()
				if code != 0 || stdout != "" || stderr != "" {
					t.Fatalf("got code=%d stdout=%q stderr=%q, want code=0 empty stdout/stderr", code, stdout, stderr)
				}
				for _, rel := range []string{"model-gateway.js", "update.js"} {
					if _, err := os.Stat(filepath.Join(w.stateDir, rel)); err != nil {
						t.Errorf("missing published launcher %s: %v", rel, err)
					}
				}
				breadPath := filepath.Join(w.home, ".claude", "toolshed", "registry", "model-gateway.json")
				if _, err := os.Lstat(breadPath); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("expected no breadcrumb when CLAUDE_PLUGIN_ROOT unreadable, stat err=%v", err)
				}
			},
		},
		"error: uncommitted legacy home advises keeping the Node plugin": {
			argv: []string{"model-gateway", "hook", "session-start"},
			setup: func(t *testing.T, w *hookMigrateTWorld) {
				t.Helper()
				hookMigrateTSetupLegacyInstall(t, w)
			},
			check: func(t *testing.T, w *hookMigrateTWorld, code int, stdout, stderr string) {
				t.Helper()
				if code != 1 {
					t.Errorf("exit code = %d, want 1", code)
				}
				cause := legacyRegistryCause(filepath.Join(w.home, ".claude", "plugins", "installed_plugins.json"),
					fmt.Sprintf("scope user, install path %q is present", filepath.Join(w.root, "legacy-plugin")))
				if diff := gocmp.Diff(legacyRefusalWithCause(cause), stderr); diff != "" {
					t.Errorf("stderr mismatch (-want +got):\n%s", diff)
				}
				if stdout != "" {
					t.Errorf("stdout = %q, want empty", stdout)
				}
			},
		},
		"error: missing subcommand exits with usage status two": {
			argv: []string{"model-gateway", "hook"},
			check: func(t *testing.T, _ *hookMigrateTWorld, code int, _, stderr string) {
				t.Helper()
				if code != 2 {
					t.Errorf("exit code = %d, want 2", code)
				}
				if diff := gocmp.Diff("usage: model-gateway hook session-start\n", stderr); diff != "" {
					t.Errorf("stderr mismatch (-want +got):\n%s", diff)
				}
			},
		},
		"error: unknown subcommand exits with usage status two": {
			argv: []string{"model-gateway", "hook", "foo"},
			check: func(t *testing.T, _ *hookMigrateTWorld, code int, _, stderr string) {
				t.Helper()
				if code != 2 {
					t.Errorf("exit code = %d, want 2", code)
				}
				if diff := gocmp.Diff("usage: model-gateway hook session-start\n", stderr); diff != "" {
					t.Errorf("stderr mismatch (-want +got):\n%s", diff)
				}
			},
		},
		"error: shadow mode refuses hook command": {
			argv: []string{"model-gateway", "hook", "session-start"},
			setup: func(t *testing.T, w *hookMigrateTWorld) {
				t.Helper()
				w.env["MODEL_GATEWAY_SHADOW"] = "1"
			},
			check: func(t *testing.T, _ *hookMigrateTWorld, code int, _, stderr string) {
				t.Helper()
				if code != 1 {
					t.Errorf("exit code = %d, want 1", code)
				}
				if diff := gocmp.Diff("model-gateway: command unavailable in shadow mode.\n", stderr); diff != "" {
					t.Errorf("stderr mismatch (-want +got):\n%s", diff)
				}
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			w := hookMigrateTNewWorld(t)
			if tt.setup != nil {
				tt.setup(t, w)
			}
			code, stdout, stderr := w.run(tt.argv...)
			tt.check(t, w, code, stdout, stderr)
		})
	}
}

func TestMigrateCLI(t *testing.T) {
	t.Run("validation and shadow refusals", func(t *testing.T) {
		tests := map[string]struct {
			argv       []string
			shadow     bool
			wantCode   int
			wantStderr string
		}{
			"error: missing mode flag exits two": {
				argv:       []string{"model-gateway", "migrate"},
				wantCode:   2,
				wantStderr: "usage: model-gateway migrate (--start | --keep-stopped | --rollback) [--sessions-closed]\n",
			},
			"error: mutually exclusive mode flags exit two": {
				argv:       []string{"model-gateway", "migrate", "--start", "--rollback"},
				wantCode:   2,
				wantStderr: "usage: model-gateway migrate (--start | --keep-stopped | --rollback) [--sessions-closed]\n",
			},
			"error: shadow mode refuses migrate command": {
				argv:       []string{"model-gateway", "migrate", "--keep-stopped"},
				shadow:     true,
				wantCode:   1,
				wantStderr: "model-gateway: command unavailable in shadow mode.\n",
			},
		}

		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				w := hookMigrateTNewWorld(t)
				if tt.shadow {
					w.env["MODEL_GATEWAY_SHADOW"] = "1"
				}
				code, _, stderr := w.run(tt.argv...)
				if code != tt.wantCode {
					t.Errorf("exit code = %d, want %d", code, tt.wantCode)
				}
				if diff := gocmp.Diff(tt.wantStderr, stderr); diff != "" {
					t.Errorf("stderr mismatch (-want +got):\n%s", diff)
				}
			})
		}
	})

	t.Run("error: Node-managed hosts block refuses without mutating files", func(t *testing.T) {
		w := hookMigrateTNewWorld(t)
		w.env["CODEX_GATEWAY_PORT"] = strconv.Itoa(hookMigrateTUnusedPort(t))
		w.env["CODEX_GATEWAY_PROXY_PORT"] = strconv.Itoa(hookMigrateTUnusedPort(t))
		hookMigrateTSetupLegacyInstall(t, w)

		hostsContent := "127.0.0.1 localhost\n# >>> model-gateway RC compatibility >>>\n127.0.0.1 api.anthropic.com\n# <<< model-gateway RC compatibility <<<\n"
		hookMigrateTWriteFile(t, w.hostsFile, []byte(hostsContent), 0o600)

		userSettingsPath := filepath.Join(w.home, ".claude", "settings.json")
		legacyHook, err := json.Marshal(`node "` + filepath.Join(w.stateDir, "model-gateway.js") + `" readiness-gate`)
		if err != nil {
			t.Fatal(err)
		}
		settingsContent := `{"enabledPlugins":{"model-gateway@eigenwise-toolshed":false},"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com"},"hooks":{"SessionStart":[{"matcher":"startup|resume","hooks":[{"type":"command","command":` + string(legacyHook) + `,"timeout":35}]}]}}` + "\n"
		hookMigrateTWriteFile(t, userSettingsPath, []byte(settingsContent), 0o600)

		regPath := filepath.Join(w.home, ".claude", "plugins", "installed_plugins.json")
		regBefore, err := os.ReadFile(regPath)
		if err != nil {
			t.Fatal(err)
		}

		code, _, stderr := w.runHistoricalMigration(t, "--keep-stopped")
		if code == 0 {
			t.Fatalf("expected non-zero refusal exit with managed hosts block, stderr=%q", stderr)
		}
		if !strings.Contains(stderr, w.hostsFile) && !strings.Contains(stderr, "managed hosts block") {
			t.Errorf("stderr %q does not mention managed hosts block", stderr)
		}

		if gotHosts, err := os.ReadFile(w.hostsFile); err != nil || string(gotHosts) != hostsContent {
			t.Errorf("hosts file mutated (err=%v): got %q", err, string(gotHosts))
		}
		if gotSettings, err := os.ReadFile(userSettingsPath); err != nil || string(gotSettings) != settingsContent {
			t.Errorf("settings mutated (err=%v): got %q", err, string(gotSettings))
		}
		if gotReg, err := os.ReadFile(regPath); err != nil || !bytes.Equal(gotReg, regBefore) {
			t.Errorf("installed_plugins.json mutated (err=%v)", err)
		}
		if _, err := os.Lstat(filepath.Join(w.stateDir, "bin", "model-gateway")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("stable binary must not be created on hosts refusal, stat err=%v", err)
		}
		if _, err := os.Lstat(filepath.Join(w.stateDir, "intentionally-stopped.json")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("stop marker must not be created on hosts refusal, stat err=%v", err)
		}
	})

	t.Run("success: keep-stopped migrates legacy URL home and rollback restores pre-images", func(t *testing.T) {
		w := hookMigrateTNewWorld(t)
		w.env["CODEX_GATEWAY_PORT"] = strconv.Itoa(hookMigrateTUnusedPort(t))
		w.env["CODEX_GATEWAY_PROXY_PORT"] = strconv.Itoa(hookMigrateTUnusedPort(t))
		_, oldCLI := hookMigrateTSetupLegacyInstall(t, w)

		pluginRoot := filepath.Join(w.root, "new-plugin")
		manifest, err := json.Marshal(struct {
			Name    string `json:"name"`
			Version string `json:"version"`
		}{
			Name:    "model-gateway",
			Version: version.String(),
		})
		if err != nil {
			t.Fatal(err)
		}
		hookMigrateTWriteFile(t, filepath.Join(pluginRoot, ".claude-plugin", "plugin.json"), append(manifest, '\n'), 0o600)
		w.env["CLAUDE_PLUGIN_ROOT"] = pluginRoot

		legacyHookJSON, err := json.Marshal(`node "` + filepath.Join(w.stateDir, "model-gateway.js") + `" readiness-gate`)
		if err != nil {
			t.Fatal(err)
		}
		userSettingsPath := filepath.Join(w.home, ".claude", "settings.json")
		beforeSettings := `{
  "enabledPlugins": {
    "model-gateway@eigenwise-toolshed": false
  },
  "env": {
    "ANTHROPIC_BASE_URL": "http://api.anthropic.com",
    "PERSONAL": "keep"
  },
  "hooks": {
    "SessionStart": [
      {
        "matcher": "startup|resume",
        "hooks": [
          {
            "type": "command",
            "command": ` + string(legacyHookJSON) + `,
            "timeout": 35
          }
        ]
      },
      {
        "hooks": [
          {
            "type": "command",
            "command": "echo keep-user-hook"
          }
        ]
      }
    ],
    "UserPromptSubmit": [
      {
        "hooks": [
          {
            "type": "command",
            "command": ` + string(legacyHookJSON) + `,
            "timeout": 35
          }
        ]
      }
    ]
  }
}
`
		hookMigrateTWriteFile(t, userSettingsPath, []byte(beforeSettings), 0o600)

		code, stdout, stderr := w.runHistoricalMigration(t, "--keep-stopped")
		if code != 0 {
			t.Fatalf("migrate --keep-stopped failed (code=%d)\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		if !strings.Contains(stdout, "migration committed: keep-stopped\n") {
			t.Errorf("stdout %q missing keep-stopped confirmation", stdout)
		}
		if !strings.Contains(stderr, "legacy ANTHROPIC_BASE_URL") || !strings.Contains(stderr, "env --") {
			t.Errorf("stderr %q missing non-fatal legacy URL remedy notice", stderr)
		}

		stableBin := filepath.Join(w.stateDir, "bin", "model-gateway")
		gotBin, err := os.ReadFile(stableBin)
		if err != nil {
			t.Fatalf("read installed stable binary %s: %v", stableBin, err)
		}
		wantBin, err := os.ReadFile(w.exe)
		if err != nil {
			t.Fatalf("read source binary %s: %v", w.exe, err)
		}
		if !bytes.Equal(gotBin, wantBin) {
			t.Errorf("installed stable binary bytes differ from %s", w.exe)
		}
		for _, rel := range []string{"model-gateway.js", "update.js", "intentionally-stopped.json"} {
			if _, err := os.Stat(filepath.Join(w.stateDir, rel)); err != nil {
				t.Errorf("missing expected state file %s: %v", rel, err)
			}
		}

		migratedRaw, err := os.ReadFile(userSettingsPath)
		if err != nil {
			t.Fatalf("read migrated user settings: %v", err)
		}
		if strings.Contains(string(migratedRaw), "model-gateway.js") {
			t.Errorf("legacy readiness hook remained in migrated settings:\n%s", string(migratedRaw))
		}
		if !strings.Contains(string(migratedRaw), "echo keep-user-hook") {
			t.Errorf("unrelated user hook lost during migration:\n%s", string(migratedRaw))
		}
		var migratedObj map[string]any
		if err := json.Unmarshal(migratedRaw, &migratedObj); err != nil {
			t.Fatalf("unmarshal migrated settings: %v", err)
		}
		envObj, _ := migratedObj["env"].(map[string]any)
		if envObj["ANTHROPIC_BASE_URL"] != "http://api.anthropic.com" || envObj["PERSONAL"] != "keep" {
			t.Errorf("migrated env = %#v, want legacy ANTHROPIC_BASE_URL and PERSONAL preserved", envObj)
		}
		hooksObj, _ := migratedObj["hooks"].(map[string]any)
		if !hookMigrateTHasExecHook(hooksObj, "SessionStart", stableBin) || !hookMigrateTHasExecHook(hooksObj, "UserPromptSubmit", stableBin) {
			t.Errorf("migrated hooks missing exec-form readiness hooks for %s:\n%s", stableBin, string(migratedRaw))
		}

		journalMatches, err := filepath.Glob(filepath.Join(w.stateDir, "migration", "*", "events.jsonl"))
		if err != nil {
			t.Fatal(err)
		}
		if len(journalMatches) != 1 {
			t.Fatalf("journal events.jsonl count = %d (%v), want 1", len(journalMatches), journalMatches)
		}
		eventsRaw, err := os.ReadFile(journalMatches[0])
		if err != nil {
			t.Fatal(err)
		}
		manifestRaw, err := os.ReadFile(filepath.Join(filepath.Dir(journalMatches[0]), "manifest.json"))
		if err != nil {
			t.Fatal(err)
		}
		journalState, err := migrate.InspectJournal(manifestRaw, eventsRaw)
		if err != nil {
			t.Fatalf("InspectJournal: %v\nevents:\n%s", err, string(eventsRaw))
		}
		if journalState.Torn || journalState.Phase != "committed" || journalState.EndState != "keep-stopped" {
			t.Errorf("journal state = %+v, want committed keep-stopped without torn tail:\n%s", journalState, string(eventsRaw))
		}
		if !strings.Contains(string(eventsRaw), `"action":"done","op":"commit"`) {
			t.Errorf("journal missing done commit event:\n%s", string(eventsRaw))
		}

		rbCode, rbStdout, rbStderr := w.runHistoricalMigration(t, "--rollback")
		if rbCode != 0 {
			t.Fatalf("migrate --rollback failed (code=%d)\nstdout:\n%s\nstderr:\n%s", rbCode, rbStdout, rbStderr)
		}
		restoredRaw, err := os.ReadFile(userSettingsPath)
		if err != nil {
			t.Fatalf("read rolled-back settings: %v", err)
		}
		if diff := gocmp.Diff(beforeSettings, string(restoredRaw)); diff != "" {
			t.Errorf("rolled-back settings mismatch (-want +got):\n%s", diff)
		}
		if _, err := os.Lstat(stableBin); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("stable binary still exists after rollback, stat err=%v", err)
		}
		if _, err := os.Lstat(filepath.Join(w.stateDir, "intentionally-stopped.json")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("stop marker still exists after rollback, stat err=%v", err)
		}
		if !strings.Contains(rbStdout, "claude plugin enable model-gateway@eigenwise-toolshed --scope user") {
			t.Errorf("rollback stdout missing re-enable command:\n%s", rbStdout)
		}
		if !strings.Contains(rbStdout, oldCLI) || !strings.Contains(rbStdout, " start") {
			t.Errorf("rollback stdout missing Node start command for %s:\n%s", oldCLI, rbStdout)
		}
	})
}

func hookMigrateTHasExecHook(hooksObj map[string]any, event, command string) bool {
	groups, _ := hooksObj[event].([]any)
	for _, rawGroup := range groups {
		group, _ := rawGroup.(map[string]any)
		items, _ := group["hooks"].([]any)
		for _, rawHook := range items {
			hook, _ := rawHook.(map[string]any)
			cmd, _ := hook["command"].(string)
			args, _ := hook["args"].([]any)
			if cmd == command && len(args) == 1 && args[0] == "readiness-gate" {
				return true
			}
		}
	}
	return false
}
