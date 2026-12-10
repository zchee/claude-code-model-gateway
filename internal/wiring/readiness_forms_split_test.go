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

package wiring_test

import (
	"net"
	"os"
	"os/user"
	"path/filepath"
	"slices"
	"testing"

	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/wiring"
)

func TestReadinessFormsAcrossGatewayDirectories(t *testing.T) {
	f := newReadinessSplitFixture(t)
	goBin := filepath.Join(f.goHome, "bin", "model-gateway")
	legacyBin := filepath.Join(f.legacyHome, "bin", "model-gateway")
	legacyCmd := `node "` + filepath.Join(f.legacyHome, "model-gateway.js") + `" readiness-gate`
	execArgs := []string{"readiness-gate"}
	command := func(path string, args any) map[string]any {
		return map[string]any{"type": "command", "command": path, "args": args}
	}
	tests := map[string]struct {
		hook  map[string]any
		owned bool
	}{
		"success: stable Go exec is owned":            {hook: command(goBin, execArgs), owned: true},
		"success: legacy Node shell is owned":         {hook: map[string]any{"type": "command", "command": legacyCmd}, owned: true},
		"success: legacy Go executable stays":         {hook: command(legacyBin, execArgs)},
		"success: override-state executable stays":    {hook: command(filepath.Join(f.state, "bin", "model-gateway"), execArgs)},
		"success: guessed executable stays":           {hook: command(filepath.Join(f.project, "bin", "model-gateway"), execArgs)},
		"success: Go sibling JavaScript stays":        {hook: map[string]any{"type": "command", "command": `node "` + filepath.Join(f.goHome, "model-gateway.js") + `" readiness-gate`}},
		"success: missing exec args stay":             {hook: map[string]any{"type": "command", "command": goBin}},
		"success: empty exec args stay":               {hook: command(goBin, []string{})},
		"success: null exec args stay":                {hook: command(goBin, nil)},
		"success: non-array exec args stay":           {hook: command(goBin, "readiness-gate")},
		"success: extra exec args stay":               {hook: command(goBin, []string{"readiness-gate", "--user-option"})},
		"success: whitespace in exec args stays":      {hook: command(goBin, []string{"readiness-gate "})},
		"success: whitespace in exec path stays":      {hook: command(goBin+" ", execArgs)},
		"success: whitespace in Node command stays":   {hook: map[string]any{"type": "command", "command": legacyCmd + " "}},
		"success: extended Node command stays":        {hook: map[string]any{"type": "command", "command": legacyCmd + " --user-option"}},
		"success: shell alias stays":                  {hook: map[string]any{"type": "command", "command": "/usr/bin/env " + legacyCmd}},
		"success: Node command with empty args stays": {hook: command(legacyCmd, []string{})},
		"success: Node command with null args stays":  {hook: command(legacyCmd, nil)},
		"success: wrong exec hook type stays":         {hook: map[string]any{"type": "prompt", "command": goBin, "args": execArgs}},
		"success: wrong Node hook type stays":         {hook: map[string]any{"type": "prompt", "command": legacyCmd}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			testedHook := tt.hook
			if tt.owned {
				// An operator can change the group's matcher or the hook's timeout without changing its command form.
				testedHook = map[string]any{"type": "command", "command": tt.hook["command"], "timeout": 7}
				if args, ok := tt.hook["args"]; ok {
					testedHook["args"] = args
				}
			}
			userHook := map[string]any{"type": "command", "command": "user-hook", "timeout": 12}
			untouched := []any{map[string]any{"hooks": []any{userHook}}}
			inputHooks := []any{testedHook, userHook}
			keptHooks := inputHooks
			if tt.owned {
				keptHooks = []any{userHook}
			}
			statusLine := map[string]any{"type": "command", "command": "user-status"}
			input, removed, reconciled := map[string]any{}, map[string]any{}, map[string]any{}
			for _, event := range []string{"SessionStart", "UserPromptSubmit"} {
				input[event] = []any{map[string]any{"matcher": "user-matcher", "hooks": inputHooks}}
				kept := []any{map[string]any{"matcher": "user-matcher", "hooks": keptHooks}}
				removed[event] = kept
				fresh := map[string]any{"hooks": []any{map[string]any{"type": "command", "command": goBin, "args": execArgs, "timeout": 35}}}
				if event == "SessionStart" {
					fresh["matcher"] = "startup|resume"
				}
				reconciled[event] = append(slices.Clone(kept), fresh)
			}
			for _, hooks := range []map[string]any{input, removed, reconciled} {
				hooks["PreToolUse"] = untouched
			}
			document := func(hooks map[string]any) string {
				return encoded(t, map[string]any{"hooks": hooks, "statusLine": statusLine})
			}
			before := []byte(document(input))
			equal(t, tt.owned, f.store.ReadinessHookPresent(before))
			got, err := f.store.SyncReadinessHooks(before, true)
			check(t, err)
			equal(t, object(t, document(reconciled)), object(t, string(got)))
			got, err = f.store.SyncReadinessHooks(before, false)
			check(t, err)
			equal(t, object(t, document(removed)), object(t, string(got)))
		})
	}
}

func TestRemoveEnvPreservesGatewaySocketEntries(t *testing.T) {
	f := newReadinessSplitFixture(t)
	const socket = "ANTHROPIC_UNIX_SOCKET"
	// Bind with a short relative address so the synthetic venue's absolute home length is immaterial on Darwin.
	// This test is not parallel; all wiring paths still come from the injected resolver.
	t.Chdir(f.config)
	for _, dir := range []string{"model-gateway", "claude-model-gateway"} {
		ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(dir, "gateway.sock"), Net: "unix"})
		check(t, err)
		ln.SetUnlinkOnClose(false)
		t.Cleanup(func() { check(t, ln.Close()) })
	}
	legacySocket := filepath.Join(f.legacyHome, "gateway.sock")
	goSocket := filepath.Join(f.goHome, "gateway.sock")
	stateSocket := filepath.Join(f.state, "gateway.sock")
	explicitSocket := filepath.Join(f.project, "chosen.sock")
	unrelatedSocket := filepath.Join(f.project, "unrelated.sock")
	for _, path := range []string{stateSocket, explicitSocket, unrelatedSocket} {
		put(t, path, "socket pathname canary\n")
	}
	entries := map[string]os.FileInfo{}
	for _, path := range []string{legacySocket, goSocket, stateSocket, explicitSocket, unrelatedSocket} {
		info, err := os.Lstat(path)
		check(t, err)
		entries[path] = info
	}
	for _, path := range []string{legacySocket, goSocket} {
		if entries[path].Mode()&os.ModeSocket == 0 {
			t.Fatalf("fixture %s is not a socket", path)
		}
	}
	tests := map[string]struct {
		path string
		keep bool
	}{
		"success: remove legacy socket setting":                {path: legacySocket},
		"success: remove Go default socket setting":            {path: goSocket},
		"success: remove effective state socket setting":       {path: stateSocket},
		"success: remove explicitly configured socket setting": {path: explicitSocket},
		"success: remove retired Windows pipe setting":         {path: `\\.\pipe\model-gateway`},
		"success: preserve unrelated socket setting":           {path: unrelatedSocket, keep: true},
	}
	f.env["CODEX_GATEWAY_SOCKET_PATH"] = explicitSocket
	settings := filepath.Join(f.config, "settings.json")
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			putEnv(t, settings, map[string]any{socket: tt.path, "USER_KEEP": "yes"})
			check(t, f.store.WriteEnv("user", "default", true))
			wantEnv := map[string]any{"USER_KEEP": "yes"}
			if tt.keep {
				wantEnv[socket] = tt.path
			}
			equal(t, wantEnv, envAt(t, settings))
			for path, want := range entries {
				got, err := os.Lstat(path)
				check(t, err)
				if !os.SameFile(want, got) || want.Mode() != got.Mode() {
					t.Errorf("socket pathname entry %s changed identity or mode", path)
				}
			}
			for _, path := range []string{stateSocket, explicitSocket, unrelatedSocket} {
				equal(t, "socket pathname canary\n", text(t, path))
			}
		})
	}
}

func TestReconcileReadinessHooksLeavesLegacyRegistryAndProjectAlone(t *testing.T) {
	tests := map[string]struct{ override bool }{
		"success: reconcile only projects registered in default Go state": {},
		"success: reconcile only projects registered in override state":   {override: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newReadinessSplitFixture(t)
			if !tt.override {
				delete(f.env, "MODEL_GATEWAY_STATE_DIR")
				f.state = f.goHome
			}
			f.env["CODEX_GATEWAY_PORT"] = "49123"
			active := filepath.Join(f.project, "active")
			legacy := filepath.Join(f.project, "legacy")
			activeSettings := filepath.Join(active, ".claude", "settings.local.json")
			legacySettings := filepath.Join(legacy, ".claude", "settings.local.json")
			activeRegistry := filepath.Join(f.state, "wired-projects.json")
			legacyRegistry := filepath.Join(f.legacyHome, "wired-projects.json")
			const initial = `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:49123","USER_KEEP":"yes"}}` + "\n"
			put(t, activeSettings, initial)
			put(t, legacySettings, initial)
			put(t, activeRegistry, encoded(t, map[string][]string{"projects": {active}}))
			put(t, legacyRegistry, encoded(t, map[string][]string{"projects": {legacy, filepath.Join(f.project, "missing")}}))

			// Keep the original inodes open so they cannot be reused by a replacement during reconciliation.
			type savedFile struct {
				info os.FileInfo
				data string
			}
			before := map[string]savedFile{}
			for _, path := range []string{legacySettings, legacyRegistry} {
				file, err := os.Open(path)
				check(t, err)
				t.Cleanup(func() { check(t, file.Close()) })
				info, err := file.Stat()
				check(t, err)
				before[path] = savedFile{info: info, data: text(t, path)}
			}

			check(t, f.store.MigrateReadinessHooks())

			for path, prev := range before {
				after, err := os.Lstat(path)
				check(t, err)
				if !os.SameFile(prev.info, after) || prev.info.Mode() != after.Mode() {
					t.Errorf("reconciliation changed identity or mode of %s", path)
				}
				if got := text(t, path); got != prev.data {
					t.Errorf("reconciliation changed bytes of %s: %q, want %q", path, got, prev.data)
				}
			}
			got := text(t, activeSettings)
			if got == initial {
				t.Error("reconciliation did not update the active project's settings")
			}
			activeDoc := object(t, got)
			equal(t, object(t, initial)["env"], activeDoc["env"])
			hook := map[string]any{"type": "command", "command": filepath.Join(f.goHome, "bin", "model-gateway"), "args": []string{"readiness-gate"}, "timeout": 35}
			wantHooks := map[string]any{
				"SessionStart":     []any{map[string]any{"matcher": "startup|resume", "hooks": []any{hook}}},
				"UserPromptSubmit": []any{map[string]any{"hooks": []any{hook}}},
			}
			equal(t, object(t, encoded(t, wantHooks)), activeDoc["hooks"])
			projects, err := f.store.RecordedProjects()
			check(t, err)
			equal(t, []string{active}, projects)
		})
	}
}

type readinessSplitFixture struct {
	store                                      wiring.Store
	env                                        map[string]string
	config, project, goHome, legacyHome, state string
}

func newReadinessSplitFixture(t *testing.T) readinessSplitFixture {
	t.Helper()
	// TestMain attests the isolated account; a private child of its real home avoids a world-writable ancestor.
	account, err := user.Current()
	check(t, err)
	base, err := os.MkdirTemp(account.HomeDir, "settings-")
	check(t, err)
	t.Cleanup(func() { check(t, os.RemoveAll(base)) })
	home, config, project, state := filepath.Join(base, "h"), filepath.Join(base, "c"), filepath.Join(base, "p"), filepath.Join(base, "s")
	for _, dir := range []string{home, config, project, state, filepath.Join(config, "model-gateway"), filepath.Join(config, "claude-model-gateway")} {
		check(t, os.Mkdir(dir, 0o700))
	}
	publicConfig := filepath.Join(home, ".claude")
	check(t, os.Symlink(config, publicConfig))
	env := map[string]string{"MODEL_GATEWAY_STATE_DIR": state}
	lookup := func(key string) (string, bool) { v, ok := env[key]; return v, ok }
	store := wiring.Store{
		Paths:   paths.New(lookup, func() (string, error) { return home, nil }, func() (string, error) { return project, nil }),
		Project: project,
		Lookup:  lookup,
	}
	return readinessSplitFixture{
		store: store, env: env, config: publicConfig, project: project,
		goHome: filepath.Join(publicConfig, "claude-model-gateway"), legacyHome: filepath.Join(publicConfig, "model-gateway"), state: state,
	}
}
