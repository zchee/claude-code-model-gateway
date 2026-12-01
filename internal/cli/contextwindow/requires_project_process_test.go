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

//go:build process && unix

package contextwindow_test

import "testing"

// TestClaudeWindowRequiresProject checks where a Claude cap goes. A changed cap other than full needs at least one
// registered project still wired to the gateway at project scope; without one the command exits 2 with the
// refusal on standard error and saves nothing. A permitted change rewrites autoCompactWindow in the local settings
// of every registered project, and only there, where it is missing or holds the previously saved value; any other
// value is the user's and is named as skipped, after every changed file. User settings and an unregistered current
// project are never written. The command starts no process.
func TestClaudeWindowRequiresProject(t *testing.T) {
	const personal = `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"},"autoCompactWindow":300000}`
	const owned = `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"},"hooks":{"Stop":[{"hooks":[{"type":"command","command":"echo personal"}]}]},"autoCompactWindow":400000}`
	refused := ctxwTExpect{status: 2, diagnostics: ctxwTRefusal}
	tests := map[string]struct {
		files    map[string]string
		projects []string
		tokens   []string
		want     ctxwTExpect
	}{
		// Catches a cap written at user scope, or saved, when no project is registered.
		"error: a cap with no registered project is refused before any write": {
			files:  map[string]string{ctxwTUserSettings: ctxwTWired},
			tokens: []string{"--claude", "500000"},
			want:   refused,
		},
		// Catches a registered project counted although its settings no longer point at the gateway, and an
		// enumeration that does not repair the registry (read-only, deleting it, or leaving other contents).
		"error: a cap whose only registered project is no longer wired is refused": {
			files: map[string]string{
				ctxwTUserSettings: ctxwTWired,
				ctxwTProjectLocal: `{"env":{"ANTHROPIC_BASE_URL":"https://gateway.invalid"}}`,
			},
			projects: []string{ctxwTProject},
			tokens:   []string{"--claude", "500000"},
			want:     ctxwTExpect{status: 2, diagnostics: ctxwTRefusal, registry: true},
		},
		// Catches an earlier valid pair saved before the refusal.
		"error: a refused cap after a valid Codex pair saves nothing": {
			tokens: []string{"--codex", "200000", "--claude", "500000"},
			want:   refused,
		},
		// Catches full refused for want of a project.
		"success: full needs no registered project": {
			files:  map[string]string{ctxwTStateFile: `{"claude":500000}`},
			tokens: []string{"--claude", "full"},
			want: ctxwTExpect{
				log:   []string{ctxwTSavedLine, ctxwTClaudeFull, ctxwTCodexDefault, ctxwTGrokDefault, ctxwTRestart},
				state: "{\n  \"claude\": \"full\"\n}\n",
			},
		},
		// Catches a cap written into user or project-shared settings instead of the registered project-local file,
		// and a personal hook lost in the rewrite.
		"success: a cap goes into the registered project-local settings only": {
			files: map[string]string{
				ctxwTUserSettings:  `{"theme":"dark"}`,
				ctxwTProjectLocal:  ctxwTWiredHook,
				ctxwTProjectShared: `{"permissions":{}}`,
			},
			projects: []string{ctxwTProject},
			tokens:   []string{"--claude", "500000"},
			want: ctxwTExpect{
				log:   []string{"updated autoCompactWindow in {project}", ctxwTSavedLine, ctxwTClaude500k, ctxwTCodexDefault, ctxwTGrokDefault, ctxwTRestart},
				state: "{\n  \"claude\": 500000\n}\n",
				caps:  map[string]any{ctxwTProjectLocal: float64(500000)},
			},
		},
		// Catches only the first registration synchronized, and the current project written although it is not
		// registered.
		"success: every registered project gets the cap and the unregistered current project does not": {
			files: map[string]string{
				ctxwTProjectLocal:  ctxwTWiredHook,
				ctxwTOtherLocal:    ctxwTWiredHook,
				ctxwTLocalSettings: ctxwTWired,
			},
			projects: []string{ctxwTProject, ctxwTOtherProject},
			tokens:   []string{"--claude", "500000"},
			want: ctxwTExpect{
				log:   []string{"updated autoCompactWindow in {project}", "updated autoCompactWindow in {other}", ctxwTSavedLine, ctxwTClaude500k, ctxwTCodexDefault, ctxwTGrokDefault, ctxwTRestart},
				state: "{\n  \"claude\": 500000\n}\n",
				caps:  map[string]any{ctxwTProjectLocal: float64(500000), ctxwTOtherLocal: float64(500000)},
			},
		},
		// Catches the synchronization result printed in registry order instead of every change before every skip.
		"success: changed files are named before skipped ones": {
			files: map[string]string{
				ctxwTProjectLocal: personal,
				ctxwTOtherLocal:   ctxwTWiredHook,
			},
			projects: []string{ctxwTProject, ctxwTOtherProject},
			tokens:   []string{"--claude", "500000"},
			want: ctxwTExpect{
				log:   []string{"updated autoCompactWindow in {other}", "skipped {project}: autoCompactWindow 300000 is not gateway-owned", ctxwTSavedLine, ctxwTClaude500k, ctxwTCodexDefault, ctxwTGrokDefault, ctxwTRestart},
				state: "{\n  \"claude\": 500000\n}\n",
				caps:  map[string]any{ctxwTOtherLocal: float64(500000)},
			},
		},
		// Catches a personal numeric cap overwritten, or skipped without its value.
		"success: a personal numeric project cap is kept and named": {
			files:    map[string]string{ctxwTProjectLocal: personal},
			projects: []string{ctxwTProject},
			tokens:   []string{"--claude", "500000"},
			want: ctxwTExpect{
				log:   []string{"skipped {project}: autoCompactWindow 300000 is not gateway-owned", ctxwTSavedLine, ctxwTClaude500k, ctxwTCodexDefault, ctxwTGrokDefault, ctxwTRestart},
				state: "{\n  \"claude\": 500000\n}\n",
			},
		},
		// Catches a personal non-numeric cap overwritten, or its value echoed into the reason.
		"success: a personal non-numeric project cap is kept and named": {
			files:    map[string]string{ctxwTProjectLocal: `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"},"autoCompactWindow":"big"}`},
			projects: []string{ctxwTProject},
			tokens:   []string{"--claude", "500000"},
			want: ctxwTExpect{
				log:   []string{"skipped {project}: autoCompactWindow is not gateway-owned", ctxwTSavedLine, ctxwTClaude500k, ctxwTCodexDefault, ctxwTGrokDefault, ctxwTRestart},
				state: "{\n  \"claude\": 500000\n}\n",
			},
		},
		// Catches the previously saved cap treated as the user's instead of the gateway's.
		"success: the previously saved cap is replaced": {
			files: map[string]string{
				ctxwTStateFile:    `{"claude":400000}`,
				ctxwTProjectLocal: owned,
			},
			projects: []string{ctxwTProject},
			tokens:   []string{"--claude", "500000"},
			want: ctxwTExpect{
				log:   []string{"updated autoCompactWindow in {project}", ctxwTSavedLine, ctxwTClaude500k, ctxwTCodexDefault, ctxwTGrokDefault, ctxwTRestart},
				state: "{\n  \"claude\": 500000\n}\n",
				caps:  map[string]any{ctxwTProjectLocal: float64(500000)},
			},
		},
		// Catches full written as a number or as the string instead of removing the gateway's cap.
		"success: full removes the previously saved cap": {
			files: map[string]string{
				ctxwTStateFile:    `{"claude":400000}`,
				ctxwTProjectLocal: owned,
			},
			projects: []string{ctxwTProject},
			tokens:   []string{"--claude", "full"},
			want: ctxwTExpect{
				log:   []string{"updated autoCompactWindow in {project}", ctxwTSavedLine, ctxwTClaudeFull, ctxwTCodexDefault, ctxwTGrokDefault, ctxwTRestart},
				state: "{\n  \"claude\": \"full\"\n}\n",
				caps:  map[string]any{ctxwTProjectLocal: nil},
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := ctxwTNew(t)
			for rel, data := range tt.files {
				f.write(t, rel, data)
			}
			if len(tt.projects) != 0 {
				f.register(t, tt.projects...)
			}
			pinned := f.enumerate(t)
			res, ok := f.run(t, tt.tokens...)
			if !ok {
				return
			}
			f.verify(t, pinned, res, tt.want)
		})
	}
}
