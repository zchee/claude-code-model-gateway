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

package env_test

import (
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestEnvPublicationOrder(t *testing.T) {
	tests := map[string]func(t *testing.T){
		"success: pure absent --remove does not publish command launcher": func(t *testing.T) {
			f := envCLITNewFixture(t)
			got := f.run(t, nil, map[string]bool{"--remove": true})
			if diff := gocmp.Diff(envCLITOutcome{Code: 0}, got); diff != "" {
				t.Fatalf("Run() (-want +got):\n%s", diff)
			}
			if _, err := os.Lstat(f.launcher); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("absent --remove published launcher %s: %v", f.launcher, err)
			}
		},

		"success: local absent and distinct shared present on --remove publishes command launcher and cleans shared": func(t *testing.T) {
			f := envCLITNewFixture(t)
			f.writeFile(t, f.sharedSettings, `{"theme":"dark","env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n", 0o600)

			got := f.run(t, nil, map[string]bool{"--remove": true})
			wantOut := "removed from " + f.sharedSettings + "\n"
			if diff := gocmp.Diff(envCLITOutcome{Code: 0, Stdout: wantOut}, got); diff != "" {
				t.Fatalf("Run() (-want +got):\n%s", diff)
			}
			f.checkLauncherPublished(t)
			if envMap := f.readEnvMap(t, f.sharedSettings); envMap["ANTHROPIC_BASE_URL"] != nil {
				t.Errorf("shared settings still hold ANTHROPIC_BASE_URL: %v", envMap)
			}
		},

		"error: launcher publication failure aborts before registry, pin refresh, or settings edits": func(t *testing.T) {
			f := envCLITNewFixture(t)
			f.mkdir(t, f.gatewayHome, 0o700)
			if err := os.Chmod(f.gatewayHome, 0o500); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(f.gatewayHome, 0o700) })
			const initialLocal = `{"theme":"dark"}` + "\n"
			f.writeFile(t, f.localSettings, initialLocal, 0o600)

			got := f.run(t, nil, map[string]bool{"--write-project": true})
			if got.Code != 1 || got.Stdout != "" {
				t.Errorf("Run() = %+v, want exit 1 and empty stdout", got)
			}
			wantDiag := "model-gateway: cannot publish model-gateway command launcher at " + f.launcher
			if !strings.HasPrefix(got.Stderr, wantDiag) {
				t.Errorf("stderr = %q, want prefix %q", got.Stderr, wantDiag)
			}
			if _, err := os.Lstat(f.registry); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("registry created despite failed launcher publication: %v", err)
			}
			if _, err := os.Lstat(filepath.Join(f.gatewayHome, "detected-pins.json")); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("detected-pins.json created despite failed launcher publication: %v", err)
			}
			if diff := gocmp.Diff(initialLocal, string(f.readBytes(t, f.localSettings))); diff != "" {
				t.Errorf("settings.local.json modified despite failed launcher publication:\n%s", diff)
			}
		},

		"success: --write-project forces detection, follows catalog, logs stale opus before moved sonnet, syncs registered projects, and records newly wired project after readback": func(t *testing.T) {
			f := envCLITNewFixture(t)

			// Write a fake Claude CLI script so force=true detection runs even with a fresh detected-pins.json.
			fakeClaude := filepath.Join(f.root, "bin", "fake-claude")
			script := `#!/bin/sh
for arg in "$@"; do
  if [ "$arg" = "--version" ]; then
    echo "claude 2.1.0"
    exit 0
  fi
done
prev=""
for arg in "$@"; do
  if [ "$prev" = "--model" ]; then
    case "$arg" in
      opus) echo '{"type":"system","subtype":"init","model":"claude-opus-5-5"}' ;;
      sonnet) echo '{"type":"system","subtype":"init","model":"claude-sonnet-5-6"}' ;;
      fable) echo '{"type":"system","subtype":"init","model":"claude-fable-5-1"}' ;;
    esac
    exit 0
  fi
  prev="$arg"
done
exit 1
`
			f.writeFile(t, fakeClaude, script, 0o700)
			f.extraEnv["CODEX_GATEWAY_CLAUDE_BIN"] = fakeClaude

			// Fresh detection record within 24h TTL: force=true must still probe and move sonnet 5-5 -> 5-6.
			freshMS := time.Now().Add(-time.Minute).UnixMilli()
			detected := fmt.Sprintf(`{"cliVersion":"2.1.0","updatedAt":%d,"pins":{"opus":"claude-opus-5-5[1m]","sonnet":"claude-sonnet-5-5[1m]","fable":"claude-fable-5-1[1m]"},"detectedFor":{"opus":"2.1.0","sonnet":"2.1.0","fable":"2.1.0"}}`+"\n", freshMS)
			f.writeFile(t, filepath.Join(f.gatewayHome, "detected-pins.json"), detected, 0o600)

			// Override opus to 5-5 while native catalog has opus 5-6 -> opus is stale (unchanged).
			f.writeFile(t, filepath.Join(f.gatewayHome, "pins.json"), `{"opus":"claude-opus-5-5[1m]"}`+"\n", 0o600)
			f.writeFile(t, filepath.Join(f.gatewayHome, "anthropic-models.json"), `{"data":[{"id":"claude-opus-5-6","display_name":"Claude Opus 5.6"},{"id":"claude-sonnet-5-6","display_name":"Claude Sonnet 5.6"}],"updatedAt":1}`+"\n", 0o600)

			// Also register an existing wired project holding the old sonnet pin so SyncPins updates it.
			otherProj := filepath.Join(f.root, "other-proj")
			otherLocal := filepath.Join(otherProj, ".claude", "settings.local.json")
			f.writeFile(t, otherLocal, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764","ANTHROPIC_DEFAULT_SONNET_MODEL":"claude-sonnet-5-5[1m]"}}`+"\n", 0o600)
			f.writeFile(t, f.registry, `{"projects":["`+otherProj+`"]}`+"\n", 0o600)

			got := f.run(t, nil, map[string]bool{"--write-project": true})
			if got.Code != 0 || got.Stderr != "" {
				t.Fatalf("Run() = %+v, want exit 0 and empty stderr", got)
			}

			staleOpus := "opus pinned by override to claude-opus-5-5[1m]; catalog has claude-opus-5-6[1m]; pin --opus default follows the catalog\n"
			movedSonnet := "model-gateway: sonnet pin moved claude-sonnet-5-5[1m] -> claude-sonnet-5-6[1m]\n"
			syncedOther := "updated gateway pins in " + otherLocal + "\n"
			idxStale := strings.Index(got.Stdout, staleOpus)
			idxMoved := strings.Index(got.Stdout, movedSonnet)
			idxSynced := strings.Index(got.Stdout, syncedOther)
			idxWritten := strings.Index(got.Stdout, "written to "+f.localSettings+"\n")
			if idxStale < 0 || idxMoved < 0 || idxSynced < 0 || idxWritten < 0 || idxStale >= idxMoved || idxMoved >= idxSynced || idxSynced >= idxWritten {
				t.Errorf("unexpected stdout order (stale=%d, moved=%d, synced=%d, written=%d):\n%s", idxStale, idxMoved, idxSynced, idxWritten, got.Stdout)
			}
			if !strings.HasSuffix(got.Stdout, envCLITRestartLine) {
				t.Errorf("stdout missing restart line:\n%s", got.Stdout)
			}

			// New project is wired with the moved sonnet pin and registered after readback.
			if envMap := f.readEnvMap(t, f.localSettings); envMap["ANTHROPIC_DEFAULT_SONNET_MODEL"] != "claude-sonnet-5-6[1m]" {
				t.Errorf("new project sonnet pin = %v, want claude-sonnet-5-6[1m]", envMap["ANTHROPIC_DEFAULT_SONNET_MODEL"])
			}
			if otherEnv := f.readEnvMap(t, otherLocal); otherEnv["ANTHROPIC_DEFAULT_SONNET_MODEL"] != "claude-sonnet-5-6[1m]" {
				t.Errorf("registered project sonnet pin not synced = %v, want claude-sonnet-5-6[1m]", otherEnv["ANTHROPIC_DEFAULT_SONNET_MODEL"])
			}
			if diff := gocmp.Diff([]string{otherProj, f.proj}, f.readProjects(t)); diff != "" {
				t.Errorf("wired-projects.json (-want +got):\n%s", diff)
			}
		},

		"error: failed shared migration cleanup retains committed local copy and emits no written or restart line": func(t *testing.T) {
			f := envCLITNewFixture(t)
			roDir := filepath.Join(f.proj, "ro")
			sharedTarget := filepath.Join(roDir, "shared-target.json")
			const sharedBody = `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com","SHARED_KEEP":"1"}}` + "\n"
			f.writeFile(t, sharedTarget, sharedBody, 0o600)
			if err := os.Chmod(roDir, 0o500); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(roDir, 0o700) })

			f.mkdir(t, filepath.Dir(f.sharedSettings), 0o700)
			if err := os.Symlink("../ro/shared-target.json", f.sharedSettings); err != nil {
				t.Fatal(err)
			}

			got := f.run(t, nil, map[string]bool{"--write-project": true})
			if got.Code != 1 || got.Stderr == "" {
				t.Fatalf("Run() = %+v, want exit 1 with diagnostic on stderr", got)
			}
			if strings.Contains(got.Stdout, "written to ") || strings.Contains(got.Stdout, envCLITRestartLine) {
				t.Errorf("unexpected success output after failed shared cleanup:\n%s", got.Stdout)
			}
			// Preparatory migration local copy committed before shared cleanup failed and stays intact.
			localEnv := f.readEnvMap(t, f.localSettings)
			if localEnv["ANTHROPIC_BASE_URL"] != "http://127.0.0.1:18764" {
				t.Errorf("local migration copy lost or unexpected URL: %v", localEnv)
			}
			if diff := gocmp.Diff(sharedBody, string(f.readBytes(t, sharedTarget))); diff != "" {
				t.Errorf("shared target modified despite read-only dir:\n%s", diff)
			}
			// Newly wired project is NOT registered because direct EditEnv assignment failed.
			if _, err := os.Lstat(f.registry); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("registry unexpectedly created after failed EditEnv: %v", err)
			}
		},
	}

	for name, fn := range tests {
		t.Run(name, fn)
	}
}

func TestEnvWritePropagatesSavedClaudeWindow(t *testing.T) {
	tests := map[string]struct {
		window string
	}{
		"success: second --write-project applies saved Claude autoCompactWindow after registration": {
			window: `{"claude":500000,"codex":300000}` + "\n",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := envCLITNewFixture(t)
			f.writeFile(t, filepath.Join(f.gatewayHome, "context-window.json"), tt.window, 0o600)

			first := f.run(t, nil, map[string]bool{"--write-project": true})
			if first.Code != 0 || first.Stderr != "" {
				t.Fatalf("first Run() = %+v, want exit 0 and empty stderr", first)
			}
			if strings.Contains(first.Stdout, "updated autoCompactWindow in ") {
				t.Errorf("first --write-project unexpectedly updated autoCompactWindow:\n%s", first.Stdout)
			}
			var firstDoc map[string]any
			if err := json.Unmarshal(f.readBytes(t, f.localSettings), &firstDoc); err != nil {
				t.Fatal(err)
			}
			if _, ok := firstDoc["autoCompactWindow"]; ok {
				t.Errorf("first --write-project unexpectedly set autoCompactWindow: %v", firstDoc["autoCompactWindow"])
			}

			second := f.run(t, nil, map[string]bool{"--write-project": true})
			if second.Code != 0 || second.Stderr != "" {
				t.Fatalf("second Run() = %+v, want exit 0 and empty stderr", second)
			}
			wantUpdate := "updated autoCompactWindow in " + f.localSettings + "\n"
			idxUpdate := strings.Index(second.Stdout, wantUpdate)
			idxWritten := strings.Index(second.Stdout, "written to "+f.localSettings+"\n")
			if idxUpdate < 0 || idxWritten < 0 || idxUpdate >= idxWritten {
				t.Errorf("second --write-project stdout order (update=%d, written=%d):\n%s", idxUpdate, idxWritten, second.Stdout)
			}
			var secondDoc map[string]any
			if err := json.Unmarshal(f.readBytes(t, f.localSettings), &secondDoc); err != nil {
				t.Fatal(err)
			}
			if gotWindow, ok := secondDoc["autoCompactWindow"].(float64); !ok || gotWindow != 500000 {
				t.Errorf("second --write-project autoCompactWindow = %#v, want 500000", secondDoc["autoCompactWindow"])
			}

			third := f.run(t, nil, map[string]bool{"--write-project": true})
			if third.Code != 0 || third.Stderr != "" {
				t.Fatalf("third Run() = %+v, want exit 0 and empty stderr", third)
			}
			if strings.Contains(third.Stdout, "updated autoCompactWindow in ") {
				t.Errorf("third --write-project emitted redundant autoCompactWindow update:\n%s", third.Stdout)
			}
		})
	}
}
