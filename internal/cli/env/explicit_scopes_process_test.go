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

//go:build process && unix

package env_test

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestEnvExplicitScopes(t *testing.T) {
	tests := map[string]func(t *testing.T){
		"success: --write-project replaces legacy URL, retires 920000/950000, deletes socket, overwrites personal pin, keeps personal values and BOM": func(t *testing.T) {
			f := envCLITNewFixture(t)
			const hostsBody = "127.0.0.1 example.invalid\n"
			const bashrcBody = "export KEEP_SHELL=1\n"
			f.writeFile(t, f.hosts, hostsBody, 0o600)
			bashrc := filepath.Join(f.home, ".bashrc")
			f.writeFile(t, bashrc, bashrcBody, 0o600)
			f.writeFile(t, f.modeConfig, `{"mode":"compat"}`+"\n", 0o600)

			// Include UTF-8 BOM, legacy URL, numeric and string retired keys, personal max-context,
			// unrelated scalar preserving exponent spelling, personal socket, personal pin, personal hook,
			// and legacy shell hook.
			initial := "\xef\xbb\xbf" + `{
  "theme": "dark",
  "rawScalar": 1e5,
  "env": {
    "ANTHROPIC_BASE_URL": "http://127.0.0.1:18765",
    "CLAUDE_CODE_MAX_CONTEXT_TOKENS": 920000,
    "CLAUDE_CODE_AUTO_COMPACT_WINDOW": 950000,
    "PERSONAL_MAX_CTX": "500000",
    "ANTHROPIC_UNIX_SOCKET": "/tmp/custom-user.sock",
    "ANTHROPIC_DEFAULT_OPUS_MODEL": "my-personal-opus",
    "UNRELATED": "keep-me"
  },
  "hooks": {
    "Stop": [{"hooks": [{"type": "command", "command": "echo personal"}]}],
    "SessionStart": [{"hooks": [{"type": "command", "command": "node \"` + f.launcher + `\" readiness-gate"}]}],
    "UserPromptSubmit": [{"hooks": [{"type": "command", "command": "node \"` + f.launcher + `\" readiness-gate"}]}]
  }
}` + "\n"
			f.writeFile(t, f.localSettings, initial, 0o640)

			got := f.run(t, nil, map[string]bool{"--write-project": true})
			wantStdout := "written to " + f.localSettings + "\n" + envCLITRestartLine
			if diff := gocmp.Diff(envCLITOutcome{Code: 0, Stdout: wantStdout}, got); diff != "" {
				t.Fatalf("Run() (-want +got):\n%s", diff)
			}

			if _, err := os.Lstat(filepath.Dir(f.launcher)); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("legacy directory lstat = %v, want absent", err)
			}
			raw := f.readBytes(t, f.localSettings)
			if !bytes.HasPrefix(raw, []byte("\xef\xbb\xbf")) {
				t.Errorf("settings.local.json lost UTF-8 BOM")
			}
			if !bytes.Contains(raw, []byte(`"rawScalar": 1e5`)) {
				t.Errorf("settings.local.json reserialized rawScalar 1e5:\n%s", raw)
			}
			info, err := os.Lstat(f.localSettings)
			if err != nil || info.Mode().Perm() != 0o640 {
				t.Errorf("settings.local.json mode = %v, want 0640", info.Mode().Perm())
			}

			envMap := f.readEnvMap(t, f.localSettings)
			if envMap["ANTHROPIC_BASE_URL"] != "http://127.0.0.1:18764" {
				t.Errorf("ANTHROPIC_BASE_URL = %v, want default loopback URL", envMap["ANTHROPIC_BASE_URL"])
			}
			for _, removed := range []string{"CLAUDE_CODE_MAX_CONTEXT_TOKENS", "CLAUDE_CODE_AUTO_COMPACT_WINDOW", "ANTHROPIC_UNIX_SOCKET"} {
				if _, ok := envMap[removed]; ok {
					t.Errorf("%s was not deleted on explicit write", removed)
				}
			}
			if envMap["ANTHROPIC_DEFAULT_OPUS_MODEL"] != "claude-opus-5-5[1m]" {
				t.Errorf("personal opus pin was not overwritten: %v", envMap["ANTHROPIC_DEFAULT_OPUS_MODEL"])
			}
			if envMap["PERSONAL_MAX_CTX"] != "500000" || envMap["UNRELATED"] != "keep-me" {
				t.Errorf("personal env entries lost: %v", envMap)
			}

			// Verify project recorded, obsolete mode config retired, hosts/shell untouched.
			if diff := gocmp.Diff([]string{f.proj}, f.readProjects(t)); diff != "" {
				t.Errorf("wired-projects.json (-want +got):\n%s", diff)
			}
			if _, err := os.Lstat(f.modeConfig); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("wiring.json was not retired: %v", err)
			}
			if diff := gocmp.Diff(hostsBody, string(f.readBytes(t, f.hosts))); diff != "" {
				t.Errorf("hosts modified:\n%s", diff)
			}
			if diff := gocmp.Diff(bashrcBody, string(f.readBytes(t, bashrc))); diff != "" {
				t.Errorf(".bashrc modified:\n%s", diff)
			}
			doc := f.readJSON(t, f.localSettings)
			hooks, _ := doc["hooks"].(map[string]any)
			if _, ok := hooks["Stop"]; !ok {
				t.Errorf("personal Stop hook lost")
			}
			wantCommands := []any{map[string]any{
				"type": "command", "command": filepath.Join(f.gatewayHome, "bin", "model-gateway"),
				"args": []any{"readiness-gate"}, "timeout": float64(35),
			}}
			for event, wantGroup := range map[string]map[string]any{
				"SessionStart":     {"hooks": wantCommands, "matcher": "startup|resume"},
				"UserPromptSubmit": {"hooks": wantCommands},
			} {
				if diff := gocmp.Diff([]any{wantGroup}, hooks[event]); diff != "" {
					t.Errorf("%s readiness hooks (-want +got):\n%s", event, diff)
				}
			}
		},

		"success: --write-project removes string 920000/950000 and keeps personal 500000 and still logs written + restart on byte-identical repeat": func(t *testing.T) {
			f := envCLITNewFixture(t)
			f.writeFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764","CLAUDE_CODE_MAX_CONTEXT_TOKENS":"920000","CLAUDE_CODE_AUTO_COMPACT_WINDOW":"950000"}}`+"\n", 0o600)

			first := f.run(t, nil, map[string]bool{"--write-project": true})
			wantOut := "written to " + f.localSettings + "\n" + envCLITRestartLine
			if diff := gocmp.Diff(envCLITOutcome{Code: 0, Stdout: wantOut}, first); diff != "" {
				t.Fatalf("first Run() (-want +got):\n%s", diff)
			}
			envMap := f.readEnvMap(t, f.localSettings)
			if _, ok := envMap["CLAUDE_CODE_MAX_CONTEXT_TOKENS"]; ok {
				t.Errorf("string retired CLAUDE_CODE_MAX_CONTEXT_TOKENS not removed")
			}
			if _, ok := envMap["CLAUDE_CODE_AUTO_COMPACT_WINDOW"]; ok {
				t.Errorf("string retired CLAUDE_CODE_AUTO_COMPACT_WINDOW not removed")
			}

			// Byte-identical second write must still log written + restart line.
			beforeBytes := f.readBytes(t, f.localSettings)
			second := f.run(t, nil, map[string]bool{"--write-project": true})
			if diff := gocmp.Diff(envCLITOutcome{Code: 0, Stdout: wantOut}, second); diff != "" {
				t.Fatalf("second Run() (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(beforeBytes, f.readBytes(t, f.localSettings)); diff != "" {
				t.Errorf("second byte-identical write changed file bytes:\n%s", diff)
			}
		},

		"success: --write-project preserves personal CLAUDE_CODE_MAX_CONTEXT_TOKENS and CLAUDE_CODE_AUTO_COMPACT_WINDOW values": func(t *testing.T) {
			f := envCLITNewFixture(t)
			f.writeFile(t, f.localSettings, `{"env":{"CLAUDE_CODE_MAX_CONTEXT_TOKENS":"500000","CLAUDE_CODE_AUTO_COMPACT_WINDOW":600000}}`+"\n", 0o600)

			got := f.run(t, nil, map[string]bool{"--write-project": true})
			wantOut := "written to " + f.localSettings + "\n" + envCLITRestartLine
			if diff := gocmp.Diff(envCLITOutcome{Code: 0, Stdout: wantOut}, got); diff != "" {
				t.Fatalf("Run() (-want +got):\n%s", diff)
			}
			envMap := f.readEnvMap(t, f.localSettings)
			if envMap["CLAUDE_CODE_MAX_CONTEXT_TOKENS"] != "500000" {
				t.Errorf("personal CLAUDE_CODE_MAX_CONTEXT_TOKENS = %v, want 500000", envMap["CLAUDE_CODE_MAX_CONTEXT_TOKENS"])
			}
			if envMap["CLAUDE_CODE_AUTO_COMPACT_WINDOW"] != float64(600000) {
				t.Errorf("personal CLAUDE_CODE_AUTO_COMPACT_WINDOW = %v, want 600000", envMap["CLAUDE_CODE_AUTO_COMPACT_WINDOW"])
			}
		},

		"success: --write-project migrates shared legacy wiring to local and cleans owned shared keys": func(t *testing.T) {
			f := envCLITNewFixture(t)
			f.writeFile(t, f.sharedSettings, `{
  "env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com","SHARED_KEEP":"yes"},
  "hooks":{
    "SessionStart":[{"hooks":[{"type":"command","command":"node \"`+f.launcher+`\" readiness-gate"},{"type":"command","command":"echo shared"}]}],
    "UserPromptSubmit":[{"hooks":[{"type":"command","command":"node \"`+f.launcher+`\" readiness-gate"},{"type":"command","command":"echo shared"}]}]
  }
}`+"\n", 0o600)

			got := f.run(t, nil, map[string]bool{"--write-project": true})
			wantOut := "written to " + f.localSettings + "\n" + envCLITRestartLine
			if diff := gocmp.Diff(envCLITOutcome{Code: 0, Stdout: wantOut}, got); diff != "" {
				t.Fatalf("Run() (-want +got):\n%s", diff)
			}
			localEnv := f.readEnvMap(t, f.localSettings)
			if localEnv["ANTHROPIC_BASE_URL"] != "http://127.0.0.1:18764" {
				t.Errorf("local ANTHROPIC_BASE_URL = %v", localEnv["ANTHROPIC_BASE_URL"])
			}
			sharedEnv := f.readEnvMap(t, f.sharedSettings)
			if _, ok := sharedEnv["ANTHROPIC_BASE_URL"]; ok {
				t.Errorf("shared settings retained ANTHROPIC_BASE_URL after migration")
			}
			if sharedEnv["SHARED_KEEP"] != "yes" {
				t.Errorf("shared settings lost SHARED_KEEP: %v", sharedEnv)
			}
			sharedHooks, _ := f.readJSON(t, f.sharedSettings)["hooks"].(map[string]any)
			wantHooks := []any{map[string]any{"hooks": []any{map[string]any{"type": "command", "command": "echo shared"}}}}
			for _, event := range []string{"SessionStart", "UserPromptSubmit"} {
				if diff := gocmp.Diff(wantHooks, sharedHooks[event]); diff != "" {
					t.Errorf("shared %s hooks (-want +got):\n%s", event, diff)
				}
			}
		},

		"success: --remove deletes owned entries and owned socket, keeps personal pins and personal socket, deletes empty env without creating one": func(t *testing.T) {
			f := envCLITNewFixture(t)
			ownedSock := filepath.Join(f.gatewayHome, "gateway.sock")
			f.writeFile(t, f.localSettings, `{
  "theme": "dark",
  "env": {
    "ANTHROPIC_BASE_URL": "http://127.0.0.1:18764",
    "ANTHROPIC_UNIX_SOCKET": "`+ownedSock+`",
    "ANTHROPIC_DEFAULT_OPUS_MODEL": "my-personal-opus",
    "ANTHROPIC_DEFAULT_SONNET_MODEL": "claude-sonnet-5-5[1m]"
  }
}`+"\n", 0o600)
			f.writeFile(t, f.sharedSettings, `{
  "env": {
    "ANTHROPIC_BASE_URL": "http://127.0.0.1:18764",
    "ANTHROPIC_UNIX_SOCKET": "/tmp/personal-keep.sock"
  }
}`+"\n", 0o600)

			got := f.run(t, nil, map[string]bool{"--remove": true})
			wantOut := "model-gateway: preserved user pins in " + f.localSettings + ": ANTHROPIC_DEFAULT_OPUS_MODEL\n" +
				"removed from " + f.localSettings + "\n" +
				"removed from " + f.sharedSettings + "\n"
			if diff := gocmp.Diff(envCLITOutcome{Code: 0, Stdout: wantOut}, got); diff != "" {
				t.Fatalf("Run() (-want +got):\n%s", diff)
			}
			localEnv := f.readEnvMap(t, f.localSettings)
			if localEnv["ANTHROPIC_DEFAULT_OPUS_MODEL"] != "my-personal-opus" || len(localEnv) != 1 {
				t.Errorf("local env after removal = %v, want only personal opus pin", localEnv)
			}
			sharedEnv := f.readEnvMap(t, f.sharedSettings)
			if sharedEnv["ANTHROPIC_UNIX_SOCKET"] != "/tmp/personal-keep.sock" || len(sharedEnv) != 1 {
				t.Errorf("shared env after removal = %v, want only personal socket", sharedEnv)
			}

			// Second removal on a file with only owned entries deletes empty env object; third is a no-op with no removed line.
			f.writeFile(t, f.localSettings, `{"theme":"dark","env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n", 0o600)
			second := f.run(t, nil, map[string]bool{"--remove": true})
			if diff := gocmp.Diff(envCLITOutcome{Code: 0, Stdout: "removed from " + f.localSettings + "\n"}, second); diff != "" {
				t.Fatalf("second Run() (-want +got):\n%s", diff)
			}
			if _, hasEnv := f.readJSON(t, f.localSettings)["env"]; hasEnv {
				t.Errorf("empty env object was not deleted on removal")
			}
			third := f.run(t, nil, map[string]bool{"--remove": true})
			if diff := gocmp.Diff(envCLITOutcome{Code: 0}, third); diff != "" {
				t.Fatalf("no-op removal Run() (-want +got):\n%s", diff)
			}
		},

		"error: project direct target aliasing user settings is refused without changing user file": func(t *testing.T) {
			f := envCLITNewFixture(t)
			const userBody = `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764","USER_KEEP":"1"}}` + "\n"
			f.writeFile(t, f.userSettings, userBody, 0o600)
			f.mkdir(t, filepath.Dir(f.localSettings), 0o700)
			if err := os.Link(f.userSettings, f.localSettings); err != nil {
				t.Fatal(err)
			}

			got := f.run(t, nil, map[string]bool{"--write-project": true})
			if got.Code != 1 || got.Stdout != "" || !strings.Contains(got.Stderr, f.localSettings) {
				t.Errorf("Run() = %+v, want exit 1 naming %s", got, f.localSettings)
			}
			if diff := gocmp.Diff(userBody, string(f.readBytes(t, f.userSettings))); diff != "" {
				t.Errorf("user settings changed despite direct alias refusal:\n%s", diff)
			}
		},

		"success: secondary shared target aliasing user settings is skipped during --remove": func(t *testing.T) {
			f := envCLITNewFixture(t)
			const userBody = `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}` + "\n"
			f.writeFile(t, f.userSettings, userBody, 0o600)
			f.writeFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n", 0o600)
			if err := os.Link(f.userSettings, f.sharedSettings); err != nil {
				t.Fatal(err)
			}

			got := f.run(t, nil, map[string]bool{"--remove": true})
			if diff := gocmp.Diff(envCLITOutcome{Code: 0, Stdout: "removed from " + f.localSettings + "\n"}, got); diff != "" {
				t.Fatalf("Run() (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(userBody, string(f.readBytes(t, f.userSettings))); diff != "" {
				t.Errorf("user settings modified via shared alias:\n%s", diff)
			}
		},

		"success: hard-linked local and shared project files are cleaned independently on --remove": func(t *testing.T) {
			f := envCLITNewFixture(t)
			f.writeFile(t, f.localSettings, `{"theme":"dark","env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n", 0o600)
			if err := os.Link(f.localSettings, f.sharedSettings); err != nil {
				t.Fatal(err)
			}

			got := f.run(t, nil, map[string]bool{"--remove": true})
			wantOut := "removed from " + f.localSettings + "\nremoved from " + f.sharedSettings + "\n"
			if diff := gocmp.Diff(envCLITOutcome{Code: 0, Stdout: wantOut}, got); diff != "" {
				t.Fatalf("Run() (-want +got):\n%s", diff)
			}
			if _, hasEnv := f.readJSON(t, f.localSettings)["env"]; hasEnv {
				t.Errorf("local env still present")
			}
			if _, hasEnv := f.readJSON(t, f.sharedSettings)["env"]; hasEnv {
				t.Errorf("shared env still present")
			}
		},

		"success: regular project symlink target is resolved and replaced through the link": func(t *testing.T) {
			f := envCLITNewFixture(t)
			realTarget := filepath.Join(f.proj, "real-local.json")
			f.writeFile(t, realTarget, `{"theme":"dark"}`+"\n", 0o640)
			f.mkdir(t, filepath.Dir(f.localSettings), 0o700)
			if err := os.Symlink("../real-local.json", f.localSettings); err != nil {
				t.Fatal(err)
			}

			got := f.run(t, nil, map[string]bool{"--write-project": true})
			if got.Code != 0 {
				t.Fatalf("Run() = %+v, want exit 0", got)
			}
			linkInfo, err := os.Lstat(f.localSettings)
			if err != nil || linkInfo.Mode()&fs.ModeSymlink == 0 {
				t.Errorf("settings.local.json is no longer a symlink: %v", err)
			}
			targetInfo, err := os.Lstat(realTarget)
			if err != nil || targetInfo.Mode().Perm() != 0o640 {
				t.Errorf("real target mode = %v, want 0640", targetInfo.Mode().Perm())
			}
			if envMap := f.readEnvMap(t, realTarget); envMap["ANTHROPIC_BASE_URL"] != "http://127.0.0.1:18764" {
				t.Errorf("real target env missing default URL: %v", envMap)
			}
		},

		"success: --remove --write-user removes user wiring and leaves project wiring untouched": func(t *testing.T) {
			f := envCLITNewFixture(t)
			const localBody = `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}` + "\n"
			f.writeFile(t, f.localSettings, localBody, 0o600)
			f.writeFile(t, f.userSettings, `{"theme":"dark","env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n", 0o600)

			got := f.run(t, nil, map[string]bool{"--remove": true, "--write-user": true})
			if diff := gocmp.Diff(envCLITOutcome{Code: 0, Stdout: "removed from " + f.userSettings + "\n"}, got); diff != "" {
				t.Fatalf("Run() (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(localBody, string(f.readBytes(t, f.localSettings))); diff != "" {
				t.Errorf("project local modified during user removal:\n%s", diff)
			}
		},
	}

	for name, fn := range tests {
		t.Run(name, fn)
	}
}
