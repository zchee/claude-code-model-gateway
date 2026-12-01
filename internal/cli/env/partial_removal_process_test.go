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
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestEnvPartialRemoval(t *testing.T) {
	tests := map[string]struct {
		sharedMalformed bool
	}{
		"error: failing shared parse after local removal emits local receipt and preserved keys before single diagnostic without rollback, mode retirement, or reconcile": {
			sharedMalformed: true,
		},
		"error: non-regular shared entry after local removal emits local receipt and preserved keys before single diagnostic without rollback, mode retirement, or reconcile": {
			sharedMalformed: false,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := envCLITNewFixture(t)
			f.writeFile(t, f.localSettings, `{
  "theme": "dark",
  "env": {
    "ANTHROPIC_BASE_URL": "http://127.0.0.1:18764",
    "ANTHROPIC_DEFAULT_OPUS_MODEL": "my-personal-opus",
    "ANTHROPIC_DEFAULT_SONNET_MODEL": "my-personal-sonnet"
  }
}`+"\n", 0o600)

			if tt.sharedMalformed {
				f.writeFile(t, f.sharedSettings, `{"env":`, 0o600)
			} else {
				f.mkdir(t, f.sharedSettings, 0o700)
			}

			const modeBody = `{"mode":"default"}` + "\n"
			f.writeFile(t, f.modeConfig, modeBody, 0o600)

			otherProj := filepath.Join(f.root, "other")
			otherLocal := filepath.Join(otherProj, ".claude", "settings.local.json")
			const otherBody = `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18765"}}` + "\n"
			f.writeFile(t, otherLocal, otherBody, 0o600)
			f.writeFile(t, f.registry, `{"projects":["`+otherProj+`","`+f.proj+`"]}`+"\n", 0o600)

			// Run with --json so Log (local receipts) and Error (diagnostic) share stderr in exact emission order.
			got := f.run(t, []string{"--json"}, map[string]bool{"--remove": true})
			if got.Code != 1 || got.Stdout != "" {
				t.Fatalf("Run() = %+v, want exit 1 and empty stdout", got)
			}

			wantPreserved := "model-gateway: preserved user pins in " + f.localSettings + ": ANTHROPIC_DEFAULT_OPUS_MODEL, ANTHROPIC_DEFAULT_SONNET_MODEL\n"
			wantRemoved := "removed from " + f.localSettings + "\n"
			idxPreserved := strings.Index(got.Stderr, wantPreserved)
			idxRemoved := strings.Index(got.Stderr, wantRemoved)
			idxErr := strings.Index(got.Stderr, f.sharedSettings)
			if idxPreserved < 0 || idxRemoved < 0 || idxErr < 0 || idxPreserved >= idxRemoved || idxRemoved >= idxErr {
				t.Errorf("unexpected stderr order (preserved=%d, removed=%d, err=%d):\n%s", idxPreserved, idxRemoved, idxErr, got.Stderr)
			}
			// Only one error diagnostic after the local receipt lines.
			afterRemoved := strings.TrimPrefix(got.Stderr[idxRemoved:], wantRemoved)
			if strings.Count(afterRemoved, "\n") != 1 || !strings.HasPrefix(afterRemoved, "model-gateway: ") {
				t.Errorf("expected single model-gateway diagnostic after local receipt, got %q", afterRemoved)
			}

			// Local removal stays committed (no false rollback).
			localEnv := f.readEnvMap(t, f.localSettings)
			if _, ok := localEnv["ANTHROPIC_BASE_URL"]; ok {
				t.Errorf("local ANTHROPIC_BASE_URL was rolled back: %v", localEnv)
			}
			if localEnv["ANTHROPIC_DEFAULT_OPUS_MODEL"] != "my-personal-opus" || localEnv["ANTHROPIC_DEFAULT_SONNET_MODEL"] != "my-personal-sonnet" {
				t.Errorf("local personal pins lost: %v", localEnv)
			}
			// Mode config is not retired and unrelated project is untouched.
			if diff := gocmp.Diff(modeBody, string(f.readBytes(t, f.modeConfig))); diff != "" {
				t.Errorf("wiring.json was retired despite partial removal failure:\n%s", diff)
			}
			if diff := gocmp.Diff(otherBody, string(f.readBytes(t, otherLocal))); diff != "" {
				t.Errorf("other project modified during partial removal:\n%s", diff)
			}
		})
	}
}
