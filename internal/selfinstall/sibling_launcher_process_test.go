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

package selfinstall

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestCompatibilityLaunchersExecuteGoSibling(t *testing.T) {
	stdin := []byte("input\x00bytes\n")
	tests := map[string]struct {
		args, wantArgs []string
		updater        bool
		signal         bool
		missingStatus  int
	}{
		"success: command forwards argv and stdin to the Go sibling":       {args: []string{"readiness-gate", "with space", "", "'"}, wantArgs: []string{"readiness-gate", "with space", "", "'"}},
		"success: updater forwards fixed argv and stdin to the Go sibling": {args: []string{"ignored"}, wantArgs: []string{"setup", "--preserve-wiring"}, updater: true},
		"success: command forwards a signal to the Go sibling":             {signal: true},
		"success: updater forwards a signal to the Go sibling":             {signal: true, updater: true},
		"error: missing Go sibling exits 2 for readiness":                  {args: []string{"readiness-gate"}, missingStatus: 2},
		"error: missing Go sibling exits 1 for other commands":             {args: []string{"status"}, missingStatus: 1},
		"error: missing Go sibling exits 1 for update":                     {args: []string{"readiness-gate"}, missingStatus: 1, updater: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			sb := slTPrepare(t, true)
			config := filepath.Join(sb.home, ".claude")
			physical := filepath.Join(filepath.Dir(sb.home), "linked-config")
			if err := os.Rename(config, physical); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("../linked-config", config); err != nil {
				t.Fatal(err)
			}
			decoy := filepath.Join(config, "model-gateway", "bin", "model-gateway")
			decoyLog := filepath.Join(sb.cwd, "legacy-invoked")
			const trap = "#!/bin/sh\nprintf 'wrong binary\\n' > legacy-invoked\nexit 97\n"
			sinsTWrite(t, decoy, []byte(trap), 0o700)
			sb.state = filepath.Join(filepath.Dir(sb.home), "override-state")
			sinsTWrite(t, filepath.Join(sb.state, "bin", "model-gateway"), []byte(trap), 0o700)
			script := sb.launcher
			if tt.updater {
				script = sb.updater
			}
			var got, want slTOutcome
			switch {
			case tt.missingStatus != 0:
				if err := os.Remove(sb.stable); err != nil {
					t.Fatal(err)
				}
				got = slTRunRecord(t, sb, script, tt.args, nil, nil)
				want = slTOutcome{Status: tt.missingStatus, Stderr: slTMissingBinaryStderr}
			case tt.signal:
				// The fixture reports ready only after its signal handlers are registered.
				got = slTRunSignal(t, sb, script, syscall.SIGTERM, "SIGTERM", true)
				want = slTOutcome{Status: slTForwardExitStatus, Log: "caught:SIGTERM\n"}
			default:
				got = slTRunRecord(t, sb, script, tt.args, stdin, map[string]string{"SL_EXIT": "42"})
				want = slTOutcome{Status: 42, Record: &slTRecord{Argv: tt.wantArgs, StdinBytes: stdin}}
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("launcher result (-want +got):\n%s", diff)
			}
			if _, err := os.Lstat(decoyLog); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("legacy or state-override binary was reached: %v", err)
			}
		})
	}
}
