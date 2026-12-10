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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
)

func TestRelativeStateConsumersUseInjectedCwd(t *testing.T) {
	tests := map[string]struct {
		args       []string
		wantOutput string
		wantCode   int
		writeFile  string
		wantWrite  string
		allowError bool
		// doctorPins accepts a doctor that refuses the relative spelling, but any pin line it prints must be the
		// admitted directory's.
		doctorPins bool
	}{
		"success: doctor reads no pins outside the admitted directory":             {args: []string{"doctor"}, allowError: true, doctorPins: true},
		"success: pin reads admitted pins":                                         {args: []string{"pin"}, wantOutput: "opus: fixture-admitted-opus "},
		"success: pin writes only admitted pins":                                   {args: []string{"pin", "--sonnet", "fixture-new-sonnet"}, wantOutput: "saved Claude alias pins to {state}/pins.json", writeFile: "pins.json", wantWrite: "fixture-new-sonnet"},
		"success: context-window reads admitted windows":                           {args: []string{"context-window"}, wantOutput: "context window codex: 200000 cap [saved]"},
		"success: context-window writes only admitted windows":                     {args: []string{"context-window", "--codex", "270000"}, wantOutput: "saved context windows to {state}/context-window.json", writeFile: "context-window.json", wantWrite: "270000"},
		"success: catalog reads admitted catalog":                                  {args: []string{"catalog", "--json"}, wantOutput: `"fixture":"admitted"`},
		"error: login executes the admitted fixture and passes its absolute state": {args: []string{"login", "--device"}, wantOutput: "admitted\n{state}\n", wantCode: 37},
		"success: env preview reads admitted pins":                                 {args: []string{"env"}, wantOutput: `"fixture-admitted-opus"`},
		"success: env project write registers with admitted state":                 {args: []string{"env", "--write-project"}, wantOutput: "written to ", writeFile: "wired-projects.json"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newStateConsumerFixture(t)
			working := filepath.Join(f.base, "actual-cwd")
			admitted := filepath.Join(f.project, "state")
			for dir, label := range map[string]string{working: "cwd", filepath.Join(working, "state"): "decoy", admitted: "admitted"} {
				stateAdmissionWrite(t, filepath.Join(dir, "pins.json"), fmt.Sprintf(`{"opus":"fixture-%s-opus"}`, label), 0o600)
				window := `{"codex":230000}`
				if label == "admitted" {
					window = `{"codex":200000}`
				}
				stateAdmissionWrite(t, filepath.Join(dir, "context-window.json"), window, 0o600)
				stateAdmissionWrite(t, filepath.Join(dir, "catalog.json"), fmt.Sprintf(`{"updatedAt":"fixture","fixture":%q}`, label), 0o600)
				stateAdmissionWrite(t, filepath.Join(dir, "bin", "claude-code-proxy"), fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' %s \"$MODEL_GATEWAY_STATE_DIR\"\nexit 37\n", label), 0o700)
			}
			t.Chdir(working)
			before := stateAdmissionSnapshot(t, working)
			admittedBefore := stateAdmissionSnapshot(t, admitted)
			env := gatewaytest.NewEnv(f.home, nil, nil, map[string]string{"TMPDIR": f.base})
			p := f.process()
			reads := 0
			p.Lookup = func(key string) (string, bool) {
				if key == stateAdmissionKey {
					reads++
					return "state", true
				}
				v, ok := env[key]
				return v, ok
			}
			p.Environ = func() []string { return []string{"HOME=" + f.home, stateAdmissionKey + "=state"} }
			got := runStateConsumer(t.Context(), tc.args, strings.NewReader(""), p)
			want := strings.ReplaceAll(tc.wantOutput, "{state}", admitted)
			if (!tc.allowError && (got.status != tc.wantCode || got.stderr != "")) || !strings.Contains(got.stdout, want) {
				t.Errorf("command result = %+v; want output containing %q (exit %d unless diagnostic)", got, want, tc.wantCode)
			}
			if tc.doctorPins {
				for line := range strings.SplitSeq(got.stdout+"\n"+got.stderr, "\n") {
					if strings.HasPrefix(line, "Claude opus pin: ") && !strings.HasPrefix(line, "Claude opus pin: fixture-admitted-opus (") {
						t.Errorf("doctor reported a pin from outside the admitted directory: %q", line)
					}
				}
				for _, decoy := range []string{"fixture-cwd-opus", "fixture-decoy-opus"} {
					if strings.Contains(got.stdout+got.stderr, decoy) {
						t.Errorf("doctor output names %s from outside the admitted directory", decoy)
					}
				}
			}
			if reads != 1 {
				t.Errorf("raw override lookups = %d; want one", reads)
			}
			if diff := gocmp.Diff(before, stateAdmissionSnapshot(t, working)); diff != "" {
				t.Errorf("actual working tree changed (-before +after):\n%s", diff)
			}
			admittedAfter := stateAdmissionSnapshot(t, admitted)
			if tc.writeFile == "" {
				if diff := gocmp.Diff(admittedBefore, admittedAfter); diff != "" {
					t.Errorf("read changed admitted directory (-before +after):\n%s", diff)
				}
				return
			}
			wantWrite := tc.wantWrite
			if wantWrite == "" {
				wantWrite = f.project
				settings, err := os.ReadFile(filepath.Join(f.project, ".claude", "settings.local.json"))
				if err != nil || !strings.Contains(string(settings), `"fixture-admitted-opus"`) {
					t.Errorf("env settings do not use the admitted pin: %s; %v", settings, err)
				}
			}
			if data := admittedAfter[tc.writeFile].Data; !strings.Contains(data, wantWrite) {
				t.Errorf("admitted %s = %q; want %q", tc.writeFile, data, wantWrite)
			}
		})
	}
}
