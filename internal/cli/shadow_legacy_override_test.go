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

//go:build darwin || linux

package cli_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli"
)

func TestShadowReportRejectsLegacyBeforeEvidence(t *testing.T) {
	const (
		report    = "report"
		preflight = "preflight"
		migrate   = "migrate"
		pass      = "shadow report: PASS sessions=1 requests=3\n"
	)
	tests := map[string]struct {
		command, spelling string
		absentLegacy      bool
		observeOpen       bool
		wantCode          int
		wantOut, wantErr  string
	}{
		"error: migrate does not inspect reserved override":                    {command: migrate, spelling: "public", wantCode: 1, wantErr: "model-gateway: command unavailable in shadow mode.\n"},
		"success: independent report evaluates evidence":                       {command: report, wantOut: pass},
		"success: report opens the admitted state without looking it up again": {command: report, observeOpen: true, wantOut: pass},
		"success: report allows a separately chosen legacy descendant":         {command: report, spelling: "descendant", wantOut: pass},
	}
	aliases := map[string]struct {
		spelling string
		absent   bool
	}{
		"public legacy path":                     {spelling: "public"},
		"physical legacy path":                   {spelling: "physical"},
		"absent legacy leaf under linked config": {spelling: "physical", absent: true},
		"alias of legacy directory":              {spelling: "alias"},
		"parent component after alias":           {spelling: "alias-parent"},
	}
	for name, alias := range aliases {
		for _, command := range []string{report, preflight} {
			key := "error: " + command + " with " + name
			tc := tests[key]
			tc.command, tc.spelling, tc.absentLegacy = command, alias.spelling, alias.absent
			tc.wantCode, tc.wantErr = 1, shadowLegacyOverrideRefusal
			tests[key] = tc
		}
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newShadowPathHome(t)
			legacy := filepath.Join(f.physicalConfig, "model-gateway")
			if !tc.absentLegacy {
				shadowPathMkdir(t, legacy)
			}
			state := f.state
			switch tc.spelling {
			case "public":
				state = filepath.Join(f.publicConfig, "model-gateway")
			case "physical":
				state = legacy
			case "alias":
				state = filepath.Join(f.home, "alias")
				shadowPathLink(t, legacy, state)
			case "alias-parent":
				shadowPathMkdir(t, filepath.Join(f.physicalConfig, "child"))
				link := filepath.Join(f.home, "alias")
				shadowPathLink(t, filepath.Join(f.physicalConfig, "child"), link)
				// Joining these components would erase the filesystem traversal being tested.
				state = link + "/../model-gateway"
			case "descendant":
				state = filepath.Join(legacy, "separate")
			}
			var evidencePath string
			if tc.wantCode == 0 {
				logs := filepath.Join(state, "logs")
				if tc.observeOpen {
					// Only the injected descriptor contains PASS evidence; the default location stays absent.
					logs = filepath.Join(f.home, "callback-evidence")
				}
				shadowPathMkdir(t, logs)
				evidencePath = filepath.Join(logs, "soak.jsonl")
				data, err := os.ReadFile("testdata/shadow-report-pass.jsonl")
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(evidencePath, data, 0o600); err != nil {
					t.Fatal(err)
				}
			}

			p := f.process(state, nil)
			lookup := p.Lookup
			lookups, opens := 0, 0
			var opened *os.File
			p.Lookup = func(key string) (string, bool) {
				if key == shadowStateOverrideKey {
					lookups++
					if lookups > 1 {
						if tc.wantCode != 0 {
							return f.state, true
						}
						return legacy, true
					}
				}
				if tc.command == migrate && key != "MODEL_GATEWAY_SHADOW" {
					t.Fatalf("shadow migrate read %s before refusing", key)
				}
				// These values are needed only to assemble preflight resources, never for admission.
				switch key {
				case "CODEX_GATEWAY_PORT", "CODEX_GATEWAY_WORKER_PORT", "CODEX_GATEWAY_PROXY_PORT":
					t.Fatalf("looked up preflight resource %s before admission", key)
				}
				return lookup(key)
			}
			// Environ is read on the preflight resource assembly path, not on admission.
			p.Environ = func() []string {
				t.Fatal("assembled shadow resources despite refusal or read-only report")
				return nil
			}
			// Fail at the evidence-open boundary itself: a caller that opens evidence and then
			// emits the reserved-path error must not pass. The positive control uses the same seam.
			if tc.wantCode != 0 || tc.observeOpen {
				p.OpenShadowEvidence = func(dir string) (*os.File, int64, error) {
					opens++
					if !tc.observeOpen || dir != state {
						t.Fatalf("opened shadow evidence at unadmitted state %q", dir)
					}
					file, err := os.Open(evidencePath)
					if err != nil {
						t.Fatal(err)
					}
					opened = file
					t.Cleanup(func() { _ = file.Close() })
					info, err := file.Stat()
					if err != nil {
						t.Fatal(err)
					}
					return file, info.Size(), nil
				}
			}
			argv := []string{"model-gateway", "shadow", tc.command}
			if tc.command == migrate {
				argv = []string{"model-gateway", "migrate", "--start"}
			}
			before := cliShadowTree(t, filepath.Dir(f.home))
			var stdout, stderr bytes.Buffer
			if code := cli.RunProcessContext(t.Context(), argv, nil, &stdout, &stderr, p); code != tc.wantCode {
				t.Errorf("exit = %d, want %d", code, tc.wantCode)
			}
			if diff := gocmp.Diff(tc.wantOut, stdout.String()); diff != "" {
				t.Errorf("stdout (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tc.wantErr, stderr.String()); diff != "" {
				t.Errorf("stderr (-want +got):\n%s", diff)
			}
			wantLookups, wantOpens := 1, 0
			if tc.command == migrate {
				wantLookups = 0
			}
			if tc.observeOpen {
				wantOpens = 1
			}
			if lookups != wantLookups || opens != wantOpens {
				t.Errorf("state lookups = %d, evidence opens = %d; want %d and %d", lookups, opens, wantLookups, wantOpens)
			}
			if opened != nil {
				if _, err := opened.Stat(); !errors.Is(err, os.ErrClosed) {
					t.Errorf("report did not close injected evidence: Stat error = %v", err)
				}
			}
			if diff := gocmp.Diff(before, cliShadowTree(t, filepath.Dir(f.home))); diff != "" {
				t.Errorf("tree changed (-before +after):\n%s", diff)
			}
		})
	}
}
