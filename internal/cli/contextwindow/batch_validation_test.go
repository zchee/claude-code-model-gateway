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

//go:build unix

package contextwindow_test

import (
	"maps"
	"os"
	"path/filepath"
	"testing"
)

// TestWindowBatchValidation checks that every pair is validated before anything is written. A rejected batch
// exits 2 with "model-gateway: " and the message on standard error, prints nothing else, changes no file and does
// not look up the working directory, even when an earlier pair was valid. An accepted batch writes only explicitly
// saved values, never a value resolved from the environment or a default, then prints the saved path, the report
// resolved again after the save, and the restart notice.
func TestWindowBatchValidation(t *testing.T) {
	invalid := func(diagnostics string) ctxwTExpect { return ctxwTExpect{status: 2, diagnostics: diagnostics} }
	tests := map[string]struct {
		env   map[string]string
		files map[string]string
		// onSaved changes the environment right after the saved line is written.
		onSaved map[string]string
		tokens  []string
		want    ctxwTExpect
		// modes checks that a state file and directory the run created have the modes the process creates for
		// 0666 files and 0777 directories.
		modes bool
	}{
		// Catches an unknown backend accepted or reported with a value error.
		"error: unknown option": {
			tokens: []string{"--sonnet", "200000"},
			want:   invalid(ctxwTUsage),
		},
		// Catches an option accepted without its leading dashes.
		"error: option without leading dashes": {
			tokens: []string{"codex", "200000"},
			want:   invalid(ctxwTUsage),
		},
		// Catches a Claude compact-at accepted, or rejected as an unknown option.
		"error: Claude compact-at is unsupported": {
			tokens: []string{"--claude-compact-at", "300000"},
			want:   invalid("model-gateway: unsupported compactAt.claude: direct compaction maxima are supported for Codex and Grok only; use --claude <tokens|full> for the native window\n"),
		},
		// Catches the Claude minimum applied to Codex.
		"error: Codex window one below its minimum": {
			tokens: []string{"--codex", "184999"},
			want:   invalid("model-gateway: invalid codex context window \"184999\": use full or a whole number of tokens from 185000 to 1000000\n"),
		},
		// Catches the gateway minimum applied to Claude.
		"error: Claude window one below its minimum": {
			tokens: []string{"--claude", "99999"},
			want:   invalid("model-gateway: invalid claude context window \"99999\": use full or a whole number of tokens from 100000 to 1000000\n"),
		},
		// Catches a window above the client limit accepted.
		"error: Grok window one above the client limit": {
			tokens: []string{"--grok", "1000001"},
			want:   invalid("model-gateway: invalid grok context window \"1000001\": use full or a whole number of tokens from 185000 to 1000000\n"),
		},
		// Catches cap accepted as a window value.
		"error: cap is not a window value": {
			tokens: []string{"--codex", "cap"},
			want:   invalid("model-gateway: invalid codex context window \"cap\": use full or a whole number of tokens from 185000 to 1000000\n"),
		},
		// Catches full accepted as a compact-at value.
		"error: full is not a compact-at value": {
			tokens: []string{"--codex-compact-at", "full"},
			want:   invalid("model-gateway: invalid codex compact-at \"full\": use cap or a positive whole token count\n"),
		},
		// Catches a compact-at bound above the largest integer a JavaScript number holds exactly.
		"error: compact-at one above the largest safe integer": {
			tokens: []string{"--grok-compact-at", "9007199254740992"},
			want:   invalid("model-gateway: invalid grok compact-at \"9007199254740992\": use cap or a positive whole token count\n"),
		},
		// Catches a zero compact-at accepted as a removal.
		"error: zero compact-at": {
			tokens: []string{"--codex-compact-at", "0"},
			want:   invalid("model-gateway: invalid codex compact-at \"0\": use cap or a positive whole token count\n"),
		},
		// Catches a missing window operand reported as an empty string or skipped.
		"error: a missing window operand prints undefined": {
			tokens: []string{"--grok"},
			want:   invalid("model-gateway: invalid grok context window \"undefined\": use full or a whole number of tokens from 185000 to 1000000\n"),
		},
		// Catches a missing compact-at operand reported as an empty string or taken as cap.
		"error: a missing compact-at operand prints undefined": {
			tokens: []string{"--codex-compact-at"},
			want:   invalid("model-gateway: invalid codex compact-at \"undefined\": use cap or a positive whole token count\n"),
		},
		// Catches an empty operand reported as a missing one.
		"error: an empty operand is reported as itself": {
			tokens: []string{"--codex", ""},
			want:   invalid("model-gateway: invalid codex context window \"\": use full or a whole number of tokens from 185000 to 1000000\n"),
		},
		// Catches a valid pair saved before a later pair is validated.
		"error: a valid pair before an invalid one writes nothing": {
			files:  map[string]string{ctxwTStateFile: `{"grok":300000}`},
			tokens: []string{"--codex", "200000", "--grok", "bogus"},
			want:   invalid("model-gateway: invalid grok context window \"bogus\": use full or a whole number of tokens from 185000 to 1000000\n"),
		},
		// Catches the largest safe compact-at refused, a shortened compaction note, and a state file or directory
		// created with a fixed private mode instead of 0666 and 0777 filtered by the process's creation mask.
		"success: the largest safe compact-at is saved": {
			tokens: []string{"--codex-compact-at", "9007199254740991"},
			want: ctxwTExpect{
				log: []string{
					ctxwTSavedLine,
					ctxwTClaudeDefault,
					"context window codex: 272000 cap [default]; requested compact-at 9007199254740991; backend window 920000; effective maximum 272000 (compact-at); compacts past 272000; OpenAI bills input above 272k tokens at 2x; the crossing turn and compaction request can still exceed 272k and pay double",
					ctxwTGrokDefault,
					ctxwTRestart,
				},
				state: "{\n  \"compactAt\": {\n    \"codex\": 9007199254740991\n  }\n}\n",
			},
			modes: true,
		},
		// Catches every pair validated but only the last applied, and a valid Grok compact-at refused.
		"success: two different options in one batch are both saved": {
			tokens: []string{"--codex", "200000", "--grok-compact-at", "300000"},
			want: ctxwTExpect{
				log: []string{
					ctxwTSavedLine,
					ctxwTClaudeDefault,
					ctxwTCodex200k,
					"context window grok: full (each model's backend window, compacting 40000 below it) [default]; requested compact-at 300000; backend window 500000 (grok-4.7); effective maximum 300000 (compact-at); compacts past 300000",
					ctxwTRestart,
				},
				state: "{\n  \"codex\": 200000,\n  \"compactAt\": {\n    \"grok\": 300000\n  }\n}\n",
			},
		},
		// Catches the Codex minimum refused.
		"success: Codex window at its minimum": {
			tokens: []string{"--codex", "185000"},
			want: ctxwTExpect{
				log: []string{
					ctxwTSavedLine,
					ctxwTClaudeDefault,
					"context window codex: 185000 cap [saved]; compacts past 100000; OpenAI bills input above 272k tokens at 2x; the crossing turn and compaction request can still exceed 272k and pay double",
					ctxwTGrokDefault,
					ctxwTRestart,
				},
				state: "{\n  \"codex\": 185000\n}\n",
			},
		},
		// Catches the client limit refused, and defaults saved beside the requested value.
		"success: Grok window at the client limit": {
			tokens: []string{"--grok", "1000000"},
			want: ctxwTExpect{
				log: []string{
					ctxwTSavedLine,
					ctxwTClaudeDefault,
					ctxwTCodexDefault,
					"context window grok: 1000000 cap [saved]; compacts past 915000",
					ctxwTRestart,
				},
				state: "{\n  \"grok\": 1000000\n}\n",
			},
		},
		// Catches the environment's Codex window written as if it had been saved.
		"success: an environment Codex window is not saved": {
			env:    map[string]string{"CODEX_GATEWAY_CONTEXT_WINDOW": "300000"},
			tokens: []string{"--grok", "full"},
			want: ctxwTExpect{
				log: []string{
					ctxwTSavedLine,
					ctxwTClaudeDefault,
					"context window codex: 300000 cap [CODEX_GATEWAY_CONTEXT_WINDOW]; compacts past 215000; OpenAI bills input above 272k tokens at 2x; requests past 272k pay double",
					ctxwTGrokFull,
					ctxwTRestart,
				},
				state: "{\n  \"grok\": \"full\"\n}\n",
			},
		},
		// Catches a report built from the windows resolved before the save instead of resolved again through the
		// call's environment afterwards.
		"success: the report after saving resolves the environment again": {
			env:     map[string]string{"CODEX_GATEWAY_CONTEXT_WINDOW": "300000"},
			onSaved: map[string]string{"CODEX_GATEWAY_CONTEXT_WINDOW": "250000"},
			tokens:  []string{"--grok", "full"},
			want: ctxwTExpect{
				log: []string{
					ctxwTSavedLine,
					ctxwTClaudeDefault,
					"context window codex: 250000 cap [CODEX_GATEWAY_CONTEXT_WINDOW]; compacts past 165000; OpenAI bills input above 272k tokens at 2x; the crossing turn and compaction request can still exceed 272k and pay double",
					ctxwTGrokFull,
					ctxwTRestart,
				},
				state: "{\n  \"grok\": \"full\"\n}\n",
			},
		},
		// Catches full saved as a number or as a removal.
		"success: full is saved as a string": {
			files:  map[string]string{ctxwTStateFile: `{"codex":200000}`},
			tokens: []string{"--codex", "full"},
			want: ctxwTExpect{
				log:   []string{ctxwTSavedLine, ctxwTClaudeDefault, ctxwTCodexFull, ctxwTGrokDefault, ctxwTRestart},
				state: "{\n  \"codex\": \"full\"\n}\n",
			},
		},
		// Catches cap that removes every compact-at, or none.
		"success: cap removes one compact-at and keeps the other": {
			files:  map[string]string{ctxwTStateFile: `{"codex":200000,"compactAt":{"codex":242000,"grok":300000}}`},
			tokens: []string{"--codex-compact-at", "cap"},
			want: ctxwTExpect{
				log: []string{
					ctxwTSavedLine,
					ctxwTClaudeDefault,
					ctxwTCodex200k,
					"context window grok: full (each model's backend window, compacting 40000 below it) [default]; requested compact-at 300000; backend window 500000 (grok-4.7); effective maximum 300000 (compact-at); compacts past 300000",
					ctxwTRestart,
				},
				state: "{\n  \"codex\": 200000,\n  \"compactAt\": {\n    \"grok\": 300000\n  }\n}\n",
			},
		},
		// Catches an empty compactAt object left behind.
		"success: removing the last compact-at drops the object": {
			files:  map[string]string{ctxwTStateFile: `{"codex":200000,"compactAt":{"codex":242000}}`},
			tokens: []string{"--codex-compact-at", "cap"},
			want: ctxwTExpect{
				log:   []string{ctxwTSavedLine, ctxwTClaudeDefault, ctxwTCodex200k, ctxwTGrokDefault, ctxwTRestart},
				state: "{\n  \"codex\": 200000\n}\n",
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := ctxwTNew(t)
			maps.Copy(f.env, tt.env)
			for rel, data := range tt.files {
				f.write(t, rel, data)
			}
			f.onSaved = tt.onSaved
			pinned := f.enumerate(t)
			res, ok := f.run(t, tt.tokens...)
			if !ok {
				return
			}
			after, _ := f.verify(t, pinned, res, tt.want)
			if tt.want.status == 2 && f.cwdCalls != 0 {
				t.Errorf("Run looked up the working directory %d times before refusing the arguments, want none", f.cwdCalls)
			}
			if tt.modes {
				ctxwTCheckModes(t, after)
			}
		})
	}
}

// ctxwTCheckModes compares the state file and directory the run created with a file created with mode 0666 and a
// directory created with mode 0777 in a separate temporary directory, so the expectation carries the same creation
// mask without the test reading or changing it.
func ctxwTCheckModes(t *testing.T, after map[string]ctxwTNode) {
	t.Helper()
	probe := t.TempDir()
	file, err := os.OpenFile(filepath.Join(probe, "file"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o666)
	if err != nil {
		t.Fatalf("create mode probe file: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close mode probe file: %v", err)
	}
	if err := os.Mkdir(filepath.Join(probe, "dir"), 0o777); err != nil {
		t.Fatalf("create mode probe directory: %v", err)
	}
	for _, c := range []struct{ probe, rel string }{{"file", ctxwTStateFile}, {"dir", ctxwTStateDir}} {
		want, err := os.Lstat(filepath.Join(probe, c.probe))
		if err != nil {
			t.Fatalf("stat mode probe %s: %v", c.probe, err)
		}
		if got := after[c.rel].Perm & 0o777; got != uint32(want.Mode().Perm()) {
			t.Errorf("%s permissions = %#o, want %#o", c.rel, got, want.Mode().Perm())
		}
	}
}
