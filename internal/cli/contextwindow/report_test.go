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
	"testing"
)

// TestContextWindowReport runs the command with no arguments. It prints "context window " before each report line,
// Claude then Codex then Grok, one line feed after each, on the log stream; it writes nothing and nothing reaches
// standard output or standard error. The Claude line shows the effective native window: the saved window lowered
// by the first positive whole session setting from CLAUDE_CODE_AUTO_COMPACT_WINDOW, then project-local,
// project-shared and user settings, named only when it strictly lowers the window.
func TestContextWindowReport(t *testing.T) {
	tests := map[string]struct {
		env    map[string]string
		files  map[string]string
		cwdErr bool
		want   []string
	}{
		// Catches a report that changes the order, drops the prefix or the Codex billing note, or invents a cap note
		// with no session setting.
		"success: no settings and no overrides print the three default lines": {
			want: []string{
				ctxwTClaudeDefault,
				ctxwTCodexDefault,
				ctxwTGrokDefault,
			},
		},
		// Catches a report of the requested Claude window instead of the effective one, and a dropped source.
		"success: saved windows with a lower project-local session setting": {
			files: map[string]string{
				ctxwTStateFile:     `{"claude":500000,"codex":"full","grok":200000}`,
				ctxwTLocalSettings: `{"autoCompactWindow":400000}`,
			},
			want: []string{
				"context window claude: 500000 (autoCompactWindow in project-wired settings) [saved]; autoCompactWindow 400000 from settings project-local caps this session; native window 400000; exact compaction trigger unverified (native engine headroom applies)",
				"context window codex: full (each model's backend window, compacting 40000 below it) [saved]; OpenAI bills input above 272k tokens at 2x; requests past 272k pay double",
				"context window grok: 200000 cap [saved]; compacts past 115000",
			},
		},
		// Catches settings read before the environment, or the environment read from the process instead of the call.
		"success: the environment setting wins over every settings file": {
			env: map[string]string{"CLAUDE_CODE_AUTO_COMPACT_WINDOW": "300000"},
			files: map[string]string{
				ctxwTLocalSettings:  `{"autoCompactWindow":400000}`,
				ctxwTSharedSettings: `{"autoCompactWindow":500000}`,
				ctxwTUserSettings:   `{"autoCompactWindow":600000}`,
			},
			want: []string{
				"context window claude: full (1M through the [1m] alias pins) [default]; autoCompactWindow 300000 from CLAUDE_CODE_AUTO_COMPACT_WINDOW caps this session; native window 300000; exact compaction trigger unverified (native engine headroom applies)",
				ctxwTCodexDefault,
				ctxwTGrokDefault,
			},
		},
		// With the row above, catches the environment read from the process: no process environment can hold both
		// values.
		"success: a different environment setting also wins over every settings file": {
			env: map[string]string{"CLAUDE_CODE_AUTO_COMPACT_WINDOW": "350000"},
			files: map[string]string{
				ctxwTLocalSettings:  `{"autoCompactWindow":400000}`,
				ctxwTSharedSettings: `{"autoCompactWindow":500000}`,
				ctxwTUserSettings:   `{"autoCompactWindow":600000}`,
			},
			want: []string{
				"context window claude: full (1M through the [1m] alias pins) [default]; autoCompactWindow 350000 from CLAUDE_CODE_AUTO_COMPACT_WINDOW caps this session; native window 350000; exact compaction trigger unverified (native engine headroom applies)",
				ctxwTCodexDefault,
				ctxwTGrokDefault,
			},
		},
		// Catches an environment integer outside the 64-bit range skipped, or narrowed before the comparison so that
		// it wraps into a cap: the first positive integer is selected and does not lower the window.
		"success: an environment integer above the 64-bit range is the first candidate": {
			env: map[string]string{"CLAUDE_CODE_AUTO_COMPACT_WINDOW": "1e19"},
			files: map[string]string{
				ctxwTLocalSettings: `{"autoCompactWindow":400000}`,
			},
			want: []string{
				ctxwTClaudeDefault,
				ctxwTCodexDefault,
				ctxwTGrokDefault,
			},
		},
		// Catches the safe-integer ceiling of compact-at applied to session settings: the first positive integer is
		// selected and does not lower the window.
		"success: a settings integer above the safe integers is the first candidate": {
			files: map[string]string{
				ctxwTLocalSettings:  `{"autoCompactWindow":9007199254740992}`,
				ctxwTSharedSettings: `{"autoCompactWindow":400000}`,
			},
			want: []string{
				ctxwTClaudeDefault,
				ctxwTCodexDefault,
				ctxwTGrokDefault,
			},
		},
		// Catches a settings file with a repeated member rejected, or read for its first value: JSON.parse keeps the
		// last.
		"success: a repeated settings member counts with its last value": {
			files: map[string]string{
				ctxwTLocalSettings: `{"autoCompactWindow":300000,"autoCompactWindow":400000}`,
			},
			want: []string{
				"context window claude: full (1M through the [1m] alias pins) [default]; autoCompactWindow 400000 from settings project-local caps this session; native window 400000; exact compaction trigger unverified (native engine headroom applies)",
				ctxwTCodexDefault,
				ctxwTGrokDefault,
			},
		},
		// Catches a failed working-directory lookup that drops the user settings too, fails the report, or falls back
		// to the process's own directory.
		"success: without a working directory only the user settings are consulted": {
			files: map[string]string{
				ctxwTLocalSettings: `{"autoCompactWindow":400000}`,
				ctxwTUserSettings:  `{"autoCompactWindow":600000}`,
			},
			cwdErr: true,
			want: []string{
				"context window claude: full (1M through the [1m] alias pins) [default]; autoCompactWindow 600000 from settings user caps this session; native window 600000; exact compaction trigger unverified (native engine headroom applies)",
				ctxwTCodexDefault,
				ctxwTGrokDefault,
			},
		},
		// Catches project-shared or user settings consulted before project-local settings.
		"success: project-local settings win over shared and user settings": {
			files: map[string]string{
				ctxwTLocalSettings:  `{"autoCompactWindow":400000}`,
				ctxwTSharedSettings: `{"autoCompactWindow":500000}`,
				ctxwTUserSettings:   `{"autoCompactWindow":600000}`,
			},
			want: []string{
				"context window claude: full (1M through the [1m] alias pins) [default]; autoCompactWindow 400000 from settings project-local caps this session; native window 400000; exact compaction trigger unverified (native engine headroom applies)",
				ctxwTCodexDefault,
				ctxwTGrokDefault,
			},
		},
		// Catches user settings consulted before project-shared settings, or a wrong source name.
		"success: project-shared settings win over user settings": {
			files: map[string]string{
				ctxwTSharedSettings: `{"autoCompactWindow":500000}`,
				ctxwTUserSettings:   `{"autoCompactWindow":600000}`,
			},
			want: []string{
				"context window claude: full (1M through the [1m] alias pins) [default]; autoCompactWindow 500000 from settings project-shared caps this session; native window 500000; exact compaction trigger unverified (native engine headroom applies)",
				ctxwTCodexDefault,
				ctxwTGrokDefault,
			},
		},
		// Catches user settings that are never consulted.
		"success: user settings cap the session when no project setting exists": {
			files: map[string]string{
				ctxwTUserSettings: `{"autoCompactWindow":600000}`,
			},
			want: []string{
				"context window claude: full (1M through the [1m] alias pins) [default]; autoCompactWindow 600000 from settings user caps this session; native window 600000; exact compaction trigger unverified (native engine headroom applies)",
				ctxwTCodexDefault,
				ctxwTGrokDefault,
			},
		},
		// Catches a malformed settings file that stops the search or fails the report.
		"success: malformed project-local settings are skipped": {
			files: map[string]string{
				ctxwTLocalSettings:  `{"autoCompactWindow":`,
				ctxwTSharedSettings: `{"autoCompactWindow":500000}`,
			},
			want: []string{
				"context window claude: full (1M through the [1m] alias pins) [default]; autoCompactWindow 500000 from settings project-shared caps this session; native window 500000; exact compaction trigger unverified (native engine headroom applies)",
				ctxwTCodexDefault,
				ctxwTGrokDefault,
			},
		},
		// Catches a zero environment setting taken as a candidate.
		"success: a zero environment setting is skipped": {
			env: map[string]string{"CLAUDE_CODE_AUTO_COMPACT_WINDOW": "0"},
			files: map[string]string{
				ctxwTUserSettings: `{"autoCompactWindow":600000}`,
			},
			want: []string{
				"context window claude: full (1M through the [1m] alias pins) [default]; autoCompactWindow 600000 from settings user caps this session; native window 600000; exact compaction trigger unverified (native engine headroom applies)",
				ctxwTCodexDefault,
				ctxwTGrokDefault,
			},
		},
		// Catches a fractional settings value truncated into a candidate.
		"success: a fractional settings value is skipped": {
			files: map[string]string{
				ctxwTLocalSettings:  `{"autoCompactWindow":400000.5}`,
				ctxwTSharedSettings: `{"autoCompactWindow":500000}`,
			},
			want: []string{
				"context window claude: full (1M through the [1m] alias pins) [default]; autoCompactWindow 500000 from settings project-shared caps this session; native window 500000; exact compaction trigger unverified (native engine headroom applies)",
				ctxwTCodexDefault,
				ctxwTGrokDefault,
			},
		},
		// Catches a settings value accepted only as a JSON number: the source applies JavaScript's Number to it.
		"success: a numeric string in settings is a candidate": {
			files: map[string]string{
				ctxwTLocalSettings: `{"autoCompactWindow":"400000"}`,
			},
			want: []string{
				"context window claude: full (1M through the [1m] alias pins) [default]; autoCompactWindow 400000 from settings project-local caps this session; native window 400000; exact compaction trigger unverified (native engine headroom applies)",
				ctxwTCodexDefault,
				ctxwTGrokDefault,
			},
		},
		// Catches a cap note printed when the session setting only equals the window.
		"success: an equal session setting adds no cap note": {
			files: map[string]string{
				ctxwTStateFile:     `{"claude":400000}`,
				ctxwTLocalSettings: `{"autoCompactWindow":400000}`,
			},
			want: []string{
				"context window claude: 400000 (autoCompactWindow in project-wired settings) [saved]; native window 400000; exact compaction trigger unverified (native engine headroom applies)",
				ctxwTCodexDefault,
				ctxwTGrokDefault,
			},
		},
		// Catches a session setting that replaces the window instead of taking the minimum.
		"success: a larger session setting leaves the saved window": {
			files: map[string]string{
				ctxwTStateFile:     `{"claude":400000}`,
				ctxwTLocalSettings: `{"autoCompactWindow":600000}`,
			},
			want: []string{
				"context window claude: 400000 (autoCompactWindow in project-wired settings) [saved]; native window 400000; exact compaction trigger unverified (native engine headroom applies)",
				ctxwTCodexDefault,
				ctxwTGrokDefault,
			},
		},
		// Catches windows resolved without the call's environment.
		"success: an environment Codex window is reported with its source": {
			env: map[string]string{"CODEX_GATEWAY_CONTEXT_WINDOW": "300000"},
			want: []string{
				ctxwTClaudeDefault,
				"context window codex: 300000 cap [CODEX_GATEWAY_CONTEXT_WINDOW]; compacts past 215000; OpenAI bills input above 272k tokens at 2x; requests past 272k pay double",
				ctxwTGrokDefault,
			},
		},
		// Catches a dropped or shortened compaction note, or a dropped notice that the environment trigger is ignored.
		"success: a saved Codex compact-at reports the ignored environment trigger before the billing note": {
			env: map[string]string{"CODEX_GATEWAY_COMPACT_TRIGGER": "150000"},
			files: map[string]string{
				ctxwTStateFile: `{"compactAt":{"codex":242000}}`,
			},
			want: []string{
				ctxwTClaudeDefault,
				"context window codex: 272000 cap [default]; requested compact-at 242000; backend window 920000; effective maximum 242000 (compact-at); compacts past 242000; CODEX_GATEWAY_COMPACT_TRIGGER=150000 ignored: compact-at is saved; OpenAI bills input above 272k tokens at 2x; the crossing turn and compaction request can still exceed 272k and pay double",
				ctxwTGrokDefault,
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
			f.cwdErr = tt.cwdErr
			pinned := f.enumerate(t)
			res, ok := f.run(t)
			if !ok {
				return
			}
			f.verify(t, pinned, res, ctxwTExpect{log: tt.want})
		})
	}
}
