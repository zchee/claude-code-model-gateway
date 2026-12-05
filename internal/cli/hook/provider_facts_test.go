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

package hook

import (
	json "encoding/json/v2"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode"
)

// hookaTLedgerPath is the upstream sync ledger, relative to the repository root.
const hookaTLedgerPath = "docs/port/upstream-sync.md"

// The Go commits that applied the three upstream commits of the Google AI and Gemini 4 Priority
// PayGo sync: the first carried the code of all three, the second their documents and readiness.
const (
	hookaTPortCode = "78257aa5387ebaff1f38123361e686979bd8cbb8"
	hookaTPortText = "d93b23b6b260230740210196747532ce64d6707f"
)

// TestProviderFacts pins the exact facts the plugin's documents and the upstream sync ledger hold
// about the Google AI Ultra plan provider: values a check can compare, not prose. Prose about the
// provider is reviewed by a person, not matched by word patterns.
func TestProviderFacts(t *testing.T) {
	tests := map[string]struct {
		name  string
		check func(text string) error
	}{
		"success: the plugin manifest's keywords hold the provider id google-ai as one element": {
			name:  "plugin/.claude-plugin/plugin.json",
			check: func(text string) error { return hookaTKeywordsHold(text, "google-ai") },
		},
		"success: the skill's description names the provider by its plan label": {
			name:  hookaTSkillPath,
			check: func(text string) error { return hookaTDescriptionHolds(text, "Google AI Ultra plan") },
		},
		"success: the ledger names the full Go commits that applied e30fe0931d85": {
			name: hookaTLedgerPath,
			check: func(text string) error {
				return hookaTLedgerCommits(text, "e30fe0931d85759b7393e81db6583b858712d126", hookaTPortCode, hookaTPortText)
			},
		},
		"success: the ledger names the full Go commits that applied ee45356a1ae8": {
			name: hookaTLedgerPath,
			check: func(text string) error {
				return hookaTLedgerCommits(text, "ee45356a1ae86c63bca2967a1c04682c2199a5f7", hookaTPortCode, hookaTPortText)
			},
		},
		"success: the ledger names the full Go commits that applied 052191449e6c": {
			name: hookaTLedgerPath,
			check: func(text string) error {
				return hookaTLedgerCommits(text, "052191449e6cb48be064d946854c11ec1cec3907", hookaTPortCode, hookaTPortText)
			},
		},
		"success: the ledger lists the remote-control skill and the google-ai-plan name as not carried": {
			name: hookaTLedgerPath,
			check: func(text string) error {
				return hookaTNotCarried(text, "skills/remote-control-compatibility/SKILL.md", "google-ai-plan")
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if err := tt.check(hookaTAsset(t, hookaTRoot, tt.name)); err != nil {
				t.Errorf("%s: %v", tt.name, err)
			}
		})
	}
}

// TestProviderFactParsers pins which ledger texts the ledger checks accept and refuse, so a ledger
// row passes only through a real table row or a real list entry, never through an example or prose.
func TestProviderFactParsers(t *testing.T) {
	const (
		upstream = "e30fe0931d85759b7393e81db6583b858712d126"
		header   = "| Source commit | Date | Subject | Files touched in the plugin | State | Go commit |\n"
		delim    = "|---|---|---|---|---|---|\n"
		both     = "`" + hookaTPortCode + "`, `" + hookaTPortText + "`"
		skill    = "skills/remote-control-compatibility/SKILL.md"
		unrelate = "| Name | Value |\n|---|---|\n| a | b |\n\n"
	)
	row := func(source, goCell string) string {
		return "| " + source + " | 2026-11-26 | `subject` | `README.md` | applied | " + goCell + " |\n"
	}
	ledger := header + delim + row("`e30fe0931d85`", both)
	commits := func(text string) error { return hookaTLedgerCommits(text, upstream, hookaTPortCode, hookaTPortText) }
	notCarried := func(text string) error { return hookaTNotCarried(text, skill, "google-ai-plan") }
	entries := "- `" + skill + "`: the reason.\n- `google-ai-plan`: the reason.\n"
	skillText := "Run `google-ai auth login`, then `\"$HOME/.claude/model-gateway/bin/claude-code-proxy\" google-ai auth status`.\n" +
		"Set `CCP_GOOGLE_AI_CLIENT_ID` and `CCP_GOOGLE_AI_CLIENT_SECRET`.\n" +
		"Models: `gemini-4-hydrogen`, `google-ai/gemini-4-carbon`, `gemini-pro-orchestrator-carbon`, `gemini-4-neon`, `gemini-pro-orchestrator-neon`.\n" +
		"```text\nclaude-gemini-4-carbon-fast[1m] claude-vertex/gemini-4-carbon-fast[1m]\n```\n" +
		"Defaults: `gpt-6.2-astra-ultrafast`, `gpt-6.2-sol-ultrafast`.\n"
	skillLiterals := func(text string) error {
		if problems := hookaTSkillLiteralProblems(text); len(problems) > 0 {
			return errors.New(strings.Join(problems, "; "))
		}
		return nil
	}

	tests := map[string]struct {
		text    string
		check   func(string) error
		wantErr string // a substring of the error, or "" when the text must pass
	}{
		"success: the row is selected by the short upstream id": {
			text: "# Upstream sync ledger\n\n" + ledger, check: commits,
		},
		"success: the row is selected by the full upstream id": {
			text: header + delim + row("`"+upstream+"`", both), check: commits,
		},
		"success: bare ids separated by a space": {
			text: header + delim + row("e30fe0931d85", hookaTPortCode+" "+hookaTPortText), check: commits,
		},
		"success: the columns in another order": {
			text: "| Go commit | Source commit | Date | Subject | Files touched in the plugin | State |\n" + delim +
				"| " + both + " | `e30fe0931d85` | 2026-11-26 | `subject` | `README.md` | applied |\n",
			check: commits,
		},
		"success: an unrelated table before the ledger": {
			text: unrelate + ledger, check: commits,
		},
		"error: the ledger table only inside a fenced example": {
			text: "```markdown\n" + ledger + "```\n", check: commits, wantErr: "0 tables outside fenced code",
		},
		"error: the ledger table without a delimiter row": {
			text: header + row("`e30fe0931d85`", both), check: commits, wantErr: "no valid delimiter row",
		},
		"error: the ledger table with a malformed delimiter row": {
			text: header + "|---|---|---|---|---|===|\n" + row("`e30fe0931d85`", both), check: commits, wantErr: "no valid delimiter row",
		},
		"error: a duplicated column": {
			text: strings.TrimSuffix(header, "\n") + " Go commit |\n" + "|---|---|---|---|---|---|---|\n" +
				strings.TrimSuffix(row("`e30fe0931d85`", both), "\n") + " " + both + " |\n",
			check: commits, wantErr: "repeats a column name",
		},
		"error: two ledger tables": {
			text: ledger + "\n" + ledger, check: commits, wantErr: "2 tables outside fenced code",
		},
		"error: an upstream id shorter than 12 digits selects no row": {
			text: header + delim + row("`e30fe09`", both), check: commits, wantErr: "0 table rows select",
		},
		"error: ids glued by bare code marks": {
			text: header + delim + row("`e30fe0931d85`", "`"+hookaTPortCode+"``"+hookaTPortText+"`"), check: commits, wantErr: "no full commit id",
		},
		"error: an unbalanced code mark": {
			text: header + delim + row("`e30fe0931d85`", "`"+hookaTPortCode+", "+hookaTPortText+"`"), check: commits, wantErr: "no full commit id",
		},
		"error: a branch name": {
			text: header + delim + row("`e30fe0931d85`", "`port/phase-5`"), check: commits, wantErr: "no full commit id",
		},
		"error: short Go ids": {
			text: header + delim + row("`e30fe0931d85`", "`78257aa5`, `d93b23b6`"), check: commits, wantErr: "no full commit id",
		},
		"error: an empty Go commit cell": {
			text: header + delim + row("`e30fe0931d85`", ""), check: commits, wantErr: "is empty",
		},
		"error: one required Go commit missing": {
			text: header + delim + row("`e30fe0931d85`", "`"+hookaTPortCode+"`"), check: commits, wantErr: "does not name " + hookaTPortText,
		},
		"success: a dash list under the not-carried heading": {
			text: "# Upstream sync ledger\n\n" + hookaTNotCarriedHeading + "\n\n" + entries + "\n## Next\n", check: notCarried,
		},
		"success: a numbered, indented list under the not-carried heading": {
			text: hookaTNotCarriedHeading + "\n\n  1. `" + skill + "`: the reason.\n  2. `google-ai-plan`: the reason.\n", check: notCarried,
		},
		"error: the keys only inside a fenced example": {
			text: hookaTNotCarriedHeading + "\n\n```markdown\n" + entries + "```\n", check: notCarried, wantErr: "no list item whose first code span",
		},
		"error: the keys under a Carried subheading": {
			text: hookaTNotCarriedHeading + "\n\n### Carried\n\n" + entries, check: notCarried, wantErr: "holds the subheading",
		},
		"error: the keys mentioned in prose only": {
			text: hookaTNotCarriedHeading + "\n\nNeither `" + skill + "` nor `google-ai-plan` is carried.\n", check: notCarried, wantErr: "no list item whose first code span",
		},
		"error: a key that is not the item's first code span": {
			text: hookaTNotCarriedHeading + "\n\n- `" + skill + "`: the reason.\n- see `docs/port/upstream-sync.md` for `google-ai-plan`.\n", check: notCarried, wantErr: "no list item whose first code span is `google-ai-plan`",
		},
		"error: the list after the section ended": {
			text: hookaTNotCarriedHeading + "\n\n## Carried\n\n" + entries, check: notCarried, wantErr: "no list item whose first code span",
		},
		"error: a heading that only mentions not carried": {
			text: "## What is not carried\n\n" + entries, check: notCarried, wantErr: "0 heading lines are exactly",
		},
		"error: the otherwise valid ledger indented by four spaces": {
			text: "Intro.\n\n    " + strings.ReplaceAll(strings.TrimSuffix(ledger, "\n"), "\n", "\n    ") + "\n", check: commits, wantErr: "indented table line",
		},
		"error: a Carried subheading indented by three spaces": {
			text: hookaTNotCarriedHeading + "\n\n   ### Carried\n\n" + entries, check: notCarried, wantErr: "holds the subheading",
		},
		"error: a level 2 heading indented by three spaces ends the section": {
			text: hookaTNotCarriedHeading + "\n\n   ## Carried\n\n" + entries, check: notCarried, wantErr: "no list item whose first code span",
		},
		"error: a heading-like line indented by four spaces": {
			text: hookaTNotCarriedHeading + "\n\n    ### Carried\n\n" + entries, check: notCarried, wantErr: "indented heading-like line",
		},
		"error: an escaped code mark in an entry": {
			text: hookaTNotCarriedHeading + "\n\n- `" + skill + "`: the reason.\n- \\`google-ai-plan`: the reason.\n", check: notCarried, wantErr: "escaped code mark",
		},
		"success: the skill literals as whole spans and fenced tokens": {
			text: skillText, check: skillLiterals,
		},
		"success: a command after upstream's quoted executable path": {
			text: strings.Replace(skillText, `"$HOME/`, `"~/`, 1), check: skillLiterals,
		},
		"success: a command on a fenced line after the bare executable": {
			text: strings.Replace(skillText, "`google-ai auth login`", "the proxy's login", 1) + "```sh\nclaude-code-proxy google-ai auth login\n```\n", check: skillLiterals,
		},
		"error: a variable only as plain text behind an escaped code mark": {
			text:  strings.Replace(skillText, "`CCP_GOOGLE_AI_CLIENT_SECRET`", "the secret", 1) + "Use \\`CCP_GOOGLE_AI_CLIENT_SECRET` as literal text.\n",
			check: skillLiterals, wantErr: "escaped code mark",
		},
		"error: a suffixed lookalike variable": {
			text: strings.Replace(skillText, "`CCP_GOOGLE_AI_CLIENT_ID`", "`CCP_GOOGLE_AI_CLIENT_ID_OLD`", 1), check: skillLiterals, wantErr: `exactly "CCP_GOOGLE_AI_CLIENT_ID"`,
		},
		"error: a suffixed lookalike model id": {
			text: strings.Replace(skillText, "`gemini-4-hydrogen`", "`gemini-4-hydrogen-lite`", 1), check: skillLiterals, wantErr: `exactly "gemini-4-hydrogen" or`,
		},
		"error: a command whose last word carries a suffix": {
			text: strings.Replace(skillText, "`google-ai auth login`", "`google-ai auth login-extra`", 1), check: skillLiterals, wantErr: `the command "google-ai auth login"`,
		},
		"error: a command after an unrelated executable": {
			text: strings.Replace(skillText, "`google-ai auth login`", "`other-proxy google-ai auth login`", 1), check: skillLiterals, wantErr: `the command "google-ai auth login"`,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			err := tt.check(tt.text)
			switch {
			case tt.wantErr == "" && err != nil:
				t.Errorf("the check refused a valid ledger: %v\nledger:\n%s", err, tt.text)
			case tt.wantErr != "" && err == nil:
				t.Errorf("the check accepted a ledger it must refuse (want an error containing %q)\nledger:\n%s", tt.wantErr, tt.text)
			case tt.wantErr != "" && !strings.Contains(err.Error(), tt.wantErr):
				t.Errorf("the check refused the ledger for another reason: %v (want an error containing %q)", err, tt.wantErr)
			}
		})
	}
}

// hookaTKeywordsHold reports whether a plugin manifest's keywords hold id as one whole element.
func hookaTKeywordsHold(manifest, id string) error {
	var doc struct {
		Keywords []string `json:"keywords"`
	}
	if err := json.Unmarshal([]byte(manifest), &doc); err != nil {
		return fmt.Errorf("parse the manifest: %w", err)
	}
	if !slices.Contains(doc.Keywords, id) {
		return fmt.Errorf("the keywords %q do not hold %q as one element", doc.Keywords, id)
	}
	return nil
}

// hookaTDescriptionHolds reports whether a skill's front-matter description contains label exactly.
func hookaTDescriptionHolds(skill, label string) error {
	_, description, err := hookaTFrontmatter(skill)
	if err != nil {
		return fmt.Errorf("front matter: %w", err)
	}
	if !strings.Contains(description, label) {
		return fmt.Errorf("the description %q does not contain %q", description, label)
	}
	return nil
}

// hookaTFence opens or closes a fenced code block: three or more backticks or tildes, at any
// indentation so that a fence nested in a list item counts too.
var hookaTFence = regexp.MustCompile("^\\s*(```+|~~~+)")

// hookaTSplitFenced returns the lines of a Markdown text with every line of a fenced code block,
// its fence lines included, blanked, and the contents of each fenced code block.
func hookaTSplitFenced(text string) (prose, blocks []string) {
	var (
		fence string // the marker that opened the fenced block, or ""
		block []string
	)
	for line := range strings.SplitSeq(text, "\n") {
		line = strings.TrimSuffix(line, "\r")
		m := hookaTFence.FindStringSubmatch(line)
		switch {
		case fence == "" && m != nil:
			fence, block = m[1], nil
			prose = append(prose, "")
		case fence != "" && m != nil && m[1][0] == fence[0] && len(m[1]) >= len(fence) &&
			strings.TrimSpace(line[len(m[0]):]) == "":
			blocks = append(blocks, strings.Join(block, "\n"))
			fence = ""
			prose = append(prose, "")
		case fence != "":
			block = append(block, line)
			prose = append(prose, "")
		default:
			prose = append(prose, line)
		}
	}
	if fence != "" {
		blocks = append(blocks, strings.Join(block, "\n"))
	}
	return prose, blocks
}

// hookaTCodeSpan is a Markdown code span on one line.
var hookaTCodeSpan = regexp.MustCompile("`([^`]+)`")

// hookaTProxyExecutables are the spellings of the claude-code-proxy executable that a command example
// may start with: the bare name, upstream's quoted path and the Go launcher's quoted $HOME path.
var hookaTProxyExecutables = []string{"claude-code-proxy", `"~/.claude/model-gateway/bin/claude-code-proxy"`, `"$HOME/.claude/model-gateway/bin/claude-code-proxy"`}

// hookaTSkillLiteralProblems reports the Google AI literals a skill does not hold in its code. A
// variable name or a model id counts only as the whole content of a code span or a whole
// white-space-delimited token of a fenced block, so a suffixed lookalike does not count; a Google AI
// model counts by its bare id or by its google-ai/ id. A command counts when the words of a code span
// or of a fenced line are exactly the command, optionally after one recognised claude-code-proxy
// executable. A line outside fenced code with a backslash right before a backtick is unsupported: it
// is reported as an escaped code mark and none of its spans count.
func hookaTSkillLiteralProblems(text string) []string {
	prose, blocks := hookaTSplitFenced(text)
	var (
		whole, codes []string // whole: span contents and fenced tokens; codes: span contents and fenced lines
		problems     []string
	)
	for _, line := range prose {
		if strings.Contains(line, "\\`") {
			problems = append(problems, fmt.Sprintf("escaped code mark in the line %q", line))
			continue
		}
		for _, m := range hookaTCodeSpan.FindAllStringSubmatch(line, -1) {
			whole, codes = append(whole, m[1]), append(codes, m[1])
		}
	}
	for _, block := range blocks {
		whole, codes = append(whole, strings.Fields(block)...), append(codes, strings.Split(block, "\n")...)
	}
	for _, literal := range []string{
		"CCP_GOOGLE_AI_CLIENT_ID",
		"CCP_GOOGLE_AI_CLIENT_SECRET",
		"claude-gemini-4-carbon-fast[1m]",
		"claude-vertex/gemini-4-carbon-fast[1m]",
		"gpt-6.2-astra-ultrafast",
		"gpt-6.2-sol-ultrafast",
	} {
		if !slices.Contains(whole, literal) {
			problems = append(problems, fmt.Sprintf("no code span or fenced token is exactly %q", literal))
		}
	}
	for _, model := range []string{"gemini-4-hydrogen", "gemini-4-carbon", "gemini-pro-orchestrator-carbon", "gemini-4-neon", "gemini-pro-orchestrator-neon"} {
		if !slices.Contains(whole, model) && !slices.Contains(whole, "google-ai/"+model) {
			problems = append(problems, fmt.Sprintf("no code span or fenced token is exactly %q or %q", model, "google-ai/"+model))
		}
	}
	for _, command := range []string{"google-ai auth login", "google-ai auth status"} {
		want := strings.Fields(command)
		if !slices.ContainsFunc(codes, func(code string) bool {
			words := strings.Fields(code)
			if len(words) == len(want)+1 && slices.Contains(hookaTProxyExecutables, words[0]) {
				words = words[1:]
			}
			return slices.Equal(words, want)
		}) {
			problems = append(problems, fmt.Sprintf("no code span or fenced line is the command %q, optionally after a recognised claude-code-proxy executable", command))
		}
	}
	return problems
}

// hookaTLedgerColumns are the column names of the upstream sync ledger's table.
var hookaTLedgerColumns = []string{"Source commit", "Date", "Subject", "Files touched in the plugin", "State", "Go commit"}

// hookaTDelimiterCell is one cell of a Markdown table's delimiter row.
var hookaTDelimiterCell = regexp.MustCompile(`^:?-+:?$`)

// hookaTCells splits a pipe table line into its trimmed cells. A cell holding a literal | is not
// supported.
func hookaTCells(line string) []string {
	line = strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(line), "|"), "|")
	var cells []string
	for cell := range strings.SplitSeq(line, "|") {
		cells = append(cells, strings.TrimSpace(cell))
	}
	return cells
}

// hookaTLedgerTable returns the header and the rows of the one pipe table outside fenced code whose
// header row has exactly the ledger's column names, in any order. A table is a run of lines that
// start with | at column 0; any line outside fenced code that starts with | only after spaces or tabs
// fails the check, so an indented table is refused rather than read or skipped. It also fails when no table or more than one has that header, when the header repeats a
// column name, and when the delimiter row under it is missing or malformed.
func hookaTLedgerTable(text string) (header []string, rows [][]string, err error) {
	prose, _ := hookaTSplitFenced(text)
	var tables [][]string
	var table []string
	for _, line := range append(prose, "") {
		if !strings.HasPrefix(line, "|") && strings.HasPrefix(strings.TrimLeft(line, " \t"), "|") {
			return nil, nil, fmt.Errorf("indented table line %q: the ledger's table lines start at column 0", line)
		}
		if strings.HasPrefix(line, "|") {
			table = append(table, line)
			continue
		}
		if table != nil {
			tables, table = append(tables, table), nil
		}
	}
	want := slices.Sorted(slices.Values(hookaTLedgerColumns))
	var found [][]string
	for _, table := range tables {
		names := slices.Sorted(slices.Values(hookaTCells(table[0])))
		if !slices.Equal(slices.Compact(slices.Clone(names)), want) {
			continue
		}
		if len(names) != len(want) {
			return nil, nil, fmt.Errorf("the ledger table's header %q repeats a column name", table[0])
		}
		if len(table) < 2 || !hookaTDelimiter(table[1], len(want)) {
			return nil, nil, fmt.Errorf("the ledger table with the header %q has no valid delimiter row under it", table[0])
		}
		found = append(found, table)
	}
	if len(found) != 1 {
		return nil, nil, fmt.Errorf("%d tables outside fenced code have the ledger's columns %q, want 1", len(found), hookaTLedgerColumns)
	}
	for _, line := range found[0][2:] {
		rows = append(rows, hookaTCells(line))
	}
	return hookaTCells(found[0][0]), rows, nil
}

// hookaTDelimiter reports whether line is a delimiter row of n cells.
func hookaTDelimiter(line string, n int) bool {
	cells := hookaTCells(line)
	return len(cells) == n && !slices.ContainsFunc(cells, func(cell string) bool { return !hookaTDelimiterCell.MatchString(cell) })
}

// hookaTShortID is an abbreviated or full Git commit id.
var hookaTShortID = regexp.MustCompile(`^[0-9a-f]{12,40}$`)

// hookaTLeadingSpan is a code span at the start of a cell.
var hookaTLeadingSpan = regexp.MustCompile("^`([^`]+)`")

// hookaTCommitToken is one id of a Go commit cell: a full commit id, bare or in one pair of code
// marks.
var hookaTCommitToken = regexp.MustCompile("^(`?)([0-9a-f]{40})(`?)$")

// hookaTLedgerCommits reports whether the ledger table's row for the upstream commit, given by its
// full id, names every commit of want in its "Go commit" cell, and nothing but full commit ids there.
// The row is the one whose "Source commit" cell starts with a code span or bare token that is an id
// of 12 to 40 hex digits and a prefix of upstream. The Go commit cell is split on commas and white
// space; every token must be a full commit id, bare or in one matched pair of code marks, so a branch
// name, a short id, a stray code mark or an empty cell fails.
func hookaTLedgerCommits(text, upstream string, want ...string) error {
	header, rows, err := hookaTLedgerTable(text)
	if err != nil {
		return err
	}
	source, commit := slices.Index(header, "Source commit"), slices.Index(header, "Go commit")
	var matched [][]string
	for _, row := range rows {
		if len(row) != len(header) {
			continue
		}
		cell := strings.TrimSpace(row[source])
		id := ""
		if m := hookaTLeadingSpan.FindStringSubmatch(cell); m != nil {
			id = strings.TrimSpace(m[1])
		} else if fields := strings.Fields(cell); len(fields) > 0 {
			id = fields[0]
		}
		if hookaTShortID.MatchString(id) && strings.HasPrefix(upstream, id) {
			matched = append(matched, row)
		}
	}
	if len(matched) != 1 {
		return fmt.Errorf("%d table rows select the upstream commit %s, want 1", len(matched), upstream)
	}
	cell := matched[0][commit]
	tokens := strings.FieldsFunc(cell, func(r rune) bool { return r == ',' || unicode.IsSpace(r) })
	if len(tokens) == 0 {
		return fmt.Errorf("the Go commit cell of %s is empty", upstream)
	}
	var ids []string
	for _, token := range tokens {
		m := hookaTCommitToken.FindStringSubmatch(token)
		if m == nil || m[1] != m[3] {
			return fmt.Errorf("the Go commit cell %q of %s holds %q, which is no full commit id in at most one pair of code marks", cell, upstream, token)
		}
		ids = append(ids, m[2])
	}
	for _, id := range want {
		if !slices.Contains(ids, id) {
			return fmt.Errorf("the Go commit cell %q of %s does not name %s", cell, upstream, id)
		}
	}
	return nil
}

// hookaTHeading is a heading line: zero to three spaces, one to six # and a space.
var hookaTHeading = regexp.MustCompile(`^ {0,3}(#{1,6}) (.*)$`)

// hookaTHeadingLike is a line that would be a heading but for its indentation.
var hookaTHeadingLike = regexp.MustCompile(`^[ \t]*#{1,6} `)

// hookaTListItem is a list item at any indentation: a dash, a star, or a number and a dot.
var hookaTListItem = regexp.MustCompile(`^\s*(?:[-*]|[0-9]+\.)\s+(.*)$`)

// hookaTNotCarriedHeading is the heading line that opens the ledger's not-carried section.
const hookaTNotCarriedHeading = "## Not carried"

// hookaTNotCarried reports whether the ledger's one not-carried section has, for every thing of want,
// an entry whose key is that thing. The section runs from a heading line that is exactly "## Not
// carried" to the next heading of level 1 or 2, outside fenced code; a heading of level 3 or deeper
// inside it fails the check. An entry is a list item outside fenced code, and its key is the item's
// first code span; a mention in prose or in a fenced example is no entry. Inside the section, a
// heading-like line indented by four or more spaces or a tab, and a list item with a backslash right
// before a backtick, fail the check.
func hookaTNotCarried(text string, want ...string) error {
	prose, _ := hookaTSplitFenced(text)
	var (
		keys     []string
		sections int
		open     bool
	)
	for _, line := range prose {
		if m := hookaTHeading.FindStringSubmatch(line); m != nil {
			switch {
			case strings.TrimRight(line, " \t") == hookaTNotCarriedHeading:
				sections++
				open = true
			case len(m[1]) <= 2:
				open = false
			case open:
				return fmt.Errorf("the not-carried section holds the subheading %q; its entries must sit directly under %q", line, hookaTNotCarriedHeading)
			}
			continue
		}
		if !open {
			continue
		}
		if hookaTHeadingLike.MatchString(line) {
			return fmt.Errorf("indented heading-like line %q in the not-carried section", line)
		}
		if m := hookaTListItem.FindStringSubmatch(line); m != nil {
			if strings.Contains(m[1], "\\`") {
				return fmt.Errorf("escaped code mark in the not-carried entry %q", line)
			}
			if span := hookaTCodeSpan.FindStringSubmatch(m[1]); span != nil {
				keys = append(keys, span[1])
			}
		}
	}
	if sections != 1 {
		return fmt.Errorf("%d heading lines are exactly %q, want 1", sections, hookaTNotCarriedHeading)
	}
	for _, thing := range want {
		if !slices.Contains(keys, thing) {
			return fmt.Errorf("the not-carried section has no list item whose first code span is `%s`; its entries' keys: %q", thing, keys)
		}
	}
	return nil
}
