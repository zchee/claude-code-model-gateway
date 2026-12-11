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

package hook

import (
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"iter"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/catalog"
)

// hookaTRoot is the repository root seen from this package's directory, where go test runs.
// Every asset read of the package's tests goes through it.
const hookaTRoot = "../../.."

// hookaTStable is the quoted stable binary path, one shell word, that the skill's commands run.
const hookaTStable = `"$HOME/.claude/claude-model-gateway/bin/model-gateway"`

func TestPluginAssets(t *testing.T) {
	tests := map[string]struct {
		check func(t *testing.T, root string)
	}{
		// Catches a compact one-line rendering, another key order, a missing final LF,
		// another marketplace name or owner, and changes to the plugin entries.
		"success: marketplace manifest bytes": {
			check: hookaTExact(".claude-plugin/marketplace.json", `{
  "name": "claude-model-gateway",
  "owner": {
    "name": "zchee"
  },
  "plugins": [
    {
      "name": "model-gateway",
      "source": "./plugin"
    },
    {
      "name": "gateway-switch",
      "source": "./mods/gateway-switch"
    }
  ]
}
`),
		},
		// Catches a manifest that copies the Node author's author, license, homepage or
		// repository metadata, another version or plugin name, a pinned member spelled with an
		// escape, a member placed before or between the pinned ones, a byte-order mark and a
		// missing final LF. The description and keywords are free; TestProviderFacts pins the
		// provider id among the keywords. Holding the whole file to its own two-space rendering
		// with one element per line is a formatting policy this row adds for the free members.
		"success: plugin manifest members other than the description and keywords": {
			check: func(t *testing.T, root string) {
				const name = "plugin/.claude-plugin/plugin.json"
				pinned := []hookaTMember{{Name: `"name"`, Value: `"model-gateway"`}, {Name: `"version"`, Value: `"0.57.0"`}}
				for _, problem := range hookaTManifestProblems(hookaTAsset(t, root, name), pinned, `"description"`, `"keywords"`) {
					t.Errorf("%s: %s", name, problem)
				}
			},
		},
		// Catches a hook that promises readiness waiting or runs ensure, a second hook
		// event such as UserPromptSubmit, a matcher, an unquoted plugin root, and a
		// timeout other than 10 seconds: the plugin hook only runs the publisher wrapper.
		"success: hook manifest bytes run only the publisher wrapper": {
			check: hookaTExact("plugin/hooks/hooks.json", `{
  "hooks": {
    "SessionStart": [
      {
        "hooks": [
          {
            "type": "command",
            "command": "sh \"${CLAUDE_PLUGIN_ROOT}/hooks/session-start.sh\"",
            "timeout": 10
          }
        ]
      }
    ]
  }
}
`),
		},
		// Catches a wrapper that accepts an unclean or relative HOME, looks up the binary on
		// PATH or through Node, probes for Node, runs the binary without exec, or changes the
		// cold JSON line. This golden alone decides HOME=/ selecting /.claude/...: no process
		// row plants an executable at the host's root, so none claims the root case.
		"success: session start wrapper bytes": {
			check: hookaTExact("plugin/hooks/session-start.sh", `#!/bin/sh
case ${HOME:-} in
  /) binary=/.claude/claude-model-gateway/bin/model-gateway ;;
  *//*|*/./*|*/../*|*/.|*/..|*/) binary= ;;
  /*) binary=$HOME/.claude/claude-model-gateway/bin/model-gateway ;;
  *) binary= ;;
esac
if [ -n "$binary" ] && [ -f "$binary" ] && [ -x "$binary" ]; then
  exec "$binary" hook session-start
fi
printf '%s\n' '{"hookSpecificOutput":{"hookEventName":"SessionStart","additionalContext":"Model Gateway binary is missing. Build claude-model-gateway from a local checkout as the README section Installation and Quick Start shows, then run its setup command through the full path of the binary you built."}}'
`),
		},
		// Catches a bundled Go binary, a Node bootstrap (ensure.js, package.json, a JS
		// launcher), the obsolete remote-control skill, any other extra file, a missing
		// asset, and a symbolic link in place of a file or directory.
		"success: package holds exactly the five asset files": {
			check: func(t *testing.T, root string) {
				var got []string
				for _, top := range []string{".claude-plugin", "plugin"} {
					err := filepath.WalkDir(filepath.Join(root, top), func(path string, d fs.DirEntry, err error) error {
						if err != nil {
							return err
						}
						rel, err := filepath.Rel(root, path)
						if err != nil {
							return err
						}
						kind := "other"
						switch {
						case d.Type()&fs.ModeSymlink != 0:
							kind = "symlink"
						case d.IsDir():
							kind = "directory"
						case d.Type().IsRegular():
							kind = "file"
						}
						got = append(got, kind+" "+filepath.ToSlash(rel))
						return nil
					})
					// An absent top directory leaves its entries out of got; the diff names them.
					if err != nil && !errors.Is(err, fs.ErrNotExist) {
						t.Errorf("walk %s: %v", top, err)
					}
				}
				want := []string{
					"directory .claude-plugin",
					"file .claude-plugin/marketplace.json",
					"directory plugin",
					"directory plugin/.claude-plugin",
					"file plugin/.claude-plugin/plugin.json",
					"directory plugin/hooks",
					"file plugin/hooks/hooks.json",
					"file plugin/hooks/session-start.sh",
					"directory plugin/skills",
					"directory plugin/skills/model-gateway",
					"file plugin/skills/model-gateway/SKILL.md",
				}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("package entries, a missing asset shows as a - line (-want +got):\n%s", diff)
				}
			},
		},
		// Catches an asset committed executable (the wrapper is run by sh and the manifests
		// are data) or unreadable by its owner. The checkout's group and other bits follow
		// the umask, so the installed 0644 and 0755 modes are not decided here.
		"success: asset files are readable and not executable": {
			check: func(t *testing.T, root string) {
				got := map[string]string{}
				for _, name := range []string{
					".claude-plugin/marketplace.json",
					"plugin/.claude-plugin/plugin.json",
					"plugin/hooks/hooks.json",
					"plugin/hooks/session-start.sh",
					"plugin/skills/model-gateway/SKILL.md",
				} {
					info, err := os.Lstat(filepath.Join(root, filepath.FromSlash(name)))
					switch {
					case errors.Is(err, fs.ErrNotExist):
						got[name] = "missing asset"
					case err != nil:
						got[name] = err.Error()
					case !info.Mode().IsRegular():
						got[name] = "not a regular file: " + info.Mode().String()
					case info.Mode().Perm()&0o111 != 0:
						got[name] = "executable: " + info.Mode().String()
					case info.Mode().Perm()&0o400 == 0:
						got[name] = "unreadable by owner: " + info.Mode().String()
					default:
						got[name] = "readable regular file"
					}
				}
				want := map[string]string{
					".claude-plugin/marketplace.json":      "readable regular file",
					"plugin/.claude-plugin/plugin.json":    "readable regular file",
					"plugin/hooks/hooks.json":              "readable regular file",
					"plugin/hooks/session-start.sh":        "readable regular file",
					"plugin/skills/model-gateway/SKILL.md": "readable regular file",
				}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("asset modes (-want +got):\n%s", diff)
				}
			},
		},
		// Catches a skill registered under another name, a frontmatter block that is not
		// the file's first, and a missing, empty, comment-only or non-string description.
		// The reader is a presence check of a stated subset, not a YAML decoder: see
		// hookaTFrontmatter. The description's wording is not decided here.
		"success: skill frontmatter names the skill and has a description": {
			check: func(t *testing.T, root string) {
				name, description, err := hookaTFrontmatter(hookaTAsset(t, root, hookaTSkillPath))
				if err != nil {
					t.Fatalf("%s frontmatter: %v", hookaTSkillPath, err)
				}
				if name != "model-gateway" {
					t.Errorf("frontmatter name = %q, want %q; %s", name, "model-gateway", hookaTSubset)
				}
				if description == "" {
					t.Errorf("frontmatter description is empty or only a comment; %s", hookaTSubset)
				}
			},
		},
		// The frontmatter reader itself. Catches a reader that keeps a YAML comment as
		// part of a quoted value, rejects the comment, or mishandles a double-quoted
		// escape, a doubled single quote or a CRLF line end.
		"success: frontmatter reader accepts a quoted name with a trailing comment": {
			check: hookaTReaderRow("---\r\nname: \"model\\x2dgateway\" # registration\r\ndescription: 'Set up the gateway''s routing' # shown in the skill list\r\n---\r\nbody\r\n",
				"model-gateway", "Set up the gateway's routing", ""),
		},
		// Catches a reader that takes a comment for the description's value.
		"error: frontmatter reader refuses a comment-only description": {
			check: hookaTReaderRow("---\nname: model-gateway\ndescription: # to be written\n---\n", "model-gateway", "", ""),
		},
		// Catches a reader that silently joins or truncates a value continued on the next
		// line, which is outside the reader's subset and must say so.
		"error: frontmatter reader refuses a continued double-quoted description": {
			check: hookaTReaderRow("---\nname: model-gateway\ndescription: \"Set up the\n  gateway\"\n---\n", "", "", "write name and description as single-line scalars"),
		},
		// Catches a reader that takes YAML's null for the text "null".
		"error: frontmatter reader refuses a null description": {
			check: hookaTReaderRow("---\nname: model-gateway\ndescription: null\n---\n", "", "", "is not a string"),
		},
		// Catches a reader that takes a YAML number for text.
		"error: frontmatter reader refuses a numeric description": {
			check: hookaTReaderRow("---\nname: model-gateway\ndescription: 42\n---\n", "", "", "is not a string"),
		},
		// Catches a reader that stops looking for a continuation at a blank line.
		"error: frontmatter reader refuses a continuation after a blank line": {
			check: hookaTReaderRow("---\nname: model-gateway\ndescription: first\n\n  second\n---\n", "", "", "is continued"),
		},
		// Catches a reader that takes an unquoted hexadecimal value for text.
		"error: frontmatter reader refuses a plain hexadecimal description": {
			check: hookaTReaderRow("---\nname: model-gateway\ndescription: 0xffffffffffffffff\n---\n", "", "", "is not a string"),
		},
		// Catches a reader that refuses a quoted value because its text looks numeric.
		"success: frontmatter reader accepts a quoted hexadecimal description": {
			check: hookaTReaderRow("---\nname: model-gateway\ndescription: \"0xffffffffffffffff\"\n---\n", "model-gateway", "0xffffffffffffffff", ""),
		},
		"success: README gives a versioned checkout build, direct setup, and manual compatibility cleanup": {
			check: hookaTInstallDoc("README.md"),
		},
		"success: skill gives a versioned checkout build, direct setup, and manual compatibility cleanup": {
			check: hookaTInstallDoc(hookaTSkillPath),
		},
		// Catches a skill whose subsequent commands run through the Node launcher, PATH or an
		// unquoted home path instead of the quoted stable binary, or that leaves out a command
		// the contract's inventory names: login, start, status, doctor, env, pin and
		// context-window. A quoted, superseded example of the old launcher does not fail it.
		"success: skill runs its commands through the quoted stable binary": {
			check: func(t *testing.T, root string) {
				invoked := map[string]bool{}
				for _, command := range hookaTCommands(hookaTAsset(t, root, hookaTSkillPath)) {
					invoked[command[0]] = true
				}
				var missing []string
				for _, command := range []string{"login", "start", "status", "doctor", "env", "pin", "context-window"} {
					if !invoked[command] {
						missing = append(missing, command)
					}
				}
				if diff := gocmp.Diff([]string(nil), missing); diff != "" {
					t.Errorf("commands not run through %s; %s (-want +got):\n%s", hookaTStable, hookaTCommandSubset, diff)
				}
			},
		},
		// The following flags must belong to an env command of the stable binary, not
		// another command on the same line, a separate code span or a shell comment.
		"success: skill gives the scoped wiring and removal flags of env": {
			check: func(t *testing.T, root string) {
				flags := map[string]bool{}
				for _, command := range hookaTCommands(hookaTAsset(t, root, hookaTSkillPath)) {
					if command[0] == "env" {
						for _, flag := range command[1:] {
							flags[flag] = true
						}
					}
				}
				var missing []string
				for _, flag := range []string{"--write-project", "--write-user", "--remove"} {
					if !flags[flag] {
						missing = append(missing, flag)
					}
				}
				if diff := gocmp.Diff([]string(nil), missing); diff != "" {
					t.Errorf("env flags; %s (-want +got):\n%s", hookaTCommandSubset, diff)
				}
			},
		},
		// The word check itself: catches a check that credits flags written in a shell
		// comment after the command.
		"error: command check gives flags in a shell comment no credit": {
			check: func(t *testing.T, _ string) {
				got := hookaTCommands("```sh\n" + hookaTStable + " env --write-project # --write-user --remove\n```\n")
				if diff := gocmp.Diff([][]string{{"env", "--write-project"}}, got); diff != "" {
					t.Errorf("commands; %s (-want +got):\n%s", hookaTCommandSubset, diff)
				}
			},
		},
		"error: command check gives the old stable binary path no credit": {
			check: func(t *testing.T, _ string) {
				got := hookaTCommands("```sh\n" + `"$HOME/.claude/model-gateway/bin/model-gateway" env --write-project` + "\n```\n")
				if diff := gocmp.Diff([][]string(nil), got); diff != "" {
					t.Errorf("commands; %s (-want +got):\n%s", hookaTCommandSubset, diff)
				}
			},
		},
		// Catches a skill that describes the model listing as proxy CLI output rather than
		// the HTTP endpoint: /v1/models must be a complete word, or the complete path of an
		// HTTP URL word, after shell quoting is removed.
		"success: skill names the HTTP model listing endpoint": {
			check: func(t *testing.T, root string) {
				if !hookaTEndpoint(hookaTTokens(hookaTAsset(t, root, hookaTSkillPath))) {
					t.Errorf("SKILL.md lacks /v1/models as a word or as the path of an HTTP URL; %s", hookaTWordSubset)
				}
			},
		},
		// The word check itself: catches a check that compares the quoted word and so
		// misses curl "http://localhost/v1/models".
		"success: endpoint check accepts a quoted URL": {
			check: func(t *testing.T, _ string) {
				if !hookaTEndpoint(hookaTTokens(`curl "http://localhost/v1/models"` + "\n")) {
					t.Errorf(`curl "http://localhost/v1/models" was not accepted; %s`, hookaTWordSubset)
				}
			},
		},
		// Catches a skill document that omits OpenAI upstream-blocked entry triggers,
		// 401/403 vs 429 expiry and reset rules, or empty end_turn handling.
		"success: skill documents upstream-blocked status, reset rules, and empty end_turn": {
			check: func(t *testing.T, root string) {
				prose := hookaTAsset(t, root, hookaTSkillPath)
				clauses := []struct {
					label string
					re    *regexp.Regexp
				}{
					{
						label: "401/403/429 enters upstream-blocked",
						re:    regexp.MustCompile("An attributed OpenAI 401, 403, or 429 rejection enters\\s+`upstream-blocked`"),
					},
					{
						label: "401/403 reset rule",
						re:    regexp.MustCompile("A 401 or 403 stays until `setup` or a completed successful Codex\\s+response\\s+clears it"),
					},
					{
						label: "429 expiresAt sources",
						re:    regexp.MustCompile("A 429 block expires: `upstreamBlocked\\.expiresAt` comes from the 429's Retry-After,\\s+else claude-code-proxy's usage-limit reset header, else 60 seconds"),
					},
					{
						label: "429 auto-lift, early-lift, and re-latch",
						re:    regexp.MustCompile(`It lifts by itself then, or sooner on a completed successful Codex response,\s+and a later rejected request can latch it again`),
					},
					{
						label: "empty end_turn handling",
						re:    regexp.MustCompile("as an empty `end_turn`"),
					},
				}
				for _, c := range clauses {
					if !c.re.MatchString(prose) {
						t.Errorf("%s missing %s clause (want pattern /%s/)", hookaTSkillPath, c.label, c.re.String())
					}
				}
			},
		},
		// Catches drift between the plugin manifest and catalog.WrittenBy.
		"success: plugin manifest version matches catalog writer": {
			check: func(t *testing.T, root string) {
				version := hookaTManifestVersion(t, root)
				built := catalog.Build(t.Context(), []string{"claude-gpt-5.6-sol"}, catalog.Inputs{Version: version})
				if diff := gocmp.Diff(version, built.WrittenBy); diff != "" {
					t.Errorf("catalog.Build WrittenBy mismatch (-want +got):\n%s", diff)
				}
			},
		},
		// Catches a skill document that drops a Google AI command, a Google AI client variable or a model
		// id from its code. Only exact literals in code spans or fenced blocks are checked (the rules are on
		// hookaTSkillLiteralProblems); the prose around them is reviewed by a person.
		"success: skill names the Google AI commands, client variables and model ids in code": {
			check: func(t *testing.T, root string) {
				for _, problem := range hookaTSkillLiteralProblems(hookaTAsset(t, root, hookaTSkillPath)) {
					t.Errorf("%s: %s", hookaTSkillPath, problem)
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			tt.check(t, hookaTRoot)
		})
	}
}

func TestStableCommandExamples(t *testing.T) {
	sh := func(body string) string { return "```sh\n" + body + "\n```\n" }
	tests := map[string]struct {
		text string
		want [][]string
	}{
		"success: shell command first on its line and complete inline command": {
			text: sh("true\n"+hookaTStable+" start") + "Run `" + hookaTStable + " env --write-project` from the project.",
			want: [][]string{{"start"}, {"env", "--write-project"}},
		},
		"error: stable binary and start are operands of printf": {
			text: sh(`printf '%s\n' ` + hookaTStable + " start"),
		},
		"error: stable binary and env flag are operands of echo": {
			text: sh("echo " + hookaTStable + " env --write-project"),
		},
		"error: stable binary is an operand in an inline command": {
			text: "Run `echo " + hookaTStable + " env --write-project`.",
		},
		"error: inline command is split across two spans": {
			text: "Run `" + hookaTStable + "` then `start`.",
		},
		"error: shell-looking line is not inside shell code": {
			text: "```text\n" + hookaTStable + " start\n```\n\n" + hookaTStable + " start\n",
		},
		"error: stable binary is a continued operand": {
			text: sh(`printf '%s\n' \` + "\n" + hookaTStable + " start"),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if diff := gocmp.Diff(tt.want, hookaTCommands(tt.text)); diff != "" {
				t.Errorf("commands; %s (-want +got):\n%s", hookaTCommandSubset, diff)
			}
		})
	}
}

func TestCheckoutInstallExamples(t *testing.T) {
	const version = "9.8.7"
	build := hookaTBuildCommand(version)
	capture := "\n  " + hookaTCapture
	recipe := build + " &&" + capture
	setup := hookaTSetup + " setup"
	sh := func(body string) string { return "```sh\n" + body + "\n```\n\n" }
	wantBuildError := fmt.Sprintf("no versioned checkout build %q followed by && and %q on the next line in a closed sh fence", build, hookaTCapture)
	wantSetupError := fmt.Sprintf("no separate command %s after the path capture in a closed sh fence", setup)
	tests := map[string]struct {
		text, wantError string
	}{
		"success: setup in a later shell block": {
			text: sh(recipe) + "From the project:\n\n" + sh(setup),
		},
		"success: list-indented shell blocks with CRLF": {
			text: "1. Build from the checkout:\r\n\r\n   ```sh\r\n   " + build + " &&\r\n     " + hookaTCapture +
				"\r\n   ```\r\n\r\n   From the project:\r\n\r\n   ```sh\r\n   " + setup + "\r\n   ```\r\n",
		},
		"error: setup as arguments of go build": {
			text: sh(build+" "+setup+" &&"+capture) + sh(setup), wantError: wantBuildError,
		},
		"error: setup after a closing code span": {
			text: sh(recipe) + "From the `project` " + setup + "\n", wantError: wantSetupError,
		},
		"error: setup before the path capture": {
			text: sh(setup) + sh(recipe), wantError: wantSetupError,
		},
		"error: path capture not conditional on a successful build": {
			text: sh(build+capture) + sh(setup), wantError: wantBuildError,
		},
		"error: build version differs from the manifest": {
			text: sh(strings.Replace(recipe, version, version+"0", 1)) + sh(setup), wantError: wantBuildError,
		},
		"error: tagged install instead of a checkout build": {
			text: sh("go install github.com/zchee/claude-model-gateway@v"+version) + sh(setup), wantError: wantBuildError,
		},
		"error: build in a non-shell block": {
			text: "```text\n" + recipe + "\n```\n\n" + sh(setup), wantError: wantBuildError,
		},
		"error: setup on its own line in prose": {
			text: sh(recipe) + "From the project:\n" + setup + "\n", wantError: wantSetupError,
		},
		"error: setup continued from another command": {
			text: sh(recipe) + sh(`printf '%s\n' \`+"\n"+setup), wantError: wantSetupError,
		},
		"error: setup invokes a bare executable": {
			text: sh(recipe) + sh("claude-model-gateway setup"), wantError: wantSetupError,
		},
		"error: setup fence is not closed": {
			text: sh(recipe) + "```sh\n" + setup + "\n", wantError: wantSetupError,
		},
		"error: setup fence is commented out": {
			text: sh(recipe) + "<!--\n" + sh(setup) + "-->\n", wantError: wantSetupError,
		},
		"error: setup fence is literal text in another fence": {
			text: sh(recipe) + "````text\n" + sh(setup) + "````\n", wantError: wantSetupError,
		},
		"error: setup would be paired with two checkout builds": {
			text:      sh(recipe) + "Alternatively:\n\n" + sh(recipe) + sh(setup),
			wantError: "multiple versioned checkout builds before " + setup,
		},
		"success: literal comment opener in a code span": {
			text: "The literal marker is `<!--`.\n\n" + sh(recipe) + sh(setup),
		},
		"error: setup is inside a second comment opened on the same line": {
			text: sh(recipe) + "<!-- first --> <!--\n" + sh(setup) + "-->\n", wantError: wantSetupError,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var gotError string
			if err := hookaTInstallCommands(tt.text, version); err != nil {
				gotError = err.Error()
			}
			if diff := gocmp.Diff(tt.wantError, gotError); diff != "" {
				t.Errorf("install check error (-want +got):\n%s", diff)
			}
		})
	}
}

func TestShadowInspectorAssets(t *testing.T) {
	tests := map[string]struct{ path, heading string }{
		"success: README describes inspection without shadow serving":        {"README.md", "Shadow Mode"},
		"success: shipped skill describes inspection without shadow serving": {hookaTSkillPath, "Removed or not supported"},
	}
	const inspectorAction = `(?:\s+|\s*[:—–]\s*)(?:(?:only|to)\s+)?`
	checks := []struct {
		label   string
		pattern *regexp.Regexp
	}{
		{"shadow serving unavailable in this version", regexp.MustCompile(`\b(?:shadow (?:mode )?serving|serving in shadow mode)\b.{0,80}\b(?:not available|unavailable|not supported|unsupported|disabled|not enabled)\b.{0,80}\b(?:this|current) (?:version|release)\b|\b(?:this|the current) (?:version|release)\b.{0,80}\b(?:does not (?:support|allow|enable)|has no)\b.{0,80}\b(?:shadow (?:mode )?serving|serving in shadow mode)\b`)},
		{"preflight validates or lists prospective resources", regexp.MustCompile(`\bshadow preflight\b` + inspectorAction + `\b(?:validat\w*|check\w*|list\w*|print\w*|inspect\w*|show\w*)\b.{0,100}\b(?:inventor\w*|resource\w*|isolat\w*|bind\w*|path\w*)\b|\b(?:validat\w*|check\w*|list\w*|print\w*|inspect\w*|show\w*)\b.{0,100}\b(?:inventor\w*|resource\w*|isolat\w*|bind\w*|path\w*)\b.{0,80}\b(?:use|run|with|via) (?:model-gateway )?shadow preflight\b`)},
		{"report evaluates recorded evidence", regexp.MustCompile(`\bshadow report\b` + inspectorAction + `\b(?:evaluat\w*|read\w*|inspect\w*|summari[sz]\w*|report\w*|check\w*|show\w*|print\w*|pass/fail)\b.{0,100}\b(?:evidence|record\w*|logs?|soak)\b|\b(?:evaluat\w*|read\w*|inspect\w*|summari[sz]\w*|report\w*|check\w*|show\w*|print\w*)\b.{0,100}\b(?:evidence|record\w*|logs?|soak)\b.{0,80}\b(?:use|run|with|via) (?:model-gateway )?shadow report\b`)},
	}
	const (
		verb        = `(?:serve-shim|serve-worker|stop|status|doctor)`
		command     = verb + `(?: --json)?`
		commandList = command + `(?:(?:,\s*(?:and |or )?| (?:and|or) )` + command + `)*`
		invoke      = `(?:run|use|execute|invoke)\s+(?:\S*model-gateway["']?\s+)?` + verb + `\b`
		shadowScope = `(?:in|under|with) shadow mode(?: enabled)?`
	)
	// Split prose clauses after folding wrapped lines, without splitting paths such as soak.jsonl.
	clauseBreak := regexp.MustCompile(`[.!?;]\s+|\s+(?:but|whereas|however)\s+`)
	blockBreak := regexp.MustCompile(`\n[ \t]*(?:\n|[-*][ \t]+)`)
	separator := regexp.MustCompile(`,\s*(?:and |or )?| (?:and|or) `)
	negatedDenial := regexp.MustCompile(`\b(?:does not|do not|never)\s+(?:refuse|reject|disallow)\s+` + commandList + `\b`)
	denials := []*regexp.Regexp{
		regexp.MustCompile(`\b(?:refus(?:e[sd]?|ing)|reject(?:s|ed|ing)?|disallow(?:s|ed|ing)?|(?:does|do) not (?:allow|support|accept)|not available(?: for)?)(?:\s+|\s*:\s*)(?:(?:the|following|commands?)\s+)*:?\s*(` + commandList + `)\b`),
		regexp.MustCompile(`\b(` + commandList + `)\b\s+(?:(?:commands?|in shadow mode)\s+)?(?:is|are|will be)\s+(?:always\s+)?(?:refused|rejected|disallowed|unavailable|disabled|not (?:allowed|supported|available|accepted))\b`),
	}
	shadowAdvice := regexp.MustCompile(`\b` + shadowScope + `\s*,?\s*(?:you (?:can|should) )?` + invoke + `|(?:^|[;,]\s*)(?:you (?:can|should) )?` + invoke + `[^.;]*\b` + shadowScope + `\b`)
	shellAdvice := regexp.MustCompile(`(?m)^\s*(?:export )?model_gateway_shadow=1[ \t;\n]+(?:\S*model-gateway["']?\s+)?` + verb + `\b`)
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			raw := hookaTAsset(t, hookaTRoot, tt.path)
			_, section, found := strings.Cut(raw, "\n## "+tt.heading+"\n")
			if !found {
				t.Fatalf("%s: no %q section", tt.path, tt.heading)
			}
			section, _, _ = strings.Cut(section, "\n## ")
			plain := strings.NewReplacer("`", "", "**", "").Replace(strings.ToLower(section))
			var clauses []string
			refused := make(map[string]bool)
			for _, block := range blockBreak.Split(plain, -1) {
				prose := strings.Join(strings.Fields(block), " ")
				parts := clauseBreak.Split(prose, -1)
				clauses = append(clauses, parts...)
				for _, clause := range parts {
					if negatedDenial.MatchString(clause) {
						t.Errorf("%s %q: contradicts shadow refusal: %q", tt.path, tt.heading, clause)
						continue
					}
					if tt.heading != "Shadow Mode" && !strings.Contains(prose, "shadow") {
						continue // Ordinary command notes in the skill do not describe shadow mode.
					}
					for _, denial := range denials {
						for _, match := range denial.FindAllStringSubmatch(clause, -1) {
							for _, name := range separator.Split(match[1], -1) {
								refused[name] = true
							}
						}
					}
				}
			}
			for _, check := range checks {
				if !slices.ContainsFunc(clauses, check.pattern.MatchString) {
					t.Errorf("%s %q: missing %s", tt.path, tt.heading, check.label)
				}
			}
			for _, verb := range []string{"serve-shim", "serve-worker", "stop", "status", "doctor"} {
				if !refused[verb] {
					t.Errorf("%s %q: no explicit shadow refusal for %q", tt.path, tt.heading, verb)
				}
			}
			for _, clause := range clauses {
				if command := shadowAdvice.FindString(strings.TrimSpace(clause)); command != "" {
					t.Errorf("%s %q: recommends a refused command in shadow mode: %q", tt.path, tt.heading, command)
				}
			}
			if command := shellAdvice.FindString(plain); command != "" {
				t.Errorf("%s %q: invokes a refused command in shadow mode: %q", tt.path, tt.heading, strings.TrimSpace(command))
			}
		})
	}
}

// hookaTSkillPath is the plugin's skill file, relative to the repository root.
const hookaTSkillPath = "plugin/skills/model-gateway/SKILL.md"

// hookaTAsset reads the asset at the slash-separated path below root. An absent asset
// fails the row with its name, because the plugin implementation adds the asset files.
func hookaTAsset(t *testing.T, root, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(name)))
	if errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing asset %s", name)
	}
	if err != nil {
		t.Fatalf("read asset %s: %v", name, err)
	}
	return string(data)
}

// hookaTManifestVersion reads the nonempty release version from the plugin manifest.
func hookaTManifestVersion(t *testing.T, root string) string {
	t.Helper()
	rawManifest := hookaTAsset(t, root, "plugin/.claude-plugin/plugin.json")
	var manifest struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal([]byte(rawManifest), &manifest); err != nil {
		t.Fatalf("parse plugin manifest: %v", err)
	}
	if manifest.Version == "" {
		t.Fatalf("plugin manifest version is empty")
	}
	return manifest.Version
}

// hookaTExact returns a check that the asset at the slash-separated path holds exactly want.
func hookaTExact(name, want string) func(*testing.T, string) {
	return func(t *testing.T, root string) {
		if diff := gocmp.Diff(want, hookaTAsset(t, root, name)); diff != "" {
			t.Errorf("%s bytes (-want +got):\n%s", name, diff)
		}
	}
}

// hookaTMember is one top-level member of a JSON object as written: its name and value bytes.
type hookaTMember struct{ Name, Value string }

// hookaTManifestProblems checks a JSON object file: its leading members are exactly pinned,
// compared by their name and value bytes as written and in that order; every later member has
// one of the free names, also as written; no name repeats; and the file is framed as the
// repository writes JSON: its own two-space rendering with one element per line and a space after
// each colon, then one LF, with no byte-order mark. It returns each problem found.
func hookaTManifestProblems(raw string, pinned []hookaTMember, free ...string) []string {
	var problems []string
	if strings.HasPrefix(raw, "\xef\xbb\xbf") {
		problems = append(problems, "the file starts with a byte-order mark")
	}
	body, final := strings.CutSuffix(raw, "\n")
	if !final {
		problems = append(problems, "the file does not end in an LF")
	}
	rendered := jsontext.Value(body)
	if err := rendered.Indent(jsontext.WithIndent("  "), jsontext.SpaceAfterColon(true)); err != nil {
		return append(problems, "the file is not one JSON value: "+err.Error())
	}
	if diff := gocmp.Diff(strings.TrimRight(string(rendered), "\n"), body); diff != "" {
		problems = append(problems, "framing against its two-space rendering (-want +got):\n"+diff)
	}
	dec := jsontext.NewDecoder(strings.NewReader(body))
	if tok, err := dec.ReadToken(); err != nil || tok.Kind() != '{' {
		return append(problems, fmt.Sprintf("the file is not a JSON object: %v", err))
	}
	var members []hookaTMember
	for dec.PeekKind() != '}' {
		// ReadValue returns an object name as written, escapes included.
		key, err := dec.ReadValue()
		if err != nil {
			return append(problems, "member name: "+err.Error())
		}
		name := string(key)
		value, err := dec.ReadValue()
		if err != nil {
			return append(problems, "member "+name+": "+err.Error())
		}
		members = append(members, hookaTMember{Name: name, Value: string(value)})
	}
	head := members[:min(len(pinned), len(members))]
	if diff := gocmp.Diff(pinned, head); diff != "" {
		problems = append(problems, "leading members as written (-want +got):\n"+diff)
	}
	for _, m := range members[len(head):] {
		if !slices.Contains(free, m.Name) {
			problems = append(problems, fmt.Sprintf("member %s after the pinned ones is not one of %v", m.Name, free))
		}
	}
	return problems
}

// hookaTToken is one shell word of a skill file, or a boundary between words: a line
// end ("\n"), the opening ("code-open") or closing ("code-close") backtick of a
// Markdown code span, or a run of the shell operators ;&|()<> (its text).
type hookaTToken struct {
	word, boundary string
}

// hookaTTokens splits text into words and boundaries, not full shell syntax.
// At the start of a word, # discards the rest of the line. Newlines, backticks
// and runs of shell operators are boundaries.
// Punctuation stays inside its word, so "setup." is not "setup", and a double-quoted
// part, quotes included, stays inside its word. A single quote is taken literally,
// because prose uses it as an apostrophe.
func hookaTTokens(text string) []hookaTToken {
	var tokens []hookaTToken
	var word strings.Builder
	spanOpen := false
	end := func() {
		if word.Len() > 0 {
			tokens = append(tokens, hookaTToken{word: word.String()})
			word.Reset()
		}
	}
	for i := 0; i < len(text); i++ {
		switch c := text[i]; {
		case c == '#' && word.Len() == 0:
			if newline := strings.IndexByte(text[i:], '\n'); newline >= 0 {
				i += newline - 1
			} else {
				i = len(text)
			}
		case c == '\n':
			end()
			tokens = append(tokens, hookaTToken{boundary: "\n"})
			spanOpen = false
		case c == '`':
			end()
			if spanOpen {
				tokens = append(tokens, hookaTToken{boundary: "code-close"})
			} else {
				tokens = append(tokens, hookaTToken{boundary: "code-open"})
			}
			spanOpen = !spanOpen
		case strings.IndexByte(";&|()<>", c) >= 0:
			end()
			run := i + 1
			for run < len(text) && strings.IndexByte(";&|()<>", text[run]) >= 0 {
				run++
			}
			tokens = append(tokens, hookaTToken{boundary: text[i:run]})
			i = run - 1
		case c == ' ' || c == '\t' || c == '\r':
			end()
		case c == '"':
			closing := strings.IndexAny(text[i+1:], "\"\n")
			if closing < 0 || text[i+1+closing] != '"' {
				word.WriteByte(c)
				continue
			}
			word.WriteString(text[i : i+2+closing])
			i += 1 + closing
		default:
			word.WriteByte(c)
		}
	}
	end()
	return tokens
}

// hookaTWordSubset is the word reader's subset, named in every endpoint failure.
const hookaTWordSubset = "the word reader discards # comments at the start of a word and compares the endpoint after removing shell quotes"

const (
	hookaTCapture = `GATEWAY_BIN="$PWD/claude-model-gateway"`
	hookaTSetup   = `"$GATEWAY_BIN"`
)

// hookaTBuildCommand returns the checkout build with the release version set for setup.
func hookaTBuildCommand(version string) string {
	return `go build -ldflags='-X github.com/zchee/claude-model-gateway/internal/cli/version.releaseVersion=` + version + `' -o ./claude-model-gateway .`
}

// hookaTInstallCommands checks for one guarded checkout build and a later standalone
// setup.
func hookaTInstallCommands(text, version string) error {
	build := hookaTBuildCommand(version)
	recipe := []string{build + " &&", hookaTCapture}
	setup := hookaTSetup + " setup"
	var haveBuild bool
	for part := range hookaTDocExamples(text) {
		switch {
		case slices.Equal(part.shell, recipe):
			if haveBuild {
				return fmt.Errorf("multiple versioned checkout builds before %s", setup)
			}
			haveBuild = true
		case haveBuild && slices.Equal(part.shell, []string{setup}):
			return nil
		}
	}
	if !haveBuild {
		return fmt.Errorf("no versioned checkout build %q followed by && and %q on the next line in a closed sh fence", build, hookaTCapture)
	}
	return fmt.Errorf("no separate command %s after the path capture in a closed sh fence", setup)
}

// hookaTDocExample is one visible same-line code span or closed sh block.
// A shell body is only kept until the next item is read.
type hookaTDocExample struct {
	span  string
	shell []string
}

// hookaTDocExamples reads the documents' fence style (three backticks, zero to
// three spaces of indentation, LF or CRLF), not general Markdown syntax.
func hookaTDocExamples(text string) iter.Seq[hookaTDocExample] {
	return func(yield func(hookaTDocExample) bool) {
		fenceLine := regexp.MustCompile("^( {0,3})(`{3,}|~{3,})(.*)$")
		var fence, indent string
		var block []string
		var shell, inComment bool
		for line := range strings.SplitSeq(text, "\n") {
			line = strings.TrimSuffix(line, "\r")
			if fence == "" {
				if !inComment {
					if m := fenceLine.FindStringSubmatch(line); m != nil && (m[2][0] != '`' || !strings.Contains(m[3], "`")) {
						indent, fence = m[1], m[2]
						shell = fence == "```" && strings.TrimRight(m[3], " \t") == "sh"
						block = block[:0]
						continue
					}
				}
				for _, span := range hookaTDocSpans(line, &inComment) {
					if !yield(hookaTDocExample{span: span}) {
						return
					}
				}
				continue
			}
			if m := fenceLine.FindStringSubmatch(line); m != nil && strings.HasPrefix(m[2], fence) && strings.Trim(m[3], " \t") == "" {
				if shell && m[1] == indent && !yield(hookaTDocExample{shell: block}) {
					return
				}
				fence = ""
				continue
			}
			if shell {
				body, ok := strings.CutPrefix(line, indent)
				if !ok {
					shell = false
				}
				block = append(block, strings.Trim(body, " \t"))
			}
		}
	}
}

// hookaTDocSpans pairs equal-length backtick runs on one line and tracks HTML
// comments outside the spans across lines. Backtick delimiters outside spans
// must not be escaped.
func hookaTDocSpans(line string, inComment *bool) []string {
	var spans []string
	for line != "" {
		if *inComment {
			_, rest, closed := strings.Cut(line, "-->")
			*inComment = !closed
			line = rest
			continue
		}
		start := strings.IndexAny(line, "<`")
		if start < 0 {
			break
		}
		line = line[start:]
		if rest, open := strings.CutPrefix(line, "<!--"); open {
			*inComment, line = true, rest
			continue
		}
		if line[0] != '`' {
			line = line[1:]
			continue
		}
		rest := strings.TrimLeft(line, "`")
		width := len(line) - len(rest)
		line = rest
		for next := strings.IndexByte(rest, '`'); next >= 0; next = strings.IndexByte(rest, '`') {
			after := strings.TrimLeft(rest[next:], "`")
			if len(rest)-next-len(after) == width {
				spans = append(spans, strings.TrimSpace(line[:len(line)-len(rest)+next]))
				line = after
				break
			}
			rest = after
		}
	}
	return spans
}

// hookaTInstallDoc checks the checkout recipe, the direct upgrade command, and manual cleanup guidance.
func hookaTInstallDoc(name string) func(*testing.T, string) {
	return func(t *testing.T, root string) {
		text := hookaTAsset(t, root, name)
		if err := hookaTInstallCommands(text, hookaTManifestVersion(t, root)); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		folded := strings.ToLower(strings.Join(strings.Fields(text), " "))
		for _, passage := range []string{
			"`setup --preserve-wiring`",
			"`~/.claude/toolshed/registry/model-gateway.json`",
			"read-only installation eligibility check",
			"nothing deletes them automatically",
			"no settings file names",
		} {
			if !strings.Contains(folded, passage) {
				t.Errorf("%s: missing operator guidance %q", name, passage)
			}
		}
	}
}

// hookaTCommandSubset describes where the stable invocations must be written.
const hookaTCommandSubset = "put the quoted binary first on a command line in a closed sh fence, or give the complete command in one inline code span"

// hookaTCommands collects stable-binary invocations in the document's examples.
func hookaTCommands(text string) [][]string {
	var commands [][]string
	add := func(line string, inline bool) {
		tokens := hookaTTokens(line)
		if len(tokens) < 2 || tokens[0].word != hookaTStable || tokens[1].boundary != "" {
			return
		}
		command := []string{tokens[1].word}
		for _, argument := range tokens[2:] {
			if argument.boundary != "" || argument.word == hookaTStable {
				if inline {
					return // Require the entire span to be one command.
				}
				break
			}
			command = append(command, argument.word)
		}
		commands = append(commands, command)
	}
	for part := range hookaTDocExamples(text) {
		if part.span != "" {
			add(part.span, true)
		}
		// This check reads physical shell lines, not shell syntax. A line ending in a
		// backslash and the next line are not counted. Do not put examples in
		// here-documents or multiline quoted strings.
		continued := false
		for _, line := range part.shell {
			nextContinued := strings.HasSuffix(line, `\`)
			if !continued && !nextContinued {
				add(line, false)
			}
			continued = nextContinued
		}
	}
	return commands
}

// hookaTEndpoint reports whether a word, after its shell quotes are removed, is
// /v1/models or an http or https URL with a host whose path is exactly /v1/models.
func hookaTEndpoint(tokens []hookaTToken) bool {
	unquote := strings.NewReplacer(`"`, "", `'`, "")
	for _, token := range tokens {
		word := unquote.Replace(token.word)
		if token.boundary != "" || word == "" {
			continue
		}
		if word == "/v1/models" {
			return true
		}
		if u, err := url.Parse(word); err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" && u.Path == "/v1/models" {
			return true
		}
	}
	return false
}

// hookaTReaderRow returns a check of hookaTFrontmatter on a literal skill: it must
// return wantName and wantDescription, or an error containing wantErr when set.
func hookaTReaderRow(skill, wantName, wantDescription, wantErr string) func(*testing.T, string) {
	return func(t *testing.T, _ string) {
		name, description, err := hookaTFrontmatter(skill)
		if wantErr != "" {
			if err == nil || !strings.Contains(err.Error(), wantErr) || !strings.Contains(err.Error(), hookaTSubset) {
				t.Errorf("error = %v, want one containing %q and the subset hint %q", err, wantErr, hookaTSubset)
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if diff := gocmp.Diff([]string{wantName, wantDescription}, []string{name, description}); diff != "" {
			t.Errorf("name and description; %s (-want +got):\n%s", hookaTSubset, diff)
		}
	}
}

// hookaTSubset is the frontmatter reader's subset, named in every failure of its checks.
const hookaTSubset = "write name and description as single-line scalars: plain, 'single-quoted' or \"double-quoted\", each optionally followed by a # comment, in a first block between --- lines (LF or CRLF); an indented line with content after a key, before the next key and across blank or comment-only lines, is a continuation and is refused; a plain value that begins with a digit, +, - or ., or is null, ~, true, false, yes, no, on or off in any case, is not a string and is refused, so quote it"

// hookaTFrontmatter is a presence check of a skill's frontmatter, not a YAML decoder.
// It returns the name and description, "" for an empty or comment-only value. Every
// failure names its subset, hookaTSubset: write name and description as single-line
// scalars: plain, 'single-quoted' or "double-quoted", each optionally followed by a #
// comment, in a first block between --- lines (LF or CRLF); an indented line with
// content after a key, before the next key and across blank or comment-only lines, is
// a continuation and is refused; a plain value that begins with a digit, +, - or ., or
// is null, ~, true, false, yes, no, on or off in any case, is not a string and is
// refused, so quote it.
func hookaTFrontmatter(skill string) (name, description string, err error) {
	lines := strings.Split(skill, "\n")
	for i := range lines {
		lines[i] = strings.TrimSuffix(lines[i], "\r")
	}
	if lines[0] != "---" {
		return "", "", fmt.Errorf("the file does not begin with a --- line; %s", hookaTSubset)
	}
	closing := slices.Index(lines[1:], "---")
	if closing < 0 {
		return "", "", fmt.Errorf("the frontmatter block has no closing --- line; %s", hookaTSubset)
	}
	block := lines[1 : 1+closing]
	for i, line := range block {
		key, value, ok := strings.Cut(line, ":")
		if !ok || (key != "name" && key != "description") || (value != "" && value[0] != ' ' && value[0] != '\t') {
			continue
		}
		for _, next := range block[i+1:] {
			content := strings.TrimSpace(next)
			if content == "" || content[0] == '#' {
				continue
			}
			if next[0] != ' ' && next[0] != '\t' {
				break
			}
			return "", "", fmt.Errorf("%s is continued on a later line; %s", key, hookaTSubset)
		}
		text, err := hookaTScalar(strings.TrimSpace(value))
		if err != nil {
			return "", "", fmt.Errorf("%s: %w; %s", key, err, hookaTSubset)
		}
		if key == "name" {
			name = text
		} else {
			description = text
		}
	}
	return name, description, nil
}

// hookaTUncomment removes a plain scalar's comment: a # at the start or after a blank.
func hookaTUncomment(value string) string {
	for i := 0; i < len(value); i++ {
		if value[i] == '#' && (i == 0 || value[i-1] == ' ' || value[i-1] == '\t') {
			return strings.TrimSpace(value[:i])
		}
	}
	return strings.TrimSpace(value)
}

// hookaTScalar returns a one-line scalar's text. Only a # comment may follow a closing
// quote. A single-quoted scalar turns each doubled quote into one; a double-quoted one
// decodes YAML's backslash escapes. A plain scalar loses its comment and must resolve to
// a string; a block scalar indicator is outside the one-line subset.
func hookaTScalar(value string) (string, error) {
	var text, rest string
	switch {
	case strings.HasPrefix(value, `"`):
		var b strings.Builder
		i := 1
		for ; i < len(value) && value[i] != '"'; i++ {
			if value[i] != '\\' {
				b.WriteByte(value[i])
				continue
			}
			if i+1 >= len(value) {
				return "", fmt.Errorf("unterminated escape in %s", value)
			}
			i++
			if size, ok := map[byte]int{'x': 2, 'u': 4, 'U': 8}[value[i]]; ok {
				if i+size >= len(value) {
					return "", fmt.Errorf("short escape in %s", value)
				}
				code, err := strconv.ParseUint(value[i+1:i+1+size], 16, 32)
				if err != nil {
					return "", fmt.Errorf("escape in %s: %w", value, err)
				}
				b.WriteRune(rune(code))
				i += size
				continue
			}
			decoded, ok := map[byte]string{
				'0': "\x00", 'a': "\a", 'b': "\b", 't': "\t", '\t': "\t", 'n': "\n", 'v': "\v", 'f': "\f",
				'r': "\r", 'e': "\x1b", ' ': " ", '"': `"`, '/': "/", '\\': `\`, 'N': "\u0085", '_': " ",
				'L': " ", 'P': " ",
			}[value[i]]
			if !ok {
				return "", fmt.Errorf("unknown escape \\%c in %s", value[i], value)
			}
			b.WriteString(decoded)
		}
		if i >= len(value) {
			return "", fmt.Errorf("unterminated double-quoted scalar %s", value)
		}
		text, rest = b.String(), value[i+1:]
	case strings.HasPrefix(value, "'"):
		var b strings.Builder
		i := 1
		for ; i < len(value); i++ {
			if value[i] == '\'' {
				if i+1 < len(value) && value[i+1] == '\'' {
					b.WriteByte('\'')
					i++
					continue
				}
				break
			}
			b.WriteByte(value[i])
		}
		if i >= len(value) {
			return "", fmt.Errorf("unterminated single-quoted scalar %s", value)
		}
		text, rest = b.String(), value[i+1:]
	default:
		plain := hookaTUncomment(value)
		if plain != "" && (plain[0] == '|' || plain[0] == '>') {
			return "", fmt.Errorf("block scalar %s", value)
		}
		if hookaTNotString(plain) {
			return "", fmt.Errorf("plain value %s is not a string", plain)
		}
		return plain, nil
	}
	// Only a comment may follow the closing quote, and it needs a blank before its #.
	if comment := strings.TrimLeft(rest, " \t"); comment != "" && (comment[0] != '#' || len(comment) == len(rest)) {
		return "", fmt.Errorf("text after a quoted scalar: %s", value)
	}
	return text, nil
}

// hookaTNotString reports whether a nonempty plain scalar is outside the string subset:
// it begins with a digit, +, - or ., or is null, ~ or a boolean word in any case.
func hookaTNotString(plain string) bool {
	if plain == "" {
		return false
	}
	if strings.IndexByte("0123456789+-.", plain[0]) >= 0 {
		return true
	}
	switch strings.ToLower(plain) {
	case "null", "~", "true", "false", "yes", "no", "on", "off":
		return true
	}
	return false
}
