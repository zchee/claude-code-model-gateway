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

//go:build darwin && process

package gatewaytest

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// A private PATH forwards only these exact invocations. In particular, validating just the
// Perl command name or arguments would still let an arbitrary Perl program run.
const venueLstatWrapper = `#!/bin/bash
program='
        my @s = lstat($ARGV[0]);
        if (@s) { print S_ISREG($s[2]) ? "regular" : "other" }
        elsif ($! == ENOENT) { print "absent" } else { exit 1 }
    '
if [[ $# == 5 && $1 == -MFcntl=:mode && $2 == -MErrno=ENOENT && $3 == -e && $4 == "$program" ]]; then
    case "$5" in
        "$HOME/.model-gateway-test-venue"|"$HOME/.claude/model-gateway"|"$HOME/.claude/claude-model-gateway")
            printf 'lstat %s\n' "${5#"$HOME/"}" >> "$VENUE_TRACE"
            if [[ "$5" == "$VENUE_FAIL_PATH" ]]; then exit 1; fi
            exec /usr/bin/perl "$@" ;;
    esac
fi
printf 'unexpected perl invocation\n' >> "$VENUE_TRACE"
printf 'venue fixture: unexpected perl invocation\n' >&2
exit 99
`

const venueUnameWrapper = `#!/bin/bash
if [[ $# == 1 && $1 == -s ]]; then
    printf 'uname -s\n' >> "$VENUE_TRACE"
    exec /usr/bin/uname -s
fi
printf 'unexpected uname invocation\n' >> "$VENUE_TRACE"
printf 'venue fixture: unexpected uname invocation\n' >&2
exit 99
`

const venueShellRunner = `
unexpected() {
    printf 'unexpected %s\n' "$1" >> "$VENUE_TRACE"
    printf 'venue fixture: unexpected %s\n' "$1" >&2
    exit 99
}
set -Eeuo pipefail
audit_command() {
    local IFS=$' \t\n' command_text=$1 word name value i depth=0 odd=0 in_assignment=0 backtick=$'\x60'
    local -a words
    read -r -a words <<< "$command_text"
    for word in "${words[@]}"; do
        if ((in_assignment)); then
            value=$word
        elif [[ $word == *=* ]]; then
            name=${word%%=*}
            case $name in
                ''|[0-9]*|*[!a-zA-Z0-9_]*) ;;
                *) value=${word#*=}; depth=0; odd=0; in_assignment=1 ;;
            esac
        fi
        if ((in_assignment)); then
            # Consume continuation words of this assignment, not substitutions in later arguments.
            for ((i = 0; i < ${#value}; i++)); do
                case ${value:i:1} in
                    '(') depth=$((depth + 1)) ;;
                    ')') depth=$((depth - 1)) ;;
                    '"'|"'"|"$backtick") odd=$((1 - odd)) ;;
                esac
            done
            ((depth > 0 || odd)) || in_assignment=0
            continue
        fi
        case $word in
            '[['|'(('*) ;;
            */*) printf 'unexpected path: %s\n' "$word" >> "$VENUE_TRACE" ;;
            *)
                case $(type -t -- "$word" 2>/dev/null) in
                    keyword|builtin|function|file) ;;
                    *) printf 'unexpected lookup: %s\n' "$word" >> "$VENUE_TRACE" ;;
                esac ;;
        esac
        return 0
    done
    if ((in_assignment)); then
        printf 'unclassified command: %s\n' "$command_text" >> "$VENUE_TRACE"
    fi
}
set -o functrace
trap 'audit_command "$BASH_COMMAND"' DEBUG
if [[ -n $3 ]]; then
    venue_fixture() {
        case $1 in
            condition) if venue_fixture_missing 2>/dev/null; then :; fi ;;
            substitution) ignored=$(venue_fixture_missing 2>/dev/null) || true ;;
            absolute) /usr/bin/true ;;
            prefix) VENUE_FIXTURE=1 venue_fixture_missing "$(printf x)" 2>/dev/null || true ;;
        esac
    }
    venue_fixture "$3"
    exit 0
fi
# On system Bash, the inherited DEBUG trap calls a function and leaves
# ${BASH_SOURCE[0]} unset during source. Let the guard's direct-execution
# tests evaluate to false instead of aborting on that unset value.
set +u
source "$1"
set -u
venue_home() { unexpected 'account-home lookup'; }
venue_attest() { unexpected 'attestation write'; }
darwin_busy_port() {
    [[ $# == 2 && $1 == 18764 && $2 == 18765 ]] || unexpected 'listener arguments'
    printf 'ports %s\n' "$*" >> "$VENUE_TRACE"
    case "$VENUE_LISTENER" in
        0|18764|18765) printf '%s\n' "$VENUE_LISTENER" ;;
        error) return 1 ;;
        *) unexpected 'listener fixture' ;;
    esac
}
venue_require "$2"
`

func TestShellVenueRejectsEitherGatewayHome(t *testing.T) {
	script, err := filepath.Abs("../../hack/venue-check")
	if err != nil {
		t.Fatal(err)
	}
	const (
		legacy       = "model-gateway"
		goHome       = "claude-model-gateway"
		present      = "gateway state present"
		unknownState = "cannot inspect gateway state"
	)
	tests := map[string]struct {
		leaf, kind, marker, probe string
		fixture, auditRecord      string
		want                      string
		stats                     int
	}{
		"success: both absent":                       {probe: "0", stats: 3},
		"success: audit records conditional lookup":  {fixture: "condition", auditRecord: "unexpected lookup: venue_fixture_missing"},
		"success: audit records substitution lookup": {fixture: "substitution", auditRecord: "unexpected lookup: venue_fixture_missing"},
		"success: audit records absolute path":       {fixture: "absolute", auditRecord: "unexpected path: /usr/bin/true"},
		"success: audit records outer command":       {fixture: "prefix", auditRecord: "unexpected lookup: venue_fixture_missing"},
		"error: legacy directory":                    {leaf: legacy, kind: "directory", want: present, stats: 2},
		"error: Go directory":                        {leaf: goHome, kind: "directory", want: present, stats: 3},
		"error: legacy regular file":                 {leaf: legacy, kind: "regular", want: present, stats: 2},
		"error: Go regular file":                     {leaf: goHome, kind: "regular", want: present, stats: 3},
		"error: legacy dangling link":                {leaf: legacy, kind: "dangling", want: present, stats: 2},
		"error: Go dangling link":                    {leaf: goHome, kind: "dangling", want: present, stats: 3},
		"error: legacy lstat helper fails":           {leaf: legacy, kind: "denied", want: unknownState, stats: 2},
		"error: Go lstat helper fails":               {leaf: goHome, kind: "denied", want: unknownState, stats: 3},
		"error: lstat encounters a config link loop": {kind: "loop", want: unknownState, stats: 2},
		"error: marker absent":                       {marker: "absent", want: "attestation missing", stats: 1},
		"error: marker not regular":                  {marker: "directory", want: "attestation is not a regular file", stats: 1},
		"error: public port busy":                    {probe: "18764", want: "TCP port 18764 has a listener", stats: 3},
		"error: proxy port busy":                     {probe: "18765", want: "TCP port 18765 has a listener", stats: 3},
		"error: listener observation fails":          {probe: "error", want: "cannot inspect TCP port 18764", stats: 3},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			home, bin := filepath.Join(root, "home"), filepath.Join(root, "wrappers")
			for _, dir := range []string{home, bin} {
				if err := os.Mkdir(dir, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			for name, wrapper := range map[string]string{"perl": venueLstatWrapper, "uname": venueUnameWrapper} {
				if err := os.WriteFile(filepath.Join(bin, name), []byte(wrapper), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			config := filepath.Join(home, ".claude")
			if tc.kind == "loop" {
				if err := os.Symlink(".claude", config); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := os.Mkdir(config, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(config, "settings.json"), []byte("{}\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			marker := filepath.Join(home, ".model-gateway-test-venue")
			switch tc.marker {
			case "directory":
				if err := os.Mkdir(marker, 0o700); err != nil {
					t.Fatal(err)
				}
			case "absent":
			default:
				if err := os.WriteFile(marker, []byte("test venue\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			path := filepath.Join(config, tc.leaf)
			denied := ""
			switch tc.kind {
			case "directory":
				if err := os.Mkdir(path, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(path, "sentinel"), []byte("unchanged\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			case "regular":
				if err := os.WriteFile(path, []byte("unchanged\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			case "dangling":
				if err := os.Symlink("missing", path); err != nil {
					t.Fatal(err)
				}
			case "denied":
				denied = path
			}
			before := snapshotVenueShellHome(t, home)
			trace := filepath.Join(root, "trace")
			if err := os.WriteFile(trace, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			var output bytes.Buffer
			cmd := exec.CommandContext(t.Context(), "/bin/bash", "-c", venueShellRunner, "venue-fixture", script, home, tc.fixture)
			cmd.Dir, cmd.Stdout, cmd.Stderr = home, &output, &output
			cmd.Env = []string{
				"HOME=" + home, "PATH=" + bin, "LC_ALL=C", "VENUE_TRACE=" + trace,
				"VENUE_FAIL_PATH=" + denied, "VENUE_LISTENER=" + tc.probe,
			}
			err := runBoundedFixture(t.Context(), cmd, 10*time.Second)
			if cmd.Process != nil {
				members, groupErr := unix.SysctlKinfoProcSlice("kern.proc.pgrp", cmd.Process.Pid)
				if groupErr != nil && !errors.Is(groupErr, unix.ESRCH) {
					t.Errorf("inspect fixture process group: %v", groupErr)
				}
				for _, member := range members {
					const zombie = 5
					if member.Proc.P_stat != zombie {
						t.Errorf("fixture process %d survived", member.Proc.P_pid)
					}
				}
			}
			code := 0
			if err != nil {
				exit, ok := errors.AsType[*exec.ExitError](err)
				if !ok || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
					t.Fatalf("run isolated shell guard: %v; output: %s", err, &output)
				}
				code = exit.ExitCode()
			}
			wantCode, wantOutput := 0, ""
			if tc.want != "" {
				wantCode, wantOutput = 97, "not a test venue: "+tc.want+"\n"
			}
			if code != wantCode {
				t.Errorf("exit = %d, want %d", code, wantCode)
			}
			if diff := gocmp.Diff(wantOutput, output.String()); diff != "" {
				t.Errorf("shell output (-want +got):\n%s", diff)
			}
			wantTrace := []string{"lstat .model-gateway-test-venue", "lstat .claude/" + legacy, "lstat .claude/" + goHome}
			wantTrace = wantTrace[:tc.stats]
			if tc.probe != "" {
				wantTrace = append(wantTrace, "uname -s", "ports 18764 18765")
			}
			if tc.fixture != "" {
				wantTrace = []string{tc.auditRecord}
			}
			gotTrace, err := os.ReadFile(trace)
			if err != nil {
				t.Fatal(err)
			}
			if diff := gocmp.Diff(strings.Join(wantTrace, "\n")+"\n", string(gotTrace)); diff != "" {
				t.Errorf("shell calls (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(before, snapshotVenueShellHome(t, home)); diff != "" {
				t.Errorf("fixture tree changed (-before +after):\n%s", diff)
			}
		})
	}
}

type venueShellEntry struct {
	Mode fs.FileMode
	Data string
}

func snapshotVenueShellHome(t *testing.T, home string) map[string]venueShellEntry {
	t.Helper()
	tree := make(map[string]venueShellEntry)
	err := filepath.WalkDir(home, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		out := venueShellEntry{Mode: info.Mode()}
		switch {
		case info.Mode()&fs.ModeSymlink != 0:
			out.Data, err = os.Readlink(path)
		case info.Mode().IsRegular():
			var data []byte
			data, err = os.ReadFile(path)
			out.Data = string(data)
		}
		tree[path] = out
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return tree
}
