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

//go:build process && (linux || darwin)

package release

import (
	"bytes"
	json "encoding/json/v2"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// relTGhPrelude records what the fixture gh received into the directory named by RELT_RECORD_DIR: its arguments,
// one variable of the injected environment, one variable only the ambient environment has, and its standard
// input. The path reaches the script only through the environment, never as script text; without it the script
// stops before writing anything.
const relTGhPrelude = `#!/bin/sh
[ -n "${RELT_RECORD_DIR-}" ] || exit 3
printf '%s\n' "$@" > "$RELT_RECORD_DIR/args"
printf '%s' "${RELT_FIXTURE_MARK-unset}" > "$RELT_RECORD_DIR/mark"
printf '%s' "${RELT_AMBIENT_MARK-unset}" > "$RELT_RECORD_DIR/ambient"
/bin/cat > "$RELT_RECORD_DIR/stdin"
`

// relTDecoyGh is a gh found only on the ambient PATH of the isolated child. It must never run.
const relTDecoyGh = `#!/bin/sh
[ -n "${RELT_DECOY_RECORD-}" ] || exit 3
: > "$RELT_DECOY_RECORD/ran"
printf 'fixture-decoy-value\n'
`

const (
	relTLogViaGhHelper = "fetching latest release of raine/claude-code-proxy (authenticated via gh auth token)...\n"
	relTIsolatedHelper = "release-isolated"
	relTReportPrefix   = "release-isolated-report "
)

// relTGhObservation is what the fixture gh recorded; Ran is false when it never started.
type relTGhObservation struct {
	Ran     bool
	Args    string
	Mark    string
	Ambient string
	Stdin   string
}

func relTReadGh(t *testing.T, rec string) relTGhObservation {
	t.Helper()
	read := func(name string) string {
		data, err := os.ReadFile(filepath.Join(rec, name))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("read the fixture gh record %s: %v", name, err)
		}
		return string(data)
	}
	args := read("args")
	_, err := os.Stat(filepath.Join(rec, "args"))
	return relTGhObservation{Ran: err == nil, Args: args, Mark: read("mark"), Ambient: read("ambient"), Stdin: read("stdin")}
}

func relTWriteScript(t *testing.T, path, script string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(script), 0o700); err != nil {
		t.Fatalf("fixture: write %s: %v", path, err)
	}
	if err := os.Chmod(path, 0o700); err != nil {
		t.Fatalf("fixture: chmod %s: %v", path, err)
	}
}

// TestGatewayFixtureHelper is this package's one entry for subprocess helpers.
func TestGatewayFixtureHelper(t *testing.T) {
	gatewaytest.DispatchHelper(t, map[string]gatewaytest.HelperFunc{relTIsolatedHelper: relTIsolatedChild})
}

// relTIsolatedReport is what the isolated child observed of its own release call: whether an error came back at
// all (an error with empty text still counts), its text, and every request as the fixture server recorded it.
type relTIsolatedReport struct {
	ErrPresent bool
	Error      string
	Path       string
	Stage      string
	Requests   []relTRequest
	Log        string
}

// relTIsolatedChild runs one release call in a child whose ambient environment, standard input and standard
// error the parent controls. args are the directory of the fixture gh and its record directory.
func relTIsolatedChild(t testing.TB, args []string) {
	if len(args) != 2 {
		t.Fatalf("fixture: isolated child wants two arguments, got %q", args)
	}
	w := relTNewWorld(t)
	w.serveRelease(t, relTArchive(t))
	stage := relTStage(t)
	log := &relTLog{}
	client := w.client(t, []string{"PATH=" + args[0], "RELT_RECORD_DIR=" + args[1], "RELT_FIXTURE_MARK=from-environ"}, log)
	path, err := client.StageProxy(t.Context(), stage, "linux", "amd64")
	report := relTIsolatedReport{ErrPresent: err != nil, Path: path, Stage: stage, Requests: w.seen(), Log: log.String()}
	if err != nil {
		report.Error = err.Error()
	}
	// A nil Authorization stays null on the wire, so an absent header is not read back as an empty one.
	line, merr := json.Marshal(report, json.FormatNilSliceAsNull(true))
	if merr != nil {
		t.Fatalf("fixture: encode the report: %v", merr)
	}
	if _, werr := os.Stdout.Write(append(append([]byte(relTReportPrefix), line...), '\n')); werr != nil {
		t.Fatalf("fixture: write the report: %v", werr)
	}
}

// TestReleaseAuthentication runs a fixture gh found only through the injected PATH. It is not parallel: a
// concurrent fork while the fixture is being written could keep it open for writing and fail its exec.
func TestReleaseAuthentication(t *testing.T) {
	ran := relTGhObservation{Ran: true, Args: "auth\ntoken\n--hostname\ngithub.com\n", Mark: "from-environ", Ambient: "unset"}
	tests := map[string]struct {
		// tail follows the recording prelude in the fixture gh.
		tail    string
		environ []string
		// apiStatus replaces the metadata response with a bare status when nonzero.
		apiStatus int
		wantAuth  string
		wantErr   string
		wantLog   string
		wantGh    relTGhObservation
	}{
		// Catches an implementation that looks gh up on the ambient PATH, passes other arguments, gives it the
		// ambient environment or a standard input, does not trim its output, or names another source in the log.
		"success: gh auth token output authenticates the API request": {
			tail:     "printf '  fixture-gh-value \\n'\nprintf 'fixture-gh-stderr\\n' >&2\nexit 0\n",
			wantAuth: "Bearer fixture-gh-value", wantLog: relTLogViaGhHelper + relTLogDownload + relTLogVerified, wantGh: ran,
		},
		// Catches an implementation that waits much less than five seconds for gh; the three seconds of margin
		// absorb process start and scheduling delays.
		"success: gh answering after two seconds still authenticates": {
			tail:     "/bin/sleep 2\nprintf 'fixture-gh-value\\n'\nexit 0\n",
			wantAuth: "Bearer fixture-gh-value", wantLog: relTLogViaGhHelper + relTLogDownload + relTLogVerified, wantGh: ran,
		},
		// Catches an implementation that waits longer than five seconds for gh: this one answers after six.
		"success: gh answering after six seconds is past its budget and the request stays anonymous": {
			tail:    "/bin/sleep 6\nprintf 'fixture-gh-value\\n'\nexit 0\n",
			wantLog: relTLogSuccess, wantGh: ran,
		},
		// Catches an implementation that runs gh even though GH_TOKEN supplies a credential.
		"success: GH_TOKEN wins and gh never runs": {
			tail:     "printf 'fixture-gh-value\\n'\nexit 0\n",
			environ:  []string{"GH_TOKEN=fixture-env-value"},
			wantAuth: "Bearer fixture-env-value", wantLog: relTLogViaGH + relTLogDownload + relTLogVerified,
		},
		// Catches an implementation that asks gh before GITHUB_TOKEN.
		"success: GITHUB_TOKEN wins and gh never runs": {
			tail:     "printf 'fixture-gh-value\\n'\nexit 0\n",
			environ:  []string{"GITHUB_TOKEN=fixture-github-value"},
			wantAuth: "Bearer fixture-github-value", wantLog: relTLogViaGitHub + relTLogDownload + relTLogVerified,
		},
		// Catches an implementation that prints the helper's output, its error output or the credential in the
		// authenticated refusal.
		"error: an authenticated refusal names gh auth token only": {
			tail:      "printf 'fixture-gh-value\\n'\nprintf 'fixture-gh-stderr\\n' >&2\nexit 0\n",
			apiStatus: http.StatusUnauthorized, wantAuth: "Bearer fixture-gh-value",
			wantErr: "GitHub API returned 401 using the token from gh auth token; check that it is valid for github.com",
			wantLog: relTLogViaGhHelper, wantGh: ran,
		},
		// Catches an implementation that uses the output of a gh that exited with a failure status.
		"error: gh failing with output stays anonymous": {
			tail:      "printf 'fixture-gh-value\\n'\nprintf 'fixture-gh-stderr\\n' >&2\nexit 1\n",
			apiStatus: http.StatusForbidden,
			wantErr:   "GitHub API returned 403" + relTRateLimited, wantLog: relTLogFetch, wantGh: ran,
		},
		// Catches an implementation that sends an empty bearer when gh prints only whitespace.
		"success: blank gh output stays anonymous": {
			tail:    "printf ' \\n\\t\\n'\nexit 0\n",
			wantLog: relTLogSuccess, wantGh: ran,
		},
		// Catches an implementation that waits for a gh that never answers instead of giving up.
		"success: a gh that hangs is abandoned and the request stays anonymous": {
			tail:    "exec /bin/sleep 30\n",
			wantLog: relTLogSuccess, wantGh: ran,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			bin, rec := relTPrivateDir(t), relTPrivateDir(t)
			relTWriteScript(t, filepath.Join(bin, "gh"), relTGhPrelude+tt.tail)
			w := relTNewWorld(t)
			archive := relTArchive(t)
			w.serveRelease(t, archive)
			if tt.apiStatus != 0 {
				w.route(relTMetadataURL, relTStatus(tt.apiStatus))
			}
			stage := relTStage(t)
			want := relTBystanders(t, stage)
			log := &relTLog{}
			environ := append([]string{"PATH=" + bin, "RELT_RECORD_DIR=" + rec, "RELT_FIXTURE_MARK=from-environ"}, tt.environ...)
			path, err := relTRun(t, relTCall{client: w.client(t, environ, log), stage: stage})
			relTCheckResult(t, stage, path, err, tt.wantErr)
			wantRequests := []relTRequest{relTAPI(relTMetadataURL, tt.wantAuth)}
			if tt.apiStatus == 0 {
				wantRequests = append(wantRequests, relTDownload(relTChecksumURL), relTDownload(relTArchiveURL))
				want = relTWith(want, map[string]relTNode{relTProxyName: relTStaged})
			}
			if diff := gocmp.Diff(wantRequests, w.seen()); diff != "" {
				t.Errorf("requests (-want +got):\n%s", diff)
			}
			relTCheckLog(t, log.String(), tt.wantLog, relTUnreached(tt.wantLog)...)
			if diff := gocmp.Diff(tt.wantGh, relTReadGh(t, rec)); diff != "" {
				t.Errorf("fixture gh observation (-want +got):\n%s", diff)
			}
			relTCheckStage(t, stage, want)
		})
	}

	isolated := map[string]struct {
		stdin string
	}{
		// Catches an implementation that merges the ambient environment into gh's, looks gh up on the ambient
		// PATH, hands gh its own standard input, or forwards gh's standard error to its own.
		"success: gh sees only the injected environment, no inherited input, and its error output goes nowhere": {
			stdin: "parent-stdin-marker\n",
		},
	}
	for name, tt := range isolated {
		t.Run(name, func(t *testing.T) {
			home, bin, rec, decoy, decoyRec := relTPrivateDir(t), relTPrivateDir(t), relTPrivateDir(t), relTPrivateDir(t), relTPrivateDir(t)
			relTWriteScript(t, filepath.Join(bin, "gh"), relTGhPrelude+"printf 'fixture-gh-value\\n'\nprintf 'fixture-gh-stderr\\n' >&2\nexit 0\n")
			relTWriteScript(t, filepath.Join(decoy, "gh"), relTDecoyGh)
			// The child's temporary files, its test binary's own and Go's, go to a directory this row owns and
			// removes, so nothing outlives the row even if the launcher has to end the child.
			childTmp := relTPrivateDir(t)
			env := gatewaytest.NewEnv(home, nil, map[string]string{
				"PATH":              decoy,
				"RELT_AMBIENT_MARK": "ambient-only",
				"RELT_DECOY_RECORD": decoyRec,
				"TMPDIR":            childTmp,
				"GOTMPDIR":          childTmp,
			}, nil)
			cmd, err := env.HelperCommand(t, relTIsolatedHelper, bin, rec)
			if err != nil {
				t.Fatalf("fixture: helper command: %v", err)
			}
			var stdout, stderr bytes.Buffer
			cmd.Stdin = strings.NewReader(tt.stdin)
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			if err := env.RunFixture(cmd); err != nil {
				t.Errorf("isolated child: %v\nstdout:\n%s\nstderr:\n%s", err, &stdout, &stderr)
			}
			var report relTIsolatedReport
			found := false
			for line := range strings.SplitSeq(stdout.String(), "\n") {
				body, ok := strings.CutPrefix(line, relTReportPrefix)
				if !ok {
					// gh's error output must reach neither of the child's streams.
					if strings.Contains(line, "fixture-gh-stderr") {
						t.Errorf("gh's error output reached the child's standard output: %q", line)
					}
					continue
				}
				found = true
				if err := json.Unmarshal([]byte(body), &report); err != nil {
					t.Fatalf("decode the child's report %q: %v", body, err)
				}
			}
			if !found {
				t.Fatalf("the isolated child wrote no report\nstdout:\n%s\nstderr:\n%s", &stdout, &stderr)
			}
			if report.ErrPresent || report.Path != filepath.Join(report.Stage, relTProxyName) {
				t.Errorf("child release call = %q, error present %v (%q); want the staged path and a nil error", report.Path, report.ErrPresent, report.Error)
			}
			relTCheckMarkers(t, "child error", report.Error)
			wantRequests := []relTRequest{relTAPI(relTMetadataURL, "Bearer fixture-gh-value"), relTDownload(relTChecksumURL), relTDownload(relTArchiveURL)}
			if diff := gocmp.Diff(wantRequests, report.Requests); diff != "" {
				t.Errorf("requests of the child (-want +got):\n%s", diff)
			}
			relTCheckLog(t, report.Log, relTLogViaGhHelper+relTLogDownload+relTLogVerified)
			if diff := gocmp.Diff(ran, relTReadGh(t, rec)); diff != "" {
				t.Errorf("fixture gh observation (-want +got):\n%s", diff)
			}
			if _, err := os.Lstat(filepath.Join(decoyRec, "ran")); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("the gh on the ambient PATH ran (%v)", err)
			}
			if strings.Contains(stderr.String(), "fixture-gh-stderr") {
				t.Errorf("gh's error output reached the child's standard error:\n%s", &stderr)
			}
		})
	}
}
