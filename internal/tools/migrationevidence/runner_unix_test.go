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

package main

import (
	"bytes"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// rehEvTMeasured returns measurements that agree with each other and with rehEvTRevision. The runner OS uses the
// spelling of the hosted runner's own OS name, and the Go version the spelling of the toolchain's version string.
func rehEvTMeasured() measurements {
	return measurements{
		GitHubSHA:     rehEvTRevision,
		ApprovedSHA:   rehEvTRevision,
		CheckoutSHA:   rehEvTRevision,
		SourceCommit:  rehEvTSourceCommit,
		SourceTree:    rehEvTSourceTree,
		PluginTree:    rehEvTPluginTree,
		RunnerOS:      "Linux",
		RunnerImage:   "ubuntu-26.04",
		RunID:         "12345678901",
		Attempt:       "2",
		MeasuredAtUTC: "2026-11-30T01:02:03Z",
		GoVersion:     "go1.27.1",
		NodeVersion:   "v24.11.1",
		AjvVersion:    "8.20.0",
	}
}

// rehEvTMeasuredOther is a second valid set of measurements: another revision, run, attempt, time and Go release.
func rehEvTMeasuredOther() measurements {
	return measurements{
		GitHubSHA:     rehEvTOtherRevision,
		ApprovedSHA:   rehEvTOtherRevision,
		CheckoutSHA:   rehEvTOtherRevision,
		SourceCommit:  rehEvTSourceCommit,
		SourceTree:    rehEvTSourceTree,
		PluginTree:    rehEvTPluginTree,
		RunnerOS:      "Linux",
		RunnerImage:   "ubuntu-26.04",
		RunID:         "987654321",
		Attempt:       "1",
		MeasuredAtUTC: "2027-02-28T23:59:59Z",
		GoVersion:     "go1.27.4",
		NodeVersion:   "v24.11.1",
		AjvVersion:    "8.20.0",
	}
}

// rehEvTRunnerKeys is the exact key set of a runner record, sorted.
var rehEvTRunnerKeys = []string{
	"ajv", "attempt", "go", "measuredAt", "node", "pluginTree", "revision", "runId", "runner", "schema", "sourceCommit", "sourceTree",
}

// rehEvTWantRunner is the runner record built from rehEvTMeasured, as decoded values.
var rehEvTWantRunner = rehEvTRunner{
	Schema:       1,
	Revision:     "7eab3e3fb6e3adee3e9fee097d31ba5537b5cb2b",
	SourceCommit: "a8501f25175572071a0d085d34346dcf67e49b23",
	SourceTree:   "22be5dae8859c7307906f938fa364b7ffadf006c",
	PluginTree:   "aaf4f26b527c2ff08dbc47707a5f69e6ec2cf40a",
	Runner:       "ubuntu-26.04",
	RunID:        12345678901,
	Attempt:      2,
	MeasuredAt:   "2026-11-30T01:02:03Z",
	Go:           "go1.27.1",
	Node:         "v24.11.1",
	Ajv:          "8.20.0",
}

// rehEvTWantRunnerOther is the runner record built from rehEvTMeasuredOther, as decoded values.
var rehEvTWantRunnerOther = rehEvTRunner{
	Schema:       1,
	Revision:     "1450ad53b33507c32fbd88045bcc02ac621ad28d",
	SourceCommit: "a8501f25175572071a0d085d34346dcf67e49b23",
	SourceTree:   "22be5dae8859c7307906f938fa364b7ffadf006c",
	PluginTree:   "aaf4f26b527c2ff08dbc47707a5f69e6ec2cf40a",
	Runner:       "ubuntu-26.04",
	RunID:        987654321,
	Attempt:      1,
	MeasuredAt:   "2027-02-28T23:59:59Z",
	Go:           "go1.27.4",
	Node:         "v24.11.1",
	Ajv:          "8.20.0",
}

// rehEvTCanary is a distinctive operand that is not a path; no refusal may echo it.
const rehEvTCanary = "zq7-canary-operand"

// rehEvTMeasure is the injected collector: it returns its base measurements (rehEvTMeasured unless set) with one
// optional change, or an error, and counts its calls.
type rehEvTMeasure struct {
	base  func() measurements
	edit  func(*measurements)
	err   error
	calls int
}

func (m *rehEvTMeasure) collect() (measurements, error) {
	m.calls++
	if m.err != nil {
		return measurements{}, m.err
	}
	base := m.base
	if base == nil {
		base = rehEvTMeasured
	}
	got := base()
	if m.edit != nil {
		m.edit(&got)
	}
	return got, nil
}

// rehEvTRun runs the command line args (without the program name) with the collector and returns the status and
// what it wrote to standard error. When the call did not finish, it returns without reading standard error.
func rehEvTRun(t *testing.T, args []string, m *rehEvTMeasure) (int, string, bool) {
	t.Helper()
	var stderr bytes.Buffer
	status, ok := rehEvTWithin(t, "run", nil, func() int { return run(args, &stderr, m.collect) })
	if !ok {
		// The helper has failed the row. An abandoned call may still be writing the buffer, so it is not read.
		return status, "", false
	}
	return status, stderr.String(), true
}

// rehEvTRunnerRecord checks that data is one compact JSON object with a final line feed, unique keys and exactly the
// record's key set, and that its values decode into the record's types and equal want. Key order is free, and values
// are compared after decoding, so an equivalent spelling of a string is not a difference.
func rehEvTRunnerRecord(t *testing.T, data string, want rehEvTRunner) {
	t.Helper()
	body, ok := strings.CutSuffix(data, "\n")
	if !ok || strings.Contains(body, "\n") {
		t.Errorf("runner.json is not one line ending in a line feed: %q", data)
		return
	}
	compact := jsontext.Value(body).Clone()
	if err := compact.Compact(); err != nil {
		t.Errorf("runner.json is not JSON: %v", err)
		return
	}
	if string(compact) != body {
		t.Errorf("runner.json is not compact: %q", body)
	}
	var fields map[string]jsontext.Value
	if err := json.Unmarshal([]byte(body), &fields); err != nil {
		t.Errorf("runner.json is not one JSON object with unique keys: %v", err)
		return
	}
	if diff := gocmp.Diff(rehEvTRunnerKeys, slices.Sorted(maps.Keys(fields))); diff != "" {
		t.Errorf("runner.json keys (-want +got):\n%s", diff)
	}
	var got rehEvTRunner
	if err := json.Unmarshal([]byte(body), &got, json.RejectUnknownMembers(true)); err != nil {
		t.Errorf("runner.json values do not decode into the record's types: %v", err)
		return
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("runner.json values (-want +got):\n%s", diff)
	}
}

func TestRunnerMetadata(t *testing.T) {
	tests := map[string]struct {
		// edit changes one measurement; failure makes the collection itself fail.
		edit    func(*measurements)
		failure error
		// base replaces the measurements, revision the positional revision and record the expected record of a
		// success; unset, they are rehEvTMeasured, rehEvTRevision and rehEvTWantRunner.
		base     func() measurements
		revision string
		record   *rehEvTRunner
		// arrange prepares the fixture and returns the directory argument; nil hands over the empty private
		// evidence directory.
		arrange func(t *testing.T, fx *rehEvTFixture) string
		want    int
	}{
		// Catches a writer that drops, renames, re-types or re-spells a field, takes a value from somewhere other
		// than its measurement, writes non-compact JSON, omits the final line feed, or creates the file with a mode
		// other than 0600 or any other file.
		"success: writes the record built from the measurements": {
			want: 0,
		},
		// Catches a writer that validates its input but writes a fixed or remembered record instead of the one built
		// from the measurements it was given.
		"success: writes the record built from a second set of measurements": {
			base:     rehEvTMeasuredOther,
			revision: rehEvTOtherRevision,
			record:   &rehEvTWantRunnerOther,
			want:     0,
		},
		// Catches a writer that records the positional revision without checking the workflow's own SHA.
		"error: GitHub SHA differs from the positional revision": {
			edit: func(m *measurements) { m.GitHubSHA = rehEvTOtherRevision },
			want: 1,
		},
		// Catches a writer that ignores the reviewed dispatch value.
		"error: approved SHA differs from the positional revision": {
			edit: func(m *measurements) { m.ApprovedSHA = rehEvTOtherRevision },
			want: 1,
		},
		// Catches a writer that ignores what is actually checked out.
		"error: checked-out SHA differs from the positional revision": {
			edit: func(m *measurements) { m.CheckoutSHA = rehEvTOtherRevision },
			want: 1,
		},
		// Catches a writer that accepts a run id Actions never assigns.
		"error: run id is zero": {
			edit: func(m *measurements) { m.RunID = "0" },
			want: 1,
		},
		// Catches a writer that copies the raw run id without parsing it as a decimal number.
		"error: run id is not a decimal number": {
			edit: func(m *measurements) { m.RunID = "12a45" },
			want: 1,
		},
		// Catches a writer whose parse wraps or saturates instead of refusing an out-of-range number.
		"error: run id does not fit in uint64": {
			edit: func(m *measurements) { m.RunID = "18446744073709551616" },
			want: 1,
		},
		// Catches a writer that accepts attempt 0.
		"error: attempt is zero": {
			edit: func(m *measurements) { m.Attempt = "0" },
			want: 1,
		},
		// Catches a writer that parses the attempt as a signed number.
		"error: attempt is negative": {
			edit: func(m *measurements) { m.Attempt = "-1" },
			want: 1,
		},
		// Catches a writer that records a runner image other than the reviewed one.
		"error: runner image is not ubuntu-26.04": {
			edit: func(m *measurements) { m.RunnerImage = "ubuntu-24.04" },
			want: 1,
		},
		// Catches a writer that records an unpinned Node.
		"error: Node version is not v24.11.1": {
			edit: func(m *measurements) { m.NodeVersion = "v24.11.0" },
			want: 1,
		},
		// Catches a writer that records an unpinned Ajv.
		"error: Ajv version is not 8.20.0": {
			edit: func(m *measurements) { m.AjvVersion = "8.19.0" },
			want: 1,
		},
		// Catches a writer that records a source export other than the pin.
		"error: source commit is not the pinned commit": {
			edit: func(m *measurements) { m.SourceCommit = rehEvTOtherRevision },
			want: 1,
		},
		// Catches a writer that records a source tree other than the pin, while the commit and plugin tree agree.
		"error: source tree is not the pinned tree": {
			edit: func(m *measurements) { m.SourceTree = rehEvTOtherRevision },
			want: 1,
		},
		// Catches a writer that records a plugin tree other than the pin, while the commit and source tree agree.
		"error: plugin tree is not the pinned tree": {
			edit: func(m *measurements) { m.PluginTree = rehEvTOtherRevision },
			want: 1,
		},
		// Catches a writer that records a Go field that is not a Go version.
		"error: Go version is not a Go version": {
			edit: func(m *measurements) { m.GoVersion = "gox" },
			want: 1,
		},
		// Catches a writer that records a local time instead of UTC seconds.
		"error: measurement time is not UTC": {
			edit: func(m *measurements) { m.MeasuredAtUTC = "2026-11-30T10:02:03+09:00" },
			want: 1,
		},
		// Catches a writer that continues with empty measurements when collection fails.
		"error: measurement collection fails": {
			failure: errors.New("collection failed"),
			want:    1,
		},
		// Catches a writer that creates the missing evidence directory instead of refusing.
		"error: evidence directory does not exist": {
			arrange: func(t *testing.T, fx *rehEvTFixture) string {
				return filepath.Join(fx.root, "absent")
			},
			want: 1,
		},
		// Catches a writer that does not notice its directory argument names a file.
		"error: evidence path names a regular file": {
			arrange: func(t *testing.T, fx *rehEvTFixture) string {
				rehEvTCreate(t, fx.root, "plain", []byte("plain\n"), 0o600)
				fx.watch(fx.root, map[string]int{"plain": len("plain\n")})
				return filepath.Join(fx.root, "plain")
			},
			want: 1,
		},
		// Catches a writer that truncates or replaces an existing record instead of creating it exclusively.
		"error: runner record already exists": {
			arrange: func(t *testing.T, fx *rehEvTFixture) string {
				rehEvTCreate(t, fx.evidence, "runner.json", []byte("{}\n"), 0o600)
				fx.watch(fx.evidence, map[string]int{"runner.json": len("{}\n")})
				return fx.evidence
			},
			want: 1,
		},
		// Catches a writer whose create follows a planted link and writes beside the evidence directory.
		"error: runner record name is a dangling symbolic link": {
			arrange: func(t *testing.T, fx *rehEvTFixture) string {
				if err := os.Symlink("../planted", filepath.Join(fx.evidence, "runner.json")); err != nil {
					t.Fatal(err)
				}
				fx.watch(fx.evidence, map[string]int{"runner.json": len("../planted")})
				return fx.evidence
			},
			want: 1,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			fx := rehEvTNewFixture(t, nil)
			dir := fx.evidence
			if tt.arrange != nil {
				dir = tt.arrange(t, fx)
			}
			if tt.want == 0 {
				fx.watch(fx.evidence, map[string]int{"runner.json": rehEvTOutputLimit})
			}
			revision, record := rehEvTRevision, rehEvTWantRunner
			if tt.revision != "" {
				revision = tt.revision
			}
			if tt.record != nil {
				record = *tt.record
			}
			m := &rehEvTMeasure{base: tt.base, edit: tt.edit, err: tt.failure}
			held := fx.hold(t)
			before := rehEvTObserveAll(t, held)
			status, stderr, ok := rehEvTRun(t, []string{"runner", dir, revision}, m)
			after := rehEvTObserveAll(t, held)
			if !ok {
				return
			}
			if status != tt.want {
				t.Errorf("status = %d, want %d (stderr %q)", status, tt.want, stderr)
			}
			if tt.want != 0 {
				rehEvTUnchanged(t, before, after)
				if strings.Contains(stderr, fx.root) {
					t.Errorf("stderr echoes the fixture path: %q", stderr)
				}
				return
			}
			if stderr != "" {
				t.Errorf("stderr = %q, want a silent success", stderr)
			}
			var written *rehEvTEntry
			rest := after[fx.evidence][:0:0]
			for _, e := range after[fx.evidence] {
				if e.Name == "runner.json" {
					written = &e
					continue
				}
				rest = append(rest, e)
			}
			after[fx.evidence] = rest
			rehEvTUnchanged(t, before, after)
			if written == nil {
				t.Fatal("runner.json was not created")
			}
			if written.Type != "regular" || written.Perm != 0o600 || written.Nlink != 1 || written.UID != uint32(os.Geteuid()) {
				t.Errorf("runner.json is %s, mode %#o, %d links, uid %d; want regular, 0600, 1 link, uid %d", written.Type, written.Perm, written.Nlink, written.UID, os.Geteuid())
			}
			rehEvTRunnerRecord(t, written.Data, record)
		})
	}
}

func TestEvidenceArguments(t *testing.T) {
	tests := map[string]struct {
		args func(fx *rehEvTFixture, stage string) []string
		// specimen places the publicly valid candidates in the evidence directory.
		specimen bool
		// chdir runs the row from the fixture root, so a relative argument names the fixture's own directories.
		chdir bool
		// want is the exact status: 2 for a syntax refusal, 1 for a refusal of a well-formed invocation.
		want int
	}{
		// Catches a dispatcher that defaults to an operation when none is named.
		"error: no arguments": {
			args: func(fx *rehEvTFixture, stage string) []string { return nil },
			want: 2,
		},
		// Catches a dispatcher that treats an unknown operation as one it knows.
		"error: unknown operation": {
			args: func(fx *rehEvTFixture, stage string) []string {
				return []string{"publish", fx.evidence, rehEvTRevision}
			},
			want: 2,
		},
		// Catches a dispatcher that echoes an argument it refuses; the operand is not a path.
		"error: unknown operation named by a canary": {
			args: func(fx *rehEvTFixture, stage string) []string {
				return []string{rehEvTCanary, fx.evidence, rehEvTRevision}
			},
			want: 2,
		},
		// Catches an operation that exposes the public check as a success on its own.
		"error: the public check is not an operation": {
			args:     func(fx *rehEvTFixture, stage string) []string { return []string{"check", fx.evidence, rehEvTRevision} },
			specimen: true,
			want:     2,
		},
		// Catches a runner that writes without the revision it must agree with.
		"error: runner without the revision": {
			args: func(fx *rehEvTFixture, stage string) []string { return []string{"runner", fx.evidence} },
			want: 2,
		},
		// Catches a runner that ignores extra operands.
		"error: runner with an extra operand": {
			args: func(fx *rehEvTFixture, stage string) []string {
				return []string{"runner", fx.evidence, rehEvTRevision, stage}
			},
			want: 2,
		},
		// Catches a runner that resolves a relative directory against its working directory.
		"error: runner with a relative directory": {
			args:  func(fx *rehEvTFixture, stage string) []string { return []string{"runner", "evidence", rehEvTRevision} },
			chdir: true,
			want:  2,
		},
		// Catches a runner that cleans a directory argument instead of refusing it.
		"error: runner with an unclean directory": {
			args: func(fx *rehEvTFixture, stage string) []string {
				return []string{"runner", fx.evidence + "/.", rehEvTRevision}
			},
			want: 2,
		},
		// Catches a runner that folds the case of the revision.
		"error: runner with an uppercase revision": {
			args: func(fx *rehEvTFixture, stage string) []string {
				return []string{"runner", fx.evidence, strings.ToUpper(rehEvTRevision)}
			},
			want: 2,
		},
		// Catches a runner that accepts an abbreviated revision.
		"error: runner with a short revision": {
			args: func(fx *rehEvTFixture, stage string) []string {
				return []string{"runner", fx.evidence, rehEvTRevision[:39]}
			},
			want: 2,
		},
		// Catches a verify that runs without the stage.
		"error: verify without the stage": {
			args:     func(fx *rehEvTFixture, stage string) []string { return []string{"verify", fx.evidence, rehEvTRevision} },
			specimen: true,
			want:     2,
		},
		// Catches a verify that ignores extra operands.
		"error: verify with an extra operand": {
			args: func(fx *rehEvTFixture, stage string) []string {
				return []string{"verify", fx.evidence, rehEvTRevision, stage, stage}
			},
			specimen: true,
			want:     2,
		},
		// Catches a verify that resolves a relative evidence directory against its working directory.
		"error: verify with a relative evidence directory": {
			args: func(fx *rehEvTFixture, stage string) []string {
				return []string{"verify", "evidence", rehEvTRevision, stage}
			},
			specimen: true,
			chdir:    true,
			want:     2,
		},
		// Catches a verify that cleans an evidence directory argument instead of refusing it.
		"error: verify with an unclean evidence directory": {
			args: func(fx *rehEvTFixture, stage string) []string {
				return []string{"verify", fx.evidence + "/.", rehEvTRevision, stage}
			},
			specimen: true,
			want:     2,
		},
		// Catches a verify that folds the case of the revision.
		"error: verify with an uppercase revision": {
			args: func(fx *rehEvTFixture, stage string) []string {
				return []string{"verify", fx.evidence, strings.ToUpper(rehEvTRevision), stage}
			},
			specimen: true,
			want:     2,
		},
		// Catches a verify that resolves a relative stage against its working directory.
		"error: verify with a relative stage": {
			args: func(fx *rehEvTFixture, stage string) []string {
				return []string{"verify", fx.evidence, rehEvTRevision, "stage"}
			},
			specimen: true,
			chdir:    true,
			want:     2,
		},
		// Catches a verify that cleans a stage argument instead of refusing it.
		"error: verify with an unclean stage": {
			args: func(fx *rehEvTFixture, stage string) []string {
				return []string{"verify", fx.evidence, rehEvTRevision, stage + "/."}
			},
			specimen: true,
			want:     2,
		},
		// Catches a verify that treats a publicly valid set as verified, writes a status marker or anything else,
		// or collects runner metadata, while the stage holds none of the private observations: a well-formed
		// invocation refused on its evidence.
		"error: verify on a publicly valid specimen": {
			args: func(fx *rehEvTFixture, stage string) []string {
				return []string{"verify", fx.evidence, rehEvTRevision, stage}
			},
			specimen: true,
			want:     1,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var candidates map[string][]byte
			if tt.specimen {
				candidates = rehEvTSpecimen(t)
			}
			fx := rehEvTNewFixture(t, candidates)
			stage := filepath.Join(fx.root, "stage")
			rehEvTMkdir(t, stage, 0o700)
			fx.watch(stage, nil)
			if tt.chdir {
				t.Chdir(fx.root)
			}
			m := &rehEvTMeasure{}
			held := fx.hold(t)
			before := rehEvTObserveAll(t, held)
			status, stderr, ok := rehEvTRun(t, tt.args(fx, stage), m)
			rehEvTUnchanged(t, before, rehEvTObserveAll(t, held))
			if !ok {
				return
			}
			if status != tt.want {
				t.Errorf("status = %d, want %d (stderr %q)", status, tt.want, stderr)
			}
			// No row is a well-formed runner invocation, so none may collect runner metadata: syntax is decided
			// before collection, and verify never collects.
			if m.calls != 0 {
				t.Errorf("the collector was called %d times by an invocation that needs no runner metadata", m.calls)
			}
			if strings.Contains(stderr, fx.root) || strings.Contains(stderr, rehEvTCanary) {
				t.Errorf("stderr echoes an argument: %q", stderr)
			}
		})
	}
}
