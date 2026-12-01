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

package main

import (
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strconv"
)

// Exit statuses. Success is silent; a refusal writes one bounded line to standard error that never repeats an
// argument, a path or a byte of the candidates.
const (
	statusRefused = 1
	statusSyntax  = 2
)

const usage = `usage:
  migration-evidence runner EVIDENCE_DIR REVISION
  migration-evidence verify EVIDENCE_DIR REVISION STAGE_DIR
Directories are clean absolute paths; REVISION is a full lowercase commit ID.
`

const (
	operationRunner = "runner"
	operationVerify = "verify"
)

// invocation is a syntactically valid command line.
type invocation struct {
	operation string
	evidence  string
	revision  string
	stage     string
}

// parseInvocation accepts exactly the two positional forms. It looks at nothing but the arguments, so syntax is
// decided before any measurement or file access.
func parseInvocation(args []string) (invocation, bool) {
	if len(args) == 0 {
		return invocation{}, false
	}
	switch args[0] {
	case operationRunner:
		if len(args) != 3 || !cleanAbsolute(args[1]) || !isGitID(args[2]) {
			return invocation{}, false
		}
		return invocation{operation: operationRunner, evidence: args[1], revision: args[2]}, true
	case operationVerify:
		if len(args) != 4 || !cleanAbsolute(args[1]) || !isGitID(args[2]) || !cleanAbsolute(args[3]) {
			return invocation{}, false
		}
		return invocation{operation: operationVerify, evidence: args[1], revision: args[2], stage: args[3]}, true
	}
	return invocation{}, false
}

// cleanAbsolute reports whether path is absolute and already in its cleaned form, so it is used exactly as given.
func cleanAbsolute(path string) bool {
	return filepath.IsAbs(path) && filepath.Clean(path) == path
}

// runRunner measures, validates the measurements against the positional revision and the pins, and only then creates
// runner.json. A refusal before the create leaves the directory untouched. On a system that cannot read and write
// without following links it refuses before it measures anything.
func runRunner(inv invocation, stderr io.Writer, measure func() (measurements, error)) int {
	if !descriptorReads {
		refuse(stderr, "this system cannot read or write evidence without following links")
		return statusRefused
	}
	m, err := measure()
	if err != nil {
		// The collector's error is not printed: it may name a path or a program's output.
		refuse(stderr, "runner metadata could not be measured")
		return statusRefused
	}
	record, err := runnerFromMeasurements(m, inv.revision)
	if err != nil {
		refuse(stderr, "runner metadata: %v", err)
		return statusRefused
	}
	data, err := json.Marshal(&record)
	if err != nil || len(data) > maxRecordBytes {
		refuse(stderr, "runner metadata cannot be encoded")
		return statusRefused
	}
	if err := writeRunnerRecord(inv.evidence, append(data, '\n')); err != nil {
		refuse(stderr, "runner.json: %v", err)
		return statusRefused
	}
	return 0
}

// runVerify refuses. Verification needs independent observations of the stage that this tool does not read yet, so
// every well-formed invocation is refused with one fixed message: it reads no candidate, so its output cannot reveal
// whether the public projection is consistent, and it writes nothing and measures nothing.
func runVerify(_ invocation, stderr io.Writer) int {
	refuse(stderr, "the independent checks of the stage are not available; nothing is verified")
	return statusRefused
}

// refuse writes one diagnostic line. Every caller formats only fixed text, candidate file names, line numbers and
// schema member names, never a value it was given.
func refuse(w io.Writer, format string, args ...any) {
	_, _ = fmt.Fprintf(w, "migration-evidence: "+format+"\n", args...)
}

// runnerFromMeasurements builds the runner record from the measurements and refuses any that disagree with the
// positional revision, with each other or with the pins, so the writer never records what the public check refuses.
func runnerFromMeasurements(m measurements, revision string) (runnerRecord, error) {
	switch {
	case m.GitHubSHA != revision:
		return runnerRecord{}, errors.New("the workflow revision differs from the positional revision")
	case m.ApprovedSHA != revision:
		return runnerRecord{}, errors.New("the approved revision differs from the positional revision")
	case m.CheckoutSHA != revision:
		return runnerRecord{}, errors.New("the checked-out revision differs from the positional revision")
	case m.RunnerOS != runnerOS:
		return runnerRecord{}, errors.New("the runner operating system is not the one the image runs")
	}
	runID, err := positiveDecimal(m.RunID)
	if err != nil {
		return runnerRecord{}, fmt.Errorf("run id: %w", err)
	}
	attempt, err := positiveDecimal(m.Attempt)
	if err != nil {
		return runnerRecord{}, fmt.Errorf("attempt: %w", err)
	}
	r := runnerRecord{
		Schema:       1,
		Revision:     revision,
		SourceCommit: m.SourceCommit,
		SourceTree:   m.SourceTree,
		PluginTree:   m.PluginTree,
		Runner:       m.RunnerImage,
		RunID:        runID,
		Attempt:      attempt,
		MeasuredAt:   m.MeasuredAtUTC,
		Go:           m.GoVersion,
		Node:         m.NodeVersion,
		Ajv:          m.AjvVersion,
	}
	if err := checkRunner(r, revision); err != nil {
		return runnerRecord{}, err
	}
	return r, nil
}

// positiveDecimal parses a raw decimal measurement: ASCII digits only, in canonical form, nonzero and within uint64.
func positiveDecimal(raw string) (uint64, error) {
	if raw == "" || !allDigits(raw) {
		return 0, errors.New("not a decimal number")
	}
	n, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, errors.New("out of range")
	}
	if n == 0 {
		return 0, errors.New("zero")
	}
	if strconv.FormatUint(n, 10) != raw {
		return 0, errors.New("not in canonical form")
	}
	return n, nil
}

func allDigits(s string) bool {
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// isGitID reports whether s is a full lowercase SHA-1 object ID.
func isGitID(s string) bool {
	return len(s) == 40 && lowerHex(s)
}

// isDigest reports whether s is a lowercase SHA-256 digest.
func isDigest(s string) bool {
	return len(s) == 64 && lowerHex(s)
}

func lowerHex(s string) bool {
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
