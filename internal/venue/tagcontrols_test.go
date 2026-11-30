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

package venue_test

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"go/ast"
	"go/build"
	"go/build/constraint"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// tagCtlTProcessCondition is the run condition the process suite's step must
// carry: it runs on an attested runner after a successful provision, whether
// the plain suite passed or failed, and never after a cancellation.
const tagCtlTProcessCondition = "${{ !cancelled() && steps.attest.outcome == 'success' && steps.process_provision.outcome == 'success' && (steps.tests.outcome == 'success' || steps.tests.outcome == 'failure') }}"

// tagCtlTGates are the step histories the gating rows replay on every leg.
var tagCtlTGates = map[string]struct {
	sc          tagCtlTScenario
	processOnly bool
}{
	"everything succeeds":        {},
	"the attestation fails":      {sc: tagCtlTScenario{byID: map[string]string{"attest": "failure"}}},
	"the attestation is skipped": {sc: tagCtlTScenario{byID: map[string]string{"attest": "skipped"}}},
	"the plain suite fails":      {sc: tagCtlTScenario{byID: map[string]string{"tests": "failure"}}},
	"provisioning fails":         {sc: tagCtlTScenario{byID: map[string]string{"process_provision": "failure"}}},
	"provisioning is skipped":    {sc: tagCtlTScenario{byID: map[string]string{"process_provision": "skipped"}}},
	"the run is cancelled during the plain suite": {
		sc:          tagCtlTScenario{byID: map[string]string{"tests": "cancelled"}},
		processOnly: true,
	},
}

// tagCtlTGate replays one named history on the checks job.
func tagCtlTGate(src tagCtlTFS, name string) (any, error) {
	c, err := tagCtlTLoadChecks(src)
	if err != nil {
		return nil, err
	}
	g, ok := tagCtlTGates[name]
	if !ok {
		return nil, fmt.Errorf("no history named %q", name)
	}
	return c.gate(g.sc, g.processOnly)
}

// tagCtlTBoth is an observation that holds on both hosted runners.
func tagCtlTBoth(s string) map[string]string {
	return map[string]string{"ubuntu-26.04": s, "xcode-27": s}
}

// tagCtlTSuites are the commands that identify the attestation and the two
// suites the prescribed conditions name.
var tagCtlTSuites = map[string][]string{
	"attest":        {"./hack/venue-attest-ci"},
	"tests":         {"./hack/go-test-evidence", "plain"},
	"process_tests": {"./hack/go-test-evidence", "process"},
}

// tagCtlTFacts is everything the workflow rows observe, computed together so
// that the reader's own rows can compare a whole workflow with another.
type tagCtlTFacts struct {
	Runners    []string
	Policy     map[string][]string
	Lint       map[string][]string
	Provisions int
	Order      map[string]string
	Invokes    map[string]string
	Condition  string
	TMPDIR     string
	Gates      map[string]map[string]string
	Unattested []string
}

func tagCtlTWorkflowFacts(src tagCtlTFS) (any, error) {
	c, err := tagCtlTLoadChecks(src)
	if err != nil {
		return nil, err
	}
	f := tagCtlTFacts{Policy: map[string][]string{}, Lint: map[string][]string{}, Order: map[string]string{}, Gates: map[string]map[string]string{}}
	if f.Runners, err = c.runners(); err != nil {
		return nil, err
	}
	for _, rule := range []string{"runners", "actions", "sequences"} {
		if f.Policy[rule], err = tagCtlTPolicy(src, rule); err != nil {
			return nil, err
		}
	}
	for _, tags := range []string{"no tags", "tags=process", "tags=process,rehearsal"} {
		if f.Lint[tags], err = c.lintLegs(tags); err != nil {
			return nil, err
		}
	}
	for _, st := range c.steps {
		if st.id == "process_provision" {
			f.Provisions++
		}
	}
	for _, pair := range [][2]string{{"attest", "tests"}, {"tests", "process_tests"}, {"attest", "process_provision"}, {"process_provision", "process_tests"}} {
		if f.Order[pair[0]+" then "+pair[1]], err = c.relation(pair[0], pair[1]); err != nil {
			return nil, err
		}
	}
	if f.Invokes, err = c.invokes(tagCtlTSuites); err != nil {
		return nil, err
	}
	if f.Condition, err = c.condition("process_tests", tagCtlTProcessCondition); err != nil {
		return nil, err
	}
	if f.TMPDIR, err = c.stepEnv("process_tests", "TMPDIR"); err != nil {
		return nil, err
	}
	for name := range tagCtlTGates {
		got, err := tagCtlTGate(src, name)
		if err != nil {
			return nil, err
		}
		f.Gates[name] = got.(map[string]string)
	}
	if f.Unattested, err = c.unattested(); err != nil {
		return nil, err
	}
	return f, nil
}

// tagCtlTReference is the facts of a workflow that meets every rule.
var tagCtlTReference = tagCtlTFacts{
	Runners: []string{"ubuntu-26.04", "xcode-27"},
	Policy:  map[string][]string{"runners": {}, "actions": {}, "sequences": {}},
	Lint: map[string][]string{
		"no tags":                {"ubuntu-26.04", "xcode-27"},
		"tags=process":           {"ubuntu-26.04", "xcode-27"},
		"tags=process,rehearsal": {"ubuntu-26.04", "xcode-27"},
	},
	Provisions: 1,
	Order: map[string]string{
		"attest then tests":                    "before",
		"tests then process_tests":             "before",
		"attest then process_provision":        "before",
		"process_provision then process_tests": "before",
	},
	Invokes: map[string]string{
		"attest":        "contains ./hack/venue-attest-ci",
		"tests":         "contains ./hack/go-test-evidence plain",
		"process_tests": "contains ./hack/go-test-evidence process",
	},
	Condition: "the prescribed condition",
	TMPDIR:    "/tmp",
	Gates: map[string]map[string]string{
		"everything succeeds":                         tagCtlTBoth("provision runs, process suite runs"),
		"the attestation fails":                       tagCtlTBoth("provision skipped, process suite skipped"),
		"the attestation is skipped":                  tagCtlTBoth("provision skipped, process suite skipped"),
		"the plain suite fails":                       tagCtlTBoth("provision runs, process suite runs"),
		"provisioning fails":                          tagCtlTBoth("provision runs, process suite skipped"),
		"provisioning is skipped":                     tagCtlTBoth("provision skipped, process suite skipped"),
		"the run is cancelled during the plain suite": tagCtlTBoth("process suite skipped"),
	},
	Unattested: []string{},
}

// tagCtlTWorkflowFixture is a workflow that meets every rule the workflow
// rows check, in the repository's layout.
const tagCtlTWorkflowFixture = `name: fixture
on:
  push:
    branches:
      - main
permissions: {}
jobs:
  checks:
    strategy:
      matrix:
        runner:
          - ubuntu-26.04
          - xcode-27
    runs-on: ${{ matrix.runner }}
    steps:
      - uses: actions/checkout@v7
      - name: Lint
        uses: golangci/golangci-lint-action@v9
      - name: Lint with the process tag
        uses: golangci/golangci-lint-action@v9
        with:
          args: --build-tags process
      - name: Lint the rehearsal build
        uses: golangci/golangci-lint-action@v9
        with:
          args: --build-tags process,rehearsal
      - name: Attest hosted runner
        id: attest
        run: ./hack/venue-attest-ci
      - name: Provision
        id: process_provision
        if: ${{ steps.attest.outcome == 'success' }}
        run: ./hack/provision-fixture
      - name: Run tests
        id: tests
        run: |
          ./hack/go-test-evidence plain "$TEST_EVIDENCE_RUN_ID" "$RUNNER_TEMP/plain.jsonl"
      - name: Run process tests
        id: process_tests
        if: ${{ !cancelled() && steps.attest.outcome == 'success' && steps.process_provision.outcome == 'success' && (steps.tests.outcome == 'success' || steps.tests.outcome == 'failure') }}
        env:
          TMPDIR: /tmp
        run: |
          ./hack/go-test-evidence process "$TEST_EVIDENCE_RUN_ID" "$RUNNER_TEMP/process.jsonl"
  publish:
    needs:
      - checks
    runs-on: ubuntu-26.04
    steps:
      - uses: actions/upload-artifact@v7
`

// tagCtlTWorkflowReformatted holds the same workflow in other valid forms:
// four-space indentation, sequences level with their key, quoted scalars, a
// quoted # and trailing comments, the matrix in another order, other display
// names, a key order that differs, a literal body that looks like a step, a
// folded body and a folded condition.
const tagCtlTWorkflowReformatted = `# A comment before the document.
name: 'fixture, reformatted'
on:
    push:
        branches:
        - "main"
permissions: {}   # nothing
jobs:
    checks:
        runs-on: "${{ matrix.runner }}"
        strategy:
            matrix:
                runner:
                - 'xcode-27'
                - ubuntu-26.04
        steps:
        -   uses: "actions/checkout@v7"
        -   name: 'Lint # untagged'
            uses: golangci/golangci-lint-action@v9
        -   uses: golangci/golangci-lint-action@v9
            name: Lint, process build
            with:
                args: "--build-tags=process"   # the process build
        -   with:
                args: '--build-tags process --build-tags rehearsal'
            uses: golangci/golangci-lint-action@v9
        -   id: "attest"
            run: ./hack/venue-attest-ci   # attests
        -   id: process_provision
            name: Provision, renamed
            if: "${{ steps.attest.outcome == 'success' }}"
            run: |
                # - id: process_provision
                ./hack/provision-fixture
        -   id: tests
            run: >-
                ./hack/go-test-evidence plain "$TEST_EVIDENCE_RUN_ID"
                "$RUNNER_TEMP/plain.jsonl"
        -   id: process_tests
            env:
                TMPDIR: '/tmp'
            if: >-
                ${{ !cancelled() && steps.attest.outcome == 'success'
                && steps.process_provision.outcome == 'success'
                && (steps.tests.outcome == 'success' || steps.tests.outcome == 'failure') }}
            run: ./hack/go-test-evidence process "$TEST_EVIDENCE_RUN_ID" "$RUNNER_TEMP/process.jsonl"
    publish:
        needs:
        - checks
        runs-on: ubuntu-26.04
        steps:
        - uses: actions/upload-artifact@v7
`

// tagCtlTProvisionIf is the condition line of tagCtlTProvisionBlock.
const tagCtlTProvisionIf = "        if: ${{ steps.attest.outcome == 'success' }}\n"

// tagCtlTProvisionBlock is the provision step of tagCtlTWorkflowFixture.
const tagCtlTProvisionBlock = `      - name: Provision
        id: process_provision
        if: ${{ steps.attest.outcome == 'success' }}
        run: ./hack/provision-fixture
`

// tagCtlTWorkflowRef returns the reference workflow as a fixture.
func tagCtlTWorkflowRef() tagCtlTFixture {
	return tagCtlTFixture{tagCtlTWorkflowFile: tagCtlTWorkflowFixture}
}

// tagCtlTProvisionAfterPlain moves the provision step after the plain suite
// with the given condition line in place of its own ("" for none).
func tagCtlTProvisionAfterPlain(cond string) tagCtlTFixture {
	moved := strings.Replace(tagCtlTProvisionBlock, tagCtlTProvisionIf, cond, 1)
	return tagCtlTWorkflowRef().
		with(tagCtlTWorkflowFile, tagCtlTProvisionBlock, "").
		with(tagCtlTWorkflowFile, "      - name: Run process tests\n", moved+"      - name: Run process tests\n")
}

// tagCtlTMakefile turns a fixture Makefile whose recipe lines start with >
// into one whose recipe lines start with a tab.
func tagCtlTMakefile(s string) string {
	return strings.ReplaceAll(s, "\n>", "\n\t")
}

// tagCtlTControlFixture is a control package that meets every rule.
var tagCtlTControlFixture = tagCtlTFixture{
	tagCtlTControlDir + "/main_test.go": `package control_test

import (
	"os"
	"testing"

	"github.com/zchee/claude-code-model-gateway/internal/venue"
)

func TestMain(m *testing.M) {
	venue.Require()
	os.Exit(m.Run())
}

func writeSentinel(t *testing.T, value string) {}
`,
	tagCtlTControlDir + "/default_test.go":   "//go:build !process\n\npackage control_test\n\nimport \"testing\"\n\nfunc TestSentinel(t *testing.T) { writeSentinel(t, \"default\") }\n",
	tagCtlTControlDir + "/process_test.go":   "//go:build process && !rehearsal\n\npackage control_test\n\nimport \"testing\"\n\nfunc TestSentinel(t *testing.T) { writeSentinel(t, \"process\") }\n",
	tagCtlTControlDir + "/rehearsal_test.go": "//go:build process && rehearsal\n\npackage control_test\n\nimport \"testing\"\n\nconst rehearsal = \"process,rehearsal\"\n\nfunc TestSentinel(t *testing.T) { writeSentinel(t, rehearsal) }\n",
	tagCtlTControlDir + "/README.md":         "Venue negative control.\n",
}

// TestTagControls reads the negative controls, the Makefile and the hosted
// workflow as data. Every build-tag set the project builds must select one
// sentinel test behind the venue guard, with the process and the rehearsal
// sentinels under exactly the constraints the negative control requires; every tag set
// must be formatted, checked and linted; and the process suite's
// prerequisites must be provisioned on both hosted runners only after a
// successful attestation. The readers' own rows run the same observations on
// fixtures: forms that must read the same, single defects that must be
// caught, and forms outside the readers' subsets, which must fail as test
// infrastructure rather than pass or blame the file.
func TestTagControls(t *testing.T) {
	root, err := os.OpenRoot(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("open module root: %v", err)
	}
	t.Cleanup(func() { _ = root.Close() })
	repo := tagCtlTRepo{root: root}
	mod, err := repo.read("go.mod")
	if err != nil {
		t.Fatalf("read go.mod: %v", err)
	}
	if !bytes.HasPrefix(mod, []byte("module github.com/zchee/claude-code-model-gateway\n")) {
		t.Fatalf("%s is not the module root", filepath.Join("..", ".."))
	}
	controls := func(tags ...string) func(tagCtlTFS) (any, error) {
		return func(src tagCtlTFS) (any, error) {
			d, err := tagCtlTSelect(src, tags)
			return len(d.Sentinels), err
		}
	}
	entry := func(tags ...string) func(tagCtlTFS) (any, error) {
		return func(src tagCtlTFS) (any, error) {
			d, err := tagCtlTSelect(src, tags)
			return d.EntryPoints, err
		}
	}
	equivalent := func(want string, tags ...string) func(tagCtlTFS) (any, error) {
		return func(src tagCtlTFS) (any, error) { return tagCtlTEquivalent(src, tags, want) }
	}
	makeRun := func(target, tool string, want ...string) func(tagCtlTFS) (any, error) {
		return func(src tagCtlTFS) (any, error) { return tagCtlTMakeRun(src, target, tool, want...) }
	}
	checks := func(observe func(c *tagCtlTChecks) (any, error)) func(tagCtlTFS) (any, error) {
		return func(src tagCtlTFS) (any, error) {
			c, err := tagCtlTLoadChecks(src)
			if err != nil {
				return nil, err
			}
			return observe(c)
		}
	}
	runners := checks(func(c *tagCtlTChecks) (any, error) { return c.runners() })
	lint := func(tags string) func(tagCtlTFS) (any, error) {
		return checks(func(c *tagCtlTChecks) (any, error) { return c.lintLegs(tags) })
	}
	order := func(id, other string) func(tagCtlTFS) (any, error) {
		return checks(func(c *tagCtlTChecks) (any, error) { return c.relation(id, other) })
	}
	gate := func(name string) func(tagCtlTFS) (any, error) {
		return func(src tagCtlTFS) (any, error) { return tagCtlTGate(src, name) }
	}
	policy := func(rule string) func(tagCtlTFS) (any, error) {
		return func(src tagCtlTFS) (any, error) { return tagCtlTPolicy(src, rule) }
	}
	unattested := checks(func(c *tagCtlTChecks) (any, error) { return c.unattested() })
	// on runs an observation on a fixture instead of the repository.
	on := func(fixture tagCtlTFixture, observe func(tagCtlTFS) (any, error)) func(tagCtlTFS) (any, error) {
		return func(tagCtlTFS) (any, error) { return observe(fixture) }
	}
	// fmtWant spells an expected modernize description; tags is the literal
	// description ("no tags", "tags=process", "tags=process,rehearsal"), so
	// the expectation does not pass through the normaliser it checks.
	fmtWant := func(mode, tags string) string { return "modernize " + mode + " tests " + tags + " mod=readonly" }
	wf := tagCtlTWorkflowFile
	ctl := tagCtlTControlDir

	tests := map[string]struct {
		observe func(repo tagCtlTFS) (any, error)
		want    any
		// wantErr is the start of the error the observation must end with.
		wantErr string
		// wantErrHas are parts the error must contain: the file and line it
		// comes from, and the construct it names.
		wantErrHas []string
	}{
		// The control package, as the venue's negative control builds it.
		"success: the default build of the controls selects one sentinel test": {
			// Catches a constraint change that drops the default sentinel from
			// the default build or compiles a second sentinel into it.
			observe: controls(),
			want:    1,
		},
		"success: the process build of the controls selects one sentinel test": {
			// Catches a process sentinel excluded from the process build, or a
			// rehearsal sentinel that the process build compiles as well.
			observe: controls("process"),
			want:    1,
		},
		"success: the process and rehearsal build of the controls selects one sentinel test": {
			// Catches a rehearsal build with no sentinel test, or with both the
			// process and the rehearsal sentinels.
			observe: controls("process", "rehearsal"),
			want:    1,
		},
		"success: the default build of the controls enters through the venue guard": {
			// Catches a default build whose entry point does not call the
			// venue guard first, or that has no entry point.
			observe: entry(),
			want:    []string{"guarded by venue.Require"},
		},
		"success: the process build of the controls enters through the venue guard": {
			// Catches a process build without the guarded entry point.
			observe: entry("process"),
			want:    []string{"guarded by venue.Require"},
		},
		"success: the process and rehearsal build of the controls enters through the venue guard": {
			// Catches an entry point excluded from the rehearsal build, or a
			// rehearsal file that brings a second, unguarded one.
			observe: entry("process", "rehearsal"),
			want:    []string{"guarded by venue.Require"},
		},
		"success: the process sentinel is built exactly when process is set and rehearsal is not": {
			// Catches the process sentinel left under the process tag alone,
			// which the rehearsal build would also compile.
			observe: equivalent("process && !rehearsal", "process"),
			want:    "equivalent to process && !rehearsal",
		},
		"success: the rehearsal sentinel is built exactly when process and rehearsal are both set": {
			// Catches a rehearsal sentinel under the rehearsal tag alone, which
			// selects the same file in every real build but a different one
			// when the rehearsal tag is set without the process tag.
			observe: equivalent("process && rehearsal", "process", "rehearsal"),
			want:    "equivalent to process && rehearsal",
		},

		// The Makefile: the invocations a recipe, or a repository script it
		// calls, contains, with their effective flags. These rows establish
		// presence only; whether make reaches an invocation is observed by the
		// granted Make gate.
		"success: fmt contains the untagged modernize rewrite": {
			// Catches a rehearsal run that replaces the untagged run.
			observe: makeRun("fmt", "modernize", fmtWant("-fix", "no tags")),
			want:    fmtWant("-fix", "no tags"),
		},
		"success: fmt contains the modernize rewrite of the process build": {
			// Catches a rehearsal run that replaces the process run.
			observe: makeRun("fmt", "modernize", fmtWant("-fix", "tags=process")),
			want:    fmtWant("-fix", "tags=process"),
		},
		"success: fmt contains a modernize rewrite of the process and rehearsal build": {
			// Catches a fmt recipe that never rewrites the files only the
			// rehearsal build compiles, or that sets the tags without keeping
			// module metadata read-only.
			observe: makeRun("fmt", "modernize", fmtWant("-fix", "tags=process,rehearsal")),
			want:    fmtWant("-fix", "tags=process,rehearsal"),
		},
		"success: fmt-check contains the untagged modernize check": {
			// Catches a rehearsal check that replaces the untagged check.
			observe: makeRun("fmt-check", "modernize", fmtWant("-fix -diff", "no tags")),
			want:    fmtWant("-fix -diff", "no tags"),
		},
		"success: fmt-check contains the modernize check of the process build": {
			// Catches a rehearsal check that replaces the process check.
			observe: makeRun("fmt-check", "modernize", fmtWant("-fix -diff", "tags=process")),
			want:    fmtWant("-fix -diff", "tags=process"),
		},
		"success: fmt-check contains a modernize check of the process and rehearsal build": {
			// Catches a fmt-check recipe that never checks the files only the
			// rehearsal build compiles, or checks them without test files.
			observe: makeRun("fmt-check", "modernize", fmtWant("-fix -diff", "tags=process,rehearsal")),
			want:    fmtWant("-fix -diff", "tags=process,rehearsal"),
		},
		"success: lint contains the untagged golangci-lint run": {
			// Catches a rehearsal lint run that replaces the untagged run.
			observe: makeRun("lint", "golangci-lint", "golangci-lint run untagged", "golangci-lint run inherited tags", "golangci-lint run no tags"),
			want:    "golangci-lint run untagged",
		},
		"success: lint contains the golangci-lint run of the process build": {
			// Catches a rehearsal lint run that replaces the process run.
			observe: makeRun("lint", "golangci-lint", "golangci-lint run tags=process"),
			want:    "golangci-lint run tags=process",
		},
		"success: lint contains a golangci-lint run of the process and rehearsal build": {
			// Catches a lint recipe that never analyses the rehearsal build.
			observe: makeRun("lint", "golangci-lint", "golangci-lint run tags=process,rehearsal"),
			want:    "golangci-lint run tags=process,rehearsal",
		},

		// The hosted workflow.
		"success: the checks job runs on both hosted runners": {
			// Catches a matrix that no longer reaches a runner, a fixed
			// runs-on beside an unused matrix, or a job condition.
			observe: runners,
			want:    []string{"ubuntu-26.04", "xcode-27"},
		},
		"success: every job of the workflow runs on an allowed runner": {
			// Catches a runner label outside the repository's allowlist.
			observe: policy("runners"),
			want:    []string{},
		},
		"success: every external action of the workflow is pinned at a major version only": {
			// Catches an action pinned at a full version or a commit.
			observe: policy("actions"),
			want:    []string{},
		},
		"success: every sequence of the workflow is in block style": {
			// Catches a flow-style sequence.
			observe: policy("sequences"),
			want:    []string{},
		},
		"success: the hosted lint keeps the untagged run on both runners": {
			// Catches a rehearsal lint step that replaces the untagged step.
			observe: lint("no tags"),
			want:    []string{"ubuntu-26.04", "xcode-27"},
		},
		"success: the hosted lint keeps the process build on both runners": {
			// Catches a rehearsal lint step that replaces the process step.
			observe: lint("tags=process"),
			want:    []string{"ubuntu-26.04", "xcode-27"},
		},
		"success: the hosted lint covers the process and rehearsal build on both runners": {
			// Catches a workflow that never lints the rehearsal build, lints it
			// on one runner, or lets its failure pass.
			observe: lint("tags=process,rehearsal"),
			want:    []string{"ubuntu-26.04", "xcode-27"},
		},
		"success: the checks job has exactly one provision step": {
			// Catches a workflow without the separate provision step, or with
			// one provision step per runner under the same identifier.
			observe: checks(func(c *tagCtlTChecks) (any, error) {
				n := 0
				for _, st := range c.steps {
					if st.id == "process_provision" {
						n++
					}
				}
				return n, nil
			}),
			want: 1,
		},
		"success: the steps the conditions name contain the attestation and the two suites": {
			// Catches an identifier moved to a step that does not contain the
			// attestation or the suite the conditions mean. Presence only: the
			// hosted log shows that the step ran it.
			observe: checks(func(c *tagCtlTChecks) (any, error) { return c.invokes(tagCtlTSuites) }),
			want:    tagCtlTReference.Invokes,
		},
		"success: the checks job attests before the plain suite": {
			// Catches a plain suite moved ahead of the attestation.
			observe: order("attest", "tests"),
			want:    "before",
		},
		"success: the plain suite runs before the process suite": {
			// Catches a process suite whose condition would read the plain
			// suite's outcome before it exists.
			observe: order("tests", "process_tests"),
			want:    "before",
		},
		"success: provisioning comes after the attestation": {
			// Catches provisioning on a runner that has not been attested yet.
			observe: order("attest", "process_provision"),
			want:    "before",
		},
		"success: provisioning comes before the process suite": {
			// Catches a workflow that still relies on the later, Linux-only
			// conformance bootstrap for Node and lsof.
			observe: order("process_provision", "process_tests"),
			want:    "before",
		},
		"success: the process suite carries the prescribed condition": {
			// Catches a process condition without the provision outcome, or
			// with any other change of meaning; spacing, case and the
			// expression wrapper do not count.
			observe: checks(func(c *tagCtlTChecks) (any, error) { return c.condition("process_tests", tagCtlTProcessCondition) }),
			want:    "the prescribed condition",
		},
		"success: the process suite's own step uses the short temporary directory": {
			// Catches a process suite that inherits the runner's long temporary
			// directory, whose socket paths exceed the Unix limit, or that sets
			// it only for the whole job.
			observe: checks(func(c *tagCtlTChecks) (any, error) { return c.stepEnv("process_tests", "TMPDIR") }),
			want:    "/tmp",
		},
		"success: when every step succeeds, provisioning and the process suite run on both runners": {
			// Catches a provision step limited to one runner or never run.
			observe: gate("everything succeeds"),
			want:    tagCtlTReference.Gates["everything succeeds"],
		},
		"success: a failed attestation skips provisioning and the process suite": {
			// Catches a provision step whose condition lets it run after a
			// failed attestation, for example always() or a tolerated failure.
			observe: gate("the attestation fails"),
			want:    tagCtlTReference.Gates["the attestation fails"],
		},
		"success: a skipped attestation skips provisioning and the process suite": {
			// Catches a provision step that runs when the attestation alone
			// was skipped and every other step succeeded.
			observe: gate("the attestation is skipped"),
			want:    tagCtlTReference.Gates["the attestation is skipped"],
		},
		"success: a failed plain suite skips neither provisioning nor the process suite": {
			// Catches a provision step after the plain suite with the default
			// condition, which a failed plain suite skips.
			observe: gate("the plain suite fails"),
			want:    tagCtlTReference.Gates["the plain suite fails"],
		},
		"success: a failed provision skips the process suite": {
			// Catches a process suite that runs after a failed provision.
			observe: gate("provisioning fails"),
			want:    tagCtlTReference.Gates["provisioning fails"],
		},
		"success: a skipped provision skips the process suite": {
			// Catches a process suite that runs when provisioning did not run.
			observe: gate("provisioning is skipped"),
			want:    tagCtlTReference.Gates["provisioning is skipped"],
		},
		"success: a cancelled run skips the process suite": {
			// Catches a process suite that runs after a cancellation.
			observe: gate("the run is cancelled during the plain suite"),
			want:    tagCtlTReference.Gates["the run is cancelled during the plain suite"],
		},
		"success: no setup-node step or provision step runs unless the attestation succeeded": {
			// Catches a setup-node step or the provision step placed before the
			// attestation, or run after it failed or was skipped. Any other
			// preparatory step is for the implementation review to identify.
			observe: unattested,
			want:    []string{},
		},

		// The control reader on fixtures.
		"success: reader: the reference controls satisfy both constraint rows": {
			// Anchors the constraint rows on a control package that meets them.
			observe: on(tagCtlTControlFixture, func(src tagCtlTFS) (any, error) {
				a, err := tagCtlTEquivalent(src, []string{"process"}, "process && !rehearsal")
				if err != nil {
					return nil, err
				}
				b, err := tagCtlTEquivalent(src, []string{"process", "rehearsal"}, "process && rehearsal")
				return []string{a, b}, err
			}),
			want: []string{"equivalent to process && !rehearsal", "equivalent to process && rehearsal"},
		},
		"success: reader: a constraint spelled another way is the same constraint": {
			// Catches a reader that compares constraint text rather than meaning.
			observe: on(tagCtlTControlFixture.with(ctl+"/process_test.go", "process && !rehearsal", "!(rehearsal || !process)"),
				equivalent("process && !rehearsal", "process")),
			want: "equivalent to process && !rehearsal",
		},
		"success: reader: a rehearsal sentinel under the rehearsal tag alone is caught": {
			// Catches a reader that evaluates only the three real builds.
			observe: on(tagCtlTControlFixture.with(ctl+"/rehearsal_test.go", "process && rehearsal", "rehearsal"),
				equivalent("process && rehearsal", "process", "rehearsal")),
			want: "rehearsal_test.go (rehearsal) differs from process && rehearsal when process=false rehearsal=true",
		},
		"success: reader: a platform in the sentinel's file name changes the selection": {
			// Catches a reader that ignores file-name constraints.
			observe: on(tagCtlTFixture{
				ctl + "/main_test.go":          tagCtlTControlFixture[ctl+"/main_test.go"],
				ctl + "/process_linux_test.go": tagCtlTControlFixture[ctl+"/process_test.go"],
				ctl + "/default_test.go":       tagCtlTControlFixture[ctl+"/default_test.go"],
				ctl + "/rehearsal_test.go":     tagCtlTControlFixture[ctl+"/rehearsal_test.go"],
			}, controls("process")),
			wantErr: `the selection for tags ["process"] differs between linux/amd64 cgo=false and darwin/arm64 cgo=false`,
		},
		"success: reader: a guard imported under another name still guards": {
			// Catches a reader that requires the default import names.
			observe: on(tagCtlTControlFixture.with(ctl+"/main_test.go", "import (\n\t\"os\"\n\t\"testing\"\n\n\t\"github.com/zchee/claude-code-model-gateway/internal/venue\"\n)\n\nfunc TestMain(m *testing.M) {\n\tvenue.Require()",
				"import (\n\t\"os\"\n\tstd \"testing\"\n\n\tguard \"github.com/zchee/claude-code-model-gateway/internal/venue\"\n)\n\nfunc TestMain(m *std.M) {\n\tguard.Require()").
				with(ctl+"/main_test.go", "t *testing.T, value", "t *std.T, value"), entry("process", "rehearsal")),
			want: []string{"guarded by venue.Require"},
		},
		"success: reader: an entry point that does not call the guard first is caught": {
			// Catches a reader that accepts a TestMain without the guard.
			observe: on(tagCtlTControlFixture.with(ctl+"/main_test.go", "\tvenue.Require()\n", "\tos.Getenv(\"X\")\n\tvenue.Require()\n"), entry()),
			want:    []string{"not guarded: the first statement is not a call of the venue guard"},
		},
		"success: reader: a TestMain that takes a *testing.T is not an entry point": {
			// Catches a reader that counts any function named TestMain.
			observe: on(tagCtlTControlFixture.with(ctl+"/main_test.go", "TestMain(m *testing.M)", "TestMain(m *testing.T)"), entry()),
			want:    []string(nil),
		},
		"success: reader: a TestSentinel that is not a test is not a sentinel test": {
			// Catches a reader that counts any function named TestSentinel.
			observe: on(tagCtlTControlFixture.with(ctl+"/default_test.go", "TestSentinel(t *testing.T)", "TestSentinel(t *testing.B)"), controls()),
			want:    0,
		},
		"success: reader: a release tag in a control constraint is outside the subset": {
			// Catches a reader that evaluates a release tag as false.
			observe: on(tagCtlTControlFixture.with(ctl+"/process_test.go", "process && !rehearsal", "process && !rehearsal && go1.26"), controls("process")),
			wantErr: tagCtlTUnsupported,
		},

		// The workflow reader on fixtures.
		"success: reader: the reference workflow meets every workflow row": {
			// Anchors the workflow rows on a workflow that meets them.
			observe: on(tagCtlTWorkflowRef(), tagCtlTWorkflowFacts),
			want:    tagCtlTReference,
		},
		"success: reader: the same workflow in other valid forms reads the same": {
			// Catches a reader that depends on indentation, quoting, comments,
			// display names, key order or the order of the matrix.
			observe: on(tagCtlTFixture{wf: tagCtlTWorkflowReformatted}, tagCtlTWorkflowFacts),
			want:    tagCtlTReference,
		},
		"success: reader: provisioning after the plain suite with its own condition is valid": {
			// Catches gating rows that demand one placement of the provision step.
			observe: on(tagCtlTProvisionAfterPlain("        if: ${{ !cancelled() && steps.attest.outcome == 'success' }}\n"), func(src tagCtlTFS) (any, error) {
				f, err := tagCtlTWorkflowFacts(src)
				if err != nil {
					return nil, err
				}
				return f.(tagCtlTFacts).Gates, nil
			}),
			want: tagCtlTReference.Gates,
		},
		"success: reader: provisioning after the plain suite without a condition is skipped by a failed plain suite": {
			// Catches a gating row that reads placement without the condition.
			observe: on(tagCtlTProvisionAfterPlain(""), gate("the plain suite fails")),
			want:    tagCtlTBoth("provision skipped, process suite skipped"),
		},
		"success: reader: a fixed runs-on beside an unused matrix runs on one runner": {
			// Catches a reader that takes the runners from the matrix alone.
			observe: on(tagCtlTWorkflowRef().with(wf, "    runs-on: ${{ matrix.runner }}", "    runs-on: ubuntu-26.04"), runners),
			want:    []string{"ubuntu-26.04"},
		},
		"success: reader: a lint step limited to one runner covers one runner": {
			// Catches a reader that counts a lint step its condition skips.
			observe: on(tagCtlTWorkflowRef().with(wf, "      - name: Lint the rehearsal build\n", "      - name: Lint the rehearsal build\n        if: matrix.runner == 'ubuntu-26.04'\n"), lint("tags=process,rehearsal")),
			want:    []string{"ubuntu-26.04"},
		},
		"success: reader: a lint step whose failure is tolerated covers no runner": {
			// Catches a reader that counts a lint step that cannot fail the job.
			observe: on(tagCtlTWorkflowRef().with(wf, "      - name: Lint the rehearsal build\n", "      - name: Lint the rehearsal build\n        continue-on-error: true\n"), lint("tags=process,rehearsal")),
			want:    []string{},
		},
		"success: reader: a runner outside the allowlist is caught": {
			// Catches a reader that reads only the checks job's runners.
			observe: on(tagCtlTWorkflowRef().with(wf, "    runs-on: ubuntu-26.04\n", "    runs-on: ubuntu-latest\n"), policy("runners")),
			want:    []string{"job publish runs on ubuntu-latest"},
		},
		"success: reader: an action pinned at a full version is caught": {
			// Catches a reader that accepts any version after the @.
			observe: on(tagCtlTWorkflowRef().with(wf, "actions/upload-artifact@v7", "actions/upload-artifact@v7.0.1"), policy("actions")),
			want:    []string{"actions/upload-artifact@v7.0.1 is not pinned at a major version only"},
		},
		"success: reader: an action pinned at a commit is caught": {
			// Catches a reader that accepts a commit in place of a major version.
			observe: on(tagCtlTWorkflowRef().with(wf, "actions/checkout@v7", "actions/checkout@0123456789abcdef0123456789abcdef01234567"), policy("actions")),
			want:    []string{"actions/checkout@0123456789abcdef0123456789abcdef01234567 is not pinned at a major version only"},
		},
		"success: reader: a flow sequence is caught": {
			// Catches a reader that reads a flow sequence as a scalar.
			observe: on(tagCtlTWorkflowRef().with(wf, "    branches:\n      - main\n", "    branches: [main]\n"), policy("sequences")),
			want:    []string{"a flow sequence [main]"},
		},
		"success: reader: a tolerated attestation failure is not a successful outcome": {
			// Catches a reader that takes the successful conclusion of a
			// tolerated failure for a successful outcome: the provision step,
			// which reads the outcome, must stay unrun.
			observe: on(tagCtlTWorkflowRef().with(wf, "        id: attest\n", "        id: attest\n        continue-on-error: true\n"), unattested),
			want:    []string{},
		},
		"success: reader: a provision step that always runs is caught": {
			// Catches a reader that searches the condition for a success check.
			observe: on(tagCtlTWorkflowRef().with(wf, "        id: process_provision\n"+tagCtlTProvisionIf, "        id: process_provision\n        if: ${{ always() || steps.attest.outcome == 'success' }}\n"), gate("the attestation fails")),
			want:    tagCtlTBoth("provision runs, process suite skipped"),
		},
		"success: reader: a setup-node step before the attestation is caught": {
			// Catches a reader that checks only the provision step.
			observe: on(tagCtlTWorkflowRef().with(wf, "      - name: Attest hosted runner\n", "      - uses: actions/setup-node@v7\n      - name: Attest hosted runner\n"), unattested),
			want: []string{
				"actions/setup-node@v7 runs on ubuntu-26.04 when the attestation failed",
				"actions/setup-node@v7 runs on xcode-27 when the attestation failed",
				"actions/setup-node@v7 runs on ubuntu-26.04 when the attestation was skipped",
				"actions/setup-node@v7 runs on xcode-27 when the attestation was skipped",
			},
		},
		"success: reader: a process condition without the provision outcome is caught": {
			// Catches a reader that decides the process suite by placement.
			observe: on(tagCtlTWorkflowRef().with(wf, " && steps.process_provision.outcome == 'success'", ""), gate("provisioning is skipped")),
			want:    tagCtlTBoth("provision skipped, process suite runs"),
		},
		"success: reader: a duplicate key is invalid YAML": {
			// Catches a reader that keeps one of two values for a key.
			observe: on(tagCtlTWorkflowRef().with(wf, "        id: process_tests\n", "        id: process_tests\n        id: tests\n"), tagCtlTWorkflowFacts),
			wantErr: "invalid YAML at line ",
		},
		"success: reader: a flow mapping elsewhere does not break a row": {
			// Catches a reader whose unsupported node supplies or hides keys of
			// its neighbours.
			observe: on(tagCtlTWorkflowRef().with(wf, "permissions: {}\n", "permissions: {contents: read}\n"), runners),
			want:    []string{"ubuntu-26.04", "xcode-27"},
		},
		"success: reader: a flow mapping the row reads is outside the subset": {
			// Catches a reader that reads a flow mapping as empty.
			observe: on(tagCtlTWorkflowRef().with(wf, "        with:\n          args: --build-tags process\n", "        with: {args: --build-tags process}\n"), lint("tags=process")),
			wantErr: tagCtlTUnsupported,
		},
		"success: reader: an alias is outside the subset": {
			// Catches a reader that reads an alias as a runner label.
			observe: on(tagCtlTWorkflowRef().with(wf, "    runs-on: ${{ matrix.runner }}", "    runs-on: *runner"), runners),
			wantErr: tagCtlTUnsupported,
		},
		"success: reader: a tab in the indentation is outside the subset": {
			// Catches a reader that counts a tab as indentation.
			observe: on(tagCtlTWorkflowRef().with(wf, "      - uses: actions/checkout@v7\n", "\t- uses: actions/checkout@v7\n"), runners),
			wantErr: tagCtlTUnsupported,
		},
		"success: reader: a function the evaluator does not model is outside the subset": {
			// Catches an evaluator that guesses the value of a function.
			observe:    on(tagCtlTWorkflowRef().with(wf, "        id: process_provision\n"+tagCtlTProvisionIf, "        id: process_provision\n        if: hashFiles('go.sum') != ''\n"), gate("everything succeeds")),
			wantErr:    tagCtlTUnsupported,
			wantErrHas: []string{"function hashfiles with arguments", ".github/workflows/test.yaml line 32, step process_provision"},
		},
		"success: reader: a result that depends on an event is outside the subset": {
			// Catches an evaluator that takes an unknown value as true or false.
			observe:    on(tagCtlTWorkflowRef().with(wf, "        id: process_provision\n"+tagCtlTProvisionIf, "        id: process_provision\n        if: github.event_name == 'push'\n"), gate("everything succeeds")),
			wantErr:    tagCtlTUnsupported,
			wantErrHas: []string{"the result depends on github.event_name", ".github/workflows/test.yaml line 32, step process_provision"},
		},

		// The Make and shell readers on fixtures.
		"success: reader: a scoped export reaches the tool": {
			// Catches a reader that requires GOFLAGS on the tool's own command.
			observe: on(tagCtlTFixture{"Makefile": tagCtlTMakefile("fmt:\n>(export GOFLAGS='-mod=readonly -tags=process,rehearsal'; modernize -fix -- ./...)\n")},
				makeRun("fmt", "modernize", fmtWant("-fix", "tags=process,rehearsal"))),
			want: fmtWant("-fix", "tags=process,rehearsal"),
		},
		"success: reader: an export of the target reaches the tool": {
			// Catches a reader that ignores Make's exported variables.
			observe: on(tagCtlTFixture{"Makefile": tagCtlTMakefile("fmt: export GOFLAGS = -mod=readonly -tags=process,rehearsal\nfmt:\n>@modernize -fix ./...\n")},
				makeRun("fmt", "modernize", fmtWant("-fix", "tags=process,rehearsal"))),
			want: fmtWant("-fix", "tags=process,rehearsal"),
		},
		"success: reader: a shared script of the repository is read with the shell's rules": {
			// Catches a reader that stops at the script, or reads it with
			// Make's rules ($$ and $(...) mean other things there).
			observe: on(tagCtlTFixture{
				"Makefile":        tagCtlTMakefile("fmt: tagged\ntagged:\n>./hack/fmt-tagged\n"),
				"hack/fmt-tagged": "#!/bin/sh\nset -eu\nflags=$(printf '%s' x)\nGOFLAGS='-mod=readonly -tags=process,rehearsal' exec modernize -fix -- ./...\n",
			}, makeRun("fmt", "modernize", fmtWant("-fix", "tags=process,rehearsal"))),
			want: fmtWant("-fix", "tags=process,rehearsal"),
		},
		"success: reader: a tool started through go run is found": {
			// Catches a reader that knows the tool only by its command name.
			observe: on(tagCtlTFixture{"Makefile": tagCtlTMakefile("lint:\n>go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.14.0 run --build-tags process,rehearsal\n")},
				makeRun("lint", "golangci-lint", "golangci-lint run tags=process,rehearsal")),
			want: "golangci-lint run tags=process,rehearsal",
		},
		"success: reader: build tags from GOFLAGS reach golangci-lint": {
			// Catches a reader that reads only the --build-tags flag.
			observe: on(tagCtlTFixture{"Makefile": tagCtlTMakefile("lint:\n>GOFLAGS=-tags=process,rehearsal golangci-lint run\n")},
				makeRun("lint", "golangci-lint", "golangci-lint run tags=process,rehearsal")),
			want: "golangci-lint run tags=process,rehearsal",
		},
		"success: reader: a mention of the tool that does not invoke it is not an invocation": {
			// Catches a reader that counts a tool name in printed text or a comment.
			observe: on(tagCtlTFixture{"Makefile": tagCtlTMakefile("fmt:\n>printf '%s\\n' \"GOFLAGS='-mod=readonly -tags=process,rehearsal' modernize -fix\" # modernize -fix\n")},
				makeRun("fmt", "modernize", fmtWant("-fix", "tags=process,rehearsal"))),
			want: "no such invocation; fmt contains []",
		},
		"success: reader: a check that skips test files is not the prescribed check": {
			// Catches a reader that ignores modernize's -test flag.
			observe: on(tagCtlTFixture{"Makefile": tagCtlTMakefile("fmt-check:\n>GOFLAGS='-mod=readonly -tags=process,rehearsal' modernize -fix -diff -test=false ./...\n")},
				makeRun("fmt-check", "modernize", fmtWant("-fix -diff", "tags=process,rehearsal"))),
			want: `no such invocation; fmt-check contains ["modernize -fix -diff without tests tags=process,rehearsal mod=readonly"]`,
		},
		"success: reader: tags chosen by a loop variable are outside the subset": {
			// Catches a reader that passes or blames a run whose tags it cannot know.
			observe: on(tagCtlTFixture{"Makefile": tagCtlTMakefile("fmt:\n>for t in process process,rehearsal; do GOFLAGS=\"-mod=readonly -tags=$$t\" modernize -fix ./...; done\n")},
				makeRun("fmt", "modernize", fmtWant("-fix", "tags=process,rehearsal"))),
			wantErr: tagCtlTUnsupported,
		},
		"success: reader: commands a Make function generates are outside the subset": {
			// Catches a reader that reads a generated recipe as having no run.
			observe: on(tagCtlTFixture{"Makefile": tagCtlTMakefile("comma := ,\nfmt:\n>$(foreach t,process process$(comma)rehearsal,GOFLAGS='-mod=readonly -tags=$(t)' modernize -fix ./...;)\n")},
				makeRun("fmt", "modernize", fmtWant("-fix", "tags=process,rehearsal"))),
			wantErr:    tagCtlTUnsupported,
			wantErrHas: []string{"a Make expression in the recipe of fmt at Makefile line 3"},
		},
		"success: reader: an invocation in a branch that never runs is reported as present": {
			// Pins the limit of the Make rows: they establish that a recipe
			// contains an invocation, not that make reaches it; the granted
			// Make gate observes that.
			observe: on(tagCtlTFixture{"Makefile": tagCtlTMakefile("fmt:\n>if false; then GOFLAGS='-mod=readonly -tags=process,rehearsal' modernize -fix -- ./...; fi\n")},
				makeRun("fmt", "modernize", fmtWant("-fix", "tags=process,rehearsal"))),
			want: fmtWant("-fix", "tags=process,rehearsal"),
		},
		"success: reader: an explicitly untagged lint invocation is the untagged run": {
			// Catches a row that accepts only a run inheriting the caller's flags.
			observe: on(tagCtlTFixture{"Makefile": tagCtlTMakefile("lint:\n>GOFLAGS=-mod=readonly golangci-lint run\n")},
				makeRun("lint", "golangci-lint", "golangci-lint run untagged", "golangci-lint run inherited tags", "golangci-lint run no tags")),
			want: "golangci-lint run untagged",
		},
		"success: reader: a prerequisite inherits the target's exported variable": {
			// Catches a reader that visits a prerequisite without the
			// target-specific variables of the target it is built for.
			observe: on(tagCtlTFixture{"Makefile": tagCtlTMakefile("fmt: export GOFLAGS = -mod=readonly -tags=process,rehearsal\nfmt: rewrite\nrewrite:\n>modernize -fix -- ./...\n")},
				makeRun("fmt", "modernize", fmtWant("-fix", "tags=process,rehearsal"))),
			want: fmtWant("-fix", "tags=process,rehearsal"),
		},
		"success: reader: a prerequisite that redefines an inherited variable is outside the subset": {
			// Catches a reader that picks one of two values for an inherited variable.
			observe: on(tagCtlTFixture{"Makefile": tagCtlTMakefile("fmt: export GOFLAGS = -mod=readonly -tags=process,rehearsal\nfmt: rewrite\nrewrite: GOFLAGS = -mod=readonly\nrewrite:\n>modernize -fix -- ./...\n")},
				makeRun("fmt", "modernize", fmtWant("-fix", "tags=process,rehearsal"))),
			wantErr:    tagCtlTUnsupported,
			wantErrHas: []string{"Makefile line 3: rewrite redefines the target-specific variable GOFLAGS"},
		},
		"success: reader: a repeated modifier cannot hide a private variable": {
			// Catches a reader that keeps only the last of several modifiers.
			observe: on(tagCtlTFixture{"Makefile": tagCtlTMakefile("fmt: private export GOFLAGS = -mod=readonly -tags=process,rehearsal\nfmt:\n>modernize -fix -- ./...\n")},
				makeRun("fmt", "modernize", fmtWant("-fix", "tags=process,rehearsal"))),
			wantErr:    tagCtlTUnsupported,
			wantErrHas: []string{"Makefile line 1: a private target-specific variable"},
		},
		"success: reader: a lint tag literally named none is not the untagged run": {
			// Catches a description that writes an empty tag set as a tag name.
			observe: on(tagCtlTFixture{"Makefile": tagCtlTMakefile("lint:\n>golangci-lint run --build-tags none\n")},
				makeRun("lint", "golangci-lint", "golangci-lint run untagged", "golangci-lint run inherited tags", "golangci-lint run no tags")),
			want: `no such invocation; lint contains ["golangci-lint run tags=none"]`,
		},
		"success: reader: a script the recipe runs that cannot be read fails the row": {
			// Catches a reader that records an unreadable script as an ordinary command.
			observe: on(tagCtlTFixture{"Makefile": tagCtlTMakefile("lint:\n>./hack/missing\n")},
				makeRun("lint", "golangci-lint", "golangci-lint run tags=process,rehearsal")),
			wantErr: "the recipe of lint at Makefile line 2 runs hack/missing, which cannot be read",
		},
		"success: reader: a suite started through a repository wrapper is found": {
			// Catches a suite identity that does not follow a wrapper script.
			observe: on(func() tagCtlTFixture {
				f := tagCtlTWorkflowRef().with(wf, "./hack/go-test-evidence plain \"$TEST_EVIDENCE_RUN_ID\"", "./hack/ci-suite plain \"$TEST_EVIDENCE_RUN_ID\"")
				f["hack/ci-suite"] = "#!/bin/sh\nset -eu\nexec ./hack/go-test-evidence \"$@\"\n"
				f["hack/go-test-evidence"] = "#!/bin/sh\nexec go test ./...\n"
				return f
			}(), checks(func(c *tagCtlTChecks) (any, error) { return c.invokes(tagCtlTSuites) })),
			want: tagCtlTReference.Invokes,
		},
		"success: reader: a constant-true job condition keeps both runners": {
			// Catches a reader that rejects every job condition.
			observe: on(tagCtlTWorkflowRef().with(wf, "    runs-on: ${{ matrix.runner }}\n", "    if: ${{ true }}\n    runs-on: ${{ matrix.runner }}\n"), runners),
			want:    []string{"ubuntu-26.04", "xcode-27"},
		},
		"success: reader: a constant-false job condition runs on no runner": {
			// Catches a reader that ignores the job condition.
			observe: on(tagCtlTWorkflowRef().with(wf, "    runs-on: ${{ matrix.runner }}\n", "    if: false\n    runs-on: ${{ matrix.runner }}\n"), runners),
			want:    []string{},
		},
		"success: reader: a job condition on the event is outside the subset": {
			// Catches a reader that guesses a job condition it cannot value.
			observe:    on(tagCtlTWorkflowRef().with(wf, "    runs-on: ${{ matrix.runner }}\n", "    if: github.event_name == 'push'\n    runs-on: ${{ matrix.runner }}\n"), runners),
			wantErr:    tagCtlTUnsupported,
			wantErrHas: []string{"the result depends on github.event_name", ".github/workflows/test.yaml line 14, job condition"},
		},
		"success: reader: a job that never runs covers no lint": {
			// Catches lint coverage counted on a job whose condition is false.
			observe: on(tagCtlTWorkflowRef().with(wf, "    runs-on: ${{ matrix.runner }}\n", "    if: false\n    runs-on: ${{ matrix.runner }}\n"), lint("tags=process,rehearsal")),
			want:    []string{},
		},
		"success: reader: a flow mapping that may hold a flow sequence fails the sequence policy closed": {
			// Catches a policy that reports block style over a node it did not inspect.
			observe: on(tagCtlTWorkflowRef().with(wf, "permissions: {}\n", "permissions: {contents: [read]}\n"), policy("sequences")),
			wantErr: tagCtlTUnsupported,
		},
		"success: reader: a docker reference is outside the action policy": {
			// Catches a policy that exempts every docker reference, mutable tags included.
			observe: on(tagCtlTWorkflowRef().with(wf, "actions/checkout@v7", "docker://alpine:3"), policy("actions")),
			wantErr: tagCtlTUnsupported,
		},
		"success: reader: the value of || compared with == is outside the subset": {
			// Catches an evaluator that reduces a logical operator's value to a
			// Boolean where the expression compares that value.
			observe:    on(tagCtlTWorkflowRef().with(wf, "        id: process_provision\n"+tagCtlTProvisionIf, "        id: process_provision\n        if: ${{ (steps.attest.outcome || 'skipped') == 'success' }}\n"), gate("everything succeeds")),
			wantErr:    tagCtlTUnsupported,
			wantErrHas: []string{"the value of && or || compared with ==", ".github/workflows/test.yaml line 32, step process_provision"},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := tagCtlTObserve(tc.observe, repo)
			if tc.wantErr != "" {
				if err == nil || !strings.HasPrefix(err.Error(), tc.wantErr) {
					t.Fatalf("error = %v, observation %#v; want an error starting with %q", err, got, tc.wantErr)
				}
				for _, part := range tc.wantErrHas {
					if !strings.Contains(err.Error(), part) {
						t.Errorf("error = %v; want it to contain %q", err, part)
					}
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if diff := gocmp.Diff(tc.want, got); diff != "" {
				t.Errorf("observation (-want +got):\n%s", diff)
			}
		})
	}
}

// tagCtlTObserve runs one row's observation and turns a panic into an error
// of that row.
func tagCtlTObserve(observe func(tagCtlTFS) (any, error), repo tagCtlTFS) (got any, err error) {
	defer func() {
		if r := recover(); r != nil {
			got, err = nil, fmt.Errorf("observation panicked: %v", r)
		}
	}()
	return observe(repo)
}

// tagCtlTMaxFile bounds every file the rows read.
const tagCtlTMaxFile = 1 << 20

// tagCtlTControlDir is the negative-control test package, relative to the module root.
const tagCtlTControlDir = "internal/venue/testdata/control"

// tagCtlTVenuePath is the import path of the venue guard.
const tagCtlTVenuePath = "github.com/zchee/claude-code-model-gateway/internal/venue"

// tagCtlTUnsupported starts every message that says a reader met a valid form
// outside the subset it declares. Such a row fails without a verdict about the
// file it read.
const tagCtlTUnsupported = "test infrastructure: unsupported"

// tagCtlTFS is the set of files a row reads: the repository, or a fixture.
type tagCtlTFS interface {
	read(name string) ([]byte, error)
	list(dir string) ([]string, error)
}

// tagCtlTRepo reads repository files through a root opened on the module directory.
type tagCtlTRepo struct{ root *os.Root }

func (r tagCtlTRepo) read(name string) ([]byte, error) {
	f, err := r.root.Open(name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", name)
	}
	data, err := io.ReadAll(io.LimitReader(f, tagCtlTMaxFile+1))
	if err != nil {
		return nil, err
	}
	if len(data) > tagCtlTMaxFile {
		return nil, fmt.Errorf("%s is larger than %d bytes", name, tagCtlTMaxFile)
	}
	return data, nil
}

func (r tagCtlTRepo) list(dir string) ([]string, error) {
	f, err := r.root.Open(dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	entries, err := f.ReadDir(-1)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() {
			names = append(names, e.Name())
		}
	}
	slices.Sort(names)
	return names, nil
}

// tagCtlTFixture is a fixture file set, keyed by slash-separated path.
type tagCtlTFixture map[string]string

func (f tagCtlTFixture) read(name string) ([]byte, error) {
	data, ok := f[path.Clean(name)]
	if !ok {
		return nil, fmt.Errorf("%s: %w", name, fs.ErrNotExist)
	}
	return []byte(data), nil
}

func (f tagCtlTFixture) list(dir string) ([]string, error) {
	var names []string
	for name := range f {
		if rest, ok := strings.CutPrefix(name, dir+"/"); ok && !strings.Contains(rest, "/") {
			names = append(names, rest)
		}
	}
	if len(names) == 0 {
		return nil, fmt.Errorf("%s: %w", dir, fs.ErrNotExist)
	}
	slices.Sort(names)
	return names, nil
}

// with returns a copy of f in which old, which must occur exactly once in the
// file name, is replaced by repl: one defect or one change of form per fixture.
func (f tagCtlTFixture) with(name, old, repl string) tagCtlTFixture {
	out := maps.Clone(f)
	if n := strings.Count(f[name], old); n != 1 {
		out[name] = fmt.Sprintf("fixture edit: %q occurs %d times in %s", old, n, name)
		return out
	}
	out[name] = strings.Replace(f[name], old, repl, 1)
	return out
}

// tagCtlTPlatform is one platform a control build is selected for. The
// context is built from its zero value so that no host feature, release or
// tool tag takes part in the selection.
type tagCtlTPlatform struct {
	goos, goarch string
	cgo          bool
}

var tagCtlTPlatforms = []tagCtlTPlatform{
	{"linux", "amd64", false},
	{"linux", "amd64", true},
	{"darwin", "arm64", false},
	{"darwin", "arm64", true},
}

// tagCtlTKnownOS and tagCtlTKnownArch are the operating systems and
// architectures a build constraint or a file name may name.
var (
	tagCtlTKnownOS = []string{
		"aix", "android", "darwin", "dragonfly", "freebsd", "hurd", "illumos", "ios", "js", "linux",
		"nacl", "netbsd", "openbsd", "plan9", "solaris", "wasip1", "windows", "zos",
	}
	tagCtlTKnownArch = []string{
		"386", "amd64", "amd64p32", "arm", "arm64", "arm64be", "armbe", "loong64", "mips", "mips64",
		"mips64le", "mips64p32", "mips64p32le", "mipsle", "ppc", "ppc64", "ppc64le", "riscv", "riscv64",
		"s390", "s390x", "sparc", "sparc64", "wasm",
	}
)

// tagCtlTConstraintIdent reports whether a build constraint identifier is in
// the subset the control rows evaluate: the two project tags, the platform
// names and the compiler and cgo tags. A release, feature or other tool tag is
// outside it.
func tagCtlTConstraintIdent(name string) bool {
	switch name {
	case "process", "rehearsal", "cgo", "gc", "gccgo", "unix":
		return true
	}
	return slices.Contains(tagCtlTKnownOS, name) || slices.Contains(tagCtlTKnownArch, name)
}

// tagCtlTFileConstraint returns the //go:build expression of a Go file, or
// nil when it has none.
func tagCtlTFileConstraint(name string, data []byte) (constraint.Expr, error) {
	var expr constraint.Expr
	plus := false
	for line := range strings.SplitSeq(string(data), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "package ") {
			break
		}
		switch {
		case constraint.IsGoBuild(line):
			if expr != nil {
				return nil, fmt.Errorf("%s has more than one //go:build line", name)
			}
			parsed, err := constraint.Parse(line)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", name, err)
			}
			expr = parsed
		case constraint.IsPlusBuild(line):
			plus = true
		}
	}
	if plus && expr == nil {
		return nil, fmt.Errorf("%s: a // +build line without //go:build in %s", tagCtlTUnsupported, name)
	}
	return expr, nil
}

// tagCtlTNameConstraint returns the platform constraint Go reads from a file
// name (name_GOOS_GOARCH, name_GOOS or name_GOARCH), or nil.
func tagCtlTNameConstraint(name string) constraint.Expr {
	name = strings.TrimSuffix(strings.TrimSuffix(name, ".go"), "_test")
	i := strings.Index(name, "_")
	if i < 0 {
		return nil
	}
	l := strings.Split(name[i:], "_")
	n := len(l)
	switch {
	case n >= 2 && slices.Contains(tagCtlTKnownOS, l[n-2]) && slices.Contains(tagCtlTKnownArch, l[n-1]):
		return &constraint.AndExpr{X: &constraint.TagExpr{Tag: l[n-2]}, Y: &constraint.TagExpr{Tag: l[n-1]}}
	case slices.Contains(tagCtlTKnownOS, l[n-1]), slices.Contains(tagCtlTKnownArch, l[n-1]):
		return &constraint.TagExpr{Tag: l[n-1]}
	}
	return nil
}

// tagCtlTControlFiles reads every Go file of the control package.
func tagCtlTControlFiles(src tagCtlTFS) (map[string][]byte, error) {
	names, err := src.list(tagCtlTControlDir)
	if err != nil {
		return nil, err
	}
	files := map[string][]byte{}
	for _, name := range names {
		if !strings.HasSuffix(name, ".go") {
			continue
		}
		data, err := src.read(tagCtlTControlDir + "/" + name)
		if err != nil {
			return nil, err
		}
		files[name] = data
	}
	if len(files) == 0 {
		return nil, errors.New("the control package has no Go files")
	}
	return files, nil
}

// tagCtlTDecls is what one tag set's test binary of the control package is
// built from: the files that declare a selected TestSentinel test and, for
// each selected TestMain entry point, whether it calls the venue guard first.
type tagCtlTDecls struct {
	Sentinels   []string
	EntryPoints []string
}

// tagCtlTSelect selects the control files a test build with tags compiles on
// every platform of tagCtlTPlatforms and reads their test declarations. The
// selection must not depend on the platform.
func tagCtlTSelect(src tagCtlTFS, tags []string) (tagCtlTDecls, error) {
	files, err := tagCtlTControlFiles(src)
	if err != nil {
		return tagCtlTDecls{}, err
	}
	names := slices.Sorted(maps.Keys(files))
	for _, name := range names {
		expr, err := tagCtlTFileConstraint(name, files[name])
		if err != nil {
			return tagCtlTDecls{}, err
		}
		var bad error
		if expr != nil {
			expr.Eval(func(tag string) bool {
				if bad == nil && !tagCtlTConstraintIdent(tag) {
					bad = fmt.Errorf("%s: build constraint identifier %q in %s", tagCtlTUnsupported, tag, name)
				}
				return false
			})
		}
		if bad != nil {
			return tagCtlTDecls{}, bad
		}
	}
	var first tagCtlTDecls
	var firstLabel string
	for _, p := range tagCtlTPlatforms {
		ctx := build.Context{GOOS: p.goos, GOARCH: p.goarch, CgoEnabled: p.cgo, Compiler: "gc", BuildTags: tags}
		ctx.OpenFile = func(name string) (io.ReadCloser, error) {
			data, ok := files[path.Base(filepath.ToSlash(name))]
			if !ok {
				return nil, fmt.Errorf("%s: %w", name, fs.ErrNotExist)
			}
			return io.NopCloser(bytes.NewReader(data)), nil
		}
		var got tagCtlTDecls
		fset := token.NewFileSet()
		for _, name := range names {
			ok, err := ctx.MatchFile("control", name)
			if err != nil {
				return tagCtlTDecls{}, fmt.Errorf("match %s: %w", name, err)
			}
			if !ok || !strings.HasSuffix(name, "_test.go") {
				continue
			}
			file, err := parser.ParseFile(fset, name, files[name], parser.SkipObjectResolution)
			if err != nil {
				return tagCtlTDecls{}, err
			}
			for _, decl := range file.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok || fn.Recv != nil {
					continue
				}
				switch {
				case fn.Name.Name == "TestSentinel" && tagCtlTSignature(file, fn, "T"):
					got.Sentinels = append(got.Sentinels, name)
				case fn.Name.Name == "TestMain" && tagCtlTSignature(file, fn, "M"):
					got.EntryPoints = append(got.EntryPoints, tagCtlTGuard(file, fn))
				}
			}
		}
		label := fmt.Sprintf("%s/%s cgo=%t", p.goos, p.goarch, p.cgo)
		if firstLabel == "" {
			first, firstLabel = got, label
			continue
		}
		if diff := gocmp.Diff(first, got); diff != "" {
			return tagCtlTDecls{}, fmt.Errorf("the selection for tags %q differs between %s and %s (-first +later):\n%s", tags, firstLabel, label, diff)
		}
	}
	return first, nil
}

// tagCtlTSignature reports whether fn takes exactly one *testing.<kind> and
// returns nothing, the form go test runs as a test (T) or as the entry point
// (M).
func tagCtlTSignature(file *ast.File, fn *ast.FuncDecl, kind string) bool {
	params := fn.Type.Params
	if params.NumFields() != 1 || fn.Type.Results.NumFields() != 0 || fn.Type.TypeParams.NumFields() != 0 {
		return false
	}
	star, ok := params.List[0].Type.(*ast.StarExpr)
	return ok && tagCtlTImported(file, star.X, "testing", kind)
}

// tagCtlTGuard describes whether the first statement of an entry point is a
// call of the venue guard, under whatever name the file imports it.
func tagCtlTGuard(file *ast.File, fn *ast.FuncDecl) string {
	if fn.Body == nil || len(fn.Body.List) == 0 {
		return "not guarded: empty body"
	}
	stmt, ok := fn.Body.List[0].(*ast.ExprStmt)
	if !ok {
		return "not guarded: the first statement is not a call"
	}
	call, ok := stmt.X.(*ast.CallExpr)
	if !ok || len(call.Args) != 0 || !tagCtlTImported(file, call.Fun, tagCtlTVenuePath, "Require") {
		return "not guarded: the first statement is not a call of the venue guard"
	}
	return "guarded by venue.Require"
}

// tagCtlTImported reports whether expr names member of the package the file
// imports from importPath, through its default name, an alias or a dot import.
func tagCtlTImported(file *ast.File, expr ast.Expr, importPath, member string) bool {
	for _, imp := range file.Imports {
		p, err := strconv.Unquote(imp.Path.Value)
		if err != nil || p != importPath {
			continue
		}
		name := path.Base(p)
		if imp.Name != nil {
			name = imp.Name.Name
		}
		switch e := expr.(type) {
		case *ast.SelectorExpr:
			if x, ok := e.X.(*ast.Ident); ok && name != "." && name != "_" && x.Name == name && e.Sel.Name == member {
				return true
			}
		case *ast.Ident:
			if name == "." && e.Name == member {
				return true
			}
		}
	}
	return false
}

// tagCtlTEquivalent selects the one sentinel file the build with tags
// compiles and compares its whole constraint, the //go:build expression and
// the platform its name implies, with want as Boolean functions over every
// identifier either one names, including the assignments no supported build
// makes (the rehearsal tag without the process tag).
func tagCtlTEquivalent(src tagCtlTFS, tags []string, want string) (string, error) {
	decls, err := tagCtlTSelect(src, tags)
	if err != nil {
		return "", err
	}
	if len(decls.Sentinels) != 1 {
		return fmt.Sprintf("the build selects %d sentinel files", len(decls.Sentinels)), nil
	}
	name := decls.Sentinels[0]
	files, err := tagCtlTControlFiles(src)
	if err != nil {
		return "", err
	}
	got, err := tagCtlTFileConstraint(name, files[name])
	if err != nil {
		return "", err
	}
	if byName := tagCtlTNameConstraint(name); byName != nil {
		if got == nil {
			got = byName
		} else {
			got = &constraint.AndExpr{X: got, Y: byName}
		}
	}
	if got == nil {
		got = &constraint.TagExpr{Tag: "true"}
		got = &constraint.OrExpr{X: got, Y: &constraint.NotExpr{X: got}}
	}
	expected, err := constraint.Parse("//go:build " + want)
	if err != nil {
		return "", err
	}
	idents := map[string]bool{}
	for _, e := range []constraint.Expr{got, expected} {
		e.Eval(func(tag string) bool { idents[tag] = true; return false })
	}
	order := slices.Sorted(maps.Keys(idents))
	if len(order) > 12 {
		return "", fmt.Errorf("%s: %s names %d build constraint identifiers", tagCtlTUnsupported, name, len(order))
	}
	for bits := range 1 << len(order) {
		value := func(tag string) bool { return bits&(1<<slices.Index(order, tag)) != 0 }
		if got.Eval(value) != expected.Eval(value) {
			var at []string
			for _, tag := range order {
				at = append(at, fmt.Sprintf("%s=%t", tag, value(tag)))
			}
			return fmt.Sprintf("%s (%s) differs from %s when %s", name, got, want, strings.Join(at, " ")), nil
		}
	}
	return "equivalent to " + want, nil
}

// tagCtlTNode is one node of the YAML subset the workflow rows read: block
// mappings and block sequences, plain, single-quoted and double-quoted
// scalars, literal and folded block scalars, full-line and trailing comments,
// any consistent indentation, and the empty flow mapping {}. A flow sequence
// is kept as its own kind, because the repository's workflow rule forbids it.
// Any other form becomes an unsupported node: reading it fails the row with
// tagCtlTUnsupported, and it never supplies keys to its neighbours.
type tagCtlTNode struct {
	kind  byte // 's' scalar, 'm' mapping, 'q' block sequence, 'f' flow sequence, 'u' unsupported
	line  int
	text  string // the scalar value, or what makes the node unsupported
	keys  []string
	vals  map[string]*tagCtlTNode
	dups  map[string]int
	items []*tagCtlTNode
}

func (n *tagCtlTNode) unsupported() error {
	return fmt.Errorf("%s YAML form at line %d: %s", tagCtlTUnsupported, n.line, n.text)
}

// field returns the value of key in a mapping, or nil when the key is absent.
func (n *tagCtlTNode) field(key string) (*tagCtlTNode, error) {
	switch {
	case n == nil:
		return nil, nil
	case n.kind == 'u':
		return nil, n.unsupported()
	case n.kind == 's' && n.text == "":
		return nil, nil
	case n.kind != 'm':
		return nil, fmt.Errorf("line %d: expected a mapping holding %q", n.line, key)
	}
	if line, ok := n.dups[key]; ok {
		return nil, fmt.Errorf("invalid YAML at line %d: duplicate key %q", line, key)
	}
	return n.vals[key], nil
}

// scalar returns the value of a scalar node; ok is false when it is absent.
func (n *tagCtlTNode) scalar() (value string, ok bool, err error) {
	switch {
	case n == nil:
		return "", false, nil
	case n.kind == 'u':
		return "", false, n.unsupported()
	case n.kind != 's':
		return "", false, fmt.Errorf("line %d: expected a scalar", n.line)
	}
	return n.text, true, nil
}

// sequence returns the items of a block sequence.
func (n *tagCtlTNode) sequence() ([]*tagCtlTNode, error) {
	switch {
	case n == nil:
		return nil, nil
	case n.kind == 'u':
		return nil, n.unsupported()
	case n.kind == 'f':
		return nil, fmt.Errorf("%s YAML form at line %d: the contents of a flow sequence", tagCtlTUnsupported, n.line)
	case n.kind != 'q':
		return nil, fmt.Errorf("line %d: expected a sequence", n.line)
	}
	return n.items, nil
}

// path follows keys from n; a missing key gives nil.
func (n *tagCtlTNode) path(keys ...string) (*tagCtlTNode, error) {
	for _, key := range keys {
		next, err := n.field(key)
		if err != nil || next == nil {
			return nil, err
		}
		n = next
	}
	return n, nil
}

// tagCtlTYAML parses the declared subset line by line.
type tagCtlTYAML struct {
	lines []string
	i     int
}

// tagCtlTParseYAML parses one YAML document of the declared subset.
func tagCtlTParseYAML(data string) (*tagCtlTNode, error) {
	p := &tagCtlTYAML{lines: strings.Split(data, "\n")}
	p.skip()
	if p.i < len(p.lines) && strings.TrimRight(p.lines[p.i], " ") == "---" {
		p.i++
	}
	for n, line := range p.lines {
		if line == "---" || line == "..." || strings.HasPrefix(line, "--- ") || strings.HasPrefix(line, "%") {
			if n >= p.i {
				return nil, fmt.Errorf("%s YAML form at line %d: a document marker or directive", tagCtlTUnsupported, n+1)
			}
		}
	}
	p.skip()
	if p.i == len(p.lines) {
		return nil, errors.New("the YAML document is empty")
	}
	root, err := p.block(0)
	if err != nil {
		return nil, err
	}
	p.skip()
	if p.i < len(p.lines) {
		return nil, fmt.Errorf("invalid YAML at line %d: unexpected indentation", p.i+1)
	}
	return root, nil
}

// tagCtlTBlankLine reports whether a line holds nothing but spaces or a comment.
func tagCtlTBlankLine(line string) bool {
	trimmed := strings.TrimLeft(line, " \t")
	return trimmed == "" || trimmed[0] == '#'
}

func (p *tagCtlTYAML) skip() {
	for p.i < len(p.lines) && tagCtlTBlankLine(p.lines[p.i]) {
		p.i++
	}
}

// indent returns the indentation of the current line, which must not use a tab.
func (p *tagCtlTYAML) indent() (int, error) {
	line := p.lines[p.i]
	n := len(line) - len(strings.TrimLeft(line, " "))
	if n < len(line) && line[n] == '\t' {
		return 0, fmt.Errorf("%s YAML form at line %d: a tab in the indentation", tagCtlTUnsupported, p.i+1)
	}
	return n, nil
}

// tagCtlTSeqItem reports whether content starts a block sequence item.
func tagCtlTSeqItem(content string) bool {
	return content == "-" || strings.HasPrefix(content, "- ")
}

// block parses the node that starts on the next non-blank line.
func (p *tagCtlTYAML) block(minIndent int) (*tagCtlTNode, error) {
	p.skip()
	ind, err := p.indent()
	if err != nil {
		return nil, err
	}
	if ind < minIndent {
		return &tagCtlTNode{kind: 's', line: p.i + 1}, nil
	}
	if tagCtlTSeqItem(p.lines[p.i][ind:]) {
		return p.seq(ind)
	}
	return p.mapping(ind)
}

func (p *tagCtlTYAML) mapping(ind int) (*tagCtlTNode, error) {
	n := &tagCtlTNode{kind: 'm', line: p.i + 1, vals: map[string]*tagCtlTNode{}, dups: map[string]int{}}
	for {
		p.skip()
		if p.i == len(p.lines) {
			return n, nil
		}
		li, err := p.indent()
		if err != nil {
			return nil, err
		}
		if li < ind {
			return n, nil
		}
		if li > ind {
			return nil, fmt.Errorf("invalid YAML at line %d: unexpected indentation", p.i+1)
		}
		content := p.lines[p.i][ind:]
		if tagCtlTSeqItem(content) {
			return n, nil
		}
		lineNo := p.i + 1
		key, rest, ok, err := tagCtlTSplitKey(content, lineNo)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("invalid YAML at line %d: expected a key", lineNo)
		}
		p.i++
		val, err := p.value(ind, rest, lineNo, false)
		if err != nil {
			return nil, err
		}
		if _, seen := n.vals[key]; seen {
			n.dups[key] = lineNo
			continue
		}
		n.keys = append(n.keys, key)
		n.vals[key] = val
	}
}

func (p *tagCtlTYAML) seq(ind int) (*tagCtlTNode, error) {
	n := &tagCtlTNode{kind: 'q', line: p.i + 1}
	for {
		p.skip()
		if p.i == len(p.lines) {
			return n, nil
		}
		li, err := p.indent()
		if err != nil {
			return nil, err
		}
		if li < ind {
			return n, nil
		}
		if li > ind {
			return nil, fmt.Errorf("invalid YAML at line %d: unexpected indentation", p.i+1)
		}
		content := p.lines[p.i][ind:]
		if !tagCtlTSeqItem(content) {
			return n, nil
		}
		lineNo := p.i + 1
		after := content[1:]
		rest := strings.TrimLeft(after, " ")
		col := ind + 1 + len(after) - len(rest)
		var item *tagCtlTNode
		switch _, _, isKey, keyErr := tagCtlTSplitKey(rest, lineNo); {
		case rest == "" || rest[0] == '#':
			p.i++
			item, err = p.value(ind, "", lineNo, true)
		case tagCtlTSeqItem(rest):
			p.i++
			item = &tagCtlTNode{kind: 'u', line: lineNo, text: "a sequence nested on one line"}
			p.skipDeeper(ind)
		case keyErr != nil:
			return nil, keyErr
		case isKey:
			p.lines[p.i] = strings.Repeat(" ", col) + rest
			item, err = p.mapping(col)
		default:
			p.i++
			item, err = p.value(ind, rest, lineNo, true)
		}
		if err != nil {
			return nil, err
		}
		n.items = append(n.items, item)
	}
}

// skipDeeper consumes the lines indented deeper than ind, and blank lines.
func (p *tagCtlTYAML) skipDeeper(ind int) {
	for p.i < len(p.lines) {
		line := p.lines[p.i]
		if strings.TrimLeft(line, " \t") != "" && len(line)-len(strings.TrimLeft(line, " ")) <= ind {
			return
		}
		p.i++
	}
}

// value parses what follows "key:" or "- " on line lineNo, whose key or dash
// sits at indentation ind.
func (p *tagCtlTYAML) value(ind int, rest string, lineNo int, inSeq bool) (*tagCtlTNode, error) {
	rest = strings.TrimLeft(rest, " ")
	if rest == "" || rest[0] == '#' {
		p.skip()
		if p.i < len(p.lines) {
			li, err := p.indent()
			if err != nil {
				return nil, err
			}
			if li > ind {
				return p.block(ind + 1)
			}
			if li == ind && !inSeq && tagCtlTSeqItem(p.lines[p.i][li:]) {
				return p.seq(ind)
			}
		}
		return &tagCtlTNode{kind: 's', line: lineNo}, nil
	}
	opaque := func(kind byte, text string) (*tagCtlTNode, error) {
		p.skipDeeper(ind)
		return &tagCtlTNode{kind: kind, line: lineNo, text: text}, nil
	}
	switch rest[0] {
	case '|', '>':
		return p.blockScalar(ind, rest, lineNo)
	case '\'', '"':
		v, tail, err := tagCtlTQuoted(rest)
		if err != nil {
			return opaque('u', err.Error())
		}
		if tail = strings.TrimLeft(tail, " "); tail != "" && tail[0] != '#' {
			return nil, fmt.Errorf("invalid YAML at line %d: text after a quoted scalar", lineNo)
		}
		return &tagCtlTNode{kind: 's', line: lineNo, text: v}, nil
	case '{':
		if tagCtlTStripComment(rest) == "{}" {
			return &tagCtlTNode{kind: 'm', line: lineNo, vals: map[string]*tagCtlTNode{}, dups: map[string]int{}}, nil
		}
		return opaque('u', "a flow mapping")
	case '[':
		return opaque('f', tagCtlTStripComment(rest))
	case '&', '*', '!', '%', '@', '`', '?':
		return opaque('u', "an anchor, alias, tag or reserved indicator")
	}
	text := tagCtlTStripComment(rest)
	for p.i < len(p.lines) {
		line := p.lines[p.i]
		trimmed := strings.TrimLeft(line, " ")
		if trimmed == "" || trimmed[0] == '#' || len(line)-len(trimmed) <= ind {
			break
		}
		if _, _, isKey, _ := tagCtlTSplitKey(trimmed, p.i+1); isKey || tagCtlTSeqItem(trimmed) {
			return nil, fmt.Errorf("invalid YAML at line %d: a mapping or sequence inside a plain scalar", p.i+1)
		}
		text += " " + tagCtlTStripComment(trimmed)
		p.i++
	}
	return &tagCtlTNode{kind: 's', line: lineNo, text: text}, nil
}

// blockScalar reads a literal (|) or folded (>) block scalar with clip, strip
// (-) or keep (+) chomping. An explicit indentation indicator, and a folded
// scalar with more-indented lines, are outside the subset.
func (p *tagCtlTYAML) blockScalar(ind int, header string, lineNo int) (*tagCtlTNode, error) {
	header = tagCtlTStripComment(header)
	style, chomp := header[0], header[1:]
	if chomp != "" && chomp != "-" && chomp != "+" {
		p.skipDeeper(ind)
		return &tagCtlTNode{kind: 'u', line: lineNo, text: "a block scalar header " + strconv.Quote(header)}, nil
	}
	var body []string
	content := -1
	for p.i < len(p.lines) {
		line := p.lines[p.i]
		if strings.TrimLeft(line, " ") == "" {
			if content >= 0 && len(line) > content {
				body = append(body, line[content:])
			} else {
				body = append(body, "")
			}
			p.i++
			continue
		}
		li := len(line) - len(strings.TrimLeft(line, " "))
		if content < 0 {
			if li <= ind {
				break
			}
			content = li
		}
		if li < content {
			break
		}
		body = append(body, line[content:])
		p.i++
	}
	if style == '>' {
		folded := ""
		breaks := -1
		for _, line := range body {
			if line == "" {
				if breaks >= 0 {
					breaks++
				}
				continue
			}
			if line[0] == ' ' {
				return &tagCtlTNode{kind: 'u', line: lineNo, text: "a folded block scalar with more-indented lines"}, nil
			}
			switch {
			case breaks == 0:
				folded += " "
			case breaks > 0:
				folded += strings.Repeat("\n", breaks)
			}
			folded += line
			breaks = 0
		}
		trailing := max(breaks, 0)
		body = strings.Split(folded+strings.Repeat("\n", trailing), "\n")
	}
	text := strings.Join(body, "\n")
	switch chomp {
	case "-":
		text = strings.TrimRight(text, "\n")
	case "+":
		text += "\n"
	default:
		if text = strings.TrimRight(text, "\n"); text != "" {
			text += "\n"
		}
	}
	return &tagCtlTNode{kind: 's', line: lineNo, text: text}, nil
}

// tagCtlTStripComment removes a trailing comment from a plain value: a #
// that starts the value or follows a space.
func tagCtlTStripComment(s string) string {
	if strings.HasPrefix(s, "#") {
		return ""
	}
	if i := strings.Index(s, " #"); i >= 0 {
		s = s[:i]
	}
	return strings.TrimRight(s, " ")
}

// tagCtlTQuoted reads a single- or double-quoted scalar that ends on its line.
func tagCtlTQuoted(s string) (value, tail string, err error) {
	var b strings.Builder
	if s[0] == '\'' {
		for i := 1; i < len(s); i++ {
			if s[i] != '\'' {
				b.WriteByte(s[i])
				continue
			}
			if i+1 < len(s) && s[i+1] == '\'' {
				b.WriteByte('\'')
				i++
				continue
			}
			return b.String(), s[i+1:], nil
		}
		return "", "", errors.New("a single-quoted scalar continued on the next line")
	}
	for i := 1; i < len(s); i++ {
		switch s[i] {
		case '"':
			return b.String(), s[i+1:], nil
		case '\\':
			if i+1 == len(s) {
				return "", "", errors.New("a double-quoted scalar continued on the next line")
			}
			i++
			switch s[i] {
			case '\\', '"', '/', ' ':
				b.WriteByte(s[i])
			case 'n':
				b.WriteByte('\n')
			case 't':
				b.WriteByte('\t')
			default:
				return "", "", fmt.Errorf("the double-quoted escape \\%c", s[i])
			}
		default:
			b.WriteByte(s[i])
		}
	}
	return "", "", errors.New("a double-quoted scalar continued on the next line")
}

// tagCtlTSplitKey splits "key: value" or "key:"; ok is false when content
// is not a mapping entry. A complex key, an anchored or tagged key are outside
// the subset.
func tagCtlTSplitKey(content string, lineNo int) (key, rest string, ok bool, err error) {
	if content == "" {
		return "", "", false, nil
	}
	switch content[0] {
	case '\'', '"':
		k, tail, qerr := tagCtlTQuoted(content)
		if qerr != nil || !strings.HasPrefix(tail, ":") || (len(tail) > 1 && tail[1] != ' ') {
			return "", "", false, nil
		}
		return k, tail[1:], true, nil
	case '?', '&', '!', '*':
		if len(content) == 1 || content[1] == ' ' || content[0] != '?' {
			return "", "", false, fmt.Errorf("%s YAML form at line %d: a complex, anchored or tagged key", tagCtlTUnsupported, lineNo)
		}
	case '{', '[', '|', '>', '#', '-', '%', '@', '`':
		return "", "", false, nil
	}
	plain := content
	if i := strings.Index(plain, " #"); i >= 0 {
		plain = plain[:i]
	}
	for i := 0; i < len(plain); i++ {
		if plain[i] == ':' && (i+1 == len(plain) || plain[i+1] == ' ') {
			return strings.TrimRight(plain[:i], " "), content[i+1:], true, nil
		}
	}
	return "", "", false, nil
}

// tagCtlTWorkflowFile is the hosted workflow, relative to the module root.
const tagCtlTWorkflowFile = ".github/workflows/test.yaml"

// tagCtlTRunners are the runner labels the repository allows, and the
// operating system each one reports as runner.os.
var tagCtlTRunners = map[string]string{"ubuntu-26.04": "Linux", "xcode-27": "macOS", "windows-2025": "Windows"}

// tagCtlTWorkflow is the parsed hosted workflow.
type tagCtlTWorkflow struct {
	root *tagCtlTNode
	jobs []string
}

func tagCtlTLoadWorkflow(src tagCtlTFS) (*tagCtlTWorkflow, error) {
	data, err := src.read(tagCtlTWorkflowFile)
	if err != nil {
		return nil, err
	}
	root, err := tagCtlTParseYAML(string(data))
	if err != nil {
		return nil, err
	}
	jobs, err := root.field("jobs")
	if err != nil {
		return nil, err
	}
	if jobs == nil || jobs.kind != 'm' {
		return nil, errors.New("the workflow has no jobs mapping")
	}
	if len(jobs.dups) > 0 {
		for key, line := range jobs.dups {
			return nil, fmt.Errorf("invalid YAML at line %d: duplicate job %q", line, key)
		}
	}
	return &tagCtlTWorkflow{root: root, jobs: jobs.keys}, nil
}

func (w *tagCtlTWorkflow) job(name string) (*tagCtlTNode, error) {
	job, err := w.root.path("jobs", name)
	if err != nil {
		return nil, err
	}
	if job == nil {
		return nil, fmt.Errorf("the workflow has no %s job", name)
	}
	return job, nil
}

// tagCtlTLeg is one matrix leg of a job: the runner it runs on and its matrix values.
type tagCtlTLeg struct {
	runner string
	matrix map[string]string
}

// tagCtlTMatrixRef matches a runs-on value that names one matrix key.
var tagCtlTMatrixRef = regexp.MustCompile(`^\$\{\{\s*matrix\.([A-Za-z_][A-Za-z0-9_-]*)\s*\}\}$`)

// tagCtlTLegs resolves the legs of a job through its matrix, whatever the
// order of the matrix values. Include and exclude lists and a computed
// matrix are outside the subset.
func tagCtlTLegs(job *tagCtlTNode) ([]tagCtlTLeg, error) {
	if uses, err := job.field("uses"); err != nil || uses != nil {
		return nil, err
	}
	matrix, err := job.path("strategy", "matrix")
	if err != nil {
		return nil, err
	}
	legs := []map[string]string{{}}
	if matrix != nil {
		if matrix.kind != 'm' {
			return nil, fmt.Errorf("%s matrix at line %d: only a mapping of block sequences", tagCtlTUnsupported, matrix.line)
		}
		for _, key := range slices.Sorted(slices.Values(matrix.keys)) {
			if key == "include" || key == "exclude" {
				return nil, fmt.Errorf("%s matrix at line %d: %s", tagCtlTUnsupported, matrix.line, key)
			}
			node, err := matrix.field(key)
			if err != nil {
				return nil, err
			}
			items, err := node.sequence()
			if err != nil {
				return nil, err
			}
			var next []map[string]string
			for _, leg := range legs {
				for _, item := range items {
					value, _, err := item.scalar()
					if err != nil {
						return nil, err
					}
					l := maps.Clone(leg)
					l[key] = value
					next = append(next, l)
				}
			}
			legs = next
		}
	}
	runsOn, err := job.field("runs-on")
	if err != nil {
		return nil, err
	}
	var labels []string
	switch {
	case runsOn == nil:
		return nil, errors.New("a job without runs-on")
	case runsOn.kind == 's':
		labels = []string{runsOn.text}
	default:
		items, err := runsOn.sequence()
		if err != nil {
			return nil, err
		}
		for _, item := range items {
			value, _, err := item.scalar()
			if err != nil {
				return nil, err
			}
			labels = append(labels, value)
		}
	}
	var out []tagCtlTLeg
	for _, leg := range legs {
		var resolved []string
		for _, label := range labels {
			if m := tagCtlTMatrixRef.FindStringSubmatch(label); m != nil {
				value, ok := leg[m[1]]
				if !ok {
					return nil, fmt.Errorf("runs-on names matrix.%s, which the matrix does not define", m[1])
				}
				label = value
			} else if strings.Contains(label, "${{") {
				return nil, fmt.Errorf("%s runs-on expression %q", tagCtlTUnsupported, label)
			}
			resolved = append(resolved, label)
		}
		out = append(out, tagCtlTLeg{runner: strings.Join(resolved, "+"), matrix: leg})
	}
	return out, nil
}

// tagCtlTJobLegs returns the legs the job runs on: its matrix legs when it
// has no condition or its condition is true, none when the condition is
// false. A condition the evaluator cannot value, or one on a job with needs,
// is outside the subset. Every row that says a step runs reads these legs.
func tagCtlTJobLegs(job *tagCtlTNode) ([]tagCtlTLeg, error) {
	legs, err := tagCtlTLegs(job)
	if err != nil {
		return nil, err
	}
	cond, err := job.field("if")
	if err != nil || cond == nil {
		return legs, err
	}
	needs, err := job.field("needs")
	if err != nil {
		return nil, err
	}
	if needs != nil {
		return nil, fmt.Errorf("%s job condition at %s line %d: a job with needs", tagCtlTUnsupported, tagCtlTWorkflowFile, cond.line)
	}
	text, _, err := cond.scalar()
	if err != nil {
		return nil, err
	}
	toks, err := tagCtlTExprTokens(text)
	if err != nil {
		return nil, fmt.Errorf("%w (%s line %d, job condition)", err, tagCtlTWorkflowFile, cond.line)
	}
	for _, tok := range toks {
		if strings.HasPrefix(tok, "steps.") || strings.HasPrefix(tok, "matrix.") {
			return nil, fmt.Errorf("%s job condition at %s line %d: %s, a context a job condition cannot read", tagCtlTUnsupported, tagCtlTWorkflowFile, cond.line, tok)
		}
	}
	runs, err := tagCtlTCondition(text, true, &tagCtlTExprEnv{steps: map[string]tagCtlTRun{}})
	if err != nil {
		return nil, fmt.Errorf("%w (%s line %d, job condition)", err, tagCtlTWorkflowFile, cond.line)
	}
	if !runs {
		return nil, nil
	}
	return legs, nil
}

// tagCtlTStep is one step of a job.
type tagCtlTStep struct {
	index           int
	id              string
	name            string
	cond            string
	condLine        int
	hasCond         bool
	continueOnError bool
	uses            string
	run             string
	node            *tagCtlTNode
}

func tagCtlTSteps(job *tagCtlTNode) ([]tagCtlTStep, error) {
	node, err := job.field("steps")
	if err != nil {
		return nil, err
	}
	items, err := node.sequence()
	if err != nil {
		return nil, err
	}
	var steps []tagCtlTStep
	for i, item := range items {
		st := tagCtlTStep{index: i, node: item}
		for key, dst := range map[string]*string{"id": &st.id, "name": &st.name, "uses": &st.uses, "run": &st.run} {
			field, err := item.field(key)
			if err != nil {
				return nil, err
			}
			if *dst, _, err = field.scalar(); err != nil {
				return nil, err
			}
		}
		field, err := item.field("if")
		if err != nil {
			return nil, err
		}
		if st.cond, st.hasCond, err = field.scalar(); err != nil {
			return nil, err
		}
		st.condLine = item.line
		if field != nil {
			st.condLine = field.line
		}
		field, err = item.field("continue-on-error")
		if err != nil {
			return nil, err
		}
		coe, _, err := field.scalar()
		if err != nil {
			return nil, err
		}
		switch coe {
		case "", "false":
		case "true":
			st.continueOnError = true
		default:
			return nil, fmt.Errorf("%s expression: continue-on-error %q", tagCtlTUnsupported, coe)
		}
		steps = append(steps, st)
	}
	return steps, nil
}

// tagCtlTChecks is the checks job: its legs and its steps.
type tagCtlTChecks struct {
	src   tagCtlTFS
	job   *tagCtlTNode
	legs  []tagCtlTLeg
	steps []tagCtlTStep
}

func tagCtlTLoadChecks(src tagCtlTFS) (*tagCtlTChecks, error) {
	w, err := tagCtlTLoadWorkflow(src)
	if err != nil {
		return nil, err
	}
	job, err := w.job("checks")
	if err != nil {
		return nil, err
	}
	legs, err := tagCtlTJobLegs(job)
	if err != nil {
		return nil, err
	}
	steps, err := tagCtlTSteps(job)
	if err != nil {
		return nil, err
	}
	return &tagCtlTChecks{src: src, job: job, legs: legs, steps: steps}, nil
}

// step returns the index of the only step with id, or -1 when there is none.
func (c *tagCtlTChecks) step(id string) (int, error) {
	at := -1
	for i, st := range c.steps {
		if st.id != id {
			continue
		}
		if at >= 0 {
			return -1, fmt.Errorf("the step id %q is not unique", id)
		}
		at = i
	}
	return at, nil
}

// runners returns the runners the checks job's legs run on, sorted, and
// says when a job condition can skip them.
func (c *tagCtlTChecks) runners() ([]string, error) {
	out := []string{}
	for _, leg := range c.legs {
		if !slices.Contains(out, leg.runner) {
			out = append(out, leg.runner)
		}
	}
	slices.Sort(out)
	return out, nil
}

// relation says whether the step with id runs before or after the step with other.
func (c *tagCtlTChecks) relation(id, other string) (string, error) {
	at, err := c.step(id)
	if err != nil {
		return "", err
	}
	ref, err := c.step(other)
	if err != nil {
		return "", err
	}
	switch {
	case at < 0:
		return "no " + id + " step", nil
	case ref < 0:
		return "no " + other + " step", nil
	case at < ref:
		return "before", nil
	}
	return "after", nil
}

// tagCtlTWalk calls visit for n and every node below it.
func tagCtlTWalk(n *tagCtlTNode, visit func(*tagCtlTNode)) {
	if n == nil {
		return
	}
	visit(n)
	for _, key := range n.keys {
		tagCtlTWalk(n.vals[key], visit)
	}
	for _, item := range n.items {
		tagCtlTWalk(item, visit)
	}
}

// tagCtlTPolicy lists what breaks one workflow rule of the repository:
// "runners" (every leg of every job on an allowed runner), "actions" (every
// action of another repository, owner/repo[/path]@vN, at a major version
// only; an action of this repository, ./path, has no version) or "sequences"
// (block style). A docker:// reference is outside the action rule, and a node
// the reader cannot inspect may hide a flow sequence: both fail the rule with
// tagCtlTUnsupported and their line.
func tagCtlTPolicy(src tagCtlTFS, rule string) ([]string, error) {
	w, err := tagCtlTLoadWorkflow(src)
	if err != nil {
		return nil, err
	}
	out := []string{}
	if rule == "sequences" {
		var opaque *tagCtlTNode
		tagCtlTWalk(w.root, func(n *tagCtlTNode) {
			switch {
			case n.kind == 'f':
				out = append(out, "a flow sequence "+n.text)
			case n.kind == 'u' && opaque == nil:
				opaque = n
			}
		})
		if opaque != nil {
			return nil, fmt.Errorf("%s YAML form at line %d: %s, which may hold a flow sequence", tagCtlTUnsupported, opaque.line, opaque.text)
		}
		return out, nil
	}
	major := regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_./-]+@v[0-9]+$`)
	for _, name := range w.jobs {
		job, err := w.job(name)
		if err != nil {
			return nil, err
		}
		switch rule {
		case "runners":
			legs, err := tagCtlTLegs(job)
			if err != nil {
				return nil, err
			}
			for _, leg := range legs {
				for label := range strings.SplitSeq(leg.runner, "+") {
					if _, ok := tagCtlTRunners[label]; !ok {
						out = append(out, fmt.Sprintf("job %s runs on %s", name, label))
					}
				}
			}
		case "actions":
			refs := []*tagCtlTNode{}
			if uses, err := job.field("uses"); err != nil {
				return nil, err
			} else if uses != nil {
				refs = append(refs, uses)
			}
			steps, err := tagCtlTSteps(job)
			if err != nil {
				return nil, err
			}
			for _, st := range steps {
				if uses, err := st.node.field("uses"); err != nil {
					return nil, err
				} else if uses != nil {
					refs = append(refs, uses)
				}
			}
			for _, ref := range refs {
				value, _, err := ref.scalar()
				if err != nil {
					return nil, err
				}
				if strings.HasPrefix(value, "docker://") {
					return nil, fmt.Errorf("%s action reference at line %d: %s", tagCtlTUnsupported, ref.line, value)
				}
				if strings.HasPrefix(value, "./") || major.MatchString(value) {
					continue
				}
				out = append(out, value+" is not pinned at a major version only")
			}
		}
	}
	return out, nil
}

// tagCtlTLintTags returns the build tags a golangci-lint action step passes
// in its args, sorted and joined, or "none".
func tagCtlTLintTags(st tagCtlTStep) (string, error) {
	node, err := st.node.path("with", "args")
	if err != nil {
		return "", err
	}
	args, _, err := node.scalar()
	if err != nil {
		return "", err
	}
	if strings.ContainsAny(args, "'\"$`\\") {
		return "", fmt.Errorf("%s lint args %q: quoting or expansion", tagCtlTUnsupported, args)
	}
	var tags []string
	fields := strings.Fields(args)
	for i := 0; i < len(fields); i++ {
		value, ok := strings.CutPrefix(fields[i], "--build-tags=")
		if fields[i] == "--build-tags" && i+1 < len(fields) {
			value, ok = fields[i+1], true
			i++
		}
		if ok {
			tags = append(tags, strings.Split(value, ",")...)
		}
	}
	return tagCtlTTagDesc(tags), nil
}

// tagCtlTTagDesc describes an explicit list of build tags: "no tags" when it
// is empty, otherwise "tags=" and the tags sorted, unique and comma-joined, so
// that a tag literally named none or inherited is never read as no tags.
func tagCtlTTagDesc(tags []string) string {
	tags = slices.DeleteFunc(slices.Clone(tags), func(s string) bool { return s == "" })
	slices.Sort(tags)
	tags = slices.Compact(tags)
	if len(tags) == 0 {
		return "no tags"
	}
	return "tags=" + strings.Join(tags, ",")
}

// lintLegs returns the runners on which a golangci-lint action step with the
// build tags want runs when every earlier step succeeded, and whose failure
// fails the job (no continue-on-error).
func (c *tagCtlTChecks) lintLegs(want string) ([]string, error) {
	out := []string{}
	for i, st := range c.steps {
		if !strings.HasPrefix(st.uses, "golangci/golangci-lint-action@") || st.continueOnError {
			continue
		}
		tags, err := tagCtlTLintTags(st)
		if err != nil {
			return nil, err
		}
		if tags != want {
			continue
		}
		for _, leg := range c.legs {
			ran, err := c.simulate(leg, tagCtlTScenario{}, i)
			if err != nil {
				return nil, err
			}
			if ran[i] && !slices.Contains(out, leg.runner) {
				out = append(out, leg.runner)
			}
		}
	}
	slices.Sort(out)
	return out, nil
}

// tagCtlTScenario forces the outcome of some steps, by id, or by position for
// the first step of the job; every other step that runs succeeds.
type tagCtlTScenario struct {
	byID      map[string]string
	firstStep string
}

// tagCtlTRun is the record of one step the way the steps context shows it.
type tagCtlTRun struct{ outcome, conclusion string }

// simulate runs the job's steps up to and including index upto on one leg
// under a scenario, the way the runner decides whether each step runs, and
// returns which steps ran.
func (c *tagCtlTChecks) simulate(leg tagCtlTLeg, sc tagCtlTScenario, upto int) ([]bool, error) {
	env := &tagCtlTExprEnv{leg: leg, steps: map[string]tagCtlTRun{}}
	ran := make([]bool, len(c.steps))
	for i := 0; i <= upto && i < len(c.steps); i++ {
		st := c.steps[i]
		forced := sc.byID[st.id]
		if st.id == "" {
			forced = ""
		}
		if i == 0 && sc.firstStep != "" {
			forced = sc.firstStep
		}
		run := false
		if forced != "skipped" {
			var err error
			run, err = tagCtlTCondition(st.cond, st.hasCond, env)
			if err != nil {
				return nil, fmt.Errorf("%w (%s line %d, step %s, on %s)", err, tagCtlTWorkflowFile, st.condLine, st.label(), leg.runner)
			}
		}
		rec := tagCtlTRun{outcome: "skipped", conclusion: "skipped"}
		if run {
			rec.outcome = cmp.Or(forced, "success")
			rec.conclusion = rec.outcome
			if rec.outcome == "failure" && st.continueOnError {
				rec.conclusion = "success"
			}
			env.failed = env.failed || rec.conclusion == "failure"
			env.cancelled = env.cancelled || rec.outcome == "cancelled"
		}
		if st.id != "" {
			env.steps[st.id] = rec
		}
		ran[i] = run
	}
	return ran, nil
}

func (st tagCtlTStep) label() string {
	return cmp.Or(st.id, st.name, st.uses, "unnamed")
}

// gate describes, for each leg, whether the provision step and the process
// suite run under a scenario.
func (c *tagCtlTChecks) gate(sc tagCtlTScenario, processOnly bool) (map[string]string, error) {
	provision, err := c.step("process_provision")
	if err != nil {
		return nil, err
	}
	process, err := c.step("process_tests")
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, leg := range c.legs {
		switch {
		case process < 0:
			out[leg.runner] = "no process_tests step"
			continue
		case provision < 0 && !processOnly:
			out[leg.runner] = "no process_provision step"
			continue
		}
		ran, err := c.simulate(leg, sc, max(provision, process))
		if err != nil {
			return nil, err
		}
		word := map[bool]string{true: "runs", false: "skipped"}
		if processOnly {
			out[leg.runner] = "process suite " + word[ran[process]]
			continue
		}
		out[leg.runner] = "provision " + word[ran[provision]] + ", process suite " + word[ran[process]]
	}
	return out, nil
}

// unattested lists every setup-node step and the provision step when one
// runs on some leg although the attestation failed or was skipped. Other
// preparatory steps are not recognised here.
func (c *tagCtlTChecks) unattested() ([]string, error) {
	var targets []int
	for i, st := range c.steps {
		if st.id == "process_provision" || strings.HasPrefix(st.uses, "actions/setup-node@") {
			targets = append(targets, i)
		}
	}
	out := []string{}
	if len(targets) == 0 {
		return out, nil
	}
	scenarios := map[string]tagCtlTScenario{
		"the attestation failed":      {byID: map[string]string{"attest": "failure"}},
		"the attestation was skipped": {byID: map[string]string{"attest": "skipped"}},
	}
	for _, name := range slices.Sorted(maps.Keys(scenarios)) {
		for _, leg := range c.legs {
			ran, err := c.simulate(leg, scenarios[name], slices.Max(targets))
			if err != nil {
				return nil, err
			}
			for _, i := range targets {
				if ran[i] {
					out = append(out, fmt.Sprintf("%s runs on %s when %s", c.steps[i].label(), leg.runner, name))
				}
			}
		}
	}
	return out, nil
}

// invokes reports, for each step id, whether its run body, or a repository
// script it calls, contains a command whose leading words are the given ones.
// It shows presence only: whether the command is reached is the hosted log's.
func (c *tagCtlTChecks) invokes(want map[string][]string) (map[string]string, error) {
	out := map[string]string{}
	for id, words := range want {
		at, err := c.step(id)
		if err != nil {
			return nil, err
		}
		if at < 0 {
			out[id] = "no step"
			continue
		}
		out[id] = "does not contain " + strings.Join(words, " ")
		// The body is read first without following scripts, so that a
		// suite named in the body needs nothing else to be read; a body
		// that names a wrapper is read again, following the repository
		// scripts it calls.
		for _, src := range []tagCtlTFS{nil, c.src} {
			cmds, err := tagCtlTShell(src, c.steps[at].run, nil, "step "+id)
			if err != nil {
				return nil, err
			}
			if slices.ContainsFunc(cmds, func(cmd tagCtlTCommand) bool {
				return len(cmd.words) >= len(words) && slices.Equal(cmd.texts()[:len(words)], words) && cmd.resolved(len(words))
			}) {
				out[id] = "contains " + strings.Join(words, " ")
				break
			}
		}
	}
	return out, nil
}

// stepEnv returns one variable of the env mapping of the step with id.
func (c *tagCtlTChecks) stepEnv(id, name string) (string, error) {
	at, err := c.step(id)
	if err != nil || at < 0 {
		return "no " + id + " step", err
	}
	node, err := c.steps[at].node.path("env", name)
	if err != nil {
		return "", err
	}
	value, ok, err := node.scalar()
	if !ok {
		return "no " + name + " in the step's env", err
	}
	return value, err
}

// condition compares the condition of the step with id with want, token by
// token in GitHub's expression syntax.
func (c *tagCtlTChecks) condition(id, want string) (string, error) {
	at, err := c.step(id)
	if err != nil || at < 0 {
		return "no " + id + " step", err
	}
	got, err := tagCtlTExprTokens(c.steps[at].cond)
	if err != nil {
		return "", err
	}
	expected, err := tagCtlTExprTokens(want)
	if err != nil {
		return "", err
	}
	if slices.Equal(got, expected) {
		return "the prescribed condition", nil
	}
	return "differs: " + strings.Join(got, " "), nil
}

// tagCtlTExprTokens splits a GitHub expression, with or without its ${{ }}
// wrapper, into tokens: operators and parentheses, string literals as
// 'value', and names and property paths lowercased, since both compare
// without regard to case.
func tagCtlTExprTokens(expr string) ([]string, error) {
	s := strings.TrimSpace(expr)
	if inner, ok := strings.CutPrefix(s, "${{"); ok {
		if inner, ok = strings.CutSuffix(inner, "}}"); ok && !strings.Contains(inner, "${{") && !strings.Contains(inner, "}}") {
			s = inner
		}
	}
	if strings.Contains(s, "${{") {
		return nil, fmt.Errorf("%s expression %q: text around ${{ }}", tagCtlTUnsupported, expr)
	}
	var toks []string
	for i := 0; i < len(s); {
		c := s[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n':
			i++
		case strings.HasPrefix(s[i:], "&&"), strings.HasPrefix(s[i:], "||"), strings.HasPrefix(s[i:], "=="), strings.HasPrefix(s[i:], "!="):
			toks = append(toks, s[i:i+2])
			i += 2
		case c == '!' || c == '(' || c == ')':
			toks = append(toks, string(c))
			i++
		case c == '\'':
			var b strings.Builder
			j := i + 1
			for ; j < len(s); j++ {
				if s[j] == '\'' {
					if j+1 < len(s) && s[j+1] == '\'' {
						b.WriteByte('\'')
						j++
						continue
					}
					break
				}
				b.WriteByte(s[j])
			}
			if j == len(s) {
				return nil, fmt.Errorf("invalid expression %q: unterminated string", expr)
			}
			toks = append(toks, "'"+strings.ToLower(b.String())+"'")
			i = j + 1
		case c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z':
			j := i
			for j < len(s) && (s[j] == '_' || s[j] == '-' || s[j] == '.' || s[j] >= 'a' && s[j] <= 'z' || s[j] >= 'A' && s[j] <= 'Z' || s[j] >= '0' && s[j] <= '9') {
				j++
			}
			toks = append(toks, strings.ToLower(s[i:j]))
			i = j
		default:
			return nil, fmt.Errorf("%s expression %q at %q", tagCtlTUnsupported, expr, s[i:])
		}
	}
	return toks, nil
}

// tagCtlTExprEnv is what a step condition sees: the leg, the steps context
// and the job's status so far.
type tagCtlTExprEnv struct {
	leg       tagCtlTLeg
	steps     map[string]tagCtlTRun
	failed    bool
	cancelled bool
}

// tagCtlTValue is an expression value: a string, a Boolean, or unknown when it
// depends on a context the rows do not model (an output, an input, an event).
type tagCtlTValue struct {
	kind byte // 's', 'b', 'u'
	s    string
	b    bool
	why  string
	// logical marks the value of && or ||, which in GitHub's expressions is
	// one of the operands rather than a Boolean; the evaluator uses it only
	// where its truth is what counts.
	logical bool
}

func (v tagCtlTValue) truth() tagCtlTValue {
	switch v.kind {
	case 's':
		return tagCtlTValue{kind: 'b', b: v.s != ""}
	case 'u':
		return v
	}
	return v
}

// tagCtlTCondition decides whether a step with this condition runs: no
// condition means success(), and a condition without a status function is
// read as success() && (condition).
func tagCtlTCondition(cond string, has bool, env *tagCtlTExprEnv) (bool, error) {
	if !has {
		cond = "success()"
	}
	toks, err := tagCtlTExprTokens(cond)
	if err != nil {
		return false, err
	}
	status := false
	for i := 0; i+1 < len(toks); i++ {
		if slices.Contains([]string{"success", "failure", "always", "cancelled"}, toks[i]) && toks[i+1] == "(" {
			status = true
		}
	}
	if !status {
		toks = append([]string{"success", "(", ")", "&&", "("}, append(toks, ")")...)
	}
	p := &tagCtlTExprParser{toks: toks, env: env, src: cond}
	v, err := p.or()
	if err != nil {
		return false, err
	}
	if p.i != len(toks) {
		return false, fmt.Errorf("invalid expression %q", cond)
	}
	v = v.truth()
	if v.kind == 'u' {
		return false, fmt.Errorf("%s expression %q: the result depends on %s", tagCtlTUnsupported, cond, v.why)
	}
	return v.b, nil
}

// tagCtlTExprParser evaluates the subset: status functions, steps.<id>.outcome
// and .conclusion, matrix.<key>, runner.os, string and Boolean literals, ==,
// !=, !, && and || with parentheses. Outputs, inputs and other contexts are
// unknown values; anything else is outside the subset.
type tagCtlTExprParser struct {
	toks []string
	i    int
	env  *tagCtlTExprEnv
	src  string
}

func (p *tagCtlTExprParser) peek() string {
	if p.i < len(p.toks) {
		return p.toks[p.i]
	}
	return ""
}

func (p *tagCtlTExprParser) or() (tagCtlTValue, error) {
	v, err := p.and()
	for err == nil && p.peek() == "||" {
		p.i++
		var w tagCtlTValue
		if w, err = p.and(); err != nil {
			break
		}
		a, b := v.truth(), w.truth()
		switch {
		case a.kind == 'b' && a.b, b.kind == 'b' && b.b:
			v = tagCtlTValue{kind: 'b', b: true}
		case a.kind == 'u':
			v = a
		case b.kind == 'u':
			v = b
		default:
			v = tagCtlTValue{kind: 'b'}
		}
		v.logical = true
	}
	return v, err
}

func (p *tagCtlTExprParser) and() (tagCtlTValue, error) {
	v, err := p.compare()
	for err == nil && p.peek() == "&&" {
		p.i++
		var w tagCtlTValue
		if w, err = p.compare(); err != nil {
			break
		}
		a, b := v.truth(), w.truth()
		switch {
		case a.kind == 'b' && !a.b, b.kind == 'b' && !b.b:
			v = tagCtlTValue{kind: 'b'}
		case a.kind == 'u':
			v = a
		case b.kind == 'u':
			v = b
		default:
			v = tagCtlTValue{kind: 'b', b: true}
		}
		v.logical = true
	}
	return v, err
}

// not applies !, which binds tighter than a comparison.
func (p *tagCtlTExprParser) not() (tagCtlTValue, error) {
	if p.peek() != "!" {
		return p.primary()
	}
	p.i++
	v, err := p.not()
	if err != nil {
		return v, err
	}
	if v = v.truth(); v.kind == 'b' {
		v.b = !v.b
	}
	v.logical = false
	return v, nil
}

func (p *tagCtlTExprParser) compare() (tagCtlTValue, error) {
	v, err := p.not()
	if err != nil {
		return v, err
	}
	op := p.peek()
	if op != "==" && op != "!=" {
		return v, nil
	}
	p.i++
	w, err := p.not()
	if err != nil {
		return w, err
	}
	if v.logical || w.logical {
		return v, fmt.Errorf("%s expression %q: the value of && or || compared with %s", tagCtlTUnsupported, p.src, op)
	}
	switch {
	case v.kind == 'u':
		return v, nil
	case w.kind == 'u':
		return w, nil
	case v.kind != w.kind:
		return v, fmt.Errorf("%s expression %q: a comparison of a string with a Boolean", tagCtlTUnsupported, p.src)
	}
	eq := v.b == w.b
	if v.kind == 's' {
		eq = strings.EqualFold(v.s, w.s)
	}
	return tagCtlTValue{kind: 'b', b: eq == (op == "==")}, nil
}

func (p *tagCtlTExprParser) primary() (tagCtlTValue, error) {
	tok := p.peek()
	if tok == "" {
		return tagCtlTValue{}, fmt.Errorf("invalid expression %q: it ends early", p.src)
	}
	p.i++
	switch {
	case tok == "(":
		v, err := p.or()
		if err == nil && p.peek() != ")" {
			err = fmt.Errorf("invalid expression %q: missing )", p.src)
		}
		p.i++
		return v, err
	case strings.HasPrefix(tok, "'"):
		return tagCtlTValue{kind: 's', s: strings.Trim(tok, "'")}, nil
	case tok == "true" || tok == "false":
		return tagCtlTValue{kind: 'b', b: tok == "true"}, nil
	case p.peek() == "(":
		if p.i+1 >= len(p.toks) || p.toks[p.i+1] != ")" {
			return tagCtlTValue{}, fmt.Errorf("%s expression %q: function %s with arguments", tagCtlTUnsupported, p.src, tok)
		}
		p.i += 2
		env := p.env
		switch tok {
		case "success":
			return tagCtlTValue{kind: 'b', b: !env.failed && !env.cancelled}, nil
		case "failure":
			return tagCtlTValue{kind: 'b', b: env.failed}, nil
		case "cancelled":
			return tagCtlTValue{kind: 'b', b: env.cancelled}, nil
		case "always":
			return tagCtlTValue{kind: 'b', b: true}, nil
		}
		return tagCtlTValue{}, fmt.Errorf("%s expression %q: function %s", tagCtlTUnsupported, p.src, tok)
	}
	parts := strings.Split(tok, ".")
	switch {
	case len(parts) == 3 && parts[0] == "steps" && (parts[2] == "outcome" || parts[2] == "conclusion"):
		rec := p.env.steps[parts[1]]
		if parts[2] == "outcome" {
			return tagCtlTValue{kind: 's', s: rec.outcome}, nil
		}
		return tagCtlTValue{kind: 's', s: rec.conclusion}, nil
	case len(parts) >= 3 && parts[0] == "steps" && parts[2] == "outputs":
		return tagCtlTValue{kind: 'u', why: tok}, nil
	case len(parts) == 2 && parts[0] == "matrix":
		return tagCtlTValue{kind: 's', s: p.env.leg.matrix[parts[1]]}, nil
	case tok == "runner.os":
		if os, ok := tagCtlTRunners[p.env.leg.runner]; ok {
			return tagCtlTValue{kind: 's', s: os}, nil
		}
		return tagCtlTValue{kind: 'u', why: tok}, nil
	case len(parts) >= 2 && slices.Contains([]string{"github", "inputs", "env", "vars", "needs", "job", "runner", "secrets", "strategy"}, parts[0]):
		return tagCtlTValue{kind: 'u', why: tok}, nil
	}
	return tagCtlTValue{}, fmt.Errorf("%s expression %q at %q", tagCtlTUnsupported, p.src, tok)
}

// tagCtlTMakeFn stands, in expanded recipe text, for the result of a Make
// function the reader does not evaluate.
const tagCtlTMakeFn = '\x01'

// tagCtlTPart is one part of a shell word: literal text, a variable, "$@",
// a command substitution, or something the reader does not resolve.
type tagCtlTPart struct {
	kind byte // 'l', 'v', 'a', 'c', 'u'
	text string
}

// tagCtlTShTok is a shell word or an operator.
type tagCtlTShTok struct {
	op   string
	word []tagCtlTPart
}

// tagCtlTVal is the value of a word: its text, whether all of it is known,
// and the literal text after its last unknown part.
type tagCtlTVal struct {
	s    string
	ok   bool
	tail string
}

func tagCtlTLit(s string) tagCtlTVal { return tagCtlTVal{s: s, ok: true, tail: s} }

// tagCtlTCommand is one simple command a shell script executes: its words
// after expansion, the environment it inherits, or, for a command built at
// run time (eval, sh -c, xargs), the text it is built from.
type tagCtlTCommand struct {
	words     []tagCtlTVal
	env       map[string]tagCtlTVal
	generated string
	where     string
}

func (c tagCtlTCommand) texts() []string {
	out := make([]string, len(c.words))
	for i, w := range c.words {
		out[i] = w.s
	}
	return out
}

// resolved reports whether the first n words are fully known.
func (c tagCtlTCommand) resolved(n int) bool {
	for _, w := range c.words[:n] {
		if !w.ok {
			return false
		}
	}
	return true
}

// tagCtlTShLex splits a POSIX shell script into words and operators.
// Redirections and comments are dropped; a here-document and a backquote
// are outside the subset.
func tagCtlTShLex(src string) ([]tagCtlTShTok, error) {
	var toks []tagCtlTShTok
	for i := 0; i < len(src); {
		c := src[i]
		switch {
		case c == ' ' || c == '\t' || c == '\r':
			i++
		case c == '\\' && i+1 < len(src) && src[i+1] == '\n':
			i += 2
		case c == '#':
			for i < len(src) && src[i] != '\n' {
				i++
			}
		case c == '\n', c == ';', c == '&', c == '|', c == '(', c == ')':
			op := string(c)
			if i+1 < len(src) && (src[i:i+2] == ";;" || src[i:i+2] == "&&" || src[i:i+2] == "||") {
				op = src[i : i+2]
			}
			if op == "&" && i+1 < len(src) && src[i+1] == '>' {
				next, err := tagCtlTRedirect(src, i)
				if err != nil {
					return nil, err
				}
				i = next
				continue
			}
			toks = append(toks, tagCtlTShTok{op: op})
			i += len(op)
		case c == '<' || c == '>' || c >= '0' && c <= '9' && tagCtlTFdRedirect(src[i:]):
			next, err := tagCtlTRedirect(src, i)
			if err != nil {
				return nil, err
			}
			i = next
		default:
			word, next, err := tagCtlTShWord(src, i)
			if err != nil {
				return nil, err
			}
			toks = append(toks, tagCtlTShTok{word: word})
			i = next
		}
	}
	return toks, nil
}

// tagCtlTFdRedirect reports whether s starts with a descriptor number and a redirection.
func tagCtlTFdRedirect(s string) bool {
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	return i < len(s) && (s[i] == '<' || s[i] == '>')
}

// tagCtlTRedirect skips a redirection and its target word.
func tagCtlTRedirect(src string, i int) (int, error) {
	for i < len(src) && src[i] >= '0' && src[i] <= '9' {
		i++
	}
	if strings.HasPrefix(src[i:], "<<") && !strings.HasPrefix(src[i:], "<<<") {
		return 0, fmt.Errorf("%s shell form: a here-document", tagCtlTUnsupported)
	}
	for i < len(src) && strings.IndexByte("<>&|", src[i]) >= 0 {
		i++
	}
	for i < len(src) && (src[i] == ' ' || src[i] == '\t') {
		i++
	}
	_, next, err := tagCtlTShWord(src, i)
	return next, err
}

// tagCtlTShWord reads one word starting at i.
func tagCtlTShWord(src string, i int) ([]tagCtlTPart, int, error) {
	var parts []tagCtlTPart
	var lit strings.Builder
	flush := func() {
		if lit.Len() > 0 {
			parts = append(parts, tagCtlTPart{kind: 'l', text: lit.String()})
			lit.Reset()
		}
	}
	for i < len(src) && strings.IndexByte(" \t\r\n;&|()<>", src[i]) < 0 {
		switch c := src[i]; c {
		case '\\':
			if i+1 < len(src) && src[i+1] != '\n' {
				lit.WriteByte(src[i+1])
			}
			i += 2
		case '\'':
			end := strings.IndexByte(src[i+1:], '\'')
			if end < 0 {
				return nil, 0, errors.New("invalid shell: an unterminated single quote")
			}
			lit.WriteString(src[i+1 : i+1+end])
			i += end + 2
		case '"':
			i++
			for i < len(src) && src[i] != '"' {
				switch src[i] {
				case '\\':
					if i+1 < len(src) && strings.IndexByte("$`\"\\\n", src[i+1]) >= 0 {
						if src[i+1] != '\n' {
							lit.WriteByte(src[i+1])
						}
						i += 2
						continue
					}
					lit.WriteByte('\\')
					i++
				case '$':
					part, next, err := tagCtlTDollar(src, i)
					if err != nil {
						return nil, 0, err
					}
					if part.kind == 'l' {
						lit.WriteString(part.text)
					} else {
						flush()
						parts = append(parts, part)
					}
					i = next
				case '`':
					return nil, 0, fmt.Errorf("%s shell form: a backquote", tagCtlTUnsupported)
				default:
					lit.WriteByte(src[i])
					i++
				}
			}
			if i == len(src) {
				return nil, 0, errors.New("invalid shell: an unterminated double quote")
			}
			i++
		case '$':
			part, next, err := tagCtlTDollar(src, i)
			if err != nil {
				return nil, 0, err
			}
			if part.kind == 'l' {
				lit.WriteString(part.text)
			} else {
				flush()
				parts = append(parts, part)
			}
			i = next
		case '`':
			return nil, 0, fmt.Errorf("%s shell form: a backquote", tagCtlTUnsupported)
		default:
			lit.WriteByte(c)
			i++
		}
	}
	flush()
	return parts, i, nil
}

// tagCtlTDollar reads the expansion that starts with the $ at i.
func tagCtlTDollar(src string, i int) (tagCtlTPart, int, error) {
	if i+1 == len(src) {
		return tagCtlTPart{kind: 'l', text: "$"}, i + 1, nil
	}
	switch c := src[i+1]; {
	case strings.HasPrefix(src[i:], "$(("):
		end := tagCtlTShClose(src, i+2)
		if end < 0 {
			return tagCtlTPart{}, 0, errors.New("invalid shell: an unterminated arithmetic expansion")
		}
		return tagCtlTPart{kind: 'u', text: "an arithmetic expansion"}, end + 1, nil
	case c == '(':
		end := tagCtlTShClose(src, i+2)
		if end < 0 {
			return tagCtlTPart{}, 0, errors.New("invalid shell: an unterminated command substitution")
		}
		return tagCtlTPart{kind: 'c', text: src[i+2 : end]}, end + 1, nil
	case c == '{':
		depth := 0
		for j := i + 1; j < len(src); j++ {
			switch src[j] {
			case '{':
				depth++
			case '}':
				if depth--; depth == 0 {
					inner := src[i+2 : j]
					if tagCtlTShName(inner) {
						return tagCtlTPart{kind: 'v', text: inner}, j + 1, nil
					}
					return tagCtlTPart{kind: 'u', text: "${" + inner + "}"}, j + 1, nil
				}
			}
		}
		return tagCtlTPart{}, 0, errors.New("invalid shell: an unterminated parameter expansion")
	case c == '@':
		return tagCtlTPart{kind: 'a'}, i + 2, nil
	case strings.IndexByte("*#?$!-0123456789", c) >= 0:
		return tagCtlTPart{kind: 'u', text: src[i : i+2]}, i + 2, nil
	case c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z':
		j := i + 1
		for j < len(src) && tagCtlTShName(src[i+1:j+1]) {
			j++
		}
		return tagCtlTPart{kind: 'v', text: src[i+1 : j]}, j, nil
	}
	return tagCtlTPart{kind: 'l', text: "$"}, i + 1, nil
}

// tagCtlTShName reports whether s is a shell variable name.
func tagCtlTShName(s string) bool {
	for i, c := range s {
		if c != '_' && (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (i == 0 || c < '0' || c > '9') {
			return false
		}
	}
	return s != ""
}

// tagCtlTShClose returns the index of the ) that closes a $( whose body
// starts at j, or -1.
func tagCtlTShClose(s string, j int) int {
	depth := 0
	for j < len(s) {
		switch s[j] {
		case '\\':
			j += 2
			continue
		case '\'':
			k := strings.IndexByte(s[j+1:], '\'')
			if k < 0 {
				return -1
			}
			j += k + 2
			continue
		case '"':
			j++
			for j < len(s) && s[j] != '"' {
				switch {
				case s[j] == '\\':
					j++
				case strings.HasPrefix(s[j:], "$("):
					k := tagCtlTShClose(s, j+2)
					if k < 0 {
						return -1
					}
					j = k
				}
				j++
			}
		case '(':
			depth++
		case ')':
			if depth == 0 {
				return j
			}
			depth--
		}
		j++
	}
	return -1
}

// tagCtlTSh follows what a script executes: simple commands, compound
// commands, functions whose body runs "$@", command substitutions, exec,
// env, go run and go tool, and, when src is set, scripts of the repository
// the script runs.
type tagCtlTSh struct {
	src      tagCtlTFS
	vars     map[string]tagCtlTVal
	exported map[string]bool
	funcs    map[string][]tagCtlTShTok
	args     []tagCtlTVal
	hasArgs  bool
	depth    int
	cmds     *[]tagCtlTCommand
	where    string
}

// tagCtlTShell lists the commands script executes, with env as the
// environment it starts with.
func tagCtlTShell(src tagCtlTFS, script string, env map[string]tagCtlTVal, where string) ([]tagCtlTCommand, error) {
	var cmds []tagCtlTCommand
	sh := &tagCtlTSh{src: src, vars: map[string]tagCtlTVal{}, exported: map[string]bool{}, funcs: map[string][]tagCtlTShTok{}, cmds: &cmds, where: where}
	for name, v := range env {
		sh.vars[name], sh.exported[name] = v, true
	}
	err := sh.script(script)
	return cmds, err
}

func (sh *tagCtlTSh) script(text string) error {
	if sh.depth > 8 {
		return fmt.Errorf("%s shell form: calls nested more than eight deep in %s", tagCtlTUnsupported, sh.where)
	}
	toks, err := tagCtlTShLex(text)
	if err != nil {
		return fmt.Errorf("%w (in %s)", err, sh.where)
	}
	return sh.run(toks, 0)
}

func (sh *tagCtlTSh) clone() *tagCtlTSh {
	c := *sh
	c.vars, c.exported, c.funcs = maps.Clone(sh.vars), maps.Clone(sh.exported), maps.Clone(sh.funcs)
	c.depth++
	return &c
}

// tagCtlTWordText returns the text of a word that is one literal, or "".
func tagCtlTWordText(tok tagCtlTShTok) string {
	if tok.op == "" && len(tok.word) == 1 && tok.word[0].kind == 'l' {
		return tok.word[0].text
	}
	return ""
}

// run follows a token list; cond counts the enclosing compound commands, whose
// bodies may or may not run.
func (sh *tagCtlTSh) run(toks []tagCtlTShTok, cond int) error {
	conditional := false
	var scopes []*tagCtlTSh
	for i := 0; i < len(toks); {
		tok := toks[i]
		if tok.op != "" {
			switch tok.op {
			case "&&", "||":
				conditional = true
			case "(":
				scopes = append(scopes, sh.clone())
			case ")":
				if len(scopes) > 0 {
					saved := scopes[len(scopes)-1]
					scopes = scopes[:len(scopes)-1]
					sh.vars, sh.exported, sh.funcs = saved.vars, saved.exported, saved.funcs
				}
			default:
				conditional = false
			}
			i++
			continue
		}
		switch kw := tagCtlTWordText(tok); kw {
		case "if", "while", "until":
			cond++
			i++
			continue
		case "fi", "done":
			cond--
			i++
			continue
		case "then", "else", "elif", "do", "{", "}", "!":
			i++
			continue
		case "function", "select", "[[", "coproc":
			return fmt.Errorf("%s shell form: %s in %s", tagCtlTUnsupported, kw, sh.where)
		case "for":
			i += 2
			if i-1 < len(toks) {
				sh.vars[tagCtlTWordText(toks[i-1])] = tagCtlTVal{s: "loop variable"}
			}
			for i < len(toks) && tagCtlTWordText(toks[i]) != "do" {
				if toks[i].op == "" {
					if _, err := sh.eval(toks[i].word, false); err != nil {
						return err
					}
				}
				i++
			}
			cond++
			continue
		case "case":
			next, err := sh.caseCommand(toks, i, cond)
			if err != nil {
				return err
			}
			i = next
			continue
		}
		if i+2 < len(toks) && toks[i+1].op == "(" && toks[i+2].op == ")" && tagCtlTShName(tagCtlTWordText(tok)) {
			next, err := sh.function(toks, i)
			if err != nil {
				return err
			}
			i = next
			continue
		}
		j := i
		for j < len(toks) && toks[j].op == "" {
			j++
		}
		if err := sh.simple(toks[i:j], cond > 0 || conditional); err != nil {
			return err
		}
		i = j
	}
	return nil
}

// function records name() { body } and returns the index after it.
func (sh *tagCtlTSh) function(toks []tagCtlTShTok, i int) (int, error) {
	name := tagCtlTWordText(toks[i])
	j := i + 3
	for j < len(toks) && toks[j].op == "\n" {
		j++
	}
	if j == len(toks) || tagCtlTWordText(toks[j]) != "{" {
		return 0, fmt.Errorf("%s shell form: a function body that is not a { } group in %s", tagCtlTUnsupported, sh.where)
	}
	depth := 0
	for k := j; k < len(toks); k++ {
		switch tagCtlTWordText(toks[k]) {
		case "{":
			depth++
		case "}":
			if depth--; depth == 0 {
				sh.funcs[name] = toks[j+1 : k]
				return k + 1, nil
			}
		}
	}
	return 0, fmt.Errorf("invalid shell: function %s has no closing brace", name)
}

// caseCommand follows a case command whose word is at i and returns the
// index after esac. Each branch's commands run conditionally.
func (sh *tagCtlTSh) caseCommand(toks []tagCtlTShTok, i, cond int) (int, error) {
	j := i + 1
	for j < len(toks) && tagCtlTWordText(toks[j]) != "in" {
		j++
	}
	j++
	for {
		for j < len(toks) && (toks[j].op == "\n" || toks[j].op == ";") {
			j++
		}
		if j == len(toks) {
			return 0, errors.New("invalid shell: case without esac")
		}
		if tagCtlTWordText(toks[j]) == "esac" {
			return j + 1, nil
		}
		for j < len(toks) && toks[j].op != ")" {
			j++
		}
		j++
		start, depth := j, 0
		for ; j < len(toks); j++ {
			text := tagCtlTWordText(toks[j])
			if text == "case" {
				depth++
			}
			if text == "esac" {
				if depth == 0 {
					break
				}
				depth--
			}
			if toks[j].op == ";;" && depth == 0 {
				break
			}
		}
		if err := sh.run(toks[start:j], cond+1); err != nil {
			return 0, err
		}
		if j < len(toks) && toks[j].op == ";;" {
			j++
		}
	}
}

// eval expands a word. A literal that holds a Make function result, a
// variable the script does not set, and every other expansion are unknown.
// Command substitutions are followed as commands.
func (sh *tagCtlTSh) eval(word []tagCtlTPart, split bool) ([]tagCtlTVal, error) {
	if len(word) == 1 && word[0].kind == 'a' {
		if sh.hasArgs {
			return slices.Clone(sh.args), nil
		}
		return []tagCtlTVal{{s: "$@"}}, nil
	}
	v := tagCtlTVal{ok: true}
	for _, part := range word {
		switch part.kind {
		case 'l':
			v.s += part.text
			if strings.ContainsRune(part.text, tagCtlTMakeFn) {
				v.ok, v.tail = false, ""
				continue
			}
			v.tail += part.text
			continue
		case 'v':
			if value, ok := sh.vars[part.text]; ok {
				v.s += value.s
				if !value.ok {
					v.ok, v.tail = false, value.tail
				} else {
					v.tail += value.s
				}
				continue
			}
		case 'c':
			sub := sh.clone()
			if err := sub.script(part.text); err != nil {
				return nil, err
			}
		}
		v.s += "$?"
		v.ok, v.tail = false, ""
	}
	return []tagCtlTVal{v}, nil
}

// simple follows one simple command; conditional is set when it may not run,
// which makes an assignment it performs unknown afterwards.
func (sh *tagCtlTSh) simple(toks []tagCtlTShTok, conditional bool) error {
	cmdEnv := map[string]tagCtlTVal{}
	var words []tagCtlTVal
	assigning := true
	for _, tok := range toks {
		if assigning && len(tok.word) > 0 && tok.word[0].kind == 'l' {
			if name, value, ok := strings.Cut(tok.word[0].text, "="); ok && tagCtlTShName(name) {
				rest := slices.Clone(tok.word)
				rest[0].text = value
				if rest[0].text == "" {
					rest = rest[1:]
				}
				vals, err := sh.eval(rest, false)
				if err != nil {
					return err
				}
				cmdEnv[name] = vals[0]
				if len(rest) == 0 {
					cmdEnv[name] = tagCtlTLit("")
				}
				continue
			}
		}
		assigning = false
		vals, err := sh.eval(tok.word, true)
		if err != nil {
			return err
		}
		words = append(words, vals...)
	}
	if len(words) == 0 {
		for name, v := range cmdEnv {
			if conditional {
				v = tagCtlTVal{s: v.s}
			}
			sh.vars[name] = v
		}
		return nil
	}
	return sh.command(words, cmdEnv, conditional)
}

// command follows a command after expansion.
func (sh *tagCtlTSh) command(words []tagCtlTVal, cmdEnv map[string]tagCtlTVal, conditional bool) error {
	if len(words) == 0 {
		return nil
	}
	if !words[0].ok {
		sh.record(words, cmdEnv, "")
		return nil
	}
	name, args := words[0].s, words[1:]
	switch name {
	case "export", "readonly", "local":
		for _, arg := range args {
			key, value, hasValue := strings.Cut(arg.s, "=")
			if !arg.ok && (!hasValue || !tagCtlTShName(key)) {
				sh.vars["*"], sh.exported["*"] = tagCtlTVal{s: arg.s}, true
				continue
			}
			if strings.HasPrefix(key, "-") {
				continue
			}
			if hasValue {
				v := tagCtlTLit(value)
				if !arg.ok || conditional {
					v = tagCtlTVal{s: value}
				}
				sh.vars[key] = v
			}
			if name == "export" {
				sh.exported[key] = true
			}
		}
		return nil
	case "unset":
		for _, arg := range args {
			delete(sh.vars, arg.s)
			delete(sh.exported, arg.s)
		}
		return nil
	case "exec", "nohup", "time", "builtin":
		return sh.command(args, cmdEnv, conditional)
	case "command":
		if len(args) > 0 && (args[0].s == "-v" || args[0].s == "-V") {
			return nil
		}
		return sh.command(args, cmdEnv, conditional)
	case "env":
		for i, arg := range args {
			key, _, hasValue := strings.Cut(arg.s, "=")
			switch {
			case !arg.ok && !hasValue, strings.HasPrefix(arg.s, "-"):
				sh.record(nil, cmdEnv, strings.Join(tagCtlTCommand{words: args}.texts(), " "))
				return nil
			case hasValue && tagCtlTShName(key):
				value := arg.s[len(key)+1:]
				cmdEnv[key] = tagCtlTVal{s: value, ok: arg.ok, tail: value}
			default:
				return sh.command(args[i:], cmdEnv, conditional)
			}
		}
		return nil
	case "eval", "xargs", "source", ".":
		sh.record(nil, cmdEnv, strings.Join(tagCtlTCommand{words: words}.texts(), " "))
		return nil
	case "sh", "bash":
		if len(args) > 0 && args[0].ok && !strings.HasPrefix(args[0].s, "-") {
			return sh.delegate(args[0].s, args[1:], cmdEnv, words)
		}
		sh.record(nil, cmdEnv, strings.Join(tagCtlTCommand{words: words}.texts(), " "))
		return nil
	case "go":
		return sh.goCommand(words, cmdEnv)
	}
	if body, ok := sh.funcs[name]; ok {
		f := sh.clone()
		f.args, f.hasArgs = args, true
		for key, v := range cmdEnv {
			f.vars[key], f.exported[key] = v, true
		}
		if f.depth > 8 {
			return fmt.Errorf("%s shell form: calls nested more than eight deep in %s", tagCtlTUnsupported, sh.where)
		}
		if err := f.run(body, 0); err != nil {
			return err
		}
		sh.vars, sh.exported = f.vars, f.exported
		return nil
	}
	if strings.Contains(name, "/") {
		return sh.delegate(name, args, cmdEnv, words)
	}
	sh.record(words, cmdEnv, "")
	return nil
}

// delegate follows a script of the repository with its own grammar, never
// with Make's. A path outside the repository, or a script that is not a
// shell script, is recorded as it is.
func (sh *tagCtlTSh) delegate(script string, args []tagCtlTVal, cmdEnv map[string]tagCtlTVal, words []tagCtlTVal) error {
	sh.record(words, cmdEnv, "")
	clean := path.Clean(script)
	if sh.src == nil || path.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, "../") {
		return nil
	}
	data, err := sh.src.read(clean)
	if err != nil {
		return fmt.Errorf("%s runs %s, which cannot be read: %w", sh.where, clean, err)
	}
	first, _, _ := strings.Cut(string(data), "\n")
	if !slices.Contains([]string{"#!/bin/sh", "#!/bin/bash", "#!/usr/bin/env sh", "#!/usr/bin/env bash"}, strings.TrimSpace(first)) {
		sh.record(nil, cmdEnv, string(data))
		return nil
	}
	env := map[string]tagCtlTVal{}
	for key := range sh.exported {
		env[key] = sh.vars[key]
	}
	maps.Copy(env, cmdEnv)
	sub := &tagCtlTSh{src: sh.src, vars: env, exported: map[string]bool{}, funcs: map[string][]tagCtlTShTok{}, args: args, hasArgs: true, depth: sh.depth + 1, cmds: sh.cmds, where: clean}
	for key := range env {
		sub.exported[key] = true
	}
	return sub.script(string(data))
}

// tagCtlTGoValueFlags are the go build flags that take a separate value.
var tagCtlTGoValueFlags = []string{
	"-C", "-asmflags", "-buildmode", "-compiler", "-covermode", "-coverpkg", "-exec", "-gccgoflags", "-gcflags",
	"-installsuffix", "-ldflags", "-mod", "-modfile", "-o", "-overlay", "-p", "-pgo", "-pkgdir", "-tags", "-toolexec",
}

// goCommand records go run <package> and go tool <name> as the program they
// start, so that a tool started through the go command is found by its name.
func (sh *tagCtlTSh) goCommand(words []tagCtlTVal, cmdEnv map[string]tagCtlTVal) error {
	i := 1
	for i < len(words) && words[i].ok && words[i].s == "-C" {
		i += 2
	}
	if i >= len(words) || !words[i].ok || (words[i].s != "run" && words[i].s != "tool") {
		sh.record(words, cmdEnv, "")
		return nil
	}
	sub := words[i].s
	i++
	for sub == "run" && i < len(words) && words[i].ok && strings.HasPrefix(words[i].s, "-") {
		if slices.Contains(tagCtlTGoValueFlags, words[i].s) {
			i++
		}
		i++
	}
	if i >= len(words) {
		sh.record(words, cmdEnv, "")
		return nil
	}
	pkg := words[i]
	if pkg.ok {
		base, _, _ := strings.Cut(pkg.s, "@")
		pkg = tagCtlTLit(path.Base(base))
	}
	sh.record(append([]tagCtlTVal{pkg}, words[i+1:]...), cmdEnv, "")
	return nil
}

func (sh *tagCtlTSh) record(words []tagCtlTVal, cmdEnv map[string]tagCtlTVal, generated string) {
	env := map[string]tagCtlTVal{}
	for key := range sh.exported {
		env[key] = sh.vars[key]
	}
	maps.Copy(env, cmdEnv)
	*sh.cmds = append(*sh.cmds, tagCtlTCommand{words: words, env: env, generated: generated, where: sh.where})
}

// tagCtlTDescribe describes a command that runs tool: modernize by its fix,
// diff and test modes and its effective GOFLAGS, golangci-lint run by its
// effective build tags. state is 0 when the command is not tool, 1 when it
// is and every part that decides the description is known, and 2 when it
// may be tool or its description is not known.
func tagCtlTDescribe(cmd tagCtlTCommand, tool string) (desc string, state int) {
	if cmd.generated != "" {
		if strings.Contains(cmd.generated, tool) {
			return "a command built at run time in " + cmd.where, 2
		}
		return "", 0
	}
	w0 := cmd.words[0]
	name := path.Base(w0.s)
	if !w0.ok {
		i := strings.LastIndex(w0.tail, "/")
		if i < 0 || i == len(w0.tail)-1 {
			return "a command word that is not known in " + cmd.where, 2
		}
		name = w0.tail[i+1:]
	}
	if name != tool {
		return "", 0
	}
	args := cmd.words[1:]
	unknown := func(what string) (string, int) {
		return fmt.Sprintf("%s with %s in %s", tool, what, cmd.where), 2
	}
	goflags, hasGoflags := cmd.env["GOFLAGS"]
	if _, all := cmd.env["*"]; all && !hasGoflags {
		return unknown("an environment the reader does not know")
	}
	if hasGoflags && !goflags.ok {
		return unknown("GOFLAGS " + strconv.Quote(goflags.s))
	}
	// Without GOFLAGS in its environment the tool takes the caller's flags.
	mod, goTags := "inherited", "inherited tags"
	if hasGoflags {
		mod, goTags = "default", "no tags"
		for f := range strings.FieldsSeq(goflags.s) {
			f = "-" + strings.TrimLeft(f, "-")
			if value, ok := strings.CutPrefix(f, "-mod="); ok {
				mod = value
			}
			if value, ok := strings.CutPrefix(f, "-tags="); ok {
				goTags = tagCtlTTagDesc(strings.Split(value, ","))
			}
		}
	}
	switch tool {
	case "modernize":
		fix, diff, tests := false, false, true
		for _, a := range args {
			if !a.ok {
				return unknown("an argument that is not known")
			}
			if a.s == "--" || !strings.HasPrefix(a.s, "-") {
				break
			}
			flag, value, hasValue := strings.Cut("-"+strings.TrimLeft(a.s, "-"), "=")
			on := !hasValue || value == "true"
			switch flag {
			case "-fix":
				fix = on
			case "-diff":
				diff = on
			case "-test":
				tests = on
			}
		}
		desc = "modernize"
		if fix {
			desc += " -fix"
		}
		if diff {
			desc += " -diff"
		}
		if !tests {
			desc += " without tests"
		} else {
			desc += " tests"
		}
		return fmt.Sprintf("%s %s mod=%s", desc, goTags, mod), 1
	case "golangci-lint":
		if len(args) == 0 || (args[0].ok && args[0].s != "run") {
			return "", 0
		}
		var tags []string
		explicit := false
		for i := 0; i < len(args); i++ {
			if !args[i].ok {
				return unknown("an argument that is not known")
			}
			value, ok := strings.CutPrefix(args[i].s, "--build-tags=")
			if args[i].s == "--build-tags" && i+1 < len(args) {
				if !args[i+1].ok {
					return unknown("build tags that are not known")
				}
				value, ok = args[i+1].s, true
				i++
			}
			if ok {
				explicit = true
				tags = append(tags, strings.Split(value, ",")...)
			}
		}
		if explicit {
			return "golangci-lint run " + tagCtlTTagDesc(tags), 1
		}
		return "golangci-lint run " + goTags, 1
	}
	return "", 0
}

// tagCtlTMakeVar is a Make variable: its value, and whether it was expanded
// when it was assigned (:=) rather than when it is used (=).
type tagCtlTMakeVar struct {
	value  string
	simple bool
	line   int
}

// tagCtlTMake is the subset of a Makefile the rows read: variable
// assignments (recursive, simple, conditional, appending; global or for a
// target; exported or not), export and unexport, rules with prerequisites and
// recipes. Conditionals, define, include, .ONESHELL and shell assignments are
// outside the subset.
type tagCtlTMake struct {
	vars    map[string]tagCtlTMakeVar
	exports map[string]bool
	tvars   map[string]map[string]tagCtlTMakeVar
	texport map[string]map[string]bool
	recipes map[string][]string
	// lines holds the Makefile line on which each recipe line starts.
	lines   map[string][]int
	prereqs map[string][]string
	opaque  []string
}

var (
	tagCtlTMakeAssign = regexp.MustCompile(`^((?:(?:override|export|private)\s+)*)([A-Za-z_][A-Za-z0-9_.-]*)\s*(\+=|:::=|::=|:=|\?=|!=|=)\s*(.*)$`)
	tagCtlTMakeTarget = regexp.MustCompile(`^([^:=#]+?)\s*:\s*((?:(?:override|export|private)\s+)*)([A-Za-z_][A-Za-z0-9_.-]*)\s*(\+=|:::=|::=|:=|\?=|!=|=)\s*(.*)$`)
)

// tagCtlTMakeFunctions are the functions of GNU make.
var tagCtlTMakeFunctions = []string{
	"abspath", "addprefix", "addsuffix", "and", "basename", "call", "dir", "error", "eval", "file", "filter",
	"filter-out", "findstring", "firstword", "flavor", "foreach", "guile", "if", "info", "intcmp", "join",
	"lastword", "let", "notdir", "or", "origin", "patsubst", "realpath", "shell", "sort", "strip", "subst",
	"suffix", "value", "warning", "wildcard", "word", "wordlist", "words",
}

func tagCtlTParseMake(data string) (*tagCtlTMake, error) {
	m := &tagCtlTMake{
		vars: map[string]tagCtlTMakeVar{}, exports: map[string]bool{},
		tvars: map[string]map[string]tagCtlTMakeVar{}, texport: map[string]map[string]bool{}, lines: map[string][]int{},
		recipes: map[string][]string{}, prereqs: map[string][]string{},
	}
	lines := strings.Split(data, "\n")
	var targets []string
	for i := 0; i < len(lines); i++ {
		line := lines[i]
		if strings.HasPrefix(line, "\t") && targets != nil {
			recipe, start := line[1:], i+1
			for strings.HasSuffix(recipe, "\\") && i+1 < len(lines) {
				i++
				recipe = recipe[:len(recipe)-1] + strings.TrimPrefix(lines[i], "\t")
			}
			for _, t := range targets {
				m.recipes[t] = append(m.recipes[t], recipe)
				m.lines[t] = append(m.lines[t], start)
			}
			continue
		}
		for strings.HasSuffix(line, "\\") && i+1 < len(lines) {
			i++
			line = strings.TrimRight(line[:len(line)-1], " \t") + " " + strings.TrimLeft(lines[i], " \t")
		}
		if at := strings.Index(line, "#"); at >= 0 && (at == 0 || line[at-1] != '\\') {
			line = line[:at]
		}
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		first, _, _ := strings.Cut(trimmed, " ")
		if slices.Contains([]string{"ifeq", "ifneq", "ifdef", "ifndef", "else", "endif", "define", "endef", "include", "-include", "sinclude", "vpath", "load"}, first) {
			return nil, fmt.Errorf("%s Make form at Makefile line %d: %s", tagCtlTUnsupported, i+1, first)
		}
		if first == "export" || first == "unexport" {
			if rest := strings.Fields(trimmed)[1:]; len(rest) > 0 && !strings.ContainsAny(trimmed, "=:") {
				for _, name := range rest {
					m.exports[name] = first == "export"
				}
				targets = nil
				continue
			}
			if trimmed == first {
				return nil, fmt.Errorf("%s Make form at Makefile line %d: %s of every variable", tagCtlTUnsupported, i+1, first)
			}
		}
		if g := tagCtlTMakeAssign.FindStringSubmatch(trimmed); g != nil {
			if err := m.assign(m.vars, g[2], g[3], g[4], i+1); err != nil {
				return nil, err
			}
			if strings.Contains(g[1], "export") {
				m.exports[g[2]] = true
			}
			targets = nil
			continue
		}
		if g := tagCtlTMakeTarget.FindStringSubmatch(trimmed); g != nil {
			for t := range strings.FieldsSeq(g[1]) {
				if m.tvars[t] == nil {
					m.tvars[t], m.texport[t] = map[string]tagCtlTMakeVar{}, map[string]bool{}
				}
				if err := m.assign(m.tvars[t], g[3], g[4], g[5], i+1); err != nil {
					return nil, err
				}
				if strings.Contains(g[2], "export") {
					m.texport[t][g[3]] = true
				}
				if strings.Contains(g[2], "private") {
					return nil, fmt.Errorf("%s Make form at Makefile line %d: a private target-specific variable", tagCtlTUnsupported, i+1)
				}
			}
			targets = nil
			continue
		}
		head, rest, ok := strings.Cut(trimmed, ":")
		if !ok {
			return nil, fmt.Errorf("%s Make form at Makefile line %d", tagCtlTUnsupported, i+1)
		}
		rest = strings.TrimPrefix(rest, ":")
		targets = strings.Fields(head)
		if slices.Contains(targets, ".ONESHELL") {
			return nil, fmt.Errorf("%s Make form at Makefile line %d: .ONESHELL", tagCtlTUnsupported, i+1)
		}
		deps, inline, hasInline := strings.Cut(rest, ";")
		for _, t := range targets {
			m.prereqs[t] = append(m.prereqs[t], strings.Fields(deps)...)
			if _, seen := m.recipes[t]; !seen {
				m.recipes[t] = nil
			}
			if hasInline {
				m.recipes[t] = append(m.recipes[t], inline)
				m.lines[t] = append(m.lines[t], i+1)
			}
		}
	}
	return m, nil
}

func (m *tagCtlTMake) assign(vars map[string]tagCtlTMakeVar, name, op, value string, line int) error {
	switch op {
	case "=":
		vars[name] = tagCtlTMakeVar{value: value}
	case ":=", "::=", ":::=":
		vars[name] = tagCtlTMakeVar{value: m.expand(value, nil, 0), simple: true}
	case "?=":
		if _, ok := vars[name]; !ok {
			vars[name] = tagCtlTMakeVar{value: value}
		}
	case "+=":
		old, ok := vars[name]
		switch {
		case !ok:
			vars[name] = tagCtlTMakeVar{value: value}
		case old.simple:
			vars[name] = tagCtlTMakeVar{value: old.value + " " + m.expand(value, nil, 0), simple: true}
		default:
			vars[name] = tagCtlTMakeVar{value: old.value + " " + value}
		}
	default:
		return fmt.Errorf("%s Make form at Makefile line %d: the %s assignment", tagCtlTUnsupported, line, op)
	}
	if v, ok := vars[name]; ok {
		v.line = line
		vars[name] = v
	}
	return nil
}

// expand expands variable references. A function call, a substitution
// reference, an automatic variable and a variable the Makefile does not
// define become tagCtlTMakeFn, and their text is kept in opaque.
func (m *tagCtlTMake) expand(s string, tvars map[string]tagCtlTMakeVar, depth int) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '$' || i+1 == len(s) {
			b.WriteByte(s[i])
			continue
		}
		c := s[i+1]
		if c == '$' {
			b.WriteByte('$')
			i++
			continue
		}
		var inner string
		if c == '(' || c == '{' {
			closer := map[byte]byte{'(': ')', '{': '}'}[c]
			level, end := 0, -1
			for j := i + 1; j < len(s) && end < 0; j++ {
				switch s[j] {
				case c:
					level++
				case closer:
					if level--; level == 0 {
						end = j
					}
				}
			}
			if end < 0 {
				b.WriteString(s[i:])
				break
			}
			inner = s[i+2 : end]
			i = end
		} else {
			inner = string(c)
			i++
		}
		fn, _, _ := strings.Cut(strings.TrimLeft(inner, " "), " ")
		fn, _, _ = strings.Cut(fn, "\t")
		v, ok := tvars[inner]
		if !ok {
			v, ok = m.vars[inner]
		}
		switch {
		case slices.Contains(tagCtlTMakeFunctions, fn) && strings.ContainsAny(inner, " \t"),
			strings.ContainsAny(inner, ":=$"), !ok, depth > 32:
			m.opaque = append(m.opaque, inner)
			b.WriteRune(tagCtlTMakeFn)
		case v.simple:
			b.WriteString(v.value)
		default:
			b.WriteString(m.expand(v.value, tvars, depth+1))
		}
	}
	return b.String()
}

// mentions reports whether text, or the value of a variable it names, holds tool.
func (m *tagCtlTMake) mentions(text, tool string, depth int) bool {
	if strings.Contains(text, tool) {
		return true
	}
	if depth > 8 {
		return false
	}
	for name, v := range m.vars {
		if len(name) > 2 && strings.Contains(text, name) && m.mentions(v.value, tool, depth+1) {
			return true
		}
	}
	return false
}

// tagCtlTMakeRun looks for a run of tool described as want among the
// commands the target's prerequisites and recipe execute. A run the reader
// cannot describe fails with tagCtlTUnsupported when no described run matches.
func tagCtlTMakeRun(src tagCtlTFS, target, tool string, want ...string) (string, error) {
	data, err := src.read("Makefile")
	if err != nil {
		return "", err
	}
	m, err := tagCtlTParseMake(string(data))
	if err != nil {
		return "", err
	}
	if _, ok := m.recipes[target]; !ok {
		return "", fmt.Errorf("the Makefile has no %s target", target)
	}
	var runs, unknown []string
	seen := map[string]bool{}
	// visit follows a target and its prerequisites. A prerequisite built for
	// a target inherits that target's target-specific variables and exports,
	// as GNU make does; a prerequisite that redefines one of them is outside
	// the subset.
	var visit func(t string, outer map[string]tagCtlTMakeVar, outerExport map[string]bool) error
	visit = func(t string, outer map[string]tagCtlTMakeVar, outerExport map[string]bool) error {
		if seen[t] {
			return nil
		}
		seen[t] = true
		tvars, texport := maps.Clone(outer), maps.Clone(outerExport)
		for name, v := range m.tvars[t] {
			if _, ok := outer[name]; ok {
				return fmt.Errorf("%s Make form at Makefile line %d: %s redefines the target-specific variable %s it inherits", tagCtlTUnsupported, v.line, t, name)
			}
			tvars[name] = v
		}
		maps.Copy(texport, m.texport[t])
		for _, dep := range m.prereqs[t] {
			if err := visit(dep, tvars, texport); err != nil {
				return err
			}
		}
		env := map[string]tagCtlTVal{}
		for name, on := range m.exports {
			if v, ok := m.vars[name]; ok && on {
				env[name] = m.val(v, tvars)
			}
		}
		for name := range texport {
			env[name] = m.val(tvars[name], tvars)
		}
		for k, line := range m.recipes[t] {
			where := fmt.Sprintf("the recipe of %s at Makefile line %d", t, m.lines[t][k])
			line = strings.TrimLeft(line, "@-+ \t")
			m.opaque = nil
			text := m.expand(line, tvars, 0)
			for _, o := range m.opaque {
				if m.mentions(o, tool, 0) {
					unknown = append(unknown, "a Make expression in "+where)
				}
			}
			cmds, err := tagCtlTShell(src, text, env, where)
			if err != nil {
				return err
			}
			for _, cmd := range cmds {
				switch desc, state := tagCtlTDescribe(cmd, tool); state {
				case 1:
					runs = append(runs, desc)
				case 2:
					unknown = append(unknown, desc)
				}
			}
		}
		return nil
	}
	if err := visit(target, map[string]tagCtlTMakeVar{}, map[string]bool{}); err != nil {
		return "", err
	}
	switch {
	case slices.ContainsFunc(want, func(w string) bool { return slices.Contains(runs, w) }):
		return want[0], nil
	case len(unknown) > 0:
		return "", fmt.Errorf("%s: %s; decide this invocation by the implementation review: %q", tagCtlTUnsupported, strings.Join(unknown, "; "), want[0])
	}
	return fmt.Sprintf("no such invocation; %s contains %q", target, runs), nil
}

func (m *tagCtlTMake) val(v tagCtlTMakeVar, tvars map[string]tagCtlTMakeVar) tagCtlTVal {
	text := v.value
	if !v.simple {
		text = m.expand(text, tvars, 0)
	}
	if strings.ContainsRune(text, tagCtlTMakeFn) {
		return tagCtlTVal{s: text}
	}
	return tagCtlTLit(text)
}
