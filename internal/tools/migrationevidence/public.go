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
	"errors"
	"fmt"
	"go/version"
	"path"
	"slices"
	"strings"
	"time"
)

// The public check decides only what the six candidates say about themselves and about each other. It does not
// establish that the rehearsal happened as recorded: provenance of the metadata, the bytes of each command, the
// completeness of file inventories, process identities and containment need independent observations of the stage,
// which this tool does not read.

// Pinned values the runner record must carry: the source commit, its root tree and its plugin tree (as
// hack/pinned-source pins them), the runner image, the Node release and the Ajv release.
const (
	pinnedCommit     = "a8501f25175572071a0d085d34346dcf67e49b23"
	pinnedTree       = "22be5dae8859c7307906f938fa364b7ffadf006c"
	pinnedPluginTree = "aaf4f26b527c2ff08dbc47707a5f69e6ec2cf40a"
	runnerImage      = "ubuntu-26.04"
	runnerOS         = "Linux"
	nodeVersion      = "v24.11.1"
	ajvVersion       = "8.20.0"
)

// utcSecondsLayout is the spelling of measuredAt: UTC to the second, as date -u '+%Y-%m-%dT%H:%M:%SZ' prints it.
const utcSecondsLayout = "2006-01-02T15:04:05Z"

// rehearsalPackage is the only package the go-test projection may name.
const rehearsalPackage = "github.com/zchee/claude-code-model-gateway/internal/migrate"

// SHA-256 digests of the streams whose bytes are fixed.
const (
	// The empty stream.
	emptyDigest = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	// "model-gateway: migration refused: gateway port is occupied.\n".
	occupiedDigest = "c04e315a5a4b7601328d3146a64e84793c48428f1fe50932cbce28045f6d7ea2"
	// The cold-install answer of the plugin's session-start wrapper: one JSON object and a line feed.
	coldDigest = "fde485a889fcd6f8ab2ba6e92d6384d75165f886e0365b09aae6a318ee457089"
	// "model-gateway: legacy installation; run migrate.\n".
	legacyRefusalDigest = "260d24b128e46e9ea0f5ae3a25c577c0b0c901e0961f88f1d281d7df3d0f31aa"
)

var (
	caseNames     = []string{"hosts", "url", "both", "neither"}
	branchNames   = []string{"start", "keep-stopped"}
	caseRoles     = []string{"node", "go", "host", "fixture"}
	listenerNames = []string{"none", "node", "go", "foreign"}
	fileRoles     = []string{
		"hosts", "user", "local", "shared", "registered-local", "registered-shared", "stable", "launcher", "updater",
		"breadcrumb", "marker", "registry", "proxy", "process-env", "manifest", "events",
	}
	fileResults  = []string{"unchanged", "created", "replaced", "removed", "preserved", "conflict"}
	hookPlugins  = []string{"legacy", "go", "settings"}
	hookEvents   = []string{"SessionStart", "UserPromptSubmit"}
	hookForms    = []string{"shell", "exec"}
	hookTriggers = []string{"startup", "resume", "clear"}
	// The settings files of the four scopes a URL definition can live in.
	settingsRoles = []string{"user", "local", "shared", "registered-local", "registered-shared"}
	// The files an immutable check reports, besides the process environment.
	scopedRoles = append([]string{"hosts"}, settingsRoles...)
)

// settingsMatcher is the matcher every settings hook is configured with.
const settingsMatcher = "startup|resume"

// occupiedListener is the listener the occupied-port control reports: the port is held, and the refusal does not
// identify the holder. It is a public label of that one control only, outside listenerNames, so neither another step
// nor the private state parser, which reads listenerNames, admits it.
const (
	occupiedListener = "occupied"
	occupiedControl  = "node-listener-only"
)

// pluginHookSteps maps each step that dispatches one plugin's SessionStart hook to that plugin.
var pluginHookSteps = map[string]string{
	"old-hook":         "legacy",
	"cold-hook":        "go",
	"legacy-go-hook":   "go",
	"go-hook":          "go",
	"old-suppressed":   "legacy",
	"forced-clone":     "legacy",
	"rolled-back-hook": "go",
	"node-hook":        "legacy",
}

// settingsTuple is what distinguishes the hook rows of one settings step: event, configured matcher, actual trigger and
// whether the host dispatched the hook.
type settingsTuple struct {
	event, matcher, trigger string
	dispatched              bool
}

// settingsHookRows are the rows every settings step carries, one each: SessionStart for startup and resume under the
// configured matcher, UserPromptSubmit, and SessionStart for clear, which the matcher does not dispatch.
var settingsHookRows = []settingsTuple{
	{"SessionStart", settingsMatcher, "startup", true},
	{"SessionStart", settingsMatcher, "resume", true},
	{"UserPromptSubmit", "", "", true},
	{"SessionStart", settingsMatcher, "clear", false},
}

// settingsHookSteps maps each settings step to the form its hooks are written in.
var settingsHookSteps = map[string]string{
	"legacy-settings":   "shell",
	"go-settings":       "exec",
	"restored-settings": "shell",
}

// immutableSteps are the checks that must leave every scoped file and the process environment exactly as found:
// the doctor, the main migration refusal and every refusal control.
var immutableSteps = []string{
	"doctor", "migrate-refusal", "node-listener-only", "hosts-block-only", "old-not-disabled", "wrong-end-state",
	"foreign-generation",
}

// pendingControls are the two controls that each start from a pending start captured for that control.
var pendingControls = []string{"wrong-end-state", "foreign-generation"}

// controlSteps are the negative controls. Each runs on a separate copy of its cycle's home, so it is not part of the
// live cycle's sequence of listeners.
var controlSteps = []string{
	"node-listener-only", "hosts-block-only", "url-only-eligible", "old-not-disabled", "wrong-end-state", "foreign-generation",
}

// endpointRoles are the places a legacy URL definition can live: the settings files and the process environment.
var endpointRoles = append([]string{"process-env"}, settingsRoles...)

type cycleKey struct{ name, branch string }

type stepKey struct {
	cycle cycleKey
	seq   uint64
}

type fileKey struct {
	step  stepKey
	role  string
	index uint64
}

// step is one case row with the file and hook rows that join it.
type step struct {
	row   *caseRow
	files []*fileRow
	hooks []*hookRow
}

// check applies every public predicate to the decoded candidates. The order of the checks is not part of the contract.
func (e *evidence) check(revision string) error {
	if len(e.runner) != 1 {
		return fmt.Errorf("%s does not hold exactly one record", runnerFile)
	}
	if len(e.containment) != 1 {
		return fmt.Errorf("%s does not hold exactly one record", containmentFile)
	}
	if err := checkRunner(e.runner[0], revision); err != nil {
		return fmt.Errorf("%s: %w", runnerFile, err)
	}
	if err := checkContainment(e.containment[0], e.runner[0]); err != nil {
		return fmt.Errorf("%s: %w", containmentFile, err)
	}
	if err := checkGoTest(e.goTest); err != nil {
		return fmt.Errorf("%s: %w", goTestFile, err)
	}
	cycles, err := e.join()
	if err != nil {
		return err
	}
	for _, name := range caseNames {
		for _, branch := range branchNames {
			k := cycleKey{name, branch}
			if err := checkOrder(k, cycles[k]); err != nil {
				return fmt.Errorf("%s: %s/%s: %w", casesFile, name, branch, err)
			}
			for _, s := range cycles[k] {
				if err := checkStep(k, s); err != nil {
					return fmt.Errorf("%s line %d: %w", casesFile, s.row.line, err)
				}
			}
		}
	}
	if err := checkGenerations(cycles); err != nil {
		return fmt.Errorf("%s: %w", casesFile, err)
	}
	if err := checkPending(cycles[cycleKey{"neither", "start"}]); err != nil {
		return fmt.Errorf("%s: %w", filesFile, err)
	}
	return nil
}

// checkRunner checks the public projection of runner metadata: the schema, agreement with the positional revision,
// the pins and the format of each measurement. It cannot show that the measurements are authentic.
func checkRunner(r runnerRecord, revision string) error {
	switch {
	case r.Schema != 1:
		return errors.New("schema is not 1")
	case r.Revision != revision:
		return errors.New("revision differs from the positional revision")
	case r.SourceCommit != pinnedCommit:
		return errors.New("source commit is not the pinned commit")
	case r.SourceTree != pinnedTree:
		return errors.New("source tree is not the pinned tree")
	case r.PluginTree != pinnedPluginTree:
		return errors.New("plugin tree is not the pinned plugin tree")
	case r.Runner != runnerImage:
		return errors.New("runner image is not the reviewed image")
	case r.RunID == 0:
		return errors.New("run id is not positive")
	case r.Attempt == 0:
		return errors.New("attempt is not positive")
	case !utcSeconds(r.MeasuredAt):
		return errors.New("measurement time is not a UTC time in seconds")
	case !goVersion(r.Go):
		return errors.New("go is not a Go version")
	case r.Node != nodeVersion:
		return errors.New("node is not the pinned Node release")
	case r.Ajv != ajvVersion:
		return errors.New("ajv is not the pinned Ajv release")
	}
	return nil
}

// utcSeconds reports whether s is a valid date and time in UTC to the second, in exactly the layout's spelling.
func utcSeconds(s string) bool {
	t, err := time.Parse(utcSecondsLayout, s)
	return err == nil && t.Format(utcSecondsLayout) == s
}

// goVersion reports whether s is a Go toolchain version token: a release such as go1.27.1 or go1.28rc1, optionally
// followed by one hyphen and a vendor suffix of ASCII letters, digits, '.', '_', '+' and '-'. The writer and the public
// check both use it, so the writer never records a version the check refuses. A version with a space, such as the one
// a development toolchain prints with its build date and experiments, is not a token.
func goVersion(s string) bool {
	release, suffix, hyphen := strings.Cut(s, "-")
	if !version.IsValid(release) || hyphen && suffix == "" {
		return false
	}
	for i := range len(suffix) {
		c := suffix[i]
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && !strings.ContainsRune("._+-", rune(c)) {
			return false
		}
	}
	return true
}

// checkContainment checks the public containment values and the unit name's join to the runner record. They are the
// rehearsal's own report, not an independent observation of the cgroup or the user.
func checkContainment(c containmentRecord, r runnerRecord) error {
	switch {
	case c.Schema != 1:
		return errors.New("schema is not 1")
	case c.Unit != fmt.Sprintf("mg-rehearsal-%d-%d.service", r.RunID, r.Attempt):
		return errors.New("unit does not name the runner's run and attempt")
	case c.RunnerUID == 0:
		return errors.New("runner uid is not positive")
	case !c.PrivateNetwork:
		return errors.New("network is not private")
	case !c.DetachedMemberSeen:
		return errors.New("the detached member was not seen")
	case c.InitialFixturePids != 0, c.FinalFixturePids != 0, c.FinalListeners != 0, c.UnexpectedSignals != 0, c.OutsideChanges != 0:
		return errors.New("a fixture process, listener, signal or outside change was reported")
	}
	return nil
}

// goTestTests returns the rehearsal's test names and each one's parent: the root, the four case parents and their
// start and keep-stopped leaves. Controls are steps, never subtests.
func goTestTests() map[string]string {
	const root = "TestMigrationRehearsal"
	tests := map[string]string{root: ""}
	for _, c := range []string{"success:_hosts_only", "success:_legacy_URL_only", "success:_both_findings", "success:_neither_finding"} {
		parent := root + "/" + c
		tests[parent] = root
		for _, leaf := range branchNames {
			tests[parent+"/"+leaf] = parent
		}
	}
	return tests
}

// goTestRows is the number of rows of the go-test projection: a run and a pass for each test, then the package pass.
var goTestRows = 2*len(goTestTests()) + 1

// hookRows is the number of hook rows of a complete rehearsal, derived from the step order of each of the eight
// cycles: one row at each plugin hook step and one row per settings tuple at each settings step. Hook-bearing steps
// occur exactly once in a cycle's order when they occur at all, so the count is fixed.
var hookRows = func() int {
	n := 0
	for _, name := range caseNames {
		for _, branch := range branchNames {
			for _, sl := range stepTemplate(cycleKey{name, branch}) {
				if _, ok := pluginHookSteps[sl.step]; ok {
					n += sl.max
				}
				if _, ok := settingsHookSteps[sl.step]; ok {
					n += sl.max * len(settingsHookRows)
				}
			}
		}
	}
	return n
}()

// checkGoTest checks the projection of a passing rehearsal: each test runs and passes exactly once, a child's events
// lie inside its parent's, and the one package pass (with a null test) is the last row. Siblings may come in any order.
func checkGoTest(rows []goTestRow) error {
	tests := goTestTests()
	if len(rows) != goTestRows {
		return fmt.Errorf("holds %d rows, want %d", len(rows), goTestRows)
	}
	ran, passed := map[string]int{}, map[string]int{}
	for i, r := range rows {
		if r.Package != rehearsalPackage {
			return fmt.Errorf("line %d names another package", r.line)
		}
		if r.Test == "" {
			if r.Action != "pass" || i != len(rows)-1 {
				return fmt.Errorf("line %d is a package event other than the final package pass", r.line)
			}
			continue
		}
		if _, ok := tests[r.Test]; !ok {
			return fmt.Errorf("line %d names an unexpected test", r.line)
		}
		var at map[string]int
		switch r.Action {
		case "run":
			at = ran
		case "pass":
			at = passed
		default:
			return fmt.Errorf("line %d reports an action other than run or pass", r.line)
		}
		if _, dup := at[r.Test]; dup {
			return fmt.Errorf("line %d repeats an event", r.line)
		}
		at[r.Test] = i
	}
	if last := rows[len(rows)-1]; last.Test != "" || last.Action != "pass" {
		return errors.New("the last row is not the package pass")
	}
	for test, parent := range tests {
		run, okRun := ran[test]
		pass, okPass := passed[test]
		if !okRun || !okPass || run > pass {
			return errors.New("a test does not run and then pass")
		}
		if parent != "" && (ran[parent] > run || passed[parent] < pass) {
			return errors.New("a test's events are not inside its parent's")
		}
	}
	return nil
}

// join groups the case rows into the eight cycles, numbering each from 1 in the order its rows appear, and joins every
// file and hook row to its case row.
func (e *evidence) join() (map[cycleKey][]*step, error) {
	cycles := map[cycleKey][]*step{}
	steps := map[stepKey]*step{}
	for i := range e.cases {
		r := &e.cases[i]
		if !slices.Contains(caseNames, r.Case) || !slices.Contains(branchNames, r.Branch) {
			return nil, fmt.Errorf("%s line %d: unknown case or branch", casesFile, r.line)
		}
		k := cycleKey{r.Case, r.Branch}
		if r.Seq != uint64(len(cycles[k])+1) {
			return nil, fmt.Errorf("%s line %d: sequence is not contiguous from 1", casesFile, r.line)
		}
		if err := checkCaseRow(r); err != nil {
			return nil, fmt.Errorf("%s line %d: %w", casesFile, r.line, err)
		}
		s := &step{row: r}
		cycles[k] = append(cycles[k], s)
		steps[stepKey{k, r.Seq}] = s
	}
	for _, name := range caseNames {
		for _, branch := range branchNames {
			if len(cycles[cycleKey{name, branch}]) == 0 {
				return nil, fmt.Errorf("%s: no %s/%s cycle", casesFile, name, branch)
			}
		}
	}
	seen := map[fileKey]bool{}
	for i := range e.files {
		f := &e.files[i]
		s := steps[stepKey{cycleKey{f.Case, f.Branch}, f.Seq}]
		if s == nil {
			return nil, fmt.Errorf("%s line %d: joins no case step", filesFile, f.line)
		}
		k := fileKey{stepKey{cycleKey{f.Case, f.Branch}, f.Seq}, f.Role, f.Index}
		if seen[k] {
			return nil, fmt.Errorf("%s line %d: repeats a file key", filesFile, f.line)
		}
		seen[k] = true
		if err := checkFileRow(f); err != nil {
			return nil, fmt.Errorf("%s line %d: %w", filesFile, f.line, err)
		}
		s.files = append(s.files, f)
	}
	for i := range e.hooks {
		h := &e.hooks[i]
		s := steps[stepKey{cycleKey{h.Case, h.Branch}, h.Seq}]
		if s == nil {
			return nil, fmt.Errorf("%s line %d: joins no case step", hooksFile, h.line)
		}
		if err := checkHookRow(h); err != nil {
			return nil, fmt.Errorf("%s line %d: %w", hooksFile, h.line, err)
		}
		s.hooks = append(s.hooks, h)
	}
	return cycles, nil
}

// checkCaseRow checks what every case row must satisfy on its own.
func checkCaseRow(r *caseRow) error {
	if !slices.Contains(caseRoles, r.Role) {
		return errors.New("unknown role")
	}
	switch {
	case (r.Exit == nil) == (r.Signal == nil):
		return errors.New("not exactly one of an exit status and a signal")
	case r.Exit != nil && *r.Exit > 255:
		return errors.New("exit status above 255")
	case r.Signal != nil && *r.Signal == 0:
		return errors.New("signal is not positive")
	}
	if !slices.Contains(listenerNames, r.Listener) && (r.Listener != occupiedListener || r.Step != occupiedControl) {
		return errors.New("unknown listener")
	}
	if (r.Listener == "go") != (r.Generation != "") {
		return errors.New("a generation is reported exactly when the listener is Go")
	}
	if r.Generation != "" && !uuidV4(r.Generation) {
		return errors.New("generation is not a lowercase version-4 UUID")
	}
	rank := 0
	for _, d := range r.Diagnoses {
		if err := checkDiagnosis(d); err != nil {
			return err
		}
		// Hosts findings come first, then the process definition, then file definitions.
		next := 2
		switch {
		case d.Kind == "hosts":
			next = 0
		case d.Scope == "process":
			next = 1
		}
		if next < rank {
			return errors.New("findings are out of order")
		}
		rank = next
	}
	return nil
}

// checkDiagnosis checks one finding's tuple.
func checkDiagnosis(d diagnosis) error {
	switch d.Kind {
	case "hosts":
		if d.Scope != "hosts" || d.Effective != nil || d.Remedy != "node-disable" {
			return errors.New("a hosts finding has another scope, an effectiveness or another remedy")
		}
		return nil
	case "url":
		if d.Effective == nil {
			return errors.New("a URL finding has no effectiveness")
		}
		var ok bool
		switch d.Scope {
		case "process":
			ok = d.Remedy == "unset-process"
		case "user":
			ok = d.Remedy == "node-env-user"
		case "local", "registered-local":
			ok = d.Remedy == "node-env-project"
		case "shared", "registered-shared":
			// The manual remedy is the residual repair of a shared settings file only.
			ok = d.Remedy == "node-env-project" || d.Remedy == "manual-shared"
		}
		if !ok {
			return errors.New("a URL finding has an unknown scope or a remedy its scope does not take")
		}
		return nil
	}
	return errors.New("a finding of an unknown kind")
}

// checkFindings checks the findings the doctor and the main migration refusal report for one case's seed: the hosts
// block alone; the effective process definition with shadowed user, local, shared and registered definitions; the
// hosts block with an effective file definition and shadowed registered definitions; or nothing.
func checkFindings(name string, ds []diagnosis) error {
	hosts, process, effectiveFile := 0, 0, 0
	scopes := map[string]bool{}
	registered, shadowedFiles := 0, true
	for _, d := range ds {
		if d.Kind == "hosts" {
			hosts++
			continue
		}
		scopes[d.Scope] = true
		if d.Scope == "process" {
			if *d.Effective {
				process++
			}
			continue
		}
		if *d.Effective {
			effectiveFile++
			shadowedFiles = false
		}
		if strings.HasPrefix(d.Scope, "registered-") {
			registered++
			if *d.Effective {
				return errors.New("a registered definition is reported effective")
			}
		}
	}
	switch name {
	case "hosts":
		if hosts != 1 || len(ds) != 1 {
			return errors.New("the hosts case reports other than the hosts finding alone")
		}
	case "url":
		switch {
		case hosts != 0:
			return errors.New("the URL case reports a hosts finding")
		case process == 0:
			return errors.New("the URL case reports no effective process definition")
		case !shadowedFiles:
			return errors.New("the URL case reports a file definition effective")
		case !scopes["user"] || !scopes["local"] || !scopes["shared"] || registered == 0:
			return errors.New("the URL case lacks a shadowed user, local, shared or registered definition")
		}
	case "both":
		switch {
		case hosts == 0:
			return errors.New("the case with both findings reports no hosts finding")
		case process != 0:
			// A process definition would take precedence over the file definition this case seeds as effective.
			return errors.New("the case with both findings reports an effective process definition")
		case effectiveFile == 0:
			return errors.New("the case with both findings reports no effective file definition")
		case registered == 0:
			return errors.New("the case with both findings reports no shadowed registered definition")
		}
	case "neither":
		if len(ds) != 0 {
			return errors.New("the case with neither finding reports a finding")
		}
	}
	return nil
}

// checkFileRow checks one file row's role, result, images and the agreement of its label with its images.
func checkFileRow(f *fileRow) error {
	if !slices.Contains(fileRoles, f.Role) {
		return errors.New("unknown file role")
	}
	if !slices.Contains(fileResults, f.Result) {
		return errors.New("unknown file result")
	}
	if err := checkImage(f.Before); err != nil {
		return fmt.Errorf("before image: %w", err)
	}
	if err := checkImage(f.After); err != nil {
		return fmt.Errorf("after image: %w", err)
	}
	before, after := f.Before.Kind != "absent", f.After.Kind != "absent"
	switch f.Result {
	case "unchanged":
		if f.Before != f.After {
			return errors.New("labelled unchanged over different images")
		}
	case "created":
		if before || !after {
			return errors.New("labelled created without going from absent to present")
		}
	case "removed":
		if !before || after {
			return errors.New("labelled removed without going from present to absent")
		}
	case "replaced":
		if !before || !after {
			return errors.New("labelled replaced over an absent image")
		}
	}
	return nil
}

// checkImage checks one image's shape. A link target must be a clean relative path that stays inside the fixture.
func checkImage(img image) error {
	switch img.Kind {
	case "absent":
		if img.Mode != 0 || img.SHA256 != "" || img.Link != "" {
			return errors.New("an absent image has a mode, a digest or a link")
		}
	case "regular":
		if img.Mode > 0o777 || img.SHA256 == "" || img.Link != "" {
			return errors.New("a regular image needs permission bits and a digest, and no link")
		}
	case "symlink":
		if img.Mode > 0o777 || img.SHA256 == "" || img.Link == "" {
			return errors.New("a symlink image needs its target's permission bits and digest, and a link")
		}
		if path.IsAbs(img.Link) || path.Clean(img.Link) != img.Link || img.Link == "." || img.Link == ".." || strings.HasPrefix(img.Link, "../") {
			return errors.New("a link target is not a clean relative path inside the fixture")
		}
	default:
		return errors.New("an image of an unknown kind")
	}
	return nil
}

// checkHookRow checks what every hook row must satisfy on its own.
func checkHookRow(h *hookRow) error {
	switch {
	case !slices.Contains(hookPlugins, h.Plugin):
		return errors.New("unknown plugin")
	case !slices.Contains(hookEvents, h.Event):
		return errors.New("unknown event")
	case !slices.Contains(hookForms, h.Form):
		return errors.New("unknown form")
	case h.Matcher != "" && h.Matcher != settingsMatcher:
		return errors.New("a matcher other than the configured one")
	case h.Event == "SessionStart" && !slices.Contains(hookTriggers, h.Trigger):
		return errors.New("a SessionStart row without a known source")
	case h.Event == "UserPromptSubmit" && h.Trigger != "":
		return errors.New("a UserPromptSubmit row with a trigger")
	case h.Dispatched && (h.Exit == nil || *h.Exit > 255):
		return errors.New("a dispatched hook without an exit status from 0 to 255")
	case !h.Dispatched && (h.Exit != nil || h.Stdout != emptyDigest || h.Stderr != emptyDigest):
		return errors.New("a hook that was not dispatched reports an exit status or output")
	}
	return nil
}

// slot is one step name repeated between min and max times in a cycle; max below zero means no upper bound.
type slot struct {
	step     string
	min, max int
}

// stepTemplate is the order of one cycle's steps. Neighbouring slots name different steps, so matching them greedily
// is exact.
func stepTemplate(k cycleKey) []slot {
	one := func(names ...string) []slot {
		out := make([]slot, 0, len(names))
		for _, n := range names {
			out = append(out, slot{n, 1, 1})
		}
		return out
	}
	start := k.branch == "start"
	t := one("old-hook", "cold-hook", "legacy-go-hook", "node-start", "legacy-settings", "doctor", "migrate-refusal", "disable-old")
	if k.name == "neither" && start {
		t = append(t, one("node-listener-only")...)
	}
	// Only a case with a hosts block gets the hosts remedy, before any URL work. URL remedies repeat once per remaining
	// affected file: the URL case keeps at least one, while the hosts remedy may already have reconciled the remaining
	// definitions of the case with both. Only the process definition gets the process remedy.
	switch k.name {
	case "hosts":
		t = append(t, one("hosts-remedy")...)
	case "url":
		t = append(t, slot{"url-remedy", 1, -1}, slot{"process-remedy", 1, 1})
	case "both":
		t = append(t, slot{"hosts-remedy", 1, 1}, slot{"url-remedy", 0, -1})
	}
	t = append(t, one("node-stop")...)
	switch {
	case k.name == "hosts" && start:
		t = append(t, one("hosts-block-only")...)
	case k.name == "url" && !start:
		t = append(t, one("url-only-eligible")...)
	case k.name == "neither" && !start:
		t = append(t, slot{"old-not-disabled", 6, 6})
	case k.name == "neither" && start:
		t = append(t, one("wrong-end-state", "foreign-generation")...)
	}
	t = append(t, one("forward")...)
	if k.name == "neither" && start {
		t = append(t, one("install-go")...)
	}
	t = append(t, one("go-hook")...)
	if start {
		t = append(t, one("go-settings", "go-gate")...)
	}
	return append(t, one(
		"old-suppressed", "forced-clone", "edit", "rollback", "rolled-back-hook", "enable-old", "node-hook",
		"node-restart", "restored-settings", "disable-again", "node-stop-again", "forward-again", "cleanup",
	)...)
}

// checkOrder matches a cycle's steps against its template: every step in place, conditional steps only where they
// belong, controls at their splice points and nothing invented.
func checkOrder(k cycleKey, steps []*step) error {
	i := 0
	for _, sl := range stepTemplate(k) {
		n := 0
		for i < len(steps) && steps[i].row.Step == sl.step && (sl.max < 0 || n < sl.max) {
			i++
			n++
		}
		if n < sl.min {
			return fmt.Errorf("step %q is missing or out of order", sl.step)
		}
	}
	if i != len(steps) {
		return errors.New("a step is out of order or outside the vocabulary")
	}
	return nil
}

func exitIs(r *caseRow, status uint64) bool {
	return r.Exit != nil && *r.Exit == status
}

// checkStep checks one step's own outcome, findings, file rows and hook rows.
func checkStep(k cycleKey, s *step) error {
	r := s.row
	deferred := k.name == "neither" && k.branch == "start"
	switch r.Step {
	case "doctor":
		want := uint64(1)
		if k.name == "neither" {
			want = 0
		}
		if !exitIs(r, want) {
			return errors.New("doctor's exit status does not match the case")
		}
		if err := checkFindings(k.name, r.Diagnoses); err != nil {
			return err
		}
	case "node-start":
		if r.Listener != "node" {
			return errors.New("no Node listener after the start")
		}
	case "node-stop":
		if r.Listener != "none" {
			return errors.New("a listener remains after Node stops")
		}
	case "migrate-refusal":
		if !exitIs(r, 1) || r.Stdout != emptyDigest || r.Listener != "node" {
			return errors.New("the migration refusal does not exit 1 with empty stdout while Node listens")
		}
		if err := checkFindings(k.name, r.Diagnoses); err != nil {
			return err
		}
	case occupiedControl:
		if r.Listener != occupiedListener || len(r.Diagnoses) != 0 || !exitIs(r, 1) || r.Stdout != emptyDigest || r.Stderr != occupiedDigest {
			return errors.New("the listener-only control is not the occupied-port refusal")
		}
	case "hosts-block-only":
		if r.Listener != "none" || !exitIs(r, 1) || r.Stdout != emptyDigest {
			return errors.New("the hosts-only control is not a refusal on an empty port")
		}
		if err := checkFindings("hosts", r.Diagnoses); err != nil {
			return err
		}
	case "url-only-eligible":
		if !exitIs(r, 0) || !r.Marker || r.Listener != "none" {
			return errors.New("the URL-only control does not migrate and stay stopped")
		}
		// The control's point is that the URL sources keep their bytes, so it must report at least one of them; it is
		// not held to the full inventory of a refusal.
		// An absent image shows no definition, so only a present one counts; the equality check below covers its after
		// image.
		if !slices.ContainsFunc(s.files, func(f *fileRow) bool { return slices.Contains(endpointRoles, f.Role) && f.Before.Kind != "absent" }) {
			return errors.New("the URL-only control reports no present settings file or process environment")
		}
		if err := checkUnchanged(s, false); err != nil {
			return err
		}
	case "old-not-disabled", "wrong-end-state", "foreign-generation":
		if !exitIs(r, 1) || r.Stdout != emptyDigest {
			return errors.New("a refusal control does not exit 1 with empty stdout")
		}
	case "forward":
		if !exitIs(r, 0) {
			return errors.New("the forward migration fails")
		}
		if k.branch == "start" {
			if r.Listener != "go" || r.Marker {
				return errors.New("the started forward does not report Go without the stop marker")
			}
		} else {
			if r.Listener != "none" || !r.Marker {
				return errors.New("the stopped forward does not report no listener with the stop marker")
			}
			if err := requireKept(s, "marker"); err != nil {
				return err
			}
		}
		if deferred {
			// The deferred branch publishes its breadcrumb only after the Go plugin is installed.
			if err := requireKept(s, "breadcrumb"); err != nil {
				return err
			}
		}
		if err := checkOwnedOnly(s); err != nil {
			return err
		}
	case "forward-again":
		if !exitIs(r, 0) || r.Listener != "go" || r.Marker {
			return errors.New("the second forward does not start Go and remove the stop marker")
		}
		if err := checkOwnedOnly(s); err != nil {
			return err
		}
	case "go-gate":
		// The gate's generation is compared with the running start's in checkGenerations.
		if !exitIs(r, 0) || r.Listener != "go" {
			return errors.New("the readiness gate fails or does not observe the Go listener")
		}
	case "rollback":
		if r.Listener != "none" {
			return errors.New("a listener remains after rollback")
		}
		// The foreign edit is made in a settings file, which exists before and after the rollback; which one is not fixed.
		if !slices.ContainsFunc(s.files, func(f *fileRow) bool {
			return f.Result == "preserved" && slices.Contains(settingsRoles, f.Role) && f.Before.Kind != "absent" && f.After.Kind != "absent"
		}) {
			return errors.New("the rollback does not report the foreign settings edit preserved")
		}
		if deferred {
			// The deferred publication is not a journaled change, so rollback leaves the breadcrumb alone.
			for _, f := range s.files {
				if f.Role == "breadcrumb" && f.Before != f.After {
					return errors.New("the rollback changes the deferred breadcrumb")
				}
			}
		}
	case "forced-clone":
		if !slices.ContainsFunc(s.files, func(f *fileRow) bool { return f.Role == "breadcrumb" && f.Result == "replaced" }) {
			return errors.New("the forced clone does not report the breadcrumb replaced")
		}
	case "node-restart":
		if r.Listener != "node" {
			return errors.New("no Node listener after the restart")
		}
	case "node-stop-again", "cleanup":
		if r.Listener != "none" {
			return errors.New("a listener remains after the step")
		}
	}
	if slices.Contains(immutableSteps, r.Step) {
		if err := checkUnchanged(s, true); err != nil {
			return err
		}
	}
	for _, f := range s.files {
		// The stop marker's image after the step agrees with the marker the case row reports.
		if f.Role == "marker" && (f.After.Kind != "absent") != r.Marker {
			return errors.New("the marker image disagrees with the reported stop marker")
		}
	}
	return checkStepHooks(k, s)
}

// checkUnchanged requires every reported scoped file and process environment image to be equal before and after,
// whatever its label says, and the process environment to be reported when requireEnv is set.
func checkUnchanged(s *step, requireEnv bool) error {
	env := false
	for _, f := range s.files {
		if f.Role != "process-env" && !slices.Contains(scopedRoles, f.Role) {
			continue
		}
		env = env || f.Role == "process-env"
		if f.Before != f.After {
			return errors.New("a check changes a scoped file or the process environment")
		}
	}
	if requireEnv && !env {
		return errors.New("an immutable check does not report the process environment")
	}
	return nil
}

// requireKept requires the step to report role, present and identical before and after.
func requireKept(s *step, role string) error {
	found := false
	for _, f := range s.files {
		if f.Role != role {
			continue
		}
		found = true
		if f.Before.Kind == "absent" || f.Before != f.After {
			return fmt.Errorf("the %s is not kept identical", role)
		}
	}
	if !found {
		return fmt.Errorf("the %s is not reported", role)
	}
	return nil
}

// checkOwnedOnly requires a forward migration to report its settings edits as limited to owned hooks. A settings file
// it reports with equal images was not edited, so the flag is not required there.
func checkOwnedOnly(s *step) error {
	for _, f := range s.files {
		if slices.Contains(settingsRoles, f.Role) && f.Before != f.After && !f.OwnedOnly {
			return errors.New("a forward settings edit is not limited to owned hooks")
		}
	}
	return nil
}

// checkStepHooks checks the hook rows a step must and may carry: one plugin row at each plugin hook step, the four
// settings rows at each settings step and none anywhere else.
func checkStepHooks(k cycleKey, s *step) error {
	step := s.row.Step
	if plugin, ok := pluginHookSteps[step]; ok {
		if len(s.hooks) != 1 {
			return errors.New("a plugin hook step does not carry exactly one hook row")
		}
		h := s.hooks[0]
		suppressed, forced := step == "old-suppressed", step == "forced-clone"
		if h.Plugin != plugin || h.Event != "SessionStart" || h.Matcher != "" || h.Trigger != "startup" || h.Form != "shell" {
			return errors.New("a plugin hook row is not its plugin's SessionStart shell row for startup")
		}
		if h.Disabled != (suppressed || forced) || h.Dispatched == suppressed {
			return errors.New("a plugin hook row's enablement or dispatch does not match its step")
		}
		var exit uint64
		var stdout, stderr string
		switch {
		case step == "cold-hook", step == "rolled-back-hook" && k.name == "neither" && k.branch == "start":
			// The Go hook on a home without the stable executable answers with the cold-install output.
			exit, stdout, stderr = 0, coldDigest, emptyDigest
		case step == "legacy-go-hook", step == "rolled-back-hook":
			exit, stdout, stderr = 1, emptyDigest, legacyRefusalDigest
		case step == "go-hook":
			exit, stdout, stderr = 0, emptyDigest, emptyDigest
		default:
			return nil
		}
		if h.Exit == nil || *h.Exit != exit || h.Stdout != stdout || h.Stderr != stderr {
			return errors.New("a Go hook's exit status or output is not the fixed one for its step")
		}
		return nil
	}
	if form, ok := settingsHookSteps[step]; ok {
		if len(s.hooks) != len(settingsHookRows) {
			return errors.New("a settings step does not carry exactly its four hook rows")
		}
		want := map[settingsTuple]bool{}
		for _, t := range settingsHookRows {
			want[t] = true
		}
		for _, h := range s.hooks {
			t := settingsTuple{h.Event, h.Matcher, h.Trigger, h.Dispatched}
			if h.Plugin != "settings" || h.Disabled || h.Form != form || !want[t] {
				return errors.New("a settings hook row is not one of the four required rows")
			}
			delete(want, t)
			if h.Dispatched && *h.Exit != 0 {
				return errors.New("a dispatched settings hook does not exit 0")
			}
		}
		return nil
	}
	if len(s.hooks) != 0 {
		return errors.New("a hook row joins a step that dispatches no hook")
	}
	return nil
}

// isStart reports whether step starts a Go gateway in cycle k: the first forward of a start branch and the second
// forward of every branch.
func isStart(k cycleKey, step string) bool {
	return step == "forward-again" || step == "forward" && k.branch == "start"
}

// checkGenerations binds every Go generation to a successful start. Each start carries a generation that no other
// start or control reported. In the live cycle, a later step that reports a Go listener must carry the generation of
// the start still running, and the readiness gate must report it; a step that reports any other listener ends the
// running start, so a Go generation after it without a new start was produced by no start. A negative control runs
// on a separate copy: it neither continues nor ends the live start, and a generation it reports is its own and must
// differ from every other. The forced dispatch of the old hook runs on a disposable clone of the live home: it neither
// ends nor replaces the running start, and a Go generation it reports must be the running start's.
func checkGenerations(cycles map[cycleKey][]*step) error {
	seen := map[string]bool{}
	fresh := func(r *caseRow) error {
		if seen[r.Generation] {
			return fmt.Errorf("line %d: a generation is reused by another start", r.line)
		}
		seen[r.Generation] = true
		return nil
	}
	for _, name := range caseNames {
		for _, branch := range branchNames {
			k := cycleKey{name, branch}
			running := ""
			for _, s := range cycles[k] {
				r := s.row
				switch {
				case slices.Contains(controlSteps, r.Step):
					if r.Generation != "" {
						if err := fresh(r); err != nil {
							return err
						}
					}
					continue
				case r.Step == "forced-clone":
					// The forced dispatch runs on a disposable clone: what it reports neither ends nor replaces the live
					// start, but a Go generation it reports must be the running one.
					if r.Generation != "" && r.Generation != running {
						return fmt.Errorf("line %d: the clone reports a Go generation other than the running start's", r.line)
					}
					continue
				case isStart(k, r.Step):
					if r.Generation == "" {
						return fmt.Errorf("line %d: a start reports no Go generation", r.line)
					}
					if err := fresh(r); err != nil {
						return err
					}
					running = r.Generation
				case r.Generation == "":
					running = ""
				case r.Generation != running:
					return fmt.Errorf("line %d: a Go generation that no running start of the cycle produced", r.line)
				}
				if r.Step == "go-gate" && (running == "" || r.Generation != running) {
					return fmt.Errorf("line %d: the readiness gate does not report the running start's generation", r.line)
				}
			}
		}
	}
	return nil
}

// checkPending requires each pending-generation control to report at least one manifest and at least one events image
// pair, and every such pair to be regular before the control with the whole image after equal to it. Each control
// starts from a pending start captured for it alone, so nothing is compared across the controls: neither equal nor
// different digests are required, and no digest stands for a private generation.
func checkPending(steps []*step) error {
	roles := []string{"manifest", "events"}
	for _, s := range steps {
		if !slices.Contains(pendingControls, s.row.Step) {
			continue
		}
		for _, role := range roles {
			reported := false
			for _, f := range s.files {
				if f.Role != role {
					continue
				}
				if f.Before.Kind != "regular" || f.Before != f.After {
					return fmt.Errorf("line %d: a pending journal image is not regular and unchanged", f.line)
				}
				reported = true
			}
			if !reported {
				return fmt.Errorf("a pending control does not report its %s", role)
			}
		}
	}
	return nil
}

// uuidV4 reports whether s is a lowercase RFC 4122 version-4 UUID.
func uuidV4(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := range len(s) {
		switch i {
		case 8, 13, 18, 23:
			if s[i] != '-' {
				return false
			}
		default:
			if !lowerHex(s[i : i+1]) {
				return false
			}
		}
	}
	return s[14] == '4' && strings.IndexByte("89ab", s[19]) >= 0
}
