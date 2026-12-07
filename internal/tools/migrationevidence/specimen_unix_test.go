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
	json "encoding/json/v2"
	"strings"
	"testing"
)

const (
	rehEvTRevision      = "7eab3e3fb6e3adee3e9fee097d31ba5537b5cb2b"
	rehEvTOtherRevision = "1450ad53b33507c32fbd88045bcc02ac621ad28d"

	// The pinned source commit, its root tree and its plugin tree.
	rehEvTSourceCommit = "a8501f25175572071a0d085d34346dcf67e49b23"
	rehEvTSourceTree   = "22be5dae8859c7307906f938fa364b7ffadf006c"
	rehEvTPluginTree   = "aaf4f26b527c2ff08dbc47707a5f69e6ec2cf40a"

	rehEvTPackage = "github.com/zchee/claude-code-model-gateway/internal/migrate"

	// SHA-256 of the empty stream.
	rehEvTEmpty = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	// SHA-256 of "model-gateway: migration refused: gateway port is occupied.\n".
	rehEvTOccupied = "c04e315a5a4b7601328d3146a64e84793c48428f1fe50932cbce28045f6d7ea2"
	// SHA-256 of the cold-install output of the plugin's session-start wrapper: its one JSON object and a line feed.
	rehEvTCold = "fde485a889fcd6f8ab2ba6e92d6384d75165f886e0365b09aae6a318ee457089"
	// SHA-256 of "model-gateway: legacy installation; run migrate.\n".
	rehEvTLegacyRefusal = "260d24b128e46e9ea0f5ae3a25c577c0b0c901e0961f88f1d281d7df3d0f31aa"

	// Synthetic images of the pending journal's manifest and events prefix, captured once and restored before each
	// generation control, and a second pair for rows whose point is that a control started from other bytes.
	rehEvTManifest      = "2285d3b892f440f1055057c04076197359274a7c89cdec74511c72c5c36d03e7"
	rehEvTEvents        = "19d493104d5024e501f8c0a7beafbf94c2ea763d84799f9cc3b54fec0c961c7a"
	rehEvTOtherManifest = "7fcb0afc324e5dd4541ce2a8e9966f095f2d27199db27263dd1ce6abb129e2dd"
	rehEvTOtherEvents   = "3c17dc19b45bc332c357fa14d3907e8946f5ffbf6bcd91ecb07f624ce9a3e265"
)

// Journaled generations, one per successful start of the specimen: the first forward of each start branch and the
// second forward of every branch.
const (
	rehEvTGenHostsStart        = "ad2a0d4d-e6cb-4e3e-8595-e4f7268c6859"
	rehEvTGenHostsStartAgain   = "26a7503a-191a-4ccf-8eae-2fd9ee884f74"
	rehEvTGenHostsKeepAgain    = "f411b618-486f-4ca7-8f20-021b8810640b"
	rehEvTGenURLStart          = "45a6f701-1add-4300-b9e5-c849f8d9dd25"
	rehEvTGenURLStartAgain     = "2c5dd236-8b87-4673-9e6a-648a0d1ded3a"
	rehEvTGenURLKeepAgain      = "77b06175-f114-4cdd-9bc4-1ddcde361419"
	rehEvTGenBothStart         = "9ac44141-554c-4223-a349-923999e2a2b2"
	rehEvTGenBothStartAgain    = "26d82f42-b840-4bd0-b9d7-e060a6901147"
	rehEvTGenBothKeepAgain     = "fcedb9a1-e42f-433b-8093-d70f71a8c5fd"
	rehEvTGenNeitherStart      = "cb4a278a-c78a-4eca-8a36-22862b3261b2"
	rehEvTGenNeitherStartAgain = "e3465be9-4cd9-43ef-9393-a5c2a9d8746d"
	rehEvTGenNeitherKeepAgain  = "27499df9-fd0e-4540-9615-d8b1a62c3982"
)

type rehEvTRunner struct {
	Schema       uint64 `json:"schema"`
	Revision     string `json:"revision"`
	SourceCommit string `json:"sourceCommit"`
	SourceTree   string `json:"sourceTree"`
	PluginTree   string `json:"pluginTree"`
	Runner       string `json:"runner"`
	RunID        uint64 `json:"runId"`
	Attempt      uint64 `json:"attempt"`
	MeasuredAt   string `json:"measuredAt"`
	Go           string `json:"go"`
	Node         string `json:"node"`
	Ajv          string `json:"ajv"`
}

type rehEvTDiagnosis struct {
	Kind      string `json:"kind"`
	Scope     string `json:"scope"`
	Effective *bool  `json:"effective"`
	Remedy    string `json:"remedy"`
}

type rehEvTCaseRow struct {
	Case             string            `json:"case"`
	Branch           string            `json:"branch"`
	Step             string            `json:"step"`
	Seq              uint64            `json:"seq"`
	Role             string            `json:"role"`
	Exit             *uint64           `json:"exit"`
	Signal           *uint64           `json:"signal"`
	Stdout           string            `json:"stdout"`
	Stderr           string            `json:"stderr"`
	Diagnoses        []rehEvTDiagnosis `json:"diagnoses"`
	Listener         string            `json:"listener"`
	Generation       *string           `json:"generation"`
	Marker           bool              `json:"marker"`
	UpstreamRequests uint64            `json:"upstreamRequests"`
}

type rehEvTImage struct {
	Kind   string  `json:"kind"`
	Mode   uint64  `json:"mode"`
	SHA256 *string `json:"sha256"`
	Link   *string `json:"link"`
}

type rehEvTFileRow struct {
	Case      string      `json:"case"`
	Branch    string      `json:"branch"`
	Seq       uint64      `json:"seq"`
	Role      string      `json:"role"`
	Index     uint64      `json:"index"`
	Before    rehEvTImage `json:"before"`
	After     rehEvTImage `json:"after"`
	OwnedOnly bool        `json:"ownedOnly"`
	Result    string      `json:"result"`
}

type rehEvTHookRow struct {
	Case       string  `json:"case"`
	Branch     string  `json:"branch"`
	Seq        uint64  `json:"seq"`
	Plugin     string  `json:"plugin"`
	Event      string  `json:"event"`
	Matcher    *string `json:"matcher"`
	Trigger    *string `json:"trigger"`
	Disabled   bool    `json:"disabled"`
	Dispatched bool    `json:"dispatched"`
	Form       string  `json:"form"`
	Exit       *uint64 `json:"exit"`
	Stdout     string  `json:"stdout"`
	Stderr     string  `json:"stderr"`
}

type rehEvTContainment struct {
	Schema             uint64 `json:"schema"`
	Unit               string `json:"unit"`
	RunnerUID          uint64 `json:"runnerUid"`
	PrivateNetwork     bool   `json:"privateNetwork"`
	InitialFixturePids uint64 `json:"initialFixturePids"`
	DetachedMemberSeen bool   `json:"detachedMemberSeen"`
	FinalFixturePids   uint64 `json:"finalFixturePids"`
	FinalListeners     uint64 `json:"finalListeners"`
	UnexpectedSignals  uint64 `json:"unexpectedSignals"`
	OutsideChanges     uint64 `json:"outsideChanges"`
}

type rehEvTGoTestRow struct {
	Action  string  `json:"action"`
	Package string  `json:"package"`
	Test    *string `json:"test"`
}

// rehEvTStep is one case step before it is numbered: its case row and the file and hook rows that join it.
type rehEvTStep struct {
	row   rehEvTCaseRow
	files []rehEvTFileRow
	hooks []rehEvTHookRow
}

// rehEvTCycle is one case and end-state branch with its steps in execution order.
type rehEvTCycle struct {
	name, branch string
	steps        []rehEvTStep
}

// rehEvTPlan is the specimen before numbering. Rows change it through its cycles (to move, add or drop steps, which
// renumbers every joined row consistently) or after assembly (to change one field).
type rehEvTPlan struct {
	b           *rehEvTBuilder
	runner      rehEvTRunner
	cycles      []rehEvTCycle
	containment rehEvTContainment
	goTest      []rehEvTGoTestRow
}

// rehEvTRows is the numbered specimen, one slice per candidate file.
type rehEvTRows struct {
	runner      rehEvTRunner
	cases       []rehEvTCaseRow
	files       []rehEvTFileRow
	hooks       []rehEvTHookRow
	containment rehEvTContainment
	goTest      []rehEvTGoTestRow
}

// rehEvTBuilder builds steps and hands out the synthetic digests of the pool in a fixed order, so every build of
// the base plan produces the same rows.
type rehEvTBuilder struct {
	t    *testing.T
	next int
}

func (b *rehEvTBuilder) draw() string {
	b.t.Helper()
	if b.next >= len(rehEvTPoolDigests) {
		b.t.Fatal("the synthetic digest pool is exhausted")
	}
	d := rehEvTPoolDigests[b.next]
	b.next++
	return d
}

// rehEvTState is what a case row reports after its step: the observed listener, the generation of a Go listener and
// whether the stop marker exists.
type rehEvTState struct {
	listener   string
	generation string
	marker     bool
}

var (
	rehEvTInitial = rehEvTState{listener: "none"}
	rehEvTNode    = rehEvTState{listener: "node"}
	rehEvTStopped = rehEvTState{listener: "none", marker: true}
)

func rehEvTRunning(generation string) rehEvTState {
	return rehEvTState{listener: "go", generation: generation}
}

func rehEvTRegular(digest string) rehEvTImage {
	return rehEvTImage{Kind: "regular", Mode: 0o600, SHA256: new(digest)}
}

func rehEvTSymlink(digest, link string) rehEvTImage {
	return rehEvTImage{Kind: "symlink", Mode: 0o755, SHA256: new(digest), Link: new(link)}
}

func rehEvTAbsent() rehEvTImage {
	return rehEvTImage{Kind: "absent"}
}

func rehEvTFile(role, result string, ownedOnly bool, before, after rehEvTImage) rehEvTFileRow {
	return rehEvTFileRow{Role: role, Before: before, After: after, OwnedOnly: ownedOnly, Result: result}
}

// rehEvTImmutableRoles are the files and the process environment that every immutable check reports.
var rehEvTImmutableRoles = []string{"hosts", "user", "local", "shared", "registered-local", "registered-shared", "process-env"}

// rehEvTContent is one cycle's images of the files its immutable checks report; a check that changes nothing
// reports the same bytes before and after, and the clones of a cycle start from the same bytes.
type rehEvTContent map[string]string

func (b *rehEvTBuilder) content() rehEvTContent {
	c := rehEvTContent{}
	for _, role := range rehEvTImmutableRoles {
		c[role] = b.draw()
	}
	return c
}

func (c rehEvTContent) unchanged() []rehEvTFileRow {
	rows := make([]rehEvTFileRow, 0, len(rehEvTImmutableRoles))
	for _, role := range rehEvTImmutableRoles {
		rows = append(rows, rehEvTFile(role, "unchanged", true, rehEvTRegular(c[role]), rehEvTRegular(c[role])))
	}
	return rows
}

// pending adds the journal manifest and events prefix of the captured pending start to an immutable check.
func (c rehEvTContent) pending() []rehEvTFileRow {
	return append(c.unchanged(),
		rehEvTFile("manifest", "unchanged", true, rehEvTRegular(rehEvTManifest), rehEvTRegular(rehEvTManifest)),
		rehEvTFile("events", "unchanged", true, rehEvTRegular(rehEvTEvents), rehEvTRegular(rehEvTEvents)),
	)
}

func rehEvTHostsFinding() rehEvTDiagnosis {
	return rehEvTDiagnosis{Kind: "hosts", Scope: "hosts", Remedy: "node-disable"}
}

func rehEvTURLFinding(scope string, effective bool, remedy string) rehEvTDiagnosis {
	return rehEvTDiagnosis{Kind: "url", Scope: scope, Effective: new(effective), Remedy: remedy}
}

// rehEvTHostsDiagnoses is the hosts case: one valid marked block and no legacy URL.
func rehEvTHostsDiagnoses() []rehEvTDiagnosis {
	return []rehEvTDiagnosis{rehEvTHostsFinding()}
}

// rehEvTURLDiagnoses is the URL case: an effective process definition first, then the shadowed user, current
// project and registered project definitions.
func rehEvTURLDiagnoses() []rehEvTDiagnosis {
	return []rehEvTDiagnosis{
		rehEvTURLFinding("process", true, "unset-process"),
		rehEvTURLFinding("user", false, "node-env-user"),
		rehEvTURLFinding("local", false, "node-env-project"),
		rehEvTURLFinding("shared", false, "node-env-project"),
		rehEvTURLFinding("registered-local", false, "node-env-project"),
		rehEvTURLFinding("registered-shared", false, "node-env-project"),
	}
}

// rehEvTBothDiagnoses is the case with both findings: the hosts block first, then an effective file definition and
// the shadowed registered definitions.
func rehEvTBothDiagnoses() []rehEvTDiagnosis {
	return []rehEvTDiagnosis{
		rehEvTHostsFinding(),
		rehEvTURLFinding("local", true, "node-env-project"),
		rehEvTURLFinding("registered-local", false, "node-env-project"),
		rehEvTURLFinding("registered-shared", false, "node-env-project"),
	}
}

func (b *rehEvTBuilder) diagnosed(step, role string, exit uint64, stdout, stderr string, s rehEvTState, diagnoses []rehEvTDiagnosis, files ...rehEvTFileRow) rehEvTStep {
	if diagnoses == nil {
		diagnoses = []rehEvTDiagnosis{}
	}
	row := rehEvTCaseRow{
		Step:      step,
		Role:      role,
		Exit:      new(exit),
		Stdout:    stdout,
		Stderr:    stderr,
		Diagnoses: diagnoses,
		Listener:  s.listener,
		Marker:    s.marker,
	}
	if s.generation != "" {
		row.Generation = new(s.generation)
	}
	return rehEvTStep{row: row, files: files}
}

func (b *rehEvTBuilder) command(step, role string, exit uint64, stdout, stderr string, s rehEvTState, files ...rehEvTFileRow) rehEvTStep {
	return b.diagnosed(step, role, exit, stdout, stderr, s, nil, files...)
}

// dispatched is a host dispatch of one plugin's SessionStart hook in shell form, without a matcher, for the startup
// source. The case row carries the hook command's exit status and streams.
func (b *rehEvTBuilder) dispatched(step, plugin string, disabled bool, exit uint64, stdout, stderr string, s rehEvTState, files ...rehEvTFileRow) rehEvTStep {
	st := b.command(step, "host", exit, stdout, stderr, s, files...)
	st.hooks = []rehEvTHookRow{{
		Plugin:     plugin,
		Event:      "SessionStart",
		Trigger:    new("startup"),
		Disabled:   disabled,
		Dispatched: true,
		Form:       "shell",
		Exit:       new(exit),
		Stdout:     stdout,
		Stderr:     stderr,
	}}
	return st
}

// suppressed is the host declining to dispatch a disabled plugin's hook: no command runs, so the hook row has no exit
// status and empty streams, and the host step itself succeeds silently.
func (b *rehEvTBuilder) suppressed(step, plugin string, s rehEvTState) rehEvTStep {
	st := b.command(step, "host", 0, rehEvTEmpty, rehEvTEmpty, s)
	st.hooks = []rehEvTHookRow{{
		Plugin:   plugin,
		Event:    "SessionStart",
		Trigger:  new("startup"),
		Disabled: true,
		Form:     "shell",
		Stdout:   rehEvTEmpty,
		Stderr:   rehEvTEmpty,
	}}
	return st
}

// settings is a host dispatch of the settings hooks: SessionStart for the startup, resume and clear sources under
// the configured matcher, and UserPromptSubmit. The matcher does not match clear, so that hook does not run.
func (b *rehEvTBuilder) settings(step, form string, s rehEvTState) rehEvTStep {
	st := b.command(step, "host", 0, rehEvTEmpty, rehEvTEmpty, s)
	st.hooks = []rehEvTHookRow{
		{Plugin: "settings", Event: "SessionStart", Matcher: new("startup|resume"), Trigger: new("startup"), Dispatched: true, Form: form, Exit: new(uint64(0)), Stdout: b.draw(), Stderr: b.draw()},
		{Plugin: "settings", Event: "SessionStart", Matcher: new("startup|resume"), Trigger: new("resume"), Dispatched: true, Form: form, Exit: new(uint64(0)), Stdout: b.draw(), Stderr: b.draw()},
		{Plugin: "settings", Event: "UserPromptSubmit", Dispatched: true, Form: form, Exit: new(uint64(0)), Stdout: b.draw(), Stderr: b.draw()},
		{Plugin: "settings", Event: "SessionStart", Matcher: new("startup|resume"), Trigger: new("clear"), Form: form, Stdout: rehEvTEmpty, Stderr: rehEvTEmpty},
	}
	return st
}

func (b *rehEvTBuilder) oldHook() rehEvTStep {
	return b.dispatched("old-hook", "legacy", false, 0, b.draw(), b.draw(), rehEvTInitial)
}

func (b *rehEvTBuilder) coldHook() rehEvTStep {
	return b.dispatched("cold-hook", "go", false, 0, rehEvTCold, rehEvTEmpty, rehEvTInitial)
}

func (b *rehEvTBuilder) legacyGoHook() rehEvTStep {
	return b.dispatched("legacy-go-hook", "go", false, 1, rehEvTEmpty, rehEvTLegacyRefusal, rehEvTInitial)
}

func (b *rehEvTBuilder) nodeStart() rehEvTStep {
	return b.command("node-start", "node", 0, b.draw(), b.draw(), rehEvTNode)
}

func (b *rehEvTBuilder) legacySettings() rehEvTStep {
	return b.settings("legacy-settings", "shell", rehEvTNode)
}

func (b *rehEvTBuilder) doctor(exit uint64, c rehEvTContent, diagnoses []rehEvTDiagnosis, extra ...rehEvTFileRow) rehEvTStep {
	return b.diagnosed("doctor", "go", exit, b.draw(), b.draw(), rehEvTNode, diagnoses, append(c.unchanged(), extra...)...)
}

func (b *rehEvTBuilder) refusal(c rehEvTContent, diagnoses []rehEvTDiagnosis) rehEvTStep {
	return b.diagnosed("migrate-refusal", "go", 1, rehEvTEmpty, b.draw(), rehEvTNode, diagnoses, c.unchanged()...)
}

// launcher is a symbolic link image that a doctor check reports unchanged; it is the specimen's one symlink row.
func (b *rehEvTBuilder) launcher() rehEvTFileRow {
	d := b.draw()
	return rehEvTFile("launcher", "unchanged", true, rehEvTSymlink(d, "bin/model-gateway.js"), rehEvTSymlink(d, "bin/model-gateway.js"))
}

func (b *rehEvTBuilder) disableOld() rehEvTStep {
	return b.command("disable-old", "fixture", 0, rehEvTEmpty, rehEvTEmpty, rehEvTNode)
}

func (b *rehEvTBuilder) hostsRemedy() rehEvTStep {
	return b.command("hosts-remedy", "node", 0, b.draw(), b.draw(), rehEvTNode)
}

func (b *rehEvTBuilder) urlRemedy() rehEvTStep {
	return b.command("url-remedy", "node", 0, b.draw(), b.draw(), rehEvTNode)
}

func (b *rehEvTBuilder) processRemedy() rehEvTStep {
	return b.command("process-remedy", "fixture", 0, rehEvTEmpty, rehEvTEmpty, rehEvTNode)
}

func (b *rehEvTBuilder) nodeStop() rehEvTStep {
	return b.command("node-stop", "node", 0, b.draw(), b.draw(), rehEvTStopped)
}

// forwardStart migrates to a started Go gateway: owned hook edits in user settings and the stop marker removed.
func (b *rehEvTBuilder) forwardStart(generation string, extra ...rehEvTFileRow) rehEvTStep {
	return b.command("forward", "go", 0, b.draw(), b.draw(), rehEvTRunning(generation), append([]rehEvTFileRow{
		rehEvTFile("user", "replaced", true, rehEvTRegular(b.draw()), rehEvTRegular(b.draw())),
		rehEvTFile("marker", "removed", true, rehEvTRegular(b.draw()), rehEvTAbsent()),
	}, extra...)...)
}

// forwardKeep migrates and stays stopped: owned hook edits in user settings and the preexisting marker kept.
func (b *rehEvTBuilder) forwardKeep() rehEvTStep {
	marker := b.draw()
	return b.command("forward", "go", 0, b.draw(), b.draw(), rehEvTStopped,
		rehEvTFile("user", "replaced", true, rehEvTRegular(b.draw()), rehEvTRegular(b.draw())),
		rehEvTFile("marker", "unchanged", true, rehEvTRegular(marker), rehEvTRegular(marker)),
	)
}

// breadcrumbKept is the deferred branch's breadcrumb, which its first forward leaves alone.
func (b *rehEvTBuilder) breadcrumbKept() rehEvTFileRow {
	d := b.draw()
	return rehEvTFile("breadcrumb", "unchanged", true, rehEvTRegular(d), rehEvTRegular(d))
}

func (b *rehEvTBuilder) installGo(generation string) rehEvTStep {
	return b.command("install-go", "fixture", 0, rehEvTEmpty, rehEvTEmpty, rehEvTRunning(generation))
}

// goHook is the committed Go publication: exit 0 and both streams empty.
func (b *rehEvTBuilder) goHook(s rehEvTState) rehEvTStep {
	return b.dispatched("go-hook", "go", false, 0, rehEvTEmpty, rehEvTEmpty, s)
}

func (b *rehEvTBuilder) goSettings(generation string) rehEvTStep {
	return b.settings("go-settings", "exec", rehEvTRunning(generation))
}

func (b *rehEvTBuilder) goGate(generation string) rehEvTStep {
	return b.command("go-gate", "node", 0, b.draw(), b.draw(), rehEvTRunning(generation))
}

func (b *rehEvTBuilder) oldSuppressed(s rehEvTState) rehEvTStep {
	return b.suppressed("old-suppressed", "legacy", s)
}

// forcedClone runs the disabled old hook command directly on a disposable clone; its clone snapshot shows the
// breadcrumb replaced.
func (b *rehEvTBuilder) forcedClone(s rehEvTState) rehEvTStep {
	return b.dispatched("forced-clone", "legacy", true, 0, b.draw(), b.draw(), s,
		rehEvTFile("breadcrumb", "replaced", true, rehEvTRegular(b.draw()), rehEvTRegular(b.draw())),
	)
}

func (b *rehEvTBuilder) edit(s rehEvTState) rehEvTStep {
	return b.command("edit", "fixture", 0, rehEvTEmpty, rehEvTEmpty, s)
}

// rollbackStart rolls a started branch back: the foreign settings edit preserved and the stop marker restored.
func (b *rehEvTBuilder) rollbackStart() rehEvTStep {
	return b.command("rollback", "go", 0, b.draw(), b.draw(), rehEvTStopped,
		rehEvTFile("local", "preserved", true, rehEvTRegular(b.draw()), rehEvTRegular(b.draw())),
		rehEvTFile("marker", "created", true, rehEvTAbsent(), rehEvTRegular(b.draw())),
	)
}

// rollbackKeep rolls a stopped branch back: the foreign settings edit preserved and the marker untouched.
func (b *rehEvTBuilder) rollbackKeep() rehEvTStep {
	marker := b.draw()
	return b.command("rollback", "go", 0, b.draw(), b.draw(), rehEvTStopped,
		rehEvTFile("local", "preserved", true, rehEvTRegular(b.draw()), rehEvTRegular(b.draw())),
		rehEvTFile("marker", "unchanged", true, rehEvTRegular(marker), rehEvTRegular(marker)),
	)
}

// rolledBackRefusal is the Go hook on a rolled-back home whose original stable executable was restored.
func (b *rehEvTBuilder) rolledBackRefusal() rehEvTStep {
	return b.dispatched("rolled-back-hook", "go", false, 1, rehEvTEmpty, rehEvTLegacyRefusal, rehEvTStopped)
}

// rolledBackCold is the Go hook on a rolled-back home that never had a stable executable.
func (b *rehEvTBuilder) rolledBackCold() rehEvTStep {
	return b.dispatched("rolled-back-hook", "go", false, 0, rehEvTCold, rehEvTEmpty, rehEvTStopped)
}

func (b *rehEvTBuilder) enableOld() rehEvTStep {
	return b.command("enable-old", "fixture", 0, rehEvTEmpty, rehEvTEmpty, rehEvTStopped)
}

func (b *rehEvTBuilder) nodeHook() rehEvTStep {
	return b.dispatched("node-hook", "legacy", false, 0, b.draw(), b.draw(), rehEvTStopped)
}

func (b *rehEvTBuilder) nodeRestart() rehEvTStep {
	return b.command("node-restart", "node", 0, b.draw(), b.draw(), rehEvTNode)
}

func (b *rehEvTBuilder) restoredSettings() rehEvTStep {
	return b.settings("restored-settings", "shell", rehEvTNode)
}

func (b *rehEvTBuilder) disableAgain() rehEvTStep {
	return b.command("disable-again", "fixture", 0, rehEvTEmpty, rehEvTEmpty, rehEvTNode)
}

func (b *rehEvTBuilder) nodeStopAgain() rehEvTStep {
	return b.command("node-stop-again", "node", 0, b.draw(), b.draw(), rehEvTStopped)
}

func (b *rehEvTBuilder) forwardAgain(generation string) rehEvTStep {
	return b.command("forward-again", "go", 0, b.draw(), b.draw(), rehEvTRunning(generation),
		rehEvTFile("user", "replaced", true, rehEvTRegular(b.draw()), rehEvTRegular(b.draw())),
		rehEvTFile("marker", "removed", true, rehEvTRegular(b.draw()), rehEvTAbsent()),
	)
}

func (b *rehEvTBuilder) cleanup() rehEvTStep {
	return b.command("cleanup", "fixture", 0, rehEvTEmpty, rehEvTEmpty, rehEvTInitial)
}

// nodeListenerOnly is the clone whose only obstacle is its live Node listener. The control reports the port as
// occupied: it refuses without identifying the listener's owner.
func (b *rehEvTBuilder) nodeListenerOnly(c rehEvTContent) rehEvTStep {
	return b.diagnosed("node-listener-only", "go", 1, rehEvTEmpty, rehEvTOccupied, rehEvTState{listener: "occupied"}, nil, c.unchanged()...)
}

// hostsBlockOnly is the stopped clone whose only obstacle is the reinstated marked hosts block.
func (b *rehEvTBuilder) hostsBlockOnly(c rehEvTContent) rehEvTStep {
	return b.diagnosed("hosts-block-only", "go", 1, rehEvTEmpty, b.draw(), rehEvTStopped, rehEvTHostsDiagnoses(), c.unchanged()...)
}

// urlOnlyEligible is the stopped clone with only the legacy URL sources: it migrates and stays stopped, and the
// URL sources keep their bytes.
func (b *rehEvTBuilder) urlOnlyEligible(c rehEvTContent) rehEvTStep {
	return b.command("url-only-eligible", "go", 0, b.draw(), b.draw(), rehEvTStopped, c.unchanged()...)
}

func (b *rehEvTBuilder) oldNotDisabled(c rehEvTContent) rehEvTStep {
	return b.diagnosed("old-not-disabled", "go", 1, rehEvTEmpty, b.draw(), rehEvTStopped, nil, c.unchanged()...)
}

func (b *rehEvTBuilder) wrongEndState(c rehEvTContent) rehEvTStep {
	return b.diagnosed("wrong-end-state", "go", 1, rehEvTEmpty, b.draw(), rehEvTStopped, nil, c.pending()...)
}

// foreignGeneration faces a fixture listener, record and health answer for a generation other than the pending one.
func (b *rehEvTBuilder) foreignGeneration(c rehEvTContent) rehEvTStep {
	return b.diagnosed("foreign-generation", "go", 1, rehEvTEmpty, b.draw(), rehEvTState{listener: "foreign", marker: true}, nil, c.pending()...)
}

// rehEvTBasePlan builds the publicly valid specimen: four cases with both end-state branches, each a full cycle in
// execution order with its negative controls spliced in at their places.
func rehEvTBasePlan(t *testing.T) *rehEvTPlan {
	t.Helper()
	b := &rehEvTBuilder{t: t}
	hs, hk := b.content(), b.content()
	us, uk := b.content(), b.content()
	bs, bk := b.content(), b.content()
	ns, nk := b.content(), b.content()
	gHS := rehEvTRunning(rehEvTGenHostsStart)
	gUS := rehEvTRunning(rehEvTGenURLStart)
	gBS := rehEvTRunning(rehEvTGenBothStart)
	gNS := rehEvTRunning(rehEvTGenNeitherStart)
	p := &rehEvTPlan{b: b}
	p.cycles = []rehEvTCycle{
		{name: "hosts", branch: "start", steps: []rehEvTStep{
			b.oldHook(),
			b.coldHook(),
			b.legacyGoHook(),
			b.nodeStart(),
			b.legacySettings(),
			b.doctor(1, hs, rehEvTHostsDiagnoses(), b.launcher()),
			b.refusal(hs, rehEvTHostsDiagnoses()),
			b.disableOld(),
			b.hostsRemedy(),
			b.nodeStop(),
			b.hostsBlockOnly(hs),
			b.forwardStart(rehEvTGenHostsStart),
			b.goHook(gHS),
			b.goSettings(rehEvTGenHostsStart),
			b.goGate(rehEvTGenHostsStart),
			b.oldSuppressed(gHS),
			b.forcedClone(gHS),
			b.edit(gHS),
			b.rollbackStart(),
			b.rolledBackRefusal(),
			b.enableOld(),
			b.nodeHook(),
			b.nodeRestart(),
			b.restoredSettings(),
			b.disableAgain(),
			b.nodeStopAgain(),
			b.forwardAgain(rehEvTGenHostsStartAgain),
			b.cleanup(),
		}},
		{name: "hosts", branch: "keep-stopped", steps: []rehEvTStep{
			b.oldHook(),
			b.coldHook(),
			b.legacyGoHook(),
			b.nodeStart(),
			b.legacySettings(),
			b.doctor(1, hk, rehEvTHostsDiagnoses()),
			b.refusal(hk, rehEvTHostsDiagnoses()),
			b.disableOld(),
			b.hostsRemedy(),
			b.nodeStop(),
			b.forwardKeep(),
			b.goHook(rehEvTStopped),
			b.oldSuppressed(rehEvTStopped),
			b.forcedClone(rehEvTStopped),
			b.edit(rehEvTStopped),
			b.rollbackKeep(),
			b.rolledBackRefusal(),
			b.enableOld(),
			b.nodeHook(),
			b.nodeRestart(),
			b.restoredSettings(),
			b.disableAgain(),
			b.nodeStopAgain(),
			b.forwardAgain(rehEvTGenHostsKeepAgain),
			b.cleanup(),
		}},
		{name: "url", branch: "start", steps: []rehEvTStep{
			b.oldHook(),
			b.coldHook(),
			b.legacyGoHook(),
			b.nodeStart(),
			b.legacySettings(),
			b.doctor(1, us, rehEvTURLDiagnoses()),
			b.refusal(us, rehEvTURLDiagnoses()),
			b.disableOld(),
			b.urlRemedy(),
			b.urlRemedy(),
			b.urlRemedy(),
			b.processRemedy(),
			b.nodeStop(),
			b.forwardStart(rehEvTGenURLStart),
			b.goHook(gUS),
			b.goSettings(rehEvTGenURLStart),
			b.goGate(rehEvTGenURLStart),
			b.oldSuppressed(gUS),
			b.forcedClone(gUS),
			b.edit(gUS),
			b.rollbackStart(),
			b.rolledBackRefusal(),
			b.enableOld(),
			b.nodeHook(),
			b.nodeRestart(),
			b.restoredSettings(),
			b.disableAgain(),
			b.nodeStopAgain(),
			b.forwardAgain(rehEvTGenURLStartAgain),
			b.cleanup(),
		}},
		{name: "url", branch: "keep-stopped", steps: []rehEvTStep{
			b.oldHook(),
			b.coldHook(),
			b.legacyGoHook(),
			b.nodeStart(),
			b.legacySettings(),
			b.doctor(1, uk, rehEvTURLDiagnoses()),
			b.refusal(uk, rehEvTURLDiagnoses()),
			b.disableOld(),
			b.urlRemedy(),
			b.urlRemedy(),
			b.urlRemedy(),
			b.processRemedy(),
			b.nodeStop(),
			b.urlOnlyEligible(uk),
			b.forwardKeep(),
			b.goHook(rehEvTStopped),
			b.oldSuppressed(rehEvTStopped),
			b.forcedClone(rehEvTStopped),
			b.edit(rehEvTStopped),
			b.rollbackKeep(),
			b.rolledBackRefusal(),
			b.enableOld(),
			b.nodeHook(),
			b.nodeRestart(),
			b.restoredSettings(),
			b.disableAgain(),
			b.nodeStopAgain(),
			b.forwardAgain(rehEvTGenURLKeepAgain),
			b.cleanup(),
		}},
		{name: "both", branch: "start", steps: []rehEvTStep{
			b.oldHook(),
			b.coldHook(),
			b.legacyGoHook(),
			b.nodeStart(),
			b.legacySettings(),
			b.doctor(1, bs, rehEvTBothDiagnoses()),
			b.refusal(bs, rehEvTBothDiagnoses()),
			b.disableOld(),
			b.hostsRemedy(),
			b.urlRemedy(),
			b.urlRemedy(),
			b.nodeStop(),
			b.forwardStart(rehEvTGenBothStart),
			b.goHook(gBS),
			b.goSettings(rehEvTGenBothStart),
			b.goGate(rehEvTGenBothStart),
			b.oldSuppressed(gBS),
			b.forcedClone(gBS),
			b.edit(gBS),
			b.rollbackStart(),
			b.rolledBackRefusal(),
			b.enableOld(),
			b.nodeHook(),
			b.nodeRestart(),
			b.restoredSettings(),
			b.disableAgain(),
			b.nodeStopAgain(),
			b.forwardAgain(rehEvTGenBothStartAgain),
			b.cleanup(),
		}},
		{name: "both", branch: "keep-stopped", steps: []rehEvTStep{
			b.oldHook(),
			b.coldHook(),
			b.legacyGoHook(),
			b.nodeStart(),
			b.legacySettings(),
			b.doctor(1, bk, rehEvTBothDiagnoses()),
			b.refusal(bk, rehEvTBothDiagnoses()),
			b.disableOld(),
			b.hostsRemedy(),
			b.urlRemedy(),
			b.urlRemedy(),
			b.nodeStop(),
			b.forwardKeep(),
			b.goHook(rehEvTStopped),
			b.oldSuppressed(rehEvTStopped),
			b.forcedClone(rehEvTStopped),
			b.edit(rehEvTStopped),
			b.rollbackKeep(),
			b.rolledBackRefusal(),
			b.enableOld(),
			b.nodeHook(),
			b.nodeRestart(),
			b.restoredSettings(),
			b.disableAgain(),
			b.nodeStopAgain(),
			b.forwardAgain(rehEvTGenBothKeepAgain),
			b.cleanup(),
		}},
		{name: "neither", branch: "start", steps: []rehEvTStep{
			b.oldHook(),
			b.coldHook(),
			b.legacyGoHook(),
			b.nodeStart(),
			b.legacySettings(),
			b.doctor(1, ns, nil),
			b.refusal(ns, nil),
			b.disableOld(),
			b.nodeListenerOnly(ns),
			b.nodeStop(),
			b.wrongEndState(ns),
			b.foreignGeneration(ns),
			b.forwardStart(rehEvTGenNeitherStart, b.breadcrumbKept()),
			b.installGo(rehEvTGenNeitherStart),
			b.goHook(gNS),
			b.goSettings(rehEvTGenNeitherStart),
			b.goGate(rehEvTGenNeitherStart),
			b.oldSuppressed(gNS),
			b.forcedClone(gNS),
			b.edit(gNS),
			b.rollbackStart(),
			b.rolledBackCold(),
			b.enableOld(),
			b.nodeHook(),
			b.nodeRestart(),
			b.restoredSettings(),
			b.disableAgain(),
			b.nodeStopAgain(),
			b.forwardAgain(rehEvTGenNeitherStartAgain),
			b.cleanup(),
		}},
		{name: "neither", branch: "keep-stopped", steps: []rehEvTStep{
			b.oldHook(),
			b.coldHook(),
			b.legacyGoHook(),
			b.nodeStart(),
			b.legacySettings(),
			b.doctor(1, nk, nil),
			b.refusal(nk, nil),
			b.disableOld(),
			b.nodeStop(),
			b.oldNotDisabled(nk),
			b.oldNotDisabled(nk),
			b.oldNotDisabled(nk),
			b.oldNotDisabled(nk),
			b.oldNotDisabled(nk),
			b.oldNotDisabled(nk),
			b.forwardKeep(),
			b.goHook(rehEvTStopped),
			b.oldSuppressed(rehEvTStopped),
			b.forcedClone(rehEvTStopped),
			b.edit(rehEvTStopped),
			b.rollbackKeep(),
			b.rolledBackRefusal(),
			b.enableOld(),
			b.nodeHook(),
			b.nodeRestart(),
			b.restoredSettings(),
			b.disableAgain(),
			b.nodeStopAgain(),
			b.forwardAgain(rehEvTGenNeitherKeepAgain),
			b.cleanup(),
		}},
	}
	p.runner = rehEvTRunner{
		Schema:       1,
		Revision:     rehEvTRevision,
		SourceCommit: rehEvTSourceCommit,
		SourceTree:   rehEvTSourceTree,
		PluginTree:   rehEvTPluginTree,
		Runner:       "ubuntu-26.04",
		RunID:        12345678901,
		Attempt:      2,
		MeasuredAt:   "2026-11-30T01:02:03Z",
		Go:           "go1.27.1",
		Node:         "v24.11.1",
		Ajv:          "8.20.0",
	}
	p.containment = rehEvTContainment{
		Schema:             1,
		Unit:               "mg-rehearsal-12345678901-2.service",
		RunnerUID:          1001,
		PrivateNetwork:     true,
		DetachedMemberSeen: true,
	}
	p.goTest = rehEvTGoTestRows()
	return p
}

// rehEvTGoTestRows is the projection of a passing rehearsal: the parent, the four case parents and their eight
// leaves each run and pass once, children inside their parents, then one package pass without a test name.
func rehEvTGoTestRows() []rehEvTGoTestRow {
	row := func(action, test string) rehEvTGoTestRow {
		return rehEvTGoTestRow{Action: action, Package: rehEvTPackage, Test: new(test)}
	}
	return []rehEvTGoTestRow{
		row("run", "TestMigrationRehearsal"),
		row("run", "TestMigrationRehearsal/success:_hosts_only"),
		row("run", "TestMigrationRehearsal/success:_hosts_only/start"),
		row("pass", "TestMigrationRehearsal/success:_hosts_only/start"),
		row("run", "TestMigrationRehearsal/success:_hosts_only/keep-stopped"),
		row("pass", "TestMigrationRehearsal/success:_hosts_only/keep-stopped"),
		row("pass", "TestMigrationRehearsal/success:_hosts_only"),
		row("run", "TestMigrationRehearsal/success:_legacy_URL_only"),
		row("run", "TestMigrationRehearsal/success:_legacy_URL_only/start"),
		row("pass", "TestMigrationRehearsal/success:_legacy_URL_only/start"),
		row("run", "TestMigrationRehearsal/success:_legacy_URL_only/keep-stopped"),
		row("pass", "TestMigrationRehearsal/success:_legacy_URL_only/keep-stopped"),
		row("pass", "TestMigrationRehearsal/success:_legacy_URL_only"),
		row("run", "TestMigrationRehearsal/success:_both_findings"),
		row("run", "TestMigrationRehearsal/success:_both_findings/start"),
		row("pass", "TestMigrationRehearsal/success:_both_findings/start"),
		row("run", "TestMigrationRehearsal/success:_both_findings/keep-stopped"),
		row("pass", "TestMigrationRehearsal/success:_both_findings/keep-stopped"),
		row("pass", "TestMigrationRehearsal/success:_both_findings"),
		row("run", "TestMigrationRehearsal/success:_neither_finding"),
		row("run", "TestMigrationRehearsal/success:_neither_finding/start"),
		row("pass", "TestMigrationRehearsal/success:_neither_finding/start"),
		row("run", "TestMigrationRehearsal/success:_neither_finding/keep-stopped"),
		row("pass", "TestMigrationRehearsal/success:_neither_finding/keep-stopped"),
		row("pass", "TestMigrationRehearsal/success:_neither_finding"),
		row("pass", "TestMigrationRehearsal"),
		{Action: "pass", Package: rehEvTPackage},
	}
}

// assemble numbers every cycle's steps from 1 in order and joins the file and hook rows to their step.
func (p *rehEvTPlan) assemble() *rehEvTRows {
	r := &rehEvTRows{runner: p.runner, containment: p.containment, goTest: p.goTest}
	for _, c := range p.cycles {
		for i, s := range c.steps {
			seq := uint64(i + 1)
			row := s.row
			row.Case, row.Branch, row.Seq = c.name, c.branch, seq
			r.cases = append(r.cases, row)
			for _, f := range s.files {
				f.Case, f.Branch, f.Seq = c.name, c.branch, seq
				r.files = append(r.files, f)
			}
			for _, h := range s.hooks {
				h.Case, h.Branch, h.Seq = c.name, c.branch, seq
				r.hooks = append(r.hooks, h)
			}
		}
	}
	return r
}

// render writes each candidate as compact JSON objects, one per line, each line ending in a line feed.
func (r *rehEvTRows) render(t *testing.T) map[string][]byte {
	t.Helper()
	return map[string][]byte{
		"runner.json":      rehEvTLine(t, &r.runner),
		"cases.jsonl":      rehEvTLines(t, r.cases),
		"files.jsonl":      rehEvTLines(t, r.files),
		"hooks.jsonl":      rehEvTLines(t, r.hooks),
		"containment.json": rehEvTLine(t, &r.containment),
		"go-test.jsonl":    rehEvTLines(t, r.goTest),
	}
}

func rehEvTLine(t *testing.T, v any) []byte {
	t.Helper()
	out, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("render the specimen: %v", err)
	}
	return append(out, '\n')
}

func rehEvTLines[T any](t *testing.T, rows []T) []byte {
	t.Helper()
	var out []byte
	for i := range rows {
		out = append(out, rehEvTLine(t, &rows[i])...)
	}
	return out
}

// rehEvTSpecimen renders the publicly valid specimen.
func rehEvTSpecimen(t *testing.T) map[string][]byte {
	t.Helper()
	return rehEvTBasePlan(t).assemble().render(t)
}

// cycle returns the one cycle of the plan with the given case and branch.
func (p *rehEvTPlan) cycle(t *testing.T, name, branch string) *rehEvTCycle {
	t.Helper()
	var found *rehEvTCycle
	for i := range p.cycles {
		if p.cycles[i].name == name && p.cycles[i].branch == branch {
			if found != nil {
				t.Fatalf("more than one %s/%s cycle", name, branch)
			}
			found = &p.cycles[i]
		}
	}
	if found == nil {
		t.Fatalf("no %s/%s cycle", name, branch)
	}
	return found
}

// index returns the position of the one step with the given name, failing when there is none or more than one.
func (c *rehEvTCycle) index(t *testing.T, step string) int {
	t.Helper()
	at := c.indexes(step)
	if len(at) != 1 {
		t.Fatalf("%s/%s has %d %s steps, want exactly one", c.name, c.branch, len(at), step)
	}
	return at[0]
}

func (c *rehEvTCycle) indexes(step string) []int {
	var at []int
	for i, s := range c.steps {
		if s.row.Step == step {
			at = append(at, i)
		}
	}
	return at
}

// step returns the one step with the given name.
func (c *rehEvTCycle) step(t *testing.T, step string) *rehEvTStep {
	t.Helper()
	return &c.steps[c.index(t, step)]
}

// remove drops the step at i together with its joined rows.
func (c *rehEvTCycle) remove(i int) rehEvTStep {
	s := c.steps[i]
	c.steps = append(c.steps[:i:i], c.steps[i+1:]...)
	return s
}

// insert places s at position i, before the step that was there.
func (c *rehEvTCycle) insert(i int, s rehEvTStep) {
	c.steps = append(c.steps[:i:i], append([]rehEvTStep{s}, c.steps[i:]...)...)
}

// caseRow returns the one assembled case row of the named step.
func (r *rehEvTRows) caseRow(t *testing.T, name, branch, step string) *rehEvTCaseRow {
	t.Helper()
	var found *rehEvTCaseRow
	for i := range r.cases {
		c := &r.cases[i]
		if c.Case == name && c.Branch == branch && c.Step == step {
			if found != nil {
				t.Fatalf("more than one %s step in %s/%s", step, name, branch)
			}
			found = c
		}
	}
	if found == nil {
		t.Fatalf("no %s step in %s/%s", step, name, branch)
	}
	return found
}

// fileIndex returns the position of the one file row with the given role joined to the named step.
func (r *rehEvTRows) fileIndex(t *testing.T, name, branch, step, role string) int {
	t.Helper()
	seq := r.caseRow(t, name, branch, step).Seq
	found := -1
	for i, f := range r.files {
		if f.Case == name && f.Branch == branch && f.Seq == seq && f.Role == role {
			if found >= 0 {
				t.Fatalf("more than one %s file row at %s/%s %s", role, name, branch, step)
			}
			found = i
		}
	}
	if found < 0 {
		t.Fatalf("no %s file row at %s/%s %s", role, name, branch, step)
	}
	return found
}

func (r *rehEvTRows) fileRow(t *testing.T, name, branch, step, role string) *rehEvTFileRow {
	t.Helper()
	return &r.files[r.fileIndex(t, name, branch, step, role)]
}

// hookIndex returns the position of the one hook row of the given event and trigger (empty for null) joined to the
// named step.
func (r *rehEvTRows) hookIndex(t *testing.T, name, branch, step, event, trigger string) int {
	t.Helper()
	seq := r.caseRow(t, name, branch, step).Seq
	found := -1
	for i, h := range r.hooks {
		got := ""
		if h.Trigger != nil {
			got = *h.Trigger
		}
		if h.Case == name && h.Branch == branch && h.Seq == seq && h.Event == event && got == trigger {
			if found >= 0 {
				t.Fatalf("more than one %s/%s hook row at %s/%s %s", event, trigger, name, branch, step)
			}
			found = i
		}
	}
	if found < 0 {
		t.Fatalf("no %s/%s hook row at %s/%s %s", event, trigger, name, branch, step)
	}
	return found
}

func (r *rehEvTRows) hookRow(t *testing.T, name, branch, step, event, trigger string) *rehEvTHookRow {
	t.Helper()
	return &r.hooks[r.hookIndex(t, name, branch, step, event, trigger)]
}

// goTestIndex returns the position of the one go-test row with the given action and test name (empty for null).
func (r *rehEvTRows) goTestIndex(t *testing.T, action, test string) int {
	t.Helper()
	found := -1
	for i, g := range r.goTest {
		got := ""
		if g.Test != nil {
			got = *g.Test
		}
		if g.Action == action && got == test && (g.Test != nil) == (test != "") {
			if found >= 0 {
				t.Fatalf("more than one %s row for %q", action, test)
			}
			found = i
		}
	}
	if found < 0 {
		t.Fatalf("no %s row for %q", action, test)
	}
	return found
}

// rehEvTEdit changes the one line of the named candidate that contains every needle, replacing the one occurrence
// of old in it. It fails when the line or the occurrence is not unique, so a row never edits more than it says.
func rehEvTEdit(t *testing.T, files map[string][]byte, name string, needles []string, old, replacement string) {
	t.Helper()
	rehEvTEditLine(t, files, name, needles, func(line string) string {
		if n := strings.Count(line, old); n != 1 {
			t.Fatalf("%s: %q occurs %d times in the selected line, want exactly once", name, old, n)
		}
		return strings.Replace(line, old, replacement, 1)
	})
}

// rehEvTEditLine replaces the one line (without its line feed) of the named candidate that contains every needle.
func rehEvTEditLine(t *testing.T, files map[string][]byte, name string, needles []string, edit func(string) string) {
	t.Helper()
	lines := strings.SplitAfter(string(files[name]), "\n")
	found := -1
	for i, line := range lines {
		all := true
		for _, needle := range needles {
			if !strings.Contains(line, needle) {
				all = false
				break
			}
		}
		if all && line != "" {
			if found >= 0 {
				t.Fatalf("%s: more than one line contains %q", name, needles)
			}
			found = i
		}
	}
	if found < 0 {
		t.Fatalf("%s: no line contains %q", name, needles)
	}
	body, lf := strings.CutSuffix(lines[found], "\n")
	lines[found] = edit(body)
	if lf {
		lines[found] += "\n"
	}
	files[name] = []byte(strings.Join(lines, ""))
}

// rehEvTLauncherLine selects the specimen's one symlink row.
var rehEvTLauncherLine = []string{`"case":"hosts"`, `"branch":"start"`, `"role":"launcher"`}

// rehEvTSized grows the specimen's symlink row so that its line in files.jsonl holds exactly size bytes before its
// line feed. Both links of the row (before and after are the same link) gain leading "d/" components, so the row
// stays a clean relative link reported unchanged; an odd difference is first absorbed by giving the row index 10
// (one byte longer than 0, and still the only launcher row of its step).
func rehEvTSized(t *testing.T, files map[string][]byte, size int) {
	t.Helper()
	rehEvTEditLine(t, files, "files.jsonl", rehEvTLauncherLine, func(line string) string {
		diff := size - len(line)
		if diff%2 != 0 {
			if strings.Count(line, `"index":0,`) != 1 {
				t.Fatal("files.jsonl: the symlink row does not have index 0")
			}
			line = strings.Replace(line, `"index":0,`, `"index":10,`, 1)
			diff--
		}
		grow := diff / 2
		if grow < 3 {
			t.Fatalf("files.jsonl: the symlink row is too long already (%d bytes) to reach %d", len(line), size)
		}
		pad := strings.Repeat("d/", grow/2)
		if grow%2 != 0 {
			pad = "dd/" + strings.Repeat("d/", (grow-3)/2)
		}
		old := `"link":"bin/model-gateway.js"`
		if n := strings.Count(line, old); n != 2 {
			t.Fatalf("files.jsonl: the symlink row has %d links, want 2", n)
		}
		line = strings.ReplaceAll(line, old, `"link":"`+pad+`bin/model-gateway.js"`)
		if len(line) != size {
			t.Fatalf("files.jsonl: the symlink row is %d bytes, want %d", len(line), size)
		}
		return line
	})
}
