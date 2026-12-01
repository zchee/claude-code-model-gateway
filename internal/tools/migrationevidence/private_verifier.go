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

import "io"

// Private verification error classes emitted as "migration-evidence: <class>\n" to stderr.
const (
	privateClassInvalidArguments    = "invalid arguments"
	privateClassInvalidSource       = "invalid observation source"
	privateClassInvalidCandidates   = "invalid candidate set"
	privateClassRunnerMismatch      = "runner metadata mismatch"
	privateClassCommandMismatch     = "command observation mismatch"
	privateClassFileMismatch        = "file observation mismatch"
	privateClassHookMismatch        = "hook observation mismatch"
	privateClassLifecycleMismatch   = "lifecycle observation mismatch"
	privateClassContainmentMismatch = "containment or test observation mismatch"
	privateClassStatusPublication   = "status publication failed"
)

// Status marker settings and minimum projection row count.
const (
	privateMinFilterRows  = 27
	privateStatusPerm     = 0o600
	privateExpectedStatus = "verified\n"
)

// privateKey identifies one observed rehearsal step cell across streams.
type privateKey struct {
	Case   string `json:"case"`
	Branch string `json:"branch"`
	Seq    uint64 `json:"seq"`
	Slot   string `json:"slot"`
}

// privateSpan orders an observer interval with Begin < End.
type privateSpan struct {
	Begin uint64 `json:"begin"`
	End   uint64 `json:"end"`
}

// privateNodeID identifies a filesystem object by device and positive inode.
type privateNodeID struct {
	Dev uint64 `json:"dev"`
	Ino uint64 `json:"ino"`
}

// privateStat captures observed metadata for a directory entry or link target.
type privateStat struct {
	ID       privateNodeID `json:"id"`
	Mode     uint64        `json:"mode"`
	UID      uint64        `json:"uid"`
	Nlink    uint64        `json:"nlink"`
	MtimeSec int64         `json:"mtimeSec"`
	MtimeNS  uint64        `json:"mtimeNS"`
	CtimeSec int64         `json:"ctimeSec"`
	CtimeNS  uint64        `json:"ctimeNS"`
}

// privateProc records kernel-observed process identity without relying on wall-clock birth dates.
type privateProc struct {
	PID        uint64  `json:"pid"`
	Birth      uint64  `json:"birth"`
	Exec       string  `json:"exec"`
	Generation *string `json:"generation"`
}

// privateWait holds either an exit code or a terminating signal, never both and never neither.
type privateWait struct {
	Exit   *uint64 `json:"exit"`
	Signal *uint64 `json:"signal"`
}

// privateInvocation captures an admitted child execution and its measured outputs.
type privateInvocation struct {
	Proc   privateProc      `json:"proc"`
	Entry  string           `json:"entry"`
	Args   string           `json:"args"`
	Env    privateObjectRef `json:"env"`
	Stdin  privateObjectRef `json:"stdin"`
	Wait   privateWait      `json:"wait"`
	Stdout privateObjectRef `json:"stdout"`
	Stderr privateObjectRef `json:"stderr"`
}

// privateSlotRecord models one row of slots.jsonl.
type privateSlotRecord struct {
	Case    string        `json:"case"`
	Branch  string        `json:"branch"`
	Slot    string        `json:"slot"`
	Purpose string        `json:"purpose"`
	Root    privateNodeID `json:"root"`
	Ports   []uint64      `json:"ports"`
	Epoch   uint64        `json:"epoch"`
	Begin   uint64        `json:"begin"`
	End     uint64        `json:"end"`
}

// privateOperationRecord models one row of operations.jsonl.
type privateOperationRecord struct {
	Key           privateKey         `json:"key"`
	Step          string             `json:"step"`
	Ordinal       uint64             `json:"ordinal"`
	Operation     string             `json:"operation"`
	Cwd           string             `json:"cwd"`
	Span          privateSpan        `json:"span"`
	Invocation    *privateInvocation `json:"invocation"`
	FixtureResult *uint64            `json:"fixtureResult"`
}

// privateImageRef mirrors the candidate image summary embedded in images.jsonl.
type privateImageRef struct {
	Kind   string  `json:"kind"`
	Mode   uint64  `json:"mode"`
	SHA256 *string `json:"sha256"`
	Link   *string `json:"link"`
}

// privateImageRecord models one row of images.jsonl.
type privateImageRecord struct {
	Key     privateKey        `json:"key"`
	Phase   string            `json:"phase"`
	Role    string            `json:"role"`
	Index   uint64            `json:"index"`
	Image   privateImageRef   `json:"image"`
	Entry   *privateStat      `json:"entry"`
	Target  *privateStat      `json:"target"`
	RawLink *string           `json:"rawLink"`
	Content *privateObjectRef `json:"content"`
}

// privateHookRecord models one row of hooks.jsonl.
type privateHookRecord struct {
	Key        privateKey         `json:"key"`
	Ordinal    uint64             `json:"ordinal"`
	Plugin     string             `json:"plugin"`
	Event      string             `json:"event"`
	Matcher    *string            `json:"matcher"`
	Trigger    *string            `json:"trigger"`
	Disabled   bool               `json:"disabled"`
	Dispatched bool               `json:"dispatched"`
	Form       string             `json:"form"`
	Span       privateSpan        `json:"span"`
	Invocation *privateInvocation `json:"invocation"`
}

// privateEffectRecord models one row of effects.jsonl.
type privateEffectRecord struct {
	Key     privateKey        `json:"key"`
	Ordinal uint64            `json:"ordinal"`
	At      uint64            `json:"at"`
	Kind    string            `json:"kind"`
	Target  uint64            `json:"target"`
	Subject *privateProc      `json:"subject"`
	Object  *privateNodeID    `json:"object"`
	Data    *privateObjectRef `json:"data"`
}

// privateHealthRecord models observer-sampled health state inside states.jsonl.
type privateHealthRecord struct {
	Sample     uint64           `json:"sample"`
	Owner      privateProc      `json:"owner"`
	Port       uint64           `json:"port"`
	Generation string           `json:"generation"`
	Body       privateObjectRef `json:"body"`
}

// privateJournalRecord models an observed durable journal state inside states.jsonl.
type privateJournalRecord struct {
	Root         privateNodeID    `json:"root"`
	Entry        string           `json:"entry"`
	Manifest     privateObjectRef `json:"manifest"`
	Events       privateObjectRef `json:"events"`
	EventCount   uint64           `json:"eventCount"`
	EndState     string           `json:"endState"`
	Pending      *string          `json:"pending"`
	Committed    bool             `json:"committed"`
	RolledBack   bool             `json:"rolledBack"`
	ClaimFree    bool             `json:"claimFree"`
	OwnerPresent bool             `json:"ownerPresent"`
}

// privateStateRecord models one row of states.jsonl.
type privateStateRecord struct {
	Key              privateKey            `json:"key"`
	Phase            string                `json:"phase"`
	Listener         string                `json:"listener"`
	Live             []privateProc         `json:"live"`
	Owner            *privateProc          `json:"owner"`
	Primary          *privateProc          `json:"primary"`
	ListenerOwner    *privateProc          `json:"listenerOwner"`
	Health           *privateHealthRecord  `json:"health"`
	Marker           bool                  `json:"marker"`
	Journal          *privateJournalRecord `json:"journal"`
	UpstreamRequests uint64                `json:"upstreamRequests"`
}

// privateContainmentRecord models containment.json produced by the protected host authority.
type privateContainmentRecord struct {
	Schema            uint64        `json:"schema"`
	Unit              string        `json:"unit"`
	UID               uint64        `json:"uid"`
	Cgroup            privateNodeID `json:"cgroup"`
	Netns             privateNodeID `json:"netns"`
	Initial           uint64        `json:"initial"`
	PreReturn         uint64        `json:"preReturn"`
	Interfaces        []string      `json:"interfaces"`
	InitialFixture    []privateProc `json:"initialFixture"`
	Detached          privateProc   `json:"detached"`
	DetachedAt        uint64        `json:"detachedAt"`
	DetachedCgroup    privateNodeID `json:"detachedCgroup"`
	FinalFixture      []privateProc `json:"finalFixture"`
	FinalPorts        []uint64      `json:"finalPorts"`
	UnexpectedSignals uint64        `json:"unexpectedSignals"`
	OutsideChanges    uint64        `json:"outsideChanges"`
	Loss              uint64        `json:"loss"`
	EgressDenied      bool          `json:"egressDenied"`
}

// privateProjectionRecord models projection.json comparing filtered go-test output under custody.
type privateProjectionRecord struct {
	Schema   uint64      `json:"schema"`
	Test     privateProc `json:"test"`
	Span     privateSpan `json:"span"`
	Source   string      `json:"source"`
	Filtered string      `json:"filtered"`
	Rows     uint64      `json:"rows"`
	Loss     uint64      `json:"loss"`
}

// privateOracle supplies independent bootstrap, toolchain, pin, containment, and projection expectations
// acquired out of band before verification; candidate outputs never supply these values.
type privateOracle struct {
	ExpectedServiceUID   uint32
	ExpectedRunner       string
	ExpectedOS           string
	ExpectedGo           string
	ExpectedNode         string
	ExpectedAjv          string
	ExpectedSourceCommit string
	ExpectedSourceTree   string
	ExpectedPluginTree   string
	ExpectedPackage      string
	ExpectedUnit         string
	ExpectedFilterDigest string
	MinProjectionRows    uint64
}

// parsePrivateSlotRecord validates and decodes one slots.jsonl line without retaining aliases to raw.
func parsePrivateSlotRecord(raw []byte) (privateSlotRecord, error) {
	panic("not implemented")
}

// parsePrivateOperationRecord validates and decodes one operations.jsonl line without retaining aliases to raw.
func parsePrivateOperationRecord(raw []byte) (privateOperationRecord, error) {
	panic("not implemented")
}

// parsePrivateImageRecord validates and decodes one images.jsonl line without retaining aliases to raw.
func parsePrivateImageRecord(raw []byte) (privateImageRecord, error) {
	panic("not implemented")
}

// parsePrivateHookRecord validates and decodes one hooks.jsonl line without retaining aliases to raw.
func parsePrivateHookRecord(raw []byte) (privateHookRecord, error) {
	panic("not implemented")
}

// parsePrivateEffectRecord validates and decodes one effects.jsonl line without retaining aliases to raw.
func parsePrivateEffectRecord(raw []byte) (privateEffectRecord, error) {
	panic("not implemented")
}

// parsePrivateStateRecord validates and decodes one states.jsonl line without retaining aliases to raw.
func parsePrivateStateRecord(raw []byte) (privateStateRecord, error) {
	panic("not implemented")
}

// parsePrivateContainmentRecord validates and decodes containment.json without retaining aliases to raw.
func parsePrivateContainmentRecord(raw []byte) (privateContainmentRecord, error) {
	panic("not implemented")
}

// parsePrivateProjectionRecord validates and decodes projection.json without retaining aliases to raw.
func parsePrivateProjectionRecord(raw []byte) (privateProjectionRecord, error) {
	panic("not implemented")
}

// verifyFullPrivate validates one closed candidate set against the preopened observation source and independent
// oracle, writing exclusive 0600 "verified\n" status only after all checks pass. It writes at most one
// "migration-evidence: <class>\n" line to stderr and never writes to stdout or modifies outside trees.
func verifyFullPrivate(args []string, source observationSource, oracle privateOracle, stdout, stderr io.Writer) int {
	panic("not implemented")
}
