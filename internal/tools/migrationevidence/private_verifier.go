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
	"bytes"
	"crypto/sha256"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
)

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

// candidateReadBounds bounds the read of each candidate file and names the read that takes its bytes. A zero byte or
// row bound is no bound: the public reader and the observer pass none.
type candidateReadBounds struct {
	// fileBytes is the most bytes one candidate file may hold.
	fileBytes int64
	// fileRows is the most lines one candidate file may hold.
	fileRows int
	// read takes the next bytes of an opened candidate, as read(2) does.
	read func(fd int, p []byte) (int, error)
	// nameID returns the device and inode the name currently has below the directory, without following a link.
	nameID func(dirfd int, name string) (dev, ino uint64, err error)
}

// privateVerifyIO is what one verification uses for its file input and its status publication: the bounds and the
// read of the candidate files, and the descriptor operations that publish the status.
type privateVerifyIO struct {
	candidates candidateReadBounds
	status     privateStatusOps
}

// defaultPrivateVerifyIO returns the production bounds and the system calls themselves.
func defaultPrivateVerifyIO() privateVerifyIO {
	return privateVerifyIO{candidates: defaultCandidateReadBounds(), status: defaultPrivateStatusOps()}
}

// Private observation file names and collection ceilings.
const (
	privateSlotsName       = "slots.jsonl"
	privateOperationsName  = "operations.jsonl"
	privateImagesName      = "images.jsonl"
	privateHooksName       = "hooks.jsonl"
	privateEffectsName     = "effects.jsonl"
	privateStatesName      = "states.jsonl"
	privateContainmentName = "containment.json"
	privateProjectionName  = "projection.json"
	privateObjectsDir      = "objects"

	privateMaxStreamRows  = 8192
	privateMaxMetaBytes   = 32 << 20
	privateMaxObjects     = 4096
	privateMaxObjectBytes = 1 << 20
	privateMaxTotalBlobs  = 512 << 20
	privateMaxTextBytes   = 1024
)

var (
	privateSlotPurposes = []string{"main", "deferred-legacy-probe", "forced-old", "control"}
	privatePhases       = []string{"before", "after"}
	privateEndStates    = []string{"started", "keep-stopped"}
	privateEffectKinds  = []string{
		"admit", "exec", "reap", "write", "rename", "remove", "signal", "bind",
		"unbind", "request", "health", "sync", "claim", "spawn", "owner", "primary",
		"reset", "barrier",
	}
	privateStreamFiles = []string{
		privateOriginalName,
		privateSlotsName,
		privateOperationsName,
		privateImagesName,
		privateHooksName,
		privateEffectsName,
		privateStatesName,
		privateContainmentName,
		privateProjectionName,
		privateObjectsDir,
	}
)

type privateObservation struct {
	original    privateOriginal
	slots       []privateSlotRecord
	operations  []privateOperationRecord
	images      []privateImageRecord
	hooks       []privateHookRecord
	effects     []privateEffectRecord
	states      []privateStateRecord
	containment privateContainmentRecord
	projection  privateProjectionRecord
	blobs       map[string][]byte
}

// parsePrivateSlotRecord validates and decodes one slots.jsonl line without retaining aliases to raw.
func parsePrivateSlotRecord(raw []byte) (privateSlotRecord, error) {
	body, err := privateFrameLine(raw)
	if err != nil {
		return privateSlotRecord{}, err
	}
	m, err := privateMembers(body, "case", "branch", "slot", "purpose", "root", "ports", "epoch", "begin", "end")
	if err != nil {
		return privateSlotRecord{}, err
	}
	var r privateSlotRecord
	if r.Case, err = privateEnum(m["case"], caseNames); err != nil {
		return privateSlotRecord{}, fmt.Errorf("case: %w", err)
	}
	if r.Branch, err = privateEnum(m["branch"], branchNames); err != nil {
		return privateSlotRecord{}, fmt.Errorf("branch: %w", err)
	}
	if r.Slot, err = privateBoundedText(m["slot"]); err != nil {
		return privateSlotRecord{}, fmt.Errorf("slot: %w", err)
	}
	if r.Purpose, err = privateEnum(m["purpose"], privateSlotPurposes); err != nil {
		return privateSlotRecord{}, fmt.Errorf("purpose: %w", err)
	}
	if r.Root, err = parsePrivateNodeID(m["root"]); err != nil {
		return privateSlotRecord{}, fmt.Errorf("root: %w", err)
	}
	if r.Ports, err = parsePrivatePorts(m["ports"], true); err != nil {
		return privateSlotRecord{}, fmt.Errorf("ports: %w", err)
	}
	if len(r.Ports) != 4 {
		return privateSlotRecord{}, errors.New("ports: expected 4 slot ports")
	}
	if r.Epoch, err = privatePositiveUint(m["epoch"]); err != nil {
		return privateSlotRecord{}, fmt.Errorf("epoch: %w", err)
	}
	if r.Begin, err = privateUint(m["begin"], 64); err != nil {
		return privateSlotRecord{}, fmt.Errorf("begin: %w", err)
	}
	if r.End, err = privateUint(m["end"], 64); err != nil {
		return privateSlotRecord{}, fmt.Errorf("end: %w", err)
	}
	if r.Begin >= r.End {
		return privateSlotRecord{}, errors.New("span: begin must precede end")
	}
	return r, nil
}

// parsePrivateOperationRecord validates and decodes one operations.jsonl line without retaining aliases to raw.
func parsePrivateOperationRecord(raw []byte) (privateOperationRecord, error) {
	body, err := privateFrameLine(raw)
	if err != nil {
		return privateOperationRecord{}, err
	}
	m, err := privateMembers(body, "key", "step", "ordinal", "operation", "cwd", "span", "invocation", "fixtureResult")
	if err != nil {
		return privateOperationRecord{}, err
	}
	var r privateOperationRecord
	if r.Key, err = parsePrivateKey(m["key"]); err != nil {
		return privateOperationRecord{}, fmt.Errorf("key: %w", err)
	}
	if r.Step, err = privateBoundedText(m["step"]); err != nil {
		return privateOperationRecord{}, fmt.Errorf("step: %w", err)
	}
	if r.Ordinal, err = privateUint(m["ordinal"], 64); err != nil {
		return privateOperationRecord{}, fmt.Errorf("ordinal: %w", err)
	}
	if r.Operation, err = privateBoundedText(m["operation"]); err != nil {
		return privateOperationRecord{}, fmt.Errorf("operation: %w", err)
	}
	if r.Cwd, err = privateBoundedText(m["cwd"]); err != nil {
		return privateOperationRecord{}, fmt.Errorf("cwd: %w", err)
	}
	if r.Span, err = parsePrivateSpan(m["span"]); err != nil {
		return privateOperationRecord{}, fmt.Errorf("span: %w", err)
	}
	if r.Invocation, err = parsePrivateInvocation(m["invocation"], true); err != nil {
		return privateOperationRecord{}, fmt.Errorf("invocation: %w", err)
	}
	if r.FixtureResult, err = parsePrivateOptUint64(m["fixtureResult"]); err != nil {
		return privateOperationRecord{}, fmt.Errorf("fixtureResult: %w", err)
	}
	if r.Invocation != nil && r.FixtureResult != nil {
		return privateOperationRecord{}, errors.New("invocation and fixtureResult are mutually exclusive")
	}
	return r, nil
}

// parsePrivateImageRecord validates and decodes one images.jsonl line without retaining aliases to raw.
func parsePrivateImageRecord(raw []byte) (privateImageRecord, error) {
	body, err := privateFrameLine(raw)
	if err != nil {
		return privateImageRecord{}, err
	}
	m, err := privateMembers(body, "key", "phase", "role", "index", "image", "entry", "target", "rawLink", "content")
	if err != nil {
		return privateImageRecord{}, err
	}
	var r privateImageRecord
	if r.Key, err = parsePrivateKey(m["key"]); err != nil {
		return privateImageRecord{}, fmt.Errorf("key: %w", err)
	}
	if r.Phase, err = privateEnum(m["phase"], privatePhases); err != nil {
		return privateImageRecord{}, fmt.Errorf("phase: %w", err)
	}
	if r.Role, err = privateBoundedText(m["role"]); err != nil {
		return privateImageRecord{}, fmt.Errorf("role: %w", err)
	}
	if r.Index, err = privateUint(m["index"], 64); err != nil {
		return privateImageRecord{}, fmt.Errorf("index: %w", err)
	}
	if r.Image, err = parsePrivateImageRef(m["image"]); err != nil {
		return privateImageRecord{}, fmt.Errorf("image: %w", err)
	}
	if r.Entry, err = parsePrivateStat(m["entry"], true); err != nil {
		return privateImageRecord{}, fmt.Errorf("entry: %w", err)
	}
	if r.Target, err = parsePrivateStat(m["target"], true); err != nil {
		return privateImageRecord{}, fmt.Errorf("target: %w", err)
	}
	if r.RawLink, err = parsePrivateOptText(m["rawLink"]); err != nil {
		return privateImageRecord{}, fmt.Errorf("rawLink: %w", err)
	}
	if r.Content, err = parsePrivateInlineObjectRef(m["content"], true); err != nil {
		return privateImageRecord{}, fmt.Errorf("content: %w", err)
	}
	if err := validatePrivateImageShape(r); err != nil {
		return privateImageRecord{}, err
	}
	return r, nil
}

// parsePrivateHookRecord validates and decodes one hooks.jsonl line without retaining aliases to raw.
func parsePrivateHookRecord(raw []byte) (privateHookRecord, error) {
	body, err := privateFrameLine(raw)
	if err != nil {
		return privateHookRecord{}, err
	}
	m, err := privateMembers(body, "key", "ordinal", "plugin", "event", "matcher", "trigger", "disabled", "dispatched", "form", "span", "invocation")
	if err != nil {
		return privateHookRecord{}, err
	}
	var r privateHookRecord
	if r.Key, err = parsePrivateKey(m["key"]); err != nil {
		return privateHookRecord{}, fmt.Errorf("key: %w", err)
	}
	if r.Ordinal, err = privateUint(m["ordinal"], 64); err != nil {
		return privateHookRecord{}, fmt.Errorf("ordinal: %w", err)
	}
	if r.Plugin, err = privateEnum(m["plugin"], hookPlugins); err != nil {
		return privateHookRecord{}, fmt.Errorf("plugin: %w", err)
	}
	if r.Event, err = privateEnum(m["event"], hookEvents); err != nil {
		return privateHookRecord{}, fmt.Errorf("event: %w", err)
	}
	if r.Matcher, err = parsePrivateOptText(m["matcher"]); err != nil {
		return privateHookRecord{}, fmt.Errorf("matcher: %w", err)
	}
	if r.Trigger, err = parsePrivateOptText(m["trigger"]); err != nil {
		return privateHookRecord{}, fmt.Errorf("trigger: %w", err)
	}
	if r.Trigger != nil && !slices.Contains(hookTriggers, *r.Trigger) {
		return privateHookRecord{}, errors.New("trigger: invalid enum value")
	}
	if r.Event == "UserPromptSubmit" && (r.Trigger != nil || r.Matcher != nil) {
		return privateHookRecord{}, errors.New("UserPromptSubmit takes null matcher and trigger")
	}
	if r.Disabled, err = parsePrivateBool(m["disabled"]); err != nil {
		return privateHookRecord{}, fmt.Errorf("disabled: %w", err)
	}
	if r.Dispatched, err = parsePrivateBool(m["dispatched"]); err != nil {
		return privateHookRecord{}, fmt.Errorf("dispatched: %w", err)
	}
	if r.Form, err = privateEnum(m["form"], hookForms); err != nil {
		return privateHookRecord{}, fmt.Errorf("form: %w", err)
	}
	if r.Span, err = parsePrivateSpan(m["span"]); err != nil {
		return privateHookRecord{}, fmt.Errorf("span: %w", err)
	}
	if r.Invocation, err = parsePrivateInvocation(m["invocation"], true); err != nil {
		return privateHookRecord{}, fmt.Errorf("invocation: %w", err)
	}
	if r.Dispatched != (r.Invocation != nil) {
		return privateHookRecord{}, errors.New("dispatched must match invocation presence")
	}
	return r, nil
}

// parsePrivateEffectRecord validates and decodes one effects.jsonl line without retaining aliases to raw.
func parsePrivateEffectRecord(raw []byte) (privateEffectRecord, error) {
	body, err := privateFrameLine(raw)
	if err != nil {
		return privateEffectRecord{}, err
	}
	m, err := privateMembers(body, "key", "ordinal", "at", "kind", "target", "subject", "object", "data")
	if err != nil {
		return privateEffectRecord{}, err
	}
	var r privateEffectRecord
	if r.Key, err = parsePrivateKey(m["key"]); err != nil {
		return privateEffectRecord{}, fmt.Errorf("key: %w", err)
	}
	if r.Ordinal, err = privateUint(m["ordinal"], 64); err != nil {
		return privateEffectRecord{}, fmt.Errorf("ordinal: %w", err)
	}
	if r.At, err = privateUint(m["at"], 64); err != nil {
		return privateEffectRecord{}, fmt.Errorf("at: %w", err)
	}
	if r.Kind, err = privateEnum(m["kind"], privateEffectKinds); err != nil {
		return privateEffectRecord{}, fmt.Errorf("kind: %w", err)
	}
	if r.Target, err = privateUint(m["target"], 64); err != nil {
		return privateEffectRecord{}, fmt.Errorf("target: %w", err)
	}
	if r.Subject, err = parsePrivateProc(m["subject"], true); err != nil {
		return privateEffectRecord{}, fmt.Errorf("subject: %w", err)
	}
	if r.Object, err = parsePrivateOptNodeID(m["object"]); err != nil {
		return privateEffectRecord{}, fmt.Errorf("object: %w", err)
	}
	if r.Data, err = parsePrivateInlineObjectRef(m["data"], true); err != nil {
		return privateEffectRecord{}, fmt.Errorf("data: %w", err)
	}
	return r, nil
}

// parsePrivateStateRecord validates and decodes one states.jsonl line without retaining aliases to raw.
func parsePrivateStateRecord(raw []byte) (privateStateRecord, error) {
	body, err := privateFrameLine(raw)
	if err != nil {
		return privateStateRecord{}, err
	}
	m, err := privateMembers(body, "key", "phase", "listener", "live", "owner", "primary", "listenerOwner", "health", "marker", "journal", "upstreamRequests")
	if err != nil {
		return privateStateRecord{}, err
	}
	var r privateStateRecord
	if r.Key, err = parsePrivateKey(m["key"]); err != nil {
		return privateStateRecord{}, fmt.Errorf("key: %w", err)
	}
	if r.Phase, err = privateEnum(m["phase"], privatePhases); err != nil {
		return privateStateRecord{}, fmt.Errorf("phase: %w", err)
	}
	if r.Listener, err = privateEnum(m["listener"], listenerNames); err != nil {
		return privateStateRecord{}, fmt.Errorf("listener: %w", err)
	}
	if r.Live, err = parsePrivateProcSlice(m["live"]); err != nil {
		return privateStateRecord{}, fmt.Errorf("live: %w", err)
	}
	if r.Owner, err = parsePrivateProc(m["owner"], true); err != nil {
		return privateStateRecord{}, fmt.Errorf("owner: %w", err)
	}
	if r.Primary, err = parsePrivateProc(m["primary"], true); err != nil {
		return privateStateRecord{}, fmt.Errorf("primary: %w", err)
	}
	if r.ListenerOwner, err = parsePrivateProc(m["listenerOwner"], true); err != nil {
		return privateStateRecord{}, fmt.Errorf("listenerOwner: %w", err)
	}
	if r.Health, err = parsePrivateHealth(m["health"]); err != nil {
		return privateStateRecord{}, fmt.Errorf("health: %w", err)
	}
	if r.Marker, err = parsePrivateBool(m["marker"]); err != nil {
		return privateStateRecord{}, fmt.Errorf("marker: %w", err)
	}
	if r.Journal, err = parsePrivateJournal(m["journal"]); err != nil {
		return privateStateRecord{}, fmt.Errorf("journal: %w", err)
	}
	if r.UpstreamRequests, err = privateUint(m["upstreamRequests"], 64); err != nil {
		return privateStateRecord{}, fmt.Errorf("upstreamRequests: %w", err)
	}
	return r, nil
}

// parsePrivateContainmentRecord validates and decodes containment.json without retaining aliases to raw.
func parsePrivateContainmentRecord(raw []byte) (privateContainmentRecord, error) {
	body, err := privateFrameLine(raw)
	if err != nil {
		return privateContainmentRecord{}, err
	}
	m, err := privateMembers(
		body, "schema", "unit", "uid", "cgroup", "netns", "initial", "preReturn",
		"interfaces", "initialFixture", "detached", "detachedAt", "detachedCgroup",
		"finalFixture", "finalPorts", "unexpectedSignals", "outsideChanges", "loss", "egressDenied",
	)
	if err != nil {
		return privateContainmentRecord{}, err
	}
	var r privateContainmentRecord
	if r.Schema, err = privatePositiveUint(m["schema"]); err != nil || r.Schema != 1 {
		return privateContainmentRecord{}, errors.New("schema: must equal 1")
	}
	if r.Unit, err = privateBoundedText(m["unit"]); err != nil {
		return privateContainmentRecord{}, fmt.Errorf("unit: %w", err)
	}
	if r.UID, err = privatePositiveUint(m["uid"]); err != nil {
		return privateContainmentRecord{}, fmt.Errorf("uid: %w", err)
	}
	if r.Cgroup, err = parsePrivateNodeID(m["cgroup"]); err != nil {
		return privateContainmentRecord{}, fmt.Errorf("cgroup: %w", err)
	}
	if r.Netns, err = parsePrivateNodeID(m["netns"]); err != nil {
		return privateContainmentRecord{}, fmt.Errorf("netns: %w", err)
	}
	if r.Initial, err = privateUint(m["initial"], 64); err != nil {
		return privateContainmentRecord{}, fmt.Errorf("initial: %w", err)
	}
	if r.PreReturn, err = privateUint(m["preReturn"], 64); err != nil {
		return privateContainmentRecord{}, fmt.Errorf("preReturn: %w", err)
	}
	if r.Initial >= r.PreReturn {
		return privateContainmentRecord{}, errors.New("initial must precede preReturn")
	}
	if r.Interfaces, err = parsePrivateStringSlice(m["interfaces"]); err != nil {
		return privateContainmentRecord{}, fmt.Errorf("interfaces: %w", err)
	}
	if r.InitialFixture, err = parsePrivateProcSlice(m["initialFixture"]); err != nil {
		return privateContainmentRecord{}, fmt.Errorf("initialFixture: %w", err)
	}
	detached, err := parsePrivateProc(m["detached"], false)
	if err != nil {
		return privateContainmentRecord{}, fmt.Errorf("detached: %w", err)
	}
	r.Detached = *detached
	if r.DetachedAt, err = privateUint(m["detachedAt"], 64); err != nil {
		return privateContainmentRecord{}, fmt.Errorf("detachedAt: %w", err)
	}
	if r.DetachedAt < r.Initial || r.DetachedAt > r.PreReturn {
		return privateContainmentRecord{}, errors.New("detachedAt outside initial..preReturn")
	}
	if r.DetachedCgroup, err = parsePrivateNodeID(m["detachedCgroup"]); err != nil {
		return privateContainmentRecord{}, fmt.Errorf("detachedCgroup: %w", err)
	}
	if r.FinalFixture, err = parsePrivateProcSlice(m["finalFixture"]); err != nil {
		return privateContainmentRecord{}, fmt.Errorf("finalFixture: %w", err)
	}
	if r.FinalPorts, err = parsePrivatePorts(m["finalPorts"], false); err != nil {
		return privateContainmentRecord{}, fmt.Errorf("finalPorts: %w", err)
	}
	if r.UnexpectedSignals, err = privateUint(m["unexpectedSignals"], 64); err != nil {
		return privateContainmentRecord{}, fmt.Errorf("unexpectedSignals: %w", err)
	}
	if r.OutsideChanges, err = privateUint(m["outsideChanges"], 64); err != nil {
		return privateContainmentRecord{}, fmt.Errorf("outsideChanges: %w", err)
	}
	if r.Loss, err = privateUint(m["loss"], 64); err != nil {
		return privateContainmentRecord{}, fmt.Errorf("loss: %w", err)
	}
	if r.EgressDenied, err = parsePrivateBool(m["egressDenied"]); err != nil {
		return privateContainmentRecord{}, fmt.Errorf("egressDenied: %w", err)
	}
	return r, nil
}

// parsePrivateProjectionRecord validates and decodes projection.json without retaining aliases to raw.
func parsePrivateProjectionRecord(raw []byte) (privateProjectionRecord, error) {
	body, err := privateFrameLine(raw)
	if err != nil {
		return privateProjectionRecord{}, err
	}
	m, err := privateMembers(body, "schema", "test", "span", "source", "filtered", "rows", "loss")
	if err != nil {
		return privateProjectionRecord{}, err
	}
	var r privateProjectionRecord
	if r.Schema, err = privatePositiveUint(m["schema"]); err != nil || r.Schema != 1 {
		return privateProjectionRecord{}, errors.New("schema: must equal 1")
	}
	testProc, err := parsePrivateProc(m["test"], false)
	if err != nil {
		return privateProjectionRecord{}, fmt.Errorf("test: %w", err)
	}
	r.Test = *testProc
	if r.Span, err = parsePrivateSpan(m["span"]); err != nil {
		return privateProjectionRecord{}, fmt.Errorf("span: %w", err)
	}
	if r.Source, err = parsePrivateDigest(m["source"]); err != nil {
		return privateProjectionRecord{}, fmt.Errorf("source: %w", err)
	}
	if r.Filtered, err = parsePrivateDigest(m["filtered"]); err != nil {
		return privateProjectionRecord{}, fmt.Errorf("filtered: %w", err)
	}
	if r.Rows, err = privateUint(m["rows"], 64); err != nil {
		return privateProjectionRecord{}, fmt.Errorf("rows: %w", err)
	}
	if r.Loss, err = privateUint(m["loss"], 64); err != nil {
		return privateProjectionRecord{}, fmt.Errorf("loss: %w", err)
	}
	return r, nil
}

// verifyFullPrivate validates one closed candidate set against the preopened observation source and independent
// oracle, writing exclusive 0600 "verified\n" status only after all checks pass. It writes at most one
// "migration-evidence: <class>\n" line to stderr and never writes to stdout or modifies outside trees.
//
// Publication precondition, which the caller alone can establish and this function does not check: from before the
// status entry's creating open until the publication or its withdrawal has finished, including any retry, the caller
// has excluded every other producer, verifier and writer able to change the evidence directory's entries or the
// marker. The directory's mode, a held descriptor, an inode or a sampled name do not establish that exclusion. A
// caller that cannot establish it must not invoke this function on that directory, which is then not eligible for
// promotion. A refusal at publication means the directory holds no verified publication whatever its entries show:
// the caller discards the whole directory, does not retry it and does not consume a marker in it, also when the
// withdrawal of this call's own entry could not be completed.
func verifyFullPrivate(args []string, source observationSource, oracle privateOracle, stdout, stderr io.Writer) int {
	return verifyFullPrivateWith(args, source, oracle, defaultPrivateVerifyIO(), stdout, stderr)
}

// verifyFullPrivateWith is verifyFullPrivate with the candidate read bounds and the status publication operations
// passed in, under the same publication precondition.
func verifyFullPrivateWith(args []string, source observationSource, oracle privateOracle, vio privateVerifyIO, _, stderr io.Writer) int {
	emit := func(code int, class string) int {
		if stderr != nil {
			_, _ = io.WriteString(stderr, "migration-evidence: "+class+"\n")
		}
		return code
	}

	inv, ok := parseInvocation(args)
	if !ok || inv.operation != operationVerify {
		return emit(statusSyntax, privateClassInvalidArguments)
	}

	obs, err := loadPrivateObservation(source, inv.revision)
	if err != nil {
		return emit(statusRefused, privateClassInvalidSource)
	}

	evDir, ev, goTestDigest, err := readCandidatesForVerify(inv.evidence, inv.revision, vio.candidates)
	if err != nil {
		return emit(statusRefused, privateClassInvalidCandidates)
	}
	defer func() { _ = evDir.Close() }()

	if err := checkPrivateRunnerMetadata(obs.original, ev.runner[0], oracle); err != nil {
		return emit(statusRefused, privateClassRunnerMismatch)
	}

	slotIndex, err := indexPrivateSlots(obs.slots)
	if err != nil {
		return emit(statusRefused, privateClassInvalidSource)
	}
	caseIndex := indexCandidateCases(ev.cases)

	if err := checkPrivateCommands(obs.original, obs.operations, slotIndex, caseIndex); err != nil {
		return emit(statusRefused, privateClassCommandMismatch)
	}
	if err := checkPrivateFiles(obs.original, obs.images, slotIndex, caseIndex); err != nil {
		return emit(statusRefused, privateClassFileMismatch)
	}
	if err := checkPrivateHooks(obs.original, obs.hooks, ev.hooks, slotIndex); err != nil {
		return emit(statusRefused, privateClassHookMismatch)
	}
	if err := checkPrivateLifecycle(obs.original, obs.effects, obs.states, obs.blobs, slotIndex, caseIndex); err != nil {
		return emit(statusRefused, privateClassLifecycleMismatch)
	}
	if err := checkPrivateContainmentAndProjection(obs, ev, oracle, goTestDigest); err != nil {
		return emit(statusRefused, privateClassContainmentMismatch)
	}

	// The marker helper performs the directory sync itself, after the marker is closed and while it still pins the
	// marker's identity, so that a failed sync is withdrawn inside that lifetime. Its directory sync here is
	// syncDirectory of the same evidence directory through the original status operations; nothing syncs after the
	// helper returns.
	publish := vio.status
	publish.syncDir = func(int) error { return syncDirectory(evDir, vio.status) }
	if err := createPrivateStatusMarkerWith(evDir, publish); err != nil {
		return emit(statusRefused, privateClassStatusPublication)
	}
	return 0
}

func privateFrameLine(raw []byte) ([]byte, error) {
	if len(raw) > maxRecordBytes+1 {
		return nil, errors.New("record exceeds line bound")
	}
	return privateLine(raw)
}

func privateBoundedText(raw []byte) (string, error) {
	s, err := privateText(raw)
	if err != nil {
		return "", err
	}
	if len(s) > privateMaxTextBytes {
		return "", errors.New("string exceeds maximum length")
	}
	return s, nil
}

func privateEnum(raw []byte, allowed []string) (string, error) {
	s, err := privateBoundedText(raw)
	if err != nil {
		return "", err
	}
	if !slices.Contains(allowed, s) {
		return "", fmt.Errorf("unexpected value %q", s)
	}
	return s, nil
}

func privatePositiveUint(raw []byte) (uint64, error) {
	v, err := privateUint(raw, 64)
	if err != nil {
		return 0, err
	}
	if v == 0 {
		return 0, errors.New("zero not allowed")
	}
	return v, nil
}

func parsePrivateInt64(raw []byte) (int64, error) {
	if len(raw) == 0 {
		return 0, errors.New("not an integer")
	}
	digits := raw
	if raw[0] == '-' {
		digits = raw[1:]
		if len(digits) == 0 || digits[0] == '0' {
			return 0, errors.New("invalid signed integer")
		}
	} else if raw[0] == '0' && len(raw) > 1 {
		return 0, errors.New("leading zero in integer")
	}
	for _, c := range digits {
		if c < '0' || c > '9' {
			return 0, errors.New("not a decimal integer")
		}
	}
	return strconv.ParseInt(string(raw), 10, 64)
}

func parsePrivateBool(raw []byte) (bool, error) {
	switch string(raw) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, errors.New("not a boolean")
	}
}

func parsePrivateOptText(raw []byte) (*string, error) {
	if string(raw) == "null" {
		return nil, nil
	}
	s, err := privateBoundedText(raw)
	if err != nil {
		return nil, err
	}
	return &s, nil
}

func parsePrivateOptUint64(raw []byte) (*uint64, error) {
	if string(raw) == "null" {
		return nil, nil
	}
	v, err := privateUint(raw, 64)
	if err != nil {
		return nil, err
	}
	return &v, nil
}

func parsePrivateDigest(raw []byte) (string, error) {
	s, err := privateText(raw)
	if err != nil {
		return "", err
	}
	if !privateLowerHex(s, sha256.Size*2) {
		return "", errors.New("not a 64-char lowercase hex digest")
	}
	return s, nil
}

func parsePrivateOptDigest(raw []byte) (*string, error) {
	if string(raw) == "null" {
		return nil, nil
	}
	s, err := parsePrivateDigest(raw)
	if err != nil {
		return nil, err
	}
	return &s, nil
}

func parsePrivateKey(raw []byte) (privateKey, error) {
	m, err := privateMembers(raw, "case", "branch", "seq", "slot")
	if err != nil {
		return privateKey{}, err
	}
	var k privateKey
	if k.Case, err = privateEnum(m["case"], caseNames); err != nil {
		return privateKey{}, fmt.Errorf("case: %w", err)
	}
	if k.Branch, err = privateEnum(m["branch"], branchNames); err != nil {
		return privateKey{}, fmt.Errorf("branch: %w", err)
	}
	if k.Seq, err = privatePositiveUint(m["seq"]); err != nil {
		return privateKey{}, fmt.Errorf("seq: %w", err)
	}
	if k.Slot, err = privateBoundedText(m["slot"]); err != nil {
		return privateKey{}, fmt.Errorf("slot: %w", err)
	}
	return k, nil
}

func parsePrivateSpan(raw []byte) (privateSpan, error) {
	m, err := privateMembers(raw, "begin", "end")
	if err != nil {
		return privateSpan{}, err
	}
	var s privateSpan
	if s.Begin, err = privateUint(m["begin"], 64); err != nil {
		return privateSpan{}, fmt.Errorf("begin: %w", err)
	}
	if s.End, err = privateUint(m["end"], 64); err != nil {
		return privateSpan{}, fmt.Errorf("end: %w", err)
	}
	if s.Begin >= s.End {
		return privateSpan{}, errors.New("begin must be strictly less than end")
	}
	return s, nil
}

func parsePrivateNodeID(raw []byte) (privateNodeID, error) {
	m, err := privateMembers(raw, "dev", "ino")
	if err != nil {
		return privateNodeID{}, err
	}
	var id privateNodeID
	if id.Dev, err = privateUint(m["dev"], 64); err != nil {
		return privateNodeID{}, fmt.Errorf("dev: %w", err)
	}
	if id.Ino, err = privatePositiveUint(m["ino"]); err != nil {
		return privateNodeID{}, fmt.Errorf("ino: %w", err)
	}
	return id, nil
}

func parsePrivateOptNodeID(raw []byte) (*privateNodeID, error) {
	if string(raw) == "null" {
		return nil, nil
	}
	id, err := parsePrivateNodeID(raw)
	if err != nil {
		return nil, err
	}
	return &id, nil
}

func parsePrivateStat(raw []byte, nullable bool) (*privateStat, error) {
	if nullable && string(raw) == "null" {
		return nil, nil
	}
	m, err := privateMembers(raw, "id", "mode", "uid", "nlink", "mtimeSec", "mtimeNS", "ctimeSec", "ctimeNS")
	if err != nil {
		return nil, err
	}
	var st privateStat
	if st.ID, err = parsePrivateNodeID(m["id"]); err != nil {
		return nil, fmt.Errorf("id: %w", err)
	}
	if st.Mode, err = privateUint(m["mode"], 64); err != nil {
		return nil, fmt.Errorf("mode: %w", err)
	}
	if st.UID, err = privateUint(m["uid"], 64); err != nil {
		return nil, fmt.Errorf("uid: %w", err)
	}
	if st.Nlink, err = privateUint(m["nlink"], 64); err != nil {
		return nil, fmt.Errorf("nlink: %w", err)
	}
	if st.MtimeSec, err = parsePrivateInt64(m["mtimeSec"]); err != nil {
		return nil, fmt.Errorf("mtimeSec: %w", err)
	}
	if st.MtimeNS, err = privateUint(m["mtimeNS"], 64); err != nil || st.MtimeNS >= 1_000_000_000 {
		return nil, errors.New("mtimeNS: invalid nanoseconds")
	}
	if st.CtimeSec, err = parsePrivateInt64(m["ctimeSec"]); err != nil {
		return nil, fmt.Errorf("ctimeSec: %w", err)
	}
	if st.CtimeNS, err = privateUint(m["ctimeNS"], 64); err != nil || st.CtimeNS >= 1_000_000_000 {
		return nil, errors.New("ctimeNS: invalid nanoseconds")
	}
	return &st, nil
}

func parsePrivateProc(raw []byte, nullable bool) (*privateProc, error) {
	if nullable && string(raw) == "null" {
		return nil, nil
	}
	m, err := privateMembers(raw, "pid", "birth", "exec", "generation")
	if err != nil {
		return nil, err
	}
	var p privateProc
	if p.PID, err = privatePositiveUint(m["pid"]); err != nil || p.PID > math.MaxInt32 {
		return nil, errors.New("pid: out of range")
	}
	if p.Birth, err = privatePositiveUint(m["birth"]); err != nil {
		return nil, fmt.Errorf("birth: %w", err)
	}
	if p.Exec, err = parsePrivateDigest(m["exec"]); err != nil {
		return nil, fmt.Errorf("exec: %w", err)
	}
	if p.Generation, err = parsePrivateOptText(m["generation"]); err != nil {
		return nil, fmt.Errorf("generation: %w", err)
	}
	if p.Generation != nil && !uuidV4(*p.Generation) {
		return nil, errors.New("generation: not a lowercase RFC 4122 v4 UUID")
	}
	return &p, nil
}

func parsePrivateWait(raw []byte) (privateWait, error) {
	m, err := privateMembers(raw, "exit", "signal")
	if err != nil {
		return privateWait{}, err
	}
	var w privateWait
	if w.Exit, err = parsePrivateOptUint64(m["exit"]); err != nil {
		return privateWait{}, fmt.Errorf("exit: %w", err)
	}
	if w.Signal, err = parsePrivateOptUint64(m["signal"]); err != nil {
		return privateWait{}, fmt.Errorf("signal: %w", err)
	}
	if (w.Exit == nil) == (w.Signal == nil) {
		return privateWait{}, errors.New("must set exactly one of exit or signal")
	}
	if w.Exit != nil && *w.Exit > 255 {
		return privateWait{}, errors.New("exit exceeds 255")
	}
	if w.Signal != nil && (*w.Signal == 0 || *w.Signal > 64) {
		return privateWait{}, errors.New("signal out of 1..64")
	}
	return w, nil
}

func parsePrivateInlineObjectRef(raw []byte, nullable bool) (*privateObjectRef, error) {
	if string(raw) == "null" {
		if nullable {
			return nil, nil
		}
		return nil, errors.New("unexpected null object reference")
	}
	line := make([]byte, len(raw)+1)
	copy(line, raw)
	line[len(raw)] = '\n'
	return parsePrivateObjectRef(line)
}

func parsePrivateInvocation(raw []byte, nullable bool) (*privateInvocation, error) {
	if nullable && string(raw) == "null" {
		return nil, nil
	}
	m, err := privateMembers(raw, "proc", "entry", "args", "env", "stdin", "wait", "stdout", "stderr")
	if err != nil {
		return nil, err
	}
	var inv privateInvocation
	proc, err := parsePrivateProc(m["proc"], false)
	if err != nil {
		return nil, fmt.Errorf("proc: %w", err)
	}
	inv.Proc = *proc
	if inv.Entry, err = parsePrivateDigest(m["entry"]); err != nil {
		return nil, fmt.Errorf("entry: %w", err)
	}
	if inv.Args, err = parsePrivateDigest(m["args"]); err != nil {
		return nil, fmt.Errorf("args: %w", err)
	}
	envRef, err := parsePrivateInlineObjectRef(m["env"], false)
	if err != nil || envRef.Kind != "env" {
		return nil, errors.New("env: invalid object reference")
	}
	inv.Env = *envRef
	stdinRef, err := parsePrivateInlineObjectRef(m["stdin"], false)
	if err != nil || stdinRef.Kind != "stdin" {
		return nil, errors.New("stdin: invalid object reference")
	}
	inv.Stdin = *stdinRef
	if inv.Wait, err = parsePrivateWait(m["wait"]); err != nil {
		return nil, fmt.Errorf("wait: %w", err)
	}
	stdoutRef, err := parsePrivateInlineObjectRef(m["stdout"], false)
	if err != nil || stdoutRef.Kind != "stream" {
		return nil, errors.New("stdout: invalid object reference")
	}
	inv.Stdout = *stdoutRef
	stderrRef, err := parsePrivateInlineObjectRef(m["stderr"], false)
	if err != nil || stderrRef.Kind != "stream" {
		return nil, errors.New("stderr: invalid object reference")
	}
	inv.Stderr = *stderrRef
	return &inv, nil
}

func parsePrivateImageRef(raw []byte) (privateImageRef, error) {
	m, err := privateMembers(raw, "kind", "mode", "sha256", "link")
	if err != nil {
		return privateImageRef{}, err
	}
	var img privateImageRef
	if img.Kind, err = privateEnum(m["kind"], []string{"absent", "regular", "symlink"}); err != nil {
		return privateImageRef{}, fmt.Errorf("kind: %w", err)
	}
	if img.Mode, err = privateUint(m["mode"], 64); err != nil {
		return privateImageRef{}, fmt.Errorf("mode: %w", err)
	}
	if img.SHA256, err = parsePrivateOptDigest(m["sha256"]); err != nil {
		return privateImageRef{}, fmt.Errorf("sha256: %w", err)
	}
	if img.Link, err = parsePrivateOptText(m["link"]); err != nil {
		return privateImageRef{}, fmt.Errorf("link: %w", err)
	}
	switch img.Kind {
	case "absent":
		if img.Mode != 0 || img.SHA256 != nil || img.Link != nil {
			return privateImageRef{}, errors.New("absent image requires zero mode and null fields")
		}
	case "regular":
		if img.Mode > 0o777 || img.SHA256 == nil || img.Link != nil {
			return privateImageRef{}, errors.New("regular image fields invalid")
		}
	case "symlink":
		if img.Mode > 0o777 || img.Link == nil {
			return privateImageRef{}, errors.New("symlink image fields invalid")
		}
	}
	return img, nil
}

func validatePrivateImageShape(r privateImageRecord) error {
	switch r.Image.Kind {
	case "absent":
		if r.Entry != nil || r.Target != nil || r.RawLink != nil || r.Content != nil {
			return errors.New("absent image forbids entry, target, rawLink, or content")
		}
	case "regular":
		if r.RawLink != nil {
			return errors.New("regular image forbids non-null rawLink")
		}
	case "symlink":
		if r.RawLink == nil {
			return errors.New("symlink image requires rawLink")
		}
	}
	return nil
}

func parsePrivateHealth(raw []byte) (*privateHealthRecord, error) {
	if string(raw) == "null" {
		return nil, nil
	}
	m, err := privateMembers(raw, "sample", "owner", "port", "generation", "body")
	if err != nil {
		return nil, err
	}
	var h privateHealthRecord
	if h.Sample, err = privateUint(m["sample"], 64); err != nil {
		return nil, fmt.Errorf("sample: %w", err)
	}
	owner, err := parsePrivateProc(m["owner"], false)
	if err != nil {
		return nil, fmt.Errorf("owner: %w", err)
	}
	h.Owner = *owner
	if h.Port, err = parsePrivatePort(m["port"]); err != nil {
		return nil, fmt.Errorf("port: %w", err)
	}
	if h.Generation, err = privateBoundedText(m["generation"]); err != nil || !uuidV4(h.Generation) {
		return nil, errors.New("generation: not a lowercase RFC 4122 v4 UUID")
	}
	bodyRef, err := parsePrivateInlineObjectRef(m["body"], false)
	if err != nil || bodyRef.Kind != "health" {
		return nil, errors.New("body: invalid health object reference")
	}
	h.Body = *bodyRef
	return &h, nil
}

func parsePrivateJournal(raw []byte) (*privateJournalRecord, error) {
	if string(raw) == "null" {
		return nil, nil
	}
	m, err := privateMembers(raw, "root", "entry", "manifest", "events", "eventCount", "endState", "pending", "committed", "rolledBack", "claimFree", "ownerPresent")
	if err != nil {
		return nil, err
	}
	var j privateJournalRecord
	if j.Root, err = parsePrivateNodeID(m["root"]); err != nil {
		return nil, fmt.Errorf("root: %w", err)
	}
	if j.Entry, err = privateBoundedText(m["entry"]); err != nil {
		return nil, fmt.Errorf("entry: %w", err)
	}
	manRef, err := parsePrivateInlineObjectRef(m["manifest"], false)
	if err != nil || manRef.Kind != "manifest" {
		return nil, errors.New("manifest: invalid object reference")
	}
	j.Manifest = *manRef
	evRef, err := parsePrivateInlineObjectRef(m["events"], false)
	if err != nil || evRef.Kind != "events" {
		return nil, errors.New("events: invalid object reference")
	}
	j.Events = *evRef
	if j.EventCount, err = privatePositiveUint(m["eventCount"]); err != nil {
		return nil, fmt.Errorf("eventCount: %w", err)
	}
	if j.EndState, err = privateEnum(m["endState"], privateEndStates); err != nil {
		return nil, fmt.Errorf("endState: %w", err)
	}
	if j.Pending, err = parsePrivateOptText(m["pending"]); err != nil {
		return nil, fmt.Errorf("pending: %w", err)
	}
	if j.Pending != nil && !uuidV4(*j.Pending) {
		return nil, errors.New("pending: not a lowercase RFC 4122 v4 UUID")
	}
	if j.Committed, err = parsePrivateBool(m["committed"]); err != nil {
		return nil, fmt.Errorf("committed: %w", err)
	}
	if j.RolledBack, err = parsePrivateBool(m["rolledBack"]); err != nil {
		return nil, fmt.Errorf("rolledBack: %w", err)
	}
	if j.ClaimFree, err = parsePrivateBool(m["claimFree"]); err != nil {
		return nil, fmt.Errorf("claimFree: %w", err)
	}
	if j.OwnerPresent, err = parsePrivateBool(m["ownerPresent"]); err != nil {
		return nil, fmt.Errorf("ownerPresent: %w", err)
	}
	return &j, nil
}

func parsePrivateArrayElements(raw []byte) ([][]byte, error) {
	dec := jsontext.NewDecoder(bytes.NewReader(raw), jsontext.AllowDuplicateNames(false), jsontext.AllowInvalidUTF8(false))
	tok, err := dec.ReadToken()
	if err != nil {
		return nil, err
	}
	if tok.Kind() != '[' {
		return nil, errors.New("not an array")
	}
	out := make([][]byte, 0)
	for dec.PeekKind() != ']' {
		v, err := dec.ReadValue()
		if err != nil {
			return nil, err
		}
		out = append(out, bytes.Clone(v))
	}
	if _, err := dec.ReadToken(); err != nil {
		return nil, err
	}
	if _, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing token after array")
	}
	return out, nil
}

func parsePrivatePort(raw []byte) (uint64, error) {
	p, err := privatePositiveUint(raw)
	if err != nil {
		return 0, err
	}
	if p < 1024 || p > 65535 {
		return 0, errors.New("port out of unprivileged 1024..65535 range")
	}
	return p, nil
}

func parsePrivatePorts(raw []byte, unique bool) ([]uint64, error) {
	elems, err := parsePrivateArrayElements(raw)
	if err != nil {
		return nil, err
	}
	out := make([]uint64, 0, len(elems))
	var seen map[uint64]bool
	if unique {
		seen = make(map[uint64]bool, len(elems))
	}
	for _, elem := range elems {
		p, err := parsePrivatePort(elem)
		if err != nil {
			return nil, err
		}
		if unique {
			if seen[p] {
				return nil, fmt.Errorf("duplicate port %d", p)
			}
			seen[p] = true
		}
		out = append(out, p)
	}
	return out, nil
}

func parsePrivateStringSlice(raw []byte) ([]string, error) {
	elems, err := parsePrivateArrayElements(raw)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(elems))
	for _, elem := range elems {
		s, err := privateBoundedText(elem)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}

func parsePrivateProcSlice(raw []byte) ([]privateProc, error) {
	elems, err := parsePrivateArrayElements(raw)
	if err != nil {
		return nil, err
	}
	out := make([]privateProc, 0, len(elems))
	for _, elem := range elems {
		p, err := parsePrivateProc(elem, false)
		if err != nil {
			return nil, err
		}
		out = append(out, *p)
	}
	return out, nil
}

type slotMapKey struct {
	caseName, branch, slot string
}

func indexPrivateSlots(slots []privateSlotRecord) (map[slotMapKey][]privateSlotRecord, error) {
	if len(slots) == 0 {
		return nil, errors.New("no slot records")
	}
	byKey := make(map[slotMapKey][]privateSlotRecord, len(slots))
	seenEpoch := make(map[string]bool, len(slots))
	for _, s := range slots {
		epKey := fmt.Sprintf("%s/%s/%s/%d", s.Case, s.Branch, s.Slot, s.Epoch)
		if seenEpoch[epKey] {
			return nil, errors.New("duplicate slot epoch")
		}
		seenEpoch[epKey] = true
		k := slotMapKey{s.Case, s.Branch, s.Slot}
		for _, prev := range byKey[k] {
			if s.Begin < prev.End && prev.Begin < s.End {
				return nil, errors.New("overlapping slot intervals")
			}
		}
		byKey[k] = append(byKey[k], s)
	}
	return byKey, nil
}

func matchSlotSpan(slots map[slotMapKey][]privateSlotRecord, key privateKey, begin, end uint64) (privateSlotRecord, bool) {
	for _, s := range slots[slotMapKey{key.Case, key.Branch, key.Slot}] {
		if s.Begin <= begin && end <= s.End {
			return s, true
		}
	}
	return privateSlotRecord{}, false
}

func matchSlot(slots map[slotMapKey][]privateSlotRecord, key privateKey) (privateSlotRecord, bool) {
	list := slots[slotMapKey{key.Case, key.Branch, key.Slot}]
	if len(list) == 0 {
		return privateSlotRecord{}, false
	}
	return list[0], true
}

func indexCandidateCases(rows []caseRow) map[stepKey]*caseRow {
	out := make(map[stepKey]*caseRow, len(rows))
	for i := range rows {
		r := &rows[i]
		out[stepKey{cycleKey{r.Case, r.Branch}, r.Seq}] = r
	}
	return out
}

func checkPrivateRunnerMetadata(orig privateOriginal, cand runnerRecord, oracle privateOracle) error {
	switch {
	case orig.UID != oracle.ExpectedServiceUID:
		return errors.New("service uid mismatch")
	case orig.Runner != oracle.ExpectedRunner:
		return errors.New("runner mismatch")
	case orig.OS != oracle.ExpectedOS:
		return errors.New("os mismatch")
	case orig.Go != oracle.ExpectedGo:
		return errors.New("go mismatch")
	case orig.Node != oracle.ExpectedNode:
		return errors.New("node mismatch")
	case orig.Ajv != oracle.ExpectedAjv:
		return errors.New("ajv mismatch")
	case orig.SourceCommit != oracle.ExpectedSourceCommit:
		return errors.New("sourceCommit mismatch")
	case orig.SourceTree != oracle.ExpectedSourceTree:
		return errors.New("sourceTree mismatch")
	case orig.PluginTree != oracle.ExpectedPluginTree:
		return errors.New("pluginTree mismatch")
	case cand.Schema != orig.Schema,
		cand.Revision != orig.Revision,
		cand.SourceCommit != orig.SourceCommit,
		cand.SourceTree != orig.SourceTree,
		cand.PluginTree != orig.PluginTree,
		cand.Runner != orig.Runner,
		cand.RunID != orig.RunID,
		cand.Attempt != orig.Attempt,
		cand.MeasuredAt != orig.MeasuredAt,
		cand.Go != orig.Go,
		cand.Node != orig.Node,
		cand.Ajv != orig.Ajv:
		return errors.New("candidate runner disagrees with bootstrap original")
	}
	return nil
}

func checkInvocationRecipe(orig privateOriginal, inv *privateInvocation) error {
	if inv == nil {
		return nil
	}
	switch {
	case inv.Proc.Exec != orig.Test:
		return errors.New("unexpected executable digest")
	case inv.Entry != orig.Recipe:
		return errors.New("unexpected entry digest")
	case inv.Args != orig.Filter:
		return errors.New("unexpected args digest")
	}
	return nil
}

func checkPrivateCommands(orig privateOriginal, ops []privateOperationRecord, slots map[slotMapKey][]privateSlotRecord, cases map[stepKey]*caseRow) error {
	if len(ops) == 0 {
		return errors.New("no command observations")
	}
	for _, op := range ops {
		if _, ok := matchSlotSpan(slots, op.Key, op.Span.Begin, op.Span.End); !ok {
			return errors.New("operation outside slot interval")
		}
		if cases[stepKey{cycleKey{op.Key.Case, op.Key.Branch}, op.Key.Seq}] == nil {
			return errors.New("operation references missing case step")
		}
		if err := checkInvocationRecipe(orig, op.Invocation); err != nil {
			return err
		}
	}
	return nil
}

func checkPrivateFiles(orig privateOriginal, imgs []privateImageRecord, slots map[slotMapKey][]privateSlotRecord, cases map[stepKey]*caseRow) error {
	if len(imgs) == 0 {
		return errors.New("no image observations")
	}
	const fileTypeMask = 0o170000
	const regType = 0o100000
	const linkType = 0o120000
	for _, img := range imgs {
		if _, ok := matchSlot(slots, img.Key); !ok {
			return errors.New("image references unknown slot")
		}
		if cases[stepKey{cycleKey{img.Key.Case, img.Key.Branch}, img.Key.Seq}] == nil {
			return errors.New("image references missing case step")
		}
		switch img.Image.Kind {
		case "regular":
			if img.Entry == nil || img.Target == nil {
				return errors.New("regular image requires entry and target stats")
			}
			if img.Entry.Mode&fileTypeMask != regType || img.Target.Mode&fileTypeMask != regType {
				return errors.New("regular image stat type mismatch")
			}
			if img.Entry.Mode&0o777 != img.Image.Mode || img.Target.Mode&0o777 != img.Image.Mode {
				return errors.New("regular image mode mismatch")
			}
			maxLinks := uint64(1)
			if img.Role == "stable" {
				// Migration backup hard-links the prior stable binary inside migration/<ts>/before/1.
				maxLinks = 4
			}
			if img.Entry.ID != img.Target.ID || img.Entry.UID != uint64(orig.UID) || img.Entry.Nlink == 0 || img.Entry.Nlink > maxLinks {
				return errors.New("regular image ownership or link mismatch")
			}
			if img.Content != nil && (img.Content.Kind != "fixture-file" || img.Image.SHA256 == nil || *img.Image.SHA256 != img.Content.Digest) {
				return errors.New("regular image content digest mismatch")
			}
		case "symlink":
			if img.Entry == nil || img.Entry.Mode&fileTypeMask != linkType {
				return errors.New("symlink image requires symlink entry stat")
			}
			if img.Target != nil && (img.Target.Mode&0o777 != img.Image.Mode || img.Target.UID != uint64(orig.UID)) {
				return errors.New("symlink target mode or uid mismatch")
			}
			if img.Content != nil && img.Image.SHA256 != nil && *img.Image.SHA256 != img.Content.Digest {
				return errors.New("symlink content digest mismatch")
			}
		}
	}
	return nil
}

func checkPrivateHooks(orig privateOriginal, hooks []privateHookRecord, candHooks []hookRow, slots map[slotMapKey][]privateSlotRecord) error {
	if len(hooks) == 0 {
		return errors.New("no hook observations")
	}
	byStep := make(map[stepKey][]hookRow)
	for _, h := range candHooks {
		k := stepKey{cycleKey{h.Case, h.Branch}, h.Seq}
		byStep[k] = append(byStep[k], h)
	}
	for _, h := range hooks {
		if _, ok := matchSlotSpan(slots, h.Key, h.Span.Begin, h.Span.End); !ok {
			return errors.New("hook outside slot interval")
		}
		if err := checkInvocationRecipe(orig, h.Invocation); err != nil {
			return err
		}
		matched := false
		for _, ch := range byStep[stepKey{cycleKey{h.Key.Case, h.Key.Branch}, h.Key.Seq}] {
			if ch.Plugin == h.Plugin && ch.Event == h.Event &&
				optStringVal(h.Matcher) == ch.Matcher && optStringVal(h.Trigger) == ch.Trigger &&
				ch.Disabled == h.Disabled && ch.Dispatched == h.Dispatched && ch.Form == h.Form {
				matched = true
				break
			}
		}
		if !matched {
			return errors.New("hook observation does not match candidate hook tuple")
		}
	}
	return nil
}

func optStringVal(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func checkPrivateLifecycle(orig privateOriginal, effects []privateEffectRecord, states []privateStateRecord, blobs map[string][]byte, slots map[slotMapKey][]privateSlotRecord, cases map[stepKey]*caseRow) error {
	if len(effects) == 0 || len(states) == 0 {
		return errors.New("missing lifecycle observations")
	}
	for _, eff := range effects {
		s, ok := matchSlot(slots, eff.Key)
		if !ok || eff.At < s.Begin || eff.At > s.End {
			return errors.New("effect outside slot window")
		}
		if cases[stepKey{cycleKey{eff.Key.Case, eff.Key.Branch}, eff.Key.Seq}] == nil {
			return errors.New("effect references missing case step")
		}
		if eff.Subject != nil && eff.Subject.Exec != orig.Test {
			return errors.New("effect subject exec mismatch")
		}
		if eff.Kind == "sync" && (eff.Object == nil || eff.Data == nil) {
			return errors.New("sync effect missing object or data")
		}
	}
	for _, st := range states {
		s, ok := matchSlot(slots, st.Key)
		if !ok {
			return errors.New("state references unknown slot")
		}
		if cases[stepKey{cycleKey{st.Key.Case, st.Key.Branch}, st.Key.Seq}] == nil {
			return errors.New("state references missing case step")
		}
		switch st.Listener {
		case "go":
			if st.Owner == nil || st.Primary == nil || st.ListenerOwner == nil {
				return errors.New("go listener requires owner, primary, and listenerOwner")
			}
			if !procEqual(*st.Owner, *st.Primary) || st.ListenerOwner.PID != st.Owner.PID || st.ListenerOwner.Birth != st.Owner.Birth || st.Owner.Generation == nil {
				return errors.New("go listener ownership mismatch")
			}
			if !containsProc(st.Live, *st.Owner) {
				return errors.New("go owner missing from live set")
			}
			portSlot := s
			if s.Purpose == "forced-old" {
				mainSlot, mainOk := matchSlot(slots, privateKey{Case: st.Key.Case, Branch: st.Key.Branch, Slot: "main", Seq: st.Key.Seq})
				if !mainOk {
					return errors.New("go health state missing main slot")
				}
				portSlot = mainSlot
			}
			if st.Health == nil || !procEqual(st.Health.Owner, *st.Owner) || st.Health.Generation != *st.Owner.Generation || !slices.Contains(portSlot.Ports, st.Health.Port) {
				return errors.New("go health state mismatch")
			}
			if st.Marker || st.Journal == nil || !st.Journal.Committed || st.Journal.RolledBack || !st.Journal.OwnerPresent || st.Journal.ClaimFree || st.Journal.EndState != "started" || !strings.HasSuffix(st.Journal.Entry, "/"+st.Health.Generation) {
				return errors.New("go journal state mismatch")
			}
			if rawHealth, ok := blobs[st.Health.Body.Digest]; !ok || !healthBodyMatchesGeneration(rawHealth, st.Health.Generation) {
				return errors.New("health body generation mismatch")
			}
		case "none":
			if st.Owner != nil || st.Primary != nil || st.ListenerOwner != nil || st.Health != nil {
				return errors.New("absent listener must have null owners and health")
			}
		}
	}
	return nil
}

func procEqual(a, b privateProc) bool {
	return a.PID == b.PID && a.Birth == b.Birth && a.Exec == b.Exec && optStringVal(a.Generation) == optStringVal(b.Generation)
}

func containsProc(list []privateProc, want privateProc) bool {
	for _, p := range list {
		if procEqual(p, want) {
			return true
		}
	}
	return false
}

func healthBodyMatchesGeneration(raw []byte, wantGen string) bool {
	body, err := privateFrameLine(raw)
	if err != nil {
		return false
	}
	var doc map[string]jsontext.Value
	if err := jsonUnmarshalObject(body, &doc); err != nil {
		return false
	}
	genRaw, ok := doc["generation"]
	if !ok {
		return true
	}
	gen, err := privateBoundedText(genRaw)
	return err == nil && gen == wantGen
}

func jsonUnmarshalObject(raw []byte, dst *map[string]jsontext.Value) error {
	dec := jsontext.NewDecoder(bytes.NewReader(raw), jsontext.AllowDuplicateNames(false), jsontext.AllowInvalidUTF8(false))
	tok, err := dec.ReadToken()
	if err != nil || tok.Kind() != '{' {
		return errors.New("not an object")
	}
	out := make(map[string]jsontext.Value)
	for dec.PeekKind() != '}' {
		kRaw, err := dec.ReadValue()
		if err != nil {
			return err
		}
		k, err := privateUnquote(kRaw)
		if err != nil {
			return err
		}
		if _, dup := out[k]; dup {
			return errors.New("duplicate key")
		}
		v, err := dec.ReadValue()
		if err != nil {
			return err
		}
		out[k] = bytes.Clone(v)
	}
	if _, err := dec.ReadToken(); err != nil {
		return err
	}
	*dst = out
	return nil
}

func checkPrivateContainmentAndProjection(obs privateObservation, ev *evidence, oracle privateOracle, goTestDigest string) error {
	c := obs.containment
	cc := ev.containment[0]
	p := obs.projection
	switch {
	case c.Unit != oracle.ExpectedUnit || c.Unit != cc.Unit:
		return errors.New("unit mismatch")
	case c.UID != uint64(oracle.ExpectedServiceUID) || c.UID != uint64(obs.original.UID) || c.UID != cc.RunnerUID:
		return errors.New("uid mismatch")
	case !slices.Equal(c.Interfaces, []string{"lo"}):
		return errors.New("non-loopback interfaces observed")
	case len(c.InitialFixture) != 0 || len(c.FinalFixture) != 0 || len(c.FinalPorts) != 0:
		return errors.New("residual fixture process or listener observed")
	case c.UnexpectedSignals != 0 || c.OutsideChanges != 0 || !c.EgressDenied:
		return errors.New("containment violation observed")
	case c.Detached.Exec != obs.original.Test || c.DetachedCgroup != c.Cgroup:
		return errors.New("detached child provenance mismatch")
	case !cc.DetachedMemberSeen || !cc.PrivateNetwork:
		return errors.New("candidate containment mismatch")
	case p.Test.Exec != obs.original.Test:
		return errors.New("projection test exec mismatch")
	case p.Source != obs.original.Transport:
		return errors.New("projection transport digest mismatch")
	case p.Filtered != oracle.ExpectedFilterDigest || p.Filtered != goTestDigest:
		return errors.New("projection filtered digest mismatch")
	case p.Rows < oracle.MinProjectionRows || p.Rows != uint64(len(ev.goTest)):
		return errors.New("projection row count mismatch")
	case len(ev.goTest) == 0 || ev.goTest[0].Package != oracle.ExpectedPackage:
		return errors.New("projection package mismatch")
	}
	return nil
}

func collectObservationRefs(ops []privateOperationRecord, imgs []privateImageRecord, hooks []privateHookRecord, effs []privateEffectRecord, states []privateStateRecord) []*privateObjectRef {
	var refs []*privateObjectRef
	addInv := func(inv *privateInvocation) {
		if inv == nil {
			return
		}
		refs = append(refs, &inv.Env, &inv.Stdin, &inv.Stdout, &inv.Stderr)
	}
	for i := range ops {
		addInv(ops[i].Invocation)
	}
	for i := range imgs {
		if imgs[i].Content != nil {
			refs = append(refs, imgs[i].Content)
		}
	}
	for i := range hooks {
		addInv(hooks[i].Invocation)
	}
	for i := range effs {
		if effs[i].Data != nil {
			refs = append(refs, effs[i].Data)
		}
	}
	for i := range states {
		if states[i].Health != nil {
			refs = append(refs, &states[i].Health.Body)
		}
		if states[i].Journal != nil {
			refs = append(refs, &states[i].Journal.Manifest, &states[i].Journal.Events)
		}
	}
	return refs
}

func decodeObservationLines[T any](raw []byte, parse func([]byte) (T, error)) ([]T, error) {
	if len(raw) == 0 || raw[len(raw)-1] != '\n' {
		return nil, errors.New("observation stream must end with newline")
	}
	var out []T
	rem := raw
	for len(rem) > 0 {
		if len(out) >= privateMaxStreamRows {
			return nil, errors.New("observation stream exceeds row bound")
		}
		idx := bytes.IndexByte(rem, '\n')
		if idx < 0 {
			return nil, errors.New("truncated observation line")
		}
		line := rem[:idx+1]
		rem = rem[idx+1:]
		item, err := parse(line)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, nil
}
