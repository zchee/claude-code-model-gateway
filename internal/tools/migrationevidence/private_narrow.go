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
	"io"
	"os"
)

// observationSource borrows a preopened observation directory and independent expected context.
// The caller opens and closes root and keeps it live through the call and any handoff.
// The verifier and loader neither close nor retain root, nor reopen it by path.
// In tests, the caller's separately owned stage descriptor supplies stageDev and stageIno;
// neither the candidate nor its path supplies this authority.
type observationSource struct {
	root               *os.File
	revision           string
	runID, attempt     uint64
	stageDev, stageIno uint64
	recipeDigest       string
	observerUID        uint32
}

// privateOriginal holds the fields of one private bootstrap record (original.json) as parsed: the revision, the
// pinned source commit and trees, runner and toolchain identity, run and attempt, measurement time, stage device and
// inode, the four recipe digests and the service UID. It is syntax only, not proof of provenance or execution.
type privateOriginal struct {
	Schema                             uint64
	Revision, SourceCommit, SourceTree string
	PluginTree, Runner, OS             string
	RunID, Attempt                     uint64
	MeasuredAt, Go, Node, Ajv          string
	StageDev, StageIno                 uint64
	Recipe, Test, Transport, Filter    string
	UID                                uint32
}

// privateObjectRef identifies one typed object by lowercase SHA-256 and exact byte size.
// Kind is one of stdin, stream, env, fixture-file, manifest, events or health; a nil pointer stands for explicit null.
type privateObjectRef struct {
	Kind, Digest string
	Size         uint64
}

// privateFixtureBytes holds two borrowed read-only byte streams and optional wait values.
// Nil and empty streams denote the same bytes; a nil wait field differs from present zero.
type privateFixtureBytes struct {
	Stdout, Stderr []byte
	Exit, Signal   *uint8
}

// verifyPrivate exposes the narrow source refusal only: it returns 1 and writes exactly
// "migration-evidence: invalid observation source\n" to stderr, with no stdout or filesystem write.
// It borrows source.root as documented by observationSource. No check order or success is defined here.
func verifyPrivate(evidenceDir, revision, stageDir string, source observationSource, stderr io.Writer) int {
	panic("not implemented")
}

// parsePrivateOriginal checks framing (one compact UTF-8 object and one final line feed), the exact set of decoded
// keys at every depth, and the value grammar of each field: unsigned decimal integers, fixed values, lowercase hex
// digests, a UTC timestamp and nonempty strings without control characters.
// It borrows raw read-only, retains no aliases, and does not establish custody or provenance.
func parsePrivateOriginal(raw []byte) (privateOriginal, error) {
	panic("not implemented")
}

// readPrivateOriginal opens only original.json relative to the borrowed root and closes
// its own child handle on every path. It checks root and child ownership against observerUID,
// not the record's service UID. Admission returns the exact parsed record after binding its
// revision, run, attempt, stage device and inode, and recipe to the independent context.
// Admission does not establish complete observations or permission to publish.
func readPrivateOriginal(source observationSource) (privateOriginal, error) {
	panic("not implemented")
}

// parsePrivateObjectRef checks framing (one compact object or null, and one final line feed), the exact keys kind,
// digest and size, and their grammar (an allowed kind, 64 lowercase hex digits, an unsigned decimal size),
// distinguishing explicit null from missing input. It borrows raw read-only and retains no aliases.
func parsePrivateObjectRef(raw []byte) (*privateObjectRef, error) {
	panic("not implemented")
}

// checkPrivateObjects borrows read-only refs and blobs (including pointees and byte slices)
// and retains no aliases. It ignores explicit nil, requires exact digest-key membership and
// repeated references to agree on kind and size, and checks length and SHA-256 of literal bytes.
func checkPrivateObjects(refs []*privateObjectRef, blobs map[string][]byte) error {
	panic("not implemented")
}

// comparePrivateFixtureBytes compares borrowed streams by byte sequence and present wait
// fields by value, with absence distinct from present zero. It retains no aliases and does
// not validate waits or execution.
func comparePrivateFixtureBytes(observed, expected privateFixtureBytes) bool {
	panic("not implemented")
}

// createPrivateStatusMarker writes only the literal status entry relative to root, without
// replacement. The caller opens and closes root; the primitive neither closes nor retains
// it, and owns and closes any child handles it opens on every path.
func createPrivateStatusMarker(root *os.File) error {
	panic("not implemented")
}
