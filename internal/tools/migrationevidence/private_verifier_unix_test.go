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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

const privVerTUnit = "mg-rehearsal-12345678901-2.service"

// privVerTSpecimen holds a complete guarded candidate tree, empty stage directory, out-of-band observation tree
// (all 9 protected JSON/JSONL streams and object blobs), and independent verification oracle.
type privVerTSpecimen struct {
	fx          *rehEvTFixture
	stage       string
	observation string
	objectsDir  string
	source      observationSource
	oracle      privateOracle
	blobs       map[string][]byte
	records     map[string][]byte
}

func privVerTSHA256(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func privVerTNewGoldenSpecimen(t *testing.T) *privVerTSpecimen {
	t.Helper()
	candidates := rehEvTSpecimen(t)
	fx := rehEvTNewFixture(t, candidates)
	stage := filepath.Join(fx.root, "stage")
	observation := filepath.Join(fx.root, "observation")
	objectsDir := filepath.Join(observation, "objects")
	rehEvTMkdir(t, stage, 0o700)
	fx.watch(stage, nil)
	rehEvTMkdir(t, observation, 0o700)
	rehEvTMkdir(t, objectsDir, 0o700)
	fx.watch(objectsDir, nil)

	stageFile := rehEvPrivTOpenDir(t, stage)
	_, stageID := rehEvPrivTFstat(t, "stage", int(stageFile.Fd()))
	orig := rehEvPrivTSourcedOriginal(stageID.Dev, stageID.Ino)

	blobs := map[string][]byte{}
	addBlob := func(b []byte) (digest string, size uint64) {
		digest = privVerTSHA256(b)
		blobs[digest] = b
		return digest, uint64(len(b))
	}

	emptyDigest, _ := addBlob([]byte{})
	stdinBytes := []byte("{}\n")
	stdinDigest, stdinSize := addBlob(stdinBytes)
	envBytes := []byte(`[["HOME","/stage/home"]]` + "\n")
	envDigest, envSize := addBlob(envBytes)
	healthBytes := []byte(`{"status":"ok","generation":"` + rehEvTGenHostsStart + `"}` + "\n")
	healthDigest, healthSize := addBlob(healthBytes)
	manifestBytes := []byte(`{"version":1}` + "\n")
	manifestDigest, manifestSize := addBlob(manifestBytes)
	eventsBytes := []byte(`{"event":"intent"}` + "\n" + `{"event":"started"}` + "\n")
	eventsDigest, eventsSize := addBlob(eventsBytes)
	fileBytes := []byte("fixture-image-bytes\n")
	fileDigest, fileSize := addBlob(fileBytes)
	filteredDigest := privVerTSHA256(candidates[goTestFile])

	ref := func(kind, digest string, size uint64) string {
		return fmt.Sprintf(`{"kind":%q,"digest":%q,"size":%d}`, kind, digest, size)
	}

	slots := fmt.Sprintf(
		`{"case":"hosts","branch":"start","slot":"main","purpose":"main","root":{"dev":%d,"ino":%d},"ports":[41001,41002,41003,41004],"epoch":1,"begin":1,"end":100}`+"\n",
		stageID.Dev, stageID.Ino,
	)
	inv := fmt.Sprintf(
		`{"proc":{"pid":42,"birth":100,"exec":%q,"generation":null},"entry":%q,"args":%q,"env":%s,"stdin":%s,"wait":{"exit":0,"signal":null},"stdout":%s,"stderr":%s}`,
		rehEvPrivTTest, rehEvPrivTRecipe, rehEvPrivTFilter,
		ref("env", envDigest, envSize),
		ref("stdin", stdinDigest, stdinSize),
		ref("stream", emptyDigest, 0),
		ref("stream", emptyDigest, 0),
	)
	operations := fmt.Sprintf(
		`{"key":{"case":"hosts","branch":"start","seq":1,"slot":"main"},"step":"doctor","ordinal":1,"operation":"doctor","cwd":"/tmp/proj","span":{"begin":10,"end":20},"invocation":%s,"fixtureResult":null}`+"\n",
		inv,
	)
	images := fmt.Sprintf(
		`{"key":{"case":"hosts","branch":"start","seq":1,"slot":"main"},"phase":"before","role":"stable","index":0,"image":{"kind":"regular","mode":493,"sha256":%q,"link":null},"entry":{"id":{"dev":%d,"ino":201},"mode":33261,"uid":%d,"nlink":1,"mtimeSec":1700000000,"mtimeNS":0,"ctimeSec":1700000000,"ctimeNS":0},"target":{"id":{"dev":%d,"ino":201},"mode":33261,"uid":%d,"nlink":1,"mtimeSec":1700000000,"mtimeNS":0,"ctimeSec":1700000000,"ctimeNS":0},"rawLink":null,"content":%s}`+"\n",
		fileDigest, stageID.Dev, orig.UID, stageID.Dev, orig.UID, ref("fixture-file", fileDigest, fileSize),
	)
	hooks := fmt.Sprintf(
		`{"key":{"case":"hosts","branch":"start","seq":2,"slot":"main"},"ordinal":1,"plugin":"go","event":"SessionStart","matcher":null,"trigger":"startup","disabled":false,"dispatched":true,"form":"shell","span":{"begin":21,"end":30},"invocation":%s}`+"\n",
		inv,
	)
	effects := fmt.Sprintf(
		`{"key":{"case":"hosts","branch":"start","seq":2,"slot":"main"},"ordinal":1,"at":22,"kind":"sync","target":0,"subject":{"pid":42,"birth":100,"exec":%q,"generation":null},"object":{"dev":%d,"ino":202},"data":%s}`+"\n",
		rehEvPrivTTest, stageID.Dev, ref("manifest", manifestDigest, manifestSize),
	)
	states := fmt.Sprintf(
		`{"key":{"case":"hosts","branch":"start","seq":2,"slot":"main"},"phase":"after","listener":"go","live":[{"pid":50,"birth":200,"exec":%q,"generation":%q}],"owner":{"pid":50,"birth":200,"exec":%q,"generation":%q},"primary":{"pid":50,"birth":200,"exec":%q,"generation":%q},"listenerOwner":{"pid":50,"birth":200,"exec":%q,"generation":%q},"health":{"sample":25,"owner":{"pid":50,"birth":200,"exec":%q,"generation":%q},"port":41001,"generation":%q,"body":%s},"marker":false,"journal":{"root":{"dev":%d,"ino":203},"entry":"start/%s","manifest":%s,"events":%s,"eventCount":2,"endState":"started","pending":null,"committed":true,"rolledBack":false,"claimFree":false,"ownerPresent":true},"upstreamRequests":0}`+"\n",
		rehEvPrivTTest, rehEvTGenHostsStart,
		rehEvPrivTTest, rehEvTGenHostsStart,
		rehEvPrivTTest, rehEvTGenHostsStart,
		rehEvPrivTTest, rehEvTGenHostsStart,
		rehEvPrivTTest, rehEvTGenHostsStart,
		rehEvTGenHostsStart,
		ref("health", healthDigest, healthSize),
		stageID.Dev, rehEvTGenHostsStart,
		ref("manifest", manifestDigest, manifestSize),
		ref("events", eventsDigest, eventsSize),
	)
	containment := fmt.Sprintf(
		`{"schema":1,"unit":%q,"uid":%d,"cgroup":{"dev":%d,"ino":301},"netns":{"dev":%d,"ino":302},"initial":1,"preReturn":95,"interfaces":["lo"],"initialFixture":[],"detached":{"pid":88,"birth":300,"exec":%q,"generation":null},"detachedAt":12,"detachedCgroup":{"dev":%d,"ino":301},"finalFixture":[],"finalPorts":[],"unexpectedSignals":0,"outsideChanges":0,"loss":0,"egressDenied":true}`+"\n",
		privVerTUnit, orig.UID, stageID.Dev, stageID.Dev, rehEvPrivTTest, stageID.Dev,
	)
	projection := fmt.Sprintf(
		`{"schema":1,"test":{"pid":12,"birth":50,"exec":%q,"generation":null},"span":{"begin":1,"end":99},"source":%q,"filtered":%q,"rows":27,"loss":0}`+"\n",
		rehEvPrivTTest, rehEvPrivTTransport, filteredDigest,
	)

	records := map[string][]byte{
		"original.json":    rehEvPrivTEncode(orig),
		"slots.jsonl":      []byte(slots),
		"operations.jsonl": []byte(operations),
		"images.jsonl":     []byte(images),
		"hooks.jsonl":      []byte(hooks),
		"effects.jsonl":    []byte(effects),
		"states.jsonl":     []byte(states),
		"containment.json": []byte(containment),
		"projection.json":  []byte(projection),
	}

	for digest, data := range blobs {
		rehEvTCreate(t, objectsDir, digest, data, 0o600)
		fx.watch(objectsDir, map[string]int{digest: len(data)})
	}
	for name, data := range records {
		rehEvTCreate(t, observation, name, data, 0o600)
		fx.watch(observation, map[string]int{name: len(data)})
	}

	root := rehEvPrivTOpenDir(t, observation)
	return &privVerTSpecimen{
		fx:          fx,
		stage:       stage,
		observation: observation,
		objectsDir:  objectsDir,
		blobs:       blobs,
		records:     records,
		source: observationSource{
			root:         root,
			revision:     rehEvTRevision,
			runID:        rehEvPrivTRunID,
			attempt:      rehEvPrivTAttempt,
			stageDev:     stageID.Dev,
			stageIno:     stageID.Ino,
			recipeDigest: rehEvPrivTRecipe,
			observerUID:  uint32(os.Geteuid()),
		},
		oracle: privateOracle{
			ExpectedServiceUID:   orig.UID,
			ExpectedRunner:       orig.Runner,
			ExpectedOS:           orig.OS,
			ExpectedGo:           orig.Go,
			ExpectedNode:         orig.Node,
			ExpectedAjv:          orig.Ajv,
			ExpectedSourceCommit: orig.SourceCommit,
			ExpectedSourceTree:   orig.SourceTree,
			ExpectedPluginTree:   orig.PluginTree,
			ExpectedPackage:      rehEvTPackage,
			ExpectedUnit:         privVerTUnit,
			ExpectedFilterDigest: filteredDigest,
			MinProjectionRows:    privateMinFilterRows,
		},
	}
}

func privVerTRewriteFile(t *testing.T, dir, name string, data []byte, fx *rehEvTFixture) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
		t.Fatalf("rewrite %s: %v", name, err)
	}
	fx.watch(dir, map[string]int{name: len(data)})
}

func privVerTReplaceSymlink(t *testing.T, dir, name, target string, fx *rehEvTFixture) {
	t.Helper()
	p := filepath.Join(dir, name)
	_ = os.Remove(p)
	if err := os.Symlink(target, p); err != nil {
		t.Fatalf("symlink %s: %v", name, err)
	}
	fx.watch(dir, map[string]int{name: len(target)})
}

func TestPrivateVerifierEndToEnd(t *testing.T) {
	tests := map[string]struct {
		args       func(*privVerTSpecimen) []string
		mutate     func(*testing.T, *privVerTSpecimen)
		wantStatus int
		wantClass  string
	}{
		"success: complete coherent specimen writes exclusive 0600 verified marker": {
			wantStatus: 0,
		},
		"error: invalid arguments returns status 2 with empty stdout and zero reads": {
			args:       func(s *privVerTSpecimen) []string { return []string{"verify", s.fx.evidence} },
			wantStatus: statusSyntax,
			wantClass:  privateClassInvalidArguments,
		},
		"error: invalid observation source on nil root": {
			mutate:     func(_ *testing.T, s *privVerTSpecimen) { s.source.root = nil },
			wantStatus: statusRefused,
			wantClass:  privateClassInvalidSource,
		},
		"error: invalid observation source on symlinked operations stream": {
			mutate: func(t *testing.T, s *privVerTSpecimen) {
				target := filepath.Join(s.fx.root, "op-target.jsonl")
				rehEvTCreate(t, s.fx.root, "op-target.jsonl", s.records["operations.jsonl"], 0o600)
				s.fx.watch(s.fx.root, map[string]int{"op-target.jsonl": len(s.records["operations.jsonl"])})
				privVerTReplaceSymlink(t, s.observation, "operations.jsonl", target, s.fx)
			},
			wantStatus: statusRefused,
			wantClass:  privateClassInvalidSource,
		},
		"error: invalid observation source on nonzero containment loss": {
			mutate: func(t *testing.T, s *privVerTSpecimen) {
				bad := strings.Replace(string(s.records["containment.json"]), `"loss":0`, `"loss":1`, 1)
				privVerTRewriteFile(t, s.observation, "containment.json", []byte(bad), s.fx)
			},
			wantStatus: statusRefused,
			wantClass:  privateClassInvalidSource,
		},
		"error: invalid candidate set on extra entry in evidence directory": {
			mutate: func(t *testing.T, s *privVerTSpecimen) {
				rehEvTCreate(t, s.fx.evidence, "extra.json", []byte("{}\n"), 0o600)
				s.fx.watch(s.fx.evidence, map[string]int{"extra.json": len("{}\n")})
			},
			wantStatus: statusRefused,
			wantClass:  privateClassInvalidCandidates,
		},
		"error: runner metadata mismatch when runner go differs from original": {
			mutate: func(t *testing.T, s *privVerTSpecimen) {
				bad := strings.Replace(string(s.records["original.json"]), `"go":"go1.27.1"`, `"go":"go1.26.9"`, 1)
				privVerTRewriteFile(t, s.observation, "original.json", []byte(bad), s.fx)
			},
			wantStatus: statusRefused,
			wantClass:  privateClassRunnerMismatch,
		},
		"error: command observation mismatch when admitted args digest disagrees with recipe": {
			mutate: func(t *testing.T, s *privVerTSpecimen) {
				bad := strings.Replace(string(s.records["operations.jsonl"]), rehEvPrivTFilter, privVerTDigestB, 1)
				privVerTRewriteFile(t, s.observation, "operations.jsonl", []byte(bad), s.fx)
			},
			wantStatus: statusRefused,
			wantClass:  privateClassCommandMismatch,
		},
		"error: file observation mismatch when private image digest disagrees with blob": {
			mutate: func(t *testing.T, s *privVerTSpecimen) {
				bad := strings.Replace(string(s.records["images.jsonl"]), `"mode":493`, `"mode":420`, 1)
				privVerTRewriteFile(t, s.observation, "images.jsonl", []byte(bad), s.fx)
			},
			wantStatus: statusRefused,
			wantClass:  privateClassFileMismatch,
		},
		"error: hook observation mismatch when hook plugin disagrees": {
			mutate: func(t *testing.T, s *privVerTSpecimen) {
				bad := strings.Replace(string(s.records["hooks.jsonl"]), `"plugin":"go"`, `"plugin":"legacy"`, 1)
				privVerTRewriteFile(t, s.observation, "hooks.jsonl", []byte(bad), s.fx)
			},
			wantStatus: statusRefused,
			wantClass:  privateClassHookMismatch,
		},
		"error: lifecycle observation mismatch when health generation disagrees with journal": {
			mutate: func(t *testing.T, s *privVerTSpecimen) {
				bad := strings.Replace(string(s.records["states.jsonl"]), `"committed":true`, `"committed":false`, 1)
				privVerTRewriteFile(t, s.observation, "states.jsonl", []byte(bad), s.fx)
			},
			wantStatus: statusRefused,
			wantClass:  privateClassLifecycleMismatch,
		},
		"error: containment or test observation mismatch on non-loopback interface": {
			mutate: func(t *testing.T, s *privVerTSpecimen) {
				bad := strings.Replace(string(s.records["containment.json"]), `"interfaces":["lo"]`, `"interfaces":["lo","eth0"]`, 1)
				privVerTRewriteFile(t, s.observation, "containment.json", []byte(bad), s.fx)
			},
			wantStatus: statusRefused,
			wantClass:  privateClassContainmentMismatch,
		},
		"error: containment or test observation mismatch on filtered projection digest": {
			mutate: func(t *testing.T, s *privVerTSpecimen) {
				bad := strings.Replace(string(s.records["projection.json"]), s.oracle.ExpectedFilterDigest, privVerTDigestD, 1)
				privVerTRewriteFile(t, s.observation, "projection.json", []byte(bad), s.fx)
			},
			wantStatus: statusRefused,
			wantClass:  privateClassContainmentMismatch,
		},
		"error: status publication failed when pre-existing status file blocks exclusive create": {
			mutate: func(t *testing.T, s *privVerTSpecimen) {
				rehEvTCreate(t, s.fx.evidence, "status", []byte("stale\n"), 0o600)
				s.fx.watch(s.fx.evidence, map[string]int{"status": len("stale\n")})
			},
			wantStatus: statusRefused,
			wantClass:  privateClassStatusPublication,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			s := privVerTNewGoldenSpecimen(t)
			if tt.mutate != nil {
				tt.mutate(t, s)
			}
			args := []string{"verify", s.fx.evidence, rehEvTRevision, s.stage}
			if tt.args != nil {
				args = tt.args(s)
			}
			if tt.wantStatus == 0 {
				s.fx.watch(s.fx.evidence, map[string]int{"status": len(privateExpectedStatus) + 1})
			}
			held := s.fx.hold(t)
			before := rehEvTObserveAll(t, held)
			var stdout, stderr bytes.Buffer
			disarm := rehEvPrivTArm()
			status, ok := rehEvTWithin(t, "verifyFullPrivate", nil, func() int {
				return verifyFullPrivate(args, s.source, s.oracle, &stdout, &stderr)
			})
			disarm()
			after := rehEvTObserveAll(t, held)
			if !ok {
				return
			}
			if status != tt.wantStatus {
				t.Errorf("status = %d, want %d (stderr %q)", status, tt.wantStatus, stderr.String())
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if tt.wantStatus != 0 {
				rehEvTUnchanged(t, before, after)
				wantErr := "migration-evidence: " + tt.wantClass + "\n"
				if stderr.String() != wantErr {
					t.Errorf("stderr = %q, want %q", stderr.String(), wantErr)
				}
				return
			}
			if stderr.Len() != 0 {
				t.Errorf("stderr = %q, want silent success", stderr.String())
			}
			written := rehEvTConsumeCreated(t, before, after, s.fx.evidence, "status")
			if written == nil {
				t.Fatal("status marker was not created")
			}
			if written.Type != "regular" || written.Perm != privateStatusPerm || written.Nlink != 1 || written.UID != uint32(os.Geteuid()) {
				t.Errorf("status is %s, mode %#o, %d links, uid %d; want regular, 0600, 1 link, uid %d",
					written.Type, written.Perm, written.Nlink, written.UID, os.Geteuid())
			}
			if written.Data != privateExpectedStatus {
				t.Errorf("status bytes = %q, want %q", written.Data, privateExpectedStatus)
			}
			var st unix.Stat_t
			if err := unix.Stat(filepath.Join(s.fx.evidence, "status"), &st); err != nil {
				t.Errorf("stat status: %v", err)
			}
		})
	}
}

// The whole standard error of a verification refused for its candidates and of one refused at the publication.
const (
	evVerTCandidatesRefused  = "migration-evidence: invalid candidate set\n"
	evVerTPublicationRefused = "migration-evidence: status publication failed\n"
)

// evVerTRun is one call of verifyFullPrivateWith: its status, both streams and every watched directory as observed
// before and after the call.
type evVerTRun struct {
	status         int
	stdout, stderr string
	before, after  map[string][]rehEvTEntry
}

// evVerTVerify runs verifyFullPrivateWith on the specimen with vio on the row's own goroutine, under the private rows'
// fail-stop watchdog: a call that outlives the ceiling ends the test process, so no call ever outlives the row. It
// observes the tree only after the call has returned, and reports false when the call panicked.
func evVerTVerify(t *testing.T, s *privVerTSpecimen, vio privateVerifyIO) (evVerTRun, bool) {
	t.Helper()
	held := s.fx.hold(t)
	run := evVerTRun{before: rehEvTObserveAll(t, held)}
	var stdout, stderr bytes.Buffer
	args := []string{"verify", s.fx.evidence, rehEvTRevision, s.stage}
	disarm := rehEvPrivTArm()
	returned := rehEvPrivTRecover(t, "verifyFullPrivateWith", func() {
		run.status = verifyFullPrivateWith(args, s.source, s.oracle, vio, &stdout, &stderr)
	})
	disarm()
	if !returned {
		return run, false
	}
	run.after = rehEvTObserveAll(t, held)
	run.stdout, run.stderr = stdout.String(), stderr.String()
	return run, true
}

// evVerTRefused checks a refusal with the given standard error: status 1, empty stdout and want after the call equal
// to before, except for the entries edit changes in the expected observation.
func evVerTRefused(t *testing.T, run evVerTRun, wantStderr string, edit func(expected map[string][]rehEvTEntry)) {
	t.Helper()
	if run.status != statusRefused || run.stdout != "" || run.stderr != wantStderr {
		t.Errorf("status %d, stdout %q, stderr %q; want %d, empty stdout, stderr %q",
			run.status, run.stdout, run.stderr, statusRefused, wantStderr)
	}
	expected := make(map[string][]rehEvTEntry, len(run.before))
	for dir, entries := range run.before {
		expected[dir] = slices.Clone(entries)
	}
	if edit != nil {
		edit(expected)
	}
	rehEvTUnchanged(t, expected, run.after)
}

// evVerTPublished checks a clean positive: status 0, no output, and exactly one new entry, the 0600 single-link
// status file of the test's user holding exactly "verified\n", with every other entry unchanged.
func evVerTPublished(t *testing.T, s *privVerTSpecimen, run evVerTRun) {
	t.Helper()
	if run.status != 0 || run.stdout != "" || run.stderr != "" {
		t.Errorf("status %d, stdout %q, stderr %q; want 0 and no output", run.status, run.stdout, run.stderr)
	}
	written := rehEvTConsumeCreated(t, run.before, run.after, s.fx.evidence, "status")
	if written == nil {
		t.Fatal("the status marker was not created")
	}
	want := rehEvTEntry{
		Name: "status", Type: "regular", Perm: 0o600, Nlink: 1, Dev: written.Dev, Ino: written.Ino,
		UID: uint32(os.Geteuid()), Data: "verified\n",
	}
	if diff := gocmp.Diff(want, *written); diff != "" {
		t.Errorf("the published status (-want +got):\n%s", diff)
	}
}

// evVerTSetEntry applies change to the one entry name of dir in an expected observation.
func evVerTSetEntry(t *testing.T, expected map[string][]rehEvTEntry, dir, name string, change func(*rehEvTEntry)) {
	t.Helper()
	for i := range expected[dir] {
		if expected[dir][i].Name == name {
			change(&expected[dir][i])
			return
		}
	}
	t.Fatalf("fixture fault: no entry %s in %s", name, dir)
}

// evVerTCandidateShape returns the largest byte count and the most lines of any of the six candidates, read from the
// files in the specimen's evidence directory.
func evVerTCandidateShape(t *testing.T, s *privVerTSpecimen) (maxBytes int64, maxRows int) {
	t.Helper()
	for _, name := range []string{"runner.json", "cases.jsonl", "files.jsonl", "hooks.jsonl", "containment.json", "go-test.jsonl"} {
		data, err := os.ReadFile(filepath.Join(s.fx.evidence, name))
		if err != nil {
			t.Fatalf("fixture fault: read %s: %v", name, err)
		}
		maxBytes = max(maxBytes, int64(len(data)))
		maxRows = max(maxRows, bytes.Count(data, []byte{'\n'}))
	}
	if maxBytes < 2 || maxRows < 2 {
		t.Fatalf("fixture fault: the candidates hold at most %d bytes and %d lines", maxBytes, maxRows)
	}
	return maxBytes, maxRows
}

func TestPrivateVerifierCandidateBounds(t *testing.T) {
	const target = "cases.jsonl"
	tests := map[string]struct {
		// bounds returns the byte and row bound of each candidate from the specimen's largest candidate; without it
		// the row runs with the production bounds.
		bounds func(maxBytes int64, maxRows int) (int64, int)
		// arrange changes the specimen before the call; mutate runs once inside the read of cases.jsonl, right
		// after its last byte was delivered. Either may be nil.
		arrange func(t *testing.T, s *privVerTSpecimen)
		mutate  func(t *testing.T, s *privVerTSpecimen, path string, pinned *rehEvPrivTIdentity) func() error
		// nameFault makes the name lookup report another inode for cases.jsonl after its read.
		nameFault bool
		// expect edits the expected observation after a refusal: the change the row itself made. pinned is the
		// identity the row pinned for a replacement before it published it.
		expect func(t *testing.T, s *privVerTSpecimen, pinned rehEvPrivTIdentity, expected map[string][]rehEvTEntry)
		ok     bool
	}{
		// Catches bounds that are off by one: the largest candidate holds exactly the byte bound, and the candidate
		// with the most lines exactly the row bound.
		"success: byte and row bounds equal to the largest candidate": {
			bounds: func(b int64, r int) (int64, int) { return b, r },
			ok:     true,
		},
		// Catches a verification whose only cap on a candidate is the size it had when it was opened.
		"error: the largest candidate is one byte over the byte bound": {
			bounds: func(b int64, r int) (int64, int) { return b - 1, r },
		},
		// Catches a verification that bounds only the length of a line, not the number of lines.
		"error: the candidate with the most lines is one row over the row bound": {
			bounds: func(b int64, r int) (int64, int) { return b, r - 1 },
		},
		// Catches a verification that accepts a final record without its line feed.
		"error: cases.jsonl ends without its final line feed": {
			arrange: func(t *testing.T, s *privVerTSpecimen) {
				data, err := os.ReadFile(filepath.Join(s.fx.evidence, target))
				if err != nil {
					t.Fatalf("fixture fault: read %s: %v", target, err)
				}
				trimmed, ok := bytes.CutSuffix(data, []byte{'\n'})
				if !ok {
					t.Fatalf("fixture fault: %s does not end with a line feed", target)
				}
				privVerTRewriteFile(t, s.fx.evidence, target, trimmed, s.fx)
			},
		},
		// The control of the interposed rows: the read of cases.jsonl is interposed after its last byte but changes
		// nothing.
		"success: an interposed read of cases.jsonl that changes nothing": {
			mutate: func(*testing.T, *privVerTSpecimen, string, *rehEvPrivTIdentity) func() error {
				return func() error { return nil }
			},
			ok: true,
		},
		// Catches a verification without a check after each read: every byte of cases.jsonl was delivered, then its
		// mode changes before the read that finds its end.
		"error: the mode of cases.jsonl changes during its read": {
			mutate: func(_ *testing.T, _ *privVerTSpecimen, path string, _ *rehEvPrivTIdentity) func() error {
				return func() error { return os.Chmod(path, 0o640) }
			},
			expect: func(t *testing.T, s *privVerTSpecimen, _ rehEvPrivTIdentity, expected map[string][]rehEvTEntry) {
				evVerTSetEntry(t, expected, s.fx.evidence, target, func(e *rehEvTEntry) { e.Perm = 0o640 })
			},
		},
		// Catches the same check when the opened file is cut: every byte was delivered, then cases.jsonl loses its
		// final line feed before the read that finds its end.
		"error: cases.jsonl is cut after its last byte is read": {
			mutate: func(_ *testing.T, _ *privVerTSpecimen, path string, _ *rehEvPrivTIdentity) func() error {
				return func() error {
					info, err := os.Stat(path)
					if err != nil {
						return err
					}
					return os.Truncate(path, info.Size()-1)
				}
			},
			expect: func(t *testing.T, s *privVerTSpecimen, _ rehEvPrivTIdentity, expected map[string][]rehEvTEntry) {
				evVerTSetEntry(t, expected, s.fx.evidence, target, func(e *rehEvTEntry) {
					e.Data = strings.TrimSuffix(e.Data, "\n")
				})
			},
		},
		// Catches a verification that compares the opened file's size, mode and links but not its times: every byte
		// of cases.jsonl was delivered, then its first byte changes in place, keeping the length, and its modification
		// time is set to a pinned old time.
		"error: a same-length change of cases.jsonl with a new modification time during its read": {
			mutate: func(_ *testing.T, _ *privVerTSpecimen, path string, _ *rehEvPrivTIdentity) func() error {
				return func() error { return evVerTOverwriteAged(path, ' ') }
			},
			expect: func(t *testing.T, s *privVerTSpecimen, _ rehEvPrivTIdentity, expected map[string][]rehEvTEntry) {
				evVerTSetEntry(t, expected, s.fx.evidence, target, func(e *rehEvTEntry) { e.Data = " " + e.Data[1:] })
			},
		},
		// Catches a verification that checks the opened file but not the name, in isolation: nothing changes on disk,
		// and only the name lookup of cases.jsonl reports another inode after its stable read.
		"error: the name lookup of cases.jsonl reports another file after a stable read": {
			nameFault: true,
		},
		// Catches a verification that checks the opened file but not the name it was opened by: every byte of
		// cases.jsonl was delivered, then a copy with the same bytes and mode replaces the name.
		"error: the name cases.jsonl is replaced during its read": {
			mutate: func(t *testing.T, s *privVerTSpecimen, path string, pinned *rehEvPrivTIdentity) func() error {
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatalf("fixture fault: read %s: %v", target, err)
				}
				scratch := rehEvTRoot(t)
				return func() error { return evVerTReplaceWithCopy(path, scratch, data, pinned) }
			},
			expect: func(t *testing.T, s *privVerTSpecimen, pinned rehEvPrivTIdentity, expected map[string][]rehEvTEntry) {
				evVerTSetEntry(t, expected, s.fx.evidence, target, func(e *rehEvTEntry) {
					if pinned.Ino == e.Ino || pinned.Dev != e.Dev {
						t.Fatalf("fixture fault: the pinned replacement %+v is not another file of the same device as inode %d",
							pinned, e.Ino)
					}
					e.Ino = pinned.Ino
				})
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			s := privVerTNewGoldenSpecimen(t)
			if tt.arrange != nil {
				tt.arrange(t, s)
			}
			vio := defaultPrivateVerifyIO()
			if tt.bounds != nil {
				maxBytes, maxRows := evVerTCandidateShape(t, s)
				vio.candidates.fileBytes, vio.candidates.fileRows = tt.bounds(maxBytes, maxRows)
			}
			path := filepath.Join(s.fx.evidence, target)
			var r *evVerTInterposed
			var pinned rehEvPrivTIdentity
			if tt.mutate != nil {
				id := evVerTIdentity(t, path)
				info, err := os.Lstat(path)
				if err != nil {
					t.Fatalf("fixture fault: examine %s: %v", target, err)
				}
				r = &evVerTInterposed{target: &id, at: int(info.Size()), mutate: tt.mutate(t, s, path, &pinned)}
				vio.candidates.read = r.read
			}
			lookup := &evVerTNameLookup{}
			if tt.nameFault {
				lookup.faulted = target
			}
			vio.candidates.nameID = lookup.nameID
			if tt.ok {
				s.fx.watch(s.fx.evidence, map[string]int{"status": len("verified\n") + 1})
			}
			run, ok := evVerTVerify(t, s, vio)
			if !ok {
				return
			}
			if r != nil && (!r.mutated || r.err != nil) {
				t.Fatalf("fixture fault: the interposed change ran %t after %d of %d bytes of %s (err %v)",
					r.mutated, r.delivered, r.at, target, r.err)
			}
			if tt.ok {
				evVerTPublished(t, s, run)
				return
			}
			evVerTRefused(t, run, evVerTCandidatesRefused, func(expected map[string][]rehEvTEntry) {
				if tt.expect != nil {
					tt.expect(t, s, pinned, expected)
				}
			})
		})
	}
}

// TestPrivateVerifierCandidateDefaults pins the production bounds of one candidate file during verification, which
// the rows above replace with bounds measured from the specimen.
func TestPrivateVerifierCandidateDefaults(t *testing.T) {
	type bounds struct {
		FileBytes int64
		FileRows  int
	}
	got := defaultCandidateReadBounds()
	if diff := gocmp.Diff(bounds{FileBytes: 33554432, FileRows: 65536}, bounds{FileBytes: got.fileBytes, FileRows: got.fileRows}); diff != "" {
		t.Errorf("production candidate bounds (-want +got):\n%s", diff)
	}
	if got.read == nil {
		t.Error("the production candidate read is nil, want read(2)")
	}
}

// evVerTStatusOps records the status publication's descriptor operations in order and fails a chosen one on its first
// call only. Each record is the operation's name, with "!" appended to the one that was failed. A directory sync is
// recorded as "syncDir" only when its descriptor is the directory with the identity dir, captured by the row before the
// call; a sync of any other directory is recorded as "syncDir(other)" and never fails. Its close never closes
// the status descriptor a second time: a repeated close is recorded and refused, so a wrong body cannot close a
// descriptor number the process has reused.
type evVerTStatusOps struct {
	fail string
	// dir is the evidence directory's identity, captured independently before the call.
	dir rehEvPrivTIdentity
	// atSyncDirFault runs right before the failing directory sync returns.
	atSyncDirFault func() error

	seq      []string
	opens    int
	closes   int
	markerFD int
	faultErr error
}

// record appends op to the sequence, marked when it is the first call of the failed operation, and reports whether
// this call fails.
func (o *evVerTStatusOps) record(op string) bool {
	failing := op == o.fail && !slices.Contains(o.seq, op+"!")
	if failing {
		op += "!"
	}
	o.seq = append(o.seq, op)
	return failing
}

func (o *evVerTStatusOps) ops() privateStatusOps {
	o.markerFD = -1
	return privateStatusOps{
		open: func(dirfd int, name string, flags int, mode uint32) (int, error) {
			fd, err := unix.Openat(dirfd, name, flags, mode)
			if name == "status" {
				o.record("open")
				o.opens++
				if err == nil {
					o.markerFD = fd
				}
			}
			return fd, err
		},
		write: func(fd int, p []byte) (int, error) {
			if o.record("write") {
				return 0, unix.EIO
			}
			return unix.Write(fd, p)
		},
		fsync: func(fd int) error {
			if o.record("fsync") {
				return unix.EIO
			}
			return unix.Fsync(fd)
		},
		close: func(fd int) error {
			if fd != o.markerFD {
				return unix.Close(fd)
			}
			failing := o.record("close")
			o.closes++
			if o.closes > 1 {
				return unix.EBADF
			}
			err := unix.Close(fd)
			if failing && err == nil {
				return unix.EIO
			}
			return err
		},
		syncDir: func(dirfd int) error {
			op := "syncDir"
			var st unix.Stat_t
			if err := unix.Fstat(dirfd, &st); err != nil || (rehEvPrivTIdentity{Dev: uint64(st.Dev), Ino: st.Ino}) != o.dir {
				op = "syncDir(other)"
			}
			if o.record(op) {
				if o.atSyncDirFault != nil {
					o.faultErr = o.atSyncDirFault()
				}
				return unix.EIO
			}
			return unix.Fsync(dirfd)
		},
	}
}

func TestPrivateVerifierStatusPublication(t *testing.T) {
	tests := map[string]struct {
		// fail names the operation that fails on its first call.
		fail string
		// prefix is the exact start of the recorded operations: the publication up to and including the failed
		// operation, then the close a failure before the close must still make. Later operations (a sync after a
		// withdrawal) are not fixed. A positive must record exactly prefix.
		prefix []string
		// conflict is the content of an entry the directory sync's fault moves over the published status.
		conflict string
		ok       bool
	}{
		// The control: every operation is the system call itself, recorded, and the status is published once in the
		// order create, write, file sync, close, directory sync.
		"success: publication through recorded system calls in order": {
			prefix: []string{"open", "write", "fsync", "close", "syncDir"},
			ok:     true,
		},
		// Catches a publication that ignores or retries a failed write, or leaves the partial status visible.
		"error: the marker write fails once": {
			fail:   "write",
			prefix: []string{"open", "write!", "close"},
		},
		// Catches a publication that ignores a failed sync of the status file or leaves it visible.
		"error: the marker file sync fails once": {
			fail:   "fsync",
			prefix: []string{"open", "write", "fsync!", "close"},
		},
		// Catches a publication that ignores a failed close, leaves the status visible or closes the descriptor
		// number again.
		"error: the marker close fails once": {
			fail:   "close",
			prefix: []string{"open", "write", "fsync", "close!"},
		},
		// Catches a publication that ignores a failed sync of the evidence directory, syncs it before the file is
		// closed, or leaves the status visible.
		"error: the evidence directory sync fails once": {
			fail:   "syncDir",
			prefix: []string{"open", "write", "fsync", "close", "syncDir!"},
		},
		// Catches a withdrawal by name: when the directory sync fails, another file has already replaced the
		// published status. The withdrawal must leave it byte for byte, and the root is not tried again.
		"error: a conflicting entry replaces the marker before its withdrawal": {
			fail:     "syncDir",
			prefix:   []string{"open", "write", "fsync", "close", "syncDir!"},
			conflict: "conflict\n",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			s := privVerTNewGoldenSpecimen(t)
			o := &evVerTStatusOps{fail: tt.fail, dir: evVerTIdentity(t, s.fx.evidence)}
			var conflictID rehEvPrivTIdentity
			var conflictTime time.Time
			if tt.conflict != "" {
				scratch := rehEvTRoot(t)
				rehEvTCreate(t, scratch, "conflict", []byte(tt.conflict), 0o640)
				conflictTime = evVerTAge(t, filepath.Join(scratch, "conflict"))
				conflictID = evVerTIdentity(t, filepath.Join(scratch, "conflict"))
				o.atSyncDirFault = func() error {
					return os.Rename(filepath.Join(scratch, "conflict"), filepath.Join(s.fx.evidence, "status"))
				}
			}
			s.fx.watch(s.fx.evidence, map[string]int{"status": rehEvPrivTMarkerRead})
			vio := defaultPrivateVerifyIO()
			vio.status = o.ops()
			run, ok := evVerTVerify(t, s, vio)
			if !ok {
				return
			}
			if o.faultErr != nil {
				t.Fatalf("fixture fault: move the conflicting entry over the status: %v", o.faultErr)
			}
			got := o.seq
			if !tt.ok && len(got) > len(tt.prefix) {
				got = got[:len(tt.prefix)]
			}
			if diff := gocmp.Diff(tt.prefix, got); diff != "" {
				t.Errorf("the recorded publication operations %q do not start as required (-want +got):\n%s", o.seq, diff)
			}
			if slices.Contains(o.seq, "syncDir(other)") {
				t.Errorf("the recorded publication operations %q sync a directory other than the evidence directory", o.seq)
			}
			if o.opens != 1 || o.closes != 1 {
				t.Errorf("the status entry was opened for creation %d times and its descriptor closed %d times; want "+
					"exactly once each", o.opens, o.closes)
			}
			switch {
			case tt.ok:
				evVerTPublished(t, s, run)
			case tt.conflict != "":
				if run.status != statusRefused || run.stdout != "" || run.stderr != evVerTPublicationRefused {
					t.Errorf("status %d, stdout %q, stderr %q; want %d, empty stdout, stderr %q",
						run.status, run.stdout, run.stderr, statusRefused, evVerTPublicationRefused)
				}
				entry := rehEvTConsumeCreated(t, run.before, run.after, s.fx.evidence, "status")
				if entry == nil {
					t.Fatal("the conflicting entry is gone from the evidence directory")
				}
				want := rehEvTEntry{
					Name: "status", Type: "regular", Perm: 0o640, Nlink: 1, Dev: conflictID.Dev,
					Ino: conflictID.Ino, UID: uint32(os.Geteuid()), Data: tt.conflict,
				}
				if diff := gocmp.Diff(want, *entry); diff != "" {
					t.Errorf("the conflicting entry after the call (-want +got):\n%s", diff)
				}
				if mt := rehEvPrivTModTime(t, filepath.Join(s.fx.evidence, "status")); !mt.Equal(conflictTime) {
					t.Errorf("the conflicting entry's modification time is %v, want the unchanged %v", mt, conflictTime)
				}
			default:
				evVerTRefused(t, run, evVerTPublicationRefused, nil)
			}
		})
	}
}
