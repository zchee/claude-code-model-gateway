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
	"strings"
	"testing"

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
