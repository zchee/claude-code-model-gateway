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
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// rehEvPrivTRefusal is the whole standard error of a refused private verification.
const rehEvPrivTRefusal = "migration-evidence: invalid observation source\n"

// rehEvPrivTWatchdogMessage is written to standard error when a call outlives the ceiling, just before the test
// process ends.
const rehEvPrivTWatchdogMessage = "migrationevidence private rows: a call did not return within the ceiling; " +
	"the test process is terminated without closing or restoring the handles the call holds\n"

// The private context of the rows below: the frozen specimen's run and attempt, the digest strings of the synthetic
// bootstrap record, and a recipe digest that differs from the real one.
const (
	rehEvPrivTRunID      = 12345678901
	rehEvPrivTAttempt    = 2
	rehEvPrivTRecipe     = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	rehEvPrivTTest       = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	rehEvPrivTTransport  = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	rehEvPrivTFilter     = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	rehEvPrivTRecipeE    = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	rehEvPrivTStdoutRead = 4096
)

// rehEvPrivTSourcedOriginal is the bootstrap record the rows' observation root holds, built field by field from the
// frozen specimen's literals and the real stage identity; it is never decoded from a candidate or a record.
func rehEvPrivTSourcedOriginal(stageDev, stageIno uint64) privateOriginal {
	return privateOriginal{
		Schema:       1,
		Revision:     rehEvTRevision,
		SourceCommit: rehEvTSourceCommit,
		SourceTree:   rehEvTSourceTree,
		PluginTree:   rehEvTPluginTree,
		Runner:       "ubuntu-26.04",
		OS:           "Linux",
		RunID:        rehEvPrivTRunID,
		Attempt:      rehEvPrivTAttempt,
		MeasuredAt:   "2026-11-30T01:02:03Z",
		Go:           "go1.27.1",
		Node:         "v24.11.1",
		Ajv:          "8.20.0",
		StageDev:     stageDev,
		StageIno:     stageIno,
		Recipe:       rehEvPrivTRecipe,
		Test:         rehEvPrivTTest,
		Transport:    rehEvPrivTTransport,
		Filter:       rehEvPrivTFilter,
		UID:          1001,
	}
}

// rehEvPrivTEncode writes o as one compact object and a line feed, in a fixed key order, without the unit's parser
// or any serializer of the unit. Every string value the rows use is printable ASCII, for which %q spells the same
// bytes as a JSON string.
func rehEvPrivTEncode(o privateOriginal) []byte {
	return fmt.Appendf(nil, `{"schema":%d,"revision":%q,"sourceCommit":%q,"sourceTree":%q,"pluginTree":%q,"runner":%q,"os":%q,`+
		`"runId":%d,"attempt":%d,"measuredAt":%q,"go":%q,"node":%q,"ajv":%q,"stage":{"dev":%d,"ino":%d},`+
		`"recipe":%q,"test":%q,"transport":%q,"filter":%q,"uid":%d}`+"\n",
		o.Schema, o.Revision, o.SourceCommit, o.SourceTree, o.PluginTree, o.Runner, o.OS,
		o.RunID, o.Attempt, o.MeasuredAt, o.Go, o.Node, o.Ajv, o.StageDev, o.StageIno,
		o.Recipe, o.Test, o.Transport, o.Filter, o.UID)
}

// rehEvPrivTIdentity is the device and inode of an object the row holds.
type rehEvPrivTIdentity struct{ Dev, Ino uint64 }

func rehEvPrivTFstat(t *testing.T, what string, fd int) (unix.Stat_t, rehEvPrivTIdentity) {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		t.Fatalf("examine %s: %v", what, err)
	}
	return st, rehEvPrivTIdentity{Dev: uint64(st.Dev), Ino: st.Ino}
}

// rehEvPrivTOpenDir opens a directory the row created, without following a link, and keeps it open until the row
// ends. The row owns the descriptor; the unit only borrows it.
func rehEvPrivTOpenDir(t *testing.T, path string) *os.File {
	t.Helper()
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	f := os.NewFile(uintptr(fd), path)
	t.Cleanup(func() { _ = f.Close() })
	return f
}

// rehEvPrivTArm starts the in-process watchdog of one synchronous call and returns its disarm. A call that outlives
// the ceiling cannot be abandoned safely while it may still use the row's descriptors and the redirected standard
// output, so the watchdog writes a fixed diagnostic and ends the test process; the row is never credited.
func rehEvPrivTArm() (disarm func()) {
	timer := time.AfterFunc(rehEvTCeiling, func() {
		_, _ = unix.Write(2, []byte(rehEvPrivTWatchdogMessage))
		os.Exit(2)
	})
	return func() { timer.Stop() }
}

// rehEvPrivTSourced is one row's real tree: the frozen public specimen as the candidate, an empty stage, the
// fallback status marker, an observation root holding only original.json, and an identical copy of that record
// beside the root that link rows point at. The row holds the stage and the observation root open itself.
type rehEvPrivTSourced struct {
	fx          *rehEvTFixture
	stage       string
	observation string
	target      string
	record      []byte
	want        privateOriginal
	source      observationSource

	stageFile *os.File
	stageID   rehEvPrivTIdentity
	rootID    rehEvPrivTIdentity
	recordID  rehEvPrivTIdentity
}

func rehEvPrivTNewSourced(t *testing.T) *rehEvPrivTSourced {
	t.Helper()
	fx := rehEvTNewFixture(t, rehEvTSpecimen(t))
	s := &rehEvPrivTSourced{
		fx:          fx,
		stage:       filepath.Join(fx.root, "stage"),
		observation: filepath.Join(fx.root, "observation"),
		target:      filepath.Join(fx.root, "original-target.json"),
	}
	rehEvTMkdir(t, s.stage, 0o700)
	fx.watch(s.stage, nil)
	fallback := []byte("incomplete\n")
	rehEvTCreate(t, fx.root, "status", fallback, 0o600)
	fx.watch(fx.root, map[string]int{"status": len(fallback)})

	s.stageFile = rehEvPrivTOpenDir(t, s.stage)
	_, s.stageID = rehEvPrivTFstat(t, "the stage", int(s.stageFile.Fd()))
	s.want = rehEvPrivTSourcedOriginal(s.stageID.Dev, s.stageID.Ino)
	s.record = rehEvPrivTEncode(s.want)

	rehEvTMkdir(t, s.observation, 0o700)
	rehEvTCreate(t, s.observation, "original.json", s.record, 0o600)
	fx.watch(s.observation, map[string]int{"original.json": len(s.record)})
	rehEvTCreate(t, fx.root, filepath.Base(s.target), s.record, 0o600)
	fx.watch(fx.root, map[string]int{filepath.Base(s.target): len(s.record)})

	root := rehEvPrivTOpenDir(t, s.observation)
	rootSt, rootID := rehEvPrivTFstat(t, "the observation root", int(root.Fd()))
	s.rootID = rootID
	var recordSt unix.Stat_t
	if err := unix.Fstatat(int(root.Fd()), "original.json", &recordSt, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		t.Fatalf("examine original.json: %v", err)
	}
	s.recordID = rehEvPrivTIdentity{Dev: uint64(recordSt.Dev), Ino: recordSt.Ino}

	// The observer is the test's effective user, set independently of the record's service UID; the fresh source
	// must be owned by it, or the row would test the platform rather than the binding.
	euid := uint32(os.Geteuid())
	if rootSt.Uid != euid || recordSt.Uid != euid {
		t.Fatalf("fixture fault: the observation root (uid %d) and original.json (uid %d) are not owned by the effective uid %d",
			rootSt.Uid, recordSt.Uid, euid)
	}
	s.source = observationSource{
		root:         root,
		revision:     rehEvTRevision,
		runID:        rehEvPrivTRunID,
		attempt:      rehEvPrivTAttempt,
		stageDev:     s.stageID.Dev,
		stageIno:     s.stageID.Ino,
		recipeDigest: rehEvPrivTRecipe,
		observerUID:  euid,
	}
	return s
}

// usable proves after a returning call that the row's own descriptors still work: each still names the object it
// was opened on, and each can be listed through a fresh descriptor opened relative to it, so no shared directory
// cursor is relied on. The stage must still be empty. It returns the listing of the held observation root.
func (s *rehEvPrivTSourced) usable(t *testing.T) []rehEvTEntry {
	t.Helper()
	if _, id := rehEvPrivTFstat(t, "the held stage", int(s.stageFile.Fd())); id != s.stageID {
		t.Errorf("the held stage descriptor names %+v, want %+v", id, s.stageID)
	}
	if entries := (&rehEvTHeld{path: "the held stage", fd: int(s.stageFile.Fd())}).observe(t); len(entries) != 0 {
		t.Errorf("the stage is not empty after the call: %+v", entries)
	}
	if _, id := rehEvPrivTFstat(t, "the held observation root", int(s.source.root.Fd())); id != s.rootID {
		t.Errorf("the held observation root names %+v, want %+v", id, s.rootID)
	}
	return (&rehEvTHeld{path: "the held observation root", fd: int(s.source.root.Fd())}).observe(t)
}

// load calls readPrivateOriginal synchronously under the watchdog, with every watched directory observed before and
// after.
func (s *rehEvPrivTSourced) load(t *testing.T, source observationSource) (got privateOriginal, returned bool, err error) {
	t.Helper()
	held := s.fx.hold(t)
	before := rehEvTObserveAll(t, held)
	disarm := rehEvPrivTArm()
	returned = rehEvPrivTRecover(t, "readPrivateOriginal", func() { got, err = readPrivateOriginal(source) })
	disarm()
	if !returned {
		return got, false, nil
	}
	rehEvTUnchanged(t, before, rehEvTObserveAll(t, held))
	s.usable(t)
	return got, true, err
}

// verify calls verifyPrivate on the candidate, the row's revision and the real stage, synchronously under the
// watchdog, with standard output redirected to a private sink for the call alone, and requires the private
// refusal: status 1, exactly the refusal line on its standard error writer, nothing on standard output and no
// change to any watched directory. The sink lies outside every observed tree. Nothing reports while the output is
// redirected; the deferred restore runs even when the call panics.
func (s *rehEvPrivTSourced) verify(t *testing.T, source observationSource) {
	t.Helper()
	sink, err := os.CreateTemp(t.TempDir(), "stdout")
	if err != nil {
		t.Fatalf("create the standard output sink: %v", err)
	}
	defer func() { _ = sink.Close() }()
	held := s.fx.hold(t)
	before := rehEvTObserveAll(t, held)

	var (
		stderr                  bytes.Buffer
		status                  int
		panicked                any
		redirectErr, restoreErr error
	)
	saved, err := unix.Dup(1)
	if err != nil {
		t.Fatalf("save standard output: %v", err)
	}
	disarm := rehEvPrivTArm()
	called := func() (called bool) {
		defer func() {
			restoreErr = unix.Dup2(saved, 1)
			if v := recover(); v != nil {
				panicked, called = v, false
			}
		}()
		if redirectErr = unix.Dup2(int(sink.Fd()), 1); redirectErr != nil {
			return false
		}
		status = verifyPrivate(s.fx.evidence, rehEvTRevision, s.stage, source, &stderr)
		return true
	}()
	disarm()
	_ = unix.Close(saved)
	switch {
	case restoreErr != nil:
		t.Fatalf("restore standard output: %v", restoreErr)
	case redirectErr != nil:
		t.Fatalf("redirect standard output: %v", redirectErr)
	case panicked != nil:
		t.Errorf("verifyPrivate panicked: %v", panicked)
		return
	case !called:
		t.Fatalf("verifyPrivate was not called")
	}

	rehEvTUnchanged(t, before, rehEvTObserveAll(t, held))
	s.usable(t)
	if _, err := sink.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("rewind the standard output sink: %v", err)
	}
	stdout, err := io.ReadAll(io.LimitReader(sink, rehEvPrivTStdoutRead))
	if err != nil {
		t.Fatalf("read the standard output sink: %v", err)
	}
	if status != 1 {
		t.Errorf("verifyPrivate = %d, want 1", status)
	}
	if got := stderr.String(); got != rehEvPrivTRefusal {
		t.Errorf("verifyPrivate wrote %q to stderr, want exactly %q", got, rehEvPrivTRefusal)
	}
	if len(stdout) != 0 {
		t.Errorf("verifyPrivate wrote %q to stdout, want nothing", stdout)
	}
}

// rewrite replaces the bytes of the observation's original.json in place, keeping its inode, owner and mode.
func (s *rehEvPrivTSourced) rewrite(t *testing.T, data []byte) {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(s.observation, "original.json"), os.O_WRONLY|os.O_TRUNC|unix.O_NOFOLLOW, 0)
	if err != nil {
		t.Fatalf("open original.json: %v", err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		t.Fatalf("write original.json: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close original.json: %v", err)
	}
}

// rehEvPrivTChmod gives path exactly mode and fails the fixture when the file system did not keep it.
func rehEvPrivTChmod(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode() & (os.ModePerm | os.ModeSetuid | os.ModeSetgid | os.ModeSticky); got != mode {
		t.Fatalf("fixture fault: %s has mode %v after chmod, want %v", path, got, mode)
	}
}

func TestPrivateEvidenceRefusal(t *testing.T) {
	tests := map[string]struct {
		// change makes the one change of the row after the admission control. A change the fixture cannot make
		// fails the row as a fixture fault; no row is skipped or passed without its case.
		change func(t *testing.T, s *rehEvPrivTSourced, source *observationSource)
		// admit is set only for the row whose change must not affect admission.
		admit bool
	}{
		// Catches a loader that reaches the observation by a path or a remembered descriptor when it was handed
		// none; every other part of the context is unchanged.
		"error: only the observation root absent": {
			change: func(_ *testing.T, _ *rehEvPrivTSourced, source *observationSource) {
				source.root = nil
			},
		},
		// A gross input with no context at all, distinct from the one-fault row above.
		"error: the whole source zero": {
			change: func(_ *testing.T, _ *rehEvPrivTSourced, source *observationSource) {
				*source = observationSource{}
			},
		},
		"error: original.json removed": {
			change: func(t *testing.T, s *rehEvPrivTSourced, _ *observationSource) {
				if err := os.Remove(filepath.Join(s.observation, "original.json")); err != nil {
					t.Fatal(err)
				}
			},
		},
		"error: original.json holds a partial record": {
			change: func(t *testing.T, s *rehEvPrivTSourced, _ *observationSource) {
				s.rewrite(t, []byte(`{"schema":1`+"\n"))
			},
		},
		"error: the observation root at mode 0755": {
			change: func(t *testing.T, s *rehEvPrivTSourced, _ *observationSource) {
				rehEvPrivTChmod(t, s.observation, 0o755)
			},
		},
		"error: original.json at mode 0644": {
			change: func(t *testing.T, s *rehEvPrivTSourced, _ *observationSource) {
				rehEvPrivTChmod(t, filepath.Join(s.observation, "original.json"), 0o644)
			},
		},
		// The expected owner differs from the real owner of both the root and the record, so this row binds the
		// owner of the source as a whole; it cannot show which of the two was checked.
		"error: another expected observer uid": {
			change: func(_ *testing.T, _ *rehEvPrivTSourced, source *observationSource) {
				source.observerUID ^= 1
			},
		},
		"error: original.json a symlink to an identical record": {
			change: func(t *testing.T, s *rehEvPrivTSourced, _ *observationSource) {
				path := filepath.Join(s.observation, "original.json")
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(filepath.Join("..", filepath.Base(s.target)), path); err != nil {
					t.Fatalf("fixture fault: create the symlink: %v", err)
				}
			},
		},
		"error: original.json a second link of an identical record": {
			change: func(t *testing.T, s *rehEvPrivTSourced, _ *observationSource) {
				path := filepath.Join(s.observation, "original.json")
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				if err := os.Link(s.target, path); err != nil {
					t.Fatalf("fixture fault: create the hard link: %v", err)
				}
				var st unix.Stat_t
				if err := unix.Lstat(path, &st); err != nil {
					t.Fatal(err)
				}
				if st.Nlink != 2 {
					t.Fatalf("fixture fault: the linked original.json has %d links, want 2", st.Nlink)
				}
			},
		},
		// No writer is ever offered: a loader that opens the FIFO for reading and waits trips the watchdog.
		"error: original.json a FIFO": {
			change: func(t *testing.T, s *rehEvPrivTSourced, _ *observationSource) {
				path := filepath.Join(s.observation, "original.json")
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				if err := unix.Mkfifo(path, 0o600); err != nil {
					t.Fatalf("fixture fault: create the FIFO: %v", err)
				}
				rehEvPrivTChmod(t, path, 0o600)
			},
		},
		"error: another expected run": {
			change: func(_ *testing.T, _ *rehEvPrivTSourced, source *observationSource) {
				source.runID = 12345678902
			},
		},
		"error: another expected attempt": {
			change: func(_ *testing.T, _ *rehEvPrivTSourced, source *observationSource) {
				source.attempt = 3
			},
		},
		"error: another expected revision": {
			change: func(_ *testing.T, _ *rehEvPrivTSourced, source *observationSource) {
				source.revision = rehEvTOtherRevision
			},
		},
		"error: another expected recipe": {
			change: func(_ *testing.T, _ *rehEvPrivTSourced, source *observationSource) {
				source.recipeDigest = rehEvPrivTRecipeE
			},
		},
		// The expected stage names a real sibling directory on the same device, so only the inode differs.
		"error: the expected stage inode of a sibling stage": {
			change: func(t *testing.T, s *rehEvPrivTSourced, source *observationSource) {
				sibling := filepath.Join(s.fx.root, "stage-sibling")
				rehEvTMkdir(t, sibling, 0o700)
				s.fx.watch(sibling, nil)
				var st unix.Stat_t
				if err := unix.Lstat(sibling, &st); err != nil {
					t.Fatal(err)
				}
				id := rehEvPrivTIdentity{Dev: uint64(st.Dev), Ino: st.Ino}
				if id.Dev != source.stageDev || id.Ino == source.stageIno {
					t.Fatalf("fixture fault: the sibling stage %+v does not differ from %+v in the inode alone",
						id, rehEvPrivTIdentity{Dev: source.stageDev, Ino: source.stageIno})
				}
				source.stageIno = id.Ino
			},
		},
		// The record names another device for the same inode; the expected real stage identity is unchanged.
		"error: the record's stage device differs": {
			change: func(t *testing.T, s *rehEvPrivTSourced, _ *observationSource) {
				other := s.want
				other.StageDev ^= 1
				s.rewrite(t, rehEvPrivTEncode(other))
			},
		},
		// Catches a loader that reopens the observation by its path: the old name now holds a valid decoy that
		// differs only in its recipe, while the held descriptor still names the original root. Admission must
		// return the original record; the wrapper still refuses, because the observations are incomplete.
		"success: the held root renamed and its old name reused": {
			change: func(t *testing.T, s *rehEvPrivTSourced, _ *observationSource) {
				moved := filepath.Join(s.fx.root, "observation-moved")
				if err := os.Rename(s.observation, moved); err != nil {
					t.Fatal(err)
				}
				s.fx.watch(moved, map[string]int{"original.json": len(s.record)})
				decoy := s.want
				decoy.Recipe = rehEvPrivTRecipeE
				data := rehEvPrivTEncode(decoy)
				rehEvTMkdir(t, s.observation, 0o700)
				rehEvTCreate(t, s.observation, "original.json", data, 0o600)
				s.fx.watch(s.observation, map[string]int{"original.json": len(data)})
			},
			admit: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			s := rehEvPrivTNewSourced(t)

			// The admission control: the unchanged source is admitted with the exact record, and the wrapper still
			// refuses, because only the bootstrap record is present.
			got, ok, err := s.load(t, s.source)
			if !ok {
				return
			}
			if err != nil {
				t.Errorf("readPrivateOriginal refused the unchanged source: %v", err)
			}
			if diff := gocmp.Diff(s.want, got); diff != "" {
				t.Errorf("readPrivateOriginal on the unchanged source (-want +got):\n%s", diff)
			}
			// A failed control may have left something other than the fixture the test built (a link where the
			// record was, a changed mode); the row stops before it calls the unit again or touches a path.
			if t.Failed() {
				t.FailNow()
			}
			s.verify(t, s.source)
			if t.Failed() {
				t.FailNow()
			}

			source := s.source
			tt.change(t, s, &source)
			got, ok, err = s.load(t, source)
			if !ok {
				return
			}
			switch {
			case !tt.admit && err == nil:
				t.Errorf("readPrivateOriginal admitted the changed source as %+v, want an error", got)
			case tt.admit && err != nil:
				t.Errorf("readPrivateOriginal refused the held root: %v", err)
			case tt.admit:
				if diff := gocmp.Diff(s.want, got); diff != "" {
					t.Errorf("readPrivateOriginal through the held root (-want +got):\n%s", diff)
				}
			}
			s.verify(t, source)
			if tt.admit {
				// The held root still lists the original record by its identity, not the decoy.
				entries := s.usable(t)
				if len(entries) != 1 || entries[0].Name != "original.json" ||
					(rehEvPrivTIdentity{Dev: entries[0].Dev, Ino: entries[0].Ino}) != s.recordID {
					t.Errorf("the held root lists %+v, want only the original record %+v", entries, s.recordID)
				}
			}
		})
	}
}
