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

package wiring

import (
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

// Shared documents written over the shared file in place during a move.
const (
	// tbTMarker appears only inside the malformed document, so a diagnostic that echoes file content is caught.
	tbTMarker    = "TBTMARKERNOTECHOED"
	tbTMalformed = `{"env":{"` + tbTMarker + `":`
)

// tbTRewrite replaces the content of an entry of a held directory in place: it opens the entry for writing without
// following a link, requires the opened file to be the regular file want recorded, then truncates it and writes
// body through that descriptor, so the entry keeps its identity.
func tbTRewrite(t *testing.T, d wgTDir, name string, want amTState, body string) {
	t.Helper()
	fd, err := unix.Openat(d.fd, name, unix.O_WRONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open %s for rewriting: %v", d.file(name), err)
	}
	defer func() { _ = unix.Close(fd) }()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		t.Fatalf("stat opened %s: %v", d.file(name), err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || uint64(st.Dev) != want.Dev || st.Ino != want.Ino {
		t.Fatalf("%s is not the regular file recorded before (want dev %d ino %d)", d.file(name), want.Dev, want.Ino)
	}
	if err := unix.Ftruncate(fd, 0); err != nil {
		t.Fatalf("truncate %s: %v", d.file(name), err)
	}
	if n, err := unix.Pwrite(fd, []byte(body), 0); err != nil || n != len(body) {
		t.Fatalf("write %s: %d bytes, %v", d.file(name), n, err)
	}
}

// tbTParseDiagnostic fails the row unless err is the sanitized parse diagnostic for the shared file and does not
// echo the planted marker.
func tbTParseDiagnostic(t *testing.T, f *wgTFixture, err error) {
	t.Helper()
	prefix := "Could not read " + f.projectClaude.file(wgTShared) + ": "
	if err == nil || !strings.Contains(err.Error(), prefix) || strings.Contains(err.Error(), tbTMarker) {
		t.Errorf("SetupWiring() error = %v; want the parse diagnostic %q... without the file's content", err, prefix)
	}
}

// TestSetupWiringClassifiesAliasEvidenceAndChangedSource decides three branches of setup's decision. A user
// settings path that cannot be resolved to one regular file is unusable evidence, a terminal decline, and never
// a proven alias of the target; a proven alias and a protected destination keep their refusal. During a move, a
// shared file rewritten in place with bytes that do not parse is the sanitized parse diagnostic, while
// well-formed different bytes are a stale decline. No row changes a file mode, so every row also runs as root.
func TestSetupWiringClassifiesAliasEvidenceAndChangedSource(t *testing.T) {
	tests := map[string]struct {
		plant func(t *testing.T, f *wgTFixture)
		// watched and point name the report at which rewrite replaces the shared file in place; empty for none.
		watched string
		point   settingsWritePoint
		rewrite string
		check   func(t *testing.T, f *wgTFixture, before, intervened [3]amTState, got EditResult, err error, w *amTWatch)
	}{
		// Catches unusable evidence at the user path reported as the direct-alias error, or retried.
		"a directory at the user path over a local default is a decline, not an alias": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.create(t, wgTLocal, wgTWiredBody, 0o600)
				f.homeClaude.mkdir(t, wgTUser)
			},
			check: tbTTerminalDecline,
		},
		// Same, for a user path whose link loops (ELOOP when it is followed).
		"a looping user link over a local default is a decline, not an alias": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.create(t, wgTLocal, wgTWiredBody, 0o600)
				f.homeClaude.symlink(t, wgTUser, wgTUser)
			},
			check: tbTTerminalDecline,
		},
		// Same, for a user path whose link runs through a regular file (ENOTDIR when it is followed).
		"a user link through a regular file over a local default is a decline, not an alias": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.create(t, wgTLocal, wgTWiredBody, 0o600)
				f.homeClaude.symlink(t, filepath.Join(f.projectClaude.file(wgTLocal), "x"), wgTUser)
			},
			check: tbTTerminalDecline,
		},
		// Control: the user path names the same file as the local target (a hard link). The proven direct alias
		// keeps its error, so the decline rows cannot pass by declining every alias question.
		"a proven direct alias of the local target is still an error": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.homeClaude.create(t, wgTUser, wgTWiredBody, 0o600)
				if err := unix.Linkat(f.homeClaude.fd, wgTUser, f.projectClaude.fd, wgTLocal, 0); err != nil {
					t.Fatalf("link the local name to the user file: %v", err)
				}
			},
			check: tbTRefused,
		},
		// Control: the user path is a dangling link to the missing local target, a protected destination that a
		// fresh write must still refuse.
		"a protected local destination named by the user path is still refused": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.homeClaude.symlink(t, f.projectClaude.file(wgTLocal), wgTUser)
			},
			check: tbTRefused,
		},
		// Catches a copy edit that declines on the changed bytes of the same shared file without parsing them.
		"a shared file rewritten malformed before the copy's snapshot is the parse diagnostic": {
			plant: tbTMovePlant, watched: "local", point: beforeSettingsSnapshot, rewrite: tbTMalformed,
			check: func(t *testing.T, f *wgTFixture, _, intervened [3]amTState, _ EditResult, err error, w *amTWatch) {
				tbTParseDiagnostic(t, f, err)
				if arTEditedAfter(w.seen, w.file) {
					t.Errorf("an after-edit report was made for %s; the copy's edit must stop on the malformed source", w.file)
				}
				uiTSame(t, f, intervened, "local", "shared", "user")
			},
		},
		// Control: well-formed different bytes on the same shared file at the copy's edit are a stale decline.
		"a shared file rewritten well-formed before the copy's snapshot is a decline": {
			plant: tbTMovePlant, watched: "local", point: beforeSettingsSnapshot, rewrite: amTForeignDoc,
			check: tbTStale,
		},
		// Catches a copy final check that declines on the changed bytes of the same shared file without parsing
		// them, or one that does not look at the shared bytes at all and publishes the copy.
		"a shared file rewritten malformed after the copy's edit is the parse diagnostic": {
			plant: tbTMovePlant, watched: "local", point: afterSettingsEdit, rewrite: tbTMalformed,
			check: func(t *testing.T, f *wgTFixture, _, intervened [3]amTState, _ EditResult, err error, _ *amTWatch) {
				tbTParseDiagnostic(t, f, err)
				uiTSame(t, f, intervened, "local", "shared", "user")
			},
		},
		// Control: well-formed different bytes on the same shared file at the copy's final check are a stale
		// decline.
		"a shared file rewritten well-formed after the copy's edit is a decline": {
			plant: tbTMovePlant, watched: "local", point: afterSettingsEdit, rewrite: amTForeignDoc,
			check: tbTStale,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := wgTNewFixture(t, false)
			tt.plant(t, f)
			roles := amTRoles(f)
			var before, intervened [3]amTState
			for i, r := range roles {
				before[i] = uiTState(t, r)
			}
			// Without a rewrite the watch only counts the local writer's snapshots, so a retried decision shows.
			watch := &amTWatch{file: roles[0].dir.file(roles[0].entry), point: beforeSettingsSnapshot, intervene: func(*testing.T) {}}
			if tt.watched != "" {
				watch.point = tt.point
				watch.intervene = func(t *testing.T) {
					tbTRewrite(t, roles[1].dir, roles[1].entry, before[1], tt.rewrite)
					for i, r := range roles {
						intervened[i] = uiTState(t, r)
					}
				}
			}
			f.store.observeSettingsWrite = watch.observer(t)
			var got EditResult
			err := wgTCall(t, func() (err error) {
				got, err = f.store.SetupWiring()
				return err
			})
			t.Logf("SetupWiring() = %+v, %v; points reported: %+v", got, err, watch.seen)
			if tt.watched != "" && watch.hits != 1 {
				t.Fatalf("point %d of %s was reported %d times; the row needs exactly one report to intervene at", tt.point, watch.file, watch.hits)
			}
			tt.check(t, f, before, intervened, got, err, watch)
		})
	}
}

// tbTMovePlant is a move's starting state: a shared default with the discovery key, no local and no user file.
func tbTMovePlant(t *testing.T, f *wgTFixture) {
	f.projectClaude.create(t, wgTShared, amTSharedDefault, 0o600)
}

// tbTTerminalDecline is unusable evidence: no error, no receipt, nothing changed, and at most one snapshot of the
// local target, so the decline was not retried as ordinary absence or as a changed decision.
func tbTTerminalDecline(t *testing.T, f *wgTFixture, before, _ [3]amTState, got EditResult, err error, w *amTWatch) {
	t.Helper()
	uiTDeclined(t, f, before, got, err)
	if w.hits > 1 {
		t.Errorf("the local target was snapshotted %d times; a terminal decline is not retried", w.hits)
	}
}

// tbTRefused is a kept refusal: an error, and nothing changed.
func tbTRefused(t *testing.T, f *wgTFixture, before, _ [3]amTState, _ EditResult, err error, _ *amTWatch) {
	t.Helper()
	if err == nil {
		t.Error("SetupWiring() error = nil; want the established refusal")
	}
	uiTSame(t, f, before, "local", "shared", "user")
}

// tbTStale is a move that declines because its source changed: no error and nothing published after the change.
func tbTStale(t *testing.T, f *wgTFixture, _, intervened [3]amTState, _ EditResult, err error, _ *amTWatch) {
	t.Helper()
	if err != nil {
		t.Errorf("SetupWiring() error = %v; want a stale decline without an error", err)
	}
	uiTSame(t, f, intervened, "local", "shared", "user")
}
