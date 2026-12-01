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
	"errors"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// Documents the input rows plant besides those of the move rows.
const (
	uiTLocalKeep  = `{"env":{"LOCAL_KEEP":"yes"}}` + "\n"
	uiTSharedKeep = `{"env":{"SHARED_KEEP":"yes"}}` + "\n"
	// uiTMarker appears only inside the malformed document, so a diagnostic that echoes file content is caught.
	uiTMarker       = "UITMARKERNOTECHOED"
	uiTMalformed    = `{"env":{"` + uiTMarker + `":"x",`
	uiTNumberURLDoc = `{"env":{"ANTHROPIC_BASE_URL":42}}` + "\n"
)

// uiTState is amTRole.state that also accepts a directory in the entry's place, recorded by its identity alone.
func uiTState(t *testing.T, r amTRole) amTState {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Fstatat(r.dir.fd, r.entry, &st, unix.AT_SYMLINK_NOFOLLOW); err == nil && st.Mode&unix.S_IFMT == unix.S_IFDIR {
		return amTState{Dev: uint64(st.Dev), Ino: st.Ino, Data: "<directory>"}
	}
	return r.state(t)
}

// uiTSame fails the row unless each named role still is what before recorded, identity included.
func uiTSame(t *testing.T, f *wgTFixture, before [3]amTState, names ...string) {
	t.Helper()
	for i, r := range amTRoles(f) {
		for _, name := range names {
			if r.name == name {
				if diff := gocmp.Diff(before[i], uiTState(t, r)); diff != "" {
					t.Errorf("%s settings %s changed (-want +got):\n%s", r.name, r.dir.file(r.entry), diff)
				}
			}
		}
	}
}

// uiTDenied is the expectation of a read that failed: an error wrapping EACCES and no file changed.
func uiTDenied(t *testing.T, f *wgTFixture, before [3]amTState, _ EditResult, err error) {
	t.Helper()
	if !errors.Is(err, unix.EACCES) {
		t.Errorf("SetupWiring() error = %v; want an error wrapping EACCES", err)
	}
	uiTSame(t, f, before, "local", "shared", "user")
}

// uiTDeclined is the expectation of an input not usable as evidence: no error, no receipt and no file changed.
func uiTDeclined(t *testing.T, f *wgTFixture, before [3]amTState, got EditResult, err error) {
	t.Helper()
	if err != nil {
		t.Errorf("SetupWiring() error = %v; want a decline without an error", err)
	}
	if diff := gocmp.Diff(EditResult{}, got); diff != "" {
		t.Errorf("SetupWiring() returned a receipt for a decline (-want +got):\n%s", diff)
	}
	uiTSame(t, f, before, "local", "shared", "user")
}

// TestSetupWiringDecidesOnlyFromReadableInputs decides how setup treats a settings file it reads to decide or to
// authorize: a file whose fresh open fails is an error wrapping the cause, also when the failure appears between
// the first decision and a later check; an entry that cannot be resolved to one regular file is a decline without
// an error or a receipt; a document that cannot be parsed is the package's sanitized parse diagnostic. No such
// input lets a write be published.
func TestSetupWiringDecidesOnlyFromReadableInputs(t *testing.T) {
	tests := map[string]struct {
		plant func(t *testing.T, f *wgTFixture)
		// deny names the role whose fresh opens fail; empty for none.
		deny string
		// watched and point name the report at which deny takes effect; an empty watched denies before the call.
		watched string
		point   settingsWritePoint
		check   func(t *testing.T, f *wgTFixture, before [3]amTState, got EditResult, err error)
	}{
		// Fresh open relied on: the copy's final check opening the user file. Catches a final check that declines
		// before reading the user file because the existing local target's alias check folded the failure.
		"an unreadable user file at the copy's final check over an existing local file is an error": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.create(t, wgTShared, amTSharedDefault, 0o600)
				f.projectClaude.create(t, wgTLocal, uiTLocalKeep, 0o600)
				f.homeClaude.create(t, wgTUser, arTPersonalDoc, 0o600)
			},
			deny: "user", watched: "local", point: afterSettingsEdit, check: uiTDenied,
		},
		// Fresh open relied on: the first decision opening the shared file. Catches a resolver that takes the
		// unreadable shared file for no document and wires the project as though nothing were defined.
		"an unreadable shared file with no process or local definition is an error, not a fresh wiring": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.create(t, wgTShared, amTForeignDoc, 0o600)
			},
			deny: "shared", check: uiTDenied,
		},
		// Fresh open relied on: the first decision opening the shared file. Catches a refresh of the user default
		// that an unreadable higher-precedence file may shadow.
		"an unreadable higher-precedence file is an error, not a refresh of the user default": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.create(t, wgTShared, amTForeignDoc, 0o600)
				f.homeClaude.create(t, wgTUser, wgTWiredBody, 0o600)
			},
			deny: "shared", check: uiTDenied,
		},
		// Fresh open relied on: the fresh write's edit-time re-resolution opening the shared file. Catches a strict
		// first decision followed by a lenient recheck at the edit.
		"fresh wiring: shared made unreadable before the local snapshot is an error": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.create(t, wgTShared, uiTSharedKeep, 0o600)
			},
			deny: "shared", watched: "local", point: beforeSettingsSnapshot, check: uiTDenied,
		},
		// Fresh open relied on: the fresh write's final-check re-resolution opening the user file. Catches a strict
		// first decision followed by a lenient recheck at the final check.
		"fresh wiring: user made unreadable after the local edit is an error": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.homeClaude.create(t, wgTUser, arTPersonalDoc, 0o600)
			},
			deny: "user", watched: "local", point: afterSettingsEdit, check: uiTDenied,
		},
		// Fresh open relied on: the refresh's edit-time re-resolution opening the shared file.
		"refresh: shared made unreadable before the user snapshot is an error": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.create(t, wgTShared, uiTSharedKeep, 0o600)
				f.homeClaude.create(t, wgTUser, wgTWiredBody, 0o600)
			},
			deny: "shared", watched: "user", point: beforeSettingsSnapshot, check: uiTDenied,
		},
		// Fresh open relied on: the refresh's final-check re-resolution opening the local file.
		"refresh: local made unreadable after the user edit is an error": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.create(t, wgTLocal, uiTLocalKeep, 0o600)
				f.homeClaude.create(t, wgTUser, wgTWiredBody, 0o600)
			},
			deny: "local", watched: "user", point: afterSettingsEdit, check: uiTDenied,
		},
		// Catches a resolver that takes a link chain that does not resolve (ELOOP) for no document.
		"a shared link chain that does not resolve is a decline without a receipt": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.symlink(t, wgTShared, wgTShared)
			},
			check: uiTDeclined,
		},
		// Catches a resolver that takes an entry that is not a regular file for no document, or reports its read
		// failure as an error.
		"a directory in the shared file's place is a decline without a receipt": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.mkdir(t, wgTShared)
			},
			check: uiTDeclined,
		},
		// Catches a malformed precedence document taken for no document, or a diagnostic that echoes its content.
		"a malformed shared document is the sanitized parse diagnostic": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.create(t, wgTShared, uiTMalformed, 0o600)
			},
			check: func(t *testing.T, f *wgTFixture, before [3]amTState, _ EditResult, err error) {
				prefix := "Could not read " + f.projectClaude.file(wgTShared) + ": "
				if err == nil || !strings.Contains(err.Error(), prefix) || strings.Contains(err.Error(), uiTMarker) {
					t.Errorf("SetupWiring() error = %v; want the parse diagnostic %q... without the file's content", err, prefix)
				}
				uiTSame(t, f, before, "local", "shared", "user")
			},
		},
		// Control for the malformed row: a valid document whose URL is not a string is no definition, as the
		// frozen non-string row says, so the project is wired in its local file.
		"a valid shared document whose URL is not a string is no definition": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.create(t, wgTShared, uiTNumberURLDoc, 0o600)
			},
			check: func(t *testing.T, f *wgTFixture, before [3]amTState, _ EditResult, err error) {
				if err != nil {
					t.Errorf("SetupWiring() error = %v, want none", err)
				}
				uiTSame(t, f, before, "shared", "user")
				local := uiTState(t, amTRoles(f)[0])
				env, _ := wgTDecode(t, local.Data)["env"].(map[string]any)
				if diff := gocmp.Diff(any("http://127.0.0.1:49123"), env["ANTHROPIC_BASE_URL"]); diff != "" {
					t.Errorf("local ANTHROPIC_BASE_URL (-want +got):\n%s", diff)
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := wgTNewFixture(t, false)
			if tt.deny != "" && !arTUnreadable(t, f.root) {
				t.Log("not decided on this system: a mode that forbids reading does not stop this process from reading, so no fresh open can be made to fail")
				return
			}
			tt.plant(t, f)
			roles := amTRoles(f)
			var before [3]amTState
			for i, r := range roles {
				before[i] = uiTState(t, r)
			}
			var dep amTRole
			for _, r := range roles {
				if r.name == tt.deny {
					dep = r
				}
			}
			restore := func() {}
			var watch *amTWatch
			switch {
			case tt.deny != "" && tt.watched == "":
				restore = arTDeny(t, dep.dir, dep.entry, dep.state(t))
			case tt.deny != "":
				for _, r := range roles {
					if r.name == tt.watched {
						watch = &amTWatch{file: r.dir.file(r.entry), point: tt.point}
					}
				}
				watch.intervene = func(t *testing.T) { restore = arTDeny(t, dep.dir, dep.entry, dep.state(t)) }
				f.store.observeSettingsWrite = watch.observer(t)
			}
			var got EditResult
			err := wgTCall(t, func() (err error) {
				got, err = f.store.SetupWiring()
				return err
			})
			restore()
			t.Logf("SetupWiring() = %+v, %v", got, err)
			if watch != nil {
				t.Logf("points reported: %+v", watch.seen)
				if watch.hits != 1 {
					t.Fatalf("point %d of %s was reported %d times; the row needs exactly one report to intervene at", tt.point, watch.file, watch.hits)
				}
				if tt.point == beforeSettingsSnapshot && arTEditedAfter(watch.seen, watch.file) {
					t.Errorf("an after-edit report was made for %s; the read at the edit must fail before the edit produces bytes", watch.file)
				}
			}
			tt.check(t, f, before, got, err)
		})
	}
}
