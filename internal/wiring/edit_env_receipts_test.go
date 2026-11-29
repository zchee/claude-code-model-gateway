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

package wiring_test

import (
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/wiring"
)

// editEnvTReadCap bounds a read of a settings file the unit rewrote, whose exact length the row does not fix.
const editEnvTReadCap = 64 << 10

// editEnvTFixture is one sandboxed project and home. The two roots are opened on the .claude directories the
// fixture creates before the unit runs, so every observation after the call is made relative to those
// directories and never through a path the unit could have replaced.
type editEnvTFixture struct {
	fixture
	projectDir, homeDir *os.Root
}

// editEnvTRole names a settings file by its role; receipts in the table name roles, never paths.
type editEnvTRole int

const (
	editEnvTLocal editEnvTRole = iota
	editEnvTShared
	editEnvTUser
)

// editEnvTReceipt is an expected receipt written with a role instead of a path.
type editEnvTReceipt struct {
	role    editEnvTRole
	changed bool
	pins    []string
}

func editEnvTSandbox(t *testing.T) *editEnvTFixture {
	t.Helper()
	f := &editEnvTFixture{fixture: sandbox(t)}
	f.Pins = wiring.Pins{
		Current: []wiring.Entry{
			{Key: "ANTHROPIC_DEFAULT_OPUS_MODEL", Value: "claude-opus-5-5[1m]"},
			{Key: "ANTHROPIC_DEFAULT_SONNET_MODEL", Value: "claude-sonnet-5-5[1m]"},
		},
		Owned: map[string][]string{
			"ANTHROPIC_DEFAULT_OPUS_MODEL":   {"claude-opus-5-5[1m]"},
			"ANTHROPIC_DEFAULT_SONNET_MODEL": {"claude-sonnet-5-5[1m]"},
		},
	}
	for _, dir := range []string{filepath.Dir(f.local), filepath.Dir(f.user)} {
		check(t, os.MkdirAll(dir, 0o700))
	}
	var err error
	f.projectDir, err = os.OpenRoot(filepath.Dir(f.local))
	check(t, err)
	t.Cleanup(func() { check(t, f.projectDir.Close()) })
	f.homeDir, err = os.OpenRoot(filepath.Dir(f.user))
	check(t, err)
	t.Cleanup(func() { check(t, f.homeDir.Close()) })
	return f
}

// path returns the absolute path the unit uses for a role.
func (f *editEnvTFixture) path(role editEnvTRole) string {
	switch role {
	case editEnvTLocal:
		return f.local
	case editEnvTShared:
		return f.shared
	}
	return f.user
}

// at returns the held directory and the file name for a role.
func (f *editEnvTFixture) at(role editEnvTRole) (*os.Root, string) {
	switch role {
	case editEnvTLocal:
		return f.projectDir, filepath.Base(f.local)
	case editEnvTShared:
		return f.projectDir, filepath.Base(f.shared)
	}
	return f.homeDir, filepath.Base(f.user)
}

// write creates a settings file the fixture owns, before the unit runs or from inside a replacement seam.
func (f *editEnvTFixture) write(t *testing.T, role editEnvTRole, content string) {
	t.Helper()
	dir, name := f.at(role)
	check(t, dir.WriteFile(name, []byte(content), 0o600))
}

// readErr returns a role's bytes and whether the file exists. Only "no such file" proves absence; the file must
// be a regular file whose identity does not change between the lookup and the open, and the read stops one
// byte past limit so an oversized file is an error instead of being read whole. It never fails the row itself,
// so a replacement seam can call it while the unit is running.
func (f *editEnvTFixture) readErr(role editEnvTRole, limit int) ([]byte, bool, error) {
	dir, name := f.at(role)
	info, err := dir.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if !info.Mode().IsRegular() {
		return nil, false, fmt.Errorf("%s is not a regular file: %v", f.path(role), info.Mode())
	}
	file, err := dir.Open(name)
	if err != nil {
		return nil, false, err
	}
	defer file.Close() //nolint:errcheck // A read-only descriptor; its close error carries nothing the row checks.
	opened, err := file.Stat()
	if err != nil {
		return nil, false, err
	}
	if !os.SameFile(info, opened) {
		return nil, false, fmt.Errorf("%s changed identity between lookup and open", f.path(role))
	}
	data, err := io.ReadAll(io.LimitReader(file, int64(limit)+1))
	if err != nil {
		return nil, false, err
	}
	if len(data) > limit {
		return nil, false, fmt.Errorf("%s is longer than the %d bytes this row allows", f.path(role), limit)
	}
	return data, true, nil
}

func (f *editEnvTFixture) read(t *testing.T, role editEnvTRole, limit int) ([]byte, bool) {
	t.Helper()
	data, ok, err := f.readErr(role, limit)
	check(t, err)
	return data, ok
}

// unchanged fails the row unless a role still holds exactly the bytes the fixture wrote.
func (f *editEnvTFixture) unchanged(t *testing.T, role editEnvTRole, want string) {
	t.Helper()
	got, ok := f.read(t, role, len(want))
	if !ok {
		t.Fatalf("%s was removed; want it untouched", f.path(role))
	}
	if diff := gocmp.Diff(want, string(got)); diff != "" {
		t.Fatalf("%s changed (-want +got):\n%s", f.path(role), diff)
	}
}

// missing fails the row unless a role is absent ("no such file").
func (f *editEnvTFixture) missing(t *testing.T, role editEnvTRole) {
	t.Helper()
	if _, ok := f.read(t, role, editEnvTReadCap); ok {
		t.Fatalf("%s exists; want it absent", f.path(role))
	}
}

// identity returns the lookup information of a role, which must exist as a regular file.
func (f *editEnvTFixture) identity(t *testing.T, role editEnvTRole) fs.FileInfo {
	t.Helper()
	dir, name := f.at(role)
	info, err := dir.Lstat(name)
	check(t, err)
	if !info.Mode().IsRegular() {
		t.Fatalf("%s is not a regular file: %v", f.path(role), info.Mode())
	}
	return info
}

// sameAs fails the row unless every role still names the file that before identified.
func (f *editEnvTFixture) sameAs(t *testing.T, before fs.FileInfo, roles ...editEnvTRole) {
	t.Helper()
	for _, role := range roles {
		if !os.SameFile(before, f.identity(t, role)) {
			t.Fatalf("%s no longer names the file it named before the call", f.path(role))
		}
	}
}

// envErr decodes the env object of a role that the unit may have rewritten, without failing the row.
func (f *editEnvTFixture) envErr(role editEnvTRole) (map[string]any, error) {
	data, ok, err := f.readErr(role, editEnvTReadCap)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("%s is absent", f.path(role))
	}
	var doc struct {
		Env map[string]any `json:"env"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("%s: %w", f.path(role), err)
	}
	return doc.Env, nil
}

func (f *editEnvTFixture) envOf(t *testing.T, role editEnvTRole) map[string]any {
	t.Helper()
	env, err := f.envErr(role)
	check(t, err)
	return env
}

// localCleaned reports an error unless the local file exists and holds neither owned entry the rows seed in
// it (editEnvTOwned).
func (f *editEnvTFixture) localCleaned() error {
	env, err := f.envErr(editEnvTLocal)
	if err != nil {
		return err
	}
	for _, key := range []string{"ANTHROPIC_BASE_URL", "CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY"} {
		if got, ok := env[key]; ok {
			return fmt.Errorf("the local removal is not in place: %s is %v", key, got)
		}
	}
	return nil
}

// localHoldsCopy reports an error unless the local file holds both owned entries copied from the shared file.
func (f *editEnvTFixture) localHoldsCopy() error {
	env, err := f.envErr(editEnvTLocal)
	if err != nil {
		return err
	}
	want := map[string]any{"ANTHROPIC_BASE_URL": "http://127.0.0.1:49123", "CLAUDE_CODE_MAX_OUTPUT_TOKENS": "64000"}
	for key, value := range want {
		if env[key] != value {
			return fmt.Errorf("the migrated local copy is incomplete: %s is %v, want %v", key, env[key], value)
		}
	}
	return nil
}

// receipts turns role-based expectations into the values EditEnv returns.
func (f *editEnvTFixture) receipts(want []editEnvTReceipt) []wiring.EditResult {
	out := make([]wiring.EditResult, 0, len(want))
	for _, r := range want {
		out = append(out, wiring.EditResult{File: f.path(r.role), Changed: r.changed, PreservedPins: r.pins})
	}
	return out
}

// editEnvTCall runs EditEnv and fails only the calling row when it panics, so the rows of this table fail one by
// one on a declaration while every other test of the package still runs.
func editEnvTCall(t *testing.T, s wiring.Store, scope string, remove bool) (got []wiring.EditResult, err error) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("EditEnv(%q, %v) panicked: %v", scope, remove, r)
		}
	}()
	return s.EditEnv(scope, remove)
}

// Settings documents the rows write. The port is the sandbox's CODEX_GATEWAY_PORT, so the base URL is owned.
const (
	editEnvTOwned        = `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:49123","CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY":"1"}}`
	editEnvTOwnedUser    = `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:49123","ENABLE_TOOL_SEARCH":"true","USER_UNRELATED":"keep-user"}}`
	editEnvTOwnedShared  = `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:49123","CLAUDE_CODE_MAX_OUTPUT_TOKENS":"64000","SHARED_UNRELATED":"keep-shared"}}`
	editEnvTUnrelated    = `{"env":{"PERSONAL_SETTING":"keep-me"}}`
	editEnvTPersonalPins = `{"env":{"ANTHROPIC_DEFAULT_SONNET_MODEL":"my-sonnet","ANTHROPIC_DEFAULT_OPUS_MODEL":"my-opus","ANTHROPIC_BASE_URL":"http://127.0.0.1:49123"}}`
	// editEnvTMixedLocal holds a personal opus pin beside an owned sonnet pin; editEnvTMixedShared holds a
	// personal sonnet pin and no opus pin, so each target preserves a different key.
	editEnvTMixedLocal  = `{"env":{"ANTHROPIC_DEFAULT_OPUS_MODEL":"my-opus","ANTHROPIC_DEFAULT_SONNET_MODEL":"claude-sonnet-5-5[1m]","ANTHROPIC_BASE_URL":"http://127.0.0.1:49123"}}`
	editEnvTMixedShared = `{"env":{"ANTHROPIC_DEFAULT_SONNET_MODEL":"my-sonnet","ANTHROPIC_BASE_URL":"http://127.0.0.1:49123"}}`
)

func TestEditEnvReceipts(t *testing.T) {
	tests := map[string]struct {
		scope  string
		remove bool
		// setup writes the row's files and may install a replacement seam; the returned function, when not nil,
		// checks the files after the call.
		setup   func(t *testing.T, f *editEnvTFixture) func(t *testing.T)
		want    []editEnvTReceipt
		wantErr bool
		// errNames, when set, is the role whose path the error must name.
		errNames *editEnvTRole
		// diskOnly marks a row that decides only its file witnesses; its receipts are logged, not compared.
		diskOnly bool
	}{
		// Catches an implementation that reports the user file, or an absent shared file, for a project write.
		"success: project write lists the local target alone": {
			scope: "project",
			setup: func(*testing.T, *editEnvTFixture) func(*testing.T) { return nil },
			want:  []editEnvTReceipt{{role: editEnvTLocal, changed: true}},
		},
		// Catches an implementation that omits the direct receipt of an explicit write that changes no byte, or
		// reports such a write as changed.
		"success: repeated project write lists the local target unchanged": {
			scope: "project",
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				check(t, f.WriteEnv("project", "default", false))
				return nil
			},
			want: []editEnvTReceipt{{role: editEnvTLocal}},
		},
		// Catches an implementation that lists the shared file it migrated before the direct assignment. The
		// file check proves the migration happened: the owned URL left the shared file and its unrelated key
		// stayed.
		"success: project write omits the preparatory migration of the shared file": {
			scope: "project",
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTShared, editEnvTOwnedShared)
				return func(t *testing.T) {
					env := f.envOf(t, editEnvTShared)
					if got, ok := env["ANTHROPIC_BASE_URL"]; ok {
						t.Fatalf("the migration did not happen: the shared file still holds ANTHROPIC_BASE_URL %v", got)
					}
					if got := env["SHARED_UNRELATED"]; got != "keep-shared" {
						t.Fatalf("the shared file lost its unrelated key: SHARED_UNRELATED is %v", got)
					}
				}
			},
			want: []editEnvTReceipt{{role: editEnvTLocal, changed: true}},
		},
		// Catches an implementation that lists a project file for a user-scoped write.
		"success: user write lists the user target alone": {
			scope: "user",
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTLocal, editEnvTOwned)
				return nil
			},
			want: []editEnvTReceipt{{role: editEnvTUser, changed: true}},
		},
		// Catches an implementation that also cleans, or lists, the project files during a user-scoped removal.
		"success: user removal lists the user target alone": {
			scope:  "user",
			remove: true,
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTUser, editEnvTOwnedUser)
				f.write(t, editEnvTLocal, editEnvTOwned)
				f.write(t, editEnvTShared, editEnvTOwnedShared)
				return func(t *testing.T) {
					f.unchanged(t, editEnvTLocal, editEnvTOwned)
					f.unchanged(t, editEnvTShared, editEnvTOwnedShared)
				}
			},
			want: []editEnvTReceipt{{role: editEnvTUser, changed: true}},
		},
		// Catches an implementation that omits an absent direct user target, or creates it.
		"success: user removal lists an absent user target unchanged": {
			scope:  "user",
			remove: true,
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				return func(t *testing.T) { f.missing(t, editEnvTUser) }
			},
			want: []editEnvTReceipt{{role: editEnvTUser}},
		},
		// Catches an implementation that orders receipts by path, which puts settings.json before
		// settings.local.json, instead of direct local then secondary shared.
		"success: project removal lists local then shared": {
			scope:  "project",
			remove: true,
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTLocal, editEnvTOwned)
				f.write(t, editEnvTShared, editEnvTOwnedShared)
				return nil
			},
			want: []editEnvTReceipt{{role: editEnvTLocal, changed: true}, {role: editEnvTShared, changed: true}},
		},
		// Catches an implementation that omits an absent direct local target, or creates it, while it removes
		// the gateway's entries from the shared file.
		"success: project removal lists an absent local target unchanged before the shared target": {
			scope:  "project",
			remove: true,
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTShared, editEnvTOwnedShared)
				return func(t *testing.T) {
					f.missing(t, editEnvTLocal)
					env := f.envOf(t, editEnvTShared)
					for _, key := range []string{"ANTHROPIC_BASE_URL", "CLAUDE_CODE_MAX_OUTPUT_TOKENS"} {
						if got, ok := env[key]; ok {
							t.Fatalf("the shared removal did not happen: %s is %v", key, got)
						}
					}
					if got := env["SHARED_UNRELATED"]; got != "keep-shared" {
						t.Fatalf("the shared file lost its unrelated key: SHARED_UNRELATED is %v", got)
					}
				}
			},
			want: []editEnvTReceipt{{role: editEnvTLocal}, {role: editEnvTShared, changed: true}},
		},
		// Catches an implementation that lists an absent secondary file as an unchanged receipt.
		"success: project removal omits an absent shared target": {
			scope:  "project",
			remove: true,
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTLocal, editEnvTOwned)
				return nil
			},
			want: []editEnvTReceipt{{role: editEnvTLocal, changed: true}},
		},
		// Catches an implementation that lists a secondary file it skipped because it is the user settings file.
		// The file checks show the skip was real: both names still refer to the same untouched file.
		"success: project removal omits a shared target that is the user file": {
			scope:  "project",
			remove: true,
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTLocal, editEnvTOwned)
				f.write(t, editEnvTUser, editEnvTOwnedUser)
				check(t, os.Link(f.user, f.shared))
				before := f.identity(t, editEnvTUser)
				return func(t *testing.T) {
					f.sameAs(t, before, editEnvTUser, editEnvTShared)
					f.unchanged(t, editEnvTUser, editEnvTOwnedUser)
					f.unchanged(t, editEnvTShared, editEnvTOwnedUser)
				}
			},
			want: []editEnvTReceipt{{role: editEnvTLocal, changed: true}},
		},
		// Catches an implementation that drops an inspected secondary file holding nothing the gateway owns,
		// instead of listing it as unchanged; the file check shows it was indeed left untouched.
		"success: project removal lists an untouched shared target as unchanged": {
			scope:  "project",
			remove: true,
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTLocal, editEnvTOwned)
				f.write(t, editEnvTShared, editEnvTUnrelated)
				return func(t *testing.T) { f.unchanged(t, editEnvTShared, editEnvTUnrelated) }
			},
			want: []editEnvTReceipt{{role: editEnvTLocal, changed: true}, {role: editEnvTShared}},
		},
		// Catches an implementation that reports every inspected removal target as changed.
		"success: no-op removal reports the local target unchanged": {
			scope:  "project",
			remove: true,
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTLocal, editEnvTUnrelated)
				return nil
			},
			want: []editEnvTReceipt{{role: editEnvTLocal}},
		},
		// Catches an implementation that lists preserved pins in document order instead of pin order.
		"success: preserved pins follow pin order": {
			scope:  "project",
			remove: true,
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTLocal, editEnvTPersonalPins)
				return nil
			},
			want: []editEnvTReceipt{{role: editEnvTLocal, changed: true, pins: []string{"ANTHROPIC_DEFAULT_OPUS_MODEL", "ANTHROPIC_DEFAULT_SONNET_MODEL"}}},
		},
		// Catches an implementation that returns every pin key the target held before the removal, including an
		// owned pin it removed, or that collects preserved pins for the local target only.
		"success: preserved pins are each target's own personal pins": {
			scope:  "project",
			remove: true,
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTLocal, editEnvTMixedLocal)
				f.write(t, editEnvTShared, editEnvTMixedShared)
				return nil
			},
			want: []editEnvTReceipt{
				{role: editEnvTLocal, changed: true, pins: []string{"ANTHROPIC_DEFAULT_OPUS_MODEL"}},
				{role: editEnvTShared, changed: true, pins: []string{"ANTHROPIC_DEFAULT_SONNET_MODEL"}},
			},
		},
		// Catches an implementation that derives Changed from a comparison of the whole file before and after
		// the operation instead of from the edit it made: the local file starts with the owned URL, and just
		// before the unit's edit runs another writer replaces it with unrelated bytes, so the unit's own edit
		// changes nothing while the file as a whole did change. The row fails unless that seam ran.
		"success: changed comes from the edit, not from a second read": {
			scope:  "project",
			remove: true,
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTLocal, editEnvTOwned)
				var raced error
				ran := false
				f.Replace = func(file string, edit func([]byte) ([]byte, error)) error {
					if filepath.Clean(file) == filepath.Clean(f.local) && !ran {
						ran = true
						dir, name := f.at(editEnvTLocal)
						raced = dir.WriteFile(name, []byte(editEnvTUnrelated), 0o600)
					}
					return atomicfile.ReplaceSettings(file, edit)
				}
				return func(t *testing.T) {
					if !ran {
						t.Fatal("interleaving not reached: the local file was never offered for replacement")
					}
					check(t, raced)
					f.unchanged(t, editEnvTLocal, editEnvTUnrelated)
				}
			},
			want: []editEnvTReceipt{{role: editEnvTLocal}},
		},
		// Catches an implementation that discards the verified local receipt when the later shared removal
		// fails.
		"error: failed shared removal returns the verified local receipt": {
			scope:  "project",
			remove: true,
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTLocal, editEnvTOwned)
				f.write(t, editEnvTShared, editEnvTOwnedShared)
				return editEnvTFailShared(f, f.localCleaned, nil)
			},
			want:    []editEnvTReceipt{{role: editEnvTLocal, changed: true}},
			wantErr: true,
		},
		// Catches an implementation that rolls the committed local removal back when the later shared removal
		// fails.
		"error: failed shared removal keeps the local removal": {
			scope:  "project",
			remove: true,
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTLocal, editEnvTOwned)
				f.write(t, editEnvTShared, editEnvTOwnedShared)
				return editEnvTFailShared(f, f.localCleaned, func(t *testing.T) {
					check(t, f.localCleaned())
					f.unchanged(t, editEnvTShared, editEnvTOwnedShared)
				})
			},
			wantErr:  true,
			diskOnly: true,
		},
		// Catches an implementation that lists a direct removal target before its readback is verified: the
		// replacement runs the unit's edit and then keeps the old bytes while reporting success, so the
		// readback still holds the owned base URL.
		"error: unverified local removal returns no receipt": {
			scope:  "project",
			remove: true,
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTLocal, editEnvTOwned)
				return editEnvTKeepBytes(f, editEnvTLocal, nil, func(t *testing.T) { f.unchanged(t, editEnvTLocal, editEnvTOwned) })
			},
			wantErr: true,
		},
		// Catches an implementation that returns the direct write receipt beside a failed readback: the
		// replacement keeps the old bytes, so the file never receives the gateway URL.
		"error: unverified local write returns no receipt": {
			scope: "project",
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTLocal, editEnvTUnrelated)
				return editEnvTKeepBytes(f, editEnvTLocal, nil, func(t *testing.T) { f.unchanged(t, editEnvTLocal, editEnvTUnrelated) })
			},
			wantErr: true,
		},
		// Catches an implementation that lists a secondary removal target whose readback did not verify. The
		// local removal is checked as already in place when the shared edit runs and as still in place after the
		// call, so the local receipt describes a real edit.
		"error: unverified shared removal returns only the local receipt": {
			scope:  "project",
			remove: true,
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTLocal, editEnvTOwned)
				f.write(t, editEnvTShared, editEnvTOwnedShared)
				return editEnvTKeepBytes(f, editEnvTShared, f.localCleaned, func(t *testing.T) {
					check(t, f.localCleaned())
					f.unchanged(t, editEnvTShared, editEnvTOwnedShared)
				})
			},
			want:    []editEnvTReceipt{{role: editEnvTLocal, changed: true}},
			wantErr: true,
		},
		// Catches an implementation that reports the committed migration copy in the local file as a direct
		// assignment when the migration's shared cleanup fails. Both copied owned entries are checked in the
		// local file when the shared cleanup is refused.
		"error: failed migration cleanup reports no receipt": {
			scope: "project",
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTShared, editEnvTOwnedShared)
				return editEnvTFailShared(f, f.localHoldsCopy, nil)
			},
			wantErr: true,
		},
		// Catches an implementation that deletes, or partly undoes, the committed migration copy when the
		// migration's shared cleanup fails.
		"error: failed migration cleanup keeps the copy": {
			scope: "project",
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTShared, editEnvTOwnedShared)
				return editEnvTFailShared(f, f.localHoldsCopy, func(t *testing.T) {
					check(t, f.localHoldsCopy())
					f.unchanged(t, editEnvTShared, editEnvTOwnedShared)
				})
			},
			wantErr:  true,
			diskOnly: true,
		},
		// Catches an implementation that lists a refused direct target, which is the user settings file, as an
		// unchanged receipt, or whose refusal does not name that target. Both names must still refer to the same
		// untouched file.
		"error: direct target that is the user file returns no receipt": {
			scope:  "project",
			remove: true,
			setup: func(t *testing.T, f *editEnvTFixture) func(*testing.T) {
				f.write(t, editEnvTUser, editEnvTOwnedUser)
				check(t, os.Link(f.user, f.local))
				before := f.identity(t, editEnvTUser)
				return func(t *testing.T) {
					f.sameAs(t, before, editEnvTUser, editEnvTLocal)
					f.unchanged(t, editEnvTUser, editEnvTOwnedUser)
					f.unchanged(t, editEnvTLocal, editEnvTOwnedUser)
				}
			},
			wantErr:  true,
			errNames: new(editEnvTLocal),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := editEnvTSandbox(t)
			after := tt.setup(t, f)
			got, err := editEnvTCall(t, f.Store, tt.scope, tt.remove)
			t.Logf("EditEnv(%q, %v) = %#v, %v", tt.scope, tt.remove, got, err)
			if gotErr := err != nil; gotErr != tt.wantErr {
				t.Fatalf("EditEnv(%q, %v) error = %v, want error: %v", tt.scope, tt.remove, err, tt.wantErr)
			}
			if tt.errNames != nil && !strings.Contains(err.Error(), f.path(*tt.errNames)) {
				t.Errorf("EditEnv(%q, %v) error %q does not name %s", tt.scope, tt.remove, err, f.path(*tt.errNames))
			}
			if !tt.diskOnly {
				if diff := gocmp.Diff(f.receipts(tt.want), got, cmpopts.EquateEmpty()); diff != "" {
					t.Errorf("EditEnv(%q, %v) receipts (-want +got):\n%s", tt.scope, tt.remove, diff)
				}
			}
			if after != nil {
				after(t)
			}
		})
	}
}

// editEnvTKeepBytes installs a replacement seam under which a replacement of one role runs the unit's edit and,
// only when that edit succeeded, keeps the file's old bytes, so the unit's readback of that role cannot verify.
// Other files are replaced normally. At the moment the old bytes are substituted, atSubstitution, when not nil,
// observes the other files; the injection is credited only when that replacement itself then returned nil,
// so a replacement that failed for another reason never stands in for a failed readback. The returned check
// fails the row as not reached when no credited injection happened, reports the observation, and then runs
// the row's own check.
func editEnvTKeepBytes(f *editEnvTFixture, role editEnvTRole, atSubstitution func() error, then func(t *testing.T)) func(*testing.T) {
	substituted := false
	var observed error
	f.Replace = func(file string, edit func([]byte) ([]byte, error)) error {
		if filepath.Clean(file) != filepath.Clean(f.path(role)) {
			return atomicfile.ReplaceSettings(file, edit)
		}
		pending := false
		err := atomicfile.ReplaceSettings(file, func(old []byte) ([]byte, error) {
			pending = false
			if _, err := edit(old); err != nil {
				return nil, err
			}
			if !substituted {
				pending = true
				if atSubstitution != nil {
					observed = atSubstitution()
				}
			}
			return old, nil
		})
		if err == nil && pending {
			substituted = true
		}
		return err
	}
	return func(t *testing.T) {
		if !substituted {
			t.Fatalf("interleaving not reached: no replacement of %s returned success after the unit's edit succeeded", f.path(role))
		}
		if observed != nil {
			t.Fatalf("interleaving not reached: when %s was edited: %v", f.path(role), observed)
		}
		if then != nil {
			then(t)
		}
	}
}

// editEnvTFailShared installs a replacement seam that replaces every file normally except the first replacement
// of the shared file, which it refuses. At that refusal atInjection observes the local file, so a row proves
// which bytes had been committed there before the shared file was touched. The returned check fails the row as
// not reached when the shared file was never offered or the observation failed, and then runs the row's own
// check when not nil.
func editEnvTFailShared(f *editEnvTFixture, atInjection func() error, then func(t *testing.T)) func(*testing.T) {
	injected := errors.New("injected settings replacement failure")
	offered := false
	var observed error
	f.Replace = func(file string, edit func([]byte) ([]byte, error)) error {
		if filepath.Clean(file) == filepath.Clean(f.shared) && !offered {
			offered = true
			observed = atInjection()
			return injected
		}
		return atomicfile.ReplaceSettings(file, edit)
	}
	return func(t *testing.T) {
		if !offered {
			t.Fatal("interleaving not reached: the shared file was never offered for replacement")
		}
		if observed != nil {
			t.Fatalf("interleaving not reached: when the shared file was offered: %v", observed)
		}
		if then != nil {
			then(t)
		}
	}
}
