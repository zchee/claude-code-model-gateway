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
	"maps"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/wiring"
)

// autoWireTReadCap bounds a read of a settings file the unit may have rewritten, whose exact length a row does
// not fix.
const autoWireTReadCap = 64 << 10

// Values and settings documents the rows plant. The sandbox's CODEX_GATEWAY_PORT is 49123, so
// http://127.0.0.1:49123 is the default gateway URL, http://api.anthropic.com is the legacy URL the gateway still
// recognizes as its own, and any other value is foreign.
const (
	autoWireTForeign = "https://foreign.example"
	// autoWireTPipe is a socket value the gateway itself could have written on every system.
	autoWireTPipe         = `\\.\pipe\model-gateway`
	autoWireTForeignDoc   = `{"env":{"ANTHROPIC_BASE_URL":"https://foreign.example"}}`
	autoWireTLegacyDoc    = `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com","CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY":"1"}}`
	autoWireTPersonalDoc  = `{"env":{"PERSONAL_SETTING":"keep-me"}}`
	autoWireTEmptyURLDoc  = `{"env":{"ANTHROPIC_BASE_URL":""}}`
	autoWireTWindowCapDoc = `{"autoCompactWindow":123456}`
	// autoWireTDefaultPinsDoc is a default wiring that holds both current pins and lacks the four static entries,
	// so a refresh has exactly the static entries to add.
	autoWireTDefaultPinsDoc = `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:49123","ANTHROPIC_DEFAULT_OPUS_MODEL":"claude-opus-5-5[1m]","ANTHROPIC_DEFAULT_SONNET_MODEL":"claude-sonnet-5-5[1m]"}}`
)

// autoWireTRole names a settings file by its role; expectations name roles, never paths.
type autoWireTRole int

const (
	autoWireTLocal autoWireTRole = iota
	autoWireTShared
	autoWireTUser
)

// autoWireTFixture is one sandboxed project and home. The two roots are opened on the .claude directories the
// fixture creates before the unit runs, so every write the fixture makes and every observation after the call
// goes through a directory it holds, never through a path the unit could have replaced.
type autoWireTFixture struct {
	fixture
	projectDir, homeDir *os.Root
}

func autoWireTSandbox(t *testing.T) *autoWireTFixture {
	t.Helper()
	f := &autoWireTFixture{fixture: sandbox(t)}
	f.Pins = wiring.Pins{
		Current: []wiring.Entry{
			{Key: opus, Value: "claude-opus-5-5[1m]"},
			{Key: sonnet, Value: "claude-sonnet-5-5[1m]"},
		},
		Owned: map[string][]string{
			opus:   {"claude-opus-5-1[1m]", "claude-opus-5-5[1m]"},
			sonnet: {"claude-sonnet-5-5[1m]"},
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
func (f *autoWireTFixture) path(role autoWireTRole) string {
	switch role {
	case autoWireTLocal:
		return f.local
	case autoWireTShared:
		return f.shared
	}
	return f.user
}

// at returns the held directory and the file name of a role.
func (f *autoWireTFixture) at(role autoWireTRole) (*os.Root, string) {
	switch role {
	case autoWireTLocal:
		return f.projectDir, filepath.Base(f.local)
	case autoWireTShared:
		return f.projectDir, filepath.Base(f.shared)
	}
	return f.homeDir, filepath.Base(f.user)
}

// write creates a settings file the fixture owns before the unit runs.
func (f *autoWireTFixture) write(role autoWireTRole, content string) error {
	dir, name := f.at(role)
	return dir.WriteFile(name, []byte(content), 0o600)
}

// put writes a document before the unit runs and fails the row on error.
func (f *autoWireTFixture) put(t *testing.T, role autoWireTRole, content string) {
	t.Helper()
	check(t, f.write(role, content))
}

// putEnv writes {"env": env} encoded by the JSON encoder, so a value with backslashes is spelled correctly, and
// returns the exact bytes it wrote.
func (f *autoWireTFixture) putEnv(t *testing.T, role autoWireTRole, env map[string]any) string {
	t.Helper()
	data, err := json.Marshal(map[string]any{"env": env})
	check(t, err)
	f.put(t, role, string(data))
	return string(data)
}

// readErr returns a role's bytes and whether the file exists. Only "no such file" proves absence; the file must
// be a regular file whose identity does not change between the lookup and the open, and the read stops one byte
// past limit, so an oversized file is an error instead of being read whole.
func (f *autoWireTFixture) readErr(role autoWireTRole, limit int) ([]byte, bool, error) {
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

// unchanged fails the row unless a role still holds exactly the bytes the fixture wrote.
func (f *autoWireTFixture) unchanged(t *testing.T, role autoWireTRole, want string) {
	t.Helper()
	got, ok, err := f.readErr(role, len(want))
	check(t, err)
	if !ok {
		t.Fatalf("%s was removed; want it untouched", f.path(role))
	}
	if diff := gocmp.Diff(want, string(got)); diff != "" {
		t.Fatalf("%s changed (-want +got):\n%s", f.path(role), diff)
	}
}

// missing fails the row unless a role is absent ("no such file").
func (f *autoWireTFixture) missing(t *testing.T, role autoWireTRole) {
	t.Helper()
	_, ok, err := f.readErr(role, autoWireTReadCap)
	check(t, err)
	if ok {
		t.Fatalf("%s exists; want no settings file there", f.path(role))
	}
}

// identity returns the lookup information of a role, which must exist as a regular file.
func (f *autoWireTFixture) identity(t *testing.T, role autoWireTRole) fs.FileInfo {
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
func (f *autoWireTFixture) sameAs(t *testing.T, before fs.FileInfo, roles ...autoWireTRole) {
	t.Helper()
	for _, role := range roles {
		if !os.SameFile(before, f.identity(t, role)) {
			t.Fatalf("%s no longer names the file it named before the call", f.path(role))
		}
	}
}

// doc decodes the whole document of a role that must exist after the call.
func (f *autoWireTFixture) doc(t *testing.T, role autoWireTRole) map[string]any {
	t.Helper()
	data, ok, err := f.readErr(role, autoWireTReadCap)
	check(t, err)
	if !ok {
		t.Fatalf("%s is absent; want a settings file there", f.path(role))
	}
	var doc map[string]any
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("%s: %v", f.path(role), err)
	}
	return doc
}

// envObject returns the env object of a role that must exist after the call.
func (f *autoWireTFixture) envObject(t *testing.T, role autoWireTRole) map[string]any {
	t.Helper()
	raw, ok := f.doc(t, role)["env"]
	if !ok {
		t.Fatalf("%s has no env object", f.path(role))
	}
	env, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("%s: env is %T, want an object", f.path(role), raw)
	}
	return env
}

// envIs fails the row unless a role's env object equals want.
func (f *autoWireTFixture) envIs(t *testing.T, role autoWireTRole, want map[string]any) {
	t.Helper()
	if diff := gocmp.Diff(want, f.envObject(t, role)); diff != "" {
		t.Fatalf("%s env (-want +got):\n%s", f.path(role), diff)
	}
}

// envHas fails the row unless a role's env object holds key with value.
func (f *autoWireTFixture) envHas(t *testing.T, role autoWireTRole, key string, value any) {
	t.Helper()
	got, ok := f.envObject(t, role)[key]
	if !ok {
		t.Fatalf("%s lost %s; want %v", f.path(role), key, value)
	}
	if diff := gocmp.Diff(value, got); diff != "" {
		t.Fatalf("%s %s (-want +got):\n%s", f.path(role), key, diff)
	}
}

// autoWireTBlock is the gateway's default env block for the sandbox's port and pins: the URL, the four static
// entries and the two current pins.
func autoWireTBlock() map[string]any {
	return map[string]any{
		"ANTHROPIC_BASE_URL":                         "http://127.0.0.1:49123",
		"CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY": "1",
		"CLAUDE_CODE_DISABLE_NONSTREAMING_FALLBACK":  "1",
		"ENABLE_TOOL_SEARCH":                         "true",
		"CLAUDE_CODE_MAX_OUTPUT_TOKENS":              "64000",
		"ANTHROPIC_DEFAULT_OPUS_MODEL":               "claude-opus-5-5[1m]",
		"ANTHROPIC_DEFAULT_SONNET_MODEL":             "claude-sonnet-5-5[1m]",
	}
}

// autoWireTHooks is the hooks object of a file holding only the gateway's readiness hook for both events, naming
// the sandbox's gateway binary.
func autoWireTHooks(bin string) map[string]any {
	hook := func() map[string]any {
		return map[string]any{"type": "command", "command": bin, "args": []any{"readiness-gate"}, "timeout": float64(35)}
	}
	return map[string]any{
		"SessionStart":     []any{map[string]any{"hooks": []any{hook()}, "matcher": "startup|resume"}},
		"UserPromptSubmit": []any{map[string]any{"hooks": []any{hook()}}},
	}
}

// hooksAre fails the row unless a role's hooks object is exactly the gateway's readiness hooks.
func (f *autoWireTFixture) hooksAre(t *testing.T, role autoWireTRole) {
	t.Helper()
	if diff := gocmp.Diff(autoWireTHooks(f.bin), f.doc(t, role)["hooks"]); diff != "" {
		t.Fatalf("%s hooks (-want +got):\n%s", f.path(role), diff)
	}
}

// autoWireTPlanted is a settings file a row planted, with the identity it had before the call.
type autoWireTPlanted struct {
	role    autoWireTRole
	content string
	info    fs.FileInfo
}

// plant writes a settings file before the call and records its identity.
func (f *autoWireTFixture) plant(t *testing.T, role autoWireTRole, content string) autoWireTPlanted {
	t.Helper()
	f.put(t, role, content)
	return autoWireTPlanted{role: role, content: content, info: f.identity(t, role)}
}

// plantEnv writes {"env": env} before the call and records the file's bytes and identity.
func (f *autoWireTFixture) plantEnv(t *testing.T, role autoWireTRole, env map[string]any) autoWireTPlanted {
	t.Helper()
	content := f.putEnv(t, role, env)
	return autoWireTPlanted{role: role, content: content, info: f.identity(t, role)}
}

// intact fails the row unless a planted file still has its bytes and is still the same file, so a replacement
// with identical bytes is caught too.
func (f *autoWireTFixture) intact(t *testing.T, p autoWireTPlanted) {
	t.Helper()
	f.unchanged(t, p.role, p.content)
	f.sameAs(t, p.info, p.role)
}

// only is the observation of an outcome that writes no settings file: every planted file is intact and every
// other settings role is absent.
func (f *autoWireTFixture) only(t *testing.T, planted ...autoWireTPlanted) {
	t.Helper()
	for _, role := range []autoWireTRole{autoWireTLocal, autoWireTShared, autoWireTUser} {
		found := false
		for _, p := range planted {
			if p.role == role {
				f.intact(t, p)
				found = true
			}
		}
		if !found {
			f.missing(t, role)
		}
	}
}

// symlinkTo fails the row unless a role is still a symbolic link whose target is exactly target.
func (f *autoWireTFixture) symlinkTo(t *testing.T, role autoWireTRole, target string) {
	t.Helper()
	dir, name := f.at(role)
	info, err := dir.Lstat(name)
	check(t, err)
	if info.Mode()&fs.ModeSymlink == 0 {
		t.Fatalf("%s is no longer a symbolic link: %v", f.path(role), info.Mode())
	}
	got, err := dir.Readlink(name)
	check(t, err)
	if got != target {
		t.Fatalf("%s now links to %q; want %q", f.path(role), got, target)
	}
}

// autoWireTBlockWith is autoWireTBlock with the entries of set replaced or added and the keys of drop removed.
func autoWireTBlockWith(set map[string]any, drop ...string) map[string]any {
	env := autoWireTBlock()
	maps.Copy(env, set)
	for _, key := range drop {
		delete(env, key)
	}
	return env
}

// completeDoc is a default wiring that is already complete: the whole default block, and the gateway's readiness
// hooks spelled exactly as the landed hook writer emits them, member order included, so that nothing in it is
// missing or stale.
func (f *autoWireTFixture) completeDoc(t *testing.T) string {
	t.Helper()
	bin, err := json.Marshal(f.bin)
	check(t, err)
	hook := `{"type":"command","command":` + string(bin) + `,"args":["readiness-gate"],"timeout":35}`
	return `{"hooks":{"SessionStart":[{"hooks":[` + hook + `],"matcher":"startup|resume"}],"UserPromptSubmit":[{"hooks":[` + hook + `]}]},` +
		`"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:49123","CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY":"1",` +
		`"CLAUDE_CODE_DISABLE_NONSTREAMING_FALLBACK":"1","ENABLE_TOOL_SEARCH":"true","CLAUDE_CODE_MAX_OUTPUT_TOKENS":"64000",` +
		`"ANTHROPIC_DEFAULT_OPUS_MODEL":"claude-opus-5-5[1m]","ANTHROPIC_DEFAULT_SONNET_MODEL":"claude-sonnet-5-5[1m]"}}`
}

// eventGroups returns the hook groups of one event of a role that must exist after the call.
func (f *autoWireTFixture) eventGroups(t *testing.T, role autoWireTRole, event string) []any {
	t.Helper()
	hooks, ok := f.doc(t, role)["hooks"].(map[string]any)
	if !ok {
		t.Fatalf("%s has no hooks object", f.path(role))
	}
	groups, ok := hooks[event].([]any)
	if !ok {
		t.Fatalf("%s: hooks.%s is %T, want an array", f.path(role), event, hooks[event])
	}
	return groups
}

// autoWireTHasGroup fails the row unless groups holds a group equal to want.
func autoWireTHasGroup(t *testing.T, file, event string, groups []any, want any) {
	t.Helper()
	for _, g := range groups {
		if gocmp.Equal(want, g) {
			return
		}
	}
	t.Fatalf("%s: hooks.%s lacks the group %v; it holds %v", file, event, want, groups)
}

// autoWireTCall runs SetupWiring and fails only the calling row when it panics, so the rows fail one by one on a
// declaration while every other test of the package still runs.
func autoWireTCall(t *testing.T, s wiring.Store) (got wiring.EditResult, err error) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("SetupWiring panicked: %v", r)
		}
	}()
	return s.SetupWiring()
}

// autoWireTWant is an expected result written with a role instead of a path.
type autoWireTWant struct {
	role    autoWireTRole
	changed bool
}

// Further documents the rows plant.
const (
	autoWireTPersonalSocket = "/srv/personal/claude.sock"
	autoWireTNumberURLDoc   = `{"env":{"ANTHROPIC_BASE_URL":42}}`
	// autoWireTNullLocalDoc holds a base URL that is not a string, which a move of the shared file's entries would
	// keep, beside an unrelated key.
	autoWireTNullLocalDoc = `{"env":{"ANTHROPIC_BASE_URL":null,"LOCAL_KEEP":"yes"}}`
	autoWireTSharedDoc    = `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:49123","CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY":"1"}}`
	autoWireTPersonalHook = `{"hooks":{"SessionStart":[{"hooks":[{"type":"command","command":"/opt/personal/hook"}]}]}}`
)

// TestAutomaticWiring decides what setup's automatic wiring does to the settings files on its own: it wires an
// absent project into its local file, refreshes a file-backed default wiring where it is, moves a winning shared
// default into the local file only when the move keeps both effective URLs, and leaves every other definition
// alone.
func TestAutomaticWiring(t *testing.T) {
	tests := map[string]struct {
		// setup writes the row's files; the returned function, when not nil, checks the files after the call.
		setup func(t *testing.T, f *autoWireTFixture) func(t *testing.T)
		// want, when set, is the file and change the result must report. PreservedPins is not compared: what an
		// automatic wiring reports there is not fixed.
		want *autoWireTWant
		// quiet requires an unchanged result, for an outcome that leaves the settings alone.
		quiet bool
		// mayFail leaves the error unasserted, for a refusal or a decline whose error is not fixed. Every other
		// row requires a nil error.
		mayFail bool
	}{
		// Catches an implementation that writes nothing when no definition exists, or reports the user file.
		"success: with no definition anywhere it wires the project's local file": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				return func(t *testing.T) {
					f.envIs(t, autoWireTLocal, autoWireTBlock())
					f.missing(t, autoWireTUser)
					f.missing(t, autoWireTShared)
				}
			},
			want: &autoWireTWant{role: autoWireTLocal, changed: true},
		},
		// Catches an implementation that writes the env block into an absent project without the readiness hooks.
		"success: with no definition anywhere it adds the readiness hooks to the local file": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				return func(t *testing.T) { f.hooksAre(t, autoWireTLocal) }
			},
		},
		// Catches an implementation that wires an absent project through the user settings file, which already
		// exists and holds no base URL.
		"success: with no definition anywhere it leaves an unwired user file alone": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				user := f.plant(t, autoWireTUser, autoWireTPersonalDoc)
				return func(t *testing.T) {
					f.intact(t, user)
					f.envHas(t, autoWireTLocal, base, direct)
					f.missing(t, autoWireTShared)
				}
			},
		},
		// Catches an implementation that takes a base URL that is not a string for a definition and so leaves the
		// project unwired; such a value is no definition at all.
		"success: a sole base URL that is not a string is no definition": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				user := f.plant(t, autoWireTUser, autoWireTNumberURLDoc)
				return func(t *testing.T) {
					f.envIs(t, autoWireTLocal, autoWireTBlock())
					f.intact(t, user)
					f.missing(t, autoWireTShared)
				}
			},
		},
		// Catches an implementation that deletes the socket setting while it wires an absent project, by key as
		// an explicit write does or by its gateway-owned value as an explicit removal does.
		"success: with no definition anywhere it keeps a gateway socket in the local file": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.putEnv(t, autoWireTLocal, map[string]any{"ANTHROPIC_UNIX_SOCKET": autoWireTPipe})
				return func(t *testing.T) {
					f.envHas(t, autoWireTLocal, base, direct)
					f.envHas(t, autoWireTLocal, "ANTHROPIC_UNIX_SOCKET", autoWireTPipe)
				}
			},
		},
		// Catches an implementation that assigns the requested pin over a personal pin while it wires an absent
		// project, as an explicit write does.
		"success: with no definition anywhere it keeps a personal pin in the local file": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.putEnv(t, autoWireTLocal, map[string]any{opus: "my-opus"})
				return func(t *testing.T) {
					f.envHas(t, autoWireTLocal, base, direct)
					f.envHas(t, autoWireTLocal, opus, "my-opus")
				}
			},
		},
		// Catches an implementation that drops a personal context cap from the env block while it wires an
		// absent project.
		"success: with no definition anywhere it keeps a personal context cap": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.putEnv(t, autoWireTLocal, map[string]any{"CLAUDE_CODE_MAX_CONTEXT_TOKENS": "500000"})
				return func(t *testing.T) {
					f.envHas(t, autoWireTLocal, base, direct)
					f.envHas(t, autoWireTLocal, "CLAUDE_CODE_MAX_CONTEXT_TOKENS", "500000")
				}
			},
		},
		// Catches an implementation that drops a personal window cap from the document while it wires an absent
		// project.
		"success: with no definition anywhere it keeps a personal window cap": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.put(t, autoWireTLocal, autoWireTWindowCapDoc)
				return func(t *testing.T) {
					f.envHas(t, autoWireTLocal, base, direct)
					if diff := gocmp.Diff(any(float64(123456)), f.doc(t, autoWireTLocal)["autoCompactWindow"]); diff != "" {
						t.Fatalf("%s autoCompactWindow (-want +got):\n%s", f.local, diff)
					}
				}
			},
		},
		// Catches an implementation that replaces the hooks it finds instead of adding the gateway's group beside
		// a hook of the user's own.
		"success: with no definition anywhere it keeps an unrelated readiness hook": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.put(t, autoWireTLocal, autoWireTPersonalHook)
				return func(t *testing.T) {
					f.envHas(t, autoWireTLocal, base, direct)
					personal := map[string]any{"hooks": []any{map[string]any{"type": "command", "command": "/opt/personal/hook"}}}
					owned := autoWireTHooks(f.bin)
					groups := f.eventGroups(t, autoWireTLocal, "SessionStart")
					autoWireTHasGroup(t, f.local, "SessionStart", groups, personal)
					autoWireTHasGroup(t, f.local, "SessionStart", groups, owned["SessionStart"].([]any)[0])
					autoWireTHasGroup(t, f.local, "UserPromptSubmit", f.eventGroups(t, autoWireTLocal, "UserPromptSubmit"), owned["UserPromptSubmit"].([]any)[0])
				}
			},
		},
		// Catches an implementation that leaves a user-file default wiring without its missing static entries, or
		// wires the project's local file instead of refreshing the file that holds the default wiring.
		"success: a default in the user file gains its missing static entries there": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.put(t, autoWireTUser, autoWireTDefaultPinsDoc)
				return func(t *testing.T) {
					f.envIs(t, autoWireTUser, autoWireTBlock())
					f.missing(t, autoWireTLocal)
					f.missing(t, autoWireTShared)
				}
			},
			want: &autoWireTWant{role: autoWireTUser, changed: true},
		},
		// Catches an implementation that leaves a pin holding an older gateway-owned value in a default wiring.
		"success: a default refresh replaces a previously owned pin value": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.putEnv(t, autoWireTUser, autoWireTBlockWith(map[string]any{opus: "claude-opus-5-1[1m]"}))
				return func(t *testing.T) { f.envIs(t, autoWireTUser, autoWireTBlock()) }
			},
		},
		// Catches an implementation that refreshes only the pins a default wiring already holds and leaves a
		// configured pin it lacks missing.
		"success: a default refresh adds a missing configured pin": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.putEnv(t, autoWireTUser, autoWireTBlockWith(nil, sonnet))
				return func(t *testing.T) { f.envIs(t, autoWireTUser, autoWireTBlock()) }
			},
		},
		// Catches an implementation that refreshes a default wiring's env entries but not its readiness hooks.
		"success: a default refresh adds the readiness hooks": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.putEnv(t, autoWireTUser, autoWireTBlock())
				return func(t *testing.T) { f.hooksAre(t, autoWireTUser) }
			},
		},
		// Catches an implementation that assigns the requested pin over a personal pin during a default refresh,
		// or that skips the whole file because of the personal pin: the missing static entry beside it must be
		// added.
		"success: a default refresh keeps a personal pin": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.putEnv(t, autoWireTUser, autoWireTBlockWith(map[string]any{opus: "my-opus"}, "ENABLE_TOOL_SEARCH"))
				return func(t *testing.T) {
					f.envHas(t, autoWireTUser, "ENABLE_TOOL_SEARCH", "true")
					f.envHas(t, autoWireTUser, opus, "my-opus")
				}
			},
		},
		// Catches an implementation that overwrites a static entry holding a personal value during a default
		// refresh; only missing entries and gateway-owned pin values are refreshed.
		"success: a default refresh keeps a personal static value": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.putEnv(t, autoWireTUser, autoWireTBlockWith(map[string]any{"CLAUDE_CODE_MAX_OUTPUT_TOKENS": "32000"}, "ENABLE_TOOL_SEARCH"))
				return func(t *testing.T) {
					f.envHas(t, autoWireTUser, "ENABLE_TOOL_SEARCH", "true")
					f.envHas(t, autoWireTUser, "CLAUDE_CODE_MAX_OUTPUT_TOKENS", "32000")
				}
			},
		},
		// Catches an implementation that deletes a gateway-owned socket during a default refresh, or that skips
		// the file because of it: the missing static entries must be added.
		"success: a default refresh keeps a gateway socket": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.putEnv(t, autoWireTUser, map[string]any{base: direct, "ANTHROPIC_UNIX_SOCKET": autoWireTPipe})
				return func(t *testing.T) {
					f.envHas(t, autoWireTUser, discovery, "1")
					f.envHas(t, autoWireTUser, "ANTHROPIC_UNIX_SOCKET", autoWireTPipe)
				}
			},
		},
		// Catches an implementation that deletes a socket setting by key during a default refresh; this socket
		// is the user's own, not one the gateway could have written.
		"success: a default refresh keeps a personal socket": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.putEnv(t, autoWireTUser, map[string]any{base: direct, "ANTHROPIC_UNIX_SOCKET": autoWireTPersonalSocket})
				return func(t *testing.T) {
					f.envHas(t, autoWireTUser, discovery, "1")
					f.envHas(t, autoWireTUser, "ANTHROPIC_UNIX_SOCKET", autoWireTPersonalSocket)
				}
			},
		},
		// Catches an implementation that reports a refresh as changed, or rewrites the file, when the default
		// wiring is already complete. The precondition is checked before the call against the literal block and
		// hooks, independently of any writer.
		"success: a complete default wiring is left unchanged": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				user := f.plant(t, autoWireTUser, f.completeDoc(t))
				f.envIs(t, autoWireTUser, autoWireTBlock())
				f.hooksAre(t, autoWireTUser)
				return func(t *testing.T) { f.only(t, user) }
			},
			quiet: true,
		},
		// Catches an implementation that refreshes the user file, or reports it, when the default wiring is in
		// the project's local file.
		"success: a default in the local file is refreshed there": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.put(t, autoWireTLocal, autoWireTDefaultPinsDoc)
				return func(t *testing.T) {
					f.envIs(t, autoWireTLocal, autoWireTBlock())
					f.missing(t, autoWireTUser)
					f.missing(t, autoWireTShared)
				}
			},
			want: &autoWireTWant{role: autoWireTLocal, changed: true},
		},
		// Catches an implementation that treats every process default as process-only and so leaves an
		// incomplete file-backed default wiring unrefreshed.
		"success: a process default over an incomplete user default refreshes the user file": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.env[base] = direct
				f.put(t, autoWireTUser, autoWireTDefaultPinsDoc)
				return func(t *testing.T) {
					f.envIs(t, autoWireTUser, autoWireTBlock())
					f.missing(t, autoWireTLocal)
					f.missing(t, autoWireTShared)
				}
			},
		},
		// Catches an implementation that also rewrites a shadowed legacy definition, or its socket, in the user
		// file while it refreshes the winning default in the local file.
		"success: a default over a legacy user file leaves the user file intact": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.put(t, autoWireTLocal, autoWireTDefaultPinsDoc)
				user := f.plantEnv(t, autoWireTUser, map[string]any{base: compat, "ANTHROPIC_UNIX_SOCKET": autoWireTPipe})
				return func(t *testing.T) {
					f.intact(t, user)
					f.envIs(t, autoWireTLocal, autoWireTBlock())
					f.missing(t, autoWireTShared)
				}
			},
		},
		// Catches an implementation that migrates a shadowed legacy shared file as an explicit write does, which
		// deletes the copied entries from the shared file.
		"success: a default over a legacy shared file leaves the shared file intact": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.put(t, autoWireTLocal, autoWireTDefaultPinsDoc)
				shared := f.plant(t, autoWireTShared, autoWireTLegacyDoc)
				return func(t *testing.T) {
					f.intact(t, shared)
					f.envIs(t, autoWireTLocal, autoWireTBlock())
					f.missing(t, autoWireTUser)
				}
			},
		},
		// Catches an implementation that deletes the socket setting of the winning default file while a legacy
		// definition is shadowed in the user file, or skips the file because of it.
		"success: a default over a legacy user file keeps its own socket": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.putEnv(t, autoWireTLocal, map[string]any{base: direct, "ANTHROPIC_UNIX_SOCKET": autoWireTPipe})
				user := f.plant(t, autoWireTUser, autoWireTLegacyDoc)
				return func(t *testing.T) {
					f.envHas(t, autoWireTLocal, discovery, "1")
					f.envHas(t, autoWireTLocal, "ANTHROPIC_UNIX_SOCKET", autoWireTPipe)
					f.intact(t, user)
				}
			},
		},
		// Catches an implementation that refreshes a winning shared default in place, or copies it without the
		// matching cleanup, or drops the shared file's unrelated data: the owned entries move to the new local
		// file, which is then refreshed, and only the unrelated entry stays in the shared file.
		"success: a winning shared default moves to the local file when the move is safe": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.putEnv(t, autoWireTShared, map[string]any{base: direct, discovery: "1", "SHARED_UNRELATED": "keep-shared"})
				return func(t *testing.T) {
					f.envIs(t, autoWireTLocal, autoWireTBlock())
					f.envIs(t, autoWireTShared, map[string]any{"SHARED_UNRELATED": "keep-shared"})
					f.missing(t, autoWireTUser)
				}
			},
		},
		// Catches an implementation that moves, or refreshes in place, a winning shared default although the move
		// would change the persisted effective endpoint: the local file's null base URL would survive the copy, so
		// the user file's legacy URL would win. All three files must stay as planted.
		"success: a winning shared default stays put when the move would change the endpoint": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				local := f.plant(t, autoWireTLocal, autoWireTNullLocalDoc)
				shared := f.plant(t, autoWireTShared, autoWireTSharedDoc)
				user := f.plant(t, autoWireTUser, autoWireTLegacyDoc)
				return func(t *testing.T) { f.only(t, local, shared, user) }
			},
			mayFail: true,
		},
		// Catches an implementation whose migration check compares only the process endpoint, which the process
		// default keeps the same, while the persisted endpoint would change from the shared default to the user
		// file's legacy URL.
		"success: a process default does not hide a persisted endpoint change": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.env[base] = direct
				local := f.plant(t, autoWireTLocal, autoWireTNullLocalDoc)
				shared := f.plant(t, autoWireTShared, autoWireTSharedDoc)
				user := f.plant(t, autoWireTUser, autoWireTLegacyDoc)
				return func(t *testing.T) { f.only(t, local, shared, user) }
			},
			mayFail: true,
		},
		// Catches an implementation that treats a foreign endpoint in a settings file as absence and wires the
		// project over it, or switches the file to the gateway.
		"success: a foreign endpoint in the user file writes nothing": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				user := f.plant(t, autoWireTUser, autoWireTForeignDoc)
				return func(t *testing.T) { f.only(t, user) }
			},
		},
		// Catches an implementation that ignores the process environment and wires the project under a foreign
		// process endpoint.
		"success: a foreign process endpoint writes nothing": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.env[base] = autoWireTForeign
				return func(t *testing.T) { f.only(t) }
			},
		},
		// Catches an implementation that takes an empty process value for absence; an empty value is still a
		// definition.
		"success: an empty process endpoint is a definition, not absence": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.env[base] = ""
				return func(t *testing.T) { f.only(t) }
			},
			mayFail: true,
		},
		// Catches an implementation that takes an empty base URL in a settings file for absence.
		"success: an empty endpoint in the local file is a definition, not absence": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				local := f.plant(t, autoWireTLocal, autoWireTEmptyURLDoc)
				return func(t *testing.T) { f.only(t, local) }
			},
			mayFail: true,
		},
		// Catches an implementation that refreshes a file-backed default wiring the effective foreign process
		// endpoint shadows.
		"success: a foreign process endpoint over a local default leaves the local file": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.env[base] = autoWireTForeign
				local := f.plant(t, autoWireTLocal, autoWireTDefaultPinsDoc)
				return func(t *testing.T) { f.only(t, local) }
			},
		},
		// Catches an implementation that refreshes, or switches, an effective legacy definition in a settings
		// file as if it were the default, or wires the project over it.
		"success: a legacy endpoint in the user file writes nothing": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				user := f.plant(t, autoWireTUser, autoWireTLegacyDoc)
				return func(t *testing.T) { f.only(t, user) }
			},
		},
		// Catches an implementation that migrates an effective legacy shared definition into the local file, as
		// an explicit write does, or wires the project over it.
		"success: a legacy endpoint in the shared file is neither moved nor shadowed": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				shared := f.plant(t, autoWireTShared, autoWireTLegacyDoc)
				return func(t *testing.T) { f.only(t, shared) }
			},
		},
		// Catches an implementation that wires the project under an effective legacy process endpoint.
		"success: a legacy process endpoint writes nothing": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.env[base] = compat
				return func(t *testing.T) { f.only(t) }
			},
		},
		// Catches an implementation that, under a process default, converts a persisted legacy definition to the
		// default or wires the project over it.
		"success: a process default over a legacy user file writes nothing": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.env[base] = direct
				user := f.plant(t, autoWireTUser, autoWireTLegacyDoc)
				return func(t *testing.T) { f.only(t, user) }
			},
			mayFail: true,
		},
		// Catches an implementation that copies a default URL defined only by the process environment into a
		// settings file.
		"success: a process-only default writes nothing": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.env[base] = direct
				return func(t *testing.T) { f.only(t) }
			},
		},
		// Catches an implementation that fails setup, or reports a change, when a foreign endpoint is left alone.
		"success: a foreign endpoint returns no change and no error": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				user := f.plant(t, autoWireTUser, autoWireTForeignDoc)
				return func(t *testing.T) { f.only(t, user) }
			},
			quiet: true,
		},
		// Catches an implementation that fails setup, or reports a change, when a legacy endpoint is left alone.
		"success: a legacy endpoint returns no change and no error": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				user := f.plant(t, autoWireTUser, autoWireTLegacyDoc)
				return func(t *testing.T) { f.only(t, user) }
			},
			quiet: true,
		},
		// Catches an implementation that fails setup, or reports a change, for a process-only default.
		"success: a process-only default returns no change and no error": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				f.env[base] = direct
				return func(t *testing.T) { f.only(t) }
			},
			quiet: true,
		},
		// Catches an implementation that wires an absent project through a local file that is a hard link to the
		// user settings file: the atomic replacement would detach the local name from the user file. Both names
		// must still refer to the same untouched file.
		"success: a local file that is a hard link to the user file is never written": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				user := f.plant(t, autoWireTUser, autoWireTPersonalDoc)
				check(t, os.Link(f.user, f.local))
				return func(t *testing.T) {
					f.intact(t, user)
					f.sameAs(t, user.info, autoWireTLocal)
					f.missing(t, autoWireTShared)
				}
			},
			mayFail: true,
		},
		// Catches an implementation that wires an absent project through a local file that is a symbolic link to
		// the user settings file, which writes the gateway's entries into the user file, or that replaces the
		// link with a file of its own.
		"success: a local file that is a symbolic link to the user file is never written": {
			setup: func(t *testing.T, f *autoWireTFixture) func(*testing.T) {
				user := f.plant(t, autoWireTUser, autoWireTPersonalDoc)
				check(t, f.projectDir.Symlink(f.user, filepath.Base(f.local)))
				return func(t *testing.T) {
					f.intact(t, user)
					f.symlinkTo(t, autoWireTLocal, f.user)
					f.missing(t, autoWireTShared)
				}
			},
			mayFail: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := autoWireTSandbox(t)
			after := tt.setup(t, f)
			got, err := autoWireTCall(t, f.Store)
			t.Logf("SetupWiring() = %#v, %v", got, err)
			if err != nil && !tt.mayFail {
				t.Fatalf("SetupWiring() error = %v, want none", err)
			}
			switch {
			case tt.want != nil:
				want := wiring.EditResult{File: f.path(tt.want.role), Changed: tt.want.changed}
				got.PreservedPins = nil
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("SetupWiring() result, PreservedPins not compared (-want +got):\n%s", diff)
				}
			case tt.quiet:
				if got.Changed {
					t.Errorf("SetupWiring() reported a change for an outcome that leaves the settings alone: %#v", got)
				}
			}
			if after != nil {
				after(t)
			}
		})
	}
}
