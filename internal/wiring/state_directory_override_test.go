// Copyright 2026 The claude-model-gateway Authors.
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
	"bytes"
	json "encoding/json/v2"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/wiring"
)

// The gateway URL that the fixture's port selects, and two foreign URLs that tell the settings files apart.
const (
	stateDirTGatewayURL = "http://127.0.0.1:49123"
	stateDirTSharedURL  = "https://shared-settings.example.invalid"
	stateDirTUserURL    = "https://user-settings.example.invalid"
)

// The state documents, named as the source names them below its state directory, the model cache, and the names
// the fixture gives the override and cache directories below their own parents.
const (
	stateDirTRegistryName = "wired-projects.json"
	stateDirTModeName     = "wiring.json"
	stateDirTWindowName   = "context-window.json"
	stateDirTCacheName    = "gateway-models.json"
	stateDirTOverrideDir  = "state"
	stateDirTCacheDir     = "cache"
)

// stateDirTSettingsBound bounds the read of a settings file whose length the row does not fix.
const stateDirTSettingsBound = 1 << 16

// stateDirTWindowCase gives the default and override context-window documents, the model ID the gateway model
// cache starts with, and the ID the cleanup must leave in it.
type stateDirTWindowCase struct {
	defaultDoc, overrideDoc, cachedID, wantID string
}

var (
	// The override caps Codex at 200000 tokens, which is not above the unknown window, so the spelling without [1m]
	// is canonical; the default document leaves Codex uncapped.
	stateDirTOverrideCaps = stateDirTWindowCase{`{"codex":"full"}`, `{"codex":200000}`, "claude-gpt-6-astra[1m]", "claude-gpt-6-astra"}
	// The converse: the override leaves Codex uncapped, so the [1m] spelling is canonical; the default document caps
	// it at 200000.
	stateDirTOverrideUncaps = stateDirTWindowCase{`{"codex":200000}`, `{"codex":"full"}`, "claude-gpt-6-astra", "claude-gpt-6-astra[1m]"}
)

// stateDirTSentinel is one file a fixture creates, with the permission bits it sets after creating it.
type stateDirTSentinel struct {
	name, body string
	perm       fs.FileMode
}

// stateDirTSnapshot is one default state file as the fixture observed it before the call under test. The file
// stays open until the test's cleanup, so its identity cannot be reused by a file created during the call.
type stateDirTSnapshot struct {
	file *os.File
	info fs.FileInfo
	data []byte
}

// stateDirTFixture holds a store whose state directory is overridden, the directory handles the fixture opened
// before any call, and what it observed of the default state directory at that time. The override and the cache
// directory are observed after a call through their parents' handles and their configured names.
type stateDirTFixture struct {
	store                            wiring.Store
	window                           stateDirTWindowCase
	home, project                    string
	overrideProject, overrideMissing string
	cacheFile                        string
	homeRoot, defaultRoot            *os.Root
	overrideParent, cacheParent      *os.Root
	defaultDir                       fs.FileInfo
	defaultFiles                     map[string]stateDirTSnapshot
}

// stateDirTHook is the part of a readiness hook that names the program to run.
type stateDirTHook struct {
	Command string `json:"command"`
}

// stateDirTQuote spells s as a JSON string, as the registry stores a project path.
func stateDirTQuote(t *testing.T, s string) string {
	t.Helper()
	b, err := json.Marshal(s)
	if err != nil {
		t.Fatalf("quote %q: %v", s, err)
	}
	return string(b)
}

// stateDirTWriteNew creates a file that must not exist yet, below a directory the fixture created.
func stateDirTWriteNew(t *testing.T, file, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		t.Fatalf("create the directory of %s: %v", file, err)
	}
	f, err := os.OpenFile(file, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("create %s: %v", file, err)
	}
	_, werr := io.WriteString(f, body)
	if err := errors.Join(werr, f.Close()); err != nil {
		t.Fatalf("write %s: %v", file, err)
	}
}

// stateDirTOpenRoot opens a directory handle that the fixture keeps until cleanup, so that a replaced path cannot
// redirect what it reads.
func stateDirTOpenRoot(t *testing.T, dir string) *os.Root {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatalf("open %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return root
}

// stateDirTOpenChild opens the directory that name denotes below parent at the time of the call. It refuses a
// link or any other non-directory, and requires the opened directory to be the one the name denoted.
func stateDirTOpenChild(t *testing.T, parent *os.Root, name string) *os.Root {
	t.Helper()
	named, err := parent.Lstat(name)
	if err != nil {
		t.Fatalf("lstat %s below %s: %v", name, parent.Name(), err)
	}
	if !named.IsDir() {
		t.Fatalf("%s below %s has type %v, want a directory (links are refused)", name, parent.Name(), named.Mode().Type())
	}
	child, err := parent.OpenRoot(name)
	if err != nil {
		t.Fatalf("open %s below %s: %v", name, parent.Name(), err)
	}
	t.Cleanup(func() { _ = child.Close() })
	opened, err := child.Stat(".")
	if err != nil {
		t.Fatalf("stat the opened %s below %s: %v", name, parent.Name(), err)
	}
	if !os.SameFile(named, opened) {
		t.Fatalf("%s below %s was replaced between lookup and open", name, parent.Name())
	}
	return child
}

// stateDirTPopulate creates each file below root and then sets its permission bits, so the umask does not
// decide them.
func stateDirTPopulate(t *testing.T, root *os.Root, files []stateDirTSentinel) {
	t.Helper()
	for _, s := range files {
		f, err := root.OpenFile(s.name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatalf("create %s below %s: %v", s.name, root.Name(), err)
		}
		_, werr := io.WriteString(f, s.body)
		if err := errors.Join(werr, f.Close()); err != nil {
			t.Fatalf("write %s below %s: %v", s.name, root.Name(), err)
		}
		if err := root.Chmod(s.name, s.perm); err != nil {
			t.Fatalf("chmod %s below %s: %v", s.name, root.Name(), err)
		}
	}
}

// stateDirTOpenRegular opens name below root after checking that the name and the opened file are the same
// regular file. The caller closes the file.
func stateDirTOpenRegular(t *testing.T, root *os.Root, name string) (*os.File, fs.FileInfo) {
	t.Helper()
	named, err := root.Lstat(name)
	if err != nil {
		t.Fatalf("lstat %s below %s: %v", name, root.Name(), err)
	}
	if !named.Mode().IsRegular() {
		t.Fatalf("%s below %s has type %v, want a regular file", name, root.Name(), named.Mode().Type())
	}
	f, err := root.Open(name)
	if err != nil {
		t.Fatalf("open %s below %s: %v", name, root.Name(), err)
	}
	opened, err := f.Stat()
	if err != nil {
		_ = f.Close()
		t.Fatalf("stat the opened %s below %s: %v", name, root.Name(), err)
	}
	if !os.SameFile(named, opened) {
		_ = f.Close()
		t.Fatalf("%s below %s was replaced between lookup and open", name, root.Name())
	}
	return f, opened
}

// stateDirTReadAtMost reads at most limit+1 bytes of f, so a longer file shows up as a mismatch.
func stateDirTReadAtMost(t *testing.T, f *os.File, limit int) []byte {
	t.Helper()
	data, err := io.ReadAll(io.LimitReader(f, int64(limit)+1))
	if err != nil {
		t.Fatalf("read %s: %v", f.Name(), err)
	}
	return data
}

// stateDirTReadRegular reads name below root as stateDirTOpenRegular opens it, at most limit+1 bytes.
func stateDirTReadRegular(t *testing.T, root *os.Root, name string, limit int) (fs.FileInfo, []byte) {
	t.Helper()
	f, info := stateDirTOpenRegular(t, root, name)
	defer func() { _ = f.Close() }()
	return info, stateDirTReadAtMost(t, f, limit)
}

// stateDirTNames lists the names in the directory root holds, sorted.
func stateDirTNames(t *testing.T, root *os.Root) []string {
	t.Helper()
	dir, err := root.Open(".")
	if err != nil {
		t.Fatalf("open %s: %v", root.Name(), err)
	}
	defer func() { _ = dir.Close() }()
	names, err := dir.Readdirnames(-1)
	if err != nil {
		t.Fatalf("list %s: %v", root.Name(), err)
	}
	slices.Sort(names)
	return names
}

// stateDirTAbsent requires name to be missing below root. Only a missing-file error proves that; any other
// lookup error fails the observation.
func stateDirTAbsent(t *testing.T, root *os.Root, name string) {
	t.Helper()
	_, err := root.Lstat(name)
	switch {
	case err == nil:
		t.Errorf("%s below %s exists", name, root.Name())
	case !errors.Is(err, fs.ErrNotExist):
		t.Errorf("lstat %s below %s: %v; only a missing-file error proves absence", name, root.Name(), err)
	}
}

// stateDirTCall runs call and turns a panic into a failure of the current row only. It reports whether call
// returned normally.
func stateDirTCall(t *testing.T, call func()) (returned bool) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("call panicked: %v", r)
		}
	}()
	call()
	return true
}

// stateDirTNewFixture builds a home whose default state directory and a separate override directory each hold
// their own registry, obsolete mode file and context-window document, plus three wired projects (the working
// one, one listed only by the override and one listed only by the default), one missing project listed by
// each registry, Claude settings in all three scopes and a gateway model cache.
//
// The store reads the override the way the code reads every variable: through its injected lookup. It never
// consults the process environment, so t.Setenv would not reach it.
func stateDirTNewFixture(t *testing.T, window stateDirTWindowCase) *stateDirTFixture {
	t.Helper()
	home, overrideParentPath, cacheParentPath, project := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	overrideProject, defaultProject := t.TempDir(), t.TempDir()
	// Names below directories the fixture created and never fills; the registries list them as missing projects.
	overrideMissing := filepath.Join(t.TempDir(), "gone-override")
	defaultMissing := filepath.Join(t.TempDir(), "gone-default")

	wired := `{"env":{"ANTHROPIC_BASE_URL":"` + stateDirTGatewayURL + `"}}` + "\n"
	for _, dir := range []string{project, overrideProject, defaultProject} {
		stateDirTWriteNew(t, filepath.Join(dir, ".claude", "settings.local.json"), wired)
	}
	stateDirTWriteNew(t, filepath.Join(project, ".claude", "settings.json"), `{"env":{"ANTHROPIC_BASE_URL":"`+stateDirTSharedURL+`"}}`+"\n")
	stateDirTWriteNew(t, filepath.Join(home, ".claude", "settings.json"), `{"env":{"ANTHROPIC_BASE_URL":"`+stateDirTUserURL+`"}}`+"\n")

	defaultPath := filepath.Join(home, ".claude", "claude-model-gateway")
	if err := os.Mkdir(defaultPath, 0o700); err != nil {
		t.Fatalf("create the default state directory: %v", err)
	}
	override := filepath.Join(overrideParentPath, stateDirTOverrideDir)
	cacheDir := filepath.Join(cacheParentPath, stateDirTCacheDir)
	for _, dir := range []string{override, cacheDir} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatalf("create %s: %v", dir, err)
		}
	}
	homeRoot := stateDirTOpenRoot(t, home)
	defaultRoot := stateDirTOpenRoot(t, defaultPath)
	overrideParent := stateDirTOpenRoot(t, overrideParentPath)
	cacheParent := stateDirTOpenRoot(t, cacheParentPath)

	// Every default document differs from its override counterpart, and the default registry is not mode
	// 0600, so any rewrite of it changes its bytes, its mode or its identity. Its missing entry also makes a
	// repair aimed at it rewrite it.
	defaults := []stateDirTSentinel{
		{stateDirTRegistryName, `{"projects":[` + stateDirTQuote(t, defaultProject) + `,` + stateDirTQuote(t, defaultMissing) + `]}` + "\n", 0o640},
		{stateDirTModeName, `{"mode":"local"}` + "\n", 0o604},
		{stateDirTWindowName, window.defaultDoc + "\n", 0o644},
	}
	stateDirTPopulate(t, defaultRoot, defaults)
	stateDirTPopulate(t, stateDirTOpenChild(t, overrideParent, stateDirTOverrideDir), []stateDirTSentinel{
		{stateDirTRegistryName, `{"projects":[` + stateDirTQuote(t, overrideProject) + `,` + stateDirTQuote(t, overrideMissing) + `]}` + "\n", 0o600},
		{stateDirTModeName, `{"mode":"user"}` + "\n", 0o600},
		{stateDirTWindowName, window.overrideDoc + "\n", 0o600},
	})
	stateDirTPopulate(t, stateDirTOpenChild(t, cacheParent, stateDirTCacheDir), []stateDirTSentinel{
		{stateDirTCacheName, `{"baseUrl":"` + stateDirTGatewayURL + `","models":[{"id":"` + window.cachedID + `"}]}`, 0o600},
	})

	byPath, err := os.Lstat(defaultPath)
	if err != nil {
		t.Fatalf("lstat the default state directory: %v", err)
	}
	held, err := defaultRoot.Stat(".")
	if err != nil {
		t.Fatalf("stat the held default state directory: %v", err)
	}
	if !byPath.IsDir() || !os.SameFile(byPath, held) {
		t.Fatalf("the default state directory changed while the fixture was being built")
	}
	files := make(map[string]stateDirTSnapshot, len(defaults))
	for _, s := range defaults {
		f, info := stateDirTOpenRegular(t, defaultRoot, s.name)
		t.Cleanup(func() { _ = f.Close() })
		data := stateDirTReadAtMost(t, f, len(s.body))
		if string(data) != s.body || info.Mode().Perm() != s.perm {
			t.Fatalf("fixture %s below the default state directory: mode %v, bytes %q", s.name, info.Mode(), data)
		}
		files[s.name] = stateDirTSnapshot{file: f, info: info, data: data}
	}

	env := map[string]string{"CODEX_GATEWAY_PORT": "49123", "MODEL_GATEWAY_STATE_DIR": override}
	lookup := func(k string) (string, bool) { v, ok := env[k]; return v, ok }
	return &stateDirTFixture{
		store: wiring.Store{
			Paths:   paths.New(lookup, func() (string, error) { return home, nil }, func() (string, error) { return project, nil }),
			Project: project,
			Lookup:  lookup,
		},
		window:          window,
		home:            home,
		project:         project,
		overrideProject: overrideProject,
		overrideMissing: overrideMissing,
		cacheFile:       filepath.Join(cacheDir, stateDirTCacheName),
		homeRoot:        homeRoot,
		defaultRoot:     defaultRoot,
		overrideParent:  overrideParent,
		cacheParent:     cacheParent,
		defaultDir:      held,
		defaultFiles:    files,
	}
}

// stateDirTOverride opens the override directory at its configured name, as it is after the call.
func stateDirTOverride(t *testing.T, fx *stateDirTFixture) *os.Root {
	t.Helper()
	return stateDirTOpenChild(t, fx.overrideParent, stateDirTOverrideDir)
}

// stateDirTAssertDefaultUnchanged requires the default state directory to be the same directory with the same
// mode, to hold the same names, and to hold each file with the same identity, mode and bytes as before the call.
func stateDirTAssertDefaultUnchanged(t *testing.T, fx *stateDirTFixture) {
	t.Helper()
	dir, err := os.Lstat(filepath.Join(fx.home, ".claude", "claude-model-gateway"))
	if err != nil {
		t.Errorf("lstat the default state directory: %v", err)
		return
	}
	if !dir.IsDir() || !os.SameFile(dir, fx.defaultDir) {
		t.Errorf("the default state directory was replaced: now %v", dir.Mode())
		return
	}
	if dir.Mode() != fx.defaultDir.Mode() {
		t.Errorf("default state directory mode = %v, want %v", dir.Mode(), fx.defaultDir.Mode())
	}
	want := slices.Sorted(maps.Keys(fx.defaultFiles))
	if diff := gocmp.Diff(want, stateDirTNames(t, fx.defaultRoot)); diff != "" {
		t.Errorf("names in the default state directory (-want +got):\n%s", diff)
		return
	}
	for _, name := range want {
		before := fx.defaultFiles[name]
		info, data := stateDirTReadRegular(t, fx.defaultRoot, name, len(before.data))
		if !os.SameFile(before.info, info) {
			t.Errorf("default %s was replaced by another file", name)
		}
		if info.Mode() != before.info.Mode() {
			t.Errorf("default %s mode = %v, want %v", name, info.Mode(), before.info.Mode())
		}
		if !bytes.Equal(data, before.data) {
			t.Errorf("default %s bytes (-want +got):\n%s", name, gocmp.Diff(string(before.data), string(data)))
		}
	}
}

// stateDirTAssertCleanedCache runs the model cache cleanup with the production window lookup and requires the
// cache at its configured name to hold the fixture's expected model ID.
func stateDirTAssertCleanedCache(t *testing.T, fx *stateDirTFixture) {
	t.Helper()
	var (
		changed bool
		err     error
	)
	if !stateDirTCall(t, func() { changed, err = fx.store.CleanModelCache(fx.cacheFile, nil) }) {
		return
	}
	if err != nil {
		t.Fatalf("CleanModelCache: %v", err)
	}
	if !changed {
		t.Errorf("CleanModelCache changed = false, want true")
	}
	want := "{\n  \"baseUrl\": \"" + stateDirTGatewayURL + "\",\n  \"models\": [\n    {\n      \"id\": \"" + fx.window.wantID + "\"\n    }\n  ]\n}\n"
	_, got := stateDirTReadRegular(t, stateDirTOpenChild(t, fx.cacheParent, stateDirTCacheDir), stateDirTCacheName, len(want))
	if diff := gocmp.Diff(want, string(got)); diff != "" {
		t.Errorf("model cache (-want +got):\n%s", diff)
	}
}

// TestStateDirectoryOverride checks that a state-directory override moves the project registry, the obsolete
// mode file and the context-window document, that no file of the default state directory changes, and that
// neither the Claude settings files nor the stable launcher move with the override.
func TestStateDirectoryOverride(t *testing.T) {
	tests := map[string]struct {
		window stateDirTWindowCase
		check  func(t *testing.T, fx *stateDirTFixture)
	}{
		"success: recording a wired project appends it to the override registry": {
			// Catches a registry read below the gateway home (the default's project would be listed, and the
			// default registry pruned), a registry write below the gateway home (the override registry would
			// not list the working project), and an override directory moved away from its configured name.
			window: stateDirTOverrideCaps,
			check: func(t *testing.T, fx *stateDirTFixture) {
				var err error
				if !stateDirTCall(t, func() { err = fx.store.RecordProject() }) {
					return
				}
				if err != nil {
					t.Fatalf("RecordProject: %v", err)
				}
				want := "{\n  \"projects\": [\n    " + stateDirTQuote(t, fx.overrideProject) + ",\n    " + stateDirTQuote(t, fx.project) + "\n  ]\n}\n"
				_, got := stateDirTReadRegular(t, stateDirTOverride(t, fx), stateDirTRegistryName, len(want))
				if diff := gocmp.Diff(want, string(got)); diff != "" {
					t.Errorf("override registry (-want +got):\n%s", diff)
				}
			},
		},
		"success: a writable registry scan repairs the override registry": {
			// Catches a repair that rewrites the registry below the gateway home: the override would keep its
			// missing project and the default registry would lose its own.
			window: stateDirTOverrideCaps,
			check: func(t *testing.T, fx *stateDirTFixture) {
				var (
					registrations []wiring.Registration
					pruned        []wiring.Pruned
					err           error
				)
				if !stateDirTCall(t, func() { registrations, pruned, err = fx.store.Projects(false) }) {
					return
				}
				if err != nil {
					t.Fatalf("Projects: %v", err)
				}
				wantRegistrations := []wiring.Registration{{Project: fx.overrideProject, File: filepath.Join(fx.overrideProject, ".claude", "settings.local.json"), Value: stateDirTGatewayURL}}
				if diff := gocmp.Diff(wantRegistrations, registrations); diff != "" {
					t.Errorf("registrations (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff([]wiring.Pruned{{Project: fx.overrideMissing, Reason: "directory is missing"}}, pruned); diff != "" {
					t.Errorf("pruned (-want +got):\n%s", diff)
				}
				want := "{\n  \"projects\": [\n    " + stateDirTQuote(t, fx.overrideProject) + "\n  ]\n}\n"
				_, got := stateDirTReadRegular(t, stateDirTOverride(t, fx), stateDirTRegistryName, len(want))
				if diff := gocmp.Diff(want, string(got)); diff != "" {
					t.Errorf("override registry (-want +got):\n%s", diff)
				}
			},
		},
		"success: retiring the obsolete mode file removes the override's wiring.json": {
			// Catches retirement below the gateway home: the override's wiring.json would survive and the
			// default's would be gone.
			window: stateDirTOverrideCaps,
			check: func(t *testing.T, fx *stateDirTFixture) {
				var removed bool
				if !stateDirTCall(t, func() { removed = fx.store.RetireModeConfig() }) {
					return
				}
				if !removed {
					t.Errorf("RetireModeConfig() = false, want true")
				}
				stateDirTAbsent(t, stateDirTOverride(t, fx), stateDirTModeName)
			},
		},
		"success: model cache cleanup applies the override's Codex cap": {
			// Catches a window lookup below the gateway home or nowhere: the default document and the built-in
			// default both leave Codex above 200000 tokens, so the cached [1m] spelling would already be
			// canonical and the cache would stay as it is.
			window: stateDirTOverrideCaps,
			check:  stateDirTAssertCleanedCache,
		},
		"success: model cache cleanup applies the override's uncapped Codex window": {
			// Catches a fixed 200000 Codex cap applied whenever an override is set, without reading the override's
			// document, and a window lookup below the gateway home, whose document caps Codex at 200000: either
			// keeps the cached spelling without [1m].
			window: stateDirTOverrideUncaps,
			check:  stateDirTAssertCleanedCache,
		},
		"success: settings files keep their paths below the project and the home": {
			// Catches settings paths derived from the state directory: a file looked up below the override does
			// not exist, so its definition would be missing from the resolution.
			window: stateDirTOverrideCaps,
			check: func(t *testing.T, fx *stateDirTFixture) {
				var (
					got wiring.Resolution
					err error
				)
				if !stateDirTCall(t, func() { got, err = fx.store.EffectiveBaseURL() }) {
					return
				}
				if err != nil {
					t.Fatalf("EffectiveBaseURL: %v", err)
				}
				want := wiring.Resolution{
					Winner: &wiring.Definition{Source: "project-local", File: filepath.Join(fx.project, ".claude", "settings.local.json"), Value: stateDirTGatewayURL},
					Shadowed: []wiring.Definition{
						{Source: "project-shared", File: filepath.Join(fx.project, ".claude", "settings.json"), Value: stateDirTSharedURL},
						{Source: "user", File: filepath.Join(fx.home, ".claude", "settings.json"), Value: stateDirTUserURL},
					},
				}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("EffectiveBaseURL (-want +got):\n%s", diff)
				}
			},
		},
		"success: an explicit user write changes the user settings below the home": {
			// Catches a settings write published below the state directory after reading the right file: the
			// user settings would keep the foreign URL and a settings file would appear below the override.
			window: stateDirTOverrideCaps,
			check: func(t *testing.T, fx *stateDirTFixture) {
				var err error
				if !stateDirTCall(t, func() { err = fx.store.WriteEnv("user", "default", false) }) {
					return
				}
				if err != nil {
					t.Fatalf("WriteEnv: %v", err)
				}
				_, data := stateDirTReadRegular(t, stateDirTOpenChild(t, fx.homeRoot, ".claude"), "settings.json", stateDirTSettingsBound)
				if len(data) > stateDirTSettingsBound {
					t.Fatalf("user settings exceed %d bytes", stateDirTSettingsBound)
				}
				var doc struct {
					Env map[string]any `json:"env"`
				}
				if err := json.Unmarshal(data, &doc); err != nil {
					t.Fatalf("decode the user settings %q: %v", data, err)
				}
				if diff := gocmp.Diff(any(stateDirTGatewayURL), doc.Env["ANTHROPIC_BASE_URL"]); diff != "" {
					t.Errorf("user settings ANTHROPIC_BASE_URL (-want +got):\n%s", diff)
				}
				override := stateDirTOverride(t, fx)
				for _, name := range []string{"settings.json", "settings.local.json", ".claude"} {
					stateDirTAbsent(t, override, name)
				}
			},
		},
		"success: the readiness hook names the stable launcher below the home": {
			// Catches a launcher path derived from the state directory: the hook would name bin/model-gateway
			// below the override instead of the stable launcher below the gateway home.
			window: stateDirTOverrideCaps,
			check: func(t *testing.T, fx *stateDirTFixture) {
				var (
					out []byte
					err error
				)
				if !stateDirTCall(t, func() { out, err = fx.store.SyncReadinessHooks([]byte("{}"), true) }) {
					return
				}
				if err != nil {
					t.Fatalf("SyncReadinessHooks: %v", err)
				}
				var doc struct {
					Hooks map[string][]struct {
						Hooks []stateDirTHook `json:"hooks"`
					} `json:"hooks"`
				}
				if err := json.Unmarshal(out, &doc); err != nil {
					t.Fatalf("decode %q: %v", out, err)
				}
				got := map[string][]string{}
				for event, groups := range doc.Hooks {
					for _, group := range groups {
						for _, hook := range group.Hooks {
							got[event] = append(got[event], hook.Command)
						}
					}
				}
				launcher := filepath.Join(fx.home, ".claude", "claude-model-gateway", "bin", "model-gateway")
				want := map[string][]string{"SessionStart": {launcher}, "UserPromptSubmit": {launcher}}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("readiness hook commands (-want +got):\n%s", diff)
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			fx := stateDirTNewFixture(t, tt.window)
			tt.check(t, fx)
			stateDirTAssertDefaultUnchanged(t, fx)
		})
	}
}
