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

package doctor_test

import (
	json "encoding/json/v2"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/zchee/claude-code-model-gateway/internal/doctor"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/wiring"
)

// Fixture spellings. Every path below is relative to the row's own temporary root and uses forward slashes.
const (
	// docITLegacyURL is the retired endpoint; only this exact spelling is a legacy definition.
	docITLegacyURL = "http://api.anthropic.com"
	// docITDefaultURL is the gateway's default loopback URL: a definite definition that is not legacy.
	docITDefaultURL = "http://127.0.0.1:18764"

	docITStart = "# >>> model-gateway RC compatibility >>>"
	docITEnd   = "# <<< model-gateway RC compatibility <<<"

	docITHosts    = "etc/hosts"
	docITRegistry = "state/wired-projects.json"
	docITUser     = "home/.claude/settings.json"
	docITLocal    = "/.claude/settings.local.json"
	docITShared   = "/.claude/settings.json"
	docITCurrent  = "cur"

	// docITMissing leaves the hosts override path absent.
	docITMissing = "\x00missing"
	// docITDirectory plants an empty directory where a file is read: a read error that is not "no such file",
	// whatever the account running the test may read.
	docITDirectory = "\x00directory"
)

// docITKind is the place of a definition in a project's precedence chain.
type docITKind string

const (
	docITProcess docITKind = "process"
	docITKLocal  docITKind = "local"
	docITKShared docITKind = "shared"
	docITKUser   docITKind = "user"
)

// docITWant is one expected finding. Project and File are relative to the row's root; File is empty for the
// process environment. The contract does not say which project names the process finding or the one finding kept
// from several equal ones, so Project is not compared for a process finding or when AnyProject is set; the file,
// the source, the state and the order still are.
type docITWant struct {
	Project, File string
	Kind          docITKind
	Effective     bool
	Known         bool
	AnyProject    bool
}

// docITCase is one row: what the fixture holds before the call and what Inspect must return.
type docITCase struct {
	// hosts is the content of the hosts override file, docITMissing or docITDirectory.
	hosts string
	// env adds process environment entries to the fixture's own environment.
	env map[string]string
	// files maps a relative path to its content, or to docITDirectory.
	files map[string]string
	// dirs lists extra directories to create (registered projects that hold no settings).
	dirs []string
	// recorded, when non-nil, writes the registry with these projects (relative names), in this order.
	recorded []string

	wantBlock bool
	wantURLs  []docITWant
	wantErr   bool
}

// docITSources checks that Source names a definition's place in the chain consistently: the contract fixes
// that each finding carries its source, not the spelling, so a row asserts that one place always has one
// non-empty spelling and that two places never share one.
type docITSources struct {
	byKind map[docITKind]string
	byName map[string]docITKind
}

func docITEffective(project string, kind docITKind, file string) docITWant {
	return docITWant{Project: project, File: file, Kind: kind, Effective: true, Known: true}
}

func docITShadowed(project string, kind docITKind, file string) docITWant {
	return docITWant{Project: project, File: file, Kind: kind, Known: true}
}

func docITUnknown(project string, kind docITKind, file string) docITWant {
	return docITWant{Project: project, File: file, Kind: kind}
}

// docITAnyProject marks a finding kept from several equal ones in different projects.
func docITAnyProject(w docITWant) docITWant {
	w.AnyProject = true
	return w
}

// docITProjectOpen reports whether the contract leaves the finding's Project open.
func (w docITWant) docITProjectOpen() bool {
	return w.AnyProject || w.Kind == docITProcess
}

// docITSettings is a settings document whose env defines ANTHROPIC_BASE_URL as value.
func docITSettings(value string) string {
	return `{"env":{"ANTHROPIC_BASE_URL":` + strconv.Quote(value) + `}}` + "\n"
}

// docITHostsText joins hosts lines with LF and ends the text with one.
func docITHostsText(lines ...string) string {
	return strings.Join(lines, "\n") + "\n"
}

// docITRun runs every row against its own fixture and checks the findings, the error and that no path below
// the fixture root changed.
func docITRun(t *testing.T, tests map[string]docITCase) {
	t.Helper()
	sources := &docITSources{byKind: map[docITKind]string{}, byName: map[string]docITKind{}}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			root, rootDir := docITBuild(t, tt)
			before := docITSnapshot(t, rootDir, nil)

			lookup := docITLookup(root, tt.env)
			current := filepath.Join(root, docITCurrent)
			resolver := paths.New(lookup, func() (string, error) {
				return "", errors.New("the account home is not available to this fixture")
			}, func() (string, error) { return current, nil })
			store := wiring.Store{Paths: resolver, Project: current, Lookup: lookup}

			got, ok, err := docITInspect(t, resolver, store)
			if ok {
				if (err != nil) != tt.wantErr {
					t.Errorf("Inspect error = %v, want error: %t", err, tt.wantErr)
				}
				docITCheck(t, root, tt, got, sources)
			}

			after := docITSnapshot(t, rootDir, before)
			if diff := gocmp.Diff(before, after, cmpopts.IgnoreUnexported(docITEntry{})); diff != "" {
				t.Errorf("fixture changed during Inspect (-before +after):\n%s", diff)
			}
		})
	}
}

// docITInspect calls Inspect and turns a panic into a failure of this row only.
func docITInspect(t *testing.T, resolver paths.Resolver, store wiring.Store) (got doctor.Findings, ok bool, err error) {
	t.Helper()
	defer func() {
		if p := recover(); p != nil {
			t.Errorf("Inspect panicked: %v", p)
			ok = false
		}
	}()
	got, err = doctor.Inspect(resolver, store)
	return got, true, err
}

func docITCheck(t *testing.T, root string, tt docITCase, got doctor.Findings, sources *docITSources) {
	t.Helper()
	want := doctor.Findings{HostsFile: filepath.Join(root, filepath.FromSlash(docITHosts)), HasBlock: tt.wantBlock}
	for _, w := range tt.wantURLs {
		file := ""
		if w.File != "" {
			file = filepath.Join(root, filepath.FromSlash(w.File))
		}
		project := filepath.Join(root, filepath.FromSlash(w.Project))
		if w.docITProjectOpen() {
			project = ""
		}
		want.URLs = append(want.URLs, doctor.URLFinding{
			Project:         project,
			File:            file,
			Effective:       w.Effective,
			PrecedenceKnown: w.Known,
		})
	}
	stripped := got
	stripped.URLs = slices.Clone(got.URLs)
	for i := range stripped.URLs {
		stripped.URLs[i].Source = ""
		if i < len(tt.wantURLs) && tt.wantURLs[i].docITProjectOpen() {
			stripped.URLs[i].Project = ""
		}
	}
	if diff := gocmp.Diff(want, stripped, cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("Inspect findings mismatch, Source compared separately, Project left open where the contract does (-want +got):\n%s", diff)
		return
	}
	for i, u := range got.URLs {
		kind := tt.wantURLs[i].Kind
		switch {
		case u.Source == "":
			t.Errorf("finding %d (%s) has an empty Source", i, kind)
		case sources.byKind[kind] != "" && sources.byKind[kind] != u.Source:
			t.Errorf("finding %d: Source %q for a %s definition, but an earlier finding of that place used %q", i, u.Source, kind, sources.byKind[kind])
		case sources.byName[u.Source] != "" && sources.byName[u.Source] != kind:
			t.Errorf("finding %d: Source %q names a %s definition, but an earlier finding used it for %s", i, u.Source, kind, sources.byName[u.Source])
		default:
			sources.byKind[kind] = u.Source
			sources.byName[u.Source] = kind
		}
	}
}

// docITLookup is the row's whole process environment: the home, the state directory and the hosts override
// all point into the fixture, so neither the account's home nor the system hosts file is ever named. The Claude
// config directory is a different fixture directory from home/.claude, because user settings live below the home
// whatever that override says.
func docITLookup(root string, extra map[string]string) func(string) (string, bool) {
	env := map[string]string{
		"HOME":                     filepath.Join(root, "home"),
		"USERPROFILE":              filepath.Join(root, "home"),
		"CLAUDE_CONFIG_DIR":        filepath.Join(root, "claude-config"),
		"MODEL_GATEWAY_STATE_DIR":  filepath.Join(root, "state"),
		"CODEX_GATEWAY_HOSTS_FILE": filepath.Join(root, filepath.FromSlash(docITHosts)),
	}
	maps.Copy(env, extra)
	return func(key string) (string, bool) {
		v, ok := env[key]
		return v, ok
	}
}

// docITBuild creates the row's tree below a fresh temporary directory, spelled by its real path so every
// project has one spelling, and opens that directory as a root before the call.
func docITBuild(t *testing.T, tt docITCase) (string, *os.Root) {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("resolve the fixture root: %v", err)
	}
	for _, dir := range append([]string{"home", "state", "etc", docITCurrent}, tt.dirs...) {
		docITMkdir(t, filepath.Join(root, filepath.FromSlash(dir)))
	}
	files := map[string]string{}
	maps.Copy(files, tt.files)
	if tt.hosts != docITMissing {
		files[docITHosts] = tt.hosts
	}
	if tt.recorded != nil {
		projects := make([]string, len(tt.recorded))
		for i, p := range tt.recorded {
			projects[i] = filepath.Join(root, filepath.FromSlash(p))
		}
		data, err := json.Marshal(map[string][]string{"projects": projects})
		if err != nil {
			t.Fatalf("encode the registry: %v", err)
		}
		files[docITRegistry] = string(data) + "\n"
	}
	for name, content := range files {
		file := filepath.Join(root, filepath.FromSlash(name))
		docITMkdir(t, filepath.Dir(file))
		if content == docITDirectory {
			docITMkdir(t, file)
			continue
		}
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatalf("write %s: %v", file, err)
		}
		if err := os.Chmod(file, 0o640); err != nil {
			t.Fatalf("chmod %s: %v", file, err)
		}
	}
	rootDir, err := os.OpenRoot(root)
	if err != nil {
		t.Fatalf("open the fixture root: %v", err)
	}
	t.Cleanup(func() { _ = rootDir.Close() })
	return root, rootDir
}

func docITMkdir(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("create %s: %v", dir, err)
	}
}

// docITEntry is the observable state of one path below the fixture root.
type docITEntry struct {
	Mode    fs.FileMode
	ModTime time.Time
	Size    int64
	Data    string
	Names   []string
	info    fs.FileInfo
}

// docITSnapshot records every path below the root through the root handle opened before the call. With
// before set, it descends only into names recorded there, checks that each path is still the same file of the
// same type, and reads a file no further than its earlier size plus one byte; a name that appeared shows up
// in its directory's Names and is never opened.
func docITSnapshot(t *testing.T, root *os.Root, before map[string]docITEntry) map[string]docITEntry {
	t.Helper()
	out := map[string]docITEntry{}
	var walk func(name string)
	walk = func(name string) {
		info, err := root.Lstat(name)
		if err != nil {
			t.Errorf("observe %s: %v", name, err)
			return
		}
		prior, known := before[name]
		if before != nil && (!known || !os.SameFile(prior.info, info)) {
			t.Errorf("observe %s: no longer the file the fixture created", name)
			return
		}
		entry := docITEntry{Mode: info.Mode(), ModTime: info.ModTime(), Size: info.Size(), info: info}
		switch {
		case info.IsDir():
			names := docITReadDir(t, root, name, info)
			entry.Names = names
			out[name] = entry
			for _, child := range names {
				path := filepath.Join(name, child)
				if _, ok := before[path]; before != nil && !ok {
					continue
				}
				walk(path)
			}
			return
		case info.Mode().IsRegular():
			limit := info.Size()
			if before != nil {
				limit = prior.Size
			}
			entry.Data = docITReadFile(t, root, name, info, limit)
		}
		out[name] = entry
	}
	walk(".")
	return out
}

func docITReadDir(t *testing.T, root *os.Root, name string, info fs.FileInfo) []string {
	t.Helper()
	f, err := root.Open(name)
	if err != nil {
		t.Errorf("open directory %s: %v", name, err)
		return nil
	}
	defer func() { _ = f.Close() }()
	if opened, err := f.Stat(); err != nil || !os.SameFile(opened, info) {
		t.Errorf("open directory %s: the opened directory is not the observed one (%v)", name, err)
		return nil
	}
	entries, err := f.ReadDir(-1)
	if err != nil {
		t.Errorf("list %s: %v", name, err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	slices.Sort(names)
	return names
}

func docITReadFile(t *testing.T, root *os.Root, name string, info fs.FileInfo, limit int64) string {
	t.Helper()
	f, err := root.Open(name)
	if err != nil {
		t.Errorf("open %s: %v", name, err)
		return ""
	}
	defer func() { _ = f.Close() }()
	if opened, err := f.Stat(); err != nil || !os.SameFile(opened, info) || !opened.Mode().IsRegular() {
		t.Errorf("open %s: the opened file is not the observed regular file (%v)", name, err)
		return ""
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		t.Errorf("read %s: %v", name, err)
	}
	return string(data)
}
