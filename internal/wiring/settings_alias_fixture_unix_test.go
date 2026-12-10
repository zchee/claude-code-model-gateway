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

//go:build unix

package wiring

import (
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-model-gateway/internal/paths"
)

// wgTReadBound bounds every read of a file a row did not plant itself; every fixture document is far smaller.
const wgTReadBound = 1 << 16

// wgTLinkBound bounds a symbolic link target read back by a row.
const wgTLinkBound = 4096

// wgTWiredBody is a settings document wired to the fixture's gateway URL and holding no readiness hook.
const wgTWiredBody = `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:49123"}}` + "\n"

// wgTDir is a directory a row created itself, held open from before the call under test so that every later
// fixture operation names an entry of this directory instead of a path the unit under test could have replaced.
type wgTDir struct {
	fd   int
	path string
}

// wgTRoot opens a fresh temporary directory for one row.
func wgTRoot(t *testing.T) wgTDir {
	t.Helper()
	path := t.TempDir()
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open row directory %s: %v", path, err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	return wgTDir{fd: fd, path: path}
}

// mkdir creates a new subdirectory of d exclusively and holds it open.
func (d wgTDir) mkdir(t *testing.T, name string) wgTDir {
	t.Helper()
	if err := unix.Mkdirat(d.fd, name, 0o700); err != nil {
		t.Fatalf("create directory %s: %v", d.file(name), err)
	}
	fd, err := unix.Openat(d.fd, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open directory %s: %v", d.file(name), err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	return wgTDir{fd: fd, path: filepath.Join(d.path, name)}
}

// file is the path the unit under test is given for the entry name of d.
func (d wgTDir) file(name string) string { return filepath.Join(d.path, name) }

// create writes a new regular file exclusively, with mode applied whatever the umask is.
func (d wgTDir) create(t *testing.T, name, body string, mode uint32) {
	t.Helper()
	fd, err := unix.Openat(d.fd, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, mode)
	if err != nil {
		t.Fatalf("create %s: %v", d.file(name), err)
	}
	f := os.NewFile(uintptr(fd), d.file(name))
	defer func() { _ = f.Close() }()
	if _, err := f.WriteString(body); err != nil {
		t.Fatalf("write %s: %v", d.file(name), err)
	}
	if err := unix.Fchmod(fd, mode); err != nil {
		t.Fatalf("chmod %s: %v", d.file(name), err)
	}
}

// symlink creates a new symbolic link name in d whose target is spelled exactly as target.
func (d wgTDir) symlink(t *testing.T, target, name string) {
	t.Helper()
	if err := unix.Symlinkat(target, d.fd, name); err != nil {
		t.Fatalf("symlink %s -> %s: %v", d.file(name), target, err)
	}
}

// wgTEntry is what a row observed at one name of a held directory.
type wgTEntry struct {
	Absent  bool
	Link    string
	Regular bool
	// Dev, Ino and Nlink identify a regular file; they decide which file may be read, never an assertion.
	Dev, Ino, Nlink uint64
	Mode            uint32
	Data            string
	// Over is set when the file held more bytes than the read was bounded to; Data then holds only the bound.
	Over bool
}

// lookup looks name up in d without following a link. Only "no such file" proves absence; any other lookup
// failure fails the row. A symbolic link's target is read back, bounded.
func (d wgTDir) lookup(t *testing.T, name string) (wgTEntry, unix.Stat_t) {
	t.Helper()
	var st unix.Stat_t
	err := unix.Fstatat(d.fd, name, &st, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return wgTEntry{Absent: true}, st
	}
	if err != nil {
		t.Fatalf("look up %s: %v", d.file(name), err)
	}
	switch st.Mode & unix.S_IFMT {
	case unix.S_IFLNK:
		buf := make([]byte, wgTLinkBound+1)
		n, err := unix.Readlinkat(d.fd, name, buf)
		if err != nil {
			t.Fatalf("read link %s: %v", d.file(name), err)
		}
		if n > wgTLinkBound {
			t.Fatalf("link %s is longer than %d bytes", d.file(name), wgTLinkBound)
		}
		return wgTEntry{Link: string(buf[:n])}, st
	case unix.S_IFREG:
		return wgTEntry{Regular: true, Dev: uint64(st.Dev), Ino: st.Ino, Nlink: uint64(st.Nlink), Mode: uint32(st.Mode) & 0o7777}, st
	}
	t.Fatalf("%s is neither a regular file nor a symbolic link (mode %#o)", d.file(name), st.Mode)
	return wgTEntry{}, st
}

// read opens the regular file that lookup found at name without following a link, requires the opened file to be
// the one looked up, and reads at most bound plus one byte.
func (d wgTDir) read(t *testing.T, name string, e wgTEntry, bound int) wgTEntry {
	t.Helper()
	fd, err := unix.Openat(d.fd, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open %s: %v", d.file(name), err)
	}
	f := os.NewFile(uintptr(fd), d.file(name))
	defer func() { _ = f.Close() }()
	var opened unix.Stat_t
	if err := unix.Fstat(fd, &opened); err != nil {
		t.Fatalf("stat opened %s: %v", d.file(name), err)
	}
	if uint64(opened.Dev) != e.Dev || opened.Ino != e.Ino || opened.Mode&unix.S_IFMT != unix.S_IFREG {
		t.Fatalf("%s changed between its lookup and its open", d.file(name))
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(bound)+1))
	if err != nil {
		t.Fatalf("read %s: %v", d.file(name), err)
	}
	e.Over = len(data) > bound
	if e.Over {
		data = data[:bound]
	}
	e.Data = string(data)
	return e
}

// observe records what a row planted at name before the call: absent, a link, or a regular file and its bytes.
func (d wgTDir) observe(t *testing.T, name string, bound int) wgTEntry {
	t.Helper()
	e, _ := d.lookup(t, name)
	if !e.Regular {
		return e
	}
	return d.read(t, name, e, bound)
}

// wgTKeepMode selects whether unchanged also compares the permission bits.
type wgTKeepMode bool

// unchanged fails the row unless name still is what before recorded: still absent, a link with the same target,
// or a regular file with the same bytes (and permission bits when keepMode is set). The file may have been replaced
// by an equivalent one; its identity is not compared. A file is read only when it is the one recorded before the
// call or a singly linked file; a multiply linked replacement could be a link to a file the row does not own, so
// it is reported without being read.
func (d wgTDir) unchanged(t *testing.T, name string, before wgTEntry, keepMode wgTKeepMode) {
	t.Helper()
	after, _ := d.lookup(t, name)
	switch {
	case before.Absent || !before.Regular:
		if after != before {
			t.Errorf("%s changed:\nbefore %+v\nafter  %+v", d.file(name), before, after)
		}
		return
	case !after.Regular:
		t.Errorf("%s is no longer a regular file: %+v", d.file(name), after)
		return
	case (after.Dev != before.Dev || after.Ino != before.Ino) && after.Nlink != 1:
		t.Errorf("%s was replaced by a file with %d links; not read", d.file(name), after.Nlink)
		return
	}
	after = d.read(t, name, after, len(before.Data))
	if after.Data != before.Data || after.Over {
		t.Errorf("%s bytes changed (longer than before: %v):\nbefore %q\nafter  %q", d.file(name), after.Over, before.Data, after.Data)
	}
	if keepMode && after.Mode != before.Mode {
		t.Errorf("%s mode changed from %#o to %#o", d.file(name), before.Mode, after.Mode)
	}
}

// written returns the bytes of a regular file the unit under test wrote at name, refusing a multiply linked file
// before reading it.
func (d wgTDir) written(t *testing.T, name string) string {
	t.Helper()
	got, _ := d.lookup(t, name)
	if !got.Regular || got.Nlink != 1 {
		t.Fatalf("%s is not a singly linked regular file: %+v", d.file(name), got)
	}
	got = d.read(t, name, got, wgTReadBound)
	if got.Over {
		t.Fatalf("%s is longer than %d bytes", d.file(name), wgTReadBound)
	}
	return got.Data
}

// createHeld creates a new regular file exclusively, like create, and keeps its descriptor open for the row, so a
// later rewrite reaches exactly the file the row created whatever its name has come to mean.
func (d wgTDir) createHeld(t *testing.T, name, body string, mode uint32) wgTHeldFile {
	t.Helper()
	fd, err := unix.Openat(d.fd, name, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, mode)
	if err != nil {
		t.Fatalf("create %s: %v", d.file(name), err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	if err := unix.Fchmod(fd, mode); err != nil {
		t.Fatalf("chmod %s: %v", d.file(name), err)
	}
	held := wgTHeldFile{fd: fd, path: d.file(name)}
	if err := held.rewrite(body); err != nil {
		t.Fatalf("write %s: %v", held.path, err)
	}
	return held
}

// wgTHeldFile is a regular file the row created, reached only through the descriptor kept from its creation.
type wgTHeldFile struct {
	fd   int
	path string
}

// rewrite replaces the whole content of the held file through its descriptor; it never reopens a name.
func (h wgTHeldFile) rewrite(body string) error {
	if err := unix.Ftruncate(h.fd, 0); err != nil {
		return err
	}
	for off := 0; off < len(body); {
		n, err := unix.Pwrite(h.fd, []byte(body[off:]), int64(off))
		if err != nil {
			return err
		}
		off += n
	}
	return nil
}

// wgTRelative returns a relative spelling of d as the test process's working directory sees it. Before any call it
// proves that both the kernel's resolution of that spelling and its lexical join with os.Getwd (what filepath.Abs
// uses) name the directory the row holds open, so a unit under test that resolves the relative home either way
// writes only inside the row. A working directory reached through links can make the two disagree for one base;
// the physical and the reported spellings of the working directory are both tried.
func wgTRelative(t *testing.T, d wgTDir) string {
	t.Helper()
	var held unix.Stat_t
	if err := unix.Fstat(d.fd, &held); err != nil {
		t.Fatalf("stat held %s: %v", d.path, err)
	}
	reported, err := os.Getwd()
	if err != nil {
		t.Fatalf("working directory: %v", err)
	}
	physical, err := filepath.EvalSymlinks(reported)
	if err != nil {
		t.Fatalf("resolve working directory %s: %v", reported, err)
	}
	names := func(spelling string) bool {
		var st unix.Stat_t
		return unix.Stat(spelling, &st) == nil && st.Dev == held.Dev && st.Ino == held.Ino
	}
	for _, base := range []string{physical, reported} {
		rel, err := filepath.Rel(base, d.path)
		if err != nil || filepath.IsAbs(rel) || rel == "." {
			continue
		}
		if names(rel) && names(filepath.Join(reported, rel)) {
			return rel
		}
	}
	t.Fatalf("no relative spelling of %s from working directory %s (physical %s) resolves to the row's directory both by the kernel and lexically", d.path, reported, physical)
	return ""
}

// wgTFixture is one row's private home and project, and a store whose user settings, gateway home and registry
// all lie below home.
type wgTFixture struct {
	root, home, homeClaude, project, projectClaude wgTDir
	store                                          Store
	// env is the store's environment; a row may respell HOME before its call.
	env map[string]string
	// gatewayHome is <home>/.claude/claude-model-gateway, created by the fixture with a placeholder file at
	// bin/model-gateway that is never executed; binDev and binIno identify that placeholder.
	gatewayHome    wgTDir
	binDev, binIno uint64
}

const (
	wgTUser   = "settings.json"
	wgTLocal  = "settings.local.json"
	wgTShared = "settings.json"
)

// wgTNewFixture builds a fresh fixture. With relativeHome the store's HOME is a relative spelling of the row's home
// directory, proved by wgTRelative to resolve into it.
func wgTNewFixture(t *testing.T, relativeHome bool) *wgTFixture {
	t.Helper()
	root := wgTRoot(t)
	home := root.mkdir(t, "home")
	homeClaude := home.mkdir(t, ".claude")
	project := root.mkdir(t, "project")
	projectClaude := project.mkdir(t, ".claude")
	gatewayHome := homeClaude.mkdir(t, "claude-model-gateway")
	bin := gatewayHome.mkdir(t, "bin")
	bin.create(t, "model-gateway", "placeholder, never executed\n", 0o600)
	placeholder, _ := bin.lookup(t, "model-gateway")
	homeValue := home.path
	if relativeHome {
		homeValue = wgTRelative(t, home)
	}
	env := map[string]string{"CODEX_GATEWAY_PORT": "49123", "HOME": homeValue}
	lookup := func(k string) (string, bool) { v, ok := env[k]; return v, ok }
	return &wgTFixture{
		root: root, home: home, homeClaude: homeClaude, project: project, projectClaude: projectClaude,
		store: Store{
			Paths:   paths.New(lookup, func() (string, error) { return home.path, nil }, func() (string, error) { return project.path, nil }),
			Project: project.path,
			Lookup:  lookup,
		},
		env: env, gatewayHome: gatewayHome, binDev: placeholder.Dev, binIno: placeholder.Ino,
	}
}

// wgTCall runs one call of the unit under test and turns a panic into a failure of the calling row only.
func wgTCall(t *testing.T, call func() error) (err error) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("the call panicked: %v", r)
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return call()
}

// wgTDecode parses a settings document the unit wrote.
func wgTDecode(t *testing.T, raw string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatalf("settings document %q: %v", raw, err)
	}
	return m
}

// wgTReadinessEntries returns every hook under the two readiness events of a settings document. Fixture documents
// start without hooks, so every entry found was emitted by the call. Bytes that are not a JSON object hold no entry.
func wgTReadinessEntries(raw []byte) map[string][]any {
	var doc map[string]any
	if json.Unmarshal(raw, &doc) != nil {
		return nil
	}
	hooks, _ := doc["hooks"].(map[string]any)
	entries := map[string][]any{}
	for _, event := range []string{"SessionStart", "UserPromptSubmit"} {
		groups, _ := hooks[event].([]any)
		for _, group := range groups {
			g, _ := group.(map[string]any)
			list, _ := g["hooks"].([]any)
			entries[event] = append(entries[event], list...)
		}
	}
	return entries
}

// readinessProblems lists every readiness entry of a settings document that is not the gateway's readiness hook in
// its required form: a command hook whose command names this fixture's placeholder binary and whose only argument
// is readiness-gate. With requireHook, an event without any entry is a problem too.
func (f *wgTFixture) readinessProblems(t *testing.T, raw string, requireHook bool) []string {
	t.Helper()
	wgTDecode(t, raw)
	entries := wgTReadinessEntries([]byte(raw))
	var problems []string
	for _, event := range []string{"SessionStart", "UserPromptSubmit"} {
		for _, hook := range entries[event] {
			h, _ := hook.(map[string]any)
			command, _ := h["command"].(string)
			args, _ := h["args"].([]any)
			if h["type"] != "command" || !f.namesBinary(command) || len(args) != 1 || args[0] != "readiness-gate" {
				problems = append(problems, fmt.Sprintf("%s: %v", event, hook))
			}
		}
		if requireHook && len(entries[event]) == 0 {
			problems = append(problems, event+": no readiness hook")
		}
	}
	return problems
}

// namesBinary reports whether command is an absolute path that the system resolves to this fixture's placeholder
// at <home>/.claude/claude-model-gateway/bin/model-gateway. The spelling is not cleaned first: every component must
// resolve, so a linked temporary-directory prefix is accepted and a missing component followed by ".." is not.
// Only a stat is made of the path; nothing is opened or run.
func (f *wgTFixture) namesBinary(command string) bool {
	if !filepath.IsAbs(command) {
		return false
	}
	var named unix.Stat_t
	return unix.Stat(command, &named) == nil && named.Mode&unix.S_IFMT == unix.S_IFREG && uint64(named.Dev) == f.binDev && named.Ino == f.binIno
}
