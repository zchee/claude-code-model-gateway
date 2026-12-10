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

package contextwindow_test

import (
	"bytes"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/contextwindow"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

// Fixture paths, relative to the fixture root and slash-separated. The home holds the user settings and, with no
// state override, the gateway state directory; the working directory is the project the report reads its session
// settings from.
const (
	ctxwTUserSettings   = "home/.claude/settings.json"
	ctxwTClaudeDir      = "home/.claude"
	ctxwTStateDir       = "home/.claude/claude-model-gateway"
	ctxwTStateFile      = "home/.claude/claude-model-gateway/context-window.json"
	ctxwTRegistry       = "home/.claude/claude-model-gateway/wired-projects.json"
	ctxwTLocalSettings  = "work/.claude/settings.local.json"
	ctxwTSharedSettings = "work/.claude/settings.json"
	ctxwTProject        = "proj"
	ctxwTProjectLocal   = "proj/.claude/settings.local.json"
	ctxwTProjectShared  = "proj/.claude/settings.json"
	ctxwTOtherProject   = "other"
	ctxwTOtherLocal     = "other/.claude/settings.local.json"

	// ctxwTWired is project-local settings that point Claude Code at the gateway's default address.
	ctxwTWired = `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`
	// ctxwTWiredHook is wired project-local settings that also hold a personal hook, which every edit must keep.
	ctxwTWiredHook = `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"},"hooks":{"Stop":[{"hooks":[{"type":"command","command":"echo personal"}]}]}}`

	// ctxwTEmptyRegistry is the registry's serialization with no project, which bounds the read of a registry the
	// command rewrote.
	ctxwTEmptyRegistry = "{\n  \"projects\": []\n}\n"
)

// Report and diagnostic lines the contract fixes, reused across the tests.
const (
	ctxwTClaudeDefault = "context window claude: full (1M through the [1m] alias pins) [default]; native window 1000000; exact compaction trigger unverified (native engine headroom applies)"
	ctxwTClaudeFull    = "context window claude: full (1M through the [1m] alias pins) [saved]; native window 1000000; exact compaction trigger unverified (native engine headroom applies)"
	ctxwTClaude500k    = "context window claude: 500000 (autoCompactWindow in project-wired settings) [saved]; native window 500000; exact compaction trigger unverified (native engine headroom applies)"
	ctxwTCodexDefault  = "context window codex: 272000 cap [default]; compacts past 187000; OpenAI bills input above 272k tokens at 2x; the crossing turn and compaction request can still exceed 272k and pay double"
	ctxwTCodexFull     = "context window codex: full (each model's backend window, compacting 40000 below it) [saved]; OpenAI bills input above 272k tokens at 2x; requests past 272k pay double"
	ctxwTCodex200k     = "context window codex: 200000 cap [saved]; compacts past 115000; OpenAI bills input above 272k tokens at 2x; the crossing turn and compaction request can still exceed 272k and pay double"
	ctxwTGrokDefault   = "context window grok: full (each model's backend window, compacting 40000 below it) [default]"
	ctxwTGrokFull      = "context window grok: full (each model's backend window, compacting 40000 below it) [saved]"
	ctxwTGrok200k      = "context window grok: 200000 cap [saved]; compacts past 115000"
	ctxwTSavedLine     = "saved context windows to {state}"
	ctxwTRestart       = "The running gateway serves new Codex and Grok windows after it restarts (stop, then ensure). Restart open Claude Code sessions to pick up a Claude change."
	ctxwTUsage         = "model-gateway: context-window expects --claude, --codex, or --grok followed by a token count or full; --codex-compact-at or --grok-compact-at accepts tokens or cap\n"
	ctxwTRefusal       = "model-gateway: a Claude context window cap is written as autoCompactWindow into each project-wired .claude/settings.local.json, and no project is wired to the gateway at project scope. Run /model-gateway:model-gateway, then use its env --write-project command inside the project first; nothing was saved.\n"
)

// ctxwTReadinessEvents are the hook events whose groups the gateway's settings writer maintains in a wired file.
var ctxwTReadinessEvents = []string{"SessionStart", "UserPromptSubmit"}

// ctxwTFixture is one row's private tree: a home, a working directory, optional projects and a closed environment.
// Every file operation goes through fd, a directory descriptor on the tree's root opened when the row starts, and
// descends one component at a time without following symbolic links.
type ctxwTFixture struct {
	root string
	fd   int
	env  map[string]string
	// data holds the bytes the fixture wrote, by relative path; an unchanged file must still hold them.
	data map[string]string
	// cwdErr makes the working-directory lookup fail; cwdCalls counts the lookups.
	cwdErr   bool
	cwdCalls int
	// onSaved changes the environment once the saved line has been written to the log stream.
	onSaved map[string]string
}

func ctxwTNew(t *testing.T) *ctxwTFixture {
	t.Helper()
	root := t.TempDir()
	fd, err := unix.Open(root, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open fixture root: %v", err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	f := &ctxwTFixture{root: root, fd: fd, data: map[string]string{}}
	f.mkdirs(t, "home")
	f.mkdirs(t, "work")
	f.env = map[string]string{"HOME": f.abs("home")}
	return f
}

// openRoot opens the held root again through "." so that each caller gets its own open file description, and so its
// own directory cursor; a duplicated descriptor would share the cursor of every earlier listing.
func (f *ctxwTFixture) openRoot() (int, error) {
	fd, err := unix.Openat(f.fd, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, fmt.Errorf("open fixture root: %w", err)
	}
	return fd, nil
}

// abs returns the absolute spelling of a fixture-relative path, as the command and its reports name it.
func (f *ctxwTFixture) abs(rel string) string {
	return f.root + "/" + rel
}

// openDir opens the directory rel below the root, one component at a time, never following a symbolic link. With
// create, missing components are created. With after, every opened component must be the object the enumeration
// recorded under its name. The caller closes the returned descriptor.
func (f *ctxwTFixture) openDir(rel string, create bool, after map[string]ctxwTNode) (int, error) {
	fd, err := f.openRoot()
	if err != nil {
		return -1, err
	}
	if rel == "." || rel == "" {
		return fd, nil
	}
	cur := ""
	for comp := range strings.SplitSeq(rel, "/") {
		cur = path.Join(cur, comp)
		if create {
			if err := unix.Mkdirat(fd, comp, 0o755); err != nil && !errors.Is(err, unix.EEXIST) {
				_ = unix.Close(fd)
				return -1, fmt.Errorf("create %s: %w", cur, err)
			}
		}
		next, err := unix.Openat(fd, comp, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		_ = unix.Close(fd)
		if err != nil {
			return -1, fmt.Errorf("open directory %s: %w", cur, err)
		}
		fd = next
		if after != nil {
			var st unix.Stat_t
			if err := unix.Fstat(fd, &st); err != nil {
				_ = unix.Close(fd)
				return -1, fmt.Errorf("stat directory %s: %w", cur, err)
			}
			if got := ctxwTNodeOf(&st); got.Kind != "dir" || got.ID != after[cur].ID {
				_ = unix.Close(fd)
				return -1, fmt.Errorf("directory %s is not the object the enumeration recorded", cur)
			}
		}
	}
	return fd, nil
}

func (f *ctxwTFixture) mkdirs(t *testing.T, rel string) {
	t.Helper()
	fd, err := f.openDir(rel, true, nil)
	if err != nil {
		t.Fatalf("create %s: %v", rel, err)
	}
	_ = unix.Close(fd)
}

// write creates a new fixture file, and its parent directories, and records its bytes.
func (f *ctxwTFixture) write(t *testing.T, rel, data string) {
	t.Helper()
	dir, base := path.Split(rel)
	parent, err := f.openDir(strings.TrimSuffix(dir, "/"), true, nil)
	if err != nil {
		t.Fatalf("create parent of %s: %v", rel, err)
	}
	defer func() { _ = unix.Close(parent) }()
	fd, err := unix.Openat(parent, base, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o644)
	if err != nil {
		t.Fatalf("create %s: %v", rel, err)
	}
	file := os.NewFile(uintptr(fd), rel)
	_, err = io.WriteString(file, data)
	if err := errors.Join(err, file.Close()); err != nil {
		t.Fatalf("write %s: %v", rel, err)
	}
	f.data[rel] = data
}

// register lists project directories in the gateway's project registry, in the given order.
func (f *ctxwTFixture) register(t *testing.T, projects ...string) {
	t.Helper()
	list := make([]string, len(projects))
	for i, p := range projects {
		list[i] = f.abs(p)
	}
	data, err := json.Marshal(map[string][]string{"projects": list})
	if err != nil {
		t.Fatalf("encode registry: %v", err)
	}
	f.write(t, ctxwTRegistry, string(data))
}

// oversizeRegistry makes the project registry a sparse file one byte above the registry reader's 16 MiB bound, so
// that any enumeration of registered projects fails whether or not it would rewrite the registry. Its identity and
// size, not its bytes, are checked afterwards.
func (f *ctxwTFixture) oversizeRegistry(t *testing.T) {
	t.Helper()
	f.write(t, ctxwTRegistry, "")
	delete(f.data, ctxwTRegistry)
	parent, err := f.openDir(ctxwTStateDir, false, nil)
	if err != nil {
		t.Fatalf("open state directory: %v", err)
	}
	defer func() { _ = unix.Close(parent) }()
	fd, err := unix.Openat(parent, path.Base(ctxwTRegistry), unix.O_WRONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open registry: %v", err)
	}
	if err := errors.Join(unix.Ftruncate(fd, 16<<20+1), unix.Close(fd)); err != nil {
		t.Fatalf("grow registry: %v", err)
	}
}

// expand replaces {state}, {project} and {other} with the absolute paths of the state file and of the two projects'
// local settings, as the log names them.
func (f *ctxwTFixture) expand(lines []string) []string {
	names := strings.NewReplacer("{state}", f.abs(ctxwTStateFile), "{project}", f.abs(ctxwTProjectLocal), "{other}", f.abs(ctxwTOtherLocal))
	out := make([]string, len(lines))
	for i, line := range lines {
		out[i] = names.Replace(line)
	}
	return out
}

// ctxwTStdin fails the row if the command reads its input, which it never needs.
type ctxwTStdin struct{ t *testing.T }

func (r ctxwTStdin) Read([]byte) (int, error) {
	r.t.Errorf("Run read call.Stdin")
	return 0, io.EOF
}

// ctxwTLog records the log stream and applies the fixture's onSaved environment change right after the write that
// completes the saved line, path and line feed included, however the line was split across writes.
type ctxwTLog struct {
	buf bytes.Buffer
	f   *ctxwTFixture
}

func (w *ctxwTLog) Write(p []byte) (int, error) {
	n, err := w.buf.Write(p)
	if w.f.onSaved != nil && strings.Contains(w.buf.String(), "saved context windows to "+w.f.abs(ctxwTStateFile)+"\n") {
		maps.Copy(w.f.env, w.f.onSaved)
		w.f.onSaved = nil
	}
	return n, err
}

// call builds the command's input from the fixture alone: the environment is the fixture's map, the home lookup
// fails so that only HOME locates the home, and the working directory is the fixture's work directory. The process
// facts the command never needs fail the row when used.
func (f *ctxwTFixture) call(t *testing.T, log, output, diagnostics io.Writer) cmdctx.Call {
	lookup := func(key string) (string, bool) {
		v, ok := f.env[key]
		return v, ok
	}
	home := func() (string, error) { return "", errors.New("fixture: the home comes from HOME") }
	work := f.abs("work")
	cwd := func() (string, error) {
		f.cwdCalls++
		if f.cwdErr {
			return "", errors.New("fixture: the working directory is unavailable")
		}
		return work, nil
	}
	return cmdctx.Call{
		Paths:  paths.New(lookup, home, cwd),
		Lookup: lookup,
		Environ: func() []string {
			t.Errorf("Run enumerated the environment through call.Environ")
			return nil
		},
		Executable: func() (string, error) {
			t.Errorf("Run asked for its executable through call.Executable")
			return "", errors.New("fixture: no executable")
		},
		Version: func() string {
			t.Errorf("Run asked for its version through call.Version")
			return ""
		},
		Cwd:     cwd,
		Stdin:   ctxwTStdin{t: t},
		Streams: argscan.Streams{Log: log, Output: output, Error: diagnostics},
	}
}

// ctxwTResult is what one command run produced.
type ctxwTResult struct {
	status                   int
	log, output, diagnostics string
}

// run executes the command with the argument tokens as the root would scan them. A panic fails only this row.
func (f *ctxwTFixture) run(t *testing.T, tokens ...string) (res ctxwTResult, ok bool) {
	t.Helper()
	log := &ctxwTLog{f: f}
	var output, diagnostics bytes.Buffer
	pairs := slices.Collect(argscan.Scan(tokens).Pairs())
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("Run(%q) panicked: %v", tokens, r)
			ok = false
		}
	}()
	res.status = contextwindow.Run(t.Context(), f.call(t, log, &output, &diagnostics), pairs)
	res.log, res.output, res.diagnostics = log.buf.String(), output.String(), diagnostics.String()
	return res, true
}

// ctxwTID identifies one filesystem object.
type ctxwTID struct{ Dev, Ino uint64 }

// ctxwTNode is what the enumeration records for one name, from fstatat without following links and without opening
// the object.
type ctxwTNode struct {
	Kind  string
	ID    ctxwTID
	Nlink uint64
	Size  int64
	Perm  uint32
}

func ctxwTNodeOf(st *unix.Stat_t) ctxwTNode {
	kind := "other"
	switch uint32(st.Mode) & unix.S_IFMT {
	case unix.S_IFDIR:
		kind = "dir"
	case unix.S_IFREG:
		kind = "file"
	case unix.S_IFLNK:
		kind = "symlink"
	}
	return ctxwTNode{Kind: kind, ID: ctxwTID{Dev: uint64(st.Dev), Ino: uint64(st.Ino)}, Nlink: uint64(st.Nlink), Size: st.Size, Perm: uint32(st.Mode) & 0o7777}
}

// enumerate records every name of the fixture's own tree before any run. Only directories are opened, with
// O_DIRECTORY and O_NOFOLLOW, to list them; no other object is opened.
func (f *ctxwTFixture) enumerate(t *testing.T) map[string]ctxwTNode {
	t.Helper()
	tree, _ := f.scan(t, nil, nil)
	return tree
}

// scan lists the tree below the root through a fresh root descriptor. With a permitted tree (name to kind), every
// name is checked against it, and every pinned directory against its pinned identity, before anything below it is
// opened: a name that is not permitted, has another kind or replaces a pinned directory is reported, left unopened and
// not descended into, and scan returns false.
func (f *ctxwTFixture) scan(t *testing.T, permitted map[string]string, pinned map[string]ctxwTNode) (map[string]ctxwTNode, bool) {
	t.Helper()
	tree := map[string]ctxwTNode{}
	fd, err := f.openRoot()
	if err != nil {
		t.Fatalf("scan fixture tree: %v", err)
	}
	clean := true
	reject := func(format string, args ...any) {
		t.Errorf(format, args...)
		clean = false
	}
	if err := f.list(fd, "", tree, permitted, pinned, reject); err != nil {
		t.Fatalf("scan fixture tree: %v", err)
	}
	return tree, clean
}

// list records the entries of the directory open on fd, which it closes, and descends into the subdirectories that
// pass the checks described at scan.
func (f *ctxwTFixture) list(fd int, rel string, tree map[string]ctxwTNode, permitted map[string]string, pinned map[string]ctxwTNode, reject func(string, ...any)) error {
	dir := os.NewFile(uintptr(fd), "fixture/"+rel)
	defer func() { _ = dir.Close() }()
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return fmt.Errorf("list %q: %w", rel, err)
	}
	slices.Sort(names)
	for _, name := range names {
		child := path.Join(rel, name)
		var st unix.Stat_t
		if err := unix.Fstatat(fd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return fmt.Errorf("stat %s: %w", child, err)
		}
		node := ctxwTNodeOf(&st)
		if permitted != nil {
			kind, ok := permitted[child]
			switch {
			case !ok:
				reject("unexpected %s %s after the run (not opened)", node.Kind, child)
				continue
			case node.Kind != kind:
				reject("%s is a %s after the run, want a %s (not opened)", child, node.Kind, kind)
				continue
			case node.Kind == "dir" && pinned[child].Kind == "dir" && node.ID != pinned[child].ID:
				reject("directory %s was replaced by another object (not opened)", child)
				continue
			}
		}
		tree[child] = node
		if node.Kind != "dir" {
			continue
		}
		sub, err := unix.Openat(fd, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			return fmt.Errorf("open directory %s: %w", child, err)
		}
		var opened unix.Stat_t
		if err := unix.Fstat(sub, &opened); err != nil || ctxwTNodeOf(&opened).ID != node.ID {
			_ = unix.Close(sub)
			return fmt.Errorf("directory %s changed while it was listed", child)
		}
		if err := f.list(sub, child, tree, permitted, pinned, reject); err != nil {
			return err
		}
	}
	return nil
}

// readFile reads rel after checking, through its verified parents, that it is a regular file with one link that is
// the object the enumeration recorded, both before and after opening it without following links or blocking. The
// read is bounded by bound bytes plus one.
func (f *ctxwTFixture) readFile(rel string, bound int, after map[string]ctxwTNode) (string, error) {
	dir, base := path.Split(rel)
	parent, err := f.openDir(strings.TrimSuffix(dir, "/"), false, after)
	if err != nil {
		return "", err
	}
	defer func() { _ = unix.Close(parent) }()
	want := after[rel]
	check := func(st *unix.Stat_t) error {
		got := ctxwTNodeOf(st)
		switch {
		case got.Kind != "file":
			return fmt.Errorf("%s is a %s, not a regular file", rel, got.Kind)
		case got.Nlink != 1:
			return fmt.Errorf("%s has %d links", rel, got.Nlink)
		case got.ID != want.ID:
			return fmt.Errorf("%s is not the object the enumeration recorded", rel)
		case got.Size > int64(bound):
			return fmt.Errorf("%s holds %d bytes, above its bound of %d", rel, got.Size, bound)
		}
		return nil
	}
	var st unix.Stat_t
	if err := unix.Fstatat(parent, base, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return "", fmt.Errorf("stat %s: %w", rel, err)
	}
	if err := check(&st); err != nil {
		return "", err
	}
	fd, err := unix.Openat(parent, base, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return "", fmt.Errorf("open %s: %w", rel, err)
	}
	file := os.NewFile(uintptr(fd), rel)
	defer func() { _ = file.Close() }()
	if err := unix.Fstat(fd, &st); err != nil {
		return "", fmt.Errorf("stat open %s: %w", rel, err)
	}
	if err := check(&st); err != nil {
		return "", err
	}
	data, err := io.ReadAll(io.LimitReader(file, int64(bound)+1))
	if err != nil {
		return "", fmt.Errorf("read %s: %w", rel, err)
	}
	if len(data) > bound {
		return "", fmt.Errorf("%s grew above its bound of %d bytes while it was read", rel, bound)
	}
	return string(data), nil
}

// check compares the tree after a run with the tree pinned before it. It first builds the permitted tree (every
// pinned name with its kind, every output as a file and the output's missing parent directories) and scans against
// it, so that no unexpected name is opened. Only when the structure matches does it read: every pinned file that is
// not an output must be the same object with the same link count, size and, for a file the fixture wrote, bytes;
// outputs maps each file the run may create or replace to its read bound. check returns the enumeration and the bytes
// of every output.
func (f *ctxwTFixture) check(t *testing.T, pinned map[string]ctxwTNode, outputs map[string]int) (map[string]ctxwTNode, map[string]string) {
	t.Helper()
	permitted := map[string]string{}
	for rel, n := range pinned {
		permitted[rel] = n.Kind
	}
	for rel := range outputs {
		permitted[rel] = "file"
		for d := path.Dir(rel); d != "."; d = path.Dir(d) {
			if _, ok := permitted[d]; !ok {
				permitted[d] = "dir"
			}
		}
	}
	after, clean := f.scan(t, permitted, pinned)
	for _, rel := range slices.Sorted(maps.Keys(permitted)) {
		if _, ok := after[rel]; !ok {
			t.Errorf("%s is missing after the run, or lies below a rejected name", rel)
			clean = false
		}
	}
	if !clean {
		// No content is read from a tree whose structure is not the permitted one.
		return after, map[string]string{}
	}
	for _, rel := range slices.Sorted(maps.Keys(pinned)) {
		before, now := pinned[rel], after[rel]
		if _, out := outputs[rel]; out || now.Kind != before.Kind {
			continue
		}
		if now.ID != before.ID {
			t.Errorf("%s was replaced by another object", rel)
			continue
		}
		if before.Kind != "file" {
			continue
		}
		if now.Nlink != before.Nlink || now.Size != before.Size {
			t.Errorf("%s changed: links %d -> %d, size %d -> %d", rel, before.Nlink, now.Nlink, before.Size, now.Size)
			continue
		}
		data, known := f.data[rel]
		if !known {
			continue
		}
		got, err := f.readFile(rel, len(data), after)
		if err != nil {
			t.Errorf("read unchanged %s: %v", rel, err)
			continue
		}
		if got != data {
			t.Errorf("%s changed (-before +after):\n%s", rel, gocmp.Diff(data, got))
		}
	}
	outs := map[string]string{}
	for _, rel := range slices.Sorted(maps.Keys(outputs)) {
		if after[rel].Kind != "file" {
			continue
		}
		data, err := f.readFile(rel, outputs[rel], after)
		if err != nil {
			t.Errorf("read output %s: %v", rel, err)
			continue
		}
		outs[rel] = data
	}
	return after, outs
}

// ctxwTExpect is what one run must produce.
type ctxwTExpect struct {
	status int
	// diagnostics is the exact standard error, unless oneDiagnostic asks only for one nonempty
	// "model-gateway: " line whose wording the contract leaves free.
	diagnostics   string
	oneDiagnostic bool
	// log is the exact log stream, one line feed after each line; see ctxwTFixture.expand.
	log []string
	// state is the expected state file after the run; empty means the state file must not change or appear.
	state string
	// caps maps each project-local settings file the run must rewrite to its expected autoCompactWindow, nil for
	// absent. Any other project file must not change.
	caps map[string]any
	// registry allows the enumeration to rewrite a registry whose projects are no longer wired; it must then hold
	// an empty project list.
	registry bool
}

// verify checks a run's streams and the tree against the tree pinned before the run, and returns the enumeration and
// the bytes of the files the run rewrote.
func (f *ctxwTFixture) verify(t *testing.T, pinned map[string]ctxwTNode, res ctxwTResult, e ctxwTExpect) (map[string]ctxwTNode, map[string]string) {
	t.Helper()
	if res.status != e.status {
		t.Errorf("status = %d, want %d", res.status, e.status)
	}
	if e.oneDiagnostic {
		// One diagnostic: the prefix, a nonblank body that may continue over further lines (a wrapped error), and a
		// final line feed. A later line that starts with the prefix is a second diagnostic. A temporary directory's
		// name may hold a line feed, so the fixture root is replaced by a placeholder without one before that search.
		body, prefixed := strings.CutPrefix(res.diagnostics, "model-gateway: ")
		body, terminated := strings.CutSuffix(body, "\n")
		unrooted := strings.ReplaceAll(body, f.root, "<fixture-root>")
		if !prefixed || !terminated || strings.TrimSpace(body) == "" || strings.Contains(unrooted, "\nmodel-gateway: ") {
			t.Errorf("standard error = %q, want one nonblank diagnostic starting with %q and ending with a line feed", res.diagnostics, "model-gateway: ")
		}
	} else if res.diagnostics != e.diagnostics {
		t.Errorf("standard error = %q, want %q", res.diagnostics, e.diagnostics)
	}
	if res.output != "" {
		t.Errorf("standard output = %q, want it empty", res.output)
	}
	wantLog := ""
	if len(e.log) != 0 {
		wantLog = strings.Join(f.expand(e.log), "\n") + "\n"
	}
	if diff := gocmp.Diff(wantLog, res.log); diff != "" {
		t.Errorf("log stream (-want +got):\n%s", diff)
	}
	outputs := map[string]int{}
	if e.state != "" {
		outputs[ctxwTStateFile] = len(e.state)
	}
	for rel := range e.caps {
		outputs[rel] = f.settingsBound(t, f.data[rel])
	}
	if e.registry {
		outputs[ctxwTRegistry] = len(ctxwTEmptyRegistry)
	}
	after, outs := f.check(t, pinned, outputs)
	if got, ok := outs[ctxwTStateFile]; ok && got != e.state {
		t.Errorf("state file (-want +got):\n%s", gocmp.Diff(e.state, got))
	}
	for _, rel := range slices.Sorted(maps.Keys(e.caps)) {
		if got, ok := outs[rel]; ok {
			ctxwTCheckProjectCap(t, rel, f.data[rel], got, e.caps[rel])
		}
	}
	if got, ok := outs[ctxwTRegistry]; ok {
		var registry map[string]any
		if err := json.Unmarshal([]byte(got), &registry); err != nil {
			t.Errorf("registry after the run is not a JSON object: %v\n%s", err, got)
		} else if diff := gocmp.Diff(map[string]any{"projects": []any{}}, map[string]any{"projects": registry["projects"]}); diff != "" {
			t.Errorf("registry project list after the run (-want +got):\n%s", diff)
		}
	}
	return after, outs
}

// settingsBound bounds the read of a project settings file the command rewrote, from the fixture's own input: four
// times the input bytes covers re-indenting every one of them, a cap member is at most 32 bytes, and each of the two
// readiness hook groups holds the JSON-escaped path of the gateway binary under this fixture's home once, plus at
// most 512 bytes of fixed structure and indentation.
func (f *ctxwTFixture) settingsBound(t *testing.T, before string) int {
	t.Helper()
	bin, err := json.Marshal(f.abs("home") + "/.claude/claude-model-gateway/bin/model-gateway")
	if err != nil {
		t.Fatalf("encode gateway binary path: %v", err)
	}
	return 4*len(before) + 32 + len(ctxwTReadinessEvents)*(len(bin)+512)
}

// ctxwTDecode parses a settings file's bytes as a JSON object.
func ctxwTDecode(t *testing.T, name, data string) map[string]any {
	t.Helper()
	var object map[string]any
	if err := json.Unmarshal([]byte(data), &object); err != nil {
		t.Fatalf("%s is not a JSON object: %v\n%s", name, err, data)
	}
	return object
}

// ctxwTCheckProjectCap checks a project settings file the command was allowed to rewrite: its autoCompactWindow is
// want (nil for absent) and every other member is as it was, personal hooks included. Only the readiness hook groups
// the gateway's settings writer adds to a wired file, under events the file did not hold, are not compared.
func ctxwTCheckProjectCap(t *testing.T, name, before, after string, want any) {
	t.Helper()
	old, got := ctxwTDecode(t, name, before), ctxwTDecode(t, name, after)
	gotCap, has := got["autoCompactWindow"]
	if want == nil && has {
		t.Errorf("%s autoCompactWindow = %v, want it removed", name, gotCap)
	}
	if want != nil && !gocmp.Equal(gotCap, want) {
		t.Errorf("%s autoCompactWindow = %#v (present %t), want %#v", name, gotCap, has, want)
	}
	delete(old, "autoCompactWindow")
	delete(got, "autoCompactWindow")
	oldHooks, _ := old["hooks"].(map[string]any)
	if hooks, ok := got["hooks"].(map[string]any); ok {
		for _, event := range ctxwTReadinessEvents {
			if _, held := oldHooks[event]; !held {
				delete(hooks, event)
			}
		}
		if _, had := old["hooks"]; !had && len(hooks) == 0 {
			delete(got, "hooks")
		}
	}
	if diff := gocmp.Diff(old, got); diff != "" {
		t.Errorf("%s changed outside autoCompactWindow and the gateway's readiness hooks (-before +after):\n%s", name, diff)
	}
}
