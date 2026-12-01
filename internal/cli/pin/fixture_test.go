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

package pin_test

import (
	"bytes"
	"cmp"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/pin"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
)

// pinCLITBase stands for the row's private base directory in fixture contents, expected output and
// expected file contents.
const pinCLITBase = "{base}"

// The lines the source prints after every successful override change (lib/commands.js:1101-1102).
const (
	pinCLITSaved   = "saved Claude alias pins to {base}/state/pins.json\n"
	pinCLITApplied = "Applied the pin change to registered wired projects. Restart open Claude Code sessions to pick it up.\n"
)

// The diagnostics a rejected pair produces (lib/commands.js:1078,1084), with the prefix the source's
// die adds (lib/commands.js:241).
const (
	pinCLITUsage         = "model-gateway: pin expects --opus, --sonnet, or --fable followed by a model id or default\n"
	pinCLITInvalidOpus   = "model-gateway: invalid opus pin: use a non-empty model id without whitespace or shell characters\n"
	pinCLITInvalidSonnet = "model-gateway: invalid sonnet pin: use a non-empty model id without whitespace or shell characters\n"
	pinCLITInvalidFable  = "model-gateway: invalid fable pin: use a non-empty model id without whitespace or shell characters\n"
)

// pinCLITWiredSettings is a project settings file that selects the gateway on its default public port, holding
// one opus pin given by its argument.
func pinCLITWiredSettings(opus string) string {
	return `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764","ANTHROPIC_DEFAULT_OPUS_MODEL":"` + opus + `"}}` + "\n"
}

// pinCLITKind is the type of a fixture path.
type pinCLITKind int

const (
	pinCLITAbsent pinCLITKind = iota
	pinCLITRegular
	pinCLITDirectory
	pinCLITSymlink
	// pinCLITHardLink is only created, never observed: a second name for the file named by data, made
	// after every other fixture. It is observed as the regular file it is.
	pinCLITHardLink
)

func (k pinCLITKind) String() string {
	return [...]string{"absent", "regular file", "directory", "symbolic link", "hard link"}[k]
}

// pinCLITNode is one path below the base directory: a fixture to create before Run, or what the row
// expects to find after it.
type pinCLITNode struct {
	kind pinCLITKind
	// data is a regular file's contents, a symbolic link's target, or the existing path a hard link names.
	data string
	// mode holds permission bits. A created file or directory gets exactly these bits; in an
	// expectation, zero leaves the bits unchecked.
	mode fs.FileMode
}

// pinCLITFixture is one row's private directory tree. root is opened on the base directory before Run,
// so every path the row creates or observes is resolved below the directory the row created.
type pinCLITFixture struct {
	base string
	root *os.Root
}

// pinCLITNewFixture creates the row's base directory and the given paths below it. Parent directories
// are created with mode 0700; hard links are made last, so that the file they name exists.
func pinCLITNewFixture(t *testing.T, nodes map[string]pinCLITNode) pinCLITFixture {
	t.Helper()
	base := t.TempDir()
	root, err := os.OpenRoot(base)
	if err != nil {
		t.Fatalf("open the row's base directory: %v", err)
	}
	t.Cleanup(func() { _ = root.Close() })
	f := pinCLITFixture{base: base, root: root}
	names := slices.Sorted(maps.Keys(nodes))
	slices.SortStableFunc(names, func(a, b string) int {
		return cmp.Compare(pinCLITBoolInt(nodes[a].kind == pinCLITHardLink), pinCLITBoolInt(nodes[b].kind == pinCLITHardLink))
	})
	for _, name := range names {
		node := nodes[name]
		if err := root.MkdirAll(path.Dir(name), 0o700); err != nil {
			t.Fatalf("create the parent of %s: %v", name, err)
		}
		switch node.kind {
		case pinCLITRegular:
			err = root.WriteFile(name, []byte(f.expand(node.data)), node.mode)
			if err == nil {
				err = root.Chmod(name, node.mode)
			}
		case pinCLITDirectory:
			err = root.MkdirAll(name, node.mode)
			if err == nil {
				err = root.Chmod(name, node.mode)
			}
		case pinCLITSymlink:
			err = root.Symlink(node.data, name)
		case pinCLITHardLink:
			err = root.Link(node.data, name)
		default:
			err = fmt.Errorf("cannot create a %v", node.kind)
		}
		if err != nil {
			t.Fatalf("create the fixture %s: %v", name, err)
		}
	}
	return f
}

// pinCLITBoolInt orders false before true.
func pinCLITBoolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// expand replaces the base placeholder with the row's base directory.
func (f pinCLITFixture) expand(s string) string {
	return strings.ReplaceAll(s, pinCLITBase, f.base)
}

// pinCLITResult is the status Run returned and what it wrote to each stream.
type pinCLITResult struct {
	Code           int
	Stdout, Stderr string
}

// run calls Run with the row's arguments, split into pairs the way the root's pair scan splits them,
// and with process facts that point only below the base directory: the state directory override, the
// home and the working directory. The Claude binary named to any probe is a path that does not exist.
// A panic fails the row instead of the test binary, and ok is then false.
func (f pinCLITFixture) run(t *testing.T, args []string) (result pinCLITResult, ok bool) {
	t.Helper()
	home := filepath.Join(f.base, "home")
	env := map[string]string{
		"HOME":                     home,
		"MODEL_GATEWAY_STATE_DIR":  filepath.Join(f.base, "state"),
		"CODEX_GATEWAY_CLAUDE_BIN": filepath.Join(f.base, "bin", "claude-absent"),
	}
	lookup := func(key string) (string, bool) {
		value, found := env[key]
		return value, found
	}
	scan := argscan.Scan(args)
	var stdout, stderr bytes.Buffer
	call := cmdctx.Call{
		Paths:  paths.New(lookup, func() (string, error) { return home, nil }, func() (string, error) { return f.base, nil }),
		Lookup: lookup,
		Environ: func() []string {
			environ := make([]string, 0, len(env))
			for _, key := range slices.Sorted(maps.Keys(env)) {
				environ = append(environ, key+"="+env[key])
			}
			return environ
		},
		Executable: func() (string, error) { return filepath.Join(f.base, "bin", "model-gateway"), nil },
		Version:    func() string { return "0.0.0-fixture" },
		Cwd:        func() (string, error) { return f.base, nil },
		Stdin:      strings.NewReader(""),
		ReadInput:  func(context.Context) ([]byte, error) { return nil, nil },
		Streams:    scan.Streams(&stdout, &stderr),
	}
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("Run(%q) panicked: %v", args, r)
			ok = false
		}
	}()
	code := pin.Run(t.Context(), call, slices.Collect(scan.Pairs()))
	return pinCLITResult{Code: code, Stdout: stdout.String(), Stderr: stderr.String()}, true
}

// observe returns what name is below the base directory. Only "no such file" counts as absence; any
// other lookup error fails the row. A regular file is opened only after Lstat showed a regular file,
// its identity is compared with the opened descriptor, and at most limit+1 bytes are read. ok is false
// when the observation failed.
func (f pinCLITFixture) observe(t *testing.T, name string, limit int) (node pinCLITNode, ok bool) {
	t.Helper()
	info, err := f.root.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return pinCLITNode{kind: pinCLITAbsent}, true
	}
	if err != nil {
		t.Errorf("lstat %s: %v", name, err)
		return pinCLITNode{}, false
	}
	node.mode = info.Mode().Perm()
	switch {
	case info.Mode().IsDir():
		node.kind = pinCLITDirectory
		return node, true
	case info.Mode()&fs.ModeSymlink != 0:
		node.kind = pinCLITSymlink
		if node.data, err = f.root.Readlink(name); err != nil {
			t.Errorf("readlink %s: %v", name, err)
			return pinCLITNode{}, false
		}
		return node, true
	case !info.Mode().IsRegular():
		t.Errorf("%s is %v, not a file, directory or link this row can observe", name, info.Mode().Type())
		return pinCLITNode{}, false
	}
	node.kind = pinCLITRegular
	file, err := f.root.Open(name)
	if err != nil {
		t.Errorf("open %s: %v", name, err)
		return pinCLITNode{}, false
	}
	defer func() { _ = file.Close() }()
	opened, err := file.Stat()
	if err != nil || !os.SameFile(info, opened) {
		t.Errorf("%s changed between lstat and open (stat error %v)", name, err)
		return pinCLITNode{}, false
	}
	data, err := io.ReadAll(io.LimitReader(file, int64(limit)+1))
	if err != nil {
		t.Errorf("read %s: %v", name, err)
		return pinCLITNode{}, false
	}
	node.data = string(data)
	return node, true
}

// checkNodes compares every expected path with what is below the base directory after Run.
func (f pinCLITFixture) checkNodes(t *testing.T, want map[string]pinCLITNode) {
	t.Helper()
	for name, w := range want {
		w.data = f.expand(w.data)
		got, ok := f.observe(t, name, len(w.data))
		if !ok {
			continue
		}
		if w.mode == 0 {
			got.mode = 0
		}
		if w.kind == pinCLITAbsent || w.kind == pinCLITDirectory {
			got.data = ""
		}
		if diff := gocmp.Diff(w, got, gocmp.AllowUnexported(pinCLITNode{})); diff != "" {
			t.Errorf("%s after Run (-want +got):\n%s", name, diff)
		}
	}
}

// pinCLITSettingsLimit bounds the read of a project settings file whose env members a row compares.
const pinCLITSettingsLimit = 64 << 10

// checkEnv compares the env members of each expected settings file after Run. The file's formatting
// belongs to the settings writer, so only the decoded members are compared.
func (f pinCLITFixture) checkEnv(t *testing.T, want map[string]map[string]string) {
	t.Helper()
	for name, env := range want {
		got, ok := f.observe(t, name, pinCLITSettingsLimit)
		if !ok {
			continue
		}
		if got.kind != pinCLITRegular {
			t.Errorf("%s after Run is %v, want a regular settings file", name, got.kind)
			continue
		}
		if len(got.data) > pinCLITSettingsLimit {
			t.Errorf("%s after Run is larger than %d bytes", name, pinCLITSettingsLimit)
			continue
		}
		var settings struct {
			Env map[string]string `json:"env"`
		}
		if err := json.Unmarshal([]byte(got.data), &settings); err != nil {
			t.Errorf("decode %s after Run: %v\n%s", name, err, got.data)
			continue
		}
		if diff := gocmp.Diff(env, settings.Env); diff != "" {
			t.Errorf("env of %s after Run (-want +got):\n%s", name, diff)
		}
	}
}

// checkRegistry compares the projects recorded in the state directory's project registry after Run with
// want, in order. The registry's formatting belongs to its writer, so only the decoded list is compared.
func (f pinCLITFixture) checkRegistry(t *testing.T, want []string) {
	t.Helper()
	if want == nil {
		return
	}
	got, ok := f.observe(t, "state/wired-projects.json", pinCLITSettingsLimit)
	if !ok {
		return
	}
	if got.kind != pinCLITRegular || len(got.data) > pinCLITSettingsLimit {
		t.Errorf("the project registry after Run is %v of %d bytes, want a regular file within %d bytes", got.kind, len(got.data), pinCLITSettingsLimit)
		return
	}
	var registry struct {
		Projects []string `json:"projects"`
	}
	if err := json.Unmarshal([]byte(got.data), &registry); err != nil {
		t.Errorf("decode the project registry after Run: %v\n%s", err, got.data)
		return
	}
	expanded := make([]string, len(want))
	for i, project := range want {
		expanded[i] = f.expand(project)
	}
	if diff := gocmp.Diff(expanded, registry.Projects); diff != "" {
		t.Errorf("registered projects after Run (-want +got):\n%s", diff)
	}
}

// pinCLITCheckDiagnostic fails the row unless stderr is exactly one operational diagnostic: the gateway prefix, a
// reason and one LF.
func pinCLITCheckDiagnostic(t *testing.T, stderr string) {
	t.Helper()
	reason, prefixed := strings.CutPrefix(stderr, "model-gateway: ")
	line, terminated := strings.CutSuffix(reason, "\n")
	if !prefixed || !terminated || line == "" || strings.Contains(line, "\n") {
		t.Errorf("stderr = %q, want exactly one line \"model-gateway: <reason>\\n\"", stderr)
	}
}
