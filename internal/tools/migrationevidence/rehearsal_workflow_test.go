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

package main

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
	"unicode"

	gocmp "github.com/google/go-cmp/cmp"
	yaml "go.yaml.in/yaml/v3"
)

// These rows read the checked-in rehearsal workflow, the checks workflow, the Makefile, the test evidence wrapper, the
// evidence wrapper and the port plan as text or decoded YAML. The leaves run no command, dispatch nothing and need no
// network; the package's TestMain still runs the venue guard first. Every negative row first requires an unchanged
// copy of the same files to pass the same inspection, then changes one thing in the copy and requires the inspection
// to report exactly that fault. A row whose change must stay accepted requires no finding after the change.

// The repository root, relative to this package's directory, which is the working directory of its tests.
var rwfTRepo = filepath.Join("..", "..", "..")

const (
	rwfTWorkflowDir = ".github/workflows"
	rwfTRehearsal   = ".github/workflows/migration-rehearsal.yaml"
	rwfTChecks      = ".github/workflows/test.yaml"
	rwfTInventory   = ".github/workflows/rehearsal-capability-inventory.yaml"
	rwfTMakefile    = "Makefile"
	rwfTEvidenceRun = "hack/go-test-evidence"
	rwfTWrapper     = "hack/migration-evidence"
	rwfTPortPlan    = "docs/port/model-gateway-go-port.md"
)

// rwfTMajors is the newest major release of every action the two workflows use, frozen when these rows were written
// from the tags each action's repository published on 2026-12-06. A row compares against this list; it never looks
// the releases up again, and an intended upgrade changes the list.
var rwfTMajors = map[string]string{
	"actions/checkout":              "v7",
	"actions/setup-go":              "v7",
	"actions/setup-node":            "v7",
	"actions/upload-artifact":       "v7",
	"actions/download-artifact":     "v8",
	"golangci/golangci-lint-action": "v9",
}

// rwfTRunners are the only runner labels a hosted job may use.
var rwfTRunners = []string{"ubuntu-26.04", "xcode-27", "windows-2025"}

// rwfTBundle is the promotable bundle the verified upload names, in any order.
var rwfTBundle = []string{
	"${{ runner.temp }}/migration-rehearsal/verified/runner.json",
	"${{ runner.temp }}/migration-rehearsal/verified/cases.jsonl",
	"${{ runner.temp }}/migration-rehearsal/verified/files.jsonl",
	"${{ runner.temp }}/migration-rehearsal/verified/hooks.jsonl",
	"${{ runner.temp }}/migration-rehearsal/verified/containment.json",
	"${{ runner.temp }}/migration-rehearsal/verified/go-test.jsonl",
	"${{ runner.temp }}/migration-rehearsal/verified/status",
}

// rwfTCase is one row of an inspection: either the checked-in tree (mutate is nil) or a copy of the inspected files
// with one change.
type rwfTCase struct {
	// mutate changes one thing in the copy rooted at root.
	mutate func(t *testing.T, root string)
	// want is the finding the changed copy must produce; empty when the change must stay accepted. The checked-in tree
	// must produce none.
	want string
}

// rwfTRun inspects the checked-in tree, or for a changed copy first the unchanged copy of files and then the changed
// one.
func rwfTRun(t *testing.T, inspect func(root string) []string, files []string, tt rwfTCase) {
	t.Helper()
	// A change that cannot be applied to the tree (a command it needs is missing) fails this leaf, not the binary.
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("the row panicked: %v", r)
		}
	}()
	if tt.mutate == nil {
		if diff := gocmp.Diff([]string(nil), inspect(rwfTRepo)); diff != "" {
			t.Errorf("findings on the checked-in tree (-want +got):\n%s", diff)
		}
		return
	}
	root := rwfTCopy(t, files)
	if before := inspect(root); len(before) != 0 {
		t.Fatalf("the unchanged copy already has findings, so the change cannot be judged: %q", before)
	}
	tt.mutate(t, root)
	got := inspect(root)
	if tt.want == "" {
		if diff := gocmp.Diff([]string(nil), got); diff != "" {
			t.Errorf("findings after a change that must stay accepted (-want +got):\n%s", diff)
		}
		return
	}
	if !slices.Contains(got, tt.want) {
		t.Errorf("findings after the change = %q, want them to include %q", got, tt.want)
	}
}

// rwfTCopy copies the named repository files, or the regular files of a named directory, into a new temporary root.
// A name that does not exist is skipped, so a row can inspect a file the body may delete.
func rwfTCopy(t *testing.T, names []string) string {
	t.Helper()
	root := t.TempDir()
	for _, name := range names {
		src := filepath.Join(rwfTRepo, filepath.FromSlash(name))
		info, err := os.Stat(src)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			t.Fatalf("stat %s: %v", name, err)
		}
		files := []string{name}
		if info.IsDir() {
			entries, err := os.ReadDir(src)
			if err != nil {
				t.Fatalf("list %s: %v", name, err)
			}
			files = files[:0]
			for _, e := range entries {
				if e.Type().IsRegular() {
					files = append(files, path.Join(name, e.Name()))
				}
			}
		}
		for _, f := range files {
			data, err := os.ReadFile(filepath.Join(rwfTRepo, filepath.FromSlash(f)))
			if err != nil {
				t.Fatalf("read %s: %v", f, err)
			}
			rwfTWrite(t, root, f, data)
		}
	}
	return root
}

func rwfTWrite(t *testing.T, root, name string, data []byte) {
	t.Helper()
	dst := filepath.Join(root, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		t.Fatalf("create the directory of %s: %v", name, err)
	}
	if err := os.WriteFile(dst, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

func rwfTRead(root, name string) ([]byte, error) {
	return os.ReadFile(filepath.Join(root, filepath.FromSlash(name)))
}

// errRwfTSourceIdentity is wrapped by the census refusal of two sources go test would not run under their own names.
var errRwfTSourceIdentity = errors.New("two corpus sources share a subtest identity")

// rwfTCorpus returns the shell sources read from fsys: the run script of every step of each regular .yaml or .yml file
// directly in the workflow directory, keyed "file: job: step", and the text of each wrapper, keyed by its base name. A
// listing, read or decode error is returned with its path and cause, and so are two sources whose subtest names match.
func rwfTCorpus(fsys fs.FS, wrappers ...string) (map[string]string, error) {
	entries, err := fs.ReadDir(fsys, rwfTWorkflowDir)
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", rwfTWorkflowDir, err)
	}
	var keys, srcs []string
	for _, e := range entries {
		name := rwfTWorkflowDir + "/" + e.Name()
		if !e.Type().IsRegular() || (path.Ext(name) != ".yaml" && path.Ext(name) != ".yml") {
			continue
		}
		data, err := fs.ReadFile(fsys, name)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", name, err)
		}
		doc, err := rwfTDecode(data)
		if err != nil {
			return nil, fmt.Errorf("decode %s: %w", name, err)
		}
		jobs, nodes := rwfTPairs(rwfTGet(doc, "jobs"))
		for i, job := range nodes {
			for _, step := range rwfTSteps(job) {
				if run := rwfTGet(step, "run"); run != nil {
					keys, srcs = append(keys, e.Name()+": "+jobs[i]+": "+rwfTStr(step, "name")), append(srcs, run.Value)
				}
			}
		}
	}
	for _, name := range wrappers {
		data, err := fs.ReadFile(fsys, name)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", name, err)
		}
		keys, srcs = append(keys, path.Base(name)), append(srcs, string(data))
	}
	corpus, seen := map[string]string{}, map[string]string{}
	for i, key := range keys {
		if prev, dup := seen[rwfTSubtestName(key)]; dup {
			return nil, fmt.Errorf("%w: %q and %q have the same subtest name", errRwfTSourceIdentity, prev, key)
		}
		seen[rwfTSubtestName(key)], corpus[key] = key, srcs[i]
	}
	// go test renames a subtest spelled as another's name and #NN, NN below that name's count of runs, only when that
	// name has started first; every name above runs once, so the count is 1, and the census refuses either order.
	for _, key := range keys {
		if prefix, nn, ok := rwfTNumbered(rwfTSubtestName(key)); ok && nn < 1 && seen[prefix] != "" {
			return nil, fmt.Errorf("%w: go test renames %q, which numbers a repeat of %q", errRwfTSourceIdentity, key, seen[prefix])
		}
	}
	return corpus, nil
}

// rwfTSubtestName is name as go test reports a subtest: each space (unicode.IsSpace matches the set the testing package
// rewrites) becomes _ and each unprintable rune its quoted escape.
func rwfTSubtestName(name string) string {
	var b strings.Builder
	for _, r := range name {
		switch q := strconv.QuoteRune(r); {
		case unicode.IsSpace(r):
			b.WriteByte('_')
		case !strconv.IsPrint(r):
			b.WriteString(q[1 : len(q)-1])
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

// rwfTNumbered splits a subtest name into the name and the #NN suffix go test's matcher reads as its NNth repeat
// (testing.parseSubtestNumber); ok is false when the name has no such suffix.
func rwfTNumbered(name string) (prefix string, nn int64, ok bool) {
	before, after, ok := strings.CutLast(name, "#")
	if !ok {
		return "", 0, false
	}
	prefix, suffix := before, after
	nn, err := strconv.ParseInt(suffix, 10, 32)
	switch {
	case err != nil || nn < 0 || len(suffix) < 2 || (len(suffix) > 2 && suffix[0] == '0'):
		return "", 0, false
	case suffix == "00" && prefix != "" && !strings.HasSuffix(prefix, "/"):
		return "", 0, false
	}
	return prefix, nn, true
}

// rwfTEditText replaces the text of name below root with what edit returns for it.
func rwfTEditText(t *testing.T, root, name string, edit func(t *testing.T, text string) string) {
	t.Helper()
	data, err := rwfTRead(root, name)
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	rwfTWrite(t, root, name, []byte(edit(t, string(data))))
}

// rwfTReplaceOnce replaces the only occurrence of old in text, failing the row when it is not exactly one.
func rwfTReplaceOnce(t *testing.T, text, old, repl string) string {
	t.Helper()
	if n := strings.Count(text, old); n != 1 {
		t.Fatalf("%q occurs %d times, want exactly once", old, n)
	}
	return strings.Replace(text, old, repl, 1)
}

// YAML access.

// rwfTDecode decodes one YAML document and returns its root mapping.
func rwfTDecode(data []byte) (*yaml.Node, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, errors.New("not one YAML mapping")
	}
	return doc.Content[0], nil
}

// rwfTGet follows mapping keys from n and returns the value node, or nil when a key is absent or a node on the way is
// not a mapping.
func rwfTGet(n *yaml.Node, keys ...string) *yaml.Node {
	for _, key := range keys {
		if n == nil || n.Kind != yaml.MappingNode {
			return nil
		}
		var next *yaml.Node
		for i := 0; i+1 < len(n.Content); i += 2 {
			if n.Content[i].Value == key {
				next = n.Content[i+1]
				break
			}
		}
		n = next
	}
	return n
}

// rwfTScalar returns the value of a scalar node and whether n is one.
func rwfTScalar(n *yaml.Node) (string, bool) {
	if n == nil || n.Kind != yaml.ScalarNode {
		return "", false
	}
	return n.Value, true
}

// rwfTStr returns the value of the scalar at keys below n, or "" when it is absent or not a scalar.
func rwfTStr(n *yaml.Node, keys ...string) string {
	s, _ := rwfTScalar(rwfTGet(n, keys...))
	return s
}

// rwfTTyped reports whether the scalar at keys below n has the resolved YAML type tag and the value.
func rwfTTyped(n *yaml.Node, tag, value string, keys ...string) bool {
	v := rwfTGet(n, keys...)
	return v != nil && v.Kind == yaml.ScalarNode && v.ShortTag() == tag && v.Value == value
}

// rwfTPairs returns the keys and value nodes of a mapping in document order.
func rwfTPairs(n *yaml.Node) ([]string, []*yaml.Node) {
	if n == nil || n.Kind != yaml.MappingNode {
		return nil, nil
	}
	var keys []string
	var values []*yaml.Node
	for i := 0; i+1 < len(n.Content); i += 2 {
		keys = append(keys, n.Content[i].Value)
		values = append(values, n.Content[i+1])
	}
	return keys, values
}

// rwfTScalars returns a mapping of scalars as a map; a value that is not a scalar is recorded as "<non-scalar>".
func rwfTScalars(n *yaml.Node) map[string]string {
	keys, values := rwfTPairs(n)
	if keys == nil {
		return nil
	}
	m := make(map[string]string, len(keys))
	for i, k := range keys {
		s, ok := rwfTScalar(values[i])
		if !ok {
			s = "<non-scalar>"
		}
		m[k] = s
	}
	return m
}

// rwfTSteps returns the step nodes of a job.
func rwfTSteps(job *yaml.Node) []*yaml.Node {
	steps := rwfTGet(job, "steps")
	if steps == nil || steps.Kind != yaml.SequenceNode {
		return nil
	}
	return steps.Content
}

// rwfTWalk calls visit for n and every node below it.
func rwfTWalk(n *yaml.Node, visit func(*yaml.Node)) {
	if n == nil {
		return
	}
	visit(n)
	for _, c := range n.Content {
		rwfTWalk(c, visit)
	}
}

// rwfTDuplicateKey reports whether any mapping below n repeats a key.
func rwfTDuplicateKey(n *yaml.Node) bool {
	dup := false
	rwfTWalk(n, func(m *yaml.Node) {
		if m.Kind != yaml.MappingNode {
			return
		}
		seen := map[string]bool{}
		for i := 0; i+1 < len(m.Content); i += 2 {
			if seen[m.Content[i].Value] {
				dup = true
			}
			seen[m.Content[i].Value] = true
		}
	})
	return dup
}

// rwfTEditYAML decodes name below root, applies edit to its root mapping and writes the document back.
func rwfTEditYAML(t *testing.T, root, name string, edit func(t *testing.T, doc *yaml.Node)) {
	t.Helper()
	data, err := rwfTRead(root, name)
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	doc, err := rwfTDecode(data)
	if err != nil {
		t.Fatalf("decode %s: %v", name, err)
	}
	edit(t, doc)
	out, err := yaml.Marshal(doc)
	if err != nil {
		t.Fatalf("encode %s: %v", name, err)
	}
	rwfTWrite(t, root, name, out)
}

// rwfTNode decodes a YAML fragment into a node.
func rwfTNode(t *testing.T, src string) *yaml.Node {
	t.Helper()
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(src), &doc); err != nil || len(doc.Content) != 1 {
		t.Fatalf("decode the fragment %q: %v", src, err)
	}
	return doc.Content[0]
}

// rwfTSetKey sets key of mapping n to value, adding the key when it is absent.
func rwfTSetKey(t *testing.T, n *yaml.Node, key string, value *yaml.Node) {
	t.Helper()
	if n == nil || n.Kind != yaml.MappingNode {
		t.Fatalf("cannot set %s: not a mapping", key)
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == key {
			n.Content[i+1] = value
			return
		}
	}
	n.Content = append(n.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: key}, value)
}

// rwfTPlain is a plain scalar node; YAML resolves its type from its text.
func rwfTPlain(value string) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Value: value}
}

// rwfTDeleteKey removes key from mapping n and fails the row when it is absent.
func rwfTDeleteKey(t *testing.T, n *yaml.Node, key string) {
	t.Helper()
	if n != nil && n.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(n.Content); i += 2 {
			if n.Content[i].Value == key {
				n.Content = slices.Delete(n.Content, i, i+2)
				return
			}
		}
	}
	t.Fatalf("cannot delete %s: absent", key)
}

// rwfTMoveStep moves the step of job for which pick holds to the position before the step for which before holds.
func rwfTMoveStep(t *testing.T, job *yaml.Node, pick, before func(*yaml.Node) bool) {
	t.Helper()
	steps := rwfTGet(job, "steps")
	from := slices.IndexFunc(steps.Content, pick)
	if from < 0 {
		t.Fatal("no step to move")
	}
	step := steps.Content[from]
	steps.Content = slices.Delete(steps.Content, from, from+1)
	to := slices.IndexFunc(steps.Content, before)
	if to < 0 {
		t.Fatal("no step to move before")
	}
	steps.Content = slices.Insert(steps.Content, to, step)
}

// rwfTDeleteStep removes step from the steps of job.
func rwfTDeleteStep(t *testing.T, job, step *yaml.Node) {
	t.Helper()
	steps := rwfTGet(job, "steps")
	i := slices.Index(steps.Content, step)
	if i < 0 {
		t.Fatal("the step is not in the job")
	}
	steps.Content = slices.Delete(steps.Content, i, i+1)
}

// Runner resolution.

// rwfTMatrixValues resolves the values a job's matrix gives key: its list plus the values its include entries add. A
// matrix that is not a mapping, a list that is not a list of scalars, an exclude, or an include entry without a scalar
// value for key is not supported, and the second result is false.
func rwfTMatrixValues(job *yaml.Node, key string) ([]string, bool) {
	m := rwfTGet(job, "strategy", "matrix")
	if m == nil || m.Kind != yaml.MappingNode || rwfTGet(m, "exclude") != nil {
		return nil, false
	}
	var values []string
	if list := rwfTGet(m, key); list != nil {
		if list.Kind != yaml.SequenceNode {
			return nil, false
		}
		for _, v := range list.Content {
			s, ok := rwfTScalar(v)
			if !ok {
				return nil, false
			}
			values = append(values, s)
		}
	}
	if include := rwfTGet(m, "include"); include != nil {
		if include.Kind != yaml.SequenceNode {
			return nil, false
		}
		for _, e := range include.Content {
			s, ok := rwfTScalar(rwfTGet(e, key))
			if !ok {
				return nil, false
			}
			values = append(values, s)
		}
	}
	return values, len(values) > 0
}

var rwfTMatrixRef = regexp.MustCompile(`^\$\{\{\s*matrix\.([A-Za-z0-9_-]+)\s*\}\}$`)

// rwfTRunsOn resolves the runner labels a job can run on: a literal label, or every value of the matrix variable an
// expression names. The second result is false for any other form.
func rwfTRunsOn(job *yaml.Node) ([]string, bool) {
	label, ok := rwfTScalar(rwfTGet(job, "runs-on"))
	if !ok {
		return nil, false
	}
	if m := rwfTMatrixRef.FindStringSubmatch(label); m != nil {
		return rwfTMatrixValues(job, m[1])
	}
	if strings.Contains(label, "${{") {
		return nil, false
	}
	return []string{label}, true
}

// rwfTRunnerOS is the operating system a runner label runs, as runner.os names it.
func rwfTRunnerOS(label string) string {
	switch {
	case strings.HasPrefix(label, "ubuntu-"):
		return "Linux"
	case strings.HasPrefix(label, "xcode-"), strings.HasPrefix(label, "macos-"):
		return "macOS"
	case strings.HasPrefix(label, "windows-"):
		return "Windows"
	}
	return ""
}

// The promote step of the rehearsal workflow.

// rwfTPromote is the decoded promote step and the positions of the commands the rows name.
type rwfTPromote struct {
	script rwfTScript
	// assigned maps a variable to the values the script assigns it, and assignedAt to the positions of those
	// assignments, in order; a loop variable is recorded with the value "for" at the position len(cmds).
	assigned   map[string][]string
	assignedAt map[string][]int
	observer   []int
	kill       []int
	writer     []int
	// refused is the promote scope's refusal of the script, as a finding, for every semantic walk of it to report.
	refused []string
}

// rwfTWorkflowFile is a decoded rehearsal workflow: its root mapping, the job that holds the promote step, that step
// and its position.
type rwfTWorkflowFile struct {
	doc     *yaml.Node
	job     *yaml.Node
	promote *yaml.Node
	index   int
}

// rwfTInspectRehearsalWorkflow decodes the rehearsal workflow below root and its promote step. It is the offline
// inspection the rows of the rehearsal workflow share; it is not a product parser.
func rwfTInspectRehearsalWorkflow(root string) (rwfTWorkflowFile, rwfTPromote, error) {
	data, err := rwfTRead(root, rwfTRehearsal)
	if err != nil {
		return rwfTWorkflowFile{}, rwfTPromote{}, errors.New("migration-rehearsal.yaml cannot be read")
	}
	doc, err := rwfTDecode(data)
	if err != nil {
		return rwfTWorkflowFile{}, rwfTPromote{}, errors.New("migration-rehearsal.yaml cannot be decoded")
	}
	wf := rwfTWorkflowFile{doc: doc}
	_, jobs := rwfTPairs(rwfTGet(doc, "jobs"))
	for _, job := range jobs {
		for i, step := range rwfTSteps(job) {
			if rwfTStr(step, "id") == "promote" {
				if wf.promote != nil {
					return rwfTWorkflowFile{}, rwfTPromote{}, errors.New("migration-rehearsal.yaml has more than one promote step")
				}
				wf.job, wf.promote, wf.index = job, step, i
			}
		}
	}
	if wf.promote == nil {
		return rwfTWorkflowFile{}, rwfTPromote{}, errors.New("migration-rehearsal.yaml has no promote step")
	}
	script, err := rwfTParseScript(rwfTStr(wf.promote, "run"))
	if err != nil {
		return rwfTWorkflowFile{}, rwfTPromote{}, errors.New("the promote script uses shell syntax outside the supported subset")
	}
	p := rwfTPromote{script: script, assigned: map[string][]string{}, assignedAt: map[string][]int{}}
	if err := rwfTCheck(script, rwfTPromoteScope); err != nil {
		p.refused = []string{"migration-rehearsal.yaml: the promote step runs " + err.Error()}
	}
	for _, loop := range script.loops {
		p.assigned[loop[0]] = append(p.assigned[loop[0]], "for")
		p.assignedAt[loop[0]] = append(p.assignedAt[loop[0]], len(script.cmds))
	}
	for i, c := range script.cmds {
		// A command that only assigns, with or without export, sets shell variables.
		words := c.argv()
		if len(words) > 1 && words[0] == "export" {
			words = words[1:]
		} else if len(words) == 0 {
			words = c.words[:c.assigns]
		}
		if !slices.ContainsFunc(words, func(w string) bool { return !rwfTAssignRe.MatchString(w) }) {
			for _, w := range words {
				m := rwfTAssignRe.FindStringSubmatch(w)
				p.assigned[m[1]] = append(p.assigned[m[1]], m[2])
				p.assignedAt[m[1]] = append(p.assignedAt[m[1]], i)
			}
		}
		switch sub := rwfTSubcommand(c.inner()); {
		case c.elevated() && sub == "observe":
			p.observer = append(p.observer, i)
		case c.elevated() && slices.ContainsFunc(c.layers, func(l rwfTLayer) bool { return path.Base(l.exe) == "systemd-run" }):
			p.kill = append(p.kill, i)
		case !c.elevated() && sub == "runner":
			p.writer = append(p.writer, i)
		}
	}
	return wf, p, nil
}

// rwfTSubcommand returns the word in the subcommand position of a program's argv: the first operand after the
// package of go run, else the first operand.
func rwfTSubcommand(argv []string) string {
	i := 1
	if len(argv) > 2 && path.Base(argv[0]) == "go" && argv[1] == "run" {
		for i = 2; i < len(argv) && strings.HasPrefix(argv[i], "-"); i++ {
		}
		i++
	}
	if i < len(argv) {
		return argv[i]
	}
	return ""
}

// firstSuite returns the position of the first suite launch, or len(cmds) when there is none.
func (p rwfTPromote) firstSuite() int {
	first := len(p.script.cmds)
	for _, i := range slices.Concat(p.observer, p.kill) {
		first = min(first, i)
	}
	return first
}

// valueAt returns the value of the variable a word names exactly, when the script assigns it exactly once, by an
// unconditional assignment before position use.
func (p rwfTPromote) valueAt(word string, use int) (string, bool) {
	name := rwfTVar(word)
	if name == "" || len(p.assigned[name]) != 1 || p.assignedAt[name][0] >= use || !p.script.cmds[p.assignedAt[name][0]].topLevel() {
		return "", false
	}
	return p.assigned[name][0], true
}

// rwfTRunnerVars are the variables the runner and the job environment provide; the promote script must not assign
// them.
var rwfTRunnerVars = []string{"GITHUB_SHA", "GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT", "GITHUB_WORKSPACE", "RUNNER_OS", "RUNNER_TEMP", "APPROVED_SHA", "HOME"}

// The executable policies of the semantic walks. Each maps an executable to the argv shapes that may follow it and a
// wrapper to its options; the shapes are those of the checked-in steps and of the forms the rows require. export takes
// only its literal NAME=value words and printf only its literal formats, so that neither a generated name nor an
// operand read as an option assigns a variable the binding count does not see. cd, [[ =~ ]] and set also write PWD and
// OLDPWD, BASH_REMATCH and the shell options; no scope provides those as runner variables, so none roots an executable.
var (
	rwfTHelperShapes = []string{
		"runner ? ?",
		"observe --obs ? --evidence ? --revision ? --stage ? --upload ? --unit ? --service-uid ? --service-gid ? --service-user ? --go-bin ? --node-bin ?",
	}
	rwfTKillOpts     = []string{"--unit=%", "--wait", "--pipe", "--collect", "--property=%", "--working-directory=%"}
	rwfTAptShapes    = []string{"update", "install -y --no-install-recommends lsof"}
	rwfTPromoteScope = rwfTScope{
		runner: rwfTRunnerVars,
		wraps: map[string][]string{
			"sudo": nil, "/usr/bin/sudo": nil, "/usr/bin/env": {"-i"}, "systemd-run": rwfTKillOpts, "/usr/bin/systemd-run": rwfTKillOpts,
		},
		terms: map[string][]string{
			"set": {"-euo pipefail"}, "[[": {"? =~ ? ]]"}, "test": {"? = ?", "-z ?"}, "export": {"GOBIN=$RUNNER_TEMP/go-tools", "TMPDIR=/tmp"}, "exit": {"1"}, "umask": {"077"},
			"git":  {"rev-parse HEAD", "status --porcelain --untracked-files=all"},
			"node": {"--version"}, "make": {"tools"}, "printf": {`%s\\n ?`}, "command": {"-v ?"}, "apt-get": rwfTAptShapes, "/usr/bin/apt-get": rwfTAptShapes,
			"$GITHUB_WORKSPACE/hack/venue-attest-ci": {""}, "$GITHUB_WORKSPACE/hack/venue-check": {""}, "$GITHUB_WORKSPACE/hack/pinned-source": {""},
			"mktemp": {"-d ?"}, "install": {"-dm700 ? *"}, "cp": {"-- ? ?", "-R ? ?"}, "chmod": {"0600 ? *", "0755 ? *"},
			"npm": {"--prefix ? ci --ignore-scripts --no-audit --no-fund"}, "jq": {"-r ? ?"}, "id": {"-u", "-g", "-un"},
			"go": {
				"build -trimpath -ldflags % -o ? .", "build -trimpath -o ? ./internal/tools/migrationevidence", "test -c -tags=% -o ? ?",
				"env GOCACHE", "env GOMODCACHE", "env GOPATH",
			},
			"realpath": {"-e -- ?"}, "dirname": {"-- ?"}, "rm": {"-rf -- ?"}, "mv": {"-T -- ? ?"},
			"$GITHUB_WORKSPACE/hack/migration-evidence": rwfTHelperShapes, "build:./internal/tools/migrationevidence": rwfTHelperShapes,
			"build:./internal/migrate": {"-test.v -test.timeout=% -test.run=%"},
		},
	}
	// rwfTWrapperScope is the retained evidence wrapper's and rwfTMarkerScope that of the rehearsal workflow's other run
	// steps.
	rwfTWrapperScope = rwfTScope{
		wraps: map[string][]string{"exec": nil},
		terms: map[string][]string{"set": {"-eu"}, "cd": {"-- ?"}, "dirname": {"-- ?"}, "pwd": {"-P"}, "go": {"-C ? run ./internal/tools/migrationevidence ?"}},
	}
	rwfTMarkerScope = rwfTScope{terms: map[string][]string{"set": {"-euo pipefail"}, "umask": {"077"}, "install": {"-dm700 ?"}, "printf": {`incomplete\\n`}}}
)

// sourced reports whether every variable a word expands is provided by the runner and never assigned by the script,
// or is assigned exactly once, unconditionally, before position use.
func (p rwfTPromote) sourced(word string, use int) bool {
	for _, name := range rwfTRefs(word) {
		if _, ok := p.valueAt("$"+name, use); !ok && (!slices.Contains(rwfTRunnerVars, name) || len(p.assigned[name]) > 0) {
			return false
		}
	}
	return true
}

// firstRef returns the position of the first command whose words expand the variable name, or len(cmds).
func (p rwfTPromote) firstRef(name string) int {
	for i, c := range p.script.cmds {
		if slices.ContainsFunc(c.words, func(w string) bool { return slices.Contains(rwfTRefs(w), name) }) {
			return i
		}
	}
	return len(p.script.cmds)
}

// rwfTAbsoluteDir reports whether a value names an absolute directory the job allocates: mktemp -d with an absolute
// template, or a literal absolute path or one below $RUNNER_TEMP.
func rwfTAbsoluteDir(value string) bool {
	absolute := func(s string) bool {
		return (strings.HasPrefix(s, "/") || strings.HasPrefix(s, "$RUNNER_TEMP/")) && !strings.Contains(s, "..") &&
			strings.Count(s, "$") <= 1
	}
	if words := rwfTSubstCmd(value); words != nil {
		return len(words) == 3 && words[0] == "mktemp" && words[1] == "-d" && absolute(words[2])
	}
	return absolute(value)
}

// observerArgs returns the words the observer launch gives the program it starts.
func (p rwfTPromote) observerArgs() []string {
	if len(p.observer) != 1 {
		return nil
	}
	return p.script.cmds[p.observer[0]].inner()
}

// killService returns the systemd-run options of the kill launch and the command line its service runs.
func (p rwfTPromote) killService() (options, service []string) {
	if len(p.kill) != 1 {
		return nil, nil
	}
	words := p.script.cmds[p.kill[0]].inner()
	if len(words) == 0 {
		return nil, nil
	}
	i := 1
	for i < len(words) && strings.HasPrefix(words[i], "--") {
		i++
	}
	return words[1:i], words[i:]
}

// killStage returns the variable the kill service's REHEARSAL_STAGE names.
func (p rwfTPromote) killStage() string {
	_, service := p.killService()
	names, values, _ := rwfTEnv(service)
	if v, ok := rwfTEnvValue(names, values, "REHEARSAL_STAGE"); ok {
		return rwfTVar(v)
	}
	return ""
}

// Changing a copy of the promote script.

// rwfTEditPromote replaces the promote script of the rehearsal workflow below root with what edit returns for its
// physical lines and its decoded form.
func rwfTEditPromote(t *testing.T, root string, edit func(t *testing.T, lines []string, p rwfTPromote) []string) {
	t.Helper()
	_, p, err := rwfTInspectRehearsalWorkflow(root)
	if err != nil {
		t.Fatalf("inspect the copy: %v", err)
	}
	rwfTEditYAML(t, root, rwfTRehearsal, func(t *testing.T, doc *yaml.Node) {
		_, jobs := rwfTPairs(rwfTGet(doc, "jobs"))
		for _, job := range jobs {
			for _, step := range rwfTSteps(job) {
				if rwfTStr(step, "id") == "promote" {
					run := rwfTGet(step, "run")
					run.Value = strings.Join(edit(t, strings.Split(run.Value, "\n"), p), "\n")
					return
				}
			}
		}
		t.Fatal("the copy has no promote step")
	})
}

var (
	rwfTSafeRe     = regexp.MustCompile(`^([A-Za-z0-9_./=:+,%@^-]+|\[\[?|\]\]?)$`)
	rwfTRedirectRe = regexp.MustCompile(`^[0-9]*(>>|>\||>&|<&|>|<)`)
	rwfTTestOps    = []string{"=~", "==", "!=", "="}
	// errRwfTRender is wrapped by every refusal of the renderer.
	errRwfTRender = errors.New("an edit the renderer does not write")
)

// rwfTQuote writes a word so that the parser reads it back unchanged: safe characters and brackets as they are, a
// redirection as its operator and quoted target, an assignment as its name, = and quoted value, and any other word in
// double quotes, in which an encoded literal $ or \ stays escaped, an expansion stays live and a command substitution
// is copied as written. It returns "" when a command substitution of the word does not parse.
func rwfTQuote(w string) string {
	if rwfTSafeRe.MatchString(w) {
		return w
	}
	if op := rwfTRedirectRe.FindString(w); op != "" && op != w {
		return op + rwfTQuote(w[len(op):])
	}
	if m := rwfTAssignRe.FindStringSubmatch(w); m != nil && m[2] != "" {
		return m[1] + "=" + rwfTQuote(m[2])
	}
	var b strings.Builder
	b.WriteByte('"')
	for i := 0; i < len(w); i++ {
		switch {
		case w[i] == '\\' && i+1 < len(w):
			b.WriteString(w[i : i+2])
			i++
		case strings.HasPrefix(w[i:], "$("):
			sub := &rwfTSh{src: w, pos: i + 2, nested: true}
			if _, err := sub.parse(); err != nil || sub.pos >= len(w) {
				return ""
			}
			b.WriteString(w[i : sub.pos+1])
			i = sub.pos
		case w[i] == '"' || w[i] == '`':
			b.WriteByte('\\')
			b.WriteByte(w[i])
		default:
			b.WriteByte(w[i])
		}
	}
	return b.String() + `"`
}

// rwfTRender writes words as one command line in place of c. A word equal to c's word at the same position keeps that
// word's source, and another word that is one of c's words keeps its source; any other word is written by rwfTQuote.
// The roles of a [[ ]] comparison of c, as rwfTTestRoles reads them, are bound to their positions: an edit that
// changes, moves or deletes its brackets, an operator or the operand after one is refused, since their quoting decides
// how the comparison matches and the edit must write it itself as source. A word moved from where c spells it in more
// than one way is refused too. A source reused in another role than its own is written anew by rwfTQuote, so that it
// keeps no spelling only its old context allows. The line is then read back by the parser itself: it must be one
// simple command of exactly words, a [[ ]] comparison only when c is one, with every word in the role the edit keeps
// for it (c's role at that position; an argument for an appended word, or for a changed word where c assigns that does
// not read as an assignment) and in the comparison role of c's word at that position (none for an appended word), so a
// changed word that reads as an operator or the operand after one is refused. Anything else, a reserved word at the
// command's start or a substitution that does not parse included, is refused.
func rwfTRender(c rwfTCmd, words []string) (string, error) {
	n := len(c.words) - len(c.redirs)
	roles, err := rwfTTestRoles(c)
	if err != nil {
		return "", err
	}
	for k := c.assigns; k < n; k++ {
		if roles[k] != 0 && (k >= len(words) || words[k] != c.words[k]) {
			return "", fmt.Errorf("%w: the edit changes, moves or deletes %q of the comparison in [[ ]], whose quoting it must write itself", errRwfTRender, c.toks[k].src)
		}
	}
	out, want := make([]string, len(words)), make([]byte, len(words))
	for i, w := range words {
		if want[i] = 'w'; i < len(c.words) && (rwfTRole(c, i) != 'a' || c.words[i] == w || rwfTAssignRe.MatchString(w)) {
			want[i] = rwfTRole(c, i)
		}
		if i < len(c.words) && c.words[i] == w {
			out[i] = c.toks[i].src
			continue
		}
		var modes []string
		for j, o := range c.words {
			if o == w {
				out[i], modes = c.toks[j].src, append(modes, rwfTModes(c.toks[j]))
				if rwfTRole(c, j) != want[i] {
					out[i] = rwfTQuote(w)
				}
			}
		}
		switch {
		case len(slices.Compact(modes)) > 1:
			return "", fmt.Errorf("%w: the edit reuses %q, which the command quotes in more than one way", errRwfTRender, w)
		case len(modes) == 0:
			out[i] = rwfTQuote(w)
		}
	}
	line := strings.Join(out, " ")
	back, err := rwfTParseScript(line)
	var got []byte
	if err == nil && len(back.cmds) == 1 {
		got, err = rwfTTestRoles(back.cmds[0])
	}
	switch {
	case err != nil || len(back.cmds) != 1 || !back.cmds[0].topLevel() || !slices.Equal(back.cmds[0].words, words):
		return "", fmt.Errorf("%w: the edit's line %q does not parse back to one simple command of the edited words", errRwfTRender, line)
	case slices.Contains(got, 'o') != slices.Contains(roles, 'o'):
		return "", fmt.Errorf("%w: the edit's line %q opens a [[ ]] comparison the command does not have", errRwfTRender, line)
	}
	for i, w := range words {
		switch got := rwfTRole(back.cmds[0], i); {
		case got != want[i] && want[i] == 'w':
			return "", fmt.Errorf("%w: the edit writes the argument %q, which would read as a redirection or an assignment", errRwfTRender, w)
		case got != want[i]:
			return "", fmt.Errorf("%w: the edit moves %q out of its assignment or redirection role", errRwfTRender, w)
		}
	}
	for i, w := range words {
		if i < len(roles) && got[i] != roles[i] || i >= len(roles) && got[i] != 0 {
			return "", fmt.Errorf("%w: the edit changes %q in [[ ]], whose quoting it must write itself", errRwfTRender, w)
		}
	}
	return line, nil
}

// rwfTRole returns the role of word i of c: a for an assignment, r for a redirection and w for an argument.
func rwfTRole(c rwfTCmd, i int) byte {
	switch {
	case i < c.assigns:
		return 'a'
	case i >= len(c.words)-len(c.redirs):
		return 'r'
	}
	return 'w'
}

// rwfTTestRoles returns the role of each word of c in a [[ ]] comparison: o for the opening and c for the closing
// bracket, t for an operator of rwfTTestOps, v for the operand after one, and 0 for any other word or a command that is
// no comparison. The kind of a word is the parser's own: its lexer reads the word's source again, and only a word it
// reads as plain, with no quoting, escape or expansion (a line continuation keeps a word plain), is a bracket or an
// operator, so neither the raw source nor a quoted look-alike decides a role. The words after the first are read only
// when that one is a plain [[. A source that does not read again as exactly its word is refused.
func rwfTTestRoles(c rwfTCmd) ([]byte, error) {
	n, roles := len(c.words)-len(c.redirs), make([]byte, len(c.words))
	kind := make([]string, n)
	for k := c.assigns; k < n && (k == c.assigns || kind[c.assigns] == "[["); k++ {
		l := &rwfTSh{src: c.toks[k].src}
		if t, err := l.word(); err != nil || l.pos != len(l.src) || t.word != c.words[k] {
			return nil, fmt.Errorf("%w: the parser does not read %q of the command again as that word", errRwfTRender, c.toks[k].src)
		} else if t.plain {
			kind[k] = t.word
		}
	}
	for k := c.assigns; k < n && kind[c.assigns] == "[["; k++ {
		switch {
		case k == c.assigns:
			roles[k] = 'o'
		case k == n-1:
			roles[k] = 'c'
		case slices.Contains(rwfTTestOps, kind[k]):
			roles[k] = 't'
		case slices.Contains(rwfTTestOps, kind[k-1]):
			roles[k] = 'v'
		}
	}
	return roles, nil
}

// rwfTReplaceLine replaces the logical line of command at with one line of text, keeping its indentation.
func rwfTReplaceLine(lines []string, p rwfTPromote, at int, text string) []string {
	ln := p.script.lines[p.script.cmds[at].line]
	indent := lines[ln.first][:len(lines[ln.first])-len(strings.TrimLeft(lines[ln.first], " \t"))]
	out := slices.Clone(lines[:ln.first])
	out = append(out, indent+text)
	return append(out, lines[ln.last+1:]...)
}

// rwfTReplaceCmd replaces the logical line of command at with one line holding words. The line must hold no other
// command.
func rwfTReplaceCmd(t testing.TB, lines []string, p rwfTPromote, at int, words []string) []string {
	t.Helper()
	if n := p.script.lines[p.script.cmds[at].line].cmds; n != 1 {
		t.Fatalf("the command to replace shares its line with %d others", n-1)
	}
	line, err := rwfTRender(p.script.cmds[at], words)
	if err != nil {
		t.Fatal(err)
	}
	return rwfTReplaceLine(lines, p, at, line)
}

// rwfTPanicTB is a test whose Fatal panics with its first argument, so that a control that expects rwfTReplaceCmd to
// refuse recovers the renderer's error itself.
type rwfTPanicTB struct{ testing.TB }

func (rwfTPanicTB) Fatal(args ...any) { panic(args[0]) }

// rwfTDeleteCmd removes the logical line of command at. The line must hold no other command.
func rwfTDeleteCmd(t *testing.T, lines []string, p rwfTPromote, at int) []string {
	t.Helper()
	ln := p.script.lines[p.script.cmds[at].line]
	if ln.cmds != 1 {
		t.Fatalf("the command to delete shares its line with %d others", ln.cmds-1)
	}
	return slices.Delete(slices.Clone(lines), ln.first, ln.last+1)
}

// rwfTInsertBefore inserts text as a new line before the logical line of command at.
func rwfTInsertBefore(lines []string, p rwfTPromote, at int, text string) []string {
	return slices.Insert(slices.Clone(lines), p.script.lines[p.script.cmds[at].line].first, text)
}

// rwfTMoveBefore moves the single-command logical line of command from to the position before command to.
func rwfTMoveBefore(t *testing.T, lines []string, p rwfTPromote, from, to int) []string {
	t.Helper()
	ln := p.script.lines[p.script.cmds[from].line]
	if ln.cmds != 1 || ln.first != ln.last {
		t.Fatal("the command to move is not alone on one physical line")
	}
	text := lines[ln.first]
	dst := p.script.lines[p.script.cmds[to].line].first
	out := slices.Delete(slices.Clone(lines), ln.first, ln.first+1)
	if ln.first < dst {
		dst--
	}
	return slices.Insert(out, dst, text)
}

// rwfTFind returns the position of the only command for which match holds, failing the row otherwise.
func rwfTFind(t *testing.T, p rwfTPromote, what string, match func(c rwfTCmd) bool) int {
	t.Helper()
	found := -1
	for i, c := range p.script.cmds {
		if match(c) {
			if found >= 0 {
				t.Fatalf("more than one command is %s", what)
			}
			found = i
		}
	}
	if found < 0 {
		t.Fatalf("no command is %s", what)
	}
	return found
}

// rwfTCp reports whether a command copies to dest, and returns the source.
func rwfTCp(c rwfTCmd, dest string) (string, bool) {
	argv := c.argv()
	if len(argv) < 3 || argv[0] != "cp" || argv[len(argv)-1] != dest {
		return "", false
	}
	return argv[len(argv)-2], true
}

// rwfTObserverIndex and rwfTKillIndex return the positions of the two suite launches of a copy.
func rwfTObserverIndex(t *testing.T, p rwfTPromote) int {
	t.Helper()
	if len(p.observer) != 1 {
		t.Fatalf("the copy has %d observer launches", len(p.observer))
	}
	return p.observer[0]
}

func rwfTKillIndex(t *testing.T, p rwfTPromote) int {
	t.Helper()
	if len(p.kill) != 1 {
		t.Fatalf("the copy has %d kill launches", len(p.kill))
	}
	return p.kill[0]
}

// rwfTEditWords replaces the command at the position pick returns with edit's result for its words.
func rwfTEditWords(t *testing.T, root string, pick func(t *testing.T, p rwfTPromote) int, edit func(t *testing.T, p rwfTPromote, words []string) []string) {
	t.Helper()
	rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
		at := pick(t, p)
		return rwfTReplaceCmd(t, lines, p, at, edit(t, p, slices.Clone(p.script.cmds[at].words)))
	})
}

// rwfTServiceStart returns the position in the kill launch's words where its service command starts.
func rwfTServiceStart(p rwfTPromote) int {
	_, service := p.killService()
	return len(p.script.cmds[p.kill[0]].words) - len(service)
}

// The capability inventory workflow is retired: it is absent at its path, and no other dispatchable workflow is a
// capability inventory, whatever its name or labels.

// rwfTInventoryProbes are the distinctive terms of the retired inventory's probes: probe paths, kernel parameters and
// probe tools. A dispatchable workflow whose parsed run steps use three or more of them in executable positions is a
// capability inventory regardless of its labels. The row is bounded to the retired inventory's probe signatures: a
// command that runs a probe tool or names a term in an operand, a redirection or a for list, other than echo and
// printf. A capability probe of another shape is outside what it recognises; comments and printed text are not probes.
var rwfTInventoryProbes = []string{
	"/proc/self/uid_map", "/proc/self/gid_map", "/proc/self/cgroup", "/proc/self/ns", "/sys/fs/cgroup",
	"cgroup.subtree_control", "apparmor_restrict_unprivileged_userns", "unprivileged_userns_clone", "ptrace_scope",
	"unprivileged_bpf_disabled", "capsh", "bpftool", "auditctl", "lsns", "unshare",
}

// rwfTDispatchable reports whether a workflow's on value includes manual dispatch, in scalar, list or mapping form.
func rwfTDispatchable(on *yaml.Node) bool {
	switch {
	case on == nil:
		return false
	case on.Kind == yaml.ScalarNode:
		return on.Value == "workflow_dispatch"
	case on.Kind == yaml.SequenceNode:
		return slices.ContainsFunc(on.Content, func(n *yaml.Node) bool { s, _ := rwfTScalar(n); return s == "workflow_dispatch" })
	}
	return rwfTGet(on, "workflow_dispatch") != nil
}

// rwfTProbes adds to found the probe terms a run script uses in executable positions. It reports false for a script
// the parser refuses that names a term anywhere, which therefore cannot be classified.
func rwfTProbes(run string, found map[string]bool) bool {
	// A bounded inspection: it matches probe signatures and approves no command.
	s, err := rwfTParseScript(run)
	if err != nil {
		return !slices.ContainsFunc(rwfTInventoryProbes, func(p string) bool { return strings.Contains(run, p) })
	}
	note := func(words ...string) {
		for _, p := range rwfTInventoryProbes {
			if slices.ContainsFunc(words, func(w string) bool { return strings.Contains(w, p) }) {
				found[p] = true
			}
		}
	}
	rwfTEach(s, func(c rwfTCmd, _ bool) {
		if len(c.final) == 0 || !slices.Contains([]string{"echo", "printf"}, path.Base(c.final[0])) {
			note(c.words[c.assigns:]...)
		}
	})
	for _, loop := range s.loops {
		note(loop[1:]...)
	}
	return true
}

// rwfTIsInventory reports whether a decoded workflow is a capability inventory by its labels or by its probes, and
// whether one of its run steps cannot be classified.
func rwfTIsInventory(doc *yaml.Node) (inventory, unclassified bool) {
	labelled := strings.Contains(strings.ToLower(rwfTStr(doc, "name")), "capability inventory")
	probes := map[string]bool{}
	_, jobs := rwfTPairs(rwfTGet(doc, "jobs"))
	for _, job := range jobs {
		for _, step := range rwfTSteps(job) {
			if strings.Contains(strings.ToLower(rwfTStr(step, "name")), "capability inventory") {
				labelled = true
			}
			unclassified = !rwfTProbes(rwfTStr(step, "run"), probes) || unclassified
		}
	}
	return labelled || len(probes) >= 3, unclassified
}

func rwfTInventoryFindings(root string) []string {
	var findings []string
	if _, err := os.Lstat(filepath.Join(root, filepath.FromSlash(rwfTInventory))); !errors.Is(err, fs.ErrNotExist) {
		findings = append(findings, "rehearsal-capability-inventory.yaml: the retired inventory workflow is present")
	}
	entries, err := os.ReadDir(filepath.Join(root, filepath.FromSlash(rwfTWorkflowDir)))
	if err != nil {
		return append(findings, "the workflow directory cannot be listed")
	}
	for _, e := range entries {
		name := e.Name()
		if !e.Type().IsRegular() || path.Join(rwfTWorkflowDir, name) == rwfTInventory || (!strings.HasSuffix(name, ".yaml") && !strings.HasSuffix(name, ".yml")) {
			continue
		}
		data, err := rwfTRead(root, path.Join(rwfTWorkflowDir, name))
		if err != nil {
			findings = append(findings, name+": cannot be read")
			continue
		}
		doc, err := rwfTDecode(data)
		if err != nil {
			continue
		}
		if inventory, unclassified := rwfTIsInventory(doc); rwfTDispatchable(rwfTGet(doc, "on")) && inventory {
			findings = append(findings, name+": a dispatchable capability inventory workflow is present")
		} else if rwfTDispatchable(rwfTGet(doc, "on")) && unclassified {
			findings = append(findings, name+": a dispatchable workflow has a run step that names a capability probe but cannot be parsed")
		}
	}
	return findings
}

// rwfTOldInventory is a dispatchable capability inventory of the shape and labels of the retired workflow.
const rwfTOldInventory = `name: Runner capability inventory

on:
  workflow_dispatch:

permissions: {}

jobs:
  inventory:
    permissions: {}
    runs-on: ubuntu-26.04
    timeout-minutes: 10
    steps:
      - name: Collect unprivileged read-only capability inventory
        shell: bash
        run: |
          set -euo pipefail
          uname -a
          id
`

// rwfTRelabelledInventory is the same kind of probe under other labels, dispatched in list form.
const rwfTRelabelledInventory = `name: Runner facts

on:
  - workflow_dispatch

permissions: {}

jobs:
  facts:
    permissions: {}
    runs-on: ubuntu-26.04
    steps:
      - name: Collect facts
        shell: bash
        run: |
          cat /proc/self/uid_map
          cat /proc/self/gid_map
          stat -fc '%T' /sys/fs/cgroup
          capsh --print || true
`

func TestRehearsalWorkflowInventoryRetired(t *testing.T) {
	tests := map[string]rwfTCase{
		// Catches a body that keeps the old inventory workflow.
		"success: the capability inventory workflow is absent and has no replacement": {},
		// Catches an inspection that does not look at the old path at all.
		"error: the old inventory workflow is restored at its path": {
			mutate: func(t *testing.T, root string) { rwfTWrite(t, root, rwfTInventory, []byte(rwfTOldInventory)) },
			want:   "rehearsal-capability-inventory.yaml: the retired inventory workflow is present",
		},
		// Catches a body, or an inspection, that only checks the old file name.
		"error: the old inventory is renamed to another workflow": {
			mutate: func(t *testing.T, root string) {
				rwfTWrite(t, root, rwfTWorkflowDir+"/capability-inventory.yaml", []byte(rwfTOldInventory))
			},
			want: "capability-inventory.yaml: a dispatchable capability inventory workflow is present",
		},
		// Catches an inspection that recognises an inventory only by its display labels.
		"error: an equivalent probe is renamed and relabelled": {
			mutate: func(t *testing.T, root string) {
				rwfTWrite(t, root, rwfTWorkflowDir+"/runner-facts.yaml", []byte(rwfTRelabelledInventory))
			},
			want: "runner-facts.yaml: a dispatchable capability inventory workflow is present",
		},
		// Catches an inspection that recognises dispatch only in mapping form.
		"error: an equivalent probe is dispatched in scalar form": {
			mutate: func(t *testing.T, root string) {
				text := strings.Replace(rwfTRelabelledInventory, "on:\n  - workflow_dispatch\n", "on: workflow_dispatch\n", 1)
				rwfTWrite(t, root, rwfTWorkflowDir+"/runner-facts.yaml", []byte(text))
			},
			want: "runner-facts.yaml: a dispatchable capability inventory workflow is present",
		},
		// Catches an inspection that skips a run step it cannot parse.
		"error: an unparsable dispatchable step names a probe": {
			mutate: func(t *testing.T, root string) {
				text := strings.Replace(rwfTRelabelledInventory, "          capsh --print || true\n", "          cat <<EOF\n          /proc/self/ns\n          EOF\n", 1)
				rwfTWrite(t, root, rwfTWorkflowDir+"/runner-facts.yaml", []byte(strings.Replace(text, "          stat -fc '%T' /sys/fs/cgroup\n", "", 1)))
			},
			want: "runner-facts.yaml: a dispatchable workflow has a run step that names a capability probe but cannot be parsed",
		},
		// Over-strictness control: catches an inspection that counts probe terms in comments or printed text.
		"success: probe terms only in comments and printed text are not an inventory": {
			mutate: func(t *testing.T, root string) {
				text := strings.Replace(rwfTRelabelledInventory, "          cat /proc/self/uid_map\n          cat /proc/self/gid_map\n          stat -fc '%T' /sys/fs/cgroup\n          capsh --print || true\n",
					"          # cat /proc/self/uid_map\n          echo '/proc/self/gid_map /sys/fs/cgroup'\n          printf '%s\\n' capsh\n", 1)
				rwfTWrite(t, root, rwfTWorkflowDir+"/runner-facts.yaml", []byte(text))
			},
		},
		// Catches an inspection that counts any workflow touching one probe as an inventory.
		"success: a dispatchable workflow with one probe is not an inventory": {
			mutate: func(t *testing.T, root string) {
				text := strings.Replace(rwfTRelabelledInventory, "          cat /proc/self/gid_map\n          stat -fc '%T' /sys/fs/cgroup\n          capsh --print || true\n", "", 1)
				rwfTWrite(t, root, rwfTWorkflowDir+"/runner-facts.yaml", []byte(text))
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			rwfTRun(t, rwfTInventoryFindings, []string{rwfTWorkflowDir}, tt)
		})
	}
}

// Workflow shape: the workflow files use .yaml, permitted runners, block lists, the frozen newest action majors and no
// added permission; the rehearsal keeps its required dispatch input, a real checkout before the promote step, and
// approval, checkout and clean-tree checks that stop the step before any work.

// rwfTChecksBefore are the checks that bind the run to the approved, checked-out, clean revision, each as its parsed
// words joined by spaces and with what it checks. The clean checkout is two commands: an assignment that stops the
// step when git status fails, then the test of its output; testing the output of a substitution would pass on a
// failing git status, whose output is empty. active is the position in argv of an operand that must stay a regular
// expression: it and the operator before it are unquoted, as specified here rather than read from the script.
var rwfTChecksBefore = []struct {
	text, what string
	words      []string
	active     int
}{
	{`[[ $APPROVED_SHA =~ ^[0-9a-f]{40}\$ ]]`, "the form of the approved revision", []string{"[[", "$APPROVED_SHA", "=~", `^[0-9a-f]{40}\$`, "]]"}, 3},
	{"test $(git rev-parse HEAD) = $GITHUB_SHA", "the checked-out revision", []string{"test", "$(git rev-parse HEAD)", "=", "$GITHUB_SHA"}, 0},
	{"test $APPROVED_SHA = $GITHUB_SHA", "the approved revision against the checked-out revision", []string{"test", "$APPROVED_SHA", "=", "$GITHUB_SHA"}, 0},
	{"test -z $status", "a clean checkout", []string{"test", "-z", "$status"}, 0},
	{"status=$(git status --porcelain --untracked-files=all)", "that git status succeeded", []string{"status=$(git status --porcelain --untracked-files=all)"}, 0},
}

func rwfTShapeFindings(root string) []string {
	var findings []string
	entries, err := os.ReadDir(filepath.Join(root, filepath.FromSlash(rwfTWorkflowDir)))
	if err != nil {
		return []string{"the workflow directory cannot be listed"}
	}
	for _, e := range entries {
		if e.Type().IsRegular() && strings.HasSuffix(e.Name(), ".yml") {
			findings = append(findings, e.Name()+": a workflow file does not end .yaml")
		}
	}
	for _, name := range []string{rwfTRehearsal, rwfTChecks} {
		base := path.Base(name)
		data, err := rwfTRead(root, name)
		if err != nil {
			findings = append(findings, base+": cannot be read")
			continue
		}
		doc, err := rwfTDecode(data)
		if err != nil {
			if strings.Contains(err.Error(), "already defined") {
				findings = append(findings, base+": a mapping repeats a key")
			} else {
				findings = append(findings, base+": cannot be decoded")
			}
			continue
		}
		findings = append(findings, rwfTFileShape(base, doc)...)
	}
	wf, p, err := rwfTInspectRehearsalWorkflow(root)
	if err != nil {
		return append(findings, err.Error())
	}
	return slices.Concat(findings, p.refused, rwfTRehearsalShape(wf, p))
}

// rwfTRehearsalShape reports the dispatch, permission, checkout and fail-closed rules of the rehearsal workflow.
func rwfTRehearsalShape(wf rwfTWorkflowFile, p rwfTPromote) []string {
	var findings []string
	if on, _ := rwfTPairs(rwfTGet(wf.doc, "on")); !slices.Equal(on, []string{"workflow_dispatch"}) {
		findings = append(findings, "migration-rehearsal.yaml: the workflow runs on an event other than manual dispatch")
	}
	input := rwfTGet(wf.doc, "on", "workflow_dispatch", "inputs", "approved_sha")
	if !rwfTTyped(input, "!!bool", "true", "required") || !rwfTTyped(input, "!!str", "string", "type") {
		findings = append(findings, "migration-rehearsal.yaml: the approved_sha dispatch input is not a required string")
	}
	if rwfTStr(wf.job, "env", "APPROVED_SHA") != "${{ inputs.approved_sha }}" {
		findings = append(findings, "migration-rehearsal.yaml: the job does not take APPROVED_SHA from the dispatch input")
	}
	// Nothing in the promote step may replace the approved revision: its env, an assignment, an export, a command's
	// or env's assignment of another value, a loop variable or a command naming the variable.
	override := rwfTGet(wf.promote, "env", "APPROVED_SHA") != nil
	rwfTEach(p.script, func(c rwfTCmd, _ bool) {
		argv := c.argv()
		for i, w := range c.words[:len(c.words)-len(c.redirs)] {
			v, ok := strings.CutPrefix(w, "APPROVED_SHA=")
			assigns := i < c.assigns || (len(argv) > 0 && argv[0] == "export")
			override = override || w == "APPROVED_SHA" || (ok && (assigns || v != "$APPROVED_SHA"))
		}
	})
	if override || slices.ContainsFunc(p.script.loops, func(l []string) bool { return l[0] == "APPROVED_SHA" }) {
		findings = append(findings, "migration-rehearsal.yaml: the promote step overrides the approved revision input")
	}
	if diff := gocmp.Diff(map[string]string{"contents": "read"}, rwfTScalars(rwfTGet(wf.job, "permissions"))); diff != "" {
		findings = append(findings, "migration-rehearsal.yaml: the rehearsal job is not granted exactly contents: read")
	}
	var checkouts []int
	for i, step := range rwfTSteps(wf.job) {
		if strings.HasPrefix(rwfTStr(step, "uses"), "actions/checkout@") {
			checkouts = append(checkouts, i)
		}
	}
	if len(checkouts) != 1 || checkouts[0] > wf.index || rwfTGet(rwfTSteps(wf.job)[checkouts[0]], "if") != nil ||
		rwfTGet(rwfTSteps(wf.job)[checkouts[0]], "continue-on-error") != nil {
		findings = append(findings, "migration-rehearsal.yaml: the job does not check out the revision before the promote step")
	}
	if rwfTGet(wf.promote, "if") != nil || rwfTGet(wf.promote, "continue-on-error") != nil || rwfTStr(wf.promote, "shell") != "bash" {
		findings = append(findings, "migration-rehearsal.yaml: the promote step may run or succeed past a failure")
	}
	// The script must stop at its first failing command from its first command on, and never turn that off.
	cmds := p.script.cmds
	errexit := len(cmds) > 0 && cmds[0].topLevel() && cmds[0].words[0] == "set" &&
		slices.ContainsFunc(cmds[0].words[1:], func(w string) bool {
			return strings.HasPrefix(w, "-") && !strings.HasPrefix(w, "--") && strings.Contains(w, "e")
		})
	for _, c := range cmds {
		if len(c.words) > 1 && c.words[0] == "set" && slices.ContainsFunc(c.words[1:], func(w string) bool {
			return (strings.HasPrefix(w, "+") && strings.Contains(w, "e")) || w == "errexit"
		}) {
			errexit = false
		}
	}
	if !errexit {
		findings = append(findings, "migration-rehearsal.yaml: the promote step does not stop at its first failing command")
	}
	return append(findings, rwfTChecksFirst(p)...)
}

// rwfTChecksFirst reports a check of rwfTChecksBefore that is not made, alone on its line and unconditionally, before the
// first elevated, Go or Make command.
func rwfTChecksFirst(p rwfTPromote) []string {
	var findings []string
	cmds := p.script.cmds
	firstAction := len(cmds)
	for i, c := range cmds {
		if argv := c.inner(); c.elevated() || (len(argv) > 0 && (path.Base(argv[0]) == "go" || path.Base(argv[0]) == "make")) {
			firstAction = i
			break
		}
	}
	var at []int
	unquoted := func(w rwfTWord) bool { return len(w.spans) == 1 && w.spans[0].kind == ' ' }
	for _, check := range rwfTChecksBefore {
		// A check is its exact parsed argv, or for the git status check exactly one assignment and nothing else.
		i := slices.IndexFunc(cmds, func(c rwfTCmd) bool {
			at := c.assigns + check.active
			return slices.Equal(c.argv(), check.words) && (check.active == 0 || unquoted(c.toks[at]) && unquoted(c.toks[at-1])) ||
				(c.assigns == 1 && slices.Equal(c.words, check.words))
		})
		at = append(at, i)
		if i < 0 || i > firstAction || !cmds[i].topLevel() || p.script.lines[cmds[i].line].cmds != 1 {
			findings = append(findings, "migration-rehearsal.yaml: the promote step does not first check "+check.what)
		}
	}
	if at[4] > at[3] && at[3] >= 0 {
		findings = append(findings, "migration-rehearsal.yaml: the promote step does not first check "+rwfTChecksBefore[4].what)
	}
	return findings
}

// rwfTFileShape reports the runner, list style, key, action pin, permission and checkout rules of one workflow.
func rwfTFileShape(base string, doc *yaml.Node) []string {
	var findings []string
	if rwfTDuplicateKey(doc) {
		findings = append(findings, base+": a mapping repeats a key")
	}
	flow := false
	rwfTWalk(doc, func(n *yaml.Node) {
		if n.Kind == yaml.SequenceNode && n.Style&yaml.FlowStyle != 0 {
			flow = true
		}
	})
	if flow {
		findings = append(findings, base+": a YAML sequence is in flow style")
	}
	if top := rwfTGet(doc, "permissions"); top == nil || top.Kind != yaml.MappingNode || len(top.Content) != 0 {
		findings = append(findings, base+": the workflow-level permissions are not empty")
	}
	_, jobs := rwfTPairs(rwfTGet(doc, "jobs"))
	var bad []string
	add := func(f string) {
		if !slices.Contains(bad, f) {
			bad = append(bad, f)
		}
	}
	for _, job := range jobs {
		if rwfTGet(job, "uses") != nil {
			add(base + ": a job calls a reusable workflow, which the rows do not support")
			continue
		}
		labels, ok := rwfTRunsOn(job)
		if !ok {
			add(base + ": a job's runner cannot be resolved from a supported matrix")
		}
		for _, label := range labels {
			if !slices.Contains(rwfTRunners, label) {
				add(base + ": a job runs on a runner outside ubuntu-26.04, xcode-27 and windows-2025")
			}
		}
		if perms := rwfTGet(job, "permissions"); perms != nil {
			got := rwfTScalars(perms)
			if perms.Kind != yaml.MappingNode || (len(got) != 0 && !maps.Equal(got, map[string]string{"contents": "read"})) {
				add(base + ": a job is granted a permission beyond contents: read")
			}
		}
		for _, step := range rwfTSteps(job) {
			uses := rwfTStr(step, "uses")
			if uses == "" {
				continue
			}
			if strings.HasPrefix(uses, "./") || strings.HasPrefix(uses, "docker://") {
				add(base + ": a step uses a local or container action, which the rows do not support")
				continue
			}
			action, ref, _ := strings.Cut(uses, "@")
			major, known := rwfTMajors[action]
			switch {
			case !known:
				add(base + ": " + action + " is not in the frozen action major list")
			case ref != major:
				add(base + ": " + action + " is not pinned at its newest major " + major)
			}
			if action == "actions/checkout" && !rwfTTyped(step, "!!bool", "false", "with", "persist-credentials") {
				add(base + ": a checkout keeps its credentials")
			}
		}
	}
	slices.Sort(bad)
	return append(findings, bad...)
}

// rwfTRehearsalJob returns the job of a decoded rehearsal workflow that holds the promote step.
func rwfTRehearsalJob(t *testing.T, doc *yaml.Node) *yaml.Node {
	t.Helper()
	_, jobs := rwfTPairs(rwfTGet(doc, "jobs"))
	for _, job := range jobs {
		if slices.ContainsFunc(rwfTSteps(job), rwfTIsPromote) {
			return job
		}
	}
	t.Fatal("the copy has no promote step")
	return nil
}

func rwfTIsPromote(step *yaml.Node) bool { return rwfTStr(step, "id") == "promote" }

// rwfTUsing returns a predicate for a step that uses action.
func rwfTUsing(action string) func(*yaml.Node) bool {
	return func(step *yaml.Node) bool { return strings.HasPrefix(rwfTStr(step, "uses"), action+"@") }
}

// rwfTStepUsing returns the first step of job that uses action.
func rwfTStepUsing(t *testing.T, job *yaml.Node, action string) *yaml.Node {
	t.Helper()
	i := slices.IndexFunc(rwfTSteps(job), rwfTUsing(action))
	if i < 0 {
		t.Fatalf("the job has no step that uses %s", action)
	}
	return rwfTSteps(job)[i]
}

// rwfTEditCheck replaces the line of the named check of a copy's promote script with edit's result for its rendered
// words.
func rwfTEditCheck(t *testing.T, root, text string, edit func(line string) string) {
	t.Helper()
	rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
		at := rwfTFind(t, p, text, func(c rwfTCmd) bool { return strings.Join(c.words, " ") == text })
		return rwfTReplaceLine(lines, p, at, edit(p.script.cmds[at].source()))
	})
}

func TestRehearsalWorkflowShape(t *testing.T) {
	files := []string{rwfTWorkflowDir}
	editRehearsal := func(edit func(t *testing.T, doc, job *yaml.Node)) func(t *testing.T, root string) {
		return func(t *testing.T, root string) {
			rwfTEditYAML(t, root, rwfTRehearsal, func(t *testing.T, doc *yaml.Node) { edit(t, doc, rwfTRehearsalJob(t, doc)) })
		}
	}
	editChecks := func(edit func(t *testing.T, doc, checks *yaml.Node)) func(t *testing.T, root string) {
		return func(t *testing.T, root string) {
			rwfTEditYAML(t, root, rwfTChecks, func(t *testing.T, doc *yaml.Node) { edit(t, doc, rwfTGet(doc, "jobs", "checks")) })
		}
	}
	tests := map[string]rwfTCase{
		// Catches a body that renames a workflow, changes a runner, writes a flow list, pins a full version or SHA,
		// weakens the dispatch input or the checkout checks, or grants a new permission.
		"success: the rehearsal and checks workflows keep the required shape": {},
		"error: a workflow file ends .yml": {
			mutate: func(t *testing.T, root string) {
				src := filepath.Join(root, filepath.FromSlash(rwfTRehearsal))
				if err := os.Rename(src, strings.TrimSuffix(src, ".yaml")+".yml"); err != nil {
					t.Fatal(err)
				}
			},
			want: "migration-rehearsal.yml: a workflow file does not end .yaml",
		},
		// Catches an inspection that judges neighbouring content that is not a workflow file.
		"success: a directory and a non-workflow file beside the workflows are not judged": {
			mutate: func(t *testing.T, root string) {
				if err := os.Mkdir(filepath.Join(root, filepath.FromSlash(rwfTWorkflowDir), "notes.yml"), 0o700); err != nil {
					t.Fatal(err)
				}
				rwfTWrite(t, root, rwfTWorkflowDir+"/README.md", []byte("workflows\n"))
			},
		},
		"error: the rehearsal job runs on a floating runner label": {
			mutate: editRehearsal(func(t *testing.T, _, job *yaml.Node) { rwfTSetKey(t, job, "runs-on", rwfTPlain("ubuntu-latest")) }),
			want:   "migration-rehearsal.yaml: a job runs on a runner outside ubuntu-26.04, xcode-27 and windows-2025",
		},
		"error: the checks matrix lists a runner outside the allowed labels": {
			mutate: editChecks(func(t *testing.T, _, checks *yaml.Node) {
				runners := rwfTGet(checks, "strategy", "matrix", "runner")
				if runners == nil || runners.Kind != yaml.SequenceNode {
					t.Fatal("the checks job has no runner matrix")
				}
				runners.Content = append(runners.Content, rwfTPlain("macos-latest"))
			}),
			want: "test.yaml: a job runs on a runner outside ubuntu-26.04, xcode-27 and windows-2025",
		},
		"error: a matrix include adds a runner outside the allowed labels": {
			mutate: editChecks(func(t *testing.T, _, checks *yaml.Node) {
				rwfTSetKey(t, rwfTGet(checks, "strategy", "matrix"), "include", rwfTNode(t, "- runner: ubuntu-latest\n"))
			}),
			want: "test.yaml: a job runs on a runner outside ubuntu-26.04, xcode-27 and windows-2025",
		},
		"error: the checks matrix runners come from an expression": {
			mutate: editChecks(func(t *testing.T, _, checks *yaml.Node) {
				rwfTSetKey(t, rwfTGet(checks, "strategy", "matrix"), "runner", rwfTPlain("${{ fromJSON(vars.RUNNERS) }}"))
			}),
			want: "test.yaml: a job's runner cannot be resolved from a supported matrix",
		},
		"error: a list of the checks workflow is written in flow style": {
			mutate: func(t *testing.T, root string) {
				rwfTEditYAML(t, root, rwfTChecks, func(t *testing.T, doc *yaml.Node) {
					changed := false
					rwfTWalk(doc, func(n *yaml.Node) {
						if !changed && n.Kind == yaml.SequenceNode {
							n.Style |= yaml.FlowStyle
							changed = true
						}
					})
					if !changed {
						t.Fatal("the checks workflow has no list")
					}
				})
			},
			want: "test.yaml: a YAML sequence is in flow style",
		},
		"error: a mapping of the rehearsal workflow repeats a key": {
			mutate: editRehearsal(func(t *testing.T, _, job *yaml.Node) {
				job.Content = append(job.Content, rwfTPlain("timeout-minutes"), rwfTPlain("5"))
			}),
			want: "migration-rehearsal.yaml: a mapping repeats a key",
		},
		"error: the rehearsal checkout is pinned at a full version": {
			mutate: editRehearsal(func(t *testing.T, _, job *yaml.Node) {
				rwfTSetKey(t, rwfTStepUsing(t, job, "actions/checkout"), "uses", rwfTPlain("actions/checkout@v7.0.1"))
			}),
			want: "migration-rehearsal.yaml: actions/checkout is not pinned at its newest major v7",
		},
		"error: the checks checkout is pinned at a commit": {
			mutate: editChecks(func(t *testing.T, _, checks *yaml.Node) {
				rwfTSetKey(t, rwfTStepUsing(t, checks, "actions/checkout"), "uses", rwfTPlain("actions/checkout@0123456789abcdef0123456789abcdef01234567"))
			}),
			want: "test.yaml: actions/checkout is not pinned at its newest major v7",
		},
		"error: a checks step uses a local action": {
			mutate: editChecks(func(t *testing.T, _, checks *yaml.Node) {
				rwfTSetKey(t, rwfTStepUsing(t, checks, "actions/setup-go"), "uses", rwfTPlain("./.github/actions/setup-go"))
			}),
			want: "test.yaml: a step uses a local or container action, which the rows do not support",
		},
		"error: the rehearsal checkout keeps its credentials": {
			mutate: editRehearsal(func(t *testing.T, _, job *yaml.Node) {
				rwfTDeleteKey(t, rwfTGet(rwfTStepUsing(t, job, "actions/checkout"), "with"), "persist-credentials")
			}),
			want: "migration-rehearsal.yaml: a checkout keeps its credentials",
		},
		"error: the rehearsal job does not check out the revision": {
			mutate: editRehearsal(func(t *testing.T, _, job *yaml.Node) {
				rwfTDeleteStep(t, job, rwfTStepUsing(t, job, "actions/checkout"))
			}),
			want: "migration-rehearsal.yaml: the job does not check out the revision before the promote step",
		},
		"error: the approved_sha input is optional": {
			mutate: editRehearsal(func(t *testing.T, doc, _ *yaml.Node) {
				rwfTSetKey(t, rwfTGet(doc, "on", "workflow_dispatch", "inputs", "approved_sha"), "required", rwfTPlain("false"))
			}),
			want: "migration-rehearsal.yaml: the approved_sha dispatch input is not a required string",
		},
		"error: the approved_sha input requirement is a string": {
			mutate: editRehearsal(func(t *testing.T, doc, _ *yaml.Node) {
				rwfTSetKey(t, rwfTGet(doc, "on", "workflow_dispatch", "inputs", "approved_sha"), "required",
					&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "true", Style: yaml.DoubleQuotedStyle})
			}),
			want: "migration-rehearsal.yaml: the approved_sha dispatch input is not a required string",
		},
		"error: the rehearsal also runs on push": {
			mutate: editRehearsal(func(t *testing.T, doc, _ *yaml.Node) { rwfTSetKey(t, rwfTGet(doc, "on"), "push", rwfTPlain("")) }),
			want:   "migration-rehearsal.yaml: the workflow runs on an event other than manual dispatch",
		},
		"error: the approved revision is not compared with the checked-out revision": {
			mutate: func(t *testing.T, root string) {
				rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
					at := rwfTFind(t, p, "the approved revision comparison", func(c rwfTCmd) bool {
						return strings.Join(c.words, " ") == rwfTChecksBefore[2].text
					})
					return rwfTDeleteCmd(t, lines, p, at)
				})
			},
			want: "migration-rehearsal.yaml: the promote step does not first check the approved revision against the checked-out revision",
		},
		"error: the approved revision comparison cannot fail the step": {
			mutate: func(t *testing.T, root string) {
				rwfTEditCheck(t, root, rwfTChecksBefore[2].text, func(line string) string { return line + " || true" })
			},
			want: "migration-rehearsal.yaml: the promote step does not first check the approved revision against the checked-out revision",
		},
		"error: the clean checkout check runs only under a condition": {
			mutate: func(t *testing.T, root string) {
				rwfTEditCheck(t, root, rwfTChecksBefore[3].text, func(line string) string {
					return "if test -n \"$CI\"; then " + line + "; fi"
				})
			},
			want: "migration-rehearsal.yaml: the promote step does not first check a clean checkout",
		},
		"error: the clean checkout check passes when git status fails": {
			mutate: func(t *testing.T, root string) {
				rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
					status := rwfTFind(t, p, "the git status assignment", func(c rwfTCmd) bool { return strings.Join(c.words, " ") == rwfTChecksBefore[4].text })
					clean := rwfTFind(t, p, "the clean checkout test", func(c rwfTCmd) bool { return strings.Join(c.words, " ") == rwfTChecksBefore[3].text })
					lines = rwfTReplaceLine(lines, p, clean, `test -z "$(git status --porcelain --untracked-files=all)"`)
					return rwfTDeleteCmd(t, lines, p, status)
				})
			},
			want: "migration-rehearsal.yaml: the promote step does not first check that git status succeeded",
		},
		"error: the git status output is exported": {
			mutate: func(t *testing.T, root string) {
				rwfTEditCheck(t, root, rwfTChecksBefore[4].text, func(line string) string { return "export " + line })
			},
			want: "migration-rehearsal.yaml: the promote step does not first check that git status succeeded",
		},
		"error: the promote script overrides the approved revision": {
			mutate: func(t *testing.T, root string) {
				rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
					at := rwfTFind(t, p, "the form check", func(c rwfTCmd) bool { return strings.Join(c.words, " ") == rwfTChecksBefore[0].text })
					return rwfTInsertBefore(lines, p, at, "APPROVED_SHA=$GITHUB_SHA")
				})
			},
			want: "migration-rehearsal.yaml: the promote step overrides the approved revision input",
		},
		"error: the promote step environment overrides the approved revision": {
			mutate: editRehearsal(func(t *testing.T, _, job *yaml.Node) {
				promote := rwfTSteps(job)[slices.IndexFunc(rwfTSteps(job), rwfTIsPromote)]
				rwfTSetKey(t, promote, "env", rwfTNode(t, "APPROVED_SHA: ${{ github.sha }}\n"))
			}),
			want: "migration-rehearsal.yaml: the promote step overrides the approved revision input",
		},
		"error: the promote step turns errexit off before its checks": {
			mutate: func(t *testing.T, root string) {
				rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
					at := rwfTFind(t, p, "the form check", func(c rwfTCmd) bool { return strings.Join(c.words, " ") == rwfTChecksBefore[0].text })
					return rwfTInsertBefore(lines, p, at, "set +e")
				})
			},
			want: "migration-rehearsal.yaml: the promote step does not stop at its first failing command",
		},
		"error: the promote step continues on error": {
			mutate: editRehearsal(func(t *testing.T, _, job *yaml.Node) {
				rwfTSetKey(t, rwfTSteps(job)[slices.IndexFunc(rwfTSteps(job), rwfTIsPromote)], "continue-on-error", rwfTPlain("true"))
			}),
			want: "migration-rehearsal.yaml: the promote step may run or succeed past a failure",
		},
		"error: the rehearsal job is granted an added permission": {
			mutate: editRehearsal(func(t *testing.T, _, job *yaml.Node) {
				rwfTSetKey(t, rwfTGet(job, "permissions"), "id-token", rwfTPlain("write"))
			}),
			want: "migration-rehearsal.yaml: a job is granted a permission beyond contents: read",
		},
		"error: the rehearsal workflow grants permissions at the top": {
			mutate: editRehearsal(func(t *testing.T, doc, _ *yaml.Node) { rwfTSetKey(t, doc, "permissions", rwfTPlain("read-all")) }),
			want:   "migration-rehearsal.yaml: the workflow-level permissions are not empty",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			rwfTRun(t, rwfTShapeFindings, files, tt)
		})
	}
}

// Prebuild: the helper, the gateway and the tagged test binary are each built once, unconditionally and unprivileged,
// before anything uses them and before either suite starts, and the writer, the observer launch and both stages use
// exactly the paths the builds wrote. The evidence wrapper, when it is kept, does not elevate.

// rwfTBuild is one compiling Go toolchain invocation of the promote script.
type rwfTBuild struct {
	at     int
	output string
	pkg    string
	test   bool
	tags   string
}

// rwfTBuilds returns every invocation of the Go toolchain that compiles or runs code, elevated or not, and the number
// of other compiling invocations.
func rwfTBuilds(p rwfTPromote) (builds []rwfTBuild, other int) {
	for i, c := range p.script.cmds {
		argv := c.inner()
		if len(argv) < 2 || path.Base(argv[0]) != "go" {
			continue
		}
		switch argv[1] {
		case "build", "test":
			b := rwfTBuild{at: i, test: argv[1] == "test", pkg: argv[len(argv)-1]}
			hasC := false
			for j := 2; j < len(argv); j++ {
				switch w := argv[j]; {
				case w == "-o" && j+1 < len(argv):
					b.output = argv[j+1]
				case w == "-tags" && j+1 < len(argv):
					b.tags = argv[j+1]
				case strings.HasPrefix(w, "-tags="):
					b.tags = strings.TrimPrefix(w, "-tags=")
				case w == "-c":
					hasC = true
				}
			}
			if b.test && !hasC {
				other++
				continue
			}
			builds = append(builds, b)
		case "run", "install", "generate", "tool", "vet":
			other++
		}
	}
	return builds, other
}

// rwfTAllocated reports whether a build output is an absolute path, or a name below a directory variable the script
// assigns once, unconditionally, before the build at position at, to an absolute directory it allocates.
func rwfTAllocated(p rwfTPromote, output string, at int) bool {
	if strings.HasPrefix(output, "/") || strings.HasPrefix(output, "$RUNNER_TEMP/") {
		return !strings.Contains(output, "..")
	}
	dir, name, ok := strings.Cut(output, "/")
	if !ok || name == "" || strings.Contains(name, "/") || strings.Contains(name, "$") {
		return false
	}
	value, ok := p.valueAt(dir, at)
	return ok && rwfTAbsoluteDir(value)
}

// rwfTPrebuild returns the output paths of the helper, the gateway and the tagged test binary, "" for one that is not
// built exactly once.
func rwfTPrebuild(p rwfTPromote) (helper, gateway, testBinary string, findings []string) {
	builds, other := rwfTBuilds(p)
	first := p.firstSuite()
	pick := func(what string, match func(b rwfTBuild) bool) string {
		var found []rwfTBuild
		for _, b := range builds {
			if match(b) {
				found = append(found, b)
			}
		}
		if len(found) != 1 {
			findings = append(findings, "the promote step does not build "+what+" exactly once")
			return ""
		}
		b := found[0]
		if !rwfTAllocated(p, b.output, b.at) {
			findings = append(findings, "the promote step does not write "+what+" to an absolute path the job allocated before the build")
		}
		c := p.script.cmds[b.at]
		if b.at > first || c.elevated() || !c.topLevel() {
			findings = append(findings, "the promote step does not build "+what+" unconditionally and unprivileged before either suite starts")
		}
		for _, u := range p.script.cmds[:b.at] {
			if slices.ContainsFunc(u.words, func(w string) bool { return w == b.output || strings.HasSuffix(w, "="+b.output) }) {
				findings = append(findings, "the promote step uses "+what+" before building it")
				break
			}
		}
		return b.output
	}
	helper = pick("the evidence helper", func(b rwfTBuild) bool { return !b.test && b.pkg == "./internal/tools/migrationevidence" })
	gateway = pick("the gateway", func(b rwfTBuild) bool { return !b.test && b.pkg == "." })
	testBinary = pick("the tagged migrate test binary", func(b rwfTBuild) bool {
		return b.test && b.pkg == "./internal/migrate" && b.tags == "process,rehearsal"
	})
	if other > 0 || len(builds) != 3 {
		findings = append(findings, "the promote step runs the Go toolchain for more than the three builds")
	}
	return helper, gateway, testBinary, findings
}

// rwfTElevates reports whether a parsed script elevates a command at any depth.
func rwfTElevates(s rwfTScript) bool {
	elevated := false
	rwfTEach(s, func(c rwfTCmd, _ bool) { elevated = elevated || c.elevated() })
	return elevated
}

func rwfTPrebuildFindings(root string) []string {
	_, p, err := rwfTInspectRehearsalWorkflow(root)
	if err != nil {
		return []string{err.Error()}
	}
	helper, gateway, testBinary, findings := rwfTPrebuild(p)
	findings = append(findings, p.refused...)
	if len(p.observer) != 1 || len(p.kill) != 1 || len(p.writer) != 1 {
		return append(findings, "the promote step does not have exactly one metadata writer, observer launch and kill launch")
	}
	if helper != "" && p.script.cmds[p.writer[0]].argv()[0] != helper {
		findings = append(findings, "the metadata writer is not started by the built helper's path")
	}
	if !p.script.cmds[p.writer[0]].topLevel() || p.writer[0] > p.firstSuite() {
		findings = append(findings, "the metadata writer does not run once, unconditionally, before either suite starts")
	}
	if observer := p.observerArgs(); helper != "" && (len(observer) == 0 || observer[0] != helper) {
		findings = append(findings, "the observer is not started by the built helper's path")
	}
	for _, at := range slices.Concat(p.observer, p.kill) {
		if slices.ContainsFunc(p.script.cmds[at].words, func(w string) bool {
			return path.Base(w) == "go" || strings.Contains(w, "hack/migration-evidence") || strings.Contains(w, "$(") || w == "command" || w == "which"
		}) {
			findings = append(findings, "an elevated suite launch runs the Go toolchain, the evidence wrapper or a lookup")
		}
	}
	// Both stages receive the gateway and the test binary by copy from the build outputs, and the kill suite runs the
	// test binary that copy staged.
	first := p.firstSuite()
	staged := map[string]bool{}
	for _, stage := range []struct{ what, word string }{{"main", rwfTOne(p.observerArgs(), "stage")}, {"kill", "$" + p.killStage()}} {
		for _, file := range []struct{ name, src string }{{"claude-code-model-gateway", gateway}, {"migrate.test", testBinary}} {
			if file.src == "" {
				continue
			}
			copied := slices.ContainsFunc(p.script.cmds[:first], func(c rwfTCmd) bool {
				src, ok := rwfTCp(c, stage.word+"/"+file.name)
				return ok && src == file.src && c.topLevel() && !c.elevated()
			})
			if copied && file.name == "migrate.test" {
				staged[stage.word+"/"+file.name] = true
			}
			if !copied || stage.word == "$" || stage.word == "" {
				findings = append(findings, "the "+stage.what+" stage does not receive "+file.name+" by copy from its build output")
			}
		}
	}
	_, service := p.killService()
	if _, _, command := rwfTEnv(service); testBinary != "" && (len(command) == 0 || !staged[command[0]]) {
		findings = append(findings, "the kill suite does not run the test binary staged from the build")
	}
	// The retained wrapper is read by the same parser, which allows its exec form, and walked semantically in its scope.
	if data, err := rwfTRead(root, rwfTWrapper); err == nil {
		s, err := rwfTParse(string(data), true)
		if err != nil {
			findings = append(findings, "the retained evidence wrapper uses shell syntax outside the supported subset")
		} else if rwfTElevates(s) {
			findings = append(findings, "the retained evidence wrapper elevates")
		}
		if err == nil {
			err = rwfTCheck(s, rwfTWrapperScope)
		}
		if errors.Is(err, errRwfTPolicy) {
			findings = append(findings, "the retained evidence wrapper runs "+err.Error())
		}
	}
	return findings
}

func TestRehearsalWorkflowPrebuild(t *testing.T) {
	files := []string{rwfTRehearsal, rwfTWrapper}
	tests := map[string]rwfTCase{
		// Catches a body that keeps the go run wrapper for the writer or the observer, compiles under sudo, builds
		// twice or after a use, or stages and runs a binary other than the one it built.
		"success: the three binaries are built once before elevation and used by their exact paths": {},
		"error: the elevated observer starts the old go run wrapper": {
			mutate: func(t *testing.T, root string) {
				rwfTEditWords(t, root, rwfTObserverIndex, func(t *testing.T, p rwfTPromote, words []string) []string {
					words[len(words)-len(p.observerArgs())] = "$GITHUB_WORKSPACE/hack/migration-evidence"
					return words
				})
			},
			want: "an elevated suite launch runs the Go toolchain, the evidence wrapper or a lookup",
		},
		"error: the tagged test binary is compiled under sudo": {
			mutate: func(t *testing.T, root string) {
				rwfTEditWords(t, root, func(t *testing.T, p rwfTPromote) int {
					return rwfTFind(t, p, "the tagged test build", func(c rwfTCmd) bool {
						argv := c.argv()
						return len(argv) > 2 && path.Base(argv[0]) == "go" && argv[1] == "test" && slices.Contains(argv, "-c")
					})
				}, func(t *testing.T, p rwfTPromote, words []string) []string {
					return append([]string{"/usr/bin/sudo", "/usr/bin/env", "-i", "PATH=/usr/sbin:/usr/bin:/sbin:/bin"}, words...)
				})
			},
			want: "the promote step does not build the tagged migrate test binary unconditionally and unprivileged before either suite starts",
		},
		"error: the helper is compiled again by go run for the writer": {
			mutate: func(t *testing.T, root string) {
				rwfTEditWords(t, root, func(t *testing.T, p rwfTPromote) int { return p.writer[0] }, func(t *testing.T, p rwfTPromote, words []string) []string {
					argv := p.script.cmds[p.writer[0]].argv()
					return append([]string{"go", "run", "./internal/tools/migrationevidence"}, argv[1:]...)
				})
			},
			want: "the metadata writer is not started by the built helper's path",
		},
		"error: the gateway is built a second time": {
			mutate: func(t *testing.T, root string) {
				rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
					return rwfTInsertBefore(lines, p, rwfTObserverIndex(t, p), "go build -o \"$RUNNER_TEMP/second-gateway\" .")
				})
			},
			want: "the promote step does not build the gateway exactly once",
		},
		"error: the gateway is copied before it is built": {
			mutate: func(t *testing.T, root string) {
				rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
					build := rwfTFind(t, p, "the gateway build", func(c rwfTCmd) bool {
						argv := c.argv()
						return len(argv) > 2 && argv[0] == "go" && argv[1] == "build" && argv[len(argv)-1] == "."
					})
					return rwfTMoveBefore(t, lines, p, build, p.writer[0])
				})
			},
			want: "the promote step uses the gateway before building it",
		},
		"error: the kill suite runs a test binary the build did not stage": {
			mutate: func(t *testing.T, root string) {
				rwfTEditWords(t, root, rwfTKillIndex, func(t *testing.T, p rwfTPromote, words []string) []string {
					_, _, command := rwfTEnv(words[rwfTServiceStart(p):])
					words[len(words)-len(command)] = "$GITHUB_WORKSPACE/migrate.test"
					return words
				})
			},
			want: "the kill suite does not run the test binary staged from the build",
		},
		"error: the retained evidence wrapper elevates": {
			mutate: func(t *testing.T, root string) {
				rwfTEditText(t, root, rwfTWrapper, func(t *testing.T, text string) string {
					return rwfTReplaceOnce(t, text, "exec go -C", "exec sudo go -C")
				})
			},
			want: "the retained evidence wrapper elevates",
		},
		"error: the retained evidence wrapper elevates inside a substitution": {
			mutate: func(t *testing.T, root string) {
				rwfTEditText(t, root, rwfTWrapper, func(t *testing.T, text string) string {
					return rwfTReplaceOnce(t, text, `"$(dirname -- "$0")/.."`, `"$(doas dirname -- "$0")/.."`)
				})
			},
			want: "the retained evidence wrapper elevates",
		},
		"error: the retained evidence wrapper uses a form outside the subset": {
			mutate: func(t *testing.T, root string) {
				rwfTEditText(t, root, rwfTWrapper, func(t *testing.T, text string) string {
					return rwfTReplaceOnce(t, text, "exec go -C", "eval go -C")
				})
			},
			want: "the retained evidence wrapper uses shell syntax outside the supported subset",
		},
		"error: the metadata writer is only echoed": {
			mutate: func(t *testing.T, root string) {
				rwfTEditWords(t, root, func(t *testing.T, p rwfTPromote) int { return p.writer[0] }, func(t *testing.T, p rwfTPromote, words []string) []string {
					return append([]string{"echo"}, p.script.cmds[p.writer[0]].argv()...)
				})
			},
			want: "the promote step does not have exactly one metadata writer, observer launch and kill launch",
		},
		"error: the metadata writer runs only under a condition": {
			mutate: func(t *testing.T, root string) {
				rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
					return rwfTReplaceLine(lines, p, p.writer[0], "if test -n \"$CI\"; then "+p.script.cmds[p.writer[0]].source()+"; fi")
				})
			},
			want: "the metadata writer does not run once, unconditionally, before either suite starts",
		},
		"error: the build output directory is allocated after the builds": {
			mutate: func(t *testing.T, root string) {
				rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
					dir, _, _ := strings.Cut(p.observerArgs()[0], "/")
					at := p.assignedAt[rwfTVar(dir)]
					if len(at) != 1 {
						t.Fatal("the build output directory is not assigned once")
					}
					return rwfTMoveBefore(t, lines, p, at[0], rwfTObserverIndex(t, p))
				})
			},
			want: "the promote step does not write the evidence helper to an absolute path the job allocated before the build",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			rwfTRun(t, rwfTPrebuildFindings, files, tt)
		})
	}
}

// Elevation: every elevated command is one of the existing scopes (the lsof prerequisite guarded by the absence of
// lsof, the observer launch and the kill launch), started by an absolute sudo through env -i with an allowlisted
// environment that takes no value by indirection, a PATH of system directories and the established executable of its
// scope. The kill unit has a bounded option and property set, and its service gets its own cleared environment and a
// PATH built only from system directories and the resolved tool directories. No elevation hides in a substitution or
// another step.

// rwfTSystemDirs are the directories a privileged PATH may name.
var rwfTSystemDirs = []string{"/usr/local/sbin", "/usr/local/bin", "/usr/sbin", "/usr/bin", "/sbin", "/bin"}

// rwfTPrivilegedEnv is, per elevated scope, the names its env -i may set: the names the base revision passes, no more.
var rwfTPrivilegedEnv = map[string][]string{
	"apt update":  {"PATH"},
	"apt install": {"PATH", "DEBIAN_FRONTEND"},
	"observer launch": {
		"PATH", "GOCACHE", "GOMODCACHE", "GOPATH", "GOTOOLCHAIN", "GITHUB_SHA", "APPROVED_SHA", "GITHUB_RUN_ID",
		"GITHUB_RUN_ATTEMPT", "GITHUB_WORKSPACE", "RUNNER_OS", "RUNNER_TEMP", "REHEARSAL_STAGE", "REHEARSAL_EVIDENCE",
		"REHEARSAL_UNIT", "REHEARSAL_NODE",
	},
	"kill launch": {"PATH"},
}

// rwfTServiceEnv are the names the kill service's env -i may set.
var rwfTServiceEnv = []string{"HOME", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "TMPDIR", "GOTOOLCHAIN", "PATH", "REHEARSAL_STAGE", "REHEARSAL_UNIT", "REHEARSAL_NODE"}

// rwfTScopeExecutables are the established absolute executables of the apt and kill scopes.
var rwfTScopeExecutables = map[string][]string{
	"apt update":  {"/usr/bin/apt-get", "/bin/apt-get"},
	"apt install": {"/usr/bin/apt-get", "/bin/apt-get"},
	"kill launch": {"/usr/bin/systemd-run", "/bin/systemd-run"},
}

// rwfTKillProperties are the unit properties the kill launch sets besides the user and its two path lists.
var rwfTKillProperties = []string{
	"NoNewPrivileges=yes",
	"PrivateNetwork=yes",
	"KillMode=control-group",
	"UMask=0077",
	"ProtectSystem=strict",
	"RuntimeMaxSec=1200",
}

const rwfTLsofGuard = "! command -v lsof >/dev/null"

var rwfTPlainValueRe = regexp.MustCompile(`^(\$\{?([A-Za-z_][A-Za-z0-9_]*)\}?)?([^$` + "`" + `]*)$`)

// rwfTPlainValue reports whether an assigned value is a literal, or one variable reference followed by literal text,
// and names neither PATH nor HOME.
func rwfTPlainValue(v string) bool {
	m := rwfTPlainValueRe.FindStringSubmatch(v)
	if m == nil || m[2] == "PATH" || m[2] == "HOME" {
		return false
	}
	return m[1] == "" || strings.HasPrefix(m[1], "${") == strings.HasSuffix(m[1], "}")
}

// rwfTEnvScoped reports whether every assignment names an allowed name once and takes a plain value.
func rwfTEnvScoped(names, values, allowed []string) bool {
	seen := map[string]bool{}
	for i, n := range names {
		if !slices.Contains(allowed, n) || seen[n] || !rwfTPlainValue(values[i]) {
			return false
		}
		seen[n] = true
	}
	return true
}

// rwfTSystemPath reports whether a PATH value is a literal list of system directories.
func rwfTSystemPath(v string) bool {
	if v == "" || strings.Contains(v, "$") {
		return false
	}
	for dir := range strings.SplitSeq(v, ":") {
		if !slices.Contains(rwfTSystemDirs, dir) {
			return false
		}
	}
	return true
}

// rwfTServicePath reports whether the service PATH is built only from system directories and the directories of the
// tool paths the observer is given, each reached through variables the script assigns once, unconditionally.
func rwfTServicePath(p rwfTPromote, v string, tools []string, use int) bool {
	if rwfTVar(v) != "" {
		value, ok := p.valueAt(v, use)
		if !ok {
			return false
		}
		v = value
	}
	if v == "" {
		return false
	}
	for elem := range strings.SplitSeq(v, ":") {
		if slices.Contains(rwfTSystemDirs, elem) {
			continue
		}
		value, ok := p.valueAt(elem, use)
		words := rwfTSubstCmd(value)
		if !ok || len(words) < 2 || len(words) > 3 || words[0] != "dirname" || (len(words) == 3 && words[1] != "--") ||
			!slices.Contains(tools, words[len(words)-1]) || words[len(words)-1] == "" {
			return false
		}
	}
	return true
}

func rwfTElevationFindings(root string) []string {
	wf, p, err := rwfTInspectRehearsalWorkflow(root)
	if err != nil {
		return []string{err.Error()}
	}
	helper, _, _, _ := rwfTPrebuild(p)
	findings := slices.Clone(p.refused)
	add := func(f string) {
		if !slices.Contains(findings, f) {
			findings = append(findings, f)
		}
	}
	if len(p.observer) != 1 || len(p.kill) != 1 {
		add("the promote step does not have exactly one observer launch and one kill launch")
	}
	_, jobs := rwfTPairs(rwfTGet(wf.doc, "jobs"))
	for _, job := range jobs {
		for _, step := range rwfTSteps(job) {
			// A semantic walk of every other run step of the rehearsal workflow, in the marker scope.
			if run := rwfTStr(step, "run"); step != wf.promote && run != "" {
				if s, err := rwfTParseScript(run); err != nil {
					add("a step other than the promote step uses shell syntax outside the supported subset")
				} else if rwfTElevates(s) {
					add("a step other than the promote step runs an elevated command")
				} else if err := rwfTCheck(s, rwfTMarkerScope); err != nil {
					add("a step other than the promote step runs " + err.Error())
				}
			}
		}
	}
	rwfTEach(p.script, func(c rwfTCmd, nested bool) {
		if nested && c.elevated() {
			add("an elevated command is hidden in a command substitution")
		}
	})
	counts := map[string]int{}
	for i, c := range p.script.cmds {
		if !c.elevated() {
			continue
		}
		label := ""
		apt := slices.ContainsFunc(c.words, func(w string) bool { return path.Base(w) == "apt-get" })
		switch {
		case slices.Contains(p.observer, i):
			label = "observer launch"
		case slices.Contains(p.kill, i):
			label = "kill launch"
		case apt && slices.Contains(c.words, "update"):
			label = "apt update"
		case apt && slices.Contains(c.words, "install"):
			label = "apt install"
		default:
			add("the promote step has an elevated command outside the apt prerequisite and the two suite launches")
			continue
		}
		counts[label]++
		if counts[label] > 1 {
			add("the promote step has an elevated command outside the apt prerequisite and the two suite launches")
		}
		// The layers are exactly an absolute sudo without options or assignments, then an absolute env with -i alone.
		words := c.argv()
		sudo, env := c.layers[0], rwfTLayer{}
		if len(c.layers) > 1 {
			env = c.layers[1]
		}
		if sudo.at != 0 || !slices.Contains([]string{"/usr/bin/sudo", "/bin/sudo"}, sudo.exe) {
			add(label + ": does not start with /usr/bin/sudo")
		}
		if !slices.Contains([]string{"/usr/bin/env", "/bin/env"}, env.exe) || !slices.Contains(env.opts, "-i") {
			add(label + ": does not clear the environment with /usr/bin/env -i")
		}
		if len(sudo.opts) > 0 || len(sudo.assigns) > 0 || len(env.opts) > 1 {
			add(label + ": sudo takes an option or an assignment, or env an option beyond -i")
		}
		if slices.ContainsFunc(words, func(w string) bool { return !p.sourced(w, i) }) {
			add(label + ": an operand takes a variable that is not assigned once before the launch")
		}
		names, values, _ := rwfTEnv(words[min(1, len(words)):])
		if v, ok := rwfTEnvValue(names, values, "PATH"); !ok || !rwfTSystemPath(v) {
			add(label + ": the privileged PATH is not a fixed list of system directories")
		}
		if !rwfTEnvScoped(names, values, rwfTPrivilegedEnv[label]) {
			add(label + ": the privileged environment sets a name outside its scope or takes a value by indirection")
		}
		if v, ok := rwfTEnvValue(names, values, "DEBIAN_FRONTEND"); slices.Contains(names, "DEBIAN_FRONTEND") && (!ok || v != "noninteractive") {
			add(label + ": the privileged environment sets a name outside its scope or takes a value by indirection")
		}
		inner := c.inner()
		established := len(inner) > 0 && slices.Contains(rwfTScopeExecutables[label], inner[0])
		if label == "observer launch" {
			established = len(inner) > 0 && helper != "" && inner[0] == helper
		}
		if !established {
			add(label + ": does not start the established executable of its scope")
		}
		switch label {
		case "apt update", "apt install":
			want := []string{"update"}
			if label == "apt install" {
				want = []string{"install", "-y", "--no-install-recommends", "lsof"}
			}
			if len(inner) == 0 || !slices.Equal(inner[1:], want) {
				add(label + ": runs other operands than the lsof prerequisite")
			}
			if !slices.Equal(c.guards, []string{rwfTLsofGuard}) || c.chained {
				add(label + ": is not guarded by the absence of lsof")
			}
		default:
			if !c.topLevel() {
				add(label + ": does not run unconditionally at the top level of the script")
			}
		}
	}
	if len(p.kill) == 1 {
		for _, f := range rwfTKillFindings(p) {
			add(f)
		}
	}
	if len(p.observer) == 1 {
		observer, at := p.observerArgs(), p.observer[0]
		if v, ok := p.valueAt(rwfTOne(observer, "unit"), at); !ok || rwfTNormalize(v) != "mg-rehearsal-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT" {
			add("observer launch: the unit name is not derived from the run and attempt")
		}
		// Each tool path is resolved once, unprivileged, to the canonical path of the tool the job set up.
		for _, tool := range []string{"go", "node"} {
			v, ok := p.valueAt(rwfTOne(observer, tool+"-bin"), at)
			words := rwfTSubstCmd(v)
			if !ok || len(words) != 4 || !slices.Equal(words[:3], []string{"realpath", "-e", "--"}) || !slices.Equal(rwfTSubstCmd(words[3]), []string{"command", "-v", tool}) {
				add("observer launch: a tool path is not resolved once, unprivileged, before the launch")
			}
		}
		for _, id := range []struct{ flag, cmd string }{{"service-uid", "$(id -u)"}, {"service-gid", "$(id -g)"}, {"service-user", "$(id -un)"}} {
			if v, ok := p.valueAt(rwfTOne(observer, id.flag), at); !ok || v != id.cmd {
				add("observer launch: the service identity is not the job's own user")
			}
		}
	}
	return findings
}

func rwfTKillFindings(p rwfTPromote) []string {
	var findings []string
	options, service := p.killService()
	counts := map[string]int{}
	for _, opt := range options {
		name, value, hasValue := strings.Cut(opt, "=")
		switch name {
		case "--property":
		case "--unit", "--working-directory":
			counts[name]++
		case "--wait", "--pipe", "--collect":
			counts[name]++
			if hasValue {
				findings = append(findings, "kill launch: systemd-run option "+name+" is not one of the bounded set")
			}
		default:
			findings = append(findings, "kill launch: systemd-run option "+name+" is not one of the bounded set")
		}
		if name == "--working-directory" && value != "$GITHUB_WORKSPACE" {
			findings = append(findings, "kill launch: systemd-run option --working-directory is not one of the bounded set")
		}
	}
	for _, name := range []string{"--unit", "--wait", "--pipe", "--collect", "--working-directory"} {
		if counts[name] != 1 {
			findings = append(findings, "kill launch: systemd-run option "+name+" is missing or repeated")
		}
	}
	if len(service) < 2 || !slices.Contains([]string{"/usr/bin/env", "/bin/env"}, service[0]) || service[1] != "-i" {
		findings = append(findings, "kill launch: the service command is not started through /usr/bin/env -i")
	}
	names, values, command := rwfTEnv(service)
	if len(command) == 0 || !strings.Contains(command[0], "/") || !rwfTPlainValue(command[0]) ||
		(!strings.HasPrefix(command[0], "/") && !strings.HasPrefix(command[0], "$")) {
		findings = append(findings, "kill launch: the service starts an executable that is not named by an absolute path")
	}
	if !rwfTEnvScoped(names, values, rwfTServiceEnv) {
		findings = append(findings, "kill launch: the service environment sets a name outside its scope or takes a value by indirection")
	}
	outerNames, outerValues, _ := rwfTEnv(p.script.cmds[p.kill[0]].argv()[min(1, len(p.script.cmds[p.kill[0]].argv())):])
	outer, _ := rwfTEnvValue(outerNames, outerValues, "PATH")
	servicePath, ok := rwfTEnvValue(names, values, "PATH")
	if !ok || strings.Contains(servicePath, "$PATH") || strings.Contains(servicePath, "${PATH}") || servicePath == outer {
		findings = append(findings, "kill launch: the service PATH is not explicit and distinct from the privileged PATH")
	}
	observer := p.observerArgs()
	tools := slices.DeleteFunc([]string{rwfTOne(observer, "node-bin"), rwfTOne(observer, "go-bin")}, func(s string) bool { return s == "" })
	if !ok || !rwfTServicePath(p, servicePath, tools, p.kill[0]) {
		findings = append(findings, "kill launch: the service PATH is not built from system directories and the resolved tool directories")
	}
	properties := rwfTFlag(options, "property")
	names2 := map[string]int{}
	for _, prop := range properties {
		name, _, _ := strings.Cut(prop, "=")
		names2[name]++
		if !slices.Contains([]string{"User", "NoNewPrivileges", "PrivateNetwork", "KillMode", "UMask", "ProtectSystem", "ReadWritePaths", "InaccessiblePaths", "RuntimeMaxSec"}, name) {
			findings = append(findings, "kill launch: unit property "+name+" is not one of the bounded set")
		}
	}
	for _, want := range rwfTKillProperties {
		name, _, _ := strings.Cut(want, "=")
		if names2[name] != 1 || !slices.Contains(properties, want) {
			findings = append(findings, "kill launch: unit property "+name+" is missing or weakened")
		}
	}
	user := rwfTOne(observer, "service-user")
	if names2["User"] != 1 || user == "" || !slices.Contains(properties, "User="+user) {
		findings = append(findings, "kill launch: unit property User is missing or weakened")
	}
	if v, ok := p.valueAt(rwfTOne(options, "unit"), p.kill[0]); !ok || rwfTNormalize(v) != "mg-rehearsal-kill-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT" {
		findings = append(findings, "kill launch: the unit name is not derived from the run and attempt")
	}
	return findings
}

// rwfTEditKill replaces the kill launch of a copy with edit's result for its words and the position of its service
// command.
func rwfTEditKill(t *testing.T, root string, edit func(t *testing.T, words []string, service int) []string) {
	t.Helper()
	rwfTEditWords(t, root, rwfTKillIndex, func(t *testing.T, p rwfTPromote, words []string) []string {
		return edit(t, words, rwfTServiceStart(p))
	})
}

// rwfTSetWord replaces the first word of words[from:] for which match holds, failing the row when there is none.
func rwfTSetWord(t *testing.T, words []string, from int, match func(string) bool, value string) []string {
	t.Helper()
	i := slices.IndexFunc(words[from:], match)
	if i < 0 {
		t.Fatal("no word to replace")
	}
	words[from+i] = value
	return words
}

func rwfTIsSudo(w string) bool { return w == "sudo" || strings.HasSuffix(w, "/sudo") }

func rwfTPrefixed(prefix string) func(string) bool {
	return func(w string) bool { return strings.HasPrefix(w, prefix) }
}

func rwfTAptIndex(op string) func(t *testing.T, p rwfTPromote) int {
	return func(t *testing.T, p rwfTPromote) int {
		return rwfTFind(t, p, "the apt "+op, func(c rwfTCmd) bool { return c.elevated() && slices.Contains(c.words, op) })
	}
}

func TestRehearsalWorkflowElevation(t *testing.T) {
	files := []string{rwfTRehearsal}
	observerWords := func(edit func(t *testing.T, p rwfTPromote, words []string) []string) func(t *testing.T, root string) {
		return func(t *testing.T, root string) { rwfTEditWords(t, root, rwfTObserverIndex, edit) }
	}
	insertBeforeKill := func(text string) func(t *testing.T, root string) {
		return func(t *testing.T, root string) {
			rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
				return rwfTInsertBefore(lines, p, rwfTKillIndex(t, p), text)
			})
		}
	}
	tests := map[string]rwfTCase{
		// Catches a body that keeps a bare sudo, keeps the caller's PATH or environment, starts an unqualified or
		// unexpected program, weakens or extends the unit, or adds an elevated command anywhere.
		"success: every elevated command is bounded to its existing scope": {},
		"error: the apt prerequisite runs a bare sudo": {
			mutate: func(t *testing.T, root string) {
				rwfTEditWords(t, root, rwfTAptIndex("update"), func(t *testing.T, _ rwfTPromote, words []string) []string {
					return rwfTSetWord(t, words, 0, rwfTIsSudo, "sudo")
				})
			},
			want: "apt update: does not start with /usr/bin/sudo",
		},
		"error: the apt prerequisite runs without its lsof guard": {
			mutate: func(t *testing.T, root string) {
				rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
					at := rwfTFind(t, p, "the lsof guard", func(c rwfTCmd) bool { return c.cond && "! "+strings.Join(c.words, " ") == rwfTLsofGuard })
					return rwfTReplaceLine(lines, p, at, "if true; then")
				})
			},
			want: "apt update: is not guarded by the absence of lsof",
		},
		"error: the apt prerequisite installs another package": {
			mutate: func(t *testing.T, root string) {
				rwfTEditWords(t, root, rwfTAptIndex("install"), func(t *testing.T, _ rwfTPromote, words []string) []string {
					return append(words, "strace")
				})
			},
			want: "apt install: runs other operands than the lsof prerequisite",
		},
		"error: the observer launch keeps the caller's PATH": {
			mutate: observerWords(func(t *testing.T, _ rwfTPromote, words []string) []string {
				return rwfTSetWord(t, words, 0, rwfTPrefixed("PATH="), "PATH=$PATH")
			}),
			want: "observer launch: the privileged PATH is not a fixed list of system directories",
		},
		"error: the observer launch puts a tool cache directory on the privileged PATH": {
			mutate: observerWords(func(t *testing.T, _ rwfTPromote, words []string) []string {
				return rwfTSetWord(t, words, 0, rwfTPrefixed("PATH="), "PATH=/opt/hostedtoolcache/go/bin:/usr/bin")
			}),
			want: "observer launch: the privileged PATH is not a fixed list of system directories",
		},
		"error: the observer launch passes a preload library": {
			mutate: observerWords(func(t *testing.T, _ rwfTPromote, words []string) []string {
				i := slices.IndexFunc(words, rwfTPrefixed("PATH="))
				return slices.Insert(words, i+1, "LD_PRELOAD=/tmp/preload.so")
			}),
			want: "observer launch: the privileged environment sets a name outside its scope or takes a value by indirection",
		},
		"error: the kill launch finds systemd-run on the PATH": {
			mutate: func(t *testing.T, root string) {
				rwfTEditKill(t, root, func(t *testing.T, words []string, _ int) []string {
					return rwfTSetWord(t, words, 0, func(w string) bool { return path.Base(w) == "systemd-run" }, "systemd-run")
				})
			},
			want: "kill launch: does not start the established executable of its scope",
		},
		"error: the kill launch runs only under a condition": {
			mutate: func(t *testing.T, root string) {
				rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
					at := rwfTKillIndex(t, p)
					return rwfTReplaceLine(lines, p, at, "if test -d /run/systemd/system; then "+p.script.cmds[at].source()+"; fi")
				})
			},
			want: "kill launch: does not run unconditionally at the top level of the script",
		},
		"error: the kill launch adds a systemd-run option": {
			mutate: func(t *testing.T, root string) {
				rwfTEditKill(t, root, func(t *testing.T, words []string, service int) []string {
					return slices.Insert(words, service, "--setenv=GOFLAGS=-mod=mod")
				})
			},
			want: "kill launch: systemd-run option --setenv is not one of the bounded set",
		},
		"error: the kill service keeps the caller's environment": {
			mutate: func(t *testing.T, root string) {
				rwfTEditKill(t, root, func(t *testing.T, words []string, service int) []string {
					if words[service+1] != "-i" {
						t.Fatal("the kill service does not clear its environment")
					}
					return slices.Delete(words, service+1, service+2)
				})
			},
			want: "kill launch: the service command is not started through /usr/bin/env -i",
		},
		"error: the kill service starts an unqualified test binary": {
			mutate: func(t *testing.T, root string) {
				rwfTEditKill(t, root, func(t *testing.T, words []string, service int) []string {
					_, _, command := rwfTEnv(words[service:])
					i := len(words) - len(command)
					words[i] = path.Base(words[i])
					return words
				})
			},
			want: "kill launch: the service starts an executable that is not named by an absolute path",
		},
		"error: the kill service inherits the caller's PATH": {
			mutate: func(t *testing.T, root string) {
				rwfTEditKill(t, root, func(t *testing.T, words []string, service int) []string {
					return rwfTSetWord(t, words, service, rwfTPrefixed("PATH="), "PATH=$PATH")
				})
			},
			want: "kill launch: the service PATH is not explicit and distinct from the privileged PATH",
		},
		"error: the kill service PATH names a directory nothing resolved": {
			mutate: func(t *testing.T, root string) {
				rwfTEditKill(t, root, func(t *testing.T, words []string, service int) []string {
					return rwfTSetWord(t, words, service, rwfTPrefixed("PATH="), "PATH=/home/runner/bin:/usr/bin")
				})
			},
			want: "kill launch: the service PATH is not built from system directories and the resolved tool directories",
		},
		"error: the kill service takes its home from the caller": {
			mutate: func(t *testing.T, root string) {
				rwfTEditKill(t, root, func(t *testing.T, words []string, service int) []string {
					return rwfTSetWord(t, words, service, rwfTPrefixed("HOME="), "HOME=$HOME")
				})
			},
			want: "kill launch: the service environment sets a name outside its scope or takes a value by indirection",
		},
		"error: the kill unit allows new privileges": {
			mutate: func(t *testing.T, root string) {
				rwfTEditKill(t, root, func(t *testing.T, words []string, _ int) []string {
					return rwfTSetWord(t, words, 0, func(w string) bool { return w == "--property=NoNewPrivileges=yes" }, "--property=NoNewPrivileges=no")
				})
			},
			want: "kill launch: unit property NoNewPrivileges is missing or weakened",
		},
		"error: the kill unit gains an ambient capability": {
			mutate: func(t *testing.T, root string) {
				rwfTEditKill(t, root, func(t *testing.T, words []string, service int) []string {
					return slices.Insert(words, service, "--property=AmbientCapabilities=CAP_SYS_ADMIN")
				})
			},
			want: "kill launch: unit property AmbientCapabilities is not one of the bounded set",
		},
		"error: an additional elevated command": {
			mutate: insertBeforeKill("/usr/bin/sudo /usr/bin/env -i PATH=/usr/sbin:/usr/bin /usr/sbin/sysctl -w kernel.apparmor_restrict_unprivileged_userns=0"),
			want:   "the promote step has an elevated command outside the apt prerequisite and the two suite launches",
		},
		"error: an elevated command inside a command substitution": {
			mutate: insertBeforeKill("owner=$(/usr/bin/sudo /usr/bin/env -i PATH=/usr/bin /usr/bin/stat -c %U /root)"),
			want:   "an elevated command is hidden in a command substitution",
		},
		"error: the observer launch passes sudo an option": {
			mutate: observerWords(func(t *testing.T, _ rwfTPromote, words []string) []string { return slices.Insert(words, 1, "-E") }),
			want:   "observer launch: sudo takes an option or an assignment, or env an option beyond -i",
		},
		"error: the kill launch gives env an extra option": {
			mutate: func(t *testing.T, root string) {
				rwfTEditKill(t, root, func(t *testing.T, words []string, _ int) []string { return slices.Insert(words, 3, "-0") })
			},
			want: "kill launch: sudo takes an option or an assignment, or env an option beyond -i",
		},
		"error: the go tool path is reassigned before the observer launch": {
			mutate: func(t *testing.T, root string) {
				rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
					return rwfTInsertBefore(lines, p, rwfTObserverIndex(t, p), rwfTVar(rwfTOne(p.observerArgs(), "go-bin"))+"=/opt/go/bin/go")
				})
			},
			want: "observer launch: a tool path is not resolved once, unprivileged, before the launch",
		},
		"error: the service user is reassigned before the kill launch": {
			mutate: func(t *testing.T, root string) {
				rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
					return rwfTInsertBefore(lines, p, rwfTKillIndex(t, p), rwfTVar(rwfTOne(p.observerArgs(), "service-user"))+"=root")
				})
			},
			want: "kill launch: an operand takes a variable that is not assigned once before the launch",
		},
		"error: the service PATH is assigned after the kill launch": {
			mutate: func(t *testing.T, root string) {
				rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
					_, service := p.killService()
					names, values, _ := rwfTEnv(service)
					v, _ := rwfTEnvValue(names, values, "PATH")
					at := p.assignedAt[rwfTVar(v)]
					if len(at) != 1 {
						t.Fatal("the service PATH is not assigned once")
					}
					return rwfTMoveBefore(t, lines, p, at[0], rwfTKillIndex(t, p)+1)
				})
			},
			want: "kill launch: an operand takes a variable that is not assigned once before the launch",
		},
		"error: a command elevated by doas": {
			mutate: insertBeforeKill("doas /usr/sbin/sysctl -w kernel.unprivileged_userns_clone=1"),
			want:   "the promote step has an elevated command outside the apt prerequisite and the two suite launches",
		},
		"error: an elevated shell started with -c": {
			mutate: insertBeforeKill("/usr/bin/sudo /usr/bin/env -i PATH=/usr/bin /usr/bin/bash -c true"),
			want:   "the promote script uses shell syntax outside the supported subset",
		},
		"error: another step runs an elevated command": {
			mutate: func(t *testing.T, root string) {
				rwfTEditYAML(t, root, rwfTRehearsal, func(t *testing.T, doc *yaml.Node) {
					steps := rwfTGet(rwfTRehearsalJob(t, doc), "steps")
					steps.Content = slices.Insert(steps.Content, 1, rwfTNode(t, "name: Prepare the runner\nshell: bash\nrun: sudo sysctl -w kernel.unprivileged_userns_clone=1\n"))
				})
			},
			want: "a step other than the promote step runs an elevated command",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			rwfTRun(t, rwfTElevationFindings, files, tt)
		})
	}
}

// Stages: the main and kill stages are allocated apart at absolute paths, each gets its own home, config, cache and tmp
// directories and the same inputs (the kill stage's either copied from the same source and prepared the same way, or
// copied from the prepared main input) by unconditional commands before either suite starts, nothing writes a stage
// after that, the kill service runs its own stage's test binary, and it can write only its own stage.

// rwfTSeeds are the inputs each stage receives before either suite starts.
var rwfTSeeds = []string{"home/.model-gateway-test-venue", "legacy", "claude-code-model-gateway", "migrate.test"}

// rwfTWritesTo reports whether a command writes path or below it: a redirection to it, a copy, move or link to it, or a
// directory, mode, removal, touch or package install naming it.
func rwfTWritesTo(c rwfTCmd, dest string) bool {
	below := func(w string) bool { return w == dest || strings.HasPrefix(w, dest+"/") }
	if slices.ContainsFunc(c.redirs, func(r [2]string) bool {
		return strings.Contains(r[0], ">") && !strings.Contains(r[0], "&") && below(r[1])
	}) {
		return true
	}
	argv := c.inner()
	if len(argv) < 2 {
		return false
	}
	switch path.Base(argv[0]) {
	case "cp", "mv", "ln":
		return below(argv[len(argv)-1])
	case "install", "chmod", "mkdir", "touch", "rm", "npm":
		return slices.ContainsFunc(argv[1:], below)
	}
	return false
}

// rwfTStageCommands are the commands whose effect on a stage the rows know: the writers rwfTWritesTo reads and readers.
var rwfTStageCommands = []string{"cp", "mv", "ln", "install", "chmod", "mkdir", "touch", "rm", "npm", "test", "[", "jq", "cat", "cmp", "sha256sum", "stat", "ls"}

// rwfTPrepares returns, for every command after position from and before first that writes dest, its words that name
// no stage, so that two stages' preparations of an input compare.
func rwfTPrepares(p rwfTPromote, dest string, from, first int, stages []string) []string {
	var out []string
	for _, c := range p.script.cmds[from+1 : first] {
		if !rwfTWritesTo(c, dest) {
			continue
		}
		var sig []string
		for _, w := range c.words {
			if !slices.ContainsFunc(stages, func(s string) bool { return slices.Contains(rwfTRefs(w), s) }) {
				sig = append(sig, w)
			}
		}
		out = append(out, strings.Join(sig, " "))
	}
	return out
}

func rwfTStageFindings(root string) []string {
	_, p, err := rwfTInspectRehearsalWorkflow(root)
	if err != nil {
		return []string{err.Error()}
	}
	if len(p.observer) != 1 || len(p.kill) != 1 {
		return append(p.refused, "the promote step does not have exactly one observer launch and one kill launch")
	}
	findings := slices.Clone(p.refused)
	observer := p.observerArgs()
	options, service := p.killService()
	names, values, command := rwfTEnv(service)
	main, kill := rwfTVar(rwfTOne(observer, "stage")), p.killStage()
	first := p.firstSuite()
	// Each stage is its own mktemp -d allocation at an absolute path, made once, before anything refers to it.
	rooted := func(name, other string) bool {
		v := p.assigned[name]
		return len(v) == 1 && rwfTSubstCmd(v[0]) != nil && rwfTAbsoluteDir(v[0]) && !slices.Contains(rwfTRefs(v[0]), other)
	}
	if main == "" || kill == "" || main == kill || !rooted(main, kill) || !rooted(kill, main) {
		return append(findings, "the kill stage is not rooted apart from the main stage")
	}
	stages := []string{main, kill}
	for _, stage := range []struct{ what, name string }{{"main", main}, {"kill", kill}} {
		if _, ok := p.valueAt("$"+stage.name, p.firstRef(stage.name)); !ok {
			findings = append(findings, "the "+stage.what+" stage is referenced before it is allocated")
		}
		unknown := false
		rwfTEach(p.script, func(c rwfTCmd, _ bool) {
			argv := c.inner()
			names := slices.ContainsFunc(c.words, func(w string) bool { return slices.Contains(rwfTRefs(w), stage.name) })
			unknown = unknown || (names && len(argv) > 0 && !c.elevated() && rwfTSubcommand(argv) != "runner" && !slices.Contains(rwfTStageCommands, path.Base(argv[0])))
		})
		if unknown {
			findings = append(findings, "the "+stage.what+" stage is changed by a command whose effect the rows do not know")
		}
	}
	for _, dir := range []struct{ what, flag string }{{"observation directory", "obs"}, {"upload directory", "upload"}, {"candidate directory", "evidence"}} {
		if v, ok := p.valueAt(rwfTOne(observer, dir.flag), p.observer[0]); !ok || !rwfTAbsoluteDir(v) {
			findings = append(findings, "the "+dir.what+" is not an absolute directory the job allocated")
		}
	}
	seedOf := func(stage, seed string) (int, string) {
		at, src := -1, ""
		for i, c := range p.script.cmds[:first] {
			if s, ok := rwfTCp(c, "$"+stage+"/"+seed); ok && c.topLevel() {
				at, src = i, s
			}
		}
		return at, src
	}
	for _, stage := range []struct{ what, name string }{{"main", main}, {"kill", kill}} {
		for _, dir := range []string{"home", "config", "cache", "tmp"} {
			if !slices.ContainsFunc(p.script.cmds[:first], func(c rwfTCmd) bool {
				argv := c.argv()
				return c.topLevel() && len(argv) > 1 && argv[0] == "install" && slices.Contains(argv, "$"+stage.name+"/"+dir)
			}) {
				findings = append(findings, "the "+stage.what+" stage lacks its own "+dir+" directory before either suite starts")
			}
		}
		for _, seed := range rwfTSeeds {
			if at, _ := seedOf(stage.name, seed); at < 0 {
				findings = append(findings, "the "+stage.what+" stage is not seeded with "+seed+" before either suite starts")
			}
		}
		for i := first + 1; i < len(p.script.cmds); i++ {
			if i != p.kill[0] && i != p.observer[0] && rwfTWritesTo(p.script.cmds[i], "$"+stage.name) {
				findings = append(findings, "the "+stage.what+" stage is written after a suite starts")
				break
			}
		}
	}
	for _, seed := range rwfTSeeds {
		mainAt, mainSrc := seedOf(main, seed)
		killAt, killSrc := seedOf(kill, seed)
		if mainAt < 0 || killAt < 0 {
			continue
		}
		mainPath := "$" + main + "/" + seed
		mainPrep := rwfTPrepares(p, mainPath, mainAt, first, stages)
		same := false
		switch killSrc {
		case mainPath:
			// A copy of the prepared main input: it must follow every write of that input, and nothing writes the copy.
			last := mainAt
			for i := mainAt + 1; i < first; i++ {
				if rwfTWritesTo(p.script.cmds[i], mainPath) {
					last = i
				}
			}
			same = killAt > last && len(rwfTPrepares(p, "$"+kill+"/"+seed, killAt, first, stages)) == 0
		case mainSrc:
			same = slices.Equal(mainPrep, rwfTPrepares(p, "$"+kill+"/"+seed, killAt, first, stages))
		}
		if !same {
			findings = append(findings, "the kill stage is not seeded with the same "+seed+" as the main stage")
		}
	}
	if len(command) == 0 || command[0] != "$"+kill+"/migrate.test" {
		findings = append(findings, "the kill service does not run the kill stage's test binary")
	}
	properties := rwfTFlag(options, "property")
	if !slices.Contains(properties, "ReadWritePaths=$"+kill) || len(slices.DeleteFunc(slices.Clone(properties), func(p string) bool { return !strings.HasPrefix(p, "ReadWritePaths=") })) != 1 {
		findings = append(findings, "the kill service can write outside its own stage")
	}
	var hidden []string
	for _, prop := range properties {
		if v, ok := strings.CutPrefix(prop, "InaccessiblePaths="); ok {
			hidden = append(hidden, strings.Fields(v)...)
		}
	}
	for _, dir := range []struct{ what, flag string }{{"the observation directory", "obs"}, {"the upload directory", "upload"}, {"the candidate directory", "evidence"}, {"the main stage", "stage"}} {
		if v := rwfTOne(observer, dir.flag); v == "" || !slices.Contains(hidden, v) {
			findings = append(findings, "the kill service can reach "+dir.what)
		}
	}
	for _, dir := range []struct{ name, sub string }{{"HOME", "home"}, {"XDG_CONFIG_HOME", "config"}, {"XDG_CACHE_HOME", "cache"}, {"TMPDIR", "tmp"}} {
		if v, ok := rwfTEnvValue(names, values, dir.name); !ok || v != "$"+kill+"/"+dir.sub {
			findings = append(findings, "the kill service's "+dir.name+" is not its own stage's "+dir.sub+" directory")
		}
	}
	return findings
}

// rwfTKillSeedIndex returns the position of the copy that seeds the kill stage with seed.
func rwfTKillSeedIndex(seed string) func(t *testing.T, p rwfTPromote) int {
	return func(t *testing.T, p rwfTPromote) int {
		return rwfTFind(t, p, "the kill stage's "+seed+" copy", func(c rwfTCmd) bool {
			_, ok := rwfTCp(c, "$"+p.killStage()+"/"+seed)
			return ok
		})
	}
}

func TestRehearsalWorkflowStages(t *testing.T) {
	files := []string{rwfTRehearsal}
	tests := map[string]rwfTCase{
		// Catches a body that seeds the kill stage late, conditionally or from other inputs, reuses the main stage's
		// home, runs another stage's binary, or lets the kill service write the candidate directory.
		"success: both stages are rooted apart and seeded before either suite": {},
		"error: the kill stage is seeded after the main suite": {
			mutate: func(t *testing.T, root string) {
				rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
					return rwfTMoveBefore(t, lines, p, rwfTKillSeedIndex("migrate.test")(t, p), rwfTKillIndex(t, p))
				})
			},
			want: "the kill stage is not seeded with migrate.test before either suite starts",
		},
		"error: the kill stage is seeded only under a condition": {
			mutate: func(t *testing.T, root string) {
				rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
					at := rwfTKillSeedIndex("home/.model-gateway-test-venue")(t, p)
					return rwfTReplaceLine(lines, p, at, "if test -n \"$CI\"; then "+p.script.cmds[at].source()+"; fi")
				})
			},
			want: "the kill stage is not seeded with home/.model-gateway-test-venue before either suite starts",
		},
		"error: the kill stage copies the legacy tree before it is prepared": {
			mutate: func(t *testing.T, root string) {
				rwfTEditWords(t, root, rwfTKillSeedIndex("legacy"), func(t *testing.T, p rwfTPromote, words []string) []string {
					src, _ := rwfTCp(p.script.cmds[rwfTFind(t, p, "the main legacy copy", func(c rwfTCmd) bool {
						_, ok := rwfTCp(c, rwfTOne(p.observerArgs(), "stage")+"/legacy")
						return ok
					})], rwfTOne(p.observerArgs(), "stage")+"/legacy")
					words[len(words)-2] = src
					return words
				})
			},
			want: "the kill stage is not seeded with the same legacy as the main stage",
		},
		"error: the kill stage takes its venue file from another source": {
			mutate: func(t *testing.T, root string) {
				rwfTEditWords(t, root, rwfTKillSeedIndex("home/.model-gateway-test-venue"), func(t *testing.T, _ rwfTPromote, words []string) []string {
					words[len(words)-2] = "$GITHUB_WORKSPACE/hack/venue-fixture"
					return words
				})
			},
			want: "the kill stage is not seeded with the same home/.model-gateway-test-venue as the main stage",
		},
		"error: the kill service runs the main stage's test binary": {
			mutate: func(t *testing.T, root string) {
				rwfTEditWords(t, root, rwfTKillIndex, func(t *testing.T, p rwfTPromote, words []string) []string {
					_, _, command := rwfTEnv(words[rwfTServiceStart(p):])
					words[len(words)-len(command)] = rwfTOne(p.observerArgs(), "stage") + "/migrate.test"
					return words
				})
			},
			want: "the kill service does not run the kill stage's test binary",
		},
		"error: the kill service reuses the main stage's home": {
			mutate: func(t *testing.T, root string) {
				rwfTEditWords(t, root, rwfTKillIndex, func(t *testing.T, p rwfTPromote, words []string) []string {
					return rwfTSetWord(t, words, rwfTServiceStart(p), rwfTPrefixed("HOME="), "HOME="+rwfTOne(p.observerArgs(), "stage")+"/home")
				})
			},
			want: "the kill service's HOME is not its own stage's home directory",
		},
		"error: the kill service can write the candidate directory": {
			mutate: func(t *testing.T, root string) {
				rwfTEditWords(t, root, rwfTKillIndex, func(t *testing.T, p rwfTPromote, words []string) []string {
					return slices.Insert(words, rwfTServiceStart(p), "--property=ReadWritePaths="+rwfTOne(p.observerArgs(), "evidence"))
				})
			},
			want: "the kill service can write outside its own stage",
		},
		"error: the kill stage is allocated below the main stage": {
			mutate: func(t *testing.T, root string) {
				rwfTEditWords(t, root, func(t *testing.T, p rwfTPromote) int { return p.assignedAt[p.killStage()][0] }, func(t *testing.T, p rwfTPromote, _ []string) []string {
					return []string{p.killStage() + "=" + rwfTOne(p.observerArgs(), "stage") + "/kill"}
				})
			},
			want: "the kill stage is not rooted apart from the main stage",
		},
		"error: the kill stage is referenced before it is allocated": {
			mutate: func(t *testing.T, root string) {
				rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
					return rwfTMoveBefore(t, lines, p, p.assignedAt[p.killStage()][0], p.firstRef(p.killStage())+1)
				})
			},
			want: "the kill stage is referenced before it is allocated",
		},
		"error: a staged kill input is overwritten by a redirection": {
			mutate: func(t *testing.T, root string) {
				rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
					return rwfTInsertBefore(lines, p, rwfTObserverIndex(t, p), "printf 'x\\n' >\"$"+p.killStage()+"/claude-code-model-gateway\"")
				})
			},
			want: "the kill stage is not seeded with the same claude-code-model-gateway as the main stage",
		},
		"error: the kill stage is changed by a command whose effect is unknown": {
			mutate: func(t *testing.T, root string) {
				rwfTEditPromote(t, root, func(t *testing.T, lines []string, p rwfTPromote) []string {
					return rwfTInsertBefore(lines, p, rwfTObserverIndex(t, p), "sed -i s/x/y/ \"$"+p.killStage()+"/legacy/package.json\"")
				})
			},
			want: "the kill stage is changed by a command whose effect the rows do not know",
		},
		"error: the observation directory is relative": {
			mutate: func(t *testing.T, root string) {
				rwfTEditWords(t, root, func(t *testing.T, p rwfTPromote) int {
					name := rwfTVar(rwfTOne(p.observerArgs(), "obs"))
					if len(p.assignedAt[name]) != 1 {
						t.Fatal("the observation directory is not assigned once")
					}
					return p.assignedAt[name][0]
				}, func(t *testing.T, p rwfTPromote, words []string) []string {
					return []string{rwfTVar(rwfTOne(p.observerArgs(), "obs")) + "=rehearsal-obs"}
				})
			},
			want: "the observation directory is not an absolute directory the job allocated",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			rwfTRun(t, rwfTStageFindings, files, tt)
		})
	}
}

// Artifacts: the job first writes the fallback status incomplete; after the promote step it uploads the literal
// fallback status on every outcome but an intact promotion, which instead uploads exactly the seven bundle files, in
// any order. Each upload is configured to error if no files are found; that does not make a missing individual file
// fail the upload. The upload configuration is checked here; that the files exist by name at
// selection is the selection's own row.

// rwfTUploads returns the fallback and verified upload steps, told apart by whether the path names the verified
// directory.
func rwfTUploads(job *yaml.Node) (fallback, verified *yaml.Node, findings []string) {
	var uploads []*yaml.Node
	for _, step := range rwfTSteps(job) {
		if strings.HasPrefix(rwfTStr(step, "uses"), "actions/upload-artifact@") {
			uploads = append(uploads, step)
		}
	}
	for _, step := range uploads {
		if strings.Contains(rwfTStr(step, "with", "path"), "/migration-rehearsal/verified/") {
			verified = step
		} else {
			fallback = step
		}
	}
	if len(uploads) != 2 || fallback == nil || verified == nil {
		findings = append(findings, "migration-rehearsal.yaml: the job does not have exactly one fallback upload and one verified upload")
	}
	return fallback, verified, findings
}

func rwfTArtifactFindings(root string) []string {
	wf, _, err := rwfTInspectRehearsalWorkflow(root)
	if err != nil {
		return []string{err.Error()}
	}
	var findings []string
	steps := rwfTSteps(wf.job)
	marker := false
	if len(steps) > 0 && rwfTGet(steps[0], "if") == nil {
		// A bounded inspection: it credits only the exact marker command and approves nothing else of the step.
		if s, err := rwfTParseScript(rwfTStr(steps[0], "run")); err == nil {
			marker = slices.ContainsFunc(s.cmds, func(c rwfTCmd) bool {
				return c.topLevel() && slices.Equal(c.words, []string{"printf", `incomplete\\n`, ">$RUNNER_TEMP/migration-rehearsal/status"})
			})
		}
	}
	if !marker {
		findings = append(findings, "migration-rehearsal.yaml: the job does not first write the fallback status incomplete")
	}
	fallback, verified, f := rwfTUploads(wf.job)
	findings = append(findings, f...)
	if fallback == nil || verified == nil {
		return findings
	}
	for _, step := range []*yaml.Node{fallback, verified} {
		if slices.Index(steps, step) < wf.index {
			findings = append(findings, "migration-rehearsal.yaml: an upload runs before the promote step")
			break
		}
	}
	if strings.TrimSpace(rwfTStr(fallback, "with", "path")) != "${{ runner.temp }}/migration-rehearsal/status" {
		findings = append(findings, "migration-rehearsal.yaml: the fallback upload does not name exactly the status file")
	}
	var paths []string
	for line := range strings.SplitSeq(rwfTStr(verified, "with", "path"), "\n") {
		if line = strings.TrimSpace(line); line != "" {
			paths = append(paths, line)
		}
	}
	slices.Sort(paths)
	if want := slices.Sorted(slices.Values(rwfTBundle)); !slices.Equal(paths, want) {
		findings = append(findings, "migration-rehearsal.yaml: the verified upload does not name exactly the seven bundle files")
	}
	for _, step := range []*yaml.Node{fallback, verified} {
		if rwfTStr(step, "with", "if-no-files-found") != "error" {
			findings = append(findings, "migration-rehearsal.yaml: an upload is not configured to error if no files are found")
			break
		}
	}
	for _, sc := range rwfTScenarios {
		if f := rwfTScenarioFinding(fallback, verified, sc); f != "" {
			findings = append(findings, f)
		}
	}
	return findings
}

// rwfTScenario is one outcome of the job at the time its upload steps are evaluated.
type rwfTScenario struct {
	name      string
	job       string
	cancelled bool
	promote   string
	// fallback and verified say which upload must run.
	fallback, verified bool
}

var rwfTScenarios = []rwfTScenario{
	{name: "the run succeeds", job: "success", promote: "success", verified: true},
	{name: "the promotion fails", job: "failure", promote: "failure", fallback: true},
	{name: "the promotion is skipped after an earlier failure", job: "failure", promote: "skipped", fallback: true},
	{name: "the run is cancelled during the promotion", job: "cancelled", cancelled: true, promote: "cancelled", fallback: true},
	{name: "the run is cancelled after a successful promotion", job: "cancelled", cancelled: true, promote: "success", fallback: true},
	{name: "a later step fails after a successful promotion", job: "failure", promote: "success", fallback: true},
	{name: "the promotion is skipped in an otherwise successful job", job: "success", promote: "skipped", fallback: true},
}

// rwfTScenarioFinding evaluates both upload conditions in a scenario and describes a wrong selection.
func rwfTScenarioFinding(fallback, verified *yaml.Node, sc rwfTScenario) string {
	vals := map[string]string{"job.status": sc.job, "steps.promote.outcome": sc.promote, "cancelled": fmt.Sprint(sc.cancelled)}
	f, ferr := rwfTEval(rwfTStr(fallback, "if"), vals)
	v, verr := rwfTEval(rwfTStr(verified, "if"), vals)
	if ferr != nil || verr != nil {
		return "migration-rehearsal.yaml: an upload condition cannot be evaluated"
	}
	if f != sc.fallback || v != sc.verified {
		return fmt.Sprintf("migration-rehearsal.yaml: when %s, the fallback upload runs %t and the verified upload runs %t", sc.name, f, v)
	}
	return ""
}

// rwfTEditUploads applies edit to the job and the two upload steps of a copy.
func rwfTEditUploads(edit func(t *testing.T, job, fallback, verified *yaml.Node)) func(t *testing.T, root string) {
	return func(t *testing.T, root string) {
		rwfTEditYAML(t, root, rwfTRehearsal, func(t *testing.T, doc *yaml.Node) {
			job := rwfTRehearsalJob(t, doc)
			fallback, verified, findings := rwfTUploads(job)
			if len(findings) != 0 {
				t.Fatal(findings)
			}
			edit(t, job, fallback, verified)
		})
	}
}

func TestRehearsalWorkflowArtifacts(t *testing.T) {
	files := []string{rwfTRehearsal}
	tests := map[string]rwfTCase{
		// Catches a body that drops the fallback marker, uploads before the promotion, uploads a wildcard or a private
		// directory, or does not configure an upload to error if no files are found.
		"success: the fallback marker and the two uploads have the failure-first shape": {},
		"error: the fallback marker says verified": {
			mutate: func(t *testing.T, root string) {
				rwfTEditYAML(t, root, rwfTRehearsal, func(t *testing.T, doc *yaml.Node) {
					run := rwfTGet(rwfTSteps(rwfTRehearsalJob(t, doc))[0], "run")
					if run == nil {
						t.Fatal("the first step runs no script")
					}
					run.Value = rwfTReplaceOnce(t, run.Value, `'incomplete\n'`, `'verified\n'`)
				})
			},
			want: "migration-rehearsal.yaml: the job does not first write the fallback status incomplete",
		},
		"error: the verified upload runs before the promote step": {
			mutate: rwfTEditUploads(func(t *testing.T, job, _, verified *yaml.Node) {
				rwfTMoveStep(t, job, func(s *yaml.Node) bool { return s == verified }, rwfTIsPromote)
			}),
			want: "migration-rehearsal.yaml: an upload runs before the promote step",
		},
		"error: the verified upload takes a wildcard": {
			mutate: rwfTEditUploads(func(t *testing.T, _, _, verified *yaml.Node) {
				rwfTSetKey(t, rwfTGet(verified, "with"), "path", rwfTPlain("${{ runner.temp }}/migration-rehearsal/verified/*"))
			}),
			want: "migration-rehearsal.yaml: the verified upload does not name exactly the seven bundle files",
		},
		"error: the fallback upload takes the whole private directory": {
			mutate: rwfTEditUploads(func(t *testing.T, _, fallback, _ *yaml.Node) {
				rwfTSetKey(t, rwfTGet(fallback, "with"), "path", rwfTPlain("${{ runner.temp }}/migration-rehearsal/*"))
			}),
			want: "migration-rehearsal.yaml: the fallback upload does not name exactly the status file",
		},
		// Catches an inspection that requires the bundle files in one order.
		"success: the bundle files listed in another order are accepted": {
			mutate: rwfTEditUploads(func(t *testing.T, _, _, verified *yaml.Node) {
				lines := slices.Clone(rwfTBundle)
				slices.Reverse(lines)
				rwfTSetKey(t, rwfTGet(verified, "with"), "path", &yaml.Node{Kind: yaml.ScalarNode, Value: strings.Join(lines, "\n") + "\n", Style: yaml.LiteralStyle})
			}),
		},
		"error: the verified upload is not configured to error if no files are found": {
			mutate: rwfTEditUploads(func(t *testing.T, _, _, verified *yaml.Node) {
				rwfTSetKey(t, rwfTGet(verified, "with"), "if-no-files-found", rwfTPlain("warn"))
			}),
			want: "migration-rehearsal.yaml: an upload is not configured to error if no files are found",
		},
		"error: the verified upload runs on a successful promotion alone": {
			mutate: rwfTEditUploads(func(t *testing.T, _, _, verified *yaml.Node) {
				rwfTSetKey(t, verified, "if", rwfTPlain("${{ always() && steps.promote.outcome == 'success' }}"))
			}),
			want: "migration-rehearsal.yaml: when the run is cancelled after a successful promotion, the fallback upload runs true and the verified upload runs true",
		},
		"error: the verified upload runs on a successful job alone": {
			mutate: rwfTEditUploads(func(t *testing.T, _, _, verified *yaml.Node) {
				rwfTSetKey(t, verified, "if", rwfTPlain("${{ always() && job.status == 'success' && !cancelled() }}"))
			}),
			want: "migration-rehearsal.yaml: when the promotion is skipped in an otherwise successful job, the fallback upload runs true and the verified upload runs true",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			rwfTRun(t, rwfTArtifactFindings, files, tt)
		})
	}
}

func TestRehearsalWorkflowArtifactConditions(t *testing.T) {
	tests := map[string]rwfTScenario{}
	for _, sc := range rwfTScenarios {
		prefix := "success: "
		if !sc.verified {
			prefix = "error: "
		}
		tests[prefix+sc.name] = sc
	}
	for name, sc := range tests {
		t.Run(name, func(t *testing.T) {
			wf, _, err := rwfTInspectRehearsalWorkflow(rwfTRepo)
			if err != nil {
				t.Fatal(err)
			}
			fallback, verified, findings := rwfTUploads(wf.job)
			if len(findings) != 0 {
				t.Fatalf("findings: %q", findings)
			}
			if f := rwfTScenarioFinding(fallback, verified, sc); f != "" {
				t.Error(f)
			}
		})
	}
}

// Workflow condition evaluation, for the subset of the expression language the conditions use: status functions,
// named values, single-quoted strings, true and false, ==, !=, !, && , || and parentheses. Anything else is an error.

type rwfTVal struct {
	s      string
	b      bool
	isBool bool
}

func (v rwfTVal) truthy() bool {
	if v.isBool {
		return v.b
	}
	return v.s != ""
}

type rwfTParser struct {
	src  string
	pos  int
	vals map[string]string
}

var rwfTStatusFunc = regexp.MustCompile(`\b(always|success|failure|cancelled)\(\)`)

// rwfTEval evaluates a step condition with the job status, the cancellation flag and named values. A condition with no
// status function is implicitly joined with success(), as the runner does.
func rwfTEval(cond string, vals map[string]string) (bool, error) {
	s := strings.TrimSpace(cond)
	if inner, ok := strings.CutPrefix(s, "${{"); ok {
		inner, ok = strings.CutSuffix(inner, "}}")
		if !ok {
			return false, errors.New("unterminated expression")
		}
		s = strings.TrimSpace(inner)
	}
	if s == "" {
		s = "success()"
	}
	p := &rwfTParser{src: s, vals: vals}
	v, err := p.or()
	if err != nil {
		return false, err
	}
	p.space()
	if p.pos != len(p.src) {
		return false, fmt.Errorf("trailing text at %d", p.pos)
	}
	result := v.truthy()
	if !rwfTStatusFunc.MatchString(s) {
		result = result && vals["job.status"] == "success" && vals["cancelled"] != "true"
	}
	return result, nil
}

func (p *rwfTParser) space() {
	for p.pos < len(p.src) && (p.src[p.pos] == ' ' || p.src[p.pos] == '\t' || p.src[p.pos] == '\n') {
		p.pos++
	}
}

func (p *rwfTParser) eat(tok string) bool {
	p.space()
	if strings.HasPrefix(p.src[p.pos:], tok) {
		p.pos += len(tok)
		return true
	}
	return false
}

func (p *rwfTParser) or() (rwfTVal, error) {
	v, err := p.and()
	for err == nil && p.eat("||") {
		var r rwfTVal
		r, err = p.and()
		v = rwfTVal{b: v.truthy() || r.truthy(), isBool: true}
	}
	return v, err
}

func (p *rwfTParser) and() (rwfTVal, error) {
	v, err := p.unary()
	for err == nil && p.eat("&&") {
		var r rwfTVal
		r, err = p.unary()
		v = rwfTVal{b: v.truthy() && r.truthy(), isBool: true}
	}
	return v, err
}

func (p *rwfTParser) unary() (rwfTVal, error) {
	p.space()
	if strings.HasPrefix(p.src[p.pos:], "!") && !strings.HasPrefix(p.src[p.pos:], "!=") {
		p.pos++
		v, err := p.unary()
		return rwfTVal{b: !v.truthy(), isBool: true}, err
	}
	l, err := p.primary()
	if err != nil {
		return l, err
	}
	for _, op := range []string{"==", "!="} {
		if p.eat(op) {
			r, err := p.primary()
			if err != nil {
				return r, err
			}
			eq := l.isBool == r.isBool && ((l.isBool && l.b == r.b) || (!l.isBool && strings.EqualFold(l.s, r.s)))
			return rwfTVal{b: eq == (op == "=="), isBool: true}, nil
		}
	}
	return l, nil
}

func (p *rwfTParser) primary() (rwfTVal, error) {
	p.space()
	if p.eat("(") {
		v, err := p.or()
		if err != nil {
			return v, err
		}
		if !p.eat(")") {
			return v, errors.New("missing closing parenthesis")
		}
		return v, nil
	}
	if p.pos < len(p.src) && p.src[p.pos] == '\'' {
		var b strings.Builder
		for p.pos++; p.pos < len(p.src); p.pos++ {
			if p.src[p.pos] == '\'' {
				if p.pos+1 < len(p.src) && p.src[p.pos+1] == '\'' {
					b.WriteByte('\'')
					p.pos++
					continue
				}
				p.pos++
				return rwfTVal{s: b.String()}, nil
			}
			b.WriteByte(p.src[p.pos])
		}
		return rwfTVal{}, errors.New("unterminated string")
	}
	start := p.pos
	for p.pos < len(p.src) && (p.src[p.pos] == '.' || p.src[p.pos] == '_' || p.src[p.pos] == '-' ||
		(p.src[p.pos] >= 'a' && p.src[p.pos] <= 'z') || (p.src[p.pos] >= 'A' && p.src[p.pos] <= 'Z') || (p.src[p.pos] >= '0' && p.src[p.pos] <= '9')) {
		p.pos++
	}
	name := p.src[start:p.pos]
	if name == "" {
		return rwfTVal{}, fmt.Errorf("unexpected text at %d", start)
	}
	if strings.HasPrefix(p.src[p.pos:], "()") {
		p.pos += 2
		switch name {
		case "always":
			return rwfTVal{b: true, isBool: true}, nil
		case "success":
			return rwfTVal{b: p.vals["job.status"] == "success" && p.vals["cancelled"] != "true", isBool: true}, nil
		case "failure":
			return rwfTVal{b: p.vals["job.status"] == "failure", isBool: true}, nil
		case "cancelled":
			return rwfTVal{b: p.vals["cancelled"] == "true", isBool: true}, nil
		}
		return rwfTVal{}, fmt.Errorf("unknown function %s", name)
	}
	switch name {
	case "true", "false":
		return rwfTVal{b: name == "true", isBool: true}, nil
	}
	v, ok := p.vals[name]
	if !ok {
		return rwfTVal{}, fmt.Errorf("unknown value %s", name)
	}
	return rwfTVal{s: v}, nil
}

// Honest summary: the port plan has one statement of what the status verified means and each of the limits the
// design names: which trees it covers and that it is an internally consistent report, that the service could still
// alter the evidence, that the inputs were not independently protected, that the effects were not measured
// independently, and that it is not rehearsal acceptance. Each limit is bound to the clause it must sit in: the trees
// to what verified means, the three negative limits to what it does not mean, so that an affirmative claim that keeps
// a phrase does not pass. The workflow has no summary target, so the plan is the only place checked, and no other
// prose is read.

// rwfTHonestLimits are the limits the statement must name, each with its phrase and whether the phrase must sit in a
// clause of what verified does not mean.
var rwfTHonestLimits = []struct {
	what, phrase string
	negative     bool
}{
	{"which trees it covers", "main and kill-recovery test trees", false},
	{"that the service could still alter the evidence", "alter the evidence", true},
	{"that the inputs were not independently protected", "independently protected inputs", true},
	{"that the effects were not measured independently", "measured independently", true},
	{"that it is not rehearsal acceptance", "not rehearsal acceptance", false},
}

// rwfTNegated reports whether the phrase at position at of a sentence sits in a clause of what verified does not
// mean: the last "means" or "not mean" before it is "not mean".
func rwfTNegated(sentence string, at int) bool {
	return strings.LastIndex(sentence[:at], "not mean") > strings.LastIndex(sentence[:at], "means")
}

// rwfTHonestAnchor marks the paragraph that states what verified means.
const rwfTHonestAnchor = "internally consistent report"

// rwfTParagraphs splits Markdown text into blank-line separated blocks with whitespace runs collapsed, returning each
// block's text and its first and end line.
func rwfTParagraphs(text string) (blocks []string, spans [][2]int) {
	lines := strings.Split(text, "\n")
	start := -1
	flush := func(end int) {
		if start >= 0 {
			blocks = append(blocks, strings.Join(strings.Fields(strings.Join(lines[start:end], " ")), " "))
			spans = append(spans, [2]int{start, end})
			start = -1
		}
	}
	for i, line := range lines {
		if strings.TrimSpace(line) == "" {
			flush(i)
		} else if start < 0 {
			start = i
		}
	}
	flush(len(lines))
	return blocks, spans
}

func rwfTHonestFindings(root string) []string {
	data, err := rwfTRead(root, rwfTPortPlan)
	if err != nil {
		return []string{"model-gateway-go-port.md: cannot be read"}
	}
	blocks, _ := rwfTParagraphs(string(data))
	i := slices.IndexFunc(blocks, func(b string) bool { return strings.Contains(b, rwfTHonestAnchor) })
	if i < 0 {
		return []string{"model-gateway-go-port.md: no paragraph states that verified means an internally consistent report"}
	}
	var findings []string
	for _, limit := range rwfTHonestLimits {
		found, wrong := false, false
		for sentence := range strings.SplitSeq(blocks[i], ". ") {
			for at := 0; ; at++ {
				j := strings.Index(sentence[at:], limit.phrase)
				if j < 0 {
					break
				}
				at += j
				found = true
				wrong = wrong || rwfTNegated(sentence, at) != limit.negative
			}
			// Rehearsal acceptance may be named only as what the report is not.
			wrong = wrong || (limit.phrase == "not rehearsal acceptance" && strings.Count(sentence, "rehearsal acceptance") > strings.Count(sentence, limit.phrase))
		}
		if !found || wrong {
			findings = append(findings, "model-gateway-go-port.md: the statement of what verified means does not say "+limit.what)
		}
	}
	return findings
}

// rwfTEditStatement rewrites the paragraph of a copy's port plan that states what verified means, as one line.
func rwfTEditStatement(edit func(t *testing.T, statement string) string) func(t *testing.T, root string) {
	return func(t *testing.T, root string) {
		rwfTEditText(t, root, rwfTPortPlan, func(t *testing.T, text string) string {
			blocks, spans := rwfTParagraphs(text)
			i := slices.IndexFunc(blocks, func(b string) bool { return strings.Contains(b, rwfTHonestAnchor) })
			if i < 0 {
				t.Fatal("no statement to edit")
			}
			lines := strings.Split(text, "\n")
			out := slices.Concat(lines[:spans[i][0]], []string{edit(t, blocks[i])}, lines[spans[i][1]:])
			return strings.Join(out, "\n")
		})
	}
}

func TestRehearsalWorkflowHonestSummary(t *testing.T) {
	files := []string{rwfTPortPlan}
	drop := func(phrase string) func(t *testing.T, root string) {
		return rwfTEditStatement(func(t *testing.T, s string) string { return rwfTReplaceOnce(t, s, phrase, "") })
	}
	affirm := func(claim string) func(t *testing.T, root string) {
		return rwfTEditStatement(func(t *testing.T, s string) string { return s + " " + claim })
	}
	tests := map[string]rwfTCase{
		// Catches a body that leaves the plan without the limits of what the verified status means.
		"success: the port plan states what verified means and does not mean": {},
		"error: the statement is removed": {
			mutate: rwfTEditStatement(func(*testing.T, string) string { return "" }),
			want:   "model-gateway-go-port.md: no paragraph states that verified means an internally consistent report",
		},
		"error: the statement claims custody of the evidence": {
			mutate: drop("alter the evidence"),
			want:   "model-gateway-go-port.md: the statement of what verified means does not say that the service could still alter the evidence",
		},
		"error: the statement claims protected inputs": {
			mutate: drop("independently protected inputs"),
			want:   "model-gateway-go-port.md: the statement of what verified means does not say that the inputs were not independently protected",
		},
		"error: the statement claims measured effects": {
			mutate: drop("measured independently"),
			want:   "model-gateway-go-port.md: the statement of what verified means does not say that the effects were not measured independently",
		},
		"error: the statement claims rehearsal acceptance": {
			mutate: drop("not rehearsal acceptance"),
			want:   "model-gateway-go-port.md: the statement of what verified means does not say that it is not rehearsal acceptance",
		},
		"error: the statement drops the trees it covers": {
			mutate: drop("main and kill-recovery test trees"),
			want:   "model-gateway-go-port.md: the statement of what verified means does not say which trees it covers",
		},
		"error: the statement affirms that the service could not alter the evidence": {
			mutate: affirm("It means that the service could not alter the evidence."),
			want:   "model-gateway-go-port.md: the statement of what verified means does not say that the service could still alter the evidence",
		},
		"error: the statement affirms independently protected inputs": {
			mutate: affirm("It means that the run used independently protected inputs."),
			want:   "model-gateway-go-port.md: the statement of what verified means does not say that the inputs were not independently protected",
		},
		"error: the statement affirms effects measured independently": {
			mutate: affirm("It means that every effect was measured independently."),
			want:   "model-gateway-go-port.md: the statement of what verified means does not say that the effects were not measured independently",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			rwfTRun(t, rwfTHonestFindings, files, tt)
		})
	}
}

// Containment lint: the checks matrix gains a lint leg with the process and containment tags that runs, after an
// unconditional pinned tool install that stops the job on failure and with the installed linter, on every matrix leg
// whose actual runner (its runs-on) is Linux and on no other; the untagged, process, process and rehearsal and
// lint-venue legs stay as they are; no plain, process or race test path selects the containment tag, judged by the
// parsed go commands and GOFLAGS of the checks steps and their environments, the suites the test evidence wrapper maps,
// and the tag operands and GOFLAGS of the Makefile recipes they reach. The wrapper and the Makefile are read by their
// case lines and recipe text, not parsed; a wrapper target line that reading misses is a finding.

// rwfTLintLegs are the with inputs of the lint legs keyed by their args; "" is the untagged leg.
var rwfTLintLegs = map[string]map[string]string{
	"":                                 {"install-mode": "none"},
	"--build-tags process":             {"install-mode": "none", "args": "--build-tags process", "skip-cache": "true", "verify": "false"},
	"--build-tags process,rehearsal":   {"install-mode": "none", "args": "--build-tags process,rehearsal", "skip-cache": "true", "verify": "false"},
	"--build-tags process,containment": {"install-mode": "none", "args": "--build-tags process,containment", "skip-cache": "true", "verify": "false"},
}

// rwfTMakeRecipes are the plain, process and race test recipes.
var rwfTMakeRecipes = []string{"test", "test-json", "test-race", "test-race-json", "test-process", "test-process-json", "test-process-race", "test-process-race-json"}

// rwfTTagsRe finds the tag operand of a go command, written -tags LIST or -tags=LIST.
var rwfTTagsRe = regexp.MustCompile(`(?:^|[\s'"=])--?tags[ =]['"]?([A-Za-z0-9_,]+)`)

// rwfTTestTerms are the terms of a checks step that can run or tag tests; a step the parser refuses must name none.
var rwfTTestTerms = regexp.MustCompile(`go test|go-test-evidence|-tags|GOFLAGS|make test`)

// rwfTUncommented drops the shell and make comment lines of a recipe or script.
func rwfTUncommented(text string) string {
	var out []string
	for line := range strings.SplitSeq(text, "\n") {
		if !strings.HasPrefix(strings.TrimLeft(line, "\t @-"), "#") {
			out = append(out, line)
		}
	}
	return strings.Join(out, "\n")
}

// rwfTTagged returns the tag lists of every tag operand in text, comments excluded.
func rwfTTagged(text string) []string {
	var tags []string
	for _, m := range rwfTTagsRe.FindAllStringSubmatch(rwfTUncommented(text), -1) {
		tags = append(tags, m[1])
	}
	return tags
}

func rwfTHasTag(lists []string, tag string) bool {
	return slices.ContainsFunc(lists, func(l string) bool { return slices.Contains(strings.Split(l, ","), tag) })
}

func rwfTLintFindings(root string) []string {
	data, err := rwfTRead(root, rwfTChecks)
	if err != nil {
		return []string{"test.yaml: cannot be read"}
	}
	doc, err := rwfTDecode(data)
	if err != nil {
		return []string{"test.yaml: cannot be decoded"}
	}
	var findings []string
	checks := rwfTGet(doc, "jobs", "checks")
	steps := rwfTSteps(checks)
	legs := map[string][]int{}
	venue, install, guaranteed := 0, -1, false
	for i, step := range steps {
		if strings.HasPrefix(rwfTStr(step, "uses"), "golangci/golangci-lint-action@") {
			args := rwfTStr(step, "with", "args")
			legs[args] = append(legs[args], i)
		}
		if strings.TrimSpace(rwfTStr(step, "run")) == "./hack/lint-venue" && rwfTGet(step, "if") == nil {
			venue++
		}
		// A bounded inspection: it looks for the exact make tools command only.
		if s, err := rwfTParseScript(rwfTStr(step, "run")); err == nil && install < 0 {
			if j := slices.IndexFunc(s.cmds, func(c rwfTCmd) bool { return slices.Equal(c.argv(), []string{"make", "tools"}) }); j >= 0 {
				shell := rwfTStr(step, "shell")
				install = i
				guaranteed = s.cmds[j].topLevel() && rwfTGet(step, "if") == nil && rwfTGet(step, "continue-on-error") == nil && (shell == "" || shell == "bash")
			}
		}
	}
	firstLint := len(steps)
	for _, at := range legs {
		for _, i := range at {
			firstLint = min(firstLint, i)
		}
	}
	if len(legs) > 0 && (install < 0 || firstLint < install) {
		findings = append(findings, "test.yaml: a lint leg runs before the pinned tools are installed")
	} else if len(legs) > 0 && !guaranteed {
		findings = append(findings, "test.yaml: the pinned tools are not installed unconditionally and successfully before the lint legs")
	}
	for _, args := range []string{"", "--build-tags process", "--build-tags process,rehearsal"} {
		label := strings.TrimPrefix(args, "--build-tags ")
		if label == "" {
			label = "untagged"
		}
		if at := legs[args]; len(at) != 1 || !maps.Equal(rwfTScalars(rwfTGet(steps[at[0]], "with")), rwfTLintLegs[args]) || rwfTGet(steps[at[0]], "if") != nil {
			findings = append(findings, "test.yaml: the "+label+" lint leg is not present exactly once and unchanged")
		}
	}
	const containment = "--build-tags process,containment"
	runners, resolved := rwfTMatrixValues(checks, "runner")
	if !resolved {
		findings = append(findings, "test.yaml: the checks matrix runners cannot be resolved")
	}
	if at := legs[containment]; len(at) != 1 || !maps.Equal(rwfTScalars(rwfTGet(steps[at[0]], "with")), rwfTLintLegs[containment]) {
		findings = append(findings, "test.yaml: the process,containment lint leg is not present exactly once with the installed linter")
	} else if resolved {
		// Each matrix value runs on the runner runs-on names for it, which decides runner.os.
		cond, on, linux, ok := rwfTStr(steps[at[0]], "if"), rwfTStr(checks, "runs-on"), 0, true
		for _, value := range runners {
			label := on
			if m := rwfTMatrixRef.FindStringSubmatch(on); m != nil && m[1] == "runner" {
				label = value
			} else if strings.Contains(on, "${{") {
				ok = false
			}
			system := rwfTRunnerOS(label)
			run, err := rwfTEval(cond, map[string]string{"job.status": "success", "cancelled": "false", "matrix.runner": value, "runner.os": system})
			if err != nil || run != (system == "Linux") {
				ok = false
			}
			if system == "Linux" {
				linux++
			}
		}
		if !ok || linux == 0 {
			findings = append(findings, "test.yaml: the process,containment lint leg does not run on Linux only")
		}
	}
	if venue != 1 {
		findings = append(findings, "test.yaml: the lint-venue leg is not present exactly once and unconditional")
	}
	suites := rwfTSuiteTargets(root)
	for _, step := range steps {
		run := rwfTStr(step, "run")
		s, err := rwfTParseScript(run)
		if err != nil {
			if rwfTTestTerms.MatchString(run) {
				findings = append(findings, "test.yaml: a checks step that may select test tags cannot be parsed")
			}
			continue
		}
		// A bounded inspection: it reads the tags of go commands and suites only and approves no other command.
		// The tags a step's go commands see: their operands and every GOFLAGS of the workflow, the job, the step and the
		// command line.
		tagged := []string{rwfTStr(doc, "env", "GOFLAGS"), rwfTStr(checks, "env", "GOFLAGS"), rwfTStr(step, "env", "GOFLAGS")}
		rwfTEach(s, func(c rwfTCmd, _ bool) {
			argv := c.argv()
			for _, w := range c.words {
				if v, ok := strings.CutPrefix(w, "GOFLAGS="); ok {
					tagged = append(tagged, v)
				}
			}
			if inner := c.inner(); len(inner) > 0 && path.Base(inner[0]) == "go" {
				tagged = append(tagged, strings.Join(inner, " "))
			}
			if len(argv) > 1 && argv[0] == "./hack/go-test-evidence" {
				if target, ok := suites[argv[1]]; !ok || !slices.Contains(rwfTMakeRecipes, target) {
					findings = append(findings, "test.yaml: a test step runs a suite outside the plain and process recipes")
				}
			}
		})
		if rwfTHasTag(rwfTTagged(" "+strings.Join(tagged, " ")), "containment") {
			findings = append(findings, "test.yaml: a test step selects the containment tag")
		}
	}
	return append(findings, rwfTRecipeFindings(root)...)
}

// rwfTSuiteTargets maps each suite of the test evidence wrapper to the make target it runs.
func rwfTSuiteTargets(root string) map[string]string {
	targets := map[string]string{}
	data, err := rwfTRead(root, rwfTEvidenceRun)
	if err != nil {
		return targets
	}
	for _, m := range regexp.MustCompile(`(?m)^\s*([A-Za-z0-9_-]+)\)\s*target=([A-Za-z0-9_-]+)\s*;;`).FindAllStringSubmatch(rwfTUncommented(string(data)), -1) {
		targets[m[1]] = m[2]
	}
	return targets
}

// rwfTRecipeFindings reports a plain, process or race test recipe, or the test evidence wrapper, whose tag operand
// selects the containment tag, and an ordinary recipe whose tags changed.
func rwfTRecipeFindings(root string) []string {
	data, err := rwfTRead(root, rwfTMakefile)
	if err != nil {
		return []string{"Makefile: cannot be read"}
	}
	lines := strings.Split(string(data), "\n")
	macro := ""
	for i, line := range lines {
		if strings.HasPrefix(line, "override run_native_process_tests =") {
			for j := i; j < len(lines); j++ {
				macro += lines[j] + "\n"
				if !strings.HasSuffix(lines[j], `\`) {
					break
				}
			}
		}
	}
	var findings []string
	for _, m := range regexp.MustCompile(`(?m)^[ \t]*(?:(?:export|override)[ \t]+)*GOFLAGS[ \t]*[:+?!]?=(.*)$`).FindAllStringSubmatch(rwfTUncommented(string(data)), -1) {
		if rwfTHasTag(rwfTTagged(" "+m[1]), "containment") {
			findings = append(findings, "Makefile: GOFLAGS selects the containment tag for every recipe")
		}
	}
	if tags := rwfTTagged(macro); !slices.Equal(tags, []string{"process"}) {
		findings = append(findings, "Makefile: the process test recipe does not build with exactly the process tag")
	}
	for _, target := range rwfTMakeRecipes {
		recipe := ""
		for i, line := range lines {
			if line == target+":" {
				for j := i + 1; j < len(lines) && strings.HasPrefix(lines[j], "\t"); j++ {
					recipe += lines[j] + "\n"
				}
			}
		}
		if recipe == "" {
			findings = append(findings, "Makefile: recipe "+target+" is missing")
			continue
		}
		tags := rwfTTagged(recipe)
		if strings.Contains(rwfTUncommented(recipe), "run_native_process_tests") {
			tags = append(tags, rwfTTagged(macro)...)
		} else if len(tags) != 0 {
			findings = append(findings, "Makefile: recipe "+target+" builds with tags")
		}
		if rwfTHasTag(tags, "containment") {
			findings = append(findings, "Makefile: recipe "+target+" selects the containment tag")
		}
	}
	text := ""
	if data, err := rwfTRead(root, rwfTEvidenceRun); err == nil {
		text = rwfTUncommented(string(data))
	}
	if text == "" || rwfTHasTag(rwfTTagged(text), "containment") || strings.Contains(text, "GOFLAGS") {
		findings = append(findings, "go-test-evidence: the test evidence wrapper selects the containment tag")
	}
	if strings.Count(text, "target=") != len(rwfTSuiteTargets(root)) {
		findings = append(findings, "go-test-evidence: a suite mapping of the test evidence wrapper cannot be read")
	}
	return findings
}

// rwfTEditLintLeg applies edit to the lint step of the checks job whose args are args.
func rwfTEditLintLeg(args string, edit func(t *testing.T, checks, step *yaml.Node)) func(t *testing.T, root string) {
	return func(t *testing.T, root string) {
		rwfTEditYAML(t, root, rwfTChecks, func(t *testing.T, doc *yaml.Node) {
			checks := rwfTGet(doc, "jobs", "checks")
			for _, step := range rwfTSteps(checks) {
				if strings.HasPrefix(rwfTStr(step, "uses"), "golangci/golangci-lint-action@") && rwfTStr(step, "with", "args") == args {
					edit(t, checks, step)
					return
				}
			}
			t.Fatalf("the checks job has no lint leg with args %q", args)
		})
	}
}

// rwfTEditChecksRun applies edit to the run script of the checks step for which pick holds.
func rwfTEditChecksRun(pick func(run string) bool, edit func(t *testing.T, run string) string) func(t *testing.T, root string) {
	return func(t *testing.T, root string) {
		rwfTEditYAML(t, root, rwfTChecks, func(t *testing.T, doc *yaml.Node) {
			for _, step := range rwfTSteps(rwfTGet(doc, "jobs", "checks")) {
				if run := rwfTGet(step, "run"); run != nil && pick(run.Value) {
					run.Value = edit(t, run.Value)
					return
				}
			}
			t.Fatal("no checks step to edit")
		})
	}
}

func TestChecksWorkflowContainmentLint(t *testing.T) {
	files := []string{rwfTChecks, rwfTMakefile, rwfTEvidenceRun}
	editInstall := func(edit func(t *testing.T, step *yaml.Node)) func(t *testing.T, root string) {
		return func(t *testing.T, root string) {
			rwfTEditYAML(t, root, rwfTChecks, func(t *testing.T, doc *yaml.Node) {
				steps := rwfTSteps(rwfTGet(doc, "jobs", "checks"))
				edit(t, steps[slices.IndexFunc(steps, func(s *yaml.Node) bool { return strings.Contains(rwfTStr(s, "run"), "make tools") })])
			})
		}
	}
	editMake := func(old, repl string) func(t *testing.T, root string) {
		return func(t *testing.T, root string) {
			rwfTEditText(t, root, rwfTMakefile, func(t *testing.T, text string) string { return rwfTReplaceOnce(t, text, old, repl) })
		}
	}
	tests := map[string]rwfTCase{
		// Catches a body that lints only the process tag, drops a prior leg, runs the containment leg on macOS or before
		// the tools are installed, or selects the containment tag in an ordinary test path.
		"success: the checks matrix lints the containment build on Linux and keeps its other legs": {},
		"error: the containment leg lints only the process tag": {
			mutate: rwfTEditLintLeg("--build-tags process,containment", func(t *testing.T, _, step *yaml.Node) {
				rwfTSetKey(t, rwfTGet(step, "with"), "args", rwfTPlain("--build-tags process"))
			}),
			want: "test.yaml: the process,containment lint leg is not present exactly once with the installed linter",
		},
		"error: the containment leg runs on macOS": {
			mutate: rwfTEditLintLeg("--build-tags process,containment", func(t *testing.T, _, step *yaml.Node) {
				rwfTSetKey(t, step, "if", rwfTPlain("${{ runner.os == 'macOS' }}"))
			}),
			want: "test.yaml: the process,containment lint leg does not run on Linux only",
		},
		"error: the containment leg runs on both runners": {
			mutate: rwfTEditLintLeg("--build-tags process,containment", func(t *testing.T, _, step *yaml.Node) {
				rwfTDeleteKey(t, step, "if")
			}),
			want: "test.yaml: the process,containment lint leg does not run on Linux only",
		},
		"error: the containment leg installs its own linter": {
			mutate: rwfTEditLintLeg("--build-tags process,containment", func(t *testing.T, _, step *yaml.Node) {
				rwfTSetKey(t, rwfTGet(step, "with"), "install-mode", rwfTPlain("binary"))
			}),
			want: "test.yaml: the process,containment lint leg is not present exactly once with the installed linter",
		},
		"error: the containment leg runs before the tools are installed": {
			mutate: rwfTEditLintLeg("--build-tags process,containment", func(t *testing.T, checks, step *yaml.Node) {
				rwfTMoveStep(t, checks, func(s *yaml.Node) bool { return s == step }, rwfTUsing("actions/setup-go"))
			}),
			want: "test.yaml: a lint leg runs before the pinned tools are installed",
		},
		"error: the checks matrix runners come from an expression": {
			mutate: func(t *testing.T, root string) {
				rwfTEditYAML(t, root, rwfTChecks, func(t *testing.T, doc *yaml.Node) {
					rwfTSetKey(t, rwfTGet(doc, "jobs", "checks", "strategy", "matrix"), "runner", rwfTPlain("${{ fromJSON(vars.RUNNERS) }}"))
				})
			},
			want: "test.yaml: the checks matrix runners cannot be resolved",
		},
		"error: the checks job runs on a fixed macOS runner beside a Linux matrix": {
			mutate: func(t *testing.T, root string) {
				rwfTEditYAML(t, root, rwfTChecks, func(t *testing.T, doc *yaml.Node) {
					rwfTSetKey(t, rwfTGet(doc, "jobs", "checks"), "runs-on", rwfTPlain("xcode-27"))
				})
			},
			want: "test.yaml: the process,containment lint leg does not run on Linux only",
		},
		"error: the tool install continues on error": {
			mutate: editInstall(func(t *testing.T, step *yaml.Node) { rwfTSetKey(t, step, "continue-on-error", rwfTPlain("true")) }),
			want:   "test.yaml: the pinned tools are not installed unconditionally and successfully before the lint legs",
		},
		"error: the tool install runs only under a condition": {
			mutate: editInstall(func(t *testing.T, step *yaml.Node) {
				rwfTSetKey(t, step, "if", rwfTPlain("${{ runner.os == 'Linux' }}"))
			}),
			want: "test.yaml: the pinned tools are not installed unconditionally and successfully before the lint legs",
		},
		"error: the tool install ignores a failure of make tools": {
			mutate: editInstall(func(t *testing.T, step *yaml.Node) {
				run := rwfTGet(step, "run")
				run.Value = rwfTReplaceOnce(t, run.Value, "make tools\n", "make tools || true\n")
			}),
			want: "test.yaml: the pinned tools are not installed unconditionally and successfully before the lint legs",
		},
		"error: the checks job sets GOFLAGS with the containment tag": {
			mutate: func(t *testing.T, root string) {
				rwfTEditYAML(t, root, rwfTChecks, func(t *testing.T, doc *yaml.Node) {
					rwfTSetKey(t, rwfTGet(doc, "jobs", "checks", "env"), "GOFLAGS", rwfTPlain("-tags=containment"))
				})
			},
			want: "test.yaml: a test step selects the containment tag",
		},
		"error: the Makefile exports GOFLAGS with the containment tag": {
			mutate: func(t *testing.T, root string) {
				rwfTEditText(t, root, rwfTMakefile, func(t *testing.T, text string) string { return text + "export GOFLAGS = -tags=containment\n" })
			},
			want: "Makefile: GOFLAGS selects the containment tag for every recipe",
		},
		"error: the process and rehearsal leg is dropped": {
			mutate: rwfTEditLintLeg("--build-tags process,rehearsal", func(t *testing.T, checks, step *yaml.Node) { rwfTDeleteStep(t, checks, step) }),
			want:   "test.yaml: the process,rehearsal lint leg is not present exactly once and unchanged",
		},
		"error: the untagged leg is dropped": {
			mutate: rwfTEditLintLeg("", func(t *testing.T, checks, step *yaml.Node) { rwfTDeleteStep(t, checks, step) }),
			want:   "test.yaml: the untagged lint leg is not present exactly once and unchanged",
		},
		"error: the lint-venue leg is dropped": {
			mutate: func(t *testing.T, root string) {
				rwfTEditYAML(t, root, rwfTChecks, func(t *testing.T, doc *yaml.Node) {
					checks := rwfTGet(doc, "jobs", "checks")
					for _, step := range rwfTSteps(checks) {
						if strings.TrimSpace(rwfTStr(step, "run")) == "./hack/lint-venue" {
							rwfTDeleteStep(t, checks, step)
							return
						}
					}
					t.Fatal("the checks job has no lint-venue leg")
				})
			},
			want: "test.yaml: the lint-venue leg is not present exactly once and unconditional",
		},
		"error: the process test recipe selects the containment tag": {
			mutate: editMake("-tags process \\\n", "-tags process,containment \\\n"),
			want:   "Makefile: recipe test-process selects the containment tag",
		},
		"error: the plain test recipe selects the containment tag": {
			mutate: editMake("go test -count=1 ./...", "go test -tags containment -count=1 ./..."),
			want:   "Makefile: recipe test selects the containment tag",
		},
		// Catches an inspection that treats any occurrence of the word as a tag.
		"success: a comment naming containment in a test recipe is not a tag": {
			mutate: editMake("test:\n", "test:\n\t@# The containment tag is linted in its own leg, never tested here.\n"),
		},
		"error: a checks test step runs a containment suite": {
			mutate: rwfTEditChecksRun(func(run string) bool { return strings.Contains(run, "go-test-evidence process") }, func(t *testing.T, run string) string {
				return rwfTReplaceOnce(t, run, "go-test-evidence process", "go-test-evidence containment")
			}),
			want: "test.yaml: a test step runs a suite outside the plain and process recipes",
		},
		"error: the test evidence wrapper maps a suite to a containment target": {
			mutate: func(t *testing.T, root string) {
				rwfTEditText(t, root, rwfTEvidenceRun, func(t *testing.T, text string) string {
					return rwfTReplaceOnce(t, text, "target=test-process-json", "target=test-containment-json")
				})
			},
			want: "test.yaml: a test step runs a suite outside the plain and process recipes",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			rwfTRun(t, rwfTLintFindings, files, tt)
		})
	}
}

// Controls registered under the parser's structure and refusal tests, one leaf each. The census controls read a
// synthetic tree through rwfTFaultFS, which records every name opened and fails opening the one named fail.

var errRwfTFault = errors.New("injected read failure")

type rwfTFaultFS struct {
	tree   fstest.MapFS
	fail   string
	opened *[]string
}

func (f rwfTFaultFS) Open(name string) (fs.File, error) {
	if *f.opened = append(*f.opened, name); name == f.fail {
		return nil, &fs.PathError{Op: "open", Path: name, Err: errRwfTFault}
	}
	return f.tree.Open(name)
}

// rwfTCensusTree holds a .yaml and a .yml workflow, each with one run and one uses step, a directory and a symbolic link
// named like workflows, a file that is not YAML, and the two wrappers.
func rwfTCensusTree() fstest.MapFS {
	step := func(job, name, run string) *fstest.MapFile {
		return &fstest.MapFile{Data: fmt.Appendf(nil, "jobs:\n  %s:\n    steps:\n      - name: %s\n        run: %s\n      - uses: actions/checkout@v7\n", job, name, run)}
	}
	return fstest.MapFS{
		rwfTWorkflowDir + "/a.yaml":     step("build", "Build it", "printf a"),
		rwfTWorkflowDir + "/b.yml":      step("lint", "Lint it", "printf b"),
		rwfTWorkflowDir + "/dir.yaml/x": {Data: []byte("x")},
		rwfTWorkflowDir + "/link.yaml":  {Data: []byte("a.yaml"), Mode: fs.ModeSymlink},
		rwfTWorkflowDir + "/README.txt": {Data: []byte("{ not: [yaml")},
		rwfTWrapper:                     {Data: []byte("printf w\n")},
		rwfTEvidenceRun:                 {Data: []byte("printf e\n")},
	}
}

// rwfTCensus reads the corpus of tree, failing to open fail, and returns it with the names opened on the way.
func rwfTCensus(tree fstest.MapFS, fail string) (map[string]string, []string, error) {
	var opened []string
	corpus, err := rwfTCorpus(rwfTFaultFS{tree, fail, &opened}, rwfTWrapper, rwfTEvidenceRun)
	return corpus, opened, err
}

// rwfTCensusFailure requires the census of tree, failing to open fail, to be a read error of name caused by cause.
func rwfTCensusFailure(t *testing.T, tree fstest.MapFS, fail, name string, cause error) {
	t.Helper()
	if corpus, _, err := rwfTCensus(tree, fail); err == nil || !errors.Is(err, cause) || !strings.HasPrefix(err.Error(), "read "+name+": ") {
		t.Errorf("census without %s: corpus %q, error %v; want a read error of %s caused by %v", name, corpus, err, name, cause)
	}
}

// rwfTRenderRefusal reports whether err is the renderer's refusal for reason: it wraps errRwfTRender and gives reason.
func rwfTRenderRefusal(err error, reason string) bool {
	return errors.Is(err, errRwfTRender) && err.Error() == errRwfTRender.Error()+": "+reason
}

// rwfTLayout returns the role the parser gives each word of c: a for an assignment, c for the command word, w for
// another argument and r for a redirection.
func rwfTLayout(c rwfTCmd) []byte {
	roles := make([]byte, len(c.words))
	for i := range roles {
		switch {
		case i < c.assigns:
			roles[i] = 'a'
		case i >= len(c.words)-len(c.redirs):
			roles[i] = 'r'
		case i == c.assigns:
			roles[i] = 'c'
		default:
			roles[i] = 'w'
		}
	}
	return roles
}

var rwfTStructureControls = map[string]func(t *testing.T){
	// Each fixture's right operand has the quoting regions given here, each a mode and the text it covers (p matches as a
	// regular expression, q literally), which the parse, the renderer's unchanged and changed words and an if condition
	// around it must all keep.
	"regex_quote_round_trip": func(t *testing.T) {
		guards := map[string]string{}
		for src, want := range map[string]string{
			`[[ $VALUE =~ ^a.b$ ]]`: `[{'p' "^a.b$"}]`, `[[ $VALUE =~ '^a.b$' ]]`: `[{'q' "^a.b$"}]`, `[[ $VALUE =~ "^a.b$" ]]`: `[{'q' "^a.b$"}]`,
			`[[ $VALUE =~ ^a"."b$ ]]`: `[{'p' "^a"} {'q' "."} {'p' "b$"}]`,
		} {
			s, err := rwfTParseScript(src)
			if err != nil || len(s.cmds) != 1 || rwfTModes(s.cmds[0].toks[2]) != `[{'p' "=~"}]` || rwfTModes(s.cmds[0].toks[3]) != want {
				t.Errorf("parse %s: %s (%v), want =~ unquoted and the operand quoted %s", src, rwfTShow(s), err, want)
				continue
			}
			c := s.cmds[0]
			for _, words := range [][]string{c.words, {"[[", "$OTHER", "=~", c.words[3], "]]"}} {
				line, err := rwfTRender(c, words)
				back, err2 := rwfTParseScript(line)
				if err != nil || err2 != nil || len(back.cmds) != 1 || !slices.Equal(back.cmds[0].words, words) || rwfTModes(back.cmds[0].toks[3]) != want {
					t.Errorf("render %q of %s: %q (%v, %v), want the operand quoted %s", words, src, line, err, err2, want)
				} else if slices.Equal(words, c.words) && rwfTForm(back.cmds[0]) != rwfTForm(c) {
					t.Errorf("render of %s: %s, want %s", src, rwfTForm(back.cmds[0]), rwfTForm(c))
				}
			}
			if line, err := rwfTRender(c, []string{"[[", "$VALUE", "=~", "^a.c", "]]"}); !errors.Is(err, errRwfTRender) {
				t.Errorf("render of %s with a changed operand of =~ and no quoting: %q (%v), want the renderer's refusal", src, line, err)
			}
			g, err := rwfTParseScript("if " + src + "; then printf '%s' ok; fi")
			if err != nil || len(g.cmds) != 2 {
				t.Errorf("parse %s as a condition: %v", src, err)
				continue
			}
			back, err := rwfTParseScript("if " + g.cmds[0].source() + "; then " + g.cmds[1].source() + "; fi")
			if err != nil || len(back.cmds) != 2 || rwfTForm(back.cmds[0]) != rwfTForm(g.cmds[0]) || !slices.Equal(back.cmds[1].guards, g.cmds[1].guards) {
				t.Errorf("render of %s as a condition: %v (%v), want %v", src, rwfTShow(back), err, rwfTShow(g))
			}
			if other, seen := guards[g.cmds[1].guards[0]]; seen && other != want {
				t.Errorf("the guard %q stands for an operand quoted %s and one quoted %s", g.cmds[1].guards[0], other, want)
			}
			guards[g.cmds[1].guards[0]] = want
		}
		// An edit through rwfTReplaceCmd changes one operand and keeps every other word's own spelling, a value spelled twice
		// with different quoting included, with the assignment, layer, substitution and redirection: the edited line parses
		// to the form of the same edit written by hand, and the line before it is kept. Each of two regex operands that
		// decode alike keeps its own regions across a left-hand edit, before and after, and the two stay distinct. An edit
		// that changes, deletes (to "") or moves a bracket, an operator or a right-hand operand of the comparison, writes an
		// operator where an operand stands, or writes an argument that would read as a redirection or an assignment is the
		// renderer's typed refusal for the reason given; an unrelated panic or an error that only reads the same is not. Only
		// the refusal of an argument that would read as a redirection or an assignment, its word new, reused from a
		// redirection or an assignment of the command, or a later word a deletion would join to the assignments, may instead
		// be a safe line: the first command kept, and a second command, top-level and alone on its logical line with no
		// loop, condition or chain added, of exactly the edited words, each in the role the edit leaves it, checked word by
		// word (a deleted word's role dropped and the first remaining word of argv the command word). The roles are those
		// the parser reads: an assignment head continued over a line and an earlier word deleted so that a later one joins
		// the assignments are such argument edits; a reserved word or an opening or closing [[ ]] delimiter written where it
		// is grammar and a substitution that does not parse are refused; an assignment value whose unquoted expansion an
		// argument may not have is written anew; each beside its accepted counterpart. The comparison roles are the
		// parser's too: an opening bracket or an operator continued over a line is grammar, in the command and in the
		// edited line, while a quoted look-alike is data, so an operator-shaped argument after a quoted [[ and an edit of a
		// quoted operator-shaped operand are accepted.
		if look := errors.New(errRwfTRender.Error() + ": x"); rwfTRenderRefusal(look, "x") {
			t.Errorf("an error that only reads %q passes for the renderer's refusal", look)
		}
		const role, arg = "the edit changes, moves or deletes %q of the comparison in [[ ]], whose quoting it must write itself", "the edit writes the argument %q, which would read as a redirection or an assignment"
		const line = "the edit's line %q does not parse back to one simple command of the edited words"
		const open, changes = "the edit's line %q opens a [[ ]] comparison the command does not have", "the edit changes %q in [[ ]], whose quoting it must write itself"
		before, after := map[string]bool{}, map[string]bool{}
		for _, e := range []struct {
			src, to, want, regions, refuse string
			at                             int
		}{
			{"set -eu\nREHEARSAL_STAGE=\"$stage\" /usr/bin/env -i printf ok 'ok' \"$(printf '%s' \"$x\")\" >| \"$out\"", "changed", "REHEARSAL_STAGE=\"$stage\" /usr/bin/env -i printf changed 'ok' \"$(printf '%s' \"$x\")\" >| \"$out\"", "", "", 4},
			{"set -eu\n[[ $VALUE == \"$VALUE\" ]]", "$OTHER", `[[ "$OTHER" == "$VALUE" ]]`, "", "", 1},
			{"set -eu\n[[ $VALUE =~ ^\".\"a.b$ ]]", "$OTHER", `[[ "$OTHER" =~ ^"."a.b$ ]]`, `[{'p' "^"} {'q' "."} {'p' "a.b$"}]`, "", 1},
			{"set -eu\n[[ $VALUE =~ ^.a\".\"b$ ]]", "$OTHER", `[[ "$OTHER" =~ ^.a"."b$ ]]`, `[{'p' "^.a"} {'q' "."} {'p' "b$"}]`, "", 1},
			{"set -eu\n[[ $VALUE =~ ^a.b$ ]]", "$VALUE", "", "", fmt.Sprintf(role, "^a.b$"), 3},
			{"set -eu\n[[ $VALUE =~ ^a.b$ ]]", "fixture-word", "", "", fmt.Sprintf(role, "=~"), 2},
			{"set -eu\n[[ $VALUE =~ ^a.b$ ]]", "", "", "", fmt.Sprintf(role, "=~"), 2},
			{"set -eu\n[[ $VALUE =~ ^a.b$ ]]", "fixture-word", "", "", fmt.Sprintf(role, "]]"), 4},
			{"set -eu\n[[ $VALUE =~ ^a.b$ ]]", "=~", "", "", `the edit changes "=~" in [[ ]], whose quoting it must write itself`, 1},
			{"set -eu\nprintf '%s' ok", ">fixture-out", "", "", fmt.Sprintf(arg, ">fixture-out"), 2},
			{"set -eu\nprintf '%s' ok", "fixture_var=x", "", "", fmt.Sprintf(arg, "fixture_var=x"), 0},
			{"set -eu\nprintf '%s' ok >\"$fixture_out\"", ">$fixture_out", "", "", fmt.Sprintf(arg, ">$fixture_out"), 2},
			{"set -eu\nprintf fixture_var=x", "fixture_var=x", "", "", fmt.Sprintf(arg, "fixture_var=x"), 0},
			{"set -eu\nprintf fixture\\\n_var=x", "fixture_var=x", "", "", fmt.Sprintf(arg, "fixture_var=x"), 0},
			{"set -eu\nprintf \"fixture_var=x\"", "fixture_var=x", `"fixture_var=x" "fixture_var=x"`, "", "", 0},
			{"set -eu\nfixture_a=1 printf fixture_b=2", "", "", "", fmt.Sprintf(arg, "fixture_b=2"), 1},
			{"set -eu\nprintf '%s' if", "if", "", "", fmt.Sprintf(line, "if '%s' if"), 0},
			{"set -eu\nprintf '%s' ok", "if", "printf '%s' if", "", "", 2},
			{"set -eu\nprintf '%s' ]]", "[[", "", "", `the edit's line "[[ '%s' ]]" opens a [[ ]] comparison the command does not have`, 0},
			{"set -eu\nprintf '%s' ok", "[[", "printf '%s' [[", "", "", 2},
			{"set -eu\n[[ $VALUE == x ]]", "]]", "", "", fmt.Sprintf(line, "[[ ]] == x ]]"), 1},
			{"set -eu\nfixture_a=$fixture_v printf '%s' ok", "fixture_a=$fixture_v", `fixture_a=$fixture_v printf '%s' fixture_a="$fixture_v"`, "", "", 3},
			{"set -eu\nprintf '%s' ok", "$(printf x", "", "", fmt.Sprintf(line, "printf '%s' "), 2},
			{"set -eu\nprintf '%s' ok", "$(printf x)", `printf '%s' "$(printf x)"`, "", "", 2},
			{"set -eu\nprintf '%s' [\\\n[ ]]", "[[", "", "", fmt.Sprintf(open, "[\\\n[ '%s' [\\\n[ ]]"), 0},
			{"set -eu\n[\\\n[ $VALUE == x ]]", "fixture-word", "", "", fmt.Sprintf(role, "=="), 2},
			{"set -eu\n[[ $VALUE =\\\n= x ]]", "fixture-word", "", "", fmt.Sprintf(role, "=\\\n="), 2},
			{"set -eu\n[[ $VALUE =\\\n= x ]]", "==", "", "", fmt.Sprintf(changes, "=="), 1},
			{"set -eu\nprintf '%s' '[[' ok", "==", "printf '%s' '[[' ==", "", "", 3},
			{"set -eu\n[[ '==' == $VALUE ]]", "$OTHER", `[[ "$OTHER" == $VALUE ]]`, "", "", 1},
		} {
			s, err := rwfTParseScript(e.src)
			want, err2 := rwfTParseScript(e.want)
			if err != nil || err2 != nil || len(s.cmds) != 2 || len(want.cmds) != min(len(e.want), 1) {
				t.Errorf("parse %q and %q: %v, %v", e.src, e.want, err, err2)
				continue
			}
			words := slices.Clone(s.cmds[1].words)
			if words[e.at] = e.to; e.to == "" {
				words = slices.Delete(words, e.at, e.at+1)
			}
			var edited []string
			refused := func() (r any) {
				defer func() { r = recover() }()
				edited = rwfTReplaceCmd(rwfTPanicTB{t}, strings.Split(e.src, "\n"), rwfTPromote{script: s}, 1, words)
				return nil
			}()
			got, err := rwfTParseScript(strings.Join(edited, "\n"))
			if rerr, _ := refused.(error); e.refuse != "" {
				// The refusal of an argument that would read in another role may instead be a safe line: the kept line unchanged and
				// a command of exactly the edited words, each in the role the edit leaves it. That role is the source command's at
				// its position, a deleted word's dropped, with the first remaining word of argv the command word; the line's own
				// roles are read from its parse, word by word, so an unquoted change of role fails. The edit owns no control flow:
				// both commands stay top-level (no loop, condition or chain around them), the script gains no loop and keeps its
				// logical lines of one command each: the edited words run once, unconditionally, and a loop-wrapped line fails.
				dest := rwfTLayout(s.cmds[1])
				if e.to == "" {
					dest = slices.Delete(dest, e.at, e.at+1)
				}
				if i := slices.IndexFunc(dest, func(r byte) bool { return r == 'c' || r == 'w' }); i >= 0 {
					dest[i] = 'c'
				}
				safe := slices.ContainsFunc(words, func(w string) bool { return e.refuse == fmt.Sprintf(arg, w) }) && refused == nil && err == nil &&
					len(got.cmds) == 2 && rwfTForm(got.cmds[0]) == rwfTForm(s.cmds[0]) && slices.Equal(got.cmds[1].words, words) && len(dest) == len(words) &&
					got.cmds[0].topLevel() && got.cmds[1].topLevel() && len(got.loops) == len(s.loops) &&
					slices.EqualFunc(got.lines, s.lines, func(a, b rwfTLine) bool { return a.cmds == b.cmds })
				var moved []string
				if safe {
					for i, role := range rwfTLayout(got.cmds[1]) {
						if role != dest[i] {
							moved = append(moved, fmt.Sprintf("%q reads as %c, want %c", words[i], role, dest[i]))
						}
					}
				}
				if (!safe || len(moved) > 0) && !rwfTRenderRefusal(rerr, e.refuse) {
					t.Errorf("edit of %q to %q: %q (%v), roles moved %q; want the renderer's refusal: %s, or a top-level line of the edited words in the roles %s that adds no control flow", e.src, words, edited, refused, moved, e.refuse, dest)
				}
				continue
			}
			if refused != nil || err != nil || len(got.cmds) != 2 {
				t.Errorf("edit of %q: %q (%v, %v), want %q", e.src, edited, refused, err, e.want)
				continue
			}
			if e.regions != "" {
				if was, is := rwfTModes(s.cmds[1].toks[3]), rwfTModes(got.cmds[1].toks[3]); was != e.regions || is != e.regions {
					t.Errorf("edit of %q: the operand's regions %s before and %s after, want %s", e.src, was, is, e.regions)
				}
				before[rwfTForm(s.cmds[1])], after[rwfTForm(got.cmds[1])] = true, true
			}
			if rwfTForm(got.cmds[0]) != rwfTForm(s.cmds[0]) || rwfTForm(got.cmds[1]) != rwfTForm(want.cmds[0]) {
				t.Errorf("edit of %q: %q, want %q", e.src, rwfTShow(got), rwfTShow(want))
			}
		}
		if len(before) != 2 || len(after) != 2 {
			t.Errorf("the two regex operands that decode alike have %d distinct forms before and %d after the edit, want 2 and 2", len(before), len(after))
		}
	},
	// The approval check accepts its unquoted operand and refuses that operand quoted, with no other finding.
	"approval_regex_mode": func(t *testing.T) {
		const script = "set -euo pipefail\n[[ $APPROVED_SHA =~ %s ]]\ntest \"$(git rev-parse HEAD)\" = \"$GITHUB_SHA\"\ntest \"$APPROVED_SHA\" = \"$GITHUB_SHA\"\n" +
			"status=$(git status --porcelain --untracked-files=all)\ntest -z \"$status\"\nmake tools"
		quoted := []string{"migration-rehearsal.yaml: the promote step does not first check the form of the approved revision"}
		for rhs, want := range map[string][]string{`^[0-9a-f]{40}$`: nil, `'^[0-9a-f]{40}$'`: quoted, `"^[0-9a-f]{40}$"`: quoted, `^[0-9a-f]{40}"$"`: quoted} {
			s, err := rwfTParseScript(fmt.Sprintf(script, rhs))
			if err == nil {
				err = rwfTCheck(s, rwfTPromoteScope)
			}
			if got := rwfTChecksFirst(rwfTPromote{script: s}); err != nil || !slices.Equal(got, want) {
				t.Errorf("operand %s: findings %q (%v), want %q", rhs, got, err, want)
			}
		}
	},
	"corpus_filters_regular_workflows": func(t *testing.T) {
		corpus, opened, err := rwfTCensus(rwfTCensusTree(), "")
		if err != nil {
			t.Fatalf("census: %v", err)
		}
		want := map[string]string{"a.yaml: build: Build it": "printf a", "b.yml: lint: Lint it": "printf b", "migration-evidence": "printf w\n", "go-test-evidence": "printf e\n"}
		if diff := gocmp.Diff(want, corpus); diff != "" {
			t.Errorf("sources (-want +got):\n%s", diff)
		}
		if diff := gocmp.Diff([]string{rwfTWorkflowDir, rwfTWorkflowDir + "/a.yaml", rwfTWorkflowDir + "/b.yml", rwfTWrapper, rwfTEvidenceRun}, opened); diff != "" {
			t.Errorf("names opened (-want +got):\n%s", diff)
		}
	},
}

var rwfTRefusalControls = map[string]func(t *testing.T){
	"corpus_workflow_read_failure": func(t *testing.T) {
		rwfTCensusFailure(t, rwfTCensusTree(), rwfTWorkflowDir+"/b.yml", rwfTWorkflowDir+"/b.yml", errRwfTFault)
	},
	"corpus_wrapper_read_failure": func(t *testing.T) {
		removed := rwfTCensusTree()
		delete(removed, rwfTWrapper)
		rwfTCensusFailure(t, removed, "", rwfTWrapper, fs.ErrNotExist)
		rwfTCensusFailure(t, rwfTCensusTree(), rwfTEvidenceRun, rwfTEvidenceRun, errRwfTFault)
	},
	"corpus_duplicate_step_identity": func(t *testing.T) {
		with := func(jobs string) fstest.MapFS {
			tree := rwfTCensusTree()
			tree[rwfTWorkflowDir+"/a.yaml"] = &fstest.MapFile{Data: []byte("jobs:\n" + jobs)}
			return tree
		}
		const same, renamed = "%w: %q and %q have the same subtest name", "%w: go test renames %q, which numbers a repeat of %q"
		for steps, want := range map[[2]string]error{
			{"Build it", "Build it"}:    fmt.Errorf(same, errRwfTSourceIdentity, "a.yaml: build: Build it", "a.yaml: build: Build it"),
			{"Build it", "Build_it"}:    fmt.Errorf(same, errRwfTSourceIdentity, "a.yaml: build: Build it", "a.yaml: build: Build_it"),
			{"Build/", "Build/#00"}:     fmt.Errorf(renamed, errRwfTSourceIdentity, "a.yaml: build: Build/#00", "a.yaml: build: Build/"),
			{"Build/#00", "Build/"}:     fmt.Errorf(renamed, errRwfTSourceIdentity, "a.yaml: build: Build/#00", "a.yaml: build: Build/"),
			{"Build/", "Build/#01"}:     nil,
			{"Build it", "Build it#00"}: nil,
		} {
			corpus, _, err := rwfTCensus(with(fmt.Sprintf("  build:\n    steps:\n      - name: %q\n        run: printf a\n      - name: %q\n        run: printf c\n", steps[0], steps[1])), "")
			switch {
			case want != nil && (!errors.Is(err, errRwfTSourceIdentity) || err.Error() != want.Error()):
				t.Errorf("steps %q of one job: corpus %q, error %v; want the typed refusal %v", steps, corpus, err, want)
			case want == nil && (err != nil || corpus["a.yaml: build: "+steps[0]] != "printf a" || corpus["a.yaml: build: "+steps[1]] != "printf c"):
				t.Errorf("steps %q of one job: corpus %q, error %v; want both sources under their own names", steps, corpus, err)
			}
		}
		corpus, _, err := rwfTCensus(with("  build:\n    steps:\n      - name: Build it\n        run: printf a\n  test:\n    steps:\n      - name: Build it\n        run: printf c\n"), "")
		if err != nil || corpus["a.yaml: build: Build it"] != "printf a" || corpus["a.yaml: test: Build it"] != "printf c" {
			t.Errorf("one step name in two jobs: corpus %q, error %v, want both sources", corpus, err)
		}
	},
}
