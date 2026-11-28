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

// Package doctor diagnoses what the Node gateway left behind without repairing it.
package doctor

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf16"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/wiring"
)

const (
	// legacyURL is the retired endpoint; only this exact value is a legacy definition.
	legacyURL  = "http://api.anthropic.com"
	baseURLKey = "ANTHROPIC_BASE_URL"

	hostsBlockStart = "# >>> model-gateway RC compatibility >>>"
	hostsBlockEnd   = "# <<< model-gateway RC compatibility <<<"
	compatHost      = "api.anthropic.com"

	// maxHostsBytes bounds the hosts file read. Hosts files used as ad-blocking lists hold many thousands of lines,
	// so the bound is four times the settings bound; a larger file is reported as unreadable, never as clean.
	maxHostsBytes = 64 << 20
	// maxSettingsBytes bounds every settings file read. It equals the bound of the wiring package's settings and
	// registry reader, so a file the gateway itself reads and edits is never refused here.
	maxSettingsBytes = 16 << 20

	// registryName is the registry file in the state directory that wiring.Store.RecordedProjects reads; it is
	// spelled here only to name that file in an error.
	registryName = "wired-projects.json"

	hostsOp  = "read hosts file"
	wiringOp = "inspect gateway wiring"
)

// Sources of a definition, spelled as wiring.Definition spells them.
const (
	sourceProcess = "env"
	sourceLocal   = "project-local"
	sourceShared  = "project-shared"
	sourceUser    = "user"
)

// userSettingsLabel names the user settings in an error when the home directory cannot be resolved.
var userSettingsLabel = filepath.Join("~", ".claude", "settings.json")

// URLFinding attributes a legacy definition within a project's ordered precedence chain.
type URLFinding struct {
	Project         string
	Source          string
	File            string
	Effective       bool
	PrecedenceKnown bool
}

// Findings identifies a marked hosts block and all definitions of the retired endpoint.
type Findings struct {
	HostsFile string
	HasBlock  bool
	URLs      []URLFinding
}

// Inspect reads the configured hosts file and wired definitions without modifying either.
//
// It reads, in this order: the hosts file; the current project's chain (store.Project); the project registry
// through store.RecordedProjects; and the chain of every recorded project in its recorded order. A chain is, from
// highest precedence down, ANTHROPIC_BASE_URL in the process environment (store.Lookup), the project's
// .claude/settings.local.json, its .claude/settings.json and the user settings (store.Paths.UserSettingsPath).
// Each distinct file is read once per call and that one snapshot serves every chain it belongs to. A recorded
// project whose directory is missing contributes no file definitions, but the process environment and the user
// settings remain in its chain.
//
// Rules this function keeps:
//   - Read only resolver.HostsFile(); if it is missing, return no block without opening, statting or naming an
//     alternate hosts path. HostsFile is always that path. A block is proved only when the first occurrence of
//     the start marker precedes the first occurrence of the end marker and a line between them maps 127.0.0.1
//     or ::1 to api.anthropic.com: the line is cut at its first '#', split on JavaScript whitespace, the first
//     field must be one of the two addresses exactly, and any later field matches after removing one final dot
//     with ASCII-only case folding. An unmarked mapping, a partial or reversed pair of markers, or a block
//     without that mapping is no block.
//   - Open inputs read-only; never create, rewrite, rename, truncate, chmod, lock or remove any file, even
//     transiently or outside the fixture, and never mutate the process environment. The environment is read
//     only through store.Lookup.
//   - Make no network request, DNS lookup or process launch during inspection. The legacy URL is compared as
//     text and never dialled or resolved.
//   - Use strict descriptor-checked, bounded settings snapshots that do not block opening a special file; use
//     RecordedProjects, not Projects(true) or EffectiveBaseURL. A snapshot opens the file without blocking,
//     checks on the opened descriptor that it is a regular file (following a symbolic link to one), refuses it
//     if it is larger than the bound, and reads at most the bound plus one byte. Only "no such file" is
//     absence; every other failure, including a file that is not valid JSON, is an error. RecordedProjects
//     reads the registry with the wiring package's own descriptor-checked reader and resolves recorded paths
//     to compare them; it writes nothing.
//
// Bounds: the hosts file is read up to 64 MiB, because hosts files used as ad-blocking lists hold many thousands
// of lines; each settings file up to 16 MiB, the bound of the wiring package's settings reader, so a file the
// gateway itself reads and edits is never refused here; the registry up to the wiring package's 16 MiB bound
// inside RecordedProjects. A file over its bound is an error, never an empty or clean file.
//
// A settings file defines the URL when, after one leading byte-order mark is skipped, its JSON document has an
// object env member whose ANTHROPIC_BASE_URL member is a string; a document whose root or env is not an object,
// or a value that is not a string, defines nothing. The process environment defines it whenever the variable is
// set, even to an empty string. Only the exact value http://api.anthropic.com is a finding. In a chain the first
// definition wins: a legacy definition is Effective with PrecedenceKnown when it is the first and no read above it
// failed; it is shadowed (PrecedenceKnown only) when a definition above it was read; and when a read above it
// failed before any definition, its precedence is unknown and it is never called effective. A failed read below
// a definition changes nothing. Findings keep the inventory's order and are deduplicated by Source, File,
// Effective and PrecedenceKnown, keeping the Project of the first; a process finding therefore appears once, and
// one file with a different state in another project appears once per state.
//
// Every observation runs even after another fails: the returned Findings hold all that could be proved, and the
// error joins one *fs.PathError per failed observation, the hosts file first and then wiring in read order. Its
// Op is "read hosts file" for the hosts file and "inspect gateway wiring" for the registry or a settings file;
// its Path names that file (the user settings as ~/.claude/settings.json when the home cannot be resolved).
// Decode errors carry no text from the file.
func Inspect(resolver paths.Resolver, store wiring.Store) (Findings, error) {
	found := Findings{HostsFile: resolver.HostsFile()}
	var errs []error
	block, err := hostsBlock(found.HostsFile)
	if err != nil {
		errs = append(errs, err)
	}
	found.HasBlock = block

	inv := inventory{store: store, snapshots: map[string]definition{}, seen: map[findingKey]bool{}}
	inv.chain(store.Project)
	projects, err := store.RecordedProjects()
	if err != nil {
		inv.errs = append(inv.errs, &fs.PathError{Op: wiringOp, Path: inv.registryFile(), Err: err})
	}
	for _, project := range projects {
		inv.chain(project)
	}
	found.URLs = inv.urls
	return found, errors.Join(append(errs, inv.errs...)...)
}

// hostsBlock reports whether file holds the marked block. A missing file is no block and no error.
func hostsBlock(file string) (bool, error) {
	data, err := readSnapshot(file, maxHostsBytes)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, &fs.PathError{Op: hostsOp, Path: file, Err: err}
	}
	// The markers are ASCII, so searching the bytes finds the same first occurrences as searching the decoded text.
	start := bytes.Index(data, []byte(hostsBlockStart))
	end := bytes.Index(data, []byte(hostsBlockEnd))
	if start < 0 || end < start {
		return false, nil
	}
	return hasCompatMapping(string(data[start : end+len(hostsBlockEnd)])), nil
}

// hasCompatMapping reports whether a line of text maps a loopback address to the compatibility host. Lines end at
// LF; a CR before it is whitespace and is dropped with the other blanks.
func hasCompatMapping(text string) bool {
	for line := range strings.SplitSeq(text, "\n") {
		line, _, _ = strings.Cut(line, "#")
		fields := strings.FieldsFunc(line, isJSSpace)
		if len(fields) < 2 || (fields[0] != "127.0.0.1" && fields[0] != "::1") {
			continue
		}
		if slices.ContainsFunc(fields[1:], isCompatHost) {
			return true
		}
	}
	return false
}

// isCompatHost compares a host name with the compatibility host after removing one final dot. Only ASCII letters
// fold: no other character lower-cases to a single letter of the host name in JavaScript, and Go's Unicode
// lower-casing would map U+0130 to 'i' where JavaScript does not.
func isCompatHost(name string) bool {
	name = strings.TrimSuffix(name, ".")
	if len(name) != len(compatHost) {
		return false
	}
	for i := range len(name) {
		c := name[i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != compatHost[i] {
			return false
		}
	}
	return true
}

// isJSSpace reports whether r is white space or a line terminator for a JavaScript regular expression's \s, which
// is how the hosts fields are separated. It differs from unicode.IsSpace in U+0085 and U+FEFF.
func isJSSpace(r rune) bool {
	switch r {
	case '\t', '\n', '\v', '\f', '\r', ' ', 0x00a0, 0x1680, 0x2028, 0x2029, 0x202f, 0x205f, 0x3000, 0xfeff:
		return true
	}
	return 0x2000 <= r && r <= 0x200a
}

// definition is what one place in a chain says about the base URL.
type definition struct {
	// failed is set when the place could not be observed.
	failed bool
	// defined is set when the place holds a value.
	defined bool
	// legacy is set when that value is exactly the retired endpoint.
	legacy bool
}

// place is one entry of a chain: its source, its file (empty for the process environment), and an error when the
// file's path cannot be resolved.
type place struct {
	source, file string
	err          error
}

// findingKey identifies a finding apart from its project.
type findingKey struct {
	source, file          string
	effective, precedence bool
}

// inventory collects findings and errors across the chains of one Inspect call.
type inventory struct {
	store     wiring.Store
	snapshots map[string]definition
	seen      map[findingKey]bool
	urls      []URLFinding
	errs      []error
}

// chain walks one project's precedence chain from the highest place down and records each legacy definition with
// its state.
func (inv *inventory) chain(project string) {
	if filepath.IsAbs(project) {
		project = filepath.Clean(project)
	}
	// definite: a definition above the current place was read. uncertain: a read above it failed before any
	// definition, so whether that place would have won is not known.
	var definite, uncertain bool
	for _, p := range inv.places(project) {
		d := inv.observe(p)
		switch {
		case d.failed:
			uncertain = uncertain || !definite
		case d.defined:
			if d.legacy {
				inv.add(URLFinding{
					Project:         project,
					Source:          p.source,
					File:            p.file,
					Effective:       !definite && !uncertain,
					PrecedenceKnown: definite || !uncertain,
				})
			}
			definite = true
		}
	}
}

// places lists a project's chain from the highest precedence down.
func (inv *inventory) places(project string) []place {
	var projectErr error
	if !filepath.IsAbs(project) {
		projectErr = fmt.Errorf("project directory %q is not absolute", project)
	}
	user, userErr := inv.store.Paths.UserSettingsPath()
	if userErr != nil {
		user = userSettingsLabel
	}
	return []place{
		{source: sourceProcess},
		{source: sourceLocal, file: filepath.Join(project, ".claude", "settings.local.json"), err: projectErr},
		{source: sourceShared, file: filepath.Join(project, ".claude", "settings.json"), err: projectErr},
		{source: sourceUser, file: user, err: userErr},
	}
}

// observe returns what a place defines. A file is read once per inventory; its error is recorded the first time.
func (inv *inventory) observe(p place) definition {
	if p.source == sourceProcess {
		value := config.AnthropicBaseURL.Get(inv.store.Lookup)
		return definition{defined: value != nil, legacy: value != nil && *value == legacyURL}
	}
	if d, ok := inv.snapshots[p.file]; ok {
		return d
	}
	d, err := settingsDefinition(p)
	if err != nil {
		inv.errs = append(inv.errs, &fs.PathError{Op: wiringOp, Path: p.file, Err: err})
		d = definition{failed: true}
	}
	inv.snapshots[p.file] = d
	return d
}

// add appends a finding unless one with the same source, file and state is already recorded.
func (inv *inventory) add(f URLFinding) {
	key := findingKey{source: f.Source, file: f.File, effective: f.Effective, precedence: f.PrecedenceKnown}
	if inv.seen[key] {
		return
	}
	inv.seen[key] = true
	inv.urls = append(inv.urls, f)
}

// registryFile names the registry in an error; it is the bare file name when the state directory cannot be resolved.
func (inv *inventory) registryFile() string {
	dir, err := inv.store.Paths.StateDir()
	if err != nil {
		return registryName
	}
	return filepath.Join(dir, registryName)
}

// settingsDefinition reads one settings file. A missing file defines nothing; any other failure is an error.
func settingsDefinition(p place) (definition, error) {
	if p.err != nil {
		return definition{}, p.err
	}
	data, err := readSnapshot(p.file, maxSettingsBytes)
	if errors.Is(err, fs.ErrNotExist) {
		return definition{}, nil
	}
	if err != nil {
		return definition{}, err
	}
	root, err := jsonx.DecodeWire(bytes.TrimPrefix(data, []byte("\xef\xbb\xbf")))
	if err != nil {
		// The decoder's message can quote the document; report the failure without it.
		return definition{}, errors.New("not a valid JSON document")
	}
	env, ok := member(root, "env")
	if !ok {
		return definition{}, nil
	}
	value, ok := member(env, baseURLKey)
	if !ok || value.Kind != '"' {
		return definition{}, nil
	}
	// An unpaired surrogate decodes to U+FFFD, so the comparison with the ASCII endpoint stays exact.
	return definition{defined: true, legacy: string(utf16.Decode(value.Text)) == legacyURL}, nil
}

// member returns the named member of an object; any other value has none. The decoder has already let the last of
// duplicate members win, as JSON.parse does.
func member(v jsonx.WireValue, name string) (jsonx.WireValue, bool) {
	if v.Kind != '{' {
		return jsonx.WireValue{}, false
	}
	for _, m := range v.Members {
		if string(utf16.Decode(m.Name)) == name {
			return m.Value, true
		}
	}
	return jsonx.WireValue{}, false
}

// readSnapshot reads a regular file of at most limit bytes through one descriptor opened read-only without
// blocking. The type and size are checked on that descriptor, and at most limit plus one bytes are read, so a
// file that grows after the check is still refused.
func readSnapshot(file string, limit int64) ([]byte, error) {
	f, err := os.OpenFile(file, snapshotOpenFlags, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, &atomicfile.NonRegularError{Path: file}
	}
	if info.Size() > limit {
		return nil, fmt.Errorf("larger than %d bytes", limit)
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("larger than %d bytes", limit)
	}
	return data, nil
}
