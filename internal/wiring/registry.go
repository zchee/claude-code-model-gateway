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

package wiring

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/zchee/claude-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-model-gateway/internal/jsonx"
)

const registryName = "wired-projects.json"

// recorded is recordedWiringProjects: the listed entries, whether the file must be rewritten because it is
// unreadable or holds no list, and whether it exists (lib/settings-wiring.js:206-215).
type recorded struct {
	projects        []jsonx.WireValue
	rewrite, exists bool
}

// readRegistry reads the registry, checking ctx before each step of the read; a read that fails after ctx has ended
// returns ctx's error instead of a missing or unusable registry.
func readRegistry(ctx context.Context, file string) (recorded, error) {
	data, _, err := readRegularFileContext(ctx, file)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return recorded{}, ctxErr
	}
	if err != nil {
		if errors.Is(err, errSnapshotTooLarge) {
			return recorded{}, err
		}
		missing := errors.Is(err, fs.ErrNotExist)
		return recorded{rewrite: !missing, exists: !missing}, nil
	}
	root, err := jsonx.DecodeWire(data)
	if err != nil {
		return recorded{rewrite: true, exists: true}, nil
	}
	projects, ok := member(root, "projects")
	if !ok || projects.Kind != '[' {
		return recorded{rewrite: true, exists: true}, nil
	}
	return recorded{projects: projects.Elements, exists: true}, nil
}

// readRegistryStrict reads the registry for a caller that must tell an unusable registry from an empty one. The entry
// itself is opened without following a link, relative to its opened directory: a link, to anything or dangling, and
// any other entry that is not a regular file is an error, as are an entry that cannot be read, a file over the snapshot
// bound, bytes that are not JSON and a document without a projects list. Only a missing directory or entry is an empty
// registry. ctx is checked before the directory is opened and after each open, stat and read returns; once it has
// ended, its error is returned. Everything opened is closed by a deferred call registered before that check.
//
// Where descriptor-relative opens are not supported (the non-Unix stub of atomicfile.OpenDir), the entry is never
// opened: see strictRegistryWithoutOpen.
func readRegistryStrict(ctx context.Context, file string) (recorded, error) {
	if err := ctx.Err(); err != nil {
		return recorded{}, err
	}
	dir, err := atomicfile.OpenDir(filepath.Dir(file))
	if errors.Is(err, errors.ErrUnsupported) {
		return strictRegistryWithoutOpen(ctx, file)
	}
	if dir != nil {
		defer func() { _ = dir.Close() }()
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return recorded{}, ctxErr
	}
	if errors.Is(err, fs.ErrNotExist) {
		return recorded{}, nil
	}
	if err != nil {
		return recorded{}, err
	}
	f, err := dir.OpenRegular(filepath.Base(file))
	if f != nil {
		defer func() { _ = f.Close() }()
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return recorded{}, ctxErr
	}
	if errors.Is(err, fs.ErrNotExist) {
		return recorded{}, nil
	}
	if err != nil {
		return recorded{}, err
	}
	info, err := f.Stat()
	if err := checked(ctx, err); err != nil {
		return recorded{}, err
	}
	if info.Size() > maxSnapshotBytes {
		return recorded{}, fmt.Errorf("%s: %w (%d bytes)", file, errSnapshotTooLarge, maxSnapshotBytes)
	}
	data, err := io.ReadAll(io.LimitReader(contextReader{ctx: ctx, r: f}, maxSnapshotBytes+1))
	if err := checked(ctx, err); err != nil {
		return recorded{}, err
	}
	if int64(len(data)) > maxSnapshotBytes {
		return recorded{}, fmt.Errorf("%s: %w (%d bytes)", file, errSnapshotTooLarge, maxSnapshotBytes)
	}
	return strictRegistry(data)
}

// strictRegistryWithoutOpen is readRegistryStrict where the entry cannot be opened without following a link. It looks
// only at the entry's own metadata, taken without following a link, and never opens or reads it: a missing entry is an
// empty registry, an entry that is not a regular file (a link included) is a non-regular entry, and an existing regular
// entry is an unsupported read naming the path, since any open through the path could follow a link put there after
// the look.
func strictRegistryWithoutOpen(ctx context.Context, file string) (recorded, error) {
	entry, err := os.Lstat(file)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return recorded{}, ctxErr
	}
	if errors.Is(err, fs.ErrNotExist) {
		return recorded{}, nil
	}
	if err != nil {
		return recorded{}, err
	}
	if !entry.Mode().IsRegular() {
		return recorded{}, &atomicfile.NonRegularError{Path: file}
	}
	return recorded{}, &fs.PathError{Op: "read without following a link", Path: file, Err: errors.ErrUnsupported}
}

// strictRegistry decodes the strict registry's bytes: bytes that are not JSON and a document without a projects list
// are errors.
func strictRegistry(data []byte) (recorded, error) {
	root, err := jsonx.DecodeWire(data)
	if err != nil {
		return recorded{}, errors.New(sanitizeJSONError(err))
	}
	projects, ok := member(root, "projects")
	if !ok || projects.Kind != '[' {
		return recorded{}, errors.New("no projects list")
	}
	return recorded{projects: projects.Elements, exists: true}, nil
}

// writeRegistry replaces the registry atomically with mode 0600, creating the state directory as the source's
// mkdirSync does (lib/settings-wiring.js:201-204).
func writeRegistry(file string, projects []string) error {
	return Store{}.writeRegistry(file, projects)
}

func (s Store) writeRegistry(file string, projects []string) error {
	var dir *atomicfile.Dir
	var err error
	if s.anchor != nil && filepath.Dir(file) == s.anchor.GatewayPath() {
		if err := s.anchor.Check(); err != nil {
			return err
		}
		if s.anchor.Gateway() == nil {
			return fs.ErrNotExist
		}
		dir, err = atomicfile.DupDir(s.anchor.Gateway())
	} else {
		dir, err = atomicfile.OpenDirCreate(filepath.Dir(file), 0o777)
	}
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	data, err := jsonx.EncodeState(struct {
		Projects []string `json:"projects"`
	}{append([]string{}, projects...)})
	if err != nil {
		return err
	}
	if s.anchor != nil {
		if err := s.anchor.Check(); err != nil {
			return err
		}
		return dir.WriteFile(filepath.Base(file), data, 0o600, atomicfile.Guarded(s.anchor.Check))
	}
	return dir.WriteFile(filepath.Base(file), data, 0o600)
}

// normalize is Node's path.normalize: lexical cleaning that keeps one trailing separator.
func normalize(p string) string {
	clean := filepath.Clean(p)
	if strings.HasSuffix(p, string(filepath.Separator)) && !strings.HasSuffix(clean, string(filepath.Separator)) {
		clean += string(filepath.Separator)
	}
	return clean
}

// registryKey identifies a project directory by the real path of its nearest existing ancestor, with any
// missing components appended, falling back to the lexical path (lib/settings-wiring.js:178-199).
func registryKey(project string) string {
	key, _ := registryKeyContext(context.Background(), project)
	return key
}

// registryKeyContext is registryKey checking ctx before each ancestor probe and the link resolution and after each
// returns; once ctx has ended it returns ctx's error and no key.
func registryKeyContext(ctx context.Context, project string) (string, error) {
	resolved := filepath.Clean(project)
	var missing []string
	existing := resolved
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		found := exists(existing)
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if found {
			break
		}
		parent := filepath.Dir(existing)
		if parent == existing {
			break
		}
		missing = append([]string{filepath.Base(existing)}, missing...)
		existing = parent
	}
	key := resolved
	if err := ctx.Err(); err != nil {
		return "", err
	}
	real, err := filepath.EvalSymlinks(existing)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return "", ctxErr
	}
	if err == nil {
		key = filepath.Join(append([]string{real}, missing...)...)
	}
	if runtime.GOOS == "windows" {
		key = strings.ToLower(key)
	}
	return key, nil
}

// projectPath returns a registry entry that is an absolute path. A path with an unpaired surrogate cannot name
// a file without being altered, so such an entry is ignored with the other unusable ones.
func projectPath(entry jsonx.WireValue) (string, bool) {
	if entry.Kind != '"' {
		return "", false
	}
	p, ok := wellFormed(entry.Text)
	return p, ok && filepath.IsAbs(p)
}

// registeredWiring evaluates one registry entry (lib/settings-wiring.js:217-242). It returns a wiring, a pruned
// directory, neither for an entry that is unusable, already seen, or no longer wired, or an error if the project's
// settings file exceeds the size bound. It checks ctx before each probe of the entry's path, the directory stat and
// each step of the settings read, and returns ctx's error once ctx has ended.
func (s Store) registeredWiring(ctx context.Context, entry jsonx.WireValue, seen map[string]bool) (*Registration, *Pruned, error) {
	p, ok := projectPath(entry)
	if !ok {
		return nil, nil, nil
	}
	project := normalize(p)
	key, err := registryKeyContext(ctx, project)
	if err != nil {
		return nil, nil, err
	}
	if seen[key] {
		return nil, nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	info, err := os.Stat(project)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, nil, ctxErr
	}
	if err != nil || !info.IsDir() {
		return nil, &Pruned{Project: project, Reason: "directory is missing"}, nil
	}
	file := filepath.Join(project, ".claude", "settings.local.json")
	doc, ok, err := readDocumentContext(ctx, file)
	if err != nil {
		return nil, nil, err
	}
	if !ok {
		return nil, nil, nil
	}
	value, ok := doc.envValue(baseURLKey)
	owned := s.ours(value, ok)
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if !owned {
		return nil, nil, nil
	}
	seen[key] = true
	return &Registration{Project: project, File: file, Value: wtf8(value.Text)}, nil, nil
}

// report is registeredProjectWiringReport: unless readOnly, an existing registry is rewritten with the surviving
// projects when it was unusable or its list changed (lib/settings-wiring.js:244-253).
func (s Store) report(readOnly bool) ([]Registration, []Pruned, error) {
	return s.reportContext(context.Background(), readOnly)
}

// reportContext is report checking ctx before each step of the registry read, each observation of an entry and
// immediately before the rewrite. A
// rewrite that has been invoked is waited for and its own result returned, whether or not ctx ends meanwhile.
func (s Store) reportContext(ctx context.Context, readOnly bool) ([]Registration, []Pruned, error) {
	file, err := s.stateFileContext(ctx, registryName)
	if err != nil {
		return nil, nil, err
	}
	rec, err := readRegistry(ctx, file)
	if err != nil {
		return nil, nil, err
	}
	wirings, pruned, err := s.registrations(ctx, rec)
	if err != nil {
		return nil, nil, err
	}
	if !readOnly && rec.exists {
		projects := projectsOf(wirings)
		if rec.rewrite || !sameProjects(rec.projects, projects) {
			write := writeRegistry
			if s.anchor != nil {
				write = s.writeRegistry
			}
			if s.registryWriter != nil {
				write = s.registryWriter
			}
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			if err := write(file, projects); err != nil {
				return nil, nil, err
			}
		}
	}
	return wirings, pruned, nil
}

// registrations evaluates the registry's entries in order, checking ctx before each.
func (s Store) registrations(ctx context.Context, rec recorded) ([]Registration, []Pruned, error) {
	seen := map[string]bool{}
	var wirings []Registration
	var pruned []Pruned
	for _, entry := range rec.projects {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		w, p, err := s.registeredWiring(ctx, entry, seen)
		if err := checked(ctx, err); err != nil {
			return nil, nil, err
		}
		if w != nil {
			wirings = append(wirings, *w)
		}
		if p != nil {
			pruned = append(pruned, *p)
		}
	}
	return wirings, pruned, nil
}

func projectsOf(wirings []Registration) []string {
	projects := make([]string, len(wirings))
	for i, w := range wirings {
		projects[i] = w.Project
	}
	return projects
}

// sameProjects compares the JSON text of the recorded list and the surviving list, as the source does.
func sameProjects(recordedList []jsonx.WireValue, projects []string) bool {
	next := jsonx.WireValue{Kind: '[', Elements: make([]jsonx.WireValue, len(projects))}
	for i, p := range projects {
		next.Elements[i] = text(p)
	}
	a, err := jsonx.EncodeWire(jsonx.WireValue{Kind: '[', Elements: recordedList})
	if err != nil {
		return false
	}
	b, err := jsonx.EncodeWire(next)
	return err == nil && bytes.Equal(a, b)
}

// Projects reads and deduplicates registrations. A writable scan also repairs an existing registry.
// Concurrent updates to the project registry are last-writer-wins, matching the source
// (lib/settings-wiring.js:201-253,317-331).
func (s Store) Projects(readOnly bool) ([]Registration, []Pruned, error) {
	return s.report(readOnly)
}

// registered reports whether the working project is listed, comparing canonical paths without reading any
// project's settings (lib/settings-wiring.js:152-156).
// It checks ctx before each step of the registry read and each probe of a path, and returns ctx's error once ctx
// has ended.
func (s Store) registered(ctx context.Context) (bool, error) {
	project, err := s.projectDir()
	if err != nil {
		return false, err
	}
	file, err := s.stateFileContext(ctx, registryName)
	if err != nil {
		return false, err
	}
	rec, err := readRegistry(ctx, file)
	if err != nil {
		return false, err
	}
	key, err := registryKeyContext(ctx, project)
	if err != nil {
		return false, err
	}
	for _, entry := range rec.projects {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		var listed string
		p, ok := projectPath(entry)
		if ok {
			listed, err = registryKeyContext(ctx, p)
		}
		if err := checked(ctx, err); err != nil {
			return false, err
		}
		if ok && listed == key {
			return true, nil
		}
	}
	return false, nil
}

// RecordProject records the project only if its local settings are wired.
// Concurrent updates to the project registry are last-writer-wins, matching the source
// (lib/settings-wiring.js:201-253,317-331).
func (s Store) RecordProject() error {
	return s.RecordProjectContext(context.Background())
}

// RecordProjectContext is [Store.RecordProject] under the caller's ctx: an ended ctx stops it before each read and
// immediately before the registry replacement, and a replacement already invoked decides the result on its own.
func (s Store) RecordProjectContext(ctx context.Context) error {
	_, err := s.recordProject(ctx)
	return err
}

// recordProject is RecordProject reporting whether it appended the project to the registry. It checks ctx before
// each step of every settings and registry read, each probe of a path and immediately before each registry
// replacement, and returns ctx's error once ctx has ended; a
// replacement that has been invoked is waited for, and only its own result decides whether the project was
// appended, whether or not ctx ends meanwhile.
func (s Store) recordProject(ctx context.Context) (bool, error) {
	project, err := s.projectDir()
	if err != nil {
		return false, err
	}
	file := filepath.Join(project, ".claude", "settings.local.json")
	doc, ok, err := readDocumentContext(ctx, file)
	if err != nil {
		return false, err
	}
	wired := ok && s.ours(doc.envValue(baseURLKey))
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !wired {
		// The source still refreshes the registry here (lib/settings-wiring.js:317-323).
		_, _, err := s.reportContext(ctx, false)
		return false, err
	}
	wirings, _, err := s.reportContext(ctx, false)
	if err != nil {
		return false, err
	}
	key, err := registryKeyContext(ctx, project)
	if err != nil {
		return false, err
	}
	for _, w := range wirings {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		listed, err := registryKeyContext(ctx, w.Project)
		if err := checked(ctx, err); err != nil {
			return false, err
		}
		if listed == key {
			return false, nil
		}
	}
	registry, err := s.stateFileContext(ctx, registryName)
	if err != nil {
		return false, err
	}
	write := writeRegistry
	if s.anchor != nil {
		write = s.writeRegistry
	}
	if s.registryWriter != nil {
		write = s.registryWriter
	}
	projects := append(projectsOf(wirings), project)
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := write(registry, projects); err != nil {
		return false, fmt.Errorf("record wired project %s: %w", project, err)
	}
	return true, nil
}

// pinKeys lists the pin keys in traversal order.
func (s Store) pinKeys() []string {
	pins := s.expectedPins()
	keys := make([]string, len(pins))
	for i, e := range pins {
		keys[i] = e.Key
	}
	return keys
}

// firstUnowned is pinValuesNotOwned: the first pin key present with a value the gateway could not have written.
// A key without owned values owns nothing (lib/settings-wiring.js:259-263).
func (s Store) firstUnowned(doc document) (string, jsonx.WireValue, bool) {
	for _, key := range s.pinKeys() {
		if v, ok := doc.envValue(key); ok && !slices.Contains(s.Pins.Owned[key], jsString(v)) {
			return key, v, true
		}
	}
	return "", jsonx.WireValue{}, false
}

// stalePins is stalePinsIn: only pins the project holds are updated, except that a project holding the Fable
// alias also receives the Fable picker row (lib/settings-wiring.js:265-275).
func (s Store) stalePins(doc document) []Entry {
	_, addsFableOption := doc.envValue(fableAliasKey)
	var stale []Entry
	for _, e := range s.expectedPins() {
		current, ok := doc.envValue(e.Key)
		if (ok || addsFableOption && isFableOptionKey(e.Key)) && (!ok || !isString(current, e.Value)) {
			stale = append(stale, e)
		}
	}
	return stale
}

func applyPins(doc *document, stale []Entry) error {
	edits := make([]jsonx.Edit, 0, len(stale))
	for _, e := range stale {
		edit, err := set(text(e.Value), "env", e.Key)
		if err != nil {
			return err
		}
		edits = append(edits, edit)
	}
	return doc.edit(edits...)
}

// SyncPins updates registered projects without replacing user-owned pins or choices. A file it writes stays wired
// and so gets the readiness hook unless the document disables all hooks; with a relative gateway home such a write
// returns an error and is not made.
func (s Store) SyncPins() (Changes, error) {
	return s.SyncPinsContext(context.Background())
}

// SyncPinsContext updates registered pins under the caller's operation context.
func (s Store) SyncPinsContext(ctx context.Context) (Changes, error) {
	wirings, pruned, err := s.reportContext(ctx, false)
	if err != nil {
		return Changes{}, err
	}
	r := Changes{Pruned: pruned}
	for _, w := range wirings {
		if err := ctx.Err(); err != nil {
			return r, err
		}
		doc, err := readSettingsForWrite(w.File)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return r, ctxErr
		}
		if err != nil {
			if errors.Is(err, errSnapshotTooLarge) {
				return r, err
			}
			r.Skipped = append(r.Skipped, Skipped{File: w.File, Value: w.Value, Reason: err.Error()})
			continue
		}
		if key, v, ok := s.firstUnowned(doc); ok {
			r.Skipped = append(r.Skipped, Skipped{File: w.File, Key: key, Value: plain(v), Reason: "pin value is not gateway-owned"})
			continue
		}
		if err := s.checkOwnedDuplicates(doc.data); err != nil {
			return r, fmt.Errorf("%s: %w", w.File, err)
		}
		if len(s.stalePins(doc)) == 0 {
			continue
		}
		var skipped *Skipped
		changed, err := s.writeSettingsCheckedContext(ctx, w.File, func(doc *document, info fs.FileInfo) error {
			skipped = nil
			if info == nil || !s.ours(doc.envValue(baseURLKey)) {
				return errUnchanged
			}
			if key, v, unowned := s.firstUnowned(*doc); unowned {
				skipped = &Skipped{File: w.File, Key: key, Value: plain(v), Reason: "pin value is not gateway-owned"}
				return errUnchanged
			}
			stale := s.stalePins(*doc)
			if len(stale) == 0 {
				return errUnchanged
			}
			return applyPins(doc, stale)
		}, nil)
		if err != nil {
			return r, err
		}
		if skipped != nil {
			r.Skipped = append(r.Skipped, *skipped)
		}
		if changed {
			r.Changed = append(r.Changed, w.File)
		}
	}
	return r, nil
}

// PinDisagreements compares even missing pin keys without rewriting the registry or settings.
func (s Store) PinDisagreements() ([]Disagreement, []Pruned, error) {
	wirings, pruned, err := s.report(true)
	if err != nil {
		return nil, nil, err
	}
	out, err := s.disagreements(wirings)
	if err != nil {
		return nil, nil, err
	}
	return out, pruned, nil
}

// StrictPinDisagreements is PinDisagreements for a caller that must not take an unusable registry for an empty
// inventory: the registry path is resolved once and its entry is read as readRegistryStrict reads it, so a link, any
// other entry that is not a regular file, an unreadable entry, bytes that are not JSON and a document without a
// projects list are errors, where PinDisagreements reports no registration. A missing registry is still an empty
// inventory, and nothing is rewritten. Every error after the path is resolved is an *fs.PathError naming the registry
// file, whose Err is the cause.
func (s Store) StrictPinDisagreements() ([]Disagreement, []Pruned, error) {
	ctx := context.Background()
	file, err := s.stateFileContext(ctx, registryName)
	if err != nil {
		return nil, nil, err
	}
	rec, err := readRegistryStrict(ctx, file)
	var wirings []Registration
	var pruned []Pruned
	if err == nil {
		wirings, pruned, err = s.registrations(ctx, rec)
	}
	var out []Disagreement
	if err == nil {
		out, err = s.disagreements(wirings)
	}
	if err != nil {
		return nil, nil, &fs.PathError{Op: "read", Path: file, Err: err}
	}
	return out, pruned, nil
}

// disagreements compares every expected pin of each registered settings file, even a missing key.
func (s Store) disagreements(wirings []Registration) ([]Disagreement, error) {
	var out []Disagreement
	for _, w := range wirings {
		doc, err := readSettingsForWrite(w.File)
		if err != nil {
			return nil, err
		}
		for _, e := range s.expectedPins() {
			v, ok := doc.envValue(e.Key)
			if ok && isString(v, e.Value) {
				continue
			}
			d := Disagreement{Registration: w, Key: e.Key, Expected: e.Value, Present: ok}
			if ok {
				d.Stale = plain(v)
			}
			out = append(out, d)
		}
	}
	return out, nil
}

// Reconcile lists projects wired to a conflicting gateway URL and removes only their owned entries on confirmation.
// Only the configured default gateway URL is accepted as the target; the retired compatibility URL is rejected
// before scanning or rewriting the project registry, while legacy entries remain recognized as owned.
func (s Store) Reconcile(target string, confirm bool) (conflicting, reconciled []Registration, err error) {
	conflicting, reconciled, _, err = s.reconcile(target, confirm)
	return conflicting, reconciled, err
}

// ReconcileResults lists projects wired to a conflicting gateway URL and returns the per-file edit
// results (including preserved non-owned user pins) for each reconciled project.
func (s Store) ReconcileResults(target string, confirm bool) (conflicting []Registration, reconciled []EditResult, err error) {
	conflicting, _, results, err := s.reconcile(target, confirm)
	return conflicting, results, err
}

func (s Store) reconcile(target string, confirm bool) (conflicting, reconciledRegs []Registration, reconciled []EditResult, err error) {
	if target == compatBaseURL {
		return nil, nil, nil, fmt.Errorf("Cannot reconcile project wiring to retired compatibility base URL: %s", target) //nolint:staticcheck // Matches the source's user-facing wording for target errors.
	}
	if target != s.defaultBaseURL() {
		return nil, nil, nil, fmt.Errorf("Cannot reconcile project wiring to unknown base URL: %s", target) //nolint:staticcheck // The message is the source's user-facing wording.
	}
	wirings, _, err := s.report(false)
	if err != nil {
		return nil, nil, nil, err
	}
	for _, w := range wirings {
		if w.Value != target {
			conflicting = append(conflicting, w)
		}
	}
	if !confirm {
		return conflicting, nil, nil, nil
	}
	for _, w := range conflicting {
		removed, preserved, err := s.removeOwnedWiring(w.File, target)
		if err != nil {
			return conflicting, reconciledRegs, reconciled, err
		}
		if removed {
			reconciledRegs = append(reconciledRegs, w)
			reconciled = append(reconciled, EditResult{
				File:          w.File,
				Changed:       true,
				PreservedPins: preserved,
			})
		}
	}
	if _, _, err := s.report(false); err != nil {
		return conflicting, reconciledRegs, reconciled, err
	}
	return conflicting, reconciledRegs, reconciled, nil
}

// removeOwnedWiring removes the owned entries of a project wired to a conflicting owned URL (lib/settings-wiring.js:333-342).
func (s Store) removeOwnedWiring(file, target string) (bool, []string, error) {
	doc, err := readSettingsForWrite(file)
	if err != nil {
		return false, nil, err
	}
	value, ok := doc.envValue(baseURLKey)
	if !s.ours(value, ok) || wtf8(value.Text) == target {
		return false, nil, nil
	}
	env, _ := doc.env()
	if len(s.ownedEntries(env)) == 0 {
		return false, nil, nil
	}
	var preserved []string
	changed, err := s.writeSettingsInfo(file, func(doc *document, info fs.FileInfo) error {
		preserved = nil
		if info == nil {
			return errUnchanged
		}
		value, ok := doc.envValue(baseURLKey)
		if !s.ours(value, ok) || wtf8(value.Text) == target {
			return errUnchanged
		}
		env, _ := doc.env()
		if len(s.ownedEntries(env)) == 0 {
			return errUnchanged
		}
		var removeErr error
		preserved, removeErr = s.removeOwned(doc, false)
		return removeErr
	})
	if !changed || err != nil {
		return changed, nil, err
	}
	return true, preserved, nil
}
