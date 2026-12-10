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

package pins

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"golang.org/x/text/cases"
	"golang.org/x/text/encoding/unicode"
	"golang.org/x/text/language"

	"github.com/zchee/claude-model-gateway/internal/anthropiccatalog/modeldata"
	"github.com/zchee/claude-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-model-gateway/internal/config"
	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/jsonx"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

// File names below the state directory, as the source names them (lib/runtime.js:544-545,
// lib/anthropic-catalog.js:10).
const (
	overridesFile = "pins.json"
	detectedFile  = "detected-pins.json"
	catalogFile   = "anthropic-models.json"
)

const (
	// maxStateBytes bounds every read of a pin state document; a larger file is an error, never a
	// document read in part.
	maxStateBytes = 16 << 20
	// maxPendingUnits bounds a probe's buffered output in UTF-16 code units (lib/pins.js:279).
	maxPendingUnits = 262144
	// retiredLimit is the length of a retired list (lib/pins.js:104).
	retiredLimit = 16
	// defaultProbeTimeout and defaultPinTTL replace a zero ProbeOptions.Timeout and TTL
	// (lib/runtime.js:547-548).
	defaultProbeTimeout = 5 * time.Second
	defaultPinTTL       = 24 * time.Hour
	// probeReadSize is the largest single read of a probe's output, the size of a Node pipe chunk.
	probeReadSize = 64 << 10
	// maxProbeRequestBytes and probeConnLimit bound what the probe endpoint reads from one
	// connection and how long it keeps one open.
	maxProbeRequestBytes = 64 << 10
	probeConnLimit       = 10 * time.Second
)

// ProbeOptions identifies the executable, isolated environment and state file for alias detection.
type ProbeOptions struct {
	Executable string
	Environ    []string
	StateDir   string
	Timeout    time.Duration
	TTL        time.Duration
}

// OverridesPath names the saved pin overrides below stateDir with the components of stateDir as
// supplied, so the path a caller reports is the file the readers and the publisher of this package use.
func OverridesPath(stateDir string) string { return paths.StateChildPath(stateDir, overridesFile) }

// ReadInputs loads complete normalized CLI pin state, including retirement history and native catalog candidates.
func ReadInputs(stateDir string) (Inputs, error) {
	in, _, err := readInputs(stateDir)
	return in, err
}

// WriteOverrides applies ordered alias assignments or the literal default reset in one atomic replacement.
// Concurrent callers are last-writer-wins: the replacement does not merge their edits.
func WriteOverrides(stateDir string, edits []Entry) error {
	// The whole batch is validated before anything is read, created or published. A rejected model
	// ID is never part of the error.
	known := aliases()
	for _, e := range edits {
		if !slices.ContainsFunc(known[:], func(a alias) bool { return a.name == e.Key }) {
			return fmt.Errorf("pins: %q is not a pinned alias", e.Key)
		}
		if e.Value != "default" && !ValidOverride(e.Value) {
			return fmt.Errorf("pins: invalid %s pin: use a non-empty model id without whitespace or shell characters", e.Key)
		}
	}
	overrides, err := readOverrides(stateDir)
	if err != nil {
		return err
	}
	for _, e := range edits {
		if e.Value == "default" {
			overrides.remove(e.Key)
		} else {
			overrides.set(e.Key, e.Value)
		}
	}
	data, err := jsonx.EncodeState(wireObject(overrides, wireText))
	if err != nil {
		return err
	}
	return publish(context.Background(), stateDir, overridesFile, data)
}

// RefreshCatalogPins persists usable native catalog defaults without advancing the CLI detection timestamp.
// Concurrent callers are last-writer-wins: the replacement does not merge their records.
func RefreshCatalogPins(stateDir string) (Cache, error) {
	return RefreshCatalogPinsIn(context.Background(), stateDir)
}

// RefreshCatalogPinsIn persists catalog defaults using the scoped configuration, if present.
func RefreshCatalogPinsIn(ctx context.Context, stateDir string) (Cache, error) {
	in, rec, err := readInputs(stateDir)
	if err != nil {
		return Cache{}, err
	}
	next, ok := in.FollowCatalog()
	if !ok {
		return in.Cache, nil
	}
	// A saved record keeps its members and their order; an alias whose catalog pin is new is
	// appended, as the source assigns it, in the order of its first usable catalog row.
	order := catalogOrder(in)
	for _, name := range order {
		if pin, ok := next.CatalogPins[name]; ok {
			rec.catalogPins.set(name, pin)
		}
	}
	if rec.existing {
		for _, a := range aliases() {
			rec.retired.set(a.name, next.Retired[a.name])
		}
	} else {
		// A first record has a retired list only for the aliases this refresh moved.
		for _, name := range order {
			if list := next.Retired[name]; len(list) != 0 {
				rec.retired.set(name, list)
			}
		}
	}
	data, err := rec.encode()
	if err != nil {
		return in.Cache, err
	}
	if err := publish(ctx, stateDir, detectedFile, data); err != nil {
		return in.Cache, err
	}
	return next, nil
}

// RefreshDetected refreshes eligible aliases, retaining the previous cache on an advisory probe failure.
// The context is checked last right before the atomic writer is called; a cancellation that arrives after
// that point may still publish. Concurrent callers are last-writer-wins: the replacement does not merge
// their records.
func RefreshDetected(ctx context.Context, opts ProbeOptions, force bool) (Cache, error) {
	rec, err := readDetected(opts.StateDir)
	if err != nil {
		return Cache{}, err
	}
	prior := rec.cache()
	// Without a way to own and reap a probe's process group nothing is started at all.
	if !probeSupported {
		return prior, nil
	}
	timeout := cmp.Or(opts.Timeout, defaultProbeTimeout)
	ttl := cmp.Or(opts.TTL, defaultPinTTL)
	executable := executablePath(opts.Executable, opts.Environ)

	version := probeVersion(ctx, executable, opts.Environ, timeout)
	if err := ctx.Err(); err != nil {
		return prior, err
	}
	fresh := rec.existing && float64(time.Now().UnixMilli())-rec.updatedAt < float64(ttl)/float64(time.Millisecond)
	var toProbe []string
	for _, a := range aliases() {
		if !force && fresh {
			if version == "" {
				continue
			}
			if saved, ok := rec.detectedFor.get(a.name); ok && saved.Kind == '"' && slices.Equal(saved.Text, utf16.Encode([]rune(version))) {
				continue
			}
		}
		toProbe = append(toProbe, a.name)
	}
	if len(toProbe) == 0 {
		return prior, nil
	}

	endpoint, err := listenProbeEndpoint(ctx)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return prior, ctxErr
		}
		return prior, nil
	}
	defer endpoint.close()
	environ := probeEnviron(opts.Environ, endpoint.url)
	detected := probeAliases(ctx, executable, environ, toProbe, timeout)
	var retry []string
	var retryIndex []int
	for i, pin := range detected {
		if pin == "" {
			retry, retryIndex = append(retry, toProbe[i]), append(retryIndex, i)
		}
	}
	if len(retry) != 0 && ctx.Err() == nil {
		for j, pin := range probeAliases(ctx, executable, environ, retry, 2*timeout) {
			if pin != "" {
				detected[retryIndex[j]] = pin
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return prior, err
	}

	// version || cached.cliVersion || 'unknown': an empty string is falsy.
	recorded := wireText(cmp.Or(version, "unknown"))
	if version == "" && rec.cliVersion.Kind == '"' && len(rec.cliVersion.Text) != 0 {
		recorded = rec.cliVersion
	}
	changed := false
	for i, name := range toProbe {
		if detected[i] != "" {
			rec.record(name, detected[i], recorded)
			changed = true
		}
	}
	if !changed {
		return prior, nil
	}
	rec.existing, rec.cliVersion, rec.updatedAt = true, recorded, float64(time.Now().UnixMilli())
	data, err := rec.encode()
	if err != nil {
		return prior, err
	}
	if err := publish(ctx, opts.StateDir, detectedFile, data); err != nil {
		return prior, err
	}
	return rec.cache(), nil
}

// readInputs reads the three state documents and also returns the detection record in its wire form.
// Any error returns zero values.
func readInputs(stateDir string) (Inputs, detectionRecord, error) {
	overrides, err := readOverrides(stateDir)
	if err != nil {
		return Inputs{}, detectionRecord{}, err
	}
	rec, err := readDetected(stateDir)
	if err != nil {
		return Inputs{}, detectionRecord{}, err
	}
	catalog, err := readCandidates(stateDir)
	if err != nil {
		return Inputs{}, detectionRecord{}, err
	}
	return Inputs{Cache: rec.cache(), Overrides: overrides.values(), Catalog: catalog}, rec, nil
}

// readStateFile reads a state document. Only a missing file is absence (found false); any other open
// error, a file that is not regular, a read or close error, or a file larger than maxStateBytes is an
// error. The open does not wait on a FIFO, the type is checked on the opened descriptor, and the read
// goes through that descriptor.
func readStateFile(path string) (data []byte, found bool, err error) {
	// O_NONBLOCK keeps the open from waiting for a writer when the path names a FIFO; Windows does not
	// interpret the flag.
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	info, err := f.Stat()
	if err == nil && !info.Mode().IsRegular() {
		err = &atomicfile.NonRegularError{Path: path}
	}
	if err == nil {
		data, err = io.ReadAll(io.LimitReader(f, maxStateBytes+1))
	}
	if err == nil && len(data) > maxStateBytes {
		err = fmt.Errorf("%s: larger than %d bytes", path, maxStateBytes)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return nil, false, err
	}
	return data, true, nil
}

// readOverrides returns the valid saved overrides in alias order. A missing, malformed, null or
// non-object document has none.
func readOverrides(stateDir string) (ordered[string], error) {
	data, found, err := readStateFile(OverridesPath(stateDir))
	if err != nil || !found {
		return nil, err
	}
	saved, err := jsonx.DecodeWire(data)
	if err != nil {
		return nil, nil
	}
	var overrides ordered[string]
	for _, a := range aliases() {
		if value, ok := wireString(wireField(saved, a.name)); ok && ValidOverride(value) {
			overrides.set(a.name, value)
		}
	}
	return overrides, nil
}

// readCandidates returns the native catalog rows the shared reader keeps, in row order, with their
// lifecycle when it is a string.
func readCandidates(stateDir string) ([]Candidate, error) {
	raw, _, err := modeldata.Read(paths.StateChildPath(stateDir, catalogFile))
	if err != nil {
		return nil, err
	}
	doc, err := jsonx.DecodeWire(raw)
	if err != nil {
		return nil, err
	}
	var out []Candidate
	for _, row := range wireField(doc, "data").Elements {
		id, ok := wireString(wireField(row, "id"))
		if !ok {
			continue
		}
		lifecycle, _ := wireString(wireField(row, "lifecycle"))
		out = append(out, Candidate{ID: id, Lifecycle: lifecycle})
	}
	return out, nil
}

// catalogOrder returns the aliases in the order of their first usable catalog row, the order in which
// the source assigns newly saved catalog pins and a first record's retired lists (lib/pins.js:145-171).
func catalogOrder(in Inputs) []string {
	var order []string
	for _, row := range in.Catalog {
		if row.Lifecycle == "deprecated" || row.Lifecycle == "retired" {
			continue
		}
		v, ok := ParseVersion(row.ID)
		if !ok {
			continue
		}
		for _, a := range aliases() {
			if a.name != v.Family || slices.Contains(order, a.name) {
				continue
			}
			if pin, ok := NormalizeDetected(a.name, row.ID); ok && a.accepts(pin) && !slices.Contains(in.Cache.Retired[a.name], pin) {
				order = append(order, a.name)
			}
		}
	}
	return order
}

// publish replaces name in stateDir with data by one rename from a file created exclusively, mode 0600,
// in the state directory's private staging subdirectory. A missing state directory is created with
// mode 0700, and the staging subdirectory is created when missing. data larger than the readers'
// maxStateBytes is refused before anything is created. ctx is checked as the last step before the
// atomic writer is called; a cancellation after that point may still publish. Concurrent callers are
// last-writer-wins.
func publish(ctx context.Context, stateDir, name string, data []byte) error {
	if len(data) > maxStateBytes {
		return fmt.Errorf("pins: the encoded %s would exceed the %d-byte limit of its reader", name, maxStateBytes)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	anchor := configanchor.From(ctx, stateDir)
	var dir *atomicfile.Dir
	var err error
	if anchor == nil {
		dir, err = atomicfile.OpenDirCreateStaging(stateDir, 0o700)
	} else {
		if err := anchor.Check(); err != nil {
			return err
		}
		if anchor.Gateway() == nil {
			return fs.ErrNotExist
		}
		dir, err = atomicfile.DupDir(anchor.Gateway())
	}
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	if anchor != nil {
		stage, err := dir.OpenPreparedStaging()
		if err != nil {
			return err
		}
		defer func() { _ = stage.Close() }()
		held, err := stage.Stat()
		if err != nil {
			return err
		}
		stagePath := paths.StateChildPath(stateDir, atomicfile.StagingDirName)
		guard := func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := anchor.Check(); err != nil {
				return err
			}
			current, err := dir.OpenChildDirNoFollow(atomicfile.StagingDirName, false, 0)
			if err != nil {
				return anchor.Refuse(stagePath, err)
			}
			defer func() { _ = current.Close() }()
			info, err := current.Stat()
			if err != nil || !os.SameFile(held, info) || info.Mode().Perm() != held.Mode().Perm() {
				return anchor.Refuse(stagePath, err)
			}
			return nil
		}
		return dir.WriteFile(name, data, 0o600, atomicfile.PrivateStagingFrom(stage), atomicfile.Guarded(guard))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return dir.WriteFile(name, data, 0o600, atomicfile.PrivateStaging())
}

// field is one member of an insertion-ordered JSON object.
type field[V any] struct {
	name  string
	value V
}

// ordered is an insertion-ordered JSON object: setting an existing name keeps its position and a new
// name is appended, as in a JavaScript object.
type ordered[V any] []field[V]

func (o ordered[V]) get(name string) (V, bool) {
	for _, f := range o {
		if f.name == name {
			return f.value, true
		}
	}
	var zero V
	return zero, false
}

func (o *ordered[V]) set(name string, value V) {
	for i := range *o {
		if (*o)[i].name == name {
			(*o)[i].value = value
			return
		}
	}
	*o = append(*o, field[V]{name, value})
}

func (o *ordered[V]) remove(name string) {
	*o = slices.DeleteFunc(*o, func(f field[V]) bool { return f.name == name })
}

func (o ordered[V]) values() map[string]V {
	m := make(map[string]V, len(o))
	for _, f := range o {
		m[f.name] = f.value
	}
	return m
}

// detectionRecord is detected-pins.json as the source normalizes it when it reads the file
// (lib/pins.js:79-93): a private wire form, kept apart from Cache so that a null version, the
// timestamp and member order survive a rewrite.
type detectionRecord struct {
	// existing reports that a saved record object was read or a probe recorded one, so the record
	// carries cliVersion and updatedAt; a first catalog-only record has neither.
	existing bool
	// cliVersion is the saved JSON string, kept as its UTF-16 code units so that an unpaired surrogate
	// survives a rewrite, or JSON null for a saved version that is missing or not a string.
	cliVersion jsonx.WireValue
	updatedAt  float64
	pins       ordered[string]
	// detectedFor holds each pin's version the same way, null where the pin inherited a null cliVersion.
	detectedFor ordered[jsonx.WireValue]
	retired     ordered[[]string]
	catalogPins ordered[string]
}

// readDetected reads the detection record. A missing, malformed, null or non-object record, and one
// whose timestamp JavaScript's Number cannot convert, reads as no record.
func readDetected(stateDir string) (detectionRecord, error) {
	var rec detectionRecord
	data, found, err := readStateFile(paths.StateChildPath(stateDir, detectedFile))
	if err != nil || !found {
		return rec, err
	}
	saved, err := jsonx.DecodeWire(data)
	if err != nil || saved.Kind != '{' {
		return rec, nil
	}
	stamp, ok := numberInput(wireField(saved, "updatedAt"))
	if !ok {
		return rec, nil
	}
	rec.existing = true
	rec.cliVersion = jsonx.WireValue{Kind: 'n'}
	if version := wireField(saved, "cliVersion"); version.Kind == '"' {
		rec.cliVersion = version
	}
	// Number(saved.updatedAt) || 0: NaN and negative zero become zero.
	if rec.updatedAt = config.JSNumber(stamp); math.IsNaN(rec.updatedAt) || rec.updatedAt == 0 {
		rec.updatedAt = 0
	}
	savedPins, savedFor := wireField(saved, "pins"), wireField(saved, "detectedFor")
	savedRetired, savedCatalog := wireField(saved, "retired"), wireField(saved, "catalogPins")
	for _, a := range aliases() {
		value, _ := wireString(wireField(savedPins, a.name))
		if pin, ok := NormalizeDetected(a.name, value); ok {
			rec.pins.set(a.name, pin)
			version := rec.cliVersion
			if v := wireField(savedFor, a.name); v.Kind == '"' {
				version = v
			}
			rec.detectedFor.set(a.name, version)
		}
		// [].concat(saved.retired?.[alias] ?? []): an array contributes its elements, any other
		// non-null value itself.
		history := wireField(savedRetired, a.name)
		items := []jsonx.WireValue{history}
		switch history.Kind {
		case 0, 'n':
			items = nil
		case '[':
			items = history.Elements
		}
		list := []string{}
		for _, item := range items {
			value, _ := wireString(item)
			if pin, ok := NormalizeDetected(a.name, value); ok {
				list = append(list, pin)
			}
		}
		rec.retired.set(a.name, list)
		value, _ = wireString(wireField(savedCatalog, a.name))
		if pin, ok := NormalizeDetected(a.name, value); ok && a.accepts(pin) {
			rec.catalogPins.set(a.name, pin)
		}
	}
	return rec, nil
}

// cache returns the record as a Cache: a null version is the empty string.
func (r detectionRecord) cache() Cache {
	c := Cache{
		CLIVersion:  textOf(r.cliVersion),
		Detected:    r.pins.values(),
		DetectedFor: make(map[string]string, len(r.detectedFor)),
		CatalogPins: r.catalogPins.values(),
		Retired:     make(map[string][]string, len(r.retired)),
	}
	for _, f := range r.detectedFor {
		c.DetectedFor[f.name] = textOf(f.value)
	}
	for _, f := range r.retired {
		c.Retired[f.name] = slices.Clone(f.value)
	}
	return c
}

// record saves a newly detected pin for name, moving a different previous pin to the head of the
// alias's retired list (lib/pins.js:106-115).
func (r *detectionRecord) record(name, pin string, version jsonx.WireValue) {
	if previous, _ := r.pins.get(name); previous != "" && previous != pin {
		history, _ := r.retired.get(name)
		list := []string{previous}
		for _, old := range history {
			if old != previous {
				list = append(list, old)
			}
		}
		r.retired.set(name, list[:min(len(list), retiredLimit)])
	}
	r.pins.set(name, pin)
	r.detectedFor.set(name, version)
}

// encode returns the record's bytes as the source writes them: members in the order cliVersion,
// updatedAt, pins, detectedFor, retired, catalogPins, two-space indentation and one final LF.
func (r detectionRecord) encode() ([]byte, error) {
	var members []jsonx.Member
	if r.existing {
		members = append(members,
			wireMember("cliVersion", r.cliVersion),
			wireMember("updatedAt", jsonx.WireValue{Kind: '0', Number: r.updatedAt}))
	}
	members = append(members,
		wireMember("pins", wireObject(r.pins, wireText)),
		wireMember("detectedFor", wireObject(r.detectedFor, func(v jsonx.WireValue) jsonx.WireValue { return v })),
		wireMember("retired", wireObject(r.retired, func(list []string) jsonx.WireValue {
			array := jsonx.WireValue{Kind: '['}
			for _, pin := range list {
				array.Elements = append(array.Elements, wireText(pin))
			}
			return array
		})),
		wireMember("catalogPins", wireObject(r.catalogPins, wireText)))
	return jsonx.EncodeState(jsonx.WireValue{Kind: '{', Members: members})
}

// textOf returns the text of a JSON string value, or "" for any other value. An unpaired surrogate is
// kept as the three-byte form of its code point (as WTF-8 does), which no valid UTF-8 text contains, so
// two different saved values never give the same string and a detection is judged current only for the
// exact saved version.
func textOf(v jsonx.WireValue) string {
	if v.Kind != '"' {
		return ""
	}
	b := make([]byte, 0, len(v.Text))
	for i := 0; i < len(v.Text); i++ {
		u := rune(v.Text[i])
		if !utf16.IsSurrogate(u) {
			b = utf8.AppendRune(b, u)
			continue
		}
		if i+1 < len(v.Text) {
			if r := utf16.DecodeRune(u, rune(v.Text[i+1])); r != utf8.RuneError {
				b = utf8.AppendRune(b, r)
				i++
				continue
			}
		}
		b = append(b, 0xe0|byte(u>>12), 0x80|byte(u>>6)&0x3f, 0x80|byte(u)&0x3f)
	}
	return string(b)
}

func wireText(s string) jsonx.WireValue {
	return jsonx.WireValue{Kind: '"', Text: utf16.Encode([]rune(s))}
}

func wireMember(name string, value jsonx.WireValue) jsonx.Member {
	return jsonx.Member{Name: utf16.Encode([]rune(name)), Value: value}
}

func wireObject[V any](o ordered[V], encode func(V) jsonx.WireValue) jsonx.WireValue {
	obj := jsonx.WireValue{Kind: '{'}
	for _, f := range o {
		obj.Members = append(obj.Members, wireMember(f.name, encode(f.value)))
	}
	return obj
}

// wireField returns the last member called name of an object, as JSON.parse keeps the last
// duplicate, or the zero value (undefined) when obj is not an object or has no such member.
func wireField(obj jsonx.WireValue, name string) jsonx.WireValue {
	var found jsonx.WireValue
	if obj.Kind != '{' {
		return found
	}
	key := utf16.Encode([]rune(name))
	for _, m := range obj.Members {
		if slices.Equal(m.Name, key) {
			found = m.Value
		}
	}
	return found
}

// wireString returns the text of a string value. A string holding an unpaired surrogate, which no
// model ID or version this package keeps can contain, is refused like a value of another type.
func wireString(v jsonx.WireValue) (string, bool) {
	if v.Kind != '"' {
		return "", false
	}
	for i := 0; i < len(v.Text); i++ {
		if !utf16.IsSurrogate(rune(v.Text[i])) {
			continue
		}
		if i+1 == len(v.Text) || utf16.DecodeRune(rune(v.Text[i]), rune(v.Text[i+1])) == utf8.RuneError {
			return "", false
		}
		i++
	}
	return string(utf16.Decode(v.Text)), true
}

// numberInput converts a saved timestamp to config.JSNumber's decoded JSON types. ok is false where
// Number throws: an object, or an array holding one, whose toString member is not callable.
func numberInput(v jsonx.WireValue) (any, bool) {
	switch v.Kind {
	case '"':
		return string(utf16.Decode(v.Text)), true
	case '0':
		return v.Number, true
	case 't', 'f':
		return v.Kind == 't', true
	case '{':
		return map[string]any{}, wireField(v, "toString").Kind == 0
	case '[':
		a := make([]any, len(v.Elements))
		for i, el := range v.Elements {
			var ok bool
			if a[i], ok = numberInput(el); !ok {
				return nil, false
			}
		}
		return a, true
	case 0:
		// A missing member is undefined, whose Number is NaN.
		return math.NaN(), true
	default:
		return nil, true
	}
}

// executablePath resolves a command name without a path separator against the absolute entries of
// the PATH that environ gives, as the source's spawn searches the PATH of the environment it passes.
// The process's own PATH and its working directory are never searched. A name with a separator is
// used as given; an unresolved name gives "", which starts nothing.
func executablePath(name string, environ []string) string {
	if name == "" || strings.ContainsRune(name, '/') {
		return name
	}
	var path string
	for _, kv := range environ {
		if value, ok := strings.CutPrefix(kv, "PATH="); ok {
			path = value
		}
	}
	for _, dir := range filepath.SplitList(path) {
		if !filepath.IsAbs(dir) {
			continue
		}
		candidate := filepath.Join(dir, name)
		if info, err := os.Stat(candidate); err == nil && info.Mode().IsRegular() && info.Mode().Perm()&0o111 != 0 {
			return candidate
		}
	}
	return ""
}

// probeEnviron builds an alias probe's environment from environ alone (lib/pins.js:235-258): the
// credentials, base URLs and default models are removed whatever their letter case, the four traffic
// controls are set to 1, the base URL names the probe endpoint, and both proxy-bypass spellings list
// the nonempty previous NO_PROXY and no_proxy followed by the loopback hosts. A later entry for a name
// replaces an earlier one.
func probeEnviron(environ []string, endpoint string) []string {
	excluded := []string{
		"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_BASE_URL",
		"ANTHROPIC_DEFAULT_FABLE_MODEL", "ANTHROPIC_DEFAULT_OPUS_MODEL", "ANTHROPIC_DEFAULT_SONNET_MODEL",
		"CLAUDE_CODE_OAUTH_TOKEN",
	}
	upper := cases.Upper(language.Und)
	var env ordered[string]
	for _, kv := range environ {
		name, value, ok := strings.Cut(kv, "=")
		if !ok || name == "" || slices.Contains(excluded, upper.String(name)) {
			continue
		}
		env.set(name, value)
	}
	var bypass []string
	for _, name := range []string{"NO_PROXY", "no_proxy"} {
		if value, _ := env.get(name); value != "" {
			bypass = append(bypass, value)
		}
	}
	localBypass := strings.Join(append(bypass, "127.0.0.1", "localhost"), ",")
	for _, name := range []string{"CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "DISABLE_AUTOUPDATER", "DISABLE_TELEMETRY", "DISABLE_ERROR_REPORTING"} {
		env.set(name, "1")
	}
	env.set("ANTHROPIC_BASE_URL", endpoint)
	env.set("NO_PROXY", localBypass)
	env.set("no_proxy", localBypass)
	out := make([]string, 0, len(env))
	for _, f := range env {
		out = append(out, f.name+"="+f.value)
	}
	return out
}

// probeCommand is one Claude CLI invocation. An empty stdin gives the child the null device; any other
// stdin is the child's whole standard input, followed by its end.
type probeCommand struct {
	path      string
	args, env []string
	stdin     string
	timeout   time.Duration
}

// probeVersion returns the trimmed combined output of executable --version when it exits 0 within
// timeout, or "" (lib/pins.js:216-230). It inherits environ unchanged and reads no standard input.
func probeVersion(ctx context.Context, executable string, environ []string, timeout time.Duration) string {
	out := &probeOutput{}
	if !runProbe(ctx, probeCommand{path: executable, args: []string{"--version"}, env: environ, timeout: timeout}, out) {
		return ""
	}
	return config.JSTrim(out.text())
}

// probeAliases probes every alias at once and returns, at its index, the pin each detected or "".
// It returns after every probe has ended and its child was reaped.
func probeAliases(ctx context.Context, executable string, environ, names []string, timeout time.Duration) []string {
	found := make([]string, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Go(func() {
			out := &probeOutput{alias: name}
			c := probeCommand{
				path:    executable,
				args:    []string{"--bare", "--no-session-persistence", "--model", name, "-p", "--output-format", "stream-json", "--verbose"},
				env:     environ,
				stdin:   "/model " + name + "\n",
				timeout: timeout,
			}
			if runProbe(ctx, c, out) {
				found[i] = out.detected
			}
		})
	}
	wg.Wait()
	return found
}

// probeOutput consumes a probe's combined output. Its pending text, the output not yet ended by a line
// feed (all output for the version probe, which has no alias), may not exceed maxPendingUnits UTF-16
// code units counted after each read, before that read's lines are taken (lib/pins.js:277-294).
// Complete lines, LF or CRLF terminated, are parsed as stream-json events; the last valid system init
// event naming a model of the alias is the detection. finish counts a trailing incomplete UTF-8
// sequence at the end of output as the one replacement character it decodes to. Raw alias-event output
// is never logged or kept beyond the probe.
type probeOutput struct {
	alias   string
	pending []byte
	// counted is how many bytes of pending have been counted in units; an incomplete UTF-8 sequence
	// at the end of pending is counted once the read that completes it arrives.
	counted  int
	units    int
	detected string
}

// write takes one read of output and reports false once the pending text exceeds the bound; nothing
// after that is used.
func (o *probeOutput) write(chunk []byte) bool {
	o.pending = append(o.pending, chunk...)
	for o.counted < len(o.pending) && utf8.FullRune(o.pending[o.counted:]) {
		r, size := utf8.DecodeRune(o.pending[o.counted:])
		o.units += utf16.RuneLen(r)
		o.counted += size
	}
	if o.units > maxPendingUnits {
		return false
	}
	if o.alias == "" {
		return true
	}
	for {
		end := bytes.IndexByte(o.pending, '\n')
		if end < 0 {
			return true
		}
		line := o.pending[:end]
		for _, r := range string(o.pending[:end+1]) {
			o.units -= utf16.RuneLen(r)
		}
		o.counted -= end + 1
		o.pending = o.pending[end+1:]
		o.parse(bytes.TrimSuffix(line, []byte{'\r'}))
	}
}

// finish applies the bound at the end of output, where a trailing incomplete UTF-8 sequence decodes to
// one U+FFFD, and reports false when the pending text then exceeds it. The unterminated text is never
// parsed.
func (o *probeOutput) finish() bool {
	if o.counted < len(o.pending) {
		o.units++
		o.counted = len(o.pending)
	}
	return o.units <= maxPendingUnits
}

// parse records the model of a system init event when it is a pin of the alias.
func (o *probeOutput) parse(line []byte) {
	event, err := jsonx.DecodeWire(line)
	if err != nil {
		return
	}
	if kind, _ := wireString(wireField(event, "type")); kind != "system" {
		return
	}
	if subtype, _ := wireString(wireField(event, "subtype")); subtype != "init" {
		return
	}
	model, _ := wireString(wireField(event, "model"))
	if pin, ok := NormalizeDetected(o.alias, model); ok {
		o.detected = pin
	}
}

// text returns the pending text decoded as Node decodes UTF-8.
func (o *probeOutput) text() string {
	decoded, err := unicode.UTF8.NewDecoder().Bytes(o.pending)
	if err != nil {
		return ""
	}
	return string(decoded)
}

// probeEndpoint is the one loopback listener the alias probes are pointed at, bound to an ephemeral
// port (lib/pins.js:197-206). Once a request's line and headers are read it answers HEAD with 204 and
// every other method with 404, both with an empty body, without reading a request body, then closes the
// connection. close stops it and joins every goroutine it started.
type probeEndpoint struct {
	listener net.Listener
	url      string
	served   sync.WaitGroup
	mu       sync.Mutex
	conns    map[net.Conn]struct{}
	closed   bool
}

func listenProbeEndpoint(ctx context.Context) (*probeEndpoint, error) {
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	e := &probeEndpoint{listener: listener, url: "http://" + listener.Addr().String(), conns: map[net.Conn]struct{}{}}
	e.served.Go(e.accept)
	return e, nil
}

func (e *probeEndpoint) accept() {
	var delay time.Duration
	for {
		conn, err := e.listener.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			// A transient failure such as a descriptor shortage is retried after a short pause;
			// close ends the loop within one pause.
			delay = min(max(2*delay, 5*time.Millisecond), 50*time.Millisecond)
			time.Sleep(delay)
			continue
		}
		delay = 0
		e.mu.Lock()
		closed := e.closed
		if !closed {
			e.conns[conn] = struct{}{}
		}
		e.mu.Unlock()
		if closed {
			_ = conn.Close()
			return
		}
		e.served.Go(func() { e.answer(conn) })
	}
}

func (e *probeEndpoint) answer(conn net.Conn) {
	defer func() {
		e.mu.Lock()
		delete(e.conns, conn)
		e.mu.Unlock()
		_ = conn.Close()
	}()
	_ = conn.SetDeadline(time.Now().Add(probeConnLimit))
	req, err := http.ReadRequest(bufio.NewReader(io.LimitReader(conn, maxProbeRequestBytes)))
	if err != nil {
		return
	}
	// The answer is final and empty, so it is written as soon as the method is known, without reading
	// a body first: a client waiting on Expect: 100-continue gets it too.
	response := "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
	if req.Method == http.MethodHead {
		response = "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n"
	}
	_, _ = io.WriteString(conn, response)
}

// close closes the listener and every open connection, then waits for the accept loop and every
// connection's goroutine to return.
func (e *probeEndpoint) close() {
	e.mu.Lock()
	e.closed = true
	conns := make([]net.Conn, 0, len(e.conns))
	for conn := range e.conns {
		conns = append(conns, conn)
	}
	e.mu.Unlock()
	_ = e.listener.Close()
	for _, conn := range conns {
		_ = conn.Close()
	}
	e.served.Wait()
}
