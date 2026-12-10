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

package catalog

import (
	"cmp"
	"context"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/zchee/claude-model-gateway/internal/atomicfile"
	gwcatalog "github.com/zchee/claude-model-gateway/internal/catalog"
	"github.com/zchee/claude-model-gateway/internal/jsdate"
	"github.com/zchee/claude-model-gateway/internal/jsonx"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

const (
	catalogSchemaVersion = 4
	catalogFileName      = "catalog.json"
	catalogStaleMS       = 300_000
	maxCatalogBytes      = 16 << 20
)

type storedCatalog struct {
	wire      jsonx.WireValue
	updatedAt string
	stale     bool
}

// readStoredCatalog loads catalog.json for pre-refresh inspection; missing, unreadable, oversized,
// non-regular, or unparseable catalogs are treated as absent so Run may attempt a refresh.
func readStoredCatalog(path string, now time.Time) *storedCatalog {
	if path == "" {
		return nil
	}
	data, err := readRegularBounded(path, maxCatalogBytes)
	if err != nil {
		return nil
	}
	wire, err := jsonx.DecodeWire(data)
	if err != nil || wire.Kind != '{' {
		return nil
	}
	updatedAt, _ := wireString(wireField(wire, "updatedAt"))
	return &storedCatalog{
		wire:      wire,
		updatedAt: updatedAt,
		stale:     isCatalogStale(updatedAt, now),
	}
}

func isCatalogStale(updatedAt string, now time.Time) bool {
	if updatedAt == "" {
		return true
	}
	parsedMS, ok := jsdate.Parse(updatedAt)
	if !ok {
		return false
	}
	return now.UnixMilli()-parsedMS > catalogStaleMS
}

// publishCatalog acquires the state directory catalog lock, re-reads any existing catalog.json,
// rejects future schemas (> 4), merges strict subset updates while preserving stored rows and
// truthy missing providers, enforces the 16 MiB formatted size bound, and writes catalog.json
// atomically at mode 0600.
func publishCatalog(ctx context.Context, stateDir string, built gwcatalog.Catalog, logOut io.Writer) (jsontext.Value, error) {
	compactBuilt, err := json.Marshal(built)
	if err != nil {
		return nil, err
	}
	catWire, err := jsonx.DecodeWire(compactBuilt)
	if err != nil {
		return nil, err
	}

	dir, lockFile, err := acquireCatalogLock(ctx, stateDir)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = lockFile.Close()
		_ = dir.Close()
	}()

	catalogPath := paths.StateChildPath(stateDir, catalogFileName)
	existing, hasExisting, err := readExistingLocked(dir, catalogPath)
	if err != nil {
		return nil, err
	}
	if hasExisting {
		if version, ok := documentSchemaVersion(existing); ok && version > catalogSchemaVersion {
			return nil, fmt.Errorf("refusing to overwrite catalog schema %d at %s; this gateway supports schema %d, upgrade required", version, catalogPath, catalogSchemaVersion)
		}
		catWire = mergeSubsetCatalog(existing, catWire, logOut)
	}

	pretty, err := jsonx.EncodeState(catWire)
	if err != nil {
		return nil, err
	}
	if len(pretty) > maxCatalogBytes {
		err := fmt.Errorf("catalog exceeds %d-byte limit (%d bytes)", maxCatalogBytes, len(pretty))
		_, _ = fmt.Fprintf(logOut, "catalog: could not replace %s (%s); the models list stays at its previous contents\n", catalogPath, err)
		return nil, err
	}
	if err := dir.WriteFile(catalogFileName, pretty, 0o600); err != nil {
		_, _ = fmt.Fprintf(logOut, "catalog: could not replace %s (%s); the models list stays at its previous contents\n", catalogPath, err)
		return nil, err
	}
	compact, err := jsonx.EncodeWire(catWire)
	if err != nil {
		return nil, err
	}
	return jsontext.Value(compact), nil
}

func readExistingLocked(dir *atomicfile.Dir, path string) (jsonx.WireValue, bool, error) {
	f, err := dir.OpenRegular(catalogFileName)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return jsonx.WireValue{}, false, nil
		}
		return jsonx.WireValue{}, false, err
	}
	defer func() { _ = f.Close() }()
	data, err := readVerifiedRegularFile(f, path, maxCatalogBytes)
	if err != nil {
		return jsonx.WireValue{}, false, err
	}
	wire, err := jsonx.DecodeWire(data)
	if err != nil || wire.Kind != '{' {
		return jsonx.WireValue{}, false, nil
	}
	return wire, true, nil
}

func documentSchemaVersion(doc jsonx.WireValue) (int, bool) {
	if doc.Kind != '{' {
		return 0, false
	}
	v := wireField(doc, "schemaVersion")
	if v.Kind == 0 || v.Kind == 'n' {
		v = wireField(doc, "schema")
	}
	if v.Kind != '0' || math.IsNaN(v.Number) || math.IsInf(v.Number, 0) || math.Trunc(v.Number) != v.Number || v.Number <= 0 {
		return 0, false
	}
	return int(v.Number), true
}

func mergeSubsetCatalog(existing, next jsonx.WireValue, logOut io.Writer) jsonx.WireValue {
	version, ok := documentSchemaVersion(existing)
	if !ok || version != catalogSchemaVersion {
		return next
	}
	existingModels := wireField(existing, "models")
	nextModels := wireField(next, "models")
	if existingModels.Kind != '[' || nextModels.Kind != '[' {
		return next
	}

	existingIDs := make(map[string]struct{}, len(existingModels.Elements))
	for _, row := range existingModels.Elements {
		if row.Kind != '{' {
			continue
		}
		if id, ok := wireString(wireField(row, "id")); ok {
			existingIDs[id] = struct{}{}
		}
	}
	nextIDs := make(map[string]struct{}, len(nextModels.Elements))
	for _, row := range nextModels.Elements {
		if row.Kind != '{' {
			continue
		}
		if id, ok := wireString(wireField(row, "id")); ok {
			nextIDs[id] = struct{}{}
		}
	}

	if len(nextIDs) >= len(existingIDs) {
		return next
	}
	for id := range nextIDs {
		if _, ok := existingIDs[id]; !ok {
			return next
		}
	}

	preserved := make([]jsonx.WireValue, 0)
	preservedIDs := make([]string, 0)
	for _, row := range existingModels.Elements {
		if row.Kind != '{' {
			continue
		}
		id, ok := wireString(wireField(row, "id"))
		if !ok {
			continue
		}
		if _, inNext := nextIDs[id]; !inNext {
			preserved = append(preserved, row)
			preservedIDs = append(preservedIDs, id)
		}
	}
	if len(preserved) == 0 {
		return next
	}

	mergedModels := jsonx.WireValue{
		Kind:     '[',
		Elements: append(slices.Clone(nextModels.Elements), preserved...),
	}
	existingProviders := wireField(existing, "providers")
	mergedProviders := wireField(next, "providers")
	if mergedProviders.Kind != '{' {
		mergedProviders = jsonx.WireValue{Kind: '{'}
	} else {
		mergedProviders.Members = slices.Clone(mergedProviders.Members)
	}
	if existingProviders.Kind == '{' {
		for _, row := range preserved {
			prov, ok := wireString(wireField(row, "provider"))
			if !ok {
				continue
			}
			cur := wireField(mergedProviders, prov)
			if isTruthyWire(cur) {
				continue
			}
			prev := wireField(existingProviders, prov)
			if isTruthyWire(prev) {
				setWireMember(&mergedProviders, prov, prev)
			}
		}
	}
	orderJSObjectMembers(&mergedProviders)

	codexReadiness := wireField(mergedProviders, "codex")
	if codexReadiness.Kind == 0 {
		codexReadiness = jsonx.WireValue{Kind: 'n'}
	}

	setWireMember(&next, "models", mergedModels)
	setWireMember(&next, "providers", mergedProviders)
	setWireMember(&next, "codexReadiness", codexReadiness)

	_, _ = fmt.Fprintf(logOut, "catalog: preserved %s from a subset write\n", strings.Join(preservedIDs, ", "))
	return next
}

func isTruthyWire(v jsonx.WireValue) bool {
	switch v.Kind {
	case 0, 'n', 'f':
		return false
	case '0':
		return v.Number != 0 && !math.IsNaN(v.Number)
	case '"':
		return len(v.Text) > 0
	default:
		return true
	}
}

func wireField(obj jsonx.WireValue, name string) jsonx.WireValue {
	if obj.Kind != '{' {
		return jsonx.WireValue{}
	}
	key := utf16.Encode([]rune(name))
	for _, m := range obj.Members {
		if slices.Equal(m.Name, key) {
			return m.Value
		}
	}
	return jsonx.WireValue{}
}

func wireString(v jsonx.WireValue) (string, bool) {
	if v.Kind != '"' {
		return "", false
	}
	for i := 0; i < len(v.Text); i++ {
		u := rune(v.Text[i])
		if !utf16.IsSurrogate(u) {
			continue
		}
		i++
		if i == len(v.Text) || utf16.DecodeRune(u, rune(v.Text[i])) == utf8.RuneError {
			return "", false
		}
	}
	return string(utf16.Decode(v.Text)), true
}

func setWireMember(obj *jsonx.WireValue, name string, val jsonx.WireValue) {
	key := utf16.Encode([]rune(name))
	for i := range obj.Members {
		if slices.Equal(obj.Members[i].Name, key) {
			obj.Members[i].Value = val
			return
		}
	}
	obj.Members = append(obj.Members, jsonx.Member{Name: key, Value: val})
}

func orderJSObjectMembers(obj *jsonx.WireValue) {
	if obj.Kind != '{' || len(obj.Members) <= 1 {
		return
	}
	type indexed struct {
		idx uint32
		m   jsonx.Member
	}
	var indices []indexed
	var others []jsonx.Member
	for _, m := range obj.Members {
		if idx, ok := jsArrayIndex(string(utf16.Decode(m.Name))); ok {
			indices = append(indices, indexed{idx: idx, m: m})
		} else {
			others = append(others, m)
		}
	}
	if len(indices) == 0 {
		return
	}
	slices.SortFunc(indices, func(a, b indexed) int { return cmp.Compare(a.idx, b.idx) })
	out := make([]jsonx.Member, 0, len(obj.Members))
	for _, item := range indices {
		out = append(out, item.m)
	}
	out = append(out, others...)
	obj.Members = out
}

func jsArrayIndex(name string) (uint32, bool) {
	if name == "" || (len(name) > 1 && name[0] == '0') {
		return 0, false
	}
	v, err := strconv.ParseUint(name, 10, 32)
	if err != nil || v >= math.MaxUint32 {
		return 0, false
	}
	return uint32(v), true
}

func formatCatalogBytes(wire jsonx.WireValue, compact bool) ([]byte, error) {
	if compact {
		out, err := jsonx.EncodeWire(wire)
		if err != nil {
			return nil, err
		}
		return append(out, '\n'), nil
	}
	return jsonx.EncodeState(wire)
}
