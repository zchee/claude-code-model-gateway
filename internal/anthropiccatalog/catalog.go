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

// Package anthropiccatalog persists upstream catalog snapshots and merges picker rows.
package anthropiccatalog

import (
	"cmp"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"io/fs"
	"path/filepath"
	"slices"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/zchee/claude-code-model-gateway/internal/anthropiccatalog/modeldata"
	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/policy"
)

// Snapshot holds the normalized catalog in member order and its numeric update time.
// UpdatedAt is in milliseconds and may be infinite even though JSON serializes it as null.
type Snapshot struct {
	Object    jsontext.Value
	UpdatedAt float64
}

// Fresh reports whether the supplied time is less than one hour after the last update.
func (s Snapshot) Fresh(at time.Time) bool {
	return float64(at.UnixMilli())-s.UpdatedAt < float64(time.Hour.Milliseconds())
}

func member(name string, value jsonx.WireValue) jsonx.Member {
	return jsonx.Member{Name: utf16.Encode([]rune(name)), Value: value}
}

func field(obj jsonx.WireValue, name string) jsonx.WireValue {
	key := utf16.Encode([]rune(name))
	for _, m := range obj.Members {
		if slices.Equal(m.Name, key) {
			return m.Value
		}
	}
	return jsonx.WireValue{}
}

func text(s string) jsonx.WireValue    { return jsonx.WireValue{Kind: '"', Text: utf16.Encode([]rune(s))} }
func number(n float64) jsonx.WireValue { return jsonx.WireValue{Kind: '0', Number: n} }

func idString(v jsonx.WireValue) (string, bool) {
	if v.Kind != '"' {
		return "", false
	}
	for i := 0; i < len(v.Text); i++ {
		u := rune(v.Text[i])
		if !utf16.IsSurrogate(u) {
			continue
		}
		i++
		if i == len(v.Text) || utf16.DecodeRune(u, rune(v.Text[i])) == '�' {
			return "", false
		}
	}
	return string(utf16.Decode(v.Text)), true
}

// Read returns a normalized cache object, retaining unknown fields and their ordering.
// A missing, non-regular or malformed cache supplies empty data and a zero update time.
func Read(path string) Snapshot {
	// The saved catalog has no size limit and is read the worker's way, not through the strict
	// modeldata.Read.
	obj, updatedAt, err := modeldata.ReadSnapshot(path)
	if err != nil {
		return Snapshot{Object: jsontext.Value(`{"data":[],"updatedAt":0}`)}
	}
	return Snapshot{Object: obj, UpdatedAt: updatedAt}
}

// WriteSuccess stores valid upstream rows with the supplied refresh time and clears old errors.
func WriteSuccess(path string, rows jsontext.Value, at time.Time) error {
	v, err := jsonx.DecodeWire(rows)
	if err != nil {
		return errors.New("invalid catalog data")
	}
	v, err = modeldata.ValidRows(v)
	if err != nil {
		return err
	}
	return write(path, jsonx.WireValue{Kind: '{', Members: []jsonx.Member{member("data", v), member("updatedAt", number(float64(at.UnixMilli()))), member("error", jsonx.WireValue{Kind: 'n'})}})
}

// WriteFailure records the failed attempt against the snapshot that triggered the refresh.
// The caller must supply only classified, payload-free text in message.
func WriteFailure(path string, snapshot Snapshot, message string, at time.Time) error {
	obj, err := jsonx.DecodeWire(snapshot.Object)
	if err != nil || obj.Kind != '{' {
		return errors.New("invalid catalog snapshot")
	}
	obj.Members = append(obj.Members, member("error", text(message)), member("attemptedAt", number(float64(at.UnixMilli()))))
	return write(path, obj)
}

func write(path string, obj jsonx.WireValue) error {
	data, err := jsonx.EncodeState(obj)
	if err != nil {
		return err
	}
	parent, name := filepath.Split(path)
	parent = cmp.Or(parent, ".")
	dir, err := atomicfile.OpenDir(parent)
	if errors.Is(err, fs.ErrNotExist) {
		// No reader can watch a directory that does not exist yet, so the write that creates it
		// also creates its staging subdirectory. In an existing directory the cache creates that
		// subdirectory when it starts, and a write never does. The write keeps the handle it
		// prepared, so no later lookup of parent can redirect it.
		dir, err = atomicfile.OpenDirCreateStaging(parent, 0o777)
	}
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	// The catalog is a cache the next refresh fetches again, so it is not synced. It is staged out
	// of the view of a directory watcher and renamed into place, so a reader woken by the change
	// finds the new content.
	return dir.WriteFile(name, data, 0o600, atomicfile.SkipSync(), atomicfile.PrivateStaging())
}

// WithCached puts the advertised cached rows before models, which lose on an ID collision.
func WithCached(models, cachedRows jsontext.Value, resolver policy.Resolver) jsontext.Value {
	return merge(models, cachedRows, "id", func(row jsonx.WireValue) (jsonx.WireValue, string, bool) {
		id, ok := idString(field(row, "id"))
		if !ok {
			return jsonx.WireValue{}, "", false
		}
		id = resolver.ClientID(id)
		row.Members = append(row.Members, member("id", text(id)))
		return row, id, true
	})
}

// WithPrevious prepends relabelled older server rows, replacing any models with those IDs.
// Server rows are the entries of Claude Code's additionalModelOptionsCache array.
func WithPrevious(models, serverRows jsontext.Value, currentPins map[string]string) jsontext.Value {
	return merge(models, serverRows, "value", func(row jsonx.WireValue) (jsonx.WireValue, string, bool) {
		id, ok := idString(field(row, "value"))
		if !ok {
			return jsonx.WireValue{}, "", false
		}
		v, ok := modeldata.ParseVersion(id)
		if !ok {
			return jsonx.WireValue{}, "", false
		}
		if sign, _ := modeldata.Compare(id, currentPins[v.Family]); sign != -1 {
			return jsonx.WireValue{}, "", false
		}
		return jsonx.WireValue{Kind: '{', Members: []jsonx.Member{member("id", text(id)), member("display_name", text(modeldata.DisplayName(id)+" (previous)"))}}, id, true
	})
}

// Wire decoding preserves escaped surrogates but replaces invalid UTF-8. When the
// document contains invalid bytes, check the winning identifier token before decoding.
func decodeRows(raw jsontext.Value, key string) jsonx.WireValue {
	if utf8.Valid(raw) {
		v, _ := jsonx.DecodeWire(raw)
		return v
	}
	opts := json.JoinOptions(jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true))
	var entries []jsontext.Value
	if err := json.Unmarshal(raw, &entries, opts); err != nil {
		return jsonx.WireValue{}
	}
	rows := jsonx.WireValue{Kind: '[', Elements: make([]jsonx.WireValue, 0, len(entries))}
	for _, entry := range entries {
		if entry.Kind() == '{' && !utf8.Valid(entry) {
			var fields struct {
				ID    jsontext.Value `json:"id"`
				Value jsontext.Value `json:"value"`
			}
			if err := json.Unmarshal(entry, &fields, opts); err != nil {
				continue
			}
			id := fields.ID
			if key == "value" {
				id = fields.Value
			}
			if id.Kind() == '"' && !utf8.Valid(id) {
				continue
			}
		}
		if row, err := jsonx.DecodeWire(entry); err == nil {
			rows.Elements = append(rows.Elements, row)
		}
	}
	return rows
}

func merge(models, preferred jsontext.Value, preferredKey string, advertise func(jsonx.WireValue) (jsonx.WireValue, string, bool)) jsontext.Value {
	first := decodeRows(preferred, preferredKey)
	rest := decodeRows(models, "id")
	result := jsonx.WireValue{Kind: '[', Elements: make([]jsonx.WireValue, 0, len(first.Elements)+len(rest.Elements))}
	ids := make(map[string]bool, len(first.Elements))
	for _, row := range first.Elements {
		if r, id, ok := advertise(row); ok {
			result.Elements = append(result.Elements, r)
			ids[id] = true
		}
	}
	for _, row := range rest.Elements {
		v := field(row, "id")
		if v.Kind == '"' {
			if id, ok := idString(v); !ok || ids[id] {
				continue
			}
		}
		result.Elements = append(result.Elements, row)
	}
	encoded, _ := jsonx.EncodeWire(result)
	return encoded
}
