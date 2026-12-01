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

package modeldata

import (
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"slices"
	"strings"
	"syscall"
	"unicode/utf16"
	"unicode/utf8"

	"golang.org/x/text/cases"
	"golang.org/x/text/language"

	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
)

// maxInputBytes bounds the catalog file Read accepts.
const maxInputBytes = 16 << 20

// emptyObject is the catalog object returned for a missing file or for content that is not a catalog.
const emptyObject = `{"data":[],"updatedAt":0}`

// Read returns the normalized native catalog object and update timestamp, or a regular-file I/O error.
// A missing file or invalid catalog content gives the empty snapshot and no error; any other failure to
// open, stat, read or close the file, a file that is not regular, and a file larger than 16 MiB give a nil object,
// zero and the error.
func Read(path string) (jsontext.Value, float64, error) {
	return read(path, true)
}

// ReadSnapshot returns the normalized native catalog object and update timestamp the way the worker has
// always read its saved catalog: with no size limit, ignoring a failed close after a successful read, and,
// outside unix, refusing a path that is not a regular file before opening it without O_NONBLOCK. A missing
// file or invalid content gives the empty snapshot and no error; any other failure to open, stat or read
// the file and a file that is not regular give a nil object, zero and the error.
func ReadSnapshot(path string) (jsontext.Value, float64, error) {
	return read(path, false)
}

// read opens path once, following symlinks, checks that the opened handle is a regular file and reads
// that handle; the path is never opened again. bounded selects Read's policy: at most maxInputBytes are
// accepted and a failed close after a successful read is the error.
func read(path string, bounded bool) (jsontext.Value, float64, error) {
	empty := jsontext.Value(emptyObject)
	var f *os.File
	var err error
	if bounded {
		// O_NONBLOCK keeps the open from waiting for a writer when the path names a FIFO; Windows does not
		// interpret the flag.
		f, err = openInput(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	} else {
		f, err = openSnapshot(path)
	}
	if errors.Is(err, fs.ErrNotExist) {
		return empty, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	// The deferred close runs only on a return that already carries an I/O error, which stays the one
	// returned; once the read has succeeded the handle is closed below.
	closed := false
	defer func() {
		if !closed {
			_ = f.Close()
		}
	}()
	info, err := f.Stat()
	if err != nil {
		return nil, 0, err
	}
	if !info.Mode().IsRegular() {
		return nil, 0, errors.New("modeldata: not a regular file")
	}
	var src io.Reader = f
	if bounded {
		// At most maxInputBytes are accepted; one byte more is read only to detect a larger file, which
		// is an error reported before any parsing.
		src = io.LimitReader(f, maxInputBytes+1)
	}
	data, err := io.ReadAll(src)
	if err != nil {
		return nil, 0, err
	}
	if bounded && len(data) > maxInputBytes {
		return nil, 0, fmt.Errorf("modeldata: catalog larger than %d bytes", maxInputBytes)
	}
	closed = true
	// Read reports a failed close; the worker's snapshot read has always ignored one once the content
	// was read.
	if err := f.Close(); err != nil && bounded {
		return nil, 0, err
	}
	return normalize(data)
}

// normalize decodes catalog content into the stored object and its timestamp. Content that does not
// decode, has no data array or has a timestamp without a primitive conversion gives the empty snapshot.
func normalize(data []byte) (jsontext.Value, float64, error) {
	empty := jsontext.Value(emptyObject)
	obj, err := jsonx.DecodeWire(data)
	if err != nil {
		return empty, 0, nil
	}
	rows, err := ValidRows(field(obj, "data"))
	if err != nil {
		return empty, 0, nil
	}
	stamp, ok := numberInput(field(obj, "updatedAt"))
	if !ok {
		return empty, 0, nil
	}
	n := config.JSNumber(stamp)
	if math.IsNaN(n) || n == 0 {
		n = 0
	}
	obj.Members = append(obj.Members, member("data", rows), member("updatedAt", jsonx.WireValue{Kind: '0', Number: n}))
	encoded, err := jsonx.EncodeWire(obj)
	if err != nil {
		return empty, 0, nil
	}
	return encoded, n, nil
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

// idString returns the text of a string value, refusing one with an unpaired surrogate.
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

// ValidRows keeps, in order, the rows whose id is a lowercase Claude ID and whose display_name is a
// string. A value that is not an array is an error whose text carries none of the input.
func ValidRows(rows jsonx.WireValue) (jsonx.WireValue, error) {
	if rows.Kind != '[' {
		return jsonx.WireValue{}, errors.New("invalid catalog data")
	}
	rows.Elements = slices.DeleteFunc(rows.Elements, func(row jsonx.WireValue) bool {
		id, ok := idString(field(row, "id"))
		rest, prefixed := strings.CutPrefix(id, "claude-")
		if !ok || !prefixed || rest == "" || field(row, "display_name").Kind != '"' {
			return true
		}
		return strings.ContainsFunc(rest, func(r rune) bool {
			return (r < 'a' || r > 'z') && (r < '0' || r > '9') && !strings.ContainsRune("._-", r)
		})
	})
	return rows, nil
}

// numberInput converts only the timestamp to config.JSNumber's decoded JSON types.
// A JSON object that shadows toString has no callable primitive conversion.
func numberInput(v jsonx.WireValue) (any, bool) {
	switch v.Kind {
	case '"':
		return string(utf16.Decode(v.Text)), true
	case '0':
		return v.Number, true
	case 't', 'f':
		return v.Kind == 't', true
	case '{':
		return map[string]any{}, field(v, "toString").Kind == 0
	case '[':
		a := make([]any, len(v.Elements))
		for i, el := range v.Elements {
			var ok bool
			if a[i], ok = numberInput(el); !ok {
				return nil, false
			}
		}
		return a, true
	default:
		return nil, true
	}
}

// Version contains the lowercased family and numeric fields of a concrete model ID.
type Version struct {
	Family       string
	Major, Minor float64
}

// ParseVersion parses a canonical pin, treating an omitted minor as zero.
func ParseVersion(id string) (Version, bool) {
	if !utf8.ValidString(id) {
		return Version{}, false
	}
	rest, ok := strings.CutPrefix(strings.TrimSuffix(id, "[1m]"), "claude-")
	family, fields, hasMajor := strings.Cut(rest, "-")
	if !ok || !hasMajor {
		return Version{}, false
	}
	major, minor, hasMinor := strings.Cut(fields, "-")
	// Longer decimal integers stringify in exponential notation, so none round-trip.
	if len(major) > 21 || len(minor) > 21 || strings.ContainsRune(minor, '-') {
		return Version{}, false
	}
	if !hasMinor {
		minor = "0"
	}
	v := Version{Family: cases.Lower(language.Und).String(family), Major: config.JSParseInt(major, 10), Minor: config.JSParseInt(minor, 10)}
	if numberText(v.Major) != major || numberText(v.Minor) != minor {
		return Version{}, false
	}
	return v, true
}

func numberText(n float64) string {
	if math.IsNaN(n) {
		return "NaN"
	}
	if math.IsInf(n, 1) {
		return "Infinity"
	}
	return string(jsontext.AppendFloat(nil, n, 64))
}

// Compare returns the sign of a version difference for comparable IDs.
// It returns false for invalid IDs and for IDs of different families. Unicode lowercasing uses
// bounded context: for long families or runs of combining marks after a capital sigma, spellings
// JavaScript equates may compare as unrelated. When the majors are equal or their difference is NaN
// and the minor difference is NaN, the result is NaN and true.
func Compare(first, second string) (float64, bool) {
	a, ok := ParseVersion(first)
	b, valid := ParseVersion(second)
	if !ok || !valid || a.Family != b.Family {
		return 0, false
	}
	diff := a.Major - b.Major
	if diff == 0 || math.IsNaN(diff) {
		diff = a.Minor - b.Minor
	}
	if diff == 0 || math.IsNaN(diff) {
		return diff, true
	}
	return math.Copysign(1, diff), true
}

// DisplayName formats a concrete model number, retaining an explicit zero minor.
// An ID that does not parse or has an empty family is returned unchanged.
func DisplayName(id string) string {
	v, ok := ParseVersion(id)
	if !ok || v.Family == "" {
		return id
	}
	r, size := utf8.DecodeRuneInString(v.Family)
	family := v.Family
	// JavaScript indexes the first UTF-16 unit, not the first code point.
	if r <= 0xffff {
		family = cases.Upper(language.Und).String(family[:size]) + family[size:]
	}
	name := family + " " + numberText(v.Major)
	if strings.Count(id, "-") == 3 {
		name += "." + numberText(v.Minor)
	}
	return name
}
