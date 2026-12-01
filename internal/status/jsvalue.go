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

package status

import (
	"encoding/json/jsontext"
	"errors"
	"math"
	"unicode/utf16"

	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
)

// member returns the value of the member named name of an object document, or the zero WireValue, which stands for
// an absent member, when there is none. The decoder has already kept the last value of a repeated name, as
// JSON.parse does. A document that is not an object has no members.
func member(doc jsonx.WireValue, name string) jsonx.WireValue {
	if doc.Kind != '{' {
		return jsonx.WireValue{}
	}
	for _, m := range doc.Members {
		if string(utf16.Decode(m.Name)) == name {
			return m.Value
		}
	}
	return jsonx.WireValue{}
}

// truthy reports whether JavaScript judges a parsed JSON value truthy; an absent value is not.
func truthy(v jsonx.WireValue) bool {
	switch v.Kind {
	case 't', '[', '{':
		return true
	case '0':
		return v.Number != 0 && !math.IsNaN(v.Number)
	case '"':
		return len(v.Text) != 0
	}
	return false
}

// errNoPrimitive is JavaScript's TypeError for an object that cannot be converted to a primitive value.
var errNoPrimitive = errors.New("cannot convert object to primitive value")

// jsString is JavaScript's String of a parsed JSON value, as a template literal or a property key converts it. An
// unpaired surrogate becomes U+FFFD. An object that has its own toString member cannot be converted: a parsed value
// is never callable, so JavaScript skips it, the inherited valueOf returns the object itself, and the conversion
// throws; the error is errNoPrimitive, also when such an object is an element of an array.
func jsString(v jsonx.WireValue) (string, error) {
	units, err := appendString(nil, v)
	if err != nil {
		return "", err
	}
	return string(utf16.Decode(units)), nil
}

// appendString appends JavaScript's String(v) to dst as UTF-16 units. An array joins its elements with commas, a
// null element being empty; an object without its own toString member is "[object Object]".
func appendString(dst []uint16, v jsonx.WireValue) ([]uint16, error) {
	switch v.Kind {
	case '"':
		return append(dst, v.Text...), nil
	case '0':
		return append(dst, utf16.Encode([]rune(numberText(v.Number)))...), nil
	case 't':
		return append(dst, utf16.Encode([]rune("true"))...), nil
	case 'f':
		return append(dst, utf16.Encode([]rune("false"))...), nil
	case 'n':
		return append(dst, utf16.Encode([]rune("null"))...), nil
	case '[':
		var err error
		for i, el := range v.Elements {
			if i != 0 {
				dst = append(dst, ',')
			}
			if el.Kind != 'n' {
				if dst, err = appendString(dst, el); err != nil {
					return nil, err
				}
			}
		}
		return dst, nil
	case '{':
		if member(v, "toString").Kind != 0 {
			return nil, errNoPrimitive
		}
		return append(dst, utf16.Encode([]rune("[object Object]"))...), nil
	}
	return append(dst, utf16.Encode([]rune("undefined"))...), nil
}

// numberText is Number.prototype.toString: for a finite value it is JSON.stringify's spelling, and negative zero
// is "0".
func numberText(n float64) string {
	switch {
	case math.IsNaN(n):
		return "NaN"
	case math.IsInf(n, 1):
		return "Infinity"
	case math.IsInf(n, -1):
		return "-Infinity"
	case n == 0:
		return "0"
	}
	return string(jsontext.AppendFloat(nil, n, 64))
}
