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

//go:build unix

package selfinstall

import "testing"

// pubTFutureBreadcrumbCall turns a panic of FutureBreadcrumb into a failure of the calling row; ok is false then.
func pubTFutureBreadcrumbCall(t *testing.T, data []byte) (reserved, ok bool) {
	t.Helper()
	defer func() {
		if value := recover(); value != nil {
			reserved, ok = false, false
			t.Errorf("FutureBreadcrumb panicked: %v", value)
		}
	}()
	return FutureBreadcrumb(data), true
}

func TestFutureBreadcrumb(t *testing.T) {
	tests := map[string]struct {
		data string
		want bool
	}{
		// Catches a reader that never reserves anything, so a newer publisher's breadcrumb is overwritten.
		"success: schema 2 is reserved": {
			data: `{"schemaVersion":2}`,
			want: true,
		},
		// Catches a reader that requires an integer spelling instead of an integer value.
		"success: schema 2.0 is reserved as the integer two": {
			data: `{"schemaVersion":2.0}`,
			want: true,
		},
		// Catches a reader that requires an integer spelling instead of an integer value.
		"success: an exponent spelling of ten is reserved": {
			data: `{"schemaVersion":1e1}`,
			want: true,
		},
		// Catches a reader that takes the first of duplicated members, or refuses duplicated members as malformed.
		"success: the last of duplicated schemas, 3, is effective and reserved": {
			data: `{"schemaVersion":1,"schemaVersion":3}`,
			want: true,
		},
		// Catches a reader that matches member names on their raw bytes instead of their decoded text.
		"success: an escaped member name is the schema member": {
			data: `{"schema\u0056ersion":2}`,
			want: true,
		},
		// Catches a reader that requires the compact spelling or the schema as the only member.
		"success: a pretty future breadcrumb with other members is reserved": {
			data: "{\n  \"schemaVersion\": 2,\n  \"name\": \"model-gateway\",\n  \"version\": \"9.0.0\",\n  \"catalog\": {\n    \"schemaVersion\": 4\n  }\n}\n",
			want: true,
		},

		// Catches a reader that reserves schema 1 (greater-or-equal instead of greater), which would leave the
		// publisher's own breadcrumb stale forever.
		"success: the breadcrumb this publisher writes is not reserved": {
			data: pubTBreadcrumb("0.57.0", "/plugin", "/home/.claude/model-gateway/catalog.json"),
			want: false,
		},
		// Catches a reader that converts a string to a number.
		"success: the string 2 is not reserved": {
			data: `{"schemaVersion":"2"}`,
			want: false,
		},
		// Catches a reader that truncates a fraction to an integer.
		"success: the fraction 2.5 is not reserved": {
			data: `{"schemaVersion":2.5}`,
			want: false,
		},
		// Catches a reader that tests for any integer other than one instead of one newer than one.
		"success: a negative integer is not reserved": {
			data: `{"schemaVersion":-2}`,
			want: false,
		},
		// Catches a reader that takes the first of duplicated members, or the largest.
		"success: the last of duplicated schemas, 1, is effective and not reserved": {
			data: `{"schemaVersion":3,"schemaVersion":1}`,
			want: false,
		},
		// Catches a reader that searches nested objects for a schema member.
		"success: a schema nested below the top level is not reserved": {
			data: `{"catalog":{"schemaVersion":4}}`,
			want: false,
		},
		// Catches a reader that looks through an array for an object.
		"success: an array holding a future breadcrumb is not reserved": {
			data: `[{"schemaVersion":2}]`,
			want: false,
		},
		// Catches a reader that reserves bytes JSON.parse rejects, which makes a damaged breadcrumb unrepairable.
		"success: truncated JSON is not reserved": {
			data: `{"schemaVersion":2`,
			want: false,
		},
		// Catches a reader that decodes only the first JSON value.
		"success: JSON followed by a second value is not reserved": {
			data: `{"schemaVersion":2} {}`,
			want: false,
		},
		// Catches a reader that treats an empty file as reserved.
		"success: empty bytes are not reserved": {
			data: "",
			want: false,
		},
		// Catches a reader without a finiteness check: 1e400 becomes positive infinity in binary64, which is greater
		// than one and equal to its own truncation, but Node's Number.isInteger rejects it.
		"success: an overflowing schema 1e400 is not reserved": {
			data: `{"schemaVersion":1e400}`,
			want: false,
		},
		// Catches a reader with exact decimal arithmetic: the literal rounds to exactly 2 in binary64, which is what
		// JSON.parse gives and Number.isInteger accepts.
		"success: a decimal that rounds to the integer two in binary64 is reserved": {
			data: `{"schemaVersion":2.0000000000000001}`,
			want: true,
		},
		// Catches a reader that skips a leading byte-order mark, which JSON.parse rejects.
		"success: a breadcrumb that starts with a byte-order mark is not reserved": {
			data: "\xef\xbb\xbf" + `{"schemaVersion":2}`,
			want: false,
		},
		// Catches a reader that treats ill-formed UTF-8 anywhere as malformed. Node reads the file as UTF-8 text,
		// replacing the byte, and the wire decoder does the same, so the unrelated string does not matter.
		"success: an ill-formed UTF-8 byte in an unrelated string does not stop the reading": {
			data: `{"schemaVersion":2,"name":"` + "\xff" + `"}`,
			want: true,
		},
		// Catches a reader that matches member names without regard to case.
		"success: a member name that differs in case is not the schema member": {
			data: `{"SchemaVersion":2}`,
			want: false,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, ok := pubTFutureBreadcrumbCall(t, []byte(tt.data))
			if ok && got != tt.want {
				t.Errorf("FutureBreadcrumb(%q) = %t, want %t", tt.data, got, tt.want)
			}
		})
	}
}
