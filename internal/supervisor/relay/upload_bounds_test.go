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

package relay

import (
	"bytes"
	"io"
	"math"
	"testing"
)

type repeatByteReader struct {
	remain int64
}

func (r *repeatByteReader) Read(p []byte) (int, error) {
	if r.remain <= 0 {
		return 0, io.EOF
	}
	n := len(p)
	if int64(n) > r.remain {
		n = int(r.remain)
	}
	clear(p[:n])
	r.remain -= int64(n)
	if r.remain == 0 {
		return n, io.EOF
	}
	return n, nil
}

func TestReadBoundedDeclaredLength(t *testing.T) {
	const maxInitialCap = 64 << 10

	tests := map[string]struct {
		length int64
		body   string
	}{
		"success: max int64 with eof body":              {length: math.MaxInt64, body: ""},
		"success: max int64 with small body":            {length: math.MaxInt64, body: "hello"},
		"success: bogus huge length with eof body":      {length: 999999999, body: ""},
		"success: body limit plus one with small body":  {length: BodyLimit + 1, body: "hello"},
		"success: body limit with small body":           {length: BodyLimit, body: "hello"},
		"success: body limit minus one with small body": {length: BodyLimit - 1, body: "hello"},
		"success: initial cap boundary with small body": {length: maxInitialCap, body: "hello"},
		"success: zero declared length with eof body":   {length: 0, body: ""},
		"success: unknown declared length with small":   {length: -1, body: "hello"},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := readBounded(bytes.NewReader([]byte(tt.body)), tt.length)
			if err != nil {
				t.Fatalf("readBounded error = %v", err)
			}
			if !bytes.Equal(got, []byte(tt.body)) {
				t.Fatalf("readBounded body = %q, want %q", got, tt.body)
			}
			if cap(got) > maxInitialCap {
				t.Fatalf("cap(got) = %d, want <= %d for short body with length=%d", cap(got), maxInitialCap, tt.length)
			}
		})
	}

	t.Run("error: max int64 declared length still enforces body limit", func(t *testing.T) {
		got, err := readBounded(&repeatByteReader{remain: BodyLimit + 128}, math.MaxInt64)
		if err != nil {
			t.Fatalf("readBounded error = %v", err)
		}
		if len(got) != BodyLimit+1 {
			t.Fatalf("len(got) = %d, want %d", len(got), BodyLimit+1)
		}
	})
}
