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

package jsonx_test

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode/utf16"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
)

func strWire(units []uint16) jsonx.WireValue {
	return jsonx.WireValue{Kind: '"', Text: units}
}

func numWire(n float64) jsonx.WireValue {
	return jsonx.WireValue{Kind: '0', Number: n}
}

func assertEncodedLenMatchesEncodeWire(t *testing.T, v jsonx.WireValue) {
	t.Helper()
	gotLen, gotErr := jsonx.EncodedLen(v)
	raw, wantErr := jsonx.EncodeWire(v)
	if (gotErr != nil) != (wantErr != nil) {
		t.Fatalf("error mismatch: EncodedLen err=%v, EncodeWire err=%v", gotErr, wantErr)
	}
	if gotErr != nil {
		_, gotDepth := errors.AsType[*jsonx.WireDepthError](gotErr)
		_, wantDepth := errors.AsType[*jsonx.WireDepthError](wantErr)
		if gotDepth != wantDepth {
			t.Fatalf("WireDepthError mismatch: EncodedLen=%t (%v), EncodeWire=%t (%v)", gotDepth, gotErr, wantDepth, wantErr)
		}
		return
	}
	if gotLen != len(raw) {
		t.Fatalf("EncodedLen = %d, len(EncodeWire) = %d (wire=%q)", gotLen, len(raw), raw)
	}
}

func TestEncodedLenMatchesEncodeWire(t *testing.T) {
	t.Run("success: strings lengths 0 to 64", func(t *testing.T) {
		for n := range 65 {
			ascii := make([]uint16, n)
			for i := range n {
				ascii[i] = uint16(' ' + (i % 95))
				if ascii[i] == '"' || ascii[i] == '\\' {
					ascii[i] = 'x'
				}
			}
			assertEncodedLenMatchesEncodeWire(t, strWire(ascii))

			del := make([]uint16, n)
			for i := range n {
				del[i] = 0x7f
			}
			assertEncodedLenMatchesEncodeWire(t, strWire(del))

			escaped := make([]uint16, n)
			escs := []uint16{'"', '\\', '\n', '\t', '\r', '\b', '\f', 0x00, 0x01, 0x1f}
			for i := range n {
				escaped[i] = escs[i%len(escs)]
			}
			assertEncodedLenMatchesEncodeWire(t, strWire(escaped))

			nonASCII := make([]uint16, n)
			for i := range n {
				switch i % 3 {
				case 0:
					nonASCII[i] = 0x00e9
				case 1:
					nonASCII[i] = 0x96ea
				default:
					nonASCII[i] = 0xfffe
				}
			}
			assertEncodedLenMatchesEncodeWire(t, strWire(nonASCII))

			surrogates := make([]uint16, 0, n+2)
			for len(surrogates) < n {
				switch len(surrogates) % 5 {
				case 0:
					surrogates = append(surrogates, 0xd83d, 0xde00)
				case 1:
					surrogates = append(surrogates, 0xd800)
				case 2:
					surrogates = append(surrogates, 0xdc00)
				case 3:
					surrogates = append(surrogates, 0xdc00, 0xd800)
				default:
					surrogates = append(surrogates, 'a')
				}
			}
			assertEncodedLenMatchesEncodeWire(t, strWire(surrogates[:n]))

			// Mixed printable ASCII runs interleaved with control, surrogate, and BMP characters.
			mixed := make([]uint16, n)
			for i := range n {
				switch i % 7 {
				case 0, 1, 2:
					mixed[i] = uint16('a' + (i % 26))
				case 3:
					mixed[i] = '"'
				case 4:
					mixed[i] = 0xd800
				case 5:
					mixed[i] = 0xde00
				case 6:
					mixed[i] = 0x0007
				}
			}
			assertEncodedLenMatchesEncodeWire(t, strWire(mixed))
		}
	})

	t.Run("success: primitives and numbers", func(t *testing.T) {
		values := []jsonx.WireValue{
			{Kind: 'n'},
			{Kind: 't'},
			{Kind: 'f'},
			{Kind: '['},
			{Kind: '{'},
			numWire(0),
			numWire(math.Copysign(0, -1)),
			numWire(1),
			numWire(-1),
			numWire(0.5),
			numWire(-0.125),
			numWire(1e20),
			numWire(1e-20),
			numWire(math.MaxFloat64),
			numWire(math.SmallestNonzeroFloat64),
			numWire(math.NaN()),
			numWire(math.Inf(1)),
			numWire(math.Inf(-1)),
			numWire(9007199254740993),
		}
		for _, v := range values {
			assertEncodedLenMatchesEncodeWire(t, v)
		}
	})

	t.Run("success: object members 1 to 20 with duplicates and array indices", func(t *testing.T) {
		specialKeys := []string{
			"0",
			"10",
			"4294967294",
			"4294967295",
			"4294967296",
			"01",
			"00",
			"",
			"-1",
			"12345678901",
			"alpha",
			"beta",
			"0",
			"alpha",
			"4294967295",
			"gamma",
			"2",
			"10",
			"delta",
			"epsilon",
		}
		for count := 1; count <= 20; count++ {
			members := make([]jsonx.Member, count)
			for i := range count {
				members[i] = jsonx.Member{
					Name:  utf16.Encode([]rune(specialKeys[i])),
					Value: strWire(utf16.Encode([]rune(strings.Repeat("v", i+1)))),
				}
			}
			assertEncodedLenMatchesEncodeWire(t, jsonx.WireValue{Kind: '{', Members: members})

			// Also test pre-sorted small and large objects without duplicates.
			sorted := make([]jsonx.Member, count)
			for i := range count {
				sorted[i] = jsonx.Member{
					Name:  utf16.Encode([]rune(strconv.Itoa(i))),
					Value: numWire(float64(i)),
				}
			}
			assertEncodedLenMatchesEncodeWire(t, jsonx.WireValue{Kind: '{', Members: sorted})
		}
		// Duplicate surrogate and non-ASCII keys where later occurrence changes value length.
		members := []jsonx.Member{
			{Name: []uint16{0xd800}, Value: strWire(utf16.Encode([]rune("first-longer-value")))},
			{Name: []uint16{0xfffd}, Value: numWire(1)},
			{Name: []uint16{0xd800}, Value: numWire(2)},
			{Name: []uint16{'9'}, Value: jsonx.WireValue{Kind: 't'}},
			{Name: []uint16{'0'}, Value: jsonx.WireValue{Kind: 'f'}},
		}
		assertEncodedLenMatchesEncodeWire(t, jsonx.WireValue{Kind: '{', Members: members})
	})

	t.Run("error: maxWireDepth and invalid kinds", func(t *testing.T) {
		const maxDepth = 10000
		wrapArray := func(inner jsonx.WireValue, levels int) jsonx.WireValue {
			v := inner
			for range levels {
				v = jsonx.WireValue{Kind: '[', Elements: []jsonx.WireValue{v}}
			}
			return v
		}
		wrapObject := func(inner jsonx.WireValue, levels int) jsonx.WireValue {
			v := inner
			key := []uint16{'k'}
			for range levels {
				v = jsonx.WireValue{Kind: '{', Members: []jsonx.Member{{Name: key, Value: v}}}
			}
			return v
		}

		// Depth 9999 container wrapping a scalar succeeds; depth 10000 container fails.
		assertEncodedLenMatchesEncodeWire(t, wrapArray(numWire(0), maxDepth))
		assertEncodedLenMatchesEncodeWire(t, wrapArray(numWire(0), maxDepth+1))
		assertEncodedLenMatchesEncodeWire(t, wrapObject(strWire([]uint16{'x'}), maxDepth))
		assertEncodedLenMatchesEncodeWire(t, wrapObject(strWire([]uint16{'x'}), maxDepth+1))

		// Duplicate key overwrites an over-limit subtree before recursion.
		overwrittenDeep := jsonx.WireValue{
			Kind: '{',
			Members: []jsonx.Member{
				{Name: []uint16{'a'}, Value: wrapArray(numWire(0), maxDepth+1)},
				{Name: []uint16{'a'}, Value: numWire(42)},
			},
		}
		assertEncodedLenMatchesEncodeWire(t, overwrittenDeep)

		// Invalid WireValue kinds return matching errors.
		assertEncodedLenMatchesEncodeWire(t, jsonx.WireValue{})
		assertEncodedLenMatchesEncodeWire(t, jsonx.WireValue{Kind: jsontext.Kind('x')})
		assertEncodedLenMatchesEncodeWire(t, jsonx.WireValue{Kind: '[', Elements: []jsonx.WireValue{{}}})
	})
}

func cloneMembers(members []jsonx.Member) []jsonx.Member {
	out := slices.Clone(members)
	for i := range out {
		out[i].Name = slices.Clone(out[i].Name)
	}
	return out
}

func TestEncodedLenDoesNotMutateMembers(t *testing.T) {
	small := []jsonx.Member{
		{Name: utf16.Encode([]rune("z")), Value: numWire(1)},
		{Name: utf16.Encode([]rune("10")), Value: numWire(2)},
		{Name: utf16.Encode([]rune("2")), Value: numWire(3)},
		{Name: utf16.Encode([]rune("z")), Value: numWire(99)},
		{Name: utf16.Encode([]rune("4294967295")), Value: numWire(4)},
		{Name: utf16.Encode([]rune("4294967296")), Value: numWire(5)},
		{Name: utf16.Encode([]rune("01")), Value: numWire(6)},
		{Name: utf16.Encode([]rune("0")), Value: numWire(7)},
	}
	large := make([]jsonx.Member, 0, 20)
	for i := range 20 {
		name := fmt.Sprintf("k%d", 20-i)
		if i%5 == 0 {
			name = "dup"
		} else if i%4 == 0 {
			name = strconv.Itoa(20 - i)
		}
		large = append(large, jsonx.Member{
			Name:  utf16.Encode([]rune(name)),
			Value: numWire(float64(i)),
		})
	}

	for name, orig := range map[string][]jsonx.Member{
		"small unsorted with duplicates": small,
		"large unsorted with duplicates": large,
	} {
		t.Run(name, func(t *testing.T) {
			before := cloneMembers(orig)
			v := jsonx.WireValue{Kind: '{', Members: orig}
			gotLen, err := jsonx.EncodedLen(v)
			if err != nil {
				t.Fatalf("EncodedLen failed: %v", err)
			}
			raw, err := jsonx.EncodeWire(v)
			if err != nil {
				t.Fatalf("EncodeWire failed: %v", err)
			}
			if gotLen != len(raw) {
				t.Fatalf("EncodedLen = %d, want %d", gotLen, len(raw))
			}
			if diff := gocmp.Diff(before, v.Members); diff != "" {
				t.Fatalf("EncodedLen mutated Members (-want +got):\n%s", diff)
			}
		})
	}
}

func TestWireContextIsolation(t *testing.T) {
	if _, ok := jsonx.WireFromContext(nil); ok { //nolint:staticcheck // Intentionally testing nil context handling.
		t.Fatal("WireFromContext(nil) returned ok=true")
	}
	if _, ok := jsonx.WireFromContext(t.Context()); ok {
		t.Fatal("WireFromContext(empty) returned ok=true")
	}
	v1 := jsonx.WireValue{Kind: '{', Members: []jsonx.Member{{Name: []uint16{'a'}, Value: numWire(1)}}}
	v2 := jsonx.WireValue{Kind: '{', Members: []jsonx.Member{{Name: []uint16{'b'}, Value: numWire(2)}}}
	ctx1 := jsonx.WithWire(t.Context(), v1)
	ctx2 := jsonx.WithWire(t.Context(), v2)

	got1, ok1 := jsonx.WireFromContext(ctx1)
	got2, ok2 := jsonx.WireFromContext(ctx2)
	if !ok1 || !ok2 {
		t.Fatalf("WireFromContext ok1=%t ok2=%t, want both true", ok1, ok2)
	}
	if diff := gocmp.Diff(v1, got1); diff != "" {
		t.Fatalf("ctx1 (-want +got):\n%s", diff)
	}
	if diff := gocmp.Diff(v2, got2); diff != "" {
		t.Fatalf("ctx2 (-want +got):\n%s", diff)
	}
}

func build1MiBJSONPayload(t testing.TB) []byte {
	t.Helper()
	var buf bytes.Buffer
	buf.Grow(1<<20 + 4096)
	buf.WriteString(`{"model":"claude-gpt-5.6-sol","max_tokens":4096,"system":"You are a careful assistant.","messages":[`)
	chunkText := strings.Repeat("The quick brown fox jumps over the lazy dog. ", 24)
	i := 0
	for buf.Len() < 1<<20 {
		if i > 0 {
			buf.WriteByte(',')
		}
		role := "user"
		if i%2 == 1 {
			role = "assistant"
		}
		fmt.Fprintf(&buf, `{"role":%q,"content":[{"type":"text","text":"turn %d: %s"}]}`, role, i, chunkText)
		i++
	}
	buf.WriteString(`]}`)
	return buf.Bytes()
}

var (
	benchWireSink jsonx.WireValue
	benchIntSink  int
)

func BenchmarkDecodeWire1MiB(b *testing.B) {
	payload := build1MiBJSONPayload(b)
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	for b.Loop() {
		v, err := jsonx.DecodeWire(payload)
		if err != nil {
			b.Fatal(err)
		}
		benchWireSink = v
	}
}

func BenchmarkEncodedLen1MiB(b *testing.B) {
	payload := build1MiBJSONPayload(b)
	v, err := jsonx.DecodeWire(payload)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	for b.Loop() {
		n, err := jsonx.EncodedLen(v)
		if err != nil {
			b.Fatal(err)
		}
		benchIntSink = n
	}
}
