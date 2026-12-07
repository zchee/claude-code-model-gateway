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

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"unicode/utf8"
)

// observationSource borrows a preopened observation directory and independent expected context.
// The caller opens and closes root and keeps it live through the call and any handoff.
// The verifier and loader neither close nor retain root, nor reopen it by path.
// In tests, the caller's separately owned stage descriptor supplies stageDev and stageIno;
// neither the candidate nor its path supplies this authority.
type observationSource struct {
	root               *os.File
	revision           string
	runID, attempt     uint64
	stageDev, stageIno uint64
	recipeDigest       string
	observerUID        uint32
}

// privateOriginal holds the fields of one private bootstrap record (original.json) as parsed: the revision, the
// pinned source commit and trees, runner and toolchain identity, run and attempt, measurement time, stage device and
// inode, the four recipe digests and the service UID. It is syntax only, not proof of provenance or execution.
type privateOriginal struct {
	Schema                             uint64
	Revision, SourceCommit, SourceTree string
	PluginTree, Runner, OS             string
	RunID, Attempt                     uint64
	MeasuredAt, Go, Node, Ajv          string
	StageDev, StageIno                 uint64
	Recipe, Test, Transport, Filter    string
	UID                                uint32
}

// privateObjectRef identifies one typed object by lowercase SHA-256 and exact byte size.
// Kind is one of stdin, stream, env, fixture-file, manifest, events or health; a nil pointer stands for explicit null.
type privateObjectRef struct {
	Kind   string `json:"kind"`
	Digest string `json:"digest"`
	Size   uint64 `json:"size"`
}

// privateFixtureBytes holds two borrowed read-only byte streams and optional wait values.
// Nil and empty streams denote the same bytes; a nil wait field differs from present zero.
type privateFixtureBytes struct {
	Stdout, Stderr []byte
	Exit, Signal   *uint8
}

// verifyPrivate exposes the narrow source refusal only: it returns 1 and writes exactly
// "migration-evidence: invalid observation source\n" to stderr, with no stdout or filesystem write.
// It borrows source.root as documented by observationSource. No check order or success is defined here.
func verifyPrivate(evidenceDir, revision, stageDir string, source observationSource, stderr io.Writer) int {
	// No complete observation set can be read yet, so every source is refused alike. The wrapper reads, opens and
	// writes nothing besides the one line: no argument path is followed and source.root is not used.
	if stderr != nil {
		_, _ = io.WriteString(stderr, privateSourceRefusal)
	}
	return 1
}

// parsePrivateOriginal checks framing (one compact UTF-8 object and one final line feed), the exact set of decoded
// keys at every depth, and the value grammar of each field: unsigned decimal integers, fixed values, lowercase hex
// digests, a UTC timestamp and nonempty strings without control characters.
// It borrows raw read-only, retains no aliases, and does not establish custody or provenance.
func parsePrivateOriginal(raw []byte) (privateOriginal, error) {
	body, err := privateLine(raw)
	if err != nil {
		return privateOriginal{}, err
	}
	m, err := privateMembers(body, "schema", "revision", "sourceCommit", "sourceTree", "pluginTree", "runner", "os",
		"runId", "attempt", "measuredAt", "go", "node", "ajv", "stage", "recipe", "test", "transport", "filter", "uid")
	if err != nil {
		return privateOriginal{}, err
	}
	stage, err := privateMembers(m["stage"], "dev", "ino")
	if err != nil {
		return privateOriginal{}, fmt.Errorf("stage: %w", err)
	}

	var o privateOriginal
	uints := []struct {
		dst      *uint64
		raw      []byte
		name     string
		positive bool
	}{
		{&o.Schema, m["schema"], "schema", true},
		{&o.RunID, m["runId"], "runId", true},
		{&o.Attempt, m["attempt"], "attempt", true},
		{&o.StageDev, stage["dev"], "stage.dev", false},
		{&o.StageIno, stage["ino"], "stage.ino", true},
	}
	for _, u := range uints {
		if *u.dst, err = privateUint(u.raw, 64); err != nil {
			return privateOriginal{}, fmt.Errorf("%s: %w", u.name, err)
		}
		if u.positive && *u.dst == 0 {
			return privateOriginal{}, fmt.Errorf("%s: zero", u.name)
		}
	}
	uid, err := privateUint(m["uid"], 32)
	if err != nil {
		return privateOriginal{}, fmt.Errorf("uid: %w", err)
	}
	if uid == 0 {
		return privateOriginal{}, errors.New("uid: zero")
	}
	o.UID = uint32(uid)
	if o.Schema != 1 {
		return privateOriginal{}, errors.New("schema: not 1")
	}

	texts := []struct {
		dst   *string
		raw   []byte
		name  string
		hex   int    // when positive, the exact count of lowercase hexadecimal digits
		fixed string // when set, the only value allowed
	}{
		{&o.Revision, m["revision"], "revision", 40, ""},
		{&o.SourceCommit, m["sourceCommit"], "sourceCommit", 40, ""},
		{&o.SourceTree, m["sourceTree"], "sourceTree", 40, ""},
		{&o.PluginTree, m["pluginTree"], "pluginTree", 40, ""},
		{&o.Runner, m["runner"], "runner", 0, "ubuntu-26.04"},
		{&o.OS, m["os"], "os", 0, ""},
		{&o.MeasuredAt, m["measuredAt"], "measuredAt", 0, ""},
		{&o.Go, m["go"], "go", 0, ""},
		{&o.Node, m["node"], "node", 0, "v24.11.1"},
		{&o.Ajv, m["ajv"], "ajv", 0, "8.20.0"},
		{&o.Recipe, m["recipe"], "recipe", 64, ""},
		{&o.Test, m["test"], "test", 64, ""},
		{&o.Transport, m["transport"], "transport", 64, ""},
		{&o.Filter, m["filter"], "filter", 64, ""},
	}
	for _, s := range texts {
		if *s.dst, err = privateText(s.raw); err != nil {
			return privateOriginal{}, fmt.Errorf("%s: %w", s.name, err)
		}
		switch {
		case s.hex > 0 && !privateLowerHex(*s.dst, s.hex):
			return privateOriginal{}, fmt.Errorf("%s: not %d lowercase hexadecimal digits", s.name, s.hex)
		case s.fixed != "" && *s.dst != s.fixed:
			return privateOriginal{}, fmt.Errorf("%s: not %s", s.name, s.fixed)
		}
	}
	if err := privateUTCSeconds(o.MeasuredAt); err != nil {
		return privateOriginal{}, fmt.Errorf("measuredAt: %w", err)
	}
	return o, nil
}

// readPrivateOriginal opens only original.json relative to the borrowed root and closes
// its own child handle on every path. It checks root and child ownership against observerUID,
// not the record's service UID. Admission returns the exact parsed record after binding its
// revision, run, attempt, stage device and inode, and recipe to the independent context.
// Admission does not establish complete observations or permission to publish.
func readPrivateOriginal(source observationSource) (privateOriginal, error) {
	// The whole source goes to the helper unread: where no pinned read exists it refuses before any field of the source
	// is selected, a nil root included.
	raw, err := privateReadOwnedAt(source, privateOriginalName)
	if err != nil {
		return privateOriginal{}, err
	}
	o, err := parsePrivateOriginal(raw)
	if err != nil {
		return privateOriginal{}, fmt.Errorf("%s: %w", privateOriginalName, err)
	}
	// Each binding is compared on its own: one field that agrees never stands in for another.
	switch {
	case o.Revision != source.revision:
		return privateOriginal{}, errors.New("the record names another revision")
	case o.RunID != source.runID:
		return privateOriginal{}, errors.New("the record names another run")
	case o.Attempt != source.attempt:
		return privateOriginal{}, errors.New("the record names another attempt")
	case o.StageDev != source.stageDev:
		return privateOriginal{}, errors.New("the record names another stage device")
	case o.StageIno != source.stageIno:
		return privateOriginal{}, errors.New("the record names another stage inode")
	case o.Recipe != source.recipeDigest:
		return privateOriginal{}, errors.New("the record names another recipe")
	}
	return o, nil
}

// parsePrivateObjectRef checks framing (one compact object or null, and one final line feed), the exact keys kind,
// digest and size, and their grammar (an allowed kind, 64 lowercase hex digits, an unsigned decimal size),
// distinguishing explicit null from missing input. It borrows raw read-only and retains no aliases.
func parsePrivateObjectRef(raw []byte) (*privateObjectRef, error) {
	if raw == nil {
		return nil, errors.New("missing reference")
	}
	if string(raw) == "null\n" {
		return nil, nil
	}
	body, err := privateLine(raw)
	if err != nil {
		return nil, err
	}
	m, err := privateMembers(body, "kind", "digest", "size")
	if err != nil {
		return nil, err
	}
	var ref privateObjectRef
	if ref.Kind, err = privateText(m["kind"]); err != nil {
		return nil, fmt.Errorf("kind: %w", err)
	}
	if ref.Digest, err = privateText(m["digest"]); err != nil {
		return nil, fmt.Errorf("digest: %w", err)
	}
	if ref.Size, err = privateUint(m["size"], 64); err != nil {
		return nil, fmt.Errorf("size: %w", err)
	}
	if err := privateCheckRef(&ref); err != nil {
		return nil, err
	}
	return &ref, nil
}

// checkPrivateObjects borrows read-only refs and blobs (including pointees and byte slices)
// and retains no aliases. It ignores explicit nil, requires exact digest-key membership and
// repeated references to agree on kind and size, and checks length and SHA-256 of literal bytes.
func checkPrivateObjects(refs []*privateObjectRef, blobs map[string][]byte) error {
	seen := make(map[string]privateObjectRef, len(refs))
	for i, ref := range refs {
		if ref == nil {
			continue
		}
		if err := privateCheckRef(ref); err != nil {
			return fmt.Errorf("reference %d: %w", i, err)
		}
		if first, ok := seen[ref.Digest]; ok {
			if first.Kind != ref.Kind || first.Size != ref.Size {
				return fmt.Errorf("reference %d contradicts an earlier reference to the same digest", i)
			}
			continue
		}
		seen[ref.Digest] = *ref

		blob, ok := blobs[ref.Digest]
		if !ok {
			return fmt.Errorf("reference %d: no object for its digest", i)
		}
		if uint64(len(blob)) != ref.Size {
			return fmt.Errorf("reference %d: the object has %d bytes, not %d", i, len(blob), ref.Size)
		}
		if sum := sha256.Sum256(blob); hex.EncodeToString(sum[:]) != ref.Digest {
			return fmt.Errorf("reference %d: the object's bytes have another digest", i)
		}
	}
	// Every referenced digest has its object, so a larger map holds an object nothing references.
	if len(blobs) != len(seen) {
		return fmt.Errorf("%d objects are not referenced", len(blobs)-len(seen))
	}
	return nil
}

// comparePrivateFixtureBytes compares borrowed streams by byte sequence and present wait
// fields by value, with absence distinct from present zero. It retains no aliases and does
// not validate waits or execution.
func comparePrivateFixtureBytes(observed, expected privateFixtureBytes) bool {
	same := func(a, b *uint8) bool {
		if a == nil || b == nil {
			return a == nil && b == nil
		}
		return *a == *b
	}
	return bytes.Equal(observed.Stdout, expected.Stdout) && bytes.Equal(observed.Stderr, expected.Stderr) &&
		same(observed.Exit, expected.Exit) && same(observed.Signal, expected.Signal)
}

// createPrivateStatusMarker writes only the literal status entry relative to root, without
// replacement. The caller opens and closes root; the primitive neither closes nor retains
// it, and owns and closes any child handles it opens on every path.
func createPrivateStatusMarker(root *os.File) error {
	return createPrivateStatusMarkerWith(root, defaultPrivateStatusOps())
}

// privateStatusOps are the descriptor operations of the status publication: the creating open of the status entry,
// the write of its bytes, the sync and the close of its descriptor, and the sync of the directory that holds it.
// Production passes the system calls themselves; a caller may pass operations that fail once.
type privateStatusOps struct {
	open    func(dirfd int, name string, flags int, mode uint32) (int, error)
	write   func(fd int, p []byte) (int, error)
	fsync   func(fd int) error
	close   func(fd int) error
	syncDir func(dirfd int) error
}

// createPrivateStatusMarkerWith is createPrivateStatusMarker with the descriptor operations passed in.
func createPrivateStatusMarkerWith(root *os.File, ops privateStatusOps) error {
	if root == nil {
		return errors.New("no root descriptor")
	}
	return privateCreateExclusiveAt(root, privateStatusName, []byte(privateStatusVerified), ops)
}

// The literal names and bytes of the private evidence files.
const (
	privateOriginalName   = "original.json"
	privateStatusName     = "status"
	privateStatusVerified = "verified\n"
	privateSourceRefusal  = "migration-evidence: invalid observation source\n"
)

// privateObjectKinds is the set of kinds a typed object reference may name.
var privateObjectKinds = map[string]bool{
	"stdin": true, "stream": true, "env": true, "fixture-file": true, "manifest": true, "events": true, "health": true,
}

// privateCheckRef checks the grammar of a reference's kind and digest; every size is an unsigned 64-bit integer.
func privateCheckRef(ref *privateObjectRef) error {
	if !privateObjectKinds[ref.Kind] {
		return errors.New("kind: not an allowed kind")
	}
	if !privateLowerHex(ref.Digest, sha256.Size*2) {
		return errors.New("digest: not 64 lowercase hexadecimal digits")
	}
	return nil
}

// privateLine returns the record of raw without its line feed. raw must be one compact value followed by exactly one
// line feed: no white space (space, tab, carriage return, line feed) outside a string, which the JSON grammar would
// otherwise allow between tokens. The scan tracks string boundaries itself; the decoder later checks the grammar.
func privateLine(raw []byte) ([]byte, error) {
	body, ok := bytes.CutSuffix(raw, []byte{'\n'})
	if !ok || len(body) == 0 {
		return nil, errors.New("not one record and one final line feed")
	}
	inString, escaped := false, false
	for _, c := range body {
		switch {
		case escaped:
			escaped = false
		case inString && c == '\\':
			escaped = true
		case c == '"':
			inString = !inString
		case !inString && (c == ' ' || c == '\t' || c == '\r' || c == '\n'):
			return nil, errors.New("white space outside a string")
		}
	}
	return body, nil
}

// privateMembers decodes value as one JSON object whose decoded member names are exactly names, each once, and
// returns a private copy of each member's raw value. The jsontext decoder finds the token boundaries and refuses
// malformed JSON, invalid UTF-8 and a second value; names are decoded and compared here, so two spellings that decode
// to one name are a duplicate whatever the decoder's own duplicate check does.
func privateMembers(value []byte, names ...string) (map[string][]byte, error) {
	dec := jsontext.NewDecoder(bytes.NewReader(value), jsontext.AllowDuplicateNames(false), jsontext.AllowInvalidUTF8(false))
	tok, err := dec.ReadToken()
	if err != nil {
		return nil, err
	}
	if tok.Kind() != '{' {
		return nil, errors.New("not an object")
	}
	want := make(map[string]bool, len(names))
	for _, name := range names {
		want[name] = true
	}
	members := make(map[string][]byte, len(names))
	for dec.PeekKind() != '}' {
		rawName, err := dec.ReadValue()
		if err != nil {
			return nil, err
		}
		name, err := privateUnquote(rawName)
		if err != nil {
			return nil, fmt.Errorf("member name: %w", err)
		}
		if !want[name] {
			return nil, fmt.Errorf("unknown member %q", name)
		}
		if _, ok := members[name]; ok {
			return nil, fmt.Errorf("member %q twice", name)
		}
		v, err := dec.ReadValue()
		if err != nil {
			return nil, err
		}
		members[name] = bytes.Clone(v)
	}
	if _, err := dec.ReadToken(); err != nil {
		return nil, err
	}
	if _, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
		return nil, errors.New("more than one value")
	}
	if len(members) != len(names) {
		for _, name := range names {
			if _, ok := members[name]; !ok {
				return nil, fmt.Errorf("member %q missing", name)
			}
		}
	}
	return members, nil
}

// privateUint decodes raw as an unsigned decimal integer that fits in bits: digits only, no sign, fraction or
// exponent, and no leading zero. The JSON number grammar admits all of those, so the token is checked here.
func privateUint(raw []byte, bits int) (uint64, error) {
	if len(raw) == 0 || (raw[0] == '0' && len(raw) > 1) {
		return 0, errors.New("not an unsigned decimal integer")
	}
	for _, c := range raw {
		if c < '0' || c > '9' {
			return 0, errors.New("not an unsigned decimal integer")
		}
	}
	v, err := strconv.ParseUint(string(raw), 10, bits)
	if err != nil {
		return 0, fmt.Errorf("out of range for %d bits", bits)
	}
	return v, nil
}

// privateText decodes raw as a nonempty JSON string of Unicode scalar values with no control character: none of
// U+0000 to U+001F, U+007F or U+0080 to U+009F, whether raw or escaped.
func privateText(raw []byte) (string, error) {
	s, err := privateUnquote(raw)
	if err != nil {
		return "", err
	}
	if s == "" {
		return "", errors.New("empty string")
	}
	for _, r := range s {
		if r <= 0x1f || (r >= 0x7f && r <= 0x9f) {
			return "", fmt.Errorf("control character U+%04X", r)
		}
	}
	return s, nil
}

// privateUnquote decodes the JSON string token raw into a new string. It accepts only valid UTF-8, the JSON escapes
// and a \u escape of a scalar value or of a high surrogate immediately followed by an escaped low surrogate; a lone
// surrogate, an encoded surrogate and a raw byte below U+0020 are refused. It decides this itself rather than relying
// on the decoder's settings.
func privateUnquote(raw []byte) (string, error) {
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return "", errors.New("not a string")
	}
	in := raw[1 : len(raw)-1]
	out := make([]byte, 0, len(in))
	hex4 := func(b []byte) (rune, bool) {
		if len(b) < 4 {
			return 0, false
		}
		v, err := strconv.ParseUint(string(b[:4]), 16, 16)
		return rune(v), err == nil
	}
	for i := 0; i < len(in); {
		c := in[i]
		switch {
		case c == '"' || c < 0x20:
			return "", errors.New("unescaped quote or control byte in a string")
		case c >= utf8.RuneSelf:
			r, size := utf8.DecodeRune(in[i:])
			if r == utf8.RuneError && size <= 1 {
				return "", errors.New("invalid UTF-8 in a string")
			}
			out = append(out, in[i:i+size]...)
			i += size
		case c != '\\':
			out = append(out, c)
			i++
		case i+1 >= len(in):
			return "", errors.New("unfinished escape in a string")
		default:
			i++
			switch e := in[i]; e {
			case '"', '\\', '/':
				out = append(out, e)
			case 'b':
				out = append(out, '\b')
			case 'f':
				out = append(out, '\f')
			case 'n':
				out = append(out, '\n')
			case 'r':
				out = append(out, '\r')
			case 't':
				out = append(out, '\t')
			case 'u':
				r, ok := hex4(in[i+1:])
				if !ok {
					return "", errors.New("malformed unicode escape in a string")
				}
				i += 4
				switch {
				case r >= 0xdc00 && r <= 0xdfff:
					return "", errors.New("lone low surrogate in a string")
				case r >= 0xd800 && r <= 0xdbff:
					if i+2 >= len(in) || in[i+1] != '\\' || in[i+2] != 'u' {
						return "", errors.New("lone high surrogate in a string")
					}
					low, ok := hex4(in[i+3:])
					if !ok || low < 0xdc00 || low > 0xdfff {
						return "", errors.New("lone high surrogate in a string")
					}
					i += 6
					r = 0x10000 + (r-0xd800)<<10 + (low - 0xdc00)
				}
				out = utf8.AppendRune(out, r)
			default:
				return "", errors.New("unknown escape in a string")
			}
			i++
		}
	}
	return string(out), nil
}

// privateLowerHex reports whether s is exactly n lowercase hexadecimal digits.
func privateLowerHex(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for i := range len(s) {
		if c := s[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// privateUTCSeconds checks that s is a valid Gregorian date and time in UTC to the second, spelled exactly
// YYYY-MM-DDTHH:MM:SSZ with a year from 0001 to 9999: no fraction, no offset and no leap second.
func privateUTCSeconds(s string) error {
	if len(s) != len("2006-01-02T15:04:05Z") || s[4] != '-' || s[7] != '-' || s[10] != 'T' || s[13] != ':' ||
		s[16] != ':' || s[19] != 'Z' {
		return errors.New("not YYYY-MM-DDTHH:MM:SSZ")
	}
	field := func(from, to int) (int, bool) {
		v := 0
		for i := from; i < to; i++ {
			if s[i] < '0' || s[i] > '9' {
				return 0, false
			}
			v = v*10 + int(s[i]-'0')
		}
		return v, true
	}
	year, ok1 := field(0, 4)
	month, ok2 := field(5, 7)
	day, ok3 := field(8, 10)
	hour, ok4 := field(11, 13)
	minute, ok5 := field(14, 16)
	second, ok6 := field(17, 19)
	if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 || !ok6 {
		return errors.New("not YYYY-MM-DDTHH:MM:SSZ")
	}
	days := [...]int{31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}
	if year%4 == 0 && (year%100 != 0 || year%400 == 0) {
		days[1] = 29
	}
	switch {
	case year < 1:
		return errors.New("year before 0001")
	case month < 1 || month > 12:
		return errors.New("no such month")
	case day < 1 || day > days[month-1]:
		return errors.New("no such day in the month")
	case hour > 23 || minute > 59 || second > 59:
		return errors.New("no such time of day")
	}
	return nil
}
