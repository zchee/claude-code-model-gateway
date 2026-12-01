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
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"strconv"
	"unicode"
	"unicode/utf8"
)

// maxRecordBytes is the largest record, counted in JSON bytes without its line feed.
const maxRecordBytes = 65536

// The six candidate files, the only entries an evidence directory may hold.
const (
	runnerFile      = "runner.json"
	casesFile       = "cases.jsonl"
	filesFile       = "files.jsonl"
	hooksFile       = "hooks.jsonl"
	containmentFile = "containment.json"
	goTestFile      = "go-test.jsonl"
)

var candidateFiles = [...]string{runnerFile, casesFile, filesFile, hooksFile, containmentFile, goTestFile}

// runnerRecord is runner.json. Its field order is the order the writer emits; readers do not depend on it.
type runnerRecord struct {
	Schema       uint64 `json:"schema"`
	Revision     string `json:"revision"`
	SourceCommit string `json:"sourceCommit"`
	SourceTree   string `json:"sourceTree"`
	PluginTree   string `json:"pluginTree"`
	Runner       string `json:"runner"`
	RunID        uint64 `json:"runId"`
	Attempt      uint64 `json:"attempt"`
	MeasuredAt   string `json:"measuredAt"`
	Go           string `json:"go"`
	Node         string `json:"node"`
	Ajv          string `json:"ajv"`
}

// In the decoded rows below an optional string is empty for JSON null: every non-null string of the format is
// nonempty, so the two cannot be confused. An optional number or boolean is a pointer.

type diagnosis struct {
	Kind, Scope string
	Effective   *bool
	Remedy      string
}

type caseRow struct {
	line             int
	Case, Branch     string
	Step             string
	Seq              uint64
	Role             string
	Exit, Signal     *uint64
	Stdout, Stderr   string
	Diagnoses        []diagnosis
	Listener         string
	Generation       string
	Marker           bool
	UpstreamRequests uint64
}

// image is a file image; it is comparable, so equal images compare equal with ==.
type image struct {
	Kind   string
	Mode   uint64
	SHA256 string
	Link   string
}

type fileRow struct {
	line          int
	Case, Branch  string
	Seq           uint64
	Role          string
	Index         uint64
	Before, After image
	OwnedOnly     bool
	Result        string
}

type hookRow struct {
	line                 int
	Case, Branch         string
	Seq                  uint64
	Plugin, Event        string
	Matcher, Trigger     string
	Disabled, Dispatched bool
	Form                 string
	Exit                 *uint64
	Stdout, Stderr       string
}

type containmentRecord struct {
	Schema             uint64
	Unit               string
	RunnerUID          uint64
	PrivateNetwork     bool
	InitialFixturePids uint64
	DetachedMemberSeen bool
	FinalFixturePids   uint64
	FinalListeners     uint64
	UnexpectedSignals  uint64
	OutsideChanges     uint64
}

type goTestRow struct {
	line                  int
	Action, Package, Test string
}

// evidence collects the decoded rows of the six candidates as the reader delivers their lines. A file whose row count
// is fixed (one runner record, one containment record, the hook rows of the eight cycles, the go-test projection) is
// refused at the first row beyond that count, while it is still being read. The case and file rows have no fixed count
// and no quota of their own; their total is limited only by the size each candidate had when it was opened, which
// limits what is read but is not a bound on the memory the decoded rows take.
type evidence struct {
	runner      []runnerRecord
	cases       []caseRow
	files       []fileRow
	hooks       []hookRow
	containment []containmentRecord
	goTest      []goTestRow
}

// add frames and decodes one line of a candidate. The reader has removed the line feed and already refused a line
// longer than the bound; the check is repeated so the decoder does not depend on the reader.
func (e *evidence) add(name string, line int, data []byte) error {
	if err := e.decode(name, data); err != nil {
		return fmt.Errorf("%s line %d: %w", name, line, err)
	}
	switch name {
	case casesFile:
		e.cases[len(e.cases)-1].line = line
	case filesFile:
		e.files[len(e.files)-1].line = line
	case hooksFile:
		e.hooks[len(e.hooks)-1].line = line
	case goTestFile:
		e.goTest[len(e.goTest)-1].line = line
	}
	return nil
}

func (e *evidence) decode(name string, data []byte) error {
	if len(data) > maxRecordBytes {
		return errors.New("the record is longer than the bound")
	}
	if !compact(data) {
		return errors.New("the record is not compact JSON")
	}
	if e.full(name) {
		return errors.New("the file holds more records than it may")
	}
	// IsValid requires exactly one value, valid UTF-8 and unique member names at every depth.
	v := jsontext.Value(data)
	if !v.IsValid() {
		return errors.New("the record is not one valid JSON value with unique member names")
	}
	switch name {
	case runnerFile:
		r, err := decodeRunner(v)
		if err != nil {
			return err
		}
		e.runner = append(e.runner, r)
	case casesFile:
		r, err := decodeCase(v)
		if err != nil {
			return err
		}
		e.cases = append(e.cases, r)
	case filesFile:
		r, err := decodeFile(v)
		if err != nil {
			return err
		}
		e.files = append(e.files, r)
	case hooksFile:
		r, err := decodeHook(v)
		if err != nil {
			return err
		}
		e.hooks = append(e.hooks, r)
	case containmentFile:
		r, err := decodeContainment(v)
		if err != nil {
			return err
		}
		e.containment = append(e.containment, r)
	case goTestFile:
		r, err := decodeGoTest(v)
		if err != nil {
			return err
		}
		e.goTest = append(e.goTest, r)
	default:
		return errors.New("not a candidate")
	}
	return nil
}

// full reports whether the candidate name already holds as many rows as its fixed count allows.
func (e *evidence) full(name string) bool {
	switch name {
	case runnerFile:
		return len(e.runner) >= 1
	case containmentFile:
		return len(e.containment) >= 1
	case hooksFile:
		return len(e.hooks) >= hookRows
	case goTestFile:
		return len(e.goTest) >= goTestRows
	}
	return false
}

// compact reports whether data has no whitespace outside strings. A raw control character inside a string is left to
// the JSON validity check, which refuses it.
func compact(data []byte) bool {
	inString, escaped := false, false
	for _, c := range data {
		switch {
		case inString && escaped:
			escaped = false
		case inString && c == '\\':
			escaped = true
		case inString && c == '"':
			inString = false
		case inString:
		case c == '"':
			inString = true
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			return false
		}
	}
	return true
}

// members is one JSON object whose member names were checked against an exact list. Each accessor checks the kind
// of one member; the first failure is kept and later accessors do nothing.
type members struct {
	values map[string]jsontext.Value
	err    error
}

func object(v jsontext.Value, names ...string) *members {
	m := &members{}
	if v.Kind() != '{' {
		m.err = errors.New("not a JSON object")
		return m
	}
	if err := json.Unmarshal(v, &m.values); err != nil {
		m.err = errors.New("not a JSON object with unique member names")
		return m
	}
	for _, name := range names {
		if _, ok := m.values[name]; !ok {
			m.err = fmt.Errorf("member %q is missing", name)
			return m
		}
	}
	if len(m.values) != len(names) {
		m.err = errors.New("a member is not in the schema")
	}
	return m
}

// value returns the member's raw value, or false when it is null and null is allowed. A null where null is not
// allowed is an error.
func (m *members) value(name string, nullable bool) (jsontext.Value, bool) {
	if m.err != nil {
		return nil, false
	}
	v := m.values[name]
	if v.Kind() == 'n' {
		if !nullable {
			m.err = fmt.Errorf("member %q is null", name)
		}
		return nil, false
	}
	return v, true
}

func (m *members) fail(name, what string) {
	if m.err == nil {
		m.err = fmt.Errorf("member %q is not %s", name, what)
	}
}

func (m *members) number(name string, nullable bool) *uint64 {
	v, ok := m.value(name, nullable)
	if !ok {
		return nil
	}
	// A JSON number of digits only: no sign, fraction or exponent. Range is checked by the parse.
	if v.Kind() != '0' || !allDigits(string(v)) {
		m.fail(name, "a nonnegative integer")
		return nil
	}
	n, err := strconv.ParseUint(string(v), 10, 64)
	if err != nil {
		m.fail(name, "an integer within uint64")
		return nil
	}
	return &n
}

func (m *members) count(name string) uint64 {
	if n := m.number(name, false); n != nil {
		return *n
	}
	return 0
}

func (m *members) optCount(name string) *uint64 {
	return m.number(name, true)
}

func (m *members) flag(name string, nullable bool) *bool {
	v, ok := m.value(name, nullable)
	if !ok {
		return nil
	}
	switch v.Kind() {
	case 't':
		return new(true)
	case 'f':
		return new(false)
	}
	m.fail(name, "a boolean")
	return nil
}

func (m *members) boolean(name string) bool {
	if b := m.flag(name, false); b != nil {
		return *b
	}
	return false
}

func (m *members) optBoolean(name string) *bool {
	return m.flag(name, true)
}

// text decodes a string member: nonempty, valid UTF-8 and without control characters.
func (m *members) text(name string, nullable bool) string {
	v, ok := m.value(name, nullable)
	if !ok {
		return ""
	}
	var s string
	if v.Kind() != '"' || json.Unmarshal(v, &s) != nil {
		m.fail(name, "a string")
		return ""
	}
	if s == "" || !utf8.ValidString(s) {
		m.fail(name, "a nonempty UTF-8 string")
		return ""
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			m.fail(name, "a string without control characters")
			return ""
		}
	}
	return s
}

func (m *members) str(name string) string {
	return m.text(name, false)
}

func (m *members) optStr(name string) string {
	return m.text(name, true)
}

func (m *members) digest(name string, nullable bool) string {
	s := m.text(name, nullable)
	if s != "" && !isDigest(s) {
		m.fail(name, "a lowercase SHA-256 digest")
		return ""
	}
	return s
}

func (m *members) gitID(name string) string {
	s := m.str(name)
	if s != "" && !isGitID(s) {
		m.fail(name, "a full lowercase commit ID")
		return ""
	}
	return s
}

func (m *members) image(name string) image {
	v, ok := m.value(name, false)
	if !ok {
		return image{}
	}
	o := object(v, "kind", "mode", "sha256", "link")
	img := image{Kind: o.str("kind"), Mode: o.count("mode"), SHA256: o.digest("sha256", true), Link: o.optStr("link")}
	if o.err != nil && m.err == nil {
		m.err = fmt.Errorf("member %q: %w", name, o.err)
	}
	return img
}

func (m *members) diagnoses(name string) []diagnosis {
	v, ok := m.value(name, false)
	if !ok {
		return nil
	}
	var elems []jsontext.Value
	if v.Kind() != '[' || json.Unmarshal(v, &elems) != nil {
		m.fail(name, "an array")
		return nil
	}
	out := make([]diagnosis, 0, len(elems))
	for _, elem := range elems {
		o := object(elem, "kind", "scope", "effective", "remedy")
		d := diagnosis{Kind: o.str("kind"), Scope: o.str("scope"), Effective: o.optBoolean("effective"), Remedy: o.str("remedy")}
		if o.err != nil {
			if m.err == nil {
				m.err = fmt.Errorf("member %q: %w", name, o.err)
			}
			return nil
		}
		out = append(out, d)
	}
	return out
}

func decodeRunner(v jsontext.Value) (runnerRecord, error) {
	m := object(v, "schema", "revision", "sourceCommit", "sourceTree", "pluginTree", "runner", "runId", "attempt", "measuredAt", "go", "node", "ajv")
	r := runnerRecord{
		Schema:       m.count("schema"),
		Revision:     m.gitID("revision"),
		SourceCommit: m.gitID("sourceCommit"),
		SourceTree:   m.gitID("sourceTree"),
		PluginTree:   m.gitID("pluginTree"),
		Runner:       m.str("runner"),
		RunID:        m.count("runId"),
		Attempt:      m.count("attempt"),
		MeasuredAt:   m.str("measuredAt"),
		Go:           m.str("go"),
		Node:         m.str("node"),
		Ajv:          m.str("ajv"),
	}
	return r, m.err
}

func decodeCase(v jsontext.Value) (caseRow, error) {
	m := object(v, "case", "branch", "step", "seq", "role", "exit", "signal", "stdout", "stderr", "diagnoses", "listener", "generation", "marker", "upstreamRequests")
	r := caseRow{
		Case:             m.str("case"),
		Branch:           m.str("branch"),
		Step:             m.str("step"),
		Seq:              m.count("seq"),
		Role:             m.str("role"),
		Exit:             m.optCount("exit"),
		Signal:           m.optCount("signal"),
		Stdout:           m.digest("stdout", false),
		Stderr:           m.digest("stderr", false),
		Diagnoses:        m.diagnoses("diagnoses"),
		Listener:         m.str("listener"),
		Generation:       m.optStr("generation"),
		Marker:           m.boolean("marker"),
		UpstreamRequests: m.count("upstreamRequests"),
	}
	return r, m.err
}

func decodeFile(v jsontext.Value) (fileRow, error) {
	m := object(v, "case", "branch", "seq", "role", "index", "before", "after", "ownedOnly", "result")
	r := fileRow{
		Case:      m.str("case"),
		Branch:    m.str("branch"),
		Seq:       m.count("seq"),
		Role:      m.str("role"),
		Index:     m.count("index"),
		Before:    m.image("before"),
		After:     m.image("after"),
		OwnedOnly: m.boolean("ownedOnly"),
		Result:    m.str("result"),
	}
	return r, m.err
}

func decodeHook(v jsontext.Value) (hookRow, error) {
	m := object(v, "case", "branch", "seq", "plugin", "event", "matcher", "trigger", "disabled", "dispatched", "form", "exit", "stdout", "stderr")
	r := hookRow{
		Case:       m.str("case"),
		Branch:     m.str("branch"),
		Seq:        m.count("seq"),
		Plugin:     m.str("plugin"),
		Event:      m.str("event"),
		Matcher:    m.optStr("matcher"),
		Trigger:    m.optStr("trigger"),
		Disabled:   m.boolean("disabled"),
		Dispatched: m.boolean("dispatched"),
		Form:       m.str("form"),
		Exit:       m.optCount("exit"),
		Stdout:     m.digest("stdout", false),
		Stderr:     m.digest("stderr", false),
	}
	return r, m.err
}

func decodeContainment(v jsontext.Value) (containmentRecord, error) {
	m := object(v, "schema", "unit", "runnerUid", "privateNetwork", "initialFixturePids", "detachedMemberSeen", "finalFixturePids", "finalListeners", "unexpectedSignals", "outsideChanges")
	r := containmentRecord{
		Schema:             m.count("schema"),
		Unit:               m.str("unit"),
		RunnerUID:          m.count("runnerUid"),
		PrivateNetwork:     m.boolean("privateNetwork"),
		InitialFixturePids: m.count("initialFixturePids"),
		DetachedMemberSeen: m.boolean("detachedMemberSeen"),
		FinalFixturePids:   m.count("finalFixturePids"),
		FinalListeners:     m.count("finalListeners"),
		UnexpectedSignals:  m.count("unexpectedSignals"),
		OutsideChanges:     m.count("outsideChanges"),
	}
	return r, m.err
}

func decodeGoTest(v jsontext.Value) (goTestRow, error) {
	m := object(v, "action", "package", "test")
	r := goTestRow{Action: m.str("action"), Package: m.str("package"), Test: m.optStr("test")}
	return r, m.err
}
