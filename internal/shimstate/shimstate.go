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

// Package shimstate is the one reading of the shim supervisor that status, doctor and the lifecycle commands share,
// so that they cannot contradict each other.
package shimstate

import (
	"context"
	"io"
	"math"
	"strconv"
	"unicode/utf16"

	"github.com/zchee/claude-code-model-gateway/internal/install"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
)

// State names what one reading found on the public port.
type State string

// The four states of a reading.
const (
	// RunningOurs is a supervisor of this state root whose health document says it is ok.
	RunningOurs State = "running-ours"
	// RunningForeign is a holder this state root cannot claim: another install, this install's Node gateway, or a
	// holder that could not be established.
	RunningForeign State = "running-foreign"
	// Starting is a supervisor of this state root that does not answer as ok yet.
	Starting State = "starting"
	// Stopped means no supervisor of this state root was found.
	Stopped State = "stopped"
)

// Health is what a reading consults in one /healthz document.
type Health struct {
	// OK reports whether the document's ok member is truthy as JavaScript judges it.
	OK bool
	// HasServingVersion reports whether the member supervisorVersion or the member version is truthy as JavaScript
	// judges it, so that a selected value whose text is empty still counts as a selected version.
	HasServingVersion bool
	// ServingVersion is the text of the first truthy of the members supervisorVersion and version, as JavaScript's
	// String converts it, with every unpaired surrogate replaced by U+FFFD; it is empty when neither is truthy, and it
	// can be empty when one is.
	ServingVersion string
	// ProxyRecovery reports whether the member proxyRecovery is the JSON value true.
	ProxyRecovery bool
	// Document is the parsed document, for readers that consult other members.
	Document jsonx.WireValue
}

// Recorded is this state root's supervisor record as a reading used it.
type Recorded struct {
	// PID is the recorded supervisor's process number, or zero when there is no such record.
	PID int
	// StartedAt is that record's legacy start text.
	StartedAt string
}

// Evidence is everything one reading is decided on.
type Evidence struct {
	// Owner is the classified holder of the public port.
	Owner ownership.Owner
	// Health is the parsed health document, or nil when none was read.
	Health *Health
	// Recorded is this state root's supervisor record: for a starting holder of this state root the record of its
	// classification or of the one display read, and for an unowned port only when a sample showed its process alive in
	// the recorded lifetime or could not tell.
	Recorded Recorded
}

// Shim is one reading.
type Shim struct {
	// State is what the reading found.
	State State
	// PID is the holder's or the recorded supervisor's process number, or zero when there is none.
	PID int
	// HasVersion reports, for a RunningOurs reading, that the health document selected a serving version.
	HasVersion bool
	// Version is the serving version text of a RunningOurs reading; it may be empty also when HasVersion is true.
	Version string
	// Image is the install root a RunningForeign holder's command line names; it may be empty.
	Image string
	// Since is the start text of a Starting reading's supervisor record; it may be empty.
	Since string
	// Owner is the classified holder the reading was decided on.
	Owner ownership.Owner
	// Health is the health document the reading was decided on, or nil.
	Health *Health
}

// ParseHealth reads one /healthz body as JSON.parse reads it and reports false when the body is not one JSON document.
func ParseHealth(body []byte) (Health, bool) {
	doc, err := jsonx.DecodeWire(body)
	if err != nil {
		return Health{}, false
	}
	h := Health{Document: doc}
	ok := member(doc, "ok")
	h.OK = truthy(ok)
	// The source selects health?.supervisorVersion || health?.version: the first truthy of the two members.
	for _, name := range []string{"supervisorVersion", "version"} {
		if v := member(doc, name); truthy(v) {
			h.HasServingVersion = true
			h.ServingVersion = string(utf16.Decode(appendString(nil, v)))
			break
		}
	}
	recovery := member(doc, "proxyRecovery")
	h.ProxyRecovery = recovery.Kind == 't'
	return h, true
}

// member returns the value of the member named name of an object document, or the zero WireValue, which stands for
// an absent member, when there is none; with duplicate names the decoder has already kept the last value. A document
// that is not an object has no members.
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

// truthy reports whether JavaScript judges a parsed JSON value truthy; an absent value (the zero WireValue) is not.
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

// appendString appends JavaScript's String(v) of a parsed JSON value to dst as UTF-16 units. An array joins its
// elements with commas, a null element being empty; every object is "[object Object]".
func appendString(dst []uint16, v jsonx.WireValue) []uint16 {
	switch v.Kind {
	case '"':
		return append(dst, v.Text...)
	case '0':
		return append(dst, utf16.Encode([]rune(numberString(v.Number)))...)
	case 't':
		return append(dst, utf16.Encode([]rune("true"))...)
	case 'f':
		return append(dst, utf16.Encode([]rune("false"))...)
	case 'n':
		return append(dst, utf16.Encode([]rune("null"))...)
	case '[':
		for i, el := range v.Elements {
			if i != 0 {
				dst = append(dst, ',')
			}
			if el.Kind != 'n' {
				dst = appendString(dst, el)
			}
		}
		return dst
	}
	return append(dst, utf16.Encode([]rune("[object Object]"))...)
}

// numberString is Number.prototype.toString; for a finite value it is JSON.stringify's spelling.
func numberString(n float64) string {
	switch {
	case math.IsInf(n, 1):
		return "Infinity"
	case math.IsInf(n, -1):
		return "-Infinity"
	case math.IsNaN(n):
		return "NaN"
	}
	b, err := jsonx.EncodeWire(jsonx.WireValue{Kind: '0', Number: n})
	if err != nil {
		return "NaN"
	}
	return string(b)
}

// Decide returns the reading the evidence shows.
func Decide(e Evidence) Shim {
	s := Shim{Owner: e.Owner, Health: e.Health}
	switch e.Owner.Class {
	case ownership.Foreign, ownership.LegacyNode:
		// Another install, or this install's Node gateway, is refused before its health is looked at.
		s.State, s.PID, s.Image = RunningForeign, e.Owner.PID, e.Owner.Root
	case ownership.Unknown, ownership.PortOwned:
		// A holder that could not be established is refused before its health is looked at, so that a healthy
		// answer never makes it ours.
		s.State, s.PID = RunningForeign, e.Owner.PID
	case ownership.Ours:
		switch {
		case e.Health != nil && e.Health.OK:
			s.State, s.PID = RunningOurs, e.Owner.PID
			s.HasVersion, s.Version = e.Health.HasServingVersion, e.Health.ServingVersion
		case e.Owner.PID == 0:
			s.State = Stopped
		default:
			s.State, s.PID = Starting, e.Owner.PID
			if e.Recorded.PID == e.Owner.PID {
				s.Since = e.Recorded.StartedAt
			}
		}
	default:
		// Nobody holds the port: only this root's record shows a supervisor, and health alone is never ownership.
		if e.Recorded.PID != 0 {
			s.State, s.PID, s.Since = Starting, e.Recorded.PID, e.Recorded.StartedAt
		} else {
			s.State = Stopped
		}
	}
	return s
}

// Describe returns the status line of a reading for the port its health was read on, without a line end.
func Describe(s Shim, port int) string {
	line := "shim (model router) on :" + strconv.Itoa(port) + ": " + string(s.State)
	switch s.State {
	case RunningOurs:
		version := "version unavailable"
		if s.HasVersion {
			version = s.Version
		}
		return line + " (serving " + version + ")"
	case RunningForeign:
		pid := "unknown"
		if s.PID != 0 {
			pid = strconv.Itoa(s.PID)
		}
		image := s.Image
		if image == "" {
			image = "owner unidentified: " + s.Owner.Cause
		}
		return line + " (PID " + pid + ", " + image + ")"
	case Starting:
		since := ""
		if s.Since != "" {
			since = " since " + s.Since
		}
		return line + " (PID " + strconv.Itoa(s.PID) + since + ")"
	}
	return line
}

// NeedsRestart reports whether a supervisor whose health is h must be replaced by the installed version.
func NeedsRestart(installed string, h *Health) bool {
	if h == nil || !h.ProxyRecovery {
		return true
	}
	running, servingOK := install.ParseVersion(h.ServingVersion)
	current, installedOK := install.ParseVersion(installed)
	return !servingOK || !installedOK || install.Older(running, current)
}

// ServingCurrentVersion reports whether s is RunningOurs with a supervisor that does not need a restart.
func ServingCurrentVersion(s Shim, installed string) bool {
	return s.State == RunningOurs && !NeedsRestart(installed, s.Health)
}

// FetchHealth reads the /healthz document of the loopback port and returns nil when no document was read.
func FetchHealth(ctx context.Context, port uint16) *Health {
	panic("not implemented")
}

// Reader takes readings of one state root.
type Reader struct {
	// Authority classifies the public port's holder against this state root's record "guardian" and holds the store.
	Authority ownership.Authority
	// Processes samples the recorded supervisor; nil means the native probe.
	Processes ownership.Processes
	// PublicPort is the supervisor's public port.
	PublicPort uint16
	// HealthPort is the port whose /healthz is read; the lifecycle commands set it to PublicPort.
	HealthPort uint16
	// Warn receives the lines that report a retired record; nil discards them.
	Warn io.Writer
}

// Read takes one reading: it classifies the public port's holder and reads the health document concurrently, then
// reads this state root's supervisor record where the reading needs it, and retires that record when its process is
// gone.
func (r Reader) Read(ctx context.Context) Shim {
	panic("not implemented")
}
