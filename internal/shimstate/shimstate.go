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
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf16"

	"github.com/zchee/claude-code-model-gateway/internal/install"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

const (
	// healthTimeout bounds one health exchange from its start: dial, request, headers and body together.
	healthTimeout = 2 * time.Second
	// healthBodyLimit is the longest body that can still be a health document.
	healthBodyLimit = 1 << 20
	// recordName is the record of this state root's supervisor.
	recordName = "guardian"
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
	// classification, and for an unowned port only when a sample showed its process alive in the recorded lifetime or
	// could not tell.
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
//
// The whole exchange, dial included, ends within two seconds of the call or at the caller's earlier deadline or
// cancellation, and no document is returned once that budget has ended, even when its bytes had already arrived.
// Interim responses (1xx other than 101) are skipped and the final response is read; a 101 answer is no document.
// When FetchHealth returns, its connection is closed and nothing it started is still running. A non-nil result means
// only this: at its last check, made after the connection and the body were closed, neither the caller's context nor
// the exchange had ended and the clock had not reached the exchange's deadline. A cancellation after that check is not
// seen.
func FetchHealth(ctx context.Context, port uint16) (health *Health) {
	if ctx.Err() != nil {
		return nil
	}
	// One bound from entry covers the whole exchange; a caller's earlier deadline is kept.
	caller := ctx
	ctx, cancel := context.WithTimeout(ctx, healthTimeout)
	defer cancel()
	// The budget has ended once either context reports an end or the clock has reached the effective deadline. Err
	// alone is not enough: a deadline can pass before its timer has recorded it, and a caller's cancellation reaches a
	// derived context only after the caller's own Done is closed.
	deadline, _ := ctx.Deadline()
	expired := func() bool {
		return caller.Err() != nil || ctx.Err() != nil || !time.Now().Before(deadline)
	}
	address := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port)))
	// The dial runs on this goroutine under ctx, through the seam's current value, so that no dial outlives the call.
	conn, err := dialHealth(ctx, "tcp", address)
	if err != nil {
		if conn != nil {
			_ = conn.Close()
		}
		return nil
	}
	// Whatever ends ctx closes the connection at once, which ends a write or read in progress. The cleanup below is the
	// one owner of the close: it closes the connection itself when the callback has not started, and otherwise waits
	// until the callback has closed it, so that no callback outlives the call. The connection is closed before the
	// response body, so that closing an unfinished body never reads the rest of it.
	callbackDone := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(callbackDone)
		_ = conn.Close()
	})
	var resp *http.Response
	defer func() {
		if stop() {
			_ = conn.Close()
		} else {
			<-callbackDone
		}
		if resp != nil {
			_ = resp.Body.Close()
		}
		// The budget is checked once more after the close, before this call's own cancel ends the exchange, so that a
		// budget that ended during the cleanup gives no document.
		if expired() {
			health = nil
		}
	}()

	// One GET on a connection of its own: no proxy, no reuse, and no redirect is followed.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+"/healthz", nil)
	if err != nil {
		return nil
	}
	req.Header.Set("User-Agent", "model-gateway")
	req.Close = true
	if err := req.Write(conn); err != nil {
		return nil
	}
	// Interim responses are read from the same buffered reader until the final one arrives; they carry no body.
	reader := bufio.NewReader(conn)
	for {
		if resp, err = http.ReadResponse(reader, req); err != nil {
			return nil
		}
		if resp.StatusCode < 100 || resp.StatusCode > 199 || resp.StatusCode == http.StatusSwitchingProtocols {
			break
		}
	}
	if resp.StatusCode == http.StatusSwitchingProtocols {
		return nil
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 && resp.Header.Get("Location") != "" {
		return nil
	}
	// The body is read whatever the status, up to the limit; one byte more makes it no document.
	body, err := io.ReadAll(io.LimitReader(resp.Body, healthBodyLimit+1))
	if err != nil || len(body) > healthBodyLimit || expired() {
		// Bytes already buffered can complete a body after the budget ended; such a body is not a document.
		return nil
	}
	h, ok := ParseHealth(body)
	if !ok || expired() {
		return nil
	}
	return &h
}

// Reader takes readings of one state root.
type Reader struct {
	// Authority classifies the public port's holder against this state root's record "guardian" and holds the store.
	Authority ownership.Authority
	// Processes samples the recorded supervisor; nil means the authority's native probe, Authority.NativeProbe. A
	// supplied Processes replaces only the evidence: the sample's budget is the authority's probe budget either way.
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
//
// A starting supervisor of this state root is shown from the record its classification read; no further record is
// read for it. Only an unowned port's record is read, and that read and the retirement wait for the record lock under
// ctx itself, with no probe budget. The identity sample of that record's supervisor runs under a context of its own
// that ends at the earlier of ctx's deadline and the authority's probe budget from the sample's start; an answer that
// came after that bound, or after ctx ended, proves nothing and the record is shown as starting. Once Read observes
// that ctx has ended it starts no store operation, no sample, no repair and no removal, and decides on what it already
// has; operations already admitted are not rolled back. Read returns a reading either way, so a caller that acts on
// it checks its own context afterwards and takes the reading for no evidence once that context has ended.
//
// The classification and the health document are two samples taken at the same time and are not correlated: after a
// turnover of the listener they can describe different holders. A panic in either of them cancels the other, and Read
// panics with the same value once both have returned; it is never read as a failed classification. When both panic,
// Read panics with the classification's value.
func (r Reader) Read(ctx context.Context) Shim {
	resolveCtx, cancelResolve := context.WithCancel(ctx)
	defer cancelResolve()
	fetchCtx, cancelFetch := context.WithCancel(ctx)
	defer cancelFetch()
	var (
		owner                    ownership.Owner
		err                      error
		health                   *Health
		resolvePanic, fetchPanic any
		wg                       sync.WaitGroup
	)
	wg.Go(func() {
		defer func() {
			if p := recover(); p != nil {
				resolvePanic = p
				cancelFetch()
			}
		}()
		owner, err = r.Authority.Resolve(resolveCtx, recordName, r.PublicPort)
	})
	wg.Go(func() {
		defer func() {
			if p := recover(); p != nil {
				fetchPanic = p
				cancelResolve()
			}
		}()
		health = FetchHealth(fetchCtx, r.HealthPort)
	})
	wg.Wait()
	if resolvePanic != nil {
		panic(resolvePanic)
	}
	if fetchPanic != nil {
		panic(fetchPanic)
	}

	if err != nil {
		// Every failed classification is one holder that could not be established, whatever the error returned
		// beside it.
		observed := "unknown"
		if owner.PID != 0 {
			observed = strconv.Itoa(owner.PID)
		}
		owner = ownership.Owner{
			Class:  ownership.Unknown,
			PID:    owner.PID,
			Cause:  "unidentified",
			Reason: fmt.Sprintf("could not confirm the owner of :%d (last observed PID %s); the owning process could not be identified as this model-gateway install; left the listener untouched", r.PublicPort, observed),
		}
	}

	var recorded Recorded
	switch owner.Class {
	case ownership.Ours:
		// A healthy supervisor of this root needs no record; a starting one takes only its start from the record its
		// classification read, so that showing it never waits for the record lock again.
		if health == nil || !health.OK {
			recorded = Recorded{PID: owner.Record.PID, StartedAt: owner.Record.StartedAt}
		}
	case ownership.Unowned:
		if ctx.Err() != nil {
			break
		}
		if rec, ok := r.record(ctx); ok {
			recorded = r.sample(ctx, rec)
		}
	}
	return Decide(Evidence{Owner: owner, Health: health, Recorded: recorded})
}

// record reads this state root's supervisor record once, waiting for the record lock until ctx ends. A valid record
// whose decimal mirror could not be repaired is evidence too; a missing or unusable record, or a wait that ctx ended,
// is none.
func (r Reader) record(ctx context.Context) (procinfo.Record, bool) {
	rec, err := r.Authority.Records.ReadContext(ctx, recordName)
	if err != nil && !errors.Is(err, procinfo.ErrMirrorRepair) {
		return procinfo.Record{}, false
	}
	return rec, true
}

// sample takes one identity sample of the recorded supervisor of an unowned port, under a context derived from ctx
// that ends at the earlier of ctx's deadline and the authority's probe budget from now, on a timer of its own. No
// sample starts when ctx or that context has ended, the configuration lookup included. A process that is gone, or a
// number that another lifetime holds, retires the record, but only on an answer that came while ctx and the sample's
// context were both live and before the sample's deadline; every other answer, an inconclusive or late one included,
// and a ctx that ended before the sample, keeps the record and shows it as starting.
func (r Reader) sample(ctx context.Context, rec procinfo.Record) Recorded {
	kept := Recorded{PID: rec.PID, StartedAt: rec.StartedAt}
	if ctx.Err() != nil {
		return kept
	}
	p := r.Processes
	if p == nil {
		p = r.Authority.NativeProbe()
	}
	budget := r.Authority.NativeProbe().Timeout()
	// The sample's deadline is the earlier of the caller's reported deadline and the budget from now. Passing that
	// earlier deadline itself, rather than a later one, makes WithDeadline arm a timer of its own, so that a caller
	// whose Done never reports its passed deadline still ends the sample; the deferred cancel stops that timer.
	limit := time.Now().Add(budget)
	if reported, ok := ctx.Deadline(); ok && reported.Before(limit) {
		limit = reported
	}
	sampleCtx, cancel := context.WithDeadline(ctx, limit)
	defer cancel()
	deadline, _ := sampleCtx.Deadline()
	// The clock is compared as well as both contexts: a deadline can pass before its timer has recorded it.
	timely := func() bool { return ctx.Err() == nil && sampleCtx.Err() == nil && time.Now().Before(deadline) }
	// Checked again after the configuration lookup, which runs arbitrary code and takes time, and immediately before
	// the sample: a caller that ended meanwhile, or a deadline already passed, starts no sample.
	if !timely() {
		return kept
	}
	id, err := p.Identity(sampleCtx, rec.PID)
	accepted := timely()
	cancel()
	if !accepted {
		return kept
	}
	switch {
	case errors.Is(err, os.ErrNotExist):
		r.retire(ctx, rec, fmt.Sprintf("PID %d is gone", rec.PID))
		return Recorded{}
	case err == nil && rec.StartToken != "" && id.StartToken != "" && id.StartToken != rec.StartToken:
		command := strings.Join(id.Argv, " ")
		if command == "" {
			command = "not a gateway process"
		}
		r.retire(ctx, rec, fmt.Sprintf("PID %d no longer belongs to this gateway: %s", rec.PID, command))
		return Recorded{}
	}
	return kept
}

// retire removes rec while it is still the stored record, waiting for the record lock until ctx, the reading's own
// caller, ends, and reports the removal once on Warn. A removal that took the record but failed on its mirror is still
// reported; a record published meanwhile is another supervisor's and is kept without a report, as is one whose wait
// ctx ended. The reading shows the supervisor as stopped either way: its sample, taken in time, proved that the
// recorded lifetime has ended.
func (r Reader) retire(ctx context.Context, rec procinfo.Record, reason string) {
	if ctx.Err() != nil {
		return
	}
	removed, _ := r.Authority.Records.RemoveIfContext(ctx, recordName, rec)
	if removed && r.Warn != nil {
		_, _ = fmt.Fprintf(r.Warn, "model-gateway: pid record %s retired because %s\n", recordName, reason)
	}
}
