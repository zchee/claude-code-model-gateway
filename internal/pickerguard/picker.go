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

package pickerguard

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/pins"
	"github.com/zchee/claude-code-model-gateway/internal/worker/route"
)

// Options describes the running CLI, its environment and the isolated picker probe budget.
type Options struct {
	Executable string
	Environ    []string
	GatewayEnv []pins.Entry
	Routes     route.Snapshot
	TempDir    string
	Timeout    time.Duration
}

// Failure identifies one family whose effective picker target differs from the native listing.
type Failure struct {
	Family   string  `json:"family"`
	Expected string  `json:"expected"`
	Actual   *string `json:"actual"`
}

// Result represents either a verified comparison or an unverified probe.
type Result struct {
	Unverified  string    `json:"unverified,omitzero"`
	Failures    []Failure `json:"failures,omitzero"`
	Previous    []string  `json:"previous,omitzero"`
	GatewayRows int       `json:"gatewayRows,omitzero"`
}

// defaultTimeout is the probe budget when Options.Timeout is zero.
const defaultTimeout = 20000 * time.Millisecond

const (
	// censusBound is how long after its group signal a stop whose verdict is pending is looked at again, before it
	// fails; the clock starts before the signal is sent. A verdict is pending only on macOS, while the leader is in
	// the middle of its exit. On the hosted macOS runner such a leader was a zombie in a census taken 250 ms after the
	// signal in each of five samples; the bound leaves four times that. It is one twentieth of the default budget.
	// A stop in Run looks neither past the end of the budget nor past the moment Run leaves, the first look included.
	censusBound = time.Second
	// censusPause is the pause before the next look at a pending stop: short against an exit that settles within
	// milliseconds, and long enough that a leader that never settles costs on the order of a hundred kernel queries
	// over censusBound. The pauses are what is controlled: the time a query takes and the scheduler's delay in
	// waking the waiter come on top of them, so the last look can return after censusBound and then does not count.
	// In Run the pause is one tick shared by both listings, so a listing whose verdict became pending just before
	// the tick gets its second look sooner than censusPause after its first.
	censusPause = 10 * time.Millisecond
)

// families are the picker families compared, in the order failures are reported.
var families = [...]string{"fable", "opus", "sonnet"}

// sessionMarkers are the variables of a running Claude Code session that no listing inherits.
var sessionMarkers = [...]string{"CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "CLAUDE_CODE_SSE_PORT", "CLAUDE_CODE_SESSION_ID"}

// probeArgs make the CLI answer a stream-json initialize request. The probe session would run SessionStart hooks
// like any other, and the check itself runs from a SessionStart hook, so hooks are disabled to keep a probe from
// starting further probes. The settings document is one argument.
var probeArgs = []string{"-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose", "--settings", `{"disableAllHooks":true}`}

// initializeRequest is the only line written to a listing: it asks for the picker rows and sends no model request.
const initializeRequest = `{"type":"control_request","request_id":"picker-guard","request":{"subtype":"initialize"}}` + "\n"

// Compare compares two verified listings without spawning a CLI.
func Compare(native, gateway []Row, routes route.Snapshot) Result {
	var result Result
	for _, family := range families {
		expected := bareModel(nativeRowFor(native, family))
		if expected == nil || *expected == "" {
			continue
		}
		var actual *string
		if row := firstRowNamedFor(gateway, family); row != nil {
			actual = bareModel(row.ResolvedModel)
		}
		if actual != nil && *actual == *expected {
			continue
		}
		result.Failures = append(result.Failures, Failure{Family: family, Expected: *expected, Actual: actual})
	}
	for _, row := range gateway {
		if isPreviousRow(row) {
			result.Previous = append(result.Previous, row.Value)
		}
		if routes.IsGatewayID(row.Value) {
			result.GatewayRows++
		}
	}
	return result
}

// bareModel returns the model with one terminal one-million-token suffix removed, compared case-insensitively, or
// nil when there is no model.
func bareModel(model *string) *string {
	if model == nil {
		return nil
	}
	s := *model
	if n := len(s); n >= 4 && s[n-4:n-2] == "[1" && (s[n-2] == 'm' || s[n-2] == 'M') && s[n-1] == ']' {
		s = s[:n-4]
	}
	return &s
}

// isPreviousRow reports whether a row carries the terminal, case-sensitive "(previous)" label of an older server row.
func isPreviousRow(row Row) bool { return strings.HasSuffix(row.DisplayName, "(previous)") }

// firstRowNamedFor returns the first row that is not a previous row and whose lowercased display name, up to its
// first ASCII space, is the family, or nil.
func firstRowNamedFor(rows []Row, family string) *Row {
	for i := range rows {
		word, _, _ := strings.Cut(strings.ToLower(rows[i].DisplayName), " ")
		if !isPreviousRow(rows[i]) && word == family {
			return &rows[i]
		}
	}
	return nil
}

// nativeRowFor returns the resolved model of the native row for a family: the row whose value is the family alias,
// else the first row named for the family.
func nativeRowFor(rows []Row, family string) *string {
	for i := range rows {
		if rows[i].Value == family {
			return rows[i].ResolvedModel
		}
	}
	if row := firstRowNamedFor(rows, family); row != nil {
		return row.ResolvedModel
	}
	return nil
}

// Row supplies the three distinct fields consulted by the picker comparison.
type Row struct {
	Value         string
	DisplayName   string
	ResolvedModel *string
}

// runTraceKey is the context key under which a test supplies a function that Run calls, only on its own goroutine
// and only to record: (i, "pending") when a stop of listing i is found pending, (j, "chunk") after each chunk of
// listing j's output is taken, and (i, "settled") or (i, "expired") when that pending stop ends. Run reads the key
// once, reads nothing back from the function, does not wait for it, and decides nothing by it: with or without the
// key every listing is stopped, reaped and judged the same way.
type runTraceKey struct{}

// Run compares both picker listings without sending an inference request.
// The result is unverified when a listing's process group could not be confirmed ended; on macOS a listing whose
// exited, unreaped leader the kernel reports as its group's only member counts as ended, also when that report comes
// on a later look, while the other listing is still read, within censusBound of the signal and before the budget
// ends.
func Run(ctx context.Context, opts Options) Result {
	// trace, the recorder a test may supply under runTraceKey, is called synchronously on this goroutine, between
	// the steps it records, so it must return promptly: while it runs, neither listing is read and the deadline is
	// not observed.
	trace, _ := ctx.Value(runTraceKey{}).(func(listing int, event string))
	// The one budget value sets the deadline as requested and, in whole milliseconds, is named in the reason.
	budget := opts.Timeout
	if budget == 0 {
		budget = defaultTimeout
	}
	unverified := Result{Unverified: fmt.Sprintf("claude did not list its /model rows within %dms", budget.Milliseconds())}
	// Without an explicit directory the private one would land in a directory read from this process's own
	// environment, so the probe is not attempted.
	if !processGroups || opts.TempDir == "" || ctx.Err() != nil {
		return unverified
	}
	nativeEnv, wiredEnv := listingEnvs(opts.Environ, opts.GatewayEnv)
	path, err := executablePath(opts.Executable, opts.Environ)
	if err != nil {
		return unverified
	}
	dir, err := os.MkdirTemp(opts.TempDir, "model-gateway-picker-")
	if err != nil {
		return unverified
	}
	// Deferred calls run last-in first-out, also when this goroutine panics: both listings are stopped and reaped
	// before the directory they run in is removed.
	defer func() { _ = os.RemoveAll(dir) }()
	var listings [2]listing
	// step runs one step of listing i's stop and, under a trace, records it when the stop becomes pending and when
	// a pending stop ends, settled when the group was confirmed ended and expired otherwise. Without a recorder what
	// remains is the call through step and its one nil test, and one nil test per chunk taken.
	step := func(i int, advance func(l *listing)) {
		if trace == nil {
			advance(&listings[i])
			return
		}
		wasPending := listings[i].confirming
		advance(&listings[i])
		switch {
		case !wasPending && listings[i].confirming:
			trace(i, "pending")
		case wasPending && !listings[i].confirming && listings[i].stopFailed:
			trace(i, "expired")
		case wasPending && !listings[i].confirming:
			trace(i, "settled")
		}
	}
	// Both listings leave at the same moment, listing 0 first. Each has its own deferred step, so that a recorder
	// that panics while one is reported still lets the other be stopped and reaped. The directory is then removed,
	// and the panic goes on to the caller.
	defer func() {
		at := time.Now()
		defer step(1, func(l *listing) { l.leave(at) })
		step(0, func(l *listing) { l.leave(at) })
	}()

	// end is taken before the timer starts, so the deadline fires at or after end.
	end := time.Now().Add(budget)
	deadline := time.NewTimer(budget)
	defer deadline.Stop()
	for i, env := range [...][]string{nativeEnv, wiredEnv} {
		listings[i].end = end
		if err := listings[i].start(path, opts.Executable, env, dir); err != nil {
			return unverified
		}
	}
	// recheck is one tick shared by both listings, armed while a stop's verdict is pending, so that this loop, not a
	// wait, takes the next look; in the meantime the other listing is still read and the deadline still observed. A
	// listing whose verdict became pending just before a tick armed for the other one is looked at sooner than
	// censusPause after its signal.
	var recheck <-chan time.Time
	for !listings[0].reaped || !listings[1].reaped {
		select {
		case chunk, open := <-listings[0].undecided():
			listings[0].take(chunk, open)
			if open && trace != nil {
				trace(0, "chunk")
			}
		case chunk, open := <-listings[1].undecided():
			listings[1].take(chunk, open)
			if open && trace != nil {
				trace(1, "chunk")
			}
		case <-recheck:
			recheck = nil
			for i := range listings {
				step(i, (*listing).recheck)
			}
		case <-deadline.C:
			// Output that was already read when the deadline fired is still used. A stop still pending has
			// reached the end of the budget and fails.
			for i := range listings {
				if listings[i].takeReady() && trace != nil {
					trace(i, "chunk")
				}
				listings[i].decided = true
				step(i, (*listing).recheck)
			}
		case <-ctx.Done():
			return unverified
		}
		// A decided listing's stop begins at once; the other still runs to its own answer, end of output or the
		// deadline.
		for i := range listings {
			if listings[i].decided {
				step(i, (*listing).beginStop)
			}
		}
		if recheck == nil && (listings[0].confirming || listings[1].confirming) {
			recheck = time.After(censusPause)
		}
	}
	// Both listings are stopped and reaped here. One whose group could not be signalled, or whose pending stop did
	// not settle in time, was not verified to be gone.
	if listings[0].rows == nil || listings[1].rows == nil || listings[0].stopFailed || listings[1].stopFailed {
		return unverified
	}
	return Compare(listings[0].rows, listings[1].rows, opts.Routes)
}

// listingEnvs returns the environment of the native listing, the caller's without the gateway keys and the session
// markers, and that of the listing behind the gateway, the native one with the gateway environment added. Both are
// non-nil, so that a listing never inherits this process's own environment.
func listingEnvs(environ []string, gateway []pins.Entry) (native, wired []string) {
	stripped := make(map[string]bool, len(gateway)+len(sessionMarkers))
	for _, entry := range gateway {
		stripped[entry.Key] = true
	}
	for _, marker := range sessionMarkers {
		stripped[marker] = true
	}
	native = make([]string, 0, len(environ))
	for _, entry := range environ {
		if key, _, ok := strings.Cut(entry, "="); ok && !stripped[key] {
			native = append(native, entry)
		}
	}
	wired = make([]string, 0, len(native)+len(gateway))
	wired = append(wired, native...)
	for _, entry := range gateway {
		wired = append(wired, entry.Key+"="+entry.Value)
	}
	return native, wired
}

// executablePath resolves a command name without a slash once, through the PATH of the caller's environment
// (Options.Environ) rather than through this process's own, whatever the gateway environment sets; a name with a
// slash is used as given. Only absolute PATH entries are searched, because a relative one would be resolved
// against another directory by the child.
func executablePath(name string, env []string) (string, error) {
	if name == "" {
		return "", exec.ErrNotFound
	}
	if strings.Contains(name, "/") {
		return name, nil
	}
	var search string
	for _, entry := range env {
		if value, ok := strings.CutPrefix(entry, "PATH="); ok {
			search = value
		}
	}
	for _, dir := range filepath.SplitList(search) {
		if !filepath.IsAbs(dir) {
			continue
		}
		// For a name with a slash, exec.LookPath searches nothing: it applies the standard library's test of
		// whether this process may execute that file (effective access where the platform offers it, then not
		// a directory and an execute bit), so the search goes on past a file this user cannot execute.
		candidate := filepath.Join(dir, name)
		if _, err := exec.LookPath(candidate); err == nil {
			return candidate, nil
		}
	}
	return "", exec.ErrNotFound
}

// listing is one started CLI with the pipes of its standard input and output. Only the goroutine that calls
// [Run] uses its fields and methods; its reader goroutine only reads standard output into chunks.
type listing struct {
	cmd     *exec.Cmd
	stdin   *os.File // the write end; the child keeps its standard input open until reap closes it
	stdout  *os.File // the read end, read only by the reader goroutine
	chunks  chan []byte
	done    chan struct{} // closed by reap, so that a blocked reader returns
	exited  chan struct{} // closed when the reader goroutine has returned
	pending []byte        // output after the last line ending
	decided bool
	rows    []Row // nil when the listing gave no usable answer
	started bool
	reaped  bool
	// stopFailed records that the group signal failed for a reason other than the group being gone, so that
	// members other than the leader may have survived.
	stopFailed bool
	// end is when the budget of the listing ends; zero is no budget. A pending stop is not looked at past it.
	end time.Time
	// confirming records that the stop's verdict is pending: the group was signalled, failed with signalErr, and
	// is looked at again until confirmBy; the leader is not reaped meanwhile.
	confirming bool
	signalErr  error
	confirmBy  time.Time
}

// start starts the CLI at path as the leader of a new process group of its own, in dir, with env and the probe
// arguments, starts its reader and writes the initialize request. Standard error goes to the null device.
func (l *listing) start(path, argv0 string, env []string, dir string) error {
	stdinRead, stdinWrite, err := os.Pipe()
	if err != nil {
		return err
	}
	stdoutRead, stdoutWrite, err := os.Pipe()
	if err != nil {
		_ = stdinRead.Close()
		_ = stdinWrite.Close()
		return err
	}
	// A plain Cmd rather than exec.CommandContext: a context watcher would signal the leader alone, from another
	// goroutine, racing with the wait; stop signals the whole group before it waits, on this goroutine.
	l.cmd = &exec.Cmd{
		Path:   path,
		Args:   append([]string{argv0}, probeArgs...),
		Env:    env,
		Dir:    dir,
		Stdin:  stdinRead,
		Stdout: stdoutWrite,
	}
	err = startGroup(l.cmd)
	_ = stdinRead.Close()
	_ = stdoutWrite.Close()
	if err != nil {
		_ = stdinWrite.Close()
		_ = stdoutRead.Close()
		return err
	}
	l.started = true
	l.stdin, l.stdout = stdinWrite, stdoutRead
	l.chunks, l.done, l.exited = make(chan []byte), make(chan struct{}), make(chan struct{})
	go l.read()
	// A child that exits without reading makes this write fail; its listing then ends without an answer.
	_, _ = l.stdin.WriteString(initializeRequest)
	return nil
}

// read sends what the child writes on standard output to chunks, and closes chunks at end of input or when stop
// closes the pipe.
func (l *listing) read() {
	defer close(l.exited)
	defer close(l.chunks)
	for {
		buf := make([]byte, 32<<10)
		n, err := l.stdout.Read(buf)
		if n > 0 {
			select {
			case l.chunks <- buf[:n]:
			case <-l.done:
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// beginStop signals the listing's process group, once, and reaps its leader at once unless the stop's verdict is
// pending; only a pending verdict is deferred, to [listing.recheck]. The group is signalled only before the leader
// is reaped and only once, so the group ID cannot have been reused by then: an unreaped leader keeps its process ID,
// and with it the group ID, allocated. The group is signalled even when the leader already exited, because another
// member may outlive it. The stop's bound is censusBound after the signal, or end when that comes first: the first
// look at a refused signal, like every later one, is taken and counts only before it, so a stop that begins at or
// after end is signalled and reaped without a look. On the way out of Run, [listing.leave] has already moved end to
// the moment of leaving.
func (l *listing) beginStop() {
	if !l.started || l.reaped || l.confirming {
		return
	}
	by := time.Now().Add(censusBound)
	if !l.end.IsZero() && l.end.Before(by) {
		by = l.end
	}
	pending, err := signalGroup(l.cmd.Process, by)
	if pending {
		l.confirming, l.signalErr, l.confirmBy = true, err, by
		return
	}
	l.reap(err)
}

// recheck looks once more at a confirming listing's group, without waiting, and reaps its leader when the verdict
// is known, including when the confirmation's time has ended. It does nothing for a listing that is not confirming.
func (l *listing) recheck() {
	if !l.confirming {
		return
	}
	pending, err := recheckGroup(l.signalErr, l.cmd.Process.Pid, l.confirmBy)
	if pending {
		return
	}
	l.confirming = false
	l.reap(err)
}

// reap ends the stop whose verdict is err. When the stop failed, the leader alone is signalled through its process
// handle, still before the wait, and stopFailed is set; only in that case may members other than the leader
// survive. It then waits for the leader, the listing's only wait, closes both pipes and waits for the reader
// goroutine.
func (l *listing) reap(err error) {
	if err != nil {
		l.stopFailed = true
		_ = l.cmd.Process.Kill()
	}
	_ = l.cmd.Wait()
	l.reaped = true
	_ = l.stdin.Close()
	close(l.done)
	_ = l.stdout.Close()
	<-l.exited
}

// stop ends the listing and reaps its leader, waiting in the caller's goroutine while the stop's verdict is pending,
// up to the stop's bound. A listing without a budget (end zero) that was not signalled yet is stopped with
// [killGroup], whose bound is censusBound after the signal; Run never creates such a listing. Any other listing is
// stopped as [listing.beginStop] does, and a pending verdict is looked at again after pauses of censusPause until
// its confirmBy.
func (l *listing) stop() {
	if !l.started || l.reaped {
		return
	}
	if l.end.IsZero() && !l.confirming {
		l.reap(killGroup(l.cmd.Process))
		return
	}
	l.beginStop()
	for l.confirming {
		time.Sleep(min(censusPause, time.Until(l.confirmBy)))
		l.recheck()
	}
}

// leave stops the listing on the way out of Run (cancelled, a listing that did not start, a panic), when the result
// is already decided: the stop's bound becomes at, the moment of leaving, unless it already ends earlier, so no
// fresh confirmation time is given. The group is still signalled, once, if it was not yet; no look is taken at or
// after at, so a pending verdict fails, and the leader is reaped before leave returns, without a wait.
func (l *listing) leave(at time.Time) {
	if !l.started || l.reaped {
		return
	}
	if l.end.IsZero() || at.Before(l.end) {
		l.end = at
	}
	if l.confirming && at.Before(l.confirmBy) {
		l.confirmBy = at
	}
	l.stop()
}

// undecided returns the chunks channel while the listing is undecided, and nil, which blocks forever in a select,
// once it is decided.
func (l *listing) undecided() <-chan []byte {
	if l.decided {
		return nil
	}
	return l.chunks
}

// takeReady takes one chunk of output that is already waiting, without blocking, and reports whether it took a
// chunk of output, not the end of it.
func (l *listing) takeReady() bool {
	if l.decided {
		return false
	}
	select {
	case chunk, open := <-l.chunks:
		l.take(chunk, open)
		return open
	default:
		return false
	}
}

// take processes one chunk of standard output, or the end of it when open is false. The first parsable control
// response decides: each complete line is tried in order, then the text after the last line ending, so that a
// complete response without a line ending is used as soon as it has arrived.
func (l *listing) take(chunk []byte, open bool) {
	if !open {
		l.decided = true
		return
	}
	l.pending = append(l.pending, chunk...)
	for {
		line, rest, found := bytes.Cut(l.pending, []byte{'\n'})
		if !found {
			break
		}
		l.pending = rest
		if rows, ok := controlResponseRows(line); ok {
			l.rows, l.decided = rows, true
			return
		}
	}
	// An object ends with a closing brace, so a tail that does not is not parsed again on every chunk.
	if bytes.HasSuffix(bytes.TrimRight(l.pending, " \t\r"), []byte{'}'}) {
		if rows, ok := controlResponseRows(l.pending); ok {
			l.rows, l.decided = rows, true
		}
	}
}

// controlResponseRows reports whether line is a parsable control response, read with JSON.parse's semantics, and
// returns its response.response.models rows: a verified empty listing when the models are absent or falsy, and
// nil, an unusable answer, when they are present but not an array.
func controlResponseRows(line []byte) ([]Row, bool) {
	message, err := jsonx.DecodeWire(line)
	if err != nil {
		return nil, false
	}
	if kind, _ := wireText(wireMember(message, "type")); kind != "control_response" {
		return nil, false
	}
	models := wireMember(wireMember(wireMember(message, "response"), "response"), "models")
	switch {
	case !wireTruthy(models):
		return []Row{}, true
	case models.Kind != '[':
		return nil, true
	}
	rows := make([]Row, 0, len(models.Elements))
	for _, element := range models.Elements {
		var row Row
		row.Value, _ = wireText(wireMember(element, "value"))
		row.DisplayName, _ = wireText(wireMember(element, "displayName"))
		if model, ok := wireText(wireMember(element, "resolvedModel")); ok {
			row.ResolvedModel = &model
		}
		rows = append(rows, row)
	}
	return rows, true
}

// wireMember returns the named member of an object, or the zero value, which stands for an absent value, for any
// other value or a missing member.
func wireMember(value jsonx.WireValue, name string) jsonx.WireValue {
	if value.Kind != '{' {
		return jsonx.WireValue{}
	}
	for _, m := range value.Members {
		if slices.Equal(m.Name, utf16.Encode([]rune(name))) {
			return m.Value
		}
	}
	return jsonx.WireValue{}
}

// wireText returns a string value and whether the value is a string.
func wireText(value jsonx.WireValue) (string, bool) {
	if value.Kind != '"' {
		return "", false
	}
	return string(utf16.Decode(value.Text)), true
}

// wireTruthy reports whether a value is truthy in JavaScript; an absent value is not.
func wireTruthy(value jsonx.WireValue) bool {
	switch value.Kind {
	case 0, 'n', 'f':
		return false
	case '"':
		return len(value.Text) != 0
	case '0':
		return value.Number != 0 && !math.IsNaN(value.Number)
	default:
		return true
	}
}

// ForCLI reuses or replaces the recorded verdict for a known CLI version.
// The record's checkedAt is the time, in Unix milliseconds, at which the verdict was prepared for publication,
// sampled just before the record is encoded; it is not the instant the replacement became visible.
// A cancellation that arrives after the write of the record has begun may still publish it.
// A record that encodes to more than 1 MiB, the most a later call reads back, is not published: ForCLI returns an
// error and leaves the prior record as it was.
func ForCLI(ctx context.Context, opts Options, file, cliVersion string) (*Result, error) {
	if cliVersion == "" {
		return nil, nil
	}
	if file == "" {
		return nil, errors.New("pickerguard: the record path is empty")
	}
	saved, ok, err := readRecord(file)
	if err != nil {
		return nil, err
	}
	if ok && saved.CLIVersion == cliVersion {
		return &Result{Unverified: saved.Unverified, Failures: saved.Failures, Previous: saved.Previous, GatewayRows: saved.GatewayRows}, nil
	}
	// The state directory is prepared before the probe, so a path that cannot hold the record fails at once.
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		return nil, err
	}
	result := Run(ctx, opts)
	data, err := encodeRecord(cliVersion, time.Now().UnixMilli(), result)
	if err != nil {
		return nil, err
	}
	// readRecord would refuse a larger record, so publishing it would make every later call probe again.
	if len(data) > maxRecordSize {
		return nil, fmt.Errorf("pickerguard: the record is %d bytes, more than the %d bytes a later call reads", len(data), maxRecordSize)
	}
	// A caller that cancelled gets no result, and an unverified verdict caused by the cancellation is not recorded.
	// This check is the last statement before the write.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := atomicfile.WriteFile(file, data, 0o600); err != nil {
		return nil, err
	}
	return &result, nil
}

// savedRecord is a recorded verdict as read back. A record that does not decode into it is not reused.
type savedRecord struct {
	CLIVersion  string    `json:"cliVersion"`
	Unverified  string    `json:"unverified"`
	Failures    []Failure `json:"failures"`
	Previous    []string  `json:"previous"`
	GatewayRows int       `json:"gatewayRows"`
}

// maxRecordSize bounds the read of a recorded verdict, and with it the record ForCLI publishes; a larger file is
// not reused and is replaced.
const maxRecordSize = 1 << 20

// readRecord reads the recorded verdict. It reports false without an error when there is no record, or when a
// regular record is larger than [maxRecordSize] or does not decode, so that it is probed again and replaced. The
// file is opened without blocking and the opened handle is checked, so a name that is not a regular file (a FIFO,
// a device, a directory) is an error before any read; so is any other failure to open or read it.
func readRecord(file string) (savedRecord, bool, error) {
	f, err := os.OpenFile(file, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return savedRecord{}, false, nil
	}
	if err != nil {
		return savedRecord{}, false, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return savedRecord{}, false, err
	}
	if !info.Mode().IsRegular() {
		return savedRecord{}, false, &atomicfile.NonRegularError{Path: file}
	}
	data, err := io.ReadAll(io.LimitReader(f, maxRecordSize+1))
	if err != nil {
		return savedRecord{}, false, err
	}
	if len(data) > maxRecordSize {
		return savedRecord{}, false, nil
	}
	var saved savedRecord
	if err := json.Unmarshal(data, &saved, jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true)); err != nil {
		return savedRecord{}, false, nil
	}
	return saved, true, nil
}

// verifiedRecord is the recorded layout of a verified verdict: its lists and count are always written.
type verifiedRecord struct {
	CLIVersion  string    `json:"cliVersion"`
	CheckedAt   int64     `json:"checkedAt"`
	Failures    []Failure `json:"failures"`
	Previous    []string  `json:"previous"`
	GatewayRows int       `json:"gatewayRows"`
}

// unverifiedRecord is the recorded layout of an unverified verdict: only its reason follows the common fields.
type unverifiedRecord struct {
	CLIVersion string `json:"cliVersion"`
	CheckedAt  int64  `json:"checkedAt"`
	Unverified string `json:"unverified"`
}

// encodeRecord lays out the record of a verdict, two-space indented with one final line ending.
func encodeRecord(cliVersion string, checkedAt int64, result Result) ([]byte, error) {
	if result.Unverified != "" {
		return jsonx.EncodeState(unverifiedRecord{CLIVersion: cliVersion, CheckedAt: checkedAt, Unverified: result.Unverified})
	}
	record := verifiedRecord{CLIVersion: cliVersion, CheckedAt: checkedAt, Failures: result.Failures, Previous: result.Previous, GatewayRows: result.GatewayRows}
	if record.Failures == nil {
		record.Failures = []Failure{}
	}
	if record.Previous == nil {
		record.Previous = []string{}
	}
	return jsonx.EncodeState(record)
}

// Lines formats failure-only or full report lines without trailing line endings.
func Lines(result Result, failuresOnly bool) []string {
	if result.Unverified != "" {
		return []string{"model-gateway: /model check UNVERIFIED: " + result.Unverified}
	}
	var lines []string
	for _, f := range result.Failures {
		actual := "nothing (no row)"
		if f.Actual != nil && *f.Actual != "" {
			actual = *f.Actual
		}
		lines = append(lines, fmt.Sprintf(`model-gateway: /model "%s" row runs %s behind the gateway, but Claude Code's own %s is %s`, familyLabel(f.Family), actual, f.Family, f.Expected))
	}
	if result.GatewayRows == 0 {
		lines = append(lines, "model-gateway: /model shows no Codex or Grok rows behind the gateway")
	}
	if failuresOnly || len(lines) != 0 {
		return lines
	}
	var upstream string
	if len(result.Previous) != 0 {
		upstream = fmt.Sprintf(`; upstream: Claude Code still lists Anthropic's older server row(s) %s, shown as "(previous)"`, strings.Join(result.Previous, ", "))
	}
	return []string{fmt.Sprintf("model-gateway: /model check ok: Fable, Opus and Sonnet rows match Claude Code's own models; %d Codex/Grok rows%s", result.GatewayRows, upstream)}
}

// familyLabel capitalizes the first letter of a family name.
func familyLabel(family string) string {
	_, size := utf8.DecodeRuneInString(family)
	return strings.ToUpper(family[:size]) + family[size:]
}
