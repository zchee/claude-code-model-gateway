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

package localprov_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"math/big"
	"net"
	"net/http/httptrace"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/localprov"
)

// namedDeadline is the configured probe deadline of the rows that end at it.
const namedDeadline = 600 * time.Millisecond

// A row ends PASS, FAIL or UNDETERMINED. FAIL is a violation the row proved by independent evidence, or a mismatch
// once the row's stimulus qualified; UNDETERMINED is a missing stimulus or fixture prerequisite, so the row can neither
// pass nor show a mismatch. A row process runs one row, so its record reads these two as that row's; the shared test
// process never reads them.
var (
	// rowViolations counts the violations reported through violation.
	rowViolations atomic.Int64
	// firstFailureUndetermined is set when a row's first failure was an undetermined ending.
	firstFailureUndetermined atomic.Bool
	// rowProcessID is the row this process runs when it is a row process, and nil in the shared test process.
	rowProcessID atomic.Pointer[string]
)

// undetermined ends a row whose stimulus or fixture prerequisite is missing. A row that has already failed keeps that
// failure and ends without the undetermined text, so one row never reports both for one assertion.
func undetermined(t *testing.T, format string, args ...any) {
	t.Helper()
	if t.Failed() {
		t.FailNow()
	}
	firstFailureUndetermined.Store(true)
	t.Fatalf("undetermined: "+format, args...)
}

// violation reports a failure the row proved by independent evidence. It stays a failure whatever the row observes
// later, an undetermined ending included: in a row process it also prints an interim record saying fail at once, so
// the parent keeps the failure even when the process never reaches its terminal record.
func violation(t *testing.T, format string, args ...any) {
	t.Helper()
	rowViolations.Add(1)
	t.Errorf(format, args...)
	if id := rowProcessID.Load(); id != nil {
		fmt.Printf("%s %s fail\n", rowInterimPrefix, *id)
	}
}

// The rows that replace the process's default resolver, and the row whose dial override returns nothing, each run in
// a row process of their own. runRowProcess starts the current test binary again, selecting only
// TestProbeNamedRowProcess and naming one row of rowProcessRows. The row process installs the row's resolver before
// the row starts anything, runs the row, prints one terminal record after the row's last cleanup, and exits. It never
// restores the default resolver: any reader of the variable in that process, up to the process's exit, sees the row's
// loopback-only resolver, and no other test runs there. A probe that panics ends only its row process.
const (
	// rowProcessVar names the row a row process runs.
	rowProcessVar = "LOCALPROV_NAMED_ROW"
	// rowProcessSelector selects the row process's entry test, and only it.
	rowProcessSelector = "^TestProbeNamedRowProcess$"
	// rowRecordPrefix starts the one terminal record a row process prints after the row's last cleanup: the prefix,
	// the row identifier and the verdict, pass, fail or undetermined, separated by single spaces.
	rowRecordPrefix = "localprov-row-record:"
	// rowInterimPrefix starts a record, in the same form, printed before the row's end: one saying fail at each
	// violation, and one the watchdog prints before it ends the process.
	rowInterimPrefix = "localprov-row-interim:"
	// rowWatchdogStatus is the exit status of a row process its watchdog ended.
	rowWatchdogStatus = 86
	// venueRefusedStatus is the exit status of a test process the venue check refused before any test ran.
	venueRefusedStatus = 97
	// rowChildBudget bounds a row process from the start of its entry test: the sum of a row's bounded waits, with a
	// margin. The process's watchdog ends it when the budget is spent.
	rowChildBudget = 2 * time.Minute
	// rowBootstrapAllowance bounds a row process's start up to its entry test: the venue check runs at most three
	// read-only queries, each bounded to 10 s with a wait delay of 1 s of its own.
	rowBootstrapAllowance = 45 * time.Second
	// rowWaitDelay bounds how long the parent waits for a row process's output pipe once the process ended or was
	// killed.
	rowWaitDelay = 5 * time.Second
)

// rowProcessRow is one row that runs in a row process of its own.
type rowProcessRow struct {
	// resolver is whether the row process installs the row's resolver before the row starts.
	resolver bool
	run      func(t *testing.T, res *namedResolver)
}

// rowProcessRows is the fixed dispatch table of the row processes, by row identifier.
var rowProcessRows = map[string]rowProcessRow{
	"named-plain-llama-window": {resolver: true, run: func(t *testing.T, res *namedResolver) {
		runNamedPlainRow(t, res, llamaLocalProbe, targetAnswers, 0)
	}},
	"named-plain-llama-window-held-answer": {resolver: true, run: func(t *testing.T, res *namedResolver) {
		runNamedPlainRow(t, res, llamaLocalProbe, targetAnswersHeld, 0)
	}},
	"named-plain-studio-models": {resolver: true, run: func(t *testing.T, res *namedResolver) {
		runNamedPlainRow(t, res, studioLocalProbe, targetAnswers, 0)
	}},
	"named-plain-caller-ended": {resolver: true, run: func(t *testing.T, res *namedResolver) {
		runNamedPlainRow(t, res, studioLocalProbe, targetCancels, time.Minute)
	}},
	"named-plain-first-url-timeout": {resolver: true, run: func(t *testing.T, res *namedResolver) {
		runNamedPlainRow(t, res, studioLocalProbe, targetStalls, namedDeadline)
	}},
	"named-https-untrusted-certificate": {resolver: true, run: runNamedHTTPSUntrustedRow},
	"non-ascii-redirect":                {resolver: true, run: runNonASCIIRedirectRow},
	"scoped-mapped-literal": {resolver: true, run: func(t *testing.T, res *namedResolver) {
		runScopedMappedLiteralRow(t, res, holdNone)
	}},
	"scoped-mapped-literal-held-answer": {resolver: true, run: func(t *testing.T, res *namedResolver) {
		runScopedMappedLiteralRow(t, res, holdBeforeSent)
	}},
	"named-https-silent-handshake": {resolver: true, run: runSilentHandshakeRow},
	"dial-override-nothing":        {run: runDialOverrideNothingRow},
}

// TestProbeNamedRowProcess is the entry of a row process. In a test process runRowProcess did not start it does
// nothing: it needs both the row variable and the exact selector. In a row process it rejects an unknown row, starts
// its watchdog, installs the row's resolver, when the row has one, before the row starts anything, and runs the row on
// its own *testing.T. It launches nothing.
func TestProbeNamedRowProcess(t *testing.T) {
	id, ok := os.LookupEnv(rowProcessVar)
	if !ok || !rowProcessSelected() {
		return
	}
	row, known := rowProcessRows[id]
	if !known {
		t.Fatalf("fixture failure: the row process was asked for the unknown row %q", id)
	}
	rowProcessID.Store(&id)
	watchdog := time.AfterFunc(rowChildBudget, func() {
		fmt.Printf("%s %s %s\n", rowInterimPrefix, id, rowVerdict(t))
		os.Exit(rowWatchdogStatus)
	})
	// Registered first, so it runs after every cleanup of the row: the record follows the row's whole cleanup.
	t.Cleanup(func() {
		if watchdog.Stop() {
			fmt.Printf("%s %s %s\n", rowRecordPrefix, id, rowVerdict(t))
		}
	})
	var res *namedResolver
	if row.resolver {
		res = startNamedResolver(t)
	}
	row.run(t, res)
}

// rowProcessSelected reports whether this test process was started with exactly the row process's selector.
func rowProcessSelected() bool {
	f := flag.Lookup("test.run")
	return f != nil && f.Value.String() == rowProcessSelector
}

// rowVerdict is the verdict of the row this row process runs, as far as it is known.
func rowVerdict(t *testing.T) string {
	switch {
	case rowViolations.Load() > 0:
		return "fail"
	case !t.Failed():
		return "pass"
	case firstFailureUndetermined.Load():
		return "undetermined"
	}
	return "fail"
}

// coverageDir returns the directory this test binary writes its coverage data to, the venue's designated output
// directory, when it collects coverage, and "" otherwise.
func coverageDir() string {
	if testing.CoverMode() == "" {
		return ""
	}
	if f := flag.Lookup("test.gocoverdir"); f != nil {
		return f.Value.String()
	}
	return ""
}

// runRowProcess runs the row id in a row process of its own and reports the row's verdict under t, whose name is the
// row's full name. It is the only process launch of this file.
//
// Owner and bounds: t owns exactly one direct child, the current test binary at its absolute path, started without a
// shell by exec.CommandContext from t.Context() with a deadline that covers the venue check's start, the row process's
// budget and the waits for its output. The only signal is the one CommandContext sends through the child's process
// handle when that deadline passes, a kill; WaitDelay bounds the wait for the output pipe once the child ended. A child
// that started is reaped by the one Wait below, on every path. The venue check at the start of the child owns its own
// bounded read-only helper processes; the row does not reap those.
//
// Arguments: the exact selector of the entry test, one iteration and streamed logs, and, when this binary collects
// coverage into a directory, that directory. Environment, nothing inherited: the row variable naming id, TMPDIR set to
// a directory of t's own, and GOCOVERDIR set to the coverage directory when there is one.
//
// Verdict: PASS only from exactly one terminal record for id saying pass and a child that exited with status 0. A
// record for id saying fail, terminal or interim, is FAIL whatever else happened, a timeout or a crash included. A refusal by the venue
// check, status 97 before any record, is reported as that, not as a row verdict. Every other ending, a timeout, the
// watchdog, a crash, a missing, malformed or ambiguous record, or a record saying undetermined, is UNDETERMINED with
// its reason, and the child's output is reported with it.
func runRowProcess(t *testing.T, id string) {
	t.Helper()
	if _, ok := rowProcessRows[id]; !ok {
		t.Fatalf("fixture failure: no row process row is named %q", id)
	}
	if _, nested := os.LookupEnv(rowProcessVar); nested {
		t.Fatal("fixture failure: a row process does not launch another row")
	}
	exe, err := os.Executable()
	if err != nil || !filepath.IsAbs(exe) {
		undetermined(t, "locate the test binary at an absolute path: %q, %v", exe, err)
	}
	dir := t.TempDir()
	args := []string{"-test.run=" + rowProcessSelector, "-test.count=1", "-test.v=true"}
	env := []string{rowProcessVar + "=" + id, "TMPDIR=" + dir}
	if cover := coverageDir(); cover != "" {
		args = append(args, "-test.gocoverdir="+cover)
		env = append(env, "GOCOVERDIR="+cover)
	}
	limit := rowBootstrapAllowance + rowChildBudget + 2*rowWaitDelay
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, args...)
	cmd.Env = env
	cmd.Dir = dir
	cmd.WaitDelay = rowWaitDelay
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		undetermined(t, "start the row process for %s: %v", id, err)
	}
	waitErr := cmd.Wait()
	killed := ctx.Err() != nil
	output := out.String()
	status := 0
	if waitErr != nil {
		status = -1
		if exitErr, ok := errors.AsType[*exec.ExitError](waitErr); ok {
			status = exitErr.ExitCode()
		}
	}
	terminal, interim, malformed := parseRowRecords(output)
	if status == venueRefusedStatus && !killed && len(terminal) == 0 && len(interim) == 0 {
		t.Fatalf("venue admission failure, not a row verdict: the row process for %s exited with status %d before the row ran:\n%s", id, status, output)
	}
	failed := func(r rowRecord) bool { return r.id == id && r.verdict == "fail" }
	if slices.ContainsFunc(terminal, failed) || slices.ContainsFunc(interim, failed) {
		violation(t, "FAIL: the row process for %s recorded a violation (it ended with %v):\n%s", id, waitErr, output)
		return
	}
	var reason string
	switch {
	case killed:
		reason = fmt.Sprintf("the row process had not ended %v after it started and was killed", limit)
	case status == rowWatchdogStatus:
		reason = fmt.Sprintf("the row process's watchdog ended it %v after its entry test started", rowChildBudget)
	case len(malformed) > 0:
		reason = fmt.Sprintf("the row process printed malformed record lines %q", malformed)
	case len(interim) > 0:
		reason = fmt.Sprintf("the row process printed %d interim record(s) without a failure or the watchdog's status", len(interim))
	case len(terminal) != 1:
		reason = fmt.Sprintf("the row process printed %d terminal records, want exactly one", len(terminal))
	case terminal[0].id != id:
		reason = fmt.Sprintf("the row process's record names the row %q", terminal[0].id)
	case terminal[0].verdict == "undetermined":
		reason = "the row reported a missing stimulus or fixture prerequisite"
	case waitErr != nil:
		reason = fmt.Sprintf("the row recorded pass, but the row process ended with %v", waitErr)
	}
	if reason != "" {
		undetermined(t, "%s (row %s):\n%s", reason, id, output)
	}
	t.Logf("the row process for %s passed:\n%s", id, output)
}

// rowRecord is one record line of a row process.
type rowRecord struct {
	id, verdict string
}

// parseRowRecords returns the terminal and the interim records of a row process's output, and every line that starts
// like a record but is not one. Only a line whose first byte starts a record prefix is a record; the test framework
// indents every logged line.
func parseRowRecords(output string) (terminal, interim []rowRecord, malformed []string) {
	for line := range strings.Lines(output) {
		line = strings.TrimRight(line, "\r\n")
		for _, kind := range []struct {
			prefix string
			into   *[]rowRecord
		}{{rowRecordPrefix, &terminal}, {rowInterimPrefix, &interim}} {
			rest, ok := strings.CutPrefix(line, kind.prefix)
			if !ok {
				continue
			}
			fields := strings.Split(rest, " ")
			if len(fields) != 3 || fields[0] != "" || fields[1] == "" || !slices.Contains([]string{"pass", "fail", "undetermined"}, fields[2]) {
				malformed = append(malformed, line)
				continue
			}
			*kind.into = append(*kind.into, rowRecord{id: fields[1], verdict: fields[2]})
		}
	}
	return terminal, interim, malformed
}

// waitUntil polls done until it reports true or limit has passed, and reports its last answer.
func waitUntil(limit time.Duration, done func() bool) bool {
	deadline := time.Now().Add(limit)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for !done() {
		if time.Now().After(deadline) {
			return done()
		}
		<-ticker.C
	}
	return true
}

// awaitReturn reports whether the probe of run returned within limit. Unlike probeRun.wait it reports nothing, so a
// row first establishes its stimulus and only then calls a probe that has not returned a failure.
func awaitReturn(run *probeRun, limit time.Duration) bool {
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case <-run.done:
		return true
	case <-timer.C:
		select {
		case <-run.done:
			return true
		default:
			return false
		}
	}
}

// returnedTick is the event clock's number of run's return, or 0 when run is nil or has not returned.
func returnedTick(run *probeRun) int64 {
	if run == nil {
		return 0
	}
	select {
	case <-run.done:
		return run.returnedAt
	default:
		return 0
	}
}

// sideOfReturn describes on which side of the probe's return, numbered returned on the row's event clock, an event
// numbered at was recorded.
func sideOfReturn(at, returned int64) string {
	switch {
	case returned == 0:
		return "while the probe had not returned"
	case at < returned:
		return "before the probe returned"
	}
	return "after the probe returned"
}

// stampOnce records the current time in p unless p already holds one.
func stampOnce(p *atomic.Pointer[time.Time]) {
	now := time.Now()
	p.CompareAndSwap(nil, &now)
}

// fixtureDialer returns the dialer of every connection the fixture itself makes. Its resolver refuses every lookup,
// so a fixture dial reaches only the numeric address it names and never reads the process's default resolver.
func fixtureDialer() *net.Dialer {
	return &net.Dialer{Resolver: &net.Resolver{PreferGo: true, Dial: func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("the fixture's dialer resolves no name")
	}}}
}

// namedURL is scheme://host:port followed by path, for a host that is a DNS name.
func namedURL(scheme, host string, port uint16, path string) string {
	return scheme + "://" + net.JoinHostPort(host, strconv.Itoa(int(port))) + path
}

// studioNamedLookup configures the LM Studio probe with origin.
func studioNamedLookup(origin string) func(string) (string, bool) {
	return mapLookup(map[string]string{"CCP_LMSTUDIO_BASE_URL": origin})
}

// redirectOrigin is a loopback server whose every response is a 302 redirect with Content-Length: 0 and
// Connection: close, recording when the first redirect write completed.
type redirectOrigin struct {
	srv    *peerServer
	sentAt atomic.Pointer[time.Time]
}

// startRedirectOrigin starts a peerServer whose every request is answered with a 302 to location, written in one write
// with Content-Length: 0 and Connection: close, recording sentAt before marking the connection sent.
func startRedirectOrigin(t *testing.T, location string) *redirectOrigin {
	t.Helper()
	o := &redirectOrigin{}
	o.srv = startPeerServer(t, redirectTo(location, &o.sentAt))
	return o
}

// redirectTo answers every request with a 302 to location, written in one write with Content-Length: 0 and
// Connection: close, records sentAt when the write completes, and marks the connection sent.
func redirectTo(location string, sentAt *atomic.Pointer[time.Time]) func(*peerServer, *peerConn, string) {
	return func(_ *peerServer, c *peerConn, _ string) {
		if c.write([]byte("HTTP/1.1 302 Found\r\nLocation: "+location+"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")) == nil {
			stampOnce(sentAt)
			c.sent.Store(true)
		}
	}
}

// acceptedConns returns the connections srv has accepted so far.
func acceptedConns(srv *peerServer) []*peerConn {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	return slices.Clone(srv.conns)
}

// awaitSent waits, bounded by abandonWaitLimit, until srv has written its intended answer on one of its connections,
// and reports whether it has. A responder marks the answer right after its write returns, which can be just after
// the client has read it.
func awaitSent(srv *peerServer) bool {
	return waitUntil(abandonWaitLimit, func() bool { return anySent(acceptedConns(srv)) })
}

// answerHold is where a held answering target stops until the fixture releases it. Held after its answer's write, the
// target lets the probe read the whole framed answer and return while it has not yet published that answer; held
// before the write, it lets the fixture take a moment the write is known to follow.
type answerHold int

const (
	// holdNone never stops.
	holdNone answerHold = iota
	// holdBeforeWrite stops once the target received the request, before it writes the answer.
	holdBeforeWrite
	// holdBeforeSent stops after the answer's write succeeded, before the target marks the connection sent.
	holdBeforeSent
	// holdBeforeStamp stops after the target marked the connection sent, before it publishes the time its write
	// completed.
	holdBeforeStamp
)

// answerStage is how far an answering target got with the requests it answered.
type answerStage int32

const (
	// stageIdle: the target has not begun to answer a request.
	stageIdle answerStage = iota
	// stageWriting: the target is writing its answer.
	stageWriting
	// stageWritten: the target wrote its answer and has not published it.
	stageWritten
	// stagePublished: the target published the outcome of its first answer.
	stagePublished
)

func (s answerStage) String() string {
	switch s {
	case stageIdle:
		return "had not begun to answer a request"
	case stageWriting:
		return "was still writing its answer"
	case stageWritten:
		return "had written its answer and not yet published it"
	case stagePublished:
		return "had published its answer's outcome"
	}
	return "was at the unknown stage " + strconv.Itoa(int(s))
}

// answerFinding is what answerEvidence.await found.
type answerFinding int

const (
	// answerInTime: the target finished writing its answer by the progress boundary.
	answerInTime answerFinding = iota
	// answerLate: the target finished writing its answer after the progress boundary.
	answerLate
	// answerMissing: the target's write of its answer failed, or the target had not published the outcome of its
	// answer when the wait's bound passed.
	answerMissing
)

func (f answerFinding) String() string {
	switch f {
	case answerInTime:
		return "in time"
	case answerLate:
		return "late"
	case answerMissing:
		return "missing"
	}
	return "unknown finding " + strconv.Itoa(int(f))
}

// answerEvidence is the responder of a target that answers with body, and what it publishes about the first answer it
// wrote. The responder writes the answer as answeringPeer writes it and captures the time the write completed; once the
// write succeeded it marks the connection sent, and on every path it then publishes, at once, the write's outcome and
// on success that captured time as answeredAt, by closing published. The probe can read the answer's last byte and
// return before any of that, because nothing joins the responder's goroutine to the probe's return, so a row reads
// this evidence only through await. A hold delays the publication only: the time it publishes is the one captured
// before the hold.
type answerEvidence struct {
	body []byte
	// holdAt is where the responder stops until release is closed; it closes held when it stops there.
	holdAt   answerHold
	release  chan struct{}
	heldOnce sync.Once
	held     chan struct{}
	// releaseOnWait is whether await releases the held responder once it found nothing published and begins to wait.
	releaseOnWait bool
	releaseOnce   sync.Once
	// startTimer, when set, starts the bound of await's wait in place of a real timer: it returns the channel that
	// ends the wait and the timer's stop.
	startTimer func(d time.Duration) (<-chan time.Time, func() bool)

	stage      atomic.Int32
	answeredAt atomic.Pointer[time.Time]
	// waited is whether await found nothing published and waited for the publication.
	waited atomic.Bool

	publishOnce sync.Once
	published   chan struct{}
	// writeErr is the error of the first answer's write; it is written, with answeredAt, before published is closed.
	writeErr error
}

// newAnswerEvidence returns the evidence of a target that answers with body, held at holdAt.
func newAnswerEvidence(body []byte, holdAt answerHold, releaseOnWait bool) *answerEvidence {
	return &answerEvidence{body: body, holdAt: holdAt, release: make(chan struct{}), held: make(chan struct{}), releaseOnWait: releaseOnWait, published: make(chan struct{})}
}

// unhold lets a held responder go on. It runs once: from await, from the row before it stops the target, as the first
// stop of the probe's cleanup, and as a cleanup registered right after the target started, each before the target is
// joined.
func (a *answerEvidence) unhold() {
	a.releaseOnce.Do(func() { close(a.release) })
}

func (a *answerEvidence) pause(at answerHold) {
	if a.holdAt != at {
		return
	}
	a.heldOnce.Do(func() { close(a.held) })
	<-a.release
}

// awaitHeld reports whether the responder stopped at its hold within limit.
func (a *answerEvidence) awaitHeld(limit time.Duration) bool {
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case <-a.held:
		return true
	case <-timer.C:
		select {
		case <-a.held:
			return true
		default:
			return false
		}
	}
}

// respond answers the request on c with the evidence's body and publishes the outcome of the first answer.
func (a *answerEvidence) respond(_ *peerServer, c *peerConn, _ string) {
	a.pause(holdBeforeWrite)
	a.stage.CompareAndSwap(int32(stageIdle), int32(stageWriting))
	err := writeAnswer(c, a.body)
	var writtenAt time.Time
	if err == nil {
		writtenAt = time.Now()
		a.stage.CompareAndSwap(int32(stageWriting), int32(stageWritten))
		a.pause(holdBeforeSent)
		c.sent.Store(true)
		a.pause(holdBeforeStamp)
	}
	a.publishOnce.Do(func() {
		a.writeErr = err
		if err == nil {
			a.answeredAt.Store(&writtenAt)
		}
		a.stage.Store(int32(stagePublished))
		close(a.published)
	})
}

// requireWaitedFor reports a verdict on a held target that found the answer without waiting for its publication, or
// that returned while the target had not published it.
func (a *answerEvidence) requireWaitedFor(t *testing.T) {
	t.Helper()
	if !a.waited.Load() {
		t.Error("the verdict found the held target's answer without waiting for its publication")
	}
	select {
	case <-a.published:
	default:
		t.Error("the verdict returned while the held target had not published its answer")
	}
}

func (a *answerEvidence) timer(d time.Duration) (<-chan time.Time, func() bool) {
	if a.startTimer != nil {
		return a.startTimer(d)
	}
	timer := time.NewTimer(d)
	return timer.C, timer.Stop
}

// await waits, bounded by limit, until the target published the outcome of its first answer, and reports what it found
// with the reason a row gives for any finding but answerInTime. The answer is in time when the time the target
// captured as its write completed is not after by, however late the target published it; who names the target and
// start is the probe's start, from which the reason measures. A target that published no outcome within limit is
// reported with how far it got, the requests srv parsed and the state the probe of run returned.
func (a *answerEvidence) await(who string, srv *peerServer, run *probeRun, start, by time.Time, limit time.Duration) (answerFinding, string) {
	select {
	case <-a.published:
	default:
		a.waited.Store(true)
		if a.releaseOnWait {
			a.unhold()
		}
		expired, stop := a.timer(limit)
		defer stop()
		select {
		case <-a.published:
		case <-expired:
			select {
			case <-a.published:
			default:
				return answerMissing, fmt.Sprintf("%s accepted the probe's connection but never finished writing an answer: %v after the row began to wait for it, it %s; requests it parsed: %q; the probe %s", who, limit, answerStage(a.stage.Load()), srv.requestLog(), probeReturn(run))
			}
		}
	}
	if a.writeErr != nil {
		return answerMissing, fmt.Sprintf("%s accepted the probe's connection but never finished writing an answer: its write failed: %v; requests it parsed: %q; the probe %s", who, a.writeErr, srv.requestLog(), probeReturn(run))
	}
	if at := a.answeredAt.Load(); at.After(by) {
		return answerLate, fmt.Sprintf("%s finished writing its answer %v after the probe started, later than %v", who, at.Sub(start), by.Sub(start))
	}
	return answerInTime, ""
}

// probeReturn describes the state the probe of run returned, or that it had not returned.
func probeReturn(run *probeRun) string {
	select {
	case <-run.done:
		return fmt.Sprintf("returned %+v", run.state)
	default:
		return "had not returned"
	}
}

// requireAcceptLoop proves, before the probe starts and independently of it, that srv's accept loop serves: a control
// connection the fixture dials to srv is accepted and recorded, and then ends from the client side. It returns the
// control connection's client address, which the row excludes from what the probe reached. A listener that was only
// bound is not that proof; the row is undetermined without it.
func requireAcceptLoop(t *testing.T, srv *peerServer) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), abandonWaitLimit)
	defer cancel()
	conn, err := fixtureDialer().DialContext(ctx, "tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(srv.port))))
	if err != nil {
		undetermined(t, "a control connection to the target's listener failed: %v", err)
	}
	control := conn.LocalAddr().String()
	find := func() *peerConn {
		for _, c := range acceptedConns(srv) {
			if c.remoteAddr == control {
				return c
			}
		}
		return nil
	}
	accepted := waitUntil(abandonWaitLimit, func() bool { return find() != nil })
	_ = conn.Close()
	if !accepted {
		undetermined(t, "the target's accept loop had not accepted a control connection %v after it was dialled", abandonWaitLimit)
	}
	ended := waitUntil(abandonWaitLimit, func() bool {
		c := find()
		if c == nil {
			return false
		}
		select {
		case <-c.ended:
			return true
		default:
			return false
		}
	})
	if !ended {
		undetermined(t, "the target had not seen its control connection end %v after the fixture closed it", abandonWaitLimit)
	}
	return control
}

// probeConns returns the connections srv accepted other than the control connection whose client address is control.
func probeConns(srv *peerServer, control string) []*peerConn {
	return slices.DeleteFunc(acceptedConns(srv), func(c *peerConn) bool { return c.remoteAddr == control })
}

// traceKind is the kind of a client-side event the probe's trace reported.
type traceKind int

const (
	// traceDNSStart is a lookup the probe began; host is the name it looks up.
	traceDNSStart traceKind = iota
	// traceDNSDone is the end of a lookup; loopbackOnly is whether it answered without error with exactly the unzoned
	// 127.0.0.1.
	traceDNSDone
)

// traceEvent is one event the probe's trace reported, numbered on the row's event clock and timed when its callback
// recorded it.
type traceEvent struct {
	kind         traceKind
	at           int64
	when         time.Time
	host         string
	loopbackOnly bool
}

// probeTrace records, through httptrace on the context the row hands the probe, every lookup the probe began and how it
// ended. A probe whose requests do not carry the caller's values reports none of them, and a row that needs them ends
// undetermined.
type probeTrace struct {
	clock *eventClock

	mu     sync.Mutex
	events []traceEvent
	// reportedLookups is how many of the lookups the probe began a row has already reported.
	reportedLookups int
}

func newProbeTrace(clock *eventClock) *probeTrace {
	return &probeTrace{clock: clock}
}

// add numbers e under the trace's lock, so the order of the events is the order of their numbers.
func (p *probeTrace) add(e traceEvent) {
	p.mu.Lock()
	defer p.mu.Unlock()
	e.at, e.when = p.clock.tick(), time.Now()
	p.events = append(p.events, e)
}

// context returns ctx carrying the trace.
func (p *probeTrace) context(ctx context.Context) context.Context {
	loopback := net.IPv4(127, 0, 0, 1)
	return httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		DNSStart: func(info httptrace.DNSStartInfo) { p.add(traceEvent{kind: traceDNSStart, host: info.Host}) },
		DNSDone: func(info httptrace.DNSDoneInfo) {
			only := info.Err == nil && len(info.Addrs) == 1 && info.Addrs[0].IP.Equal(loopback) && info.Addrs[0].Zone == ""
			p.add(traceEvent{kind: traceDNSDone, loopbackOnly: only})
		},
	})
}

// lookupStarted returns the first start of a lookup of name recorded by the trace.
func (p *probeTrace) lookupStarted(name string) (traceEvent, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, e := range p.events {
		if e.kind == traceDNSStart && strings.EqualFold(e.host, name) {
			return e, true
		}
	}
	return traceEvent{}, false
}

// lookupAnswered returns the first end of a lookup of name that answered exactly the unzoned 127.0.0.1.
func (p *probeTrace) lookupAnswered(name string) (traceEvent, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	last := ""
	for _, e := range p.events {
		switch e.kind {
		case traceDNSStart:
			last = e.host
		case traceDNSDone:
			if e.loopbackOnly && strings.EqualFold(last, name) {
				return e, true
			}
		}
	}
	return traceEvent{}, false
}

// newLookups returns the lookups the probe began that no earlier call returned.
func (p *probeTrace) newLookups() []traceEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	var lookups []traceEvent
	for _, e := range p.events {
		if e.kind == traceDNSStart {
			lookups = append(lookups, e)
		}
	}
	fresh := slices.Clone(lookups[p.reportedLookups:])
	p.reportedLookups = len(lookups)
	return fresh
}

// requireRedirectSent ends the row as undetermined unless origin finished writing its redirect by by.
func requireRedirectSent(t *testing.T, origin *redirectOrigin, start, by time.Time) {
	t.Helper()
	if !awaitSent(origin.srv) {
		undetermined(t, "the origin never finished writing its redirect")
	}
	sentAt := origin.sentAt.Load()
	switch {
	case sentAt == nil:
		undetermined(t, "the origin never recorded when its redirect write completed")
	case sentAt.After(by):
		undetermined(t, "the origin finished writing its redirect %v after the probe started, later than %v", sentAt.Sub(start), by.Sub(start))
	}
}

// originClosedBy reports whether an origin connection that set sent has ended from the client side by by. It checks
// c.ended non-blockingly so it never sleeps or races on c.endedAt or c.endedByFixture.
func originClosedBy(origin *peerServer, by time.Time) bool {
	for _, c := range acceptedConns(origin) {
		if !c.sent.Load() {
			continue
		}
		select {
		case <-c.ended:
			if !c.endedByFixture && !c.endedAt.After(by) {
				return true
			}
		default:
		}
	}
	return false
}

// requireRedirectRead ends the row as undetermined unless origin finished writing its redirect by by and at least one
// client-side progress proof occurred by by: the origin connection that sent the redirect ended from the client side
// by by, or clientProof reported true.
func requireRedirectRead(t *testing.T, origin *redirectOrigin, start, by time.Time, clientProof func() bool) {
	t.Helper()
	requireRedirectSent(t, origin, start, by)
	if originClosedBy(origin.srv, by) || (clientProof != nil && clientProof()) {
		return
	}
	undetermined(t, "no client-side proof showed the probe consumed the origin's redirect within %v", by.Sub(start))
}

// requireDialedRedirectRead ends the row as undetermined unless origin finished writing its redirect by by and the
// probe's dial override recorded a non-empty Read on one of its connections by by.
func requireDialedRedirectRead(t *testing.T, origin *redirectOrigin, dial *loopbackDial, start, by time.Time) {
	t.Helper()
	requireRedirectSent(t, origin, start, by)
	conns, _ := dial.snapshot()
	var earliest *time.Time
	for _, c := range conns {
		if at := c.firstReadAt.Load(); at != nil && (earliest == nil || at.Before(*earliest)) {
			earliest = at
		}
	}
	switch {
	case earliest == nil:
		undetermined(t, "the probe read no response bytes on a connection to the origin, so the client was not seen to receive the redirect")
	case earliest.After(by):
		undetermined(t, "the probe read the origin's redirect %v after it started, later than %v", earliest.Sub(start), by.Sub(start))
	}
}

// requireLookupAnswered ends the row as undetermined unless the row's resolver received a question for name during
// the probe and the probe's trace reported, by by, a lookup of name that answered exactly the unzoned 127.0.0.1. A
// question the responder received is not, alone, an answer the client accepted.
func requireLookupAnswered(t *testing.T, rec resolverRecord, trace *probeTrace, name string, start, by time.Time) {
	t.Helper()
	if !rec.asked(name) {
		undetermined(t, "the row's resolver received no question for %s during the probe", name)
	}
	ev, ok := trace.lookupAnswered(name)
	switch {
	case !ok:
		undetermined(t, "the probe's trace reported no lookup of %s that answered exactly 127.0.0.1", name)
	case ev.when.After(by):
		undetermined(t, "the probe's lookup of %s answered %v after the probe started, later than %v", name, ev.when.Sub(start), by.Sub(start))
	}
}

// resolverPhase is the period of a row in which its DNS responder received a question.
type resolverPhase int32

const (
	// phasePreflight is the row's own lookup of the fixture name, before anything else of the row starts.
	phasePreflight resolverPhase = iota
	// phaseProbe is everything from the end of that lookup on.
	phaseProbe
)

const (
	// dnsTypeA is the DNS type of an IPv4 address record.
	dnsTypeA = 1
	// dnsClassIN is the DNS class of the internet.
	dnsClassIN = 1
	// dnsRcodeNameError is the DNS response code for a name that does not exist.
	dnsRcodeNameError = 3
)

// dnsQuestion is one question the row's DNS responder received.
type dnsQuestion struct {
	// name is the queried name with its final dot.
	name   string
	qtype  uint16
	qclass uint16
	phase  resolverPhase
	// at is the event clock's number taken when the responder received the question.
	at int64
}

// hostsState is what a row saw of the hosts file that Go's own resolver reads before it asks DNS.
type hostsState struct {
	path   string
	exists bool
	size   int64
	mod    time.Time
}

// hostsPath is the hosts file Go's own resolver reads on this platform, or "" where a row does not inspect it. On
// those platforms, windows and plan9, no hosts admission is claimed.
func hostsPath() string {
	switch runtime.GOOS {
	case "windows", "plan9":
		return ""
	}
	return "/etc/hosts"
}

// readHosts records the hosts file and ends the row as undetermined when the file changed while it was read or lists
// any of names, with or without a final dot, as a name or an alias.
func readHosts(t *testing.T, names ...string) hostsState {
	t.Helper()
	s := hostsState{path: hostsPath()}
	if s.path == "" {
		return s
	}
	before, err := os.Stat(s.path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return s
	case err != nil:
		undetermined(t, "stat the hosts file %s: %v", s.path, err)
	}
	data, err := os.ReadFile(s.path)
	if err != nil {
		undetermined(t, "read the hosts file %s: %v", s.path, err)
	}
	after, err := os.Stat(s.path)
	if err != nil || after.Size() != before.Size() || !after.ModTime().Equal(before.ModTime()) {
		undetermined(t, "the hosts file %s changed while the row read it", s.path)
	}
	for line := range strings.Lines(string(data)) {
		line, _, _ = strings.Cut(line, "#")
		for field := range strings.FieldsSeq(line) {
			for _, name := range names {
				if strings.EqualFold(strings.TrimSuffix(field, "."), strings.TrimSuffix(name, ".")) {
					undetermined(t, "the hosts file %s lists %q, a spelling the row hands to resolution", s.path, name)
				}
			}
		}
	}
	s.exists, s.size, s.mod = true, after.Size(), after.ModTime()
	return s
}

// changed describes how the hosts file differs from s, or returns "" when it does not.
func (s hostsState) changed() string {
	if s.path == "" {
		return ""
	}
	info, err := os.Stat(s.path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		if s.exists {
			return "the hosts file " + s.path + " was removed"
		}
		return ""
	case err != nil:
		return "the hosts file " + s.path + " could not be inspected again (" + err.Error() + ")"
	case !s.exists:
		return "the hosts file " + s.path + " appeared"
	case info.Size() != s.size || !info.ModTime().Equal(s.mod):
		return "the hosts file " + s.path + " changed"
	}
	return ""
}

// namedResolver is the process's default resolver of a row process, installed before the row starts and never
// restored. It prefers Go's own client, and its dial hook ignores the server address it is given and connects to the
// row's DNS responder on 127.0.0.1 over TCP. The hook governs traffic only once a lookup has entered the Go resolver's
// DNS path: the hosts file is consulted before that, which the row's hosts admission covers, and a resolver backend
// that bypasses the replaced variable is outside what the row contains. The responder answers the row's fresh name
// under the reserved top-level domain test, and only that exact name of class IN, with the single IPv4 address
// 127.0.0.1; it gives an empty answer for any other type of that name and "no such name" for every other name,
// search-suffixed forms included; it never forwards. It records every question with its name, type and event clock
// number.
type namedResolver struct {
	// name is the fixture name with its final dot, as URLs and lookups carry it; host is the same name without it,
	// as certificates and the TLS server name carry it.
	name, host string
	hosts      hostsState
	phase      atomic.Int32
	// clock numbers the row's events: the responder's questions, the probe's trace and the probe's return.
	clock eventClock

	hooks     sync.WaitGroup
	wg        sync.WaitGroup
	closeOnce sync.Once

	mu        sync.Mutex
	ln        net.Listener
	fenced    bool
	questions []dnsQuestion
	malformed []string
	clients   []net.Conn
	served    []net.Conn
	// refusedEntries describes every entry of the dial hook it refused: before the responder listened, or after the
	// resolver was fenced.
	refusedEntries []string
	// reportedQuestions is how many of the questions a row has already looked at for violations.
	reportedQuestions int
}

// startNamedResolver installs, as the process's default resolver, a namedResolver for a fresh name, before anything
// else of the row reads the variable, and then resolves that name once. It runs only in a row process, before the row
// starts: the resolver stays installed until the process exits. Its cleanup, registered before the hosts admission,
// the responder's listener and the preflight, fences the dial hook, closes the responder and every connection, joins
// them, bounded, and reports what it could not account for; the fenced resolver stays installed.
func startNamedResolver(t *testing.T) *namedResolver {
	t.Helper()
	label := make([]byte, 8)
	_, _ = rand.Read(label)
	host := "probe-" + hex.EncodeToString(label) + ".test"
	r := &namedResolver{name: host + ".", host: host}
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: r.dial}
	t.Cleanup(func() { r.close(t) })
	r.hosts = readHosts(t, host)
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		undetermined(t, "listen for the row's DNS responder on loopback: %v", err)
	}
	r.mu.Lock()
	r.ln = ln
	r.mu.Unlock()
	r.wg.Add(1)
	go r.accept(ln)
	r.preflight(t)
	r.phase.Store(int32(phaseProbe))
	return r
}

// preflight resolves the fixture name once through the default resolver's LookupIPAddr, the lookup the standard
// dialer makes for a name (it reaches the same internal lookup with the dial's network in place of "ip"), bounded by
// abandonWaitLimit. The answer must be exactly the unzoned 127.0.0.1 and the responder must have received the name's
// IPv4 question, which shows that the row's responder answered and no hosts entry did. Otherwise the row ends
// undetermined and starts nothing else.
func (r *namedResolver) preflight(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), abandonWaitLimit)
	defer cancel()
	addrs, err := net.DefaultResolver.LookupIPAddr(ctx, r.name)
	switch {
	case err != nil && ctx.Err() != nil:
		undetermined(t, "the lookup of %s through the row's resolver had not answered %v after it started: %v", r.name, abandonWaitLimit, err)
	case err != nil:
		undetermined(t, "the lookup of %s through the row's resolver failed: %v", r.name, err)
	case len(addrs) != 1 || addrs[0].IP.To4() == nil || !addrs[0].IP.Equal(net.IPv4(127, 0, 0, 1)) || addrs[0].Zone != "":
		undetermined(t, "the lookup of %s through the row's resolver answered %v, want exactly 127.0.0.1", r.name, addrs)
	}
	r.mu.Lock()
	asked := slices.ContainsFunc(r.questions, func(q dnsQuestion) bool {
		return q.phase == phasePreflight && q.qtype == dnsTypeA && strings.EqualFold(q.name, r.name)
	})
	r.mu.Unlock()
	if !asked {
		undetermined(t, "the lookup of %s answered %v without the row's responder receiving its IPv4 question", r.name, addrs)
	}
}

// admitHosts ends the row as undetermined unless the hosts file is still as the row's resolver first read it and lists
// none of names. Where the row does not inspect the hosts file it does nothing, and no hosts admission is claimed.
func (r *namedResolver) admitHosts(t *testing.T, names ...string) {
	t.Helper()
	if r.hosts.path == "" {
		return
	}
	readHosts(t, names...)
	if change := r.hosts.changed(); change != "" {
		undetermined(t, "%s since the row's resolver read it", change)
	}
}

// dial is the resolver's dial hook. It ignores network and server and connects to the row's responder over TCP, whose
// length-prefixed framing Go's client uses on any connection that is not a packet connection. Before the responder
// listens, and once the resolver is fenced, it refuses without touching the network and records the entry.
func (r *namedResolver) dial(ctx context.Context, network, server string) (net.Conn, error) {
	r.mu.Lock()
	switch {
	case r.fenced:
		r.refusedEntries = append(r.refusedEntries, network+" "+server+" after the resolver was fenced")
		r.mu.Unlock()
		return nil, errors.New("the row's resolver is fenced")
	case r.ln == nil:
		r.refusedEntries = append(r.refusedEntries, network+" "+server+" before the responder listened")
		r.mu.Unlock()
		return nil, errors.New("the row's responder is not listening")
	}
	addr := r.ln.Addr().String()
	r.hooks.Add(1)
	r.mu.Unlock()
	defer r.hooks.Done()
	conn, err := fixtureDialer().DialContext(ctx, "tcp4", addr)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fenced {
		_ = conn.Close()
		r.refusedEntries = append(r.refusedEntries, network+" "+server+" while the resolver was being fenced")
		return nil, errors.New("the row's resolver is fenced")
	}
	r.clients = append(r.clients, conn)
	return conn, nil
}

func (r *namedResolver) accept(ln net.Listener) {
	defer r.wg.Done()
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		r.mu.Lock()
		if r.fenced {
			r.mu.Unlock()
			_ = conn.Close()
			continue
		}
		r.served = append(r.served, conn)
		r.wg.Add(1)
		r.mu.Unlock()
		go r.serve(conn)
	}
}

// serve answers length-prefixed DNS messages on one connection until it ends.
func (r *namedResolver) serve(conn net.Conn) {
	defer r.wg.Done()
	defer func() { _ = conn.Close() }()
	var size [2]byte
	for {
		if _, err := io.ReadFull(conn, size[:]); err != nil {
			return
		}
		msg := make([]byte, binary.BigEndian.Uint16(size[:]))
		if _, err := io.ReadFull(conn, msg); err != nil {
			return
		}
		reply, ok := r.answer(msg)
		if !ok {
			return
		}
		if _, err := conn.Write(reply); err != nil {
			return
		}
	}
}

// answer records the question of msg and returns the reply framed for TCP. A message that is not one question is
// recorded as malformed and gets no reply; ok is then false.
func (r *namedResolver) answer(msg []byte) (reply []byte, ok bool) {
	q, end, err := parseDNSQuestion(msg)
	r.mu.Lock()
	if err != nil {
		r.malformed = append(r.malformed, err.Error())
		r.mu.Unlock()
		return nil, false
	}
	q.phase = resolverPhase(r.phase.Load())
	q.at = r.clock.tick()
	r.questions = append(r.questions, q)
	r.mu.Unlock()
	// A response, authoritative, with the query's opcode and recursion-desired bit.
	flags := uint16(0x8000|0x0400) | binary.BigEndian.Uint16(msg[2:4])&0x7900
	var answers uint16
	switch {
	case !strings.EqualFold(q.name, r.name):
		flags |= dnsRcodeNameError
	case q.qtype == dnsTypeA && q.qclass == dnsClassIN:
		answers = 1
	}
	reply = make([]byte, 2, 2+end+16)
	reply = binary.BigEndian.AppendUint16(reply, binary.BigEndian.Uint16(msg[0:2]))
	reply = binary.BigEndian.AppendUint16(reply, flags)
	reply = binary.BigEndian.AppendUint16(reply, 1)
	reply = binary.BigEndian.AppendUint16(reply, answers)
	reply = binary.BigEndian.AppendUint16(reply, 0)
	reply = binary.BigEndian.AppendUint16(reply, 0)
	// The question as asked, so the client matches the reply to it.
	reply = append(reply, msg[12:end]...)
	if answers == 1 {
		// The owner name points at the question's name; type A, class IN, a TTL of zero and the four bytes of 127.0.0.1.
		reply = append(reply, 0xc0, 12, 0, dnsTypeA, 0, dnsClassIN, 0, 0, 0, 0, 0, 4, 127, 0, 0, 1)
	}
	binary.BigEndian.PutUint16(reply, uint16(len(reply)-2))
	return reply, true
}

// parseDNSQuestion reads the header and the one question of a DNS query and returns the question and the offset just
// past it. A query names its question in full, so a compressed name is malformed here.
func parseDNSQuestion(msg []byte) (dnsQuestion, int, error) {
	if len(msg) < 12 {
		return dnsQuestion{}, 0, errors.New("a message shorter than a DNS header")
	}
	if msg[2]&0x80 != 0 {
		return dnsQuestion{}, 0, errors.New("a response, not a query")
	}
	if n := binary.BigEndian.Uint16(msg[4:6]); n != 1 {
		return dnsQuestion{}, 0, errors.New("a query with " + strconv.Itoa(int(n)) + " questions")
	}
	var name strings.Builder
	off := 12
	for {
		if off >= len(msg) {
			return dnsQuestion{}, 0, errors.New("a question name past the end of the message")
		}
		n := int(msg[off])
		off++
		if n == 0 {
			break
		}
		if n&0xc0 != 0 || off+n > len(msg) {
			return dnsQuestion{}, 0, errors.New("a malformed question name")
		}
		name.Write(msg[off : off+n])
		name.WriteByte('.')
		off += n
	}
	if off+4 > len(msg) {
		return dnsQuestion{}, 0, errors.New("a question without its type and class")
	}
	q := dnsQuestion{name: name.String(), qtype: binary.BigEndian.Uint16(msg[off:]), qclass: binary.BigEndian.Uint16(msg[off+2:])}
	if q.name == "" {
		q.name = "."
	}
	return q, off + 4, nil
}

// close fences the dial hook, closes the responder's listener, every connection it served and every client connection
// the hook returned, and joins the hook's calls and the responder's goroutines, bounded. The fenced resolver stays
// installed: a later lookup through it is refused without touching the network and reported here when it came before
// this report. Work it cannot account for is reported, not assumed joined.
func (r *namedResolver) close(t *testing.T) {
	t.Helper()
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.fenced = true
		conns := append(slices.Clone(r.clients), r.served...)
		ln := r.ln
		r.mu.Unlock()
		if ln != nil {
			_ = ln.Close()
		}
		for _, c := range conns {
			_ = c.Close()
		}
		joined := make(chan struct{})
		go func() {
			r.hooks.Wait()
			r.wg.Wait()
			close(joined)
		}()
		timer := time.NewTimer(abandonWaitLimit)
		defer timer.Stop()
		select {
		case <-joined:
		case <-timer.C:
			select {
			case <-joined:
			default:
				t.Errorf("fixture failure: the row's DNS responder or its dial hook had not ended %v after the resolver was fenced", abandonWaitLimit)
			}
		}
		r.mu.Lock()
		entries := slices.Clone(r.refusedEntries)
		r.mu.Unlock()
		for _, entry := range entries {
			violation(t, "a lookup entered the row's resolver outside the row's lookups: %s", entry)
		}
	})
}

// resolverRecord is what a row's resolver saw from the end of the preflight lookup on.
type resolverRecord struct {
	questions []dnsQuestion
	malformed []string
	// hostsChange describes a change of the hosts file while the row ran; it is empty when there was none.
	hostsChange string
}

func (r *namedResolver) record() resolverRecord {
	r.mu.Lock()
	rec := resolverRecord{malformed: slices.Clone(r.malformed)}
	for _, q := range r.questions {
		if q.phase == phaseProbe {
			rec.questions = append(rec.questions, q)
		}
	}
	r.mu.Unlock()
	rec.hostsChange = r.hosts.changed()
	return rec
}

// requireStable ends the row as undetermined when the hosts file changed while the row ran or the responder received
// a message that was not one question.
func (rec resolverRecord) requireStable(t *testing.T) {
	t.Helper()
	switch {
	case rec.hostsChange != "":
		undetermined(t, "%s while the row ran", rec.hostsChange)
	case len(rec.malformed) > 0:
		undetermined(t, "the row's DNS responder received a message that was not one question: %q", rec.malformed)
	}
}

// asked reports whether the responder received a question for name during the probe.
func (rec resolverRecord) asked(name string) bool {
	return slices.ContainsFunc(rec.questions, func(q dnsQuestion) bool { return strings.EqualFold(q.name, name) })
}

// forbidLookups reports, for a row whose target is numeric or refused, every probe-period question the responder
// received and every lookup the probe began that the row has not looked at yet, each as a violation labelled with its
// side of the probe's return, numbered returned. A row calls it at its verdict and again after the fixture has
// accounted for its work, which is when, says seen.
func (r *namedResolver) forbidLookups(t *testing.T, trace *probeTrace, returned int64, seen string) {
	t.Helper()
	r.mu.Lock()
	fresh := slices.Clone(r.questions[r.reportedQuestions:])
	r.reportedQuestions = len(r.questions)
	r.mu.Unlock()
	for _, q := range fresh {
		if q.phase == phaseProbe {
			violation(t, "the row's resolver received a question for %s of type %d %s (seen %s); want none for this target", q.name, q.qtype, sideOfReturn(q.at, returned), seen)
		}
	}
	for _, ev := range trace.newLookups() {
		violation(t, "the probe began a lookup of %q %s (seen %s); want none for this target", ev.host, sideOfReturn(ev.at, returned), seen)
	}
}

// namedTargetAction is what the named target of TestProbeNamedTargetOverPlainHTTP does with the probe's request.
type namedTargetAction int

const (
	// targetAnswers answers with the probe's measured body.
	targetAnswers namedTargetAction = iota
	// targetAnswersHeld answers like targetAnswers, but after marking the connection sent it stops before it publishes
	// the time its write completed until the row's verdict waits for it, so the probe reads the whole answer and
	// returns first.
	targetAnswersHeld
	// targetCancels ends the caller's context once it has parsed the request, and never answers.
	targetCancels
	// targetStalls parses the request and never answers.
	targetStalls
)

// TestProbeNamedTargetOverPlainHTTP probes, through the default transport and its own dial, an engine at its literal
// loopback origin that redirects to http://<name>.:<port2>/named-target, where the name is the row's fresh name under
// the reserved top-level domain test, which only the row's resolver answers, with 127.0.0.1, and the target listens
// on 127.0.0.1 only. The configuration accepts plain HTTP only for a loopback origin, so a redirect is how a name
// reaches the plain HTTP default path. The probe looks the name up through the default resolver, reaches the target
// and reports what it reports for a numeric target: its answer, "canceled" when the caller's context ends during the
// established exchange with the target, and the timeout naming the first URL at a configured deadline. Whatever the
// outcome, the probe returns within its bound plus abandonReturnMargin, each server sees exactly its one request and
// every connection closed by the client within abandonPeerMargin after the probe returned. The target's answer counts
// once the target has published it, which can follow the probe's return: one leaf holds the target after it marked the
// connection sent until the row waits for the answer. Each leaf runs in a row process of its own (runRowProcess).
func TestProbeNamedTargetOverPlainHTTP(t *testing.T) {
	tests := map[string]struct {
		// row names the leaf's entry in rowProcessRows.
		row string
	}{
		"success: llama-server redirected to a named target reads its window and closes both connections": {
			row: "named-plain-llama-window",
		},
		"success: llama-server redirected to a named target that publishes its answer only after the probe returned reads its window and closes both connections": {
			row: "named-plain-llama-window-held-answer",
		},
		"success: LM Studio redirected to a named target reads its models and closes both connections": {
			row: "named-plain-studio-models",
		},
		"error: LM Studio redirected to a named target reports canceled when the caller's context ends and closes both connections": {
			row: "named-plain-caller-ended",
		},
		"error: LM Studio redirected to a named target that never answers times out naming the first URL and closes both connections": {
			row: "named-plain-first-url-timeout",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) { runRowProcess(t, tt.row) })
	}
}

// runNamedPlainRow is the body of a leaf of TestProbeNamedTargetOverPlainHTTP, run in its row process under the row's
// resolver. A zero timeout configures none. Before it calls a missed target or a probe that did not return a failure,
// it requires a qualified stimulus: the target's accept loop served a control connection before the probe started,
// and, within half the probe's budget, the probe read the origin's redirect and its lookup of the name answered
// exactly 127.0.0.1 after the responder received the name's question. Without that the row is undetermined.
func runNamedPlainRow(t *testing.T, res *namedResolver, probe localProbe, action namedTargetAction, timeout time.Duration) {
	t.Helper()
	clock := &res.clock
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// parsedAt is when the target parsed the probe's request and canceledAt when it ended the caller's context; answer
	// publishes when the target had written its answer.
	var parsedAt, canceledAt atomic.Pointer[time.Time]
	hold := holdNone
	if action == targetAnswersHeld {
		hold = holdBeforeStamp
	}
	answer := newAnswerEvidence(probe.answer(t), hold, true)
	target := startPeerServer(t, func(s *peerServer, c *peerConn, path string) {
		stampOnce(&parsedAt)
		switch action {
		case targetAnswers, targetAnswersHeld:
			answer.respond(s, c, path)
		case targetCancels:
			stampOnce(&canceledAt)
			cancel()
		case targetStalls:
		}
	})
	// Registered right after the target started, so it lets a held target go before the target's own cleanup joins it.
	t.Cleanup(answer.unhold)
	control := requireAcceptLoop(t, target)
	first := startRedirectOrigin(t, namedURL("http", res.name, target.port, "/named-target"))
	configDir := t.TempDir()
	bound := timeout
	if bound <= 0 {
		bound = localprov.DefaultProbeTimeout
	}
	opts := localprov.ProbeOptions{Timeout: timeout}
	trace := newProbeTrace(clock)
	traced := trace.context(ctx)
	start := time.Now()
	run := startProbe(t, clock, func() any { return probe.run(traced, first.srv.port, configDir, opts) }, answer.unhold, cancel, func() { first.srv.stop(t) }, func() { target.stop(t) })
	waitLimit := bound + abandonWaitLimit
	if action == targetCancels {
		waitLimit = abandonWaitLimit
	}
	returned := awaitReturn(run, waitLimit)

	progressBy := start.Add(bound / 2)
	rec := res.record()
	rec.requireStable(t)
	requireRedirectRead(t, first, start, progressBy, func() bool {
		ev, ok := trace.lookupStarted(res.name)
		return ok && !ev.when.After(progressBy)
	})
	requireLookupAnswered(t, rec, trace, res.name, start, progressBy)
	if !returned {
		violation(t, "the probe had not returned %v after it started, though it read the redirect and its lookup of the name answered 127.0.0.1 within %v", waitLimit, bound/2)
		return
	}
	if len(probeConns(target, control)) == 0 {
		violation(t, "the named target accepted no connection from the probe, though its accept loop had served a control connection and the probe read the redirect and its lookup of the name answered 127.0.0.1 within %v", bound/2)
		return
	}
	var want any
	switch action {
	case targetAnswers, targetAnswersHeld:
		if finding, reason := answer.await("the named target", target, run, start, progressBy, abandonWaitLimit); finding != answerInTime {
			undetermined(t, "%s", reason)
		}
		if hold != holdNone {
			answer.requireWaitedFor(t)
		}
		want = probe.answered(first.srv.port)
	case targetCancels:
		if canceledAt.Load() == nil {
			undetermined(t, "the named target accepted the probe's connection but never parsed its request, so the caller's context never ended")
		}
		want = probe.failed(first.srv.port, "canceled")
	case targetStalls:
		if parsedAt.Load() == nil {
			undetermined(t, "the named target accepted the probe's connection but never parsed its request, so nothing stalled there")
		}
		want = probe.failed(first.srv.port, "timeout: "+probe.url(first.srv.port))
	}

	if diff := gocmp.Diff(want, run.state); diff != "" {
		violation(t, "probe state mismatch (-want +got):\n%s", diff)
	}
	ceiling := start.Add(bound + abandonReturnMargin)
	if action == targetCancels {
		ceiling = canceledAt.Load().Add(abandonReturnMargin)
	}
	if run.returnedTime.After(ceiling) {
		violation(t, "the probe returned %v after it started, later than its end plus %v", run.returnedTime.Sub(start), abandonReturnMargin)
	}
	first.srv.requireClientClosed(t, run)
	target.requireClientClosed(t, run)
	// Stopping joins the responders, so what they recorded is complete; a target still held is let go first.
	answer.unhold()
	first.srv.stop(t)
	target.stop(t)
	if diff := gocmp.Diff([]string{probe.path}, first.srv.requestLog()); diff != "" {
		violation(t, "requests parsed by the origin mismatch (-want +got):\n%s", diff)
	}
	if diff := gocmp.Diff([]string{"/named-target"}, target.requestLog()); diff != "" {
		violation(t, "requests parsed by the named target mismatch (-want +got):\n%s", diff)
	}
}

// tlsPeerConn is one connection a tlsPeer accepted. handshakeDone, endedAt and endedByFixture are written before
// ended is closed.
type tlsPeerConn struct {
	conn  net.Conn
	ended chan struct{}
	// handshakeDone is whether the server's handshake completed.
	handshakeDone bool
	// received is the byte witness of a silent server: how many raw bytes it has read so far.
	received atomic.Int64
	// firstByteAt is the event clock's number taken when a silent server read the connection's first byte.
	firstByteAt atomic.Int64
	endedAt     time.Time
	// endedByFixture is whether the fixture had begun closing the connection when the server saw it end.
	endedByFixture bool
	closing        atomic.Bool
}

// tlsPeer is a loopback TLS server for one certificate, or, when silent, a raw listener that only counts the bytes the
// client sends, its byte witness, and never answers anything. It never closes a connection before the client does: per
// connection one goroutine runs the server's handshake, unless silent, and then reads the raw connection until it ends,
// which is how it sees the client's close. It records the server name of every ClientHello it parses and never answers
// a request.
type tlsPeer struct {
	ln   net.Listener
	port uint16
	cert tls.Certificate
	// silent skips the handshake: the server only reads.
	silent bool
	// clock, for a silent server, numbers the arrival of each connection's first byte.
	clock *eventClock
	// ctx bounds every handshake; it ends with the test.
	ctx context.Context

	wg       sync.WaitGroup
	changed  chan struct{}
	stopOnce sync.Once

	mu       sync.Mutex
	conns    []*tlsPeerConn
	hellos   []string
	stopping bool
}

// untrustedNamedCert returns a self-signed certificate valid for host and the loopback address 127.0.0.1, from an hour
// ago to an hour from now. No authority the system trusts signed it.
func untrustedNamedCert(t *testing.T, host string) tls.Certificate {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate the certificate key: %v", err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: host},
		DNSNames:              []string{host},
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, priv)
	if err != nil {
		t.Fatalf("create the certificate: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}
}

// startTLSPeer serves cert on an ephemeral port of 127.0.0.1 only. Its stop closes the listener and every connection and
// joins every goroutine, bounded; it runs as a cleanup too, and runs once.
func startTLSPeer(t *testing.T, cert tls.Certificate) *tlsPeer {
	t.Helper()
	return newTLSPeer(t, cert, false, nil)
}

// startSilentListener listens like startTLSPeer, counts the raw bytes of every connection, numbers the arrival of each
// connection's first byte on clock and never answers.
func startSilentListener(t *testing.T, clock *eventClock) *tlsPeer {
	t.Helper()
	return newTLSPeer(t, tls.Certificate{}, true, clock)
}

func newTLSPeer(t *testing.T, cert tls.Certificate, silent bool, clock *eventClock) *tlsPeer {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on loopback: %v", err)
	}
	s := &tlsPeer{ln: ln, port: uint16(ln.Addr().(*net.TCPAddr).Port), cert: cert, silent: silent, clock: clock, ctx: t.Context(), changed: make(chan struct{}, 1)}
	s.wg.Add(1)
	go s.accept()
	t.Cleanup(func() { s.stop(t) })
	return s
}

func (s *tlsPeer) signal() {
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

func (s *tlsPeer) accept() {
	defer s.wg.Done()
	config := &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetCertificate: func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			s.mu.Lock()
			s.hellos = append(s.hellos, hello.ServerName)
			s.mu.Unlock()
			return &s.cert, nil
		},
	}
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		c := &tlsPeerConn{conn: conn, ended: make(chan struct{})}
		s.mu.Lock()
		if s.stopping {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		s.conns = append(s.conns, c)
		s.wg.Add(1)
		s.mu.Unlock()
		s.signal()
		go s.serve(c, config)
	}
}

func (s *tlsPeer) serve(c *tlsPeerConn, config *tls.Config) {
	defer s.wg.Done()
	if s.silent {
		buf := make([]byte, 4096)
		for {
			n, err := c.conn.Read(buf)
			if n > 0 && c.firstByteAt.Load() == 0 {
				c.firstByteAt.Store(s.clock.tick())
			}
			c.received.Add(int64(n))
			if err != nil {
				break
			}
		}
		c.endedAt = time.Now()
		c.endedByFixture = c.closing.Load()
		close(c.ended)
		s.signal()
		return
	}
	tc := tls.Server(c.conn, config)
	// The fixture closing the raw connection, or the test ending, ends a handshake that never completes.
	c.handshakeDone = tc.HandshakeContext(s.ctx) == nil
	if c.handshakeDone {
		_, _ = io.Copy(io.Discard, tc)
	} else {
		_, _ = io.Copy(io.Discard, c.conn)
	}
	c.endedAt = time.Now()
	c.endedByFixture = c.closing.Load()
	close(c.ended)
	s.signal()
}

func (s *tlsPeer) stop(t *testing.T) {
	t.Helper()
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.stopping = true
		conns := slices.Clone(s.conns)
		s.mu.Unlock()
		_ = s.ln.Close()
		for _, c := range conns {
			c.closing.Store(true)
			_ = c.conn.Close()
		}
		done := make(chan struct{})
		go func() {
			s.wg.Wait()
			close(done)
		}()
		timer := time.NewTimer(abandonWaitLimit)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			select {
			case <-done:
			default:
				t.Errorf("fixture failure: the loopback TLS server's goroutines had not ended %v after it was stopped", abandonWaitLimit)
			}
		}
	})
}

// accepted returns the connections the server has accepted so far.
func (s *tlsPeer) accepted() []*tlsPeerConn {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.conns)
}

// requireClientClosed waits, bounded, until the server has accepted a connection and has seen every one end, and
// returns them. It reports an end the fixture caused and, as an eventual integration check, an end later than
// abandonPeerMargin after the probe returned. A caller that needs an accepted connection as its row's prerequisite
// checks that first.
func (s *tlsPeer) requireClientClosed(t *testing.T, run *probeRun) []*tlsPeerConn {
	t.Helper()
	open := func() ([]*tlsPeerConn, int) {
		conns := s.accepted()
		n := 0
		for _, c := range conns {
			select {
			case <-c.ended:
			default:
				n++
			}
		}
		return conns, n
	}
	timer := time.NewTimer(abandonWaitLimit)
	defer timer.Stop()
	conns, n := open()
	for expired := false; len(conns) == 0 || n > 0; conns, n = open() {
		if expired {
			if len(conns) == 0 {
				t.Fatalf("the TLS server accepted no connection within %v", abandonWaitLimit)
			}
			violation(t, "%d of %d connection(s) were still open %v after the probe returned", n, len(conns), abandonWaitLimit)
			t.FailNow()
		}
		select {
		case <-s.changed:
		case <-timer.C:
			// One more look before failing: a connection that ended as the timer fired counts.
			expired = true
		}
	}
	for i, c := range conns {
		switch {
		case c.endedByFixture:
			violation(t, "connection %d of %d was closed by the fixture, not by the client", i+1, len(conns))
		case c.endedAt.Sub(run.returnedTime) > abandonPeerMargin:
			violation(t, "connection %d of %d stayed open %v after the probe returned, want at most %v", i+1, len(conns), c.endedAt.Sub(run.returnedTime), abandonPeerMargin)
		}
	}
	return conns
}

// serverNames returns the server name of every ClientHello, in arrival order.
func (s *tlsPeer) serverNames() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.hellos)
}

// requireCertificateServes establishes that cert is usable: a TLS client that trusts cert and names host completes a
// handshake with a server for cert on 127.0.0.1 within abandonWaitLimit, else the row is undetermined. It shows the
// certificate is well formed for host; it does not show that trust is the only reason the default path refuses it. It
// runs against a server of its own, so the probed server sees only the probe.
func requireCertificateServes(t *testing.T, cert tls.Certificate, host string) {
	t.Helper()
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		undetermined(t, "parse the fixture certificate: %v", err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	control := startTLSPeer(t, cert)
	dialer := &tls.Dialer{NetDialer: fixtureDialer(), Config: &tls.Config{RootCAs: roots, ServerName: host, MinVersion: tls.VersionTLS12}}
	ctx, cancel := context.WithTimeout(t.Context(), abandonWaitLimit)
	defer cancel()
	conn, err := dialer.DialContext(ctx, "tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(control.port))))
	switch {
	case err != nil && ctx.Err() != nil:
		undetermined(t, "a client that trusts the fixture certificate had not completed a handshake %v after it started: %v", abandonWaitLimit, err)
	case err != nil:
		undetermined(t, "a client that trusts the fixture certificate could not complete a handshake: %v", err)
	}
	_ = conn.Close()
	control.stop(t)
}

// TestProbeNamedHTTPSOriginWithUntrustedCertificate probes LM Studio through the default transport and its own dial at
// https://<name>.:<port>, where the name is the row's fresh name under the reserved top-level domain test, which only
// the row's resolver answers, with 127.0.0.1, and the server listens on 127.0.0.1 only with a self-signed certificate
// for the name that no authority the system trusts signed. The handshake fails, which the probe reports as it reports
// any request that failed without a socket error, a lookup error, a cancellation or its deadline: "request failed".
// The probe looked the name up through the default resolver, every ClientHello names the name without its final dot,
// the server sees the handshake fail and every connection closed by the client within abandonPeerMargin after the
// probe returned, and the probe returns within its bound plus abandonReturnMargin. The leaf runs in a row process of
// its own (runRowProcess).
func TestProbeNamedHTTPSOriginWithUntrustedCertificate(t *testing.T) {
	tests := map[string]struct {
		row string
	}{
		"error: LM Studio at a named https origin with a certificate no trusted authority signed fails the request and closes its connection": {
			row: "named-https-untrusted-certificate",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) { runRowProcess(t, tt.row) })
	}
}

// runNamedHTTPSUntrustedRow is the body of TestProbeNamedHTTPSOriginWithUntrustedCertificate's leaf. Its stimulus is
// the probe's lookup of the name answering exactly 127.0.0.1 within half the probe's budget, after the responder
// received the name's question, and a ClientHello reaching the server.
func runNamedHTTPSUntrustedRow(t *testing.T, res *namedResolver) {
	t.Helper()
	cert := untrustedNamedCert(t, res.host)
	requireCertificateServes(t, cert, res.host)
	srv := startTLSPeer(t, cert)
	origin := namedURL("https", res.name, srv.port, "")
	configDir := t.TempDir()
	lookup := studioNamedLookup(origin)
	trace := newProbeTrace(&res.clock)
	traced := trace.context(t.Context())
	start := time.Now()
	run := startProbe(t, &res.clock, func() any { return localprov.ProbeStudio(traced, lookup, configDir, localprov.ProbeOptions{}) }, func() { srv.stop(t) })
	waitLimit := localprov.DefaultProbeTimeout + abandonWaitLimit
	returned := awaitReturn(run, waitLimit)

	rec := res.record()
	rec.requireStable(t)
	requireLookupAnswered(t, rec, trace, res.name, start, start.Add(localprov.DefaultProbeTimeout/2))
	if len(srv.serverNames()) == 0 {
		undetermined(t, "no ClientHello reached the TLS server")
	}
	if !returned {
		violation(t, "the probe had not returned %v after it started, though its lookup answered 127.0.0.1 and a ClientHello reached the server", waitLimit)
		return
	}

	want := localprov.StudioState{Enabled: true, BaseURL: origin, Error: "request failed"}
	if diff := gocmp.Diff(want, run.state); diff != "" {
		violation(t, "probe state mismatch (-want +got):\n%s", diff)
	}
	if elapsed := run.returnedTime.Sub(start); elapsed > localprov.DefaultProbeTimeout+abandonReturnMargin {
		violation(t, "the probe returned %v after it started, want at most %v", elapsed, localprov.DefaultProbeTimeout+abandonReturnMargin)
	}
	conns := srv.requireClientClosed(t, run)
	// Stopping joins the handshakes, so what they recorded is complete.
	srv.stop(t)
	names := srv.serverNames()
	for i, name := range names {
		if name != res.host {
			violation(t, "ClientHello %d of %d named %q, want %q", i+1, len(names), name, res.host)
		}
	}
	for i, c := range conns {
		if c.handshakeDone {
			violation(t, "the handshake on connection %d of %d completed, want it to fail on the untrusted certificate", i+1, len(conns))
		}
	}
}

// TestProbeRefusesRedirectToNonASCIIHost probes an engine at its literal loopback origin that redirects to an http URL
// whose host is a DNS name with a non-ASCII letter. Such a host is refused as "request failed" before any lookup, so
// during the probe the row's resolver receives no question and the probe begins no lookup; the origin sees exactly its
// one request; and the probe's dial override, which serves the origin's address only, is asked for nothing else. The
// rows that redirect to the row's ASCII name are the control for an ASCII target. The leaf runs in a row process of
// its own (runRowProcess).
func TestProbeRefusesRedirectToNonASCIIHost(t *testing.T) {
	tests := map[string]struct {
		row string
	}{
		"error: LM Studio redirected to a non-ASCII host is refused without a lookup and without asking the override for the target": {
			row: "non-ascii-redirect",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) { runRowProcess(t, tt.row) })
	}
}

// runNonASCIIRedirectRow is the body of TestProbeRefusesRedirectToNonASCIIHost's leaf. A probe-period question at the
// responder, a lookup the probe began and an address the override was asked for other than the origin's are each a
// violation in itself; the row reports them at its verdict and again, labelled, after the override was fenced, the
// origin stopped, the probe joined and the resolver fenced and joined. Its stimulus is the probe reading the origin's
// redirect within half its budget.
func runNonASCIIRedirectRow(t *testing.T, res *namedResolver) {
	t.Helper()
	// location is the redirect target; its host is a DNS name under .invalid with one non-ASCII letter.
	const location = "http://bücher.invalid:9/non-ascii-target"
	// The location must parse as a URL whose host carries a non-ASCII byte, or the probe could refuse it for another
	// reason.
	parsed, err := url.Parse(location)
	if err != nil {
		undetermined(t, "the redirect target %q does not parse: %v", location, err)
	}
	if !strings.ContainsFunc(parsed.Hostname(), func(r rune) bool { return r >= 0x80 }) {
		undetermined(t, "the redirect target's host %q carries no non-ASCII byte", parsed.Hostname())
	}
	clock := &res.clock
	trace := newProbeTrace(clock)
	var run *probeRun
	var dial *loopbackDial
	// Registered before the row's fixtures, so it runs after all of them have stopped and the probe was joined.
	t.Cleanup(func() {
		res.close(t)
		returned := returnedTick(run)
		res.forbidLookups(t, trace, returned, "after the fixture accounted for its work")
		if dial != nil {
			dial.forbidRefused(t, returned, "after the fixture accounted for its work")
		}
	})
	origin := startRedirectOrigin(t, location)
	dial = newLoopbackDial(clock, origin.srv.port, nil)
	t.Cleanup(func() { dial.teardown(t, false, func() { origin.srv.stop(t) }) })
	opts := localprov.WithProbeDial(localprov.ProbeOptions{}, dial)
	configDir := t.TempDir()
	traced := trace.context(t.Context())
	start := time.Now()
	run = startProbe(t, clock, func() any { return studioLocalProbe.run(traced, origin.srv.port, configDir, opts) }, func() { origin.srv.stop(t) })
	waitLimit := localprov.DefaultProbeTimeout + abandonWaitLimit
	returned := awaitReturn(run, waitLimit)

	// Independent evidence first: a question, a lookup or a dial of anything but the origin is a violation whether
	// or not the stimulus below qualifies.
	res.forbidLookups(t, trace, returnedTick(run), "at the verdict")
	dial.forbidRefused(t, returnedTick(run), "at the verdict")
	rec := res.record()
	rec.requireStable(t)
	requireDialedRedirectRead(t, origin, dial, start, start.Add(localprov.DefaultProbeTimeout/2))
	if !returned {
		violation(t, "the probe had not returned %v after it started, though it read the redirect within %v", waitLimit, localprov.DefaultProbeTimeout/2)
		return
	}

	if diff := gocmp.Diff(studioLocalProbe.failed(origin.srv.port, "request failed"), run.state); diff != "" {
		violation(t, "probe state mismatch (-want +got):\n%s", diff)
	}
	if elapsed := run.returnedTime.Sub(start); elapsed > localprov.DefaultProbeTimeout+abandonReturnMargin {
		violation(t, "the probe returned %v after it started, want at most %v", elapsed, localprov.DefaultProbeTimeout+abandonReturnMargin)
	}
	origin.srv.requireClientClosed(t, run)
	origin.srv.stop(t)
	if diff := gocmp.Diff([]string{studioLocalProbe.path}, origin.srv.requestLog()); diff != "" {
		violation(t, "requests parsed by the redirecting origin mismatch (-want +got):\n%s", diff)
	}
}

// TestProbeRedirectToScopedMappedLiteralStaysNumeric probes, through the default transport and its own dial, an engine
// at its literal loopback origin that redirects to http://[::ffff:127.0.0.1%25<zone>]:<port2>/mapped-target, an
// IPv4-mapped IPv6 literal with a fresh zone that names no interface of the host, where a second engine listens on
// 127.0.0.1:<port2> only. The literal is numeric: the probe reaches the second engine through the mapped literal's
// IPv4 address without a lookup, so during the probe the row's resolver receives no question and the probe begins no
// lookup. It reports the second engine's answer, and both engines see their one request and every connection closed
// by the client. The engine's answer counts once the engine has published it, which can follow the probe's return:
// one leaf holds the engine after its answer's write and before it marks the connection sent until the row waits for
// the answer. Each leaf runs in a row process of its own (runRowProcess).
func TestProbeRedirectToScopedMappedLiteralStaysNumeric(t *testing.T) {
	tests := map[string]struct {
		row string
	}{
		"success: LM Studio redirected to a scoped IPv4-mapped literal reads the IPv4 engine's models without a lookup": {
			row: "scoped-mapped-literal",
		},
		"success: LM Studio redirected to a scoped IPv4-mapped literal whose engine publishes its answer only after the probe returned reads its models without a lookup": {
			row: "scoped-mapped-literal-held-answer",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) { runRowProcess(t, tt.row) })
	}
}

// freshZone returns a zone name that is not the name of an interface of this host, else ends the row undetermined.
func freshZone(t *testing.T) string {
	t.Helper()
	label := make([]byte, 4)
	_, _ = rand.Read(label)
	zone := "pz" + hex.EncodeToString(label)
	if _, err := net.InterfaceByName(zone); err == nil {
		undetermined(t, "the zone %q names an interface of this host", zone)
	}
	return zone
}

// runScopedMappedLiteralRow is the body of TestProbeRedirectToScopedMappedLiteralStaysNumeric's leaf. Before anything
// is bound it admits the zoned spellings the scenario can hand to resolution, the dotted IPv4 text and the mapped
// literal, each carrying the row's zone: the hosts file, still as the resolver read it, must list neither. A
// probe-period question or a lookup the probe began is a violation in itself, reported at the verdict and again,
// labelled, after the fixture has accounted for its work. Its stimulus is the target's accept loop serving a control
// connection before the probe started and the probe reading the redirect within half its budget. The engine is held
// at hold once its answer's write succeeded, until the row waits for the answer.
func runScopedMappedLiteralRow(t *testing.T, res *namedResolver, hold answerHold) {
	t.Helper()
	zone := freshZone(t)
	res.admitHosts(t, "127.0.0.1%"+zone, "::ffff:127.0.0.1%"+zone)
	clock := &res.clock
	trace := newProbeTrace(clock)
	var run *probeRun
	// Registered before the row's fixtures, so it runs after all of them have stopped and the probe was joined.
	t.Cleanup(func() {
		res.close(t)
		res.forbidLookups(t, trace, returnedTick(run), "after the fixture accounted for its work")
	})
	var targetParsedAt atomic.Pointer[time.Time]
	answer := newAnswerEvidence(studioLocalProbe.answer(t), hold, true)
	target := startPeerServer(t, func(s *peerServer, c *peerConn, path string) {
		stampOnce(&targetParsedAt)
		answer.respond(s, c, path)
	})
	// Registered right after the target started, so it lets a held target go before the target's own cleanup joins it.
	t.Cleanup(answer.unhold)
	control := requireAcceptLoop(t, target)
	location := "http://" + net.JoinHostPort("::ffff:127.0.0.1%25"+zone, strconv.Itoa(int(target.port))) + "/mapped-target"
	// The location must parse as the IPv4-mapped form of 127.0.0.1 with the zone, so the row stays on loopback and a
	// refusal cannot have another reason.
	parsed, err := url.Parse(location)
	if err != nil {
		undetermined(t, "the redirect target %q does not parse: %v", location, err)
	}
	if addr, err := netip.ParseAddr(parsed.Hostname()); err != nil || !addr.Is4In6() || addr.Unmap() != netip.MustParseAddr("127.0.0.1") || addr.Zone() != zone {
		undetermined(t, "the redirect target's host %q is not the IPv4-mapped 127.0.0.1 with zone %q (%v)", parsed.Hostname(), zone, err)
	}
	first := startRedirectOrigin(t, location)
	configDir := t.TempDir()
	traced := trace.context(t.Context())
	start := time.Now()
	run = startProbe(t, clock, func() any {
		return studioLocalProbe.run(traced, first.srv.port, configDir, localprov.ProbeOptions{})
	}, answer.unhold, func() { first.srv.stop(t) }, func() { target.stop(t) })
	waitLimit := localprov.DefaultProbeTimeout + abandonWaitLimit
	returned := awaitReturn(run, waitLimit)

	// Independent evidence first: a question or a lookup is a violation even when the probe never reached the second
	// engine or a lookup was refused before a packet was sent.
	res.forbidLookups(t, trace, returnedTick(run), "at the verdict")
	rec := res.record()
	rec.requireStable(t)
	progressBy := start.Add(localprov.DefaultProbeTimeout / 2)
	requireRedirectRead(t, first, start, progressBy, func() bool {
		if len(probeConns(target, control)) == 0 {
			return false
		}
		at := targetParsedAt.Load()
		return at != nil && !at.After(progressBy)
	})
	if !returned {
		violation(t, "the probe had not returned %v after it started, though it read the redirect within %v", waitLimit, localprov.DefaultProbeTimeout/2)
		return
	}
	if len(probeConns(target, control)) == 0 {
		violation(t, "the IPv4 engine accepted no connection from the probe, though its accept loop had served a control connection and the probe read the redirect within %v", localprov.DefaultProbeTimeout/2)
		return
	}
	if finding, reason := answer.await("the IPv4 engine", target, run, start, progressBy, abandonWaitLimit); finding != answerInTime {
		undetermined(t, "%s", reason)
	}
	if hold != holdNone {
		answer.requireWaitedFor(t)
	}

	if diff := gocmp.Diff(studioLocalProbe.answered(first.srv.port), run.state); diff != "" {
		violation(t, "probe state mismatch (-want +got):\n%s", diff)
	}
	if elapsed := run.returnedTime.Sub(start); elapsed > localprov.DefaultProbeTimeout+abandonReturnMargin {
		violation(t, "the probe returned %v after it started, want at most %v", elapsed, localprov.DefaultProbeTimeout+abandonReturnMargin)
	}
	first.srv.requireClientClosed(t, run)
	target.requireClientClosed(t, run)
	// A target still held is let go before stopping joins it.
	answer.unhold()
	first.srv.stop(t)
	target.stop(t)
	if diff := gocmp.Diff([]string{studioLocalProbe.path}, first.srv.requestLog()); diff != "" {
		violation(t, "requests parsed by the origin mismatch (-want +got):\n%s", diff)
	}
	if diff := gocmp.Diff([]string{"/mapped-target"}, target.requestLog()); diff != "" {
		violation(t, "requests parsed by the IPv4 engine mismatch (-want +got):\n%s", diff)
	}
}

// TestProbeAnswerEvidenceWaitsForPublication probes, through the default transport, a target on 127.0.0.1 that answers
// with the probe's measured body and is held: before it writes the answer, or once its answer's write succeeded, before
// it marks the connection sent or after that and before it publishes the time its write completed. Held after the
// write, the target lets the probe read the whole framed answer and return while it has published nothing, so a single
// read of the answer's stamp reports an answer never written. The verdict the redirect rows use waits, bounded, for the
// publication instead, and judges the time the target captured when its write completed, not when the target published
// it or the verdict saw it: released when the verdict begins to wait, the answer is found in time, also when a progress
// boundary passed while the target held a write completed before it; written only after a progress boundary that
// passed while the target held it before the write, it is found late; never published, the verdict waits exactly its
// configured bound, which the row's own timer ends, and reports the answer missing with the stage the target reached,
// that bound, the requests the target parsed and the state the probe returned. The target then sees its one request
// and the client's close. It runs in the shared test process: it replaces no resolver.
func TestProbeAnswerEvidenceWaitsForPublication(t *testing.T) {
	// unpublishedLimit is the verdict's bound in the row whose target publishes nothing while the verdict waits.
	const unpublishedLimit = 200 * time.Millisecond
	tests := map[string]struct {
		probe localProbe
		hold  answerHold
		// releaseOnWait is whether the verdict's wait releases a target held after its write; a target held before its
		// write the row releases once it took the progress boundary.
		releaseOnWait bool
		// boundaryWhileHeld takes the progress boundary once the target stopped at its hold and lets the clock pass it
		// before the target can go on; otherwise the boundary is half the probe's default budget after the probe started.
		boundaryWhileHeld bool
		// controlledBound replaces the timer that bounds the verdict's wait by one the row fires itself, once it checked
		// the bound the verdict asked for and while the target still holds its answer.
		controlledBound bool
		// limit bounds the verdict's wait.
		limit time.Duration
		want  answerFinding
	}{
		"success: LM Studio answer held before the connection is marked sent is found in time once the target publishes it": {
			probe:         studioLocalProbe,
			hold:          holdBeforeSent,
			releaseOnWait: true,
			limit:         abandonWaitLimit,
			want:          answerInTime,
		},
		"success: llama-server answer held after the connection is marked sent and before its stamp is found in time once the target publishes it": {
			probe:         llamaLocalProbe,
			hold:          holdBeforeStamp,
			releaseOnWait: true,
			limit:         abandonWaitLimit,
			want:          answerInTime,
		},
		"success: LM Studio answer written before a progress boundary that passed while the target held it is found in time though the verdict sees it published after the boundary": {
			probe:             studioLocalProbe,
			hold:              holdBeforeStamp,
			releaseOnWait:     true,
			boundaryWhileHeld: true,
			limit:             abandonWaitLimit,
			want:              answerInTime,
		},
		"error: LM Studio answer whose write the target completes only after the progress boundary is found late": {
			probe:             studioLocalProbe,
			hold:              holdBeforeWrite,
			boundaryWhileHeld: true,
			limit:             abandonWaitLimit,
			want:              answerLate,
		},
		"error: LM Studio answer the target never publishes ends the wait at its configured bound and reports the written stage, the bound, the requests and the probe's state": {
			probe:           studioLocalProbe,
			hold:            holdBeforeSent,
			controlledBound: true,
			limit:           unpublishedLimit,
			want:            answerMissing,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			answer := newAnswerEvidence(tt.probe.answer(t), tt.hold, tt.releaseOnWait)
			// requested carries the bound the verdict asked its timer for, and fire ends the verdict's wait, when the row
			// controls that bound. fire is unbuffered: only a verdict still waiting on it receives from it.
			requested := make(chan time.Duration, 1)
			fire := make(chan time.Time)
			if tt.controlledBound {
				answer.startTimer = func(d time.Duration) (<-chan time.Time, func() bool) {
					select {
					case requested <- d:
					default:
					}
					return fire, func() bool { return true }
				}
			}
			srv := startPeerServer(t, answer.respond)
			// Registered right after the target started, so it lets a held target go before the target's own cleanup
			// joins it.
			t.Cleanup(answer.unhold)
			configDir := t.TempDir()
			var clock eventClock
			start := time.Now()
			run := startProbe(t, &clock, func() any { return tt.probe.run(t.Context(), srv.port, configDir, localprov.ProbeOptions{}) }, answer.unhold, func() { srv.stop(t) })
			// The target stops at its hold only once the probe's request reached it and, held after its write, only once
			// it captured the time the write completed.
			if !answer.awaitHeld(abandonWaitLimit) {
				t.Fatalf("fixture failure: the target had not stopped at its hold %v after the probe started; it %s", abandonWaitLimit, answerStage(answer.stage.Load()))
			}
			by := start.Add(localprov.DefaultProbeTimeout / 2)
			if tt.boundaryWhileHeld {
				// The target goes on only once the clock passed the boundary: a write it holds was captured before the
				// boundary, a write it has yet to make is captured after it.
				by = time.Now()
				if !waitUntil(abandonWaitLimit, func() bool { return time.Now().After(by) }) {
					t.Fatalf("fixture failure: the clock had not passed the progress boundary %v after it was taken", abandonWaitLimit)
				}
			}
			if tt.hold == holdBeforeWrite {
				answer.unhold()
			}
			if !run.wait(t, localprov.DefaultProbeTimeout+abandonWaitLimit) {
				return
			}
			if diff := gocmp.Diff(tt.probe.answered(srv.port), run.state); diff != "" {
				t.Fatalf("probe state mismatch (-want +got):\n%s", diff)
			}
			if tt.hold != holdBeforeWrite {
				// The probe read the whole framed answer and returned while the target was held after its write. What a
				// single read of the stamp sees here: nothing, so it reports the answer as never written.
				if at := answer.answeredAt.Load(); at != nil {
					t.Fatalf("fixture failure: the held target had published its answer, written %v after the probe started, before the verdict", at.Sub(start))
				}
			}

			var finding answerFinding
			var reason string
			verdictDone := make(chan struct{})
			go func() {
				defer close(verdictDone)
				finding, reason = answer.await("the target", srv, run, start, by, tt.limit)
			}()
			// joinVerdict lets a target still held go, which ends even a wait without a bound, and joins the verdict.
			joinVerdict := func() {
				answer.unhold()
				join := time.NewTimer(abandonWaitLimit)
				defer join.Stop()
				select {
				case <-verdictDone:
				case <-join.C:
					t.Errorf("fixture failure: the verdict had not returned %v after the target was released", abandonWaitLimit)
				}
			}
			if tt.controlledBound {
				started := time.NewTimer(abandonWaitLimit)
				defer started.Stop()
				select {
				case d := <-requested:
					if d != tt.limit {
						t.Errorf("the verdict bounded its wait by %v, want the configured %v", d, tt.limit)
					}
				case <-verdictDone:
					t.Fatalf("the verdict returned the answer %v before it started the bound of its wait: %q", finding, reason)
				case <-started.C:
					joinVerdict()
					t.Fatalf("the verdict had started no bound for its wait %v after it began", abandonWaitLimit)
				}
				taken := time.NewTimer(abandonWaitLimit)
				defer taken.Stop()
				select {
				case fire <- time.Now():
				case <-verdictDone:
					t.Fatalf("the verdict returned the answer %v before the bound of its wait expired: %q", finding, reason)
				case <-taken.C:
					joinVerdict()
					t.Fatalf("the verdict started the bound of its wait but had not taken its end %v later", abandonWaitLimit)
				}
			}
			watchdog := time.NewTimer(tt.limit + abandonWaitLimit)
			defer watchdog.Stop()
			select {
			case <-verdictDone:
			case <-watchdog.C:
				joinVerdict()
				t.Fatalf("the verdict's wait had not ended %v after its bound of %v; it ended only once the target was released", abandonWaitLimit, tt.limit)
			}
			t.Logf("the verdict found the answer %v: %q", finding, reason)

			if finding != tt.want {
				t.Errorf("the verdict found the answer %v, want %v; its reason: %q", finding, tt.want, reason)
			}
			switch tt.want {
			case answerInTime:
				answer.requireWaitedFor(t)
			case answerLate:
				if want := "the target finished writing its answer "; !strings.HasPrefix(reason, want) {
					t.Errorf("the verdict's reason %q does not start with %q", reason, want)
				}
			case answerMissing:
				want := fmt.Sprintf("the target accepted the probe's connection but never finished writing an answer: %v after the row began to wait for it, it had written its answer and not yet published it; requests it parsed: %q; the probe returned %+v", tt.limit, []string{tt.probe.path}, tt.probe.answered(srv.port))
				if diff := gocmp.Diff(want, reason); diff != "" {
					t.Errorf("the verdict's reason mismatch (-want +got):\n%s", diff)
				}
				select {
				case <-answer.published:
					t.Error("fixture failure: the target published its answer while it was held")
				default:
				}
			}

			srv.requireClientClosed(t, run)
			// Stopping joins the responder, so what it recorded is complete; a target still held is let go first.
			answer.unhold()
			srv.stop(t)
			if diff := gocmp.Diff([]string{tt.probe.path}, srv.requestLog()); diff != "" {
				t.Errorf("requests parsed by the target mismatch (-want +got):\n%s", diff)
			}
			if answer.answeredAt.Load() == nil {
				t.Error("fixture failure: the released target never published the time its write completed")
			}
		})
	}
}

// nilDial is a dial override that returns neither a connection nor an error.
type nilDial struct {
	calls atomic.Int32
}

func (d *nilDial) DialContext(context.Context, string, string) (net.Conn, error) {
	d.calls.Add(1)
	return nil, nil
}

// TestProbeDialOverrideReturningNothing gives the probe a dial override that returns neither a connection nor an
// error. The exchange fails as "request failed", and the probe returns without a panic. The leaf runs in a row process
// of its own (runRowProcess), so a probe that panics on a goroutine of its own ends only that process.
func TestProbeDialOverrideReturningNothing(t *testing.T) {
	tests := map[string]struct {
		row string
	}{
		"error: LM Studio probe whose dial override returns nothing fails the request": {row: "dial-override-nothing"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) { runRowProcess(t, tt.row) })
	}
}

// runDialOverrideNothingRow is the body of TestProbeDialOverrideReturningNothing's leaf. A panic of the probe call is
// recovered where the probe is called and reported as the row's failure with the panic's value. A panic on a goroutine
// the probe started cannot be recovered there: it ends the row process, which the parent reports as undetermined with
// the process's output.
func runDialOverrideNothingRow(t *testing.T, _ *namedResolver) {
	t.Helper()
	probe := studioLocalProbe
	// A probe that bypassed its dial override would be refused by this closed port, never reach another host.
	port := closedLoopbackPort(t)
	dial := &nilDial{}
	opts := localprov.WithProbeDial(localprov.ProbeOptions{}, dial)
	configDir := t.TempDir()
	var clock eventClock
	var panicked atomic.Pointer[string]
	run := startProbe(t, &clock, func() any {
		defer func() {
			if r := recover(); r != nil {
				value := fmt.Sprint(r)
				panicked.Store(&value)
			}
		}()
		return probe.run(t.Context(), port, configDir, opts)
	})
	waitLimit := localprov.DefaultProbeTimeout + abandonWaitLimit
	returned := awaitReturn(run, waitLimit)
	if value := panicked.Load(); value != nil {
		violation(t, "the probe panicked: %s", *value)
		return
	}
	if dial.calls.Load() == 0 {
		undetermined(t, "the probe never called its dial override")
	}
	if !returned {
		violation(t, "the probe had not returned %v after it started, though it called its dial override", waitLimit)
		return
	}
	if diff := gocmp.Diff(probe.failed(port, "request failed"), run.state); diff != "" {
		violation(t, "probe state mismatch (-want +got):\n%s", diff)
	}
}

// recordingConn is a dialled connection whose Close is tracked as trackedConn tracks it, and which also records the
// time Close was entered, the first non-empty Read, and, on the event clock, the entry of every Write.
type recordingConn struct {
	*trackedConn
	firstReadAt  atomic.Pointer[time.Time]
	closeEntered atomic.Pointer[time.Time]
	// closeDone is closed when a call of Close has completed.
	closeDone chan struct{}
	closeOnce sync.Once
	// onWrite, when set, is called with the number of every Write entry, before the write.
	onWrite func(at int64)

	mu     sync.Mutex
	writes []int64
}

func (c *recordingConn) Read(b []byte) (int, error) {
	n, err := c.trackedConn.Read(b)
	if n > 0 && c.firstReadAt.Load() == nil {
		stampOnce(&c.firstReadAt)
	}
	return n, err
}

func (c *recordingConn) Write(b []byte) (int, error) {
	at := c.clock.tick()
	c.mu.Lock()
	c.writes = append(c.writes, at)
	c.mu.Unlock()
	if c.onWrite != nil {
		c.onWrite(at)
	}
	return c.trackedConn.Write(b)
}

func (c *recordingConn) Close() error {
	now := time.Now()
	c.closeEntered.CompareAndSwap(nil, &now)
	err := c.trackedConn.Close()
	c.closeOnce.Do(func() { close(c.closeDone) })
	return err
}

// writeTicks returns the event clock's number of every Write entry so far, in order.
func (c *recordingConn) writeTicks() []int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.writes)
}

// closedBefore reports whether Close on c had completed when the probe of run returned.
func (c *recordingConn) closedBefore(run *probeRun) bool {
	at := c.closedAt.Load()
	return at != 0 && at <= run.returnedAt
}

// loopbackCall is one call of a loopbackDial that returned a connection.
type loopbackCall struct {
	// deadline is the bound the call was given; hasDeadline is whether it was given one.
	deadline    time.Time
	hasDeadline bool
	// returnedAt is the time taken under the override's lock just before the call returned: the override's last
	// action, not the moment the code under test observed what it returned.
	returnedAt time.Time
}

// dialRefusal is one address a loopbackDial refused, numbered on the event clock.
type dialRefusal struct {
	at   int64
	what string
}

// loopbackDial is a row's dial override. It accepts only the TCP networks and the addresses of the row's target,
// dials the target's literal IPv4 loopback address under the earlier of the bound it is given and its own watchdog,
// abandonWaitLimit, and returns the same socket wrapped in a recordingConn, together with err when err is set. It
// records every address it refused and every connection it returned. Its teardown refuses new and late dials and
// accounts for every connection it handed out.
type loopbackDial struct {
	clock   *eventClock
	port    uint16
	allowed []string
	err     error
	// onWrite, when set before the probe starts, is handed to every connection the override returns.
	onWrite func(at int64)

	tearOnce sync.Once

	mu       sync.Mutex
	closed   bool
	inflight int
	refused  []dialRefusal
	// reportedRefused is how many of the refusals a row has already reported.
	reportedRefused int
	// late counts the calls that reached the override after its teardown began.
	late  int
	conns []*recordingConn
	calls []loopbackCall
}

// newLoopbackDial returns an override for the target on port, at 127.0.0.1 and at each of hosts.
func newLoopbackDial(clock *eventClock, port uint16, err error, hosts ...string) *loopbackDial {
	d := &loopbackDial{clock: clock, port: port, err: err}
	for _, host := range append([]string{"127.0.0.1"}, hosts...) {
		d.allowed = append(d.allowed, net.JoinHostPort(host, strconv.Itoa(int(port))))
	}
	return d
}

func (d *loopbackDial) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	d.mu.Lock()
	switch {
	case network != "tcp" && network != "tcp4" || !slices.Contains(d.allowed, address):
		d.refused = append(d.refused, dialRefusal{at: d.clock.tick(), what: network + " " + address})
		d.mu.Unlock()
		return nil, errors.New("the row's dial override refuses " + network + " " + address)
	case d.closed:
		d.late++
		d.mu.Unlock()
		return nil, errors.New("the row's dial override is closed")
	}
	d.inflight++
	d.mu.Unlock()
	deadline, hasDeadline := ctx.Deadline()
	// The watchdog bounds the dial without replacing an earlier bound the probe gave it.
	dialCtx, cancel := context.WithTimeout(ctx, abandonWaitLimit)
	defer cancel()
	conn, err := fixtureDialer().DialContext(dialCtx, "tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(d.port))))
	d.mu.Lock()
	defer d.mu.Unlock()
	d.inflight--
	if err != nil {
		return nil, err
	}
	if d.closed {
		// The teardown began while this call dialled: the connection is closed raw and counted, never handed out.
		_ = conn.Close()
		d.late++
		return nil, errors.New("the row's dial override closed while it dialled")
	}
	c := &recordingConn{trackedConn: &trackedConn{Conn: conn, clock: d.clock}, closeDone: make(chan struct{}), onWrite: d.onWrite}
	d.conns = append(d.conns, c)
	d.calls = append(d.calls, loopbackCall{deadline: deadline, hasDeadline: hasDeadline, returnedAt: time.Now()})
	return c, d.err
}

// snapshot returns the connections handed out and their calls, in order.
func (d *loopbackDial) snapshot() ([]*recordingConn, []loopbackCall) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.conns), slices.Clone(d.calls)
}

// forbidRefused reports every address the override refused that the row has not reported yet, each as a violation
// labelled with its side of the probe's return, numbered returned, and with when it was seen.
func (d *loopbackDial) forbidRefused(t *testing.T, returned int64, seen string) {
	t.Helper()
	d.mu.Lock()
	fresh := slices.Clone(d.refused[d.reportedRefused:])
	d.reportedRefused = len(d.refused)
	d.mu.Unlock()
	for _, r := range fresh {
		violation(t, "the probe asked its dial override for %s, which is not the row's target, %s (seen %s)", r.what, sideOfReturn(r.at, returned), seen)
	}
}

// teardown runs once: after the row's primary verdict, and as a cleanup. It refuses new and late dials, runs stopPeer,
// which releases anything still blocked on the peer, and waits, within abandonWaitLimit, until no call is still
// dialling and, when awaitClose is set, until Close on every connection it handed out has completed. Then it closes
// raw, without a tracked Close, every connection whose Close has not completed, or every connection when awaitClose
// is unset. A connection or a dial it could not account for when awaitClose is set, and a dial that reached the
// override after the teardown began, are reported.
func (d *loopbackDial) teardown(t *testing.T, awaitClose bool, stopPeer func()) {
	t.Helper()
	d.tearOnce.Do(func() {
		d.mu.Lock()
		d.closed = true
		d.mu.Unlock()
		stopPeer()
		settled := waitUntil(abandonWaitLimit, func() bool {
			d.mu.Lock()
			defer d.mu.Unlock()
			if d.inflight > 0 {
				return false
			}
			for _, c := range d.conns {
				select {
				case <-c.closeDone:
				default:
					if awaitClose {
						return false
					}
				}
			}
			return true
		})
		d.mu.Lock()
		conns, inflight, late := slices.Clone(d.conns), d.inflight, d.late
		d.mu.Unlock()
		open := 0
		for _, c := range conns {
			select {
			case <-c.closeDone:
			default:
				open++
				_ = c.Conn.Close()
			}
		}
		switch {
		case inflight > 0:
			t.Errorf("fixture failure: %d dial(s) of the override were still running %v after the row's teardown began", inflight, abandonWaitLimit)
		case awaitClose && !settled:
			violation(t, "Close on %d of %d connection(s) had not completed %v after the row's teardown began; the fixture closed them", open, len(conns), abandonWaitLimit)
		}
		if late > 0 {
			violation(t, "%d dial(s) reached the probe's dial override after the row's teardown began", late)
		}
	})
}

// isRefusedErrno reports whether errno is the platform's refused-connection code.
func isRefusedErrno(errno syscall.Errno) bool {
	// Windows reports WSAECONNREFUSED, 10061, not the POSIX value of syscall.ECONNREFUSED.
	return errno == syscall.ECONNREFUSED || runtime.GOOS == "windows" && errno == 10061
}

// requireNoBytes reports every connection of peers on which the server had received a byte when the row sampled it,
// which when describes; the sample is taken at that observed event, not at the instant of the probe's return.
func requireNoBytes(t *testing.T, when string, peers []*tlsPeerConn) {
	t.Helper()
	for i, c := range peers {
		if n := c.received.Load(); n != 0 {
			violation(t, "sampled %s, the server had received %d byte(s) on connection %d of %d, want none written", when, n, i+1, len(peers))
		}
	}
}

// TestProbeDialOverrideReturningConnectionAndError gives the probe a dial override that returns a live loopback
// connection together with the error of a refused connection, and a probe deadline shorter than abandonCloseLinger,
// so Close on that connection completes after the deadline. The connection is never used, Close on it has completed
// before the probe returns, and the probe keeps the refused connection's classification, not its timeout. It runs in
// the shared test process: it replaces no resolver.
func TestProbeDialOverrideReturningConnectionAndError(t *testing.T) {
	const (
		// bothDeadline is under abandonCloseLinger, so a Close that starts at or after the dial completes after it, and
		// is as long as that allows, so a slow host still sees the dial return well before it.
		bothDeadline = 80 * time.Millisecond
		// bothHeadroom is how long before the deadline the override's last action must have happened.
		bothHeadroom = bothDeadline / 2
	)
	tests := map[string]struct {
		probe localProbe
	}{
		"error: LM Studio probe whose dial override returns a connection and a refusal reports the refusal and closes the connection": {
			probe: studioLocalProbe,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), abandonWaitLimit)
			defer cancel()
			refusedConn, refused := fixtureDialer().DialContext(ctx, "tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(closedLoopbackPort(t)))))
			if refused == nil {
				_ = refusedConn.Close()
				undetermined(t, "a dial to a closed loopback port was not refused")
			}
			if errno, ok := errors.AsType[syscall.Errno](refused); !ok || !isRefusedErrno(errno) {
				undetermined(t, "the dial to a closed loopback port failed with %v, not with the refused-connection code", refused)
			}
			var clock eventClock
			srv := startSilentListener(t, &clock)
			dial := newLoopbackDial(&clock, srv.port, refused)
			// The raw cleanup closes every client connection the override handed out without a tracked Close. It is
			// registered before the probe's own cleanup, so it runs after the probe is joined and after the verdict
			// below, on every path.
			t.Cleanup(func() { dial.teardown(t, false, func() { srv.stop(t) }) })
			opts := localprov.WithProbeDial(localprov.ProbeOptions{Timeout: bothDeadline}, dial)
			configDir := t.TempDir()
			start := time.Now()
			run := startProbe(t, &clock, func() any { return tt.probe.run(t.Context(), srv.port, configDir, opts) }, func() { srv.stop(t) })
			waitLimit := bothDeadline + abandonWaitLimit
			returned := awaitReturn(run, waitLimit)

			conns, calls := dial.snapshot()
			// Independent evidence first: an address outside the target, a Close that had not completed, a byte written.
			dial.forbidRefused(t, returnedTick(run), "at the verdict")
			allClosed := returned
			if returned {
				for i, c := range conns {
					if !c.closedBefore(run) {
						allClosed = false
						violation(t, "Close on connection %d of %d had not completed when the probe returned", i+1, len(conns))
					}
				}
			}
			requireNoBytes(t, "once the wait for the probe's return ended", srv.accepted())
			// The stimulus: a connection handed out with the refusal early enough before the deadline. The deadline is
			// the one the override received, or, when it received none, the probe's start plus its budget, which is no
			// later than the probe's own deadline.
			if len(conns) == 0 {
				undetermined(t, "the dial override returned no connection")
			}
			deadline := start.Add(bothDeadline)
			if calls[0].hasDeadline {
				deadline = calls[0].deadline
			}
			if calls[0].returnedAt.After(deadline.Add(-bothHeadroom)) {
				undetermined(t, "the dial override's last action came %v before the probe's deadline, less than %v", deadline.Sub(calls[0].returnedAt), bothHeadroom)
			}
			if !returned {
				violation(t, "the probe had not returned %v after it started, though its dial override returned the refusal %v before its deadline", waitLimit, deadline.Sub(calls[0].returnedAt))
				return
			}

			want := tt.probe.failed(srv.port, "ECONNREFUSED")
			if timedOut := tt.probe.failed(srv.port, "timeout: "+tt.probe.url(srv.port)); gocmp.Equal(timedOut, run.state) {
				// Close entered before the deadline shows the code under test had observed the refusal before it;
				// otherwise its observation may itself have been late.
				entered := conns[0].closeEntered.Load()
				if entered == nil || !entered.Before(deadline) {
					undetermined(t, "the probe reported its timeout, and Close on the connection was not entered before the deadline, so the refusal may have been observed late")
				}
				violation(t, "the probe reported %q, though the override's last action came %v and Close was entered %v before the deadline; want %q", "timeout: "+tt.probe.url(srv.port), deadline.Sub(calls[0].returnedAt), deadline.Sub(*entered), "ECONNREFUSED")
			} else if diff := gocmp.Diff(want, run.state); diff != "" {
				violation(t, "probe state mismatch (-want +got):\n%s", diff)
			}
			if elapsed := run.returnedTime.Sub(start); elapsed > bothDeadline+abandonReturnMargin {
				violation(t, "the probe returned %v after it started, want at most %v", elapsed, bothDeadline+abandonReturnMargin)
			}
			// The server's view is an eventual check; it can only follow a Close the probe completed.
			if allClosed {
				requireNoBytes(t, "once the server saw the connection end", srv.requireClientClosed(t, run))
			}
		})
	}
}

// TestProbeNamedHTTPSHandshakeNeverCompletes probes LM Studio at https://<name>.:<port>, where the name is the row's
// fresh name under the reserved top-level domain test, through a dial override that connects every dial of the
// target, named or numeric, to the target's literal loopback address, served on 127.0.0.1 only by a listener that
// only counts the bytes the client sends and never answers, with a configured deadline. The probe reports the timeout
// naming the first URL within its bound plus abandonReturnMargin; Close on its connection has completed before it
// returns, and the server sees the connection closed by the client. The leaf runs in a row process of its own
// (runRowProcess).
func TestProbeNamedHTTPSHandshakeNeverCompletes(t *testing.T) {
	tests := map[string]struct {
		row string
	}{
		"error: LM Studio at a named https origin whose handshake never completes times out naming the first URL and closes its connection": {
			row: "named-https-silent-handshake",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) { runRowProcess(t, tt.row) })
	}
}

// runSilentHandshakeRow is the body of TestProbeNamedHTTPSHandshakeNeverCompletes's leaf. The override dials the
// literal address, so the row needs no lookup witness. Its stimulus is a connection the override handed out, accepted
// by the listener, whose first byte the listener read before the probe returned, both numbered on the row's clock.
func runSilentHandshakeRow(t *testing.T, res *namedResolver) {
	t.Helper()
	clock := &res.clock
	srv := startSilentListener(t, clock)
	origin := namedURL("https", res.name, srv.port, "")
	configDir := t.TempDir()
	lookup := studioNamedLookup(origin)
	dial := newLoopbackDial(clock, srv.port, nil, res.name, res.host)
	// The teardown stops the listener, which ends a handshake still waiting on it, and waits until Close on every
	// connection the override handed out has completed. It runs after the verdict below and as a cleanup.
	teardown := func() { dial.teardown(t, true, func() { srv.stop(t) }) }
	t.Cleanup(teardown)
	opts := localprov.WithProbeDial(localprov.ProbeOptions{Timeout: namedDeadline}, dial)
	start := time.Now()
	run := startProbe(t, clock, func() any { return localprov.ProbeStudio(t.Context(), lookup, configDir, opts) }, teardown)
	waitLimit := namedDeadline + abandonWaitLimit
	returned := awaitReturn(run, waitLimit)

	conns, _ := dial.snapshot()
	dial.forbidRefused(t, returnedTick(run), "at the verdict")
	rec := res.record()
	rec.requireStable(t)
	if len(conns) == 0 {
		undetermined(t, "the dial override returned no connection")
	}
	peers := srv.accepted()
	if len(peers) == 0 {
		undetermined(t, "the silent listener accepted no connection")
	}
	if !returned {
		if slices.ContainsFunc(peers, func(c *tlsPeerConn) bool { return c.firstByteAt.Load() != 0 }) {
			violation(t, "the probe had not returned %v after it started, though its handshake had begun", waitLimit)
			return
		}
		undetermined(t, "the probe had not returned %v after it started and no client byte reached the listener", waitLimit)
	}
	for i, c := range peers {
		if at := c.firstByteAt.Load(); at == 0 || at > run.returnedAt {
			undetermined(t, "connection %d of %d delivered no client byte before the probe returned", i+1, len(peers))
		}
	}

	// The primary verdict, frozen before the teardown.
	allClosed := true
	for i, c := range conns {
		if !c.closedBefore(run) {
			allClosed = false
			violation(t, "Close on connection %d of %d had not completed when the probe returned", i+1, len(conns))
		}
	}
	want := localprov.StudioState{Enabled: true, BaseURL: origin, Error: "timeout: " + origin + "/api/v1/models"}
	if diff := gocmp.Diff(want, run.state); diff != "" {
		violation(t, "probe state mismatch (-want +got):\n%s", diff)
	}
	if elapsed := run.returnedTime.Sub(start); elapsed > namedDeadline+abandonReturnMargin {
		violation(t, "the probe returned %v after it started, want at most %v", elapsed, namedDeadline+abandonReturnMargin)
	}
	// The server's view is an eventual check; it can only follow a Close the probe completed.
	if allClosed {
		srv.requireClientClosed(t, run)
	}
	teardown()
}

// writeWitness ends a caller inside the request's WroteRequest callback, after an error-free write of the request,
// and brackets that end with two numbers on the clock that numbers every Write entry: a Write numbered after after
// began once the caller had ended, and one numbered between before and after began while it was ending. A successful
// WroteRequest can precede the request's actual wire I/O: the standard writer flushes its buffer after the callback.
type writeWitness struct {
	clock *eventClock
	// end ends the caller; it runs once, inside the first error-free WroteRequest callback.
	end func()

	before, after atomic.Int64
	endedAt       atomic.Pointer[time.Time]
	writeFailed   atomic.Bool
}

// trace returns the client trace that carries the witness's WroteRequest callback.
func (w *writeWitness) trace() *httptrace.ClientTrace {
	return &httptrace.ClientTrace{
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err != nil {
				w.writeFailed.Store(true)
				return
			}
			if w.before.Load() != 0 {
				return
			}
			w.before.Store(w.clock.tick())
			stampOnce(&w.endedAt)
			w.end()
			w.after.Store(w.clock.tick())
		},
	}
}

// lateWrites returns, per connection, the numbers of the Write entries that began after the caller ended, and how many
// Writes began while it was ending.
func (w *writeWitness) lateWrites(conns []*recordingConn) (late [][]int64, ambiguous int) {
	before, after := w.before.Load(), w.after.Load()
	late = make([][]int64, len(conns))
	if after == 0 {
		return late, 0
	}
	for i, c := range conns {
		for _, at := range c.writeTicks() {
			switch {
			case at > after:
				late[i] = append(late[i], at)
			case at > before:
				ambiguous++
			}
		}
	}
	return late, ambiguous
}

// reportLateWrites reports, as violations, the Writes in late beyond the first reported[i] of each connection, each
// labelled with its side of the probe's return and with when it was seen, and returns the new counts.
func reportLateWrites(t *testing.T, late [][]int64, reported []int, returned int64, seen string) []int {
	t.Helper()
	counts := make([]int, len(late))
	for i, ticks := range late {
		counts[i] = len(ticks)
		from := 0
		if i < len(reported) {
			from = reported[i]
		}
		for _, at := range ticks[min(from, len(ticks)):] {
			violation(t, "a Write on connection %d of %d began after the caller's context ended, %s (seen %s); want none", i+1, len(late), sideOfReturn(at, returned), seen)
		}
	}
	return counts
}

// requireStimulus ends the row as undetermined unless the request's write reported no error and the caller ended
// there, the override returned a connection the listener accepted, and no Write began while the caller was ending.
func (w *writeWitness) requireStimulus(t *testing.T, conns []*recordingConn, srv *tlsPeer, ambiguous int) {
	t.Helper()
	switch {
	case w.writeFailed.Load():
		undetermined(t, "the request's write reported an error, so the caller's end did not follow a completed write")
	case w.after.Load() == 0:
		undetermined(t, "the request was never reported written, so the caller did not end there")
	case len(conns) == 0:
		undetermined(t, "the dial override returned no connection")
	case len(srv.accepted()) == 0:
		undetermined(t, "the silent listener accepted no connection")
	case ambiguous > 0:
		undetermined(t, "%d Write(s) began while the caller's context was ending, so which side of the end they began on is unknown", ambiguous)
	}
}

// TestProbeWritesNothingAfterCallerEnded probes LM Studio at its literal loopback origin, served on 127.0.0.1 only by
// a listener that never answers, through a dial override that wraps the connection to number the entry of every Write.
// The caller's context, a standard cancelable context, ends synchronously inside the request's WroteRequest callback,
// after an error-free write of the short, bodyless request, and its end reaches every context derived from it at
// once. The probe reports "canceled", no Write on the connection begins after the caller ended, and Close on the
// connection has completed when the probe returns. It runs in the shared test process: it replaces no resolver.
func TestProbeWritesNothingAfterCallerEnded(t *testing.T) {
	tests := map[string]struct {
		probe localProbe
	}{
		"error: LM Studio probe whose caller ends as its request is written reports canceled and writes nothing after it": {
			probe: studioLocalProbe,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var clock eventClock
			srv := startSilentListener(t, &clock)
			dial := newLoopbackDial(&clock, srv.port, nil)
			teardown := func() { dial.teardown(t, true, func() { srv.stop(t) }) }
			t.Cleanup(teardown)
			ctx, cancel := context.WithCancel(t.Context())
			witness := &writeWitness{clock: &clock, end: cancel}
			traced := httptrace.WithClientTrace(ctx, witness.trace())
			opts := localprov.WithProbeDial(localprov.ProbeOptions{Timeout: time.Minute}, dial)
			configDir := t.TempDir()
			start := time.Now()
			run := startProbe(t, &clock, func() any { return tt.probe.run(traced, srv.port, configDir, opts) }, cancel, teardown)
			returned := awaitReturn(run, abandonWaitLimit)

			conns, _ := dial.snapshot()
			dial.forbidRefused(t, returnedTick(run), "at the verdict")
			// Independent evidence first: a Write that began after the caller ended, even on a closed socket.
			late, ambiguous := witness.lateWrites(conns)
			reported := reportLateWrites(t, late, nil, returnedTick(run), "at the verdict")
			witness.requireStimulus(t, conns, srv, ambiguous)
			if !returned {
				violation(t, "the probe had not returned %v after it started, though the caller's context ended after its request was written", abandonWaitLimit)
				return
			}

			if diff := gocmp.Diff(tt.probe.failed(srv.port, "canceled"), run.state); diff != "" {
				violation(t, "probe state mismatch (-want +got):\n%s", diff)
			}
			if ceiling := witness.endedAt.Load().Add(abandonReturnMargin); run.returnedTime.After(ceiling) {
				violation(t, "the probe returned %v after it started, later than the caller's end plus %v", run.returnedTime.Sub(start), abandonReturnMargin)
			}
			for i, c := range conns {
				if !c.closedBefore(run) {
					violation(t, "Close on connection %d of %d had not completed when the probe returned", i+1, len(conns))
				}
			}
			// The teardown keeps every Write recorded since; one recorded after the verdict's sample is reported too.
			teardown()
			late, _ = witness.lateWrites(conns)
			reportLateWrites(t, late, reported, returnedTick(run), "after the teardown")
		})
	}
}

// foreignCaller is a caller's context of a type of its own: its own Done channel and Err, no deadline, values
// forwarded from an inner context that carries the row's trace, and the documented AfterFunc(func()) func() bool
// scheduling hook. The context package registers a context derived from it through that hook, so its end reaches
// derived contexts only when a registered callback runs. The fixture holds every callback until it releases them:
// while held, the caller has ended and no derived context has.
type foreignCaller struct {
	// inner supplies Value; its own end is never consulted.
	inner context.Context
	clock *eventClock
	done  chan struct{}

	endOnce     sync.Once
	releaseOnce sync.Once

	mu       sync.Mutex
	released bool
	held     []*heldCallback
	running  int
	// registeredAt and startedAt number, on the row's clock, every AfterFunc registration and every start of a
	// callback.
	registeredAt []int64
	startedAt    []int64
}

// heldCallback is one function registered through foreignCaller.AfterFunc.
type heldCallback struct {
	f                func()
	started, stopped bool
}

func newForeignCaller(clock *eventClock) *foreignCaller {
	return &foreignCaller{clock: clock, done: make(chan struct{})}
}

func (c *foreignCaller) Deadline() (time.Time, bool) { return time.Time{}, false }

func (c *foreignCaller) Done() <-chan struct{} { return c.done }

func (c *foreignCaller) Err() error {
	select {
	case <-c.done:
		return context.Canceled
	default:
		return nil
	}
}

func (c *foreignCaller) Value(key any) any { return c.inner.Value(key) }

// AfterFunc registers f to run in its own goroutine once the caller has ended and the fixture has released the
// callbacks. The returned stop reports true only when it kept f from starting.
func (c *foreignCaller) AfterFunc(f func()) func() bool {
	h := &heldCallback{f: f}
	c.mu.Lock()
	c.registeredAt = append(c.registeredAt, c.clock.tick())
	c.held = append(c.held, h)
	c.startReadyLocked()
	c.mu.Unlock()
	return func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		if h.started || h.stopped {
			return false
		}
		h.stopped = true
		return true
	}
}

// startReadyLocked starts every callback that is neither started nor stopped, each in its own goroutine, once the
// caller has ended and the fixture has released the callbacks. c.mu is held.
func (c *foreignCaller) startReadyLocked() {
	if !c.released || c.Err() == nil {
		return
	}
	for _, h := range c.held {
		if h.started || h.stopped {
			continue
		}
		h.started = true
		c.startedAt = append(c.startedAt, c.clock.tick())
		c.running++
		go func() {
			defer func() {
				c.mu.Lock()
				c.running--
				c.mu.Unlock()
			}()
			h.f()
		}()
	}
}

// end ends the caller: Done is closed and Err is context.Canceled from then on. Held callbacks stay held.
func (c *foreignCaller) end() {
	c.endOnce.Do(func() {
		close(c.done)
		c.mu.Lock()
		c.startReadyLocked()
		c.mu.Unlock()
	})
}

// release ends the caller when nothing has, releases every held callback and joins the callbacks, bounded. It runs
// once: after the row's verdict, and as a stop of the probe's cleanup, before the sockets are torn down.
func (c *foreignCaller) release(t *testing.T) {
	t.Helper()
	c.releaseOnce.Do(func() {
		c.mu.Lock()
		c.released = true
		c.mu.Unlock()
		c.end()
		c.mu.Lock()
		c.startReadyLocked()
		c.mu.Unlock()
		joined := waitUntil(abandonWaitLimit, func() bool {
			c.mu.Lock()
			defer c.mu.Unlock()
			return c.running == 0
		})
		if !joined {
			t.Errorf("fixture failure: a released callback of the caller had not returned %v after the release", abandonWaitLimit)
		}
	})
}

// schedule returns the numbers of the AfterFunc registrations and of the callback starts so far, and whether the
// fixture has released the callbacks.
func (c *foreignCaller) schedule() (registered, started []int64, released bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.registeredAt), slices.Clone(c.startedAt), c.released
}

// TestProbeWritesNothingAfterForeignCallerEnded probes LM Studio at its literal loopback origin, served on 127.0.0.1
// only by a listener that never answers, through a dial override that wraps the connection to number the entry of
// every Write and track its Close. The caller is a foreignCaller: inside the request's error-free WroteRequest
// callback its own Done closes and its Err becomes context.Canceled, while the fixture holds every callback the
// contexts derived from it registered, so the end reaches none of them. With propagation still held, the probe
// returns "canceled", no Write on the connection begins after the caller ended, and Close on the connection has
// completed before the probe returns. The fixture's verdict watchdog, abandonWaitLimit, is shorter than the probe's
// configured budget of a minute: a probe that has not returned by then, once the schedule was established, fails. The
// fixture releases propagation only after the verdict is frozen, then joins the callbacks, tears down the sockets and
// joins the probe. It runs in the shared test process: it replaces no resolver.
func TestProbeWritesNothingAfterForeignCallerEnded(t *testing.T) {
	tests := map[string]struct {
		probe localProbe
	}{
		"error: LM Studio probe whose own caller ends as its request is written, with the end held from derived contexts, reports canceled and writes nothing after it": {
			probe: studioLocalProbe,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var clock eventClock
			srv := startSilentListener(t, &clock)
			dial := newLoopbackDial(&clock, srv.port, nil)
			teardown := func() { dial.teardown(t, true, func() { srv.stop(t) }) }
			t.Cleanup(teardown)
			caller := newForeignCaller(&clock)
			witness := &writeWitness{clock: &clock, end: caller.end}
			caller.inner = httptrace.WithClientTrace(t.Context(), witness.trace())
			// forbidden is closed at the entry of the first Write that began after the caller ended, so the verdict can
			// freeze that failure while propagation is still held.
			forbidden := make(chan struct{})
			var forbiddenOnce sync.Once
			dial.onWrite = func(at int64) {
				if after := witness.after.Load(); after != 0 && at > after {
					forbiddenOnce.Do(func() { close(forbidden) })
				}
			}
			release := func() { caller.release(t) }
			opts := localprov.WithProbeDial(localprov.ProbeOptions{Timeout: time.Minute}, dial)
			configDir := t.TempDir()
			start := time.Now()
			run := startProbe(t, &clock, func() any { return tt.probe.run(caller, srv.port, configDir, opts) }, release, teardown)
			watchdog := time.NewTimer(abandonWaitLimit)
			defer watchdog.Stop()
			froze := false
			select {
			case <-run.done:
			case <-forbidden:
				froze = true
			case <-watchdog.C:
			}
			returned := awaitReturn(run, 0)

			// The verdict, frozen while propagation is held. Independent evidence first: a Write that began after the
			// caller ended.
			conns, _ := dial.snapshot()
			dial.forbidRefused(t, returnedTick(run), "at the verdict")
			late, ambiguous := witness.lateWrites(conns)
			reported := reportLateWrites(t, late, nil, returnedTick(run), "at the verdict, propagation held")
			registered, started, released := caller.schedule()
			witness.requireStimulus(t, conns, srv, ambiguous)
			switch {
			case len(registered) == 0:
				undetermined(t, "the probe derived no context from its caller through AfterFunc, so no propagation was held")
			case released || len(started) > 0:
				t.Fatalf("fixture failure: propagation was released before the verdict")
			}
			if !returned {
				if froze {
					// The forbidden Write reported above is the row's frozen failure; the cleanup releases propagation,
					// tears down the sockets and joins the probe.
					return
				}
				violation(t, "the probe had not returned %v after it started, though its caller had ended after the request was written; propagation to its derived contexts was held", abandonWaitLimit)
				return
			}
			if diff := gocmp.Diff(tt.probe.failed(srv.port, "canceled"), run.state); diff != "" {
				violation(t, "probe state mismatch, propagation held (-want +got):\n%s", diff)
			}
			if ceiling := witness.endedAt.Load().Add(abandonReturnMargin); run.returnedTime.After(ceiling) {
				violation(t, "the probe returned %v after it started, later than the caller's end plus %v", run.returnedTime.Sub(start), abandonReturnMargin)
			}
			for i, c := range conns {
				if !c.closedBefore(run) {
					violation(t, "Close on connection %d of %d had not completed when the probe returned with propagation held", i+1, len(conns))
				}
			}

			// Only now: release propagation and join its callbacks, tear down the sockets, and report what began since.
			release()
			teardown()
			late, _ = witness.lateWrites(conns)
			reportLateWrites(t, late, reported, returnedTick(run), "after the release and the teardown")
		})
	}
}
