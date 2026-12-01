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

//go:build process && (darwin || linux)

package serveshim_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// lwtTControlKey names the Unix socket over which a test drives the test worker. It is set only in the environment of
// a supervisor that lwtTStart runs.
const lwtTControlKey = "SERVESHIM_SILENT_FIXTURE_CONTROL"

// lwtTAnsweredPath is the one ordinary request path the test worker answers.
const lwtTAnsweredPath = "/silent-fixture/answered"

// lwtTChildBound is the longest a test worker lives, should neither its supervisor nor its test end it.
const lwtTChildBound = 60 * time.Second

// lwtTAttemptWindow is the shortest time the relay's attempts for one request can take once a worker took it and stays
// current: the eighty pauses of 50 ms that follow its failed first attempt. A timer never fires early, so a correct
// relay is never faster.
const lwtTAttemptWindow = 80 * 50 * time.Millisecond

// lwtTJournalName and lwtTJournalLimit are the lifecycle journal's name in the state directory's logs directory and the
// most bytes a row reads of it.
const (
	lwtTJournalName  = "lifecycle.jsonl"
	lwtTJournalLimit = 64 << 10
)

// lwtTErrorTypes is the relay's fixed set of error types for a request a worker took and never answered.
var lwtTErrorTypes = []string{
	"interim-limit", "protocol-switch", "invalid-status", "head-too-large", "unexpected-eof", "eof", "connection-reset",
	"broken-pipe", "timeout", "connection-closed", "worker-leg-failure",
}

// lwtTDrainAnswer is the answer of a test worker to a public drain it does not hold.
const lwtTDrainAnswer = `{"ok":true,"draining":true}`

// lwtTHeld is a drain request the test worker read whole and holds unanswered, with its verdict.
type lwtTHeld struct {
	conn    net.Conn
	verdict string
}

// lwtTChild is the state of one test worker.
type lwtTChild struct {
	port int
	// token is the control token the test gave over the control connection; the worker reads no file.
	token                   atomic.Pointer[string]
	answered, taken, drains atomic.Int32
	holdDrain               atomic.Bool
	heldDrain               chan lwtTHeld
}

// counts are the worker's counts as it tells them: requests answered on lwtTAnsweredPath, ordinary requests taken
// without an answer, and drain requests received.
func (c *lwtTChild) counts() string {
	return fmt.Sprintf("%d %d %d", c.answered.Load(), c.taken.Load(), c.drains.Load())
}

// lwtTCloseClean ends a connection whose request was read whole: it half-closes the writing side first, so that the
// peer reads a clean end of stream, and reports whether that half-close was available.
func lwtTCloseClean(conn net.Conn) bool {
	half, ok := conn.(interface{ CloseWrite() error })
	clean := ok && half.CloseWrite() == nil
	_ = conn.Close()
	return clean
}

// lwtTLaneChild is the worker the supervisor under test starts through lwtTStart's launcher script, which runs this
// test binary again. It adopts the listener and the drain channel its supervisor announced, greets the test as the
// frozen counting child does ("hello", then "inherited" or "refused"), and then does only what the test tells it over
// its control connection: take the control token, serve, report, hold the next drain, drop the held drain, tell its
// counts, or crash. It writes no file and opens no path: the token comes over the control connection.
//
// Once serving it reads every request whole. It answers a request on lwtTAnsweredPath with 200 and its pid. A drain
// request is counted and judged; the next one after "drain-hold" is held unanswered for "drain-drop", any other is
// answered 202. Any other request is counted as taken and closed without a byte of answer, with a clean end of stream,
// and the worker stays alive and current. It says goodbye with its counts and exits when its supervisor goes away, and
// exits when the test closes its control connection. Its drain channel stays open for its whole life, since the
// channel's end would withdraw its generation's admission.
func lwtTLaneChild(ctx context.Context, control string) error {
	generation := os.Getenv("MODEL_GATEWAY_WORKER_GENERATION")
	if generation == "" || os.Getenv("MODEL_GATEWAY_CONTROL_FDS") != "3,4" {
		return errors.New("invalid worker descriptor environment")
	}
	report, live := os.NewFile(3, "port report"), os.NewFile(4, "parent liveness")
	if report == nil || live == nil {
		return errors.New("missing worker descriptors")
	}
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unix", control)
	if err != nil {
		return err
	}
	var writes sync.Mutex
	send := func(format string, args ...any) {
		writes.Lock()
		defer writes.Unlock()
		_, _ = fmt.Fprintf(conn, format+"\n", args...)
	}
	send("hello %d", os.Getpid())
	c := &lwtTChild{heldDrain: make(chan lwtTHeld, 1)}
	// As in the counting child, the farewell waits until the outcome of the adoption was published, and a command
	// that began is answered before it: the farewell holds answering from before it reads the counts until the exit.
	published := make(chan struct{})
	var answering sync.Mutex
	go func() {
		_, _ = io.Copy(io.Discard, live)
		<-published
		answering.Lock()
		send("parent gone %s", c.counts())
		os.Exit(0)
	}()
	ln, drain, err := adoptHandoff()
	if err != nil {
		send("refused %v", err)
		close(published)
		_, _ = io.Copy(io.Discard, conn)
		os.Exit(0)
	}
	defer func() { _ = drain.Close() }()
	c.port = ln.Addr().(*net.TCPAddr).Port
	send("inherited %d %s", c.port, generation)
	close(published)

	serve := sync.OnceFunc(func() {
		go func() {
			for {
				accepted, err := ln.Accept()
				if err != nil {
					return
				}
				go c.take(accepted)
			}
		}()
	})
	var held lwtTHeld
	commands := bufio.NewScanner(conn)
	for commands.Scan() {
		command, arg, _ := strings.Cut(commands.Text(), " ")
		// A wait for something the supervisor has to do comes before the command is carried out, without answering
		// held: a supervisor that goes away during it is answered by the farewell.
		if command == "await-drain" {
			held = <-c.heldDrain
		}
		answering.Lock()
		switch command {
		case "token":
			c.token.Store(&arg)
			send("token set")
		case "serve":
			serve()
			send("serving")
		case "report":
			line, err := json.Marshal(map[string]any{"type": "listening", "port": c.port, "generation": generation})
			if err == nil {
				_, err = report.Write(append(line, '\n'))
			}
			if err = errors.Join(err, report.Close()); err != nil {
				send("error %v", err)
			} else {
				send("reported")
			}
		case "drain-hold":
			c.holdDrain.Store(true)
			send("armed")
		case "await-drain":
			send("drain %s", held.verdict)
		case "drain-drop":
			switch {
			case held.conn == nil:
				send("error no drain is held")
			case lwtTCloseClean(held.conn):
				send("dropped")
			default:
				send("error the held drain's connection could not be half-closed")
			}
		case "requests":
			send("requests %s", c.counts())
		case "stop-listening":
			_ = ln.Close()
			send("stopped-listening")
		case "crash":
			// No answer and no orderly close of anything else: the process ends as a crash does.
			os.Exit(3)
		default:
			send("error unknown command %q", command)
		}
		answering.Unlock()
	}
	if err := commands.Err(); err != nil {
		return fmt.Errorf("read control commands: %w", err)
	}
	// The test closed its control socket.
	os.Exit(0)
	return nil
}

// take reads one request whole from conn and deals with it as lwtTLaneChild describes. A request counts as read whole
// only when its body was read to its declared length without error and nothing follows it.
func (c *lwtTChild) take(conn net.Conn) {
	_ = conn.SetDeadline(time.Now().Add(lwtTChildBound))
	br := bufio.NewReader(conn)
	req, err := http.ReadRequest(br)
	if err != nil {
		_ = conn.Close()
		return
	}
	_, bodyErr := io.Copy(io.Discard, req.Body)
	whole := bodyErr == nil && br.Buffered() == 0
	switch {
	case req.URL.Path == "/drain":
		c.drains.Add(1)
		verdict := c.drainVerdict(req, bodyErr, br.Buffered())
		if c.holdDrain.CompareAndSwap(true, false) {
			c.heldDrain <- lwtTHeld{conn: conn, verdict: verdict}
			return
		}
		_, _ = fmt.Fprintf(conn, "HTTP/1.1 202 Accepted\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", len(lwtTDrainAnswer), lwtTDrainAnswer)
		_ = conn.Close()
	case !whole:
		_ = conn.Close()
	case req.URL.Path == lwtTAnsweredPath:
		c.answered.Add(1)
		_, _ = fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nX-Child-Pid: %d\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", os.Getpid())
		_ = conn.Close()
	default:
		c.taken.Add(1)
		lwtTCloseClean(conn)
	}
}

// drainVerdict judges a drain request: an authenticated control request for this worker, read whole.
func (c *lwtTChild) drainVerdict(r *http.Request, bodyErr error, extra int) string {
	token := c.token.Load()
	switch {
	case r.Method != http.MethodPost:
		return "method " + r.Method
	case r.Host != "127.0.0.1:"+strconv.Itoa(c.port):
		return "host " + r.Host
	case token == nil || *token == "" || r.Header.Get("X-Model-Gateway-Control-Token") != *token:
		return "token"
	case r.Header.Get("Content-Type") != "application/json":
		return "content type " + r.Header.Get("Content-Type")
	case bodyErr != nil:
		return "body " + bodyErr.Error()
	case extra != 0:
		return "bytes after the body"
	}
	return "valid"
}

// lwtTJournalFile is the supervisor's lifecycle journal as a row created it before Run: the logs directory and the
// journal file stay open in the row from then on, and every reading goes through them.
type lwtTJournalFile struct {
	root *os.Root
	file *os.File
	info os.FileInfo
}

// lwtTHoldJournal creates the logs directory of state and, exclusively inside it, an empty journal, before the
// supervisor starts; both stay open until the row's cleanup.
func lwtTHoldJournal(t *testing.T, state string) *lwtTJournalFile {
	t.Helper()
	logs := filepath.Join(state, "logs")
	if err := os.Mkdir(logs, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(logs)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	file, err := root.OpenFile(lwtTJournalName, os.O_RDONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if !info.Mode().IsRegular() {
		t.Fatalf("test infrastructure: the journal the row created is %v, not a regular file", info.Mode())
	}
	return &lwtTJournalFile{root: root, file: file, info: info}
}

// snapshot reads the held journal whole, within lwtTJournalLimit bytes. It fails when the held file is no longer the
// regular file the row created, when the journal's name in the held directory no longer names that file, when the
// journal exceeds the limit, when it ends inside a record, or when any of these cannot be checked. It touches no test
// state, so that it can run on any goroutine.
func (j *lwtTJournalFile) snapshot() ([]byte, error) {
	held, err := j.file.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat the held journal: %w", err)
	}
	if !held.Mode().IsRegular() || !os.SameFile(held, j.info) {
		return nil, errors.New("the held journal is not the regular file the row created")
	}
	named, err := j.root.Lstat(lwtTJournalName)
	if err != nil {
		return nil, fmt.Errorf("look up the journal's name in the held logs directory: %w", err)
	}
	if !named.Mode().IsRegular() || !os.SameFile(named, j.info) {
		return nil, errors.New("the journal's name no longer names the file the row created")
	}
	if held.Size() > lwtTJournalLimit {
		return nil, fmt.Errorf("the journal holds %d bytes, more than %d", held.Size(), lwtTJournalLimit)
	}
	buf := make([]byte, lwtTJournalLimit+1)
	n, err := j.file.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("read the held journal: %w", err)
	}
	if n > lwtTJournalLimit {
		return nil, fmt.Errorf("the journal holds more than %d bytes", lwtTJournalLimit)
	}
	if n > 0 && buf[n-1] != '\n' {
		return nil, errors.New("the journal ends inside a record")
	}
	return buf[:n], nil
}

// lwtTJournal is what one reading of the journal held: how many supervisor-started records, the startedAt of the last
// one, and every worker-request-lost record without its time.
type lwtTJournal struct {
	started   int
	startedAt any
	lost      []map[string]any
}

// lwtTParse decodes one reading of the journal. It fails the row, and reports false, when the reading failed, when a
// record does not decode, or when the reading does not hold exactly one supervisor-started record: a reading that is
// not the supervisor's journal is never taken for one without any record.
func lwtTParse(t *testing.T, when string, data []byte, readErr error) (lwtTJournal, bool) {
	t.Helper()
	var j lwtTJournal
	if readErr != nil {
		t.Errorf("%s the journal could not be read, which is no evidence about any record: %v", when, readErr)
		return j, false
	}
	ok := true
	for line := range bytes.SplitSeq(data, []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal(line, &rec); err != nil {
			t.Errorf("%s a journal record %q does not decode: %v", when, line, err)
			ok = false
			continue
		}
		switch rec["event"] {
		case "supervisor-started":
			j.started++
			j.startedAt = rec["startedAt"]
		case "worker-request-lost":
			delete(rec, "at")
			j.lost = append(j.lost, rec)
		}
	}
	if j.started != 1 {
		t.Errorf("test infrastructure: %s the journal holds %d supervisor-started records; want exactly one, without which it is no evidence", when, j.started)
		ok = false
	}
	return j, ok
}

// lwtTCheckOneLost requires the reading j to hold exactly one worker-request-lost record, and that record to be the
// supervisor's report of a request the worker with pid took and never answered: the supervisor's component, pid and
// startedAt, that worker as its child, the outcome "response-lost" and errorType. An empty errorType requires one of
// the relay's fixed error types.
func lwtTCheckOneLost(t *testing.T, when string, j lwtTJournal, worker int, errorType string) {
	t.Helper()
	if len(j.lost) != 1 {
		t.Errorf("%s the journal held %d worker-request-lost records; want exactly one: %v", when, len(j.lost), j.lost)
		return
	}
	got := j.lost[0]
	if errorType == "" {
		v, ok := got["errorType"].(string)
		if !ok || !slices.Contains(lwtTErrorTypes, v) {
			t.Errorf("%s the worker-request-lost record's errorType is %#v; want one of the relay's fixed error types %q", when, got["errorType"], lwtTErrorTypes)
			return
		}
		errorType = v
	}
	want := map[string]any{
		"event": "worker-request-lost", "component": "supervisor", "pid": float64(os.Getpid()), "startedAt": j.startedAt,
		"child": map[string]any{"component": "worker", "pid": float64(worker)}, "outcome": "response-lost", "errorType": errorType,
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("%s the worker-request-lost record (-want +got):\n%s", when, diff)
	}
}

// lwtTStart runs serveshim.Run in this process, as stopTStartOwned does, under hooks, with the test worker in place
// of the counting child. Before Run starts it creates the journal the row reads and holds it. The control socket, its
// accept loop, the launcher script and the journal are the row's own and are released in cleanup from the moment they
// exist; unless hooks sets ReportExpiring, the report timer's decision is held for the whole row, so that a pause of
// the test never lets the report deadline decide it. The supervisor starts, signals and reaps its workers itself; the
// cleanup ends Run's context and waits for Run to return.
func lwtTStart(t *testing.T, hooks serveshim.Hooks) (*ownedShim, *lwtTJournalFile) {
	t.Helper()
	home, state, token := stopTNewState(t)
	journal := lwtTHoldJournal(t, state)
	ln, controlPath := stopTControlSocket(t)
	children := stopTAcceptChildren(t, ln, stopTCounting)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if strings.ContainsRune(exe, '\'') {
		t.Fatalf("test infrastructure: test executable path %q cannot be quoted for the launcher script", exe)
	}
	launcher := filepath.Join(home, "test-worker-launcher")
	if err := os.WriteFile(launcher, []byte("#!/bin/sh\n"+verFirstTScriptGuard+"exec '"+exe+"' -test.run='^TestLostRequestJournal$'\n"), 0o700); err != nil {
		t.Fatal(err)
	}

	if hooks.ReportExpiring == nil {
		gate := make(chan struct{})
		hooks.ReportExpiring = func() { <-gate }
		// Registered before the join below, so that it runs after it.
		t.Cleanup(func() { close(gate) })
	}

	s := &ownedShim{state: state, token: token, ready: make(chan int, 1), done: make(chan struct{}), stderr: new(ownedBuffer), children: children.counting}
	fixture := gatewaytest.NewEnv(home, nil, map[string]string{lwtTControlKey: controlPath}, map[string]string{"MODEL_GATEWAY_STATE_DIR": state})
	entries := make([]string, 0, len(fixture))
	for _, k := range slices.Sorted(maps.Keys(fixture)) {
		entries = append(entries, k+"="+fixture[k])
	}
	pr, pw := io.Pipe()
	ctx, cancel := context.WithCancel(t.Context())
	s.cancel = cancel
	var watched sync.WaitGroup
	s.watched = &watched
	var watchErr error
	watched.Go(func() {
		lines := bufio.NewScanner(pr)
		for lines.Scan() {
			if v, ok := strings.CutPrefix(lines.Text(), "model-gateway shim supervisor listening on 127.0.0.1:"); ok {
				if n, err := strconv.Atoi(v); err == nil {
					select {
					case s.ready <- n:
					default:
					}
				}
			}
		}
		watchErr = lines.Err()
		_ = pr.Close()
	})
	s.startedAt = time.Now()
	go func() {
		defer close(s.done)
		s.result = serveshim.Run(serveshim.WithHooks(ctx, hooks), serveshim.Options{
			Environment: entries, Home: func() (string, error) { return home, nil }, Executable: launcher,
			Version: fixtureVersion, Stdout: pw, Stderr: s.stderr,
		})
		s.doneAt = time.Now()
		_ = pw.Close()
	}()
	t.Cleanup(func() {
		cancel()
		// Hang protection: a supervisor that does not end on cancellation is reported and left behind rather than
		// holding the test binary.
		if _, ok := stopTAwait(t, (<-chan struct{})(s.done), 2*stopTBound, "the return of Run after its context ended"); !ok {
			return
		}
		watched.Wait()
		if watchErr != nil {
			t.Errorf("read the supervisor's stdout: %v", watchErr)
		}
	})
	return s, journal
}

// lwtTNextChild returns the next test worker the supervisor started, once it has the control token and serves, or
// fails the row.
func lwtTNextChild(t *testing.T, s *ownedShim) *ownedChild {
	t.Helper()
	child := stopTNextChild(t, s)
	if child == nil {
		t.FailNow()
	}
	child.command(t, "token "+s.token, "token set")
	child.command(t, "serve", "serving")
	return child
}

// lwtTServing makes the first test worker serve and report and checks that a request on the answered path came back
// from it, which shows it eligible.
func lwtTServing(t *testing.T, s *ownedShim) *ownedChild {
	t.Helper()
	if !stopTReady(t, s) {
		t.FailNow()
	}
	child := lwtTNextChild(t, s)
	child.command(t, "report", "reported")
	if diff := gocmp.Diff(lwtTResult{Status: http.StatusOK, ChildPID: child.pid}, lwtTProbe(t, s)); diff != "" {
		t.Fatalf("request on the answered path to the reporting worker (-want +got):\n%s", diff)
	}
	return child
}

// lwtTResult is what the client saw of one answer: its status, every X-Should-Retry field value, none when the field
// is absent, and the worker pid the test worker adds.
type lwtTResult struct {
	Status      int
	ShouldRetry []string
	ChildPID    int
}

// lwtTRetryable is the answer to a request no worker took: the retryable 503, without an X-Should-Retry field.
var lwtTRetryable = lwtTResult{Status: http.StatusServiceUnavailable}

// lwtTTaken is the answer to a request a worker took and never answered: the 503 that forbids a resend.
var lwtTTaken = lwtTResult{Status: http.StatusServiceUnavailable, ShouldRetry: []string{"false"}}

// lwtTAnswer is what the client saw of one request to the supervisor's public port, and when its head arrived.
type lwtTAnswer struct {
	result lwtTResult
	at     time.Time
	err    error
}

// lwtTPost sends one POST of body to path on public with the control token and returns what the client saw. Once the
// answer's head has arrived, and before its body is read, it runs arrived when that is not nil. A body that cannot be
// read whole is an error.
func lwtTPost(ctx context.Context, public, token, path, body string, arrived func()) lwtTAnswer {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+public+path, strings.NewReader(body))
	if err != nil {
		return lwtTAnswer{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Model-Gateway-Control-Token", token)
	transport := &http.Transport{DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	resp, err := transport.RoundTrip(req)
	at := time.Now()
	if err != nil {
		return lwtTAnswer{at: at, err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	if arrived != nil {
		arrived()
	}
	pid, _ := strconv.Atoi(resp.Header.Get("X-Child-Pid"))
	result := lwtTResult{Status: resp.StatusCode, ShouldRetry: resp.Header.Values("X-Should-Retry"), ChildPID: pid}
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return lwtTAnswer{result: result, at: at, err: fmt.Errorf("read the answer's body: %w", err)}
	}
	return lwtTAnswer{result: result, at: at}
}

// lwtTSend is lwtTPost from another goroutine: the returned channel receives its one answer. The request ends with
// the test at the latest, and the test's cleanup waits for it.
func lwtTSend(t *testing.T, s *ownedShim, path, body string, arrived func()) <-chan lwtTAnswer {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	answer := make(chan lwtTAnswer, 1)
	done := make(chan struct{})
	t.Cleanup(func() {
		cancel()
		<-done
	})
	go func() {
		defer close(done)
		answer <- lwtTPost(ctx, s.public, s.token, path, body, arrived)
	}()
	return answer
}

// lwtTProbe sends one request on the answered path and returns what the client saw, failing the row when it got no
// answer.
func lwtTProbe(t *testing.T, s *ownedShim) lwtTResult {
	t.Helper()
	a := lwtTPost(t.Context(), s.public, s.token, lwtTAnsweredPath, `{"probe":"`+rand.Text()+`"}`, nil)
	if a.err != nil {
		t.Fatalf("request on %s: %v", lwtTAnsweredPath, a.err)
	}
	return a.result
}

// TestLostRequestJournal checks the journal of a request that a worker took and never answered: the supervisor
// records exactly one worker-request-lost naming that worker, present when the 503 that forbids a resend reaches the
// client.
//
// Every row runs the supervisor in this process with the test worker, which this test also is when the supervisor
// starts it, and reads the journal only through the logs directory and the journal file the row created before Run.
// The first row loses a request to a worker that stays current: the worker reads it whole and ends the connection
// with a clean end of stream and no answer, so the relay keeps it for that worker until its attempts run out. The
// second row starts a public drain while the only worker serves but has not reported, sees the drain wait, lets the
// worker report and requires that same drain to reach it; the row then loses the drain to that worker, which took it
// and died: the worker holds the drain it read whole, ends its connection the same way, then crashes; the relay never
// asks for another worker for the drain, and the record keeps the first worker's pid and the error type of its own
// failure. The supervisor runs in this process, so its pid is the test's.
func TestLostRequestJournal(t *testing.T) {
	if control := os.Getenv(lwtTControlKey); control != "" {
		// This process is a worker the supervisor under test started, not the test itself. Its own bound ends it
		// should nothing else.
		time.AfterFunc(lwtTChildBound, func() { os.Exit(2) })
		if err := lwtTLaneChild(t.Context(), control); err != nil {
			t.Fatal(err)
		}
		return
	}
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		// Catches a supervisor that does not journal the loss its relay reports, one that journals it twice, one that
		// names another process as the child or the supervisor, another outcome, an error type outside the relay's set
		// or a record without the supervisor's startedAt, one that replaces the journal file, and a wait that ends
		// the attempts at once although no stop came.
		"error: a request the current worker took and never answered is journaled once as lost to that worker": {run: lwtTCurrentTakerLost},
		// Catches a public drain whose pauses end its attempts at once although no stop came, one that is offered to
		// another worker once its taker failed, also when that lease is discarded unused, one whose loss is reported with the error of a later stand-in attempt instead of the
		// taker's own failure, one journaled with the pid of whichever worker is current when the loss is reported,
		// one not journaled, and a drain forwarded without the client's control token.
		"error: a public drain whose worker took it and died is journaled as lost to that worker and never reaches the replacement": {run: lwtTDrainTakerDied},
	}
	for name, tc := range tests {
		t.Run(name, tc.run)
	}
}

// lwtTCurrentTakerLost loses a request to the test worker, which stays current.
func lwtTCurrentTakerLost(t *testing.T) {
	s, journal := lwtTStart(t, serveshim.Hooks{})
	child := lwtTServing(t, s)
	var atArrival []byte
	var atArrivalErr error
	sentAt := time.Now()
	lost := lwtTSend(t, s, "/v1/messages", `{"probe":"lost"}`, func() { atArrival, atArrivalErr = journal.snapshot() })
	// The relay keeps the request for the worker that took it until its attempts run out; the bound is hang protection.
	a, ok := stopTAwait(t, lost, lwtTAttemptWindow+stopTBound, "the answer to the request the worker took")
	if !ok {
		t.FailNow()
	}
	if a.err != nil {
		t.Fatalf("the request the worker took got no complete answer: %v; stderr: %s", a.err, s.stderr)
	}
	if diff := gocmp.Diff(lwtTTaken, a.result); diff != "" {
		t.Errorf("answer to the request the worker took and never answered (-want +got):\n%s", diff)
	}
	// The worker stayed current, so the request was lost only once all eighty pauses had passed.
	if took := a.at.Sub(sentAt); took < lwtTAttemptWindow {
		t.Errorf("the request the current worker took was answered %v after it was sent; the relay's pauses for a current taker take at least %v", took, lwtTAttemptWindow)
	}
	if j, ok := lwtTParse(t, "when the 503 reached the client,", atArrival, atArrivalErr); ok {
		lwtTCheckOneLost(t, "when the 503 reached the client,", j, child.pid, "")
	}
	// The worker that took the request stayed current: it answers the next request, and it received the lost one once.
	if diff := gocmp.Diff(lwtTResult{Status: http.StatusOK, ChildPID: child.pid}, lwtTProbe(t, s)); diff != "" {
		t.Errorf("request on the answered path after the lost one (-want +got):\n%s", diff)
	}
	if diff := gocmp.Diff("requests 2 1 0", child.command(t, "requests", "requests ")); diff != "" {
		t.Errorf("requests the worker answered and took, and drains (-want +got):\n%s", diff)
	}
	s.cancel()
	if _, ok := stopTAwait(t, (<-chan struct{})(s.done), 2*stopTBound, "the return of Run after its context ended"); !ok {
		return
	}
	data, err := journal.snapshot()
	if j, ok := lwtTParse(t, "after the supervisor returned,", data, err); ok {
		lwtTCheckOneLost(t, "after the supervisor returned,", j, child.pid, "")
	}
}

// lwtTDrainTakerDied loses a public drain to a test worker that took it and crashed.
func lwtTDrainTakerDied(t *testing.T) {
	var lookups atomic.Int64
	refused := make(chan struct{})
	noteRefused := sync.OnceFunc(func() { close(refused) })
	s, journal := lwtTStart(t, serveshim.Hooks{RelayLookup: func(found bool) {
		lookups.Add(1)
		if !found {
			noteRefused()
		}
	}})
	if !stopTReady(t, s) {
		t.FailNow()
	}
	// The first worker serves but has not reported, so the drain has to wait for it.
	first := lwtTNextChild(t, s)
	first.command(t, "drain-hold", "armed")
	var atArrival []byte
	var atArrivalErr error
	var lookupsAtAnswer int64
	drain := lwtTSend(t, s, "/drain", "{}", func() {
		lookupsAtAnswer = lookups.Load()
		atArrival, atArrivalErr = journal.snapshot()
	})
	// The drain waits: the relay looked for a worker for it and found none. Once the worker reports, that same drain
	// must reach it; a drain whose pauses end its attempts at once is answered instead.
	if _, ok := stopTAwait(t, (<-chan struct{})(refused), stopTBound, "a lookup for the waiting drain that found no worker"); !ok {
		t.FailNow()
	}
	first.command(t, "report", "reported")
	var early *lwtTAnswer
	reached := func() bool {
		select {
		case a := <-drain:
			early = &a
			return true
		default:
		}
		counts := strings.Fields(first.command(t, "requests", "requests "))
		return counts[len(counts)-1] != "0"
	}
	if !stopTPoll(t, stopTBound, "the waiting drain's arrival at the worker that reported", reached) {
		t.FailNow()
	}
	if early != nil {
		t.Fatalf("the public drain was answered (%+v, %v) before it reached the worker that became eligible while it waited", early.result, early.err)
	}
	// The worker took the drain: it read the whole authenticated request and holds it unanswered. Every lookup the
	// drain needed to be handed over has run by now; no other request is sent until the drain is answered.
	if diff := gocmp.Diff("drain valid", first.command(t, "await-drain", "drain ")); diff != "" {
		t.Fatalf("the drain request the worker received (-want +got):\n%s", diff)
	}
	handedOver := lookups.Load()
	// The worker ends the drain's connection with a clean end of stream and no answer, which is the taker's own first
	// failure, and only then dies.
	first.command(t, "drain-drop", "dropped")
	first.tell(t, "crash")
	first.exited(t)
	// The replacement reports at once, within its own report deadline; it serves no request until the drain is
	// answered, and it need not be eligible before that answer.
	replacement := lwtTNextChild(t, s)
	replacement.command(t, "report", "reported")
	a, ok := stopTAwait(t, drain, lwtTAttemptWindow+stopTBound, "the answer to the public drain")
	if !ok {
		t.FailNow()
	}
	if a.err != nil {
		t.Fatalf("the public drain got no complete answer: %v; stderr: %s", a.err, s.stderr)
	}
	if diff := gocmp.Diff(lwtTTaken, a.result); diff != "" {
		t.Errorf("answer to the public drain whose worker took it and died (-want +got):\n%s", diff)
	}
	if n := lookupsAtAnswer - handedOver; n != 0 {
		t.Errorf("the relay looked for a worker %d times for the drain after a worker had taken it; want none", n)
	}
	if j, ok := lwtTParse(t, "when the drain's 503 reached the client,", atArrival, atArrivalErr); ok {
		lwtTCheckOneLost(t, "when the drain's 503 reached the client,", j, first.pid, "eof")
	}
	// The replacement serves, and has received no drain: answered, taken, drains.
	if diff := gocmp.Diff(lwtTResult{Status: http.StatusOK, ChildPID: replacement.pid}, lwtTProbe(t, s)); diff != "" {
		t.Errorf("request on the answered path to the replacement (-want +got):\n%s", diff)
	}
	if diff := gocmp.Diff("1 0 0", replacement.counts(t)); diff != "" {
		t.Errorf("requests the replacement received (-want +got):\n%s", diff)
	}
	s.cancel()
	if _, ok := stopTAwait(t, (<-chan struct{})(s.done), 2*stopTBound, "the return of Run after its context ended"); !ok {
		return
	}
	data, err := journal.snapshot()
	if j, ok := lwtTParse(t, "after the supervisor returned,", data, err); ok {
		lwtTCheckOneLost(t, "after the supervisor returned,", j, first.pid, "eof")
	}
}
