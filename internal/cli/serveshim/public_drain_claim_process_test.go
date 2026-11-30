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
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/workerlink"
)

// pdcTControlKey names the Unix socket over which a row drives its test worker. It is set only in the environment of
// a supervisor that pdcTStart runs.
const pdcTControlKey = "SERVESHIM_DRAIN_CLAIM_FIXTURE_CONTROL"

// pdcTWorkerArg is the argument the row's launcher script, and only it, puts before the supervisor's own arguments when
// it runs this test binary as a test worker.
const pdcTWorkerArg = "drain-claim-fixture-worker"

// pdcTHomePrefix and pdcTStateName are the fixed prefix of a row's home directory, which is the fixture's sandbox, and
// the name of its state directory inside it; the test worker's guard requires both.
const (
	pdcTHomePrefix = "pdc-home-"
	pdcTStateName  = "state"
)

// pdcTAnsweredPath is the one ordinary request path the test worker answers.
const pdcTAnsweredPath = "/drain-claim-fixture/answered"

// pdcTChildBound is the longest a test worker lives, should neither its supervisor nor its test end it.
const pdcTChildBound = 60 * time.Second

// pdcTBound is the hang protection of every wait in TestPublicDrainClaim. It decides nothing: a row fails on the event
// it did not see. It is longer than the relay's whole attempt window, about four seconds, so that a supervisor whose
// pause between attempts does not end on its stop still answers within it; deciding that pause is not these rows'
// business.
const pdcTBound = 30 * time.Second

// pdcTJournalName and pdcTJournalLimit are the lifecycle journal's name in the state directory's logs directory and the
// most bytes a row reads of it.
const (
	pdcTJournalName  = "lifecycle.jsonl"
	pdcTJournalLimit = 64 << 10
)

// pdcTSocketLimit is the longest Unix socket path the row uses on a system without abstract sockets; the shortest
// limit among the supported systems is 104 bytes, terminator included.
const pdcTSocketLimit = 103

// pdcTDrainAnswer is the test worker's answer to a public drain it does not hold.
const pdcTDrainAnswer = `{"ok":true,"draining":true}`

// pdcTErrorTypes is the relay's fixed set of failure types a worker-request-lost record may carry.
var pdcTErrorTypes = []string{
	"interim-limit", "protocol-switch", "invalid-status", "head-too-large", "unexpected-eof", "eof",
	"connection-reset", "broken-pipe", "timeout", "connection-closed", "worker-leg-failure",
}

// pdcTHeld is a drain request the test worker read whole and holds unanswered, with its verdict.
type pdcTHeld struct {
	conn    net.Conn
	verdict string
}

// pdcTChild is the state of one test worker.
type pdcTChild struct {
	port       int
	generation string
	// token is the control token the test gave over the control connection; the worker reads no file.
	token            atomic.Pointer[string]
	answered, drains atomic.Int32
	holdDrain        atomic.Bool
	heldDrain        chan pdcTHeld
	// heldMu guards the worker's own record of the first held drain: its connection once "await-drain" took it, and
	// whether the worker wrote an answer on it or closed or released it. The worker keeps the connection unanswered
	// until the process ends, so neither flag is set by any command today; they are what "holding" answers from.
	heldMu                   sync.Mutex
	holding                  net.Conn
	heldAnswered, heldClosed bool
}

// counts are the worker's counts as it tells them: requests answered on pdcTAnsweredPath and drain requests received.
func (c *pdcTChild) counts() string {
	return fmt.Sprintf("%d %d", c.answered.Load(), c.drains.Load())
}

// pdcTWorker is the worker the supervisor under test starts through pdcTStart's launcher script, which runs this test
// binary again; TestPublicDrainClaimWorker runs it after arming its exit timer. It adopts the listener and the drain
// channel its supervisor announced, greets the test as the frozen counting child does ("hello", then "inherited" or
// "refused"), and then does only what the test tells it over its control connection: take the control token, serve,
// report, hold the next drain, wait for the held drain, announce its drain on the drain channel and wait for the
// answer, tell its counts, or crash. It writes no file and opens no path: the token comes over the control connection.
//
// Once serving it reads every request whole. It answers a request on pdcTAnsweredPath with 200 and its pid. A drain
// request is counted and judged; the next one after "drain-hold" is held unanswered until the process ends, any other
// is answered 202. It says goodbye with its counts and exits when its supervisor goes away, and exits when the test
// closes its control connection.
//
// Its dispatch has validated the invocation and the four inherited descriptors (pdcTWorkerInvocation) before this runs.
func pdcTWorker(ctx context.Context, control, generation string) error {
	report, live := os.NewFile(workerlink.ReportFD, "port report"), os.NewFile(workerlink.LivenessFD, "parent liveness")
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
	c := &pdcTChild{generation: generation, heldDrain: make(chan pdcTHeld, 1)}
	// The farewell waits until the outcome of the adoption was published, and a command that began is answered before
	// it: the farewell holds answering from before it reads the counts until the exit.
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
	answers := bufio.NewReader(drain)
	commands := bufio.NewScanner(conn)
	for commands.Scan() {
		command, arg, _ := strings.Cut(commands.Text(), " ")
		// A wait for something the supervisor has to do comes before the command is carried out, without answering
		// held: a supervisor that goes away during it is answered by the farewell.
		var held pdcTHeld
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
			c.keepHeld(held.conn)
			send("drain %s", held.verdict)
		case "holding":
			send("%s", c.heldState())
		case "notice":
			// The worker announces its drain for its own generation and waits for the supervisor's answer.
			send("%s", c.notice(drain, answers))
		case "requests":
			send("requests %s", c.counts())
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

// keepHeld records conn as the held drain's connection; only the first one is kept.
func (c *pdcTChild) keepHeld(conn net.Conn) {
	c.heldMu.Lock()
	defer c.heldMu.Unlock()
	if c.holding == nil {
		c.holding = conn
	}
}

// heldState answers from the worker's own record alone, without reading or writing the held connection: "holding"
// while a held drain's connection is recorded and the worker neither wrote an answer on it nor closed or released it,
// "released" otherwise.
func (c *pdcTChild) heldState() string {
	c.heldMu.Lock()
	defer c.heldMu.Unlock()
	if c.holding != nil && !c.heldAnswered && !c.heldClosed {
		return "holding"
	}
	return "released"
}

// pdcTWorkerInvocation reports the control socket and generation of a valid test worker invocation, and whether it is
// one. It is valid only when the arguments are exactly the launcher's argument followed by the supervisor's
// "serve-worker"; the fixture's control socket and the worker's generation are set; the sandbox and the state
// directory are absolute, clean and free of ".." elements, the sandbox's last element carries pdcTHomePrefix and the
// state directory is exactly the sandbox's pdcTStateName; the descriptor settings name the production slots; and
// those slots hold what the supervisor hands over: a writable pipe for the report, a readable pipe for the liveness,
// and two sockets open for reading and writing for the listener and the drain channel. It has no side effect: the
// descriptors are only inspected (fstat and their open flags), never wrapped, read, written or closed.
func pdcTWorkerInvocation(args []string) (control, generation string, ok bool) {
	if !slices.Equal(args, []string{pdcTWorkerArg, "serve-worker"}) {
		return "", "", false
	}
	sandbox, state := os.Getenv("MODEL_GATEWAY_TEST_SANDBOX"), os.Getenv("MODEL_GATEWAY_STATE_DIR")
	control, generation = os.Getenv(pdcTControlKey), os.Getenv("MODEL_GATEWAY_WORKER_GENERATION")
	clean := func(path string) bool {
		return filepath.IsAbs(path) && filepath.Clean(path) == path && !slices.Contains(strings.Split(path, string(filepath.Separator)), "..")
	}
	switch {
	case control == "" || generation == "":
		return "", "", false
	case !clean(sandbox) || !clean(state) || !strings.HasPrefix(filepath.Base(sandbox), pdcTHomePrefix):
		return "", "", false
	case state != filepath.Join(sandbox, pdcTStateName):
		return "", "", false
	case os.Getenv("MODEL_GATEWAY_CONTROL_FDS") != strconv.Itoa(workerlink.ReportFD)+","+strconv.Itoa(workerlink.LivenessFD),
		os.Getenv(workerlink.ListenerFDEnv) != strconv.Itoa(workerlink.ListenerFD),
		os.Getenv(workerlink.DrainFDEnv) != strconv.Itoa(workerlink.DrainFD):
		return "", "", false
	}
	slots := []struct {
		fd     int
		kind   uint32
		access int
	}{
		{workerlink.ReportFD, unix.S_IFIFO, unix.O_WRONLY},
		{workerlink.LivenessFD, unix.S_IFIFO, unix.O_RDONLY},
		{workerlink.ListenerFD, unix.S_IFSOCK, unix.O_RDWR},
		{workerlink.DrainFD, unix.S_IFSOCK, unix.O_RDWR},
	}
	for _, slot := range slots {
		var st unix.Stat_t
		if err := unix.Fstat(slot.fd, &st); err != nil {
			return "", "", false
		}
		flags, err := unix.FcntlInt(uintptr(slot.fd), unix.F_GETFL, 0)
		if err != nil || uint32(st.Mode)&unix.S_IFMT != slot.kind || flags&unix.O_ACCMODE != slot.access {
			return "", "", false
		}
	}
	return control, generation, true
}

// notice runs the worker's drain exchange on its drain channel: the announcement of its own generation's drain, then
// the supervisor's answer, within five seconds.
func (c *pdcTChild) notice(drain net.Conn, answers *bufio.Reader) string {
	gen := workerlink.Generation(c.generation)
	if err := workerlink.EncodeDrain(drain, workerlink.DrainMessage{Type: workerlink.Draining, Generation: gen}); err != nil {
		return "unanswered " + err.Error()
	}
	_ = drain.SetReadDeadline(time.Now().Add(5 * time.Second))
	msg, err := workerlink.DecodeDrain(answers)
	switch {
	case err != nil:
		return "unanswered " + err.Error()
	case msg != workerlink.DrainMessage{Type: workerlink.Retired, Generation: gen}:
		return fmt.Sprintf("unanswered wrong answer %+v", msg)
	}
	return "answered"
}

// take reads one request whole from conn and deals with it as pdcTWorker describes. A request counts as read whole
// only when its body was read to its declared length without error and nothing follows it.
func (c *pdcTChild) take(conn net.Conn) {
	_ = conn.SetDeadline(time.Now().Add(pdcTChildBound))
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
			c.heldDrain <- pdcTHeld{conn: conn, verdict: verdict}
			return
		}
		_, _ = fmt.Fprintf(conn, "HTTP/1.1 202 Accepted\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", len(pdcTDrainAnswer), pdcTDrainAnswer)
		_ = conn.Close()
	case whole && req.URL.Path == pdcTAnsweredPath:
		c.answered.Add(1)
		_, _ = fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nX-Child-Pid: %d\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", os.Getpid())
		_ = conn.Close()
	default:
		_ = conn.Close()
	}
}

// drainVerdict judges a drain request: an authenticated control request for this worker, read whole.
func (c *pdcTChild) drainVerdict(r *http.Request, bodyErr error, extra int) string {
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

// pdcTControlSocket returns a listening Unix socket for test workers to greet the row on, and the name they dial. On
// Linux it is an abstract socket, which has no path. Elsewhere it lives in a private directory under /tmp, a short base
// that does not depend on the environment's temporary directory; a path that would still exceed the socket path limit
// fails the row as test infrastructure. The listener and the directory are released in cleanup from the moment they
// exist.
func pdcTControlSocket(t *testing.T) (net.Listener, string) {
	t.Helper()
	var name string
	if runtime.GOOS == "linux" {
		name = "@pdc-" + rand.Text()
	} else {
		dir, err := os.MkdirTemp("/tmp", "pdc-")
		if err != nil {
			t.Fatalf("test infrastructure: create the control socket's private directory under /tmp: %v", err)
		}
		t.Cleanup(func() {
			if err := os.RemoveAll(dir); err != nil {
				t.Error(err)
			}
		})
		name = filepath.Join(dir, "c.sock")
		if len(name) > pdcTSocketLimit {
			t.Fatalf("test infrastructure: the control socket path %q exceeds %d bytes; no socket is available for the row", name, pdcTSocketLimit)
		}
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "unix", name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln, name
}

// pdcTJournalFile is the supervisor's lifecycle journal as a row created it before Run: the logs directory and the
// journal file stay open in the row from then on, and every reading goes through them.
type pdcTJournalFile struct {
	root *os.Root
	file *os.File
	info os.FileInfo
}

// pdcTHoldJournal creates the logs directory of state and, exclusively inside it, an empty journal, before the
// supervisor starts; both stay open until the row's cleanup.
func pdcTHoldJournal(t *testing.T, state string) *pdcTJournalFile {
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
	file, err := root.OpenFile(pdcTJournalName, os.O_RDONLY|os.O_CREATE|os.O_EXCL, 0o600)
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
	return &pdcTJournalFile{root: root, file: file, info: info}
}

// snapshot reads the held journal whole, within pdcTJournalLimit bytes. It fails when the held file is no longer the
// regular file the row created, when the journal's name in the held directory no longer names that file, when the
// journal exceeds the limit, when it ends inside a record, or when any of these cannot be checked.
func (j *pdcTJournalFile) snapshot() ([]byte, error) {
	held, err := j.file.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat the held journal: %w", err)
	}
	if !held.Mode().IsRegular() || !os.SameFile(held, j.info) {
		return nil, errors.New("the held journal is not the regular file the row created")
	}
	named, err := j.root.Lstat(pdcTJournalName)
	if err != nil {
		return nil, fmt.Errorf("look up the journal's name in the held logs directory: %w", err)
	}
	if !named.Mode().IsRegular() || !os.SameFile(named, j.info) {
		return nil, errors.New("the journal's name no longer names the file the row created")
	}
	if held.Size() > pdcTJournalLimit {
		return nil, fmt.Errorf("the journal holds %d bytes, more than %d", held.Size(), pdcTJournalLimit)
	}
	buf := make([]byte, pdcTJournalLimit+1)
	n, err := j.file.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("read the held journal: %w", err)
	}
	if n > pdcTJournalLimit {
		return nil, fmt.Errorf("the journal holds more than %d bytes", pdcTJournalLimit)
	}
	if n > 0 && buf[n-1] != '\n' {
		return nil, errors.New("the journal ends inside a record")
	}
	return buf[:n], nil
}

// pdcTLost is the part of a worker-request-lost record the rows compare.
type pdcTLost struct {
	ChildPID  int
	Outcome   string
	ErrorType string
}

// pdcTLostRecords reads the held journal once Run has returned and returns its worker-request-lost records, in order.
// It fails the row when the journal cannot be read, when a record does not decode, or when the journal does not hold
// exactly one supervisor-started record: a reading that is not the supervisor's journal is never taken for one without
// any loss.
func pdcTLostRecords(t *testing.T, j *pdcTJournalFile) []pdcTLost {
	t.Helper()
	data, err := j.snapshot()
	if err != nil {
		t.Fatalf("the journal could not be read, which is no evidence about any record: %v", err)
	}
	var out []pdcTLost
	started := 0
	for line := range bytes.SplitSeq(data, []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var rec struct {
			Event string `json:"event"`
			Child struct {
				PID int `json:"pid"`
			} `json:"child"`
			Outcome   string `json:"outcome"`
			ErrorType string `json:"errorType"`
		}
		if err := json.Unmarshal(line, &rec); err != nil {
			t.Fatalf("a journal record %q does not decode: %v", line, err)
		}
		switch rec.Event {
		case "supervisor-started":
			started++
		case "worker-request-lost":
			out = append(out, pdcTLost{ChildPID: rec.Child.PID, Outcome: rec.Outcome, ErrorType: rec.ErrorType})
		}
	}
	if started != 1 {
		t.Fatalf("test infrastructure: the journal holds %d supervisor-started records; want exactly one, without which it is no evidence", started)
	}
	return out
}

// pdcTNewState makes the home of a supervisor under test, which is also the fixture's sandbox, as a private directory
// whose name carries pdcTHomePrefix under the test's temporary directory, its state directory pdcTStateName inside it,
// and the control token the supervisor uses.
func pdcTNewState(t *testing.T) (home, state, token string) {
	t.Helper()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if home, err = os.MkdirTemp(base, pdcTHomePrefix); err != nil {
		t.Fatal(err)
	}
	state = filepath.Join(home, pdcTStateName)
	if err := os.Mkdir(state, 0o700); err != nil {
		t.Fatal(err)
	}
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatal(err)
	}
	token = hex.EncodeToString(raw[:])
	if err := os.WriteFile(filepath.Join(state, "control-token"), []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return home, state, token
}

// pdcTStart runs serveshim.Run in this process under hooks, with the test worker as its worker, as stopTStartOwned does
// with the counting child. Before Run starts it creates the journal the row reads and holds it. The control socket,
// its accept loop, the launcher script and the journal are the row's own and are released in cleanup from the moment
// they exist; unless hooks sets ReportExpiring, the report timer's decision is held for the whole row, so that a pause
// of the test never lets the report deadline decide it. The supervisor starts, signals and reaps its workers itself;
// the cleanup ends Run's context and waits for Run to return.
func pdcTStart(t *testing.T, hooks serveshim.Hooks) (*ownedShim, *pdcTJournalFile) {
	t.Helper()
	home, state, token := pdcTNewState(t)
	journal := pdcTHoldJournal(t, state)
	ln, controlPath := pdcTControlSocket(t)
	children := stopTAcceptChildren(t, ln, stopTCounting)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if strings.ContainsRune(exe, '\'') {
		t.Fatalf("test infrastructure: test executable path %q cannot be quoted for the launcher script", exe)
	}
	launcher := filepath.Join(home, "drain-claim-worker-launcher")
	if err := os.WriteFile(launcher, []byte("#!/bin/sh\n"+verFirstTScriptGuard+"exec '"+exe+"' -test.run='^TestPublicDrainClaimWorker$' "+pdcTWorkerArg+" \"$@\"\n"), 0o700); err != nil {
		t.Fatal(err)
	}

	if hooks.ReportExpiring == nil {
		gate := make(chan struct{})
		hooks.ReportExpiring = func() { <-gate }
		// Registered before the join below, so that it runs after it.
		t.Cleanup(func() { close(gate) })
	}

	s := &ownedShim{state: state, token: token, ready: make(chan int, 1), done: make(chan struct{}), stderr: new(ownedBuffer), children: children.counting}
	fixture := gatewaytest.NewEnv(home, nil, map[string]string{pdcTControlKey: controlPath}, map[string]string{"MODEL_GATEWAY_STATE_DIR": state})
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
		// holding the test binary. Its workers' reap is then unconfirmed: each worker still ends by its own exit timer,
		// and one the supervisor never waited for stays unreaped until this test binary exits.
		if _, ok := stopTAwait(t, (<-chan struct{})(s.done), 2*stopTBound, "the return of Run after its context ended"); !ok {
			t.Errorf("test infrastructure: Run did not return; the reap of every worker it started is unconfirmed")
			return
		}
		watched.Wait()
		if watchErr != nil {
			t.Errorf("read the supervisor's stdout: %v", watchErr)
		}
	})
	return s, journal
}

// pdcTAsk sends one command to a test worker and returns its reply, without failing the test, so that it can run on
// any goroutine. The control connection's deadline, set when the worker greeted the test, bounds the wait.
func pdcTAsk(c *ownedChild, command string) (string, error) {
	if _, err := io.WriteString(c.conn, command+"\n"); err != nil {
		return "", fmt.Errorf("command %q: %w", command, err)
	}
	if !c.lines.Scan() {
		if err := c.lines.Err(); err != nil {
			return "", fmt.Errorf("command %q: the worker's control connection failed: %w", command, err)
		}
		return "", fmt.Errorf("command %q: the worker closed its control connection", command)
	}
	return c.lines.Text(), nil
}

// pdcTCommand sends one command to a test worker and returns its reply, which must start with want.
func pdcTCommand(t *testing.T, c *ownedChild, command, want string) string {
	t.Helper()
	reply, err := pdcTAsk(c, command)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(reply, want) {
		t.Fatalf("command %q: reply %q, want prefix %q", command, reply, want)
	}
	return reply
}

// pdcTExited returns once the worker's control connection reached a clean end of stream, which happens when the
// process has exited; a line, a timeout or a read error fails the row instead.
func pdcTExited(t *testing.T, c *ownedChild) {
	t.Helper()
	for c.lines.Scan() {
		t.Errorf("unexpected line from an exiting worker: %q", c.lines.Text())
	}
	if err := c.lines.Err(); err != nil {
		t.Fatalf("the exiting worker's control connection did not end cleanly: %v", err)
	}
}

// pdcTNextWorker returns the next test worker the supervisor started, once it has the control token and serves, or
// fails the row; the wait is bounded.
func pdcTNextWorker(t *testing.T, s *ownedShim) *ownedChild {
	t.Helper()
	child := stopTNextChild(t, s)
	if child == nil {
		t.FailNow()
	}
	pdcTCommand(t, child, "token "+s.token, "token set")
	pdcTCommand(t, child, "serve", "serving")
	return child
}

// pdcTResult is what the client saw of one answer: its status, every X-Should-Retry field value (none when the field
// is absent), and the worker pid the test worker adds.
type pdcTResult struct {
	Status      int
	ShouldRetry []string
	ChildPID    int
}

// pdcTRetryable is the answer to a request no worker took: the retryable 503, without an X-Should-Retry field.
var pdcTRetryable = pdcTResult{Status: http.StatusServiceUnavailable}

// pdcTTaken is the answer to a request a worker took and never answered: the 503 that forbids a resend.
var pdcTTaken = pdcTResult{Status: http.StatusServiceUnavailable, ShouldRetry: []string{"false"}}

// pdcTDrained is a worker's own answer to a drain, relayed.
var pdcTDrained = pdcTResult{Status: http.StatusAccepted}

// pdcTAnswer is what the client saw of one request, or why it saw none.
type pdcTAnswer struct {
	result pdcTResult
	err    error
}

// pdcTPost sends one POST of body to path on the supervisor's public port with the control token and returns what the
// client saw. A body that cannot be read whole is an error.
func pdcTPost(ctx context.Context, s *ownedShim, path, body string) pdcTAnswer {
	ctx, cancel := context.WithTimeout(ctx, pdcTBound)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+s.public+path, strings.NewReader(body))
	if err != nil {
		return pdcTAnswer{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Model-Gateway-Control-Token", s.token)
	transport := &http.Transport{DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return pdcTAnswer{err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	pid, _ := strconv.Atoi(resp.Header.Get("X-Child-Pid"))
	result := pdcTResult{Status: resp.StatusCode, ShouldRetry: resp.Header.Values("X-Should-Retry"), ChildPID: pid}
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return pdcTAnswer{result: result, err: fmt.Errorf("read the answer's body: %w", err)}
	}
	return pdcTAnswer{result: result}
}

// pdcTSendDrain sends the authenticated public drain from another goroutine and returns the channel its one answer
// arrives on. The request ends with the test at the latest, and the test's cleanup waits for it.
func pdcTSendDrain(t *testing.T, s *ownedShim) <-chan pdcTAnswer {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	out := make(chan pdcTAnswer, 1)
	done := make(chan struct{})
	t.Cleanup(func() {
		cancel()
		<-done
	})
	go func() {
		defer close(done)
		out <- pdcTPost(ctx, s, "/drain", "{}")
	}()
	return out
}

// pdcTServing makes the first test worker serve and report and checks that a request on the answered path came back
// from it, which shows it eligible. Every wait is bounded.
func pdcTServing(t *testing.T, s *ownedShim) *ownedChild {
	t.Helper()
	if !stopTReady(t, s) {
		t.FailNow()
	}
	child := pdcTNextWorker(t, s)
	pdcTCommand(t, child, "report", "reported")
	pdcTCheckProbe(t, s, child)
	return child
}

// pdcTCheckProbe requires a request on the answered path to come back from child.
func pdcTCheckProbe(t *testing.T, s *ownedShim, child *ownedChild) {
	t.Helper()
	a := pdcTPost(t.Context(), s, pdcTAnsweredPath, `{"probe":"`+rand.Text()+`"}`)
	if a.err != nil {
		t.Fatalf("request on %s: %v", pdcTAnsweredPath, a.err)
	}
	if diff := gocmp.Diff(pdcTResult{Status: http.StatusOK, ChildPID: child.pid}, a.result); diff != "" {
		t.Fatalf("test infrastructure: request on the answered path to the reporting worker %d (-want +got):\n%s", child.pid, diff)
	}
}

// pdcTDecisions records every call of the DrainClaim hook, in order, and holds the first call until it is released.
// The hold is let go in cleanup at the latest, so the supervisor is never left waiting in it.
type pdcTDecisions struct {
	mu   sync.Mutex
	pids []int
	// first receives the pid of the first call, which is then held.
	first   chan int
	release chan struct{}
	free    func()
}

func pdcTNewDecisions() *pdcTDecisions {
	d := &pdcTDecisions{first: make(chan int, 1), release: make(chan struct{})}
	d.free = sync.OnceFunc(func() { close(d.release) })
	return d
}

// hook is the DrainClaim hook.
func (d *pdcTDecisions) hook(pid int) {
	d.mu.Lock()
	d.pids = append(d.pids, pid)
	n := len(d.pids)
	d.mu.Unlock()
	if n != 1 {
		return
	}
	d.first <- pid
	<-d.release
}

// calls returns the pid of every call so far, in order.
func (d *pdcTDecisions) calls() []int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.pids)
}

// pdcTGate holds every call of a pid hook until it is released, and reports the first call.
type pdcTGate struct {
	reached chan int
	release chan struct{}
	free    func()
}

func pdcTNewGate() *pdcTGate {
	g := &pdcTGate{reached: make(chan int, 1), release: make(chan struct{})}
	g.free = sync.OnceFunc(func() { close(g.release) })
	return g
}

func (g *pdcTGate) hook(pid int) {
	select {
	case g.reached <- pid:
	default:
	}
	<-g.release
}

// pdcTAwaitDecision waits for the first call of the DrainClaim hook and returns its pid. A drain answered before it, or
// a supervisor that returned before it, fails the row: the decision the row holds never ran, so the row decides nothing.
func pdcTAwaitDecision(t *testing.T, s *ownedShim, d *pdcTDecisions, answers <-chan pdcTAnswer) int {
	t.Helper()
	timer := time.NewTimer(pdcTBound)
	defer timer.Stop()
	select {
	case pid := <-d.first:
		return pid
	case a := <-answers:
		t.Fatalf("test infrastructure: the public drain was answered (%+v, %v) and the supervisor never ran its drain decision's hook", a.result, a.err)
	case <-s.done:
		t.Fatalf("test infrastructure: the supervisor returned (%v) before it ran its drain decision's hook; stderr: %s", s.result, s.stderr)
	case <-timer.C:
		select {
		case pid := <-d.first:
			return pid
		default:
		}
		t.Fatalf("test infrastructure: the supervisor ran no drain decision within %v of the public drain", pdcTBound)
	}
	return 0
}

// pdcTAwaitAnswer waits for a drain's answer and returns it; a request that failed fails the row.
func pdcTAwaitAnswer(t *testing.T, answers <-chan pdcTAnswer, what string) pdcTResult {
	t.Helper()
	a, ok := stopTAwait(t, answers, pdcTBound, "the answer to "+what)
	if !ok {
		t.FailNow()
	}
	if a.err != nil {
		t.Fatalf("%s got no answer: %v", what, a.err)
	}
	return a.result
}

// pdcTAwaitSignal waits until ch is closed; the bound is hang protection only.
func pdcTAwaitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	timer := time.NewTimer(pdcTBound)
	defer timer.Stop()
	select {
	case <-ch:
		return
	case <-timer.C:
	}
	if !stopTClosed(ch) {
		t.Fatalf("test infrastructure: %s did not happen within %v", what, pdcTBound)
	}
}

// TestPublicDrainClaim checks that a public drain's claim on the current worker is one decision of the supervisor,
// ordered against a stop and against the worker's exit. The DrainClaim hook holds that decision before it is made, and
// each row lets one competing event happen first, or none, before it lets the decision go:
//   - a stop that came first leaves the drain untaken: the lease is refused, the drain is answered with the retryable
//     503, nothing is journaled as lost, and the worker never receives the drain;
//   - an exit of the worker that came first refuses the lease too, and the relay then delivers the drain to the
//     replacement that already serves, as the source relays a drain to whichever worker is current;
//   - a claim that came first keeps the drain with its generation through the stop that follows: a second drain claims
//     the same live worker while the first decision is held, the first lease is then accepted as well, no further
//     lease is asked for, and the failure that the stop's disconnect causes is that generation's loss.
//
// Every worker is this test binary started by the supervisor that Run runs in this process, with an exit timer of its
// own; the supervisor alone starts, signals and reaps it. The stop is the end of Run's context. The rows never signal or
// probe a process, and read the journal only through the logs directory and the journal file they created before Run.
func TestPublicDrainClaim(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		// It catches a decision that does not look at the stop: with the worker still current and alive, such a
		// decision claims the lease and the drain reaches the worker, which answers it with 202.
		"error: a stop that wins over the decision leaves the drain untaken and retryable": {func(t *testing.T) {
			decisions := pdcTNewDecisions()
			stopping := make(chan struct{})
			// The stop's disconnect of the worker is held until the drain is answered and the worker's counts are read:
			// the worker stays alive to receive a drain the decision wrongly let through, and the public listener stays
			// up to answer.
			disconnect := pdcTNewGate()
			s, journal := pdcTStart(t, serveshim.Hooks{
				DrainClaim:      decisions.hook,
				StopInhibited:   sync.OnceFunc(func() { close(stopping) }),
				LivenessClosing: disconnect.hook,
			})
			t.Cleanup(func() {
				decisions.free()
				disconnect.free()
			})
			child := pdcTServing(t, s)
			answers := pdcTSendDrain(t, s)
			if pid := pdcTAwaitDecision(t, s, decisions, answers); pid != child.pid {
				t.Fatalf("test infrastructure: the drain decision was run for pid %d; want the current worker %d", pid, child.pid)
			}
			// The stop wins: StopInhibited runs only once the stop's decision is in force.
			s.cancel()
			pdcTAwaitSignal(t, stopping, "the stop's decision")
			decisions.free()
			if diff := gocmp.Diff(pdcTRetryable, pdcTAwaitAnswer(t, answers, "the public drain whose decision lost to the stop")); diff != "" {
				t.Errorf("the answer to a public drain whose decision lost to the stop (-want +got):\n%s", diff)
			}
			if _, ok := stopTAwait(t, disconnect.reached, pdcTBound, "the stop's disconnect of the worker"); !ok {
				t.FailNow()
			}
			// The worker is still alive while its disconnect is held: the counts are the request answered on the probe
			// path and the drains it received.
			if diff := gocmp.Diff("requests 1 0", pdcTCommand(t, child, "requests", "requests ")); diff != "" {
				t.Errorf("the worker's counts after the stop that won over the drain (-want +got):\n%s", diff)
			}
			disconnect.free()
			pdcTAwaitSignal(t, s.done, "the return of Run after the stop")
			if diff := gocmp.Diff([]pdcTLost(nil), pdcTLostRecords(t, journal)); diff != "" {
				t.Errorf("worker-request-lost records of a drain no generation took (-want +got):\n%s", diff)
			}
		}},
		// It catches a decision that claims a lease whose generation is no longer the current one: the drain is then
		// written to the exited worker's connection and answered as that generation's loss. It also catches a refusal
		// that ends the request's delivery, so that the drain never reaches the replacement.
		"success: an exit of the worker that wins over the decision lets the drain reach the replacement": {func(t *testing.T) {
			decisions := pdcTNewDecisions()
			s, journal := pdcTStart(t, serveshim.Hooks{DrainClaim: decisions.hook})
			t.Cleanup(decisions.free)
			first := pdcTServing(t, s)
			answers := pdcTSendDrain(t, s)
			if pid := pdcTAwaitDecision(t, s, decisions, answers); pid != first.pid {
				t.Fatalf("test infrastructure: the drain decision was run for pid %d; want the current worker %d", pid, first.pid)
			}
			// The exit wins: the supervisor starts a replacement only once it acted on the first worker's exit, and the
			// replacement answers a request only once its generation is the current, eligible one.
			if _, err := io.WriteString(first.conn, "crash\n"); err != nil {
				t.Fatalf("command %q: %v", "crash", err)
			}
			pdcTExited(t, first)
			replacement := pdcTNextWorker(t, s)
			pdcTCommand(t, replacement, "report", "reported")
			pdcTCheckProbe(t, s, replacement)
			decisions.free()
			if diff := gocmp.Diff(pdcTDrained, pdcTAwaitAnswer(t, answers, "the public drain whose decision lost to the worker's exit")); diff != "" {
				t.Errorf("the answer to a public drain whose decision lost to the worker's exit (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff([]int{first.pid, replacement.pid}, decisions.calls()); diff != "" {
				t.Errorf("the workers the drain decision was run for (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff("requests 1 1", pdcTCommand(t, replacement, "requests", "requests ")); diff != "" {
				t.Errorf("the replacement's requests on the probe path and drains (-want +got):\n%s", diff)
			}
			s.cancel()
			pdcTAwaitSignal(t, s.done, "the return of Run after the stop")
			if diff := gocmp.Diff([]pdcTLost(nil), pdcTLostRecords(t, journal)); diff != "" {
				t.Errorf("worker-request-lost records of a drain the replacement answered (-want +got):\n%s", diff)
			}
		}},
		// It catches a supervisor that retires the worker before its decision, which leaves the second drain without
		// a worker; one that refuses a lease of a generation a public drain already claimed, which leaves the first
		// drain undelivered; one that journals no loss once it is stopping; and one whose loss record does not name the
		// worker that took the drain. The counts of lookups and decisions after the first lease was accepted guard that
		// the drain stayed with its generation.
		"error: a claim that wins over the stop keeps the drain with its generation, whose failure is its loss": {func(t *testing.T) {
			decisions := pdcTNewDecisions()
			stopping := make(chan struct{})
			var lookups atomic.Int64
			// The stop's disconnect of the worker is held until the worker has confirmed, after the stop's decision,
			// that it still holds the first drain's leg: only then can the stop be what ends it.
			disconnect := pdcTNewGate()
			s, journal := pdcTStart(t, serveshim.Hooks{
				DrainClaim:      decisions.hook,
				StopInhibited:   sync.OnceFunc(func() { close(stopping) }),
				RelayLookup:     func(bool) { lookups.Add(1) },
				LivenessClosing: disconnect.hook,
			})
			t.Cleanup(func() {
				decisions.free()
				disconnect.free()
			})
			child := pdcTServing(t, s)
			first := pdcTSendDrain(t, s)
			if pid := pdcTAwaitDecision(t, s, decisions, first); pid != child.pid {
				t.Fatalf("test infrastructure: the drain decision was run for pid %d; want the current worker %d", pid, child.pid)
			}
			// While the first decision is held on a lease already handed over, a second drain claims the same live
			// worker, which answers it.
			second := pdcTSendDrain(t, s)
			if diff := gocmp.Diff(pdcTDrained, pdcTAwaitAnswer(t, second, "the second public drain")); diff != "" {
				t.Fatalf("the answer to the second public drain, made while the first decision was held (-want +got):\n%s", diff)
			}
			// Every lookup so far was made for the two drains before their decisions; any later one is a further lease
			// asked for the first drain, as no other request is under way.
			asked := lookups.Load()
			// The worker withholds its answer to the first drain, so that the drain is still unanswered when the stop
			// comes.
			pdcTCommand(t, child, "drain-hold", "armed")
			decisions.free()
			arrived := make(chan error, 1)
			asking := make(chan struct{})
			go func() {
				defer close(asking)
				reply, err := pdcTAsk(child, "await-drain")
				if err == nil {
					err = pdcTReplyError(reply, "drain valid")
				}
				arrived <- err
			}()
			// A wait that the row abandons ends once the worker's control connection is closed, which this cleanup
			// does before it joins the wait.
			t.Cleanup(func() {
				_ = child.conn.Close()
				<-asking
			})
			timer := time.NewTimer(pdcTBound)
			select {
			case err := <-arrived:
				timer.Stop()
				if err != nil {
					t.Fatalf("the first drain, released after the second claimed the worker, did not reach it: %v", err)
				}
			case a := <-first:
				timer.Stop()
				t.Fatalf("the first drain was answered (%+v, %v) before it reached the worker the second drain had claimed", a.result, a.err)
			case <-timer.C:
				select {
				case err := <-arrived:
					if err != nil {
						t.Fatalf("the first drain, released after the second claimed the worker, did not reach it: %v", err)
					}
				default:
					t.Fatalf("test infrastructure: the first drain neither reached the worker nor was answered within %v", pdcTBound)
				}
			}
			// The worker's own counts: the probe it answered and both drains, the second one answered and the first held.
			if diff := gocmp.Diff("requests 1 2", pdcTCommand(t, child, "requests", "requests ")); diff != "" {
				t.Fatalf("the worker's requests on the probe path and drains, once both drains reached it (-want +got):\n%s", diff)
			}
			// The worker completes its drain exchange while its answer to the first drain stays held: from here no drain
			// recovery bound can end it, so only the stop can.
			pdcTCommand(t, child, "notice", "answered")
			select {
			case a := <-first:
				t.Fatalf("the first drain was answered (%+v, %v) before the stop", a.result, a.err)
			default:
			}
			s.cancel()
			pdcTAwaitSignal(t, stopping, "the stop's decision")
			if _, ok := stopTAwait(t, disconnect.reached, pdcTBound, "the stop's disconnect of the worker"); !ok {
				t.FailNow()
			}
			// After the stop's decision and before its disconnect, the worker's own record says it still holds the first
			// drain's connection, unanswered and neither closed nor released by it. A worker that released it, that is
			// gone, or that its own exit timer ended leaves the row undecided.
			if reply, err := pdcTAsk(child, "holding"); err != nil || reply != "holding" {
				t.Fatalf("test infrastructure: the worker did not confirm, after the stop's decision, that it still holds the first drain's connection: %q, %v", reply, err)
			}
			select {
			case a := <-first:
				t.Fatalf("the first drain was answered (%+v, %v) before the stop's disconnect of its worker", a.result, a.err)
			default:
			}
			disconnect.free()
			if diff := gocmp.Diff(pdcTTaken, pdcTAwaitAnswer(t, first, "the first public drain")); diff != "" {
				t.Errorf("the answer to the first public drain, whose claim won over the stop (-want +got):\n%s", diff)
			}
			pdcTAwaitSignal(t, s.done, "the return of Run after the stop")
			if n := lookups.Load() - asked; n != 0 {
				t.Errorf("the relay asked for a lease %d times for the first drain after its decision was released; want none", n)
			}
			if diff := gocmp.Diff([]int{child.pid, child.pid}, decisions.calls()); diff != "" {
				t.Errorf("the workers the drain decision was run for: the first drain's, then the second's (-want +got):\n%s", diff)
			}
			lost := pdcTLostRecords(t, journal)
			if len(lost) != 1 {
				t.Fatalf("worker-request-lost records: %+v; want exactly one, for the worker that took the first drain", lost)
			}
			if !slices.Contains(pdcTErrorTypes, lost[0].ErrorType) {
				t.Errorf("the loss record's errorType is %q; want one of the relay's failure types %q", lost[0].ErrorType, pdcTErrorTypes)
			}
			if diff := gocmp.Diff(pdcTLost{ChildPID: child.pid, Outcome: "response-lost", ErrorType: lost[0].ErrorType}, lost[0]); diff != "" {
				t.Errorf("the loss record of the drain the claiming generation took (-want +got):\n%s", diff)
			}
		}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			// Each row runs a supervisor of its own; the rows need not wait in turn.
			t.Parallel()
			tc.run(t)
		})
	}
}

// pdcTReplyError reports a worker reply other than want, or nil.
func pdcTReplyError(reply, want string) error {
	if reply == want {
		return nil
	}
	return fmt.Errorf("the worker replied %q; want %q", reply, want)
}

// TestPublicDrainClaimWorker is the test worker of TestPublicDrainClaim and nothing else: the rows' launcher script
// selects it alone. It enters worker mode only for a valid invocation (pdcTWorkerInvocation); any other, which includes
// every ordinary run of the package, returns at once without any side effect and passes.
func TestPublicDrainClaimWorker(t *testing.T) {
	control, generation, ok := pdcTWorkerInvocation(flag.Args())
	if !ok {
		return
	}
	// Its own bound ends it should nothing else.
	time.AfterFunc(pdcTChildBound, func() { os.Exit(2) })
	if err := pdcTWorker(t.Context(), control, generation); err != nil {
		t.Fatal(err)
	}
}
