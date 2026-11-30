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
	"encoding/json/jsontext"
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
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/controlauth"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/workerlink"
)

// healthWireTBodyKey names the environment entry that carries the health document the stand-in worker answers. It is
// set only in the environment of a supervisor that TestHealthAnswersStartupGeneration starts.
const healthWireTBodyKey = "SERVESHIM_HEALTH_WIRE_FIXTURE_BODY"

// healthWireTWorkerArg is the argument the rows' launcher script, and only it, puts before the supervisor's own
// arguments when it runs this test binary again as the stand-in worker.
const healthWireTWorkerArg = "health-wire-fixture-worker"

// healthWireTChildBound is how long a stand-in worker lets itself run: its own timer ends it should nothing else.
const healthWireTChildBound = 60 * time.Second

// healthWireTBound is how long a row waits for the supervisor to relay a health answer from its worker. It is hang
// protection only: it covers the re-execution of this test binary as the worker, also under the race detector.
const healthWireTBound = 30 * time.Second

// healthWireTReserved is the name of the health member that carries the supervisor's startup generation.
const healthWireTReserved = "supervisorGeneration"

// healthWireTInvocation reports the health document and generation of a valid stand-in worker invocation, and whether
// it is one. It is valid only when the arguments are exactly the launcher's argument followed by the supervisor's
// "serve-worker"; the document, the worker's generation and the sandbox are set; the descriptor settings name the
// production slots; and those slots hold what the supervisor hands over: a writable pipe for the report, a readable
// pipe for the liveness, and two sockets open for reading and writing for the listener and the drain channel. It has no
// side effect: the descriptors are only inspected (fstat and their open flags), never wrapped, read, written or closed.
func healthWireTInvocation(args []string) (body, generation string, ok bool) {
	if !slices.Equal(args, []string{healthWireTWorkerArg, "serve-worker"}) {
		return "", "", false
	}
	body, generation = os.Getenv(healthWireTBodyKey), os.Getenv("MODEL_GATEWAY_WORKER_GENERATION")
	switch {
	case body == "" || generation == "" || os.Getenv("MODEL_GATEWAY_TEST_SANDBOX") == "":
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
	return body, generation, true
}

// healthWireTWorker is the stand-in worker. It adopts the listener and the drain channel its supervisor announced,
// serves before it reports, answers GET /healthz with body exactly and 404 elsewhere, reports its port and generation,
// and exits once its liveness pipe ends. It writes no file. A worker that was not given its listener and drain channel
// waits for its supervisor to go away instead, so that the supervisor does not start it again and again; the row
// then fails on the missing health answer.
func healthWireTWorker(body, generation string) error {
	report, live := os.NewFile(workerlink.ReportFD, "port report"), os.NewFile(workerlink.LivenessFD, "parent liveness")
	if report == nil || live == nil {
		return errors.New("missing worker descriptors")
	}
	ln, drain, err := adoptHandoff()
	if err != nil {
		_, _ = io.Copy(io.Discard, live)
		return err
	}
	defer func() { _ = drain.Close() }()
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.Method != http.MethodGet || r.URL.Path != "/healthz" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		_, _ = io.WriteString(w, body)
	})}
	go func() { _ = srv.Serve(ln) }()
	line, err := json.Marshal(map[string]any{"type": "listening", "port": ln.Addr().(*net.TCPAddr).Port, "generation": generation})
	if err == nil {
		_, err = report.Write(append(line, '\n'))
	}
	if err = errors.Join(err, report.Close()); err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, live)
	os.Exit(0)
	return nil
}

// TestHealthAnswersStartupGenerationWorker is the stand-in worker of TestHealthAnswersStartupGeneration and nothing
// else: the rows' launcher script selects it alone. It enters worker mode only for a valid invocation
// (healthWireTInvocation); any other, which includes every ordinary run of the package, returns at once without any
// side effect and passes.
func TestHealthAnswersStartupGenerationWorker(t *testing.T) {
	body, generation, ok := healthWireTInvocation(flag.Args())
	if !ok {
		return
	}
	// Its own bound ends it should nothing else.
	time.AfterFunc(healthWireTChildBound, func() { os.Exit(2) })
	if err := healthWireTWorker(body, generation); err != nil {
		t.Fatal(err)
	}
}

// healthWireTStart runs serveshim.Run in this process with env added to the fixture environment and the stand-in
// worker answering health with body, as pdcTStart does with its test worker. The launcher script is the row's own,
// under the row's temporary home. Unless the row holds it otherwise, the report timer's decision is held for the
// whole row, so that a slow start of the worker never lets the report deadline decide it. The supervisor starts,
// signals and reaps its worker itself; the cleanup ends Run's context, waits for Run to return and fails the row when
// Run returns an error, since the end of its context is an orderly stop. It also returns a descriptor of the state
// directory, opened before Run starts and closed when the row ends, through which the row reads the supervisor's
// record.
func healthWireTStart(t *testing.T, env map[string]string, body string) (*ownedShim, int) {
	t.Helper()
	home, state, token := stopTNewState(t)
	stateFD := healthWireTOpenDir(t, state)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if strings.ContainsRune(exe, '\'') {
		t.Fatalf("test infrastructure: test executable path %q cannot be quoted for the launcher script", exe)
	}
	launcher := filepath.Join(home, "health-wire-worker-launcher")
	if err := os.WriteFile(launcher, []byte("#!/bin/sh\n"+verFirstTScriptGuard+"exec '"+exe+"' -test.run='^TestHealthAnswersStartupGenerationWorker$' "+healthWireTWorkerArg+" \"$@\"\n"), 0o700); err != nil {
		t.Fatal(err)
	}

	gate := make(chan struct{})
	hooks := serveshim.Hooks{ReportExpiring: func() { <-gate }}
	// Registered before the join below, so that it runs after it: the gate opens only once Run has returned.
	t.Cleanup(func() { close(gate) })

	s := &ownedShim{state: state, token: token, ready: make(chan int, 1), done: make(chan struct{}), stderr: new(ownedBuffer)}
	overrides := map[string]string{"MODEL_GATEWAY_STATE_DIR": state}
	maps.Copy(overrides, env)
	fixture := gatewaytest.NewEnv(home, nil, map[string]string{healthWireTBodyKey: body}, overrides)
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
		// holding the test binary. Its worker's reap is then unconfirmed: the worker still ends by its own exit timer.
		if _, ok := stopTAwait(t, (<-chan struct{})(s.done), 2*stopTBound, "the return of Run after its context ended"); !ok {
			t.Errorf("test infrastructure: Run did not return; the reap of every worker it started is unconfirmed")
			return
		}
		// The return alone proves no orderly shutdown: Run returns nil only after the stop it concluded.
		if s.result != nil {
			t.Errorf("Run returned %v after its context ended; want nil, an orderly stop; stderr: %s", s.result, s.stderr)
		}
		watched.Wait()
		if watchErr != nil {
			t.Errorf("read the supervisor's stdout: %v", watchErr)
		}
	})
	return s, stateFD
}

// healthWireTOpenDir returns a descriptor of the existing directory path, which the row created, after checking that
// the name still identifies the opened directory. The descriptor is not inherited by any child and is closed when the
// row ends.
func healthWireTOpenDir(t *testing.T, path string) int {
	t.Helper()
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("test infrastructure: open %s: %v", path, err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	var opened, named unix.Stat_t
	if err := unix.Fstat(fd, &opened); err != nil {
		t.Fatalf("test infrastructure: inspect the opened %s: %v", path, err)
	}
	if err := unix.Lstat(path, &named); err != nil {
		t.Fatalf("test infrastructure: inspect %s: %v", path, err)
	}
	if opened.Mode&unix.S_IFMT != unix.S_IFDIR || opened.Dev != named.Dev || opened.Ino != named.Ino {
		t.Fatalf("test infrastructure: %s is not the directory the row created", path)
	}
	return fd
}

// healthWireTRecordLimit bounds the read of the supervisor's pid record; a record is a few hundred bytes.
const healthWireTRecordLimit = 64 << 10

// healthWireTGuardian reads the supervisor's own pid record, guardian.pid.json, relative to the state directory dirFD,
// and returns it once it validates for state. It opens no other name and writes nothing: the plain-number mirror beside
// the record is left as the supervisor wrote it. It refuses a symbolic link or any file other than a regular one
// without reading it, checks that the name still identifies the opened file, and reads at most the bound plus one
// byte. Any failure fails the row: an observation that fails decides nothing.
func healthWireTGuardian(t *testing.T, dirFD int, state string) procinfo.Record {
	t.Helper()
	const name = "guardian.pid.json"
	fd, err := unix.Openat(dirFD, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open the supervisor's pid record %s: %v", name, err)
	}
	f := os.NewFile(uintptr(fd), name)
	defer func() { _ = f.Close() }()
	var opened, named unix.Stat_t
	if err := unix.Fstat(fd, &opened); err != nil {
		t.Fatalf("inspect the opened %s: %v", name, err)
	}
	if opened.Mode&unix.S_IFMT != unix.S_IFREG {
		t.Fatalf("%s has file type %#o; want a regular file", name, opened.Mode&unix.S_IFMT)
	}
	if err := unix.Fstatat(dirFD, name, &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		t.Fatalf("inspect %s after opening it: %v", name, err)
	}
	if opened.Dev != named.Dev || opened.Ino != named.Ino {
		t.Fatalf("%s was replaced while it was being opened", name)
	}
	data, err := io.ReadAll(io.LimitReader(f, healthWireTRecordLimit+1))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	if len(data) > healthWireTRecordLimit {
		t.Fatalf("%s is longer than %d bytes", name, healthWireTRecordLimit)
	}
	var record procinfo.Record
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatalf("%s is not a pid record: %v", name, err)
	}
	if err := record.Validate(state); err != nil {
		t.Fatalf("%s does not validate for the state directory: %v", name, err)
	}
	return record
}

// healthWireTHealth asks the supervisor on s.public for GET /healthz until an answer other than 503 arrives and returns
// its status and body. A 503 comes from the supervisor while no worker is eligible yet; retrying it is polling, not
// evidence. The bound is hang protection only: one more request is made once it has passed.
func healthWireTHealth(t *testing.T, s *ownedShim) (int, []byte) {
	t.Helper()
	raw := "GET /healthz HTTP/1.1\r\nHost: " + s.public + "\r\nConnection: close\r\n\r\n"
	deadline := time.Now().Add(healthWireTBound)
	for {
		expired := time.Now().After(deadline)
		resp, body, err := ctlTExchangeErr(t.Context(), s.public, http.MethodGet, raw)
		if err != nil {
			t.Fatalf("health request: %v; stderr: %s", err, s.stderr)
		}
		if resp.StatusCode != http.StatusServiceUnavailable {
			return resp.StatusCode, body
		}
		if stopTClosed(s.done) {
			t.Fatalf("the supervisor returned before its worker answered health: %v; stderr: %s", s.result, s.stderr)
		}
		if expired {
			t.Fatalf("test infrastructure: health was still answered 503 after %v; no worker became eligible; stderr: %s", healthWireTBound, s.stderr)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// healthWireTMember is one outer member of a health document, its name decoded and its value as sent.
type healthWireTMember struct {
	Name  string
	Value jsontext.Value
}

// healthWireTMembers decodes body as exactly one JSON object and returns its outer members in the order sent, a
// repeated name included.
func healthWireTMembers(body []byte) ([]healthWireTMember, error) {
	dec := jsontext.NewDecoder(bytes.NewReader(body), jsontext.AllowDuplicateNames(true))
	open, err := dec.ReadToken()
	if err != nil {
		return nil, err
	}
	if open.Kind() != '{' {
		return nil, fmt.Errorf("the document is a %v, not an object", open.Kind())
	}
	var members []healthWireTMember
	for dec.PeekKind() != '}' {
		name, err := dec.ReadToken()
		if err != nil {
			return nil, err
		}
		// The token is valid only until the next read: its string is taken before the value is read.
		key := name.String()
		value, err := dec.ReadValue()
		if err != nil {
			return nil, err
		}
		members = append(members, healthWireTMember{Name: key, Value: slices.Clone(value)})
	}
	if _, err := dec.ReadToken(); err != nil {
		return nil, err
	}
	switch _, err := dec.ReadToken(); {
	case err == nil:
		return nil, errors.New("another value follows the document")
	case !errors.Is(err, io.EOF):
		return nil, fmt.Errorf("after the document: %w", err)
	}
	return members, nil
}

// healthWireTWorkerMember is the name of the ordinary member each stand-in worker sends with a value of its own, so that
// an answer carrying it was relayed from that worker and not made up by the supervisor.
const healthWireTWorkerMember = "workerField"

// healthWireTGeneration is what a health document says of the supervisor's startup generation and of its source: the
// value of every outer supervisorGeneration member, in order; whether the last outer member has that name; and the
// value of every outer workerField member, in order.
type healthWireTGeneration struct {
	Values       []string
	Last         bool
	WorkerFields []string
}

// healthWireTGenerationOf summarizes members; a value that is not a JSON string is shown as sent, marked.
func healthWireTGenerationOf(members []healthWireTMember) healthWireTGeneration {
	var g healthWireTGeneration
	for _, m := range members {
		var v string
		if err := json.Unmarshal(m.Value, &v); err != nil || m.Value.Kind() != '"' {
			v = "not a JSON string: " + string(m.Value)
		}
		switch m.Name {
		case healthWireTReserved:
			g.Values = append(g.Values, v)
		case healthWireTWorkerMember:
			g.WorkerFields = append(g.WorkerFields, v)
		}
	}
	g.Last = len(members) > 0 && members[len(members)-1].Name == healthWireTReserved
	return g
}

// healthWireTIdentity asks the supervisor on s.public for its identity proof, requires the proof to verify for the
// state root's token, the nonce and generation, and returns the generation the answer names.
func healthWireTIdentity(t *testing.T, s *ownedShim, generation string) string {
	t.Helper()
	nonce := ctlTNonce(t)
	resp, body := ctlTIdentity(t, s.public, nonce)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("identity status %d with body %q; want 200", resp.StatusCode, body)
	}
	var members map[string]any
	if err := json.Unmarshal(body, &members); err != nil {
		t.Fatalf("identity body %q is not one JSON object: %v", body, err)
	}
	named, _ := members["generation"].(string)
	proof, _ := members["proof"].(string)
	if len(members) != 2 || named == "" || proof == "" {
		t.Fatalf("identity body %q; want exactly the members generation and proof", body)
	}
	if !controlauth.VerifySupervisorIdentity(s.token, nonce, generation, proof) {
		t.Errorf("the identity proof %q does not verify for the state root's token, the nonce and the pid record's generation", proof)
	}
	return named
}

// TestHealthAnswersStartupGeneration checks, on the public port of a supervisor that Run started with a real worker,
// that the relayed health answer carries the supervisor's one startup generation: exactly one outer member
// supervisorGeneration, the last one, whose value is the generation of the supervisor's own pid record and of its
// signed identity answer. A generation configured through MODEL_GATEWAY_STARTUP_GENERATION is answered verbatim; an
// empty or absent setting is answered with the generation the supervisor chose, which the row reads from the record
// rather than predicts. A worker that sends its own supervisorGeneration does not make the supervisor report it.
func TestHealthAnswersStartupGeneration(t *testing.T) {
	const (
		configured = `configured "startup" generation 雪`
		// Each worker document carries a workerField value of its own, which a supervisor that made up its answer instead
		// of relaying the worker's cannot supply.
		plain = `{"workerField":"plain-worker-answer"}`
		// The worker's claim comes first, so that only a member the supervisor appends is last.
		claiming = `{"supervisorGeneration":"worker-claim","workerField":"claiming-worker-answer"}`
	)
	tests := map[string]struct {
		env  map[string]string
		body string
		// worker is the workerField value of body, which the relayed answer keeps.
		worker string
		// configured is the generation the setting supplies; empty means the one the supervisor chose.
		configured string
	}{
		// Catches a public handler given no startup generation, one generated afresh for it, or the generation of the
		// worker lease that carried the request. In every row the worker's own workerField shows that the answer was
		// relayed from the worker the row started, not made up by the supervisor.
		"success: a configured startup generation is answered verbatim, once and last": {
			env: map[string]string{"MODEL_GATEWAY_STARTUP_GENERATION": configured}, body: plain, worker: "plain-worker-answer", configured: configured,
		},
		// Catches a public handler given the raw setting, which is empty here, so that the answer has no member, and
		// one given a generation chosen apart from the record's.
		"success: an empty setting is answered with the generation of the supervisor's record": {
			env: map[string]string{"MODEL_GATEWAY_STARTUP_GENERATION": ""}, body: plain, worker: "plain-worker-answer",
		},
		// Catches the same two faults when the setting is absent: the raw lookup yields nothing, and a second choice
		// differs from the record's.
		"success: an absent setting is answered with the generation of the supervisor's record": {
			body: plain, worker: "plain-worker-answer",
		},
		// Catches a relay that keeps the worker's member beside the supervisor's, or puts the supervisor's value in the
		// worker's place instead of last; its own workerField shows the answer was relayed from the claiming worker.
		"error: a worker's own supervisorGeneration is not the answer's": {
			env: map[string]string{"MODEL_GATEWAY_STARTUP_GENERATION": configured}, body: claiming, worker: "claiming-worker-answer", configured: configured,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			s, stateFD := healthWireTStart(t, tc.env, tc.body)
			if !stopTReady(t, s) {
				t.FailNow()
			}
			record := healthWireTGuardian(t, stateFD, s.state)
			if record.Generation == "" {
				t.Fatal("test infrastructure: the supervisor's pid record carries no generation")
			}
			want := record.Generation
			if tc.configured != "" {
				if diff := gocmp.Diff(tc.configured, record.Generation); diff != "" {
					t.Errorf("generation of the supervisor's pid record against the configured one (-want +got):\n%s", diff)
				}
				want = tc.configured
			}
			if diff := gocmp.Diff(record.Generation, healthWireTIdentity(t, s, record.Generation)); diff != "" {
				t.Errorf("generation of the identity answer against the pid record's (-want +got):\n%s", diff)
			}

			status, body := healthWireTHealth(t, s)
			if status != http.StatusOK {
				t.Fatalf("health status %d with body %q; want 200", status, body)
			}
			members, err := healthWireTMembers(body)
			if err != nil {
				t.Fatalf("health body %q is not one JSON object: %v", body, err)
			}
			names := make([]string, 0, len(members))
			for _, m := range members {
				names = append(names, m.Name)
			}
			if diff := gocmp.Diff(healthWireTGeneration{Values: []string{want}, Last: true, WorkerFields: []string{tc.worker}}, healthWireTGenerationOf(members)); diff != "" {
				t.Errorf("supervisorGeneration and workerField of the health answer (-want +got):\n%s\nouter members in order: %q\nbody: %s", diff, names, body)
			}
		})
	}
}
