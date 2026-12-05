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

//go:build process && (linux || darwin)

package serveshim_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
)

// rulingServingChild returns the supervisor's first worker, serving and reported, after one request it answered.
func rulingServingChild(t *testing.T, s *ownedShim) *ownedChild {
	t.Helper()
	s.awaitReady(t)
	child := s.nextChild(t)
	child.command(t, "serve", "serving")
	child.command(t, "report", "reported")
	if diff := gocmp.Diff(ownedProbeResult{Status: http.StatusOK, ChildPID: child.pid}, s.probe(t, rand.Text())); diff != "" {
		t.Fatalf("request to the reporting child (-want +got):\n%s", diff)
	}
	return child
}

// TestNoLeaseAfterStopInhibition checks that once a stop has recorded that no further worker may start, the relay
// acquires no lease: with the stop held right after that point, while the worker is still alive and was eligible, an
// authorized request gets the supervisor's own answer and never reaches the worker. It rejects a relay that keeps
// handing requests to the eligible generation until the stop disconnects the worker. The control is the first request,
// which reached the worker before the stop.
func TestNoLeaseAfterStopInhibition(t *testing.T) {
	tests := map[string]struct{}{
		"error: a request sent after stop inhibition gets the supervisor's answer and the live worker receives nothing": {},
	}
	for name := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			inhibited, release := make(chan struct{}), make(chan struct{})
			signal := sync.OnceFunc(func() { close(inhibited) })
			letGo := sync.OnceFunc(func() { close(release) })
			s := startOwnedShim(t, nil, withHooks(serveshim.Hooks{StopInhibited: func() { signal(); <-release }}))
			t.Cleanup(letGo)
			child := rulingServingChild(t, s)
			s.cancel()
			select {
			case <-inhibited:
			case <-time.After(10 * time.Second):
				t.Fatal("the stop did not reach its inhibition within 10s")
			}
			answer := make(chan ownedAnswer, 1)
			go func() {
				got, err := s.send(t.Context(), rand.Text(), nil)
				answer <- ownedAnswer{got, err}
			}()
			// The worker is alive and has received only the request before the stop.
			if diff := gocmp.Diff("requests 0 1 0 0", child.command(t, "requests", "requests ")); diff != "" {
				t.Errorf("requests of the live worker while the stop is held (-want +got):\n%s", diff)
			}
			var a ownedAnswer
			select {
			case a = <-answer:
			case <-time.After(10 * time.Second):
				// The relay may wait for the stop to proceed; the request still must not reach the worker.
				letGo()
				a = <-answer
			}
			letGo()
			if a.err == nil && (a.result.ChildPID != 0 || a.result.Status == http.StatusOK) {
				t.Errorf("the request after stop inhibition was answered %+v; want the supervisor's own answer, not the worker's", a.result)
			}
			if diff := gocmp.Diff("0 1 0 0", child.counts(t)); diff != "" {
				t.Errorf("requests the worker received in total (-want +got):\n%s", diff)
			}
		})
	}
}

// TestStopInterruptsContestedStartFence checks that a supervisor whose first worker launch waits for the state root's
// start fence, which another holder keeps, does not wait for that holder when it is told to stop or when its report
// deadline expires. Run returns its normal result within a bound: nil after the stop, the report timeout after the
// deadline. It starts no worker. While the other holder still keeps the fence, the public port and then the reserved
// worker port must each be bound by this test no later than fenceReleaseBound after Run returned: one deadline for
// both ports, anchored at the fixture's record of Run's return.
//
// The contested wait is established before the stop or the deadline. The test holds the fence for the whole case, and
// it requires the supervisor's own reservation of the configured worker port to be in place while no worker has
// started. The reservation is seen as a connection that the port accepts. Before the supervisor started, a connection
// to the port must have been refused with ECONNREFUSED; any other outcome of that connect, a success, a reset, a
// timeout or another error, does not show that nobody listens. fenceWorkerPort then passes that candidate over and
// takes another, a bounded number of times, before the supervisor starts; when no candidate was refused the case fails
// as undecided and names every port it tried. Two rows stage this with listeners the test owns. In one the first
// candidate is held and the second is a number the fixture confirmed vacant itself, so the fixture must pass over the
// first, dial the second, log both, and run the stop case unchanged on the second. In the other every candidate is
// held. A worker starts only inside the fence, and the case relies on the launch reserving the worker's
// listener before it waits for the fence; a launch whose reservation listens while no worker has started has then
// reached its fence wait or is about to. A launch that reserves only inside the fence never shows its reservation here,
// and the case fails as not staged. The Launching hook alone cannot show the wait, since it runs before anything is
// reserved.
//
// It rejects a launch that waits on the fence without a way out, so that the stop or the deadline joins it; a stop
// that ends with another result; and a supervisor whose public listener or reservation cannot be bound by that
// deadline. A bind that first succeeds after the deadline is undecided and fails; it never passes. The control row has
// a free fence and starts its worker.
func TestStopInterruptsContestedStartFence(t *testing.T) {
	tests := map[string]struct {
		// contested keeps the start fence held by this test for the whole case.
		contested bool
		// deadline waits for the report deadline instead of stopping the supervisor.
		deadline bool
		// held is how many of the first candidate worker ports are held by a listener this test owns before the
		// pre-check dials them. With fenceWorkerPortAttempts or more, no candidate is free and the case must end as
		// undecided before the supervisor starts.
		held int
	}{
		"error: a stop while the launch waits for a contested start fence ends the supervisor within the bound":                                            {contested: true},
		"error: the report deadline while the launch waits for a contested start fence ends the supervisor":                                                {contested: true, deadline: true},
		"success: with the start fence free the launch starts its worker":                                                                                  {},
		"error: with the first candidate worker port held, a stop while the launch waits for a contested start fence ends the supervisor within the bound": {contested: true, held: 1},
		"error: with every candidate worker port held, the case ends undecided before the supervisor starts and names each port tried":                     {contested: true, held: fenceWorkerPortAttempts},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// drawn lists every candidate worker port in the order fenceWorkerPort drew it. The first tc.held are
			// loopback listeners this test owns, taken from port zero so that they spend no number of the block. In a
			// row with held candidates the next one is staged: a configuredPort number the fixture confirmed vacant
			// with fenceVacantPort, and nothing after it is drawn, so the row never depends on what configuredPort
			// would hand out next. The other rows draw from configuredPort. A draw beyond the fixture's bound fails the
			// case at once.
			var drawn []int
			next := func(t *testing.T) int {
				t.Helper()
				if len(drawn) == fenceWorkerPortAttempts {
					t.Fatalf("the fixture drew candidate worker port %d after its bound of %d: %v", len(drawn)+1, fenceWorkerPortAttempts, drawn)
				}
				var port int
				switch {
				case len(drawn) < tc.held:
					port = mustBindForeign(t, 0, false).port
				case tc.held == 0:
					port = configuredPort(t)
				case len(drawn) == tc.held:
					port = fenceVacantPort(t)
				default:
					t.Fatalf("test infrastructure: the staged worker port %d, confirmed vacant, was not refused a connection before the supervisor started: %v; undecided; not a product failure", drawn[tc.held], drawn)
				}
				drawn = append(drawn, port)
				return port
			}
			// The rows with held candidates record every connection and every log line of the selection and pass both
			// through to the real dial and the test's own log; the others use those directly.
			rec := &fenceRecorder{t: t}
			dial, logf := fenceDial, t.Logf
			if tc.held > 0 {
				dial, logf = rec.dial, rec.logf
			}
			var workerPort int
			var attempts []fenceCandidate
			if tc.contested {
				port, tried, err := fenceWorkerPort(t, next, dial, logf)
				attempts = tried
				if tc.held >= fenceWorkerPortAttempts {
					requireFenceCandidatesExhausted(t, drawn, attempts, rec, err)
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				workerPort = port
			} else {
				workerPort = configuredPort(t)
			}
			if tc.held > 0 {
				// The fixture passed over every held candidate and took the staged one, on which the real dial was
				// refused: exactly one draw after the held ones, each dialled once and logged once, in order.
				if len(drawn) != tc.held+1 || workerPort != drawn[tc.held] {
					t.Fatalf("the fixture chose worker port %d from the candidates %v; want the staged one drawn after the %d held", workerPort, drawn, tc.held)
				}
				want := make([]fenceCandidate, 0, len(drawn))
				for _, p := range drawn[:tc.held] {
					want = append(want, fenceCandidate{Port: p, Dial: fenceDialAccepted})
				}
				want = append(want, fenceCandidate{Port: workerPort, Dial: fenceDialRefused})
				requireFenceRecords(t, want, attempts, rec)
			}
			var starts atomic.Int32
			launching := make(chan struct{})
			signal := sync.OnceFunc(func() { close(launching) })
			prepare := func(state string) {
				if !tc.contested {
					return
				}
				fence, err := lifecycle.NewStartFence(state)
				if err != nil {
					t.Fatal(err)
				}
				release, err := fence.Acquire(t.Context())
				if err != nil {
					t.Fatalf("hold the start fence: %v", err)
				}
				t.Cleanup(func() { _ = release() })
			}
			// For a contested case the refused connection in fenceWorkerPort was the last action on the worker port
			// before Run starts; startOwnedShim first listens on its own Unix control socket, which does not touch that
			// port. A listener found on the worker port later can only be one that came after the refusal.
			worker := net.JoinHostPort("127.0.0.1", strconv.Itoa(workerPort))
			s := startOwnedShim(t, map[string]string{"CODEX_GATEWAY_WORKER_PORT": strconv.Itoa(workerPort)}, withHooks(serveshim.Hooks{
				Launching: signal,
				Starting:  func() { starts.Add(1) },
			}), prepare)
			s.awaitReady(t)
			select {
			case <-launching:
			case <-time.After(10 * time.Second):
				t.Fatal("the supervisor did not begin its first launch within 10s")
			}
			if !tc.contested {
				child := s.nextChild(t)
				if child.port != workerPort {
					t.Errorf("the worker inherited port %d; want the configured %d", child.port, workerPort)
				}
				if n := starts.Load(); n != 1 {
					t.Errorf("%d worker starts with a free fence; want 1", n)
				}
				s.cancel()
				return
			}
			awaitFenceReservation(t, s, worker, &starts)
			// A supervisor that stops at once needs moments; the margin is for a loaded venue.
			const margin = 4 * time.Second
			bound := time.Now().Add(margin)
			if tc.deadline {
				bound = s.startedAt.Add(ownedReportDeadline + margin)
			} else {
				s.cancel()
			}
			if !s.awaitStop(bound) {
				t.Fatalf("the supervisor was still running at its bound while another holder kept the start fence; stderr: %s", s.stderr)
			}
			switch {
			case tc.deadline && (s.result == nil || s.result.Error() != ownedTimeoutText):
				t.Errorf("the supervisor stopped with %v; want the report timeout %q", s.result, ownedTimeoutText)
			case !tc.deadline && s.result != nil:
				t.Errorf("the supervisor stopped with %v after its stop; want nil, the orderly stop", s.result)
			}
			if n := starts.Load(); n != 0 {
				t.Errorf("%d worker processes were started while another holder kept the start fence; want none", n)
			}
			_, public, err := net.SplitHostPort(s.public)
			if err != nil {
				t.Fatal(err)
			}
			requireFencePortsReleased(t, s.doneAt.Add(fenceReleaseBound), []fencePort{{"public", public}, {"worker", strconv.Itoa(workerPort)}})
		})
	}
}

// fenceDial connects to address once, within a short timeout.
func fenceDial(t *testing.T, address string) (net.Conn, error) {
	t.Helper()
	dialer := net.Dialer{Timeout: time.Second}
	return dialer.DialContext(t.Context(), "tcp4", address)
}

// fenceWorkerPortAttempts bounds how many candidate worker ports fenceWorkerPort tries before the case ends as
// undecided. A candidate is passed over only before the supervisor starts, so the bound never repeats the case's
// stimulus or its assertions.
const fenceWorkerPortAttempts = 4

// The outcomes fenceWorkerPort records for a connection to a candidate worker port. Any other outcome is recorded as
// the error itself.
const (
	fenceDialRefused  = "refused"
	fenceDialAccepted = "accepted"
)

// fenceCandidate is one candidate worker port and what a connection to it showed before the supervisor started.
type fenceCandidate struct {
	Port int
	Dial string
}

// fenceWorkerPort draws candidate worker ports from next, at most fenceWorkerPortAttempts of them, connects to each
// through dial (fenceDial, or a recorder around it), and returns the first on which the connection to 127.0.0.1 was
// refused with ECONNREFUSED, with every attempt in order; each attempt is also written to logf, the test's own log
// unless a row records it. Only a refusal shows that nobody listens: a reset can follow a completed handshake, and a
// timeout shows nothing. Each new candidate is dialled itself; none is used without its own refusal. The refusal is
// the last thing this does on the worker port, so the caller starts the supervisor next.
//
// configuredPort locks its number against cooperating test processes and listens on it once to see that it is free,
// which leaves three ways for a candidate to accept connections before the supervisor started. A child that another
// test of this binary forks while that probe listener is open holds a copy of it until the child's exec, and the copy
// keeps accepting after the probe closed its own; Darwin forks with fork and the parent goes on at once, Linux forks
// with CLONE_VFORK, which narrows that window without closing it. On Darwin a bind of 127.0.0.1 also succeeds beside
// another program's wildcard listener on the same port, which then accepts loopback connections; on Linux that bind
// fails and the number is passed over. And a program can bind the number after the probe.
//
// When no candidate was refused it returns an error that ends the case as undecided, naming each port tried and what
// its connection showed. It stops early, with an error, when the test's context ends.
func fenceWorkerPort(t *testing.T, next func(*testing.T) int, dial func(*testing.T, string) (net.Conn, error), logf func(format string, args ...any)) (int, []fenceCandidate, error) {
	t.Helper()
	var attempts []fenceCandidate
	for i := range fenceWorkerPortAttempts {
		port := next(t)
		conn, err := dial(t, net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		outcome := fenceOutcome(conn, err)
		attempts = append(attempts, fenceCandidate{Port: port, Dial: outcome})
		logf("candidate worker port %d (%d of %d) before the supervisor started: connection %s", port, i+1, fenceWorkerPortAttempts, outcome)
		if outcome == fenceDialRefused {
			return port, attempts, nil
		}
		if err := t.Context().Err(); err != nil {
			return 0, attempts, fmt.Errorf("test infrastructure: the test ended while it looked for a free worker port: %w; tried %s; undecided; not a product failure", err, fenceTried(attempts))
		}
	}
	return 0, attempts, fmt.Errorf("test infrastructure: no candidate for the configured worker port was refused a connection before the supervisor started, so none shows that nobody listens; tried %s; undecided; not a product failure", fenceTried(attempts))
}

// fenceOutcome closes conn, if the connection was accepted, and names what the connection showed: fenceDialAccepted,
// fenceDialRefused for ECONNREFUSED, or the error itself.
func fenceOutcome(conn net.Conn, err error) string {
	switch {
	case err == nil:
		_ = conn.Close()
		return fenceDialAccepted
	case errors.Is(err, syscall.ECONNREFUSED):
		return fenceDialRefused
	default:
		return err.Error()
	}
}

// fenceVacantAttempts bounds how many configuredPort numbers fenceVacantPort tries before the case fails as test
// infrastructure.
const fenceVacantAttempts = 8

// fenceVacantPort returns a configuredPort number at which no conflicting TCP socket held 127.0.0.1:port when the
// fixture last probed it, for the rows that stage the selection. configuredPort locks the number against cooperating
// test processes and probes it; fenceConfirmVacant probes it once more, with the same exclusive bind on a socket that
// never listens, right before the row uses it. A number whose endpoint was held at that probe is passed over and
// logged. The probe shows only that no conflicting TCP socket held 127.0.0.1:port at that instant; a socket of another
// protocol or on another address may share the number. A program that binds the endpoint afterwards still makes the
// case fail loudly, as an undecided case or as the supervisor's failed bind, never as a pass. Neither step leaves a
// socket open, so the supervisor can bind the number.
func fenceVacantPort(t *testing.T) int {
	t.Helper()
	var held []int
	for range fenceVacantAttempts {
		port := configuredPort(t)
		err := fenceConfirmVacant(port)
		if err == nil {
			return port
		}
		if !errors.Is(err, syscall.EADDRINUSE) {
			t.Fatalf("test infrastructure: confirm that port %d is vacant: %v", port, err)
		}
		t.Logf("staged worker port %d is held by another socket; passed over", port)
		held = append(held, port)
	}
	t.Fatalf("test infrastructure: every staged worker port %v was held by another socket; undecided; not a product failure", held)
	return 0
}

// fenceConfirmVacant binds a TCP socket that never listens to 127.0.0.1:port, without SO_REUSEADDR, and closes it. The
// bind fails with EADDRINUSE beside a conflicting IPv4 TCP socket bound to that endpoint, on 127.0.0.1 or the IPv4
// wildcard address, listening or not, including a dual-stack listener that occupies it; it shows nothing about other
// sockets. The socket is opened and closed while syscall.ForkLock is held for reading, which keeps out of that span
// every fork of this process that Go coordinates through syscall.ForkLock, so no child forked that way can hold a copy
// of it when the supervisor binds the port. Only raw system calls run inside the span: net takes the same lock for
// reading on Darwin, and a reader that nests while a fork waits for the lock would deadlock.
func fenceConfirmVacant(port int) error {
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		return os.NewSyscallError("socket", err)
	}
	defer func() { _ = syscall.Close(fd) }()
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Port: port, Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		return os.NewSyscallError("bind", err)
	}
	return nil
}

// fenceRecorder keeps, in order, every connection fenceWorkerPort made and every line it logged, and passes both
// through: each dial goes to fenceDial and each line to the test's own log. Its records come from the real dial's
// result and from the emitted line, not from what fenceWorkerPort returns.
type fenceRecorder struct {
	t      *testing.T
	dialed []fenceCandidate
	lines  []string
}

// dial checks that address is 127.0.0.1 with a decimal port from 1 to 65535, then connects through fenceDial and
// records the port and what the connection showed. Another loopback address is not the fixture's endpoint and fails
// the test before any connection.
func (r *fenceRecorder) dial(t *testing.T, address string) (net.Conn, error) {
	t.Helper()
	host, port, splitErr := net.SplitHostPort(address)
	n, atoiErr := strconv.Atoi(port)
	if splitErr != nil || host != "127.0.0.1" || atoiErr != nil || strconv.Itoa(n) != port || n < 1 || n > 65535 {
		t.Fatalf("the fixture would dial %q; want 127.0.0.1 with a decimal port from 1 to 65535", address)
	}
	conn, err := fenceDial(t, address)
	outcome := fenceDialAccepted
	if err != nil {
		outcome = fenceDialRefused
		if !errors.Is(err, syscall.ECONNREFUSED) {
			outcome = err.Error()
		}
	}
	r.dialed = append(r.dialed, fenceCandidate{Port: n, Dial: outcome})
	return conn, err
}

// logf records the line and writes it to the test's log.
func (r *fenceRecorder) logf(format string, args ...any) {
	r.t.Helper()
	line := fmt.Sprintf(format, args...)
	r.lines = append(r.lines, line)
	r.t.Log(line)
}

// fenceLogLine is the form of one line fenceWorkerPort logs for a candidate.
var fenceLogLine = regexp.MustCompile(`^candidate worker port ([0-9]+) \([0-9]+ of [0-9]+\) before the supervisor started: connection (.+)$`)

// logged returns the port and outcome each logged line names, in order, and fails the test on a line of another form.
func (r *fenceRecorder) logged(t *testing.T) []fenceCandidate {
	t.Helper()
	got := make([]fenceCandidate, 0, len(r.lines))
	for _, line := range r.lines {
		m := fenceLogLine.FindStringSubmatch(line)
		if m == nil {
			t.Fatalf("the fixture logged %q, which names no candidate and outcome", line)
		}
		port, err := strconv.Atoi(m[1])
		if err != nil {
			t.Fatalf("the fixture logged %q: %v", line, err)
		}
		got = append(got, fenceCandidate{Port: port, Dial: m[2]})
	}
	return got
}

// requireFenceRecords checks that the candidates fenceWorkerPort returned, the connections it really made and the lines
// it logged each name the wanted ports and outcomes, in order.
func requireFenceRecords(t *testing.T, want, attempts []fenceCandidate, rec *fenceRecorder) {
	t.Helper()
	if diff := gocmp.Diff(want, attempts); diff != "" {
		t.Errorf("candidate worker ports the fixture returned as tried (-want +got):\n%s", diff)
	}
	if diff := gocmp.Diff(want, rec.dialed); diff != "" {
		t.Errorf("connections the fixture made to candidate worker ports (-want +got):\n%s", diff)
	}
	if diff := gocmp.Diff(want, rec.logged(t)); diff != "" {
		t.Errorf("candidate worker ports the fixture logged (-want +got):\n%s", diff)
	}
	if t.Failed() {
		t.FailNow()
	}
}

// fenceTried names each attempted port with what its connection showed, in order.
func fenceTried(attempts []fenceCandidate) string {
	parts := make([]string, 0, len(attempts))
	for _, a := range attempts {
		parts = append(parts, fmt.Sprintf("port %d: %s", a.Port, a.Dial))
	}
	return strings.Join(parts, ", ")
}

// requireFenceCandidatesExhausted checks the case whose every candidate worker port is held by a listener the test
// owns: the fixture drew exactly fenceWorkerPortAttempts distinct candidates, dialled and logged each once with the
// connection accepted, and returned an error that ends the case as test infrastructure, undecided. The error's list of
// attempted ports is parsed into complete port and outcome records and must equal those candidates exactly: the same
// count, ports, outcomes and order. The error's other wording is not pinned.
func requireFenceCandidatesExhausted(t *testing.T, drawn []int, attempts []fenceCandidate, rec *fenceRecorder, err error) {
	t.Helper()
	if len(drawn) != fenceWorkerPortAttempts {
		t.Fatalf("the fixture drew %d candidate worker ports %v; want exactly its bound of %d", len(drawn), drawn, fenceWorkerPortAttempts)
	}
	seen := map[int]bool{}
	want := make([]fenceCandidate, 0, len(drawn))
	for _, p := range drawn {
		if seen[p] {
			t.Fatalf("the fixture drew candidate worker port %d twice: %v", p, drawn)
		}
		seen[p] = true
		want = append(want, fenceCandidate{Port: p, Dial: "accepted"})
	}
	if err == nil {
		t.Fatalf("the fixture returned a worker port with every candidate held; want the undecided error naming %v", drawn)
	}
	requireFenceRecords(t, want, attempts, rec)
	msg := err.Error()
	if !strings.HasPrefix(msg, "test infrastructure: ") || !strings.HasSuffix(msg, "; undecided; not a product failure") {
		t.Errorf("the fixture's error with every candidate held is %q; want it classed as test infrastructure, undecided, not a product failure", msg)
	}
	// The list of attempted ports starts after "; tried " and ends before "; undecided; not a product failure". Its
	// records are separated by ", ", and each is "port <decimal>: <outcome>", where the first ": " ends the port.
	_, list, ok := strings.Cut(msg, "; tried ")
	if ok {
		list, _, ok = strings.Cut(list, "; undecided; not a product failure")
	}
	if !ok {
		t.Fatalf("the fixture's error %q has no list of attempted ports between %q and %q", msg, "; tried ", "; undecided; not a product failure")
	}
	var named []fenceCandidate
	for record := range strings.SplitSeq(list, ", ") {
		rest, ok := strings.CutPrefix(record, "port ")
		portText, outcome, found := strings.Cut(rest, ": ")
		port, atoiErr := strconv.Atoi(portText)
		if !ok || !found || atoiErr != nil || port < 0 || strconv.Itoa(port) != portText {
			t.Fatalf("the fixture's error %q lists %q, which is not %q", msg, record, "port <decimal>: <outcome>")
		}
		named = append(named, fenceCandidate{Port: port, Dial: outcome})
	}
	if diff := gocmp.Diff(want, named); diff != "" {
		t.Errorf("attempted ports and outcomes the fixture's error %q names (-want +got):\n%s", msg, diff)
	}
}

// awaitFenceReservation returns once worker, the configured worker port, accepts a connection while the supervisor runs
// and no worker has started: the supervisor's reservation of the worker's listener is in place, and the launch is at or
// before its wait for the contested fence. The connection stays queued, unaccepted, until the case ends. It fails the
// case when the supervisor stops or a worker starts first, or when the reservation is not seen within ten seconds. The
// polling only finds the moment; each attempt is a connect that cannot disturb the supervisor's own bind.
func awaitFenceReservation(t *testing.T, s *ownedShim, worker string, starts *atomic.Int32) {
	t.Helper()
	const bound = 10 * time.Second
	deadline := time.Now().Add(bound)
	for {
		conn, err := fenceDial(t, worker)
		if err == nil {
			t.Cleanup(func() { _ = conn.Close() })
			if n := starts.Load(); n != 0 {
				t.Fatalf("%d worker processes were started while another holder kept the start fence; want none", n)
			}
			select {
			case <-s.done:
				t.Fatalf("the supervisor stopped before its stop or deadline with the worker port reserved: %v; stderr: %s", s.result, s.stderr)
			default:
			}
			return
		}
		select {
		case <-s.done:
			t.Fatalf("the supervisor stopped before it reserved the worker port %s: %v; stderr: %s", worker, s.result, s.stderr)
		case <-time.After(10 * time.Millisecond):
		}
		if n := starts.Load(); n != 0 {
			t.Fatalf("%d worker processes were started while another holder kept the start fence; want none", n)
		}
		if time.Now().After(deadline) {
			t.Fatalf("test infrastructure: the worker port %s did not accept a connection within %v of the launch (last: %v), so the launch's wait at the contested fence could not be established; nothing was judged; not a product failure", worker, bound, err)
		}
	}
}

// fenceReleaseBound is how long the ports may still be in use once Run returned. A correct supervisor closed its
// listeners before returning. A copy of a socket that a fork elsewhere in this test binary holds until its exec lasts
// moments, and the bound leaves room for that on a loaded venue.
const fenceReleaseBound = 2 * time.Second

// fencePort is a port the supervisor must have released, with the name the failure messages use for it.
type fencePort struct{ what, port string }

// requireFencePortsReleased checks that each of ports, in the given order, is bound by this test no later than
// deadline, which the caller anchors at Run's return. Only "address already in use" is retried, since a short-lived
// copy of the socket in a forked process gives exactly that; any other error fails at once. A conflict that lasts to
// the deadline fails, as the release was not observed, and a first successful bind that completes after the deadline
// is undecided and fails too. Neither failure decides between a reservation the supervisor kept and another holder of
// the port: the port lock excludes cooperating test processes only.
func requireFencePortsReleased(t *testing.T, deadline time.Time, ports []fencePort) {
	t.Helper()
	for _, p := range ports {
		requireFencePortReleased(t, deadline, p)
	}
}

// requireFencePortReleased is requireFencePortsReleased for one port.
func requireFencePortReleased(t *testing.T, deadline time.Time, p fencePort) {
	t.Helper()
	address := net.JoinHostPort("127.0.0.1", p.port)
	for {
		var cfg net.ListenConfig
		ln, err := cfg.Listen(t.Context(), "tcp4", address)
		observed := time.Now()
		if err == nil {
			_ = ln.Close()
			if observed.After(deadline) {
				t.Errorf("the %s port %s was first bound %v after the release deadline, %v after the supervisor returned: its release by the deadline was not observed; undecided", p.what, p.port, observed.Sub(deadline), fenceReleaseBound)
			}
			return
		}
		if !errors.Is(err, syscall.EADDRINUSE) {
			t.Errorf("bind the %s port %s after the supervisor returned: %v; want it released", p.what, p.port, err)
			return
		}
		if observed.After(deadline) {
			t.Errorf("the %s port %s was still in use %v after the supervisor returned (%v): its release was not observed; this does not tell a reservation the supervisor kept from another holder of the port", p.what, p.port, fenceReleaseBound, err)
			return
		}
		select {
		case <-t.Context().Done():
			t.Errorf("the %s port %s: the test ended before its release was observed", p.what, p.port)
			return
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// TestFailedPublicDrainStopsRetiredWorker checks a public drain whose delivery to the worker fails after its generation
// was retired: the worker's listener accepts the supervisor's drain connection and never reads it. The supervisor
// stops that worker by the immediate path, its parent's end of file, not before ten seconds after the retirement,
// which leave room for the relay's attempts and the worker's own drain exchange, and within a generous bound after
// them; it observes the exit and ends the reservation, so the port is free for another program. Admission is never
// reopened for the retired generation and the drain is not sent again: the worker's farewell counts only the request
// it served before the drain, and no drain request at all.
//
// It rejects a supervisor that stops the worker at once when the delivery fails, one that never stops it, one that
// relays to it again or resends the drain on a new connection, and one that keeps its reservation. The failed
// delivery is staged with the worker fixture's held accept, a listener that holds the next connection unread; no
// supervisor hook is used. The lower bound counts from the moment the public drain was sent, which precedes the
// retirement; the upper bound counts from the first refused request after it, which follows the retirement.
func TestFailedPublicDrainStopsRetiredWorker(t *testing.T) {
	tests := map[string]struct{}{
		"error: a public drain whose delivery fails stops the retired worker after ten seconds and never relays to it": {},
	}
	for name := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const (
				// recovery is the ruled time after the retirement before which the worker must not be stopped.
				recovery = 10 * time.Second
				// early is how far before recovery the worker must still be running, a margin for the retirement's
				// lag behind the moment the drain was sent.
				early = time.Second
				// late is the venue margin after recovery.
				late = 8 * time.Second
			)
			exits := make(chan int, 4)
			s := startOwnedShim(t, nil, withHooks(serveshim.Hooks{ExitObserved: func(pid int) {
				select {
				case exits <- pid:
				default:
				}
			}}))
			child := rulingServingChild(t, s)
			port := child.port
			child.command(t, "hold-accept", "armed")
			drained := make(chan error, 1)
			sentAt := time.Now()
			go func() {
				_, err := s.publicDrain(context.WithoutCancel(t.Context()))
				drained <- err
			}()
			t.Cleanup(func() { <-drained })
			child.command(t, "await-accept", "accept held")
			// The generation is retired before the drain is sent; the first refused request bounds it from above.
			if diff := gocmp.Diff(ownedRetryable, s.probe(t, rand.Text())); diff != "" {
				t.Errorf("request after the public drain (-want +got):\n%s", diff)
			}
			retiredBy := time.Now()
			farewell := child.farewell(t)
			goneAt := time.Now()
			if diff := gocmp.Diff("parent gone 0 1 0 0", farewell); diff != "" {
				t.Errorf("the retired worker's farewell (-want +got):\n%s", diff)
			}
			child.exited(t)
			if goneAt.Before(sentAt.Add(recovery - early)) {
				t.Errorf("the retired worker was stopped %v after the public drain was sent; want no stop before %v after its retirement", goneAt.Sub(sentAt), recovery)
			}
			if goneAt.After(retiredBy.Add(recovery + late)) {
				t.Errorf("the retired worker was stopped %v after its retirement was observed; want within %v", goneAt.Sub(retiredBy), recovery+late)
			}
			select {
			case pid := <-exits:
				if pid != child.pid {
					t.Errorf("the supervisor observed the exit of %d; want the retired worker %d", pid, child.pid)
				}
			case <-time.After(10 * time.Second):
				t.Error("the supervisor did not observe the retired worker's exit within 10s")
			}
			// The reservation ended: another program can take the port.
			foreign := awaitForeign(t, port, 5*time.Second, "after the retired worker was stopped")
			foreign.stop()
		})
	}
}
