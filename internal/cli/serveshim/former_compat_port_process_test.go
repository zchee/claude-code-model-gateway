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
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"net/netip"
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
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// Process ownership in these tests. No test code signals or probes a process by its number. No test connects to the
// former compatibility port, and the one request a row sends goes to the public port the row reserved for its
// supervisor, while the row holds a validated duplicate of that port's listening socket of this process. The one kind of process a row starts is the stand-in worker:
// this test binary, run through the row's own launcher script (which only execs it) by the supervisor under test.
// The supervisor alone starts it, may signal it, through its own process handle, and reaps it. The stand-in arms its
// own exit timer, fcpTStandInLife, as the first statement of its own code, before it adopts anything; before that it
// runs the venue guard, which bounds itself. It also ends when its supervisor's liveness pipe closes and when the
// row's cleanup closes its control connection, which the cleanup does before it waits for the supervisor.

const (
	// fcpTControlKey names the Unix socket through which a row drives its stand-in worker. It is set only in the
	// environment of a supervisor these tests start.
	fcpTControlKey = "FORMER_COMPAT_PORT_FIXTURE_CONTROL"
	// fcpTStandInLife is the stand-in worker's lifetime, counted from the start of its own code: its exit timer ends
	// it then, whatever it is doing and whether or not its supervisor is alive.
	fcpTStandInLife = 60 * time.Second
	// fcpTStandInExpired is the stand-in's exit status when its exit timer ended it.
	fcpTStandInExpired = 86
	// fcpTRunJoinBound is hang protection for the cleanup's wait for Run after its cancellation; it is no evidence
	// about the product.
	fcpTRunJoinBound = 30 * time.Second
)

// fcpTDescriptorLimit is the number of descriptor numbers an observation probes: those below the process's descriptor
// limit, capped at 65,536 as openDescriptors caps them. A new descriptor takes the lowest free number, so the cap
// covers every descriptor while fewer than 65,536 are open.
func fcpTDescriptorLimit() int {
	limit := 1 << 16
	var rl unix.Rlimit
	if unix.Getrlimit(unix.RLIMIT_NOFILE, &rl) == nil && rl.Cur < uint64(limit) {
		limit = int(rl.Cur)
	}
	return limit
}

// fcpTEndpoint returns the local address of fd when fd is an IPv4 or IPv6 stream socket. ok is false, with no error,
// for a number that is not open or not a socket, for any other kind of socket, and for a TCP socket whose protocol
// control block is gone, which macOS answers with EINVAL or ECONNRESET (xnu bsd/netinet/in_pcb.c in_getsockaddr):
// none of these can be a listener. Any other failure is returned, since it decides nothing.
func fcpTEndpoint(fd int) (local netip.AddrPort, ok bool, err error) {
	gone := func(err error) bool { return errors.Is(err, unix.EBADF) || errors.Is(err, unix.ENOTSOCK) }
	kind, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_TYPE)
	switch {
	case gone(err):
		return netip.AddrPort{}, false, nil
	case err != nil:
		return netip.AddrPort{}, false, fmt.Errorf("type of descriptor %d: %w", fd, err)
	case kind != unix.SOCK_STREAM:
		return netip.AddrPort{}, false, nil
	}
	sa, err := unix.Getsockname(fd)
	switch {
	case gone(err), errors.Is(err, unix.EINVAL), errors.Is(err, unix.ECONNRESET):
		return netip.AddrPort{}, false, nil
	case err != nil:
		return netip.AddrPort{}, false, fmt.Errorf("address of descriptor %d: %w", fd, err)
	}
	switch a := sa.(type) {
	case *unix.SockaddrInet4:
		return netip.AddrPortFrom(netip.AddrFrom4(a.Addr), uint16(a.Port)), true, nil
	case *unix.SockaddrInet6:
		return netip.AddrPortFrom(netip.AddrFrom16(a.Addr), uint16(a.Port)), true, nil
	}
	return netip.AddrPort{}, false, nil
}

// fcpTListening reports whether the socket fd listens. known is false where the system does not report it: macOS
// does not implement SO_ACCEPTCONN and fails it with ENOPROTOOPT (xnu tests/sockopt_sol_socket.c, as
// internal/workerlink/listenstate_other.go records). gone is true for a number closed since it was probed.
func fcpTListening(fd int) (listening, known, gone bool, err error) {
	v, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_ACCEPTCONN)
	switch {
	case errors.Is(err, unix.EBADF), errors.Is(err, unix.ENOTSOCK):
		return false, true, true, nil
	case errors.Is(err, unix.ENOPROTOOPT):
		return false, false, false, nil
	case err != nil:
		return false, true, false, fmt.Errorf("listening state of descriptor %d: %w", fd, err)
	}
	return v != 0, true, false, nil
}

// fcpTPortState is what an observation found among this process's sockets bound to one port: the distinct local
// addresses bound to it, those that listen, and those whose listening state the system does not report.
type fcpTPortState struct {
	Bound     []string
	Listening []string
	Unknown   []string
}

// fcpTObservePort lists the distinct local addresses of this process's IPv4 and IPv6 stream sockets bound to port, on
// any address, and which of them listen. It probes descriptor numbers without opening anything and asks each socket
// only about itself; it connects to nothing. The supervisor under test runs in this process, so a socket it binds is
// one of them. A socket bound to the port proves nothing by itself; no socket bound to it proves that nothing of this
// process listens there.
func fcpTObservePort(port int) (fcpTPortState, error) {
	bound, listening, unknown := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for fd := range fcpTDescriptorLimit() {
		local, ok, err := fcpTEndpoint(fd)
		if err != nil {
			return fcpTPortState{}, err
		}
		if !ok || int(local.Port()) != port {
			continue
		}
		on, known, gone, err := fcpTListening(fd)
		switch {
		case err != nil:
			return fcpTPortState{}, err
		case gone:
			continue
		}
		address := local.String()
		bound[address] = true
		switch {
		case !known:
			unknown[address] = true
		case on:
			listening[address] = true
		}
	}
	sorted := func(set map[string]bool) []string {
		if len(set) == 0 {
			return nil
		}
		return slices.Sorted(maps.Keys(set))
	}
	return fcpTPortState{Bound: sorted(bound), Listening: sorted(listening), Unknown: sorted(unknown)}, nil
}

// fcpTControls binds, in a temporary environment of the row's own, fixture listeners on freshly allocated ports, one
// on the IPv4 loopback address and, where this system has it, one on the IPv6 loopback address. They are held for
// the whole row and never accept, so that every silence observation is calibrated at the moment it is made.
func fcpTControls(t *testing.T) []net.Listener {
	t.Helper()
	env := gatewaytest.NewEnv(t.TempDir(), nil, nil, nil)
	var lc net.ListenConfig
	v4, err := env.Listen(t.Context(), "tcp4", "127.0.0.1:0", lc.Listen)
	if err != nil {
		t.Fatalf("test infrastructure: bind the IPv4 control listener: %v", err)
	}
	t.Cleanup(func() { _ = v4.Close() })
	controls := []net.Listener{v4}
	v6, err := env.Listen(t.Context(), "tcp6", "[::1]:0", lc.Listen)
	switch {
	case err == nil:
		t.Cleanup(func() { _ = v6.Close() })
		controls = append(controls, v6)
	case errors.Is(err, unix.EADDRNOTAVAIL), errors.Is(err, unix.EAFNOSUPPORT):
		t.Logf("the IPv6 path of the observation is not calibrated on this system: %v", err)
	default:
		t.Fatalf("test infrastructure: bind the IPv6 control listener: %v", err)
	}
	return controls
}

// fcpTCheckControls fails the test unless the observation finds each control listener's own address on its port:
// bound, and listening, or with a listening state the system does not report, which is logged. Other addresses on
// the same port number are not the control's business: the IPv4 and IPv6 controls can legally get the same number.
func fcpTCheckControls(t *testing.T, controls []net.Listener, when string) {
	t.Helper()
	for _, ln := range controls {
		addr := ln.Addr().(*net.TCPAddr).AddrPort()
		address := netip.AddrPortFrom(addr.Addr().Unmap(), addr.Port()).String()
		got, err := fcpTObservePort(int(addr.Port()))
		if err != nil {
			t.Errorf("control %s %s: %v", address, when, err)
			continue
		}
		type seen struct{ Bound, Listening, Unknown bool }
		observed := seen{Bound: slices.Contains(got.Bound, address), Listening: slices.Contains(got.Listening, address), Unknown: slices.Contains(got.Unknown, address)}
		want := seen{Bound: true, Listening: true}
		if observed.Unknown {
			t.Logf("control %s %s: this system does not report whether it listens; only its binding is calibrated", address, when)
			want = seen{Bound: true, Unknown: true}
		}
		if diff := gocmp.Diff(want, observed); diff != "" {
			t.Errorf("control %s %s: the observation of the row's own fixture listener, among %+v (-want +got):\n%s", address, when, got, diff)
		}
	}
}

// fcpTCheckSilent fails the test when a socket of this process, the supervisor's, listens on port on any address, or
// when the observation fails. A socket bound to the port whose listening state this system does not report leaves the
// point undecided, which is logged; it is never taken for silence. The controls are checked at the same moment.
func fcpTCheckSilent(t *testing.T, port int, controls []net.Listener, when string) {
	t.Helper()
	fcpTCheckControls(t, controls, when)
	got, err := fcpTObservePort(port)
	switch {
	case err != nil:
		t.Errorf("observing the former compatibility port %d %s: %v; an observation that fails decides nothing", port, when, err)
	case len(got.Listening) != 0:
		t.Errorf("listeners on the former compatibility port %d %s: %v; want none: with no hosts block nothing may accept a connection there", port, when, got.Listening)
	case len(got.Unknown) != 0:
		t.Logf("not decided on this system: sockets bound to the former compatibility port %d %s (%v), whose listening state it does not report", port, when, got.Unknown)
	}
}

// fcpTHoldEndpoint finds this process's socket that listens on want, duplicates it close-on-exec and validates the
// duplicate, not the descriptor number, which could have been closed and reused since it was probed. While the
// duplicate is held the socket stays open and bound, so no other socket can take that address, unless the socket
// allows sharing it with SO_REUSEPORT, which is checked on the duplicate too. release closes the duplicate. undecided
// is set, with nothing held, where the system does not report whether a socket listens, or where the socket allows
// sharing or its sharing option cannot be read. The test fails when no socket of this process listens on want.
func fcpTHoldEndpoint(t *testing.T, want netip.AddrPort) (release func(), undecided string) {
	t.Helper()
	for fd := range fcpTDescriptorLimit() {
		local, ok, err := fcpTEndpoint(fd)
		if err != nil {
			t.Fatalf("observing the descriptors that could hold %s: %v; no request is sent", want, err)
		}
		if !ok || local != want {
			continue
		}
		dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
		if errors.Is(err, unix.EBADF) {
			continue
		}
		if err != nil {
			t.Fatalf("duplicate descriptor %d: %v; no request is sent", fd, err)
		}
		local, ok, err = fcpTEndpoint(dup)
		if err != nil || !ok || local != want {
			_ = unix.Close(dup)
			if err != nil {
				t.Fatalf("validate the duplicate of descriptor %d: %v; no request is sent", fd, err)
			}
			continue
		}
		listening, known, _, err := fcpTListening(dup)
		switch {
		case err != nil:
			_ = unix.Close(dup)
			t.Fatalf("validate the duplicate of descriptor %d: %v; no request is sent", fd, err)
		case !known:
			_ = unix.Close(dup)
			return nil, "this system does not report whether a socket listens"
		case !listening:
			_ = unix.Close(dup)
			continue
		}
		// A listener that allows SO_REUSEPORT can share its address with another listener of the same user while the
		// duplicate is held, so the address would not identify it.
		shared, err := unix.GetsockoptInt(dup, unix.SOL_SOCKET, unix.SO_REUSEPORT)
		switch {
		case err != nil:
			_ = unix.Close(dup)
			return nil, fmt.Sprintf("whether the listener allows SO_REUSEPORT cannot be read (%v)", err)
		case shared != 0:
			_ = unix.Close(dup)
			return nil, "the listener allows another listener to share its address with SO_REUSEPORT"
		}
		return func() { _ = unix.Close(dup) }, ""
	}
	t.Fatalf("no socket of this process listens on %s; no request is sent", want)
	return nil, ""
}

// fcpTHostsFile returns the path of a hosts file in a directory of the test's own, holding content, or absent when
// content is empty, which it proves.
func fcpTHostsFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "hosts")
	if content != "" {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatalf("test infrastructure: write the hosts file: %v", err)
		}
		return path
	}
	if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("test infrastructure: the hosts file %s must be absent; inspecting it gave %v", path, err)
	}
	return path
}

// fcpTGetModels sends the primary GET /v1/models, as a client of the gateway does, without the control token, to the
// public port the row reserved for its supervisor, and returns the status. It sends nothing, and fails the test, when
// the supervisor printed any other endpoint; and it sends only while it holds a validated duplicate of that endpoint's
// listening socket of this process, which must not allow sharing its address. sent is false, with the point logged as
// undecided, where that cannot be established.
func fcpTGetModels(t *testing.T, s *ownedShim, public int) (status int, sent bool) {
	t.Helper()
	want := netip.AddrPortFrom(netip.AddrFrom4([4]byte{127, 0, 0, 1}), uint16(public))
	if s.public != want.String() {
		t.Fatalf("the supervisor printed the endpoint %s; want the public port the row reserved for it, %s; no request is sent", s.public, want)
	}
	release, undecided := fcpTHoldEndpoint(t, want)
	if undecided != "" {
		t.Logf("not decided: %s, so %s cannot be shown to be this row's own listener; no request is sent", undecided, want)
		return 0, false
	}
	defer release()
	// Hang protection only.
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+want.String()+"/v1/models", nil)
	if err != nil {
		t.Fatal(err)
	}
	transport := &http.Transport{DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	resp, err := transport.RoundTrip(req)
	if err != nil {
		t.Fatalf("GET /v1/models on the public listener %s: %v; stderr: %s", want, err, s.stderr)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, true
}

// fcpTStandIn is the stand-in worker's own code. Its first statement arms its exit timer; it then serves its
// supervisor as the owned eligibility worker does, driven by the row through control.
func fcpTStandIn(t *testing.T, control string) {
	time.AfterFunc(fcpTStandInLife, func() { os.Exit(fcpTStandInExpired) })
	// Only a process the test guard covers serves as a stand-in, as the package's own fixture dispatch requires.
	if os.Getenv("MODEL_GATEWAY_TEST_SANDBOX") == "" {
		t.Fatalf("%s is set without the test sandbox marker; this process is no stand-in of a guarded supervisor", fcpTControlKey)
	}
	if err := ownedEligibilityChild(t.Context(), control); err != nil {
		t.Fatal(err)
	}
}

// fcpTStartShim runs serveshim.Run in this process with the given settings over a gatewaytest environment, with a
// fixture control token, and with the stand-in worker, started through a launcher script of the row's own. The
// cleanup cancels Run, closes every control connection, so that every stand-in ends, and then waits for Run within
// fcpTRunJoinBound.
func fcpTStartShim(t *testing.T, env map[string]string) *ownedShim {
	t.Helper()
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(home, "state")
	if err := os.MkdirAll(state, 0o700); err != nil {
		t.Fatal(err)
	}
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatal(err)
	}
	token := hex.EncodeToString(raw[:])
	if err := os.WriteFile(filepath.Join(state, "control-token"), []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// sun_path is short; the test's temporary directory can exceed it.
	sockDir, err := os.MkdirTemp("", "mg-fcp-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(sockDir); err != nil {
			t.Error(err)
		}
	})
	controlPath := filepath.Join(sockDir, "c.sock")
	var lc net.ListenConfig
	control, err := lc.Listen(t.Context(), "unix", controlPath)
	if err != nil {
		t.Fatal(err)
	}
	var accepted sync.WaitGroup
	// Registered at once, so that the control listener and its accept loop end however the setup below ends.
	t.Cleanup(func() {
		_ = control.Close()
		accepted.Wait()
	})
	s := &ownedShim{state: state, token: token, ready: make(chan int, 1), done: make(chan struct{}), stderr: new(ownedBuffer), children: make(chan *ownedChild, 8)}
	var connsMu sync.Mutex
	var conns []net.Conn
	connsClosed := false
	stopping := make(chan struct{})
	accepted.Go(func() {
		for {
			conn, err := control.Accept()
			if err != nil {
				return
			}
			connsMu.Lock()
			if connsClosed {
				connsMu.Unlock()
				_ = conn.Close()
				return
			}
			conns = append(conns, conn)
			connsMu.Unlock()
			_ = conn.SetDeadline(time.Now().Add(40 * time.Second))
			lines := bufio.NewScanner(conn)
			if !lines.Scan() {
				continue
			}
			v, ok := strings.CutPrefix(lines.Text(), "hello ")
			pid, err := strconv.Atoi(v)
			if !ok || err != nil {
				continue
			}
			c := &ownedChild{pid: pid, conn: conn, lines: lines}
			if lines.Scan() {
				line := lines.Text()
				if v, ok := strings.CutPrefix(line, "inherited "); ok {
					port, gen, _ := strings.Cut(v, " ")
					c.port, _ = strconv.Atoi(port)
					c.generation = gen
				} else {
					c.refusal = line
				}
			} else {
				c.refusal = "the child ended before it published what it adopted"
				c.unpublished = true
			}
			select {
			case s.children <- c:
			case <-stopping:
				return
			}
		}
	})

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if strings.ContainsRune(exe, '\'') {
		t.Fatalf("test executable path %q cannot be quoted for the launcher script", exe)
	}
	launcher := filepath.Join(home, "worker-launcher")
	script := "#!/bin/sh\nexec '" + exe + "' -test.run='^TestFormerCompatibilityPortSilent$' -test.timeout=2m\n"
	if err := os.WriteFile(launcher, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}

	overrides := map[string]string{"MODEL_GATEWAY_STATE_DIR": state}
	maps.Copy(overrides, env)
	fixture := gatewaytest.NewEnv(home, nil, map[string]string{fcpTControlKey: controlPath}, overrides)
	entries := make([]string, 0, len(fixture))
	for k, v := range fixture {
		entries = append(entries, k+"="+v)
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
		s.result = serveshim.Run(ctx, serveshim.Options{
			Environment: entries, Home: func() (string, error) { return home, nil }, Executable: launcher,
			Version: fixtureVersion, Stdout: pw, Stderr: s.stderr,
		})
		s.doneAt = time.Now()
		_ = pw.Close()
	}()
	t.Cleanup(func() {
		cancel()
		// No new stand-in is handed over, and every stand-in's control connection is closed, which ends it whatever
		// Run does with it.
		close(stopping)
		_ = control.Close()
		connsMu.Lock()
		connsClosed = true
		for _, c := range conns {
			_ = c.Close()
		}
		connsMu.Unlock()
		accepted.Wait()
		timer := time.NewTimer(fcpTRunJoinBound)
		defer timer.Stop()
		select {
		case <-s.done:
		case <-timer.C:
			select {
			case <-s.done:
			default:
				t.Errorf("Run did not return within %v of its cancellation; stderr: %s", fcpTRunJoinBound, s.stderr)
				return
			}
		}
		watched.Wait()
		if watchErr != nil {
			t.Errorf("read the supervisor's stdout: %v", watchErr)
		}
	})
	return s
}

// TestFormerCompatibilityPortSilent checks that a supervisor given a known nonzero CODEX_GATEWAY_COMPAT_PORT, with no
// hosts block, has no listener on that port, on any address: none once its worker reported, and none once a GET
// /v1/models was answered 200. The port is one the test reserved for this run and left unbound, so that a supervisor
// whose bind of it would fail cannot pass by failing quietly. The observation lists this process's own sockets, the
// supervisor's, and connects to nothing; fixture listeners the row holds on freshly allocated ports calibrate it at
// each moment. The supervisor's public port is reserved by the row too, so that the request reaches this row's
// supervisor and no other listener.
//
// These rows are not the gate that checks a fixture with the Node-managed hosts block; no row maps api.anthropic.com.
func TestFormerCompatibilityPortSilent(t *testing.T) {
	if control := os.Getenv(fcpTControlKey); control != "" {
		// This process is a stand-in worker a supervisor under test started, not the test itself.
		fcpTStandIn(t, control)
		return
	}
	t.Parallel()
	tests := map[string]struct {
		// hosts is the content of the hosts file the supervisor is pointed at; empty leaves the file absent.
		hosts string
	}{
		// Catches a supervisor that still opens the former compatibility listener on that port.
		"success: no hosts file": {},
		// Catches a supervisor that opens the listener whenever its hosts file maps any name to a loopback address.
		"success: a hosts file without the managed block": {hosts: "127.0.0.1 localhost\n::1 localhost\n"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			hosts := fcpTHostsFile(t, tc.hosts)
			// Reserved before the supervisor starts, so that the numbers stay this row's until the supervisor is gone.
			compat, public := configuredPort(t), configuredPort(t)
			controls := fcpTControls(t)
			s := fcpTStartShim(t, map[string]string{"CODEX_GATEWAY_COMPAT_PORT": strconv.Itoa(compat), "CODEX_GATEWAY_PORT": strconv.Itoa(public), "CODEX_GATEWAY_HOSTS_FILE": hosts})
			s.awaitReady(t)
			// The worker reports before anything is observed, so that no observation runs within its report deadline.
			child := s.nextChild(t)
			child.command(t, "serve", "serving")
			child.command(t, "report", "reported")
			fcpTCheckSilent(t, compat, controls, "once the worker reported")

			status, sent := fcpTGetModels(t, s, public)
			if sent {
				if diff := gocmp.Diff(http.StatusOK, status); diff != "" {
					t.Fatalf("GET /v1/models once the worker reported (-want +got):\n%s", diff)
				}
				// Catches a supervisor that opens the listener only once a request is relayed.
				fcpTCheckSilent(t, compat, controls, "once a GET /v1/models was answered")
			}
			s.cancel()
			joinRun(t, s)
		})
	}
}

// TestFormerCompatibilityPortPrimaryModels checks that while another program holds the port named by
// CODEX_GATEWAY_COMPAT_PORT, a known nonzero port the test reserved for this run, the supervisor starts and the
// primary GET /v1/models on its public listener, on a port the row reserved too, answers 200. The holder answers
// every request with its own 421, so a request that reached it is not mistaken for the worker's answer.
func TestFormerCompatibilityPortPrimaryModels(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		want int
	}{
		// Catches a supervisor that binds the former compatibility port and stops, or never becomes ready, when another
		// program holds it, and one that sends the primary request to that port's holder.
		"success: the primary listener serves while another program holds the former compatibility port": {want: http.StatusOK},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			hosts := fcpTHostsFile(t, "")
			compat, public := configuredPort(t), configuredPort(t)
			holder := mustBindForeign(t, compat, false)
			s := fcpTStartShim(t, map[string]string{"CODEX_GATEWAY_COMPAT_PORT": strconv.Itoa(compat), "CODEX_GATEWAY_PORT": strconv.Itoa(public), "CODEX_GATEWAY_HOSTS_FILE": hosts})
			s.awaitReady(t)
			child := s.nextChild(t)
			child.command(t, "serve", "serving")
			child.command(t, "report", "reported")
			status, sent := fcpTGetModels(t, s, public)
			if sent {
				if diff := gocmp.Diff(tc.want, status); diff != "" {
					t.Errorf("primary GET /v1/models while port %d is held by another program (-want +got):\n%s", compat, diff)
				}
			}
			s.cancel()
			joinRun(t, s)
			holder.stop()
			t.Logf("what reached the former compatibility port's holder: %+v", holder.traffic(s.token))
		})
	}
}
