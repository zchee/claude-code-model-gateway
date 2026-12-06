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

package cli_test

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/rogpeppe/go-internal/testscript"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// contractPortsTKey is the key of the contractPortsTState of a script run by TestCLIContractPortReservations.
type contractPortsTKey struct{}

// contractPortsTSeen is what a script saw of one port when it was chosen: the variable that carries it, whether it
// lies in the shared block, the state of its lock file in the test process's temporary directory, whether a connection
// to it is refused, and the label of an earlier port of the script with the same number.
type contractPortsTSeen struct {
	Label   string
	Var     string
	InBlock bool
	Lock    string
	Connect string
	Repeats string
}

// contractPortsTHeld is a port whose lock the script must still hold when its cleanup has finished.
type contractPortsTHeld struct {
	Label string
	Var   string
	Port  int
}

// contractPortsTState is what a script of TestCLIContractPortReservations recorded: every port it noted or checked, by
// number, and the ports it checked, for the check that runs after the script's cleanup.
type contractPortsTState struct {
	mu    sync.Mutex
	owner testing.TB
	seen  map[int]string
	held  []contractPortsTHeld
}

// contractPortsTLock reports the lock of port in the test process's temporary directory as "held", "free" or the
// error that kept it from being read.
func contractPortsTLock(port int) string {
	held, err := gatewaytest.PortLockHeld(os.TempDir(), port)
	switch {
	case err != nil:
		return err.Error()
	case held:
		return "held"
	default:
		return "free"
	}
}

// contractPortsTConnect reports what a connection to 127.0.0.1:port meets now: "refused" when nothing listens there,
// "accepted" when something does, or the error that ended the attempt.
func contractPortsTConnect(owner testing.TB, port int) string {
	d := net.Dialer{Timeout: 5 * time.Second}
	conn, err := d.DialContext(owner.Context(), "tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	switch {
	case err == nil:
		_ = conn.Close()
		return "accepted"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "refused"
	default:
		return err.Error()
	}
}

// contractPortsTFrom returns the port reservation state of the script.
func contractPortsTFrom(ts *testscript.TestScript) *contractPortsTState {
	cs, _ := ts.Value(contractPortsTKey{}).(*contractPortsTState)
	if cs == nil {
		ts.Fatalf("missing port reservation state")
	}
	return cs
}

// contractPortsTPort returns the port number in the script's variable name.
func contractPortsTPort(ts *testscript.TestScript, name string) int {
	port, err := strconv.Atoi(ts.Getenv(name))
	if err != nil {
		ts.Fatalf("%s=%q is not a port number: %v", name, ts.Getenv(name), err)
	}
	return port
}

// cmdContractPortsNote records the ports in the named variables under a label, so that a later check can tell a port
// that repeats one of them, without checking them.
func cmdContractPortsNote(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) < 2 {
		ts.Fatalf("usage: contract-ports-note <label> <VAR>...")
	}
	cs := contractPortsTFrom(ts)
	cs.mu.Lock()
	defer cs.mu.Unlock()
	for _, name := range args[1:] {
		port := contractPortsTPort(ts, name)
		if _, ok := cs.seen[port]; !ok {
			cs.seen[port] = args[0] + " " + name
		}
	}
}

// cmdContractPortsHeld checks the ports in the named variables as the script holds them now: each must lie in the
// shared block, its lock file in the test process's temporary directory must be held, nothing may listen on it, and it
// must not repeat a port the script noted or checked before. When they pass, it records them for the check after the
// cleanup.
func cmdContractPortsHeld(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) < 2 {
		ts.Fatalf("usage: contract-ports-held <label> <VAR>...")
	}
	cs := contractPortsTFrom(ts)
	cs.mu.Lock()
	defer cs.mu.Unlock()
	label := args[0]
	var got, want []contractPortsTSeen
	var held []contractPortsTHeld
	for _, name := range args[1:] {
		port := contractPortsTPort(ts, name)
		got = append(got, contractPortsTSeen{
			Label:   label,
			Var:     name,
			InBlock: gatewaytest.PortBlockFirst <= port && port <= gatewaytest.PortBlockLast,
			Lock:    contractPortsTLock(port),
			Connect: contractPortsTConnect(cs.owner, port),
			Repeats: cs.seen[port],
		})
		want = append(want, contractPortsTSeen{Label: label, Var: name, InBlock: true, Lock: "held", Connect: "refused"})
		if _, ok := cs.seen[port]; !ok {
			cs.seen[port] = label + " " + name
		}
		held = append(held, contractPortsTHeld{Label: label, Var: name, Port: port})
		ts.Logf("%s %s=%d", label, name, port)
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		ts.Fatalf("ports %s when chosen mismatch (-want +got):\n%s", label, diff)
	}
	cs.held = append(cs.held, held...)
}

// checkAfterCleanup reports, as a failure of the script's test, every checked port whose lock the script no longer
// holds once every function the script deferred has run.
func (cs *contractPortsTState) checkAfterCleanup() {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	type afterCleanup struct {
		Label string
		Var   string
		Lock  string
	}
	var got, want []afterCleanup
	for _, h := range cs.held {
		got = append(got, afterCleanup{Label: h.Label, Var: h.Var, Lock: contractPortsTLock(h.Port)})
		want = append(want, afterCleanup{Label: h.Label, Var: h.Var, Lock: "held"})
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		cs.owner.Errorf("ports after the script's cleanup mismatch (-want +got):\n%s", diff)
	}
}

// TestCLIContractPortReservations runs the contract scripts' own setup and shim commands and checks the ports they
// preselect, at setup and after reset-shim: each is a distinct number of the shared block whose lock file, in the test
// process's temporary directory that every package's process tests share, the script holds from when the number is
// chosen until its cleanup, the join of the mock shim included, has finished; and nothing listens on it when chosen.
// The check after the cleanup is deferred before the contract setup runs, so it runs after every function that setup
// and the script defer.
func TestCLIContractPortReservations(t *testing.T) {
	tests := map[string]struct {
		script string
	}{
		"success: setup reserves every preselected port until the cleanup has joined the shim that bound one": {
			script: `contract-ports-held setup CODEX_GATEWAY_PORT CODEX_GATEWAY_WORKER_PORT CODEX_GATEWAY_PROXY_PORT CODEX_GATEWAY_COMPAT_PORT
mock-shim healthy
`,
		},
		"success: reset-shim reserves a vacant port other than the stopped shim's until the cleanup": {
			script: `mock-shim healthy
contract-ports-note shim CODEX_GATEWAY_PORT
reset-shim
contract-ports-held reset CODEX_GATEWAY_PORT
`,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "ports.txtar"), []byte(tc.script), 0o600); err != nil {
				t.Fatal(err)
			}
			testscript.Run(t, testscript.Params{
				Dir:                dir,
				RequireUniqueNames: true,
				Setup: func(env *testscript.Env) error {
					owner, ok := env.T().(testing.TB)
					if !ok {
						return fmt.Errorf("test infrastructure: the script's test %T cannot report a failure", env.T())
					}
					cs := &contractPortsTState{owner: owner, seen: map[int]string{}}
					env.Values[contractPortsTKey{}] = cs
					env.Defer(cs.checkAfterCleanup)
					return setupContractEnv(env)
				},
				Cmds: map[string]func(*testscript.TestScript, bool, []string){
					"mock-shim":           cmdMockShim,
					"reset-shim":          cmdResetShim,
					"contract-ports-note": cmdContractPortsNote,
					"contract-ports-held": cmdContractPortsHeld,
				},
			})
		})
	}
}
