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

package cli_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/cli"
	"github.com/zchee/claude-code-model-gateway/internal/cli/version"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// What this fixture's own code does with processes: it signals nothing and addresses nothing to a process number. It
// compares numbers it read from the kernel's process table, and the pid of the launcher's own handle, with numbers in
// the row process's report. procinfo's process table, which it reads, is landed code; on Darwin that reader may call
// kill(pid, 0) on an entry that vanished while the table was read.
//
// The processes are:
//   - the row process: this test binary as a gatewaytest helper, started, bounded (cliWTRowLimit) and reaped by the
//     gatewaytest launcher alone. It runs serve-shim in its own process through cli.RunProcess, so a unit that never
//     returns dies with it; it also ends itself cliWTRowLife after its own code starts;
//   - the worker: '<test binary> serve-worker', started by the supervisor inside the row process, stopped by it
//     through the liveness pipe (then only through its own exec.Cmd handle) and reaped by it. When the row process
//     ends for any reason, the liveness pipe's write end closes and the worker exits;
//   - whatever the worker starts: the venue guard's bounded system queries, and the readiness check's
//     <state>/bin/claude-code-proxy, which does not exist in the sandbox and so never starts.
//
// The witness is a pipe the test creates; it needs no path. Its write end reaches the row process as an inherited
// descriptor, which the row process moves to cliWTWitnessPark or above without close-on-exec before it calls the unit,
// so every process the row process starts, and every process those start, inherits it. Go's child side of a start
// moves descriptors only onto numbers just above the highest one it hands over, far below cliWTWitnessPark, so no
// start in the row can drop it. Nothing can acquire the witness except by inheriting it from a holder. After the
// launcher has reaped the row process the test closes its own write end, which closes admission, and drains the read
// end. Only a confirmed end of input releases the sandbox and the launcher's helper directory; a timeout or a read
// error fails the test and keeps both. The launcher registers its removal of the helper directory through a
// fixture-local wrapper of the test that holds it until the end of input is confirmed. A kept sandbox is no proof
// that nothing runs: a holder of the witness may still be alive, and nothing here acts on any process.

const (
	// cliWTRowHelper is the fixture helper that runs serve-shim in the row process.
	cliWTRowHelper = "cli-serve-shim-row"
	// cliWTWorkerKey is the dedicated key under which this package's TestMain hands the serve-worker command line to
	// the production command. Only the environment the row process gives serve-shim carries it.
	cliWTWorkerKey = "CLI_REAL_SERVE_WORKER"
	// cliWTSupervisorRetries is the retry count the supervisor's environment carries; only the guarded serve-worker
	// dispatch replaces it with cliWTWorkerRetries.
	cliWTSupervisorRetries = 3
	// cliWTFixtureStop is the fixture channel's shutdown message.
	cliWTFixtureStop = "{\"type\":\"fixture-shutdown\"}\n"
	// cliWTReadyPrefix starts the supervisor's readiness line; the public port follows it.
	cliWTReadyPrefix = "model-gateway shim supervisor listening on 127.0.0.1:"
	// cliWTResultPrefix starts the one line on which the row process reports what it observed.
	cliWTResultPrefix = "cli-serve-shim-row-result "
	// cliWTWitnessFD and cliWTStateFD are the descriptors the launcher hands the row process after the checked working
	// directory at 3: the witness's write end and the state directory the test created.
	cliWTWitnessFD = 4
	cliWTStateFD   = 5
	// cliWTWitnessPark is the lowest descriptor the row process moves the witness to.
	cliWTWitnessPark = 2048
	// cliWTDescriptorFloor is the soft descriptor limit the row process needs: the parked descriptors lie just above
	// cliWTWitnessPark. Go raises the soft limit to the hard one at startup; a lower limit is reported as a setup
	// failure naming this prerequisite.
	cliWTDescriptorFloor = cliWTWitnessPark + 64
	// cliWTScanLimit bounds the descriptors the row process inspects for its public listener; duplicates are taken
	// at or above it, so the scan never meets its own duplicates. A listener at or above it is reported as a setup
	// failure naming this prerequisite.
	cliWTScanLimit = 512
	// cliWTRecordLimit, cliWTJournalLimit and cliWTHealthLimit bound reads: a pid record holds a few hundred bytes,
	// the journal at most 200 lines, and the relay bounds the worker's health document at 1 MiB.
	cliWTRecordLimit  = 64 << 10
	cliWTJournalLimit = 1 << 20
	cliWTHealthLimit  = 1 << 20
	// The row process's budgets, counted from its own code's start: the readiness line and the first relayed answer,
	// each observation, and the stop, which leaves room for the supervisor's full escalation (three waits of 3 s).
	// Together they are less than cliWTRowLife, which is less than cliWTRowLimit.
	cliWTStartBound    = 10 * time.Second
	cliWTObserveBudget = 2 * time.Second
	cliWTStopBound     = 12 * time.Second
	cliWTRowLife       = 28 * time.Second
	cliWTRowLimit      = 30 * time.Second
	// cliWTContainLimit bounds the test's wait for end of input on the witness after admission closed.
	cliWTContainLimit = 20 * time.Second
)

// cliWTProcess is one row of the process table.
type cliWTProcess struct {
	PID        int      `json:"pid"`
	ParentPID  int      `json:"parentPid"`
	Argv       []string `json:"argv"`
	StartToken string   `json:"startToken"`
}

// cliWTImageSender is one image message: the sender the kernel named and whether the descriptor it carried is the row
// process's own executable.
type cliWTImageSender struct {
	PID       int  `json:"pid"`
	SameImage bool `json:"sameImage"`
}

// cliWTEvent is one lifecycle journal entry, with the fields the stop is judged by.
type cliWTEvent struct {
	Event     string  `json:"event"`
	Component string  `json:"component"`
	PID       int     `json:"pid"`
	Signal    *string `json:"signal"`
	Child     struct {
		Component string `json:"component"`
		PID       int    `json:"pid"`
	} `json:"child"`
	ExitCode *int `json:"exitCode"`
}

// cliWTResult is what the row process observed: its own identity, the ownership of the printed port, the relayed
// answer, the process table, the image messages and both pid records while the worker served, then the exit status,
// stderr and journal after the stop. Setup names a failure that ended the observation early.
type cliWTResult struct {
	Self          int                `json:"self"`
	Setup         string             `json:"setup,omitzero"`
	PortOwned     bool               `json:"portOwned"`
	PortErr       string             `json:"portErr,omitzero"`
	Health        map[string]any     `json:"health"`
	HealthErr     string             `json:"healthErr,omitzero"`
	SelfToken     string             `json:"selfToken"`
	SelfInTable   bool               `json:"selfInTable"`
	Children      []cliWTProcess     `json:"children"`
	TableErr      string             `json:"tableErr,omitzero"`
	TableRows     int                `json:"tableRows"`
	TableNoArgv   int                `json:"tableNoArgv"`
	ImageObserved bool               `json:"imageObserved"`
	ImageSenders  []cliWTImageSender `json:"imageSenders"`
	ImageErr      string             `json:"imageErr,omitzero"`
	Guardian      procinfo.Record    `json:"guardian"`
	GuardianErr   string             `json:"guardianErr,omitzero"`
	Worker        procinfo.Record    `json:"worker"`
	WorkerErr     string             `json:"workerErr,omitzero"`
	Status        int                `json:"status"`
	Stderr        string             `json:"stderr"`
	Journal       []cliWTEvent       `json:"journal"`
	JournalErr    string             `json:"journalErr,omitzero"`
}

// TestGatewayFixtureHelper is this package's one gatewaytest helper entry; later helpers of the package join its map.
func TestGatewayFixtureHelper(t *testing.T) {
	gatewaytest.DispatchHelper(t, map[string]gatewaytest.HelperFunc{
		cliWTRowHelper: cliWTRowProcess,

		cliPLInheritorHelper: cliPLInheritorChild,
		cliPLCommandHelper:   cliPLCommandChild,

		cli.MigrateInstallLockTakerHelper: cli.MigrateInstallLockTakerChild,
	})
}

// TestServeShimRunsServeWorker runs the real serve-shim command through cli.RunProcess in a row process, with the
// test binary as the worker executable. The supervisor starts '<test binary> serve-worker', which this package's
// TestMain hands to the production serve-worker command only behind the venue check, the sandbox guard and the
// dedicated key. The row process dials only a port whose listener it holds itself; one request relayed through it is
// answered by that production worker; the pid records name the row process and the child, each with the start token
// the kernel reports for it; and the fixture channel's shutdown stops both in order.
//
// The child is identified in the kernel's process table, never by a number the unit under test wrote or a process
// reported about itself: it is the one process whose parent is the row process and whose arguments are serve-worker.
func TestServeShimRunsServeWorker(t *testing.T) {
	run := cliWTLaunchRow(t)

	tests := map[string]struct {
		check func(t *testing.T, run cliWTResult)
	}{
		// Catches a supervisor whose readiness line names a port it does not listen on: the row process would
		// otherwise send its request to whatever listens there.
		"success: the readiness line names a listener the supervisor's process holds": {
			check: func(t *testing.T, run cliWTResult) {
				if !run.PortOwned {
					t.Errorf("the printed port is not a listening socket of the row process: %s", run.PortErr)
				}
			},
		},
		// Catches a worker that is not the production serve-worker: the counting fixture of the serveshim tests, or any
		// stand-in that speaks the descriptor protocol, answers health without these members.
		"success: the relayed health answer carries the production worker's codexReadiness and activeRequests": {
			check: func(t *testing.T, run cliWTResult) {
				health := cliWTHealth(t, run)
				if _, ok := health["codexReadiness"].(map[string]any); !ok {
					t.Errorf("the relayed health answer has no codexReadiness object: %s", cliWTBounded(fmt.Sprint(health)))
				}
				active, ok := health["activeRequests"].(float64)
				if !ok || active < 0 || active != math.Trunc(active) {
					t.Errorf("the relayed health answer has no activeRequests count: %s", cliWTBounded(fmt.Sprint(health)))
				}
			},
		},
		// Catches a supervisor that answers health itself instead of relaying the worker's document, even one that
		// reports its own configuration: only the guarded serve-worker dispatch gives this retry count.
		"success: the relayed health answer comes from the guarded serve-worker": {
			check: func(t *testing.T, run cliWTResult) {
				compaction, _ := cliWTHealth(t, run)["compaction"].(map[string]any)
				if diff := gocmp.Diff(any(float64(cliWTWorkerRetries)), compaction["retries"]); diff != "" {
					t.Errorf("compaction.retries of the relayed health answer (-guarded worker's setting +answer): %s", cliWTBounded(diff))
				}
			},
		},
		// Catches a relay that names another process as the supervisor.
		"success: the relayed health answer names the row process as its supervisor": {
			check: func(t *testing.T, run cliWTResult) {
				if diff := gocmp.Diff(any(float64(run.Self)), cliWTHealth(t, run)["supervisorPid"]); diff != "" {
					t.Errorf("supervisorPid of the relayed health answer (-row process +answer): %s", cliWTBounded(diff))
				}
			},
		},
		// Catches a supervisor that starts its worker with other arguments or through an intermediate process.
		"success: exactly one child of the row process runs serve-worker": {
			check: func(t *testing.T, run cliWTResult) {
				if run.TableErr != "" {
					t.Fatalf("inconclusive: the process table could not be read: %s", run.TableErr)
				}
				workers := cliWTWorkers(run)
				if len(workers) != 1 {
					t.Errorf("children of the row process with the arguments [serve-worker]: %d, want 1; %s", len(workers), cliWTDescribeTable(run))
				}
			},
		},
		// Catches a supervisor that starts another executable image with the same arguments, such as a copy of the
		// test binary. Linux only: the worker sends a descriptor for its own /proc/self/exe and the kernel names the
		// sender; elsewhere the point is not decided.
		"success: the serve-worker child runs the test binary's own image": {
			check: func(t *testing.T, run cliWTResult) {
				if !run.ImageObserved {
					t.Log("not decided on this system: the worker's executable image is observed on Linux only")
					return
				}
				if run.ImageErr != "" {
					t.Fatalf("image messages: %s", run.ImageErr)
				}
				child := cliWTChild(t, run)
				var mine []cliWTImageSender
				for _, s := range run.ImageSenders {
					if s.PID == child.PID {
						mine = append(mine, s)
					}
				}
				if diff := gocmp.Diff([]cliWTImageSender{{PID: child.PID, SameImage: true}}, mine); diff != "" {
					t.Errorf("image messages sent by the child (-want +got):\n%s\nall messages: %+v", diff, run.ImageSenders)
				}
			},
		},
		// Catches a guardian record that names another process.
		"success: the guardian record names the row process": {
			check: func(t *testing.T, run cliWTResult) {
				if run.GuardianErr != "" {
					t.Fatalf("guardian.pid.json while the worker served: %s", run.GuardianErr)
				}
				if diff := gocmp.Diff(run.Self, run.Guardian.PID); diff != "" {
					t.Errorf("guardian record pid (-row process +record):\n%s", diff)
				}
			},
		},
		// Catches a guardian record without a start token, or with a token that is not the row process's.
		"success: the guardian record carries the row process's start token": {
			check: func(t *testing.T, run cliWTResult) {
				if run.GuardianErr != "" {
					t.Fatalf("guardian.pid.json while the worker served: %s", run.GuardianErr)
				}
				if run.TableErr != "" || run.SelfToken == "" {
					t.Fatalf("inconclusive: the process table holds no start token for the row process (%s); the row process's entry was in the snapshot: %t; %s", run.TableErr, run.SelfInTable, cliWTDescribeTable(run))
				}
				if diff := gocmp.Diff(run.SelfToken, string(run.Guardian.StartToken)); diff != "" {
					t.Errorf("guardian record start token (-row process +record): %s", cliWTBounded(diff))
				}
			},
		},
		// Catches a worker record that names another process.
		"success: the worker record names the supervisor's serve-worker child": {
			check: func(t *testing.T, run cliWTResult) {
				if run.WorkerErr != "" {
					t.Fatalf("shim.pid.json while the worker served: %s", run.WorkerErr)
				}
				child := cliWTChild(t, run)
				if diff := gocmp.Diff(child.PID, run.Worker.PID); diff != "" {
					t.Errorf("worker record pid (-child +record):\n%s", diff)
				}
			},
		},
		// Catches a worker record without a start token, or with a token that is not the child's.
		"success: the worker record carries the child's start token": {
			check: func(t *testing.T, run cliWTResult) {
				if run.WorkerErr != "" {
					t.Fatalf("shim.pid.json while the worker served: %s", run.WorkerErr)
				}
				child := cliWTChild(t, run)
				if child.StartToken == "" {
					t.Fatalf("inconclusive: the process table holds no start token for the child (pid %d)", child.PID)
				}
				if diff := gocmp.Diff(child.StartToken, string(run.Worker.StartToken)); diff != "" {
					t.Errorf("worker record start token (-child +record): %s", cliWTBounded(diff))
				}
			},
		},
		// Catches a supervisor that treats the fixture channel's shutdown as a failure.
		"success: serve-shim returns status 0 after the fixture channel's shutdown": {
			check: func(t *testing.T, run cliWTResult) {
				if diff := gocmp.Diff(0, run.Status); diff != "" {
					t.Errorf("serve-shim exit status (-want +got):\n%s\nstderr: %s", diff, cliWTBounded(run.Stderr))
				}
			},
		},
		// Catches a stop that is not recorded in order, a journal that names another process than the live child, a
		// supervisor that records a failed exit, and a journal the fixture cannot read as its own bounded regular file.
		"success: the stop is journaled in order for the supervisor and its live child": {
			check: func(t *testing.T, run cliWTResult) {
				if run.JournalErr != "" {
					t.Fatalf("lifecycle journal: %s", cliWTBounded(run.JournalErr))
				}
				child := cliWTChild(t, run)
				want := []string{"supervisor-started", "worker-started", "supervisor-stop-requested", "worker-stop-requested", "worker-exit", "supervisor-exit"}
				var got []string
				for _, ev := range run.Journal {
					if !slices.Contains(want, ev.Event) {
						continue
					}
					got = append(got, ev.Event)
					if ev.Component != "supervisor" || ev.PID != run.Self {
						t.Errorf("%s: written for pid %d, want the supervisor in the row process (pid %d); component: %s", ev.Event, ev.PID, run.Self, cliWTBounded(ev.Component))
					}
					if strings.HasPrefix(ev.Event, "worker-") && (ev.Child.Component != "worker" || ev.Child.PID != child.PID) {
						t.Errorf("%s: child pid %d, want the live worker child (pid %d); child component: %s", ev.Event, ev.Child.PID, child.PID, cliWTBounded(ev.Child.Component))
					}
					if strings.HasSuffix(ev.Event, "-stop-requested") && (ev.Signal == nil || *ev.Signal != "fixture-shutdown") {
						t.Errorf("%s: want the signal \"fixture-shutdown\"; signal: %s", ev.Event, cliWTBounded(cliWTText(ev.Signal)))
					}
					if ev.Event == "supervisor-exit" && (ev.ExitCode == nil || *ev.ExitCode != 0) {
						t.Errorf("supervisor-exit: exit code %s, want 0", cliWTText(ev.ExitCode))
					}
				}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("lifecycle sequence (-want +got): %s", cliWTBounded(diff))
				}
			},
		},
		// Catches a stop that kills the worker or lets it fail. Only a clean exit counts as a graceful stop: a
		// signalled sample does not show one, whatever the signal's order, which is decided by reading.
		"success: the worker leaves by itself with status 0": {
			check: func(t *testing.T, run cliWTResult) {
				if run.JournalErr != "" {
					t.Fatalf("lifecycle journal: %s", cliWTBounded(run.JournalErr))
				}
				var exits []cliWTEvent
				for _, ev := range run.Journal {
					if ev.Event == "worker-exit" {
						exits = append(exits, ev)
					}
				}
				if len(exits) != 1 {
					t.Fatalf("the journal holds %d worker-exit entries, want 1; journal: %s", len(exits), cliWTBounded(fmt.Sprintf("%+v", run.Journal)))
				}
				if exit := exits[0]; exit.Signal != nil || exit.ExitCode == nil || *exit.ExitCode != 0 {
					t.Errorf("worker-exit: exit code %s; only exit code 0 without a signal shows a graceful stop; signal: %s", cliWTText(exit.ExitCode), cliWTBounded(cliWTText(exit.Signal)))
				}
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			tc.check(t, run)
		})
	}
}

// cliWTLaunchRow runs the row process in a sandbox of its own, contains every process it started, and returns what the
// row process reported.
func cliWTLaunchRow(t *testing.T) cliWTResult {
	t.Helper()
	// The sandbox is handled through roots on it and on its parent taken when it was created. It is removed only while
	// its name still identifies the directory that was created, and only after a confirmed end of input on the witness;
	// this cleanup is registered first, so it runs after the launcher's.
	created, err := os.MkdirTemp("", "mg-cli-")
	if err != nil {
		t.Fatal(err)
	}
	parent, err := os.OpenRoot(filepath.Dir(created))
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Base(created)
	identity, err := parent.Lstat(name)
	if err != nil {
		t.Fatal(errors.Join(err, parent.Close()))
	}
	sandbox, err := parent.OpenRoot(name)
	if err != nil {
		t.Fatal(errors.Join(err, parent.Close()))
	}
	contained, launched := false, false
	t.Cleanup(func() {
		defer func() { _, _ = sandbox.Close(), parent.Close() }()
		if launched && !contained {
			t.Errorf("the sandbox %s is kept: the witness did not show that every process of the row has ended", created)
			return
		}
		current, err := parent.Lstat(name)
		if err != nil || !os.SameFile(identity, current) {
			t.Errorf("the sandbox %s no longer names the directory the test created (%v); it is kept", created, err)
			return
		}
		if err := parent.RemoveAll(name); err != nil {
			t.Error(err)
		}
	})
	// A short home keeps the worker's Unix socket path within the platform's limit.
	home, err := filepath.EvalSymlinks(created)
	if err != nil {
		t.Fatal(err)
	}
	if err := sandbox.Mkdir("state", 0o700); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(home, "state")
	stateDir, err := sandbox.Open("state")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stateDir.Close() }()
	env := gatewaytest.NewEnv(home, nil, nil, map[string]string{"MODEL_GATEWAY_STATE_DIR": state})

	witness, admission, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = witness.Close(), admission.Close() }()
	// The launcher's removal of its helper directory is held by the wrapper and runs only after a confirmed end of
	// input, or when no process was ever launched; this cleanup runs before the sandbox's.
	gated := &cliWTGatedTB{TB: t}
	t.Cleanup(func() {
		if launched && !contained {
			t.Errorf("the launcher's helper directory in %s is kept: the witness did not show that every process of the row has ended", created)
			return
		}
		gated.release()
	})
	cmd, err := env.HelperCommand(gated, cliWTRowHelper)
	if err != nil {
		t.Fatal(err)
	}
	cmd.ExtraFiles = []*os.File{admission, stateDir}
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	launched = true
	runErr := env.RunFixtureWithin(cmd, cliWTRowLimit)
	rowPID := 0
	if cmd.Process != nil {
		rowPID = cmd.Process.Pid
	}
	// The launcher has reaped the row process. Closing the test's own write end closes admission; end of input then
	// means that every process that held the witness is gone.
	if err := admission.Close(); err != nil {
		t.Errorf("close the witness's write end: %v", err)
	}
	contained = cliWTDrain(t, witness)
	if runErr != nil {
		t.Errorf("the row process failed: %v; stderr: %s", runErr, cliWTBounded(stderr.String()))
	}

	// The row process's stdout carries the result, which holds argument vectors: it is never printed, and a decode
	// error is named by its class and offset only.
	var run cliWTResult
	out := stdout.String()
	markers := 0
	for line := range strings.SplitSeq(out, "\n") {
		if data, ok := strings.CutPrefix(line, cliWTResultPrefix); ok {
			markers++
			if err := json.Unmarshal([]byte(data), &run); err != nil {
				t.Fatalf("row process result (%d bytes): %s", len(data), cliWTJSONErrorClass(err))
			}
		}
	}
	if markers == 0 {
		t.Fatalf("the row process reported nothing (%v); stdout: %d bytes, not printed, result marker present %t, %d marker lines; stderr: %s", runErr, len(out), strings.Contains(out, cliWTResultPrefix), markers, cliWTBounded(stderr.String()))
	}
	if run.Setup != "" {
		t.Errorf("the row process's observation ended early: %s; stderr: %s", run.Setup, cliWTBounded(stderr.String()))
	}
	// A comparison with the launcher's own handle, not a probe: the row process reports for the process the launcher
	// started.
	if rowPID == 0 || run.Self != rowPID {
		t.Fatalf("the row process reported pid %d; the launcher started pid %d", run.Self, rowPID)
	}
	return run
}

// cliWTGatedTB is the test as the launcher sees it, except that the cleanups registered through it are held until
// release runs them, last registered first.
type cliWTGatedTB struct {
	testing.TB
	mu   sync.Mutex
	held []func()
}

// Cleanup holds f instead of registering it with the test.
func (g *cliWTGatedTB) Cleanup(f func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.held = append(g.held, f)
}

// release runs the held cleanups, last registered first.
func (g *cliWTGatedTB) release() {
	g.mu.Lock()
	held := g.held
	g.held = nil
	g.mu.Unlock()
	for _, f := range slices.Backward(held) {
		f()
	}
}

// cliWTDrain reads the witness to end of input within cliWTContainLimit and reports whether it got there. A timeout or
// a read error is no end of input: it fails the test, and the caller keeps the directories.
func cliWTDrain(t *testing.T, witness *os.File) bool {
	t.Helper()
	if err := witness.SetReadDeadline(time.Now().Add(cliWTContainLimit)); err != nil {
		t.Errorf("witness deadline: %v", err)
		return false
	}
	if _, err := io.Copy(io.Discard, witness); err != nil {
		t.Errorf("no end of input on the witness within %v after the row process ended: %v", cliWTContainLimit, err)
		return false
	}
	return true
}

// cliWTRowProcess is the row process's own code: it runs serve-shim and prints what it observed as one result line.
func cliWTRowProcess(_ testing.TB, args []string) {
	exit := time.AfterFunc(cliWTRowLife, func() { os.Exit(3) })
	defer exit.Stop()
	run, abandoned := cliWTObserve(args)
	data, err := json.Marshal(run)
	if err != nil {
		data, _ = json.Marshal(cliWTResult{Self: os.Getpid(), Setup: "encode the result: " + cliWTJSONErrorClass(err)})
	}
	_, _ = fmt.Fprintf(os.Stdout, "%s%s\n", cliWTResultPrefix, data)
	if abandoned {
		// serve-shim did not return: ending the row process ends it, and the worker leaves at its liveness pipe's end.
		os.Exit(1)
	}
}

// cliWTExit holds serve-shim's one exit status once it has been received, so that every later wait sees it.
type cliWTExit struct {
	ch     <-chan int
	status int
	got    bool
}

// poll reports whether serve-shim has returned, without waiting.
func (e *cliWTExit) poll() bool {
	if !e.got {
		select {
		case e.status = <-e.ch:
			e.got = true
		default:
		}
	}
	return e.got
}

// wait waits up to d for serve-shim to return and reports whether it did; a status ready when d expires is taken.
func (e *cliWTExit) wait(d time.Duration) bool {
	if e.got {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case e.status = <-e.ch:
		e.got = true
	case <-timer.C:
	}
	return e.poll()
}

// cliWTObserve admits the row's inputs, runs serve-shim in this process and observes it. It reports abandoned when
// serve-shim did not return within cliWTStopBound of the shutdown message.
func cliWTObserve(args []string) (run cliWTResult, abandoned bool) {
	run.Self = os.Getpid()
	// What the observation has not reached yet is marked as such, so that a row fed by it says so instead of
	// comparing an empty value.
	const unobserved = "not observed: the row process's observation ended before this point"
	run.HealthErr, run.TableErr, run.GuardianErr, run.WorkerErr, run.JournalErr = unobserved, unobserved, unobserved, unobserved, unobserved
	// The launcher's descriptors are claimed before anything else can start a process: the state directory becomes
	// close-on-exec at once, and the witness is moved out of the range a start hands over.
	stateFD, err := cliWTClaimState()
	if err != nil {
		run.Setup = "state directory: " + err.Error()
		return run, false
	}
	defer func() { _ = unix.Close(stateFD) }()
	if err := cliWTCheckDescriptorFloor(); err != nil {
		run.Setup = err.Error()
		return run, false
	}
	if err := cliWTParkWitness(); err != nil {
		run.Setup = "witness: " + err.Error()
		return run, false
	}
	if len(args) != 0 {
		run.Setup = fmt.Sprintf("the row helper takes no arguments, got %d", len(args))
		return run, false
	}
	sandbox, err := cliWTAdmit(stateFD)
	if err != nil {
		run.Setup = "admission: " + err.Error()
		return run, false
	}

	image, err := cliWTWatchImage()
	if err != nil {
		run.Setup = "image observation: " + err.Error()
		return run, false
	}
	defer image.close()

	// serve-shim takes the read end by its number and closes it; this code never wraps it. Both ends are
	// close-on-exec from their creation, so no child inherits either.
	var channel [2]int
	syscall.ForkLock.RLock()
	err = syscall.Pipe(channel[:])
	if err == nil {
		syscall.CloseOnExec(channel[0])
		syscall.CloseOnExec(channel[1])
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		run.Setup = "fixture channel: " + err.Error()
		return run, false
	}
	send := os.NewFile(uintptr(channel[1]), "fixture channel writer")
	defer func() { _ = send.Close() }()

	// serve-shim's environment is built afresh from the admitted sandbox and this fixture's own settings; nothing of
	// the row process's environment is passed on. Only serve-shim's environment carries the channel, the dedicated key
	// and the image socket, so the row process itself is never a dedicated invocation.
	settings, err := image.env()
	if err != nil {
		run.Setup = "image observation: " + err.Error()
		return run, false
	}
	if settings == nil {
		settings = make(map[string]string)
	}
	settings["MODEL_GATEWAY_STATE_DIR"] = filepath.Join(sandbox, "state")
	settings[cliWTRetriesKey] = strconv.Itoa(cliWTSupervisorRetries)
	settings["NODE_CHANNEL_FD"] = strconv.Itoa(channel[0])
	settings[cliWTWorkerKey] = "1"
	values := gatewaytest.NewEnv(sandbox, nil, nil, settings)
	environ := make([]string, 0, len(values))
	for _, name := range slices.Sorted(maps.Keys(values)) {
		environ = append(environ, name+"="+values[name])
	}
	exe, err := os.Executable()
	if err != nil {
		run.Setup = "worker executable: " + err.Error()
		return run, false
	}
	worker, err := verFirst2TCLILauncher(sandbox, exe)
	if err != nil {
		run.Setup = "worker executable: " + err.Error()
		return run, false
	}
	process := cli.Process{
		Lookup: func(name string) (string, bool) {
			value, ok := values[name]
			return value, ok
		},
		Environ:    func() []string { return environ },
		Home:       func() (string, error) { return values["HOME"], nil },
		Cwd:        os.Getwd,
		Executable: func() (string, error) { return worker, nil },
	}
	stdout := &cliWTStdout{ready: make(chan int, 1)}
	var stderr cliWTBuffer
	done := make(chan int, 1)
	go func() {
		done <- cli.RunProcess([]string{"model-gateway", "serve-shim"}, strings.NewReader(""), stdout, &stderr, process)
	}()
	exited := &cliWTExit{ch: done}

	stop := func() (abandoned bool) {
		if !exited.poll() {
			if _, err := io.WriteString(send, cliWTFixtureStop); err != nil && run.Setup == "" {
				run.Setup = "send the shutdown message: " + err.Error()
			}
			if !exited.wait(cliWTStopBound) {
				run.Setup = fmt.Sprintf("serve-shim did not return within %v of the shutdown message", cliWTStopBound)
				return true
			}
		}
		run.Status = exited.status
		run.Stderr = stderr.String()
		return false
	}
	fail := func(reason string) (cliWTResult, bool) {
		run.Setup = reason
		abandoned := stop()
		return run, abandoned
	}

	// One deadline covers the readiness line and the first relayed answer.
	deadline := time.Now().Add(cliWTStartBound)
	start := time.NewTimer(cliWTStartBound)
	defer start.Stop()
	var port int
	select {
	case port = <-stdout.ready:
	case exited.status = <-done:
		exited.got = true
		return fail("serve-shim returned before its readiness line")
	case <-start.C:
		select {
		case port = <-stdout.ready:
		default:
			return fail("no readiness line within " + cliWTStartBound.String() + "; stdout: " + cliWTBounded(stdout.String()))
		}
	}

	// Nothing is dialled before the printed port is shown to be a listening socket of this process, held here until
	// the answer has arrived.
	held, err := cliWTOwnedListener(port)
	if err != nil {
		run.PortErr = err.Error()
		return fail("the printed port is not this process's listener")
	}
	run.PortOwned = true
	health, err := cliWTRelayedHealth(port, deadline, exited)
	_ = unix.Close(held)
	if err != nil {
		run.HealthErr = err.Error()
		return fail("relayed health: " + cliWTBounded(err.Error()) + "; worker log: " + cliWTWorkerLog(stateFD))
	}
	run.Health, run.HealthErr = health, ""

	table, err := cliWTTable()
	run.TableErr = ""
	if err != nil {
		run.TableErr = err.Error()
	}
	run.TableRows = len(table)
	for _, id := range table {
		if id.Argv == nil {
			run.TableNoArgv++
		}
		if id.PID == run.Self {
			run.SelfInTable = true
			run.SelfToken = string(id.StartToken)
		}
		if id.ParentPID == run.Self {
			run.Children = append(run.Children, cliWTProcess{PID: id.PID, ParentPID: id.ParentPID, Argv: id.Argv, StartToken: string(id.StartToken)})
		}
	}
	child := 0
	if workers := cliWTWorkers(run); len(workers) == 1 {
		child = workers[0].PID
	}
	run.ImageSenders, run.ImageObserved, err = image.collect(cliWTObserveBudget, child)
	if err != nil {
		run.ImageErr = err.Error()
	}
	run.Guardian, run.GuardianErr = cliWTReadRecord(stateFD, "guardian.pid.json")
	run.Worker, run.WorkerErr = cliWTReadRecord(stateFD, "shim.pid.json")

	if stop() {
		return run, true
	}
	run.Journal, run.JournalErr = cliWTReadJournal(stateFD)
	return run, false
}

// cliWTClaimState makes the launcher's state-directory descriptor close-on-exec and checks that it is a directory.
func cliWTClaimState() (int, error) {
	if _, err := unix.FcntlInt(cliWTStateFD, unix.F_SETFD, unix.FD_CLOEXEC); err != nil {
		return -1, err
	}
	var st unix.Stat_t
	if err := unix.Fstat(cliWTStateFD, &st); err != nil {
		return -1, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR {
		return -1, fmt.Errorf("descriptor %d is not a directory", cliWTStateFD)
	}
	return cliWTStateFD, nil
}

// cliWTCheckDescriptorFloor checks the soft descriptor limit the parked descriptors need, before any is parked.
func cliWTCheckDescriptorFloor() error {
	var limit unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &limit); err != nil {
		return err
	}
	if limit.Cur < cliWTDescriptorFloor {
		return fmt.Errorf("prerequisite: a soft descriptor limit of at least %d, have %d", cliWTDescriptorFloor, limit.Cur)
	}
	return nil
}

// verFirst2TCLILauncher returns the worker executable the row process gives serve-shim, whose worker is the test binary
// exe itself. On Linux it is exe: the supervisor there can identify the image of its worker executable directly, and it
// needs no version question for an executable of its own image, so that path stays covered. On macOS the supervisor
// asks its worker executable for its version first, by running it with the single argument version, and this binary's
// TestMain would answer only after its venue check, whose probes a kill of that question's process at its deadline
// leaves running without the process that waits for them. There it returns a script it creates in dir: the script
// answers the version question itself with this binary's version text, the one the version command prints and
// serve-shim gives its supervisor, and exit status 0; for any other invocation it replaces itself with exe and the same
// arguments, so that the worker keeps the process number, the start token, the arguments [exe serve-worker] and the
// descriptors the supervisor gave the script, the witness included, and its environment but for what the shell adds
// itself. The script is created new; an existing file of that name is an error.
func verFirst2TCLILauncher(dir, exe string) (string, error) {
	if runtime.GOOS != "darwin" {
		return exe, nil
	}
	// quote makes s shell data in one single-quoted word: each apostrophe in it closes the quote, is written escaped
	// and reopens it, so that the shell passes s on byte for byte.
	quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }
	path := filepath.Join(dir, "version-first-launcher")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o700)
	if err != nil {
		return "", fmt.Errorf("create the version-first launcher: %w", err)
	}
	// The version text is printed with a fixed format, as the version command prints it: echo could take it as an
	// option. Judging the text is the version reader's task, not the launcher's.
	_, err = io.WriteString(f, "#!/bin/sh\n[ \"$1\" = version ] && { printf '%s\\n' "+quote(version.String())+"; exit 0; }\nexec "+quote(exe)+" \"$@\"\n")
	if err := errors.Join(err, f.Close()); err != nil {
		return "", fmt.Errorf("write the version-first launcher %s: %w", path, err)
	}
	return path, nil
}

// cliWTAdmit checks that this process runs in the launcher's sandbox and returns it: the sandbox guard names a clean
// absolute directory that is also HOME and holds the working directory, the state directory setting names its "state"
// directory, and that name, opened without following a symbolic link, is the directory the launcher handed over.
func cliWTAdmit(stateFD int) (string, error) {
	sandbox, ok := os.LookupEnv("MODEL_GATEWAY_TEST_SANDBOX")
	if !ok || sandbox == "" || !filepath.IsAbs(sandbox) || filepath.Clean(sandbox) != sandbox {
		return "", fmt.Errorf("MODEL_GATEWAY_TEST_SANDBOX=%q is not a clean absolute path", sandbox)
	}
	if home := os.Getenv("HOME"); home != sandbox {
		return "", fmt.Errorf("HOME=%q is not the sandbox %q", home, sandbox)
	}
	cwd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	if !strings.HasPrefix(cwd, sandbox+string(filepath.Separator)) {
		return "", fmt.Errorf("the working directory %q is not inside the sandbox %q", cwd, sandbox)
	}
	state := os.Getenv("MODEL_GATEWAY_STATE_DIR")
	if state != filepath.Join(sandbox, "state") {
		return "", fmt.Errorf("MODEL_GATEWAY_STATE_DIR=%q is not the sandbox's state directory", state)
	}
	named, err := unix.Open(state, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return "", err
	}
	var given, opened unix.Stat_t
	err = errors.Join(unix.Fstat(stateFD, &given), unix.Fstat(named, &opened), unix.Close(named))
	if err != nil {
		return "", err
	}
	if given.Dev != opened.Dev || given.Ino != opened.Ino {
		return "", fmt.Errorf("%s is not the state directory the launcher handed over", state)
	}
	return sandbox, nil
}

// cliWTParkWitness moves the witness's write end from cliWTWitnessFD to cliWTWitnessPark or above, without
// close-on-exec, after checking that it is the write end of a pipe.
func cliWTParkWitness() error {
	var st unix.Stat_t
	if err := unix.Fstat(cliWTWitnessFD, &st); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFIFO {
		return fmt.Errorf("descriptor %d is not a pipe", cliWTWitnessFD)
	}
	flags, err := unix.FcntlInt(cliWTWitnessFD, unix.F_GETFL, 0)
	if err != nil {
		return err
	}
	if flags&unix.O_ACCMODE != unix.O_WRONLY {
		return fmt.Errorf("descriptor %d is not a write end", cliWTWitnessFD)
	}
	if _, err := unix.FcntlInt(cliWTWitnessFD, unix.F_DUPFD, cliWTWitnessPark); err != nil {
		return err
	}
	return unix.Close(cliWTWitnessFD)
}

// cliWTOwnedListener returns a close-on-exec duplicate of the one listening socket of this process bound to
// 127.0.0.1:port. Each candidate is checked again on the duplicate, which this process alone controls. A candidate
// whose listening state the system did not decide, on the descriptor or on its duplicate, fails the check with the
// error of that query, whatever the other candidates answered.
func cliWTOwnedListener(port int) (int, error) {
	var found []int
	var dupErrs, undecided []error
	for fd := 3; fd < cliWTScanLimit; fd++ {
		listening, err := cliWTListens(fd, port)
		if err != nil {
			undecided = append(undecided, err)
			continue
		}
		if !listening {
			continue
		}
		dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, cliWTScanLimit)
		if err != nil {
			dupErrs = append(dupErrs, fmt.Errorf("duplicate descriptor %d: %w", fd, err))
			continue
		}
		listening, err = cliWTListens(dup, port)
		if err != nil {
			undecided = append(undecided, fmt.Errorf("recheck on the duplicate of descriptor %d: %w", fd, err))
		}
		if !listening {
			_ = unix.Close(dup)
			continue
		}
		found = append(found, dup)
	}
	if len(undecided) != 0 {
		for _, fd := range found {
			_ = unix.Close(fd)
		}
		return -1, fmt.Errorf("the listening state of %d candidates bound to 127.0.0.1:%d is undecided, so nothing is dialled%s; %s%s", len(undecided), port, cliWTErrorsText(undecided), cliWTDescribeDescriptors(), cliWTErrorsText(dupErrs))
	}
	if len(found) != 1 {
		for _, fd := range found {
			_ = unix.Close(fd)
		}
		return -1, fmt.Errorf("%d listening sockets of this process below descriptor %d are bound to 127.0.0.1:%d, want exactly one (prerequisite: the listener lies below %d); %s%s", len(found), cliWTScanLimit, port, cliWTScanLimit, cliWTDescribeDescriptors(), cliWTErrorsText(dupErrs))
	}
	return found[0], nil
}

// cliWTDescribeDescriptors describes, for a failure report, the descriptors the listener scan inspects: how many were
// inspected and open, and for each socket its type, its listening state or the error of that query, and its local
// address. Past cliWTDescribedSockets sockets only the count goes on.
func cliWTDescribeDescriptors() string {
	open, sockets := 0, 0
	var described, unreadable []string
	for fd := 3; fd < cliWTScanLimit; fd++ {
		var st unix.Stat_t
		if err := unix.Fstat(fd, &st); errors.Is(err, unix.EBADF) {
			continue
		} else if err != nil {
			open++
			unreadable = append(unreadable, fmt.Sprintf("descriptor %d: fstat: %v", fd, err))
			continue
		}
		open++
		if st.Mode&unix.S_IFMT != unix.S_IFSOCK {
			continue
		}
		sockets++
		if len(described) < cliWTDescribedSockets {
			described = append(described, cliWTDescribeSocket(fd))
		}
	}
	text := fmt.Sprintf("inspected %d descriptors (%d to %d): %d open, %d sockets", cliWTScanLimit-3, 3, cliWTScanLimit-1, open, sockets)
	if len(described) != 0 {
		text += ": " + strings.Join(described, "; ")
	}
	if sockets > len(described) {
		text += fmt.Sprintf("; %d more sockets not described", sockets-len(described))
	}
	if len(unreadable) != 0 {
		text += "; " + strings.Join(unreadable, "; ")
	}
	return text
}

// cliWTDescribedSockets bounds the sockets a failure report describes one by one.
const cliWTDescribedSockets = 32

// cliWTDescribeSocket describes the socket fd: its descriptor, type, listening state and local address.
func cliWTDescribeSocket(fd int) string {
	var kind string
	switch typ, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_TYPE); {
	case err != nil:
		kind = fmt.Sprintf("type unknown (%v)", err)
	case typ == unix.SOCK_STREAM:
		kind = "stream"
	case typ == unix.SOCK_DGRAM:
		kind = "datagram"
	case typ == unix.SOCK_SEQPACKET:
		kind = "seqpacket"
	default:
		kind = fmt.Sprintf("type %d", typ)
	}
	state := "not listening"
	switch listening, err := cliWTListening(fd); {
	case err != nil:
		state = fmt.Sprintf("listening state unknown (%v)", err)
	case listening:
		state = "listening"
	}
	var local string
	switch sa, err := unix.Getsockname(fd); a := sa.(type) {
	case nil:
		local = fmt.Sprintf("unknown (%v)", err)
	case *unix.SockaddrInet4:
		local = net.JoinHostPort(net.IP(a.Addr[:]).String(), strconv.Itoa(a.Port))
	case *unix.SockaddrInet6:
		local = net.JoinHostPort(net.IP(a.Addr[:]).String(), strconv.Itoa(a.Port))
	case *unix.SockaddrUnix:
		// A socket's pathname may lie outside the row's sandbox, such as one the runner handed over, so it is never
		// printed.
		local = "unix (name withheld)"
	default:
		local = fmt.Sprintf("%T", a)
	}
	return fmt.Sprintf("descriptor %d %s, %s, local %s", fd, kind, state, local)
}

// cliWTErrorsText lists errors for a failure report, or nothing when there are none.
func cliWTErrorsText(errs []error) string {
	if len(errs) == 0 {
		return ""
	}
	return "; " + errors.Join(errs...).Error()
}

// cliWTBoundTo reports whether fd is an IPv4 socket bound to 127.0.0.1:port.
func cliWTBoundTo(fd, port int) bool {
	sa, err := unix.Getsockname(fd)
	if err != nil {
		return false
	}
	in4, ok := sa.(*unix.SockaddrInet4)
	return ok && in4.Port == port && in4.Addr == [4]byte{127, 0, 0, 1}
}

// cliWTRelayedHealth asks the supervisor's public listener for /healthz until a 200 answer arrives and returns its
// document. Earlier answers come from the supervisor while no worker is eligible yet; retrying them is polling, not
// evidence.
func cliWTRelayedHealth(port int, deadline time.Time, exited *cliWTExit) (map[string]any, error) {
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	transport := &http.Transport{DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	url := "http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(port)) + "/healthz"
	var last string
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}
		resp, err := transport.RoundTrip(req)
		if err == nil {
			var doc map[string]any
			if resp.StatusCode == http.StatusOK {
				var data []byte
				data, err = io.ReadAll(io.LimitReader(resp.Body, cliWTHealthLimit+1))
				switch {
				case err != nil:
				case len(data) > cliWTHealthLimit:
					err = fmt.Errorf("longer than %d bytes", cliWTHealthLimit)
				default:
					err = json.Unmarshal(data, &doc)
				}
			}
			last = fmt.Sprintf("status %d", resp.StatusCode)
			_ = resp.Body.Close()
			if err != nil {
				return nil, fmt.Errorf("relayed health answer: %w", err)
			}
			if resp.StatusCode == http.StatusOK {
				return doc, nil
			}
		} else {
			last = err.Error()
		}
		if exited.poll() {
			return nil, fmt.Errorf("serve-shim returned %d before a relayed health answer (last: %s)", exited.status, last)
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("no relayed health answer within %v (last: %s)", cliWTStartBound, last)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// cliWTTable takes one snapshot of the process table, retrying a failed query within cliWTObserveBudget.
func cliWTTable() (map[int]procinfo.Identity, error) {
	ctx, cancel := context.WithTimeout(context.Background(), cliWTObserveBudget)
	defer cancel()
	probe := procinfo.New(nil)
	for {
		table, err := probe.Table(ctx)
		if err == nil {
			return table, nil
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("no process table within %v: %w", cliWTObserveBudget, err)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// cliWTReadAt reads the regular file name in the directory dir. The name's identity is taken without following a
// symbolic link before it is opened, without following one and without waiting on a FIFO; the opened file must be
// that same regular file, with exactly one link, and at most limit bytes long.
func cliWTReadAt(dir int, name string, limit int) ([]byte, error) {
	var before unix.Stat_t
	if err := unix.Fstatat(dir, name, &before, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return nil, fmt.Errorf("stat %s: %w", name, err)
	}
	if before.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, fmt.Errorf("%s is not a regular file", name)
	}
	fd, err := unix.Openat(dir, name, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", name, err)
	}
	var opened unix.Stat_t
	if err := unix.Fstat(fd, &opened); err != nil {
		return nil, errors.Join(err, unix.Close(fd))
	}
	switch {
	case opened.Mode&unix.S_IFMT != unix.S_IFREG:
		return nil, errors.Join(fmt.Errorf("%s is not a regular file", name), unix.Close(fd))
	case opened.Dev != before.Dev || opened.Ino != before.Ino:
		return nil, errors.Join(fmt.Errorf("%s was replaced while it was opened", name), unix.Close(fd))
	case opened.Nlink != 1:
		return nil, errors.Join(fmt.Errorf("%s has %d links, want 1", name, opened.Nlink), unix.Close(fd))
	}
	f := os.NewFile(uintptr(fd), name)
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if len(data) > limit {
		return nil, fmt.Errorf("%s is longer than %d bytes", name, limit)
	}
	return data, nil
}

// cliWTReadRecord reads one pid record through the state directory's handle, without the mirror repair of
// procinfo.ReadRecord, which would write.
func cliWTReadRecord(state int, name string) (procinfo.Record, string) {
	data, err := cliWTReadAt(state, name, cliWTRecordLimit)
	if err != nil {
		return procinfo.Record{}, err.Error()
	}
	var record procinfo.Record
	if err := json.Unmarshal(data, &record); err != nil {
		return procinfo.Record{}, fmt.Sprintf("%s: %s", name, cliWTJSONErrorClass(err))
	}
	return record, ""
}

// cliWTReadJournal reads the lifecycle journal through the state directory's handle; like lifecycle.Files.Records it
// keeps the lines that are JSON values, in file order.
func cliWTReadJournal(state int) ([]cliWTEvent, string) {
	logs, err := unix.Openat(state, "logs", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, "open logs: " + err.Error()
	}
	defer func() { _ = unix.Close(logs) }()
	data, err := cliWTReadAt(logs, "lifecycle.jsonl", cliWTJournalLimit)
	if err != nil {
		return nil, err.Error()
	}
	var events []cliWTEvent
	lines := bufio.NewScanner(bytes.NewReader(data))
	lines.Buffer(nil, cliWTJournalLimit)
	for lines.Scan() {
		line := jsontext.Value(bytes.TrimSuffix(lines.Bytes(), []byte("\r")))
		if !line.IsValid(jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true)) {
			continue
		}
		var ev cliWTEvent
		if err := json.Unmarshal(line, &ev, jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true)); err != nil {
			return nil, fmt.Sprintf("journal entry %s: %v", line, err)
		}
		events = append(events, ev)
	}
	if err := lines.Err(); err != nil {
		return nil, err.Error()
	}
	return events, ""
}

// cliWTWorkerLog returns the worker's log for a failure report, bounded, or why it could not be read.
func cliWTWorkerLog(state int) string {
	logs, err := unix.Openat(state, "logs", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return "open logs: " + err.Error()
	}
	defer func() { _ = unix.Close(logs) }()
	data, err := cliWTReadAt(logs, "shim.log", cliWTHealthLimit)
	if err != nil {
		return err.Error()
	}
	return cliWTBounded(string(data))
}

// cliWTWorkers returns the children of the row process whose arguments are exactly serve-worker.
func cliWTWorkers(run cliWTResult) []cliWTProcess {
	var workers []cliWTProcess
	for _, id := range run.Children {
		if id.ParentPID == run.Self && len(id.Argv) == 2 && id.Argv[1] == "serve-worker" {
			workers = append(workers, id)
		}
	}
	return workers
}

// cliWTChild returns the one serve-worker child of the row process, and ends the row as inconclusive when the table
// does not show exactly one.
func cliWTChild(t *testing.T, run cliWTResult) cliWTProcess {
	t.Helper()
	if run.TableErr != "" {
		t.Fatalf("inconclusive: the process table could not be read: %s", run.TableErr)
	}
	workers := cliWTWorkers(run)
	if len(workers) != 1 {
		t.Fatalf("inconclusive: the process table shows %d serve-worker children of the row process, not one; %s", len(workers), cliWTDescribeTable(run))
	}
	return workers[0]
}

// cliWTDescribeTable describes the process table snapshot for a failure report: how many entries were read, how many
// carried no arguments, and each child of the row process by its process number, argument count, whether its
// arguments are serve-worker's and whether it has a start token. It prints no argument.
func cliWTDescribeTable(run cliWTResult) string {
	children := make([]string, 0, len(run.Children))
	for _, child := range run.Children {
		form := "other arguments"
		if len(child.Argv) == 2 && child.Argv[1] == "serve-worker" {
			form = "serve-worker"
		}
		children = append(children, fmt.Sprintf("pid %d: %d arguments, %s, start token present %t", child.PID, len(child.Argv), form, child.StartToken != ""))
	}
	return fmt.Sprintf("the process table snapshot held %d entries, %d without arguments; children of the row process (pid %d): %d [%s]", run.TableRows, run.TableNoArgv, run.Self, len(children), strings.Join(children, "; "))
}

// cliWTHealth returns the relayed health answer, and ends the row when the observation never received one. The
// result crosses a JSON encoding that writes an absent map as an empty object, so absence is carried by HealthErr.
func cliWTHealth(t *testing.T, run cliWTResult) map[string]any {
	t.Helper()
	if run.HealthErr != "" {
		t.Fatalf("relayed health answer: %s", cliWTBounded(run.HealthErr))
	}
	return run.Health
}

// cliWTEvidenceEdge is how many bytes of each end of a long output cliWTBounded prints.
const cliWTEvidenceEdge = 2048

// cliWTBounded is the one form in which a failure prints output that the product wrote in the row's sandbox (its
// standard output and standard error, the worker's log, journal lines, the health answer and the differences rendered
// from them) or the row process's own standard error: the total length, then the whole text when it is at most twice
// cliWTEvidenceEdge bytes long, otherwise a head and a tail of at most cliWTEvidenceEdge source bytes each, with the
// count of the bytes between them. A cut moves inward only past a valid encoding that spans it (cliWTSpanning). Each
// printed excerpt is valid UTF-8, so that it can travel in the row's JSON result, whose encoder rejects invalid UTF-8
// (cliWTExcerpt).
func cliWTBounded(text string) string {
	if len(text) <= 2*cliWTEvidenceEdge {
		shown, note := cliWTExcerpt(text, "the text")
		return fmt.Sprintf("(%d bytes%s)\n%s", len(text), note, shown)
	}
	head := cliWTEvidenceEdge
	if start, _, ok := cliWTSpanning(text, head); ok {
		head = start
	}
	tail := len(text) - cliWTEvidenceEdge
	if start, width, ok := cliWTSpanning(text, tail); ok {
		tail = start + width
	}
	first, firstNote := cliWTExcerpt(text[:head], "the head")
	last, lastNote := cliWTExcerpt(text[tail:], "the tail")
	return fmt.Sprintf("(%d bytes, the first %d and the last %d shown%s%s)\n%s\n[%d bytes not shown]\n%s", len(text), head, len(text)-tail, firstNote, lastNote, first, tail-head, last)
}

// cliWTSpanning reports the valid encoding in text that spans the cut, if there is one. Among the three byte positions
// before the cut, nearest first, the first that holds a rune-start byte is decoded; the encoding spans the cut when
// that decoding is valid and ends after the cut. In every other case no encoding spans it.
func cliWTSpanning(text string, cut int) (start, width int, spans bool) {
	for pos := cut - 1; pos >= cut-3 && pos >= 0; pos-- {
		if !utf8.RuneStart(text[pos]) {
			continue
		}
		r, size := utf8.DecodeRuneInString(text[pos:])
		if (r == utf8.RuneError && size == 1) || pos+size <= cut {
			return 0, 0, false
		}
		return pos, size, true
	}
	return 0, 0, false
}

// cliWTExcerpt returns one printed excerpt of a bounded output: unchanged when it is valid UTF-8, otherwise in Go
// string syntax through strconv.Quote, with a note for the header that names the excerpt as quoted.
func cliWTExcerpt(excerpt, name string) (shown, note string) {
	if utf8.ValidString(excerpt) {
		return excerpt, ""
	}
	return strconv.Quote(excerpt), "; " + name + " is quoted in Go string syntax because it holds bytes that are not valid UTF-8"
}

// cliWTJSONErrorClass names a JSON error by its class and byte offset only. Its text can quote the input, and the
// result and the pid records this fixture encodes or decodes carry argument vectors.
func cliWTJSONErrorClass(err error) string {
	if syntactic, ok := errors.AsType[*jsontext.SyntacticError](err); ok {
		return fmt.Sprintf("syntactic, byte %d", syntactic.ByteOffset)
	}
	if semantic, ok := errors.AsType[*json.SemanticError](err); ok {
		return fmt.Sprintf("semantic, byte %d", semantic.ByteOffset)
	}
	return "other"
}

// cliWTText formats an optional journal field.
func cliWTText[T any](v *T) string {
	if v == nil {
		return "null"
	}
	return fmt.Sprint(*v)
}

// cliWTStdout keeps serve-shim's stdout and hands over the port of its first line once, when that line is the
// readiness line.
type cliWTStdout struct {
	mu    sync.Mutex
	data  []byte
	ready chan int
	seen  bool
}

func (w *cliWTStdout) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.data = append(w.data, p...)
	if line, _, complete := bytes.Cut(w.data, []byte("\n")); complete && !w.seen {
		w.seen = true
		if v, ok := strings.CutPrefix(string(line), cliWTReadyPrefix); ok {
			if port, err := strconv.Atoi(v); err == nil {
				w.ready <- port
			}
		}
	}
	return len(p), nil
}

func (w *cliWTStdout) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return string(w.data)
}

// cliWTBuffer is a stream that serve-shim may write from several goroutines.
type cliWTBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *cliWTBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *cliWTBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
