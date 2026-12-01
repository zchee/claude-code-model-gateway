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

package gatewaytest

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

// Process ownership in the tests of RunIsolatedRows and DirectChildPIDs. No code of these tests signals, probes,
// waits for or reaps a process by its number, except the one non-consuming waitid the owner of an exited stand-in
// makes on its own child in the Linux inventory row.
//   - A row process: started, bounded, signalled and reaped by RunIsolatedRows alone, the helper under test.
//   - A host process: this test binary selecting only TestIsolatedRowsHosted, started by rowsRunHost, the one
//     direct launch of these tests. Its owner is the outer row that calls rowsRunHost: the command is started with
//     exec.CommandContext from that row's t.Context() under its own deadline (rowsHostLimit), the only signal is the
//     kill the context sends through the process handle, WaitDelay is finite (rowsWaitDelay), and the one Wait in
//     cmd.Run reaps it on every path. Its environment is built from rowsAllowlist plus rowsScenarioKey, never the
//     ambient one. A host killed from outside cannot consume its row's status: nothing here reaps a row process
//     whose host was killed, and nothing signals one.
//   - A native stand-in: started and joined by its starter through startNativeChild and its nativeChild owner, in
//     the package test process for the inventory rows and in a row process for the hosted scenarios that need one.

const (
	// rowsScenarioKey names the scenario a host process runs. Only rowsRunHost sets it.
	rowsScenarioKey = "GATEWAYTEST_ISOLATED_ROWS_SCENARIO"
	// rowsMarkerName is the file, in the directory TMPDIR names, by which a row process finds its scenario.
	rowsMarkerName = "gatewaytest-isolated-rows-marker"
	// rowsRecordDir is the directory, beside the marker, into which each row of TestIsolatedRowsInRowProcess writes
	// its record.
	rowsRecordDir = "records"
	// rowsReceiptPrefix begins the name of every progress record a hosted scenario or a canary writes.
	rowsReceiptPrefix = "receipt-"
	// rowsHostTiming is the host's progress record of its call of RunIsolatedRows: the wall time just before the
	// call and the call's duration on the host's monotonic clock, both in nanoseconds.
	rowsHostTiming = "host-timing"
	// rowsInsideScenario is the scenario of TestIsolatedRowsInRowProcess.
	rowsInsideScenario = "inside"
	// rowsHostTest is the top-level test a host process selects.
	rowsHostTest = "TestIsolatedRowsHosted"
	// rowsGuardBudget is the venue guard's budget, which a host process and each row process spend before their test.
	rowsGuardBudget = 33 * time.Second
	// rowsWatchdog is a row process's own bound, armed before its row's work.
	rowsWatchdog = 90 * time.Second
	// rowsOuterBound is the parent's bound of one row process, from its launch.
	rowsOuterBound = 130 * time.Second
	// rowsWaitDelay is the finite wait for the output of a process after it was killed.
	rowsWaitDelay = 5 * time.Second
	// rowsSchedulingMargin is the scheduling margin allowed between a bound's expiry and the observed end.
	rowsSchedulingMargin = 5 * time.Second
	// rowsBackstop bounds the blocking read of the never-returning row from the moment it is entered. It ends later
	// than both tested bounds could, since the row's watchdog and its launch precede that moment.
	rowsBackstop = rowsOuterBound + 10*time.Second
	// rowsHostMargin is the margin the outer row adds to a host process's bound.
	rowsHostMargin = 10 * time.Second
	// rowsGuardRefused is the exit status of the venue guard when it refuses the venue.
	rowsGuardRefused = 97
	// rowsTestFailed is the exit status of a test binary whose tests failed without a panic.
	rowsTestFailed = 1
)

// rowsAllowlist is the environment a row process may inherit: the account's home and path for the venue guard, the
// temporary directory, the coverage directory and the native fixture's locator.
var rowsAllowlist = []string{"HOME", "PATH", "TMPDIR", "USER", "LOGNAME", "GOCOVERDIR", NativeImageKey}

// rowsSyntheticMarkers are ambient entries a parent sets and a row process must not inherit: an unrelated variable,
// credentials and endpoints. Every value is synthetic.
var rowsSyntheticMarkers = map[string]string{
	"GATEWAYTEST_ISOLATED_ROWS_AMBIENT": "synthetic-ambient-marker",
	"ANTHROPIC_API_KEY":                 "synthetic-credential-marker",
	"ANTHROPIC_AUTH_TOKEN":              "synthetic-credential-marker",
	"CLAUDE_CODE_OAUTH_TOKEN":           "synthetic-credential-marker",
	"ANTHROPIC_BASE_URL":                "http://127.0.0.1:9/synthetic-endpoint-marker",
	"OTEL_EXPORTER_OTLP_ENDPOINT":       "http://127.0.0.1:9/synthetic-endpoint-marker",
	"HTTPS_PROXY":                       "http://127.0.0.1:9/synthetic-endpoint-marker",
}

// rowsInitialEnv is the environment this process was started with, taken before any test changed it.
var rowsInitialEnv = os.Environ()

// rowsInitial returns the value key had when this process started.
func rowsInitial(key string) (string, bool) {
	value, found := "", false
	for _, entry := range rowsInitialEnv {
		if k, v, ok := strings.Cut(entry, "="); ok && k == key {
			value, found = v, true
		}
	}
	return value, found
}

// rowsMarker is what a parent tells its row processes: the scenario and the directory for progress records.
type rowsMarker struct {
	scenario string
	receipts string
}

// rowsMark makes a new directory holding the marker by which a row process of this process finds scenario and
// receipts, and points TMPDIR at it, so a row process inherits it through the allowlist. It returns the directory.
func rowsMark(t *testing.T, scenario, receipts string) string {
	t.Helper()
	dir := t.TempDir()
	if receipts == "" {
		receipts = dir
	}
	marker := strconv.Itoa(os.Getpid()) + " " + scenario + " " + receipts
	if err := os.WriteFile(filepath.Join(dir, rowsMarkerName), []byte(marker), 0o600); err != nil {
		t.Fatalf("fixture error: write the row marker: %v", err)
	}
	t.Setenv("TMPDIR", dir)
	return dir
}

// rowsMarked returns the marker in the directory this process's initial TMPDIR names, when this process's parent
// wrote it; otherwise it reports false.
func rowsMarked(t *testing.T) (rowsMarker, bool) {
	t.Helper()
	dir, ok := rowsInitial("TMPDIR")
	if !ok || dir == "" {
		return rowsMarker{}, false
	}
	data, err := os.ReadFile(filepath.Join(dir, rowsMarkerName))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return rowsMarker{}, false
	case err != nil:
		t.Fatalf("fixture error: read the row marker: %v", err)
	}
	fields := strings.SplitN(string(data), " ", 3)
	if len(fields) != 3 || fields[0] != strconv.Itoa(os.Getppid()) {
		return rowsMarker{}, false
	}
	return rowsMarker{scenario: fields[1], receipts: fields[2]}, true
}

// rowsReceipt writes the progress record name with content into dir. Each record can be written once.
func rowsReceipt(t *testing.T, dir, name, content string) {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(dir, rowsReceiptPrefix+name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Errorf("write the progress record %s: %v", name, err)
		return
	}
	_, err = f.WriteString(content)
	if err := errors.Join(err, f.Close()); err != nil {
		t.Errorf("write the progress record %s: %v", name, err)
	}
}

// rowsReceipts returns every progress record in dir by name.
func rowsReceipts(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("fixture error: list the progress records: %v", err)
	}
	receipts := map[string]string{}
	for _, entry := range entries {
		name, ok := strings.CutPrefix(entry.Name(), rowsReceiptPrefix)
		if !ok || !entry.Type().IsRegular() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatalf("fixture error: read the progress record %s: %v", name, err)
		}
		receipts[name] = string(data)
	}
	return receipts
}

// rowsRecord is what one row of TestIsolatedRowsInRowProcess observed about its own process.
type rowsRecord struct {
	PID   int
	PPID  int
	Env   map[string]string // The allowlisted entries this process was started with.
	Extra []string          // The names, never the values, of every other entry this process was started with.
}

// rowsInsideCalls counts the rows this process ran.
var rowsInsideCalls atomic.Int32

// rowsRecordRow is the row of TestIsolatedRowsInRowProcess. It requires an empty direct-child baseline, requires
// that this process runs no other row, and records its process and environment in a file only that row may create.
func rowsRecordRow(t *testing.T, dir string, names []string, row string) {
	t.Helper()
	rowsObserve(t, rowsCensus(t))
	if calls := rowsInsideCalls.Add(1); calls != 1 {
		t.Errorf("this process ran %d rows, want exactly one", calls)
	}
	index := slices.Index(names, row)
	if index < 0 {
		t.Fatalf("the row process was given %q, which is no row of this test", row)
	}
	record := rowsRecord{PID: os.Getpid(), PPID: os.Getppid(), Env: map[string]string{}}
	for _, entry := range rowsInitialEnv {
		key, value, _ := strings.Cut(entry, "=")
		if slices.Contains(rowsAllowlist, key) {
			record.Env[key] = value
		} else {
			record.Extra = append(record.Extra, key)
		}
	}
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	// O_EXCL: a second run of the same row, in any process, cannot write its record.
	f, err := os.OpenFile(filepath.Join(dir, rowsRecordDir, "row-"+strconv.Itoa(index)), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("record the row %q: %v", row, err)
	}
	_, err = f.Write(data)
	if err := errors.Join(err, f.Close()); err != nil {
		t.Fatalf("record the row %q: %v", row, err)
	}
}

func TestIsolatedRowsInRowProcess(t *testing.T) {
	rows := map[string]struct{}{
		"success: the first row runs exactly once in a fresh process":  {},
		"success: the second row runs exactly once in a fresh process": {},
		"success: the third row runs exactly once in a fresh process":  {},
	}
	names := slices.Sorted(maps.Keys(rows))
	if marker, ok := rowsMarked(t); ok {
		if marker.scenario != rowsInsideScenario {
			t.Fatalf("this row process was marked for the scenario %q, which is not this test's", marker.scenario)
		}
		RunIsolatedRows(t, names, func(t *testing.T, row string) { rowsRecordRow(t, marker.receipts, names, row) })
		return
	}

	dir := rowsMark(t, rowsInsideScenario, "")
	if err := os.Mkdir(filepath.Join(dir, rowsRecordDir), 0o700); err != nil {
		t.Fatal(err)
	}
	for key, value := range rowsSyntheticMarkers {
		t.Setenv(key, value)
	}
	wantEnv := map[string]string{}
	for _, key := range rowsAllowlist {
		if value, ok := os.LookupEnv(key); ok {
			wantEnv[key] = value
		}
	}
	// Every key of this process's environment at the call: a row may hold none of them beyond the allowlist.
	parentKeys := map[string]bool{}
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		parentKeys[key] = true
	}
	before := rowsCensus(t)
	t.Logf("direct children before the rows: %v", before)
	RunIsolatedRows(t, names, func(t *testing.T, row string) {
		t.Errorf("the row %q ran in the parent process %d", row, os.Getpid())
	})
	// A row process that ended and was not reaped is still a direct child.
	after := rowsCensus(t)
	if diff := gocmp.Diff(before, after); diff != "" && (len(before) != 0 || len(after) != 0) {
		t.Errorf("direct children of the parent after the rows differ from before them (-before +after):\n%s", diff)
	}

	pids := map[int]string{}
	for index, row := range names {
		data, err := os.ReadFile(filepath.Join(dir, rowsRecordDir, "row-"+strconv.Itoa(index)))
		if err != nil {
			t.Errorf("the row %q left no record: %v", row, err)
			continue
		}
		var got rowsRecord
		if err := json.Unmarshal(data, &got); err != nil {
			t.Errorf("the record of the row %q: %v", row, err)
			continue
		}
		if got.PID == os.Getpid() || got.PPID != os.Getpid() {
			t.Errorf("the row %q ran in process %d with parent %d, want a child of this process %d", row, got.PID, got.PPID, os.Getpid())
		}
		if other, ok := pids[got.PID]; ok {
			t.Errorf("the rows %q and %q ran in the same process %d", other, row, got.PID)
		}
		pids[got.PID] = row
		if diff := gocmp.Diff(wantEnv, got.Env); diff != "" {
			t.Errorf("allowlisted environment of the row %q mismatch (-parent +row):\n%s", row, diff)
		}
		for _, key := range got.Extra {
			if parentKeys[key] {
				t.Errorf("the row %q inherited the entry %s of its parent's environment beyond the allowlist", row, key)
			}
		}
		// One entry the parent did not have is room for a reserved row selector, should the helper pass it there.
		if len(got.Extra) > 1 {
			t.Errorf("the row %q was started with %d entries beyond the allowlist, want at most one", row, len(got.Extra))
		}
	}
	entries, err := os.ReadDir(filepath.Join(dir, rowsRecordDir))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != len(names) {
		t.Errorf("%d records for %d rows", len(entries), len(names))
	}
	for name := range rowsReceipts(t, dir) {
		t.Errorf("a row process of %s also ran another top-level test (progress record %s)", t.Name(), name)
	}
}

// TestIsolatedRowsInRowProcessSamePrefix shares the prefix of TestIsolatedRowsInRowProcess's name. It does nothing
// unless a row process of that test selects it too, in which case it records that and fails.
func TestIsolatedRowsInRowProcessSamePrefix(t *testing.T) {
	marker, ok := rowsMarked(t)
	if !ok || marker.scenario != rowsInsideScenario {
		return
	}
	rowsReceipt(t, marker.receipts, "same-prefix-"+strconv.Itoa(os.Getpid()), "")
	t.Errorf("a row process of TestIsolatedRowsInRowProcess also selected %s", t.Name())
}

// rowsStandIn starts a native stand-in owned by owner, which joins it when owner ends, and returns it once its
// READY shows it is live. A setup failure leaves no stand-in to observe: it is UNDETERMINED, never a verdict.
func rowsStandIn(ctx context.Context, owner *testing.T) (*nativeChild, *NativePeer) {
	owner.Helper()
	h := newNativeHarness(owner)
	trial, child, _, _ := h.startRole(owner, NativeStandIn, false)
	pid := child.cmd.Process.Pid
	peer, err := trial.Accept(ctx, NativeStandIn)
	if err != nil {
		owner.Fatalf("UNDETERMINED: no stand-in control connection (Accept): %v", err)
	}
	owner.Cleanup(func() { _ = peer.Close() })
	if peer.PID() != pid {
		owner.Fatalf("UNDETERMINED: the stand-in's peer process %d is not the owned process %d", peer.PID(), pid)
	}
	if err := peer.Admit(pid); err != nil {
		owner.Fatalf("UNDETERMINED: the stand-in was not admitted: %v", err)
	}
	if _, err := peer.ReadReady(ctx); err != nil {
		owner.Fatalf("UNDETERMINED: no READY, the witness that the stand-in is live: %v", err)
	}
	return child, peer
}

// rowsJoinStandIn releases a live stand-in and requires its owner to collect a successful exit, which shows the
// stand-in was live and held from READY until RELEASE. Anything else leaves that lifetime unwitnessed.
func rowsJoinStandIn(ctx context.Context, t *testing.T, child *nativeChild, peer *NativePeer, deadline time.Time) {
	t.Helper()
	if err := peer.Release(ctx); err != nil {
		t.Fatalf("UNDETERMINED: RELEASE failed, so the stand-in is not shown live until then: %v", err)
	}
	if got := outcomeOf(child.finish(t, nil, deadline)); got != exitedWith(0) {
		t.Fatalf("UNDETERMINED: the stand-in ended with %+v after RELEASE, not 0, so it is not shown live until then", got)
	}
}

// rowsHostScenario is one scenario a host process runs: its rows, the row function given the host test and the
// directory for progress records, the progress records it must leave once it reached the point under test, and
// whether the host test must pass.
type rowsHostScenario struct {
	rows     []string
	run      func(host *testing.T, receipts string) func(t *testing.T, row string)
	receipts []string
	pass     bool
	timed    bool // The host's call must end before the row's outer bound.
}

// rowsHostScenarios are the scenarios of TestIsolatedRowsHosted, one host process each: a host test's verdict is
// one for all its rows, so two negative scenarios in one host could not each be credited. Row names hold no space,
// so they read the same in every form a test's output may give them.
var rowsHostScenarios = map[string]rowsHostScenario{
	"row-fails": {
		rows:     []string{"row-fails"},
		receipts: []string{"entered", "reported"},
		run: func(_ *testing.T, dir string) func(*testing.T, string) {
			return func(t *testing.T, _ string) {
				rowsReceipt(t, dir, "entered", "")
				t.Errorf("this row reports a failure")
				rowsReceipt(t, dir, "reported", "")
			}
		},
	},
	"row-panics": {
		rows:     []string{"row-panics"},
		receipts: []string{"entered", "panicking"},
		run: func(_ *testing.T, dir string) func(*testing.T, string) {
			return func(t *testing.T, _ string) {
				rowsReceipt(t, dir, "entered", "")
				rowsReceipt(t, dir, "panicking", "")
				panic("this row panics")
			}
		},
	},
	"row-exits-zero": {
		rows:     []string{"row-exits-zero"},
		receipts: []string{"entered", "exiting"},
		run: func(_ *testing.T, dir string) func(*testing.T, string) {
			// The process ends with status zero before its row finishes, without the testing package's report.
			return func(t *testing.T, _ string) {
				rowsReceipt(t, dir, "entered", "")
				rowsReceipt(t, dir, "exiting", "")
				syscall.Exit(0)
			}
		},
	},
	"row-leaves-child": {
		rows:     []string{"row-leaves-child"},
		receipts: []string{"entered", "ready", "held", "joined"},
		run: func(host *testing.T, dir string) func(*testing.T, string) {
			return func(t *testing.T, _ string) {
				rowsReceipt(t, dir, "entered", "")
				if t == host {
					rowsReceipt(t, dir, "undetermined", "the row runs on the host test itself, so no owner outlives the row's own cleanups")
					return
				}
				// The owner is a test of its own under the host test. Its body runs now, from its own goroutine,
				// until Parallel; it resumes after the host test's function returned, which is after the row, the
				// row's own cleanups and the check at the end of the row. It holds the stand-in until then.
				host.Run("owner-of-the-leftover-child", func(o *testing.T) {
					ctx, cancel := context.WithTimeout(o.Context(), nativeRowLimit)
					child, peer := rowsStandIn(ctx, o)
					cancel()
					rowsReceipt(o, dir, "ready", "")
					rowsReceipt(o, dir, "held", strconv.Itoa(child.cmd.Process.Pid))
					o.Parallel()
					deadline := time.Now().Add(nativeRowLimit)
					ctx, cancel = context.WithDeadline(o.Context(), deadline)
					defer cancel()
					rowsJoinStandIn(ctx, o, child, peer, deadline)
					rowsReceipt(o, dir, "joined", "")
				})
			}
		},
	},
	"row-never-returns": {
		rows:     []string{"row-never-returns"},
		receipts: []string{"entered", "blocking"},
		timed:    true,
		run: func(_ *testing.T, dir string) func(*testing.T, string) {
			// The row blocks on a read whose writer it keeps open. Only its backstop, later than both tested bounds,
			// ends the read; a row that ends that way records it, which fails the outer row.
			return func(t *testing.T, _ string) {
				rowsReceipt(t, dir, "entered", "")
				r, w, err := os.Pipe()
				if err != nil {
					rowsReceipt(t, dir, "undetermined", "no pipe for the blocking read: "+err.Error())
					t.Fatal(err)
				}
				closeAtCleanup(t, r)
				closeAtCleanup(t, w)
				if err := r.SetReadDeadline(time.Now().Add(rowsBackstop)); err != nil {
					rowsReceipt(t, dir, "undetermined", "no backstop for the blocking read: "+err.Error())
					t.Fatal(err)
				}
				rowsReceipt(t, dir, "blocking", strconv.FormatInt(time.Now().UnixNano(), 10))
				var buf [1]byte
				_, err = r.Read(buf[:])
				rowsReceipt(t, dir, "backstop", "")
				t.Errorf("neither tested bound ended this row; its read returned: %v", err)
			}
		},
	},
	"row-joins-child": {
		rows:     []string{"row-joins-child"},
		receipts: []string{"entered", "ready", "joined"},
		pass:     true,
		run: func(_ *testing.T, dir string) func(*testing.T, string) {
			// The control of row-leaves-child: the same stand-in, owned and joined by the row itself.
			return func(t *testing.T, _ string) {
				rowsReceipt(t, dir, "entered", "")
				deadline := time.Now().Add(nativeRowLimit)
				ctx, cancel := context.WithDeadline(t.Context(), deadline)
				defer cancel()
				child, peer := rowsStandIn(ctx, t)
				rowsReceipt(t, dir, "ready", "")
				rowsJoinStandIn(ctx, t, child, peer, deadline)
				rowsReceipt(t, dir, "joined", "")
			}
		},
	},
}

// TestIsolatedRowsHosted is the host test of TestIsolatedRowsThroughHost. In an ordinary run of the package it has
// no scenario and does nothing; a host process names its scenario in rowsScenarioKey, and a row process of a host
// finds it through the host's marker.
func TestIsolatedRowsHosted(t *testing.T) {
	if marker, ok := rowsMarked(t); ok {
		s, found := rowsHostScenarios[marker.scenario]
		if !found {
			t.Fatalf("fixture error: %q is no scenario of %s", marker.scenario, rowsHostTest)
		}
		RunIsolatedRows(t, s.rows, s.run(t, marker.receipts))
		return
	}
	scenario := os.Getenv(rowsScenarioKey)
	if scenario == "" {
		return
	}
	s, found := rowsHostScenarios[scenario]
	if !found {
		t.Fatalf("fixture error: %q is no scenario of %s", scenario, rowsHostTest)
	}
	// The outer row's private directory, which it named in TMPDIR, receives every progress record.
	receipts, ok := rowsInitial("TMPDIR")
	if !ok || receipts == "" {
		t.Fatalf("fixture error: the host process has no TMPDIR for its progress records")
	}
	rowsMark(t, scenario, receipts)
	// The venue guard of this process has run; the clock starts just before the row is launched.
	start, began := time.Now(), time.Now().UnixNano()
	defer func() {
		rowsReceipt(t, receipts, rowsHostTiming, strconv.FormatInt(began, 10)+" "+strconv.FormatInt(int64(time.Since(start)), 10))
	}()
	RunIsolatedRows(t, s.rows, func(t *testing.T, row string) {
		t.Errorf("the row %s ran in the host process %d", row, os.Getpid())
	})
}

// rowsHostOutcome is what the outer row reads from outside a host process.
type rowsHostOutcome struct {
	Code    int    // The exit status.
	Verdict string // PASS or FAIL from the last top-level result line of the host test, or empty without one.
	Named   []string
}

// rowsHostVerdict matches a top-level result line of rowsHostTest. A row process runs the same top-level test, so
// its own result line can appear too when the host relays row output; the host's line is the last, printed after
// its rows ended.
var rowsHostVerdict = regexp.MustCompile(`(?m)^--- (PASS|FAIL): ` + rowsHostTest + ` \(`)

// rowsNamed reports whether output holds row as a whole name, not as part of a longer one.
func rowsNamed(output, row string) bool {
	return regexp.MustCompile(`(^|[^A-Za-z0-9_-])` + regexp.QuoteMeta(row) + `($|[^A-Za-z0-9_-])`).MatchString(output)
}

// rowsHostLimit bounds a host process that runs rows rows: its venue guard and, for each row, the row's guard,
// the never-returning row's backstop (later than the outer bound) and the output wait, and a margin.
func rowsHostLimit(rows int) time.Duration {
	return rowsGuardBudget + time.Duration(rows)*(rowsGuardBudget+rowsBackstop+rowsWaitDelay) + rowsHostMargin
}

// rowsRunHost is the one direct launch of these tests. It runs this test binary as a host process selecting only
// rowsHostTest with scenario and returns, after the process's one Wait, its exit status, its verdict, the names of
// rows its output contains, and the progress records the host and its rows wrote.
func rowsRunHost(t *testing.T, scenario string) (rowsHostOutcome, map[string]string) {
	t.Helper()
	s, ok := rowsHostScenarios[scenario]
	if !ok {
		t.Fatalf("fixture error: %q is no scenario of %s", scenario, rowsHostTest)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	limit := rowsHostLimit(len(s.rows))
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^"+rowsHostTest+"$", "-test.v", "-test.count=1")
	cmd.Env = []string{rowsScenarioKey + "=" + scenario, "TMPDIR=" + dir}
	for _, key := range rowsAllowlist {
		if value, ok := os.LookupEnv(key); ok && key != "TMPDIR" {
			cmd.Env = append(cmd.Env, key+"="+value)
		}
	}
	cmd.WaitDelay = rowsWaitDelay
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	start := time.Now()
	err = cmd.Run()
	t.Logf("host process output after %v:\n%s", time.Since(start), out.String())
	var exit *exec.ExitError
	got := rowsHostOutcome{}
	switch {
	case ctx.Err() != nil:
		t.Fatalf("fixture error: the host process did not end within %v", limit)
	case err == nil:
	case errors.As(err, &exit) && exit.Exited():
		got.Code = exit.ExitCode()
	default:
		t.Fatalf("fixture error: the host process did not exit: %v", err)
	}
	if got.Code == rowsGuardRefused {
		t.Fatalf("infrastructure: the venue guard refused the host process")
	}
	if m := rowsHostVerdict.FindAllStringSubmatch(out.String(), -1); len(m) > 0 {
		got.Verdict = m[len(m)-1][1]
	}
	for _, row := range s.rows {
		if rowsNamed(out.String(), row) {
			got.Named = append(got.Named, row)
		}
	}
	return got, rowsReceipts(t, dir)
}

// rowsCheckReceipts requires the progress records that show the scenario reached the point under test. Without
// them the host's verdict says nothing about that point, which is UNDETERMINED, never an expected failure.
func rowsCheckReceipts(t *testing.T, s rowsHostScenario, receipts map[string]string) {
	t.Helper()
	if reason, ok := receipts["undetermined"]; ok {
		t.Errorf("UNDETERMINED: the scenario could not reach the point under test: %s", reason)
	}
	if _, ok := receipts["backstop"]; ok {
		t.Errorf("neither the row's own bound nor the parent's outer bound ended the blocked row; the scenario's backstop did")
	}
	var missing []string
	for _, name := range append(slices.Clone(s.receipts), rowsHostTiming) {
		if _, ok := receipts[name]; !ok {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		t.Errorf("UNDETERMINED: the progress records %v are missing, so the scenario is not shown to have reached the point under test", missing)
	}
}

// rowsCheckTiming requires the host's call of RunIsolatedRows to end before the row's outer bound, measured on the
// host's clock from just before the row's launch. A later end fails only when the row entered its blocking path
// early enough for its own bound to end it first.
func rowsCheckTiming(t *testing.T, receipts map[string]string) {
	t.Helper()
	began, took, okHost := strings.Cut(receipts[rowsHostTiming], " ")
	start, errStart := strconv.ParseInt(began, 10, 64)
	duration, errTook := strconv.ParseInt(took, 10, 64)
	blocking, errBlocking := strconv.ParseInt(receipts["blocking"], 10, 64)
	if !okHost || errStart != nil || errTook != nil || errBlocking != nil {
		t.Errorf("UNDETERMINED: the timing records are malformed (%q, %q)", receipts[rowsHostTiming], receipts["blocking"])
		return
	}
	call, entered := time.Duration(duration), time.Duration(blocking-start)
	switch {
	case call < rowsOuterBound:
	case entered+rowsWatchdog+rowsSchedulingMargin < rowsOuterBound:
		t.Errorf("RunIsolatedRows took %v, not less than the row's outer bound %v, although the row entered its blocking path %v after the call, leaving its own bound room to end it first", call, rowsOuterBound, entered)
	default:
		t.Errorf("UNDETERMINED: RunIsolatedRows took %v and the row entered its blocking path only %v after the call, so its own bound and the outer bound are not separated", call, entered)
	}
}

func TestIsolatedRowsThroughHost(t *testing.T) {
	tests := map[string]struct {
		scenario string
	}{
		"error: a row that reports a failure makes the host test fail": {
			scenario: "row-fails",
		},
		"error: a row that panics makes the host test fail": {
			scenario: "row-panics",
		},
		"error: a row process that exits with status zero without completing its row makes the host test fail": {
			scenario: "row-exits-zero",
		},
		"error: a row that leaves a live direct child behind its own cleanups makes the host test fail": {
			scenario: "row-leaves-child",
		},
		"error: a row that never returns makes the host test fail before the outer bound (slow row)": {
			scenario: "row-never-returns",
		},
		"success: a host whose one row joins its own stand-in exits zero": {
			scenario: "row-joins-child",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			s := rowsHostScenarios[tt.scenario]
			want := rowsHostOutcome{Code: rowsTestFailed, Verdict: "FAIL", Named: s.rows}
			if s.pass {
				want.Code, want.Verdict = 0, "PASS"
			}
			got, receipts := rowsRunHost(t, tt.scenario)
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("host process outcome mismatch (-want +got):\n%s", diff)
			}
			rowsCheckReceipts(t, s, receipts)
			if s.timed {
				rowsCheckTiming(t, receipts)
			}
		})
	}
}

func TestDirectChildPIDs(t *testing.T) {
	tests := map[string]struct {
		run func(ctx context.Context, t *testing.T, deadline time.Time)
	}{
		"success: no direct child gives an empty observation": {
			run: func(context.Context, *testing.T, time.Time) {},
		},
		"success: two live direct children are both observed": {
			run: func(ctx context.Context, t *testing.T, deadline time.Time) {
				first, firstPeer := rowsStandIn(ctx, t)
				second, secondPeer := rowsStandIn(ctx, t)
				got := rowsCensus(t)
				rowsJoinStandIn(ctx, t, first, firstPeer, deadline)
				rowsJoinStandIn(ctx, t, second, secondPeer, deadline)
				rowsObserve(t, got, first.cmd.Process.Pid, second.cmd.Process.Pid)
			},
		},
		"success: a live grandchild is not observed": {
			run: func(ctx context.Context, t *testing.T, deadline time.Time) {
				h := newNativeHarness(t)
				trial, child, _, _ := h.startRole(t, NativeStandIn, true)
				pid := child.cmd.Process.Pid
				standIn, err := trial.Accept(ctx, NativeStandIn)
				if err != nil {
					t.Fatalf("UNDETERMINED: no stand-in control connection (Accept): %v", err)
				}
				t.Cleanup(func() { _ = standIn.Close() })
				if standIn.PID() != pid {
					t.Fatalf("UNDETERMINED: the stand-in's peer process %d is not the owned process %d", standIn.PID(), pid)
				}
				if err := standIn.Admit(pid); err != nil {
					t.Fatalf("UNDETERMINED: the stand-in was not admitted: %v", err)
				}
				if _, err := standIn.ReadReady(ctx); err != nil {
					t.Fatalf("UNDETERMINED: no READY, the witness that the stand-in is live: %v", err)
				}
				spawned, err := standIn.Spawn(ctx)
				if err != nil {
					t.Fatalf("UNDETERMINED: the stand-in started no grandchild: %v", err)
				}
				grandchild, err := trial.Accept(ctx, NativeGrandchild)
				if err != nil {
					t.Fatalf("UNDETERMINED: no grandchild control connection (Accept): %v", err)
				}
				t.Cleanup(func() { _ = grandchild.Close() })
				if grandchild.PID() != spawned {
					t.Fatalf("UNDETERMINED: the grandchild's peer process %d is not the spawned process %d", grandchild.PID(), spawned)
				}
				if err := grandchild.Admit(spawned); err != nil {
					t.Fatalf("UNDETERMINED: the grandchild was not admitted: %v", err)
				}
				if _, err := grandchild.ReadReady(ctx); err != nil {
					t.Fatalf("UNDETERMINED: no READY, the witness that the grandchild is live: %v", err)
				}
				got := rowsCensus(t)
				// RELEASE reaching the grandchild, its end, and the stand-in's JOINED and exit 0 show that both
				// were live through the observation.
				if err := grandchild.Release(ctx); err != nil {
					t.Fatalf("UNDETERMINED: RELEASE of the grandchild failed, so it is not shown live through the observation: %v", err)
				}
				if err := nativeAwaitEnd(grandchild.conn, deadline); err != nil {
					t.Fatalf("UNDETERMINED: the grandchild's connection did not end after RELEASE: %v", err)
				}
				if _, err := standIn.Join(ctx); err != nil {
					t.Fatalf("UNDETERMINED: no JOINED from the stand-in: %v", err)
				}
				rowsJoinStandIn(ctx, t, child, standIn, deadline)
				rowsObserve(t, got, pid)
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			rowsObserve(t, rowsCensus(t))
			deadline := time.Now().Add(nativeRowLimit)
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			defer cancel()
			tt.run(ctx, t, deadline)
			rowsObserve(t, rowsCensus(t))
		})
	}
}

// rowsCensus returns DirectChildPIDs's observation. An error leaves no complete observation to judge.
func rowsCensus(t *testing.T) []int {
	t.Helper()
	got, err := DirectChildPIDs()
	if err != nil {
		t.Fatalf("UNDETERMINED: DirectChildPIDs gave no complete observation: %v", err)
	}
	return got
}

// rowsObserve requires a complete observation got to hold exactly the given processes.
func rowsObserve(t *testing.T, got []int, want ...int) {
	t.Helper()
	slices.Sort(want)
	if len(want) == 0 && len(got) == 0 {
		return
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("direct children mismatch (-want +got):\n%s", diff)
	}
}
