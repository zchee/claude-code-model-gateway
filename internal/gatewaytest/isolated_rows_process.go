// Copyright 2026 The claude-model-gateway Authors.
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

//go:build process

package gatewaytest

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const (
	// isolatedRowEnvKey is the single reserved environment entry carrying row dispatch and completion metadata.
	isolatedRowEnvKey = "MODEL_GATEWAY_TEST_ISOLATED_ROW"
	// isolatedRowWatchdog bounds a row inside its subprocess, from before row work through cleanup.
	isolatedRowWatchdog = 90 * time.Second
	// isolatedRowOuterBound bounds a row subprocess from launch, covering the 33 s venue guard and 90 s watchdog.
	isolatedRowOuterBound = 130 * time.Second
	// isolatedRowWaitDelay bounds pipe drain after a row subprocess is forcibly terminated.
	isolatedRowWaitDelay = 5 * time.Second
	// isolatedRowExceeded is the exit status a row subprocess writes on watchdog expiry without blocking on I/O.
	isolatedRowExceeded = 86
	// isolatedRowGuardRefused is the exit status reported by internal/venue when the venue check refuses execution.
	isolatedRowGuardRefused = 97
)

// isolatedRowAllowlist names the environment keys a row subprocess may inherit from its parent, including
// MODEL_GATEWAY_TEST_NATIVE_IMAGE (declared in Unix-only native fixture code).
var isolatedRowAllowlist = []string{
	"HOME",
	"PATH",
	"TMPDIR",
	"USER",
	"LOGNAME",
	"GOCOVERDIR",
	"MODEL_GATEWAY_TEST_NATIVE_IMAGE",
}

type isolatedRowDispatch struct {
	Test           string `json:"test"`
	RowHex         string `json:"row_hex"`
	Done           string `json:"done"`
	Token          string `json:"token"`
	NetNS          bool   `json:"netns,omitempty"`
	ParentNetNSIno uint64 `json:"parent_netns_ino,omitempty"`
}

var (
	isolatedRowMu         sync.Mutex
	isolatedRowActive     bool
	isolatedRowDispatched bool
)

// RunIsolatedRows runs each named row in a separate invocation of the current top-level test and requires the selected row to finish and pass.
func RunIsolatedRows(t *testing.T, rows []string, run func(t *testing.T, row string)) {
	runIsolatedRowsWith(t, rows, false, run)
}

// RunIsolatedNetNSRows runs each named row in a separate invocation inside an isolated Linux network namespace and requires the selected row to finish and pass.
func RunIsolatedNetNSRows(t *testing.T, rows []string, run func(t *testing.T, row string)) {
	runIsolatedRowsWith(t, rows, true, run)
}

func runIsolatedRowsWith(t *testing.T, rows []string, netns bool, run func(t *testing.T, row string)) {
	if t == nil {
		panic("gatewaytest.RunIsolatedRows: nil *testing.T")
	}
	t.Helper()

	topTest := t.Name()
	if topTest == "" || strings.Contains(topTest, "/") {
		t.Fatalf("gatewaytest.RunIsolatedRows requires a top-level test, got %q", topTest)
	}
	if run == nil {
		t.Fatal("gatewaytest.RunIsolatedRows requires a non-nil row function")
	}
	if len(rows) == 0 {
		t.Fatal("gatewaytest.RunIsolatedRows requires at least one row")
	}
	known := make(map[string]struct{}, len(rows))
	for _, row := range rows {
		if row == "" {
			t.Fatal("gatewaytest.RunIsolatedRows: empty row name")
		}
		if _, dup := known[row]; dup {
			t.Fatalf("gatewaytest.RunIsolatedRows: duplicate row name %q", row)
		}
		known[row] = struct{}{}
	}

	isolatedRowMu.Lock()
	if isolatedRowActive {
		isolatedRowMu.Unlock()
		t.Fatal("gatewaytest.RunIsolatedRows: recursive invocation is not allowed")
	}
	isolatedRowActive = true
	isolatedRowMu.Unlock()
	defer func() {
		isolatedRowMu.Lock()
		isolatedRowActive = false
		isolatedRowMu.Unlock()
	}()

	// Read only the reserved selector key here; child mode dispatches the selected row without spawning subprocesses.
	if raw, marked := syscall.Getenv(isolatedRowEnvKey); marked {
		isolatedRowMu.Lock()
		alreadyDispatched := isolatedRowDispatched
		isolatedRowDispatched = true
		isolatedRowMu.Unlock()
		if alreadyDispatched {
			t.Fatal("gatewaytest.RunIsolatedRows: recursive row dispatch in child process")
		}
		runIsolatedRowChild(t, topTest, known, raw, run)
		return
	}

	runIsolatedRowsParent(t, topTest, rows, netns)
}

func runIsolatedRowChild(t *testing.T, topTest string, known map[string]struct{}, raw string, run func(t *testing.T, row string)) {
	t.Helper()

	var d isolatedRowDispatch
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		t.Fatalf("gatewaytest.RunIsolatedRows: malformed row selector: %v", err)
	}
	rowBytes, err := hex.DecodeString(d.RowHex)
	if err != nil {
		t.Fatalf("gatewaytest.RunIsolatedRows: malformed row name in selector: %v", err)
	}
	row := string(rowBytes)
	if d.Test == "" || d.Test != topTest {
		t.Fatalf("gatewaytest.RunIsolatedRows: selector test %q does not match running test %q", d.Test, topTest)
	}
	if row == "" {
		t.Fatal("gatewaytest.RunIsolatedRows: selector names an empty row")
	}
	if _, ok := known[row]; !ok {
		t.Fatalf("gatewaytest.RunIsolatedRows: selector names unknown row %q for %s", row, topTest)
	}
	if d.Done == "" || !filepath.IsAbs(d.Done) || filepath.Clean(d.Done) != d.Done || d.Token == "" {
		t.Fatal("gatewaytest.RunIsolatedRows: malformed completion target in selector")
	}
	if d.NetNS {
		if err := enterIsolatedNetNS(d.ParentNetNSIno); err != nil {
			t.Errorf("isolated row %q: enter network namespace: %v", row, err)
			return
		}
	}

	watchdog := time.AfterFunc(isolatedRowWatchdog, func() {
		os.Exit(isolatedRowExceeded)
	})
	t.Cleanup(func() {
		watchdog.Stop()
	})

	var ran, completed, subFailed atomic.Bool
	ok := t.Run(row, func(subT *testing.T) {
		ran.Store(true)
		subT.Cleanup(func() {
			if subT.Failed() || subT.Skipped() {
				subFailed.Store(true)
			}
			completed.Store(true)
		})
		run(subT, row)
	})
	if !ran.Load() || !completed.Load() {
		t.Errorf("isolated row %q did not finish synchronously within its subtest", row)
		return
	}
	if !ok || subFailed.Load() {
		t.Errorf("isolated row %q failed", row)
		return
	}

	children, err := DirectChildPIDs()
	if err != nil {
		t.Errorf("isolated row %q: direct child observation failed after cleanup: %v", row, err)
		return
	}
	if len(children) != 0 {
		t.Errorf("isolated row %q: left surviving direct child process(es) %v after cleanup", row, children)
		return
	}
	if t.Failed() {
		return
	}

	f, err := os.OpenFile(d.Done, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Errorf("isolated row %q: create completion marker: %v", row, err)
		return
	}
	_, writeErr := f.WriteString(d.Token)
	if err := errors.Join(writeErr, f.Close()); err != nil {
		t.Errorf("isolated row %q: write completion marker: %v", row, err)
		return
	}
	t.Logf("isolated row completed: %s", row)
}

func runIsolatedRowsParent(t *testing.T, topTest string, rows []string, netns bool) {
	t.Helper()

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("gatewaytest.RunIsolatedRows: resolve test executable: %v", err)
	}
	markerDir := t.TempDir()

	// Forward only the explicit allowlist from the live process environment so t.Setenv overrides apply without inheriting ambient entries.
	baseEnv := make([]string, 0, len(isolatedRowAllowlist)+1)
	for _, key := range isolatedRowAllowlist {
		if val, ok := syscall.Getenv(key); ok {
			baseEnv = append(baseEnv, key+"="+val)
		}
	}

	args := []string{
		"-test.run=^" + regexp.QuoteMeta(topTest) + "$",
		"-test.count=1",
		"-test.v=true",
	}
	if testing.CoverMode() != "" {
		if f := flag.Lookup("test.gocoverdir"); f != nil && f.Value.String() != "" {
			args = append(args, "-test.gocoverdir="+f.Value.String())
		}
	}

	for i, row := range rows {
		t.Run(row, func(subT *testing.T) {
			token := rand.Text()
			donePath := filepath.Join(markerDir, fmt.Sprintf("done-%d-%s", i, token))

			ctx, cancel := context.WithTimeout(subT.Context(), isolatedRowOuterBound)
			defer cancel()

			cmd := exec.CommandContext(ctx, exe, args...)
			var parentNetNSIno uint64
			if netns {
				var nsErr error
				parentNetNSIno, nsErr = configureIsolatedNetNSCmd(cmd)
				if nsErr != nil {
					subT.Fatalf("isolated row %q: configure isolated network namespace: %v", row, nsErr)
				}
			}

			payload, err := json.Marshal(isolatedRowDispatch{
				Test:           topTest,
				RowHex:         hex.EncodeToString([]byte(row)),
				Done:           donePath,
				Token:          token,
				NetNS:          netns,
				ParentNetNSIno: parentNetNSIno,
			})
			if err != nil {
				subT.Fatalf("isolated row %q: encode selector: %v", row, err)
			}

			cmd.Env = append(slices.Clone(baseEnv), isolatedRowEnvKey+"="+string(payload))
			cmd.WaitDelay = isolatedRowWaitDelay
			var out bytes.Buffer
			cmd.Stdout, cmd.Stderr = &out, &out

			res := runCommandWithProcessGroup(ctx, cmd)
			if !res.started {
				subT.Errorf("isolated row %q: start subprocess: %v", row, res.err)
				return
			}
			err = res.err
			if ctxErr := ctx.Err(); ctxErr != nil {
				err = errors.Join(ctxErr, err)
			}
			if res.canceledByCmd && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				err = errors.Join(context.Canceled, err)
			}
			subT.Logf("isolated row %q output:\n%s", row, out.String())
			if res.observationErr != nil {
				subT.Logf("isolated row %q: %v", row, res.observationErr)
			}

			parentCancelled := subT.Context().Err() != nil
			outerTimedOut := ctx.Err() != nil
			var exit *exec.ExitError
			switch {
			case parentCancelled:
				subT.Errorf("isolated row %q: parent context cancelled: %v", row, subT.Context().Err())
			case outerTimedOut:
				subT.Errorf("isolated row %q: did not end within outer bound %v: %v", row, isolatedRowOuterBound, err)
			case errors.As(err, &exit) && exit.Exited() && exit.ExitCode() == isolatedRowGuardRefused:
				subT.Errorf("isolated row %q: infrastructure: venue guard refused row process (exit %d)", row, isolatedRowGuardRefused)
			case errors.As(err, &exit) && exit.Exited() && exit.ExitCode() == isolatedRowExceeded:
				subT.Errorf("isolated row %q: exceeded child watchdog bound %v (exit %d)", row, isolatedRowWatchdog, isolatedRowExceeded)
			case err != nil:
				subT.Errorf("isolated row %q: row process failed: %v", row, err)
			default:
				data, readErr := os.ReadFile(donePath)
				if readErr != nil || string(data) != token || !bytes.Contains(out.Bytes(), []byte("--- PASS: "+topTest+" ")) {
					subT.Errorf("isolated row %q: row process exited zero without completing row (marker err=%v)", row, readErr)
				}
			}
		})
	}
}

// DirectChildPIDs returns the sorted process IDs of the caller's direct children, including unreaped children, from a complete non-consuming observation or returns an error.
func DirectChildPIDs() ([]int, error) {
	return directChildPIDs()
}
