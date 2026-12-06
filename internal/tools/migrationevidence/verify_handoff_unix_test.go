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

//go:build linux || darwin

package main

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

func buildTestOraclePipe(t *testing.T, s *privVerTSpecimen, stageDev, stageIno uint64, observerUID uint32) (*os.File, func()) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	payload := privateOraclePayload{
		Schema:               1,
		RunID:                s.source.runID,
		Attempt:              s.source.attempt,
		StageDev:             stageDev,
		StageIno:             stageIno,
		RecipeDigest:         s.source.recipeDigest,
		ObserverUID:          observerUID,
		ExpectedServiceUID:   s.oracle.ExpectedServiceUID,
		ExpectedRunner:       s.oracle.ExpectedRunner,
		ExpectedOS:           s.oracle.ExpectedOS,
		ExpectedGo:           s.oracle.ExpectedGo,
		ExpectedNode:         s.oracle.ExpectedNode,
		ExpectedAjv:          s.oracle.ExpectedAjv,
		ExpectedSourceCommit: s.oracle.ExpectedSourceCommit,
		ExpectedSourceTree:   s.oracle.ExpectedSourceTree,
		ExpectedPluginTree:   s.oracle.ExpectedPluginTree,
		ExpectedPackage:      s.oracle.ExpectedPackage,
		ExpectedUnit:         s.oracle.ExpectedUnit,
		ExpectedFilterDigest: s.oracle.ExpectedFilterDigest,
		MinProjectionRows:    s.oracle.MinProjectionRows,
	}
	data, err := json.Marshal(&payload)
	if err != nil {
		_ = r.Close()
		_ = w.Close()
		t.Fatalf("marshal oracle payload: %v", err)
	}
	data = append(data, '\n')
	if _, err := w.Write(data); err != nil {
		_ = r.Close()
		_ = w.Close()
		t.Fatalf("write oracle pipe: %v", err)
	}
	_ = w.Close()
	return r, func() { _ = r.Close() }
}

func TestRunVerifyDescriptorHandoff(t *testing.T) {
	t.Run("error: unset observer env refuses with fixed message", func(t *testing.T) {
		s := privVerTNewGoldenSpecimen(t)
		t.Setenv(observerFDEnv, "")
		t.Setenv(oracleFDEnv, "")
		var stderr bytes.Buffer
		inv := invocation{
			operation: operationVerify,
			evidence:  s.fx.evidence,
			revision:  rehEvTRevision,
			stage:     s.stage,
		}
		got := runVerifyFromEnv(inv, &stderr)
		if got != statusRefused {
			t.Fatalf("status = %d, want %d", got, statusRefused)
		}
		const want = "migration-evidence: the independent checks of the stage are not available; nothing is verified\n"
		if stderr.String() != want {
			t.Fatalf("stderr = %q, want %q", stderr.String(), want)
		}
		if _, err := os.Lstat(filepath.Join(s.fx.evidence, "status")); !os.IsNotExist(err) {
			t.Fatalf("status file must not be created, stat err=%v", err)
		}
	})

	t.Run("error: invalid descriptor number refuses", func(t *testing.T) {
		s := privVerTNewGoldenSpecimen(t)
		t.Setenv(observerFDEnv, "99999")
		t.Setenv(oracleFDEnv, "99998")
		var stderr bytes.Buffer
		inv := invocation{
			operation: operationVerify,
			evidence:  s.fx.evidence,
			revision:  rehEvTRevision,
			stage:     s.stage,
		}
		got := runVerifyFromEnv(inv, &stderr)
		if got != statusRefused {
			t.Fatalf("status = %d, want %d", got, statusRefused)
		}
		const want = "migration-evidence: the independent checks of the stage are not available; nothing is verified\n"
		if stderr.String() != want {
			t.Fatalf("stderr = %q, want %q", stderr.String(), want)
		}
	})

	t.Run("error: non-0700 observation root is refused", func(t *testing.T) {
		s := privVerTNewGoldenSpecimen(t)
		if err := os.Chmod(s.observation, 0o755); err != nil {
			t.Fatalf("chmod observation: %v", err)
		}
		oraclePipe, cleanup := buildTestOraclePipe(t, s, s.source.stageDev, s.source.stageIno, uint32(os.Geteuid()))
		defer cleanup()
		var stderr bytes.Buffer
		inv := invocation{
			operation: operationVerify,
			evidence:  s.fx.evidence,
			revision:  rehEvTRevision,
			stage:     s.stage,
		}
		got := runVerifyWithDescriptors(inv, int(s.source.root.Fd()), int(oraclePipe.Fd()), &stderr)
		if got != statusRefused {
			t.Fatalf("status = %d, want %d", got, statusRefused)
		}
		if stderr.String() != "migration-evidence: invalid observation source\n" {
			t.Fatalf("stderr = %q, want invalid observation source", stderr.String())
		}
	})

	t.Run("error: stage inode mismatch in oracle is refused", func(t *testing.T) {
		s := privVerTNewGoldenSpecimen(t)
		oraclePipe, cleanup := buildTestOraclePipe(t, s, s.source.stageDev, s.source.stageIno+1, uint32(os.Geteuid()))
		defer cleanup()
		var stderr bytes.Buffer
		inv := invocation{
			operation: operationVerify,
			evidence:  s.fx.evidence,
			revision:  rehEvTRevision,
			stage:     s.stage,
		}
		got := runVerifyWithDescriptors(inv, int(s.source.root.Fd()), int(oraclePipe.Fd()), &stderr)
		if got != statusRefused {
			t.Fatalf("status = %d, want %d", got, statusRefused)
		}
		if stderr.String() != "migration-evidence: invalid observation source\n" {
			t.Fatalf("stderr = %q, want invalid observation source", stderr.String())
		}
	})

	t.Run("success: authentic preopened observation root and oracle pipe verify specimen", func(t *testing.T) {
		s := privVerTNewGoldenSpecimen(t)
		oraclePipe, cleanup := buildTestOraclePipe(t, s, s.source.stageDev, s.source.stageIno, uint32(os.Geteuid()))
		defer cleanup()
		var stderr bytes.Buffer
		inv := invocation{
			operation: operationVerify,
			evidence:  s.fx.evidence,
			revision:  rehEvTRevision,
			stage:     s.stage,
		}
		got := runVerifyWithDescriptors(inv, int(s.source.root.Fd()), int(oraclePipe.Fd()), &stderr)
		if got != 0 {
			t.Fatalf("status = %d, want 0 (stderr=%q)", got, stderr.String())
		}
		if stderr.Len() != 0 {
			t.Fatalf("stderr = %q, want empty", stderr.String())
		}
		statusData, err := os.ReadFile(filepath.Join(s.fx.evidence, "status"))
		if err != nil {
			t.Fatalf("read status: %v", err)
		}
		if string(statusData) != privateExpectedStatus {
			t.Fatalf("status = %q, want %q", string(statusData), privateExpectedStatus)
		}
		var st unix.Stat_t
		if err := unix.Lstat(filepath.Join(s.fx.evidence, "status"), &st); err != nil {
			t.Fatalf("lstat status: %v", err)
		}
		if uint32(st.Mode)&0o7777 != 0o600 || uint64(st.Nlink) != 1 {
			t.Fatalf("status mode=%#o nlink=%d, want 0600 and 1", uint32(st.Mode)&0o7777, st.Nlink)
		}
	})

	t.Run("success: stable role accepts migration hard-link count > 1 while non-stable rejects", func(t *testing.T) {
		s := privVerTNewGoldenSpecimen(t)
		linked := strings.Replace(string(s.records["images.jsonl"]), `"nlink":1`, `"nlink":2`, 2)
		privVerTRewriteFile(t, s.observation, "images.jsonl", []byte(linked), s.fx)
		oraclePipe, cleanup := buildTestOraclePipe(t, s, s.source.stageDev, s.source.stageIno, uint32(os.Geteuid()))
		defer cleanup()
		var stderr bytes.Buffer
		inv := invocation{
			operation: operationVerify,
			evidence:  s.fx.evidence,
			revision:  rehEvTRevision,
			stage:     s.stage,
		}
		if got := runVerifyWithDescriptors(inv, int(s.source.root.Fd()), int(oraclePipe.Fd()), &stderr); got != 0 {
			t.Fatalf("stable nlink=2 status = %d, want 0 (stderr=%q)", got, stderr.String())
		}

		s2 := privVerTNewGoldenSpecimen(t)
		nonStable := strings.Replace(string(s2.records["images.jsonl"]), `"role":"stable"`, `"role":"launcher"`, 1)
		nonStable = strings.Replace(nonStable, `"nlink":1`, `"nlink":2`, 2)
		privVerTRewriteFile(t, s2.observation, "images.jsonl", []byte(nonStable), s2.fx)
		oraclePipe2, cleanup2 := buildTestOraclePipe(t, s2, s2.source.stageDev, s2.source.stageIno, uint32(os.Geteuid()))
		defer cleanup2()
		var stderr2 bytes.Buffer
		inv2 := invocation{
			operation: operationVerify,
			evidence:  s2.fx.evidence,
			revision:  rehEvTRevision,
			stage:     s2.stage,
		}
		if got := runVerifyWithDescriptors(inv2, int(s2.source.root.Fd()), int(oraclePipe2.Fd()), &stderr2); got != statusRefused {
			t.Fatalf("non-stable nlink=2 status = %d, want %d", got, statusRefused)
		}
		if stderr2.String() != "migration-evidence: "+privateClassFileMismatch+"\n" {
			t.Fatalf("stderr = %q, want file observation mismatch", stderr2.String())
		}
	})

	t.Run("success: forced-old slot validates go health port against main slot ports and rejects arbitrary port", func(t *testing.T) {
		runWithPort := func(healthPort string) (int, string) {
			s := privVerTNewGoldenSpecimen(t)
			forcedSlot := strings.Replace(string(s.records["slots.jsonl"]), `"slot":"main","purpose":"main"`, `"slot":"forced-clone","purpose":"forced-old"`, 1)
			forcedSlot = strings.Replace(forcedSlot, `[41001,41002,41003,41004]`, `[42001,42002,42003,42004]`, 1)
			privVerTRewriteFile(t, s.observation, "slots.jsonl", append(bytes.Clone(s.records["slots.jsonl"]), []byte(forcedSlot)...), s.fx)

			forcedState := strings.Replace(string(s.records["states.jsonl"]), `"slot":"main"`, `"slot":"forced-clone"`, 1)
			forcedState = strings.Replace(forcedState, `"port":41001`, `"port":`+healthPort, 1)
			privVerTRewriteFile(t, s.observation, "states.jsonl", []byte(forcedState), s.fx)

			oraclePipe, cleanup := buildTestOraclePipe(t, s, s.source.stageDev, s.source.stageIno, uint32(os.Geteuid()))
			defer cleanup()
			var stderr bytes.Buffer
			inv := invocation{
				operation: operationVerify,
				evidence:  s.fx.evidence,
				revision:  rehEvTRevision,
				stage:     s.stage,
			}
			return runVerifyWithDescriptors(inv, int(s.source.root.Fd()), int(oraclePipe.Fd()), &stderr), stderr.String()
		}

		if code, errOut := runWithPort("41001"); code != 0 {
			t.Fatalf("forced-old with main slot port status = %d, want 0 (stderr=%q)", code, errOut)
		}
		if code, errOut := runWithPort("43001"); code != statusRefused || errOut != "migration-evidence: "+privateClassLifecycleMismatch+"\n" {
			t.Fatalf("forced-old with arbitrary port status=%d stderr=%q, want lifecycle mismatch", code, errOut)
		}
	})
}

// The two logical budgets the deterministic rows inject into the oracle read. They are measured on the row's own
// clock, which moves only when the reader waits, so no real time passes; they differ, so a reader that waits any fixed
// budget instead of the injected one fails at least one of them.
const (
	evVerTOracleBudget       = 7 * time.Second
	evVerTOracleSecondBudget = 13 * time.Second
)

// evVerTOracleIntegrationWait is the wait the rows whose oracle ends inject with the real clock; those rows never
// reach it.
const evVerTOracleIntegrationWait = 5 * time.Second

// evVerTOracleRelease bounds, in real time, how long a row lets the call run before it closes its pipe's writer
// itself. It is cleanup only and scores nothing: it gives a reader that blocks in a read its end of file, so the row
// can join the call, and the fail-stop watchdog of the private rows bounds that join. Whether the release fires says
// nothing about the reader's deadline; the logical clock's wait trace does.
const evVerTOracleRelease = 3 * time.Second

// evVerTPipePrewrite bounds what a row writes into an oracle pipe before the call. An empty pipe on the guarded Linux
// venue holds far more (and so does one on macOS), so the write completes without a reader there; this is not a
// bound every POSIX system guarantees.
const evVerTPipePrewrite = 4096

// evVerTClockStart is where every row's logical clock starts.
var evVerTClockStart = time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)

// evVerTClock is a per-call clock and readiness wait for the oracle read, driven by a staged readiness sequence
// rather than by the descriptor: it never looks at the pipe, so the row's own release of the writer cannot turn the
// intended state, no end of file, into one. As many waits as ready counts answer ready at once and leave the clock
// where it is: one for a pipe that holds a document, for its initial read, and none for an empty pipe. Every later
// wait answers not ready, records the remaining time it was given and advances the clock without sleeping: by
// firstStep on the first such answer when firstStep is set, so the reader must wait again for the rest, and otherwise
// by all of it, as a wait that runs out would.
type evVerTClock struct {
	at        time.Time
	ready     int
	firstStep time.Duration
	waits     []time.Duration
}

func (c *evVerTClock) now() time.Time { return c.at }

func (c *evVerTClock) waitReady(_ int, remaining time.Duration) (bool, error) {
	if c.ready > 0 {
		c.ready--
		return true, nil
	}
	step := remaining
	if len(c.waits) == 0 && c.firstStep != 0 {
		step = c.firstStep
	}
	c.waits = append(c.waits, remaining)
	c.at = c.at.Add(step)
	return false, nil
}

// evVerTOracleDocument returns the specimen's oracle as one compact JSON object and a line feed. Its values come from
// the specimen's source and oracle, which the rows build from literals.
func evVerTOracleDocument(t *testing.T, s *privVerTSpecimen) []byte {
	t.Helper()
	payload := privateOraclePayload{
		Schema:               1,
		RunID:                s.source.runID,
		Attempt:              s.source.attempt,
		StageDev:             s.source.stageDev,
		StageIno:             s.source.stageIno,
		RecipeDigest:         s.source.recipeDigest,
		ObserverUID:          uint32(os.Geteuid()),
		ExpectedServiceUID:   s.oracle.ExpectedServiceUID,
		ExpectedRunner:       s.oracle.ExpectedRunner,
		ExpectedOS:           s.oracle.ExpectedOS,
		ExpectedGo:           s.oracle.ExpectedGo,
		ExpectedNode:         s.oracle.ExpectedNode,
		ExpectedAjv:          s.oracle.ExpectedAjv,
		ExpectedSourceCommit: s.oracle.ExpectedSourceCommit,
		ExpectedSourceTree:   s.oracle.ExpectedSourceTree,
		ExpectedPluginTree:   s.oracle.ExpectedPluginTree,
		ExpectedPackage:      s.oracle.ExpectedPackage,
		ExpectedUnit:         s.oracle.ExpectedUnit,
		ExpectedFilterDigest: s.oracle.ExpectedFilterDigest,
		MinProjectionRows:    s.oracle.MinProjectionRows,
	}
	data, err := json.Marshal(&payload)
	if err != nil {
		t.Fatalf("fixture fault: marshal the oracle payload: %v", err)
	}
	return append(data, '\n')
}

// evVerTPadded returns doc with spaces inserted before its final line feed so that it holds exactly size bytes. JSON
// allows whitespace after a value, so the padded document decodes to the same payload.
func evVerTPadded(t *testing.T, doc []byte, size int) []byte {
	t.Helper()
	body, ok := bytes.CutSuffix(doc, []byte{'\n'})
	if !ok || len(doc) > size {
		t.Fatalf("fixture fault: a document of %d bytes cannot be padded to %d", len(doc), size)
	}
	out := append(bytes.Clone(body), bytes.Repeat([]byte{' '}, size-len(doc))...)
	return append(out, '\n')
}

// evVerTOracleFile writes data to a fresh 0600 file in a private directory of its own and returns a read descriptor
// of it, closed when the row ends.
func evVerTOracleFile(t *testing.T, data []byte) int {
	t.Helper()
	dir := rehEvTRoot(t)
	rehEvTCreate(t, dir, "oracle", data, 0o600)
	fd, err := unix.Open(filepath.Join(dir, "oracle"), unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("fixture fault: open the oracle file: %v", err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	return fd
}

// evVerTOraclePipe writes data into a fresh pipe and returns the read descriptor and a function that closes the
// writer, at most once. Unless keepOpen is set the writer is closed at once, so the reader sees end of file after
// data. The writer is also closed when the row's context ends, and both ends in the row's cleanup, so no writer
// outlives the row on any path.
func evVerTOraclePipe(t *testing.T, data []byte, keepOpen bool) (int, func()) {
	t.Helper()
	if len(data) > evVerTPipePrewrite {
		t.Fatalf("fixture fault: %d bytes do not fit the %d bytes a pipe is guaranteed to hold", len(data), evVerTPipePrewrite)
	}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("fixture fault: pipe: %v", err)
	}
	var once sync.Once
	closeWriter := func() { once.Do(func() { _ = w.Close() }) }
	stop := context.AfterFunc(t.Context(), closeWriter)
	t.Cleanup(func() {
		stop()
		closeWriter()
		_ = r.Close()
	})
	if n, err := w.Write(data); err != nil || n != len(data) {
		t.Fatalf("fixture fault: write %d of %d bytes into the oracle pipe: %v", n, len(data), err)
	}
	if !keepOpen {
		closeWriter()
	}
	return int(r.Fd()), closeWriter
}

// evVerTOracleCall is what one oracle row's call returned.
type evVerTOracleCall struct {
	status   int
	panicked any
}

// evVerTRunOracle runs call on its own goroutine after a synchronized start. When it has not returned by release,
// the row closes the writer itself, as cleanup only: nothing is scored on it. The row then joins the call in every
// case, so no reader outlives it; the fail-stop watchdog, armed for the whole call, bounds the join.
func evVerTRunOracle(t *testing.T, release time.Duration, closeWriter func(), call func() int) evVerTOracleCall {
	t.Helper()
	disarm := rehEvPrivTArm()
	defer disarm()
	started := make(chan struct{})
	done := make(chan evVerTOracleCall, 1)
	go func() {
		var r evVerTOracleCall
		defer func() {
			if v := recover(); v != nil {
				r.panicked = v
			}
			done <- r
		}()
		close(started)
		r.status = call()
	}()
	<-started
	timer := time.NewTimer(release)
	defer timer.Stop()
	select {
	case res := <-done:
		return res
	case <-timer.C:
		closeWriter()
		return <-done
	}
}

func TestRunVerifyOracleBound(t *testing.T) {
	type oracle struct {
		data  []byte
		limit int
	}
	tests := map[string]struct {
		// pipe hands the oracle over a pipe; otherwise over a regular file.
		pipe bool
		// keepOpen leaves the pipe's writer open; the call must then refuse when its budget runs out.
		keepOpen bool
		// budget, when set, is injected with the row's logical clock and wait (evVerTClock), whose staged readiness
		// answers ready once for the bytes the pipe holds and never after; the row then requires exactly the waits in
		// wantWaits, each given the time left, after those bytes. Otherwise the row injects
		// evVerTOracleIntegrationWait with the reader's own clock and wait.
		budget time.Duration
		// firstStep, when set, is how far the logical clock moves on the first not-ready answer (evVerTClock).
		firstStep time.Duration
		wantWaits []time.Duration
		// production calls runVerifyWithDescriptors with its own bound; otherwise the row injects limit and wait into
		// runVerifyWithDescriptorsBounded.
		production bool
		arrange    func(t *testing.T, doc []byte) oracle
		wantStatus int
	}{
		// Catches a reader that refuses a payload exactly at its byte limit: the regular file holds the document and
		// nothing else, and the limit is its size.
		"success: regular oracle of exactly the byte limit reaches verification": {
			arrange: func(_ *testing.T, doc []byte) oracle { return oracle{data: doc, limit: len(doc)} },
		},
		// The same over a pipe whose writer is closed, so the reader sees end of file right after the limit.
		"success: pipe oracle of exactly the byte limit with end of file reaches verification": {
			pipe:    true,
			arrange: func(_ *testing.T, doc []byte) oracle { return oracle{data: doc, limit: len(doc)} },
		},
		// Catches a reader that stops at the limit and decodes what it has: one space before the line feed makes the
		// payload one byte longer than the limit while the first limit bytes still decode.
		"error: regular oracle one byte over the byte limit": {
			arrange: func(t *testing.T, doc []byte) oracle {
				return oracle{data: evVerTPadded(t, doc, len(doc)+1), limit: len(doc)}
			},
			wantStatus: statusRefused,
		},
		// The same over a pipe.
		"error: pipe oracle one byte over the byte limit": {
			pipe: true,
			arrange: func(t *testing.T, doc []byte) oracle {
				return oracle{data: evVerTPadded(t, doc, len(doc)+1), limit: len(doc)}
			},
			wantStatus: statusRefused,
		},
		// Catches a reader that stops at the end of the first JSON value: the file holds the document twice, within
		// the limit.
		"error: regular oracle holding a second JSON value": {
			arrange: func(_ *testing.T, doc []byte) oracle {
				return oracle{data: append(bytes.Clone(doc), doc...), limit: 2 * len(doc)}
			},
			wantStatus: statusRefused,
		},
		// The same over a pipe whose writer is closed.
		"error: pipe oracle holding a second JSON value": {
			pipe: true,
			arrange: func(_ *testing.T, doc []byte) oracle {
				return oracle{data: append(bytes.Clone(doc), doc...), limit: 2 * len(doc)}
			},
			wantStatus: statusRefused,
		},
		// Catches a reader that waits without a deadline, or with a budget of its own, and one that gives up on the
		// first not-ready answer: the writer stays open and writes nothing, the first wait runs out after half of the
		// first budget, so the reader must wait again for the remaining half and then refuse.
		"error: pipe oracle with the writer open and no bytes waits the first budget and refuses": {
			pipe: true, keepOpen: true, budget: evVerTOracleBudget, firstStep: evVerTOracleBudget / 2,
			wantWaits:  []time.Duration{evVerTOracleBudget, evVerTOracleBudget / 2},
			arrange:    func(_ *testing.T, _ []byte) oracle { return oracle{limit: 65536} },
			wantStatus: statusRefused,
		},
		// The same with the second budget: a reader with any fixed budget fails one of the two.
		"error: pipe oracle with the writer open and no bytes waits the second budget and refuses": {
			pipe: true, keepOpen: true, budget: evVerTOracleSecondBudget,
			wantWaits:  []time.Duration{evVerTOracleSecondBudget},
			arrange:    func(_ *testing.T, _ []byte) oracle { return oracle{limit: 65536} },
			wantStatus: statusRefused,
		},
		// Catches a reader that declares end of file once the bytes decode: one valid document far below the limit,
		// and the writer stays open, so after the document the reader waits the whole first budget and refuses.
		"error: pipe oracle with one valid document and no end of file waits the first budget and refuses": {
			pipe: true, keepOpen: true, budget: evVerTOracleBudget,
			wantWaits:  []time.Duration{evVerTOracleBudget},
			arrange:    func(_ *testing.T, doc []byte) oracle { return oracle{data: doc, limit: 65536} },
			wantStatus: statusRefused,
		},
		// The same with the second budget.
		"error: pipe oracle with one valid document and no end of file waits the second budget and refuses": {
			pipe: true, keepOpen: true, budget: evVerTOracleSecondBudget,
			wantWaits:  []time.Duration{evVerTOracleSecondBudget},
			arrange:    func(_ *testing.T, doc []byte) oracle { return oracle{data: doc, limit: 65536} },
			wantStatus: statusRefused,
		},
		// Catches a reader that takes reaching the limit for the end of the payload: a complete valid document of
		// exactly the limit, the writer stays open, and the reader must still wait for end of file, the whole budget,
		// and refuse. A reader that returns at the limit without that wait fails here.
		"error: pipe oracle of a complete document exactly at the byte limit waits for end of file and refuses": {
			pipe: true, keepOpen: true, budget: evVerTOracleBudget,
			wantWaits:  []time.Duration{evVerTOracleBudget},
			arrange:    func(_ *testing.T, doc []byte) oracle { return oracle{data: doc, limit: len(doc)} },
			wantStatus: statusRefused,
		},
		// Pins the production limit through runVerifyWithDescriptors: a document padded to exactly 65536 bytes.
		"success: production oracle limit admits exactly 65536 bytes": {
			production: true,
			arrange:    func(t *testing.T, doc []byte) oracle { return oracle{data: evVerTPadded(t, doc, 65536)} },
		},
		// Pins the production limit from above: the same document padded to 65537 bytes.
		"error: production oracle limit refuses 65537 bytes": {
			production: true,
			arrange:    func(t *testing.T, doc []byte) oracle { return oracle{data: evVerTPadded(t, doc, 65537)} },
			wantStatus: statusRefused,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			s := privVerTNewGoldenSpecimen(t)
			o := tt.arrange(t, evVerTOracleDocument(t, s))
			bound := oracleReadBound{limit: o.limit, timeout: evVerTOracleIntegrationWait}
			var clock *evVerTClock
			if tt.budget != 0 {
				clock = &evVerTClock{at: evVerTClockStart, firstStep: tt.firstStep}
				if len(o.data) != 0 {
					clock.ready = 1
				}
				bound = oracleReadBound{limit: o.limit, timeout: tt.budget, now: clock.now, waitReady: clock.waitReady}
			}
			oracleFD, closeWriter := -1, func() {}
			if tt.pipe {
				oracleFD, closeWriter = evVerTOraclePipe(t, o.data, tt.keepOpen)
			} else {
				oracleFD = evVerTOracleFile(t, o.data)
			}
			if tt.wantStatus == 0 {
				s.fx.watch(s.fx.evidence, map[string]int{"status": len(privateExpectedStatus) + 1})
			}
			inv := invocation{operation: operationVerify, evidence: s.fx.evidence, revision: rehEvTRevision, stage: s.stage}
			held := s.fx.hold(t)
			before := rehEvTObserveAll(t, held)

			var stderr bytes.Buffer
			res := evVerTRunOracle(t, evVerTOracleRelease, closeWriter, func() int {
				if tt.production {
					return runVerifyWithDescriptors(inv, int(s.source.root.Fd()), oracleFD, &stderr)
				}
				return runVerifyWithDescriptorsBounded(inv, int(s.source.root.Fd()), oracleFD, bound, &stderr)
			})
			after := rehEvTObserveAll(t, held)
			if res.panicked != nil {
				t.Fatalf("the call panicked: %v", res.panicked)
			}
			if clock != nil {
				if diff := gocmp.Diff(tt.wantWaits, clock.waits); diff != "" {
					t.Errorf("the reader's waits on the injected clock, after the bytes it was given (-want +got):\n%s", diff)
				}
			}
			if res.status != tt.wantStatus {
				t.Errorf("status = %d, want %d (stderr %q)", res.status, tt.wantStatus, stderr.String())
			}
			if tt.wantStatus != 0 {
				if stderr.String() != rehEvPrivTRefusal {
					t.Errorf("stderr = %q, want %q", stderr.String(), rehEvPrivTRefusal)
				}
				rehEvTUnchanged(t, before, after)
				return
			}
			if stderr.Len() != 0 {
				t.Errorf("stderr = %q, want a silent success", stderr.String())
			}
			written := rehEvTConsumeCreated(t, before, after, s.fx.evidence, "status")
			if written == nil {
				t.Fatal("the status marker was not created")
			}
			if written.Type != "regular" || written.Perm != 0o600 || written.Nlink != 1 || written.Data != "verified\n" {
				t.Errorf("status is %s, mode %#o, %d links, bytes %q; want regular, 0600, 1 link, %q",
					written.Type, written.Perm, written.Nlink, written.Data, "verified\n")
			}
		})
	}
}

// TestRunVerifyOracleDefaults pins the production wait for the oracle, which no row can reach without waiting that
// long; the production byte limit is pinned through runVerifyWithDescriptors in TestRunVerifyOracleBound.
func TestRunVerifyOracleDefaults(t *testing.T) {
	if diff := gocmp.Diff(10*time.Second, privateOracleTimeout); diff != "" {
		t.Errorf("production oracle wait (-want +got):\n%s", diff)
	}
}
