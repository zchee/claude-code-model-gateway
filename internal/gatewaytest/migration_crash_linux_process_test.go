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

//go:build process && linux

package gatewaytest_test

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// crashTFrames are the frames the scripted crash helper reports, in order.
var crashTFrames = []gatewaytest.MigrationCrashFrame{
	{Mode: "start", Op: "install", Item: 1, Seq: 1, Phase: "prepared"},
	{Mode: "start", Op: "install", Item: 1, Seq: 1, Phase: "intent-durable"},
	{Mode: "start", Op: "settings", Item: 6, Seq: 9, Phase: "effect-done"},
}

// crashTHeldLimit is the lifetime limit of the held-timeout row: long enough for the helper to start and report, short
// enough that the row's bound stays small.
const crashTHeldLimit = 8 * time.Second

// crashTFirstBytes opens every stream the capture rows write, so that the kept prefix can be checked byte for byte.
const crashTFirstBytes = "first bytes of the stream:"

// registerMigrationCrashHelpers adds the crash child helpers of these tests to the package's helper map.
func registerMigrationCrashHelpers(helpers map[string]gatewaytest.HelperFunc) {
	// crash-frames reports crashTFrames; after each acknowledgement it prints "acked N", and "done" at the end. Its
	// first line lists its descriptors from 3 up that lack close-on-exec.
	helpers["crash-frames"] = func(t testing.TB, _ []string) {
		ch := crashTOpen(t)
		open, err := gatewaytest.NativeParentNonCLOEXECFDs(3)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Printf("noncloexec=%v\n", open)
		for i, f := range crashTFrames {
			ch.Report(f)
			fmt.Printf("acked %d\n", i+1)
		}
		fmt.Println("done")
	}
	helpers["crash-exit-early"] = func(t testing.TB, _ []string) {
		_ = crashTOpen(t)
		syscall.Exit(3)
	}
	// crash-silent opens the channel and never reports; the harness ends it.
	helpers["crash-silent"] = func(t testing.TB, _ []string) {
		_ = crashTOpen(t)
		time.Sleep(10 * time.Minute)
	}
	helpers["crash-raw"] = func(t testing.TB, args []string) {
		ch := crashTOpen(t)
		raw := map[string]string{
			"garbage":        "not a frame\n",
			"oversize":       `{"mode":"start","op":"install","item":1,"seq":1,"phase":"prepared","pad":"` + strings.Repeat("x", 600) + "\"}\n",
			"unknown-member": `{"mode":"start","op":"install","item":1,"seq":1,"phase":"prepared","extra":1}` + "\n",
			"bad-phase":      `{"mode":"start","op":"install","item":1,"seq":1,"phase":"halfway"}` + "\n",
			"bad-op":         `{"mode":"start","op":"launch","item":0,"seq":3,"phase":"prepared"}` + "\n",
			"zero-seq":       `{"mode":"start","op":"commit","item":0,"seq":0,"phase":"prepared"}` + "\n",
			"missing-item":   `{"mode":"start","op":"install","seq":1,"phase":"prepared"}` + "\n",
			"null-seq":       `{"mode":"start","op":"install","item":1,"seq":null,"phase":"prepared"}` + "\n",
			"torn":           `{"mode":"start","op":"install"`,
		}[args[0]]
		if raw == "" {
			t.Fatalf("unknown raw frame %q", args[0])
		}
		if err := ch.WriteRaw([]byte(raw)); err != nil {
			t.Fatal(err)
		}
		if err := ch.Close(); err != nil {
			t.Fatal(err)
		}
	}
	// crash-big-output writes twice the capture bound to the named stream, starting with crashTFirstBytes, then
	// reports one frame and prints "acked 1" once it is acknowledged.
	helpers["crash-big-output"] = func(t testing.TB, args []string) {
		ch := crashTOpen(t)
		stream := os.Stdout
		if args[0] == "stderr" {
			stream = os.Stderr
		}
		if _, err := stream.WriteString(crashTFirstBytes); err != nil {
			t.Fatal(err)
		}
		chunk := bytes.Repeat([]byte("y"), 64<<10)
		for range (2 * gatewaytest.MigrationCrashStreamLimit) / len(chunk) {
			if _, err := stream.Write(chunk); err != nil {
				t.Fatal(err)
			}
		}
		ch.Report(crashTFrames[0])
		fmt.Println("acked 1")
	}
	// crash-burst writes every frame of crashTFrames at once, without waiting for an acknowledgement, and then blocks
	// on the acknowledgement channel like a held child.
	helpers["crash-burst"] = func(t testing.TB, _ []string) {
		ch := crashTOpen(t)
		var lines []string
		for _, f := range crashTFrames {
			lines = append(lines, fmt.Sprintf(`{"mode":%q,"op":%q,"item":%d,"seq":%d,"phase":%q}`, f.Mode, f.Op, f.Item, f.Seq, f.Phase))
		}
		if err := ch.WriteRaw([]byte(strings.Join(lines, "\n") + "\n")); err != nil {
			t.Fatal(err)
		}
		ch.Report(crashTFrames[0])
		fmt.Println("acked")
	}
	// crash-descendant starts a long sleep that inherits its standard output and error and stays in the helper's own
	// process group (the harness made the helper a group leader), then reports one frame and holds it. A kill of the
	// whole group would therefore end the sleep too; the deliberate kill must not.
	helpers["crash-descendant"] = func(t testing.TB, _ []string) {
		ch := crashTOpen(t)
		sleep := &exec.Cmd{Path: "/bin/sleep", Args: []string{"/bin/sleep", "600"}, Stdout: os.Stdout, Stderr: os.Stderr}
		if err := sleep.Start(); err != nil {
			t.Fatal(err)
		}
		ch.Report(crashTFrames[0])
		fmt.Println("acked 1")
	}
}

func crashTOpen(t testing.TB) *gatewaytest.MigrationCrashChannel {
	t.Helper()
	ch, err := gatewaytest.OpenMigrationCrashChannel()
	if err != nil {
		t.Fatal(err)
	}
	return ch
}

// crashTEnv returns a sandboxed environment and a working directory inside it. The leaf's temporary directory is the
// sandbox root, and HOME is a directory of its own below that root: the harness admits a HOME inside the sandbox, never
// the root itself. The working directory is below HOME.
func crashTEnv(t *testing.T) (gatewaytest.Environment, string) {
	t.Helper()
	sandbox := t.TempDir()
	home := filepath.Join(sandbox, "home")
	work := filepath.Join(home, "work")
	if err := os.MkdirAll(work, 0o700); err != nil {
		t.Fatal(err)
	}
	env := gatewaytest.NewEnv(home, nil, nil, nil)
	// NewEnv makes its home the sandbox root; the root is the leaf's directory above it.
	env["MODEL_GATEWAY_TEST_SANDBOX"] = sandbox
	return env, work
}

func crashTStart(t *testing.T, helper string, limit time.Duration, args ...string) *gatewaytest.MigrationCrashChild {
	t.Helper()
	env, work := crashTEnv(t)
	child, err := env.StartMigrationCrash(t, gatewaytest.MigrationCrashRequest{Helper: helper, Args: args, Dir: work, Limit: limit})
	if err != nil {
		t.Fatalf("start crash helper %s: %v", helper, err)
	}
	return child
}

// crashTNext takes one frame and requires it to be want.
func crashTNext(t *testing.T, child *gatewaytest.MigrationCrashChild, want gatewaytest.MigrationCrashFrame) {
	t.Helper()
	f, err := child.Next(t.Context(), 20*time.Second)
	if err != nil || f != want {
		t.Fatalf("Next = %v, %v; want %v", f, err, want)
	}
}

// crashTRunning requires the child to be running: not waited for and not a zombie.
func crashTRunning(t *testing.T, child *gatewaytest.MigrationCrashChild) {
	t.Helper()
	select {
	case <-child.Exited():
		t.Fatalf("child %d has exited", child.PID())
	default:
	}
	if _, err := gatewaytest.ProcLiveStartToken(t.Context(), child.PID()); err != nil {
		t.Fatalf("child %d is not running: %v", child.PID(), err)
	}
}

// TestMigrationCrashAdmission runs the harness's admission on the fixture's own request and on single mutations of it.
// The fixture's request is admitted by the same function StartMigrationCrash runs first, with no process started; each
// mutation is refused with its own exact reason, by that function and by StartMigrationCrash alike, so that one refusal
// cannot stand in for another.
func TestMigrationCrashAdmission(t *testing.T) {
	const homeRefused = "HOME missing or outside the sandbox"
	helperRefused := func(req gatewaytest.MigrationCrashRequest) string {
		return fmt.Sprintf("helper name %q is not a registrable custom helper", req.Helper)
	}
	limitRefused := func(req gatewaytest.MigrationCrashRequest) string {
		return fmt.Sprintf("limit %s outside (0, %s]", req.Limit, gatewaytest.LifecycleRealFixtureTimeout)
	}
	reason := func(text string) func(gatewaytest.MigrationCrashRequest) string {
		return func(gatewaytest.MigrationCrashRequest) string { return text }
	}
	tests := map[string]struct {
		mutate func(env gatewaytest.Environment, req *gatewaytest.MigrationCrashRequest, outside string)
		// want is the exact refusal reason of the mutated request; empty means the request is admitted.
		want func(req gatewaytest.MigrationCrashRequest) string
	}{
		"success: the fixture's own request is admitted without starting a process": {
			mutate: func(gatewaytest.Environment, *gatewaytest.MigrationCrashRequest, string) {},
			want:   reason(""),
		},
		"error: helper name that a package cannot register": {
			mutate: func(_ gatewaytest.Environment, req *gatewaytest.MigrationCrashRequest, _ string) {
				req.Helper = "Crash_Frames"
			},
			want: helperRefused,
		},
		"error: built-in helper name": {
			mutate: func(_ gatewaytest.Environment, req *gatewaytest.MigrationCrashRequest, _ string) {
				req.Helper = "claude"
			},
			want: helperRefused,
		},
		"error: legacy helper name": {
			mutate: func(_ gatewaytest.Environment, req *gatewaytest.MigrationCrashRequest, _ string) {
				req.Helper = "fixture"
			},
			want: helperRefused,
		},
		"error: argument holding NUL": {
			mutate: func(_ gatewaytest.Environment, req *gatewaytest.MigrationCrashRequest, _ string) {
				req.Args = []string{"a\x00b"}
			},
			want: reason("helper argument holds NUL"),
		},
		"error: zero limit": {
			mutate: func(_ gatewaytest.Environment, req *gatewaytest.MigrationCrashRequest, _ string) { req.Limit = 0 },
			want:   limitRefused,
		},
		"error: limit above the lifecycle bound": {
			mutate: func(_ gatewaytest.Environment, req *gatewaytest.MigrationCrashRequest, _ string) {
				req.Limit = gatewaytest.LifecycleRealFixtureTimeout + time.Second
			},
			want: limitRefused,
		},
		"error: relative working directory": {
			mutate: func(_ gatewaytest.Environment, req *gatewaytest.MigrationCrashRequest, _ string) { req.Dir = "work" },
			want: func(req gatewaytest.MigrationCrashRequest) string {
				return fmt.Sprintf("working directory %q is not absolute and clean", req.Dir)
			},
		},
		"error: working directory outside the sandbox": {
			mutate: func(_ gatewaytest.Environment, req *gatewaytest.MigrationCrashRequest, outside string) {
				req.Dir = outside
			},
			want: func(req gatewaytest.MigrationCrashRequest) string {
				return fmt.Sprintf("working directory %q: %v", req.Dir, gatewaytest.ErrOutsideSandbox)
			},
		},
		"error: environment without a sandbox root": {
			mutate: func(env gatewaytest.Environment, _ *gatewaytest.MigrationCrashRequest, _ string) {
				delete(env, "MODEL_GATEWAY_TEST_SANDBOX")
			},
			want: reason("environment carries no sandbox root"),
		},
		"error: HOME missing": {
			mutate: func(env gatewaytest.Environment, _ *gatewaytest.MigrationCrashRequest, _ string) {
				delete(env, "HOME")
			},
			want: reason(homeRefused),
		},
		"error: HOME equal to the sandbox root": {
			mutate: func(env gatewaytest.Environment, _ *gatewaytest.MigrationCrashRequest, _ string) {
				env["HOME"] = env["MODEL_GATEWAY_TEST_SANDBOX"]
			},
			want: reason(homeRefused),
		},
		"error: HOME outside the sandbox": {
			mutate: func(env gatewaytest.Environment, _ *gatewaytest.MigrationCrashRequest, outside string) {
				env["HOME"] = outside
			},
			want: reason(homeRefused),
		},
		"error: usage reporting enabled": {
			mutate: func(env gatewaytest.Environment, _ *gatewaytest.MigrationCrashRequest, _ string) {
				env["CODEX_GATEWAY_USAGE_ENDPOINT"] = "http://127.0.0.1:4319"
			},
			want: reason("usage reporting is not disabled"),
		},
		"error: OTLP exporter override": {
			mutate: func(env gatewaytest.Environment, _ *gatewaytest.MigrationCrashRequest, _ string) {
				env["OTEL_EXPORTER_OTLP_ENDPOINT"] = "http://127.0.0.1:4318"
			},
			want: reason("usage reporting is not disabled"),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			env, work := crashTEnv(t)
			req := gatewaytest.MigrationCrashRequest{Helper: "crash-frames", Dir: work, Limit: 30 * time.Second}
			tt.mutate(env, &req, t.TempDir())
			want := tt.want(req)
			if want != "" {
				want = gatewaytest.ErrMigrationCrashAdmission.Error() + ": " + want
			}
			before, err := gatewaytest.DirectChildPIDs()
			if err != nil {
				t.Fatal(err)
			}
			// The admission alone starts nothing, whatever its answer.
			err = gatewaytest.AdmitMigrationCrash(env, req)
			if got := fmt.Sprint(err); (want == "" && err != nil) || (want != "" && (!errors.Is(err, gatewaytest.ErrMigrationCrashAdmission) || got != want)) {
				t.Fatalf("AdmitMigrationCrash(%+v) = %v; want %q (empty: admitted)", req, err, want)
			}
			// A refused request is refused by StartMigrationCrash with the same reason, before any start. An admitted
			// one is not started here: this row proves the fixture's admission without a process.
			if want != "" {
				child, err := env.StartMigrationCrash(t, req)
				if !errors.Is(err, gatewaytest.ErrMigrationCrashAdmission) || child != nil || fmt.Sprint(err) != want {
					t.Fatalf("StartMigrationCrash(%+v) = %v, %v; want nil child and %q", req, child, err, want)
				}
			}
			after, err := gatewaytest.DirectChildPIDs()
			if err != nil {
				t.Fatal(err)
			}
			if diff := gocmp.Diff(before, after); diff != "" {
				t.Errorf("the admission check started a process (-before +after):\n%s", diff)
			}
		})
	}
}

func TestMigrationCrashFrames(t *testing.T) {
	tests := map[string]struct {
		helper string
		args   []string
		limit  time.Duration
		run    func(t *testing.T, child *gatewaytest.MigrationCrashChild)
	}{
		"success: finish acknowledges every frame in order": {
			helper: "crash-frames",
			run: func(t *testing.T, child *gatewaytest.MigrationCrashChild) {
				res, err := child.Finish(t.Context(), 10*time.Second)
				if err != nil {
					t.Fatalf("Finish: %v (stderr %q)", err, res.Stderr)
				}
				if res.Exit() != 0 || res.Deliberate || res.TimedOut {
					t.Fatalf("exit %d deliberate %t timed out %t, want 0, false, false; stderr %q", res.Exit(), res.Deliberate, res.TimedOut, res.Stderr)
				}
				if diff := gocmp.Diff(crashTFrames, res.Frames); diff != "" {
					t.Errorf("frames (-want +got):\n%s", diff)
				}
				want := "noncloexec=[]\nacked 1\nacked 2\nacked 3\ndone\n"
				if got := crashTStdoutPrefix(res.Stdout); got != want {
					t.Errorf("stdout = %q, want prefix %q", res.Stdout, want)
				}
			},
		},
		"success: kill at a held frame ends the child by SIGKILL before its next step": {
			helper: "crash-frames",
			run: func(t *testing.T, child *gatewaytest.MigrationCrashChild) {
				crashTNext(t, child, crashTFrames[0])
				if err := child.Ack(); err != nil {
					t.Fatal(err)
				}
				crashTNext(t, child, crashTFrames[1])
				if _, err := child.Next(t.Context(), time.Second); !errors.Is(err, gatewaytest.ErrMigrationCrashState) {
					t.Fatalf("Next while a frame is held = %v, want %v", err, gatewaytest.ErrMigrationCrashState)
				}
				pid := child.PID()
				res, err := child.Kill()
				if err != nil {
					t.Fatalf("Kill: %v", err)
				}
				if !res.KilledBySIGKILL() || !res.Deliberate || res.TimedOut {
					t.Fatalf("wait status %#x deliberate %t timed out %t, want SIGKILL, true, false", uint32(res.Status), res.Deliberate, res.TimedOut)
				}
				if got, want := crashTStdoutPrefix(res.Stdout), "noncloexec=[]\nacked 1\n"; got != want {
					t.Errorf("stdout = %q, want exactly %q: the child must not pass a held frame", res.Stdout, want)
				}
				if _, err := os.Stat(fmt.Sprintf("/proc/%d", pid)); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("killed child %d still present after reap: %v", pid, err)
				}
				if _, err := child.Kill(); !errors.Is(err, gatewaytest.ErrMigrationCrashState) {
					t.Errorf("second Kill = %v, want %v", err, gatewaytest.ErrMigrationCrashState)
				}
			},
		},
		"error: a lost acknowledgement channel ends the child without another step": {
			helper: "crash-frames",
			run: func(t *testing.T, child *gatewaytest.MigrationCrashChild) {
				crashTNext(t, child, crashTFrames[0])
				if err := child.CloseAck(); err != nil {
					t.Fatal(err)
				}
				res, err := child.Reap(t.Context())
				if err != nil {
					t.Fatalf("Reap: %v", err)
				}
				if res.Exit() != gatewaytest.MigrationCrashLostStatus {
					t.Fatalf("exit %d, want %d", res.Exit(), gatewaytest.MigrationCrashLostStatus)
				}
				if bytes.Contains(res.Stdout, []byte("acked")) {
					t.Errorf("stdout %q shows a step after the lost channel", res.Stdout)
				}
			},
		},
		"error: exit before any frame is an ended fixture, not a crash": {
			helper: "crash-exit-early",
			run: func(t *testing.T, child *gatewaytest.MigrationCrashChild) {
				if _, err := child.Next(t.Context(), 10*time.Second); !errors.Is(err, gatewaytest.ErrMigrationCrashEnded) {
					t.Fatalf("Next = %v, want %v", err, gatewaytest.ErrMigrationCrashEnded)
				}
				if _, err := child.Next(t.Context(), time.Second); !errors.Is(err, gatewaytest.ErrMigrationCrashEnded) {
					t.Fatalf("second Next = %v, want the same end", err)
				}
				if _, err := child.Kill(); !errors.Is(err, gatewaytest.ErrMigrationCrashState) {
					t.Fatalf("Kill with no held frame = %v, want %v", err, gatewaytest.ErrMigrationCrashState)
				}
				res, err := child.Reap(t.Context())
				if err != nil || res.Exit() != 3 || res.Deliberate {
					t.Errorf("Reap = exit %d deliberate %t, %v; want exit 3, not deliberate", res.Exit(), res.Deliberate, err)
				}
			},
		},
		"error: no frame before the deadline, and every later Next returns that end at once": {
			helper: "crash-silent",
			run: func(t *testing.T, child *gatewaytest.MigrationCrashChild) {
				start := time.Now()
				if _, err := child.Next(t.Context(), 300*time.Millisecond); !errors.Is(err, gatewaytest.ErrMigrationCrashDeadline) {
					t.Fatalf("Next = %v, want %v", err, gatewaytest.ErrMigrationCrashDeadline)
				}
				if elapsed := time.Since(start); elapsed > 5*time.Second {
					t.Errorf("deadline of 300ms took %s", elapsed)
				}
				start = time.Now()
				if _, err := child.Next(t.Context(), 20*time.Second); !errors.Is(err, gatewaytest.ErrMigrationCrashDeadline) {
					t.Fatalf("second Next = %v, want the latched %v", err, gatewaytest.ErrMigrationCrashDeadline)
				}
				if elapsed := time.Since(start); elapsed > 2*time.Second {
					t.Errorf("second Next waited %s instead of returning the latched end", elapsed)
				}
				res, err := child.Abort()
				if err != nil || !res.KilledBySIGKILL() || res.Deliberate {
					t.Errorf("Abort = status %#x deliberate %t, %v; want SIGKILL, not deliberate", uint32(res.Status), res.Deliberate, err)
				}
			},
		},
		"success: capture keeps the first bytes of standard output up to its bound": {
			helper: "crash-big-output",
			args:   []string{"stdout"},
			run: func(t *testing.T, child *gatewaytest.MigrationCrashChild) {
				crashTNext(t, child, crashTFrames[0])
				res, err := child.Kill()
				if err != nil {
					t.Fatal(err)
				}
				crashTCheckCapture(t, res.Stdout, res.StdoutTruncated)
			},
		},
		"success: capture keeps the first bytes of standard error up to its bound": {
			helper: "crash-big-output",
			args:   []string{"stderr"},
			run: func(t *testing.T, child *gatewaytest.MigrationCrashChild) {
				crashTNext(t, child, crashTFrames[0])
				res, err := child.Kill()
				if err != nil {
					t.Fatal(err)
				}
				crashTCheckCapture(t, res.Stderr, res.StderrTruncated)
				if bytes.Contains(res.Stdout, []byte("acked")) {
					t.Error("the child passed its held frame")
				}
			},
		},
		"error: frames nobody takes do not keep the reader alive after an abort": {
			helper: "crash-burst",
			run: func(t *testing.T, child *gatewaytest.MigrationCrashChild) {
				crashTNext(t, child, crashTFrames[0])
				// Two more frames wait in the pipe and in the reader; the abort must still join it.
				res, err := child.Abort()
				if err != nil {
					t.Fatalf("Abort with unread frames = %v, want a joined teardown", err)
				}
				if !res.KilledBySIGKILL() || res.Deliberate {
					t.Errorf("Abort = status %#x deliberate %t, want SIGKILL, not deliberate", uint32(res.Status), res.Deliberate)
				}
			},
		},
		"error: the lifetime limit ending a held child is a timeout, not a crash": {
			helper: "crash-frames",
			limit:  crashTHeldLimit,
			run: func(t *testing.T, child *gatewaytest.MigrationCrashChild) {
				// The lease was armed before the child was returned, so it ends no later than crashTHeldLimit from here.
				armedBy := time.Now()
				// Next holds a frame only while the lease is live; a frame that was not held gives no verdict on the
				// limit.
				f, err := child.Next(t.Context(), crashTHeldLimit)
				if err != nil || f != crashTFrames[0] {
					t.Fatalf("NO VERDICT: the helper's first frame was not held while its lease was live (Next = %v, %v)", f, err)
				}
				bound := time.NewTimer(time.Until(armedBy.Add(crashTHeldLimit + 10*time.Second)))
				defer bound.Stop()
				select {
				case <-child.Exited():
				case <-bound.C:
					t.Fatalf("the lifetime limit of %s did not end the held child within 10s of its lease boundary", crashTHeldLimit)
				}
				res, err := child.Kill()
				if !errors.Is(err, gatewaytest.ErrMigrationCrashTimedOut) {
					t.Fatalf("Kill after the limit = %v, want %v", err, gatewaytest.ErrMigrationCrashTimedOut)
				}
				if !res.TimedOut || res.Deliberate {
					t.Errorf("result timed out %t deliberate %t, want true, false", res.TimedOut, res.Deliberate)
				}
				if bytes.Contains(res.Stdout, []byte("acked")) {
					t.Errorf("stdout %q shows a step past the held frame: the limit must end the child, never acknowledge it", res.Stdout)
				}
			},
		},
		"error: kill without a held frame signals nothing": {
			helper: "crash-silent",
			run: func(t *testing.T, child *gatewaytest.MigrationCrashChild) {
				before, err := gatewaytest.ProcLiveStartToken(t.Context(), child.PID())
				if err != nil {
					t.Fatal(err)
				}
				if _, err := child.Kill(); !errors.Is(err, gatewaytest.ErrMigrationCrashState) {
					t.Fatalf("Kill with no held frame = %v, want %v", err, gatewaytest.ErrMigrationCrashState)
				}
				crashTRunning(t, child)
				if after, err := gatewaytest.ProcLiveStartToken(t.Context(), child.PID()); err != nil || after != before {
					t.Fatalf("child %d after the refused Kill: token %q, %v; want %q", child.PID(), after, err, before)
				}
				res, err := child.Abort()
				if err != nil || !res.KilledBySIGKILL() || res.Deliberate {
					t.Errorf("Abort = status %#x deliberate %t, %v; want SIGKILL, not deliberate", uint32(res.Status), res.Deliberate, err)
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			limit := cmpOr(tt.limit, 30*time.Second)
			child := crashTStart(t, tt.helper, limit, tt.args...)
			tt.run(t, child)
		})
	}
}

var (
	// errCrashTIncomplete marks a kill-scope row whose teardown did not complete; it is never a drain verdict.
	errCrashTIncomplete = errors.New("kill-scope teardown incomplete, no verdict")
	// errCrashTUnboundedDrain marks a Kill that returned only after the row ended the descendant holding the output.
	errCrashTUnboundedDrain = errors.New("unbounded drain")
)

// crashTKilled is what a Kill returned.
type crashTKilled struct {
	res gatewaytest.MigrationCrashResult
	err error
}

// crashTWriter is a descendant identified by its process number and its start token.
type crashTWriter struct {
	pid   int
	token string
}

// crashTLife is what a probe of one exact lifetime found.
type crashTLife int

const (
	crashTLive crashTLife = iota + 1
	crashTGone
	crashTUnknown
)

func (l crashTLife) String() string {
	switch l {
	case crashTLive:
		return "live"
	case crashTGone:
		return "gone"
	}
	return "unknown"
}

// crashTKillExpiry is the kill-scope row's outcome when its Kill did not return within the row's bound. While the
// child's wait is outstanding the harness still owns the wait and every descriptor, so the row ends nothing and
// reports the teardown incomplete. A Kill that returned as the bound expired or while the writer was probed, or a
// writer that is not live before any end, gives no verdict and ends nothing either. Otherwise the remaining block is
// the adopted writer: the row ends the containment, which ends that descendant by its verified identity, and joins
// the Kill within join. Only a proven end without error, after which that exact writer is gone, followed by a Kill
// that returns without error the deliberate SIGKILL with neither stream held at its bound, shows an unbounded drain:
// the streams reached their end once the end of the writer released them. Every other outcome, a late ordinary exit,
// another signal, a teardown error or a stream still held included, is reported incomplete, with the end's error and
// the join's evidence.
func crashTKillExpiry(exited <-chan struct{}, writer crashTWriter, probe func(crashTWriter) crashTLife, end func() (gatewaytest.ContainmentReport, error), done <-chan crashTKilled, join time.Duration) error {
	select {
	case <-exited:
	default:
		return fmt.Errorf("%w: the Kill did not return and the child's wait is outstanding; the harness keeps the wait and its descriptors, and nothing was ended", errCrashTIncomplete)
	}
	if life := probe(writer); life != crashTLive {
		return fmt.Errorf("%w: descendant %d, which held the output, is %v before any end; nothing was ended", errCrashTIncomplete, writer.pid, life)
	}
	// Completion is checked on the boundary of the forced end, after the probe: a Kill that returned as the bound
	// expired or while the writer was probed did not wait for the end.
	select {
	case k := <-done:
		return fmt.Errorf("%w: the Kill returned (%w) before anything was ended", errCrashTIncomplete, k.err)
	default:
	}
	rep, endErr := end()
	var errs []error
	if endErr != nil {
		errs = append(errs, fmt.Errorf("%w: containment end failed (survivors %v): %w", errCrashTIncomplete, rep.Survivors, endErr))
	}
	if !rep.Proven {
		errs = append(errs, fmt.Errorf("%w: containment end not proven (survivors %v)", errCrashTIncomplete, rep.Survivors))
	}
	if life := probe(writer); life != crashTGone {
		errs = append(errs, fmt.Errorf("%w: descendant %d is %v after the containment end", errCrashTIncomplete, writer.pid, life))
	}
	timer := time.NewTimer(join)
	defer timer.Stop()
	select {
	case k := <-done:
		if k.err != nil {
			errs = append(errs, fmt.Errorf("%w: the Kill returned an error after the containment end", errCrashTIncomplete))
		}
		if !k.res.KilledBySIGKILL() {
			errs = append(errs, fmt.Errorf("%w: the Kill result after the containment end is not a confirmed SIGKILL (known %t, status %#x)", errCrashTIncomplete, k.res.StatusKnown, uint32(k.res.Status)))
		}
		if !k.res.Deliberate {
			errs = append(errs, fmt.Errorf("%w: the SIGKILL after the containment end is not the deliberate kill", errCrashTIncomplete))
		}
		if k.res.StdoutHeld || k.res.StderrHeld {
			errs = append(errs, fmt.Errorf("%w: a stream was still held at its bound after the containment end (stdout %t, stderr %t)", errCrashTIncomplete, k.res.StdoutHeld, k.res.StderrHeld))
		}
		if len(errs) == 0 {
			return fmt.Errorf("%w: with the child's wait confirmed, the Kill returned its deliberate SIGKILL only after containment proved the end of descendant %d, which held its output", errCrashTUnboundedDrain, writer.pid)
		}
		errs = append(errs, fmt.Errorf("the Kill returned after the containment end: %w", k.err))
	case <-timer.C:
		errs = append(errs, fmt.Errorf("%w: the Kill was not joined within %s after the containment end", errCrashTIncomplete, join))
	}
	return errors.Join(errs...)
}

// TestMigrationCrashKillScopeExpiry drives the kill-scope row's expiry outcome with gated inputs: whether the child's
// wait is confirmed, whether a Kill result was already queued or arrives while the writer is probed, what the probe
// finds of the writer before and after the containment end, what that end returns, and whether and with which result
// the Kill returns once the containment ended. Each Kill result other than the deliberate one differs from it in
// exactly one field, so that each case exercises one condition of the drain verdict alone.
func TestMigrationCrashKillScopeExpiry(t *testing.T) {
	errEnd := errors.New("containment end failed")
	deliberate := gatewaytest.MigrationCrashResult{PID: 4243, Status: syscall.WaitStatus(syscall.SIGKILL), StatusKnown: true, Deliberate: true}
	with := func(change func(*gatewaytest.MigrationCrashResult)) gatewaytest.MigrationCrashResult {
		res := deliberate
		change(&res)
		return res
	}
	kills := map[string]crashTKilled{
		"deliberate":     {res: deliberate},
		"incomplete":     {res: with(func(r *gatewaytest.MigrationCrashResult) { r.StatusKnown = false })},
		"exit 0":         {res: with(func(r *gatewaytest.MigrationCrashResult) { r.Status = 0 })},
		"undeliberate":   {res: with(func(r *gatewaytest.MigrationCrashResult) { r.Deliberate = false })},
		"teardown error": {res: deliberate, err: fmt.Errorf("%w: a capture could not be closed", gatewaytest.ErrMigrationCrashTeardown)},
		"held stream":    {res: with(func(r *gatewaytest.MigrationCrashResult) { r.StdoutHeld = true })},
	}
	type outcome struct {
		Ends                         int
		Incomplete, Drain, EndFailed bool
	}
	tests := map[string]struct {
		exited, queued, duringProbe, unproven bool
		before, after                         crashTLife
		endErr                                error
		// kill names the result the Kill returns once the containment ended; empty when it never returns.
		kill string
		want outcome
	}{
		"error: expiry after the confirmed wait ends the writer, then joins the Kill": {
			exited: true, before: crashTLive, after: crashTGone, kill: "deliberate",
			want: outcome{Ends: 1, Drain: true},
		},
		"error: expiry before the confirmed wait ends nothing and is incomplete": {
			before: crashTLive, after: crashTGone, kill: "deliberate",
			want: outcome{Incomplete: true},
		},
		"error: a failed containment end is reported incomplete": {
			exited: true, before: crashTLive, after: crashTGone, endErr: errEnd, kill: "deliberate",
			want: outcome{Ends: 1, Incomplete: true, EndFailed: true},
		},
		"error: a Kill not joined after the containment end is reported incomplete": {
			exited: true, before: crashTLive, after: crashTGone,
			want: outcome{Ends: 1, Incomplete: true},
		},
		"error: an unproven containment end is reported incomplete": {
			exited: true, unproven: true, before: crashTLive, after: crashTGone, kill: "deliberate",
			want: outcome{Ends: 1, Incomplete: true},
		},
		"error: a Kill that returned as the bound expired ends nothing": {
			exited: true, queued: true, before: crashTLive, after: crashTGone,
			want: outcome{Incomplete: true},
		},
		"error: a Kill that returned while the writer was probed ends nothing": {
			exited: true, duringProbe: true, before: crashTLive, after: crashTGone,
			want: outcome{Incomplete: true},
		},
		"error: a writer not live before the end ends nothing": {
			exited: true, before: crashTGone, after: crashTGone, kill: "deliberate",
			want: outcome{Incomplete: true},
		},
		"error: a writer not gone after the containment end is not a drain": {
			exited: true, before: crashTLive, after: crashTLive, kill: "deliberate",
			want: outcome{Ends: 1, Incomplete: true},
		},
		"error: an incomplete Kill result after the containment end is not a drain": {
			exited: true, before: crashTLive, after: crashTGone, kill: "incomplete",
			want: outcome{Ends: 1, Incomplete: true},
		},
		"error: a Kill result of exit 0 after the containment end is not a drain": {
			exited: true, before: crashTLive, after: crashTGone, kill: "exit 0",
			want: outcome{Ends: 1, Incomplete: true},
		},
		"error: a SIGKILL that was not the deliberate kill is not a drain": {
			exited: true, before: crashTLive, after: crashTGone, kill: "undeliberate",
			want: outcome{Ends: 1, Incomplete: true},
		},
		"error: a teardown error from the Kill after the containment end is not a drain": {
			exited: true, before: crashTLive, after: crashTGone, kill: "teardown error",
			want: outcome{Ends: 1, Incomplete: true},
		},
		"error: a stream held at its bound after the containment end is not a drain": {
			exited: true, before: crashTLive, after: crashTGone, kill: "held stream",
			want: outcome{Ends: 1, Incomplete: true},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			exited := make(chan struct{})
			if tt.exited {
				close(exited)
			}
			done := make(chan crashTKilled, 2)
			if tt.queued {
				done <- kills["deliberate"]
			}
			ends, probes := 0, 0
			probe := func(crashTWriter) crashTLife {
				probes++
				if tt.duringProbe && probes == 1 {
					// The Kill completes while the first probe runs.
					done <- kills["deliberate"]
				}
				if ends == 0 {
					return tt.before
				}
				return tt.after
			}
			end := func() (gatewaytest.ContainmentReport, error) {
				ends++
				// The Kill can only return once the containment ended the descendant: the end precedes the join.
				if tt.kill != "" {
					k, ok := kills[tt.kill]
					if !ok {
						t.Fatalf("fixture failure: no Kill result %q", tt.kill)
					}
					done <- k
				}
				return gatewaytest.ContainmentReport{Survivors: []int{4242}, Proven: !tt.unproven}, tt.endErr
			}
			err := crashTKillExpiry(exited, crashTWriter{pid: 4242, token: "4242:1"}, probe, end, done, 100*time.Millisecond)
			got := outcome{ends, errors.Is(err, errCrashTIncomplete), errors.Is(err, errCrashTUnboundedDrain), errors.Is(err, errEnd)}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("expiry outcome (-want +got):\n%s\nerror: %v", diff, err)
			}
		})
	}
}

func TestMigrationCrashMalformedFrames(t *testing.T) {
	tests := map[string]struct {
		raw string
	}{
		"error: bytes that are not JSON":        {raw: "garbage"},
		"error: line above the frame bound":     {raw: "oversize"},
		"error: unknown member":                 {raw: "unknown-member"},
		"error: phase outside the engine's":     {raw: "bad-phase"},
		"error: operation outside the engine's": {raw: "bad-op"},
		"error: sequence zero":                  {raw: "zero-seq"},
		"error: item member missing":            {raw: "missing-item"},
		"error: sequence member null":           {raw: "null-seq"},
		"error: partial line at end of file":    {raw: "torn"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			child := crashTStart(t, "crash-raw", 30*time.Second, tt.raw)
			_, err := child.Next(t.Context(), 10*time.Second)
			if !errors.Is(err, gatewaytest.ErrMigrationCrashFrame) {
				t.Fatalf("Next = %v, want %v", err, gatewaytest.ErrMigrationCrashFrame)
			}
			if res, err := child.Reap(t.Context()); err != nil || res.Exit() != 0 {
				t.Fatalf("Reap = exit %d, %v; stderr %q", res.Exit(), err, res.Stderr)
			}
			if got := child.Frames(); len(got) != 0 {
				t.Errorf("malformed input yielded frames %v", got)
			}
		})
	}
}

func TestDecodeMigrationCrashFrame(t *testing.T) {
	tests := map[string]struct {
		line    string
		want    gatewaytest.MigrationCrashFrame
		wantErr bool
	}{
		"success: rollback restore frame": {
			line: `{"mode":"rollback","op":"restore","item":4,"seq":31,"phase":"effect-done"}`,
			want: gatewaytest.MigrationCrashFrame{Mode: "rollback", Op: "restore", Item: 4, Seq: 31, Phase: "effect-done"},
		},
		"success: global operation with item zero": {
			line: `{"mode":"keep-stopped","op":"commit","item":0,"seq":21,"phase":"result-durable"}`,
			want: gatewaytest.MigrationCrashFrame{Mode: "keep-stopped", Op: "commit", Seq: 21, Phase: "result-durable"},
		},
		"error: unknown mode":        {line: `{"mode":"resume","op":"commit","item":0,"seq":2,"phase":"prepared"}`, wantErr: true},
		"error: duplicate member":    {line: `{"mode":"start","mode":"start","op":"commit","item":0,"seq":2,"phase":"prepared"}`, wantErr: true},
		"error: embedded line feed":  {line: "{\"mode\":\"start\",\n\"op\":\"commit\",\"item\":0,\"seq\":2,\"phase\":\"prepared\"}", wantErr: true},
		"error: empty line":          {line: "", wantErr: true},
		"error: item member absent":  {line: `{"mode":"keep-stopped","op":"commit","seq":21,"phase":"result-durable"}`, wantErr: true},
		"error: item member null":    {line: `{"mode":"keep-stopped","op":"commit","item":null,"seq":21,"phase":"result-durable"}`, wantErr: true},
		"error: phase member absent": {line: `{"mode":"keep-stopped","op":"commit","item":0,"seq":21}`, wantErr: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := gatewaytest.DecodeMigrationCrashFrame([]byte(tt.line))
			if tt.wantErr {
				if !errors.Is(err, gatewaytest.ErrMigrationCrashFrame) {
					t.Fatalf("DecodeMigrationCrashFrame(%q) = %v, %v; want %v", tt.line, got, err, gatewaytest.ErrMigrationCrashFrame)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("frame (-want +got):\n%s", diff)
			}
		})
	}
}

func TestRealAdapterGoMigrateRequest(t *testing.T) {
	cli := gatewaytest.PinnedFile{Path: "/stage/pinned/bin/model-gateway"}
	tests := map[string]struct {
		roles    map[gatewaytest.RealRole]gatewaytest.PinnedFile
		mode     string
		wantArgs []string
		wantErr  error
	}{
		"success: start builds the admitted vector of the pinned CLI": {
			roles:    map[gatewaytest.RealRole]gatewaytest.PinnedFile{gatewaytest.RealRoleGoCLI: cli},
			mode:     "start",
			wantArgs: []string{cli.Path, "migrate", "--start", "--sessions-closed"},
		},
		"success: rollback builds the admitted vector of the pinned CLI": {
			roles:    map[gatewaytest.RealRole]gatewaytest.PinnedFile{gatewaytest.RealRoleGoCLI: cli},
			mode:     "rollback",
			wantArgs: []string{cli.Path, "migrate", "--rollback", "--sessions-closed"},
		},
		"error: a mode the adapter does not admit": {
			roles:   map[gatewaytest.RealRole]gatewaytest.PinnedFile{gatewaytest.RealRoleGoCLI: cli},
			mode:    "force",
			wantErr: gatewaytest.ErrRealAdapterVector,
		},
		"error: a pin without the Go CLI": {
			roles:   map[gatewaytest.RealRole]gatewaytest.PinnedFile{gatewaytest.RealRoleNode: {Path: "/stage/pinned/bin/node"}},
			mode:    "start",
			wantErr: gatewaytest.ErrRealAdapterPolicy,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			a := gatewaytest.RealAdapter{Pin: gatewaytest.RealFixturePin{Roles: tt.roles}}
			req, err := a.GoMigrateRequest(tt.mode, "/stage/slots/p")
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) || req.Cmd != nil {
					t.Fatalf("GoMigrateRequest(%q) = %+v, %v; want no command and %v", tt.mode, req, err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			got := struct {
				Kind    gatewaytest.RealInvocationKind
				Path    string
				Args    []string
				Dir     string
				Timeout time.Duration
			}{req.Kind, req.Cmd.Path, req.Cmd.Args, req.Cmd.Dir, req.Timeout}
			want := struct {
				Kind    gatewaytest.RealInvocationKind
				Path    string
				Args    []string
				Dir     string
				Timeout time.Duration
			}{gatewaytest.RealInvokeGoMigrate, cli.Path, tt.wantArgs, "/stage/slots/p", gatewaytest.LifecycleRealFixtureTimeout}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("request (-want +got):\n%s", diff)
			}
		})
	}
}

func TestRealAdapterGoVersionRequest(t *testing.T) {
	cli := gatewaytest.PinnedFile{Path: "/stage/pinned/bin/model-gateway"}
	tests := map[string]struct {
		roles    map[gatewaytest.RealRole]gatewaytest.PinnedFile
		wantArgs []string
		wantErr  error
	}{
		"success: version builds the admitted probe of the pinned CLI": {
			roles:    map[gatewaytest.RealRole]gatewaytest.PinnedFile{gatewaytest.RealRoleGoCLI: cli},
			wantArgs: []string{cli.Path, "version"},
		},
		"error: a pin without the Go CLI": {
			roles:   map[gatewaytest.RealRole]gatewaytest.PinnedFile{gatewaytest.RealRoleNode: {Path: "/stage/pinned/bin/node"}},
			wantErr: gatewaytest.ErrRealAdapterPolicy,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			a := gatewaytest.RealAdapter{Pin: gatewaytest.RealFixturePin{Roles: tt.roles}}
			req, err := a.GoVersionRequest("/stage/slots/p")
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) || req.Cmd != nil {
					t.Fatalf("GoVersionRequest = %+v, %v; want no command and %v", req, err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			type shape struct {
				Kind    gatewaytest.RealInvocationKind
				Path    string
				Args    []string
				Dir     string
				Timeout time.Duration
			}
			got := shape{req.Kind, req.Cmd.Path, req.Cmd.Args, req.Cmd.Dir, req.Timeout}
			want := shape{gatewaytest.RealInvokeGoVersion, cli.Path, tt.wantArgs, "/stage/slots/p", gatewaytest.ShortRealFixtureTimeout}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("request (-want +got):\n%s", diff)
			}
		})
	}
}

const (
	// crashTVersionOut is what the staged version probe prints.
	crashTVersionOut = "model-gateway version probe fixture\n"
	// crashTVersionMarker is the file the staged version probe creates in its working directory once it runs.
	crashTVersionMarker = "version-probe-ran"
)

// TestRealAdapterGoVersionAdmission checks the adapter's own admission of a version probe with requests built here,
// not by GoVersionRequest. The pinned Go CLI and the stable executable are copies of /bin/sh, and the working
// directory holds a script named version, so an admitted probe runs a known, benign program with a known output. The
// script first reads its standard input, which the adapter writes only after it observed the running image, so the
// child cannot exit before that observation; it then creates an execute marker in the fixture's working directory.
// The admitted control calibrates the venue (an ELF shell that runs the relative script) and the marker; each denial
// requires the marker absent, which every admission defect that lets the probe run would change.
func TestRealAdapterGoVersionAdmission(t *testing.T) {
	tests := map[string]struct {
		mutate  func(s *realAdTSandbox, req *gatewaytest.RealRequest)
		wantErr error
	}{
		"success: the admitted probe runs the pinned Go CLI": {},
		"error: the probe of another pinned role is refused before start": {
			mutate: func(s *realAdTSandbox, req *gatewaytest.RealRequest) {
				req.Cmd = realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleStableGo].Path, "version")
			},
			wantErr: gatewaytest.ErrRealAdapterPolicy,
		},
		"error: a changed retained pin digest is refused before start": {
			mutate: func(s *realAdTSandbox, _ *gatewaytest.RealRequest) {
				cli := s.adapter.Pin.Roles[gatewaytest.RealRoleGoCLI]
				cli.SHA256[0] ^= 0xff
				s.adapter.Pin.Roles[gatewaytest.RealRoleGoCLI] = cli
			},
			wantErr: gatewaytest.ErrRealAdapterDigest,
		},
		"error: an unexpected vector is refused before start": {
			mutate: func(s *realAdTSandbox, req *gatewaytest.RealRequest) {
				req.Cmd = realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleGoCLI].Path, "version", "--json")
			},
			wantErr: gatewaytest.ErrRealAdapterVector,
		},
		"error: a timeout one past the short bound is refused before start": {
			mutate: func(_ *realAdTSandbox, req *gatewaytest.RealRequest) {
				req.Timeout = gatewaytest.ShortRealFixtureTimeout + 1
			},
			wantErr: gatewaytest.ErrRealAdapterPolicy,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			s := realAdTNewSandbox(t)
			shell := realAdTLookupShell(t)
			if !bytes.HasPrefix(shell, []byte("\x7fELF")) {
				t.Fatal("NO VERDICT: /bin/sh is not an ELF executable, so the staged copies do not calibrate a shell")
			}
			for _, role := range []gatewaytest.RealRole{gatewaytest.RealRoleGoCLI, gatewaytest.RealRoleStableGo} {
				pinned := s.adapter.Pin.Roles[role]
				pinned.SHA256 = realAdTWriteFile(t, pinned.Path, shell, 0o755)
				s.adapter.Pin.Roles[role] = pinned
			}
			realAdTWriteFile(t, filepath.Join(s.cwd, "version"), []byte("IFS= read -r _ || :\n: > "+crashTVersionMarker+"\nprintf '%s\\n' '"+strings.TrimSuffix(crashTVersionOut, "\n")+"'\n"), 0o644)
			marker := filepath.Join(s.cwd, crashTVersionMarker)
			req := gatewaytest.RealRequest{
				Kind:    gatewaytest.RealInvokeGoVersion,
				Cmd:     realAdTCmd(s.cwd, s.adapter.Pin.Roles[gatewaytest.RealRoleGoCLI].Path, "version"),
				Timeout: gatewaytest.ShortRealFixtureTimeout,
				Stdin:   []byte("observed\n"),
			}
			if tt.mutate != nil {
				tt.mutate(s, &req)
			}
			obs, err, ok := realAdTCall(t, s.adapter, t.Context(), s.env, req)
			if !ok {
				return
			}
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Errorf("Run = %v, want %v before start", err, tt.wantErr)
				}
				// A refusal before start: no process number, no admission, no exit, and the probe never ran.
				if obs.PID != 0 || obs.Admitted || obs.Exited || obs.ExitCode != nil || !obs.PreStartRefusal {
					t.Errorf("observation %+v, want a pre-start refusal with no process", obs)
				}
				if _, err := os.Lstat(marker); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("execute marker after the refusal: %v, want it absent", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Run = %v, want the admitted probe to run (a shell that dispatches on its argv[0], such as busybox, gives NO VERDICT)", err)
			}
			if !obs.Admitted || !obs.Reaped || obs.PID <= 0 || obs.ExitCode == nil || *obs.ExitCode != 0 {
				t.Fatalf("observation %+v, want an admitted, reaped child that exited 0", obs)
			}
			if _, err := os.Lstat(marker); err != nil {
				t.Fatalf("NO VERDICT: the admitted probe left no execute marker (%v), so the marker cannot witness the denials", err)
			}
			if diff := gocmp.Diff(crashTVersionOut, string(obs.Stdout)); diff != "" {
				t.Errorf("probe stdout (-want +got):\n%s", diff)
			}
		})
	}
}

// crashTCheckCapture requires a capture of exactly the bound that starts with crashTFirstBytes, holds only the
// written filler after it, and reports truncation.
func crashTCheckCapture(t *testing.T, got []byte, truncated bool) {
	t.Helper()
	if len(got) != gatewaytest.MigrationCrashStreamLimit || !truncated {
		t.Errorf("captured %d bytes (truncated %t), want %d and truncated", len(got), truncated, gatewaytest.MigrationCrashStreamLimit)
	}
	want := append([]byte(crashTFirstBytes), bytes.Repeat([]byte("y"), max(len(got)-len(crashTFirstBytes), 0))...)
	if !bytes.Equal(got, want) {
		at := min(len(got), len(want))
		for j := range at {
			if got[j] != want[j] {
				at = j
				break
			}
		}
		t.Errorf("captured bytes differ from the first bytes written, first difference at offset %d", at)
	}
}

func cmpOr(d, fallback time.Duration) time.Duration {
	if d == 0 {
		return fallback
	}
	return d
}

// crashTStdoutPrefix drops the test framework's trailer that follows the helper's own lines.
func crashTStdoutPrefix(stdout []byte) string {
	lines := strings.SplitAfter(string(stdout), "\n")
	end := slices.IndexFunc(lines, func(l string) bool {
		return strings.HasPrefix(l, "PASS") || strings.HasPrefix(l, "--- ") || strings.HasPrefix(l, "=== ") || strings.HasPrefix(l, "ok ")
	})
	if end < 0 {
		end = len(lines)
	}
	return strings.Join(lines[:end], "")
}
