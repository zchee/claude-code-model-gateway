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

package pickerguard

import (
	"bufio"
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/pins"
)

// Process ownership in these tests. No test code signals or probes a process by its number. Every process
// a row starts is one of:
//   - the row process: this test binary as a gatewaytest helper, started, bounded and reaped by the
//     gatewaytest launcher alone. It runs the unit, so a unit that never returns dies with it;
//   - a listing: started by the unit inside the row process. The unit owns its stop and its wait;
//   - a linger: this test binary as a gatewaytest helper, started by a listing through the gatewaytest
//     launcher, in the listing's process group, so only stopping the group ends it early.
// Each of them ends itself after a fixed lifetime counted from its own start, whether or not its parent is
// alive: pickTRowLife, pickTLife plus pickTExitGrace, and pickTLingerLife. Before its own code starts, each
// runs the venue guard, which bounds itself (pickTGuardBound).
//
// The witness is a FIFO in the row's fixture directory. The test opens its read end before it starts the
// row process, and the row process opens a read end of its own before it calls the unit. Each listing and
// each linger acquires it as the first act of its own code after arming its exit timer: a non-blocking open
// that creates nothing, then, while holding the descriptor, a check that the name still identifies the opened
// FIFO. A process whose open or check fails exits without writing anything; the listing's script itself
// only execs the helper.
// Neither needs a descriptor passed through the unit. After the launcher has reaped the row process the test
// closes admission by renaming the directory that holds the FIFO, so its path no longer resolves: an open
// that starts later fails, and one that resolved the name before but completes after finds the name changed
// and leaves. Only then does the test drain the witness: end of input then means that no process that could
// still touch the fixtures is running. If the rename fails, end of input proves nothing; the row fails and
// the fixtures are released only after the longest lifetime of any process of the row.
// Every process of a row sees TMPDIR set to a fixture directory distinct from Options.TempDir, so nothing a
// row starts creates anything outside the row's fixture directory.

const (
	// pickTStandInHelper is the fixture helper that stands in for Claude Code.
	pickTStandInHelper = "picker-claude"
	// pickTRowHelper is the fixture helper that runs one row's call of the unit.
	pickTRowHelper = "picker-row"
	// pickTLingerHelper is the fixture helper a listing starts in its own process group.
	pickTLingerHelper = "picker-linger"
	// pickTGatewayURL is the endpoint of the gateway environment; it is never contacted.
	pickTGatewayURL = "http://127.0.0.1:9/gateway"
	// pickTInitialize is the one line the stand-in must receive on standard input.
	pickTInitialize = `{"type":"control_request","request_id":"picker-guard","request":{"subtype":"initialize"}}` + "\n"
	// pickTGuardBound bounds the venue guard every helper process runs before its own code: three system
	// queries, each bounded at 10 s plus a 1 s wait delay.
	pickTGuardBound = 33 * time.Second
	// pickTLife bounds a listing's plan: it waits for its input, its peer and its linger, and holds, only
	// until this long after its own code started.
	pickTLife = 12 * time.Second
	// pickTExitGrace is how long after pickTLife a listing's exit timer ends it, whatever it is doing.
	pickTExitGrace = 2 * time.Second
	// pickTLingerLife is a linger's lifetime: its exit timer, armed as the first statement of its own code.
	pickTLingerLife = 10 * time.Second
	// pickTRowLife is the row process's lifetime, counted from its own code's start; its launcher also
	// stops it pickTRowLimit after launching it.
	pickTRowLife  = 25 * time.Second
	pickTRowLimit = 30 * time.Second
	// pickTGoneLimit bounds the row process's wait for end of input on the witness after the unit returned.
	// It is hang protection: a listing or linger left running holds the witness until its own lifetime ends.
	pickTGoneLimit = 5 * time.Second
	// pickTContainLimit bounds the test's first wait for end of input on the witness after admission closed;
	// a row's processes are normally gone by then.
	pickTContainLimit = 20 * time.Second
	// pickTLongestLife is the longest any process of a row can live after the row process ended: a listing
	// launched just before that, through its guard and its whole lifetime, and a linger it launched at the
	// end of its lifetime, through that linger's guard and lifetime.
	pickTLongestLife = pickTGuardBound + pickTLife + pickTExitGrace + pickTGuardBound + pickTLingerLife
	// pickTMargin is added to pickTLongestLife for the test's second wait.
	pickTMargin = 10 * time.Second
	// pickTNativeModels and pickTWiredModels are the listings of pickTMismatch.
	pickTNativeModels = `[{"value":"opus","displayName":"Opus","resolvedModel":"claude-opus-5-5"},` +
		`{"value":"sonnet","displayName":"Sonnet","resolvedModel":"claude-sonnet-5"}]`
	pickTWiredModels = `[{"value":"claude-opus-4-1","displayName":"Opus 4.1","resolvedModel":"claude-opus-4-1"},` +
		`{"value":"claude-sonnet-4-5","displayName":"Sonnet 4.5 (previous)","resolvedModel":"claude-sonnet-4-5"},` +
		`{"value":"claude-gpt-6-sol","displayName":"GPT-6 Sol (Codex)","resolvedModel":"claude-gpt-6-sol"}]`
)

// pickTProbeArgs are the exact arguments of both listings; the settings document is one argument.
var pickTProbeArgs = []string{"-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose", "--settings", `{"disableAllHooks":true}`}

// pickTShellNames are the names a POSIX shell (dash or bash) or macOS may add to the environment of the program
// the stand-in script execs. No decided key is among them; they are left out of environment comparisons.
var pickTShellNames = []string{"PWD", "OLDPWD", "SHLVL", "_", "__CF_USER_TEXT_ENCODING"}

// pickTGatewayEnv is the gateway environment of every row. Two of its keys are also set, to other values, in the
// caller's environment; the third is new.
var pickTGatewayEnv = []pins.Entry{
	{Key: "ANTHROPIC_BASE_URL", Value: pickTGatewayURL},
	{Key: "ANTHROPIC_DEFAULT_OPUS_MODEL", Value: "claude-opus-5-5"},
	{Key: "CLAUDE_CODE_FIXTURE_GATEWAY", Value: "on"},
}

// pickTMismatch is what Compare makes of pickTNativeModels and pickTWiredModels: Opus runs another model, no
// current Sonnet row exists behind the gateway, its older Sonnet row is labeled previous, and one Codex row.
var pickTMismatch = Result{
	Failures: []Failure{
		{Family: "opus", Expected: "claude-opus-5-5", Actual: new("claude-opus-4-1")},
		{Family: "sonnet", Expected: "claude-sonnet-5", Actual: nil},
	},
	Previous:    []string{"claude-sonnet-4-5"},
	GatewayRows: 1,
}

// pickTResponse is a control response listing models, without a line ending.
func pickTResponse(models string) string {
	return `{"type":"control_response","response":{"subtype":"success","request_id":"picker-guard","response":{"models":` + models + `}}}`
}

// pickTScript is what one stand-in does after it has read the initialize line.
type pickTScript struct {
	Stdout     string `json:"stdout,omitzero"`
	Stderr     string `json:"stderr,omitzero"`
	StderrFill int    `json:"stderrFill,omitzero"`
	AwaitPeer  bool   `json:"awaitPeer,omitzero"`
	Hold       bool   `json:"hold,omitzero"`
	Linger     bool   `json:"linger,omitzero"`
}

// pickTPlan gives the script of the native listing and of the listing behind the gateway. The stand-in tells
// them apart by the gateway endpoint in its environment.
type pickTPlan struct {
	Native pickTScript `json:"native"`
	Wired  pickTScript `json:"wired"`
}

// pickTReport is what one stand-in observed, written before it answers.
type pickTReport struct {
	Mode        string   `json:"mode"`
	Args        []string `json:"args"`
	Env         []string `json:"env"`
	Cwd         string   `json:"cwd"`
	CwdMode     uint32   `json:"cwdMode"`
	Stdin       string   `json:"stdin"`
	AtAnswer    string   `json:"atAnswer"`
	Peer        bool     `json:"peer"`
	LingerReady bool     `json:"lingerReady,omitzero"`
	Witnesses   bool     `json:"witnesses"`
}

// pickTSpec is one row's call of the unit, read by the row process.
type pickTSpec struct {
	Call      string `json:"call"` // "run" or "forcli"
	Exe       string `json:"exe"`
	Home      string `json:"home"`
	Probe     string `json:"probe"`
	Report    string `json:"report"`
	Tmp       string `json:"tmp"`
	Witness   string `json:"witness"`
	TimeoutMS int64  `json:"timeoutMs"`
	Kimi      bool   `json:"kimi,omitzero"`
	File      string `json:"file,omitzero"`
	Version   string `json:"version,omitzero"`
	Cancel    bool   `json:"cancel,omitzero"`
	Watch     bool   `json:"watch,omitzero"`
}

// pickTRowResult is what the row process observed about its call.
type pickTRowResult struct {
	Panic     string   `json:"panic,omitzero"`
	Result    *Result  `json:"result"`
	Err       string   `json:"err,omitzero"`
	Canceled  bool     `json:"canceled,omitzero"`
	GroupGone bool     `json:"groupGone"`
	Children  string   `json:"children"`
	Events    []string `json:"events"`
	WatchErr  string   `json:"watchErr,omitzero"`
}

func TestGatewayFixtureHelper(t *testing.T) {
	gatewaytest.DispatchHelper(t, map[string]gatewaytest.HelperFunc{
		pickTStandInHelper: pickTStandIn,
		pickTRowHelper:     pickTRowProcess,
		pickTLingerHelper:  pickTLinger,
	})
}

// pickTAwaitFile reports whether a file matching pattern exists by deadline, checking once more when the
// deadline has passed.
func pickTAwaitFile(pattern string, deadline time.Time) bool {
	found := func() bool {
		matches, _ := filepath.Glob(pattern)
		return len(matches) > 0
	}
	for {
		if found() {
			return true
		}
		if !time.Now().Before(deadline) {
			return found()
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// pickTAwaitReports reports whether want stand-in reports exist by deadline, checking once more at the deadline.
func pickTAwaitReports(dir string, want int, deadline time.Time) bool {
	found := func() bool {
		names, _ := filepath.Glob(filepath.Join(dir, "report.*.json"))
		return len(names) >= want
	}
	for {
		if found() {
			return true
		}
		if !time.Now().Before(deadline) {
			return found()
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// pickTOpenWitness opens a read end of the witness FIFO without waiting for a writer.
func pickTOpenWitness(fifo string) (int, error) {
	return unix.Open(fifo, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
}

// pickTReadEOF reads the witness until end of input, meaning that no process holds it for writing, and
// reports whether that happened by until. It reads once more when until has passed, so a state that is
// ready then is used. It starts no goroutine.
func pickTReadEOF(fd int, until time.Time) bool {
	var buf [64]byte
	for {
		n, err := unix.Read(fd, buf[:])
		switch {
		case err == nil && n == 0:
			return true
		case err == nil:
			continue
		case !errors.Is(err, unix.EAGAIN) && !errors.Is(err, unix.EINTR):
			return false
		}
		remaining := time.Until(until)
		if remaining <= 0 {
			n, err := unix.Read(fd, buf[:])
			return err == nil && n == 0
		}
		fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
		_, _ = unix.Poll(fds, int(min(remaining, time.Second).Milliseconds())+1)
	}
}

// pickTAcquire opens the witness for writing without waiting and without creating, and keeps the descriptor
// open until this process ends. While holding it, it checks that the name still identifies the opened FIFO:
// an open that resolved the name before the test closed admission but completed after it then finds the name
// changed. It reports false, after closing the descriptor, when the open or the check fails; the caller then
// exits without writing anything.
func pickTAcquire(fifo string) bool {
	fd, err := unix.Open(fifo, unix.O_WRONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return false
	}
	var held, named unix.Stat_t
	if unix.Fstat(fd, &held) != nil || unix.Stat(fifo, &named) != nil ||
		uint32(held.Mode)&unix.S_IFMT != unix.S_IFIFO || held.Dev != named.Dev || held.Ino != named.Ino {
		_ = unix.Close(fd)
		return false
	}
	return true
}

// pickTStdinState reports, at the moment the stand-in answers, whether the input on fd, which reader wraps, holds
// unread data, has reached end of input or a hang-up, or is open and empty. It never waits for input: every
// poll it makes has a zero timeout. A poll that a signal interrupted is made again only while now is still
// before deadline, the stand-in's own; an interruption with no time left, any other poll error and a failed
// read are reported as errors, never as one of the states. The stand-in passes unix.Poll and time.Now.
func pickTStdinState(reader *bufio.Reader, fd int, deadline time.Time, now func() time.Time, poll func(fds []unix.PollFd, timeout int) (int, error)) string {
	if reader.Buffered() > 0 {
		return "data"
	}
	fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	for {
		_, err := poll(fds, 0)
		if err == nil {
			break
		}
		if !errors.Is(err, unix.EINTR) {
			return "error: " + err.Error()
		}
		if !now().Before(deadline) {
			return "error: " + err.Error() + ", with no time left before the stand-in's deadline to poll again"
		}
	}
	switch revents := fds[0].Revents; {
	case revents&(unix.POLLHUP|unix.POLLERR|unix.POLLNVAL) != 0:
		return "eof"
	case revents&unix.POLLIN != 0:
		var b [1]byte
		n, err := unix.Read(fd, b[:])
		switch {
		case err != nil:
			return "error: read: " + err.Error()
		case n > 0:
			return "data"
		default:
			return "eof"
		}
	default:
		return "open"
	}
}

// pickTStandIn answers the initialize handshake as the plan in its report directory says. Its standard output
// goes to the unit and its standard error is discarded, so it records what it saw, and any error of its own, in
// files of that directory. Its plan ends pickTLife after its own code started, and its exit timer ends it
// pickTExitGrace later whatever it is doing; a normal exit first waits for its linger.
func pickTStandIn(t testing.TB, args []string) {
	time.AfterFunc(pickTLife+pickTExitGrace, func() { syscall.Exit(4) })
	deadline := time.Now().Add(pickTLife)
	dir, fifo, probeArgs := args[0], args[1], args[2:]
	if !pickTAcquire(fifo) {
		syscall.Exit(3)
	}
	// The process ID is the script's: exec keeps it.
	pid := strconv.Itoa(os.Getpid())
	if err := os.WriteFile(filepath.Join(dir, "launch."+pid), nil, 0o600); err != nil {
		syscall.Exit(3)
	}
	var lingerDone chan struct{}
	exit := func(code int) {
		if lingerDone != nil {
			<-lingerDone
		}
		syscall.Exit(code)
	}
	fail := func(err error) {
		_ = os.WriteFile(filepath.Join(dir, "error."+pid+".txt"), []byte(err.Error()+"\n"), 0o600)
		exit(3)
	}
	mode, peer := "native", "wired"
	if os.Getenv("ANTHROPIC_BASE_URL") == pickTGatewayURL {
		mode, peer = "wired", "native"
	}
	if err := os.WriteFile(filepath.Join(dir, "started."+mode+"."+pid), nil, 0o600); err != nil {
		fail(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "plan.json"))
	if err != nil {
		fail(err)
	}
	var plan pickTPlan
	if err := json.Unmarshal(data, &plan); err != nil {
		fail(err)
	}
	script := plan.Native
	if mode == "wired" {
		script = plan.Wired
	}
	// A shell exports its logical working directory, which Getwd may return; resolve it as the test does.
	cwd, err := os.Getwd()
	if err == nil {
		cwd, err = filepath.EvalSymlinks(cwd)
	}
	if err != nil {
		fail(err)
	}
	info, err := os.Stat(".")
	if err != nil {
		fail(err)
	}
	report := pickTReport{Mode: mode, Args: probeArgs, Env: os.Environ(), Cwd: cwd, CwdMode: uint32(info.Mode()), Witnesses: true}
	slices.Sort(report.Env)

	if script.Linger {
		// The linger stays in this listing's process group and registers on the witness itself; the launcher
		// started here waits for it on a normal exit, and it ends itself after pickTLingerLife.
		home := filepath.Join(dir, "linger-"+pid)
		if err := os.Mkdir(home, 0o700); err != nil {
			fail(err)
		}
		env := gatewaytest.NewEnv(home, nil, map[string]string{"TMPDIR": os.Getenv("TMPDIR")}, nil)
		ready := filepath.Join(dir, "linger-ready."+pid)
		cmd, err := env.HelperCommand(t, pickTLingerHelper, fifo, ready)
		if err != nil {
			fail(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "linger-launch."+pid), nil, 0o600); err != nil {
			fail(err)
		}
		lingerDone = make(chan struct{})
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: false}
		go func() {
			defer close(lingerDone)
			_ = env.RunFixtureWithin(cmd, pickTRowLimit)
		}()
		report.LingerReady = pickTAwaitFile(ready, deadline)
	}

	reader := bufio.NewReader(os.Stdin)
	lines := make(chan string, 1)
	go func() {
		line, _ := reader.ReadString('\n')
		lines <- line
	}()
	lineTimer := time.NewTimer(time.Until(deadline))
	select {
	case report.Stdin = <-lines:
	case <-lineTimer.C:
		select {
		case report.Stdin = <-lines:
		default:
			fail(errors.New("no initialize line before the deadline"))
		}
	}
	if script.AwaitPeer {
		report.Peer = pickTAwaitFile(filepath.Join(dir, "started."+peer+".*"), deadline)
	}
	report.AtAnswer = pickTStdinState(reader, 0, deadline, time.Now, unix.Poll)

	encoded, err := json.Marshal(report)
	if err != nil {
		fail(err)
	}
	staged := filepath.Join(dir, "report."+pid+".tmp")
	if err := os.WriteFile(staged, encoded, 0o600); err != nil {
		fail(err)
	}
	if err := os.Rename(staged, filepath.Join(dir, "report."+pid+".json")); err != nil {
		fail(err)
	}
	if script.StderrFill > 0 {
		// The filler ends with a line ending, so that a line written after it stays a line of its own.
		filler := bytes.Repeat([]byte("stand-in diagnostic filler\n"), script.StderrFill/27+1)[:script.StderrFill]
		_, _ = os.Stderr.Write(append(filler, '\n'))
	}
	_, _ = io.WriteString(os.Stderr, script.Stderr)
	_, _ = io.WriteString(os.Stdout, script.Stdout)
	if script.Hold {
		time.Sleep(time.Until(deadline))
		// Reaching this point means the unit let the listing run to its own deadline instead of stopping it.
		_ = os.WriteFile(filepath.Join(dir, "held."+pid), nil, 0o600)
	}
	// Exit at once: a test binary that returns normally prints its own summary on standard output.
	exit(0)
}

// pickTLinger arms its exit timer first, then acquires the witness and checks its name. When that fails it
// returns without touching anything; otherwise it publishes "held" in its ready file and lives until its timer
// ends it.
func pickTLinger(_ testing.TB, args []string) {
	time.AfterFunc(pickTLingerLife, func() { syscall.Exit(0) })
	fifo, ready := args[0], args[1]
	if !pickTAcquire(fifo) {
		return
	}
	_ = os.WriteFile(ready, []byte("held"), 0o600)
	// The exit timer ends this process before the sleep does.
	time.Sleep(2 * pickTLingerLife)
}

// pickTEnviron is the caller's environment of every row: session-marked, setting two gateway keys, and
// pointing TMPDIR into the row's fixture directory.
func pickTEnviron(home, tmp string) []string {
	return []string{
		"HOME=" + home,
		"TMPDIR=" + tmp,
		"PICKER_FIXTURE_KEEP=kept",
		"CLAUDE_CODE_FIXTURE_KEEP=kept",
		"CLAUDECODE=1",
		"CLAUDE_CODE_ENTRYPOINT=cli",
		"CLAUDE_CODE_SSE_PORT=43123",
		"CLAUDE_CODE_SESSION_ID=fixture-session",
		"ANTHROPIC_BASE_URL=http://127.0.0.1:9/foreign",
		"ANTHROPIC_DEFAULT_OPUS_MODEL=foreign-opus",
	}
}

// pickTChildren reports whether this process has any child left: "none" when every child it started has been
// reaped, "running" for a child that has not exited, "unreaped" for one that exited and was not reaped (this
// call reaps it). It names no process: it asks about the children of this process as a set.
func pickTChildren() string {
	var status syscall.WaitStatus
	pid, err := syscall.Wait4(-1, &status, syscall.WNOHANG, nil)
	switch {
	case errors.Is(err, syscall.ECHILD):
		return "none"
	case err != nil:
		return "error: " + err.Error()
	case pid == 0:
		return "running"
	default:
		return "unreaped"
	}
}

// pickTRowProcess runs one row's call of the unit and records what it observed. It ends itself pickTRowLife
// after its own code started, whatever the unit is doing.
func pickTRowProcess(t testing.TB, args []string) {
	time.AfterFunc(pickTRowLife, func() { syscall.Exit(5) })
	dir := args[0]
	var out pickTRowResult
	data, err := os.ReadFile(filepath.Join(dir, "spec.json"))
	if err != nil {
		t.Fatal(err)
	}
	var spec pickTSpec
	if err := json.Unmarshal(data, &spec); err != nil {
		t.Fatal(err)
	}
	witness, err := pickTOpenWitness(spec.Witness)
	if err != nil {
		t.Fatal(err)
	}

	opts := Options{
		Executable: spec.Exe,
		Environ:    pickTEnviron(spec.Home, spec.Tmp),
		GatewayEnv: pickTGatewayEnv,
		Routes:     pickTNoRoutes(),
		TempDir:    spec.Probe,
		Timeout:    time.Duration(spec.TimeoutMS) * time.Millisecond,
	}
	if spec.Kimi {
		opts.Routes = pickTKimiRoutes()
	}
	var events func() ([]string, error)
	if spec.Watch {
		if events, err = pickTWatch(filepath.Dir(spec.File)); err != nil {
			out.WatchErr = err.Error()
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	var canceller sync.WaitGroup
	if spec.Cancel {
		canceller.Go(func() {
			// Cancel once both listings have written their reports, so the probe is under way.
			if pickTAwaitReports(spec.Report, 2, time.Now().Add(pickTLife)) {
				cancel()
			}
		})
	}
	func() {
		defer func() {
			if r := recover(); r != nil {
				out.Panic = fmt.Sprint(r)
				out.Children = pickTChildren()
			}
		}()
		// The children are sampled as soon as the unit returns, before anything here cancels or waits.
		switch spec.Call {
		case "run":
			result := Run(ctx, opts)
			out.Children = pickTChildren()
			out.Result = &result
		case "forcli":
			result, err := ForCLI(ctx, opts, spec.File, spec.Version)
			out.Children = pickTChildren()
			out.Result = result
			if err != nil {
				out.Err = err.Error()
				out.Canceled = errors.Is(err, context.Canceled)
			}
		}
	}()
	cancel()
	canceller.Wait()
	if events != nil {
		if out.Events, err = events(); err != nil {
			out.WatchErr = err.Error()
		}
	}
	out.GroupGone = pickTReadEOF(witness, time.Now().Add(pickTGoneLimit))
	_ = unix.Close(witness)

	encoded, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "result.tmp"), encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(dir, "result.tmp"), filepath.Join(dir, "result.json")); err != nil {
		t.Fatal(err)
	}
}

// pickTShellQuote quotes s for a POSIX shell.
func pickTShellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// pickTFixture is one row's stand-in Claude executable with its report directory, the caller's home, the
// directory the unit creates its private working directory in, the row process's directory and its sandbox,
// the TMPDIR of every process of the row, and the witness FIFO.
type pickTFixture struct {
	t       *testing.T
	exe     string
	report  string
	home    string
	probe   string
	row     string
	sandbox string
	tmp     string
	witness string // the FIFO, inside its own directory
}

// pickTNewFixture creates the witness FIFO and writes the stand-in script and the plan. The script only execs
// this test binary's stand-in helper, with the report directory and the witness path as its first arguments
// and the working directory the unit gave it open on descriptor 3, so the helper keeps that directory as its
// own. The script opens nothing else and writes nothing.
func pickTNewFixture(t *testing.T, plan pickTPlan) *pickTFixture {
	t.Helper()
	root := t.TempDir()
	f := &pickTFixture{
		t:       t,
		exe:     filepath.Join(root, "bin", "claude"),
		report:  filepath.Join(root, "report"),
		home:    filepath.Join(root, "home"),
		probe:   filepath.Join(root, "probe"),
		row:     filepath.Join(root, "row"),
		sandbox: filepath.Join(root, "sandbox"),
		tmp:     filepath.Join(root, "tmp"),
		witness: filepath.Join(root, "witness", "fifo"),
	}
	for _, dir := range []string{filepath.Dir(f.exe), f.report, f.home, f.probe, f.row, f.sandbox, f.tmp, filepath.Dir(f.witness)} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := unix.Mkfifo(f.witness, 0o600); err != nil {
		t.Fatal(err)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	script := "#!/bin/sh\n" +
		"exec " + strings.Join([]string{
		pickTShellQuote(self), pickTShellQuote("-test.run=^TestGatewayFixtureHelper$"), "--",
		pickTShellQuote("--gatewaytest-helper=" + pickTStandInHelper), pickTShellQuote(f.report), pickTShellQuote(f.witness),
	}, " ") + ` "$@" 3<.` + "\n"
	if err := os.WriteFile(f.exe, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.report, "plan.json"), encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			f.dump()
		}
	})
	return f
}

// spec fills the fixture's paths into a row's call.
func (f *pickTFixture) spec(call string, timeout time.Duration) pickTSpec {
	return pickTSpec{Call: call, Exe: f.exe, Home: f.home, Probe: f.probe, Report: f.report, Tmp: f.tmp, Witness: f.witness, TimeoutMS: timeout.Milliseconds()}
}

// run executes the row's call in a row process started, bounded and reaped by the gatewaytest launcher, then
// waits until nothing the row started is still running, so that the row's fixtures can be removed. When that
// takes longer than pickTContainLimit it waits once more, for pickTLongestLife plus pickTMargin, and fails the
// row either way. It reports false, after failing the row, when the row process left no result or the unit
// panicked.
func (f *pickTFixture) run(spec pickTSpec) (pickTRowResult, bool) {
	t := f.t
	t.Helper()
	encoded, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.row, "spec.json"), encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	witness, err := pickTOpenWitness(f.witness)
	if err != nil {
		t.Fatal(err)
	}
	env := gatewaytest.NewEnv(f.sandbox, nil, map[string]string{"TMPDIR": f.tmp}, nil)
	cmd, err := env.HelperCommand(t, pickTRowHelper, f.row)
	if err != nil {
		_ = unix.Close(witness)
		_ = f.closeAdmission()
		t.Fatal(err)
	}
	runErr := env.RunFixtureWithin(cmd, pickTRowLimit)
	// The launcher has reaped the row process when it returns.
	f.contain(witness)
	_ = unix.Close(witness)

	var res pickTRowResult
	data, err := os.ReadFile(filepath.Join(f.row, "result.json"))
	if err != nil {
		t.Errorf("the row process left no result (launcher: %v): %v", runErr, err)
		return res, false
	}
	if err := json.Unmarshal(data, &res); err != nil {
		t.Fatalf("row result: %v", err)
	}
	if res.Panic != "" {
		t.Errorf("the unit panicked: %s", res.Panic)
		return res, false
	}
	return res, true
}

// contain releases the row's fixtures only after admission to the witness is closed and every holder has let
// go of it. It is called after the launcher has reaped the row process.
func (f *pickTFixture) contain(witness int) {
	t := f.t
	t.Helper()
	// Close admission: once the path is gone no process can acquire the witness, and a listing or linger that
	// does not hold it exits without touching the fixtures. The read end this test holds stays open.
	if !f.closeAdmission() {
		// Admission may still be open, so end of input proves nothing. Every process of the row ends within
		// its lifetime; release the fixtures only after the longest of them.
		t.Errorf("admission to the witness could not be closed; waiting %v before releasing the fixtures", pickTLongestLife+pickTMargin)
		time.Sleep(pickTLongestLife + pickTMargin)
		return
	}
	// Drain: end of input means that no holder is left.
	if pickTReadEOF(witness, time.Now().Add(pickTContainLimit)) {
		return
	}
	// A holder is still running. Wait once more, for the longest lifetime of any process of the row; the row
	// fails either way.
	if pickTReadEOF(witness, time.Now().Add(pickTLongestLife+pickTMargin)) {
		t.Errorf("containment was late: a process of the row still held the witness %v after admission closed", pickTContainLimit)
	} else {
		t.Errorf("a process of the row outlived its lifetime: it still held the witness %v after admission closed", pickTContainLimit+pickTLongestLife+pickTMargin)
	}
}

// closeAdmission renames the witness's directory in one step, so that the witness path stops resolving and
// nothing can be created at it. It reports whether the rename succeeded.
func (f *pickTFixture) closeAdmission() bool {
	dir := filepath.Dir(f.witness)
	if err := os.Rename(dir, dir+"-closed"); err != nil {
		f.t.Errorf("closing admission to the witness: %v", err)
		return false
	}
	return true
}

// count returns the number of files in the report directory that match pattern.
func (f *pickTFixture) count(pattern string) int {
	f.t.Helper()
	names, err := filepath.Glob(filepath.Join(f.report, pattern))
	if err != nil {
		f.t.Fatal(err)
	}
	return len(names)
}

// readReports returns the stand-ins' reports in file name order.
func (f *pickTFixture) readReports() []pickTReport {
	f.t.Helper()
	names, err := filepath.Glob(filepath.Join(f.report, "report.*.json"))
	if err != nil {
		f.t.Fatal(err)
	}
	var reports []pickTReport
	for _, name := range names {
		data, err := os.ReadFile(name)
		if err != nil {
			f.t.Fatal(err)
		}
		var r pickTReport
		if err := json.Unmarshal(data, &r); err != nil {
			f.t.Fatalf("%s: %v", name, err)
		}
		reports = append(reports, r)
	}
	return reports
}

// reportsByMode requires exactly one report for each listing.
func (f *pickTFixture) reportsByMode() (native, wired pickTReport, ok bool) {
	f.t.Helper()
	byMode := map[string][]pickTReport{}
	for _, r := range f.readReports() {
		byMode[r.Mode] = append(byMode[r.Mode], r)
	}
	if len(byMode["native"]) != 1 || len(byMode["wired"]) != 1 {
		f.t.Errorf("want one native and one gateway listing, got %d native and %d behind the gateway", len(byMode["native"]), len(byMode["wired"]))
		return pickTReport{}, pickTReport{}, false
	}
	return byMode["native"][0], byMode["wired"][0], true
}

// dump logs every file of the report and row directories, for a failing row.
func (f *pickTFixture) dump() {
	for _, dir := range []string{f.report, f.row} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			f.t.Logf("%s: %v", dir, err)
			continue
		}
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			data, err := os.ReadFile(filepath.Join(dir, e.Name()))
			if err != nil {
				f.t.Logf("%s: %v", e.Name(), err)
				continue
			}
			if len(data) > 4096 {
				data = data[:4096]
			}
			f.t.Logf("%s: %s", e.Name(), data)
		}
	}
}

// assertStopped requires want started listings, all of them and their lingers gone when the unit returned,
// every child of the row process reaped by then, and, unless held is allowed, no listing left to reach its own
// deadline.
func (f *pickTFixture) assertStopped(res pickTRowResult, want int, heldAllowed bool) {
	f.t.Helper()
	if got := f.count("launch.*"); want >= 0 && got != want {
		f.t.Errorf("the stand-in script started %d listings, want %d", got, want)
	}
	if !res.GroupGone {
		f.t.Errorf("a listing or a process in its group was still running %v after the unit returned", pickTGoneLimit)
	}
	if res.Children != "none" {
		f.t.Errorf("children of the process that ran the unit after it returned: %s, want none", res.Children)
	}
	if held := f.count("held.*"); !heldAllowed && held != 0 {
		f.t.Errorf("%d listings ran to their own deadline instead of being stopped by the unit", held)
	}
	if errs := f.count("error.*"); errs != 0 {
		f.t.Errorf("%d stand-ins recorded an error of their own", errs)
	}
	for _, r := range f.readReports() {
		if !r.Witnesses {
			f.t.Errorf("the %s listing does not hold the witness, so its end of input proves nothing about it", r.Mode)
		}
	}
	if entries, err := os.ReadDir(f.tmp); err != nil || len(entries) != 0 {
		f.t.Errorf("processes of the row left %d entries in their TMPDIR (%v)", len(entries), err)
	}
	lingers, err := filepath.Glob(filepath.Join(f.report, "linger-ready.*"))
	if err != nil {
		f.t.Fatal(err)
	}
	for _, name := range lingers {
		if data, err := os.ReadFile(name); err != nil || string(data) != "held" {
			f.t.Errorf("a linger does not hold the witness: %q, %v", data, err)
		}
	}
}

// assertProbeDirEmpty requires that the private working directory was removed.
func (f *pickTFixture) assertProbeDirEmpty() {
	f.t.Helper()
	entries, err := os.ReadDir(f.probe)
	if err != nil {
		f.t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if len(names) != 0 {
		f.t.Errorf("the unit left %q in its temporary directory", names)
	}
}

// pickTWithoutShellNames removes the names pickTShellNames lists from a sorted environment.
func pickTWithoutShellNames(env []string) []string {
	return slices.DeleteFunc(slices.Clone(env), func(entry string) bool {
		name, _, _ := strings.Cut(entry, "=")
		return slices.Contains(pickTShellNames, name)
	})
}

// TestPickerHandshake decides how Run takes the two listings: one private working directory, two concurrent
// children of the configured executable with the fixed arguments and scrubbed environments, the initialize line
// written while standard input stays open, only standard output read, the first control response used, and both
// children and their process groups stopped and reaped before Run returns and removes the directory.
func TestPickerHandshake(t *testing.T) {
	answer := func(models string) pickTScript { return pickTScript{Stdout: pickTResponse(models) + "\n"} }
	tests := map[string]struct {
		plan    pickTPlan
		missing bool
		kimi    bool // the caller's snapshot lists the dynamic route kimi-k3
		timeout time.Duration
		want    Result
		started int
		// heldAllowed marks the row whose listings never answer: whether the unit stops them before their own
		// deadline depends on how long it waits, which these rows do not decide.
		heldAllowed bool
		checkChild  bool
	}{
		// Catches sequential listings (each stand-in waits for the other to start), a shell or changed
		// arguments, hooks left enabled, a working directory that is not one private directory inside
		// TempDir, session markers or the caller's gateway keys inherited by the native listing, the gateway
		// environment not overlaid on the wired one, an initialize line other than the exact one, and
		// standard input closed, or written to again, before the answer.
		"success: two concurrent listings with fixed arguments, scrubbed environments and stdin left open": {
			plan: pickTPlan{
				Native: pickTScript{Stdout: pickTResponse(pickTNativeModels) + "\n", AwaitPeer: true},
				Wired:  pickTScript{Stdout: pickTResponse(pickTWiredModels) + "\n", AwaitPeer: true},
			},
			timeout:    15 * time.Second,
			want:       pickTMismatch,
			started:    2,
			checkChild: true,
		},
		// Catches a reader that waits for a line ending: the listings never end their response line and keep
		// running past the probe budget, so only parsing the complete document as it arrives is verified.
		"success: a complete response without a line ending is used while the child keeps running": {
			plan: pickTPlan{
				Native: pickTScript{Stdout: pickTResponse(pickTNativeModels), Hold: true},
				Wired:  pickTScript{Stdout: pickTResponse(pickTWiredModels), Hold: true},
			},
			timeout: 8 * time.Second,
			want:    pickTMismatch,
			started: 2,
		},
		// Catches a unit that, after an early response, returns while a listing or the linger in its process
		// group is still running, stops only the listing and not its group, waits for the listings to end on
		// their own instead of stopping them, or returns before it reaped them.
		"success: listings that keep running after their response are stopped with their process groups": {
			plan: pickTPlan{
				Native: pickTScript{Stdout: pickTResponse(pickTNativeModels) + "\n", Hold: true, Linger: true},
				Wired:  pickTScript{Stdout: pickTResponse(pickTWiredModels) + "\n", Hold: true, Linger: true},
			},
			timeout: 15 * time.Second,
			want:    pickTMismatch,
			started: 2,
		},
		// Catches a reason that does not name the requested budget in milliseconds, and listings left running
		// or unreaped when Run returns. Whether the unit waited the requested time is not decided here.
		"error: listings that never answer give an unverified result naming the budget": {
			plan:        pickTPlan{Native: pickTScript{Hold: true}, Wired: pickTScript{Hold: true}},
			timeout:     5 * time.Second,
			want:        Result{Unverified: "claude did not list its /model rows within 5000ms"},
			started:     2,
			heldAllowed: true,
		},
		// Catches output without a control response, from a child that exits, taken as a verified empty
		// listing, and a unit that verifies when only one of the two listings answered.
		"error: a listing that exits without a control response makes the result unverified": {
			plan: pickTPlan{
				Native: answer(pickTNativeModels),
				Wired:  pickTScript{Stdout: "model-gateway stand-in starting\n" + `{"type":"system","subtype":"init"}` + "\n"},
			},
			timeout: 15 * time.Second,
			want:    Result{Unverified: "claude did not list its /model rows within 15000ms"},
			started: 2,
		},
		// Catches a control response without models treated as no response: it is a verified empty listing, so
		// no family has a native expectation.
		"success: a control response without models is a verified empty native listing": {
			plan: pickTPlan{
				Native: pickTScript{Stdout: `{"type":"control_response","response":{"subtype":"error","request_id":"picker-guard","error":"no models"}}` + "\n"},
				Wired:  answer(pickTWiredModels),
			},
			timeout: 15 * time.Second,
			want:    Result{Previous: []string{"claude-sonnet-4-5"}, GatewayRows: 1},
			started: 2,
		},
		// Catches an empty model array treated as no response: every native family is then missing behind the
		// gateway, with no Codex or Grok rows.
		"error: an empty model array behind the gateway is a verified empty listing": {
			plan:    pickTPlan{Native: answer(pickTNativeModels), Wired: answer(`[]`)},
			timeout: 15 * time.Second,
			want: Result{Failures: []Failure{
				{Family: "opus", Expected: "claude-opus-5-5", Actual: nil},
				{Family: "sonnet", Expected: "claude-sonnet-5", Actual: nil},
			}},
			started: 2,
		},
		// Catches a unit that stops at a line it cannot parse, accepts any message type, or takes the last
		// control response: the first parsable control response decides and the later one lists nothing.
		"success: the first parsable control response decides": {
			plan: pickTPlan{
				Native: pickTScript{Stdout: "not json\n" + `{"type":"control_response",` + "\n" +
					`{"type":"system","subtype":"init","models":[]}` + "\n" +
					pickTResponse(pickTNativeModels) + "\n" + pickTResponse(`[]`) + "\n"},
				Wired: pickTScript{Stdout: pickTResponse(pickTWiredModels) + "\n" + pickTResponse(`[]`) + "\n"},
			},
			timeout: 15 * time.Second,
			want:    pickTMismatch,
			started: 2,
		},
		// Catches standard error read as listing output (each listing first writes a control response listing
		// nothing there), and a standard error pipe that is not drained (each listing first writes 1 MiB to it).
		"success: standard error is neither read nor able to block the child": {
			plan: pickTPlan{
				Native: pickTScript{StderrFill: 1 << 20, Stderr: pickTResponse(`[]`) + "\n", Stdout: pickTResponse(pickTNativeModels) + "\n"},
				Wired:  pickTScript{StderrFill: 1 << 20, Stderr: pickTResponse(`[]`) + "\n", Stdout: pickTResponse(pickTWiredModels) + "\n"},
			},
			timeout: 15 * time.Second,
			want:    pickTMismatch,
			started: 2,
		},
		// Catches a unit that counts gateway rows with a snapshot other than the caller's: claude-kimi-k3 is a
		// gateway row only under the caller's snapshot, which lists kimi-k3.
		"success: gateway rows are counted with the caller's route snapshot": {
			plan: pickTPlan{
				Native: answer(pickTNativeModels),
				Wired: answer(`[{"value":"claude-opus-4-1","displayName":"Opus 4.1","resolvedModel":"claude-opus-4-1"},` +
					`{"value":"claude-sonnet-4-5","displayName":"Sonnet 4.5 (previous)","resolvedModel":"claude-sonnet-4-5"},` +
					`{"value":"claude-gpt-6-sol","displayName":"GPT-6 Sol (Codex)","resolvedModel":"claude-gpt-6-sol"},` +
					`{"value":"claude-kimi-k3","displayName":"kimi-k3 (Kimi)","resolvedModel":"claude-kimi-k3"}]`),
			},
			kimi:    true,
			timeout: 15 * time.Second,
			want: Result{
				Failures:    pickTMismatch.Failures,
				Previous:    []string{"claude-sonnet-4-5"},
				GatewayRows: 2,
			},
			started: 2,
		},
		// Catches a start error that is not an unverified result, one that leaves the working directory, and a
		// zero budget that does not mean the default of 20000 ms.
		"error: an executable that cannot start gives an unverified result with the default budget": {
			missing: true,
			timeout: 0,
			want:    Result{Unverified: "claude did not list its /model rows within 20000ms"},
			started: 0,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := pickTNewFixture(t, tt.plan)
			spec := f.spec("run", tt.timeout)
			if tt.missing {
				spec.Exe = filepath.Join(filepath.Dir(f.exe), "missing-claude")
			}
			spec.Kimi = tt.kimi
			res, ok := f.run(spec)
			if !ok {
				return
			}
			if diff := gocmp.Diff(&tt.want, res.Result, pickTResultOptions); diff != "" {
				t.Errorf("Run (-want +got):\n%s", diff)
			}
			f.assertStopped(res, tt.started, tt.heldAllowed)
			f.assertProbeDirEmpty()
			for _, r := range f.readReports() {
				if (r.Mode == "native" && tt.plan.Native.Linger) || (r.Mode == "wired" && tt.plan.Wired.Linger) {
					if !r.LingerReady {
						t.Errorf("the %s listing's linger was not running before the listing answered", r.Mode)
					}
				}
			}
			if !tt.checkChild {
				return
			}
			native, wired, ok := f.reportsByMode()
			if !ok {
				return
			}
			probe, err := filepath.EvalSymlinks(f.probe)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range []pickTReport{native, wired} {
				if diff := gocmp.Diff(pickTProbeArgs, r.Args); diff != "" {
					t.Errorf("%s listing arguments (-want +got):\n%s", r.Mode, diff)
				}
				if diff := gocmp.Diff(pickTInitialize, r.Stdin); diff != "" {
					t.Errorf("%s listing standard input (-want +got):\n%s", r.Mode, diff)
				}
				if r.AtAnswer != "open" {
					t.Errorf("%s listing: when it answered, standard input was %q, want open with nothing more written", r.Mode, r.AtAnswer)
				}
				if !r.Peer {
					t.Errorf("%s listing: the other listing had not started while this one waited for it", r.Mode)
				}
				if rel, err := filepath.Rel(probe, r.Cwd); err != nil || rel == "." || !filepath.IsLocal(rel) {
					t.Errorf("%s listing ran in %q, want a directory inside %q", r.Mode, r.Cwd, probe)
				}
				if m := fs.FileMode(r.CwdMode); !m.IsDir() || m.Perm()&0o077 != 0 {
					t.Errorf("%s listing working directory mode = %v, want a directory with no group or other access", r.Mode, m)
				}
				if _, err := os.Lstat(r.Cwd); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("%s listing working directory %q still exists after Run (lstat: %v)", r.Mode, r.Cwd, err)
				}
			}
			if native.Cwd != wired.Cwd {
				t.Errorf("the listings ran in different directories: %q and %q", native.Cwd, wired.Cwd)
			}
			wantNative := []string{"CLAUDE_CODE_FIXTURE_KEEP=kept", "HOME=" + f.home, "PICKER_FIXTURE_KEEP=kept", "TMPDIR=" + f.tmp}
			if diff := gocmp.Diff(wantNative, pickTWithoutShellNames(native.Env)); diff != "" {
				t.Errorf("native listing environment (-want +got):\n%s", diff)
			}
			wantWired := []string{
				"ANTHROPIC_BASE_URL=" + pickTGatewayURL,
				"ANTHROPIC_DEFAULT_OPUS_MODEL=claude-opus-5-5",
				"CLAUDE_CODE_FIXTURE_GATEWAY=on",
				"CLAUDE_CODE_FIXTURE_KEEP=kept",
				"HOME=" + f.home,
				"PICKER_FIXTURE_KEEP=kept",
				"TMPDIR=" + f.tmp,
			}
			if diff := gocmp.Diff(wantWired, pickTWithoutShellNames(wired.Env)); diff != "" {
				t.Errorf("gateway listing environment (-want +got):\n%s", diff)
			}
		})
	}
}

// pickTCheckedAt matches the checkedAt line of a record and captures its value: a JSON integer without sign,
// fraction or exponent.
var pickTCheckedAt = regexp.MustCompile(`\n  "checkedAt": (0|[1-9][0-9]*),\n`)

// TestPickerVersionRecord decides the recorded verdict: no CLI version means no probe and no record; a record for
// the same version is reused, verified or not; any other case probes and records the verdict by an atomic private
// replacement, with an exact two-arm layout, unless the caller cancels first or the record cannot be written.
func TestPickerVersionRecord(t *testing.T) {
	const opaque = "build 7f3e+local"
	saved := func(version, rest string) string {
		return "{\n  \"cliVersion\": \"" + version + "\",\n  \"checkedAt\": 1764000000000,\n" + rest + "}\n"
	}
	savedUnverified := saved("2.1.0", "  \"unverified\": \"claude did not list its /model rows within 8000ms\"\n")
	savedEmpty := saved("2.1.0", "  \"failures\": [],\n  \"previous\": [],\n  \"gatewayRows\": 0\n")
	savedFailures := saved("2.1.0", "  \"failures\": [\n"+
		"    {\n      \"family\": \"fable\",\n      \"expected\": \"claude-fable-5\",\n      \"actual\": null\n    },\n"+
		"    {\n      \"family\": \"opus\",\n      \"expected\": \"claude-opus-5-5\",\n      \"actual\": \"claude-gpt-6-sol\"\n    }\n"+
		"  ],\n  \"previous\": [\n    \"claude-sonnet-4-5\",\n    \"claude-opus-4-1\"\n  ],\n  \"gatewayRows\": 2\n")
	savedOther := saved("2.0.0", "  \"unverified\": \"claude did not list its /model rows within 8000ms\"\n")
	savedOpaque := saved(opaque, "  \"failures\": [],\n  \"previous\": [],\n  \"gatewayRows\": 3\n")
	// The recorded layouts; %d stands for checkedAt, whose format is checked separately.
	record := func(version, rest string) string {
		return "{\n  \"cliVersion\": \"" + version + "\",\n  \"checkedAt\": %d,\n" + rest + "}\n"
	}
	mismatchRest := "  \"failures\": [\n" +
		"    {\n      \"family\": \"opus\",\n      \"expected\": \"claude-opus-5-5\",\n      \"actual\": \"claude-opus-4-1\"\n    },\n" +
		"    {\n      \"family\": \"sonnet\",\n      \"expected\": \"claude-sonnet-5\",\n      \"actual\": null\n    }\n" +
		"  ],\n  \"previous\": [\n    \"claude-sonnet-4-5\"\n  ],\n  \"gatewayRows\": 1\n"
	recordMismatch := record("2.1.0", mismatchRest)
	recordOpaque := record(opaque, mismatchRest)
	recordEmpty := record("2.1.0", "  \"failures\": [],\n  \"previous\": [],\n  \"gatewayRows\": 0\n")
	recordUnverified := record("2.1.0", "  \"unverified\": \"claude did not list its /model rows within 15000ms\"\n")

	// The listings write lines of their own on both streams, which must never reach the record.
	mismatch := pickTPlan{
		Native: pickTScript{Stderr: "stand-in standard error line\n", Stdout: "stand-in standard output line\n" + pickTResponse(pickTNativeModels) + "\n"},
		Wired:  pickTScript{Stderr: "stand-in standard error line\n", Stdout: "stand-in standard output line\n" + pickTResponse(pickTWiredModels) + "\n"},
	}
	empty := pickTPlan{Native: pickTScript{Stdout: pickTResponse(`[]`) + "\n"}, Wired: pickTScript{Stdout: pickTResponse(`[]`) + "\n"}}
	silent := pickTPlan{Native: pickTScript{Stdout: "stand-in standard output line\n"}, Wired: pickTScript{Stdout: "stand-in standard output line\n"}}
	holding := pickTPlan{Native: pickTScript{Hold: true}, Wired: pickTScript{Hold: true}}

	tests := map[string]struct {
		plan       pickTPlan
		version    string
		saved      string // the record present before the call; empty means none, and no state directory
		blocked    bool   // the state directory path is a regular file
		cancel     bool   // the caller cancels once both listings have started
		watch      bool   // watch the state directory for how the record is replaced (Linux)
		noState    bool   // the call must not create the state directory either
		want       *Result
		wantErr    string // "", "canceled", or "publication" for any error that is not a cancellation
		wantRecord string
		started    int // listings the stand-in must have started; -1 leaves the number open
	}{
		// Catches a probe, a record, or a prepared state directory without a CLI version.
		"error: an empty CLI version neither probes nor records": {
			plan: mismatch, version: "", noState: true, want: nil, started: 0,
		},
		// Catches a missing or differently laid out record, a record that is not private or not in a newly
		// created private directory, a record that keeps the listings' own output, and children left unreaped.
		"success: a first probe is recorded with its verdict in a new private state directory": {
			plan: mismatch, version: "2.1.0", want: &pickTMismatch, wantRecord: recordMismatch, started: 2,
		},
		// Catches a unit that accepts only version-like strings as a cache key.
		"success: an opaque CLI version is a cache key for a first publication": {
			plan: mismatch, version: opaque, want: &pickTMismatch, wantRecord: recordOpaque, started: 2,
		},
		// Catches an empty verified verdict recorded without its empty lists and zero count, or as unverified.
		"success: an empty verified probe records empty failures, previous and a zero count": {
			plan: empty, version: "2.1.0", want: &Result{}, wantRecord: recordEmpty, started: 2,
		},
		// Catches an unverified probe left unrecorded, or recorded with the verified fields.
		"error: an unverified probe records only its reason after the common fields": {
			plan: silent, version: "2.1.0", want: &Result{Unverified: "claude did not list its /model rows within 15000ms"}, wantRecord: recordUnverified, started: 2,
		},
		// Catches a unit that probes again because the saved verdict for this version is unverified.
		"success: a saved unverified verdict for the same version is reused without a probe": {
			plan: mismatch, version: "2.1.0", saved: savedUnverified,
			want: &Result{Unverified: "claude did not list its /model rows within 8000ms"}, started: 0,
		},
		// Catches a saved empty verified verdict read back as unverified or probed again.
		"success: a saved empty verified verdict is reused as verified": {
			plan: mismatch, version: "2.1.0", saved: savedEmpty, want: &Result{}, started: 0,
		},
		// Catches a saved verdict whose failures, missing actual model, previous rows or count are not read back
		// as recorded.
		"success: a saved verdict with failures is reused as recorded": {
			plan: mismatch, version: "2.1.0", saved: savedFailures,
			want: &Result{
				Failures: []Failure{
					{Family: "fable", Expected: "claude-fable-5", Actual: nil},
					{Family: "opus", Expected: "claude-opus-5-5", Actual: new("claude-gpt-6-sol")},
				},
				Previous:    []string{"claude-sonnet-4-5", "claude-opus-4-1"},
				GatewayRows: 2,
			},
			started: 0,
		},
		// Catches a unit that does not match an opaque saved version to the same requested one.
		"success: a saved verdict for an opaque CLI version is reused": {
			plan: mismatch, version: opaque, saved: savedOpaque, want: &Result{GatewayRows: 3}, started: 0,
		},
		// Catches a saved verdict for another version reused, the record rewritten in place (another link to the
		// old record would see the new bytes), the destination name removed before the replacement is moved in,
		// the old mode kept, or a leftover file.
		"success: a saved verdict for another version is replaced atomically by a private record": {
			plan: mismatch, version: "2.1.0", saved: savedOther, watch: true, want: &pickTMismatch, wantRecord: recordMismatch, started: 2,
		},
		// Catches a record that cannot be read taken as a reusable verdict.
		"success: a saved record that is not JSON is probed again and replaced": {
			plan: mismatch, version: "2.1.0", saved: "stand-in record that is not JSON\n", watch: true, want: &pickTMismatch, wantRecord: recordMismatch, started: 2,
		},
		// Catches an unverified verdict recorded or returned after the caller cancelled, and listings left
		// running or unreaped on cancellation. Preparing the state directory is allowed.
		"error: cancellation before publication returns the context error and records nothing": {
			plan: holding, version: "2.1.0", cancel: true, want: nil, wantErr: "canceled", started: 2,
		},
		// Catches a prior record replaced or removed when the caller cancels.
		"error: cancellation before publication keeps a prior record unchanged": {
			plan: holding, version: "2.1.0", saved: savedOther, cancel: true, want: nil, wantErr: "canceled", started: 2,
		},
		// Catches a result returned, or the error dropped, when the record cannot be written. Whether the unit
		// probes before it finds that out is left open.
		"error: a record that cannot be written returns no result": {
			plan: mismatch, version: "2.1.0", blocked: true, want: nil, wantErr: "publication", started: -1,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := pickTNewFixture(t, tt.plan)
			state := filepath.Join(t.TempDir(), "state")
			file := filepath.Join(state, "picker-guard.json")
			var keep string
			var savedInfo fs.FileInfo
			switch {
			case tt.blocked:
				if err := os.WriteFile(state, []byte("stand-in file in place of the state directory\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			case tt.saved != "":
				if err := os.Mkdir(state, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(file, []byte(tt.saved), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(file, 0o644); err != nil {
					t.Fatal(err)
				}
				// A second link to the saved record shows whether the unit replaced the file or wrote into it.
				keep = filepath.Join(t.TempDir(), "saved-record-link")
				if err := os.Link(file, keep); err != nil {
					t.Fatal(err)
				}
				var err error
				if savedInfo, err = os.Stat(file); err != nil {
					t.Fatal(err)
				}
			}

			spec := f.spec("forcli", 15*time.Second)
			spec.File, spec.Version, spec.Cancel, spec.Watch = file, tt.version, tt.cancel, tt.watch
			res, ok := f.run(spec)
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.want, res.Result, pickTResultOptions); diff != "" {
				t.Errorf("ForCLI result (-want +got):\n%s", diff)
			}
			switch tt.wantErr {
			case "":
				if res.Err != "" {
					t.Errorf("ForCLI error = %s, want nil", res.Err)
				}
			case "canceled":
				if !res.Canceled {
					t.Errorf("ForCLI error = %q, want context.Canceled", res.Err)
				}
			case "publication":
				if res.Err == "" || res.Canceled {
					t.Errorf("ForCLI error = %q, want a publication error", res.Err)
				}
			}
			f.assertStopped(res, tt.started, tt.cancel)
			f.assertProbeDirEmpty()

			data, readErr := os.ReadFile(file)
			switch {
			case tt.wantRecord != "":
				if readErr != nil {
					t.Fatalf("no record: %v", readErr)
				}
				m := pickTCheckedAt.FindSubmatch(data)
				if m == nil {
					t.Fatalf("record has no checkedAt line holding a JSON integer:\n%s", data)
				}
				checkedAt, err := strconv.ParseInt(string(m[1]), 10, 64)
				if err != nil {
					t.Errorf("checkedAt %s does not parse as a 64-bit integer: %v", m[1], err)
				}
				if diff := gocmp.Diff(fmt.Sprintf(tt.wantRecord, checkedAt), string(data)); diff != "" {
					t.Errorf("record bytes (-want +got):\n%s", diff)
				}
				info, err := os.Stat(file)
				if err != nil {
					t.Fatal(err)
				}
				if got := info.Mode(); got != 0o600 {
					t.Errorf("record mode = %v, want %v", got, fs.FileMode(0o600))
				}
				dirInfo, err := os.Stat(state)
				if err != nil {
					t.Fatal(err)
				}
				if got := dirInfo.Mode(); tt.saved == "" && got != fs.ModeDir|0o700 {
					t.Errorf("new state directory mode = %v, want %v", got, fs.ModeDir|0o700)
				}
				entries, err := os.ReadDir(state)
				if err != nil {
					t.Fatal(err)
				}
				// The repository's atomic writer may keep its private staging subdirectory, empty, beside the
				// record; any other entry is a leftover of the replacement.
				var names []string
				for _, e := range entries {
					if e.Name() == atomicfile.StagingDirName && e.IsDir() {
						if staged, err := os.ReadDir(filepath.Join(state, e.Name())); err != nil || len(staged) != 0 {
							t.Errorf("the staging subdirectory is not empty: %d entries, %v", len(staged), err)
						}
						continue
					}
					names = append(names, e.Name())
				}
				if diff := gocmp.Diff([]string{"picker-guard.json"}, names); diff != "" {
					t.Errorf("state directory entries (-want +got):\n%s", diff)
				}
				if keep != "" {
					old, err := os.ReadFile(keep)
					if err != nil {
						t.Fatal(err)
					}
					if diff := gocmp.Diff(tt.saved, string(old)); diff != "" {
						t.Errorf("the old record's other link changed, so it was rewritten in place (-want +got):\n%s", diff)
					}
					keepInfo, err := os.Stat(keep)
					if err != nil {
						t.Fatal(err)
					}
					if os.SameFile(keepInfo, info) {
						t.Error("the record is still the old file, so it was rewritten in place rather than replaced")
					}
				}
				if tt.watch {
					pickTAssertReplacement(t, res, "picker-guard.json")
				}
			case tt.saved != "":
				if diff := gocmp.Diff(tt.saved, string(data)); diff != "" {
					t.Errorf("the prior record changed (-want +got):\n%s", diff)
				}
				if info, err := os.Stat(file); err != nil || !os.SameFile(savedInfo, info) {
					t.Errorf("the prior record was replaced (stat: %v)", err)
				}
			case tt.blocked:
				blocker, err := os.ReadFile(state)
				if err != nil || string(blocker) != "stand-in file in place of the state directory\n" {
					t.Errorf("the file in place of the state directory changed: %q, %v", blocker, err)
				}
			default:
				if !errors.Is(readErr, fs.ErrNotExist) {
					t.Errorf("a record exists after a call that must not record (read: %v)", readErr)
				}
				if _, err := os.Lstat(state); tt.noState && !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("the state directory exists after a call without a CLI version (lstat: %v)", err)
				}
			}
		})
	}
}

// pickTAssertReplacement requires that the only change the watch saw to the destination name was one rename onto
// it: no removal, creation or write of that name, so a reader never finds the name missing or partly written.
// Where no directory watch exists the row says that this is not decided.
func pickTAssertReplacement(t *testing.T, res pickTRowResult, name string) {
	t.Helper()
	if res.WatchErr == errors.ErrUnsupported.Error() {
		t.Logf("atomic visibility of %s is not decided on this platform", name)
		return
	}
	if res.WatchErr != "" {
		t.Errorf("directory watch: %s", res.WatchErr)
		return
	}
	var got []string
	for _, e := range res.Events {
		if kind, target, _ := strings.Cut(e, " "); target == name {
			got = append(got, kind)
		}
	}
	if diff := gocmp.Diff([]string{"MOVED_TO"}, got); diff != "" {
		t.Errorf("changes to %s seen in its directory (-want +got):\n%s\nall events: %q", name, diff, res.Events)
	}
}
