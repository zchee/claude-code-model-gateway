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
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/rogpeppe/go-internal/testscript"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/cli"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// The contract scripts can make a child inherit the home's publication lock, as a child that a sibling script forks
// while a command holds the lock does. publication-inherit arms the gate for the next model-gateway command; at the
// first environment lookup that command makes while a fresh flock of the home is refused, the gate starts a child
// holding duplicates of the descriptors that hold that flock and waits until the child reports holding them.
// publication-inherited fails unless that happened. model-gateway-in-child runs one model-gateway command in a child of
// its own against the script's home and environment; the child's runner kills and reaps it at cliPLCommandLimit, the
// command's exit status is recorded for want-exit and its output becomes the script's stdout and stderr, so that a
// failing command is still followed by the release. A child that reaches the limit fails the script with "TIMEOUT:"
// after the inheriting child has been released and joined. publication-inherit-release ends the inheriting child's
// input, logs what the child reported and how its runner ended, and fails unless the child kept its duplicates until
// then. A script that ends before the release still has the child joined and its report logged.

// cliPLInheritorHelper names the child that keeps the duplicates of the publication lock's descriptors.
const cliPLInheritorHelper = "publication-lock-inheritor"

type contractInheritKey struct{}

// contractInherit is one script's gate. A failure inside the gate runs inside the command under test, so it is recorded
// and reported by publication-inherited instead.
type contractInherit struct {
	mu     sync.Mutex
	tb     testing.TB
	armed  bool
	fired  bool
	err    error
	child  *cliPLChild
	count  int
	joined bool
}

// cliPLChild is the inheriting child, started through gatewaytest.
type cliPLChild struct {
	cmd     *exec.Cmd
	input   *os.File
	feed    *os.File
	recv    *io.PipeReader
	scanner *bufio.Scanner
	stderr  bytes.Buffer
	done    chan error
	lines   []string
	runErr  error
}

// contractInheritSetup gives the script its gate, disarmed, and joins the child, if any, when the script ends.
func contractInheritSetup(env *testscript.Env) {
	in := &contractInherit{}
	in.tb, _ = env.T().(testing.TB)
	env.Values[contractInheritKey{}] = in
	env.Defer(in.finish)
}

// finish joins a child the script did not release and logs its report, so that a script that failed before the release
// still shows whether the child kept its duplicates and how its runner ended.
func (in *contractInherit) finish() {
	in.mu.Lock()
	child, released := in.child, in.joined
	in.mu.Unlock()
	if released || child == nil {
		return
	}
	runErr := in.join()
	if in.tb != nil {
		in.tb.Logf("publication-lock gate at the script's end: child %d reported %q (all lines %q); run %v", cliPLPid(child.cmd), cliPLReports(child.lines), child.lines, runErr)
	}
}

// release joins the inheriting child unless the script already released it, logs what it reported and how its runner
// ended, and returns that account.
func (in *contractInherit) release(ts *testscript.TestScript) string {
	in.mu.Lock()
	child, released := in.child, in.joined
	in.mu.Unlock()
	if child == nil {
		return "no inheriting child was started"
	}
	runErr := in.join()
	account := fmt.Sprintf("inheriting child %d reported %q; run %v", cliPLPid(child.cmd), cliPLReports(child.lines), runErr)
	if !released {
		ts.Logf("publication-lock gate: %s", account)
	}
	return account
}

// cliPLPid returns the process id of cmd, or 0 when it never started.
func cliPLPid(cmd *exec.Cmd) int {
	if cmd.Process == nil {
		return 0
	}
	return cmd.Process.Pid
}

// contractInheritLookup returns lookup itself unless the script armed its gate, which this call disarms; then it
// returns a lookup that runs the gate before each answer until the gate has fired.
func contractInheritLookup(ts *testscript.TestScript, home string, lookup func(string) (string, bool)) func(string) (string, bool) {
	in, _ := ts.Value(contractInheritKey{}).(*contractInherit)
	if in == nil {
		return lookup
	}
	in.mu.Lock()
	armed := in.armed
	in.armed = false
	in.mu.Unlock()
	if !armed {
		return lookup
	}
	return func(key string) (string, bool) {
		in.observe(home)
		return lookup(key)
	}
}

// observe fires the gate once, at the first call made while a fresh flock of home is refused.
func (in *contractInherit) observe(home string) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.fired || !errors.Is(cliPLProbe(home), unix.EWOULDBLOCK) {
		return
	}
	in.fired = true
	if in.tb == nil {
		in.err = errors.New("the script's test is not a testing.TB; no child can be started")
		return
	}
	dups, err := cliPLLockDuplicates(home)
	defer func() {
		for _, f := range dups {
			_ = f.Close()
		}
	}()
	switch {
	case err != nil:
		in.err = err
		return
	case len(dups) == 0:
		in.err = fmt.Errorf("no descriptor of this process holds the flock of %s while it is held", home)
		return
	}
	in.child, err = cliPLStart(in.tb, dups, home, strconv.Itoa(len(dups)))
	if err != nil {
		in.err = err
		return
	}
	in.count = len(dups)
	if !in.child.await(fmt.Sprintf(" %d", len(dups))) {
		in.joined = true
		runErr := in.child.join()
		in.err = errors.Join(fmt.Errorf("the child did not report holding %d duplicates of the lock of %s (lines=%q, stderr=%s)", len(dups), home, in.child.lines, in.child.stderr.String()), runErr)
	}
}

// join joins the child once, if there is one, and returns its runner's result.
func (in *contractInherit) join() error {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.child == nil {
		return nil
	}
	in.joined = true
	return in.child.join()
}

func contractInheritOf(ts *testscript.TestScript) *contractInherit {
	in, _ := ts.Value(contractInheritKey{}).(*contractInherit)
	if in == nil {
		ts.Fatalf("missing publication-lock gate")
	}
	return in
}

func cmdPublicationInherit(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 0 {
		ts.Fatalf("usage: publication-inherit")
	}
	in := contractInheritOf(ts)
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.armed || in.fired {
		ts.Fatalf("publication-inherit: the script's gate is already used")
	}
	in.armed = true
}

func cmdPublicationInherited(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 0 {
		ts.Fatalf("usage: publication-inherited")
	}
	in := contractInheritOf(ts)
	in.mu.Lock()
	defer in.mu.Unlock()
	switch {
	case in.err != nil:
		ts.Fatalf("publication-inherited: %v", in.err)
	case !in.fired || in.child == nil:
		ts.Fatalf("publication-inherited: the armed command never looked up its environment while the home's publication lock was held; nothing was inherited")
	}
	ts.Logf("child %d holds %d duplicates of the descriptors that held the home's publication lock", in.child.cmd.Process.Pid, in.count)
}

func cmdPublicationInheritRelease(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 0 {
		ts.Fatalf("usage: publication-inherit-release")
	}
	in := contractInheritOf(ts)
	in.mu.Lock()
	child, count, joined := in.child, in.count, in.joined
	in.mu.Unlock()
	if child == nil || joined {
		ts.Fatalf("publication-inherit-release: no child holds the publication lock's duplicates")
	}
	pid := child.cmd.Process.Pid
	runErr := in.join()
	got := cliPLReports(child.lines)
	ts.Logf("publication-inherit-release: child %d reported %q; run %v", pid, got, runErr)
	want := []string{fmt.Sprintf("holding %d %d", pid, count), fmt.Sprintf("kept %d", count)}
	if diff := gocmp.Diff(want, got); diff != "" || runErr != nil {
		ts.Fatalf("publication-inherit-release: the child did not keep its duplicates until its input ended (-want +got reports):\n%s\nall lines: %q\nrun: %v\nstderr: %s", diff, child.lines, runErr, child.stderr.String())
	}
}

// cliPLReports keeps the lines the inheriting child reports, dropping what the test binary itself prints after the
// helper returns, such as its PASS line.
func cliPLReports(lines []string) []string {
	var reports []string
	for _, line := range lines {
		for _, prefix := range []string{"holding ", "kept ", "inherited "} {
			if strings.HasPrefix(line, prefix) {
				reports = append(reports, line)
				break
			}
		}
	}
	return reports
}

// cliPLProbe tries a nonblocking exclusive flock of dir on a fresh descriptor, as the next command would. A flock it is
// granted is unlocked before the descriptor is closed, so that a child a sibling script forks meanwhile cannot keep it.
func cliPLProbe(dir string) error {
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	if err := cliPLFlock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return err
	}
	return cliPLFlock(fd, unix.LOCK_UN)
}

// cliPLFlock calls flock, repeating the call only while it is interrupted.
func cliPLFlock(fd, how int) error {
	for {
		if err := unix.Flock(fd, how); !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

// cliPLDescriptorsOf returns the numbers of this process's descriptors that refer to the directory dir.
func cliPLDescriptorsOf(dir string) ([]int, error) {
	var want unix.Stat_t
	if err := unix.Stat(dir, &want); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir("/dev/fd")
	if err != nil {
		return nil, err
	}
	var numbers []int
	for _, entry := range entries {
		fd, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		// The listing's own descriptor is closed by now and fails here, as does any other number closed meanwhile.
		var st unix.Stat_t
		if unix.Fstat(fd, &st) == nil && st.Dev == want.Dev && st.Ino == want.Ino {
			numbers = append(numbers, fd)
		}
	}
	return numbers, nil
}

// cliPLLockDuplicates returns a duplicate of every descriptor of this process that refers to dir and holds its flock:
// what a child forked at this moment inherits of the lock. It is called only while a fresh flock of dir is refused: a
// duplicate of the holder's open file description is then granted the flock that description already holds, without
// waiting and without any change, and a duplicate of any other description of dir is refused.
func cliPLLockDuplicates(dir string) ([]*os.File, error) {
	numbers, err := cliPLDescriptorsOf(dir)
	if err != nil {
		return nil, err
	}
	var dups []*os.File
	for _, fd := range numbers {
		dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			continue
		}
		if cliPLFlock(dup, unix.LOCK_EX|unix.LOCK_NB) != nil {
			// Another descriptor of the same description remains, so closing this one releases nothing.
			_ = unix.Close(dup)
			continue
		}
		dups = append(dups, os.NewFile(uintptr(dup), fmt.Sprintf("duplicate of descriptor %d", fd)))
	}
	return dups, nil
}

// cliPLStart starts the inheriting child with the duplicates after the fixture's working directory. The script's end
// joins it.
func cliPLStart(tb testing.TB, dups []*os.File, args ...string) (*cliPLChild, error) {
	sandbox, err := filepath.EvalSymlinks(tb.TempDir())
	if err != nil {
		return nil, err
	}
	env := gatewaytest.NewEnv(sandbox, nil, nil, nil)
	cmd, err := env.HelperCommand(tb, cliPLInheritorHelper, args...)
	if err != nil {
		return nil, err
	}
	input, feed, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	recv, out := io.Pipe()
	c := &cliPLChild{cmd: cmd, input: input, feed: feed, recv: recv, scanner: bufio.NewScanner(recv), done: make(chan error, 1)}
	cmd.Stdin, cmd.Stdout, cmd.Stderr, cmd.ExtraFiles = input, out, &c.stderr, dups
	go func() {
		err := env.RunFixtureWithin(cmd, cliPLHolderLimit)
		_ = out.Close()
		c.done <- err
	}()
	return c, nil
}

// cliPLHolderLimit is the runner's limit for the inheriting child: a script that never releases it ends it then.
const cliPLHolderLimit = 28 * time.Second

// await reads output lines until "holding <pid><suffix>" arrives for the started process and reports whether it came.
func (c *cliPLChild) await(suffix string) bool {
	for c.scanner.Scan() {
		line := c.scanner.Text()
		c.lines = append(c.lines, line)
		// The output arrives only after the runner started the child, so its process is known by now.
		if c.cmd.Process != nil && line == "holding "+strconv.Itoa(c.cmd.Process.Pid)+suffix {
			return true
		}
	}
	return false
}

// join ends the child's input, reads the rest of its output and waits for its runner. The gate calls it at most once.
func (c *cliPLChild) join() error {
	if c.input == nil {
		return c.runErr
	}
	_ = c.feed.Close()
	for c.scanner.Scan() {
		c.lines = append(c.lines, c.scanner.Text())
	}
	_, _ = io.Copy(io.Discard, c.recv)
	c.runErr = <-c.done
	_ = c.recv.Close()
	_ = c.input.Close()
	c.input = nil
	return c.runErr
}

// cliPLInheritorChild is the inheriting child. Its arguments are a directory and a count. It finds the descriptors it
// was started with that refer to the directory and, only if there are count of them, reports "holding <pid> <count>"
// and reads its input until it ends. It then reports "kept <count>" if the same descriptors still refer to the
// directory, and closes them. It takes no lock and starts no process.
func cliPLInheritorChild(t testing.TB, args []string) {
	if len(args) != 2 {
		t.Fatalf("%s arguments = %q", cliPLInheritorHelper, args)
	}
	count, err := strconv.Atoi(args[1])
	if err != nil {
		t.Fatal(err)
	}
	held, err := cliPLDescriptorsOf(args[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(held) != count {
		if _, err := fmt.Fprintf(os.Stdout, "inherited %d descriptors of %s; want %d\n", len(held), args[0], count); err != nil {
			t.Fatal(err)
		}
		return
	}
	if _, err := fmt.Fprintf(os.Stdout, "holding %d %d\n", os.Getpid(), count); err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
		t.Fatal(err)
	}
	still, err := cliPLDescriptorsOf(args[0])
	if err != nil {
		t.Fatal(err)
	}
	if slices.Equal(still, held) {
		if _, err := fmt.Fprintf(os.Stdout, "kept %d\n", count); err != nil {
			t.Fatal(err)
		}
	}
	for _, fd := range held {
		_ = unix.Close(fd)
	}
}

// cliPLCommandHelper names the child that runs one model-gateway command for model-gateway-in-child.
const cliPLCommandHelper = "contract-command"

// cliPLCommandLimit is the runner's limit for that child: the runner kills and reaps the child's process group then.
const cliPLCommandLimit = 10 * time.Second

// The command child writes the command's output to these files in its own directory.
const (
	cliPLStdoutName = "model-gateway.stdout"
	cliPLStderrName = "model-gateway.stderr"
)

// cliPLSandboxKey names the variable that gatewaytest sets to a helper child's sandbox.
const cliPLSandboxKey = "MODEL_GATEWAY_TEST_SANDBOX"

// cmdModelGatewayInChild runs model-gateway with args in a child of its own whose sandbox is the script's work
// directory, which holds the script's home. The child's lookup answers what the in-process command's environment list
// holds: the script's base variables and the registered variables as the script has set, unset or emptied them. The
// script keeps the inheriting child meanwhile. A child that finishes has its exit status recorded for want-exit and its
// output made the script's stdout and stderr, whatever the status; one that reaches cliPLCommandLimit or fails to report
// its status ends the script after the inheriting child has been released and joined, with "TIMEOUT:" for the limit.
func cmdModelGatewayInChild(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) == 0 {
		ts.Fatalf("usage: model-gateway-in-child <args...>")
	}
	st := getState(ts)
	in := contractInheritOf(ts)
	st.mu.Lock()
	hasStdin, failHome, failCwd, exeMode := st.hasStdin, st.failHome, st.failCwd, st.exeMode
	unset, empty, base, workDir := maps.Clone(st.unsetVars), maps.Clone(st.emptyVars), slices.Clone(st.baseVars), st.workDir
	st.mu.Unlock()
	if hasStdin || failHome || failCwd || exeMode != "" {
		ts.Fatalf("model-gateway-in-child: only the default input, home, working directory and executable are supported")
	}
	if in.tb == nil {
		ts.Fatalf("model-gateway-in-child: the script's test is not a testing.TB; no child can be started")
	}

	// The same rules as the in-process command's lookup, over the names its environment list holds.
	lookup := func(key string) (string, bool) {
		if unset[key] {
			return "", false
		}
		if empty[key] {
			return "", true
		}
		value := ts.Getenv(key)
		return value, value != ""
	}
	seen := map[string]bool{}
	var entries []string
	add := func(name string) {
		if seen[name] {
			return
		}
		seen[name] = true
		if value, ok := lookup(name); ok {
			entries = append(entries, name+"="+value)
		}
	}
	for _, entry := range base {
		name, _, _ := strings.Cut(entry, "=")
		add(name)
	}
	for _, v := range config.Variables() {
		add(v.Name)
	}
	for _, name := range slices.Sorted(maps.Keys(empty)) {
		add(name)
	}
	cwd := ts.MkAbs(".")
	if resolved, err := filepath.EvalSymlinks(cwd); err == nil {
		cwd = resolved
	} else {
		cwd = filepath.Clean(cwd)
	}

	env := gatewaytest.NewEnv(workDir, nil, nil, nil)
	cmd, err := env.HelperCommand(in.tb, cliPLCommandHelper, slices.Concat([]string{cwd}, entries, []string{"--"}, args)...)
	if err != nil {
		ts.Fatalf("model-gateway-in-child: %v", err)
	}
	// The runner moves the command to the sandbox root while it runs; the child's own directory is kept here.
	childDir := cmd.Dir
	var reports, childErr bytes.Buffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = strings.NewReader(""), &reports, &childErr
	runErr := env.RunFixtureWithin(cmd, cliPLCommandLimit)
	pid := cliPLPid(cmd)
	if errors.Is(runErr, context.DeadlineExceeded) {
		account := in.release(ts)
		ts.Fatalf("TIMEOUT: the child %d running model-gateway %q did not finish within %v; its runner killed and reaped its process group (run: %v). The inheriting child was released first: %s", pid, args, cliPLCommandLimit, runErr, account)
	}
	var codes []string
	for line := range strings.Lines(reports.String()) {
		if code, ok := strings.CutPrefix(strings.TrimSuffix(line, "\n"), "exit "); ok {
			codes = append(codes, code)
		}
	}
	code, convErr := 0, errors.New("no exit status reported")
	if len(codes) == 1 {
		code, convErr = strconv.Atoi(codes[0])
	}
	if runErr != nil || convErr != nil {
		account := in.release(ts)
		ts.Fatalf("model-gateway-in-child: the child %d running model-gateway %q ended without one exit status (run: %v, status: %v)\nreports: %q\nstderr: %s\nThe inheriting child was released first: %s", pid, args, runErr, convErr, reports.String(), childErr.String(), account)
	}
	stdout, err := os.ReadFile(filepath.Join(childDir, cliPLStdoutName))
	ts.Check(err)
	stderr, err := os.ReadFile(filepath.Join(childDir, cliPLStderrName))
	ts.Check(err)
	_, err = ts.Stdout().Write(stdout)
	ts.Check(err)
	_, err = ts.Stderr().Write(stderr)
	ts.Check(err)
	st.mu.Lock()
	st.lastExit = code
	st.mu.Unlock()
	ts.Logf("model-gateway-in-child: the child %d ran model-gateway %q and recorded exit status %d", pid, args, code)
}

// cliPLCommandChild runs one model-gateway command for model-gateway-in-child. Its arguments are the working directory,
// the environment entries as NAME=value, "--" and the command's arguments. Before it runs anything it requires the home
// and the working directory to lie inside its sandbox. It writes the command's output to cliPLStdoutName and
// cliPLStderrName in its own directory, which gatewaytest created inside the sandbox, and reports "exit <status>".
func cliPLCommandChild(t testing.TB, args []string) {
	sep := slices.Index(args, "--")
	if sep < 1 {
		t.Fatalf("%s arguments = %q", cliPLCommandHelper, args)
	}
	cwd, entries, command := args[0], args[1:sep], args[sep+1:]
	env := map[string]string{}
	for _, entry := range entries {
		name, value, ok := strings.Cut(entry, "=")
		if !ok {
			t.Fatalf("%s environment entry %q", cliPLCommandHelper, entry)
		}
		env[name] = value
	}
	sandbox := os.Getenv(cliPLSandboxKey)
	for _, path := range []string{env["HOME"], cwd} {
		if err := cliPLInside(sandbox, path); err != nil {
			t.Fatalf("%s: %v", cliPLCommandHelper, err)
		}
	}
	stdout, err := os.Create(cliPLStdoutName)
	if err != nil {
		t.Fatal(err)
	}
	stderr, err := os.Create(cliPLStderrName)
	if err != nil {
		t.Fatal(errors.Join(err, stdout.Close()))
	}
	code := cli.RunProcess(slices.Concat([]string{"model-gateway"}, command), strings.NewReader(""), stdout, stderr, cli.Process{
		Lookup:  func(key string) (string, bool) { value, ok := env[key]; return value, ok },
		Environ: func() []string { return slices.Clone(entries) },
		Home: func() (string, error) {
			if home := env["HOME"]; home != "" {
				return home, nil
			}
			return "", errors.New("HOME is unset")
		},
		Cwd:        func() (string, error) { return cwd, nil },
		Executable: os.Executable,
	})
	if err := errors.Join(stdout.Close(), stderr.Close()); err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintf(os.Stdout, "exit %d\n", code); err != nil {
		t.Fatal(err)
	}
}

// cliPLInside returns an error unless path is a clean absolute path strictly below the clean absolute directory sandbox.
// The comparison is lexical: the script resolves its work directory before it derives the home and the working
// directory from it.
func cliPLInside(sandbox, path string) error {
	if !filepath.IsAbs(sandbox) || filepath.Clean(sandbox) != sandbox || !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return fmt.Errorf("sandbox %q or path %q is not a clean absolute path", sandbox, path)
	}
	if rel, err := filepath.Rel(sandbox, path); err != nil || rel == "." || !filepath.IsLocal(rel) {
		return fmt.Errorf("path %s lies outside the sandbox %s", path, sandbox)
	}
	return nil
}
