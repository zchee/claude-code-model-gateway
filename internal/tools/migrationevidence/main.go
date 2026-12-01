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

// Command migrationevidence writes the runner metadata of a migration rehearsal and checks the evidence files the
// rehearsal leaves behind. It never marks evidence as verified: the independent checks that would allow that do not
// exist yet, so its verify operation always refuses.
package main

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"
)

// measurements contains primitive observations collected for one runner invocation.
type measurements struct {
	GitHubSHA, ApprovedSHA, CheckoutSHA               string
	SourceCommit, SourceTree, PluginTree              string
	RunnerOS, RunnerImage, RunID, Attempt             string
	MeasuredAtUTC, GoVersion, NodeVersion, AjvVersion string
}

// run dispatches the positional invocation and returns its process exit status.
// It calls measure only when the runner operation needs metadata.
func run(args []string, stderr io.Writer, measure func() (measurements, error)) int {
	inv, ok := parseInvocation(args)
	if !ok {
		_, _ = io.WriteString(stderr, usage)
		return statusSyntax
	}
	if inv.operation == operationRunner {
		return runRunner(inv, stderr, measure)
	}
	return runVerify(inv, stderr)
}

// checkPublic reads closed candidates from the real directory and returns zero
// only for a consistent public projection. It never publishes or creates status.
func checkPublic(evidenceDir, revision string) int {
	if !cleanAbsolute(evidenceDir) || !isGitID(revision) {
		return statusRefused
	}
	ev := &evidence{}
	if err := readCandidates(evidenceDir, ev.add); err != nil {
		return statusRefused
	}
	if err := ev.check(revision); err != nil {
		return statusRefused
	}
	return 0
}

func main() {
	args := os.Args[1:]
	os.Exit(run(args, os.Stderr, func() (measurements, error) {
		// run calls this only for a valid runner invocation, so the evidence directory is its first operand.
		inv, _ := parseInvocation(args)
		return collect(inv.evidence)
	}))
}

// collectTimeout bounds each program the collector runs. Each answers from local state at once; the bound only stops a
// hung program from holding the workflow.
const collectTimeout = 30 * time.Second

// collectOutputLimit bounds what the collector keeps from a program's output or reads from a named file. Every value it
// needs is one short line or a small JSON document; a longer answer is refused, not cut.
const collectOutputLimit = 64 << 10

// collect gathers the measurements of one runner invocation on the hosted runner. It reads only the named variables of
// the workflow, the checked-out revision through git, the pin named by the checked-out hack/pinned-source, the Go and
// Node versions through their own commands, the version of the Ajv package installed in the stage the workflow
// allocated (REHEARSAL_STAGE), the operating system release file and the clock. It reads no other environment and
// keeps none of the output beyond the parsed values.
//
// It runs only on Linux, the hosted runner's system, and refuses on any other system before it reads a variable or
// starts a program. Each program it starts is resolved once, through resolveTool, to a canonical path outside the stage
// and the evidence directory, and exactly that path is started.
func collect(evidence string) (measurements, error) {
	if runtime.GOOS != "linux" {
		return measurements{}, errors.New("runner metadata is collected only on Linux")
	}
	env := func(name string) (string, error) {
		value := os.Getenv(name)
		if value == "" {
			return "", errors.New("a named workflow variable is not set")
		}
		return value, nil
	}
	var m measurements
	var err error
	if m.GitHubSHA, err = env("GITHUB_SHA"); err != nil {
		return measurements{}, err
	}
	if m.ApprovedSHA, err = env("APPROVED_SHA"); err != nil {
		return measurements{}, err
	}
	if m.RunID, err = env("GITHUB_RUN_ID"); err != nil {
		return measurements{}, err
	}
	if m.Attempt, err = env("GITHUB_RUN_ATTEMPT"); err != nil {
		return measurements{}, err
	}
	if m.RunnerOS, err = env("RUNNER_OS"); err != nil {
		return measurements{}, err
	}
	workspace, err := env("GITHUB_WORKSPACE")
	if err != nil {
		return measurements{}, err
	}
	stage, err := env("REHEARSAL_STAGE")
	if err != nil {
		return measurements{}, err
	}
	searchPath, err := env("PATH")
	if err != nil {
		return measurements{}, err
	}
	if !cleanAbsolute(workspace) || !cleanAbsolute(stage) || !cleanAbsolute(evidence) {
		return measurements{}, errors.New("a workflow directory is not a clean absolute path")
	}
	if !absoluteSearchPath(searchPath) {
		return measurements{}, errors.New("the search path holds a relative or unclean directory")
	}
	// The stage and the evidence directory in canonical form, so that a tool reached through a link into either is
	// still recognised.
	var excluded []string
	for _, dir := range []string{stage, evidence} {
		canonical, err := filepath.EvalSymlinks(dir)
		if err != nil {
			return measurements{}, errors.New("a workflow directory cannot be resolved")
		}
		excluded = append(excluded, canonical)
	}
	tools := map[string]string{}
	for _, name := range []string{"git", "bash", "go", "node"} {
		if tools[name], err = resolveTool(name, searchPath, excluded); err != nil {
			return measurements{}, err
		}
	}
	// Children get the search path, the C locale and nothing else. None of them searches the path: git rev-parse, go
	// env, node --version and the pin script's print branch, which uses only shell builtins, start no program. Without
	// a home or configuration directory no child finds a user configuration to read or a place to write one.
	childEnv := []string{"PATH=" + searchPath, "LC_ALL=C"}

	if m.CheckoutSHA, err = collectLine(workspace, childEnv, tools["git"], "rev-parse", "--verify", "HEAD^{commit}"); err != nil {
		return measurements{}, err
	}
	// The pin script is run by the resolved shell named explicitly, not through its own interpreter line.
	pin, err := collectLine(workspace, childEnv, tools["bash"], filepath.Join(workspace, "hack", "pinned-source"), "--print-pin")
	if err != nil {
		return measurements{}, err
	}
	ids := strings.Split(pin, "\t")
	if len(ids) != 3 {
		return measurements{}, errors.New("the pin of the checked-out source has an unexpected form")
	}
	m.SourceCommit, m.SourceTree, m.PluginTree = ids[0], ids[1], ids[2]
	// The Go command reads no environment file and runs the toolchain it is. With neither HOME nor XDG_CONFIG_HOME
	// its telemetry has no directory and stays off, so it opens no counter file and writes nothing.
	goEnv := append(slices.Clip(childEnv), "GOENV=off", "GOTOOLCHAIN=local")
	if m.GoVersion, err = collectLine(workspace, goEnv, tools["go"], "env", "GOVERSION"); err != nil {
		return measurements{}, err
	}
	if m.NodeVersion, err = collectLine(workspace, childEnv, tools["node"], "--version"); err != nil {
		return measurements{}, err
	}

	pkg, err := evidenceMoreTReadStaged(filepath.Join(stage, "legacy", "node_modules", "ajv", "package.json"))
	if err != nil {
		return measurements{}, err
	}
	var manifest struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(pkg, &manifest); err != nil {
		return measurements{}, errors.New("the installed Ajv package manifest is not valid JSON")
	}
	m.AjvVersion = manifest.Version

	release, err := readRelease(collectOutputLimit)
	if err != nil {
		return measurements{}, err
	}
	if m.RunnerImage, err = imageName(release); err != nil {
		return measurements{}, err
	}

	// The time is read from this process's clock, in UTC and truncated to the second. That is the measurement a date
	// -u command in this invocation would print, taken without starting one more program.
	m.MeasuredAtUTC = time.Now().UTC().Format(utcSecondsLayout)
	return m, nil
}

// absoluteSearchPath reports whether every directory of the search path is a clean absolute path, so no tool is found
// relative to the collector's working directory. It is a check of form only and establishes no trust in any directory:
// which tool roots may be on the path is the workflow's attested allowlist.
func absoluteSearchPath(searchPath string) bool {
	for dir := range strings.SplitSeq(searchPath, string(os.PathListSeparator)) {
		if !cleanAbsolute(dir) {
			return false
		}
	}
	return true
}

// resolveTool finds name in the directories of searchPath in order, as a shell would, and returns the canonical path of
// the first executable regular file: absolute, with every symbolic link resolved. It refuses a tool whose canonical path
// lies in one of the excluded directories, which are given in canonical form. The collector starts exactly the path it
// returns and no child searches the path again, so what is executed is what was resolved and checked here. Resolution
// does not make a tool trustworthy: the trust in the tool roots is the workflow's attested allowlist, and a file
// replaced inside an allowed root between this check and the start is outside what the collector can see.
func resolveTool(name, searchPath string, excluded []string) (string, error) {
	for dir := range strings.SplitSeq(searchPath, string(os.PathListSeparator)) {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
			continue
		}
		canonical, err := filepath.EvalSymlinks(filepath.Join(dir, name))
		if err != nil || !filepath.IsAbs(canonical) {
			return "", errors.New("a measurement program's path cannot be resolved")
		}
		for _, tree := range excluded {
			if canonical == tree || strings.HasPrefix(canonical, tree+"/") {
				return "", errors.New("a measurement program lies in the stage or the evidence directory")
			}
		}
		return canonical, nil
	}
	return "", errors.New("a measurement program is not on the search path")
}

// collectLine runs the program at the absolute path name in dir with env and returns its standard output, which must be
// one line. An absolute name is started as it is, without a search. The program's
// standard error is discarded; its output is kept only up to the collector's limit, and a longer answer is refused.
func collectLine(dir string, env []string, name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), collectTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	cmd.Env = env
	out := &cappedBuffer{limit: collectOutputLimit}
	cmd.Stdout = out
	// A descendant that keeps the output open cannot hold the collector after the program exits.
	cmd.WaitDelay = time.Second
	if err := cmd.Run(); err != nil {
		return "", errors.New("a measurement program failed")
	}
	if out.over {
		return "", errors.New("a measurement program wrote more than expected")
	}
	line, ok := strings.CutSuffix(out.buf.String(), "\n")
	if !ok || line == "" || strings.ContainsAny(line, "\r\n") {
		return "", errors.New("a measurement program did not answer with one line")
	}
	return line, nil
}

// cappedBuffer keeps at most limit bytes and records that more arrived. It accepts and drops the excess so the
// program never blocks on a full pipe.
type cappedBuffer struct {
	buf   bytes.Buffer
	limit int
	over  bool
}

func (c *cappedBuffer) Write(p []byte) (int, error) {
	room := c.limit - c.buf.Len()
	if len(p) > room {
		c.over = true
		c.buf.Write(p[:max(room, 0)])
		return len(p), nil
	}
	c.buf.Write(p)
	return len(p), nil
}

// imageName derives the runner image name, for example ubuntu-26.04, from the ID and VERSION_ID lines of an
// os-release file.
func imageName(release []byte) (string, error) {
	var id, versionID string
	for line := range strings.SplitSeq(string(release), "\n") {
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		value = strings.Trim(value, `"`)
		switch key {
		case "ID":
			id = value
		case "VERSION_ID":
			versionID = value
		}
	}
	if id == "" || versionID == "" {
		return "", errors.New("the operating system release file names no image")
	}
	return id + "-" + versionID, nil
}

// evidenceMoreTReadStaged reads one staged measurement input, the installed Ajv package file below the rehearsal
// stage, and returns its bytes. path is absolute and clean. Every component from the file system root to the file is
// opened relative to its parent's descriptor without following a symbolic link, and the file is read only through a
// descriptor that is a regular file. A link in any component, a final entry that is not a regular file (a FIFO
// without a writer is refused promptly, not waited on), and a file longer than the reader's bound are refused with
// an error. It writes nothing. The operating system's release file follows its own policy and is not read here.
func evidenceMoreTReadStaged(path string) ([]byte, error) {
	return readStaged(path, collectOutputLimit)
}
