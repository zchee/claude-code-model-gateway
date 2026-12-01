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

package status

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
)

// statusCliTVersion is the installed version every fixture call reports.
const statusCliTVersion = "1.2.3"

// statusCliTPrefix is the one prefix of every diagnostic the command writes.
const statusCliTPrefix = "model-gateway: "

// statusCliTBuffer is an output stream that the unit may write from more than one goroutine.
type statusCliTBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *statusCliTBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *statusCliTBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// statusCliTFixture is one row's own home, project directory, state root, environment and three streams. Nothing is
// read from the test process's environment. Every file the row writes below the state root goes through state, a
// handle on the state root opened before the command runs.
type statusCliTFixture struct {
	root, home, project, stateDir string
	state                         *os.Root
	env                           map[string]string
	log, output, errs             statusCliTBuffer
}

func statusCliTNewFixture(t *testing.T) *statusCliTFixture {
	t.Helper()
	root := t.TempDir()
	f := &statusCliTFixture{root: root, home: filepath.Join(root, "home"), project: filepath.Join(root, "project")}
	f.stateDir = filepath.Join(f.home, ".claude", "model-gateway")
	for _, dir := range []string{f.project, f.stateDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("create the fixture directory %s: %v", dir, err)
		}
	}
	state, err := os.OpenRoot(f.stateDir)
	if err != nil {
		t.Fatalf("open the fixture's state root: %v", err)
	}
	f.state = state
	t.Cleanup(func() {
		if err := state.Close(); err != nil {
			t.Errorf("close the fixture's state root: %v", err)
		}
	})
	f.env = map[string]string{"HOME": f.home, "USERPROFILE": f.home}
	return f
}

// call returns the invocation the command receives. The environment must not change while the command runs.
func (f *statusCliTFixture) call() cmdctx.Call {
	lookup := func(name string) (string, bool) {
		value, ok := f.env[name]
		return value, ok
	}
	cwd := func() (string, error) { return f.project, nil }
	noHome := func() (string, error) { return "", errors.New("the fixture's home comes only from its environment") }
	return cmdctx.Call{
		Paths:  paths.New(lookup, noHome, cwd),
		Lookup: lookup,
		Environ: func() []string {
			environ := make([]string, 0, len(f.env))
			for _, name := range slices.Sorted(maps.Keys(f.env)) {
				environ = append(environ, name+"="+f.env[name])
			}
			return environ
		},
		Executable: func() (string, error) { return filepath.Join(f.root, "bin", "model-gateway"), nil },
		Version:    func() string { return statusCliTVersion },
		Cwd:        cwd,
		Stdin:      strings.NewReader(""),
		ReadInput:  func(context.Context) ([]byte, error) { return nil, errors.New("status reads no input") },
		Streams:    argscan.Streams{Log: &f.log, Output: &f.output, Error: &f.errs},
	}
}

// writeState creates one new file below the state root through the handle opened before the command runs. The file
// is created exclusively, so the row never writes through an entry it did not create.
func (f *statusCliTFixture) writeState(t *testing.T, name, body string) {
	t.Helper()
	name = filepath.FromSlash(name)
	if dir := filepath.Dir(name); dir != "." {
		if err := f.state.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("create the directory of %s below the state root: %v", name, err)
		}
	}
	file, err := f.state.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("create %s below the state root: %v", name, err)
	}
	_, err = file.WriteString(body)
	if err = errors.Join(err, file.Close()); err != nil {
		t.Fatalf("write %s below the state root: %v", name, err)
	}
}

// statusCliTRun runs the command under ctx and fails the row, not the package, when it panics.
func statusCliTRun(t *testing.T, ctx context.Context, call cmdctx.Call) (code int, ok bool) {
	t.Helper()
	defer func() {
		if p := recover(); p != nil {
			t.Errorf("Run panicked: %v", p)
			ok = false
		}
	}()
	return Run(ctx, call), true
}

// statusCliTCheckDiagnostic requires exactly one diagnostic line on the error stream, with one "model-gateway: "
// prefix and a cause after it. The cause's text is not fixed.
func statusCliTCheckDiagnostic(t *testing.T, errs string) {
	t.Helper()
	line, ended := strings.CutSuffix(errs, "\n")
	cause, prefixed := strings.CutPrefix(line, statusCliTPrefix)
	switch {
	case !ended || strings.Contains(line, "\n"):
		t.Errorf("Run() diagnostics %q, want exactly one line ending in a line feed", errs)
	case !prefixed || cause == "":
		t.Errorf("Run() diagnostic %q, want %q followed by a cause", line, statusCliTPrefix)
	case strings.HasPrefix(cause, statusCliTPrefix):
		t.Errorf("Run() diagnostic %q carries the prefix %q twice", line, statusCliTPrefix)
	}
}

// statusCliTTail is everything a report prints after the readiness lines for an empty state root, an environment
// without window settings and no Claude settings files: the three context-window lines, the catalog sentence and the
// three pin lines, in that order.
func statusCliTTail() []string {
	return []string{
		"context window claude: full (1M through the [1m] alias pins) [default]; native window 1000000; exact compaction trigger unverified (native engine headroom applies)",
		"context window codex: 272000 cap [default]; compacts past 187000; OpenAI bills input above 272k tokens at 2x; the crossing turn and compaction request can still exceed 272k and pay double",
		"context window grok: full (each model's backend window, compacting 40000 below it) [default]",
		"Anthropic catalog: not cached; 0 models; populates on the next Anthropic request through the gateway; serving Codex/Grok only",
		"opus: claude-opus-5-5[1m] (shipped fallback, not detected for this CLI); newest catalog: unavailable",
		"sonnet: claude-sonnet-5-5[1m] (shipped fallback, not detected for this CLI); newest catalog: unavailable",
		"fable: claude-fable-5-1[1m] (shipped fallback, not detected for this CLI); newest catalog: unavailable",
	}
}

// TestStatusReadinessAndOrder decides the status command at its boundary: the exit status follows the readiness of
// the one sample and nothing else, the report's conditional lines appear in the source's order, the sample is taken
// once, the retired remote-control section is never printed, and the report goes to the log stream with diagnostics on
// the error stream. The injected rows supply a sample the test fixtures cannot produce; the sampled rows run the
// command's own sample against listeners of the shared fixture, in the process tier only.
func TestStatusReadinessAndOrder(t *testing.T) {
	t.Run("injected sample", statusCliTTestInjected)
	t.Run("sampled", statusCliTTestSampled)
}
