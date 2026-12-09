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

package cli

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"

	_ "embed"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/doctor"
	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/cli/version"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
)

const (
	shadowTestModeKey        = "MODEL_GATEWAY_SHADOW"
	shadowTestServingRefusal = "model-gateway: shadow serving is not available in this version.\n"
)

type shadowTestGeometry uint8

const (
	shadowTestDisjoint shadowTestGeometry = iota
	shadowTestOverlap
	shadowTestDuplicateBind
)

type shadowTestFixture struct {
	home, project, normal, state    string
	public, worker, proxy, upstream int
	env                             gatewaytest.Environment
	stateAbsent                     bool
}

// newShadowTestFixture must run only in a disposable, selected isolated row. Leases outlive the
// fixture and its observations. Reserving a port alone does not prove there is no live socket.
func newShadowTestFixture(t *testing.T, geometry shadowTestGeometry, stateAbsent bool) shadowTestFixture {
	t.Helper()
	temp := os.TempDir()
	fx := shadowTestFixture{
		public:      gatewaytest.ReservePort(t, temp),
		worker:      gatewaytest.ReservePort(t, temp),
		proxy:       gatewaytest.ReservePort(t, temp),
		upstream:    gatewaytest.ReservePort(t, temp),
		stateAbsent: stateAbsent,
	}
	seen := make(map[int]bool)
	for _, port := range fx.ports() {
		if port <= 0 || port > 65535 || slices.Contains([]int{80, 18764, 18765}, port) || seen[port] {
			t.Fatalf("not four distinct fixture ports: %v", fx.ports())
		}
		seen[port] = true
	}
	base, err := os.MkdirTemp(temp, "sr-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(base); err != nil {
			t.Errorf("remove fixture %s: %v", base, err)
		}
	})
	fx.home, err = filepath.EvalSymlinks(base)
	if err != nil {
		t.Fatal(err)
	}
	fx.project = filepath.Join(fx.home, "project")
	configDir := filepath.Join(fx.home, "conf")
	fx.normal = filepath.Join(fx.home, ".claude", "model-gateway")
	stateParent := filepath.Join(fx.home, "p")
	fx.state = filepath.Join(stateParent, "s")
	worker := fx.worker
	switch geometry {
	case shadowTestOverlap:
		fx.state = fx.normal
	case shadowTestDuplicateBind:
		worker = fx.public
	}
	pathDir, tmpDir := filepath.Join(fx.home, "path"), filepath.Join(fx.home, "tmp")
	for _, dir := range []string{filepath.Join(fx.project, ".claude"), filepath.Join(configDir, "cache"), fx.normal, stateParent, pathDir, tmpDir} {
		shadowTestPrivateDir(t, dir)
	}
	shadowTestWrite(t, filepath.Join(fx.project, ".claude", "settings.local.json"), "{\"env\":{}}\n")
	shadowTestWrite(t, filepath.Join(fx.home, ".claude", "settings.json"), "{\"env\":{}}\n")
	// No numeric fetchedAt: doctor must not print a cache age that can change between calls.
	shadowTestWrite(t, filepath.Join(configDir, "cache", "gateway-models.json"), "{}\n")
	shadowTestWrite(t, filepath.Join(fx.normal, "sentinel"), "normal state\n")
	shadowTestWrite(t, filepath.Join(stateParent, "sentinel"), "state parent\n")
	if !stateAbsent && fx.state != fx.normal {
		shadowTestPrivateDir(t, fx.state)
		shadowTestWrite(t, filepath.Join(fx.state, "sentinel"), "isolated state\n")
	}
	hosts := filepath.Join(fx.home, "hosts")
	shadowTestWrite(t, hosts, "127.0.0.1 localhost\n")
	upstream := "http://" + shadowTestAddress(fx.upstream)
	fx.env = gatewaytest.NewEnv(fx.home, nil, nil, map[string]string{
		shadowTestModeKey:                   "1",
		"PWD":                               fx.project,
		"PATH":                              pathDir,
		"TMPDIR":                            tmpDir,
		"CLAUDE_CONFIG_DIR":                 configDir,
		"CODEX_GATEWAY_HOSTS_FILE":          hosts,
		"MODEL_GATEWAY_STATE_DIR":           fx.state,
		"CODEX_GATEWAY_PORT":                strconv.Itoa(fx.public),
		"CODEX_GATEWAY_WORKER_PORT":         strconv.Itoa(worker),
		"CODEX_GATEWAY_PROXY_PORT":          strconv.Itoa(fx.proxy),
		"CODEX_GATEWAY_ANTHROPIC_UPSTREAM":  upstream,
		"CODEX_GATEWAY_GROK_ENDPOINT":       upstream + "/v1/responses",
		"CODEX_GATEWAY_SOCKET_PATH":         filepath.Join(fx.state, "gateway.sock"),
		"CODEX_GATEWAY_DISPATCH_CACHE_PATH": filepath.Join(fx.state, "dispatch-routes.json"),
		"MODEL_GATEWAY_REQUEST_BODY_DIR":    filepath.Join(fx.state, "request-body"),
		"CODEX_GATEWAY_REQUEST_LOG_PATH":    filepath.Join(fx.state, "logs", "request-routes.jsonl"),
		"CODEX_GATEWAY_REQUEST_LOG":         "1",
		"CCP_LMSTUDIO_ENABLED":              "0",
		"CLAUDE_CODE_PROPAGATE_TRACEPARENT": "0",
		"CODEX_GATEWAY_TELEMETRY_ENDPOINT":  "0",
	})
	entry, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(fx.project); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chdir(entry); err != nil {
			t.Errorf("restore entry directory %s: %v", entry, err)
		}
	})
	os.Clearenv()
	for key, value := range fx.env {
		if err := os.Setenv(key, value); err != nil {
			t.Fatalf("install fixture environment entry %q: %v", key, err)
		}
	}
	return fx
}

func shadowTestPrivateDir(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o700); err != nil {
		t.Fatal(err)
	}
}

func shadowTestWrite(t *testing.T, path, data string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
}

func (fx shadowTestFixture) ports() [4]int {
	return [4]int{fx.public, fx.worker, fx.proxy, fx.upstream}
}

func shadowTestAddress(port int) string { return "127.0.0.1:" + strconv.Itoa(port) }

func shadowTestExclusivePort(port int) error {
	// No SO_REUSEADDR or SO_REUSEPORT: another bound socket at this address must conflict.
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		return err
	}
	bindErr := syscall.Bind(fd, &syscall.SockaddrInet4{Port: port, Addr: [4]byte{127, 0, 0, 1}})
	return errors.Join(bindErr, syscall.Close(fd))
}

func (fx shadowTestFixture) observeEndpoints() error {
	var errs []error
	for _, port := range fx.ports() {
		if err := shadowTestExclusivePort(port); err != nil {
			errs = append(errs, fmt.Errorf("fixture port %s is not exclusively bindable: %w", shadowTestAddress(port), err))
		}
	}
	children, err := gatewaytest.DirectChildPIDs()
	if err != nil {
		errs = append(errs, fmt.Errorf("observe direct children: %w", err))
	} else if len(children) != 0 {
		errs = append(errs, fmt.Errorf("unexpected direct children: %v", children))
	}
	return errors.Join(errs...)
}

type shadowTestEntry struct {
	Mode   fs.FileMode
	Size   int64
	Digest [sha256.Size]byte
	Link   string
	Absent bool
}

func (fx shadowTestFixture) snapshot() (map[string]shadowTestEntry, error) {
	tree := make(map[string]shadowTestEntry)
	err := filepath.WalkDir(fx.home, func(path string, _ fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		name, err := filepath.Rel(fx.home, path)
		if err != nil {
			return err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		entry := shadowTestEntry{Mode: info.Mode(), Size: info.Size()}
		switch {
		case info.Mode()&fs.ModeSymlink != 0:
			if entry.Link, err = os.Readlink(path); err != nil {
				return err
			}
		case info.Mode().IsRegular():
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			entry.Digest = sha256.Sum256(data)
		}
		tree[name] = entry
		return nil
	})
	if err != nil {
		return nil, err
	}

	// Besides watching the entire tree, check meaningful missing paths explicitly so an
	// incorrectly seeded fixture cannot make a no-side-effects assertion vacuous.
	absent := []string{filepath.Join(fx.env["CLAUDE_CONFIG_DIR"], "cache", ".model-gateway-staging")}
	if fx.stateAbsent {
		absent = append(absent, fx.state)
	}
	for _, dir := range []string{fx.normal, fx.state} {
		for _, name := range []string{
			"gateway.sock", "control-token", "guardian.pid", "guardian.pid.json", "shim.pid", "shim.pid.json",
			"process-records.lock", "worker-start.lock", "worker-births", "shim-supervisor-failure.txt",
			"intentionally-stopped.json", "logs/shim.log", "logs/lifecycle.jsonl", "soak.key", "soak.order",
		} {
			absent = append(absent, filepath.Join(dir, name))
		}
	}
	for _, path := range absent {
		_, err := os.Lstat(path)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			name, err := filepath.Rel(fx.home, path)
			if err != nil {
				return nil, err
			}
			tree[name] = shadowTestEntry{Absent: true}
		case err != nil:
			return nil, err
		default:
			return nil, fmt.Errorf("expected absent path exists: %s", path)
		}
	}
	return tree, nil
}

func (fx shadowTestFixture) watch(t *testing.T) {
	t.Helper()
	before, err := fx.snapshot()
	if err != nil {
		t.Fatalf("baseline fixture tree: %v", err)
	}
	if err := fx.observeEndpoints(); err != nil {
		t.Fatalf("baseline endpoints and children: %v", err)
	}
	// Register last so the evidence is inspected before any teardown, even after a forbidden fact aborts dispatch.
	t.Cleanup(func() {
		after, err := fx.snapshot()
		if err != nil {
			t.Errorf("final fixture tree: %v", err)
		} else if diff := gocmp.Diff(before, after); diff != "" {
			t.Errorf("dispatch changed the fixture tree (-before +after):\n%s", diff)
		}
		if err := fx.observeEndpoints(); err != nil {
			t.Errorf("final endpoints and children: %v", err)
		}
	})
}

func (fx shadowTestFixture) setEnv(t *testing.T, key, value string, present bool) {
	t.Helper()
	if !present {
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
		delete(fx.env, key)
		return
	}
	if err := os.Setenv(key, value); err != nil {
		t.Fatal(err)
	}
	fx.env[key] = value
}

func (fx shadowTestFixture) executable() string { return filepath.Join(fx.home, "model-gateway") }

func (fx shadowTestFixture) process(t *testing.T) Process {
	t.Helper()
	return Process{
		Lookup: func(key string) (string, bool) { v, ok := fx.env[key]; return v, ok },
		Environ: func() []string {
			entries := make([]string, 0, len(fx.env))
			for _, key := range slices.Sorted(maps.Keys(fx.env)) {
				entries = append(entries, key+"="+fx.env[key])
			}
			return entries
		},
		Home:       func() (string, error) { return fx.home, nil },
		Cwd:        func() (string, error) { return fx.project, nil },
		Executable: func() (string, error) { return fx.executable(), nil },
		Exit:       func(code int) { t.Fatalf("dispatch attempted to exit the process with code %d", code) },
		ObserveWorkerStartFence: func(phase serveshim.WorkerStartFencePhase, pid int) {
			t.Fatalf("dispatch notified worker start: %v (pid %d)", phase, pid)
		},
	}
}

func (fx shadowTestFixture) gatedProcess(t *testing.T, lookups *int) Process {
	t.Helper()
	p := fx.process(t)
	lookup := p.Lookup
	p.Lookup = func(key string) (string, bool) {
		if key != shadowTestModeKey || *lookups != 0 {
			t.Fatalf("dispatch attempted forbidden lookup %q after %d enabling lookups", key, *lookups)
		}
		*lookups++
		return lookup(key)
	}
	p.Environ = func() []string {
		t.Fatal("dispatch attempted forbidden environment enumeration")
		return nil
	}
	forbid := func(fact string) func() (string, error) {
		return func() (string, error) {
			t.Fatalf("dispatch attempted forbidden %s resolution", fact)
			return "", nil
		}
	}
	p.Home, p.Cwd, p.Executable = forbid("home"), forbid("working directory"), forbid("executable")
	return p
}

type shadowTestStdin struct{ t *testing.T }

func (r shadowTestStdin) Read([]byte) (int, error) {
	r.t.Fatal("dispatch attempted to read stdin")
	return 0, io.EOF
}

type shadowTestResult struct {
	Code           int
	Stdout, Stderr string
}

func (fx shadowTestFixture) run(t *testing.T, args []string, p Process) shadowTestResult {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := RunProcess(append([]string{fx.executable()}, args...), shadowTestStdin{t}, &stdout, &stderr, p)
	return shadowTestResult{code, stdout.String(), stderr.String()}
}

func shadowTestCheck(t *testing.T, args []string, want, got shadowTestResult) {
	t.Helper()
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("RunProcess(%q) (-want +got):\n%s", args, diff)
	}
}

func TestShadowServingRefusal(t *testing.T) {
	type refusalRow = struct {
		args        []string
		additional  [][]string
		geometry    shadowTestGeometry
		stateAbsent bool
		wantStderr  string
	}
	tests := map[string]refusalRow{
		"error: leading --json is not status": {
			args: []string{"--json", "status"}, stateAbsent: true,
			wantStderr: "model-gateway: command unavailable in shadow mode.\n",
		},
	}
	for _, verb := range []string{"serve-shim", "serve-worker", "stop", "status", "doctor"} {
		for _, profile := range []struct {
			name     string
			geometry shadowTestGeometry
		}{
			{"valid", shadowTestDisjoint},
			{"overlapping state", shadowTestOverlap},
			{"duplicate bind", shadowTestDuplicateBind},
		} {
			for _, tail := range [][]string{nil, {"--json"}} {
				args := append([]string{verb}, tail...)
				tests["error: "+strings.Join(args, " ")+" with "+profile.name] = refusalRow{args: args, geometry: profile.geometry, wantStderr: shadowTestServingRefusal}
			}
		}
		tests["error: "+verb+" with separator and absent state"] = refusalRow{
			args: []string{verb, "--", "--json", ""}, additional: [][]string{{verb}, {verb, "--json"}},
			stateAbsent: true, wantStderr: shadowTestServingRefusal,
		}
	}
	gatewaytest.RunIsolatedRows(t, slices.Sorted(maps.Keys(tests)), func(t *testing.T, row string) {
		tt := tests[row]
		fx := newShadowTestFixture(t, tt.geometry, tt.stateAbsent)
		fx.watch(t)
		// Check each extra argument form separately against the same absent state.
		for _, args := range slices.Concat([][]string{tt.args}, tt.additional) {
			var lookups int
			got := fx.run(t, args, fx.gatedProcess(t, &lookups))
			shadowTestCheck(t, args, shadowTestResult{Code: 1, Stderr: tt.wantStderr}, got)
			if diff := gocmp.Diff(1, lookups); diff != "" {
				t.Errorf("RunProcess(%q) enabling lookup count (-want +got):\n%s", args, diff)
			}
			if tt.stateAbsent {
				if _, err := os.Lstat(fx.state); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("RunProcess(%q): state %q must still be absent, lstat returned %v", args, fx.state, err)
				}
			}
		}
	})
}

func (fx shadowTestFixture) wantInventory() string {
	writes := []string{
		"control-token", "soak.key", "soak.order", "logs", "logs/shim.log", "logs/lifecycle.jsonl", "logs/soak.jsonl",
		"guardian.pid", "guardian.pid.json", "shim.pid", "shim.pid.json", "process-records.lock", "worker-start.lock",
		"shim-supervisor-failure.txt", "intentionally-stopped.json", "worker-births", "worker-births/births.lock",
		"anthropic-models.json", "gateway.sock", "dispatch-routes.json", "request-body", "logs/request-routes.jsonl",
	}
	binds := []string{shadowTestAddress(fx.public), shadowTestAddress(fx.worker)}
	dials := []string{shadowTestAddress(fx.proxy), shadowTestAddress(fx.upstream), "unix:" + filepath.Join(fx.state, "gateway.sock")}
	slices.Sort(writes)
	slices.Sort(binds)
	slices.Sort(dials)
	var out strings.Builder
	fmt.Fprintln(&out, "state", fx.state)
	for _, name := range writes {
		fmt.Fprintln(&out, "write", filepath.Join(fx.state, name))
	}
	for _, bind := range binds {
		fmt.Fprintln(&out, "bind", bind)
	}
	for _, dial := range dials {
		fmt.Fprintln(&out, "dial", dial)
	}
	return out.String()
}

func TestShadowPreflightDispatch(t *testing.T) {
	tests := map[string]struct {
		geometry    shadowTestGeometry
		stateAbsent bool
	}{
		"success: shadow preflight dispatches through cli.RunProcess without creating writes": {stateAbsent: true},
		"success: shadow preflight lists the exact sorted inventory":                          {},
		"error: shadow preflight refuses overlapping state":                                   {geometry: shadowTestOverlap},
		"error: shadow preflight refuses a duplicate bind":                                    {geometry: shadowTestDuplicateBind},
	}
	gatewaytest.RunIsolatedRows(t, slices.Sorted(maps.Keys(tests)), func(t *testing.T, row string) {
		tt := tests[row]
		fx := newShadowTestFixture(t, tt.geometry, tt.stateAbsent)
		fx.watch(t)
		var want shadowTestResult
		switch tt.geometry {
		case shadowTestOverlap:
			want = shadowTestResult{Code: 1, Stderr: "model-gateway: shadow preflight refused: state " + fx.normal + ".\n"}
		case shadowTestDuplicateBind:
			want = shadowTestResult{Code: 1, Stderr: "model-gateway: shadow preflight refused: bind " + shadowTestAddress(fx.public) + ".\n"}
		default:
			want.Stdout = fx.wantInventory()
		}
		args := []string{"shadow", "preflight"}
		shadowTestCheck(t, args, want, fx.run(t, args, fx.process(t)))
	})
}

//go:embed testdata/shadow-report-pass.jsonl
var shadowTestPassingEvidence string

func TestShadowReportDispatch(t *testing.T) {
	tests := map[string]struct {
		create bool
		data   string
		want   shadowTestResult
	}{
		"error: shadow report with missing evidence": {
			want: shadowTestResult{Code: 1, Stderr: "model-gateway: invalid shadow evidence: framing\n"},
		},
		"error: shadow report with protected empty evidence": {
			create: true,
			want:   shadowTestResult{Code: 1, Stderr: "model-gateway: invalid shadow evidence: empty\n"},
		},
		"success: shadow report evaluates complete protected evidence": {
			create: true, data: shadowTestPassingEvidence,
			want: shadowTestResult{Stdout: "shadow report: PASS sessions=1 requests=3\n"},
		},
	}
	gatewaytest.RunIsolatedRows(t, slices.Sorted(maps.Keys(tests)), func(t *testing.T, row string) {
		tt := tests[row]
		fx := newShadowTestFixture(t, shadowTestDisjoint, false)
		logs := filepath.Join(fx.state, "logs")
		shadowTestPrivateDir(t, logs)
		if tt.create {
			shadowTestWrite(t, filepath.Join(logs, "soak.jsonl"), tt.data)
		}
		fx.watch(t)
		args := []string{"shadow", "report"}
		shadowTestCheck(t, args, tt.want, fx.run(t, args, fx.process(t)))
	})
}

func TestShadowDisabledDispatch(t *testing.T) {
	type ordinaryRow = struct {
		verb, mode, key, value, stderr string
		present                        bool
	}
	tests := map[string]ordinaryRow{}
	for _, tt := range []struct{ verb, key, value, stderr string }{
		{"serve-shim", "MODEL_GATEWAY_STATE_DIR", "relative/state", "model-gateway: the gateway state directory \"relative/state\" must be a clean absolute path\n"},
		{"serve-worker", "MODEL_GATEWAY_CONTROL_FDS", "3", "model-gateway: MODEL_GATEWAY_CONTROL_FDS must name the report and liveness descriptors as two numbers, such as 3,4\n"},
		{"stop", "CODEX_GATEWAY_PORT", "70000", "model-gateway: CODEX_GATEWAY_PORT is not a valid port\n"},
		{"status", "CODEX_GATEWAY_PORT", "70000", "model-gateway: CODEX_GATEWAY_PORT is not a valid port\n"},
		{verb: "doctor"},
	} {
		for _, mode := range []struct {
			name, value string
			present     bool
		}{{name: "unset"}, {name: `"true"`, value: "true", present: true}} {
			tests["error: ordinary "+tt.verb+" with shadow "+mode.name] = ordinaryRow{tt.verb, mode.value, tt.key, tt.value, tt.stderr, mode.present}
		}
	}
	gatewaytest.RunIsolatedRows(t, slices.Sorted(maps.Keys(tests)), func(t *testing.T, row string) {
		tt := tests[row]
		fx := newShadowTestFixture(t, shadowTestDisjoint, false)
		if tt.key != "" {
			fx.setEnv(t, tt.key, tt.value, true)
		}
		fx.watch(t)
		for _, mode := range []struct {
			value              string
			present, checkGate bool
		}{{tt.mode, tt.present, false}, {"0", true, true}, {" 1", true, true}} {
			fx.setEnv(t, shadowTestModeKey, mode.value, mode.present)
			for _, tail := range [][]string{nil, {"--json"}} {
				args := append([]string{tt.verb}, tail...)
				if mode.checkGate {
					fx.checkDisabledGate(t, args)
				}
				want := shadowTestResult{Code: 1, Stderr: tt.stderr}
				if tt.verb == "doctor" {
					want = fx.ordinaryDoctor(t, len(tail) != 0)
				}
				t.Logf("ordinary dispatch: %q with %s=%q (set=%t)", args, shadowTestModeKey, mode.value, mode.present)
				shadowTestCheck(t, args, want, fx.run(t, args, fx.process(t)))
			}
		}
	})
}

func (fx shadowTestFixture) checkDisabledGate(t *testing.T, args []string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	var lookups int
	handled, code := runShadowGate(args, shadowTestStdin{t}, &stdout, &stderr, fx.gatedProcess(t, &lookups))
	if handled || code != 0 || stdout.Len() != 0 || stderr.Len() != 0 || lookups != 1 {
		t.Errorf("disabled gate(%q) = handled %t, code %d, stdout %q, stderr %q, enabling lookups %d; want unhandled, zero, empty streams, one lookup",
			args, handled, code, stdout.String(), stderr.String(), lookups)
	}
}

func (fx shadowTestFixture) ordinaryDoctor(t *testing.T, jsonFlag bool) shadowTestResult {
	t.Helper()
	var stdout, stderr bytes.Buffer
	var log io.Writer = &stdout
	if jsonFlag {
		log = &stderr
	}
	p := fx.process(t)
	code := doctor.Run(t.Context(), cmdctx.Call{
		Paths:  paths.New(p.Lookup, p.Home, p.Cwd),
		Lookup: p.Lookup, Environ: p.Environ, Executable: p.Executable, Version: version.String,
		Cwd: p.Cwd, Stdin: shadowTestStdin{t},
		Streams: argscan.Streams{Log: log, Output: &stdout, Error: &stderr},
	})
	got := shadowTestResult{code, stdout.String(), stderr.String()}
	if got.Code != 1 {
		t.Errorf("direct doctor exit = %d, want 1; stdout=%q stderr=%q", got.Code, got.Stdout, got.Stderr)
	}
	logText := got.Stdout
	if jsonFlag {
		logText = got.Stderr
	}
	for _, line := range []string{"gateway build: " + version.String() + "\n", "state directory: " + fx.state + " (override)\n"} {
		if !strings.Contains(logText, line) {
			t.Errorf("direct doctor log missing %q:\n%s", line, logText)
		}
	}
	if !strings.Contains(got.Stderr, "model-gateway: ERROR: wiring is not configured.") {
		t.Errorf("direct doctor stderr lacks the unwired diagnostic:\n%s", got.Stderr)
	}
	return got
}
