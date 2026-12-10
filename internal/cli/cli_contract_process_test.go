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

//go:build process && (linux || darwin)

package cli_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/rogpeppe/go-internal/testscript"

	"github.com/zchee/claude-model-gateway/internal/cli"
	"github.com/zchee/claude-model-gateway/internal/cli/version"
	"github.com/zchee/claude-model-gateway/internal/config"
	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
)

type contractStateKey struct{}

type contractState struct {
	mu           sync.Mutex
	workDir      string
	homeDir      string
	projectDir   string
	stateDir     string
	baseVars     []string
	unsetVars    map[string]bool
	emptyVars    map[string]bool
	lastExit     int
	nextStdin    string
	hasStdin     bool
	exeMode      string // "", "none", "fail", or explicit path
	failHome     bool
	failCwd      bool
	lockReleases []func()
	shimCfgPath  string
	shimProc     *exec.Cmd
	shimProcDone chan struct{}
	shimProcID   procinfo.Identity
	shimPort     string
	shimServer   *httptest.Server
	proxyServer  *httptest.Server
	snaps        map[string][]contractSnap
	// portOwner is the script's own test. Every port the fixture preselects is reserved under it, so the reservation
	// lasts until the script's cleanup, the join of the mock shim included, has finished.
	portOwner testing.TB
}

type contractMockShimConfig struct {
	Mode         string `json:"mode"`
	ModelsBody   string `json:"modelsBody"`
	ModelsStatus int    `json:"modelsStatus"`
	Version      string `json:"version"`
}

type contractSnap struct {
	path   string
	absent bool
	sum    [32]byte
}

// TestCLIContract executes the txtar-driven compiled CLI contract scenarios in an isolated sandbox.
func TestCLIContract(t *testing.T) {
	testscript.Run(t, testscript.Params{
		Dir:                filepath.Join("testdata", "script"),
		RequireUniqueNames: true,
		Setup:              setupContractEnv,
		Cmds: map[string]func(*testscript.TestScript, bool, []string){
			"model-gateway":        cmdModelGateway("model-gateway"),
			"claude-model-gateway": cmdModelGateway("claude-model-gateway"),
			"want-exit":            cmdWantExit,
			"set-stdin":            cmdSetStdin,
			"set-exe":              cmdSetExe,
			"set-home-fail":        cmdSetHomeFail,
			"env-set":              cmdEnvSet,
			"env-empty":            cmdEnvEmpty,
			"env-unset":            cmdEnvUnset,
			"mock-shim":            cmdMockShim,
			"reset-shim":           cmdResetShim,
			"mock-proxy":           cmdMockProxy,
			"reset-proxy":          cmdResetProxy,
			"write-proxy":          cmdWriteProxy,
			"write-sleeper-exe":    cmdWriteSleeperExe,
			"kill-pidfile":         cmdKillPidfile,
			"lock-hold":            cmdLockHold,
			"lock-release":         cmdLockRelease,
			"check-json":           cmdCheckJSON,
			"no-trailing-nl":       cmdNoTrailingNL,
			"snap":                 cmdSnap,
			"snap-check":           cmdSnapCheck,
			"write-template":       cmdWriteTemplate,

			// A child that inherits the home's publication lock; see publication_lock_inherit_process_test.go.
			"publication-inherit":         cmdPublicationInherit,
			"publication-inherited":       cmdPublicationInherited,
			"publication-inherit-release": cmdPublicationInheritRelease,
			"model-gateway-in-child":      cmdModelGatewayInChild,
		},
	})
}

func setupContractEnv(env *testscript.Env) error {
	workDir, err := filepath.EvalSymlinks(env.WorkDir)
	if err != nil {
		workDir = filepath.Clean(env.WorkDir)
	}
	homeDir := filepath.Join(workDir, "home")
	projectDir := filepath.Join(workDir, "project")
	claudeDir := filepath.Join(homeDir, ".claude")
	codexDir := filepath.Join(homeDir, ".codex")
	grokDir := filepath.Join(homeDir, ".grok")
	stateDir := filepath.Join(claudeDir, "claude-model-gateway")
	tmpDir := filepath.Join(workDir, "tmp")
	emptyBin := filepath.Join(workDir, "empty-bin")
	hostsFile := filepath.Join(workDir, "hosts")
	for _, dir := range []string{
		homeDir, projectDir, claudeDir, codexDir, grokDir,
		stateDir, filepath.Join(stateDir, "bin"), filepath.Join(stateDir, "logs"),
		tmpDir, emptyBin,
	} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
	}
	if err := os.WriteFile(hostsFile, []byte("127.0.0.1 localhost\n"), 0o600); err != nil {
		return err
	}

	portOwner, ok := env.T().(testing.TB)
	if !ok {
		return fmt.Errorf("test infrastructure: the script's test %T cannot own a port reservation", env.T())
	}
	ports := make([]int, 4)
	for i := range ports {
		ports[i] = reserveContractPort(portOwner)
	}

	baseVars := []string{
		"HOME=" + homeDir,
		"PROJECT=" + projectDir,
		"STATE=" + stateDir,
		"USERPROFILE=" + homeDir,
		"XDG_CONFIG_HOME=" + filepath.Join(homeDir, ".config"),
		"CLAUDE_CONFIG_DIR=" + claudeDir,
		"CODEX_HOME=" + codexDir,
		"CODEX_GATEWAY_GROK_HOME=" + grokDir,
		"MODEL_GATEWAY_STATE_DIR=" + stateDir,
		"MODEL_GATEWAY_HOST_OBSERVATION_ROOT=" + filepath.Join(workDir, "hostroot"),
		"CODEX_GATEWAY_HOSTS_FILE=" + hostsFile,
		"CODEX_GATEWAY_CLAUDE_BIN=" + filepath.Join(workDir, "missing-claude"),
		"CODEX_GATEWAY_PORT=" + strconv.Itoa(ports[0]),
		"CODEX_GATEWAY_WORKER_PORT=" + strconv.Itoa(ports[1]),
		"CODEX_GATEWAY_PROXY_PORT=" + strconv.Itoa(ports[2]),
		"CODEX_GATEWAY_COMPAT_PORT=" + strconv.Itoa(ports[3]),
		"CODEX_GATEWAY_DRAIN_TIMEOUT_MS=200",
		"CODEX_GATEWAY_PROBE_TIMEOUT_MS=500",
		"TMPDIR=" + tmpDir,
		"TEMP=" + tmpDir,
		"TMP=" + tmpDir,
		"PATH=" + emptyBin + string(os.PathListSeparator) + "/usr/bin:/bin",
	}
	for _, kv := range baseVars {
		k, v, _ := strings.Cut(kv, "=")
		env.Setenv(k, v)
	}
	env.Cd = projectDir
	if env.Values == nil {
		env.Values = map[any]any{}
	}
	st := &contractState{
		workDir:     workDir,
		homeDir:     homeDir,
		projectDir:  projectDir,
		stateDir:    stateDir,
		baseVars:    baseVars,
		unsetVars:   map[string]bool{},
		emptyVars:   map[string]bool{},
		shimCfgPath: filepath.Join(workDir, "mock-shim-cfg.json"),
		snaps:       map[string][]contractSnap{},
		portOwner:   portOwner,
	}
	env.Values[contractStateKey{}] = st
	contractInheritSetup(env)
	env.Defer(func() {
		st.stopMockShim()
		st.mu.Lock()
		releases := slices.Clone(st.lockReleases)
		st.lockReleases = nil
		st.mu.Unlock()
		for _, release := range slices.Backward(releases) {
			release()
		}
	})
	return nil
}

// reserveContractPort returns a loopback port number that a script binds later, or hands to a command that must find
// it vacant. A number the system gave to a port-zero listener that was then closed could be given in the gap to
// another test's socket, and a vacancy the script relies on would then be held by a process it cannot identify; so
// the number comes from gatewaytest.ReservePort, under the lock files in the test process's temporary directory that
// every package's process tests share, not the script's own TMPDIR. owner is the script's test: the reservation is
// released by its cleanup, which runs after every function the script deferred. A reservation is a lock file, not a
// socket, so the number stays vacant until something binds it.
func reserveContractPort(owner testing.TB) int {
	owner.Helper()
	return gatewaytest.ReservePort(owner, os.TempDir())
}

func getState(ts *testscript.TestScript) *contractState {
	st, _ := ts.Value(contractStateKey{}).(*contractState)
	if st == nil {
		ts.Fatalf("missing contract state")
	}
	return st
}

func cmdModelGateway(progName string) func(*testscript.TestScript, bool, []string) {
	return func(ts *testscript.TestScript, neg bool, args []string) {
		st := getState(ts)
		stdout := ts.Stdout()
		stderr := ts.Stderr()

		st.mu.Lock()
		var stdin io.Reader = strings.NewReader("")
		if st.hasStdin {
			stdin = strings.NewReader(st.nextStdin)
			st.nextStdin = ""
			st.hasStdin = false
		}
		failHome := st.failHome
		failCwd := st.failCwd
		exeMode := st.exeMode
		unsetSnapshot := slices.Clone(sortedKeys(st.unsetVars))
		emptySnapshot := slices.Clone(sortedKeys(st.emptyVars))
		st.mu.Unlock()

		unsetSet := make(map[string]bool, len(unsetSnapshot))
		for _, k := range unsetSnapshot {
			unsetSet[k] = true
		}
		emptySet := make(map[string]bool, len(emptySnapshot))
		for _, k := range emptySnapshot {
			emptySet[k] = true
		}

		lookup := func(key string) (string, bool) {
			if unsetSet[key] {
				return "", false
			}
			if emptySet[key] {
				return "", true
			}
			v := ts.Getenv(key)
			if v == "" {
				return "", false
			}
			return v, true
		}
		environ := func() []string {
			seen := map[string]bool{}
			var out []string
			for _, kv := range st.baseVars {
				k, _, _ := strings.Cut(kv, "=")
				if !seen[k] {
					seen[k] = true
					if v, ok := lookup(k); ok {
						out = append(out, k+"="+v)
					}
				}
			}
			for _, v := range config.Variables() {
				if !seen[v.Name] {
					seen[v.Name] = true
					if val, ok := lookup(v.Name); ok {
						out = append(out, v.Name+"="+val)
					}
				}
			}
			for _, k := range emptySnapshot {
				if !seen[k] {
					seen[k] = true
					out = append(out, k+"=")
				}
			}
			return out
		}
		homeFn := func() (string, error) {
			if failHome {
				return "", errors.New("lookup unavailable")
			}
			h := ts.Getenv("HOME")
			if h == "" {
				return "", errors.New("HOME is unset")
			}
			return h, nil
		}
		cwdFn := func() (string, error) {
			if failCwd {
				return "", errors.New("working directory is unavailable")
			}
			dir := ts.MkAbs(".")
			if resolved, err := filepath.EvalSymlinks(dir); err == nil {
				return resolved, nil
			}
			return filepath.Clean(dir), nil
		}
		exeFn := func() (string, error) {
			switch exeMode {
			case "none":
				return "", nil
			case "fail":
				return "", errors.New("executable lookup failed")
			case "":
				return os.Executable()
			default:
				return exeMode, nil
			}
		}

		lookup = contractInheritLookup(ts, st.homeDir, lookup)

		argv := slices.Concat([]string{progName}, args)
		code := cli.RunProcess(argv, stdin, stdout, stderr, cli.Process{
			Lookup:     lookup,
			Environ:    environ,
			Home:       homeFn,
			Cwd:        cwdFn,
			Executable: exeFn,
		})

		st.mu.Lock()
		st.lastExit = code
		st.mu.Unlock()

		if neg {
			if code == 0 {
				ts.Fatalf("%s %v succeeded unexpectedly (exit 0)", progName, args)
			}
			return
		}
		if code != 0 {
			ts.Fatalf("%s %v failed with exit status %d", progName, args, code)
		}
	}
}

func cmdWantExit(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 1 {
		ts.Fatalf("usage: want-exit <status>")
	}
	want, err := strconv.Atoi(args[0])
	ts.Check(err)
	st := getState(ts)
	st.mu.Lock()
	got := st.lastExit
	st.mu.Unlock()
	if got != want {
		ts.Fatalf("exit status = %d, want %d\nstdout:\n%s\nstderr:\n%s", got, want, ts.ReadFile("stdout"), ts.ReadFile("stderr"))
	}
}

func cmdSetStdin(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 1 {
		ts.Fatalf("usage: set-stdin <file>")
	}
	data := ts.ReadFile(args[0])
	st := getState(ts)
	st.mu.Lock()
	st.nextStdin = data
	st.hasStdin = true
	st.mu.Unlock()
}

func cmdSetExe(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 1 {
		ts.Fatalf("usage: set-exe <default|none|fail|path>")
	}
	st := getState(ts)
	st.mu.Lock()
	defer st.mu.Unlock()
	switch args[0] {
	case "default":
		st.exeMode = ""
	case "none", "fail":
		st.exeMode = args[0]
	default:
		st.exeMode = ts.MkAbs(args[0])
	}
}

func cmdSetHomeFail(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 1 {
		ts.Fatalf("usage: set-home-fail <true|false>")
	}
	v, err := strconv.ParseBool(args[0])
	ts.Check(err)
	st := getState(ts)
	st.mu.Lock()
	st.failHome = v
	st.mu.Unlock()
}

func cmdEnvSet(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 1 {
		ts.Fatalf("usage: env-set <KEY=VALUE>")
	}
	k, v, ok := strings.Cut(args[0], "=")
	if !ok || k == "" {
		ts.Fatalf("usage: env-set <KEY=VALUE>")
	}
	st := getState(ts)
	st.mu.Lock()
	delete(st.unsetVars, k)
	if v == "" {
		st.emptyVars[k] = true
	} else {
		delete(st.emptyVars, k)
	}
	st.mu.Unlock()
	ts.Setenv(k, v)
}

func cmdEnvEmpty(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 1 {
		ts.Fatalf("usage: env-empty <KEY>")
	}
	k := args[0]
	st := getState(ts)
	st.mu.Lock()
	delete(st.unsetVars, k)
	st.emptyVars[k] = true
	st.mu.Unlock()
	ts.Setenv(k, "")
}

func cmdEnvUnset(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 1 {
		ts.Fatalf("usage: env-unset <KEY>")
	}
	k := args[0]
	st := getState(ts)
	st.mu.Lock()
	delete(st.emptyVars, k)
	st.unsetVars[k] = true
	st.mu.Unlock()
	ts.Setenv(k, "")
}

func writeContractMockShimConfig(path string, cfg contractMockShimConfig) error {
	raw, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), "mock-shim-cfg-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func readContractMockShimConfig(path string) (contractMockShimConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return contractMockShimConfig{}, err
	}
	var cfg contractMockShimConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return contractMockShimConfig{}, err
	}
	return cfg, nil
}

func listenContractTCP(ctx context.Context, wantPort string) (net.Listener, int, error) {
	var lc net.ListenConfig
	if wantPort != "" && wantPort != "0" {
		addr := net.JoinHostPort("127.0.0.1", wantPort)
		for attempt := range 5 {
			ln, err := lc.Listen(ctx, "tcp4", addr)
			if err == nil {
				return ln, ln.Addr().(*net.TCPAddr).Port, nil
			}
			if attempt < 4 {
				timer := time.NewTimer(20 * time.Millisecond)
				select {
				case <-ctx.Done():
					timer.Stop()
					return nil, 0, ctx.Err()
				case <-timer.C:
				}
			}
		}
	}
	ln, err := lc.Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, 0, err
	}
	return ln, ln.Addr().(*net.TCPAddr).Port, nil
}

func contractShimHandler(cfgPath string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cfg, err := readContractMockShimConfig(cfgPath)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/healthz":
			switch cfg.Mode {
			case "unhealthy":
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, `{"ok":false,"status":"starting"}`)
			case "foreign":
				_, _ = fmt.Fprintf(w, `{"ok":true,"version":%q,"proxyRecovery":true}`, cfg.Version)
			case "healthy":
				_, _ = fmt.Fprintf(w, `{"ok":true,"version":%q,"supervisorVersion":%q,"proxyRecovery":true,"supervisorPid":%d,"models":1,"catalog":"proxy"}`, cfg.Version, cfg.Version, os.Getpid())
			default:
				http.Error(w, "unknown mode", http.StatusInternalServerError)
			}
		case "/v1/models":
			status := cfg.ModelsStatus
			if status == 0 {
				status = http.StatusOK
			}
			w.WriteHeader(status)
			if status == http.StatusOK {
				_, _ = io.WriteString(w, cfg.ModelsBody)
			}
		default:
			http.NotFound(w, r)
		}
	})
}

func cliContractRunShimChild() int {
	cfgPath := os.Getenv("CLI_CONTRACT_SHIM_CFG")
	wantPort := os.Getenv("CLI_CONTRACT_SHIM_PORT")
	if cfgPath == "" {
		_, _ = io.WriteString(os.Stderr, "cli contract shim requires CLI_CONTRACT_SHIM_CFG\n")
		return 1
	}
	ln, actualPort, err := listenContractTCP(context.Background(), wantPort)
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = ln.Close() }()

	srv := &http.Server{Handler: contractShimHandler(cfgPath)}
	srv.SetKeepAlivesEnabled(false)
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()

	ready := os.NewFile(3, "ready")
	_, _ = fmt.Fprintf(ready, "%d\n", actualPort)
	_ = ready.Close()

	sigCtx, stopSig := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stopSig()
	select {
	case <-sigCtx.Done():
		_ = srv.Close()
		<-errCh
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			_, _ = fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}
	return 0
}

func contractShimChildEnv(cfgPath, wantPort string) []string {
	parent := os.Environ()
	env := make([]string, 0, len(parent)+4)
	for _, kv := range parent {
		k, _, _ := strings.Cut(kv, "=")
		switch k {
		case "PHASE4_SHIM_HELPER", "CLI_REAL_SERVE_WORKER",
			"CLI_CONTRACT_SHIM_HELPER", "CLI_CONTRACT_SHIM_CFG",
			"CLI_CONTRACT_SHIM_PORT", "MODEL_GATEWAY_TEST_SANDBOX":
			continue
		}
		env = append(env, kv)
	}
	return append(env,
		"MODEL_GATEWAY_TEST_SANDBOX=1",
		"CLI_CONTRACT_SHIM_HELPER=1",
		"CLI_CONTRACT_SHIM_CFG="+cfgPath,
		"CLI_CONTRACT_SHIM_PORT="+wantPort,
	)
}

func (st *contractState) stopMockShim() {
	st.mu.Lock()
	proc := st.shimProc
	done := st.shimProcDone
	srv := st.shimServer
	st.shimProc = nil
	st.shimProcDone = nil
	st.shimProcID = procinfo.Identity{}
	st.shimPort = ""
	st.shimServer = nil
	st.mu.Unlock()

	if srv != nil {
		srv.Close()
	}
	if proc != nil && proc.Process != nil {
		_ = proc.Process.Signal(syscall.SIGTERM)
		timer := time.NewTimer(2 * time.Second)
		select {
		case <-done:
			timer.Stop()
		case <-timer.C:
			_ = proc.Process.Kill()
			<-done
		}
	} else if done != nil {
		<-done
	}
}

func removeContractGuardianFiles(ts *testscript.TestScript, stateDir string) {
	for _, name := range []string{"guardian.pid", "guardian.pid.json"} {
		err := os.Remove(filepath.Join(stateDir, name))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			ts.Fatalf("remove %s: %v", name, err)
		}
	}
}

func writeContractGuardianFiles(ts *testscript.TestScript, stateDir string, id procinfo.Identity, portNum int, ver string) {
	rec := procinfo.Record{
		Role:       "supervisor",
		PID:        id.PID,
		StartedAt:  procinfo.LegacyStart(id.Birth),
		Command:    strings.Join(id.Argv, " "),
		Port:       uint16(portNum),
		StateRoot:  stateDir,
		Generation: "contract-gen",
		StartToken: id.StartToken,
		Version:    ver,
		Image: procinfo.Image{
			Path:   id.Image.Path,
			Device: id.Image.Device,
			Inode:  id.Image.Inode,
		},
	}
	wire, err := json.Marshal(rec)
	ts.Check(err)
	ts.Check(os.WriteFile(filepath.Join(stateDir, "guardian.pid.json"), append(wire, '\n'), 0o600))
	ts.Check(os.WriteFile(filepath.Join(stateDir, "guardian.pid"), fmt.Appendf(nil, "%d\n", id.PID), 0o600))
}

func (st *contractState) setMockShimPort(ts *testscript.TestScript, port string) {
	ts.Setenv("CODEX_GATEWAY_PORT", port)
	ts.Setenv("CODEX_GATEWAY_WORKER_PORT", port)
	st.mu.Lock()
	delete(st.unsetVars, "CODEX_GATEWAY_PORT")
	delete(st.emptyVars, "CODEX_GATEWAY_PORT")
	delete(st.unsetVars, "CODEX_GATEWAY_WORKER_PORT")
	delete(st.emptyVars, "CODEX_GATEWAY_WORKER_PORT")
	st.mu.Unlock()
}

func cmdMockShim(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) < 1 {
		ts.Fatalf("usage: mock-shim <healthy|unhealthy|foreign> [models=<file>] [models-status=<code>] [version=<ver>]")
	}
	st := getState(ts)
	mode := args[0]
	modelsBody := `{"object":"list","data":[{"id":"claude-gpt-6-astra[1m]","display_name":"GPT-6 Astra"}]}`
	modelsStatus := http.StatusOK
	ver := version.String()
	for _, arg := range args[1:] {
		switch {
		case strings.HasPrefix(arg, "models="):
			modelsBody = readWorkFile(ts, st, strings.TrimPrefix(arg, "models="))
		case strings.HasPrefix(arg, "models-status="):
			s, err := strconv.Atoi(strings.TrimPrefix(arg, "models-status="))
			ts.Check(err)
			modelsStatus = s
		case strings.HasPrefix(arg, "version="):
			ver = strings.TrimPrefix(arg, "version=")
		default:
			ts.Fatalf("unknown mock-shim option %q", arg)
		}
	}

	ts.Check(writeContractMockShimConfig(st.shimCfgPath, contractMockShimConfig{
		Mode:         mode,
		ModelsBody:   modelsBody,
		ModelsStatus: modelsStatus,
		Version:      ver,
	}))

	if mode == "healthy" {
		st.mu.Lock()
		existingProc := st.shimProc
		existingID := st.shimProcID
		existingPort := st.shimPort
		st.mu.Unlock()
		if existingProc != nil {
			portNum, err := strconv.Atoi(existingPort)
			ts.Check(err)
			writeContractGuardianFiles(ts, st.stateDir, existingID, portNum, ver)
			return
		}

		st.stopMockShim()
		wantPort := ts.Getenv("CODEX_GATEWAY_PORT")
		exe, err := os.Executable()
		ts.Check(err)
		readyR, readyW, err := os.Pipe()
		ts.Check(err)

		var childOut bytes.Buffer
		cmd := &exec.Cmd{
			Path:       exe,
			Args:       []string{exe, "serve-shim"},
			Dir:        st.workDir,
			Env:        contractShimChildEnv(st.shimCfgPath, wantPort),
			Stdout:     &childOut,
			Stderr:     &childOut,
			ExtraFiles: []*os.File{readyW},
		}
		if err := cmd.Start(); err != nil {
			_ = readyR.Close()
			_ = readyW.Close()
			ts.Fatalf("start mock-shim child: %v", err)
		}
		_ = readyW.Close()
		done := make(chan struct{})
		go func() {
			_ = cmd.Wait()
			close(done)
		}()

		_ = readyR.SetReadDeadline(time.Now().Add(10 * time.Second))
		portLine, readErr := io.ReadAll(readyR)
		_ = readyR.Close()
		if readErr != nil || strings.TrimSpace(string(portLine)) == "" {
			_ = cmd.Process.Kill()
			<-done
			ts.Fatalf("mock-shim child failed to report port: %v (out=%q)", readErr, childOut.String())
		}
		portNum, err := strconv.Atoi(strings.TrimSpace(string(portLine)))
		if err != nil {
			_ = cmd.Process.Kill()
			<-done
			ts.Fatalf("mock-shim child invalid port %q: %v", string(portLine), err)
		}
		actualPort := strconv.Itoa(portNum)
		id, err := procinfo.New(nil).Identity(context.Background(), cmd.Process.Pid)
		if err != nil {
			_ = cmd.Process.Kill()
			<-done
			ts.Fatalf("probe mock-shim child %d: %v", cmd.Process.Pid, err)
		}

		st.mu.Lock()
		st.shimProc = cmd
		st.shimProcDone = done
		st.shimProcID = id
		st.shimPort = actualPort
		st.mu.Unlock()
		st.setMockShimPort(ts, actualPort)
		writeContractGuardianFiles(ts, st.stateDir, id, portNum, ver)
		return
	}

	st.stopMockShim()
	removeContractGuardianFiles(ts, st.stateDir)
	wantPort := ts.Getenv("CODEX_GATEWAY_PORT")
	ln, portNum, err := listenContractTCP(context.Background(), wantPort)
	ts.Check(err)
	srv := httptest.NewUnstartedServer(contractShimHandler(st.shimCfgPath))
	srv.Listener = ln
	srv.Start()
	actualPort := strconv.Itoa(portNum)
	st.mu.Lock()
	st.shimServer = srv
	st.mu.Unlock()
	st.setMockShimPort(ts, actualPort)
}

func cmdResetShim(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 0 {
		ts.Fatalf("usage: reset-shim")
	}
	st := getState(ts)
	st.stopMockShim()
	removeContractGuardianFiles(ts, st.stateDir)
	st.setMockShimPort(ts, strconv.Itoa(reserveContractPort(st.portOwner)))
}

func cmdWriteSleeperExe(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 2 {
		ts.Fatalf("usage: write-sleeper-exe <exe-path> <pidfile>")
	}
	exePath := ts.MkAbs(args[0])
	pidFile := ts.MkAbs(args[1])
	ts.Check(os.MkdirAll(filepath.Dir(exePath), 0o700))
	ts.Check(os.MkdirAll(filepath.Dir(pidFile), 0o700))
	script := fmt.Sprintf("#!/bin/sh\nprintf '%%d\\n' \"$$\" > %q\nexec sleep 30\n", pidFile)
	ts.Check(os.WriteFile(exePath, []byte(script), 0o700))
	ts.Check(os.Chmod(exePath, 0o700))
	ts.Defer(func() {
		killRecordedPID(pidFile)
	})
}

func cmdKillPidfile(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 1 {
		ts.Fatalf("usage: kill-pidfile <pidfile>")
	}
	pidFile := ts.MkAbs(args[0])
	killRecordedPID(pidFile)
}

func killRecordedPID(pidFile string) {
	data, err := os.ReadFile(pidFile)
	if err != nil {
		return
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err == nil && pid > 0 {
		if proc, findErr := os.FindProcess(pid); findErr == nil {
			_ = proc.Kill()
		}
		deadline := time.Now().Add(2 * time.Second)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for time.Now().Before(deadline) {
			if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
				break
			}
			<-ticker.C
		}
	}
	_ = os.Remove(pidFile)
}

func cmdMockProxy(ts *testscript.TestScript, neg bool, args []string) {
	if neg {
		ts.Fatalf("mock-proxy cannot be negated")
	}
	st := getState(ts)
	body := `{"object":"list","data":[]}`
	if len(args) > 0 {
		body = readWorkFile(ts, st, args[0])
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	}))
	ts.Defer(srv.Close)
	st.mu.Lock()
	st.proxyServer = srv
	st.mu.Unlock()
	st.setProxyPort(ts, strconv.Itoa(srv.Listener.Addr().(*net.TCPAddr).Port))
}

// cmdResetProxy closes the mock proxy and points the configured proxy port at a reserved vacant port. A launch
// refuses a proxy port held by a listener it cannot prove its own, and the mock proxy is such a listener.
func cmdResetProxy(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 0 {
		ts.Fatalf("usage: reset-proxy")
	}
	st := getState(ts)
	st.mu.Lock()
	srv := st.proxyServer
	st.proxyServer = nil
	st.mu.Unlock()
	if srv != nil {
		srv.Close()
	}
	st.setProxyPort(ts, strconv.Itoa(reserveContractPort(st.portOwner)))
}

func (st *contractState) setProxyPort(ts *testscript.TestScript, port string) {
	ts.Setenv("CODEX_GATEWAY_PROXY_PORT", port)
	st.mu.Lock()
	delete(st.unsetVars, "CODEX_GATEWAY_PROXY_PORT")
	delete(st.emptyVars, "CODEX_GATEWAY_PROXY_PORT")
	st.mu.Unlock()
}

func cmdWriteProxy(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) < 2 || len(args) > 3 {
		ts.Fatalf("usage: write-proxy <version> <authed|unauthed> [mode]")
	}
	ver, authState := args[0], args[1]
	perm := fs.FileMode(0o700)
	if len(args) == 3 {
		parsed, err := strconv.ParseUint(args[2], 8, 32)
		ts.Check(err)
		perm = fs.FileMode(parsed)
	}
	authClause := "printf 'Signed in with a ChatGPT account\\n'; exit 0"
	if authState == "unauthed" {
		authClause = "printf 'Not signed in\\n'; exit 1"
	}
	st := getState(ts)
	logFile := filepath.Join(st.workDir, "proxy-calls.log")
	script := fmt.Sprintf(`#!/bin/sh
printf '%%s\n' "$*" >> %q
case "$1" in
  --version) printf 'claude-code-proxy %s\n'; exit 0 ;;
  codex)
    if [ "$2" = "auth" ] && [ "$3" = "status" ]; then
      %s
    fi
    exit 0
    ;;
esac
exit 0
`, logFile, ver, authClause)
	binDir := filepath.Join(st.stateDir, "bin")
	ts.Check(os.MkdirAll(binDir, 0o755))
	proxyPath := filepath.Join(binDir, "claude-code-proxy")
	ts.Check(os.WriteFile(proxyPath, []byte(script), perm))
	ts.Check(os.Chmod(proxyPath, perm))
}

func cmdLockHold(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 0 {
		ts.Fatalf("usage: lock-hold")
	}
	st := getState(ts)
	lock := lifecycle.Lock{StateDir: st.stateDir, PID: os.Getpid()}
	release, err := lock.Acquire(context.Background())
	ts.Check(err)
	st.mu.Lock()
	st.lockReleases = append(st.lockReleases, release)
	st.mu.Unlock()
}

func cmdLockRelease(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 0 {
		ts.Fatalf("usage: lock-release")
	}
	st := getState(ts)
	st.mu.Lock()
	releases := slices.Clone(st.lockReleases)
	st.lockReleases = nil
	st.mu.Unlock()
	for _, release := range slices.Backward(releases) {
		release()
	}
}

func cmdCheckJSON(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) < 1 {
		ts.Fatalf("usage: check-json <stdout|stderr|file>")
	}
	raw := ts.ReadFile(args[0])
	if strings.TrimSpace(raw) == "" {
		ts.Fatalf("%s is empty; expected single JSON value", args[0])
	}
	dec := jsontext.NewDecoder(strings.NewReader(raw))
	if _, err := dec.ReadValue(); err != nil {
		ts.Fatalf("%s is not valid JSON (%v):\n%s", args[0], err, raw)
	}
	if tok, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
		ts.Fatalf("%s contains trailing JSON token/data (%v, err=%v):\n%s", args[0], tok, err, raw)
	}
}

func cmdNoTrailingNL(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 1 {
		ts.Fatalf("usage: no-trailing-nl <stdout|stderr>")
	}
	raw := ts.ReadFile(args[0])
	if raw == "" {
		ts.Fatalf("%s is empty", args[0])
	}
	if strings.HasSuffix(raw, "\n") || strings.HasSuffix(raw, "\r") {
		ts.Fatalf("%s has forbidden trailing newline: %q", args[0], raw)
	}
}

func cmdSnap(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) < 2 {
		ts.Fatalf("usage: snap <name> <path...>")
	}
	name := args[0]
	snaps := make([]contractSnap, 0, len(args)-1)
	for _, p := range args[1:] {
		abs := ts.MkAbs(p)
		data, err := os.ReadFile(abs)
		if errors.Is(err, fs.ErrNotExist) {
			snaps = append(snaps, contractSnap{path: abs, absent: true})
			continue
		}
		ts.Check(err)
		snaps = append(snaps, contractSnap{path: abs, sum: sha256.Sum256(data)})
	}
	st := getState(ts)
	st.mu.Lock()
	st.snaps[name] = snaps
	st.mu.Unlock()
}

func cmdSnapCheck(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 1 {
		ts.Fatalf("usage: snap-check <name>")
	}
	name := args[0]
	st := getState(ts)
	st.mu.Lock()
	snaps := slices.Clone(st.snaps[name])
	st.mu.Unlock()
	if len(snaps) == 0 {
		ts.Fatalf("unknown snapshot %q", name)
	}
	for _, s := range snaps {
		data, err := os.ReadFile(s.path)
		if s.absent {
			if !errors.Is(err, fs.ErrNotExist) {
				ts.Fatalf("file %s unexpectedly created (err=%v)", s.path, err)
			}
			continue
		}
		ts.Check(err)
		if got := sha256.Sum256(data); !bytes.Equal(got[:], s.sum[:]) {
			ts.Fatalf("file %s was modified unexpectedly", s.path)
		}
	}
}

func readWorkFile(ts *testscript.TestScript, st *contractState, path string) string {
	resolved := path
	if !filepath.IsAbs(resolved) {
		resolved = filepath.Join(st.workDir, resolved)
	}
	cleanWork := filepath.Clean(st.workDir)
	cleanPath := filepath.Clean(resolved)
	rel, err := filepath.Rel(cleanWork, cleanPath)
	ts.Check(err)
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		ts.Fatalf("path %q escapes work dir %q", path, st.workDir)
	}
	data, err := os.ReadFile(cleanPath)
	ts.Check(err)
	return string(data)
}

func cmdWriteTemplate(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 2 {
		ts.Fatalf("usage: write-template <dst> <src>")
	}
	st := getState(ts)
	raw := readWorkFile(ts, st, args[1])
	replacer := strings.NewReplacer(
		"${WORK}", st.workDir,
		"${HOME}", st.homeDir,
		"${PROJECT}", st.projectDir,
		"${STATE}", st.stateDir,
		"${CODEX_GATEWAY_PORT}", ts.Getenv("CODEX_GATEWAY_PORT"),
		"${CODEX_GATEWAY_WORKER_PORT}", ts.Getenv("CODEX_GATEWAY_WORKER_PORT"),
		"${CODEX_GATEWAY_PROXY_PORT}", ts.Getenv("CODEX_GATEWAY_PROXY_PORT"),
		"${CODEX_GATEWAY_HOSTS_FILE}", ts.Getenv("CODEX_GATEWAY_HOSTS_FILE"),
	)
	dst := ts.MkAbs(args[0])
	ts.Check(os.MkdirAll(filepath.Dir(dst), 0o700))
	ts.Check(os.WriteFile(dst, []byte(replacer.Replace(raw)), 0o600))
}

func sortedKeys(m map[string]bool) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
