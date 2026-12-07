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

package ensure_test

import (
	"bufio"
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	cliDoctor "github.com/zchee/claude-code-model-gateway/internal/cli/doctor"
	"github.com/zchee/claude-code-model-gateway/internal/cli/ensure"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/pins"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
	"github.com/zchee/claude-code-model-gateway/internal/wiring"
)

type ensureTE2EFixture struct {
	root          string
	home          string
	project       string
	stateDir      string
	startupDir    *os.File
	exeBin        string
	proxyBin      string
	localSettings string
	shimPort      string
	proxyPort     string
	env           gatewaytest.Environment
	spawnMu       sync.Mutex
	spawnWG       sync.WaitGroup
	spawnPIDs     []int
}

const ensureTPortClaims = "method=cooperative file locks directory=os.TempDir() family=tcp4 host=127.0.0.1"

func ensureTReserveStartPorts(t *testing.T) (public, proxy string) {
	t.Helper()
	const block = "range=%d-%d"
	t.Logf("fixture arrangement: pre-launch reserve public; %s "+block+" public=unassigned proxy=unassigned worker=unassigned",
		ensureTPortClaims, gatewaytest.PortBlockFirst, gatewaytest.PortBlockLast)
	publicPort := gatewaytest.ReservePort(t, os.TempDir())
	t.Logf("fixture arrangement: pre-launch reserve proxy; %s "+block+" public=%d proxy=unassigned worker=unassigned",
		ensureTPortClaims, gatewaytest.PortBlockFirst, gatewaytest.PortBlockLast, publicPort)
	proxyPort := gatewaytest.ReservePort(t, os.TempDir())
	if publicPort < gatewaytest.PortBlockFirst || publicPort > gatewaytest.PortBlockLast ||
		proxyPort < gatewaytest.PortBlockFirst || proxyPort > gatewaytest.PortBlockLast || publicPort == proxyPort {
		t.Fatalf("fixture arrangement: pre-launch reserve returned invalid or non-distinct ports; %s "+block+" public=%d proxy=%d",
			ensureTPortClaims, gatewaytest.PortBlockFirst, gatewaytest.PortBlockLast, publicPort, proxyPort)
	}
	return strconv.Itoa(publicPort), strconv.Itoa(proxyPort)
}

func ensureTCopySelf(t *testing.T, dst string) {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		t.Fatal(err)
	}
	src, err := os.Open(self)
	if err != nil {
		t.Fatal(err)
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o700)
	if err != nil {
		_ = src.Close()
		t.Fatal(err)
	}
	_, cpErr := io.Copy(out, src)
	if err := errors.Join(cpErr, out.Close(), src.Close(), os.Chmod(dst, 0o700)); err != nil {
		t.Fatal(err)
	}
}

func ensureTBuildMockProxy(t *testing.T, dst string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), "go", "build", "-race=false", "-mod=readonly", "-o", dst, "./testdata/mockproxy")
	var env []string
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "GOFLAGS=") || strings.HasPrefix(entry, "GORACE=") {
			continue
		}
		env = append(env, entry)
	}
	cmd.Env = env
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build mockproxy: %v\n%s", err, out)
	}
	if err := os.Chmod(dst, 0o700); err != nil {
		t.Fatal(err)
	}
}

func ensureTNewE2EFixture(t *testing.T, shimVer, proxyVer string, extra map[string]string) *ensureTE2EFixture {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(root, "home")
	project := filepath.Join(root, "project")
	stateDir := filepath.Join(home, ".claude", "model-gateway")
	for _, dir := range []string{home, project, stateDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	startupDir := ensureTOpenStartupDir(t, stateDir)
	exeBin := filepath.Join(stateDir, "bin", "model-gateway")
	proxyBin := filepath.Join(stateDir, "bin", "claude-code-proxy")
	ensureTCopySelf(t, exeBin)
	ensureTBuildMockProxy(t, proxyBin)

	// The children bind their own sockets. Keep only the cooperative number claims until after Stop and reaping.
	shimPort, proxyPort := ensureTReserveStartPorts(t)

	overrides := map[string]string{
		"HOME":                      home,
		"USERPROFILE":               home,
		"CLAUDE_CONFIG_DIR":         filepath.Join(home, ".claude"),
		"CODEX_GATEWAY_PORT":        shimPort,
		"CODEX_GATEWAY_WORKER_PORT": "",
		"CODEX_GATEWAY_PROXY_PORT":  proxyPort,
		"CODEX_GATEWAY_PROXY_RECOVERY_INTERVAL_MS": "1000",
		"CODEX_GATEWAY_PROBE_TIMEOUT_MS":           "5000",
		"ENSURE_REAL_SHIM_HELPER":                  "1",
		"ENSURE_TEST_SHIM_VERSION":                 shimVer,
		"ENSURE_TEST_PROXY_VERSION":                proxyVer,
	}
	maps.Copy(overrides, extra)

	env := gatewaytest.NewEnv(root, nil, overrides, nil)
	setupCliTWriteFile(t, env["CODEX_GATEWAY_HOSTS_FILE"], "127.0.0.1 localhost\n", 0o600)

	localSettings := filepath.Join(project, ".claude", "settings.local.json")
	f := &ensureTE2EFixture{
		root:          root,
		home:          home,
		project:       project,
		stateDir:      stateDir,
		startupDir:    startupDir,
		exeBin:        exeBin,
		proxyBin:      proxyBin,
		localSettings: localSettings,
		shimPort:      shimPort,
		proxyPort:     proxyPort,
		env:           env,
	}
	pinIn, _ := pins.ReadInputs(stateDir)
	store := wiring.Store{
		Paths:   paths.New(f.lookup, func() (string, error) { return home, nil }, func() (string, error) { return project, nil }),
		Project: project,
		Lookup:  f.lookup,
		Pins:    ensureTToWiringPins(pinIn),
	}
	if err := store.WriteEnv("project", "default", false); err != nil {
		t.Fatalf("wire project settings: %v", err)
	}
	t.Cleanup(f.waitChildren)
	return f
}

func ensureTToWiringPins(in pins.Inputs) wiring.Pins {
	entries := in.PinEnv()
	current := make([]wiring.Entry, len(entries))
	for i, e := range entries {
		current[i] = wiring.Entry{Key: e.Key, Value: e.Value}
	}
	owned := in.Owned()
	ownedLists := make(map[string][]string, len(owned))
	for key, values := range owned {
		ownedLists[key] = slices.Sorted(maps.Keys(values))
	}
	return wiring.Pins{Current: current, Owned: ownedLists}
}

func (f *ensureTE2EFixture) environ() []string {
	entries := make([]string, 0, len(f.env))
	for _, k := range slices.Sorted(maps.Keys(f.env)) {
		entries = append(entries, k+"="+f.env[k])
	}
	return entries
}

func (f *ensureTE2EFixture) lookup(k string) (string, bool) {
	v, ok := f.env[k]
	return v, ok
}

func (f *ensureTE2EFixture) call(outBuf, errBuf, logBuf *bytes.Buffer) cmdctx.Call {
	return cmdctx.Call{
		Paths:      paths.New(f.lookup, func() (string, error) { return f.home, nil }, func() (string, error) { return f.project, nil }),
		Lookup:     f.lookup,
		Environ:    f.environ,
		Executable: func() (string, error) { return f.exeBin, nil },
		Version:    func() string { return f.env["ENSURE_TEST_SHIM_VERSION"] },
		Cwd:        func() (string, error) { return f.project, nil },
		Streams:    argscan.Streams{Output: outBuf, Error: errBuf, Log: logBuf},
	}
}

func (f *ensureTE2EFixture) gateway(ver string, errOut io.Writer, requireHost bool) launch.Gateway {
	probe := procinfo.New(f.lookup)
	portNum, _ := strconv.Atoi(f.shimPort)
	host := ""
	if requireHost {
		host = "ensure-e2e-host"
	}
	auth := ownership.Authority{
		Records:   ownership.Store{Root: f.stateDir},
		Processes: probe,
		Probe:     &probe,
		Legacy:    ownership.NodeGateway(f.stateDir, nil),
	}
	return launch.Gateway{
		StateDir:       f.stateDir,
		PublicPort:     uint16(portNum),
		Authority:      auth,
		Lock:           lifecycle.Lock{StateDir: f.stateDir, PID: os.Getpid(), Host: host},
		Log:            io.Discard,
		Output:         io.Discard,
		Error:          errOut,
		ProxyBinary:    f.proxyBin,
		Executable:     f.exeBin,
		StableCommand:  f.exeBin,
		Version:        ver,
		Environ:        f.environ(),
		DrainTimeoutMS: config.DrainTimeout.Get(f.lookup),
		Spawn:          f.spawnDetached,
		Readiness: launch.Readiness{
			Files: lifecycle.Files{StateDir: f.stateDir},
			Probe: func(ctx context.Context) bool {
				h := shimstate.FetchHealth(ctx, uint16(portNum))
				return h != nil && h.OK
			},
			Alive: probe.Alive,
			Now:   time.Now,
			Wait:  ensureTPauseFor,
		},
		Shim: shimstate.Reader{
			Authority:  auth,
			Processes:  probe,
			PublicPort: uint16(portNum),
			HealthPort: uint16(portNum),
			Warn:       io.Discard,
		},
		Sweep: func(ctx context.Context, supervisor ownership.Owner) {
			launch.OrphanSweeper{
				StateDir:    f.stateDir,
				Version:     ver,
				Executables: []string{f.exeBin},
				Processes:   probe,
			}.Sweep(ctx, supervisor)
		},
	}
}

func (f *ensureTE2EFixture) spawnDetached(exe string, env []string, logPath string) (int, error) {
	logFile, err := os.OpenFile(logPath, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return 0, fmt.Errorf("guardian launch produced no process id for %s; see %s: %w", exe, logPath, err)
	}
	cmd := &exec.Cmd{
		Path:        exe,
		Args:        []string{exe, "serve-shim"},
		Env:         env,
		Stdin:       nil,
		Stdout:      logFile,
		Stderr:      logFile,
		SysProcAttr: &syscall.SysProcAttr{Setsid: true},
	}
	if err := cmd.Start(); err != nil {
		_, _ = fmt.Fprintf(logFile, "launch error: %s\n", err.Error())
		_ = logFile.Close()
		return 0, fmt.Errorf("guardian launch produced no process id for %s; see %s", exe, logPath)
	}
	_ = logFile.Close()
	pid := cmd.Process.Pid
	f.spawnMu.Lock()
	f.spawnPIDs = append(f.spawnPIDs, pid)
	f.spawnWG.Add(1)
	f.spawnMu.Unlock()
	go func() {
		defer f.spawnWG.Done()
		_ = cmd.Wait()
	}()
	return pid, nil
}

func (f *ensureTE2EFixture) waitChildren() {
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.spawnWG.Wait()
	}()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-done:
		return
	case <-timer.C:
	}
	f.spawnMu.Lock()
	pids := append([]int(nil), f.spawnPIDs...)
	f.spawnMu.Unlock()
	for _, pid := range pids {
		if pid > 0 {
			_ = syscall.Kill(-pid, syscall.SIGKILL)
		}
	}
	<-done
}

func ensureTPauseFor(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (f *ensureTE2EFixture) lifecycle(ver string) ensure.Lifecycle {
	return ensure.Lifecycle{
		Start: func(ctx context.Context, _ cmdctx.Call, req launch.StartRequest, notice func(string)) (launch.Outcome, error) {
			var errBuf bytes.Buffer
			gw := f.gateway(ver, &errBuf, false)
			out, err := gw.Start(ctx, req)
			if notice != nil {
				for line := range strings.SplitSeq(strings.TrimRight(errBuf.String(), "\r\n"), "\n") {
					if trimmed := strings.TrimSpace(line); trimmed != "" {
						notice(trimmed)
					}
				}
			}
			return out, err
		},
		RunPickerGuard: func(context.Context, cmdctx.Call) error { return nil },
	}
}

const (
	ensureTStartLimit      = 15 * time.Second
	ensureTMirrorWait      = 10 * time.Second
	ensureTSnapshotLimit   = 4096
	ensureTDiagnosticLimit = 16 << 10
)

type ensureTStartup struct {
	entry, returned time.Time
	out             launch.Outcome
}

func (f *ensureTE2EFixture) startInitial(t *testing.T, ctx context.Context, version string) ensureTStartup {
	t.Helper()
	gw := f.gateway(version, io.Discard, true)
	start := ensureTStartup{entry: time.Now()}
	out, err := gw.Start(ctx, launch.StartRequest{Operation: "start", ResumeIntent: true})
	start.returned, start.out = time.Now(), out
	if err != nil || !out.OK {
		t.Fatal(f.startupDiagnostic(t.Name(), start, nil, err))
	}
	return start
}

type ensureTPIDObservation struct {
	at      time.Time
	pid     int
	decimal string
	status  string
}

func ensureTParsePID(raw []byte, rejectPID int) ensureTPIDObservation {
	decimal := string(bytes.TrimSpace(raw))
	if decimal == "" {
		return ensureTPIDObservation{status: "empty"}
	}
	pid, err := strconv.Atoi(decimal)
	if err != nil {
		return ensureTPIDObservation{status: "malformed (raw value omitted)"}
	}
	if len(decimal) > 24 {
		decimal = strconv.Itoa(pid)
	}
	obs := ensureTPIDObservation{decimal: decimal}
	switch {
	case pid <= 0:
		obs.status = "nonpositive"
	case pid == rejectPID:
		obs.status = "rejected PID"
	default:
		obs.pid, obs.status = pid, "accepted"
	}
	return obs
}

func (f *ensureTE2EFixture) observeStartupPID(name string, rejectPID int) ensureTPIDObservation {
	obs := ensureTObservePID(f.readStartupFile(name, false), rejectPID)
	obs.at = time.Now()
	return obs
}

func ensureTObservePID(file ensureTStartupFile, rejectPID int) ensureTPIDObservation {
	if file.data == nil {
		return ensureTPIDObservation{status: file.status}
	}
	obs := ensureTParsePID(file.data, rejectPID)
	if file.status != "read" {
		if obs.pid > 0 {
			obs.pid = 0
			obs.status = file.status + "; positive decimal in ineligible snapshot"
		} else if file.status != obs.status {
			obs.status = file.status + "; " + obs.status
		}
	}
	return obs
}

type ensureTFirstWait struct {
	name                   string
	rejectPID              int
	entry, cutoff, decided time.Time
	first, last, late      ensureTPIDObservation
}

// complete gives the cutoff and cancellation priority over any candidate from a read in flight.
func (w *ensureTFirstWait) complete(ctx context.Context, obs ensureTPIDObservation) (int, error) {
	if w.first.at.IsZero() {
		w.first = obs
	}
	if !obs.at.Before(w.cutoff) {
		w.late = obs
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		return 0, context.DeadlineExceeded
	}
	w.last = obs
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return obs.pid, nil
}

func (f *ensureTE2EFixture) awaitFirstPID(t *testing.T, start ensureTStartup, name string, rejectPID int) int {
	t.Helper()
	entry := time.Now()
	w := ensureTFirstWait{name: name, rejectPID: rejectPID, entry: entry, cutoff: entry.Add(ensureTMirrorWait)}
	ctx := t.Context()
	for {
		err := ctx.Err()
		if err == nil && !time.Now().Before(w.cutoff) {
			err = context.DeadlineExceeded
		}
		if err == nil {
			var pid int
			pid, err = w.complete(ctx, f.observeStartupPID(name, rejectPID))
			if pid > 0 {
				return pid
			}
		}
		if err == nil {
			if remaining := time.Until(w.cutoff); remaining > 0 {
				err = ensureTPauseFor(ctx, min(50*time.Millisecond, remaining))
			}
		}
		if err != nil {
			w.decided = time.Now()
			t.Fatal(f.startupDiagnostic(t.Name(), start, &w, err))
		}
	}
}

type ensureTStartupFile struct {
	data   []byte
	status string
	cut    bool
}

const ensureTStartupDirFlags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_CLOEXEC

// ensureTOpenStartupDir pins the private state directory before starting any child.
func ensureTOpenStartupDir(t *testing.T, state string) *os.File {
	t.Helper()
	fd, err := unix.Open(state, ensureTStartupDirFlags, 0)
	if err != nil {
		t.Fatalf("fixture arrangement: pre-launch open startup state: %s", ensureTSafeStartError(err))
	}
	dir := os.NewFile(uintptr(fd), "fixture startup state")
	t.Cleanup(func() { _ = dir.Close() })
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		t.Fatalf("fixture arrangement: pre-launch stat startup state: %s", ensureTSafeStartError(err))
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Mode&0o077 != 0 || int(st.Uid) != os.Geteuid() {
		t.Fatal("fixture arrangement: pre-launch startup state is not a private fixture directory")
	}
	return dir
}

func ensureTIsStartupFile(st unix.Stat_t) bool {
	return st.Mode&unix.S_IFMT == unix.S_IFREG && st.Nlink == 1 && int(st.Uid) == os.Geteuid()
}

func ensureTSameStartupFile(a, b unix.Stat_t) bool {
	return a.Dev == b.Dev && a.Ino == b.Ino && a.Size == b.Size && a.Mtim == b.Mtim && a.Ctim == b.Ctim &&
		a.Mode == b.Mode && a.Nlink == b.Nlink && a.Uid == b.Uid
}

// readStartupFile reads only through the pinned state directory, even if its old path has been replaced.
func (f *ensureTE2EFixture) readStartupFile(name string, tail bool) ensureTStartupFile {
	leaf, inLogs := strings.CutPrefix(name, "logs/")
	if leaf == "." || !filepath.IsLocal(leaf) || filepath.Base(leaf) != leaf {
		return ensureTStartupFile{status: "refused path outside fixture"}
	}
	at := int(f.startupDir.Fd())
	if inLogs {
		logs, err := unix.Openat(at, "logs", ensureTStartupDirFlags, 0)
		if err != nil {
			return ensureTStartupFile{status: "logs directory: " + ensureTReadStatus(err)}
		}
		defer func() { _ = unix.Close(logs) }()
		var st unix.Stat_t
		if err := unix.Fstat(logs, &st); err != nil {
			return ensureTStartupFile{status: "logs directory: " + ensureTReadStatus(err)}
		}
		if int(st.Uid) != os.Geteuid() {
			return ensureTStartupFile{status: "refused non-fixture logs directory"}
		}
		at = logs
	}
	var entry unix.Stat_t
	if err := unix.Fstatat(at, leaf, &entry, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return ensureTStartupFile{status: ensureTReadStatus(err)}
	}
	if !ensureTIsStartupFile(entry) {
		return ensureTStartupFile{status: "refused nonregular or non-fixture file"}
	}
	fd, err := unix.Openat(at, leaf, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return ensureTStartupFile{status: ensureTReadStatus(err)}
	}
	file := os.NewFile(uintptr(fd), leaf)
	defer func() { _ = file.Close() }()
	var opened unix.Stat_t
	if err := unix.Fstat(fd, &opened); err != nil {
		return ensureTStartupFile{status: ensureTReadStatus(err)}
	}
	if !ensureTIsStartupFile(opened) {
		return ensureTStartupFile{status: "refused nonregular or non-fixture opened file"}
	}
	if !ensureTSameStartupFile(entry, opened) {
		return ensureTStartupFile{status: "changing (entry changed before read)"}
	}
	size := opened.Size
	cut := size > ensureTSnapshotLimit
	if cut && !tail {
		return ensureTStartupFile{status: "oversized (not read)"}
	}
	data := make([]byte, min(size, ensureTSnapshotLimit))
	if _, err := file.ReadAt(data, size-int64(len(data))); err != nil {
		if errors.Is(err, io.EOF) {
			return ensureTStartupFile{status: "changing (truncated during read)"}
		}
		return ensureTStartupFile{status: ensureTReadStatus(err)}
	}
	var after unix.Stat_t
	err = unix.Fstatat(at, leaf, &after, unix.AT_SYMLINK_NOFOLLOW)
	return ensureTFinishStartupFile(data, cut, opened, after, err)
}

func ensureTFinishStartupFile(data []byte, cut bool, opened, after unix.Stat_t, err error) ensureTStartupFile {
	status := "read"
	if err != nil {
		status = "changing after read: " + ensureTReadStatus(err)
	} else if !ensureTSameStartupFile(opened, after) {
		status = "changing during read"
	} else if len(data) == 0 {
		status = "empty"
	}
	return ensureTStartupFile{data: data, status: status, cut: cut}
}

func ensureTReadStatus(err error) string {
	if errors.Is(err, fs.ErrNotExist) {
		return "missing: " + ensureTSafeStartError(err)
	}
	return "unreadable: " + ensureTSafeStartError(err)
}

// ensureTSafeStartError describes wrapped causes without printing untrusted paths or error payloads.
func ensureTSafeStartError(err error) string {
	if err == nil {
		return "none"
	}
	var facts []string
	if p, ok := errors.AsType[*os.PathError](err); ok {
		switch p.Op {
		case "open", "openat", "lstat", "stat", "fstat", "mkdir", "mkdirat", "read", "readat", "close", "fork/exec", "flock", "rename", "unlink":
			facts = append(facts, p.Op)
		}
	}
	if s, ok := errors.AsType[*os.SyscallError](err); ok {
		switch s.Syscall {
		case "bind", "connect", "fcntl", "flock", "kill", "listen", "socket", "wait", "wait4":
			facts = append(facts, s.Syscall)
		}
	}
	if e, ok := errors.AsType[syscall.Errno](err); ok {
		name := unix.ErrnoName(e)
		if name == "" {
			name = "errno " + strconv.FormatUint(uint64(e), 10)
		}
		facts = append(facts, name)
	}
	for _, cause := range []error{context.DeadlineExceeded, context.Canceled, fs.ErrNotExist, fs.ErrPermission, io.ErrUnexpectedEOF} {
		if errors.Is(err, cause) {
			facts = append(facts, cause.Error())
		}
	}
	if len(facts) == 0 {
		return fmt.Sprintf("%T (payload omitted)", err)
	}
	return strings.Join(facts, ": ")
}

func ensureTRecordSnapshot(file ensureTStartupFile) string {
	if len(bytes.TrimSpace(file.data)) == 0 {
		if file.status == "read" {
			return "empty (whitespace only)"
		}
		return file.status
	}
	var rec struct {
		PID  int     `json:"pid"`
		Port *uint16 `json:"port"`
		Role string  `json:"role"`
	}
	if json.Unmarshal(file.data, &rec) != nil || rec.PID <= 0 {
		return file.status + "; malformed (expected object with positive pid)"
	}
	switch rec.Role {
	case "supervisor", "worker", "proxy":
	default:
		rec.Role = "unknown or absent"
	}
	port := "not recorded"
	if rec.Port != nil {
		port = strconv.Itoa(int(*rec.Port))
	}
	return fmt.Sprintf("%s; parsed role=%s pid=%d port=%s", file.status, rec.Role, rec.PID, port)
}

func ensureTBindSummary(line string) string {
	const endpoint = "127.0.0.1:"
	var address, cause string
	switch {
	case strings.HasPrefix(line, "shim supervisor cannot bind "+endpoint):
		address, cause, _ = strings.Cut(strings.TrimPrefix(line, "shim supervisor cannot bind "), ": ")
		cause, _, _ = strings.Cut(cause, ";") // The remainder can contain a command or an owner hint.
	case strings.HasPrefix(line, "proxy listen "):
		port, detail, ok := strings.Cut(strings.TrimPrefix(line, "proxy listen "), ": listen tcp4 ")
		if !ok {
			return "proxy listen failure (detail omitted)"
		}
		address, cause, _ = strings.Cut(detail, ": bind: ")
		if address != endpoint+port {
			return "proxy listen failure (detail omitted)"
		}
	default:
		return ""
	}
	port, err := strconv.ParseUint(strings.TrimPrefix(address, endpoint), 10, 16)
	if err != nil || !strings.HasPrefix(address, endpoint) {
		return "listener failure (detail omitted)"
	}
	for _, errno := range []syscall.Errno{syscall.EADDRINUSE, syscall.EADDRNOTAVAIL, syscall.EACCES, syscall.EPERM, syscall.EINVAL, syscall.EMFILE, syscall.ENFILE, syscall.ENOBUFS, syscall.ENOMEM} {
		if name := unix.ErrnoName(errno); cause == name || strings.EqualFold(cause, errno.Error()) {
			return fmt.Sprintf("bind %s%d: %s", endpoint, port, name)
		}
	}
	return fmt.Sprintf("bind %s%d: errno not identified (detail omitted)", endpoint, port)
}

func ensureTLogSummary(line []byte) string {
	text := strings.TrimPrefix(strings.TrimSpace(string(line)), "model-gateway: ")
	if bind := ensureTBindSummary(text); bind != "" {
		return bind
	}
	switch {
	case text == "proxy missing PORT":
		return text
	case strings.HasPrefix(text, "launch error:"):
		return "guardian spawn failed (detail omitted)"
	case strings.HasPrefix(text, "could not start the proxy:"):
		return "proxy spawn failed (detail omitted)"
	case strings.HasPrefix(text, "could not start the shim worker:"):
		return "worker spawn failed (detail omitted)"
	case strings.HasPrefix(text, "could not publish the worker pid record:"):
		return "worker record publication failure (detail omitted)"
	case strings.HasPrefix(text, "the proxy ") && strings.Contains(text, " is no longer this supervisor's child, so it is neither signalled nor waited for:"):
		return "proxy child identity lost (detail omitted)"
	case strings.HasPrefix(text, "could not identify the proxy "):
		return "proxy identity failure (detail omitted)"
	case strings.HasPrefix(text, "could not publish the record of the proxy "), strings.HasPrefix(text, "the record of the proxy "):
		return "proxy record publication failure (detail omitted)"
	case strings.HasPrefix(text, "the proxy ") && strings.HasSuffix(text, " exited before its record was published"):
		return "proxy exited before publication"
	default:
		return ""
	}
}

func ensureTJournalSummary(line []byte) string {
	var rec struct {
		Event    string `json:"event"`
		Outcome  string `json:"outcome"`
		PID      int    `json:"pid"`
		ExitCode *int   `json:"exitCode"`
		Child    struct {
			PID int `json:"pid"`
		} `json:"child"`
	}
	if json.Unmarshal(line, &rec) != nil {
		return "malformed lifecycle line (payload omitted)"
	}
	switch rec.Event {
	case "supervisor-started", "supervisor-exit", "worker-started", "worker-exit", "proxy-started", "proxy-exit",
		"proxy-recovery-started", "proxy-recovery-finished", "proxy-stop-requested", "start-recovery-started", "start-recovery-finished", "start-owner-unknown":
	default:
		return ""
	}
	result := rec.Event
	if rec.PID > 0 {
		result += " pid=" + strconv.Itoa(rec.PID)
	}
	if rec.Child.PID > 0 {
		result += " childPID=" + strconv.Itoa(rec.Child.PID)
	}
	if rec.ExitCode != nil {
		result += " exitCode=" + strconv.Itoa(*rec.ExitCode)
	}
	switch rec.Event {
	case "proxy-recovery-finished":
		switch rec.Outcome {
		case "healthy", "starting", "backing-off", "binary-missing", "owner-unknown", "port-owned", "foreign-port-owner", "port-stuck", "recovered", "stopped", "proxy-down":
			result += " outcome=" + rec.Outcome
		}
	case "start-recovery-finished":
		switch rec.Outcome {
		case "ready", "starting", "failed":
			result += " outcome=" + rec.Outcome
		}
	}
	return result
}

// ensureTTailSummary keeps only complete, allowlisted lines in file order and gives each file its own output quota.
func ensureTTailSummary(file ensureTStartupFile, summarize func([]byte) string) string {
	const quota = 3 << 10
	var out strings.Builder
	out.WriteString(file.status)
	data := file.data
	if file.cut {
		out.WriteString("; truncated to last 4096 bytes; leading span omitted (line start not observed)")
		var found bool
		_, data, found = bytes.Cut(data, []byte("\n"))
		if !found {
			out.WriteString("; no complete line in retained bytes")
			return out.String()
		}
	}
	if len(data) > 0 && data[len(data)-1] != '\n' {
		out.WriteString("; trailing partial line omitted")
		var found bool
		data, _, found = bytes.CutLast(data, []byte("\n"))
		if !found {
			out.WriteString("; no complete line in retained bytes")
			return out.String()
		}
	}
	var lines []string
	var omitted, size int
	for line := range bytes.SplitSeq(data, []byte("\n")) {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		if summary := summarize(line); summary != "" {
			lines = append(lines, "\n  "+summary)
			size += len(lines[len(lines)-1])
		} else {
			omitted++
		}
	}
	if omitted > 0 {
		fmt.Fprintf(&out, "; %d unrecognized lines omitted", omitted)
	}
	if out.Len()+size > quota {
		out.WriteString("; older summaries omitted by output quota")
		for out.Len()+size > quota && len(lines) > 0 {
			size -= len(lines[0])
			lines = lines[1:]
		}
	}
	for _, line := range lines {
		out.WriteString(line)
	}
	return out.String()
}

func ensureTStartReason(reason string) (class string, prelaunch bool) {
	text := strings.TrimPrefix(reason, "model-gateway: ")
	if bind := ensureTBindSummary(text); bind != "" {
		return bind, false
	}
	switch {
	case text == "":
		return "none", false
	case text == "proxy binary missing (run setup)", text == "gateway intentionally stopped; run start to resume":
		return text, true
	case strings.HasPrefix(text, "PID ") && strings.Contains(text, " from a different install root ("):
		return "foreign install root (command and path omitted)", true
	case strings.HasPrefix(text, "refusing to stop PID ") && strings.Contains(text, "; it is the Node model-gateway of this install, not this gateway;"):
		return "legacy Node gateway of this install (listener left untouched)", true
	case strings.HasPrefix(text, "could not confirm the owner of :"):
		return "owner not confirmed (detail omitted)", true
	case strings.HasPrefix(text, "still starting after "):
		return "still starting at the readiness limit", false
	case strings.HasPrefix(text, "not healthy after "):
		return "not healthy at the readiness limit", false
	default:
		return "unrecognized reason (payload omitted)", false
	}
}

func ensureTPortSetting(port float64) string {
	if math.IsNaN(port) || port < 0 || port > 65535 || port != math.Trunc(port) {
		return "invalid"
	}
	return strconv.Itoa(int(port))
}

func ensureTDescribePID(obs ensureTPIDObservation, since time.Time) string {
	if obs.at.IsZero() {
		return "not yet read"
	}
	if obs.decimal != "" {
		return fmt.Sprintf("%s, decimal=%q at +%v", obs.status, obs.decimal, obs.at.Sub(since))
	}
	return fmt.Sprintf("%s at +%v", obs.status, obs.at.Sub(since))
}

// startupDiagnostic observes each evidence source once after the failure verdict. These independent reads are not an atomic history.
func (f *ensureTE2EFixture) startupDiagnostic(test string, start ensureTStartup, wait *ensureTFirstWait, cause error) string {
	const headerQuota = 4 << 10
	var out strings.Builder
	// Long subtest names must not displace the failure facts or evidence sections.
	if len(test) > 256 {
		test = test[:256] + "...(name truncated)"
	}
	fmt.Fprintf(&out, "fixture arrangement failure in %q: operation=start; %s; range=%d-%d through fixture teardown (cooperating tests only)\n",
		test, ensureTPortClaims, gatewaytest.PortBlockFirst, gatewaytest.PortBlockLast)
	fmt.Fprintf(&out, "ports: allocated defaults public=%s proxy=%s; effective configured public=%s worker=%s proxy=%s (0 means kernel assigned; actual port only if observed)\n",
		f.shimPort, f.proxyPort, ensureTPortSetting(config.PublicPort.Get(f.lookup)), ensureTPortSetting(config.SupervisorWorkerPort(f.lookup)), ensureTPortSetting(config.ProxyPort.Get(f.lookup)))
	fmt.Fprintf(&out, "clock offsets from Start entry: entry=+0s return=+%v; Start bound=%v\n", start.returned.Sub(start.entry), ensureTStartLimit)
	reason, prelaunch := ensureTStartReason(start.out.Reason)
	startedShim := slices.Contains(start.out.Started, "shim")
	fmt.Fprintf(&out, "Start outcome: OK=%t startedShim=%t stillStarting=%t supervisorPID=%d waitCutShort=%t recoveryAttempted=%t reason=%s\n",
		start.out.OK, startedShim, start.out.StillStarting, start.out.SupervisorPID, start.out.WaitCutShort, start.out.RecoveryAttempted, reason)
	var awaited ensureTPIDObservation
	if wait == nil {
		phase := "Start failed or refused (launch not necessarily absent)"
		if prelaunch && !start.out.RecoveryAttempted && !startedShim {
			phase = "Start pre-launch rejection"
		}
		fmt.Fprintf(&out, "phase=%s; cause=%s; no first-publication wait reached\n", phase, ensureTSafeStartError(cause))
	} else {
		role := strings.TrimSuffix(wait.name, ".pid")
		if role == "shim" {
			role = "worker"
		}
		fmt.Fprintf(&out, "phase=first %s publication after Start OK; read %s; rejectPID=%d; bound=%v; cause=%s\n",
			role, wait.name, wait.rejectPID, ensureTMirrorWait, ensureTSafeStartError(cause))
		fmt.Fprintf(&out, "wait entry=+%v cutoff=+%v failure fixed=+%v\n", wait.entry.Sub(start.entry), wait.cutoff.Sub(start.entry), wait.decided.Sub(start.entry))
		fmt.Fprintf(&out, "first read: %s\nlast pre-cutoff read: %s\n", ensureTDescribePID(wait.first, start.entry), ensureTDescribePID(wait.last, start.entry))
		if !wait.late.at.IsZero() {
			fmt.Fprintf(&out, "in-flight read completed at/after cutoff (not eligible): %s\n", ensureTDescribePID(wait.late, start.entry))
		}
		awaited = f.observeStartupPID(wait.name, wait.rejectPID)
		label := "after verdict"
		if !awaited.at.Before(wait.cutoff) {
			label = "after cutoff"
		}
		fmt.Fprintf(&out, "contemporaneous %s (%s, diagnostic only): %s\n", wait.name, label, ensureTDescribePID(awaited, start.entry))
	}
	if start.out.OK && startedShim {
		out.WriteString("public health: ready during Start; current health not observed\n")
	} else {
		out.WriteString("public health: not observed in outcome\n")
	}
	if start.out.StillStarting && start.out.SupervisorPID > 0 {
		fmt.Fprintf(&out, "guardian alive: PID %d observed alive at Start readiness limit; current liveness not observed\n", start.out.SupervisorPID)
	} else {
		out.WriteString("guardian alive: not observed\n")
	}
	out.WriteString("worker alive/health: not observed; mirrors, records, and log snapshots are not an atomic history\n")
	header := out.String()
	if len(header) > headerQuota {
		const mark = "\n(header truncated)\n"
		header = header[:headerQuota-len(mark)] + mark
	}
	var report strings.Builder
	report.WriteString(header)
	for _, name := range []string{"guardian.pid", "shim.pid", "proxy.pid"} {
		if wait == nil || wait.name != name {
			fmt.Fprintf(&report, "%s snapshot: %s\n", name, ensureTDescribePID(f.observeStartupPID(name, 0), start.entry))
		}
		fmt.Fprintf(&report, "%s.json authoritative snapshot: %s\n", name, ensureTRecordSnapshot(f.readStartupFile(name+".json", false)))
	}
	for _, name := range []string{"logs/guardian.log", "logs/proxy.log", "logs/lifecycle.jsonl"} {
		summarize := ensureTLogSummary
		if name == "logs/lifecycle.jsonl" {
			summarize = ensureTJournalSummary
		}
		fmt.Fprintf(&report, "%s tail: %s\n", name, ensureTTailSummary(f.readStartupFile(name, true), summarize))
	}
	text := report.String()
	if len(text) > ensureTDiagnosticLimit {
		const mark = "\n(diagnostic truncated)"
		return text[:ensureTDiagnosticLimit-len(mark)] + mark
	}
	return text
}

func ensureTAwaitPIDFile(t *testing.T, path string, rejectPID int, timeout time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if raw, err := os.ReadFile(path); err == nil {
			if obs := ensureTParsePID(raw, rejectPID); obs.pid > 0 {
				return obs.pid
			}
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("timed out waiting for %s (rejectPID=%d)", path, rejectPID)
		}
		if err := ensureTPauseFor(t.Context(), 50*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
}

func ensureTAwaitProcessGone(t *testing.T, pid int, timeout time.Duration) {
	t.Helper()
	probe := procinfo.New(nil)
	deadline := time.Now().Add(timeout)
	for {
		alive, err := probe.Alive(t.Context(), pid)
		if err == nil && !alive {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("process %d did not exit within %v (alive=%t last err=%v)", pid, timeout, alive, err)
		}
		if err := ensureTPauseFor(t.Context(), 50*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
}

func ensureTSpawnDeadPID(t *testing.T, f *ensureTE2EFixture) int {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), f.exeBin, "version")
	cmd.Env = f.environ()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	if err := cmd.Wait(); err != nil {
		t.Fatalf("version child %d wait: %v", pid, err)
	}
	return pid
}

func ensureTAwaitFileAbsent(t *testing.T, path string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		_, err := os.Stat(path)
		if errors.Is(err, fs.ErrNotExist) {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("file %s still present after %v (stat err=%v)", path, timeout, err)
		}
		if err := ensureTPauseFor(t.Context(), 50*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
}

func ensureTAwaitFileText(t *testing.T, path, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last string
	var lastErr error
	for {
		raw, err := os.ReadFile(path)
		lastErr = err
		if err == nil {
			last = strings.TrimSpace(string(raw))
			if last == want {
				return
			}
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("%s = %q (err=%v), want %q within %v", path, last, lastErr, want, timeout)
		}
		if err := ensureTPauseFor(t.Context(), 50*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
}

func ensureTAwaitHealth(t *testing.T, port string, wantCodexReady bool, timeout time.Duration) {
	t.Helper()
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	defer client.CloseIdleConnections()
	deadline := time.Now().Add(timeout)
	var lastBody string
	for {
		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://127.0.0.1:"+port+"/healthz", nil)
		if reqErr == nil {
			if resp, doErr := client.Do(req); doErr == nil {
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				lastBody = string(body)
				var doc struct {
					Catalog        string `json:"catalog"`
					CodexReadiness struct {
						Ready bool `json:"ready"`
					} `json:"codexReadiness"`
				}
				if json.Unmarshal(body, &doc) == nil && doc.Catalog == "proxy" && (!wantCodexReady || doc.CodexReadiness.Ready) {
					return
				}
			}
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("timed out waiting for /healthz (wantCodexReady=%t): last=%q", wantCodexReady, lastBody)
		}
		if err := ensureTPauseFor(t.Context(), 50*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
}

// TestEnsureParallelHealthyReapsStaleOrphanWhileStreamSurvives verifies concurrent quiet ensure calls reap a real
// owned stale-version orphan worker while keeping the live supervisor, current worker birth, and active SSE stream intact.
func TestEnsureParallelHealthyReapsStaleOrphanWhileStreamSurvives(t *testing.T) {
	var holdStream atomic.Bool
	streamStarted := make(chan struct{}, 2)
	streamRelease := make(chan struct{})
	var releaseOnce sync.Once
	releaseSSE := func() { releaseOnce.Do(func() { close(streamRelease) }) }

	// We need upstreamURL before ensureTNewE2EFixture finalizes overrides, so allocate an upstream first on a temp dir.
	upstreamRoot, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	upEnv := gatewaytest.NewEnv(upstreamRoot, nil, nil, nil)
	upstreamURL := upEnv.StartUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"data":[{"id":"gpt-6-astra"}]}`)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_held\",\"type\":\"message\",\"model\":\"gpt-6-astra\",\"usage\":{\"input_tokens\":10}}}\n\n")
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		if holdStream.Load() {
			select {
			case streamStarted <- struct{}{}:
			default:
			}
			<-streamRelease
		}
		_, _ = io.WriteString(w, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
	}))

	f := ensureTNewE2EFixture(t, "1.0.0", "0.2.0", map[string]string{
		"ENSURE_TEST_UPSTREAM_URL": upstreamURL,
	})
	// Register Stop before releaseSSE so LIFO cleanup releases any held SSE request before draining the supervisor.
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = f.gateway("1.0.0", io.Discard, true).Stop(stopCtx)
	})
	t.Cleanup(releaseSSE)

	// Launch stale 0.9.0 orphan worker from a real parent that immediately exits.
	reportR, reportW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	parentCmd := exec.CommandContext(t.Context(), f.exeBin, "orphan-parent", f.stateDir, f.exeBin, "0.9.0")
	parentCmd.Env = f.environ()
	parentCmd.ExtraFiles = []*os.File{reportW}
	var parentErr bytes.Buffer
	parentCmd.Stderr = &parentErr
	if err := parentCmd.Start(); err != nil {
		_ = errors.Join(reportR.Close(), reportW.Close())
		t.Fatal(err)
	}
	_ = reportW.Close()
	_ = reportR.SetReadDeadline(time.Now().Add(10 * time.Second))
	line, readErr := bufio.NewReader(reportR).ReadString('\n')
	_ = reportR.Close()
	if waitErr := parentCmd.Wait(); waitErr != nil || readErr != nil {
		t.Fatalf("orphan-parent failed (readErr=%v waitErr=%v stderr=%q)", readErr, waitErr, parentErr.String())
	}
	fields := strings.Fields(line)
	if len(fields) != 3 {
		t.Fatalf("orphan-parent output = %q", line)
	}
	orphanPID, err := strconv.Atoi(fields[0])
	if err != nil {
		t.Fatal(err)
	}
	parentPID, err := strconv.Atoi(fields[2])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(orphanPID, syscall.SIGKILL) })
	ensureTAwaitProcessGone(t, parentPID, 5*time.Second)

	// Start healthy 1.0.0 supervisor + worker + proxy.
	startCtx, cancelStart := context.WithTimeout(t.Context(), ensureTStartLimit)
	defer cancelStart()
	start := f.startInitial(t, startCtx, "1.0.0")
	supPID := f.awaitFirstPID(t, start, "guardian.pid", 0)
	workerPID := f.awaitFirstPID(t, start, "shim.pid", 0)

	streamClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	defer streamClient.CloseIdleConnections()

	// Wait until the worker publishes catalog=="proxy" so claude-gpt-6-astra[1m] routes to our proxy/upstream.
	ensureTAwaitHealth(t, f.shimPort, false, 10*time.Second)

	doMessage := func() (int, string, error) {
		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://127.0.0.1:"+f.shimPort+"/v1/messages", strings.NewReader(`{"model":"claude-gpt-6-astra[1m]","max_tokens":16,"stream":true,"messages":[{"role":"user","content":"hello"}]}`))
		if reqErr != nil {
			return 0, "", reqErr
		}
		resp, doErr := streamClient.Do(req)
		if doErr != nil {
			return 0, "", doErr
		}
		defer func() { _ = resp.Body.Close() }()
		body, rErr := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body), rErr
	}

	holdStream.Store(true)
	type streamRes struct {
		status int
		body   string
		err    error
	}
	streamCh := make(chan streamRes, 1)
	go func() {
		st, b, sErr := doMessage()
		streamCh <- streamRes{st, b, sErr}
	}()
	select {
	case <-streamStarted:
	case sr := <-streamCh:
		t.Fatalf("SSE stream completed before Ensure ran: status=%d err=%v body=%q", sr.status, sr.err, sr.body)
	case <-time.After(10 * time.Second):
		releaseSSE()
		t.Fatal("timed out waiting for SSE stream to open")
	}

	// Run 5 parallel quiet ensures while the SSE stream stays held.
	const workers = 5
	var wg sync.WaitGroup
	codes := make([]int, workers)
	errs := make([]string, workers)
	for i := range workers {
		wg.Go(func() {
			var oBuf, eBuf, lBuf bytes.Buffer
			call := f.call(&oBuf, &eBuf, &lBuf)
			codes[i] = ensure.Run(ensure.WithLifecycle(t.Context(), f.lifecycle("1.0.0")), call, true)
			errs[i] = eBuf.String()
		})
	}
	wg.Wait()
	for i := range workers {
		if codes[i] != 0 {
			releaseSSE()
			t.Fatalf("parallel ensure #%d exited %d: stderr=%q", i, codes[i], errs[i])
		}
	}

	ensureTAwaitProcessGone(t, orphanPID, 5*time.Second)

	releaseSSE()
	holdStream.Store(false)
	sr := <-streamCh
	if sr.err != nil || sr.status != http.StatusOK || !strings.Contains(sr.body, "event: message_start") || !strings.Contains(sr.body, "event: message_stop") {
		t.Fatalf("held SSE stream mismatch: status=%d err=%v body=%q", sr.status, sr.err, sr.body)
	}

	gotSup := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "guardian.pid"), 0, 2*time.Second)
	gotWorker := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "shim.pid"), 0, 2*time.Second)
	if gotSup != supPID || gotWorker != workerPID {
		t.Errorf("supervisor/worker changed across parallel ensures: got (%d,%d), want (%d,%d)", gotSup, gotWorker, supPID, workerPID)
	}
	births, readBirthsErr := (workerproc.Births{Root: f.stateDir}).Read(t.Context())
	if readBirthsErr != nil {
		t.Fatalf("Births.Read: %v", readBirthsErr)
	}
	var sawOrphan, sawWorker bool
	for _, b := range births {
		if b.Err != nil {
			continue
		}
		if b.Birth.PID == orphanPID {
			sawOrphan = true
		}
		if b.Birth.PID == workerPID {
			sawWorker = true
		}
	}
	if sawOrphan || !sawWorker {
		t.Errorf("birth directory mismatch after sweep: sawOrphan=%t (want false), sawWorker=%t (want true)", sawOrphan, sawWorker)
	}
	if _, statErr := os.Stat(filepath.Join(f.stateDir, "shim-supervisor-failure.txt")); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("unexpected shim-supervisor-failure.txt: err=%v", statErr)
	}
	if st, _, msgErr := doMessage(); msgErr != nil || st != http.StatusOK {
		t.Errorf("follow-up POST /v1/messages = (%d, %v), want (200, nil)", st, msgErr)
	}
}

// TestEnsureSiblingRetiresDeadRecordsWithoutDeletingReplacement verifies ensure retires dead PID records when
// upgrading an older sibling supervisor, and subsequent doctor runs preserve live replacement records without stale warnings.
func TestEnsureSiblingRetiresDeadRecordsWithoutDeletingReplacement(t *testing.T) {
	f := ensureTNewE2EFixture(t, "0.9.0", "0.2.0", nil)
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = f.gateway("1.0.0", io.Discard, true).Stop(stopCtx)
	})

	startCtx, cancelStart := context.WithTimeout(t.Context(), ensureTStartLimit)
	defer cancelStart()
	start := f.startInitial(t, startCtx, "0.9.0")
	oldSupPID := f.awaitFirstPID(t, start, "guardian.pid", 0)
	_ = f.awaitFirstPID(t, start, "shim.pid", 0)
	_ = f.awaitFirstPID(t, start, "proxy.pid", 0)
	ensureTAwaitFileText(t, filepath.Join(f.stateDir, "proxy-serving-version.txt"), "0.2.0", 15*time.Second)
	ensureTAwaitHealth(t, f.shimPort, true, 25*time.Second)

	// Write confirmed-dead PIDs into decimal mirror files before running the newer ensure.
	deadGuardian := ensureTSpawnDeadPID(t, f)
	deadWorker := ensureTSpawnDeadPID(t, f)
	deadProxy := ensureTSpawnDeadPID(t, f)
	setupCliTWriteFile(t, filepath.Join(f.stateDir, "guardian.pid"), strconv.Itoa(deadGuardian)+"\n", 0o600)
	setupCliTWriteFile(t, filepath.Join(f.stateDir, "shim.pid"), strconv.Itoa(deadWorker)+"\n", 0o600)
	setupCliTWriteFile(t, filepath.Join(f.stateDir, "proxy.pid"), strconv.Itoa(deadProxy)+"\n", 0o600)

	f.env["ENSURE_TEST_SHIM_VERSION"] = "1.0.0"
	var ensOut, ensErr, ensLog bytes.Buffer
	ensCode := ensure.Run(ensure.WithLifecycle(t.Context(), f.lifecycle("1.0.0")), f.call(&ensOut, &ensErr, &ensLog), true)
	if diff := gocmp.Diff(0, ensCode); diff != "" {
		t.Fatalf("ensure upgrade exit code (-want +got):\n%s; out=%q stderr=%q log=%q\nguardian.log:\n%s",
			diff, ensOut.String(), ensErr.String(), ensLog.String(), ensureTReadGuardianLog(f.stateDir))
	}
	if strings.Contains(ensOut.String(), "could not start") {
		t.Fatalf("ensure upgrade quiet output reported failure:\nout=%s\nerr=%s\nlog=%s\nguardian.log:\n%s",
			ensOut.String(), ensErr.String(), ensLog.String(), ensureTReadGuardianLog(f.stateDir))
	}

	ensureTAwaitProcessGone(t, oldSupPID, 5*time.Second)
	repSupPID := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "guardian.pid"), deadGuardian, 10*time.Second)
	repWorkerPID := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "shim.pid"), deadWorker, 10*time.Second)
	repProxyPID := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "proxy.pid"), deadProxy, 10*time.Second)
	if repSupPID == oldSupPID {
		t.Fatalf("replacement guardian PID remained at older PID %d", oldSupPID)
	}

	// Simulate an externally rewritten worker record command while worker PID stays live, then verify doctor preserves it.
	setupCliTWriteFile(t, filepath.Join(f.stateDir, "shim.pid.json"), fmt.Sprintf(`{"pid":%d,"command":"replaced worker"}`+"\n", repWorkerPID), 0o600)
	ensureTAwaitHealth(t, f.shimPort, true, 25*time.Second)

	var docOut, docErr, docLog bytes.Buffer
	docCode := cliDoctor.Run(t.Context(), f.call(&docOut, &docErr, &docLog))
	if diff := gocmp.Diff(0, docCode); diff != "" {
		t.Fatalf("doctor exit code (-want +got):\n%s\nlog:\n%s\nstderr:\n%s", diff, docLog.String(), docErr.String())
	}
	for _, stream := range []string{ensErr.String(), docErr.String(), docLog.String()} {
		if strings.Contains(stream, "model-gateway: stale pid file") {
			t.Errorf("live replacement records produced stale pid file warning:\n%s", stream)
		}
	}
	if got := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "shim.pid"), 0, time.Second); got != repWorkerPID {
		t.Errorf("doctor altered shim.pid: got %d, want %d", got, repWorkerPID)
	}
	if got := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "proxy.pid"), 0, time.Second); got != repProxyPID {
		t.Errorf("doctor altered proxy.pid: got %d, want %d", got, repProxyPID)
	}
}

// TestEnsureVersionChangeRestartReplacementProxy verifies that a proxy-serving-version mismatch keeps the live
// supervisor running, stops only the outdated proxy so the supervisor spawns a replacement proxy underneath itself,
// updates proxy-serving-version.txt, and preserves those assertions when initial proxy readiness is delayed.
func TestEnsureVersionChangeRestartReplacementProxy(t *testing.T) {
	tests := map[string]struct {
		delayMS int
	}{
		"success: version-change restart leaves replacement proxy under live supervisor": {
			delayMS: 0,
		},
		"success: version-change restart preserves assertions after delayed initial proxy readiness": {
			delayMS: 350,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			extra := map[string]string{}
			var delayFlag string
			if tt.delayMS > 0 {
				root, err := filepath.EvalSymlinks(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				delayFlag = filepath.Join(root, "proxy-delay-once.flag")
				setupCliTWriteFile(t, delayFlag, "delay\n", 0o600)
				extra["ENSURE_TEST_PROXY_DELAY_MS"] = strconv.Itoa(tt.delayMS)
				extra["ENSURE_TEST_PROXY_DELAY_FLAG"] = delayFlag
			}
			f := ensureTNewE2EFixture(t, "1.0.0", "0.2.0", extra)
			t.Cleanup(func() {
				stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_, _ = f.gateway("1.0.0", io.Discard, true).Stop(stopCtx)
			})

			startCtx, cancelStart := context.WithTimeout(t.Context(), ensureTStartLimit)
			defer cancelStart()
			start := f.startInitial(t, startCtx, "1.0.0")
			origSupPID := f.awaitFirstPID(t, start, "guardian.pid", 0)
			origProxyPID := f.awaitFirstPID(t, start, "proxy.pid", 0)
			if delayFlag != "" {
				ensureTAwaitFileAbsent(t, delayFlag, 10*time.Second)
			}
			ensureTAwaitFileText(t, filepath.Join(f.stateDir, "proxy-serving-version.txt"), "0.2.0", 15*time.Second)
			ensureTAwaitHealth(t, f.shimPort, true, 25*time.Second)

			// Force a serving-version mismatch against the on-disk proxy's 0.2.0.
			setupCliTWriteFile(t, filepath.Join(f.stateDir, "proxy-serving-version.txt"), "0.0.0\n", 0o600)

			var ensOut, ensErr, ensLog bytes.Buffer
			ensCode := ensure.Run(ensure.WithLifecycle(t.Context(), f.lifecycle("1.0.0")), f.call(&ensOut, &ensErr, &ensLog), true)
			if diff := gocmp.Diff(0, ensCode); diff != "" {
				t.Fatalf("ensure restart exit code (-want +got):\n%s; out=%q stderr=%q log=%q\nguardian.log:\n%s",
					diff, ensOut.String(), ensErr.String(), ensLog.String(), ensureTReadGuardianLog(f.stateDir))
			}
			if strings.Contains(ensOut.String(), "could not start") {
				t.Fatalf("ensure restart quiet output reported failure:\nout=%s\nerr=%s\nlog=%s\nguardian.log:\n%s",
					ensOut.String(), ensErr.String(), ensLog.String(), ensureTReadGuardianLog(f.stateDir))
			}

			newProxyPID := ensureTAwaitPIDFile(t, filepath.Join(f.stateDir, "proxy.pid"), origProxyPID, 10*time.Second)
			ensureTAwaitFileText(t, filepath.Join(f.stateDir, "proxy-serving-version.txt"), "0.2.0", 10*time.Second)

			rawSupPID, err := os.ReadFile(filepath.Join(f.stateDir, "guardian.pid"))
			if err != nil {
				t.Fatalf("read guardian.pid: %v", err)
			}
			gotSupPID, err := strconv.Atoi(strings.TrimSpace(string(rawSupPID)))
			if err != nil {
				t.Fatalf("parse guardian.pid %q: %v", string(rawSupPID), err)
			}
			if diff := gocmp.Diff(origSupPID, gotSupPID); diff != "" {
				t.Fatalf("guardian.pid changed across proxy version-change restart (-want +got):\n%s", diff)
			}

			table, err := procinfo.New(nil).Table(t.Context())
			if err != nil {
				t.Fatalf("procinfo.Table: %v", err)
			}
			if !ensureTIsDescendant(table, newProxyPID, origSupPID) {
				t.Errorf("replacement proxy %d is not a descendant of live supervisor %d", newProxyPID, origSupPID)
			}

			stopCtx, cancelStop := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancelStop()
			if stopText, stopErr := f.gateway("1.0.0", io.Discard, true).Stop(stopCtx); stopErr != nil || stopText != "" {
				t.Fatalf("Stop failed: text=%q err=%v", stopText, stopErr)
			}
			ensureTAwaitProcessGone(t, origSupPID, 5*time.Second)
			ensureTAwaitProcessGone(t, newProxyPID, 5*time.Second)
		})
	}
}

// TestEnsureStartupPortClaims checks both shared locks while the fixtures may still need to rebind.
func TestEnsureStartupPortClaims(t *testing.T) {
	t.Run("success: distinct shared claims survive until fixture cleanup", func(t *testing.T) {
		f := ensureTNewE2EFixture(t, "1.0.0", "0.2.0", nil)
		check := func() {
			t.Helper()
			for key, text := range map[string]string{"CODEX_GATEWAY_PORT": f.shimPort, "CODEX_GATEWAY_PROXY_PORT": f.proxyPort} {
				if value, ok := f.lookup(key); !ok || value != text {
					t.Errorf("%s = %q (set=%t), want allocated default %q", key, value, ok, text)
				}
				port, err := strconv.Atoi(text)
				if err != nil || port < gatewaytest.PortBlockFirst || port > gatewaytest.PortBlockLast {
					t.Errorf("allocated port %q not in shared block: %v", text, err)
					continue
				}
				held, err := gatewaytest.PortLockHeld(os.TempDir(), port)
				if diff := gocmp.Diff(true, held); err != nil || diff != "" {
					t.Errorf("shared lock for port %d (-want +got):\n%s; err=%v", port, diff, err)
				}
			}
			if f.shimPort == f.proxyPort {
				t.Errorf("public and proxy claims reused port %s", f.shimPort)
			}
			if value, ok := f.lookup("CODEX_GATEWAY_WORKER_PORT"); !ok || value != "" {
				t.Errorf("worker port = %q (set=%t), want an empty default", value, ok)
			}
		}
		t.Cleanup(check)
		check()
	})
}

// TestEnsureFirstPIDObservation checks eligibility and cancellation without racing a real clock or writer.
func TestEnsureFirstPIDObservation(t *testing.T) {
	opened := unix.Stat_t{Mode: unix.S_IFREG, Size: 1, Nlink: 1}
	changed := opened
	changed.Size = 2 // The previously sized read returned only the positive prefix of the replacement.
	tests := map[string]struct {
		final      unix.Stat_t
		late       bool
		cancel     bool
		wantPID    int
		wantStatus string
		wantErr    error
	}{
		"success: stable complete positive decimal": {final: opened, wantPID: 7, wantStatus: "accepted"},
		"error: changed positive prefix is not eligible": {
			final: changed, wantStatus: "changing during read; positive decimal in ineligible snapshot",
		},
		"error: cancellation remains the cause when the read also finishes late": {
			final: opened, late: true, cancel: true, wantStatus: "accepted", wantErr: context.Canceled,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			entry := time.Now()
			w := ensureTFirstWait{entry: entry, cutoff: entry.Add(ensureTMirrorWait)}
			snapshot := ensureTFinishStartupFile([]byte("7"), false, opened, tt.final, nil)
			obs := ensureTObservePID(snapshot, 0)
			obs.at = entry
			if tt.late {
				obs.at = w.cutoff.Add(time.Nanosecond)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tt.cancel {
				cancel()
			}
			pid, err := w.complete(ctx, obs)
			if diff := gocmp.Diff(tt.wantPID, pid); diff != "" || !errors.Is(err, tt.wantErr) {
				t.Errorf("publication PID (-want +got):\n%s; error=%v want=%v", diff, err, tt.wantErr)
			}
			if diff := gocmp.Diff(tt.wantStatus, obs.status); diff != "" {
				t.Errorf("snapshot status (-want +got):\n%s", diff)
			}
			if tt.late && (w.late != obs || !w.last.at.IsZero()) {
				t.Error("late candidate must be attached as evidence, not an eligible read")
			}
		})
	}
}

func ensureTPrivateStartupState(t *testing.T) string {
	t.Helper()
	state := filepath.Join(t.TempDir(), "state")
	if err := os.Mkdir(state, 0o700); err != nil {
		t.Fatal(err)
	}
	// Apply the exact mode even when the process umask masks owner permissions.
	if err := os.Chmod(state, 0o700); err != nil {
		t.Fatal(err)
	}
	return state
}

// TestEnsureStartupSnapshot uses private files to check the pinned directory and the read bound.
func TestEnsureStartupSnapshot(t *testing.T) {
	const name = "proxy.pid"
	t.Run("success: state path replacement does not redirect diagnostics", func(t *testing.T) {
		parent := t.TempDir()
		state := filepath.Join(parent, "state")
		decoy := t.TempDir()
		setupCliTWriteFile(t, filepath.Join(state, name), "29", 0o600)
		setupCliTWriteFile(t, filepath.Join(decoy, name), "91", 0o600)
		f := ensureTE2EFixture{root: state, stateDir: state, startupDir: ensureTOpenStartupDir(t, state)}
		if err := os.Rename(state, filepath.Join(parent, "old-state")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(decoy, state); err != nil {
			t.Fatal(err)
		}
		got := f.observeStartupPID(name, 0)
		if diff := gocmp.Diff(29, got.pid); diff != "" || got.status != "accepted" {
			t.Errorf("anchored PID (-want +got):\n%s; status=%s", diff, got.status)
		}
	})
	tests := map[string]struct {
		contents string
		link     func(string, string) error
		want     string
	}{
		"error: oversized positive decimal is not an eligible snapshot": {
			contents: strings.Repeat(" ", ensureTSnapshotLimit) + "7", want: "oversized (not read)",
		},
		"error: symbolic mirror is not fixture evidence":        {link: os.Symlink, want: "refused nonregular or non-fixture file"},
		"error: multiply-linked mirror is not fixture evidence": {link: os.Link, want: "refused nonregular or non-fixture file"},
	}
	for row, tt := range tests {
		t.Run(row, func(t *testing.T) {
			state := ensureTPrivateStartupState(t)
			path := filepath.Join(state, name)
			if tt.link == nil {
				setupCliTWriteFile(t, path, tt.contents, 0o600)
			} else {
				target := filepath.Join(state, "other.pid")
				setupCliTWriteFile(t, target, "77", 0o600)
				if err := tt.link(target, path); err != nil {
					t.Fatal(err)
				}
			}
			f := ensureTE2EFixture{startupDir: ensureTOpenStartupDir(t, state)}
			obs := f.observeStartupPID(name, 0)
			if diff := gocmp.Diff(tt.want, obs.status); diff != "" || obs.pid != 0 {
				t.Errorf("ineligible snapshot status (-want +got):\n%s; PID=%d", diff, obs.pid)
			}
		})
	}
}

// TestEnsureStartupDiagnostic checks failure evidence without starting a child or waiting for a timeout.
func TestEnsureStartupDiagnostic(t *testing.T) {
	const secret = "sensitive-sentinel --private-command"
	tests := map[string]struct {
		mirror  string
		present bool
		last    string
		publish bool
	}{
		"error: missing mirror with authoritative record":                 {last: "missing:"},
		"error: malformed mirror":                                         {mirror: secret, present: true, last: "malformed (raw value omitted)"},
		"error: publication observed at cutoff cannot rescue the verdict": {last: "missing:", publish: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			dir := ensureTPrivateStartupState(t)
			f := ensureTE2EFixture{
				startupDir: ensureTOpenStartupDir(t, dir), shimPort: "21210", proxyPort: "21211",
				env: gatewaytest.Environment{"CODEX_GATEWAY_PORT": "0", "CODEX_GATEWAY_WORKER_PORT": "0", "CODEX_GATEWAY_PROXY_PORT": "21211"},
			}
			write := func(name, data string) { setupCliTWriteFile(t, filepath.Join(dir, name), data, 0o600) }
			if tt.present {
				write("proxy.pid", tt.mirror)
			}
			write("proxy.pid.json", `{"role":"proxy","pid":123,"port":21211,"command":"`+secret+`"}`)
			filler := strings.Repeat(secret+"\n", ensureTSnapshotLimit)
			write("logs/guardian.log", filler+"model-gateway: shim supervisor cannot bind 127.0.0.1:21210: EADDRINUSE; run "+secret+"\n"+secret)
			write("logs/proxy.log", filler+"proxy listen 21211: listen tcp4 127.0.0.1:21211: bind: address already in use\n"+secret)
			write("logs/lifecycle.jsonl", `{"event":"proxy-exit","pid":122,"child":{"pid":123},"exitCode":1,"command":"`+secret+`"}`+"\n")

			entry := time.Now().Add(-ensureTMirrorWait)
			start := ensureTStartup{entry: entry, returned: entry, out: launch.Outcome{OK: true}}
			w := ensureTFirstWait{name: "proxy.pid", entry: entry, cutoff: entry.Add(ensureTMirrorWait)}
			last := f.observeStartupPID(w.name, w.rejectPID)
			last.at = w.entry
			if pid, err := w.complete(t.Context(), last); pid != 0 || err != nil {
				t.Fatalf("before cutoff, unaccepted PID observation gave pid=%d err=%v", pid, err)
			}
			if tt.publish {
				write("proxy.pid", " 123\n")
				late := f.observeStartupPID(w.name, w.rejectPID)
				late.at = w.cutoff
				pid, err := w.complete(t.Context(), late)
				if diff := gocmp.Diff(0, pid); diff != "" || !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("verdict at cutoff (-want +got PID):\n%s; err=%v", diff, err)
				}
			}
			w.decided = w.cutoff
			got := f.startupDiagnostic(t.Name(), start, &w, context.DeadlineExceeded)
			want := []string{
				"phase=first proxy publication after Start OK; read proxy.pid; rejectPID=0; bound=10s; cause=context deadline exceeded",
				"last pre-cutoff read: " + tt.last,
				"proxy.pid.json authoritative snapshot: read; parsed role=proxy pid=123 port=21211",
				"allocated defaults public=21210 proxy=21211; effective configured public=0 worker=0 proxy=21211",
				"logs/guardian.log tail: read; truncated to last 4096 bytes",
				"logs/proxy.log tail: read; truncated to last 4096 bytes",
				"bind 127.0.0.1:21210: EADDRINUSE", "bind 127.0.0.1:21211: EADDRINUSE",
				"trailing partial line omitted", "proxy-exit pid=122 childPID=123 exitCode=1",
			}
			if tt.publish {
				want = append(want, `in-flight read completed at/after cutoff (not eligible): accepted, decimal="123"`,
					`contemporaneous proxy.pid (after cutoff, diagnostic only): accepted, decimal="123"`)
			} else {
				want = append(want, "contemporaneous proxy.pid (after cutoff, diagnostic only): "+tt.last)
			}
			found := make([]string, 0, len(want))
			for _, fact := range want {
				if strings.Contains(got, fact) {
					found = append(found, fact)
				}
			}
			if diff := gocmp.Diff(want, found); diff != "" {
				t.Errorf("diagnostic facts (-want +got):\n%s\nreport:\n%s", diff, got)
			}
			if len(got) > ensureTDiagnosticLimit || strings.Contains(got, "sensitive-sentinel") || strings.Contains(got, "--private-command") {
				t.Errorf("diagnostic violates size or redaction (bytes=%d)", len(got))
			}
		})
	}
}

// TestEnsureStartupDiagnosticProducerEvidence checks actual producer shapes and per-file summary quotas.
func TestEnsureStartupDiagnosticProducerEvidence(t *testing.T) {
	t.Run("error: legacy refusal keeps bounded producer evidence", func(t *testing.T) {
		const secret = "private-payload --command-fragment"
		dir := ensureTPrivateStartupState(t)
		f := ensureTE2EFixture{startupDir: ensureTOpenStartupDir(t, dir)}
		write := func(name, data string) { setupCliTWriteFile(t, filepath.Join(dir, name), data, 0o600) }
		write("guardian.pid.json", `{"pid":120,"role":"supervisor"}`)
		write("shim.pid.json", `{"pid":121,"role":"worker","port":null}`)
		write("proxy.pid.json", `{"pid":123,"role":"proxy","port":0}`)
		// The input fits within the read bound, but its recognized lines expand past the guardian's output quota.
		write("logs/guardian.log", strings.Repeat("launch error: x\n", 220)+
			"model-gateway: could not start the shim worker: "+secret+"\n"+
			"model-gateway: could not publish the worker pid record: "+secret+"\n"+
			"model-gateway: the proxy 123 is no longer this supervisor's child, so it is neither signalled nor waited for: "+secret+"\n")
		write("logs/proxy.log", "proxy missing PORT\n")
		write("logs/lifecycle.jsonl", `{"event":"proxy-recovery-finished","pid":120,"outcome":"starting"}`+"\n"+
			`{"event":"proxy-recovery-finished","pid":120,"outcome":"recovered"}`+"\n"+
			`{"event":"start-recovery-finished","pid":120,"outcome":"failed"}`+"\n"+
			`{"event":"proxy-recovery-finished","pid":120,"outcome":"`+secret+`"}`+"\n")
		entry := time.Now()
		start := ensureTStartup{entry: entry, returned: entry, out: launch.Outcome{
			Reason: "refusing to stop PID 88 on :21210; it is the Node model-gateway of this install, not this gateway; stop it with its own command; left the listener untouched",
		}}
		got := f.startupDiagnostic(t.Name(), start, nil, nil)
		const guardianQuota = 3 << 10
		_, guardianOnward, hasGuardian := strings.Cut(got, "\nlogs/guardian.log tail: ")
		guardian, _, hasProxy := strings.Cut(guardianOnward, "\nlogs/proxy.log tail: ")
		if !hasGuardian || !hasProxy {
			t.Fatal("startup diagnostic is missing the guardian or proxy section boundary")
		}
		if len(guardian) > guardianQuota {
			t.Errorf("guardian tail is %d bytes, want at most %d", len(guardian), guardianQuota)
		}
		want := []string{
			"reason=legacy Node gateway of this install (listener left untouched)",
			"phase=Start pre-launch rejection; cause=none; no first-publication wait reached",
			"guardian.pid.json authoritative snapshot: read; parsed role=supervisor pid=120 port=not recorded",
			"shim.pid.json authoritative snapshot: read; parsed role=worker pid=121 port=not recorded",
			"proxy.pid.json authoritative snapshot: read; parsed role=proxy pid=123 port=0",
			"logs/guardian.log tail: read; older summaries omitted by output quota",
			"worker spawn failed (detail omitted)", "worker record publication failure (detail omitted)", "proxy child identity lost (detail omitted)",
			"logs/proxy.log tail: read\n  proxy missing PORT",
			"proxy-recovery-finished pid=120 outcome=starting", "proxy-recovery-finished pid=120 outcome=recovered",
			"start-recovery-finished pid=120 outcome=failed", "proxy-recovery-finished pid=120\n",
		}
		var found []string
		for _, fact := range want {
			if strings.Contains(got, fact) {
				found = append(found, fact)
			}
		}
		if diff := gocmp.Diff(want, found); diff != "" {
			t.Errorf("diagnostic facts (-want +got):\n%s", diff)
		}
		if len(got) > ensureTDiagnosticLimit || strings.Contains(got, secret) || strings.Contains(got, "stop it with its own command") {
			t.Errorf("diagnostic violates size or redaction (bytes=%d)", len(got))
		}
	})
}

// TestEnsureStartupDiagnosticLogTail checks that only complete log lines reach the summary.
func TestEnsureStartupDiagnosticLogTail(t *testing.T) {
	const (
		partial = "proxy missing PORT"
		whole   = "launch error: omitted payload\n"
		spawn   = "\n  guardian spawn failed (detail omitted)"
	)
	// Put an apparent event at the start of the retained bytes without retaining its actual line start.
	cut := partial + "\n" + strings.Repeat("x", ensureTSnapshotLimit-len(partial)-len(whole)-2) + "\n" + whole
	tests := map[string]struct {
		contents string
		want     string
	}{
		"error: leading fragment after truncation is not a complete line": {
			contents: "outside the retained bytes: " + cut,
			want:     "read; truncated to last 4096 bytes; leading span omitted (line start not observed); 1 unrecognized lines omitted" + spawn,
		},
		"error: trailing fragment after a complete line is omitted": {
			contents: whole + partial,
			want:     "read; trailing partial line omitted" + spawn,
		},
		"error: all-unterminated tail yields no summary": {
			contents: partial,
			want:     "read; trailing partial line omitted; no complete line in retained bytes",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			dir := ensureTPrivateStartupState(t)
			const logPath = "logs/guardian.log"
			setupCliTWriteFile(t, filepath.Join(dir, logPath), tt.contents, 0o600)
			f := ensureTE2EFixture{startupDir: ensureTOpenStartupDir(t, dir)}
			got := ensureTTailSummary(f.readStartupFile(logPath, true), ensureTLogSummary)
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("log tail (-want +got):\n%s", diff)
			}
		})
	}
}

func ensureTReadGuardianLog(stateDir string) string {
	path := filepath.Join(stateDir, "logs", "guardian.log")
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Sprintf("(unreadable %s: %v)", path, err)
	}
	return string(raw)
}

func ensureTIsDescendant(table map[int]procinfo.Identity, childPID, ancestorPID int) bool {
	cur := childPID
	for range len(table) + 1 {
		id, ok := table[cur]
		if !ok || id.ParentPID <= 1 {
			return false
		}
		if id.ParentPID == ancestorPID {
			return true
		}
		cur = id.ParentPID
	}
	return false
}
