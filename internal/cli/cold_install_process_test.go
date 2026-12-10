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

//go:build process && (darwin || linux)

package cli_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	cliSetup "github.com/zchee/claude-model-gateway/internal/cli/setup"
	"github.com/zchee/claude-model-gateway/internal/config"
	"github.com/zchee/claude-model-gateway/internal/install"
	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-model-gateway/internal/ownership"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
	"github.com/zchee/claude-model-gateway/internal/shimstate"
)

const coldInstallTFakeProxySource = `package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	args := os.Args[1:]
	if len(args) == 1 && args[0] == "--version" {
		_, _ = io.WriteString(os.Stdout, "claude-code-proxy 0.2.0\n")
		return
	}
	if len(args) == 3 && args[0] == "codex" && args[1] == "auth" && args[2] == "status" {
		_, _ = io.WriteString(os.Stdout, "account: test@example.com\n")
		return
	}
	if len(args) >= 1 && args[0] == "serve" {
		port := os.Getenv("PORT")
		if port == "" {
			port = "18765"
		}
		var lc net.ListenConfig
		ln, err := lc.Listen(context.Background(), "tcp4", "127.0.0.1:"+port)
		if err != nil {
			_, _ = io.WriteString(os.Stderr, err.Error()+"\n")
			os.Exit(1)
		}
		mux := http.NewServeMux()
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, "{\"ok\":true}\n")
		})
		mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, "{\"ok\":true}\n")
		})
		mux.HandleFunc("/v1/models", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, "{\"object\":\"list\",\"data\":[{\"id\":\"gpt-5.6-sol\",\"object\":\"model\"},{\"id\":\"gpt-5.6-terra\",\"object\":\"model\"},{\"id\":\"gpt-5.6-luna\",\"object\":\"model\"}]}\n")
		})
		srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		stopCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
		defer stop()
		go func() {
			<-stopCtx.Done()
			shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = srv.Shutdown(shutCtx)
		}()
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			_, _ = io.WriteString(os.Stderr, err.Error()+"\n")
			os.Exit(1)
		}
		return
	}
	os.Exit(2)
}
`

func coldInstallTNoNodePATH(t *testing.T, root string) (shPath, binDir string) {
	t.Helper()
	shPath, err := exec.LookPath("sh")
	if err != nil {
		t.Fatalf("resolve sh: %v", err)
	}
	binDir = filepath.Join(root, "no-node-bin")
	if err := os.MkdirAll(binDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(shPath, filepath.Join(binDir, "sh")); err != nil {
		t.Fatal(err)
	}
	if lsofPath, err := exec.LookPath("lsof"); err == nil {
		_ = os.Symlink(lsofPath, filepath.Join(binDir, "lsof"))
	} else if _, statErr := os.Stat("/usr/sbin/lsof"); statErr == nil {
		_ = os.Symlink("/usr/sbin/lsof", filepath.Join(binDir, "lsof"))
	}
	return shPath, binDir
}

func coldInstallTFreePort(t *testing.T) int {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	if err := ln.Close(); err != nil {
		t.Fatalf("close free port: %v", err)
	}
	return port
}

func coldInstallTBuildFakeProxyArchive(t *testing.T, root string) (archiveBytes, checksumBytes []byte, stem string) {
	t.Helper()
	srcDir := filepath.Join(root, "fake-proxy-src")
	if err := os.MkdirAll(srcDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "go.mod"), []byte("module fakeproxy\n\ngo 1.26.0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "main.go"), []byte(coldInstallTFakeProxySource), 0o600); err != nil {
		t.Fatal(err)
	}
	proxyOut := filepath.Join(srcDir, "claude-code-proxy")
	buildCmd := exec.CommandContext(t.Context(), "go", "build", "-o", proxyOut, ".")
	buildCmd.Dir = srcDir
	buildCmd.Env = append(os.Environ(), "GOWORK=off")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build fake proxy: %v\n%s", err, string(out))
	}
	proxyRaw, err := os.ReadFile(proxyOut)
	if err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	hdr := &tar.Header{
		Name: "claude-code-proxy",
		Mode: 0o755,
		Size: int64(len(proxyRaw)),
	}
	if err := tw.WriteHeader(hdr); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(proxyRaw); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}

	archiveBytes = buf.Bytes()
	sum := sha256.Sum256(archiveBytes)
	stem = "claude-code-proxy-" + runtime.GOOS + "-" + runtime.GOARCH
	checksumBytes = []byte(hex.EncodeToString(sum[:]) + "  " + stem + ".tar.gz\n")
	return archiveBytes, checksumBytes, stem
}

func coldInstallTReleaseServer(t *testing.T, archiveBytes, checksumBytes []byte, stem string) *http.Client {
	t.Helper()
	assetTar := stem + ".tar.gz"
	assetSum := stem + ".sha256"
	tarURL := "https://github.com/raine/claude-code-proxy/releases/download/v0.2.0/" + assetTar
	sumURL := "https://github.com/raine/claude-code-proxy/releases/download/v0.2.0/" + assetSum

	type releaseAsset struct {
		Name               string `json:"name"`
		BrowserDownloadURL string `json:"browser_download_url"`
	}
	metaRaw, err := json.Marshal(struct {
		TagName string         `json:"tag_name"`
		Assets  []releaseAsset `json:"assets"`
	}{
		TagName: "v0.2.0",
		Assets: []releaseAsset{
			{Name: assetTar, BrowserDownloadURL: tarURL},
			{Name: assetSum, BrowserDownloadURL: sumURL},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/raine/claude-code-proxy/releases/latest":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(metaRaw)
		case "/raine/claude-code-proxy/releases/download/v0.2.0/" + assetSum:
			_, _ = w.Write(checksumBytes)
		case "/raine/claude-code-proxy/releases/download/v0.2.0/" + assetTar:
			_, _ = w.Write(archiveBytes)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	base, ok := srv.Client().Transport.(*http.Transport)
	if !ok {
		t.Fatal("release TLS server has no *http.Transport")
	}
	transport := base.Clone()
	transport.TLSClientConfig.ServerName = "example.com"
	addr := srv.Listener.Addr().String()
	var dialer net.Dialer
	transport.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return dialer.DialContext(ctx, network, addr)
	}
	return &http.Client{Transport: transport}
}

func coldInstallTWait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func coldInstallTRunCmd(t *testing.T, ctx context.Context, bin string, args []string, dir string, env []string, stdin string) (int, string, string) {
	t.Helper()
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Dir = dir
	cmd.Env = env
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err == nil {
		return 0, stdout.String(), stderr.String()
	}
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
		return exitErr.ExitCode(), stdout.String(), stderr.String()
	}
	t.Fatalf("run %s %v failed: %v\nstderr:\n%s", bin, args, err, stderr.String())
	return 1, stdout.String(), stderr.String()
}

func TestColdInstallPath(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(root, "home")
	project := filepath.Join(root, "project")
	hostsFile := filepath.Join(root, "hosts")
	for _, dir := range []string{home, project} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(hostsFile, []byte("127.0.0.1 localhost\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	shPath, noNodeBin := coldInstallTNoNodePATH(t, root)
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}

	// Step 1: Cold session-start hook before any binary exists emits exact missing-binary guidance.
	hookOut := func() string {
		code, stdout, stderr := coldInstallTRunCmd(
			t, t.Context(),
			shPath, []string{filepath.Join(repoRoot, "plugin", "hooks", "session-start.sh")},
			project,
			[]string{"HOME=" + home, "PATH=" + noNodeBin},
			"",
		)
		if code != 0 {
			t.Fatalf("session-start.sh exited %d, want 0 (stderr=%q)", code, stderr)
		}
		return stdout
	}()
	const wantSessionStartJSON = `{"hookSpecificOutput":{"hookEventName":"SessionStart","additionalContext":"Model Gateway binary is missing. Build claude-model-gateway from a local checkout as the README section Installation and Quick Start shows, then run its setup command through the full path of the binary you built."}}`
	if diff := gocmp.Diff(wantSessionStartJSON, strings.TrimSuffix(hookOut, "\n")); diff != "" {
		t.Fatalf("cold session-start.sh output mismatch (-want +got):\n%s", diff)
	}

	// Step 2: Build real model-gateway binary with release version 0.57.0 and prepare fake release + proxy.
	builtBin := filepath.Join(root, "bin", "model-gateway")
	buildCmd := exec.CommandContext(
		t.Context(),
		"go", "build",
		"-ldflags", "-X github.com/zchee/claude-model-gateway/internal/cli/version.releaseVersion=0.57.0",
		"-o", builtBin,
		filepath.Join("..", ".."),
	)
	buildCmd.Env = os.Environ()
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build model-gateway binary: %v\n%s", err, string(out))
	}

	archiveBytes, checksumBytes, stem := coldInstallTBuildFakeProxyArchive(t, root)
	releaseClient := coldInstallTReleaseServer(t, archiveBytes, checksumBytes, stem)

	publicPort := coldInstallTFreePort(t)
	proxyPort := coldInstallTFreePort(t)
	stateDir := filepath.Join(home, ".claude", "claude-model-gateway")
	stableBin := filepath.Join(stateDir, "bin", "model-gateway")

	envMap := map[string]string{
		"HOME":                     home,
		"PATH":                     noNodeBin,
		"CODEX_GATEWAY_HOSTS_FILE": hostsFile,
		"CODEX_GATEWAY_PORT":       strconv.Itoa(publicPort),
		"CODEX_GATEWAY_PROXY_PORT": strconv.Itoa(proxyPort),
	}
	envList := make([]string, 0, len(envMap))
	for _, k := range slices.Sorted(maps.Keys(envMap)) {
		envList = append(envList, k+"="+envMap[k])
	}
	lookup := func(name string) (string, bool) {
		v, ok := envMap[name]
		return v, ok
	}

	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 15*time.Second)
		defer cancel()
		if _, err := os.Stat(stableBin); err == nil {
			cmd := exec.CommandContext(stopCtx, stableBin, "stop")
			cmd.Dir = project
			cmd.Env = envList
			_ = cmd.Run()
		} else if _, err := os.Stat(builtBin); err == nil {
			cmd := exec.CommandContext(stopCtx, builtBin, "stop")
			cmd.Dir = project
			cmd.Env = envList
			_ = cmd.Run()
		}
	})

	// Step 3: Run setup with TLS release server and real launch.Gateway start.
	var setupLog, setupOut, setupErr bytes.Buffer
	setupCall := cmdctx.Call{
		Paths:      paths.New(lookup, func() (string, error) { return home, nil }, func() (string, error) { return project, nil }),
		Lookup:     lookup,
		Environ:    func() []string { return slices.Clone(envList) },
		Executable: func() (string, error) { return builtBin, nil },
		Version:    func() string { return "0.57.0" },
		Cwd:        func() (string, error) { return project, nil },
		Stdin:      strings.NewReader(""),
		ReadInput:  func(context.Context) ([]byte, error) { return nil, errors.New("setup reads no input") },
		Streams:    argscan.Streams{Log: &setupLog, Output: &setupOut, Error: &setupErr},
	}

	startViaRealBinary := func(ctx context.Context, call cmdctx.Call, req launch.StartRequest, _ func(string)) (launch.Outcome, error) {
		probe := procinfo.New(call.Lookup)
		regPaths, err := call.Paths.PluginRegistryPaths()
		if err != nil {
			return launch.Outcome{}, err
		}
		gw := launch.Gateway{
			StateDir:       stateDir,
			PublicPort:     uint16(publicPort),
			ProxyBinary:    paths.ProxyBinary(stateDir),
			Executable:     stableBin,
			StableCommand:  stableBin,
			Version:        "0.57.0",
			Environ:        slices.Clone(envList),
			DrainTimeoutMS: config.DrainTimeout.Get(call.Lookup),
			Authority: ownership.Authority{
				Records:   ownership.Store{Root: stateDir},
				Processes: probe,
				Probe:     &probe,
				Legacy:    ownership.NodeGateway(filepath.Join(home, ".claude", "model-gateway"), install.RegistryDirectories(regPaths)),
			},
			Lock: lifecycle.Lock{StateDir: stateDir, PID: os.Getpid()},
			Readiness: launch.Readiness{
				Files: lifecycle.Files{StateDir: stateDir},
				Probe: func(pCtx context.Context) bool {
					h := shimstate.FetchHealth(pCtx, uint16(publicPort))
					return h != nil && h.OK
				},
				Alive: probe.Alive,
				Now:   time.Now,
				Wait:  coldInstallTWait,
			},
			Shim: shimstate.Reader{
				Authority:  ownership.Authority{Records: ownership.Store{Root: stateDir}, Processes: probe, Probe: &probe},
				Processes:  probe,
				PublicPort: uint16(publicPort),
				HealthPort: uint16(publicPort),
				Warn:       call.Streams.Error,
			},
			Log:    call.Streams.Log,
			Output: call.Streams.Output,
			Error:  call.Streams.Error,
		}
		return gw.Start(ctx, req)
	}

	setupCtx := cliSetup.WithLifecycle(t.Context(), cliSetup.Lifecycle{
		HTTPClient: releaseClient,
		Start:      startViaRealBinary,
	})
	if code := cliSetup.Run(setupCtx, setupCall, false); code != 0 {
		t.Fatalf("setup failed (code=%d)\nlog:\n%s\nout:\n%s\nerr:\n%s", code, setupLog.String(), setupOut.String(), setupErr.String())
	}

	// Step 4: env --write-project writes exec-form readiness hooks.
	envCode, envOut, envErr := coldInstallTRunCmd(t, t.Context(), stableBin, []string{"env", "--write-project"}, project, envList, "")
	if envCode != 0 {
		t.Fatalf("env --write-project failed (code=%d)\nout:\n%s\nerr:\n%s", envCode, envOut, envErr)
	}
	localSettingsPath := filepath.Join(project, ".claude", "settings.local.json")
	localRaw, err := os.ReadFile(localSettingsPath)
	if err != nil {
		t.Fatalf("read %s: %v", localSettingsPath, err)
	}
	var localObj map[string]any
	if err := json.Unmarshal(localRaw, &localObj); err != nil {
		t.Fatalf("unmarshal %s: %v", localSettingsPath, err)
	}
	hooksObj, _ := localObj["hooks"].(map[string]any)
	if !coldInstallTHasExecHook(hooksObj, "SessionStart", stableBin) || !coldInstallTHasExecHook(hooksObj, "UserPromptSubmit", stableBin) {
		t.Fatalf("expected exec-form hooks for %s in %s:\n%s", stableBin, localSettingsPath, string(localRaw))
	}

	// Step 5: readiness-gate and doctor both pass against live binary + fake proxy.
	hookPayload := fmt.Sprintf(`{"hook_event_name":"SessionStart","cwd":%q}`, project)
	rgCode, rgOut, rgErr := coldInstallTRunCmd(t, t.Context(), stableBin, []string{"readiness-gate"}, project, envList, hookPayload)
	if rgCode != 0 {
		t.Fatalf("readiness-gate failed (code=%d)\nout:\n%s\nerr:\n%s", rgCode, rgOut, rgErr)
	}

	docCode, docOut, docErr := coldInstallTRunCmd(t, t.Context(), stableBin, []string{"doctor"}, project, envList, "")
	if docCode != 0 {
		t.Fatalf("doctor failed (code=%d)\nout:\n%s\nerr:\n%s", docCode, docOut, docErr)
	}

	// Step 6: Stop running gateway, disable plugin in project settings, and assert readiness-gate exits 0 without starting anything.
	stopCode, stopOut, stopErr := coldInstallTRunCmd(t, t.Context(), stableBin, []string{"stop"}, project, envList, "")
	if stopCode != 0 {
		t.Fatalf("stop failed (code=%d)\nout:\n%s\nerr:\n%s", stopCode, stopOut, stopErr)
	}

	localObj["enabledPlugins"] = map[string]any{
		"model-gateway@claude-model-gateway": false,
	}
	updatedLocal, err := json.Marshal(localObj)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(localSettingsPath, append(updatedLocal, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}

	disCode, disOut, disErr := coldInstallTRunCmd(t, t.Context(), stableBin, []string{"readiness-gate"}, project, envList, hookPayload)
	if disCode != 0 {
		t.Fatalf("disabled readiness-gate failed (code=%d)\nout:\n%s\nerr:\n%s", disCode, disOut, disErr)
	}
	if !strings.Contains(disErr, "Model Gateway recovery is explicitly disabled") {
		t.Errorf("disabled readiness-gate stderr = %q, want disabled notice", disErr)
	}
	for _, recName := range []string{"guardian.pid.json", "proxy.pid.json"} {
		recPath := filepath.Join(stateDir, recName)
		if _, err := os.Lstat(recPath); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("disabled readiness-gate must not leave %s running, stat err=%v", recName, err)
		}
	}
}

func coldInstallTHasExecHook(hooksObj map[string]any, event, command string) bool {
	groups, _ := hooksObj[event].([]any)
	for _, rawGroup := range groups {
		group, _ := rawGroup.(map[string]any)
		items, _ := group["hooks"].([]any)
		for _, rawHook := range items {
			hook, _ := rawHook.(map[string]any)
			cmd, _ := hook["command"].(string)
			args, _ := hook["args"].([]any)
			if cmd == command && len(args) == 1 && args[0] == "readiness-gate" {
				return true
			}
		}
	}
	return false
}
