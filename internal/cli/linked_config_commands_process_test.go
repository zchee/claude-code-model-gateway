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
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	rand "math/rand/v2"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-model-gateway/internal/cli"
	"github.com/zchee/claude-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/ensure"
	"github.com/zchee/claude-model-gateway/internal/cli/setup"
	"github.com/zchee/claude-model-gateway/internal/cli/version"
	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/readiness"
	"github.com/zchee/claude-model-gateway/internal/release"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
	statuscore "github.com/zchee/claude-model-gateway/internal/status"
)

type configLinkHome struct {
	base, home, config, physical, gateway, project, source string
	env                                                    gatewaytest.Environment
	observeContextErr                                      func()
}

func configLinkAccountHome(t *testing.T, uid string) string {
	t.Helper()
	account, err := user.LookupId(uid)
	if err == nil && account.Name != "" {
		return account.HomeDir
	}
	// The pure-Go os/user fallback can synthesize a nameless account from the environment.
	// Only the account database can distinguish that result from a genuine record with an empty name field.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var cmd *exec.Cmd
	if runtime.GOOS == "linux" {
		cmd = exec.CommandContext(ctx, "/usr/bin/getent", "passwd", uid)
	} else {
		cmd = exec.CommandContext(ctx, "/usr/bin/dscacheutil", "-q", "user", "-a", "uid", uid)
	}
	var stderr bytes.Buffer
	cmd.Env, cmd.Stderr, cmd.WaitDelay = []string{"LC_ALL=C", "PATH=/usr/bin:/bin:/usr/sbin:/sbin"}, &stderr, time.Second
	out, queryErr := cmd.Output()
	if queryErr != nil || stderr.Len() != 0 {
		t.Fatalf("indeterminate: no verified account lookup for effective UID %s: %v", uid, errors.Join(err, queryErr))
	}
	record, ok := strings.CutSuffix(string(out), "\n")
	if !ok || strings.ContainsAny(record, "\r\x00") {
		t.Fatalf("indeterminate: malformed account record for effective UID %s", uid)
	}
	if runtime.GOOS == "linux" {
		fields := strings.Split(record, ":")
		if len(fields) == 7 && fields[2] == uid && !strings.Contains(record, "\n") {
			return fields[5]
		}
	} else {
		fields := make(map[string]string)
		for line := range strings.SplitSeq(strings.TrimSuffix(record, "\n"), "\n") {
			key, value, ok := strings.Cut(line, ": ")
			if _, duplicate := fields[key]; !ok || duplicate {
				t.Fatalf("indeterminate: ambiguous account record for effective UID %s", uid)
			}
			fields[key] = value
		}
		if fields["uid"] == uid {
			return fields["dir"]
		}
	}
	t.Fatalf("indeterminate: no unique account record for effective UID %s", uid)
	return ""
}

func configLinkFixtureBase(t *testing.T) string {
	t.Helper()
	uid := os.Geteuid()
	home := configLinkAccountHome(t, strconv.Itoa(uid))
	if !filepath.IsAbs(home) || filepath.Clean(home) != home || home == "/" {
		t.Fatalf("indeterminate: account home is not a clean absolute directory: %q", home)
	}
	const flags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	fd, err := unix.Open("/", flags, 0)
	if err != nil {
		t.Fatalf("indeterminate: open account home route at /: %v", err)
	}
	defer func() {
		if err := unix.Close(fd); err != nil {
			t.Error(err)
		}
	}()
	validate := func(path string, exactPrivate bool) {
		t.Helper()
		var st unix.Stat_t
		if err := unix.Fstat(fd, &st); err != nil {
			t.Fatalf("indeterminate: inspect fixture directory %s: %v", path, err)
		}
		if st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Mode&0o022 != 0 || (st.Uid != 0 && int(st.Uid) != uid) ||
			(exactPrivate && (int(st.Uid) != uid || st.Mode&0o7777 != 0o700)) {
			t.Fatalf("indeterminate: fixture directory %s has unsuitable UID %d or mode %#o", path, st.Uid, st.Mode)
		}
	}
	step := func(component, path string) {
		t.Helper()
		next, err := unix.Openat(fd, component, flags, 0)
		if err != nil {
			t.Fatalf("indeterminate: open real fixture directory %s: %v", path, err)
		}
		closeErr := unix.Close(fd)
		fd = next
		if closeErr != nil {
			t.Fatalf("indeterminate: close fixture ancestor for %s: %v", path, closeErr)
		}
	}
	path := "/"
	validate(path, false)
	for component := range strings.SplitSeq(strings.TrimPrefix(home, "/"), "/") {
		path = filepath.Join(path, component)
		step(component, path)
		validate(path, false)
	}
	const dedicated = ".model-gateway-test-base"
	if err := unix.Mkdirat(fd, dedicated, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		t.Fatalf("indeterminate: create dedicated fixture base: %v", err)
	}
	path = filepath.Join(path, dedicated)
	step(dedicated, path)
	validate(path, true)

	for range 16 {
		name := "gateway-link-" + strconv.FormatUint(uint64(rand.Uint32()), 10)
		base := filepath.Join(path, name)
		socket := filepath.Join(base, "gateway.sock")
		const socketLimit = len(unix.RawSockaddrUnix{}.Path)
		uuid := strings.Repeat("0", 36)
		lifecycle := filepath.Join(base, "home", ".claude", "claude-model-gateway", "lifecycle.lock.candidate-"+uuid, uuid)
		if len(socket) >= socketLimit || len(lifecycle) >= unix.PathMax {
			t.Fatalf("indeterminate: fixture paths do not fit (socket %d/%d bytes, lifecycle %d/%d bytes, including NUL)", len(socket)+1, socketLimit, len(lifecycle)+1, unix.PathMax)
		}
		if err := unix.Mkdirat(fd, name, 0o700); errors.Is(err, fs.ErrExist) {
			continue
		} else if err != nil {
			t.Fatalf("indeterminate: create private fixture directory %s: %v", base, err)
		}
		t.Cleanup(func() {
			if err := os.RemoveAll(base); err != nil {
				t.Error(err)
			}
		})
		step(name, base)
		validate(base, true)
		return base
	}
	t.Fatal("indeterminate: could not allocate a unique fixture directory")
	return ""
}

func newConfigLinkHome(t *testing.T, linked bool) configLinkHome {
	t.Helper()
	base := configLinkFixtureBase(t)
	f := configLinkHome{base: base, home: filepath.Join(base, "home"), project: filepath.Join(base, "project"), source: filepath.Join(base, "source")}
	f.config = filepath.Join(f.home, ".claude")
	f.physical = f.config
	configLinkMkdir(t, f.home, f.project)
	if linked {
		f.physical = filepath.Join(base, "storage")
		configLinkMkdir(t, f.physical)
		configLinkSymlink(t, "../storage", f.config)
	}
	f.gateway = filepath.Join(f.physical, "model-gateway")
	public, worker, proxy := gatewaytest.ReservePort(t, os.TempDir()), gatewaytest.ReservePort(t, os.TempDir()), gatewaytest.ReservePort(t, os.TempDir())
	f.env = gatewaytest.NewEnv(base, nil, nil, map[string]string{
		"HOME": f.home, "USERPROFILE": f.home, "CLAUDE_CONFIG_DIR": f.config,
		"XDG_CACHE_HOME": filepath.Join(base, "cache"), "XDG_CONFIG_HOME": filepath.Join(base, "config"),
		"TMPDIR": filepath.Join(base, "tmp"), "PATH": filepath.Join(base, "exec"),
		"CLAUDE_CODE_PLUGIN_CACHE_DIR": filepath.Join(base, "plugin-cache"),
		"CODEX_GATEWAY_PORT":           strconv.Itoa(public), "CODEX_GATEWAY_WORKER_PORT": strconv.Itoa(worker),
		"CODEX_GATEWAY_PROXY_PORT": strconv.Itoa(proxy),
	})
	configLinkMkdir(t, f.env["TMPDIR"], f.env["PATH"])
	configLinkWrite(t, f.env["CODEX_GATEWAY_HOSTS_FILE"], "127.0.0.1 localhost\n", 0o600)
	configLinkWrite(t, f.source, "#!/bin/sh\ncase \"$1\" in\nserve-shim|serve-worker)\n  printf '%s\\n' \"$1\" >> "+configLinkQuote(f.serveInvocations())+"\n  exit $?;;\nesac\ncase \"$CONFIG_LINK_FIXTURE_VERSION\" in\n1.2.3) printf '%s\\n' '1.2.3';;\n*) printf '%s\\n' "+configLinkQuote(version.String())+";;\nesac\n", 0o700)
	if f.env["MODEL_GATEWAY_TEST_SANDBOX"] != base || f.env["CODEX_GATEWAY_USAGE_ENDPOINT"] != "0" || public == worker || worker == proxy || proxy == public {
		t.Fatal("indeterminate: sandbox, usage, or port isolation was not retained")
	}
	for _, port := range []int{public, worker, proxy} {
		if port == 80 || port == 18764 || port == 18765 {
			t.Fatalf("indeterminate: reserved production port %d", port)
		}
	}
	for key, value := range f.env {
		if strings.Contains(key, "TOKEN") || strings.Contains(key, "API_KEY") || strings.HasPrefix(key, "OTEL_") {
			t.Fatalf("indeterminate: unexpected credential or exporter key %s", key)
		}
		if filepath.IsAbs(value) {
			rel, err := filepath.Rel(base, value)
			if err != nil || !filepath.IsLocal(rel) {
				t.Fatalf("indeterminate: %s escapes the sandbox: %q", key, value)
			}
		} else if strings.Contains(value, "://") && !strings.HasPrefix(value, "http://127.0.0.1:9") {
			t.Fatalf("indeterminate: non-inert endpoint in %s", key)
		}
	}
	return f
}

func configLinkMkdir(t testing.TB, dirs ...string) {
	t.Helper()
	for _, dir := range dirs {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}
}

func configLinkSymlink(t testing.TB, target, link string) {
	t.Helper()
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("symlink %s -> %s: %v", link, target, err)
	}
}

func configLinkWrite(t testing.TB, path, body string, mode fs.FileMode) {
	t.Helper()
	configLinkMkdir(t, filepath.Dir(path))
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC|syscall.O_NOFOLLOW, mode)
	if err != nil {
		t.Fatalf("open fixture %s: %v", path, err)
	}
	_, writeErr := io.WriteString(file, body)
	if err := errors.Join(writeErr, file.Chmod(mode), file.Close()); err != nil {
		t.Fatalf("write fixture %s: %v", path, err)
	}
}

func configLinkAbsent(t testing.TB, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("lstat %s = %v; want absent", path, err)
	}
}

func configLinkFile(t testing.TB, path string, mode fs.FileMode) string {
	t.Helper()
	entry, err := os.Lstat(path)
	if err != nil || !entry.Mode().IsRegular() || entry.Mode().Perm() != mode {
		t.Fatalf("physical entry %s = %v, %v; want regular mode %04o", path, entry, err, mode)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	got, readErr := io.ReadAll(f)
	if err := errors.Join(readErr, f.Close()); err != nil {
		t.Fatal(err)
	}
	return string(got)
}

func configLinkBytes(t testing.TB, path, want string, mode fs.FileMode) {
	t.Helper()
	if diff := gocmp.Diff(want, configLinkFile(t, path, mode)); diff != "" {
		t.Errorf("%s (-want +got):\n%s", path, diff)
	}
}

func (f configLinkHome) logicalGateway() string { return filepath.Join(f.config, "model-gateway") }
func (f configLinkHome) logicalGoGateway() string {
	return filepath.Join(f.config, "claude-model-gateway")
}

func (f configLinkHome) physicalGoGateway() string {
	return filepath.Join(f.physical, "claude-model-gateway")
}

func (f configLinkHome) userSettings() string { return filepath.Join(f.physical, "settings.json") }

func (f configLinkHome) serveInvocations() string {
	return filepath.Join(f.base, "serve-invocations")
}

func (f configLinkHome) localSettings() string {
	return filepath.Join(f.project, ".claude", "settings.local.json")
}

func (f configLinkHome) publicURL() string { return "http://127.0.0.1:" + f.env["CODEX_GATEWAY_PORT"] }

func (f configLinkHome) process() cli.Process {
	return cli.Process{
		Lookup: func(key string) (string, bool) {
			value, ok := f.env[key]
			return value, ok
		},
		Environ: func() []string {
			list := make([]string, 0, len(f.env))
			for _, key := range slices.Sorted(maps.Keys(f.env)) {
				list = append(list, key+"="+f.env[key])
			}
			return list
		},
		Home:       func() (string, error) { return f.home, nil },
		Cwd:        func() (string, error) { return f.project, nil },
		Executable: func() (string, error) { return f.source, nil },
	}
}

func (f configLinkHome) run(ctx context.Context, args ...string) (int, string, string) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var out, stderr bytes.Buffer
	code := cli.RunProcessContext(ctx, append([]string{"model-gateway"}, args...), strings.NewReader(""), &out, &stderr, f.process())
	return code, out.String(), stderr.String()
}

func (f configLinkHome) runHistoricalMigration(ctx context.Context, args ...string) (int, string, string) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var out, stderr bytes.Buffer
	code := cli.RunHistoricalMigrationForTest(ctx, args, &out, &stderr, f.process())
	return code, out.String(), stderr.String()
}

func (f configLinkHome) call(out, stderr io.Writer) cmdctx.Call {
	p := f.process()
	return cmdctx.Call{
		Paths: paths.New(p.Lookup, p.Home, p.Cwd), Lookup: p.Lookup, Environ: p.Environ,
		Executable: p.Executable, Cwd: p.Cwd, Version: func() string { return "1.2.3" },
		Streams: argscan.Streams{Log: out, Output: out, Error: stderr},
	}
}

func (f configLinkHome) installManifest(t *testing.T) string {
	t.Helper()
	root := filepath.Join(f.base, "plugin")
	configLinkWrite(t, filepath.Join(root, ".claude-plugin", "plugin.json"), fmt.Sprintf("{\"name\":\"model-gateway\",\"version\":%q}\n", version.String()), 0o600)
	f.env["CLAUDE_PLUGIN_ROOT"] = root
	return root
}

func configLinkSuccess(t testing.TB, code int, out, stderr string) {
	t.Helper()
	if code != 0 || stderr != "" {
		t.Fatalf("exit=%d stdout=%q stderr=%q; want exit 0 and no stderr", code, out, stderr)
	}
}

func configLinkLauncher(t testing.TB, path string) {
	t.Helper()
	body := configLinkFile(t, path, 0o600)
	for _, fragment := range []string{"#!/usr/bin/env node\n", "join(__dirname, '..', 'claude-model-gateway', 'bin', 'model-gateway')", "const args = process.argv.slice(2);"} {
		if !strings.Contains(body, fragment) {
			t.Errorf("launcher %s is missing %q:\n%s", path, fragment, body)
		}
	}
	if !strings.HasSuffix(body, "\n") {
		t.Errorf("launcher %s is not LF-terminated", path)
	}
}

func TestSessionStartPublishesActiveCatalogLocation(t *testing.T) {
	tests := map[string]struct{ manifest, override bool }{
		"success: valid manifest advertises the default Go catalog":       {manifest: true},
		"success: valid manifest advertises an independent state catalog": {manifest: true, override: true},
		"success: absent plugin manifest publishes launchers only":        {},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			for topologyName, topology := range configLinkTopologies(true, true) {
				t.Run(topologyName, func(t *testing.T) {
					f := newConfigLinkHome(t, topology.linked)
					state := f.logicalGoGateway()
					if tt.override {
						state = filepath.Join(f.base, "external-state")
						f.env["MODEL_GATEWAY_STATE_DIR"] = state
					}
					stable := filepath.Join(f.physicalGoGateway(), "bin", "model-gateway")
					configLinkWrite(t, stable, "stable canary\n", 0o700)
					var plugin string
					if tt.manifest {
						plugin = f.installManifest(t)
					}
					code, out, stderr := f.run(t.Context(), "hook", "session-start")
					configLinkSuccess(t, code, out, stderr)
					if out != "" {
						t.Errorf("hook stdout=%q; want empty", out)
					}
					launcher, updater := filepath.Join(f.gateway, "model-gateway.js"), filepath.Join(f.gateway, "update.js")
					pair, err := selfinstall.PublisherFiles(selfinstall.Publication{Home: f.home, Version: version.String()})
					if err != nil || len(pair) != 2 {
						t.Fatalf("render compatibility pair: got %d images, %v", len(pair), err)
					}
					for i, path := range []string{launcher, updater} {
						configLinkBytes(t, path, string(pair[i].Data), 0o600)
					}
					entries, err := os.ReadDir(f.gateway)
					if err != nil {
						t.Fatal(err)
					}
					names := make([]string, len(entries))
					for i, entry := range entries {
						names[i] = entry.Name()
					}
					if diff := gocmp.Diff([]string{"model-gateway.js", "update.js"}, names); diff != "" {
						t.Errorf("compatibility directory contents (-want +got):\n%s", diff)
					}
					configLinkLauncher(t, launcher)
					configLinkBytes(t, stable, "stable canary\n", 0o700)
					for _, path := range []string{
						filepath.Join(f.physicalGoGateway(), "model-gateway.js"),
						filepath.Join(f.physicalGoGateway(), "update.js"),
						filepath.Join(f.gateway, "catalog.json"),
						filepath.Join(f.gateway, "bin", "model-gateway"),
					} {
						configLinkAbsent(t, path)
					}
					commandBytes, updateBytes := configLinkFile(t, launcher, 0o600), configLinkFile(t, updater, 0o600)
					if !strings.Contains(updateBytes, "const args = ['setup', '--preserve-wiring'];\n") || !strings.HasSuffix(updateBytes, "\n") {
						t.Errorf("updater does not launch setup with preserved wiring: %q", updateBytes)
					}
					registry := filepath.Join(f.physical, "toolshed", "registry", "model-gateway.json")
					if !tt.manifest {
						configLinkAbsent(t, registry)
						return
					}
					want := fmt.Sprintf("{\n  \"schemaVersion\": 1,\n  \"name\": \"model-gateway\",\n  \"version\": %q,\n  \"root\": %q,\n  \"capabilities\": [\n    \"model-catalog\"\n  ],\n  \"catalog\": {\n    \"path\": %q,\n    \"schemaVersion\": 4\n  }\n}\n", version.String(), plugin, filepath.Join(state, "catalog.json"))
					configLinkBytes(t, registry, want, 0o600)
					code, out, stderr = f.run(t.Context(), "hook", "session-start")
					configLinkSuccess(t, code, out, stderr)
					configLinkBytes(t, registry, want, 0o600)
					const future = "{\"schemaVersion\":9,\"extra\":true}\n"
					configLinkWrite(t, registry, future, 0o600)
					code, out, stderr = f.run(t.Context(), "hook", "session-start")
					configLinkSuccess(t, code, out, stderr)
					configLinkBytes(t, registry, future, 0o600)
					configLinkBytes(t, launcher, commandBytes, 0o600)
					configLinkBytes(t, updater, updateBytes, 0o600)
				})
			}
		})
	}
}

func configLinkTopologies(directOK, linkedOK bool) map[string]struct{ linked bool } {
	outcome := func(ok bool, layout string) string {
		if ok {
			return "success: " + layout + " configuration"
		}
		return "error: " + layout + " configuration"
	}
	return map[string]struct{ linked bool }{outcome(directOK, "direct"): {}, outcome(linkedOK, "linked"): {linked: true}}
}

func TestConfigLinkEnvWiring(t *testing.T) {
	const foreign = "{\"theme\":\"dark\",\"env\":{\"PERSONAL\":\"retain\"}}\n"
	tests := map[string]struct{ args []string }{
		"success: write user settings only":                                     {args: []string{"--write-user"}},
		"success: write project settings without changing user settings":        {args: []string{"--write-project"}},
		"success: reconcile a registered project":                               {args: []string{"--write-user", "--reconcile"}},
		"success: remove installed project entries but retain foreign settings": {args: []string{"--remove"}},
		"success: removal without a target creates no settings or launcher":     {args: []string{"--remove"}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			for topologyName, topology := range configLinkTopologies(true, true) {
				t.Run(topologyName, func(t *testing.T) {
					f := newConfigLinkHome(t, topology.linked)
					configLinkMkdir(t, f.physical)
					launcher := filepath.Join(f.gateway, "model-gateway.js")
					user, project := f.userSettings(), f.localSettings()
					sibling := filepath.Join(f.base, "registered")
					siblingSettings := filepath.Join(sibling, ".claude", "settings.local.json")
					var wantUser, wantProject, wantSibling *string
					switch name {
					case "success: write user settings only":
						configLinkWrite(t, user, foreign, 0o600)
						wantUser = new(f.publicURL())
					case "success: write project settings without changing user settings":
						configLinkWrite(t, user, foreign, 0o600)
						configLinkWrite(t, project, foreign, 0o600)
						wantProject = new(f.publicURL())
					case "success: reconcile a registered project":
						configLinkWrite(t, user, foreign, 0o600)
						configLinkWrite(t, filepath.Join(f.physicalGoGateway(), "wired-projects.json"), fmt.Sprintf("{\"projects\":[%q]}\n", sibling), 0o600)
						configLinkWrite(t, siblingSettings, f.ownedWiredBody(t, "http://api.anthropic.com"), 0o600)
						wantUser, wantSibling = new(f.publicURL()), new("")
					case "success: remove installed project entries but retain foreign settings":
						configLinkWrite(t, project, f.ownedWiredBody(t, f.publicURL()), 0o600)
						wantProject = new("")
					}
					code, out, stderr := f.run(t.Context(), append([]string{"env"}, tt.args...)...)
					configLinkSuccess(t, code, out, stderr)
					for path, want := range map[string]*string{user: wantUser, project: wantProject, siblingSettings: wantSibling} {
						if want != nil {
							configLinkCheckWiring(t, path, *want, filepath.Join(f.logicalGoGateway(), "bin", "model-gateway"))
						} else if path == user && tt.args[0] == "--write-project" {
							configLinkBytes(t, path, foreign, 0o600)
						} else {
							configLinkAbsent(t, path)
						}
					}
					if wantUser == nil && wantProject == nil {
						configLinkAbsent(t, launcher)
					} else {
						configLinkLauncher(t, launcher)
					}
				})
			}
		})
	}
}

func (f configLinkHome) wiredBody() string {
	return fmt.Sprintf("{\"theme\":\"dark\",\"env\":{\"PERSONAL\":\"retain\",\"ANTHROPIC_BASE_URL\":%q}}\n", f.publicURL())
}

func configLinkExpectedEnv(url string) map[string]string {
	return map[string]string{
		"ANTHROPIC_BASE_URL":                         url,
		"CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY": "1",
		"CLAUDE_CODE_DISABLE_NONSTREAMING_FALLBACK":  "1",
		"ENABLE_TOOL_SEARCH":                         "true",
		"CLAUDE_CODE_MAX_OUTPUT_TOKENS":              "64000",
		"PERSONAL":                                   "retain",
		"ANTHROPIC_DEFAULT_OPUS_MODEL":               "claude-opus-5-5[1m]",
		"ANTHROPIC_DEFAULT_SONNET_MODEL":             "claude-sonnet-5-5[1m]",
		"ANTHROPIC_DEFAULT_FABLE_MODEL":              "claude-fable-5-1[1m]",
		"ANTHROPIC_CUSTOM_MODEL_OPTION":              "claude-fable-5-1[1m]",
		"ANTHROPIC_CUSTOM_MODEL_OPTION_NAME":         "Fable",
		"ANTHROPIC_CUSTOM_MODEL_OPTION_DESCRIPTION":  "Fable 5.1 · current Fable, through the gateway",
	}
}

func (f configLinkHome) ownedWiredBody(t *testing.T, url string) string {
	t.Helper()
	env := configLinkExpectedEnv(url)
	env["ANTHROPIC_DEFAULT_SONNET_MODEL"] = "personal-sonnet-choice"
	command := filepath.Join(f.logicalGoGateway(), "bin", "model-gateway")
	hook := map[string]any{"type": "command", "command": command, "args": []string{"readiness-gate"}, "timeout": 35}
	hooks := map[string]any{}
	for _, event := range []string{"SessionStart", "UserPromptSubmit"} {
		hooks[event] = []any{map[string]any{"hooks": []any{hook, map[string]any{"type": "command", "command": "echo preserve-foreign-hook"}}}}
	}
	body, err := json.Marshal(map[string]any{"theme": "dark", "env": env, "hooks": hooks})
	if err != nil {
		t.Fatal(err)
	}
	return string(body) + "\n"
}

func configLinkCheckWiring(t *testing.T, path, url, stable string) {
	t.Helper()
	var settings struct {
		Theme string            `json:"theme"`
		Env   map[string]string `json:"env"`
		Hooks map[string]any    `json:"hooks"`
	}
	if err := json.Unmarshal([]byte(configLinkFile(t, path, 0o600)), &settings); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	wantEnv := configLinkExpectedEnv(url)
	if url == "" {
		wantEnv = map[string]string{"PERSONAL": "retain", "ANTHROPIC_DEFAULT_SONNET_MODEL": "personal-sonnet-choice"}
	}
	if diff := gocmp.Diff(wantEnv, settings.Env); diff != "" {
		t.Errorf("%s environment (-want +got):\n%s", path, diff)
	}
	if settings.Theme != "dark" {
		t.Errorf("foreign theme changed in %s", path)
	}
	for _, event := range []string{"SessionStart", "UserPromptSubmit"} {
		if got := hookMigrateTHasExecHook(settings.Hooks, event, stable); got != (url != "") {
			t.Errorf("%s %s owned hook present=%v, want %v", path, event, got, url != "")
		}
		if url == "" {
			want := []any{map[string]any{"hooks": []any{map[string]any{"type": "command", "command": "echo preserve-foreign-hook"}}}}
			if diff := gocmp.Diff(want, settings.Hooks[event]); diff != "" {
				t.Errorf("%s %s retained foreign hook (-want +got):\n%s", path, event, diff)
			}
		}
	}
}

const configLinkProxy = "#!/bin/sh\n[ \"$1\" = --version ] || exit 2\nprintf '%s\\n' 'claude-code-proxy 1.2.3'\n"

type configLinkObservedContext struct {
	context.Context
	observeErr func()
}

func (c configLinkObservedContext) Err() error {
	c.observeErr()
	return c.Context.Err()
}

func configLinkSetup(t testing.TB, f configLinkHome, preserve bool, staged func(string), started *bool) (int, string, string) {
	t.Helper()
	var out, stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if f.observeContextErr != nil {
		ctx = configLinkObservedContext{Context: ctx, observeErr: f.observeContextErr}
	}
	f.env = maps.Clone(f.env)
	f.env["CONFIG_LINK_FIXTURE_VERSION"] = "1.2.3"
	ctx = setup.WithLifecycle(ctx, setup.Lifecycle{
		StageProxy: func(_ context.Context, _ release.Client, dir, _, _ string) (string, error) {
			leaf := filepath.Join(dir, "claude-code-proxy")
			if err := os.WriteFile(leaf, []byte(configLinkProxy), 0o700); err != nil {
				return "", err
			}
			if staged != nil {
				staged(leaf)
			}
			return leaf, nil
		},
		Start: func(_ context.Context, _ cmdctx.Call, req launch.StartRequest, _ func(string)) (launch.Outcome, error) {
			*started = true
			if req.Operation != "setup" || req.ResumeIntent == preserve {
				return launch.Outcome{}, fmt.Errorf("unexpected setup start request: %+v", req)
			}
			return launch.Outcome{OK: true}, nil
		},
		ReadStatus: func(context.Context, cmdctx.Call) (statuscore.Snapshot, error) {
			return statuscore.Snapshot{Codex: readiness.CodexReadiness{Ready: true, State: "ready", Checks: &readiness.CodexChecks{
				ProxyBinary: true, ProxyModels: true, CodexAuth: true, ShimRunning: true,
			}}}, nil
		},
	})
	code := setup.Run(ctx, f.call(&out, &stderr), preserve)
	return code, out.String(), stderr.String()
}

func TestConfigLinkOfflineSetup(t *testing.T) {
	tests := map[string]struct {
		linked    bool
		proxyLink string
	}{
		"success: direct configuration":                                              {},
		"success: linked configuration":                                              {linked: true},
		"success: linked configuration and proxy leave both links intact":            {linked: true, proxyLink: "executable"},
		"error: linked configuration refuses a dangling proxy without staging":       {linked: true, proxyLink: "dangling"},
		"error: linked configuration refuses a group-writable proxy without staging": {linked: true, proxyLink: "group-writable"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, tt.linked)
			configLinkWrite(t, filepath.Join(f.physicalGoGateway(), "bin", "model-gateway"), "#!/bin/sh\nprintf '%s\\n' '0.9.0'\n", 0o700)
			if tt.proxyLink != "" {
				configLinkSetupWithProxyLink(t, f, tt.proxyLink)
				return
			}
			started, staged := false, false
			code, out, stderr := configLinkSetup(t, f, false, func(string) { staged = true }, &started)
			configLinkSuccess(t, code, out, stderr)
			if !started || !staged {
				t.Errorf("setup did not stage and reach start: stage=%v start=%v", staged, started)
			}
			configLinkBytes(t, filepath.Join(f.physicalGoGateway(), "bin", "model-gateway"), configLinkFile(t, f.source, 0o700), 0o755)
			configLinkBytes(t, filepath.Join(f.physicalGoGateway(), "bin", "claude-code-proxy"), configLinkProxy, 0o755)
			configLinkLauncher(t, filepath.Join(f.gateway, "model-gateway.js"))
		})
	}
}

func configLinkSetupWithProxyLink(t *testing.T, f configLinkHome, kind string) {
	t.Helper()
	target := filepath.Join(f.base, "manual-proxy")
	mode := os.FileMode(0o700)
	if kind == "group-writable" {
		mode = 0o720
	}
	if kind != "dangling" {
		configLinkWrite(t, target, configLinkProxy, mode)
		configLinkWrite(t, f.localSettings(), `{"theme":"dark","env":{"PERSONAL":"retain"}}`+"\n", 0o600)
	}
	bin := filepath.Join(f.physicalGoGateway(), "bin")
	proxy := filepath.Join(bin, "claude-code-proxy")
	configLinkSymlink(t, target, proxy)
	before, err := os.Lstat(proxy)
	if err != nil {
		t.Fatal(err)
	}

	started, staged := false, 0
	code, out, stderr := configLinkSetup(t, f, false, func(string) { staged++ }, &started)
	if staged != 0 {
		t.Errorf("setup staged %d releases for a proxy link; want none", staged)
	}
	if after, err := os.Lstat(proxy); err != nil || !os.SameFile(before, after) {
		t.Errorf("proxy link entry changed: %v, %v", after, err)
	}
	for path, want := range map[string]string{f.config: "../storage", proxy: target} {
		if got, err := os.Readlink(path); err != nil || got != want {
			t.Errorf("link %s = (%q, %v); want %q", path, got, err, want)
		}
	}
	configLinkAbsent(t, filepath.Join(f.physicalGoGateway(), "proxy-serving-version.txt"))
	entries, err := os.ReadDir(bin)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "stage-") || strings.HasPrefix(entry.Name(), "claude-code-proxy.old-") {
			t.Errorf("unexpected proxy stage or backup %q", entry.Name())
		}
	}
	if strings.Contains(out, "model-gateway: installed:") {
		t.Errorf("setup reported a proxy install: %q", out)
	}
	if kind != "executable" {
		logical := filepath.Join(f.logicalGoGateway(), "bin", "claude-code-proxy")
		reason := "not a regular file"
		if kind == "group-writable" {
			reason = "writable by group or others"
			configLinkBytes(t, target, configLinkProxy, mode)
		} else {
			configLinkAbsent(t, target)
		}
		want := fmt.Sprintf("model-gateway: unsafe proxy binary %s: %s\n", logical, reason)
		if code != 1 || started || stderr != want {
			t.Errorf("%s proxy: exit=%d start=%t stderr=%q; want exit 1, no start, and %q", kind, code, started, stderr, want)
		}
		return
	}
	configLinkBytes(t, target, configLinkProxy, mode)
	configLinkSuccess(t, code, out, stderr)
	const prefix = "model-gateway: proxy is a symlink to "
	want := prefix + fmt.Sprintf("%q; leaving it unchanged.", target)
	var lines []string
	for line := range strings.SplitSeq(out, "\n") {
		if strings.HasPrefix(line, prefix) {
			lines = append(lines, line)
		}
	}
	if diff := gocmp.Diff([]string{want}, lines); diff != "" {
		t.Errorf("setup proxy preservation lines (-want +got):\n%s", diff)
	}
	if !started || !strings.Contains(out, "model-gateway: ChatGPT auth: valid\n") {
		t.Errorf("setup did not reach start/status: start=%v stdout=%q", started, out)
	}
	configLinkCheckWiring(t, f.localSettings(), f.publicURL(), filepath.Join(f.logicalGoGateway(), "bin", "model-gateway"))
	configLinkLauncher(t, filepath.Join(f.gateway, "model-gateway.js"))
}

func TestConfigLinkLogin(t *testing.T) {
	tests := map[string]struct {
		args       []string
		wantStdout string
	}{
		"success: linked configuration uses the linked proxy for device sign-in": {
			args:       []string{"login", "--device"},
			wantStdout: "codex\nauth\ndevice\n",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, true)
			target := filepath.Join(f.base, "manual-proxy")
			configLinkWrite(t, target, "#!/bin/sh\nprintf '%s\\n' \"$@\"\nexit 23\n", 0o700)
			bin := filepath.Join(f.physicalGoGateway(), "bin")
			configLinkMkdir(t, bin)
			configLinkSymlink(t, target, filepath.Join(bin, "claude-code-proxy"))

			code, out, stderr := f.run(t.Context(), tt.args...)
			if code != 23 || stderr != "" {
				t.Errorf("login exit=%d stdout=%q stderr=%q; want child status 23 and no stderr", code, out, stderr)
			}
			if diff := gocmp.Diff(tt.wantStdout, out); diff != "" {
				t.Errorf("login sign-in arguments (-want +got):\n%s", diff)
			}
		})
	}
}

func configLinkCopyExecutable(t testing.TB, source, destination string) {
	t.Helper()
	input, err := os.OpenFile(source, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		t.Fatalf("indeterminate: open executable input %q: %v", source, err)
	}
	defer func() {
		if err := input.Close(); err != nil {
			t.Error(err)
		}
	}()
	info, err := input.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("indeterminate: not an executable file %q: %v, %v", source, info, err)
	}
	configLinkMkdir(t, filepath.Dir(destination))
	output, err := os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_WRONLY|syscall.O_NOFOLLOW, 0o700)
	if err != nil {
		t.Fatal(err)
	}
	_, copyErr := io.Copy(output, input)
	if err := errors.Join(copyErr, output.Chmod(0o755), output.Close()); err != nil {
		t.Fatal(err)
	}
}

func configLinkRunNode(t *testing.T, f configLinkHome, js string, args ...string) (string, string, error) {
	t.Helper()
	node, err := exec.LookPath("node")
	if err != nil {
		t.Fatalf("indeterminate: Node is unavailable: %v", err)
	}
	node, err = filepath.EvalSymlinks(node)
	if err != nil || !filepath.IsAbs(node) {
		t.Fatalf("indeterminate: Node is not a resolved executable: %q (%v)", node, err)
	}
	runner := filepath.Join(f.env["PATH"], "node-fixture")
	configLinkCopyExecutable(t, node, runner)
	return configLinkRunFixture(t, f, runner, append([]string{js}, args...)...)
}

func configLinkRunFixture(t *testing.T, f configLinkHome, executable string, args ...string) (string, string, error) {
	t.Helper()
	var out, stderr bytes.Buffer
	cmd := exec.CommandContext(t.Context(), executable, args...)
	cmd.Dir, cmd.Stdout, cmd.Stderr = f.project, &out, &stderr
	err := f.env.RunFixtureWithin(cmd, 20*time.Second)
	if cmd.Process == nil {
		t.Fatalf("indeterminate: sandbox runner refused %s: %v", executable, err)
	}
	return out.String(), stderr.String(), err
}

func configLinkRenderLaunchers(t testing.TB, f configLinkHome) {
	t.Helper()
	images, err := selfinstall.PublisherFiles(selfinstall.Publication{Home: f.home, Version: "1.2.3"})
	if err != nil {
		t.Fatal(err)
	}
	for _, image := range images {
		rel, err := filepath.Rel(f.logicalGateway(), image.Path)
		if err != nil || !filepath.IsLocal(rel) {
			t.Fatalf("launcher renderer named a destination outside gateway state: %s", image.Path)
		}
		configLinkWrite(t, filepath.Join(f.gateway, rel), string(image.Data), image.Mode)
	}
}

func TestConfigLinkUpdater(t *testing.T) {
	for name, topology := range configLinkTopologies(true, true) {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, topology.linked)
			configLinkRenderLaunchers(t, f)
			stable := filepath.Join(f.physicalGoGateway(), "bin", "model-gateway")
			configLinkWrite(t, stable, "#!/bin/sh\ncase \"$1\" in\nversion) printf '%s\\n' '0.9.0';;\nsetup) printf '%s\\n' \"$@\";;\n*) exit 2;;\nesac\n", 0o700)
			// This observation exercises Node and the generated launcher. The offline setup observation below is separate.
			argv, nodeStderr, err := configLinkRunNode(t, f, filepath.Join(f.logicalGateway(), "update.js"), "ignored")
			if err != nil || argv != "setup\n--preserve-wiring\n" || nodeStderr != "" {
				t.Fatalf("updater argv observation: stdout=%q stderr=%q err=%v", argv, nodeStderr, err)
			}
			const user = "{\"theme\":\"dark\",\"env\":{\"USER_KEEP\":\"yes\"}}\n"
			const project = "{\"theme\":\"light\",\"env\":{\"PROJECT_KEEP\":\"yes\"}}\n"
			configLinkWrite(t, f.userSettings(), user, 0o600)
			configLinkWrite(t, f.localSettings(), project, 0o600)
			var started bool
			code, out, stderr := configLinkSetup(t, f, true, nil, &started)
			configLinkSuccess(t, code, out, stderr)
			if !started || !strings.Contains(out, "update leaves wiring as recorded") {
				t.Errorf("separate authenticated setup did not reach its preserve decision: start=%v stdout=%q", started, out)
			}
			configLinkBytes(t, f.userSettings(), user, 0o600)
			configLinkBytes(t, f.localSettings(), project, 0o600)
			configLinkBytes(t, stable, configLinkFile(t, f.source, 0o700), 0o755)
			configLinkBytes(t, filepath.Join(f.physicalGoGateway(), "bin", "claude-code-proxy"), configLinkProxy, 0o755)
			started = false
			code, out, stderr = configLinkSetup(t, f, false, nil, &started)
			configLinkSuccess(t, code, out, stderr)
			projectAfter := configLinkFile(t, f.localSettings(), 0o600)
			if !started || !strings.Contains(projectAfter, strconv.Quote(f.publicURL())) {
				t.Errorf("ordinary authenticated setup control did not wire project: start=%v settings=%q", started, projectAfter)
			}
		})
	}
}

func configLinkInitialize(t *testing.T, f configLinkHome, operation string) (string, string, error) {
	t.Helper()
	data, err := json.Marshal(f.env)
	if err != nil {
		t.Fatal(err)
	}
	configLinkWrite(t, filepath.Join(f.base, "expected-environment.json"), string(data), 0o600)
	cmd, err := f.env.HelperCommand(t, "linked-config-initialize", operation, f.base)
	if err != nil {
		t.Fatalf("indeterminate: prepare registered initializer: %v", err)
	}
	var out, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &stderr
	err = f.env.RunFixtureWithin(cmd, 20*time.Second)
	if cmd.Process == nil {
		t.Fatalf("indeterminate: initializer refused: %v", err)
	}
	return out.String(), stderr.String(), err
}

func configLinkInitializeChild(t testing.TB, args []string) {
	if len(args) != 2 || (args[0] != "fresh-setup" && args[0] != "fresh-ensure") {
		t.Fatalf("unexpected initializer arguments: %q", args)
	}
	operation, base := args[0], args[1]
	if !filepath.IsAbs(base) || filepath.Clean(base) != base || os.Getenv("MODEL_GATEWAY_TEST_SANDBOX") != base {
		t.Fatal("indeterminate: fixture dispatch outside the guarded sandbox")
	}
	var env gatewaytest.Environment
	if err := json.Unmarshal([]byte(configLinkFile(t, filepath.Join(base, "expected-environment.json"), 0o600)), &env); err != nil {
		t.Fatal(err)
	}
	got := make(gatewaytest.Environment)
	for _, entry := range os.Environ() {
		key, value, ok := strings.Cut(entry, "=")
		if !ok {
			t.Fatalf("invalid child environment key %q", key)
		}
		got[key] = value
	}
	if !maps.Equal(env, got) {
		t.Fatalf("indeterminate: child environment differs; expected keys %v, actual keys %v", slices.Sorted(maps.Keys(env)), slices.Sorted(maps.Keys(got)))
	}
	f := configLinkHome{base: base, home: filepath.Join(base, "home"), project: filepath.Join(base, "project"), source: filepath.Join(base, "source"), env: env}
	f.config = filepath.Join(f.home, ".claude")
	f.physical = f.config
	if info, err := os.Lstat(f.config); err == nil && info.Mode()&os.ModeSymlink != 0 {
		f.physical = filepath.Join(base, "storage")
	}
	f.gateway = filepath.Join(f.physical, "model-gateway")
	old := syscall.Umask(0o002)
	defer syscall.Umask(old)
	configLinkFreshChild(t, f, operation)
	if _, err := fmt.Fprintln(os.Stdout, "fixture initialization observed"); err != nil {
		t.Fatal(err)
	}
}

func TestConfigLinkFreshDirectories(t *testing.T) {
	tests := map[string]struct {
		linked    bool
		operation string
	}{
		"success: setup creates private config and state in a fresh home":                    {operation: "fresh-setup"},
		"error: ensure initializes private directories before reporting a missing proxy":     {operation: "fresh-ensure"},
		"success: setup creates private missing state under the accepted configuration link": {linked: true, operation: "fresh-setup"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, tt.linked)
			configLinkAbsent(t, f.physicalGoGateway())
			if !tt.linked {
				configLinkAbsent(t, f.config)
			}
			var before, targetBefore fs.FileInfo
			if tt.linked {
				var err error
				before, err = os.Lstat(f.config)
				if err != nil {
					t.Fatal(err)
				}
				targetBefore, err = os.Lstat(f.physical)
				if err != nil {
					t.Fatal(err)
				}
			}
			out, stderr, err := configLinkInitialize(t, f, tt.operation)
			if err != nil || stderr != "" || !strings.Contains(out, "fixture initialization observed\n") {
				t.Fatalf("fresh initialization child stdout=%q stderr=%q err=%v", out, stderr, err)
			}
			configLinkPrivateDirs(t, f)
			if info, err := os.Lstat(f.gateway); err != nil || !info.IsDir() || info.Mode().Perm() != 0o700 {
				t.Errorf("compatibility directory %s = %v, %v; want a real directory with mode 0700", f.gateway, info, err)
			}
			configLinkLauncher(t, filepath.Join(f.gateway, "model-gateway.js"))
			if tt.linked {
				after, err := os.Lstat(f.config)
				link, readErr := os.Readlink(f.config)
				if err != nil || readErr != nil || !os.SameFile(before, after) || link != "../storage" {
					t.Errorf("configuration link changed: inode=%v target=%q errors=%v, %v", after, link, err, readErr)
				}
				if targetAfter, err := os.Lstat(f.physical); err != nil || !os.SameFile(targetBefore, targetAfter) {
					t.Errorf("accepted physical target changed: inode=%v err=%v", targetAfter, err)
				}
			}
		})
	}
}

func configLinkPrivateDirs(t testing.TB, f configLinkHome) {
	t.Helper()
	for _, dir := range []string{f.physical, f.physicalGoGateway()} {
		if info, err := os.Lstat(dir); err != nil || !info.IsDir() || info.Mode().Perm() != 0o700 {
			t.Errorf("physical directory %s = %v, %v; want a real directory with mode 0700", dir, info, err)
		}
	}
}

func configLinkFreshChild(t testing.TB, f configLinkHome, operation string) {
	t.Helper()
	dirs := [2]string{f.physical, f.physicalGoGateway()}
	var mu sync.Mutex
	var preLock [2]fs.FileInfo
	var lockSeen bool
	f.observeContextErr = func() {
		mu.Lock()
		defer mu.Unlock()
		if lockSeen {
			return
		}
		// Lifecycle acquisition checks ctx.Err before opening its state parent. This
		// observes the initialized directories synchronously, before lock creation.
		_, err := os.Lstat(filepath.Join(f.physicalGoGateway(), "lifecycle.lock"))
		if !errors.Is(err, fs.ErrNotExist) {
			lockSeen = true
			return
		}
		for i, path := range dirs {
			if preLock[i] == nil {
				preLock[i], _ = os.Lstat(path)
			}
		}
	}
	defer func() {
		mu.Lock()
		defer mu.Unlock()
		if !lockSeen {
			t.Error("did not observe the lifecycle lock boundary")
		}
		for i, path := range dirs {
			if preLock[i] == nil {
				t.Errorf("did not observe %s before lifecycle lock creation", path)
				continue
			}
			after, err := os.Lstat(path)
			if err != nil || !os.SameFile(preLock[i], after) || preLock[i].Mode().Perm() != 0o700 {
				t.Errorf("pre-lock %s had wrong mode or changed identity: before=%v after=%v (%v)", path, preLock[i], after, err)
			}
		}
	}()
	if operation == "fresh-setup" {
		var started, staged bool
		code, out, stderr := configLinkSetup(t, f, false, func(string) {
			staged = true
			configLinkPrivateDirs(t, f)
		}, &started)
		configLinkSuccess(t, code, out, stderr)
		if !staged || !started {
			t.Errorf("fresh setup stage=%v start=%v", staged, started)
		}
		return
	}
	configLinkWrite(t, f.localSettings(), f.wiredBody(), 0o600)
	var out, stderr bytes.Buffer
	call := f.call(&out, &stderr)
	p := f.process()
	witness := false
	lookup := func(key string) (string, bool) {
		if !witness {
			if _, err := os.Lstat(filepath.Join(f.physicalGoGateway(), "lifecycle.lock")); err == nil {
				witness = true
				configLinkPrivateDirs(t, f)
				configLinkAbsent(t, filepath.Join(f.gateway, "model-gateway.js"))
			}
		}
		return p.Lookup(key)
	}
	call.Paths, call.Lookup = paths.New(lookup, p.Home, p.Cwd), lookup
	ctx := configLinkObservedContext{Context: t.Context(), observeErr: f.observeContextErr}
	code := ensure.Run(ctx, call, false)
	if !witness || code != 1 || !strings.Contains(stderr.String(), "Codex dispatch refused: claude-code-proxy is missing.") {
		t.Errorf("ensure pre-repair witness=%v exit=%d stdout=%q stderr=%q; want the later missing-proxy result", witness, code, &out, &stderr)
	}
}

func TestConfigLinkUnderWritableState(t *testing.T) {
	f := newConfigLinkHome(t, true)
	const sentinel = "preserve the unsafe directory's original entry\n"
	state := f.physicalGoGateway()
	original := filepath.Join(state, "original")
	configLinkWrite(t, original, sentinel, 0o600)
	configLinkChmod(t, state, 0o770)
	stamp := time.Unix(1, 0)
	if err := os.Chtimes(state, stamp, stamp); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(state)
	if err != nil {
		t.Fatal(err)
	}
	var out, stderr bytes.Buffer
	call := f.call(&out, &stderr)
	p := f.process()
	var observedAtLock bool
	lookup := func(key string) (string, bool) {
		// Eligibility consults the resolver under the lifecycle lock before repair. Witness the lock while it is held.
		if info, err := os.Lstat(filepath.Join(f.physicalGoGateway(), "lifecycle.lock")); err == nil && info.IsDir() {
			observedAtLock = true
		}
		return p.Lookup(key)
	}
	call.Paths, call.Lookup = paths.New(lookup, p.Home, p.Cwd), lookup
	code := ensure.Run(t.Context(), call, false)
	if code != 1 || observedAtLock || out.Len() != 0 || !strings.Contains(stderr.String(), "configuration path is not trusted") {
		t.Errorf("ensure exit=%d lock witnessed before repair=%v stdout=%q stderr=%q; want trust refusal before lifecycle lock", code, observedAtLock, &out, &stderr)
	}
	after, err := os.Stat(state)
	if err != nil || !os.SameFile(before, after) || after.Mode() != before.Mode() || !after.ModTime().Equal(before.ModTime()) {
		t.Errorf("unsafe parent changed during ensure: before=%v after=%v err=%v", before, after, err)
	}
	configLinkBytes(t, original, sentinel, 0o600)
	if entries, err := os.ReadDir(state); err != nil || len(entries) != 1 || entries[0].Name() != "original" {
		t.Errorf("unsafe gateway entries=%v err=%v; want only the original entry", entries, err)
	}
}

func TestConfigLinkEnsureRepairsLauncher(t *testing.T) {
	tests := map[string]struct {
		linked    bool
		proxyLink string
	}{
		"success: direct configuration":                                     {},
		"success: linked configuration":                                     {linked: true},
		"success: linked configuration probes and starts with linked proxy": {linked: true, proxyLink: "executable"},
		"error: linked configuration refuses a group-writable proxy":        {linked: true, proxyLink: "group-writable"},
		"error: linked configuration reports a dangling proxy as missing":   {linked: true, proxyLink: "dangling"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, tt.linked)
			configLinkWrite(t, f.localSettings(), f.wiredBody(), 0o600)
			proxy := filepath.Join(f.physicalGoGateway(), "bin", "claude-code-proxy")
			probe := filepath.Join(f.base, "version-probe")
			if tt.proxyLink != "" {
				target := filepath.Join(f.base, "manual-proxy")
				switch tt.proxyLink {
				case "executable":
					configLinkWrite(t, target, configLinkProxy+"printf '%s\\n' \"$1\" > "+configLinkQuote(probe)+"\n", 0o700)
				case "group-writable":
					configLinkWrite(t, target, configLinkProxy, 0o720)
				}
				configLinkMkdir(t, filepath.Dir(proxy))
				configLinkSymlink(t, target, proxy)
			} else {
				configLinkWrite(t, proxy, configLinkProxy, 0o700)
			}
			var wantStderr string
			switch tt.proxyLink {
			case "group-writable":
				logical := filepath.Join(f.logicalGoGateway(), "bin", "claude-code-proxy")
				wantStderr = fmt.Sprintf("model-gateway: unsafe proxy binary %s\n", logical)
			case "dangling":
				stable := filepath.Join(f.logicalGoGateway(), "bin", "model-gateway")
				wantStderr = fmt.Sprintf("Codex dispatch refused: claude-code-proxy is missing. Run `\"%s\" setup`, then retry. No Anthropic fallback was used.\n", stable)
			}
			var out, stderr bytes.Buffer
			var start, status bool
			var probeCalls, startCalls int
			lc := ensure.Lifecycle{
				Start: func(_ context.Context, _ cmdctx.Call, req launch.StartRequest, _ func(string)) (launch.Outcome, error) {
					startCalls++
					start = req.Operation == "ensure" && !req.ResumeIntent
					if tt.proxyLink == "executable" {
						if got, err := os.ReadFile(probe); err != nil || string(got) != "--version\n" {
							t.Errorf("version probe before start = (%q, %v); want --version", got, err)
						}
					}
					return launch.Outcome{OK: true}, nil
				},
				ReadStatus: func(context.Context, cmdctx.Call) (statuscore.Snapshot, error) {
					status = true
					return statuscore.Snapshot{}, nil
				},
			}
			if wantStderr != "" {
				lc.ProbeVersion = func(context.Context, string, []string) (string, error) {
					probeCalls++
					return "1.2.3", nil
				}
			}
			code := ensure.Run(ensure.WithLifecycle(t.Context(), lc), f.call(&out, &stderr), false)
			if wantStderr != "" {
				if diff := gocmp.Diff(1, code); diff != "" {
					t.Errorf("ensure exit code (-want +got):\n%s; stdout=%q stderr=%q", diff, &out, &stderr)
				}
				if diff := gocmp.Diff(wantStderr, stderr.String()); diff != "" {
					t.Errorf("ensure stderr (-want +got):\n%s", diff)
				}
				if probeCalls != 0 || startCalls != 0 {
					t.Errorf("ensure called probe %d times and start %d times; want neither", probeCalls, startCalls)
				}
				return
			}
			configLinkSuccess(t, code, out.String(), stderr.String())
			if !start || !status {
				t.Errorf("ensure did not reach ready collaborators: start=%v status=%v stdout=%q", start, status, out.String())
			}
			configLinkLauncher(t, filepath.Join(f.gateway, "model-gateway.js"))
		})
	}
}
