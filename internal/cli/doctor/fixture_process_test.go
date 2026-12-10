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

package doctor_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/doctor"
	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

const (
	docCliTVersion        = "1.2.3"
	docCliTLegacyURL      = "http://api.anthropic.com"
	docCliTHostsStart     = "# >>> model-gateway RC compatibility >>>"
	docCliTHostsEnd       = "# <<< model-gateway RC compatibility <<<"
	docCliTOldClaudeWarn  = "model-gateway: installed Claude Code predates verified exec-form hook support; upgrade Claude Code."
	docCliTDefaultClaudeV = "2.1.332 (Claude Code)"
)

// docCliTBuffer collects command output across goroutines without racing.
type docCliTBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *docCliTBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *docCliTBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// docCliTEndpoint tracks HTTP requests handled by an isolated loopback listener.
type docCliTEndpoint struct {
	port     string
	mu       sync.Mutex
	requests []string
}

func (e *docCliTEndpoint) handled() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.requests)
}

func (e *docCliTEndpoint) count(methodPath string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, r := range e.requests {
		if r == methodPath {
			n++
		}
	}
	return n
}

func docCliTStartListener(t *testing.T, env gatewaytest.Environment, handler http.Handler) *docCliTEndpoint {
	t.Helper()
	e := new(docCliTEndpoint)
	base := env.StartUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		e.mu.Lock()
		e.requests = append(e.requests, r.Method+" "+r.URL.Path)
		e.mu.Unlock()
		handler.ServeHTTP(w, r)
	}))
	u, err := url.Parse(base)
	if err != nil {
		t.Fatalf("parse listener URL %q: %v", base, err)
	}
	_, port, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatalf("split listener host/port %q: %v", base, err)
	}
	e.port = port
	return e
}

func docCliTJSONHandler(routes map[string]struct {
	status int
	body   string
},
) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entry, ok := routes[r.Method+" "+r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		status := entry.status
		if status == 0 {
			status = http.StatusOK
		}
		if entry.body != "" {
			w.Header().Set("Content-Type", "application/json")
		}
		w.WriteHeader(status)
		if entry.body != "" {
			_, _ = io.WriteString(w, entry.body)
		}
	})
}

type docCliTOptions struct {
	stateDirOverride    bool
	omitHosts           bool
	hostsIsDir          bool
	hostsContent        string
	missingProxyBin     bool
	codexUnauth         bool
	googleAIAuthExit    int
	missingClaudeBin    bool
	claudeVersion       string
	claudeVersionExit   int
	pickerMismatch      bool
	pickerUnverified    bool
	listingHealthBody   string
	listingModelsStatus int
	listingModelsBody   string
	proxyModelsBody     string
	jsonMode            bool
}

type docCliTFixture struct {
	root        string
	home        string
	project     string
	gatewayHome string
	legacyHome  string
	stateDir    string
	hostsFile   string
	claudeBin   string
	witnessFile string
	env         gatewaytest.Environment
	public      *docCliTEndpoint
	proxy       *docCliTEndpoint
	listing     *docCliTEndpoint
	jsonMode    bool
	log         docCliTBuffer
	output      docCliTBuffer
	errs        docCliTBuffer
}

func docCliTNewFixture(t *testing.T, opts docCliTOptions) *docCliTFixture {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("resolve temp dir: %v", err)
	}
	home := filepath.Join(root, "home")
	project := filepath.Join(root, "project")
	gatewayHome := filepath.Join(home, ".claude", "claude-model-gateway")
	legacyHome := filepath.Join(home, ".claude", "model-gateway")
	stateDir := gatewayHome
	if opts.stateDirOverride {
		stateDir = filepath.Join(root, "state-override")
	}
	for _, dir := range []string{home, project, gatewayHome, legacyHome, stateDir, filepath.Join(home, "bin"), filepath.Join(stateDir, "bin")} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}
	env := gatewaytest.NewEnv(home, nil, nil, nil)
	if opts.stateDirOverride {
		env["MODEL_GATEWAY_STATE_DIR"] = stateDir
	}

	hostsFile := env["CODEX_GATEWAY_HOSTS_FILE"]
	switch {
	case opts.hostsIsDir:
		if err := os.MkdirAll(hostsFile, 0o700); err != nil {
			t.Fatalf("mkdir hosts %s: %v", hostsFile, err)
		}
	case !opts.omitHosts:
		content := opts.hostsContent
		if content == "" {
			content = "127.0.0.1 localhost\n"
		}
		docCliTWriteFile(t, hostsFile, content, 0o600)
	}

	proxyBody := opts.proxyModelsBody
	if proxyBody == "" {
		proxyBody = `{"object":"list","data":[]}`
	}
	healthBody := opts.listingHealthBody
	if healthBody == "" {
		healthBody = fmt.Sprintf(`{"ok":true,"version":%q,"models":12,"proxyRecovery":true}`, docCliTVersion)
	}
	modelsStatus := opts.listingModelsStatus
	if modelsStatus == 0 && opts.listingModelsBody == "" {
		modelsStatus = http.StatusServiceUnavailable
	}

	public := docCliTStartListener(t, env, docCliTJSONHandler(map[string]struct {
		status int
		body   string
	}{
		"GET /healthz": {status: http.StatusOK, body: `{"ok":false,"version":"0.0.1"}`},
	}))
	proxy := docCliTStartListener(t, env, docCliTJSONHandler(map[string]struct {
		status int
		body   string
	}{
		"GET /v1/models": {status: http.StatusOK, body: proxyBody},
	}))
	listing := docCliTStartListener(t, env, docCliTJSONHandler(map[string]struct {
		status int
		body   string
	}{
		"GET /healthz":   {status: http.StatusOK, body: healthBody},
		"GET /v1/models": {status: modelsStatus, body: opts.listingModelsBody},
	}))

	env["CODEX_GATEWAY_PORT"] = public.port
	env["CODEX_GATEWAY_PROXY_PORT"] = proxy.port
	env["CODEX_GATEWAY_WORKER_PORT"] = listing.port

	if !opts.missingProxyBin {
		codexClause := "printf 'Signed in with a ChatGPT account\\n'; exit 0"
		if opts.codexUnauth {
			codexClause = "printf 'Not signed in\\n'; exit 1"
		}
		script := fmt.Sprintf(`#!/bin/sh
case "$1" in
  --version) printf 'claude-code-proxy 1.0.0\n'; exit 0 ;;
  codex) %s ;;
  google-ai) exit %d ;;
esac
exit 0
`, codexClause, opts.googleAIAuthExit)
		docCliTWriteFile(t, filepath.Join(stateDir, "bin", "claude-code-proxy"), script, 0o700)
	}

	claudeBin := filepath.Join(home, "bin", "fake-claude")
	witnessFile := filepath.Join(home, "picker-witness")
	if !opts.missingClaudeBin {
		claudeV := opts.claudeVersion
		if claudeV == "" {
			claudeV = docCliTDefaultClaudeV
		}
		nativeResp := `{"type":"control_response","response":{"response":{"models":[{"value":"opus","displayName":"Opus","resolvedModel":"claude-opus-5-5[1m]"},{"value":"sonnet","displayName":"Sonnet","resolvedModel":"claude-sonnet-5-5[1m]"},{"value":"fable","displayName":"Fable","resolvedModel":"claude-fable-5-1[1m]"}]}}}`
		wiredResp := `{"type":"control_response","response":{"response":{"models":[{"value":"opus","displayName":"Opus","resolvedModel":"claude-opus-5-5[1m]"},{"value":"sonnet","displayName":"Sonnet","resolvedModel":"claude-sonnet-5-5[1m]"},{"value":"fable","displayName":"Fable","resolvedModel":"claude-fable-5-1[1m]"},{"value":"claude-codex-gpt-6.1-sol[1m]","displayName":"GPT-6.1-sol","resolvedModel":"claude-codex-gpt-6.1-sol[1m]"}]}}}`
		if opts.pickerMismatch {
			wiredResp = `{"type":"control_response","response":{"response":{"models":[{"value":"opus","displayName":"Opus","resolvedModel":"claude-opus-4-0[1m]"},{"value":"sonnet","displayName":"Sonnet","resolvedModel":"claude-sonnet-5-5[1m]"},{"value":"fable","displayName":"Fable","resolvedModel":"claude-fable-5-1[1m]"}]}}}`
		}
		pickerBody := fmt.Sprintf(`printf 'ran\n' >> %s
if [ -n "$ANTHROPIC_BASE_URL" ]; then
  printf '%%s\n' %s
else
  printf '%%s\n' %s
fi
exit 0`, docCliTShellQuote(witnessFile), docCliTShellQuote(wiredResp), docCliTShellQuote(nativeResp))
		if opts.pickerUnverified {
			pickerBody = fmt.Sprintf(`printf 'ran\n' >> %s
exit 1`, docCliTShellQuote(witnessFile))
		}
		claudeScript := fmt.Sprintf(`#!/bin/sh
case "$1" in
  --version) printf '%%s\n' %s; exit %d ;;
esac
%s
`, docCliTShellQuote(claudeV), opts.claudeVersionExit, pickerBody)
		docCliTWriteFile(t, claudeBin, claudeScript, 0o700)
		env["CODEX_GATEWAY_CLAUDE_BIN"] = claudeBin
	}

	return &docCliTFixture{
		root:        root,
		home:        home,
		project:     project,
		gatewayHome: gatewayHome,
		legacyHome:  legacyHome,
		stateDir:    stateDir,
		hostsFile:   hostsFile,
		claudeBin:   claudeBin,
		witnessFile: witnessFile,
		env:         env,
		public:      public,
		proxy:       proxy,
		listing:     listing,
		jsonMode:    opts.jsonMode,
	}
}

func docCliTShellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\"'\"'") + "'"
}

func (f *docCliTFixture) defaultURL() string {
	return "http://127.0.0.1:" + f.public.port
}

func (f *docCliTFixture) localSettingsPath() string {
	return filepath.Join(f.project, ".claude", "settings.local.json")
}

func (f *docCliTFixture) sharedSettingsPath() string {
	return filepath.Join(f.project, ".claude", "settings.json")
}

func (f *docCliTFixture) userSettingsPath() string {
	return filepath.Join(f.home, ".claude", "settings.json")
}

func (f *docCliTFixture) registryPath() string {
	return filepath.Join(f.stateDir, "wired-projects.json")
}

func (f *docCliTFixture) call() cmdctx.Call {
	lookup := func(name string) (string, bool) {
		v, ok := f.env[name]
		return v, ok
	}
	cwd := func() (string, error) { return f.project, nil }
	noHome := func() (string, error) { return "", errors.New("fixture home comes from environment only") }
	streams := argscan.Streams{Log: &f.log, Output: &f.output, Error: &f.errs}
	if f.jsonMode {
		streams = argscan.Scan([]string{"--json"}).Streams(&f.output, &f.errs)
	}
	return cmdctx.Call{
		Paths:  paths.New(lookup, noHome, cwd),
		Lookup: lookup,
		Environ: func() []string {
			out := make([]string, 0, len(f.env))
			for _, k := range slices.Sorted(maps.Keys(f.env)) {
				out = append(out, k+"="+f.env[k])
			}
			return out
		},
		Executable: func() (string, error) {
			return filepath.Join(f.gatewayHome, "bin", "model-gateway"), nil
		},
		Version:   func() string { return docCliTVersion },
		Cwd:       cwd,
		Stdin:     strings.NewReader(""),
		ReadInput: func(context.Context) ([]byte, error) { return nil, errors.New("doctor reads no input") },
		Streams:   streams,
	}
}

func docCliTWriteFile(t *testing.T, path, content string, mode fs.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func docCliTSettingsJSON(baseURL string) string {
	return fmt.Sprintf(`{"env":{"ANTHROPIC_BASE_URL":%q}}`+"\n", baseURL)
}

func docCliTRun(t *testing.T, ctx context.Context, call cmdctx.Call) (code int, ok bool) {
	t.Helper()
	defer func() {
		if p := recover(); p != nil {
			t.Errorf("doctor.Run panicked: %v", p)
			ok = false
		}
	}()
	return doctor.Run(ctx, call), true
}

type docCliTFileSnap struct {
	Exists bool
	IsDir  bool
	Mode   fs.FileMode
	Data   string
}

func docCliTTakeSnaps(t *testing.T, filePaths ...string) map[string]docCliTFileSnap {
	t.Helper()
	snaps := make(map[string]docCliTFileSnap, len(filePaths))
	for _, p := range filePaths {
		info, err := os.Lstat(p)
		if errors.Is(err, fs.ErrNotExist) {
			snaps[p] = docCliTFileSnap{}
			continue
		}
		if err != nil {
			t.Fatalf("lstat %s: %v", p, err)
		}
		s := docCliTFileSnap{Exists: true, IsDir: info.IsDir(), Mode: info.Mode()}
		if !info.IsDir() {
			b, err := os.ReadFile(p)
			if err != nil {
				t.Fatalf("read %s: %v", p, err)
			}
			s.Data = string(b)
		}
		snaps[p] = s
	}
	return snaps
}

func docCliTAssertSnapsUnchanged(t *testing.T, before map[string]docCliTFileSnap) {
	t.Helper()
	filePaths := slices.Sorted(maps.Keys(before))
	after := docCliTTakeSnaps(t, filePaths...)
	if diff := gocmp.Diff(before, after); diff != "" {
		t.Errorf("read-only inspection modified files (-before +after):\n%s", diff)
	}
}
