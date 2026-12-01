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

package catalog_test

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/catalog"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
)

const (
	// catCLITVersion is the version the fixture's command context reports.
	catCLITVersion = "1.2.3-catalog-test"
	// catCLITWatchdog cancels a command that has not returned; no row measures time with it.
	catCLITWatchdog = 60 * time.Second
	// catCLITReadLimit bounds every read of a file the command may have written.
	catCLITReadLimit = 1 << 20
	// catCLITStale is far older than five minutes on any clock the venue can have.
	catCLITStale = "2000-01-01T00:00:00.000Z"
)

// Picker rows the landed model builder produces for these identifiers when the proxy lists no routes:
// native Grok identifiers resolve through their prefix and the legacy Codex spelling through its own.
const (
	catCLITBuildRow = `{"slug":"grok-build","id":"claude-grok-build","label":"Grok build","provider":"grok"}`
	catCLITAlphaRow = `{"slug":"grok-alpha","id":"claude-grok-alpha","label":"Grok alpha","provider":"grok"}`
	catCLITGammaRow = `{"slug":"grok-gamma","id":"claude-grok-gamma","label":"Grok gamma","provider":"grok"}`
	catCLITSolRow   = `{"slug":"codex-gpt-5-6-sol","id":"claude-codex-gpt-5.6-sol","label":"GPT-5.6 Sol","provider":"codex"}`
)

// catCLITHome is a private home, state directory and Claude configuration directory below one temporary
// directory. Every file the fixture writes or reads goes through root, a descriptor for that directory opened
// before the command runs, so a path the command replaced cannot redirect the fixture. env is what the
// command context's Lookup reports; environ replaces or adds entries in its Environ only, so a row can give
// the two sources different values.
type catCLITHome struct {
	dir     string
	root    *os.Root
	env     map[string]string
	environ map[string]string
}

func catCLITNewHome(t *testing.T) *catCLITHome {
	t.Helper()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatalf("open the fixture directory: %v", err)
	}
	t.Cleanup(func() { _ = root.Close() })
	for _, name := range []string{"home", "project", "claude"} {
		if err := root.Mkdir(name, 0o700); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
	}
	return &catCLITHome{dir: dir, root: root, environ: map[string]string{}, env: map[string]string{
		"HOME":                    filepath.Join(dir, "home"),
		"MODEL_GATEWAY_STATE_DIR": filepath.Join(dir, "state"),
		"CLAUDE_CONFIG_DIR":       filepath.Join(dir, "claude"),
	}}
}

// path returns the absolute spelling of a fixture-relative name, as the command sees it.
func (h *catCLITHome) path(rel ...string) string {
	return filepath.Join(append([]string{h.dir}, rel...)...)
}

// write creates or replaces a file the fixture owns and sets its exact mode.
func (h *catCLITHome) write(rel, data string, perm fs.FileMode) error {
	if err := h.root.MkdirAll(filepath.Dir(rel), 0o700); err != nil {
		return err
	}
	if err := h.root.WriteFile(rel, []byte(data), perm); err != nil {
		return err
	}
	return h.root.Chmod(rel, perm)
}

func (h *catCLITHome) mustWrite(t *testing.T, rel, data string, perm fs.FileMode) {
	t.Helper()
	if err := h.write(rel, data, perm); err != nil {
		t.Fatalf("write %s: %v", rel, err)
	}
}

// read returns a regular file's bytes and mode. Only "no such file" proves absence; any other lookup
// error, a non-regular file or a file larger than the bound fails the row.
func (h *catCLITHome) read(t *testing.T, rel string) (data []byte, info fs.FileInfo, exists bool) {
	t.Helper()
	before, err := h.root.Lstat(rel)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil, false
	}
	if err != nil {
		t.Fatalf("look up %s: %v", rel, err)
	}
	if !before.Mode().IsRegular() {
		t.Fatalf("%s is %v, not a regular file", rel, before.Mode().Type())
	}
	f, err := h.root.Open(rel)
	if err != nil {
		t.Fatalf("open %s: %v", rel, err)
	}
	defer func() { _ = f.Close() }()
	opened, err := f.Stat()
	if err != nil {
		t.Fatalf("stat %s: %v", rel, err)
	}
	if !os.SameFile(before, opened) {
		t.Fatalf("%s was replaced between lookup and open", rel)
	}
	data, err = io.ReadAll(io.LimitReader(f, catCLITReadLimit+1))
	if err != nil {
		t.Fatalf("read %s: %v", rel, err)
	}
	if len(data) > catCLITReadLimit {
		t.Fatalf("%s is larger than %d bytes", rel, catCLITReadLimit)
	}
	return data, opened, true
}

func (h *catCLITHome) lookup() config.LookupEnv {
	env := maps.Clone(h.env)
	return func(key string) (string, bool) {
		value, ok := env[key]
		return value, ok
	}
}

// catCLITReply is one answer of a fixture listener. hangUp closes the connection without an answer.
type catCLITReply struct {
	status int
	body   string
	hangUp bool
}

// catCLITShim is a loopback listener a row owns. It records every request as its method and path. A /healthz
// request before any /v1/models request was answered with 200 gets firstHealth; one after it gets
// laterHealth, after onLaterHealth ran once. Successive /v1/models requests take successive models replies,
// repeating the last; without replies they get 404. Any other path gets 404, and a zero reply is a 500.
type catCLITShim struct {
	firstHealth   catCLITReply
	models        []catCLITReply
	laterHealth   catCLITReply
	onLaterHealth func() error

	mu             sync.Mutex
	srv            *httptest.Server
	requests       []string
	modelsSeen     int
	modelsAnswered bool
	hookRan        bool
	hookErr        error
}

func (s *catCLITShim) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests = append(s.requests, r.Method+" "+r.URL.Path)
	reply := catCLITReply{status: http.StatusNotFound}
	var hook func() error
	switch r.URL.Path {
	case "/healthz":
		reply = s.firstHealth
		if s.modelsAnswered {
			reply = s.laterHealth
			if !s.hookRan {
				s.hookRan, hook = true, s.onLaterHealth
			}
		}
	case "/v1/models":
		s.modelsSeen++
		if len(s.models) != 0 {
			reply = s.models[min(s.modelsSeen, len(s.models))-1]
		}
		if reply.status == http.StatusOK && !reply.hangUp {
			s.modelsAnswered = true
		}
	}
	s.mu.Unlock()
	if hook != nil {
		err := hook()
		s.mu.Lock()
		s.hookErr = err
		s.mu.Unlock()
	}
	if reply.hangUp {
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
				return
			}
		}
		panic(http.ErrAbortHandler)
	}
	if reply.status == 0 {
		reply.status = http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(reply.status)
	_, _ = io.WriteString(w, reply.body)
}

// start serves s on a loopback port until the row ends.
func (s *catCLITShim) start(t *testing.T) int {
	t.Helper()
	s.srv = httptest.NewServer(s)
	t.Cleanup(s.srv.Close)
	return s.srv.Listener.Addr().(*net.TCPAddr).Port
}

// catCLITHealthy answers both health reads with 200 and serves listing once, then repeats it.
func catCLITHealthy(listing string, later catCLITReply) *catCLITShim {
	return &catCLITShim{
		firstHealth: catCLITReply{status: http.StatusOK, body: `{"status":"ok"}`},
		models:      []catCLITReply{{status: http.StatusOK, body: listing}},
		laterHealth: later,
	}
}

// catCLITListing serves ids as a shim model listing without display names.
func catCLITListing(ids ...string) string {
	rows := make([]string, 0, len(ids))
	for _, id := range ids {
		rows = append(rows, `{"id":"`+id+`"}`)
	}
	return `{"object":"list","data":[` + strings.Join(rows, ",") + `]}`
}

// catCLITServe starts the listing listener on the public port and an owned proxy listener that lists no
// routes, so no request can reach a port the row does not own. It returns the listing port and the proxy.
func catCLITServe(t *testing.T, h *catCLITHome, listing *catCLITShim) (int, *catCLITShim) {
	t.Helper()
	port := listing.start(t)
	h.env["CODEX_GATEWAY_PORT"] = strconv.Itoa(port)
	proxy := new(catCLITShim)
	h.env["CODEX_GATEWAY_PROXY_PORT"] = strconv.Itoa(proxy.start(t))
	return port, proxy
}

// catCLITCallFor builds the command context: injected lookup only, the private project as working
// directory, and the streams the source routes by the presence of --json.
func catCLITCallFor(h *catCLITHome, jsonOut, refresh bool, stdout, stderr io.Writer) cmdctx.Call {
	lookup := h.lookup()
	seenByEnviron := maps.Clone(h.env)
	maps.Copy(seenByEnviron, h.environ)
	environ := make([]string, 0, len(seenByEnviron))
	for _, key := range slices.Sorted(maps.Keys(seenByEnviron)) {
		environ = append(environ, key+"="+seenByEnviron[key])
	}
	var args []string
	if refresh {
		args = append(args, "--refresh")
	}
	if jsonOut {
		args = append(args, "--json")
	}
	project := h.path("project")
	cwd := func() (string, error) { return project, nil }
	executable := h.path("bin", "model-gateway")
	return cmdctx.Call{
		Paths:      paths.New(lookup, func() (string, error) { return "", errors.New("the account home is not part of this fixture") }, cwd),
		Lookup:     lookup,
		Environ:    func() []string { return slices.Clone(environ) },
		Executable: func() (string, error) { return executable, nil },
		Version:    func() string { return catCLITVersion },
		Cwd:        cwd,
		Streams:    argscan.Scan(args).Streams(stdout, stderr),
	}
}

// catCLITOutcome is what one command run returned and wrote.
type catCLITOutcome struct {
	status         int
	stdout, stderr string
}

// catCLITBounded runs call on its own goroutine and waits for it. A panic fails only the calling row. After
// catCLITWatchdog the context is cancelled and the row waits once more, then fails. The watchdog cannot stop
// a goroutine that ignores cancellation: such a goroutine outlives the row, and the hard bound is the venue's
// package timeout. A result that is ready when the watchdog fires is still used.
func catCLITBounded(t *testing.T, name string, call func(ctx context.Context)) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	type result struct {
		returned bool
		panicked any
	}
	done := make(chan result, 1)
	go func() {
		var r result
		defer func() {
			if !r.returned {
				r.panicked = recover()
			}
			done <- r
		}()
		call(ctx)
		r.returned = true
	}()
	timer := time.NewTimer(catCLITWatchdog)
	defer timer.Stop()
	var r result
	select {
	case r = <-done:
	case <-timer.C:
		select {
		case r = <-done:
		default:
			cancel()
			select {
			case r = <-done:
				t.Fatalf("%s returned only after its context was cancelled at %v (returned %t, panic %v)", name, catCLITWatchdog, r.returned, r.panicked)
			case <-time.After(catCLITWatchdog):
				t.Fatalf("%s did not return within %v, nor within %v after its context was cancelled", name, catCLITWatchdog, catCLITWatchdog)
			}
		}
	}
	if !r.returned {
		t.Fatalf("%s panicked: %v", name, r.panicked)
	}
}

// catCLITRun runs the command once under catCLITBounded.
func catCLITRun(t *testing.T, h *catCLITHome, jsonOut, refresh bool) catCLITOutcome {
	t.Helper()
	var stdout, stderr bytes.Buffer
	call := catCLITCallFor(h, jsonOut, refresh, &stdout, &stderr)
	var status int
	catCLITBounded(t, "Run", func(ctx context.Context) { status = catalog.Run(ctx, call, jsonOut, refresh) })
	return catCLITOutcome{status: status, stdout: stdout.String(), stderr: stderr.String()}
}

// catCLITMember is one member of a JSON object, its value compacted without any other change.
type catCLITMember struct {
	Name, Value string
}

// catCLITMembers lists the members of one JSON object in document order, duplicates included.
func catCLITMembers(t *testing.T, data []byte) []catCLITMember {
	t.Helper()
	dec := jsontext.NewDecoder(bytes.NewReader(data), jsontext.AllowDuplicateNames(true))
	if tok, err := dec.ReadToken(); err != nil || tok.Kind() != '{' {
		t.Fatalf("not a JSON object (%v): %q", err, data)
	}
	var members []catCLITMember
	for dec.PeekKind() != '}' {
		tok, err := dec.ReadToken()
		if err != nil {
			t.Fatalf("read a member name: %v in %q", err, data)
		}
		// A Token is valid only until the next call on the decoder, so its string is taken first.
		name := tok.String()
		value, err := dec.ReadValue()
		if err != nil {
			t.Fatalf("read the value of %q: %v", name, err)
		}
		compact := slices.Clone(value)
		if err := compact.Compact(); err != nil {
			t.Fatalf("compact the value of %q: %v", name, err)
		}
		members = append(members, catCLITMember{Name: name, Value: string(compact)})
	}
	return members
}

// catCLITElements lists the compacted elements of one JSON array.
func catCLITElements(t *testing.T, data string) []string {
	t.Helper()
	dec := jsontext.NewDecoder(strings.NewReader(data))
	if tok, err := dec.ReadToken(); err != nil || tok.Kind() != '[' {
		t.Fatalf("not a JSON array (%v): %q", err, data)
	}
	elements := []string{}
	for dec.PeekKind() != ']' {
		value, err := dec.ReadValue()
		if err != nil {
			t.Fatalf("read an element: %v in %q", err, data)
		}
		compact := slices.Clone(value)
		if err := compact.Compact(); err != nil {
			t.Fatalf("compact an element: %v", err)
		}
		elements = append(elements, string(compact))
	}
	return elements
}

func catCLITNames(members []catCLITMember) []string {
	names := make([]string, 0, len(members))
	for _, m := range members {
		names = append(names, m.Name)
	}
	return names
}

// catCLITField returns the value of the first member called name.
func catCLITField(t *testing.T, members []catCLITMember, name string) string {
	t.Helper()
	for _, m := range members {
		if m.Name == name {
			return m.Value
		}
	}
	t.Fatalf("no member %q among %v", name, catCLITNames(members))
	return ""
}

// catCLITDoc is a stored catalog document with the given updatedAt, providers and models members.
func catCLITDoc(schema, updatedAt, providers, codexReadiness, models string) string {
	return fmt.Sprintf(`{"schemaVersion":%s,"source":"model-gateway","updatedAt":"%s","writtenBy":"0.9.0","providers":%s,"codexReadiness":%s,"models":%s}`,
		schema, updatedAt, providers, codexReadiness, models)
}
