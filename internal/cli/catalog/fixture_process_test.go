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

package catalog_test

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/cli/catalog"
)

// catCLITOversize is one byte more than the settings reader's bound, which refuses by the opened file's
// size before it reads any content.
const catCLITOversize = 16<<20 + 1

// catCLITNow is the current time in the catalog's timestamp form, for a stored catalog that is fresh.
func catCLITNow() string {
	return time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
}

// catCLITRefresh calls the exported Refresh once under catCLITBounded, with the streams of a --json run.
func catCLITRefresh(t *testing.T, h *catCLITHome) (value jsontext.Value, stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	call := catCLITCallFor(h, true, true, &out, &errOut)
	catCLITBounded(t, "Refresh", func(ctx context.Context) { value, err = catalog.Refresh(ctx, call) })
	return value, out.String(), errOut.String(), err
}

// catCLITUnmasked runs action with the process umask cleared and restores the inherited umask before it
// returns, so a file or directory the command creates during action keeps exactly the mode the command
// requested: under an inherited restrictive umask such as 077 a too-permissive request would look private.
// The umask belongs to the whole process, which is safe here because no row of this package runs in
// parallel; the fixture's own files before and after action are created under the inherited umask.
func catCLITUnmasked(action func()) {
	previous := unix.Umask(0)
	defer unix.Umask(previous)
	action()
}

// catCLITCheckRequests compares a listener's requests with want: nil is not checked, an empty want means no
// request at all, and otherwise the method and path sequence must be equal.
func catCLITCheckRequests(t *testing.T, listener string, want []string, s *catCLITShim) {
	t.Helper()
	got := s.seen()
	switch {
	case want == nil:
	case len(want) == 0:
		if len(got) != 0 {
			t.Errorf("%s requests = %q, want none", listener, got)
		}
	case !slices.Equal(want, got):
		t.Errorf("%s requests = %q, want %q", listener, got, want)
	}
}

// oversize gives the private home a user settings file that the settings reader refuses by its size.
// The file is sparse and holds no content.
func (h *catCLITHome) oversize(t *testing.T) {
	t.Helper()
	rel := filepath.Join("home", ".claude", "settings.json")
	if err := h.root.MkdirAll(filepath.Dir(rel), 0o700); err != nil {
		t.Fatalf("create the settings directory: %v", err)
	}
	f, err := h.root.OpenFile(rel, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("create the oversized settings file: %v", err)
	}
	defer func() { _ = f.Close() }()
	if err := f.Truncate(catCLITOversize); err != nil {
		t.Fatalf("size the settings file: %v", err)
	}
}

// catCLITExpand fills the placeholders of an expected stream: {port} is the listing port, {now} the stored
// fresh timestamp and {catalog} the catalog path.
func catCLITExpand(s string, port int, now, catalogPath string) string {
	return strings.NewReplacer("{port}", strconv.Itoa(port), "{now}", now, "{catalog}", catalogPath).Replace(s)
}

// catCLITCheckStderr compares stderr exactly, or by its fixed prefix and suffix when the middle is a
// transport error whose wording the implementation chooses.
func catCLITCheckStderr(t *testing.T, want, wantPrefix, wantSuffix, got string) {
	t.Helper()
	if wantPrefix == "" && wantSuffix == "" {
		if diff := gocmp.Diff(want, got); diff != "" {
			t.Errorf("stderr (-want +got):\n%s", diff)
		}
		return
	}
	middle, ok := strings.CutPrefix(got, wantPrefix)
	if ok {
		middle, ok = strings.CutSuffix(middle, wantSuffix)
	}
	if !ok || strings.TrimSpace(middle) == "" || strings.Count(got, "\n") != 1 {
		t.Errorf("stderr = %q, want one line %q<a nonempty reason>%q", got, wantPrefix, wantSuffix)
	}
}

// catCLITCompact is a pretty document without its final LF and without whitespace between tokens; strings
// and numbers keep their spelling.
func catCLITCompact(t *testing.T, data []byte) string {
	t.Helper()
	value := jsontext.Value(bytes.TrimSuffix(bytes.Clone(data), []byte("\n")))
	if err := value.Compact(); err != nil {
		t.Fatalf("compact %q: %v", data, err)
	}
	return string(value)
}

// catCLITServeWorker serves listing on the worker port, an owned trap on the public port and an owned proxy
// that lists no routes. It returns the worker port, the proxy and the trap.
func catCLITServeWorker(t *testing.T, h *catCLITHome, listing *catCLITShim) (port int, proxy, public *catCLITShim) {
	t.Helper()
	public, proxy = new(catCLITShim), new(catCLITShim)
	h.env["CODEX_GATEWAY_PORT"] = strconv.Itoa(public.start(t))
	h.env["CODEX_GATEWAY_PROXY_PORT"] = strconv.Itoa(proxy.start(t))
	port = listing.start(t)
	h.env["CODEX_GATEWAY_WORKER_PORT"] = strconv.Itoa(port)
	return port, proxy, public
}

// catCLITBuildListing is a shim model listing with one gateway identifier and a display name.
const catCLITBuildListing = `{"object":"list","data":[{"id":"claude-grok-build","display_name":"Grok build live"}]}`

// wire records url as the user-scope ANTHROPIC_BASE_URL in the private home.
func (h *catCLITHome) wire(t *testing.T, url string) {
	t.Helper()
	h.mustWrite(t, filepath.Join("home", ".claude", "settings.json"), `{"env":{"ANTHROPIC_BASE_URL":"`+url+`"}}`, 0o600)
}

func (s *catCLITShim) seen() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.requests)
}
