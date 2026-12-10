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
	json "encoding/json/v2"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
)

// stateSpellingTFixture is an absolute override whose raw spelling, a link followed by "..", names the physical
// parent of the link's target, while its lexically cleaned spelling names the directory that holds the link. Both
// are legal state directories with their own files.
type stateSpellingTFixture struct {
	stateConsumerFixture
	raw, supplied, cleaned string
}

func newStateSpellingTFixture(t *testing.T) stateSpellingTFixture {
	t.Helper()
	f := stateSpellingTFixture{stateConsumerFixture: newStateConsumerFixture(t)}
	f.supplied, f.cleaned = filepath.Join(f.base, "physical"), filepath.Join(f.base, "outer")
	for _, dir := range []string{filepath.Join(f.supplied, "child"), f.cleaned} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	link := filepath.Join(f.cleaned, "link")
	if err := os.Symlink(filepath.Join(f.supplied, "child"), link); err != nil {
		t.Fatal(err)
	}
	// Built by concatenation: filepath.Join would clean the ".." away and name the other directory.
	f.raw = link + string(filepath.Separator) + ".."
	if filepath.Clean(f.raw) != f.cleaned {
		t.Fatalf("fixture error: cleaned spelling %q, want %q", filepath.Clean(f.raw), f.cleaned)
	}
	return f
}

// run runs one command with the raw override and env for every other variable, and returns its result and the
// number of raw override lookups.
func (f stateSpellingTFixture) run(t *testing.T, env map[string]string, args ...string) (stateConsumerResult, int) {
	t.Helper()
	p := f.process()
	reads := 0
	p.Lookup = func(key string) (string, bool) {
		if key == stateAdmissionKey {
			reads++
			return f.raw, true
		}
		v, ok := env[key]
		return v, ok
	}
	p.Environ = func() []string { return []string{"HOME=" + f.home, stateAdmissionKey + "=" + f.raw} }
	return runStateConsumer(t.Context(), args, strings.NewReader(""), p), reads
}

func (f stateSpellingTFixture) env() map[string]string {
	return gatewaytest.NewEnv(f.home, nil, nil, map[string]string{"TMPDIR": f.base})
}

func TestAbsoluteStateOverrideUsesSuppliedDirectory(t *testing.T) {
	tests := map[string]struct {
		check func(t *testing.T, f stateSpellingTFixture)
	}{
		// Catches a pin update that reads one spelling and publishes through the other: the supplied directory must
		// keep its entry and gain the new one, the next read must show both, the cleaned directory must stay as it
		// was, and the reported destination must be the supplied file.
		"success: pin update and the next pin read use the supplied directory": {
			check: func(t *testing.T, f stateSpellingTFixture) {
				stateAdmissionWrite(t, filepath.Join(f.supplied, "pins.json"), `{"opus":"fixture-supplied-opus"}`, 0o600)
				stateAdmissionWrite(t, filepath.Join(f.cleaned, "pins.json"), `{"opus":"fixture-cleaned-opus"}`, 0o600)
				cleanedBefore := stateAdmissionSnapshot(t, f.cleaned)
				env := f.env()

				write, reads := f.run(t, env, "pin", "--sonnet", "fixture-new-sonnet")
				if write.status != 0 || write.stderr != "" || reads != 1 {
					t.Fatalf("pin update = %+v with %d override reads; want success, no diagnostic and one read", write, reads)
				}
				var saved map[string]string
				if err := json.Unmarshal([]byte(stateAdmissionSnapshot(t, f.supplied)["pins.json"].Data), &saved); err != nil {
					t.Errorf("decode supplied pins: %v", err)
				} else if diff := gocmp.Diff(map[string]string{"opus": "fixture-supplied-opus", "sonnet": "fixture-new-sonnet"}, saved); diff != "" {
					t.Errorf("supplied pins (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(cleanedBefore, stateAdmissionSnapshot(t, f.cleaned)); diff != "" {
					t.Errorf("the cleaned spelling's directory changed (-before +after):\n%s", diff)
				}
				var destination string
				for line := range strings.SplitSeq(write.stdout, "\n") {
					if rest, ok := strings.CutPrefix(line, "saved Claude alias pins to "); ok {
						destination = rest
					}
				}
				want := stateAdmissionStat(t, filepath.Join(f.supplied, "pins.json"))
				if got, err := os.Stat(destination); err != nil || !os.SameFile(want, got) {
					t.Errorf("reported destination %q does not name the supplied pins file (%v); stdout:\n%s", destination, err, write.stdout)
				}

				read, reads := f.run(t, env, "pin")
				if read.status != 0 || read.stderr != "" || reads != 1 {
					t.Fatalf("pin read = %+v with %d override reads; want success, no diagnostic and one read", read, reads)
				}
				lines := strings.Split(read.stdout, "\n")
				for _, prefix := range []string{"opus: fixture-supplied-opus (", "sonnet: fixture-new-sonnet ("} {
					found := false
					for _, line := range lines {
						found = found || strings.HasPrefix(line, prefix)
					}
					if !found {
						t.Errorf("pin read lacks a line starting %q:\n%s", prefix, read.stdout)
					}
				}
			},
		},
		// Catches a refreshed catalog published through one spelling and read back through the other: the next read,
		// which must not refresh, prints the published document, and the cleaned directory's catalog stays as it was.
		"success: a refreshed catalog is read back from where it was published": {
			check: func(t *testing.T, f stateSpellingTFixture) {
				// A nonempty date that does not parse is never stale, so a read of this decoy would not refresh.
				const decoy = `{"schemaVersion":4,"source":"model-gateway","updatedAt":"not a date","models":[],"fixture":"cleaned"}`
				stateAdmissionWrite(t, filepath.Join(f.cleaned, "catalog.json"), decoy, 0o600)
				listing := &stateSpellingTShim{}
				port := listing.start(t)
				proxy := httptest.NewServer(http.NotFoundHandler())
				t.Cleanup(proxy.Close)
				env := f.env()
				env["CODEX_GATEWAY_PORT"], env["CODEX_GATEWAY_WORKER_PORT"] = strconv.Itoa(port), strconv.Itoa(port)
				env["CODEX_GATEWAY_PROXY_PORT"] = strconv.Itoa(proxy.Listener.Addr().(*net.TCPAddr).Port)

				refreshed, reads := f.run(t, env, "catalog", "--refresh", "--json")
				if refreshed.status != 0 || reads != 1 || !strings.Contains(refreshed.stdout, `"claude-grok-build"`) {
					t.Fatalf("catalog refresh = %+v with %d override reads; want success with the live row and one read", refreshed, reads)
				}
				if _, err := os.Stat(filepath.Join(f.supplied, "catalog.json")); err != nil {
					t.Errorf("no catalog in the supplied directory: %v", err)
				}
				if got := stateAdmissionSnapshot(t, f.cleaned)["catalog.json"].Data; got != decoy {
					t.Errorf("the cleaned spelling's catalog = %q, want the decoy unchanged", got)
				}

				requests := listing.requests()
				stored, reads := f.run(t, env, "catalog", "--json")
				if stored.status != 0 || stored.stderr != "" || reads != 1 {
					t.Errorf("catalog read = %+v with %d override reads; want success, no diagnostic and one read", stored, reads)
				}
				if diff := gocmp.Diff(refreshed.stdout, stored.stdout); diff != "" {
					t.Errorf("the next read is not the published catalog (-refreshed +read):\n%s", diff)
				}
				if got := listing.requests(); got != requests {
					t.Errorf("the read without --refresh made %d listing request(s), want none", got-requests)
				}
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			tc.check(t, newStateSpellingTFixture(t))
		})
	}
}

// stateSpellingTShim is a healthy loopback listing with one Grok row. Its health names the proxy catalog once a
// listing was answered, as a running shim's does.
type stateSpellingTShim struct {
	mu       sync.Mutex
	seen     int
	answered bool
}

func (s *stateSpellingTShim) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.seen++
	answered := s.answered
	if r.URL.Path == "/v1/models" {
		s.answered = true
	}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.URL.Path == "/healthz" && answered:
		_, _ = io.WriteString(w, `{"catalog":"proxy"}`)
	case r.URL.Path == "/healthz":
		_, _ = io.WriteString(w, `{"status":"ok"}`)
	case r.URL.Path == "/v1/models":
		_, _ = io.WriteString(w, `{"object":"list","data":[{"id":"claude-grok-build"}]}`)
	default:
		http.NotFound(w, r)
	}
}

func (s *stateSpellingTShim) requests() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seen
}

func (s *stateSpellingTShim) start(t *testing.T) int {
	t.Helper()
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().(*net.TCPAddr).Port
}
