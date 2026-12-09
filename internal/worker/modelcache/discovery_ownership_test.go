//go:build darwin || linux

package modelcache_test

import (
	json "encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/worker/modelcache"
	"github.com/zchee/claude-code-model-gateway/internal/worker/route"
	"github.com/zchee/claude-code-model-gateway/internal/worker/sentry"
)

const (
	ownedFixtureURL    = "http://127.0.0.1:19999"
	foreignFixtureURL  = "http://other-gateway.example"
	staleFixtureRows   = `[{"id":"claude-google-ai/gemini-4-neon[1m]","display_name":"google-ai/gemini-4-neon (Gemini API)"}]`
	currentFixtureRows = `[{"id":"claude-mythos-5-2","display_name":"Anthropic Custom"},{"id":"claude-gpt-6-astra[1m]","display_name":"GPT-6-astra (Codex)"}]`
)

func TestDiscoveryOwnership(t *testing.T) {
	const (
		skip       = "skipped"
		wrote      = "wrote"
		same       = "unchanged"
		linkTarget = "discovery-target.json"
	)
	owned := discoveryFixtureDoc(ownedFixtureURL, staleFixtureRows)
	foreign := discoveryFixtureDoc(foreignFixtureURL, staleFixtureRows)
	duplicates := func(first, last string) string {
		return fmt.Sprintf(`{"baseUrl":%q,"baseUrl":%q,"fetchedAt":100,"models":%s}`, first, last, staleFixtureRows)
	}
	type vector struct {
		name, effective, original, want              string
		force, shadow, fifo, symlink, emptyCanonical bool
		resolveErr                                   error
	}
	both := func(vectors ...vector) []vector {
		var result []vector
		for _, v := range vectors {
			result = append(result, v)
			v.force = true
			result = append(result, v)
		}
		return result
	}
	resolveErr := errors.New("fixture settings are unreadable")
	tests := map[string]struct{ vectors []vector }{
		"success: unwired caller refreshes owned cache": {[]vector{{name: "unwired", original: owned, want: wrote}}},
		"success: foreign caller can refresh the same owned file": {[]vector{
			{name: "changed", effective: foreignFixtureURL, original: owned, want: wrote},
			{name: "equal", effective: foreignFixtureURL, original: discoveryFixtureDoc(ownedFixtureURL, currentFixtureRows), want: same},
			{name: "forced equal", effective: foreignFixtureURL, original: discoveryFixtureDoc(ownedFixtureURL, currentFixtureRows), force: true, want: wrote},
		}},
		"success: unknown ownership is not permission": {both(
			vector{name: "absent", want: skip}, vector{name: "foreign cache", original: foreign, want: skip},
			vector{name: "non-JSON", original: "not a JSON document", want: skip},
			vector{name: "foreign caller and owner", effective: foreignFixtureURL, original: foreign, want: skip},
			vector{name: "missing baseUrl", original: `{"fetchedAt":100,"models":[]}`, want: skip},
			vector{name: "null baseUrl", original: `{"baseUrl":null,"fetchedAt":100,"models":[]}`, want: skip},
		)},
		"success: retired and shadow modes never write": {both(
			vector{name: "legacy", effective: "http://api.anthropic.com", original: owned, want: skip},
			vector{name: "shadow", effective: ownedFixtureURL, original: owned, want: skip, shadow: true, resolveErr: resolveErr},
			vector{name: "resolver error", effective: ownedFixtureURL, original: owned, resolveErr: resolveErr},
		)},
		"success: wired unchanged rows keep a foreign url": {[]vector{
			{name: "equal", effective: ownedFixtureURL, original: discoveryFixtureDoc(foreignFixtureURL, currentFixtureRows), want: same},
			{name: "forced equal", effective: ownedFixtureURL, original: discoveryFixtureDoc(foreignFixtureURL, currentFixtureRows), force: true, want: wrote},
			{name: "changed", effective: ownedFixtureURL, original: foreign, want: wrote},
		}},
		"success: malformed or foreign final ownership never writes": {both(
			vector{name: "invalid", original: `{"baseUrl":`, want: skip},
			vector{name: "trailing JSON", original: owned + `{"models":[]}`, want: skip},
			vector{name: "trailing bytes", original: owned + `garbage`, want: skip},
			vector{name: "non-string", original: `{"baseUrl":7,"models":[]}`, want: skip},
			vector{name: "last foreign", original: duplicates(ownedFixtureURL, foreignFixtureURL), want: skip},
			vector{name: "oversized", original: owned + strings.Repeat(" ", 16<<20), want: skip},
			vector{name: "FIFO", fifo: true, want: skip},
			vector{name: "empty canonical", emptyCanonical: true, original: discoveryFixtureDoc("", staleFixtureRows), want: skip},
		)},
		"success: unwired caller ignores a symlink to a canonical cache": {both(vector{name: "canonical target", original: owned, symlink: true, want: skip})},
		"success: canonical final duplicate permits an unwired refresh":  {both(vector{name: "last canonical", original: duplicates(foreignFixtureURL, ownedFixtureURL), want: wrote})},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			for _, v := range tt.vectors {
				if v.fifo && !discoveryFIFOWithProcess {
					continue // A blocking FIFO call can only be contained by an owned process.
				}
				what := fmt.Sprintf("%s force=%t", v.name, v.force)
				home, lookup, paths := newTestPaths(t, nil)
				inputs := seedDiscoveryInputs(t, home)
				state, err := paths.StateDir()
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(state, "anthropic-models.json"), []byte(`{"data":[{"id":"claude-mythos-5-2","display_name":"Anthropic Custom"}],"updatedAt":0}`), 0o600); err != nil {
					t.Fatal(err)
				}
				proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method != http.MethodGet || r.URL.Path != "/v1/models" {
						http.NotFound(w, r)
						return
					}
					_, _ = fmt.Fprint(w, `{"data":[{"id":"gpt-6-astra","display_name":"gpt-6-astra (codex)"}]}`)
				}))
				var calls, pins int
				var evaluate bool
				canonical := ownedFixtureURL
				if v.emptyCanonical {
					canonical = ""
				}
				c, err := modelcache.New(modelcache.Options{
					Lookup: lookup, Paths: paths, ProxyBaseURL: proxy.URL, DefaultBaseURL: canonical, Client: newTestClient(t), Routes: &route.Store{}, Sentry: &sentry.State{}, Shadow: v.shadow,
					Clock: func() time.Time { return time.UnixMilli(200) }, GrokIDs: func() []string { return []string{"grok-4.7-fast"} },
					EffectiveBaseURL: func() (string, error) {
						if !evaluate {
							return "", nil
						}
						calls++
						return v.effective, v.resolveErr
					},
					CurrentPins: func() map[string]string { pins++; return nil },
				})
				if err != nil {
					proxy.Close()
					t.Fatal(err)
				}
				err = c.Refresh(t.Context())
				proxy.Close()
				if err != nil {
					t.Fatalf("%s: refresh: %v", what, err)
				}
				path, err := paths.DiscoveryCachePath()
				if err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
					t.Fatal(err)
				}
				contentPath := path
				var targetBefore os.FileInfo
				if v.symlink {
					contentPath = filepath.Join(filepath.Dir(path), linkTarget)
					if err := os.Symlink(linkTarget, path); err != nil {
						t.Fatal(err)
					}
				}
				if v.fifo {
					if err := unix.Mkfifo(path, 0o600); err != nil {
						t.Fatal(err)
					}
				} else if v.original != "" {
					if err := os.WriteFile(contentPath, []byte(v.original), 0o600); err != nil {
						t.Fatal(err)
					}
				}
				if v.symlink {
					targetBefore, err = os.Lstat(contentPath)
					if err != nil {
						t.Fatal(err)
					}
				}
				before, err := os.Lstat(path)
				if err != nil && !errors.Is(err, os.ErrNotExist) {
					t.Fatal(err)
				}
				entries := discoveryDirNames(t, filepath.Dir(path))
				watch, observable := watchDiscoveryInputOpens(t, inputs...)
				evaluate, pins = true, 0
				var got modelcache.DiscoverySyncResult
				if v.fifo {
					got, err = runModelcacheDiscoveryFIFO(t, home, v.force)
				} else {
					got, err = c.SyncDiscoveryCache(v.force)
				}
				if v.resolveErr != nil && !v.shadow {
					if !errors.Is(err, v.resolveErr) {
						t.Errorf("%s: error=%v, want %v", what, err, v.resolveErr)
					}
				} else if err != nil {
					t.Errorf("%s: unexpected error %v", what, err)
				}
				if got.State != v.want || got.CachePath != path {
					t.Errorf("%s: result %+v, want %q at %s", what, got, v.want, path)
				}
				if v.want == wrote || v.want == same {
					if got.ModelCount != 2 {
						t.Errorf("%s: model count=%d, want 2", what, got.ModelCount)
					}
				} else {
					if got.ModelCount != 0 || pins != 0 {
						t.Errorf("%s: result %+v, %d pin reads; expected no model inputs", what, got, pins)
					}
					if observable && len(watch.opened(t)) != 0 {
						t.Errorf("%s: skipped sync opened model input files", what)
					}
					if v.want == skip {
						want := "gateway-not-wired"
						if v.shadow {
							want = "shadow"
						}
						if got.Reason != want {
							t.Errorf("%s: skip reason %q, want %q", what, got.Reason, want)
						}
					}
				}
				if v.shadow && calls != 0 {
					t.Errorf("%s: shadow resolved effective URL %d times", what, calls)
				}
				if v.want == wrote {
					checkOwnedDiscoveryDocument(t, what, path, canonical)
					continue
				}
				after, err := os.Lstat(path)
				if before == nil {
					if !errors.Is(err, os.ErrNotExist) {
						t.Errorf("%s: previously absent cache now has stat error %v", what, err)
					}
				} else if err != nil || !os.SameFile(before, after) || before.Mode() != after.Mode() {
					t.Errorf("%s: file identity or type changed: before=%v, after=%v, err=%v", what, before, after, err)
				}
				if v.symlink {
					if dest, err := os.Readlink(path); err != nil || dest != linkTarget {
						t.Errorf("%s: link target=%q, err=%v; want %q", what, dest, err, linkTarget)
					}
					targetAfter, err := os.Lstat(contentPath)
					if err != nil || !targetAfter.Mode().IsRegular() || !os.SameFile(targetBefore, targetAfter) || targetBefore.Mode() != targetAfter.Mode() || targetBefore.Size() != targetAfter.Size() {
						t.Fatalf("%s: target identity, type, mode or size changed: before=%v after=%v err=%v", what, targetBefore, targetAfter, err)
					}
				}
				if v.original != "" && (v.symlink || after != nil && after.Mode().IsRegular()) {
					raw, err := os.ReadFile(contentPath)
					if err != nil || string(raw) != v.original {
						t.Errorf("%s: original %d bytes changed (now %d, err=%v)", what, len(v.original), len(raw), err)
					}
				}
				if diff := gocmp.Diff(entries, discoveryDirNames(t, filepath.Dir(path))); diff != "" {
					t.Errorf("%s: parent entries (-before +after):\n%s", what, diff)
				}
			}
		})
	}
}

func TestMythosInDiscovery(t *testing.T) {
	tests := map[string]struct{ want []idDisplay }{
		"success: cached active mythos needs no live native listing": {[]idDisplay{{ID: "claude-fable-5-2", DisplayName: "Fable fixture"}, {ID: "claude-mythos-5-2", DisplayName: "Mythos fixture"}}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			home, lookup, paths := newTestPaths(t, nil)
			seedDiscoveryInputs(t, home)
			state, err := paths.StateDir()
			if err != nil {
				t.Fatal(err)
			}
			const data = `{"updatedAt":200,"data":[{"id":"claude-fable-5-2","display_name":"Fable fixture","lifecycle":"active"},{"id":"claude-mythos-5-2","display_name":"Mythos fixture","lifecycle":"active"}]}`
			if err := os.WriteFile(filepath.Join(state, "anthropic-models.json"), []byte(data), 0o600); err != nil {
				t.Fatal(err)
			}
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/models" {
					t.Errorf("unexpected listing request %s", r.URL.Path)
					http.NotFound(w, r)
					return
				}
				_, _ = fmt.Fprint(w, `{"data":[{"id":"gpt-6.1-sol"}]}`)
			}))
			defer proxy.Close()
			var nativeHits atomic.Int32
			native := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				nativeHits.Add(1)
				http.NotFound(w, r)
			}))
			defer native.Close()
			c, err := modelcache.New(modelcache.Options{Lookup: lookup, Paths: paths, ProxyBaseURL: proxy.URL, AnthropicBaseURL: native.URL, DefaultBaseURL: ownedFixtureURL, Client: newTestClient(t), Routes: &route.Store{}, Sentry: &sentry.State{}, EffectiveBaseURL: baseURLFunc(ownedFixtureURL)})
			if err != nil {
				t.Fatal(err)
			}
			err = c.Refresh(t.Context())
			c.Wait()
			native.Close()
			if err != nil {
				t.Fatal(err)
			}
			if got := nativeHits.Load(); got != 0 {
				t.Errorf("native catalog requests = %d, want none when publishing cached Mythos", got)
			}
			path, err := paths.DiscoveryCachePath()
			if err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var doc struct {
				Models []idDisplay `json:"models"`
			}
			if err := json.Unmarshal(raw, &doc); err != nil {
				t.Fatal(err)
			}
			if len(doc.Models) < len(tt.want) {
				t.Fatalf("discovery rows=%+v, missing active native prefix", doc.Models)
			}
			if diff := gocmp.Diff(tt.want, doc.Models[:len(tt.want)]); diff != "" {
				t.Errorf("cached native prefix (-want +got):\n%s", diff)
			}
		})
	}
}

func discoveryFixtureDoc(base, rows string) string {
	return fmt.Sprintf(`{"baseUrl":%q,"fetchedAt":100,"models":%s}`+"\n", base, rows)
}

func discoveryDirNames(t *testing.T, path string) []string {
	t.Helper()
	var names []string
	for _, dir := range []string{path, filepath.Join(path, atomicfile.StagingDirName)} {
		entries, err := os.ReadDir(dir)
		if dir != path && errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			names = append(names, filepath.Join(dir, entry.Name()))
		}
	}
	return names
}

func checkOwnedDiscoveryDocument(t *testing.T, what, path, canonical string) {
	t.Helper()
	type doc struct {
		BaseURL   string      `json:"baseUrl"`
		FetchedAt int64       `json:"fetchedAt"`
		Models    []idDisplay `json:"models"`
	}
	var got doc
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Errorf("%s: read discovery document: %v", what, err)
		return
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Errorf("%s: parse discovery document: %v", what, err)
		return
	}
	want := doc{BaseURL: canonical, FetchedAt: 200}
	if err := json.Unmarshal([]byte(currentFixtureRows), &want.Models); err != nil {
		t.Fatal(err)
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("%s: discovery document (-want +got):\n%s", what, diff)
	}
}
