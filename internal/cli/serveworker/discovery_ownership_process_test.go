//go:build process && (darwin || linux)

package serveworker_test

import (
	json "encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
)

func TestUnwiredPickerRefresh(t *testing.T) {
	tests := map[string]struct{ seed bool }{
		"success: worker retires old rows without a project":    {seed: true},
		"success: refresh ticks do not create an unowned cache": {},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newHandoff(t)
			var requests atomic.Int64
			var later atomic.Bool
			proxy := h.env.StartUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/v1/models" {
					http.NotFound(w, r)
					return
				}
				requests.Add(1)
				id := "gpt-6-astra"
				if later.Load() {
					id = "gpt-5.6-terra"
				}
				_, _ = fmt.Fprintf(w, `{"data":[{"id":%q,"display_name":%q}]}`, id, id+" (codex)")
			}))
			public := h.env.StartUpstream(t, http.NotFoundHandler())
			h.env["CODEX_GATEWAY_PORT"], h.env["CODEX_GATEWAY_PROXY_PORT"] = portOf(t, public), portOf(t, proxy)
			h.env["CODEX_GATEWAY_MODELS_REFRESH_MS"] = "50"
			ports := []string{h.env["CODEX_GATEWAY_PORT"], h.env["CODEX_GATEWAY_WORKER_PORT"], h.env["CODEX_GATEWAY_PROXY_PORT"]}
			seen := map[string]bool{}
			for _, p := range ports {
				if p == "" || p == "0" || p == "18764" || p == "18765" || seen[p] {
					t.Fatalf("unsafe fixture ports %q", ports)
				}
				seen[p] = true
			}
			if h.env["HOME"] != h.home || h.env["ANTHROPIC_BASE_URL"] != "" || h.env["CLAUDE_CONFIG_DIR"] != filepath.Join(h.home, ".claude") {
				t.Fatal("inherited home or wiring in worker fixture")
			}
			dir := filepath.Join(h.env["CLAUDE_CONFIG_DIR"], "cache")
			file := filepath.Join(dir, "gateway-models.json")
			if tt.seed {
				if err := os.MkdirAll(dir, 0o700); err != nil {
					t.Fatal(err)
				}
				seed := fmt.Sprintf(`{"baseUrl":%q,"fetchedAt":100,"models":[{"id":"claude-google-ai/gemini-4-neon[1m]","display_name":"Retired picker"}]}`, public)
				if err := os.WriteFile(file, []byte(seed), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			child := h.launch(t, ownedMode)
			port := child.awaitReady(t)
			if port != strconv.Itoa(int(h.port)) {
				t.Fatalf("child reported port %q, want held %d; output %s", port, h.port, child.stderr.String())
			}
			h.closeTransfer()
			listener := "127.0.0.1:" + port
			pollHealth(t, listener, "proxy catalog published", func(h map[string]any) bool { return h["catalog"] == "proxy" })
			wantEntries := []string{filepath.Join(dir, atomicfile.StagingDirName)}
			if !tt.seed {
				if diff := gocmp.Diff(wantEntries, workerCacheEntries(t, dir)); diff != "" {
					t.Errorf("initialized cache directory entries (-want +got):\n%s", diff)
				}
				later.Store(true)
				deadline := time.Now().Add(failureBound)
				for {
					models := getJSON(t, "http://"+listener+"/v1/models")
					rows, err := json.Marshal(models["data"])
					if err != nil {
						t.Fatal(err)
					}
					if strings.Contains(string(rows), "claude-gpt-5.6-terra") {
						break
					}
					if time.Now().After(deadline) {
						t.Fatalf("later proxy generation never published (hits=%d)", requests.Load())
					}
					time.Sleep(10 * time.Millisecond)
				}
			} else {
				type row struct {
					ID   string `json:"id"`
					Name string `json:"display_name"`
				}
				type doc struct {
					Base    string `json:"baseUrl"`
					Fetched int64  `json:"fetchedAt"`
					Models  []row  `json:"models"`
				}
				want := []row{{"claude-gpt-6-astra[1m]", "GPT-6-astra (Codex)"}, {"claude-grok-4.7[1m]", "Grok 4.7"}, {"claude-grok-4.6[1m]", "Grok 4.6"}, {"claude-grok-4.5[1m]", "Grok 4.5"}}
				var got doc
				deadline := time.Now().Add(failureBound)
				for {
					raw, err := os.ReadFile(file)
					if err != nil {
						t.Fatalf("read owned picker cache: %v", err)
					}
					if err := json.Unmarshal(raw, &got); err != nil {
						t.Fatalf("decode picker cache: %v", err)
					}
					if got.Fetched != 100 || time.Now().After(deadline) {
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
				if got.Fetched == 100 || got.Base != public {
					t.Errorf("picker owner/time %q/%d; want canonical %q and a new publication", got.Base, got.Fetched, public)
				}
				if diff := gocmp.Diff(want, got.Models); diff != "" {
					t.Errorf("picker rows (-want +got):\n%s", diff)
				}
			}
			if err := h.liveW.Close(); err != nil {
				t.Fatal(err)
			}
			if !child.finish(t) {
				t.Errorf("fixture child did not return cleanly: %s", child.stderr.String())
			}
			if !tt.seed {
				if _, err := os.Lstat(file); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("unowned cache appeared after worker exit: Lstat=%v", err)
				}
				if diff := gocmp.Diff(wantEntries, workerCacheEntries(t, dir)); diff != "" {
					t.Errorf("cache directory entries after worker exit (-want +got):\n%s", diff)
				}
			}
		})
	}
}

func workerCacheEntries(t *testing.T, dir string) []string {
	t.Helper()
	var names []string
	for _, name := range []string{dir, filepath.Join(dir, atomicfile.StagingDirName)} {
		entries, err := os.ReadDir(name)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			names = append(names, filepath.Join(name, e.Name()))
		}
	}
	return names
}
