//go:build process && (darwin || linux)

package catalog_test

import (
	"bytes"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/cli/catalog"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/policy"
	"github.com/zchee/claude-code-model-gateway/internal/worker/modelcache"
)

func TestCatalogDiscoveryOwnership(t *testing.T) {
	const (
		foreign    = "http://other-gateway.example"
		current    = `[{"id":"claude-grok-build","display_name":"Grok build live"}]`
		previous   = `[{"id":"claude-google-ai/gemini-4-neon[1m]","display_name":"Retired row"}]`
		linkTarget = "discovery-target.json"
	)
	type vector struct {
		name, owner, source, first, rows, raw                                        string
		wired, changed, force, fifo, symlink, missingStaging, emptyCanonical, absent bool
	}
	tests := map[string]struct{ vectors []vector }{
		"success: catalog refresh observes cache ownership too": {[]vector{
			{name: "owned stale", owner: "canonical", changed: true},
			{name: "foreign", owner: foreign},
			{name: "absent", absent: true},
			{name: "stand-in", owner: "canonical", source: "fallback"},
		}},
		"success: wired unchanged rows keep a foreign url": {[]vector{
			{name: "equal", owner: foreign, wired: true, rows: current},
			{name: "changed", owner: foreign, wired: true, changed: true},
			{name: "forced after admission", owner: foreign, wired: true, rows: current, force: true, changed: true},
		}},
		"success: malformed or foreign final ownership never writes": {[]vector{
			{name: "invalid", raw: `{"baseUrl":`},
			{name: "trailing JSON", owner: "canonical", raw: `+{"models":[]}`},
			{name: "trailing bytes", owner: "canonical", raw: `+garbage`},
			{name: "non-string", raw: `{"baseUrl":123,"models":[]}`},
			{name: "final foreign", first: "canonical", owner: foreign},
			{name: "oversized", owner: "canonical", raw: "+" + strings.Repeat(" ", 16<<20)},
			{name: "FIFO", fifo: true},
			{name: "empty canonical", emptyCanonical: true},
		}},
		"success: unwired caller ignores a symlink to a canonical cache": {[]vector{{name: "canonical target", owner: "canonical", symlink: true}}},
		"success: canonical final duplicate permits an unwired refresh":  {[]vector{{name: "final canonical", first: foreign, owner: "canonical", changed: true}}},
		"error: missing private staging preserves old bytes":             {[]vector{{name: "staging removed", owner: "canonical", wired: true, missingStaging: true}}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			for _, v := range tt.vectors {
				h := catCLITNewHome(t)
				if v.source == "" {
					v.source = "proxy"
				}
				worker := catCLITHealthy(`{"data":`+current+`}`, catCLITReply{status: http.StatusOK, body: fmt.Sprintf(`{"catalog":%q}`, v.source)})
				_, proxy, public := catCLITServeWorker(t, h, worker)
				setIsolatedCatalogEnv(t, h, public.srv.Listener.Addr().(*net.TCPAddr).Port, worker.srv.Listener.Addr().(*net.TCPAddr).Port, proxy.srv.Listener.Addr().(*net.TCPAddr).Port)
				canonical := "http://127.0.0.1:" + h.env["CODEX_GATEWAY_PORT"]
				if v.wired {
					h.wire(t, canonical)
				}
				if v.emptyCanonical {
					h.env["CODEX_GATEWAY_PORT"] = "not-a-port"
					canonical = ""
				}
				dir := h.path("claude", "cache")
				path := filepath.Join(dir, "gateway-models.json")
				if err := atomicfile.CreateStagingDir(dir, 0o700); err != nil {
					t.Fatal(err)
				}
				if v.rows == "" {
					v.rows = previous
				}
				if v.owner == "canonical" {
					v.owner = canonical
				}
				if v.first == "canonical" {
					v.first = canonical
				}
				first := ""
				if v.first != "" {
					first = fmt.Sprintf(`"baseUrl":%q,`, v.first)
				}
				before := fmt.Sprintf(`{%s"baseUrl":%q,"fetchedAt":100,"models":%s}`+"\n", first, v.owner, v.rows)
				if suffix, ok := strings.CutPrefix(v.raw, "+"); ok {
					before += suffix
				} else if v.raw != "" {
					before = v.raw
				}
				contentPath := path
				var targetBefore os.FileInfo
				if v.symlink {
					contentPath = filepath.Join(dir, linkTarget)
					if err := os.Symlink(linkTarget, path); err != nil {
						t.Fatal(err)
					}
				}
				switch {
				case v.fifo:
					if err := unix.Mkfifo(path, 0o600); err != nil {
						t.Fatal(err)
					}
				case !v.absent:
					if err := os.WriteFile(contentPath, []byte(before), 0o600); err != nil {
						t.Fatal(err)
					}
				}
				if v.symlink {
					var err error
					targetBefore, err = os.Lstat(contentPath)
					if err != nil {
						t.Fatal(err)
					}
				}
				if v.missingStaging {
					if err := os.Remove(filepath.Join(dir, atomicfile.StagingDirName)); err != nil {
						t.Fatal(err)
					}
				}
				entries := catalogDiscoveryEntries(t, dir)
				initial, err := os.Lstat(path)
				if err != nil && !errors.Is(err, os.ErrNotExist) {
					t.Fatal(err)
				}
				project := h.path("project")
				cwdWitness := h.path("proxy-status-cwd")
				if !v.missingStaging {
					h.env["CATALOG_FIXTURE_CWD_WITNESS"] = cwdWitness
					h.mustWrite(t, filepath.Join("state", "bin", "claude-code-proxy"), `#!/bin/sh
pwd -P > "$CATALOG_FIXTURE_CWD_WITNESS"
printf 'Signed in with a ChatGPT account\n'
`, 0o700)
				}
				t.Chdir(project)
				var got catCLITOutcome
				if v.fifo {
					got = runCatalogDiscoveryFIFO(t, h, path)
				} else {
					got = catCLITRun(t, h, true, true)
				}
				if v.missingStaging {
					if got.status != 1 || !strings.Contains(got.stderr, atomicfile.StagingDirName) {
						t.Errorf("%s: exit=%d stderr=%q, want surfaced private staging failure", v.name, got.status, got.stderr)
					}
				} else if got.status != 0 {
					t.Fatalf("%s: exit=%d stderr=%q", v.name, got.status, got.stderr)
				} else {
					assertCatalogStatusCWD(t, cwdWitness, project)
				}
				if v.force {
					if raw, err := os.ReadFile(path); err != nil || string(raw) != before {
						t.Errorf("%s: CLI unforced refresh changed stored bytes, error %v", v.name, err)
					}
					res, err := modelcache.WriteDiscoveryRows(path, canonical, []byte(current), policy.Resolver{}, 200, true)
					if err != nil || res.State != "wrote" {
						t.Errorf("%s: forced publication result %+v, error %v", v.name, res, err)
					}
				}
				if v.changed {
					raw, err := os.ReadFile(path)
					if err != nil {
						t.Errorf("%s: read refreshed cache: %v", v.name, err)
						continue
					}
					// Compare the write notice before inspecting new ownership, including a last-member duplicate.
					if !v.force && !strings.Contains(got.stderr, "discovery cache: wrote 1 models") {
						t.Errorf("%s: no successful discovery write: %q", v.name, got.stderr)
					}
					var gotDoc struct {
						BaseURL   string              `json:"baseUrl"`
						FetchedAt int64               `json:"fetchedAt"`
						Models    []map[string]string `json:"models"`
					}
					if err := json.Unmarshal(raw, &gotDoc); err != nil {
						t.Errorf("%s: refreshed cache is not one valid JSON document: %v", v.name, err)
						continue
					}
					if gotDoc.BaseURL != canonical || gotDoc.FetchedAt <= 100 || v.force && gotDoc.FetchedAt != 200 {
						t.Errorf("%s: baseUrl=%q fetchedAt=%d; want canonical %q and replacement timestamp (force=%t)", v.name, gotDoc.BaseURL, gotDoc.FetchedAt, canonical, v.force)
					}
					want := []map[string]string{{"id": "claude-grok-build", "display_name": "Grok build live"}}
					if diff := gocmp.Diff(want, gotDoc.Models); diff != "" {
						t.Errorf("%s: models (-want +got):\n%s", v.name, diff)
					}
					continue
				}
				after, err := os.Lstat(path)
				if v.absent {
					if !errors.Is(err, os.ErrNotExist) {
						t.Errorf("%s: cache was created: stat error %v", v.name, err)
					}
				} else if err != nil || !os.SameFile(initial, after) || initial.Mode() != after.Mode() {
					t.Errorf("%s: cache identity or type changed: %v -> %v, %v", v.name, initial, after, err)
				}
				if v.symlink {
					if strings.Contains(got.stderr, "discovery cache: wrote") {
						t.Errorf("%s: unwired refresh reported publication: %q", v.name, got.stderr)
					}
					if dest, err := os.Readlink(path); err != nil || dest != linkTarget {
						t.Errorf("%s: link target=%q, err=%v; want %q", v.name, dest, err, linkTarget)
					}
					targetAfter, err := os.Lstat(contentPath)
					if err != nil || !targetAfter.Mode().IsRegular() || !os.SameFile(targetBefore, targetAfter) || targetBefore.Mode() != targetAfter.Mode() || targetBefore.Size() != targetAfter.Size() {
						t.Fatalf("%s: target identity, type, mode or size changed: before=%v after=%v err=%v", v.name, targetBefore, targetAfter, err)
					}
				}
				if !v.absent && !v.fifo {
					raw, err := os.ReadFile(contentPath)
					if err != nil || string(raw) != before {
						t.Errorf("%s: original %d bytes changed (%d bytes, err %v)", v.name, len(before), len(raw), err)
					}
				}
				if diff := gocmp.Diff(entries, catalogDiscoveryEntries(t, dir)); diff != "" {
					t.Errorf("%s: cache directory entries (-before +after):\n%s", v.name, diff)
				}
			}
		})
	}
}

const catalogDiscoveryFIFOHelper = "catalog-discovery-fifo"

type catalogFIFOResult struct {
	Status         int
	Stdout, Stderr string
}

func TestGatewayFixtureHelper(t *testing.T) {
	gatewaytest.DispatchHelper(t, map[string]gatewaytest.HelperFunc{catalogDiscoveryFIFOHelper: catalogDiscoveryFIFOChild})
}

// runCatalogDiscoveryFIFO runs the complete CLI in a bounded, owned helper. No process opens a writer.
func runCatalogDiscoveryFIFO(t *testing.T, h *catCLITHome, fifo string) catCLITOutcome {
	t.Helper()
	if info, err := os.Lstat(fifo); err != nil || info.Mode()&os.ModeNamedPipe == 0 {
		t.Fatalf("catalog FIFO fixture missing or wrong type: %v, %v", info, err)
	}
	env := gatewaytest.NewEnv(h.path("home"), nil, nil, h.env)
	ready, result := h.path("fifo-ready"), h.path("fifo-result")
	cmd, err := env.HelperCommand(t, catalogDiscoveryFIFOHelper, ready, result)
	if err != nil {
		t.Fatal(err)
	}
	var transcript bytes.Buffer
	cmd.Stdout, cmd.Stderr = &transcript, &transcript
	runErr := env.RunFixtureWithin(cmd, 10*time.Second)
	if raw, err := os.ReadFile(ready); err != nil || string(raw) != "ready\n" {
		t.Fatalf("catalog FIFO helper did not reach the invocation: ready=%q read=%v run=%v output=%q", raw, err, runErr, transcript.String())
	}
	if runErr != nil {
		t.Fatalf("catalog FIFO invocation did not complete (helper joined): %v; %s", runErr, transcript.String())
	}
	raw, err := os.ReadFile(result)
	if err != nil {
		t.Fatalf("catalog FIFO helper returned no result: %v", err)
	}
	var out catalogFIFOResult
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("invalid catalog FIFO helper result: %v", err)
	}
	if strings.Contains(out.Stderr, "discovery cache: wrote") {
		t.Errorf("catalog FIFO invocation reported a publication: %s", out.Stderr)
	}
	return catCLITOutcome{status: out.Status, stdout: out.Stdout, stderr: out.Stderr}
}

func catalogDiscoveryFIFOChild(t testing.TB, args []string) {
	if len(args) != 2 {
		t.Fatal("expected readiness and result paths")
	}
	h := &catCLITHome{dir: filepath.Dir(os.Getenv("HOME")), env: map[string]string{}}
	for _, entry := range os.Environ() {
		if key, value, ok := strings.Cut(entry, "="); ok {
			h.env[key] = value
		}
	}
	t.Chdir(h.path("project"))
	var stdout, stderr bytes.Buffer
	call := catCLITCallFor(h, true, true, &stdout, &stderr)
	if err := os.WriteFile(args[0], []byte("ready\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	status := catalog.Run(t.Context(), call, true, true)
	raw, err := json.Marshal(catalogFIFOResult{Status: status, Stdout: stdout.String(), Stderr: stderr.String()})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(args[1], raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func catalogDiscoveryEntries(t *testing.T, dir string) []string {
	t.Helper()
	var names []string
	for _, p := range []string{dir, filepath.Join(dir, atomicfile.StagingDirName)} {
		entries, err := os.ReadDir(p)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			names = append(names, filepath.Join(p, e.Name()))
		}
	}
	return names
}
