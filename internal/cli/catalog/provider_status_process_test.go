//go:build process && (darwin || linux)

package catalog_test

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	gwcatalog "github.com/zchee/claude-code-model-gateway/internal/catalog"
	"github.com/zchee/claude-code-model-gateway/internal/cli/catalog"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

const (
	catalogKeyMissingLine = "API key configured: false"
	catalogStatusLimit    = 1 << 20
)

type catalogStatusCase struct {
	name, provider, stdout, stderr, state, readyCheck string
	exit                                              int
	exact                                             bool
}

func TestProviderStatusProcess(t *testing.T) {
	tests := map[string]struct{ providers map[string]string }{
		"success: catalog reads both api-key status protocols": {map[string]string{"gemini": "Gemini API", "ollama": "Ollama Cloud"}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			for p, label := range tt.providers {
				for _, v := range []catalogStatusCase{
					{name: "configured", provider: p, stdout: "API key configured: true\n", state: "ready", readyCheck: "API key presence and " + label + " settings"},
					{name: "missing", provider: p, exit: 2, stdout: catalogKeyMissingLine + "\n", state: "auth-missing"},
					{name: "invalid", provider: p, exit: 2, stdout: "fixture invalid setting", state: "config-invalid"},
					{name: "empty", provider: p, exit: 2, state: "config-invalid"},
				} {
					checkCatalogStatus(t, v)
				}
			}
		})
	}
}

func TestProviderStatusProcessBoundaries(t *testing.T) {
	tests := map[string]struct {
		providers  []string
		boundaries bool
	}{
		"error: only complete stdout lines distinguish missing keys": {[]string{"gemini", "ollama"}, true},
		"error: exit two marker is provider specific":                {[]string{"vertex", "kimi", "google-ai"}, false},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			for _, p := range tt.providers {
				if tt.boundaries {
					for _, v := range catalogStatusBoundaries(p) {
						checkCatalogStatus(t, v)
					}
				} else {
					state := "auth-unknown"
					if p == "vertex" {
						state = "config-invalid"
					}
					checkCatalogStatus(t, catalogStatusCase{provider: p, exit: 2, stdout: catalogKeyMissingLine + "\n", state: state})
				}
			}
		})
	}
}

func catalogStatusBoundaries(provider string) []catalogStatusCase {
	mk := func(name, stdout, stderr, state string) catalogStatusCase {
		return catalogStatusCase{name: name, provider: provider, stdout: stdout, stderr: stderr, state: state, exit: 2, exact: true}
	}
	var vectors []catalogStatusCase
	for _, sep := range []string{"\n", "\r", "\r\n", " ", " "} {
		vectors = append(vectors, mk(fmt.Sprintf("separator %q", sep), "fixture-prefix"+sep+catalogKeyMissingLine+sep+"fixture-suffix", "", "auth-missing"))
	}
	prefix := strings.Repeat("x", catalogStatusLimit-1-len(catalogKeyMissingLine)) + "\n" + catalogKeyMissingLine
	return append(vectors,
		mk("EOF", "fixture-prefix\n"+catalogKeyMissingLine, "", "auth-missing"),
		mk("prefix", "fixture-prefix "+catalogKeyMissingLine+"\n", "", "config-invalid"),
		mk("suffix", catalogKeyMissingLine+" fixture-suffix\n", "", "config-invalid"),
		mk("stderr only", "", catalogKeyMissingLine, "config-invalid"),
		mk("stdout exactly at limit", prefix, "", "auth-missing"),
		mk("stderr exactly at limit", catalogKeyMissingLine, prefix, "auth-missing"),
		mk("stdout overflow", prefix+"x", "", "auth-unknown"),
		mk("stderr overflow", catalogKeyMissingLine, prefix+"x", "auth-unknown"),
	)
}

func checkCatalogStatus(t *testing.T, v catalogStatusCase) {
	t.Helper()
	models := map[string][]string{
		"gemini":    {"gemini/gemini-4-carbon", "gemini/gemini-4-neon"},
		"ollama":    {"ollama/gemma4:31b", "ollama/glm-5.3-flash"},
		"vertex":    {"gemini-4-argon", "gemini-4-carbon"},
		"kimi":      {"kimi-k3"},
		"google-ai": {"google-ai/gemini-4-carbon"},
	}[v.provider]
	var proxyRows, ids []string
	for _, model := range models {
		proxyRows = append(proxyRows, fmt.Sprintf(`{"id":%q,"display_name":%q}`, model, model+" ("+v.provider+")"))
		ids = append(ids, "claude-"+model)
	}
	h := catCLITNewHome(t)
	healthy := catCLITReply{status: http.StatusOK, body: `{"ok":true,"version":"` + catCLITVersion + `","catalog":"proxy"}`}
	worker := catCLITHealthy(catCLITListing(ids...), healthy)
	proxy := catCLITHealthy(`{"data":[`+strings.Join(proxyRows, ",")+`]}`, healthy)
	public := new(catCLITShim)
	wp, pp, gp := worker.start(t), proxy.start(t), public.start(t)
	setIsolatedCatalogEnv(t, h, gp, wp, pp)
	if v.provider == "vertex" {
		h.env["CCP_VERTEX_PROJECT"] = "fixture-project"
	}
	witness := h.path("provider-argv")
	cwdWitness := h.path("provider-cwd")
	pidWitness := h.path("provider-pid")
	quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'" }
	stdout, stderr := v.stdout, v.stderr
	if !v.exact && (stdout != "" || stderr != "") {
		stdout = "fixture-status-private-stdout\n" + stdout
		stderr = "fixture-status-private-stderr\n" + stderr
	}
	stdoutPrefix, stderrPrefix := stdout, stderr
	var afterOutput string
	var watch *catalogOverflowWatch
	if len(stdout) > catalogStatusLimit || len(stderr) > catalogStatusLimit {
		ack, release := h.path("provider-ack"), h.path("provider-release")
		watch = new(newCatalogOverflowWatch(t, pidWitness, ack, release))
		var suffix, redirect string
		if len(stdout) > catalogStatusLimit {
			stdoutPrefix, suffix = stdout[:catalogStatusLimit], stdout[catalogStatusLimit:]
		} else {
			stderrPrefix, suffix = stderr[:catalogStatusLimit], stderr[catalogStatusLimit:]
			redirect = " >&2"
		}
		if len(suffix) != 1 {
			t.Fatalf("overflow fixture suffix has %d bytes, want one", len(suffix))
		}
		afterOutput = fmt.Sprintf(`printf '%%s\n' "$$" > %s
IFS= read -r ack < %s
[ "$ack" = go ] || exit 2
printf '%%s' %s%s
IFS= read -r released < %s
`, quote(pidWitness), quote(ack), quote(suffix), redirect, quote(release))
	}
	script := fmt.Sprintf(`#!/bin/sh
case "$1" in
  --version) printf 'claude-code-proxy 1.0.0\n'; exit 0 ;;
  codex) exit 0 ;;
esac
printf '%%s\n' "$@" >> %s
pwd -P >> %s
printf '%%s' %s
printf '%%s' %s >&2
%sexit %d
`, quote(witness), quote(cwdWitness), quote(stdoutPrefix), quote(stderrPrefix), afterOutput, v.exit)
	h.mustWrite(t, filepath.Join("state", "bin", "claude-code-proxy"), script, 0o700)
	project := h.path("project")
	t.Chdir(project)
	var got catCLITOutcome
	if watch == nil {
		got = catCLITRun(t, h, true, true)
	} else {
		observation := make(chan error, 1)
		go func(done chan<- error) { done <- watch.observe(t.Context()) }(observation)
		defer func() {
			if observation != nil {
				<-observation
			}
		}()
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
		defer cancel()
		var out, log bytes.Buffer
		call := catCLITCallFor(h, true, true, &out, &log)
		status := catalog.Run(ctx, call, true, true)
		err := <-observation
		observation = nil
		if err != nil {
			t.Error(err)
		}
		assertCatalogStatusReaped(t, pidWitness)
		got = catCLITOutcome{status: status, stdout: out.String(), stderr: log.String()}
	}
	assertCatalogStatusCWD(t, cwdWitness, project)
	if got.status != 0 {
		t.Fatalf("%s %s: catalog exit %d: %q", v.provider, v.name, got.status, got.stderr)
	}
	argv, err := os.ReadFile(witness)
	if err != nil {
		t.Fatalf("%s %s: status process was not witnessed: %v", v.provider, v.name, err)
	}
	if diff := gocmp.Diff(v.provider+"\nauth\nstatus\n", string(argv)); diff != "" {
		t.Errorf("%s %s: status argv (-want +got):\n%s", v.provider, v.name, diff)
	}
	var doc struct {
		Providers map[string]gwcatalog.Readiness `json:"providers"`
	}
	if err := json.Unmarshal([]byte(got.stdout), &doc); err != nil {
		t.Fatalf("%s %s: invalid catalog JSON: %v", v.provider, v.name, err)
	}
	p, found := doc.Providers[v.provider]
	if !found || p.Ready != (v.state == "ready") || p.State != v.state || v.readyCheck != "" && !strings.Contains(p.Message, v.readyCheck) {
		t.Errorf("%s %s exit=%d output bytes=%d/%d: readiness %+v (present=%t), want %s and check %q", v.provider, v.name, v.exit, len(v.stdout), len(v.stderr), p, found, v.state, v.readyCheck)
	}
	for _, stream := range []string{stdout, stderr} {
		for line := range strings.FieldsFuncSeq(stream, func(r rune) bool { return strings.ContainsRune("\n\r  ", r) }) {
			private := line[:min(len(line), 128)]
			if strings.Contains(got.stdout, private) || strings.Contains(got.stderr, private) || strings.Contains(p.Message, private) {
				t.Errorf("%s %s: catalog echoed child diagnostic bytes", v.provider, v.name)
			}
		}
	}
}

func assertCatalogStatusCWD(t *testing.T, witness, project string) {
	t.Helper()
	cwd, err := os.ReadFile(witness)
	if err != nil {
		t.Fatalf("status cwd not witnessed: %v", err)
	}
	physical, err := filepath.EvalSymlinks(project)
	if err != nil {
		t.Fatal(err)
	}
	if string(cwd) != physical+"\n" {
		t.Errorf("status physical cwd=%q, want %q", cwd, physical+"\n")
	}
}

func assertCatalogStatusReaped(t *testing.T, witness string) {
	t.Helper()
	raw, err := os.ReadFile(witness)
	if err != nil {
		t.Fatalf("overflow status PID not witnessed: %v", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || pid <= 1 || pid == os.Getpid() {
		t.Fatalf("invalid overflow fixture PID: %q", raw)
	}
	// Signal zero distinguishes a reaped child from a still-running or zombie child without signalling it.
	if err := unix.Kill(pid, 0); !errors.Is(err, unix.ESRCH) {
		t.Errorf("overflow status PID %d still exists when catalog returned: %v", pid, err)
	}
}

func setIsolatedCatalogEnv(t *testing.T, h *catCLITHome, public, worker, proxy int) {
	t.Helper()
	for _, p := range []int{public, worker, proxy} {
		if p <= 0 || p == 18764 || p == 18765 || public == worker || public == proxy || worker == proxy {
			t.Fatalf("unsafe fixture public/worker/proxy ports %d/%d/%d", public, worker, proxy)
		}
	}
	if h.env["HOME"] != h.path("home") {
		t.Fatal("catalog fixture lacks isolated HOME")
	}
	env := gatewaytest.NewEnv(h.path("home"), nil, nil, h.env)
	maps.Copy(h.env, env)
	h.env["CCP_CONFIG_DIR"] = h.path("home", "proxy-config")
	h.env["CODEX_GATEWAY_PORT"] = strconv.Itoa(public)
	h.env["CODEX_GATEWAY_WORKER_PORT"] = strconv.Itoa(worker)
	h.env["CODEX_GATEWAY_PROXY_PORT"] = strconv.Itoa(proxy)
}
