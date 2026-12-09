//go:build process && (darwin || linux)

package doctor_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

const (
	doctorKeyMissingLine    = "API key configured: false"
	doctorStatusOutputLimit = 1 << 20
)

type doctorStatusCase struct {
	name, provider, stdout, stderr, status string
	exit                                   int
	need, reject                           []string
}

func TestProviderStatusOutput(t *testing.T) {
	const invalid = "NOT CONFIGURED ("
	const missing = "MISSING ("
	tests := map[string]struct{ vectors []doctorStatusCase }{
		"success: plan status uses oauth": {[]doctorStatusCase{
			{provider: "antigravity", status: "authenticated"},
			{provider: "antigravity", exit: 1, status: missing, need: []string{"Google AI Ultra plan", "antigravity auth login"}},
		}},
		"error: plan exit two never means missing key": {},
		"error: api missing key is reported from stdout only": {[]doctorStatusCase{
			{provider: "gemini", exit: 2, stdout: "API version: v1beta\n" + doctorKeyMissingLine + "\nFixture summary", status: missing, need: []string{"Gemini API", "CCP_GEMINI_API_KEY"}},
			{provider: "gemini", exit: 2, stderr: doctorKeyMissingLine, status: invalid},
			{provider: "gemini", exit: 2, stdout: "prefix " + doctorKeyMissingLine, status: invalid},
			{provider: "gemini", exit: 2, stdout: doctorKeyMissingLine + " suffix", status: invalid},
			{provider: "gemini", exit: 2, status: invalid},
			{provider: "gemini", exit: 2, stdout: "Invalid Gemini API setting CCP_GEMINI_API_VERSION: must be v1 or v1beta\n", status: invalid},
			{provider: "gemini", exit: 2, stdout: "Invalid Gemini API setting CCP_GEMINI_BASE_URL: Cloud Code PA belongs to the antigravity provider; use antigravity.baseUrl or CCP_ANTIGRAVITY_BASE_URL for that provider\n", status: invalid},
		}},
		"error: ollama is not signed out when disabled": {[]doctorStatusCase{
			{provider: "ollama", exit: 2, stdout: doctorKeyMissingLine + "\n", status: missing, need: []string{"Ollama Cloud", "CCP_OLLAMA_API_KEY"}},
			{provider: "ollama", exit: 2, stdout: "Invalid Ollama Cloud setting CCP_OLLAMA_BASE_URL: must use https (plain http only for a loopback host)\n", status: invalid},
			{provider: "ollama", exit: 2, stdout: "Ollama Cloud is turned off by CCP_OLLAMA_ENABLED or ollama.enabled in config.json; set CCP_OLLAMA_ENABLED=1 to turn it on\n", status: invalid},
		}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			for _, v := range tt.vectors {
				checkDoctorStatus(t, v)
			}
			if len(tt.vectors) != 0 {
				return
			}
			for _, stdout := range []string{"", "stored sign-in uses another client", doctorKeyMissingLine + "\n"} {
				checkDoctorStatus(t, doctorStatusCase{
					provider: "antigravity", exit: 2, stdout: stdout, status: invalid,
					need: []string{"Google AI Ultra plan", "antigravity auth login", "antigravity auth status", "CCP_ANTIGRAVITY_CLIENT_ID", "CCP_ANTIGRAVITY_CLIENT_SECRET", "CCP_ANTIGRAVITY_BASE_URL", "CCP_ANTIGRAVITY_USER_AGENT", "antigravity section"}, reject: []string{"Vertex", "gcloud", "google-ai", "GOOGLE_AI"},
				})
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
					for _, v := range doctorStatusBoundaries(p) {
						checkDoctorStatus(t, v)
					}
				} else {
					want := "status unavailable"
					if p == "vertex" {
						want = "NOT CONFIGURED ("
					}
					checkDoctorStatus(t, doctorStatusCase{provider: p, exit: 2, stdout: doctorKeyMissingLine + "\n", status: want})
				}
			}
		})
	}
}

func doctorStatusBoundaries(provider string) []doctorStatusCase {
	mk := func(name, stdout, stderr, status string) doctorStatusCase {
		return doctorStatusCase{name: name, provider: provider, exit: 2, stdout: stdout, stderr: stderr, status: status}
	}
	var vectors []doctorStatusCase
	for _, sep := range []string{"\n", "\r", "\r\n", " ", " "} {
		vectors = append(vectors, mk(fmt.Sprintf("separator %q", sep), "fixture-prefix"+sep+doctorKeyMissingLine+sep+"fixture-suffix", "", "MISSING ("))
	}
	prefix := strings.Repeat("x", doctorStatusOutputLimit-1-len(doctorKeyMissingLine)) + "\n" + doctorKeyMissingLine
	return append(vectors,
		mk("EOF", "fixture-prefix\n"+doctorKeyMissingLine, "", "MISSING ("),
		mk("prefixed", "fixture-prefix "+doctorKeyMissingLine+"\n", "", "NOT CONFIGURED ("),
		mk("suffixed", doctorKeyMissingLine+" fixture-suffix\n", "", "NOT CONFIGURED ("),
		mk("stderr only", "", doctorKeyMissingLine, "NOT CONFIGURED ("),
		mk("stdout exactly at limit", prefix, "", "MISSING ("),
		mk("stderr exactly at limit", doctorKeyMissingLine, prefix, "MISSING ("),
		mk("stdout overflow", prefix+"x", "", "status unavailable"),
		mk("stderr overflow", doctorKeyMissingLine, prefix+"x", "status unavailable"),
	)
}

func checkDoctorStatus(t *testing.T, v doctorStatusCase) {
	t.Helper()
	model := map[string]string{"gemini": "gemini/gemini-4-carbon", "ollama": "ollama/gemma4:31b", "antigravity": "antigravity/gemini-4-carbon", "vertex": "gemini-4-argon", "kimi": "kimi-k3", "google-ai": "google-ai/gemini-4-carbon"}[v.provider]
	listing := fmt.Sprintf(`{"data":[{"id":"%s","display_name":"%s (%s)"}]}`, model, model, v.provider)
	f := docCliTNewFixture(t, docCliTOptions{proxyModelsBody: listing, missingClaudeBin: true})
	if v.provider == "vertex" {
		f.env["CCP_VERTEX_PROJECT"] = "fixture-project"
	}
	requireDoctorStatusPorts(t, f)
	if f.env["HOME"] != f.home || !filepath.IsAbs(f.project) || !strings.HasPrefix(f.project, f.root+string(filepath.Separator)) {
		t.Fatal("doctor fixture lacks isolated home/project paths")
	}
	witness := filepath.Join(f.root, "provider-argv")
	cwdWitness := filepath.Join(f.root, "provider-cwd")
	pidWitness := filepath.Join(f.root, "provider-pid")
	stdout, stderr := v.stdout, v.stderr
	if v.name == "" && (stdout != "" || stderr != "") {
		stdout = "fixture-status-private-stdout\n" + stdout
		stderr = "fixture-status-private-stderr\n" + stderr
	}
	stdoutPrefix, stderrPrefix := stdout, stderr
	var afterOutput string
	var watch *doctorOverflowWatch
	if len(stdout) > doctorStatusOutputLimit || len(stderr) > doctorStatusOutputLimit {
		ack, release := filepath.Join(f.root, "provider-ack"), filepath.Join(f.root, "provider-release")
		watch = new(newDoctorOverflowWatch(t, pidWitness, ack, release))
		var suffix, redirect string
		if len(stdout) > doctorStatusOutputLimit {
			stdoutPrefix, suffix = stdout[:doctorStatusOutputLimit], stdout[doctorStatusOutputLimit:]
		} else {
			stderrPrefix, suffix = stderr[:doctorStatusOutputLimit], stderr[doctorStatusOutputLimit:]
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
`, docCliTShellQuote(pidWitness), docCliTShellQuote(ack), docCliTShellQuote(suffix), redirect, docCliTShellQuote(release))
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
`, docCliTShellQuote(witness), docCliTShellQuote(cwdWitness), docCliTShellQuote(stdoutPrefix), docCliTShellQuote(stderrPrefix), afterOutput, v.exit)
	bin := filepath.Join(f.stateDir, "bin", "claude-code-proxy")
	docCliTWriteFile(t, bin, script, 0o700)
	t.Chdir(f.project)
	limit := 10 * time.Second
	if watch != nil {
		limit = 25 * time.Second
	}
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	defer cancel()
	var observation chan error
	if watch != nil {
		observation = make(chan error, 1)
		go func() { observation <- watch.observe(t.Context()) }()
	}
	_, completed := docCliTRun(t, ctx, f.call())
	if observation != nil {
		if err := <-observation; err != nil {
			t.Error(err)
		}
		assertDoctorStatusReaped(t, pidWitness)
	}
	if !completed {
		t.Fatal("doctor did not complete")
	}
	assertDoctorStatusCWD(t, cwdWitness, f.project)
	argv, err := os.ReadFile(witness)
	if err != nil {
		t.Fatalf("%s %s: status process was not witnessed: %v", v.provider, v.name, err)
	}
	if diff := gocmp.Diff(v.provider+"\nauth\nstatus\n", string(argv)); diff != "" {
		t.Errorf("%s %s: status argv (-want +got):\n%s", v.provider, v.name, diff)
	}
	output := f.log.String() + f.output.String() + f.errs.String()
	var detail string
	prefix := "proxy " + v.provider + " auth: "
	for line := range strings.SplitSeq(output, "\n") {
		if rest, ok := strings.CutPrefix(line, prefix); ok {
			detail = rest
			break
		}
	}
	if strings.HasSuffix(v.status, "(") && !strings.HasPrefix(detail, v.status) || !strings.HasSuffix(v.status, "(") && detail != v.status {
		t.Errorf("%s %s exit=%d output bytes=%d/%d: doctor status %q, want %q", v.provider, v.name, v.exit, len(v.stdout), len(v.stderr), detail, v.status)
	}
	for _, text := range v.need {
		if !strings.Contains(detail, text) {
			t.Errorf("%s %s: missing remedy %q in %q", v.provider, v.name, text, detail)
		}
	}
	for _, text := range v.reject {
		if strings.Contains(detail, text) {
			t.Errorf("%s %s: obsolete remedy %q in %q", v.provider, v.name, text, detail)
		}
	}
	for _, stream := range []string{stdout, stderr} {
		for line := range strings.FieldsFuncSeq(stream, func(r rune) bool { return strings.ContainsRune("\n\r  ", r) }) {
			// A writer that leaks just the retained prefix of a large line must fail too.
			private := line[:min(len(line), 128)]
			for _, visible := range []string{f.log.String(), f.output.String(), f.errs.String()} {
				if strings.Contains(visible, private) {
					t.Errorf("%s %s: doctor echoed child diagnostic bytes", v.provider, v.name)
				}
			}
		}
	}
}

func assertDoctorStatusCWD(t *testing.T, witness, project string) {
	t.Helper()
	raw, err := os.ReadFile(witness)
	if err != nil {
		t.Fatalf("status cwd not witnessed: %v", err)
	}
	want, err := filepath.EvalSymlinks(project)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(raw); got != want+"\n" {
		t.Errorf("status physical cwd=%q, want %q", got, want+"\n")
	}
}

// stageDoctorVersionCWD adds a physical cwd witness without changing the existing fixture's status replies.
func stageDoctorVersionCWD(t *testing.T, f *docCliTFixture) string {
	t.Helper()
	witness := filepath.Join(f.root, "proxy-version-cwd")
	bin := filepath.Join(f.stateDir, "bin", "claude-code-proxy")
	raw, err := os.ReadFile(bin)
	if err != nil {
		t.Fatalf("read staged proxy: %v", err)
	}
	shebang, rest, ok := strings.Cut(string(raw), "\n")
	if !ok || shebang != "#!/bin/sh" {
		t.Fatal("staged proxy is not the shell fixture")
	}
	script := shebang + "\nif [ \"$1\" = --version ]; then pwd -P > " + docCliTShellQuote(witness) + "; fi\n" + rest
	docCliTWriteFile(t, bin, script, 0o700)
	return witness
}

func requireDoctorStatusPorts(t *testing.T, f *docCliTFixture) {
	t.Helper()
	seen := make(map[string]bool)
	for _, p := range []string{f.public.port, f.listing.port, f.proxy.port} {
		if p == "" || p == "0" || p == "18764" || p == "18765" || seen[p] {
			t.Fatalf("unsafe fixture public/worker/proxy ports %q/%q/%q", f.public.port, f.listing.port, f.proxy.port)
		}
		seen[p] = true
	}
}

func assertDoctorStatusReaped(t *testing.T, witness string) {
	t.Helper()
	raw, err := os.ReadFile(witness)
	if err != nil {
		t.Fatalf("overflow status PID not witnessed: %v", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || pid <= 1 || pid == os.Getpid() {
		t.Fatalf("invalid overflow fixture PID: %q", raw)
	}
	// Signal zero checks existence, including a zombie; it delivers no signal.
	if err := unix.Kill(pid, 0); !errors.Is(err, unix.ESRCH) {
		t.Errorf("overflow status PID %d still exists when doctor returned: %v", pid, err)
	}
}
