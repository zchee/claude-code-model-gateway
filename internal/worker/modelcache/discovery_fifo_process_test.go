//go:build process

package modelcache_test

import (
	"bytes"
	json "encoding/json/v2"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/worker/modelcache"
	"github.com/zchee/claude-code-model-gateway/internal/worker/route"
	"github.com/zchee/claude-code-model-gateway/internal/worker/sentry"
)

const (
	discoveryFIFOWithProcess      = true
	modelcacheDiscoveryFIFOHelper = "modelcache-discovery-fifo"
)

func runModelcacheDiscoveryFIFO(t *testing.T, home string, force bool) (modelcache.DiscoverySyncResult, error) {
	t.Helper()
	env := gatewaytest.NewEnv(home, nil, nil, nil)
	env["MODEL_GATEWAY_STATE_DIR"] = filepath.Join(home, ".claude", "model-gateway")
	env["CCP_CONFIG_DIR"] = filepath.Join(home, "proxy-config")
	seen := map[string]bool{}
	for _, key := range []string{"CODEX_GATEWAY_PORT", "CODEX_GATEWAY_WORKER_PORT", "CODEX_GATEWAY_PROXY_PORT"} {
		endpoint := env.StartUpstream(t, http.NotFoundHandler())
		u, err := url.Parse(endpoint)
		if err != nil {
			t.Fatal(err)
		}
		port := u.Port()
		if port == "" || port == "0" || port == "18764" || port == "18765" || seen[port] {
			t.Fatalf("unsafe isolated FIFO fixture port %q", port)
		}
		seen[port] = true
		env[key] = port
	}
	ready, result := filepath.Join(home, "fifo-ready"), filepath.Join(home, "fifo-result")
	cmd, err := env.HelperCommand(t, modelcacheDiscoveryFIFOHelper, ready, result, strconv.FormatBool(force))
	if err != nil {
		t.Fatal(err)
	}
	var transcript bytes.Buffer
	cmd.Stdout, cmd.Stderr = &transcript, &transcript
	runErr := env.RunFixtureWithin(cmd, 10*time.Second)
	if raw, err := os.ReadFile(ready); err != nil || string(raw) != "ready\n" {
		t.Fatalf("modelcache FIFO helper did not reach the invocation: ready=%q read=%v run=%v output=%q", raw, err, runErr, transcript.String())
	}
	if runErr != nil {
		t.Fatalf("modelcache FIFO invocation did not complete (helper joined): %v; %s", runErr, transcript.String())
	}
	raw, err := os.ReadFile(result)
	if err != nil {
		t.Fatalf("modelcache FIFO helper returned no result: %v", err)
	}
	var got modelcache.DiscoverySyncResult
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("invalid modelcache FIFO result: %v", err)
	}
	return got, nil
}

func modelcacheDiscoveryFIFOChild(t testing.TB, args []string) {
	if len(args) != 3 {
		t.Fatal("expected readiness path, result path, and force")
	}
	force, err := strconv.ParseBool(args[2])
	if err != nil {
		t.Fatal(err)
	}
	pathResolver := paths.New(os.LookupEnv, os.UserHomeDir, os.Getwd)
	c, err := modelcache.New(modelcache.Options{
		Lookup: os.LookupEnv, Paths: pathResolver, Client: &http.Client{}, Routes: &route.Store{}, Sentry: &sentry.State{},
		DefaultBaseURL: "http://127.0.0.1:" + os.Getenv("CODEX_GATEWAY_PORT"), EffectiveBaseURL: baseURLFunc(""),
		CurrentPins: func() map[string]string { t.Error("ineligible FIFO caused a pin read"); return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(args[0], []byte("ready\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := c.SyncDiscoveryCache(force)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(args[1], raw, 0o600); err != nil {
		t.Fatal(err)
	}
}
