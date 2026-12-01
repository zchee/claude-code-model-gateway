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

//go:build process && (linux || darwin)

package ensure_test

import (
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/ensure"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// TestEnsureDiscoveryCacheCustomConfigDir verifies that ensure writes gateway-models.json under CLAUDE_CONFIG_DIR instead of HOME/.claude.
func TestEnsureDiscoveryCacheCustomConfigDir(t *testing.T) {
	gtEnv := gatewaytest.NewEnv(t.TempDir(), nil, nil, nil)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/healthz":
			_, _ = io.WriteString(w, `{"ok":true,"version":"1.2.3","models":1,"proxyRecovery":true}`)
		case "/v1/models":
			_, _ = io.WriteString(w, `{"data":[{"id":"claude-gpt-6-astra[1m]","display_name":"GPT-6 Astra (Codex)"}]}`)
		default:
			http.NotFound(w, r)
		}
	})
	shimURL := gtEnv.StartUpstream(t, handler)
	proxyURL := gtEnv.StartUpstream(t, handler)
	shimPort := setupCliTPortFromURL(t, shimURL)
	proxyPort := setupCliTPortFromURL(t, proxyURL)

	f := setupCliTNewEnsureFixture(t)
	customConfigDir := filepath.Join(f.home, "custom-claude-config")
	f.env["CLAUDE_CONFIG_DIR"] = customConfigDir
	f.env["CODEX_GATEWAY_PORT"] = shimPort
	f.env["CODEX_GATEWAY_WORKER_PORT"] = shimPort
	f.env["CODEX_GATEWAY_PROXY_PORT"] = proxyPort
	setupCliTWriteFile(t, f.proxyBin, "#!/bin/sh\necho 0.2.0\n", 0o700)
	setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":`+fmt.Sprintf("%q", shimURL)+`}}`+"\n", 0o600)

	lc := setupCliTBaseLifecycle()
	code, ok := setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), lc), f.call(), false)
	if !ok {
		return
	}
	if diff := gocmp.Diff(0, code); diff != "" {
		t.Fatalf("ensure exit code (-want +got):\n%s; stderr=%q", diff, f.stderr.String())
	}

	customCachePath := filepath.Join(customConfigDir, "cache", "gateway-models.json")
	raw, err := os.ReadFile(customCachePath)
	if err != nil {
		t.Fatalf("read custom discovery cache %s: %v", customCachePath, err)
	}
	var doc struct {
		BaseURL   string `json:"baseUrl"`
		FetchedAt int64  `json:"fetchedAt"`
		Models    []struct {
			ID          string `json:"id"`
			DisplayName string `json:"display_name"`
		} `json:"models"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal discovery cache %s: %v\nraw=%s", customCachePath, err, raw)
	}
	if diff := gocmp.Diff(shimURL, doc.BaseURL); diff != "" {
		t.Errorf("baseUrl mismatch (-want +got):\n%s", diff)
	}
	if doc.FetchedAt <= 0 {
		t.Errorf("fetchedAt = %d; want positive numeric timestamp", doc.FetchedAt)
	}
	wantModels := []struct {
		ID          string `json:"id"`
		DisplayName string `json:"display_name"`
	}{{ID: "claude-gpt-6-astra[1m]", DisplayName: "GPT-6 Astra (Codex)"}}
	if diff := gocmp.Diff(wantModels, doc.Models); diff != "" {
		t.Errorf("models mismatch (-want +got):\n%s", diff)
	}

	defaultCachePath := filepath.Join(f.home, ".claude", "cache", "gateway-models.json")
	if _, statErr := os.Stat(defaultCachePath); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("default discovery cache %s must stay absent when CLAUDE_CONFIG_DIR is overridden, stat err=%v", defaultCachePath, statErr)
	}
}
