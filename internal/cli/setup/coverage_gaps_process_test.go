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

package setup_test

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/setup"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/release"
	"github.com/zchee/claude-code-model-gateway/internal/upstreamstate"
)

type setupCliTRoundTripFunc func(*http.Request) (*http.Response, error)

func (fn setupCliTRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

func TestSetupClearsUpstreamRecordsOnSuccessOnly(t *testing.T) {
	tests := map[string]struct {
		startOutcome  launch.Outcome
		wantCode      int
		wantCleared   bool
		wantErrSubstr string
	}{
		"success: setup clears blocked and unavailable records only after Start succeeds": {
			startOutcome: launch.Outcome{OK: true},
			wantCode:     0,
			wantCleared:  true,
		},
		"error: setup preserves blocked and unavailable records when Start fails": {
			startOutcome:  launch.Outcome{OK: false, Reason: "supervisor unavailable"},
			wantCode:      1,
			wantCleared:   false,
			wantErrSubstr: "supervisor unavailable",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewFixture(t)
			stageSrc := filepath.Join(f.root, "stage-src-proxy")
			f.writeProxy(t, f.proxyBin, "claude-code-proxy 0.9.0")
			f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0")

			upStore := upstreamstate.Store{Dir: f.stateDir, Now: time.Now}
			if _, err := upStore.SetUnavailable(http.StatusServiceUnavailable); err != nil {
				t.Fatal(err)
			}
			if _, err := upStore.SetBlocked(http.StatusUnauthorized, "expired login", nil); err != nil {
				t.Fatal(err)
			}
			if upStore.ReadBlocked() == nil || upStore.ReadUnavailable() == nil {
				t.Fatal("precondition: expected blocked and unavailable state before setup")
			}

			lc := setupCliTDefaultLifecycle(func() string { return stageSrc })
			lc.Start = func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
				return tt.startOutcome, nil
			}

			code, ok := setupCliTRun(t, setup.WithLifecycle(t.Context(), lc), f.call(), false)
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Fatalf("exit code (-want +got):\n%s; log=%q err=%q", diff, f.log.String(), f.errs.String())
			}
			if tt.wantErrSubstr != "" && !strings.Contains(f.errs.String(), tt.wantErrSubstr) {
				t.Errorf("stderr = %q; want %q", f.errs.String(), tt.wantErrSubstr)
			}

			blocked := upStore.ReadBlocked()
			unavailable := upStore.ReadUnavailable()
			if tt.wantCleared {
				if blocked != nil || unavailable != nil {
					t.Errorf("expected both upstream records cleared after Start OK; blocked=%+v unavailable=%+v", blocked, unavailable)
				}
			} else {
				if blocked == nil || blocked.StatusCode != http.StatusUnauthorized {
					t.Errorf("blocked record lost or altered on failed setup: %+v", blocked)
				}
				if unavailable == nil || unavailable.StatusCode != http.StatusServiceUnavailable {
					t.Errorf("unavailable record lost or altered on failed setup: %+v", unavailable)
				}
			}
		})
	}
}

func TestSetupProxySwapRollbackSweepAndNoSupervisorVersionChange(t *testing.T) {
	t.Run("error: restores original proxy and removes backup when staged rename fails", func(t *testing.T) {
		if os.Geteuid() == 0 {
			// Running as root ignores 0o555 directory permissions on rename(2); the Start-failure subtest below still proves rollback.
			return
		}
		f := setupCliTNewFixture(t)
		stageSrc := filepath.Join(f.root, "stage-src-proxy")
		f.writeProxy(t, f.proxyBin, "claude-code-proxy 0.8.0")
		f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0")
		origBytes, err := os.ReadFile(f.proxyBin)
		if err != nil {
			t.Fatal(err)
		}

		lc := setupCliTDefaultLifecycle(func() string { return stageSrc })
		lc.StageProxy = func(_ context.Context, _ release.Client, stageDir, _, _ string) (string, error) {
			out := filepath.Join(stageDir, "claude-code-proxy")
			data, err := os.ReadFile(stageSrc)
			if err != nil {
				return "", err
			}
			if err := os.WriteFile(out, data, 0o700); err != nil {
				return "", err
			}
			if err := os.Chmod(stageDir, 0o555); err != nil {
				return "", err
			}
			t.Cleanup(func() { _ = os.Chmod(stageDir, 0o700) })
			return out, nil
		}

		code, ok := setupCliTRun(t, setup.WithLifecycle(t.Context(), lc), f.call(), false)
		if !ok {
			return
		}
		if diff := gocmp.Diff(1, code); diff != "" {
			t.Fatalf("exit code (-want +got):\n%s; err=%q", diff, f.errs.String())
		}
		if !strings.Contains(f.errs.String(), "original proxy restored") {
			t.Errorf("stderr = %q; want original proxy restored", f.errs.String())
		}
		gotBytes, err := os.ReadFile(f.proxyBin)
		if err != nil {
			t.Fatal(err)
		}
		if diff := gocmp.Diff(string(origBytes), string(gotBytes)); diff != "" {
			t.Errorf("restored proxy bytes mismatch (-want +got):\n%s", diff)
		}
		entries, err := os.ReadDir(filepath.Join(f.stateDir, "bin"))
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), "claude-code-proxy.old-") {
				t.Errorf("failed rename rollback must clean up backup %q", e.Name())
			}
		}
	})

	t.Run("error: post-swap Start failure preserves staged proxy and reports Start error directly", func(t *testing.T) {
		f := setupCliTNewFixture(t)
		stageSrc := filepath.Join(f.root, "stage-src-proxy")
		f.writeProxy(t, f.proxyBin, "claude-code-proxy 0.8.0")
		f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0")
		stageBytes, err := os.ReadFile(stageSrc)
		if err != nil {
			t.Fatal(err)
		}

		lc := setupCliTDefaultLifecycle(func() string { return stageSrc })
		lc.Start = func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
			return launch.Outcome{}, errors.New("start blew up")
		}

		code, ok := setupCliTRun(t, setup.WithLifecycle(t.Context(), lc), f.call(), false)
		if !ok {
			return
		}
		if diff := gocmp.Diff(1, code); diff != "" {
			t.Fatalf("exit code (-want +got):\n%s; err=%q", diff, f.errs.String())
		}
		if diff := gocmp.Diff("model-gateway: start blew up\n", f.errs.String()); diff != "" {
			t.Errorf("stderr mismatch (-want +got):\n%s", diff)
		}
		if strings.Contains(f.errs.String(), "original proxy restored") {
			t.Errorf("post-swap Start failure must not report rollback: %q", f.errs.String())
		}
		gotBytes, err := os.ReadFile(f.proxyBin)
		if err != nil {
			t.Fatal(err)
		}
		if diff := gocmp.Diff(string(stageBytes), string(gotBytes)); diff != "" {
			t.Errorf("staged proxy bytes should stay on disk (-want +got):\n%s", diff)
		}
	})

	t.Run("success: sweeps older proxy backups while keeping the two newest", func(t *testing.T) {
		f := setupCliTNewFixture(t)
		stageSrc := filepath.Join(f.root, "stage-src-proxy")
		f.writeProxy(t, f.proxyBin, "claude-code-proxy 0.9.0")
		f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0")

		binDir := filepath.Join(f.stateDir, "bin")
		baseTime := time.Now().Add(-10 * time.Minute)
		names := []string{
			"claude-code-proxy.old-0.8.0-1000",
			"claude-code-proxy.old-0.8.0-1001",
			"claude-code-proxy.old-0.8.0-1002",
			"claude-code-proxy.old-0.8.0-1003",
		}
		for i, n := range names {
			p := filepath.Join(binDir, n)
			setupCliTWriteFile(t, p, "old", 0o700)
			ts := baseTime.Add(time.Duration(i) * time.Minute)
			if err := os.Chtimes(p, ts, ts); err != nil {
				t.Fatal(err)
			}
		}

		lc := setupCliTDefaultLifecycle(func() string { return stageSrc })
		code, ok := setupCliTRun(t, setup.WithLifecycle(t.Context(), lc), f.call(), false)
		if !ok {
			return
		}
		if diff := gocmp.Diff(0, code); diff != "" {
			t.Fatalf("exit code (-want +got):\n%s; err=%q", diff, f.errs.String())
		}
		for _, gone := range names[:2] {
			if _, err := os.Stat(filepath.Join(binDir, gone)); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("expected old backup %s swept, stat err=%v", gone, err)
			}
		}
		for _, kept := range names[2:] {
			if _, err := os.Stat(filepath.Join(binDir, kept)); err != nil {
				t.Errorf("expected recent backup %s retained, stat err=%v", kept, err)
			}
		}
	})

	t.Run("success: version change without supervisor reports restarts on next ensure", func(t *testing.T) {
		f := setupCliTNewFixture(t)
		stageSrc := filepath.Join(f.root, "stage-src-proxy")
		f.writeProxy(t, f.proxyBin, "claude-code-proxy 1.0.0")
		f.writeProxy(t, stageSrc, "claude-code-proxy 2.0.0")

		lc := setupCliTDefaultLifecycle(func() string { return stageSrc })
		code, ok := setupCliTRun(t, setup.WithLifecycle(t.Context(), lc), f.call(), false)
		if !ok {
			return
		}
		if diff := gocmp.Diff(0, code); diff != "" {
			t.Fatalf("exit code (-want +got):\n%s; err=%q", diff, f.errs.String())
		}
		want := "proxy on disk: 2.0.0   serving: 1.0.0   restarts on next `ensure`"
		if !strings.Contains(f.log.String(), want) {
			t.Errorf("log = %q; want %q", f.log.String(), want)
		}
	})
}

func TestSetupMaintenanceStoppedReleaseFailure503(t *testing.T) {
	f := setupCliTNewFixture(t)
	f.env["GH_TOKEN"] = "fixture-token"
	setupCliTWriteFile(t, f.stopMarker, `{"stoppedAt":"2026-12-01T00:00:00Z"}`+"\n", 0o600)

	var started atomic.Bool
	lc := setup.Lifecycle{
		HTTPClient: &http.Client{
			Transport: setupCliTRoundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Status:     "503 Service Unavailable",
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader("")),
				}, nil
			}),
		},
		Start: func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
			started.Store(true)
			return launch.Outcome{OK: true}, nil
		},
	}

	code, ok := setupCliTRun(t, setup.WithLifecycle(t.Context(), lc), f.call(), true)
	if !ok {
		return
	}
	if diff := gocmp.Diff(1, code); diff != "" {
		t.Fatalf("exit code (-want +got):\n%s; err=%q", diff, f.errs.String())
	}
	if !strings.Contains(f.errs.String(), "GitHub API returned 503") {
		t.Errorf("stderr = %q; want GitHub API returned 503", f.errs.String())
	}
	if started.Load() {
		t.Error("maintenance setup must not call Start when release acquisition fails")
	}
	if _, err := os.Stat(f.stopMarker); err != nil {
		t.Errorf("intentional stop marker must remain preserved across 503 failure: %v", err)
	}
	if _, err := os.Lstat(f.localSettings); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("maintenance setup --preserve-wiring must not create %s (err=%v)", f.localSettings, err)
	}
}
