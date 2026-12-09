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

package status

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/readiness"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
	statuscore "github.com/zchee/claude-code-model-gateway/internal/status"
)

// The ports of the injected rows. Nothing listens on them for the row: the public and proxy ports are the gateway's
// defaults, which the venue guard requires to be free, and the listing port is the discard port the shared fixtures
// use as a dead endpoint. They only appear in the report.
const (
	statusCliTInjectedPublic  = "18764"
	statusCliTInjectedProxy   = "18765"
	statusCliTInjectedListing = "9"
)

// The readiness messages the injected samples carry. Each is printed only when its readiness is not ready; the
// command forwards whatever message its sample holds.
const (
	statusCliTReadyMessage    = "Codex readiness confirms local binary, /v1/models, authentication, shim, and serving-version checks. It does not prove a streaming request will succeed."
	statusCliTAuthMessage     = "Codex dispatch refused: ChatGPT sign-in is required. Run `\"/fixture/bin/model-gateway\" login`, finish browser OAuth, then run `\"/fixture/bin/model-gateway\" setup` and retry. Credentials live in `~/.config/claude-code-proxy/`."
	statusCliTBlockedMessage  = "fixture message of a sample held by the upstream"
	statusCliTShimDownMessage = "Codex dispatch refused: the model-gateway shim is down. Run `\"/fixture/bin/model-gateway\" ensure`, then retry. No Anthropic fallback was used."
)

// statusCliTRunningHealth is the health document of a running supervisor of the installed version.
const statusCliTRunningHealth = `{"ok":true,"version":"1.2.3","models":12,"proxyRecovery":true}`

// statusCliTRefusingLog is a log stream that refuses every write with its own sentinel error and counts the attempts.
type statusCliTRefusingLog struct {
	refusal  error
	attempts atomic.Int64
}

func (w *statusCliTRefusingLog) Write([]byte) (int, error) {
	w.attempts.Add(1)
	return 0, w.refusal
}

// statusCliTHealth parses a health document as the shim reader does, or returns nil for an empty body.
func statusCliTHealth(t *testing.T, body string) *shimstate.Health {
	t.Helper()
	if body == "" {
		return nil
	}
	h, ok := shimstate.ParseHealth([]byte(body))
	if !ok {
		t.Fatalf("fixture health %q is not one JSON document", body)
	}
	return &h
}

// statusCliTChecks returns the checks of a sample whose proxy binary is installed and whose installed version is
// statusCliTVersion; a running shim serves that same version.
func statusCliTChecks(proxyModels, codexAuth, shimRunning bool) *readiness.CodexChecks {
	checks := &readiness.CodexChecks{
		ProxyBinary:      true,
		ProxyModels:      proxyModels,
		CodexAuth:        codexAuth,
		ShimRunning:      shimRunning,
		InstalledVersion: statusCliTVersion,
	}
	if shimRunning {
		checks.ServingVersion = new(statusCliTVersion)
		checks.ServingVersionMatches = true
	}
	return checks
}

// statusCliTPublishShim publishes, through the record store of the fixture's own state root, the shim supervisor's
// record naming pid as the holder of the public port. Every value is a literal. The store writes the record and its
// own decimal mirror.
func statusCliTPublishShim(t *testing.T, f *statusCliTFixture, pid int) {
	t.Helper()
	record := procinfo.Record{
		PID:        pid,
		Command:    "/fixture/bin/model-gateway serve-shim",
		StartedAt:  "Wed Sep  9 23:24:12 2026",
		Role:       "supervisor",
		StateRoot:  f.stateDir,
		Generation: "generation-1",
		Port:       18764,
		Version:    statusCliTVersion,
		Image:      procinfo.Image{Path: "/fixture/bin/model-gateway", Device: 64769, Inode: 4242},
		StartToken: procinfo.StartToken("2b1c0f9e-6d1a-4c0b-9a51-1f2e3d4c5b6a/880701"),
	}
	if published, err := (ownership.Store{Root: f.stateDir}).PublishContext(t.Context(), "guardian", record); err != nil || !published {
		t.Fatalf("fixture error: publish the shim supervisor's record naming PID %d: published %t, %v", pid, published, err)
	}
}

// statusCliTTestInjected runs the command on a sample the row supplies under the command's context, so that a ready
// sample and a holder whose command line is hidden, which the test fixtures cannot produce, decide the exit status and
// the ownership lines. No port of the row is served; that the command probes nothing beside its sample is decided by
// the sampled rows' complete request sets and by reading.
func statusCliTTestInjected(t *testing.T) {
	const (
		hiddenReason = "could not confirm the owner of :18764 (last observed PID 6161); the owning process did not expose its command line. It may be elevated or otherwise protected, so run stop or setup from a session with the same privileges; left the listener untouched"
		foreignRoot  = "/opt/other/model-gateway"
	)
	ready := readiness.CodexReadiness{Ready: true, State: "ready", Message: statusCliTReadyMessage, Checks: statusCliTChecks(true, true, true)}
	shimDown := readiness.CodexReadiness{State: "shim-down", Message: statusCliTShimDownMessage, Checks: statusCliTChecks(true, true, false)}
	ours := ownership.Owner{Class: ownership.Ours, PID: 4242}
	runningHead := []string{
		"proxy (claude-code-proxy) on :18765: answering /v1/models",
		"models advertised to Claude Code: 12",
		"proxy recovery: shim supervisor probes /healthz and restarts a proxy that stops answering it, with bounded backoff",
		"shim (model router) on :9: running-ours (serving 1.2.3)",
	}
	tests := map[string]struct {
		// files are created below the state root before the command runs, by slash-separated name.
		files map[string]string
		// recordPID, when set, is published as the shim supervisor's record in the state root before the command runs.
		recordPID int
		// owner and health are the evidence the sample's shim reading is decided on; an empty health is none.
		owner  ownership.Owner
		health string
		// codex is the sample's readiness.
		codex readiness.CodexReadiness
		// refusingLog gives the command a log stream that refuses every write.
		refusingLog bool
		// wantCode is the command's exit status.
		wantCode int
		// want is the report, line by line, on a log stream that accepts it.
		want []string
	}{
		// Rejects a command that never succeeds, for example one that returns one whenever it has printed a report.
		"success: a ready sample exits zero after its report": {
			owner:    ours,
			health:   statusCliTRunningHealth,
			codex:    ready,
			wantCode: 0,
			want:     slices.Concat(runningHead, []string{"Codex readiness: ready"}, statusCliTTail()),
		},
		// Rejects a command that succeeds because the shim answers, or because the shim and the proxy both answer: the
		// sample's shim runs the installed version and its proxy answers /v1/models, but no account is signed in.
		"error: a running shim and an answering proxy without a signed-in account exit one": {
			owner:    ours,
			health:   statusCliTRunningHealth,
			codex:    readiness.CodexReadiness{State: "auth-missing", Message: statusCliTAuthMessage, Checks: statusCliTChecks(true, false, true)},
			wantCode: 1,
			want:     slices.Concat(runningHead, []string{"Codex readiness: auth-missing", statusCliTAuthMessage}, statusCliTTail()),
		},
		// Rejects a command that derives its exit status from the readiness checks instead of the readiness itself:
		// every check passes, while the sample's state is an upstream hold. The message is a fixture value the command
		// forwards.
		"error: a sample whose checks all pass but which is not ready exits one": {
			owner:    ours,
			health:   statusCliTRunningHealth,
			codex:    readiness.CodexReadiness{State: "upstream-blocked", Message: statusCliTBlockedMessage, Checks: statusCliTChecks(true, true, true)},
			wantCode: 1,
			want:     slices.Concat(runningHead, []string{"Codex readiness: upstream-blocked", statusCliTBlockedMessage}, statusCliTTail()),
		},
		// Rejects a command that leaves out the conflict line of another install's supervisor, or names the listing
		// port in it instead of the public port the holder owns.
		"success: a foreign holder adds the conflict line, which names the public port": {
			owner:    ownership.Owner{Class: ownership.Foreign, PID: 5151, Root: foreignRoot, Reason: "refusing to stop PID 5151 on :18764; it belongs to a different install root (" + foreignRoot + "), not /fixture/plugin"},
			codex:    shimDown,
			wantCode: 1,
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :18765: answering /v1/models",
				"shim (model router) on :9: running-foreign (PID 5151, " + foreignRoot + ")",
				"shim supervisor conflict: PID 5151 owns :18764 from a different install root (" + foreignRoot + ").",
				"Codex readiness: shim-down",
				statusCliTShimDownMessage,
			}, statusCliTTail()),
		},
		// Rejects a command that prints the Node gateway's recorded-process match line: the state root records the
		// holder's process number in the shim supervisor's store record (with the store's own decimal mirror) and in
		// shim.pid, the decimal file the Node gateway reads, but a holder whose command line is hidden stays
		// unidentified, and only its refusal reason is printed.
		"success: a recorded process number does not identify a holder whose command line is hidden": {
			files:     map[string]string{"shim.pid": "6161"},
			recordPID: 6161,
			owner:     ownership.Owner{Class: ownership.Unknown, PID: 6161, Cause: "unreadable-command", Reason: hiddenReason},
			codex:     shimDown,
			wantCode:  1,
			want: slices.Concat([]string{
				"proxy (claude-code-proxy) on :18765: answering /v1/models",
				"shim (model router) on :9: running-foreign (PID 6161, owner unidentified: unreadable-command)",
				"shim supervisor ownership: " + hiddenReason + ".",
				"Codex readiness: shim-down",
				statusCliTShimDownMessage,
			}, statusCliTTail()),
		},
		// Rejects a command that takes its exit status from the readiness alone and ignores a report that failed: the
		// sample is ready, but the log stream refuses the report. How the report's writes are batched is not fixed.
		"error: a ready sample whose report fails exits one": {
			owner:       ours,
			health:      statusCliTRunningHealth,
			codex:       ready,
			refusingLog: true,
			wantCode:    1,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := statusCliTNewFixture(t)
			f.env["CODEX_GATEWAY_PROXY_PORT"] = statusCliTInjectedProxy
			f.env["CODEX_GATEWAY_PORT"] = statusCliTInjectedPublic
			f.env["CODEX_GATEWAY_WORKER_PORT"] = statusCliTInjectedListing
			for file, body := range tt.files {
				f.writeState(t, file, body)
			}
			if tt.recordPID != 0 {
				statusCliTPublishShim(t, f, tt.recordPID)
			}
			snapshot := statuscore.Snapshot{
				Shim:  shimstate.Decide(shimstate.Evidence{Owner: tt.owner, Health: statusCliTHealth(t, tt.health)}),
				Codex: tt.codex,
			}
			var taken atomic.Int64
			ctx := statusCliTWithSample(t.Context(), func(context.Context, cmdctx.Call) (statuscore.Snapshot, error) {
				taken.Add(1)
				return snapshot, nil
			})
			call := f.call()
			refusing := &statusCliTRefusingLog{refusal: errors.New("the fixture's log stream refuses every write")}
			if tt.refusingLog {
				call.Streams.Log = refusing
			}

			code, ok := statusCliTRun(t, ctx, call)
			if !ok {
				return
			}
			if code != tt.wantCode {
				t.Errorf("Run() = %d, want %d for a sample in state %q", code, tt.wantCode, tt.codex.State)
			}
			if got := f.output.String(); got != "" {
				t.Errorf("Run() wrote %q to the direct output, want nothing: the report is log output", got)
			}
			if n := taken.Load(); n != 1 {
				t.Errorf("Run() took %d samples, want exactly 1: the report and the exit status come from the same sample", n)
			}
			if tt.refusingLog {
				if refusing.attempts.Load() == 0 {
					t.Error("Run() never wrote the report of a ready sample to the log stream")
				}
				statusCliTCheckDiagnostic(t, f.errs.String())
				return
			}
			want := strings.Join(tt.want, "\n") + "\n"
			if diff := gocmp.Diff(want, f.log.String()); diff != "" {
				t.Errorf("Run() log mismatch (-want +got):\n%s", diff)
			}
			if got := f.errs.String(); got != "" {
				t.Errorf("Run() wrote %q to the diagnostics, want nothing", got)
			}
		})
	}
}
