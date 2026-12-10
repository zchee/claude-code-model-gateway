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

//go:build process && (linux || darwin)

package status_test

import (
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-model-gateway/internal/ownership"
)

const (
	// statusRowsTCeiling bounds the row's wait for the stand-in's release. It is hang protection with a wide margin
	// over any healthy run, never evidence about the unit.
	statusRowsTCeiling = 30 * time.Second
	// statusRowsTHolderAlarm is the stand-in's first alarm, armed as its first statement, which ends it this long after
	// its entry; once it has decoded its role the stand-in tightens it to fifteen seconds from the same entry. Its entry
	// follows the owner's start time.
	statusRowsTHolderAlarm = 20 * time.Second
	// statusRowsTHolderMargin is how much longer than its first alarm the owner waits for the stand-in to end before it
	// ends it through its process handle.
	statusRowsTHolderMargin = 5 * time.Second
	// statusRowsTRecheck is the fresh read an owner makes after a wait timed out, so that an end that is ready is used.
	statusRowsTRecheck = 250 * time.Millisecond
	// statusRowsTProbeBudget is the documented ownership probe budget the rows give the call, in milliseconds. Two
	// inspections of this budget stay inside the stand-in's tightened alarm.
	statusRowsTProbeBudget = "5000"
)

// statusRowsTHolder is a native stand-in that holds the public port's listener under a Node gateway's command line.
// Its row is its only owner: the row starts it, releases it through its control connection, ends it through its
// process handle only when it outlived its own alarm and the owner's margin, and reaps it with the one wait.
type statusRowsTHolder struct {
	cmd *exec.Cmd
	// peer is the stand-in's authenticated control connection, or nil before it was accepted.
	peer *gatewaytest.NativePeer
	// exited is the read end of a pipe whose write end only the stand-in holds; its end of stream shows the stand-in
	// has exited.
	exited *os.File
	// start is taken immediately before the first attempt to start the stand-in, so it never follows the stand-in's
	// entry.
	start    time.Time
	port     string
	pid      int
	released bool
}

// statusRowsTStartHolder starts a stand-in whose command line names script and which is the only holder of a
// loopback listener it inherits, and waits until it reports ready. The stand-in writes no file; the trial's staged
// image and socket live in a sandbox directory the row created.
func statusRowsTStartHolder(t *testing.T, script string) *statusRowsTHolder {
	t.Helper()
	image := os.Getenv(gatewaytest.NativeImageKey)
	if image == "" {
		t.Fatalf("infrastructure: %s is not set; run the process tier through make", gatewaytest.NativeImageKey)
	}
	sandbox, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("fixture error: resolve the sandbox: %v", err)
	}
	stage := filepath.Join(sandbox, "stage")
	if err := os.Mkdir(stage, 0o700); err != nil {
		t.Fatalf("fixture error: create the stage directory: %v", err)
	}
	env := gatewaytest.NewEnv(sandbox, nil, nil, map[string]string{gatewaytest.NativeImageKey: image})
	trial, err := gatewaytest.PrepareNativeFixture(env, stage, gatewaytest.NativeStandIn, false)
	if err != nil {
		t.Fatalf("fixture error: stage the stand-in: %v", err)
	}
	// Registered first, so that it runs after the owner reaped the stand-in.
	t.Cleanup(func() {
		if err := trial.Close(); err != nil {
			t.Errorf("close the stand-in's trial: %v", err)
		}
	})
	path, err := trial.VerifiedPath()
	if err != nil {
		t.Fatalf("fixture error: the staged stand-in does not verify: %v", err)
	}

	ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on a loopback port: %v", err)
	}
	tcp, ok := ln.(*net.TCPListener)
	if !ok {
		_ = ln.Close()
		t.Fatalf("listener %T is not TCP", ln)
	}
	listener, err := tcp.File()
	if err != nil {
		_ = ln.Close()
		t.Fatalf("duplicate the listener: %v", err)
	}
	exited, barrier, err := os.Pipe()
	if err != nil {
		_, _ = listener.Close(), ln.Close()
		t.Fatalf("create the exit barrier: %v", err)
	}
	h := &statusRowsTHolder{exited: exited, port: strconv.Itoa(tcp.Addr().(*net.TCPAddr).Port)}
	// The stand-in takes its role from its staged name and ignores its arguments; the probe reads them as the
	// holder's command line. Its environment is empty; its standard streams are the null device.
	// A sibling row's fork may still hold the image's staging writer; the start retries only that refusal, on the
	// same verified image; the pauses it schedules, 1.225 seconds in all, stay well inside the owner's margin.
	h.start = time.Now()
	var startErr error
	h.cmd, startErr = trial.StartVerified(t.Context(), &exec.Cmd{Path: path, Args: []string{"node", script, "serve-shim"}, Env: []string{}, Dir: sandbox, ExtraFiles: []*os.File{listener, barrier}})
	// This process keeps no copy of the listener, so that the stand-in is its only holder, and no copy of the
	// barrier's write end, so that its end of stream follows the stand-in's exit.
	closeErr := errors.Join(listener.Close(), ln.Close(), barrier.Close())
	if startErr != nil {
		_ = exited.Close()
		t.Fatalf("fixture error: start the stand-in: %v", startErr)
	}
	h.pid = h.cmd.Process.Pid
	t.Cleanup(func() { h.finish(t) })
	if closeErr != nil {
		t.Fatalf("fixture error: give the listener to the stand-in: %v", closeErr)
	}
	peer, err := trial.Accept(t.Context(), gatewaytest.NativeStandIn)
	if err != nil {
		t.Fatalf("fixture error: accept the stand-in: %v", err)
	}
	h.peer = peer
	if err := peer.Admit(h.pid); err != nil {
		t.Fatalf("fixture error: admit the stand-in: %v", err)
	}
	if _, err := peer.ReadReady(t.Context()); err != nil {
		t.Fatalf("fixture error: the stand-in did not report ready: %v", err)
	}
	return h
}

// release lets the stand-in exit. A stand-in that cannot be released may have ended on its own alarm, and with it
// its hold on the port, before the unit sampled the port: the row is then inconclusive, not a finding.
func (h *statusRowsTHolder) release(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), statusRowsTCeiling)
	defer cancel()
	if err := h.peer.Release(ctx); err != nil {
		t.Errorf("inconclusive: the stand-in holding :%s could not be released (%v); it may have stopped holding the port before Read sampled it", h.port, err)
		return
	}
	h.released = true
}

// finish ends the owner's responsibility on every exit of the row. A stand-in that was not released ends when its
// control connection closes or at its own alarm; only one that outlived its alarm and the margin is ended, through
// its process handle and before the one wait.
func (h *statusRowsTHolder) finish(t *testing.T) {
	if h.peer != nil && !h.released {
		_ = h.peer.Close()
	}
	end := statusRowsTAwaitEnd(h.exited, h.start.Add(statusRowsTHolderAlarm+statusRowsTHolderMargin))
	if errors.Is(end, os.ErrDeadlineExceeded) {
		end = statusRowsTAwaitEnd(h.exited, time.Now().Add(statusRowsTRecheck))
	}
	if end != nil {
		t.Errorf("containment: the stand-in did not end by its own alarm and the owner's margin (%v); its owner ends it through its process handle", end)
		if err := h.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Errorf("end the stand-in: %v", err)
		}
	}
	err := h.cmd.Wait()
	if h.released && err != nil {
		t.Errorf("the released stand-in exited with %v, want a normal exit", err)
	}
	t.Logf("stand-in PID %d exited: %v", h.pid, err)
	if err := h.exited.Close(); err != nil {
		t.Errorf("close the exit barrier: %v", err)
	}
}

// statusRowsTAwaitEnd reads r until its end of stream or deadline. Any byte is a failure.
func statusRowsTAwaitEnd(r *os.File, deadline time.Time) error {
	if err := r.SetReadDeadline(deadline); err != nil {
		return err
	}
	var buf [1]byte
	n, err := r.Read(buf[:])
	switch {
	case n > 0:
		return fmt.Errorf("unexpected byte %#x before the end of stream", buf[0])
	case errors.Is(err, io.EOF):
		return nil
	case err == nil:
		return errors.New("empty read without end of stream")
	default:
		return err
	}
}

// statusRowsTOwner is the part of a sampled holder the install-root rows decide.
type statusRowsTOwner struct {
	Class ownership.Class
	PID   int
	Root  string
}

func TestStatusRegressionInstallRoot(t *testing.T) {
	tests := map[string]struct {
		// setup prepares the call and returns the install root whose Node gateway holds the public port.
		setup func(t *testing.T, f *statCoreTFixture) string
		// want is the holder's class.
		want ownership.Class
		// wantConflict requires the report of the sample to print the conflict line, which names the public port.
		wantConflict bool
	}{
		// Rejects a sample with no install root when the call has no plugin root (every Node gateway is then left
		// unidentified) and one that falls back to the working directory or Go state instead of the legacy home.
		"success: without a plugin root, the Node gateway of the legacy home is this install's": {
			setup: func(_ *testing.T, f *statCoreTFixture) string {
				return filepath.Join(f.home, ".claude", "model-gateway")
			},
			want: ownership.LegacyNode,
		},
		"success: the Go sibling is not an implicit Node install root": {
			setup:        func(_ *testing.T, f *statCoreTFixture) string { return f.state },
			want:         ownership.Foreign,
			wantConflict: true,
		},
		// Rejects a sample with no install root when the call has no plugin root: the holder then stays unidentified,
		// and the report has no conflict line to print, whatever it does with the snapshot.
		"success: without a plugin root, the Node gateway of another root is foreign and the report names the public port": {
			setup: func(_ *testing.T, f *statCoreTFixture) string {
				return filepath.Join(f.root, "other", "model-gateway")
			},
			want:         ownership.Foreign,
			wantConflict: true,
		},
		// Rejects a sample that ignores the plugin root in the call's environment and keeps the legacy home.
		"success: a plugin root in the environment decides that its own Node gateway is this install's": {
			setup: func(_ *testing.T, f *statCoreTFixture) string {
				root := filepath.Join(f.root, "plugin", "model-gateway")
				f.env["CLAUDE_PLUGIN_ROOT"] = root
				return root
			},
			want: ownership.LegacyNode,
		},
		// Rejects a sample that counts the legacy home as this install's beside a plugin root in the environment.
		"success: with a plugin root in the environment, the Node gateway of the legacy home is foreign": {
			setup: func(_ *testing.T, f *statCoreTFixture) string {
				f.env["CLAUDE_PLUGIN_ROOT"] = filepath.Join(f.root, "plugin", "model-gateway")
				return filepath.Join(f.home, ".claude", "model-gateway")
			},
			want: ownership.Foreign,
		},
		// Rejects a sample that takes the state root as the install root when the call has no plugin root. In the
		// other rows the state root is the gateway home, so only this row tells the two apart.
		"success: the state root does not decide the install root": {
			setup: func(t *testing.T, f *statCoreTFixture) string {
				state := filepath.Join(f.root, "state", "model-gateway")
				if err := os.MkdirAll(state, 0o700); err != nil {
					t.Fatalf("create the state override: %v", err)
				}
				f.env["MODEL_GATEWAY_STATE_DIR"] = state
				return state
			},
			want: ownership.Foreign,
		},
		// Rejects a sample that resolves a missing plugin root against the working directory.
		"success: the working directory does not decide the install root": {
			setup: func(t *testing.T, f *statCoreTFixture) string {
				f.project = filepath.Join(f.root, "cwd", "model-gateway")
				if err := os.MkdirAll(f.project, 0o700); err != nil {
					t.Fatalf("create the working directory: %v", err)
				}
				return f.project
			},
			want: ownership.Foreign,
		},
		// Rejects a sample that takes a registered install of the plugin as this install's root when the call has no
		// plugin root. A registry names cached installs; it does not say which of them launched this binary.
		"success: a registry entry does not decide the install root": {
			setup: func(t *testing.T, f *statCoreTFixture) string {
				root := filepath.Join(f.home, ".claude", "plugins", "cache", "eigenwise-toolshed", "model-gateway", "1.2.3")
				installPath, err := json.Marshal(root)
				if err != nil {
					t.Fatal(err)
				}
				registry := filepath.Join(f.home, ".claude", "plugins", "installed_plugins.json")
				if err := os.MkdirAll(filepath.Dir(registry), 0o700); err != nil {
					t.Fatalf("create the registry directory: %v", err)
				}
				body := `{"version":2,"plugins":{"model-gateway@eigenwise-toolshed":[{"scope":"user","installPath":` + string(installPath) + `,"version":"1.2.3"}]}}`
				if err := os.WriteFile(registry, []byte(body), 0o600); err != nil {
					t.Fatalf("write the registry: %v", err)
				}
				return root
			},
			want: ownership.Foreign,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := statCoreTNewFixture(t)
			root := tt.setup(t, f)
			proxy := statCoreTServe(t, statCoreTAnswer("/v1/models", `{"object":"list","data":[]}`))
			listing := statCoreTServe(t, statCoreTAnswer("/healthz", statusRowsTRunning))
			holder := statusRowsTStartHolder(t, filepath.Join(root, "bin", "model-gateway.js"))
			f.env["CODEX_GATEWAY_PROXY_PORT"] = proxy.port
			f.env["CODEX_GATEWAY_PORT"] = holder.port
			f.env["CODEX_GATEWAY_WORKER_PORT"] = listing.port
			f.env["CODEX_GATEWAY_PROBE_TIMEOUT_MS"] = statusRowsTProbeBudget

			got, ok := statCoreTRead(t, f.call())
			holder.release(t)
			if !ok {
				return
			}
			gotOwner := statusRowsTOwner{Class: got.Shim.Owner.Class, PID: got.Shim.Owner.PID, Root: got.Shim.Owner.Root}
			wantOwner := statusRowsTOwner{Class: tt.want, PID: holder.pid, Root: root}
			// The observation, on every run: a wrong class or root with confirmed ownership shows class foreign or
			// legacy-node with the wrong root; an unestablished holder shows class unknown with cause unidentified or
			// unreadable-command; a probe timeout shows cause timeout and a reason naming the budget it exhausted.
			t.Logf("public port :%s held by stand-in PID %d; sampled class %q, cause %q, PID %d, root %q; reason %q", holder.port, holder.pid, got.Shim.Owner.Class, got.Shim.Owner.Cause, got.Shim.Owner.PID, got.Shim.Owner.Root, got.Shim.Owner.Reason)
			if diff := gocmp.Diff(wantOwner, gotOwner); diff != "" {
				t.Errorf("Read() holder of the public port :%s mismatch (-want +got):\n%s\ncause %q, reason %q", holder.port, diff, got.Shim.Owner.Cause, got.Shim.Owner.Reason)
			}
			if !tt.wantConflict {
				return
			}
			if !statCoreTReport(t, f.call(), got) {
				return
			}
			want := fmt.Sprintf("shim supervisor conflict: PID %d owns :%s from a different install root (%s).", holder.pid, holder.port, root)
			if lines := strings.Split(f.log.String(), "\n"); !slices.Contains(lines, want) {
				t.Errorf("Report() log has no line %q; log:\n%s", want, f.log.String())
			}
		})
	}
}
