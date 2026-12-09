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
	"bufio"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/setup"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/readiness"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
	statuscore "github.com/zchee/claude-code-model-gateway/internal/status"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery"
)

const setupMatTProxyScript = "#!/bin/sh\ncase \"$1\" in\n  --version) printf '%%s\\n' %s ;;\n  codex) printf '%%s\\n' 'account: signed in' ;;\nesac\nexit 0\n"

// setupMatTDecoy tracks a live decoy subprocess and its initial kernel identity for post-run verification.
type setupMatTDecoy struct {
	pid   int
	port  uint16
	birth time.Time
	token procinfo.StartToken
	image procinfo.Image
	req   string
}

func (d *setupMatTDecoy) reqs(t *testing.T) []string {
	t.Helper()
	if d.req == "" {
		return nil
	}
	raw, err := os.ReadFile(d.req)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("read decoy request log %s: %v", d.req, err)
	}
	lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	if len(lines) == 1 && lines[0] == "" {
		return nil
	}
	return lines
}

func (d *setupMatTDecoy) assertIntact(t *testing.T, probe procinfo.Probe, signals *atomic.Int32) {
	t.Helper()
	if got := signals.Load(); got != 0 {
		t.Errorf("delivered signals = %d, want 0", got)
	}
	alive, err := probe.Alive(t.Context(), d.pid)
	if err != nil || !alive {
		t.Errorf("decoy PID %d alive = (%v, %v), want (true, nil)", d.pid, alive, err)
	}
	id, err := probe.Identity(t.Context(), d.pid)
	if err != nil {
		t.Fatalf("sample decoy PID %d identity: %v", d.pid, err)
	}
	if !id.Birth.Equal(d.birth) {
		t.Errorf("decoy PID %d birth changed: got %s, want %s", d.pid, id.Birth.UTC(), d.birth.UTC())
	}
	if id.StartToken != d.token {
		t.Errorf("decoy PID %d start token changed: got %q, want %q", d.pid, id.StartToken, d.token)
	}
}

// setupMatTStartDecoy starts one helper subprocess (decoy-node, decoy-proxy-healthy, or decoy-proxy-unhealthy)
// inside the fixture environment and records its kernel birth time and start token.
func setupMatTStartDecoy(t *testing.T, f *setupCliTFixture, helperName, tag string) *setupMatTDecoy {
	t.Helper()
	reqLog := filepath.Join(f.root, "decoy-"+tag+".reqs")
	env := gatewaytest.NewEnv(f.root, nil, nil, nil)
	cmd, err := env.HelperCommand(t, helperName, reqLog)
	if err != nil {
		t.Fatalf("prepare helper %s: %v", helperName, err)
	}
	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		t.Fatalf("stdout pipe: %v", err)
	}
	reportR, reportW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		t.Fatalf("report pipe: %v", err)
	}
	cmd.Stdin = stdinR
	cmd.Stdout = stdoutW
	cmd.ExtraFiles = []*os.File{reportW}

	done := make(chan error, 1)
	go func() {
		done <- env.RunFixtureWithin(cmd, 30*time.Second)
	}()

	type reportMsg struct {
		pid  int
		port uint16
		err  error
	}
	readCh := make(chan reportMsg, 1)
	go func() {
		line, readErr := bufio.NewReader(stdoutR).ReadString('\n')
		if readErr != nil || !strings.HasPrefix(line, "started") {
			readCh <- reportMsg{err: fmt.Errorf("stdout start handshake (%q): %w", line, readErr)}
			return
		}
		repLine, repErr := bufio.NewReader(reportR).ReadString('\n')
		if repErr != nil {
			readCh <- reportMsg{err: fmt.Errorf("read report pipe: %w", repErr)}
			return
		}
		var pid, port int
		if _, scanErr := fmt.Sscanf(repLine, "%d %d", &pid, &port); scanErr != nil || pid <= 0 || port <= 0 || port > 65535 {
			readCh <- reportMsg{err: fmt.Errorf("parse report %q: %w", repLine, scanErr)}
			return
		}
		readCh <- reportMsg{pid: pid, port: uint16(port)}
	}()

	closePipes := func() {
		_ = errors.Join(stdinR.Close(), stdoutW.Close(), reportW.Close(), stdoutR.Close(), reportR.Close())
	}

	var rep reportMsg
	select {
	case rep = <-readCh:
	case runErr := <-done:
		_ = stdinW.Close()
		_ = stdoutW.Close()
		_ = reportW.Close()
		<-readCh
		_ = errors.Join(stdinR.Close(), stdoutR.Close(), reportR.Close())
		t.Fatalf("helper %s exited before reporting: %v", helperName, runErr)
	}
	if rep.err != nil {
		_ = stdinW.Close()
		<-done
		closePipes()
		t.Fatalf("helper %s handshake: %v", helperName, rep.err)
	}

	t.Cleanup(func() {
		_ = stdinW.Close()
		<-done
		closePipes()
	})

	id, err := procinfo.New(nil).Identity(t.Context(), rep.pid)
	if err != nil {
		t.Fatalf("sample decoy PID %d: %v", rep.pid, err)
	}
	if id.StartToken == "" {
		t.Fatalf("decoy PID %d produced empty start token", rep.pid)
	}
	return &setupMatTDecoy{
		pid:   rep.pid,
		port:  rep.port,
		birth: id.Birth,
		token: id.StartToken,
		image: id.Image.Image,
		req:   reqLog,
	}
}

// setupMatTProcesses wraps a real procinfo.Probe with optional per-PID command identity or per-port listener hooks.
type setupMatTProcesses struct {
	base         procinfo.Probe
	identityHook func(pid int, id procinfo.Identity) procinfo.Identity
	listenerHook func(ctx context.Context, port uint16) (procinfo.Listener, bool, error)
}

func (p *setupMatTProcesses) Identity(ctx context.Context, pid int) (procinfo.Identity, error) {
	id, err := p.base.Identity(ctx, pid)
	if err != nil || p.identityHook == nil {
		return id, err
	}
	return p.identityHook(pid, id), nil
}

func (p *setupMatTProcesses) Table(ctx context.Context) (map[int]procinfo.Identity, error) {
	tbl, err := p.base.Table(ctx)
	if err != nil || p.identityHook == nil {
		return tbl, err
	}
	for pid, id := range tbl {
		tbl[pid] = p.identityHook(pid, id)
	}
	return tbl, nil
}

func (p *setupMatTProcesses) Alive(ctx context.Context, pid int) (bool, error) {
	return p.base.Alive(ctx, pid)
}

func (p *setupMatTProcesses) ListenerEvidence(ctx context.Context, port uint16) (procinfo.Listener, error) {
	if p.listenerHook != nil {
		if ln, handled, err := p.listenerHook(ctx, port); handled {
			return ln, err
		}
	}
	return p.base.ListenerEvidence(ctx, port)
}

func setupMatTCountedSignal(counter *atomic.Int32) func(context.Context, procinfo.Identity, os.Signal) error {
	return func(_ context.Context, id procinfo.Identity, sig os.Signal) error {
		counter.Add(1)
		sysSig, ok := sig.(syscall.Signal)
		if !ok {
			return fmt.Errorf("unexpected signal %T", sig)
		}
		return syscall.Kill(id.PID, sysSig)
	}
}

// setupMatTFreePort returns a loopback port number that the calling test owns until it ends, for a port that the row
// binds later or hands to a fixture or a product process that binds it. A number the system handed to a port-zero
// listener that was then closed could be given in the gap to another test's socket; gatewaytest.ReservePort instead
// hands out a number outside the ephemeral range that this test holds a lock file for, shared with every other
// package's process tests. A port that a row needs occupied is bound by its decoy first and kept, not taken from here.
func setupMatTFreePort(t *testing.T) uint16 {
	t.Helper()
	return uint16(gatewaytest.ReservePort(t, os.TempDir()))
}

// TestSetupMatTFreePortReserves checks that the matrix takes its ports from the arbiter that every package's process
// tests share: each is a distinct number of the shared block whose lock file, under the shared name in the temporary
// directory, the calling test holds.
func TestSetupMatTFreePortReserves(t *testing.T) {
	tests := map[string]struct {
		calls int
	}{
		"success: each port the matrix takes is a distinct number of the shared block whose shared lock file this test holds": {
			calls: 2,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			type taken struct {
				InBlock bool
				Repeat  bool
				Lock    string
			}
			seen := make(map[uint16]bool)
			var got, want []taken
			for range tc.calls {
				port := setupMatTFreePort(t)
				lock := "free"
				if held, err := gatewaytest.PortLockHeld(os.TempDir(), int(port)); err != nil {
					lock = err.Error()
				} else if held {
					lock = "held"
				}
				got = append(got, taken{InBlock: gatewaytest.PortBlockFirst <= int(port) && int(port) <= gatewaytest.PortBlockLast, Repeat: seen[port], Lock: lock})
				seen[port] = true
				want = append(want, taken{InBlock: true, Lock: "held"})
				t.Logf("matrix port %d", port)
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("matrix ports mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func setupMatTPrepareWorld(
	t *testing.T,
	f *setupCliTFixture,
	gatewayPort, proxyPort uint16,
	extraEnv map[string]string,
) (stageProxy, installRoot string) {
	t.Helper()
	installRoot = filepath.Join(f.root, "this-model-gateway")
	setupCliTMkdir(t, installRoot, 0o755)
	stageProxy = filepath.Join(f.root, "stage-proxy")
	proxyBody := fmt.Sprintf(setupMatTProxyScript, setupCliTShellQuote("claude-code-proxy 0.9.0"))
	setupCliTWriteFile(t, f.proxyBin, proxyBody, 0o755)
	setupCliTWriteFile(t, stageProxy, proxyBody, 0o755)

	setupCliTWriteFile(t, f.userSettings, fmt.Sprintf("{\"enabledPlugins\":{%q:true}}\n", readiness.PluginID), 0o600)
	setupCliTWriteFile(t, f.localSettings, fmt.Sprintf("{\"env\":{\"ANTHROPIC_BASE_URL\":\"http://127.0.0.1:%d\"}}\n", gatewayPort), 0o600)
	_ = os.Remove(f.stopMarker)

	f.env["CODEX_GATEWAY_PORT"] = strconv.Itoa(int(gatewayPort))
	f.env["CODEX_GATEWAY_WORKER_PORT"] = ""
	f.env["CODEX_GATEWAY_PROXY_PORT"] = strconv.Itoa(int(proxyPort))
	f.env["CODEX_GATEWAY_USAGE_ENDPOINT"] = "0"
	f.env["CCP_LMSTUDIO_ENABLED"] = "0"
	f.env["CODEX_GATEWAY_ANTHROPIC_UPSTREAM"] = "http://127.0.0.1:1"
	maps.Copy(f.env, extraEnv)
	return stageProxy, installRoot
}

func setupMatTWaitContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func setupMatTNewLifecycle(
	t *testing.T,
	f *setupCliTFixture,
	stageProxy, installRoot string,
	publicPort, proxyPort uint16,
	gwProcs, proxyProcs ownership.Processes,
	gwSignals, proxySignals *atomic.Int32,
	recoverProxy bool,
	proxyTimeoutMS string,
) (setup.Lifecycle, *proxyrecovery.Result, *statuscore.Snapshot, *atomic.Int32) {
	t.Helper()
	var proxyRes proxyrecovery.Result
	var snap statuscore.Snapshot
	var proxyMutateCalls atomic.Int32

	lc := setupCliTDefaultLifecycle(func() string { return stageProxy })
	lc.ReadStatus = func(ctx context.Context, call cmdctx.Call) (statuscore.Snapshot, error) {
		got, err := statuscore.Read(ctx, call)
		if err == nil {
			snap = got
		}
		return got, err
	}
	lc.PrintStatus = nil
	lc.Start = func(ctx context.Context, call cmdctx.Call, req launch.StartRequest, _ func(string)) (launch.Outcome, error) {
		probe := procinfo.New(call.Lookup)
		gwAuth := ownership.Authority{
			Records:   ownership.Store{Root: f.stateDir},
			Processes: gwProcs,
			Probe:     &probe,
			Signal:    setupMatTCountedSignal(gwSignals),
			Legacy:    ownership.NodeGateway(installRoot, nil),
		}
		gw := launch.Gateway{
			StateDir:      f.stateDir,
			PublicPort:    publicPort,
			ProxyBinary:   f.proxyBin,
			Executable:    f.executable,
			StableCommand: f.executable,
			Version:       setupCliTVersion,
			Environ:       call.Environ(),
			Authority:     gwAuth,
			Lock:          lifecycle.Lock{StateDir: f.stateDir, PID: os.Getpid()},
			Readiness: launch.Readiness{
				Files: lifecycle.Files{StateDir: f.stateDir},
				Probe: func(probeCtx context.Context) bool {
					h := shimstate.FetchHealth(probeCtx, publicPort)
					return h != nil && h.OK
				},
				Alive: probe.Alive,
				Now:   time.Now,
				Wait:  setupMatTWaitContext,
			},
			Shim: shimstate.Reader{
				Authority:  gwAuth,
				Processes:  gwProcs,
				PublicPort: publicPort,
				HealthPort: publicPort,
				Warn:       call.Streams.Error,
			},
			Spawn: func(string, []string, string) (int, error) {
				shim, cleanup, err := f.spawnOwnedGuardian("shim", "mat-tok", setupCliTShimCfg{
					BindPort: int(publicPort),
					HealthOK: true,
				}, true)
				if err != nil {
					return 0, err
				}
				t.Cleanup(cleanup)
				return shim.pid, nil
			},
			Output: call.Streams.Output,
			Error:  call.Streams.Error,
		}
		out, err := gw.Start(ctx, req)
		if err != nil || !out.OK || !recoverProxy {
			return out, err
		}

		proxyProbe := probe
		if proxyTimeoutMS != "" {
			proxyProbe = procinfo.New(func(key string) (string, bool) {
				if key == "CODEX_GATEWAY_PROBE_TIMEOUT_MS" {
					return proxyTimeoutMS, true
				}
				return call.Lookup(key)
			})
		}
		proxyAuth := ownership.Authority{
			Records:   ownership.Store{Root: f.stateDir},
			Processes: proxyProcs,
			Probe:     &proxyProbe,
			Signal:    setupMatTCountedSignal(proxySignals),
			Legacy:    ownership.NodeGateway(installRoot, nil),
		}
		files := lifecycle.Files{StateDir: f.stateDir}
		mon, err := proxyrecovery.New(proxyrecovery.Options{
			Managed: true,
			Port:    proxyPort,
			Now:     time.Now,
			Probe:   proxyrecovery.ModelsProbe(proxyPort),
			Listening: func(lCtx context.Context) (bool, error) {
				lCtx, cancel := context.WithTimeout(lCtx, proxyProbe.Timeout())
				defer cancel()
				ln, lnErr := proxyProcs.ListenerEvidence(lCtx, proxyPort)
				if lnErr != nil {
					return false, lnErr
				}
				return ln.State != procinfo.ListenerAbsent, nil
			},
			BinaryExists: func() bool {
				_, statErr := os.Stat(f.proxyBin)
				return statErr == nil
			},
			Resolve: func(rCtx context.Context) (ownership.Owner, error) {
				return proxyAuth.Resolve(rCtx, "proxy", proxyPort)
			},
			Start: func(context.Context) (proxyrecovery.Child, error) {
				proxyMutateCalls.Add(1)
				return proxyrecovery.Child{}, errors.New("unexpected proxy start while port is held")
			},
			StopOwned: func(context.Context, procinfo.Record) error {
				proxyMutateCalls.Add(1)
				return errors.New("unexpected proxy stop while port is held by foreign or unowned listener")
			},
			Recorded: func(rCtx context.Context, pid int) (procinfo.Record, error) {
				rec, readErr := (ownership.Store{Root: f.stateDir}).ReadContext(rCtx, "proxy")
				if readErr != nil {
					return procinfo.Record{}, readErr
				}
				if rec.PID != pid {
					return procinfo.Record{}, fs.ErrNotExist
				}
				return rec, nil
			},
			WaitRelease: func(context.Context) bool { return false },
			Record:      files.Record,
		})
		if err != nil {
			return launch.Outcome{}, err
		}
		t.Cleanup(func() {
			_ = mon.Stop(context.WithoutCancel(t.Context()))
		})
		res, recErr := mon.Recover(ctx)
		if recErr != nil {
			return launch.Outcome{}, recErr
		}
		proxyRes = res
		return out, nil
	}
	return lc, &proxyRes, &snap, &proxyMutateCalls
}

func setupMatTHasJournalOutcome(t *testing.T, stateDir, wantEvent, wantOutcome string) bool {
	t.Helper()
	type journalRow struct {
		Event   string `json:"event"`
		Outcome string `json:"outcome"`
	}
	for _, raw := range (lifecycle.Files{StateDir: stateDir}).Records() {
		var row journalRow
		if err := json.Unmarshal(raw, &row); err == nil {
			if row.Event == wantEvent && row.Outcome == wantOutcome {
				return true
			}
		}
	}
	return false
}

// TestSetupOwnershipMatrix exercises all eight rows of the ownership matrix through setup.Run.
func TestSetupOwnershipMatrix(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"error: identified foreign node gateway listener on gateway port refuses without signal": {
			run: func(t *testing.T) {
				f := setupCliTNewFixture(t)
				decoy := setupMatTStartDecoy(t, f, "decoy-node", "foreign-node")
				proxyPort := setupMatTFreePort(t)
				stageProxy, installRoot := setupMatTPrepareWorld(t, f, decoy.port, proxyPort, nil)
				otherRoot := filepath.Join(f.root, "other-model-gateway")

				var gwSignals, proxySignals atomic.Int32
				probe := procinfo.New(f.call().Lookup)
				gwProcs := &setupMatTProcesses{
					base: probe,
					identityHook: func(pid int, id procinfo.Identity) procinfo.Identity {
						if pid == decoy.pid {
							id.Argv = []string{"/usr/bin/node", otherRoot + "/bin/model-gateway.js", "serve-shim"}
						}
						return id
					},
				}
				lc, _, _, _ := setupMatTNewLifecycle(t, f, stageProxy, installRoot, decoy.port, proxyPort, gwProcs, probe, &gwSignals, &proxySignals, false, "")
				ctx := setup.WithLifecycle(t.Context(), lc)
				code, ok := setupCliTRun(t, ctx, f.call(), false)
				if !ok {
					return
				}
				if code != 1 {
					t.Fatalf("setup.Run exit = %d, want 1; err=%q", code, f.errs.String())
				}
				wantText := fmt.Sprintf("PID %d owns :%d from a different install root (%s)", decoy.pid, decoy.port, otherRoot)
				if !strings.Contains(f.errs.String(), wantText) {
					t.Errorf("stderr = %q, want %q", f.errs.String(), wantText)
				}
				decoy.assertIntact(t, probe, &gwSignals)
			},
		},
		"error: second instance of same binary from other state root on gateway port refuses without signal": {
			run: func(t *testing.T) {
				f := setupCliTNewFixture(t)
				otherShim, cleanup, err := f.spawnOwnedGuardian("other-instance", "other-tok", setupCliTShimCfg{
					BindPort: 0,
					HealthOK: true,
				}, false)
				if err != nil {
					t.Fatalf("spawn second serve-shim instance: %v", err)
				}
				t.Cleanup(cleanup)

				probe := procinfo.New(f.call().Lookup)
				otherID, err := probe.Identity(t.Context(), otherShim.pid)
				if err != nil {
					t.Fatalf("sample second serve-shim PID %d: %v", otherShim.pid, err)
				}
				otherDecoy := &setupMatTDecoy{
					pid:   otherShim.pid,
					port:  uint16(otherShim.portNum),
					birth: otherID.Birth,
					token: otherID.StartToken,
				}
				proxyPort := setupMatTFreePort(t)
				stageProxy, installRoot := setupMatTPrepareWorld(t, f, otherDecoy.port, proxyPort, nil)

				var gwSignals, proxySignals atomic.Int32
				lc, _, _, _ := setupMatTNewLifecycle(t, f, stageProxy, installRoot, otherDecoy.port, proxyPort, probe, probe, &gwSignals, &proxySignals, false, "")
				ctx := setup.WithLifecycle(t.Context(), lc)
				code, ok := setupCliTRun(t, ctx, f.call(), false)
				if !ok {
					return
				}
				if code != 1 {
					t.Fatalf("setup.Run exit = %d, want 1; err=%q", code, f.errs.String())
				}
				wantText := fmt.Sprintf("could not confirm the owner of :%d (last observed PID %d)", otherDecoy.port, otherDecoy.pid)
				if !strings.Contains(f.errs.String(), wantText) {
					t.Errorf("stderr = %q, want %q", f.errs.String(), wantText)
				}
				otherDecoy.assertIntact(t, probe, &gwSignals)
				if h := shimstate.FetchHealth(t.Context(), otherDecoy.port); h == nil || !h.OK {
					t.Errorf("second serve-shim health = %+v, want OK", h)
				}
			},
		},
		"error: unresolvable or timed out listener on gateway port refuses with unknown-owner text without signal": {
			run: func(t *testing.T) {
				cases := map[string]struct {
					timeout bool
					wantSub string
				}{
					"error: port-owned listener without PID": {
						wantSub: "last observed PID unknown",
					},
					"error: listener probe budget exhaustion": {
						timeout: true,
						wantSub: "exhausted its 50ms budget",
					},
				}
				for name, tc := range cases {
					t.Run(name, func(t *testing.T) {
						f := setupCliTNewFixture(t)
						decoy := setupMatTStartDecoy(t, f, "decoy-node", "opaque-gw")
						proxyPort := setupMatTFreePort(t)
						extra := map[string]string{"CODEX_GATEWAY_PROBE_TIMEOUT_MS": "50"}
						stageProxy, installRoot := setupMatTPrepareWorld(t, f, decoy.port, proxyPort, extra)

						var gwSignals, proxySignals atomic.Int32
						probe := procinfo.New(f.call().Lookup)
						gwProcs := &setupMatTProcesses{
							base: probe,
							listenerHook: func(lCtx context.Context, port uint16) (procinfo.Listener, bool, error) {
								if port != decoy.port {
									return procinfo.Listener{}, false, nil
								}
								if tc.timeout {
									<-lCtx.Done()
									return procinfo.Listener{}, true, lCtx.Err()
								}
								return procinfo.Listener{State: procinfo.ListenerUnresolved}, true, nil
							},
						}
						lc, _, _, _ := setupMatTNewLifecycle(t, f, stageProxy, installRoot, decoy.port, proxyPort, gwProcs, probe, &gwSignals, &proxySignals, false, "")
						ctx := setup.WithLifecycle(t.Context(), lc)
						code, ok := setupCliTRun(t, ctx, f.call(), false)
						if !ok {
							return
						}
						if code != 1 {
							t.Fatalf("setup.Run exit = %d, want 1; err=%q", code, f.errs.String())
						}
						if !strings.Contains(f.errs.String(), tc.wantSub) {
							t.Errorf("stderr = %q, want substring %q", f.errs.String(), tc.wantSub)
						}
						if !setupMatTHasJournalOutcome(t, f.stateDir, "setup-owner-unknown", "owner-unknown") {
							t.Errorf("lifecycle.jsonl missing setup-owner-unknown event")
						}
						// The fixture's identity check must not inherit setup's short listener deadline.
						decoy.assertIntact(t, procinfo.New(nil), &gwSignals)
					})
				}
			},
		},
		"success: healthy foreign listener on proxy port keeps listener and uses proxy": {
			run: func(t *testing.T) {
				f := setupCliTNewFixture(t)
				proxyDecoy := setupMatTStartDecoy(t, f, "decoy-proxy-healthy", "proxy-healthy")
				gatewayPort := setupMatTFreePort(t)
				stageProxy, installRoot := setupMatTPrepareWorld(t, f, gatewayPort, proxyDecoy.port, nil)

				var gwSignals, proxySignals atomic.Int32
				probe := procinfo.New(f.call().Lookup)
				lc, proxyRes, snap, proxyMutates := setupMatTNewLifecycle(t, f, stageProxy, installRoot, gatewayPort, proxyDecoy.port, probe, probe, &gwSignals, &proxySignals, true, "")
				ctx := setup.WithLifecycle(t.Context(), lc)
				code, ok := setupCliTRun(t, ctx, f.call(), false)
				if !ok {
					return
				}
				if code != 0 {
					t.Fatalf("setup.Run exit = %d, want 0; err=%q log=%q", code, f.errs.String(), f.log.String())
				}
				if diff := gocmp.Diff(proxyrecovery.Healthy, proxyRes.State); diff != "" {
					t.Errorf("proxy recovery state mismatch (-want +got):\n%s", diff)
				}
				if snap.Shim.State != shimstate.RunningOurs || snap.Codex.Checks == nil || !snap.Codex.Checks.ProxyModels || !snap.Codex.Ready {
					t.Errorf("status snapshot = (shim:%s, codex:%+v), want (RunningOurs, ready with ProxyModels)", snap.Shim.State, snap.Codex)
				}
				requests := proxyDecoy.reqs(t)
				for _, target := range []string{"GET /v1/models", "GET /healthz"} {
					if !slices.Contains(requests, target) {
						t.Errorf("healthy foreign proxy reqs = %v, want %s", requests, target)
					}
				}
				if got := proxyMutates.Load(); got != 0 {
					t.Errorf("proxy start/stop attempts = %d, want 0", got)
				}
				proxyDecoy.assertIntact(t, probe, &proxySignals)
			},
		},
		"success: unhealthy identified foreign proxy starts gateway and records foreign-port-owner": {
			run: func(t *testing.T) {
				f := setupCliTNewFixture(t)
				proxyDecoy := setupMatTStartDecoy(t, f, "decoy-proxy-unhealthy", "proxy-foreign")
				gatewayPort := setupMatTFreePort(t)
				stageProxy, installRoot := setupMatTPrepareWorld(t, f, gatewayPort, proxyDecoy.port, nil)
				otherRoot := filepath.Join(f.root, "other-model-gateway")

				var gwSignals, proxySignals atomic.Int32
				probe := procinfo.New(f.call().Lookup)
				proxyProcs := &setupMatTProcesses{
					base: probe,
					identityHook: func(pid int, id procinfo.Identity) procinfo.Identity {
						if pid == proxyDecoy.pid {
							id.Argv = []string{"/usr/bin/node", otherRoot + "/bin/model-gateway.js", "proxy"}
						}
						return id
					},
				}
				lc, proxyRes, snap, proxyMutates := setupMatTNewLifecycle(t, f, stageProxy, installRoot, gatewayPort, proxyDecoy.port, probe, proxyProcs, &gwSignals, &proxySignals, true, "")
				ctx := setup.WithLifecycle(t.Context(), lc)
				code, ok := setupCliTRun(t, ctx, f.call(), false)
				if !ok {
					return
				}
				if code != 0 {
					t.Fatalf("setup.Run exit = %d, want 0; err=%q", code, f.errs.String())
				}
				if diff := gocmp.Diff(proxyrecovery.ForeignPortOwner, proxyRes.State); diff != "" {
					t.Errorf("proxy recovery state mismatch (-want +got):\n%s", diff)
				}
				if snap.Shim.State != shimstate.RunningOurs {
					t.Errorf("shim state = %s, want %s", snap.Shim.State, shimstate.RunningOurs)
				}
				if !setupMatTHasJournalOutcome(t, f.stateDir, "proxy-recovery-finished", "foreign-port-owner") {
					t.Errorf("lifecycle.jsonl missing foreign-port-owner outcome")
				}
				if got := proxyMutates.Load(); got != 0 {
					t.Errorf("proxy start/stop attempts = %d, want 0", got)
				}
				proxyDecoy.assertIntact(t, probe, &proxySignals)
			},
		},
		"success: unhealthy proxy without PID starts gateway and records port-owned": {
			run: func(t *testing.T) {
				f := setupCliTNewFixture(t)
				proxyDecoy := setupMatTStartDecoy(t, f, "decoy-proxy-unhealthy", "proxy-port-owned")
				gatewayPort := setupMatTFreePort(t)
				stageProxy, installRoot := setupMatTPrepareWorld(t, f, gatewayPort, proxyDecoy.port, nil)

				var gwSignals, proxySignals atomic.Int32
				probe := procinfo.New(f.call().Lookup)
				proxyProcs := &setupMatTProcesses{
					base: probe,
					listenerHook: func(_ context.Context, port uint16) (procinfo.Listener, bool, error) {
						if port == proxyDecoy.port {
							return procinfo.Listener{State: procinfo.ListenerUnresolved}, true, nil
						}
						return procinfo.Listener{}, false, nil
					},
				}
				lc, proxyRes, snap, proxyMutates := setupMatTNewLifecycle(t, f, stageProxy, installRoot, gatewayPort, proxyDecoy.port, probe, proxyProcs, &gwSignals, &proxySignals, true, "")
				ctx := setup.WithLifecycle(t.Context(), lc)
				code, ok := setupCliTRun(t, ctx, f.call(), false)
				if !ok {
					return
				}
				if code != 0 {
					t.Fatalf("setup.Run exit = %d, want 0; err=%q", code, f.errs.String())
				}
				if diff := gocmp.Diff(proxyrecovery.PortOwned, proxyRes.State); diff != "" {
					t.Errorf("proxy recovery state mismatch (-want +got):\n%s", diff)
				}
				if snap.Shim.State != shimstate.RunningOurs {
					t.Errorf("shim state = %s, want %s", snap.Shim.State, shimstate.RunningOurs)
				}
				if !setupMatTHasJournalOutcome(t, f.stateDir, "proxy-recovery-finished", "port-owned") {
					t.Errorf("lifecycle.jsonl missing port-owned outcome")
				}
				if got := proxyMutates.Load(); got != 0 {
					t.Errorf("proxy start/stop attempts = %d, want 0", got)
				}
				proxyDecoy.assertIntact(t, probe, &proxySignals)
			},
		},
		"success: unhealthy proxy probe timeout starts gateway and records owner-unknown": {
			run: func(t *testing.T) {
				f := setupCliTNewFixture(t)
				proxyDecoy := setupMatTStartDecoy(t, f, "decoy-proxy-unhealthy", "proxy-timeout")
				gatewayPort := setupMatTFreePort(t)
				stageProxy, installRoot := setupMatTPrepareWorld(t, f, gatewayPort, proxyDecoy.port, nil)

				var gwSignals, proxySignals atomic.Int32
				probe := procinfo.New(f.call().Lookup)
				proxyProcs := &setupMatTProcesses{
					base: probe,
					listenerHook: func(lCtx context.Context, port uint16) (procinfo.Listener, bool, error) {
						if port == proxyDecoy.port {
							<-lCtx.Done()
							return procinfo.Listener{}, true, lCtx.Err()
						}
						return procinfo.Listener{}, false, nil
					},
				}
				lc, proxyRes, snap, proxyMutates := setupMatTNewLifecycle(t, f, stageProxy, installRoot, gatewayPort, proxyDecoy.port, probe, proxyProcs, &gwSignals, &proxySignals, true, "50")
				ctx := setup.WithLifecycle(t.Context(), lc)
				code, ok := setupCliTRun(t, ctx, f.call(), false)
				if !ok {
					return
				}
				if code != 0 {
					t.Fatalf("setup.Run exit = %d, want 0; err=%q", code, f.errs.String())
				}
				if diff := gocmp.Diff(proxyrecovery.OwnerUnknown, proxyRes.State); diff != "" {
					t.Errorf("proxy recovery state mismatch (-want +got):\n%s", diff)
				}
				if snap.Shim.State != shimstate.RunningOurs {
					t.Errorf("shim state = %s, want %s", snap.Shim.State, shimstate.RunningOurs)
				}
				if !setupMatTHasJournalOutcome(t, f.stateDir, "proxy-recovery-finished", "owner-unknown") {
					t.Errorf("lifecycle.jsonl missing owner-unknown outcome")
				}
				if got := proxyMutates.Load(); got != 0 {
					t.Errorf("proxy start/stop attempts = %d, want 0", got)
				}
				proxyDecoy.assertIntact(t, probe, &proxySignals)
			},
		},
		"success: stale guardian record matching unrelated live decoy with different birth time retires and starts normally": {
			run: func(t *testing.T) {
				f := setupCliTNewFixture(t)
				unrelated := setupMatTStartDecoy(t, f, "decoy-node", "unrelated-recycled-pid")
				gatewayPort := setupMatTFreePort(t)
				proxyPort := setupMatTFreePort(t)
				stageProxy, installRoot := setupMatTPrepareWorld(t, f, gatewayPort, proxyPort, nil)

				stale := procinfo.Record{
					PID:        unrelated.pid,
					Command:    f.executable + " serve-shim",
					StartedAt:  procinfo.LegacyStart(unrelated.birth.Add(-2 * time.Hour)),
					Role:       "supervisor",
					StateRoot:  f.stateDir,
					Generation: "gen-stale-guardian",
					Port:       gatewayPort,
					Version:    setupCliTVersion,
					Image:      unrelated.image,
					StartToken: procinfo.StartToken(string(unrelated.token) + "-stale"),
				}
				if _, err := (ownership.Store{Root: f.stateDir}).PublishContext(t.Context(), "guardian", stale); err != nil {
					t.Fatalf("publish stale guardian record: %v", err)
				}

				var gwSignals, proxySignals atomic.Int32
				probe := procinfo.New(f.call().Lookup)
				lc, _, snap, _ := setupMatTNewLifecycle(t, f, stageProxy, installRoot, gatewayPort, proxyPort, probe, probe, &gwSignals, &proxySignals, false, "")
				ctx := setup.WithLifecycle(t.Context(), lc)
				code, ok := setupCliTRun(t, ctx, f.call(), false)
				if !ok {
					return
				}
				if code != 0 {
					t.Fatalf("setup.Run exit = %d, want 0; err=%q", code, f.errs.String())
				}
				wantWarn := fmt.Sprintf("model-gateway: pid record guardian retired because PID %d no longer belongs to this gateway", unrelated.pid)
				if !strings.Contains(f.errs.String(), wantWarn) {
					t.Errorf("stderr = %q, want retirement warning %q", f.errs.String(), wantWarn)
				}
				if snap.Shim.State != shimstate.RunningOurs || snap.Shim.PID == 0 || snap.Shim.PID == unrelated.pid {
					t.Errorf("status snapshot shim = %+v, want RunningOurs with new PID != %d", snap.Shim, unrelated.pid)
				}
				rec, err := (ownership.Store{Root: f.stateDir}).ReadContext(t.Context(), "guardian")
				if err != nil || rec.PID != snap.Shim.PID {
					t.Errorf("guardian record = (%+v, %v), want PID %d", rec, err, snap.Shim.PID)
				}
				unrelated.assertIntact(t, probe, &gwSignals)
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, tt.run)
	}
}
