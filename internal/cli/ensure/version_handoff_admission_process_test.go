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

//go:build (linux || darwin) && process

package ensure

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/ownership"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
	statuscore "github.com/zchee/claude-model-gateway/internal/status"
)

// The public listener kinds the version-change handoff can meet. Every kind but vhPublicOurs leaves the gateway start
// that follows the handoff without an endpoint it may use, so the proven proxy must not be signalled for it.
const (
	vhPublicOurs = iota
	vhPublicForeign
	vhPublicUnrecorded
	vhPublicUnresolved
	vhPublicObserveError
)

// TestVersionChangeClassifiesPublicListenerBeforeStoppingProxy drives the proxy handoff of a version change with a
// proven proxy of this state root and a public listener of each kind. The fake process host records every public
// observation and every signal in order; the signal closes the proxy's real loopback listener, as a terminated proxy
// would.
func TestVersionChangeClassifiesPublicListenerBeforeStoppingProxy(t *testing.T) {
	tests := map[string]struct {
		public int
		linked bool
	}{
		"success: newer linked proxy reaches the exact-record handoff": {
			public: vhPublicOurs,
			linked: true,
		},
		"success: proven public supervisor lets the outdated proxy be handed off": {
			public: vhPublicOurs,
		},
		"error: foreign Node listener on the public port leaves the proxy running": {
			public: vhPublicForeign,
		},
		"error: identified but unrecorded public listener leaves the proxy running": {
			public: vhPublicUnrecorded,
		},
		"error: unresolved public listener leaves the proxy running": {
			public: vhPublicUnresolved,
		},
		"error: failed public observation leaves the proxy running": {
			public: vhPublicObserveError,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			home, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			state := filepath.Join(home, ".claude", "claude-model-gateway")
			if err := os.MkdirAll(state, 0o700); err != nil {
				t.Fatal(err)
			}
			// Production reaches the handoff only below ensure's own observation of the home.
			anchor, err := configanchor.Observe(home)
			if err != nil {
				t.Fatalf("fixture: observe home: %v", err)
			}
			t.Cleanup(func() { _ = anchor.Close() })
			if anchor.GoGateway() == nil || anchor.LegacyGateway() != nil {
				t.Fatal("fixture: want the default directory present and the legacy directory absent")
			}
			proxy, proxyPort := vhListen(t)
			_, publicPort := vhListen(t)
			vars := map[string]string{
				"HOME":                     home,
				"CODEX_GATEWAY_PORT":       strconv.Itoa(int(publicPort)),
				"CODEX_GATEWAY_PROXY_PORT": strconv.Itoa(int(proxyPort)),
			}
			lookup := func(key string) (string, bool) { v, ok := vars[key]; return v, ok }
			homeDir := func() (string, error) { return home, nil }
			call := cmdctx.Call{Paths: paths.New(lookup, homeDir, homeDir), Lookup: lookup}

			host := &vhHost{
				proxyPID: 111, publicPID: 222, proxyPort: proxyPort, publicPort: publicPort,
				proxyAlive: true, public: tt.public, identities: make(map[int]procinfo.Identity),
			}
			records := ownership.Store{Root: state}
			host.identities[host.proxyPID] = vhRecord(t, records, host.proxyPID, proxyPort, "proxy", "proxy", filepath.Join(state, "bin", "claude-code-proxy"))
			switch tt.public {
			case vhPublicOurs:
				host.identities[host.publicPID] = vhRecord(t, records, host.publicPID, publicPort, "guardian", "supervisor", filepath.Join(state, "bin", "model-gateway"), "serve-shim")
			case vhPublicForeign:
				script := filepath.Join(home, "other-model-gateway", "bin", "model-gateway.js")
				host.identities[host.publicPID] = vhIdentity(host.publicPID, "/usr/local/bin/node", script)
			case vhPublicUnrecorded:
				host.identities[host.publicPID] = vhIdentity(host.publicPID, "/usr/local/bin/unrelated-listener")
			}
			// The handoff is reached only with a proxy proven by this state root; only the control's public holder
			// is proven as well.
			probe := ownership.Authority{Records: records, Processes: host}
			if owner, err := probe.Resolve(t.Context(), "proxy", proxyPort); err != nil || owner.Class != ownership.Ours {
				t.Fatalf("fixture: proxy resolves as (%v, %v); want ours", owner.Class, err)
			}
			if owner, _ := probe.Resolve(t.Context(), "guardian", publicPort); (owner.Class == ownership.Ours) != (tt.public == vhPublicOurs) {
				t.Fatalf("fixture: public holder resolves as %v for listener kind %d", owner.Class, tt.public)
			}
			host.events = nil
			ctx := context.WithValue(configanchor.With(t.Context(), anchor), restartProxyAuthorityKey{}, func(a ownership.Authority) ownership.Authority {
				a.Processes = host
				a.Signal = func(_ context.Context, id procinfo.Identity, sig os.Signal) error {
					host.events = append(host.events, fmt.Sprintf("signal %d %v", id.PID, sig))
					if id.PID != host.proxyPID || sig != syscall.SIGTERM {
						return fmt.Errorf("unexpected signal %v to fixture PID %d", sig, id.PID)
					}
					host.proxyAlive = false
					return proxy.Close()
				}
				// The fake proxy exits at its terminate, so a correct stop never needs a settle wait.
				a.Wait = func(context.Context, time.Duration) error { return errors.New("unexpected settle wait") }
				return a
			})

			var restarted bool
			if tt.linked {
				vars["CODEX_GATEWAY_WORKER_PORT"] = strconv.Itoa(gatewaytest.ReservePort(t, os.TempDir()))
				restarted, err = vhRunLinked(t, ctx, call, state, home)
			} else {
				restarted, err = restartProxyForVersionChange(ctx, call, state)
			}

			signals := slices.DeleteFunc(slices.Clone(host.events), func(e string) bool { return e == "public" })
			if tt.public == vhPublicOurs {
				if !restarted || err != nil {
					t.Errorf("handoff = (%t, %v); want (true, nil)", restarted, err)
				}
				want := []string{fmt.Sprintf("signal %d %v", host.proxyPID, syscall.SIGTERM)}
				if diff := gocmp.Diff(want, signals); diff != "" {
					t.Errorf("signals (-want +got):\n%s", diff)
				}
				if host.proxyAlive || tcpPortListening(t.Context(), proxyPort) {
					t.Error("clean handoff left the outdated proxy listening")
				}
				return
			}
			if len(signals) != 0 {
				t.Errorf("refusal signalled the proven proxy: events=%v", host.events)
			}
			if !slices.Contains(host.events, "public") {
				t.Errorf("the public listener was never observed: events=%v", host.events)
			}
			if restarted || err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("handoff = (%t, %v); want an explicit refusal", restarted, err)
			}
			if !host.proxyAlive || !tcpPortListening(t.Context(), proxyPort) {
				t.Error("the proven proxy is no longer listening after the refusal")
			}
		})
	}
}

// vhRunLinked exercises the full ensure path with an older serving marker and the synthetic listener authority.
func vhRunLinked(t *testing.T, ctx context.Context, call cmdctx.Call, state, home string) (bool, error) {
	t.Helper()
	const oldVersion = "1.0.0\n"
	if err := os.WriteFile(filepath.Join(state, "proxy-serving-version.txt"), []byte(oldVersion), 0o600); err != nil {
		t.Fatal(err)
	}
	public, _ := call.Lookup("CODEX_GATEWAY_PORT")
	if err := os.WriteFile(filepath.Join(home, ".claude", "settings.json"), []byte(`{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:`+public+`"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(state, "bin"), 0o700); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(home, "manual-proxy")
	if err := os.WriteFile(target, []byte("#!/bin/sh\n[ \"$1\" = --version ] || exit 2\nprintf '%s\\n' 'claude-code-proxy 2.0.0'\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(state, "bin", "claude-code-proxy")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	before, err := os.Lstat(link)
	if err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	call.Streams = argscan.Streams{Log: &stdout, Output: &stdout, Error: &stderr}
	call.Cwd = func() (string, error) { return home, nil }
	call.Version = func() string { return "1.0.0" }
	var calls []launch.StartRequest
	ctx = WithLifecycle(ctx, Lifecycle{
		Start: func(_ context.Context, _ cmdctx.Call, req launch.StartRequest, _ func(string)) (launch.Outcome, error) {
			calls = append(calls, req)
			return launch.Outcome{OK: true}, nil
		},
		RunPickerGuard: func(context.Context, cmdctx.Call) error { return nil },
		ReadStatus: func(context.Context, cmdctx.Call) (statuscore.Snapshot, error) {
			return statuscore.Snapshot{}, nil
		},
	})
	code := Run(ctx, call, false)
	if after, err := os.Lstat(link); err != nil || !os.SameFile(before, after) {
		t.Errorf("proxy link entry changed during handoff: %v, %v", after, err)
	}
	if got, err := os.Readlink(link); err != nil || got != target {
		t.Errorf("proxy link after handoff = (%q, %v); want %q", got, err, target)
	}
	if got, err := os.ReadFile(filepath.Join(state, "proxy-serving-version.txt")); err != nil || string(got) != oldVersion {
		t.Errorf("serving marker after handoff = (%q, %v); want %q", got, err, oldVersion)
	}
	if code != 0 || stderr.Len() != 0 {
		return false, fmt.Errorf("ensure exit=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
	if len(calls) != 1 || calls[0].Operation != "ensure" || calls[0].ResumeIntent || calls[0].ForceRestart {
		t.Errorf("unexpected ensure start calls: %+v", calls)
	}
	return len(calls) == 1 && calls[0].PreserveRunning, nil
}

// vhListen opens a private loopback listener; the production port is never used.
func vhListen(t *testing.T) (net.Listener, uint16) {
	t.Helper()
	var cfg net.ListenConfig
	for {
		listener, err := cfg.Listen(t.Context(), "tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := uint16(listener.Addr().(*net.TCPAddr).Port)
		if port == 18764 {
			_ = listener.Close()
			continue
		}
		t.Cleanup(func() { _ = listener.Close() })
		return listener, port
	}
}

func vhIdentity(pid int, argv ...string) procinfo.Identity {
	image := procinfo.Image{Path: argv[0], Device: 1, Inode: uint64(pid)}
	return procinfo.Identity{
		PID: pid, Argv: argv, Birth: time.Unix(1, 0),
		Image: procinfo.ImageEvidence{Image: image, DirectFromExecutable: true}, StartToken: procinfo.StartToken(fmt.Sprintf("lifetime-%d", pid)),
	}
}

// vhRecord publishes the record of a synthetic process of this state root and returns the live identity that matches
// it in every field.
func vhRecord(t *testing.T, records ownership.Store, pid int, port uint16, name, role, executable string, args ...string) procinfo.Identity {
	t.Helper()
	id := vhIdentity(pid, append([]string{executable}, args...)...)
	published, err := records.PublishContext(t.Context(), name, procinfo.Record{
		PID: pid, Port: port, Role: role, Command: strings.Join(id.Argv, " "), StateRoot: records.Root,
		Image: id.Image.Image, StartToken: id.StartToken, StartedAt: procinfo.LegacyStart(id.Birth), Generation: name + "-generation", Version: "1.0.0",
	})
	if err != nil || !published {
		t.Fatalf("fixture: publish record %s = (%t, %v)", name, published, err)
	}
	return id
}

// vhHost is the process evidence of the handoff: the proxy and public ports of the fixture and nothing else.
type vhHost struct {
	proxyPID, publicPID   int
	proxyPort, publicPort uint16
	proxyAlive            bool
	public                int
	identities            map[int]procinfo.Identity
	events                []string
}

func (h *vhHost) ListenerEvidence(_ context.Context, port uint16) (procinfo.Listener, error) {
	switch port {
	case h.proxyPort:
		if h.proxyAlive {
			return procinfo.Listener{State: procinfo.ListenerIdentified, PID: h.proxyPID}, nil
		}
		return procinfo.Listener{State: procinfo.ListenerAbsent}, nil
	case h.publicPort:
		h.events = append(h.events, "public")
		switch h.public {
		case vhPublicObserveError:
			return procinfo.Listener{State: procinfo.ListenerUnknown}, errors.New("fixture listener observation failed")
		case vhPublicUnresolved:
			return procinfo.Listener{State: procinfo.ListenerUnresolved}, nil
		}
		return procinfo.Listener{State: procinfo.ListenerIdentified, PID: h.publicPID}, nil
	}
	return procinfo.Listener{}, fmt.Errorf("unexpected fixture port %d", port)
}

func (h *vhHost) Identity(ctx context.Context, pid int) (procinfo.Identity, error) {
	if alive, _ := h.Alive(ctx, pid); !alive {
		return procinfo.Identity{}, os.ErrNotExist
	}
	return h.identities[pid], nil
}

func (h *vhHost) Table(context.Context) (map[int]procinfo.Identity, error) {
	return nil, errors.New("unexpected process-table observation")
}

func (h *vhHost) Alive(_ context.Context, pid int) (bool, error) {
	_, known := h.identities[pid]
	return known && (pid != h.proxyPID || h.proxyAlive), nil
}
