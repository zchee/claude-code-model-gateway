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

//go:build process && linux

package serveshim_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

const compatNetnsTDialTimeout = 5 * time.Second

func compatNetnsTVerifyLoopbackOnly(t *testing.T) {
	t.Helper()
	ifaces, err := net.Interfaces()
	if err != nil {
		t.Fatalf("inspect isolated netns interfaces: %v", err)
	}
	loReady := false
	for _, iface := range ifaces {
		if iface.Name == "lo" {
			if iface.Flags&net.FlagLoopback != 0 && iface.Flags&net.FlagUp != 0 {
				loReady = true
			}
			continue
		}
		if iface.Flags&net.FlagUp != 0 {
			t.Fatalf("isolated netns exposed unexpected up non-loopback interface %+v", iface)
		}
		addrs, err := iface.Addrs()
		if err != nil {
			t.Fatalf("inspect non-loopback interface %q in isolated netns: %v", iface.Name, err)
		}
		if len(addrs) != 0 {
			t.Fatalf("isolated netns exposed addresses %v on non-loopback interface %q", addrs, iface.Name)
		}
	}
	if !loReady {
		t.Fatalf("isolated netns must expose an up loopback interface before dialing, got %+v", ifaces)
	}
}

func compatNetnsTControlFamilies(t *testing.T, controls []net.Listener) (hasV4, hasV6 bool) {
	t.Helper()
	for _, ln := range controls {
		addr, ok := ln.Addr().(*net.TCPAddr)
		if !ok {
			t.Fatalf("control listener has unexpected address %T", ln.Addr())
		}
		ip := addr.AddrPort().Addr().Unmap()
		if ip.Is4() {
			hasV4 = true
		} else if ip.Is6() {
			hasV6 = true
		}
	}
	if !hasV4 {
		t.Fatal("IPv4 control listener missing; cannot proceed with connection-refusal check")
	}
	return hasV4, hasV6
}

func compatNetnsTRequireRefused(t *testing.T, network, host string, port int, when string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), compatNetnsTDialTimeout)
	defer cancel()

	var d net.Dialer
	addr := net.JoinHostPort(host, strconv.Itoa(port))
	conn, err := d.DialContext(ctx, network, addr)
	if conn != nil {
		_ = conn.Close()
	}
	if err == nil {
		t.Fatalf("unexpected TCP connection succeeded on former compatibility port %s %s; want ECONNREFUSED", addr, when)
	}
	if !errors.Is(err, unix.ECONNREFUSED) {
		t.Fatalf("dial %s %s returned %v; want ECONNREFUSED", addr, when, err)
	}
}

func compatNetnsTCheckSilentAndRefused(t *testing.T, port int, controls []net.Listener, when string) {
	t.Helper()
	fcpTCheckSilent(t, port, controls, when)
	if t.Failed() {
		// Stop immediately before dialing whenever descriptor scan or control calibration failed or detected a listener.
		t.FailNow()
	}
	_, hasV6 := compatNetnsTControlFamilies(t, controls)
	compatNetnsTRequireRefused(t, "tcp4", "127.0.0.1", port, when)
	if hasV6 {
		compatNetnsTRequireRefused(t, "tcp6", "::1", port, when)
	}
}

// TestFormerCompatibilityPortSilentNetNS verifies inside an isolated Linux network namespace that an unbound former compatibility port refuses TCP connections (ECONNREFUSED) after worker readiness and after serving a primary GET /v1/models request.
func TestFormerCompatibilityPortSilentNetNS(t *testing.T) {
	if control := os.Getenv(fcpTControlKey); control != "" {
		fcpTStandIn(t, control)
		return
	}

	rows := map[string]struct {
		hosts string
	}{
		"success: no hosts file":                          {},
		"success: a hosts file without the managed block": {hosts: "127.0.0.1 localhost\n::1 localhost\n"},
	}
	rowNames := []string{
		"success: no hosts file",
		"success: a hosts file without the managed block",
	}

	gatewaytest.RunIsolatedNetNSRows(t, rowNames, func(t *testing.T, row string) {
		tc, ok := rows[row]
		if !ok {
			t.Fatalf("unknown row %q", row)
		}
		compatNetnsTVerifyLoopbackOnly(t)
		hosts := fcpTHostsFile(t, tc.hosts)
		compat, public := configuredPort(t), configuredPort(t)
		controls := fcpTControls(t)

		s := fcpTStartShim(t, map[string]string{
			"CODEX_GATEWAY_COMPAT_PORT": strconv.Itoa(compat),
			"CODEX_GATEWAY_PORT":        strconv.Itoa(public),
			"CODEX_GATEWAY_HOSTS_FILE":  hosts,
		})
		s.awaitReady(t)
		child := s.nextChild(t)
		child.command(t, "serve", "serving")
		child.command(t, "report", "reported")

		compatNetnsTCheckSilentAndRefused(t, compat, controls, "once the worker reported")

		if diff := gocmp.Diff(http.StatusOK, fcpTGetModels(t, s, public)); diff != "" {
			t.Fatalf("GET /v1/models once the worker reported (-want +got):\n%s", diff)
		}

		compatNetnsTCheckSilentAndRefused(t, compat, controls, "once a GET /v1/models was answered")

		s.cancel()
		joinRun(t, s)
	})
}
