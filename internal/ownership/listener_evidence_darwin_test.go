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

//go:build process && darwin

package ownership_test

import (
	"context"
	"net"
	"net/netip"
	"testing"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
)

// lookupRecorder records nothing on macOS, which has no proc filesystem to explain a listener answer with.
type lookupRecorder struct{}

// recordLookups returns a unchanged on macOS: nothing is recorded, so the resolver keeps its own evidence source.
func recordLookups(_ *testing.T, a ownership.Authority) (ownership.Authority, *lookupRecorder) {
	return a, nil
}

// listenerEvidence adds nothing on macOS, which has no proc filesystem to read the listener tables from, so a failure
// message there stays as it was.
func listenerEvidence(context.Context, uint16, *lookupRecorder, string) string { return "" }

// listenLoopback binds a TCP listener on the IPv4 address addr at a number the kernel chooses and keeps it. Unlike the
// Linux version it does not check whether another address of the host already listens on that number: this package's
// existing listener lookup on macOS starts a process (lsof), and this helper adds no reader of the kernel's socket list
// there. The caller closes the listener.
func listenLoopback(t testing.TB, addr netip.Addr) net.Listener {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp4", netip.AddrPortFrom(addr, 0).String())
	if err != nil {
		t.Fatal(err)
	}
	return ln
}
