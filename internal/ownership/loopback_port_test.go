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

package ownership_test

import (
	"errors"
	"fmt"
	"net/netip"
	"os"
	"testing"
)

// keepLoopbackPort decides whether a row keeps the listener it bound at bound, given the local address of every
// listening TCP socket the host reported and readErr, the error of reading them. The listener lookup by port number
// counts every listening socket of that number, so the row keeps the number exactly when its own socket is among the
// reported ones and no other socket listens on the same number, on any address: another IPv4 or IPv6 address, a
// wildcard address, or a second socket on the row's own address. Sockets on other numbers are ignored. A report that
// could not be read, or that does not show the row's own socket, says nothing about the others and is an error,
// never a reason to keep.
func keepLoopbackPort(bound netip.AddrPort, listening []netip.AddrPort, readErr error) (bool, error) {
	if readErr != nil {
		return false, fmt.Errorf("read the host's listening sockets: %w", readErr)
	}
	own, others := false, 0
	for _, l := range listening {
		switch {
		case l.Port() != bound.Port():
		case l == bound && !own:
			own = true
		default:
			others++
		}
	}
	if !own {
		return false, fmt.Errorf("the host's listening sockets do not show the row's own listener %v", bound)
	}
	return others == 0, nil
}

// TestKeepLoopbackPort decides when a row keeps the number the kernel gave its loopback listener: only when the
// host's listening sockets were read, show the row's own socket, and show no other socket on that number.
func TestKeepLoopbackPort(t *testing.T) {
	bound := netip.MustParseAddrPort("127.4.5.6:35917")
	tests := map[string]struct {
		listening []netip.AddrPort
		readErr   error
		want      bool
		// wantErr says the decision is a fixture error; cause, when set, is the error it must wrap.
		wantErr bool
		cause   error
	}{
		"success: no other listener on the number keeps it": {
			listening: []netip.AddrPort{
				netip.MustParseAddrPort("127.0.0.1:8080"),
				netip.MustParseAddrPort("0.0.0.0:22"),
				bound,
				netip.MustParseAddrPort("[::]:35918"),
			},
			want: true,
		},
		"success: only the row's own socket keeps the number": {
			listening: []netip.AddrPort{bound},
			want:      true,
		},
		"success: the same number on another IPv4 address takes another": {
			listening: []netip.AddrPort{netip.MustParseAddrPort("100.115.114.122:35917"), bound},
		},
		"success: the same number on an IPv6 address takes another": {
			listening: []netip.AddrPort{bound, netip.MustParseAddrPort("[::1]:35917")},
		},
		"success: the same number on the IPv4 wildcard address takes another": {
			listening: []netip.AddrPort{bound, netip.MustParseAddrPort("0.0.0.0:35917")},
		},
		"success: the same number on the IPv6 wildcard address takes another": {
			listening: []netip.AddrPort{netip.MustParseAddrPort("[::]:35917"), bound},
		},
		"success: a second socket on the row's own address takes another": {
			listening: []netip.AddrPort{bound, bound},
		},
		"error: an unreadable table is a fixture error": {
			listening: []netip.AddrPort{bound},
			readErr:   os.ErrPermission,
			wantErr:   true,
			cause:     os.ErrPermission,
		},
		"error: a report without the row's own socket is a fixture error": {
			listening: []netip.AddrPort{netip.MustParseAddrPort("127.0.0.1:8080")},
			wantErr:   true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := keepLoopbackPort(bound, tt.listening, tt.readErr)
			if (err != nil) != tt.wantErr {
				t.Fatalf("keepLoopbackPort(%v, %v, %v) error = %v; want an error: %t", bound, tt.listening, tt.readErr, err, tt.wantErr)
			}
			if tt.cause != nil && !errors.Is(err, tt.cause) {
				t.Errorf("keepLoopbackPort error %v does not wrap %v", err, tt.cause)
			}
			if got != tt.want {
				t.Errorf("keepLoopbackPort(%v, %v, %v) keeps the number: %t; want %t", bound, tt.listening, tt.readErr, got, tt.want)
			}
		})
	}
}
