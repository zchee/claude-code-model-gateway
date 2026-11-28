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

package shimstate

import (
	"io"
	"net"
	"testing"
	"time"
)

// TestDialHealthDefault calls the health dial seam's default value directly, with the test's own context, against a
// loopback listener the test owns: the listener must accept that connection, and the connection returned must carry
// one byte each way. No HTTP exchange is involved and nothing is replaced, so nothing is restored. The dial comes
// first and the accept after it, on the test goroutine: the listener's backlog holds a connection the dial made, and
// every connection either side holds is given its cleanup the moment it exists.
func TestDialHealthDefault(t *testing.T) {
	const watchdog = 60 * time.Second
	tests := map[string]struct {
		network string
	}{
		"success: the default dialer connects over tcp to the address it is given": {network: "tcp"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			t.Cleanup(func() { _ = ln.Close() })

			var conn net.Conn
			var dialErr error
			var panicked any
			func() {
				defer func() { panicked = recover() }()
				conn, dialErr = dialHealth(t.Context(), tt.network, ln.Addr().String())
			}()
			if conn != nil {
				t.Cleanup(func() { _ = conn.Close() })
			}

			// The listener's deadline is the watchdog of the accept; it decides nothing about the dialer.
			if err := ln.(*net.TCPListener).SetDeadline(time.Now().Add(watchdog)); err != nil {
				t.Fatalf("set the listener's deadline: %v", err)
			}
			server, acceptErr := ln.Accept()
			if acceptErr == nil {
				t.Cleanup(func() { _ = server.Close() })
			}

			switch failed := panicked != nil || dialErr != nil; {
			case failed && acceptErr == nil:
				t.Fatalf("the default dialer reported failure (panic %v, error %v), yet the listener accepted a connection from %s", panicked, dialErr, server.RemoteAddr())
			case panicked != nil:
				t.Fatalf("the default dialer panicked: %v", panicked)
			case dialErr != nil:
				t.Fatalf("the default dialer could not connect to %s over %s: %v", ln.Addr(), tt.network, dialErr)
			case acceptErr != nil:
				t.Fatalf("the default dialer reported a connection to %s, but the listener accepted none within %v: %v", ln.Addr(), watchdog, acceptErr)
			case conn == nil:
				t.Fatalf("the default dialer returned neither a connection nor an error")
			}

			if conn.RemoteAddr().String() != ln.Addr().String() {
				t.Errorf("the connection goes to %s; want %s", conn.RemoteAddr(), ln.Addr())
			}
			if conn.LocalAddr().String() != server.RemoteAddr().String() {
				t.Errorf("the connection the listener accepted comes from %s; the dialled one is %s", server.RemoteAddr(), conn.LocalAddr())
			}
			deadline := time.Now().Add(watchdog)
			_ = conn.SetDeadline(deadline)
			_ = server.SetDeadline(deadline)
			buf := make([]byte, 1)
			if _, err := conn.Write([]byte{'q'}); err != nil {
				t.Fatalf("write on the dialled connection: %v", err)
			}
			if _, err := io.ReadFull(server, buf); err != nil || buf[0] != 'q' {
				t.Fatalf("the listener's side read %q, %v; want %q", buf, err, "q")
			}
			if _, err := server.Write([]byte{'r'}); err != nil {
				t.Fatalf("write on the accepted connection: %v", err)
			}
			if _, err := io.ReadFull(conn, buf); err != nil || buf[0] != 'r' {
				t.Fatalf("the dialled connection read %q, %v; want %q", buf, err, "r")
			}
		})
	}
}
