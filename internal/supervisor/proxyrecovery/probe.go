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

package proxyrecovery

import (
	"context"
	"crypto/tls"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"
)

const (
	// modelsTimeout bounds one whole probe call: the head, every redirect and the body
	// (lib/process-supervision.js:995). It also bounds each dial and each TLS handshake on its own.
	modelsTimeout = 2 * time.Second
	// maxModelsBody is the existing encoded body limit, retained for the health probe.
	maxModelsBody = 1 << 20
	// maxModelsRequests bounds the requests of one call, the first included.
	maxModelsRequests = 10
)

// ModelsProbe, named for its original endpoint, returns a probe of the proxy's /healthz on the loopback port. It
// requires a complete 200 response containing a JSON object with its own case-sensitive boolean ok set to true.
// Two seconds bound the whole call: the head, every redirect and the body. Only 301, 302, 303, 307 and 308 are
// followed, at most ten requests are sent, and a location with user information is refused. A body over 1 MiB of
// encoded body bytes, as sent and before any decoding, is no answer. When the call returns, its dials and TLS
// handshakes have ended and every connection they returned is closed; a standard library name lookup may outlast it.
func ModelsProbe(port uint16) func(context.Context) bool {
	url := "http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port))) + "/healthz"
	return func(ctx context.Context) bool {
		ctx, cancel := context.WithTimeout(ctx, modelsTimeout)
		dials := &callDials{}
		transport := callTransport(ctx, dials)
		// The call ends its dials and handshakes, waits for them and closes every connection they made, so that none
		// outlives it; the body is closed before.
		defer func() {
			cancel()
			dials.close()
			transport.CloseIdleConnections()
		}()
		client := &http.Client{Transport: transport, CheckRedirect: followModelsRedirect}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
		if err != nil {
			return false
		}
		req.Header.Set("User-Agent", "model-gateway")
		resp, err := client.Do(req)
		if err != nil {
			return false
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			return false
		}
		// Read the complete answer, but no more than one byte past the encoded body limit.
		body, err := io.ReadAll(io.LimitReader(resp.Body, maxModelsBody+1))
		if err != nil || len(body) > maxModelsBody {
			return false
		}
		// Raw values keep unrelated properties from affecting the result. As in JSON.parse, the last member of
		// an exact name wins, even when an earlier value has a different JSON type.
		// The standard decoder's nesting limit still applies, even to unrelated properties.
		var object map[string]jsontext.Value
		if err := json.Unmarshal(body, &object, jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true)); err != nil {
			return false
		}
		deadline, _ := ctx.Deadline()
		return object["ok"].Kind() == 't' && time.Now().Before(deadline) && ctx.Err() == nil
	}
}

// callTransport returns the transport of one probe call. It keeps no idle connection, so every request dials afresh;
// it never consults the environment's proxy settings; and it neither asks for nor decodes a compressed body, so the
// bound counts the bytes as sent. Its dials and TLS handshakes run on call, the call's context, and not on the
// request's: the transport detaches a dial in progress from the request's cancellation, and a dial or handshake that
// outlived the call would hold its connection after the probe returned. When the call ends they end with it; dials
// counts them so that the call can wait for them, and keeps every connection they made so that the call closes it. A
// name lookup that the standard library runs inside a dial is not joined: it may go on after the dial returned. The
// dialer tries the addresses of a name one after the other: the standard library's fast fallback would race a second
// address family and return the winner without waiting for the loser, whose attempt could then outlast the call.
func callTransport(call context.Context, dials *callDials) *http.Transport {
	dialer := &net.Dialer{Timeout: modelsTimeout, FallbackDelay: -1}
	return &http.Transport{
		Proxy: nil,
		DialContext: func(_ context.Context, network, address string) (net.Conn, error) {
			if !dials.begin() {
				return nil, errCallEnded
			}
			defer dials.end()
			conn, err := dialer.DialContext(call, network, address)
			if err != nil {
				return nil, err
			}
			dials.keep(conn)
			return conn, nil
		},
		DialTLSContext: func(_ context.Context, network, address string) (net.Conn, error) {
			if !dials.begin() {
				return nil, errCallEnded
			}
			defer dials.end()
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return nil, err
			}
			conn, err := dialer.DialContext(call, network, address)
			if err != nil {
				return nil, err
			}
			// The raw connection is kept, not the TLS one, whose close would first write an alert to the peer.
			dials.keep(conn)
			ctx, cancel := context.WithTimeout(call, modelsTimeout)
			defer cancel()
			tlsConn := tls.Client(conn, &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12})
			if err := tlsConn.HandshakeContext(ctx); err != nil {
				_ = conn.Close()
				return nil, err
			}
			return tlsConn, nil
		},
		DisableKeepAlives:  true,
		DisableCompression: true,
	}
}

// errCallEnded refuses a dial that the transport begins after its probe call ended.
var errCallEnded = errors.New("the probe call has ended")

// callDials counts the dials and handshakes of one probe call and keeps the connections they made. Once close is
// called it admits no new one; close returns when every admitted one has returned and every kept connection is closed.
type callDials struct {
	mu     sync.Mutex
	closed bool
	conns  []net.Conn
	wg     sync.WaitGroup
}

func (d *callDials) begin() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return false
	}
	d.wg.Add(1)
	return true
}

func (d *callDials) end() { d.wg.Done() }

func (d *callDials) keep(conn net.Conn) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.conns = append(d.conns, conn)
}

func (d *callDials) close() {
	d.mu.Lock()
	d.closed = true
	d.mu.Unlock()
	d.wg.Wait()
	d.mu.Lock()
	conns := d.conns
	d.conns = nil
	d.mu.Unlock()
	for _, conn := range conns {
		_ = conn.Close()
	}
}

// followModelsRedirect bounds the redirects of one call. The client itself follows only 301, 302, 303, 307 and 308,
// and returns a redirect without a location as it is.
func followModelsRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= maxModelsRequests {
		return errors.New("too many redirects")
	}
	if req.URL.User != nil {
		return errors.New("redirect target carries user information")
	}
	req.Header.Del("Referer")
	return nil
}
