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

package readiness

import (
	"bufio"
	"context"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// shadowProxyHost is the only host a shadow instance may ask about the shared proxy.
const shadowProxyHost = "127.0.0.1"

// maxShadowHeaderBytes bounds the bytes of every response header the shadow probe reads, the
// informational answers and the final one together, as Go's HTTP client transport does by default.
const maxShadowHeaderBytes = 10 << 20

// ShadowProxyReadiness checks the approved proxy models endpoint without testing credentials or binaries.
func ShadowProxyReadiness(ctx context.Context, probe ProxyAuthProbe) (state, auth string) {
	// Shadow mode never tests credentials, so auth is unknown in every state.
	if shadowModelsAnswering(ctx, probe.ProxyModelsURL) {
		return "ready", "unknown"
	}
	return "proxy-down", "unknown"
}

// shadowModelsAnswering performs the shadow probe's single exchange and reports whether it ended in a
// complete 200 answer within the body and time bounds.
//
// Only rawURL's port is used: the probe makes one GET /v1/models with the User-Agent model-gateway on
// its own direct connection to 127.0.0.1 at that port, sending neither the URL's user information, path
// or query, nor any cookie or credential. It never stats or runs the proxy binary, never calls the auth
// status callback and never uses the caller's client, the environment's proxy settings or a redirect.
// A URL that names another host, another scheme or no port is no answer and is not dialed.
//
// The exchange, from the dial to the end of the body, ends by the effective deadline: two seconds from
// its start, or the caller's deadline when that is earlier. The dial and the request run under a private
// context rooted at context.Background, so no value of the caller's context reaches net or net/http;
// the caller's cancellation reaches the exchange only through the bridge goroutine, which cancels the
// private context. The connection is dialed, owned and closed by this call, so no idle connection
// survives it, and the bridge and the interrupt callback have finished before it returns.
func shadowModelsAnswering(caller context.Context, rawURL string) bool {
	authority, ok := shadowProxyAuthority(rawURL)
	if !ok || caller.Err() != nil {
		return false
	}
	deadline := time.Now().Add(proxyModelsTimeout)
	if callerDeadline, ok := caller.Deadline(); ok && callerDeadline.Before(deadline) {
		deadline = callerDeadline
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()

	// The bridge carries the caller's cancellation into the private context, and nothing else of the
	// caller's context.
	stopBridge := make(chan struct{})
	bridged := make(chan struct{})
	go func() {
		defer close(bridged)
		select {
		case <-caller.Done():
			cancel()
		case <-stopBridge:
		}
	}()
	defer func() {
		close(stopBridge)
		<-bridged
	}()

	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp4", authority)
	if err != nil {
		return false
	}
	// The connection's own deadline enforces the effective deadline on every write and read; the callback
	// below moves it into the past when the private context ends first, which ends a blocked write or
	// read at once, a body read included.
	if err := conn.SetDeadline(deadline); err != nil {
		_ = conn.Close()
		return false
	}
	interrupted := make(chan struct{})
	stopInterrupt := context.AfterFunc(ctx, func() {
		defer close(interrupted)
		_ = conn.SetDeadline(time.Unix(1, 0))
	})
	var resp *http.Response
	defer func() {
		// The callback, once started, has finished before the connection closes. The connection
		// closes before the body, so closing an unfinished body cannot read on to drain it.
		if !stopInterrupt() {
			<-interrupted
		}
		_ = conn.Close()
		if resp != nil {
			_ = resp.Body.Close()
		}
	}()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+authority+"/v1/models", http.NoBody)
	if err != nil {
		return false
	}
	req.Header.Set("User-Agent", "model-gateway")
	req.Close = true
	if err := req.Write(conn); err != nil {
		return false
	}

	headers := &io.LimitedReader{R: conn, N: maxShadowHeaderBytes}
	br := bufio.NewReader(headers)
	for {
		resp, err = http.ReadResponse(br, req)
		if err != nil {
			return false
		}
		// An informational answer precedes the final one; 101 ends the exchange and is not 200.
		if resp.StatusCode < 100 || resp.StatusCode > 199 || resp.StatusCode == http.StatusSwitchingProtocols {
			break
		}
		_ = resp.Body.Close()
		resp = nil
	}
	if resp.StatusCode != http.StatusOK {
		return false
	}
	// The header bound ends with the final header; the body is bounded by the bytes it delivers.
	headers.N = math.MaxInt64
	// The whole body must arrive: one that fails or ends early is no answer, and one over
	// maxProxyModelsBody is not read further and is no answer either. Whatever the body holds is not
	// examined.
	n, err := io.Copy(io.Discard, io.LimitReader(resp.Body, maxProxyModelsBody+1))
	if err != nil || n > maxProxyModelsBody {
		return false
	}
	// An answer that completed after the effective deadline, or after the caller's context ended, is no
	// answer. The clock and the caller's own context decide, not the private context alone.
	return time.Now().Before(deadline) && caller.Err() == nil
}

// shadowProxyAuthority returns 127.0.0.1:<port> for an http URL that names 127.0.0.1 with an explicit
// nonzero port, and false for any other URL. Only the port is taken from the URL.
func shadowProxyAuthority(rawURL string) (string, bool) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme != "http" || u.Hostname() != shadowProxyHost {
		return "", false
	}
	port, err := strconv.ParseUint(u.Port(), 10, 16)
	if err != nil || port == 0 {
		return "", false
	}
	return net.JoinHostPort(shadowProxyHost, strconv.FormatUint(port, 10)), true
}
