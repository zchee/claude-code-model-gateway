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

package models

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
)

const (
	// idleTimeout bounds each wait of the listing exchange, after the source's req.setTimeout(3000)
	// (lib/process-supervision.js:40): the dial must finish within it, each read must return some bytes within it,
	// and each write call must finish within it. There is no total deadline, so a body that keeps arriving is not cut
	// off.
	idleTimeout = 3 * time.Second

	// maxHeaderBytes caps cumulative HTTP response header bytes across all interim and final sections at 1 MiB;
	// response bodies remain unbounded.
	maxHeaderBytes    = 1 << 20
	headerReadBufSize = 8192

	notRunning  = "model-gateway: shim not running (start it first)\n"
	invalidJSON = "model-gateway: invalid JSON from shim /v1/models\n"
)

var (
	// errNoListingPort reports a port setting that names no TCP port; no connection is attempted.
	errNoListingPort = errors.New("the shim listing port is not a TCP port")
	// errUpgraded reports a 101 answer: the connection then speaks another protocol and carries no listing.
	errUpgraded = errors.New("the shim switched protocols instead of answering")
	// errHeaderTooLarge reports cumulative response headers exceeding maxHeaderBytes.
	errHeaderTooLarge = errors.New("response header exceeded 1 MiB limit")
)

// Run prints the complete shim listing rather than rebuilding it from catalog rows.
func Run(ctx context.Context, call cmdctx.Call) int {
	body, err := fetchListing(ctx, call.Lookup)
	if err != nil {
		_, _ = io.WriteString(call.Streams.Error, notRunning)
		return 1
	}
	// JSON.parse(body.toString()) then JSON.stringify(value, null, 2) (lib/commands.js:3029-3031): DecodeWire
	// replaces malformed UTF-8 with U+FFFD and accepts exactly one value; EncodeState prints it with two-space
	// indentation and one final line feed.
	value, err := jsonx.DecodeWire(body)
	if err != nil {
		_, _ = io.WriteString(call.Streams.Error, invalidJSON)
		return 1
	}
	document, err := jsonx.EncodeState(value)
	if err != nil {
		_, _ = io.WriteString(call.Streams.Error, invalidJSON)
		return 1
	}
	_, _ = call.Streams.Log.Write(document)
	return 0
}

// fetchListing makes one HTTP/1.1 GET of the shim's listing on a connection of its own and returns the whole body of
// the final answer, whatever its status. The request carries only Host, User-Agent and Connection: close. This code
// reads no header of the answer (http.ReadResponse uses the framing headers to delimit the body), so a redirect is
// returned like any other answer and its Location is never parsed or followed. Interim 1xx answers other than 101
// are skipped; a 101 answer is an error and nothing is read after it.
//
// A caller's context that has already ended means no dial. Its end during the exchange closes the connection, which
// ends the read or write in progress. A cancellation seen after the body was read still gives an error. When
// fetchListing returns, the connection is closed and the callback that watches the context has either been stopped
// before it ran or has finished.
func fetchListing(ctx context.Context, lookup config.LookupEnv) ([]byte, error) {
	address, err := listingAddress(lookup)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	caller := ctx
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// The dial runs on this goroutine and returns before the exchange goes on.
	raw, err := (&net.Dialer{Timeout: idleTimeout}).DialContext(ctx, "tcp", address)
	if err != nil {
		if raw != nil {
			_ = raw.Close()
		}
		return nil, err
	}
	conn := idleConn{raw}
	// Whatever ends ctx closes the connection at once. The cleanup is the one owner of the close: it closes the
	// connection itself when the callback has not started, and otherwise waits until the callback has closed it. The
	// connection is closed before the response body, so that closing an unfinished body never reads the rest of it.
	callbackDone := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(callbackDone)
		_ = raw.Close()
	})
	var resp *http.Response
	defer func() {
		if stop() {
			_ = raw.Close()
		} else {
			<-callbackDone
		}
		if resp != nil {
			_ = resp.Body.Close()
		}
	}()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+"/v1/models", http.NoBody)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "model-gateway")
	req.Close = true
	if err := req.Write(conn); err != nil {
		return nil, err
	}
	// Interim answers are bounded cumulatively alongside the final header section; 1xx responses other than 101 are
	// skipped and a 101 answer returns errUpgraded before reading any switched bytes.
	br := bufio.NewReaderSize(conn, headerReadBufSize)
	totalHead := 0
	var finalHead []byte
	for {
		block, err := readHeaderBlock(br, &totalHead, maxHeaderBytes)
		if err != nil {
			if errors.Is(err, errHeaderTooLarge) {
				_ = raw.Close()
			}
			return nil, err
		}
		code, ok := parseStatusCode(block)
		if ok && code >= 100 && code <= 199 && code != http.StatusSwitchingProtocols {
			continue
		}
		finalHead = block
		break
	}
	if resp, err = http.ReadResponse(bufio.NewReader(io.MultiReader(bytes.NewReader(finalHead), br)), req); err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusSwitchingProtocols {
		_ = raw.Close()
		return nil, errUpgraded
	}
	// A body shorter than its declared length, or silent for idleTimeout, fails here; the part that arrived is never
	// returned.
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if err := cmp.Or(caller.Err(), ctx.Err()); err != nil {
		return nil, err
	}
	return body, nil
}

// listingAddress names the shim's listing listener: the worker port setting when it is set and nonempty, otherwise
// the public port (lib/commands.js:88-89), on 127.0.0.1. A value that is not an integer from 1 to 65535 names no port
// the shim could listen on, so it is an error and no connection is attempted.
func listingAddress(lookup config.LookupEnv) (string, error) {
	port := config.WorkerPort(lookup)
	if port != math.Trunc(port) || port < 1 || port > math.MaxUint16 {
		return "", errNoListingPort
	}
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port))), nil
}

// idleConn sets the connection's read deadline before each read and its write deadline before each write call, so
// that a read fails when no byte arrives within idleTimeout and a write call fails when it has not finished within
// idleTimeout.
type idleConn struct {
	net.Conn
}

func (c idleConn) Read(p []byte) (int, error) {
	if err := c.SetReadDeadline(time.Now().Add(idleTimeout)); err != nil {
		return 0, err
	}
	return c.Conn.Read(p)
}

func (c idleConn) Write(p []byte) (int, error) {
	if err := c.SetWriteDeadline(time.Now().Add(idleTimeout)); err != nil {
		return 0, err
	}
	return c.Conn.Write(p)
}

// readHeaderBlock reads one HTTP response header section ending with a blank line while charging every byte read
// across all interim and final sections against limit.
func readHeaderBlock(br *bufio.Reader, totalHead *int, limit int) ([]byte, error) {
	var block []byte
	for {
		var lineLen int
		for {
			frag, err := br.ReadSlice('\n')
			if *totalHead+len(frag) > limit {
				return nil, errHeaderTooLarge
			}
			*totalHead += len(frag)
			block = append(block, frag...)
			lineLen += len(frag)
			if errors.Is(err, bufio.ErrBufferFull) {
				continue
			}
			if err != nil {
				return nil, err
			}
			break
		}
		if lineLen == 1 || (lineLen == 2 && block[len(block)-2] == '\r') {
			return block, nil
		}
	}
}

func parseStatusCode(head []byte) (int, bool) {
	line, _, _ := bytes.Cut(head, []byte("\n"))
	line = bytes.TrimSuffix(line, []byte("\r"))
	if !bytes.HasPrefix(line, []byte("HTTP/")) {
		return 0, false
	}
	_, rest, ok := strings.Cut(string(line), " ")
	if !ok || len(rest) < 3 {
		return 0, false
	}
	code, err := strconv.Atoi(rest[:3])
	if err != nil || (len(rest) > 3 && rest[3] != ' ') {
		return 0, false
	}
	return code, true
}
