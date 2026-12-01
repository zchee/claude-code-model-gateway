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

package catalog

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
)

const (
	maxHeaderBytes = 1 << 20
	maxBodyBytes   = 16 << 20

	shimModelsTimeout  = 3 * time.Second
	shimHealthTimeout  = 2 * time.Second
	proxyModelsTimeout = 3 * time.Second
	headerReadBufSize  = 8192
)

var (
	errUpgraded       = errors.New("the server switched protocols instead of answering")
	errHeaderTooLarge = errors.New("response header exceeded 1 MiB limit")
	errBodyTooLarge   = errors.New("response body exceeded 16 MiB limit")
)

type httpReply struct {
	status int
	body   []byte
}

// loopbackAddress validates port and returns 127.0.0.1:<port>.
func loopbackAddress(port float64, errBadPort error) (string, error) {
	if port != math.Trunc(port) || port < 1 || port > math.MaxUint16 {
		return "", errBadPort
	}
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port))), nil
}

// fetchLoopback performs one HTTP/1.1 GET against a loopback TCP address with strict cumulative
// interim+final header bounds (1 MiB) and decoded body bounds (16 MiB), closing the socket as soon
// as either bound or the caller context ends.
func fetchLoopback(ctx context.Context, addr, path string, timeout time.Duration) (httpReply, error) {
	if err := ctx.Err(); err != nil {
		return httpReply{}, err
	}
	caller := ctx
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	raw, err := (&net.Dialer{}).DialContext(reqCtx, "tcp", addr)
	if err != nil {
		if raw != nil {
			_ = raw.Close()
		}
		return httpReply{}, err
	}
	if deadline, ok := reqCtx.Deadline(); ok {
		_ = raw.SetDeadline(deadline)
	}
	callbackDone := make(chan struct{})
	stop := context.AfterFunc(reqCtx, func() {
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

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "http://"+addr+path, http.NoBody)
	if err != nil {
		return httpReply{}, err
	}
	req.Header.Set("User-Agent", "model-gateway")
	req.Close = true
	if err := req.Write(raw); err != nil {
		return httpReply{}, err
	}

	br := bufio.NewReaderSize(raw, headerReadBufSize)
	totalHead := 0
	var finalHead []byte
	for {
		block, err := readHeaderBlock(br, &totalHead, maxHeaderBytes)
		if err != nil {
			if errors.Is(err, errHeaderTooLarge) {
				_ = raw.Close()
			}
			return httpReply{}, err
		}
		code, ok := parseStatusCode(block)
		if ok && code >= 100 && code <= 199 && code != http.StatusSwitchingProtocols {
			continue
		}
		finalHead = block
		break
	}

	resp, err = http.ReadResponse(bufio.NewReader(io.MultiReader(bytes.NewReader(finalHead), br)), req)
	if err != nil {
		return httpReply{}, err
	}
	if resp.StatusCode == http.StatusSwitchingProtocols {
		_ = raw.Close()
		return httpReply{}, errUpgraded
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes+1))
	if len(body) > maxBodyBytes {
		_ = raw.Close()
		return httpReply{}, errBodyTooLarge
	}
	if err != nil {
		return httpReply{}, err
	}
	if err := cmp.Or(caller.Err(), reqCtx.Err()); err != nil {
		return httpReply{}, err
	}
	return httpReply{status: resp.StatusCode, body: body}, nil
}

// readHeaderBlock reads one HTTP response header section ending with a blank line while charging
// every byte read across all interim and final sections against maxHeaderBytes.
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

func boundedProbeClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy:                  nil,
			DialContext:            (&net.Dialer{Timeout: timeout}).DialContext,
			DisableKeepAlives:      true,
			DisableCompression:     true,
			MaxResponseHeaderBytes: maxHeaderBytes,
		},
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return errors.New("too many redirects")
			}
			if req.URL.User != nil {
				return errors.New("redirect target carries credentials")
			}
			req.Header.Del("Referer")
			return nil
		},
		Timeout: timeout,
	}
}
