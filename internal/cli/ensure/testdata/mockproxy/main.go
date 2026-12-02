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

// Command mockproxy is a lightweight stand-in proxy binary for ensure process E2E tests.
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"syscall"
	"time"
)

func main() {
	os.Exit(run())
}

func run() int {
	if os.Getenv("MODEL_GATEWAY_TEST_SANDBOX") == "" {
		_, _ = io.WriteString(os.Stderr, "mockproxy: MODEL_GATEWAY_TEST_SANDBOX is required\n")
		return 2
	}

	args := os.Args[1:]
	switch {
	case slices.Equal(args, []string{"--version"}):
		_, _ = fmt.Fprintln(os.Stdout, cmp.Or(os.Getenv("ENSURE_TEST_PROXY_VERSION"), "0.2.0"))
		return 0
	case slices.Equal(args, []string{"codex", "auth", "status"}):
		_, _ = io.WriteString(os.Stdout, "Signed in with a ChatGPT account\n")
		return 0
	case slices.Equal(args, []string{"serve", "--no-monitor"}):
		return serveProxy()
	default:
		_, _ = fmt.Fprintf(os.Stderr, "unexpected mockproxy args: %v\n", args)
		return 2
	}
}

func serveProxy() int {
	portStr := cmp.Or(os.Getenv("PORT"), os.Getenv("CODEX_GATEWAY_PROXY_PORT"))
	if portStr == "" {
		_, _ = io.WriteString(os.Stderr, "proxy missing PORT\n")
		return 1
	}

	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	var lc net.ListenConfig
	ln, err := lc.Listen(sigCtx, "tcp4", "127.0.0.1:"+portStr)
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "proxy listen %s: %v\n", portStr, err)
		return 1
	}
	defer func() { _ = ln.Close() }()

	relayClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	defer relayClient.CloseIdleConnections()

	upstreamURL := os.Getenv("ENSURE_TEST_UPSTREAM_URL")
	delayFlag := os.Getenv("ENSURE_TEST_PROXY_DELAY_FLAG")
	delayMS, _ := strconv.Atoi(os.Getenv("ENSURE_TEST_PROXY_DELAY_MS"))

	srv := &http.Server{
		ReadHeaderTimeout: 30 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/models" {
				if delayFlag != "" && delayMS > 0 && os.Remove(delayFlag) == nil {
					timer := time.NewTimer(time.Duration(delayMS) * time.Millisecond)
					select {
					case <-timer.C:
					case <-sigCtx.Done():
						timer.Stop()
						return
					case <-r.Context().Done():
						timer.Stop()
						return
					}
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"data":[{"id":"gpt-6-astra","display_name":"gpt-6-astra (codex)"}]}`)
				return
			}
			if r.URL.Path == "/v1/messages" && upstreamURL != "" {
				relaySSE(w, r, relayClient, upstreamURL+"/v1/messages")
				return
			}
			http.NotFound(w, r)
		}),
	}
	srv.SetKeepAlivesEnabled(false)

	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()

	select {
	case <-sigCtx.Done():
		_ = srv.Close()
		<-errCh
		return 0
	case serveErr := <-errCh:
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			_, _ = fmt.Fprintln(os.Stderr, serveErr)
			return 1
		}
		return 0
	}
}

func relaySSE(w http.ResponseWriter, r *http.Request, client *http.Client, target string) {
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, target, r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	resp, err := client.Do(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer func() { _ = resp.Body.Close() }()

	for k, vv := range resp.Header {
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	buf := make([]byte, 1024)
	for {
		n, rErr := resp.Body.Read(buf)
		if n > 0 {
			_, _ = w.Write(buf[:n])
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
		}
		if rErr != nil {
			break
		}
	}
}
