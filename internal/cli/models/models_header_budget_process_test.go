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

//go:build process

package models_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"
)

const modelsHdrTLimit = 1 << 20

// modelsHdrTWriteAndWatch writes header chunks, optionally holds open until release or peer close so the client must
// close actively when its header budget trips, and reports the write result and observed peer closure.
func modelsHdrTWriteAndWatch(chunks []string, body string, hold bool, report chan<- modelsRowsTEndReport) modelsRowsTHandler {
	return func(conn net.Conn, _ *bufio.Reader, _ <-chan struct{}) {
		var rep modelsRowsTEndReport
		if err := conn.SetDeadline(time.Now().Add(modelsTConnectionLimit)); err != nil {
			rep.write = err
			modelsRowsTSend(report, rep)
			return
		}
		for _, chunk := range chunks {
			if _, err := io.WriteString(conn, chunk); err != nil {
				if hold && (errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET)) {
					rep.read = modelsRowsTEnd
				} else {
					rep.write = err
				}
				modelsRowsTSend(report, rep)
				return
			}
		}
		if body != "" {
			if _, err := io.WriteString(conn, body); err != nil {
				if hold && (errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET)) {
					rep.read = modelsRowsTEnd
				} else {
					rep.write = err
				}
				modelsRowsTSend(report, rep)
				return
			}
		}
		if !hold {
			modelsRowsTSend(report, rep)
			return
		}
		if err := conn.SetReadDeadline(time.Now().Add(modelsRowsTEndLimit)); err != nil {
			rep.read = err.Error()
			modelsRowsTSend(report, rep)
			return
		}
		buf := make([]byte, 1)
		n, err := conn.Read(buf)
		rep.read = modelsRowsTClassify(n, err)
		modelsRowsTSend(report, rep)
	}
}

func modelsHdrTPaddedSection(totalBytes, bodyLen int) string {
	base := fmt.Sprintf("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n", bodyLen)
	prefix := "X-Pad: "
	suffix := "\r\n\r\n"
	pad := totalBytes - len(base) - len(prefix) - len(suffix)
	if pad < 0 {
		panic("header budget smaller than base headers")
	}
	return base + prefix + strings.Repeat("a", pad) + suffix
}

func TestModelsResponseHeaderBudget(t *testing.T) {
	body := `{"object":"list","data":[{"id":"bounded-model"}]}`
	wantLog := "{\n  \"object\": \"list\",\n  \"data\": [\n    {\n      \"id\": \"bounded-model\"\n    }\n  ]\n}\n"
	largeID := strings.Repeat("m", modelsHdrTLimit+2048)
	largeBody := `{"id":"` + largeID + `"}`
	largeWantLog := "{\n  \"id\": \"" + largeID + "\"\n}\n"

	interim := "HTTP/1.1 103 Early Hints\r\nLink: </v1/models>; rel=preload\r\n\r\n"

	tests := map[string]struct {
		chunks    []string
		body      string
		hold      bool
		want      modelsTOutcome
		wantClose bool
	}{
		"success: final response header at the exact 1 MiB limit succeeds": {
			chunks: []string{modelsHdrTPaddedSection(modelsHdrTLimit, len(body))},
			body:   body,
			want:   modelsTOutcome{Log: wantLog},
		},
		"success: cumulative interim 1xx and final headers within 1 MiB limit succeed": {
			chunks: []string{
				interim,
				modelsHdrTPaddedSection(modelsHdrTLimit-len(interim), len(body)),
			},
			body: body,
			want: modelsTOutcome{Log: wantLog},
		},
		"error: final response header one byte past 1 MiB is refused and closes connection": {
			chunks:    []string{modelsHdrTPaddedSection(modelsHdrTLimit+1, len(body))},
			hold:      true,
			want:      modelsTOutcome{Status: 1, Error: modelsTNotRunning},
			wantClose: true,
		},
		"error: single endless header line without newline past 1 MiB is refused early": {
			chunks:    []string{"HTTP/1.1 200 OK\r\nX-Line: " + strings.Repeat("x", modelsHdrTLimit)},
			hold:      true,
			want:      modelsTOutcome{Status: 1, Error: modelsTNotRunning},
			wantClose: true,
		},
		"error: cumulative interim 1xx headers pushing past 1 MiB are refused": {
			chunks: []string{
				interim,
				interim,
				modelsHdrTPaddedSection(modelsHdrTLimit-len(interim), len(body)),
			},
			hold:      true,
			want:      modelsTOutcome{Status: 1, Error: modelsTNotRunning},
			wantClose: true,
		},
		"success: body exceeding 1 MiB remains uncapped under bounded response headers": {
			chunks: []string{fmt.Sprintf("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n", len(largeBody))},
			body:   largeBody,
			want:   modelsTOutcome{Log: largeWantLog},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			report := make(chan modelsRowsTEndReport, 1)
			listing := modelsRowsTStart(t, modelsHdrTWriteAndWatch(tt.chunks, tt.body, tt.hold, report))
			var out modelsRowsTStreams
			call := modelsTCall(t, map[string]string{"CODEX_GATEWAY_PORT": listing.port()}, out.streams())
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ret, released := modelsRowsTAwait(t, modelsTInvoke(ctx, call), modelsTCeiling, cancel, listing.stop)
			if ret.panicked != nil {
				t.Fatalf("Run panicked: %v", ret.panicked)
			}
			if released {
				t.Fatalf("Run had not returned within %v", modelsTCeiling)
			}
			modelsRowsTCompare(t, tt.want, out.outcome(ret.status), listing.seen())
			if !tt.wantClose {
				return
			}
			bound := time.NewTimer(modelsRowsTEndLimit)
			defer bound.Stop()
			select {
			case rep := <-report:
				if rep.write != nil {
					t.Fatalf("fixture failure: write response: %v", rep.write)
				}
				if rep.read != modelsRowsTEnd {
					t.Errorf("peer close after oversized header = %q, want %q", rep.read, modelsRowsTEnd)
				}
			case <-bound.C:
				t.Errorf("listener did not observe peer close within %v", modelsRowsTEndLimit)
			}
		})
	}
}
