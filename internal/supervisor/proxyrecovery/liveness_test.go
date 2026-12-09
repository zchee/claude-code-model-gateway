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

//go:build unix

package proxyrecovery_test

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestProxyLiveness(t *testing.T) {
	type exchange struct {
		body    string
		status  int
		healthy bool
	}
	tests := map[string]struct {
		answers []exchange
		silent  bool
		closed  bool
	}{
		"success: each probe uses a fresh health connection": {answers: []exchange{
			{healthyProbeBody, http.StatusOK, true}, {healthyProbeBody, http.StatusOK, true},
		}},
		"success: health is a boolean property not a body literal": {answers: []exchange{
			{healthyProbeBody, http.StatusOK, true},
			{" \n{\"details\":{}, \"ok\" : true}\t", http.StatusOK, true},
			{`{"ok":false,"ok":true}`, http.StatusOK, true},
			{`{"ok":true,"ok":false}`, http.StatusOK, false},
		}},
		"error: http failure is not health": {answers: []exchange{{healthyProbeBody, http.StatusServiceUnavailable, false}}},
		"error: foreign answers are not health": {answers: []exchange{
			{"OK", http.StatusOK, false},
			{"", http.StatusOK, false},
			{`{"status":"up"}`, http.StatusOK, false},
			{`{"ok":false}`, http.StatusOK, false},
			{`{"ok":"true"}`, http.StatusOK, false},
			{`{"OK":true}`, http.StatusOK, false},
			{"null", http.StatusOK, false},
			{`[{"ok":true}]`, http.StatusOK, false},
			{`{"ok":true}{"ok":true}`, http.StatusOK, false},
		}},
		"error: no complete answer before deadline": {answers: []exchange{{}}, silent: true},
		"error: nothing listens":                    {closed: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if tt.closed {
				if healthy, _ := call(t, newProbe(t, boundNotListening(t)), t.Context(), func() {}); healthy {
					t.Fatal("a reserved, non-listening port reported healthy")
				}
				return
			}
			answers := make(chan exchange, len(tt.answers))
			for _, a := range tt.answers {
				answers <- a
			}
			close(answers)
			p := startProxy(t, func(path string, _ uint16) answer {
				// Keep both paths silent in the timeout case so the observed path, not the elapsed time, distinguishes them.
				if tt.silent {
					return answer{silent: true}
				}
				if path != "/healthz" {
					return answer{status: http.StatusNotFound, body: []byte(`{"data":[]}`)}
				}
				a, ok := <-answers
				if !ok {
					return answer{status: http.StatusInternalServerError}
				}
				return answer{status: a.status, body: []byte(a.body)}
			})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			probe := newProbe(t, p.port)
			wantWire := make([]head, 0, len(tt.answers))
			for i, a := range tt.answers {
				healthy, elapsed := call(t, probe, ctx, p.shutdown)
				wantWire = append(wantWire, head{
					Line: "GET /healthz HTTP/1.1", Host: fmt.Sprintf("127.0.0.1:%d", p.port),
					UserAgent: "model-gateway", Connection: i + 1,
				})
				connections, wire := p.seen()
				if diff := gocmp.Diff(wantWire, wire); diff != "" {
					t.Errorf("call %d (%d, %q): requests and accepted connection identities (-want +got):\n%s", i+1, a.status, a.body, diff)
				}
				if connections != i+1 || healthy != a.healthy {
					t.Errorf("call %d (%d, %q): connections=%d healthy=%t; want %d, %t", i+1, a.status, a.body, connections, healthy, i+1, a.healthy)
				}
				if tt.silent && (elapsed < deadlineEarliest || elapsed > deadlineLatest || !p.sawDeparture()) {
					t.Errorf("silent health exchange ended after %v; want the whole-call two-second deadline and observable client departure", elapsed)
				}
			}
		})
	}
}
