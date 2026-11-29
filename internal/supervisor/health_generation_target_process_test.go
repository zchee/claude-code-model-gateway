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

//go:build process && (darwin || linux)

package supervisor_test

import (
	"net/http"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// TestHealthGenerationMethodAndTarget checks which answers gain the startup ID on the public wire. Only a raw target
// whose part before the first ? is /healthz, with a worker answer that has a body, is rewritten, whatever the method;
// any other target is relayed as the worker sent it, even when its parsed path is /healthz and its document carries
// the reserved member. A bodyless answer to the health target keeps its status and fields and gets no body.
func TestHealthGenerationMethodAndTarget(t *testing.T) {
	if len(healthGenConflicting) != 51 {
		t.Fatalf("fixture error: the conflicting document is %d bytes, want 51", len(healthGenConflicting))
	}
	withBody := "HTTP/1.1 200 OK\r\nX-Worker-Response: yes\r\nContent-Type: application/json\r\nContent-Length: 51\r\nConnection: close\r\n\r\n" + healthGenConflicting
	rewritten := rawAnswer{Status: http.StatusOK, WorkerResponse: "yes", ContentType: "application/json", ContentLength: []string{"121"}, Rest: healthGenWith}
	tests := map[string]struct {
		method, target string
		worker         string
		want           rawAnswer
	}{
		// Catches a rewrite that requires the target to be exactly /healthz.
		"success: a health target with a query gains the startup ID": {
			method: http.MethodGet, target: "/healthz?probe=1", worker: withBody, want: rewritten,
		},
		// Catches a rewrite of GET answers only.
		"success: a POST to the health target gains the startup ID": {
			method: http.MethodPost, target: "/healthz", worker: withBody, want: rewritten,
		},
		// Catches a rewrite decided on the parsed path, and one applied to every route.
		"success: an escaped spelling of the health target is relayed unchanged": {
			method: http.MethodGet, target: "/health%7a", worker: withBody,
			want: rawAnswer{Status: http.StatusOK, WorkerResponse: "yes", ContentType: "application/json", ContentLength: []string{"51"}, Rest: healthGenConflicting},
		},
		// Catches a rewrite of every target that begins with /healthz. The worker's 51 bytes and length are kept.
		"success: a target that only begins with the health path is relayed unchanged": {
			method: http.MethodGet, target: "/healthz/extra", worker: withBody,
			want: rawAnswer{Status: http.StatusOK, WorkerResponse: "yes", ContentType: "application/json", ContentLength: []string{"51"}, Rest: healthGenConflicting},
		},
		// Catches a rewrite of GET and POST answers only. G is 121 bytes.
		"success: a PUT to the health target gains the startup ID": {
			method: http.MethodPut, target: "/healthz", worker: withBody, want: rewritten,
		},
		// Catches a document made up for an answer to HEAD.
		"success: HEAD of the health target keeps the worker's length and gets no body": {
			method: http.MethodHead, target: "/healthz",
			worker: "HTTP/1.1 200 OK\r\nX-Worker-Response: yes\r\nContent-Type: application/json\r\nContent-Length: 20\r\nConnection: close\r\n\r\n",
			want:   rawAnswer{Status: http.StatusOK, WorkerResponse: "yes", ContentType: "application/json", ContentLength: []string{"20"}},
		},
		// Catches a document made up for a 204, or its status changed.
		"success: a 204 answer to GET of the health target stays bodyless": {
			method: http.MethodGet, target: "/healthz",
			worker: "HTTP/1.1 204 No Content\r\nX-Worker-Response: yes\r\nConnection: close\r\n\r\n",
			want:   rawAnswer{Status: http.StatusNoContent, WorkerResponse: "yes"},
		},
		// Catches a document made up for a 304, or its validator and length dropped.
		"success: a 304 answer to GET of the health target with a query stays bodyless": {
			method: http.MethodGet, target: "/healthz?probe=1",
			worker: "HTTP/1.1 304 Not Modified\r\nX-Worker-Response: yes\r\nETag: \"v1\"\r\nContent-Length: 17\r\nConnection: close\r\n\r\n",
			want:   rawAnswer{Status: http.StatusNotModified, WorkerResponse: "yes", ETag: `"v1"`, ContentLength: []string{"17"}},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			srv2TRow(t, func(t *testing.T) {
				p := healthGenServe(t, healthGenID, tc.worker)
				if diff := gocmp.Diff(tc.want, exchangeOnce(t, p.authority, tc.method, tc.target)); diff != "" {
					t.Errorf("answer on the wire to %s %s (-want +got):\n%s", tc.method, tc.target, diff)
				}
				p.checkOneAttempt(t)
			})
		})
	}
}
