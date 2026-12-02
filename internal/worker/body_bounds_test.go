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

package worker_test

import (
	"bytes"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/zchee/claude-code-model-gateway/internal/worker"
	"github.com/zchee/claude-code-model-gateway/internal/worker/outcome"
	"github.com/zchee/claude-code-model-gateway/internal/worker/route"
)

func TestBogusContentLengthBounds(t *testing.T) {
	const maxInitialBodyCap = 64 << 10

	tests := map[string]struct {
		contentLength int64
		body          string
	}{
		"success: max int64 with eof body":            {contentLength: math.MaxInt64, body: ""},
		"success: max int64 with small body":          {contentLength: math.MaxInt64, body: `{"model":"claude-opus-5"}`},
		"success: bogus huge length with eof body":    {contentLength: 999999999, body: ""},
		"success: bogus huge length with small body":  {contentLength: 999999999, body: `{"model":"claude-opus-5"}`},
		"success: initial cap boundary minus one":     {contentLength: maxInitialBodyCap - 1, body: "ok"},
		"success: initial cap boundary":               {contentLength: maxInitialBodyCap, body: "ok"},
		"success: initial cap boundary plus one":      {contentLength: maxInitialBodyCap + 1, body: "ok"},
		"success: zero declared length with eof body": {contentLength: 0, body: ""},
		"success: unknown declared length with small": {contentLength: -1, body: `{"model":"claude-opus-5"}`},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var gotBody []byte
			var forwarded int
			h := handler(t, worker.Options{
				Anthropic: func(w http.ResponseWriter, _ *http.Request, _ route.Snapshot, _ route.Decision, body []byte, admit admission) (outcome.Result, error) {
					forwarded++
					gotBody = body
					selected := outcome.Route{Backend: "anthropic"}
					admit(selected, nil)
					w.WriteHeader(http.StatusNoContent)
					return outcome.Result{Route: selected, Status: http.StatusNoContent, Contacted: true}, nil
				},
			})

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/messages", readFunc(func(p []byte) (int, error) {
				return copy(p, tt.body), io.EOF
			}))
			req.ContentLength = tt.contentLength

			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			equal(t, http.StatusNoContent, rec.Code)
			equal(t, 1, forwarded)
			if !bytes.Equal(gotBody, []byte(tt.body)) {
				t.Fatalf("body = %q, want %q", gotBody, tt.body)
			}
			if cap(gotBody) > maxInitialBodyCap {
				t.Fatalf("cap(body) = %d, want <= %d for short body with ContentLength=%d", cap(gotBody), maxInitialBodyCap, tt.contentLength)
			}
		})
	}
}
