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

package readiness_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptrace"
	"path/filepath"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/readiness"
)

// shadowTraceTOutcome is what one probe call returned, with the hooks of the caller's client trace
// that ran.
type shadowTraceTOutcome struct {
	State string
	Auth  string
	// Hooks names, in sorted order, every hook of the caller's trace that was invoked at least once.
	Hooks []string
}

// shadowTraceTRecorder counts the calls of every hook of one client trace, by the hook's field name.
// The map is complete before the trace is handed out and only read afterwards, and every count is an
// atomic, so a hook is safe to run on any goroutine and never blocks.
type shadowTraceTRecorder struct {
	calls map[string]*atomic.Int64
}

// invoked lists, in sorted order, the hooks that were called at least once.
func (rec shadowTraceTRecorder) invoked() []string {
	var names []string
	for name, n := range rec.calls {
		if n.Load() > 0 {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// shadowTraceTCallerTrace returns a client trace in which every hook field of the toolchain's
// httptrace.ClientTrace is set, and the recorder of its calls. A hook only records its own name and
// returns the zero values of its results, so Got1xxResponse lets the exchange continue. The fields are
// set by reflection so that a hook the toolchain adds is covered as well.
func shadowTraceTCallerTrace(t *testing.T) (*httptrace.ClientTrace, shadowTraceTRecorder) {
	t.Helper()
	trace := &httptrace.ClientTrace{}
	rec := shadowTraceTRecorder{calls: make(map[string]*atomic.Int64)}
	fields := reflect.ValueOf(trace).Elem()
	for i := range fields.NumField() {
		field := fields.Type().Field(i)
		if field.Type.Kind() != reflect.Func {
			t.Fatalf("test precondition: httptrace.ClientTrace field %s is a %v, want only hook functions", field.Name, field.Type)
		}
		calls := &atomic.Int64{}
		rec.calls[field.Name] = calls
		hookType := field.Type
		fields.Field(i).Set(reflect.MakeFunc(hookType, func([]reflect.Value) []reflect.Value {
			calls.Add(1)
			results := make([]reflect.Value, hookType.NumOut())
			for j := range results {
				results[j] = reflect.Zero(hookType.Out(j))
			}
			return results
		}))
	}
	for i := range fields.NumField() {
		if fields.Field(i).IsNil() {
			t.Fatalf("test precondition: hook %s of the caller's trace is not set", fields.Type().Field(i).Name)
		}
	}
	if len(rec.calls) == 0 {
		t.Fatalf("test precondition: httptrace.ClientTrace has no hook field")
	}
	return trace, rec
}

// TestShadowProxyReadinessCallerTrace checks that the shadow proxy probe passes no value of its
// caller's context to the dial or to the request. The caller's context carries a client trace with
// every hook set: a hook of the caller that runs synchronously inside the dial or inside the request
// writer could keep the probe from returning, so none may run. Only the caller's hooks are observed; a
// trace the probe installs in a context of its own is not forbidden.
func TestShadowProxyReadinessCallerTrace(t *testing.T) {
	tests := map[string]struct {
		want shadowTraceTOutcome
	}{
		// Catches a probe that dials with the caller's context, which runs the connect hooks
		// (ConnectStart and ConnectDone) of the caller's trace, and a probe that writes its request
		// with the caller's context, which runs the request-writer hooks (WroteHeaderField,
		// WroteHeaders and WroteRequest) of the caller's trace, and through an http.Transport also its
		// connection and response hooks (GetConn, GotConn and GotFirstResponseByte). The endpoint
		// answers 200 with a small listing, so a correct probe is ready.
		"success: an answering proxy is ready and no hook of the caller's client trace runs": {
			want: shadowTraceTOutcome{State: "ready", Auth: "unknown"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var requests atomic.Int64
			ln := sprTListen(t)
			stop := sprTServe(t, ln, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				sprTAnswer(w, http.StatusOK, sprTListing)
			}))

			trace, rec := shadowTraceTCallerTrace(t)
			// Only the context handed to the probe carries the trace: the listener and the server run
			// on the row's own context, so the fixture records no hook of its own.
			parent, cancel := context.WithCancel(t.Context())
			defer cancel()
			ctx := httptrace.WithClientTrace(parent, trace)
			if httptrace.ContextClientTrace(ctx) != trace {
				t.Fatalf("test precondition: the probe's context does not carry the caller's trace")
			}

			probe := readiness.ProxyAuthProbe{
				// The binary path names a file that was never created.
				ProxyBinary:    filepath.Join(t.TempDir(), "claude-code-proxy"),
				ProxyModelsURL: "http://" + ln.Addr().String() + "/v1/models",
				RunAuthStatus: func(context.Context, string, []string) (stdout, stderr []byte, err error) {
					return nil, nil, errors.New("the shadow probe runs no auth status")
				},
			}
			res := sprTProbe(t, ctx, cancel, func() {}, probe)
			stop()
			if !res.ok {
				return
			}

			got := shadowTraceTOutcome{State: res.state, Auth: res.auth, Hooks: rec.invoked()}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("ShadowProxyReadiness outcome mismatch (-want +got):\n%s", diff)
			}
			if requests.Load() == 0 {
				t.Errorf("fixture error: the proxy endpoint received no request, so the absence of hooks decides nothing")
			}
		})
	}
}
