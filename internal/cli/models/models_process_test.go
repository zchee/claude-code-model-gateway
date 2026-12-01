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
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/models"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
)

const (
	// modelsTRequestTimeout is the command's limit on a silent connection: the source ends the listing request after
	// three seconds without traffic on the socket.
	modelsTRequestTimeout = 3 * time.Second
	// modelsTTimeoutMargin absorbs scheduling delay on a loaded test machine; it is not part of the command's limit.
	modelsTTimeoutMargin = 4 * time.Second
	// modelsTCeiling is the latest a correct command may return in any row; a row may finish much earlier.
	modelsTCeiling = modelsTRequestTimeout + modelsTTimeoutMargin
	// modelsTJoinLimit bounds the wait for Run after the watchdog has cancelled its context and closed every fixture
	// connection. A Run that ignores both is left to the test binary's own timeout.
	modelsTJoinLimit = 10 * time.Second
	// modelsTConnectionLimit bounds every read and write of a fixture connection, so a fixture never outlives its row.
	modelsTConnectionLimit = 30 * time.Second

	modelsTInvalidJSON = "model-gateway: invalid JSON from shim /v1/models\n"
	modelsTNotRunning  = "model-gateway: shim not running (start it first)\n"

	// modelsTAuthSentinel and modelsTAPIKeySentinel are synthetic values placed in every row's injected environment;
	// the listing request must carry neither of them, nor any Authorization or X-Api-Key header.
	modelsTAuthSentinel   = "models-test-auth-token-sentinel"
	modelsTAPIKeySentinel = "models-test-api-key-sentinel"

	// modelsTStoredCatalog is a valid stored catalog written into every row's private state directory. It names a
	// model the shim also lists, with different members, and a model only the disk knows; the command must print the
	// shim's document unchanged.
	modelsTStoredCatalog = `{"schemaVersion":4,"source":"model-gateway","updatedAt":"2026-11-29T00:00:00.000Z","writtenBy":"0.0.0-models-test","providers":{},"codexReadiness":null,"models":[{"slug":"shared-model","id":"shared-model","label":"Label from the stored catalog","provider":"codex"},{"slug":"disk-only-model","id":"disk-only-model","label":"Only on disk","provider":"codex"}]}` + "\n"
)

// modelsTMode is what a fixture listener does after it has read one request.
type modelsTMode int

const (
	// modelsTAnswerWhole writes a complete response with the row's status and body.
	modelsTAnswerWhole modelsTMode = iota
	// modelsTCloseUnanswered closes the connection without writing a byte.
	modelsTCloseUnanswered
	// modelsTHoldUnanswered writes nothing and keeps the connection open until the row releases it.
	modelsTHoldUnanswered
	// modelsTCloseShort declares a longer body than it writes, then closes the connection.
	modelsTCloseShort
	// modelsTStallBody declares a longer body than it writes, then keeps the connection open and silent until the row
	// releases it.
	modelsTStallBody
)

// modelsTAnswer is the fixture shim's behaviour for one row.
type modelsTAnswer struct {
	mode        modelsTMode
	status      int
	contentType string
	body        string
	// redirect adds a Location header that names a second listener the row owns.
	redirect bool
}

// modelsTPorts says which port variables point at which fixture listener.
type modelsTPorts int

const (
	// modelsTWorkerOverride points the listing port variable at the fixture shim and the public port variable at a
	// second listener that answers a different document.
	modelsTWorkerOverride modelsTPorts = iota
	// modelsTPublicOnly leaves the listing port variable unset and points the public port at the fixture shim.
	modelsTPublicOnly
	// modelsTEmptyOverride sets the listing port variable to the empty string and points the public port at the
	// fixture shim.
	modelsTEmptyOverride
)

// modelsTRequest is what a fixture listener saw of one request.
type modelsTRequest struct {
	Method        string
	Target        string
	Authorization bool
	APIKey        bool
}

// modelsTOutcome is everything the command returned and wrote.
type modelsTOutcome struct {
	Status int
	Log    string
	Output string
	Error  string
}

// modelsTReturn carries the result of one call of Run back from its goroutine.
type modelsTReturn struct {
	status   int
	panicked any
	elapsed  time.Duration
}

// modelsTServer is a loopback HTTP listener owned by one row. It serves raw HTTP/1.1 so that a row can also close a
// connection without an answer, hold it, or cut a body short.
type modelsTServer struct {
	answer   modelsTAnswer
	listener net.Listener
	release  chan struct{}
	// prefixWritten receives the result of the stalled fixture's write of its headers and body prefix, so that the
	// row can tell a stalled body from a fixture that never produced one.
	prefixWritten chan error
	stopOnce      sync.Once
	group         sync.WaitGroup

	mu       sync.Mutex
	stopped  bool
	location string
	conns    []net.Conn
	requests []modelsTRequest
}

// modelsTStart listens on an ephemeral loopback port and keeps the listener until the row ends.
func modelsTStart(t *testing.T, answer modelsTAnswer) *modelsTServer {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on loopback: %v", err)
	}
	s := &modelsTServer{answer: answer, listener: listener, release: make(chan struct{}), prefixWritten: make(chan error, 1)}
	s.group.Go(s.accept)
	t.Cleanup(s.stop)
	return s
}

// redirectTo makes every later answer carry a Location header naming target's listing path.
func (s *modelsTServer) redirectTo(target *modelsTServer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.location = "http://" + net.JoinHostPort("127.0.0.1", target.port()) + "/v1/models"
}

// port returns the listener's port as the decimal spelling a port variable holds.
func (s *modelsTServer) port() string {
	return strconv.Itoa(s.listener.Addr().(*net.TCPAddr).Port)
}

func (s *modelsTServer) accept() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.stopped {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		s.conns = append(s.conns, conn)
		s.mu.Unlock()
		s.group.Go(func() { s.serve(conn) })
	}
}

func (s *modelsTServer) serve(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(modelsTConnectionLimit)); err != nil {
		return
	}
	req, err := http.ReadRequest(bufio.NewReader(conn))
	if err != nil {
		return
	}
	_, authorization := req.Header["Authorization"]
	_, apiKey := req.Header["X-Api-Key"]
	s.mu.Lock()
	s.requests = append(s.requests, modelsTRequest{Method: req.Method, Target: req.RequestURI, Authorization: authorization, APIKey: apiKey})
	location := s.location
	s.mu.Unlock()

	contentType := s.answer.contentType
	if contentType == "" {
		contentType = "application/json"
	}
	extra := ""
	if location != "" {
		extra = "Location: " + location + "\r\n"
	}
	switch s.answer.mode {
	case modelsTCloseUnanswered:
		return
	case modelsTHoldUnanswered:
		<-s.release
		return
	case modelsTCloseShort:
		_, _ = fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nContent-Type: %s\r\nContent-Length: %d\r\n\r\n%s", contentType, len(s.answer.body)+64, s.answer.body)
		return
	case modelsTStallBody:
		_, err := fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nContent-Type: %s\r\nContent-Length: %d\r\n\r\n%s", contentType, len(s.answer.body)+64, s.answer.body)
		select {
		case s.prefixWritten <- err:
		default:
		}
		if err != nil {
			return
		}
		<-s.release
		return
	case modelsTAnswerWhole:
		_, _ = fmt.Fprintf(conn, "HTTP/1.1 %d %s\r\nContent-Type: %s\r\n%sContent-Length: %d\r\nConnection: close\r\n\r\n%s", s.answer.status, http.StatusText(s.answer.status), contentType, extra, len(s.answer.body), s.answer.body)
	}
}

// stop closes the listener and every connection it accepted, releases a held connection and joins every goroutine
// of the fixture. It is safe to call more than once.
func (s *modelsTServer) stop() {
	s.stopOnce.Do(func() {
		close(s.release)
		_ = s.listener.Close()
		s.mu.Lock()
		s.stopped = true
		for _, conn := range s.conns {
			_ = conn.Close()
		}
		s.mu.Unlock()
		s.group.Wait()
	})
}

// seen returns a copy of the requests the listener read.
func (s *modelsTServer) seen() []modelsTRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.requests)
}

// modelsTCall builds the command input for one row. Every path fact points into directories the row created, both
// port variables (where set) name listeners the row owns, the environment carries synthetic credential sentinels,
// and the private state directory holds a stored catalog that disagrees with every shim document.
func modelsTCall(t *testing.T, env map[string]string, streams argscan.Streams) cmdctx.Call {
	t.Helper()
	home := t.TempDir()
	cwd := t.TempDir()
	state := filepath.Join(home, "state")
	if err := os.Mkdir(state, 0o700); err != nil {
		t.Fatalf("create the private state directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(state, "catalog.json"), []byte(modelsTStoredCatalog), 0o600); err != nil {
		t.Fatalf("seed the stored catalog: %v", err)
	}
	env["HOME"] = home
	env["USERPROFILE"] = home
	env["MODEL_GATEWAY_STATE_DIR"] = state
	env["ANTHROPIC_AUTH_TOKEN"] = modelsTAuthSentinel
	env["ANTHROPIC_API_KEY"] = modelsTAPIKeySentinel
	lookup := func(key string) (string, bool) {
		value, ok := env[key]
		return value, ok
	}
	homeDir := func() (string, error) { return home, nil }
	workDir := func() (string, error) { return cwd, nil }
	return cmdctx.Call{
		Paths:  paths.New(lookup, homeDir, workDir),
		Lookup: lookup,
		Environ: func() []string {
			var environ []string
			for _, key := range slices.Sorted(maps.Keys(env)) {
				environ = append(environ, key+"="+env[key])
			}
			return environ
		},
		Executable: func() (string, error) { return "", errors.New("the models test supplies no executable") },
		Version:    func() string { return "0.0.0-models-test" },
		Cwd:        workDir,
		Stdin:      strings.NewReader(""),
		ReadInput:  func(context.Context) ([]byte, error) { return nil, io.EOF },
		Streams:    streams,
	}
}

// modelsTInvoke runs the command on its own goroutine and recovers a panic, so that a row fails on its own.
func modelsTInvoke(ctx context.Context, call cmdctx.Call) <-chan modelsTReturn {
	done := make(chan modelsTReturn, 1)
	go func() {
		var ret modelsTReturn
		start := time.Now()
		defer func() {
			ret.elapsed = time.Since(start)
			ret.panicked = recover()
			done <- ret
		}()
		ret.status = models.Run(ctx, call)
	}()
	return done
}

// TestModelsWholeDocument decides how the models command fetches the shim's listing and prints it: the whole JSON
// value, re-serialized as JavaScript's JSON.stringify(value, null, 2) does, through the log stream, and the two
// fixed diagnostics that tell an unreachable shim apart from a body that is not JSON.
func TestModelsWholeDocument(t *testing.T) {
	tests := map[string]struct {
		answer modelsTAnswer
		ports  modelsTPorts
		json   bool
		want   modelsTOutcome
	}{
		// Catches printing the body as received, an indent other than two spaces, a single-line document or a
		// missing final line feed.
		"success: a listing object is printed whole with two-space indentation and a final line feed": {
			answer: modelsTAnswer{status: http.StatusOK, body: `{"object":"list","data":[{"id":"gpt-5.1","object":"model","created":1700000000,"owned_by":"openai","tags":[]},{"id":"claude-opus-4","object":"model","limits":{}}]}`},
			want: modelsTOutcome{Log: `{
  "object": "list",
  "data": [
    {
      "id": "gpt-5.1",
      "object": "model",
      "created": 1700000000,
      "owned_by": "openai",
      "tags": []
    },
    {
      "id": "claude-opus-4",
      "object": "model",
      "limits": {}
    }
  ]
}
`},
		},
		// Catches decoding into a listing type that drops unknown members, or filtering or deduplicating rows by id.
		"success: every row is printed, including rows with a repeated, empty or missing id": {
			answer: modelsTAnswer{status: http.StatusOK, body: `{"object":"list","data":[{"id":"same"},{"id":"same"},{"id":""},{"name":"no id"}],"has_more":false}`},
			want: modelsTOutcome{Log: `{
  "object": "list",
  "data": [
    {
      "id": "same"
    },
    {
      "id": "same"
    },
    {
      "id": ""
    },
    {
      "name": "no id"
    }
  ],
  "has_more": false
}
`},
		},
		// Catches decoding objects into a map, which prints members sorted by name.
		"success: members keep the order the shim sent them in": {
			answer: modelsTAnswer{status: http.StatusOK, body: `{"zeta":1,"alpha":{"y":2,"x":3},"mid":4}`},
			want: modelsTOutcome{Log: `{
  "zeta": 1,
  "alpha": {
    "y": 2,
    "x": 3
  },
  "mid": 4
}
`},
		},
		// Catches keeping every member in arrival order: a JavaScript object lists array-index keys first, in
		// ascending numeric order, and other keys (a leading zero, a sign, a fraction) in arrival order.
		"success: array-index keys come first in ascending order and other keys keep their order": {
			answer: modelsTAnswer{status: http.StatusOK, body: `{"b":1,"10":2,"a":3,"2":4,"01":5,"-1":6,"1.5":7,"0":8}`},
			want: modelsTOutcome{Log: `{
  "0": 8,
  "2": 4,
  "10": 2,
  "b": 1,
  "a": 3,
  "01": 5,
  "-1": 6,
  "1.5": 7
}
`},
		},
		// Catches treating every unsigned integer key as an array index: 4294967294 is the largest array index,
		// and 4294967295 is an ordinary key that keeps its arrival order.
		"success: the largest array index sorts first and the next integer keeps its arrival order": {
			answer: modelsTAnswer{status: http.StatusOK, body: `{"x":1,"4294967295":2,"4294967294":3}`},
			want: modelsTOutcome{Log: `{
  "4294967294": 3,
  "x": 1,
  "4294967295": 2
}
`},
		},
		// Catches keeping the first value, moving the member to the position of its last occurrence, printing it
		// twice, or refusing the document.
		"success: a repeated member keeps its first position and takes its last value": {
			answer: modelsTAnswer{status: http.StatusOK, body: `{"a":1,"b":2,"a":{"c":3}}`},
			want: modelsTOutcome{Log: `{
  "a": {
    "c": 3
  },
  "b": 2
}
`},
		},
		// Catches requiring the document to be an object.
		"success: a top-level array is printed whole": {
			answer: modelsTAnswer{status: http.StatusOK, body: `[1,"two",null,true,false,{},[]]`},
			want: modelsTOutcome{Log: `[
  1,
  "two",
  null,
  true,
  false,
  {},
  []
]
`},
		},
		// Catches requiring the document to be an object or an array.
		"success: a top-level string is printed with a final line feed": {
			answer: modelsTAnswer{status: http.StatusOK, body: `"just text"`},
			want:   modelsTOutcome{Log: "\"just text\"\n"},
		},
		// Catches treating a JSON null as an absent or failed document.
		"success: a top-level null is printed as null": {
			answer: modelsTAnswer{status: http.StatusOK, body: `null`},
			want:   modelsTOutcome{Log: "null\n"},
		},
		// Catches refusing the whitespace JSON allows around and inside the value, or printing it as received.
		"success: whitespace around and inside the value is replaced by the printed layout": {
			answer: modelsTAnswer{status: http.StatusOK, body: " \t\r\n{ \"a\" : [ 1 , 2 ] }\r\n "},
			want:   modelsTOutcome{Log: "{\n  \"a\": [\n    1,\n    2\n  ]\n}\n"},
		},
		// Catches copying number spellings as received, or printing them as Go's strconv does.
		"success: numbers are printed as JavaScript prints them": {
			answer: modelsTAnswer{status: http.StatusOK, body: `[1.0,1E3,2.5E+2,0.1e1,0.000001,1e-7,1e20,1e21,123456789012345678901,-1.5,5e-324,1.7976931348623157e308]`},
			want: modelsTOutcome{Log: `[
  1,
  1000,
  250,
  1,
  0.000001,
  1e-7,
  100000000000000000000,
  1e+21,
  123456789012345680000,
  -1.5,
  5e-324,
  1.7976931348623157e+308
]
`},
		},
		// Catches printing the sign of a negative zero, which JavaScript's JSON.stringify drops.
		"success: negative zero is printed as zero": {
			answer: modelsTAnswer{status: http.StatusOK, body: `[-0,-0.0,-0e5]`},
			want: modelsTOutcome{Log: `[
  0,
  0,
  0
]
`},
		},
		// Catches refusing a number beyond the double range: JavaScript parses it as an infinity, and
		// JSON.stringify prints an infinity as null.
		"success: a number beyond the double range is printed as null": {
			answer: modelsTAnswer{status: http.StatusOK, body: `[1e400,-1e400]`},
			want: modelsTOutcome{Log: `[
  null,
  null
]
`},
		},
		// Catches the escapes of Go's encoders (\u0008 and \u000c), uppercase hexadecimal, or an escaped DEL.
		"success: control characters use JavaScript's short escapes and lowercase hexadecimal": {
			answer: modelsTAnswer{status: http.StatusOK, body: `"\u0000\u0001\u0008\u0009\u000A\u000C\u000D\u001F\u007F\"\\"`},
			want:   modelsTOutcome{Log: `"\u0000\u0001\b\t\n\f\r\u001f` + "\x7f" + `\"\\"` + "\n"},
		},
		// Catches HTML escaping, which Go's encoding/json applies by default.
		"success: HTML characters are printed as they are": {
			answer: modelsTAnswer{status: http.StatusOK, body: `"<script>&amp;'</script>"`},
			want:   modelsTOutcome{Log: "\"<script>&amp;'</script>\"\n"},
		},
		// Catches escaping U+2028 and U+2029, which Go's encoding/json does and JavaScript's JSON.stringify does not.
		"success: line and paragraph separators are printed as they are": {
			answer: modelsTAnswer{status: http.StatusOK, body: "\"a\u2028b\u2029c\""},
			want:   modelsTOutcome{Log: "\"a\u2028b\u2029c\"\n"},
		},
		// Catches copying string tokens as received: escapes that JavaScript does not need are printed as the
		// characters they stand for.
		"success: unnecessary escapes are printed as the characters they stand for": {
			answer: modelsTAnswer{status: http.StatusOK, body: `["\u0041\u00e9\/\u4E2D\uD834\uDD1E"]`},
			want: modelsTOutcome{Log: `[
  "Aé/中𝄞"
]
`},
		},
		// Catches replacing an unpaired surrogate with U+FFFD or refusing it: JavaScript keeps it and
		// JSON.stringify prints it as a lowercase escape.
		"success: an unpaired surrogate escape is printed as a lowercase escape": {
			answer: modelsTAnswer{status: http.StatusOK, body: `["\uD800","x\uDC00"]`},
			want: modelsTOutcome{Log: `[
  "\ud800",
  "x\udc00"
]
`},
		},
		// Catches turning a non-200 answer whose body is JSON into a failure.
		"success: a non-200 answer whose body is JSON is printed and exits zero": {
			answer: modelsTAnswer{status: http.StatusNotFound, body: `{"error":{"type":"not_found","message":"no route"}}`},
			want: modelsTOutcome{Log: `{
  "error": {
    "type": "not_found",
    "message": "no route"
  }
}
`},
		},
		// Catches retrying while the shim reports that it is not ready; the row also asserts a single request.
		"success: a server error whose body is JSON is printed once and not retried": {
			answer: modelsTAnswer{status: http.StatusServiceUnavailable, body: `{"error":"starting"}`},
			want:   modelsTOutcome{Log: "{\n  \"error\": \"starting\"\n}\n"},
		},
		// Catches asking the public port when the listing port variable names another port.
		"success: the listing port override is asked instead of the public port": {
			answer: modelsTAnswer{status: http.StatusOK, body: `{"listing":"worker"}`},
			ports:  modelsTWorkerOverride,
			want:   modelsTOutcome{Log: "{\n  \"listing\": \"worker\"\n}\n"},
		},
		// Catches requiring the listing port variable.
		"success: without a listing port override the public port is asked": {
			answer: modelsTAnswer{status: http.StatusOK, body: `{"listing":"public"}`},
			ports:  modelsTPublicOnly,
			want:   modelsTOutcome{Log: "{\n  \"listing\": \"public\"\n}\n"},
		},
		// Catches treating an empty listing port variable as a port.
		"success: an empty listing port override falls back to the public port": {
			answer: modelsTAnswer{status: http.StatusOK, body: `{"listing":"public"}`},
			ports:  modelsTEmptyOverride,
			want:   modelsTOutcome{Log: "{\n  \"listing\": \"public\"\n}\n"},
		},
		// Catches writing the document to the output stream instead of the log stream, which --json moves to
		// stderr.
		"success: with --json the document is written to stderr and stdout stays empty": {
			answer: modelsTAnswer{status: http.StatusOK, body: `{"a":1}`},
			json:   true,
			want:   modelsTOutcome{Error: "{\n  \"a\": 1\n}\n"},
		},
		// Catches following a redirect: the contract prints a non-200 answer whose body is JSON, so the listener the
		// Location names must receive no request (the source would follow it).
		"success: a redirect answer whose body is JSON is printed and its location is not asked": {
			answer: modelsTAnswer{status: http.StatusFound, body: `{"moved":true}`, redirect: true},
			want:   modelsTOutcome{Log: "{\n  \"moved\": true\n}\n"},
		},
		// Catches requiring a JSON media type: the source parses the body whatever its Content-Type.
		"success: valid JSON served as plain text is printed": {
			answer: modelsTAnswer{status: http.StatusOK, contentType: "text/plain; charset=utf-8", body: `{"a":1}`},
			want:   modelsTOutcome{Log: "{\n  \"a\": 1\n}\n"},
		},
		// Catches merging, or substituting, the stored catalog that every row seeds in its state directory: it
		// disagrees about shared-model and adds disk-only-model.
		"success: a stored catalog in the state directory is neither merged nor substituted": {
			answer: modelsTAnswer{status: http.StatusOK, body: `{"object":"list","data":[{"id":"shared-model","owned_by":"shim"}]}`},
			want: modelsTOutcome{Log: `{
  "object": "list",
  "data": [
    {
      "id": "shared-model",
      "owned_by": "shim"
    }
  ]
}
`},
		},
		// Catches refusing malformed UTF-8: the source decodes the body with replacement, so a lone 0xff byte inside
		// a string becomes U+FFFD.
		"success: a malformed UTF-8 byte inside a string is printed as U+FFFD": {
			answer: modelsTAnswer{status: http.StatusOK, body: "\"a\xffb\""},
			want:   modelsTOutcome{Log: "\"a\ufffdb\"\n"},
		},
		// Catches stripping a leading byte order mark: the source keeps it, and JSON.parse refuses it.
		"error: a leading byte order mark is invalid JSON": {
			answer: modelsTAnswer{status: http.StatusOK, body: "\xef\xbb\xbfnull"},
			want:   modelsTOutcome{Status: 1, Error: modelsTInvalidJSON},
		},
		// Catches printing nothing and exiting zero for an empty body.
		"error: an empty body is invalid JSON": {
			answer: modelsTAnswer{status: http.StatusOK, body: ``},
			want:   modelsTOutcome{Status: 1, Error: modelsTInvalidJSON},
		},
		// Catches accepting a truncated document or reporting it as an unreachable shim.
		"error: a body cut inside the value is invalid JSON": {
			answer: modelsTAnswer{status: http.StatusOK, body: `{"object":"list","data":[`},
			want:   modelsTOutcome{Status: 1, Error: modelsTInvalidJSON},
		},
		// Catches decoding only the first of several values.
		"error: a second value after the first is invalid JSON": {
			answer: modelsTAnswer{status: http.StatusOK, body: `{"a":1} {"b":2}`},
			want:   modelsTOutcome{Status: 1, Error: modelsTInvalidJSON},
		},
		// Catches a lenient parser that accepts a trailing comma.
		"error: a trailing comma is invalid JSON": {
			answer: modelsTAnswer{status: http.StatusOK, body: `[1,]`},
			want:   modelsTOutcome{Status: 1, Error: modelsTInvalidJSON},
		},
		// Catches reporting a non-200 answer with a body that is not JSON as an unreachable shim, or printing it.
		"error: a non-200 answer whose body is not JSON is invalid JSON": {
			answer: modelsTAnswer{status: http.StatusBadGateway, contentType: "text/plain; charset=utf-8", body: "Bad Gateway"},
			want:   modelsTOutcome{Status: 1, Error: modelsTInvalidJSON},
		},
		// Catches reporting a closed connection as invalid JSON, or retrying it; the row also asserts a single
		// request.
		"error: a connection closed without an answer means the shim is not running": {
			answer: modelsTAnswer{mode: modelsTCloseUnanswered},
			want:   modelsTOutcome{Status: 1, Error: modelsTNotRunning},
		},
		// Catches a request without a limit on a silent connection, or a limit far longer than three seconds.
		"error: no answer within three seconds means the shim is not running": {
			answer: modelsTAnswer{mode: modelsTHoldUnanswered},
			want:   modelsTOutcome{Status: 1, Error: modelsTNotRunning},
		},
		// Catches a limit that covers only the wait for the response headers: the source bounds socket inactivity,
		// so a body that starts and then goes silent ends the request too.
		"error: a body that starts and then stalls means the shim is not running": {
			answer: modelsTAnswer{mode: modelsTStallBody, body: `{"object":"list","data":[`},
			want:   modelsTOutcome{Status: 1, Error: modelsTNotRunning},
		},
		// Catches ignoring the error of reading the body and printing the part that arrived.
		"error: a body shorter than its declared length means the shim is not running": {
			answer: modelsTAnswer{mode: modelsTCloseShort, body: `{"object":"list"}`},
			want:   modelsTOutcome{Status: 1, Error: modelsTNotRunning},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			listing := modelsTStart(t, tt.answer)
			var redirected *modelsTServer
			if tt.answer.redirect {
				redirected = modelsTStart(t, modelsTAnswer{status: http.StatusOK, body: `{"listing":"redirected"}`})
				listing.redirectTo(redirected)
			}
			env := map[string]string{}
			var public *modelsTServer
			switch tt.ports {
			case modelsTWorkerOverride:
				public = modelsTStart(t, modelsTAnswer{status: http.StatusOK, body: `{"listing":"public"}`})
				env["CODEX_GATEWAY_WORKER_PORT"] = listing.port()
				env["CODEX_GATEWAY_PORT"] = public.port()
			case modelsTPublicOnly:
				env["CODEX_GATEWAY_PORT"] = listing.port()
			case modelsTEmptyOverride:
				env["CODEX_GATEWAY_WORKER_PORT"] = ""
				env["CODEX_GATEWAY_PORT"] = listing.port()
			}

			var logBuf, output, errOut strings.Builder
			streams := argscan.Streams{Log: &logBuf, Output: &output, Error: &errOut}
			if tt.json {
				streams = argscan.Scan([]string{"--json"}).Streams(&output, &errOut)
			}
			call := modelsTCall(t, env, streams)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := modelsTInvoke(ctx, call)
			watchdog := time.NewTimer(modelsTCeiling)
			defer watchdog.Stop()
			var ret modelsTReturn
			released := false
			select {
			case ret = <-done:
			case <-watchdog.C:
				select {
				case ret = <-done:
				default:
					// Run had not returned by the ceiling: cancelling its context and closing the fixtures'
					// connections lets a command without a limit return, and the row fails below. The join is
					// bounded; a Run that ignores both is left to the test binary's timeout.
					released = true
					cancel()
					for _, s := range []*modelsTServer{listing, public, redirected} {
						if s != nil {
							s.stop()
						}
					}
					join := time.NewTimer(modelsTJoinLimit)
					defer join.Stop()
					select {
					case ret = <-done:
					case <-join.C:
						select {
						case ret = <-done:
						default:
							t.Fatalf("Run had not returned %v after its context was cancelled and every fixture connection was closed", modelsTJoinLimit)
						}
					}
				}
			}
			if ret.panicked != nil {
				t.Fatalf("Run panicked: %v", ret.panicked)
			}
			if tt.answer.mode == modelsTStallBody {
				// The row decides a stalled body only if the fixture really wrote the headers and the start of the
				// body; a failed or unobserved write is a fixture failure, not evidence about the command.
				written := time.NewTimer(modelsTJoinLimit)
				defer written.Stop()
				select {
				case err := <-listing.prefixWritten:
					if err != nil {
						t.Fatalf("fixture failure: the stalled fixture could not write its headers and body prefix: %v", err)
					}
				case <-written.C:
					t.Fatalf("fixture failure: the stalled fixture reported no write of its headers and body prefix within %v", modelsTJoinLimit)
				}
			}
			if released {
				t.Errorf("Run had not returned %v after it started; the request limit is %v and the margin %v", modelsTCeiling, modelsTRequestTimeout, modelsTTimeoutMargin)
			}
			if ret.elapsed > modelsTCeiling {
				t.Errorf("Run returned after %v; want at most the %v request limit plus a %v margin", ret.elapsed, modelsTRequestTimeout, modelsTTimeoutMargin)
			}

			got := modelsTOutcome{Status: ret.status, Log: logBuf.String(), Output: output.String(), Error: errOut.String()}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("Run outcome mismatch (-want +got):\n%s", diff)
			}
			// One GET of the listing path, with neither credential header, although the environment carries both
			// sentinels.
			wantRequests := []modelsTRequest{{Method: http.MethodGet, Target: "/v1/models"}}
			if diff := gocmp.Diff(wantRequests, listing.seen()); diff != "" {
				t.Errorf("requests to the listing port mismatch (-want +got):\n%s", diff)
			}
			if public != nil {
				if diff := gocmp.Diff([]modelsTRequest(nil), public.seen()); diff != "" {
					t.Errorf("requests to the public port mismatch (-want +got):\n%s", diff)
				}
			}
			if redirected != nil {
				if diff := gocmp.Diff([]modelsTRequest(nil), redirected.seen()); diff != "" {
					t.Errorf("requests to the redirect location mismatch (-want +got):\n%s", diff)
				}
			}
		})
	}
}
