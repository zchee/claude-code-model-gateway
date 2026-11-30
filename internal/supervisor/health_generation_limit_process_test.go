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
	"bufio"
	"bytes"
	"io"
	"net/http"
	"net/textproto"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// healthGenPadded is the worker document {"pad":"x...x"} with n bytes x: n + 10 bytes.
func healthGenPadded(n int) string {
	return `{"pad":"` + strings.Repeat("x", n) + `"}`
}

// healthGenPaddedWithout is the public answer for healthGenPadded(n) without a startup ID: n + 78 bytes.
func healthGenPaddedWithout(n int) string {
	return `{"pad":"` + strings.Repeat("x", n) + `","supervisorVersion":"1.2.3","supervisorPid":29,"proxyRecovery":true}`
}

// healthGenPaddedWith is the public answer for healthGenPadded(n) with the startup ID start-A: n + 111 bytes.
func healthGenPaddedWith(n int) string {
	return `{"pad":"` + strings.Repeat("x", n) + `","supervisorVersion":"1.2.3","supervisorPid":29,"proxyRecovery":true,"supervisorGeneration":"start-A"}`
}

// healthGenReservedPadded is a worker document whose reserved member holds n bytes x: n + 46 bytes.
func healthGenReservedPadded(n int) string {
	return `{"supervisorGeneration":"` + strings.Repeat("x", n) + `","workerField":"ok"}`
}

// healthGenSpaced is the 20-byte object {"workerField":"ok"} with legal JSON whitespace on both sides, 524278 spaces
// before it and 524279 after it: 524278 + 20 + 524279 = 1048577 bytes, one over the bound.
func healthGenSpaced() string {
	return strings.Repeat(" ", 524278) + `{"workerField":"ok"}` + strings.Repeat(" ", 524279)
}

// healthGenExchange is exchangeOnce that also returns every field line of the head, so that a field the answer carries
// with an empty value is told apart from a field it does not carry, which the rawAnswer of exchangeOnce cannot do.
func healthGenExchange(t *testing.T, authority, method, target string) (rawAnswer, textproto.MIMEHeader) {
	t.Helper()
	conn, br := dialPublic(t, authority)
	if _, err := io.WriteString(conn, method+" "+target+" HTTP/1.1\r\nHost: "+authority+"\r\nConnection: close\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	wire, err := io.ReadAll(br)
	if err != nil {
		t.Fatalf("read the answer until the connection ended: %v (read %d bytes)", err, len(wire))
	}
	head, rest, ok := bytes.Cut(wire, []byte("\r\n\r\n"))
	if !ok {
		t.Fatalf("the connection ended without a complete response head: %s", healthGenClip(string(wire)))
	}
	tp := textproto.NewReader(bufio.NewReader(bytes.NewReader(append(head, "\r\n\r\n"...))))
	statusLine, err := tp.ReadLine()
	if err != nil {
		t.Fatalf("read the status line of %q: %v", head, err)
	}
	proto, afterProto, _ := strings.Cut(statusLine, " ")
	code, _, _ := strings.Cut(afterProto, " ")
	status, err := strconv.Atoi(code)
	if proto != "HTTP/1.1" || len(code) != 3 || err != nil {
		t.Fatalf("status line %q is not HTTP/1.1 with a three-digit status", statusLine)
	}
	fields, err := tp.ReadMIMEHeader()
	if err != nil {
		t.Fatalf("read the field lines of %q: %v", head, err)
	}
	return rawAnswer{
		Status: status, WorkerResponse: fields.Get("X-Worker-Response"), ContentType: fields.Get("Content-Type"), ETag: fields.Get("ETag"),
		ContentLength: fields.Values("Content-Length"), TransferEncoding: fields.Values("Transfer-Encoding"), Rest: string(rest),
	}, fields
}

// healthGenClip shows at most the first and last 40 bytes of s, so that a failing row of a megabyte document does not
// print the document.
func healthGenClip(s string) string {
	if len(s) <= 80 {
		return strconv.Quote(s)
	}
	return strconv.Quote(s[:40]) + "..." + strconv.Quote(s[len(s)-40:])
}

// TestHealthGenerationBodyLimit checks both bounds of the health document on the public wire, whether the worker
// declares its length or streams it chunked. The worker's raw document is bounded at 1 MiB inclusive whatever the
// startup ID, before anything is removed from it. An answer that carries a startup ID is bounded again, at 1 MiB
// inclusive, by the bytes the supervisor would write; an answer without one keeps the landed policy, which lets it grow
// past 1 MiB. A refused document is answered 502 with an empty body, Content-Length: 0 and none of the worker's fields.
func TestHealthGenerationBodyLimit(t *testing.T) {
	if len(healthGenEscapedID) != 6 {
		t.Fatalf("fixture error: the escaped startup ID is %d bytes, want 6", len(healthGenEscapedID))
	}
	refused := rawAnswer{Status: http.StatusBadGateway, ContentLength: []string{"0"}}
	tests := map[string]struct {
		id       string
		document string
		// rawSize is the planted size of document; a row whose document has another size is a fixture error.
		rawSize int
		want    rawAnswer
	}{
		// Catches an exclusive comparison of the written document with the bound.
		"success: with a startup ID a written document of exactly 1 MiB is relayed": {
			id: healthGenID, document: healthGenPadded(1048465), rawSize: 1048475,
			want: rawAnswer{Status: http.StatusOK, WorkerResponse: "yes", ContentType: "application/json", ContentLength: []string{"1048576"}, Rest: healthGenPaddedWith(1048465)},
		},
		// Catches a bound applied only to the worker's document, before the startup ID is added.
		"error: with a startup ID a written document one byte over 1 MiB is answered 502 though the worker's fits": {
			id: healthGenID, document: healthGenPadded(1048466), rawSize: 1048476, want: refused,
		},
		// Catches a bound that counts the ID's six UTF-8 bytes instead of the eight JSON writes.
		"error: the bound counts the startup ID as JSON writes it": {
			id: healthGenEscapedID, document: healthGenPadded(1048465), rawSize: 1048475, want: refused,
		},
		// Catches the written bound applied to answers without a startup ID.
		"success: without a startup ID a worker document of exactly 1 MiB is relayed past 1 MiB": {
			id: "", document: healthGenPadded(1048566), rawSize: 1048576,
			want: rawAnswer{Status: http.StatusOK, WorkerResponse: "yes", ContentType: "application/json", ContentLength: []string{"1048644"}, Rest: healthGenPaddedWithout(1048566)},
		},
		// Catches a written bound skipped because the worker's document was within its own.
		"error: with a startup ID the same worker document is answered 502": {
			id: healthGenID, document: healthGenPadded(1048566), rawSize: 1048576, want: refused,
		},
		// Catches a worker bound dropped or made exclusive of one more byte, without an ID.
		"error: without a startup ID a worker document one byte over 1 MiB is answered 502": {
			id: "", document: healthGenPadded(1048567), rawSize: 1048577, want: refused,
		},
		// Keeps the landed refusal when the supervisor has an ID; either bound refuses this document.
		"error: with a startup ID a worker document one byte over 1 MiB is answered 502": {
			id: healthGenID, document: healthGenPadded(1048567), rawSize: 1048577, want: refused,
		},
		// Catches a worker bound that refuses a raw document of exactly 1 MiB, and a reserved member kept without an ID.
		"success: without a startup ID a worker document of exactly 1 MiB loses its reserved member": {
			id: "", document: healthGenReservedPadded(1048530), rawSize: 1048576,
			want: rawAnswer{Status: http.StatusOK, WorkerResponse: "yes", ContentType: "application/json", ContentLength: []string{"88"}, Rest: healthGenWithout},
		},
		// Catches the removed member's bytes counted together with the startup ID.
		"success: with a startup ID a worker document of exactly 1 MiB has its reserved member replaced": {
			id: healthGenID, document: healthGenReservedPadded(1048530), rawSize: 1048576,
			want: rawAnswer{Status: http.StatusOK, WorkerResponse: "yes", ContentType: "application/json", ContentLength: []string{"121"}, Rest: healthGenWith},
		},
		// Catches a worker bound measured after removal, without an ID.
		"error: without a startup ID a worker document one byte over 1 MiB is refused though removal would shrink it": {
			id: "", document: healthGenReservedPadded(1048531), rawSize: 1048577, want: refused,
		},
		// Catches a worker bound measured after removal, with an ID.
		"error: with a startup ID a worker document one byte over 1 MiB is refused though removal would shrink it": {
			id: healthGenID, document: healthGenReservedPadded(1048531), rawSize: 1048577, want: refused,
		},
		// Catches a reader that trims whitespace, at either end, before it measures the raw size, without an ID.
		"error: without a startup ID a small object padded with whitespace to one byte over 1 MiB is answered 502": {
			id: "", document: healthGenSpaced(), rawSize: 1048577, want: refused,
		},
		// Catches the same trimming reader when the supervisor has an ID.
		"error: with a startup ID a small object padded with whitespace to one byte over 1 MiB is answered 502": {
			id: healthGenID, document: healthGenSpaced(), rawSize: 1048577, want: refused,
		},
	}
	framings := map[string]func(document string) string{
		"declared length": healthGenWorkerAnswer,
		"chunked": func(document string) string {
			return "HTTP/1.1 200 OK\r\nX-Worker-Response: yes\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n" +
				strconv.FormatInt(int64(len(document)), 16) + "\r\n" + document + "\r\n0\r\n\r\n"
		},
	}
	for name, tc := range tests {
		for framing, answer := range framings {
			t.Run(name+", "+framing, func(t *testing.T) {
				srv2TRow(t, func(t *testing.T) {
					if len(tc.document) != tc.rawSize {
						t.Fatalf("fixture error: the worker document is %d bytes, want %d", len(tc.document), tc.rawSize)
					}
					p := healthGenServe(t, tc.id, answer(tc.document))
					got, fields := healthGenExchange(t, p.authority, http.MethodGet, "/healthz")
					want := tc.want
					if want.Status == http.StatusBadGateway {
						// A refusal carries none of the worker's fields, not even with an empty value.
						var carried []string
						for _, name := range []string{"X-Worker-Response", "Content-Type"} {
							if values, present := fields[name]; present {
								carried = append(carried, name+"="+strconv.Quote(strings.Join(values, ",")))
							}
						}
						if len(carried) != 0 {
							t.Errorf("the size refusal carries the worker's fields %q; want none", carried)
						}
					}
					if got.Rest != want.Rest {
						t.Errorf("body on the wire is %d bytes %s; want %d bytes %s", len(got.Rest), healthGenClip(got.Rest), len(want.Rest), healthGenClip(want.Rest))
					}
					got.Rest, want.Rest = "", ""
					if diff := gocmp.Diff(want, got); diff != "" {
						t.Errorf("answer on the wire, body aside (-want +got):\n%s", diff)
					}
					p.checkOneAttempt(t)
				})
			})
		}
	}
}
