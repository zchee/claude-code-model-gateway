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

package shimstate_test

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

const (
	// shimIBody is the valid health document the final responses carry.
	shimIBody = `{"ok":true,"supervisorVersion":"0.51.0","proxyRecovery":true}`
	// shimIUnavailableBody is a valid health document that a 503 carries.
	shimIUnavailableBody = `{"ok":false,"version":"0.51.0"}`
	// shimIEarlyHints, shimIContinue, shimIProcessing and shimIUnlisted are interim responses as they are written on
	// the wire; 199 is an informational status no specification names.
	shimIEarlyHints = "HTTP/1.1 103 Early Hints\r\nLink: </style.css>; rel=preload; as=style\r\n\r\n"
	shimIContinue   = "HTTP/1.1 100 Continue\r\n\r\n"
	shimIProcessing = "HTTP/1.1 102 Processing\r\n\r\n"
	shimIUnlisted   = "HTTP/1.1 199 Unlisted\r\n\r\n"
	// shimISwitching is a 101 that switches the connection to another protocol; nothing after it is HTTP.
	shimISwitching = "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"
	// shimISwitchingBare is a 101 without the headers that name a protocol.
	shimISwitchingBare = "HTTP/1.1 101 Switching Protocols\r\n\r\n"
)

// shimIWrite is one write of a server's answer: after this much time has passed since the previous write, or since
// the request was read for the first write, the bytes are written.
type shimIWrite struct {
	after time.Duration
	bytes string
}

// TestFetchHealthInterimResponses decides that a health read reads the final response of its exchange: every
// informational response other than 101, whatever its status, is skipped and the response after it on the same
// connection decides, under the same rules as any final response; a 101 ends the exchange with no document, with or
// without the headers of a protocol switch; the interim responses share the one two-second budget of the exchange;
// and the read dials at most once and sends at most one GET of /healthz. Every row runs on fake time through the dial
// seam, on a port the test owns. The server has one reader of its connection, which reads requests for the whole
// life of the connection while a writer of its own makes the scripted pauses and writes, so that every GET the client
// sends, also one sent during a pause, is recorded; the seam counts every dial. Where the answer is written at
// once, no timer has to run for the client to read it, so a document the final response carries is required.
func TestFetchHealthInterimResponses(t *testing.T) {
	healthy := func() *shimTParsed {
		return &shimTParsed{OK: true, HasServingVersion: true, ServingVersion: "0.51.0", ProxyRecovery: true, Document: `{"ok":true,"supervisorVersion":"0.51.0","proxyRecovery":true}`}
	}
	final200 := shimTResponse("200 OK", nil, shimIBody, len(shimIBody))
	// at is an answer written at once, the instant the request was read.
	at := func(parts ...string) []shimIWrite { return []shimIWrite{{bytes: strings.Join(parts, "")}} }

	tests := map[string]struct {
		// writes is the server's answer to the first request.
		writes []shimIWrite
		// end closes the server's end of the connection after the last write; otherwise the connection stays open
		// until the client closes it.
		end bool
		// want is the document the read must return; nil when it must return none.
		want *shimTParsed
	}{
		// Catches a reader that parses only the first response: the 103 has no body, so it returns no document.
		"success: a 103 Early Hints with a Link header is skipped and the 200 after it is returned": {
			writes: at(shimIEarlyHints, final200),
			want:   healthy(),
		},
		// Catches a reader that skips only the 103 of Early Hints, or a 100 only after a request that expected it.
		"success: a 100 Continue is skipped and the 200 after it is returned": {
			writes: at(shimIContinue, final200),
			want:   healthy(),
		},
		// Catches a reader that skips exactly one interim response, and a reader that skips only the informational
		// statuses it lists by name instead of the whole class: 199 is in no such list.
		"success: three interim responses, a 102, a 103 and an unlisted 199, are skipped and the 200 after them is returned": {
			writes: at(shimIProcessing, shimIEarlyHints, shimIUnlisted, final200),
			want:   healthy(),
		},
		// Catches a reader that, after skipping an interim response, parses the final body only when its status is
		// 2xx.
		"success: a 103 is skipped and the body of the 503 after it is returned as its document": {
			writes: at(shimIEarlyHints, shimTResponse("503 Service Unavailable", nil, shimIUnavailableBody, len(shimIUnavailableBody))),
			want:   &shimTParsed{HasServingVersion: true, ServingVersion: "0.51.0", Document: `{"ok":false,"version":"0.51.0"}`},
		},
		// Catches a reader that, once it has skipped an interim response, takes every 3xx as no document instead of
		// only one with a nonempty Location.
		"success: a 103 is skipped and the body of the 302 without a Location after it is returned": {
			writes: at(shimIEarlyHints, shimTResponse("302 Found", nil, shimIBody, len(shimIBody))),
			want:   healthy(),
		},
		// Catches a reader that judges the redirect rule on the headers of the interim response, which has no
		// Location, and so parses the final 302's valid body. A reader that follows the redirect dials again and
		// asks for another path, which the request check refuses.
		"error: a 103 followed by a 302 with a nonempty Location is no document": {
			writes: at(shimIEarlyHints, shimTResponse("302 Found", []string{"Location: /moved"}, shimIBody, len(shimIBody))),
		},
		// Catches a reader that drops the body bound once it has skipped an interim response. The document is padded
		// with trailing whitespace, so that a reader that cuts the body at 1 MiB and parses the rest is caught too.
		"error: a 103 followed by a 200 whose valid document is one byte over 1 MiB is no document": {
			writes: at(shimIEarlyHints, shimTResponse("200 OK", nil, shimTSpaced(shimTBodyLimit+1), shimTBodyLimit+1)),
		},
		// Catches a reader that treats 101 as an interim response and reads the 200 written after it.
		"error: a 101 Switching Protocols is terminal and the 200 written after it is no document": {
			writes: at(shimISwitching, final200),
		},
		// Catches a reader that recognizes a terminal 101 by its Upgrade headers and skips one without them.
		"error: a 101 without Upgrade headers is terminal and the 200 written after it is no document": {
			writes: at(shimISwitchingBare, final200),
		},
		// A reader that parses only the first response also returns no document here; the row decides that an
		// exchange ending after an interim response ends the read, without asking again.
		"error: a 103 after which the connection ends is no document": {
			writes: at(shimIEarlyHints),
			end:    true,
		},
		// Catches a reader that gives every response a budget of its own, or bounds only the time between reads: the
		// 103 comes 1 s into the exchange and the final document 1.5 s after it, past the one budget of 2 s.
		"error: an interim response does not extend the budget, and a final response after 2 s from the entry is no document": {
			writes: []shimIWrite{{after: time.Second, bytes: shimIEarlyHints}, {after: 1500 * time.Millisecond, bytes: final200}},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			port := shimTOwnedPort(t)
			synctest.Test(t, func(t *testing.T) {
				p := shimTServePipeWhole(t, func(p *shimTPipe, conn net.Conn) {
					reader := bufio.NewReader(conn)
					req, err := http.ReadRequest(reader)
					if err != nil {
						return
					}
					_ = req.Body.Close()
					p.record(req)
					// The writer is joined before the server returns. It ends at its last write, at a write the
					// closed pipe refuses, or by closing the server's end, which also ends the reader below.
					var writer sync.WaitGroup
					defer writer.Wait()
					writer.Go(func() {
						for _, w := range tt.writes {
							time.Sleep(w.after)
							if _, err := io.WriteString(conn, w.bytes); err != nil {
								return
							}
						}
						if tt.end {
							_ = conn.Close()
						}
					})
					for {
						req, err := http.ReadRequest(reader)
						if err != nil {
							return
						}
						_ = req.Body.Close()
						p.record(req)
					}
				})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := shimTFetchAsync(ctx, port)
				// The ceiling is inclusive and measured from the call's entry: a result due at the ceiling itself is
				// delivered once the bubble settles at that instant. An earlier return is accepted.
				var r shimTFetched
				returned := false
				timer := time.NewTimer(shimTFetchBound)
				select {
				case r = <-done:
					returned = true
				case <-timer.C:
					synctest.Wait()
					select {
					case r = <-done:
						returned = true
					default:
					}
				}
				timer.Stop()
				if returned {
					// At the return, before any cancellation or teardown, every dial must have ended and the client
					// must have closed every connection the seam handed it.
					synctest.Wait()
					if dialling, open := p.settled(); dialling > 0 || open > 0 {
						t.Errorf("FetchHealth returned with %d dials in progress and %d of the connections the seam handed it not closed", dialling, open)
					}
				} else {
					t.Errorf("FetchHealth had not returned when %v from its entry had passed", shimTFetchBound)
					cancel()
					p.closeAll()
					if r, returned = shimTReceive(done, shimTWatchdog); !returned {
						p.finish()
						t.Fatalf("FetchHealth did not return after its context was cancelled and its pipes closed")
					}
				}
				p.finish()
				if r.panicked != nil {
					t.Errorf("FetchHealth panicked: %v", r.panicked)
					return
				}
				var got *shimTParsed
				if r.health != nil {
					g := shimTParsedOf(*r.health)
					got = &g
				}
				if diff := gocmp.Diff(tt.want, got); diff != "" {
					t.Errorf("FetchHealth (-want +got):\n%s", diff)
				}
				// At most one dial and at most one request, each a GET of /healthz with the product's User-Agent: a
				// reader that asks again after an interim response, on the same connection, on a new one or by
				// following a redirect, is refused here.
				p.check(t, 1, port)
			})
		})
	}
}
