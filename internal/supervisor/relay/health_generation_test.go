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

package relay_test

import (
	"net/http"
	"strconv"
	"testing"
	"testing/synctest"

	gocmp "github.com/google/go-cmp/cmp"
)

// The supervisor identity of the health rows: version 1.2.3 and pid 29, with the startup ID empty, start-A, or one
// that JSON must escape.
const (
	healthGenVersion = "1.2.3"
	healthGenPID     = 29
	healthGenID      = "start-A"
	// healthGenEscapedID is a, a double quote, a backslash and U+96EA: six bytes of UTF-8 that JSON writes as eight.
	healthGenEscapedID = "a\"\\雪"
)

// The worker documents of the rows, as the worker sends them.
const (
	healthGenPlain = `{"workerField":"ok"}`
	// healthGenConflicting carries a worker-authored member of the reserved name in the first position.
	healthGenConflicting = `{"supervisorGeneration":"wrong","workerField":"ok"}`
	// healthGenDuplicated carries the reserved name twice; neither value is an identity.
	healthGenDuplicated = `{"supervisorGeneration":"first","workerField":"ok","supervisorGeneration":"last"}`
	// healthGenEscapedKey spells the reserved name with the G written as a JSON unicode escape: one backslash on the
	// wire, 56 bytes in all.
	healthGenEscapedKey = `{"supervisor\u0047eneration":"wrong","workerField":"ok"}`
	// healthGenObjectValue gives the reserved name a value that is not a string.
	healthGenObjectValue = `{"supervisorGeneration":{"not":"a string"},"workerField":"ok"}`
	// healthGenWorkerPID sends one of the supervisor's own members ahead of a worker member.
	healthGenWorkerPID = `{"supervisorPid":0,"workerField":"ok"}`
	// healthGenReservedSecond carries the reserved name after a worker member: 1 + 18 + 1 + 30 + 1 = 51 bytes.
	healthGenReservedSecond = `{"workerField":"ok","supervisorGeneration":"wrong"}`
	// healthGenHint carries a name that only begins with the reserved name: 1 + 26 + 1 + 6 + 1 + 18 + 1 = 54 bytes.
	healthGenHint = `{"supervisorGenerationHint":"keep","workerField":"ok"}`
)

// The documents the relay answers with for a worker document whose own members are workerField alone.
const (
	healthGenWithout = `{"workerField":"ok","supervisorVersion":"1.2.3","supervisorPid":29,"proxyRecovery":true}`
	healthGenWith    = `{"workerField":"ok","supervisorVersion":"1.2.3","supervisorPid":29,"proxyRecovery":true,"supervisorGeneration":"start-A"}`
)

// healthGenAnswer is what the client of the relay received for one health request, with the fields that decide the
// rows.
type healthGenAnswer struct {
	Statuses      []int
	Body          string
	ContentLength []string
	ContentType   []string
	Marker        []string
	Connection    []string
}

// TestHealthGeneration decides who owns supervisorGeneration in the health document the relay answers with. The
// supervisor removes every outer member of that name the worker sent, compared by its decoded name, whatever its
// value, and, only when it was given a nonempty startup ID, appends its own member of that name last, once, with the
// ID written as a JSON string. The values of every other member and the established order of the properties are
// preserved; the worker's status is kept; the length is the length of the written document; the answer ends the client
// connection. A worker document that is not
// a JSON object is still answered 502 with no body and none of the worker's fields.
func TestHealthGeneration(t *testing.T) {
	// The planted spellings must reach the file as written: a decoded escape would turn the escaped-name rows into
	// copies of the plain-name rows.
	fixtures := map[string][2]int{
		"escaped name":         {len(healthGenEscapedKey), 56},
		"conflicting document": {len(healthGenConflicting), 51},
		"escaped startup ID":   {len(healthGenEscapedID), 6},
		"second reserved":      {len(healthGenReservedSecond), 51},
		"hint document":        {len(healthGenHint), 54},
	}
	for what, size := range fixtures {
		if size[0] != size[1] {
			t.Fatalf("fixture error: the %s is %d bytes, want %d", what, size[0], size[1])
		}
	}

	tests := map[string]struct {
		id         string
		status     int
		document   string
		wantStatus int
		wantBody   string
		// wantLength is the Content-Length of a relayed document; empty for a 502.
		wantLength string
	}{
		// Catches a supervisor that writes an empty supervisorGeneration when it has no startup ID.
		"success: without a startup ID a plain document keeps its landed bytes": {
			id: "", status: http.StatusOK, document: healthGenPlain,
			wantStatus: http.StatusOK, wantBody: healthGenWithout, wantLength: "88",
		},
		// Catches a startup ID that never reaches the relay's answer.
		"success: a startup ID is appended as the last member": {
			id: healthGenID, status: http.StatusOK, document: healthGenPlain,
			wantStatus: http.StatusOK, wantBody: healthGenWith, wantLength: "121",
		},
		// Catches a supervisor that removes the worker's member only when it has an ID of its own.
		"success: without a startup ID the worker's member of the reserved name is removed": {
			id: "", status: http.StatusOK, document: healthGenConflicting,
			wantStatus: http.StatusOK, wantBody: healthGenWithout, wantLength: "88",
		},
		// Catches an assignment in the worker-chosen first position, and a worker value kept over the startup ID.
		"success: a startup ID replaces the worker's member once, at the end": {
			id: healthGenID, status: http.StatusOK, document: healthGenConflicting,
			wantStatus: http.StatusOK, wantBody: healthGenWith, wantLength: "121",
		},
		// Catches a duplicate of the reserved name that survives as the first or the last value.
		"success: without a startup ID both duplicates of the reserved name are removed": {
			id: "", status: http.StatusOK, document: healthGenDuplicated,
			wantStatus: http.StatusOK, wantBody: healthGenWithout, wantLength: "88",
		},
		// Catches a duplicate of the reserved name taken as the identity in place of the startup ID.
		"success: a startup ID replaces both duplicates of the reserved name": {
			id: healthGenID, status: http.StatusOK, document: healthGenDuplicated,
			wantStatus: http.StatusOK, wantBody: healthGenWith, wantLength: "121",
		},
		// Catches a filter that compares the name as it is spelled in the worker's bytes.
		"success: without a startup ID an escaped spelling of the reserved name is removed": {
			id: "", status: http.StatusOK, document: healthGenEscapedKey,
			wantStatus: http.StatusOK, wantBody: healthGenWithout, wantLength: "88",
		},
		// Catches the same spelling filter when the supervisor has an ID.
		"success: a startup ID replaces an escaped spelling of the reserved name": {
			id: healthGenID, status: http.StatusOK, document: healthGenEscapedKey,
			wantStatus: http.StatusOK, wantBody: healthGenWith, wantLength: "121",
		},
		// Catches a filter that removes only string values of the reserved name.
		"success: without a startup ID a reserved member that is not a string is removed": {
			id: "", status: http.StatusOK, document: healthGenObjectValue,
			wantStatus: http.StatusOK, wantBody: healthGenWithout, wantLength: "88",
		},
		// Catches the same type test when the supervisor has an ID.
		"success: a startup ID replaces a reserved member that is not a string": {
			id: healthGenID, status: http.StatusOK, document: healthGenObjectValue,
			wantStatus: http.StatusOK, wantBody: healthGenWith, wantLength: "121",
		},
		// Catches a removal that descends into nested objects.
		"success: a member of the reserved name inside a nested object stays": {
			id: healthGenID, status: http.StatusOK, document: `{"nested":{"supervisorGeneration":false},"workerField":"ok"}`,
			wantStatus: http.StatusOK,
			wantBody:   `{"nested":{"supervisorGeneration":false},"workerField":"ok","supervisorVersion":"1.2.3","supervisorPid":29,"proxyRecovery":true,"supervisorGeneration":"start-A"}`,
			wantLength: "161",
		},
		// Catches a removal that ignores case.
		"success: a member whose name differs from the reserved name only in case stays": {
			id: healthGenID, status: http.StatusOK, document: `{"SupervisorGeneration":9,"workerField":"ok"}`,
			wantStatus: http.StatusOK,
			wantBody:   `{"SupervisorGeneration":9,"workerField":"ok","supervisorVersion":"1.2.3","supervisorPid":29,"proxyRecovery":true,"supervisorGeneration":"start-A"}`,
			wantLength: "146",
		},
		// The nested and case-variant members together, as one document.
		"success: only the outer member of exactly the reserved name is removed": {
			id: healthGenID, status: http.StatusOK, document: `{"nested":{"supervisorGeneration":false},"SupervisorGeneration":9}`,
			wantStatus: http.StatusOK,
			wantBody:   `{"nested":{"supervisorGeneration":false},"SupervisorGeneration":9,"supervisorVersion":"1.2.3","supervisorPid":29,"proxyRecovery":true,"supervisorGeneration":"start-A"}`,
			wantLength: "167",
		},
		// Catches a rewrite that moves the supervisor's existing members instead of assigning them in place.
		"success: a supervisor member the worker already sent keeps its place": {
			id: healthGenID, status: http.StatusOK, document: healthGenWorkerPID,
			wantStatus: http.StatusOK,
			wantBody:   `{"supervisorPid":29,"workerField":"ok","supervisorVersion":"1.2.3","proxyRecovery":true,"supervisorGeneration":"start-A"}`,
			wantLength: "121",
		},
		// Catches an ID appended as raw bytes, and a constant start-A written for any nonempty ID.
		"success: the startup ID is written as a JSON string": {
			id: healthGenEscapedID, status: http.StatusOK, document: healthGenPlain,
			wantStatus: http.StatusOK,
			wantBody:   `{"workerField":"ok","supervisorVersion":"1.2.3","supervisorPid":29,"proxyRecovery":true,"supervisorGeneration":"a\"\\雪"}`,
			wantLength: "122",
		},
		// The kept place and the escaped ID together, as one document.
		"success: an escaped startup ID follows the supervisor members in their places": {
			id: healthGenEscapedID, status: http.StatusOK, document: healthGenWorkerPID,
			wantStatus: http.StatusOK,
			wantBody:   `{"supervisorPid":29,"workerField":"ok","supervisorVersion":"1.2.3","proxyRecovery":true,"supervisorGeneration":"a\"\\雪"}`,
			wantLength: "122",
		},
		// Catches a filter that looks only at the first member. E is 88 bytes.
		"success: without a startup ID a reserved member after a worker member is removed": {
			id: "", status: http.StatusOK, document: healthGenReservedSecond,
			wantStatus: http.StatusOK, wantBody: healthGenWithout, wantLength: "88",
		},
		// Catches the same first-member filter when the supervisor has an ID. G is 88 + 33 = 121 bytes.
		"success: a startup ID replaces a reserved member that follows a worker member": {
			id: healthGenID, status: http.StatusOK, document: healthGenReservedSecond,
			wantStatus: http.StatusOK, wantBody: healthGenWith, wantLength: "121",
		},
		// Catches a filter that matches names containing the reserved name. G plus the kept member and its comma:
		// 121 + 26 + 1 + 6 + 1 = 155 bytes.
		"success: a member whose name only begins with the reserved name stays": {
			id: healthGenID, status: http.StatusOK, document: healthGenHint,
			wantStatus: http.StatusOK,
			wantBody:   `{"supervisorGenerationHint":"keep","workerField":"ok","supervisorVersion":"1.2.3","supervisorPid":29,"proxyRecovery":true,"supervisorGeneration":"start-A"}`,
			wantLength: "155",
		},
		// Catches a worker's valid 502 health object taken for the relay's own refusal. G is 121 bytes.
		"success: a worker's own 502 health object keeps its status and gains the startup ID": {
			id: healthGenID, status: http.StatusBadGateway, document: healthGenPlain,
			wantStatus: http.StatusBadGateway, wantBody: healthGenWith, wantLength: "121",
		},
		// Catches a rewrite applied to successful statuses only.
		"success: a failing health status keeps its status and gains the startup ID": {
			id: healthGenID, status: http.StatusServiceUnavailable, document: healthGenPlain,
			wantStatus: http.StatusServiceUnavailable, wantBody: healthGenWith, wantLength: "121",
		},
		// Catches a parse failure masked by a document holding the startup ID, or by the worker's bytes.
		"error: with a startup ID a malformed document is answered 502": {
			id: healthGenID, status: http.StatusOK, document: `{"ok":`,
			wantStatus: http.StatusBadGateway,
		},
		// Catches a value that is not an object accepted because the supervisor has an ID to add.
		"error: with a startup ID a document that is not an object is answered 502": {
			id: healthGenID, status: http.StatusOK, document: `[1]`,
			wantStatus: http.StatusBadGateway,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *world) {
				answer := "HTTP/1.1 " + strconv.Itoa(tt.status) + " " + http.StatusText(tt.status) +
					"\r\nX-Worker-Response: yes\r\nContent-Type: application/json\r\nContent-Length: " + strconv.Itoa(len(tt.document)) +
					"\r\nConnection: close\r\n\r\n" + tt.document
				w.start("gen-a", 41001, 4101, answering(answer))
				o := w.options()
				o.Version, o.SupervisorPID, o.StartupGeneration = healthGenVersion, healthGenPID, tt.id
				cw := newClientWriter()
				out := await(t, serve(newRelay(t, o), cw, clientRequest(t.Context(), http.MethodGet, "/healthz", nil, nil, 0)), "the health answer")
				synctest.Wait()
				mustReturn(t, out)
				got := cw.snapshot()
				// The fields expected follow from whether the rewrite succeeded, not from the status: a worker may send
				// its own 502 health object.
				rewritten := tt.wantBody != ""
				want := healthGenAnswer{Statuses: []int{tt.wantStatus}, Body: tt.wantBody}
				if rewritten {
					want.ContentLength = []string{tt.wantLength}
					want.ContentType = []string{"application/json"}
					want.Marker = []string{"yes"}
					want.Connection = []string{"close"}
				}
				gotAnswer := healthGenAnswer{
					Statuses: got.statuses, Body: got.body,
					ContentType: got.head.Values("Content-Type"), Marker: got.head.Values("X-Worker-Response"),
				}
				if rewritten {
					// The length of a refusal is the public listener's; the wire rows decide it.
					gotAnswer.ContentLength = got.head.Values("Content-Length")
					// A relayed health answer must say close itself: the client above may not ask for it.
					gotAnswer.Connection = got.head.Values("Connection")
				}
				if diff := gocmp.Diff(want, gotAnswer); diff != "" {
					t.Errorf("health answer for worker document %s with startup ID %q (-want +got):\n%s", tt.document, tt.id, diff)
				}
				checkOneDelivery(t, w)
			})
		})
	}
}
