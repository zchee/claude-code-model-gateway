// Copyright 2026 The claude-model-gateway Authors.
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

//go:build process && unix

package selfinstall

import (
	"bufio"
	"errors"
	"io"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

type slTGateWrite func([]byte) (int, error)

func (write slTGateWrite) Write(p []byte) (int, error) { return write(p) }

func TestLauncherForwardReadiness(t *testing.T) {
	const ready = "ready\n"
	const marker = "registered:SIGTERM\n"
	type outcome struct {
		Authorized            bool
		Error                 string
		GateWrites            []string
		MarkerUnreadAtRelease int
		MarkerUnread          int
	}
	tests := map[string]struct {
		child, registration string
		gated, shortWrite   bool
		gateErr             error
		want                outcome
	}{
		"success: gated readiness authorizes the requested signal after release": {
			child: ready, registration: marker, gated: true,
			want: outcome{Authorized: true, GateWrites: []string{"R"}, MarkerUnreadAtRelease: len(marker)},
		},
		"success: ungated readiness also authorizes only after registration": {
			child: ready, registration: marker,
			want: outcome{Authorized: true},
		},
		"error: another signal cannot authorize forwarding": {
			child: ready, registration: "registered:SIGHUP\n",
			want: outcome{Error: `launcher registration = "registered:SIGHUP\n", want "registered:SIGTERM\n"`},
		},
		"error: empty marker line cannot authorize forwarding": {
			child: ready, registration: "\n",
			want: outcome{Error: `launcher registration = "\n", want "registered:SIGTERM\n"`},
		},
		"error: EOF before any marker byte cannot authorize forwarding": {
			child: ready,
			want:  outcome{Error: `read launcher registration "" (want "registered:SIGTERM\n"): EOF`},
		},
		"error: truncated marker cannot authorize forwarding": {
			child: ready, registration: "registered:SIGTERM",
			want: outcome{Error: `read launcher registration "registered:SIGTERM" (want "registered:SIGTERM\n"): EOF`},
		},
		"error: inexact child readiness leaves both launcher channels alone": {
			child: "ready \n", registration: marker, gated: true,
			want: outcome{Error: `child readiness = "ready \n", want "ready\n"`, MarkerUnread: len(marker)},
		},
		"error: failed release refuses before reading even a valid marker": {
			child: ready, registration: marker, gated: true, gateErr: errors.New("closed gate"),
			want: outcome{Error: "release launcher spawn gate: closed gate", GateWrites: []string{"R"}, MarkerUnread: len(marker)},
		},
		"error: short release refuses before reading even a valid marker": {
			child: ready, registration: marker, gated: true, shortWrite: true,
			want: outcome{Error: "release launcher spawn gate wrote 0 bytes: short write", GateWrites: []string{"R"}, MarkerUnread: len(marker)},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var got outcome
			registration := strings.NewReader(tt.registration)
			var gate io.Writer
			if tt.gated {
				gate = slTGateWrite(func(p []byte) (int, error) {
					got.GateWrites = append(got.GateWrites, string(p))
					if tt.shortWrite || tt.gateErr != nil {
						return 0, tt.gateErr
					}
					got.MarkerUnreadAtRelease = registration.Len()
					return len(p), nil
				})
			}
			err := slTForwardReady(bufio.NewReader(strings.NewReader(tt.child)), registration, gate, "SIGTERM")
			got.Authorized = err == nil
			if err != nil {
				got.Error = err.Error()
			}
			got.MarkerUnread = registration.Len()
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("readiness outcome mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
