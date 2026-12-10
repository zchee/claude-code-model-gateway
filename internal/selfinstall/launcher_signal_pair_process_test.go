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
	"syscall"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestLauncherSignalPair(t *testing.T) {
	tests := map[string]struct {
		sig     syscall.Signal
		sigName string
		want    string
	}{
		"success: SIGHUP":  {sig: syscall.SIGHUP, sigName: "SIGHUP"},
		"success: SIGINT":  {sig: syscall.SIGINT, sigName: "SIGINT"},
		"success: SIGTERM": {sig: syscall.SIGTERM, sigName: "SIGTERM"},
		"success: SIGQUIT": {sig: syscall.SIGQUIT, sigName: "SIGQUIT"},
		"error: SIGTERM named SIGHUP": {
			sig: syscall.SIGTERM, sigName: "SIGHUP", want: `signal 15 is "SIGTERM", not "SIGHUP"`,
		},
		"error: SIGHUP named SIGTERM": {
			sig: syscall.SIGHUP, sigName: "SIGTERM", want: `signal 1 is "SIGHUP", not "SIGTERM"`,
		},
		"error: empty name": {
			sig: syscall.SIGTERM, sigName: "", want: `signal 15 is "SIGTERM", not ""`,
		},
		"error: missing prefix": {
			sig: syscall.SIGTERM, sigName: "TERM", want: `signal 15 is "SIGTERM", not "TERM"`,
		},
		"error: wrong case": {
			sig: syscall.SIGTERM, sigName: "sigterm", want: `signal 15 is "SIGTERM", not "sigterm"`,
		},
		"error: unknown signal": {
			sig: 255, sigName: "SIGTERM", want: "signal 255 has no known name",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var got string
			if err := slTSignalPair(tt.sig, tt.sigName); err != nil {
				got = err.Error()
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("signal pair outcome (-want +got):\n%s", diff)
			}
		})
	}
}
