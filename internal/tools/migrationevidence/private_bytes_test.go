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

package main

import (
	"bytes"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// rehEvPrivTGolden is one expected fixture result: the literal bytes of both streams and the exit status, nil when
// the fixture reports no wait at all. No golden row carries a signal.
type rehEvPrivTGolden struct {
	stdout, stderr string
	exit           *uint8
}

// rehEvPrivTGoldens are the fixture results whose bytes a private observation is compared with: the cold-install
// output of the session-start hook when the binary is absent, the fixed legacy refusal, the sole occupied-port
// refusal of migrate, a committed hook that prints nothing, and a settings hook that was suppressed and so never
// waited on.
var rehEvPrivTGoldens = map[string]rehEvPrivTGolden{
	"cold hook with the binary absent": {
		stdout: `{"hookSpecificOutput":{"hookEventName":"SessionStart","additionalContext":"Model Gateway binary is missing. Run go install github.com/zchee/claude-code-model-gateway@v0.57.0, then claude-code-model-gateway setup."}}` + "\n",
		exit:   new(uint8(0)),
	},
	"fixed legacy refusal": {
		stderr: "model-gateway: legacy installation; run migrate.\n",
		exit:   new(uint8(1)),
	},
	"occupied port as the sole refusal": {
		stderr: "model-gateway: migration refused: gateway port is occupied.\n",
		exit:   new(uint8(1)),
	},
	"committed hook": {
		exit: new(uint8(0)),
	},
	"suppressed hook with no wait": {},
}

// fixture returns the expected value of g with fresh storage for each stream and wait value. An empty stream is
// returned as empty when emptyAsNil is false and as nil otherwise.
func (g rehEvPrivTGolden) fixture(emptyAsNil bool) privateFixtureBytes {
	stream := func(s string) []byte {
		if s == "" && emptyAsNil {
			return nil
		}
		return append(make([]byte, 0, len(s)), s...)
	}
	f := privateFixtureBytes{Stdout: stream(g.stdout), Stderr: stream(g.stderr)}
	if g.exit != nil {
		f.Exit = new(*g.exit)
	}
	return f
}

// rehEvPrivTCompare calls comparePrivateFixtureBytes and fails the row when the call panics or changes either value
// it borrows.
func rehEvPrivTCompare(t *testing.T, observed, expected privateFixtureBytes) (equal, returned bool) {
	t.Helper()
	snapshot := func(f privateFixtureBytes) privateFixtureBytes {
		c := privateFixtureBytes{Stdout: bytes.Clone(f.Stdout), Stderr: bytes.Clone(f.Stderr)}
		if f.Exit != nil {
			c.Exit = new(*f.Exit)
		}
		if f.Signal != nil {
			c.Signal = new(*f.Signal)
		}
		return c
	}
	wantObserved, wantExpected := snapshot(observed), snapshot(expected)
	if !rehEvPrivTRecover(t, "comparePrivateFixtureBytes", func() { equal = comparePrivateFixtureBytes(observed, expected) }) {
		return false, false
	}
	if diff := gocmp.Diff(wantObserved, observed); diff != "" {
		t.Errorf("comparePrivateFixtureBytes changed the observed value (-before +after):\n%s", diff)
	}
	if diff := gocmp.Diff(wantExpected, expected); diff != "" {
		t.Errorf("comparePrivateFixtureBytes changed the expected value (-before +after):\n%s", diff)
	}
	return equal, true
}

func TestPrivateEvidenceFixtureBytes(t *testing.T) {
	// lastByte gives the stream's final line feed another value without changing the length; a space also defeats a
	// comparison that trims white space.
	lastByte := func(b []byte) []byte { b[len(b)-1] = ' '; return b }
	addX := func(b []byte) []byte { return append(b, 'x') }

	for golden, g := range rehEvPrivTGoldens {
		t.Run(golden, func(t *testing.T) {
			type mutation struct {
				name  string
				apply func(*privateFixtureBytes)
			}
			var mutations []mutation
			if g.stdout != "" {
				mutations = append(mutations, mutation{"error: stdout with one byte changed", func(f *privateFixtureBytes) { f.Stdout = lastByte(f.Stdout) }})
			} else {
				mutations = append(mutations, mutation{"error: stdout with one byte added", func(f *privateFixtureBytes) { f.Stdout = addX(f.Stdout) }})
			}
			if g.stderr != "" {
				mutations = append(mutations, mutation{"error: stderr with one byte changed", func(f *privateFixtureBytes) { f.Stderr = lastByte(f.Stderr) }})
			} else {
				mutations = append(mutations, mutation{"error: stderr with one byte added", func(f *privateFixtureBytes) { f.Stderr = addX(f.Stderr) }})
			}
			if g.exit != nil {
				mutations = append(mutations, mutation{"error: the other exit status", func(f *privateFixtureBytes) { *f.Exit ^= 1 }})
			} else {
				// Absence of a wait differs from a present zero exit and from a present signal. Only one field is ever
				// made present.
				mutations = append(mutations,
					mutation{"error: exit 0 present where no wait was reported", func(f *privateFixtureBytes) { f.Exit = new(uint8(0)) }},
					mutation{"error: signal 9 present where no wait was reported", func(f *privateFixtureBytes) { f.Signal = new(uint8(9)) }},
				)
			}

			positives := map[string]struct{ observed, expected privateFixtureBytes }{
				"success: equal values in separate storage": {g.fixture(false), g.fixture(false)},
			}
			// nil and empty denote the same zero bytes, in either direction.
			if g.stdout == "" || g.stderr == "" {
				positives["success: nil observed beside empty expected"] = struct{ observed, expected privateFixtureBytes }{g.fixture(true), g.fixture(false)}
				positives["success: empty observed beside nil expected"] = struct{ observed, expected privateFixtureBytes }{g.fixture(false), g.fixture(true)}
			}
			for name, p := range positives {
				t.Run(name, func(t *testing.T) {
					equal, ok := rehEvPrivTCompare(t, p.observed, p.expected)
					if ok && !equal {
						t.Errorf("comparePrivateFixtureBytes(%+v, %+v) = false, want true", p.observed, p.expected)
					}
				})
			}
			for _, m := range mutations {
				t.Run(m.name, func(t *testing.T) {
					// The control is the unchanged pair, which differs from the refused pair only in the mutation.
					equal, ok := rehEvPrivTCompare(t, g.fixture(false), g.fixture(false))
					if !ok {
						return
					}
					if !equal {
						t.Errorf("comparePrivateFixtureBytes on the unchanged control = false, want true")
					}
					observed := g.fixture(false)
					m.apply(&observed)
					equal, ok = rehEvPrivTCompare(t, observed, g.fixture(false))
					if ok && equal {
						t.Errorf("comparePrivateFixtureBytes(%+v, expected) = true, want false", observed)
					}
				})
			}
		})
	}
}
