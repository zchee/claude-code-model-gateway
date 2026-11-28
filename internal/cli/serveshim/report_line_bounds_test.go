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

package serveshim

import (
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// rplTGeneration is a generation in the form the supervisor creates for a worker: 32 lowercase hexadecimal digits.
const rplTGeneration = "5f0c2e9a41b37d86c0e1a2f394b57d68"

// rplTResult is what parseReport returns for one line.
type rplTResult struct {
	Port     int
	Accepted bool
}

// rplTReport is a listening report line as a worker writes it: the type, the port as written, the generation and the
// newline.
func rplTReport(port, generation string) string {
	return `{"type":"listening","port":` + port + `,"generation":"` + generation + `"}` + "\n"
}

// rplTParse runs parseReport and turns a panic into a failure of the calling row only.
func rplTParse(t *testing.T, line, generation string) (got rplTResult, ok bool) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("parseReport panicked: %v", r)
			ok = false
		}
	}()
	port, accepted := parseReport([]byte(line), generation)
	return rplTResult{Port: port, Accepted: accepted}, true
}

func TestReportLineBounds(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		line       string
		generation string
		// size, when not zero, is the exact length of line in bytes, newline included; the row checks it before the
		// call so that a miscounted fixture cannot pass for a bound.
		size int
		// want is compared whole for an accepted line. For a refused line only Accepted is compared: nothing fixes
		// the port returned beside a refusal.
		want rplTResult
	}{
		// Catches an implementation that refuses a valid report, for example one that compares the generation or
		// the type with the wrong value.
		"success: a report of this generation with its newline is accepted": {
			line:       rplTReport("4000", rplTGeneration),
			generation: rplTGeneration,
			want:       rplTResult{Port: 4000, Accepted: true},
		},
		// Catches a bound one byte too strict: one that refuses a line of exactly 256 bytes.
		"success: a line of exactly 256 bytes with its newline is accepted": {
			line:       rplTReport("4000", strings.Repeat("a", 207)),
			generation: strings.Repeat("a", 207),
			size:       256,
			want:       rplTResult{Port: 4000, Accepted: true},
		},
		// Catches an implementation without a byte limit, for example one that bounds the line only by refusing
		// bytes outside ASCII: every byte of this line is ASCII.
		"error: a line of 257 ASCII bytes with its newline is refused": {
			line:       rplTReport("4000", strings.Repeat("a", 208)),
			generation: strings.Repeat("a", 208),
			size:       257,
		},
		// Catches a bound that leaves the newline out of the 256 bytes and so accepts a line of 257 bytes, and a bound
		// that counts characters instead of bytes: the generation ends in U+00E9, two bytes in UTF-8, so the line is 257
		// bytes but 256 characters.
		"error: a line of 257 bytes with its newline is refused": {
			line:       rplTReport("4000", strings.Repeat("a", 206)+"\u00e9"),
			generation: strings.Repeat("a", 206) + "\u00e9",
			size:       257,
		},
		// Catches an implementation that accepts a report whose line was never terminated.
		"error: a line without its newline is refused": {
			line:       `{"type":"listening","port":4000,"generation":"` + rplTGeneration + `"}`,
			generation: rplTGeneration,
		},
		// Catches an implementation that counts one newline but does not require it to be the last byte.
		"error: a byte after the newline is refused": {
			line:       rplTReport("4000", rplTGeneration) + " ",
			generation: rplTGeneration,
		},
		// Catches an implementation that parses only the first line and ignores what follows it.
		"error: two complete reports are refused": {
			line:       rplTReport("4000", rplTGeneration) + rplTReport("4000", rplTGeneration),
			generation: rplTGeneration,
		},
		// Catches an implementation that requires only a final newline and decodes the whole input, so that an
		// object written across two lines passes.
		"error: a newline inside the object makes two lines and is refused": {
			line:       `{"type":"listening",` + "\n" + `"port":4000,"generation":"` + rplTGeneration + `"}` + "\n",
			generation: rplTGeneration,
		},
		// Catches an implementation that trims trailing white space, or decodes only the first line, before it
		// counts lines.
		"error: an empty line after the report makes two lines and is refused": {
			line:       rplTReport("4000", rplTGeneration) + "\n",
			generation: rplTGeneration,
		},
		// Catches an implementation that ignores the decoding error and uses the members it read before it.
		"error: malformed JSON is refused": {
			line:       `{"type":"listening","port":4000,"generation":"` + rplTGeneration + `"` + "\n",
			generation: rplTGeneration,
		},
		// Catches an implementation that decodes the first JSON value and ignores what follows it on the line.
		"error: a second JSON value on the same line is refused": {
			line:       `{"type":"listening","port":4000,"generation":"` + rplTGeneration + `"} {}` + "\n",
			generation: rplTGeneration,
		},
		// Catches an implementation that does not check the report's type.
		"error: a report of another type is refused": {
			line:       `{"type":"ready","port":4000,"generation":"` + rplTGeneration + `"}` + "\n",
			generation: rplTGeneration,
		},
		// Catches an implementation that compares the type without regard to case.
		"error: the type in upper case is refused": {
			line:       `{"type":"LISTENING","port":4000,"generation":"` + rplTGeneration + `"}` + "\n",
			generation: rplTGeneration,
		},
		// Catches a lower port bound below 1.
		"error: port 0 is refused": {
			line:       rplTReport("0", rplTGeneration),
			generation: rplTGeneration,
		},
		// Catches a lower port bound that refuses only zero.
		"error: port -1 is refused": {
			line:       rplTReport("-1", rplTGeneration),
			generation: rplTGeneration,
		},
		// Catches a lower port bound above 1.
		"success: port 1 is accepted": {
			line:       rplTReport("1", rplTGeneration),
			generation: rplTGeneration,
			want:       rplTResult{Port: 1, Accepted: true},
		},
		// Catches an upper port bound below 65535.
		"success: port 65535 is accepted": {
			line:       rplTReport("65535", rplTGeneration),
			generation: rplTGeneration,
			want:       rplTResult{Port: 65535, Accepted: true},
		},
		// Catches an upper port bound above 65535.
		"error: port 65536 is refused": {
			line:       rplTReport("65536", rplTGeneration),
			generation: rplTGeneration,
		},
		// Catches an implementation that narrows the port to 16 bits and refuses only the zero that 65536 becomes.
		"error: port 65537 is refused": {
			line:       rplTReport("65537", rplTGeneration),
			generation: rplTGeneration,
		},
		// Catches an implementation that truncates a fractional port to an integer instead of refusing it.
		"error: a fractional port is refused": {
			line:       rplTReport("4000.5", rplTGeneration),
			generation: rplTGeneration,
		},
		// Catches an implementation that accepts a port written as a JSON string of digits.
		"error: a port written as a string is refused": {
			line:       rplTReport(`"4000"`, rplTGeneration),
			generation: rplTGeneration,
		},
		// Catches an implementation that replaces a null port with a default.
		"error: a null port is refused": {
			line:       rplTReport("null", rplTGeneration),
			generation: rplTGeneration,
		},
		// Catches an implementation that accepts only integer spellings: 4e3 is the integer value 4000.
		"success: port 4e3 is accepted as 4000": {
			line:       rplTReport("4e3", rplTGeneration),
			generation: rplTGeneration,
			want:       rplTResult{Port: 4000, Accepted: true},
		},
		// Catches an implementation that does not compare the generation.
		"error: a report of another generation is refused": {
			line:       rplTReport("4000", "a3d1e07b6c2f498e5b0d17c3a8e6f241"),
			generation: rplTGeneration,
		},
		// Catches an implementation that compares only a prefix of the generation.
		"error: a generation that only begins with this one is refused": {
			line:       rplTReport("4000", rplTGeneration+"0"),
			generation: rplTGeneration,
		},
		// Catches an implementation that accepts a generation this one begins with.
		"error: this generation without its last digit is refused": {
			line:       rplTReport("4000", "5f0c2e9a41b37d86c0e1a2f394b57d6"),
			generation: rplTGeneration,
		},
		// Catches an implementation that compares the generation without regard to case.
		"error: this generation with one letter in upper case is refused": {
			line:       rplTReport("4000", "5F0c2e9a41b37d86c0e1a2f394b57d68"),
			generation: rplTGeneration,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if tt.size != 0 && len(tt.line) != tt.size {
				t.Fatalf("fixture: the line is %d bytes, want %d", len(tt.line), tt.size)
			}
			got, ok := rplTParse(t, tt.line, tt.generation)
			if !ok {
				return
			}
			if !tt.want.Accepted {
				if got.Accepted {
					t.Errorf("parseReport(%q, %q) accepted port %d, want the line refused", tt.line, tt.generation, got.Port)
				}
				return
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("parseReport(%q, %q) mismatch (-want +got):\n%s", tt.line, tt.generation, diff)
			}
		})
	}
}
