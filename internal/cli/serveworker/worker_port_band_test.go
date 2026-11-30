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

package serveworker_test

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// workerPortFloor is the lowest number a row hands to a worker that binds the number by itself.
const workerPortFloor = 20000

// protectedPorts are numbers a row never hands to a worker: the default HTTP port and the gateway's own default
// ports. Under workerPortFloor they are already excluded; they stay listed so that a lower floor cannot hand them out.
var protectedPorts = []int{80, 18764, 18765}

// automaticPortRange is one interval of numbers the kernel picks from when a socket binds port zero, with the
// endpoints in the order the system stores them: the first may be above the last.
type automaticPortRange struct{ first, last uint32 }

// maxPortRangeText is the longest text a Linux ip_local_port_range file holds: two five-digit numbers, a tab and a
// newline.
const maxPortRangeText = len("65535\t65535\n")

// parseLinuxPortRange decodes the contents of /proc/sys/net/ipv4/ip_local_port_range: exactly two unsigned decimal
// numbers separated by white space.
func parseLinuxPortRange(data []byte) (automaticPortRange, error) {
	if len(data) > maxPortRangeText {
		return automaticPortRange{}, fmt.Errorf("port range text %q is longer than %d bytes", data, maxPortRangeText)
	}
	fields := strings.Fields(string(data))
	if len(fields) != 2 {
		return automaticPortRange{}, fmt.Errorf("port range text %q does not hold exactly two numbers", data)
	}
	var ends [2]uint32
	for i, field := range fields {
		n, err := strconv.ParseUint(field, 10, 32)
		if err != nil {
			return automaticPortRange{}, fmt.Errorf("port range text %q: %w", data, err)
		}
		ends[i] = uint32(n)
	}
	return automaticPortRange{first: ends[0], last: ends[1]}, nil
}

// eligibleWorkerPorts returns, in ascending order, every number at or above floor and below the lowest endpoint of
// all ranges, except the guarded numbers. Each range is normalized first, so an interval stored with descending
// endpoints counts from its lower end. It fails when there is no range, when an endpoint is not a port number, or
// when no number is left.
func eligibleWorkerPorts(floor int, guarded []int, ranges []automaticPortRange) ([]int, error) {
	if len(ranges) == 0 {
		return nil, errors.New("no automatic port range to stay below")
	}
	lowest := 65536
	for _, r := range ranges {
		for _, end := range []uint32{r.first, r.last} {
			if end == 0 || end > 65535 {
				return nil, fmt.Errorf("automatic port range %d-%d has an endpoint that is not a port number", r.first, r.last)
			}
		}
		lowest = min(lowest, int(min(r.first, r.last)))
	}
	var eligible []int
	for n := max(floor, 1); n < lowest; n++ {
		if !slices.Contains(guarded, n) {
			eligible = append(eligible, n)
		}
	}
	if len(eligible) == 0 {
		return nil, fmt.Errorf("the automatic port ranges %v leave no eligible number at or above %d and below their lowest endpoint %d", ranges, floor, lowest)
	}
	return eligible, nil
}

// TestParseLinuxPortRange checks that the Linux range text decodes to its two numbers as stored and that any other
// text is refused rather than read as a range.
func TestParseLinuxPortRange(t *testing.T) {
	tests := map[string]struct {
		text    string
		want    automaticPortRange
		wantErr bool
	}{
		"success: text as the kernel writes it":              {text: "32768\t60999\n", want: automaticPortRange{first: 32768, last: 60999}},
		"success: descending endpoints decode as stored":     {text: "60999\t32768\n", want: automaticPortRange{first: 60999, last: 32768}},
		"error: empty text":                                  {text: "", wantErr: true},
		"error: one number":                                  {text: "32768\n", wantErr: true},
		"error: three numbers":                               {text: "1\t2\t3\n", wantErr: true},
		"error: a field that is not a number":                {text: "32768\tlast\n", wantErr: true},
		"error: a signed number":                             {text: "+1024\t60999\n", wantErr: true},
		"error: a negative number":                           {text: "-1\t60999\n", wantErr: true},
		"error: a number beyond thirty-two bits":             {text: "4294967296\t1", wantErr: true},
		"error: longer than the kernel's longest range text": {text: "32768\t60999\n\n", wantErr: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := parseLinuxPortRange([]byte(tt.text))
			if tt.wantErr {
				if err == nil {
					t.Fatalf("parseLinuxPortRange(%q) = %+v, want an error", tt.text, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseLinuxPortRange(%q): %v", tt.text, err)
			}
			if diff := gocmp.Diff(tt.want, got, gocmp.AllowUnexported(automaticPortRange{})); diff != "" {
				t.Errorf("parseLinuxPortRange(%q) mismatch (-want +got):\n%s", tt.text, diff)
			}
		})
	}
}

// TestEligibleWorkerPorts checks the band a row draws a worker's number from: at or above the floor, below the lowest
// endpoint of every automatic range however its endpoints are stored, never a guarded number, and an error rather than
// any number when the system's ranges leave none or cannot be ports.
func TestEligibleWorkerPorts(t *testing.T) {
	// span returns the numbers from low to high inclusive.
	span := func(low, high int) []int {
		var out []int
		for n := low; n <= high; n++ {
			out = append(out, n)
		}
		return out
	}
	tests := map[string]struct {
		floor   int
		guarded []int
		ranges  []automaticPortRange
		want    []int
		wantErr bool
	}{
		"success: Linux default range": {
			floor: workerPortFloor, guarded: protectedPorts,
			ranges: []automaticPortRange{{first: 32768, last: 60999}},
			want:   span(20000, 32767),
		},
		"success: Darwin default and high ranges": {
			floor: workerPortFloor, guarded: protectedPorts,
			ranges: []automaticPortRange{{first: 49152, last: 65535}, {first: 49152, last: 65535}},
			want:   span(20000, 49151),
		},
		"success: default range lower than the high range bounds the band": {
			floor: workerPortFloor, guarded: protectedPorts,
			ranges: []automaticPortRange{{first: 20003, last: 65535}, {first: 20010, last: 65535}},
			want:   []int{20000, 20001, 20002},
		},
		"success: high range lower than the default range bounds the band": {
			floor: workerPortFloor, guarded: protectedPorts,
			ranges: []automaticPortRange{{first: 20010, last: 65535}, {first: 20003, last: 65535}},
			want:   []int{20000, 20001, 20002},
		},
		"success: a descending range counts from its lower end": {
			floor: workerPortFloor, guarded: protectedPorts,
			ranges: []automaticPortRange{{first: 65535, last: 20002}, {first: 49152, last: 65535}},
			want:   []int{20000, 20001},
		},
		"success: lowest endpoint one above the floor leaves the floor alone": {
			floor: workerPortFloor, guarded: protectedPorts,
			ranges: []automaticPortRange{{first: 20001, last: 65535}},
			want:   []int{20000},
		},
		"success: the default HTTP port is never handed out": {
			floor: 78, guarded: protectedPorts,
			ranges: []automaticPortRange{{first: 83, last: 65535}},
			want:   []int{78, 79, 81, 82},
		},
		"success: the gateway's own ports are never handed out": {
			floor: 18762, guarded: protectedPorts,
			ranges: []automaticPortRange{{first: 18767, last: 65535}},
			want:   []int{18762, 18763, 18766},
		},
		"error: lowest endpoint at the floor leaves no number": {
			floor: workerPortFloor, guarded: protectedPorts,
			ranges:  []automaticPortRange{{first: 20000, last: 65535}},
			wantErr: true,
		},
		"error: lowest endpoint below the floor leaves no number": {
			floor: workerPortFloor, guarded: protectedPorts,
			ranges:  []automaticPortRange{{first: 49152, last: 65535}, {first: 1024, last: 65535}},
			wantErr: true,
		},
		"error: only guarded numbers below the range": {
			floor: 80, guarded: protectedPorts,
			ranges:  []automaticPortRange{{first: 81, last: 65535}},
			wantErr: true,
		},
		"error: no range": {
			floor: workerPortFloor, guarded: protectedPorts,
			wantErr: true,
		},
		"error: zero endpoint": {
			floor: workerPortFloor, guarded: protectedPorts,
			ranges:  []automaticPortRange{{first: 0, last: 65535}},
			wantErr: true,
		},
		"error: endpoint beyond the port numbers": {
			floor: workerPortFloor, guarded: protectedPorts,
			ranges:  []automaticPortRange{{first: 32768, last: 65536}},
			wantErr: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := eligibleWorkerPorts(tt.floor, tt.guarded, tt.ranges)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("eligibleWorkerPorts(%d, %v, %v) returned %d numbers, want an error", tt.floor, tt.guarded, tt.ranges, len(got))
				}
				return
			}
			if err != nil {
				t.Fatalf("eligibleWorkerPorts(%d, %v, %v): %v", tt.floor, tt.guarded, tt.ranges, err)
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("eligibleWorkerPorts(%d, %v, %v) mismatch (-want +got):\n%s", tt.floor, tt.guarded, tt.ranges, diff)
			}
		})
	}
}
