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
//go:build process && darwin

package serveworker_test

import (
	"fmt"

	"golang.org/x/sys/unix"
)

// automaticPortRanges returns the two ranges Darwin picks from for a bind to port zero: the default range of an
// ordinary socket and the high range of a socket that asks for IP_PORTRANGE_HIGH.
func automaticPortRanges() ([]automaticPortRange, error) {
	names := [...]string{"net.inet.ip.portrange.first", "net.inet.ip.portrange.last", "net.inet.ip.portrange.hifirst", "net.inet.ip.portrange.hilast"}
	var ends [len(names)]uint32
	for i, name := range names {
		v, err := unix.SysctlUint32(name)
		if err != nil {
			return nil, fmt.Errorf("read sysctl %s: %w", name, err)
		}
		ends[i] = v
	}
	return []automaticPortRange{{first: ends[0], last: ends[1]}, {first: ends[2], last: ends[3]}}, nil
}
