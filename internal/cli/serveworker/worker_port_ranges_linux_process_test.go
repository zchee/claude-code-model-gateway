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
//go:build process && linux

package serveworker_test

import (
	"errors"
	"fmt"
	"io"
	"os"
)

// linuxPortRangePath is the file that holds the range Linux picks from for a bind to port zero. /proc/sys/net shows the
// network namespace of the process that opens it, which is the namespace the worker child binds in.
const linuxPortRangePath = "/proc/sys/net/ipv4/ip_local_port_range"

// automaticPortRanges returns the range Linux picks from for a bind to port zero.
func automaticPortRanges() (ranges []automaticPortRange, err error) {
	f, err := os.Open(linuxPortRangePath)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is a %v, not a regular file", linuxPortRangePath, info.Mode().Type())
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(maxPortRangeText)+1))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", linuxPortRangePath, err)
	}
	r, err := parseLinuxPortRange(data)
	if err != nil {
		return nil, fmt.Errorf("decode %s: %w", linuxPortRangePath, err)
	}
	return []automaticPortRange{r}, nil
}
