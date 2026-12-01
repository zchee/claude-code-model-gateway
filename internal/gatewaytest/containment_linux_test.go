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

//go:build process

package gatewaytest

import (
	"unsafe"

	"golang.org/x/sys/unix"
)

// containTSetSubreaper sets this process's child subreaper attribute and reads it back.
func containTSetSubreaper(value int) (int, error) {
	if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, uintptr(value), 0, 0, 0); err != nil {
		return -1, err
	}
	return containTSubreaper()
}

// containTSubreaper reads this process's child subreaper attribute.
func containTSubreaper() (int, error) {
	var value int32
	if err := unix.Prctl(unix.PR_GET_CHILD_SUBREAPER, uintptr(unsafe.Pointer(&value)), 0, 0, 0); err != nil {
		return -1, err
	}
	return int(value), nil
}
