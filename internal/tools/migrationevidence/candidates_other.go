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

//go:build !linux && !darwin

package main

import "errors"

// descriptorReads reports that this system lacks the descriptor-relative, no-follow opens the tool needs, so the
// runner operation refuses before it collects anything.
const descriptorReads = false

// errUnsupported refuses evidence work on a system without descriptor-relative opens that refuse links.
var errUnsupported = errors.New("descriptor-relative reads that refuse links are not available on this system")

func readCandidates(dir string, add func(name string, line int, data []byte) error) error {
	return errUnsupported
}

func writeRunnerRecord(dir string, data []byte) error {
	return errUnsupported
}

func readStaged(path string, limit int) ([]byte, error) {
	return nil, errUnsupported
}

func readRelease(limit int) ([]byte, error) {
	return nil, errUnsupported
}
