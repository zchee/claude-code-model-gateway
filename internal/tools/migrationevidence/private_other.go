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

//go:build !unix

package main

import (
	"errors"
	"os"
)

// privateCreateExclusiveAt refuses on platforms without descriptor-relative, no-follow file access: it creates and
// writes nothing and returns errors.ErrUnsupported.
func privateCreateExclusiveAt(root *os.File, name string, data []byte, ops privateStatusOps) error {
	return errors.ErrUnsupported
}

// defaultPrivateStatusOps returns no operations: nothing is published on these platforms.
func defaultPrivateStatusOps() privateStatusOps {
	return privateStatusOps{}
}
