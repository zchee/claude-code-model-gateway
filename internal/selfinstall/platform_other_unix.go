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

//go:build unix && !linux && !darwin

package selfinstall

import "errors"

// descriptorExecPath reports that this platform has no name for executing an inherited descriptor, so no image is
// executed and verification fails closed.
func descriptorExecPath() (string, bool) { return "", false }

// renameNoReplace refuses: this platform offers no rename that never replaces its destination.
func renameNoReplace(int, string, string) error { return errors.ErrUnsupported }

// childExited is never reached on this platform, which starts no version child.
func childExited(int) (bool, error) { return false, errors.ErrUnsupported }
