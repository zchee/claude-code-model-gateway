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

//go:build !unix || aix || solaris

package workerproc

import (
	"errors"
	"io/fs"
	"os"
)

// birthsSupported reports whether this system has the file operations the birth store needs; here it has not, so
// every store call ends with errors.ErrUnsupported once it has checked its Root and its context, before any of the
// functions below is reached.
const birthsSupported = false

// lockOpenFlags are added to the open of the lock file.
const lockOpenFlags = 0

// tryLock returns errors.ErrUnsupported: this system has no flock in the standard library.
func tryLock(*os.File) (bool, error) { return false, errors.ErrUnsupported }

// interrupted reports false: no attempt is made here.
func interrupted(error) bool { return false }

// unlock returns errors.ErrUnsupported: this system has no flock in the standard library.
func unlock(*os.File) error { return errors.ErrUnsupported }

// ownedByEffectiveUser reports false: no owner is read here.
func ownedByEffectiveUser(fs.FileInfo) bool { return false }
