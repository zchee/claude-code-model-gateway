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

package atomicfile

import (
	"errors"
	"io/fs"
)

// ReplaceSettingsAt returns errors.ErrUnsupported on non-Unix platforms.
func ReplaceSettingsAt(*Dir, string, func([]byte, fs.FileInfo) ([]byte, error), func() error, func(fs.FileInfo, string, fs.FileInfo) error) error {
	return errors.ErrUnsupported
}

func (writer) writeFile(string, []byte, fs.FileMode) error { return errors.ErrUnsupported }
func (writer) replaceSettings(string, func([]byte) ([]byte, error), func(preparedFile, string)) error {
	return errors.ErrUnsupported
}

func (writer) replaceSettingsInfo(string, func([]byte, fs.FileInfo) ([]byte, error), func(preparedFile, string)) error {
	return errors.ErrUnsupported
}
