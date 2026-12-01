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

package shadow

import (
	"errors"
	"os"
)

func recorderLockDir(string) (*os.File, error)           { return nil, errors.ErrUnsupported }
func recorderUnlockDir(*os.File) error                   { return errors.ErrUnsupported }
func recorderReadKeyReadOnly(string) ([]byte, error)     { return nil, errors.ErrUnsupported }
func recorderReadExistingKey(*os.File) ([]byte, error)   { return nil, errors.ErrUnsupported }
func recorderIsNotExist(error) bool                      { return false }
func recorderCreateKeyAt(*os.File) ([]byte, error)       { return nil, errors.ErrUnsupported }
func recorderReadOrderAt(*os.File) ([]byte, bool, error) { return nil, false, errors.ErrUnsupported }
func recorderWriteOrderAt(*os.File, []byte) error        { return errors.ErrUnsupported }
func recorderInspectLogAt(*os.File) (*os.File, int64, bool, error) {
	return nil, 0, false, errors.ErrUnsupported
}
func recorderOpenLogAppendAt(*os.File) (*os.File, error) { return nil, errors.ErrUnsupported }
func recorderAppendLine(*os.File, []byte) error          { return errors.ErrUnsupported }
func recorderCheckSocket(*os.File) error                 { return errors.ErrUnsupported }
