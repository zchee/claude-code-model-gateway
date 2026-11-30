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

package serveshim

import (
	"errors"
	"os"
	"strconv"
	"syscall"

	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

func imageOf(string) (procinfo.Image, error) {
	return procinfo.Image{}, errors.New("executable identity is not supported on this platform")
}

// lstatExecutable refuses before it looks the path up, as imageOf does: this system gives a file no device, inode and
// owner that a launch could be matched against.
func lstatExecutable(string) (workerproc.Executable, error) {
	return workerproc.Executable{}, errors.New("executable identity is not supported on this platform")
}

func openFixtureChannel(environment) (*os.File, error) { return nil, nil }

func openLog(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o666)
}

func signalName(sig syscall.Signal) string { return strconv.Itoa(int(sig)) }

// bindCode names a failure to bind by the error's own text: this system offers no table of symbolic errno names.
func bindCode(err error) string { return err.Error() }
