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

package release

import (
	"context"
	"io"
	"net/http"
	"os"
)

// Client supplies the HTTP transport, child environment and release log.
type Client struct {
	HTTP    *http.Client
	Environ []string
	Log     io.Writer
}

type limits struct {
	metadata, checksum, archive, expanded int64
	entries                               int
}

// stageProxy takes the same path as StageProxy with smaller stream ceilings for boundary tests.
func (c Client) stageProxy(ctx context.Context, stageDir, goos, goarch string, max limits, syncFile func(*os.File) error) (string, error) {
	panic("not implemented")
}

// StageProxy verifies one archive and returns the absolute path of its new staged executable.
func (c Client) StageProxy(ctx context.Context, stageDir, goos, goarch string) (string, error) {
	panic("not implemented")
}
