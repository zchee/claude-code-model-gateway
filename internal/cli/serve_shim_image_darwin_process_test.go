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

//go:build process && darwin

package cli_test

import "time"

// cliWTImageWatch observes nothing on this system: it has no /proc/self/exe to send and no sender credentials on a
// datagram socket, so the executable image of the worker is not decided here.
type cliWTImageWatch struct{}

func cliWTWatchImage() (*cliWTImageWatch, error) { return nil, nil }

func (*cliWTImageWatch) env() (map[string]string, error) { return nil, nil }

func (*cliWTImageWatch) collect(time.Duration, int) ([]cliWTImageSender, bool, error) {
	return nil, false, nil
}

func (*cliWTImageWatch) close() {}
