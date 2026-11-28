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

package selfinstall

import "io/fs"

// Publication identifies the home, release and optional installed Go plugin manifest.
type Publication struct {
	Home, PluginRoot, Version string
	Manifest                  []byte
}

// Image describes one destination's exact contents and permissions.
type Image struct {
	Path string
	Data []byte
	Mode fs.FileMode
}

// PublisherFiles returns the launcher, updater and, when installed, breadcrumb in order.
func PublisherFiles(p Publication) ([]Image, error) {
	panic("not implemented")
}

// FutureBreadcrumb reports whether the effective schema is an integer newer than one.
func FutureBreadcrumb(data []byte) bool {
	panic("not implemented")
}
