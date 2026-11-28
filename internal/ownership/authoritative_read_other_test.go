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

//go:build unix && !linux

package ownership_test

import "testing"

// authRWatch stands for the Linux event watch on systems that have none; the rows log what is therefore not decided.
type authRWatch struct{}

// authRWatchStart watches nothing here.
func authRWatchStart(*testing.T, []authRDir) *authRWatch { return &authRWatch{} }

// stop reports that the call's events were not observed.
func (*authRWatch) stop(*testing.T) ([]authREvent, bool) { return nil, false }
