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

//go:build process && unix && !linux

package selfinstall

import "testing"

// sinsTChildState is not decided on this platform: there is no way here to look at the children without reaping or
// naming one, so only the end of the image is checked.
func sinsTChildState(*testing.T) int { return sinsTChildUndecided }

// sinsTPipeCapacity is not probed on this platform: its documented minimum pipe capacity, 16 KiB on Darwin, is
// relied on as stated beside the output limit.
func sinsTPipeCapacity(*testing.T) (capacity int, probed bool) { return 0, false }
