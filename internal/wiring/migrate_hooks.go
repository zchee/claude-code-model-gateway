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

package wiring

// RewriteReadinessHooks rewrites only owned readiness-hook entries in data to exec form.
func RewriteReadinessHooks(gatewayHome string, data []byte) ([]byte, error) {
	panic("unimplemented: RewriteReadinessHooks")
}

// RestoreReadinessHooks restores the hooks subtree from before when cur's hooks match after.
func RestoreReadinessHooks(gatewayHome string, cur, before, after []byte) ([]byte, bool, error) {
	panic("unimplemented: RestoreReadinessHooks")
}
