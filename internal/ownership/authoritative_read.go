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

package ownership

import (
	"context"

	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// ReadAuthoritativeContext reads and validates the named authoritative JSON record under the store lock. The lock
// wait ends with ctx. It does not modify the record or read or write its decimal mirror, so an unreadable mirror
// does not cause an error.
func (s Store) ReadAuthoritativeContext(ctx context.Context, name string) (procinfo.Record, error) {
	panic("not implemented")
}
