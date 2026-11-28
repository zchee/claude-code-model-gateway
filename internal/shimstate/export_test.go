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

package shimstate

import (
	"context"
	"net"
	"testing"
)

// ShimTSetDialHealth makes FetchHealth open its connections through dial until t ends, and then restores the previous
// dialer. A test that uses it must not run in parallel with any other test of the package.
func ShimTSetDialHealth(t testing.TB, dial func(ctx context.Context, network, address string) (net.Conn, error)) {
	t.Helper()
	previous := dialHealth
	dialHealth = dial
	t.Cleanup(func() { dialHealth = previous })
}
