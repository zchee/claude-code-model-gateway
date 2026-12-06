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

//go:build process && unix

package migrate_test

import (
	"testing"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// fixtureHelpers holds every gatewaytest helper child this package runs. Each row set adds its entries from an init
// function in its own file, under that file's own build constraint, so that a build carries exactly the helpers of
// the rows it compiles; helper names are distinct across those files.
var fixtureHelpers = map[string]gatewaytest.HelperFunc{}

// TestGatewayFixtureHelper is this package's only dispatcher of gatewaytest helper children.
func TestGatewayFixtureHelper(t *testing.T) {
	gatewaytest.DispatchHelper(t, fixtureHelpers)
}
