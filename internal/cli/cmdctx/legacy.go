// Copyright 2026 The claude-model-gateway Authors.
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

package cmdctx

import (
	"fmt"
	"io"

	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
)

// IsCanonicalLegacyRefusal reports whether an error has exactly the canonical refusal text.
func IsCanonicalLegacyRefusal(err error) bool {
	return err != nil && err.Error() == migrate.LegacyInstallationMessage
}

// WriteLegacyRefusal writes the canonical refusal and its evaluated cause, if any. A false return leaves the caller
// to write its existing diagnostic, so wrapped or joined messages with other text keep their original format.
func WriteLegacyRefusal(w io.Writer, err error) bool {
	if !IsCanonicalLegacyRefusal(err) {
		return false
	}
	const line = migrate.LegacyInstallationMessage + "\n"
	if n, err := io.WriteString(w, line); err != nil || n != len(line) {
		return true
	}
	cause, more := selfinstall.FormatLegacyCause(err)
	if cause != "" {
		if more {
			cause += ` (more causes exist; "model-gateway doctor" lists every cause)`
		}
		_, _ = fmt.Fprintf(w, "model-gateway: cause: %s.\n", cause)
	}
	return true
}
