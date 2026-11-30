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

package main

import "io"

// measurements contains primitive observations collected for one runner invocation.
type measurements struct {
	GitHubSHA, ApprovedSHA, CheckoutSHA               string
	SourceCommit, SourceTree, PluginTree              string
	RunnerOS, RunnerImage, RunID, Attempt             string
	MeasuredAtUTC, GoVersion, NodeVersion, AjvVersion string
}

// run dispatches the positional invocation and returns its process exit status.
// It calls measure only when the runner operation needs metadata.
func run(args []string, stderr io.Writer, measure func() (measurements, error)) int {
	panic("not implemented")
}

// checkPublic reads closed candidates from the real directory and returns zero
// only for a consistent public projection. It never publishes or creates status.
func checkPublic(evidenceDir, revision string) int {
	panic("not implemented")
}

func main() {
	panic("not implemented")
}

// evidenceMoreTReadStaged reads one staged measurement input, the installed Ajv package file below the rehearsal
// stage, and returns its bytes. path is absolute and clean. Every component from the file system root to the file is
// opened relative to its parent's descriptor without following a symbolic link, and the file is read only through a
// descriptor that is a regular file. A link in any component, a final entry that is not a regular file (a FIFO
// without a writer is refused promptly, not waited on), and a file longer than the reader's bound are refused with
// an error. It writes nothing. The operating system's release file follows its own policy and is not read here.
func evidenceMoreTReadStaged(path string) ([]byte, error) {
	panic("not implemented")
}
