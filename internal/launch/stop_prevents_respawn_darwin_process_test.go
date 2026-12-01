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

package launch_test

import (
	"bytes"
	"encoding/binary"
	"errors"

	"golang.org/x/sys/unix"
)

// stopRespawnTWorkerEnv reads MODEL_GATEWAY_WORKER_GENERATION and CODEX_GATEWAY_WORKER_PORT from pid's kernel
// kern.procargs2 buffer. It reports ok=false with nil error when the process is gone or arguments are not populated yet.
func stopRespawnTWorkerEnv(pid int) (generation string, port uint16, ok bool, err error) {
	raw, err := unix.SysctlRaw("kern.procargs2", pid)
	if err != nil {
		if errors.Is(err, unix.ESRCH) || errors.Is(err, unix.EINVAL) {
			return "", 0, false, nil
		}
		return "", 0, false, err
	}
	if len(raw) < 5 {
		return "", 0, false, nil
	}
	argc := int(binary.LittleEndian.Uint32(raw[:4]))
	if argc < 2 {
		return "", 0, false, nil
	}
	// Skip exec_path and NUL alignment padding; serve-shim always passes a non-empty binary path as argv[0].
	_, rest, found := bytes.Cut(raw[4:], []byte{0})
	if !found {
		return "", 0, false, nil
	}
	rest = bytes.TrimLeft(rest, "\x00")
	argv := make([]string, 0, argc)
	for range argc {
		arg, tail, okCut := bytes.Cut(rest, []byte{0})
		if !okCut {
			return "", 0, false, nil
		}
		argv = append(argv, string(arg))
		rest = tail
	}
	if len(argv) < 2 || argv[1] != "serve-worker" {
		return "", 0, false, nil
	}
	return stopRespawnTParseWorkerEnvEntries(bytes.Split(rest, []byte{0}))
}
