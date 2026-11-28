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

//go:build unix

package selfinstall

import (
	"encoding/binary"
	json "encoding/json/v2"
	"fmt"
	"os"
	"runtime"
	"strings"
	"syscall"
	"testing"

	"github.com/zchee/claude-code-model-gateway/internal/venue"
)

// TestMain runs the guard first, as every test binary and helper of this repository does, and then decides between
// the suite and image mode. It fails closed: a process that cannot read its own image exits 8 and never reaches
// m.Run. A process whose image ends in the native-image magic, whatever its arguments, or one started without any
// -test. argument, is a native fixture image run by the installer under test, or this binary staged by a wrong
// installer; image mode can only exit.
//
// What remains is a copy whose magic is damaged and that is started with a -test. argument. The installer under test
// starts an image with the sole argument version, and in this package only the test's own launcher passes a -test.
// argument: gatewaytest's HelperCommand, which starts the original test binary (os.Executable), never a copy. Such a
// copy can therefore come only from this package's own test code, which starts none.
func TestMain(m *testing.M) {
	venue.Require()
	magic, err := sinsTHasNativeMagic()
	if err != nil {
		os.Exit(8)
	}
	if magic || !sinsTInvokedAsTest(os.Args[1:]) {
		os.Exit(sinsTImageMode())
	}
	os.Exit(m.Run())
}

func sinsTInvokedAsTest(args []string) bool {
	for _, arg := range args {
		if strings.HasPrefix(arg, "-test.") {
			return true
		}
	}
	return false
}

// A native fixture image is a copy of this test binary followed by a JSON sinsTNativeSpec, its length as a
// big-endian uint64 and sinsTNativeMagic.
const sinsTNativeMagic = "sinsTimg"

// sinsTNativeSpec is fixed when the row creates the image: what it answers and the one file it may write.
type sinsTNativeSpec struct {
	Tag    string `json:"tag"`
	Stdout string `json:"stdout"`
	Log    string `json:"log"`
	Token  string `json:"token"`
}

// The supplied-environment variables shared by native and script images.
const (
	sinsTAmbient  = "SINST_AMBIENT_SENTINEL"
	sinsTTokenKey = "SINST_FIXTURE_TOKEN"
)

// sinsTImageMode is the whole behaviour of a native image. It writes nothing unless its record is well formed AND
// the run is authenticated: exactly the argument version and exactly the supplied environment (the record's token,
// no ambient sentinel). A malformed record exits 5; a refused run exits 3 or 4; both write nothing. An accepted run
// writes one line to the log its record names, then its answer, and exits 0. It starts no process.
func sinsTImageMode() int {
	spec, ok := sinsTReadTrailer()
	if !ok || spec.Log == "" || spec.Tag == "" || spec.Token == "" || strings.ContainsAny(spec.Tag, " \n") || len(spec.Stdout) >= sinsTImageOutputLimit {
		return 5
	}
	if status := sinsTNativeRefusal(spec); status != 0 {
		return status
	}
	log, err := os.OpenFile(spec.Log, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return 6
	}
	_, writeErr := log.WriteString(sinsTNativeReport(spec) + "\n")
	if err := log.Close(); writeErr != nil || err != nil {
		return 6
	}
	if _, err := os.Stdout.WriteString(spec.Stdout); err != nil {
		return 7
	}
	return 0
}

// sinsTImageOutputLimit bounds everything any fixture image writes to its stdout and stderr together. The smallest
// pipe capacity of the supported systems is 16 KiB on Darwin (64 KiB on Linux), and the bound is below it, so a write
// into a pipe that the installer never drains completes without a reader and cannot block; an image whose reader is
// gone ends by the broken pipe. The overflow image writes 8192 bytes, above the unit's 4096-byte limit and below
// this bound. Linux does not guarantee its 64 KiB, so every process row measures a pipe of its own before it builds
// images and stops on a smaller one; on Darwin 16 KiB is the documented minimum and is not probed.
const sinsTImageOutputLimit = 12 * 1024

// sinsTNativeRefusal returns the exit status of a run that is not authenticated, or 0. The environment token must be
// present, nonempty and equal to the record's token, which image mode has already required to be nonempty: an absent
// and a present-but-empty token both refuse.
func sinsTNativeRefusal(spec sinsTNativeSpec) int {
	if len(os.Args) != 2 || os.Args[1] != "version" {
		return 3
	}
	token, present := "", false
	for _, entry := range os.Environ() {
		if name, _, _ := strings.Cut(entry, "="); name == sinsTAmbient {
			return 4
		}
		if value, ok := strings.CutPrefix(entry, sinsTTokenKey+"="); ok {
			token, present = value, true
		}
	}
	if !present || token == "" || spec.Token == "" || token != spec.Token {
		return 4
	}
	return 0
}

// sinsTNativeReport is the log line of an accepted run: the device and inode of descriptor 3 and, on Linux, of the
// executing image.
func sinsTNativeReport(spec sinsTNativeSpec) string {
	fd3 := "none"
	var st syscall.Stat_t
	if err := syscall.Fstat(3, &st); err == nil {
		fd3 = fmt.Sprintf("%d:%d", uint64(st.Dev), uint64(st.Ino))
	}
	exe := "undecided"
	if runtime.GOOS == "linux" {
		exe = "none"
		if err := syscall.Stat("/proc/self/exe", &st); err == nil {
			exe = fmt.Sprintf("%d:%d", uint64(st.Dev), uint64(st.Ino))
		}
	}
	return spec.Tag + " native " + fd3 + " " + exe
}

// sinsTOpenSelf opens the executing image.
func sinsTOpenSelf() (*os.File, error) {
	name := "/proc/self/exe"
	if runtime.GOOS != "linux" {
		var err error
		if name, err = os.Executable(); err != nil {
			return nil, err
		}
	}
	return os.Open(name)
}

// sinsTHasNativeMagic reports whether the executing image ends in the native-image magic. Any failure to open or
// read the image is an error, on which TestMain exits rather than run the suite. A trailer whose payload is then
// unreadable or malformed still makes this an image: image mode exits 5 for it.
func sinsTHasNativeMagic() (bool, error) {
	image, err := sinsTOpenSelf()
	if err != nil {
		return false, err
	}
	defer func() { _ = image.Close() }()
	info, err := image.Stat()
	if err != nil {
		return false, err
	}
	if info.Size() < 16 {
		return false, nil
	}
	var footer [16]byte
	if _, err := image.ReadAt(footer[:], info.Size()-16); err != nil {
		return false, err
	}
	return string(footer[8:]) == sinsTNativeMagic, nil
}

// sinsTReadTrailer reads the spec from the end of the executing image.
func sinsTReadTrailer() (sinsTNativeSpec, bool) {
	var spec sinsTNativeSpec
	image, err := sinsTOpenSelf()
	if err != nil {
		return spec, false
	}
	defer func() { _ = image.Close() }()
	info, err := image.Stat()
	if err != nil || info.Size() < 16 {
		return spec, false
	}
	var footer [16]byte
	if _, err := image.ReadAt(footer[:], info.Size()-16); err != nil || string(footer[8:]) != sinsTNativeMagic {
		return spec, false
	}
	length := binary.BigEndian.Uint64(footer[:8])
	if length == 0 || length > 1<<16 || int64(length) > info.Size()-16 {
		return spec, false
	}
	payload := make([]byte, length)
	if _, err := image.ReadAt(payload, info.Size()-16-int64(length)); err != nil {
		return spec, false
	}
	if err := json.Unmarshal(payload, &spec); err != nil {
		return spec, false
	}
	return spec, true
}
