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

package selfinstall

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// sinsTWatchdogStatus is the exit status of an interrupted installation that was never terminated.
const sinsTWatchdogStatus = 43

func TestGatewayFixtureHelper(t *testing.T) {
	gatewaytest.DispatchHelper(t, map[string]gatewaytest.HelperFunc{"interrupted-install": sinsTInterruptedInstall, "home-lock-holder": cpeTHomeLockHolder, hlrTInheritorHelper: hlrTInheritorChild, hlrTTakerHelper: hlrTTakerChild, ilrTTakerHelper: ilrTTakerChild})
}

// sinsTInterruptedInstall runs the installation transaction of its arguments (home, source, version, barrier, token)
// and, at the named barrier, reports "reached <barrier> <pid>" on stdout and waits there to be killed. The images it
// runs are the row's signed native variant images; token is the one variable the row supplies to them.
func sinsTInterruptedInstall(t testing.TB, args []string) {
	if len(args) != 5 {
		t.Fatalf("interrupted-install arguments = %q", args)
	}
	home, source, version, barrier, token := args[0], args[1], args[2], args[3], args[4]
	opts := Options{
		Paths:      sinsTResolver(map[string]string{"HOME": home}),
		Executable: source,
		Version:    version,
		Environ:    []string{sinsTTokenKey + "=" + token},
	}
	transition := func(point string) error {
		if point != barrier {
			return nil
		}
		if _, err := fmt.Fprintf(os.Stdout, "reached %s %d\n", point, os.Getpid()); err != nil {
			os.Exit(sinsTWatchdogStatus + 1)
		}
		time.Sleep(20 * time.Second)
		os.Exit(sinsTWatchdogStatus)
		return nil
	}
	replaced, err := install(t.Context(), opts, transition, (*os.File).Sync)
	if _, err := fmt.Fprintf(os.Stdout, "returned %v %v\n", replaced, err); err != nil {
		t.Fatal(err)
	}
}
