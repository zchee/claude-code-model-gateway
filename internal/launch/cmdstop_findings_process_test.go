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

//go:build process && (linux || darwin)

package launch_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// cmdStopFEndingError is a self-stop error whose examination ends the caller: the first errors.Is or errors.As call
// that reaches it runs end, so that the caller ends while the stop is deciding what the error is. It matches nothing
// itself; protocol, when set, is what it wraps.
type cmdStopFEndingError struct {
	protocol error
	once     sync.Once
	end      func()
}

func (e *cmdStopFEndingError) Error() string {
	if e.protocol != nil {
		return "planted exchange failure: " + e.protocol.Error()
	}
	return "planted exchange failure outside the protocol"
}

func (e *cmdStopFEndingError) Unwrap() error { return e.protocol }

func (e *cmdStopFEndingError) Is(error) bool {
	e.once.Do(e.end)
	return false
}

func (e *cmdStopFEndingError) As(any) bool {
	e.once.Do(e.end)
	return false
}

// cmdStopFEndingWriter is an Output stream whose first write ends the caller and then takes the bytes.
type cmdStopFEndingWriter struct {
	mu   sync.Mutex
	once sync.Once
	end  func()
}

func (e *cmdStopFEndingWriter) Write(p []byte) (int, error) {
	e.once.Do(e.end)
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(p), nil
}

// beginWith starts one call of Stop on the world's Gateway as edit changes it, in its own goroutine, under a context
// derived from ctx. A panic is kept as the result, and the call is registered so that the row's end waits for it, as
// the world's own calls are.
func (w *cmdStopTWorld) beginWith(ctx context.Context, edit func(g *launch.Gateway)) *cmdStopTCallHandle {
	ctx, cancel := context.WithCancel(ctx)
	c := &cmdStopTCallHandle{finished: make(chan struct{}), cancel: cancel}
	g := w.gateway()
	edit(&g)
	w.mu.Lock()
	w.pending = append(w.pending, c.finished)
	w.mu.Unlock()
	go func() {
		defer close(c.finished)
		defer cancel()
		defer func() {
			if p := recover(); p != nil {
				c.result.panicked = p
			}
			c.result.returned = time.Now()
		}()
		c.result.text, c.result.err = g.Stop(ctx)
	}()
	return c
}

// cmdStopFEnding returns a caller context and the action that ends it once, recording the time it did and firing the
// row's hook, so that a row that never reached its point reports itself inconclusive.
func cmdStopFEnding(t *testing.T, w *cmdStopTWorld, point string) (ctx context.Context, end func(), endedAt func() time.Time) {
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	h := w.hook(point)
	var mu sync.Mutex
	var at time.Time
	end = func() {
		mu.Lock()
		at = time.Now()
		mu.Unlock()
		cancel()
		w.fire(h, "")
	}
	endedAt = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return at
	}
	return ctx, end, endedAt
}

func TestStopCallerAfterSlowStep(t *testing.T) {
	cmdStopTRunRows(t, map[string]cmdStopTRow{
		// Catches a stop that looks at its caller before it examines a self-stop error outside the protocol and,
		// when the examination ends the caller, returns the exchange's error instead of the caller's own.
		"error: a caller that ends while a self-stop error outside the protocol is examined gets its own error": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.unidentifiedHolder()
			w.token()
			ctx, end, _ := cmdStopFEnding(t, w, "end the caller while the exchange error is examined")
			planted := &cmdStopFEndingError{end: end}
			res := w.beginWith(ctx, func(g *launch.Gateway) {
				g.StopSelf = func(context.Context, uint16, string) (int, error) { return 0, planted }
			}).wait(cmdStopTWatchdog)
			w.requireReturned(res)
			w.check(res, cmdStopTWant{errMatch: cmdStopTCallerError})
		}},
		// Catches a stop that, when the examination of an unacknowledged self-stop ends the caller, drops the proof
		// the exchange already gave and reports the caller's end or the exchange's error instead of the fixed line, or
		// that goes on observing the bound port after the caller ended.
		"error: a caller that ends while an unacknowledged self-stop is examined still gets the unconfirmed report": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.unidentifiedHolder()
			w.token()
			ctx, end, endedAt := cmdStopFEnding(t, w, "end the caller while the unacknowledged stop is examined")
			planted := &cmdStopFEndingError{protocol: ownership.ErrStopUnacknowledged, end: end}
			res := w.beginWith(ctx, func(g *launch.Gateway) {
				g.StopSelf = func(context.Context, uint16, string) (int, error) { return cmdStopTHolderPID, planted }
			}).wait(cmdStopTWatchdog)
			w.requireReturned(res)
			w.check(res, cmdStopTWant{text: cmdStopTUnconfirmed, errMatch: cmdStopTNilOrCallerError})
			if at := endedAt(); !at.IsZero() {
				if took := res.returned.Sub(at); took > cmdStopTCutoff {
					t.Errorf("Stop returned %v after its caller ended with the port still bound, want at most %v", took, cmdStopTCutoff)
				}
			}
		}},
		// Catches a stop whose refusal write ends the caller and that still returns the refusal, or journals it
		// afterwards, instead of returning the caller's own error.
		"error: a caller that ends while the refusal is written gets its own error and no journal entry": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.host.hold(w.port, procinfo.Listener{State: procinfo.ListenerUnresolved})
			ctx, end, _ := cmdStopFEnding(t, w, "end the caller in the refusal's write")
			res := w.beginWith(ctx, func(g *launch.Gateway) {
				g.Output = &cmdStopFEndingWriter{end: end}
			}).wait(cmdStopTWatchdog)
			w.requireReturned(res)
			w.check(res, cmdStopTWant{errMatch: cmdStopTCallerError})
		}},
	})
}

func TestStopRefusalIsOneLine(t *testing.T) {
	cmdStopTRunRows(t, map[string]cmdStopTRow{
		// Catches a stop that writes or returns a foreign holder's refusal with the line end its install root holds,
		// so that the refusal spans lines, or that writes another text to Output than the one it returns, which the
		// command prints on its error stream.
		"error: a foreign refusal whose root holds a line end is one line, the same on Output and in the result": {run: func(t *testing.T, w *cmdStopTWorld) {
			cmdStopFRefusalFolded(t, w, "\n", "\n")
		}},
		// Catches a lone carriage return left in the refusal, or folded otherwise than a line feed is.
		"error: a foreign refusal whose root holds a lone carriage return is one line, folded as a line feed is": {run: func(t *testing.T, w *cmdStopTWorld) {
			cmdStopFRefusalFolded(t, w, "\r", "\n")
		}},
		// Catches a carriage return and line feed pair folded as two breaks, or left in the refusal.
		"error: a foreign refusal whose root holds a CRLF folds it as one break, as a line feed is": {run: func(t *testing.T, w *cmdStopTWorld) {
			cmdStopFRefusalFolded(t, w, "\r\n", "\n")
		}},
	})
}

// cmdStopFRefusalFolded stops a foreign holder whose install root is three fragments joined by first and then by
// second, and checks the refusal: one line, the fixed head and tail around the root, the three fragments in order
// inside it, the two breaks spelled alike, and exactly that text on Output in the command's framing. How a break is
// spelled is not fixed; only that the two are the same, so that a break counts once whatever line end makes it.
func cmdStopFRefusalFolded(t *testing.T, w *cmdStopTWorld, first, second string) {
	t.Helper()
	const lead, middle, last = "/srv/foreign", "install", "pool/model-gateway"
	w.holder(cmdStopTHolderPID, "/usr/bin/node", lead+first+middle+second+last+"/bin/model-gateway.js", "serve-shim")
	res := w.run(t.Context(), cmdStopTWatchdog)
	w.requireReturned(res)
	head := fmt.Sprintf("refusing to stop PID %d on :%d; it belongs to a different install root (", cmdStopTHolderPID, w.port)
	tail := "), not " + cmdStopTThisRoot
	root, ok := strings.CutPrefix(res.text, head)
	if ok {
		root, ok = strings.CutSuffix(root, tail)
	}
	switch {
	case strings.ContainsAny(res.text, "\r\n"):
		t.Errorf("returned refusal %q spans lines, want one line", res.text)
	case !ok:
		t.Errorf("returned refusal %q, want %q, the root and %q", res.text, head, tail)
	default:
		rest, found := strings.CutPrefix(root, lead)
		var sep1, sep2 string
		if found {
			sep1, rest, found = strings.Cut(rest, middle)
		}
		if found {
			sep2, found = strings.CutSuffix(rest, last)
		}
		switch {
		case !found:
			t.Errorf("the refusal's root %q does not hold %q, %q and %q in that order and nothing else around them", root, lead, middle, last)
		case sep1 != sep2:
			t.Errorf("the refusal's root %q folds %q as %q and %q as %q, want both breaks folded alike", root, first, sep1, second, sep2)
		}
	}
	w.check(res, cmdStopTWant{text: res.text, output: "model-gateway: " + res.text + ".\n"})
}
