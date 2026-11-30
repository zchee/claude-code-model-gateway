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

// Package supervisor serves the public listener in front of the request worker.
package supervisor

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/controlauth"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/relay"
	"github.com/zchee/claude-code-model-gateway/internal/workerlink"
)

const (
	// shutdownGrace bounds how long a cancelled Serve waits for in-flight requests before closing their connections.
	shutdownGrace = 5 * time.Second
)

// PublicOptions supplies the production handler of the supervisor's public listener.
type PublicOptions struct {
	// PublicPort is the bound public port.
	PublicPort int
	// Workers gives connection leases to the current worker generation.
	Workers workerlink.Source
	// Token is the validated control token.
	Token string
	// Version is the supervisor version added to the worker's health document.
	Version string
	// SupervisorPID is the supervisor process identifier added to the worker's health document.
	SupervisorPID int
	// StartupGeneration is the supervisor's startup ID. An empty ID omits supervisorGeneration
	// from the health document, even when the worker supplied that member.
	StartupGeneration string
	// Lost receives one report for each request a worker took and never answered.
	Lost func(relay.Lost)
	// Wait pauses between delivery attempts and returns a non-context error once the supervisor stops.
	Wait func(context.Context, time.Duration) error
	// BeforeDrain decides, for the lease of an authenticated public drain, whether that lease's generation takes the drain.
	BeforeDrain func(workerlink.Lease) error
}

// NewPublic constructs the production handler for an already bound public port.
func NewPublic(o PublicOptions) (http.Handler, error) {
	if !validToken(o.Token) {
		return nil, errors.New("model-gateway: the supervisor needs a valid local control token before serving")
	}
	if o.PublicPort <= 0 || o.PublicPort > 65535 || o.Workers == nil {
		return nil, errors.New("model-gateway: the supervisor needs its public port and a worker lease source")
	}
	if o.Wait == nil {
		return nil, errors.New("model-gateway: the supervisor needs a wait between delivery attempts")
	}
	// Every lease the underlying source hands over passes through deliverySource first, so that the public listener
	// knows when an exchange is committed. The drain relay is built from these same options with only its worker
	// source replaced, so both relays add the same identity, the startup ID included, to the health document.
	options := relay.Options{
		Workers: deliverySource{workers: o.Workers}, Lost: o.Lost, Wait: halfCloseAware(o.Wait), Version: o.Version, SupervisorPID: o.SupervisorPID,
		StartupGeneration: o.StartupGeneration,
	}
	ordinary, err := relay.New(options)
	if err != nil {
		return nil, err
	}
	drain := ordinary
	if o.BeforeDrain != nil {
		// The hand-over is recorded before the pre-step retires the lease's generation, so that a half-close after the
		// retirement still lets the drain reach that generation; a refused pre-step closes the lease, which releases it.
		options.Workers = drainSource{workers: deliverySource{workers: o.Workers}, before: o.BeforeDrain}
		if drain, err = relay.New(options); err != nil {
			return nil, err
		}
	}
	return &leaseHandler{publicPort: o.PublicPort, token: o.Token, relay: ordinary, drain: drain}, nil
}

// leaseHandler answers the public routes and hands every other request to the relay; an authenticated drain goes to
// a relay whose leases first pass the drain's pre-step.
type leaseHandler struct {
	publicPort int
	token      string
	relay      http.Handler
	drain      http.Handler
}

func (h *leaseHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	pathOnly, ok := admitPublic(w, r, h.publicPort, h.token)
	if !ok {
		return
	}
	if pathOnly == "/drain" && r.Method == http.MethodPost {
		// One drain request reaches one generation at most: once a lease was handed over for it, the relay never asks
		// for another, so the drain is never delivered to a replacement.
		h.drain.ServeHTTP(w, r.WithContext(relay.OneGeneration(r.Context())))
		return
	}
	h.relay.ServeHTTP(w, r)
}

// drainSource gives the drain relay its leases: each lease the underlying source hands over passes before first; a
// lease it refuses is closed unused and the refusal is the attempt's result.
type drainSource struct {
	workers workerlink.Source
	before  func(workerlink.Lease) error
}

func (d drainSource) Acquire(ctx context.Context, exclude workerlink.Generation) (workerlink.Lease, error) {
	lease, err := d.workers.Acquire(ctx, exclude)
	if err != nil || lease == nil {
		return lease, err
	}
	// From here the lease, and the hand-over the listener reserved for it, belong to this call until it returns the
	// lease: a refusal or a panic of the pre-step, or anything else that ends the call early, closes it.
	transferred := false
	defer func() {
		if !transferred {
			_ = lease.Close()
		}
	}()
	if err := d.before(lease); err != nil {
		return nil, err
	}
	transferred = true
	return lease, nil
}

// errHalfClosed is the stop signal of the relay's wait after the client's half-close.
var errHalfClosed = errors.New("model-gateway: the client half-closed its connection; no further delivery attempt starts")

// halfCloseAware returns the relay's pause between two delivery attempts: wait, with the client's half-close of a
// request that Serve dispatched checked before and after it. The request's end is checked first and returns the
// context's error; a half-close found then returns errHalfClosed, the relay's stop signal, without waiting, or in place
// of wait's own result. The relay pauses only with no lease open, so a half-close during the pause also ends the
// request context, which ends a context-aware wait at once. After that stop the relay makes no further attempt and
// answers as when its attempts have run out: a request a worker took is reported lost, and the answer goes to output
// the listener drops. A request that Serve did not dispatch pauses with wait alone.
func halfCloseAware(wait func(context.Context, time.Duration) error) func(context.Context, time.Duration) error {
	return func(ctx context.Context, d time.Duration) error {
		dl := deliveryOf(ctx)
		if dl == nil {
			return wait(ctx, d)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if dl.fenced() {
			return errHalfClosed
		}
		err := wait(ctx, d)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if dl.fenced() {
			return errHalfClosed
		}
		return err
	}
}

func validToken(token string) bool {
	if len(token) != 64 {
		return false
	}
	for i := range len(token) {
		if b := token[i]; (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			return false
		}
	}
	return true
}

// requestTarget returns the request target as received, or, for a request supplied without one, the target of its
// parsed URL; a request with neither has the empty target, which names no route.
func requestTarget(r *http.Request) string {
	switch {
	case r.RequestURI != "":
		return r.RequestURI
	case r.URL == nil:
		return ""
	}
	return r.URL.RequestURI()
}

func refuse(w http.ResponseWriter) {
	w.WriteHeader(http.StatusForbidden)
}

// admitPublic answers what the public listener decides before relay: a request whose Host is not this listener's, an
// unauthenticated /restart or /drain, and /restart, which needs the worker process owner. It returns the request's
// path and whether the request goes on to the relay.
func admitPublic(w http.ResponseWriter, r *http.Request, publicPort int, token string) (string, bool) {
	pathOnly, _, _ := strings.Cut(requestTarget(r), "?")
	if !publicRequestAdmitted(r, publicPort, token, pathOnly == "/restart" || pathOnly == "/drain") {
		refuse(w)
		return "", false
	}
	if pathOnly == "/restart" {
		// Replacing the worker on request needs the worker process owner, which this handler does not hold.
		w.WriteHeader(http.StatusNotImplemented)
		return "", false
	}
	return pathOnly, true
}

// publicRequestAdmitted is the Host, Origin and token decision of the public listener, made from the request head
// alone, before any body byte is read. Every request needs this listener's Host, numeric or localhost with the bound
// port, and no Origin. A lifecycle request, /restart or /drain, must also be authenticated by controlauth: a POST
// from the numeric loopback Host with the bound port, without Origin, with exactly the JSON content type and this
// root's token. admitPublic and the dispatcher's restart route both decide through it.
func publicRequestAdmitted(r *http.Request, publicPort int, token string, lifecycle bool) bool {
	port := strconv.Itoa(publicPort)
	if !controlauth.LocalRequestAllowed(r, []string{"127.0.0.1:" + port, "localhost:" + port}) {
		return false
	}
	return !lifecycle || controlauth.Authenticated(r, token, []int{publicPort}, false)
}

// clientDeparted reports whether a body read failed because the client went away, as the source distinguishes it
// (lib/commands.js:2311-2323).
func clientDeparted(ctx context.Context, err error) bool {
	return ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, net.ErrClosed)
}

func utf16Units(s string) []uint16 {
	units := make([]uint16, 0, len(s))
	for _, r := range s {
		if r >= 0x10000 {
			r -= 0x10000
			units = append(units, uint16(0xD800+(r>>10)), uint16(0xDC00+(r&0x3FF)))
			continue
		}
		units = append(units, uint16(r))
	}
	return units
}

// FixtureShutdown consumes and closes the inherited fixture channel. Without a test guard it closes it unread.
// It reports whether the channel's first message is the fixture's shutdown message. Only the first message is
// decided, as the source listens for one message only (lib/commands.js:2900-2903): after any other first message the
// channel stays open and later messages are read and dropped until the channel ends or fails, so none of them stops
// the supervisor. A failure of the channel other than its end returns false with that error, also when it comes while
// the rest is drained after a first message that is not the shutdown message; a shutdown message that arrives
// together with a failure still returns true. The first message is read line by line through a buffered reader, so a
// channel that returns bufio.ErrBufferFull itself before that message is complete is read again, as for a line longer
// than the buffer; every other channel error, and any error after the first message, is returned as described.
func FixtureShutdown(channel io.ReadCloser, guarded bool) (bool, error) {
	defer func() { _ = channel.Close() }()
	if !guarded {
		return false, nil
	}
	reader := bufio.NewReader(channel)
	for {
		line, err := reader.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			if fixtureStop(line) {
				return true, nil
			}
			// The rest is drained through the reader itself, so an error it already holds is returned
			// and the channel is not read again after it. Peek(1) waits for input and never makes up
			// bufio.ErrBufferFull, so no error value of the channel is mistaken for the reader's
			// buffer state; it returns the channel's own errors, or io.ErrNoProgress when the channel
			// keeps returning neither data nor an error.
			for err == nil {
				if _, err = reader.Peek(1); err == nil {
					_, _ = reader.Discard(reader.Buffered())
				}
			}
		}
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
	}
}

// fixtureStop applies message?.type === 'fixture-shutdown' to one channel message (lib/commands.js:2900-2904).
func fixtureStop(line []byte) bool {
	message, err := jsonx.DecodeWire(line)
	if err != nil || message.Kind != '{' {
		return false
	}
	for _, m := range slices.Backward(message.Members) {
		if slices.Equal(m.Name, utf16Units("type")) {
			return m.Value.Kind == '"' && slices.Equal(m.Value.Text, utf16Units("fixture-shutdown"))
		}
	}
	return false
}
