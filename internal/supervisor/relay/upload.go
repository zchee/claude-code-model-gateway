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

package relay

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"syscall"
	"time"
)

// copyBuffer is the size of the buffer one read of a request or response body fills.
const copyBuffer = 32 << 10

// readUpload reads the whole request body within BodyLimit (lib/commands.js:2297-2323). It reports false when the
// request must not be delivered; it has then answered whatever the client is owed: the fixed 400 for a read failure
// while the client is there, the 413 for an oversized upload, or nothing for a departed client.
func readUpload(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	ctx := r.Context()
	var body []byte
	var over bool
	var err error
	if r.ContentLength > BodyLimit {
		// The declared length already exceeds the bound, so the bytes are counted, not kept. The refusal still waits
		// for the byte past the bound, as the source does, so that the grace starts at the same moment.
		var n int64
		n, err = io.Copy(io.Discard, io.LimitReader(r.Body, BodyLimit+1))
		over = n > BodyLimit
		if err == nil && !over {
			// The body ended before its declared length without saying so; it is incomplete either way.
			err = io.ErrUnexpectedEOF
		}
	} else {
		body, err = readBounded(r.Body, r.ContentLength)
		over = len(body) > BodyLimit
		if err == nil && int64(len(body)) < r.ContentLength {
			// A body that ends before its declared length is an early end, whichever reader supplied it.
			err = io.ErrUnexpectedEOF
		}
	}
	switch {
	case err != nil:
		if !departed(ctx, err) {
			writeUnreadable(ctx, w)
		}
		return nil, false
	case over:
		if ctx.Err() == nil {
			refuseOversize(w, r)
		}
		return nil, false
	}
	return body, true
}

// readBounded reads body to its end or to one byte past BodyLimit. The initial allocation is capped at
// min(ceiling, 64<<10), and the buffer grows with the bytes that actually arrive, never past the declared
// length plus the byte that shows the end or BodyLimit plus the byte that shows an excess, so an
// arbitrary advertised length cannot force an unbounded preallocation.
func readBounded(body io.Reader, length int64) ([]byte, error) {
	ceiling := int64(BodyLimit + 1)
	if length >= 0 && length < BodyLimit {
		ceiling = length + 1
	}
	buf := make([]byte, 0, min(ceiling, 64<<10))
	limited := io.LimitReader(body, BodyLimit+1)
	for {
		if len(buf) == cap(buf) {
			if int64(len(buf)) > BodyLimit {
				// The byte past the bound has arrived; the caller refuses the upload.
				return buf, nil
			}
			// A body longer than it declared still reaches the bound: past the ceiling the buffer doubles as usual.
			grown := max(int64(2*cap(buf)), 512)
			if int64(cap(buf)) < ceiling {
				grown = min(grown, ceiling)
			}
			buf = append(make([]byte, 0, min(grown, BodyLimit+1)), buf...)
		}
		n, err := limited.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if errors.Is(err, io.EOF) {
			return buf, nil
		}
		if err != nil {
			return buf, err
		}
	}
}

// departed reports whether a body read failed because the client went away rather than because its upload is
// unreadable: the request context has ended, or the read ended in a reset, an early end, a cancellation or a closed
// connection, the Go forms of the source's ECONNRESET, ERR_STREAM_PREMATURE_CLOSE and ABORT_ERR
// (lib/commands.js:2316-2321). A broken pipe, and the EPROTOTYPE that macOS reports for a socket torn down under an
// operation, are the same departure seen from a connection's other direction.
func departed(ctx context.Context, err error) bool {
	return ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.EPROTOTYPE) ||
		errors.Is(err, net.ErrClosed)
}

// writeUnreadable answers an upload that could not be read while its client is there, without the failure's own text
// (lib/commands.js:2273-2283).
func writeUnreadable(ctx context.Context, w http.ResponseWriter) {
	h := w.Header()
	h.Set("Connection", "close")
	h.Set("X-Should-Retry", "false")
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(unreadableBody)))
	w.WriteHeader(http.StatusBadRequest)
	// A client that left while the head was committed gets nothing further.
	abortIfDeparted(ctx)
	_, _ = io.WriteString(w, unreadableBody)
}

// refuseOversize answers an upload above BodyLimit (lib/commands.js:2285-2295). The 413 head is flushed at once, and
// the upload is then read on until it ends, so that the client can read the answer instead of a reset, but for no
// longer than OversizeGrace: an upload that ends within the grace finishes the 413 normally, and one that is still
// running when it ends breaks the connection by http.ErrAbortHandler, without any linger of its own.
//
// The grace is one absolute deadline, taken at the overflow, when the byte past the bound has been read, and before
// the head is written, as the source arms its timer before it writes the head. It bounds the writing and flushing of
// the head (flushBy) and then the drain, as a read deadline on the client connection set through
// http.ResponseController, so that a client that does not read cannot shift the grace or hold the drain past it. A
// flush operation that fails, by the deadline, by a deadline that cannot be set or removed, or because the response
// cannot flush at all, breaks the connection at once: nothing is read and nothing is reported after it. The drain
// reads in this goroutine, so no read of the body is in progress once the handler ends: the public listener forbids
// reading the body after that. A response that cannot carry a read deadline gets the flushed 413 and the abort at
// once, since its drain could neither be bounded nor be joined. A drain that reaches the body's framed end is reported
// to the response (drainEnded), so that the connection is closed without lingering.
func refuseOversize(w http.ResponseWriter, r *http.Request) {
	deadline := time.Now().Add(OversizeGrace)
	h := w.Header()
	h.Set("Connection", "close")
	h.Set("Content-Length", "0")
	h.Set("X-Should-Retry", "false")
	rc := http.NewResponseController(w)
	if err := flushBy(w, deadline, func() error {
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		return flushOutermost(w)
	}); err != nil {
		// The flush operation failed, whether or not the head reached the client; the upload is not read for it.
		panic(http.ErrAbortHandler)
	}
	if err := rc.SetReadDeadline(deadline); err != nil {
		panic(http.ErrAbortHandler)
	}
	buf := make([]byte, copyBuffer)
	for {
		_, err := r.Body.Read(buf)
		if errors.Is(err, io.EOF) {
			// The grace no longer applies once the upload has ended; a deadline left armed would cut what the
			// listener still does on this connection.
			_ = rc.SetReadDeadline(time.Time{})
			drainEnded(w)
			return
		}
		if err != nil {
			panic(http.ErrAbortHandler)
		}
	}
}

// errNoFlush is the failure of a flush operation on a response that has no flush method at all.
var errNoFlush = errors.New("model-gateway: the response cannot flush")

// flushBy runs op, which writes the response head through w and flushes it, with the socket writes op causes bounded
// by deadline. A writer in w's chain that offers a bounded operation (the public listener's response) runs op under
// its own bound, which covers every write of its connection while op runs. Otherwise a write deadline setter is looked
// for by its method, as http.ResponseController looks for it: one that is found must accept the deadline, and any
// error it returns, http.ErrNotSupported included, is returned without running op; the deadline it installed is
// removed once op has ended, also when op panics, and a failure to remove it is returned when op succeeded. A chain
// without any setter runs op unbounded.
func flushBy(w http.ResponseWriter, deadline time.Time, op func() error) (err error) {
	if b, ok := capability[interface {
		FlushBy(time.Time, func() error) error
	}](w); ok {
		return b.FlushBy(deadline, op)
	}
	setter, ok := capability[interface{ SetWriteDeadline(time.Time) error }](w)
	if !ok {
		return op()
	}
	if serr := setter.SetWriteDeadline(deadline); serr != nil {
		return serr
	}
	// The removal is deferred, so that op's panic, which a recovering middleware may outlive, leaves no bound behind
	// either; op's error or panic stands, and the removal's error is returned only when op succeeded.
	defer func() {
		if cerr := setter.SetWriteDeadline(time.Time{}); err == nil {
			err = cerr
		}
	}()
	return op()
}

// capability returns the outermost writer of w's chain, w included, that implements T, following Unwrap as
// http.ResponseController does, and false when none does.
func capability[T any](w http.ResponseWriter) (T, bool) {
	for {
		if t, ok := w.(T); ok {
			return t, true
		}
		inner, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			var none T
			return none, false
		}
		w = inner.Unwrap()
	}
}

// flushOutermost flushes the outermost writer of w's chain that can flush, as http.ResponseController's Flush does, and
// returns its error; a chain in which no writer can flush returns errNoFlush, so that no flush is taken for done.
func flushOutermost(w http.ResponseWriter) error {
	for {
		switch t := w.(type) {
		case interface{ FlushError() error }:
			return t.FlushError()
		case http.Flusher:
			t.Flush()
			return nil
		case interface{ Unwrap() http.ResponseWriter }:
			w = t.Unwrap()
		default:
			return errNoFlush
		}
	}
}

// drainEnded tells the response, or a response it wraps, that the refused upload was read to its framed end within the
// grace, as http.ResponseController finds the capabilities it uses; a response without the capability is told nothing.
// The request's own bytes have then all been read, and no further teardown read is started for bytes the client sent
// after them; the departure watch's existing peek may already hold one of them.
func drainEnded(w http.ResponseWriter) {
	for {
		switch t := w.(type) {
		case interface{ OversizeDrainEnded() }:
			t.OversizeDrainEnded()
			return
		case interface{ Unwrap() http.ResponseWriter }:
			w = t.Unwrap()
		default:
			return
		}
	}
}
