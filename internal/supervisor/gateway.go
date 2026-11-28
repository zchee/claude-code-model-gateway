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

package supervisor

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/zchee/claude-code-model-gateway/internal/controlauth"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

const (
	// identityPath, stopPath and restartPath are the supervisor control operations served before the relay;
	// restartPath only while a Restart callback is set. They are compared with the raw request target before '?', so
	// an encoded or otherwise different spelling is ordinary traffic.
	identityPath = "/internal/identity"
	stopPath     = "/internal/stop"
	restartPath  = "/restart"
	// maxStopBody is the largest stop entity read, inclusive. The client sends {}; the bound also holds for a
	// chunked entity, whose length the head does not announce.
	maxStopBody = 4096
	// maxRestartBody is the largest restart entity accepted, inclusive, whether its length is announced or not. One
	// more byte is read when the length is not announced, to see that an entity exceeds it.
	maxRestartBody = 4096
	// controlTokenHeader names the control token field. controlauth keeps its own copy private and compares the
	// token itself; this copy only detects a token offered where none belongs.
	controlTokenHeader = "X-Model-Gateway-Control-Token"
	// stopAcknowledgment acknowledges that worker starts are inhibited; it does not confirm that any process exited.
	stopAcknowledgment = `{"ok":true,"stopping":true}`
	// restartAcknowledgment acknowledges that Restart accepted the request; it does not confirm that a worker started.
	restartAcknowledgment = `{"ok":true,"restarting":true}`
	// restartCandidateRefusal is the answer to a candidate Restart refused, byte for byte as the source writes it.
	restartCandidateRefusal = `{"ok":false,"reason":"restart requires this CLI or a non-older sibling in the same plugin cache"}`
	// controlBodyWait bounds the whole read of a control entity, a few kilobytes at most, as one absolute deadline,
	// so that a client that stalls inside the entity cannot hold a control route. The source sets no such bound
	// (its server's requestTimeout is 0, lib/commands.js:2869).
	controlBodyWait = 5 * time.Second
)

// Options supplies the bound public listener's relay, lifecycle actions and supervisor identity.
type Options struct {
	// PublicPort is the actual bound loopback TCP port.
	PublicPort int
	// Token is the validated control token of the supervisor's state root.
	Token string
	// Relay handles traffic not dispatched as a supervisor control operation.
	Relay http.Handler
	// Restart validates a candidate and requests a worker restart. When it is nil, /restart is ordinary traffic for
	// the relay.
	Restart func(context.Context, []byte) error
	// Stop synchronously inhibits worker starts and requests ordered shutdown without waiting for exit.
	Stop func()
	// StopAcknowledged, when set, is called once on every way out of the request whose call of Stop returned normally, after its answer was written or definitely failed.
	StopAcknowledged func()
	// StartupGeneration is the generation published in the supervisor's own instance record.
	StartupGeneration string
	// SignIdentity returns the supervisor proof for the given token, nonce and startup generation.
	SignIdentity func(token, nonce, generation string) (string, error)
}

// controlDispatcher answers the identity proof, the stop and, with a Restart callback, the restart on the public
// listener and hands every other request to the relay. Nothing it writes or returns names the token, a nonce or a proof outside the proof's own answer.
type controlDispatcher struct {
	o Options
	// host is the only Host a control request may carry: the numeric loopback address with the bound port. The
	// name localhost, accepted for ordinary traffic, is not an authenticated control Host.
	host string

	// stopMu serializes accepted stops, so that a concurrent repeat is acknowledged only after the first call of
	// Stop has returned. stopState records how that one call ended.
	stopMu    sync.Mutex
	stopState stopState
}

// stopState is the outcome of the dispatcher's one call of Stop.
type stopState int

const (
	// stopPending means Stop has not been called yet.
	stopPending stopState = iota
	// stopDone means Stop returned normally: worker starts are inhibited and shutdown has been requested.
	stopDone
	// stopFailed means Stop did not return normally. What it did before that is unknown, so it is never called
	// again and no later stop is acknowledged.
	stopFailed
)

// NewGateway constructs the dispatcher for an already bound supervisor listener.
//
// It refuses options that cannot serve: a port outside the TCP range, an invalid token, an empty or invalid UTF-8
// startup generation, and a missing relay, stop callback or signer. The startup generation is the one value ever
// signed; nothing the client sends chooses it. Restart is optional: when it is set, every request for /restart is
// handled by the dispatcher itself and never relayed. Restart is called only for a request whose head is admitted and
// whose entity was read completely within the bound; a refused head or entity is answered without it, and a client
// that departed during the read gets no answer at all. When Restart is nil, /restart goes to the relay like any
// other path. Errors never repeat the token.
func NewGateway(o Options) (http.Handler, error) {
	switch {
	case o.PublicPort <= 0 || o.PublicPort > 65535:
		return nil, errors.New("model-gateway: the supervisor gateway needs its bound public port")
	case !validToken(o.Token):
		return nil, errors.New("model-gateway: the supervisor gateway needs a valid local control token")
	case o.StartupGeneration == "" || !utf8.ValidString(o.StartupGeneration):
		return nil, errors.New("model-gateway: the supervisor gateway needs its startup generation")
	case o.Relay == nil:
		return nil, errors.New("model-gateway: the supervisor gateway needs a relay for ordinary traffic")
	case o.Stop == nil:
		return nil, errors.New("model-gateway: the supervisor gateway needs a stop action")
	case o.SignIdentity == nil:
		return nil, errors.New("model-gateway: the supervisor gateway needs an identity signer")
	}
	return &controlDispatcher{o: o, host: "127.0.0.1:" + strconv.Itoa(o.PublicPort)}, nil
}

// ServeHTTP dispatches on the raw path alone: a request for a control path is answered here whatever its method, and
// is never relayed; the restart path is a control path only while a Restart callback is set. Every other request goes
// to the relay unchanged. The path is taken from the request target exactly as received (RequestURI) and never
// rebuilt from the parsed URL, so a request supplied without a received target is ordinary traffic.
func (d *controlDispatcher) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	pathOnly, _, _ := strings.Cut(r.RequestURI, "?")
	switch pathOnly {
	case identityPath:
		d.serveIdentity(w, r)
	case stopPath:
		d.serveStop(w, r)
	case restartPath:
		if d.o.Restart == nil {
			// Without a callback the relay's own handler answers the restart from its head.
			d.o.Relay.ServeHTTP(w, r)
			return
		}
		d.serveRestart(w, r)
	default:
		d.o.Relay.ServeHTTP(w, r)
	}
}

// serveIdentity answers a challenge with the keyed proof over the nonce and this supervisor's startup generation.
// A wrong method or Host, any Origin and any offered control token are refused with an empty 403 before the
// challenge is judged; an absent, repeated or malformed challenge and a nonempty entity get an empty 400; a signer
// failure gets an empty 500, never a partial proof. The signer is called only for an accepted challenge. A chunked
// entity is read under the control read deadline (boundedEntityRead), whose clear is attempted before the signer is
// called.
func (d *controlDispatcher) serveIdentity(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || !controlauth.LocalRequestAllowed(r, []string{d.host}) || hasField(r.Header, controlTokenHeader) {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	nonce, ok := singleField(r.Header, controlauth.IdentityNonceHeader)
	if !ok || !validNonce(nonce) {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	empty, ok := emptyEntity(w, r)
	if !ok {
		return
	}
	if !empty {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	proof, err := d.o.SignIdentity(d.o.Token, nonce, d.o.StartupGeneration)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	body, err := json.Marshal(struct {
		Generation string `json:"generation"`
		Proof      string `json:"proof"`
	}{d.o.StartupGeneration, proof})
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	writeControlJSON(w, http.StatusOK, body)
}

// serveRestart hands an admitted restart entity to Restart once and answers with Restart's decision. The head is
// judged first, by publicRequestAdmitted, the same Host, Origin and token decision the lease handler makes for its
// lifecycle paths: only a POST from the numeric loopback Host with the bound port, without Origin, with exactly the
// JSON content type and this root's token is admitted, and a refusal is an empty 403 written before any body byte is
// read. An admitted restart that announces more than maxRestartBody bytes is an empty 413 at once, also before any
// body byte is read and so without a 100 Continue.
//
// Otherwise the entity, chunked or not, is read into one fixed buffer of maxRestartBody+1 bytes under the control read
// deadline (boundedEntityRead). The bytes a read returns are counted before the error that came with them is judged:
// a filled buffer is an empty 413 whatever that error was. Then only the bare io.EOF ends the entity; any other error,
// a read the deadline ended included, is an empty 400, unless it shows that the client departed, which gets no answer
// and no call of Restart.
//
// A complete entity is handed to Restart unjudged, exactly once per request; Restart may keep the slice. Restart's
// context is the request's without its cancellation, so a client that goes away once its entity is complete does not
// veto the restart; a callback that must give up on a stop brings its own context for it. Restart's error decides the
// answer by errors.Is: nil is a 202 with restartAcknowledgment; ErrRestartStopping is an empty 503, and it is matched
// first, so an error that also matches workerproc.ErrCandidate is still a 503, because once the stop has won no
// candidate is accepted; workerproc.ErrCandidate is a 400 with restartCandidateRefusal; any other error is an empty
// 500.
func (d *controlDispatcher) serveRestart(w http.ResponseWriter, r *http.Request) {
	if !publicRequestAdmitted(r, d.o.PublicPort, d.o.Token, true) {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	if r.ContentLength > maxRestartBody {
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		return
	}
	var buf [maxRestartBody + 1]byte
	var n int
	var err error
	if !boundedEntityRead(w, func() { n, err = readControlBody(r.Body, buf[:]) }) {
		return
	}
	switch {
	case n > maxRestartBody:
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		return
	case err != nil && err != io.EOF: //nolint:errorlint // Only the bare io.EOF is a graceful end; one that wraps or joins it is a failure.
		if !clientDeparted(r.Context(), err) {
			w.WriteHeader(http.StatusBadRequest)
		}
		return
	}
	err = d.o.Restart(context.WithoutCancel(r.Context()), buf[:n])
	switch {
	case err == nil:
		writeControlJSON(w, http.StatusAccepted, []byte(restartAcknowledgment))
	case errors.Is(err, ErrRestartStopping):
		w.WriteHeader(http.StatusServiceUnavailable)
	case errors.Is(err, workerproc.ErrCandidate):
		writeControlJSON(w, http.StatusBadRequest, []byte(restartCandidateRefusal))
	default:
		w.WriteHeader(http.StatusInternalServerError)
	}
}

// serveStop inhibits worker starts and acknowledges it. The request is authenticated from its head alone, by
// controlauth's constant-time token comparison with the bound port; a refusal is an empty 403 written before the
// entity is read, so an unauthenticated client cannot make the supervisor read its body. An authenticated stop that
// announces more than maxStopBody bytes is an empty 413 at once, before any body byte is read and so without a
// 100 Continue. Otherwise the entity, chunked or not, is read into one fixed buffer of maxStopBody+1 bytes under the
// control read deadline, which boundedEntityRead arms and then tries to clear: a response without a setter is read
// without a bound, and one whose setter refuses the deadline gets an empty 400 with Connection: close, no read and no
// stop. Filling the buffer is an empty 413; an entity that cannot be read, one that stalls
// past the deadline included, gets an empty 400 unless its client departed, which gets nothing; anything other than one
// empty JSON object is an empty 400. If Stop failed on an earlier request, the answer is an empty 500. The request whose
// call of Stop returned normally gets a bounded answer and, on every way out after that call, StopAcknowledged; a
// repeated stop is answered without either.
func (d *controlDispatcher) serveStop(w http.ResponseWriter, r *http.Request) {
	if !controlauth.Authenticated(r, d.o.Token, []int{d.o.PublicPort}, false) {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	if r.ContentLength > maxStopBody {
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		return
	}
	var buf [maxStopBody + 1]byte
	var n int
	var err error
	if !boundedEntityRead(w, func() { n, err = readControlBody(r.Body, buf[:]) }) {
		return
	}
	switch {
	case n > maxStopBody:
		// The bytes read decide before the error that came with them: the entity is too large either way.
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		return
	case err != nil && err != io.EOF: //nolint:errorlint // Only the bare io.EOF is a graceful end; one that wraps or joins it is a failure.
		if !clientDeparted(r.Context(), err) {
			w.WriteHeader(http.StatusBadRequest)
		}
		return
	case !emptyJSONObject(buf[:n]):
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	made, ok := d.stop()
	if !ok {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	if !made {
		writeControlJSON(w, http.StatusAccepted, []byte(stopAcknowledgment))
		return
	}
	if d.o.StopAcknowledged != nil {
		defer d.o.StopAcknowledged()
	}
	answerWinningStop(w)
}

// answerWinningStop writes the acknowledgment of the request that made the one call of Stop, bounded on the server's own connection.
//
// One absolute write deadline is armed before any byte of the answer; a deadline that cannot be armed fails the
// response, which then closes its connection without writing anything. The complete answer is written and flushed
// under that deadline, which is then cleared, so that the connection stays reusable; a failed write, flush or clear
// ends the connection.
func answerWinningStop(w http.ResponseWriter) {
	r, ok := w.(*response)
	if !ok {
		// A writer that is not the server's own, a direct test's, has no connection to bound.
		writeControlJSON(w, http.StatusAccepted, []byte(stopAcknowledgment))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		return
	}
	if !r.bindWrites(time.Now().Add(closingWriteTimeout)) {
		return
	}
	writeControlJSON(w, http.StatusAccepted, []byte(stopAcknowledgment))
	r.Flush()
	r.releaseWrites()
}

// readDeadlineSetter finds the read deadline setter of w, or of a writer it wraps, as http.ResponseController looks for
// it; false means the writer has no such capability.
func readDeadlineSetter(w http.ResponseWriter) (interface{ SetReadDeadline(time.Time) error }, bool) {
	for {
		switch t := w.(type) {
		case interface{ SetReadDeadline(time.Time) error }:
			return t, true
		case interface{ Unwrap() http.ResponseWriter }:
			w = t.Unwrap()
		default:
			return nil, false
		}
	}
}

// readControlBody reads a control entity into buf until buf is full or a read returns an error, and returns the number
// of bytes read, those of the failing read included, with that error exactly as the body returned it (io.EOF at a
// normal end, nil when buf filled). The caller judges it: only the bare io.EOF is a graceful end. No read asks for a
// byte past the end of buf, so at most len(buf) bytes are ever taken from the body.
func readControlBody(body io.Reader, buf []byte) (int, error) {
	if body == nil {
		return 0, nil
	}
	n := 0
	for n < len(buf) {
		m, err := body.Read(buf[n:])
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

// stop calls Stop at most once for the life of the dispatcher and reports whether this request made that call and whether it returned normally.
// Concurrent and later accepted stops wait for that call instead of repeating the shutdown request, so every
// acknowledgment follows the inhibition. A Stop that does not return normally (it panics) is recorded as failed by a
// deferred assignment before the panic leaves the dispatcher; the panic then propagates to the server unchanged. That
// Stop may already have set the inhibition or requested shutdown, so it is never called again, and every later
// accepted stop is answered with an empty 500 instead of an acknowledgment.
func (d *controlDispatcher) stop() (made, ok bool) {
	d.stopMu.Lock()
	defer d.stopMu.Unlock()
	if d.stopState != stopPending {
		return false, d.stopState == stopDone
	}
	returned := false
	defer func() {
		if !returned {
			d.stopState = stopFailed
		}
	}()
	d.o.Stop()
	returned = true
	d.stopState = stopDone
	return true, true
}

// writeControlJSON writes a complete, self-delimited control answer that no cache may keep.
func writeControlJSON(w http.ResponseWriter, status int, body []byte) {
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Cache-Control", "no-store")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// emptyEntity reports whether the request carries no entity. An announced length, or a request without a body, is
// judged from the head alone: ok is true and nothing is read and no read deadline is armed. A chunked entity is read
// until its first byte or its end under the control read deadline (boundedEntityRead), so that an empty one ends
// before the answer and the connection can carry the next request. ok is false only for a chunked entity that was
// not read, because the writer's setter refused the deadline, or whose read failed; the refusal and a read failure
// other than the client's departure have already been answered with an empty 400, and a departure gets no answer.
func emptyEntity(w http.ResponseWriter, r *http.Request) (empty, ok bool) {
	switch {
	case r.ContentLength > 0:
		return false, true
	case r.ContentLength == 0 || r.Body == nil:
		return true, true
	}
	var data []byte
	var err error
	if !boundedEntityRead(w, func() { data, err = io.ReadAll(io.LimitReader(r.Body, 1)) }) {
		return false, false
	}
	if err != nil {
		if !clientDeparted(r.Context(), err) {
			w.WriteHeader(http.StatusBadRequest)
		}
		return false, false
	}
	return len(data) == 0, true
}

// boundedEntityRead runs read, the dispatcher's own read of an admitted control entity, under one absolute read
// deadline. Every decision that needs no read is made before it is called. Immediately before read it arms the
// deadline at time.Now().Add(controlBodyWait) through the first setter readDeadlineSetter finds, the writer's own
// before any writer it unwraps to, as http.ResponseController looks for it, and it does not renew the deadline while
// read runs: the deadline holds over chunk framing and trailers, and the public listener keeps the earlier of it and
// a trailer section's own limit. When read ends, whatever its outcome, a panic included, a clear with the zero time is
// attempted through the same setter, so the caller signs, calls back and writes its head only after that attempt.
//
// A writer with no setter at all, as a direct test writer, is read without a bound. A present setter that returns any
// error, http.ErrNotSupported included, is never taken for an absent one and is not tried again: the entity is not
// read, an empty 400 with Connection: close is written and false is returned. A clear whose setter reports an error
// sets Connection: close in the header, so that any answer the caller writes ends the connection; a caller whose
// client departed writes none and has no effect. Only an error the setter returns is seen here: on the public
// listener the setter reports nothing once the body has reached its framed end, because the listener removes the
// deadline itself there, and a removal the connection refuses at that point marks the connection, whose answer then
// says Connection: close and which carries no further request. A read the deadline ends fails with a timeout that
// callers answer with an empty 400; the public listener sends that answer with Connection: close and dispatches no
// further request on the connection, because the entity was not read to its end. A refused arm's 400 closes the
// connection too, and the listener's closing linger reads nothing when the connection refuses its own deadline.
func boundedEntityRead(w http.ResponseWriter, read func()) bool {
	setter, ok := readDeadlineSetter(w)
	if !ok {
		read()
		return true
	}
	if err := setter.SetReadDeadline(time.Now().Add(controlBodyWait)); err != nil {
		w.Header().Set("Connection", "close")
		w.WriteHeader(http.StatusBadRequest)
		return false
	}
	defer func() {
		if err := setter.SetReadDeadline(time.Time{}); err != nil {
			w.Header().Set("Connection", "close")
		}
	}()
	read()
	return true
}

// hasField reports whether any field of the given name is present, even with an empty value. The name is compared
// without regard to case, because a header that was not built by a parser need not be canonical.
func hasField(header http.Header, name string) bool {
	for key := range header {
		if strings.EqualFold(key, name) {
			return true
		}
	}
	return false
}

// singleField returns the value of the given field when the header holds exactly one occurrence of it, counted
// across every spelling of the name.
func singleField(header http.Header, name string) (string, bool) {
	var found []string
	for key, values := range header {
		if strings.EqualFold(key, name) {
			found = append(found, values...)
		}
	}
	if len(found) != 1 {
		return "", false
	}
	return found[0], true
}

// validNonce reports whether s is a canonical challenge: exactly the challenge's bytes spelled in lowercase
// hexadecimal. It is checked here, before the signer, so that a malformed challenge never reaches it.
func validNonce(s string) bool {
	if len(s) != 2*controlauth.IdentityNonceBytes {
		return false
	}
	for i := range len(s) {
		if b := s[i]; (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			return false
		}
	}
	return true
}

// emptyJSONObject reports whether data is exactly one empty JSON object, with JSON white space allowed around and
// inside it. A member, any other value or a trailing value is refused.
func emptyJSONObject(data []byte) bool {
	inner, ok := bytes.CutPrefix(bytes.Trim(data, jsonSpace), []byte("{"))
	if !ok {
		return false
	}
	inner, ok = bytes.CutSuffix(inner, []byte("}"))
	return ok && len(bytes.Trim(inner, jsonSpace)) == 0
}

// jsonSpace is the white space JSON allows between tokens (RFC 8259, section 2).
const jsonSpace = " \t\r\n"
