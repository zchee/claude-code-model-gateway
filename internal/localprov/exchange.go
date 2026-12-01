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

package localprov

import (
	"bufio"
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	// maxResponseHead bounds the bytes read from a connection while a response's heads are read, the informational
	// ones included, as the standard transport bounds them.
	maxResponseHead = 10 << 20
	// exchangeBufferSize is the size of the read and the write buffer of one connection.
	exchangeBufferSize = 4 << 10
	// familyFallbackDelay is how long the first address family of a name may try alone before the other family
	// starts, as a zero net.Dialer waits.
	familyFallbackDelay = 300 * time.Millisecond
	// minAddressShare is the least time one address of a name may take before the next is tried, as a zero
	// net.Dialer allows.
	minAddressShare = 2 * time.Second
)

// expired is a deadline in the past: set on a connection, it makes every blocked and later read and write fail.
var expired = time.Unix(1, 0)

// probeExchange is the round tripper of one probe whose client has no transport of its own or names the
// process-wide default. It makes every exchange of the probe itself, redirect hops included: it dials, performs the
// TLS handshake of an https target, writes the request and reads the response, one HTTP/1.1 request per connection.
// It never consults the environment's proxy settings and never asks for or decodes a compressed body, as the source
// sends no Accept-Encoding and reads the bytes as sent: the probe's size bound counts the payload after the transfer
// framing (chunks, Content-Length) is removed, with no content decompression.
//
// A host whose name has a byte outside ASCII, and is not an address literal, is refused before any lookup, override
// call or dial: net/http writes the request's Host field in its ASCII form, while the dial would use the name as given,
// and the two could name different hosts. Any other host name is resolved by the platform's lookup
// (net.DefaultResolver) under the probe's context, as the standard dialer resolves it. Every dial after the lookup, and
// the dial of an address literal, names its address family ("tcp4" or "tcp6") and a numeric address, so the dialer
// looks up nothing and, after its own filtering by family, has one effective candidate (for "tcp6" net appends the IPv4
// 0.0.0.0 to a lone :: internally and then filters it away) and runs no race of its own; the only race is the probe's
// own, between the two families. An IPv4 address, an IPv4-mapped IPv6 one included, is dialled without a zone, since an
// IPv4 address with a zone is not numeric to net; an IPv6 address keeps its zone. As the standard dialer does, when the
// addresses are exactly one IPv6 unspecified address (::), the IPv4 0.0.0.0 on the same port is dialled as the other
// family; 0.0.0.0 alone is dialled as IPv4 only. On Windows, FreeBSD, OpenBSD and AIX, net rewrites the dial of an
// unspecified address to the loopback address of the dial's family, so there the primary dial of :: goes to the IPv6
// loopback (::1), where the standard dialer's "tcp" dial of :: goes to 127.0.0.1; on Linux and macOS net rewrites
// nothing, and the platform decides where a dial of an unspecified address goes. A dial override is called with "tcp"
// and the host and port of the request. Formatting the dial's address rewrites neither the request nor the TLS
// configuration's ServerName, which is the URL's host; what net/http writes as the Host field and what crypto/tls sends
// as the server name are theirs to decide.
//
// These network operations are each admitted by a check of the probe's end made immediately before they start: the
// start of each hop, the override call, the lookup, the start of each family's worker, each dial, the TLS handshake,
// the request's write and its flush, and, in get, the return of an answer already read. The check reads the probe's
// context, then the caller's context directly, since a caller's context of a type outside the standard library can have
// ended before the probe's context learns of it, then the probe's deadline by the clock, since the context's timer can
// fire later. None of them starts once the check finds the probe ended; an end that comes between a check and the call
// it admits is not excluded, and that call is then interrupted as below. The first end a check observes is recorded in
// the same step and is the probe's end from then on: every later check, and every error observed after it, gives that
// end unchanged, and it is named without any context being read again. A connection that arrives after the end is
// closed unused, nothing is written after a handshake that returns after it, and an end observed while net/http drains
// a redirect's body refuses the next hop. Work already admitted is interrupted through the probe's context alone; the
// watcher and the closing of connections can run after the end.
//
// What the probe owns ends before it returns: every dial it started has returned, every connection it opened is
// closed with the close completed, and its own goroutines have been joined: the watcher, and the worker of each
// address family, the 0.0.0.0 fallback of :: included. Every connection gets the probe's deadline before its first
// read or write, and when the probe's context ends, at its deadline or at the caller's earlier end, the watcher sets
// an expired deadline on every connection, so that no socket read or write, and no handshake I/O, outlasts the
// probe.
//
// What it does not own, and accepts:
//   - the platform's lookup work: the lookup returns when the probe's context ends, but net runs it on a goroutine
//     of its own, under a context without the probe's deadline, that the probe does not join. When the probe's end
//     comes first, net cancels that context unless another LookupIPAddr of the same name in the process shares the
//     lookup, in which case it runs on for that caller (net keys these lookups apart from a standard dial's).
//     Either way the work already under way finishes by itself: a system resolver call (getaddrinfo) when it
//     returns, the Go resolver's DNS query in flight at its own per-query timeout, holding its DNS socket until
//     then. That work holds no HTTP or TLS connection of the probe.
//   - the platform's trust evaluation: on macOS and on Windows the certificate chain is verified by a system call,
//     synchronously inside the handshake, that takes no deadline, so a handshake can stay blocked there past the
//     probe's deadline; the probe then returns late, and the handshake is not moved to another goroutine to hide
//     that.
//   - two library residuals: on Unix, net's callback that interrupts a cancelled connect can still be finishing (it
//     sets one deadline on the socket net is abandoning) after the dial returned; and with a caller context of a type
//     outside the standard library, context.WithTimeout may fall back to a goroutine that propagates the caller's
//     cancellation (the context package also recognises its own cancellers and a parent's AfterFunc), which the
//     probe's cancel ends but does not join. Until that propagation arrives, work already admitted is not yet
//     interrupted by the caller's end, though no check admits new work after it.
//
// An httptrace.ClientTrace in the caller's context still gets its lookup and connect callbacks, from net, since the
// lookup and the dials run under that context; under the Go resolver the connect callbacks also see its DNS server
// dials, which the standard dialer hides. Request.Write, which writes the request, still invokes its
// WroteHeaderField, WroteHeaders and WroteRequest callbacks. Only the callbacks the standard transport itself makes
// are not invoked: GetConn, GotConn, PutIdleConn, GotFirstResponseByte, Got100Continue, Got1xxResponse,
// TLSHandshakeStart and TLSHandshakeDone.
type probeExchange struct {
	// dial, when set, dials every connection of the probe in place of the lookup and the dialer.
	dial contextDialer
	// ctx is the probe's context, which carries its deadline; caller is the caller's context it was derived from.
	// Both are read only to observe the probe's end; the probe's I/O runs under ctx alone.
	ctx, caller context.Context

	// stopWatch stops the watcher before it starts; watched is closed when a started watcher has finished.
	stopWatch func() bool
	watched   chan struct{}

	mu sync.Mutex
	// ended is set when the watcher starts.
	ended bool
	// conns are every connection the probe adopted: the watcher interrupts them and end closes them.
	conns []*exchangeConn

	// endMu makes observing the probe's end and recording it one step; it is never held with mu, and nothing but
	// the two contexts' Err and the clock is read under it.
	endMu sync.Mutex
	// sampled is the first end of the probe that bound observed; once set, it is the probe's end.
	sampled error
}

// newProbeExchange returns the exchange of one probe whose context is ctx, derived from the caller's context caller.
// The caller must call end before the probe returns.
func newProbeExchange(ctx, caller context.Context, dial contextDialer) *probeExchange {
	x := &probeExchange{dial: dial, ctx: ctx, caller: caller, watched: make(chan struct{})}
	x.stopWatch = context.AfterFunc(ctx, x.interrupt)
	return x
}

// interrupt is the watcher: it runs once, on its own goroutine, when the probe's context ends.
func (x *probeExchange) interrupt() {
	defer close(x.watched)
	x.mu.Lock()
	x.ended = true
	conns := slices.Clone(x.conns)
	x.mu.Unlock()
	for _, conn := range conns {
		_ = conn.raw.SetDeadline(expired)
	}
}

// hasEnded reports whether the watcher has started.
func (x *probeExchange) hasEnded() bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.ended
}

// adopt makes raw a connection of the probe: end closes it, whatever happens to it before.
func (x *probeExchange) adopt(raw net.Conn) *exchangeConn {
	conn := &exchangeConn{raw: raw}
	x.mu.Lock()
	x.conns = append(x.conns, conn)
	x.mu.Unlock()
	return conn
}

// arm gives an adopted connection the probe's deadline. It checks for the watcher after setting it, so the expired
// deadline is the last one set whichever runs first.
func (x *probeExchange) arm(ctx context.Context, conn *exchangeConn) error {
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.raw.SetDeadline(deadline); err != nil {
			return err
		}
	}
	if x.hasEnded() {
		_ = conn.raw.SetDeadline(expired)
	}
	return nil
}

// end closes every connection of the probe that is still open and then joins the watcher.
func (x *probeExchange) end() {
	x.mu.Lock()
	conns := slices.Clone(x.conns)
	x.mu.Unlock()
	for _, conn := range conns {
		conn.close()
	}
	if !x.stopWatch() {
		<-x.watched
	}
}

// exchangeConn is one connection of a probe. Its close runs once and every call returns after it completed.
type exchangeConn struct {
	raw  net.Conn
	once sync.Once
}

func (c *exchangeConn) close() {
	c.once.Do(func() { _ = c.raw.Close() })
}

// RoundTrip makes one exchange on a new connection. A response's connection is closed by closing its body. A failed
// exchange leaves its connection to end, so the probe's result is decided from the error as it was observed before
// any close runs; end closes it before the probe returns, and nothing uses it again. An end that a check of the
// exchange sampled is returned as it was sampled.
func (x *probeExchange) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	// An end already recorded, by the drain of a redirect's body for one, is this hop's result before anything else
	// is judged; no new observation is made here.
	if end := x.recordedEnd(); end != nil {
		return nil, end
	}
	if err := checkRequest(req); err != nil {
		return nil, err
	}
	// No hop starts after the probe's end.
	if err := x.bound(nil); err != nil {
		return nil, err
	}
	host := req.URL.Hostname()
	if _, err := netip.ParseAddr(host); err != nil && strings.ContainsFunc(host, func(r rune) bool { return r >= utf8.RuneSelf }) {
		return nil, errors.New("host name is not ASCII")
	}
	port := req.URL.Port()
	if port == "" {
		port = "80"
		if req.URL.Scheme == "https" {
			port = "443"
		}
	}
	raw, err := x.connect(ctx, host, port)
	if err != nil {
		return nil, x.bound(err)
	}
	conn := x.adopt(raw)
	if err := x.arm(ctx, conn); err != nil {
		return nil, x.bound(err)
	}
	// A connection that arrived after the probe's end is never used for a handshake or a write.
	if err := x.bound(nil); err != nil {
		return nil, err
	}
	resp, err := x.exchange(ctx, conn, req, host)
	if err != nil {
		return nil, x.bound(err)
	}
	return resp, nil
}

// connect dials host and port: through the probe's dial override when it has one, otherwise to the address of a
// literal or to each address of a name, the first address family first and the other after familyFallbackDelay or
// the first family's failure, as a zero net.Dialer does.
func (x *probeExchange) connect(ctx context.Context, host, port string) (net.Conn, error) {
	if x.dial != nil {
		address := net.JoinHostPort(host, port)
		if err := x.bound(nil); err != nil {
			return nil, err
		}
		conn, err := x.dial.DialContext(ctx, "tcp", address)
		if err != nil {
			if conn != nil {
				// A connection returned with an error is never used; end closes it.
				x.adopt(conn)
			}
			return nil, err
		}
		if conn == nil {
			// The standard transport refuses a dial hook that returns neither a connection nor an error.
			return nil, errors.New("dial override returned no connection")
		}
		return conn, nil
	}
	var addrs []net.IPAddr
	if literal, err := netip.ParseAddr(host); err == nil {
		addrs = []net.IPAddr{{IP: net.IP(literal.AsSlice()).To16(), Zone: literal.Zone()}}
	} else {
		// net can start its lookup work before it looks at a context that has already ended.
		if err := x.bound(nil); err != nil {
			return nil, err
		}
		// The platform's lookup, called as the standard dialer calls it: it returns when ctx ends, and what it
		// leaves running is described on probeExchange.
		if addrs, err = net.DefaultResolver.LookupIPAddr(ctx, host); err != nil {
			return nil, err
		}
		if len(addrs) == 0 {
			return nil, errors.New("lookup returned no address")
		}
		// No dial, and no family worker, starts once the probe has ended during the lookup.
		if err := x.bound(nil); err != nil {
			return nil, err
		}
	}
	primary, fallback := byFamily(addrs, port)
	return x.dialRace(ctx, primary, fallback)
}

// addrFamily is the addresses of one address family, each joined with its port, and the network that dials them.
type addrFamily struct {
	network string
	addrs   []string
}

// byFamily splits addresses, in their order, into those of the first address's family and the others, as a zero
// net.Dialer splits them. Exactly one IPv6 unspecified address gets the IPv4 0.0.0.0 as its other family, as a zero
// net.Dialer adds it, so that a host that can bind :: but not connect to it is still reached.
func byFamily(addrs []net.IPAddr, port string) (primary, fallback addrFamily) {
	primary.network, fallback.network = "tcp6", "tcp4"
	if addrs[0].IP.To4() != nil {
		primary.network, fallback.network = "tcp4", "tcp6"
	}
	for _, addr := range addrs {
		ipv4 := addr.IP.To4() != nil
		// An IPv4 address is written without a zone: an IPv4-mapped IPv6 literal can carry one, and net reads an IPv4
		// address with a zone as a name to look up. An IPv6 address keeps its zone.
		literal := addr.String()
		if ipv4 {
			literal = addr.IP.String()
		}
		joined := net.JoinHostPort(literal, port)
		if ipv4 == (primary.network == "tcp4") {
			primary.addrs = append(primary.addrs, joined)
		} else {
			fallback.addrs = append(fallback.addrs, joined)
		}
	}
	if len(addrs) == 1 && addrs[0].IP.Equal(net.IPv6unspecified) {
		fallback.addrs = []string{net.JoinHostPort(net.IPv4zero.String(), port)}
	}
	return primary, fallback
}

// dialRace dials primary and, after familyFallbackDelay or primary's failure, fallback, each in order, on worker
// goroutines it joins before it returns, and returns the first connection; a second one is closed. Neither worker
// starts once the probe has ended; when the primary's start is refused, dialRace returns at once.
//
// The race is decided after both workers have been accounted for and joined, in this order. First, an end of the probe
// that any check of the race recorded (bound records it at the check itself, whichever worker or the owner made it) is
// the result, whether a connection won before or after it was recorded: that end is returned, and the winning
// connection is closed here, synchronously, unused; as soon as the owner sees an end on record, after a refused start
// or a received outcome, it cancels the dials still running. Otherwise the winning connection is the result, and the
// cancellation its win causes among the other family's dials is no end: no check of the race reads raceCtx, and a dial
// that cancellation interrupts fails as an ordinary error that the win makes irrelevant. Otherwise, when both families
// fail, primary's error is returned, and RoundTrip judges it as it observes it.
func (x *probeExchange) dialRace(ctx context.Context, primary, fallback addrFamily) (net.Conn, error) {
	if len(fallback.addrs) == 0 {
		return x.dialInOrder(ctx, primary)
	}
	raceCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	type outcome struct {
		conn    net.Conn
		err     error
		primary bool
	}
	outcomes := make(chan outcome, 2)
	var workers sync.WaitGroup
	running := 0
	start := func(primary bool, family addrFamily) error {
		if err := x.bound(nil); err != nil {
			return err
		}
		running++
		workers.Go(func() {
			conn, err := x.dialInOrder(raceCtx, family)
			outcomes <- outcome{conn: conn, err: err, primary: primary}
		})
		return nil
	}
	if err := start(true, primary); err != nil {
		return nil, err
	}
	timer := time.NewTimer(familyFallbackDelay)
	defer timer.Stop()
	fallbackDue := timer.C
	var won net.Conn
	var primaryErr, fallbackErr error
	for running > 0 {
		select {
		case <-fallbackDue:
			fallbackDue = nil
			// A refused start has recorded the end, which decides the race below.
			_ = start(false, fallback)
		case o := <-outcomes:
			running--
			switch {
			case o.err != nil && o.primary:
				primaryErr = o.err
				if won == nil && fallbackDue != nil {
					fallbackDue = nil
					_ = start(false, fallback)
				}
			case o.err != nil:
				fallbackErr = o.err
			case won == nil:
				won = o.conn
				cancel()
			default:
				_ = o.conn.Close()
			}
		}
		// Once an end is on record the race is over: a dial still running is cancelled, and its outcome is only
		// collected.
		if x.recordedEnd() != nil {
			cancel()
		}
	}
	workers.Wait()
	if end := x.recordedEnd(); end != nil {
		if won != nil {
			_ = won.Close()
		}
		return nil, end
	}
	if won != nil {
		return won, nil
	}
	return nil, cmp.Or(primaryErr, fallbackErr)
}

// dialInOrder dials each address in turn with a zero net.Dialer until one connects, giving each its share of the
// time left as a zero net.Dialer does, and returns the first error when none connects. Each dial names the family's
// network, so the dialer's own expansion leaves it one candidate. No address is dialled once the probe has ended;
// the end its check recorded is returned in place of any earlier error. The check reads the probe's end alone,
// never ctx, which in a race is also cancelled by the other family's win.
func (x *probeExchange) dialInOrder(ctx context.Context, family addrFamily) (net.Conn, error) {
	var first error
	for i, addr := range family.addrs {
		dialCtx, cancel := ctx, context.CancelFunc(func() {})
		if deadline, ok := ctx.Deadline(); ok {
			now := time.Now()
			left := deadline.Sub(now)
			share := left / time.Duration(len(family.addrs)-i)
			if share < minAddressShare {
				share = min(left, minAddressShare)
			}
			if partial := now.Add(share); partial.Before(deadline) {
				dialCtx, cancel = context.WithDeadline(ctx, partial)
			}
		}
		if err := x.bound(nil); err != nil {
			cancel()
			return nil, err
		}
		var dialer net.Dialer
		conn, err := dialer.DialContext(dialCtx, family.network, addr)
		cancel()
		if err == nil {
			return conn, nil
		}
		first = cmp.Or(first, err)
	}
	return nil, first
}

// exchange performs the TLS handshake of an https target, writes req and reads its response on conn, all on the
// calling goroutine. The response's body reads from conn and closing it closes conn.
func (x *probeExchange) exchange(ctx context.Context, conn *exchangeConn, req *http.Request, host string) (*http.Response, error) {
	var rw io.ReadWriter = conn.raw
	if req.URL.Scheme == "https" {
		tlsConn := tls.Client(conn.raw, &tls.Config{ServerName: host})
		if err := x.bound(nil); err != nil {
			return nil, err
		}
		// The handshake's I/O is bounded by the connection's deadline and the watcher. A context that cannot end keeps
		// crypto/tls from closing the connection on a goroutine of its own that nobody joins; the handshake itself
		// stays on this goroutine.
		if err := tlsConn.HandshakeContext(context.WithoutCancel(ctx)); err != nil {
			return nil, err
		}
		// A handshake can return after the probe's end, held by the platform's trust evaluation; no request is then
		// written, the end sampled here is the result, and end closes the connection.
		if err := x.bound(nil); err != nil {
			return nil, err
		}
		rw = tlsConn
	}

	// The standard transport asks a server to close the connection after the response when keep-alives are off;
	// set in the header, the field is written where that transport writes it.
	out := req.Clone(ctx)
	out.Header.Set("Connection", "close")
	bw := bufio.NewWriterSize(rw, exchangeBufferSize)
	if err := x.bound(nil); err != nil {
		return nil, err
	}
	if err := out.Write(bw); err != nil {
		return nil, err
	}
	if err := x.bound(nil); err != nil {
		return nil, err
	}
	if err := bw.Flush(); err != nil {
		return nil, err
	}

	head := &headBound{r: rw, left: maxResponseHead}
	br := bufio.NewReaderSize(head, exchangeBufferSize)
	var resp *http.Response
	for {
		r, err := http.ReadResponse(br, req)
		if err != nil {
			return nil, err
		}
		// An informational response is skipped; 101 ends the exchange, as in the standard transport.
		if r.StatusCode < 100 || r.StatusCode > 199 || r.StatusCode == http.StatusSwitchingProtocols {
			resp = r
			break
		}
		_ = r.Body.Close()
	}
	head.left = math.MaxInt64
	var body io.Reader = resp.Body
	if switchesProtocol(resp) {
		// The standard transport hands the rest of the connection over as the body of a protocol switch.
		body = br
	}
	resp.Body = &exchangeBody{x: x, r: body, conn: conn}
	return resp, nil
}

// exchangeBody is a response body that reads from its connection. Close closes the connection without reading the
// rest of the body.
type exchangeBody struct {
	x    *probeExchange
	r    io.Reader
	conn *exchangeConn
}

// Read reads the body. A read that fails at or after the probe's end records that end, so it survives net/http's
// drain of a redirect's body, which ignores the error: the next hop refuses with it.
func (b *exchangeBody) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		err = b.x.bound(err)
	}
	return n, err
}

func (b *exchangeBody) Close() error {
	b.conn.close()
	return nil
}

// headBound limits the bytes read from r to left; reading past it fails.
type headBound struct {
	r    io.Reader
	left int64
}

func (h *headBound) Read(p []byte) (int, error) {
	if h.left <= 0 {
		return 0, errors.New("response head exceeds the bound")
	}
	if int64(len(p)) > h.left {
		p = p[:h.left]
	}
	n, err := h.r.Read(p)
	h.left -= int64(n)
	return n, err
}

// probeEnd is the probe's end as one check of the exchange sampled it. It is the exchange's result: bound returns
// it unchanged, so no later check replaces it with an end sampled again.
type probeEnd struct{ err error }

func (e probeEnd) Error() string { return e.err.Error() }

func (e probeEnd) Unwrap() error { return e.err }

// bound returns the probe's end in place of err once the probe has ended, and err before. An err that is already a
// sampled end is returned unchanged, and so is the end recorded by an earlier call. Otherwise the end is observed
// now and recorded in the same step: the probe context's error; else the caller context's error, which the probe's
// context can learn of later when the caller's context is of a type outside the standard library; else
// context.DeadlineExceeded when the probe's deadline has passed by the clock, before its context's timer fired.
// Called with a nil err, it is the check that admits an operation of the exchange. Neither a per-address dial
// deadline nor the cancellation of a family race is an end: bound never reads those contexts.
func (x *probeExchange) bound(err error) error {
	if _, ok := errors.AsType[probeEnd](err); ok {
		return err
	}
	x.endMu.Lock()
	defer x.endMu.Unlock()
	if x.sampled == nil {
		deadline, hasDeadline := x.ctx.Deadline()
		if ctxErr := x.ctx.Err(); ctxErr != nil {
			x.sampled = probeEnd{ctxErr}
		} else if callerErr := x.caller.Err(); callerErr != nil {
			x.sampled = probeEnd{callerErr}
		} else if hasDeadline && !time.Now().Before(deadline) {
			x.sampled = probeEnd{context.DeadlineExceeded}
		}
	}
	if x.sampled != nil {
		return x.sampled
	}
	return err
}

// recordedEnd returns the probe's end that bound has recorded, without observing anything; nil when none is.
func (x *probeExchange) recordedEnd() error {
	x.endMu.Lock()
	defer x.endMu.Unlock()
	return x.sampled
}

// checkRequest refuses what the standard transport refuses before it dials: a scheme other than http and https, a
// URL without a host, and a header field name or value that is not valid on the wire.
func checkRequest(req *http.Request) error {
	if req.URL.Scheme != "http" && req.URL.Scheme != "https" {
		return errors.New("unsupported protocol scheme")
	}
	for name, values := range req.Header {
		if name == "" || strings.ContainsFunc(name, func(r rune) bool { return !isTokenRune(r) }) {
			return errors.New("invalid header field name")
		}
		for _, value := range values {
			if strings.ContainsFunc(value, func(r rune) bool { return r != '\t' && (r < ' ' || r == 0x7f) }) {
				return errors.New("invalid header field value")
			}
		}
	}
	if req.URL.Host == "" {
		return errors.New("no host in request URL")
	}
	return nil
}

// isTokenRune reports whether r may appear in an HTTP token (RFC 9110, section 5.6.2).
func isTokenRune(r rune) bool {
	return r < 0x80 && ('a' <= r && r <= 'z' || 'A' <= r && r <= 'Z' || '0' <= r && r <= '9' || strings.ContainsRune("!#$%&'*+-.^_`|~", r))
}

// switchesProtocol reports whether resp is a 101 that names an upgrade in its Upgrade and Connection fields.
func switchesProtocol(resp *http.Response) bool {
	if resp.StatusCode != http.StatusSwitchingProtocols || resp.Header.Get("Upgrade") == "" {
		return false
	}
	for _, value := range resp.Header["Connection"] {
		for token := range strings.SplitSeq(value, ",") {
			if strings.EqualFold(strings.Trim(token, " \t"), "upgrade") {
				return true
			}
		}
	}
	return false
}
