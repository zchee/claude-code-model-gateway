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

// Package shadow checks command eligibility and proposed resources and evaluates recorded evidence; it does not start a gateway.
package shadow

import (
	"cmp"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/zchee/claude-model-gateway/internal/config"
)

// Resources lists the actual prospective destinations of a shadow service graph.
//
// StateRoot is the shadow state directory. DefaultRoot is the primary normal state or install root.
// Writes lists every file and directory the graph may create or change. Binds lists the public then
// the worker TCP listener, each a literal 127.0.0.1:<port>. Dials lists the managed control endpoints,
// a TCP address or unix:<absolute path>. Upstreams lists the configured backend authorities as
// host:port. ProxyDial is the one shared proxy address. DefaultBinds lists the normal instance's
// actual addresses, host:port or unix:<absolute path>.
type Resources struct {
	StateRoot, DefaultRoot, ProxyDial             string
	Writes, Binds, Dials, Upstreams, DefaultBinds []string
	// DefaultRoots adds normal state or install roots to exclude, without replacing DefaultRoot.
	DefaultRoots []string
}

// Assemble combines pure resource declarations before service construction.
//
// It copies every slice of base, so that no contributor and no later change of the result reaches the
// caller's arrays, then calls each part once in the caller's order with a pointer to that copy, also
// after an earlier part failed. A nil part or a part that returns an error is a missing contribution:
// its error text is never shown, and the plan is refused as state <invalid>. The complete inventory is
// then checked as Preflight checks it. On a refusal Assemble returns the zero Resources and an error
// whose text is Preflight's refusal line without its terminal newline; otherwise it returns the
// declared inventory, in a copy of its own, with no spelling resolved or canonicalised.
func Assemble(base Resources, parts ...func(*Resources) error) (Resources, error) {
	assembled := clone(base)
	missing := false
	for _, part := range parts {
		if part == nil || part(&assembled) != nil {
			missing = true
		}
	}
	if _, refusal := evaluate(assembled, missing); refusal != "" {
		return Resources{}, errors.New(refusal)
	}
	return clone(assembled), nil
}

// Enabled accepts only the explicit shadow mode value.
//
// It reports whether lookup defines MODEL_GATEWAY_SHADOW as exactly the string 1; no other spelling,
// padding or boolean form counts. A nil lookup is an empty environment and is never called.
func Enabled(lookup config.LookupEnv) bool {
	if lookup == nil {
		return false
	}
	value, ok := lookup("MODEL_GATEWAY_SHADOW")
	return ok && value == "1"
}

// shadowCommands are the only command vectors shadow mode admits, compared token by token.
var shadowCommands = [][]string{
	{"shadow", "preflight"},
	{"shadow", "report"},
}

// Allowed validates the complete command vector after the executable name.
//
// It reports whether argv equals shadow preflight or shadow report exactly. Every other vector,
// including an empty one, help, version and completion entry points, aliases, other spellings and
// extra tokens, is refused. argv is only read.
func Allowed(argv []string) bool {
	return slices.ContainsFunc(shadowCommands, func(command []string) bool { return slices.Equal(command, argv) })
}

// Preflight validates the resource inventory and prints its sorted report.
//
// It only inspects the file system, with lstat and readlink: it creates, changes and opens nothing and
// dials nothing. When the inventory is invalid it prints exactly one refusal line,
// model-gateway: shadow preflight refused: <kind> <name>., to stderr, prints nothing to stdout and
// returns 1. After validation succeeds it returns 0 if the listing is written: the line
// state <resolved root>, then the deduplicated write, bind and dial lines, each kind sorted by bytes. A
// failed write to stdout returns 1 without a refusal line, and stdout may then hold part of the
// listing.
//
// Roots: the state root must be absolute. Every root is resolved, and each must be displayable and
// be a directory or not exist yet; an unusable normal root refuses the state as <invalid>. The state
// root must neither equal, lie below nor lie above any normal root, by name or by file identity.
// Where one root continues below an existing directory of the other's path
// with a missing element that differs from the other's element only in case or Unicode
// normalisation, the dry run cannot learn whether the volume folds them, and the state is refused on
// every volume. Every path declaration, the roots, the writes and the path of every unix: bind or
// dial, must be displayable and absolute and must not start with //, before anything is resolved; a
// declaration that starts with // refuses as <kind> <invalid>.
//
// Writes: a write must resolve inside the state root and outside the normal roots; it must not
// be the destination of a normal-instance socket in DefaultBinds, compared
// by name and file identity and refused where only case or normalisation of missing elements
// differs; and an existing non-directory at its resolved path must report exactly one link.
//
// Binds: there must be exactly two, the public then the worker listener. Fewer refuse as <missing>;
// each entry after the second in declared order is a bind violation of its own. Each must be a
// literal 127.0.0.1 with a canonical nonzero decimal port that is not 80, 18764, 18765, the proxy's
// port, or the port of a normal-instance address that may be 127.0.0.1 (that address, an unspecified
// address, localhost or a name below it), and no bind may repeat. A normal listener on an unspecified
// address covers every local address at its port. An entry of
// DefaultBinds that is neither host:port nor a unix:<absolute path> that resolves refuses as a bind,
// a unix: entry shown as declared.
//
// Dials: the proxy dial must be a literal 127.0.0.1 with a canonical nonzero port other than 18764. A
// managed TCP dial must name one of the binds. The path of a unix: dial is checked as a write is and
// must also be the destination of one of the valid writes; a unix: dial without that write is
// refused. An upstream must be host:port with a nonzero canonical port and either a bracketed IPv6
// literal, an IPv4 literal or a DNS name, which may end in one root dot that the listing keeps. It is
// listed with its host lower-cased and is refused when it is an unspecified address, the same
// endpoint as one of the normal instance's addresses (IP addresses compared after unmapping
// IPv4-mapped IPv6, names without the root dot), or a local address on 18764, 18765, the default
// local backend port 1234 or the proxy's port, an address that may be 127.0.0.1 on the port of a
// normal-instance address that may be 127.0.0.1, or, on the port of a normal listener on a wildcard
// address (0.0.0.0 or ::), any upstream written as an IP literal, loopback or not, IPv4 or IPv6, or as
// localhost or a name below it, unless it is spelled exactly as the proxy dial. The wildcard rule is
// decided from the spelling alone: the host's interface addresses are not enumerated and names are not
// resolved, so it also refuses a genuinely remote IP literal that happens to use that port, a cost
// accepted so that no address of this machine is missed. A concrete normal-instance address, such as
// 127.0.0.1 against an upstream on 127.0.0.2, keeps the exact-identity and loopback-port rules and
// does not exclude its port elsewhere.
//
// A path is resolved one element at a time against the file system: every symbolic link, including a
// dangling one at the end, is replaced by its target, and a .. element after a link leaves the link's
// target. Elements that do not exist yet are kept as given. Each raw link target, before it is split
// or joined, must be a displayable absolute path that does not start with //, or a plain relative
// path of ordinary components (letters, digits, ., _ and -, so . and .. too) separated by single
// slashes, the same rule that decides whether a rejected relative declaration is shown; and the
// resolved path must again be a displayable absolute path that
// does not start with //. A declaration that fails either check is refused as <kind> <invalid>, and no
// link target appears in any output or error. A write or unix: dial line shows this resolved path, as
// the state line shows the resolved root, so the listing names the destinations on disk; the listing
// holds only values that passed validation.
//
// One refusal is selected from every violation: state before write, bind and dial, the dial kind
// covering managed, proxy and upstream dials alike, and within a kind the value whose declared bytes
// sort first, a missing value first of all. The declared bytes are only the ordering key. A refusal
// shows the declared value only when it is spelled as a recognised resource: a displayable absolute
// path that does not start with // (only the start of a path is read as URI syntax, so
// /s/archive://item is shown); a plain relative path of letters, digits, ., _, - and single /; unix:
// followed by either; or a network value whose host is an IP literal, a syntactically valid DNS name
// or a signed number of at most five digits, with no port, a valid decimal port, or, for an IP
// literal only, a malformed port of at most five digits or 0x and four hexadecimal digits. Anything
// else, and every declaration whose resolution met an unsafe link target or path, shows <invalid>; an
// empty proxy dial or fewer than two binds shows <missing>. No spelling rule can tell a secret that is
// spelled like an ordinary name, a valid host or a valid port, such as /s/EXAMPLE or otp:1234, from a
// real one; such a value is shown.
func Preflight(resources Resources, stdout, stderr io.Writer) int {
	listing, refusal := evaluate(resources, false)
	if refusal != "" {
		_, _ = io.WriteString(stderr, refusal+"\n")
		return 1
	}
	if _, err := io.WriteString(stdout, listing); err != nil {
		return 1
	}
	return 0
}

const (
	invalidName = "<invalid>"
	missingName = "<missing>"

	httpPort                = 80
	defaultPublicPort       = 18764
	defaultProxyPort        = 18765
	defaultLocalBackendPort = 1234
)

// The resource kinds, in the order in which their violations outrank each other.
const (
	kindState = iota
	kindWrite
	kindBind
	kindDial
)

var kindNames = [...]string{"state", "write", "bind", "dial"}

// violation is one invalid resource: key is its declared value, which orders violations within a kind.
type violation struct {
	kind      int
	key, name string
}

// evaluate checks r and returns its listing, or the selected refusal line without its newline.
//
// It also decides the wildcard listener rule: when a normal-instance listener is bound to 0.0.0.0 or
// :: at a port, every upstream written as an IP literal at that port, loopback or not, IPv4 or IPv6, is
// refused unless its canonical form equals the proxy dial, and so is one written as localhost or a name
// below it. The rule reads only the spelling; it does not enumerate the interfaces of this machine or
// resolve names, so a remote IP literal on that port is refused too, which is the accepted cost.
// missing records a contribution that is absent or failed.
func evaluate(r Resources, missing bool) (listing, refusal string) {
	var violations []violation
	if missing {
		violations = append(violations, violation{kindState, "", invalidName})
	}
	root, normal, rootViolation := checkRoots(r)
	if rootViolation != nil {
		violations = append(violations, *rootViolation)
	}
	// Every later kind ranks below the state, so a state violation already decides the refusal.
	if len(violations) > 0 {
		return "", selectRefusal(violations)
	}
	refuse := func(kind int, key, name string) { violations = append(violations, violation{kind, key, name}) }

	// The normal instance's addresses come first: they are exclusions for every later check.
	proxyPort, proxyOK := loopbackPort(r.ProxyDial)
	// defaultPorts are the normal instance's fixed ports and the proxy's port on this machine.
	defaultPorts := map[int]bool{defaultPublicPort: true, defaultProxyPort: true}
	if proxyOK {
		defaultPorts[proxyPort] = true
	}
	// normalPorts are the ports of the normal instance's addresses that may be 127.0.0.1, and
	// wildcardPorts those of its listeners on an unspecified address, which cover every local address.
	normalPorts, wildcardPorts := map[int]bool{}, map[int]bool{}
	normalAddrs := map[string]bool{}
	var normalSockets []string
	for _, b := range r.DefaultBinds {
		if path, ok := strings.CutPrefix(b, "unix:"); ok {
			// The declared path is checked before it is resolved, and the resolved path before it
			// becomes an exclusion, so that no undisplayable socket path is accepted.
			if !safeAbsolute(path) {
				refuse(kindBind, b, unixName(b))
				continue
			}
			resolved, err := resolve(path)
			if err == nil && !safeAbsolute(resolved) {
				err = errUnsafe
			}
			if err != nil {
				refuse(kindBind, b, nameFor(err, unixName(b)))
				continue
			}
			normalSockets = append(normalSockets, resolved)
			continue
		}
		a, ok := parseAuthority(b)
		if !ok {
			refuse(kindBind, b, authorityName(b))
			continue
		}
		normalAddrs[a.identity] = true
		if a.mayBeIPv4Loopback {
			normalPorts[a.port] = true
		}
		if a.unspecified {
			wildcardPorts[a.port] = true
		}
	}
	excluded := func(path string) bool {
		return slices.ContainsFunc(normal, func(dir string) bool { return contains(dir, path) != outside }) ||
			slices.ContainsFunc(normalSockets, func(socket string) bool { return mayBeSame(path, socket) })
	}

	var writes []string
	for _, w := range r.Writes {
		if resolved, err := checkPath(w, root, excluded); err == nil {
			writes = append(writes, resolved)
		} else {
			refuse(kindWrite, w, nameFor(err, pathName(w)))
		}
	}

	if len(r.Binds) < 2 {
		refuse(kindBind, "", missingName)
	}
	binds := map[string]int{}
	for _, b := range r.Binds {
		binds[b]++
	}
	for i, b := range r.Binds {
		port, ok := loopbackPort(b)
		if i >= 2 || !ok || port == httpPort || defaultPorts[port] || normalPorts[port] || wildcardPorts[port] || binds[b] > 1 {
			refuse(kindBind, b, authorityName(b))
		}
	}

	var dials []string
	switch {
	case r.ProxyDial == "":
		refuse(kindDial, "", missingName)
	case !proxyOK || proxyPort == defaultPublicPort:
		refuse(kindDial, r.ProxyDial, authorityName(r.ProxyDial))
	default:
		dials = append(dials, r.ProxyDial)
	}
	for _, d := range r.Dials {
		if path, ok := strings.CutPrefix(d, "unix:"); ok {
			resolved, err := checkPath(path, root, excluded)
			switch {
			case err != nil:
				refuse(kindDial, d, nameFor(err, unixName(d)))
			case slices.ContainsFunc(writes, func(w string) bool { return sameDestination(w, resolved) }):
				dials = append(dials, "unix:"+resolved)
			default:
				refuse(kindDial, d, unixName(d))
			}
			continue
		}
		if _, ok := loopbackPort(d); ok && binds[d] > 0 {
			dials = append(dials, d)
		} else {
			refuse(kindDial, d, authorityName(d))
		}
	}
	for _, u := range r.Upstreams {
		a, ok := parseAuthority(u)
		switch {
		case !ok || a.unspecified || normalAddrs[a.identity] && a.canonical != r.ProxyDial:
			refuse(kindDial, u, authorityName(u))
		case a.canonical != r.ProxyDial && (a.local && (defaultPorts[a.port] || a.port == defaultLocalBackendPort) ||
			a.mayBeIPv4Loopback && normalPorts[a.port] || (a.ipLiteral || a.local) && wildcardPorts[a.port]):
			refuse(kindDial, u, authorityName(u))
		default:
			dials = append(dials, a.canonical)
		}
	}
	if len(violations) > 0 {
		return "", selectRefusal(violations)
	}

	out := []string{"state " + root}
	for i, lines := range [][]string{writes, slices.Clone(r.Binds), dials} {
		slices.Sort(lines)
		for _, line := range slices.Compact(lines) {
			out = append(out, kindNames[kindWrite+i]+" "+line)
		}
	}
	return strings.Join(out, "\n") + "\n", ""
}

// selectRefusal formats the violation that ranks first: by kind, then by declared bytes.
func selectRefusal(violations []violation) string {
	v := slices.MinFunc(violations, func(a, b violation) int {
		return cmp.Or(cmp.Compare(a.kind, b.kind), strings.Compare(a.key, b.key), strings.Compare(a.name, b.name))
	})
	return "model-gateway: shadow preflight refused: " + kindNames[v.kind] + " " + v.name + "."
}

// checkRoots resolves every root and refuses a state root that overlaps any normal root.
func checkRoots(r Resources) (root string, normal []string, refusal *violation) {
	refused := &violation{kindState, r.StateRoot, pathName(r.StateRoot)}
	if !safeAbsolute(r.StateRoot) {
		return "", nil, refused
	}
	root, err := resolveDirectory(r.StateRoot)
	if err != nil {
		refused.name = nameFor(err, refused.name)
		return "", nil, refused
	}
	normal = make([]string, 0, 1+len(r.DefaultRoots))
	for _, path := range append([]string{r.DefaultRoot}, r.DefaultRoots...) {
		if !safeAbsolute(path) {
			return "", nil, &violation{kindState, r.StateRoot, invalidName}
		}
		dir, err := resolveDirectory(path)
		if err != nil {
			return "", nil, &violation{kindState, r.StateRoot, invalidName}
		}
		if overlap(root, dir) {
			return "", nil, refused
		}
		normal = append(normal, dir)
	}
	return root, normal, nil
}

// checkPath resolves a declared write or socket path and returns the resolved path when it is safe,
// stays inside root, avoids every excluded destination, and names no file that another link shares.
// A link target or result that may carry a secret fails with errUnsafe.
func checkPath(path, root string, excluded func(string) bool) (string, error) {
	if !safeAbsolute(path) {
		return "", errUnresolvable
	}
	resolved, err := resolve(path)
	if err != nil {
		return "", err
	}
	if !safeAbsolute(resolved) {
		return "", errUnsafe
	}
	if contains(root, resolved) != inside || excluded(resolved) {
		return "", errUnresolvable
	}
	info, err := os.Lstat(resolved)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return resolved, nil
	case err != nil || info.Mode()&fs.ModeSymlink != 0:
		return "", errUnresolvable
	case info.IsDir() || singleLink(info):
		return resolved, nil
	}
	return "", errUnresolvable
}

// nameFor hides name when err reports a value that may carry a secret.
func nameFor(err error, name string) string {
	if errors.Is(err, errUnsafe) {
		return invalidName
	}
	return name
}

// loopbackPort returns the port of a literal 127.0.0.1:<port> address with a canonical nonzero port.
func loopbackPort(address string) (int, bool) {
	port, ok := strings.CutPrefix(address, "127.0.0.1:")
	if !ok {
		return 0, false
	}
	return canonicalPort(port)
}

// canonicalPort parses a decimal port from 1 to 65535 written without sign or leading zero.
func canonicalPort(s string) (int, bool) {
	port, err := strconv.Atoi(s)
	if err != nil || port < 1 || port > 65535 || strconv.Itoa(port) != s {
		return 0, false
	}
	return port, true
}

// authority is a parsed host:port.
type authority struct {
	// canonical is the listed spelling: the host lower-cased, an IP address in its standard form.
	canonical string
	// identity names the endpoint for comparisons: an IP address unmapped from IPv4-mapped IPv6,
	// a name without its root dot.
	identity string
	port     int
	// local is true for localhost, a name below it, a loopback and an unspecified address.
	local, unspecified bool
	// mayBeIPv4Loopback is true where the address may be 127.0.0.1: that address, an unspecified
	// address, localhost and a name below it.
	mayBeIPv4Loopback bool
	// ipLiteral is true where the host is written as an IP address rather than a name.
	ipLiteral bool
}

// parseAuthority parses host:port. Brackets must enclose an IPv6 literal and an IPv6 literal must be
// bracketed; a zone is refused. A name must consist of ASCII letters, digits, hyphens and underscores
// in dot-separated labels, may end in one root dot, and must not end in a numeric label that a
// resolver could read as an IPv4 address.
func parseAuthority(s string) (authority, bool) {
	host, portText, err := net.SplitHostPort(s)
	if err != nil {
		return authority{}, false
	}
	port, ok := canonicalPort(portText)
	if !ok {
		return authority{}, false
	}
	bracketed := strings.HasPrefix(s, "[")
	a := authority{port: port}
	if addr, err := netip.ParseAddr(host); err == nil {
		if addr.Zone() != "" || bracketed != addr.Is6() {
			return authority{}, false
		}
		ip := addr.Unmap()
		a.canonical = net.JoinHostPort(addr.String(), portText)
		a.identity = net.JoinHostPort(ip.String(), portText)
		a.local, a.unspecified, a.ipLiteral = ip.IsLoopback() || ip.IsUnspecified(), ip.IsUnspecified(), true
		a.mayBeIPv4Loopback = ip == netip.AddrFrom4([4]byte{127, 0, 0, 1}) || ip.IsUnspecified()
		return a, true
	}
	name := strings.ToLower(host)
	bare := strings.TrimSuffix(name, ".")
	if bracketed || !validName(bare) {
		return authority{}, false
	}
	a.canonical = net.JoinHostPort(name, portText)
	a.identity = net.JoinHostPort(bare, portText)
	a.local = bare == "localhost" || strings.HasSuffix(bare, ".localhost")
	a.mayBeIPv4Loopback = a.local
	return a, true
}

func validName(host string) bool {
	labels := strings.Split(host, ".")
	if len(host) > 253 {
		return false
	}
	for _, label := range labels {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' ||
			strings.Trim(label, "abcdefghijklmnopqrstuvwxyz0123456789-_") != "" {
			return false
		}
	}
	last := labels[len(labels)-1]
	return strings.Trim(last, "0123456789") != "" && !strings.HasPrefix(last, "0x")
}

// displayable reports whether s is nonempty valid UTF-8 made of printable characters only, so that
// it cannot break or forge a line of output.
func displayable(s string) bool {
	return s != "" && utf8.ValidString(s) && !strings.ContainsFunc(s, func(r rune) bool { return !unicode.IsPrint(r) })
}

// pathName shows a rejected path only when it is spelled as a recognised path: an absolute path that
// does not start with //, so that only the start of a path is read as URI syntax and
// /s/archive://item is shown, or a plain relative path (plainRelative). Anything else, a scheme, user
// information or free text, is <invalid>.
func pathName(path string) string {
	if safeAbsolute(path) || plainRelative(path) {
		return path
	}
	return invalidName
}

// unixName shows a unix: value only when its path would be shown.
func unixName(value string) string {
	if path, ok := strings.CutPrefix(value, "unix:"); ok && pathName(path) != invalidName {
		return value
	}
	return invalidName
}

// authorityName shows a rejected network value as declared only when it is spelled, by a closed
// grammar, as host or host:port, with the host in brackets or not. The host must be an IP literal
// without a zone, a syntactically valid DNS name (dnsNameSyntax), or, unbracketed, a sign followed by
// one to five digits. The port must be absent or a valid decimal port from 1 to 65535; for an
// IP-literal host only, it may also be a malformed spelling that the diagnostic should show: at most
// five decimal digits (65536 and 0 out of range) or 0x followed by at most four hexadecimal digits.
// Anything else is <invalid>, so a value holding @, /, \, ? or #, a scheme with another value
// (otp:123456, device_otp:123456), a bracketed value that is no host ([user:pw]:443) and a name with an
// empty label are never shown.
func authorityName(authority string) string {
	if !displayable(authority) || strings.ContainsAny(authority, `@/\?#`) {
		return invalidName
	}
	host, port, hasPort, bracketed := authority, "", false, false
	if rest, ok := strings.CutPrefix(authority, "["); ok {
		inner, after, ok := strings.Cut(rest, "]")
		if !ok {
			return invalidName
		}
		host, bracketed = inner, true
		if after != "" {
			if port, hasPort = strings.CutPrefix(after, ":"); !hasPort {
				return invalidName
			}
		}
	} else if !ipLiteral(authority) {
		if before, after, ok := strings.CutLast(authority, ":"); ok {
			host, port, hasPort = before, after, true
		}
	}
	literal := ipLiteral(host)
	if !literal && !dnsNameSyntax(host) && (bracketed || !signedNumber(host)) {
		return invalidName
	}
	if !hasPort || validPort(port) || literal && malformedPort(port) {
		return authority
	}
	return invalidName
}

// ipLiteral reports whether host is an IP address without a zone.
func ipLiteral(host string) bool {
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.Zone() == ""
}

// dnsNameSyntax reports whether host is a syntactically valid DNS name: labels of 1 to 63 letters,
// digits and hyphens that neither start nor end with a hyphen, at most 253 characters, and one
// optional final root dot.
func dnsNameSyntax(host string) bool {
	host = strings.TrimSuffix(host, ".")
	if host == "" || len(host) > 253 {
		return false
	}
	for label := range strings.SplitSeq(host, ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' ||
			strings.Trim(label, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-") != "" {
			return false
		}
	}
	return true
}

// signedNumber reports whether s is + or - followed by one to five decimal digits.
func signedNumber(s string) bool {
	digits, ok := strings.CutPrefix(s, "-")
	if !ok {
		digits, ok = strings.CutPrefix(s, "+")
	}
	return ok && digits != "" && len(digits) <= 5 && strings.Trim(digits, "0123456789") == ""
}

// malformedPort reports whether s is a short port spelling that a diagnostic shows for an IP-literal
// host although it is no valid port: at most five decimal digits, or 0x with at most four
// hexadecimal digits.
func malformedPort(s string) bool {
	digits, allowed := s, "0123456789"
	if rest, ok := strings.CutPrefix(strings.ToLower(s), "0x"); ok {
		digits, allowed = rest, "0123456789abcdef"
		if len(digits) > 4 {
			return false
		}
	}
	return digits != "" && len(digits) <= 5 && strings.Trim(strings.ToLower(digits), allowed) == ""
}

// validPort reports whether s is a decimal port from 1 to 65535.
func validPort(s string) bool {
	port, err := strconv.Atoi(s)
	return err == nil && port >= 1 && port <= 65535 && strings.Trim(s, "0123456789") == ""
}

func clone(r Resources) Resources {
	r.Writes = slices.Clone(r.Writes)
	r.Binds = slices.Clone(r.Binds)
	r.Dials = slices.Clone(r.Dials)
	r.Upstreams = slices.Clone(r.Upstreams)
	r.DefaultBinds = slices.Clone(r.DefaultBinds)
	r.DefaultRoots = slices.Clone(r.DefaultRoots)
	return r
}
