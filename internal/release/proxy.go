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

package release

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// Client supplies the HTTP transport, child environment and release log.
type Client struct {
	HTTP    *http.Client
	Environ []string
	Log     io.Writer
}

type limits struct {
	metadata, checksum, archive, expanded int64
	entries                               int
}

const (
	proxyName      = "claude-code-proxy"
	metadataURL    = "https://api.github.com/repos/raine/claude-code-proxy/releases/latest"
	userAgent      = "model-gateway"
	githubMedia    = "application/vnd.github+json"
	maxRequests    = 10
	metadataBudget = 15 * time.Second
	checksumBudget = 15 * time.Second
	archiveBudget  = 120 * time.Second
)

// defaultLimits are the production stream ceilings; each is inclusive.
var defaultLimits = limits{metadata: 8 << 20, checksum: 4 << 10, archive: 512 << 20, expanded: 1 << 30, entries: 4096}

var (
	errInvalidURL       = errors.New("invalid release download URL")
	errTooManyRedirects = errors.New("too many release redirects")
	errTimedOut         = errors.New("release request timed out")
	errRequestFailed    = errors.New("release request failed")
	errInvalidMetadata  = errors.New("invalid GitHub release metadata")
	errInvalidArchive   = errors.New("extract failed: invalid release archive")
	errExpandedLimit    = errors.New("release expanded archive exceeds limit")
	errEntryLimit       = errors.New("release entry count exceeds limit")
	errInvalidStage     = errors.New("invalid proxy staging directory")
	errStagedExists     = errors.New("staged proxy already exists")
	errStageChanged     = errors.New("proxy staging directory changed during the release")
)

// stageProxy takes the same path as StageProxy with smaller stream ceilings for boundary tests.
func (c Client) stageProxy(ctx context.Context, stageDir, goos, goarch string, max limits, syncFile func(*os.File) error) (string, error) {
	return c.stageProxyIn(ctx, stageDir, goos, goarch, max, syncFile, nil, nil)
}

func (c Client) stageProxyIn(ctx context.Context, stageDir, goos, goarch string, max limits, syncFile func(*os.File) error, held *os.File, guard func() error) (string, error) {
	if (goos != "darwin" && goos != "linux") || (goarch != "arm64" && goarch != "amd64") {
		return "", fmt.Errorf("unsupported proxy platform %s/%s", goos, goarch)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	var st *stage
	var err error
	if held == nil {
		st, err = openStage(stageDir)
	} else {
		st, err = openHeldStage(held, guard)
	}
	if err != nil {
		return "", err
	}
	defer st.close()
	if err := st.checkAbsent(); err != nil {
		return "", err
	}

	token, source, err := c.credential(ctx)
	if err != nil {
		return "", err
	}
	log := c.Log
	if log == nil {
		log = io.Discard
	}
	if source == "" {
		_, _ = io.WriteString(log, "fetching latest release of raine/claude-code-proxy...\n")
	} else {
		_, _ = io.WriteString(log, "fetching latest release of raine/claude-code-proxy (authenticated via "+source+")...\n")
	}

	start, err := url.Parse(metadataURL)
	if err != nil {
		return "", err
	}
	body, err := c.fetch(ctx, start, metadataBudget, getSpec{accept: githubMedia, bearer: token}, max.metadata, "metadata", func(status int) error {
		return apiRefusal(status, source)
	})
	if err != nil {
		return "", err
	}
	tag, assets, ok := parseMetadata(body)
	if !ok {
		return "", errInvalidMetadata
	}
	stem := proxyName + "-" + goos + "-" + goarch
	asset, checksumAsset := stem+".tar.gz", stem+".sha256"
	archiveRaw, ok := findAsset(assets, asset)
	if !ok {
		return "", fmt.Errorf("no asset %s in release %s", asset, displayTag(tag))
	}
	checksumRaw, ok := findAsset(assets, checksumAsset)
	if !ok {
		return "", fmt.Errorf("missing required checksum asset %s; refusing to install", checksumAsset)
	}
	checksumURL, err := parseDownloadURL(checksumRaw)
	if err != nil {
		return "", err
	}
	archiveURL, err := parseDownloadURL(archiveRaw)
	if err != nil {
		return "", err
	}

	sum, err := c.fetch(ctx, checksumURL, checksumBudget, getSpec{}, max.checksum, "checksum", func(status int) error {
		return fmt.Errorf("checksum download failed with %d", status)
	})
	if err != nil {
		return "", err
	}
	want, ok := parseChecksum(sum, asset)
	if !ok {
		return "", fmt.Errorf("invalid checksum for %s; refusing to install", asset)
	}

	_, _ = io.WriteString(log, "downloading "+asset+" ("+displayTag(tag)+")...\n")
	download, err := st.createTemp(".claude-code-proxy-download-")
	if err != nil {
		return "", err
	}
	defer func() { _ = st.discard(download) }()
	got, err := c.download(ctx, archiveURL, max.archive, download.f)
	if err != nil {
		return "", err
	}
	if got != want {
		return "", fmt.Errorf("sha256 mismatch: expected %s, got %s", want, got)
	}
	_, _ = io.WriteString(log, "sha256 verified\n")

	if _, err := download.f.Seek(0, io.SeekStart); err != nil {
		return "", fmt.Errorf("read release download: %w", err)
	}
	var candidate *tempFile
	defer func() { _ = st.discard(candidate) }()
	found, err := extract(ctx, download.f, max, func() (io.Writer, error) {
		t, err := st.createTemp(".claude-code-proxy-")
		if err != nil {
			return nil, err
		}
		candidate = t
		return t.f, nil
	})
	if err != nil {
		return "", err
	}
	if !found {
		return "", fmt.Errorf("extracted, but %s not found in %s", proxyName, stageDir)
	}
	if err := st.discard(download); err != nil {
		return "", fmt.Errorf("remove release download: %w", err)
	}
	return st.publish(ctx, candidate, syncFile)
}

// StageProxy verifies one archive and returns the absolute path of its new staged executable.
//
// While a call runs, the caller must keep every other writer, including other processes of the same user, out of
// the staging directory: the function takes no lock and guarantees nothing against them.
func (c Client) StageProxy(ctx context.Context, stageDir, goos, goarch string) (string, error) {
	return c.stageProxy(ctx, stageDir, goos, goarch, defaultLimits, (*os.File).Sync)
}

// StageProxyAt verifies one archive using the borrowed staging directory rather than reopening its pathname.
// The guard revalidates the caller's directory bindings before each new staging effect.
func (c Client) StageProxyAt(ctx context.Context, dir *os.File, goos, goarch string, guard func() error) (string, error) {
	if dir == nil || guard == nil {
		return "", errInvalidStage
	}
	return c.stageProxyIn(ctx, dir.Name(), goos, goarch, defaultLimits, (*os.File).Sync, dir, guard)
}

// credential returns the bearer for the API request and the name of its source, or two empty strings for an
// anonymous request. Its only error is the parent's own.
func (c Client) credential(ctx context.Context) (token, source string, err error) {
	for _, name := range []string{"GH_TOKEN", "GITHUB_TOKEN"} {
		if value := jsTrim(lookupEnv(c.Environ, name)); value != "" {
			return value, name, nil
		}
	}
	token, err = ghToken(ctx, c.Environ)
	if err != nil || token == "" {
		return "", "", err
	}
	return token, "gh auth token", nil
}

// lookupEnv returns the last value of key in environ, the entry a child process would see.
func lookupEnv(environ []string, key string) string {
	value := ""
	for _, kv := range environ {
		if k, v, ok := strings.Cut(kv, "="); ok && k == key {
			value = v
		}
	}
	return value
}

// isJSSpace reports whether r is white space or a line terminator to JavaScript's String.prototype.trim.
func isJSSpace(r rune) bool {
	return unicode.Is(unicode.Zs, r) || strings.ContainsRune("\t\n\v\f\r", r) || r == 0x2028 || r == 0x2029 || r == 0xFEFF
}

// jsTrim trims s as JavaScript's String.prototype.trim does.
func jsTrim(s string) string { return strings.TrimFunc(s, isJSSpace) }

// displayTag renders a release tag for a message or a log line: an ordinary tag (1 to 128 ASCII letters, digits
// and ".", "_", "+", "-") as it is, any other as a fixed placeholder, so that no line break and no URL text
// from the metadata reaches a diagnostic.
func displayTag(tag string) string {
	if len(tag) > 128 {
		return "(unusual tag not shown)"
	}
	for i := range len(tag) {
		if !ordinaryTagByte(tag[i]) {
			return "(unusual tag not shown)"
		}
	}
	return tag
}

// ordinaryTagByte reports whether c may appear in a tag that is shown as it is.
func ordinaryTagByte(c byte) bool {
	switch {
	case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9':
		return true
	}
	return strings.IndexByte("._+-", c) >= 0
}

// getSpec is what one GET adds to its requests: the metadata media type, and a bearer that only requests to the
// credentialed authority carry, until a hop goes anywhere else.
type getSpec struct {
	accept string
	bearer string
}

// fetch runs one bounded GET within budget and returns at most limit bytes of its 200 body. A body longer than
// limit is refused after reading limit+1 bytes; refuse builds the error for any other final status. A parent
// that has ended, then an expired budget, wins over the body once it is read.
func (c Client) fetch(parent context.Context, u *url.URL, budget time.Duration, spec getSpec, limit int64, what string, refuse func(status int) error) ([]byte, error) {
	req, cancel := newRequest(parent, budget)
	defer cancel()
	resp, err := c.get(req, u, spec)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, refuse(resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, req.failure()
	}
	if err := req.done(); err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("release %s exceeds limit", what)
	}
	return data, nil
}

// download streams the archive's 200 body into dst within the archive budget and returns the lowercase SHA-256
// of the compressed bytes it wrote. A body longer than limit is refused after reading limit+1 bytes. A parent
// that has ended, then an expired budget, wins over the body once it is read.
func (c Client) download(parent context.Context, u *url.URL, limit int64, dst io.Writer) (string, error) {
	req, cancel := newRequest(parent, archiveBudget)
	defer cancel()
	resp, err := c.get(req, u, getSpec{})
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("download failed with %d", resp.StatusCode)
	}
	hash := sha256.New()
	body := &readRecorder{r: io.LimitReader(resp.Body, limit+1)}
	n, err := io.Copy(io.MultiWriter(dst, hash), body)
	if body.err != nil {
		return "", req.failure()
	}
	if err := req.done(); err != nil {
		return "", err
	}
	if err != nil {
		return "", fmt.Errorf("write release download: %w", err)
	}
	if n > limit {
		return "", errors.New("release archive exceeds limit")
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

// readRecorder keeps the first read error other than io.EOF, so a failed read is told apart from a failed write.
type readRecorder struct {
	r   io.Reader
	err error
}

func (r *readRecorder) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) && r.err == nil {
		r.err = err
	}
	return n, err
}

// get sends the GET of u and follows each 300 to 399 answer that has a nonempty Location itself, at most
// maxRequests requests in all, all within the request's context. Every target is checked before it is sent. A
// parent that has ended, then the request's own elapsed deadline, wins over any response. It returns the first other response, whose body the caller
// closes. No error carries a URL: a transport failure is the parent's own
// error, the request timeout or the generic request failure.
func (c Client) get(req request, u *url.URL, spec getSpec) (*http.Response, error) {
	transport := http.DefaultTransport
	if c.HTTP != nil && c.HTTP.Transport != nil {
		transport = c.HTTP.Transport
	}
	bearer := spec.bearer
	for n := 1; ; n++ {
		hreq, err := http.NewRequestWithContext(req.ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return nil, errInvalidURL
		}
		hreq.Header.Set("User-Agent", userAgent)
		// The archive digest is over the bytes the server sent, so the transport must not decode them.
		hreq.Header.Set("Accept-Encoding", "identity")
		if spec.accept != "" {
			hreq.Header.Set("Accept", spec.accept)
		}
		// Once a hop goes anywhere but the credentialed authority, the bearer is gone for the rest of this GET.
		if bearer != "" && !credentialed(u) {
			bearer = ""
		}
		if bearer != "" {
			hreq.Header.Set("Authorization", "Bearer "+bearer)
		}
		resp, err := transport.RoundTrip(hreq)
		if err != nil {
			return nil, req.failure()
		}
		if err := req.done(); err != nil {
			_ = resp.Body.Close()
			return nil, err
		}
		location := resp.Header.Get("Location")
		if resp.StatusCode < 300 || resp.StatusCode > 399 || location == "" {
			return resp, nil
		}
		_ = resp.Body.Close()
		if n == maxRequests {
			return nil, errTooManyRedirects
		}
		if u, err = resolveRedirect(u, location); err != nil {
			return nil, err
		}
	}
}

// request is one GET's context together with the absolute deadline of its own budget.
type request struct {
	parent, ctx context.Context
	deadline    time.Time
}

// newRequest starts a GET's budget: its deadline is taken now, on the monotonic clock, and its context ends at
// that deadline or with the parent.
func newRequest(parent context.Context, budget time.Duration) (request, context.CancelFunc) {
	deadline := time.Now().Add(budget)
	ctx, cancel := context.WithDeadlineCause(parent, deadline, errTimedOut)
	return request{parent: parent, ctx: ctx, deadline: deadline}, cancel
}

// done judges by the clock whether the GET is still in time. It returns the parent's own error when the parent
// was cancelled or its deadline, no later than the GET's own, has passed; then the request timeout when the GET's
// own deadline has passed, even before its context has been cancelled; and nil otherwise.
func (r request) done() error {
	if err := r.parent.Err(); err != nil {
		return err
	}
	now := time.Now()
	if pd, ok := r.parent.Deadline(); ok && !now.Before(pd) && !pd.After(r.deadline) {
		return context.DeadlineExceeded
	}
	if !now.Before(r.deadline) || errors.Is(context.Cause(r.ctx), errTimedOut) {
		return errTimedOut
	}
	return nil
}

// failure classifies a transport or body error the way done judges time, so that an error that arrives after the
// deadline is the timeout; any other is the generic failure, which names no URL.
func (r request) failure() error {
	if err := r.done(); err != nil {
		return err
	}
	return errRequestFailed
}

// credentialedHost is the only host name that may receive the bearer, over https on port 443.
const credentialedHost = "api.github.com"

// credentialed reports whether u is https on port 443 to an ASCII host name equal to credentialedHost under ASCII
// case folding. A host name with any non-ASCII byte never matches, whatever the transport would make of it.
func credentialed(u *url.URL) bool {
	if port := u.Port(); u.Scheme != "https" || (port != "" && port != "443") {
		return false
	}
	host := u.Hostname()
	if len(host) != len(credentialedHost) {
		return false
	}
	for i := range len(host) {
		c := host[i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != credentialedHost[i] {
			return false
		}
	}
	return true
}

// parseDownloadURL parses a selected asset URL and requires it to be a download URL.
func parseDownloadURL(raw string) (*url.URL, error) {
	if strings.Contains(raw, "#") {
		return nil, errInvalidURL
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, errInvalidURL
	}
	return checkDownloadURL(u)
}

// resolveRedirect resolves a Location value against the URL that answered it and requires a download URL.
func resolveRedirect(base *url.URL, location string) (*url.URL, error) {
	if strings.Contains(location, "#") {
		return nil, errInvalidURL
	}
	ref, err := url.Parse(location)
	if err != nil {
		return nil, errInvalidURL
	}
	return checkDownloadURL(base.ResolveReference(ref))
}

// checkDownloadURL accepts an absolute https URL with a host name and without userinfo or fragment.
func checkDownloadURL(u *url.URL) (*url.URL, error) {
	if u.Scheme != "https" || u.Opaque != "" || u.User != nil || u.Hostname() == "" || u.Fragment != "" || u.RawFragment != "" {
		return nil, errInvalidURL
	}
	return u, nil
}

// apiRefusal is the error for a final metadata status other than 200.
func apiRefusal(status int, source string) error {
	msg := "GitHub API returned " + strconv.Itoa(status)
	switch {
	case source != "":
		msg += " using the token from " + source + "; check that it is valid for github.com"
	case status == http.StatusForbidden || status == http.StatusTooManyRequests:
		msg += ": unauthenticated requests are rate limited. Set GH_TOKEN or run `gh auth login`, then retry"
	}
	return errors.New(msg)
}

// releaseAsset is one well-typed element of the release's assets.
type releaseAsset struct{ name, url string }

// parseMetadata decodes exactly one JSON object with a nonempty string tag_name and an array assets whose every
// element is an object with string name and browser_download_url. Other members are ignored.
func parseMetadata(data []byte) (string, []releaseAsset, bool) {
	var doc jsontext.Value
	if err := json.Unmarshal(data, &doc); err != nil || doc.Kind() != '{' {
		return "", nil, false
	}
	var fields struct {
		Tag    jsontext.Value `json:"tag_name"`
		Assets jsontext.Value `json:"assets"`
	}
	if err := json.Unmarshal(doc, &fields); err != nil || fields.Tag.Kind() != '"' || fields.Assets.Kind() != '[' {
		return "", nil, false
	}
	var tag string
	if err := json.Unmarshal(fields.Tag, &tag); err != nil || tag == "" {
		return "", nil, false
	}
	var items []jsontext.Value
	if err := json.Unmarshal(fields.Assets, &items); err != nil {
		return "", nil, false
	}
	assets := make([]releaseAsset, 0, len(items))
	for _, item := range items {
		var raw struct {
			Name jsontext.Value `json:"name"`
			URL  jsontext.Value `json:"browser_download_url"`
		}
		if item.Kind() != '{' || json.Unmarshal(item, &raw) != nil || raw.Name.Kind() != '"' || raw.URL.Kind() != '"' {
			return "", nil, false
		}
		var a releaseAsset
		if json.Unmarshal(raw.Name, &a.name) != nil || json.Unmarshal(raw.URL, &a.url) != nil {
			return "", nil, false
		}
		assets = append(assets, a)
	}
	return tag, assets, true
}

// findAsset returns the URL of the first asset named exactly name.
func findAsset(assets []releaseAsset, name string) (string, bool) {
	for _, a := range assets {
		if a.name == name {
			return a.url, true
		}
	}
	return "", false
}

// parseChecksum reads a checksum file: after JavaScript's trim, exactly 64 ASCII hex digits, optionally followed
// by at least one space or tab, an optional star and one name without CR or LF whose trimmed value is asset. It
// returns the digest in lowercase.
func parseChecksum(data []byte, asset string) (string, bool) {
	s := jsTrim(string(data))
	if len(s) < sha256.Size*2 {
		return "", false
	}
	digest, rest := s[:sha256.Size*2], s[sha256.Size*2:]
	if _, err := hex.DecodeString(digest); err != nil {
		return "", false
	}
	if rest != "" {
		name := strings.TrimLeft(rest, " \t")
		if len(name) == len(rest) {
			return "", false
		}
		name = strings.TrimPrefix(name, "*")
		if strings.ContainsAny(name, "\r\n") || jsTrim(name) != asset {
			return "", false
		}
	}
	return strings.ToLower(digest), true
}

// expandedReader counts the whole decompressed stream against its ceiling, reads at most one byte past it, and
// stops at the parent's end. Its refusals are sticky, so whatever the tar reader makes of them, the caller
// reports the cause.
type expandedReader struct {
	ctx   context.Context
	r     io.Reader
	n     int64
	limit int64
	over  bool
}

func (e *expandedReader) Read(p []byte) (int, error) {
	if err := e.ctx.Err(); err != nil {
		return 0, err
	}
	if e.over {
		return 0, errExpandedLimit
	}
	// Read no more than the remaining budget plus the one byte that detects an excess.
	if room := e.limit - e.n + 1; int64(len(p)) > room {
		p = p[:room]
	}
	n, err := e.r.Read(p)
	e.n += int64(n)
	if e.n > e.limit {
		e.over = true
		return n, errExpandedLimit
	}
	return n, err
}

// extract reads the gzip-compressed tar stream src to the end of its gzip trailer. Every entry's type and name
// are validated before its basename is looked at; only the bytes of the one regular claude-code-proxy go to the
// writer create returns, and no other entry creates anything. It reports whether that candidate was found.
func extract(ctx context.Context, src io.Reader, lim limits, create func() (io.Writer, error)) (bool, error) {
	ex := &expandedReader{ctx: ctx, limit: lim.expanded}
	fail := func(err error) (bool, error) {
		switch {
		case ctx.Err() != nil:
			return false, ctx.Err()
		case ex.over:
			return false, errExpandedLimit
		}
		return false, err
	}
	zr, err := gzip.NewReader(src)
	if err != nil {
		return fail(errInvalidArchive)
	}
	defer func() { _ = zr.Close() }()
	ex.r = zr
	tr := tar.NewReader(ex)
	found := false
	for entries := 1; ; entries++ {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fail(errInvalidArchive)
		}
		if entries > lim.entries {
			return false, errEntryLimit
		}
		candidate, ok := checkMember(hdr)
		if !ok {
			return false, errInvalidArchive
		}
		if !candidate {
			continue
		}
		if found {
			return false, errInvalidArchive
		}
		found = true
		dst, err := create()
		if err != nil {
			return false, err
		}
		out := &candidateWriter{ctx: ctx, w: dst, left: lim.expanded}
		member := &readRecorder{r: tr}
		n, err := io.Copy(out, member)
		switch {
		case ctx.Err() != nil:
			return false, ctx.Err()
		case out.over:
			return false, errExpandedLimit
		case member.err != nil || (err == nil && n != hdr.Size):
			return fail(errInvalidArchive)
		case err != nil:
			return false, fmt.Errorf("write staged proxy: %w", err)
		}
	}
	// The bytes after the end-of-archive blocks belong to the stream: read them to the gzip trailer, which
	// verifies the checksum and length of everything before it.
	if _, err := io.Copy(io.Discard, ex); err != nil {
		return fail(errInvalidArchive)
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return found, nil
}

// candidateWriter bounds what the candidate receives by the expanded ceiling and stops at the parent's end, on its
// own count, whatever the tar reader produces from fewer decompressed bytes.
type candidateWriter struct {
	ctx  context.Context
	w    io.Writer
	left int64
	over bool
}

func (c *candidateWriter) Write(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	if int64(len(p)) > c.left {
		c.over = true
		return 0, errExpandedLimit
	}
	c.left -= int64(len(p))
	return c.w.Write(p)
}

// checkMember accepts a directory or ordinary regular-file entry whose name is relative, has no empty, "." or
// ".." component after an optional leading "./" (a directory may also end in "/" or be "." itself), and reports
// whether it is a regular file whose basename is claude-code-proxy. A sparse entry is refused: the old GNU sparse
// type, and any entry with GNU sparse PAX records, which the tar reader would otherwise return as a regular file.
// Other PAX records are allowed.
func checkMember(hdr *tar.Header) (candidate, ok bool) {
	for key := range hdr.PAXRecords {
		if strings.HasPrefix(key, "GNU.sparse.") {
			return false, false
		}
	}
	var dir bool
	switch hdr.Typeflag {
	case tar.TypeDir:
		dir = true
	case tar.TypeReg:
	default:
		return false, false
	}
	name := hdr.Name
	if name == "" || strings.HasPrefix(name, "/") {
		return false, false
	}
	if dir {
		if name = strings.TrimSuffix(name, "/"); name == "." {
			return false, true
		}
	}
	parts := strings.Split(strings.TrimPrefix(name, "./"), "/")
	for _, part := range parts {
		if part == "" || part == "." || part == ".." {
			return false, false
		}
	}
	return !dir && parts[len(parts)-1] == proxyName, true
}
