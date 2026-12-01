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

//go:build process && (darwin || linux)

package catalog_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/catalog"
)

// catBndDocBound is the largest catalog document, in bytes, that the command reads as a stored catalog or
// publishes: a larger stored file is no stored catalog, and a refresh whose pretty document is larger
// writes nothing.
const catBndDocBound = 16 << 20

// catBndRows is a listing of native Grok identifiers. The landed builder turns each into one model row
// without a window. Every long row's suffix is at least 64 bytes, so its slug is cut to a fixed length and
// each further suffix byte appears twice in the pretty document (in id and in label). The short row's
// suffix stays short enough that its slug keeps it whole, so each of its suffix bytes appears three times
// (slug, id and label). Suffixes use only lowercase letters and digits and differ within their first
// characters, so no byte is escaped and no two slugs collide.
type catBndRows struct {
	long  []int // the suffix length of each long row; each starts with its four-byte tag
	short int   // the suffix length of the short row
}

// listing is the shim's model list for r.
func (r catBndRows) listing() string {
	size := 64
	for _, n := range r.long {
		size += n + 32
	}
	var b strings.Builder
	b.Grow(size + r.short)
	b.WriteString(`{"object":"list","data":[`)
	for i, n := range r.long {
		fmt.Fprintf(&b, `{"id":"claude-grok-r%03d%s"},`, i, strings.Repeat("x", n-4))
	}
	fmt.Fprintf(&b, `{"id":"claude-grok-q%s"}]}`, strings.Repeat("s", r.short-1))
	return b.String()
}

// grow returns rows whose pretty document is g bytes longer than r's: the short suffix grows by one byte
// when g is odd and by two when it is even, and the long suffixes share the rest evenly.
func (r catBndRows) grow(t *testing.T, g int) catBndRows {
	t.Helper()
	short := 2
	if g%2 != 0 {
		short = 1
	}
	extra := (g - 3*short) / 2
	if extra < 0 {
		t.Fatalf("inconclusive: the measured document leaves only %d bytes to the bound", g)
	}
	grown := catBndRows{long: slices.Clone(r.long), short: r.short + short}
	for i := range grown.long {
		grown.long[i] += extra / len(grown.long)
		if i < extra%len(grown.long) {
			grown.long[i]++
		}
	}
	return grown
}

// overByOne returns rows whose pretty and compact documents are each one byte longer than r's: three
// bytes more in the short row and two fewer in the first long row.
func (r catBndRows) overByOne() catBndRows {
	over := catBndRows{long: slices.Clone(r.long), short: r.short + 1}
	over.long[0]--
	return over
}

// catBndRead returns a regular file's bytes with the identity checks of catCLITHome.read, reading into one
// buffer of limit+1 bytes. Only "no such file" proves absence.
func catBndRead(t *testing.T, h *catCLITHome, rel string, limit int64) (data []byte, exists bool) {
	t.Helper()
	f, exists := catBndOpen(t, h, rel)
	if !exists {
		return nil, false
	}
	defer func() { _ = f.Close() }()
	data = make([]byte, limit+1)
	n, err := io.ReadFull(f, data)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
		t.Fatalf("read %s: %v", rel, err)
	}
	if int64(n) > limit {
		t.Fatalf("%s is larger than %d bytes", rel, limit)
	}
	return data[:n], true
}

// catBndDigest returns a regular file's size and SHA-256 without holding its bytes, reading at most
// limit+1 bytes.
func catBndDigest(t *testing.T, h *catCLITHome, rel string, limit int64) (size int64, sum [sha256.Size]byte, exists bool) {
	t.Helper()
	f, exists := catBndOpen(t, h, rel)
	if !exists {
		return 0, sum, false
	}
	defer func() { _ = f.Close() }()
	digest := sha256.New()
	size, err := io.Copy(digest, io.LimitReader(f, limit+1))
	if err != nil {
		t.Fatalf("read %s: %v", rel, err)
	}
	digest.Sum(sum[:0])
	return size, sum, true
}

// catBndWriteStored creates the stored catalog as doc with JSON spaces inserted before its last byte, its
// closing brace, to exactly size bytes. The padding is streamed from the shared chunk to the file and to
// SHA-256, so no buffer of that size is allocated. It returns the size and digest written.
func catBndWriteStored(t *testing.T, h *catCLITHome, rel, doc string, size int64) (int64, [sha256.Size]byte) {
	t.Helper()
	if err := h.root.MkdirAll(filepath.Dir(rel), 0o700); err != nil {
		t.Fatalf("create the state directory: %v", err)
	}
	f, err := h.root.OpenFile(rel, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("create the stored catalog: %v", err)
	}
	defer func() { _ = f.Close() }()
	digest := sha256.New()
	out := io.MultiWriter(f, digest)
	written, err := io.WriteString(out, doc[:len(doc)-1])
	total := int64(written)
	for left := size - int64(len(doc)); err == nil && left > 0; {
		n := min(left, int64(len(catBndSpaces)))
		written, err = out.Write(catBndSpaces[:n])
		total += int64(written)
		left -= n
	}
	if err == nil {
		written, err = io.WriteString(out, doc[len(doc)-1:])
		total += int64(written)
	}
	if err == nil {
		err = f.Close()
	}
	if err != nil || total != size {
		t.Fatalf("inconclusive: the stored catalog was written as %d bytes, not %d: %v", total, size, err)
	}
	var sum [sha256.Size]byte
	digest.Sum(sum[:0])
	return total, sum
}

// catBndOpen opens a regular file below the fixture's root after checking that the name still holds the
// file it looked up.
func catBndOpen(t *testing.T, h *catCLITHome, rel string) (*os.File, bool) {
	t.Helper()
	before, err := h.root.Lstat(rel)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false
	}
	if err != nil {
		t.Fatalf("look up %s: %v", rel, err)
	}
	if !before.Mode().IsRegular() {
		t.Fatalf("%s is %v, not a regular file", rel, before.Mode().Type())
	}
	f, err := h.root.Open(rel)
	if err != nil {
		t.Fatalf("open %s: %v", rel, err)
	}
	opened, err := f.Stat()
	if err != nil {
		_ = f.Close()
		t.Fatalf("stat %s: %v", rel, err)
	}
	if !os.SameFile(before, opened) {
		_ = f.Close()
		t.Fatalf("%s was replaced between lookup and open", rel)
	}
	return f, true
}

// catBndDigestRun runs the command once under catCLITBounded like catCLITRun, but passes stdout through
// SHA-256 instead of keeping it, so a run that prints a document of the bound holds no copy of it.
func catBndDigestRun(t *testing.T, h *catCLITHome, jsonOut, refresh bool) (status int, stderr string, stdout catBndOutput) {
	t.Helper()
	stdout.digest = sha256.New()
	var errOut bytes.Buffer
	call := catCLITCallFor(h, jsonOut, refresh, &stdout, &errOut)
	catCLITBounded(t, "Run", func(ctx context.Context) { status = catalog.Run(ctx, call, jsonOut, refresh) })
	return status, errOut.String(), stdout
}

// catBndOutput is a stream reduced to its length and SHA-256.
type catBndOutput struct {
	digest hash.Hash
	size   int64
}

func (o *catBndOutput) Write(p []byte) (int, error) {
	o.size += int64(len(p))
	return o.digest.Write(p)
}

// catBndCheckPrinted checks that a stream is exactly the document compact followed by LF.
func catBndCheckPrinted(t *testing.T, what string, compact []byte, got catBndOutput) {
	t.Helper()
	want := sha256.New()
	want.Write(compact)
	want.Write([]byte("\n"))
	if got.size != int64(len(compact))+1 || !bytes.Equal(want.Sum(nil), got.digest.Sum(nil)) {
		t.Errorf("%s is %d bytes with SHA-256 %x, want the compacted document and LF: %d bytes with SHA-256 %x", what, got.size, got.digest.Sum(nil), len(compact)+1, want.Sum(nil))
	}
}

// catBndCheckLine checks one log line by its fixed prefix and suffix around a nonempty reason.
func catBndCheckLine(t *testing.T, what, line, prefix, suffix string) {
	t.Helper()
	middle, ok := strings.CutPrefix(line, prefix)
	if ok {
		middle, ok = strings.CutSuffix(middle, suffix)
	}
	if !ok || strings.TrimSpace(middle) == "" {
		t.Errorf("%s = %q, want %q<a nonempty reason>%q", what, line, prefix, suffix)
	}
}

// catBndServe serves listing as catCLITServe does and, when the row ends, closes every client connection
// of both listeners before their servers close: a handler still writing a large answer to a client that
// stopped reading is woken, so each server's Close can join its handlers.
func catBndServe(t *testing.T, h *catCLITHome, listing *catCLITShim) (int, *catCLITShim) {
	t.Helper()
	port, proxy := catCLITServe(t, h, listing)
	t.Cleanup(func() {
		listing.srv.CloseClientConnections()
		proxy.srv.CloseClientConnections()
	})
	return port, proxy
}

// catBndPublication is a fresh home whose refresh published a document of exactly the bound.
type catBndPublication struct {
	home           *catCLITHome
	listing, proxy *catCLITShim
	rows           catBndRows
	compact        []byte // the published document compacted, which is what --json prints
}

// catBndPublishBound publishes a document of exactly catBndDocBound bytes in a new home. The size is not
// guessed: a first refresh in another new home of the same row publishes a small document, and the
// listing grows by the bytes that document lacks, under the rule catBndRows states. Every home of one row
// has a path of the same length, so a provider record that names a path keeps its size. The second
// publication must then be exactly the bound; any other size means that rule did not hold, and the row is
// inconclusive.
func catBndPublishBound(t *testing.T) catBndPublication {
	t.Helper()
	later := catCLITReply{status: http.StatusOK, body: `{"catalog":"proxy"}`}
	rel := filepath.Join("state", "catalog.json")

	rows := catBndRows{long: slices.Repeat([]int{64}, 64), short: 6}
	measure := catCLITNewHome(t)
	catBndServe(t, measure, catCLITHealthy(rows.listing(), later))
	if got := catCLITRun(t, measure, true, true); got.status != 0 || got.stderr != "" {
		t.Fatalf("inconclusive: the measuring refresh did not publish (status %d, stderr %q)", got.status, got.stderr)
	}
	small, _, exists := measure.read(t, rel)
	if !exists {
		t.Fatal("inconclusive: the measuring refresh published no catalog")
	}
	rows = rows.grow(t, catBndDocBound-len(small))

	h := catCLITNewHome(t)
	listing := catCLITHealthy(rows.listing(), later)
	_, proxy := catBndServe(t, h, listing)
	status, stderr, stdout := catBndDigestRun(t, h, true, true)
	if status != 0 || stderr != "" {
		t.Fatalf("a document of exactly %d bytes was not published: status %d, stderr %q", catBndDocBound, status, stderr)
	}
	data, exists := catBndRead(t, h, rel, catBndDocBound+1)
	if !exists {
		t.Fatalf("a document of exactly %d bytes was not published: no catalog file", catBndDocBound)
	}
	if len(data) != catBndDocBound {
		t.Fatalf("inconclusive: the published document is %d bytes, not exactly %d; the listing did not grow the document as measured", len(data), catBndDocBound)
	}
	// The published bytes are compacted in place, so the slice the row keeps for the reading run reuses the
	// read buffer; the compaction itself needs transient encoder storage of its own.
	compact := jsontext.Value(bytes.TrimSuffix(data, []byte("\n")))
	if err := compact.Compact(); err != nil {
		t.Fatalf("compact the published document: %v", err)
	}
	catBndCheckPrinted(t, "stdout of the publishing refresh", compact, stdout)
	return catBndPublication{home: h, listing: listing, proxy: proxy, rows: rows, compact: compact}
}

// TestCatalogDocumentBound checks the size bound of the catalog document: what the command publishes and
// what it accepts as a stored catalog.
func TestCatalogDocumentBound(t *testing.T) {
	const (
		grok  = `{"grok":{"ready":false,"state":"auth-missing","message":"stored"}}`
		later = `{"catalog":"proxy"}`
	)
	rel := filepath.Join("state", "catalog.json")

	tests := map[string]struct {
		overBound  bool // refresh over a small stored catalog with a pretty document one byte over the bound
		storedOver bool // a valid fresh stored catalog one byte over the bound, with an unhealthy shim
	}{
		// Catches a write bound that refuses a document of exactly the bound, and a read bound that refuses
		// a stored file of exactly the bound: such a stored catalog counts as none, so the second run asks
		// the shim and publishes again.
		"success: a document of exactly 16 MiB is published and read back without a request": {},
		// Catches publishing a document over the bound, and measuring the compact form instead of the pretty
		// one that is written: this document's compact form is within the bound.
		"error: a pretty document one byte over 16 MiB is not written and the stored catalog is kept": {
			overBound: true,
		},
		// Catches reading a stored catalog of any size: a fresh valid document one byte over the bound would
		// be printed without asking the shim.
		"error: a stored catalog one byte over 16 MiB counts as none": {
			storedOver: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			switch {
			case tc.storedOver:
				h := catCLITNewHome(t)
				listing := &catCLITShim{firstHealth: catCLITReply{status: http.StatusServiceUnavailable, body: `{"status":"starting"}`}}
				port, _ := catBndServe(t, h, listing)
				// A valid fresh document padded with whitespace before its closing brace; only its size can make
				// it no stored catalog. It is streamed to the file through SHA-256 from the shared padding
				// chunk, so the row holds no copy of it.
				wantSize, wantSum := catBndWriteStored(t, h, rel, catCLITDoc("4", catCLITNow(), grok, "null", "["+catCLITBuildRow+"]"), catBndDocBound+1)

				status, stderr, stdout := catBndDigestRun(t, h, true, false)

				if status != 1 {
					t.Errorf("status = %d, want 1", status)
				}
				if stdout.size != 0 {
					t.Errorf("stdout is %d bytes, want nothing under --json without a stored catalog", stdout.size)
				}
				want := catCLITExpand("model-gateway: no catalog available yet (shim /healthz on 127.0.0.1:{port} returned 503)\n", port, "", "")
				if diff := gocmp.Diff(want, stderr); diff != "" {
					t.Errorf("stderr (-want +got):\n%s", diff)
				}
				catCLITCheckRequests(t, "listing", []string{"GET /healthz"}, listing)
				size, sum, exists := catBndDigest(t, h, rel, catBndDocBound+1)
				if !exists || size != wantSize || sum != wantSum {
					t.Errorf("the stored catalog changed: exists %t, %d bytes (want %d), digest equal %t", exists, size, wantSize, sum == wantSum)
				}

			case tc.overBound:
				// The publication's document and output are dropped once the listing one byte over is derived.
				over := func() catBndRows {
					published := catBndPublishBound(t)
					if len(published.compact)+1 > catBndDocBound {
						t.Fatalf("inconclusive: the compact form of the over-bound document would be %d bytes, not within the bound", len(published.compact)+1)
					}
					return published.rows.overByOne()
				}()

				h := catCLITNewHome(t)
				stored := catCLITDoc("4", catCLITStale, grok, "null", "["+catCLITAlphaRow+"]")
				h.mustWrite(t, rel, stored, 0o600)
				catBndServe(t, h, catCLITHealthy(over.listing(), catCLITReply{status: http.StatusOK, body: later}))

				// stdout and the catalog file are compared by length and SHA-256, so a body that wrongly prints
				// or publishes the 16 MiB document fails on these comparisons, not on a read bound of the row.
				status, stderr, stdout := catBndDigestRun(t, h, true, true)

				if status != 1 {
					t.Errorf("status = %d, want 1", status)
				}
				catBndCheckPrinted(t, "stdout", []byte(stored), stdout)
				lines := strings.SplitAfter(stderr, "\n")
				if len(lines) != 3 || lines[2] != "" {
					t.Errorf("stderr = %q, want the replacement failure and the refusal, one line each", stderr[:min(len(stderr), 512)])
				} else {
					catBndCheckLine(t, "the replacement failure", lines[0], "catalog: could not replace "+h.path(rel)+" (", "); the models list stays at its previous contents\n")
					catBndCheckLine(t, "the refusal", lines[1], "model-gateway: catalog refresh did not write (", "); kept the stored catalog from "+catCLITStale+"\n")
				}
				size, sum, exists := catBndDigest(t, h, rel, catBndDocBound+1)
				if !exists || size != int64(len(stored)) || sum != sha256.Sum256([]byte(stored)) {
					t.Errorf("the stored catalog changed: exists %t, %d bytes (want %d), digest equal %t", exists, size, len(stored), sum == sha256.Sum256([]byte(stored)))
				}

			default:
				published := catBndPublishBound(t)
				listingBefore, proxyBefore := len(published.listing.seen()), len(published.proxy.seen())

				status, stderr, stdout := catBndDigestRun(t, published.home, true, false)

				if status != 0 {
					t.Errorf("status = %d, want 0; stderr %q", status, stderr)
				}
				if stderr != "" {
					t.Errorf("stderr = %q, want nothing", stderr)
				}
				catBndCheckPrinted(t, "stdout of the reading run", published.compact, stdout)
				if seen := published.listing.seen()[listingBefore:]; len(seen) != 0 {
					t.Errorf("the reading run asked the listing %q, want no request", seen)
				}
				if seen := published.proxy.seen()[proxyBefore:]; len(seen) != 0 {
					t.Errorf("the reading run asked the proxy %q, want no request", seen)
				}
			}
		})
	}
}
