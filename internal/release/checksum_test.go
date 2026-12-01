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

//go:build linux || darwin

package release

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

const (
	relTInvalidChecksum = "invalid checksum for claude-code-proxy-linux-amd64.tar.gz; refusing to install"
	// relTUnextracted is an archive body that is never a gzip stream; only its digest matters.
	relTUnextracted       = "fixture archive that is never extracted\n"
	relTUnextractedDigest = "7c323d1eaf80f012620db371e889a691b79be0e561675370d8c835de57ac3b29"
	relTSecondArchiveURL  = "https://objects.githubusercontent.com/second/archive"
	relTSecondChecksumURL = "https://objects.githubusercontent.com/second/checksum"
)

// relTChecksumCase is one row of TestChecksumGate. wantLog holds the lines the log must contain in order.
type relTChecksumCase struct {
	// checksum is a template: <hex> and <HEX> are the archive digest in lower and upper case, <hex63> its
	// first 63 digits and <asset> its name.
	checksum string
	// archive replaces the ordinary archive when set.
	archive []byte
	// assets replace the ordinary asset list when set.
	assets [][2]string
	// extra routes are served beside the ordinary ones.
	extra        func(t *testing.T, w *relTWorld)
	wantErr      string
	wantRequests []string
	// prefixOK accepts any nonempty prefix of wantRequests: the contract leaves open whether a selected
	// archive URL is validated before or after the checksum request.
	prefixOK bool
	wantLog  string
}

func TestChecksumGate(t *testing.T) {
	t.Parallel()
	metaOnly := []string{relTMetadataURL}
	untilChecksum := []string{relTMetadataURL, relTChecksumURL}
	all := []string{relTMetadataURL, relTChecksumURL, relTArchiveURL}
	tests := map[string]relTChecksumCase{
		// Catches an implementation that hashes the tar payload instead of the compressed bytes, or that does not
		// accept the ordinary two-space separator.
		"success: digest, two spaces and the asset name": {
			checksum: "<hex>  <asset>\n", wantRequests: all, wantLog: relTLogSuccess,
		},
		// Catches an implementation that accepts lowercase hex digits only.
		"success: uppercase hex digits": {
			checksum: "<HEX>  <asset>", wantRequests: all, wantLog: relTLogSuccess,
		},
		// Catches an implementation that requires a file name.
		"success: digest alone": {
			checksum: "<hex>\n", wantRequests: all, wantLog: relTLogSuccess,
		},
		// Catches an implementation that refuses the binary-mode star.
		"success: one space and a star": {
			checksum: "<hex> *<asset>", wantRequests: all, wantLog: relTLogSuccess,
		},
		// Catches an implementation that accepts only spaces as the separator.
		"success: a tab and a star": {
			checksum: "<hex>\t*<asset>", wantRequests: all, wantLog: relTLogSuccess,
		},
		// Catches an implementation that compares the name without trimming it.
		"success: the name is trimmed after the star": {
			checksum: "<hex> * <asset>", wantRequests: all, wantLog: relTLogSuccess,
		},
		// Catches an implementation that does not trim outer ASCII whitespace.
		"success: outer ASCII whitespace is trimmed": {
			checksum: "  \r\n <hex> \t <asset> \r\n\t", wantRequests: all, wantLog: relTLogSuccess,
		},
		// Catches an implementation that trims with Go's TrimSpace: JavaScript trim removes a byte order mark,
		// which TrimSpace keeps, and an ideographic space.
		"success: a leading byte order mark and a trailing ideographic space are trimmed": {
			checksum: "\ufeff<hex>  <asset>\u3000", wantRequests: all, wantLog: relTLogSuccess,
		},
		// Catches an implementation that trims with Go's TrimSpace: JavaScript trim keeps U+0085, which TrimSpace
		// removes, so the digest is followed by a character that is not a separator.
		"error: a trailing next-line character is not trimmed": {
			checksum: "<hex>\u0085", wantErr: relTInvalidChecksum, wantRequests: untilChecksum, wantLog: relTLogFetch,
		},
		// Catches an implementation that trims U+0085 before the digest.
		"error: a leading next-line character is not trimmed": {
			checksum: "\u0085<hex>  <asset>", wantErr: relTInvalidChecksum, wantRequests: untilChecksum, wantLog: relTLogFetch,
		},
		// Catches an implementation that accepts a name glued to the digest.
		"error: no separator before the star": {
			checksum: "<hex>*<asset>", wantErr: relTInvalidChecksum, wantRequests: untilChecksum, wantLog: relTLogFetch,
		},
		// Catches an implementation that takes the first 64 characters of a longer run of hex digits.
		"error: sixty-five hex digits": {
			checksum: "<hex>a  <asset>", wantErr: relTInvalidChecksum, wantRequests: untilChecksum, wantLog: relTLogFetch,
		},
		// Catches an implementation that does not count the digits.
		"error: sixty-three hex digits": {
			checksum: "<hex63>  <asset>", wantErr: relTInvalidChecksum, wantRequests: untilChecksum, wantLog: relTLogFetch,
		},
		// Catches an implementation that accepts a non-hex digit.
		"error: a non-hex digit": {
			checksum: strings.Repeat("g", 64) + "  <asset>", wantErr: relTInvalidChecksum, wantRequests: untilChecksum, wantLog: relTLogFetch,
		},
		// Catches an implementation that does not compare the name with the asset.
		"error: another asset's name": {
			checksum: "<hex>  claude-code-proxy-darwin-arm64.tar.gz", wantErr: relTInvalidChecksum, wantRequests: untilChecksum, wantLog: relTLogFetch,
		},
		// Catches an implementation that accepts a name with an embedded carriage return.
		"error: a carriage return inside the name": {
			checksum: "<hex>  <asset>\rtrailer", wantErr: relTInvalidChecksum, wantRequests: untilChecksum, wantLog: relTLogFetch,
		},
		// Catches an implementation that reads only the first line.
		"error: a second line": {
			checksum: "<hex>\n<hex>  <asset>", wantErr: relTInvalidChecksum, wantRequests: untilChecksum, wantLog: relTLogFetch,
		},
		// Catches an implementation that treats a lone star as an empty name.
		"error: a star without a name": {
			checksum: "<hex>  *", wantErr: relTInvalidChecksum, wantRequests: untilChecksum, wantLog: relTLogFetch,
		},
		// Catches an implementation that accepts an empty checksum file.
		"error: an empty file": {
			checksum: " \n", wantErr: relTInvalidChecksum, wantRequests: untilChecksum, wantLog: relTLogFetch,
		},
		// Catches an implementation that compares the digest case-sensitively or prints it as received.
		"error: a mismatch is reported in lowercase": {
			checksum: strings.Repeat("A", 64) + "  <asset>", archive: []byte(relTUnextracted),
			wantErr:      "sha256 mismatch: expected " + strings.Repeat("a", 64) + ", got " + relTUnextractedDigest,
			wantRequests: all, wantLog: relTLogFetch + relTLogDownload,
		},
		// Catches an implementation that compares the digest only when extraction fails: this archive is valid and
		// installable, and only its digest is wrong.
		"error: a valid archive with a wrong digest is refused before extraction": {
			checksum:     strings.Repeat("b", 64) + "  <asset>",
			wantErr:      "sha256 mismatch: expected " + strings.Repeat("b", 64) + ", got <hex>",
			wantRequests: all, wantLog: relTLogFetch + relTLogDownload,
		},
		// Catches an implementation that downloads the archive before the checksum file was fetched.
		"error: a checksum refusal stops before the archive": {
			extra:   func(t *testing.T, w *relTWorld) { w.route(relTChecksumURL, relTStatus(http.StatusNotFound)) },
			wantErr: "checksum download failed with 404", wantRequests: untilChecksum, wantLog: relTLogFetch,
		},
		// Catches an implementation that accepts a non-200 archive response.
		"error: an archive refusal": {
			checksum: "<hex>  <asset>",
			extra:    func(t *testing.T, w *relTWorld) { w.route(relTArchiveURL, relTStatus(http.StatusInternalServerError)) },
			wantErr:  "download failed with 500", wantRequests: all, wantLog: relTLogFetch + relTLogDownload,
		},
		// Catches an implementation that selects the last asset of a duplicated name.
		"success: the first of duplicated archive and checksum assets is used": {
			checksum: "<hex>  <asset>",
			assets: [][2]string{
				{relTAsset, relTArchiveURL},
				{relTChecksumAsset, relTChecksumURL},
				{relTAsset, relTSecondArchiveURL},
				{relTChecksumAsset, relTSecondChecksumURL},
			},
			extra: func(t *testing.T, w *relTWorld) {
				w.route(relTSecondArchiveURL, relTBody(relTArchive(t)))
				w.route(relTSecondChecksumURL, relTBody([]byte(relTChecksum(relTArchive(t), relTAsset))))
			},
			wantRequests: all, wantLog: relTLogSuccess,
		},
		// Catches an implementation that matches names by prefix or case-insensitively.
		"success: only the exact asset names are selected": {
			checksum: "<hex>  <asset>",
			assets: [][2]string{
				{relTAsset + ".sig", relTSecondArchiveURL},
				{"Claude-Code-Proxy-Linux-Amd64.tar.gz", relTSecondArchiveURL},
				{relTAsset + ".sha256", relTSecondChecksumURL},
				{relTChecksumAsset, relTChecksumURL},
				{relTAsset, relTArchiveURL},
			},
			wantRequests: all, wantLog: relTLogSuccess,
		},
		// Catches an implementation that validates the URLs of assets it does not select.
		"success: an unselected asset with an http URL is ignored": {
			checksum:     "<hex>  <asset>",
			assets:       append(slices.Clone(relTStandardAssets), [2]string{"notes.txt", "http://objects.githubusercontent.com/notes"}),
			wantRequests: all, wantLog: relTLogSuccess,
		},
		// Catches an implementation that does not report the absent archive asset with the release tag.
		"error: no archive asset": {
			assets:  [][2]string{{relTChecksumAsset, relTChecksumURL}},
			wantErr: "no asset claude-code-proxy-linux-amd64.tar.gz in release v1.2.3", wantRequests: metaOnly, wantLog: relTLogFetch,
		},
		// Catches an implementation that names the checksum after the whole archive name instead of its stem.
		"error: only an archive-name checksum asset": {
			assets:  [][2]string{{relTAsset, relTArchiveURL}, {relTAsset + ".sha256", relTChecksumURL}},
			wantErr: "missing required checksum asset claude-code-proxy-linux-amd64.sha256; refusing to install", wantRequests: metaOnly, wantLog: relTLogFetch,
		},
		// Catches an implementation that looks for the checksum before the archive.
		"error: neither asset reports the archive": {
			assets:  [][2]string{{"notes.txt", "https://objects.githubusercontent.com/notes"}},
			wantErr: "no asset claude-code-proxy-linux-amd64.tar.gz in release v1.2.3", wantRequests: metaOnly, wantLog: relTLogFetch,
		},
		// Catches an implementation that follows a selected http archive URL, or prints the URL.
		"error: a selected http archive URL": {
			checksum: "<hex>  <asset>",
			assets:   [][2]string{{relTAsset, "http://objects.githubusercontent.com/download/archive"}, {relTChecksumAsset, relTChecksumURL}},
			wantErr:  relTInvalidURL, wantRequests: untilChecksum, prefixOK: true,
		},
	}
	badChecksumURLs := map[string]string{
		"an http checksum URL":             "http://objects.githubusercontent.com/download/checksum",
		"a relative checksum URL":          "/download/checksum",
		"a checksum URL with userinfo":     "https://user:pass@objects.githubusercontent.com/download/checksum",
		"a checksum URL with a fragment":   "https://objects.githubusercontent.com/download/checksum#part",
		"a checksum URL without host name": "https:///download/checksum",
		"an ftp checksum URL":              "ftp://objects.githubusercontent.com/download/checksum",
		"an empty checksum URL":            "",
	}
	for what, url := range badChecksumURLs {
		// Catches an implementation that requests a selected URL that is not absolute https with a host name and
		// without userinfo or fragment.
		tests["error: "+what] = relTChecksumCase{
			checksum:     "<hex>  <asset>",
			assets:       [][2]string{{relTAsset, relTArchiveURL}, {relTChecksumAsset, url}},
			wantErr:      relTInvalidURL,
			wantRequests: metaOnly,
			wantLog:      relTLogFetch,
		}
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := relTNewWorld(t)
			archive := tt.archive
			if archive == nil {
				archive = relTArchive(t)
			}
			checksum := relTReplace(tt.checksum, archive)
			assets := tt.assets
			if assets == nil {
				assets = relTStandardAssets
			}
			w.route(relTMetadataURL, relTBody(relTMetadata(t, relTTag, assets...)))
			w.route(relTChecksumURL, relTBody([]byte(checksum)))
			w.route(relTArchiveURL, relTBody(archive))
			if tt.extra != nil {
				tt.extra(t, w)
			}
			stage := relTStage(t)
			bystanders := relTBystanders(t, stage)
			log := &relTLog{}
			path, err := relTRun(t, relTCall{client: w.client(t, relTEnviron(t), log), stage: stage})
			relTCheckResult(t, stage, path, err, relTReplace(tt.wantErr, archive))
			got := w.seenURLs()
			if tt.prefixOK && len(got) > 0 && len(got) <= len(tt.wantRequests) {
				if diff := gocmp.Diff(tt.wantRequests[:len(got)], got); diff != "" {
					t.Errorf("requests (-want prefix +got):\n%s", diff)
				}
			} else if diff := gocmp.Diff(tt.wantRequests, got); diff != "" {
				t.Errorf("requests (-want +got):\n%s", diff)
			}
			w.checkGets(t)
			// wantLog is exactly the progress the outcome proves; a row that accepts either validation point of the
			// archive URL forbids only the verified line, and still searches every log line for planted markers.
			unreached := relTUnreached(tt.wantLog)
			if tt.prefixOK {
				unreached = relTMilestoneVerified
			}
			relTCheckLog(t, log.String(), tt.wantLog, unreached...)
			want := bystanders
			if tt.wantErr == "" {
				want = relTWith(bystanders, map[string]relTNode{relTProxyName: relTStaged})
			}
			relTCheckStage(t, stage, want)
		})
	}
}
