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
	"fmt"
	"net/http"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

const (
	relTBearerGH     = "Bearer fixture-gh-value"
	relTBearerGitHub = "Bearer fixture-github-value"
	relTLogViaGH     = "fetching latest release of raine/claude-code-proxy (authenticated via GH_TOKEN)...\n"
	relTLogViaGitHub = "fetching latest release of raine/claude-code-proxy (authenticated via GITHUB_TOKEN)...\n"
	relTRateLimited  = ": unauthenticated requests are rate limited. Set GH_TOKEN or run `gh auth login`, then retry"
)

// relTAssetsJSON is the asset array of an ordinary release, spelled out for the schema rows.
const relTAssetsJSON = `[{"name":"` + relTAsset + `","browser_download_url":"` + relTArchiveURL + `"},` +
	`{"name":"` + relTChecksumAsset + `","browser_download_url":"` + relTChecksumURL + `"}]`

// relTHeaderCase is one row of TestReleaseHeaders. wantLog holds the lines the log must contain in order; other
// safe lines may sit between them.
type relTHeaderCase struct {
	environ      []string
	setup        func(t *testing.T, w *relTWorld, archive []byte)
	wantErr      string
	wantRequests []relTRequest
	wantLog      string
}

func TestReleaseHeaders(t *testing.T) {
	t.Parallel()
	metaHop := func(i int) string {
		if i == 0 {
			return relTMetadataURL
		}
		return fmt.Sprintf("https://api.github.com/hop/%d", i)
	}
	archiveHop := func(i int) string {
		if i == 0 {
			return relTArchiveURL
		}
		return fmt.Sprintf("https://cdn.example.test/hop/%d", i)
	}
	var (
		tenMetadataRequests, tenArchiveRequests []relTRequest
		tenMetadataHopsAndNotFound              []relTRequest
	)
	for i := range 10 {
		tenMetadataRequests = append(tenMetadataRequests, relTAPI(metaHop(i), ""))
		tenArchiveRequests = append(tenArchiveRequests, relTDownload(archiveHop(i)))
	}
	tenMetadataHopsAndNotFound = append(tenMetadataHopsAndNotFound, tenMetadataRequests...)
	tenArchiveRequests = append([]relTRequest{relTAPI(relTMetadataURL, ""), relTDownload(relTChecksumURL)}, tenArchiveRequests...)

	tests := map[string]relTHeaderCase{
		// Catches an implementation that keeps the bearer after a redirect leaves the API origin, restores it when a
		// later hop returns there, sends it on an asset at the API origin, follows only a list of redirect codes
		// (300, 304 and 399 are on no common list), compares raw authorities so an explicit :443 looks like another
		// origin, resolves Location against the first URL instead of the previous one, uses another method than GET,
		// sends an extra or empty Authorization value, drops the metadata Accept header on a redirect or asks for the
		// GitHub media type on an asset.
		"success: a GH_TOKEN bearer reaches only the API origin across every hop": {
			environ: []string{"GH_TOKEN=  fixture-gh-value \n", "GITHUB_TOKEN=fixture-github-value"},
			setup: func(t *testing.T, w *relTWorld, archive []byte) {
				w.route(relTMetadataURL, relTRedirect(http.StatusFound, "latest-moved"))
				w.route(relTMetadataURL+"-moved", relTRedirect(399, "https://api.github.com:443/meta-default-port"))
				w.route("https://api.github.com/meta-default-port", relTRedirect(http.StatusMultipleChoices, "https://mirror.example.test/meta"))
				w.route("https://mirror.example.test/meta", relTRedirect(http.StatusNotModified, "https://api.github.com/meta-final"))
				w.route("https://api.github.com/meta-final", relTBody(relTMetadata(t, relTTag,
					[2]string{relTAsset, "https://objects.githubusercontent.com/a/archive?X-Amz-Signature=fixture-signature"},
					[2]string{relTChecksumAsset, "https://api.github.com/assets/sum"})))
				w.route("https://api.github.com/assets/sum", relTRedirect(http.StatusSeeOther, "../sum-final"))
				w.route("https://api.github.com/sum-final", relTBody([]byte(relTChecksum(archive, relTAsset))))
				w.route("https://objects.githubusercontent.com/a/archive?X-Amz-Signature=fixture-signature", relTRedirect(http.StatusTemporaryRedirect, "//cdn.example.test/blob"))
				w.route("https://cdn.example.test/blob", relTRedirect(http.StatusPermanentRedirect, "/final"))
				w.route("https://cdn.example.test/final", relTBody(archive))
			},
			wantRequests: []relTRequest{
				relTAPI(relTMetadataURL, relTBearerGH),
				relTAPI(relTMetadataURL+"-moved", relTBearerGH),
				relTAPI("https://api.github.com/meta-default-port", relTBearerGH),
				relTAPI("https://mirror.example.test/meta", ""),
				relTAPI("https://api.github.com/meta-final", ""),
				relTDownload("https://api.github.com/assets/sum"),
				relTDownload("https://api.github.com/sum-final"),
				relTDownload("https://objects.githubusercontent.com/a/archive?X-Amz-Signature=fixture-signature"),
				relTDownload("https://cdn.example.test/blob"),
				relTDownload("https://cdn.example.test/final"),
			},
			wantLog: relTLogViaGH + relTLogDownload + relTLogVerified,
		},
		// Catches an implementation that compares only host names, so a different port keeps the bearer, or that
		// takes a blank GH_TOKEN instead of falling through to GITHUB_TOKEN.
		"success: a port change is another origin and a blank GH_TOKEN yields to GITHUB_TOKEN": {
			environ: []string{"GH_TOKEN= \t ", "GITHUB_TOKEN=fixture-github-value"},
			setup: func(t *testing.T, w *relTWorld, archive []byte) {
				w.serveRelease(t, archive)
				w.route(relTMetadataURL, relTRedirect(http.StatusTemporaryRedirect, "https://api.github.com:8443/meta"))
				w.route("https://api.github.com:8443/meta", relTBody(relTMetadata(t, relTTag, relTStandardAssets...)))
			},
			wantRequests: []relTRequest{
				relTAPI(relTMetadataURL, relTBearerGitHub),
				relTAPI("https://api.github.com:8443/meta", ""),
				relTDownload(relTChecksumURL),
				relTDownload(relTArchiveURL),
			},
			wantLog: relTLogViaGitHub + relTLogDownload + relTLogVerified,
		},
		// Catches an implementation that invents a credential or a log suffix when no source supplies one.
		"success: no token and no gh on the injected PATH stays anonymous": {
			setup:        func(t *testing.T, w *relTWorld, archive []byte) { w.serveRelease(t, archive) },
			wantRequests: relTStandardRequests,
			wantLog:      relTLogSuccess,
		},
		// Catches an implementation that follows a redirect from https to http on the metadata request.
		"error: a metadata redirect to http is refused before it is sent": {
			environ: []string{"GH_TOKEN=fixture-gh-value"},
			setup: func(t *testing.T, w *relTWorld, archive []byte) {
				w.serveRelease(t, archive)
				w.route(relTMetadataURL, relTRedirect(http.StatusFound, "http://api.github.com/meta"))
			},
			wantErr:      relTInvalidURL,
			wantRequests: []relTRequest{relTAPI(relTMetadataURL, relTBearerGH)},
			wantLog:      relTLogViaGH,
		},
		// Catches an implementation that checks only the initial asset URL and follows a later downgrade.
		"error: an archive redirect to http is refused before it is sent": {
			setup: func(t *testing.T, w *relTWorld, archive []byte) {
				w.serveRelease(t, archive)
				w.route(relTArchiveURL, relTRedirect(http.StatusFound, "http://objects.githubusercontent.com/download/archive"))
			},
			wantErr:      relTInvalidURL,
			wantRequests: relTStandardRequests,
			wantLog:      relTLogFetch + relTLogDownload,
		},
		// Catches an implementation that follows a redirect carrying userinfo, or prints the URL in the error.
		"error: a checksum redirect with userinfo is refused": {
			setup: func(t *testing.T, w *relTWorld, archive []byte) {
				w.serveRelease(t, archive)
				w.route(relTChecksumURL, relTRedirect(http.StatusFound, "https://user:pass@objects.githubusercontent.com/download/other"))
			},
			wantErr:      relTInvalidURL,
			wantRequests: relTStandardRequests[:2],
			wantLog:      relTLogFetch,
		},
		// Catches an implementation that strips a fragment from a redirect instead of refusing it.
		"error: an archive redirect with a fragment is refused": {
			setup: func(t *testing.T, w *relTWorld, archive []byte) {
				w.serveRelease(t, archive)
				w.route(relTArchiveURL, relTRedirect(http.StatusFound, "https://cdn.example.test/blob#part"))
			},
			wantErr:      relTInvalidURL,
			wantRequests: relTStandardRequests,
			wantLog:      relTLogFetch + relTLogDownload,
		},
		// Catches an implementation that accepts an https redirect without a host name.
		"error: a checksum redirect without a host name is refused": {
			setup: func(t *testing.T, w *relTWorld, archive []byte) {
				w.serveRelease(t, archive)
				w.route(relTChecksumURL, relTRedirect(http.StatusFound, "https:///download/other"))
			},
			wantErr:      relTInvalidURL,
			wantRequests: relTStandardRequests[:2],
			wantLog:      relTLogFetch,
		},
		// Catches an implementation that treats a 300 without Location as success or as a transport failure.
		"error: a metadata 300 without Location is the API refusal": {
			setup: func(t *testing.T, w *relTWorld, archive []byte) {
				w.serveRelease(t, archive)
				w.route(relTMetadataURL, relTStatus(http.StatusMultipleChoices))
			},
			wantErr:      "GitHub API returned 300",
			wantRequests: relTStandardRequests[:1],
			wantLog:      relTLogFetch,
		},
		// Catches an implementation that follows an empty Location instead of applying the checksum diagnostic.
		"error: a checksum 302 with an empty Location is the checksum refusal": {
			setup: func(t *testing.T, w *relTWorld, archive []byte) {
				w.serveRelease(t, archive)
				w.route(relTChecksumURL, relTRedirect(http.StatusFound, ""))
			},
			wantErr:      "checksum download failed with 302",
			wantRequests: relTStandardRequests[:2],
			wantLog:      relTLogFetch,
		},
		// Catches an implementation that does not apply the archive diagnostic to a 300 without Location.
		"error: an archive 300 without Location is the download refusal": {
			setup: func(t *testing.T, w *relTWorld, archive []byte) {
				w.serveRelease(t, archive)
				w.route(relTArchiveURL, relTStatus(http.StatusMultipleChoices))
			},
			wantErr:      "download failed with 300",
			wantRequests: relTStandardRequests,
			wantLog:      relTLogFetch + relTLogDownload,
		},
		// Catches an implementation that sends an eleventh request (ten redirects followed) instead of stopping
		// after the tenth request of one GET.
		"error: a tenth request that redirects again is too many": {
			setup: func(t *testing.T, w *relTWorld, archive []byte) {
				w.serveRelease(t, archive)
				for i := range 10 {
					w.route(metaHop(i), relTRedirect(http.StatusFound, metaHop(i+1)))
				}
				w.route(metaHop(10), relTBody(relTMetadata(t, relTTag, relTStandardAssets...)))
			},
			wantErr:      "too many release redirects",
			wantRequests: tenMetadataRequests,
			wantLog:      relTLogFetch,
		},
		// Catches an implementation that stops before the tenth request of a GET.
		"error: nine redirects reach the tenth request and its status decides": {
			setup: func(t *testing.T, w *relTWorld, archive []byte) {
				w.serveRelease(t, archive)
				for i := range 9 {
					w.route(metaHop(i), relTRedirect(http.StatusFound, metaHop(i+1)))
				}
			},
			wantErr:      "GitHub API returned 404",
			wantRequests: tenMetadataHopsAndNotFound,
			wantLog:      relTLogFetch,
		},
		// Catches an implementation that counts the hops of the metadata and checksum requests against the archive.
		"success: the archive GET has its own ten requests": {
			setup: func(t *testing.T, w *relTWorld, archive []byte) {
				w.serveRelease(t, archive)
				for i := range 9 {
					w.route(archiveHop(i), relTRedirect(http.StatusFound, archiveHop(i+1)))
				}
				w.route(archiveHop(9), relTBody(archive))
			},
			wantRequests: tenArchiveRequests,
			wantLog:      relTLogSuccess,
		},
		// Catches an implementation that accepts a non-200 metadata status.
		"error: an anonymous 404 is reported without advice": {
			setup:        func(t *testing.T, w *relTWorld, _ []byte) { w.route(relTMetadataURL, relTStatus(http.StatusNotFound)) },
			wantErr:      "GitHub API returned 404",
			wantRequests: relTStandardRequests[:1],
			wantLog:      relTLogFetch,
		},
		// Catches an implementation that accepts any 2xx metadata status.
		"error: an anonymous 201 is not 200": {
			setup:        func(t *testing.T, w *relTWorld, _ []byte) { w.route(relTMetadataURL, relTStatus(http.StatusCreated)) },
			wantErr:      "GitHub API returned 201",
			wantRequests: relTStandardRequests[:1],
			wantLog:      relTLogFetch,
		},
		// Catches an implementation that omits the rate-limit advice on an anonymous 403.
		"error: an anonymous 403 carries the rate-limit advice": {
			setup:        func(t *testing.T, w *relTWorld, _ []byte) { w.route(relTMetadataURL, relTStatus(http.StatusForbidden)) },
			wantErr:      "GitHub API returned 403" + relTRateLimited,
			wantRequests: relTStandardRequests[:1],
			wantLog:      relTLogFetch,
		},
		// Catches an implementation that gives the advice on 403 only.
		"error: an anonymous 429 carries the rate-limit advice": {
			setup: func(t *testing.T, w *relTWorld, _ []byte) {
				w.route(relTMetadataURL, relTStatus(http.StatusTooManyRequests))
			},
			wantErr:      "GitHub API returned 429" + relTRateLimited,
			wantRequests: relTStandardRequests[:1],
			wantLog:      relTLogFetch,
		},
		// Catches an implementation that gives the advice on every anonymous refusal.
		"error: an anonymous 500 is reported without advice": {
			setup: func(t *testing.T, w *relTWorld, _ []byte) {
				w.route(relTMetadataURL, relTStatus(http.StatusInternalServerError))
			},
			wantErr:      "GitHub API returned 500",
			wantRequests: relTStandardRequests[:1],
			wantLog:      relTLogFetch,
		},
		// Catches an implementation that prints the credential or omits its source on an authenticated refusal.
		"error: an authenticated 401 names GH_TOKEN and not the credential": {
			environ: []string{"GH_TOKEN=fixture-gh-value"},
			setup: func(t *testing.T, w *relTWorld, _ []byte) {
				w.route(relTMetadataURL, relTStatus(http.StatusUnauthorized))
			},
			wantErr:      "GitHub API returned 401 using the token from GH_TOKEN; check that it is valid for github.com",
			wantRequests: []relTRequest{relTAPI(relTMetadataURL, relTBearerGH)},
			wantLog:      relTLogViaGH,
		},
		// Catches an implementation that gives the anonymous rate-limit advice to an authenticated 403.
		"error: an authenticated 403 names GITHUB_TOKEN without the rate-limit advice": {
			environ:      []string{"GITHUB_TOKEN=fixture-github-value"},
			setup:        func(t *testing.T, w *relTWorld, _ []byte) { w.route(relTMetadataURL, relTStatus(http.StatusForbidden)) },
			wantErr:      "GitHub API returned 403 using the token from GITHUB_TOKEN; check that it is valid for github.com",
			wantRequests: []relTRequest{relTAPI(relTMetadataURL, relTBearerGitHub)},
			wantLog:      relTLogViaGitHub,
		},
		// Catches an implementation that rejects trailing whitespace after the one metadata object.
		"success: whitespace after the metadata object": {
			setup: func(t *testing.T, w *relTWorld, archive []byte) {
				w.serveRelease(t, archive)
				w.route(relTMetadataURL, relTBody([]byte(`{"tag_name":"v1.2.3","assets":`+relTAssetsJSON+"}\n \t\n")))
			},
			wantRequests: relTStandardRequests,
			wantLog:      relTLogSuccess,
		},
	}
	schema := map[string]string{
		"not JSON":                         `not json`,
		"two objects":                      `{"tag_name":"v1.2.3","assets":` + relTAssetsJSON + `}{"tag_name":"v1.2.3","assets":[]}`,
		"an array":                         `[{"tag_name":"v1.2.3","assets":` + relTAssetsJSON + `}]`,
		"null":                             `null`,
		"trailing text":                    `{"tag_name":"v1.2.3","assets":` + relTAssetsJSON + `} trailing`,
		"a truncated object":               `{"tag_name":"v1.2.3","assets":[`,
		"no tag_name":                      `{"assets":` + relTAssetsJSON + `}`,
		"an empty tag_name":                `{"tag_name":"","assets":` + relTAssetsJSON + `}`,
		"a numeric tag_name":               `{"tag_name":7,"assets":` + relTAssetsJSON + `}`,
		"a null tag_name":                  `{"tag_name":null,"assets":` + relTAssetsJSON + `}`,
		"no assets":                        `{"tag_name":"v1.2.3"}`,
		"assets as an object":              `{"tag_name":"v1.2.3","assets":{}}`,
		"null assets":                      `{"tag_name":"v1.2.3","assets":null}`,
		"a string asset":                   `{"tag_name":"v1.2.3","assets":[` + relTAssetsJSON[1:len(relTAssetsJSON)-1] + `,"notes.txt"]}`,
		"a numeric asset name":             `{"tag_name":"v1.2.3","assets":[` + relTAssetsJSON[1:len(relTAssetsJSON)-1] + `,{"name":5,"browser_download_url":"https://objects.githubusercontent.com/n"}]}`,
		"an unrelated asset without a URL": `{"tag_name":"v1.2.3","assets":[` + relTAssetsJSON[1:len(relTAssetsJSON)-1] + `,{"name":"notes.txt"}]}`,
		"a numeric asset URL":              `{"tag_name":"v1.2.3","assets":[{"name":"` + relTAsset + `","browser_download_url":9},{"name":"` + relTChecksumAsset + `","browser_download_url":"` + relTChecksumURL + `"}]}`,
	}
	for what, body := range schema {
		// Catches an implementation that decodes leniently (a prefix, a second value, a missing or mistyped field,
		// or a malformed element that it does not select) instead of refusing the whole document.
		tests["error: metadata with "+what+" is invalid"] = relTHeaderCase{
			setup: func(t *testing.T, w *relTWorld, archive []byte) {
				w.serveRelease(t, archive)
				w.route(relTMetadataURL, relTBody([]byte(body)))
			},
			wantErr:      "invalid GitHub release metadata",
			wantRequests: relTStandardRequests[:1],
			wantLog:      relTLogFetch,
		}
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := relTNewWorld(t)
			archive := relTArchive(t)
			tt.setup(t, w, archive)
			stage := relTStage(t)
			bystanders := relTBystanders(t, stage)
			log := &relTLog{}
			path, err := relTRun(t, relTCall{client: w.client(t, relTEnviron(t, tt.environ...), log), stage: stage})
			relTCheckResult(t, stage, path, err, tt.wantErr)
			if diff := gocmp.Diff(tt.wantRequests, w.seen()); diff != "" {
				t.Errorf("requests (-want +got):\n%s", diff)
			}
			w.checkGets(t)
			// Each row's wantLog is exactly the progress its outcome proves, so every later milestone is forbidden.
			relTCheckLog(t, log.String(), tt.wantLog, relTUnreached(tt.wantLog)...)
			want := bystanders
			if tt.wantErr == "" {
				want = relTWith(bystanders, map[string]relTNode{relTProxyName: relTStaged})
			}
			relTCheckStage(t, stage, want)
		})
	}
}
