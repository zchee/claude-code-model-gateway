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
	"archive/tar"
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestReleaseLimits(t *testing.T) {
	t.Parallel()
	// Three logical entries; the PAX extended header of README.md is a fourth raw header that is no entry.
	members := []relTMember{
		{Name: "./", Type: tar.TypeDir},
		{Name: "./README.md", Body: "readme\n", PAX: map[string]string{"comment": "fixture"}},
		{Name: "./claude-code-proxy", Body: relTPayload, Mode: 0o755},
	}
	const entries = 3
	// The zero padding after the end-of-archive blocks belongs to the decompressed stream.
	const padding = 1536
	tests := map[string]struct {
		kind string
		// past sets the limit one below the fixture's size, so the fixture is limit+1.
		past    bool
		chunked bool
		// withheld sends exactly limit+1 bytes and then never ends the body, so only a bounded read can refuse.
		withheld bool
		wantErr  string
	}{
		// Catches an exclusive metadata ceiling.
		"success: metadata at its limit": {kind: "metadata"},
		// Catches an exclusive metadata ceiling when the size is unknown in advance.
		"success: metadata at its limit without Content-Length": {kind: "metadata", chunked: true},
		// Catches a metadata ceiling that is not enforced, or that is off by one.
		"error: metadata one byte past its limit": {kind: "metadata", past: true, wantErr: "release metadata exceeds limit"},
		// Catches a metadata ceiling that trusts Content-Length instead of counting bytes.
		"error: metadata one byte past its limit without Content-Length": {kind: "metadata", past: true, chunked: true, wantErr: "release metadata exceeds limit"},
		// Catches an exclusive checksum ceiling.
		"success: checksum at its limit": {kind: "checksum"},
		// Catches an exclusive checksum ceiling when the size is unknown in advance.
		"success: checksum at its limit without Content-Length": {kind: "checksum", chunked: true},
		// Catches a checksum ceiling that is not enforced, or that is off by one.
		"error: checksum one byte past its limit": {kind: "checksum", past: true, wantErr: "release checksum exceeds limit"},
		// Catches a checksum ceiling that trusts Content-Length instead of counting bytes.
		"error: checksum one byte past its limit without Content-Length": {kind: "checksum", past: true, chunked: true, wantErr: "release checksum exceeds limit"},
		// Catches an implementation that reads the metadata body to its end before comparing the size with the limit.
		"error: metadata one byte past its limit with the end withheld": {kind: "metadata", past: true, withheld: true, wantErr: "release metadata exceeds limit"},
		// Catches an implementation that reads the checksum body to its end before comparing the size with the limit.
		"error: checksum one byte past its limit with the end withheld": {kind: "checksum", past: true, withheld: true, wantErr: "release checksum exceeds limit"},
		// Catches an exclusive compressed-archive ceiling.
		"success: archive at its limit": {kind: "archive"},
		// Catches an exclusive compressed-archive ceiling when the size is unknown in advance.
		"success: archive at its limit without Content-Length": {kind: "archive", chunked: true},
		// Catches an archive ceiling that is not enforced, or that is off by one.
		"error: archive one byte past its limit": {kind: "archive", past: true, wantErr: "release archive exceeds limit"},
		// Catches an archive ceiling that trusts Content-Length instead of counting bytes.
		"error: archive one byte past its limit without Content-Length": {kind: "archive", past: true, chunked: true, wantErr: "release archive exceeds limit"},
		// Catches an implementation that reads the archive body to its end before comparing the size with the limit.
		"error: archive one byte past its limit with the end withheld": {kind: "archive", past: true, withheld: true, wantErr: "release archive exceeds limit"},
		// Catches an exclusive decompressed ceiling.
		"success: expanded stream at its limit including the padding": {kind: "expanded"},
		// Catches a decompressed ceiling that counts only member bodies or stops counting at the end of the archive.
		"error: expanded stream one byte past its limit including the padding": {kind: "expanded", past: true, wantErr: "release expanded archive exceeds limit"},
		// Catches an entry ceiling that counts raw headers, so the PAX header pushes three entries past three.
		"success: entry count at its limit": {kind: "entries"},
		// Catches an entry ceiling that is not enforced, or that skips directories.
		"error: entry count one past its limit": {kind: "entries", past: true, wantErr: "release entry count exceeds limit"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			raw := relTTar(t, members, padding)
			archive := relTGzip(t, raw)
			metadata := relTMetadata(t, relTTag, relTStandardAssets...)
			checksum := []byte(relTChecksum(archive, relTAsset))
			serve := relTBody
			if tt.chunked {
				serve = relTChunked
			}
			w := relTNewWorld(t)
			w.route(relTMetadataURL, serve(metadata))
			w.route(relTChecksumURL, serve(checksum))
			w.route(relTArchiveURL, serve(archive))
			if tt.withheld {
				body := map[string][]byte{"metadata": metadata, "checksum": checksum, "archive": archive}[tt.kind]
				url := map[string]string{"metadata": relTMetadataURL, "checksum": relTChecksumURL, "archive": relTArchiveURL}[tt.kind]
				w.route(url, w.withheld(body))
			}
			// A parent deadline ends an implementation that waits for the withheld end, so its wrong outcome shows
			// as an error text, not as a watchdog.
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			const roomy = 1 << 20
			max := limits{metadata: roomy, checksum: roomy, archive: roomy, expanded: roomy, entries: 64}
			below := int64(0)
			if tt.past {
				below = 1
			}
			wantRequests, wantLog := relTStandardRequests, relTLogSuccess
			switch tt.kind {
			case "metadata":
				max.metadata = int64(len(metadata)) - below
				if tt.past {
					wantRequests, wantLog = relTStandardRequests[:1], relTLogFetch
				}
			case "checksum":
				max.checksum = int64(len(checksum)) - below
				if tt.past {
					wantRequests, wantLog = relTStandardRequests[:2], relTLogFetch
				}
			case "archive":
				max.archive = int64(len(archive)) - below
				if tt.past {
					wantLog = relTLogFetch + relTLogDownload
				}
			case "expanded":
				max.expanded = int64(len(raw)) - below
			case "entries":
				max.entries = entries - int(below)
			default:
				t.Fatalf("fixture: unknown limit kind %q", tt.kind)
			}
			stage := relTStage(t)
			bystanders := relTBystanders(t, stage)
			log := &relTLog{}
			client := w.client(t, relTEnviron(t), log)
			var counted *relTCountedBody
			if tt.withheld {
				// The body that decides the limit goes through a counter that hands out exactly limit+1 bytes and
				// records a further read at once, so waiting for the withheld end cannot pass as a bounded read.
				url := map[string]string{"metadata": relTMetadataURL, "checksum": relTChecksumURL, "archive": relTArchiveURL}[tt.kind]
				size := map[string]int{"metadata": len(metadata), "checksum": len(checksum), "archive": len(archive)}[tt.kind]
				counted = &relTCountedBody{left: int64(size)}
				client.HTTP = &http.Client{Transport: relTCountingTransport{base: client.HTTP.Transport, url: url, body: counted}}
			}
			path, err := relTRun(t, relTCall{ctx: ctx, client: client, stage: stage, max: &max, sync: relTSyncDelegate})
			relTCheckResult(t, stage, path, err, tt.wantErr)
			if diff := gocmp.Diff(wantRequests, w.seen()); diff != "" {
				t.Errorf("requests (-want +got):\n%s", diff)
			}
			relTCheckLog(t, log.String(), wantLog, relTUnreached(wantLog)...)
			if counted != nil && counted.readPast() {
				t.Errorf("the client read the %s body again after the byte that decides the limit", tt.kind)
			}
			want := bystanders
			if tt.wantErr == "" {
				want = relTWith(bystanders, map[string]relTNode{relTProxyName: relTStaged})
			}
			relTCheckStage(t, stage, want)
		})
	}
	t.Run("production ceilings", relTProductionCeilings)
}

// relTProductionCeilings runs the exported entry point at the production ceilings that are cheap to reach:
// 8 MiB of metadata, 4 KiB of checksum and 4096 entries. The 512 MiB archive and 1 GiB expanded ceilings are
// decided only through the injected limits above.
func relTProductionCeilings(t *testing.T) {
	t.Parallel()
	const (
		metadataLimit = 8 << 20
		checksumLimit = 4 << 10
		entryLimit    = 4096
	)
	tests := map[string]struct {
		metadataSize, checksumSize, entryCount int
		wantErr                                string
		wantRequests                           int
		wantLog                                string
	}{
		// Catches a production metadata ceiling below 8 MiB.
		"success: metadata of exactly 8 MiB": {metadataSize: metadataLimit, wantRequests: 3, wantLog: relTLogSuccess},
		// Catches a production metadata ceiling above 8 MiB.
		"error: metadata one byte past 8 MiB": {metadataSize: metadataLimit + 1, wantErr: "release metadata exceeds limit", wantRequests: 1, wantLog: relTLogFetch},
		// Catches a production checksum ceiling below 4 KiB.
		"success: checksum of exactly 4 KiB": {checksumSize: checksumLimit, wantRequests: 3, wantLog: relTLogSuccess},
		// Catches a production checksum ceiling above 4 KiB.
		"error: checksum one byte past 4 KiB": {checksumSize: checksumLimit + 1, wantErr: "release checksum exceeds limit", wantRequests: 2, wantLog: relTLogFetch},
		// Catches a production entry ceiling below 4096.
		"success: exactly 4096 entries": {entryCount: entryLimit, wantRequests: 3, wantLog: relTLogSuccess},
		// Catches a production entry ceiling above 4096.
		"error: 4097 entries": {entryCount: entryLimit + 1, wantErr: "release entry count exceeds limit", wantRequests: 3, wantLog: relTLogSuccess},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			members := []relTMember{{Name: relTProxyName, Body: relTPayload}}
			if tt.entryCount > 0 {
				members = members[:0]
				for i := range tt.entryCount - 1 {
					members = append(members, relTMember{Name: fmt.Sprintf("d%04d/", i), Type: tar.TypeDir})
				}
				members = append(members, relTMember{Name: relTProxyName, Body: relTPayload})
			}
			archive := relTGzip(t, relTTar(t, members, 0))
			metadata := relTMetadata(t, relTTag, relTStandardAssets...)
			if tt.metadataSize > 0 {
				filler := tt.metadataSize - len(metadata)
				metadata = relTMetadataBody(t, relTTag, strings.Repeat("x", filler), relTStandardAssets...)
				if len(metadata) != tt.metadataSize {
					t.Fatalf("fixture: metadata is %d bytes, want %d", len(metadata), tt.metadataSize)
				}
			}
			checksum := relTChecksum(archive, relTAsset)
			if tt.checksumSize > 0 {
				checksum += strings.Repeat(" ", tt.checksumSize-len(checksum))
			}
			w := relTNewWorld(t)
			w.route(relTMetadataURL, relTBody(metadata))
			w.route(relTChecksumURL, relTBody([]byte(checksum)))
			w.route(relTArchiveURL, relTBody(archive))
			stage := relTStage(t)
			bystanders := relTBystanders(t, stage)
			log := &relTLog{}
			path, err := relTRun(t, relTCall{client: w.client(t, relTEnviron(t), log), stage: stage})
			relTCheckResult(t, stage, path, err, tt.wantErr)
			if diff := gocmp.Diff(relTStandardRequests[:tt.wantRequests], w.seen()); diff != "" {
				t.Errorf("requests (-want +got):\n%s", diff)
			}
			relTCheckLog(t, log.String(), tt.wantLog, relTUnreached(tt.wantLog)...)
			want := bystanders
			if tt.wantErr == "" {
				want = relTWith(bystanders, map[string]relTNode{relTProxyName: relTStaged})
			}
			relTCheckStage(t, stage, want)
		})
	}
}
