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

package modelcache

import (
	"encoding/json/jsontext"
	"errors"
	"slices"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/policy"
)

const retiredDiscoveryBaseURL = "http://api.anthropic.com"

// ReadDiscoveryCache reads one complete bounded discovery document without following a link at the cache entry.
func ReadDiscoveryCache(path string) (jsonx.WireValue, bool) {
	data, err := readDiscoveryFile(path)
	if err != nil || !utf8.Valid(data) {
		return jsonx.WireValue{}, false
	}
	doc, err := jsonx.DecodeWire(data)
	if err != nil || doc.Kind != '{' {
		return jsonx.WireValue{}, false
	}
	return doc, true
}

// DiscoveryCacheMatches reports whether the decoded cache belongs to baseURL and exactly matches the listing rows.
func DiscoveryCacheMatches(cache jsonx.WireValue, baseURL string, rows jsontext.Value, resolver policy.Resolver) bool {
	return discoveryOwnedBy(cache, baseURL) && DiscoveryCacheRowsMatch(cache, rows, resolver)
}

// DiscoveryCacheRowsMatch reports whether the decoded cache matches the listing rows, regardless of its base URL.
func DiscoveryCacheRowsMatch(cache jsonx.WireValue, rows jsontext.Value, resolver policy.Resolver) bool {
	models, err := discoveryModels(rows, resolver)
	return err == nil && sameDiscoveryModels(cache, models)
}

func discoveryOwnedBy(doc jsonx.WireValue, baseURL string) bool {
	owner := member(doc, "baseUrl")
	return baseURL != "" && owner.Kind == '"' && slices.Equal(owner.Text, utf16.Encode([]rune(baseURL)))
}

// WriteDiscoveryRows writes precomposed picker rows using the supplied baseURL, without checking wiring.
// Unless forced, it leaves a cache with matching model rows unchanged.
func WriteDiscoveryRows(path, baseURL string, rows jsontext.Value, resolver policy.Resolver, fetchedAt int64, force bool) (DiscoverySyncResult, error) {
	result := DiscoverySyncResult{CachePath: path}
	if err := validateDiscoveryCachePath(path); err != nil {
		return result, err
	}
	var existing jsonx.WireValue
	if !force {
		existing, _ = ReadDiscoveryCache(path)
	}
	return writeDiscoveryRows(result, baseURL, rows, resolver, func() int64 { return fetchedAt }, force, existing)
}

// SyncDiscoveryRows refreshes the discovery cache if the caller or cache belongs to this gateway.
// It obtains rows only after admission and uses the same file snapshot for admission and equality.
// This operation does not exclude other processes writing the cache.
func SyncDiscoveryRows(path, effectiveURL, canonicalURL string, rows func() (jsontext.Value, policy.Resolver), timestamp func() int64, force bool) (DiscoverySyncResult, error) {
	result := DiscoverySyncResult{CachePath: path}
	skip := DiscoverySyncResult{CachePath: path, State: "skipped", Reason: "gateway-not-wired"}
	if canonicalURL == "" || effectiveURL == retiredDiscoveryBaseURL {
		return skip, nil
	}
	wired := effectiveURL == canonicalURL
	if err := validateDiscoveryCachePath(path); err != nil {
		if !wired {
			return skip, nil
		}
		return result, err
	}
	var existing jsonx.WireValue
	if !wired || !force {
		existing, _ = ReadDiscoveryCache(path)
	}
	if !wired && !discoveryOwnedBy(existing, canonicalURL) {
		return skip, nil
	}
	value, resolver := rows()
	return writeDiscoveryRows(result, canonicalURL, value, resolver, timestamp, force, existing)
}

func validateDiscoveryCachePath(path string) error {
	if path == "" {
		return errors.New("modelcache: the discovery cache path is unavailable")
	}
	_, _, err := splitDiscoveryPath(path)
	return err
}

// writeDiscoveryRows compares and writes using only the snapshot already read by the caller.
func writeDiscoveryRows(result DiscoverySyncResult, baseURL string, rows jsontext.Value, resolver policy.Resolver, timestamp func() int64, force bool, existing jsonx.WireValue) (DiscoverySyncResult, error) {
	models, err := discoveryModels(rows, resolver)
	if err != nil {
		return result, err
	}
	result.ModelCount = len(models)
	if !force && sameDiscoveryModels(existing, models) {
		result.State = "unchanged"
		return result, nil
	}
	data, err := jsonx.EncodeState(discoveryDocument(baseURL, timestamp(), models))
	if err != nil {
		return result, err
	}
	if err := writeDiscoveryFile(result.CachePath, data); err != nil {
		return result, err
	}
	result.State = "wrote"
	return result, nil
}
