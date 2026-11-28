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

	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/policy"
)

// WriteDiscoveryRows writes precomposed picker rows using the supplied resolver and timestamp.
// It shares the discovery document, the row filter, the comparison and the file replacement with
// the worker's SyncDiscoveryCache, which checks its own path, composes its own rows and reads its
// own clock instead of calling this function.
func WriteDiscoveryRows(path, baseURL string, rows jsontext.Value, resolver policy.Resolver, fetchedAt int64, force bool) (DiscoverySyncResult, error) {
	result := DiscoverySyncResult{CachePath: path}
	if path == "" {
		return result, errors.New("modelcache: the discovery cache path is unavailable")
	}
	if _, _, err := splitDiscoveryPath(path); err != nil {
		return result, err
	}
	models, err := discoveryModels(rows, resolver)
	if err != nil {
		return result, err
	}
	result.ModelCount = len(models)
	if !force {
		if existing, err := readSmallFile(path); err == nil && sameDiscoveryModels(existing, models) {
			result.State = "unchanged"
			return result, nil
		}
	}
	data, err := jsonx.EncodeState(discoveryDocument(baseURL, fetchedAt, models))
	if err != nil {
		return result, err
	}
	if err := writeDiscoveryFile(path, data); err != nil {
		return result, err
	}
	result.State = "wrote"
	return result, nil
}
