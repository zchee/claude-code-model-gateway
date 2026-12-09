//go:build !process && (darwin || linux)

package modelcache_test

import (
	"testing"

	"github.com/zchee/claude-code-model-gateway/internal/worker/modelcache"
)

const discoveryFIFOWithProcess = false

func runModelcacheDiscoveryFIFO(t *testing.T, _ string, _ bool) (modelcache.DiscoverySyncResult, error) {
	t.Helper()
	t.Fatal("discovery FIFO requires the process fixture runner")
	return modelcache.DiscoverySyncResult{}, nil
}
