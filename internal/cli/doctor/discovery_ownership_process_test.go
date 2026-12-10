//go:build process && (darwin || linux)

package doctor_test

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestDiscoveryFromUnwiredDirectory(t *testing.T) {
	const live = `[{"id":"claude-gpt-6-astra[1m]","display_name":"GPT-6-astra (Codex)","max_input_tokens":272000},{"id":"claude-grok-4.7[1m]","display_name":"Grok 4.7","max_input_tokens":500000},{"id":"claude-grok-4.6[1m]","display_name":"Grok 4.6","max_input_tokens":500000},{"id":"claude-grok-4.5[1m]","display_name":"Grok 4.5","max_input_tokens":500000}]`
	const (
		foreignWiring = "https://gateway.example"
		foreignOwner  = "https://old-gateway.example"
		prefix        = "discovery cache: "
		matching      = "matches live list"
		stale         = "stale"
		otherURL      = "stored baseUrl differs from expected"
		ownerNotice   = prefix + "the picker rows match the live list, but the stored baseUrl differs from the expected gateway URL. A wired catalog --refresh rewrites this cache only if its computed picker rows differ."
		remedyPrefix  = prefix + "Claude Code cannot refresh this cache under OAuth login"
		refreshRemedy = remedyPrefix + "; run catalog --refresh from a wired project, then restart the Claude Code session."
		nodeRemedy    = remedyPrefix + "; remedy: Migration is unavailable; keep using the Node plugin."
	)
	tests := map[string]struct {
		wiring                                       string
		cacheOwner                                   *string
		differentRows, savedAnthropic, offline, node bool
		state, notice                                string
	}{
		"success: matching cache without project wiring": {state: matching},
		"success: stale rows without project wiring": {
			differentRows: true, state: stale, notice: refreshRemedy,
		},
		"success: another cache owner without project wiring": {
			cacheOwner: new(foreignOwner), state: otherURL, notice: ownerNotice,
		},
		"success: matching live rows with canonical wiring and an extra saved Anthropic row": {
			cacheOwner: new(foreignOwner), savedAnthropic: true, state: otherURL, notice: ownerNotice,
		},
		"success: matching live rows with an explicitly empty stored baseUrl": {
			cacheOwner: new(""), state: otherURL, notice: ownerNotice,
		},
		"success: matching cache with foreign project wiring": {wiring: foreignWiring, state: matching},
		"success: stale rows with foreign project wiring": {
			wiring: foreignWiring, differentRows: true, state: stale, notice: refreshRemedy,
		},
		"success: another cache owner with foreign project wiring": {
			wiring: foreignWiring, cacheOwner: new(foreignOwner), state: otherURL, notice: ownerNotice,
		},
		"success: cache owner equals the noncanonical project URL": {
			wiring: foreignWiring, cacheOwner: new(foreignWiring), state: otherURL, notice: ownerNotice,
		},
		"success: stale rows with legacy project wiring suppress the remedy": {
			wiring: docCliTLegacyURL, differentRows: true, state: stale,
		},
		"success: unavailable live list with another cache owner": {
			cacheOwner: new(foreignOwner), offline: true, state: "live list unavailable",
		},
		"success: stale rows with a Node listener": {
			node: true, differentRows: true, state: stale, notice: nodeRemedy,
		},
		"success: another cache owner with a Node listener": {
			node: true, cacheOwner: new(foreignOwner), state: otherURL, notice: ownerNotice,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			opts := docCliTOptions{missingClaudeBin: true}
			if !tt.offline {
				opts.listingModelsBody = `{"data":` + live + `}`
			}
			var f *docCliTFixture
			var world *docLstTWorld
			var owner string
			if tt.node {
				world = docLstTArrange(t, docLstTScene{
					kind: docLstTNodeSame, journal: docLstTNoJournal, health: docLstTStaleHealth,
					models: opts.listingModelsBody, opts: opts,
				})
				f, owner = world.f, world.publicURL()
			} else {
				f = docCliTNewFixture(t, opts)
				requireDoctorStatusPorts(t, f)
				owner = f.defaultURL()
			}
			if f.env["HOME"] != f.home || f.env["ANTHROPIC_BASE_URL"] != "" {
				t.Fatal("inherited home or wiring in fixture")
			}
			wiring := tt.wiring
			if tt.savedAnthropic {
				wiring = f.defaultURL()
				// A wired refresh merges this extra row, while doctor compares against the live listing.
				docCliTWriteFile(t, filepath.Join(f.stateDir, "anthropic-models.json"),
					`{"data":[{"id":"claude-mythos-5-2","display_name":"Anthropic Custom"}],"updatedAt":0}`, 0o600)
			}
			if wiring != "" {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(wiring), 0o600)
			}
			rows := live
			if tt.differentRows {
				rows = strings.Replace(rows, "Grok 4.6", "Another cached name", 1)
			}
			if tt.cacheOwner != nil {
				owner = *tt.cacheOwner
			}
			path := filepath.Join(f.env["CLAUDE_CONFIG_DIR"], "cache", "gateway-models.json")
			// A future fetch time makes the reported age clamp to zero throughout the test.
			fetchedAt := time.Now().Add(time.Hour).UnixMilli()
			docCliTWriteFile(t, path, fmt.Sprintf(`{"baseUrl":%q,"fetchedAt":%d,"models":%s}`, owner, fetchedAt, rows), 0o600)

			if world != nil {
				if _, ok := world.run(t); !ok {
					return
				}
			} else {
				cwdWitness := stageDoctorVersionCWD(t, f)
				t.Chdir(f.project)
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				if _, completed := docCliTRun(t, ctx, f.call()); !completed {
					t.Fatal("doctor did not complete")
				}
				assertDoctorStatusCWD(t, cwdWitness, f.project)
			}

			out := f.log.String() + f.errs.String()
			var got []string
			for line := range strings.SplitSeq(out, "\n") {
				if strings.HasPrefix(line, prefix) {
					got = append(got, line)
				}
			}
			want := []string{prefix + path + "; 0s old, 4 models; " + tt.state}
			if tt.notice != "" {
				want = append(want, tt.notice)
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("discovery cache output (-want +got):\n%s", diff)
			}
			if owner == foreignOwner && strings.Contains(out, foreignOwner) {
				t.Error("doctor printed the URL stored in the cache")
			}
		})
	}
}
