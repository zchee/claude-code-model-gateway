//go:build process && (darwin || linux)

package doctor_test

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDiscoveryFromUnwiredDirectory(t *testing.T) {
	const live = `[{"id":"claude-gpt-6-astra[1m]","display_name":"GPT-6-astra (Codex)","max_input_tokens":272000},{"id":"claude-grok-4.7[1m]","display_name":"Grok 4.7","max_input_tokens":500000},{"id":"claude-grok-4.6[1m]","display_name":"Grok 4.6","max_input_tokens":500000},{"id":"claude-grok-4.5[1m]","display_name":"Grok 4.5","max_input_tokens":500000}]`
	const foreign = "https://gateway.example"
	tests := map[string]struct{ wiring []string }{
		"success: owned live rows match without local wiring": {[]string{"", foreign}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			for _, wiring := range tt.wiring {
				for _, v := range []struct {
					what                        string
					differentRows, foreignOwner bool
				}{{"matching", false, false}, {"changed name", true, false}, {"foreign owner", false, true}} {
					f := docCliTNewFixture(t, docCliTOptions{listingModelsBody: `{"data":` + live + `}`, missingClaudeBin: true})
					requireDoctorStatusPorts(t, f)
					if f.env["HOME"] != f.home || f.env["ANTHROPIC_BASE_URL"] != "" {
						t.Fatal("inherited home or wiring in fixture")
					}
					if wiring != "" {
						docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(wiring), 0o600)
					}
					owner, rows := f.defaultURL(), live
					if v.differentRows {
						rows = strings.Replace(rows, "Grok 4.6", "Another cached name", 1)
					}
					if v.foreignOwner {
						owner = foreign
					}
					path := filepath.Join(f.env["CLAUDE_CONFIG_DIR"], "cache", "gateway-models.json")
					docCliTWriteFile(t, path, fmt.Sprintf(`{"baseUrl":%q,"fetchedAt":100,"models":%s}`, owner, rows), 0o600)
					cwdWitness := stageDoctorVersionCWD(t, f)
					t.Chdir(f.project)
					ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
					_, completed := docCliTRun(t, ctx, f.call())
					cancel()
					if !completed {
						t.Fatal("doctor did not complete")
					}
					assertDoctorStatusCWD(t, cwdWitness, f.project)
					out := f.log.String() + f.errs.String()
					want := "matches live list"
					if v.differentRows || v.foreignOwner {
						want = "stale"
					}
					prefix := "discovery cache: " + path + "; "
					var summary string
					for line := range strings.SplitSeq(out, "\n") {
						if strings.HasPrefix(line, prefix) {
							summary = line
							break
						}
					}
					if !strings.HasSuffix(summary, "; "+want) {
						t.Errorf("wiring %q, %s: summary %q, want %q (listing requests %v)", wiring, v.what, summary, want, f.listing.handled())
					}
					if want != "stale" && strings.Contains(out, "discovery cache: Claude Code cannot refresh this cache under OAuth login") {
						t.Errorf("wiring %q, %s: matching cache printed stale OAuth remedy", wiring, v.what)
					}
				}
			}
		})
	}
}
