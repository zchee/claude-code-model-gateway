# Upstream sync ledger

This ledger tracks commits on the `dev` branch of the
[zchee/eigenwise-toolshed fork](https://github.com/zchee/eigenwise-toolshed)
that touch `plugins/model-gateway` after the pin
`a8501f25175572071a0d085d34346dcf67e49b23`. They are applied together in a
single sync before cutover, not ported one by one. Each commit is `pending`,
`applied`, or `not applicable`.

Three commits touching `plugins/model-gateway` after the pin as of 2026-12-02 JST, applied on `port/phase-5`.

| Source commit | Date | Subject | Files touched in the plugin | State | Go commit |
|---|---|---|---|---|---|
| `e30fe0931d85` | 2026-11-26 | `model-gateway: let Gemini 4 -fast names keep their 1M window` | `README.md`, `lib/runtime.js`, `skills/model-gateway/SKILL.md`, `test/context-window.test.js`, `test/proxy-providers.test.js` | `applied` | `port/phase-5` |
| `ee45356a1ae8` | 2026-11-28 | `model-gateway: serve claude-code-proxy's Google AI Ultra plan models` | `.claude-plugin/plugin.json`, `README.md`, `lib/commands.js`, `lib/proxy-models.js`, `lib/request-worker.js`, `lib/runtime.js`, `skills/model-gateway/SKILL.md`, `skills/remote-control-compatibility/SKILL.md`, `test/context-window.test.js`, `test/proxy-providers.test.js` | `applied` (with `052191449e6c` `google-ai` naming; remote-control skill not ported) | `port/phase-5` |
| `052191449e6c` | 2026-11-29 | `model-gateway: follow claude-code-proxy's google-ai provider name` | `.claude-plugin/plugin.json`, `README.md`, `lib/commands.js`, `lib/proxy-models.js`, `lib/request-worker.js`, `lib/runtime.js`, `skills/model-gateway/SKILL.md`, `test/context-window.test.js`, `test/proxy-providers.test.js` | `applied` | `port/phase-5` |
