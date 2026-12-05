# Upstream sync ledger

This ledger tracks commits on the `dev` branch of the
[zchee/eigenwise-toolshed fork](https://github.com/zchee/eigenwise-toolshed)
that touch `plugins/model-gateway` after the pin
`a8501f25175572071a0d085d34346dcf67e49b23`. They are applied together in a
single sync before cutover, not ported one by one. Each commit is `pending`,
`applied`, or `not applicable`.

Three commits touching `plugins/model-gateway` after the pin as of 2026-12-02 JST.
The same two Go commits applied all three: the first carries the runtime
changes (the window policy of the Gemini 4 `-fast` names, the Google AI rows
and provider label, and the Gemini overflow wording), the second the readiness
check of the `google-ai` provider and the documents.

| Source commit | Date | Subject | Files touched in the plugin | State | Go commit |
|---|---|---|---|---|---|
| `e30fe0931d85` | 2026-11-26 | `model-gateway: let Gemini 4 -fast names keep their 1M window` | `README.md`, `lib/runtime.js`, `skills/model-gateway/SKILL.md`, `test/context-window.test.js`, `test/proxy-providers.test.js` | `applied` | `78257aa5387ebaff1f38123361e686979bd8cbb8`, `d93b23b6b260230740210196747532ce64d6707f` |
| `ee45356a1ae8` | 2026-11-28 | `model-gateway: serve claude-code-proxy's Google AI Ultra plan models` | `.claude-plugin/plugin.json`, `README.md`, `lib/commands.js`, `lib/proxy-models.js`, `lib/request-worker.js`, `lib/runtime.js`, `skills/model-gateway/SKILL.md`, `skills/remote-control-compatibility/SKILL.md`, `test/context-window.test.js`, `test/proxy-providers.test.js` | `applied` | `78257aa5387ebaff1f38123361e686979bd8cbb8`, `d93b23b6b260230740210196747532ce64d6707f` |
| `052191449e6c` | 2026-11-29 | `model-gateway: follow claude-code-proxy's google-ai provider name` | `.claude-plugin/plugin.json`, `README.md`, `lib/commands.js`, `lib/proxy-models.js`, `lib/request-worker.js`, `lib/runtime.js`, `skills/model-gateway/SKILL.md`, `test/context-window.test.js`, `test/proxy-providers.test.js` | `applied` | `78257aa5387ebaff1f38123361e686979bd8cbb8`, `d93b23b6b260230740210196747532ce64d6707f` |

## Not carried

- `skills/remote-control-compatibility/SKILL.md`: changed by `ee45356a1ae8`
  to add the Google AI Ultra plan to its list of gateway models. The Go port
  has no Remote Control compatibility and ships no remote-control skill.
- `google-ai-plan`: the provider name `ee45356a1ae8` introduced and
  `052191449e6c` replaced with `google-ai`. The port carries only `google-ai`;
  the old model ids, command, `googleAiPlan` setting and
  `CCP_GOOGLE_AI_PLAN_*` variables have no compatibility alias.
- `docs/src/content/docs/getting-started/model-gateway.md` and
  `docs/src/content/docs/architecture.md`: upstream's standalone site pages,
  outside the plugin. The facts the port needs from them are in the plugin's
  skill.
- `.claude-plugin/marketplace.json`: the description in upstream's repository
  root, changed by `ee45356a1ae8` and `052191449e6c`, is outside the plugin.
  The Go marketplace file has no description and stays as it is.
