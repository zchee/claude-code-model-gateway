# Pinned Node gateway baseline

Three metrics for comparison with the Go port: healthy prompt-hook latency,
client time to first byte through the supervisor, and idle resident memory.
These measurements describe the pinned runtime, not the performance of a real
provider. Re-measure both runtimes in the same job on the same runner when
applying the Go performance gate, using this same fixture for both runtimes.
Do not use historical numbers as its threshold.

The [raw JSON Lines file](baseline-node-samples/measurements.jsonl) contains every
warmup, timed sample, RSS reading, load average, supplied launch environment, and probe event.
It was decoded from the single checksum-verified run frame. UTC timestamps were
read with `date` in the venue; durations and offsets use a monotonic clock.

## Machine and commands

| Field | Observed value |
| --- | --- |
| Source commit | a8501f25175572071a0d085d34346dcf67e49b23 |
| Root tree | 22be5dae8859c7307906f938fa364b7ffadf006c |
| Plugin tree | aaf4f26b527c2ff08dbc47707a5f69e6ec2cf40a |
| Plugin | 0.56.3 |
| CPU | Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz |
| Logical CPUs | 44 |
| Exposed cores | 22 |
| CPUs available to Node | 44 |
| Memory (bytes) | 185,697,378,304 |
| Kernel | Linux 6.12.118+deb13-cloud-amd64 #1 SMP PREEMPT_DYNAMIC Debian 6.12.118-1 (2026-11-20) x86_64 |
| Node | v24.11.1 |
| npm | 11.6.2 |
| Ajv | 8.20.0 |
| Run started (UTC) | 2026-11-25T20:33:11.461299924Z |
| Run ended (UTC) | 2026-11-25T20:36:56.769137729Z |
| Compressed frame SHA-256 (recorded at capture) | 1d2d2b1994df73c01676934c16c3ab61bcbd78028af5fde5408132966912bc8a |
| Raw JSON Lines SHA-256 (verifiable) | 0302b95c4e24deb34837666db3ec1e92535f3aeaddc4447567800b790def2873 |

```bash
VENUE_HOST=debian-13-trixie.gaudiy-platform ./hack/remote run bench
```

```bash
VENUE_HOST=debian-13-trixie.gaudiy-platform ./hack/remote status
```

Inside the venue (`$WORK` is the private scratch directory and `$PLUGIN` is the
plugin in its verified source export):

| Purpose | Command |
| --- | --- |
| Make target | `make -- bench` |
| Make recipe | `./hack/venue-check && ./hack/bench` |
| pin | `$WORK/hack/pinned-source` |
| install | `npm --prefix "$PLUGIN" ci --ignore-scripts --no-audit --no-fund` |
| harness | `node --input-type=commonjs - "$PLUGIN" "$WORK"` |
| worker | `node "$PLUGIN/bin/model-gateway.js" serve-worker` |
| supervisor | `node "$PLUGIN/bin/model-gateway.js" serve-shim` |
| readiness | `node "$HOME/.claude/model-gateway/model-gateway.js" readiness-gate` |
| date | `date -u +%Y-%m-%dT%H:%M:%S.%NZ` |
| kernel | `uname -srvm` |
| CPU | `lscpu -p=SOCKET,CORE` |
| listeners | `ss -H -ltn "sport = :$PORT"` |

The launch environment was cleared with `env -i`; the `run`, `environment`, and
`probe-environment` records list the application environment the harness supplies
to each launch (the environment option it passes), with exact key sets (private
scratch prefix replaced by `$WORK`, also the process marker value). They show
nothing of the environment at exec or inside a child: Node adds its IPC channel
variables to the gateway launch, and the pinned supervisor builds its worker's
environment itself. The source export
additionally prepends its private `env` shim to `PATH` so Git inherits the marker.
The isolated install sets `npm_config_cache`
to the private `$WORK/npm-cache`. Supervisor and direct worker get a throwaway home,
an empty hosts fixture, ephemeral loopback ports and a private Unix socket. The
child worker inherits the supervisor's environment. The hook points both port
selectors and `ANTHROPIC_BASE_URL` at the healthy supervisor. No real `claude`
resolves on the venue PATH; the CLI override points at a nonexistent file. The
readiness fixture writes only the pinned plugin's installed registry, launcher,
and supervisor identity into its sandbox. The default usage emitter is left on
and pointed at an ephemeral fake collector, which received 603
POSTs. All other gateway settings are default. The proxy-recovery monitor sees a
healthy loopback fake proxy during idle.

## Performance

- **Readiness:** p95 over 50 quiet, successful installed
  `UserPromptSubmit` hook invocations per series, measured immediately before
  spawning the Node launcher until its process and stdio close. This hook is the
  per-prompt path, unlike the session-start hook.
- **Time to first response byte (TTFB):** p99 over 200 serial
  requests per series. Start immediately before creating the client request on
  a fresh loopback TCP connection; stop when the first socket `data` callback is
  delivered in user space, including the status line (not kernel arrival or the
  first SSE event). The client, fake providers, and fake collector share one Node
  event loop. The gateway supervisor and worker run in separate processes. Each
  valid 1,048,576-byte JSON request goes through the supervisor and worker to the
  fake Anthropic provider. The fake sends a fixed 2,000-event response of
  257,982 body bytes with no artificial delay, and the client
  drains and verifies the entire body before starting the next request. This
  isolates upload/relay latency rather than measuring the provider's think
  time or a warmed client pool. The gateway's agent defaults are unchanged.
- **Idle RSS:** supervisor plus its worker's Linux `VmRSS`, measured after at
  least 60 seconds with no benchmark traffic following the
  latency tests. This is warm idle, not cold-start memory; it counts shared
  resident pages in both processes and excludes the client and fake providers.

Each of the 3 series started a fresh supervisor, ran serially under
one venue lock, and discarded 1 warmup per timed workload. Other
lanes may have been using the host: the lock excludes other venue runs, not all
host activity. Report the spread rather than choose a favorable run. The load
table gives short-, medium-, and long-window averages at each interval's
start and end.

| Series | Metric | Samples | Min (ms) | Median (ms) | p95 or p99 (ms) | Max (ms) |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | Readiness | 50 | 61.125 | 61.839 | 62.613 | 63.000 |
| 1 | TTFB | 200 | 12.819 | 13.553 | 17.876 | 20.043 |
| 2 | Readiness | 50 | 61.041 | 61.878 | 62.747 | 64.517 |
| 2 | TTFB | 200 | 12.716 | 13.231 | 16.815 | 18.239 |
| 3 | Readiness | 50 | 60.964 | 62.203 | 62.927 | 62.978 |
| 3 | TTFB | 200 | 12.430 | 13.425 | 17.565 | 18.009 |

The 95th and 99th percentiles use nearest rank (ceiling
of fraction times sample count, with the rank starting at one). Within-series
latency medians are the mean of the two middle samples; the across-series median
is the middle series value. Warmups are excluded from summaries.

| Series | Idle (s) | Supervisor RSS (KiB) | Worker RSS (KiB) | Sum (KiB) |
| --- | --- | --- | --- | --- |
| 1 | 60.001 | 111032 | 186052 | 297084 |
| 2 | 60.000 | 111244 | 190340 | 301584 |
| 3 | 60.000 | 111940 | 152484 | 264424 |

| Statistic | Across-series median | Across-series min–max |
| --- | --- | --- |
| Readiness p95 (ms) | 62.747 | 62.613–62.927 |
| TTFB p99 (ms) | 17.565 | 16.815–17.876 |
| Idle RSS sum (KiB) | 297084 | 264424–301584 |

### Load at measurement boundaries

| Series | Metric | Start UTC | Start load | End UTC | End load |
| --- | --- | --- | --- | --- | --- |
| 1 | readiness | 2026-11-25T20:33:11.645053149Z | 0.52/0.30/0.30 | 2026-11-25T20:33:14.804231132Z | 0.64/0.33/0.31 |
| 1 | ttfb | 2026-11-25T20:33:14.805417826Z | 0.64/0.33/0.31 | 2026-11-25T20:33:17.996227660Z | 0.67/0.34/0.32 |
| 1 | rss | 2026-11-25T20:33:17.997972877Z | 0.67/0.34/0.32 | 2026-11-25T20:34:18.000971949Z | 0.24/0.27/0.29 |
| 2 | readiness | 2026-11-25T20:34:18.204494452Z | 0.24/0.27/0.29 | 2026-11-25T20:34:21.365332128Z | 0.24/0.27/0.29 |
| 2 | ttfb | 2026-11-25T20:34:21.366576280Z | 0.24/0.27/0.29 | 2026-11-25T20:34:24.508725404Z | 0.30/0.29/0.30 |
| 2 | rss | 2026-11-25T20:34:24.510451317Z | 0.30/0.29/0.30 | 2026-11-25T20:35:24.512619443Z | 0.11/0.23/0.27 |
| 3 | readiness | 2026-11-25T20:35:24.715546398Z | 0.11/0.23/0.27 | 2026-11-25T20:35:27.889948100Z | 0.18/0.24/0.28 |
| 3 | ttfb | 2026-11-25T20:35:27.891292739Z | 0.18/0.24/0.28 | 2026-11-25T20:35:31.064973829Z | 0.18/0.24/0.28 |
| 3 | rss | 2026-11-25T20:35:31.067166084Z | 0.18/0.24/0.28 | 2026-11-25T20:36:31.069947532Z | 0.06/0.20/0.26 |

## Client disconnects

The direct path calls `serve-worker`; the relayed path calls `serve-shim`, which
forks a worker. Both paths exercise native Anthropic passthrough and Codex routing
to the fake proxy.

- **Before upload end:** the client sends a partial body with its full
  `Content-Length`, waits 100 ms and closes.
- **Awaiting headers:** the provider signals that it received the full request
  body but has not sent any response headers. The client disconnects, and the
  provider waits 100 ms after client close before attempting
  its headers and tail. The raw events record the header send or skip.
- **Headers only:** the provider flushes its SSE headers but withholds the body.
  The client disconnects after a 100-ms settle interval from
  that signal, without waiting for downstream headers that Node may buffer.
- **Mid-stream:** the provider sends its first event; the client waits until it
  sees that event before disconnecting.

After each response-stage disconnect, the fake provider attempts to send
16,777,216 SSE body bytes including any initial event but excluding
the terminal event, respecting socket back-pressure. It writes in
65,536-byte blocks. The target observation window is
1,500 ms after disconnect; the actual duration is in each row.
Bytes offered to `write` are not an acknowledgement from the gateway; an open
connection can be pooled even after a response completes. The raw events record
provider request arrival, receipt of the whole request body, response finish
or close, TCP close, and client data and close. Event offsets below are relative
to client disconnect. Pending write age is how long the last write had been
waiting for `drain` at the end of the window. A dash means the event was not
observed within the window. Forced fixture cleanup after the observation window
is not counted as a provider cancellation.

| Path | Model | Disconnect stage | Provider requests | Provider request bytes | Provider response bytes offered | Provider headers (ms) | Provider finish (ms) | Provider TCP close (ms) | Pending write age (ms) | Observed (ms) | Client status / wire bytes | Client close (ms) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| direct | `claude-sonnet-4-6` | before-upload-end | 0 | 0 | 0 | — | — | — | — | 1499.845 | — / 0 | +0.096 |
| direct | `claude-sonnet-4-6` | awaiting-headers | 1 | 118 | 7536640 | +100.371 | — | — | 1310.507 | 1500.576 | — / 0 | +0.070 |
| direct | `claude-sonnet-4-6` | headers-only | 1 | 118 | 4980736 | -100.246 | — | — | 1451.830 | 1499.624 | — / 0 | +0.073 |
| direct | `claude-sonnet-4-6` | mid-stream | 1 | 118 | 5177590 | -0.858 | — | — | 1454.772 | 1499.835 | 200 / 417 | +0.064 |
| direct | `claude-gpt-5.6-sol` | before-upload-end | 0 | 0 | 0 | — | — | — | — | 1500.647 | — / 0 | +0.060 |
| direct | `claude-gpt-5.6-sol` | awaiting-headers | 1 | 112 | 16777216 | +100.294 | +129.892 | — | — | 1500.355 | — / 0 | +0.063 |
| direct | `claude-gpt-5.6-sol` | headers-only | 1 | 112 | 16777216 | -100.206 | +29.681 | — | — | 1500.295 | — / 0 | +0.060 |
| direct | `claude-gpt-5.6-sol` | mid-stream | 1 | 112 | 16777216 | -0.350 | +29.855 | — | — | 1500.416 | 200 / 417 | +0.051 |
| relayed | `claude-sonnet-4-6` | before-upload-end | 0 | 0 | 0 | — | — | — | — | 1499.723 | — / 0 | +0.060 |
| relayed | `claude-sonnet-4-6` | awaiting-headers | 1 | 118 | 13500416 | +100.303 | — | — | 1301.495 | 1500.439 | — / 0 | +0.076 |
| relayed | `claude-sonnet-4-6` | headers-only | 1 | 118 | 12779520 | -100.199 | — | — | 1403.649 | 1499.643 | — / 0 | +0.060 |
| relayed | `claude-sonnet-4-6` | mid-stream | 1 | 118 | 15532278 | -0.942 | — | — | 1402.406 | 1499.199 | 200 / 388 | +0.066 |
| relayed | `claude-gpt-5.6-sol` | before-upload-end | 0 | 0 | 0 | — | — | — | — | 1500.626 | — / 0 | +0.050 |
| relayed | `claude-gpt-5.6-sol` | awaiting-headers | 1 | 112 | 16777216 | +100.294 | +140.228 | — | — | 1499.689 | — / 0 | +0.055 |
| relayed | `claude-gpt-5.6-sol` | headers-only | 1 | 112 | 16777216 | -100.207 | +33.779 | — | — | 1499.807 | — / 0 | +0.057 |
| relayed | `claude-gpt-5.6-sol` | mid-stream | 1 | 112 | 16777216 | -0.548 | +37.105 | — | — | 1499.662 | 200 / 388 | +0.047 |

No provider request was observed in the incomplete-upload cases. After a
complete upload, no provider TCP close was observed on either path during the
recorded windows. The Anthropic responses stalled under back-pressure at each
sampled response stage. Codex sent the full response tail in each case before
the window ended. In the worker, native passthrough uses `upRes.pipe(clientRes)`,
while the Codex SSE transformer consumes `data` events without gating them on
`clientRes.write()` returning true. Clients received no status line in the
awaiting-headers or headers-only cases. In the headers-only case the provider
had already flushed its headers before the client disconnected. These probes
do not establish when a stalled response will eventually expire.

## Upgrade request

The raw client sends `GET /healthz` with `Connection: Upgrade, close` and
`Upgrade: fixture` to each path, then records the response and peer close.
The raw file preserves the full wire response as Base64, including its
chunk-framed body, and extracts the headers at the first delimiter only.

| Path | Status line | Upgrade header | Wire bytes | Connect to close (ms) |
| --- | --- | --- | --- | --- |
| direct | `HTTP/1.1 200 OK` | — | 1177 | 1.573 |
| relayed | `HTTP/1.1 200 OK` | — | 1250 | 2.311 |

## Half-close after a complete request

A raw client sends one complete `POST /v1/messages` (Anthropic model
`claude-sonnet-4-6`) to the supervisor's public port and waits until the fake
provider has the whole request body. It then closes only its write side by
calling `socket.end()`, and keeps reading; the control client makes no call at
that point. Time zero is taken just before that call, or for the control at the
same point of the schedule. The provider then answers on a fixed schedule with
the complete 257,982-byte fixture stream:

- **Answer pending:** no response byte before time zero; at +100 ms the
  provider sends its headers, the whole body and its end.
- **Headers after FIN:** at +100 ms the provider flushes its headers; at
  +300 ms it sends the whole body and its end.
- **Stream in progress:** before time zero the provider sends its headers and
  the first event, and the client waits until its decoded body holds that whole
  event, through its terminating blank line (in every run 0.039 to 0.051 ms
  before zero); at +100 ms the provider sends the rest of the body and its end.

Each case ran five times with each client, on one supervisor, inside a
1,500 ms observation window. The JS harness checks the chunk size line, the
CRLF after each chunk's data, and that each trailer field line starts with a
field name followed by a colon; it keeps only whole chunks and compares the
decoded body with the fixture. It does not validate chunk extension content
or trailer field values; the fixture sends neither. No record has a framing
error or bytes after the end of the body. The table gives each
column's range over the five runs. Both time columns are offsets from time
zero to a callback in the client process: "end of input" is when the client's
`end` event ran, "close" when its `close` event ran. They are not packet
timestamps.

| Case | Client | Status line | Wire bytes | Body | Client end | Zero to end of input (ms) | Zero to close (ms) | Provider response |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Answer pending | half-close | — | 0 | none | orderly | +0.104 to +0.271 | +0.130 to +0.335 | completed at +100.415 to +100.869 |
| Answer pending | control | `HTTP/1.1 200 OK` | 258173–258181 | complete | orderly | +102.910 to +104.289 | — (left open) | completed at +100.558 to +100.786 |
| Headers after FIN | half-close | — | 0 | none | orderly | +0.105 to +0.174 | +0.133 to +0.226 | completed at +300.030 to +301.240 |
| Headers after FIN | control | `HTTP/1.1 200 OK` | 258173–258176 | complete | orderly | +303.322 to +303.747 | — (left open) | completed at +300.816 to +300.932 |
| Stream in progress | half-close | `HTTP/1.1 200 OK` | 388 | first event only (246 bytes), no final chunk | orderly | +0.089 to +0.125 | +0.115 to +0.155 | completed at +100.665 to +100.904 |
| Stream in progress | control | `HTTP/1.1 200 OK` | 258187 | complete | orderly | +102.622 to +103.286 | — (left open) | completed at +99.750 to +100.651 |

"Orderly" means the client read end-of-stream with no socket error; no run
produced a reset. The provider's response has one outcome, the first of these
in its timeline: completed (its `finish` event), aborted (it closed unfinished,
or a write found it destroyed) or pending (neither within the window). All 30
completed. The provider's TCP connection is a separate observation: it did not
close during the window in any run. The fake usage collector received 30 POSTs,
one for each probe, the half-closed ones included. Every response head carries
`connection: close`: the supervisor copies the worker's response headers. The
control's end of input after the complete body comes from that header, not
from anything the client did.

**Measured rule:** after a complete request, the pinned supervisor ends the
connection as soon as the client half-closes and sends nothing further, while
the worker's request to the provider still completes; in these 15 half-close
samples the client's end-of-input callback ran 0.089 to 0.271 ms after its
`socket.end()` call, a figure for this host and load only.

So a client that half-closes while the answer is pending gets no status line at
all, whether the provider's headers come with the body or ahead of it. A client
that half-closes during a stream gets the bytes already written and a chunked
body cut before its final chunk. The 30 usage POSTs show that the worker still
read each provider stream to its end: in the baseline above, the 603 POSTs are
exactly the completed TTFB streams, and none of the 16 disconnect probes
produced one. This agrees with a reading of the source. The supervisor creates
its server with `http.createServer` (`lib/commands.js:2868`), and the plugin
never sets `httpAllowHalfOpen`. In Node 24.11.1 that option defaults to false,
so the server ends the socket when the client's FIN arrives. The relay in
`createShimRelay` attaches nothing that would cancel its worker request when
its client goes away. Not measured: the direct worker path (`serve-worker`) and
the Codex route.

The [raw JSON Lines file](baseline-node-samples/half-close.jsonl) holds the run
record, the supplied launch environment and one record per probe with its full event
timeline (offsets in milliseconds from time zero). Run started
2026-11-27T00:21:40.608743937Z and ended 2026-11-27T00:22:28.033990216Z (UTC,
`date` in the venue), source commit a8501f25175572071a0d085d34346dcf67e49b23,
Node v24.11.1, on the same host and kernel as above. Compressed frame SHA-256
(recorded at capture):
69242e16885e95630c264180384903fbc3267ce2fd2a642b89f6ee8c9c38fd7c. Raw JSON
Lines SHA-256 (verifiable):
a057e7df72405860774cd6e6f3de3e5ef5e2b2e17dfb599b4a2ea49c75cf9b8f.

```bash
VENUE_HOST=debian-13-trixie.gaudiy-platform ./hack/remote run bench BENCH_PROBE=half-close
```

`BENCH_PROBE=half-close` runs only this probe through `make -- bench`, and
`./hack/remote` accepts it only with `bench` as the one goal and no other
selector. A plain `bench` still runs the whole baseline above, unchanged.

## Cleanup

The measurement run verified that each pinned gateway child and worker exited
and that no ephemeral fixture port still had a listener. The measurements and
workload are unchanged by the later containment change.

The harness now runs pin export, dependency installation, and the Node job under
a Linux child subreaper. Detached orphans are adopted by that supervisor. The
supervisor signals only its own children and accepts `waitpid` returning
`ECHILD`, not a process listing or an environment marker, as proof of cleanup.
It fails on a cleanup deadline or when a normally successful run required forced
termination. The subreaper writes diagnostics to a private file, so containment
can prove emptiness or fail within its budget without waiting for the client
to read. Output is delivered afterward; as for other venue targets, an unread
connection can delay delivery and release of the venue lock. The wrapper removes
its private scratch (home, sockets, and files); the remote runner retains its
separate staging copy on failure.

The [cleanup controls](baseline-node-samples/cleanup-controls.txt) include
interruptions during the first supervisor's detached worker identity probe,
with an unmarked descendant in a separate process group. One control also
filled the harness's stderr pipe and verified containment without reading it. The
[post-run venue status](baseline-node-samples/venue-status.txt) links the
latest control's venue completion time and run identifier to the immediate
status check: attestation present, no gateway state, no standard listeners,
and lock free. The real CLI pin probe was not run.

## macOS (`xcode-27`)

The [macOS full raw JSON Lines file](baseline-node-samples/darwin/measurements.jsonl)
and [macOS half-close raw JSON Lines file](baseline-node-samples/darwin/half-close.jsonl)
capture the same pinned runtime contract on a hosted `xcode-27` GitHub Actions
runner (`node-baseline-darwin` job of `.github/workflows/test.yaml`, ephemeral VM
disposed after the job).

### Machine, run metadata, and digests

| Field | Observed value |
| --- | --- |
| Workflow run | `46725915367`, attempt `1` (`node-baseline-darwin`) |
| Gateway commit | `5c7c9f40a0de47b6705c4fa7930b575833c7e1ca` (`refs/heads/port/phase-3`) |
| Runner | `GitHub Actions 1000043416 macOS ARM64` (`xcode-27`) |
| Runner image | `macos27` `20261123.0387.2` |
| macOS / build / model | `27.0.1` / `26A434` / `VirtualMac2,1` |
| Source commit | `a8501f25175572071a0d085d34346dcf67e49b23` |
| Root tree | `22be5dae8859c7307906f938fa364b7ffadf006c` |
| Plugin tree | `aaf4f26b527c2ff08dbc47707a5f69e6ec2cf40a` |
| Plugin | `0.56.3` |
| CPU | `Apple M1 (Virtual)` |
| Physical / logical / available CPUs | `3` / `3` / `3` |
| Memory (bytes) | `7,516,192,768` |
| Kernel | `Darwin 27.0.0 Darwin Kernel Version 27.0.0: Tue Aug 11 21:00:07 PDT 2026; root:xnu-13432.1.9~1/RELEASE_ARM64_VMAPPLE arm64` |
| Node | `v24.11.1` |
| npm | `11.6.2` |
| Ajv | `8.20.0` |
| Full run started / ended (UTC) | `2026-12-01T19:24:56.743725Z` / `2026-12-01T19:29:01.158391Z` |
| Full run cleanup checked (UTC) | `2026-12-01T19:29:01.659423Z` |
| Full compressed frame SHA-256 (recorded at capture) | `c9ce9473bc95d6b6ae9ba3b6aba6f1a95e808e228dfde09dea2b9d17f70a25c1` |
| Full raw JSON Lines SHA-256 (verifiable) | `74b3559563c7609003695f429b2a8b0713d96e3166f9d979d888970b593644cc` |
| Half-close started / ended (UTC) | `2026-12-01T19:29:09.230743Z` / `2026-12-01T19:29:57.532858Z` |
| Half-close cleanup checked (UTC) | `2026-12-01T19:29:58.067070Z` |
| Half-close compressed frame SHA-256 (recorded at capture) | `e6d044d6de2f003042cdef72a2b0cdd0d10dd21f6a82e9dd24d43a6674ce821b` |
| Half-close raw JSON Lines SHA-256 (verifiable) | `391ffa170daf22a64909e23e3287ce3f37920cdfbe130d3312cc7c53b92206ba` |

The macOS harness invokes `make -- bench` (and `make -- bench BENCH_PROBE=half-close`)
after `./hack/venue-attest-ci` and `./hack/venue-check`, using `perl` (`Time::HiRes`)
for microsecond UTC timestamps, `sysctl -n hw.physicalcpu` for CPU count,
`sw_vers` and `sysctl -n hw.model` for OS metadata, `/usr/sbin/lsof` for port checks,
`ps -o ppid= -p $PID` / `ps -o stat= -p $PID` + `kill -0 $PID` for process inspection,
and `ps -o rss= -p $PID` (`darwin-ps-rss-kib`, macOS resident set size in KiB, not
Linux `VmRSS`). Launch environments are isolated to the supplied allowlists (`5` base
launch keys, `14` gateway/supervisor keys, and `15` readiness keys) with `CODEX_GATEWAY_CLAUDE_BIN`
pointing to a nonexistent path. The fake usage collector received `603` POSTs during the
full run (`0` during disconnect probes) and `30` POSTs during the half-close run.

### Performance (macOS)

| Series | Metric | Samples | Min (ms) | Median (ms) | p95 or p99 (ms) | Max (ms) |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | Readiness | 50 | 101.275 | 176.686 | 238.542 | 264.156 |
| 1 | TTFB | 200 | 10.700 | 16.596 | 32.299 | 39.544 |
| 2 | Readiness | 50 | 97.789 | 135.430 | 170.408 | 175.662 |
| 2 | TTFB | 200 | 10.000 | 16.613 | 28.346 | 31.328 |
| 3 | Readiness | 50 | 102.076 | 134.173 | 161.731 | 175.585 |
| 3 | TTFB | 200 | 10.103 | 17.476 | 49.662 | 67.898 |

| Series | Idle (s) | Supervisor ps RSS (KiB) | Worker ps RSS (KiB) | Sum (KiB) |
| --- | --- | --- | --- | --- |
| 1 | 60.002 | 88112 | 150784 | 238896 |
| 2 | 60.045 | 87712 | 156032 | 243744 |
| 3 | 60.003 | 81712 | 144096 | 225808 |

| Statistic | Across-series median | Across-series min–max |
| --- | --- | --- |
| Readiness p95 (ms) | 170.408 | 161.731–238.542 |
| TTFB p99 (ms) | 32.299 | 28.346–49.662 |
| Idle ps RSS sum (KiB) | 238896 | 225808–243744 |

#### Load at measurement boundaries (macOS)

| Series | Metric | Start UTC | Start load | End UTC | End load |
| --- | --- | --- | --- | --- | --- |
| 1 | readiness | 2026-12-01T19:24:57.290262Z | 109.80/68.83/29.29 | 2026-12-01T19:25:06.407744Z | 93.91/66.78/29.03 |
| 1 | ttfb | 2026-12-01T19:25:06.436789Z | 93.91/66.78/29.03 | 2026-12-01T19:25:10.623021Z | 86.71/65.74/28.88 |
| 1 | rss | 2026-12-01T19:25:10.638196Z | 86.71/65.74/28.88 | 2026-12-01T19:26:10.773894Z | 38.66/55.67/27.62 |
| 2 | readiness | 2026-12-01T19:26:11.197361Z | 38.66/55.67/27.62 | 2026-12-01T19:26:18.115813Z | 36.60/54.96/27.53 |
| 2 | ttfb | 2026-12-01T19:26:18.138473Z | 36.60/54.96/27.53 | 2026-12-01T19:26:22.198487Z | 34.47/54.22/27.43 |
| 2 | rss | 2026-12-01T19:26:22.222288Z | 34.47/54.22/27.43 | 2026-12-01T19:27:22.396416Z | 15.11/45.11/25.85 |
| 3 | readiness | 2026-12-01T19:27:23.034261Z | 15.11/45.11/25.85 | 2026-12-01T19:27:29.871819Z | 13.98/44.38/25.70 |
| 3 | ttfb | 2026-12-01T19:27:29.892953Z | 13.98/44.38/25.70 | 2026-12-01T19:27:34.327103Z | 13.18/43.71/25.57 |
| 3 | rss | 2026-12-01T19:27:34.357203Z | 13.18/43.71/25.57 | 2026-12-01T19:28:34.527476Z | 23.06/40.88/25.74 |

### Client disconnects (macOS)

| Path | Model | Disconnect stage | Provider requests | Provider request bytes | Provider response bytes offered | Provider headers (ms) | Provider finish (ms) | Provider TCP close (ms) | Pending write age (ms) | Observed (ms) | Client status / wire bytes | Client close (ms) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| direct | `claude-sonnet-4-6` | before-upload-end | 0 | 0 | 0 | — | — | — | — | 1503.013 | — / 0 | +0.710 |
| direct | `claude-sonnet-4-6` | awaiting-headers | 1 | 118 | 851968 | +102.935 | — | — | 1395.067 | 1501.078 | — / 0 | +0.258 |
| direct | `claude-sonnet-4-6` | headers-only | 1 | 118 | 851968 | -102.977 | — | — | 1497.353 | 1502.727 | — / 0 | +0.573 |
| direct | `claude-sonnet-4-6` | mid-stream | 1 | 118 | 16777216 | -3.934 | +78.580 | — | — | 1502.316 | 200 / 417 | +0.252 |
| direct | `claude-gpt-5.6-sol` | before-upload-end | 0 | 0 | 0 | — | — | — | — | 1503.563 | — / 0 | +0.193 |
| direct | `claude-gpt-5.6-sol` | awaiting-headers | 1 | 112 | 16777216 | +102.894 | +191.259 | — | — | 1499.897 | — / 0 | +0.315 |
| direct | `claude-gpt-5.6-sol` | headers-only | 1 | 112 | 16777216 | -101.927 | +57.233 | — | — | 1501.198 | — / 0 | +0.432 |
| direct | `claude-gpt-5.6-sol` | mid-stream | 1 | 112 | 16777216 | -1.205 | +50.145 | — | — | 1502.259 | 200 / 417 | +0.158 |
| relayed | `claude-sonnet-4-6` | before-upload-end | 0 | 0 | 0 | — | — | — | — | 1501.820 | — / 0 | +0.253 |
| relayed | `claude-sonnet-4-6` | awaiting-headers | 1 | 118 | 1703936 | +102.978 | — | — | 1392.432 | 1501.508 | — / 0 | +0.318 |
| relayed | `claude-sonnet-4-6` | headers-only | 1 | 118 | 1703936 | -101.436 | — | — | 1485.468 | 1500.568 | — / 0 | +0.270 |
| relayed | `claude-sonnet-4-6` | mid-stream | 1 | 118 | 2490614 | -2.877 | — | — | 1489.467 | 1501.161 | 200 / 388 | +0.088 |
| relayed | `claude-gpt-5.6-sol` | before-upload-end | 0 | 0 | 0 | — | — | — | — | 1502.139 | — / 0 | +0.351 |
| relayed | `claude-gpt-5.6-sol` | awaiting-headers | 1 | 112 | 16777216 | +102.157 | +238.483 | — | — | 1501.208 | — / 0 | +0.191 |
| relayed | `claude-gpt-5.6-sol` | headers-only | 1 | 112 | 16777216 | -102.337 | +76.232 | — | — | 1501.902 | — / 0 | +0.319 |
| relayed | `claude-gpt-5.6-sol` | mid-stream | 1 | 112 | 16777216 | -0.924 | +58.400 | — | — | 1500.709 | 200 / 388 | +0.061 |

Across all 16 cases, incomplete-upload cases saw zero provider requests and complete-upload
cases saw zero provider TCP closes within the 1,500 ms window. All six post-upload Codex
cases wrote all `16,777,216` response bytes before the window ended. For Anthropic
(`claude-sonnet-4-6`), `direct` `awaiting-headers`, `direct` `headers-only`, and all three
post-upload `relayed` stages stalled under back-pressure, while `direct` `mid-stream` wrote
all `16,777,216` response bytes and finished at `+78.580` ms inside the window.

### Upgrade request (macOS)

| Path | Status line | Upgrade header | Wire bytes | Connect to close (ms) |
| --- | --- | --- | --- | --- |
| direct | `HTTP/1.1 200 OK` | — | 1161 | 17.449 |
| relayed | `HTTP/1.1 200 OK` | — | 1232 | 6.539 |

### Half-close after a complete request (macOS)

Five runs per client on the relayed path (`claude-sonnet-4-6`); in `Stream in progress`,
`client-first-event` occurred `0.055` to `0.366` ms before time zero across the ten runs.

| Case | Client | Status line | Wire bytes | Body | Client end | Zero to end of input (ms) | Zero to close (ms) | Provider response |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Answer pending | half-close | — | 0 | none | orderly | +0.708 to +0.817 | +0.759 to +1.021 | completed at +103.199 to +107.278 |
| Answer pending | control | `HTTP/1.1 200 OK` | 258171–258172 | complete | orderly | +108.879 to +144.931 | — (left open) | completed at +103.483 to +106.442 |
| Headers after FIN | half-close | — | 0 | none | orderly | +0.522 to +4.855 | +0.596 to +5.115 | completed at +305.742 to +316.832 |
| Headers after FIN | control | `HTTP/1.1 200 OK` | 258165–258173 | complete | orderly | +310.086 to +322.503 | — (left open) | completed at +306.341 to +312.910 |
| Stream in progress | half-close | `HTTP/1.1 200 OK` | 388 | first event only (246 bytes), no final chunk | orderly | +0.193 to +0.954 | +0.223 to +0.985 | completed at +102.967 to +108.036 |
| Stream in progress | control | `HTTP/1.1 200 OK` | 258171 | complete | orderly | +107.578 to +147.776 | — (left open) | completed at +102.411 to +107.738 |

All 30 probes completed on the provider side without provider socket close, produced 30
usage POSTs, and had zero framing errors, excess bytes, or client socket errors.

### Containment and cleanup (macOS)

Both runs exited with `ownedProcessesAndListenersGone: true` and recorded the macOS
containment contract verbatim:

- Containment statement: `containment by runner teardown and marker sweep; absence of unmarked detached descendants not proven`
- Sweep: `marked, grouped and descendant processes of the job: none observed`
- Empty scans: `consecutiveEmptyScans: 3`, `scanIntervalMs: 100`, `observedDuringCleanup: 0`, `signaled: 0` (`preRunProcesses`: `301` full, `372` half-close)
