# llm-relay

One local base URL for every LLM gateway. Claude Code, Codex and anything else
speaking the Anthropic Messages or OpenAI Chat/Responses wire formats point at
`http://127.0.0.1:18765`; the relay reads `model` from each request, picks the
gateway that serves it, swaps in that gateway's credential and streams the
response back untouched.

There is **no protocol translation**: it only works with gateways that already
speak the protocol the client uses (the gateways it was built for serve
`/v1/messages`, `/v1/chat/completions` and `/v1/responses`). In exchange,
thinking signatures, SSE events and tool calls pass through byte-for-byte.

## Install

```sh
go build -trimpath -o ~/.local/bin/llm-relay .
llm-relay init            # ~/.config/llm-relay/{config.yaml,client.key}, never overwrites
$EDITOR ~/.config/llm-relay/config.yaml
llm-relay install-agent   # macOS: launchd agent; Linux: systemd user unit. Starts at login, restarts on crash
llm-relay routes          # which provider serves which model
```

Logs: `~/Library/Logs/llm-relay.log` on macOS,
`~/.local/state/llm-relay/llm-relay.log` on Linux — one line per request,
never tokens. The relay rotates it at 20 MB and keeps 3 old files; crashes
land in `llm-relay.stderr.log` next to it.

A request ends as `proxied` (a provider answered) or `not proxied` (the relay
answered itself: wrong client key, unknown model, no provider reachable; with
`status` and `reason`). Request and response bodies are not logged, with one
exception: for an upstream answer with status 400 or above, the first 300
bytes of its body go into the `error` field of the `proxied` / `failover`
line, so the gateway's reason survives. Strings shaped like credentials
(`Bearer …`, `sk-…`, JWTs, any 32+ character token) are masked by pattern;
that is best effort, so treat the log as you would the gateway's error pages.

`install-agent` waits (up to `-wait 2m`) for a moment with no request in
flight before it reloads a running agent, because reloading cuts open streams;
`-force` reinstalls anyway.

On Linux the service does not see your shell's exports: give upstream secrets
through `auth.cmd` (e.g. `[secret-tool, lookup, service, llm-relay-newgw]` or
`[cat, ~/.config/llm-relay/newgw.token]`), and run `loginctl enable-linger`
if the relay should keep running after you log out.

## Add a gateway

Append a provider. Its models are discovered from `GET /v1/models` within
seconds — the config is hot-reloaded, no restart, and an invalid file is
rejected while the running config keeps serving.

```yaml
providers:
  - name: newgw
    base_url: https://newgw.example.com
    auth:
      cmd: [security, find-generic-password, -s, llm-relay/newgw, -w]
      # or: env: NEWGW_TOKEN      header: x-api-key   ttl: 5m
    # discover: false            # gateway has no /v1/models
    # models: [some-model]       # served in addition to discovered ones
```

Store the secret once (macOS Keychain): `security add-generic-password -U -s llm-relay/newgw -a "$USER" -w`.

Model lists are polled every 10 minutes. A provider whose slots are all busy
is asked again after a minute; a failing one backs off from 1 minute up to
10, with one warning per failure streak and one line when it recovers.
A config reload keeps a provider's discovered models while its `base_url` is
unchanged and its cached token while its `auth` is unchanged, so editing
another setting neither drops models until the next poll nor re-runs `auth.cmd`.

A client's `GET /v1/models` (what `/model` shows) asks every provider. Once a
provider has returned a list, a later listing asks it only if it has a free
slot, and shows its last list when it is busy or fails; that list is as old
as the provider's last successful poll or listing. A provider that has not
returned a list yet is waited for up to 5 s for a slot and left out if the
listing fails.

Each request's model (a `[1m]`-style suffix is ignored) gets an ordered
candidate list, shown by `llm-relay routes`:
1. providers of the first matching `routes` glob, in listed order
2. every other provider serving the model (discovered or `models:`), in provider order
3. only if nobody serves it: `default_provider`, else `400` listing known models

## Failover (same model, other gateway)

When the first candidate fails, the same request goes to the next one. The
client resends the full conversation every turn, so nothing is lost; the
provider is picked before any byte reaches the client, so it never sees half
an answer. Only the prompt cache is cold after a switch.

| Upstream answer | Effect |
|---|---|
| 402, or 429/403/400 mentioning quota/balance/credit | next provider; skip this one for `quota_cooldown` (30m) |
| 429 rate limit (TPM/RPM) | next provider (`cooldown`, 1m); when it is the last candidate, wait out a shared per-`(provider, model)` backoff gate (single probe on expiry, releasing the provider's concurrency slot while sleeping) for up to `failover.rate_limit_wait` (90s, `0` disables). If it still fails, relay 429 with `X-Should-Retry: true` and `Retry-After` capped to ≤ 60s (default `15`) so clients keep retrying |
| 401 after token refresh, 403, 408, 5xx, network/TLS error | next provider; skip for `cooldown` (1m) |
| 404 | next provider, no cooldown (stale model list) |
| no credential (`auth.cmd` failed, `auth.env` empty) | next provider; this one is tried last for `cooldown`. Not resent and not held as an outage: with no provider left the client gets a retryable `503` carrying the helper's error |
| other 4xx (bad request, too large) | returned to the client unchanged |
| `event: error` overloaded/rate-limit mid-stream | passed through; provider cools so the client's retry lands elsewhere |

`Retry-After` wins when longer. When every candidate is cooling, the one that
recovers soonest is still tried. Cooldowns are per provider+model and survive
config reloads; after one expires the next request probes the original
provider again. `llm-relay reset [provider]` ends them now. The serving
provider is in the `X-Relay-Provider` response header, the path taken in
`X-Relay-Failover`, and every switch is logged at WARN.

To fail over a model, it only has to be served by two providers:

```yaml
routes:
  - {match: "claude-*", providers: [gw-a, gw-b]}
```

A second key for the same gateway counts as a second provider: same
`base_url`, its own `auth` and `max_concurrent`. It gives the model somewhere
to fail over to; it does not add concurrency yet — requests queue for the first
provider's slots and only move to the second when the first fails.

## Lossy networks

Some gateways sit behind slow or lossy paths (measured to one cross-border,
Cloudflare-fronted gateway: TLS handshakes 0.6–14 s, up to a third never finishing). The relay absorbs this so
CLIs don't fail:

| Layer | What it does | Setting (`network:`) |
|---|---|---|
| Hedged TLS dial | a handshake still running after 2 s is raced by another on the next IP, up to 3; first wins | `hedge_after: 2s`, `max_parallel: 3`, `connect_timeout: 15s` |
| Keep-warm | providers idle for 30 s get a cheap `GET /v1/models`, so requests reuse a live HTTP/2 connection and never wait for a handshake | `keep_warm: 30s` (0 disables) |
| Health pings | HTTP/2 connections quiet for 45 s are pinged; no pong in 20 s → dropped before a request lands on them | fixed |
| Lanes | each provider gets independent connections; a request avoids a lane that has requests in flight but no byte for 5 s, then picks the least busy (chosen when it gets its provider slot, not when it started queueing); quiet traffic stays on lane 0 with the others warm as standbys | `connections: 2` (1–4) |
| Same-provider retry | no response at all (reset, EOF, dial failure) → resend to the same provider, on another lane, before failing over. For the last candidate, fast transient gateway errors (`502`/`503`/`504`/`529` under 30 s) are retried the same way; if still failing, `Retry-After` > 60 s is stripped and `X-Should-Retry: true` is set | `retries: 1` |
| Concurrency limit | at most `max_concurrent` requests in flight per provider (a whole stream holds a slot); the rest queue FIFO in the relay instead of drawing the gateway's 429. A concurrency 429 that still arrives (another client on the same key) is resent to the same provider for up to 60 s, no cooldown, no failover. Models matching `priority_models` are served before others, and `reserved_slots` of the cap are kept for them; another request that has queued 30 s is served in arrival order with them | `providers[].max_concurrent` (e.g. 4), `priority_models`, `reserved_slots` |
| Outage hold | no provider gives any HTTP answer (network down: DNS/TLS failing everywhere) → the request is held and retried (1 s doubling to 10 s) until the network is back; the client just sees a slow reply | `outage_wait: 3m` (0 = fail fast) |
| Stale-if-error DNS | resolver fails → the last good answer (≤ 24 h) is used; counted as `stale_dns` in status | — |
| Retryable failure | still unreachable after the hold → `503` + `Retry-After: 3` + `x-should-retry: true`, which Claude Code and Codex retry (10 tries for Claude Code, so a held relay stretches its tolerance from a few minutes to ~35) | — |

`llm-relay status` shows `outage_since` (no provider reachable since then) and
`last_upstream_ok`, which tells a network outage from a broken gateway: if both
gateways stopped answering at once and `stale_dns` climbs, it is the local
network (VPN / Wi-Fi), not the gateways.

**Priority.** Claude Code's background calls (titles, summaries, Explore
subagents on haiku) outnumber the interactive turn about 2 to 1. Measured over
four days with a cap of 4: 8223 requests queued for a slot, median 10.6 s,
27 hours in total, and the main opus turn was among them 766 times. Put the
interactive model first:

```yaml
providers:
  - name: gw-a
    max_concurrent: 4
    priority_models: ["claude-opus-*"]   # served before other queued requests
    reserved_slots: 1                    # never given to other models
```

`llm-relay status` shows `reserved` and `waiting_priority` per provider; each
slot wait is logged with its model and `priority=true|false`.

Priority alone would starve the other models while priority requests keep
arriving, so a request that has queued for 30 s (fixed) is treated like a
priority one and served in arrival order. The other models together still
never hold more than `max_concurrent - reserved_slots` slots. Under an
overload lasting longer than that, the interactive model therefore waits
behind older background requests.

A client that hangs up while its request still queues is logged as
`gave up waiting for a provider slot` and counted under `LEFT QUEUE` in
`llm-relay stats`; such a request never reached a provider.

Measure a path with `llm-relay probe [-n 20] <provider>` (fresh single vs
hedged handshakes); `llm-relay status` shows per-provider dial counters — few
dials relative to requests means connections are being reused.
`LLM_RELAY_DEBUG=1` logs keep-warm results and connection reuse.

`llm-relay status` also lists each lane's in-flight requests and whether it
is stalled; the `lane` field in each `proxied` log line says where a request
went.

When the upstream dies **before** the first response byte, the request is
retried on another lane / provider and the client never notices.

When it dies **mid-stream**, what helps depends on the client. Claude Code
recovers only when a stream ends with no content block completed — it then
re-asks without streaming; any other ending is final (measured: a clean end
after a completed block is accepted as the whole answer, an in-stream
`overloaded_error` and a dropped connection both become a final "API Error").
So the relay forwards Anthropic Messages streams whole-event and holds every
`content_block_stop` until just before `message_delta`; text and tool input
still stream live. If the upstream is lost, truncates the stream, or sends an
`event: error` before that point, the relay ends the response cleanly and
Claude Code fetches the answer again on its own (the lost partial is paid
twice). Other streams (Codex Responses) get an aborted connection, which Codex
retries. A restart drains in-flight requests (up to 90 s) instead of cutting
them.

What it cannot fix: packet loss still stalls the requests already on that
connection until TCP retransmits (lanes only keep it from spreading to new
ones), so those requests get slower, not failed. Curing that needs a better
route; HTTP/3 would help but UDP 443 was blocked on the network
it was built on.

**Thinking signatures & `tool_choice`.** Claude rejects a `thinking` block
another vendor signed (`400 Invalid signature` / `thought_signature`), e.g.
after the history passed through kimi. On that error the relay retries the
same provider without the foreign thinking blocks, then without any (merging
adjacent user turns if a thinking-only assistant turn is dropped); text, tool
calls and tool results are kept. Likewise, when a model rejects forced
`tool_choice` (`tool` / `any`) with 400, the relay drops `thinking` first if
it conflicts, or retries with `tool_choice: {"type":"auto"}`. Requests that
are not rejected are never rewritten. A provider that returns 404 on
`/v1/messages/count_tokens` is cached for 10 minutes (cleared by
`llm-relay reset`) and answered locally without taking a concurrency slot.

## Launch presets

The same config defines how clients are started, so gateways *and* launchers
live in one file. Each preset name becomes a shell command:

```yaml
default_preset: cta
presets:
  cta:                       # Claude Code
    client: claude
    description: Claude models
    model: "opus[1m]"        # ANTHROPIC_MODEL
    opus: claude-opus-5-5    # what /model opus|sonnet|haiku resolve to
    sonnet: claude-sonnet-5-5
    haiku: claude-haiku-4-5
    subagent: claude-haiku-4-5
    env: {CLAUDE_STREAM_IDLE_TIMEOUT_MS: "300000"}
  cxr:                       # Codex
    client: codex
    model: gpt-5.6-terra
    reasoning_effort: high
```

```sh
eval "$(llm-relay shell-init)"   # in ~/.zshrc: one alias per preset, plus ccr / ccp / ccnext
cta -p "hi"                      # = llm-relay run cta -p "hi"
cxr exec "hi"                    # Codex through the relay
ccnext cta                       # continue this directory's latest Claude session on cta
llm-relay presets                # list (ccp)
```

`run` execs the client directly (no wrapper process). It first clears every
gateway-related variable inherited from the shell, so a stale export cannot
redirect a session; then sets the relay URL, the local client key and the
preset's models. Codex gets the relay provider through `-c` overrides, so
`~/.codex/config.toml` needs no relay entry and the key never sits in the
shell. If the relay is down, `run` starts the launchd agent; it warns about
preset models no provider advertises. Bare `claude` / `codex` are untouched.

The client key only authenticates local tools to the relay; upstream tokens
never leave it.

## Troubleshooting

| Symptom | Check |
|---|---|
| `relay not reachable` | macOS: `launchctl kickstart -k gui/$(id -u)/io.github.zyaochen.llm-relay`; Linux: `systemctl --user restart llm-relay`; if not installed, `llm-relay install-agent` |
| slow or failing answers | `llm-relay stats [-since 24h]`: per-model latency (p50/p90) and slot waits, per-model tokens (input, cache write/read, output, prompt cache hit rate; Messages API only), per-provider 429/5xx/524, failovers, retries, mid-stream losses, and how many answers may have been billed twice. `count_tokens` calls and answers the relay gave itself are listed under the model table, not in it |
| a 4xx/5xx with no obvious cause | `grep 'status=4\|status=5' <log>`: the `error` field holds what the gateway said; `grep "not proxied"` shows requests the relay turned down itself |
| `no provider serves model` | `llm-relay routes`; add a `routes` entry or `default_provider` |
| stuck on the backup gateway | `llm-relay routes` shows `[cooling …]`; `llm-relay reset` |
| 401 from a gateway | credential command output: run the `auth.cmd` by hand |
| `503 … (credential)` | the relay could not get that provider's token: the message and `grep "credential unavailable"` in the log carry the helper's stderr; log in again or fix `auth` |
| config edit ignored | `grep "reload rejected"` in the log |
| upgrading the binary | `go build -trimpath -o ~/.local/bin/llm-relay . && llm-relay restart` — waits up to 2 min for a moment with no request in flight, else gives up; `-force` restarts anyway, draining in-flight streams up to 90 s while new connections wait (clients retry) |

## Develop

```sh
gofmt -l . && go vet ./... && go test -race ./...
```
