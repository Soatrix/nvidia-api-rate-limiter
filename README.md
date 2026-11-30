# Soatrix NVIDIA API rate limiter for Free Claude Code

This fork is a private-network reverse proxy between FCC and NVIDIA NIM. Claude Code continues speaking Anthropic Messages to FCC; FCC translates to NVIDIA's OpenAI-compatible Chat Completions API. No OpenCode, TLS interception, model renaming or context pruning is required.

```text
Paperclip -> local HTTP relay -> FCC -> NVIDIA rate limiter -> NVIDIA NIM
```

## Behaviour

- One worker/replica, configurable concurrent upstream responses (including SSE), FIFO admission with bounded pending requests. Default concurrency remains 1 for compatibility; set 4 for the four-executive workload.
- A global rolling 60-second quota counts **every outgoing attempt**, even HTTP errors, connection failures and retries. Each send is spaced by at least 60/RPM seconds; an optional additional minimum send-spacing floor can be set. Slow streams no longer block unrelated requests while capacity remains.
- Optional adaptive concurrency starts at a configured safe ceiling, halves admission capacity on 429 (at most once per adjustment interval), and adds one slot only after a clean interval, enough successful downstream responses and queued demand. In-flight streams are not cancelled by a reduction. The hard rolling RPM ceiling and global cooldown remain unchanged.
- HTTP 429 applies a shared cooldown and bounded exponential backoff, honouring numeric or HTTP-date Retry-After; retries happen only before downstream headers are sent. Exhaustion returns HTTP 429 with Retry-After (the upstream error when returned directly, or a local retry-budget error if readmission times out). Already-running streams continue during a cooldown; all new attempts and retries wait. Partial streams are never replayed.
- No request-body rewriting, tool-history pruning, model switching or fabricated SSE events. Raw streaming bytes are forwarded. Client disconnect cancels queued/active work and releases its admission slot.
- Separate proxy token authenticates FCC; the real NVIDIA credential lives only in the limiter. TLS verification remains on. The upstream host and supported routes are fixed.
- Startup waits 60 seconds before its first upstream attempt to avoid reusing the previous process's rolling window. Counters are in-memory, not distributed. **Never scale beyond one replica or use overlapping rolling updates.** Every consumer of the real NVIDIA key must use this limiter. Other NVIDIA token, daily, model and capacity quotas can still cause 429.
- GET /health is local readiness only. The proxy token still grants GET /stats with aggregate and per-model counters and can be entered manually in the browser dashboard. A separate optional monitoring token grants only aggregate counters on exact GET /stats without a query string. No prompt, response or credential logging.

### Aggregate monitoring

Leave `RATE_LIMIT_STATS_TOKEN` unset to disable dedicated monitoring access. To enable it, configure an independently generated secret of 32–128 ASCII letters, digits, underscores or hyphens on the limiter. An invalid value or one matching either existing credential disables monitoring access and emits a warning without the value. The reader sends a single `Authorization: Bearer <monitoring token>` header over the private service route. Store and inject that header on the server side of a scoped connector. Both stats views send `Cache-Control: no-store`.

Monitoring requires the server to provide the original request path through ASGI `raw_path`, which the bundled Uvicorn server supplies. Requests with encoded variants or missing raw path metadata are denied for the monitoring credential. Forward the literal `/stats` path and reject rewritten or encoded paths at any intermediary.

The monitoring response contains only process-local totals, rolling-window RPM, limits, occupancy, queue state and timing summaries. Counters reset when the limiter process restarts. Attempts include retries and model discovery. Completed responses are successful upstream HTTP streams that finished forwarding. The monitoring view omits per-model labels and counters.

## Docker / EasyPanel

Deploy this repo as a separate EasyPanel App in the same project/network as FCC, service name e.g. `rate-limiter`. Build using the root Dockerfile or use a GHCR image published from main after CI:
`ghcr.io/soatrix/nvidia-api-rate-limiter:latest`.
Prefer a recorded SHA tag or digest. Set internal port 8000, one replica, stop-first updates, no public domain or host port. Do not expose the dashboard to the internet.

Set the limiter's environment in EasyPanel (not in Git):
```dotenv
NVIDIA_NIM_API_KEY=<real NVIDIA key>
RATE_LIMIT_PROXY_TOKEN=<distinct random 32+ character token>
RATE_LIMIT_RPM=35
RATE_LIMIT_MAX_CONCURRENCY=10
RATE_LIMIT_ADAPTIVE_INITIAL_CONCURRENCY=4
RATE_LIMIT_ADAPTIVE_MIN_CONCURRENCY=1
RATE_LIMIT_ADAPTIVE_INTERVAL_SECONDS=60
RATE_LIMIT_ADAPTIVE_SUCCESS_TARGET=10
RATE_LIMIT_MAX_PENDING=64
RATE_LIMIT_HOLDOUT=0
RATE_LIMIT_MAX_ATTEMPTS=2
RATE_LIMIT_QUEUE_TIMEOUT=300
RATE_LIMIT_READ_TIMEOUT=600
RATE_LIMIT_SHUTDOWN_TIMEOUT=90
```
Generate a token with `openssl rand -hex 32`. For local Compose copy .env.example to .env, fill secrets, then `docker compose up -d --build`. Attach FCC to the same network; the standalone Compose file does not deploy FCC.

### Safe updates and shutdown

EasyPanel uses Docker Swarm service-level update settings. A Dockerfile cannot override those settings. Configure one replica, **stop-first** updates AND rollbacks, a 120-second stop grace period and a 60-second update monitor. The Compose example sets these values for deployments using it; EasyPanel-managed services must be configured separately. Drain agent work first, since even a graceful restart can interrupt requests that exceed the shutdown budget.

For the Soatrix EasyPanel service, when safe to replace the container:

```sh
sudo docker service update \
  --update-order stop-first --rollback-order stop-first \
  --stop-grace-period 120s --update-monitor 60s \
  soatrix-ai_rate-limiter
```

Verify these settings after subsequent EasyPanel redeployments; EasyPanel may overwrite them. Do not use start-first: two instances would have separate quota counters. The service's startup cooldown remains 60 seconds; health is locally available during that initial admission wait.

SIGTERM closes admission immediately and wakes queued attempts with HTTP 503 and Retry-After (if their downstream connection is still open). Active streams can complete within Uvicorn's 90-second graceful shutdown budget; longer ones may be cancelled. The 120-second Docker grace period leaves cleanup headroom. The readiness endpoint returns 503 while draining. No in-container restart loop or signal suppression is used. Startup and shutdown logs report non-secret configuration and signal reason; missing, short or identical credentials still cause startup failure. Exit 137 without OOM during a redeployment is consistent with Docker forcibly stopping a process after its grace period; inspect the Swarm task history to establish the trigger.

### FCC integration

The standard FCC NVIDIA provider in version 6.19.58 hardcodes its API base; NVIDIA_NIM_PROXY is a forward proxy setting, not a reverse-proxy base URL. Use the companion Soatrix/FCC-Docker base-URL override change. Do not set ANTHROPIC_BASE_URL on FCC to the limiter.

On FCC only, set:
```dotenv
FCC_NVIDIA_NIM_BASE_URL=http://soatrix-ai_rate-limiter:8000/v1
NVIDIA_NIM_API_KEY=<same RATE_LIMIT_PROXY_TOKEN>
```
Use the actual internal service DNS name; unset NVIDIA_NIM_PROXY. Remove the real NVIDIA credential from FCC's environment and persisted managed config. Retain FCC_PROXY_TOKEN and all Paperclip/Claude Code settings unchanged. Ensure FCC's existing timeouts allow queueing and streaming, and its own retries are bounded; the limiter counts those attempts too. Deploy the limiter first, verify health, then deploy the compatible FCC image. No Paperclip redeploy needed.

Verify from FCC (do not print secrets):
```sh
curl -fsS http://soatrix-ai_rate-limiter:8000/health
curl -fsS -H "Authorization: Bearer $NVIDIA_NIM_API_KEY" http://soatrix-ai_rate-limiter:8000/stats
```
Run a normal Paperclip/Claude request, then check stats: attempts should increase, rpm must not exceed the configured limit, and upstream_429/retries should reveal provider pressure. Verify streaming tool calls and concurrent agent runs before production rollout. Avoid printing keys in shared terminal logs.

For direct Claude Code use FCC's Anthropic endpoint (not the limiter):
```sh
export ANTHROPIC_BASE_URL=http://localhost:8082
export ANTHROPIC_AUTH_TOKEN=<FCC proxy token>
claude
```
Use a reachable FCC address. Paperclip's existing managed connection/relay remains unchanged.

## Environment

| Variable | Default |
|---|---|
| RATE_LIMIT_STATS_TOKEN | Unset (optional aggregate monitoring token) |
| RATE_LIMIT_RPM | 25 (1–40) |
| RATE_LIMIT_MAX_CONCURRENCY | 1 (1–16; recommended initial executive test: 4) |
| RATE_LIMIT_HOLDOUT | 0 seconds (optional minimum spacing between sends, no completion holdout) |
| RATE_LIMIT_ADAPTIVE_INITIAL_CONCURRENCY | 0 (disabled/fixed), 1–16 to enable |
| RATE_LIMIT_ADAPTIVE_MIN_CONCURRENCY | 1 (must be <= initial when enabled) |
| RATE_LIMIT_ADAPTIVE_INTERVAL_SECONDS | 60 (10–600; minimum adjustment/recovery interval) |
| RATE_LIMIT_ADAPTIVE_SUCCESS_TARGET | 10 (1–100 completed successful responses before increasing) |
| RATE_LIMIT_MAX_ATTEMPTS | 3 total attempts (recommended rollout profile: 2) |
| RATE_LIMIT_BACKOFF_SECONDS | 15 (doubles, up to 120 unless Retry-After is longer) |
| RATE_LIMIT_QUEUE_TIMEOUT | 300 seconds admission/retry budget |
| RATE_LIMIT_READ_TIMEOUT | 600 seconds upstream idle read timeout |
| RATE_LIMIT_SHUTDOWN_TIMEOUT | 90 seconds (1–90; Docker stop grace must exceed it) |
| RATE_LIMIT_MAX_PENDING | 32 (includes active request) |
| HOST / PORT | 127.0.0.1 / 8000 (Docker HOST=0.0.0.0) |

For Soatrix's reported 40 RPM allowance, retain a 35 RPM hard ceiling. The optional adaptive rollout profile above starts with four slots, reduces on 429 toward one slot and can gradually increase to ten only after sustained clean demand. This is an experimental upper bound, not a promise of 35 RPM or proof the upstream supports ten concurrent calls. At 17.3 seconds mean occupied-slot time, four slots sustain about 14 attempts/minute before cooldown; ten slots could approach the 35 RPM ceiling if upstream conditions permit. If persistent 429s occur even at one slot, reduce the configured RPM and investigate model/token/account quota, Retry-After and other callers. Do not scope unknown 429s to one model: all models share a global cooldown unless the provider provides verified scope information. Keep the existing fixed mode by leaving adaptive initial at zero. The recommended two total attempts reduce amplification from nested caller retries. Existing RATE_LIMIT_HOLDOUT values are interpreted as a minimum send-spacing floor, not a post-completion pause. Retain a single replica even when enabling concurrency. A request whose queue budget expires gets HTTP 503; an upstream 429 after retries remains a 429. Non-429 errors and network errors are not blindly replayed. Queue waits send no fake SSE frames before upstream status is known. The total stream duration is not limited by the queue timeout. Supported routes: GET /v1/models, POST /v1/chat/completions; other NVIDIA APIs (e.g. audio) are not routed by this implementation.

## Observability

Authenticated GET /stats reports:

- active: admitted upstream attempts (including streaming and response cleanup); max_concurrency: configured cap; peak_active: maximum observed since startup.
- pending: all admitted or waiting downstream requests, including body reads; queued: attempts currently awaiting admission.
- rpm: rolling request-start count; peak_rpm: highest observed rolling count since startup; limit: configured cap; min_send_spacing_seconds: effective pacing floor.
- admissions and finished_attempts: counted upstream attempt reservations and releases, including errors/cancellations.
- avg_queue_wait_seconds / max_queue_wait_seconds: waits of admitted attempts, including retries; avg_upstream_duration_seconds / max_upstream_duration_seconds: time occupying an upstream slot including streaming/cleanup.
- cooldown_seconds: remaining global admission cooldown, including startup holdout. A 429 may extend it while in-flight requests finish normally.
- effective_concurrency, adaptive_enabled, adaptive_increases/decreases: current admission capacity and adjustment counters, distinct from the configured hard upper bound. A reduction may temporarily leave active above effective until existing streams drain.
- queue_blocked_by: snapshot of the immediate admission constraint (cooldown, concurrency, rpm, pacing, draining or null), not time spent in each state.
- by_model (proxy token only): bounded model-name buckets (up to 32 distinct keys plus overflow), including /v1/models, request/attempt/retry/429/outcome counts, admitted wait, full attempt duration and time to upstream headers. Model labels come from request JSON. Malformed model names are grouped. Header latency does not measure first-token latency.
- disconnected_reading_body/queued/upstream/streaming: where downstream HTTP disconnect occurred. These counters do not prove the cause or capture every external caller cancellation.

Counters reset on process restart. Metrics are per attempt except completed/failed/queue_rejected/disconnected, which are downstream request outcomes; they are not interchangeable. High queued/active with low RPM indicates concurrency or slow responses, not RPM saturation. If active never exceeds 1 while max_concurrency is 4 and queued is 0, inspect FCC/Paperclip admission limits before raising the limiter cap.

## Agent verification and caller deadlines

Do not submit all 45 agent checks simultaneously. Keep agents eligible but stagger verification and task dispatch; verify actual scheduler behavior. The queue timeout is a total admission/retry budget, not a downstream caller deadline or a maximum stream duration. FCC and ACPX/Paperclip verification must tolerate queue delay plus upstream time to headers and any caller-specific processing; an upstream read timeout is an idle read timeout, not an overall wall-clock limit. Increasing this limiter's timeout alone cannot prevent a shorter caller from cancelling. Do not emit fake SSE frames or early success headers to conceal a queued request. Confirm actual caller settings and redacted failure timings before changing them. Track 429 and disconnect rates by model and phase after the new profile is deployed, and compare successful completed work rather than attempts alone. Never raise limits merely to fill the queue.

## Tests and publishing

`python -m pip install -r requirements.txt && python -m unittest discover -s tests -v`.
Tests use fake upstream responses and no NVIDIA quota. CI runs tests and Docker build on PRs; publishes only main pushes after successful checks. Docker deployment requires explicit action in EasyPanel.

## Rollback

Drain agents and stop FCC, restore its prior image and NVIDIA credential, remove the base override and restart FCC. Do not run direct NVIDIA calls alongside an active limiter on the same key. Rollback reintroduces the prior rate-limit risk. Keep a record of the prior image/configuration without committing credentials.
