# Soatrix NVIDIA API rate limiter for Free Claude Code

This fork is a private-network reverse proxy between FCC and NVIDIA NIM. Claude Code continues speaking Anthropic Messages to FCC; FCC translates to NVIDIA's OpenAI-compatible Chat Completions API. No OpenCode, TLS interception, model renaming or context pruning is required.

```text
Paperclip -> local HTTP relay -> FCC -> NVIDIA rate limiter -> NVIDIA NIM
```

## Behaviour

- One worker/replica, configurable concurrent upstream responses (including SSE), FIFO admission with bounded pending requests. Default concurrency remains 1 for compatibility; set 4 for the four-executive workload.
- A global rolling 60-second quota counts **every outgoing attempt**, even HTTP errors, connection failures and retries. Each send is spaced by at least 60/RPM seconds; an optional additional minimum send-spacing floor can be set. Slow streams no longer block unrelated requests while capacity remains.
- HTTP 429 applies a shared cooldown and bounded exponential backoff, honouring numeric or HTTP-date Retry-After; retries happen only before downstream headers are sent. Exhaustion returns HTTP 429 with Retry-After (the upstream error when returned directly, or a local retry-budget error if readmission times out). Already-running streams continue during a cooldown; all new attempts and retries wait. Partial streams are never replayed.
- No request-body rewriting, tool-history pruning, model switching or fabricated SSE events. Raw streaming bytes are forwarded. Client disconnect cancels queued/active work and releases its admission slot.
- Separate proxy token authenticates FCC; the real NVIDIA credential lives only in the limiter. TLS verification remains on. The upstream host and supported routes are fixed.
- Startup waits 60 seconds before its first upstream attempt to avoid reusing the previous process's rolling window. Counters are in-memory, not distributed. **Never scale beyond one replica or use overlapping rolling updates.** Every consumer of the real NVIDIA key must use this limiter. Other NVIDIA token, daily, model and capacity quotas can still cause 429.
- GET /health is local readiness only; GET /stats requires Bearer proxy token; GET / is a small browser dashboard (token entered manually, not persisted). No prompt, response or credential logging.

## Docker / EasyPanel

Deploy this repo as a separate EasyPanel App in the same project/network as FCC, service name e.g. `rate-limiter`. Build using the root Dockerfile or use a GHCR image published from main after CI:
`ghcr.io/soatrix/nvidia-api-rate-limiter:latest`.
Prefer a recorded SHA tag or digest. Set internal port 8000, one replica, stop-first updates, no public domain or host port. Do not expose the dashboard to the internet.

Set the limiter's environment in EasyPanel (not in Git):
```dotenv
NVIDIA_NIM_API_KEY=<real NVIDIA key>
RATE_LIMIT_PROXY_TOKEN=<distinct random 32+ character token>
RATE_LIMIT_RPM=35
RATE_LIMIT_MAX_CONCURRENCY=4
RATE_LIMIT_MAX_PENDING=64
RATE_LIMIT_HOLDOUT=0
RATE_LIMIT_MAX_ATTEMPTS=3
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
| RATE_LIMIT_RPM | 25 (1–40) |
| RATE_LIMIT_MAX_CONCURRENCY | 1 (1–16; recommended initial executive test: 4) |
| RATE_LIMIT_HOLDOUT | 0 seconds (optional minimum spacing between sends, no completion holdout) |
| RATE_LIMIT_MAX_ATTEMPTS | 3 total attempts |
| RATE_LIMIT_BACKOFF_SECONDS | 15 (doubles, up to 120 unless Retry-After is longer) |
| RATE_LIMIT_QUEUE_TIMEOUT | 300 seconds admission/retry budget |
| RATE_LIMIT_READ_TIMEOUT | 600 seconds upstream idle read timeout |
| RATE_LIMIT_SHUTDOWN_TIMEOUT | 90 seconds (1–90; Docker stop grace must exceed it) |
| RATE_LIMIT_MAX_PENDING | 32 (includes active request) |
| HOST / PORT | 127.0.0.1 / 8000 (Docker HOST=0.0.0.0) |

For Soatrix's 40 RPM allowance, the suggested V2 settings are 35 RPM and 4 concurrent requests. Start with lower concurrency/RPM if the provider rejects requests; increase cautiously. Existing RATE_LIMIT_HOLDOUT values are interpreted as a minimum send-spacing floor, not a post-completion pause. Retain a single replica even when enabling concurrency. A request whose queue budget expires gets HTTP 503; an upstream 429 after retries remains a 429. Non-429 errors and network errors are not blindly replayed. Queue waits send no fake SSE frames before upstream status is known. The total stream duration is not limited by the queue timeout. Supported routes: GET /v1/models, POST /v1/chat/completions; other NVIDIA APIs (e.g. audio) are not routed by this implementation.

## Observability

Authenticated GET /stats retains existing counters and now reports:

- active: admitted upstream attempts (including streaming and response cleanup); max_concurrency: configured cap; peak_active: maximum observed since startup.
- pending: all admitted or waiting downstream requests, including body reads; queued: attempts currently awaiting admission.
- rpm: rolling request-start count; peak_rpm: highest observed rolling count since startup; limit: configured cap; min_send_spacing_seconds: effective pacing floor.
- admissions and finished_attempts: counted upstream attempt reservations and releases, including errors/cancellations.
- avg_queue_wait_seconds / max_queue_wait_seconds: waits of admitted attempts, including retries; avg_upstream_duration_seconds / max_upstream_duration_seconds: time occupying an upstream slot including streaming/cleanup.
- cooldown_seconds: remaining global admission cooldown, including startup holdout. A 429 may extend it while in-flight requests finish normally.

Counters reset on process restart. Metrics are per attempt except completed/failed/queue_rejected/disconnected, which are downstream request outcomes; they are not interchangeable. High queued/active with low RPM indicates concurrency or slow responses, not RPM saturation. If active never exceeds 1 while max_concurrency is 4 and queued is 0, inspect FCC/Paperclip admission limits before raising the limiter cap.

## Tests and publishing

`python -m pip install -r requirements.txt && python -m unittest discover -s tests -v`.
Tests use fake upstream responses and no NVIDIA quota. CI runs tests and Docker build on PRs; publishes only main pushes after successful checks. Docker deployment requires explicit action in EasyPanel.

## Rollback

Drain agents and stop FCC, restore its prior image and NVIDIA credential, remove the base override and restart FCC. Do not run direct NVIDIA calls alongside an active limiter on the same key. Rollback reintroduces the prior rate-limit risk. Keep a record of the prior image/configuration without committing credentials.
