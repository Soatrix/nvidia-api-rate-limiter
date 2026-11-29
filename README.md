# Soatrix NVIDIA API rate limiter for Free Claude Code

This fork is a private-network reverse proxy between FCC and NVIDIA NIM. Claude Code continues speaking Anthropic Messages to FCC; FCC translates to NVIDIA's OpenAI-compatible Chat Completions API. No OpenCode, TLS interception, model renaming or context pruning is required.

```text
Paperclip -> local HTTP relay -> FCC -> NVIDIA rate limiter -> NVIDIA NIM
```

## Behaviour

- One worker/replica, one active upstream response at a time (including SSE), FIFO lock with bounded pending requests.
- A global rolling 60-second quota counts **every outgoing attempt**, even HTTP errors, connection failures and retries. Sends are additionally spaced by 60/RPM seconds and a post-completion holdout.
- HTTP 429 applies a shared cooldown and bounded exponential backoff, honouring numeric or HTTP-date Retry-After; retries happen only before downstream headers are sent. Exhaustion returns the actual upstream error and Retry-After. Partial streams are never replayed.
- No request-body rewriting, tool-history pruning, model switching or fabricated SSE events. Raw streaming bytes are forwarded. Client disconnect cancels queued/active work and releases the lock.
- Separate proxy token authenticates FCC; the real NVIDIA credential lives only in the limiter. TLS verification remains on. The upstream host and supported routes are fixed.
- Startup waits 60 seconds before its first upstream attempt to avoid reusing the previous process's rolling window. Counters are in-memory, not distributed. **Never scale beyond one replica or use overlapping rolling updates.** Every consumer of the real NVIDIA key must use this limiter. Other NVIDIA token, daily, model and capacity quotas can still cause 429.
- GET /health is local readiness only; GET /stats requires Bearer proxy token; GET / is a small browser dashboard (token entered manually, not persisted). No prompt, response or credential logging.

## Docker / EasyPanel

Deploy this repo as a separate EasyPanel App in the same project/network as FCC, service name e.g. `nvidia-limiter`. Build using the root Dockerfile or use a GHCR image published from main after CI:
`ghcr.io/soatrix/nvidia-api-rate-limiter:latest`.
Prefer a recorded SHA tag or digest. Set internal port 8000, one replica, stop-first updates, no public domain or host port. Do not expose the dashboard to the internet.

Set the limiter's environment in EasyPanel (not in Git):
```dotenv
NVIDIA_NIM_API_KEY=<real NVIDIA key>
RATE_LIMIT_PROXY_TOKEN=<distinct random 32+ character token>
RATE_LIMIT_RPM=25
RATE_LIMIT_MAX_ATTEMPTS=3
RATE_LIMIT_QUEUE_TIMEOUT=300
RATE_LIMIT_READ_TIMEOUT=600
```
Generate a token with `openssl rand -hex 32`. For local Compose copy .env.example to .env, fill secrets, then `docker compose up -d --build`. Attach FCC to the same network; the standalone Compose file does not deploy FCC.

### FCC integration

The standard FCC NVIDIA provider in version 6.19.58 hardcodes its API base; NVIDIA_NIM_PROXY is a forward proxy setting, not a reverse-proxy base URL. Use the companion Soatrix/FCC-Docker base-URL override change. Do not set ANTHROPIC_BASE_URL on FCC to the limiter.

On FCC only, set:
```dotenv
FCC_NVIDIA_NIM_BASE_URL=http://soatrix-ai_nvidia-limiter:8000/v1
NVIDIA_NIM_API_KEY=<same RATE_LIMIT_PROXY_TOKEN>
```
Use the actual internal service DNS name; unset NVIDIA_NIM_PROXY. Remove the real NVIDIA credential from FCC's environment and persisted managed config. Retain FCC_PROXY_TOKEN and all Paperclip/Claude Code settings unchanged. Ensure FCC's existing timeouts allow queueing and streaming, and its own retries are bounded; the limiter counts those attempts too. Deploy the limiter first, verify health, then deploy the compatible FCC image. No Paperclip redeploy needed.

Verify from FCC (do not print secrets):
```sh
curl -fsS http://soatrix-ai_nvidia-limiter:8000/health
curl -fsS -H "Authorization: Bearer $NVIDIA_NIM_API_KEY" http://soatrix-ai_nvidia-limiter:8000/stats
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
| RATE_LIMIT_HOLDOUT | 1.67 seconds |
| RATE_LIMIT_MAX_ATTEMPTS | 3 total attempts |
| RATE_LIMIT_BACKOFF_SECONDS | 15 (doubles, up to 120 unless Retry-After is longer) |
| RATE_LIMIT_QUEUE_TIMEOUT | 300 seconds admission/retry budget |
| RATE_LIMIT_READ_TIMEOUT | 600 seconds upstream idle read timeout |
| RATE_LIMIT_MAX_PENDING | 32 (includes active request) |
| HOST / PORT | 127.0.0.1 / 8000 (Docker HOST=0.0.0.0) |

Start with 25 RPM; increase cautiously only after observing actual errors and queue times. A request whose queue budget expires gets HTTP 503; an upstream 429 after retries remains a 429. Non-429 errors and network errors are not blindly replayed. Queue waits send no fake SSE frames before upstream status is known. The total stream duration is not limited by the queue timeout. Supported routes: GET /v1/models, POST /v1/chat/completions; other NVIDIA APIs (e.g. audio) are not routed by this implementation.

## Tests and publishing

`python -m pip install -r requirements.txt && python -m unittest discover -s tests -v`.
Tests use fake upstream responses and no NVIDIA quota. CI runs tests and Docker build on PRs; publishes only main pushes after successful checks. Docker deployment requires explicit action in EasyPanel.

## Rollback

Drain agents and stop FCC, restore its prior image and NVIDIA credential, remove the base override and restart FCC. Do not run direct NVIDIA calls alongside an active limiter on the same key. Rollback reintroduces the prior rate-limit risk. Keep a record of the prior image/configuration without committing credentials.
