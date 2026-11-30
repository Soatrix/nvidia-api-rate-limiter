"""Single-worker NVIDIA reverse proxy for Free Claude Code (OpenAI upstream)."""
import asyncio
import hmac
import json
import logging
import math
import os
import re
import signal
import time

import uvicorn
from collections import deque
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime

import httpx
from starlette.requests import Request, ClientDisconnect
from starlette.responses import JSONResponse, HTMLResponse

log = logging.getLogger("uvicorn.error")
UPSTREAM = "https://integrate.api.nvidia.com"
HOP = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
       "te", "trailer", "transfer-encoding", "upgrade"}
PATHS = {("/v1/models", "GET"), ("/v1/chat/completions", "POST")}


def number(name, default, minimum, maximum, kind=float):
    try:
        value = kind(os.getenv(name, str(default)))
    except (ValueError, OverflowError):
        raise ValueError(f"{name} must be numeric") from None
    if not math.isfinite(value) or not minimum <= value <= maximum:
        raise ValueError(f"{name} must be between {minimum} and {maximum}")
    return value


@dataclass(frozen=True)
class Config:
    api_key: str = field(repr=False)
    token: str = field(repr=False)
    rpm: int = 25
    window: float = 60
    holdout: float = 0
    max_concurrency: int = 1
    attempts: int = 3
    backoff: float = 15
    queue_timeout: float = 300
    read_timeout: float = 600
    max_pending: int = 32
    max_body: int = 32 * 1024 * 1024
    startup_holdout: float = 60
    adaptive_initial: int = 0  # zero preserves fixed concurrency
    adaptive_min: int = 1
    adaptive_interval: float = 60
    adaptive_successes: int = 10
    stats_token: str = field(default="", repr=False)

    def __post_init__(self):
        if not self.stats_token:
            return
        collisions = tuple(
            name for name, credential in (("proxy_token", self.token), ("api_key", self.api_key))
            if self.stats_token == credential
        )
        if collisions:
            log.warning(
                "RATE_LIMIT_STATS_TOKEN collides with %s; monitoring access disabled",
                ", ".join(collisions),
                extra={"collision_classes": collisions},
            )
        elif not re.fullmatch(r"[A-Za-z0-9_-]{32,128}", self.stats_token):
            log.warning("RATE_LIMIT_STATS_TOKEN is invalid; monitoring access disabled")
        else:
            return
        object.__setattr__(self, "stats_token", "")

    @classmethod
    def from_env(cls):
        key = os.getenv("NVIDIA_NIM_API_KEY", "").strip()
        token = os.getenv("RATE_LIMIT_PROXY_TOKEN", "").strip()
        if not key:
            raise ValueError("NVIDIA_NIM_API_KEY is missing")
        if len(token) < 32:
            raise ValueError("RATE_LIMIT_PROXY_TOKEN must contain at least 32 characters")
        if token == key:
            raise ValueError("RATE_LIMIT_PROXY_TOKEN must differ from NVIDIA_NIM_API_KEY")
        if not key.isascii() or not token.isascii() or any(c.isspace() for c in key + token):
            raise ValueError("Credentials must be ASCII without whitespace")
        config = cls(key, token,
                   rpm=number("RATE_LIMIT_RPM", 25, 1, 40, int),
                   holdout=number("RATE_LIMIT_HOLDOUT", 0, 0, 60),
                   max_concurrency=number("RATE_LIMIT_MAX_CONCURRENCY", 1, 1, 16, int),
                   attempts=number("RATE_LIMIT_MAX_ATTEMPTS", 3, 1, 5, int),
                   backoff=number("RATE_LIMIT_BACKOFF_SECONDS", 15, 1, 120),
                   queue_timeout=number("RATE_LIMIT_QUEUE_TIMEOUT", 300, 1, 3600),
                   read_timeout=number("RATE_LIMIT_READ_TIMEOUT", 600, 1, 3600),
                   max_pending=number("RATE_LIMIT_MAX_PENDING", 32, 1, 128, int),
                   adaptive_initial=number("RATE_LIMIT_ADAPTIVE_INITIAL_CONCURRENCY", 0, 0, 16, int),
                   adaptive_min=number("RATE_LIMIT_ADAPTIVE_MIN_CONCURRENCY", 1, 1, 16, int),
                   adaptive_interval=number("RATE_LIMIT_ADAPTIVE_INTERVAL_SECONDS", 60, 10, 600),
                   adaptive_successes=number("RATE_LIMIT_ADAPTIVE_SUCCESS_TARGET", 10, 1, 100, int),
                   stats_token=os.getenv("RATE_LIMIT_STATS_TOKEN", ""))
        if config.adaptive_initial and not config.adaptive_min <= config.adaptive_initial <= config.max_concurrency:
            raise ValueError("Adaptive concurrency requires min <= initial <= max")
        return config


class DrainingError(Exception):
    """Admission closed for graceful service shutdown."""


class Gate:
    """Single-event-loop FIFO admission, shared by every model and retry.

    State transitions contain no await: checking capacity, reserving the RPM
    timestamp and incrementing active are atomic in this one worker.
    An admission slot remains held until the attempt's stream closes.
    """
    def __init__(self, config):
        self.config = config
        self.starts = deque()
        self.waiters = deque()
        self.changed = asyncio.Event()
        self.next_send = 0.0
        self.cooldown = time.monotonic() + config.startup_holdout
        self.active = 0
        self.draining = False
        self.peak_active = 0
        self.peak_rpm = 0
        self.admissions = 0
        self.queue_wait_total = 0.0
        self.queue_wait_max = 0.0
        self.finished_attempts = 0
        self.duration_total = 0.0
        self.duration_max = 0.0
        self.effective_concurrency = config.adaptive_initial or config.max_concurrency
        self.last_adjustment = time.monotonic()
        self.last_pressure = 0.0
        self.last_reduction = float('-inf')
        self.success_streak = 0
        self.adaptive_increases = 0
        self.adaptive_decreases = 0

    def notify(self):
        # Existing waiters hold the old event; future waiters get a fresh one.
        previous = self.changed
        self.changed = asyncio.Event()
        previous.set()

    def begin_shutdown(self):
        self.draining = True
        self.notify()

    def trim(self, now):
        while self.starts and self.starts[0] <= now - self.config.window:
            self.starts.popleft()

    async def reserve(self, deadline):
        ticket = object()
        queued_at = time.monotonic()
        self.waiters.append(ticket)
        self.notify()
        try:
            while True:
                if self.draining:
                    raise DrainingError
                now = time.monotonic()
                if now >= deadline:
                    raise TimeoutError("admission deadline")
                self.trim(now)
                limit = self.starts[0] + self.config.window if len(self.starts) >= self.config.rpm else 0
                ready = max(limit, self.next_send, self.cooldown)
                head = self.waiters[0] is ticket
                capacity = self.active < self.concurrency_limit
                if head and capacity and ready <= now:
                    self.waiters.popleft()
                    self.starts.append(now)
                    self.next_send = now + max(self.config.window / self.config.rpm, self.config.holdout)
                    self.active += 1
                    self.peak_active = max(self.peak_active, self.active)
                    self.peak_rpm = max(self.peak_rpm, len(self.starts))
                    self.admissions += 1
                    waited = now - queued_at
                    self.queue_wait_total += waited
                    self.queue_wait_max = max(self.queue_wait_max, waited)
                    self.notify()
                    return now
                # No slot reserved while sleeping. A 429, release, or cancelled
                # waiter wakes us to recheck the *current* global state.
                event = self.changed
                wake = min(deadline, ready) if head and capacity else deadline
                try:
                    async with asyncio.timeout(max(0, wake - now)):
                        await event.wait()
                except TimeoutError:
                    pass
        finally:
            if ticket in self.waiters:
                self.waiters.remove(ticket)
                self.notify()

    @property
    def concurrency_limit(self):
        return self.effective_concurrency if self.config.adaptive_initial else self.config.max_concurrency

    def blocking_reason(self, now, rpm):
        # Most immediate global admission constraint; not a cumulative timer.
        if self.draining:
            return 'draining'
        if self.cooldown > now:
            return 'cooldown'
        if self.active >= self.concurrency_limit:
            return 'concurrency'
        if rpm >= self.config.rpm:
            return 'rpm'
        if self.next_send > now:
            return 'pacing'
        return None

    def pressure(self):
        # Unknown NVIDIA 429 scope: keep global cooldown and count all attempts.
        # Reduce at most once per interval to avoid a cascade from in-flight calls.
        now = time.monotonic()
        self.last_pressure = now
        self.success_streak = 0
        if self.config.adaptive_initial and now - self.last_reduction >= self.config.adaptive_interval:
            new = max(self.config.adaptive_min, self.effective_concurrency // 2)
            if new < self.effective_concurrency:
                self.effective_concurrency = new
                self.last_adjustment = now
                self.last_reduction = now
                self.adaptive_decreases += 1
                self.notify()

    def success(self):
        if not self.config.adaptive_initial:
            return
        self.success_streak += 1
        now = time.monotonic()
        if (self.waiters and self.effective_concurrency < self.config.max_concurrency
                and self.success_streak >= self.config.adaptive_successes
                and now >= self.cooldown
                and now - max(self.last_pressure, self.last_adjustment) >= self.config.adaptive_interval):
            self.effective_concurrency += 1
            self.last_adjustment = now
            self.success_streak = 0
            self.adaptive_increases += 1
            self.notify()

    def release(self, started_at):
        self.active -= 1
        elapsed = time.monotonic() - started_at
        self.finished_attempts += 1
        self.duration_total += elapsed
        self.duration_max = max(self.duration_max, elapsed)
        self.notify()

    def defer(self, seconds):
        self.cooldown = max(self.cooldown, time.monotonic() + seconds)
        self.notify()

    def snapshot(self):
        now = time.monotonic()
        cutoff = now - self.config.window
        rpm = sum(start > cutoff for start in self.starts)
        return {
            "rpm": rpm,
            "limit": self.config.rpm,
            "peak_rpm": self.peak_rpm,
            "active": self.active,
            "draining": self.draining,
            "max_concurrency": self.config.max_concurrency,
            "effective_concurrency": self.concurrency_limit,
            "adaptive_enabled": bool(self.config.adaptive_initial),
            "adaptive_increases": self.adaptive_increases,
            "adaptive_decreases": self.adaptive_decreases,
            "queue_blocked_by": self.blocking_reason(now, rpm) if self.waiters else None,
            "peak_active": self.peak_active,
            "queued": len(self.waiters),
            "cooldown_seconds": max(0, math.ceil(self.cooldown - now)),
            "min_send_spacing_seconds": round(max(self.config.window / self.config.rpm, self.config.holdout), 3),
            "admissions": self.admissions,
            "finished_attempts": self.finished_attempts,
            "avg_queue_wait_seconds": round(self.queue_wait_total / max(1, self.admissions), 3),
            "max_queue_wait_seconds": round(self.queue_wait_max, 3),
            "avg_upstream_duration_seconds": round(self.duration_total / max(1, self.finished_attempts), 3),
            "max_upstream_duration_seconds": round(self.duration_max, 3),
        }


def retry_delay(headers, attempt, base):
    value = headers.get("retry-after", "").strip()
    delay = 0.0
    if value:
        try:
            delay = float(value)
        except ValueError:
            try:
                delay = parsedate_to_datetime(value).timestamp() - time.time()
            except (ValueError, TypeError, OverflowError):
                delay = 0.0
    if not math.isfinite(delay):
        delay = 0.0
    return max(delay, min(120, base * (2 ** (attempt - 1))))


def response_headers(upstream, delay=None):
    excluded = HOP | {s.strip().lower() for s in upstream.headers.get("connection", "").split(",")}
    headers = [(k.lower(), v) for k, v in upstream.headers.raw if k.decode("ascii").lower() not in excluded]
    if delay is not None:
        headers = [(k, v) for k, v in headers if k.lower() != b"retry-after"]
        headers.append((b"retry-after", str(math.ceil(delay)).encode("ascii")))
    return headers


DASHBOARD = """<!doctype html><meta charset=utf-8><title>NVIDIA rate limiter</title>
<style>body{font:16px system-ui;max-width:800px;margin:3rem auto;padding:1rem}pre{white-space:pre-wrap;background:#eee;padding:1rem}input{width:65%}</style>
<h1>NVIDIA rate limiter</h1><p>Internal FCC gateway — enter the proxy token to view live counters.</p>
<input type=password id=token autocomplete=off aria-label="Proxy token"><button id=refresh>Refresh</button>
<pre id=stats>Not authenticated</pre><script>
async function load(){try{const r=await fetch('/stats',{headers:{Authorization:'Bearer '+document.getElementById('token').value},cache:'no-store'});document.getElementById('stats').textContent=JSON.stringify(await r.json(),null,2)}catch(e){document.getElementById('stats').textContent='Unavailable'}}
document.getElementById('refresh').onclick=load;
setInterval(()=>{if(document.getElementById('token').value)load()},5000);
</script>"""


class Proxy:
    def __init__(self, config=None, client=None):
        self.config = config
        self.client = client
        self.gate = Gate(config) if config else None
        self.pending = 0
        self.draining = False
        self.stats = dict(attempts=0, upstream_429=0, retries=0, completed=0,
                          failed=0, queue_rejected=0, disconnected=0,
                          disconnected_reading_body=0, disconnected_queued=0,
                          disconnected_upstream=0, disconnected_streaming=0)
        self.models = {}

    def model_metrics(self, path, body):
        # Bounded, authenticated operational metadata only; never log request bodies.
        label = '__models__' if path == '/v1/models' else '__unknown__'
        if path == '/v1/chat/completions':
            try:
                parsed = json.loads(body)
                model = parsed.get('model') if isinstance(parsed, dict) else None
                if isinstance(model, str) and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._:/-]{0,159}', model):
                    label = model
            except (ValueError, UnicodeError, RecursionError):
                pass
        if label not in self.models and len(self.models) >= 32:
            label = '__other__'
        return self.models.setdefault(label, dict(requests=0, attempts=0, retries=0,
            upstream_429=0, completed=0, failed=0, disconnected=0, queue_rejected=0,
            queue_wait_total=0.0, queue_wait_max=0.0, upstream_total=0.0,
            upstream_max=0.0, finished_attempts=0, headers_total=0.0, headers_count=0))

    def model_snapshot(self):
        result = {}
        for name, m in self.models.items():
            result[name] = {k: v for k, v in m.items() if not k.endswith('_total')}
            result[name].update(avg_queue_wait_seconds=round(m['queue_wait_total']/max(1,m['attempts']),3),
                max_queue_wait_seconds=round(m['queue_wait_max'],3),
                avg_upstream_duration_seconds=round(m['upstream_total']/max(1,m['finished_attempts']),3),
                max_upstream_duration_seconds=round(m['upstream_max'],3),
                avg_upstream_headers_seconds=round(m['headers_total']/max(1,m['headers_count']),3))
        return result

    def begin_shutdown(self, sig=None):
        if self.draining:
            return
        self.draining = True
        if self.gate:
            self.gate.begin_shutdown()
        reason = signal.Signals(sig).name if sig is not None else "lifespan"
        log.info("Drain started reason=%s pending=%s active=%s queued=%s", reason,
                 self.pending, self.gate.active if self.gate else 0,
                 len(self.gate.waiters) if self.gate else 0)

    async def __call__(self, scope, receive, send):
        if scope["type"] == "lifespan":
            while True:
                event = await receive()
                if event["type"] == "lifespan.startup":
                    try:
                        self.config = self.config or Config.from_env()
                        self.gate = self.gate or Gate(self.config)
                        if self.draining:
                            self.gate.begin_shutdown()
                        self.client = self.client or httpx.AsyncClient(
                            timeout=httpx.Timeout(30, read=self.config.read_timeout),
                            limits=httpx.Limits(max_connections=self.config.max_concurrency,
                                                max_keepalive_connections=self.config.max_concurrency),
                            follow_redirects=False, trust_env=False)
                    except ValueError as exc:
                        await send({"type": "lifespan.startup.failed", "message": str(exc)})
                        return
                    except Exception as exc:
                        await send({"type": "lifespan.startup.failed", "message": f"Startup failed: {type(exc).__name__}"})
                        return
                    log.info("Limiter ready rpm=%s concurrency=%s max_pending=%s queue_timeout=%ss read_timeout=%ss startup_cooldown=%ss",
                             self.config.rpm, self.config.max_concurrency, self.config.max_pending,
                             self.config.queue_timeout, self.config.read_timeout, self.config.startup_holdout)
                    await send({"type": "lifespan.startup.complete"})
                elif event["type"] == "lifespan.shutdown":
                    self.begin_shutdown()
                    if self.client:
                        await self.client.aclose()
                    log.info("Limiter shutdown complete active=%s pending=%s",
                             self.gate.active if self.gate else 0, self.pending)
                    await send({"type": "lifespan.shutdown.complete"})
                    return
        if scope["type"] != "http":
            return
        request = Request(scope, receive)
        path, method = request.url.path, request.method

        async def reply(status, message, headers=None):
            await JSONResponse({"error": {"message": message}}, status_code=status,
                               headers=headers)(scope, receive, send)

        if path == "/health" and method == "GET":
            status = "draining" if self.draining else "healthy" if self.client else "starting"
            await JSONResponse({"status": status}, status_code=200 if status == "healthy" else 503)(scope, receive, send)
            return
        if path == "/" and method == "GET":
            await HTMLResponse(DASHBOARD, headers={"Cache-Control": "no-store",
                "X-Content-Type-Options": "nosniff", "Referrer-Policy": "no-referrer"})(scope, receive, send)
            return
        if not self.client or not self.config or not self.gate:
            await reply(503, "Proxy not ready")
            return
        authorization = request.headers.getlist("authorization")
        proxy_auth = monitor_auth = False
        stats_route = path == "/stats" and method == "GET"
        if len(authorization) == 1:
            supplied = authorization[0].encode("latin-1")
            proxy_auth = hmac.compare_digest(supplied, ("Bearer " + self.config.token).encode())
            raw_path = scope.get("raw_path")
            # ASGI may omit raw_path or set it to None. The decoded path alone
            # cannot prove that the client used the literal /stats path.
            if (stats_route and raw_path == b"/stats" and scope["query_string"] == b""
                    and self.config.stats_token and not proxy_auth):
                monitor_auth = hmac.compare_digest(supplied, ("Bearer " + self.config.stats_token).encode())
        if not (proxy_auth or monitor_auth):
            await reply(401, "Invalid proxy token", {"Cache-Control": "no-store"})
            return
        if stats_route:
            snapshot = {**self.stats, **self.gate.snapshot(), "pending": self.pending}
            if proxy_auth:
                snapshot["by_model"] = self.model_snapshot()
            await JSONResponse(snapshot, headers={"Cache-Control": "no-store"})(scope, receive, send)
            return
        if (path, method) not in PATHS:
            await reply(404, "Unsupported NVIDIA endpoint")
            return
        if self.draining:
            self.stats["queue_rejected"] += 1
            await reply(503, "Proxy draining for shutdown", {"Retry-After": "15"})
            return
        if self.pending >= self.config.max_pending:
            self.stats["queue_rejected"] += 1
            await reply(503, "Proxy queue full", {"Retry-After": "15"})
            return

        self.pending += 1
        started = False
        phase = 'reading_body'
        metrics = None
        try:
            body = bytearray()
            try:
                async with asyncio.timeout(30):
                    async for chunk in request.stream():
                        if len(body) + len(chunk) > self.config.max_body:
                            await reply(413, "Request too large")
                            return
                        body.extend(chunk)
            except ClientDisconnect:
                self.stats["disconnected"] += 1
                self.stats["disconnected_reading_body"] += 1
                return
            except TimeoutError:
                await reply(408, "Request body timeout")
                return

            metrics = self.model_metrics(path, body)
            metrics['requests'] += 1
            phase = 'queued'

            async def forward():
                nonlocal started, phase
                deadline = time.monotonic() + self.config.queue_timeout
                last_429 = False
                headers = {"Authorization": "Bearer " + self.config.api_key,
                           "Accept-Encoding": "identity",
                           "Accept": request.headers.get("accept", "*/*")}
                if body:
                    headers["Content-Type"] = request.headers.get("content-type", "application/json")
                for attempt in range(1, self.config.attempts + 1):
                    phase = 'queued'
                    queued_at = time.monotonic()
                    try:
                        admitted_at = await self.gate.reserve(deadline)
                    except DrainingError:
                        self.stats["queue_rejected"] += 1
                        metrics["queue_rejected"] += 1
                        await reply(503, "Proxy draining for shutdown", {"Retry-After": "15"})
                        return
                    except TimeoutError:
                        if last_429:
                            self.stats["failed"] += 1
                            metrics["failed"] += 1
                            remaining = max(1, math.ceil(self.gate.cooldown - time.monotonic()))
                            await reply(429, "NVIDIA rate limited the request; retry admission budget exhausted",
                                        {"Retry-After": str(remaining)})
                        else:
                            self.stats["queue_rejected"] += 1
                            metrics["queue_rejected"] += 1
                            await reply(503, "Proxy queue timeout", {"Retry-After": "15"})
                        return
                    try:
                        phase = "upstream"
                        self.stats["attempts"] += 1
                        metrics["attempts"] += 1
                        waited = admitted_at - queued_at
                        metrics["queue_wait_total"] += waited
                        metrics["queue_wait_max"] = max(metrics["queue_wait_max"], waited)
                        if attempt > 1:
                            self.stats["retries"] += 1
                            metrics["retries"] += 1
                        log.info("NVIDIA send attempt=%s rpm=%s/%s active=%s/%s queued=%s path=%s",
                                 attempt, len(self.gate.starts), self.config.rpm,
                                 self.gate.active, self.config.max_concurrency, len(self.gate.waiters), path)
                        # No await between reservation and starting this attempt.
                        # The global admission gate is not held across network I/O.
                        async with self.client.stream(method, UPSTREAM + path,
                                params=request.query_params.multi_items(), headers=headers,
                                content=bytes(body)) as upstream:
                            metrics['headers_total'] += time.monotonic() - admitted_at
                            metrics['headers_count'] += 1
                            delay = None
                            if upstream.status_code == 429:
                                self.stats["upstream_429"] += 1
                                metrics["upstream_429"] += 1
                                self.gate.pressure()
                                last_429 = True
                                delay = retry_delay(upstream.headers, attempt, self.config.backoff)
                                self.gate.defer(delay)
                                log.warning("NVIDIA 429; shared cooldown %.1fs", delay)
                                if attempt < self.config.attempts and self.gate.cooldown < deadline:
                                    # Release slot in finally; retry joins FIFO queue.
                                    continue
                            await send({"type": "http.response.start", "status": upstream.status_code,
                                        "headers": response_headers(upstream, delay)})
                            started = True
                            phase = 'streaming'
                            async for chunk in upstream.aiter_raw():
                                await send({"type": "http.response.body", "body": chunk, "more_body": True})
                            await send({"type": "http.response.body", "body": b"", "more_body": False})
                            outcome = "completed" if upstream.is_success else "failed"
                            self.stats[outcome] += 1
                            metrics[outcome] += 1
                            if upstream.is_success:
                                self.gate.success()
                            return
                    except (httpx.HTTPError, TimeoutError) as exc:
                        self.stats["failed"] += 1
                        metrics["failed"] += 1
                        log.warning("NVIDIA transport failure: %s", type(exc).__name__)
                        if started:
                            # Never replay a partial stream or disguise a truncated response as success.
                            raise
                        await reply(504 if isinstance(exc, (httpx.TimeoutException, TimeoutError)) else 502,
                                    "NVIDIA transport failure")
                        return
                    finally:
                        elapsed = time.monotonic() - admitted_at
                        metrics['finished_attempts'] += 1
                        metrics['upstream_total'] += elapsed
                        metrics['upstream_max'] = max(metrics['upstream_max'], elapsed)
                        self.gate.release(admitted_at)

            async def watch_disconnect():
                while (await receive())["type"] != "http.disconnect":
                    pass

            work = asyncio.create_task(forward())
            watcher = asyncio.create_task(watch_disconnect())
            try:
                done, _ = await asyncio.wait((work, watcher), return_when=asyncio.FIRST_COMPLETED)
                if work in done:
                    await work
                else:
                    self.stats["disconnected"] += 1
                    self.stats["disconnected_" + phase] += 1
                    metrics["disconnected"] += 1
            finally:
                for task in (work, watcher):
                    if not task.done():
                        task.cancel()
                await asyncio.gather(work, watcher, return_exceptions=True)
        finally:
            self.pending -= 1


class DrainingServer(uvicorn.Server):
    """Keep Uvicorn's signal lifecycle, closing admission before it drains."""
    def handle_exit(self, sig, frame):
        self.config.app.begin_shutdown(sig)
        super().handle_exit(sig, frame)


app = Proxy()


def main():
    timeout = number("RATE_LIMIT_SHUTDOWN_TIMEOUT", 90, 1, 90, int)
    server = DrainingServer(uvicorn.Config(
        app, host=os.getenv("HOST", "127.0.0.1"),
        port=number("PORT", 8000, 1, 65535, int), workers=1,
        lifespan="on", access_log=False, timeout_graceful_shutdown=timeout))
    server.run()
    if not server.started:
        raise SystemExit(3)


if __name__ == "__main__":
    main()
