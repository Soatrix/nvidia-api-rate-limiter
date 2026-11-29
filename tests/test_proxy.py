import asyncio
import json
import time
import unittest
from dataclasses import replace
from unittest.mock import patch

import httpx
from nvidia_proxy import Config, Gate, Proxy, retry_delay


class Chunks(httpx.AsyncByteStream):
    async def __aiter__(self):
        yield b"data: one\n\n"
        await asyncio.sleep(.001)
        yield b"data: [DONE]\n\n"


class ProxyTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.config = Config("real-key", "local-token", rpm=2, window=.04, holdout=0,
                             backoff=.01, queue_timeout=1, startup_holdout=0)
        self.calls = []
        self.statuses = []
        self.active = 0
        self.peak = 0

        async def upstream(request):
            self.calls.append((time.monotonic(), request))
            self.active += 1
            self.peak = max(self.peak, self.active)
            await asyncio.sleep(.005)
            self.active -= 1
            status = self.statuses.pop(0) if self.statuses else 200
            if status == 429:
                return httpx.Response(429, headers={"Retry-After": ".02"}, stream=Chunks())
            return httpx.Response(status, headers={"Content-Type": "text/event-stream"}, stream=Chunks())

        self.upstream = httpx.AsyncClient(transport=httpx.MockTransport(upstream))
        self.app = Proxy(self.config, self.upstream)
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app), base_url="http://proxy",
                                       headers={"Authorization": "Bearer local-token"})

    async def asyncTearDown(self):
        await self.client.aclose()
        await self.upstream.aclose()

    async def test_retry_count_and_preserve_payload(self):
        self.statuses = [429, 200]
        body = b'{"model":"nvidia/test","messages":[{"role":"tool","content":"unchanged"}],"stream":true}'
        r = await self.client.post("/v1/chat/completions", content=body)
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.content, b"data: one\n\ndata: [DONE]\n\n")
        self.assertEqual(self.app.stats["attempts"], 2)
        self.assertEqual(self.app.stats["upstream_429"], 1)
        self.assertEqual(self.app.stats["retries"], 1)
        self.assertGreaterEqual(self.calls[1][0] - self.calls[0][0], .02)
        for _, req in self.calls:
            self.assertEqual(req.headers["authorization"], "Bearer real-key")
            self.assertEqual(req.content, body)
            self.assertEqual(str(req.url), "https://integrate.api.nvidia.com/v1/chat/completions")

    async def test_auth_and_fixed_routes(self):
        self.assertEqual((await self.client.get("/health", headers={"Authorization": ""})).status_code, 200)
        self.assertEqual((await self.client.get("/stats", headers={"Authorization": "Bearer wrong"})).status_code, 401)
        self.assertEqual((await self.client.get("/v1/models", headers={"Authorization": ""})).status_code, 401)
        self.assertEqual((await self.client.get("/anything")).status_code, 404)
        self.assertEqual(len(self.calls), 0)

    async def test_concurrent_and_rolling_window_including_errors(self):
        self.statuses = [500, 200, 200, 200, 200]
        results = await asyncio.gather(*(self.client.get("/v1/models") for _ in range(5)))
        self.assertEqual(sorted(r.status_code for r in results), [200, 200, 200, 200, 500])
        self.assertEqual(self.app.stats["attempts"], 5)
        self.assertEqual(self.peak, 1)
        times = [t for t, _ in self.calls]
        for i in range(2, len(times)):
            self.assertGreaterEqual(times[i] - times[i-2], .038)

    async def test_retry_exhausted(self):
        self.statuses = [429, 429, 429]
        r = await self.client.post("/v1/chat/completions", json={"model":"test"})
        self.assertEqual(r.status_code, 429)
        self.assertEqual(self.app.stats["attempts"], 3)
        self.assertIn("retry-after", r.headers)
        self.assertGreater(self.app.gate.cooldown, time.monotonic())
        self.assertEqual(self.app.gate.active, 0)

    async def test_queue_timeout_and_recovery(self):
        self.app.config = replace(self.config, queue_timeout=.02)
        self.app.gate.config = self.app.config
        self.app.gate.defer(.1)
        r = await self.client.get("/v1/models")
        self.assertEqual(r.status_code, 503)
        self.assertEqual(len(self.calls), 0)
        self.assertEqual(self.app.gate.active, 0)
        await asyncio.sleep(.11)
        self.assertEqual((await self.client.get("/v1/models")).status_code, 200)

    async def test_cancel_queued_request(self):
        slot = await self.app.gate.reserve(time.monotonic() + 1)
        task = asyncio.create_task(self.client.get("/v1/models"))
        await asyncio.sleep(.005)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.app.gate.release(slot)
        self.assertEqual(len(self.app.gate.waiters), 0)
        self.assertEqual(self.app.pending, 0)
        self.assertEqual((await self.client.get("/v1/models")).status_code, 200)

    def test_retry_after(self):
        self.assertEqual(retry_delay({"retry-after":"90"}, 1, 15), 90)
        self.assertEqual(retry_delay({}, 2, 15), 30)
        with patch("nvidia_proxy.time.time", return_value=0):
            self.assertEqual(retry_delay({"retry-after":"Thu, 01 Jan 1970 00:02:00 GMT"}, 1, 15), 120)

    async def test_slow_stream_holds_single_slot(self):
        first_chunk = asyncio.Event()
        release = asyncio.Event()
        class Slow(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b"data: first\n\n"
                first_chunk.set()
                await release.wait()
                yield b"data: [DONE]\n\n"
        async def slow(request):
            self.calls.append((time.monotonic(), request))
            return httpx.Response(200, stream=Slow())
        async with httpx.AsyncClient(transport=httpx.MockTransport(slow)) as client:
            self.app.client = client
            a = asyncio.create_task(self.client.get("/v1/models"))
            await first_chunk.wait()
            b = asyncio.create_task(self.client.get("/v1/models"))
            await asyncio.sleep(.01)
            self.assertEqual(len(self.calls), 1)
            release.set()
            self.assertEqual((await a).status_code, 200)
            self.assertEqual((await b).status_code, 200)

    async def test_four_streams_overlap_and_fifth_waits(self):
        self.app.config = replace(self.config, rpm=40, window=.04, max_concurrency=4)
        self.app.gate = Gate(self.app.config)
        release = asyncio.Event()
        four = asyncio.Event()
        app = self.app
        class Slow(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b"data: first\n\n"
                if app.gate.active == 4:
                    four.set()
                await release.wait()
                yield b"data: [DONE]\n\n"
        async def upstream(request):
            self.calls.append((time.monotonic(), request))
            return httpx.Response(200, stream=Slow())
        async with httpx.AsyncClient(transport=httpx.MockTransport(upstream)) as client:
            self.app.client = client
            tasks = [asyncio.create_task(self.client.get("/v1/models")) for _ in range(5)]
            try:
                await asyncio.wait_for(four.wait(), 1)
                await asyncio.sleep(.01)
                metrics = (await self.client.get("/stats")).json()
                self.assertEqual(metrics["active"], 4)
                self.assertEqual(metrics["max_concurrency"], 4)
                self.assertEqual(metrics["queued"], 1)
                self.assertEqual(metrics["pending"], 5)
                self.assertEqual(len(self.calls), 4)
                release.set()
                results = await asyncio.gather(*tasks)
                self.assertTrue(all(r.status_code == 200 for r in results))
                self.assertEqual(len(self.calls), 5)
                metrics = (await self.client.get("/stats")).json()
                self.assertEqual(metrics["active"], 0)
                self.assertEqual(metrics["peak_active"], 4)
                self.assertEqual(metrics["finished_attempts"], 5)
                self.assertGreater(metrics["max_queue_wait_seconds"], 0)
                self.assertGreater(metrics["max_upstream_duration_seconds"], 0)
            finally:
                release.set()
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

    async def test_parallel_rpm_cap_and_attempt_count(self):
        self.app.config = replace(self.config, rpm=3, window=.09, max_concurrency=4)
        self.app.gate = Gate(self.app.config)
        self.statuses = [500, 429, 200, 200, 200, 200]
        results = await asyncio.gather(*(self.client.get("/v1/models") for _ in range(5)))
        self.assertEqual(sorted(r.status_code for r in results), [200, 200, 200, 200, 500])
        self.assertEqual(self.app.stats["attempts"], 6)
        self.assertEqual(self.app.stats["retries"], 1)
        self.assertEqual(self.app.gate.peak_rpm, 3)
        times = [ts for ts, _ in self.calls]
        for i in range(3, len(times)):
            self.assertGreaterEqual(times[i] - times[i-3], .085)
        self.assertEqual(self.app.gate.active, 0)

    async def test_global_cooldown_blocks_new_model_while_stream_active(self):
        self.app.config = replace(self.config, rpm=40, window=.04, max_concurrency=2, backoff=.06)
        self.app.gate = Gate(self.app.config)
        release = asyncio.Event()
        cooldown_set = asyncio.Event()
        first_stream = asyncio.Event()
        recorded = []
        app = self.app
        class Slow(httpx.AsyncByteStream):
            async def __aiter__(self):
                first_stream.set()
                yield b"data: active\n\n"
                await release.wait()
                yield b"data: [DONE]\n\n"
        async def upstream(request):
            model = json.loads(request.content)["model"]
            recorded.append((model, time.monotonic()))
            if model == "first":
                return httpx.Response(200, stream=Slow())
            if model == "limited" and sum(m == model for m, _ in recorded) == 1:
                return httpx.Response(429, headers={"Retry-After": ".08"}, stream=Chunks())
            return httpx.Response(200, stream=Chunks())
        original_defer = app.gate.defer
        def observe(seconds):
            original_defer(seconds)
            cooldown_set.set()
        app.gate.defer = observe
        async with httpx.AsyncClient(transport=httpx.MockTransport(upstream)) as client:
            app.client = client
            tasks = []
            try:
                tasks.append(asyncio.create_task(self.client.post("/v1/chat/completions", json={"model":"first"})))
                await asyncio.wait_for(first_stream.wait(), 1)
                tasks.append(asyncio.create_task(self.client.post("/v1/chat/completions", json={"model":"limited"})))
                await asyncio.wait_for(cooldown_set.wait(), 1)
                cooldown_until = app.gate.cooldown
                tasks.append(asyncio.create_task(self.client.post("/v1/chat/completions", json={"model":"other"})))
                await asyncio.sleep(.015)
                self.assertEqual(len(recorded), 2)
                self.assertEqual(app.gate.active, 1)
                release.set()
                results = await asyncio.gather(*tasks)
                self.assertTrue(all(r.status_code == 200 for r in results))
                self.assertEqual(len(recorded), 4)
                self.assertTrue(all(ts >= cooldown_until for _, ts in recorded[2:]))
                self.assertEqual(app.stats["retries"], 1)
                self.assertEqual(app.gate.active, 0)
            finally:
                release.set()
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

    async def test_cancel_active_stream_releases_slot(self):
        entered = asyncio.Event()
        release = asyncio.Event()
        closed = asyncio.Event()
        class Slow(httpx.AsyncByteStream):
            async def __aiter__(self):
                entered.set()
                yield b"data: first\n\n"
                await release.wait()
            async def aclose(self):
                closed.set()
        async def upstream(request):
            return httpx.Response(200, stream=Slow())
        async with httpx.AsyncClient(transport=httpx.MockTransport(upstream)) as client:
            self.app.client = client
            task = asyncio.create_task(self.client.get("/v1/models"))
            await asyncio.wait_for(entered.wait(), 1)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertTrue(closed.is_set())
            self.assertEqual(self.app.gate.active, 0)
            self.assertEqual(self.app.pending, 0)

    async def test_retry_admission_timeout_preserves_429(self):
        self.app.config = replace(self.config, rpm=1, window=.15, queue_timeout=.07)
        self.app.gate = Gate(self.app.config)
        self.statuses = [429]
        result = await self.client.get("/v1/models")
        self.assertEqual(result.status_code, 429)
        self.assertIn("retry-after", result.headers)
        self.assertEqual(self.app.stats["attempts"], 1)
        self.assertEqual(self.app.stats["queue_rejected"], 0)
        self.assertEqual(self.app.gate.active, 0)

    def test_configurable_concurrency_environment(self):
        with patch.dict("os.environ", {"NVIDIA_NIM_API_KEY":"test-key",
                        "RATE_LIMIT_PROXY_TOKEN":"a"*32,
                        "RATE_LIMIT_MAX_CONCURRENCY":"4",
                        "RATE_LIMIT_RPM":"35"}, clear=True):
            config = Config.from_env()
            self.assertEqual(config.max_concurrency, 4)
            self.assertEqual(config.rpm, 35)
            self.assertEqual(config.holdout, 0)
        with patch.dict("os.environ", {"NVIDIA_NIM_API_KEY":"test-key",
                        "RATE_LIMIT_PROXY_TOKEN":"a"*32,
                        "RATE_LIMIT_MAX_CONCURRENCY":"0"}, clear=True):
            with self.assertRaises(ValueError):
                Config.from_env()

    async def test_shutdown_drains_active_and_rejects_queued(self):
        entered = asyncio.Event()
        release = asyncio.Event()
        closed = asyncio.Event()
        class Slow(httpx.AsyncByteStream):
            async def __aiter__(self):
                entered.set()
                yield b"data: first\n\n"
                await release.wait()
                yield b"data: [DONE]\n\n"
            async def aclose(self):
                closed.set()
        async def upstream(request):
            self.calls.append((time.monotonic(), request))
            return httpx.Response(200, stream=Slow())
        async with httpx.AsyncClient(transport=httpx.MockTransport(upstream)) as client:
            self.app.client = client
            a = asyncio.create_task(self.client.get("/v1/models"))
            b = None
            try:
                await asyncio.wait_for(entered.wait(), 1)
                b = asyncio.create_task(self.client.get("/v1/models"))
                for _ in range(100):
                    if self.app.gate.waiters:
                        break
                    await asyncio.sleep(.001)
                self.assertEqual(len(self.app.gate.waiters), 1)
                self.app.begin_shutdown()
                self.assertEqual((await asyncio.wait_for(b, 1)).status_code, 503)
                self.assertEqual((await self.client.get("/health")).status_code, 503)
                self.assertEqual((await self.client.get("/v1/models")).status_code, 503)
                self.assertTrue((await self.client.get("/stats")).json()["draining"])
                self.assertEqual(len(self.calls), 1)
                self.assertEqual(self.app.gate.active, 1)
                release.set()
                r = await asyncio.wait_for(a, 1)
                self.assertEqual(r.status_code, 200)
                self.assertIn(b"[DONE]", r.content)
                self.assertTrue(closed.is_set())
                self.assertEqual(self.app.gate.active, 0)
                self.assertEqual(self.app.pending, 0)
            finally:
                release.set()
                tasks = [task for task in (a, b) if task is not None]
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

    def test_credentials_rejected_without_leaking_values(self):
        cases = [
            ({"NVIDIA_NIM_API_KEY": "", "RATE_LIMIT_PROXY_TOKEN": "x"*32}, "NVIDIA_NIM_API_KEY is missing"),
            ({"NVIDIA_NIM_API_KEY": "secret-test-key", "RATE_LIMIT_PROXY_TOKEN": "short"}, "at least 32"),
            ({"NVIDIA_NIM_API_KEY": "secret-test-key"*3, "RATE_LIMIT_PROXY_TOKEN": "secret-test-key"*3}, "must differ"),
        ]
        for env, message in cases:
            with self.subTest(message=message), patch.dict("os.environ", env, clear=True):
                with self.assertRaisesRegex(ValueError, message) as error:
                    Config.from_env()
                self.assertNotIn("secret-test-key", str(error.exception))
