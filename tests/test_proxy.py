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
        self.assertFalse(self.app.gate.lock.locked())

    async def test_queue_timeout_and_recovery(self):
        self.app.config = replace(self.config, queue_timeout=.02)
        self.app.gate.config = self.app.config
        self.app.gate.defer(.1)
        r = await self.client.get("/v1/models")
        self.assertEqual(r.status_code, 503)
        self.assertEqual(len(self.calls), 0)
        self.assertFalse(self.app.gate.lock.locked())
        await asyncio.sleep(.11)
        self.assertEqual((await self.client.get("/v1/models")).status_code, 200)

    async def test_cancel_queued_request(self):
        await self.app.gate.lock.acquire()
        task = asyncio.create_task(self.client.get("/v1/models"))
        await asyncio.sleep(.005)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.app.gate.lock.release()
        self.assertEqual(self.app.pending, 0)
        self.assertEqual((await self.client.get("/v1/models")).status_code, 200)

    def test_retry_after(self):
        self.assertEqual(retry_delay({"retry-after":"90"}, 1, 15), 90)
        self.assertEqual(retry_delay({}, 2, 15), 30)
        with patch("nvidia_proxy.time.time", return_value=0):
            self.assertEqual(retry_delay({"retry-after":"Thu, 01 Jan 1970 00:02:00 GMT"}, 1, 15), 120)

    async def test_slow_stream_holds_lock(self):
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
