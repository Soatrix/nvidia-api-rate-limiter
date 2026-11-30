import asyncio
import time
import unittest
from dataclasses import replace
from unittest.mock import patch

import httpx
from nvidia_proxy import Config, Gate, Proxy


class Chunks(httpx.AsyncByteStream):
    def __init__(self, data):
        self.data = data

    async def __aiter__(self):
        yield self.data


class AdaptiveTests(unittest.IsolatedAsyncioTestCase):
    def config(self, **kwargs):
        return replace(Config("real-key", "local-token", rpm=35,
                              startup_holdout=0, max_concurrency=10,
                              adaptive_initial=4, adaptive_min=2,
                              adaptive_interval=60, adaptive_successes=10), **kwargs)

    def test_conservative_reduction_and_recovery(self):
        gate = Gate(self.config())
        self.assertEqual(gate.concurrency_limit, 4)
        gate.pressure()
        self.assertEqual(gate.concurrency_limit, 2)
        gate.pressure()
        self.assertEqual(gate.adaptive_decreases, 1)
        gate.waiters.append(object())
        for _ in range(20):
            gate.success()
        self.assertEqual(gate.concurrency_limit, 2)
        gate.last_pressure -= 61
        gate.last_adjustment -= 61
        gate.success()
        self.assertEqual(gate.concurrency_limit, 3)
        self.assertEqual(gate.adaptive_increases, 1)
        for _ in range(20):
            gate.success()
        self.assertEqual(gate.concurrency_limit, 3)

    def test_fixed_mode_and_validation(self):
        gate = Gate(self.config(adaptive_initial=0))
        gate.pressure()
        self.assertEqual(gate.concurrency_limit, 10)
        with patch.dict("os.environ", {
            "NVIDIA_NIM_API_KEY": "real-key",
            "RATE_LIMIT_PROXY_TOKEN": "a" * 32,
            "RATE_LIMIT_MAX_CONCURRENCY": "4",
            "RATE_LIMIT_ADAPTIVE_INITIAL_CONCURRENCY": "5"
        }, clear=True):
            with self.assertRaisesRegex(ValueError, "min <= initial <= max"):
                Config.from_env()

    async def test_reduction_does_not_cancel_inflight_or_break_rpm_cap(self):
        gate = Gate(self.config(rpm=4, window=.2))
        deadline = time.monotonic() + 2
        slots = [await gate.reserve(deadline) for _ in range(4)]
        gate.pressure()
        gate.defer(.08)
        self.assertEqual(gate.active, 4)
        self.assertEqual(gate.concurrency_limit, 2)
        task = asyncio.create_task(gate.reserve(deadline))
        try:
            await asyncio.sleep(.01)
            self.assertFalse(task.done())
            self.assertEqual(gate.snapshot()["queue_blocked_by"], "cooldown")
            for slot in slots[:2]:
                gate.release(slot)
            await asyncio.sleep(.01)
            self.assertFalse(task.done())
            gate.release(slots[2])
            admitted = await task
            self.assertGreaterEqual(admitted - slots[0], .195)
            self.assertEqual(gate.active, 2)
            gate.release(admitted)
            gate.release(slots[3])
            self.assertEqual(gate.active, 0)
            self.assertLessEqual(gate.peak_rpm, 4)
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def test_model_metrics_count_retries_without_payload_rewrite(self):
        config = self.config(rpm=40, window=.04, backoff=.001,
                             queue_timeout=1, adaptive_initial=0, max_concurrency=4)
        calls = []
        async def upstream(request):
            calls.append(request.content)
            if len(calls) == 1:
                return httpx.Response(429, headers={"Retry-After": ".005"}, stream=Chunks(b"limited"))
            return httpx.Response(200, stream=Chunks(b"ok"))
        async with httpx.AsyncClient(transport=httpx.MockTransport(upstream)) as client:
            proxy = Proxy(config, client)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=proxy),
                                         base_url="http://proxy",
                                         headers={"Authorization": "Bearer local-token"}) as downstream:
                payload = b'{"model":"nvidia/example","messages":[{"role":"user","content":"private text"}]}'
                result = await downstream.post("/v1/chat/completions", content=payload)
                self.assertEqual(result.status_code, 200)
                self.assertEqual(calls, [payload, payload])
                metrics = (await downstream.get("/stats")).json()
                model = metrics["by_model"]["nvidia/example"]
                self.assertEqual(model["requests"], 1)
                self.assertEqual(model["attempts"], 2)
                self.assertEqual(model["upstream_429"], 1)
                self.assertEqual(model["retries"], 1)
                self.assertEqual(model["completed"], 1)
                self.assertEqual(model["finished_attempts"], 2)
                self.assertNotIn("private text", str(metrics))

    def test_model_metric_cardinality_bounded(self):
        proxy = Proxy(self.config())
        for i in range(100):
            proxy.model_metrics("/v1/chat/completions", ('{"model":"test/%s"}' % i).encode())
        self.assertLessEqual(len(proxy.models), 33)
        self.assertIn("__other__", proxy.models)
