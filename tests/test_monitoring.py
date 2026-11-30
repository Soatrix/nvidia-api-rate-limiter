import os
import time
import unittest
from dataclasses import replace
from unittest.mock import patch

import httpx

from nvidia_proxy import Config, Proxy


API_KEY = "dummy-upstream-key"
PROXY_TOKEN = "dummy-proxy-token-for-regression-only"
STATS_TOKEN = "dummy-stats-token-for-regression-only"
WRONG_TOKEN = "wrong-stats-token-for-regression-only"
MONITOR = {"Authorization": f"Bearer {STATS_TOKEN}"}
PROXY = {"Authorization": f"Bearer {PROXY_TOKEN}"}


class MonitoringTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.calls = []

        async def upstream(request):
            self.calls.append(request)
            return httpx.Response(200, stream=httpx.ByteStream(b'{"mock":true}'))

        upstream_client = await self.enterAsyncContext(
            httpx.AsyncClient(transport=httpx.MockTransport(upstream))
        )
        self.config = Config(API_KEY, PROXY_TOKEN, startup_holdout=0, stats_token=STATS_TOKEN)
        self.app = Proxy(self.config, upstream_client)
        self.client = await self.enterAsyncContext(
            httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app), base_url="http://limiter")
        )

    async def test_legacy_inference_and_aggregate_monitor_view(self):
        payload = b'{"model":"dummy-private-model-label","messages":[{"content":"dummy-prompt"}]}'
        with self.assertLogs("uvicorn.error", level="INFO") as logs:
            inference = await self.client.post(
                "/v1/chat/completions", headers={**PROXY, "X-Diagnostic": "dummy-header"}, content=payload
            )
            legacy = await self.client.get("/stats", headers=PROXY)
            monitor = await self.client.get("/stats", headers=MONITOR)
            denied = await self.client.get(
                "/stats", headers={"Authorization": f"Bearer {WRONG_TOKEN}"}
            )

        self.assertEqual(inference.status_code, 200)
        self.assertEqual(inference.json(), {"mock": True})
        upstream, = self.calls
        self.assertEqual(upstream.content, payload)
        self.assertEqual(upstream.headers["authorization"], f"Bearer {API_KEY}")
        self.assertNotIn("x-diagnostic", upstream.headers)
        self.assertEqual(legacy.status_code, 200)
        legacy_snapshot = legacy.json()
        self.assertIn("dummy-private-model-label", legacy_snapshot.pop("by_model"))
        self.assertEqual(monitor.status_code, 200)
        self.assertEqual(monitor.headers["cache-control"], "no-store")
        snapshot = monitor.json()
        self.assertEqual(snapshot, legacy_snapshot)
        self.assertEqual(set(snapshot), {
            "attempts", "upstream_429", "retries", "completed", "failed", "queue_rejected",
            "disconnected", "disconnected_reading_body", "disconnected_queued",
            "disconnected_upstream", "disconnected_streaming", "pending", "rpm", "limit",
            "peak_rpm", "active", "draining", "max_concurrency", "effective_concurrency",
            "adaptive_enabled", "adaptive_increases", "adaptive_decreases", "queue_blocked_by",
            "peak_active", "queued", "cooldown_seconds", "min_send_spacing_seconds",
            "admissions", "finished_attempts", "avg_queue_wait_seconds", "max_queue_wait_seconds",
            "avg_upstream_duration_seconds", "max_upstream_duration_seconds",
        })
        self.assertEqual(snapshot["attempts"], 1)
        self.assertEqual(snapshot["completed"], 1)
        self.assertEqual(snapshot["rpm"], 1)
        self.assertLess(len(monitor.content), 2048)
        self.assertEqual(denied.status_code, 401)
        exposed = monitor.text + denied.text + str(monitor.headers) + str(denied.headers)
        exposed += "\n".join(logs.output) + repr(self.config)
        for marker in (API_KEY, PROXY_TOKEN, STATS_TOKEN, WRONG_TOKEN,
                       "dummy-private-model-label", "dummy-prompt", "dummy-header"):
            self.assertNotIn(marker, exposed)

    async def test_monitor_does_not_change_gate_or_consume_quota(self):
        gate = self.app.gate
        gate.starts.append(time.monotonic() - gate.config.window - 1)
        starts = tuple(gate.starts)
        snapshot = (await self.client.get("/stats", headers=MONITOR)).json()
        self.assertEqual(snapshot["rpm"], 0)
        self.assertEqual(snapshot["attempts"], 0)
        self.assertEqual(snapshot["pending"], 0)
        self.assertEqual(tuple(gate.starts), starts)
        self.assertEqual(self.calls, [])

    async def test_monitor_is_limited_to_exact_stats_get(self):
        for method in ("HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE", "CONNECT"):
            with self.subTest(method=method):
                response = await self.client.request(method, "/stats", headers=MONITOR)
                self.assertEqual(response.status_code, 401)
        for path in ("/v1/models", "/stats/", "/STATS", "/%73tats", "/st%61ts",
                     "/%73%74%61%74%73", "/%2573tats", "/stats%2F", "/v1/stats",
                     "/stats/reset", "/reset", "/metrics", "/stats?view=by_model"):
            with self.subTest(path=path):
                self.assertEqual((await self.client.get(path, headers=MONITOR)).status_code, 401)
        for path in ("/v1/chat/completions", "/stats/reset", "/health", "/"):
            with self.subTest(path=path):
                self.assertEqual((await self.client.post(path, headers=MONITOR)).status_code, 401)
        for path in ("/", "/health"):
            public = await self.client.get(path)
            self.assertEqual(public.status_code, 200)
            self.assertEqual((await self.client.get(path, headers=MONITOR)).content, public.content)
        self.assertEqual((await self.client.get("/health")).json(), {"status": "healthy"})
        self.assertEqual(self.app.stats["attempts"], 0)
        self.assertEqual(self.calls, [])

    async def test_monitor_requires_raw_path_for_literal_and_encoded_targets(self):
        for omit_raw_path in (True, False):
            async def without_raw_path(scope, receive, send):
                self.assertEqual(scope["path"], "/stats")
                if omit_raw_path:
                    scope.pop("raw_path")
                else:
                    scope["raw_path"] = None
                await self.app(scope, receive, send)

            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=without_raw_path), base_url="http://limiter"
            ) as client:
                for path in ("/stats", "/%73tats"):
                    with self.subTest(omitted=omit_raw_path, path=path):
                        denied = await client.get(path, headers=MONITOR)
                        self.assertEqual(denied.status_code, 401)
                        self.assertNotIn(STATS_TOKEN, denied.text)
                legacy = await client.get("/stats", headers=PROXY)
                self.assertEqual(legacy.status_code, 200)
                self.assertIn("by_model", legacy.json())
        self.assertEqual(self.calls, [])

    async def test_missing_invalid_conflicting_or_alternate_auth_does_not_grant_access(self):
        wrong = f"Bearer {WRONG_TOKEN}"
        monitor = MONITOR["Authorization"]
        proxy = PROXY["Authorization"]
        bad_headers = (
            {},
            {"Authorization": wrong},
            {"Authorization": STATS_TOKEN},
            {"Authorization": f"{monitor}, {proxy}"},
            {"Authorization": f"{proxy}, {monitor}"},
            [("Authorization", monitor), ("authorization", proxy)],
            [("Authorization", proxy), ("authorization", monitor)],
            [("Authorization", monitor), ("authorization", monitor)],
            [("Authorization", proxy), ("authorization", wrong)],
            {"Cookie": f"token={STATS_TOKEN}"},
            *({header: value} for header in (
                "Proxy-Authorization", "X-API-Key", "X-Auth-Token",
                "X-Proxy-Token", "X-Forwarded-Authorization", "X-Rate-Limit-Stats-Token"
            ) for value in (monitor, STATS_TOKEN)),
        )
        for index, headers in enumerate(bad_headers):
            with self.subTest(case=index):
                stats = await self.client.get("/stats", headers=headers)
                models = await self.client.get("/v1/models", headers=headers)
                inference = await self.client.post("/v1/chat/completions", headers=headers)
                actual = (stats.status_code, models.status_code, inference.status_code)
                self.assertEqual(actual, (401, 401, 401))
        query = await self.client.get("/stats", params={"token": STATS_TOKEN})
        self.assertEqual(query.status_code, 401)
        self.assertNotIn(STATS_TOKEN, query.text)
        mixed = {**MONITOR, "X-API-Key": PROXY_TOKEN}
        self.assertNotIn("by_model", (await self.client.get("/stats", headers=mixed)).json())
        self.assertEqual((await self.client.post("/v1/chat/completions", headers=mixed)).status_code, 401)
        self.assertEqual(self.calls, [])

    async def test_unset_invalid_and_reused_monitor_secret_disable_dedicated_access(self):
        env = {"NVIDIA_NIM_API_KEY": "dummy-upstream-key-with-enough-characters",
               "RATE_LIMIT_PROXY_TOKEN": PROXY_TOKEN}
        with patch.dict(os.environ, env, clear=True):
            self.assertEqual(Config.from_env().stats_token, "")
        with patch.dict(os.environ, {**env, "RATE_LIMIT_STATS_TOKEN": STATS_TOKEN}, clear=True):
            self.assertEqual(Config.from_env().stats_token, STATS_TOKEN)
        upstream_key = env["NVIDIA_NIM_API_KEY"]
        cases = (
            ("unset", "", upstream_key, ()),
            ("short", "dummy-short", upstream_key, ()),
            ("whitespace", STATS_TOKEN + " ", upstream_key, ()),
            ("unicode", "ü" * 32, upstream_key, ()),
            ("long", "a" * 129, upstream_key, ()),
            ("proxy collision", PROXY_TOKEN, upstream_key, ("proxy_token",)),
            ("upstream collision", upstream_key, upstream_key, ("api_key",)),
            ("short upstream collision", API_KEY, API_KEY, ("api_key",)),
        )
        for label, value, api_key, collision_classes in cases:
            with self.subTest(case=label):
                if value:
                    credentials = {**env, "NVIDIA_NIM_API_KEY": api_key, "RATE_LIMIT_STATS_TOKEN": value}
                    with self.assertLogs("uvicorn.error", level="WARNING") as logs:
                        with patch.dict(os.environ, credentials, clear=True):
                            config = Config.from_env()
                    record, = logs.records
                    self.assertEqual(getattr(record, "collision_classes", ()), collision_classes)
                    self.assertNotIn(value, str(record.__dict__))
                    for name in collision_classes:
                        self.assertIn(f"collides with {name}", record.getMessage())
                else:
                    config = replace(self.config, stats_token="")
                self.assertEqual(config.stats_token, "")
                self.app.config = config
                self.assertEqual((await self.client.get("/stats", headers=MONITOR)).status_code, 401)
                if value and value.isascii() and value != PROXY_TOKEN:
                    invalid = await self.client.get("/stats", headers={"Authorization": f"Bearer {value}"})
                    self.assertEqual(invalid.status_code, 401)
                self.assertIn("by_model", (await self.client.get("/stats", headers=PROXY)).json())
        self.assertEqual(self.calls, [])
