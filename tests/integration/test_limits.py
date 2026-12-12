"""Milestone 3 step 1: per-tenant admission control and usage metering, end to end."""
import json
import os
import socket
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from test_proxy import MSG, Cluster

TENANTS = {
    "default_max_tokens": 64,
    "default": {},
    "tenants": [
        {"name": "rate", "key": "sk-rate", "rps": 2, "burst": 2},
        {"name": "solo", "key": "sk-solo", "max_concurrent": 1},
        {"name": "tok", "key": "sk-tok", "tokens_per_minute": 3000},
        {"name": "meter", "key": "sk-meter"},
    ],
}


def tenant_file(cfg):
    f = tempfile.NamedTemporaryFile("w", suffix=".json", delete=False)
    json.dump(cfg, f)
    f.close()
    return f.name


def tenant_metrics(cluster, name):
    return next(t for t in cluster.metrics()["tenants"] if t["name"] == name)


class LimitTests(unittest.TestCase):
    def setUp(self):
        self.path = tenant_file(TENANTS)
        self.cluster = None

    def tearDown(self):
        if self.cluster:
            self.assertEqual(self.cluster.close(), 0)
        os.unlink(self.path)

    def start(self, **kw):
        self.cluster = Cluster(kw.pop("n", 1), gw_args=("--tenants", self.path), **kw)

    def test_request_rate_limit(self):
        self.start()
        auth = {"Authorization": "Bearer sk-rate"}
        statuses = [self.cluster.chat(MSG, headers=auth)[0] for _ in range(3)]
        self.assertEqual([r.status for r in statuses[:2]], [200, 200])
        r = statuses[2]
        self.assertEqual(r.status, 429)
        self.assertGreaterEqual(int(r.getheader("Retry-After")), 1)
        # other tenants are unaffected
        self.assertEqual(self.cluster.chat(MSG, headers={"Authorization": "Bearer sk-meter"})[0].status, 200)
        time.sleep(0.6)
        self.assertEqual(self.cluster.chat(MSG, headers=auth)[0].status, 200)
        self.assertEqual(tenant_metrics(self.cluster, "rate")["rejected_rate"], 1)

    def test_concurrency_limit(self):
        self.start(mock_args=("--ttft-ms", "300"))
        auth = {"Authorization": "Bearer sk-solo"}
        with ThreadPoolExecutor(max_workers=2) as ex:
            first = ex.submit(self.cluster.chat, MSG, auth)
            time.sleep(0.1)
            r, data = self.cluster.chat(MSG, headers=auth)
            self.assertEqual(r.status, 429)
            self.assertEqual(json.loads(data)["error"]["type"], "concurrency_limit_exceeded")
            self.assertEqual(first.result()[0].status, 200)
        self.assertEqual(self.cluster.chat(MSG, headers=auth)[0].status, 200)  # slot released

    def test_unknown_key_needs_default_or_401(self):
        cfg = dict(TENANTS, require_api_key=True)
        cfg.pop("default")
        with open(self.path, "w") as f:
            json.dump(cfg, f)
        self.start()
        r, data = self.cluster.chat(MSG, headers={"Authorization": "Bearer sk-wrong"})
        self.assertEqual(r.status, 401)
        self.assertEqual(json.loads(data)["error"]["type"], "invalid_api_key")
        self.assertEqual(self.cluster.chat(MSG, headers={"Authorization": "Bearer sk-meter"})[0].status, 200)

    def test_stream_usage_is_metered_exactly(self):
        self.start()
        auth = {"Authorization": "Bearer sk-meter"}
        expected = 0
        for i in range(4):
            body = dict(MSG, stream=True, max_tokens=5,
                        messages=[{"role": "user", "content": "x" * (100 * (i + 1))}])
            r, data = self.cluster.chat(body, headers=auth)
            self.assertEqual(r.status, 200)
            events = [json.loads(l[6:]) for l in data.split(b"\n") if l.startswith(b"data: {")]
            usage = [e["usage"] for e in events if e.get("usage")]
            self.assertEqual(len(usage), 1, "gateway must have asked the upstream for a usage chunk")
            expected += usage[0]["prompt_tokens"] + usage[0]["completion_tokens"]
        t = tenant_metrics(self.cluster, "meter")
        self.assertEqual(t["tokens_settled"], expected)
        self.assertEqual(t["settled_estimated"], 0)
        self.assertEqual(t["inflight"], 0)

    def test_non_stream_usage_is_metered(self):
        self.start()
        r, data = self.cluster.chat(MSG, headers={"Authorization": "Bearer sk-meter"})
        u = json.loads(data)["usage"]
        self.assertEqual(tenant_metrics(self.cluster, "meter")["tokens_settled"],
                         u["prompt_tokens"] + u["completion_tokens"])

    def test_token_budget_reserve_and_settle(self):
        # Budget 3000/min. Each request reserves prompt (~25) + max_tokens 1000 = ~1025, but really uses ~30.
        # Without settlement the 3rd request would be rejected; with it, many more fit.
        self.start(mock_args=("--stop-after", "5"))
        auth = {"Authorization": "Bearer sk-tok"}
        body = dict(MSG, max_tokens=1000)
        ok = sum(self.cluster.chat(body, headers=auth)[0].status == 200 for _ in range(8))
        self.assertEqual(ok, 8)
        # A burst of concurrent requests can only reserve what is left: some must be rejected.
        slow_path = tenant_file(TENANTS)
        self.cluster.close()
        self.cluster = Cluster(1, gw_args=("--tenants", slow_path), mock_args=("--ttft-ms", "400", "--stop-after", "5"))
        with ThreadPoolExecutor(max_workers=6) as ex:
            results = list(ex.map(lambda _: self.cluster.chat(body, headers=auth)[0].status, range(6)))
        os.unlink(slow_path)
        self.assertEqual(results.count(200), 2)
        self.assertEqual(results.count(429), 4)

    def test_cancelled_stream_is_charged_an_estimate_and_releases(self):
        self.start(mock_args=("--ttft-ms", "10", "--tpot-ms", "100"))
        s = socket.create_connection(("127.0.0.1", self.cluster.port))
        payload = json.dumps(dict(MSG, stream=True, max_tokens=50)).encode()
        s.sendall(b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer sk-solo\r\n"
                  b"Content-Type: application/json\r\nContent-Length: " + str(len(payload)).encode() +
                  b"\r\n\r\n" + payload)
        s.recv(4096)
        s.close()
        deadline = time.time() + 5
        while time.time() < deadline and tenant_metrics(self.cluster, "solo")["inflight"] != 0:
            time.sleep(0.05)
        t = tenant_metrics(self.cluster, "solo")
        self.assertEqual(t["inflight"], 0)
        self.assertEqual(t["settled_estimated"], 1)
        self.assertGreater(t["tokens_settled"], 0)

    def test_failed_upstream_is_not_charged(self):
        self.cluster = Cluster(0, dead_upstreams=1, gw_args=("--tenants", self.path))
        r, _ = self.cluster.chat(MSG, headers={"Authorization": "Bearer sk-solo"})
        self.assertEqual(r.status, 502)
        t = tenant_metrics(self.cluster, "solo")
        self.assertEqual(t["tokens_settled"], 0)
        self.assertEqual(t["inflight"], 0)
        self.assertEqual(self.cluster.chat(MSG, headers={"Authorization": "Bearer sk-solo"})[0].status, 502)


if __name__ == "__main__":
    unittest.main()
