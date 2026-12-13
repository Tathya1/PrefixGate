"""Milestone 3 step 3: retries before the first byte, only when safe."""
import collections
import json
import unittest

from test_proxy import MSG, Cluster

NO_PROBES = ("--health-interval-ms", "0", "--eject-after", "0")  # isolate retry behaviour


class RetryTests(unittest.TestCase):
    def setUp(self):
        self.cluster = None

    def tearDown(self):
        if self.cluster:
            self.assertEqual(self.cluster.close(), 0)

    def test_connect_failures_are_retried_transparently(self):
        # 2 live replicas + 1 port with nothing listening; the request never left the gateway, so a retry is
        # always safe, even without an idempotency key.
        self.cluster = Cluster(2, dead_upstreams=1, gw_args=NO_PROBES)
        attempts = collections.Counter()
        for _ in range(15):
            r, _ = self.cluster.chat(MSG)
            self.assertEqual(r.status, 200)
            attempts[r.getheader("X-PrefixGate-Attempts")] += 1
        m = self.cluster.metrics()
        dead_visits = m["upstreams"][2]["requests"]
        self.assertGreater(dead_visits, 0)
        # every visit to the dead port costs exactly one retry, and no client ever saw the failure
        self.assertEqual(m["retries"], dead_visits)
        self.assertEqual(attempts["2"], dead_visits)

    def test_error_status_not_retried_without_idempotency_key(self):
        self.cluster = Cluster(2, policy="round_robin", gw_args=NO_PROBES, per_upstream_args={0: ("--fail-status", "503")})
        statuses = collections.Counter(self.cluster.chat(MSG)[0].status for _ in range(4))
        self.assertEqual(statuses, {200: 2, 503: 2})  # the upstream may have done work: not safe to resend

    def test_error_status_retried_with_idempotency_key(self):
        self.cluster = Cluster(2, policy="round_robin", gw_args=NO_PROBES, per_upstream_args={0: ("--fail-status", "503")})
        for i in range(4):
            r, data = self.cluster.chat(MSG, headers={"Idempotency-Key": f"key-{i}"})
            self.assertEqual(r.status, 200)
            self.assertEqual(json.loads(data)["object"], "chat.completion")
        m = self.cluster.metrics()
        self.assertGreater(m["retries"], 0)
        self.assertEqual(m["retries"], m["upstreams"][0]["requests"])  # one retry per 503 absorbed

    def test_dropped_connection_retried_only_with_key(self):
        self.cluster = Cluster(2, policy="round_robin", gw_args=NO_PROBES, per_upstream_args={0: ("--drop",)})
        plain = collections.Counter(self.cluster.chat(MSG)[0].status for _ in range(4))
        self.assertEqual(plain, {200: 2, 502: 2})
        keyed = collections.Counter(self.cluster.chat(MSG, headers={"Idempotency-Key": f"k{i}"})[0].status
                                    for i in range(4))
        self.assertEqual(keyed, {200: 4})

    def test_attempts_are_bounded_and_never_repeat_an_upstream(self):
        self.cluster = Cluster(3, policy="round_robin", gw_args=NO_PROBES + ("--max-attempts", "2"),
                               mock_args=("--fail-status", "503"))
        r, _ = self.cluster.chat(MSG, headers={"Idempotency-Key": "k"})
        self.assertEqual(r.status, 503)
        m = self.cluster.metrics()
        self.assertEqual(m["retries"], 1)
        self.assertEqual(sorted(u["requests"] for u in m["upstreams"]), [0, 1, 1])

    def test_single_upstream_failure_is_reported_not_retried(self):
        self.cluster = Cluster(0, dead_upstreams=1, gw_args=NO_PROBES)
        r, data = self.cluster.chat(MSG)
        self.assertEqual(r.status, 502)
        self.assertEqual(self.cluster.metrics()["retries"], 0)

    def test_retried_request_is_metered_once(self):
        import os, tempfile
        path = os.path.join(tempfile.mkdtemp(), "t.json")
        with open(path, "w") as f:
            json.dump({"tenants": [{"name": "t", "key": "sk-t"}]}, f)
        self.cluster = Cluster(2, policy="round_robin", gw_args=NO_PROBES + ("--tenants", path),
                               per_upstream_args={0: ("--fail-status", "503")})
        total = 0
        for i in range(4):
            r, data = self.cluster.chat(MSG, headers={"Authorization": "Bearer sk-t", "Idempotency-Key": f"m{i}"})
            u = json.loads(data)["usage"]
            total += u["prompt_tokens"] + u["completion_tokens"]
        t = next(t for t in self.cluster.metrics()["tenants"] if t["name"] == "t")
        self.assertEqual(t["tokens_settled"], total)
        self.assertEqual(t["admitted"], 4)
        self.assertEqual(t["inflight"], 0)


if __name__ == "__main__":
    unittest.main()
