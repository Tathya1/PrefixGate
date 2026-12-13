"""Milestone 3 step 2: active health checks and passive outlier ejection, end to end."""
import collections
import json
import os
import tempfile
import time
import unittest

from test_proxy import MSG, Cluster

FAST_PROBES = ("--health-interval-ms", "100", "--health-timeout-ms", "300")


def wait_until(pred, timeout=5.0, step=0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if pred():
            return True
        time.sleep(step)
    return pred()


class HealthTests(unittest.TestCase):
    def setUp(self):
        self.cluster = None
        self.flag = os.path.join(tempfile.mkdtemp(), "unhealthy")

    def tearDown(self):
        if self.cluster:
            self.assertEqual(self.cluster.close(), 0)

    def up_state(self, i):
        return self.cluster.metrics()["upstreams"][i]

    def test_probe_marks_down_and_back_up(self):
        # Both replicas share the flag: /health returns 503 while it exists (like a replica loading a model)
        self.cluster = Cluster(2, gw_args=FAST_PROBES, mock_args=("--unhealthy-file", self.flag))
        open(self.flag, "w").close()
        self.assertTrue(wait_until(lambda: not self.up_state(0)["healthy"] and not self.up_state(1)["healthy"]))
        os.unlink(self.flag)
        self.assertTrue(wait_until(lambda: self.up_state(0)["healthy"] and self.up_state(1)["healthy"]))
        self.assertGreater(self.up_state(0)["probe_failures"], 0)

    def test_traffic_avoids_a_dead_replica(self):
        self.cluster = Cluster(3, gw_args=FAST_PROBES)
        dead = self.cluster.procs[0]
        dead.terminate()
        dead.wait(timeout=5)
        dead_name = f"127.0.0.1:{self.cluster.up_ports[0]}"
        self.assertTrue(wait_until(lambda: not self.up_state(0)["healthy"]))
        seen = collections.Counter()
        for _ in range(12):
            r, _ = self.cluster.chat(MSG)
            self.assertEqual(r.status, 200)
            seen[r.getheader("X-PrefixGate-Upstream")] += 1
        self.assertNotIn(dead_name, seen)
        self.assertEqual(sorted(seen.values()), [6, 6])

    def test_passive_ejection_with_backoff(self):
        # No probes: only real traffic tells the gateway that upstream 1 (nothing listening) is broken.
        self.cluster = Cluster(1, dead_upstreams=1,
                               gw_args=("--health-interval-ms", "0", "--max-attempts", "1", "--eject-after", "3",
                                        "--ejection-base-ms", "400", "--ejection-max-ms", "5000"))
        statuses = [self.cluster.chat(MSG)[0].status for _ in range(12)]
        # round robin alternates: the dead upstream fails 3 times, then is ejected
        self.assertEqual(statuses.count(502), 3)
        self.assertEqual(statuses[-6:], [200] * 6)
        m = self.cluster.metrics()["upstreams"][1]
        self.assertTrue(m["ejected"])
        self.assertEqual(m["ejections"], 1)
        time.sleep(0.5)  # ejection over: it gets traffic again, fails 3 more times, ejected for 800 ms
        statuses = [self.cluster.chat(MSG)[0].status for _ in range(8)]
        self.assertEqual(statuses.count(502), 3)
        self.assertEqual(self.cluster.metrics()["upstreams"][1]["ejections"], 2)
        time.sleep(0.5)
        self.assertTrue(self.cluster.metrics()["upstreams"][1]["ejected"])  # still out: backoff doubled

    def test_all_down_gives_503(self):
        self.cluster = Cluster(1, gw_args=FAST_PROBES, mock_args=("--unhealthy-file", self.flag))
        open(self.flag, "w").close()
        self.assertTrue(wait_until(lambda: not self.up_state(0)["healthy"]))
        r, data = self.cluster.chat(MSG)
        self.assertEqual(r.status, 503)
        self.assertEqual(json.loads(data)["error"]["type"], "no_upstream")
        os.unlink(self.flag)
        self.assertTrue(wait_until(lambda: self.up_state(0)["healthy"]))
        self.assertEqual(self.cluster.chat(MSG)[0].status, 200)

    def test_cache_aware_moves_conversation_off_a_down_replica(self):
        self.cluster = Cluster(2, policy="cache_aware",
                               gw_args=FAST_PROBES + ("--block-chars", "32"),
                               mock_args=("--unhealthy-file", self.flag))
        body = {"model": "m", "max_tokens": 2,
                "messages": [{"role": "system", "content": "long shared system prompt " * 30},
                             {"role": "user", "content": "hello"}]}
        r, _ = self.cluster.chat(body)
        home = r.getheader("X-PrefixGate-Upstream")
        self.assertEqual(self.cluster.chat(body)[0].getheader("X-PrefixGate-Route"), "cache_hit")
        open(self.flag, "w").close()  # both mocks share the flag path: take both down, then one back up
        self.assertTrue(wait_until(lambda: not self.up_state(0)["healthy"] and not self.up_state(1)["healthy"]))
        os.unlink(self.flag)
        self.assertTrue(wait_until(lambda: self.up_state(0)["healthy"] and self.up_state(1)["healthy"]))
        # Going down cleared the prefix index, so the next request is treated as new.
        r, _ = self.cluster.chat(body)
        self.assertEqual(r.getheader("X-PrefixGate-Route"), "cache_miss")
        self.assertIn(home, [f"127.0.0.1:{p}" for p in self.cluster.up_ports])


if __name__ == "__main__":
    unittest.main()
