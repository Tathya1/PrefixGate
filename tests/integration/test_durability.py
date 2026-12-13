"""Milestone 3 steps 5-6: the write-ahead log, the double-entry ledger, and crash recovery.

The property under test: a client that has received the complete response to an idempotent request can
crash-test the gateway (SIGKILL at any moment) and, after a restart, retrying with the same key replays
exactly that response, and every delivered response is billed exactly once.
"""
import http.client
import json
import os
import random
import subprocess
import tempfile
import threading
import time
import unittest

from test_proxy import BIN, MSG, Cluster, free_port

QUIET = ("--health-interval-ms", "0", "--max-attempts", "1")


def write_tenants(path):
    with open(path, "w") as f:
        json.dump({"tenants": [{"name": "a", "key": "sk-a"}, {"name": "b", "key": "sk-b"}]}, f)
    return path


def auth(tenant):
    return {"Authorization": f"Bearer sk-{tenant}"}


class DurabilityTests(unittest.TestCase):
    def setUp(self):
        self.cluster = None
        self.tmp = tempfile.mkdtemp()
        self.wal = os.path.join(self.tmp, "gateway.wal")
        self.tenants = write_tenants(os.path.join(self.tmp, "tenants.json"))

    def tearDown(self):
        if self.cluster:
            self.assertEqual(self.cluster.close(), 0)

    def start(self, n=2, extra=(), mock_args=(), wal_delay_ms=0):
        if wal_delay_ms:
            extra = (*extra, "--debug-wal-delay-ms", str(wal_delay_ms))
        self.cluster = Cluster(n, mock_args=mock_args,
                               gw_args=(*QUIET, "--tenants", self.tenants, "--wal", self.wal, *extra))
        return self.cluster

    def usage(self, tenant):
        c = self.cluster.conn()
        c.request("GET", "/v1/usage", headers=auth(tenant))
        r = c.getresponse()
        body = json.loads(r.read())
        c.close()
        self.assertEqual(r.status, 200, body)
        return body["tokens_charged"]

    def upstream_requests(self):
        return sum(self.cluster.upstream_stats(p)["requests"] for p in self.cluster.up_ports)

    # ------------------------------------------------------------------ ledger

    def test_every_charge_is_a_balanced_double_entry(self):
        c = self.start()
        for i in range(3):
            r, data = c.chat(dict(MSG, max_tokens=4 + i), headers=auth("a"))
            self.assertEqual(r.status, 200)
        r, data = c.chat(dict(MSG, stream=True, max_tokens=5), headers=auth("b"))
        self.assertEqual(r.status, 200)
        m = c.metrics()
        ledger = m["ledger"]
        self.assertEqual(ledger["txns"], 4)
        self.assertEqual(ledger["imbalance"], 0)
        bal = ledger["balances"]
        upstream_total = sum(v for k, v in bal.items() if k.startswith("upstream:"))
        self.assertEqual(-bal["tenant:a"] - bal["tenant:b"], upstream_total)
        self.assertGreater(-bal["tenant:b"], 5)  # the stream was metered via the injected usage chunk
        # The usage API reads the ledger, and agrees with the rate limiter's own settlement counters.
        self.assertEqual(self.usage("a"), -bal["tenant:a"])
        settled = {t["name"]: t["tokens_settled"] for t in m["tenants"]}
        self.assertEqual(settled["a"], -bal["tenant:a"])
        self.assertTrue(m["wal"]["enabled"])
        self.assertGreaterEqual(m["wal"]["syncs"], 1)

    def test_usage_requires_a_known_key_when_keys_are_required(self):
        # (Without require_api_key, unknown keys belong to the default tenant, and so does their usage.)
        with open(self.tenants, "w") as f:
            json.dump({"require_api_key": True, "tenants": [{"name": "a", "key": "sk-a"}]}, f)
        c = self.start(1)
        conn = c.conn()
        conn.request("GET", "/v1/usage", headers={"Authorization": "Bearer nope"})
        r = conn.getresponse()
        r.read()
        conn.close()
        self.assertEqual(r.status, 401)

    # ------------------------------------------------------------------ restart

    def check_restart(self, kill):
        # The WAL write is stalled by 100 ms, so a gateway that let a response out before its record was on
        # disk would lose the last one to the SIGKILL that follows it immediately.
        c = self.start(wal_delay_ms=100 if kill else 0)
        bodies = {}

        def order(i):
            r, data = c.chat(dict(MSG, max_tokens=3 + i), headers={**auth("a"), "Idempotency-Key": f"order-{i}"})
            self.assertEqual(r.status, 200)
            bodies[f"order-{i}"] = data
            u = json.loads(data)["usage"]
            return u["prompt_tokens"] + u["completion_tokens"]

        for i in range(3):
            order(i)
        before = c.metrics()["ledger"]["balances"]
        last_charge = order(3)
        c.restart_gateway(kill=kill)  # nothing else reaches the gateway between the response and the stop

        after = c.metrics()
        expected = dict(before)
        expected["tenant:a"] -= last_charge
        self.assertEqual(after["ledger"]["balances"]["tenant:a"], expected["tenant:a"])
        self.assertEqual(after["ledger"]["imbalance"], 0)
        self.assertEqual(after["wal"]["truncated_bytes"], 0)
        self.assertEqual(self.usage("a"), -expected["tenant:a"])
        ran = self.upstream_requests()
        for i in range(4):
            key = f"order-{i}"
            r, data = c.chat(dict(MSG, max_tokens=3 + i), headers={**auth("a"), "Idempotency-Key": key})
            self.assertEqual(r.getheader("Idempotent-Replayed"), "true", key)
            self.assertEqual(data, bodies[key])
        # A different body under a recovered key is still rejected; the scope (tenant) survives too.
        r, _ = c.chat(dict(MSG, max_tokens=99), headers={**auth("a"), "Idempotency-Key": "order-0"})
        self.assertEqual(r.status, 422)
        r, _ = c.chat(dict(MSG, max_tokens=3), headers={**auth("b"), "Idempotency-Key": "order-0"})
        self.assertIsNone(r.getheader("Idempotent-Replayed"))
        self.assertEqual(self.upstream_requests(), ran + 1)  # only tenant b's request ran
        self.assertEqual(c.metrics()["ledger"]["balances"]["tenant:a"], expected["tenant:a"])

    def test_graceful_restart_preserves_ledger_and_results(self):
        self.check_restart(kill=False)

    def test_sigkill_right_after_responses_loses_nothing(self):
        # A response's last byte is only released after its WAL record is fdatasync'ed, so anything a client
        # has received survives an immediate crash.
        self.check_restart(kill=True)

    # ------------------------------------------------------------------ fault injection

    def test_sigkill_under_load_bills_every_delivered_response_exactly_once(self):
        # Every WAL write stalls 30 ms: crashes land between "response complete" and "record on disk" often.
        c = self.start(2, mock_args=("--tpot-ms", "8"), wal_delay_ms=30)
        n_keys = 48
        body = dict(MSG, max_tokens=6)
        delivered = {}  # key -> body the client fully received before the crash
        lock = threading.Lock()
        next_key = iter(range(n_keys))
        stop = threading.Event()

        def worker():
            while not stop.is_set():
                with lock:
                    i = next(next_key, None)
                if i is None:
                    return
                key = f"load-{i}"
                try:
                    conn = c.conn(timeout=5)
                    conn.request("POST", "/v1/chat/completions", body=json.dumps(body),
                                 headers={**auth("a"), "Idempotency-Key": key, "Content-Type": "application/json"})
                    r = conn.getresponse()
                    data = r.read()
                    conn.close()
                    if r.status == 200 and len(data) == int(r.getheader("Content-Length", "-1")):
                        with lock:
                            delivered[key] = data
                except (OSError, http.client.HTTPException):
                    pass  # cut off by the crash

        threads = [threading.Thread(target=worker) for _ in range(12)]
        for t in threads:
            t.start()
        time.sleep(random.uniform(0.15, 0.35))
        c.stop_gateway(kill=True)  # crash mid-load
        stop.set()
        for t in threads:
            t.join(timeout=10)
        c.start_gateway()
        self.assertGreater(len(delivered), 0, "the crash came too early to test anything")
        self.assertLess(len(delivered), n_keys, "the crash came too late to test anything")

        recovered = c.metrics()
        self.assertEqual(recovered["ledger"]["imbalance"], 0)

        # Every client now retries every key, as a client of an idempotent API would.
        replayed = 0
        for i in range(n_keys):
            key = f"load-{i}"
            r, data = c.chat(body, headers={**auth("a"), "Idempotency-Key": key})
            self.assertEqual(r.status, 200, key)
            if key in delivered:
                # Durable before delivery: the retry must replay, byte for byte.
                self.assertEqual(r.getheader("Idempotent-Replayed"), "true", key)
                self.assertEqual(data, delivered[key])
            replayed += r.getheader("Idempotent-Replayed") == "true"
        self.assertGreaterEqual(replayed, len(delivered))

        # Exactly-once billing: all requests are identical, so each key must be charged exactly one
        # request's worth of tokens, no matter where the crash cut it.
        per_request = json.loads(delivered[next(iter(delivered))])["usage"]
        unit = per_request["prompt_tokens"] + per_request["completion_tokens"]
        final = c.metrics()["ledger"]
        self.assertEqual(final["imbalance"], 0)
        self.assertEqual(-final["balances"]["tenant:a"], n_keys * unit)

    def wal_bytes(self):
        with open(self.wal, "rb") as f:
            return f.read()

    def test_torn_tail_is_truncated_on_recovery(self):
        c = self.start(1)
        for i in range(3):
            c.chat(dict(MSG, max_tokens=4), headers={**auth("a"), "Idempotency-Key": f"k{i}"})
        before = c.metrics()["ledger"]
        self.assertEqual(c.stop_gateway(), 0)
        # Simulate a crash in the middle of writing a record: a header that promises more than is there.
        good = self.wal_bytes()
        with open(self.wal, "ab") as f:
            f.write(b"\x40\x00\x00\x00\xde\xad")
        c.start_gateway()
        m = c.metrics()
        self.assertEqual(m["wal"]["truncated_bytes"], 6)
        self.assertEqual(m["ledger"]["balances"], before["balances"])
        self.assertEqual(self.wal_bytes(), good)  # the torn bytes are gone, so new records follow good data
        r, _ = c.chat(dict(MSG, max_tokens=4), headers={**auth("a"), "Idempotency-Key": "k2"})
        self.assertEqual(r.getheader("Idempotent-Replayed"), "true")

    def test_bit_flip_drops_the_damaged_record_and_everything_after(self):
        c = self.start(1)
        for i in range(3):
            c.chat(dict(MSG, max_tokens=4), headers={**auth("a"), "Idempotency-Key": f"k{i}"})
        before = c.metrics()["ledger"]
        self.assertEqual(c.stop_gateway(), 0)
        data = bytearray(self.wal_bytes())
        data[-3] ^= 0x10  # inside the last record (the k2 commit)
        with open(self.wal, "wb") as f:
            f.write(data)
        c.start_gateway()
        m = c.metrics()
        self.assertGreater(m["wal"]["truncated_bytes"], 0)
        self.assertEqual(m["ledger"]["txns"], before["txns"] - 1)
        self.assertEqual(m["ledger"]["imbalance"], 0)
        # The damaged commit took its charge and its idempotent result with it, together: k2 runs again
        # and is billed once; k0 and k1 still replay.
        for key, replay in (("k0", "true"), ("k1", "true"), ("k2", None)):
            r, _ = c.chat(dict(MSG, max_tokens=4), headers={**auth("a"), "Idempotency-Key": key})
            self.assertEqual(r.getheader("Idempotent-Replayed"), replay, key)
        self.assertEqual(c.metrics()["ledger"]["balances"]["tenant:a"], before["balances"]["tenant:a"])

    def test_compaction_keeps_balances_and_live_results(self):
        c = self.start(2, extra=("--wal-compact-bytes", "4096"))
        bodies = {}
        for i in range(30):
            key = f"c{i}"
            r, data = c.chat(dict(MSG, max_tokens=4), headers={**auth("a" if i % 3 else "b"), "Idempotency-Key": key})
            bodies[key] = data
        m = c.metrics()
        self.assertGreaterEqual(m["wal"]["compactions"], 1)
        self.assertEqual(m["ledger"]["imbalance"], 0)
        c.restart_gateway(kill=True)
        after = c.metrics()
        self.assertEqual(after["ledger"]["balances"], m["ledger"]["balances"])
        for i in range(30):
            key = f"c{i}"
            r, data = c.chat(dict(MSG, max_tokens=4), headers={**auth("a" if i % 3 else "b"), "Idempotency-Key": key})
            self.assertEqual(r.getheader("Idempotent-Replayed"), "true", key)
            self.assertEqual(data, bodies[key])

    def test_refuses_a_file_that_is_not_a_wal(self):
        with open(self.wal, "wb") as f:
            f.write(b"definitely not a log\n")
        port = free_port()
        p = subprocess.run([BIN, "--listen", f"127.0.0.1:{port}", "--upstream", "127.0.0.1:1", "--wal", self.wal],
                           capture_output=True, timeout=10)
        self.assertNotEqual(p.returncode, 0)
        self.assertIn(b"not a PrefixGate WAL", p.stderr)
        with open(self.wal, "rb") as f:
            self.assertEqual(f.read(), b"definitely not a log\n")  # untouched


if __name__ == "__main__":
    unittest.main()
