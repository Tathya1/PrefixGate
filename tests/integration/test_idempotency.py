"""Milestone 3 step 4: Idempotency-Key semantics (Stripe's), end to end."""
import json
import os
import socket
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from test_proxy import MSG, Cluster

NO_RETRY = ("--max-attempts", "1", "--health-interval-ms", "0")


def tenants(path):
    with open(path, "w") as f:
        json.dump({"tenants": [{"name": "a", "key": "sk-a"}, {"name": "b", "key": "sk-b"}]}, f)
    return path


class IdempotencyTests(unittest.TestCase):
    def setUp(self):
        self.cluster = None
        self.tmp = tempfile.mkdtemp()

    def tearDown(self):
        if self.cluster:
            self.assertEqual(self.cluster.close(), 0)

    def upstream_requests(self):
        return sum(self.cluster.upstream_stats(p)["requests"] for p in self.cluster.up_ports)

    def test_completed_key_replays_without_rerunning(self):
        self.cluster = Cluster(2, gw_args=NO_RETRY)
        h = {"Idempotency-Key": "order-1"}
        r1, d1 = self.cluster.chat(MSG, headers=h)
        r2, d2 = self.cluster.chat(MSG, headers=h)
        self.assertEqual((r1.status, r2.status), (200, 200))
        self.assertIsNone(r1.getheader("Idempotent-Replayed"))
        self.assertEqual(r2.getheader("Idempotent-Replayed"), "true")
        self.assertEqual(d1, d2)
        self.assertEqual(r2.getheader("Content-Type"), "application/json")
        self.assertEqual(self.upstream_requests(), 1)
        self.assertEqual(self.cluster.metrics()["idempotency"]["replays"], 1)

    def test_streamed_response_replays_in_full(self):
        for framing in ("close", "chunked"):
            with self.subTest(framing=framing):
                self.cluster = Cluster(1, gw_args=NO_RETRY)
                h = {"Idempotency-Key": f"stream-{framing}", "X-Mock-Framing": framing}
                body = dict(MSG, stream=True, max_tokens=6)
                r1, d1 = self.cluster.chat(body, headers=h)
                r2, d2 = self.cluster.chat(body, headers=h)
                self.assertEqual(r2.getheader("Idempotent-Replayed"), "true")
                self.assertEqual(r2.getheader("Content-Type"), "text/event-stream")
                self.assertEqual(d1, d2)  # the client sees the same token stream again
                self.assertTrue(d2.endswith(b"data: [DONE]\n\n"))
                self.assertEqual(self.upstream_requests(), 1)
                self.assertEqual(self.cluster.close(), 0)
                self.cluster = None

    def test_concurrent_duplicate_gets_409(self):
        self.cluster = Cluster(1, gw_args=NO_RETRY, mock_args=("--ttft-ms", "400"))
        h = {"Idempotency-Key": "dup"}
        with ThreadPoolExecutor(max_workers=2) as ex:
            first = ex.submit(self.cluster.chat, MSG, h)
            time.sleep(0.1)
            r, data = self.cluster.chat(MSG, headers=h)
            self.assertEqual(r.status, 409)
            self.assertEqual(json.loads(data)["error"]["type"], "idempotency_conflict")
            self.assertEqual(first.result()[0].status, 200)
        self.assertEqual(self.cluster.chat(MSG, headers=h)[0].getheader("Idempotent-Replayed"), "true")

    def test_key_reused_for_different_request_gets_422(self):
        self.cluster = Cluster(1, gw_args=NO_RETRY)
        h = {"Idempotency-Key": "k"}
        self.assertEqual(self.cluster.chat(MSG, headers=h)[0].status, 200)
        r, data = self.cluster.chat(dict(MSG, max_tokens=3), headers=h)
        self.assertEqual(r.status, 422)
        self.assertEqual(json.loads(data)["error"]["type"], "idempotency_key_reused")

    def test_failed_request_releases_key(self):
        self.cluster = Cluster(1, gw_args=NO_RETRY, mock_args=("--fail-status", "503"))
        h = {"Idempotency-Key": "retry-me"}
        self.assertEqual(self.cluster.chat(MSG, headers=h)[0].status, 503)
        self.assertEqual(self.cluster.chat(MSG, headers=h)[0].status, 503)  # ran again, not replayed
        self.assertEqual(self.upstream_requests(), 2)
        self.assertEqual(self.cluster.metrics()["idempotency"]["completed"], 0)

    def test_client_error_responses_are_stored(self):
        # A 4xx from the model server is a real result of the operation (Stripe stores these too).
        self.cluster = Cluster(1, gw_args=NO_RETRY, mock_args=("--fail-status", "400"))
        h = {"Idempotency-Key": "bad-input"}
        self.assertEqual(self.cluster.chat(MSG, headers=h)[0].status, 400)
        r, _ = self.cluster.chat(MSG, headers=h)
        self.assertEqual((r.status, r.getheader("Idempotent-Replayed")), (400, "true"))

    def test_cancelled_request_releases_key(self):
        self.cluster = Cluster(1, gw_args=NO_RETRY, mock_args=("--tpot-ms", "100"))
        s = socket.create_connection(("127.0.0.1", self.cluster.port))
        payload = json.dumps(dict(MSG, stream=True, max_tokens=50)).encode()
        s.sendall(b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nIdempotency-Key: c\r\n"
                  b"Content-Type: application/json\r\nContent-Length: " + str(len(payload)).encode() +
                  b"\r\n\r\n" + payload)
        s.recv(1024)
        s.close()
        deadline = time.time() + 5
        while time.time() < deadline and self.cluster.metrics()["idempotency"]["in_flight"]:
            time.sleep(0.05)
        r, _ = self.cluster.chat(dict(MSG, stream=True, max_tokens=50), headers={"Idempotency-Key": "c"})
        self.assertEqual(r.status, 200)
        self.assertIsNone(r.getheader("Idempotent-Replayed"))

    def test_replay_is_not_billed_and_keys_are_per_tenant(self):
        path = tenants(os.path.join(self.tmp, "t.json"))
        self.cluster = Cluster(1, gw_args=NO_RETRY + ("--tenants", path))
        a = {"Authorization": "Bearer sk-a", "Idempotency-Key": "same"}
        b = {"Authorization": "Bearer sk-b", "Idempotency-Key": "same"}
        _, d = self.cluster.chat(MSG, headers=a)
        self.cluster.chat(MSG, headers=a)
        self.cluster.chat(MSG, headers=a)
        r, _ = self.cluster.chat(MSG, headers=b)
        self.assertIsNone(r.getheader("Idempotent-Replayed"))  # tenant b's key is a different key
        u = json.loads(d)["usage"]
        ta = next(t for t in self.cluster.metrics()["tenants"] if t["name"] == "a")
        self.assertEqual(ta["admitted"], 1)
        self.assertEqual(ta["tokens_settled"], u["prompt_tokens"] + u["completion_tokens"])

    def test_invalid_key_and_expiry(self):
        self.cluster = Cluster(1, gw_args=NO_RETRY + ("--idempotency-ttl-s", "0.5"))
        r, _ = self.cluster.chat(MSG, headers={"Idempotency-Key": "x" * 256})
        self.assertEqual(r.status, 400)
        h = {"Idempotency-Key": "short-lived"}
        self.cluster.chat(MSG, headers=h)
        self.assertEqual(self.cluster.chat(MSG, headers=h)[0].getheader("Idempotent-Replayed"), "true")
        time.sleep(0.7)
        self.assertIsNone(self.cluster.chat(MSG, headers=h)[0].getheader("Idempotent-Replayed"))
        self.assertEqual(self.upstream_requests(), 2)


if __name__ == "__main__":
    unittest.main()
