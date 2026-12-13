"""End-to-end tests: real prefixgate binary in front of mock OpenAI-compatible upstreams.

Run via `ctest` (sets PREFIXGATE_BIN) or:
    PREFIXGATE_BIN=build/prefixgate python3 -m unittest discover -s tests/integration -v
"""
import collections
import http.client
import json
import os
import socket
import struct
import subprocess
import sys
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
BIN = os.environ.get("PREFIXGATE_BIN", os.path.join(ROOT, "build", "prefixgate"))
MOCK = os.path.join(ROOT, "tools", "mock_upstream.py")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_port(port, timeout=10.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"port {port} never opened")


class Cluster:
    def __init__(self, n_upstreams=3, policy="round_robin", mock_args=(), dead_upstreams=0, gw_args=(),
                 per_upstream_args=None):
        """per_upstream_args: {index: (extra mock args)} to make individual replicas misbehave."""
        self.procs = []
        self.up_ports = []
        for i in range(n_upstreams):
            p = free_port()
            self.up_ports.append(p)
            extra = (per_upstream_args or {}).get(i, ())
            self.procs.append(subprocess.Popen([sys.executable, MOCK, "--port", str(p), *mock_args, *extra],
                                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        for p in self.up_ports:
            wait_port(p)
        self.dead_ports = [free_port() for _ in range(dead_upstreams)]  # nothing listens here
        self.port = free_port()
        args = [BIN, "--listen", f"127.0.0.1:{self.port}", "--policy", policy, "--quiet",
                "--connect-timeout-ms", "1000"]
        for p in self.up_ports + self.dead_ports:
            args += ["--upstream", f"127.0.0.1:{p}"]
        args += list(gw_args)
        self.gw_cmd = args
        self.gw = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        wait_port(self.port)

    def stop_gateway(self, kill=False):
        """SIGTERM (or SIGKILL, to simulate a crash) the gateway; returns its exit code."""
        if kill:
            self.gw.kill()
        else:
            self.gw.terminate()
        return self.gw.wait(timeout=10)

    def start_gateway(self):
        """Starts the gateway again on the same port with the same arguments."""
        self.gw = subprocess.Popen(self.gw_cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        wait_port(self.port)

    def restart_gateway(self, kill=False):
        rc = self.stop_gateway(kill)
        self.start_gateway()
        return rc

    def conn(self, timeout=10):
        return http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)

    def chat(self, body, headers=None):
        c = self.conn()
        h = {"Content-Type": "application/json"}
        h.update(headers or {})
        c.request("POST", "/v1/chat/completions", body=json.dumps(body), headers=h)
        r = c.getresponse()
        data = r.read()
        c.close()
        return r, data

    def upstream_stats(self, port):
        c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        c.request("GET", "/stats")
        s = json.loads(c.getresponse().read())
        c.close()
        return s

    def metrics(self):
        c = self.conn()
        c.request("GET", "/metrics")
        m = json.loads(c.getresponse().read())
        c.close()
        return m

    def close(self):
        """Stops everything; returns the gateway's exit code (non-zero if a sanitizer reported a leak)."""
        self.gw.terminate()
        try:
            rc = self.gw.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.gw.kill()
            rc = -9
        for p in self.procs:
            p.terminate()
            p.wait(timeout=5)
        return rc


MSG = {"model": "mock", "messages": [{"role": "user", "content": "hi"}], "max_tokens": 8}


class ProxyTests(unittest.TestCase):
    def setUp(self):
        self.cluster = None

    def tearDown(self):
        if self.cluster:
            self.assertEqual(self.cluster.close(), 0, "gateway must shut down cleanly (and leak-free under ASan)")

    def test_healthz_and_metrics(self):
        self.cluster = Cluster(1)
        c = self.cluster.conn()
        c.request("GET", "/healthz")
        r = c.getresponse()
        self.assertEqual(r.status, 200)
        self.assertEqual(json.loads(r.read()), {"status": "ok"})
        c.close()
        m = self.cluster.metrics()
        self.assertEqual(m["policy"], "round_robin")
        self.assertEqual(len(m["upstreams"]), 1)

    def test_non_streaming_completion_is_proxied(self):
        self.cluster = Cluster(1)
        r, data = self.cluster.chat(MSG, headers={"Authorization": "Bearer sk-test", "X-Request-Id": "abc-123"})
        self.assertEqual(r.status, 200)
        body = json.loads(data)
        self.assertEqual(body["object"], "chat.completion")
        self.assertIn("X-PrefixGate-Upstream", dict(r.getheaders()))
        self.assertEqual(r.getheader("X-Request-Id"), "abc-123")
        seen = self.cluster.upstream_stats(self.cluster.up_ports[0])["last_headers"]
        self.assertEqual(seen.get("authorization"), "Bearer sk-test")  # end-to-end headers survive
        self.assertEqual(seen.get("x-request-id"), "abc-123")
        self.assertIn("x-forwarded-for", seen)
        self.assertEqual(seen.get("connection"), "close")

    def test_round_robin_spreads_requests(self):
        self.cluster = Cluster(3)
        counts = collections.Counter()
        for _ in range(30):
            r, data = self.cluster.chat(MSG)
            self.assertEqual(r.status, 200)
            counts[json.loads(data)["upstream"]] += 1
        self.assertEqual(sorted(counts.values()), [10, 10, 10])

    def test_streaming_delivers_tokens_incrementally(self):
        # 20 tokens x 50 ms: if the gateway buffered the whole response we'd see nothing for ~1 s.
        self.cluster = Cluster(1, mock_args=("--ttft-ms", "50", "--tpot-ms", "50"))
        c = self.cluster.conn(timeout=10)
        body = dict(MSG, stream=True, max_tokens=20)
        t0 = time.time()
        c.request("POST", "/v1/chat/completions", body=json.dumps(body), headers={"Content-Type": "application/json"})
        r = c.getresponse()
        self.assertEqual(r.status, 200)
        self.assertEqual(r.getheader("Content-Type"), "text/event-stream")
        first = r.readline()  # decodes chunked framing (the gateway re-frames for keep-alive)
        t_first = time.time() - t0
        rest = r.read()
        t_total = time.time() - t0
        c.close()
        self.assertTrue(first.startswith(b"data: "))
        self.assertLess(t_first, 0.5, "first token should arrive long before the stream ends")
        self.assertGreater(t_total, 0.9)
        events = [l for l in (first + rest).split(b"\n") if l.startswith(b"data: ")]
        self.assertEqual(len(events), 21)  # 20 tokens + [DONE]
        self.assertEqual(events[-1], b"data: [DONE]")

    def test_client_cancel_frees_upstream(self):
        self.cluster = Cluster(1, mock_args=("--ttft-ms", "10", "--tpot-ms", "100"))
        s = socket.create_connection(("127.0.0.1", self.cluster.port))
        payload = json.dumps(dict(MSG, stream=True, max_tokens=100)).encode()
        s.sendall(b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n"
                  b"Content-Length: " + str(len(payload)).encode() + b"\r\n\r\n" + payload)
        s.recv(4096)  # headers / first token
        s.close()     # user hits "stop generating"
        deadline = time.time() + 5
        while time.time() < deadline:
            if (self.cluster.upstream_stats(self.cluster.up_ports[0])["cancelled"] >= 1
                    and self.cluster.metrics()["client_cancels"] >= 1):
                break
            time.sleep(0.05)
        self.assertGreaterEqual(self.cluster.upstream_stats(self.cluster.up_ports[0])["cancelled"], 1)
        m = self.cluster.metrics()
        self.assertEqual(m["upstreams"][0]["inflight"], 0)
        self.assertGreaterEqual(m["client_cancels"], 1)

    def test_client_reset_is_counted_as_cancel(self):
        # Closing with unread data in the receive buffer makes the kernel send RST, so the gateway sees
        # ECONNRESET rather than a clean EOF. Both must cancel the upstream and be counted.
        self.cluster = Cluster(1, mock_args=("--ttft-ms", "10", "--tpot-ms", "20"))
        s = socket.create_connection(("127.0.0.1", self.cluster.port))
        s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))  # abortive close -> RST
        payload = json.dumps(dict(MSG, stream=True, max_tokens=200)).encode()
        s.sendall(b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n"
                  b"Content-Length: " + str(len(payload)).encode() + b"\r\n\r\n" + payload)
        s.recv(64)
        time.sleep(0.2)  # let more tokens pile up unread
        s.close()
        deadline = time.time() + 5
        while time.time() < deadline and self.cluster.metrics()["client_cancels"] < 1:
            time.sleep(0.05)
        m = self.cluster.metrics()
        self.assertGreaterEqual(m["client_cancels"], 1)
        self.assertEqual(m["upstreams"][0]["inflight"], 0)

    def test_dead_upstream_returns_502_and_is_counted(self):
        self.cluster = Cluster(0, dead_upstreams=1)
        r, data = self.cluster.chat(MSG)
        self.assertEqual(r.status, 502)
        self.assertEqual(json.loads(data)["error"]["type"], "upstream_error")
        self.assertEqual(self.cluster.metrics()["upstreams"][0]["failures"], 1)

    def test_large_body_forwarded_intact(self):
        self.cluster = Cluster(1)
        big = dict(MSG, messages=[{"role": "user", "content": "x" * (2 * 1024 * 1024)}], echo_body_len=True)
        raw = json.dumps(big)
        r, data = self.cluster.chat(big)
        self.assertEqual(r.status, 200)
        self.assertEqual(json.loads(data)["choices"][0]["message"]["content"], f"len={len(raw)}")

    def test_malformed_request_gets_400(self):
        self.cluster = Cluster(1)
        s = socket.create_connection(("127.0.0.1", self.cluster.port))
        s.sendall(b"BROKEN\r\n\r\n")
        resp = s.recv(4096)
        s.close()
        self.assertTrue(resp.startswith(b"HTTP/1.1 400"))

    def test_concurrent_streams(self):
        self.cluster = Cluster(3, policy="least_inflight", mock_args=("--ttft-ms", "20", "--tpot-ms", "10"))

        def one(_):
            r, data = self.cluster.chat(dict(MSG, stream=True, max_tokens=10))
            return r.status, data.count(b"data: ")

        with ThreadPoolExecutor(max_workers=64) as ex:
            results = list(ex.map(one, range(200)))
        self.assertTrue(all(st == 200 and n == 11 for st, n in results), results[:5])
        m = self.cluster.metrics()
        self.assertEqual(sum(u["requests"] for u in m["upstreams"]), 200)
        self.assertTrue(all(u["inflight"] == 0 for u in m["upstreams"]))
        # Clients have closed; the gateway notices asynchronously. Only the /metrics connection should remain.
        deadline = time.time() + 5
        while time.time() < deadline and self.cluster.metrics()["open_sessions"] != 1:
            time.sleep(0.05)
        self.assertEqual(self.cluster.metrics()["open_sessions"], 1)


if __name__ == "__main__":
    unittest.main()
