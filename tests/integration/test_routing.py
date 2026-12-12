"""Milestone 2 end-to-end tests: client keep-alive, response framing, pipelining, cache-aware routing."""
import collections
import http.client
import json
import socket
import time
import unittest

from test_proxy import MSG, Cluster


def chat_body(system, turns, stream=False):
    msgs = [{"role": "system", "content": system}]
    for i, t in enumerate(turns):
        msgs.append({"role": "user", "content": t})
        if i < len(turns) - 1:
            msgs.append({"role": "assistant", "content": f"answer to {t}"})
    return {"model": "mock", "messages": msgs, "max_tokens": 4, "stream": stream}


def read_http_response(sock_file):
    """Minimal response reader for raw-socket tests: returns (status, headers, body)."""
    status_line = sock_file.readline().decode()
    status = int(status_line.split()[1])
    headers = {}
    while True:
        line = sock_file.readline().decode()
        if line in ("\r\n", ""):
            break
        k, v = line.split(":", 1)
        headers[k.strip().lower()] = v.strip()
    body = b""
    if headers.get("transfer-encoding", "").lower() == "chunked":
        while True:
            size = int(sock_file.readline().strip(), 16)
            if size == 0:
                sock_file.readline()
                break
            body += sock_file.read(size)
            sock_file.readline()
    elif "content-length" in headers:
        body = sock_file.read(int(headers["content-length"]))
    else:
        body = sock_file.read()
    return status, headers, body


class KeepAliveTests(unittest.TestCase):
    def tearDown(self):
        self.assertEqual(self.cluster.close(), 0)

    def test_connection_reused_for_mixed_requests(self):
        self.cluster = Cluster(2)
        c = self.cluster.conn()
        for i in range(20):
            body = dict(MSG, stream=(i % 2 == 0))
            c.request("POST", "/v1/chat/completions", body=json.dumps(body), headers={"Content-Type": "application/json"})
            r = c.getresponse()
            data = r.read()
            self.assertEqual(r.status, 200)
            self.assertEqual(r.getheader("Connection"), "keep-alive")
            if body["stream"]:
                # Upstream stream is close-delimited; the gateway must re-frame it as chunked.
                self.assertEqual(r.getheader("Transfer-Encoding"), "chunked")
                self.assertTrue(data.endswith(b"data: [DONE]\n\n"))
            else:
                self.assertEqual(json.loads(data)["object"], "chat.completion")
        c.request("GET", "/healthz")
        self.assertEqual(c.getresponse().read(), b'{"status":"ok"}')
        c.close()
        m = self.cluster.metrics()
        self.assertGreaterEqual(m["keepalive_reuses"], 20)
        self.assertEqual(m["requests_total"], 22)  # 20 chats + healthz + this metrics call
        # startup port probe + the test's connection + this /metrics connection
        self.assertLessEqual(m["connections_total"], 3)

    def test_chunked_upstream_passes_through(self):
        self.cluster = Cluster(1)
        c = self.cluster.conn()
        for _ in range(3):
            c.request("POST", "/v1/chat/completions", body=json.dumps(dict(MSG, stream=True, max_tokens=5)),
                      headers={"Content-Type": "application/json", "X-Mock-Framing": "chunked"})
            r = c.getresponse()
            data = r.read()
            self.assertEqual(r.status, 200)
            self.assertEqual(r.getheader("Transfer-Encoding"), "chunked")
            self.assertEqual(data.count(b"data: "), 6)
        c.close()
        self.assertGreaterEqual(self.cluster.metrics()["keepalive_reuses"], 2)

    def test_pipelined_requests_answered_in_order(self):
        self.cluster = Cluster(1)
        s = socket.create_connection(("127.0.0.1", self.cluster.port), timeout=10)
        reqs = b""
        for rid in ("first", "second", "third"):
            payload = json.dumps(dict(MSG, max_tokens=2)).encode()
            reqs += (b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nX-Request-Id: " + rid.encode() +
                     b"\r\nContent-Type: application/json\r\nContent-Length: " + str(len(payload)).encode() +
                     b"\r\n\r\n" + payload)
        s.sendall(reqs)  # all three in one write
        f = s.makefile("rb")
        for rid in ("first", "second", "third"):
            status, headers, body = read_http_response(f)
            self.assertEqual(status, 200)
            self.assertEqual(headers["x-request-id"], rid)
            self.assertEqual(json.loads(body)["object"], "chat.completion")
        f.close()
        s.close()

    def test_http10_client_gets_close_delimited_stream(self):
        self.cluster = Cluster(1)
        s = socket.create_connection(("127.0.0.1", self.cluster.port), timeout=10)
        payload = json.dumps(dict(MSG, stream=True, max_tokens=3)).encode()
        s.sendall(b"POST /v1/chat/completions HTTP/1.0\r\nContent-Type: application/json\r\nContent-Length: " +
                  str(len(payload)).encode() + b"\r\n\r\n" + payload)
        f = s.makefile("rb")
        status, headers, body = read_http_response(f)  # reads to EOF: the gateway must close
        self.assertEqual(status, 200)
        self.assertEqual(headers["connection"], "close")
        self.assertNotIn("transfer-encoding", headers)
        self.assertEqual(body.count(b"data: "), 4)
        f.close()
        s.close()

    def test_connection_close_request_is_honoured(self):
        self.cluster = Cluster(1)
        r, _ = self.cluster.chat(MSG, headers={"Connection": "close"})
        self.assertEqual(r.getheader("Connection"), "close")

    def test_expect_100_continue_not_forwarded(self):
        self.cluster = Cluster(1)
        r, _ = self.cluster.chat(MSG, headers={"Expect": "100-continue"})
        self.assertEqual(r.status, 200)
        seen = self.cluster.upstream_stats(self.cluster.up_ports[0])["last_headers"]
        self.assertNotIn("expect", seen)

    def test_idle_keepalive_connection_is_closed(self):
        self.cluster = Cluster(1, gw_args=("--keepalive-timeout-ms", "300"))
        s = socket.create_connection(("127.0.0.1", self.cluster.port), timeout=5)
        s.sendall(b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n")
        f = s.makefile("rb")
        status, _, _ = read_http_response(f)
        self.assertEqual(status, 200)
        time.sleep(0.8)
        self.assertEqual(f.read(), b"")  # gateway closed the idle connection
        f.close()
        s.close()


class CacheAwareRoutingTests(unittest.TestCase):
    def tearDown(self):
        self.assertEqual(self.cluster.close(), 0)

    def test_conversations_stick_to_one_upstream(self):
        self.cluster = Cluster(4, policy="cache_aware", gw_args=("--block-chars", "32"))
        system_prompts = [f"You are assistant #{k}. " + ("Rules: be precise. " * 40) for k in range(8)]
        homes = {}
        routes = collections.Counter()
        c = self.cluster.conn()
        for turn in range(1, 6):
            for k, sp in enumerate(system_prompts):
                turns = [f"conv {k} question {t}" for t in range(turn)]
                c.request("POST", "/v1/chat/completions", body=json.dumps(chat_body(sp, turns)),
                          headers={"Content-Type": "application/json"})
                r = c.getresponse()
                r.read()
                self.assertEqual(r.status, 200)
                up = r.getheader("X-PrefixGate-Upstream")
                routes[r.getheader("X-PrefixGate-Route")] += 1
                if turn == 1:
                    homes[k] = up
                else:
                    self.assertEqual(up, homes[k], f"conversation {k} moved at turn {turn}")
                    self.assertEqual(r.getheader("X-PrefixGate-Route"), "cache_hit")
                    self.assertGreater(float(r.getheader("X-PrefixGate-Match")), 0.5)
        c.close()
        self.assertEqual(sorted(collections.Counter(homes.values()).values()), [2, 2, 2, 2])  # spread evenly
        self.assertEqual(routes["cache_miss"], 8)
        self.assertEqual(routes["cache_hit"], 32)
        m = self.cluster.metrics()
        self.assertEqual(m["cache_hit_routes"], 32)
        self.assertGreater(m["prefix_nodes"], 0)

    def test_round_robin_scatters_the_same_conversations(self):
        # Control for the test above: without cache awareness the turns of one conversation wander.
        self.cluster = Cluster(4, policy="round_robin")
        sp = "You are a helpful assistant. " * 40
        seen = set()
        for turn in range(1, 6):
            r, _ = self.cluster.chat(chat_body(sp, [f"q{t}" for t in range(turn)]))
            seen.add(r.getheader("X-PrefixGate-Upstream"))
        self.assertGreater(len(seen), 1)

    def test_upstream_reports_cache_hits_when_routed_by_prefix(self):
        self.cluster = Cluster(2, policy="cache_aware", gw_args=("--block-chars", "64"),
                               mock_args=("--block-chars", "64"))
        sp = "System: you answer questions about distributed systems. " * 30
        for turn in range(1, 4):
            r, data = self.cluster.chat(chat_body(sp, [f"question {t}" for t in range(turn)]))
            usage = json.loads(data)["usage"]
            if turn > 1:
                self.assertGreater(usage["prompt_tokens_details"]["cached_tokens"],
                                   0.8 * usage["prompt_tokens"] - 64)


if __name__ == "__main__":
    unittest.main()
