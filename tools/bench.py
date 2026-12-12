#!/usr/bin/env python3
"""Multi-turn chat load generator for PrefixGate.

Each simulated user runs several conversations. A conversation starts from one of a few shared
"application" system prompts, then grows turn by turn (user message + the model's reply), so every
request's prompt is a prefix-extension of the previous one: the workload where KV-cache reuse matters.

Measures, per request: time to first token (first SSE content event), end-to-end latency, and the
upstream-reported cached prompt tokens (usage.prompt_tokens_details.cached_tokens via stream_options).
Prints a JSON summary. Standard library only.
"""
import argparse
import http.client
import json
import random
import statistics
import threading
import time
from concurrent.futures import ThreadPoolExecutor

LOREM = ("distributed systems consensus replication latency throughput cache eviction scheduler batching "
         "tokenizer attention prefill decode memory bandwidth kernel network partition quorum leader ").split()


def words(rng, n):
    return " ".join(rng.choice(LOREM) for _ in range(n))


def percentile(xs, p):
    if not xs:
        return None
    xs = sorted(xs)
    k = (len(xs) - 1) * p / 100.0
    lo, hi = int(k), min(int(k) + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


class Stats:
    def __init__(self):
        self.lock = threading.Lock()
        self.ttft, self.e2e = [], []
        self.prompt_tokens = self.cached_tokens = 0
        self.errors = 0
        self.routes = {}

    def add(self, ttft, e2e, usage, route):
        with self.lock:
            self.ttft.append(ttft)
            self.e2e.append(e2e)
            if usage:
                self.prompt_tokens += usage.get("prompt_tokens", 0)
                self.cached_tokens += (usage.get("prompt_tokens_details") or {}).get("cached_tokens", 0)
            if route:
                self.routes[route] = self.routes.get(route, 0) + 1


def one_request(conn, body, stats):
    t0 = time.perf_counter()
    conn.request("POST", "/v1/chat/completions", body=json.dumps(body), headers={"Content-Type": "application/json"})
    r = conn.getresponse()
    if r.status != 200:
        r.read()
        raise RuntimeError(f"status {r.status}")
    ttft = None
    usage = None
    while True:
        line = r.readline()
        if not line:
            break
        if not line.startswith(b"data: "):
            continue
        payload = line[6:].strip()
        if payload == b"[DONE]":
            continue
        ev = json.loads(payload)
        if ttft is None and ev.get("choices"):
            ttft = time.perf_counter() - t0
        if ev.get("usage"):
            usage = dict(ev["usage"])
        timings = ev.get("timings")
        if timings and "cache_n" in timings:
            # llama.cpp reports reuse in "timings": cache_n tokens reused, prompt_n tokens processed.
            usage = usage or {}
            usage.setdefault("prompt_tokens", timings.get("cache_n", 0) + timings.get("prompt_n", 0))
            usage.setdefault("prompt_tokens_details", {"cached_tokens": timings.get("cache_n", 0)})
    e2e = time.perf_counter() - t0
    stats.add(ttft if ttft is not None else e2e, e2e, usage, r.getheader("X-PrefixGate-Route"))


def user(uid, args, system_prompts, stats):
    rng = random.Random(args.seed * 1000 + uid)
    conn = http.client.HTTPConnection(args.host, args.port, timeout=120)
    for _ in range(args.conversations):
        msgs = [{"role": "system", "content": rng.choice(system_prompts)}]
        for _ in range(args.turns):
            msgs.append({"role": "user", "content": words(rng, args.user_words)})
            body = {"model": args.model, "messages": msgs, "stream": True, "max_tokens": args.max_tokens,
                    "stream_options": {"include_usage": True}}
            try:
                one_request(conn, body, stats)
            except Exception:
                with stats.lock:
                    stats.errors += 1
                conn.close()
                conn = http.client.HTTPConnection(args.host, args.port, timeout=120)
            msgs.append({"role": "assistant", "content": words(rng, args.reply_words)})
            time.sleep(rng.expovariate(1.0 / args.think_s) if args.think_s > 0 else 0)
    conn.close()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--users", type=int, default=32)
    ap.add_argument("--conversations", type=int, default=3, help="per user")
    ap.add_argument("--turns", type=int, default=6, help="per conversation")
    ap.add_argument("--apps", type=int, default=4, help="distinct shared system prompts")
    ap.add_argument("--system-words", type=int, default=300)
    ap.add_argument("--user-words", type=int, default=40)
    ap.add_argument("--reply-words", type=int, default=60)
    ap.add_argument("--max-tokens", type=int, default=8)
    ap.add_argument("--think-s", type=float, default=0.3, help="mean think time between turns")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--model", default="mock")
    args = ap.parse_args()

    rng = random.Random(args.seed)
    system_prompts = [f"[app {a}] You are an expert assistant. " + words(rng, args.system_words)
                      for a in range(args.apps)]
    stats = Stats()
    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=args.users) as ex:
        for f in [ex.submit(user, u, args, system_prompts, stats) for u in range(args.users)]:
            f.result()
    wall = time.perf_counter() - t0
    ms = lambda v: None if v is None else round(v * 1000, 1)
    n = len(stats.ttft)
    out = {
        "requests": n, "errors": stats.errors, "wall_s": round(wall, 2), "req_per_s": round(n / wall, 2),
        "ttft_ms": {"p50": ms(percentile(stats.ttft, 50)), "p90": ms(percentile(stats.ttft, 90)),
                    "p99": ms(percentile(stats.ttft, 99)), "mean": ms(statistics.fmean(stats.ttft) if n else None)},
        "e2e_ms": {"p50": ms(percentile(stats.e2e, 50)), "p99": ms(percentile(stats.e2e, 99))},
        "prompt_tokens": stats.prompt_tokens, "cached_tokens": stats.cached_tokens,
        "cache_hit_rate": round(stats.cached_tokens / stats.prompt_tokens, 4) if stats.prompt_tokens else None,
        "routes": stats.routes,
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()
