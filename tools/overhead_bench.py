#!/usr/bin/env python3
"""Measures the latency a gateway adds, against a fixed-latency upstream.

The upstream is tools/mock_upstream.py answering every chat completion after a fixed delay (default 20 ms,
one token, no prefill cost), so any difference between targets is the proxy's own cost. Targets:

  direct        client -> mock                                 (baseline)
  prefixgate    client -> PrefixGate -> mock                   (routing only)
  prefixgate+   client -> PrefixGate (tenants, metering, WAL with fdatasync) -> mock
  litellm       client -> LiteLLM proxy -> mock                (if `litellm` is installed)

For each target and concurrency level, C client threads with keep-alive connections send non-streaming
requests for --seconds after a warm-up, and the script reports p50/p99 latency, throughput, and the
overhead versus direct at the same concurrency. The client is the same for every target, so its own cost
cancels out of the overhead column. Standard library only (LiteLLM is optional).

    python3 tools/overhead_bench.py --name m4_overhead
"""
import argparse
import http.client
import json
import os
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BODY = json.dumps({"model": "mock", "messages": [{"role": "user", "content": "ping"}], "max_tokens": 1})


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_ready(port, path, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
            c.request("GET", path)
            r = c.getresponse()
            r.read()
            c.close()
            if r.status < 500:
                return
        except OSError:
            pass
        time.sleep(0.2)
    raise RuntimeError(f"port {port} not ready after {timeout}s")


def load(port, path, headers, concurrency, seconds, warmup):
    lat = []
    errors = [0]
    lock = threading.Lock()
    start = time.perf_counter()
    measure_from = start + warmup
    end = measure_from + seconds

    def worker():
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
        mine = []
        while True:
            t0 = time.perf_counter()
            if t0 >= end:
                break
            try:
                conn.request("POST", path, body=BODY, headers=headers)
                r = conn.getresponse()
                r.read()
                ok = r.status == 200
            except (OSError, http.client.HTTPException):
                ok = False
                conn.close()
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
            t1 = time.perf_counter()
            if t0 >= measure_from and t1 <= end:
                if ok:
                    mine.append((t1 - t0) * 1000)
                else:
                    with lock:
                        errors[0] += 1
        conn.close()
        with lock:
            lat.extend(mine)

    threads = [threading.Thread(target=worker) for _ in range(concurrency)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    lat.sort()
    if not lat:
        return {"n": 0, "errors": errors[0]}

    def pct(p):
        return round(lat[min(len(lat) - 1, int(p / 100 * len(lat)))], 2)

    return {"n": len(lat), "errors": errors[0], "p50_ms": pct(50), "p90_ms": pct(90), "p99_ms": pct(99),
            "mean_ms": round(statistics.fmean(lat), 2), "req_per_s": round(len(lat) / seconds, 1)}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--name", default="overhead")
    ap.add_argument("--gateway", default=os.path.join(ROOT, "build", "prefixgate"))
    ap.add_argument("--upstream-ms", type=float, default=20)
    ap.add_argument("--concurrency", type=int, nargs="*", default=[1, 4, 16])
    ap.add_argument("--seconds", type=float, default=10)
    ap.add_argument("--warmup", type=float, default=2)
    ap.add_argument("--targets", nargs="*", default=["direct", "prefixgate", "prefixgate+", "litellm"])
    a = ap.parse_args()

    tmp = tempfile.mkdtemp()
    procs = []

    def spawn(cmd, **kw):
        p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, **kw)
        procs.append(p)
        return p

    results = {}
    try:
        run(a, tmp, spawn, results)
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()
    report(a, results)


def run(a, tmp, spawn, results):
    up = free_port()
    spawn([sys.executable, os.path.join(ROOT, "tools", "mock_upstream.py"), "--port", str(up),
           "--ttft-ms", str(a.upstream_ms), "--tpot-ms", "0", "--tokens", "1", "--concurrent"])
    wait_ready(up, "/health", 10)

    targets = {}  # name -> (port, path, headers)
    plain = {"Content-Type": "application/json"}
    targets["direct"] = (up, "/v1/chat/completions", plain)
    if "prefixgate" in a.targets:
        p = free_port()
        spawn([a.gateway, "--listen", f"127.0.0.1:{p}", "--upstream", f"127.0.0.1:{up}", "--quiet",
               "--policy", "cache_aware"])
        wait_ready(p, "/healthz", 10)
        targets["prefixgate"] = (p, "/v1/chat/completions", plain)
    if "prefixgate+" in a.targets:
        p = free_port()
        tenants = os.path.join(tmp, "tenants.json")
        with open(tenants, "w") as f:
            json.dump({"tenants": [{"name": "bench", "key": "sk-bench", "rps": 100000, "burst": 100000,
                                    "max_concurrent": 10000, "tokens_per_minute": 10 ** 9}]}, f)
        spawn([a.gateway, "--listen", f"127.0.0.1:{p}", "--upstream", f"127.0.0.1:{up}", "--quiet",
               "--policy", "cache_aware", "--tenants", tenants, "--wal", os.path.join(tmp, "bench.wal")])
        wait_ready(p, "/healthz", 10)
        targets["prefixgate+"] = (p, "/v1/chat/completions", {**plain, "Authorization": "Bearer sk-bench"})
    if "litellm" in a.targets:
        exe = shutil.which("litellm")
        if not exe:
            print("litellm not installed; skipping (pip install 'litellm[proxy]')", file=sys.stderr)
        else:
            p = free_port()
            cfg = os.path.join(tmp, "litellm.yaml")
            with open(cfg, "w") as f:
                f.write("model_list:\n  - model_name: mock\n    litellm_params:\n      model: openai/mock\n"
                        f"      api_base: http://127.0.0.1:{up}/v1\n      api_key: none\n")
            key = "sk-bench-" + os.urandom(16).hex()  # LiteLLM refuses to start without a master key
            spawn([exe, "--config", cfg, "--port", str(p), "--num_workers", "1"],
                  env={**os.environ, "LITELLM_LOG": "ERROR", "LITELLM_MASTER_KEY": key})
            wait_ready(p, "/health/liveliness", 180)
            targets["litellm"] = (p, "/v1/chat/completions", {**plain, "Authorization": f"Bearer {key}"})

    for c in a.concurrency:
        for name in ["direct"] + [t for t in a.targets if t != "direct"]:
            if name not in targets:
                continue
            port, path, headers = targets[name]
            r = load(port, path, headers, c, a.seconds, a.warmup)
            results.setdefault(name, {})[c] = r
            print(f"c={c:<3} {name:<12} {r}", flush=True)


def report(a, results):
    os.makedirs(os.path.join(ROOT, "results"), exist_ok=True)
    with open(os.path.join(ROOT, "results", f"{a.name}.json"), "w") as f:
        json.dump({"config": vars(a), "results": results}, f, indent=1)
    lines = [f"# Gateway overhead: {a.name}", "",
             f"Fixed-latency upstream ({a.upstream_ms:g} ms, non-streaming, 1 token). {a.seconds:g} s per cell after "
             f"{a.warmup:g} s warm-up, keep-alive clients. Overhead = target minus direct at the same concurrency.",
             "", "| Concurrency | Target | p50 (ms) | p99 (ms) | p50 overhead (ms) | p99 overhead (ms) | Req/s | Errors |",
             "|---|---|---|---|---|---|---|---|"]
    for c in a.concurrency:
        d = results.get("direct", {}).get(c)
        for name, per in results.items():
            r = per.get(c)
            if not r or not r.get("n"):
                continue
            o50 = f"{r['p50_ms'] - d['p50_ms']:+.2f}" if d and name != "direct" else "-"
            o99 = f"{r['p99_ms'] - d['p99_ms']:+.2f}" if d and name != "direct" else "-"
            lines.append(f"| {c} | {name} | {r['p50_ms']} | {r['p99_ms']} | {o50} | {o99} | {r['req_per_s']} | "
                         f"{r['errors']} |")
    with open(os.path.join(ROOT, "results", f"{a.name}.md"), "w") as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
