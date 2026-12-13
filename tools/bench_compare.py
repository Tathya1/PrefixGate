#!/usr/bin/env python3
"""Runs the same multi-turn workload through PrefixGate once per routing policy and writes a report.

For each policy: start N fresh mock replicas (cold caches), start the gateway, run tools/bench.py,
collect its JSON, stop everything. Results go to results/<name>.json and results/<name>.md.

Examples:
  # simulated replicas (no GPU)
  python3 tools/bench_compare.py --name m2_mock --repeats 3
  # real llama.cpp replicas, restarted before every run so each policy starts with cold caches
  python3 tools/bench_compare.py --name llamacpp --replicas 2 --model qwen \
      --upstream-cmd "llama-server -m qwen2.5-0.5b-instruct-q4_k_m.gguf --port {port} -c 16384 -np 4 -t 2"
"""
import argparse
import http.client
import json
import os
import shlex
import socket
import statistics
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
POLICIES = ["round_robin", "least_inflight", "p2c", "cache_aware"]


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


def wait_healthy(port, timeout):
    """llama-server opens its port before the model is loaded; /health returns 200 once it is ready."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            c.request("GET", "/health")
            if c.getresponse().status == 200:
                return
        except OSError:
            pass
        time.sleep(0.5)
    raise RuntimeError(f"upstream on {port} never became healthy")


def run_once(args, policy, seed):
    procs = []
    try:
        ports = []
        for _ in range(args.replicas):
            p = free_port()
            ports.append(p)
            if args.upstream_cmd:
                cmd = shlex.split(args.upstream_cmd.format(port=p))
            else:
                cmd = [sys.executable, os.path.join(ROOT, "tools", "mock_upstream.py"), "--port", str(p),
                       "--ttft-ms", str(args.ttft_ms), "--prefill-us-per-char", str(args.prefill_us_per_char),
                       "--tpot-ms", str(args.tpot_ms), "--block-chars", str(args.block_chars),
                       "--cache-blocks", str(args.cache_blocks)]
            procs.append(subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        for p in ports:
            wait_port(p, timeout=args.startup_timeout)
            if args.upstream_cmd:
                wait_healthy(p, timeout=args.startup_timeout)
        gport = free_port()
        name, _, opts = policy.partition("@")  # e.g. cache_aware@balance-abs=4,cache-threshold=0.3
        gw = [args.gateway, "--listen", f"127.0.0.1:{gport}", "--policy", name, "--quiet",
              "--block-chars", str(args.block_chars), "--cache-capacity-blocks", str(args.cache_blocks)]
        for kv in filter(None, opts.split(",")):
            k, _, v = kv.partition("=")
            gw += [f"--{k}", v]
        for p in ports:
            gw += ["--upstream", f"127.0.0.1:{p}"]
        procs.append(subprocess.Popen(gw, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        wait_port(gport)
        out = subprocess.run(
            [sys.executable, os.path.join(ROOT, "tools", "bench.py"), "--port", str(gport), "--users", str(args.users),
             "--conversations", str(args.conversations), "--turns", str(args.turns), "--apps", str(args.apps),
             "--think-s", str(args.think_s), "--seed", str(seed), "--model", args.model],
            check=True, capture_output=True, text=True)
        return json.loads(out.stdout)
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--gateway", default=os.path.join(ROOT, "build", "prefixgate"))
    ap.add_argument("--name", default="bench")
    ap.add_argument("--policies", nargs="*", default=POLICIES,
                    help="policy names; POLICY@flag=value,... passes gateway flags (e.g. cache_aware@balance-abs=4)")
    ap.add_argument("--append", action="store_true",
                    help="add these policies to an existing results/<name>.json and regenerate the report")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--replicas", type=int, default=4)
    ap.add_argument("--users", type=int, default=32)
    ap.add_argument("--conversations", type=int, default=3)
    ap.add_argument("--turns", type=int, default=6)
    ap.add_argument("--apps", type=int, default=4)
    ap.add_argument("--think-s", type=float, default=0.3)
    # Mock model: ~4k tokens/s prefill (16k chars/s => 62.5 us/char), 30 ms TPOT, small prefix cache.
    ap.add_argument("--ttft-ms", type=float, default=10)
    ap.add_argument("--prefill-us-per-char", type=float, default=62.5)
    ap.add_argument("--tpot-ms", type=float, default=30)
    ap.add_argument("--block-chars", type=int, default=64)
    ap.add_argument("--cache-blocks", type=int, default=1000)
    ap.add_argument("--upstream-cmd", default=None,
                    help="command to start one real replica, with {port} placeholder (default: the mock)")
    ap.add_argument("--model", default="mock")
    ap.add_argument("--startup-timeout", type=float, default=120)
    ap.add_argument("--note", default="", help="extra line for the report (e.g. what the model is)")
    args = ap.parse_args()

    results = {}
    path = os.path.join(ROOT, "results", f"{args.name}.json")
    if args.append and os.path.exists(path):
        with open(path) as f:
            results = json.load(f)["results"]
    for policy in args.policies:
        runs = []
        for r in range(args.repeats):
            res = run_once(args, policy, seed=7 + r)
            runs.append(res)
            print(f"{policy} run {r + 1}: ttft p50={res['ttft_ms']['p50']} p99={res['ttft_ms']['p99']} "
                  f"hit={res['cache_hit_rate']} errors={res['errors']}", flush=True)
        results[policy] = runs

    def med(policy, f):
        vals = [f(x) for x in results[policy]]
        return statistics.median(vals)

    os.makedirs(os.path.join(ROOT, "results"), exist_ok=True)
    config = {k: v for k, v in vars(args).items() if k not in ("gateway", "name", "append")}
    config["policies"] = list(results)
    with open(path, "w") as f:
        json.dump({"config": config, "results": results}, f, indent=1)

    base = "round_robin" if "round_robin" in results else next(iter(results))
    workload = (f"{args.users} concurrent users, {args.conversations} conversations x {args.turns} turns each, "
                f"{args.apps} shared system prompts.")
    if args.upstream_cmd:
        replicas = (f"Medians of {args.repeats} runs. {args.replicas} real replicas, each restarted (cold cache) "
                    f"before every run with `{args.upstream_cmd}`. {workload}")
    else:
        replicas = (f"Medians of {args.repeats} runs. {args.replicas} mock replicas, {workload} "
                    f"Mock model: prefill {args.prefill_us_per_char} us/uncached char, TPOT {args.tpot_ms} ms, "
                    f"prefix cache {args.cache_blocks} blocks x {args.block_chars} chars per replica.")
    lines = [f"# Benchmark: {args.name}", "", replicas, ""]
    if args.note:
        lines += [args.note, ""]
    lines += ["| Policy | TTFT p50 (ms) | TTFT p90 (ms) | TTFT p99 (ms) | p99 range over runs (ms) | Mean TTFT (ms) "
              "| Prompt cache hit | Req/s |",
              "|---|---|---|---|---|---|---|---|"]
    for p in results:
        lines.append(f"| {p} | {med(p, lambda x: x['ttft_ms']['p50'])} | {med(p, lambda x: x['ttft_ms']['p90'])} | "
                     f"{med(p, lambda x: x['ttft_ms']['p99'])} | "
                     f"{min(x['ttft_ms']['p99'] for x in results[p])}-{max(x['ttft_ms']['p99'] for x in results[p])} | "
                     f"{med(p, lambda x: x['ttft_ms']['mean'])} | "
                     f"{med(p, lambda x: x['cache_hit_rate']) * 100:.1f}% | {med(p, lambda x: x['req_per_s'])} |")
    if "cache_aware" in results and base in results:
        b50, c50 = med(base, lambda x: x['ttft_ms']['p50']), med("cache_aware", lambda x: x['ttft_ms']['p50'])
        b99, c99 = med(base, lambda x: x['ttft_ms']['p99']), med("cache_aware", lambda x: x['ttft_ms']['p99'])
        lines += ["", f"cache_aware vs {base}: TTFT p50 {100 * (c50 / b50 - 1):+.1f}%, "
                      f"p99 {100 * (c99 / b99 - 1):+.1f}% (negative = faster)."]
    with open(os.path.join(ROOT, "results", f"{args.name}.md"), "w") as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
