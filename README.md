# PrefixGate

**An inference-aware gateway for LLM serving, in C++20.**

PrefixGate sits in front of a pool of OpenAI-compatible model servers (llama.cpp, vLLM, SGLang) and decides
which replica should serve each request. It routes requests that share a prompt prefix to the replica that
most likely already holds that prefix in its KV cache, which cuts time-to-first-token. It falls back to load
balancing when following the cache would overload a replica.

> Status: **Milestone 2 of 4 complete**: cache-aware routing, client keep-alive, benchmark harness.
> All numbers below are measured. Read the setup line before quoting them: the current results use
> **simulated** model servers (see [Benchmarks](#benchmarks)).

## Why

Chat and agent workloads resend the whole conversation (system prompt, tools, history) every turn. A model
server that already holds that prefix in its KV cache skips most of the prefill and answers sooner. Round-robin
scatters a conversation's turns across replicas, so most turns re-compute the prefix from scratch.

## Benchmarks

Multi-turn chat workload ([`tools/bench.py`](tools/bench.py)) against 4 replicas: 32 concurrent users, each running
3 conversations of 6 turns, built on 4 shared "application" system prompts, with think time between turns.
Every request streams. Medians of 3 runs ([full report](results/m2_multiturn_mock.md),
[raw data](results/m2_multiturn_mock.json)):

| Policy | TTFT p50 | TTFT p99 | Prompt-cache hit rate | Throughput |
|---|---|---|---|---|
| round_robin | 488 ms | 1561 ms | 61.6% | 25.4 req/s |
| least_inflight | 507 ms | 1179 ms | 61.3% | 25.6 req/s |
| p2c (power of two choices) | 545 ms | 1366 ms | 61.2% | 25.2 req/s |
| **cache_aware** | **122 ms** | **446 ms** | **83.7%** | **37.6 req/s** |

**Cache-aware routing cut median TTFT by 75% and p99 by 71% versus round-robin.** The load-only policies
cannot help, because every replica they pick has to re-prefill the conversation.

**Setup and caveats.** The replicas are [`tools/mock_upstream.py`](tools/mock_upstream.py), a simulated model
server with a real LRU prefix cache over chained block hashes (1,000 blocks × 64 chars per replica).
Prefill costs 62.5 µs per *uncached* character (~4k tokens/s) and runs one request at a time, as on a
compute-bound GPU. Decode is 30 ms/token. The effect size depends on these parameters, especially cache size
versus working set and the prefill/decode ratio. Cache-aware p99 varied between runs (439–1115 ms). The same
harness runs against real llama.cpp servers (below); real-model results will be added here once measured.

Reproduce:

```bash
python3 tools/bench_compare.py --name m2_multiturn_mock --repeats 3
# real llama.cpp replicas (restarted for every run so each policy starts cold)
python3 tools/bench_compare.py --name llamacpp --replicas 2 --model qwen \
  --upstream-cmd "llama-server -m qwen2.5-0.5b-instruct-q4_k_m.gguf --port {port} -c 16384 -np 4 -t 2"
```

## Features

**Routing** (`--policy`)
- `cache_aware`: a block-level **radix tree** of prompt prefixes per replica, keyed by chained block hashes
  (the reuse rule KV caches actually follow). LRU-leaf eviction bounds memory per replica. The decision rule and
  defaults follow SGLang's router: follow the longest cached prefix while load is balanced, send new prefixes to
  the emptiest cache, and switch to least-loaded when the pool is imbalanced.
- `least_inflight`, `p2c` (power of two choices) and `round_robin` as baselines
- Every response says why it was routed where it was: `X-PrefixGate-Route: cache_hit|cache_miss|imbalanced|no_prompt`, `X-PrefixGate-Match: 0.917`

**Proxy core**
- Single-threaded, **edge-triggered epoll** event loop with non-blocking sockets throughout
- **Byte-for-byte SSE streaming**, **backpressure** (stops reading the model when a client is slow) and
  **cancellation** (a client disconnect closes the upstream so the model frees the slot)
- **Client keep-alive and pipelining.** Responses are re-framed as chunked when the upstream body is
  close-delimited, and a connection is only reused when the body is provably complete.
- Incremental HTTP/1.1 parser with size limits and request-smuggling guards; hop-by-hop header handling
- Timeouts (connect, upstream idle, request read, keep-alive idle), `X-Request-Id`, `X-Forwarded-For`
- `/healthz`, and `/metrics` with per-upstream in-flight, requests and failures, plus routing-decision counters

**Quality**
- 37 unit tests, including a randomised test that checks the radix tree's invariants after each of 4,000
  random inserts, evictions and resets
- 20 end-to-end tests against real processes: streaming timing, cancellation, connection resets, keep-alive
  and pipelining, chunked and close-delimited upstreams, HTTP/1.0 clients, cache-aware stickiness vs round-robin,
  200 concurrent streams
- CI on every push: gcc, clang, and gcc with AddressSanitizer + UBSan + LeakSanitizer. The tests require a
  clean, leak-free gateway shutdown.

## Quick start

```bash
cmake -S . -B build -G Ninja && cmake --build build
python3 tools/mock_upstream.py --port 9001 --prefill-us-per-char 60 &
python3 tools/mock_upstream.py --port 9002 --prefill-us-per-char 60 &
./build/prefixgate --listen 127.0.0.1:8080 --upstream 127.0.0.1:9001 --upstream 127.0.0.1:9002 --policy cache_aware

curl -N localhost:8080/v1/chat/completions -H 'Content-Type: application/json' \
  -d '{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}'
curl localhost:8080/metrics
```

`./build/prefixgate --help` lists every option (cache block size, capacity, thresholds, timeouts).

Tests:

```bash
cd build && ctest --output-on-failure
cmake -S . -B build-asan -G Ninja -DPG_SANITIZE=ON -DCMAKE_BUILD_TYPE=Debug && cmake --build build-asan
cd build-asan && ctest --output-on-failure
```

## Roadmap

- [x] **M1: streaming proxy core.** epoll event loop, HTTP/1.1, SSE relay, backpressure, cancellation, tests + sanitizers + CI
- [x] **M2: cache-aware routing.** Radix-tree prefix index, cache-aware/p2c policies, client keep-alive and pipelining, prefix-caching mock, multi-turn benchmark harness
- [ ] **M3: reliability.** Idempotency keys (safe retries before the first byte), per-tenant token-bucket and concurrency limits, active health checks, CRC-checked write-ahead log feeding a double-entry token ledger, `kill -9` fault-injection tests
- [ ] **M4: real-model benchmarks and overhead.** llama.cpp replicas, upstream connection pooling, gateway overhead vs LiteLLM at fixed upstream latency, write-up

[docs/DESIGN.md](docs/DESIGN.md) explains the architecture and the reasoning behind each choice.

## Prior art

PrefixGate's cache-aware rule follows [SGLang's router](https://docs.sglang.ai/advanced_features/router.html).
Block-hash prefix indexing follows vLLM's automatic prefix caching and
[llm-d's KV-cache-aware routing](https://llm-d.ai/docs/dev/guides/precise-prefix-cache-routing). PrefixGate is
a from-scratch C++ implementation, built to be small enough to read in an afternoon.

## License

MIT. Vendors [nlohmann/json](https://github.com/nlohmann/json) 3.11.3 (MIT) in `third_party/`.
