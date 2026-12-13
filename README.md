# PrefixGate

**An inference-aware gateway for LLM serving, in C++20.**

PrefixGate sits in front of a pool of OpenAI-compatible model servers (llama.cpp, vLLM, SGLang). It routes
requests that share a prompt prefix to the replica that most likely already holds that prefix in its KV
cache, which cuts time-to-first-token, and falls back to load balancing when following the cache would
overload a replica. Around that it does what a production API front door has to: per-tenant rate and token
limits, health checks and outlier ejection, safe retries, Stripe-style idempotency keys, and a crash-safe
double-entry ledger of token usage backed by a checksummed write-ahead log.

> Status: **Milestones 1–3 complete** (proxy core, cache-aware routing, reliability layer), plus benchmarks
> against real llama.cpp servers (on a GPU with a trained model, and on CPU) and of the gateway's own overhead. All numbers below are measured; read
> each setup line before quoting them.

## Why

Chat and agent workloads resend the whole conversation (system prompt, tools, history) every turn. A model
server that already holds that prefix in its KV cache skips most of the prefill and answers sooner. Round-robin
scatters a conversation's turns across replicas, so most turns re-compute the prefix from scratch.

## Benchmarks

### Real llama.cpp replicas on a GPU (trained model)

Four real `llama-server` replicas **sharing one NVIDIA RTX 2080 Ti** (11 GB) on IIIT Hyderabad's Ada cluster.
llama.cpp `b13235` (commit `6790357`) built from source with CUDA 12.6. The model is Qwen2.5-1.5B-Instruct
with trained weights, as a Q4_K_M GGUF. Each replica ran with `-ngl 99 -c 32768 -np 8` (8 slots of 4096
tokens) and was restarted before every run. Workload: 32 concurrent users, 3 conversations × 6 turns each,
4 shared system prompts, streaming. Medians of 3 runs; each run sent 576 requests, with 0 errors
([report](results/m4_llamacpp_gpu.md), [raw data](results/m4_llamacpp_gpu.json),
[setup record](results/m4_llamacpp_gpu_env.txt), [Slurm scripts](bench/ada/)):

| Policy | TTFT p50 | TTFT p90 | TTFT p99 | Mean TTFT | Prompt-cache hit (llama.cpp `cache_n`) | Throughput |
|---|---|---|---|---|---|---|
| round_robin | 344 ms | 720 ms | 1414 ms | 415 ms | 58.7% | 18.45 req/s |
| least_inflight | 508 ms | 1002 ms | 1462 ms | 566 ms | 63.6% | 18.45 req/s |
| p2c | 449 ms | 984 ms | 1436 ms | 529 ms | 62.2% | 17.18 req/s |
| **cache_aware (SGLang defaults)** | **281 ms** | **576 ms** | 1413 ms | **348 ms** | **81.3%** | **21.86 req/s** |
| cache_aware, `--balance-abs 8` | 309 ms | 590 ms | 1393 ms | 366 ms | 80.3% | 21.84 req/s |

What this shows, including what did not work:

- **Cache-aware routing with SGLang's defaults was the best policy at the median.** Versus round-robin: p50
  −18%, p90 −20%, mean −16%, and +18% throughput. The prompt-cache hit rate went from 59% to 81%.
- **It did not improve the tail.** p99 was about 1.4 s under every policy, and the per-run p99 ranges
  overlap. One likely cause is the start of each run, when all 32 users send an uncached first request to
  four replicas on one GPU at the same moment. That is unverified: the load generator does not record
  per-request timestamps.
- **Setting `--balance-abs` to the slot count, which fixed cache-aware routing on CPU (below), did not help
  here.** `--balance-abs 8` was chosen from `-np 8`, not swept. It sent 27–34 requests per run to the
  least-loaded replica instead of the cached one, and came out slightly slower than the defaults at p50
  (309 vs 281 ms) and mean (366 vs 348 ms). Its p99 is within run-to-run variance. With the defaults
  (`balance_abs 32`), the imbalance rule never fired in these runs.
- least_inflight and p2c were slower than round-robin at p50 (508 and 449 ms vs 344 ms), despite slightly
  higher cache-hit rates. I have not investigated why. One possible factor: the replicas share one GPU,
  so spreading requests evenly across replicas does not spread GPU work.

**Caveats:** the four replicas share one GPU's compute and memory bandwidth, so they are not four
independent servers. The gateway, replicas and load generator all ran on one node (16 cores allocated).
The gateway's prefix index used its default capacity, not one sized to the replicas' KV cache.
Each run took under 35 s, and the whole job used about 0.3 GPU-hours.

### Real llama.cpp replicas on CPU (random-weight model)

Two real `llama-server` replicas (llama.cpp built from source, CPU, one thread each), restarted before every
run so each policy starts with cold caches; 8 concurrent users, 2 conversations × 4 turns, 4 shared system
prompts, streaming. Medians of 3 runs ([report](results/m4_llamacpp_cpu.md),
[raw data](results/m4_llamacpp_cpu.json)):

| Policy | TTFT p50 | TTFT p99 | Mean TTFT | Prompt-cache hit (llama.cpp `cache_n`) | Throughput |
|---|---|---|---|---|---|
| round_robin | 1786 ms | 7670 ms | 2635 ms | 61.7% | 1.55 req/s |
| least_inflight | 2091 ms | 6346 ms | 2618 ms | 68.5% | 1.84 req/s |
| p2c | 1884 ms | 5418 ms | 2089 ms | 69.5% | 2.21 req/s |
| cache_aware (SGLang defaults) | 1980 ms | 7171 ms | 2610 ms | 71.9% | 1.59 req/s |
| **cache_aware, `--balance-abs 4`** | **1424 ms** | **5150 ms** | **1796 ms** | **72.3%** | **2.25 req/s** |

What this shows, including what did not work:

- **With SGLang's default thresholds, cache-aware routing did not help here.** The defaults
  (`balance_abs 32`) are sized for GPU servers that batch dozens of requests; these CPU replicas have 4
  slots each, so the pool was overloaded long before the gateway considered it imbalanced. Following cache
  affinity piled conversations onto one replica, and queueing cost more than the cache saved.
- **Setting the imbalance threshold to the replica's slot count (4)** made cache-aware the best policy on
  every latency metric: versus round-robin, p50 −20%, p99 −33%, mean −32%, and +45% throughput. This
  threshold was chosen *after* seeing the default result (from the slot count, not by sweeping), and
  versus p2c its p99 lead is within run-to-run variance (p99 ranges overlap).
- The cache-hit gap is smaller than in simulation (62% → 72%) because llama.cpp keeps a host-memory prompt
  cache shared by a replica's slots, and with only two replicas round-robin already lands on the right one
  half the time. The benefit should grow with replica count.

**Caveat:** the model is a 125M-parameter llama-architecture GGUF with *randomly initialised weights* and the
real LLaMA tokenizer ([`tools/random_gguf.py`](tools/random_gguf.py)), because the benchmark VM could not
download trained weights. The text it generates is noise; tokenization, prefill and decode cost, slot
scheduling and llama.cpp's prompt-cache behaviour are real. All processes shared 2 vCPUs. The GPU run above
uses a trained model.

### Simulated replicas (larger pool)

Same workload generator against 4 simulated replicas, 32 concurrent users, 3 conversations × 6 turns each,
4 shared system prompts. Medians of 3 runs ([report](results/m2_multiturn_mock.md),
[raw data](results/m2_multiturn_mock.json)):

| Policy | TTFT p50 | TTFT p99 | Prompt-cache hit rate | Throughput |
|---|---|---|---|---|
| round_robin | 488 ms | 1561 ms | 61.6% | 25.4 req/s |
| least_inflight | 507 ms | 1179 ms | 61.3% | 25.6 req/s |
| p2c (power of two choices) | 545 ms | 1366 ms | 61.2% | 25.2 req/s |
| **cache_aware** | **122 ms** | **446 ms** | **83.7%** | **37.6 req/s** |

The replicas are [`tools/mock_upstream.py`](tools/mock_upstream.py): a simulated model server with a real LRU
prefix cache over chained block hashes (1,000 blocks × 64 chars per replica), prefill at 62.5 µs per
*uncached* character, one prefill at a time, 30 ms per decoded token. The effect size depends on these
parameters, especially cache size versus working set. Cache-aware p99 varied between runs (439–1115 ms).

### Gateway overhead

What the proxy itself costs, against an upstream that answers every request after a fixed 20 ms
([`tools/overhead_bench.py`](tools/overhead_bench.py), [report](results/m4_overhead.md)). 10 s per cell,
keep-alive clients, all on one 2-vCPU VM:

| Concurrency | Direct p50 / p99 | PrefixGate | PrefixGate + tenants, metering, WAL fsync | LiteLLM proxy 1.113 |
|---|---|---|---|---|
| 1 | 21.1 / 22.8 ms | +0.03 / +1.6 ms | +0.30 / +1.9 ms | +23.4 / +50.4 ms |
| 4 | 22.1 / 25.1 ms | −0.5 / −0.7 ms | −0.2 / +0.5 ms | +59.8 / +89.9 ms |
| 16 | 21.8 / 26.4 ms (722 req/s) | −0.1 / −0.6 ms (729 req/s) | +0.5 / −0.2 ms (709 req/s) | +175.9 / +254.1 ms (77 req/s) |

Cells are p50 / p99 overhead versus direct; negative values are run-to-run noise. PrefixGate adds well under a
millisecond at the median at every concurrency, including with tenant metering and the WAL's `fdatasync`
group commit. LiteLLM was run with its defaults and one worker (`--num_workers 1`); it does much
more per request (provider translation, callbacks), and more workers would raise its throughput. The
comparison shows the cost of a Python proxy hop next to a C++ event loop, not a verdict on LiteLLM.

Reproduce:

```bash
python3 tools/bench_compare.py --name m2_multiturn_mock --repeats 3            # simulated
python3 tools/bench_compare.py --name llamacpp --replicas 2 --model any \
  --upstream-cmd "llama-server -m model.gguf --port {port} -c 16384 -np 4 -t 1"   # real llama.cpp (CPU)
sbatch bench/ada/bench.sbatch    # real llama.cpp on 1 GPU (Slurm; see bench/ada/README.md for setup)
python3 tools/overhead_bench.py --name overhead                                 # gateway cost
```

## Features

**Routing** (`--policy`)
- `cache_aware`: a block-level **radix tree** of prompt prefixes per replica, keyed by chained block hashes
  (the reuse rule KV caches actually follow). LRU-leaf eviction bounds memory per replica. The decision rule and
  defaults follow SGLang's router: follow the longest cached prefix while load is balanced, send new prefixes to
  the emptiest cache, and switch to least-loaded when the pool is imbalanced.
- `least_inflight`, `p2c` (power of two choices) and `round_robin` as baselines
- Every response says why it was routed where it was: `X-PrefixGate-Route: cache_hit|cache_miss|imbalanced|no_prompt`, `X-PrefixGate-Match: 0.917`

**Reliability**
- **Tenants and admission control** (`--tenants`): per-API-key concurrency limit, request-rate token bucket,
  and an LLM-token budget per minute that is **reserved at admission and settled with the usage the model
  reports** (streams are metered by parsing the SSE usage chunk, which the gateway requests if the client
  did not). Rejections are OpenAI-style 429s with `Retry-After`.
- **Health:** active `/health` probes inside the event loop, plus passive outlier ejection with exponential
  backoff. A replica that goes down has its prefix-index entries dropped.
- **Retries** before the first byte only, never on the same replica twice, and after the request may have
  reached a replica only if the request is idempotent, so a generation is never run and billed twice.
- **Idempotency keys** with Stripe's semantics, scoped per tenant: 409 while in flight, 422 on reuse with a
  different body, byte-exact replay (streams included) with `Idempotent-Replayed: true`.
- **Write-ahead log + double-entry ledger** (`--wal`): each finished request is one CRC-32C-checked record
  holding its ledger transaction (`tenant -N / upstream +N`, so the books always sum to zero) and its
  idempotent result. Group commit: one `fdatasync` per event-loop batch, and a response's last byte is only
  released once its record is on disk. Recovery truncates torn or corrupt tails; compaction snapshots the
  balances. `GET /v1/usage` reports a tenant's own usage.

**Proxy core**
- Single-threaded, **edge-triggered epoll** event loop with non-blocking sockets throughout
- **Byte-for-byte SSE streaming**, **backpressure** (stops reading the model when a client is slow) and
  **cancellation** (a client disconnect closes the upstream so the model frees the slot)
- **Client keep-alive and pipelining.** Responses are re-framed as chunked when the upstream body is
  close-delimited, and a connection is only reused when the body is provably complete.
- Incremental HTTP/1.1 parser with size limits and request-smuggling guards; hop-by-hop header handling
- Timeouts (connect, upstream idle, request read, keep-alive idle), `X-Request-Id`, `X-Forwarded-For`
- `/healthz`, and `/metrics` (JSON) with per-upstream health and load, routing decisions, tenant limits,
  idempotency, ledger balance and WAL counters

**Testing**
- 82 unit tests, including a randomised test that checks the radix tree's invariants after each of 4,000
  random operations, the token-bucket arithmetic, the health state machine, and WAL recovery from torn and
  bit-flipped logs
- 58 end-to-end tests against real processes: streaming, cancellation, keep-alive and pipelining, rate limits,
  replica failures and retries, idempotency races, and **crash tests**: the gateway is `SIGKILL`ed under load
  with 12 concurrent clients, restarted, and every key retried; the test asserts that every response a client
  received replays byte for byte and that every request is billed exactly once. The crash tests were checked
  against a build with the durability wait removed, and they catch it.
- CI on every push: gcc, clang, and gcc with AddressSanitizer + UBSan + LeakSanitizer. The tests require a
  clean, leak-free gateway shutdown.

## Quick start

```bash
cmake -S . -B build -G Ninja && cmake --build build
python3 tools/mock_upstream.py --port 9001 --prefill-us-per-char 60 &
python3 tools/mock_upstream.py --port 9002 --prefill-us-per-char 60 &
./build/prefixgate --listen 127.0.0.1:8080 --upstream 127.0.0.1:9001 --upstream 127.0.0.1:9002 \
  --policy cache_aware --tenants docs/tenants.example.json --wal /tmp/prefixgate.wal

curl -N localhost:8080/v1/chat/completions -H 'Authorization: Bearer sk-acme-123' \
  -H 'Idempotency-Key: demo-1' -H 'Content-Type: application/json' \
  -d '{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}'
curl localhost:8080/v1/usage -H 'Authorization: Bearer sk-acme-123'
curl localhost:8080/metrics
```

`./build/prefixgate --help` lists every option.

Tests:

```bash
cd build && ctest --output-on-failure
cmake -S . -B build-asan -G Ninja -DPG_SANITIZE=ON -DCMAKE_BUILD_TYPE=Debug && cmake --build build-asan
cd build-asan && ctest --output-on-failure
```

## Layout

| Path | What |
|---|---|
| `src/gateway.*` | event loop, sessions, request lifecycle, retries, idempotency and WAL wiring |
| `src/http.*`, `src/chunked.*` | HTTP/1.1 parser and chunked decoder |
| `src/router.*`, `src/prefix_index.*`, `src/prompt.*` | policies, radix-tree prefix index, prompt extraction |
| `src/limits.*`, `src/usage.*` | tenants, token buckets, reserve/settle, usage sniffing |
| `src/health.*` | probe thresholds and outlier ejection (pure state machine) |
| `src/idempotency.*`, `src/wal.*`, `src/ledger.*` | idempotency store, write-ahead log, double-entry ledger |
| `tools/` | mock model server, load generators, benchmark drivers, random-weight GGUF writer |
| `bench/ada/` | Slurm scripts for the GPU benchmark on IIIT Hyderabad's Ada cluster |
| `docs/DESIGN.md` | how each part works and why it was built that way |

## Roadmap

- [x] **M1: streaming proxy core.** epoll event loop, HTTP/1.1, SSE relay, backpressure, cancellation, tests + sanitizers + CI
- [x] **M2: cache-aware routing.** Radix-tree prefix index, cache-aware/p2c policies, client keep-alive and pipelining, prefix-caching mock, multi-turn benchmark harness
- [x] **M3: reliability.** Tenant limits with reserve/settle token budgets, health checks and ejection, safe retries, idempotency keys, CRC-checked WAL feeding a double-entry ledger, `kill -9` fault-injection tests
- [ ] **M4: performance.** Done: real llama.cpp benchmarks (1 GPU with a trained model; CPU), overhead
  benchmark vs LiteLLM. Next: replicas on separate GPUs, upstream connection pooling, `SO_REUSEPORT` multi-core

[docs/DESIGN.md](docs/DESIGN.md) explains the architecture and the reasoning behind each choice, including
known limitations.

## Prior art

PrefixGate's cache-aware rule follows [SGLang's router](https://docs.sglang.ai/advanced_features/router.html).
Block-hash prefix indexing follows vLLM's automatic prefix caching and
[llm-d's KV-cache-aware routing](https://llm-d.ai/docs/dev/guides/precise-prefix-cache-routing). Idempotency
keys follow [Stripe's design](https://stripe.com/blog/idempotency). PrefixGate is a from-scratch C++
implementation, built to be small enough to read in an afternoon.

## License

MIT. Vendors [nlohmann/json](https://github.com/nlohmann/json) 3.11.3 (MIT) in `third_party/`.
