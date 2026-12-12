# PrefixGate

**An inference-aware gateway for LLM serving, in C++20.**

PrefixGate sits in front of a pool of OpenAI-compatible model servers (llama.cpp, vLLM, SGLang) and decides
which replica should serve each request. Its end goal is to route requests that share a prompt prefix to the
replica that already holds that prefix in its KV cache, cutting time-to-first-token. It also enforces the guarantees a
production API needs: per-tenant token budgets, idempotent retries and a crash-safe usage ledger.

> Status: **Milestone 1 of 4 complete**: a streaming reverse proxy with pluggable routing, tested end to end.
> Benchmarks will be published here as each milestone lands. No numbers are claimed before they are measured.

## Why

Chat and agent workloads resend the same long prefix (system prompt, tools, conversation so far) on every turn.
A model server that already holds that prefix in its KV cache can skip most of the prefill and answer faster.
Round-robin load balancing scatters a conversation's turns across replicas, so each turn re-computes the prefix
from scratch. Routing on the prefix keeps those turns on a warm replica.

## What works today (M1)

- Single-threaded, **edge-triggered epoll** event loop with non-blocking sockets throughout
- Incremental HTTP/1.1 request parser with limits (header size, body size), request-smuggling guards
  (conflicting `Content-Length`, chunked request bodies rejected), and hop-by-hop header stripping
- **Byte-for-byte streaming relay**, so Server-Sent-Event tokens reach the client the moment the model emits them
- **Backpressure**: if a client reads slowly, PrefixGate stops reading the upstream instead of buffering without bound
- **Cancellation propagation**: when the client disconnects ("stop generating"), the upstream connection is closed
  so the model server can free the slot
- Pluggable routing `Policy` interface with `round_robin` and `least_inflight` policies
- Connect / idle / request-read timeouts, `X-Request-Id` propagation, `X-Forwarded-For`
- `/healthz` and `/metrics` (per-upstream in-flight, requests, failures; client cancellations)
- Tests: unit tests for the parser and policies, end-to-end tests against a mock OpenAI server
  (streaming timing, cancellation, 2 MiB bodies, 200 concurrent streams, dead upstreams), all also run under
  AddressSanitizer + UBSan with leak checking

## Quick start

```bash
cmake -S . -B build -G Ninja && cmake --build build
# two fake model servers (no GPU needed)
python3 tools/mock_upstream.py --port 9001 &
python3 tools/mock_upstream.py --port 9002 &
./build/prefixgate --listen 127.0.0.1:8080 --upstream 127.0.0.1:9001 --upstream 127.0.0.1:9002 --policy least_inflight

curl -N localhost:8080/v1/chat/completions -H 'Content-Type: application/json' \
  -d '{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}'
curl localhost:8080/metrics
```

Run the tests:

```bash
cd build && ctest --output-on-failure
# with sanitizers
cmake -S . -B build-asan -G Ninja -DPG_SANITIZE=ON -DCMAKE_BUILD_TYPE=Debug && cmake --build build-asan
cd build-asan && ctest --output-on-failure
```

## Roadmap

- [x] **M1: streaming proxy core.** epoll event loop, HTTP/1.1, SSE relay, backpressure, cancellation, round-robin and least-in-flight routing, tests + sanitizers + CI
- [ ] **M2: prefix-aware routing.** Radix tree over prompt prefixes per replica, power-of-two-choices fallback under load, client keep-alive, llama.cpp replicas, TTFT and KV-cache-hit benchmarks vs round-robin on multi-turn chat traces
- [ ] **M3: reliability.** Idempotency keys (safe retries before first byte), per-tenant token-bucket and concurrency limits, CRC-checked write-ahead log feeding a double-entry token ledger, `kill -9` fault-injection tests
- [ ] **M4: benchmarks and write-up.** Gateway overhead vs LiteLLM on a fixed-latency mock upstream, p50/p99 TTFT, results and design trade-offs

See [docs/DESIGN.md](docs/DESIGN.md) for the architecture and the reasoning behind each choice.

## License

MIT
