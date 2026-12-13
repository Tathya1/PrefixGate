# Milestone 3 plan: reliability layer

Working checklist. Each item is committed and pushed separately, with tests and CI green, before the next
one starts. A new session resumes from the first unchecked item.

The behaviour follows what production payment and LLM APIs do: Stripe's idempotency keys and rate
limiters, OpenAI's 429 / `Retry-After` conventions, and Envoy's health checking and outlier detection.

## Steps

- [x] **1. Tenants and admission control** (`src/limits.{hpp,cpp}`)
  - Tenant identified by `Authorization: Bearer <key>`. Unknown keys get the `default` tenant, or 401 if
    `require_api_key` is set.
  - Config file `--tenants tenants.json` (format in `docs/tenants.example.json`)
  - Per tenant: request-rate token bucket (`rps`, `burst`), concurrency limit (`max_concurrent`),
    LLM-token budget per minute (`tokens_per_minute`)
  - Token budget is **reserve then settle**, like card authorisation and capture. At admission, reserve
    `prompt_estimate + max_tokens`; when the response ends, settle with the actual usage reported
    by the upstream (`usage` in the JSON body or the final SSE chunk), and release the difference.
  - Rejections: 429 with `Retry-After` and an OpenAI-style error body. Counters in `/metrics`.
- [x] **2. Health checking and outlier ejection**
  - Active: periodic non-blocking `GET /health` per upstream. `unhealthy_threshold` failures mark an upstream
    down and `healthy_threshold` successes bring it back.
  - Passive: consecutive connect failures eject an upstream for an exponentially growing period.
  - Going down clears its entries in the prefix index (`Policy::upstream_reset`).
- [x] **3. Retries before the first byte**
  - Connect failures are always retried on another upstream (the request never left the gateway).
  - Failures after the request was sent are retried only when the request carries an `Idempotency-Key`.
  - Bounded attempts, never the same upstream twice, never after a byte reached the client.
- [x] **4. Idempotency keys** (Stripe semantics, scoped per tenant)
  - First request with a key runs. A concurrent duplicate gets 409. A completed key replays the stored
    response with `Idempotent-Replayed: true`. The same key with a different body gets 422. Keys expire
    after a TTL; stored responses are capped in size.
- [x] **5. Write-ahead log and double-entry token ledger** (`src/wal.{hpp,cpp}`, `src/ledger.{hpp,cpp}`)
  - Append-only log: `[u32 len][u32 crc32c][u8 type][payload]`. Group commit: one `fdatasync` per event-loop
    batch, and responses that depend on durability are released only after it.
  - Ledger: every movement is a transaction whose postings sum to zero (tenant usage ↔ upstream
    capacity). Balances are derived from the log, never stored.
  - Recovery: replay on start, stop at the first bad CRC or torn tail, and truncate there.
    Idempotency results are persisted too, so a replay after a crash is never billed twice.
  - `GET /v1/usage` (tenant's own balance) and `ledger_imbalance` in `/metrics` (must be 0)
- [x] **6. Fault-injection tests**
  - `kill -9` the gateway under load, restart, and check: ledger balances to zero, no request billed twice,
    idempotent retries after the crash replay instead of re-running. Torn-tail and bit-flip WAL recovery.
- [x] **7. Docs**: DESIGN sections, README, results

## Status log

- 2026-12-12: plan written.
- 2026-12-12: step 1 done. `limits.{hpp,cpp}` (token buckets, tenants, reserve/settle), `usage.{hpp,cpp}`
  (incremental chunked + SSE usage sniffer), request body parsed once (`analyze_request`), gateway injects
  `stream_options.include_usage` when metering. Unit: 54 tests. Integration: 28 tests (8 new in
  `test_limits.py`). Mock gained `--stop-after`.
- 2026-12-13: step 2 done. `health.{hpp,cpp}` (pure state machine: probe thresholds, ejection with capped
  exponential backoff), non-blocking probes in the event loop (`Kind::kProbe`, same stale-handle rule),
  passive signals from connect/read failures and 502/503/504, going DOWN clears the prefix index. Mock
  gained `--unhealthy-file` and ignores /health in its request stats. Unit: 60. Integration: 33.
- 2026-12-13: step 3 done. `--max-attempts` (default 2). Connect failures/timeouts always retried; failures
  after the request was sent (drop, read error, 502/503/504 response) only with `Idempotency-Key` or
  GET/HEAD/OPTIONS. Retries exclude tried upstreams by giving the policy a view where they are unavailable.
  Body is kept until the request ends. `X-PrefixGate-Attempts` header, `retries` metric. Mock gained
  `--fail-status` and `--drop`; harness gained `per_upstream_args`. Integration: 40.
- 2026-12-13: step 4 done. Gateway checks `Idempotency-Key` before admission (replays are free), holds the
  key while the request runs, captures the decoded response (`ChunkedDecoder`), stores it only if the body
  was provably complete and status < 500, and releases the key on failure, cancellation or rejection.
  Options `--idempotency-ttl-s/-max-keys/-max-body`. Unit: 70. Integration: 49 (9 new).
- 2026-12-13: `wal.{hpp,cpp}` and `ledger.{hpp,cpp}` added as standalone modules with unit tests. A CI run
  then exposed a real race in step 4: a client could see the end of an idempotent response before the
  gateway had stored the result, and retry into a 409. Fixed with `hold_tail` (the last byte of the
  response is withheld until the result is recorded and the tenant settled).
- 2026-12-13: steps 5 and 6 done.
  - Each finished request is one `kCommit` record (ledger txn + idempotent result together, so a torn write
    can never keep one without the other). Settlement posts `tenant:<name> -N / upstream:<name> +N`.
  - Group commit: `commit_wal()` runs once per event-loop batch (one `fdatasync`), then releases the
    responses whose last byte was waiting for it (`wal_wait`). A failed write or fsync stops the gateway
    (fail-stop; a retried fsync can falsely report success).
  - Recovery replays commits, snapshots and idempotency records; idempotency expiry is now wall-clock time.
    A checksummed but undecodable record refuses startup instead of guessing about billing data.
  - Compaction past `--wal-compact-bytes`: one snapshot txn plus live idempotency results, written with
    `Wal::rewrite` (temp file, fsync, rename, dir fsync).
  - `GET /v1/usage`, and `ledger` / `wal` sections in `/metrics`. Flags `--wal`, `--wal-no-fsync`,
    `--wal-compact-bytes`, and `--debug-wal-delay-ms` (fault injection).
  - `test_durability.py` (9 tests): SIGKILL under load with 12 concurrent clients, then every key is
    retried; asserts byte-identical replay of everything delivered before the crash and exactly
    `n_keys x per-request` tokens billed. Also torn tail, bit flip, compaction, foreign file.
  - Both crash tests were checked against a negative control (gateway built without the durability wait):
    the load test failed 4/5 runs and the restart test 5/5; the real build passed 15/15 full-suite runs and 20/20 stress
    runs. Unit: 82. Integration: 58.
- 2026-12-13: step 7 done. DESIGN §9-13 (limits, health, retries, idempotency, WAL and ledger) and
  limitations; README rewritten for M3. Milestone 3 complete.
- 2026-12-13 (M4 start): real llama.cpp benchmark on CPU with a random-weight GGUF (`tools/random_gguf.py`;
  the VM cannot download trained weights, Hugging Face Jobs needs a paid account). Default cache_aware lost
  to p2c; `--balance-abs 4` (replica slot count) won on p50/mean/p99. Overhead benchmark vs LiteLLM
  (`tools/overhead_bench.py`, mock `--concurrent`): PrefixGate < 1 ms p50 overhead, LiteLLM +23 ms at c=1.
- 2026-12-13 (M4): GPU benchmark on IIIT Hyderabad's Ada cluster (`bench/ada/`). 4 llama-server replicas
  (b13235, CUDA) share one RTX 2080 Ti, serving Qwen2.5-1.5B-Instruct Q4_K_M; 32 users. cache_aware with
  the defaults: p50 -18% and +18% throughput vs round_robin, cache hit 59% -> 81%. p99 unchanged (~1.4 s
  for all policies). `--balance-abs 8` (= -np, not swept) was slightly worse than the defaults. The first
  Ada build exposed a GCC 11 false `-Wmaybe-uninitialized` under `-Werror` (fixed in 57ea4dd).
