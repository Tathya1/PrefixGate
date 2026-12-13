# Milestone 3 plan: reliability layer

Working checklist. Each item is committed and pushed separately, with tests and CI green, before the next
one starts. A new session resumes from the first unchecked item.

The behaviour follows what production payment and LLM APIs do: Stripe's idempotency keys and rate
limiters, OpenAI's 429 / `Retry-After` conventions, and Envoy's health checking and outlier detection.

## Steps

- [x] **1. Tenants and admission control** (`src/limits.{hpp,cpp}`)
  - Tenant identified by `Authorization: Bearer <key>`. Unknown keys get the `default` tenant, or 401 if
    `require_known_keys` is set.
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
- [ ] **5. Write-ahead log and double-entry token ledger** (`src/wal.{hpp,cpp}`, `src/ledger.{hpp,cpp}`)
  - Append-only log: `[u32 len][u32 crc32c][u8 type][payload]`. Group commit: one `fdatasync` per event-loop
    batch, and responses that depend on durability are released only after it.
  - Ledger: every movement is a transaction whose postings sum to zero (tenant usage ↔ upstream
    capacity). Balances are derived from the log, never stored.
  - Recovery: replay on start, stop at the first bad CRC or torn tail, and truncate there.
    Idempotency results are persisted too, so a replay after a crash is never billed twice.
  - `GET /v1/usage` (tenant's own balance) and `ledger_imbalance` in `/metrics` (must be 0)
- [ ] **6. Fault-injection tests**
  - `kill -9` the gateway under load, restart, and check: ledger balances to zero, no request billed twice,
    idempotent retries after the crash replay instead of re-running. Torn-tail and bit-flip WAL recovery.
- [ ] **7. Docs**: DESIGN sections, README, results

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
  NEXT: step 5 (WAL + ledger). Idempotency completions and settlements are the records to persist.
