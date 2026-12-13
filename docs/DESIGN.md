# PrefixGate design notes

These notes explain what each part does and why it was built that way. They are the questions an interviewer
is likely to ask about the project.

## 1. Request lifecycle

```
client ──TCP──▶ [accept] ─▶ READ_REQUEST ─parse─▶ route (Policy) ─▶ CONNECTING ─▶ PROXYING ─▶ done
                   ▲              │                                                   │          │
                   │              └─ local endpoints (/healthz, /metrics)             │          │
                   └──────────────── keep-alive: next (possibly pipelined) request ◀──┴──────────┘
```

One `Session` owns the client socket for its whole life and one upstream socket per request. Per
request it moves through four phases:

| Phase | Waiting for | Leaves when |
|---|---|---|
| `kReadRequest` | the full request (headers + `Content-Length` body) | parsed → route, or error → local 4xx |
| `kConnecting` | non-blocking `connect()` to finish (`EPOLLOUT`, then `SO_ERROR`) | connected → send request; error/timeout → 502/504 |
| `kProxying` | upstream bytes; client write space | upstream EOF and client buffer drained → next request or close (§8) |
| `kResponding` | a local response to flush | flushed → next request or close |

## 2. Why a single-threaded, edge-triggered epoll loop

- An LLM gateway is **I/O-bound**. The expensive work happens on the GPU servers; the gateway mostly waits on
  sockets. One thread with epoll holds tens of thousands of idle streaming connections without a thread per request.
- **Edge-triggered** (`EPOLLET`) means one wake-up per readiness change instead of one per `epoll_wait` while data
  is pending. The cost: every handler must drain the socket until `EAGAIN`, or it never hears about that data again.
  Every read/write loop in `gateway.cpp` follows that rule.
- Scaling beyond one core (planned): N independent loops with `SO_REUSEPORT`, so the kernel spreads
  connections. Shared state (prefix index, rate limits, ledger) then needs sharding or a single owner thread.

## 3. Memory safety in an event loop

`epoll_wait` returns a batch of events. Handling event 3 can close a session that event 7 still points to.
PrefixGate never frees a session inside a batch. `close_session` marks it `dead`, closes its fds, and moves it
to a **graveyard** freed after the batch. Handlers skip `dead` sessions. The sanitizer test runs (ASan + UBSan +
LeakSanitizer) exist to catch mistakes here.

## 4. Streaming and backpressure

- The upstream response head is parsed (to validate it and rewrite `Connection`). The **body is relayed
  unmodified**, so SSE token streams and chunked framing pass through with no added buffering.
  `Transfer-Encoding` is deliberately *not* stripped from responses: the bytes are still chunk-framed.
- If the client reads slower than the model writes, the pending client buffer grows. Above 1 MiB the gateway stops
  reading the upstream (`upstream_paused`). TCP flow control then pushes back on the model server, and reading
  resumes once the client drains. Memory per connection stays bounded.

## 5. Cancellation

A user pressing "stop generating" closes the client connection. PrefixGate sees `recv() == 0` / `EPOLLRDHUP` and
closes the upstream socket. llama.cpp and vLLM abort generation on disconnect, which frees a batch slot that would
otherwise keep generating tokens nobody reads. The test `test_client_cancel_frees_upstream` checks both ends.

## 6. HTTP parsing choices

- Hand-written, incremental, zero dependencies. It handles only what an OpenAI-style API needs.
- Smuggling guards: conflicting duplicate `Content-Length` → 400. `Transfer-Encoding` on requests → 501 (API clients
  send `Content-Length`; accepting chunked requests is where request-smuggling bugs usually start). Obsolete line folding → 400.
- Limits: 64 KiB of headers (431), 16 MiB of body (413).
- Hop-by-hop headers (RFC 9110 §7.6.1) are stripped on the way up. `Authorization`, `Content-Type` and
  other end-to-end headers are forwarded.

## 7. Routing policies

| Policy | Rule | Cost per decision |
|---|---|---|
| `round_robin` | next healthy upstream | O(1) |
| `least_inflight` | fewest open requests; ties rotate so idle replicas share load | O(n) |
| `p2c` | sample two healthy upstreams, take the less loaded (Mitzenmacher's power of two choices) | O(n) to list healthy, O(1) to choose |
| `cache_aware` | follow the KV cache while load is balanced; balance load when it is not | O(prompt blocks × n) |

### 7.1 Why prefix-aware routing helps

A model server keeps the attention state (KV cache) of recent prompts in fixed-size blocks. If a new
prompt starts with a cached prefix, the server skips that part of the prefill. Chat and agent traffic resend
the whole conversation every turn, so turn *k* is a prefix extension of turn *k-1*. Under round-robin, turn
*k* usually lands on a replica that never saw turn *k-1* and re-computes everything. The cost grows with
conversation length, and prefill is the dominant part of time-to-first-token.

### 7.2 The prefix index (`prefix_index.{hpp,cpp}`)

- The prompt text (§7.4) is cut into fixed-size blocks of `--block-chars` (default 64, about 16 tokens).
  Each block's key is a **chained hash**, `h_i = mix(h_{i-1} ^ fnv1a(block_i))`, so a key identifies the
  whole prefix up to that block. That is the reuse condition a real KV cache has: block *i* is only reusable if
  blocks *0..i-1* match. vLLM's prefix caching and llm-d's indexer key KV blocks the same way. A trailing
  partial block is ignored.
- The keys form a **radix tree** (one edge per block). Each node stores, per upstream, the logical time it was
  last routed a request covering that node.
- **Invariant:** if upstream *u* is present on a node, it is present on every ancestor. Inserts always
  cover a whole path and eviction only removes *u*'s leaves, so this holds. It makes the lookup a single walk:
  *u*'s cached prefix length is the depth of the deepest node on the request's path that has *u*. The walk
  stops at the first node nobody holds.
- **Bounded memory, LRU-leaf eviction:** each upstream may own at most `--cache-capacity-blocks` nodes
  (set this to roughly the replica's KV-cache size in blocks). When it is 10% over, the oldest *leaves* are
  removed, and a parent becomes a candidate once its last child is gone, until it is 10% under. Tails of old
  conversations go first and hot shared system prompts stay. The hysteresis means the O(nodes) leaf scan
  is paid once per ~20% of capacity of inserts, not on every request.
- `check_invariants()` re-derives every counter and the prefix-closure property. A randomised unit test
  runs 4,000 inserts, evictions and resets on a tiny capacity and checks the invariants after each one.

### 7.3 The cache-aware decision (`router.cpp`)

The rule follows SGLang's router (`--policy cache_aware`), with the same defaults:

1. **Imbalanced?** If `max_inflight - min_inflight > balance_abs` (32) **and** `max > balance_rel × min`
   (1.0001), ignore the cache and pick the least-loaded upstream. Following the cache onto a swamped replica
   would trade a cheap prefill for a long queue.
2. Otherwise find the upstream holding the **longest prefix** (ties go to the less loaded). If the
   matched fraction is at least `cache_threshold` (0.5), route there (`cache_hit`).
3. Otherwise no replica holds a useful prefix (`cache_miss`). Pick the least-loaded upstream, breaking ties by
   who holds the **least cached data**, so new conversations spread over the pool instead of piling onto
   one replica.
4. Insert the prompt's blocks for the chosen upstream: it is about to cache them.

The index is **approximate**: it is the gateway's belief, built from its own routing decisions. It does not know
about evictions inside the server, other gateways, or the model's tokenizer. Precise schemes subscribe to
the server's KV-cache events (llm-d's `precise-prefix-cache-scorer` uses vLLM's ZMQ events). The
approximate scheme needs no cooperation from the server and works with any OpenAI-compatible backend.

The decision is exposed in `X-PrefixGate-Route` / `X-PrefixGate-Match` response headers, the access log
and `/metrics` (`cache_hit_routes`, `cache_miss_routes`, `imbalanced_routes`, `prefix_nodes`, ...).

### 7.4 What text is hashed (`prompt.cpp`)

Chat requests become `model ␞ tools ␞ (role ⏎ content ⏎)*`, using vendored nlohmann/json. Sampling
parameters and key order are ignored. The model name comes first, so different models never share prefixes.
Tool definitions are included because they sit at the front of the real prompt. The real chat template
differs per model, but routing only needs a deterministic serialisation where earlier turns form a prefix
of later ones.

## 8. Client keep-alive and response framing

Clients reuse connections (HTTP/1.1 keep-alive), and requests may be pipelined. Upstream connections stay
one-per-request (`Connection: close`), so upstream EOF always ends the response. The client connection can
only be reused if the client can tell where the response body ends:

| Upstream response | Sent to the client as | Reusable? |
|---|---|---|
| `Content-Length: N` | as is | yes, if exactly N body bytes arrived |
| `Transfer-Encoding: chunked` | as is (bytes untouched) | yes, if the body ends with the `0\r\n\r\n` terminator |
| neither (close-delimited, e.g. many SSE servers) | **re-framed as chunked**: each relayed piece is wrapped `len\r\n…\r\n`, terminator added at upstream EOF | yes (HTTP/1.1 clients). HTTP/1.0 clients get a close-delimited body and the connection closes |
| HEAD / 204 / 304 | no body | yes |

Anything unverifiable (a truncated upstream body, chunked trailers) closes the client connection rather
than risk a desynchronised stream. `Expect: 100-continue` is not forwarded: the gateway already has the
body, and an interim `100` from the upstream would be mistaken for the final response.

**Stale-event safety with reuse:** a keep-alive session can close one upstream socket and open another within
one `epoll_wait` batch, and the kernel may reuse the fd number. Each upstream connection therefore gets its
own `Handle` object. A closed one is marked stale and freed after the batch, so leftover events for the old
socket are ignored (§3 covers the same idea for sessions).

## 9. Tenants and admission control (`limits.{hpp,cpp}`)

A tenant is identified by its API key (`Authorization: Bearer ...`); unknown keys share the `default`
tenant, or get 401 when `require_api_key` is set. Each tenant has three independent limits, checked in
this order (a request rejected by an earlier check consumes nothing from the later ones):

| Limit | Mechanism | Rejection |
|---|---|---|
| concurrency | counter of in-flight requests | 429 `concurrency_limit_exceeded` + `Retry-After` |
| request rate | token bucket, `rps` refill, `burst` capacity | 429 `rate_limit_exceeded` + `Retry-After` |
| token budget | token bucket of `tokens_per_minute`, continuous refill | 429 `tokens_rate_limit_exceeded` + `Retry-After` |

**Reserve, then settle.** The real cost of an LLM request is only known when it ends. At admission the
gateway reserves the worst case (`prompt estimate + max_tokens`, like a card authorisation). When the
response ends it settles with the usage the model server reported and returns the difference (the
capture). If a response used more than was reserved, the bucket goes negative: the tenant is in debt and
later requests wait for the refill. A request whose reservation exceeds the whole bucket can never succeed,
so it gets `request_too_large` instead of an endless `Retry-After`.

**Metering streams.** Usage arrives in the last SSE chunk only if the client asked for
`stream_options.include_usage`, so the gateway adds it to streamed requests when limits are on (and the
client did not). `UsageSniffer` reads a copy of the relayed bytes incrementally: it undoes chunked framing,
splits SSE events, and reads OpenAI `usage` or llama.cpp `timings`. The relayed bytes are never modified. If
a stream ends without usage (cancelled, or a server that ignores the option), the charge is estimated from
the prompt length and the number of content events, and counted separately (`settled_estimated`).

## 10. Health checking and outlier ejection (`health.{hpp,cpp}`)

Two signals, as in Envoy:

- **Active:** every `--health-interval-ms` a non-blocking `GET /health` per upstream, run in the same event
  loop (`Kind::kProbe` handles, same stale-handle rule as §3). `unhealthy_threshold` consecutive failures
  mark the upstream down; `healthy_threshold` successes bring it back.
- **Passive:** connect failures, read errors and 502/503/504 responses from real traffic count as failures.
  `eject_after` in a row eject the upstream for `ejection_base x 2^(n-1)`, capped at `ejection_max`, so a
  flapping replica stays out longer each time.

`HealthState` is a pure state machine with time passed in, so it is unit-tested without sockets. When an
upstream goes down, the router's prefix index for it is cleared (`Policy::upstream_reset`): its KV cache is
probably gone (restart) or cold, and routing traffic back to it by stale cache affinity would be wrong.

## 11. Retries (`fail_upstream`, `can_retry`)

A retry is only safe if the client cannot tell. Rules, in order:

1. Never after a byte of the response reached the client.
2. Never on an upstream already tried for this request; the policy picks again from a view where tried
   upstreams look unavailable, so cache-aware routing picks the next-best cache.
3. Connect failures and connect timeouts are always retried: the request never left the gateway.
4. After the request was sent (dropped connection, read error, 502/503/504), the upstream may have run
   it. Re-sending is only allowed for GET/HEAD/OPTIONS or a request with an `Idempotency-Key`; otherwise
   the client gets the error, because a blind retry can run and bill a generation twice.

Attempts are bounded by `--max-attempts` (default 2), and the response says how many it took
(`X-PrefixGate-Attempts`).

## 12. Idempotency keys (`idempotency.{hpp,cpp}`)

Stripe's semantics, scoped per tenant (two tenants can use the same key):

| Situation | Result |
|---|---|
| first request with a key | runs; the key is held "in flight" |
| same key while in flight | 409: the client must wait, not race |
| same key after completion | stored response replayed with `Idempotent-Replayed: true`; not re-run, not re-billed |
| same key, different method/path/body | 422: a key names one operation |

The gateway captures the decoded response body while relaying it (`ChunkedDecoder` removes transfer
framing; SSE streams are stored as their event bytes and replayed whole). A result is stored only if the
body was provably complete (§8) and the status is below 500, so a failed attempt can be retried with the
same key. Keys expire after a TTL; at most `max_keys` results are kept (oldest first); bodies over
`max_body` are not stored and release the key.

**Withholding the last byte (`hold_tail`).** A client that has the whole response may retry or act on it
immediately. If the gateway stored the result *after* the client saw the end, a fast retry could race into a
409. So the last byte of every idempotent (and, with a WAL, every billed) response is held back until the
result is recorded and the charge settled. CI found this race; the fix and the test that exposed it are in
the history (`0942106`).

## 13. Write-ahead log and the token ledger (`wal.{hpp,cpp}`, `ledger.{hpp,cpp}`)

**Ledger.** Usage is booked as double-entry transactions whose postings sum to zero:

```
txn 42  ref pg-7-3   tenant:acme  -1520   upstream:10.0.0.5:8000  +1520
```

"Tokens consumed by acme" and "tokens served by each replica" are two views of the same entries, and the sum
over all accounts must be zero. `ledger.imbalance` in `/metrics` exposes it; anything else means a bug or
corruption. `GET /v1/usage` returns the caller's own balance.

**Log format.** Append-only, little-endian, `PGWAL01\n` magic, then records of
`[u32 len][u32 crc32c][u8 type][payload]` (CRC-32C, software table, checked against the standard test
vector). A file without the magic is refused rather than overwritten.

**One record per request.** A finished request writes one `kCommit` record holding both its ledger
transaction and its idempotent result. Two separate records could tear between them, and either half alone
is wrong: a result without its charge replays unbilled forever, and a charge without its result bills the
client's retry a second time.

**Group commit.** Records are appended to a buffer during the event-loop batch. At the end of the batch,
`commit_wal()` writes the buffer and calls `fdatasync` once, then releases the responses whose last byte was
waiting for it (`wal_wait`). Many requests share one disk flush, and the guarantee is simple: **if a client
has received the complete response, its charge and its idempotent result are on disk.** If a write or fsync
fails, the gateway stops (fail-stop) instead of retrying: after a failed fsync the kernel may have dropped
the dirty pages, and a second fsync can report success for data that never reached the disk (the
PostgreSQL "fsyncgate" lesson). The responses waiting on that sync are never released.

**Recovery.** On start the log is replayed in order. Replay stops at the first record that is torn (shorter
than its header says), has an impossible length, or fails its CRC, and the file is truncated there, so new
records follow good data. That is the correct behaviour for a crash in the middle of an append: every record
after it was never acknowledged. A record that passes its CRC but cannot be decoded is not a torn write; the
gateway refuses to start rather than guess about billing data. Idempotency expiry times are wall-clock, so
they mean the same thing after a restart.

**Compaction.** Past `--wal-compact-bytes` (and twice the size after the last compaction, so a large live
set cannot cause a compaction loop) the log is rewritten as one balanced snapshot transaction holding every
non-zero balance, plus the unexpired idempotent results. The new image goes to a temp file, is fsynced,
renamed over the log, and the directory is fsynced. The rename is the commit point: a crash before it leaves
the old log intact.

**What a crash can and cannot do.** Kill the gateway at any instant, restart it, and have clients retry with
their keys:

- a response the client fully received replays byte for byte, and is billed exactly once;
- a request cut off before its record was durable ran (or not) without being billed, and the retry runs and
  bills it once. The tokens the model spent on the lost attempt are not billed to anyone: the ledger errs
  towards under-billing, never double-billing.

`tests/integration/test_durability.py` checks this with SIGKILL under load (12 concurrent clients, random
kill time, every key retried afterwards), torn tails, bit flips, and compaction followed by a crash.
`--debug-wal-delay-ms` stalls each log write, which widens the crash window so the kill lands between
"response complete" and "record on disk" most of the time. Both crash tests were run against a build
without the durability wait, and both failed (4/5 and 5/5 runs), so they detect the bug they are meant to.

## 14. Known limitations

- `cache_aware`'s imbalance thresholds must match replica capacity. SGLang's defaults (`balance_abs 32`)
  suit GPU servers that batch dozens of requests; on 4-slot CPU replicas they let affinity overload one
  replica, and cache-aware routing lost to plain load balancing until `--balance-abs` was set to the slot
  count (README, real llama.cpp benchmark on CPU). On the GPU benchmark (4 replicas × 8 slots on one
  RTX 2080 Ti) the opposite held: the defaults never triggered the imbalance rule and slightly beat
  `--balance-abs 8`. The right value depends on the setup. Deriving the threshold from each replica's reported slot count
  (llama.cpp `/slots`, vLLM metrics) would remove the knob.
- Upstream connections are not pooled (connect per request). On a LAN this costs a TCP handshake (~0.1 ms
  locally), small next to model latency, but it is the next step for the overhead benchmark (M4).
- One `fdatasync` per event-loop batch adds the disk's flush latency to the end of every billed response
  (not to time-to-first-token). `--wal-no-fsync` removes it for benchmarks and is not crash-safe.
- Compaction runs on the event loop and copies every live idempotent result, so a very large result set
  causes a pause. A background compactor (log segments + snapshot file) would remove it.
- Tenant limits are per gateway process; several gateways would need a shared limiter (e.g. Redis cells).
- Idempotency TTLs follow the wall clock, so a large clock jump expires keys early or late.
- Timeouts use a 100 ms sweep over all sessions, O(n) per sweep. A timer wheel would make it O(expired).
- Single thread. Scaling plan: `SO_REUSEPORT` with one loop per core. The prefix index then needs one owner
  (or per-core shards with sticky hashing of the first block).
