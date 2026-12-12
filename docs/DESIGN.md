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

## 9. Known limitations

- Upstream connections are not pooled (connect per request). On a LAN this costs a TCP handshake (~0.1 ms
  locally), small next to model latency, but it is the next step for the overhead benchmark (M4).
- No retries yet. A retry is only safe before the first byte reaches the client, and only for idempotent work, so
  it waits for idempotency keys in M3.
- No active health checks. `healthy` is a hook that policies respect; M3 adds checks and outlier ejection.
- Timeouts use a 100 ms sweep over all sessions, O(n) per sweep. A timer wheel would make it O(expired).
- Single thread. Scaling plan: `SO_REUSEPORT` with one loop per core. The prefix index then needs one owner
  (or per-core shards with sticky hashing of the first block).
