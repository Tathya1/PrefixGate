# PrefixGate design notes

These notes explain what each part does and why it was built that way. They are the questions an interviewer
is likely to ask about the project.

## 1. Request lifecycle

```
client ──TCP──▶ [accept] ─▶ READ_REQUEST ─parse─▶ route (Policy) ─▶ CONNECTING ─▶ PROXYING ─▶ close
                                  │                                     │             │
                                  └─ local endpoints (/healthz,/metrics)┘             └─ relay upstream bytes
```

One `Session` owns two sockets, the client and the upstream. It moves through four phases:

| Phase | Waiting for | Leaves when |
|---|---|---|
| `kReadRequest` | the full request (headers + `Content-Length` body) | parsed → route, or error → local 4xx |
| `kConnecting` | non-blocking `connect()` to finish (`EPOLLOUT`, then `SO_ERROR`) | connected → send request; error/timeout → 502/504 |
| `kProxying` | upstream bytes; client write space | upstream EOF and client buffer drained → close |
| `kResponding` | a local response to flush | flushed → close |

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

## 7. Routing policies (M1) and what comes next

- `round_robin`: the baseline every benchmark will be compared against.
- `least_inflight`: picks the replica with the fewest open requests. Ties rotate, so idle replicas share load
  instead of everything landing on replica 0 (a unit test covers this).
- **M2, prefix-aware:** keep an approximate radix tree of recently routed prompt prefixes per replica. Route to the
  replica with the longest match unless it is overloaded, and fall back to power-of-two-choices. The approach follows
  SGLang's RadixAttention cache and llm-d's KV-cache-aware routing.

## 8. Known limitations (to be addressed)

- One request per client connection (`Connection: close`). Client keep-alive arrives in M2, because benchmark
  tools reuse connections.
- No retries yet. A retry is only safe before the first byte reaches the client, and only for idempotent work, so
  it waits for idempotency keys in M3.
- Timeouts use a 100 ms sweep over all sessions, O(n) per sweep. A timer wheel would make it O(expired).
