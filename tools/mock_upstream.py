#!/usr/bin/env python3
"""A fake OpenAI-compatible LLM server for testing and benchmarking PrefixGate without a GPU.

POST /v1/chat/completions  -> JSON completion, or an SSE token stream when "stream": true
GET  /stats                -> counters (requests, cancellations, cache hits)
GET  /health               -> {"status":"ok"}

It models the two costs that matter for routing:

* Prefill: processing the prompt costs --prefill-us-per-char microseconds per character that is NOT
  already in this replica's prefix cache. Prefill is compute-bound, so requests prefill one at a time
  (an asyncio lock stands in for the GPU); waiting for the lock is queueing delay, as on a real server.
* Prefix cache: an LRU of chained block hashes (--block-chars per block, --cache-blocks capacity), the
  same structure vLLM/SGLang use for KV blocks. Only a contiguous run of cached blocks from the start of
  the prompt is reused.

Decode then costs --tpot-ms per output token. Usage is reported like OpenAI
(usage.prompt_tokens_details.cached_tokens, with 4 chars ~ 1 token) and like llama.cpp (timings.cache_n).
This is a simulation: absolute numbers are illustrative; the point is the relative effect of routing.
Standard library only.
"""
import argparse
import asyncio
import collections
import hashlib
import json
import os
import time

STATS = {"requests": 0, "cancelled": 0, "completed": 0, "bytes_in": 0, "prompt_chars": 0, "cached_chars": 0,
         "health_checks": 0, "last_headers": {}}


class PrefixCache:
    def __init__(self, block_chars, capacity_blocks):
        self.block = block_chars
        self.capacity = capacity_blocks
        self.lru = collections.OrderedDict()

    def _chain(self, text):
        h = b"pg"
        out = []
        for off in range(0, len(text) - self.block + 1, self.block):
            h = hashlib.blake2b(h + text[off:off + self.block].encode(), digest_size=8).digest()
            out.append(h)
        return out

    def lookup_and_insert(self, text):
        """Returns the number of leading characters already cached, then caches the whole prompt."""
        blocks = self._chain(text)
        hit = 0
        for b in blocks:
            if b in self.lru:
                hit += 1
            else:
                break
        for b in blocks:
            self.lru[b] = True
            self.lru.move_to_end(b)
        while len(self.lru) > self.capacity:
            self.lru.popitem(last=False)
        return hit * self.block


def prompt_text(req):
    parts = [str(req.get("model", "")), "\x1e"]
    if req.get("tools"):
        parts.append(json.dumps(req["tools"], sort_keys=True))
    for m in req.get("messages", []) or []:
        content = m.get("content", "")
        if isinstance(content, list):
            content = "".join(p.get("text", "") for p in content if isinstance(p, dict))
        parts.append(f"<|{m.get('role', '')}|>{content}<|end|>")
    if isinstance(req.get("prompt"), str):
        parts.append(req["prompt"])
    return "".join(parts)


async def read_request(reader):
    head = await reader.readuntil(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    method, target, _ = lines[0].split(" ", 2)
    headers = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()
    body = b""
    n = int(headers.get("content-length", "0"))
    if n:
        body = await reader.readexactly(n)
    return method, target, headers, body


def http_response(status, body, ctype, name, extra=None):
    reason = {200: "OK", 400: "Bad Request", 404: "Not Found", 500: "Internal Server Error", 502: "Bad Gateway",
              503: "Service Unavailable"}.get(status, "Error")
    hdrs = [f"HTTP/1.1 {status} {reason}", f"Content-Type: {ctype}", f"Content-Length: {len(body)}",
            f"X-Upstream-Name: {name}", "Connection: close"]
    for k, v in (extra or {}).items():
        hdrs.append(f"{k}: {v}")
    return ("\r\n".join(hdrs) + "\r\n\r\n").encode() + body


class Server:
    def __init__(self, args):
        self.args = args
        self.cache = PrefixCache(args.block_chars, args.cache_blocks)
        self.gpu = asyncio.Lock()

    async def prefill(self, req):
        text = prompt_text(req)
        if self.args.concurrent:  # fixed latency, no queueing (for measuring a proxy's own overhead)
            cached = self.cache.lookup_and_insert(text)
            uncached = len(text) - cached
            await asyncio.sleep((self.args.ttft_ms + uncached * self.args.prefill_us_per_char / 1000.0) / 1000.0)
        else:
            async with self.gpu:  # prefill is compute-bound: one at a time
                cached = self.cache.lookup_and_insert(text)
                uncached = len(text) - cached
                await asyncio.sleep((self.args.ttft_ms + uncached * self.args.prefill_us_per_char / 1000.0) / 1000.0)
        STATS["prompt_chars"] += len(text)
        STATS["cached_chars"] += cached
        return len(text), cached

    async def handle(self, reader, writer):
        args = self.args
        try:
            method, target, headers, body = await read_request(reader)
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, ValueError, ConnectionError):
            writer.close()
            return
        if target not in ("/stats", "/health"):  # probes and stats queries are not traffic
            STATS["requests"] += 1
            STATS["bytes_in"] += len(body)
            STATS["last_headers"] = headers
        try:
            if method == "GET" and target == "/health":
                STATS["health_checks"] += 1
                status = 503 if args.unhealthy_file and os.path.exists(args.unhealthy_file) else 200
                writer.write(http_response(status, b'{"status":"ok"}' if status == 200 else b'{"status":"loading"}',
                                           "application/json", args.name))
            elif method == "GET" and target == "/stats":
                writer.write(http_response(200, json.dumps(STATS).encode(), "application/json", args.name))
            elif method == "POST" and target in ("/v1/chat/completions", "/v1/completions"):
                if args.drop:  # read the request, then vanish without answering (crashed worker)
                    writer.transport.abort()
                    return
                if args.fail_status:
                    writer.write(http_response(args.fail_status, b'{"error":{"message":"overloaded"}}',
                                               "application/json", args.name))
                else:
                    await self.complete(writer, headers, body)
            else:
                writer.write(http_response(404, b'{"error":"not found"}', "application/json", args.name))
            await writer.drain()
        except (ConnectionError, asyncio.CancelledError):
            STATS["cancelled"] += 1
        finally:
            try:
                writer.close()
            except Exception:
                pass

    async def complete(self, writer, headers, body):
        args = self.args
        try:
            req = json.loads(body or b"{}")
        except json.JSONDecodeError:
            writer.write(http_response(400, b'{"error":"bad json"}', "application/json", args.name))
            return
        n = int(req.get("max_tokens", args.tokens))
        if args.stop_after is not None:  # a real model usually stops (EOS) before max_tokens
            n = min(n, args.stop_after)
        toks = [f"len={len(body)}"] if req.get("echo_body_len") else [f"tok{i} " for i in range(n)]
        prompt_chars, cached = await self.prefill(req)
        usage = {"prompt_tokens": prompt_chars // 4, "completion_tokens": len(toks),
                 "prompt_tokens_details": {"cached_tokens": cached // 4}}
        timings = {"prompt_n": (prompt_chars - cached) // 4, "cache_n": cached // 4}
        cache_hdr = {"X-Mock-Cached-Chars": str(cached), "X-Mock-Prompt-Chars": str(prompt_chars)}
        framing = headers.get("x-mock-framing", "close")
        if req.get("stream"):
            head = ("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\n"
                    f"X-Upstream-Name: {args.name}\r\n" + "".join(f"{k}: {v}\r\n" for k, v in cache_hdr.items()))
            if framing == "chunked":
                head += "Transfer-Encoding: chunked\r\n"
            writer.write((head + "Connection: close\r\n\r\n").encode())

            def emit(payload: bytes):
                if framing == "chunked":
                    writer.write(f"{len(payload):x}\r\n".encode() + payload + b"\r\n")
                else:
                    writer.write(payload)

            for i, t in enumerate(toks):
                if i:
                    await asyncio.sleep(args.tpot_ms / 1000)
                chunk = {"id": "cmpl-mock", "object": "chat.completion.chunk", "created": int(time.time()),
                         "model": req.get("model", "mock"),
                         "choices": [{"index": 0, "delta": {"content": t}, "finish_reason": None}]}
                emit(f"data: {json.dumps(chunk)}\n\n".encode())
                await writer.drain()  # raises if the client (the gateway) went away
            if (req.get("stream_options") or {}).get("include_usage"):
                emit(f"data: {json.dumps({'object': 'chat.completion.chunk', 'choices': [], 'usage': usage, 'timings': timings})}\n\n".encode())
            emit(b"data: [DONE]\n\n")
            if framing == "chunked":
                writer.write(b"0\r\n\r\n")
            await writer.drain()
        else:
            await asyncio.sleep(args.tpot_ms * max(0, len(toks) - 1) / 1000)
            resp = {"id": "cmpl-mock", "object": "chat.completion", "model": req.get("model", "mock"),
                    "upstream": args.name,
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": "".join(toks)},
                                 "finish_reason": "stop"}],
                    "usage": usage, "timings": timings}
            writer.write(http_response(200, json.dumps(resp).encode(), "application/json", args.name, cache_hdr))
        STATS["completed"] += 1


async def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--name", default=None)
    ap.add_argument("--ttft-ms", type=float, default=20, help="fixed per-request overhead before the first token")
    ap.add_argument("--prefill-us-per-char", type=float, default=0.0, help="prefill cost per uncached prompt char")
    ap.add_argument("--block-chars", type=int, default=64)
    ap.add_argument("--cache-blocks", type=int, default=4096, help="prefix cache capacity in blocks")
    ap.add_argument("--tpot-ms", type=float, default=5, help="time per output token")
    ap.add_argument("--concurrent", action="store_true",
                    help="serve prefills concurrently instead of one at a time (fixed-latency upstream)")
    ap.add_argument("--tokens", type=int, default=16, help="output tokens when the request has no max_tokens")
    ap.add_argument("--stop-after", type=int, default=None, help="stop generating after N tokens (EOS)")
    ap.add_argument("--fail-status", type=int, default=0, help="answer completions with this HTTP status")
    ap.add_argument("--drop", action="store_true", help="close completion connections without answering")
    ap.add_argument("--unhealthy-file", default=None,
                    help="while this file exists, /health returns 503 (simulates a replica that is loading)")
    args = ap.parse_args()
    args.name = args.name or f"mock-{args.port}"
    srv = Server(args)
    server = await asyncio.start_server(srv.handle, args.host, args.port, backlog=1024, limit=1 << 16)
    print(f"mock upstream {args.name} on {args.host}:{args.port}", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
