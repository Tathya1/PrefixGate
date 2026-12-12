#!/usr/bin/env python3
"""A fake OpenAI-compatible LLM server for testing and benchmarking PrefixGate without a GPU.

POST /v1/chat/completions  -> JSON completion, or an SSE token stream when "stream": true
GET  /stats                -> counters (requests, cancellations, bytes received)
GET  /health               -> {"status":"ok"}

Latency knobs model an LLM: --ttft-ms (time to first token) and --tpot-ms (time per output token).
Every response carries X-Upstream-Name so tests can see which replica served a request.
Standard library only.
"""
import argparse
import asyncio
import json
import time

STATS = {"requests": 0, "cancelled": 0, "completed": 0, "bytes_in": 0, "last_headers": {}}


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
    reason = {200: "OK", 400: "Bad Request", 404: "Not Found", 500: "Internal Server Error"}.get(status, "OK")
    hdrs = [f"HTTP/1.1 {status} {reason}", f"Content-Type: {ctype}", f"Content-Length: {len(body)}",
            f"X-Upstream-Name: {name}", "Connection: close"]
    for k, v in (extra or {}).items():
        hdrs.append(f"{k}: {v}")
    return ("\r\n".join(hdrs) + "\r\n\r\n").encode() + body


def make_tokens(req, n):
    if req.get("echo_body_len"):
        return [f"len={req['_raw_len']}"]
    return [f"tok{i} " for i in range(n)]


async def handle(reader, writer, args):
    try:
        method, target, headers, body = await read_request(reader)
    except (asyncio.IncompleteReadError, ValueError, ConnectionError):
        writer.close()
        return
    if target != "/stats":  # don't let the test's own stats query overwrite what it inspects
        STATS["requests"] += 1
        STATS["bytes_in"] += len(body)
        STATS["last_headers"] = headers
    try:
        if method == "GET" and target == "/health":
            writer.write(http_response(200, b'{"status":"ok"}', "application/json", args.name))
        elif method == "GET" and target == "/stats":
            writer.write(http_response(200, json.dumps(STATS).encode(), "application/json", args.name))
        elif method == "POST" and target == "/v1/chat/completions":
            try:
                req = json.loads(body or b"{}")
            except json.JSONDecodeError:
                writer.write(http_response(400, b'{"error":"bad json"}', "application/json", args.name))
                await writer.drain()
                return
            req["_raw_len"] = len(body)
            n = int(req.get("max_tokens", args.tokens))
            toks = make_tokens(req, n)
            await asyncio.sleep(args.ttft_ms / 1000)
            if req.get("stream"):
                writer.write(("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\n"
                              f"X-Upstream-Name: {args.name}\r\nConnection: close\r\n\r\n").encode())
                await writer.drain()
                for i, t in enumerate(toks):
                    if i:
                        await asyncio.sleep(args.tpot_ms / 1000)
                    chunk = {"id": "cmpl-mock", "object": "chat.completion.chunk", "created": int(time.time()),
                             "model": req.get("model", "mock"),
                             "choices": [{"index": 0, "delta": {"content": t}, "finish_reason": None}]}
                    writer.write(f"data: {json.dumps(chunk)}\n\n".encode())
                    await writer.drain()  # raises if the client (the gateway) went away
                writer.write(b"data: [DONE]\n\n")
                await writer.drain()
            else:
                await asyncio.sleep(args.tpot_ms * max(0, len(toks) - 1) / 1000)
                resp = {"id": "cmpl-mock", "object": "chat.completion", "model": req.get("model", "mock"),
                        "upstream": args.name,
                        "choices": [{"index": 0, "message": {"role": "assistant", "content": "".join(toks)},
                                     "finish_reason": "stop"}],
                        "usage": {"prompt_tokens": len(body) // 4, "completion_tokens": len(toks)}}
                writer.write(http_response(200, json.dumps(resp).encode(), "application/json", args.name))
            STATS["completed"] += 1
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


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--name", default=None)
    ap.add_argument("--ttft-ms", type=float, default=20)
    ap.add_argument("--tpot-ms", type=float, default=5)
    ap.add_argument("--tokens", type=int, default=16)
    args = ap.parse_args()
    args.name = args.name or f"mock-{args.port}"
    server = await asyncio.start_server(lambda r, w: handle(r, w, args), args.host, args.port, backlog=1024)
    print(f"mock upstream {args.name} on {args.host}:{args.port}", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
