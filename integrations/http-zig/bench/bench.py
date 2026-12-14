#!/usr/bin/env python3
"""Load generator + correctness checks for the http.zig/BEAT example.

Same client, same routes, both backends. HTTP/1.1 keep-alive,
one connection per worker, sequential requests per connection
(no pipelining: latency numbers stay honest).

Modes:
  load  --port P --path /cached/1 --workers 64 --count 20000 [--method PUT --body v]
  check --port P --label beat|redis     correctness suite (JSON out)
  fanout --port P --subs 100 --msgs 20  SSE fanout delivery count/time
  conns --port P --count 1000           hold N SSE conns, publish 1, count
"""
import argparse, asyncio, base64, hashlib, json, os, socket, statistics, struct, sys, time

async def read_response(reader):
    status_line = await reader.readline()
    if not status_line:
        raise ConnectionError("eof")
    status = int(status_line.split()[1])
    headers = {}
    while True:
        line = await reader.readline()
        if line in (b"\r\n", b"\n", b""):
            break
        k, _, v = line.partition(b":")
        headers[k.strip().lower().decode()] = v.strip().decode()
    body = b""
    if "content-length" in headers:
        n = int(headers["content-length"])
        if n:
            body = await reader.readexactly(n)
    return status, headers, body

def req_bytes(method, path, body=None, extra=""):
    b = body.encode() if isinstance(body, str) else (body or b"")
    head = f"{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n{extra}"
    if body is not None:
        head += f"Content-Length: {len(b)}\r\n"
    head += "\r\n"
    return head.encode() + b

async def load_worker(port, payload, count, lat, statuses, errors):
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
    except Exception as e:
        errors.append(repr(e)); return
    try:
        for _ in range(count):
            t0 = time.perf_counter_ns()
            writer.write(payload)
            await writer.drain()
            status, _, _ = await read_response(reader)
            lat.append((time.perf_counter_ns() - t0) / 1000.0)  # us
            statuses[status] = statuses.get(status, 0) + 1
    except Exception as e:
        errors.append(repr(e))
    finally:
        writer.close()

async def run_load(args):
    payload = req_bytes(args.method, args.path, args.body)
    per = args.count // args.workers
    lat, statuses, errors = [], {}, []
    # warmup: one request per worker connection shape, untimed route hit
    t0 = time.perf_counter()
    await asyncio.gather(*[load_worker(args.port, payload, per, lat, statuses, errors)
                           for _ in range(args.workers)])
    elapsed = time.perf_counter() - t0
    lat.sort()
    def pct(p):
        return lat[min(len(lat) - 1, int(len(lat) * p))] if lat else 0
    print(json.dumps({
        "path": args.path, "method": args.method, "workers": args.workers,
        "requests": len(lat), "errors": errors[:5], "error_count": len(errors),
        "statuses": statuses, "elapsed_s": round(elapsed, 3),
        "req_per_s": round(len(lat) / elapsed) if elapsed else 0,
        "p50_us": round(pct(0.50)), "p99_us": round(pct(0.99)),
        "mean_us": round(statistics.mean(lat)) if lat else 0,
    }))

# ---- correctness ----------------------------------------------------

def http(port, method, path, body=None, extra=""):
    with socket.create_connection(("127.0.0.1", port), timeout=10) as s:
        s.sendall(req_bytes(method, path, body, extra + "Connection: close\r\n"))
        data = b""
        while True:
            chunk = s.recv(65536)
            if not chunk:
                break
            data += chunk
    head, _, body_b = data.partition(b"\r\n\r\n")
    lines = head.decode(errors="replace").split("\r\n")
    status = int(lines[0].split()[1])
    headers = {}
    for line in lines[1:]:
        k, _, v = line.partition(":")
        headers[k.strip().lower()] = v.strip()
    return status, headers, body_b.decode(errors="replace")

async def rate_accuracy(port, total=200):
    payload = req_bytes("GET", "/limited/accuracy1")
    statuses, errors, lat = {}, [], []
    # 200 workers x 1 request, all at once
    await asyncio.gather(*[load_worker(port, payload, 1, lat, statuses, errors)
                           for _ in range(total)])
    return statuses, errors

def ws_check(port, chan="wsroom"):
    """Raw RFC6455 client: handshake, send text, expect bridge echo."""
    key = base64.b64encode(os.urandom(16)).decode()
    s = socket.create_connection(("127.0.0.1", port), timeout=10)
    s.sendall((f"GET /ws/{chan} HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\n"
               f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
               f"Sec-WebSocket-Version: 13\r\n\r\n").encode())
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = s.recv(4096)
        if not chunk:
            return {"ok": False, "error": "eof in handshake"}
        buf += chunk
    head, _, rest = buf.partition(b"\r\n\r\n")
    if b"101" not in head.split(b"\r\n")[0]:
        return {"ok": False, "error": head.decode(errors="replace")[:200]}
    def read_frame(buf):
        while len(buf) < 2:
            chunk = s.recv(4096)
            if not chunk: raise ConnectionError("eof")
            buf += chunk
        ln = buf[1] & 0x7F
        off = 2
        if ln == 126:
            while len(buf) < off + 2: buf += s.recv(4096)
            ln = struct.unpack(">H", buf[off:off+2])[0]; off += 2
        while len(buf) < off + ln:
            chunk = s.recv(4096)
            if not chunk: raise ConnectionError("eof")
            buf += chunk
        return buf[off:off+ln], buf[off+ln:]
    welcome, rest = read_frame(rest)
    # masked text frame "hello-ws"
    payload = b"hello-ws"
    mask = os.urandom(4)
    masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    s.sendall(bytes([0x81, 0x80 | len(payload)]) + mask + masked)
    echo, rest = read_frame(rest)
    s.close()
    return {"ok": echo == payload, "welcome": welcome.decode(errors="replace"),
            "echo": echo.decode(errors="replace")}

async def run_check(args):
    port = args.port
    out = {"label": args.label}
    st, hd, body = http(port, "GET", "/health")
    out["health"] = st
    # cache miss -> hit, origin count frozen on hit
    st1, h1, b1 = http(port, "GET", "/cached/check1")
    st2, h2, b2 = http(port, "GET", "/cached/check1")
    out["cache"] = {"miss_header": h1.get("x-cache"), "hit_header": h2.get("x-cache"),
                    "body_equal": b1 == b2, "origin_hits": json.loads(b1)["origin_hits"]}
    # kv roundtrip + binary-ish value via session field
    http(port, "PUT", "/kv/checkkey", "checkvalue")
    st, _, body = http(port, "GET", "/kv/checkkey")
    out["kv"] = {"status": st, "body": json.loads(body)}
    # counter exactness under concurrency: 32 workers x 100 incr
    before = json.loads(http(port, "GET", "/counter/checkc")[2])["count"]
    lat, statuses, errors = [], {}, []
    await asyncio.gather(*[load_worker(port, req_bytes("GET", "/counter/checkc"), 100,
                                       lat, statuses, errors) for _ in range(32)])
    after = json.loads(http(port, "GET", "/counter/checkc")[2])["count"]
    out["counter"] = {"delta": after - before, "expected": 32 * 100 + 1,
                      "errors": len(errors)}
    # session + cookie
    st, hd, _ = http(port, "POST", "/session/sess1", "alice")
    cookie = hd.get("set-cookie", "")
    st2, _, body2 = http(port, "GET", "/session/sess1")
    st3, _, body3 = http(port, "GET", "/me", extra="Cookie: sid=sess1\r\n")
    out["session"] = {"post": st, "set_cookie": "sid=sess1" in cookie,
                      "get": json.loads(body2), "me": json.loads(body3)}
    # rate limit accuracy: limit 50, 200 concurrent
    statuses, errors = await rate_accuracy(port)
    out["rate_limit"] = {"statuses": statuses, "errors": len(errors),
                         "expected_200": 50, "expected_429": 150}
    # publish with no subscribers
    st, _, body = http(port, "POST", "/publish/emptyroom", "nobody")
    out["publish_empty"] = json.loads(body)
    out["websocket"] = ws_check(port)
    print(json.dumps(out, indent=1))

# ---- SSE fanout / connection scale ----------------------------------

async def sse_sub(port, chan, want, results, idx, ready):
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(req_bytes("GET", f"/sse/{chan}"))
        await writer.drain()
        # headers
        while True:
            line = await reader.readline()
            if line in (b"\r\n", b""):
                break
        got = 0
        ready[idx] = True
        deadline = time.perf_counter() + 30
        while got < want and time.perf_counter() < deadline:
            line = await asyncio.wait_for(reader.readline(), timeout=31)
            if line.startswith(b"data: "):
                got += 1
        results[idx] = got
        writer.close()
    except Exception as e:
        results[idx] = f"err:{e!r}"

async def run_fanout(args):
    results, ready = {}, {}
    tasks = [asyncio.create_task(sse_sub(args.port, "fanroom", args.msgs, results, i, ready))
             for i in range(args.subs)]
    while len(ready) < args.subs:
        await asyncio.sleep(0.05)
    await asyncio.sleep(0.5)  # subscriptions registered in store
    t0 = time.perf_counter()
    for i in range(args.msgs):
        http(args.port, "POST", "/publish/fanroom", f"msg-{i}")
    await asyncio.gather(*tasks)
    elapsed = time.perf_counter() - t0
    complete = sum(1 for v in results.values() if v == args.msgs)
    print(json.dumps({"subs": args.subs, "msgs": args.msgs,
                      "complete_subs": complete,
                      "total_deliveries": sum(v for v in results.values() if isinstance(v, int)),
                      "expected": args.subs * args.msgs,
                      "elapsed_s": round(elapsed, 3),
                      "deliveries_per_s": round(args.subs * args.msgs / elapsed)}))

async def run_conns(args):
    # Hold N SSE connections, publish once, count receipts.
    await run_fanout(argparse.Namespace(port=args.port, subs=args.count, msgs=1))

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["load", "check", "fanout", "conns"])
    ap.add_argument("--port", type=int, default=8800)
    ap.add_argument("--path", default="/health")
    ap.add_argument("--method", default="GET")
    ap.add_argument("--body", default=None)
    ap.add_argument("--workers", type=int, default=64)
    ap.add_argument("--count", type=int, default=20000)
    ap.add_argument("--subs", type=int, default=100)
    ap.add_argument("--msgs", type=int, default=20)
    ap.add_argument("--label", default="?")
    args = ap.parse_args()
    if args.mode == "load":
        asyncio.run(run_load(args))
    elif args.mode == "check":
        asyncio.run(run_check(args))
    elif args.mode == "fanout":
        asyncio.run(run_fanout(args))
    else:
        asyncio.run(run_conns(args))

if __name__ == "__main__":
    main()
