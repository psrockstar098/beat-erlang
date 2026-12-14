#!/usr/bin/env python3
"""Counting origin for the real-browser fleet bench.

Pages reference shared JS/CSS assets (fleet-overlap shape) + page-unique
assets. Cache-Control mix: immutable / max-age / no-cache+ETag / private /
no-store. Fixed per-request delay models origin RTT; /stats exposes
request + byte counters so cache backends are judged on origin load.
"""
import hashlib, json, os, random, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DELAY = float(os.environ.get("ORIGIN_DELAY_MS", "15")) / 1000.0
PORT = int(os.environ.get("ORIGIN_PORT", "8899"))
rng = random.Random(42)

ASSETS = {}  # path -> (body, cache_control, etag|None, content_type)

def pad(kind, n, seed):
    if kind == "js":
        return (b"/*" + seed * (n // len(seed)) + b"*/\nconsole.log(1);\n")[:n]
    if kind == "css":
        return (b"/*" + seed * (n // len(seed)) + b"*/\na{color:red}\n")[:n]
    return (seed * (n // len(seed) + 1))[:n]

for i in range(24):
    r = rng.random()
    cc = ("public, max-age=31536000, immutable" if r < .55 else
          "max-age=3600" if r < .75 else "no-cache" if r < .85 else
          "private, max-age=3600" if r < .93 else "no-store")
    kind = "js" if i % 3 else "css"
    size = rng.randint(40_000, 300_000)
    ext = "js" if kind == "js" else "css"
    ct = "text/javascript" if kind == "js" else "text/css"
    ASSETS[f"/a{i}.{ext}"] = (pad(kind, size, f"asset{i}-".encode()), cc,
                              f'"a{i}v1"', ct)

PAGES = 12
for p in range(PAGES):
    subs = []
    for j in range(8):
        i = rng.randrange(24)
        ext = "js" if i % 3 else "css"
        subs.append(f"/a{i}.{ext}")
    uniq = f"/u{p}.js"
    ASSETS[uniq] = (pad("js", rng.randint(60_000, 200_000), f"uniq{p}-".encode()),
                    "max-age=86400", f'"u{p}v1"', "text/javascript")
    tags = "\n".join(
        f'<script src="{s}"></script>' if s.endswith(".js")
        else f'<link rel="stylesheet" href="{s}">' for s in subs)
    html = (f"<!doctype html><html><head><title>page{p}</title></head>"
            f"<body><h1>PAGE{p}_MARKER</h1>{tags}"
            f'<script src="{uniq}"></script></body></html>').encode()
    cc = "max-age=300" if p % 3 else "no-cache"
    ASSETS[f"/page{p}.html"] = (html, cc, f'"p{p}v1"', "text/html")

stats = {"requests": 0, "bytes": 0, "not_modified": 0, "by_path": {}}
lock = threading.Lock()

class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *a):
        pass
    def do_GET(self):
        if self.path == "/stats":
            with lock:
                body = json.dumps(stats).encode()
            return self._send(200, body, "application/json", None, None)
        if self.path == "/reset":
            with lock:
                stats.update(requests=0, bytes=0, not_modified=0, by_path={})
            return self._send(200, b"{}", "application/json", None, None)
        entry = ASSETS.get(self.path)
        if entry is None:
            return self._send(404, b"nf", "text/plain", "no-store", None)
        body, cc, etag, ct = entry
        time.sleep(DELAY)
        if etag and self.headers.get("If-None-Match") == etag:
            with lock:
                stats["requests"] += 1
                stats["not_modified"] += 1
                stats["by_path"][self.path] = stats["by_path"].get(self.path, 0) + 1
            return self._send(304, b"", ct, cc, etag)
        with lock:
            stats["requests"] += 1
            stats["bytes"] += len(body)
            stats["by_path"][self.path] = stats["by_path"].get(self.path, 0) + 1
        self._send(200, body, ct, cc, etag)
    def _send(self, code, body, ct, cc, etag):
        self.send_response(code)
        self.send_header("Content-Type", ct)
        self.send_header("Content-Length", str(len(body)))
        if cc:
            self.send_header("Cache-Control", cc)
        if etag:
            self.send_header("ETag", etag)
        self.end_headers()
        if body:
            self.wfile.write(body)

if __name__ == "__main__":
    print(f"origin :{PORT} delay={DELAY*1000:.0f}ms assets={len(ASSETS)} "
          f"unique={sum(len(v[0]) for v in ASSETS.values())/1e6:.1f}MB", flush=True)
    ThreadingHTTPServer(("127.0.0.1", PORT), H).serve_forever()
