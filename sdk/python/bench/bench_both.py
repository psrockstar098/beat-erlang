"""Both-baselines bench: sdk vs per-op raw vs optimally-batched same-shape raw.
Mock by default (client overhead only); BEAT_ADDR=host:port for real server.
BEAT_BENCH_SCALE shrinks counts. Median of 5 interleaved reps.
"""
import asyncio, os, resource, socket, struct, subprocess, sys, threading, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from beat_protocol import (ClientV2, AsyncClientV2, AsyncPoolV2, PoolV2,  # noqa
                     BatchV2, encode_frame, encode_hello_request, OP)

SCALE = float(os.environ.get("BEAT_BENCH_SCALE", "0.25"))
def sc(n): return max(20, round(n * SCALE))

real = os.environ.get("BEAT_ADDR"); children = []
if real:
    host, _, p = real.rpartition(":"); port = int(p)
else:
    here = os.path.dirname(os.path.abspath(__file__))
    c = subprocess.Popen([sys.executable, os.path.join(here, "mock_protocol_server.py"),
                          "--mode", "v2"], stdout=subprocess.PIPE, text=True)
    port = int(c.stdout.readline().split()[1]); host = "127.0.0.1"; children.append(c)
print(f"target: {'real '+real if real else 'MOCK v2 (client overhead only, NOT real server)'} scale={SCALE} load={os.getloadavg()} py={sys.version.split()[0]}")

class Raw:
    """Sync raw: per-op frame+send+parse; pipeline() = batched bulk parse."""
    def __init__(self):
        self.sock = socket.create_connection((host, port))
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = b""; self.sock.sendall(encode_hello_request()); self._one()
    def _fill(self, need):
        while len(self.buf) < need:
            ch = self.sock.recv(65536)
            if not ch: raise ConnectionError("closed")
            self.buf += ch
    def _one(self):
        while True:
            if len(self.buf) >= 8:
                bl = int.from_bytes(self.buf[4:8], "little")
                tot = 8 + (4 if self.buf[1] & 2 else 0) + bl
                if len(self.buf) >= tot:
                    typ, p = self.buf[0], 8 + (4 if self.buf[1] & 2 else 0)
                    if self.buf[1] & 0x10: p += self.buf[p] | (self.buf[p+1] << 8)
                    body = self.buf[p:tot]; self.buf = self.buf[tot:]
                    if typ == 8: continue
                    if typ == 1: return body.decode()
                    if typ == 2: return int.from_bytes(body, "little", signed=True)
                    if typ == 5:  # ARRAY (MGET): bare values
                        n = int.from_bytes(body[:4], "little"); q = 4; out = []
                        for _ in range(n):
                            t = body[q]; ln = int.from_bytes(body[q+1:q+5], "little"); q += 5
                            out.append(body[q:q+ln].decode() if t else None); q += ln
                        return out
                    return None
            ch = self.sock.recv(65536)
            if not ch: raise ConnectionError("closed")
            self.buf += ch
    def op(self, frame): self.sock.sendall(frame); return self._one()
    def pipeline(self, payload, n):
        """Batched: one joined write, offset-scan bulk parse, bare values."""
        self.sock.sendall(payload)
        buf, out = self.buf, []
        while len(out) < n:
            off = 0
            while len(buf) - off >= 8 and len(out) < n:
                bl = int.from_bytes(buf[off+4:off+8], "little"); tot = 8 + bl
                if len(buf) - off < tot: break
                typ = buf[off]
                if typ == 1: out.append(buf[off+8:off+tot].decode())
                elif typ == 2: out.append(int.from_bytes(buf[off+8:off+tot], "little", signed=True))
                elif typ != 8: out.append(None)
                off += tot
            buf = buf[off:]
            if len(out) < n:
                ch = self.sock.recv(65536)
                if not ch: raise ConnectionError("closed")
                buf += ch
        self.buf = buf; return out
    def barrier(self, payload):
        self.sock.sendall(payload)
        buf = self.buf
        while True:
            off = 0
            while len(buf) - off >= 8:
                bl = int.from_bytes(buf[off+4:off+8], "little"); tot = 8 + bl
                if len(buf) - off < tot: break
                typ = buf[off]; off += tot
                if typ != 8:
                    self.buf = buf[off:]; return
            buf = buf[off:]
            ch = self.sock.recv(65536)
            if not ch: raise ConnectionError("closed")
            buf += ch
    def close(self): self.sock.close()

class RawAsync:
    """Batched async raw: FIFO futures, coalesced joined write per tick."""
    def __init__(self, reader, writer):
        self.reader, self.writer = reader, writer
        self.waiters = []; self.head = 0; self.out = []; self.queued = False
        self.push_count = 0
        self.task = asyncio.ensure_future(self._loop())
    @classmethod
    async def open(cls):
        r, w = await asyncio.open_connection(host, port)
        s = w.get_extra_info("socket")
        if s: s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        w.write(encode_hello_request()); await r.read(65536)
        return cls(r, w)
    async def _loop(self):
        buf = b""
        while True:
            ch = await self.reader.read(65536)
            if not ch: return
            buf += ch; off = 0
            while len(buf) - off >= 8:
                bl = int.from_bytes(buf[off+4:off+8], "little"); tot = 8 + bl
                if len(buf) - off < tot: break
                typ = buf[off]
                if typ == 8:
                    self.push_count += 1
                else:
                    if typ == 1: val = buf[off+8:off+tot].decode()
                    elif typ == 2: val = int.from_bytes(buf[off+8:off+tot], "little", signed=True)
                    else: val = None
                    fut = self.waiters[self.head]; self.head += 1
                    if not fut.done(): fut.set_result(val)
                off += tot
            buf = buf[off:]
            if self.head > 4096: self.waiters = self.waiters[self.head:]; self.head = 0
    def op(self, frame):
        fut = asyncio.get_running_loop().create_future()
        self.waiters.append(fut); self.out.append(frame)
        if not self.queued:
            self.queued = True
            asyncio.get_running_loop().call_soon(self._flush)
        return fut
    def _flush(self):
        self.queued = False
        if self.out:
            self.writer.write(b"".join(self.out)); self.out = []
    def close(self): self.task.cancel(); self.writer.close()

def report(label, ops, med):
    base_r, base_b = med["raw"]["ops"], med["batched"]["ops"]
    print(f"\n{label} ({ops} ops/side/rep, median 5, interleaved)")
    for k in ("sdk", "raw", "batched"):
        m = med[k]
        r = f"{m['ops']/base_r:6.2f}x raw {m['ops']/base_b:6.2f}x batched" if k == "sdk" else " "*27
        lat = f" p50 {m['p50']}us p99 {m['p99']}us" if "p50" in m else ""
        print(f"  {k:<8}{m['ops']:>9} ops/s {r}{lat} cpu {m['cpu']}% rssΔ {m['rss']}MB err {m['err']}")

def compare(label, chunk_ops, chunks, fns, lat=False):
    keys = list(fns)
    for k in keys:
        try: fns[k](None)
        except Exception as e: print(" warmup err", k, e)
    per = {k: [] for k in keys}
    for rep in range(5):
        acc = {k: dict(ms=0.0, cpu=0.0, err=0, lat=[] if lat else None,
                       rss0=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss) for k in keys}
        for c in range(chunks):
            order = keys if (c + rep) % 2 == 0 else keys[::-1]
            for k in order:
                a = acc[k]; c0 = time.process_time(); t0 = time.perf_counter()
                try: fns[k](a["lat"])
                except Exception as e: a["err"] += 1; print("  ERR", k, e)
                a["ms"] += (time.perf_counter() - t0) * 1000; a["cpu"] += time.process_time() - c0
        for k in keys:
            a = acc[k]; ops = chunk_ops * chunks
            r = dict(ops=round(ops / (a["ms"]/1000)), cpu=round(a["cpu"]*1000/a["ms"]*100, 1),
                     rss=round((resource.getrusage(resource.RUSAGE_SELF).ru_maxrss - a["rss0"])/1024, 2), err=a["err"])
            if a["lat"]:
                s = sorted(a["lat"]); r["p50"] = round(s[len(s)//2]*1e6); r["p99"] = round(s[int(len(s)*0.99)]*1e6)
            per[k].append(r)
    report(label, chunk_ops*chunks, {k: sorted(v, key=lambda x: x["ops"])[2] for k, v in per.items()})

sdk = ClientV2.connect(host=host, port=port, decode="utf8")
raw = Raw(); bat = Raw()
sdk.set("bench-k", "bench-v")
GET_F = encode_frame(OP["GET"], b"bench-k"); SET_F = encode_frame(OP["SET"], b"bench-k", b"bench-v")
INCR_F = encode_frame(OP["INCR"], b"bench-ctr")

def seq(n, fn):
    def run(lat):
        for _ in range(n):
            t = time.perf_counter() if lat is not None else 0; fn()
            if lat is not None: lat.append(time.perf_counter() - t)
    return run
SN, SCH = sc(25), 60
for label, sfn, frame in [("seq GET", lambda: sdk.get("bench-k"), GET_F),
                          ("seq SET", lambda: sdk.set("bench-k", "bench-v"), SET_F),
                          ("seq INCR", lambda: sdk.incr("bench-ctr"), INCR_F)]:
    compare(label, SN, SCH, {"sdk": seq(SN, sfn), "raw": seq(SN, lambda f=frame: raw.op(f)),
                             "batched": seq(SN, lambda f=frame: bat.op(f))}, lat=True)
def mixed(fn4):
    def run(lat):
        for _ in range(SN):
            t = time.perf_counter() if lat is not None else 0; fn4()
            if lat is not None: lat.append((time.perf_counter()-t)/4)
    return run
compare("seq mixed GET/SET/INCR/GET", SN*4, SCH, {
    "sdk": mixed(lambda: (sdk.get("bench-k"), sdk.set("bench-k", "bench-v"), sdk.incr("bench-ctr"), sdk.get("bench-k"))),
    "raw": mixed(lambda: (raw.op(GET_F), raw.op(SET_F), raw.op(INCR_F), raw.op(GET_F))),
    "batched": mixed(lambda: (bat.op(GET_F), bat.op(SET_F), bat.op(INCR_F), bat.op(GET_F)))}, lat=True)

for n in (10, 100, 1000):
    rounds = max(1, round(100/n)); b = BatchV2()
    for _ in range(n): b.get("bench-k")
    chunks = max(10, round(sc(120)*100/(n*rounds)))
    compare(f"pipeline-{n} GET", n*rounds, chunks, {
        "sdk": lambda _l, b=b, r=rounds: [sdk.pipeline(b) for _ in range(r)],
        "raw": lambda _l, n=n, r=rounds: [raw.op(GET_F) for _ in range(n*r)],
        "batched": lambda _l, n=n, r=rounds: [bat.pipeline(GET_F*n, n) for _ in range(r)]})
b100 = BatchV2()
for _ in range(100): b100.get("bench-k")
compare("batch-100 envelope GET (batched=pipeline-100)", 100, sc(120), {
    "sdk": lambda _l: sdk.batch(b100),
    "raw": lambda _l: [raw.op(GET_F) for _ in range(100)],
    "batched": lambda _l: bat.pipeline(GET_F*100, 100)})
# fresh varying keys
for i in range(100): sdk.set(f"vk-{i}", "v")
ctr = [0]
def fresh_sdk(_l):
    base = ctr[0]; ctr[0] += 100
    b = BatchV2(); b.gets([f"vk-{(base+i)%100}" for i in range(100)]); sdk.pipeline(b)
def fresh_raw(_l):
    base = ctr[0]; ctr[0] += 100
    for i in range(100): raw.op(encode_frame(OP["GET"], f"vk-{(base+i)%100}".encode()))
def fresh_bat(_l):
    base = ctr[0]; ctr[0] += 100
    bat.pipeline(b"".join(encode_frame(OP["GET"], f"vk-{(base+i)%100}".encode()) for i in range(100)), 100)
compare("fresh pipeline-100 varying keys build+send", 100, sc(120),
        {"sdk": fresh_sdk, "raw": fresh_raw, "batched": fresh_bat})
keys100 = [f"vk-{i}" for i in range(100)]; pairs100 = [(f"vk-{i}", "v") for i in range(100)]
def mget_frame():
    parts = [struct.pack("<I", 100)]
    for k in keys100:
        kb = k.encode(); parts.append(struct.pack("<H", len(kb))); parts.append(kb)
    body = b"".join(parts)
    return struct.pack("<BBHI", OP["MGET"], 0, 0, len(body)) + body
def mset_frame():
    parts = [struct.pack("<I", 100)]
    for k, v in pairs100:
        kb, vb = k.encode(), v.encode()
        parts += [struct.pack("<H", len(kb)), kb, struct.pack("<I", len(vb)), vb]
    body = b"".join(parts)
    return struct.pack("<BBHI", OP["MSET"], 0, 0, len(body)) + body
compare("get_many-100 MGET (sdk prepared-cache disclosed)", 100, sc(120), {
    "sdk": lambda _l: sdk.get_many(keys100),
    "raw": lambda _l: [raw.op(encode_frame(OP["GET"], k.encode())) for k in keys100],
    "batched": lambda _l: bat.op(mget_frame())})
compare("set_many-100 MSET (sdk prepared-cache disclosed)", 100, sc(120), {
    "sdk": lambda _l: sdk.set_many(pairs100),
    "raw": lambda _l: [raw.op(encode_frame(OP["SET"], k.encode(), b"v")) for k, _ in pairs100],
    "batched": lambda _l: bat.op(mset_frame())})
wb = BatchV2(); wb.sets(pairs100, quiet=True)
QUIET_F = encode_frame(OP["SET"], b"bench-k", b"bench-v", quiet=True)
PING_F = encode_frame(OP["PING"])
compare("write_pipeline-100 SET quiet+barrier", 100, sc(120), {
    "sdk": lambda _l: sdk.write_pipeline(wb),
    "raw": lambda _l: [raw.op(SET_F) for _ in range(100)],
    "batched": lambda _l: bat.barrier(QUIET_F*100 + PING_F)})

# async shapes
CONC = sc(800)
def async_compare(label, setup, ops_per_chunk=None):
    ops_per_chunk = ops_per_chunk or CONC
    async def main():
        runners = {k: await setup(k) for k in ("sdk", "raw", "batched")}
        for k in runners: await runners[k](ops_per_chunk)
        per = {k: [] for k in runners}
        for rep in range(5):
            acc = {k: dict(ms=0.0, cpu=0.0, err=0, rss0=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss) for k in runners}
            for c in range(20):
                order = list(runners) if (c+rep) % 2 == 0 else list(runners)[::-1]
                for k in order:
                    a = acc[k]; c0 = time.process_time(); t0 = time.perf_counter()
                    try: await runners[k](ops_per_chunk)
                    except Exception as e: a["err"] += 1; print("  ERR", k, e)
                    a["ms"] += (time.perf_counter()-t0)*1000; a["cpu"] += time.process_time()-c0
            for k in runners:
                a = acc[k]
                per[k].append(dict(ops=round(ops_per_chunk*20/(a["ms"]/1000)),
                    cpu=round(a["cpu"]*1000/a["ms"]*100, 1),
                    rss=round((resource.getrusage(resource.RUSAGE_SELF).ru_maxrss-a["rss0"])/1024, 2), err=a["err"]))
        report(label, ops_per_chunk*20, {k: sorted(v, key=lambda x: x["ops"])[2] for k, v in per.items()})
        for k in runners:
            close = getattr(runners[k], "close", None)
            if close:
                r = close()
                if asyncio.iscoroutine(r): await r
    asyncio.run(main())

def gather_setup(n_inflight, mixed_ops=False):
    async def setup(side):
        if side == "sdk":
            ac = await AsyncClientV2.connect(host=host, port=port, decode="utf8")
            async def run(n):
                done = 0
                while done < n:
                    m = min(n_inflight, n-done); done += m
                    if mixed_ops:
                        await asyncio.gather(*[(ac.get("bench-k") if i % 3 == 0 else
                            ac.set("bench-k", "bench-v") if i % 3 == 1 else ac.incr("bench-ctr"))
                            for i in range(m)])
                    else:
                        await asyncio.gather(*[ac.get("bench-k") for _ in range(m)])
            run.close = ac.close; return run
        rc = await RawAsync.open()
        if side == "raw":  # per-op: sequential await, no multiplexing
            async def run_raw(n):
                for i in range(n):
                    f = (GET_F, SET_F, INCR_F)[i % 3] if mixed_ops else GET_F
                    await rc.op(f)
            run_raw.close = rc.close; return run_raw
        async def run_bat(n):
            done = 0
            while done < n:
                m = min(n_inflight, n-done); done += m
                if mixed_ops:
                    await asyncio.gather(*[rc.op((GET_F, SET_F, INCR_F)[i % 3]) for i in range(m)])
                else:
                    await asyncio.gather(*[rc.op(GET_F) for _ in range(m)])
        run_bat.close = rc.close; return run_bat
    return setup
for n in (64, 256, 1024):
    async_compare(f"concurrent gather-{n} GET 1 conn", gather_setup(n))
async_compare("concurrent gather-256 mixed GET/SET/INCR", gather_setup(256, True))

async def pool_setup(side):
    if side == "sdk":
        pool = await AsyncPoolV2.create(size=8, host=host, port=port, decode="utf8")
        async def run(n):
            done = 0
            while done < n:
                m = min(1024, n-done); done += m
                await asyncio.gather(*[pool.get("bench-k") for _ in range(m)])
        run.close = pool.close; return run
    if side == "raw":
        rc = await RawAsync.open()
        async def run_raw(n):
            for _ in range(n): await rc.op(GET_F)
        run_raw.close = rc.close; return run_raw
    conns = [await RawAsync.open() for _ in range(8)]; idx = [0]
    async def run_bat(n):
        done = 0
        while done < n:
            m = min(1024, n-done); done += m
            futs = []
            for _ in range(m):
                futs.append(conns[idx[0] % 8].op(GET_F)); idx[0] += 1
            await asyncio.gather(*futs)
    def close_all():
        for c in conns: c.close()
    run_bat.close = close_all; return run_bat
async_compare("async pool-8 gather-1024 GET", pool_setup)

# sync pool threads
pool = PoolV2.create(size=8, host=host, port=port, decode="utf8")
raw_conns = [Raw() for _ in range(8)]; bat_conns = [Raw() for _ in range(8)]
def threaded(fn):
    def run(_l):
        ts = [threading.Thread(target=lambda i=i: [fn(i) for _ in range(64)]) for i in range(8)]
        for t in ts: t.start()
        for t in ts: t.join()
    return run
compare("sync pool-8 threads GET 8x64", 512, sc(40), {
    "sdk": threaded(lambda i: pool.get("bench-k")),
    "raw": threaded(lambda i: raw_conns[i].op(GET_F)),
    "batched": threaded(lambda i: bat_conns[i].op(GET_F))})
pool.close()

# pubsub sync
sdk_sub = ClientV2.connect(host=host, port=port, decode="utf8")
got = [0]
sub = sdk_sub.subscribe("bench-chan-sdk", lambda m: got.__setitem__(0, got[0]+1))
bat_sub = Raw(); bat_sub.op(encode_frame(OP["SUBSCRIBE"], b"bench-chan-bat"))
raw_sub = Raw(); raw_sub.op(encode_frame(OP["SUBSCRIBE"], b"bench-chan-raw"))
pub_b = BatchV2()
for _ in range(100): pub_b.publish("bench-chan-sdk", "hello")
def sdk_ps(_l):
    got[0] = 0; sdk.pipeline(pub_b)
    while got[0] < 100: sdk_sub._pump(1.0)
bat_buf = [b""]
def bat_ps(_l):
    bat.pipeline(encode_frame(OP["PUBLISH"], b"bench-chan-bat", b"hello")*100, 100)
    buf, n = bat_buf[0], 0
    while n < 100:
        off = 0
        while len(buf)-off >= 8 and n < 100:
            bl = int.from_bytes(buf[off+4:off+8], "little"); tot = 8+bl
            if len(buf)-off < tot: break
            if buf[off] == 8:
                p = off+8; clen = buf[p] | (buf[p+1] << 8); p += 2+clen
                plen = buf[p] | (buf[p+1] << 8); p += 2+plen+16
                _ = buf[p:off+tot].decode(); n += 1
            off += tot
        buf = buf[off:]
        if n < 100:
            ch = bat_sub.sock.recv(65536)
            if not ch: raise ConnectionError("closed")
            buf += ch
    bat_buf[0] = buf
def raw_ps(_l):
    for _ in range(100):
        raw.op(encode_frame(OP["PUBLISH"], b"bench-chan-raw", b"hello"))
        # wait one PUSH frame, parse bare
        while True:
            if len(raw_sub.buf) >= 8:
                bl = int.from_bytes(raw_sub.buf[4:8], "little"); tot = 8+bl
                if len(raw_sub.buf) >= tot:
                    raw_sub.buf = raw_sub.buf[tot:]; break
            ch = raw_sub.sock.recv(65536)
            if not ch: raise ConnectionError("closed")
            raw_sub.buf += ch
compare("pubsub sync publish-100 -> 1 sub deliveries", 100, sc(90),
        {"sdk": sdk_ps, "raw": raw_ps, "batched": bat_ps})
sub.close(); sdk_sub.close(); bat_sub.close(); raw_sub.close()

# pubsub async
async def ps_setup(side):
    if side == "sdk":
        ac = await AsyncClientV2.connect(host=host, port=port, decode="utf8")
        pub = await AsyncClientV2.connect(host=host, port=port, decode="utf8")
        cnt = [0]
        s = await ac.subscribe("bench-chan-asdk", lambda m: cnt.__setitem__(0, cnt[0]+1))
        async def run(n):
            for _ in range(n//100):
                cnt[0] = 0
                b = BatchV2()
                for _ in range(100): b.publish("bench-chan-asdk", "hello")
                await pub.pipeline(b)
                while cnt[0] < 100: await asyncio.sleep(0)
        async def close():
            await s.close(); await ac.close(); await pub.close()
        run.close = close; return run
    rc = await RawAsync.open(); pub = await RawAsync.open()
    chan = b"bench-chan-abat" if side == "batched" else b"bench-chan-araw"
    await rc.op(encode_frame(OP["SUBSCRIBE"], chan))
    if side == "raw":
        async def run_raw(n):
            for _ in range(n):
                before = rc.push_count
                await pub.op(encode_frame(OP["PUBLISH"], chan, b"hello"))
                while rc.push_count == before: await asyncio.sleep(0)
        def close_raw(): rc.close(); pub.close()
        run_raw.close = close_raw; return run_raw
    async def run_bat(n):
        for _ in range(n//100):
            before = rc.push_count
            await asyncio.gather(*[pub.op(encode_frame(OP["PUBLISH"], chan, b"hello")) for _ in range(100)])
            while rc.push_count < before + 100: await asyncio.sleep(0)
    def close_bat(): rc.close(); pub.close()
    run_bat.close = close_bat; return run_bat
async_compare("pubsub async publish-100 -> 1 sub deliveries", ps_setup, ops_per_chunk=200)

raw.close(); bat.close(); sdk.close()
for c in raw_conns + bat_conns: c.close()
for c in children: c.kill()
print(f"\ndone. rss peak {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024:.1f}MiB load={os.getloadavg()}")
