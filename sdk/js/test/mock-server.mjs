// Own-code mock of the BEAT wire protocol for SDK tests/bench when no
// real server is available. Implements current commands + the newer
// DELSET/EXPIRE/PUBLISH/SUBSCRIBE/CARD/MEMBERS/INCRBY/DECR shapes the SDK
// targets. NOT the real server: numbers against it measure client
// overhead only.
import net from "node:net";

export function startMock({ garbage = false, delayMs = 0 } = {}) {
  const kv = new Map(), sets = new Map(), subs = new Map(); // chan -> Set<sock>
  const server = net.createServer((sock) => {
    sock.setNoDelay(true);
    let buf = "";
    const myChans = new Set();
    sock.on("data", (d) => {
      buf += d.toString("latin1");
      let i;
      while ((i = buf.indexOf("\n")) >= 0) {
        const line = buf.slice(0, i).replace(/\r$/, "");
        buf = buf.slice(i + 1);
        const reply = handle(line, sock, myChans);
        if (reply === null) continue; // SUBSCRIBE ack handled inside
        const send = () => { if (!sock.destroyed) sock.write(garbage ? "???\n" : reply); };
        if (delayMs) setTimeout(send, delayMs); else send();
        if (line === "QUIT") sock.end();
      }
    });
    sock.on("close", () => { for (const ch of myChans) subs.get(ch)?.delete(sock); });
    sock.on("error", () => {});
  });

  function handle(line, sock, myChans) {
    const [c, a, b] = line.split(" ");
    switch (c) {
      case "PING": return "+PONG\n";
      case "QUIT": return "+OK\n";
      case "SET": kv.set(a, b); return "+OK\n";
      case "GET": return kv.has(a) ? `$${kv.get(a)}\n` : "$-1\n";
      case "DEL": return `:${kv.delete(a) ? 1 : 0}\n`;
      case "INCR": { const n = (Number(kv.get(a)) || 0) + 1; kv.set(a, String(n)); return `:${n}\n`; }
      case "INCRBY": { const n = (Number(kv.get(a)) || 0) + Number(b); kv.set(a, String(n)); return `:${n}\n`; }
      case "DECR": { const n = (Number(kv.get(a)) || 0) - 1; kv.set(a, String(n)); return `:${n}\n`; }
      case "ADDSET": { if (!sets.has(a)) sets.set(a, new Set()); sets.get(a).add(b); return "+OK\n"; }
      case "HASSET": return `:${sets.get(a)?.has(b) ? 1 : 0}\n`;
      case "DELSET": return `:${sets.get(a)?.delete(b) ? 1 : 0}\n`;
      case "CARD": return `:${sets.get(a)?.size ?? 0}\n`;
      case "MEMBERS": {
        const m = [...(sets.get(a) ?? [])];
        return `*${m.length}\n` + m.map((x) => `$${x}\n`).join("");
      }
      case "EXPIRE": {
        if (!kv.has(a) && !sets.has(a)) return ":0\n";
        setTimeout(() => { kv.delete(a); sets.delete(a); }, Number(b) * 1000).unref();
        return ":1\n";
      }
      case "PUBLISH": {
        const targets = subs.get(a) ?? new Set();
        for (const s of targets) if (!s.destroyed) s.write(`MSG ${a} ${b}\n`);
        return `:${targets.size}\n`;
      }
      case "SUBSCRIBE": {
        if (!subs.has(a)) subs.set(a, new Set());
        subs.get(a).add(sock); myChans.add(a);
        sock.write("+OK\n");
        return null;
      }
      case "UNSUBSCRIBE": subs.get(a)?.delete(sock); myChans.delete(a); return "+OK\n";
      default: return `-ERR unknown command ${c}\n`;
    }
  }
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () =>
      resolve({ server, port: server.address().port, close: () => new Promise((r) => { server.closeAllConnections?.(); server.close(r); }) }));
  });
}
