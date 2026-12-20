// Minimal Hocuspocus server scaled by BEAT.
//
//   # terminal 1: BEAT (from the lab repo root)
//   ./zig/zig-out/bin/beat-zig --port 5555 --data-dir /tmp/beat-data
//   # terminal 2 + 3: two Hocuspocus instances, same BEAT
//   PORT=1234 npm run example
//   PORT=1235 npm run example
//
// Clients connected to either port sync through BEAT; document
// state persists in BEAT KV. Set BEAT_PORT if BEAT is elsewhere.

import { Server } from "@hocuspocus/server";
import { Beat } from "../src/index.js";

const server = new Server({
  port: Number(process.env.PORT ?? 1234),
  extensions: [
    new Beat({
      host: process.env.BEAT_HOST ?? "127.0.0.1",
      port: Number(process.env.BEAT_PORT ?? 5555),
    }),
  ],
});

await server.listen();
console.log(`hocuspocus+beat listening on ${server.webSocketURL}`);
