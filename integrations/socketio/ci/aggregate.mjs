// Aggregates raw CI outputs in $RESULTS_DIR/raw into
// socketio-results.json + socketio-summary.md. Called by run-ci.sh;
// env: RESULTS_DIR, SIO_MODE (full|smoke), SIO_SPECS (json file),
// SIO_TEST_RC, SIO_BENCH_RC, SIO_BURST_RC.
import { readFileSync, writeFileSync, readdirSync, existsSync } from "node:fs";
import { join } from "node:path";

const DIR = process.env.RESULTS_DIR;
const RAW = join(DIR, "raw");
const MODE = process.env.SIO_MODE ?? "full";
const readJson = (f) => { try { return JSON.parse(readFileSync(f, "utf8")); } catch { return null; } };
const readLines = (f) => existsSync(f)
  ? readFileSync(f, "utf8").split("\n").filter(Boolean)
      .map((l) => { try { return JSON.parse(l); } catch { return null; } }).filter(Boolean)
  : [];
const median = (xs) => {
  const v = xs.filter((x) => typeof x === "number" && Number.isFinite(x)).sort((a, b) => a - b);
  if (!v.length) return null;
  const m = Math.floor(v.length / 2);
  return v.length % 2 ? v[m] : +((v[m - 1] + v[m]) / 2).toFixed(2);
};
const num = (x) => (typeof x === "number" ? x : null); // ">5000" hist bucket -> null

// Bench runs: raw/bench-{beat,redis}-repN.json
const runs = [];
for (const f of readdirSync(RAW).filter((f) => /^bench-(beat|redis)-rep\d+\.json$/.test(f)).sort()) {
  const j = readJson(join(RAW, f));
  if (j) runs.push({ file: f, rep: Number(f.match(/rep(\d+)/)[1]), ...j });
}

// Per adapter+phase medians across reps; worst-case delivery, summed errors.
const phases = {};
for (const run of runs) for (const p of run.phases ?? []) {
  const key = `${run.adapter}|${p.name}`;
  (phases[key] ??= { adapter: run.adapter, name: p.name, reps: [] }).reps.push(p);
}
const phaseSummary = Object.values(phases).map(({ adapter, name, reps }) => ({
  adapter, name, reps: reps.length,
  targetRate: reps[0].targetRate ?? null,
  deliveriesPerSec: median(reps.map((r) => r.deliveriesPerSec)),
  achievedBroadcastsPerSec: median(reps.map((r) => r.achievedBroadcastsPerSec)),
  deliveryPctMin: reps.some((r) => r.deliveryPct != null) ? Math.min(...reps.map((r) => r.deliveryPct ?? 100)) : null,
  p50ms: median(reps.map((r) => num(r.p50 ?? r.p50ms))),
  p99ms: median(reps.map((r) => num(r.p99 ?? r.p99ms))),
  brokerRssMB: median(reps.map((r) => r.brokerRssMB)),
  brokerCpuPct: median(reps.map((r) => r.brokerCpuPct)),
  dups: reps.some((r) => r.dups != null) ? reps.reduce((a, r) => a + (r.dups ?? 0), 0) : null,
  disconnects: reps.reduce((a, r) => a + (r.disconnects ?? 0), 0),
  connectErrors: reps.reduce((a, r) => a + (r.connectErrors ?? 0), 0),
  wallMs: median(reps.map((r) => r.wallMs)),
  connected: reps[0].connected ?? null,
  serverCountAfter: reps.map((r) => r.serverCountAfter).filter((x) => x != null).at(-1) ?? null,
})).sort((a, b) => a.name.localeCompare(b.name) || a.adapter.localeCompare(b.adapter));

const burst = readLines(join(RAW, "burst-beat.jsonl")).at(-1) ?? null;
const brokerPub = readLines(join(RAW, "broker-pub.jsonl"));
const testLog = existsSync(join(RAW, "test.log")) ? readFileSync(join(RAW, "test.log"), "utf8") : "";
const testCounts = {
  pass: Number(testLog.match(/pass (\d+)/)?.[1] ?? NaN) || null,
  fail: Number(testLog.match(/fail (\d+)/)?.[1] ?? NaN) || 0,
  rc: Number(process.env.SIO_TEST_RC ?? -1),
};
const specs = readJson(process.env.SIO_SPECS ?? "") ?? {};

const results = {
  mode: MODE,
  smoke: MODE === "smoke",
  note: MODE === "smoke"
    ? "SMOKE RUN on a contended VM: proves the pipeline only, numbers are NOT results."
    : "Quiet-host CI run; medians across interleaved A/B reps, worst-case delivery.",
  generatedAt: new Date().toISOString(),
  specs,
  correctness: testCounts,
  benchRc: Number(process.env.SIO_BENCH_RC ?? -1),
  burstRc: Number(process.env.SIO_BURST_RC ?? -1),
  runs: runs.map(({ file, rep, adapter, startedAt }) => ({ file, rep, adapter, startedAt })),
  phases: phaseSummary,
  burstSeparateProcess: burst,
  brokerPub,
};
writeFileSync(join(DIR, "socketio-results.json"), JSON.stringify(results, null, 2));

// ---- human summary ----
const byName = {};
for (const p of phaseSummary) (byName[p.name] ??= {})[p.adapter] = p;
const fmt = (x, suffix = "") => (x == null ? "—" : `${x}${suffix}`);
const ratio = (b, r) => (b != null && r ? `${(b / r).toFixed(2)}x` : "—");
const lines = [];
lines.push(`# Socket.IO × BEAT vs Redis adapter — ${MODE === "smoke" ? "SMOKE (not results)" : "CI"} summary`);
lines.push("");
if (MODE === "smoke") lines.push("> Smoke run on a contended VM. Pipeline proof only — do not quote these numbers.", "");
lines.push(`- Generated: ${results.generatedAt}`);
lines.push(`- Runner: ${specs.nproc ?? "?"} vCPU, ${specs.memTotalMB ?? "?"} MB RAM, load ${specs.loadavg ?? "?"}, kernel ${specs.kernel ?? "?"}`);
lines.push(`- Node ${specs.node ?? "?"}, Redis ${specs.redis ?? "?"}, BEAT bin \`${specs.beatBin ?? "?"}\``);
lines.push(`- Correctness: ${fmt(testCounts.pass)} pass / ${testCounts.fail} fail (rc=${testCounts.rc}), both adapters, same assertions`);
lines.push("");
lines.push("Medians across interleaved A/B reps (order alternated per rep); delivery % is the worst rep.");
lines.push("");
lines.push("| phase | BEAT deliv/s | Redis deliv/s | ratio | BEAT p50/p99 ms | Redis p50/p99 ms | delivery% min (B/R) | dups (B/R) | broker RSS MB (B/R) | broker CPU% (B/R) |");
lines.push("|---|---|---|---|---|---|---|---|---|---|");
for (const [name, { beat: b, redis: r }] of Object.entries(byName)) {
  if (!b && !r) continue;
  if (name.startsWith("connect-")) continue;
  const deliv = (p) => fmt(p?.deliveriesPerSec ?? (p?.wallMs ? `${p.wallMs}ms wall` : null));
  lines.push(`| ${name} | ${deliv(b)} | ${deliv(r)} | ${ratio(b?.deliveriesPerSec, r?.deliveriesPerSec)} | ${fmt(b?.p50ms)}/${fmt(b?.p99ms)} | ${fmt(r?.p50ms)}/${fmt(r?.p99ms)} | ${fmt(b?.deliveryPctMin)}/${fmt(r?.deliveryPctMin)} | ${fmt(b?.dups)}/${fmt(r?.dups)} | ${fmt(b?.brokerRssMB)}/${fmt(r?.brokerRssMB)} | ${fmt(b?.brokerCpuPct)}/${fmt(r?.brokerCpuPct)} |`);
}
lines.push("");
if (burst) {
  const gaps = (burst.perSub ?? []).reduce((a, s) => a + (s.gaps ?? 0), 0);
  const closed = (burst.perSub ?? []).filter((s) => s.closed).length;
  lines.push(`Burst push (BEAT, ${burst.subs} subscriber processes, ${burst.N} publishes × 100B pipelined): ` +
    `delivered ${burst.delivered}/${burst.expected}, publish-ack queued sum ${burst.publishAckQueuedSum}, ` +
    `gaps ${gaps}, subscribers closed ${closed}, total ${burst.totalMs}ms.`);
}
for (const bp of brokerPub)
  lines.push(`Broker-path (${bp.broker}, same-process subs): publish-accept ${bp.publishPerSec}/s, ` +
    `delivered ${bp.delivered}/${bp.publishes * bp.subscribers}, deliveries ${bp.deliveriesPerSec}/s.`);
lines.push("");
lines.push("Reading: fanout phases are usually Socket.IO app-CPU-bound (per-client encode), " +
  "small-room phases are broker/adapter-bound. Compare ratios within this run only; " +
  "absolute numbers are this runner's, not a general claim.");
writeFileSync(join(DIR, "socketio-summary.md"), lines.join("\n") + "\n");
console.log(`aggregate: ${runs.length} bench runs, ${phaseSummary.length} phase rows -> ${DIR}/socketio-{results.json,summary.md}`);
