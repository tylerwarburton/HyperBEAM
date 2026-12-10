// node bench/signed-read-bench.mjs <node-url> [--readers 64] [--seconds 30]
//                                  [--keys 16] [--value-bytes 32768]
//
// Many clients reading the same published keys of one process, on a node
// with `force-signed' (every reply signed). Spawns a lua-patch process whose
// first slot publishes `table-0'..`table-<keys-1>' (each ~value-bytes), then
// runs each scenario for --seconds with --readers closed-loop clients:
//
//   hot-churn  every reader reads `table-0' (JSON); a Tick every 1 s moves the slot
//   hot-still  the same with no Ticks
//   spread     readers spread over all keys, half JSON and half httpsig; Ticks every 1 s
//
// Round trip (send the GET, have the whole body) is the headline: p50/p95/p99.
// Also: reads/s, the share of replies carrying the node's signature, and the
// distinct signatures seen per (key, slot, encoding) -- 1 means one signature
// per published state. A line `PHASE start|end <name>' brackets each
// scenario's measured window, so a caller can read the node's CPU over it.
import crypto from 'node:crypto';
import { signDataItem, generateWallet } from './ans104.mjs';

const node = (process.argv[2] || 'http://127.0.0.1:18734').replace(/\/$/, '');
const arg = (name, def) => { const i = process.argv.indexOf(`--${name}`); return i >= 0 ? process.argv[i + 1] : def; };
const READERS = Number(arg('readers', 64));
const SECONDS = Number(arg('seconds', 30));
const KEYS = Number(arg('keys', 16));
const VALUE_BYTES = Number(arg('value-bytes', 32768));
const jwk = generateWallet();
const LUA = `
Count = Count or 0
Pad = Pad or string.rep('x', ${VALUE_BYTES})
function compute(req)
  Count = Count + 1
  local p = {{ path = '/count', value = tostring(Count) }}
  local first = Count == 1 and ${KEYS - 1} or 0
  for i = 0, first do p[#p + 1] = { path = '/table-' .. i, value = { n = tostring(Count), pad = Pad } } end
  return { patches = p, results = { output = { data = tostring(Count) } } }
end`;
const tags = (o) => Object.entries(o).map(([name, value]) => ({ name, value }));
async function post(path, item) {
  const res = await fetch(node + path, { method: 'POST', headers: { 'content-type': 'application/ans104' }, body: await signDataItem(jwk, item) });
  if (!res.ok) throw new Error(`${path} ${res.status} ${await res.text()}`);
  await res.arrayBuffer();
  return res.headers;
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const sched = (await (await fetch(node + '/~meta@1.0/info/address')).text()).trim();
const pid = (await post('/~scheduler@1.0/schedule', { data: LUA, tags: tags({ device: 'process@1.0', type: 'Process',
  'scheduler-device': 'scheduler@1.0', 'execution-device': 'lua-patch@1.0', 'scheduler-location': sched,
  'content-type': 'application/lua', 'random-seed': crypto.randomBytes(8).toString('hex') }) })).get('process');
const tick = () => post(`/${pid}~process@1.0/schedule`, { target: pid, data: '', tags: tags({ type: 'Message', action: 'Tick', 'random-seed': crypto.randomBytes(8).toString('hex') }) });
const JSON_ACCEPT = { accept: 'application/json' };
const url = (k) => `${node}/${pid}~process@1.0/now/${k}`;
await tick();
for (let i = 0; ; i++) {
  const r = await fetch(url(`table-${KEYS - 1}`), { headers: JSON_ACCEPT });
  const body = await r.text();
  if (r.status === 200 && body.includes('"pad"')) break;
  if (i > 600) throw new Error(`process ${pid} never published its keys: ${r.status} ${body.slice(0, 200)}`);
  await sleep(100);
}

const pct = (xs, p) => xs[Math.min(xs.length - 1, Math.floor((p / 100) * xs.length))];
async function scenario(name, { spread, churn }) {
  const stop = { now: false };
  const ticker = (async () => { while (churn && !stop.now) { await tick().catch(() => {}); await sleep(1000); } })();
  const lat = []; let ok = 0, bad = 0, signed = 0;
  const sigs = new Map();
  const reader = async (i) => {
    const key = spread ? `table-${i % KEYS}` : 'table-0';
    const headers = spread && i % 2 ? {} : JSON_ACCEPT;
    while (!stop.now) {
      const t = performance.now();
      try {
        const r = await fetch(url(key), { headers });
        await r.arrayBuffer();
        const ms = performance.now() - t;
        if (stop.measuring) lat.push(ms);
        if (r.status !== 200) { bad++; continue; }
        ok++;
        const sig = r.headers.get('signature'), slot = r.headers.get('read-slot');
        if (sig && slot) {
          signed++;
          const id = `${key} ${slot} ${headers.accept ?? 'httpsig'}`;
          if (!sigs.has(id)) sigs.set(id, new Set());
          sigs.get(id).add(sig);
        }
      } catch { bad++; }
    }
  };
  const readers = Array.from({ length: READERS }, (_, i) => reader(i));
  await sleep(3000); // warm up
  lat.length = 0; ok = 0; bad = 0; signed = 0; sigs.clear();
  stop.measuring = true;
  console.log(`PHASE start ${name}`);
  const t0 = performance.now();
  await sleep(SECONDS * 1000);
  const secs = (performance.now() - t0) / 1000;
  console.log(`PHASE end ${name}`);
  stop.now = true;
  await Promise.all([...readers, ticker]);
  lat.sort((a, b) => a - b);
  const perState = [...sigs.values()].map((s) => s.size);
  return {
    scenario: name, readers: READERS, seconds: Math.round(secs), reads: lat.length, readsPerS: Math.round(lat.length / secs),
    p50: +pct(lat, 50).toFixed(1), p95: +pct(lat, 95).toFixed(1), p99: +pct(lat, 99).toFixed(1),
    errors: bad, signedShare: +(signed / Math.max(1, ok)).toFixed(4),
    states: perState.length, sigsPerState: +(perState.reduce((a, b) => a + b, 0) / Math.max(1, perState.length)).toFixed(2),
  };
}

const out = [];
out.push(await scenario('hot-churn', { spread: false, churn: true }));
out.push(await scenario('hot-still', { spread: false, churn: false }));
out.push(await scenario('spread', { spread: true, churn: true }));
console.log(`RESULT ${JSON.stringify({ pid, keys: KEYS, valueBytes: VALUE_BYTES, scenarios: out })}`);
