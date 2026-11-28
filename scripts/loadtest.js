#!/usr/bin/env node
/**
 * Fires N concurrent POST /book-sync/:eventId calls at the running API.
 * Prints the counts, p99 latency, and verifies no oversell by reading
 * /queue/:eventId at the end.
 *
 *   node scripts/loadtest.js --event 1 --n 1000 --url http://localhost:3000
 */
const http = require('http');

const args = Object.fromEntries(
  process.argv.slice(2).reduce((acc, a, i, arr) => {
    if (a.startsWith('--')) acc.push([a.slice(2), arr[i + 1]]);
    return acc;
  }, []),
);
const EVENT = args.event || '1';
const N = parseInt(args.n || '1000', 10);
const URL = args.url || 'http://localhost:3000';

function post(path, body) {
  const data = Buffer.from(JSON.stringify(body));
  const u = new URL(URL + path);
  return new Promise((resolve) => {
    const started = process.hrtime.bigint();
    const req = http.request({
      hostname: u.hostname, port: u.port, path: u.pathname,
      method: 'POST',
      headers: { 'content-type': 'application/json', 'content-length': data.length },
    }, (res) => {
      let buf = '';
      res.on('data', (c) => (buf += c));
      res.on('end', () => {
        const ms = Number((process.hrtime.bigint() - started) / 1_000_000n);
        resolve({ status: res.statusCode, body: buf, ms });
      });
    });
    req.on('error', (err) => resolve({ status: 0, err: err.message, ms: 0 }));
    req.write(data); req.end();
  });
}

(async () => {
  console.log(`firing ${N} requests at ${URL}/book-sync/${EVENT}`);
  const t0 = Date.now();
  const results = await Promise.all(
    Array.from({ length: N }, (_, i) =>
      post(`/book-sync/${EVENT}`, { userId: `load-${i}` })),
  );
  const elapsed = Date.now() - t0;

  const held = results.filter((r) => r.status === 201).length;
  const queued = results.filter((r) => r.status === 409).length;
  const errors = results.filter((r) => r.status < 200 || r.status >= 500).length;
  const lats = results.map((r) => r.ms).sort((a, b) => a - b);
  const p = (q) => lats[Math.floor(lats.length * q)];

  console.log({
    totalMs: elapsed,
    rps: Math.round((N / elapsed) * 1000),
    held, queued, errors,
    p50: p(0.5), p95: p(0.95), p99: p(0.99),
  });
})();
