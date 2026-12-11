'use strict';
// Compat & CLI-surface tests for the Core-owned files:
//   src/config.ts  — legacy garden-infra YAML shape, env overrides, URL rules
//   src/logger.ts  — credential scrubbing
//   src/metrics.ts — all v1 metric IDs registered AND live series populated
//   src/upstream.ts — batch semantics, shared deadline, replay safety
//   src/rpc.ts     — synthetic error classification round-trip
//   src/index.ts   — routes, /health, /metrics port, 503/404 shapes,
//                    credential scrubbing in responses, WORKERS tolerated
//   CLI            — dist/index.js subprocess SIGINT/SIGTERM drain
// Service-level tests inject stub proxy/db/logs, so they exercise only Core
// code and stay independent of Routing/Logs/Storage internals.
// Requires dist/ built (npm run build / tsc).

const { test } = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const path = require('node:path');
const yaml = require('js-yaml');
const F = require('./fixtures.cjs');
const { startService, freePort, waitFor, httpJson, makeTmpDir, writeConfig } = F;

const DIST = process.env.SRPC_DIST || path.join(__dirname, '..', 'dist');
const dist = (m) => require(path.join(DIST, m));
const { normalizeConfig, loadConfig } = dist('config.js');
const { Metrics, metricMethod } = dist('metrics.js');
const { Logger, scrubText, describeError, collectSecrets, scrubSecrets } = dist('logger.js');
const { Upstream } = dist('upstream.js');
const { classifyRpcError } = dist('rpc.js');
const { createService } = dist('index.js');

// ---------------------------------------------------------------- helpers

// Scripted JSON-RPC HTTP server. `handler(body, res)` receives the parsed
// request body (object or array); every body is recorded in `seen`.
async function stubRpc(handler) {
    const seen = [];
    const srv = http.createServer((req, res) => {
        const parts = [];
        req.on('data', (c) => parts.push(c));
        req.on('end', () => {
            let body;
            try { body = JSON.parse(Buffer.concat(parts).toString('utf8')); }
            catch { res.writeHead(400).end('bad json'); return; }
            seen.push(body);
            handler(body, res);
        });
    });
    await new Promise((r) => srv.listen(0, '127.0.0.1', r));
    return {
        seen,
        // credentials in path+query: forwarded on the wire, never logged
        url: `http://127.0.0.1:${srv.address().port}/v2/SECRETKEY?token=abc`,
        close: () => new Promise((r) => srv.close(r)),
    };
}

const okReply = (it) => ({ jsonrpc: '2.0', id: it.id, result: `ok:${it.method}` });
const NONE = () => new Logger('none');
const mkUp = (url, opts) => new Upstream(url, 'primary', 't:primary', NONE(), { timeoutMs: 2000, ...opts });

// Service harness with injected seams: only Core code (index.ts) runs.
async function coreSvc({ handle, health, server = {}, network } = {}) {
    const port = await freePort();
    const metricsPort = await freePort();
    const cfg = {
        server: {
            port, metricsPort, logLevel: 'none',
            dbPath: path.join(makeTmpDir(), 'c.db'), ...server,
        },
        networks: [network ?? { name: 't', primary: 'http://127.0.0.1:1' }],
    };
    const warns = [];
    const fakeLogger = { debug() {}, info() {}, warn: (m) => warns.push(m), error() {} };
    const svc = await createService(cfg, {
        logger: fakeLogger,
        db: { ready: Promise.resolve(), stats: async () => ({ fileBytes: 42 }), close: async () => {} },
        logs: { close: async () => {} },
        proxy: {
            ready: () => Promise.resolve(),
            refresh: async () => {},
            close: async () => {},
            health: health || (() => ({ t: { ready: true } })),
            handle: handle || (async (_n, body) =>
                (body && typeof body === 'object' && 'id' in body)
                    ? { jsonrpc: '2.0', id: body.id, result: '0x1' }
                    : null),
        },
    });
    return {
        svc, warns,
        url: `http://127.0.0.1:${svc.port}`,
        metricsUrl: svc.metricsPort ? `http://127.0.0.1:${svc.metricsPort}` : null,
        stop: () => svc.close(),
    };
}
const post = (url, body) => httpJson(url, body, { method: 'POST' });
const metricsText = async (url) => {
    const res = await fetch(`${url}/metrics`);
    assert.equal(res.status, 200);
    return res.text();
};

// ------------------------------------------------------------------ config

test('config: legacy garden-infra YAML shape loads with defaults', () => {
    const legacy = [
        'server:',
        '  port: 4500',
        '  dbPath: "/app/data/cache.db"',
        '  logLevel: "debug"',
        'networks:',
        '  - name: "base-mainnet"',
        '    primary: "https://mainnet.base.org"',
        '    fallback: "https://fallback.example.org/rpc"',
        '  - name: "optimism-sepolia"',
        '    primary: "https://sepolia.optimism.io"',
        '    fallback: "https://op-sepolia.example.org"',
    ].join('\n');
    const cfg = normalizeConfig(yaml.load(legacy));
    assert.equal(cfg.server.port, 4500);
    assert.equal(cfg.server.dbPath, '/app/data/cache.db');
    assert.equal(cfg.server.logLevel, 'debug');
    assert.equal(cfg.server.metricsPort, 4510); // v1 metrics port default
    assert.equal(cfg.server.maxConcurrent, 500);
    assert.equal(cfg.networks.length, 2);
    assert.equal(cfg.networks[0].name, 'base-mainnet');
    assert.equal(cfg.networks[0].primary, 'https://mainnet.base.org');
    assert.equal(cfg.networks[0].fallback, 'https://fallback.example.org/rpc');
});

test('config: file loadConfig accepts the legacy shape; env overrides apply', () => {
    const dir = makeTmpDir();
    const p = writeConfig(dir, {
        server: { port: 4500, dbPath: path.join(dir, 'c.db'), logLevel: 'warn' },
        networks: [{ name: 'n', primary: 'https://a.example', fallback: 'https://b.example' }],
    });
    const saved = { METRICS_PORT: process.env.METRICS_PORT, MAX_SOCKETS: process.env.MAX_SOCKETS, CACHE_MAX_AGE: process.env.CACHE_MAX_AGE };
    process.env.METRICS_PORT = '4711';
    process.env.MAX_SOCKETS = '7';
    process.env.CACHE_MAX_AGE = '3';
    try {
        const cfg = loadConfig(p);
        assert.equal(cfg.server.metricsPort, 4711);
        assert.equal(cfg.server.maxSockets, 7);
        assert.equal(cfg.server.volatileTtlMs, 3000);
        assert.equal(cfg.networks[0].name, 'n');
    } finally {
        for (const [k, v] of Object.entries(saved)) {
            if (v === undefined) delete process.env[k]; else process.env[k] = v;
        }
    }
});

test('config: identical primary/fallback dedups to a sole upstream', () => {
    const cfg = normalizeConfig({ networks: [{ name: 'n', primary: 'https://a.example', fallback: 'https://a.example' }] });
    assert.equal(cfg.networks[0].fallback, undefined);
    assert.equal(cfg.networks[0].primary, 'https://a.example');
});

test('config: rejects non-http upstream URLs and never echoes credentials', () => {
    assert.throws(() => normalizeConfig({ networks: [{ name: 'x', primary: 'file:///etc/passwd' }] }),
        /must be an http\(s\) URL/);
    assert.throws(() => normalizeConfig({ networks: [{ name: 'x', primary: 'ftp://h/x' }] }),
        /http\(s\) URL/);
    for (const bad of ['not a url', 5, '']) {
        assert.throws(() => normalizeConfig({ networks: [{ name: 'x', primary: bad }] }));
    }
    // error text must not leak the submitted URL (may embed credentials)
    try {
        normalizeConfig({ networks: [{ name: 'x', primary: 'https://u:SUPERSECRET@h .bad' }] });
        assert.fail('expected throw');
    } catch (e) {
        assert.ok(!e.message.includes('SUPERSECRET'), `leaked: ${e.message}`);
    }
    // duplicate network names rejected
    assert.throws(() => normalizeConfig({
        networks: [
            { name: 'x', primary: 'https://a.example' },
            { name: 'x', fallback: 'https://b.example' },
        ],
    }), /duplicate network name/);
});

// ------------------------------------------------------------------ logger

test('logger: scrubText strips path/query/userinfo credentials', () => {
    assert.equal(
        scrubText('call https://user:pw@h.example/v2/SECRETKEY?t=1 failed'),
        'call https://h.example failed');
    assert.equal(scrubText('http://h/p/a/b?x=1'), 'http://h');
    assert.equal(scrubText('no urls here'), 'no urls here');
    const e = describeError(new Error('boom https://h.example/v2/KEY'));
    assert.ok(e.includes('https://h.example'), e);
    assert.ok(!e.includes('KEY'), e);
});

// ----------------------------------------------------------------- metrics

test('metrics: all v1 names registered and legacy series live', async () => {
    const m = new Metrics();
    m.request('n', 'eth_call', 'received');
    m.error('n', 'eth_call', 'rpc_error');
    m.latency('n', 'eth_call', 'primary', 0.02);
    m.cacheHit('n', 'eth_call');
    m.cacheMiss('n', 'eth_call');
    m.fallback('n', 'eth_call', 'missing_state');
    m.setInflight('n', 2);
    m.updateDbStats({ fileBytes: 99, evictions: { buckets: 3 }, diskFull: { events: 2, retries: 1 } });
    const text = await m.render();
    for (const name of [
        'rpc_requests_total', 'rpc_errors_total', 'rpc_latency_seconds',
        'rpc_cache_hits_total', 'rpc_cache_misses_total', 'rpc_fallback_events_total',
        'rpc_inflight_requests', 'rpc_db_file_bytes', 'rpc_db_evicted_total', 'rpc_db_disk_full_total',
    ]) {
        assert.ok(text.includes(name), `missing metric ${name}`);
    }
    // legacy label vocabularies preserved
    assert.match(text, /rpc_errors_total\{network="n",method="eth_call",error_type="rpc_error"\} 1/);
    assert.match(text, /rpc_requests_total\{network="n",method="eth_call",status="received"\} 1/);
    assert.match(text, /rpc_fallback_events_total\{network="n",method="eth_call",reason="missing_state"\} 1/);
    assert.match(text, /rpc_inflight_requests\{network="n"\} 2/);
    assert.match(text, /rpc_db_disk_full_total\{kind="events"\} 2/);
    assert.match(text, /rpc_db_disk_full_total\{kind="retries"\} 1/);
    // method labels are bounded: unknown method -> 'other'
    assert.equal(metricMethod('eth_call'), 'eth_call');
    assert.equal(metricMethod('eth_evilMethod'), 'other');
});

// ---------------------------------------------------------------- upstream

test('upstream: batch replies correlate by id, not position', async () => {
    const stub = await stubRpc((body, res) => {
        const items = Array.isArray(body) ? body : [body];
        const out = items.map(okReply).reverse();
        res.end(JSON.stringify(Array.isArray(body) ? out : out[0]));
    });
    try {
        const up = mkUp(stub.url);
        const res = await up.send([{ method: 'm_a' }, { method: 'm_b' }, { method: 'm_c' }]);
        assert.deepEqual(res.replies.map((r) => r.result), ['ok:m_a', 'ok:m_b', 'ok:m_c']);
        await up.close();
    } finally { await stub.close(); }
});

test('upstream: non-array 200 decomposes to singles; partial failure keeps siblings', async () => {
    const stub = await stubRpc((body, res) => {
        if (Array.isArray(body)) {
            // server ignored the envelope entirely
            res.end(JSON.stringify({ jsonrpc: '2.0', id: body[0].id, result: 'envelope' }));
            return;
        }
        if (body.method === 'bad') {
            res.writeHead(500).end('oops');
            return;
        }
        res.end(JSON.stringify(okReply(body)));
    });
    try {
        const up = mkUp(stub.url);
        const res = await up.send([{ method: 'a' }, { method: 'bad' }, { method: 'c' }]);
        assert.equal(up.supportsBatch, false);
        assert.equal(stub.seen.filter(Array.isArray).length, 1);
        assert.equal(stub.seen.length, 4); // 1 batch + all 3 elements as singles
        // successful siblings must not be dropped / replayed as envelope error
        assert.equal(res.replies[0].result, 'ok:a');
        assert.ok('error' in res.replies[1]);
        assert.equal(res.replies[2].result, 'ok:c');
        assert.equal(res.envelopeError, undefined);
        // sendRpc must therefore not throw
        const replies = await up.sendRpc([{ method: 'a' }, { method: 'bad' }]);
        assert.equal(replies[0].result, 'ok:a');
        assert.ok('error' in replies[1]);
        await up.close();
    } finally { await stub.close(); }
});

test('upstream: all-elements-failed still reports envelopeError', async () => {
    const stub = await stubRpc((body, res) => {
        if (Array.isArray(body)) { res.end(JSON.stringify({ id: 1, result: 'x' })); return; }
        res.writeHead(500).end('down');
    });
    try {
        const up = mkUp(stub.url);
        const res = await up.send([{ method: 'a' }, { method: 'b' }]);
        assert.ok(res.envelopeError, 'expected envelopeError');
        assert.equal(res.envelopeError.kind, 'server');
        await assert.rejects(up.sendRpc([{ method: 'a' }, { method: 'b' }]), /envelope failure/);
        await up.close();
    } finally { await stub.close(); }
});

test('upstream: shared deadline bounds the whole send, not per element', async () => {
    const stub = await stubRpc((body, res) => {
        if (Array.isArray(body)) { res.end(JSON.stringify({ id: 1, result: 'x' })); return; }
        // singles hang forever
    });
    try {
        const up = mkUp(stub.url, { timeoutMs: 350 });
        const t0 = Date.now();
        const res = await up.send([{ method: 'a' }, { method: 'b' }, { method: 'c' }]);
        const elapsed = Date.now() - t0;
        // 3 sequential singles x 350ms would take >1s; shared budget is ~350ms
        assert.ok(elapsed < 800, `send took ${elapsed}ms — per-element timeouts`);
        assert.ok(res.replies.every((r) => 'error' in r));
        assert.equal(res.envelopeError && res.envelopeError.kind, 'timeout');
        await up.close();
    } finally { await stub.close(); }
});

test('upstream: allowReplay:false never sends a multi-element envelope', async () => {
    const stub = await stubRpc((body, res) => {
        const items = Array.isArray(body) ? body : [body];
        const out = items.map(okReply);
        res.end(JSON.stringify(Array.isArray(body) ? out : out[0]));
    });
    try {
        const up = mkUp(stub.url);
        const res = await up.send(
            [{ method: 'eth_sendRawTransaction' }, { method: 'eth_sendRawTransaction' }],
            { allowReplay: false });
        assert.equal(stub.seen.length, 2);
        assert.ok(stub.seen.every((b) => !Array.isArray(b)), 'unsafe calls were batched');
        assert.ok(res.replies.every((r) => r.result === 'ok:eth_sendRawTransaction'));
        await up.close();
    } finally { await stub.close(); }
});

test('upstream: 413 decomposes to singles once', async () => {
    const stub = await stubRpc((body, res) => {
        if (Array.isArray(body)) { res.writeHead(413).end('too big'); return; }
        res.end(JSON.stringify(okReply(body)));
    });
    try {
        const up = mkUp(stub.url, { maxBatch: 8 });
        const res = await up.send([{ method: 'a' }, { method: 'b' }]);
        assert.equal(stub.seen.length, 3); // 1 batch + 2 singles
        assert.ok(res.replies.every((r) => typeof r.result === 'string'));
        await up.close();
    } finally { await stub.close(); }
});

test('rpc: synthetic kinds round-trip through classifyRpcError', () => {
    for (const kind of ['limit_results', 'limit_batch']) {
        const cls = classifyRpcError({ code: -32000, message: `upstream ${kind}`, data: { kind } });
        assert.equal(cls.kind, kind);
        assert.ok(cls.splittable, `${kind} must stay splittable`);
        assert.ok(cls.fallback, `${kind} must stay fallback-eligible`);
    }
    // reth hint still extracted
    const hint = classifyRpcError({ code: -32000, message: 'earliest available 123' });
    assert.equal(hint.kind, 'history_unavailable');
    assert.equal(hint.rethHint, 123);
});

// ------------------------------------------------------------------ routes

test('service: 404/200/204/health/metrics legacy surfaces', async (t) => {
    const { url, metricsUrl, stop } = await coreSvc();
    t.after(stop);

    // unknown network -> 404 + legacy body shape
    const notFound = await post(`${url}/nope`, { jsonrpc: '2.0', id: 1, method: 'eth_blockNumber' });
    assert.equal(notFound.status, 404);
    assert.deepEqual(notFound.json, { error: { code: -32602, message: 'Network not found in config' } });

    // single call
    const one = await post(`${url}/t`, { jsonrpc: '2.0', id: 7, method: 'eth_blockNumber', params: [] });
    assert.equal(one.status, 200);
    assert.equal(one.json.result, '0x1');

    // notification (no id) -> 204 no body
    const notify = await post(`${url}/t`, { jsonrpc: '2.0', method: 'eth_blockNumber', params: [] });
    assert.equal(notify.status, 204);

    // /health on the RPC port
    const health = await httpJson(`${url}/health`, undefined, { method: 'GET' });
    assert.equal(health.status, 200);
    assert.equal(health.json.status, 'OK');
    assert.equal(typeof health.json.pid, 'number');
    assert.deepEqual(health.json.networks, { t: { ready: true } });

    // /metrics on its own port carries v1 names
    const text = await metricsText(metricsUrl);
    for (const name of ['rpc_requests_total', 'rpc_errors_total', 'rpc_latency_seconds',
        'rpc_cache_hits_total', 'rpc_cache_misses_total', 'rpc_fallback_events_total']) {
        assert.ok(text.includes(name), `missing ${name}`);
    }
    assert.match(text, /rpc_db_file_bytes 42/);
});

test('service: 503 gate returns ERR.OVERLOADED and counts overloaded errors', async (t) => {
    let release;
    const gate = new Promise((r) => { release = r; });
    const { url, metricsUrl, stop } = await coreSvc({
        server: { maxConcurrent: 1 },
        handle: async (_n, body) => {
            await gate;
            return { jsonrpc: '2.0', id: (body && body.id) ?? null, result: '0x1' };
        },
    });
    t.after(stop);
    const first = post(`${url}/t`, { jsonrpc: '2.0', id: 1, method: 'eth_blockNumber' });
    await waitFor(async () => /rpc_inflight_requests\{network="t"\} 1/.test(await metricsText(metricsUrl)),
        { what: 'inflight gauge' });
    const second = await post(`${url}/t`, { jsonrpc: '2.0', id: 2, method: 'eth_getLogs' });
    assert.equal(second.status, 503);
    assert.equal(second.json.error.code, -32004); // ERR.OVERLOADED (consistent with proxy)
    release();
    const r1 = await first;
    assert.equal(r1.status, 200);
    const text = await metricsText(metricsUrl);
    assert.match(text, /rpc_errors_total\{network="t",method="eth_getLogs",error_type="overloaded"\} 1/);
});

test('service: wire error counting + credential scrubbing in responses/health', async (t) => {
    const { url, metricsUrl, stop } = await coreSvc({
        handle: async (_n, body) => {
            const items = Array.isArray(body) ? body : [body];
            const out = items.map((it) => ('id' in it
                ? { jsonrpc: '2.0', id: it.id, error: { code: -32000, message: 'fail https://u:k@up.example/v2/SECRET?q=1' } }
                : null)).filter(Boolean);
            return Array.isArray(body) ? out : out[0];
        },
        health: () => ({ t: { ready: false, error: 'boot https://h.example/v2/KEY down' } }),
    });
    t.after(stop);

    const r = await post(`${url}/t`, [
        { jsonrpc: '2.0', id: 1, method: 'eth_call', params: [] },
        { jsonrpc: '2.0', id: 2, method: 'eth_blockNumber' },
        { jsonrpc: '2.0', method: 'eth_getLogs' }, // notification: no reply
    ]);
    assert.equal(r.status, 200);
    const raw = JSON.stringify(r.json);
    assert.ok(!raw.includes('SECRET'), `response leaked credential: ${raw}`);
    assert.ok(raw.includes('https://up.example'), `scrubbed origin missing: ${raw}`);
    const text = await metricsText(metricsUrl);
    assert.match(text, /rpc_errors_total\{network="t",method="eth_call",error_type="rpc_error"\} 1/);
    assert.match(text, /rpc_errors_total\{network="t",method="eth_blockNumber",error_type="rpc_error"\} 1/);

    const health = await httpJson(`${url}/health`, undefined, { method: 'GET' });
    const herr = health.json.networks.t.error;
    assert.ok(!herr.includes('KEY'), `health leaked credential: ${herr}`);
    assert.ok(herr.includes('https://h.example'), herr);
});

test('service: WORKERS env tolerated with a deprecation warning', async (t) => {
    const saved = process.env.WORKERS;
    process.env.WORKERS = '2';
    try {
        const { warns, stop } = await coreSvc();
        t.after(stop);
        assert.ok(warns.some((w) => /WORKERS.*deprecated/i.test(w)), `warns: ${warns}`);
    } finally {
        if (saved === undefined) delete process.env.WORKERS; else process.env.WORKERS = saved;
    }
});

// -------------------------------------------------------------------- CLI

// Real built artifact: dist/index.js subprocess; verifies the CLI entry,
// config-path argv, WORKERS tolerance, db worker path, and signal drain.
for (const sig of ['SIGINT', 'SIGTERM']) {
    test(`CLI: ${sig} drains and exits 0`, { timeout: 60000 }, async (t) => {
        const port = await freePort();
        const svc = await startService({
            server: { port, logLevel: 'info', metricsPort: 0 },
            networks: [{ name: 't', primary: 'http://127.0.0.1:1/v2/SECRETKEY?token=abc' }],
        }, { spawn: true, env: { WORKERS: '2' } });
        t.after(() => svc.stop().catch(() => {}));
        svc.proc.kill(sig);
        await waitFor(() => svc.proc.exitCode !== null, { timeout: 25000, what: `${sig} exit` });
        assert.equal(svc.proc.exitCode, 0, `log:\n${svc.logText()}`);
        const log = svc.logText();
        assert.match(log, new RegExp(`${sig} received`));
        assert.match(log, /WORKERS.*deprecated/i);
        // credentials must never appear in logs
        assert.ok(!log.includes('SECRETKEY'), `log leaked secret:\n${log}`);
        await svc.stop();
    });
}

// --------------------------------------------------------------- secrets

test('secrets: bare credential fragments from configured URLs redacted', () => {
    const secrets = collectSecrets([
        'https://USERKEY9:PWKEY77@h.example/v2/BARETOKEN42/seg',
        'https://h2.example/rpc?token=XYZVAL88',
        'https://h3.example/plain',
        undefined,
    ]);
    for (const s of ['USERKEY9', 'PWKEY77', 'USERKEY9:PWKEY77', 'BARETOKEN42', 'XYZVAL88']) {
        assert.ok(secrets.includes(s), `missing candidate ${s}`);
    }
    // short/common non-credential segments are not collected
    for (const s of ['v2', 'seg', 'rpc', 'plain', 'h.example']) {
        assert.ok(!secrets.includes(s), `over-collected ${s}`);
    }
    const red = scrubSecrets('provider said BARETOKEN42 for token XYZVAL88 (USERKEY9)', secrets);
    assert.equal(red, 'provider said <redacted> for token <redacted> (<redacted>)');
    // eth_call-style revert data untouched (no matching secret)
    const hex = '0x08c379a0' + '0'.repeat(56);
    assert.equal(scrubSecrets(`execution reverted ${hex}`, secrets), `execution reverted ${hex}`);
    // percent-encoded secret is redacted in raw and decoded form
    const enc = collectSecrets(['https://h.example/v2/A%20BTOKEN7']);
    assert.ok(scrubSecrets('echo A%20BTOKEN7', enc).includes('<redacted>'));
    assert.ok(scrubSecrets('echo A BTOKEN7', enc).includes('<redacted>'));
    // short credentials: userinfo and credential-like query keys collect at a
    // lower floor; ordinary params and generic values keep the >=6 floor
    const short = collectSecrets(['https://u:p@h.example/r?key=abc&v=1&cx=xy']);
    assert.ok(short.includes('abc'), 'credential-like query value missed');
    assert.ok(short.includes('u:p'), 'userinfo pair missed');
    assert.ok(!short.includes('1'), 'ordinary query value over-collected');
    assert.ok(!short.includes('xy'), 'generic short query value over-collected');
    // Logger applies them to every line alongside URL scrubbing
    const logger = new Logger('error');
    logger.addSecretUrls(['https://h.example/v2/LOGTOKEN9']);
    const errs = [];
    const orig = console.error;
    console.error = (m) => errs.push(m);
    try {
        logger.error('upstream said "invalid key LOGTOKEN9" via https://h.example/v2/LOGTOKEN9');
    } finally { console.error = orig; }
    assert.equal(errs.length, 1);
    assert.ok(!errs[0].includes('LOGTOKEN9'), errs[0]);
});

test('service: bare provider tokens redacted in responses and health', async (t) => {
    const { url, stop } = await coreSvc({
        network: { name: 't', primary: 'http://u:PWKEY77@127.0.0.1:1/v2/BARETOKEN42?token=XYZVAL88' },
        handle: async (_n, body) => ({
            jsonrpc: '2.0', id: body.id,
            error: {
                code: -32000,
                message: 'key BARETOKEN42 rejected',
                // nested diagnostic object: string values AND keys must scrub
                data: {
                    originalError: {
                        message: 'nested BARETOKEN42 here',
                        data: { items: ['x', 'tok XYZVAL88'] },
                    },
                    'https://up.example/v2/BARETOKEN42?token=XYZVAL88': 'url-in-key',
                },
            },
        }),
        health: () => ({ t: { ready: false, error: 'boot failed PWKEY77' } }),
    });
    t.after(stop);
    const r = await post(`${url}/t`, { jsonrpc: '2.0', id: 1, method: 'eth_call', params: [] });
    const raw = JSON.stringify(r.json);
    assert.ok(!raw.includes('BARETOKEN42'), `response leaked path token: ${raw}`);
    assert.ok(!raw.includes('XYZVAL88'), `response leaked query token: ${raw}`);
    assert.ok(raw.includes('<redacted>'), raw);
    const health = await httpJson(`${url}/health`, undefined, { method: 'GET' });
    assert.ok(!health.json.networks.t.error.includes('PWKEY77'),
        `health leaked userinfo: ${health.json.networks.t.error}`);
});

test('service: deeply nested error.data cannot exhaust the scrub stack', async (t) => {
    let deep = 'tail BARETOKEN42';
    for (let i = 0; i < 500; i++) deep = { a: deep };
    const { url, stop } = await coreSvc({
        network: { name: 't', primary: 'http://127.0.0.1:1/v2/BARETOKEN42' },
        handle: async (_n, body) => ({
            jsonrpc: '2.0', id: body.id,
            error: { code: -32603, message: 'fail', data: deep },
        }),
    });
    t.after(stop);
    const r = await post(`${url}/t`, { jsonrpc: '2.0', id: 1, method: 'eth_call', params: [] });
    assert.equal(r.status, 200);
    const raw = JSON.stringify(r.json);
    assert.ok(!raw.includes('BARETOKEN42'), `deep token leaked: ${raw.slice(0, 400)}`);
});
