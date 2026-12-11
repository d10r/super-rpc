'use strict';
// Volatile-tier isolation: two networks sharing one ProxyService must never
// read each other's cached heads/state, and read-only volatile calls must
// retry across candidates and cache only briefly.
// Run: node --test test/volatile.test.cjs   (requires dist/ built)

const test = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const { ProxyService } = require('../dist/proxy.js');
const { Metrics } = require('../dist/metrics.js');
const { Logger } = require('../dist/logger.js');

const G_HASH = '0x' + 'ab'.repeat(32);
const F_HASH = '0x' + 'cd'.repeat(32);
const BLOCK0 = { number: '0x0', hash: G_HASH, parentHash: '0x' + '00'.repeat(32), transactions: [] };
const FINAL = { number: '0x8', hash: F_HASH, parentHash: G_HASH, transactions: [] };

const noopDb = () => ({
    ready: Promise.resolve(),
    pointGet: async () => undefined,
    pointPut: async () => undefined,
    headerGet: async () => undefined,
    headerPut: async () => {},
    metaGet: async () => undefined,
    metaPut: async () => {},
    close: async () => {},
});

function fakeUpstream({ chainId, head }) {
    const counts = {};
    const server = http.createServer((req, res) => {
        let body = '';
        req.on('data', c => { body += c; });
        req.on('end', () => {
            const items = JSON.parse(body);
            const arr = Array.isArray(items) ? items : [items];
            const replies = arr.map(m => {
                counts[m.method] = (counts[m.method] || 0) + 1;
                const ok = (v) => ({ jsonrpc: '2.0', id: m.id, result: v });
                if (m.method === 'eth_chainId') return ok(chainId);
                if (m.method === 'net_version') return ok(String(parseInt(chainId, 16)));
                if (m.method === 'eth_blockNumber') return ok(head);
                if (m.method === 'eth_gasPrice') return ok('0x3b9aca00');
                if (m.method === 'eth_getBlockByNumber') {
                    const tag = m.params?.[0];
                    if (tag === 'finalized' || tag === 'safe') return ok(FINAL);
                    if (tag === '0x0' || tag === 'earliest') return ok(BLOCK0);
                    if (tag === 'latest' || tag === 'pending') return ok(FINAL);
                    return ok(FINAL);
                }
                return { jsonrpc: '2.0', id: m.id, error: { code: -32601, message: 'the method does not exist' } };
            });
            res.setHeader('content-type', 'application/json');
            res.end(JSON.stringify(Array.isArray(items) ? replies : replies[0]));
        });
    });
    return new Promise((resolve) => {
        server.listen(0, '127.0.0.1', () => resolve({
            url: `http://127.0.0.1:${server.address().port}`,
            counts,
            close: () => new Promise(r => server.close(r)),
        }));
    });
}

function svc(nets) {
    return new ProxyService(nets, noopDb(), new Metrics(), new Logger('none'), { server: {} });
}

test('volatile reads are namespaced per network (no cross-net head leak)', async (t) => {
    const u1 = await fakeUpstream({ chainId: '0x1', head: '0x100' });
    const u2 = await fakeUpstream({ chainId: '0x1', head: '0x200' });
    t.after(async () => { await u1.close(); await u2.close(); });
    const p = svc([
        { name: 'n1', primary: u1.url },
        { name: 'n2', primary: u2.url },
    ]);
    t.after(() => p.close());
    await p.ready();

    // bootstrap head polls are control traffic — baseline counts after ready
    // so the assertions pin client-serving behavior, not wiring details
    const b1 = u1.counts.eth_blockNumber, b2 = u2.counts.eth_blockNumber;
    const r1 = await p.handle('n1', { jsonrpc: '2.0', id: 1, method: 'eth_blockNumber' });
    const r2 = await p.handle('n2', { jsonrpc: '2.0', id: 2, method: 'eth_blockNumber' });
    assert.equal(r1.result, '0x100', 'n1 head must come from n1 upstream');
    assert.equal(r2.result, '0x200', 'n2 head must NOT reuse n1 cached head');
    assert.equal(u1.counts.eth_blockNumber, b1 + 1, 'first n1 read is a client miss');
    assert.equal(u2.counts.eth_blockNumber, b2 + 1, 'first n2 read is a client miss');

    // a second call hits the per-net volatile cache, not the upstream again
    const r1b = await p.handle('n1', { jsonrpc: '2.0', id: 3, method: 'eth_blockNumber' });
    assert.equal(r1b.result, '0x100');
    assert.equal(u1.counts.eth_blockNumber, b1 + 1, 'n1 blockNumber served from volatile cache');
    assert.equal(u2.counts.eth_blockNumber, b2 + 1);
});

test('eth_gasPrice goes through the volatile tier and is cached per net', async (t) => {
    const u1 = await fakeUpstream({ chainId: '0x1', head: '0x40' });
    const p = svc([{ name: 'n1', primary: u1.url }]);
    t.after(async () => { await u1.close(); await p.close(); });
    await p.ready();
    const a = await p.handle('n1', { jsonrpc: '2.0', id: 1, method: 'eth_gasPrice' });
    const b = await p.handle('n1', { jsonrpc: '2.0', id: 2, method: 'eth_gasPrice' });
    assert.equal(a.result, '0x3b9aca00');
    assert.equal(b.result, '0x3b9aca00');
    assert.equal(u1.counts.eth_gasPrice, 1, 'gasPrice cached in volatile tier');
});

test('unfinalized numeric-height reads are NOT cached (reorg alias safety)', async (t) => {
    const u1 = await fakeUpstream({ chainId: '0x1', head: '0x40' });
    const p = svc([{ name: 'n1', primary: u1.url }]);
    t.after(async () => { await u1.close(); await p.close(); });
    await p.ready();
    // finalized F=8 (mock), so height 0x30 is unfinalized -> must not cache
    const call = { jsonrpc: '2.0', id: 1, method: 'eth_getBalance', params: ['0x' + '11'.repeat(20), '0x30'] };
    await p.handle('n1', call);
    await p.handle('n1', { ...call, id: 2 });
    // upstream got the method -32601 both times (uncached forward)
    assert.equal(u1.counts.eth_getBalance, 2, 'unfinalized numeric read must not hit volatile cache');
});
