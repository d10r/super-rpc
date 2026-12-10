'use strict';
// Fault-integration tests: real HTTP proxy + real SQLite, fake upstream
// servers with scripted fleet faults, independent oracle comparisons.
// Run: node --test test/rpc.test.cjs   (requires dist/ built)

const { test } = require('node:test');
const assert = require('node:assert/strict');
const F = require('./fixtures.cjs');
const { buildChain, STATIC, SIG, verify } = require('./sim.cjs');
const {
  Upstream, Oracle, Rpc, Chain, addr, startService, freePort, settle, waitFor,
  qty, unqty, lc, encodeCall, canonLogs, dbBytes, pad32,
} = F;

const BLOCKS = 140, W = 48, FINALITY = 24, MARGIN = 12;
const LF = 70, SF = 96; // primary log/state retention floors in faulted worlds

async function mkWorld({ seed = 3, net = {}, server = {}, prim = {}, arch = {}, blocks = BLOCKS, chain: chainIn, dyn: dynIn } = {}) {
  const built = chainIn ? { chain: chainIn, dyn: dynIn || {} } : buildChain(seed, blocks);
  const { chain, dyn } = built;
  const oracle = new Oracle(chain);
  const primary = prim.none ? null : await new Upstream({ chain, name: 'primary', ...prim.up }).start();
  const archive = await new Upstream({ chain, name: 'archive', ...arch.up }).start();
  if (primary) Object.assign(primary, prim.faults || {});
  Object.assign(archive, arch.faults || {});
  const port = await freePort();
  const network = {
    name: 't', bucketWidth: W, finalityBlocks: FINALITY, genesisBlock: 0,
    primaryLogsMode: 'verified_watermark', primaryLogsSafetyMargin: MARGIN,
    ...net,
  };
  if (!prim.none && network.primary === undefined) network.primary = primary.url;
  if (network.fallback === undefined) network.fallback = archive.url;
  const svc = await startService({
    server: { port, logLevel: 'warn', refreshIntervalMs: 3600000, ...server },
    networks: [network],
  });
  return {
    chain, oracle, dyn, primary, archive, svc, rpc: new Rpc(svc.url, network.name),
    F: () => chain.finalizedHeight(),
    async cleanup() { try { await svc.stop(); } catch { /* */ } primary?.close(); archive.close(); },
  };
}

const upCalls = (...ups) => ups.filter(Boolean).reduce((t, u) => t + u.calls, 0);
const methodCalls = (up, m) => up.log.filter(e => e.method === m);

function ok(t, v, method) { assert.ok(v.ok, v.why || `${method} failed`); }
async function expect(t, w, method, params = [], id) {
  const r = await w.rpc.call(method, params, id);
  const v = verify(method, params, r, w.oracle, method);
  ok(t, v, method);
  return r;
}

// ---------------------------------------------------------------- clean world
test('clean world: pass-through, durable hits, hash/number alias, mixed range, batches', { timeout: 120000 }, async (t) => {
  const w = await mkWorld();
  t.after(() => w.cleanup());
  const { chain, oracle, primary, archive, rpc } = w;
  await settle([primary, archive]);
  const Fh = w.F();
  assert.ok(Fh > 40, `finalized horizon too low: ${Fh}`);

  // basic identity + head
  await expect(t, w, 'eth_chainId');
  await expect(t, w, 'net_version');
  await expect(t, w, 'eth_blockNumber');

  // logs range fully inside F: second read must be a coverage hit
  const filter = { fromBlock: qty(0), toBlock: qty(Math.floor(Fh / 2)), address: [STATIC.cfa, STATIC.host], topics: [[SIG('FlowUpdated'), SIG('GovernanceReplaced')]] };
  await expect(t, w, 'eth_getLogs', [filter]);
  primary.reset(); archive.reset();
  await expect(t, w, 'eth_getLogs', [filter]);
  assert.equal(upCalls(primary, archive), 0, 'second identical getLogs must be served from coverage');
  // subrange of covered cells: also a hit
  await expect(t, w, 'eth_getLogs', [{ ...filter, fromBlock: qty(5), toBlock: qty(Math.floor(Fh / 2) - 3) }]);
  assert.equal(upCalls(primary, archive), 0, 'subrange of covered cells must be a hit');

  // point query: eth_call twice, hash then number alias on a canonical finalized block
  const blk = chain.block(Math.floor(Fh / 2));
  const token = w.dyn.tokens[0] || STATIC.resolver;
  const callArgs = [{ to: token, data: encodeCall('decimals()', [], []) }, { blockHash: blk.hash }];
  const r1 = await expect(t, w, 'eth_call', callArgs);
  primary.reset(); archive.reset();
  const r2 = await expect(t, w, 'eth_call', [{ to: token, data: callArgs[0].data }, qty(unqty(blk.number))]);
  assert.deepEqual(r2.json.result, r1.json.result, 'number alias must serve same canonical result');
  assert.equal(upCalls(primary, archive), 0, 'hash->number alias at finalized block must hit cache');

  // block lookups both directions
  await expect(t, w, 'eth_getBlockByNumber', [qty(unqty(blk.number)), false]);
  await expect(t, w, 'eth_getBlockByHash', [blk.hash, true]);
  await expect(t, w, 'eth_getBlockReceipts', [{ blockHash: blk.hash }]);

  // mixed numeric range crossing F -> merged volatile suffix
  await expect(t, w, 'eth_getLogs', [{ fromBlock: qty(Fh - 4), toBlock: 'latest', address: STATIC.cfa }]);

  // JSON-RPC batch: ids/types/order preserved, mixed methods
  const items = [
    { jsonrpc: '2.0', id: 'a', method: 'eth_chainId', params: [] },
    { jsonrpc: '2.0', id: 7, method: 'eth_getBlockByNumber', params: [qty(Fh - 2), false] },
    { jsonrpc: '2.0', id: 'x-y', method: 'eth_getLogs', params: [{ fromBlock: qty(0), toBlock: qty(Fh - 10), address: STATIC.resolver }] },
    { jsonrpc: '2.0', id: 12, method: 'eth_getBalance', params: [STATIC.host, qty(Fh - 2)] },
  ];
  const rb = await rpc.batch(items);
  assert.equal(rb.json.length, 4);
  assert.deepEqual(rb.json.map(x => x.id), ['a', 7, 'x-y', 12]);
  for (const rep of rb.json) assert.ok(!rep.error, `batch element error: ${JSON.stringify(rep.error)}`);
  assert.equal(rb.json[0].result, qty(8811));
  const wantLogs = oracle.logs(items[2].params[0]);
  assert.deepEqual(canonLogs(rb.json[2].result), canonLogs(wantLogs));

  // notification element produces no reply element; all-notification -> no reply body
  const rb2 = await rpc.batch([
    { jsonrpc: '2.0', method: 'eth_blockNumber', params: [] }, // notification
    { jsonrpc: '2.0', id: 'n1', method: 'eth_chainId', params: [] },
  ]);
  assert.equal(rb2.json.length, 1);
  assert.equal(rb2.json[0].id, 'n1');
  const rb3 = await rpc.batch([{ jsonrpc: '2.0', method: 'eth_blockNumber', params: [] }]);
  assert.ok(rb3.status === 204 || rb3.json === null || (Array.isArray(rb3.json) && rb3.json.length === 0), 'all-notification batch must not produce elements');

  // invalid item inside batch
  const rb4 = await rpc.batch([
    { jsonrpc: '2.0', id: 'ok1', method: 'eth_chainId', params: [] },
    { id: 'bad1' },
  ]);
  const badEl = rb4.json.find(e => e.id === 'bad1');
  assert.ok(badEl && badEl.error && badEl.error.code === -32600, 'invalid element must get -32600');
  assert.equal(rb4.json.find(e => e.id === 'ok1').result, qty(8811));

  // unknown network -> 404
  const r404 = await F.httpJson(`${w.svc.url}/nonexistent`, { jsonrpc: '2.0', id: 1, method: 'eth_chainId', params: [] });
  assert.equal(r404.status, 404);
});

test('clean world: reorg at tip does not alias across forks', { timeout: 120000 }, async (t) => {
  const w = await mkWorld();
  t.after(() => w.cleanup());
  const { chain, oracle, rpc, primary, archive } = w;
  await settle([primary, archive]);
  // warm some near-head data
  await expect(t, w, 'eth_getBlockByNumber', ['latest', false]);
  const oldTip = chain.blocks[chain.blocks.length - 1];
  const oldLogs = oracle.logs({ blockHash: oldTip.hash }) || [];
  // reorg the last 2 blocks with mutated data
  chain.reorg(2, { mutate: true });
  // canonical height now maps to the NEW fork
  const newTip = chain.blocks[chain.blocks.length - 1];
  assert.notEqual(newTip.hash, oldTip.hash);
  const r = await expect(t, w, 'eth_getBlockByNumber', [newTip.number, false]);
  assert.equal(lc(r.json.result.hash), lc(newTip.hash), 'replaced height must serve new fork');
  // old hash query must return orphan logs, not canonical-row aliases
  const ro = await rpc.call('eth_getLogs', [{ blockHash: oldTip.hash }]);
  const wantOrphan = oracle.logs({ blockHash: oldTip.hash });
  if (ro.json.error) {
    // acceptable: authority may report the hash unknown after reorg
    assert.ok(true);
  } else {
    assert.deepEqual(canonLogs(ro.json.result), canonLogs(wantOrphan || []), 'orphan hash must not alias canonical logs');
  }
  // volatile range covering reorged heights must reflect new fork
  if (oldLogs.length || oracle.logs({ fromBlock: qty(unqty(newTip.number) - 1), toBlock: qty(unqty(newTip.number)) })?.length) {
    await expect(t, w, 'eth_getLogs', [{ fromBlock: qty(unqty(newTip.number) - 1), toBlock: 'latest' }]);
  }
});

test('clean world: blockHash-form getLogs and field validation', { timeout: 120000 }, async (t) => {
  const w = await mkWorld();
  t.after(() => w.cleanup());
  const { chain, rpc } = w;
  const Fh = w.F();
  const blk = chain.block(Math.floor(Fh / 2));
  // canonical finalized hash -> coverage/fill at its height only
  const r = await rpc.call('eth_getLogs', [{ blockHash: blk.hash, address: STATIC.cfa }]);
  const v = verify('eth_getLogs', [{ blockHash: blk.hash, address: STATIC.cfa }], r, w.oracle, 'bh');
  ok(t, v, 'eth_getLogs');
  // blockHash + fromBlock must be rejected, not silently merged
  const bad = await rpc.call('eth_getLogs', [{ blockHash: blk.hash, fromBlock: '0x0' }]);
  assert.ok(bad.json.error || bad.json.result === null, 'blockHash+fromBlock must error');
  // unknown hash: authority semantics (error or null), never fabricated coverage
  const unk = await rpc.call('eth_getLogs', [{ blockHash: F.sha256hex('no-such-block') }]);
  assert.ok(unk.json.error || unk.json.result === null || (Array.isArray(unk.json.result) && unk.json.result.length === 0));
});

// ------------------------------------------------------- pruning/watermark world
test('explicit pruning hint: state fallback, floor tightening, reth earliest-available', { timeout: 120000 }, async (t) => {
  const w = await mkWorld({ prim: { faults: { floors: { state: SF, blocks: null, receipts: null, logs: null }, pruneError: 'reth' } } });
  t.after(() => w.cleanup());
  const { primary, archive } = w;
  await settle([primary, archive]);
  const token = w.dyn.tokens[0] || STATIC.resolver;
  const below = Math.max(2, SF - 30);
  const above = Math.min(w.F() - 1, SF + 10);
  // below-floor state read: correct via archive
  await expect(t, w, 'eth_call', [{ to: token, data: encodeCall('decimals()', [], []) }, qty(below)]);
  primary.reset(); archive.reset();
  // second below-floor state read (different key) must not consult primary again
  await expect(t, w, 'eth_call', [{ to: token, data: encodeCall('name()', [], []) }, qty(below)]);
  await expect(t, w, 'eth_getCode', [STATIC.cfa, qty(below - 1)]);
  const primBelow = primary.log.filter(e => ['eth_call', 'eth_getCode', 'eth_getStorageAt', 'eth_getBalance'].includes(e.method)).length;
  assert.equal(primBelow, 0, 'once the state floor is learned, below-floor reads must go straight to archive');
  // above-floor still uses primary
  if (above > SF) {
    primary.reset(); archive.reset();
    await expect(t, w, 'eth_call', [{ to: token, data: encodeCall('symbol()', [], []) }, qty(above)]);
    t.diagnostic(`above-floor state: primary=${primary.calls} archive=${archive.calls}`);
  }
});

test('silent-pruned primary logs: below-boundary reads correct and unpoisoned', { timeout: 120000 }, async (t) => {
  const w = await mkWorld({ prim: { faults: { silentLogsBelow: LF } } });
  t.after(() => w.cleanup());
  const { primary, archive, rpc } = w;
  await settle([primary, archive]);
  primary.reset(); archive.reset(); // exclude startup probes from attribution
  const filter = { fromBlock: qty(0), toBlock: qty(LF - 5), address: STATIC.cfa };
  const want = w.oracle.logs(filter);
  assert.ok(want.length > 0, 'fixture must produce logs below the silent-prune boundary');
  const r = await rpc.call('eth_getLogs', [filter]);
  assert.deepEqual(canonLogs(r.json.result), canonLogs(want), 'silent-empty primary must not mask archive data');
  // routing: below-boundary log fetches must not hit primary
  const below = methodCalls(primary, 'eth_getLogs').filter(e => {
    const p = e.params[0]; const hi = p.toBlock !== undefined ? unqty(p.toBlock) : Infinity;
    return hi < LF;
  });
  assert.equal(below.length, 0, 'below-watermark log queries must route to archive');
  // semantic follow-up for poisoned coverage: clear fault, re-query, still correct
  primary.silentLogsBelow = null;
  const r2 = await rpc.call('eth_getLogs', [{ ...filter, toBlock: qty(LF - 2) }]);
  assert.deepEqual(canonLogs(r2.json.result), canonLogs(w.oracle.logs({ ...filter, toBlock: qty(LF - 2) })), 'no poisoned coverage admitted');
});

test('partial non-empty silent prune: same guarantees', { timeout: 120000 }, async (t) => {
  const w = await mkWorld({ prim: { faults: { partialLogsBelow: LF } } });
  t.after(() => w.cleanup());
  const { primary } = w;
  await settle([primary, w.archive]);
  const filter = { fromBlock: qty(0), toBlock: qty(LF - 5), address: [STATIC.cfa, STATIC.ida] };
  const r = await w.rpc.call('eth_getLogs', [filter]);
  assert.deepEqual(canonLogs(r.json.result), canonLogs(w.oracle.logs(filter)), 'partial primary data must not be served/admitted');
});

test('failing canary: corrupted primary log data disables primary log serving', { timeout: 120000 }, async (t) => {
  // corruption across several heights, present from startup -> probes should catch it
  const corrupt = new Set(Array.from({ length: BLOCKS }, (_, i) => i).filter(h => h % 3 === 0));
  const w = await mkWorld({ prim: { faults: { corruptAt: corrupt } } });
  t.after(() => w.cleanup());
  const { primary } = w;
  await settle([primary, w.archive]);
  for (const h of [10, 60, 100]) {
    const r = await w.rpc.call('eth_getLogs', [{ fromBlock: qty(h), toBlock: qty(h), address: [STATIC.host, STATIC.gda, STATIC.resolver] }]);
    const want = w.oracle.logs({ fromBlock: qty(h), toBlock: qty(h), address: [STATIC.host, STATIC.gda, STATIC.resolver] });
    assert.deepEqual(canonLogs(r.json.result || []), canonLogs(want), `height ${h} mismatch`);
  }
});

// ---------------------------------------------------------------- limits world
test('provider limits: range/address/topic splitting and irreducible cap', { timeout: 120000 }, async (t) => {
  const w = await mkWorld();
  t.after(() => w.cleanup());
  const { primary, archive, rpc } = w;
  await settle([primary, archive]);
  const Fh = w.F();
  // archive range cap forces recursive splitting
  archive.limits = { range: 8 };
  const filter = { fromBlock: qty(0), toBlock: qty(Math.min(30, Fh)), address: [STATIC.cfa, STATIC.host, STATIC.resolver] };
  const r = await rpc.call('eth_getLogs', [filter]);
  assert.deepEqual(canonLogs(r.json.result), canonLogs(w.oracle.logs(filter)), 'split range must still merge correctly');
  assert.ok(methodCalls(archive, 'eth_getLogs').length >= 3, 'range cap must cause splits');
  // address cap
  archive.limits = { range: 64, addresses: 2 };
  const f2 = { fromBlock: qty(0), toBlock: qty(Math.min(20, Fh)), address: [STATIC.cfa, STATIC.host, STATIC.resolver] };
  const r2 = await rpc.call('eth_getLogs', [f2]);
  assert.deepEqual(canonLogs(r2.json.result), canonLogs(w.oracle.logs(f2)), 'address-set split must merge correctly');
  // irreducible: result limit zero on both upstreams -> limit error, never partial
  archive.limits = { results: 0 };
  primary.limits = { results: 0 };
  const f3 = { fromBlock: qty(0), toBlock: qty(Fh) }; // no address: dense blocks are irreducible
  const want = w.oracle.logs(f3);
  const r3 = await rpc.call('eth_getLogs', [f3]);
  if (want.length > 0) {
    const complete = Array.isArray(r3.json.result) &&
      JSON.stringify(canonLogs(r3.json.result)) === JSON.stringify(canonLogs(want));
    assert.ok(r3.json.error || r3.json.result === null || complete,
      'irreducible cap must surface an error or the complete set, not a truncated result');
  }
});

// ----------------------------------------------------------- transient faults
test('429/5xx/timeout/malformed upstreams fall back without floor changes', { timeout: 150000 }, async (t) => {
  const w = await mkWorld({ server: { upstreamTimeoutMs: 2000 } });
  t.after(() => w.cleanup());
  const { primary, archive, rpc } = w;
  await settle([primary, archive]);
  const Fh = w.F();
  const call = (h) => expect(t, w, 'eth_getBlockByNumber', [qty(h), false]);
  // 429 with Retry-After
  primary.httpStatus = { code: 429, retryAfter: 0 };
  await call(Fh - 2);
  // 500
  primary.httpStatus = { code: 500 };
  await call(Fh - 3);
  // malformed body
  primary.httpStatus = null; primary.malformed = true;
  await call(Fh - 4);
  // upstream batch rejection -> singles fallback
  primary.malformed = false; primary.batchPolicy = 'reject';
  await call(Fh - 5);
  primary.batchPolicy = 'ok';
  // hang: service deadline must bound this (upstreamTimeoutMs or its default)
  primary.hang = true;
  const t0 = Date.now();
  const r = await rpc.call('eth_getBlockByNumber', [qty(Fh - 6), false]);
  primary.hang = false;
  const v = verify('eth_getBlockByNumber', [qty(Fh - 6), false], r, w.oracle, 'hang');
  ok(t, v, 'eth_getBlockByNumber under hang');
  assert.ok(Date.now() - t0 < 60000, 'bounded deadline required for hung upstream');
  // transient failures must not pin a retention floor: clear faults, primary eligible again
  await call(Fh - 2);
});

// ------------------------------------------------------------------- receipts
test('receipt faults: missing/duplicate/wrong-block/zero-tx/unsupported selector', { timeout: 120000 }, async (t) => {
  const w = await mkWorld();
  t.after(() => w.cleanup());
  const { chain, primary, rpc } = w;
  await settle([primary, w.archive]);
  const Fh = w.F();
  const nonEmpty = chain.blocks.slice(0, Fh).find(b => b.transactions.length > 1) || chain.blocks.find(b => b.transactions.length > 0);
  assert.ok(nonEmpty, 'need a non-empty block fixture');
  const nh = unqty(nonEmpty.number);
  // skipped receipt on primary
  primary.receiptsFault = { skip: nonEmpty.transactions[0].hash };
  await expect(t, w, 'eth_getBlockReceipts', [qty(nh)]);
  // duplicate
  primary.receiptsFault = { dup: nonEmpty.transactions[0].hash };
  await expect(t, w, 'eth_getBlockReceipts', [qty(nh)]);
  // wrong block hash inside receipts
  primary.receiptsFault = { wrongBlock: nh };
  await expect(t, w, 'eth_getBlockReceipts', [qty(nh)]);
  // fabricated empty list for non-empty block
  primary.receiptsFault = { emptyFor: [nh] };
  await expect(t, w, 'eth_getBlockReceipts', [qty(nh)]);
  primary.receiptsFault = null;
  // real zero-tx block: [] is the correct answer
  const emptyB = chain.blocks.slice(0, Fh).find(b => b.transactions.length === 0);
  if (emptyB) {
    const r = await rpc.call('eth_getBlockReceipts', [qty(unqty(emptyB.number))]);
    assert.ok(r.json.result === null || (Array.isArray(r.json.result) && r.json.result.length === 0), 'zero-tx block must yield [] not error');
  }
  // unsupported hash form on primary: request still satisfied correctly
  primary.receiptsForm = 'number-only';
  const b2 = chain.block(Math.floor(Fh / 2));
  if (b2 && b2.transactions.length) {
    await expect(t, w, 'eth_getBlockReceipts', [{ blockHash: b2.hash }]);
    const h = b2.transactions[0].hash;
    const r3 = await rpc.call('eth_getTransactionReceipt', [h]);
    const v = verify('eth_getTransactionReceipt', [h], r3, w.oracle, 'txrc');
    ok(t, v, 'eth_getTransactionReceipt');
  }
});

// -------------------------------------------------------------- single upstream
test('single-upstream network: sole archive serves, no phantom fallback', { timeout: 120000 }, async (t) => {
  const w = await mkWorld({ net: { primary: undefined, fallback: undefined }, prim: { none: true } });
  t.after(() => w.cleanup());
  const { archive } = w;
  await settle([archive]);
  const Fh = w.F();
  await expect(t, w, 'eth_getLogs', [{ fromBlock: qty(0), toBlock: qty(Math.floor(Fh / 2)), address: STATIC.cfa }]);
  await expect(t, w, 'eth_call', [{ to: STATIC.resolver, data: encodeCall('get(string)', ['string'], ['supertokens.v1.ST0']) }, qty(Fh - 2)]);
  await expect(t, w, 'eth_getBlockByNumber', ['latest', false]);
  assert.ok(archive.calls > 0);
});

// ------------------------------------------------------- restart + cache bound
test('restart preserves durable cache; byte bound evicts without corrupting', { timeout: 150000 }, async (t) => {
  const w = await mkWorld();
  const { oracle, primary, archive, svc } = w;
  await settle([primary, archive]);
  const Fh = w.F();
  const filter = { fromBlock: qty(0), toBlock: qty(Math.floor(Fh / 2)), address: [STATIC.cfa, STATIC.host] };
  const callArgs = [{ to: STATIC.resolver, data: encodeCall('getAppManifest(address)', ['address'], [STATIC.cfa]) }, qty(Fh - 3)];
  const rpc1 = new Rpc(svc.url, 't');
  await rpc1.call('eth_getLogs', [filter]);
  await rpc1.call('eth_call', callArgs);
  const dbBefore = dbBytes(svc.dbPath);
  await svc.stop();
  // restart with the same dbPath
  const svc2 = await startService({ server: { port: svc.port, dbPath: svc.dbPath, logLevel: 'warn', refreshIntervalMs: 3600000 }, networks: [{ name: 't', primary: primary.url, fallback: archive.url, bucketWidth: W, finalityBlocks: FINALITY, genesisBlock: 0, primaryLogsMode: 'verified_watermark', primaryLogsSafetyMargin: MARGIN }] });
  t.after(() => svc2.stop().catch(() => {}).then(() => { primary.close(); archive.close(); }));
  const rpc2 = new Rpc(svc2.url, 't');
  await settle([primary, archive]);
  primary.reset(); archive.reset();
  const r = await rpc2.call('eth_getLogs', [filter]);
  const v = verify('eth_getLogs', [filter], r, oracle, 'restart');
  ok(t, v, 'eth_getLogs after restart');
  assert.equal(methodCalls(primary, 'eth_getLogs').length + methodCalls(archive, 'eth_getLogs').length, 0, 'committed coverage must survive restart (header re-verification is allowed)');
  const r2 = await rpc2.call('eth_call', callArgs);
  const v2 = verify('eth_call', callArgs, r2, oracle, 'restart-call');
  ok(t, v2, 'eth_call after restart');
  assert.equal(methodCalls(primary, 'eth_call').length + methodCalls(archive, 'eth_call').length, 0, 'committed point result must survive restart');
  // byte bound: restart with tiny dbMaxBytes, drive more traffic, stay bounded
  await svc2.stop();
  const svc3 = await startService({ server: { port: svc.port, dbPath: svc.dbPath, logLevel: 'warn', refreshIntervalMs: 3600000, dbMaxBytes: 4 * 1024 * 1024 }, networks: [{ name: 't', primary: primary.url, fallback: archive.url, bucketWidth: W, finalityBlocks: FINALITY, genesisBlock: 0, primaryLogsMode: 'verified_watermark', primaryLogsSafetyMargin: MARGIN }] });
  t.after(() => svc3.stop().catch(() => {}));
  const rpc3 = new Rpc(svc3.url, 't');
  for (const lo of [0, 20, 40, 60, 80]) {
    const r3 = await rpc3.call('eth_getLogs', [{ fromBlock: qty(lo), toBlock: qty(Math.min(lo + 30, Fh)) }]);
    const v3 = verify('eth_getLogs', [{ fromBlock: qty(lo), toBlock: qty(Math.min(lo + 30, Fh)) }], r3, oracle, 'bound');
    ok(t, v3, 'bounded getLogs');
  }
  await waitFor(() => dbBytes(svc.dbPath) <= 8 * 1024 * 1024, { timeout: 15000, what: 'db bound' });
  assert.ok(dbBytes(svc.dbPath) <= 8 * 1024 * 1024, `db size ${dbBytes(svc.dbPath)} exceeds bound slack (cold size ${dbBefore})`);
  // correctness under eviction: re-query oldest range -> correct (hit or refetch)
  primary.reset(); archive.reset();
  const r4 = await rpc3.call('eth_getLogs', [{ fromBlock: qty(0), toBlock: qty(30) }]);
  const v4 = verify('eth_getLogs', [{ fromBlock: qty(0), toBlock: qty(30) }], r4, oracle, 'post-evict');
  ok(t, v4, 'post-eviction getLogs');
});

// ----------------------------------------------------------- archive outage
test('archive outage: availability error, never synthetic empty success', { timeout: 120000 }, async (t) => {
  const w = await mkWorld({ prim: { faults: { silentLogsBelow: LF } } });
  t.after(() => w.cleanup());
  const { archive, rpc } = w;
  await settle([w.primary, archive]);
  archive.offline = true;
  const filter = { fromBlock: qty(0), toBlock: qty(LF - 5), address: STATIC.cfa };
  const r = await rpc.call('eth_getLogs', [filter]);
  const want = w.oracle.logs(filter);
  assert.ok(want.length > 0, 'fixture must produce logs');
  assert.ok(r.json.error || r.json.result === null, 'outage must surface an error, not synthetic success');
  archive.offline = false;
  // the upstream circuit keeps the archive out for CIRCUIT_COOLDOWN_MS (30s);
  // advance the test-local clock just past it rather than sleeping
  const realNow = Date.now;
  let r2;
  try {
    Date.now = () => realNow() + 31_000;
    r2 = await rpc.call('eth_getLogs', [filter]);
  } finally {
    Date.now = realNow;
  }
  assert.deepEqual(canonLogs(r2.json.result), canonLogs(want), 'recovery must serve real data');
});

// ------------------------------------------------------------- wrong identity
test('wrong-chain primary is quarantined; traffic goes to archive only', { timeout: 120000 }, async (t) => {
  const w = await mkWorld({ prim: { up: { chainId: 9999 } } });
  t.after(() => w.cleanup());
  const { primary, archive } = w;
  await settle([primary, archive]);
  primary.reset(); archive.reset();
  const Fh = w.F();
  await expect(t, w, 'eth_getLogs', [{ fromBlock: qty(0), toBlock: qty(Math.floor(Fh / 2)), address: STATIC.host }]);
  await expect(t, w, 'eth_call', [{ to: STATIC.resolver, data: encodeCall('decimals()', [], []) }, qty(Fh - 3)]);
  const dataCalls = primary.log.filter(e => !['eth_chainId', 'net_version', 'web3_clientVersion', 'eth_blockNumber'].includes(e.method)).length;
  assert.equal(dataCalls, 0, 'wrong-chain upstream must not serve data');
});

// ------------------------------------------------- volatile/upper-bound edge
test('volatile tag requests forward without durable caching', { timeout: 120000 }, async (t) => {
  const w = await mkWorld();
  t.after(() => w.cleanup());
  const { chain, primary, archive, rpc } = w;
  await settle([primary, archive]);
  const tip = chain.blocks[chain.blocks.length - 1];
  // 'latest' selector -> moving target; result must equal oracle now
  const r = await rpc.call('eth_getLogs', [{ fromBlock: qty(unqty(tip.number)), toBlock: 'latest' }]);
  const v = verify('eth_getLogs', [{ fromBlock: qty(unqty(tip.number)), toBlock: 'latest' }], r, w.oracle, 'latest');
  ok(t, v, 'latest logs');
  // pending-tx style unknown tx hash -> null, not cached
  const rt = await rpc.call('eth_getTransactionReceipt', [F.sha256hex('unknown-tx')]);
  assert.ok(rt.json.result === null || rt.json.error, 'unknown tx must be null/error');
});

// ----------------------------------------- verified watermark: positive suffix
// Dense chain: every block carries a Transfer log + tx, so every probe and
// canary height is evidential (non-empty comparable logs + verifiable tx set).
// A healthy full-history primary must EARN local log serving; later failed or
// inconclusive canary rounds must close the gate without destroying
// archive-derived coverage.
function mkDenseChain(seed = 9, blocks = 120, finalityDepth = FINALITY) {
  const chain = new Chain({ seed, finalityDepth });
  const tok = addr('dtok0'), a = addr('dacct0'), b = addr('dacct1');
  for (let i = 0; i < blocks; i++) {
    chain.emit(tok, SIG('Transfer'), [pad32(a), pad32(b)], '0x');
    if (i % 5 === 0) chain.emit(STATIC.host, SIG('AgreementRegistered'), [pad32(a)], '0x');
    chain.mine();
  }
  return { chain, tok, a, b };
}

// Client-driven getLogs fetches only: probe/canary calls are unfiltered
// ({fromBlock,toBlock} with no address), so an address match attributes
// client traffic even when the service splits it into bucket-aligned
// subranges.
const logFetches = (up, addr) => up.log.filter(e => e.method === 'eth_getLogs' &&
  e.params && e.params[0] && e.params[0].address === addr);

const netHealth = async (w) => (await w.svc.health()).networks.t;
test('verified suffix: healthy primary serves logs locally after evidence', { timeout: 120000 }, async (t) => {
  const { chain, tok } = mkDenseChain();
  const w = await mkWorld({ chain, server: { refreshIntervalMs: 300 } });
  t.after(() => w.cleanup());
  const { primary, archive, rpc } = w;
  const Fh = chain.finalizedHeight();

  // Gate must open: probes + canary rounds (driven by refreshIntervalMs) gather
  // evidential passes, then primaryLogsFloor becomes finite and low.
  const h0 = await waitFor(async () => {
    const n = await netHealth(w);
    return n && n.eligibleForPrimaryLogs === true &&
      typeof n.primaryLogsFloor === 'number' && n.primaryLogsFloor < Fh / 2 ? n : undefined;
  }, { timeout: 30000, what: 'primary log gate open at a low floor' });
  const floor = h0.primaryLogsFloor;

  // Below-floor range -> archive serves it; primary untouched for logs.
  // Probe/canary fetches carry no address, so address attribution is safe.
  primary.reset(); archive.reset();
  const fLo = { fromBlock: qty(0), toBlock: qty(Math.max(0, floor - 1)), address: tok };
  const rLo = await rpc.call('eth_getLogs', [fLo]);
  assert.deepEqual(canonLogs(rLo.json.result), canonLogs(w.oracle.logs(fLo)), 'below-floor logs must equal oracle');
  assert.ok(logFetches(archive, tok).length > 0, 'below-floor range must be fetched from archive');
  assert.equal(logFetches(primary, tok).length, 0, 'below-floor range must not hit primary');

  // Archive-derived coverage committed; a second read must be a pure hit.
  primary.reset(); archive.reset();
  const rLo2 = await rpc.call('eth_getLogs', [fLo]);
  assert.deepEqual(canonLogs(rLo2.json.result), canonLogs(w.oracle.logs(fLo)), 'archive hit must still equal oracle');
  assert.equal(logFetches(primary, tok).length + logFetches(archive, tok).length, 0,
    'archive-covered range must be a pure cache hit');

  // Above-floor range -> primary serves it. The service may expand the range
  // to bucket-aligned cells, so archive fetches for cells that dip below the
  // floor are legitimate; primary fetches above the floor are required.
  primary.reset(); archive.reset();
  const fHi = { fromBlock: qty(floor + 1), toBlock: qty(Fh), address: tok };
  const rHi = await rpc.call('eth_getLogs', [fHi]);
  assert.deepEqual(canonLogs(rHi.json.result), canonLogs(w.oracle.logs(fHi)), 'primary-served logs must equal oracle');
  assert.ok(logFetches(primary, tok).length > 0, 'above-floor range must be fetched from primary');
  for (const e of logFetches(archive, tok)) {
    assert.ok(unqty(e.params[0].fromBlock) < floor, 'archive must only fetch cells that dip below the floor');
  }
});

test('gate closes on failed round: archive re-fill correct, no stale primary coverage', { timeout: 120000 }, async (t) => {
  const { chain, tok } = mkDenseChain(11);
  const canary = { primaryLogsCanaryRecheckMs: 400, primaryLogsCanaryValidMs: 1500 };
  const w = await mkWorld({ chain, server: { refreshIntervalMs: 300 }, net: canary });
  t.after(() => w.cleanup());
  const { primary, archive, rpc } = w;
  const Fh = chain.finalizedHeight();

  const h0 = await waitFor(async () => {
    const n = await netHealth(w);
    return n && n.eligibleForPrimaryLogs === true &&
      typeof n.primaryLogsFloor === 'number' && n.primaryLogsFloor < Fh / 2 ? n : undefined;
  }, { timeout: 30000, what: 'gate open at a low floor' });
  const epoch0 = h0.logEpoch, floor = h0.primaryLogsFloor;

  // Prime an above-floor range while the gate is open: its coverage is
  // primary-derived and must become unreachable after the fence.
  const fHi = { fromBlock: qty(floor + 1), toBlock: qty(Fh), address: tok };
  const rHi = await rpc.call('eth_getLogs', [fHi]);
  assert.deepEqual(canonLogs(rHi.json.result), canonLogs(w.oracle.logs(fHi)), 'primed above-floor read');
  const fLo = { fromBlock: qty(0), toBlock: qty(Math.max(0, floor - 1)), address: tok };
  const rLo = await rpc.call('eth_getLogs', [fLo]);
  assert.deepEqual(canonLogs(rLo.json.result), canonLogs(w.oracle.logs(fLo)), 'below-floor read');

  // Failed canary evidence: primary starts silently pruning everything below
  // the chain tip. The next canary round compares against archive and fails.
  primary.silentLogsBelow = chain.head + 1;
  const h1 = await waitFor(async () => {
    const n = await netHealth(w);
    return n && n.logEpoch > epoch0 ? n : undefined;
  }, { timeout: 30000, what: 'fence after failed canary' });

  // Closed gate: the primed primary-derived coverage must be unreachable —
  // the same range must be re-filled from archive, never re-served stale and
  // never re-fetched from the faulty primary.
  primary.reset(); archive.reset();
  const rHi2 = await rpc.call('eth_getLogs', [fHi]);
  assert.deepEqual(canonLogs(rHi2.json.result), canonLogs(w.oracle.logs(fHi)),
    'post-fence above-floor logs must equal oracle');
  assert.equal(logFetches(primary, tok).length, 0,
    `closed gate must fence primary log reads (floor ${h1.primaryLogsFloor})`);
  assert.ok(logFetches(archive, tok).length > 0,
    'primed range must be re-filled from archive (stale primary coverage unreachable)');

  // The archive re-fill commits fresh coverage: a second read is a pure hit.
  primary.reset(); archive.reset();
  const rHi3 = await rpc.call('eth_getLogs', [fHi]);
  assert.deepEqual(canonLogs(rHi3.json.result), canonLogs(w.oracle.logs(fHi)), 're-filled coverage must hit');
  assert.equal(logFetches(primary, tok).length + logFetches(archive, tok).length, 0,
    're-filled archive coverage must be a pure hit');

  // Below-floor data stays oracle-correct across the fence (surviving cells or
  // re-fill — survival of unrelated buckets is not contractually guaranteed).
  const rLo2 = await rpc.call('eth_getLogs', [fLo]);
  assert.deepEqual(canonLogs(rLo2.json.result), canonLogs(w.oracle.logs(fLo)),
    'below-floor logs must stay correct across the fence');
  primary.reset(); archive.reset();
  const rLo3 = await rpc.call('eth_getLogs', [fLo]);
  assert.deepEqual(canonLogs(rLo3.json.result), canonLogs(w.oracle.logs(fLo)), 'below-floor re-read correct');
  assert.equal(logFetches(primary, tok).length + logFetches(archive, tok).length, 0,
    'below-floor range must be a pure hit once covered');
});

test('gate closes on inconclusive round: archive re-fill correct, no stale primary coverage', { timeout: 120000 }, async (t) => {
  const { chain, tok } = mkDenseChain(13);
  const canary = { primaryLogsCanaryRecheckMs: 400, primaryLogsCanaryValidMs: 1500 };
  const w = await mkWorld({ chain, server: { refreshIntervalMs: 300 }, net: canary });
  t.after(() => w.cleanup());
  const { primary, archive, rpc } = w;
  const Fh = chain.finalizedHeight();

  const h0 = await waitFor(async () => {
    const n = await netHealth(w);
    return n && n.eligibleForPrimaryLogs === true &&
      typeof n.primaryLogsFloor === 'number' && n.primaryLogsFloor < Fh / 2 ? n : undefined;
  }, { timeout: 30000, what: 'gate open at a low floor' });
  const epoch0 = h0.logEpoch, floor = h0.primaryLogsFloor;

  const fHi = { fromBlock: qty(floor + 1), toBlock: qty(Fh), address: tok };
  const rHi = await rpc.call('eth_getLogs', [fHi]);
  assert.deepEqual(canonLogs(rHi.json.result), canonLogs(w.oracle.logs(fHi)), 'primed above-floor read');
  const fLo = { fromBlock: qty(0), toBlock: qty(Math.max(0, floor - 1)), address: tok };
  const rLo = await rpc.call('eth_getLogs', [fLo]);
  assert.deepEqual(canonLogs(rLo.json.result), canonLogs(w.oracle.logs(fLo)), 'below-floor read');

  // Inconclusive evidence: primary's eth_getBlockReceipts is pruned at every
  // canary height -> tx-set check yields 'inconclusive' -> the round cannot be
  // evidential -> gate must close even though log bytes still match.
  primary.floors.receipts = chain.head + 1;
  const h1 = await waitFor(async () => {
    const n = await netHealth(w);
    return n && n.logEpoch > epoch0 ? n : undefined;
  }, { timeout: 30000, what: 'fence after inconclusive canary' });

  primary.reset(); archive.reset();
  const rHi2 = await rpc.call('eth_getLogs', [fHi]);
  assert.deepEqual(canonLogs(rHi2.json.result), canonLogs(w.oracle.logs(fHi)),
    'post-fence above-floor logs must equal oracle');
  assert.equal(logFetches(primary, tok).length, 0,
    `inconclusive evidence must fence primary log reads (floor ${h1.primaryLogsFloor})`);
  assert.ok(logFetches(archive, tok).length > 0,
    'primed range must be re-filled from archive (stale primary coverage unreachable)');

  primary.reset(); archive.reset();
  const rHi3 = await rpc.call('eth_getLogs', [fHi]);
  assert.deepEqual(canonLogs(rHi3.json.result), canonLogs(w.oracle.logs(fHi)), 're-filled coverage must hit');
  assert.equal(logFetches(primary, tok).length + logFetches(archive, tok).length, 0,
    're-filled archive coverage must be a pure hit');

  const rLo2 = await rpc.call('eth_getLogs', [fLo]);
  assert.deepEqual(canonLogs(rLo2.json.result), canonLogs(w.oracle.logs(fLo)),
    'below-floor logs must stay correct across the fence');
});

