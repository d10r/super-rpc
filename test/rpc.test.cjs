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
// ----------------- verified watermark: honest-primary primary-first reads
// Under the honest-primary model an anchored, healthy primary serves
// finalized reads where per-capability retention evidence covers the height
// (probes bound `earliest`; log reads additionally need the canary gate and
// the safety-margin floor). The authority is always the fallback: errors,
// nulls and invalid payloads on primary fall through to the archive, and
// validated fills — whichever side produced them — admit to the durable
// cache. Coverage admitted from primary is fenced by the log epoch.
test('verified watermark: eligible log ranges served by primary; repeats hit committed coverage', { timeout: 120000 }, async (t) => {
  const { chain, tok, b } = mkDenseChain();
  // long refresh cadence: probe rounds are driven by explicit refresh() calls,
  // keeping upstream attribution fully deterministic in the assertion window
  const w = await mkWorld({ chain });
  t.after(() => w.cleanup());
  const { primary, archive, rpc } = w;
  const Fh = chain.finalizedHeight();

  // drive probe/canary rounds until the floor marks some range eligible
  let floor;
  for (let i = 0; i < 40; i++) {
    await w.svc.inner.proxy.refresh();
    const n = await netHealth(w);
    if (n && typeof n.primaryLogsFloor === 'number' && n.eligibleForPrimaryLogs) { floor = n.primaryLogsFloor; break; }
  }
  assert.equal(typeof floor, 'number', 'primary log eligibility never opened');
  primary.reset(); archive.reset();
  const fHi = { fromBlock: qty(floor), toBlock: qty(Fh), address: tok };
  const rHi = await rpc.call('eth_getLogs', [fHi]);
  assert.deepEqual(canonLogs(rHi.json.result), canonLogs(w.oracle.logs(fHi)),
    'primary-served logs must equal oracle');
  assert.ok(logFetches(primary, tok).length > 0, 'eligible range must be filled from primary');

  // committed coverage (archive + primary provenance) -> pure hit
  primary.reset(); archive.reset();
  const rHi2 = await rpc.call('eth_getLogs', [fHi]);
  assert.deepEqual(canonLogs(rHi2.json.result), canonLogs(w.oracle.logs(fHi)), 'covered range must equal oracle');
  assert.equal(logFetches(primary, tok).length + logFetches(archive, tok).length, 0,
    'committed coverage must be a pure hit');

  // below the floor the whole rectangle stays on the authority — never
  // primary. The floor can only drop to earliest+margin+1 as evidence
  // descends, so [0, MARGIN] is unconditionally below it.
  primary.reset(); archive.reset();
  const fLo = { fromBlock: qty(0), toBlock: qty(Math.min(MARGIN, Fh - 1)), address: b };
  const rLo = await rpc.call('eth_getLogs', [fLo]);
  assert.deepEqual(canonLogs(rLo.json.result), canonLogs(w.oracle.logs(fLo)), 'below-floor logs must equal oracle');
  assert.equal(logFetches(primary, b).length, 0, 'below-floor client log reads must never hit primary');
  assert.ok(logFetches(archive, b).length > 0, 'authority must serve below-floor fills');
});

test('strict delivery: silently truncated primary never reaches the client', { timeout: 120000 }, async (t) => {
  // every height silently pruned on primary — responses must still be exact
  const w = await mkWorld({ prim: { faults: { silentLogsBelow: BLOCKS + 10 } } });
  t.after(() => w.cleanup());
  const { primary, rpc } = w;
  await settle([primary, w.archive]);
  const Fh = w.F();
  const filter = { fromBlock: qty(0), toBlock: qty(Fh - 2), address: STATIC.cfa };
  const r = await rpc.call('eth_getLogs', [filter]);
  assert.deepEqual(canonLogs(r.json.result), canonLogs(w.oracle.logs(filter)),
    'truncated primary must not affect the live response');
  const clientFetches = methodCalls(primary, 'eth_getLogs').filter(e => e.params && e.params[0] && e.params[0].address);
  assert.equal(clientFetches.length, 0, 'no client log fetch may hit primary');
});

test('verified primary: proven point reads served primary-first; fault falls back to archive', { timeout: 120000 }, async (t) => {
  // dense chain: every probe/canary height is evidential, so all point
  // capabilities earn positive retention evidence quickly. A long refresh
  // cadence keeps the world quiescent — probe rounds are driven by explicit
  // refresh() calls so upstream attribution is fully deterministic.
  const { chain } = mkDenseChain(12);
  const w = await mkWorld({ chain, server: { upstreamTimeoutMs: 2000 } });
  t.after(() => w.cleanup());
  const { primary, archive, rpc } = w;
  const Fh = w.F();
  let wms;
  for (let i = 0; i < 40; i++) {
    await w.svc.inner.proxy.refresh();
    const n = await netHealth(w);
    wms = n && n.watermarks;
    if (wms && typeof wms.blocks.earliest === 'number' &&
        typeof wms.state.earliest === 'number' && typeof wms.receipts.earliest === 'number') break;
  }
  assert.ok(wms && typeof wms.blocks.earliest === 'number' &&
    typeof wms.state.earliest === 'number' && typeof wms.receipts.earliest === 'number',
    'point-capability watermarks never bounded');
  const earliest = Math.max(wms.blocks.earliest, wms.state.earliest, wms.receipts.earliest);
  const h = Math.min(Fh - 1, Math.max(earliest, 1));
  const nonEmpty = chain.blocks.slice(0, Fh).find(b => unqty(b.number) >= earliest && b.transactions.length > 0);
  assert.ok(nonEmpty, 'need a non-empty block at/above proven earliest');
  const nh = unqty(nonEmpty.number);

  primary.reset(); archive.reset();
  await expect(t, w, 'eth_call', [{ to: STATIC.resolver, data: encodeCall('decimals()', [], []) }, qty(h)]);
  await expect(t, w, 'eth_getBalance', [STATIC.host, qty(h)]);
  await expect(t, w, 'eth_getCode', [STATIC.cfa, qty(h)]);
  await expect(t, w, 'eth_getStorageAt', [STATIC.cfa, '0x0', qty(h)]);
  await expect(t, w, 'eth_getBlockByNumber', [qty(nh), true]);
  await expect(t, w, 'eth_getBlockReceipts', [qty(nh)]);
  await expect(t, w, 'eth_getTransactionReceipt', [nonEmpty.transactions[0].hash]);
  await expect(t, w, 'eth_getTransactionByHash', [nonEmpty.transactions[0].hash]);
  for (const m of ['eth_call', 'eth_getBalance', 'eth_getCode', 'eth_getStorageAt',
    'eth_getBlockByNumber', 'eth_getBlockReceipts', 'eth_getTransactionReceipt', 'eth_getTransactionByHash']) {
    assert.ok(methodCalls(primary, m).length > 0, `${m} should be served primary-first at proven heights`);
  }

  // durable admission of validated primary data: repeats are pure hits.
  // (eth_getCode returns '0x' for the EOA — a valid admissible result, unlike
  // a reverted eth_call which is a terminal passthrough and never admits.)
  primary.reset(); archive.reset();
  const r2 = await rpc.call('eth_getCode', [STATIC.cfa, qty(h)]);
  const r3 = await rpc.call('eth_getTransactionReceipt', [nonEmpty.transactions[0].hash]);
  primary.reset(); archive.reset();
  const r2b = await rpc.call('eth_getCode', [STATIC.cfa, qty(h)]);
  assert.deepEqual(r2b.json.result, r2.json.result, 'admitted code must replay');
  const r3b = await rpc.call('eth_getTransactionReceipt', [nonEmpty.transactions[0].hash]);
  assert.deepEqual(r3b.json.result, r3.json.result, 'admitted receipt must replay');
  for (const m of ['eth_getCode', 'eth_getTransactionReceipt']) {
    const pc = methodCalls(primary, m), ac = methodCalls(archive, m);
    assert.equal(pc.length + ac.length, 0, `${m} repeat must hit the durable cache`);
  }


  // primary fault (hang -> timeout) on a fresh target at the same proven
  // height: the primary is the first candidate, times out, archive serves
  primary.hang = true;
  const rf = await rpc.call('eth_getBalance', [STATIC.gda, qty(h)]);
  primary.hang = false;
  const vf = verify('eth_getBalance', [STATIC.gda, qty(h)], rf, w.oracle, 'hang-fallback');
  ok(t, vf, 'eth_getBalance under primary hang');
  assert.ok(methodCalls(archive, 'eth_getBalance').some(e => e.params && e.params[0] === STATIC.gda),
    'hang must fall back to the authority');
});
test('gate diagnostics fence coverage after failed canary; reads stay correct', { timeout: 120000 }, async (t) => {
  const { chain, tok } = mkDenseChain(11);
  const canary = { primaryLogsCanaryRecheckMs: 400, primaryLogsCanaryValidMs: 1500 };
  const w = await mkWorld({ chain, net: canary });
  t.after(() => w.cleanup());
  const { primary, archive, rpc } = w;
  const Fh = chain.finalizedHeight();

  let epoch0;
  for (let i = 0; i < 60; i++) {
    await w.svc.inner.proxy.refresh();
    const n = await netHealth(w);
    if (n && typeof n.primaryLogsFloor === 'number') { epoch0 = n.logEpoch; break; }
    await new Promise(r => setTimeout(r, 150)); // canary recheck throttle
  }
  assert.equal(typeof epoch0, 'number', 'gate diagnostics never opened');

  const fHi = { fromBlock: qty(0), toBlock: qty(Fh), address: tok };
  const rHi = await rpc.call('eth_getLogs', [fHi]);
  assert.deepEqual(canonLogs(rHi.json.result), canonLogs(w.oracle.logs(fHi)), 'primed read must equal oracle');

  // failed canary evidence: primary starts silently pruning everything below
  // the chain tip -> the epoch fence fires and committed coverage is dropped
  primary.silentLogsBelow = chain.head + 1;
  let fenced = false;
  for (let i = 0; i < 60 && !fenced; i++) {
    await w.svc.inner.proxy.refresh();
    const n = await netHealth(w);
    fenced = !!(n && n.logEpoch > epoch0);
    if (!fenced) await new Promise(r => setTimeout(r, 150)); // canary recheck throttle
  }
  assert.ok(fenced, 'epoch fence did not fire after failed canary');

  primary.reset(); archive.reset();
  const rHi2 = await rpc.call('eth_getLogs', [fHi]);
  assert.deepEqual(canonLogs(rHi2.json.result), canonLogs(w.oracle.logs(fHi)),
    'post-fence logs must equal oracle');
  assert.equal(logFetches(primary, tok).length, 0, 'client reads must never hit primary');
  assert.ok(logFetches(archive, tok).length > 0, 'fenced coverage must be re-filled from archive');

  primary.reset(); archive.reset();
  const rHi3 = await rpc.call('eth_getLogs', [fHi]);
  assert.deepEqual(canonLogs(rHi3.json.result), canonLogs(w.oracle.logs(fHi)), 're-filled coverage must hit');
  assert.equal(logFetches(primary, tok).length + logFetches(archive, tok).length, 0,
    're-filled archive coverage must be a pure hit');
});

test('below-floor poison: silently missing primary data defers to archive and records evidence', { timeout: 120000 }, async (t) => {
  // primary silently lacks history below its floor: individual tx lookups
  // answer null (silent prune) while point reads error with an explicit Reth
  // hint — both must produce correct archive-served results and the missing
  // tx must become negative evidence at the resolved height
  const w = await mkWorld({
    prim: { faults: { floors: { state: SF, blocks: null, receipts: null, logs: null }, pruneError: 'reth', txLookupFloor: SF } },
  });
  t.after(() => w.cleanup());
  const { primary, archive, rpc, chain } = w;
  // receipts evidence must be bounded for the primary to act as tx locator;
  // drive probe rounds deterministically (quiescent long-cadence world)
  for (let i = 0; i < 40; i++) {
    await w.svc.inner.proxy.refresh();
    const n = await netHealth(w);
    if (n && n.watermarks && typeof n.watermarks.receipts.earliest === 'number') break;
  }
  const wms0 = (await netHealth(w)).watermarks;
  assert.equal(typeof wms0.receipts.earliest, 'number', 'receipts watermark never bounded');

  // below-floor state read: Reth hint error -> archive serves, floor narrows
  const token = w.dyn.tokens[0] || STATIC.resolver;
  const below = Math.max(2, SF - 30);
  await expect(t, w, 'eth_call', [{ to: token, data: encodeCall('decimals()', [], []) }, qty(below)]);
  primary.reset(); archive.reset();
  await expect(t, w, 'eth_call', [{ to: token, data: encodeCall('name()', [], []) }, qty(below)]);
  assert.equal(methodCalls(primary, 'eth_call').length, 0,
    'once the floor is learned, below-floor reads go straight to archive');

  // tx lookup below the primary's silent lookup floor: primary answers null,
  // the authority serves the verified receipt — and the answer is durable
  const old = chain.blocks.slice(0, SF - 5).find(b => b.transactions.length > 0);
  assert.ok(old, 'need a tx below the lookup floor');
  primary.reset(); archive.reset();
  const txh = old.transactions[0].hash;
  const rr = await expect(t, w, 'eth_getTransactionReceipt', [txh]);
  assert.equal(rr.json.result.blockHash, old.hash);
  assert.ok(methodCalls(primary, 'eth_getTransactionReceipt').length > 0,
    'tx lookup must still try the anchored primary first');
  assert.ok(methodCalls(archive, 'eth_getTransactionReceipt').length > 0,
    'archive must serve the tx the primary silently lacked');
  primary.reset(); archive.reset();
  const rr2 = await rpc.call('eth_getTransactionReceipt', [txh]);
  assert.deepEqual(rr2.json.result, rr.json.result, 'admitted receipt must replay');
  assert.equal(upCalls(primary, archive), 0, 'repeat tx read must hit the durable cache');
});

test('near-head volatile logs prefer fresh anchored primary; lagging primary falls back', { timeout: 120000 }, async (t) => {
  const { chain, tok } = mkDenseChain(14);
  const w = await mkWorld({ chain });
  t.after(() => w.cleanup());
  const { primary, archive, rpc } = w;
  const Fh = chain.finalizedHeight();
  const tip = unqty(chain.blocks[chain.blocks.length - 1].number);

  // primary head observed via explicit refresh: strictly-above-F volatile
  // ranges prefer it when it provably covers the bounds
  await w.svc.inner.proxy.refresh();
  const n0 = await netHealth(w);
  const p0 = n0 && n0.upstreams.find(u => u.role === 'primary');
  assert.ok(p0 && p0.head >= tip, 'primary head must cover the requested range');
  const fV = { fromBlock: qty(Fh + 1), toBlock: 'latest', address: tok };
  primary.reset(); archive.reset();
  const rV = await rpc.call('eth_getLogs', [fV]);
  assert.deepEqual(canonLogs(rV.json.result), canonLogs(w.oracle.logs(fV)), 'volatile logs must equal oracle');
  assert.ok(logFetches(primary, tok).length > 0, 'near-head volatile range must prefer the live primary');

  // lag behind the requested head -> bounds no longer provably covered
  primary.lag = 40;
  await w.svc.inner.proxy.refresh();
  const n1 = await netHealth(w);
  const p1 = n1 && n1.upstreams.find(u => u.role === 'primary');
  assert.ok(p1 && p1.head <= tip - 40, 'lagged primary head must be observed');
  primary.reset(); archive.reset();
  const rL = await rpc.call('eth_getLogs', [fV]);
  assert.deepEqual(canonLogs(rL.json.result), canonLogs(w.oracle.logs(fV)), 'lagged read must still equal oracle');
  assert.equal(logFetches(primary, tok).length, 0, 'lagging primary must not serve the range');
  assert.ok(logFetches(archive, tok).length > 0, 'archive must take the lagged read');
});

// ----------------------------------------------------------- ingress shape
test('malformed batch members get -32600; only valid calls may be notifications', { timeout: 60000 }, async (t) => {
  const w = await mkWorld();
  t.after(() => w.cleanup());
  const { rpc } = w;
  await settle([w.primary, w.archive]);
  const rb = await rpc.batch([
    { jsonrpc: '2.0', id: 'ok', method: 'eth_chainId', params: [] },
    {},
    { jsonrpc: '2.0', method: 'eth_blockNumber', params: [] }, // notification
    { jsonrpc: '1.0', id: 'old', method: 'eth_chainId' },
    'junk',
  ]);
  assert.equal(rb.json.length, 4, 'notification produces no reply');
  assert.equal(rb.json.find(e => e.id === 'ok').result, qty(8811));
  const nullErrs = rb.json.filter(e => e.id === null && e.error && e.error.code === -32600);
  assert.equal(nullErrs.length, 2, '{} and junk must be -32600 with id null');
  assert.equal(rb.json.find(e => e.id === 'old').error.code, -32600, 'wrong jsonrpc version must be -32600');
});

// --------------------------------------------------- EIP-1898 / selectors
test('EIP-1898: wire honors requireCanonical; hash-only methods reject non-hash selectors', { timeout: 120000 }, async (t) => {
  const w = await mkWorld();
  t.after(() => w.cleanup());
  const { primary, archive, rpc, chain } = w;
  await settle([primary, archive]);
  const Fh = w.F();
  const blk = chain.block(Fh - 2);
  // requireCanonical carried verbatim in the object form to whichever
  // upstream served the read (primary when its state watermark covers it)
  const r1 = await rpc.call('eth_getBalance', [STATIC.host, { blockHash: blk.hash, requireCanonical: true }]);
  assert.ok(!r1.json.error, JSON.stringify(r1.json.error));
  const served = [methodCalls(primary, 'eth_getBalance').at(-1), methodCalls(archive, 'eth_getBalance').at(-1)]
    .filter(e => e && e.params[1] && typeof e.params[1] === 'object');
  assert.ok(served.some(e => e.params[1].blockHash === lc(blk.hash) && e.params[1].requireCanonical === true),
    'requireCanonical must reach the serving upstream verbatim');
  // numeric alias resolves to the same canonical durable entry
  primary.reset(); archive.reset();
  const r2 = await rpc.call('eth_getBalance', [STATIC.host, blk.number]);
  assert.equal(r2.json.result, r1.json.result);
  assert.equal(upCalls(primary, archive), 0, 'number alias must hit the canonical cache entry');
  // hash-only methods: numeric/tag/number-object selectors are client errors,
  // never silently resolved to a height
  for (const bad of ['0x5', 'latest', { blockNumber: '0x5' }]) {
    for (const m of ['eth_getBlockByHash', 'eth_getBlockTransactionCountByHash']) {
      const rb = await rpc.call(m, [bad]);
      assert.ok(rb.json.error && rb.json.error.code === -32602,
        `${m}(${JSON.stringify(bad)}) must be invalid params, got ${JSON.stringify(rb.json)}`);
    }
  }
});
test('primary payload faults: invalid data rejected to archive, durable rows stay clean', { timeout: 120000 }, async (t) => {
  // anchored primary returns a VALID header with a silently truncated tx
  // list: the response fails validation, the height is marked bad for the
  // capability, and the archive supplies the complete answer — which is what
  // lands in the durable cache.
  const w = await mkWorld();
  t.after(() => w.cleanup());
  const { primary, archive, rpc, chain } = w;
  const Fh = w.F();
  let e;
  for (let i = 0; i < 40; i++) {
    await w.svc.inner.proxy.refresh();
    const n = await netHealth(w);
    if (n && n.watermarks && typeof n.watermarks.blocks.earliest === 'number') { e = n.watermarks.blocks.earliest; break; }
  }
  assert.equal(typeof e, 'number', 'bounded blocks watermark required');
  const nonEmpty = chain.blocks.slice(0, Fh).find(b => b.transactions.length > 1 && unqty(b.number) >= e);
  assert.ok(nonEmpty, 'need a multi-tx block fixture at/above proven earliest');
  const orig = primary._dispatch.bind(primary);
  primary._dispatch = (m, p) => {
    const r = orig(m, p);
    if ((m === 'eth_getBlockByNumber' || m === 'eth_getBlockByHash') && r && r.transactions && p[1] === true) {
      return { ...r, transactions: r.transactions.slice(0, 1) }; // valid header, truncated body
    }
    return r;
  };
  const h = unqty(nonEmpty.number);
  const r1 = await expect(t, w, 'eth_getBlockByNumber', [qty(h), true]);
  assert.equal(r1.json.result.transactions.length, nonEmpty.transactions.length, 'full tx list required');
  const r2 = await expect(t, w, 'eth_getBlockByHash', [nonEmpty.hash, true]);
  assert.equal(r2.json.result.transactions.length, nonEmpty.transactions.length);
  // a second read of the same key is a durable hit — the truncated primary
  // payload can never have been admitted
  primary.reset(); archive.reset();
  const r3 = await rpc.call('eth_getBlockByNumber', [qty(h), true]);
  assert.equal(r3.json.result.transactions.length, nonEmpty.transactions.length);
  assert.equal(upCalls(primary, archive), 0, 'repeat must hit the durable cache');
});

test('selector fallback: first call retries unsupported spellings, learns only the working form', { timeout: 120000 }, async (t) => {
  // sole-authority world: selector spelling descent is exercised on the one
  // upstream deterministically (the same code path learns per-provider)
  const w = await mkWorld({ net: { primary: undefined }, prim: { none: true } });
  t.after(() => w.cleanup());
  const { archive, chain } = w;
  await settle([archive]);
  const Fh = w.F();
  const blk = chain.block(Fh - 2);

  // --- archive accepts ONLY the bare-hash spelling for eth_getBlockReceipts
  const orig = archive._dispatch.bind(archive);
  archive._dispatch = (m, p) => {
    if (m === 'eth_getBlockReceipts' && p[0] && typeof p[0] === 'object') {
      return { __error: true, code: -32602, message: 'blockHash selector not supported' };
    }
    return orig(m, p);
  };
  const r1 = await expect(t, w, 'eth_getBlockReceipts', [{ blockHash: blk.hash }]);
  assert.ok(Array.isArray(r1.json.result));
  const seen1 = methodCalls(archive, 'eth_getBlockReceipts').map(e => e.params[0]);
  assert.deepEqual(seen1.map(s => typeof s === 'object' ? 'obj' : s), ['obj', lc(blk.hash)],
    'first call must retry eip1898 -> bare hash within the same request');
  // a fresh (uncached) target goes straight to the learned spelling
  const blk2 = chain.block(Fh - 5);
  archive.reset();
  await expect(t, w, 'eth_getBlockReceipts', [{ blockHash: blk2.hash }]);
  const seen2 = methodCalls(archive, 'eth_getBlockReceipts').map(e => e.params[0]);
  assert.deepEqual(seen2, [lc(blk2.hash)], 'learned bare-hash form must be used directly');
  archive._dispatch = orig;

  // --- archive accepts ONLY numeric selectors for eth_getBlockReceipts
  // (learned 'hash' is tried first, then the rest in canonical order)
  archive.receiptsForm = 'number-only';
  archive.reset();
  const blk3 = chain.block(Fh - 8);
  const r2 = await expect(t, w, 'eth_getBlockReceipts', [{ blockHash: blk3.hash }]);
  assert.ok(Array.isArray(r2.json.result));
  const seen3 = methodCalls(archive, 'eth_getBlockReceipts').map(e => e.params[0]);
  assert.deepEqual(seen3.map(s => typeof s === 'object' ? 'obj' : s), [lc(blk3.hash), 'obj', blk3.number],
    'hash selector must descend hash -> eip1898 -> certified number');
  // the certified-number path first re-confirmed the canonical mapping
  assert.ok(methodCalls(archive, 'eth_getBlockByNumber').some(e => e.params[0] === blk3.number),
    'hash->number substitution must re-check canonical hash at height');
  // a fresh (uncached) target goes straight to the learned numeric spelling
  const blk4 = chain.block(Fh - 12);
  archive.reset();
  await expect(t, w, 'eth_getBlockReceipts', [qty(unqty(blk4.number))]);
  const seen4 = methodCalls(archive, 'eth_getBlockReceipts').map(e => e.params[0]);
  assert.deepEqual(seen4, [qty(unqty(blk4.number))], 'learned numeric form used directly');
  archive.receiptsForm = 'all';

  // --- archive accepts ONLY numeric selectors for eth_call
  const orig2 = archive._dispatch.bind(archive);
  archive._dispatch = (m, p) => {
    if (m === 'eth_call' && p[1] !== undefined &&
      (typeof p[1] === 'object' || (typeof p[1] === 'string' && p[1].length === 66))) {
      return { __error: true, code: -32602, message: 'block tag selector not supported' };
    }
    return orig2(m, p);
  };
  const token = w.dyn.tokens[0] || STATIC.resolver;
  archive.reset();
  await expect(t, w, 'eth_call', [{ to: token, data: encodeCall('decimals()', [], []) }, { blockHash: blk.hash }]);
  const seen5 = methodCalls(archive, 'eth_call').map(e => e.params[1]);
  assert.deepEqual(seen5.map(s => typeof s === 'object' ? 'obj' : s), ['obj', lc(blk.hash), blk.number],
    'eth_call must retry eip1898 -> hash -> certified number within one request');
  // learned 'number' form: a fresh call goes straight to numeric (the
  // hash->number fresh canonical re-check runs on eth_getBlockByNumber)
  archive.reset();
  await expect(t, w, 'eth_call', [{ to: token, data: encodeCall('name()', [], []) }, { blockHash: blk.hash }]);
  const seen6 = methodCalls(archive, 'eth_call').map(e => e.params[1]);
  assert.deepEqual(seen6, [blk.number], 'learned numeric form must be used directly');
});

// ------------------------------------------------- durable meta integrity
test('uncommitted network meta disables durable reads (no stale-generation revival)', { timeout: 60000 }, async (t) => {
  const { ProxyService } = require('../dist/proxy.js');
  const { Metrics } = require('../dist/metrics.js');
  const { Logger } = require('../dist/logger.js');
  const built = buildChain(5, 60);
  const archive = await new Upstream({ chain: built.chain, name: 'a' }).start();
  t.after(() => archive.close());
  const db = {
    ready: Promise.resolve(),
    pointGet: async () => { throw new Error('db gone'); },
    pointPut: async () => {},
    headerGet: async () => { throw new Error('db gone'); },
    headerPut: async () => {},
    metaGet: async () => { throw new Error('meta unreadable'); },
    metaPut: async () => {},
    close: async () => {},
  };
  const p = new ProxyService([{ name: 't', fallback: archive.url, finalityBlocks: 5 }], db, new Metrics(), new Logger('none'), { server: {} });
  t.after(() => p.close());
  await p.ready();
  const Fh = built.chain.finalizedHeight();
  const args = [{ to: STATIC.resolver, data: encodeCall('get(string)', ['string'], ['supertokens.v1.ST0']) }, qty(Fh - 2)];
  const r1 = await p.handle('t', { jsonrpc: '2.0', id: 1, method: 'eth_call', params: args });
  assert.ok(r1.result !== undefined && !r1.error, `call must be served via upstream: ${JSON.stringify(r1)}`);
  const r2 = await p.handle('t', { jsonrpc: '2.0', id: 2, method: 'eth_call', params: args });
  assert.equal(r2.result, r1.result);
  assert.equal(methodCalls(archive, 'eth_call').length, 2,
    'durable tier must be bypassed when network meta cannot be read/committed');
});

// --------------------------------------------------------- finality unit
test('finality: tag failure keeps snapshot; unsupported tag uses depth; null ancestor is no reorg', async () => {
  const { FinalityTracker } = require('../dist/finality.js');
  const { Logger } = require('../dist/logger.js');
  const logger = new Logger('none');
  const blk = (n, h) => ({ result: { number: '0x' + n.toString(16), hash: h, parentHash: '0x' + '00'.repeat(32) } });
  const H1 = '0x' + 'aa'.repeat(32), H2 = '0x' + 'bb'.repeat(32);

  // (a) tag supported: snapshot adopted; then a transport failure must keep
  // the verified snapshot — no guessed-depth promotion
  let tagOk = true;
  const sendAuth = async (cs) => cs.map(c => {
    if (c.method === 'eth_getBlockByNumber' && c.params[0] === 'finalized') {
      if (!tagOk) throw new Error('conn reset');
      return blk(90, H1);
    }
    if (c.method === 'eth_blockNumber') return { result: '0x64' };
    if (c.method === 'eth_getBlockByNumber') return blk(parseInt(c.params[0], 16), H1);
    return { error: { code: -32601, message: 'unknown' } };
  });
  const tr = new FinalityTracker({ sendAuth, chainId: 999, genesis: 0, depthOverride: 10, initialGeneration: 0, onConflict: () => 7, logger });
  await tr.refresh();
  assert.equal(tr.snapshot.mode, 'finalized');
  assert.equal(tr.snapshot.F, 90);
  tagOk = false;
  await tr.refresh();
  assert.equal(tr.snapshot.F, 90, 'transient tag failure must not move F');
  assert.equal(tr.snapshot.mode, 'finalized', 'transient tag failure must not promote a depth snapshot');

  // (b) tag unsupported -> deterministic depth fallback
  const sendAuth2 = async (cs) => cs.map(c => {
    if (c.method === 'eth_getBlockByNumber' && c.params[0] === 'finalized') {
      return { error: { code: -32601, message: 'the method eth_getBlockByNumber does not exist/is not available' } };
    }
    if (c.method === 'eth_blockNumber') return { result: '0x64' };
    if (c.method === 'eth_getBlockByNumber') return blk(parseInt(c.params[0], 16), H2);
    return { error: { code: -32000, message: 'x' } };
  });
  const tr2 = new FinalityTracker({ sendAuth: sendAuth2, chainId: 999, genesis: 0, depthOverride: 10, initialGeneration: 0, onConflict: () => 7, logger });
  await tr2.refresh();
  assert.equal(tr2.snapshot.mode, 'depth');
  assert.equal(tr2.snapshot.F, 90);

  // (c) a restored checkpoint whose ancestor read comes back null (lagging
  // authority) is NOT reorg evidence: no fence, snapshot stays unexposed
  let fenced = false;
  const sendAuth3 = async (cs) => cs.map(c => {
    if (c.method === 'eth_getBlockByNumber' && c.params[0] === 'finalized') return blk(95, H2);
    if (c.method === 'eth_getBlockByNumber') {
      const n = parseInt(c.params[0], 16);
      if (n === 90) return { result: null }; // lagging view
      return blk(n, H2);
    }
    return { error: { code: -32000, message: 'x' } };
  });
  const tr3 = new FinalityTracker({ sendAuth: sendAuth3, chainId: 999, genesis: 0, depthOverride: 10, initialGeneration: 0, onConflict: () => { fenced = true; return 9; }, logger },
    { F: 90, hash: H1 });
  await tr3.refresh();
  assert.equal(fenced, false, 'null ancestor from a lagging authority must not fence');

  // (d) snapshot expiry: an unverified stale snapshot is not a basis
  const tr4 = new FinalityTracker({ sendAuth, chainId: 999, genesis: 0, depthOverride: 10, initialGeneration: 0, onConflict: () => 7, logger, maxSnapshotAgeMs: -1 });
  await tr4.refresh();
  assert.equal(tr4.snapshot, undefined, 'expired snapshot must not be exposed');
});

// ------------------------------------------- optimistic hash-addressed routing
// Hash-addressed reads (eth_getBlockByHash, {blockHash} state/receipts) take
// the optimistic lane: durable index + recent-header memory first, then
// primary-first verbatim-hash serving with fully validated replies. The
// canonical authority is consulted only for certification/evidence buys —
// never as a pre-resolver — and unfinalized serves are a zero-archive fast
// path. Nothing above F may reach the durable tier.

const { DatabaseSync } = require('node:sqlite');
// Read-only row count against the live WAL database (concurrent readers OK).
function dbCount(dbPath, sql, args = []) {
  const db = new DatabaseSync(dbPath, { readOnly: true });
  try { return Number(Object.values(db.prepare(sql).get(...args))[0]); }
  finally { db.close(); }
}
// Sum a Prometheus counter's samples whose labels all match `want`.
function promValue(text, name, want) {
  let sum = 0;
  for (const line of text.split('\n')) {
    if (!line.startsWith(name + '{')) continue;
    const m = Object.fromEntries(
      [...line.slice(line.indexOf('{') + 1, line.indexOf('}')).matchAll(/(\w+)="([^"]*)"/g)]
        .map(x => [x[1], x[2]]));
    if (Object.entries(want).every(([k, v]) => m[k] === v)) sum += Number(line.slice(line.lastIndexOf(' ') + 1));
  }
  return sum;
}

test('optimistic hash lane: unfinalized block/receipts served by primary only; nothing durable above F', { timeout: 120000 }, async (t) => {
  const w = await mkWorld();
  t.after(() => w.cleanup());
  const { chain, primary, archive } = w;
  await settle([primary, archive]);
  const Fh = chain.finalizedHeight();
  const tip = [...chain.blocks].reverse().find(b => unqty(b.number) > Fh && b.transactions.length > 0);
  assert.ok(tip, 'need a nonempty unfinalized block');

  primary.reset(); archive.reset();
  // near-head by-hash block read: verbatim hash + fullTx to primary, exactly once
  const r1 = await expect(t, w, 'eth_getBlockByHash', [tip.hash, true]);
  assert.equal(lc(r1.json.result.hash), lc(tip.hash));
  assert.equal(typeof r1.json.result.transactions[0], 'object', 'fullTx must return tx objects');
  const hashCalls = methodCalls(primary, 'eth_getBlockByHash');
  assert.equal(hashCalls.length, 1, 'unfinalized by-hash read must hit primary exactly once');
  assert.deepEqual(hashCalls[0].params, [tip.hash, true], 'hash + fullTx forwarded verbatim');
  assert.equal(archive.calls, 0, 'unfinalized hash serve must take the zero-archive path');

  // {blockHash} receipts at the same unfinalized height: primary serves, the
  // tx-set evidence comes from the header memory (no archive consultation)
  const r2 = await expect(t, w, 'eth_getBlockReceipts', [{ blockHash: tip.hash }]);
  assert.equal(r2.json.result.length, tip.transactions.length);
  const rcCalls = methodCalls(primary, 'eth_getBlockReceipts');
  assert.equal(rcCalls.length, 1, 'near-head receipts must hit primary exactly once');
  assert.deepEqual(rcCalls[0].params[0], { blockHash: tip.hash }, 'EIP-1898 object selector preferred');
  assert.equal(archive.calls, 0, 'receipt validation must use header memory, not the archive');

  // a repeat is served again by primary — unfinalized data is never a
  // durable hit
  const r3 = await expect(t, w, 'eth_getBlockByHash', [tip.hash, true]);
  assert.ok(r3.json.result);
  assert.equal(methodCalls(primary, 'eth_getBlockByHash').length, 2, 'unfinalized reads must never be durable hits');
  assert.equal(archive.calls, 0);

  // the durable tier must hold nothing above F anywhere
  assert.equal(dbCount(w.svc.dbPath, 'SELECT COUNT(*) c FROM point_results WHERE dep_height > ?', [Fh]), 0,
    'no durable point rows above F');
  assert.equal(dbCount(w.svc.dbPath, 'SELECT COUNT(*) c FROM canonical_headers WHERE height > ?', [Fh]), 0,
    'no canonical header rows above F');
});

test('optimistic hash lane: primary miss/prune/empty faults fall back immediately to archive', { timeout: 120000 }, async (t) => {
  const w = await mkWorld();
  t.after(() => w.cleanup());
  const { chain, primary, archive } = w;
  await settle([primary, archive]);
  const Fh = chain.finalizedHeight();
  const tip = [...chain.blocks].reverse().find(b => unqty(b.number) > Fh && b.transactions.length > 0);
  assert.ok(tip, 'need a nonempty unfinalized block');
  const n = unqty(tip.number);

  // healthy baseline also seeds the recent-header memory for this hash
  await expect(t, w, 'eth_getBlockByHash', [tip.hash, false]);

  // (a) primary answers null for a block that exists -> archive supplies it
  const orig = primary._dispatch.bind(primary);
  primary._dispatch = (m, p) => (m === 'eth_getBlockByHash' ? null : orig(m, p));
  primary.reset(); archive.reset();
  const ra = await expect(t, w, 'eth_getBlockByHash', [tip.hash, true]);
  assert.equal(lc(ra.json.result.hash), lc(tip.hash));
  assert.equal(ra.json.result.transactions.length, tip.transactions.length, 'complete payload must come from archive');
  assert.equal(methodCalls(archive, 'eth_getBlockByHash').length, 1, 'primary miss must fall back to archive');
  primary._dispatch = orig;

  // (a2) wrong-hash payload on primary -> invalid data -> archive serves the
  // real block
  const decoy = chain.block(n - 1);
  primary._dispatch = (m, p) => (m === 'eth_getBlockByHash' ? F.renderBlock(decoy, p[1] === true) : orig(m, p));
  primary.reset(); archive.reset();
  const rw = await expect(t, w, 'eth_getBlockByHash', [tip.hash, true]);
  assert.equal(lc(rw.json.result.hash), lc(tip.hash), 'wrong-hash payload must be rejected');
  assert.equal(methodCalls(archive, 'eth_getBlockByHash').length, 1, 'invalid primary payload must fall back');
  primary._dispatch = orig;

  // (b) explicit pruning error on the same hash -> immediate fallback
  primary.floors.blocks = n + 1;
  primary.reset(); archive.reset();
  const rb = await expect(t, w, 'eth_getBlockByHash', [tip.hash, true]);
  assert.equal(lc(rb.json.result.hash), lc(tip.hash));
  assert.equal(rb.json.result.transactions.length, tip.transactions.length);
  assert.ok(methodCalls(archive, 'eth_getBlockByHash').length >= 1, 'pruned primary must fall back to archive');
  primary.floors.blocks = null;

  // (c) [] receipts for a nonempty block -> invalid payload -> archive
  // supplies the complete list
  primary.receiptsFault = { emptyFor: [n] };
  primary.reset(); archive.reset();
  const rc = await expect(t, w, 'eth_getBlockReceipts', [{ blockHash: tip.hash }]);
  assert.equal(rc.json.result.length, tip.transactions.length);
  assert.ok(methodCalls(archive, 'eth_getBlockReceipts').length >= 1,
    'empty-for-nonempty receipts must fall back to archive');
  primary.receiptsFault = null;

  // (d) selector descent on the hash lane: a primary that rejects the
  // EIP-1898 object form but accepts the bare hash gets it inside the same
  // request (a number is never substituted for an unfinalized hash)
  const origRc = primary._dispatch.bind(primary);
  primary._dispatch = (m, p) => (m === 'eth_getBlockReceipts' && p[0] && typeof p[0] === 'object'
    ? { __error: true, code: -32602, message: 'blockHash selector not supported' }
    : origRc(m, p));
  primary.reset(); archive.reset();
  const rc2 = await expect(t, w, 'eth_getBlockReceipts', [{ blockHash: tip.hash }]);
  assert.equal(rc2.json.result.length, tip.transactions.length);
  const rc2calls = methodCalls(primary, 'eth_getBlockReceipts').map(e => e.params[0]);
  assert.deepEqual(rc2calls.map(s => typeof s === 'object' ? 'obj' : 'str'), ['obj', 'str'],
    'unsupported object spelling must descend to the bare hash');
  assert.equal(rc2calls.at(-1), lc(tip.hash), 'bare hash spelling carries the verbatim hash');
  // the learned bare-hash form is used directly on a fresh unfinalized target
  const tip2 = [...chain.blocks].reverse().find(b => unqty(b.number) > Fh && unqty(b.number) !== n && b.transactions.length > 0);
  assert.ok(tip2, 'need a second nonempty unfinalized block');
  primary.reset();
  const rc3 = await expect(t, w, 'eth_getBlockReceipts', [{ blockHash: tip2.hash }]);
  assert.equal(rc3.json.result.length, tip2.transactions.length);
  assert.deepEqual(methodCalls(primary, 'eth_getBlockReceipts').map(e => e.params[0]), [lc(tip2.hash)],
    'learned bare-hash spelling must be used directly');
  primary._dispatch = origRc;

  // (e) hash unknown to both providers -> authoritative null, never durable
  const unknown = F.sha256hex('no-such-block');
  primary.reset(); archive.reset();
  const ru = await expect(t, w, 'eth_getBlockByHash', [unknown, true]);
  assert.equal(ru.json.result, null, 'unknown hash must be authoritative null');
  assert.ok(methodCalls(primary, 'eth_getBlockByHash').length >= 1, 'optimistic primary attempt expected');
  assert.ok(methodCalls(archive, 'eth_getBlockByHash').length >= 1, 'authority absence verdict expected');

  // (f) an empty receipt list that cannot be verified fails closed — never
  // served as success
  primary.receiptsFault = { emptyFor: [n] };
  archive.offline = true;
  primary.reset(); archive.reset();
  const rf = await w.rpc.call('eth_getBlockReceipts', [{ blockHash: tip.hash }]);
  assert.ok(rf.json.error, 'unverifiable empty receipts must fail closed, not serve []');
  archive.offline = false; primary.receiptsFault = null;

  assert.equal(dbCount(w.svc.dbPath, 'SELECT COUNT(*) c FROM point_results WHERE dep_height > ?', [Fh]), 0,
    'no durable point rows above F');
});

// ---------------------------------------------------------------- archive_only
// archive_only is the opt-out for primaries with unsafe historical logs: no
// log-retention probes, no canary rounds, no floor/pin evidence — the logs
// capability stays unknown and ineligible while every other capability still
// probes and finality still advances.
test('archive_only: zero log probes/canaries on both providers; logs evidence stays null and ineligible', { timeout: 120000 }, async (t) => {
  const w = await mkWorld({ net: { primaryLogsMode: 'archive_only', primaryLogsFromBlock: 42 } });
  t.after(() => w.cleanup());
  const { primary, archive } = w;
  await settle([primary, archive]);

  // drive refresh cycles until the other capabilities have proven evidence —
  // that same window must show zero upstream eth_getLogs traffic of any kind
  let n;
  for (let i = 0; i < 40; i++) {
    await w.svc.inner.proxy.refresh();
    n = await netHealth(w);
    const wm = n && n.watermarks;
    if (wm && typeof wm.blocks.earliest === 'number' &&
        typeof wm.receipts.earliest === 'number' && typeof wm.state.earliest === 'number') break;
  }
  assert.ok(n && n.watermarks && typeof n.watermarks.blocks.earliest === 'number',
    'non-log capabilities must still probe under archive_only');
  assert.equal(typeof n.watermarks.receipts.earliest, 'number');
  assert.equal(typeof n.watermarks.state.earliest, 'number');

  // logs: never probed, never canaried — no getLogs on EITHER provider, no
  // seeded evidence, no eligibility (the configured fromBlock pin is inert)
  assert.equal(methodCalls(primary, 'eth_getLogs').length, 0, 'archive_only must issue no log probes/canaries on primary');
  assert.equal(methodCalls(archive, 'eth_getLogs').length, 0, 'archive_only must issue no log probes/canaries on archive');
  assert.equal(n.watermarks.logs.status, 'unknown');
  assert.equal(n.watermarks.logs.earliest, undefined);
  assert.equal(n.watermarks.logs.floor, -1, 'log floor stays at genesis-1 (untouched)');
  assert.equal(n.primaryLogsFloor, null, 'primary log floor stays unbound (Infinity serializes as null)');
  assert.equal(n.eligibleForPrimaryLogs, false);

  // finality and other routing are unaffected
  assert.ok(n.finality && typeof n.finality.F === 'number', 'finality must advance normally');
  const r = await expect(t, w, 'eth_getLogs', [{ fromBlock: qty(0), toBlock: qty(n.finality.F), address: STATIC.cfa }]);
  assert.ok(Array.isArray(r.json.result));
  assert.equal(methodCalls(primary, 'eth_getLogs').length, 0,
    'historical client logs stay on the archive under archive_only');
});

// ------------------------------------------------- internal upstream metrics
// rpc_internal_upstream_elements_total accounts internal/background traffic
// per attempt by role/purpose; the legacy client-facing rpc_requests_total
// must count only client-issued elements.
test('prometheus: internal probe/finality traffic counted by role+purpose; legacy client metric unchanged', { timeout: 120000 }, async (t) => {
  const metricsPort = await freePort();
  const w = await mkWorld({ server: { metricsPort } });
  t.after(() => w.cleanup());
  const { primary, archive, rpc } = w;
  await settle([primary, archive]);

  // a couple of client calls for the legacy series
  await rpc.call('eth_blockNumber', []);
  await rpc.call('eth_chainId', []);
  // a finalized numeric block read forces a deterministic internal
  // 'resolve' element (canonicalHashAt on the authority)
  await rpc.call('eth_getBlockByNumber', [qty(w.F() - 2), false]);
  const clientCalls = rpc.sent;

  for (let i = 0; i < 3; i++) await w.svc.inner.proxy.refresh();
  const text = await (await fetch(`http://127.0.0.1:${metricsPort}/metrics`)).text();

  // internal counter: probe/finality purposes appear, tagged by v1 role
  // vocabulary (archive -> fallback)
  assert.ok(promValue(text, 'rpc_internal_upstream_elements_total', { network: 't', role: 'primary', purpose: 'probe', outcome: 'ok' }) > 0,
    'primary-side capability probes must be counted');
  assert.ok(promValue(text, 'rpc_internal_upstream_elements_total', { network: 't', role: 'fallback' }) > 0,
    'archive-side internal traffic must be counted as fallback');
  assert.ok(promValue(text, 'rpc_internal_upstream_elements_total', { network: 't', purpose: 'finality' }) > 0,
    'finality refresh traffic must be counted');
  assert.ok(promValue(text, 'rpc_internal_upstream_elements_total', { network: 't', purpose: 'probe' }) > 0,
    'probe traffic must be counted under purpose=probe');
  assert.ok(promValue(text, 'rpc_internal_upstream_elements_total', { network: 't', purpose: 'bootstrap', method: 'eth_chainId' }) > 0,
    'bootstrap identity probes must be counted');
  assert.ok(promValue(text, 'rpc_internal_upstream_elements_total', { network: 't', purpose: 'resolve', method: 'eth_getBlockByNumber' }) > 0,
    'canonical-hash resolution traffic must be counted under purpose=resolve');

  // client-facing counter: contains the client element, excludes internal
  // probe/finality/resolve traffic entirely
  assert.equal(promValue(text, 'rpc_upstream_elements_total', { network: 't', method: 'eth_blockNumber' }), 1,
    'client eth_blockNumber element must be counted');
  assert.equal(promValue(text, 'rpc_upstream_elements_total', { network: 't', method: 'eth_getBlockByNumber' }), 1,
    'client eth_getBlockByNumber element must be counted');
  assert.equal(promValue(text, 'rpc_upstream_elements_total', { network: 't' }), 2,
    'internal probe/finality/resolve traffic must not appear in rpc_upstream_elements_total');

  // legacy metric: exactly the client calls issued, nothing internal
  assert.equal(promValue(text, 'rpc_requests_total', { network: 't' }), clientCalls,
    'rpc_requests_total must count only client-issued elements');
  for (const line of text.split('\n')) {
    if (!line.startsWith('rpc_requests_total{')) continue;
    assert.ok(/method="(eth_blockNumber|eth_chainId|eth_getBlockByNumber)"/.test(line),
      `internal traffic must not leak into rpc_requests_total: ${line}`);
  }
});


test('optimistic hash lane: finalized known-hash miss on primary falls to archive by-hash in one call', { timeout: 120000 }, async (t) => {
  const w = await mkWorld();
  t.after(() => w.cleanup());
  const { chain, primary, archive } = w;
  const Fh = chain.finalizedHeight();
  const blk = chain.block(Fh - 5);
  assert.ok(blk && blk.transactions.length > 0, 'need a nonempty finalized block');

  // converge the blocks watermark so the primary leads at this height
  let n;
  for (let i = 0; i < 40; i++) {
    await w.svc.inner.proxy.refresh();
    n = await netHealth(w);
    if (n && n.watermarks && typeof n.watermarks.blocks.earliest === 'number' &&
        unqty(blk.number) >= n.watermarks.blocks.earliest) break;
  }
  assert.ok(n && n.watermarks && typeof n.watermarks.blocks.earliest === 'number' &&
    unqty(blk.number) >= n.watermarks.blocks.earliest,
    'blocks watermark must cover the test height');

  // seed the durable canonical index via a numeric read
  await expect(t, w, 'eth_getBlockByNumber', [blk.number, false]);

  // primary misses a KNOWN canonical hash: the archive must fetch by the exact
  // hash verbatim (fullTx flag intact) — one data call, then serve the block
  const orig = primary._dispatch.bind(primary);
  primary._dispatch = (m, p) => (m === 'eth_getBlockByHash' ? null : orig(m, p));
  primary.reset(); archive.reset();
  const r = await expect(t, w, 'eth_getBlockByHash', [blk.hash, true]);
  assert.equal(lc(r.json.result.hash), lc(blk.hash));
  assert.equal(r.json.result.transactions.length, blk.transactions.length, 'complete payload must come from archive');
  const bhCalls = methodCalls(archive, 'eth_getBlockByHash');
  assert.equal(bhCalls.length, 1, 'archive must fetch the exact hash exactly once');
  assert.deepEqual(bhCalls[0].params, [blk.hash, true], 'verbatim hash + fullTx flag forwarded');
  primary._dispatch = orig;

  // the verified fill admitted durable: a repeat is a pure hit
  primary.reset(); archive.reset();
  const r2 = await expect(t, w, 'eth_getBlockByHash', [blk.hash, true]);
  assert.ok(r2.json.result);
  assert.equal(upCalls(primary, archive), 0, 'repeat must hit the durable point row');
});

test('optimistic hash lane: requireCanonical is never satisfied by an unverified primary', { timeout: 120000 }, async (t) => {
  const built = buildChain(11, BLOCKS);
  const removed = built.chain.reorg(4);   // near-tip orphans; finalized region untouched
  assert.ok(removed.length > 0);
  const orphan = removed[0];
  const w = await mkWorld({ chain: built.chain, dyn: built.dyn });
  t.after(() => w.cleanup());
  const { chain, primary, archive } = w;
  await settle([primary, archive]);

  // canonical-but-unfinalized hash + requireCanonical: the authority resolves
  // canonicality first, then the primary may serve — flag forwarded verbatim
  const tip = chain.blocks[chain.blocks.length - 1];
  const r1 = await expect(t, w, 'eth_getBalance', [STATIC.resolver, { blockHash: tip.hash, requireCanonical: true }]);
  assert.ok(!r1.json.error);
  const served = methodCalls(primary, 'eth_getBalance').at(-1);
  assert.ok(served, 'verified primary may serve a canonical hash read');
  assert.deepEqual(served.params[1], { blockHash: lc(tip.hash), requireCanonical: true },
    'requireCanonical must reach the serving upstream verbatim');

  // orphan hash: the unverified primary must never see it — canonicality
  // resolution on the authority proves 'orphan', so the authority's own
  // hash-query semantics are forwarded verbatim
  primary.reset(); archive.reset();
  const r2 = await expect(t, w, 'eth_getBlockReceipts', [{ blockHash: orphan.hash, requireCanonical: true }]);
  assert.ok(Array.isArray(r2.json.result));
  assert.equal(primary.log.filter(e => JSON.stringify(e.params).includes(lc(orphan.hash).slice(2))).length, 0,
    'unverified primary must never see a requireCanonical read');
  const arcRc = methodCalls(archive, 'eth_getBlockReceipts').at(-1);
  assert.ok(arcRc, 'authority must serve the orphan hash verbatim');
  assert.equal(arcRc.params[0].blockHash, lc(orphan.hash));
});

test('reorg orphan: warmed tip hash keeps hash semantics; no durable row aliases the new fork', { timeout: 120000 }, async (t) => {
  const w = await mkWorld();
  t.after(() => w.cleanup());
  const { chain, primary, archive } = w;
  await settle([primary, archive]);
  const oldTip = chain.blocks[chain.blocks.length - 1];
  const oldHeight = unqty(oldTip.number);
  // warm the exact old tip through the hash lane (lands in header memory,
  // never durable — it is above F)
  const warm = await expect(t, w, 'eth_getBlockByHash', [oldTip.hash, false]);
  assert.equal(lc(warm.json.result.hash), lc(oldTip.hash));

  // reorg the tip, then advance until the orphaned height is finalized under
  // the NEW fork; a cached tip must never promote to canonical afterwards
  chain.reorg(2, { mutate: true });
  while (chain.finalizedHeight() < oldHeight) chain.mine();
  await w.svc.inner.proxy.refresh();
  const Fh2 = chain.finalizedHeight();
  assert.ok(oldHeight <= Fh2, 'orphaned height must be finalized now');

  // the fixture retains the orphan block: hash semantics return the OLD block
  const r2 = await expect(t, w, 'eth_getBlockByHash', [oldTip.hash, true]);
  assert.equal(lc(r2.json.result.hash), lc(oldTip.hash), 'orphan hash must return the old block');
  assert.equal(r2.json.result.transactions.length, oldTip.transactions.length);

  // receipts must not alias the new fork: the result is the accurate old
  // receipt set (pinned to the orphan hash) or an error — never new-fork data
  const rr = await expect(t, w, 'eth_getBlockReceipts', [{ blockHash: oldTip.hash }]);
  assert.ok(Array.isArray(rr.json.result));
  assert.equal(rr.json.result.length, oldTip.transactions.length);
  for (const rec of rr.json.result) {
    assert.equal(lc(rec.blockHash), lc(oldTip.hash), 'receipts must not alias the new fork');
  }

  // the orphan hash must exist nowhere in the durable tier: a cached near-tip
  // pointer can never be promoted to finalized canonicality by F advancing
  const hex = lc(oldTip.hash).slice(2).toUpperCase();
  assert.equal(dbCount(w.svc.dbPath, 'SELECT COUNT(*) c FROM canonical_headers WHERE hex(hash) = ?', [hex]), 0,
    'orphan hash must never enter canonical_headers');
  assert.equal(dbCount(w.svc.dbPath,
    'SELECT COUNT(*) c FROM point_results WHERE dep_hash IS NOT NULL AND hex(dep_hash) = ?', [hex]), 0,
    'orphan hash must never be durable-admitted');
});

// --------------------------------------------------- canonical log pointers
// The logs engine consumes canonical pointers through two ctx callbacks:
// cachedCanonicalHashAt (local-only: finalized in-memory pointers + the
// durable canonical_headers index) checks authority-served rows, while
// canonicalHashesAt batches distinct uncached heights through one bounded
// authority resolve send — reserved for finalized-primary strict checking.
// An archive-route read therefore buys ZERO resolve block-by-number calls
// (the 2-getLogs / 335-sequential-resolve production regression).

test('archive_only getLogs: zero resolve block-by-number over populated blocks', { timeout: 120000 }, async (t) => {
  // deterministic chain: one cfa log in EVERY block, so the finalized window
  // covers >=50 distinct populated heights by construction
  const chain = new Chain({ seed: 5, genesis: 0, finalityDepth: FINALITY });
  for (let i = 0; i < 80; i++) {
    chain.emit(STATIC.cfa, SIG('FlowUpdated'), [pad32(addr(`tok${i}`))]);
    chain.mine();
  }
  const w = await mkWorld({ chain, net: { primaryLogsMode: 'archive_only' } });
  t.after(() => w.cleanup());
  const { primary, archive, rpc } = w;
  await settle([primary, archive]);
  const Fh = w.F();
  assert.ok(Fh >= 50, `need >=50 populated finalized blocks, F=${Fh}`);
  const byNum = () => methodCalls(primary, 'eth_getBlockByNumber').length +
    methodCalls(archive, 'eth_getBlockByNumber').length;
  const filter = { fromBlock: qty(0), toBlock: qty(Fh), address: STATIC.cfa };

  // cold fill: authority rows are checked against LOCAL canonical pointers
  // only — a pointer miss is trusted, never an excuse for a resolve
  primary.reset(); archive.reset();
  const r1 = await rpc.call('eth_getLogs', [filter]);
  const v1 = verify('eth_getLogs', [filter], r1, w.oracle, 'archive-only cold fill');
  ok(t, v1, 'eth_getLogs');
  const distinct = new Set(r1.json.result.map(l => unqty(l.blockNumber)));
  assert.ok(distinct.size >= 50, `expected >=50 distinct populated heights, got ${distinct.size}`);
  assert.equal(byNum(), 0, 'archive-route fill must not buy canonical resolves');

  // warm read over committed coverage: still zero, and no upstream at all
  primary.reset(); archive.reset();
  const r2 = await rpc.call('eth_getLogs', [filter]);
  assert.deepEqual(canonLogs(r2.json.result), canonLogs(r1.json.result));
  assert.equal(byNum(), 0, 'covered re-read must not buy canonical resolves');
  assert.equal(upCalls(primary, archive), 0, 'committed coverage must be a pure hit');
});

test('getLogs: cached-pointer and intra-reply hash conflicts reject without committing coverage', { timeout: 120000 }, async (t) => {
  const w = await mkWorld({ net: { primaryLogsMode: 'archive_only' } });
  t.after(() => w.cleanup());
  const { primary, archive, rpc, chain } = w;
  await settle([primary, archive]);
  const Fh = w.F();
  const badHash = `0x${'ab'.repeat(32)}`;
  const orig = archive._dispatch.bind(archive);

  // cached canonical pointer conflict: prime the pointer at a height carrying
  // a cfa log via a finalized block read, then have the archive stamp those
  // rows with a foreign block hash
  const h = chain.blocks.filter(b => unqty(b.number) <= Fh).map(b => unqty(b.number)).reverse()
    .find(n => chain.block(n)._logs.some(l => lc(l.address) === STATIC.cfa));
  assert.ok(h !== undefined, 'need a finalized block carrying a cfa log');
  await expect(t, w, 'eth_getBlockByNumber', [qty(h), false]);
  archive._dispatch = (m, p) => {
    const out = orig(m, p);
    if (m === 'eth_getLogs' && Array.isArray(out)) {
      for (const l of out) if (unqty(l.blockNumber) === h) l.blockHash = badHash;
    }
    return out;
  };
  const fConf = { fromBlock: qty(h), toBlock: qty(Math.min(Fh, h + 10)), address: STATIC.cfa };
  const rConf = await rpc.call('eth_getLogs', [fConf]);
  archive._dispatch = orig;
  assert.ok(rConf.json.error, 'rows conflicting with a cached canonical pointer must reject');
  assert.match(rConf.json.error.message, /canonical pointer/i, 'expected LogDataError conflict message');

  // the corrected retry must not commit coverage for the conflicted region,
  // and the foreign rows must never land in the durable tier
  assert.equal(dbCount(w.svc.dbPath,
    'SELECT COUNT(*) c FROM log_coverage WHERE lo <= ? AND hi >= ?', [h, h]), 0,
    'conflicted region must never commit coverage');
  assert.equal(dbCount(w.svc.dbPath,
    'SELECT COUNT(*) c FROM logs WHERE hex(block_hash) = ?', [badHash.slice(2).toUpperCase()]), 0,
    'conflicting rows must never reach the durable tier');

  // same-height divergent hashes inside ONE reply reject too, with no cached
  // pointer involved at all
  const h2 = chain.blocks.filter(b => unqty(b.number) <= Fh).map(b => unqty(b.number))
    .find(n => chain.block(n)._logs.length >= 2);
  assert.ok(h2 !== undefined, 'need a finalized block with >=2 logs');
  archive._dispatch = (m, p) => {
    const out = orig(m, p);
    if (m === 'eth_getLogs' && Array.isArray(out)) {
      let flip = false;
      for (const l of out) if (unqty(l.blockNumber) === h2 && (flip = !flip)) l.blockHash = badHash;
    }
    return out;
  };
  const rSplit = await rpc.call('eth_getLogs', [{ fromBlock: qty(h2), toBlock: qty(h2) }]);
  archive._dispatch = orig;
  assert.ok(rSplit.json.error, 'same-height divergent hashes must reject');
  assert.match(rSplit.json.error.message, /conflict/i);
  assert.equal(dbCount(w.svc.dbPath,
    'SELECT COUNT(*) c FROM logs WHERE hex(block_hash) = ?', [badHash.slice(2).toUpperCase()]), 0,
    'split-hash rows must never reach the durable tier');
  assert.equal(dbCount(w.svc.dbPath,
    'SELECT COUNT(*) c FROM log_coverage WHERE lo <= ? AND hi >= ?', [h2, h2]), 0,
    'split-hash region must never commit coverage');
});

test('durable fill reuses the resolved authority body: one by-number per fresh height', { timeout: 120000 }, async (t) => {
  // sole-authority world: the canonical resolve for a finalized numeric
  // eth_getBlockByNumber(h,false) IS the exact wire payload the authority
  // fill leg needs — exactly ONE by-number call for that height, never a
  // verbatim duplicate re-fetch. A full=true call still buys the real body.
  const w = await mkWorld({ prim: { none: true } });
  t.after(() => w.cleanup());
  const { archive, chain } = w;
  await settle([archive]);
  const nonEmpty = chain.blocks.filter(b => unqty(b.number) <= w.F() && b.transactions.length > 0).at(-1);
  assert.ok(nonEmpty, 'need a finalized non-empty block');
  const h = unqty(nonEmpty.number);

  archive.reset();
  const r1 = await expect(t, w, 'eth_getBlockByNumber', [qty(h), false]);
  assert.equal(lc(r1.json.result.hash), lc(nonEmpty.hash));
  const byNum = methodCalls(archive, 'eth_getBlockByNumber').filter(e => e.params[0] === qty(h));
  assert.equal(byNum.length, 1, 'resolve + fill must share ONE authority by-number call');
  assert.deepEqual(byNum[0].params, [qty(h), false]);

  // full-body reads are not reusable — a true-form call fetches the body
  archive.reset();
  const r2 = await expect(t, w, 'eth_getBlockByNumber', [qty(h), true]);
  assert.equal(r2.json.result.transactions.length, nonEmpty.transactions.length);
  for (const tx of r2.json.result.transactions) {
    assert.equal(typeof tx, 'object', 'full=true must carry transaction objects');
  }
  const byNum2 = methodCalls(archive, 'eth_getBlockByNumber').filter(e => e.params[0] === qty(h));
  assert.equal(byNum2.length, 1, 'full=true still performs a real body fetch');
  assert.deepEqual(byNum2[0].params, [qty(h), true]);
});

test('volatile numeric getLogs: zero canonical resolves', { timeout: 120000 }, async (t) => {
  const w = await mkWorld();
  t.after(() => w.cleanup());
  const { primary, archive, rpc } = w;
  await settle([primary, archive]);
  const Fh = w.F();
  const head = w.chain.height();
  assert.ok(head > Fh, 'need unfinalized headroom');
  const filter = { fromBlock: qty(Fh + 1), toBlock: qty(head), address: STATIC.cfa };
  primary.reset(); archive.reset();
  const r = await rpc.call('eth_getLogs', [filter]);
  const v = verify('eth_getLogs', [filter], r, w.oracle, 'volatile numeric logs');
  ok(t, v, 'eth_getLogs');
  const byNum = methodCalls(primary, 'eth_getBlockByNumber').length +
    methodCalls(archive, 'eth_getBlockByNumber').length;
  assert.equal(byNum, 0, 'volatile fills verify against per-request expectations, never canonical resolves');
});

const missingHistory = { __error: true, code: -32001, message: 'block not found: hash 0xd955' };
const historicalRevert = { code: -32000, message: 'historical backend error: execution reverted', data: '0x1234' };
const stateArgs = block => [{ to: STATIC.resolver, data: '0x6f307dc3' }, { blockHash: block.hash }];

test('historical revert retries hex once without teaching numeric selectors or contacting stateFallback', async t => {
  const { chain } = buildChain(3, BLOCKS);
  const extra = await new Upstream({ chain }).start();
  t.after(() => extra.close());
  const w = await mkWorld({ chain, prim: { none: true }, net: { stateFallback: extra.url } });
  t.after(() => w.cleanup());
  const { archive, rpc } = w;
  const block = chain.block(31);
  const dispatch = archive._dispatch.bind(archive);
  archive._dispatch = (m, p) => {
    if (m !== 'eth_call') return dispatch(m, p);
    if (p[1] === block.number) throw historicalRevert;
    return missingHistory;
  };
  // First request resolves the unknown hash, second uses the finalized header.
  for (let i = 0; i < 2; i++) {
    archive.reset();
    const r = await rpc.call('eth_call', stateArgs(block));
    assert.deepEqual(r.json.error, historicalRevert);
    assert.deepEqual(methodCalls(archive, 'eth_call').map(e => e.params[1]), [{ blockHash: block.hash }, block.number]);
  }
  archive._dispatch = (m, p) => m === 'eth_call' ? '0xab' : dispatch(m, p);
  assert.equal((await rpc.call('eth_call', stateArgs(block))).json.result, '0xab');
  assert.equal(extra.calls, 0);
});

test('stateFallback checks chain and block, retries history misses and caches valid state', async t => {
  const { chain } = buildChain(3, BLOCKS);
  const extra = await new Upstream({ chain }).start();
  t.after(() => extra.close());
  const w = await mkWorld({ chain, prim: { none: true }, net: { stateFallback: extra.url } });
  t.after(() => w.cleanup());
  const { archive, rpc } = w;
  const block = chain.block(31);
  const orig = archive._dispatch.bind(archive);
  archive._dispatch = (m, p) => m === 'eth_call' ? missingHistory : orig(m, p);
  const dispatch = extra._dispatch.bind(extra);
  extra._dispatch = (m, p) => {
    if (m === 'eth_call') return p[1] === block.number ? '0xab' : missingHistory;
    if (m === 'eth_getBlockByNumber' && p[0] !== block.number) return { ...block, number: p[0] };
    return dispatch(m, p);
  };
  assert.equal((await rpc.call('eth_call', stateArgs(block))).json.result, '0xab');
  assert.equal((await rpc.call('eth_call', stateArgs(block))).json.result, '0xab');
  for (const up of [archive, extra]) {
    assert.deepEqual(methodCalls(up, 'eth_call').map(e => e.params[1]), [{ blockHash: block.hash }, block.number]);
  }
  const other = chain.block(32);
  await expect(t, w, 'eth_getBlockByHash', [other.hash, true]);
  assert.ok((await rpc.call('eth_call', stateArgs(other))).json.error);
  assert.deepEqual(methodCalls(extra, 'eth_call').at(-1).params[1], { blockHash: other.hash });
  assert.equal(methodCalls(extra, 'eth_chainId').length, 1);
});

test('wrong-chain stateFallback is quarantined before any state request', async t => {
  const { chain } = buildChain(3, BLOCKS);
  const extra = await new Upstream({ chain, chainId: 99 }).start();
  t.after(() => extra.close());
  const w = await mkWorld({ chain, prim: { none: true }, net: { stateFallback: extra.url } });
  t.after(() => w.cleanup());
  const orig = w.archive._dispatch.bind(w.archive);
  w.archive._dispatch = (m, p) => m === 'eth_call' ? missingHistory : orig(m, p);
  for (const h of [31, 32]) assert.ok((await w.rpc.call('eth_call', stateArgs(chain.block(h)))).json.error);
  assert.deepEqual(extra.log.map(e => e.method), ['eth_chainId']);
});

test('finalized archive log hints skip block resolution and preserve real durable headers until reorg', async t => {
  const { ProxyService } = require('../dist/proxy.js');
  const { Metrics } = require('../dist/metrics.js');
  const { Logger } = require('../dist/logger.js');
  const { CacheDb } = require('../dist/db/index.js');
  const { chain } = buildChain(3, BLOCKS);
  const archive = await new Upstream({ chain }).start();
  const db = new CacheDb(':memory:', 16 << 20);
  const p = new ProxyService([{ name: 't', fallback: archive.url, bucketWidth: W, genesisBlock: 0 }], db, new Metrics(), new Logger('none'));
  t.after(async () => { await p.close(); await db.close(); archive.close(); });
  await p.ready();
  const request = (method, ...params) => p.handle('t', { jsonrpc: '2.0', id: 1, method, params });
  const logs = await request('eth_getLogs', { fromBlock: qty(10), toBlock: qty(44) });
  const [hash, next] = [...new Set(logs.result.map(l => l.blockHash))];
  assert.ok(next);
  const net = p.nets.get('t');
  const ns = p.pointNs(net);
  assert.equal(await db.headerGet(ns, { hash }), undefined);
  assert.equal(net.memHeaders.has(hash), false);
  archive.reset();
  const block = await request('eth_getBlockByHash', hash, true);
  assert.equal(block.result.hash, hash);
  assert.equal((await db.headerGet(ns, { hash })).parentHash, block.result.parentHash);
  assert.deepEqual(await request('eth_getBlockByHash', hash, true), block);
  assert.deepEqual(archive.log.map(e => e.method), ['eth_getBlockByHash']);
  const dispatch = archive._dispatch.bind(archive);
  for (const bad of [{ number: '0x0' }, { hash }, { transactions: [hash] }]) {
    archive._dispatch = (m, args) => m === 'eth_getBlockByHash' ? { ...dispatch(m, args), ...bad } : dispatch(m, args);
    assert.ok((await request('eth_getBlockByHash', next, true)).error);
  }
  assert.equal(await db.headerGet(ns, { hash: next }), undefined);
  assert.ok(net.logHeights.has(next));
  net.fin.deps.onConflict('test reorg');
  assert.equal(net.logHeights.has(next), false);
});
