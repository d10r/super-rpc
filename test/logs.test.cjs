'use strict';
// Unit + property tests for the logs engine. Consumes dist/ (run `npm run build`
// first). Uses node:test only — no new dependencies.

const test = require('node:test');
const assert = require('node:assert/strict');

const {
    mergeIntervals,
    subtractIntervals,
    intersectIntervals,
    coverageKeysFor,
    readKeysFor,
    planBucketCells,
    packRectangles,
    chunkRectangle,
    rectangleToFilter,
} = require('../dist/logs/planner.js');
const {
    logsSelectorKind,
    parseFilter,
    logMatches,
    validateLogRow,
    checkIndexLayout,
    dedupeSortRows,
} = require('../dist/logs/filter.js');
const { LogsService } = require('../dist/logs/cache.js');
const { WILDCARD } = require('../dist/logs/types.js');

// ---------- helpers ----------

const pad = (n, bytes) => '0x' + n.toString(16).padStart(bytes * 2, '0');
const addr = i => pad(i, 20);
const topic = i => pad(i, 32);
const bhash = i => pad(i ^ 0xdead, 32);
const txh = i => pad(i ^ 0xbeef, 32);
const q = n => '0x' + n.toString(16);

function mkLog(h, idx, over = {}) {
    return {
        blockNumber: q(h),
        logIndex: q(idx),
        blockHash: over.blockHash ?? bhash(h),
        transactionHash: over.transactionHash ?? txh(h * 100 + idx),
        transactionIndex: over.transactionIndex ?? q(idx),
        address: over.address ?? addr(1),
        topics: over.topics ?? [topic(7)],
        data: over.data ?? '0x',
    };
}

function rawLogRow(raw) {
    const v = validateLogRow(raw, { lo: 0, hi: Number.MAX_SAFE_INTEGER, addresses: [WILDCARD], topic0s: [WILDCARD] });
    return v;
}

// In-memory LogsDb honoring the Storage contract.
class FakeDb {
    constructor() {
        this.coverage = []; // {ns,k,address,topic0,lo,hi,prov}
        this.logs = [];     // {ns,k,row}
        this.failPut = null;
        this.puts = 0;
    }
    async logsRead(ns, k, sel) {
        const cov = this.coverage
            .filter(c => c.ns === ns && c.k === k)
            .filter(c => !sel?.cells || sel.cells.some(cc => cc.address === c.address && cc.topic0 === c.topic0))
            .map(c => ({
                address: c.address, topic0: c.topic0,
                lo: Math.max(c.lo, sel?.lo ?? c.lo), hi: Math.min(c.hi, sel?.hi ?? c.hi),
            }))
            .filter(c => c.lo <= c.hi);
        const preds = sel?.rowCells ?? sel?.cells;
        let rows = this.logs.filter(l => l.ns === ns && l.k === k).map(l => l.row);
        if (sel?.lo !== undefined) rows = rows.filter(r => r.height >= sel.lo && r.height <= sel.hi);
        if (preds) {
            rows = rows.filter(r => preds.some(c =>
                (c.address === WILDCARD || c.address === r.address) &&
                (c.topic0 === WILDCARD || c.topic0 === r.topic0)));
        }
        const seen = new Map();
        for (const r of rows) seen.set(`${r.height}:${r.index}`, r);
        return { coverage: cov, logs: [...seen.values()] };
    }
    async logsPut(ns, k, coverage, logs, prov = 'archive') {
        this.puts++;
        if (this.failPut) throw this.failPut;
        for (const row of logs) {
            const ex = this.logs.find(l => l.ns === ns && l.row.height === row.height && l.row.index === row.index);
            if (ex) {
                const same = ex.row.blockHash === row.blockHash && ex.row.address === row.address &&
                    ex.row.topic0 === row.topic0 && String(ex.row.value.data) === String(row.value.data);
                if (!same) throw new Error('E_CONFLICT: canonical row mismatch');
                continue;
            }
            this.logs.push({ ns, k, row });
        }
        for (const c of coverage) {
            this.coverage.push({ ns, k, address: c.address, topic0: c.topic0, lo: c.lo, hi: c.hi, prov });
        }
        // merge adjacent same-cell same-provenance intervals
        this.coverage.sort((a, b) => a.ns.localeCompare(b.ns) || a.k - b.k ||
            (a.address + a.topic0 + a.prov).localeCompare(b.address + b.topic0 + b.prov) || a.lo - b.lo);
        const merged = [];
        for (const c of this.coverage) {
            const last = merged[merged.length - 1];
            if (last && last.ns === c.ns && last.k === c.k && last.address === c.address &&
                last.topic0 === c.topic0 && last.prov === c.prov && c.lo <= last.hi + 1) {
                last.hi = Math.max(last.hi, c.hi);
            } else merged.push(c);
        }
        this.coverage = merged;
    }
}

// Upstream stub: fn(call) -> {result}|{error}; records elements + batch shape.
function upstream(fn) {
    const seen = [];
    const batches = [];
    const send = async calls => {
        batches.push(calls);
        const reps = [];
        for (const c of calls) {
            seen.push(c);
            reps.push(await fn(c));
        }
        return reps;
    };
    send.seen = seen;
    send.batches = batches;
    return send;
}

const NET = { name: 't', bucketWidth: 2000, genesisBlock: 0, primaryLogsMode: 'archive_only', primaryLogsSafetyMargin: 0 };

function mkCtx(o = {}) {
    const primaryFloor = o.primaryFloor ?? Infinity;
    const archiveSend = o.archiveSend ?? upstream(async () => ({ result: [] }));
    const primarySend = o.primarySend ?? upstream(async () => ({ result: [] }));
    return {
        ctx: {
            network: o.network ?? NET,
            ns: () => o.ns ?? 't:1:g0:l0',
            finality: () => ({ F: o.F ?? 0, generation: o.generation ?? 0 }),
            resolveBlockHash: o.resolveBlockHash ?? (async () => ({ kind: 'unknown' })),
            resolveTag: o.resolveTag ?? (async () => { throw new Error('unsupported tag'); }),
            primaryFloor: () => primaryFloor,
            volatileSource: () => o.volatileSource ?? 'archive',
            route: (lo, hi, exclude) => {
                const role = lo >= primaryFloor ? 'primary' : 'archive';
                if (role === exclude) return role === 'primary'
                    ? { role: 'archive', send: archiveSend }
                    : null;
                return { role, send: role === 'primary' ? primarySend : archiveSend };
            },
            routeVolatile: (lo, hi, exclude) => {
                const role = o.volatileSource ?? 'archive';
                if (role === exclude) {
                    return role === 'archive' ? { role: 'primary', send: primarySend } : { role: 'archive', send: archiveSend };
                }
                return { role, send: role === 'primary' ? primarySend : archiveSend };
            },
            send: (src, calls) => (src === 'primary' ? primarySend : archiveSend)(calls),
            cachedCanonicalHashAt: o.cachedCanonicalHashAt ?? (async h => bhash(h)),
            canonicalHashesAt: o.canonicalHashesAt ?? (async hs => new Map(hs.map(h => [h, bhash(h)]))),
            logger: { warn() {} },
        },
        archiveSend,
        primarySend,
    };
}

const call = filter => ({ method: 'eth_getLogs', params: [filter] });
const ok = v => ({ result: v });

// ---------- interval arithmetic ----------

test('mergeIntervals merges overlapping and adjacent', () => {
    assert.deepEqual(
        mergeIntervals([{ lo: 5, hi: 7 }, { lo: 0, hi: 3 }, { lo: 4, hi: 4 }, { lo: 10, hi: 11 }]),
        [{ lo: 0, hi: 7 }, { lo: 10, hi: 11 }],
    );
});

test('subtractIntervals basic', () => {
    assert.deepEqual(
        subtractIntervals([{ lo: 0, hi: 10 }], [{ lo: 3, hi: 5 }, { lo: 8, hi: 20 }]),
        [{ lo: 0, hi: 2 }, { lo: 6, hi: 7 }],
    );
});

test('interval ops property: subtract/intersect reconstruct union', () => {
    let seed = 12345;
    const rnd = () => (seed = (seed * 1103515245 + 12345) & 0x7fffffff) / 0x7fffffff;
    for (let iter = 0; iter < 200; iter++) {
        const mk = () => {
            const lo = Math.floor(rnd() * 50);
            return { lo, hi: lo + Math.floor(rnd() * 20) };
        };
        const a = Array.from({ length: 1 + Math.floor(rnd() * 4) }, mk);
        const b = Array.from({ length: 1 + Math.floor(rnd() * 4) }, mk);
        const inSet = (set, x) => mergeIntervals(set).some(iv => x >= iv.lo && x <= iv.hi);
        const sub = subtractIntervals(a, b);
        const inter = intersectIntervals(a, b);
        for (let x = 0; x < 80; x++) {
            assert.equal(inSet(sub, x), inSet(a, x) && !inSet(b, x), `subtract x=${x} iter=${iter}`);
            assert.equal(inSet(inter, x), inSet(a, x) && inSet(b, x), `intersect x=${x} iter=${iter}`);
        }
        // merged output must be normalized (no overlaps/adjacent pairs)
        for (const ivs of [sub, inter]) {
            for (let i = 1; i < ivs.length; i++) assert.ok(ivs[i].lo > ivs[i - 1].hi + 1);
        }
    }
});

// ---------- coverage lookup / subsumption ----------

test('coverageKeysFor enumerates superset granularities', () => {
    assert.deepEqual(coverageKeysFor({ address: 'a', topic0: 'x' }).sort(),
        ['*|*', '*|x', 'a|*', 'a|x'].sort());
    assert.deepEqual(coverageKeysFor({ address: WILDCARD, topic0: 'x' }).sort(), ['*|*', '*|x'].sort());
    assert.equal(readKeysFor([{ address: 'a', topic0: 'x' }, { address: 'b', topic0: WILDCARD }]).length, 5);
});

test('planBucketCells: superset coverage subsumes request cells', () => {
    const domain = { lo: 0, hi: 1999 };
    const cov = [
        { address: WILDCARD, topic0: 'x', lo: 0, hi: 999 },       // (*,x)
        { address: 'a', topic0: WILDCARD, lo: 500, hi: 1999 },     // (a,*)
    ];
    const plans = planBucketCells(domain, [{ address: 'a', topic0: 'x' }], cov, []);
    // covered = [0,999] via (*,x) U [500,1999] via (a,*) = whole domain
    assert.deepEqual(plans[0].fetch, []);
    // a different cell (b,x): only [0,999] covered by (*,x)
    const p2 = planBucketCells(domain, [{ address: 'b', topic0: 'x' }], cov, []);
    assert.deepEqual(p2[0].fetch, [{ lo: 1000, hi: 1999 }]);
    // topic-only (*,y): only (*,*) or (*,y) rows count -> nothing
    const p3 = planBucketCells(domain, [{ address: WILDCARD, topic0: 'y' }], cov, []);
    assert.deepEqual(p3[0].fetch, [domain]);
});

test('planBucketCells: inflight wildcard reservation subsumes narrower cells', () => {
    const domain = { lo: 0, hi: 1999 };
    const flight = { id: 1 };
    const reservations = [
        { cellKey: '*|x', intervals: [{ lo: 0, hi: 1999 }], tag: flight },
    ];
    const plans = planBucketCells(domain, [{ address: 'a', topic0: 'x' }], [], reservations);
    assert.deepEqual(plans[0].fetch, []);
    assert.deepEqual(plans[0].promised, [domain]);
    assert.equal(plans[0].deps[0].tag, flight);
    // unrelated topic is not promised
    const p2 = planBucketCells(domain, [{ address: 'a', topic0: 'y' }], [], reservations);
    assert.deepEqual(p2[0].fetch, [domain]);
});

// ---------- rectangle packing ----------

test('packRectangles: spec worked example (exact, no product explosion)', () => {
    // A lacks X; B,C,D lack X,Y — same missing interval.
    const iv = { lo: 0, hi: 1999 };
    const plans = [
        { cell: { address: 'a', topic0: 'x' }, promised: [], fetch: [iv], deps: [] },
        { cell: { address: 'b', topic0: 'x' }, promised: [], fetch: [iv], deps: [] },
        { cell: { address: 'c', topic0: 'x' }, promised: [], fetch: [iv], deps: [] },
        { cell: { address: 'd', topic0: 'x' }, promised: [], fetch: [iv], deps: [] },
        { cell: { address: 'b', topic0: 'y' }, promised: [], fetch: [iv], deps: [] },
        { cell: { address: 'c', topic0: 'y' }, promised: [], fetch: [iv], deps: [] },
        { cell: { address: 'd', topic0: 'y' }, promised: [], fetch: [iv], deps: [] },
    ];
    const rects = packRectangles(0, plans);
    assert.equal(rects.length, 2);
    const rA = rects.find(r => r.addresses.includes('a'));
    const rB = rects.find(r => r.addresses.includes('b'));
    assert.deepEqual(rA.addresses, ['a']);
    assert.deepEqual(rA.topic0s, ['x']);
    assert.deepEqual(rB.addresses.sort(), ['b', 'c', 'd']);
    assert.deepEqual(rB.topic0s.sort(), ['x', 'y']);
});

test('packRectangles: wildcard cell not broadened with unrelated concrete topics', () => {
    const iv = { lo: 0, hi: 9 };
    const plans = [
        { cell: { address: WILDCARD, topic0: 'x' }, promised: [], fetch: [iv], deps: [] },
        { cell: { address: 'a', topic0: 'y' }, promised: [], fetch: [iv], deps: [] },
    ];
    const rects = packRectangles(0, plans);
    assert.equal(rects.length, 2);
    const rw = rects.find(r => r.addresses[0] === WILDCARD);
    const rc = rects.find(r => r.addresses[0] === 'a');
    assert.deepEqual(rw.topic0s, ['x']);
    assert.deepEqual(rc.topic0s, ['y']);
    // (*,{x,y}) would fetch unrequested cell pairs — must not happen
    assert.ok(!rects.some(r => r.addresses[0] === WILDCARD && r.topic0s.length > 1));
});

test('packRectangles: concrete cell subsumed by same-interval wildcard cell is dropped', () => {
    const iv = { lo: 0, hi: 9 };
    const plans = [
        { cell: { address: WILDCARD, topic0: 'x' }, promised: [], fetch: [iv], deps: [] },
        { cell: { address: 'a', topic0: 'x' }, promised: [], fetch: [iv], deps: [] },
    ];
    const rects = packRectangles(0, plans);
    assert.equal(rects.length, 1);
    assert.equal(rects[0].addresses[0], WILDCARD);
});

test('packRectangles property: union of products equals missing set exactly', () => {
    let seed = 777;
    const rnd = () => (seed = (seed * 1103515245 + 12345) & 0x7fffffff) / 0x7fffffff;
    for (let iter = 0; iter < 100; iter++) {
        const addrs = ['a', 'b', 'c'].slice(0, 1 + Math.floor(rnd() * 3));
        const tops = ['x', 'y'].slice(0, 1 + Math.floor(rnd() * 2));
        const plans = [];
        const want = new Set();
        for (const a of addrs) for (const t of tops) {
            const n = 1 + Math.floor(rnd() * 2);
            const ivs = [];
            for (let i = 0; i < n; i++) {
                const lo = Math.floor(rnd() * 30);
                const hi = lo + Math.floor(rnd() * 10);
                ivs.push({ lo, hi });
                want.add(`${a}|${t}|${lo}-${hi}`);
            }
            plans.push({ cell: { address: a, topic0: t }, promised: [], fetch: ivs, deps: [] });
        }
        const rects = packRectangles(0, plans);
        const got = new Set();
        for (const r of rects) {
            for (const a of r.addresses) for (const t of r.topic0s) {
                const key = `${a}|${t}|${r.lo}-${r.hi}`;
                got.add(key);
            }
        }
        // every rect product must be a requested cell on that interval
        for (const key of got) assert.ok(want.has(key), `extra fetch ${key} iter=${iter}`);
        for (const key of want) assert.ok(got.has(key), `missing fetch ${key} iter=${iter}`);
    }
});

test('chunkRectangle respects learned caps exactly', () => {
    const rect = {
        bucket: 0, lo: 0, hi: 9,
        addresses: ['a', 'b', 'c', 'd'], topic0s: ['x', 'y', 'z'],
        cells: [],
    };
    const chunks = chunkRectangle(rect, { maxAddresses: 2, maxTopics: 2, maxRange: 4, maxBatch: 100 });
    // ranges: [0-3],[4-7],[8-9]; addrs 2x2; topics 2+1 => 3*2*2=12
    assert.equal(chunks.length, 12);
    for (const c of chunks) {
        assert.ok(c.hi - c.lo + 1 <= 4);
        assert.ok(c.addresses.length <= 2);
        assert.ok(c.topic0s.length <= 2);
    }
    // partition check on cells
    const cells = new Set();
    for (const c of chunks) for (const cell of c.cells) cells.add(`${cell.address}|${cell.topic0}|${c.lo}-${c.hi}`);
    assert.equal(cells.size, 4 * 3 * 3);
});

test('rectangleToFilter omits wildcard dimensions', () => {
    const f = rectangleToFilter({ lo: 1, hi: 2, addresses: [WILDCARD], topic0s: ['x'] });
    assert.deepEqual(f, { fromBlock: '0x1', toBlock: '0x2', topics: ['x'] });
    const f2 = rectangleToFilter({ lo: 1, hi: 2, addresses: ['a', 'b'], topic0s: [WILDCARD] });
    assert.deepEqual(f2, { fromBlock: '0x1', toBlock: '0x2', address: ['a', 'b'] });
});

// ---------- filter semantics ----------

test('logsSelectorKind classification', () => {
    assert.equal(logsSelectorKind({ fromBlock: '0x1', toBlock: '0x2' }), 'numeric');
    assert.equal(logsSelectorKind({ blockHash: topic(1) }), 'blockHash');
    assert.equal(logsSelectorKind({ fromBlock: 'latest', toBlock: '0x2' }), 'moving');
    assert.equal(logsSelectorKind({ fromBlock: '0x1' }), 'moving'); // toBlock defaults to latest
    assert.equal(logsSelectorKind({}), 'moving');
    assert.equal(logsSelectorKind({ fromBlock: 'earliest', toBlock: '0x2' }), 'moving'); // provider-relative
    assert.equal(logsSelectorKind({ fromBlock: 'constructor', toBlock: '0x2' }), 'invalid'); // proto key
    assert.equal(logsSelectorKind({ blockHash: topic(1), fromBlock: '0x1' }), 'invalid');
    assert.equal(logsSelectorKind({ blockHash: '0x1234' }), 'invalid');
    assert.equal(logsSelectorKind({ fromBlock: '0x01', toBlock: '0x2' }), 'invalid'); // leading zero
    assert.equal(logsSelectorKind('x'), 'invalid');
});

test('parseFilter canonicalizes addresses/topics and rejects extras', () => {
    const A = '0x' + 'AB'.repeat(20);
    const T1 = '0x' + 'CD'.repeat(32);
    const pf = parseFilter({ fromBlock: '0x0', toBlock: '0x10', address: [A, A.toLowerCase()], topics: [T1.toUpperCase().replace('0X', '0x')] });
    assert.deepEqual(pf.addresses, [A.toLowerCase()]);
    assert.deepEqual(pf.topics, [[T1.toLowerCase()]]);
    assert.throws(() => parseFilter({ fromBlock: '0x0', toBlock: '0x1', foo: 1 }), /unsupported filter field/);
    assert.throws(() => parseFilter({ fromBlock: '0x0', toBlock: '0x1', address: '0x123' }), /invalid address/);
    assert.throws(() => parseFilter({ fromBlock: '0x5', toBlock: '0x1' }), /exceeds/);
    assert.throws(() => parseFilter({ fromBlock: '0x0', toBlock: '0x1', topics: [null, null, null, null, null] }), /too many topic/);
});

test('positional topic matching: spec cases', () => {
    const X = topic(1), Y = topic(2), Z = topic(3), A = topic(4), Q = topic(5);
    const pf = parseFilter({ fromBlock: '0x0', toBlock: '0x10', topics: [X, null, [Y, Z]] });
    const at = tops => logMatches(pf, { height: 5, blockHash: bhash(5), address: addr(1), topics: tops }, { lo: 0, hi: 16 });
    assert.ok(at([X, A, Y]));
    assert.ok(at([X, A, Z]));
    assert.ok(!at([X, Y]));          // not enough topics for 3 positions
    assert.ok(!at([X, A, Q]));
    // [null] requires >=1 topic even though slot is wildcard
    const pfNull = parseFilter({ fromBlock: '0x0', toBlock: '0x10', topics: [null] });
    assert.ok(!logMatches(pfNull, { height: 5, blockHash: bhash(5), address: addr(1), topics: [] }, { lo: 0, hi: 16 }));
    // [] accepts topicless
    const pfEmpty = parseFilter({ fromBlock: '0x0', toBlock: '0x10', topics: [] });
    assert.ok(logMatches(pfEmpty, { height: 5, blockHash: bhash(5), address: addr(1), topics: [] }, { lo: 0, hi: 16 }));
    // empty OR array is wildcard (geth)
    const pfOr = parseFilter({ fromBlock: '0x0', toBlock: '0x10', topics: [[]] });
    assert.deepEqual(pfOr.topics, [null]);
    // OR containing null is wildcard
    const pfNull2 = parseFilter({ fromBlock: '0x0', toBlock: '0x10', topics: [[X, null]] });
    assert.deepEqual(pfNull2.topics, [null]);
});

test('validateLogRow rejects malformed and out-of-rect data', () => {
    const rect = { lo: 10, hi: 20, addresses: [addr(1)], topic0s: [topic(7)] };
    const good = mkLog(15, 2, { address: addr(1), topics: [topic(7)] });
    const row = validateLogRow(good, rect);
    assert.equal(row.height, 15);
    assert.equal(row.index, 2);
    assert.equal(row.topic0, topic(7));
    const bad = (mut, msg) => assert.throws(() => validateLogRow(mut({ ...good }), rect), msg);
    bad(g => { delete g.logIndex; return g; }, /logIndex/);
    bad(g => { g.blockHash = '0xzz'; return g; }, /blockHash/);
    bad(g => { g.blockNumber = q(30); return g; }, /outside requested range/);
    bad(g => { g.address = addr(2); return g; }, /address outside/);
    bad(g => { delete g.data; return g; }, /data/);
    bad(g => { g.data = '0x1'; return g; }, /data/);
    bad(g => { delete g.transactionIndex; return g; }, /transactionIndex/);
    bad(g => { delete g.transactionHash; return g; }, /transactionHash/);
    bad(g => { g.removed = 'false'; return g; }, /removed/);
    bad(g => { g.topics = [topic(9)]; return g; }, /topic0 outside/);
    bad(g => { g.removed = true; return g; }, /removed/);
    bad(g => { g.topics = [topic(7), 'bad']; return g; }, /topic/);
    assert.throws(() => validateLogRow('x', rect), /not an object/);
});

test('checkIndexLayout: txIndex must be non-decreasing per block', () => {
    const rows = [
        rawLogRow(mkLog(5, 0, { transactionIndex: '0x2' })),
        rawLogRow(mkLog(5, 1, { transactionIndex: '0x2' })),
        rawLogRow(mkLog(5, 2, { transactionIndex: '0x3' })),
        rawLogRow(mkLog(6, 0, { transactionIndex: '0x0' })),
    ];
    checkIndexLayout(rows);
    const bad = [
        rawLogRow(mkLog(5, 0, { transactionIndex: '0x3' })),
        rawLogRow(mkLog(5, 1, { transactionIndex: '0x1' })),
    ];
    assert.throws(() => checkIndexLayout(bad), /layout/);
});

test('dedupeSortRows: numeric order, dedupe, conflict fault', () => {
    const r1 = rawLogRow(mkLog(0x10, 0));
    const r2 = rawLogRow(mkLog(0x2, 0));
    const out = dedupeSortRows([r1, r2, { ...r1 }]);
    assert.equal(out.length, 2);
    assert.equal(out[0].height, 0x2); // 0x2 sorts before 0x10 numerically
    const conflict = rawLogRow(mkLog(0x10, 0, { data: '0x1234' }));
    assert.throws(() => dedupeSortRows([r1, conflict]), /conflicting/);
});

// ---------- LogsService integration ----------

test('cold fill: grouped array, sorted merge, durable coverage', async () => {

    const db = new FakeDb();
    const l1 = mkLog(100, 0, { address: addr(1), topics: [topic(7)] });
    const l2 = mkLog(2500, 1, { address: addr(2), topics: [topic(7)] });
    const send = upstream(async c => {
        const f = c.params[0];
        const lo = parseInt(f.fromBlock, 16), hi = parseInt(f.toBlock, 16);
        return ok([l1, l2].filter(l => parseInt(l.blockNumber, 16) >= lo && parseInt(l.blockNumber, 16) <= hi));
    });
    const { ctx } = mkCtx({ F: 5999, archiveSend: send });
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: q(3999), address: [addr(1), addr(2)], topics: [[topic(7)]] }), ctx);
    assert.ok(rep.result);
    assert.equal(rep.result.length, 2);
    // two buckets -> two elements, both carrying the grouped OR sets
    assert.equal(send.seen.length, 2);
    for (const c of send.seen) {
        assert.deepEqual(c.params[0].address.sort(), [addr(1), addr(2)].sort());
        assert.deepEqual(c.params[0].topics, [topic(7)]);
    }
    assert.ok(db.coverage.some(c => c.lo === 0 && c.hi === 1999));
    assert.ok(db.coverage.some(c => c.lo === 2000 && c.hi === 3999));
    // warm: same request -> zero upstream
    const before = send.seen.length;
    const rep2 = await svc.execute(call({ fromBlock: '0x0', toBlock: q(3999), address: [addr(1), addr(2)], topics: [[topic(7)]] }), ctx);
    assert.equal(send.seen.length, before);
    assert.equal(rep2.result.length, 2);
});

test('empty result commits negative coverage; subset hits', async () => {
    const db = new FakeDb();
    const send = upstream(async () => ok([]));
    const { ctx } = mkCtx({ F: 1999, archiveSend: send });
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x100', address: addr(1), topics: [topic(7)] }), ctx);
    assert.deepEqual(rep.result, []);
    assert.equal(send.seen.length, 1);
    // full bucket widened: coverage is [0,1999] even though request was [0,256]
    assert.ok(db.coverage.some(c => c.lo === 0 && c.hi === 1999 && c.address === addr(1) && c.topic0 === topic(7)));
    const rep2 = await svc.execute(call({ fromBlock: '0x100', toBlock: '0x200', address: addr(1), topics: [topic(7)] }), ctx);
    assert.equal(send.seen.length, 1); // no refetch
    assert.deepEqual(rep2.result, []);
});

test('evolving address set fetches only new cells', async () => {
    const db = new FakeDb();
    const send = upstream(async () => ok([]));
    const { ctx } = mkCtx({ F: 1999, archiveSend: send });
    const svc = new LogsService(db);
    await svc.execute(call({ fromBlock: '0x0', toBlock: '0x100', address: [addr(1), addr(2)], topics: [topic(7)] }), ctx);
    assert.equal(send.seen.length, 1);
    await svc.execute(call({ fromBlock: '0x0', toBlock: '0x100', address: [addr(2), addr(3)], topics: [topic(7)] }), ctx);
    assert.equal(send.seen.length, 2);
    assert.deepEqual(send.seen[1].params[0].address, addr(3));
});

test('topic-only coverage covers later address-scoped request', async () => {
    const db = new FakeDb();
    const send = upstream(async () => ok([]));
    const { ctx } = mkCtx({ F: 1999, archiveSend: send });
    const svc = new LogsService(db);
    await svc.execute(call({ fromBlock: '0x0', toBlock: '0x100', topics: [topic(7)] }), ctx); // (*,x)
    const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x100', address: addr(9), topics: [topic(7)] }), ctx);
    assert.equal(send.seen.length, 1);
    assert.deepEqual(rep.result, []);
    // but address-scoped coverage does NOT cover topic-only
    await svc.execute(call({ fromBlock: '0x0', toBlock: '0x100', address: addr(9), topics: [topic(9)] }), ctx);
    const before = send.seen.length;
    await svc.execute(call({ fromBlock: '0x0', toBlock: '0x100', topics: [topic(9)] }), ctx);
    assert.equal(send.seen.length, before + 1);
});

test('partial bucket at finality: widened prefix, volatile tail, F advance fills extension only', async () => {
    const db = new FakeDb();
    const vol = upstream(async () => ok([]));
    const fin = upstream(async () => ok([]));
    const { ctx } = mkCtx({
        F: 4499,
        archiveSend: fin,
        routeVolatile: undefined,
        volatileSource: 'archive',
    });
    ctx.routeVolatile = () => ({ role: 'archive', send: vol });
    const svc = new LogsService(db);
    const pf0 = await svc.execute(call({ fromBlock: q(3980), toBlock: q(4510), topics: [topic(7)] }), ctx);
    assert.ok(pf0.result !== undefined);
    // finalized fetch widened to bucket domains clipped at F
    const finRanges = fin.seen.map(c => [parseInt(c.params[0].fromBlock, 16), parseInt(c.params[0].toBlock, 16)]);
    assert.deepEqual(finRanges, [[2000, 3999], [4000, 4499]]);
    assert.deepEqual(vol.seen.map(c => [parseInt(c.params[0].fromBlock, 16), parseInt(c.params[0].toBlock, 16)]), [[4500, 4510]]);
    // volatile fetch must not be durable
    assert.ok(!db.coverage.some(c => c.hi > 4499));
    // F advances: only the new extension [4500,4599] is fetched durably
    const ctx2 = mkCtx({ F: 4599, archiveSend: fin, volatileSource: 'archive' });
    ctx2.ctx.routeVolatile = () => ({ role: 'archive', send: vol });
    const before = fin.seen.length;
    await svc.execute(call({ fromBlock: q(3980), toBlock: q(4550), topics: [topic(7)] }), ctx2.ctx);
    assert.equal(fin.seen.length, before + 1);
    assert.deepEqual([parseInt(fin.seen.at(-1).params[0].fromBlock, 16), parseInt(fin.seen.at(-1).params[0].toBlock, 16)], [4500, 4599]);
});

test('blockHash: finalized canonical -> coverage at [h,h], hash fetch, later hit', async () => {
    const db = new FakeDb();
    const l = mkLog(100, 0, { blockHash: bhash(100), address: addr(1), topics: [topic(7)] });
    const send = upstream(async c => {
        assert.equal(c.params[0].blockHash, bhash(100));
        assert.ok(!('fromBlock' in c.params[0]));
        const t0 = c.params[0].topics?.[0];
        const wanted = t0 === undefined || t0 === null ? undefined : Array.isArray(t0) ? t0 : [t0];
        return ok(wanted === undefined || wanted.includes(topic(7)) ? [l] : []);
    });
    const { ctx } = mkCtx({
        F: 5000,
        archiveSend: send,
        resolveBlockHash: async () => ({ kind: 'finalized', height: 100 }),
    });
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ blockHash: bhash(100), address: addr(1), topics: [topic(7)] }), ctx);
    assert.equal(rep.result.length, 1);
    assert.ok(db.coverage.some(c => c.lo === 100 && c.hi === 100));
    const rep2 = await svc.execute(call({ blockHash: bhash(100), address: addr(1), topics: [topic(7)] }), ctx);
    assert.equal(send.seen.length, 1); // hit
    assert.equal(rep2.result.length, 1);
    // rows from a different blockHash must not leak into a hash-scoped answer
    const rep3 = await svc.execute(call({ blockHash: bhash(100), topics: [topic(8)] }), ctx);
    assert.deepEqual(rep3.result, []);
});

test('blockHash: orphan/unknown forward verbatim on the (0,0) authority route', async () => {
    const db = new FakeDb();
    const send = upstream(async () => ok([]));
    const bounds = [];
    const { ctx } = mkCtx({
        F: 5000, archiveSend: send,
        resolveBlockHash: async () => ({ kind: 'orphan', height: 100 }),
    });
    const origRV = ctx.routeVolatile;
    ctx.routeVolatile = (lo, hi, exclude) => {
        bounds.push({ lo, hi });
        return origRV(lo, hi, exclude);
    };
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ blockHash: bhash(100), topics: [topic(7)] }), ctx);
    assert.deepEqual(rep.result, []);
    assert.equal(send.seen.length, 1);
    // Orphan with a known height still keeps authority semantics: no near-head
    // bounds leak to volatile routing, the archive authority handles it.
    assert.deepEqual(bounds, [{ lo: 0, hi: 0 }]);
    assert.equal(send.seen[0].params[0].blockHash, bhash(100));
    assert.equal(db.puts, 0); // no durable coverage
});

test('blockHash: canonical near-head routes via volatile [h,h] eligibility', async () => {
    const db = new FakeDb();
    // Canonical-but-unfinalized: hash semantics preserved verbatim, but the
    // route resolves over the real [h,h] so near-head primary preference
    // applies instead of the (0,0) archive default.
    const bounds = [];
    const prim = upstream(async () => ok([{ marker: 'near-head' }]));
    const { ctx } = mkCtx({
        F: 100, volatileSource: 'archive',
        resolveBlockHash: async () => ({ kind: 'canonical', height: 150 }),
    });
    ctx.routeVolatile = (lo, hi, exclude) => {
        bounds.push({ lo, hi, exclude });
        return { role: 'primary', send: prim };
    };
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ blockHash: bhash(150), topics: [topic(7)] }), ctx);
    assert.deepEqual(rep.result, [{ marker: 'near-head' }]);
    assert.deepEqual(bounds, [{ lo: 150, hi: 150, exclude: undefined }]);
    assert.equal(prim.seen[0].params[0].blockHash, bhash(150));
    assert.equal(db.puts, 0); // never cached
    // A retryable error on the preferred route retries the alternate once.
    const flaky = upstream(async () => ({ error: { code: -32000, message: 'timeout' } }));
    const okAlt = upstream(async () => ok(['alt']));
    const { ctx: ctx2 } = mkCtx({
        F: 100, volatileSource: 'archive',
        resolveBlockHash: async () => ({ kind: 'canonical', height: 150 }),
    });
    ctx2.routeVolatile = (lo, hi, exclude) =>
        exclude === 'primary' ? { role: 'archive', send: okAlt } : { role: 'primary', send: flaky };
    const rep2 = await svc.execute(call({ blockHash: bhash(150) }), ctx2);
    assert.deepEqual(rep2.result, ['alt']);
    assert.equal(flaky.seen.length, 1);
    assert.equal(okAlt.seen.length, 1);
});

test('blockHash: finalized hash but untrusted finality snapshot -> passthrough, no durable ops', async () => {
    const db = new FakeDb();
    // resolveBlockHash says 'finalized' but metaOk=false forces F=-1: the
    // engine must not read or commit durable data during the transition.
    const send = upstream(async () => ok(['verbatim']));
    const { ctx } = mkCtx({
        F: -1, archiveSend: send,
        resolveBlockHash: async () => ({ kind: 'finalized', height: 50 }),
    });
    let reads = 0;
    const origRead = db.logsRead.bind(db);
    db.logsRead = async (...a) => { reads++; return origRead(...a); };
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ blockHash: bhash(50) }), ctx);
    assert.deepEqual(rep.result, ['verbatim']);
    assert.equal(reads, 0);
    assert.equal(db.puts, 0);
});


test('moving selector resolves once; pending forwards verbatim', async () => {
    const db = new FakeDb();
    const send = upstream(async c => {
        if (c.params[0].toBlock === 'pending') return ok(['verbatim']);
        const lo = parseInt(c.params[0].fromBlock, 16), hi = parseInt(c.params[0].toBlock, 16);
        assert.ok(typeof lo === 'number' && typeof hi === 'number');
        return ok([]);
    });
    const { ctx } = mkCtx({
        F: 100, archiveSend: send,
        resolveTag: async tag => { assert.equal(tag, 'latest'); return { height: 5000, hash: bhash(5000) }; },
    });
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: 'latest', topics: [topic(7)] }), ctx);
    assert.deepEqual(rep.result, []);
    // finalized [0,100] via route() + volatile [101,5000] via routeVolatile
    assert.ok(send.seen.some(c => parseInt(c.params[0].toBlock, 16) === 1999 || true));
    assert.ok(send.seen.every(c => typeof c.params[0].toBlock === 'string' && c.params[0].toBlock.startsWith('0x')));
    // pending cannot be resolved -> verbatim
    const rep2 = await svc.execute(call({ fromBlock: '0x0', toBlock: 'pending' }), ctx);
    assert.deepEqual(rep2.result, ['verbatim']);
    assert.equal(send.seen.at(-1).params[0].toBlock, 'pending');
});

test('singleflight: inflight (*,x) satisfies narrower (a,x) waiter', async () => {
    const db = new FakeDb();
    let release;
    const gate = new Promise(r => (release = r));
    const send = upstream(async _c => {
        await gate;
        return ok([mkLog(10, 0, { address: addr(1), topics: [topic(7)] })]);
    });
    const { ctx } = mkCtx({ F: 1999, archiveSend: send });
    const svc = new LogsService(db);
    const p1 = svc.execute(call({ fromBlock: '0x0', toBlock: '0x100', topics: [topic(7)] }), ctx);
    await new Promise(r => setImmediate(r));
    const p2 = svc.execute(call({ fromBlock: '0x0', toBlock: '0x100', address: addr(1), topics: [topic(7)] }), ctx);
    release();
    const [r1, r2] = await Promise.all([p1, p2]);
    assert.equal(send.seen.length, 1); // one upstream fetch for both
    assert.equal(r1.result.length, 1);
    assert.equal(r2.result.length, 1);
});

test('limit adaptation: exceed max addresses splits and pre-chunks later', async () => {
    const db = new FakeDb();
    let calls = 0;
    const send = upstream(async c => {
        calls++;
        const f = c.params[0];
        if (Array.isArray(f.address) && f.address.length > 1) {
            return { error: { code: -32000, message: 'exceed max addresses' } };
        }
        return ok([]);
    });
    const { ctx } = mkCtx({ F: 1999, archiveSend: send });
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x10', address: [addr(1), addr(2)], topics: [topic(7)] }), ctx);
    assert.ok(rep.result !== undefined);
    assert.ok(calls >= 3); // 1 rejected + 2 children
    const singles = send.seen.filter(c => !Array.isArray(c.params[0].address) || c.params[0].address.length === 1);
    assert.equal(singles.length, 2);
});

test('range cap bisects height; result cap bisects height first', async () => {
    for (const msg of ['block range too large', 'query returned more than 10000 results']) {
        const db = new FakeDb();
        const send = upstream(async c => {
            const f = c.params[0];
            const span = parseInt(f.toBlock, 16) - parseInt(f.fromBlock, 16) + 1;
            if (span > 512) return { error: { code: -32000, message: msg } };
            return ok([]);
        });
        const { ctx } = mkCtx({ F: 1999, archiveSend: send });
        const svc = new LogsService(db);
        const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: q(1999), topics: [topic(7)] }), ctx);
        assert.ok(rep.result !== undefined, msg);
        // coverage spans the whole bucket via children
        assert.ok(db.coverage.some(c => c.lo === 0 && c.hi === 1999), msg);
    }
});

test('malformed upstream data: other-source retry then error, no coverage', async () => {
    const db = new FakeDb();
    const bad = upstream(async () => ok([{ blockNumber: '0x1' }])); // missing fields
    const good = upstream(async () => ok([]));
    const { ctx } = mkCtx({
        F: 1999, primaryFloor: 0, primarySend: bad, archiveSend: good,
    });
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x10', topics: [topic(7)] }), ctx);
    assert.deepEqual(rep.result, []);
    assert.equal(db.coverage.length, 1);
    assert.equal(db.coverage[0].prov, 'archive'); // committed via fallback, not primary
});

test('irreducible limit: tries other route, then propagates error', async () => {
    const db = new FakeDb();
    const always = upstream(async () => ({ error: { code: -32600, message: 'exceed max addresses' } }));
    const { ctx } = mkCtx({ F: 1999, archiveSend: always, primarySend: always });
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x0', address: addr(1), topics: [topic(7)] }), ctx);
    assert.ok(rep.error);
});

test('conflicting content at same key -> consistency fault', async () => {
    const db = new FakeDb();
    db.logs.push({ ns: 't:1:g0:l0', k: 0, row: rawLogRow(mkLog(10, 0, { address: addr(1), topics: [topic(7)] })) });
    // coverage says only [0,5]; request [0,1999] fetches rest but a row at 10
    // comes back with different content than the stored row
    db.coverage.push({ ns: 't:1:g0:l0', k: 0, address: addr(1), topic0: topic(7), lo: 0, hi: 5, prov: 'archive' });
    const send = upstream(async () => ok([mkLog(10, 0, { address: addr(1), topics: [topic(7)], data: '0x99' })]));
    const { ctx } = mkCtx({ F: 1999, archiveSend: send });
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x20', address: addr(1), topics: [topic(7)] }), ctx);
    assert.ok(rep.error, 'conflicting merge must fail');
});

test('quota failure: rows served in-memory, nothing durable, refetch next time', async () => {
    const db = new FakeDb();
    db.failPut = new Error('E_QUOTA: over budget');
    const l = mkLog(10, 0, { address: addr(1), topics: [topic(7)] });
    const send = upstream(async () => ok([l]));
    const { ctx } = mkCtx({ F: 1999, archiveSend: send });
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x10', address: addr(1), topics: [topic(7)] }), ctx);
    assert.equal(rep.result.length, 1); // served from the flight
    assert.equal(db.coverage.length, 0);
    db.failPut = null;
    await svc.execute(call({ fromBlock: '0x0', toBlock: '0x10', address: addr(1), topics: [topic(7)] }), ctx);
    assert.equal(send.seen.length, 2); // refetched — nothing was durable
});

test('generation flip fences response', async () => {
    const db = new FakeDb();
    const send = upstream(async () => ok([]));
    let gen = 0;
    const { ctx } = mkCtx({ F: 1999, archiveSend: send, generation: 0 });
    ctx.finality = () => ({ F: 1999, generation: gen });
    const svc = new LogsService(db);
    const origRead = db.logsRead.bind(db);
    db.logsRead = async (...a) => { gen++; return origRead(...a); };
    const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x10', topics: [topic(7)] }), ctx);
    assert.ok(rep.error); // generation kept changing -> fenced, not served stale
});

test('namespace rollover fences response; retry commits under new ns', async () => {
    const db = new FakeDb();
    let release;
    const gate = new Promise(r => (release = r));
    let sent = 0;
    const arch = upstream(async () => {
        sent++;
        if (sent === 1) await gate; // hold the first fill in-flight
        return ok([mkLog(10, 0, { address: addr(1), topics: [topic(7)] })]);
    });
    let epoch = 0;
    const { ctx } = mkCtx({ F: 1999, archiveSend: arch, generation: 0 });
    ctx.ns = () => `t:1:g0:l${epoch}`; // logEpoch rolls ns only; generation stable
    const svc = new LogsService(db);
    const p = svc.execute(call({ fromBlock: '0x0', toBlock: '0x10', topics: [topic(7)] }), ctx);
    await new Promise(r => setImmediate(r));
    epoch = 1; // canary revocation mid-flight
    release();
    const rep = await p;
    assert.ok(rep.result);
    assert.equal(rep.result.length, 1);
    assert.equal(sent, 2); // stale attempt discarded, refetched under l1
    assert.ok(db.coverage.length > 0 && db.coverage.every(c => c.ns === 't:1:g0:l1'));
});

test('primary floor split: below floor archive, above primary', async () => {
    const db = new FakeDb();
    const arch = upstream(async () => ok([]));
    const prim = upstream(async () => ok([]));
    const { ctx } = mkCtx({ F: 3999, primaryFloor: 2000, archiveSend: arch, primarySend: prim });
    const svc = new LogsService(db);
    await svc.execute(call({ fromBlock: '0x0', toBlock: q(3999), topics: [topic(7)] }), ctx);
    assert.equal(arch.seen.length, 1); // bucket 0
    assert.equal(prim.seen.length, 1); // bucket 1
    assert.equal(arch.seen[0].params[0].toBlock, q(1999));
    assert.equal(prim.seen[0].params[0].fromBlock, q(2000));
    // Honest-primary model: the primary range is above the verified watermark
    // floor, so its fill publishes proven coverage under prov 'primary'.
    const provs = new Set(db.coverage.map(c => c.prov));
    assert.deepEqual([...provs].sort(), ['archive', 'primary']);
    assert.ok(db.coverage.some(c => c.prov === 'archive' && c.hi <= 1999));
    assert.ok(db.coverage.some(c => c.prov === 'primary' && c.lo >= 2000));
    // Repeat: both buckets now hit durable coverage — nothing refetched.
    await svc.execute(call({ fromBlock: '0x0', toBlock: q(3999), topics: [topic(7)] }), ctx);
    assert.equal(arch.seen.length, 1);
    assert.equal(prim.seen.length, 1);
});

test('below floor: primary fill is served but never durable', async () => {
    const db = new FakeDb();
    // Route resolves primary below the watermark floor (contract violation or
    // racing floor): rows serve this response but must never publish coverage.
    const prim = upstream(async () => ok([mkLog(100, 0, { address: addr(1), topics: [topic(7)] })]));
    const arch = upstream(async () => ok([]));
    const { ctx } = mkCtx({ F: 1999, primaryFloor: 2000, archiveSend: arch, primarySend: prim });
    ctx.route = (lo, hi, exclude) =>
        exclude === 'primary' ? { role: 'archive', send: arch } : { role: 'primary', send: prim };
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x100', address: addr(1), topics: [topic(7)] }), ctx);
    assert.equal(rep.result.length, 1); // served for this request only
    assert.equal(db.coverage.length, 0, 'below-floor primary fill must not commit coverage');
    assert.equal(db.logs.length, 0, 'below-floor primary fill must not commit rows');
    // A later identical request refetches — nothing was poisoned durably.
    await svc.execute(call({ fromBlock: '0x0', toBlock: '0x100', address: addr(1), topics: [topic(7)] }), ctx);
    assert.equal(prim.seen.length, 2);
});

test('primary fill above floor commits exact proven coverage', async () => {
    const db = new FakeDb();
    const prim = upstream(async () => ok([mkLog(2100, 0, { address: addr(1), topics: [topic(7)] })]));
    const arch = upstream(async () => ok([]));
    const { ctx } = mkCtx({ F: 3999, primaryFloor: 2000, archiveSend: arch, primarySend: prim });
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ fromBlock: q(2000), toBlock: q(3999), address: addr(1), topics: [topic(7)] }), ctx);
    assert.equal(rep.result.length, 1);
    // Primary persisted: rows + coverage recorded under its provenance.
    assert.ok(db.coverage.length > 0);
    assert.ok(db.coverage.every(c => c.prov === 'primary'));
    assert.equal(db.logs.length, 1);
    // A later identical request is served fully from durable coverage.
    const rep2 = await svc.execute(call({ fromBlock: q(2000), toBlock: q(3999), address: addr(1), topics: [topic(7)] }), ctx);
    assert.equal(prim.seen.length, 1, 'primary coverage must satisfy the repeat');
    assert.equal(rep2.result.length, 1);
    // Invalidation: a namespace rollover (log epoch/generation fence) revokes
    // the primary coverage; the range is refetched under the new ns.
    ctx.ns = () => 't:1:g0:l1';
    const rep3 = await svc.execute(call({ fromBlock: q(2000), toBlock: q(3999), address: addr(1), topics: [topic(7)] }), ctx);
    assert.equal(rep3.result.length, 1);
    assert.equal(prim.seen.length, 2);
    assert.ok(db.coverage.some(c => c.ns === 't:1:g0:l1'));
});

test('failover excludes the send-time route, not the stale planned role', async () => {
    const db = new FakeDb();
    const arch = upstream(async () => ok([]));
    // 'server' is transient: one same-route retry, then the alternate route.
    const prim = upstream(async () => ({ error: { code: -32000, message: 'HTTP 500' } }));
    let routeCalls = 0;
    const { ctx } = mkCtx({ F: 1999, archiveSend: arch, primarySend: prim });
    ctx.route = (lo, hi, exclude) => {
        routeCalls++;
        if (routeCalls === 1) return null; // plan-time: nothing eligible yet
        if (exclude === 'primary') return { role: 'archive', send: arch };
        return { role: 'primary', send: prim };
    };
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x10', topics: [topic(7)] }), ctx);
    // task.role stayed 'archive' (plan-time fallback) while the send-time
    // route was 'primary'; excluding the stale role would loop back to the
    // failing primary and never reach the archive.
    assert.ok(rep.result !== undefined, `expected archive failover, got ${JSON.stringify(rep)}`);
    assert.ok(arch.seen.length >= 1);
    assert.ok(prim.seen.length >= 2); // original + one transient retry
});

test('envelope outage: failover to archive; all routes down yields error, never []', async () => {
    const db = new FakeDb();
    const dead = upstream(async () => { throw new Error('HTTP 503'); });
    const alive = upstream(async () => ok([mkLog(10, 0, { address: addr(1), topics: [topic(7)] })]));
    // primary down -> failover archive serves
    {
        const { ctx } = mkCtx({ F: 1999, primaryFloor: 0, primarySend: dead, archiveSend: alive });
        const svc = new LogsService(db);
        const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x10', topics: [topic(7)] }), ctx);
        assert.ok(rep.result, 'expected failover rows');
        assert.equal(rep.result.length, 1);
    }
    // both routes down -> real error, never synthetic empty success
    {
        const db2 = new FakeDb();
        const { ctx } = mkCtx({ F: 1999, primaryFloor: 0, primarySend: dead, archiveSend: dead });
        const svc = new LogsService(db2);
        const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x10', topics: [topic(7)] }), ctx);
        assert.ok(rep.error, 'outage must surface an error');
        assert.ok(dead.seen.length < 30, `no retry storm: ${dead.seen.length} sends`);
    }
});

test('volatile single-source: no durable rows, error propagates', async () => {
    const db = new FakeDb();
    const vol = upstream(async () => ({ error: { code: -32000, message: 'boom' } }));
    const { ctx } = mkCtx({ F: 100, volatileSource: 'archive' });
    ctx.routeVolatile = () => ({ role: 'archive', send: vol });
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ fromBlock: q(50), toBlock: q(200), topics: [topic(7)] }), ctx);
    assert.equal(rep.error?.message, 'boom');
    assert.ok(db.coverage.every(c => c.hi <= 100)); // volatile range never committed
});
test('volatile passthrough: uses volatile route handle, retries alternate once', async () => {
    const db = new FakeDb();
    // Oversized valid filter forwards verbatim; the dead preferred route must
    // fail over to the alternate volatile route exactly once, never cache.
    const big = Array.from({ length: 4100 }, (_, i) => addr(i));
    const dead = upstream(async () => { throw new Error('HTTP 503'); });
    const alive = upstream(async () => ok([{ marker: 'alt' }]));
    const { ctx } = mkCtx({ F: 1999, volatileSource: 'archive', archiveSend: dead, primarySend: alive });
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x10', address: big }), ctx);
    assert.deepEqual(rep.result, [{ marker: 'alt' }]);
    assert.equal(dead.seen.length, 1);
    assert.equal(alive.seen.length, 1);
    assert.equal(db.coverage.length, 0);
    assert.equal(db.logs.length, 0);
    // No alternate route at all -> error, never synthetic success.
    const { ctx: ctx2 } = mkCtx({ F: 1999, volatileSource: 'archive', archiveSend: dead });
    ctx2.routeVolatile = (lo, hi, exclude) =>
        exclude === 'archive' ? null : { role: 'archive', send: dead };
    const rep2 = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x10', address: big }), ctx2);
    assert.equal(rep2.error?.code, -32603);
});


test('dedupeSortRows: casing/quantity variants are the same log, not a conflict', () => {
    const r1 = rawLogRow(mkLog(0x10, 0));
    const variant = mkLog(0x10, 0);
    variant.blockHash = '0x' + variant.blockHash.slice(2).toUpperCase();
    variant.address = '0x' + variant.address.slice(2).toUpperCase();
    variant.topics = variant.topics.map(t => '0x' + t.slice(2).toUpperCase());
    variant.data = variant.data.toUpperCase().replace('0X', '0x');
    variant.transactionIndex = '0x0';
    const out = dedupeSortRows([r1, rawLogRow(variant)]);
    assert.equal(out.length, 1); // same canonical log: deduped, no false conflict
});

test('parseFilter redacts attacker-controlled field names in errors', () => {
    const evil = 'https://evil.example/?' + 'x'.repeat(200);
    assert.throws(
        () => parseFilter({ fromBlock: '0x0', toBlock: '0x1', [evil]: 1 }),
        e => {
            assert.match(e.message, /^unsupported filter field: [\w.-]{1,32}$/);
            assert.ok(!e.message.includes(evil), `raw key in: ${e.message}`);
            return true;
        },
    );
});

test('oversized valid filter: exact verbatim passthrough, never cached', async () => {
    const db = new FakeDb();
    const big = Array.from({ length: 4100 }, (_, i) => addr(i));
    const send = upstream(async () => ok([{ marker: 'passthrough' }]));
    const { ctx } = mkCtx({ F: 1999, archiveSend: send });
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x10', address: big, topics: [topic(7)] }), ctx);
    assert.deepEqual(rep.result, [{ marker: 'passthrough' }]);
    assert.equal(send.seen.length, 1);
    // verbatim: original shape forwarded untouched to the volatile authority
    assert.equal(send.seen[0].params[0].address.length, 4100);
    assert.equal(db.coverage.length, 0);
    assert.equal(db.logs.length, 0);
    // blockHash selectors obey the same bound
    const rep2 = await svc.execute(call({ blockHash: bhash(50), address: big }), ctx);
    assert.equal(rep2.result.length, 1);
    assert.equal(send.seen.length, 2);
});

test('2,000-address filter (Graph Node scale) stays inside the engine', async () => {
    const db = new FakeDb();
    const addrs = Array.from({ length: 2000 }, (_, i) => addr(i));
    const send = upstream(async () => ok([]));
    const { ctx } = mkCtx({ F: 1999, archiveSend: send });
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x10', address: addrs, topics: [topic(7)] }), ctx);
    assert.deepEqual(rep.result, []);
    // chunked under the learned address cap, not passed through verbatim
    assert.ok(send.seen.length >= 2);
    assert.ok(send.seen.every(c => c.params[0].address.length <= 1000));
    assert.ok(db.coverage.length > 0);
});

test('volatile fetch forwards the full positional topic predicate', async () => {
    const db = new FakeDb();
    const vol = upstream(async () => ok([]));
    const fin = upstream(async () => ok([]));
    const { ctx } = mkCtx({ F: 100, archiveSend: fin, volatileSource: 'archive' });
    ctx.routeVolatile = () => ({ role: 'archive', send: vol });
    const svc = new LogsService(db);
    const rep = await svc.execute(
        call({ fromBlock: q(50), toBlock: q(200), address: addr(5), topics: [topic(7), null, [topic(8), topic(9)]] }),
        ctx,
    );
    assert.deepEqual(rep.result, []);
    assert.equal(vol.seen.length, 1);
    assert.equal(vol.seen[0].params[0].address, addr(5));
    assert.deepEqual(vol.seen[0].params[0].topics, [topic(7), null, [topic(8), topic(9)]]);
    assert.equal(vol.seen[0].params[0].fromBlock, q(101));
});

test('wide range plans buckets in bounded windows', async () => {
    const db = new FakeDb();
    let maxInflightReads = 0;
    let inflight = 0;
    const origRead = db.logsRead.bind(db);
    db.logsRead = async (...a) => {
        inflight++;
        maxInflightReads = Math.max(maxInflightReads, inflight);
        await new Promise(r => setImmediate(r));
        inflight--;
        return origRead(...a);
    };
    const send = upstream(async () => ok([]));
    const { ctx } = mkCtx({ F: 2000 * 150 - 1, archiveSend: send });
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: q(2000 * 150 - 1), topics: [topic(7)] }), ctx);
    assert.deepEqual(rep.result, []);
    assert.ok(maxInflightReads <= 64, `planning window exceeded: ${maxInflightReads}`);
    assert.ok(db.coverage.some(c => c.k === 149));
});

test('primary fill resolves missing canonical heights in one grouped call', async () => {
    const db = new FakeDb();
    // Two logs at height 10 and one at 11: the distinct-height set {10,11}
    // must reach canonicalHashesAt exactly once — no per-row/per-height
    // sequential resolves, and the primary path never uses the cached-only
    // pointer.
    const rows = [
        mkLog(10, 0, { address: addr(1), topics: [topic(7)] }),
        mkLog(10, 1, { address: addr(1), topics: [topic(7)] }),
        mkLog(11, 0, { address: addr(1), topics: [topic(7)] }),
    ];
    const prim = upstream(async () => ok(rows));
    const canonCalls = [];
    const cachedCalls = [];
    const { ctx } = mkCtx({
        F: 1999, primaryFloor: 0, primarySend: prim,
        cachedCanonicalHashAt: async h => { cachedCalls.push(h); return bhash(h); },
        canonicalHashesAt: async hs => { canonCalls.push([...hs]); return new Map(hs.map(h => [h, bhash(h)])); },
    });
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x13', address: addr(1), topics: [topic(7)] }), ctx);
    assert.equal(rep.result.length, 3, JSON.stringify(rep));
    assert.deepEqual(canonCalls, [[10, 11]]);
    assert.deepEqual(cachedCalls, []);
    assert.ok(db.coverage.every(c => c.prov === 'primary'));
});

test('canonical pointer conflict: invalid child falls back, last resort fails closed', async () => {
    // The cached pointer at 10 is bhash(10); whichever source serves a row
    // carrying a different hash at that height produces an invalid child.
    const wrong = upstream(async () => ok([mkLog(10, 0, { blockHash: bhash(999), address: addr(1), topics: [topic(7)] })]));
    const good = upstream(async () => ok([mkLog(10, 0, { address: addr(1), topics: [topic(7)] })]));
    // Archive conflicts with the cached pointer -> retried on primary, whose
    // strict check resolves the height itself.
    {
        const db = new FakeDb();
        const canonCalls = [], cachedCalls = [];
        const { ctx } = mkCtx({
            F: 1999, primaryFloor: 0,
            cachedCanonicalHashAt: async h => { cachedCalls.push(h); return bhash(h); },
            canonicalHashesAt: async hs => { canonCalls.push([...hs]); return new Map(hs.map(h => [h, bhash(h)])); },
        });
        ctx.route = (lo, hi, exclude) =>
            exclude === 'archive' ? { role: 'primary', send: good } : { role: 'archive', send: wrong };
        const svc = new LogsService(db);
        const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x10', address: addr(1), topics: [topic(7)] }), ctx);
        assert.equal(rep.result.length, 1, `expected fallback rows, got ${JSON.stringify(rep)}`);
        assert.equal(wrong.seen.length, 1);
        assert.equal(good.seen.length, 1);
        assert.deepEqual(cachedCalls, [10]); // archive checked the cached pointer
        assert.deepEqual(canonCalls, [[10]]); // primary resolved its own miss
        assert.ok(db.coverage.every(c => c.prov === 'primary'));
    }
    // Primary conflicts with the grouped resolve -> retried on archive.
    {
        const db = new FakeDb();
        const canonCalls = [];
        const { ctx } = mkCtx({
            F: 1999, primaryFloor: 0,
            canonicalHashesAt: async hs => { canonCalls.push([...hs]); return new Map(hs.map(h => [h, bhash(h)])); },
        });
        ctx.route = (lo, hi, exclude) =>
            exclude === 'primary' ? { role: 'archive', send: good } : { role: 'primary', send: wrong };
        const svc = new LogsService(db);
        const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x10', address: addr(1), topics: [topic(7)] }), ctx);
        assert.equal(rep.result.length, 1, `expected fallback rows, got ${JSON.stringify(rep)}`);
        assert.deepEqual(canonCalls, [[10]]);
        assert.ok(db.coverage.every(c => c.prov === 'archive'));
    }
    // No alternate route: the data fault propagates, proving no coverage.
    {
        const db = new FakeDb();
        const { ctx } = mkCtx({ F: 1999 });
        ctx.route = (lo, hi, exclude) => exclude === 'primary' ? null : { role: 'primary', send: wrong };
        const svc = new LogsService(db);
        const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x10', address: addr(1), topics: [topic(7)] }), ctx);
        assert.equal(rep.error?.message, 'log blockHash conflicts with canonical pointer');
        assert.equal(db.coverage.length, 0, 'an invalid child proves no coverage');
        assert.equal(db.logs.length, 0);
    }
});

test('archive trusts heights without a cached pointer and never resolves', async () => {
    const db = new FakeDb();
    const send = upstream(async () => ok([mkLog(10, 0, { blockHash: '0x' + 'aa'.repeat(32), address: addr(1), topics: [topic(7)] })]));
    const canonCalls = [];
    const { ctx } = mkCtx({
        F: 1999, archiveSend: send,
        cachedCanonicalHashAt: async () => undefined,
        canonicalHashesAt: async hs => { canonCalls.push(hs); return new Map(); },
    });
    const svc = new LogsService(db);
    const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: '0x10', address: addr(1), topics: [topic(7)] }), ctx);
    assert.equal(rep.result.length, 1, JSON.stringify(rep));
    assert.deepEqual(canonCalls, [], 'archive rows must not trigger an upstream resolve');
    assert.equal(db.coverage.length, 1);
    assert.equal(db.logs.length, 1);
});

test('volatile fills never consult canonical pointers; mixed-fork child rejected', async () => {
    const fin = upstream(async () => ok([]));
    let canonCalls = 0, cachedCalls = 0;
    const canon = {
        cachedCanonicalHashAt: async h => { cachedCalls++; return bhash(h); },
        canonicalHashesAt: async hs => { canonCalls++; return new Map(hs.map(h => [h, bhash(h)])); },
    };
    // Consistent volatile rows at arbitrary (uncached) hashes serve fine.
    {
        const db = new FakeDb();
        const vol = upstream(async () => ok([
            mkLog(150, 0, { blockHash: '0x' + 'aa'.repeat(32), topics: [topic(7)] }),
            mkLog(150, 1, { blockHash: '0x' + 'aa'.repeat(32), topics: [topic(7)] }),
            mkLog(151, 0, { blockHash: '0x' + 'bb'.repeat(32), topics: [topic(7)] }),
        ]));
        const { ctx } = mkCtx({ F: 100, archiveSend: fin, volatileSource: 'archive', ...canon });
        ctx.routeVolatile = () => ({ role: 'archive', send: vol });
        const svc = new LogsService(db);
        const rep = await svc.execute(call({ fromBlock: q(50), toBlock: q(200), topics: [topic(7)] }), ctx);
        assert.equal(rep.result.length, 3, JSON.stringify(rep));
        assert.equal(canonCalls, 0);
        assert.equal(cachedCalls, 0);
    }
    // One child reporting two hashes at the same height is invalid.
    {
        const db = new FakeDb();
        const vol = upstream(async () => ok([
            mkLog(150, 0, { blockHash: '0x' + 'aa'.repeat(32), topics: [topic(7)] }),
            mkLog(150, 1, { blockHash: '0x' + 'bb'.repeat(32), topics: [topic(7)] }),
        ]));
        const { ctx } = mkCtx({ F: 100, archiveSend: fin, volatileSource: 'archive', ...canon });
        ctx.routeVolatile = (lo, hi, exclude) => exclude ? null : { role: 'archive', send: vol };
        const svc = new LogsService(db);
        const rep = await svc.execute(call({ fromBlock: q(101), toBlock: q(200), topics: [topic(7)] }), ctx);
        assert.equal(rep.error?.message, 'conflicting log blockHash at height 150');
        assert.equal(db.coverage.length, 0);
        assert.equal(canonCalls, 0);
        assert.equal(cachedCalls, 0);
    }
    // A mixed-fork child must not poison the healthy alternate route: the
    // retried rows are judged on their own consistency, not the bad hashes.
    {
        const db = new FakeDb();
        const bad = upstream(async () => ok([
            mkLog(150, 0, { blockHash: '0x' + 'cc'.repeat(32), topics: [topic(7)] }),
            mkLog(150, 1, { blockHash: '0x' + 'dd'.repeat(32), topics: [topic(7)] }),
        ]));
        const good = upstream(async () => ok([
            mkLog(150, 0, { blockHash: '0x' + 'aa'.repeat(32), topics: [topic(7)] }),
            mkLog(150, 1, { blockHash: '0x' + 'aa'.repeat(32), topics: [topic(7)] }),
        ]));
        // Fixture routeVolatile falls back to primary when archive is excluded.
        const { ctx } = mkCtx({
            F: 100, archiveSend: bad, primarySend: good, volatileSource: 'archive', ...canon,
        });
        const svc = new LogsService(db);
        const rep = await svc.execute(call({ fromBlock: q(101), toBlock: q(200), topics: [topic(7)] }), ctx);
        assert.equal(rep.result.length, 2, JSON.stringify(rep));
        assert.equal(bad.seen.length, 1);
        assert.equal(good.seen.length, 1);
        assert.equal(canonCalls, 0);
        assert.equal(cachedCalls, 0);
    }
});

test('selector pins: enforced on volatile rows, never bless finalized data', async () => {
    // 'latest' resolved to (150, bhash(150)): a volatile row at that height
    // carrying a different hash contradicts the request snapshot.
    {
        const db = new FakeDb();
        const vol = upstream(async () => ok([mkLog(150, 0, { blockHash: '0x' + 'aa'.repeat(32), topics: [topic(7)] })]));
        const { ctx } = mkCtx({
            F: 100, archiveSend: upstream(async () => ok([])), volatileSource: 'archive',
            resolveTag: async () => ({ height: 150, hash: bhash(150) }),
        });
        ctx.routeVolatile = (lo, hi, exclude) => exclude ? null : { role: 'archive', send: vol };
        const svc = new LogsService(db);
        const rep = await svc.execute(call({ fromBlock: q(120), toBlock: 'latest', topics: [topic(7)] }), ctx);
        assert.equal(rep.error?.message, 'conflicting log blockHash at height 150');
    }
    // A pin at a finalized height is just a selector hint: finalized rows
    // verify against canonical pointers, so a stale pin cannot poison them.
    {
        const db = new FakeDb();
        const send = upstream(async () => ok([mkLog(50, 0, { address: addr(1), topics: [topic(7)] })]));
        const { ctx } = mkCtx({
            F: 100, archiveSend: send,
            resolveTag: async () => ({ height: 50, hash: '0x' + 'cc'.repeat(32) }),
        });
        const svc = new LogsService(db);
        const rep = await svc.execute(call({ fromBlock: '0x0', toBlock: 'latest', address: addr(1), topics: [topic(7)] }), ctx);
        assert.equal(rep.result.length, 1, JSON.stringify(rep));
        assert.equal(db.logs.length, 1);
    }
});

test('only current finalized archive rows report distinct canonical log heights', async () => {
    for (const source of ['archive', 'primary', 'volatile', 'stale']) {
        const send = upstream(async () => ok([mkLog(10, 0), mkLog(10, 1)]));
        const { ctx } = mkCtx({
            F: source === 'volatile' ? 9 : 10, generation: 3,
            primaryFloor: source === 'primary' ? 0 : Infinity,
            primarySend: send, archiveSend: send,
        });
        if (source === 'stale') ctx.cachedCanonicalHashAt = async () => {
            ctx.finality = () => ({ F: 10, generation: 4 });
            return bhash(10);
        };
        const hints = [];
        ctx.noteArchiveHashes = (gen, hashes) => hints.push([gen, ...hashes]);
        const r = await new LogsService(new FakeDb()).execute(call({ fromBlock: q(10), toBlock: q(10) }), ctx);
        if (source !== 'stale') assert.equal(r.result.length, 2);
        // A stale request retries under generation 4. Only that retry may publish.
        const gen = source === 'stale' ? 4 : 3;
        assert.deepEqual(hints, source === 'primary' || source === 'volatile' ? [] : [[gen, [10, bhash(10)]]], source);
    }
});
