/**
 * Real-SQLite tests for src/db (CacheDb): roundtrips, coverage semantics,
 * conflict/atomicity, LRU eviction, reopen persistence, kill-during-write
 * atomicity, and v1 legacy detection.
 *
 * Run: npm run build && node --test test/
 */
'use strict';
const { test, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawn } = require('node:child_process');
const { DatabaseSync } = require('node:sqlite');
const { CacheDb } = require('../dist/db/index.js');

const DIST_DB = path.join(__dirname, '..', 'dist', 'db', 'index.js');

const pad = (n, bytes) => '0x' + n.toString(16).padStart(bytes * 2, '0');
const addr = (i) => pad(i + 1, 20);
const topic = (i) => pad(i + 1, 32);
const blockHash = (i) => pad(0xaaaa0000 + i, 32);

function tmpDb(name) {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cachedb-test-'));
    return path.join(dir, name + '.db');
}

function sleep(ms) {
    return new Promise((r) => setTimeout(r, ms));
}

const openDbs = new Set();

async function openDb(file, maxBytes = 16 << 20, opts = {}) {
    const db = new CacheDb(file, maxBytes, opts);
    await db.ready;
    openDbs.add(db);
    return db;
}

afterEach(async () => {
    for (const db of openDbs) await db.close();
    openDbs.clear();
});

// ---------- point + meta + reopen ----------

test('point/meta roundtrip and reopen persistence', async () => {
    const file = tmpDb('roundtrip');
    let db = await openDb(file);
    await db.pointPut('ns1', 'eth_call', 'k1', { ok: [1, 2, 3] }, { height: 42, hash: blockHash(7) });
    await db.metaPut('svc:key', { a: 1 });
    assert.deepEqual(await db.pointGet('ns1', 'eth_call', 'k1'), { ok: [1, 2, 3] });
    assert.equal(await db.pointGet('ns1', 'eth_call', 'absent'), undefined);
    assert.deepEqual(await db.metaGet('svc:key'), { a: 1 });
    await db.close();

    db = await openDb(file);
    assert.deepEqual(await db.pointGet('ns1', 'eth_call', 'k1'), { ok: [1, 2, 3] });
    assert.deepEqual(await db.metaGet('svc:key'), { a: 1 });
    await db.close();
});

test('compressed payload (>=4KB) roundtrips', async () => {
    const file = tmpDb('compress');
    const db = await openDb(file);
    const big = { blob: 'x'.repeat(10_000), n: 5 };
    await db.pointPut('ns1', 'eth_getBlockByNumber', 'b1', big);
    assert.deepEqual(await db.pointGet('ns1', 'eth_getBlockByNumber', 'b1'), big);
    await db.close();
});

// ---------- headers ----------

test('header get by height/hash, canonical conflict', async () => {
    const db = await openDb(tmpDb('hdr'));
    await db.headerPut('ns1', { height: 100, hash: blockHash(100), parentHash: blockHash(99) });
    assert.deepEqual(await db.headerGet('ns1', { height: 100 }), {
        height: 100,
        hash: blockHash(100),
        parentHash: blockHash(99),
    });
    assert.deepEqual(await db.headerGet('ns1', { hash: blockHash(100) }), {
        height: 100,
        hash: blockHash(100),
        parentHash: blockHash(99),
    });
    // idempotent identical re-put
    await db.headerPut('ns1', { height: 100, hash: blockHash(100), parentHash: blockHash(99) });
    // conflicting hash at same height -> E_CONFLICT
    await assert.rejects(
        db.headerPut('ns1', { height: 100, hash: blockHash(555), parentHash: blockHash(99) }),
        (e) => e.code === 'E_CONFLICT',
    );
    // same hash at different height -> E_CONFLICT
    await assert.rejects(
        db.headerPut('ns1', { height: 101, hash: blockHash(100), parentHash: blockHash(100) }),
        (e) => e.code === 'E_CONFLICT',
    );
    await db.close();
});

// ---------- logs coverage/rows ----------

function logRow(height, index, over = {}) {
    return {
        height,
        index,
        blockHash: blockHash(height),
        address: addr(1),
        topic0: topic(1),
        value: { data: '0xdead', txIndex: index },
        ...over,
    };
}

test('logsRead: cell predicates, wildcards, dedupe, ordering, clipping', async () => {
    const db = await openDb(tmpDb('logs'));
    const rows = [
        logRow(10, 0, { address: addr(1), topic0: topic(1) }),
        logRow(10, 1, { address: addr(2), topic0: topic(2) }),
        logRow(12, 0, { address: addr(1), topic0: topic(2) }),
        logRow(15, 0, { address: addr(1), topic0: null }), // topicless
        logRow(20, 0, { address: addr(2), topic0: topic(1) }),
    ];
    await db.logsPut('ns1', 0, [{ address: '*', topic0: '*', lo: 10, hi: 20 }], rows);

    // full bucket read
    let r = await db.logsRead('ns1', 0);
    assert.deepEqual(r.coverage, [{ address: '*', topic0: '*', lo: 10, hi: 20 }]);
    assert.equal(r.logs.length, 5);
    assert.deepEqual(
        r.logs.map((l) => [l.height, l.index]),
        [
            [10, 0],
            [10, 1],
            [12, 0],
            [15, 0],
            [20, 0],
        ],
    );

    // concrete cell (A1,T1): rows at 10:0 only (20:0 is A2)
    r = await db.logsRead('ns1', 0, { cells: [{ address: addr(1), topic0: topic(1) }] });
    assert.equal(r.coverage.length, 0); // no coverage under exact key (A1,T1)
    assert.deepEqual(r.logs.map((l) => l.index), [0]);
    assert.equal(r.logs[0].height, 10);

    // wildcard address + concrete topic0: coverage keys are exact — (*,T1) is
    // not covered by (*,*) coverage until the caller also asks for that key
    r = await db.logsRead('ns1', 0, { cells: [{ address: '*', topic0: topic(1) }] });
    assert.equal(r.coverage.length, 0);
    assert.equal(r.logs.length, 2); // (10,0) and (20,0)

    // asking for the (*,*) key returns its coverage; rowCells keeps rows narrow
    r = await db.logsRead('ns1', 0, {
        cells: [
            { address: '*', topic0: topic(1) },
            { address: '*', topic0: '*' },
        ],
        rowCells: [{ address: '*', topic0: topic(1) }],
    });
    assert.deepEqual(r.coverage, [{ address: '*', topic0: '*', lo: 10, hi: 20 }]);
    assert.equal(r.logs.length, 2);
    r = await db.logsRead('ns1', 0, {
        cells: [
            { address: addr(1), topic0: topic(1) },
            { address: '*', topic0: topic(1) },
        ],
        lo: 10,
        hi: 10,
    });
    assert.equal(r.logs.length, 1);
    assert.equal(r.coverage.length, 0); // no coverage under either exact key

    // rowCells narrows rows while cells widen coverage keys
    r = await db.logsRead('ns1', 0, {
        cells: [{ address: '*', topic0: '*' }],
        rowCells: [{ address: addr(2), topic0: '*' }],
    });
    assert.deepEqual(r.coverage, [{ address: '*', topic0: '*', lo: 10, hi: 20 }]);
    assert.equal(r.logs.length, 2); // only addr(2) rows
    await db.close();
});

test('coverage merges adjacent intervals per cell, keeps gaps', async () => {
    const db = await openDb(tmpDb('cov'));
    const cell = { address: addr(1), topic0: topic(1) };
    await db.logsPut('ns1', 0, [{ ...cell, lo: 0, hi: 9 }], []);
    await db.logsPut('ns1', 0, [{ ...cell, lo: 10, hi: 19 }], []);
    await db.logsPut('ns1', 0, [{ ...cell, lo: 40, hi: 49 }], []);
    const r = await db.logsRead('ns1', 0, { cells: [cell] });
    assert.deepEqual(r.coverage, [
        { ...cell, lo: 0, hi: 19 },
        { ...cell, lo: 40, hi: 49 },
    ]);
    await db.close();
});

test('log row conflict -> E_CONFLICT; identical re-put idempotent', async () => {
    const db = await openDb(tmpDb('conflict'));
    await db.logsPut('ns1', 0, [{ address: '*', topic0: '*', lo: 10, hi: 10 }], [logRow(10, 0)]);
    await assert.rejects(
        db.logsPut('ns1', 0, [{ address: '*', topic0: '*', lo: 10, hi: 10 }], [
            logRow(10, 0, { blockHash: blockHash(999) }),
        ]),
        (e) => e.code === 'E_CONFLICT',
    );
    // identical write is fine; conflict above must not have committed anything
    await db.logsPut('ns1', 0, [{ address: '*', topic0: '*', lo: 10, hi: 10 }], [logRow(10, 0)]);
    const r = await db.logsRead('ns1', 0);
    assert.equal(r.logs.length, 1);
    assert.equal(r.logs[0].blockHash, blockHash(10));
    await db.close();
});

test('invalidatePrimaryLogs drops whole buckets holding primary coverage', async () => {
    const db = await openDb(tmpDb('inv'));
    // bucket 0: archive coverage + primary coverage, with rows
    await db.logsPut(
        'ns1',
        0,
        [{ address: '*', topic0: '*', lo: 0, hi: 99 }],
        [logRow(10, 0)],
        'archive',
    );
    await db.logsPut(
        'ns1',
        0,
        [{ address: addr(1), topic0: topic(1), lo: 100, hi: 199 }],
        [logRow(110, 0)],
        'primary',
    );
    // bucket 1: archive-only
    await db.logsPut(
        'ns1',
        1,
        [{ address: '*', topic0: '*', lo: 2000, hi: 2099 }],
        [logRow(2010, 0)],
        'archive',
    );

    const dropped = await db.invalidatePrimaryLogs('ns1');
    assert.equal(dropped, 1);
    const r0 = await db.logsRead('ns1', 0);
    assert.equal(r0.coverage.length, 0); // archive coverage in a tainted bucket goes too
    assert.equal(r0.logs.length, 0); // suspect rows cannot resurface
    const r1 = await db.logsRead('ns1', 1);
    assert.equal(r1.coverage.length, 1);
    assert.equal(r1.logs.length, 1);
    await db.close();
});

// ---------- eviction ----------

test('LRU eviction under byte quota: point units and whole log buckets', async () => {
    const file = tmpDb('evict');
    // quota ~ 6 point payloads of ~700B
    const db = await openDb(file, 6000, { touchIntervalMs: 0 });
    const val = 'y'.repeat(650);
    for (let i = 0; i < 20; i++) {
        await db.pointPut('ns1', 'm', 'p' + i, val);
        await sleep(5); // distinct last_use ordering
    }
    let st = await db.stats();
    assert.ok(st.evictions.pointRows > 0, `expected point evictions: ${JSON.stringify(st.evictions)}`);
    assert.ok(st.logicalUsedBytes <= 6000);
    assert.equal(await db.pointGet('ns1', 'm', 'p0'), undefined); // oldest evicted
    assert.deepEqual(await db.pointGet('ns1', 'm', 'p19'), val); // newest survives

    // whole-bucket eviction keeps coverage+rows together
    const cov = [{ address: '*', topic0: '*', lo: 0, hi: 1999 }];
    const bigRows = [];
    for (let i = 0; i < 8; i++) bigRows.push(logRow(i, 0, { value: { pad: 'z'.repeat(500) } }));
    await db.logsPut('ns1', 0, cov, bigRows);
    await db.logsPut('ns1', 1, [{ address: '*', topic0: '*', lo: 2000, hi: 3999 }], [
        logRow(2000, 0, { value: { pad: 'z'.repeat(500) } }),
    ]);
    st = await db.stats();
    assert.ok(st.logicalUsedBytes <= 6000);
    // whatever remains: coverage must never exist without its rows in the same bucket
    for (const k of [0, 1]) {
        const r = await db.logsRead('ns1', k);
        if (r.coverage.length === 0) assert.equal(r.logs.length, 0, `bucket ${k}: coverage gone but rows remain`);
        if (r.logs.length === 0) assert.equal(r.coverage.length, 0, `bucket ${k}: rows gone but coverage remains`);
    }
    await db.close();
});

test('oversized write rejects with E_QUOTA, nothing committed', async () => {
    const db = await openDb(tmpDb('quota'), 2000);
    await assert.rejects(
        db.pointPut('ns1', 'm', 'huge', require('node:crypto').randomBytes(6000).toString('hex')),
        (e) => e.code === 'E_QUOTA',
    );
    assert.equal(await db.pointGet('ns1', 'm', 'huge'), undefined);
    await assert.rejects(
        db.logsPut('ns1', 0, [{ address: '*', topic0: '*', lo: 0, hi: 9 }], [
            logRow(0, 0, { value: { pad: require('node:crypto').randomBytes(6000).toString('hex') } }),
        ]),
        (e) => e.code === 'E_QUOTA',
    );
    const r = await db.logsRead('ns1', 0);
    assert.equal(r.coverage.length, 0);
    assert.equal(r.logs.length, 0);
    await db.close();
});

// ---------- crash atomicity ----------

test('kill -9 mid-fill: every batch is all-or-nothing (coverage <=> rows)', async () => {
    const file = tmpDb('crash');
    const progress = file + '.progress';
    // Child: sequential atomic logsPut batches; each batch has its own cell
    // (topic0 = T_i) so coverage per batch is independently observable.
    const childSrc = `
        const { CacheDb } = require(${JSON.stringify(DIST_DB)});
        const fs = require('node:fs');
        const pad = (n, b) => '0x' + n.toString(16).padStart(b * 2, '0');
        (async () => {
            const db = new CacheDb(process.argv[1], 1 << 22);
            await db.ready;
            for (let i = 0; i < 400; i++) {
                const t = pad(0x100000 + i, 32);
                const logs = [];
                for (let j = 0; j < 5; j++) {
                    logs.push({
                        height: i * 10 + j, index: j,
                        blockHash: pad(0x200000 + i, 32),
                        address: pad(1, 20), topic0: t,
                        value: { batch: i, j, pad: 'v'.repeat(64) },
                    });
                }
                await db.logsPut('ns', 0, [{ address: '*', topic0: t, lo: i * 10, hi: i * 10 + 9 }], logs);
                fs.appendFileSync(process.argv[2], i + '\\n');
            }
            process.exit(0);
        })().catch((e) => { console.error(e); process.exit(2); });
    `;
    const child = spawn(process.execPath, ['-e', childSrc, file, progress], {
        stdio: ['ignore', 'pipe', 'pipe'],
    });
    let err = '';
    child.stderr.on('data', (d) => (err += d));
    const exited = new Promise((r) => child.on('exit', r));
    try {
        // wait until >=3 batches committed, then kill mid-flight
        const deadline = Date.now() + 30_000;
        while (Date.now() < deadline) {
            if (
                fs.existsSync(progress) &&
                fs.readFileSync(progress, 'utf8').split('\n').length >= 4
            )
                break;
            await sleep(15);
        }
        assert.ok(fs.existsSync(progress), `child made no progress; stderr: ${err}`);
        await sleep(20); // let an in-flight batch be underway
        child.kill('SIGKILL');
        await exited;
    } finally {
        if (child.exitCode === null && !child.killed) child.kill('SIGKILL');
        await exited;
    }

    const committed = fs
        .readFileSync(progress, 'utf8')
        .split('\n')
        .filter((s) => s.trim() !== '')
        .map(Number)
        .filter(Number.isFinite);
    assert.ok(committed.length >= 3, `too few committed batches: ${committed.length}`);

    const db = await openDb(file);
    const all = await db.logsRead('ns', 0);
    const maxBatch =
        all.logs.length === 0
            ? -1
            : Math.max(...all.logs.map((l) => Math.floor(l.height / 10)));
    // Batches beyond committed[] may have committed before the progress write;
    // the invariant is per-batch atomicity: coverage <=> all 5 rows.
    for (let i = 0; i <= maxBatch; i++) {
        const t = pad(0x100000 + i, 32);
        const r = await db.logsRead('ns', 0, { cells: [{ address: '*', topic0: t }] });
        const rows = r.logs.filter((l) => Math.floor(l.height / 10) === i);
        const covered = r.coverage.length > 0;
        assert.equal(
            covered,
            rows.length === 5,
            `batch ${i}: coverage=${covered} rows=${rows.length}`,
        );
    }
    // committed batches are durable
    for (const i of committed) {
        const t = pad(0x100000 + i, 32);
        const r = await db.logsRead('ns', 0, { cells: [{ address: '*', topic0: t }] });
        const rows = r.logs.filter((l) => Math.floor(l.height / 10) === i);
        assert.equal(r.coverage.length > 0, true, `committed batch ${i} lost coverage`);
        assert.equal(rows.length, 5, `committed batch ${i} lost rows`);
    }
    await db.close();
});

// ---------- legacy v1 detection ----------

test('v1 file is left untouched; cache opens a .v2 sibling', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cachedb-v1-'));
    const v1 = path.join(dir, 'cache.db');
    // create a genuine v1-shaped file (old cache.ts: data(key,val,ts), WAL)
    const old = new DatabaseSync(v1);
    old.exec('PRAGMA journal_mode=WAL');
    old.exec('CREATE TABLE data(key TEXT PRIMARY KEY, val TEXT, ts INTEGER)');
    old.exec("INSERT INTO data VALUES('k','v',1)");
    old.close();
    const before = fs.statSync(v1).size;

    const db = await openDb(v1);
    await db.pointPut('ns', 'm', 'k', 1);
    await db.close();

    assert.equal(fs.statSync(v1).size, before, 'v1 main file must not be modified');
    const sibling = path.join(dir, 'cache.v2.db');
    assert.ok(fs.existsSync(sibling), 'expected versioned sibling db');
    // v1 table still intact
    const check = new DatabaseSync(v1, { readOnly: true });
    assert.equal(check.prepare('SELECT val FROM data WHERE key=?').get('k').val, 'v');
    check.close();
    fs.rmSync(dir, { recursive: true, force: true });
});

test('v1 redirect bumps the version suffix past a legacy-occupied sibling', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cachedb-v1b-'));
    const mkLegacy = (p, val) => {
        const d = new DatabaseSync(p);
        d.exec('PRAGMA journal_mode=WAL');
        d.exec('CREATE TABLE data(key TEXT PRIMARY KEY, val TEXT, ts INTEGER)');
        d.prepare('INSERT INTO data VALUES(?, ?, 1)').run('k', val);
        d.close();
    };
    const v1 = path.join(dir, 'cache.db');
    const v2 = path.join(dir, 'cache.v2.db');
    mkLegacy(v1, 'orig');
    mkLegacy(v2, 'squatter'); // legacy-shaped file occupying the v2 slot
    const s1 = fs.statSync(v1).size;
    const s2 = fs.statSync(v2).size;

    const db = await openDb(v1);
    await db.pointPut('ns', 'm', 'k', 7);
    await db.close();

    // Neither legacy file is touched; the real db lands on the next version.
    assert.equal(fs.statSync(v1).size, s1);
    assert.equal(fs.statSync(v2).size, s2);
    const v3 = path.join(dir, 'cache.v3.db');
    assert.ok(fs.existsSync(v3), 'expected cache.v3.db when .v2 is a legacy file');
    const check = new DatabaseSync(v3, { readOnly: true });
    assert.equal(check.prepare('SELECT COUNT(*) AS c FROM point_results').get().c, 1);
    check.close();
    // reopening the v1 path lands on the same .v3 db
    const db2 = await openDb(v1);
    assert.equal(await db2.pointGet('ns', 'm', 'k'), 7);
    await db2.close();
    fs.rmSync(dir, { recursive: true, force: true });
});

test('SQLITE_FULL preserves the error, restores accounting, and stays usable', async () => {
    const crypto = require('node:crypto');
    // Page quota makes SQLITE_FULL deterministic; random payload defeats
    // compression so the write really needs those pages.
    const db = await openDb(tmpDb('full'), 64 << 20, { maxPageCount: 40 });
    await db.pointPut('ns', 'm', 'seed', 'x'.repeat(500));
    const before = (await db.stats()).logicalUsedBytes;
    const big = crypto.randomBytes(200_000).toString('hex');
    await assert.rejects(db.pointPut('ns', 'm', 'huge', big), (e) => {
        // The original SQLITE_FULL error must surface, never a ROLLBACK
        // failure ("cannot rollback - no transaction is active").
        assert.match(e.message, /full/i);
        assert.ok(!/rollback/i.test(e.message), `rollback error leaked: ${e.message}`);
        return e.code === 'E_FULL';
    });
    const st = await db.stats();
    assert.equal(st.logicalUsedBytes, before, 'rolled-back write must not be accounted');
    assert.equal(st.tables.point_results, 1);
    // db remains consistent: reads work and the failure repeats identically
    assert.equal((await db.pointGet('ns', 'm', 'seed')).length, 500);
    await assert.rejects(
        db.pointPut('ns', 'm', 'huge2', big),
        (e) => e.code === 'E_FULL',
    );
    await db.close();
});

test('unclassifiable file with WAL residue fails closed to a sibling', async () => {
    const crypto = require('node:crypto');
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cachedb-walres-'));
    const v1 = path.join(dir, 'cache.db');
    const d = new DatabaseSync(v1);
    d.exec('PRAGMA journal_mode=WAL');
    d.exec('CREATE TABLE data(key TEXT PRIMARY KEY, val TEXT, ts INTEGER)');
    d.exec("INSERT INTO data VALUES('k','v',1)");
    d.close();
    // Fabricate the unsafe case: -wal residue + -shm uncreateable (a directory),
    // so the read-only probe fails and a mutable open could recover INTO the
    // file. The worker must fail closed — classify as legacy, use a sibling.
    fs.rmSync(v1 + '-shm', { force: true });
    fs.writeFileSync(v1 + '-wal', crypto.randomBytes(8192));
    fs.mkdirSync(v1 + '-shm');
    const before = fs.statSync(v1).size;

    const db = await openDb(v1);
    await db.pointPut('ns', 'm', 'k', 3);
    await db.close();

    assert.equal(fs.statSync(v1).size, before, 'unclassifiable file must not be modified');
    assert.ok(fs.existsSync(path.join(dir, 'cache.v2.db')), 'expected versioned sibling db');
    fs.rmSync(dir, { recursive: true, force: true });
});

test('page cap derived from maxBytes bounds the main file; pressure remediates', async () => {
    const crypto = require('node:crypto');
    const maxBytes = 128 << 10;
    const db = await openDb(tmpDb('cap'), maxBytes, { touchIntervalMs: 0 });
    const val = crypto.randomBytes(6000).toString('hex'); // ~12KB encoded
    for (let i = 0; i < 80; i++) {
        try {
            await db.pointPut('ns', 'm', 'k' + i, val);
        } catch (e) {
            // any admission failure must be a graceful E_FULL/E_QUOTA, never E_DB
            assert.ok(
                e.code === 'E_FULL' || e.code === 'E_QUOTA',
                `unexpected error ${e.code}: ${e.message}`,
            );
        }
    }
    const st = await db.stats();
    const capBytes = Math.max(64, Math.ceil((maxBytes * 1.5) / st.pageSize) + 16) * st.pageSize;
    assert.ok(st.fileBytes <= capBytes, `file ${st.fileBytes} exceeds cap ${capBytes}`);
    assert.ok(st.logicalUsedBytes <= maxBytes);
    assert.equal(typeof st.diskFull.events, 'number');
    assert.equal(typeof st.diskFull.retries, 'number');
    // db still functional after cap pressure
    await db.pointPut('ns', 'm', 'post', 'v');
    assert.equal(await db.pointGet('ns', 'm', 'post'), 'v');
    // reclaim: maintenance drains freelist and checkpoint bounds the WAL
    await db.maintain();
    const st2 = await db.stats();
    assert.ok(st2.freelistPages <= st.freelistPages);
    assert.ok(st2.fileBytes <= capBytes);
    await db.close();
});

// ---------- misc ----------

test('dropNamespace removes all durable rows for ns', async () => {
    const db = await openDb(tmpDb('dropns'));
    await db.pointPut('gone', 'm', 'k', 1);
    await db.headerPut('gone', { height: 1, hash: blockHash(1), parentHash: blockHash(0) });
    await db.logsPut('gone', 0, [{ address: '*', topic0: '*', lo: 0, hi: 9 }], [logRow(1, 0)]);
    await db.pointPut('keep', 'm', 'k', 2);
    await db.dropNamespace('gone');
    assert.equal(await db.pointGet('gone', 'm', 'k'), undefined);
    assert.equal(await db.headerGet('gone', { height: 1 }), undefined);
    assert.equal((await db.logsRead('gone', 0)).logs.length, 0);
    assert.deepEqual(await db.pointGet('keep', 'm', 'k'), 2);
    await db.close();
});

test('stats shape', async () => {
    const db = await openDb(tmpDb('stats'));
    await db.logsPut('ns1', 0, [{ address: '*', topic0: '*', lo: 0, hi: 9 }], [logRow(1, 0)]);
    const st = await db.stats();
    assert.equal(typeof st.fileBytes, 'number');
    assert.equal(typeof st.walBytes, 'number');
    assert.equal(typeof st.freelistPages, 'number');
    assert.ok(st.tables.logs >= 1);
    assert.ok(st.logicalUsedBytes > 0);
    assert.equal(st.maxBytes > 0, true);
    assert.equal(st.namespaces.ns1.logs, 1);
    await db.close();
});

test('sys:* meta keys are reserved (usage accounting blob is unreachable)', async () => {
    const db = await openDb(tmpDb('syskey'));
    await assert.rejects(db.metaPut('sys:usage', 'corrupt'), (e) => e.code === 'E_INVALID');
    await assert.rejects(db.metaGet('sys:usage'), (e) => e.code === 'E_INVALID');
    // normal keys unaffected
    await db.metaPut('svc:key', 1);
    assert.equal(await db.metaGet('svc:key'), 1);
    await db.close();
});

test('close is idempotent; ops reject E_CLOSED afterwards', async () => {
    const db = await openDb(tmpDb('closed'));
    await db.pointPut('ns', 'm', 'k', 1);
    await db.close();
    await db.close(); // second close resolves, never hangs
    await assert.rejects(db.pointGet('ns', 'm', 'k'), (e) => e.code === 'E_CLOSED');
    await assert.rejects(db.pointPut('ns', 'm', 'k', 2), (e) => e.code === 'E_CLOSED');
});
