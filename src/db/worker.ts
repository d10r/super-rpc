/**
 * CacheDb worker thread: the sole owner of the SQLite connection.
 *
 * Runs node:sqlite DatabaseSync off the HTTP event loop. All durable writes
 * (rows + coverage + byte accounting) commit inside one transaction, so an
 * interrupted write can never leave coverage without its rows. Reads that need
 * a consistent view take a single snapshot transaction; payload decode happens
 * after commit so long fills don't hold the snapshot.
 *
 * Disk budget: maxBytes bounds accounted payload (logicalUsed); the main file
 * also grows by index/page overhead and freelist slack, so max_page_count
 * caps it at maxBytes*DISK_HEADROOM plus a small schema reserve. The -wal is
 * bounded separately (autocheckpoint ~1000 pages + maintenance checkpoints).
 *
 * Legacy note: a v1 `data(key,val,ts)` file is NEVER modified in place (see
 * ARCHITECTURE rollout: leave the old file until operators approve reclaim —
 * a retained v1 file sits outside the disk budget entirely). When detected,
 * the worker opens a `.v<N>` sibling path named for the schema version.
 */
import { parentPort, workerData } from 'node:worker_threads';
import { DatabaseSync, SQLInputValue, StatementSync } from 'node:sqlite';
import { deflateSync, inflateSync } from 'node:zlib';
import * as fs from 'node:fs';
import * as path from 'node:path';
import {
    Cell,
    Coverage,
    DbError,
    Header,
    Interval,
    LogRow,
    LogsReadSelector,
    PointDep,
} from './types';

const SCHEMA_VERSION = 2;
const CODEC_JSON = 0;
const CODEC_DEFLATE_JSON = 1;
const COMPRESS_MIN_BYTES = 4096;
const WILDCARD = Buffer.alloc(0); // tagged wildcard cell key, distinct from any byte value
const POINT_OVERHEAD = 64; // accounted bytes on top of payload per row
const HEADER_OVERHEAD = 80;
const COVERAGE_COST = 48;
const BUCKET_OVERHEAD = 64;
const EVICT_BATCH = 64;
const VACUUM_MIN_FREELIST = 256; // pages
const VACUUM_PAGES = 128; // bounded incremental_vacuum step
const INT64_MAX = 9007199254740991; // Number.MAX_SAFE_INTEGER
const LEGACY_TABLE = 'data'; // v1 cache.ts table; its presence marks a v1 file
const DISK_HEADROOM = 1.5; // index/page overhead + freelist slack over accounted bytes
const MIN_SCHEMA_PAGES = 16; // catalog + schema reserve for tiny budgets
const MIN_CAP_PAGES = 64; // ~256KiB floor: schema + headroom on tiny quotas

interface Usage {
    pointRows: number;
    pointBytes: number;
    headerRows: number;
    headerBytes: number;
    bucketCount: number;
    coverageRows: number;
    logRows: number;
    logBytes: number;
}

interface EvictionStats {
    buckets: number;
    pointRows: number;
    headerRows: number;
    logRows: number;
    bytes: number;
    runs: number;
    lastAt: number | null;
}

interface WorkerDataShape {
    path: string;
    maxBytes: number;
    lowWatermarkRatio?: number;
    maintenanceIntervalMs?: number;
    touchIntervalMs?: number;
    /** Diagnostic cap on db file pages (SQLITE_FULL fault injection). */
    maxPageCount?: number;
}

interface Statements {
    pointGet: StatementSync;
    pointTouch: StatementSync;
    pointOld: StatementSync;
    pointPut: StatementSync;
    headerByHeight: StatementSync;
    headerByHash: StatementSync;
    headerTouch: StatementSync;
    headerPut: StatementSync;
    metaGet: StatementSync;
    metaPut: StatementSync;
    bucketGet: StatementSync;
    bucketPut: StatementSync;
    bucketTouch: StatementSync;
    logByPk: StatementSync;
    logIns: StatementSync;
    covIns: StatementSync;
    covCell: StatementSync;
    covCellAllProv: StatementSync;
    covDelCell: StatementSync;
    covBucket: StatementSync;
    logsAll: StatementSync;
    logsByAddr: StatementSync;
    logsByTopic: StatementSync;
    logsByCell: StatementSync;
}

// Statement results come back as Record<string, SQLOutputValue>; row shapes are
// fixed by the schema above, so a single typed helper is the honest boundary.
function get<T>(stmt: StatementSync, ...args: SQLInputValue[]): T | undefined {
    return stmt.get(...args) as T | undefined;
}
function all<T>(stmt: StatementSync, ...args: SQLInputValue[]): T[] {
    return stmt.all(...args) as T[];
}
function scalar(stmt: StatementSync, ...args: SQLInputValue[]): number {
    const row = get<{ s: number | bigint | null }>(stmt, ...args);
    return Number(row?.s ?? 0);
}

/** node:sqlite returns BLOBs as Uint8Array, not Buffer — normalize before Buffer APIs. */
function toBuf(u: Uint8Array): Buffer {
    return Buffer.isBuffer(u) ? u : Buffer.from(u.buffer, u.byteOffset, u.byteLength);
}

const wd = workerData as WorkerDataShape;
const maxBytes: number = wd.maxBytes;
const lowWatermark = Math.max(0, Math.floor(maxBytes * (wd.lowWatermarkRatio ?? 0.85)));
const touchMs = wd.touchIntervalMs ?? 60_000;
const startedAt = Date.now();

let dbPath: string = wd.path; // may be redirected to a .v<N> sibling on v1 detection
let db: DatabaseSync;
let S: Statements;
let usageGet: StatementSync;
let usagePut: StatementSync;
let timer: NodeJS.Timeout | undefined;

const usage: Usage = {
    pointRows: 0,
    pointBytes: 0,
    headerRows: 0,
    headerBytes: 0,
    bucketCount: 0,
    coverageRows: 0,
    logRows: 0,
    logBytes: 0,
};

const evictions: EvictionStats = {
    buckets: 0,
    pointRows: 0,
    headerRows: 0,
    logRows: 0,
    bytes: 0,
    runs: 0,
    lastAt: null,
};

/** SQLITE_FULL observations + remediation attempts on write ops (for stats). */
const diskFull = { events: 0, retries: 0, lastAt: null as number | null };

/** Per-namespace byte/row counters, persisted with usage; keeps stats() O(1). */
const nsStats = new Map<string, NsStats>();

function nsOf(ns: string): NsStats {
    let s = nsStats.get(ns);
    if (!s) {
        s = { buckets: 0, logs: 0, pointRows: 0, headers: 0, bytes: 0 };
        nsStats.set(ns, s);
    }
    return s;
}

function nsRelease(ns: string) {
    const s = nsStats.get(ns);
    if (s && s.buckets === 0 && s.logs === 0 && s.pointRows === 0 && s.headers === 0) {
        nsStats.delete(ns);
    }
}

/** Promise.withResolvers equivalent (lib target predates es2024). */
function resolvers<T>() {
    let resolve!: (v: T | PromiseLike<T>) => void;
    let reject!: (e: unknown) => void;
    const promise = new Promise<T>((res, rej) => {
        resolve = res;
        reject = rej;
    });
    return { promise, resolve, reject };
}

function yieldLoop(): Promise<void> {
    const { promise, resolve } = resolvers<void>();
    setImmediate(resolve);
    return promise;
}

function main() {
    if (dbPath !== ':memory:') {
        fs.mkdirSync(path.dirname(dbPath), { recursive: true });
    }
    // Detect a v1 file BEFORE any pragma/write. A legacy file is never opened
    // for writing; the cache lands on a `.v<N>` sibling named for the schema
    // version (suffix bumps if that name is itself a legacy file).
    if (dbPath !== ':memory:' && fileSize(dbPath) > 0) {
        const stem = dbPath.endsWith('.db') ? dbPath.slice(0, -3) : dbPath;
        for (let v = SCHEMA_VERSION; fileHasLegacyTable(dbPath); v++) {
            dbPath = `${stem}.v${v}.db`;
        }
    }
    db = new DatabaseSync(dbPath);
    db.exec('PRAGMA journal_mode=WAL');
    db.exec('PRAGMA synchronous=NORMAL');
    db.exec('PRAGMA busy_timeout=5000');
    db.exec('PRAGMA auto_vacuum=INCREMENTAL');
    migrate();
    loadUsage();
    applyDiskCap();
    const interval = wd.maintenanceIntervalMs ?? 60_000;
    if (interval > 0) {
        timer = setInterval(() => {
            try {
                maintain();
            } catch {
                /* maintenance failures must not kill the worker */
            }
        }, interval);
        timer.unref();
    }
}

/**
 * True when `p` is an existing non-empty file carrying the v1 `data` table.
 * Probes read-only first: a legacy file is never opened for writing. (A
 * read-only WAL open may still create -shm/-wal side files when the directory
 * is writable — sidecars only, never content.) When the read-only open fails
 * and a -wal or -journal residue exists, a mutable open would risk recovery
 * writes into the file, so we fail closed: report "legacy" and let the caller
 * redirect to a versioned sibling. Only with no residue at all — when an RW
 * open physically cannot alter the file — do we probe read-write.
 */
function fileHasLegacyTable(p: string): boolean {
    if (fileSize(p) <= 0) return false;
    try {
        const probe = new DatabaseSync(p, { readOnly: true });
        try {
            return hasLegacyTable(probe);
        } finally {
            probe.close();
        }
    } catch {
        if (fileSize(p + '-wal') > 0 || fileSize(p + '-journal') > 0) return true;
        const probe = new DatabaseSync(p);
        try {
            return hasLegacyTable(probe);
        } finally {
            probe.close();
        }
    }
}

function hasLegacyTable(d: DatabaseSync): boolean {
    const row = get<{ name: string }>(
        d.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name=?"),
        LEGACY_TABLE,
    );
    return row !== undefined;
}

/**
 * Fresh-cache migration: no v1 TTL rows are ever carried over. On a schema
 * generation bump only our own tables are rebuilt (they are a cache).
 */
function migrate() {
    const uvRow = get<{ user_version: number }>(db.prepare('PRAGMA user_version'));
    if (uvRow?.user_version === SCHEMA_VERSION) return;
    const tables = new Set(
        all<{ name: string }>(db.prepare("SELECT name FROM sqlite_master WHERE type='table'")).map(
            (r) => r.name,
        ),
    );
    for (const t of [
        'point_results',
        'canonical_headers',
        'logs',
        'log_coverage',
        'log_buckets',
        'meta',
    ]) {
        if (tables.has(t)) db.exec(`DROP TABLE ${t}`);
    }
    createSchema();
    db.exec(`PRAGMA user_version=${SCHEMA_VERSION}`);
}

/**
 * Bound main-file page growth from the advertised disk budget. Headroom over
 * maxBytes covers index/page overhead and freelist slack; MIN_SCHEMA_PAGES is
 * the unavoidable catalog reserve even on tiny budgets. A retained
 * preexisting file larger than the cap clamps the pragma to its current size:
 * freelist reuse keeps writes working while maintenance shrinks it.
 * `wd.maxPageCount` is the test-only override.
 */
function applyDiskCap() {
    const pageSize = pragmaInt('page_size') || 4096;
    const capPages =
        wd.maxPageCount ??
        Math.max(
            MIN_CAP_PAGES,
            Math.ceil((maxBytes * DISK_HEADROOM) / pageSize) + MIN_SCHEMA_PAGES,
        );
    db.exec(`PRAGMA max_page_count=${capPages}`);
}

/** Integer-valued PRAGMA (no AS-alias support in pragma syntax). */
function pragmaInt(name: string): number {
    const row = get<Record<string, number | bigint>>(db.prepare(`PRAGMA ${name}`));
    if (!row) return 0;
    const first = Object.values(row)[0];
    return Number(first ?? 0);
}

function createSchema() {
    db.exec(`
    CREATE TABLE IF NOT EXISTS meta(
      key TEXT PRIMARY KEY,
      value BLOB NOT NULL
    );
    CREATE TABLE IF NOT EXISTS canonical_headers(
      ns TEXT NOT NULL,
      height INTEGER NOT NULL,
      hash BLOB NOT NULL,
      parent_hash BLOB NOT NULL,
      est_bytes INTEGER NOT NULL,
      last_use INTEGER NOT NULL,
      PRIMARY KEY(ns, height)
    );
    CREATE UNIQUE INDEX IF NOT EXISTS idx_headers_hash ON canonical_headers(ns, hash);
    CREATE INDEX IF NOT EXISTS idx_headers_lu ON canonical_headers(last_use);
    CREATE TABLE IF NOT EXISTS point_results(
      ns TEXT NOT NULL,
      method TEXT NOT NULL,
      pkey TEXT NOT NULL,
      value BLOB NOT NULL,
      dep_height INTEGER,
      dep_hash BLOB,
      est_bytes INTEGER NOT NULL,
      last_use INTEGER NOT NULL,
      PRIMARY KEY(ns, method, pkey)
    );
    CREATE INDEX IF NOT EXISTS idx_point_lu ON point_results(last_use);
    CREATE INDEX IF NOT EXISTS idx_point_ns_height ON point_results(ns, dep_height);
    CREATE TABLE IF NOT EXISTS log_buckets(
      ns TEXT NOT NULL,
      k INTEGER NOT NULL,
      bytes INTEGER NOT NULL,
      rows INTEGER NOT NULL,
      last_use INTEGER NOT NULL,
      PRIMARY KEY(ns, k)
    );
    CREATE INDEX IF NOT EXISTS idx_buckets_lu ON log_buckets(last_use);
    CREATE TABLE IF NOT EXISTS log_coverage(
      ns TEXT NOT NULL,
      k INTEGER NOT NULL,
      address BLOB NOT NULL,
      topic0 BLOB NOT NULL,
      lo INTEGER NOT NULL,
      hi INTEGER NOT NULL,
      provenance TEXT NOT NULL DEFAULT 'archive',
      PRIMARY KEY(ns, k, address, topic0, provenance, lo)
    );
    CREATE TABLE IF NOT EXISTS logs(
      ns TEXT NOT NULL,
      height INTEGER NOT NULL,
      log_index INTEGER NOT NULL,
      k INTEGER NOT NULL,
      block_hash BLOB NOT NULL,
      address BLOB NOT NULL,
      topic0 BLOB,
      payload BLOB NOT NULL,
      bytes INTEGER NOT NULL,
      PRIMARY KEY(ns, height, log_index)
    );
    CREATE INDEX IF NOT EXISTS idx_logs_cell ON logs(ns, k, address, topic0, height, log_index);
    CREATE INDEX IF NOT EXISTS idx_logs_topic ON logs(ns, k, topic0, height, log_index);
  `);
}

// ---------- encoding helpers ----------

function encodeValue(value: unknown): Buffer {
    const raw = Buffer.from(JSON.stringify(value ?? null), 'utf8');
    if (raw.length >= COMPRESS_MIN_BYTES) {
        const packed = deflateSync(raw);
        if (packed.length < raw.length) {
            return Buffer.concat([Buffer.from([CODEC_DEFLATE_JSON]), packed]);
        }
    }
    return Buffer.concat([Buffer.from([CODEC_JSON]), raw]);
}

function decodeValue(buf: Uint8Array): unknown {
    const b = toBuf(buf);
    const codec = b[0];
    if (codec === CODEC_JSON) return JSON.parse(b.subarray(1).toString('utf8'));
    if (codec === CODEC_DEFLATE_JSON)
        return JSON.parse(inflateSync(b.subarray(1)).toString('utf8'));
    throw new DbError('E_CORRUPT', `unknown codec ${codec}`);
}

function hexToBlob(s: string, what: string): Buffer {
    if (s === '*') return WILDCARD;
    const hex = s.startsWith('0x') ? s.slice(2) : s;
    if (hex.length === 0 || hex.length % 2 !== 0 || !/^[0-9a-fA-F]+$/.test(hex)) {
        throw new DbError('E_INVALID', `invalid ${what}: not hex and not '*'`);
    }
    return Buffer.from(hex.toLowerCase(), 'hex');
}

function hashBlob(s: string, what: string): Buffer {
    const b = hexToBlob(s, what);
    if (b.length === 0) throw new DbError('E_INVALID', `invalid ${what}: empty`);
    return b;
}

function blobToHex(b: Uint8Array | null): string | null {
    if (b === null) return null;
    if (b.length === 0) return '*';
    return '0x' + toBuf(b).toString('hex');
}

function deepEqual(a: unknown, b: unknown): boolean {
    if (a === b) return true;
    if (typeof a !== 'object' || typeof b !== 'object' || a === null || b === null) return false;
    if (Array.isArray(a) !== Array.isArray(b)) return false;
    if (Array.isArray(a)) {
        const bb = b as unknown[];
        if (a.length !== bb.length) return false;
        for (let i = 0; i < a.length; i++) if (!deepEqual(a[i], bb[i])) return false;
        return true;
    }
    const ka = Object.keys(a);
    const kb = Object.keys(b);
    if (ka.length !== kb.length) return false;
    for (const k of ka) {
        if (!deepEqual((a as Record<string, unknown>)[k], (b as Record<string, unknown>)[k]))
            return false;
    }
    return true;
}

// ---------- usage accounting ----------

function logicalUsed(): number {
    return (
        usage.pointBytes +
        usage.headerBytes +
        usage.logBytes +
        usage.coverageRows * COVERAGE_COST +
        usage.bucketCount * BUCKET_OVERHEAD
    );
}

function loadUsage() {
    usageGet = db.prepare('SELECT value FROM meta WHERE key = ?');
    usagePut = db.prepare('INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)');
    const row = get<{ value: Uint8Array }>(usageGet, 'sys:usage');
    if (row) {
        const saved = JSON.parse(decodeValue(row.value) as string) as {
            u: Usage;
            ns?: Record<string, NsStats>;
        };
        const u = saved.u ?? (saved as unknown as Usage); // tolerate pre-ns blob shape
        Object.assign(usage, u);
        for (const [ns, s] of Object.entries(saved.ns ?? {})) nsStats.set(ns, s);
        return;
    }
    // First open of a db that predates usage rows: compute once.
    usage.pointRows = scalar(db.prepare('SELECT COUNT(*) AS s FROM point_results'));
    usage.pointBytes = scalar(db.prepare('SELECT SUM(est_bytes) AS s FROM point_results'));
    usage.headerRows = scalar(db.prepare('SELECT COUNT(*) AS s FROM canonical_headers'));
    usage.headerBytes = scalar(db.prepare('SELECT SUM(est_bytes) AS s FROM canonical_headers'));
    usage.bucketCount = scalar(db.prepare('SELECT COUNT(*) AS s FROM log_buckets'));
    usage.coverageRows = scalar(db.prepare('SELECT COUNT(*) AS s FROM log_coverage'));
    usage.logRows = scalar(db.prepare('SELECT COUNT(*) AS s FROM logs'));
    usage.logBytes = scalar(db.prepare('SELECT SUM(bytes) AS s FROM logs'));
    for (const r of all<{ ns: string; n: number; l: number; b: number }>(
        db.prepare(
            'SELECT b.ns AS ns, COUNT(*) AS n, SUM(b.rows) AS l, SUM(b.bytes) AS b FROM log_buckets b GROUP BY b.ns',
        ),
    )) {
        const s = nsOf(r.ns);
        s.buckets = Number(r.n);
        s.logs = Number(r.l ?? 0);
        s.bytes += Number(r.b ?? 0);
    }
    for (const r of all<{ ns: string; n: number; b: number }>(
        db.prepare('SELECT ns, COUNT(*) AS n, SUM(est_bytes) AS b FROM point_results GROUP BY ns'),
    )) {
        const s = nsOf(r.ns);
        s.pointRows = Number(r.n);
        s.bytes += Number(r.b ?? 0);
    }
    for (const r of all<{ ns: string; n: number; b: number }>(
        db.prepare('SELECT ns, COUNT(*) AS n, SUM(est_bytes) AS b FROM canonical_headers GROUP BY ns'),
    )) {
        const s = nsOf(r.ns);
        s.headers = Number(r.n);
        s.bytes += Number(r.b ?? 0);
    }
    persistUsage();
}

function persistUsage() {
    usagePut.run(
        'sys:usage',
        encodeValue(JSON.stringify({ u: usage, ns: Object.fromEntries(nsStats) })),
    );
}

/**
 * Write transaction wrapper: in-memory usage/eviction counters are snapshotted
 * and restored on ROLLBACK so they never diverge from durable rows.
 */
function txWrite(fn: () => void) {
    const u = { ...usage };
    const e = { ...evictions };
    const nsSnap = new Map([...nsStats].map(([k, v]) => [k, { ...v }]));
    db.exec('BEGIN IMMEDIATE');
    try {
        fn();
        persistUsage();
        db.exec('COMMIT');
    } catch (err) {
        // SQLITE_FULL can auto-rollback the whole transaction: a second
        // ROLLBACK would then throw, masking the original error AND skipping
        // the counter restore. Roll back only when a tx is still open, and
        // never let a rollback failure escape.
        if (db.isTransaction) {
            try {
                db.exec('ROLLBACK');
            } catch {
                /* rollback failure must not mask the original error */
            }
        }
        Object.assign(usage, u);
        Object.assign(evictions, e);
        nsStats.clear();
        for (const [k, v] of nsSnap) nsStats.set(k, v);
        throw err;
    }
}

// ---------- prepared statements ----------

function prepareStatements(): Statements {
    return {
        pointGet: db.prepare(
            'SELECT value, est_bytes, last_use FROM point_results WHERE ns=? AND method=? AND pkey=?',
        ),
        pointTouch: db.prepare(
            'UPDATE point_results SET last_use=? WHERE ns=? AND method=? AND pkey=? AND last_use<?',
        ),
        pointOld: db.prepare(
            'SELECT est_bytes FROM point_results WHERE ns=? AND method=? AND pkey=?',
        ),
        pointPut: db.prepare(
            'INSERT OR REPLACE INTO point_results(ns,method,pkey,value,dep_height,dep_hash,est_bytes,last_use) VALUES(?,?,?,?,?,?,?,?)',
        ),
        headerByHeight: db.prepare(
            'SELECT height,hash,parent_hash,last_use FROM canonical_headers WHERE ns=? AND height=?',
        ),
        headerByHash: db.prepare(
            'SELECT height,hash,parent_hash,last_use FROM canonical_headers WHERE ns=? AND hash=?',
        ),
        headerTouch: db.prepare(
            'UPDATE canonical_headers SET last_use=? WHERE ns=? AND height=? AND last_use<?',
        ),
        headerPut: db.prepare(
            'INSERT INTO canonical_headers(ns,height,hash,parent_hash,est_bytes,last_use) VALUES(?,?,?,?,?,?)',
        ),
        metaGet: db.prepare('SELECT value FROM meta WHERE key=?'),
        metaPut: db.prepare('INSERT OR REPLACE INTO meta(key,value) VALUES(?,?)'),
        bucketGet: db.prepare('SELECT bytes,rows,last_use FROM log_buckets WHERE ns=? AND k=?'),
        bucketPut: db.prepare(
            'INSERT INTO log_buckets(ns,k,bytes,rows,last_use) VALUES(?,?,?,?,?) ON CONFLICT(ns,k) DO UPDATE SET bytes=excluded.bytes, rows=excluded.rows, last_use=excluded.last_use',
        ),
        bucketTouch: db.prepare(
            'UPDATE log_buckets SET last_use=? WHERE ns=? AND k=? AND last_use<?',
        ),
        logByPk: db.prepare(
            'SELECT block_hash,address,topic0,payload,bytes FROM logs WHERE ns=? AND height=? AND log_index=?',
        ),
        logIns: db.prepare(
            'INSERT INTO logs(ns,height,log_index,k,block_hash,address,topic0,payload,bytes) VALUES(?,?,?,?,?,?,?,?,?)',
        ),
        covIns: db.prepare(
            'INSERT OR IGNORE INTO log_coverage(ns,k,address,topic0,lo,hi,provenance) VALUES(?,?,?,?,?,?,?)',
        ),
        covCell: db.prepare(
            'SELECT lo,hi FROM log_coverage WHERE ns=? AND k=? AND address=? AND topic0=? AND provenance=? ORDER BY lo',
        ),
        covCellAllProv: db.prepare(
            'SELECT lo,hi,provenance FROM log_coverage WHERE ns=? AND k=? AND address=? AND topic0=? ORDER BY lo',
        ),
        covDelCell: db.prepare(
            'DELETE FROM log_coverage WHERE ns=? AND k=? AND address=? AND topic0=? AND provenance=?',
        ),
        covBucket: db.prepare(
            'SELECT address,topic0,lo,hi,provenance FROM log_coverage WHERE ns=? AND k=? ORDER BY address,topic0,lo',
        ),
        logsAll: db.prepare(
            'SELECT height,log_index,block_hash,address,topic0,payload FROM logs WHERE ns=? AND k=? AND height BETWEEN ? AND ? ORDER BY height,log_index',
        ),
        logsByAddr: db.prepare(
            'SELECT height,log_index,block_hash,address,topic0,payload FROM logs WHERE ns=? AND k=? AND height BETWEEN ? AND ? AND address=? ORDER BY height,log_index',
        ),
        logsByTopic: db.prepare(
            'SELECT height,log_index,block_hash,address,topic0,payload FROM logs WHERE ns=? AND k=? AND height BETWEEN ? AND ? AND topic0=? ORDER BY height,log_index',
        ),
        logsByCell: db.prepare(
            'SELECT height,log_index,block_hash,address,topic0,payload FROM logs WHERE ns=? AND k=? AND height BETWEEN ? AND ? AND address=? AND topic0=? ORDER BY height,log_index',
        ),
    };
}

// ---------- interval merge ----------

function mergeIntervals(items: Interval[]): Interval[] {
    if (items.length <= 1) return items.slice();
    const sorted = items.slice().sort((a, b) => a.lo - b.lo || a.hi - b.hi);
    const out: Interval[] = [sorted[0]];
    for (let i = 1; i < sorted.length; i++) {
        const cur = sorted[i];
        const last = out[out.length - 1];
        if (cur.lo <= last.hi + 1) {
            if (cur.hi > last.hi) last.hi = cur.hi;
        } else {
            out.push({ lo: cur.lo, hi: cur.hi });
        }
    }
    return out;
}

function clipInterval(iv: Interval, lo?: number, hi?: number): Interval | null {
    const l = lo === undefined ? iv.lo : Math.max(iv.lo, lo);
    const h = hi === undefined ? iv.hi : Math.min(iv.hi, hi);
    return l <= h ? { lo: l, hi: h } : null;
}

// ---------- eviction & maintenance ----------

type EvictUnit =
    | { kind: 'bucket'; ns: string; k: number; bytes: number; last_use: number }
    | { kind: 'point'; ns: string; method: string; pkey: string; bytes: number; last_use: number }
    | { kind: 'header'; ns: string; height: number; bytes: number; last_use: number };

function evictionCandidates(): EvictUnit[] {
    const buckets = all<{ ns: string; k: number; bytes: number; last_use: number }>(
        db.prepare('SELECT ns,k,bytes,last_use FROM log_buckets ORDER BY last_use LIMIT ?'),
        EVICT_BATCH,
    );
    const points = all<{
        ns: string;
        method: string;
        pkey: string;
        est_bytes: number;
        last_use: number;
    }>(
        db.prepare(
            'SELECT ns,method,pkey,est_bytes,last_use FROM point_results ORDER BY last_use LIMIT ?',
        ),
        EVICT_BATCH,
    );
    const headers = all<{ ns: string; height: number | bigint; est_bytes: number; last_use: number }>(
        db.prepare(
            'SELECT ns,height,est_bytes,last_use FROM canonical_headers ORDER BY last_use LIMIT ?',
        ),
        EVICT_BATCH,
    );
    const units: EvictUnit[] = [
        ...buckets.map((b) => ({ kind: 'bucket' as const, ...b })),
        ...points.map((p) => ({ kind: 'point' as const, ...p, bytes: p.est_bytes })),
        ...headers.map((h) => ({ kind: 'header' as const, ...h, bytes: h.est_bytes, height: Number(h.height) })),
    ];
    units.sort((a, b) => a.last_use - b.last_use);
    return units;
}

/** Delete one bucket's rows+coverage+entry and adjust usage. Call inside txWrite. */
function dropBucketRows(ns: string, k: number, bucketBytes: number) {
    const removedLogs = Number(
        db.prepare('DELETE FROM logs WHERE ns=? AND k=?').run(ns, k).changes,
    );
    const removedCov = Number(
        db.prepare('DELETE FROM log_coverage WHERE ns=? AND k=?').run(ns, k).changes,
    );
    db.prepare('DELETE FROM log_buckets WHERE ns=? AND k=?').run(ns, k);
    usage.bucketCount -= 1;
    usage.logRows -= removedLogs;
    usage.logBytes -= Math.max(0, bucketBytes - removedCov * COVERAGE_COST - BUCKET_OVERHEAD);
    usage.coverageRows -= removedCov;
    const s = nsOf(ns);
    s.buckets -= 1;
    s.logs -= removedLogs;
    s.bytes -= bucketBytes;
    nsRelease(ns);
    return removedLogs;
}

function evictUnit(u: EvictUnit) {
    if (u.kind === 'bucket') {
        const removedLogs = dropBucketRows(u.ns, u.k, u.bytes);
        evictions.buckets += 1;
        evictions.logRows += removedLogs;
        evictions.bytes += u.bytes;
    } else if (u.kind === 'point') {
        db.prepare('DELETE FROM point_results WHERE ns=? AND method=? AND pkey=?').run(
            u.ns,
            u.method,
            u.pkey,
        );
        usage.pointRows -= 1;
        usage.pointBytes -= u.bytes;
        const s = nsOf(u.ns);
        s.pointRows -= 1;
        s.bytes -= u.bytes;
        nsRelease(u.ns);
        evictions.pointRows += 1;
        evictions.bytes += u.bytes;
    } else {
        db.prepare('DELETE FROM canonical_headers WHERE ns=? AND height=?').run(u.ns, u.height);
        usage.headerRows -= 1;
        usage.headerBytes -= u.bytes;
        const s = nsOf(u.ns);
        s.headers -= 1;
        s.bytes -= u.bytes;
        nsRelease(u.ns);
        evictions.headerRows += 1;
        evictions.bytes += u.bytes;
    }
}

/** Evict LRU whole units until logicalUsed() <= targetBytes or nothing evictable remains. */
function evictTo(targetBytes: number) {
    let guard = 0;
    while (logicalUsed() > targetBytes && guard++ < 1000) {
        const units = evictionCandidates();
        if (units.length === 0) break;
        txWrite(() => {
            for (const u of units) {
                if (logicalUsed() <= targetBytes) break;
                evictUnit(u);
            }
        });
        evictions.runs += 1;
        evictions.lastAt = Date.now();
    }
}

/** Ensure `incoming` bytes can be admitted; throws E_QUOTA if eviction cannot make room. */
function ensureAdmission(incoming: number) {
    if (incoming > maxBytes) {
        throw new DbError('E_QUOTA', `write of ${incoming}B exceeds cache quota ${maxBytes}B`);
    }
    if (logicalUsed() + incoming <= maxBytes) return;
    evictTo(maxBytes - incoming);
    if (logicalUsed() + incoming > maxBytes) {
        throw new DbError('E_QUOTA', `cache quota exhausted: cannot admit ${incoming}B`);
    }
}

function postWriteEviction() {
    if (logicalUsed() > maxBytes) evictTo(lowWatermark);
}

function maintain() {
    postWriteEviction();
    const freelist = pragmaInt('freelist_count');
    if (freelist > VACUUM_MIN_FREELIST) {
        // No-op on files opened without auto_vacuum (preexisting files are
        // never VACUUMed); their freelist is bounded by the page cap + reuse.
        db.exec(`PRAGMA incremental_vacuum(${VACUUM_PAGES})`);
    }
    db.exec('PRAGMA wal_checkpoint(PASSIVE)');
}

function isDiskFull(e: unknown): boolean {
    return typeof e === 'object' && e !== null && 'errcode' in e && e.errcode === 13;
}

/**
 * Best-effort physical-space recovery after SQLITE_FULL: drain the freelist
 * (vacuum), evict down to the low watermark (freed pages become reusable),
 * then checkpoint. Each step is independent; failures are swallowed so the
 * retried write decides the outcome.
 */
function reclaimPages() {
    try {
        db.exec('PRAGMA incremental_vacuum');
    } catch {
        /* best effort */
    }
    try {
        postWriteEviction();
    } catch {
        /* best effort */
    }
    try {
        db.exec('PRAGMA wal_checkpoint(PASSIVE)');
    } catch {
        /* best effort */
    }
}

// ---------- ops ----------

function opPointGet(ns: string, method: string, key: string): unknown {
    const row = get<{ value: Uint8Array; last_use: number }>(S.pointGet, ns, method, key);
    if (!row) return undefined;
    const now = Date.now();
    if (now - row.last_use >= touchMs) {
        S.pointTouch.run(now, ns, method, key, now - touchMs);
    }
    return decodeValue(row.value);
}

function opPointPut(ns: string, method: string, key: string, value: unknown, dep?: PointDep) {
    const payload = encodeValue(value);
    const incoming = payload.length + POINT_OVERHEAD;
    ensureAdmission(incoming);
    const now = Date.now();
    const depHash = dep?.hash !== undefined ? hashBlob(dep.hash, 'dep hash') : null;
    txWrite(() => {
        const old = get<{ est_bytes: number }>(S.pointOld, ns, method, key);
        S.pointPut.run(ns, method, key, payload, dep?.height ?? null, depHash, incoming, now);
        usage.pointRows += old ? 0 : 1;
        usage.pointBytes += incoming - (old?.est_bytes ?? 0);
        const s = nsOf(ns);
        s.pointRows += old ? 0 : 1;
        s.bytes += incoming - (old?.est_bytes ?? 0);
    });
    postWriteEviction();
}

interface HeaderRow {
    height: number | bigint;
    hash: Uint8Array;
    parent_hash: Uint8Array;
    last_use: number;
}

function opHeaderGet(ns: string, ref: { height?: number; hash?: string }): Header | undefined {
    let row: HeaderRow | undefined;
    if (ref.height !== undefined) {
        row = get<HeaderRow>(S.headerByHeight, ns, ref.height);
    } else if (ref.hash !== undefined) {
        row = get<HeaderRow>(S.headerByHash, ns, hashBlob(ref.hash, 'header hash'));
    } else {
        throw new DbError('E_INVALID', 'headerGet needs {height} or {hash}');
    }
    if (!row) return undefined;
    const now = Date.now();
    if (now - row.last_use >= touchMs) {
        S.headerTouch.run(now, ns, Number(row.height), now - touchMs);
    }
    return {
        height: Number(row.height),
        hash: '0x' + toBuf(row.hash).toString('hex'),
        parentHash: '0x' + toBuf(row.parent_hash).toString('hex'),
    };
}

function opHeaderPut(ns: string, header: Header) {
    const hash = hashBlob(header.hash, 'header hash');
    const parent = hashBlob(header.parentHash, 'parent hash');
    const incoming = HEADER_OVERHEAD + hash.length + parent.length;
    ensureAdmission(incoming);
    const now = Date.now();
    txWrite(() => {
        const existing = get<{ hash: Uint8Array; parent_hash: Uint8Array }>(
            S.headerByHeight,
            ns,
            header.height,
        );
        if (existing) {
            if (!toBuf(existing.hash).equals(hash) || !toBuf(existing.parent_hash).equals(parent)) {
                throw new DbError('E_CONFLICT', `canonical header conflict at ${ns}#${header.height}`);
            }
            S.headerTouch.run(now, ns, header.height, now - touchMs);
        } else {
            const byHash = get<{ height: number | bigint }>(S.headerByHash, ns, hash);
            if (byHash && Number(byHash.height) !== header.height) {
                throw new DbError(
                    'E_CONFLICT',
                    `hash ${header.hash} already maps to height ${byHash.height}`,
                );
            }
            S.headerPut.run(ns, header.height, hash, parent, incoming, now);
            usage.headerRows += 1;
            usage.headerBytes += incoming;
            const s = nsOf(ns);
            s.headers += 1;
            s.bytes += incoming;
        }
    });
    postWriteEviction();
}

const SYS_META_PREFIX = 'sys:'; // meta keys reserved for worker-internal state

function opMetaGet(key: string): unknown {
    if (key.startsWith(SYS_META_PREFIX)) {
        throw new DbError('E_INVALID', `reserved meta key ${key}`);
    }
    const row = get<{ value: Uint8Array }>(S.metaGet, key);
    return row ? decodeValue(row.value) : undefined;
}

function opMetaPut(key: string, value: unknown) {
    if (key.startsWith(SYS_META_PREFIX)) {
        // Public writes must not corrupt the persisted usage counters that
        // eviction accounting depends on across restarts.
        throw new DbError('E_INVALID', `reserved meta key ${key}`);
    }
    S.metaPut.run(key, encodeValue(value));
}

interface EncodedLog {
    height: number;
    index: number;
    k: number;
    blockHash: Buffer;
    address: Buffer;
    topic0: Buffer | null;
    payload: Buffer;
    bytes: number;
}

async function encodeLogs(k: number, logs: LogRow[]): Promise<EncodedLog[]> {
    const out: EncodedLog[] = [];
    for (let i = 0; i < logs.length; i++) {
        const l = logs[i];
        const payload = encodeValue(l.value);
        out.push({
            height: l.height,
            index: l.index,
            k,
            blockHash: hashBlob(l.blockHash, 'blockHash'),
            address: hashBlob(l.address, 'log address'),
            topic0: l.topic0 === null ? null : hashBlob(l.topic0, 'topic0'),
            payload,
            bytes: payload.length + 96,
        });
        if (i % 128 === 127) await yieldLoop();
    }
    return out;
}

function mergeCellCoverage(
    ns: string,
    k: number,
    addr: Buffer,
    t0: Buffer,
    prov: string,
    added: Interval[],
): number {
    // Returns coverage-row delta for this (cell, provenance). Intervals merge
    // only within one provenance so invalidatePrimaryLogs stays precise at edges.
    const existing = all<{ lo: number; hi: number }>(S.covCell, ns, k, addr, t0, prov);
    const merged = mergeIntervals([...existing.map((r) => ({ lo: r.lo, hi: r.hi })), ...added]);
    if (
        merged.length === existing.length &&
        merged.every((m, i) => m.lo === existing[i].lo && m.hi === existing[i].hi)
    ) {
        return 0;
    }
    S.covDelCell.run(ns, k, addr, t0, prov);
    for (const iv of merged) S.covIns.run(ns, k, addr, t0, iv.lo, iv.hi, prov);
    return merged.length - existing.length;
}

async function opLogsPut(
    ns: string,
    k: number,
    coverage: Coverage[],
    logs: LogRow[],
    provenance: string,
) {
    if (provenance !== 'primary' && provenance !== 'archive') {
        throw new DbError('E_INVALID', `bad provenance ${provenance}`);
    }
    const encoded = await encodeLogs(k, logs);
    const incoming =
        encoded.reduce((s, l) => s + l.bytes, 0) +
        coverage.length * COVERAGE_COST +
        BUCKET_OVERHEAD;
    ensureAdmission(incoming);

    // Group new coverage by cell; merge is per cell+provenance.
    const covByCell = new Map<string, { addr: Buffer; t0: Buffer; ivs: Interval[] }>();
    for (const c of coverage) {
        if (c.lo > c.hi) continue;
        const addr = hexToBlob(c.address, 'coverage address');
        const t0 = hexToBlob(c.topic0, 'coverage topic0');
        const id = addr.toString('hex') + '|' + t0.toString('hex');
        let g = covByCell.get(id);
        if (!g) covByCell.set(id, (g = { addr, t0, ivs: [] }));
        g.ivs.push({ lo: c.lo, hi: c.hi });
    }

    const now = Date.now();
    txWrite(() => {
        const bucket = get<{ bytes: number; rows: number }>(S.bucketGet, ns, k);
        let bytes = bucket ? bucket.bytes : BUCKET_OVERHEAD;
        let rows = bucket ? bucket.rows : 0;
        let covDelta = 0;
        for (const l of encoded) {
            const existing = get<{
                block_hash: Uint8Array;
                address: Uint8Array;
                topic0: Uint8Array | null;
                payload: Uint8Array;
            }>(S.logByPk, ns, l.height, l.index);
            if (existing) {
                const same =
                    toBuf(existing.block_hash).equals(l.blockHash) &&
                    toBuf(existing.address).equals(l.address) &&
                    (existing.topic0 === null) === (l.topic0 === null) &&
                    (existing.topic0 === null ||
                        toBuf(existing.topic0).equals(l.topic0 as Buffer)) &&
                    (toBuf(existing.payload).equals(l.payload) ||
                        deepEqual(decodeValue(existing.payload), decodeValue(l.payload)));
                if (!same) {
                    throw new DbError(
                        'E_CONFLICT',
                        `conflicting log at ${ns} height=${l.height} index=${l.index}`,
                    );
                }
                continue; // idempotent re-put
            }
            S.logIns.run(
                ns,
                l.height,
                l.index,
                k,
                l.blockHash,
                l.address,
                l.topic0,
                l.payload,
                l.bytes,
            );
            rows += 1;
            bytes += l.bytes;
            usage.logRows += 1;
            usage.logBytes += l.bytes;
        }
        for (const g of covByCell.values()) {
            covDelta += mergeCellCoverage(ns, k, g.addr, g.t0, provenance, g.ivs);
        }
        bytes += covDelta * COVERAGE_COST;
        usage.coverageRows += covDelta;
        if (!bucket) usage.bucketCount += 1;
        S.bucketPut.run(ns, k, bytes, rows, now);
        const s = nsOf(ns);
        s.logs += rows - (bucket ? bucket.rows : 0);
        s.bytes += bytes - (bucket ? bucket.bytes : 0);
        if (!bucket) s.buckets += 1;
    });
    postWriteEviction();
}

interface RawLogRow {
    height: number | bigint;
    log_index: number | bigint;
    block_hash: Uint8Array;
    address: Uint8Array;
    topic0: Uint8Array | null;
    payload: Uint8Array;
}

function queryRowsForCell(ns: string, k: number, lo: number, hi: number, cell: Cell): RawLogRow[] {
    const wildAddr = cell.address === '*';
    const wildT0 = cell.topic0 === '*';
    if (wildAddr && wildT0) return all<RawLogRow>(S.logsAll, ns, k, lo, hi);
    if (wildT0)
        return all<RawLogRow>(S.logsByAddr, ns, k, lo, hi, hexToBlob(cell.address, 'cell address'));
    if (wildAddr)
        return all<RawLogRow>(S.logsByTopic, ns, k, lo, hi, hexToBlob(cell.topic0, 'cell topic0'));
    return all<RawLogRow>(
        S.logsByCell,
        ns,
        k,
        lo,
        hi,
        hexToBlob(cell.address, 'cell address'),
        hexToBlob(cell.topic0, 'cell topic0'),
    );
}

function cellKey(cell: Cell): string {
    return (
        hexToBlob(cell.address, 'cell address').toString('hex') +
        '|' +
        hexToBlob(cell.topic0, 'cell topic0').toString('hex')
    );
}

async function opLogsRead(
    ns: string,
    k: number,
    sel?: LogsReadSelector,
): Promise<{ coverage: Coverage[]; logs: LogRow[] }> {
    if (sel?.lo !== undefined && sel?.hi !== undefined && sel.lo > sel.hi) {
        return { coverage: [], logs: [] };
    }
    const lo = sel?.lo ?? 0;
    const hi = sel?.hi ?? INT64_MAX;

    // One snapshot: all selects run inside a single read transaction.
    const covOut: Coverage[] = [];
    const rawRows = new Map<string, RawLogRow>();
    db.exec('BEGIN');
    try {
        if (sel?.cells) {
            // cells: exact coverage keys (callers include wildcard superset keys)
            const seenCov = new Set<string>();
            for (const cell of sel.cells) {
                const id = cellKey(cell);
                if (seenCov.has(id)) continue;
                seenCov.add(id);
                const ivs = mergeIntervals(
                    all<{ lo: number; hi: number }>(
                        S.covCellAllProv,
                        ns,
                        k,
                        hexToBlob(cell.address, 'cell address'),
                        hexToBlob(cell.topic0, 'cell topic0'),
                    ),
                );
                for (const iv of ivs) {
                    const c = clipInterval(iv, sel.lo, sel.hi);
                    if (c)
                        covOut.push({
                            address: blobToHex(hexToBlob(cell.address, 'cell address')) as string,
                            topic0: blobToHex(hexToBlob(cell.topic0, 'cell topic0')) as string,
                            ...c,
                        });
                }
            }
            // rows: rowCells predicate union, defaulting to cells
            const seenRows = new Set<string>();
            for (const cell of sel.rowCells ?? sel.cells) {
                const id = cellKey(cell);
                if (seenRows.has(id)) continue;
                seenRows.add(id);
                for (const r of queryRowsForCell(ns, k, lo, hi, cell)) {
                    rawRows.set(`${r.height}:${r.log_index}`, r);
                }
            }
        } else {
            const rows = all<{
                address: Uint8Array;
                topic0: Uint8Array;
                lo: number;
                hi: number;
            }>(S.covBucket, ns, k);
            // Merge per cell across provenance for the read view.
            let cur: string | null = null;
            let acc: Interval[] = [];
            let curCell: { a: string; t: string } | null = null;
            const flush = () => {
                if (!curCell) return;
                for (const iv of mergeIntervals(acc)) {
                    const c = clipInterval(iv, sel?.lo, sel?.hi);
                    if (c) covOut.push({ address: curCell.a, topic0: curCell.t, ...c });
                }
                acc = [];
            };
            for (const r of rows) {
                const a = blobToHex(r.address) as string;
                const t = blobToHex(r.topic0) as string;
                const id = a + '|' + t;
                if (id !== cur) {
                    flush();
                    cur = id;
                    curCell = { a, t };
                }
                acc.push({ lo: r.lo, hi: r.hi });
            }
            flush();
            for (const r of all<RawLogRow>(S.logsAll, ns, k, lo, hi)) {
                rawRows.set(`${r.height}:${r.log_index}`, r);
            }
        }
        db.exec('COMMIT');
    } catch (e) {
        if (db.isTransaction) {
            try {
                db.exec('ROLLBACK');
            } catch {
                /* keep the original error */
            }
        }
        throw e;
    }

    // Coarse touch outside the read transaction.
    const bucket = get<{ last_use: number }>(S.bucketGet, ns, k);
    if (bucket) {
        const now = Date.now();
        if (now - bucket.last_use >= touchMs) S.bucketTouch.run(now, ns, k, now - touchMs);
    }

    const sorted = [...rawRows.values()].sort(
        (a, b) => Number(a.height) - Number(b.height) || Number(a.log_index) - Number(b.log_index),
    );
    const logs: LogRow[] = [];
    for (let i = 0; i < sorted.length; i++) {
        const r = sorted[i];
        logs.push({
            height: Number(r.height),
            index: Number(r.log_index),
            blockHash: '0x' + toBuf(r.block_hash).toString('hex'),
            address: '0x' + toBuf(r.address).toString('hex'),
            topic0: blobToHex(r.topic0),
            value: decodeValue(r.payload) as Record<string, unknown>,
        });
        if (i % 512 === 511) await yieldLoop();
    }
    covOut.sort(
        (a, b) =>
            a.address.localeCompare(b.address) || a.topic0.localeCompare(b.topic0) || a.lo - b.lo,
    );
    return { coverage: covOut, logs };
}

/**
 * Primary-evidence reset: rows carry no provenance, so every bucket that holds
 * primary-proven coverage is dropped wholesale — logs, coverage of BOTH
 * provenances, and the bucket entry — in one transaction. Suspect primary rows
 * can never resurface under archive coverage; next fill re-fetches and re-proves.
 * Returns the number of buckets dropped. Callers fence older in-flight writes
 * via the ns generation.
 */
function opInvalidatePrimaryLogs(ns: string): number {
    const ks = all<{ k: number; bytes: number }>(
        db.prepare(
            'SELECT k, bytes FROM log_buckets WHERE ns=? AND k IN (SELECT DISTINCT k FROM log_coverage WHERE ns=? AND provenance=?)',
        ),
        ns,
        ns,
        'primary',
    );
    txWrite(() => {
        for (const { k, bytes } of ks) dropBucketRows(ns, k, bytes);
    });
    return ks.length;
}

function opDropNamespace(ns: string) {
    const sums = (sql: string) => scalar(db.prepare(sql), ns);
    const pointBytes = sums('SELECT SUM(est_bytes) AS s FROM point_results WHERE ns=?');
    const pointRows = sums('SELECT COUNT(*) AS s FROM point_results WHERE ns=?');
    const headerBytes = sums('SELECT SUM(est_bytes) AS s FROM canonical_headers WHERE ns=?');
    const headerRows = sums('SELECT COUNT(*) AS s FROM canonical_headers WHERE ns=?');
    const buckets = sums('SELECT COUNT(*) AS s FROM log_buckets WHERE ns=?');
    const coverage = sums('SELECT COUNT(*) AS s FROM log_coverage WHERE ns=?');
    const logRows = sums('SELECT COUNT(*) AS s FROM logs WHERE ns=?');
    const logBytes = sums('SELECT SUM(bytes) AS s FROM logs WHERE ns=?');
    txWrite(() => {
        db.prepare('DELETE FROM logs WHERE ns=?').run(ns);
        db.prepare('DELETE FROM log_coverage WHERE ns=?').run(ns);
        db.prepare('DELETE FROM log_buckets WHERE ns=?').run(ns);
        db.prepare('DELETE FROM point_results WHERE ns=?').run(ns);
        db.prepare('DELETE FROM canonical_headers WHERE ns=?').run(ns);
        usage.pointRows -= pointRows;
        usage.pointBytes -= pointBytes;
        usage.headerRows -= headerRows;
        usage.headerBytes -= headerBytes;
        usage.bucketCount -= buckets;
        usage.coverageRows -= coverage;
        usage.logRows -= logRows;
        usage.logBytes -= logBytes;
        nsStats.delete(ns);
    });
}

function fileSize(p: string): number {
    try {
        return fs.statSync(p).size;
    } catch {
        return 0;
    }
}

interface NsStats {
    buckets: number;
    logs: number;
    pointRows: number;
    headers: number;
    bytes: number;
}

function opStats() {
    const pageCount = pragmaInt('page_count');
    const freelistPages = pragmaInt('freelist_count');
    const pageSize = pragmaInt('page_size');
    // O(1): maintained counters — no table scans on the metrics path.
    const tables: Record<string, number> = {
        meta: scalar(db.prepare('SELECT COUNT(*) AS s FROM meta')),
        canonical_headers: usage.headerRows,
        point_results: usage.pointRows,
        log_buckets: usage.bucketCount,
        log_coverage: usage.coverageRows,
        logs: usage.logRows,
    };
    const namespaces: Record<string, NsStats> = {};
    for (const [ns, s] of nsStats) namespaces[ns] = { ...s };
    const fileBytes = dbPath === ':memory:' ? 0 : fileSize(dbPath);
    const walBytes = dbPath === ':memory:' ? 0 : fileSize(dbPath + '-wal');
    const shmBytes = dbPath === ':memory:' ? 0 : fileSize(dbPath + '-shm');
    return {
        fileBytes,
        walBytes,
        shmBytes,
        totalFileBytes: fileBytes + walBytes + shmBytes,
        freelistPages,
        pageCount,
        pageSize,
        tables,
        logicalUsedBytes: logicalUsed(),
        maxBytes,
        lowWatermarkBytes: lowWatermark,
        evictions: { ...evictions },
        diskFull: { ...diskFull },
        namespaces,
        worker: { uptimeMs: Date.now() - startedAt },
    };
}

const handlers = {
    pointGet: opPointGet,
    pointPut: opPointPut,
    headerGet: opHeaderGet,
    headerPut: opHeaderPut,
    logsRead: opLogsRead,
    logsPut: opLogsPut,
    invalidatePrimaryLogs: opInvalidatePrimaryLogs,
    dropNamespace: opDropNamespace,
    metaGet: opMetaGet,
    metaPut: opMetaPut,
    stats: opStats,
    maintain: maintain,
    close: () => {
        clearInterval(timer);
        try {
            db.exec('PRAGMA wal_checkpoint(TRUNCATE)');
        } catch {
            /* best effort */
        }
        db.close();
        return null;
    },
};

type OpName = keyof typeof handlers;

function isOp(op: string): op is OpName {
    return op in handlers;
}

/** Write ops eligible for one SQLITE_FULL remediation pass + retry. */
const REMEDIABLE_WRITE_OPS: Record<string, true> = {
    pointPut: true,
    headerPut: true,
    logsPut: true,
    metaPut: true,
    invalidatePrimaryLogs: true,
    dropNamespace: true,
};

interface InboundMsg {
    id: number;
    op: string;
    args: unknown[];
}

// ---------- message loop ----------

function startServer() {
    const port = parentPort;
    if (!port) return;
    port.on('message', (msg: InboundMsg) => {
        const { id, op, args } = msg;
        if (!isOp(op)) {
            port.postMessage({
                id,
                ok: false,
                error: { code: 'E_INVALID', message: `unknown op ${op}` },
            });
            return;
        }
        (async () => {
            try {
                // IPC boundary: messages originate only from the CacheDb parent;
                // re-checking argument shapes per call would duplicate the schema.
                const invoke = handlers[op] as (...a: unknown[]) => unknown;
                let result: unknown;
                try {
                    result = await invoke(...args);
                } catch (e) {
                    // SQLITE_FULL: write ops get one remediation pass — drain
                    // freelist, evict to the watermark, checkpoint — then a
                    // retry. Freed freelist pages are reused by new writes, so
                    // a fragmented full file does not wedge permanently.
                    if (!isDiskFull(e) || !REMEDIABLE_WRITE_OPS[op]) throw e;
                    diskFull.events += 1;
                    diskFull.retries += 1;
                    diskFull.lastAt = Date.now();
                    reclaimPages();
                    try {
                        result = await invoke(...args);
                    } catch (e2) {
                        if (isDiskFull(e2)) {
                            diskFull.events += 1;
                            diskFull.lastAt = Date.now();
                        }
                        throw e2;
                    }
                }
                port.postMessage({ id, ok: true, result });
                if (op === 'close') setImmediate(() => process.exit(0));
            } catch (e) {
                const err = e as Error & { code?: string; errcode?: number };
                port.postMessage({
                    id,
                    ok: false,
                    // SQLite primary result 13 (SQLITE_FULL) gets a stable
                    // E_FULL so callers can tell disk-full from logical quota.
                    error: {
                        code: err.errcode === 13 ? 'E_FULL' : (err.code ?? 'E_DB'),
                        message: err.message ?? String(e),
                    },
                });
            }
        })();
    });
    port.postMessage({ type: 'ready' });
}


try {
    main();
    S = prepareStatements();
    startServer();
} catch (e) {
    parentPort?.postMessage({
        type: 'fatal',
        error: { code: 'E_DB', message: e instanceof Error ? e.message : String(e) },
    });
}
