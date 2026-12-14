import {
    CacheDbLike, ERR, LogRole, LogRoute, LogsContext, LogsHandler,
    RpcCall, RpcErrorShape, RpcReply,
    isRpcError, rpcError, rpcResult,
} from './rpc';
import { NetworkConfig } from './config';
import { Logger } from './logger';
import { SelectorForm, Upstream, classifyReply, synthError } from './upstream';
import { Metrics, metricMethod } from './metrics';
import { createHash } from 'crypto';
import {
    BlockSelector, NormalizedCall, normalizeCall, parseQuantityToNumber, selectorWire, stableStringify,
} from './normalize';
import { FinalityTracker } from './finality';
import { LogsService, LogsDb } from './logs/cache';
import { Capability, Watermarks } from './watermark';

// Metrics: App's concrete implementation (src/metrics.ts) provides every
// method used below; calls stay optional-chained so a partial stub still works.
type MetricsLike = Metrics;
// Optional fields App's updated config provides (docs/ARCHITECTURE.md §2).
type Net = NetworkConfig & {
    bucketWidth?: number;
    finalityBlocks?: number;
    primaryLogsMode?: 'verified_watermark' | 'archive_only';
    primaryLogsFromBlock?: number;
    primaryLogsSafetyMargin?: number;
    primaryLogsCanaryRecheckMs?: number;
    primaryLogsCanaryValidMs?: number;
    genesisBlock?: number;
};

interface ServerOpts {
    maxConcurrent?: number;
    upstreamTimeoutMs?: number;
    maxBatchSize?: number;
    volatileTtlMs?: number;
    volatileMaxEntries?: number;
    volatileMaxBytes?: number;
    maxSockets?: number;
    // ingress bounds: max JSON-RPC elements per client batch and total
    // in-flight elements across all requests
    maxBatchElements?: number;
    maxActiveElements?: number;
    // server.refreshIntervalMs flows through; used for snapshot expiry
    refreshIntervalMs?: number;
}

export interface ProxyServiceOpts {
    logs?: LogsHandler;
    server?: ServerOpts;
}

// ---------------------------------------------------------------------------

const DURABLE_STATE = new Set(['eth_call', 'eth_getCode', 'eth_getStorageAt', 'eth_getBalance']);
const BLOCK_METHODS = new Set(['eth_getBlockByNumber', 'eth_getBlockByHash']);
const TX_METHODS = new Set(['eth_getTransactionReceipt', 'eth_getTransactionByHash']);
const DURABLE = new Set([...DURABLE_STATE, ...BLOCK_METHODS, 'eth_getBlockReceipts', ...TX_METHODS]);
// selector-bearing but not finalized-durable
const VOLATILE_SELECTOR = new Set(['eth_estimateGas', 'eth_getTransactionCount',
    'eth_getBlockTransactionCountByNumber', 'eth_getBlockTransactionCountByHash']);


const CAP_FOR: Record<string, Capability> = {
    eth_call: 'state', eth_getCode: 'state', eth_getStorageAt: 'state',
    eth_getBalance: 'state', eth_getTransactionCount: 'state', eth_estimateGas: 'state',
    eth_getBlockByNumber: 'blocks', eth_getBlockByHash: 'blocks',
    eth_getBlockReceipts: 'receipts',
    eth_getTransactionReceipt: 'receipts', eth_getTransactionByHash: 'blocks',
};

const VOLATILE_TTL_MS = 4_000;
const TXLIST_CACHE_MAX = 4096;
const MEM_HEADER_MAX = 8192;
const CANON_PTR_MAX = 8192;

// Bounded recent-header memory (never durable): populated from every observed
// by-number/by-hash block reply, volatile heights included. `canonical` marks
// entries learned from the authority's canonical (by-number) view or an
// explicit hash-verification; `finalized` is stronger — canonical AND already
// at/below F when observed, so later F-advancement can never masquerade a
// since-reorged tip block as finalized evidence. Non-canonical entries are
// routing hints and near-head receipt evidence only — they can never feed
// canonicalTxs or durable admission.
interface MemHeader {
    height: number;
    hash: string;
    parentHash: string;
    txCount: number;        // -1 when the observed payload carried no tx list
    txHashes?: string[];
    // txHashes came from an authority reply or a completeness-verified payload
    txsTrusted?: boolean;
    seenAt: number;
    canonical: boolean;
    finalized: boolean;
}

interface StoredPoint {
    result: unknown;
    height: number;
    hash: string;
}

function isStoredPoint(v: unknown): v is StoredPoint {
    return typeof v === 'object' && v !== null && 'result' in v && 'height' in v && 'hash' in v;
}

// ---------------------------------------------------------------------------

// Small TTL'd LRU for volatile (non-finalized) results. Bytes are an estimate
// over the JSON encoding; entries are never admitted above the bounds.
class VolatileCache {
    private map = new Map<string, { v: unknown; exp: number; bytes: number }>();
    private bytes = 0;
    constructor(private maxEntries: number, private maxBytes: number, private ttlMs: number) {}

    get(k: string): unknown | undefined {
        const e = this.map.get(k);
        if (!e) return undefined;
        if (e.exp < Date.now()) { this.map.delete(k); this.bytes -= e.bytes; return undefined; }
        this.map.delete(k); this.map.set(k, e); // refresh LRU order
        return e.v;
    }

    set(k: string, v: unknown, ttlMs?: number): void {
        const bytes = JSON.stringify(v)?.length ?? 0;
        if (bytes > this.maxBytes) return;
        const exp = Date.now() + (ttlMs ?? this.ttlMs);
        const old = this.map.get(k);
        if (old) this.bytes -= old.bytes;
        this.map.delete(k);
        this.map.set(k, { v, exp, bytes });
        this.bytes += bytes;
        while (this.map.size > this.maxEntries || this.bytes > this.maxBytes) {
            const first = this.map.keys().next().value;
            if (first === undefined) break;
            const e = this.map.get(first);
            this.map.delete(first);
            if (e) this.bytes -= e.bytes;
        }
    }

    clear(): void { this.map.clear(); this.bytes = 0; }
}

// ---------------------------------------------------------------------------

interface PersistedNet {
    chainId: number;
    genesisHash: string;
    generation: number;
    logEpoch: number;
    F: number;
    finalizedHash: string;
    mode?: 'finalized' | 'depth';
}

function parsePersistedNet(v: unknown): PersistedNet | undefined {
    if (!v || typeof v !== 'object') return undefined;
    const o = v as Record<string, unknown>;
    if (typeof o.chainId !== 'number' || typeof o.genesisHash !== 'string' ||
        typeof o.generation !== 'number' || typeof o.logEpoch !== 'number' ||
        typeof o.F !== 'number' || typeof o.finalizedHash !== 'string') return undefined;
    return {
        chainId: o.chainId, genesisHash: o.genesisHash, generation: o.generation,
        logEpoch: o.logEpoch, F: o.F, finalizedHash: o.finalizedHash,
        mode: o.mode === 'finalized' ? 'finalized' : 'depth',
    };
}

interface NetState {
    cfg: Net;
    primary?: Upstream;
    archive?: Upstream;
    stateFallback?: Upstream;
    stateFallbackCheck?: Promise<boolean>;
    logHeights: Map<string, number>;
    auth: Upstream;
    identity?: { chainId: number; genesisHash: string };
    generation: number;
    logEpoch: number;
    fin?: FinalityTracker;
    wms?: Watermarks;
    ready: boolean;
    failedReason?: string;
    booting?: Promise<void>;
    // false when network_meta could not be read or committed — the durable
    // tier (point rows, canonical headers) is then fully bypassed so an
    // unknown generation can never revive or reuse rows
    metaOk: boolean;
    // serializes metaPut writes so a newer checkpoint can't be overwritten
    // by an older in-flight one
    persistTail?: Promise<void>;
    // primary is canonically anchored at the finalized snapshot hash
    anchored: boolean;
    // persisted checkpoint retained across restarts; only overwritten by a
    // VERIFIED adopted snapshot, never cleared by a missing one
    metaF: number;
    metaHash: string;
    metaMode?: 'finalized' | 'depth';
    // actual net_version as answered upstream (not derivable from chainId)
    netVersion?: string;
    // bounded recent-header memory: hash -> observed block header
    memHeaders: Map<string, MemHeader>;
    // finalized-grade canonical height->hash pointers (memory only; the
    // durable canonical_headers index backs misses). Only headers proven
    // canonical at/below F may enter — a canonical-but-above-F hint must
    // never be promoted by later F advancement or a tip reorg; canonAtGen
    // fences the whole map on generation rolls
    canonAt: Map<number, string>;
    canonAtGen: number;
    // small recent tx-list cache for receipt/tx validation (canonical only)
    txLists: Map<string, { height: number; hash: string; txs: string[] }>;
    // last time an upstream head observation advanced (head-age metric)
    headAt: number;
    // last time the PRIMARY's observed head advanced — freshness gate for
    // near-head primary log reads (a stale head cannot prove coverage)
    primaryHeadAt: number;
}

// ---------------------------------------------------------------------------

class Deferred<T> {
    readonly promise: Promise<T>;
    readonly resolve!: (v: T | PromiseLike<T>) => void;
    readonly reject!: (e?: unknown) => void;
    constructor() {
        let res!: (v: T | PromiseLike<T>) => void, rej!: (e?: unknown) => void;
        this.promise = new Promise<T>((r, j) => { res = r; rej = j; });
        (this as { resolve: typeof res }).resolve = res;
        (this as { reject: typeof rej }).reject = rej;
    }
}
// Collects calls per upstream so misses across a client batch are sent as one
// bounded JSON-RPC array per provider, regardless of client batch boundaries.

class Batch {
    private groups = new Map<Upstream, { calls: RpcCall[]; resolve: Array<(r: RpcReply) => void> }>();
    private stopped = false;
    private wake?: () => void;

    constructor(private send: (up: Upstream, calls: RpcCall[]) => Promise<RpcReply[]>) {}

    enqueue(up: Upstream, call: RpcCall): Promise<RpcReply> {
        let g = this.groups.get(up);
        if (!g) {
            g = { calls: [], resolve: [] };
            this.groups.set(up, g);
        }
        g.calls.push(call);
        const w = this.wake;
        this.wake = undefined;
        w?.();
        const deferred = new Deferred<RpcReply>();
        g.resolve.push(deferred.resolve);
        return deferred.promise;
    }

    done(): void {
        this.stopped = true;
        this.wake?.();
    }

    async run(): Promise<void> {
        while (!this.stopped || this.groups.size > 0) {
            if (this.groups.size === 0) {
                const deferred = new Deferred<void>();
                this.wake = deferred.resolve;
                await deferred.promise;
                continue;
            }
            const g = this.groups;
            this.groups = new Map();
            await Promise.all([...g.entries()].map(async ([up, grp]) => {
                const replies = await this.send(up, grp.calls).catch(
                    (): RpcReply[] => grp.calls.map(() => synthError({ kind: 'transport', fallback: true, splittable: false, terminal: false })));
                grp.resolve.forEach((res, i) => res(replies[i] ?? synthError({ kind: 'malformed', fallback: true, splittable: false, terminal: false })));
            }));
        }
    }
}

// ---------------------------------------------------------------------------

interface ResolvedSelector {
    // canonical finalized target -> durable path
    finalized?: { height: number; hash: string };
    // the authority body already fetched while resolving `finalized` — set
    // only when the resolve call itself fetched the block (numeric false-form
    // wire shape); lets the durable fill's authority leg skip an identical
    // re-fetch. Never crosses requests: carried on the resolution result only.
    resolvedBlock?: unknown;
    // non-finalized or non-canonical: forward verbatim (volatile)
    volatile?: boolean;
    // authority-only volatile (hash semantics: orphan/unknown/canonical> F)
    authorityOnly?: boolean;
}

export class ProxyService {
    private readonly nets = new Map<string, NetState>();
    private readonly db: CacheDbLike;
    private readonly metrics: MetricsLike;
    private readonly logger: Logger;
    private readonly volatileCache: VolatileCache;
    private readonly maxConcurrent: number;
    private readonly serverOpts: ServerOpts;
    private readonly readyPromise: Promise<void>;
    private readonly logsHandler?: LogsHandler;
    private inflight = new Map<string, Promise<RpcReply>>();
    private readonly stateForms = new WeakMap<Upstream, SelectorForm>();
    private _activeRequests = 0;
    private _activeElements = 0;
    private refreshing?: Promise<void>;
    private closed = false;

    constructor(
        networks: NetworkConfig[],
        db: CacheDbLike,
        metrics: MetricsLike,
        logger: Logger,
        opts?: ProxyServiceOpts,
    ) {
        this.db = db;
        this.metrics = metrics;
        this.logger = logger;
        this.serverOpts = opts?.server ?? {};
        this.maxConcurrent = this.serverOpts.maxConcurrent ?? 500;
        this.volatileCache = new VolatileCache(
            this.serverOpts.volatileMaxEntries ?? 10_000,
            this.serverOpts.volatileMaxBytes ?? 64 * 1024 * 1024,
            this.serverOpts.volatileTtlMs ?? VOLATILE_TTL_MS,
        );
        // one LogsService for every network (per-request ctx carries the net)
        this.logsHandler = opts?.logs ?? new LogsService(this.db as unknown as LogsDb, { logger });

        const seen = new Set<string>();
        for (const cfg of networks as Net[]) {
            if (cfg.stateFallback) logger.addSecretUrls?.([cfg.stateFallback]);
            const label = `${cfg.name}`;
            const mk = (url: string, role: 'primary' | 'archive' | 'sole') =>
                new Upstream(url, role, `${label}:${role}`, logger, {
                    timeoutMs: this.serverOpts.upstreamTimeoutMs,
                    maxSockets: this.serverOpts.maxSockets,
                    maxBatch: this.serverOpts.maxBatchSize,
                    // internal-RPC accounting: sendRpc elements report per
                    // purpose/attempt; role label uses the v1 source
                    // vocabulary (archive -> fallback, sole -> primary)
                    onElement: ev => this.metrics.internalUpstreamElement?.(
                        cfg.name, role === 'archive' ? 'fallback' : 'primary',
                        ev.purpose, metricMethod(ev.method), ev.outcome),
                });
            let primary: Upstream | undefined;
            let archive: Upstream | undefined;
            if (cfg.primary) {
                primary = mk(cfg.primary, cfg.fallback ? 'primary' : 'sole');
                seen.add(cfg.primary);
            }
            if (cfg.fallback) {
                archive = cfg.primary === cfg.fallback ? primary : mk(cfg.fallback, 'archive');
                seen.add(cfg.fallback);
            }
            const auth = archive ?? primary;
            if (!auth) continue; // config validation requires >=1 upstream
            const wms = new Watermarks(
                {
                    name: cfg.name,
                    genesisBlock: cfg.genesisBlock ?? 0,
                    primaryLogsMode: cfg.primaryLogsMode ?? 'verified_watermark',
                    primaryLogsFromBlock: cfg.primaryLogsFromBlock,
                    primaryLogsSafetyMargin: cfg.primaryLogsSafetyMargin ?? 10_000,
                    primaryLogsCanaryRecheckMs: cfg.primaryLogsCanaryRecheckMs,
                    primaryLogsCanaryValidMs: cfg.primaryLogsCanaryValidMs,
                },
                !!(primary && archive && primary !== archive),
                logger,
                () => this.bumpLogEpoch(cfg.name),
            );
            const net: NetState = {
                stateFallback: cfg.stateFallback ? mk(cfg.stateFallback, 'archive') : undefined,
                logHeights: new Map(),
                cfg, primary, archive, auth, generation: 0, logEpoch: 0,
                wms, ready: false, anchored: false, metaOk: true, metaF: 0, metaHash: '',
                txLists: new Map(), memHeaders: new Map(), canonAt: new Map(), canonAtGen: -1,
                headAt: Date.now(), primaryHeadAt: 0,
            };
            this.nets.set(cfg.name, net);
        }
        this.readyPromise = Promise.all([...this.nets.values()].map(n => this.ensureBoot(n).catch(() => undefined))).then(() => undefined);
    }

    // ------------------------------------------------------------------ util

    public get activeRequests(): number {
        return this._activeRequests;
    }

    public ready(): Promise<void> {
        return this.readyPromise;
    }

    private netNsBase(net: NetState): string {
        // chain identity = chainId AND genesis hash — distinct chains sharing a
        // chainId can never read each other's rows, and rows written by
        // releases that did not bind genesis are unreachable
        return `${net.cfg.name}:c${net.identity?.chainId ?? 0}:${(net.identity?.genesisHash ?? '').slice(0, 12)}`;
    }

    private pointNs(net: NetState): string {
        return `${this.netNsBase(net)}:g${net.generation}`;
    }

    private logNs(net: NetState): string {
        // namespace binds: chain identity + generation (via pointNs), bucket
        // width, and the primary-policy/provider identity hash — any of those
        // changing rebuilds the log coverage space; logEpoch fences
        // primary-derived coverage on observed faults only
        const w = net.cfg.bucketWidth ?? 2000;
        const policy = createHash('sha256').update([
            net.cfg.primaryLogsMode ?? 'verified_watermark',
            net.cfg.primary ?? '', net.cfg.primaryLogsFromBlock ?? 0,
            net.cfg.primaryLogsSafetyMargin ?? 10_000, net.cfg.genesisBlock ?? 0,
        ].join('|')).digest('hex').slice(0, 10);
        const genHash = (net.identity?.genesisHash ?? '').slice(0, 10);
        return `${this.pointNs(net)}:${genHash}:w${w}:p${policy}:l${net.logEpoch}`;
    }

    // ------------------------------------------------------------ bootstrap

    private ensureBoot(net: NetState): Promise<void> {
        if (net.ready) return Promise.resolve();
        if (!net.booting) {
            net.booting = this.bootstrap(net).catch(e => {
                net.failedReason = (e as Error).message;
                this.logger.error(`[${net.cfg.name}] bootstrap failed: ${net.failedReason}`);
            }).finally(() => {
                // drop the settled handle: a failed bootstrap must be retried
                // by the next request/refresh, not cached forever
                net.booting = undefined;
            });
        }
        return net.booting;
    }

    private async bootstrap(net: NetState): Promise<void> {
        const genesis = net.cfg.genesisBlock ?? 0;
        const probes = [net.primary, net.archive].filter((u): u is Upstream => !!u);
        const results = await Promise.all(probes.map(u =>
            u.sendRpc([
                { method: 'eth_chainId' },
                { method: 'eth_getBlockByNumber', params: ['0x' + genesis.toString(16), false] },
            ], 'bootstrap').catch((): RpcReply[] => [synthError({ kind: 'transport', fallback: true, splittable: false, terminal: false }),
                                        synthError({ kind: 'transport', fallback: true, splittable: false, terminal: false })])));

        const auth = net.auth;
        const authIdx = probes.indexOf(auth);
        const authChainId = parseQuantityToNumber(results[authIdx]?.[0] && 'result' in results[authIdx][0] ? results[authIdx][0].result : undefined);
        const authGenesis = blockHashOf(results[authIdx]?.[1]);
        if (authChainId === undefined || !authGenesis) {
            throw new Error('authority did not provide chain identity');
        }
        net.identity = { chainId: authChainId, genesisHash: authGenesis };

        // quarantine upstreams disagreeing on chain identity
        for (let i = 0; i < probes.length; i++) {
            const u = probes[i];
            if (u === auth) continue;
            const r0 = results[i]?.[0];
            const cid = parseQuantityToNumber(r0 && 'result' in r0 ? r0.result : undefined);
            const g = blockHashOf(results[i]?.[1]);
            if (cid !== undefined && cid !== authChainId) {
                u.quarantined = true;
                this.metrics.setQuarantined?.(net.cfg.name, u.role, true);
                this.logger.error(`[${net.cfg.name}] ${u.role} quarantined: chainId mismatch`);
            } else if (g && g !== authGenesis) {
                u.quarantined = true;
                this.metrics.setQuarantined?.(net.cfg.name, u.role, true);
                this.logger.error(`[${net.cfg.name}] ${u.role} quarantined: genesis hash mismatch`);
            }
        }

        // persisted identity/generation (stable across refresh/restart).
        // A meta read failure is not "no rows": the true generation is then
        // unknown, so the durable tier is disabled for this run rather than
        // risk reviving rows under a colliding namespace.
        const metaKey = `net:${net.cfg.name}`;
        const persisted = await this.db.metaGet(metaKey).then(parsePersistedNet, () => {
            net.metaOk = false;
            return undefined;
        });
        if (persisted && persisted.chainId === authChainId && persisted.genesisHash === authGenesis) {
            net.generation = persisted.generation;
            net.logEpoch = persisted.logEpoch;
            net.metaF = persisted.F;
            net.metaHash = persisted.finalizedHash;
            net.metaMode = persisted.mode;
        } else {
            net.generation = persisted ? persisted.generation + 1 : 0;
            net.logEpoch = persisted ? persisted.logEpoch + 1 : 0;
        }

        net.fin = new FinalityTracker({
            sendAuth: calls => auth.sendRpc(calls, 'finality'),
            chainId: authChainId,
            genesis,
            depthOverride: net.cfg.finalityBlocks,
            initialGeneration: net.generation,
            // a snapshot unverified for several refresh cadences stops being a
            // basis for durable reads entirely
            maxSnapshotAgeMs: Math.max(60_000, 3 * (this.serverOpts.refreshIntervalMs ?? 30_000)),
            onConflict: reason => {
                net.generation++;
                net.logHeights.clear();
                net.logEpoch++;
                this.persistNet(net).catch(() => undefined);
                this.logger.error(`[${net.cfg.name}] finality conflict: ${reason} (gen ${net.generation})`);
                return net.generation;
            },
            logger: this.logger,
        }, persisted && persisted.chainId === authChainId && persisted.genesisHash === authGenesis
            ? { F: persisted.F, hash: persisted.finalizedHash, mode: persisted.mode }
            : undefined);

        await this.persistNet(net);
        await net.fin.refresh().catch(() => undefined);
        const snap = net.fin.snapshot;
        if (snap) net.generation = snap.generation;
        await this.checkAnchor(net);
        await this.persistNet(net); // persist the adopted checkpoint so an immediate restart detects reorg
        await this.pollHeads(net);
        net.ready = true;
        this.logger.info(`[${net.cfg.name}] ready: chainId=${authChainId} gen=${net.generation} l${net.logEpoch} F=${snap?.F ?? 'n/a'} mode=${snap?.mode ?? 'n/a'}`);
        await this.probeRound(net).catch(e => this.logger.warn(`[${net.cfg.name}] probe round: ${(e as Error).message}`));
    }

    // A dual-upstream primary is only eligible once it proves the canonical
    // anchor: it must hold the authority's finalized block at F. A mismatch
    // quarantines it; a gap keeps it unusable until a later refresh verifies.
    private async checkAnchor(net: NetState): Promise<void> {
        const primary = net.primary;
        if (!primary || !net.archive || primary === net.archive || primary.quarantined) {
            net.anchored = false;
            net.wms?.setPrimaryUsable(false);
            return;
        }
        const snap = net.fin?.snapshot;
        if (!snap) {
            net.anchored = false;
            net.wms?.setPrimaryUsable(false);
            return;
        }
        const [r] = await primary.sendRpc([
            { method: 'eth_getBlockByNumber', params: ['0x' + snap.F.toString(16), false] },
        ], 'anchor').catch((): RpcReply[] => []);
        const ref = r && !isRpcError(r) ? parseBlockRef(r.result) : undefined;
        if (!ref || ref.height !== snap.F) {
            net.anchored = false;
            net.wms?.setPrimaryUsable(false);
            this.logger.warn(`[${net.cfg.name}] primary cannot prove anchor at F=${snap.F} — held out of routing`);
            return;
        }
        if (ref.hash !== snap.hash) {
            primary.quarantined = true;
            net.anchored = false;
            net.wms?.setPrimaryUsable(false);
            net.wms?.noteFailedSpan('logs', snap.F, snap.F);
            this.metrics.setQuarantined?.(net.cfg.name, primary.role, true);
            this.logger.error(`[${net.cfg.name}] primary diverges at finalized anchor F=${snap.F} — quarantined`);
            return;
        }
        net.anchored = true;
        net.wms?.setPrimaryUsable(true);
        // the anchor proof doubles as canonical finalized evidence for the
        // recent-header memory (hash verified against the snapshot)
        if (!isRpcError(r!)) this.noteHeader(net, r!.result, { canonical: true, gen: net.generation });
    }


    private persistNet(net: NetState): Promise<void> {
        const snap = net.fin?.snapshot;
        if (snap) {
            // only a verified adopted snapshot may update the persisted
            // checkpoint; a missing snapshot keeps the previous one
            net.metaF = snap.F;
            net.metaHash = snap.hash;
            net.metaMode = snap.mode;
        }
        // capture the row now but write it behind prior writes: serialized
        // order means the newest checkpoint always lands last, never an older
        // in-flight write clobbering a newer generation
        const row: PersistedNet = {
            chainId: net.identity?.chainId ?? 0,
            genesisHash: net.identity?.genesisHash ?? '',
            generation: net.generation,
            logEpoch: net.logEpoch,
            F: net.metaF,
            finalizedHash: net.metaHash,
            mode: net.metaMode,
        };
        const tail = net.persistTail ?? Promise.resolve();
        const p = tail.then(() => this.db.metaPut(`net:${net.cfg.name}`, row)).then(
            () => { net.metaOk = true; },
            () => {
                // uncommitted metadata: a later restart could revive a stale
                // generation — stop trusting the durable tier until a write lands
                net.metaOk = false;
                this.logger.warn(`[${net.cfg.name}] network_meta write failed — durable reads disabled`);
            });
        net.persistTail = p;
        return p;
    }

    private bumpLogEpoch(name: string): void {
        const net = this.nets.get(name);
        if (!net) return;
        net.logEpoch++;
        this.persistNet(net).catch(() => undefined);
        this.logger.warn(`[${name}] log epoch bumped to ${net.logEpoch} — primary-derived coverage fenced`);
    }

    // ---------------------------------------------------------------- health

    public refresh(): Promise<void> {
        // serialize: overlapping refreshes would race finality adoption,
        // anchor checks and probe rounds
        if (!this.refreshing) {
            this.refreshing = this.refreshAll().finally(() => { this.refreshing = undefined; });
        }
        return this.refreshing;
    }


    // Head sampling: an upstream's head only proves coverage while the
    // observation is fresh — the primary's own stamp gates near-head log
    // routing so a stalled primary cannot inherit another upstream's recency.
    private async pollHeads(net: NetState): Promise<void> {
        for (const u of [net.auth, net.primary].filter((u, i, a): u is Upstream => !!u && a.indexOf(u) === i)) {
            if (!u || u.quarantined) continue;
            const [r] = await u.sendRpc([{ method: 'eth_blockNumber' }], 'head').catch(() => [] as RpcReply[]);
            if (r && !isRpcError(r)) {
                const h = parseQuantityToNumber(r.result);
                if (h !== undefined && u.head !== h) {
                    const now = Date.now();
                    u.head = h;
                    net.headAt = now;
                    if (u === net.primary) net.primaryHeadAt = now;
                    this.metrics.setHeadAgeSeconds?.(net.cfg.name, Math.max(0, (now - net.headAt) / 1000));
                }
            }
        }
    }
    private async refreshAll(): Promise<void> {
        for (const net of this.nets.values()) {
            try {
                await this.ensureBoot(net);
                if (!net.ready || !net.fin) continue;
                await this.pollHeads(net);
                await net.fin.refresh();
                const snap = net.fin.snapshot;
                if (snap) {
                    net.generation = snap.generation;
                    this.metrics.setFinality?.(net.cfg.name, snap.mode, snap.F, Math.max(0, (Date.now() - snap.checkedAt) / 1000));
                }
                await this.checkAnchor(net);
                await this.persistNet(net);
                await this.probeRound(net);
                for (const [cap, cs] of Object.entries(net.wms!.state())) {
                    this.metrics.setRetentionHeight?.(net.cfg.name, cap, cs.earliest ?? -1);
                }
            } catch (e) {
                this.logger.warn(`[${net.cfg.name}] refresh: ${(e as Error).message}`);
            }
        }
    }

    public health(): Record<string, unknown> {
        const out: Record<string, unknown> = {};
        for (const [name, net] of this.nets) {
            const snap = net.fin?.snapshot;
            out[name] = {
                ready: net.ready,
                error: net.failedReason,
                chainId: net.identity?.chainId,
                generation: net.generation,
                logEpoch: net.logEpoch,
                primaryAnchored: net.anchored,
                // live-gated: Infinity while the primary is unusable
                primaryLogsFloor: this.primaryLogsFloor(net),
                // true while verified_watermark marks SOME range
                // primary-eligible (floor finite): anchored primary, bounded
                // evidence and an open canary gate
                eligibleForPrimaryLogs: this.primaryLogsFloor(net) !== Infinity,
                finality: snap ? {
                    mode: snap.mode, depth: snap.depth, F: snap.F,
                    ageSec: Math.max(0, Math.round((Date.now() - snap.checkedAt) / 1000)),
                } : undefined,
                watermarks: net.wms?.state(),
                upstreams: [net.primary, net.archive].filter(Boolean).map(u => ({
                    role: u!.role, head: u!.head, quarantined: u!.quarantined,
                    circuitOpen: u!.circuitOpen, batch: u!.supportsBatch, receiptsForm: u!.receiptsForm,
                })),
            };
        }
        return out;
    }

    public async close(): Promise<void> {
        this.closed = true;
        for (const net of this.nets.values()) {
            await Promise.all([net.primary, net.archive, net.stateFallback].map(u => u?.close()));
        }
    }

    // ---------------------------------------------------------------- ingress

    public async handle(networkName: string, body: unknown): Promise<unknown> {
        const net = this.nets.get(networkName);
        const badId = (b: unknown): unknown => (b && typeof b === 'object' && 'id' in b ? b.id : null);
        if (!net) {
            return { jsonrpc: '2.0', id: badId(body), error: { code: ERR.INVALID_REQUEST, message: `unknown network '${networkName}'` } };
        }

        const items = Array.isArray(body) ? body : [body];
        const single = !Array.isArray(body);
        if (items.length === 0) {
            return { jsonrpc: '2.0', id: null, error: { code: ERR.INVALID_REQUEST, message: 'empty batch' } };
        }

        interface Item { call?: RpcCall; id: unknown; notify: boolean; }
        const parsed: Item[] = items.map(it => {
            const isObj = !!it && typeof it === 'object';
            const id = isObj && 'id' in it ? it.id : undefined;
            const method = isObj && 'method' in it && typeof it.method === 'string' ? it.method : undefined;
            const rawParams = isObj && 'params' in it ? it.params : undefined;
            const idOk = id === undefined || id === null || typeof id === 'string' || typeof id === 'number';
            const shapeOk = isObj && 'jsonrpc' in it && it.jsonrpc === '2.0' &&
                method !== undefined && idOk && (rawParams === undefined || Array.isArray(rawParams));
            if (!shapeOk) {
                // malformed member (incl. missing jsonrpc/method or non-array
                // params) is an Invalid Request with a reply, never a
                // silently-dropped notification
                return { id: idOk ? (id ?? null) : null, notify: false, call: undefined };
            }
            return { id: id ?? null, notify: id === undefined, call: { method, params: rawParams } };
        });

        const maxBatch = this.serverOpts.maxBatchElements ?? 256;
        if (items.length > maxBatch) {
            return { jsonrpc: '2.0', id: null, error: { code: ERR.INVALID_REQUEST, message: 'batch too large' } };
        }
        const maxElements = this.serverOpts.maxActiveElements ?? Math.max(this.maxConcurrent * 4, 2048);
        if (this._activeRequests >= this.maxConcurrent || this._activeElements + items.length > maxElements) {
            const replies = parsed.filter(p => !p.notify).map(p => wire(p.id, rpcError(ERR.OVERLOADED, 'server overloaded')));
            return single ? replies[0] : replies;
        }
        this._activeRequests++;
        this._activeElements += items.length;
        try {
            await this.ensureBoot(net);
            if (!net.ready) {
                const replies = parsed.filter(p => !p.notify).map(p =>
                    wire(p.id, rpcError(ERR.UNAVAILABLE, `network not ready: ${net.failedReason ?? 'bootstrapping'}`)));
                return single ? replies[0] : replies;
            }

            const calls = parsed.map(p => p.call);
            const gen = net.generation;
            const replies = await this.processBatch(net, gen, calls);

            const out = parsed.map((p, i) => p.notify ? null : wire(p.id, replies[i])).filter(x => x !== null);
            if (out.length === 0) return null; // notifications only -> 204
            return single ? out[0] : out;
        } finally {
            this._activeRequests--;
            this._activeElements -= items.length;
        }
    }

    // -------------------------------------------------------------- dispatch

    private async processBatch(net: NetState, gen: number, calls: (RpcCall | undefined)[]): Promise<RpcReply[]> {
        const batch = new Batch((up, cs) => this.sendTo(net, up, cs));
        const runner = batch.run();
        const replies = await Promise.all(calls.map(c =>
            (c ? this.routeCall(net, gen, c, batch) : Promise.resolve(rpcError(ERR.INVALID_REQUEST, 'invalid request')))
                .catch((e): RpcReply => {
                    this.logger.error(`[${net.cfg.name}] handler error: ${(e as Error).message}`);
                    return rpcError(ERR.INTERNAL, 'internal error');
                })));
        batch.done();
        await runner;
        return replies;
    }

    private async routeCall(net: NetState, gen: number, call: RpcCall, batch: Batch): Promise<RpcReply> {
        const method = call.method;
        this.metrics.request?.(net.cfg.name, metricMethod(method), 'received');

        if (method === 'eth_getLogs') {
            if (this.logsHandler) {
                return this.logsHandler.execute(call, this.logsCtx(net));
            }
            return batch.enqueue(net.auth, call); // passthrough when module absent
        }
        if (method === 'eth_chainId') {
            const cid = net.identity?.chainId;
            if (cid === undefined) return rpcError(ERR.UNAVAILABLE, 'identity not established');
            return rpcResult('0x' + cid.toString(16));
        }
        if (method === 'net_version') {
            // net_version is the upstream's own network id — not derivable
            // from chainId — so forward once and keep the actual answer forever.
            if (net.netVersion !== undefined) {
                this.metrics.cacheHit?.(net.cfg.name, method);
                return rpcResult(net.netVersion);
            }
            this.metrics.cacheMiss?.(net.cfg.name, method);
            const r = await this.singleflight(net, `netver:${net.cfg.name}`, () => batch.enqueue(net.auth, call));
            if (!isRpcError(r) && typeof r.result === 'string') net.netVersion = r.result;
            return r;
        }
        if (method === 'eth_blockNumber' || method === 'eth_gasPrice') {
            // read-only volatile read: retries across candidates inside
            // volatileFetch; cached briefly under the net namespace
            return this.volatileFetch(net, call, batch, {});
        }
        if (DURABLE.has(method) || VOLATILE_SELECTOR.has(method)) {
            return this.callPoint(net, gen, call, batch);
        }
        // mutations & unknown: forward once to the configured default, outside
        // the read batcher — an element must never be replayed (no array ->
        // singles resend), so it goes out as its own one-shot send
        const up = (net.primary && !net.primary.quarantined && !net.primary.coolingDown) ? net.primary : net.auth;
        const res = await this.sendTo(net, up, [call], { allowReplay: false });
        return res[0] ?? synthError({ kind: 'malformed', fallback: true, splittable: false, terminal: false });
    }

    // ---------------------------------------------------------------- points

    private async callPoint(net: NetState, gen: number, call: RpcCall, batch: Batch): Promise<RpcReply> {
        const n = normalizeCall(call.method, call.params);
        if (!n.ok) return rpcError(ERR.INVALID_PARAMS, 'invalid params');
        const v = n.value;

        if (v.bypassCache) {
            return this.volatileFetch(net, call, batch, { noCache: true });
        }
        if (v.txHash) {
            return this.txLookup(net, gen, call, v, batch);
        }
        // explicitly hash-addressed calls take the optimistic hash lane:
        // durable/memory resolution, primary-first verbatim-hash serving
        if (v.selector?.kind === 'hash') {
            const ns0 = this.pointNs(net);
            return this.singleflight(net, `h:${gen}:${ns0}:${call.method}:${v.key}@${v.selector.hash}`,
                () => this.hashPoint(net, gen, call, v, v.selector as { kind: 'hash'; hash: string; requireCanonical: boolean }, batch));
        }
        const snap = net.fin?.snapshot;
        const res = await this.resolveSelector(net, v.selector, snap?.F);
        if (res.volatile) {
            // TTL only on the 'latest' tag — unfinalized numeric heights,
            // 'pending' and hash forms forward uncached (reorg aliases)
            const latestTag = v.selector?.kind === 'tag' &&
                (v.selector as { tag?: string }).tag === 'latest';
            return this.volatileFetch(net, call, batch, { authorityOnly: res.authorityOnly, noCache: !latestTag });
        }
        const { height, hash } = res.finalized!;
        return this.durableRead(net, gen, call, v, height, hash, batch, res.resolvedBlock);
    }

    // Resolved canonical <=F read: durable hit check, then a singleflighted
    // validated fill. Also the tail of the optimistic hash path once a hash
    // proves canonical-finalized.
    private async durableRead(net: NetState, gen: number, call: RpcCall, v: NormalizedCall,
        height: number, hash: string, batch: Batch, resolvedBlock?: unknown): Promise<RpcReply> {
        if (!DURABLE.has(call.method)) {
            return this.volatileFetch(net, call, batch, {});
        }
        const ns = this.pointNs(net);
        const key = `${v.key}@${hash}`;
        const stored = net.metaOk
            ? await this.db.pointGet(ns, call.method, key).catch(() => undefined)
            : undefined;
        if (isStoredPoint(stored) && stored.hash === hash && net.generation === gen) {
            this.metrics.cacheRequest?.(net.cfg.name, metricMethod(call.method), 'durable', 'hit');
            this.metrics.cacheHit?.(net.cfg.name, metricMethod(call.method));
            this.metrics.latency?.(net.cfg.name, metricMethod(call.method), 'cache', 0);
            return rpcResult(stored.result);
        }
        return this.singleflight(net, `sf:${ns}:${call.method}:${key}`,
            () => this.fetchDurable(net, gen, call, v, height, hash, key, batch, resolvedBlock));
    }

    // Share the first probe across concurrent misses. Retry transient failures only.
    private async verifyStateFallback(net: NetState, up: Upstream): Promise<boolean> {
        const [r] = await up.sendRpc([{ method: 'eth_chainId' }], 'bootstrap').catch((): RpcReply[] => []);
        const id = r && !isRpcError(r) ? parseQuantityToNumber(r.result) : undefined;
        if (id === undefined) {
            net.stateFallbackCheck = undefined;
            return false;
        }
        up.quarantined = id !== net.identity?.chainId;
        return !up.quarantined;
    }

    private async fetchDurable(net: NetState, gen: number, call: RpcCall, v: NormalizedCall,
        height: number, hash: string, key: string, batch: Batch, resolvedBlock?: unknown): Promise<RpcReply> {
        const cap = CAP_FOR[call.method] ?? 'blocks';
        // Delivery contract: the canonical authority is always eligible. A
        // validated anchored primary leads only when per-capability retention
        // evidence covers the resolved height; its replies face the same
        // validation path, and any error or invalid payload falls through to
        // the archive. A sole configured upstream IS the authority.
        const dual = !!(net.primary && net.archive && net.primary !== net.archive);
        const F = net.fin?.snapshot?.F;
        const candidates: Upstream[] = [];
        // explicit hash selectors use the verified floor (earliest)
        // comparison — not the numeric route gate — since the hash pins
        // the exact block and bad-span/unknown-evidence vetoes don't apply
        const earliest = net.wms!.state()[cap].earliest;
        const retentionOk = v.selector!.kind === 'hash'
            ? (earliest === undefined || height >= earliest)
            : net.wms!.route(cap, height, F!) === 'primary';
        if (dual && net.anchored && !net.primary!.quarantined && !net.primary!.coolingDown &&
            F !== undefined && retentionOk) {
            candidates.push(net.primary!);
        }
        candidates.push(dual ? net.archive! : net.auth);
        if (net.stateFallback && DURABLE_STATE.has(call.method)) candidates.push(net.stateFallback);

        let lastErr: RpcErrorShape | undefined;
        for (const up of candidates) {
            if (up === net.stateFallback && !await (net.stateFallbackCheck ??= this.verifyStateFallback(net, up))) continue;
            // Selector spellings, preferred first. On a clearly unsupported
            // selector the SAME request retries the next spelling — a first
            // caller must not eat a provider's missing EIP-1898 support, and
            // only a working spelling is learned.
            const forms = this.selectorForms(up, call.method);
            let reply: RpcReply | undefined;
            let historyRetry = false;
            for (const form of forms) {
                if (historyRetry && form !== 'number') continue;
                if (form === 'number') {
                    if (v.selector!.kind === 'hash' && (historyRetry || up !== net.auth) &&
                        !(await this.certifiedNumberSelector(net, height, hash))) continue;
                    if (up === net.stateFallback && !(await this.certifiedNumberSelector(net, height, hash, up))) continue;
                    if (DURABLE_STATE.has(call.method) &&
                        (net.generation !== gen || height > (net.fin?.snapshot?.F ?? -1))) continue;
                }
                // exact requested selector spelling — a hash-addressed call
                // forwards its hash verbatim; only non-hash selectors are
                // rewritten to the resolved canonical target
                const params = v.params.slice();
                params[v.selectorIndex ?? params.length - 1] = selectorWire(v.selector!, { height, hash }, form);
                reply = this.reuseResolvedBlock(net, up, call, params, resolvedBlock)
                    ?? await batch.enqueue(up, { method: call.method, params });
                const c0 = isRpcError(reply) ? classifyReply(reply) : undefined;
                if (c0?.kind === 'history_unavailable' && DURABLE_STATE.has(call.method)) {
                    if (form === 'number') break;
                    historyRetry = true; // per-call workaround, not a selector capability
                    continue;
                }
                const unsupported = !!c0 && (c0.kind === 'unsupported_selector' || c0.kind === 'invalid_request');
                if (!unsupported) {
                    if (!historyRetry) this.learnSelectorForm(up, call.method, form); // learn only what worked
                    break;
                }
                reply = undefined;
            }
            if (!reply) {
                lastErr = { code: ERR.UNAVAILABLE, message: 'no supported selector spelling' };
                continue;
            }
            if (!isRpcError(reply)) {
                const check = await this.validatePoint(net, call.method, reply.result, height, hash, v, gen, up === net.auth);
                if (check === 'ok') {
                    if (net.generation !== gen) {
                        return rpcError(ERR.UNAVAILABLE, 'finality changed during fill, retry');
                    }
                    if (net.metaOk) {
                        const value: StoredPoint = { result: reply.result, height, hash };
                        await this.db.pointPut(this.pointNs(net), call.method, key, value).catch(() => undefined);
                        this.metrics.cacheRequest?.(net.cfg.name, metricMethod(call.method), 'durable', 'miss');
                        this.metrics.cacheMiss?.(net.cfg.name, metricMethod(call.method));
                    }
                    return reply;
                }
                if (check === 'bad') {
                    // invalid data is negative evidence only against the
                    // provider that produced it — an authority failure must
                    // never move primary bounds
                    if (up.role === 'primary') net.wms!.noteFailedSpan(cap, height, height);
                    lastErr = { code: ERR.UNAVAILABLE, message: 'invalid upstream data' };
                    continue;
                }
                lastErr = { code: ERR.UNAVAILABLE, message: 'inconclusive upstream data' };
                continue;
            }
            const cls = classifyReply(reply)!;
            if (cls.terminal) {
                if (cls.kind === 'revert') return { error: reply.error }; // propagate real reverts verbatim
                // explicit-hash reads: a primary terminal error still falls
                // through to the archive (numeric selectors unchanged)
                if (!(v.selector!.kind === 'hash' && up.role === 'primary')) return reply;
            }
            // retention evidence comes only from the provider the watermarks
            // describe — an authority failure must never move primary bounds
            if (up.role === 'primary') net.wms!.noteError(cap, cls, height);
            lastErr = reply.error;
        }
        return rpcError(ERR.UNAVAILABLE, lastErr?.message ?? 'no complete result available');
    }

    // --------------------------------------------------- hash-addressed reads

    // Record a block reply in the bounded recent-header memory. `canonical`
    // marks authority-proven canonicality (its by-number view or an explicit
    // verification); `trusted` marks an authoritative or completeness-verified
    // tx list. Memory hints are epoch-stamped: data produced under an older
    // generation never publishes into a newer one, and weaker observations
    // never downgrade stronger ones.
    private noteHeader(net: NetState, block: unknown,
        meta: { canonical?: boolean; trusted?: boolean; gen: number }): void {
        if (net.generation !== meta.gen) return;
        const ref = parseBlockRef(block);
        if (!ref) return;
        const txs = blockTxHashes(block);
        const prev = net.memHeaders.get(ref.hash);
        const F = net.fin?.snapshot?.F;
        const canonical = meta.canonical === true || prev?.canonical === true;
        // a weaker unverified payload never overwrites verified
        // height/parent/membership evidence
        const weaker = meta.canonical !== true && meta.trusted !== true;
        const keep = weaker && prev !== undefined && (prev.canonical || prev.txsTrusted === true);
        const e: MemHeader = {
            height: keep ? prev.height : ref.height,
            hash: ref.hash,
            parentHash: keep ? prev.parentHash : ref.parentHash,
            txCount: keep ? prev.txCount : (txs ? txs.length : (prev?.txCount ?? -1)),
            txHashes: keep ? prev.txHashes : (txs ?? prev?.txHashes),
            txsTrusted: keep ? prev.txsTrusted : (txs ? meta.trusted === true : prev?.txsTrusted),
            seenAt: Date.now(),
            canonical,
            // 'finalized' requires a FRESH canonical proof at a height already
            // <= F, or a prior finalized proof at the same height — later F
            // advancement can never promote a since-reorged tip orphan into
            // finalized evidence
            finalized: (meta.canonical === true && F !== undefined && ref.height <= F)
                || (prev?.finalized === true && prev.height === ref.height),
        };
        net.memHeaders.delete(ref.hash);
        if (net.memHeaders.size >= MEM_HEADER_MAX) {
            const k = net.memHeaders.keys().next().value;
            if (k !== undefined) net.memHeaders.delete(k);
        }
        net.memHeaders.set(ref.hash, e);
        // only FINALIZED-grade evidence seeds the height->hash pointer map:
        // canonical-at-observation AND already at/below F, so a later reorg or
        // F advancement can never promote a since-orphaned tip block
        if (e.finalized) this.noteCanonPtr(net, ref.height, ref.hash);
    }

    // Explicitly hash-addressed reads: eth_getBlockByHash,
    // eth_getBlockTransactionCountByHash, hash/bare-hash eth_getBlockReceipts
    // and {blockHash}-style state calls. Resolution consults the durable
    // canonical index plus the recent-header memory — no authority
    // pre-resolution on the hot path. Verified canonical <=F resolves to the
    // durable path; everything else routes optimistically primary-first.
    private async hashPoint(net: NetState, gen: number, call: RpcCall, v: NormalizedCall,
        sel: { kind: 'hash'; hash: string; requireCanonical: boolean }, batch: Batch): Promise<RpcReply> {
        const hash = sel.hash;
        const F = net.metaOk ? net.fin?.snapshot?.F : undefined;
        const ns = this.pointNs(net);
        const mem = net.memHeaders.get(hash);
        // fast path: when the recent header already places the block above F
        // (or no snapshot exists) no valid durable row can exist — skip the
        // SQLite round trips entirely (head block->receipts workload)
        const skipDb = !net.metaOk || (mem !== undefined && (F === undefined || mem.height > F));
        const durable = skipDb ? undefined
            : await this.db.headerGet(ns, { hash }).catch(() => undefined);
        const height = durable?.height ?? mem?.height;
        // Archive logs prove canonical height only, never header or tx contents.
        let resolvedHeight = durable?.height ?? (mem?.finalized ? mem.height : undefined);
        if (resolvedHeight === undefined && net.generation === gen && F !== undefined) {
            const hint = net.logHeights.get(hash);
            if (hint !== undefined && hint <= F) resolvedHeight = hint;
        }
        let canonicalVerified = resolvedHeight !== undefined;
        if (sel.requireCanonical && !canonicalVerified) {
            // requireCanonical is never satisfied by an unverified primary:
            // resolve canonicality on the authority first. A proven orphan or
            // unknown hash keeps the authority's hash-query semantics.
            const r = await this.resolveBlockHash(net, hash);
            if (r.kind === 'orphan' || r.kind === 'unknown') {
                return this.volatileFetch(net, call, batch, { authorityOnly: true, noCache: true });
            }
            canonicalVerified = true;
            resolvedHeight ??= r.height;
        }

        if (resolvedHeight !== undefined && F !== undefined && resolvedHeight <= F && DURABLE.has(call.method)) {
            return this.durableRead(net, gen, call, v, resolvedHeight, hash, batch);
        }
        return this.hashOptimistic(net, gen, call, v, sel,
            { height: resolvedHeight ?? height, canonical: canonicalVerified }, batch);
    }

    // Optimistic primary-first hash routing. The verbatim hash selector is
    // sent to a healthy anchored primary at ANY height — no distance cutoff;
    // a KNOWN height below the capability's watermark (or inside a bad span)
    // keeps it on the authority. Replies are hash/shape-validated and fall
    // back immediately on miss/error/timeout/wrong payload; only a verified
    // canonical <=F result admits durable. Unfinalized serving takes the
    // zero-archive fast path — no extra lookup buys the answer.
    private async hashOptimistic(net: NetState, gen: number, call: RpcCall, v: NormalizedCall,
        sel: { kind: 'hash'; hash: string; requireCanonical: boolean },
        ctx: { height?: number; canonical: boolean }, batch: Batch): Promise<RpcReply> {
        const cap = CAP_FOR[call.method] ?? 'blocks';
        const F = net.fin?.snapshot?.F;
        const dual = !!(net.primary && net.archive && net.primary !== net.archive);
        const candidates: Upstream[] = [];
        // Explicit hash selectors pin the exact block — eligibility is the
        // verified floor alone (a KNOWN height below `earliest` stays on the
        // authority), never the numeric route gate / bad-span bitmap.
        const earliest = net.wms!.state()[cap].earliest;
        if (dual && net.anchored && !net.primary!.quarantined && !net.primary!.coolingDown &&
            (ctx.height === undefined || earliest === undefined || ctx.height >= earliest)) {
            candidates.push(net.primary!);
        }
        candidates.push(dual ? net.archive! : net.auth);
        if (net.stateFallback && DURABLE_STATE.has(call.method)) candidates.push(net.stateFallback);

        let lastErr: RpcErrorShape | undefined;
        let lazyDone = false;
        for (const up of candidates) {
            if (up === net.stateFallback && !await (net.stateFallbackCheck ??= this.verifyStateFallback(net, up))) continue;
            const forms = this.hashSelectorForms(up, call.method);
            let reply: RpcReply | undefined;
            let historyRetry = false;
            for (const form of forms) {
                if (historyRetry && form !== 'number') continue;
                // Downgrading {blockHash,requireCanonical} to a bare
                // hash/number drops the flag the provider would enforce —
                // only allowed once canonicality is verified.
                if (form !== 'eip1898' && sel.requireCanonical && !ctx.canonical) break;
                if (form === 'number') {
                    // known-above-F or no-snapshot lanes can never legitimize
                    // a numeric substitute — skip BEFORE buying any lookup
                    if (F === undefined || (ctx.height !== undefined && ctx.height > F)) continue;
                    // Numeric substitution is only valid for a verified
                    // canonical <=F block — never on unfinalized/orphan/
                    // unverified lanes. When durable+memory resolution had
                    // nothing (unknown hash reaching a number-only provider
                    // after its hash spellings proved unsupported), lazily
                    // resolve height + fresh canonical proof on the
                    // authority, once per request.
                    if (!lazyDone && (ctx.height === undefined || !ctx.canonical)) {
                        lazyDone = true;
                        const r = await this.resolveBlockHash(net, sel.hash);
                        if ((r.kind === 'finalized' || r.kind === 'canonical') && r.height !== undefined) {
                            ctx.height = r.height;
                            ctx.canonical = true;
                        }
                    }
                    if (ctx.height === undefined || !ctx.canonical ||
                        F === undefined || ctx.height > F) continue;
                    if (!(await this.certifiedNumberSelector(net, ctx.height, sel.hash))) continue;
                    if (up === net.stateFallback && !(await this.certifiedNumberSelector(net, ctx.height, sel.hash, up))) continue;
                    if (net.generation !== gen || ctx.height > (net.fin?.snapshot?.F ?? -1)) continue;
                }
                const params = v.params.slice();
                params[v.selectorIndex ?? 0] = this.hashWireSelector(sel, form, ctx.height);
                reply = await batch.enqueue(up, { method: call.method, params });
                const c0 = isRpcError(reply) ? classifyReply(reply) : undefined;
                if (c0?.kind === 'history_unavailable' && DURABLE_STATE.has(call.method)) {
                    if (form === 'number') break;
                    historyRetry = true; // per-call workaround, not a selector capability
                    continue;
                }
                const unsupported = !!c0 &&
                    (c0.kind === 'unsupported_selector' || c0.kind === 'invalid_request');
                if (!unsupported) {
                    if (!historyRetry) this.learnSelectorForm(up, call.method, form);
                    break;
                }
                reply = undefined;
            }
            if (!reply) {
                lastErr = { code: ERR.UNAVAILABLE, message: 'no supported selector spelling' };
                continue;
            }
            if (isRpcError(reply)) {
                const cls = classifyReply(reply)!;
                // A state revert is definitive even on a non-authority provider.
                if (cls.terminal && (up === net.auth || (cls.kind === 'revert' && DURABLE_STATE.has(call.method)))) return reply;
                if (up.role === 'primary') net.wms?.noteError(cap, cls, ctx.height);
                lastErr = reply.error;
                continue; // immediate fallback
            }
            const check = await this.checkHashReply(net, gen, call.method, sel, ctx, v, reply.result, up === net.auth);
            if (check.verdict === 'ok') {
                const h = check.canonicalHeight;
                if (DURABLE.has(call.method) && net.metaOk && net.generation === gen &&
                    h !== undefined && F !== undefined && h <= F) {
                    const key = `${v.key}@${sel.hash}`;
                    const value: StoredPoint = { result: reply.result, height: h, hash: sel.hash };
                    await this.db.pointPut(this.pointNs(net), call.method, key, value).catch(() => undefined);
                }
                return reply;
            }
            if (check.verdict === 'miss') {
                // the authority's miss is the authoritative absence verdict
                if (up === net.auth) return reply;
                if (up.role === 'primary' && ctx.height !== undefined && F !== undefined && ctx.height <= F) {
                    net.wms?.noteFailedSpan(cap, ctx.height, ctx.height);
                }
                lastErr = { code: ERR.UNAVAILABLE, message: 'block unavailable' };
                continue;
            }
            if (check.verdict === 'bad') {
                if (up.role === 'primary') {
                    const hn = check.height ?? ctx.height;
                    if (hn !== undefined) net.wms?.noteFailedSpan(cap, hn, hn);
                }
                lastErr = { code: ERR.UNAVAILABLE, message: 'invalid upstream data' };
                continue;
            }
            // inconclusive: an unverifiable primary answer is never used.
            // Receipts fail closed on every upstream (an unverified array
            // must never leak); other methods keep the authority's reply
            // as the best-available passthrough.
            if (up.role !== 'primary' && call.method !== 'eth_getBlockReceipts') return reply;
            lastErr = { code: ERR.UNAVAILABLE, message: 'inconclusive upstream data' };
        }
        return rpcError(ERR.UNAVAILABLE, lastErr?.message ?? 'no upstream could serve the block');
    }

    // Selector spellings for a hash-addressed call on the volatile lane.
    // Hash-only methods pin the bare hash; everything else descends
    // eip1898 -> hash -> number (learned form first, same learning rule as
    // the durable path).
    private hashSelectorForms(up: Upstream, method: string): SelectorForm[] {
        if (method === 'eth_getBlockByHash' || method === 'eth_getBlockTransactionCountByHash') {
            return ['hash'];
        }
        const order: SelectorForm[] = ['eip1898', 'hash'];
        const learned = method === 'eth_getBlockReceipts'
            ? (up.receiptsForm ?? 'eip1898')
            : (this.stateForms.get(up) ?? 'eip1898');
        // 'number' always last on the optimistic lane (unlike the durable
        // path's learned-first rule): its lazy resolution may buy an
        // authority lookup, so compatible hash forms must be tried first
        return [...(learned !== 'number' && order.includes(learned) ? [learned] : []),
                ...order.filter(f => f !== learned), 'number'];
    }

    private hashWireSelector(sel: { hash: string; requireCanonical: boolean },
        form: SelectorForm, height?: number): unknown {
        if (form === 'number') return '0x' + (height ?? 0).toString(16);
        if (form === 'hash') return sel.hash;
        const w: Record<string, unknown> = { blockHash: sel.hash };
        if (sel.requireCanonical) w.requireCanonical = true;
        return w;
    }

    // Validate one candidate's reply on the optimistic hash lane.
    // 'ok' serves; canonicalHeight is set only when the result is proven
    // canonical at a durable-eligible height (durable index, finalized
    // memory entry, or a fresh authority by-number verification — the same
    // call that supplies authoritative tx membership). 'miss' is an
    // authoritative-absence candidate (null); 'bad' is invalid data;
    // 'inconclusive' means the answer cannot be verified right now.
    private async checkHashReply(net: NetState, gen: number, method: string,
        sel: { hash: string; requireCanonical: boolean },
        ctx: { height?: number; canonical: boolean }, v: NormalizedCall,
        result: unknown, fromAuthority: boolean):
        Promise<{ verdict: 'ok' | 'miss' | 'bad' | 'inconclusive'; canonicalHeight?: number; height?: number }> {
        const F = net.fin?.snapshot?.F;

        if (BLOCK_METHODS.has(method)) {
            if (result === null) return { verdict: 'miss' };
            const ref = parseBlockRef(result);
            if (!ref || ref.hash !== sel.hash) return { verdict: 'bad' };
            if (ctx.height !== undefined && ref.height !== ctx.height) return { verdict: 'bad' };
            const txs = blockTxList(result);
            if (!txs) return { verdict: 'bad' };
            const wantFull = v.params[1] === true;
            if (wantFull) {
                if (!txs.every(t => t && typeof t === 'object' &&
                    typeof (t as Record<string, unknown>).hash === 'string')) return { verdict: 'bad' };
            } else if (!txs.every(t => typeof t === 'string')) return { verdict: 'bad' };
            // observed header feeds the memory — canonical flag arrives via
            // the verification step below (never from the served payload)
            this.noteHeader(net, result, { gen });
            // canonical proof is only needed when the block could admit
            // durable — an above-F read takes the zero-archive fast path
            let canon = (ctx.canonical || net.memHeaders.get(sel.hash)?.finalized === true) &&
                F !== undefined && ref.height <= F;
            if (!canon && net.metaOk && F !== undefined && ref.height <= F) {
                // only a possibly-durable height buys the verification call;
                // it doubles as the authoritative membership source
                canon = (await this.canonicalHashAt(net, ref.height)) === sel.hash;
            }
            if (!canon) return { verdict: 'ok' }; // volatile serve — never durable
            // canonical proven: keep full-body completeness against the
            // authoritative tx list before any durable admission
            const canonTxs = await this.canonicalTxs(net, sel.hash, ref.height);
            if (!canonTxs) return { verdict: 'inconclusive' };
            if (txs.length !== canonTxs.length ||
                !txs.every((t, i) => {
                    const h0 = wantFull && t && typeof t === 'object'
                        ? (t as Record<string, unknown>).hash : t;
                    return typeof h0 === 'string' && h0.toLowerCase() === canonTxs[i];
                })) return { verdict: 'bad', height: ref.height };
            this.noteHeader(net, result, { canonical: true, trusted: true, gen });
            return { verdict: 'ok', canonicalHeight: ref.height };
        }

        if (method === 'eth_getBlockTransactionCountByHash') {
            if (result === null) return { verdict: 'miss' };
            const q = parseQuantityToNumber(result);
            if (q === undefined) return { verdict: 'bad' };
            const tc = net.memHeaders.get(sel.hash)?.txCount;
            if (tc !== undefined && tc >= 0 && q !== tc) return { verdict: 'bad' };
            return { verdict: 'ok' };
        }

        if (method === 'eth_getBlockReceipts') {
            if (result === null) return { verdict: 'miss' };
            if (!Array.isArray(result)) return { verdict: 'bad' };
            let ev = await this.receiptsEvidence(net, gen, sel.hash, ctx);
            if (!ev) return { verdict: 'inconclusive' };
            let verdict = this.checkReceiptsArray(result, sel.hash, ev);
            if (!ev.trusted && verdict !== 'ok') {
                // an untrusted near-head hint may approve but never condemn:
                // a primary mismatch falls straight through to the archive;
                // only the authority's own reply justifies buying real
                // evidence and re-checking
                if (!fromAuthority) return { verdict: 'inconclusive', height: ev.height };
                const ev2 = await this.receiptsEvidence(net, gen, sel.hash, ctx, true);
                if (ev2) { verdict = this.checkReceiptsArray(result, sel.hash, ev2); ev = ev2; }
            }
            if (verdict !== 'ok') return { verdict, height: ev.height };
            return { verdict: 'ok', canonicalHeight: ev.durableCanon ? ev.height : undefined };
        }

        // state-shaped results (DURABLE_STATE + volatile state selectors):
        // shape check only — a wrong value can't be proven; canonicality was
        // already enforced by the selector spelling / pre-verification.
        if (result === null) return { verdict: 'bad' };
        if (typeof result !== 'string' || !result.startsWith('0x')) return { verdict: 'bad' };
        const canon = ctx.canonical && ctx.height !== undefined && F !== undefined && ctx.height <= F;
        return { verdict: 'ok', canonicalHeight: canon ? ctx.height : undefined };
    }

    // Evidence used to validate a block-receipts reply on the hash lane:
    // durable canonical header + authority membership, canonical memory
    // entries, then — near-head only — a recent non-authoritative memory
    // entry (the zero-extra-RPC path), and finally an authority by-hash
    // header fetch. `durableCanon` marks evidence that also proves the block
    // canonical <=F.
    private async receiptsEvidence(net: NetState, gen: number, hash: string,
        ctx: { height?: number; canonical: boolean }, trustedOnly = false):
        Promise<{ height: number; txCount: number; txHashes?: string[]; trusted: boolean; durableCanon: boolean } | undefined> {
        const F = net.fin?.snapshot?.F;
        const durable = net.metaOk
            ? await this.db.headerGet(this.pointNs(net), { hash }).catch(() => undefined)
            : undefined;
        if (durable) {
            const txs = await this.canonicalTxs(net, hash, durable.height);
            if (txs) return { height: durable.height, txCount: txs.length, txHashes: txs, trusted: true, durableCanon: true };
            return undefined; // durable row but the authority view is unavailable now
        }
        const mem = net.memHeaders.get(hash);
        if (mem?.canonical && mem.txsTrusted && mem.txHashes && mem.height === (ctx.height ?? mem.height)) {
            let durableCanon = mem.finalized;
            if (!durableCanon && net.metaOk && F !== undefined && mem.height <= F) {
                durableCanon = (await this.canonicalHashAt(net, mem.height)) === hash;
            }
            return { height: mem.height, txCount: mem.txHashes.length, txHashes: mem.txHashes, trusted: true, durableCanon };
        }
        if (!trustedOnly && mem && mem.txCount >= 0 && (F === undefined || mem.height > F)) {
            // recent non-authoritative near-head hint: usable evidence for
            // volatile receipts — hash-bound content cannot masquerade, and
            // it is never durable/canonical proof
            return { height: mem.height, txCount: mem.txCount, txHashes: mem.txHashes, trusted: false, durableCanon: false };
        }
        const [reply] = await net.auth.sendRpc([
            { method: 'eth_getBlockByHash', params: [hash, false] },
        ], 'resolve').catch((): RpcReply[] => []);
        if (!reply || isRpcError(reply) || reply.result === null) return undefined;
        const ref = parseBlockRef(reply.result);
        if (!ref || ref.hash !== hash) return undefined;
        this.noteHeader(net, reply.result, { trusted: true, gen });
        const txs = blockTxHashes(reply.result);
        let durableCanon = false;
        if (net.metaOk && F !== undefined && ref.height <= F) {
            durableCanon = (await this.canonicalHashAt(net, ref.height)) === hash;
        }
        return { height: ref.height, txCount: txs?.length ?? -1, txHashes: txs, trusted: true, durableCanon };
    }

    // Strict receipt-list check against header evidence: array shape, every
    // receipt pinned to the requested block hash/height, unique transaction
    // hashes, exact count, and membership/index agreement with the known tx
    // set. An empty list is trusted only with positive zero-tx evidence.
    private checkReceiptsArray(result: unknown[], hash: string,
        ev: { height: number; txCount: number; txHashes?: string[] }): 'ok' | 'bad' | 'inconclusive' {
        if (ev.txCount < 0) return 'inconclusive'; // no count evidence
        if (result.length !== ev.txCount) return 'bad';
        const expect = ev.txHashes; // exact ordered expected list when known
        const seen = new Set<string>();
        for (let i = 0; i < result.length; i++) {
            const r = result[i];
            if (!r || typeof r !== 'object') return 'bad';
            const o = r as Record<string, unknown>;
            const th = typeof o.transactionHash === 'string' ? o.transactionHash.toLowerCase() : '';
            if (th.length !== 66) return 'bad';
            if (expect) {
                // ordered membership + index — mirrors validatePoint
                if (expect[i] !== th) return 'bad';
                if (parseQuantityToNumber(o.transactionIndex) !== i) return 'bad';
            }
            // uniqueness is unconditional — the expected tx list itself is
            // not guaranteed unique
            if (seen.has(th)) return 'bad';
            seen.add(th);
            if (typeof o.blockHash !== 'string' || o.blockHash.toLowerCase() !== hash) return 'bad';
            if (parseQuantityToNumber(o.blockNumber) !== ev.height) return 'bad';
        }
        return 'ok';
    }

    // Selector spellings to try for a resolved canonical target, preferred
    // form first and the rest in canonical order (eip1898 -> hash -> number).
    // The learned form comes first; on a clearly unsupported reply the SAME
    // request descends the chain, and only a working spelling is learned.
    private selectorForms(up: Upstream, method: string): SelectorForm[] {
        if (BLOCK_METHODS.has(method)) {
            // hash-only methods pin the bare hash; by-number takes a quantity
            return [method === 'eth_getBlockByNumber' ? 'number' : 'hash'];
        }
        if (method === 'eth_getBlockReceipts' || DURABLE_STATE.has(method)) {
            const learned = method === 'eth_getBlockReceipts'
                ? (up.receiptsForm ?? 'eip1898')
                : (this.stateForms.get(up) ?? 'eip1898');
            const order: SelectorForm[] = ['eip1898', 'hash', 'number'];
            return [learned, ...order.filter(f => f !== learned)];
        }
        return ['eip1898'];
    }

    // Learn ONLY the spelling that produced a non-unsupported reply — never
    // advance past a failure (a permanently remembered fallback is fine;
    // a permanently remembered WRONG form is not).
    private learnSelectorForm(up: Upstream, method: string, form: SelectorForm): void {
        if (method === 'eth_getBlockReceipts') {
            up.receiptsForm = form;
            return;
        }
        if (DURABLE_STATE.has(method)) {
            this.stateForms.set(up, form);
            up.supportsEip1898 = form === 'eip1898';
        }
    }
    // A hash selector may only be sent as a bare number when the authority
    // FRESHLY confirms that height still maps to that hash — a cached pointer
    // could pin a pre-reorg mapping and silently serve a different block.
    private async certifiedNumberSelector(net: NetState, height: number, hash: string, up = net.auth): Promise<boolean> {
        const gen = net.generation;
        const [r] = await up.sendRpc([
            { method: 'eth_getBlockByNumber', params: ['0x' + height.toString(16), false] },
        ], 'resolve').catch((): RpcReply[] => []);
        const ref = r && !isRpcError(r) ? parseBlockRef(r.result) : undefined;
        if (up === net.auth && r && !isRpcError(r)) this.noteHeader(net, r.result, { canonical: true, trusted: true, gen });
        return !!ref && ref.height === height && ref.hash === hash;
    }

    // ------------------------------------------- canonical header resolution

    // Canonical height->hash pointer memory: filled only by finalized-grade
    // evidence (see noteHeader) — never durable itself, and fenced by
    // canonAtGen so a rolled reorg epoch can never inherit pre-reorg pointers.
    private canonPtr(net: NetState, height: number): string | undefined {
        if (net.canonAtGen !== net.generation) {
            net.canonAt.clear();
            net.canonAtGen = net.generation;
        }
        const h = net.canonAt.get(height);
        if (h === undefined) return undefined;
        net.canonAt.delete(height); net.canonAt.set(height, h); // LRU refresh
        return h;
    }

    private noteCanonPtr(net: NetState, height: number, hash: string): void {
        if (net.canonAtGen !== net.generation) {
            net.canonAt.clear();
            net.canonAtGen = net.generation;
        }
        net.canonAt.delete(height);
        if (net.canonAt.size >= CANON_PTR_MAX) {
            const k = net.canonAt.keys().next().value;
            if (k !== undefined) net.canonAt.delete(k);
        }
        net.canonAt.set(height, hash);
    }

    // Local-only canonical pointer for log-row checking: the in-memory
    // finalized-grade pointer map plus the durable canonical_headers index —
    // NEVER an upstream call. A miss is the caller's to batch through
    // canonicalHashesAt (primary strict checking) or to trust (authority-
    // served rows need no pointer).
    private async cachedCanonicalHashAt(net: NetState, height: number): Promise<string | undefined> {
        const ptr = this.canonPtr(net, height);
        if (ptr !== undefined) return ptr;
        // generation sampled before the durable read: a mid-flight flip means
        // the row belongs to a revoked namespace — still answer the caller,
        // but never let it publish into the new epoch's pointer map
        const gen0 = net.generation;
        const h = net.metaOk
            ? await this.db.headerGet(this.pointNs(net), { height }).catch(() => undefined)
            : undefined;
        if (h && h.height === height) {
            if (net.generation === gen0) this.noteCanonPtr(net, height, h.hash);
            return h.hash;
        }
        return undefined;
    }

    private async canonicalHashAt(net: NetState, height: number,
        out?: { block?: unknown }): Promise<string | undefined> {
        const ptr = this.canonPtr(net, height);
        if (ptr !== undefined) return ptr;
        const gen0 = net.generation;
        const ns = this.pointNs(net);
        const F = net.fin?.snapshot?.F;
        const h = net.metaOk ? await this.db.headerGet(ns, { height }).catch(() => undefined) : undefined;
        if (h && h.height === height) {
            if (net.generation === gen0) this.noteCanonPtr(net, height, h.hash);
            return h.hash;
        }
        const [reply] = await net.auth.sendRpc([
            { method: 'eth_getBlockByNumber', params: ['0x' + height.toString(16), false] },
        ], 'resolve').catch((): RpcReply[] => []);
        if (!reply || isRpcError(reply) || reply.result === null) return undefined;
        const blk = parseBlockRef(reply.result);
        if (!blk || blk.height !== height) return undefined;
        // the authority's own by-number reply carries the canonical tx list —
        // stash it so a later block/receipt validation need not buy a second
        // authority lookup for the same block
        const txs = blockTxHashes(reply.result);
        if (txs) this.stashTxList(net, blk.height, blk.hash, txs);
        // publish only under the generation sampled above — a mid-flight reorg
        // must not write old-view evidence into the new epoch's memory
        this.noteHeader(net, reply.result, { canonical: true, trusted: true, gen: gen0 });
        // request-scoped: the same reply IS the false-form body a durable fill
        // of this exact block would otherwise re-fetch verbatim
        if (out) out.block = reply.result;
        // only FINALIZED heights may persist: an unfinalized header committed
        // now could become stale-finalized after a tip reorg
        if (net.metaOk && net.generation === gen0 && F !== undefined && height <= F) {
            await this.db.headerPut(ns, { height: blk.height, hash: blk.hash, parentHash: blk.parentHash }).catch(() => undefined);
        }
        return blk.hash;
    }

    // Grouped canonical resolution for the logs engine's finalized-primary
    // strict checking. Same per-height semantics as canonicalHashAt — the
    // local cache tiers first, then the authority's own by-number view —
    // but every distinct uncached height shares ONE sendRpc (Upstream.send
    // bounds the JSON-RPC array size and chunk concurrency itself).
    private async canonicalHashesAt(net: NetState, heights: number[]): Promise<Map<number, string>> {
        const uniq = [...new Set(heights)];
        const cached = await Promise.all(uniq.map(h => this.cachedCanonicalHashAt(net, h)));
        const out = new Map<number, string>();
        const missing: number[] = [];
        for (let i = 0; i < uniq.length; i++) {
            if (cached[i] !== undefined) out.set(uniq[i], cached[i]!);
            else missing.push(uniq[i]);
        }
        if (missing.length === 0) return out;
        // namespace/generation/finality sampled BEFORE the upstream await — a
        // reorg mid-flight must not let these replies publish into a revoked
        // epoch (the resolved pointers stay valid for the caller itself)
        const gen0 = net.generation;
        const ns = this.pointNs(net);
        const F = net.fin?.snapshot?.F;
        const replies = await net.auth.sendRpc(
            missing.map(h => ({ method: 'eth_getBlockByNumber', params: ['0x' + h.toString(16), false] })),
            'resolve',
        ).catch((): RpcReply[] => []);
        for (let i = 0; i < missing.length; i++) {
            const reply = replies[i];
            if (!reply || isRpcError(reply) || reply.result === null) continue;
            const blk = parseBlockRef(reply.result);
            if (!blk || blk.height !== missing[i]) continue;
            const txs = blockTxHashes(reply.result);
            if (txs) this.stashTxList(net, blk.height, blk.hash, txs);
            this.noteHeader(net, reply.result, { canonical: true, trusted: true, gen: gen0 });
            if (net.metaOk && net.generation === gen0 && F !== undefined && missing[i] <= F) {
                await this.db.headerPut(ns,
                    { height: blk.height, hash: blk.hash, parentHash: blk.parentHash }).catch(() => undefined);
            }
            out.set(missing[i], blk.hash);
        }
        return out;
    }

    // Request-scoped reuse: the canonical resolution for THIS request already
    // fetched the exact wire payload the authority leg would re-issue — the
    // numeric false-form eth_getBlockByNumber body. Only ever used on the
    // authority leg (a primary keeps its serving preference and evidence
    // path); the reply still runs the same validation as a fresh fetch, so
    // an invalid body degrades exactly like a fetched one — never re-looped.
    private reuseResolvedBlock(net: NetState, up: Upstream, call: RpcCall,
        params: unknown[], resolvedBlock: unknown | undefined): RpcReply | undefined {
        if (up !== net.auth || resolvedBlock === undefined) return undefined;
        if (call.method !== 'eth_getBlockByNumber' || params[1] === true) return undefined;
        return { result: resolvedBlock };
    }
    private async resolveBlockHash(net: NetState, hash: string):
        Promise<{ kind: 'finalized' | 'canonical' | 'orphan' | 'unknown'; height?: number }> {
        // metaOk=false -> the durable tier's generation is untrusted: nothing
        // may classify 'finalized' for durable-path decisions
        const F = net.metaOk ? net.fin?.snapshot?.F : undefined;
        const ns = this.pointNs(net);
        const known = net.metaOk ? await this.db.headerGet(ns, { hash }).catch(() => undefined) : undefined;
        if (known) {
            return { kind: F !== undefined && known.height <= F ? 'finalized' : 'canonical', height: known.height };
        }
        // a CANONICAL memory entry (learned from the authority's by-number
        // view or an explicit verification) already classifies the hash —
        // 'finalized' only when it was observed at/below F; a merely
        // canonical-above-F entry stays a hint (later F advancement cannot
        // promote it past a possible tip reorg)
        const mem = net.memHeaders.get(hash);
        if (mem?.canonical) {
            return { kind: mem.finalized ? 'finalized' : 'canonical', height: mem.height };
        }
        const [reply] = await net.auth.sendRpc([
            { method: 'eth_getBlockByHash', params: [hash, false] },
        ], 'resolve').catch((): RpcReply[] => []);
        if (!reply || isRpcError(reply) || reply.result === null) return { kind: 'unknown' };
        const blk = parseBlockRef(reply.result);
        if (!blk || blk.hash !== hash) return { kind: 'unknown' };
        // observed but NOT yet canonical — a by-hash hit proves existence
        // and height, never canonicality
        this.noteHeader(net, reply.result, { trusted: true, gen: net.generation });
        const canon = await this.canonicalHashAt(net, blk.height);
        if (canon !== hash) return { kind: 'orphan', height: blk.height };
        return { kind: F !== undefined && blk.height <= F ? 'finalized' : 'canonical', height: blk.height };
    }

    private async resolveSelector(net: NetState, sel: BlockSelector | undefined, F: number | undefined):
        Promise<ResolvedSelector> {
        if (!sel) return { volatile: true };
        switch (sel.kind) {
            case 'tag':
                if (sel.tag === 'earliest') {
                    const h = net.cfg.genesisBlock ?? 0;
                    if (F !== undefined && h <= F) {
                        const hash = await this.canonicalHashAt(net, h);
                        if (hash) return { finalized: { height: h, hash } };
                    }
                    return { volatile: true };
                }
                if (sel.tag === 'finalized') {
                    const snap = net.fin?.snapshot;
                    if (snap) return { finalized: { height: snap.F, hash: snap.hash } };
                    return { volatile: true };
                }
                return { volatile: true }; // latest/pending/safe
            case 'height': {
                if (F !== undefined && sel.height <= F) {
                    const out: { block?: unknown } = {};
                    const hash = await this.canonicalHashAt(net, sel.height, out);
                    if (hash) return { finalized: { height: sel.height, hash }, resolvedBlock: out.block };
                    return { volatile: true, authorityOnly: true };
                }
                return { volatile: true };
            }
            case 'hash': {
                // callPoint diverts hash selectors to hashPoint before
                // resolution — this branch only runs if that ordering ever
                // changes; conservative authority semantics stay the default
                const r = await this.resolveBlockHash(net, sel.hash);
                if (r.kind === 'finalized' && r.height !== undefined) {
                    return { finalized: { height: r.height, hash: sel.hash } };
                }
                // canonical-above-F, orphan, unknown: authority hash semantics
                return { volatile: true, authorityOnly: true };
            }
        }
    }

    // ---------------------------------------------------- volatile + forward

    private volatileGet(net: NetState, method: string, key: string, work: () => Promise<RpcReply>, ttlMs?: number): Promise<RpcReply> {
        // volatile entries are scoped per network identity+generation so two
        // nets in one service — or the same net after a reorg epoch — can
        // never read each other's heads/state
        const scoped = `v|${net.cfg.name}:c${net.identity?.chainId ?? 0}:g${net.generation}|${key}`;
        const mm = metricMethod(method);
        const hit = this.volatileCache.get(scoped);
        if (hit !== undefined) {
            this.metrics.cacheRequest?.(net.cfg.name, mm, 'volatile', 'hit');
            this.metrics.cacheHit?.(net.cfg.name, mm);
            this.metrics.latency?.(net.cfg.name, mm, 'cache', 0);
            return Promise.resolve(hit as RpcReply);
        }
        this.metrics.cacheRequest?.(net.cfg.name, mm, 'volatile', 'miss');
        this.metrics.cacheMiss?.(net.cfg.name, mm);
        return this.singleflight(net, `v:${scoped}`, async () => {
            const r = await work();
            if (!isRpcError(r)) this.volatileCache.set(scoped, r, ttlMs);
            return r;
        });
    }

    private async volatileFetch(net: NetState, call: RpcCall, batch: Batch,
        opts: { authorityOnly?: boolean; noCache?: boolean }): Promise<RpcReply> {
        const key = `vf|${call.method}|${stableStringify(call.params ?? [])}`;
        const work = async (): Promise<RpcReply> => {
            const candidates: Upstream[] = [];
            if (opts.authorityOnly) {
                candidates.push(net.auth);
            } else {
                const usablePrimary = net.primary && !net.primary.quarantined && !net.primary.coolingDown;
                // verified (anchored) duals and sole-primary nets prefer the primary
                const preferPrimary = usablePrimary && (!net.archive || net.anchored);
                if (preferPrimary) candidates.push(net.primary!);
                if (net.archive && net.archive !== net.primary) candidates.push(net.archive);
                if (usablePrimary && !preferPrimary) candidates.push(net.primary!);
                if (!candidates.length) candidates.push(net.auth);
            }
            let last: RpcReply = rpcError(ERR.UNAVAILABLE, 'no upstream');
            for (const up of candidates) {
                const r = await batch.enqueue(up, call);
                if (!isRpcError(r)) {
                    // every observed block feeds the recent-header memory;
                    // only the authority's by-number view is canonical evidence
                    if (BLOCK_METHODS.has(call.method) && r.result !== null) {
                        this.noteHeader(net, r.result, {
                            canonical: up === net.auth && call.method === 'eth_getBlockByNumber',
                            trusted: up === net.auth,
                            gen: net.generation,
                        });
                    }
                    return r;
                }
                const cls = classifyReply(r)!;
                if (cls.terminal) return r;
                this.metrics.fallback?.(net.cfg.name, metricMethod(call.method), cls.kind);
                last = r;
            }
            return last;
        };
        if (opts.noCache) return work();
        return this.volatileGet(net, call.method, key, work);
    }

    private singleflight(net: NetState, key: string, work: () => Promise<RpcReply>): Promise<RpcReply> {
        const existing = this.inflight.get(key);
        if (existing) {
            this.metrics.incCoalesced?.(net.cfg.name);
            return existing;
        }
        const p = work().finally(() => this.inflight.delete(key));
        this.inflight.set(key, p);
        return p;
    }

    // --------------------------------------------------------------- tx path

    private async txLookup(net: NetState, gen: number, call: RpcCall, v: NormalizedCall, batch: Batch): Promise<RpcReply> {
        const ns = this.pointNs(net);
        // durable read: the row is keyed by requested tx hash and carries the
        // admitted canonical pointer — re-verify it is still finalized-canonical
        // under the live view before serving (never trust the stored height)
        if (net.metaOk) {
            const stored = await this.db.pointGet(ns, call.method, v.key).catch(() => undefined);
            if (isStoredPoint(stored) && net.generation === gen) {
                const canon = await this.resolveBlockHash(net, stored.hash);
                // generation re-checked after the async canonical resolve: a
                // reorg mid-flight fences the stored row out of this epoch
                if (canon.kind === 'finalized' && net.generation === gen) {
                    this.metrics.cacheRequest?.(net.cfg.name, metricMethod(call.method), 'durable', 'hit');
                    this.metrics.cacheHit?.(net.cfg.name, metricMethod(call.method));
                    this.metrics.latency?.(net.cfg.name, metricMethod(call.method), 'cache', 0);
                    return rpcResult(stored.result);
                }
            }
        }
        // tx bodies — receipt fields, logs, input — cannot be proven complete
        // by membership alone, and the lookup arrives without a usable
        // height: an anchored, healthy primary may act as LOCATOR only while
        // the capability has positive retention evidence — its answer must be
        // derived-and-verified against the canonical view BEFORE use
        // (validateTxResult) and the resolved height must still be
        // primary-eligible for the capability; anything unverifiable or
        // invalid defers to the authority. A sole configured upstream IS the
        // authority.
        const dual = !!(net.primary && net.archive && net.primary !== net.archive);
        const cap = CAP_FOR[call.method] ?? 'blocks';
        const candidates: Upstream[] = [];
        if (dual && net.anchored && !net.primary!.quarantined && !net.primary!.coolingDown &&
            net.wms!.state()[cap].earliest !== undefined) {
            candidates.push(net.primary!);
        }
        candidates.push(dual ? net.archive! : net.auth);

        const F = net.fin?.snapshot?.F;
        let nullReply: RpcReply | undefined;
        let primaryNulled = false;
        for (const up of candidates) {
            const r = await batch.enqueue(up, { method: call.method, params: v.params });
            if (isRpcError(r)) {
                const cls = classifyReply(r)!;
                if (cls.terminal) return r;
                // no resolved height exists yet — only height-free evidence
                // (a Reth "earliest available" hint) can move bounds here
                if (up.role === 'primary') net.wms?.noteError(cap, cls);
                continue;
            }
            // a primary null is NEVER the verdict: silent pruning + archive
            // failure must not become a false "tx not found" — only an
            // authoritative null stands; the primary's still records evidence
            if (r.result === null) {
                if (up.role === 'primary') primaryNulled = true;
                else nullReply ??= r;
                continue;
            }
            const verdict = await this.validateTxResult(net, call.method, v.txHash!, r.result);
            if (verdict === 'ok') {
                const res = r.result as Record<string, unknown>;
                const bh = typeof res.blockHash === 'string' ? res.blockHash.toLowerCase() : '';
                const height = parseQuantityToNumber(res.blockNumber);
                if (up.role === 'primary' &&
                    !(F !== undefined && height !== undefined &&
                      net.wms!.route(cap, height, F) === 'primary')) {
                    // the resolved height is below this capability's proven
                    // retention — the primary acted as locator only; the
                    // authority must serve the body
                    continue;
                }
                if (primaryNulled && up.role !== 'primary' && height !== undefined) {
                    // primary silently lacked a tx the authority serves —
                    // silent-prune evidence at the resolved height
                    net.wms?.noteFailedSpan(cap, height, height);
                }
                if (F !== undefined && height !== undefined && height <= F && bh &&
                    net.generation === gen && net.metaOk) {
                    const value: StoredPoint = { result: r.result, height, hash: bh };
                    await this.db.pointPut(ns, call.method, v.key, value).catch(() => undefined);
                }
                return r;
            }
            if (verdict === 'pending') return r; // serve, never durable
            if (verdict === 'inconclusive') {
                // an unverifiable primary answer is never used — the authority
                // may still resolve it; the authority's own unverifiable
                // answer remains the best passthrough available
                if (up.role === 'primary') continue;
                return r;
            }
            // 'bad': invalid upstream data — negative evidence on primary only
            if (up.role === 'primary') {
                const bn = parseQuantityToNumber((r.result as Record<string, unknown>).blockNumber);
                if (bn !== undefined) net.wms?.noteFailedSpan(cap, bn, bn);
            }
        }
        return nullReply ?? rpcError(ERR.UNAVAILABLE, 'no upstream could serve the lookup');
    }

    // 'ok': canonical finalized and membership-verified — serve and admit.
    // 'pending': genuinely pending or canonical-unfinalized — serve, never
    // admit. 'inconclusive': cannot be verified at all (orphan/unknown block
    // hash, unreachable canonical view) — a primary answer is then unusable,
    // the authority's remains the best passthrough. 'bad': invalid data.
    private async validateTxResult(net: NetState, method: string, txHash: string, result: unknown):
        Promise<'ok' | 'pending' | 'inconclusive' | 'bad'> {
        if (!result || typeof result !== 'object') return 'bad';
        const o = result as Record<string, unknown>;
        // the tx's own hash field differs per method: receipts carry
        // transactionHash, transaction objects carry hash
        const hashField = method === 'eth_getTransactionByHash' ? 'hash' : 'transactionHash';
        const hv = o[hashField];
        const th = typeof hv === 'string' ? hv.toLowerCase() : undefined;
        const bh = typeof o.blockHash === 'string' ? o.blockHash.toLowerCase() : undefined;
        const bn = parseQuantityToNumber(o.blockNumber);
        if (th !== txHash) return 'bad';
        if (!bh || bn === undefined) return 'pending';
        const canon = await this.resolveBlockHash(net, bh);
        if (canon.kind === 'finalized' || canon.kind === 'canonical') {
            const F = net.fin?.snapshot?.F;
            if (F === undefined || bn > F) return 'pending';
            // the claimed height must agree with the canonical resolution of
            // the claimed block hash
            if (canon.height !== undefined && canon.height !== bn) return 'bad';
            // membership + index check against the canonical tx list
            const txs = await this.canonicalTxs(net, bh, bn);
            if (!txs) return 'inconclusive'; // canonical view unverifiable now
            const idx = parseQuantityToNumber(o.transactionIndex);
            if (idx === undefined || txs[idx] !== txHash) return 'bad';
            return 'ok';
        }
        return 'inconclusive'; // orphan/unknown: cannot verify — never durable
    }
    private stashTxList(net: NetState, height: number, hash: string, txs: string[]): void {
        if (net.txLists.size >= TXLIST_CACHE_MAX) {
            const k = net.txLists.keys().next().value;
            if (k !== undefined) net.txLists.delete(k);
        }
        net.txLists.set(hash, { height, hash, txs });
    }


    private async canonicalTxs(net: NetState, hash: string, height: number): Promise<string[] | undefined> {
        const cached = net.txLists.get(hash);
        if (cached && cached.height === height) { net.txLists.delete(hash); net.txLists.set(hash, cached); return cached.txs; }
        // a canonical memory entry whose tx list was authority-sourced or
        // completeness-verified is a trusted canonical tx list — NON-
        // canonical/untrusted memory entries (e.g. primary by-hash/by-number
        // observations) can never masquerade here
        const mem = net.memHeaders.get(hash);
        if (mem?.canonical && mem.txsTrusted === true && mem.txHashes && mem.height === height) {
            net.memHeaders.delete(hash); net.memHeaders.set(hash, mem); // LRU refresh
            return mem.txHashes;
        }
        // namespace/generation sampled BEFORE the upstream await — a reorg
        // mid-flight must not let this reply publish under a newer epoch
        const gen0 = net.generation;
        const ns0 = this.pointNs(net);
        // authoritative by-number fetch: one call re-verifies canonicality at
        // the resolved height AND yields the membership list — no duplicate
        // by-hash lookup
        const [reply] = await net.auth.sendRpc([
            { method: 'eth_getBlockByNumber', params: ['0x' + height.toString(16), false] },
        ], 'resolve').catch((): RpcReply[] => []);
        if (!reply || isRpcError(reply)) return undefined;
        const blk = parseBlockRef(reply.result);
        if (!blk || blk.height !== height || blk.hash !== hash) return undefined;
        const txs = blockTxHashes(reply.result);
        if (!txs) return undefined;
        this.stashTxList(net, height, hash, txs);
        this.noteHeader(net, reply.result, { canonical: true, trusted: true, gen: gen0 });
        // the authority block reply already proved this header — persist it
        // (same gate as the BLOCK_METHODS validate path)
        const F = net.fin?.snapshot?.F;
        if (net.metaOk && net.generation === gen0 && F !== undefined && height <= F) {
            await this.db.headerPut(ns0, { height, hash, parentHash: blk.parentHash }).catch(() => undefined);
        }
        return txs;
    }

    // -------------------------------------------------------------- validate
    private async validatePoint(net: NetState, method: string, result: unknown,
        height: number, hash: string, v: NormalizedCall, gen: number,
        fromAuthority: boolean): Promise<'ok' | 'bad' | 'inconclusive'> {
        if (DURABLE_STATE.has(method)) {
            // state results: only shape check — a wrong value can't be proven
            return typeof result === 'string' && result.startsWith('0x') ? 'ok' : 'bad';
        }
        if (BLOCK_METHODS.has(method)) {
            const ref = parseBlockRef(result);
            if (!ref || ref.height !== height || ref.hash !== hash) return 'bad';
            const wantFull = (v.params[1] === true);
            const txs = blockTxList(result);
            if (!txs) return 'bad';
            // basic element shape applies to every responder; the expensive
            // completeness cross-check against the authority's tx list only
            // applies to NON-authority payloads — an authority's own block is
            // the baseline and must not fail when its by-hash view differs
            if (wantFull) {
                if (!txs.every(t => t && typeof t === 'object' && typeof (t as Record<string, unknown>).hash === 'string')) return 'bad';
            } else if (!txs.every(t => typeof t === 'string')) return 'bad';
            if (!fromAuthority) {
                // completeness is proven against the authority's tx list for
                // the SAME block — a silently truncated/reordered body is 'bad'
                const canon = await this.canonicalTxs(net, hash, height);
                if (!canon) return 'inconclusive';
                if (txs.length !== canon.length) return 'bad';
                if (!txs.every((t, i) => {
                    const h0 = wantFull && t && typeof t === 'object'
                        ? (t as Record<string, unknown>).hash : t;
                    return typeof h0 === 'string' && h0.toLowerCase() === canon[i];
                })) return 'bad';
            }
            if (net.metaOk && net.generation === gen) {
                // publish the proven header under the generation the REQUEST
                // was sampled in — never a newer post-reorg epoch
                await this.db.headerPut(this.pointNs(net), { height, hash, parentHash: ref.parentHash }).catch(() => undefined);
            }
            // proven canonical AND (for non-authority payloads) completeness-
            // verified — a trusted memory entry for later hash-routing
            this.noteHeader(net, result, { canonical: true, trusted: true, gen });
            return 'ok';
        }
        if (method === 'eth_getBlockReceipts') {
            if (!Array.isArray(result)) return 'bad'; // null is not a receipt list
            // receipts fail CLOSED for every responder — count + ordered
            // membership against the canonical tx list, authority included
            const txs = await this.canonicalTxs(net, hash, height);
            if (!txs) return 'inconclusive';
            if (result.length !== txs.length) return 'bad';
            const seen = new Set<string>();
            for (let i = 0; i < result.length; i++) {
                const r = result[i] as Record<string, unknown>;
                const th = typeof r?.transactionHash === 'string' ? r.transactionHash.toLowerCase() : '';
                // the canonical tx list is not guaranteed unique — duplicate
                // hashes in the reply are always invalid
                if (th !== txs[i] || seen.has(th)) return 'bad';
                seen.add(th);
                if (parseQuantityToNumber(r?.transactionIndex) !== i) return 'bad';
                if (parseQuantityToNumber(r?.blockNumber) !== height) return 'bad';
                if (typeof r?.blockHash !== 'string' || r.blockHash.toLowerCase() !== hash) return 'bad';
            }
            return 'ok';
        }
        return 'ok';
    }

    // ------------------------------------------------------------ upstream io

    private async sendTo(net: NetState, up: Upstream, calls: RpcCall[], opts?: { allowReplay?: boolean }): Promise<RpcReply[]> {
        const start = Date.now();
        const res = await up.send(calls, opts);
        const secs = (Date.now() - start) / 1000;
        const src = up.role === 'archive' ? 'fallback' : 'primary'; // v1 source vocabulary
        for (let i = 0; i < calls.length; i++) {
            const ok = !isRpcError(res.replies[i]);
            this.metrics.upstreamElement?.(net.cfg.name, metricMethod(calls[i].method), up.role, ok ? 'ok' : 'error');
            this.metrics.latency?.(net.cfg.name, metricMethod(calls[i].method), src, secs);
            // retention evidence comes only from primary errors — archive
            // failures must never move the primary's watermarks
            if (!ok && up.role === 'primary') {
                const cls = classifyReply(res.replies[i]);
                if (cls) net.wms?.noteError(capForSend(calls[i].method), cls, callHeightHint(calls[i]));
            }
        }
        this.metrics.upstreamLatencySeconds?.(net.cfg.name, metricMethod(calls[0]?.method ?? 'other'), up.role, secs);
        return res.replies;
    }

    // ------------------------------------------------------------------ logs

    private logsCtx(net: NetState): LogsContext {
        const roleUp = (role: LogRole): Upstream => {
            if (role === 'archive') return net.archive ?? net.primary ?? net.auth;
            return net.primary ?? net.archive ?? net.auth;
        };
        const mkRoute = (role: LogRole): LogRoute => ({
            role,
            send: async (calls: RpcCall[]) => {
                const start = Date.now();
                const res = await roleUp(role).send(calls);
                const secs = (Date.now() - start) / 1000;
                const src = role === 'archive' ? 'fallback' : 'primary';
                res.replies.forEach((r, i) => {
                    this.metrics.upstreamElement?.(net.cfg.name, metricMethod(calls[i].method), role, isRpcError(r) ? 'error' : 'ok');
                    this.metrics.latency?.(net.cfg.name, metricMethod(calls[i].method), src, secs);
                    if (isRpcError(r) && role === 'primary') {
                        const cls = classifyReply(r);
                        if (cls) net.wms?.noteError('logs', cls, callHeightHint(calls[i]));
                    }
                });
                if (res.envelopeError) throw new Error(`upstream envelope failure: ${res.envelopeError.kind}`);
                return res.replies;
            },
        });
        return {
            network: net.cfg,
            ns: () => this.logNs(net),
            // metaOk=false means the durable tier's generation/epoch is
            // untrusted: report no finality so the engine keeps every read on
            // volatile/archive routing and never stages durable coverage
            finality: () => ({ F: net.metaOk ? (net.fin?.snapshot?.F ?? -1) : -1, generation: net.generation }),
            noteArchiveHashes: (gen, hashes) => {
                if (net.generation !== gen) return;
                for (const [height, hash] of hashes) {
                    net.logHeights.set(hash, height);
                    if (net.logHeights.size > MEM_HEADER_MAX) net.logHeights.delete(net.logHeights.keys().next().value!);
                }
            },
            // local-only canonical pointer (memory + durable index) for
            // archive-served rows; grouped authority resolution reserved for
            // finalized-primary strict checking (distinct uncached heights in
            // one bounded sendRpc)
            cachedCanonicalHashAt: (h: number) => this.cachedCanonicalHashAt(net, h),
            canonicalHashesAt: (heights: number[]) => this.canonicalHashesAt(net, heights),
            resolveTag: (tag: string) => this.resolveTag(net, tag),
            resolveBlockHash: (h: string) => this.resolveBlockHash(net, h.toLowerCase()),
            primaryFloor: () => this.primaryLogsFloor(net),
            volatileSource: () => (net.archive ? 'archive' : 'primary'),
            route: (lo, hi, exclude) => {
                // Whole-rectangle eligibility only: under verified_watermark a
                // finalized range goes primary exactly when the live health
                // gate + watermark marks it fully retained (lo at/above the
                // floor incl. safety margin, no known-bad span overlap,
                // canary gate open, primary usable). archive_only keeps
                // every read on the authority; historical ranges below the
                // floor must never hit primary.
                const eligible: LogRole = this.logsPrimaryEligible(net, lo, hi) ? 'primary' : 'archive';
                if (exclude !== eligible) return mkRoute(eligible);
                const alt: LogRole = eligible === 'primary' ? 'archive' : 'primary';
                // the alternate 'primary' is offered only when the SAME whole
                // rectangle is primary-eligible — never as an unsafe fallback
                if (alt === 'primary' && !this.logsPrimaryEligible(net, lo, hi)) return null;
                return mkRoute(alt);
            },
            routeVolatile: (lo, hi, exclude) => {
                const pref = this.volatileLogsRole(net, lo, hi);
                if (exclude !== pref) return mkRoute(pref);
                const alt: LogRole = pref === 'primary' ? 'archive' : 'primary';
                // symmetric rule: the alternate 'primary' must pass the same
                // near-head eligibility — an unsafe primary is never a
                // volatile fallback either. And in a sole-primary network
                // 'archive' would alias the same physical upstream — the
                // exclusion is honored by offering nothing instead.
                if (alt === 'primary' && this.volatileLogsRole(net, lo, hi) !== 'primary') return null;
                if (alt === 'archive' && !net.archive) return null;
                return mkRoute(alt);
            },
            send: async (source, calls) => mkRoute(source).send(calls),
            logger: this.logger,
        };
    }

    // Preferred volatile log route. The archive is the authority baseline; an
    // anchored, healthy primary may lead only when the bounds demonstrably
    // sit inside the recent retained anchored suffix — strictly above the
    // proven finalized anchor and within its own freshly observed head — and
    // no known-bad span overlaps. Ambiguous bounds (0,0 verbatim-forward
    // handles, unresolvable tags) stay conservative on the archive; a
    // confidently near-head range prefers primary even under archive_only
    // (the mode bounds historical reads only). Volatile fills never produce
    // durable coverage, so this is a serving preference only.
    private volatileLogsRole(net: NetState, lo: number, hi: number): LogRole {
        const p = net.primary;
        const dual = !!(p && net.archive && p !== net.archive);
        if (!dual) return net.archive ? 'archive' : 'primary';
        // archive_only bounds primary reads to HISTORICAL data only — a
        // confidently near-head volatile range still prefers a healthy
        // primary; unknown bounds stay on the archive
        if (p!.quarantined || p!.coolingDown || !net.anchored) return 'archive';
        const F = net.fin?.snapshot?.F;
        if (F === undefined || lo <= F) return 'archive'; // not demonstrably near-head
        if ((p!.head ?? 0) < hi) return 'archive';        // lagging: cannot serve the range
        const headStaleMs = Math.max(60_000, 3 * (this.serverOpts.refreshIntervalMs ?? 30_000));
        if (Date.now() - net.primaryHeadAt > headStaleMs) return 'archive';
        if (net.wms?.state().logs.badSpans.some(s => s.hi >= lo && s.lo <= hi)) return 'archive';
        return 'primary';
    }

    // Live-gated primary log floor: watermark evidence only applies while
    // the primary itself is usable — a quarantined or cooling (circuit-open,
    // rate-limited) primary reports Infinity so route() and the engine's
    // commit gate never direct coverage to an upstream we must not query.
    private primaryLogsFloor(net: NetState): number {
        const p = net.primary;
        if (!p || p === net.archive || p.quarantined || p.coolingDown || !net.anchored) return Infinity;
        return net.wms?.primaryLogsFloor() ?? Infinity;
    }

    // Whole-rectangle primary eligibility for durable log reads: the shared
    // health gate (anchored, non-quarantined, non-cooling primary) plus the
    // watermark verdict for the exact [lo,hi] — floor/margin coverage and no
    // bad-span overlap. archive_only mode always reports 'archive'.
    private logsPrimaryEligible(net: NetState, lo: number, hi: number): boolean {
        const p = net.primary;
        if (!p || p === net.archive || p.quarantined || p.coolingDown || !net.anchored) return false;
        return net.wms?.routeLogs(lo, hi) === 'primary';
    }

    private async resolveTag(net: NetState, tag: string): Promise<{ height: number; hash: string }> {
        const t = tag.toLowerCase();
        if (t === 'earliest') {
            const g = net.cfg.genesisBlock ?? 0;
            const hash = await this.canonicalHashAt(net, g);
            if (!hash) throw new Error('genesis not resolvable');
            return { height: g, hash };
        }
        if (t === 'finalized') {
            const snap = net.fin?.snapshot;
            if (!snap) throw new Error('finality unknown');
            return { height: snap.F, hash: snap.hash };
        }
        if (t === 'latest' || t === 'safe' || t === 'pending') {
            const up = net.archive ?? net.primary;
            const [reply] = await up!.sendRpc([{ method: 'eth_getBlockByNumber', params: [t, false] }], 'resolve');
            if (isRpcError(reply)) throw new Error('tag unresolvable upstream');
            const ref = parseBlockRef(reply.result);
            if (!ref) throw new Error('tag unresolvable');
            // resolved on the authority — a canonical recent-header entry
            this.noteHeader(net, reply.result, { canonical: true, trusted: true, gen: net.generation });
            return { height: ref.height, hash: ref.hash };
        }
        throw new Error(`unresolvable tag '${tag}'`);
    }

    // ----------------------------------------------------------------- probes

    private async probeRound(net: NetState): Promise<void> {
        const primary = net.primary;
        const archive = net.archive;
        if (!primary || !archive || primary.quarantined) return;
        const snap = net.fin?.snapshot;
        if (!snap) return;
        const F = snap.F;
        // archive_only is a deliberate opt-out of primary log reads: log-
        // retention probes and canaries never run (other capabilities
        // unaffected); the watermark scheduler vetoes them too — this is the
        // defensive proxy-side guard.
        const noLogProbes = net.cfg.primaryLogsMode === 'archive_only';

        for (const cap of ['logs', 'blocks', 'receipts', 'state'] as Capability[]) {
            if (cap === 'logs' && noLogProbes) continue;
            for (let s = 0; s < net.wms!.probeBudgetPerRound(); s++) {
                const h = net.wms!.nextProbe(cap, F);
                if (h === undefined) break;
                const verdict = await this.probe(net, cap, h);
                if (verdict === 'inconclusive') {
                    net.wms!.noteProbeTried(cap, h); // sparse sample: advance past it
                } else {
                    net.wms!.noteProbe(cap, h, verdict === 'pass');
                }
                this.metrics.probe?.(net.cfg.name, cap, verdict);
            }
        }

        if (!noLogProbes) {
            const heights = net.wms!.canaryHeights(F);
            if (heights.length > 0) {
                const verdicts = await Promise.all(heights.map(h => this.logCanary(net, h)));
                net.wms!.noteCanaryRound(verdicts);
                for (const v of verdicts) this.metrics.probe?.(net.cfg.name, 'logs', v.verdict);
            }
        }
    }

    private async probe(net: NetState, cap: Capability, h: number): Promise<'pass' | 'fail' | 'inconclusive'> {
        // archive_only never runs log probes (probeRound also skips them —
        // this is the defensive guard)
        if (cap === 'logs' && net.cfg.primaryLogsMode === 'archive_only') return 'inconclusive';
        const primary = net.primary!;
        const archive = net.archive!;
        const hex = '0x' + h.toString(16);
        try {
            if (cap === 'blocks') {
                const [a, b] = await Promise.all([
                    primary.sendRpc([{ method: 'eth_getBlockByNumber', params: [hex, false] }], 'probe'),
                    archive.sendRpc([{ method: 'eth_getBlockByNumber', params: [hex, false] }], 'probe'),
                ]);
                const pa = a[0], pb = b[0];
                if (isRpcError(pb)) return 'inconclusive';
                if (isRpcError(pa)) {
                    const c = classifyReply(pa)!;
                    // retention-classified evidence (incl. an explicit Reth
                    // "earliest available" hint) narrows the floor directly
                    net.wms?.noteError(cap, c, h);
                    return (c.kind === 'history_unavailable' || c.kind === 'state_pruned') ? 'fail' : 'inconclusive';
                }
                const rb = parseBlockRef(pb.result);
                if (!rb || rb.height !== h) return 'inconclusive';
                // a silent null primary against a proven archive block is
                // negative evidence (silent pruning), not an empty sample
                if (pa.result === null) return 'fail';
                const ra = parseBlockRef(pa.result);
                if (!ra || ra.height !== h) return 'inconclusive';
                return ra.hash === rb.hash ? 'pass' : 'fail';
            }
            if (cap === 'logs') {
                const call = { method: 'eth_getLogs', params: [{ fromBlock: hex, toBlock: hex }] };
                const [a, b] = await Promise.all([primary.sendRpc([call], 'probe'), archive.sendRpc([call], 'probe')]);
                if (isRpcError(b[0])) return 'inconclusive';
                if (isRpcError(a[0])) {
                    const c = classifyReply(a[0])!;
                    net.wms?.noteError(cap, c, h);
                    return (c.kind === 'history_unavailable' || c.kind === 'state_pruned') ? 'fail' : 'inconclusive';
                }
                if (!Array.isArray(b[0].result)) return 'inconclusive';
                if (!Array.isArray(a[0].result)) {
                    // non-array primary (e.g. silent null) against a proven
                    // non-empty archive set is negative evidence
                    return (b[0].result as unknown[]).length > 0 ? 'fail' : 'inconclusive';
                }
                // equal non-empty results prove retention; []==[] could be
                // silent pruning on both sides, so it is not evidence
                if (canonLogs(a[0].result) !== canonLogs(b[0].result)) return 'fail';
                return (a[0].result as unknown[]).length > 0 ? 'pass' : 'inconclusive';
            }
            if (cap === 'receipts') {
                const [b] = await archive.sendRpc([{ method: 'eth_getBlockByNumber', params: [hex, false] }], 'probe');
                if (isRpcError(b)) return 'inconclusive';
                this.noteHeader(net, b.result, { canonical: true, trusted: true, gen: net.generation });
                const txs = blockTxHashes(b.result);
                if (!txs || txs.length === 0) return 'inconclusive'; // zero-tx proves nothing
                const form = primary.receiptsForm ?? 'eip1898';
                const sel = form === 'number' ? hex : form === 'hash' ? blkHash(b.result) : { blockHash: blkHash(b.result) };
                const [a] = await primary.sendRpc([{ method: 'eth_getBlockReceipts', params: [sel] }], 'probe');
                if (isRpcError(a)) {
                    const c = classifyReply(a)!;
                    if (c.kind === 'unsupported_method' || c.kind === 'unsupported_selector' || c.kind === 'invalid_request') {
                        // try alternate forms once
                        for (const alt of ['hash', 'number'] as const) {
                            if (alt === form) continue;
                            const sel2 = alt === 'number' ? hex : blkHash(b.result);
                            const [r2] = await primary.sendRpc([{ method: 'eth_getBlockReceipts', params: [sel2] }], 'probe');
                            if (!isRpcError(r2)) { primary.receiptsForm = alt; return receiptsMatch(r2.result, txs, b.result) ? 'pass' : 'fail'; }
                        }
                        net.wms!.markUnsupported('receipts');
                        return 'inconclusive';
                    }
                    net.wms?.noteError(cap, c, h);
                    return (c.kind === 'history_unavailable' || c.kind === 'state_pruned') ? 'fail' : 'inconclusive';
                }
                return receiptsMatch(a.result, txs, b.result) ? 'pass' : 'fail';
            }
            // state: compare eth_getBalance of the block's coinbase at h
            const [b] = await archive.sendRpc([{ method: 'eth_getBlockByNumber', params: [hex, false] }], 'probe');
            if (isRpcError(b)) return 'inconclusive';
            this.noteHeader(net, b.result, { canonical: true, trusted: true, gen: net.generation });
            const miner = blockMiner(b.result);
            if (!miner) return 'inconclusive';
            const call = { method: 'eth_getBalance', params: [miner, hex] };
            const [a, c] = await Promise.all([primary.sendRpc([call], 'probe'), archive.sendRpc([call], 'probe')]);
            if (isRpcError(c[0])) return 'inconclusive';
            if (isRpcError(a[0])) {
                const cls = classifyReply(a[0])!;
                net.wms?.noteError(cap, cls, h);
                return (cls.kind === 'state_pruned' || cls.kind === 'history_unavailable') ? 'fail' : 'inconclusive';
            }
            if (a[0].result === null) {
                // silent null state on primary vs a proven archive value is
                // negative evidence; an empty ('0x0') archive value is not
                return (typeof c[0].result === 'string' && c[0].result !== '0x0') ? 'fail' : 'inconclusive';
            }
            if (a[0].result === '0x0' && c[0].result === '0x0') return 'inconclusive'; // don't trust double-zero
            return a[0].result === c[0].result ? 'pass' : 'fail';
        } catch {
            return 'inconclusive';
        }
    }

    private async logCanary(net: NetState, h: number): Promise<{ height: number; verdict: 'pass' | 'fail' | 'inconclusive' }> {
        // archive_only never runs log canaries (probeRound also skips them —
        // this is the defensive guard)
        if (net.cfg.primaryLogsMode === 'archive_only') return { height: h, verdict: 'inconclusive' };
        const primary = net.primary!;
        const archive = net.archive!;
        const hex = '0x' + h.toString(16);
        try {
            // canonical block for tx-set verification
            const [b] = await archive.sendRpc([{ method: 'eth_getBlockByNumber', params: [hex, false] }], 'probe');
            if (isRpcError(b)) return { height: h, verdict: 'inconclusive' };
            this.noteHeader(net, b.result, { canonical: true, trusted: true, gen: net.generation });
            const txs = blockTxHashes(b.result);
            const bh = blkHash(b.result);
            if (!txs || !bh) return { height: h, verdict: 'inconclusive' };

            const call = { method: 'eth_getLogs', params: [{ fromBlock: hex, toBlock: hex }] };
            // unfiltered logs must match archive exactly
            const [la, lb] = await Promise.all([primary.sendRpc([call], 'probe'), archive.sendRpc([call], 'probe')]);
            if (isRpcError(lb[0])) return { height: h, verdict: 'inconclusive' };
            if (isRpcError(la[0])) {
                // a retention-classified canary failure also narrows the floor
                net.wms?.noteError('logs', classifyReply(la[0])!, h);
                return { height: h, verdict: 'fail' };
            }
            // an empty or malformed ARCHIVE result carries no evidence — a
            // malformed/null primary answer is only a contradiction once the
            // archive actually proved content at this height
            if (!Array.isArray(lb[0].result) || (lb[0].result as unknown[]).length === 0) {
                return { height: h, verdict: 'inconclusive' };
            }
            if (!Array.isArray(la[0].result)) return { height: h, verdict: 'fail' };
            if (canonLogs(la[0].result) !== canonLogs(lb[0].result)) return { height: h, verdict: 'fail' };

            // receipt tx-set check on primary (bulk if supported, else a
            // bounded per-tx sample) — a zero-tx block is not evidence
            if (txs.length === 0) return { height: h, verdict: 'inconclusive' };
            const okTx = await this.checkPrimaryTxSet(net, hex, bh, txs, b.result);
            return { height: h, verdict: okTx === undefined ? 'inconclusive' : okTx ? 'pass' : 'fail' };
        } catch {
            return { height: h, verdict: 'inconclusive' };
        }
    }

    private async checkPrimaryTxSet(net: NetState, hex: string, bh: string, txs: string[], block: unknown): Promise<boolean | undefined> {
        const primary = net.primary!;
        const form = primary.receiptsForm ?? 'eip1898';
        const sel = form === 'number' ? hex : form === 'hash' ? bh : { blockHash: bh };
        const [a] = await primary.sendRpc([{ method: 'eth_getBlockReceipts', params: [sel] }], 'probe').catch((): RpcReply[] => []);
        if (a && !isRpcError(a)) {
            // exact raw count + unique hashes + index/block match — a deduped
            // membership check would pass [a,a,b] against [a,b]
            return receiptsMatch(a.result, txs, block);
        }
        // per locked decision, only the full bulk tx-set proves completeness —
        // a per-tx sample can't establish it, so no fallback path here
        if (a && isRpcError(a)) {
            const c = classifyReply(a)!;
            if (c.kind === 'unsupported_selector' || c.kind === 'unsupported_method') {
                // learn the next spelling so a later probe can retry it
                primary.receiptsForm = form === 'eip1898' ? 'hash' : form === 'hash' ? 'number' : 'eip1898';
            }
        }
        return undefined;
    }
}

// ---------------------------------------------------------------------------

function parseBlockRef(v: unknown): { height: number; hash: string; parentHash: string } | undefined {
    if (!v || typeof v !== 'object') return undefined;
    const o = v as Record<string, unknown>;
    const height = parseQuantityToNumber(o.number);
    const hash = typeof o.hash === 'string' ? o.hash.toLowerCase() : undefined;
    const parentHash = typeof o.parentHash === 'string' ? o.parentHash.toLowerCase() : '';
    if (height === undefined || !hash || hash.length !== 66) return undefined;
    return { height, hash, parentHash };
}

function blkHash(v: unknown): string {
    if (v && typeof v === 'object' && 'hash' in v && typeof v.hash === 'string') return v.hash.toLowerCase();
    return '';
}

function blockMiner(v: unknown): string | undefined {
    if (v && typeof v === 'object' && 'miner' in v && typeof v.miner === 'string' && /^0x[0-9a-fA-F]{40}$/.test(v.miner)) {
        return v.miner.toLowerCase();
    }
    return undefined;
}

function blockTxList(v: unknown): unknown[] | undefined {
    if (v && typeof v === 'object' && 'transactions' in v && Array.isArray(v.transactions)) return v.transactions;
    return undefined;
}

function blockTxHashes(v: unknown): string[] | undefined {
    const list = blockTxList(v);
    if (!list) return undefined;
    const out: string[] = [];
    for (const t of list) {
        if (typeof t === 'string') out.push(t.toLowerCase());
        else if (t && typeof t === 'object' && 'hash' in t && typeof t.hash === 'string') out.push(t.hash.toLowerCase());
        else return undefined;
    }
    return out;
}

function receiptsMatch(result: unknown, txs: string[], block: unknown): boolean {
    if (!Array.isArray(result) || result.length !== txs.length) return false;
    const bh = blkHash(block);
    const bn = parseBlockRef(block)?.height;
    const seen = new Set<string>();
    for (const r of result) {
        if (!r || typeof r !== 'object') return false;
        const o = r as Record<string, unknown>;
        const th = typeof o.transactionHash === 'string' ? o.transactionHash.toLowerCase() : '';
        if (!txs.includes(th) || seen.has(th)) return false;
        if (typeof o.blockHash === 'string' && bh && o.blockHash.toLowerCase() !== bh) return false;
        if (bn !== undefined && parseQuantityToNumber(o.blockNumber) !== bn) return false;
        seen.add(th);
    }
    return true;
}

function canonLogs(result: unknown[]): string {
    const rows = (result as unknown[]).map(l => {
        const o = (l && typeof l === 'object' ? l : {}) as Record<string, unknown>;
        const topics = Array.isArray(o.topics) ? o.topics.map(t => String(t).toLowerCase()) : [];
        return stableStringify({
            a: typeof o.address === 'string' ? o.address.toLowerCase() : o.address,
            t: topics, d: typeof o.data === 'string' ? o.data.toLowerCase() : o.data,
            b: typeof o.blockHash === 'string' ? o.blockHash.toLowerCase() : o.blockHash,
            bn: parseQuantityToNumber(o.blockNumber),
            li: parseQuantityToNumber(o.logIndex),
            th: typeof o.transactionHash === 'string' ? o.transactionHash.toLowerCase() : o.transactionHash,
            ti: parseQuantityToNumber(o.transactionIndex),
        });
    });
    return rows.join('\n');
}

function blockHashOf(r: RpcReply | undefined): string | undefined {
    if (!r || isRpcError(r)) return undefined;
    return parseBlockRef(r.result)?.hash;
}

// height hint from a call's params for evidence attribution (logs/state)
function callHeightHint(call: RpcCall): number | undefined {
    const p = call.params?.[0];
    if (p && typeof p === 'object' && 'fromBlock' in p) {
        return parseQuantityToNumber((p as Record<string, unknown>).fromBlock);
    }
    const sel = call.params?.[call.params.length - 1];
    return parseQuantityToNumber(sel);
}

function capForSend(method: string): Capability {
    return CAP_FOR[method] ?? 'blocks';
}

function wire(id: unknown, reply: RpcReply): Record<string, unknown> {
    return { jsonrpc: '2.0', id, ...reply };
}
