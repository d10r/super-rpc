// LogsService: coverage-driven eth_getLogs engine.
//
// Read path: validate filter -> plan per bucket (widen to grid, subtract
// committed coverage and in-flight reservations, pack exact rectangles) ->
// grouped bounded JSON-RPC array fills with per-source learned limits ->
// validate + commit rows and proven coverage atomically -> merge cached and
// fetched rows, clip to the original request, apply the original filter.
//
// Volatile heights and moving/hash selectors never produce durable coverage.

import type {
    LogsContext,
    LogsHandler,
    LogRole,
    LogRoute,
    RpcCall,
    RpcReply,
    UpstreamErrorKind,
    RpcErrorShape,
} from '../rpc';
import { classifyRpcError, ERR, isRpcError, rpcError } from '../rpc';
import { Cell, Coverage, Interval, LogRow } from './model';
import {
    cellKey,
    LogConsistencyError,
    LogDataError,
    LogFilterError,
    ParsedFilter,
    Rectangle,
    SourceLimits,
    TopicAlt,
    WILDCARD,
} from './types';
import {
    checkIndexLayout,
    dedupeSortRows,
    filterCellSet,
    logMatches,
    logsSelectorKind,
    parseFilter,
    validateLogRow,
} from './filter';
import {
    bucketOf,
    bucketRange,
    chunkRectangle,
    clipInterval,
    CellPlan,
    packRectangles,
    planBucketCells,
    readKeysFor,
    rectangleToFilter,
    ReservedRegion,
} from './planner';

/** Subset of CacheDb this engine relies on. */
export interface LogsDb {
    logsRead(
        ns: string,
        k: number,
        sel?: { cells?: Cell[]; rowCells?: Cell[]; lo?: number; hi?: number },
    ): Promise<{ coverage: Coverage[]; logs: LogRow[] }>;
    logsPut(
        ns: string,
        k: number,
        coverage: Coverage[],
        logs: LogRow[],
        provenance?: 'primary' | 'archive',
    ): Promise<void>;
}

interface Logger {
    warn(msg: string): void;
}

export interface LogsServiceOptions {
    logger?: Logger;
    /** Max JSON-RPC elements per upstream array (learned down on rejection). */
    maxBatchElements?: number;
    /** Concurrent upstream arrays per source. */
    maxInflightBatches?: number;
    /** Bounded re-plan rounds to close gaps after failed/coalesced fills. */
    maxAttempts?: number;
}

const DEFAULT_LIMITS: SourceLimits = {
    maxAddresses: 1000,
    maxTopics: 1000,
    maxRange: 10_000_000,
    maxBatch: 100,
};

const MAX_SPLIT_DEPTH = 24;
const MAX_FLIGHT_ELEMENTS = 1024;

/**
 * Upper bound on requested coverage cells (addresses x topic0 set). Larger
 * valid filters bypass the coverage engine entirely: exact authoritative
 * passthrough, bounded by the upstream. Sized so Graph Node manifests with
 * ~2,000 contract addresses stay inside the engine.
 */
const MAX_REQUEST_CELLS = 4096;

/** Bounded concurrency for per-bucket planning (logsRead is real I/O). */
const BUCKET_WINDOW = 64;

/** Transient kinds get one same-source retry before the alternate route. */
const TRANSIENT: Record<string, true> = {
    rate_limited: true, timeout: true, transport: true,
    server: true, malformed: true, circuit: true, unknown: true,
};

interface FetchTask {
    /** Inclusive interval actually queried (hash tasks: [h,h]). */
    lo: number;
    hi: number;
    addresses: string[]; // ['*'] = omitted upstream
    topic0s: string[];   // ['*'] = omitted upstream
    /** Coverage cells this fetch proves; empty => never written durably. */
    cells: Cell[];
    bucket: number;
    depth: number;
    /** Above-F fetch: single authority, no durable commit. */
    volatile?: boolean;
    /** Volatile fills only: full positional topic predicate (normalized) to
     *  forward upstream; slot 0 still reflects this task's topic0s subset. */
    topics?: TopicAlt[];
    /** blockHash-pinned fetch: upstream filter derived from addresses/topic0s. */
    expectHash?: string;
    expectHeight?: number;
    /** Role the last routing decision assigned; re-resolved at send time. */
    role: LogRole;
    /** Role that already failed irreducibly; do not route back to it. */
    exclude?: LogRole;
    /** Transient same-source retry already consumed. */
    retried?: boolean;
}

interface FlightResult {
    /** Validated rows fetched by this flight (pre-clip). */
    rows: LogRow[];
    /** First upstream error reply, for verbatim propagation. */
    firstError?: RpcErrorShape;
    /** Consistency/data fault: response must fail, not degrade. */
    fatal?: string;
}

interface Flight {
    id: number;
    bucket: number;
    promise: Promise<FlightResult>;
}

/** One bucket's plan outcome: own fill flight plus flights it must await. */
interface BucketPlan {
    flight?: Flight;
    deps: Flight[];
}

/** Per-(ns,bucket) singleflight coordinator. */
class Coordinator {
    flights = new Map<number, Flight>();
    reservations: ReservedRegion[] = [];
    private nextId = 1;

    register(flight: Flight, byCell: Map<string, Interval[]>): void {
        this.flights.set(flight.id, flight);
        for (const [key, intervals] of byCell) {
            this.reservations.push({ cellKey: key, intervals, tag: flight });
        }
    }

    release(flight: Flight): void {
        this.flights.delete(flight.id);
        this.reservations = this.reservations.filter(r => r.tag !== flight);
    }

    newFlight(bucket: number): Flight {
        return {
            id: this.nextId++,
            bucket,
            promise: Promise.resolve({ rows: [] }),
        };
    }
}

class Semaphore {
    private running = 0;
    private waiters: (() => void)[] = [];
    constructor(private readonly max: number) {}
    async acquire(): Promise<void> {
        if (this.running < this.max) {
            this.running++;
            return;
        }
        // Executor form retained: ES2020 target predates Promise.withResolvers.
        await new Promise<void>(resolve => this.waiters.push(resolve));
        this.running++;
    }
    release(): void {
        this.running--;
        const next = this.waiters.shift();
        if (next) next();
    }
}

interface RequestState {
    ctx: LogsContext;
    ns: string;
    generation: number;
    width: number;
    genesis: number;
    F: number;
    /** Memoized canonical pointers per height for this request — populated
     *  solely by grouped primary resolves. */
    canonical: Map<number, Promise<string | undefined>>;
    /** Selector-resolved {height,hash} expectations (moving-tag pins):
     *  volatile rows must match them; finalized rows never inherit them. */
    pinned: Map<number, string>;
    collected: LogRow[];
    fatal?: string;
    firstError?: RpcErrorShape;
}

export class LogsService implements LogsHandler {
    private coordinators = new Map<string, Coordinator>();
    private limits = new Map<string, SourceLimits>();
    private semaphores = new Map<string, Semaphore>();
    private readonly maxInflight: number;
    private readonly maxAttempts: number;

    constructor(
        private readonly db: LogsDb,
        private readonly opts: LogsServiceOptions = {},
    ) {
        this.maxInflight = opts.maxInflightBatches ?? 8;
        this.maxAttempts = opts.maxAttempts ?? 4;
    }

    async close(): Promise<void> {
        this.coordinators.clear();
    }

    async execute(call: RpcCall, ctx: LogsContext): Promise<RpcReply> {
        try {
            return await this.executeInner(call, ctx);
        } catch (e) {
            if (e instanceof LogFilterError || e instanceof LogDataError) {
                return rpcError(e.code, e.message);
            }
            const msg = e instanceof Error ? e.message : String(e);
            this.opts.logger?.warn(`logs: internal error: ${msg}`);
            return rpcError(-32603, 'internal logs error');
        }
    }

    private async executeInner(call: RpcCall, ctx: LogsContext): Promise<RpcReply> {
        const params = call.params;
        if (!Array.isArray(params) || params.length !== 1) {
            throw new LogFilterError('eth_getLogs expects exactly one filter param');
        }
        const kind = logsSelectorKind(params[0]);
        if (kind === 'invalid') {
            throw new LogFilterError('invalid eth_getLogs filter');
        }
        if (kind === 'moving') {
            // Resolve moving selectors once under the volatile authority into a
            // pinned numeric range; unresolvable selectors forward verbatim.
            return this.executeMoving(call, params[0], ctx);
        }
        const pf = parseFilter(params[0]);
        if (pf.kind === 'blockHash') {
            return this.executeHash(call, pf, ctx);
        }
        return this.executeNumeric(pf, ctx, call);
    }

    private limitsFor(network: string, role: LogRole): SourceLimits {
        const key = `${network}|${role}`;
        let l = this.limits.get(key);
        if (!l) {
            l = {
                ...DEFAULT_LIMITS,
                maxBatch: this.opts.maxBatchElements ?? DEFAULT_LIMITS.maxBatch,
            };
            this.limits.set(key, l);
        }
        return l;
    }

    private semaphoreFor(key: string): Semaphore {
        let s = this.semaphores.get(key);
        if (!s) {
            s = new Semaphore(this.maxInflight);
            this.semaphores.set(key, s);
        }
        return s;
    }

    private async forwardVerbatim(
        call: RpcCall,
        ctx: LogsContext,
        bounds?: { lo: number; hi: number },
    ): Promise<RpcReply> {
        // Passthrough still honors the volatile routing contract —
        // routeVolatile is the verbatim-forward handle: a direct send() could
        // pick an upstream the policy forbids for unverifiable reads. Known
        // [h,h] bounds (canonical near-head blockHash) let routing apply the
        // near-head preference; unknown bounds pass (0,0). One alternate-route
        // retry on transport/envelope failure or a retryable provider error;
        // the reply is exact and never cached.
        const lo = bounds?.lo ?? 0;
        const hi = bounds?.hi ?? 0;
        let exclude: LogRole | undefined;
        for (let attempt = 0; attempt < 2; attempt++) {
            const route = ctx.routeVolatile(lo, hi, exclude);
            if (!route) break;
            let reply: RpcReply;
            try {
                const replies = await route.send([call]);
                reply = replies[0] ?? rpcError(-32603, 'empty upstream response');
            } catch {
                exclude = route.role; // dead route: try the alternate once
                continue;
            }
            if (
                attempt === 0 &&
                isRpcError(reply) &&
                TRANSIENT[classifyRpcError(reply.error).kind]
            ) {
                exclude = route.role;
                continue;
            }
            return reply;
        }
        return rpcError(-32603, 'upstream unreachable');
    }

    /**
     * Moving selectors: resolve each distinct tag once against the volatile
     * authority into a pinned numeric range ('pending' and unresolvable tags
     * forward verbatim). Resolved {height,hash} pairs seed the request's
     * per-height volatile expectations so multi-chunk volatile fetches
     * verify against the same snapshot; finalized rows never inherit the
     * hint — they verify against canonical pointers only.
     */
    private async executeMoving(
        call: RpcCall,
        filter: unknown,
        ctx: LogsContext,
    ): Promise<RpcReply> {
        const f = { ...(filter as Record<string, unknown>) };
        const pinned: { height: number; hash: string }[] = [];
        const seen = new Map<string, { height: number; hash: string }>();
        for (const field of ['fromBlock', 'toBlock'] as const) {
            const v = f[field];
            const tag = v === undefined || v === null ? 'latest' : v;
            if (typeof tag !== 'string' || /^0x[0-9a-fA-F]+$/.test(tag)) continue;
            let r = seen.get(tag);
            if (!r) {
                try {
                    r = await ctx.resolveTag(tag);
                } catch {
                    return this.forwardVerbatim(call, ctx);
                }
                seen.set(tag, r);
                pinned.push(r);
            }
            f[field] = '0x' + r.height.toString(16);
        }
        const pf = parseFilter(f);
        return this.executeNumeric(pf, ctx, call, pinned);
    }

    // ---- blockHash selector ----

    private async executeHash(call: RpcCall, pf: ParsedFilter, ctx: LogsContext): Promise<RpcReply> {
        const res = await ctx.resolveBlockHash(pf.blockHash!);
        if (res.kind !== 'finalized' || res.height === undefined) {
            // Orphan/unknown/unfinalized: preserve authority hash semantics.
            // A resolved height still narrows routing to the real [h,h] so the
            // near-head volatile preference applies to canonical-but-unfinal-
            // ized blocks instead of always landing on the (0,0) archive route.
            const bounds = res.kind === 'canonical' && res.height !== undefined
                ? { lo: res.height, hi: res.height }
                : undefined;
            return this.forwardVerbatim(call, ctx, bounds);
        }
        const height = res.height;
        const cells = this.requestCells(pf);
        if (cells.length > MAX_REQUEST_CELLS) {
            // Valid but too large to materialize safely: exact passthrough.
            return this.forwardVerbatim(call, ctx);
        }
        // Same fence as the numeric path: a rolled ns()/generation mid-flight
        // means staged rows belong to a revoked view — retry once, then fail.
        for (let attempt = 0; attempt < 2; attempt++) {
            const state = this.newState(ctx);
            if (height > state.F) {
                // resolveBlockHash may call a hash 'finalized' while the live
                // finality snapshot is untrusted (metaOk gate forces F=-1) or
                // mid-transition. No durable reads/commits — re-sample once,
                // then fall back to exact passthrough.
                if (attempt === 0) continue;
                return this.forwardVerbatim(call, ctx);
            }
            const bucket = bucketOf(height, state.width);
            const { coverage, logs } = await this.db.logsRead(state.ns, bucket, {
                cells: readKeysFor(cells),
                rowCells: cells,
                lo: height,
                hi: height,
            });
            const plans = planBucketCells({ lo: height, hi: height }, cells, coverage, []);
            const rows = [...logs];
            if (plans.some(p => p.fetch.length > 0)) {
                // Fetch missing predicates via the hash itself; commit only [h,h].
                const rects = packRectangles(bucket, plans);
                const tasks: FetchTask[] = [];
                for (const rect of rects) {
                    const route = ctx.route(height, height);
                    if (!route) return rpcError(ERR.INTERNAL, 'no eligible upstream route');
                    const limits = this.limitsFor(ctx.network.name, route.role);
                    for (const chunk of chunkRectangle(rect, limits)) {
                        tasks.push(this.hashTask(chunk, pf, height, route.role));
                        if (tasks.length > MAX_FLIGHT_ELEMENTS) {
                            return rpcError(ERR.INTERNAL, 'log fetch exceeded element budget');
                        }
                    }
                }
                const result = await this.runTasks(ctx, state, tasks);
                if (result.fatal) return rpcError(ERR.INTERNAL, result.fatal);
                if (result.firstError) {
                    return { error: result.firstError };
                }
                rows.push(...result.rows);
            }
            if (!this.stale(state)) return this.buildResponse(pf, rows, { lo: height, hi: height });
        }
        return rpcError(ERR.INTERNAL, 'log namespace changed during fill');
    }

    private hashTask(chunk: Rectangle, pf: ParsedFilter, height: number, role: LogRole): FetchTask {
        return {
            lo: height,
            hi: height,
            addresses: chunk.addresses,
            topic0s: chunk.topic0s,
            cells: chunk.cells,
            bucket: chunk.bucket,
            depth: 0,
            expectHash: pf.blockHash,
            expectHeight: height,
            role,
        };
    }

    // ---- numeric selector ----

    private requestCells(pf: ParsedFilter): Cell[] {
        const set = filterCellSet(pf);
        const cells: Cell[] = [];
        for (const a of set.addresses) {
            for (const t of set.topic0s) {
                cells.push({ address: a, topic0: t });
            }
        }
        return cells;
    }

    private newState(ctx: LogsContext): RequestState {
        const fin = ctx.finality();
        return {
            ctx,
            ns: ctx.ns(),
            generation: fin.generation,
            width: ctx.network.bucketWidth,
            genesis: ctx.network.genesisBlock,
            F: fin.F,
            canonical: new Map(),
            pinned: new Map(),
            collected: [],
        };
    }
    /** ns()/generation changed since this request's snapshot was taken. */
    private stale(state: RequestState): boolean {
        return (
            state.ctx.ns() !== state.ns ||
            state.ctx.finality().generation !== state.generation
        );
    }

    private async executeNumeric(
        pf: ParsedFilter,
        ctx: LogsContext,
        call: RpcCall,
        pinned?: { height: number; hash: string }[],
    ): Promise<RpcReply> {
        const set = filterCellSet(pf);
        if (set.addresses.length * set.topic0s.length > MAX_REQUEST_CELLS) {
            // Valid but too large to materialize safely: exact authoritative
            // passthrough bounded by the upstream; never cached or partially
            // filled.
            return this.forwardVerbatim(call, ctx);
        }
        // If the generation flips mid-request the data we staged belongs to a
        // fenced view: discard and retry once against the fresh snapshot.
        for (let g = 0; g < 2; g++) {
            const state = this.newState(ctx);
            for (const p of pinned ?? []) {
                state.pinned.set(p.height, p.hash.toLowerCase());
            }
            const reply = await this.executeNumericOnce(pf, state);
            if (!this.stale(state)) return reply;
        }
        return rpcError(ERR.INTERNAL, 'chain view changed during log fill');
    }

    private async executeNumericOnce(pf: ParsedFilter, state: RequestState): Promise<RpcReply> {
        const lo0 = Math.max(pf.fromBlock!, state.genesis);
        const hi0 = pf.toBlock!;
        if (hi0 < lo0) return { result: [] };

        const cells = this.requestCells(pf);
        const finHi = Math.min(hi0, state.F);
        const tasks: Promise<void>[] = [];

        if (finHi >= lo0) {
            tasks.push(this.fillFinalized(cells, lo0, finHi, state));
        }
        if (hi0 > state.F) {
            tasks.push(this.fillVolatile(Math.max(lo0, state.F + 1), hi0, pf, state));
        }
        await Promise.all(tasks);

        if (state.fatal) return rpcError(ERR.INTERNAL, state.fatal);
        if (state.firstError) return { error: state.firstError };
        return this.buildResponse(pf, state.collected, { lo: lo0, hi: hi0 });
    }
    /** Resolve the route for a batch covering union bounds [lo,hi]. */
    private routeFor(
        ctx: LogsContext,
        lo: number,
        hi: number,
        volatile: boolean | undefined,
        exclude?: LogRole,
    ): LogRoute | null {
        return volatile ? ctx.routeVolatile(lo, hi, exclude) : ctx.route(lo, hi, exclude);
    }

    /**
     * Finalized durable path: widen to bucket domains clamped to [genesis,F],
     * subtract coverage + reservations, pack rectangles, fill, commit.
     * Re-plans a bounded number of times to close gaps left by failed or
     * coalesced work; rows for served-but-uncommitted regions are kept in
     * memory for this response only.
     */
    private async fillFinalized(
        cells: Cell[],
        lo: number,
        hi: number,
        state: RequestState,
    ): Promise<void> {
        const k0 = bucketOf(lo, state.width);
        const k1 = bucketOf(hi, state.width);
        let lastError: RpcErrorShape | undefined;
        for (let attempt = 0; attempt < this.maxAttempts; attempt++) {
            const perBucket: BucketPlan[] = [];
            for (let w = k0; w <= k1; w += BUCKET_WINDOW) {
                perBucket.push(...await Promise.all(
                    rangeInclusive(w, Math.min(k1, w + BUCKET_WINDOW - 1))
                        .map(k => this.planBucket(k, cells, state)),
                ));
            }
            const waits = new Set<Promise<FlightResult>>();
            let pending = false;
            for (const bp of perBucket) {
                for (const dep of bp.deps) {
                    waits.add(dep.promise);
                    pending = true; // recheck coverage after coalesced fills
                }
                if (bp.flight) waits.add(bp.flight.promise);
            }
            const results = await Promise.all(waits);
            let attemptError: RpcErrorShape | undefined;
            for (const r of results) {
                state.collected.push(...r.rows);
                if (r.fatal && !state.fatal) state.fatal = r.fatal;
                attemptError ??= r.firstError;
            }
            if (state.fatal) return;
            if (!pending && !attemptError) return;
            lastError = attemptError;
            // Some promised region failed or a coalesced fill must be rechecked
            // against fresh coverage; the next attempt schedules the residual.
        }
        state.firstError =
            lastError ?? { code: -32603, message: 'logs coverage fill did not converge' };
    }

    private async planBucket(
        k: number,
        cells: Cell[],
        state: RequestState,
    ): Promise<BucketPlan> {
        const ctx = state.ctx;
        const domain = clipInterval(bucketRange(k, state.width), state.genesis, state.F);
        if (!domain) return { deps: [] };

        const coordKey = `${state.ns}|${k}`;
        let coord = this.coordinators.get(coordKey);
        if (!coord) {
            coord = new Coordinator();
            this.coordinators.set(coordKey, coord);
        }

        const { coverage, logs } = await this.db.logsRead(state.ns, k, {
            cells: readKeysFor(cells),
            rowCells: cells,
            lo: domain.lo,
            hi: domain.hi,
        });
        // Widened rows outside the request bounds are clipped by buildResponse.
        state.collected.push(...logs);

        // From here to coord.register() there are no awaits: reservations stay
        // consistent with the coverage snapshot just read.
        const plans = planBucketCells(domain, cells, coverage, coord.reservations);
        const deps = new Set<Flight>();
        const toFetch = new Map<string, Interval[]>();
        for (const p of plans) {
            for (const d of p.deps) deps.add(d.tag as Flight);
            if (p.fetch.length > 0) toFetch.set(cellKey(p.cell), p.fetch);
        }
        if (toFetch.size === 0) {
            this.releaseCoordIfIdle(coordKey, coord);
            return { deps: [...deps] };
        }

        const flight = coord.newFlight(k);
        coord.register(flight, toFetch);
        const fetchPlans: CellPlan[] = plans
            .filter(p => p.fetch.length > 0)
            .map(p => ({ cell: p.cell, promised: [], fetch: p.fetch, deps: [] }));
        flight.promise = this.runBucketFlight(state, ctx, k, flight, coordKey, fetchPlans);
        return { flight, deps: [...deps] };
    }

    private releaseCoordIfIdle(coordKey: string, coord: Coordinator): void {
        if (coord.flights.size === 0 && this.coordinators.get(coordKey) === coord) {
            this.coordinators.delete(coordKey);
        }
    }

    private async runBucketFlight(
        state: RequestState,
        ctx: LogsContext,
        k: number,
        flight: Flight,
        coordKey: string,
        fetchPlans: CellPlan[],
    ): Promise<FlightResult> {
        const coord = this.coordinators.get(coordKey);
        try {
            const rects = packRectangles(k, fetchPlans);
            const tasks: FetchTask[] = [];
            for (const rect of rects) {
                // Plan-time route is only for learned-limit chunking; the actual
                // route is re-resolved per batch at send time.
                const route = ctx.route(rect.lo, rect.hi);
                const role = route?.role ?? 'archive';
                const limits = this.limitsFor(ctx.network.name, role);
                for (const chunk of chunkRectangle(rect, limits)) {
                    tasks.push({ ...chunk, depth: 0, role });
                }
                if (tasks.length > MAX_FLIGHT_ELEMENTS) {
                    return {
                        rows: [],
                        firstError: { code: -32603, message: 'log fetch exceeded element budget' },
                    };
                }
            }
            return await this.runTasks(ctx, state, tasks);
        } finally {
            coord?.release(flight);
            if (coord) this.releaseCoordIfIdle(coordKey, coord);
        }
    }

    /**
     * Bounded upstream array transport: batch elements are partitioned by the
     * route resolved at send time (role + volatile + exclusion), chunked by the
     * learned batch cap, run under bounded concurrency; per-element errors are
     * demultiplexed and split along the dimension the provider rejected.
     */
    private async runTasks(
        ctx: LogsContext,
        state: RequestState,
        tasks: FetchTask[],
    ): Promise<FlightResult> {
        const queue = [...tasks];
        const result: FlightResult = { rows: [] };
        let elements = 0;

        const takeBatch = (head: FetchTask, maxBatch: number): FetchTask[] => {
            // Partition by send cohort: same role, volatility and exclusion —
            // so a batch only ever hits one resolved route.
            const batch: FetchTask[] = [];
            for (let i = 0; i < queue.length && batch.length < maxBatch; ) {
                const t = queue[i];
                if (
                    t.role === head.role &&
                    !!t.volatile === !!head.volatile &&
                    t.exclude === head.exclude
                ) {
                    batch.push(t);
                    queue.splice(i, 1);
                } else {
                    i++;
                }
            }
            return batch;
        };

        const worker = async (): Promise<void> => {
            while (queue.length > 0) {
                const head = queue[0];
                const sem = this.semaphoreFor(
                    `${state.ctx.network.name}|${head.volatile ? 'v' : 'f'}|${head.role}`,
                );
                const limits = this.limitsFor(state.ctx.network.name, head.role);
                const batch = takeBatch(head, Math.max(1, limits.maxBatch));
                elements += batch.length;
                if (elements > MAX_FLIGHT_ELEMENTS) {
                    result.firstError ??= {
                        code: -32603,
                        message: 'log fetch split budget exhausted',
                    };
                    return;
                }
                // Resolve at send time over the batch's union bounds: routing
                // evidence (pruning, canaries) may have changed since planning.
                const unionLo = Math.min(...batch.map(t => t.lo));
                const unionHi = Math.max(...batch.map(t => t.hi));
                const route = this.routeFor(ctx, unionLo, unionHi, head.volatile, head.exclude);
                if (!route) {
                    for (const t of batch) {
                        if (t.exclude !== undefined || t.depth + 1 >= MAX_SPLIT_DEPTH) {
                            // Failover already attempted or retries exhausted:
                            // nothing left that can serve this region.
                            result.firstError ??= {
                                code: -32603,
                                message: 'no eligible upstream route',
                            };
                        } else {
                            queue.push({ ...t, depth: t.depth + 1 });
                        }
                    }
                    continue;
                }
                const routeLimits = this.limitsFor(state.ctx.network.name, route.role);
                await sem.acquire();
                let replies: RpcReply[];
                try {
                    replies = await this.sendArray(route, batch);
                } catch {
                    // Whole-envelope failure (transport/HTTP error): not a
                    // content limit — fail over to the other eligible route
                    // once instead of storming the dead route; if the fallback
                    // also failed (exclude already set) or retries exhausted,
                    // the region is genuinely unavailable.
                    routeLimits.maxBatch = Math.max(1, Math.floor(routeLimits.maxBatch / 2));
                    for (const t of batch) {
                        if (t.exclude !== undefined || t.depth + 1 >= MAX_SPLIT_DEPTH) {
                            result.firstError ??= {
                                code: -32603,
                                message: 'upstream unavailable',
                            };
                        } else {
                            queue.push({ ...t, depth: t.depth + 1, exclude: route.role });
                        }
                    }
                    continue;
                } finally {
                    sem.release();
                }
                for (let i = 0; i < batch.length; i++) {
                    await this.handleReply(ctx, state, route, batch[i], replies[i], routeLimits, queue, result);
                }
            }
        };
        const workers = Math.min(this.maxInflight, Math.max(queue.length, 1));
        await Promise.all(Array.from({ length: workers }, () => worker()));
        return result;
    }

    /** Upstream filter for a task: blockHash form stays hash-pinned. */
    private taskFilter(t: FetchTask): Record<string, unknown> {
        const f = rectangleToFilter(t);
        if (t.topics !== undefined) {
            // Volatile fills forward the full positional topic predicate; slot 0
            // still reflects this task's (possibly chunked) topic0 subset.
            if (t.topics.length === 0) {
                delete f.topics;
            } else {
                f.topics = t.topics.map((slot, i) => {
                    if (i === 0) {
                        if (t.topic0s[0] === WILDCARD) return null;
                        return t.topic0s.length === 1 ? t.topic0s[0] : t.topic0s;
                    }
                    if (slot === null) return null;
                    return slot.length === 1 ? slot[0] : slot;
                });
            }
        }
        if (t.expectHash !== undefined) {
            delete f.fromBlock;
            delete f.toBlock;
            f.blockHash = t.expectHash;
        }
        return f;
    }

    private async sendArray(route: LogRoute, batch: FetchTask[]): Promise<RpcReply[]> {
        const calls: RpcCall[] = batch.map(t => ({
            method: 'eth_getLogs',
            params: [this.taskFilter(t)],
        }));
        const replies = await route.send(calls);
        if (!Array.isArray(replies) || replies.length !== calls.length) {
            throw new LogDataError('upstream batch reply misaligned');
        }
        return replies;
    }

    private async handleReply(
        ctx: LogsContext,
        state: RequestState,
        route: LogRoute,
        task: FetchTask,
        reply: RpcReply | undefined,
        limits: SourceLimits,
        queue: FetchTask[],
        result: FlightResult,
    ): Promise<void> {
        if (!reply) {
            result.fatal ??= 'missing upstream batch element';
            return;
        }
        if (isRpcError(reply)) {
            const cls = classifyRpcError(reply.error);
            if (cls.splittable && task.depth + 1 < MAX_SPLIT_DEPTH) {
                if (cls.kind === 'limit_batch') {
                    limits.maxBatch = Math.max(1, Math.floor(limits.maxBatch / 2));
                    queue.push({ ...task, depth: task.depth + 1 });
                    return;
                }
                const children = this.splitTask(task, cls.kind, limits);
                if (children.length > 0) {
                    for (const child of children) {
                        queue.push({ ...child, depth: task.depth + 1 });
                    }
                    return;
                }
            }
            // Deterministic caller-facing failures propagate verbatim.
            if (cls.terminal) {
                result.firstError ??= reply.error;
                return;
            }
            // Transient source failure: one same-source retry first.
            if (TRANSIENT[cls.kind] && !task.retried && task.depth + 1 < MAX_SPLIT_DEPTH) {
                queue.push({ ...task, depth: task.depth + 1, retried: true });
                return;
            }
            // Irreducible or persistent failure: one attempt on the other
            // complete route before propagating the provider error.
            if (!task.exclude && task.depth + 1 < MAX_SPLIT_DEPTH) {
                const probe: FetchTask = { ...task, depth: task.depth + 1, exclude: route.role };
                const other = this.routeFor(ctx, probe.lo, probe.hi, probe.volatile, probe.exclude);
                if (other && other.role !== route.role) {
                    probe.role = other.role;
                    queue.push(probe);
                    return;
                }
            }
            result.firstError ??= reply.error;
            return;
        }
        let rows: LogRow[];
        try {
            const raw = reply.result;
            if (!Array.isArray(raw)) {
                throw new LogDataError('eth_getLogs result is not an array');
            }
            const validated = raw.map(r =>
                validateLogRow(r, {
                    lo: task.lo,
                    hi: task.hi,
                    addresses: task.addresses,
                    topic0s: task.topic0s,
                }),
            );
            // Canonical layout + internal conflicts, checked once per child.
            rows = dedupeSortRows(validated);
            checkIndexLayout(rows);
            for (const row of rows) {
                if (task.expectHash && row.blockHash !== task.expectHash) {
                    throw new LogDataError('log blockHash does not match requested block');
                }
                if (task.expectHeight !== undefined && row.height !== task.expectHeight) {
                    throw new LogDataError('log height does not match resolved block');
                }
            }
            await this.checkChildHashes(state, route, task, rows);
        } catch (e) {
            if (e instanceof LogConsistencyError) {
                result.fatal ??= e.message;
                return;
            }
            const msg = e instanceof Error ? e.message : String(e);
            // Invalid upstream data for this child: try the other complete
            // source once before failing the region.
            if (!task.exclude && task.depth + 1 < MAX_SPLIT_DEPTH) {
                const probe: FetchTask = { ...task, depth: task.depth + 1, exclude: route.role };
                const other = this.routeFor(ctx, probe.lo, probe.hi, probe.volatile, probe.exclude);
                if (other && other.role !== route.role) {
                    probe.role = other.role;
                    queue.push(probe);
                    return;
                }
            }
            result.firstError ??= { code: -32603, message: msg };
            return;
        }
        result.rows.push(...rows);
        // Durable coverage claims exact proven completeness of the task
        // rectangle. Archive is authoritative anywhere; an honest primary may
        // publish only when the caller's verified watermark floor shows this
        // task's whole range is primary-eligible — below the floor the primary
        // may legally serve pruned/truncated data, so those rows stay
        // response-only. Volatile fills (cells === 0) never commit.
        if (task.cells.length === 0) return;
        if (route.role !== 'archive' && task.lo < ctx.primaryFloor()) return;
        if (this.stale(state)) return; // revoked epoch: old-ns commit is useless
        // Finality may have rolled back or gone untrusted mid-flight without a
        // generation flip: never write durable data the live F doesn't cover.
        if (task.hi > state.ctx.finality().F) return;
        const coverage: Coverage[] = task.cells.map(c => ({
            address: c.address,
            topic0: c.topic0,
            lo: task.lo,
            hi: task.hi,
        }));
        try {
            await this.db.logsPut(state.ns, task.bucket, coverage, rows, route.role);
        } catch (e) {
            const msg = e instanceof Error ? e.message : String(e);
            if (/E_CONFLICT|conflict/i.test(msg)) {
                // Stored rows contradict canonical data: consistency fault.
                result.fatal ??= `stored log coverage conflict: ${msg}`;
            }
            // Quota/other admission failures keep the in-memory served rows;
            // the interval simply remains uncovered for future requests.
        }
    }

    /**
     * Per-height hash agreement for one child reply: every row at a height
     * must carry one blockHash, volatile children included. Volatile rows
     * additionally check selector-pinned heights — canonical pointers never
     * apply to them. Finalized rows check the canonical pointer once per
     * distinct height: archive uses the locally cached pointer only and
     * trusts heights without one; primary fails closed, resolving every
     * memo-miss height in one grouped call.
     */
    private async checkChildHashes(
        state: RequestState,
        route: LogRoute,
        task: FetchTask,
        rows: LogRow[],
    ): Promise<void> {
        const byHeight = new Map<number, string>();
        for (const row of rows) {
            const seen = byHeight.get(row.height);
            if (seen === undefined) {
                byHeight.set(row.height, row.blockHash);
            } else if (seen !== row.blockHash) {
                throw new LogDataError(`conflicting log blockHash at height ${row.height}`);
            }
        }
        if (task.volatile) {
            for (const [h, hash] of byHeight) {
                const pin = state.pinned.get(h);
                if (pin !== undefined && pin !== hash) {
                    throw new LogDataError(`conflicting log blockHash at height ${h}`);
                }
            }
            return;
        }
        if (route.role === 'archive') {
            // Cached pointers only, once per distinct height — trusted when
            // absent; never a by-number resolve (reserved for primary below).
            for (const [h, hash] of byHeight) {
                const canon = await state.ctx.cachedCanonicalHashAt(h);
                if (canon !== undefined && canon.toLowerCase() !== hash) {
                    throw new LogDataError('log blockHash conflicts with canonical pointer');
                }
            }
            if (task.hi <= state.F && task.hi <= state.ctx.finality().F && !this.stale(state)) {
                state.ctx.noteArchiveHashes?.(state.generation, byHeight);
            }
            return;
        }
        // Primary rows prove only against a canonical pointer: resolve every
        // height the request memo lacks in one grouped call, then fail closed
        // on unresolved heights — the fallback route can still prove.
        const missing = [...byHeight.keys()].filter(h => !state.canonical.has(h));
        if (missing.length > 0) {
            const batch = state.ctx.canonicalHashesAt(missing);
            for (const h of missing) {
                // Per-height projection swallows batch rejection: un-awaited
                // heights must not orphan a rejection.
                state.canonical.set(h, batch.then(m => m.get(h), () => undefined));
            }
        }
        for (const [h, hash] of byHeight) {
            const canon = await state.canonical.get(h)!;
            if (canon === undefined) {
                throw new LogDataError('no canonical pointer for primary log data');
            }
            if (canon.toLowerCase() !== hash) {
                throw new LogDataError('log blockHash conflicts with canonical pointer');
            }
        }
    }

    /**
     * Split a rejected task along the dimension the provider complained about
     * and adapt the learned cap; returns [] when nothing can shrink further.
     */
    private splitTask(task: FetchTask, kind: UpstreamErrorKind, limits: SourceLimits): FetchTask[] {
        const half = (list: string[]): string[][] => [
            list.slice(0, Math.ceil(list.length / 2)),
            list.slice(Math.ceil(list.length / 2)),
        ];
        const canAddrs = task.addresses[0] !== WILDCARD && task.addresses.length > 1;
        const canTopics = task.topic0s[0] !== WILDCARD && task.topic0s.length > 1;
        const splitAddrs = (): FetchTask[] =>
            half(task.addresses).map(addrs => ({
                ...task,
                addresses: addrs,
                cells: addrs.flatMap(a => task.topic0s.map(t => ({ address: a, topic0: t }))),
            }));
        const splitTopics = (): FetchTask[] =>
            half(task.topic0s).map(topics => ({
                ...task,
                topic0s: topics,
                cells: task.addresses.flatMap(a => topics.map(t => ({ address: a, topic0: t }))),
            }));
        const splitRange = (): FetchTask[] => {
            if (task.lo >= task.hi || task.expectHash !== undefined) return [];
            const mid = task.lo + Math.floor((task.hi - task.lo) / 2);
            limits.maxRange = Math.min(limits.maxRange, Math.max(1, mid - task.lo + 1));
            return [{ ...task, hi: mid }, { ...task, lo: mid + 1 }];
        };
        if (kind === 'limit_addrs' && canAddrs) {
            limits.maxAddresses = Math.min(
                limits.maxAddresses,
                Math.max(1, Math.ceil(task.addresses.length / 2)),
            );
            return splitAddrs();
        }
        if (kind === 'limit_topics' && canTopics) {
            limits.maxTopics = Math.min(
                limits.maxTopics,
                Math.max(1, Math.ceil(task.topic0s.length / 2)),
            );
            return splitTopics();
        }
        // Range and result/body caps bisect height first, then the OR sets.
        const byRange = splitRange();
        if (byRange.length > 0) return byRange;
        if (canAddrs) return splitAddrs();
        if (canTopics) return splitTopics();
        return [];
    }

    /**
     * Volatile tail: single authoritative provider, never durable. Rows are
     * verified only against task expectations, selector pins, and intra-child
     * per-height hash agreement — never canonical pointers — so a mixed-fork
     * child surfaces as a data fault.
     */
    private async fillVolatile(lo: number, hi: number, pf: ParsedFilter, state: RequestState): Promise<void> {
        const ctx = state.ctx;
        const limits = this.limitsFor(ctx.network.name, ctx.volatileSource());
        // Volatile fills never commit coverage, so they may forward the FULL
        // original predicate (address set + all positional topics) — exact,
        // and bounded by the upstream rather than by local materialization.
        const addresses = pf.addresses.length > 0 ? pf.addresses : [WILDCARD];
        const slot0 = pf.topics[0];
        const topic0s = slot0 === null || slot0 === undefined ? [WILDCARD] : slot0;
        const base: FetchTask[] = chunkRectangle(
            {
                bucket: bucketOf(lo, state.width),
                lo,
                hi,
                addresses,
                topic0s,
                cells: [],
            },
            limits,
        ).map(r => ({
            ...r,
            cells: [],
            depth: 0,
            volatile: true,
            role: ctx.volatileSource(),
            topics: pf.topics.length > 0 ? pf.topics : undefined,
        }));

        const result = await this.runTasks(ctx, state, base.map(t => ({ ...t })));
        if (result.fatal) {
            state.fatal ??= result.fatal;
            return;
        }
        if (result.firstError) {
            state.firstError ??= result.firstError;
            return;
        }
        state.collected.push(...result.rows);
    }

    /** Merge, dedupe, clip to the original bounds, apply the original filter. */
    private buildResponse(
        pf: ParsedFilter,
        rows: LogRow[],
        bounds: { lo: number; hi: number },
    ): RpcReply {
        const merged = dedupeSortRows(rows);
        const out: unknown[] = [];
        for (const row of merged) {
            const topics = Array.isArray(row.value.topics)
                ? (row.value.topics as unknown[]).map(String)
                : [];
            if (
                !logMatches(
                    pf,
                    {
                        height: row.height,
                        blockHash: row.blockHash,
                        address: row.address,
                        topics,
                    },
                    bounds,
                )
            ) {
                continue;
            }
            out.push(row.value);
        }
        return { result: out };
    }
}

function rangeInclusive(a: number, b: number): number[] {
    const out: number[] = [];
    for (let i = a; i <= b; i++) out.push(i);
    return out;
}

export { LogsService as LogsCache };
