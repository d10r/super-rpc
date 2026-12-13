import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from 'prom-client';

// Client method names are attacker-controlled; bound the label set so a flood
// of unknown methods cannot explode metric cardinality. Mirrors the v1
// KNOWN_METHODS list plus the v2 selector-bearing methods.
const METRIC_METHODS = new Set([
    'eth_call', 'eth_getCode', 'eth_getStorageAt', 'eth_getBalance',
    'eth_getBlockByNumber', 'eth_getBlockByHash', 'eth_getBlockReceipts',
    'eth_getTransactionReceipt', 'eth_getTransactionByHash',
    'eth_estimateGas', 'eth_getTransactionCount',
    'eth_getBlockTransactionCountByNumber', 'eth_getBlockTransactionCountByHash',
    'eth_getLogs', 'eth_blockNumber', 'eth_chainId', 'net_version',
    'eth_gasPrice', 'eth_sendRawTransaction', 'web3_clientVersion',
]);

/** Bounded method label for metric series; unknown methods collapse to 'other'. */
export function metricMethod(method: string): string {
    return METRIC_METHODS.has(method) ? method : 'other';
}

/** Fields Storage's CacheDb.stats() may report; all optional on our side. */
export interface DbStatsSnapshot {
    fileBytes?: number;

    walBytes?: number;
    shmBytes?: number;
    totalFileBytes?: number;
    freelistPages?: number;
    pageCount?: number;
    pageSize?: number;
    tables?: Record<string, number>;
    logicalUsedBytes?: number;
    maxBytes?: number;
    lowWatermarkBytes?: number;
    evictions?: {
        buckets?: number;
        pointRows?: number;
        headerRows?: number;
        logRows?: number;
        bytes?: number;
        runs?: number;
        lastAt?: number | null;
    };
    diskFull?: { events?: number; retries?: number; lastAt?: number | null };
    pendingJobs?: number;
    namespaces?: Record<string, { buckets?: number; logs?: number; pointRows?: number; headers?: number; bytes?: number }>;
    worker?: { uptimeMs?: number };
}

/**
 * Prometheus metrics. One Registry per instance so multiple services can live
 * in the same process (tests). Legacy `rpc_*` names are preserved for the
 * existing dashboards; the routing/cache/log metrics follow docs/ARCHITECTURE.md §8.
 */
export class Metrics {
    public readonly registry: Registry;

    // --- Legacy names (kept for dashboards/recording rules) ---
    private readonly rpcRequests: Counter<string>;
    private readonly rpcErrors: Counter<string>;
    private readonly rpcLatency: Histogram<string>;
    private readonly rpcCacheHits: Counter<string>;
    private readonly rpcCacheMisses: Counter<string>;
    private readonly rpcFallback: Counter<string>;

    // --- Architecture §8 metrics ---
    private readonly cacheRequests: Counter<string>;
    private readonly logBucketLookups: Counter<string>;
    private readonly logCoverageCells: Counter<string>;
    private readonly logFetches: Counter<string>;
    private readonly upstreamElements: Counter<string>;
    private readonly upstreamLatency: Histogram<string>;
    private readonly upstreamProbes: Counter<string>;
    private readonly internalUpstreamElements: Counter<string>;
    private readonly coalesced: Counter<string>;

    private readonly retentionHeight: Gauge<string>;
    private readonly headAge: Gauge<string>;
    private readonly finalityHeight: Gauge<string>;
    private readonly finalityAge: Gauge<string>;
    private readonly quarantined: Gauge<string>;
    private readonly inflight: Gauge<string>;

    private readonly dbFileBytes: Gauge<string>;
    private readonly dbWalBytes: Gauge<string>;
    private readonly dbFreelistPages: Gauge<string>;
    private readonly dbPageCount: Gauge<string>;
    private readonly dbLogicalBytes: Gauge<string>;
    private readonly dbMaxBytes: Gauge<string>;
    private readonly dbTableRows: Gauge<string>;
    private readonly dbPendingJobs: Gauge<string>;
    private readonly dbEvicted: Gauge<string>;
    private readonly dbDiskFull: Gauge<string>;

    constructor() {
        this.registry = new Registry();
        collectDefaultMetrics({ register: this.registry });

        this.rpcRequests = new Counter({
            name: 'rpc_requests_total',
            help: 'Total number of RPC requests',
            labelNames: ['network', 'method', 'status'],
            registers: [this.registry],
        });
        this.rpcErrors = new Counter({
            name: 'rpc_errors_total',
            help: 'Total number of RPC errors',
            labelNames: ['network', 'method', 'error_type'],
            registers: [this.registry],
        });
        this.rpcLatency = new Histogram({
            name: 'rpc_latency_seconds',
            help: 'Latency of RPC requests in seconds',
            labelNames: ['network', 'method', 'source'],
            buckets: [0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10],
            registers: [this.registry],
        });
        this.rpcCacheHits = new Counter({
            name: 'rpc_cache_hits_total',
            help: 'Total number of cache hits',
            labelNames: ['network', 'method'],
            registers: [this.registry],
        });
        this.rpcCacheMisses = new Counter({
            name: 'rpc_cache_misses_total',
            help: 'Total number of cache misses',
            labelNames: ['network', 'method'],
            registers: [this.registry],
        });
        this.rpcFallback = new Counter({
            name: 'rpc_fallback_events_total',
            help: 'Total number of fallback events triggered',
            labelNames: ['network', 'method', 'reason'],
            registers: [this.registry],
        });

        this.cacheRequests = new Counter({
            name: 'rpc_cache_requests_total',
            help: 'RPC elements by serving tier and outcome (hit|partial_hit|miss|bypass|error)',
            labelNames: ['network', 'method', 'tier', 'outcome'],
            registers: [this.registry],
        });
        this.logBucketLookups = new Counter({
            name: 'rpc_log_bucket_lookups_total',
            help: 'Log bucket lookups by outcome',
            labelNames: ['network', 'outcome'],
            registers: [this.registry],
        });
        this.logCoverageCells = new Counter({
            name: 'rpc_log_coverage_cells_total',
            help: 'Log coverage cells examined/covered/reserved/filled',
            labelNames: ['network', 'outcome'],
            registers: [this.registry],
        });
        this.logFetches = new Counter({
            name: 'rpc_log_fetches_total',
            help: 'Upstream log fetches by source and reason (fill|split|oversize|validation)',
            labelNames: ['network', 'source', 'reason'],
            registers: [this.registry],
        });
        this.upstreamElements = new Counter({
            name: 'rpc_upstream_elements_total',
            help: 'Upstream JSON-RPC elements by source and outcome',
            labelNames: ['network', 'method', 'source', 'outcome'],
            registers: [this.registry],
        });
        this.upstreamLatency = new Histogram({
            name: 'rpc_upstream_latency_seconds',
            help: 'Upstream element latency in seconds',
            labelNames: ['network', 'method', 'source'],
            buckets: [0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10, 30],
            registers: [this.registry],
        });
        this.upstreamProbes = new Counter({
            name: 'rpc_upstream_probe_total',
            help: 'Background capability/retention probes by outcome',
            labelNames: ['network', 'capability', 'outcome'],
            registers: [this.registry],
        });
        this.internalUpstreamElements = new Counter({
            name: 'rpc_internal_upstream_elements_total',
            help: 'Internal (non-client) upstream JSON-RPC element-attempts by role, purpose and outcome',
            labelNames: ['network', 'role', 'purpose', 'method', 'outcome'],
            registers: [this.registry],
        });

        this.coalesced = new Counter({
            name: 'rpc_singleflight_coalesced_total',
            help: 'Requests coalesced onto an in-flight fill',
            labelNames: ['network'],
            registers: [this.registry],
        });

        this.retentionHeight = new Gauge({
            name: 'rpc_primary_retention_height',
            help: 'Observed primary retention lower bound per capability',
            labelNames: ['network', 'capability'],
            registers: [this.registry],
        });
        this.headAge = new Gauge({
            name: 'rpc_head_age_seconds',
            help: 'Age of the last observed upstream head',
            labelNames: ['network'],
            registers: [this.registry],
        });
        this.finalityHeight = new Gauge({
            name: 'rpc_finality_height',
            help: 'Current finalized/confirmed height F per network and mode',
            labelNames: ['network', 'mode'],
            registers: [this.registry],
        });
        this.finalityAge = new Gauge({
            name: 'rpc_finality_age_seconds',
            help: 'Age of the current finality snapshot',
            labelNames: ['network', 'mode'],
            registers: [this.registry],
        });
        this.quarantined = new Gauge({
            name: 'rpc_upstream_quarantined',
            help: 'Whether an upstream role is quarantined (0/1)',
            labelNames: ['network', 'role'],
            registers: [this.registry],
        });
        this.inflight = new Gauge({
            name: 'rpc_inflight_requests',
            help: 'Currently in-flight client requests',
            labelNames: ['network'],
            registers: [this.registry],
        });

        this.dbFileBytes = new Gauge({
            name: 'rpc_db_file_bytes',
            help: 'SQLite database file size in bytes',
            registers: [this.registry],
        });
        this.dbWalBytes = new Gauge({
            name: 'rpc_db_wal_bytes',
            help: 'SQLite WAL file size in bytes',
            registers: [this.registry],
        });
        this.dbFreelistPages = new Gauge({
            name: 'rpc_db_freelist_pages',
            help: 'SQLite freelist page count',
            registers: [this.registry],
        });
        this.dbPageCount = new Gauge({
            name: 'rpc_db_page_count',
            help: 'SQLite total page count',
            registers: [this.registry],
        });
        this.dbLogicalBytes = new Gauge({
            name: 'rpc_db_logical_bytes',
            help: 'Accounted payload bytes (eviction basis)',
            registers: [this.registry],
        });
        this.dbMaxBytes = new Gauge({
            name: 'rpc_db_max_bytes',
            help: 'Configured database byte budget',
            registers: [this.registry],
        });
        this.dbTableRows = new Gauge({
            name: 'rpc_db_table_rows',
            help: 'Live rows per table',
            labelNames: ['table'],
            registers: [this.registry],
        });
        this.dbPendingJobs = new Gauge({
            name: 'rpc_db_pending_jobs',
            help: 'DB worker queue depth',
            registers: [this.registry],
        });
        this.dbEvicted = new Gauge({
            name: 'rpc_db_evicted_total',
            help: 'Cumulative evictions by kind (buckets|point_rows|header_rows|log_rows|bytes|runs)',
            labelNames: ['kind'],
            registers: [this.registry],
        });
        this.dbDiskFull = new Gauge({
            name: 'rpc_db_disk_full_total',
            help: 'Cumulative SQLITE_FULL events and remediation retries (events|retries)',
            labelNames: ['kind'],
            registers: [this.registry],
        });
    }

    // --- legacy-style helpers ---
    request(network: string, method: string, status: string): void {
        this.rpcRequests.inc({ network, method, status });
    }

    error(network: string, method: string, errorType: string): void {
        this.rpcErrors.inc({ network, method, error_type: errorType });
    }

    latency(network: string, method: string, source: string, seconds: number): void {
        this.rpcLatency.observe({ network, method, source }, seconds);
    }

    cacheHit(network: string, method: string): void {
        this.rpcCacheHits.inc({ network, method });
    }

    cacheMiss(network: string, method: string): void {
        this.rpcCacheMisses.inc({ network, method });
    }

    fallback(network: string, method: string, reason: string): void {
        this.rpcFallback.inc({ network, method, reason });
    }

    // --- architecture §8 helpers ---
    cacheRequest(network: string, method: string, tier: string, outcome: string): void {
        this.cacheRequests.inc({ network, method, tier, outcome });
    }

    logBucketLookup(network: string, outcome: string): void {
        this.logBucketLookups.inc({ network, outcome });
    }

    logCoverageCell(network: string, outcome: string): void {
        this.logCoverageCells.inc({ network, outcome });
    }

    logFetch(network: string, source: string, reason: string): void {
        this.logFetches.inc({ network, source, reason });
    }

    upstreamElement(network: string, method: string, source: string, outcome: string): void {
        this.upstreamElements.inc({ network, method, source, outcome });
    }

    upstreamLatencySeconds(network: string, method: string, source: string, seconds: number): void {
        this.upstreamLatency.observe({ network, method, source }, seconds);
    }

    probe(network: string, capability: string, outcome: string): void {
        this.upstreamProbes.inc({ network, capability, outcome });
    }

    // Dedicated internal-RPC accounting: one increment per element per
    // upstream attempt actually put on the wire — a rejected batch envelope
    // counts each element as an error and reissued singles count again, so
    // totals reflect real forwarded traffic. `role` uses the v1 source
    // vocabulary: 'archive' is reported as 'fallback', 'sole' as 'primary'.
    internalUpstreamElement(network: string, role: string, purpose: string, method: string, outcome: string): void {
        this.internalUpstreamElements.inc({ network, role, purpose, method, outcome });
    }

    incCoalesced(network: string): void {
        this.coalesced.inc({ network });
    }

    setRetentionHeight(network: string, capability: string, height: number): void {
        this.retentionHeight.set({ network, capability }, height);
    }

    setHeadAgeSeconds(network: string, seconds: number): void {
        this.headAge.set({ network }, seconds);
    }

    setFinality(network: string, mode: string, height: number, ageSeconds: number): void {
        this.finalityHeight.set({ network, mode }, height);
        this.finalityAge.set({ network, mode }, ageSeconds);
    }

    setQuarantined(network: string, role: string, quarantined: boolean): void {
        this.quarantined.set({ network, role }, quarantined ? 1 : 0);
    }

    setInflight(network: string, count: number): void {
        this.inflight.set({ network }, count);
    }

    /** Refresh DB gauges from a CacheDb.stats() snapshot. */
    updateDbStats(s: DbStatsSnapshot): void {
        if (s.fileBytes !== undefined) this.dbFileBytes.set(s.fileBytes);
        if (s.walBytes !== undefined) this.dbWalBytes.set(s.walBytes);
        if (s.freelistPages !== undefined) this.dbFreelistPages.set(s.freelistPages);
        if (s.pageCount !== undefined) this.dbPageCount.set(s.pageCount);
        if (s.logicalUsedBytes !== undefined) this.dbLogicalBytes.set(s.logicalUsedBytes);
        if (s.maxBytes !== undefined) this.dbMaxBytes.set(s.maxBytes);
        if (s.pendingJobs !== undefined) this.dbPendingJobs.set(s.pendingJobs);
        if (s.tables) {
            for (const [table, rows] of Object.entries(s.tables)) {
                this.dbTableRows.set({ table }, rows);
            }
        }
        if (s.evictions) {
            const e = s.evictions;
            if (e.buckets !== undefined) this.dbEvicted.set({ kind: 'buckets' }, e.buckets);
            if (e.pointRows !== undefined) this.dbEvicted.set({ kind: 'point_rows' }, e.pointRows);
            if (e.headerRows !== undefined) this.dbEvicted.set({ kind: 'header_rows' }, e.headerRows);
            if (e.logRows !== undefined) this.dbEvicted.set({ kind: 'log_rows' }, e.logRows);
            if (e.bytes !== undefined) this.dbEvicted.set({ kind: 'bytes' }, e.bytes);
            if (e.runs !== undefined) this.dbEvicted.set({ kind: 'runs' }, e.runs);
        }
        if (s.diskFull) {
            if (s.diskFull.events !== undefined) this.dbDiskFull.set({ kind: 'events' }, s.diskFull.events);
            if (s.diskFull.retries !== undefined) this.dbDiskFull.set({ kind: 'retries' }, s.diskFull.retries);
        }
    }

    get contentType(): string {
        return this.registry.contentType;
    }

    render(): Promise<string> {
        return this.registry.metrics();
    }
}
