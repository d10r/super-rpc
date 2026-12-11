/**
 * Shared contract types for the durable cache.
 *
 * Cell/Interval/Coverage/LogRow are owned by src/logs/model.ts and
 * re-exported here so db callers can import them from one place.
 */
import type { Cell, Interval, Coverage, LogRow } from '../logs/model';

export type { Cell, Interval, Coverage, LogRow };

export interface Header {
    height: number;
    hash: string;
    parentHash: string;
}

/** Optional selector for logsRead; narrows coverage and rows inside one bucket. */
export interface LogsReadSelector {
    /**
     * Exact coverage cell keys to read (incl. '*' tags). Omitted => all cells
     * in the bucket. Wildcard superset keys belong here, not in rowCells.
     */
    cells?: Cell[];
    /**
     * Predicate union for returned log rows; defaults to `cells`. Use it when
     * coverage lookup keys (e.g. (*,*) superset keys) must not widen the row set.
     */
    rowCells?: Cell[];
    /** Inclusive height bounds; clip coverage intervals and filter rows. */
    lo?: number;
    hi?: number;
}

/** Provenance tag on coverage rows; log rows themselves are source-agnostic canonical data. */
export type LogProvenance = 'primary' | 'archive';

/** Optional fencing dependency for a point result (the canonical block it was resolved at). */
export interface PointDep {
    height?: number;
    hash?: string;
}

export interface CacheDbOptions {
    /** Max in-flight IPC jobs; beyond this calls reject with E_OVERLOAD. Default 1024. */
    maxPendingJobs?: number;
    /** Bounded wait for write ops; on expiry the call rejects with E_TIMEOUT. Default 30000. */
    writeTimeoutMs?: number;
    /** Periodic maintenance (eviction/vacuum/checkpoint) cadence in the worker. Default 60000. */
    maintenanceIntervalMs?: number;
    /** Eviction stops at maxBytes*ratio. Default 0.85. */
    lowWatermarkRatio?: number;
    /** Min age of last_use before a read re-touches it (write coalescing). Default 60000. */
    touchIntervalMs?: number;
    /** Override the derived page cap (disk-full fault injection for tests). */
    maxPageCount?: number;
}

export interface CacheDbStats {
    /** Main db file bytes. */
    fileBytes: number;
    /** -wal file bytes. */
    walBytes: number;
    /** -shm file bytes. */
    shmBytes: number;
    totalFileBytes: number;
    freelistPages: number;
    pageCount: number;
    pageSize: number;
    /** Live rows per table. */
    tables: Record<string, number>;
    /** Accounted payload bytes; the basis for eviction. */
    logicalUsedBytes: number;
    maxBytes: number;
    lowWatermarkBytes: number;
    evictions: {
        buckets: number;
        pointRows: number;
        headerRows: number;
        logRows: number;
        bytes: number;
        runs: number;
        lastAt: number | null;
    };
    /** SQLITE_FULL observations on write ops and remediation retries. */
    diskFull: { events: number; retries: number; lastAt: number | null };
    /** In-flight IPC jobs (parent side). */
    pendingJobs: number;
    namespaces: Record<
        string,
        { buckets: number; logs: number; pointRows: number; headers: number; bytes: number }
    >;
    worker: { uptimeMs: number };
}

export class DbError extends Error {
    readonly code: string;
    constructor(code: string, message: string) {
        super(message);
        this.name = 'DbError';
        this.code = code;
    }
}
