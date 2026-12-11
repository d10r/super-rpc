/**
 * CacheDb: durable cache facade. The SQLite connection lives on a dedicated
 * worker thread (src/db/worker.ts); this class owns bounded IPC to it.
 *
 * Contract (Storage-owned):
 *   new CacheDb(path, maxBytes); await db.ready; ... await db.close()
 *
 * Semantics:
 *  - puts never drop silently: a resolved put is committed; failures reject
 *    with DbError codes E_CONFLICT (canonical mismatch), E_QUOTA (write cannot
 *    be admitted), E_OVERLOAD (IPC queue bound), E_TIMEOUT (bounded write
 *    wait), E_CLOSED, E_INVALID, E_CORRUPT, E_DB (other sqlite faults).
 *  - `ns` is the caller-supplied namespace; it must encode network +
 *    generation so a generation bump fences all durable state.
 */
import { Worker } from 'node:worker_threads';
import * as fs from 'node:fs';
import * as path from 'node:path';
import {
    CacheDbOptions,
    CacheDbStats,
    Coverage,
    DbError,
    Header,
    LogProvenance,
    LogRow,
    LogsReadSelector,
    PointDep,
} from './types';

export type {
    CacheDbOptions,
    CacheDbStats,
    Cell,
    Coverage,
    Header,
    Interval,
    LogProvenance,
    LogRow,
    LogsReadSelector,
    PointDep,
} from './types';
export { DbError } from './types';

/** Ops that carry a bounded write-wait timeout. */
const WRITE_OPS: Record<string, true> = {

    pointPut: true,
    headerPut: true,
    logsPut: true,
    metaPut: true,
    invalidatePrimaryLogs: true,
    dropNamespace: true,
};

interface Resolvers<T> {
    promise: Promise<T>;
    resolve: (v: T | PromiseLike<T>) => void;
    reject: (e: unknown) => void;
}

/** Promise.withResolvers equivalent (lib target predates es2024). */
function resolvers<T>(): Resolvers<T> {
    let resolve!: (v: T | PromiseLike<T>) => void;
    let reject!: (e: unknown) => void;
    const promise = new Promise<T>((res, rej) => {
        resolve = res;
        reject = rej;
    });
    return { promise, resolve, reject };
}

interface PendingJob {
    resolve: (v: unknown) => void;
    reject: (e: Error) => void;
    timer?: NodeJS.Timeout;
}

interface ReplyMsg {
    id?: number;
    ok?: boolean;
    result?: unknown;
    error?: { code?: string; message?: string };
    type?: string;
}

function workerFile(): string {
    const js = path.join(__dirname, 'worker.js');
    if (fs.existsSync(js)) return js;
    // ts-node / dev fallback: parent execArgv already registers the loader.
    return path.join(__dirname, 'worker.ts');
}

export class CacheDb {
    readonly ready: Promise<void>;
    private worker: Worker;
    private seq = 0;
    private pending = new Map<number, PendingJob>();
    private maxPending: number;
    private writeTimeoutMs: number;
    private closed = false;
    private workerExited = false;
    private closePromise: Promise<void> | null = null;
    private failAll: (e: Error) => void;

    constructor(dbPath: string, maxBytes: number, options: CacheDbOptions = {}) {
        this.maxPending = options.maxPendingJobs ?? 1024;
        this.writeTimeoutMs = options.writeTimeoutMs ?? 30_000;
        this.worker = new Worker(workerFile(), {
            workerData: {
                path: dbPath,
                maxBytes,
                lowWatermarkRatio: options.lowWatermarkRatio,
                maintenanceIntervalMs: options.maintenanceIntervalMs,
                touchIntervalMs: options.touchIntervalMs,
                maxPageCount: options.maxPageCount,
            },
        });

        const ready = resolvers<void>();
        this.ready = ready.promise;
        // Callers that never await ready must not trip unhandledRejection when
        // the worker fails at init; awaiting it still rejects normally.
        this.ready.catch(() => {});

        this.failAll = (e: Error) => {
            for (const [id, job] of this.pending) {
                clearTimeout(job.timer);
                job.reject(e);
                this.pending.delete(id);
            }
            ready.reject(e);
        };

        this.worker.on('message', (msg: ReplyMsg) => {
            if (msg.type === 'ready') {
                ready.resolve();
                return;
            }
            if (msg.type === 'fatal') {
                this.failAll(
                    new DbError(
                        msg.error?.code ?? 'E_DB',
                        msg.error?.message ?? 'worker init failed',
                    ),
                );
                return;
            }
            if (msg.id === undefined) return;
            const job = this.pending.get(msg.id);
            if (!job) return;
            this.pending.delete(msg.id);
            clearTimeout(job.timer);
            if (msg.ok) {
                job.resolve(msg.result);
            } else {
                job.reject(
                    new DbError(msg.error?.code ?? 'E_DB', msg.error?.message ?? 'db op failed'),
                );
            }
        });
        this.worker.on('error', (err) =>
            this.failAll(new DbError('E_DB', err instanceof Error ? err.message : String(err))),
        );
        this.worker.on('exit', (code) => {
            this.workerExited = true;
            if (!this.closed) {
                // Any exit without close() — even a clean code 0 — strands
                // pending jobs; reject them rather than hang.
                this.failAll(new DbError('E_CLOSED', `db worker exited with code ${code}`));
            }
        });
    }

    private call(op: string, args: unknown[]): Promise<unknown> {
        if (this.closed || this.closePromise || this.workerExited) {
            return Promise.reject(new DbError('E_CLOSED', 'CacheDb is closed'));
        }
        if (this.pending.size >= this.maxPending) {
            return Promise.reject(new DbError('E_OVERLOAD', 'db job queue full'));
        }
        const { promise, resolve, reject } = resolvers<unknown>();
        const id = ++this.seq;
        const job: PendingJob = { resolve, reject };
        if (WRITE_OPS[op] && this.writeTimeoutMs > 0) {
            job.timer = setTimeout(() => {
                if (this.pending.delete(id)) {
                    reject(
                        new DbError(
                            'E_TIMEOUT',
                            `db write ${op} exceeded ${this.writeTimeoutMs}ms`,
                        ),
                    );
                }
            }, this.writeTimeoutMs);
        }
        this.pending.set(id, job);
        try {
            this.worker.postMessage({ id, op, args });
        } catch (e) {
            // postMessage failing must not leave the job pending forever.
            this.pending.delete(id);
            clearTimeout(job.timer);
            reject(new DbError('E_DB', `db worker unreachable: ${(e as Error).message ?? e}`));
        }
        return promise;
    }

    // ---------- point results ----------

    pointGet(ns: string, method: string, key: string): Promise<unknown | undefined> {
        return this.call('pointGet', [ns, method, key]) as Promise<unknown | undefined>;
    }

    pointPut(ns: string, method: string, key: string, value: unknown, dep?: PointDep): Promise<void> {
        return this.call('pointPut', [ns, method, key, value, dep]) as Promise<void>;
    }

    // ---------- canonical headers ----------

    headerGet(ns: string, ref: { height: number } | { hash: string }): Promise<Header | undefined> {
        return this.call('headerGet', [ns, ref]) as Promise<Header | undefined>;
    }

    headerPut(ns: string, header: Header): Promise<void> {
        return this.call('headerPut', [ns, header]) as Promise<void>;
    }

    // ---------- logs: coverage + rows ----------

    /**
     * Read one bucket. sel.cells narrows to exact cell keys ('*' = wildcard tag);
     * sel.lo/hi clip coverage and filter rows. Omitted sel reads the full bucket.
     * Returns deduped rows sorted by (height, index).
     */
    logsRead(
        ns: string,
        k: number,
        sel?: LogsReadSelector,
    ): Promise<{ coverage: Coverage[]; logs: LogRow[] }> {
        return this.call('logsRead', [ns, k, sel]) as Promise<{
            coverage: Coverage[];
            logs: LogRow[];
        }>;
    }

    /**
     * Commit rows + coverage for bucket k atomically. Coverage merges adjacent
     * intervals within (cell, provenance) only. Conflicting canonical content at
     * an existing (height,index) rejects with E_CONFLICT; identical re-put is a
     * no-op. Rejects with E_QUOTA when the write cannot be admitted; the caller
     * must then serve its flight from memory without claiming durable coverage.
     */
    logsPut(
        ns: string,
        k: number,
        coverage: Coverage[],
        logs: LogRow[],
        provenance: LogProvenance = 'archive',
    ): Promise<void> {
        return this.call('logsPut', [ns, k, coverage, logs, provenance]) as Promise<void>;
    }

    /**
     * Primary-evidence reset: drops every bucket holding primary-proven
     * coverage wholesale (logs + coverage of both provenances) in one
     * transaction — rows carry no provenance, so suspect primary rows must not
     * resurface under archive coverage. Returns buckets dropped.
     */
    invalidatePrimaryLogs(ns: string): Promise<number> {
        return this.call('invalidatePrimaryLogs', [ns]) as Promise<number>;
    }

    /** Drop every durable row for a namespace (generation invalidation cleanup). */
    dropNamespace(ns: string): Promise<void> {
        return this.call('dropNamespace', [ns]) as Promise<void>;
    }

    // ---------- meta ----------

    metaGet(key: string): Promise<unknown | undefined> {
        return this.call('metaGet', [key]) as Promise<unknown | undefined>;
    }

    metaPut(key: string, value: unknown): Promise<void> {
        return this.call('metaPut', [key, value]) as Promise<void>;
    }

    // ---------- diagnostics / lifecycle ----------

    async stats(): Promise<CacheDbStats> {
        const s = (await this.call('stats', [])) as Omit<CacheDbStats, 'pendingJobs'>;
        return { ...s, pendingJobs: this.pending.size };
    }

    /** Force an eviction/vacuum/checkpoint pass in the worker. */
    maintain(): Promise<void> {
        return this.call('maintain', []) as Promise<void>;
    }

    async close(): Promise<void> {
        if (this.closePromise) return this.closePromise;
        this.closed = true;
        const { promise, resolve } = resolvers<void>();
        this.closePromise = promise;
        for (const [id, job] of this.pending) {
            clearTimeout(job.timer);
            job.reject(new DbError('E_CLOSED', 'CacheDb closed'));
            this.pending.delete(id);
        }
        const id = ++this.seq;
        this.pending.set(id, {
            resolve: () => resolve(),
            reject: () => resolve(),
        });
        // The worker checkpoints + exits cleanly on 'close'; terminate is the
        // bounded fallback if it never does. An already-exited worker resolves
        // at once instead of waiting out the fallback.
        this.worker.once('exit', () => resolve());
        if (this.workerExited) {
            resolve();
        } else {
            try {
                this.worker.postMessage({ id, op: 'close', args: [] });
            } catch {
                resolve(); // dead worker; force-terminate below is still armed
            }
        }
        const force = setTimeout(() => {
            this.worker.terminate().then(() => resolve(), () => resolve());
        }, 10_000);
        promise.finally(() => clearTimeout(force));
        return promise;
    }
}
