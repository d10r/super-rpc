import { Pool } from 'undici';
import {
    ClassifiedError, ERR, RpcCall, RpcReply, RpcSend,
    classifyRpcError, classifyTransportError, rpcError,
} from './rpc';
import { Logger } from './logger';

export type UpstreamRole = 'primary' | 'archive' | 'sole';
export type SelectorForm = 'eip1898' | 'hash' | 'number';

const DEFAULT_TIMEOUT_MS = 15_000;
const MAX_RESPONSE_BYTES = 64 * 1024 * 1024;
const CIRCUIT_FAILS = 3;
const CIRCUIT_COOLDOWN_MS = 30_000;
const CHUNK_CONCURRENCY = 4;
const DEFAULT_RETRY_AFTER_MS = 5_000;

export interface UpstreamResult {
    // aligned with the input calls; transport/envelope failures appear as
    // synthetic error replies carrying {kind} in error.data
    replies: RpcReply[];
    // set when every chunk failed at transport level
    envelopeError?: ClassifiedError;
    statusCode?: number;
}

export interface UpstreamOpts {
    timeoutMs?: number;
    maxSockets?: number;
    maxBatch?: number;   // max elements per upstream JSON-RPC array
}

interface PostOk {
    ok: true;
    statusCode: number;
    json: unknown;
    ids: number[];       // wire ids, aligned with the calls sent
}

interface PostFail {
    ok: false;
    statusCode?: number;
    envelopeError: ClassifiedError;
}

const MALFORMED: ClassifiedError = { kind: 'malformed', fallback: true, splittable: false, terminal: false };
const TRANSPORT: ClassifiedError = { kind: 'transport', fallback: true, splittable: false, terminal: false };

// One configured provider endpoint. Never logs its URL — only `label`.
//
// Retry safety: the only automatic retry here is array -> singles when the
// server clearly did not process the envelope (non-array reply / batch cap).
// Nothing else is replayed, so callers may send mutations through send(); the
// router is responsible for choosing read-only fallback for idempotent calls.
export class Upstream {
    readonly role: UpstreamRole;
    readonly label: string;
    private readonly pool: Pool;
    private readonly path: string;
    private readonly logger: Logger;
    private readonly timeoutMs: number;
    private maxBatch: number;
    private nextId = 1;

    // learned capabilities
    supportsBatch: boolean | undefined;      // undefined = unknown
    supportsEip1898: boolean | undefined;    // {blockHash} call/block selectors
    receiptsForm: SelectorForm | undefined;  // learned eth_getBlockReceipts selector
    head = 0;                                // last observed block number

    // health / circuit breaker
    consecutiveFails = 0;
    private circuitOpenUntil = 0;
    quarantined = false;
    private rateLimitedUntil = 0;

    constructor(url: string, role: UpstreamRole, label: string, logger: Logger, opts?: UpstreamOpts) {
        const u = new URL(url);
        this.role = role;
        this.label = label;
        this.logger = logger;
        this.timeoutMs = opts?.timeoutMs ?? DEFAULT_TIMEOUT_MS;
        this.maxBatch = Math.max(1, opts?.maxBatch ?? 20);
        this.pool = new Pool(u.origin, {
            connections: opts?.maxSockets ?? 50,
            headersTimeout: this.timeoutMs,
            bodyTimeout: this.timeoutMs,
        });
        this.path = u.search ? `${u.pathname}${u.search}` : u.pathname;
    }

    get circuitOpen(): boolean {
        return Date.now() < this.circuitOpenUntil;
    }

    private noteSuccess(): void {
        this.consecutiveFails = 0;
    }

    private noteFailure(kind: string): void {
        this.consecutiveFails++;
        if (this.consecutiveFails >= CIRCUIT_FAILS) {
            this.circuitOpenUntil = Date.now() + CIRCUIT_COOLDOWN_MS;
            this.logger.warn(`[${this.label}] circuit open after ${this.consecutiveFails} failures (${kind})`);
        }
    }

    noteRateLimited(retryAfterMs: number): void {
        this.rateLimitedUntil = Math.max(this.rateLimitedUntil, Date.now() + retryAfterMs);
    }

    get coolingDown(): boolean {
        return this.circuitOpen || Date.now() < this.rateLimitedUntil;
    }

    // RpcSend facade used by the Logs module and internal probes.
    readonly sendRpc: RpcSend = async (calls: RpcCall[]): Promise<RpcReply[]> => {
        const res = await this.send(calls);
        if (res.envelopeError) throw new Error(`upstream envelope failure: ${res.envelopeError.kind}`);
        return res.replies;
    };

    async send(calls: RpcCall[], opts?: { timeoutMs?: number; maxBatch?: number }): Promise<UpstreamResult> {
        if (calls.length === 0) return { replies: [] };
        const replies: RpcReply[] = new Array(calls.length);

        if (this.coolingDown) {
            const cls: ClassifiedError = { kind: 'circuit', fallback: true, splittable: false, terminal: false };
            replies.fill(synthError(cls));
            return { replies, envelopeError: cls };
        }

        const maxBatch = Math.max(1, opts?.maxBatch ?? this.maxBatch);
        const chunks: Array<{ start: number; calls: RpcCall[] }> = [];
        for (let i = 0; i < calls.length; i += maxBatch) {
            chunks.push({ start: i, calls: calls.slice(i, i + maxBatch) });
        }

        let anyEnvelopeError: ClassifiedError | undefined;
        let allFailed = true;
        for (let i = 0; i < chunks.length; i += CHUNK_CONCURRENCY) {
            const group = chunks.slice(i, i + CHUNK_CONCURRENCY);
            const results = await Promise.all(group.map(c =>
                this.sendChunk(c.calls, opts?.timeoutMs).then(r => ({ c, r }))));
            for (const { c, r } of results) {
                for (let j = 0; j < c.calls.length; j++) replies[c.start + j] = r.replies[j];
                if (r.envelopeError) anyEnvelopeError = r.envelopeError;
                else allFailed = false;
            }
        }
        return { replies, envelopeError: allFailed ? anyEnvelopeError : undefined };
    }

    private async sendChunk(calls: RpcCall[], timeoutMs?: number): Promise<UpstreamResult> {
        if (calls.length > 1 && this.supportsBatch !== false) {
            const res = await this.post(calls, timeoutMs);
            if (res.ok && Array.isArray(res.json)) {
                return { replies: mapBatch(calls, res.ids, res.json), statusCode: res.statusCode };
            }
            if (res.ok) {
                // HTTP 200 but not an array: server did not process the batch.
                this.supportsBatch = false;
                this.logger.warn(`[${this.label}] batch envelope rejected, retrying as singles`);
            } else if (res.envelopeError?.kind === 'limit_batch') {
                this.maxBatch = Math.max(1, Math.floor(this.maxBatch / 2));
            } else {
                const env = res.envelopeError ?? TRANSPORT;
                return { replies: calls.map(() => synthError(env)), envelopeError: env, statusCode: res.statusCode };
            }
            // fall through and send elements individually
        }
        const replies: RpcReply[] = [];
        let envErr: ClassifiedError | undefined;
        for (let i = 0; i < calls.length; i++) {
            const res = await this.post([calls[i]], timeoutMs);
            if (res.ok) {
                replies.push(pickReply(res.json, res.ids[0]));
            } else {
                envErr = res.envelopeError;
                replies.push(synthError(res.envelopeError ?? TRANSPORT));
            }
        }
        return { replies, envelopeError: envErr };
    }

    private async post(calls: RpcCall[], timeoutMs?: number): Promise<PostOk | PostFail> {
        const ids: number[] = [];
        const wire = calls.map(c => {
            const id = this.nextId++;
            ids.push(id);
            return { jsonrpc: '2.0', id, method: c.method, params: c.params ?? [] };
        });
        const body = JSON.stringify(wire.length === 1 ? wire[0] : wire);
        const timeout = timeoutMs ?? this.timeoutMs;

        let statusCode = 0;
        let text: string;
        try {
            const res = await this.pool.request({
                path: this.path,
                method: 'POST',
                headers: { 'content-type': 'application/json' },
                body,
                signal: AbortSignal.timeout(timeout),
            });
            statusCode = res.statusCode;
            // Buffer raw bytes; decode UTF-8 only after the stream completes so
            // multi-byte sequences split across chunks can't corrupt JSON.
            const chunks: Buffer[] = [];
            let bytes = 0;
            for await (const chunk of res.body) {
                chunks.push(chunk);
                bytes += chunk.length;
                if (bytes > MAX_RESPONSE_BYTES) {
                    res.body.destroy();
                    const cls: ClassifiedError = { kind: 'limit_results', fallback: true, splittable: true, terminal: false };
                    return { ok: false, statusCode, envelopeError: cls };
                }
            }
            text = Buffer.concat(chunks).toString('utf8');

            if (statusCode === 429) {
                const cls: ClassifiedError = { kind: 'rate_limited', fallback: true, splittable: false, terminal: false };
                this.noteRateLimited(parseRetryAfter(res.headers['retry-after']));
                return { ok: false, statusCode, envelopeError: cls };
            }
            if (statusCode === 413) {
                const cls: ClassifiedError = { kind: 'limit_batch', fallback: true, splittable: true, terminal: false };
                return { ok: false, statusCode, envelopeError: cls };
            }
            if (statusCode >= 500) {
                this.noteFailure('server');
                return { ok: false, statusCode, envelopeError: { kind: 'server', fallback: true, splittable: false, terminal: false } };
            }
            if (statusCode < 200 || statusCode >= 300) {
                this.noteFailure(`http-${statusCode}`);
                return { ok: false, statusCode, envelopeError: TRANSPORT };
            }
        } catch (e) {
            const cls = classifyTransportError(e);
            this.noteFailure(cls.kind);
            this.logger.warn(`[${this.label}] upstream transport failure: ${cls.kind}`);
            return { ok: false, statusCode: statusCode || undefined, envelopeError: cls };
        }

        let json: unknown;
        try {
            json = JSON.parse(text);
        } catch {
            this.noteFailure('malformed');
            return { ok: false, statusCode, envelopeError: MALFORMED };
        }
        this.noteSuccess();
        return { ok: true, statusCode, json, ids };
    }

    async close(): Promise<void> {
        await this.pool.close().catch(() => undefined);
    }
}

function parseRetryAfter(h: string | string[] | undefined): number {
    const v = Array.isArray(h) ? h[0] : h;
    if (!v) return DEFAULT_RETRY_AFTER_MS;
    const secs = Number(v);
    if (Number.isFinite(secs)) return Math.max(0, secs * 1000);
    const when = Date.parse(v);
    return Number.isFinite(when) ? Math.max(0, when - Date.now()) : DEFAULT_RETRY_AFTER_MS;
}

// Correlate strictly by id — never by array position. Duplicate ids and ids
// that don't match an element of the request are treated as malformed data.
function mapBatch(calls: RpcCall[], ids: number[], json: unknown[]): RpcReply[] {
    const byId = new Map<unknown, unknown>();
    const dupIds = new Set<unknown>();
    for (const item of json) {
        if (item && typeof item === 'object' && 'id' in item) {
            if (byId.has(item.id)) {
                byId.delete(item.id);
                dupIds.add(item.id);
            } else if (!dupIds.has(item.id)) {
                byId.set(item.id, item);
            }
        }
    }
    return calls.map((_call, i) => {
        const item = byId.get(ids[i]);
        if (item === undefined) return synthError(MALFORMED);
        return pickReply(item, ids[i]);
    });
}

// expectedId: reject replies that answer a different request id (missing id on
// an error/result is tolerated for single calls, mismatched is not).
function pickReply(item: unknown, expectedId?: number): RpcReply {
    if (item && typeof item === 'object') {
        if (expectedId !== undefined && 'id' in item && item.id !== undefined && item.id !== expectedId) {
            return synthError(MALFORMED);
        }
        if ('error' in item && item.error && typeof item.error === 'object') {
            const e = item.error;
            const code = 'code' in e && typeof e.code === 'number' ? e.code : ERR.UPSTREAM;
            const message = 'message' in e && typeof e.message === 'string' ? e.message : 'upstream error';
            const data = 'data' in e ? e.data : undefined;
            return { error: data === undefined ? { code, message } : { code, message, data } };
        }
        if ('result' in item) {
            return { result: item.result };
        }
    }
    return synthError(MALFORMED);
}

export function synthError(cls: ClassifiedError, message?: string): RpcReply {
    return rpcError(ERR.UPSTREAM, message ?? `upstream ${cls.kind}`, { kind: cls.kind });
}

export function classifyReply(r: RpcReply): ClassifiedError | undefined {
    return 'error' in r ? classifyRpcError(r.error) : undefined;
}
