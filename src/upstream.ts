import { Pool } from 'undici';
import {
    ClassifiedError, ERR, RpcCall, RpcReply,
    classifyRpcError, classifyTransportError, isRpcError, rpcError,
} from './rpc';
import { Logger } from './logger';

export type UpstreamRole = 'primary' | 'archive' | 'sole';
export type SelectorForm = 'eip1898' | 'hash' | 'number';

// Why a sendRpc happened — the `purpose` label of
// rpc_internal_upstream_elements_total. Bounded set: new call sites pick an
// existing purpose or extend this union, never free-form strings.
export type SendPurpose =
    | 'internal'   // default: uncategorized internal send
    | 'bootstrap'  // chain identity probes (chainId + genesis) at boot
    | 'finality'   // FinalityTracker authority sends
    | 'head'       // head polling
    | 'anchor'     // finalized-anchor proof on the primary
    | 'resolve'    // canonical hash/selector/tx-list resolution + validation
    | 'probe';     // capability/retention probes

// Per-element accounting event emitted for sendRpc traffic.
export interface UpstreamElementEvent {
    purpose: SendPurpose;
    method: string;              // raw rpc method — bound via metricMethod() at the sink
    outcome: 'ok' | 'error';
}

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
    // Called once per sendRpc element that was actually forwarded upstream.
    // Cooldown short-circuits (open circuit / rate-limit hold) never reach
    // the wire and are not reported. Wire to Metrics.internalUpstreamElement.
    onElement?: (ev: UpstreamElementEvent) => void;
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
    attempted?: boolean;   // false = skipped before the request hit the wire
}

const MALFORMED: ClassifiedError = { kind: 'malformed', fallback: true, splittable: false, terminal: false };
const TRANSPORT: ClassifiedError = { kind: 'transport', fallback: true, splittable: false, terminal: false };
const TIMEOUT: ClassifiedError = { kind: 'timeout', fallback: true, splittable: false, terminal: false };

// One configured provider endpoint. Never logs its URL — only `label`.
//
// Retry safety: the only automatic replay here is array -> singles when the
// server clearly did not process the envelope (non-array reply / batch cap /
// oversized envelope body). Callers that cannot prove every element
// idempotent must either send it alone (a single-element send is never
// resent) or pass allowReplay: false, which skips batching entirely and posts
// each element once. Nothing else is replayed.
export class Upstream {
    readonly role: UpstreamRole;
    readonly label: string;
    private readonly pool: Pool;
    private readonly path: string;
    private readonly logger: Logger;
    private readonly timeoutMs: number;
    private maxBatch: number;
    private readonly onElement?: (ev: UpstreamElementEvent) => void;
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
        this.onElement = opts?.onElement;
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

    // RpcSend facade used by the Logs module and internal probes. Compatible
    // with RpcSend; the optional `purpose` tags each forwarded element-attempt
    // on the internal upstream metric.
    readonly sendRpc: (calls: RpcCall[], purpose?: SendPurpose) => Promise<RpcReply[]> =
        async (calls: RpcCall[], purpose: SendPurpose = 'internal'): Promise<RpcReply[]> => {
            const res = await this.send(calls, { purpose });
            if (res.envelopeError) throw new Error(`upstream envelope failure: ${res.envelopeError.kind}`);
            return res.replies;
        };

    // Per-element accounting for one emitted envelope attempt. `replies`
    // aligned with `calls` when the envelope was answered; undefined means the
    // whole envelope failed, so every element counts as an error. No-op for
    // purpose-less sends (client/log traffic is accounted by its callers).
    private noteAttempt(calls: RpcCall[], replies: RpcReply[] | undefined, purpose: SendPurpose | undefined): void {
        if (!this.onElement || !purpose) return;
        for (let i = 0; i < calls.length; i++) {
            const r = replies?.[i];
            this.onElement({ purpose, method: calls[i].method, outcome: r && !isRpcError(r) ? 'ok' : 'error' });
        }
    }

    async send(calls: RpcCall[], opts?: { timeoutMs?: number; maxBatch?: number; allowReplay?: boolean; purpose?: SendPurpose }): Promise<UpstreamResult> {
        if (calls.length === 0) return { replies: [] };
        const replies: RpcReply[] = new Array(calls.length);

        if (this.coolingDown) {
            const cls: ClassifiedError = { kind: 'circuit', fallback: true, splittable: false, terminal: false };
            replies.fill(synthError(cls));
            return { replies, envelopeError: cls };
        }

        // timeoutMs is a shared deadline across the whole send: chunk fan-out
        // and any batch->singles decomposition draw down the same budget, so
        // a large send cannot stretch to elements x timeout.
        const deadline = Date.now() + Math.max(1, opts?.timeoutMs ?? this.timeoutMs);
        const allowReplay = opts?.allowReplay !== false;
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
                this.sendChunk(c.calls, deadline, allowReplay, opts?.purpose).then(r => ({ c, r }))));
            for (const { c, r } of results) {
                for (let j = 0; j < c.calls.length; j++) replies[c.start + j] = r.replies[j];
                if (r.envelopeError) anyEnvelopeError = r.envelopeError;
                else allFailed = false;
            }
        }
        return { replies, envelopeError: allFailed ? anyEnvelopeError : undefined };
    }

    private async sendChunk(calls: RpcCall[], deadline: number, allowReplay: boolean, purpose?: SendPurpose): Promise<UpstreamResult> {
        if (calls.length > 1 && this.supportsBatch !== false && allowReplay) {
            const res = await this.post(calls, deadline);
            if (res.ok && Array.isArray(res.json)) {
                const replies = mapBatch(calls, res.ids, res.json);
                this.noteAttempt(calls, replies, purpose);
                return { replies, statusCode: res.statusCode };
            }
            if (res.ok || res.attempted !== false) {
                // the envelope reached the wire: every element was attempted
                // and failed — count them, independently of any resend below
                this.noteAttempt(calls, undefined, purpose);
            }
            if (res.ok) {
                // HTTP 200 but not an array: server did not process the batch.
                this.supportsBatch = false;
                this.logger.warn(`[${this.label}] batch envelope rejected, retrying as singles`);
            } else if (res.envelopeError?.kind === 'limit_batch' || res.envelopeError?.kind === 'limit_results') {
                // 413 / oversized envelope body: resend as smaller envelopes.
                this.maxBatch = Math.max(1, Math.floor(this.maxBatch / 2));
            } else {
                const env = res.envelopeError ?? TRANSPORT;
                return { replies: calls.map(() => synthError(env)), envelopeError: env, statusCode: res.statusCode };
            }
            // fall through and send elements individually
        }
        // One-shot singles: each element is posted at most once, so this path
        // is replay-safe (it is the only path used when allowReplay is off).
        const replies: RpcReply[] = [];
        let envErr: ClassifiedError | undefined;
        let allFailed = true;
        for (let i = 0; i < calls.length; i++) {
            const res = await this.post([calls[i]], deadline);
            if (res.ok) {
                allFailed = false;
                const reply = pickReply(res.json, res.ids[0]);
                this.noteAttempt([calls[i]], [reply], purpose);
                replies.push(reply);
            } else {
                if (res.attempted !== false) this.noteAttempt([calls[i]], undefined, purpose);
                envErr = res.envelopeError;
                replies.push(synthError(res.envelopeError ?? TRANSPORT));
            }
        }
        // envelopeError only when EVERY element failed at envelope level —
        // partial failure must not make callers (sendRpc/logs routes) discard
        // or replay the successful siblings' replies.
        return { replies, envelopeError: allFailed ? envErr : undefined };
    }

    private async post(calls: RpcCall[], deadline: number): Promise<PostOk | PostFail> {
        const ids: number[] = [];
        const wire = calls.map(c => {
            const id = this.nextId++;
            ids.push(id);
            return { jsonrpc: '2.0', id, method: c.method, params: c.params ?? [] };
        });
        const body = JSON.stringify(wire.length === 1 ? wire[0] : wire);
        const remaining = deadline - Date.now();
        if (remaining <= 0) {
            return { ok: false, envelopeError: TIMEOUT, attempted: false };
        }

        let statusCode = 0;
        let text: string;
        try {
            const res = await this.pool.request({
                path: this.path,
                method: 'POST',
                headers: { 'content-type': 'application/json' },
                body,
                signal: AbortSignal.timeout(remaining),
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
