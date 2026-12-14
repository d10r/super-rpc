import type { NetworkConfig } from './config';
import type { Logger } from './logger';

// ---------------------------------------------------------------------------
// Shared RPC types (owned by Core; consumed by App, Logs, Storage-facing code)
// ---------------------------------------------------------------------------

export interface RpcCall {
    method: string;
    params?: unknown[];
}

export interface RpcErrorShape {
    code: number;
    message: string;
    data?: unknown;
}

export type RpcReply = { result: unknown } | { error: RpcErrorShape };

// Sends one or more calls to a single upstream; replies are aligned by index.
export type RpcSend = (calls: RpcCall[]) => Promise<RpcReply[]>;

export function rpcResult(result: unknown): RpcReply {
    return { result };
}

export function rpcError(code: number, message: string, data?: unknown): RpcReply {
    return { error: data === undefined ? { code, message } : { code, message, data } };
}

export function isRpcError(r: RpcReply): r is { error: RpcErrorShape } {
    return typeof r === 'object' && r !== null && 'error' in r;
}

// ---------------------------------------------------------------------------
// Logs module seam (implemented by Logs; ctx built by Core per request)
// ---------------------------------------------------------------------------
export type LogRole = 'primary' | 'archive';

export interface LogRoute {
    role: LogRole;
    send: RpcSend;
}

export interface LogsContext {
    // this request's network (genesisBlock, bucketWidth, log policy)
    network: NetworkConfig;
    // Durable log namespace (network + chain identity + generation + log epoch).
    ns(): string;
    // Finality snapshot sampled for this request.
    finality(): { F: number; generation: number };
    noteArchiveHashes?(generation: number, hashes: ReadonlyMap<number, string>): void;
    // Locally cached canonical pointer at a height (durable header index /
    // observed canonical headers only; never an upstream resolve).
    // undefined = no cached opinion, not proof of non-canonicality.
    cachedCanonicalHashAt(height: number): Promise<string | undefined>;
    // Canonical header hashes for distinct heights missing from the
    // request-local memo; callers batch every miss into one call. Used only
    // for finalized primary strict checking; implementations apply the same
    // canonical semantics as a per-height upstream by-number lookup (local
    // index first). Heights absent from the map are unresolved.
    canonicalHashesAt(heights: number[]): Promise<Map<number, string>>;
    // Canonicality lookup for blockHash-form filters.
    resolveBlockHash(hash: string): Promise<
        { kind: 'finalized' | 'canonical' | 'orphan' | 'unknown'; height?: number }
    >;
    // Resolve a moving tag once against the volatile authority.
    resolveTag(tag: string): Promise<{ height: number; hash: string }>;
    // Lowest height eligible for primary log reads; Infinity = never primary.
    primaryFloor(): number;
    // Authoritative source for volatile/moving-tag reads.
    volatileSource(): LogRole;
    // Route a finalized canonical [lo,hi] fetch: whole-range eligibility only.
    // exclude asks for an alternate complete source after an irreducible limit.
    route(lo: number, hi: number, exclude?: LogRole): LogRoute | null;
    // Same for volatile ranges; routeVolatile(0,0) is the verbatim-forward handle.
    routeVolatile(lo: number, hi: number, exclude?: LogRole): LogRoute | null;
    // Direct per-source send (already eligibility-checked via primaryFloor()).
    send(source: LogRole, calls: RpcCall[]): Promise<RpcReply[]>;
    logger: Logger;
}

export interface LogsHandler {
    execute(call: RpcCall, ctx: LogsContext): Promise<RpcReply>;
}

// Re-exported so Logs can type its constructor dependency without cycles.
export type { NetworkConfig };

// ---------------------------------------------------------------------------
// Upstream error classification (fleet fingerprints; bounded match list)
// ---------------------------------------------------------------------------

export type UpstreamErrorKind =
    | 'state_pruned'        // historical state/trie pruned
    | 'history_unavailable' // header/block/receipts below retention (incl. Reth hint)
    | 'limit_addrs'         // address set too large -> split addresses
    | 'limit_topics'        // topic OR set too large -> split topics
    | 'limit_range'         // block range cap -> bisect height
    | 'limit_results'       // result/body size cap -> bisect height, then sets
    | 'limit_batch'         // HTTP 413 / batch envelope rejection
    | 'rate_limited'        // 429 / throughput
    | 'unsupported_method'  // -32601 etc.
    | 'unsupported_selector'// valid method, selector form not implemented
    | 'invalid_request'     // -32600/-32602 deterministic client error
    | 'revert'              // deterministic EVM revert, has data
    | 'timeout'
    | 'transport'
    | 'server'              // HTTP 5xx
    | 'malformed'           // bad envelope/JSON
    | 'circuit'             // local circuit breaker open
    | 'unknown';
// ---------------------------------------------------------------------------
// Storage-facing contract (implemented by Storage in src/db/index.ts).
// Structural: Storage's CacheDb satisfies this without an import cycle.
// ---------------------------------------------------------------------------

export interface Header {
    height: number;
    hash: string;
    parentHash: string;
}

export interface CacheDbLike {
    ready: Promise<void>;
    pointGet(ns: string, method: string, key: string): Promise<unknown | undefined>;
    pointPut(ns: string, method: string, key: string, value: unknown): Promise<void>;
    headerGet(ns: string, ref: { height: number } | { hash: string }): Promise<Header | undefined>;
    headerPut(ns: string, header: Header): Promise<void>;
    metaGet(key: string): Promise<unknown | undefined>;
    metaPut(key: string, value: unknown): Promise<void>;
}

export interface ClassifiedError {
    kind: UpstreamErrorKind;
    // may retry the same element on another eligible upstream
    fallback: boolean;
    // request should be split rather than rerouted
    splittable: boolean;
    // propagate verbatim to the caller (no fallback, no cache)
    terminal: boolean;
    // Reth "earliest available N" hint -> raise capability floor to N
    rethHint?: number;
}

const P = (...res: RegExp[]) => res;


// Order matters: first match wins. Selector/method fingerprints precede the
// generic pruning/availability strings so e.g. "blockHash selector is not
// available" is not misread as history pruning. Fleet strings come from
// docs/ARCHITECTURE.md §6 plus the locked fingerprint list.
const FINGERPRINTS: Array<{ kind: UpstreamErrorKind; patterns: RegExp[] }> = [
    {
        kind: 'state_pruned',
        patterns: P(
            /missing trie node/i,
            /historical state/i,
            /state\b.*\b(is )?pruned/i,
            /state not available/i,
            /no state available for block/i,
            /pruned history/i,
        ),
    },
    {
        kind: 'unsupported_method',
        patterns: P(
            /method not (found|supported|available)/i,
            /not implemented/i,
            /unsupported method/i,
            /the method .* (is|does) not/i,
        ),
    },
    {
        kind: 'unsupported_selector',
        patterns: P(
            /(block ?hash|eip-?1898|block tag|tag|selector).*((is |are )?not )?(supported|recognized|allowed|implemented|available)/i,
            /invalid (block|tag) (parameter|selector)/i,
            /unsupported block/i,
        ),
    },
    {
        kind: 'history_unavailable',
        patterns: P(
            /header not found/i,
            /unknown block/i,
            /block not found/i,
            /header .*(not found|missing|unavailable)/i,
            /earliest available \d+/i,
            /ancient/i,
            /distance to target block/i,
            /(is|are) not available/i,
        ),
    },
    {
        kind: 'limit_addrs',
        patterns: P(/exceeds? max(imum)?( allowed)? addresses/i, /too many addresses/i, /addresses? (limit|cap) exceeded/i),
    },
    {
        kind: 'limit_topics',
        patterns: P(/exceeds? max(imum)?( allowed)? topics/i, /too many topics/i, /topics? (limit|cap) exceeded/i),
    },
    {
        kind: 'limit_range',
        patterns: P(
            /block range.*(too )?(large|long|exceed)/i,
            /exceeds? max(imum)? block range/i,
            /range too (large|long)/i,
            /up to a [\d.,KM]+ block range/i,
            /cannot query more than \d+ blocks/i,
        ),
    },
    {
        kind: 'limit_results',
        patterns: P(
            /log response size/i,
            /response (body )?size/i,
            /too many (results|logs|entries)/i,
            /query returned more than/i,
            /results? (too large|exceeds)/i,
            /more than \d+ (logs|results|entries)/i,
        ),
    },
    {
        kind: 'limit_batch',
        patterns: P(/batch.*(too large|limit|exceed)/i, /too many requests in (a |the )?batch/i, /payload too large/i),
    },
    {
        kind: 'rate_limited',
        patterns: P(/rate limit/i, /too many requests/i, /throughput/i, /compute units? per second/i, /exceeded.*(capacity|quota)/i, /over.?load/i),
    },
    {
        kind: 'revert',
        patterns: P(/execution reverted|revert(ed)?\b|evm: /i),
    },
];

const RETH_HINT = /earliest available (\d+)/i;

// Kinds Upstream synthesizes into error.data on transport/envelope failures;
// honoring them preserves splittable/fallback flags on re-classification.
const SYNTHETIC_KINDS: Record<string, true> = {
    timeout: true, transport: true, server: true, malformed: true,
    circuit: true, rate_limited: true, limit_results: true, limit_batch: true,
};

// Synthetic transport errors carry {kind} in error.data; honored first.
export function classifyRpcError(err: RpcErrorShape | undefined | null): ClassifiedError {
    const data = err?.data;
    if (data && typeof data === 'object' && 'kind' in data &&
        typeof data.kind === 'string' && SYNTHETIC_KINDS[data.kind]) {
        return finish(data.kind as UpstreamErrorKind, undefined);
    }
    const code = err?.code ?? 0;
    const msg = (err?.message ?? '').toLowerCase();
    const m = RETH_HINT.exec(err?.message ?? '');
    const rethHint = m ? parseInt(m[1], 10) : undefined;
    for (const { kind, patterns } of FINGERPRINTS) {
        if (patterns.some(p => p.test(msg))) return finish(kind, rethHint);
    }
    if (code === -32601) return finish('unsupported_method', rethHint);
    if (code === 3) return finish('revert', rethHint);
    if (code === -32600 || code === -32602 || code === -32700) return finish('invalid_request', rethHint);
    if (code === -32005) return finish('rate_limited', rethHint);
    return finish('unknown', rethHint);
}

function finish(kind: UpstreamErrorKind, rethHint: number | undefined): ClassifiedError {
    const c: ClassifiedError = { kind, fallback: false, splittable: false, terminal: false, rethHint };
    switch (kind) {
        case 'limit_addrs':
        case 'limit_topics':
        case 'limit_range':
        case 'limit_results':
        case 'limit_batch':
            c.splittable = true; c.fallback = true; break;
        case 'state_pruned':
        case 'history_unavailable':
        case 'rate_limited':
        case 'timeout':
        case 'transport':
        case 'server':
        case 'malformed':
        case 'circuit':
        case 'unsupported_method':
        case 'unsupported_selector':
            c.fallback = true; break;
        case 'invalid_request':
        case 'revert':
            c.terminal = true; break;
        default:
            break;
    }
    return c;
}

// Transport-level (no RPC reply) classification.
export function classifyTransportError(e: unknown): ClassifiedError {
    const rec = (e && typeof e === 'object' ? e : {}) as { code?: unknown; name?: unknown; message?: unknown };
    const code = typeof rec.code === 'string' ? rec.code : (typeof rec.name === 'string' ? rec.name : '');
    const message = typeof rec.message === 'string' ? rec.message : '';
    if (
        code === 'UND_ERR_HEADERS_TIMEOUT' || code === 'UND_ERR_BODY_TIMEOUT' ||
        code === 'UND_ERR_CONNECT_TIMEOUT' || code === 'UND_ERR_ABORTED' ||
        code === 'AbortError' || code === 'TimeoutError' ||
        /timed?\s?out/i.test(message)
    ) {
        return finish('timeout', undefined);
    }
    return finish('transport', undefined);
}

// JSON-RPC error codes we synthesize.
export const ERR = {
    INVALID_REQUEST: -32600,
    METHOD_NOT_FOUND: -32601,
    INVALID_PARAMS: -32602,
    INTERNAL: -32603,
    UPSTREAM: -32000,
    UNAVAILABLE: -32001,
    OVERLOADED: -32004,
    UNSUPPORTED: -32005,
    LIMIT: -32006,
} as const;
