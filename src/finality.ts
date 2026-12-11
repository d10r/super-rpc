import { RpcSend, classifyRpcError, isRpcError } from './rpc';
import { parseQuantityToNumber } from './normalize';
import { Logger } from './logger';

export type FinalityMode = 'finalized' | 'depth';

export interface FinalitySnapshot {
    // highest height treated as immutable (inclusive)
    F: number;
    // canonical hash at F under the current mode
    hash: string;
    checkedAt: number;
    // bumped on checkpoint conflict / identity change; durable readers sample
    // it and must discard in-flight work sampled under an older generation
    generation: number;
    mode: FinalityMode;
    // confirmation depth in use when mode === 'depth' (or the fallback policy
    // that would apply); informational when mode === 'finalized'
    depth: number;
}

// Built-in confirmation depths (docs/ARCHITECTURE.md §3 table).
const DEPTH_BY_CHAIN: Record<number, number> = {
    137: 256,     // Polygon
    56: 64,       // BSC
    43114: 32,    // Avalanche C
    43113: 32,    // Fuji
};
const DEFAULT_DEPTH = 256;

export interface FinalityDeps {
    // canonical authority (archive when present, else the sole upstream)
    sendAuth: RpcSend;
    chainId: number;
    genesis: number;
    depthOverride?: number;      // NetworkConfig.finalityBlocks
    initialGeneration: number;
    // snapshot expiry: a snapshot whose authority check is older than this is
    // no longer a basis for durable reads (docs/ARCHITECTURE.md §3.2: "expire
    // stale snapshots"). Default 5 minutes.
    maxSnapshotAgeMs?: number;
    // called when a conflicting checkpoint/ancestry is detected; must bump
    // persisted generation before the tracker adopts the new snapshot
    onConflict: (reason: string) => number;
    logger: Logger;
}

interface ParsedBlockRef {
    height: number;
    hash: string;
    parentHash: string;
}

function parseBlockRef(v: unknown): ParsedBlockRef | undefined {
    if (!v || typeof v !== 'object') return undefined;
    const o = v as Record<string, unknown>;
    const num = parseQuantityToNumber(o.number);
    const hash = typeof o.hash === 'string' ? o.hash.toLowerCase() : undefined;
    const parentHash = typeof o.parentHash === 'string' ? o.parentHash.toLowerCase() : undefined;
    if (num === undefined || !hash || !/^0x[0-9a-f]{64}$/.test(hash)) return undefined;
    return { height: num, hash, parentHash: parentHash ?? '' };
}

// 'match' = authority still has `hash` canonical at `height`;
// 'conflict' = a different block (or no block) sits there — real evidence;
// 'unavailable' = transport/RPC failure, carries no information either way.
type AncestorCheck = 'match' | 'conflict' | 'unavailable';

// Tracks the finalized snapshot for one network. F is monotonic: it never
// moves backwards; a lagging provider cannot roll it back. On conflicting
// checkpoints the generation is bumped and the whole network's durable data
// is fenced by the caller via the new namespace.
export class FinalityTracker {
    private snap: FinalitySnapshot | undefined;
    private generation: number;
    private readonly deps: FinalityDeps;
    readonly depth: number;
    private readonly maxAgeMs: number;
    // persisted checkpoint held back until the authority revalidates it
    private pendingRestore?: { F: number; hash: string; mode: FinalityMode };

    constructor(deps: FinalityDeps, restored?: { F: number; hash: string; mode?: FinalityMode }) {
        this.deps = deps;
        this.generation = deps.initialGeneration;
        this.depth = deps.depthOverride ?? DEPTH_BY_CHAIN[deps.chainId] ?? DEFAULT_DEPTH;
        this.maxAgeMs = deps.maxSnapshotAgeMs ?? 5 * 60_000;
        if (restored && restored.F >= deps.genesis) {
            // NOT exposed via snapshot(): nothing durable may be served from a
            // persisted checkpoint until the authority confirms it.
            this.pendingRestore = { F: restored.F, hash: restored.hash, mode: restored.mode ?? 'depth' };
        }
    }

    get snapshot(): FinalitySnapshot | undefined {
        // a snapshot the authority has not re-verified within maxAge is not a
        // basis for durable reads — treat it as absent, never as current
        if (this.snap && Date.now() - this.snap.checkedAt > this.maxAgeMs) return undefined;
        return this.snap;
    }

    get currentGeneration(): number {
        return this.generation;
    }

    private checkpoint(mode: FinalityMode, height: number, hash: string): FinalitySnapshot {
        return { F: height, hash, checkedAt: Date.now(), generation: this.generation, mode, depth: this.depth };
    }

    async refresh(): Promise<FinalitySnapshot | undefined> {
        // revalidate a restored checkpoint before anything else uses it
        if (this.pendingRestore) {
            const r = this.pendingRestore;
            const check = await this.verifyAncestor(r.F, r.hash);
            if (check === 'match') {
                this.snap = this.checkpoint(r.mode, r.F, r.hash);
                this.pendingRestore = undefined;
            } else if (check === 'conflict') {
                // persisted rows were written for a different view: fence them
                this.generation = this.deps.onConflict(
                    `restored checkpoint conflict at ${r.F}`);
                this.pendingRestore = undefined;
            } else {
                // authority unreachable: keep the snapshot unexposed, try again
                // on the next refresh rather than trusting stale bytes
                return undefined;
            }
        }

        const candidate = await this.fetchFinalized();
        if (candidate === 'unavailable') {
            // transport/inconsistent evidence carries no information: keep the
            // last verified snapshot — and do NOT promote a guessed
            // head-minus-depth checkpoint in place of a supported tag
            return this.snap;
        }
        if (candidate === 'unsupported') {
            const depth = await this.fetchByDepth().catch(() => undefined);
            if (depth === undefined) return this.snap; // unavailable: keep, don't advance
            return this.adopt('depth', depth);
        }
        return this.adopt('finalized', candidate);
    }

    // 'finalized' tag probe. Returns the tag-resolved ref only after the same
    // authority proves the claimed height resolves numerically to the same
    // hash — a tag answer that disagrees with the provider's own canonical
    // numeric view is not adoptable.
    private async fetchFinalized(): Promise<ParsedBlockRef | 'unsupported' | 'unavailable'> {
        let reply;
        try {
            [reply] = await this.deps.sendAuth([
                { method: 'eth_getBlockByNumber', params: ['finalized', false] },
            ]);
        } catch {
            return 'unavailable';
        }
        if (isRpcError(reply)) {
            const cls = classifyRpcError(reply.error);
            return (cls.kind === 'unsupported_method' || cls.kind === 'unsupported_selector'
                || cls.kind === 'invalid_request') ? 'unsupported' : 'unavailable';
        }
        if (reply.result === null) return 'unsupported'; // no finality notion
        const ref = parseBlockRef(reply.result);
        if (ref === undefined || ref.height < this.deps.genesis) return 'unavailable';
        // same-height numeric cross-check: the tag's block must be canonical
        // at the height it claims, not merely well-formed
        const check = await this.verifyAncestor(ref.height, ref.hash);
        if (check !== 'match') return 'unavailable';
        return ref;
    }

    private async fetchByDepth(): Promise<ParsedBlockRef | undefined> {
        const [bn] = await this.deps.sendAuth([{ method: 'eth_blockNumber' }]);
        if (isRpcError(bn)) return undefined;
        const head = parseQuantityToNumber(bn.result);
        if (head === undefined || head < this.deps.genesis) return undefined;
        const f = Math.max(this.deps.genesis, head - this.depth);
        const [blk] = await this.deps.sendAuth([
            { method: 'eth_getBlockByNumber', params: ['0x' + f.toString(16), false] },
        ]);
        if (isRpcError(blk)) return undefined;
        const ref = parseBlockRef(blk.result);
        // the canonical lookup must answer the requested height
        if (ref === undefined || ref.height !== f) return undefined;
        return ref;
    }

    private async adopt(mode: FinalityMode, cand: ParsedBlockRef): Promise<FinalitySnapshot | undefined> {
        const prev = this.snap;
        if (prev && cand.height < prev.F) {
            // never roll F back on a lagging/odd checkpoint
            return this.snap;
        }
        if (prev && cand.height === prev.F && cand.hash !== prev.hash) {
            this.generation = this.deps.onConflict(
                `finalized hash conflict at ${prev.F}: ${prev.hash} != ${cand.hash}`);
            this.snap = this.checkpoint(mode, cand.height, cand.hash);
            this.deps.logger.error(`finalized checkpoint conflict, generation -> ${this.generation}`);
            return this.snap;
        }
        if (prev && cand.height > prev.F) {
            const check = await this.verifyAncestor(prev.F, prev.hash);
            if (check === 'conflict') {
                this.generation = this.deps.onConflict(
                    `authority ancestry check failed at ${prev.F}`);
                this.snap = this.checkpoint(mode, cand.height, cand.hash);
                this.deps.logger.error(`finalized ancestry conflict, generation -> ${this.generation}`);
                return this.snap;
            }
            if (check === 'unavailable') {
                // no evidence either way: do not advance F, do not refresh
                // freshness — keep the last verified snapshot as-is
                return this.snap;
            }
        }
        this.snap = this.checkpoint(mode, cand.height, cand.hash);
        return this.snap;
    }

    private async verifyAncestor(height: number, hash: string): Promise<AncestorCheck> {
        let reply;
        try {
            [reply] = await this.deps.sendAuth([
                { method: 'eth_getBlockByNumber', params: ['0x' + height.toString(16), false] },
            ]);
        } catch {
            return 'unavailable';
        }
        if (isRpcError(reply)) return 'unavailable';
        const ref = parseBlockRef(reply.result);
        // only a well-formed block at the exact height with a DIFFERENT hash is
        // reorg evidence; null/malformed/wrong-height means the authority's
        // view is incomplete or broken — carry no information, never fence
        if (ref === undefined || ref.height !== height) return 'unavailable';
        return ref.hash === hash ? 'match' : 'conflict';
    }
}
