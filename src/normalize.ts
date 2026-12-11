// Normalization for deterministic point queries (docs/ARCHITECTURE.md §5).
// Produces a stable semantic key per call: hex bytes lowercased, quantities
// canonicalized to minimal 0x form ("0x0" for zero), object keys sorted,
// arrays preserved in order. The block selector is parsed out separately and
// EXCLUDED from the key so numeric/tag/hash spellings of the same canonical
// target coalesce — the router appends '@' + resolved canonical hash.

export type BlockTag = 'latest' | 'pending' | 'safe' | 'finalized' | 'earliest';

export type BlockSelector =
    | { kind: 'tag'; tag: BlockTag }
    | { kind: 'height'; height: number }
    | { kind: 'hash'; hash: string; requireCanonical: boolean };

export interface NormalizedCall {
    // deterministic semantic key over normalized NON-selector params
    key: string;
    // params safe to forward; when bypassCache is set this is the original
    // verbatim params — nothing may be dropped or rewritten on the wire
    params: unknown[];
    selector?: BlockSelector;
    selectorIndex?: number;
    txHash?: string;
    // bypass all caching (unsupported fields/overrides/extensions present)
    bypassCache?: boolean;
    bypassReason?: string;
}

export type NormalizeResult =
    | { ok: true; value: NormalizedCall }
    | { ok: false };

const TAGS = new Set(['latest', 'pending', 'safe', 'finalized', 'earliest']);

export function isHex(s: unknown): s is string {
    return typeof s === 'string' && /^0x[0-9a-fA-F]*$/.test(s);
}

function isBytesN(s: unknown, n: number): s is string {
    return isHex(s) && s.length === 2 + 2 * n;
}

const isAddress = (s: unknown): s is string => isBytesN(s, 20);
const isHash32 = (s: unknown): s is string => isBytesN(s, 32);

const lowerHex = (s: string): string => s.toLowerCase();

const hasOwn = (o: object, k: string): boolean => Object.prototype.hasOwnProperty.call(o, k);

// Minimal canonical quantity: bigint -> hex without leading zeros.
export function normalizeQuantity(v: unknown): string | undefined {
    if (typeof v === 'number') {
        if (!Number.isInteger(v) || v < 0 || !Number.isSafeInteger(v)) return undefined;
        return '0x' + v.toString(16);
    }
    if (typeof v === 'string' && /^0x[0-9a-fA-F]+$/.test(v)) {
        return '0x' + BigInt(v).toString(16);
    }
    return undefined;
}

export function parseQuantityToNumber(v: unknown): number | undefined {
    const q = normalizeQuantity(v);
    if (q === undefined) return undefined;
    const n = BigInt(q);
    if (n > BigInt(Number.MAX_SAFE_INTEGER)) return undefined;
    return Number(n);
}

export interface ParsedSelector {
    sel: BlockSelector;
    // selector object carried unmodeled extension fields: forward verbatim,
    // never cache
    bypass?: boolean;
}

// hashCapable: methods whose bare-string selector may be a 32-byte hash
// (BlockNumberOrHash); a 66-char 0x string is a hash, never a quantity.
export function parseBlockSelector(v: unknown, hashCapable?: boolean): ParsedSelector | undefined {
    if (v === undefined || v === null) return { sel: { kind: 'tag', tag: 'latest' } };
    if (typeof v === 'number') {
        const n = parseQuantityToNumber(v);
        return n === undefined ? undefined : { sel: { kind: 'height', height: n } };
    }
    if (typeof v === 'string') {
        const t = v.toLowerCase();
        if (TAGS.has(t)) return { sel: { kind: 'tag', tag: t as BlockTag } };
        if (hashCapable && isHash32(v)) {
            return { sel: { kind: 'hash', hash: lowerHex(v), requireCanonical: false } };
        }
        const q = normalizeQuantity(v);
        if (q !== undefined) {
            const n = parseQuantityToNumber(v);
            if (n === undefined) return undefined;
            return { sel: { kind: 'height', height: n } };
        }
        if (isHash32(v)) return { sel: { kind: 'hash', hash: lowerHex(v), requireCanonical: false } };
        return undefined;
    }
    if (typeof v === 'object') {
        const o = v as Record<string, unknown>;
        const hasHash = hasOwn(o, 'blockHash');
        const hasNum = hasOwn(o, 'blockNumber');
        // EIP-1898 selectors carry exactly one of blockHash/blockNumber
        if (hasHash === hasNum) return undefined;
        if (hasNum) {
            const n = parseQuantityToNumber(o.blockNumber);
            if (n === undefined) return undefined;
            // EIP-1898 number objects carry no requireCanonical; any extra
            // field is unmodeled -> forward verbatim, never cache.
            const bypass = Object.keys(o).some(k => k !== 'blockNumber');
            return { sel: { kind: 'height', height: n }, bypass: bypass || undefined };
        }
        if (typeof o.blockHash !== 'string' || !isHash32(o.blockHash)) return undefined;
        if (hasOwn(o, 'requireCanonical') && typeof o.requireCanonical !== 'boolean') return undefined;
        const bypass = Object.keys(o).some(k => k !== 'blockHash' && k !== 'requireCanonical');
        return {
            sel: {
                kind: 'hash',
                hash: lowerHex(o.blockHash),
                requireCanonical: o.requireCanonical === true,
            },
            bypass: bypass || undefined,
        };
    }
    return undefined;
}

// Deterministic stringify: object keys sorted recursively, array order kept.
export function stableStringify(v: unknown): string {
    if (v === null || typeof v !== 'object') return JSON.stringify(v);
    if (Array.isArray(v)) return '[' + v.map(stableStringify).join(',') + ']';
    const keys = Object.keys(v).sort();
    const parts: string[] = [];
    for (const k of keys) {
        const val = (v as Record<string, unknown>)[k];
        if (val === undefined) continue;
        parts.push(JSON.stringify(k) + ':' + stableStringify(val));
    }
    return '{' + parts.join(',') + '}';
}

function normalizeValue(v: unknown): unknown {
    if (isHex(v)) return lowerHex(v);
    if (Array.isArray(v)) return v.map(normalizeValue);
    if (v !== null && typeof v === 'object') {
        const out: Record<string, unknown> = {};
        for (const k of Object.keys(v).sort()) {
            if (k === '__proto__') continue; // never materialize proto keys
            const val = (v as Record<string, unknown>)[k];
            if (val !== undefined) out[k] = normalizeValue(val);
        }
        return out;
    }
    return v;
}

// eth_call transaction envelope: normalize known fields, preserve presence,
// mark bypass on unmodeled extension fields.
const CALL_QUANTITY_FIELDS = new Set(['gas', 'gasPrice', 'value', 'maxFeePerGas', 'maxPriorityFeePerGas', 'nonce', 'chainId', 'type']);
const CALL_BYTES_FIELDS = new Set(['data', 'input']);
const CALL_ADDRESS_FIELDS = new Set(['from', 'to']);
const CALL_KNOWN = new Set([...CALL_QUANTITY_FIELDS, ...CALL_BYTES_FIELDS, ...CALL_ADDRESS_FIELDS, 'accessList']);

interface NormalizedTx {
    obj: Record<string, unknown>;
    bypass: boolean;
    // data/input disagree: forward verbatim, do not collapse or execute the
    // altered call
    aliasConflict: boolean;
}

function normalizeCallObject(tx: Record<string, unknown>): NormalizedTx {
    const out: Record<string, unknown> = {};
    let bypass = false;
    let aliasConflict = false;
    for (const k of Object.keys(tx).sort()) {
        if (k === '__proto__') { bypass = true; continue; }
        const v = tx[k];
        if (v === undefined) continue;
        if (!CALL_KNOWN.has(k)) {
            out[k] = normalizeValue(v);
            bypass = true;
            continue;
        }
        if (CALL_ADDRESS_FIELDS.has(k)) {
            // malformed shapes are forwarded verbatim (never rewritten —
            // lowercasing a non-hex string would ALTER the call), and the
            // envelope is marked unkeyable so nothing is cached.
            if (v === null) out[k] = v;
            else if (isHex(v)) out[k] = lowerHex(v);
            else { out[k] = v; bypass = true; }
        } else if (CALL_QUANTITY_FIELDS.has(k)) {
            const q = normalizeQuantity(v);
            out[k] = q !== undefined ? q : v;
            if (q === undefined) bypass = true;
        } else if (CALL_BYTES_FIELDS.has(k)) {
            if (isHex(v)) out[k] = lowerHex(v);
            else { out[k] = v; bypass = true; }
        } else if (k === 'accessList') {
            if (Array.isArray(v)) out[k] = normalizeValue(v);
            else { out[k] = v; bypass = true; }
        }
    }
    if (hasOwn(out, 'data') && hasOwn(out, 'input')) {
        if (out.data !== out.input) {
            aliasConflict = true;
            bypass = true;
        } else {
            // agreed aliases collapse to the canonical field
            delete out.input;
        }
    } else if (hasOwn(out, 'input')) {
        out.data = out.input;
        delete out.input;
    }
    return { obj: out, bypass, aliasConflict };
}

// Methods carrying a block selector, and how many params they may take.
// hashBare: a bare 32-byte hex selector is a hash (BlockNumberOrHash).
// hashOnly: the method's selector parameter is a 32-byte hash per spec —
// numeric/tag spellings are invalid params, NOT heights to be resolved.
const SELECTOR_METHODS: Record<string, { index: number; maxParams: number; hashBare?: boolean; hashOnly?: boolean }> = {
    eth_call: { index: 1, maxParams: 3 },
    eth_estimateGas: { index: 1, maxParams: 3 },
    eth_getCode: { index: 1, maxParams: 2 },
    eth_getStorageAt: { index: 2, maxParams: 3 },
    eth_getBalance: { index: 1, maxParams: 2 },
    eth_getTransactionCount: { index: 1, maxParams: 2 },
    eth_getBlockByNumber: { index: 0, maxParams: 2 },
    eth_getBlockByHash: { index: 0, maxParams: 2, hashBare: true, hashOnly: true },
    eth_getBlockReceipts: { index: 0, maxParams: 1, hashBare: true },
    eth_getBlockTransactionCountByNumber: { index: 0, maxParams: 1 },
    eth_getBlockTransactionCountByHash: { index: 0, maxParams: 1, hashBare: true, hashOnly: true },
};

export function normalizeCall(method: string, params: unknown[] | undefined): NormalizeResult {
    const p = params ?? [];

    if (method === 'eth_getTransactionReceipt' || method === 'eth_getTransactionByHash') {
        if (p.length !== 1 || !isHash32(p[0])) return { ok: false };
        const norm = [lowerHex(p[0] as string)];
        return { ok: true, value: { key: stableStringify(norm), params: norm, txHash: lowerHex(p[0] as string) } };
    }

    const spec = hasOwn(SELECTOR_METHODS, method) ? SELECTOR_METHODS[method] : undefined;

    if (spec === undefined) {
        // no modeled selector: normalize generically, durable-ineligible.
        // Only keyable when every arg normalizes cleanly; unknown methods are
        // bypass anyway.
        const norm = p.map(normalizeValue);
        return { ok: true, value: { key: stableStringify(norm), params: norm, bypassCache: true } };
    }

    if (p.length === 0 || p.length > spec.maxParams) return { ok: false };
    if (p.length <= spec.index) {
        // selector omitted entirely -> default tag; valid for state methods
        if (spec.index === 0) return { ok: false };
    }

    const out: unknown[] = p.map(normalizeValue);
    const parsed = parseBlockSelector(p[spec.index], spec.hashBare);
    if (parsed === undefined) return { ok: false };
    const selector = parsed.sel;
    // hash-only methods take a 32-byte hash, nothing else — a numeric or tag
    // spelling is a client error, never a height to resolve and cache under.
    if (spec.hashOnly && selector.kind !== 'hash') return { ok: false };

    let bypass = parsed.bypass === true;
    let bypassReason: string | undefined = parsed.bypass ? 'selector extension fields' : undefined;

    if (method === 'eth_call' || method === 'eth_estimateGas') {
        const tx = p[0];
        if (tx === null || typeof tx !== 'object' || Array.isArray(tx)) return { ok: false };
        const { obj, bypass: b, aliasConflict } = normalizeCallObject(tx as Record<string, unknown>);
        out[0] = obj;
        if (b) { bypass = true; bypassReason = aliasConflict ? 'data/input disagree' : 'unmodeled call fields'; }
        if (p.length > 2) { bypass = true; bypassReason = 'state overrides'; }
    }
    if (method === 'eth_getStorageAt') {
        if (!isAddress(p[0])) return { ok: false };
        // slot: quantity or 32-byte datum -> canonical minimal quantity
        const slot = normalizeQuantity(p[1]);
        if (slot !== undefined) out[1] = slot;
        else if (isBytesN(p[1], 32)) out[1] = '0x' + BigInt(p[1] as string).toString(16);
        else if (typeof p[1] === 'string' && isHex(p[1])) out[1] = lowerHex(p[1]);
        else return { ok: false };
    }
    if (method === 'eth_getBlockByNumber' || method === 'eth_getBlockByHash') {
        if (p.length > 1 && typeof p[1] !== 'boolean') return { ok: false };
    }
    if (method === 'eth_getCode' || method === 'eth_getBalance' || method === 'eth_getTransactionCount') {
        if (!isAddress(p[0])) return { ok: false };
    }

    // Selector is EXCLUDED from the durable key: numeric/tag/hash spellings
    // coalesce once resolved to a canonical hash ('@'+hash appended by caller).
    const keyParams = out.map((v, i) => (i === spec.index ? null : v));
    const key = stableStringify(keyParams);
    // Bypassing calls keep the client's verbatim params — never execute or
    // forward a rewritten envelope.
    const forward = bypass ? p : out;
    return {
        ok: true,
        value: {
            key,
            params: forward,
            selector,
            selectorIndex: spec.index,
            bypassCache: bypass || undefined,
            bypassReason,
        },
    };
}

// Rebuild the wire selector for a resolved canonical target. `form` picks the
// provider's supported spelling when translating to a pinned hash/number.
// 'number' translation is only sound where the provider's canonical view at
// that height is already certified — callers must never substitute a bare
// number on a provider whose hash-at-height was not verified.
export function selectorWire(sel: BlockSelector, resolved?: { height: number; hash: string }, form?: 'eip1898' | 'number' | 'hash'): unknown {
    if (resolved) {
        if (form === 'number') return '0x' + resolved.height.toString(16);
        if (form === 'hash') return resolved.hash;
        const w: Record<string, unknown> = { blockHash: resolved.hash };
        if (sel.kind === 'hash' && sel.requireCanonical) w.requireCanonical = true;
        return w;
    }
    switch (sel.kind) {
        case 'tag': return sel.tag;
        case 'height': return '0x' + sel.height.toString(16);
        case 'hash': return { blockHash: sel.hash, ...(sel.requireCanonical ? { requireCanonical: true } : {}) };
    }
}
