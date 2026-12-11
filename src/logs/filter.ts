// EVM log-filter semantics: validation, canonicalization, positional matching,
// canonical log-row validation, dedup and ordering. Mirrors the Geth parser.

import { LogRow } from './model';
import {
    CellSet,
    LogConsistencyError,
    LogDataError,
    LogFilterError,
    ParsedFilter,
    SelectorKind,
    TopicAlt,
    WILDCARD,
} from './types';

const HEX = /^0x[0-9a-fA-F]*$/;
const HEX_ADDRESS = /^0x[0-9a-fA-F]{40}$/;
const HEX_32 = /^0x[0-9a-fA-F]{64}$/;
const MOVING_TAGS: Record<string, true> = {
    latest: true, pending: true, safe: true, finalized: true,
};
const QUANTITY = /^0x(?:0|[1-9a-fA-F][0-9a-fA-F]*)$/;

export function isHexQuantity(v: unknown): v is string {
    return typeof v === 'string' && QUANTITY.test(v);
}

export function quantityToNumber(v: unknown): number | undefined {
    if (typeof v === 'number') {
        return Number.isSafeInteger(v) && v >= 0 ? v : undefined;
    }
    if (typeof v === 'string' && QUANTITY.test(v)) {
        const n = Number(v);
        return Number.isSafeInteger(n) ? n : undefined;
    }
    return undefined;
}

export function toQuantity(n: number): string {
    return '0x' + n.toString(16);
}

function isHash32(v: unknown): v is string {
    return typeof v === 'string' && HEX_32.test(v);
}

function isAddress(v: unknown): v is string {
    return typeof v === 'string' && HEX_ADDRESS.test(v);
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
    return typeof v === 'object' && v !== null && !Array.isArray(v);
}

function isData(v: unknown): v is string {
    return typeof v === 'string' && HEX.test(v) && (v.length - 2) % 2 === 0;
}

type BoundClass = 'numeric' | 'moving' | 'invalid';

function classifyBound(v: unknown, present: boolean): BoundClass {
    if (!present || v === undefined || v === null) {
        // Omitted bounds default to 'latest' in upstream semantics.
        return 'moving';
    }
    if (typeof v === 'string') {
        // 'earliest' is provider-relative under pruning: forward verbatim like
        // the moving tags instead of pinning it to configured genesis.
        if (Object.prototype.hasOwnProperty.call(MOVING_TAGS, v) || v === 'earliest') {
            return 'moving';
        }
        if (isHexQuantity(v)) return 'numeric';
        return 'invalid';
    }
    return quantityToNumber(v) !== undefined ? 'numeric' : 'invalid';
}

/** Cheap selector classification used by routing to decide the durable bypass. */
export function logsSelectorKind(filter: unknown): SelectorKind {
    if (!isPlainObject(filter)) return 'invalid';
    const hasFrom = 'fromBlock' in filter;
    const hasTo = 'toBlock' in filter;
    if ('blockHash' in filter && filter.blockHash !== undefined) {
        if (hasFrom || hasTo) return 'invalid'; // rejected combination
        return isHash32(filter.blockHash) ? 'blockHash' : 'invalid';
    }
    const a = classifyBound(filter.fromBlock, hasFrom);
    const b = classifyBound(filter.toBlock, hasTo);
    if (a === 'invalid' || b === 'invalid') return 'invalid';
    if (a === 'moving' || b === 'moving') return 'moving';
    return 'numeric';
}

function parseAddresses(v: unknown): string[] {
    if (v === undefined || v === null) return [];
    const list = Array.isArray(v) ? v : [v];
    const out = new Set<string>();
    for (const item of list) {
        if (!isAddress(item)) throw new LogFilterError('invalid address in filter');
        out.add(item.toLowerCase());
    }
    return [...out].sort();
}

function parseTopics(v: unknown): TopicAlt[] {
    if (v === undefined || v === null) return [];
    if (!Array.isArray(v)) throw new LogFilterError('topics must be an array');
    if (v.length > 4) throw new LogFilterError('too many topic positions');
    return v.map((slot): TopicAlt => {
        if (slot === null) return null;
        if (typeof slot === 'string') {
            if (!isHash32(slot)) throw new LogFilterError('invalid topic hash');
            return [slot.toLowerCase()];
        }
        if (Array.isArray(slot)) {
            // Geth: empty OR, or an OR containing null, is a wildcard slot.
            if (slot.length === 0 || slot.some(s => s === null)) return null;
            const set = new Set<string>();
            for (const s of slot) {
                if (typeof s !== 'string' || !isHash32(s)) {
                    throw new LogFilterError('invalid topic hash');
                }
                set.add(s.toLowerCase());
            }
            return [...set].sort();
        }
        throw new LogFilterError('invalid topic position');
    });
}


/**
 * Validate a standard eth_getLogs filter into canonical form.
 * Throws LogFilterError on malformed input; rejects moving selectors and
 * blockHash combinations (callers route those to the bypass/verbatim paths).
 */
const ALLOWED_FIELDS: Record<string, true> = {
    fromBlock: true, toBlock: true, blockHash: true, address: true, topics: true,
};

export function parseFilter(filter: unknown): ParsedFilter {
    if (!isPlainObject(filter)) {
        throw new LogFilterError('eth_getLogs filter must be an object');
    }
    for (const key of Object.keys(filter)) {
        if (!Object.prototype.hasOwnProperty.call(ALLOWED_FIELDS, key)) {
            // Reflect only a redacted field name: the key is caller-supplied
            // and this message is returned verbatim in the JSON-RPC error.
            const safe = key.replace(/[^\w.-]/g, '').slice(0, 32);
            throw new LogFilterError(safe ? `unsupported filter field: ${safe}` : 'unsupported filter field');
        }
    }
    const addresses = parseAddresses(filter.address);
    const topics = parseTopics(filter.topics);
    const kind = logsSelectorKind(filter);
    if (kind === 'invalid') {
        throw new LogFilterError('invalid block selector in filter');
    }
    if (kind === 'moving') {
        throw new LogFilterError('moving block selector');
    }
    if (kind === 'blockHash') {
        return {
            kind,
            blockHash: (filter.blockHash as string).toLowerCase(),
            addresses,
            topics,
            raw: filter,
        };
    }
    const fromBlock = quantityToNumber(filter.fromBlock);
    const toBlock = quantityToNumber(filter.toBlock);
    if (fromBlock === undefined || toBlock === undefined) {
        throw new LogFilterError('invalid block range');
    }
    if (fromBlock > toBlock) {
        throw new LogFilterError('fromBlock exceeds toBlock');
    }
    return { kind, fromBlock, toBlock, addresses, topics, raw: filter };
}

/** Requested coverage cells for a parsed filter ('*' per unrestricted dimension). */
export function filterCellSet(pf: ParsedFilter): CellSet {
    const addresses = pf.addresses.length > 0 ? pf.addresses : [WILDCARD];
    const t0 = pf.topics[0];
    const topic0s = t0 === null || t0 === undefined ? [WILDCARD] : t0;
    return { addresses, topic0s };
}

/**
 * Apply the ORIGINAL filter locally: positional topic slots AND together,
 * null/alternative slots OR, a log needs at least as many topics as the number
 * of provided positions.
 */
export function logMatches(
    pf: ParsedFilter,
    log: { height: number; blockHash: string; address: string; topics: string[] },
    bounds?: { lo: number; hi: number },
): boolean {
    if (pf.kind === 'blockHash') {
        if (log.blockHash.toLowerCase() !== pf.blockHash) return false;
    } else if (bounds) {
        if (log.height < bounds.lo || log.height > bounds.hi) return false;
    }
    if (pf.addresses.length > 0 && !pf.addresses.includes(log.address.toLowerCase())) {
        return false;
    }
    if (log.topics.length < pf.topics.length) return false;
    for (let i = 0; i < pf.topics.length; i++) {
        const alt = pf.topics[i];
        if (alt === null) continue;
        if (!alt.includes(log.topics[i].toLowerCase())) return false;
    }
    return true;
}

/** Row shape used while validating upstream responses. */
export interface RectPredicate {
    lo: number;
    hi: number;
    addresses: string[]; // ['*'] = unrestricted
    topic0s: string[];   // ['*'] = unrestricted
}

function requireQuantity(raw: Record<string, unknown>, field: string): number {
    const n = quantityToNumber(raw[field]);
    if (n === undefined) {
        throw new LogDataError(`log missing/invalid ${field}`);
    }
    return n;
}

/**
 * Validate one upstream log object and normalize it into a LogRow.
 * Any malformed field invalidates the whole child response (callers treat the
 * thrown LogDataError as a failed fill region, never partial admission).
 */
export function validateLogRow(raw: unknown, rect: RectPredicate): LogRow {
    if (!isPlainObject(raw)) throw new LogDataError('log entry is not an object');
    // Standard mined-log shape: removed is either absent or false; anything
    // else is not a durable row (pending/removed logs are never served here).
    if (raw.removed !== undefined && raw.removed !== false) {
        if (raw.removed === true) throw new LogDataError('log entry marked removed');
        throw new LogDataError('log has invalid removed flag');
    }

    const height = requireQuantity(raw, 'blockNumber');
    const index = requireQuantity(raw, 'logIndex');
    if (!isHash32(raw.blockHash)) {
        throw new LogDataError('log missing/invalid blockHash');
    }
    const blockHash = (raw.blockHash as string).toLowerCase();
    if (!isAddress(raw.address)) {
        throw new LogDataError('log missing/invalid address');
    }
    const address = raw.address.toLowerCase();
    if (!Array.isArray(raw.topics) || raw.topics.length > 4) {
        throw new LogDataError('log missing/invalid topics');
    }
    const topics = raw.topics.map(t => {
        if (typeof t !== 'string' || !isHash32(t)) {
            throw new LogDataError('log has invalid topic');
        }
        return t.toLowerCase();
    });
    if (!isData(raw.data)) {
        throw new LogDataError('log missing/invalid data');
    }
    const data = (raw.data as string).toLowerCase();
    const transactionIndex = requireQuantity(raw, 'transactionIndex');
    if (!isHash32(raw.transactionHash)) {
        throw new LogDataError('log missing/invalid transactionHash');
    }
    const transactionHash = (raw.transactionHash as string).toLowerCase();

    // Exact predicate check: the log must lie inside the queried rectangle.
    if (height < rect.lo || height > rect.hi) {
        throw new LogDataError('log outside requested range');
    }
    if (rect.addresses[0] !== WILDCARD && !rect.addresses.includes(address)) {
        throw new LogDataError('log address outside requested set');
    }
    if (rect.topic0s[0] !== WILDCARD) {
        const t0 = topics[0];
        if (t0 === undefined || !rect.topic0s.includes(t0)) {
            throw new LogDataError('log topic0 outside requested set');
        }
    }
    // Canonical stored/served value: lowercase hex, canonical quantities, the
    // standard mined fields only. Provider extras and casing variants cannot
    // create divergent payloads for the same canonical log, so in-memory dedup
    // and the storage payload compare agree on identity.
    const value: Record<string, unknown> = {
        address,
        topics,
        data,
        blockNumber: toQuantity(height),
        blockHash,
        transactionHash,
        transactionIndex: toQuantity(transactionIndex),
        logIndex: toQuantity(index),
        removed: false,
    };
    return {
        height,
        index,
        blockHash,
        address,
        topic0: topics[0] ?? null,
        value,
    };
}

/**
 * Canonical EVM layout: within a block, logIndex order must be consistent with
 * transactionIndex order where both are defined. Violations mean the upstream
 * index layout is incompatible with canonical dedup — invalid data.
 */
export function checkIndexLayout(rows: LogRow[]): void {
    let lastHeight = -1;
    let lastTx = -1;
    for (const row of rows) {
        const tx = row.value.transactionIndex;
        const txn = quantityToNumber(tx);
        if (row.height !== lastHeight) {
            lastHeight = row.height;
            lastTx = -1;
        }
        if (txn !== undefined) {
            if (txn < lastTx) {
                throw new LogDataError('non-canonical logIndex/transactionIndex layout');
            }
            lastTx = txn;
        }
    }
}

function logIdentity(row: LogRow): string {
    const v = row.value;
    const topics = Array.isArray(v.topics) ? (v.topics as unknown[]).map(String).join(',') : '';
    return [
        row.blockHash,
        String(v.transactionHash ?? ''),
        String(v.transactionIndex ?? ''),
        row.address,
        topics,
        String(v.data ?? ''),
    ].join('|');
}

/**
 * Sort by (height, index) and dedupe repeated keys. Same key with disagreeing
 * content is a consistency fault, never last-write-wins.
 */
export function dedupeSortRows(rows: LogRow[]): LogRow[] {
    const byKey = new Map<string, { row: LogRow; identity: string }>();
    for (const row of rows) {
        const key = `${row.height}:${row.index}`;
        const identity = logIdentity(row);
        const prev = byKey.get(key);
        if (prev) {
            if (prev.identity !== identity) {
                throw new LogConsistencyError(
                    `conflicting log content at height ${row.height} index ${row.index}`,
                );
            }
            continue;
        }
        byKey.set(key, { row, identity });
    }
    return [...byKey.values()]
        .map(e => e.row)
        .sort((a, b) => a.height - b.height || a.index - b.index);
}
