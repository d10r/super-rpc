// Internal log-engine types. The durable contract lives in model.ts; these
// shapes are planning/validation internals owned by Logs only.

import type { Cell } from './model';

/** Explicit wildcard key for a coverage dimension; never a real address/topic. */
export const WILDCARD = '*';

/** Positional topic alternative set: null = wildcard for that slot. */
export type TopicAlt = string[] | null;

export type SelectorKind = 'numeric' | 'blockHash' | 'moving' | 'invalid';

/** Validated eth_getLogs filter in canonical form. */
export interface ParsedFilter {
    kind: 'numeric' | 'blockHash';
    /** Present only for kind==='blockHash'. */
    blockHash?: string;
    /** Present only for kind==='numeric' (normalized to concrete heights). */
    fromBlock?: number;
    toBlock?: number;
    /** Lowercased deduped addresses; empty = unrestricted. */
    addresses: string[];
    /** Positional topics, length preserved, lowercase; null = wildcard slot. */
    topics: TopicAlt[];
    /** Original filter object, for verbatim forwarding. */
    raw: Record<string, unknown>;
}

/** Requested cell set derived from a ParsedFilter (concrete keys or '*'). */
export interface CellSet {
    addresses: string[]; // ['*'] when unrestricted
    topic0s: string[];   // ['*'] when position 0 is unrestricted
}

/** Exact upstream unit: one interval x address set x topic0 set for one bucket. */
export interface Rectangle {
    bucket: number;
    lo: number;
    hi: number;
    /** ['*'] => omit address upstream. Never empty. */
    addresses: string[];
    /** ['*'] => omit topics upstream. Never empty. */
    topic0s: string[];
    /** Cells this fetch proves coverage for (product, '*' tags included). */
    cells: Cell[];
}

/** Learned per-source provider caps; shrink on observed limit errors. */
export interface SourceLimits {
    maxAddresses: number;
    maxTopics: number;
    maxRange: number;
    maxBatch: number;
}

export class LogFilterError extends Error {
    readonly code = -32602;
    constructor(message: string) {
        super(message);
        this.name = 'LogFilterError';
    }
}

/** Upstream data failed validation or contradicted canonical pointers. */
export class LogDataError extends Error {
    readonly code = -32603;
    constructor(message: string) {
        super(message);
        this.name = 'LogDataError';
    }
}

/** Cached and fetched content disagree at the same canonical key. */
export class LogConsistencyError extends LogDataError {
    constructor(message: string) {
        super(message);
        this.name = 'LogConsistencyError';
    }
}

export function cellKey(c: Cell): string {
    return `${c.address}|${c.topic0}`;
}
