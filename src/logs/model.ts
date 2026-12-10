/**
 * Log coverage model shared between Logs (owner) and Storage.
 * These shapes are the durable contract; storage maps them to SQLite rows.
 */

/** One coverage cell key: address|'*' x topic0|'*'. '*' is an explicit wildcard tag, never a real value. */
export interface Cell {
    /** '0x'-prefixed lowercase hex address, or '*'. */
    address: string;
    /** '0x'-prefixed lowercase hex event signature, or '*'. */
    topic0: string;
}

/** Inclusive height interval. */
export interface Interval {
    lo: number;
    hi: number;
}

/** A proven coverage interval: every canonical log in [lo,hi] matching the cell is stored. */
export type Coverage = Cell & Interval;

export interface LogRow {
    height: number;
    /** Canonical block-global logIndex. */
    index: number;
    blockHash: string;
    address: string;
    topic0: string | null;
    value: Record<string, unknown>;
}
