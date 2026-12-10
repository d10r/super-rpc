// Coverage planning: interval arithmetic, grid bucketing, exact rectangle
// packing and limit-driven pre-chunking. Pure functions, no I/O.

import { Cell, Coverage, Interval } from './model';
import { cellKey, Rectangle, SourceLimits, WILDCARD } from './types';

export function clipInterval(iv: Interval, lo: number, hi: number): Interval | null {
    const l = Math.max(iv.lo, lo);
    const h = Math.min(iv.hi, hi);
    return l <= h ? { lo: l, hi: h } : null;
}

/** Merge overlapping and adjacent inclusive intervals. */
export function mergeIntervals(ivs: Iterable<Interval>): Interval[] {
    const sorted = [...ivs].sort((a, b) => a.lo - b.lo || a.hi - b.hi);
    const out: Interval[] = [];
    for (const iv of sorted) {
        const last = out[out.length - 1];
        if (last && iv.lo <= last.hi + 1) {
            if (iv.hi > last.hi) last.hi = iv.hi;
        } else {
            out.push({ lo: iv.lo, hi: iv.hi });
        }
    }
    return out;
}

/** base \ cut, both treated as sets of inclusive intervals. */
export function subtractIntervals(base: Interval[], cut: Interval[]): Interval[] {
    const cutters = mergeIntervals(cut);
    const out: Interval[] = [];
    for (const b of mergeIntervals(base)) {
        let cur = b.lo;
        for (const c of cutters) {
            if (c.hi < cur) continue;
            if (c.lo > b.hi) break;
            if (c.lo > cur) out.push({ lo: cur, hi: c.lo - 1 });
            cur = Math.max(cur, c.hi + 1);
            if (cur > b.hi) break;
        }
        if (cur <= b.hi) out.push({ lo: cur, hi: b.hi });
    }
    return out;
}

export function intersectIntervals(a: Interval[], b: Interval[]): Interval[] {
    const out: Interval[] = [];
    const xs = mergeIntervals(a);
    const ys = mergeIntervals(b);
    let i = 0;
    let j = 0;
    while (i < xs.length && j < ys.length) {
        const lo = Math.max(xs[i].lo, ys[j].lo);
        const hi = Math.min(xs[i].hi, ys[j].hi);
        if (lo <= hi) out.push({ lo, hi });
        if (xs[i].hi < ys[j].hi) i++;
        else j++;
    }
    return out;
}

export function bucketOf(height: number, width: number): number {
    return Math.floor(height / width);
}

export function bucketRange(k: number, width: number): Interval {
    return { lo: k * width, hi: (k + 1) * width - 1 };
}

/**
 * Coverage for cell (a,t) may be stored at any superset granularity:
 * (a,t), (a,*), (*,t), (*,*). Returns the lookup keys for one cell.
 */
export function coverageKeysFor(cell: Cell): string[] {
    const keys = new Set<string>();
    for (const a of [cell.address, WILDCARD]) {
        for (const t of [cell.topic0, WILDCARD]) {
            keys.add(cellKey({ address: a, topic0: t }));
        }
    }
    return [...keys];
}

/** All cell keys a read must fetch so every requested cell's coverage is found. */
export function readKeysFor(cells: Cell[]): Cell[] {
    const seen = new Map<string, Cell>();
    for (const c of cells) {
        for (const a of [c.address, WILDCARD]) {
            for (const t of [c.topic0, WILDCARD]) {
                const cell = { address: a, topic0: t };
                seen.set(cellKey(cell), cell);
            }
        }
    }
    return [...seen.values()];
}

/** An in-flight reservation: promised coverage under cellKey. Superset
 *  granularity reservations (e.g. (*,T)) cover narrower requested cells. */
export interface ReservedRegion {
    cellKey: string;
    intervals: Interval[];
    /** Opaque caller tag (e.g. flight) identifying the owner. */
    tag?: unknown;
}

export interface CellPlan {
    cell: Cell;
    /** Still-needed intervals already promised by in-flight fills. */
    promised: Interval[];
    /** Intervals this caller must fetch itself. */
    fetch: Interval[];
    /** Reservations backing `promised`. */
    deps: ReservedRegion[];
}

/**
 * For one bucket: subtract committed coverage (all superset granularities) and
 * in-flight reservations (also via superset cell keys) from the widened
 * domain, per requested cell.
 */
export function planBucketCells(
    domain: Interval,
    cells: Cell[],
    coverage: Coverage[],
    reservations: ReservedRegion[],
): CellPlan[] {
    const coveredByKey = new Map<string, Interval[]>();
    for (const cov of coverage) {
        const key = cellKey(cov);
        const list = coveredByKey.get(key) ?? [];
        list.push({ lo: cov.lo, hi: cov.hi });
        coveredByKey.set(key, list);
    }
    return cells.map(cell => {
        const keys = coverageKeysFor(cell);
        const covered: Interval[] = [];
        for (const key of keys) {
            const list = coveredByKey.get(key);
            if (list) covered.push(...list);
        }
        const matches: ReservedRegion[] = [];
        const reserved: Interval[] = [];
        for (const r of reservations) {
            if (keys.includes(r.cellKey)) {
                reserved.push(...r.intervals);
                matches.push(r);
            }
        }
        const uncovered = subtractIntervals([domain], covered);
        const promised = intersectIntervals(uncovered, reserved);
        const fetch = subtractIntervals(uncovered, reserved);
        const deps = matches.filter(
            r => intersectIntervals(r.intervals, uncovered).length > 0,
        );
        return { cell, promised, fetch, deps };
    });
}

function intervalsSignature(ivs: Interval[]): string {
    return ivs.map(i => `${i.lo}-${i.hi}`).join(',');
}

function productCells(addresses: string[], topic0s: string[]): Cell[] {
    const out: Cell[] = [];
    for (const a of addresses) {
        for (const t of topic0s) {
            out.push({ address: a, topic0: t });
        }
    }
    return out;
}

/**
 * Pack per-cell missing intervals into exact rectangles: group cells by their
 * identical missing-interval set, then factor each interval's cell group into
 * address-set x topic-set products (addresses sharing their topic set merge).
 * Never fetches a cell pair that is covered or unrequested; a '*' address or
 * topic dimension only appears when a '*' cell was actually requested.
 */
export function packRectangles(bucket: number, plans: CellPlan[]): Rectangle[] {
    const bySignature = new Map<string, { intervals: Interval[]; cells: Cell[] }>();
    for (const p of plans) {
        if (p.fetch.length === 0) continue;
        const sig = intervalsSignature(p.fetch);
        const group = bySignature.get(sig) ?? { intervals: p.fetch, cells: [] };
        group.cells.push(p.cell);
        bySignature.set(sig, group);
    }
    const rects: Rectangle[] = [];
    for (const group of bySignature.values()) {
        const topicSetByAddr = new Map<string, Set<string>>();
        for (const c of group.cells) {
            const set = topicSetByAddr.get(c.address) ?? new Set<string>();
            set.add(c.topic0);
            topicSetByAddr.set(c.address, set);
        }
        const addrsByTopicSet = new Map<string, { topics: string[]; addrs: string[] }>();
        for (const [addr, topics] of topicSetByAddr) {
            const tset = [...topics].sort();
            const key = tset.join('|');
            const e = addrsByTopicSet.get(key) ?? { topics: tset, addrs: [] };
            e.addrs.push(addr);
            addrsByTopicSet.set(key, e);
        }
        for (const iv of group.intervals) {
            for (const { topics, addrs } of addrsByTopicSet.values()) {
                const addresses = [...addrs].sort();
                rects.push({
                    bucket,
                    lo: iv.lo,
                    hi: iv.hi,
                    addresses,
                    topic0s: topics,
                    cells: productCells(addresses, topics),
                });
            }
        }
    }
    return rects;
}

/** Pre-chunk a rectangle under learned provider caps (exact cell partition). */
export function chunkRectangle(rect: Rectangle, limits: SourceLimits): Rectangle[] {
    const ranges: Interval[] = [];
    if (rect.hi - rect.lo + 1 <= limits.maxRange) {
        ranges.push({ lo: rect.lo, hi: rect.hi });
    } else {
        for (let lo = rect.lo; lo <= rect.hi; lo += limits.maxRange) {
            ranges.push({ lo, hi: Math.min(rect.hi, lo + limits.maxRange - 1) });
        }
    }
    const addrSets: string[][] = [];
    if (rect.addresses[0] === WILDCARD || rect.addresses.length <= limits.maxAddresses) {
        addrSets.push(rect.addresses);
    } else {
        for (let i = 0; i < rect.addresses.length; i += limits.maxAddresses) {
            addrSets.push(rect.addresses.slice(i, i + limits.maxAddresses));
        }
    }
    const topicSets: string[][] = [];
    if (rect.topic0s[0] === WILDCARD || rect.topic0s.length <= limits.maxTopics) {
        topicSets.push(rect.topic0s);
    } else {
        for (let i = 0; i < rect.topic0s.length; i += limits.maxTopics) {
            topicSets.push(rect.topic0s.slice(i, i + limits.maxTopics));
        }
    }
    const out: Rectangle[] = [];
    for (const r of ranges) {
        for (const a of addrSets) {
            for (const t of topicSets) {
                out.push({
                    bucket: rect.bucket,
                    lo: r.lo,
                    hi: r.hi,
                    addresses: a,
                    topic0s: t,
                    cells: productCells(a, t),
                });
            }
        }
    }
    return out;
}

/** Build the upstream eth_getLogs params for a rectangle ('*' dims omitted). */
export function rectangleToFilter(rect: {
    lo: number;
    hi: number;
    addresses: string[];
    topic0s: string[];
}): Record<string, unknown> {
    const filter: Record<string, unknown> = {
        fromBlock: '0x' + rect.lo.toString(16),
        toBlock: '0x' + rect.hi.toString(16),
    };
    if (rect.addresses[0] !== WILDCARD) {
        filter.address = rect.addresses.length === 1 ? rect.addresses[0] : rect.addresses;
    }
    if (rect.topic0s[0] !== WILDCARD) {
        filter.topics = [rect.topic0s.length === 1 ? rect.topic0s[0] : rect.topic0s];
    }
    return filter;
}
