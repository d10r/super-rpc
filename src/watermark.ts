import { ClassifiedError } from './rpc';
import { Logger } from './logger';

// Per-capability retention watermarks (docs/ARCHITECTURE.md §6).
// A watermark is a routing bound, never proof of coverage: `earliest` is the
// lowest height with verified-positive probe evidence, `floor` the highest
// height with verified-negative evidence (contiguous-suffix model). Samples
// cannot rule out undiscovered holes; canaries bound the risk for logs and
// `archive_only` remains the opt-out.

export type Capability = 'blocks' | 'receipts' | 'logs' | 'state';

export type CapStatus = 'unknown' | 'bounded' | 'non_monotonic' | 'unsupported';

export interface CapState {
    status: CapStatus;
    // lowest height with positive evidence (inclusive); undefined = none yet
    earliest?: number;
    // highest height with negative evidence; everything <= floor is treated
    // as unavailable on primary
    floor: number;
    lastProbeAt: number;
    // spans where evidence contradicts availability; any range overlapping a
    // bad span is ineligible for primary at any height
    badSpans: Array<{ lo: number; hi: number }>;
}

export type RoutePick = 'primary' | 'archive';

export type CanaryVerdict = 'pass' | 'fail' | 'inconclusive';

const PROBE_STEPS_PER_ROUND = 2;
const CANARY_COUNT = 3;
const CANARY_RECHECK_MS = 60_000;
const CANARY_VALID_MS = 120_000;
// How far beside a preferred probe/canary height we scan for an untried
// candidate when earlier samples came back inconclusive.
const PROBE_SCAN_BOUND = 32;
const CANARY_SCAN_BOUND = 8;

// Nearest height to `target` inside [lo,hi] not in `tried`, expanding
// symmetrically (t, t+1, t-1, t+2, ...) up to `bound` offsets away.
function nearbyUntried(tried: ReadonlySet<number>, target: number, lo: number, hi: number, bound: number): number | undefined {
    for (let d = 0; d <= bound; d++) {
        const a = target + d;
        if (a >= lo && a <= hi && !tried.has(a)) return a;
        if (d > 0) {
            const b = target - d;
            if (b >= lo && b <= hi && !tried.has(b)) return b;
        }
    }
    return undefined;
}

// Minimal config the tracker needs — App normalizes these before handoff.
export interface WatermarkConfig {
    name: string;
    genesisBlock: number;
    primaryLogsMode: 'verified_watermark' | 'archive_only';
    primaryLogsFromBlock?: number;
    primaryLogsSafetyMargin: number;
    // canary timing overrides (ms); defaults are production cadence, tests go low
    primaryLogsCanaryRecheckMs?: number;
    primaryLogsCanaryValidMs?: number;
}

export class Watermarks {
    private readonly cfg: WatermarkConfig;
    private readonly logger: Logger;
    private readonly caps: Record<Capability, CapState>;
    private readonly hasPrimary: boolean;

    // called synchronously when log-serving trust in primary is revoked; the
    // caller bumps the persisted log namespace epoch so previously admitted
    // primary-derived coverage can never be served again. No debounce: a
    // delayed fence would leave freshly admitted suspect coverage usable.
    private readonly onLogsFence: () => void;

    // log canary state — gate starts CLOSED
    private canaryValidUntil = 0;        // gate open while now < this
    private lastCanaryRoundAt = 0;
    private canaryEvidence = new Set<number>(); // heights with evidential passes
    private canaryTried = new Set<number>();    // heights that came back inconclusive
    private probeTried = new Map<Capability, Set<number>>(); // inconclusive probe samples
    // primary must be canonically anchored at F AND unquarantined before ANY
    // finalized data routes to it
    private primaryUsable = false;

    constructor(cfg: WatermarkConfig, hasPrimary: boolean, logger: Logger, onLogsFence: () => void) {
        this.cfg = cfg;
        this.hasPrimary = hasPrimary;
        this.logger = logger;
        this.onLogsFence = onLogsFence;
        const mk = (): CapState => ({
            status: 'unknown', floor: cfg.genesisBlock - 1, lastProbeAt: 0, badSpans: [],
        });
        this.caps = { blocks: mk(), receipts: mk(), logs: mk(), state: mk() };
    }

    state(): Record<Capability, CapState> {
        return this.caps;
    }

    private spanBlocked(cap: Capability, lo: number, hi: number): boolean {
        return this.caps[cap].badSpans.some(s => s.hi >= lo && s.lo <= hi);
    }


    setPrimaryUsable(v: boolean): void {
        this.primaryUsable = v;
        if (!v) this.canaryValidUntil = 0;
    }

    // Route a point query at a canonical height. Volatile heights (>F) go to
    // primary; finality is handled by the caller.
    route(cap: Capability, height: number, F: number): RoutePick {
        if (!this.hasPrimary || !this.primaryUsable) return 'archive';
        if (height > F) return 'primary';
        const c = this.caps[cap];
        if (this.spanBlocked(cap, height, height)) return 'archive';
        if (c.status === 'bounded' && c.earliest !== undefined && height >= c.earliest) return 'primary';
        return 'archive';
    }

    get canaryOpen(): boolean {
        return Date.now() < this.canaryValidUntil;
    }

    // Lowest height eligible for primary log reads, or Infinity when primary
    // is not currently eligible at all (verified_watermark contract):
    // strictly above earliestLogsBlock + safetyMargin, at or above
    // primaryLogsFromBlock. Requires: dual anchored/usable, 'bounded' status
    // with a defined earliest (never 'unknown'), and the canary gate freshly
    // open. Known bad spans gate per-range in routeLogs.
    primaryLogsFloor(): number {
        const c = this.caps.logs;
        if (!this.hasPrimary || this.cfg.primaryLogsMode === 'archive_only' || !this.primaryUsable) return Infinity;
        if (c.status !== 'bounded' || c.earliest === undefined) return Infinity;
        if (!this.canaryOpen) return Infinity;
        const margin = this.cfg.primaryLogsSafetyMargin;
        const configured = this.cfg.primaryLogsFromBlock ?? 0;
        return Math.max(c.earliest + margin + 1, configured);
    }

    // Decide the whole-range source for a finalized [lo,hi] log rectangle.
    // A known-bad span overlapping the range vetoes primary regardless of the
    // watermark.
    routeLogs(lo: number, hi: number): RoutePick {
        if (this.spanBlocked('logs', lo, hi)) return 'archive';
        return lo >= this.primaryLogsFloor() ? 'primary' : 'archive';
    }

    // Record a classified upstream error for `cap` at a known height.
    // Returns true when log trust in primary was revoked.
    noteError(cap: Capability, cls: ClassifiedError, height?: number): boolean {
        const c = this.caps[cap];
        let fenced = false;
        if (cls.rethHint !== undefined) {
            // explicit Reth "earliest available N": everything below N is gone
            const newFloor = Math.max(c.floor, cls.rethHint - 1);
            if (newFloor > c.floor) {
                c.floor = newFloor;
                if (c.earliest !== undefined && c.earliest <= c.floor) c.earliest = undefined;
                this.logger.warn(`[${this.cfg.name}] ${cap}: Reth hint raised floor to ${c.floor}`);
                fenced = cap === 'logs';
            }
        } else if ((cls.kind === 'state_pruned' || cls.kind === 'history_unavailable') && height !== undefined) {
            // definite failure at a known height moves the lower bound past it
            if (height > c.floor) {
                c.floor = height;
                if (c.earliest !== undefined && height >= c.earliest) {
                    // failure at or above a known-good height: contiguous model
                    // broken, treat retention as irregular
                    c.status = 'non_monotonic';
                    c.earliest = undefined;
                    this.logger.warn(`[${this.cfg.name}] ${cap}: non-monotonic retention evidence at ${height}`);
                }
                fenced = cap === 'logs'; // tightening revokes primary-derived coverage
            }
        }
        if (fenced) this.fenceLogs();
        return fenced;
    }

    // An unexpected null / validated-empty / mismatched result on a known
    // existing object marks a failed span, not a numeric floor jump.
    noteFailedSpan(cap: Capability, lo: number, hi: number): void {
        const c = this.caps[cap];
        c.badSpans.push({ lo, hi });
        // bound the list: spans are routing hints, not a ledger — the oldest
        // are the least likely to still describe the provider
        if (c.badSpans.length > 256) c.badSpans.splice(0, c.badSpans.length - 256);
        if (c.earliest !== undefined && lo <= c.earliest && hi >= c.earliest) {
            c.earliest = undefined;
            c.status = 'non_monotonic';
        }
        if (cap === 'logs') this.fenceLogs();
    }

    // Positive probe evidence below/around the edge. Positive probes never
    // reopen 'non_monotonic' — only an explicit reset does. archive_only
    // networks never run log-retention probes (nextProbe vetoes them); the
    // guard here keeps stray calls from seeding a floor/earliest that would
    // make primary log reads look eligible.
    noteProbe(cap: Capability, height: number, ok: boolean): void {
        if (cap === 'logs' && this.cfg.primaryLogsMode === 'archive_only') return;
        const c = this.caps[cap];
        c.lastProbeAt = Date.now();
        if (ok) {
            if (c.earliest === undefined || height < c.earliest) c.earliest = height;
            if (c.status === 'unknown') c.status = 'bounded';
        } else {
            if (height > c.floor) c.floor = height;
            if (c.earliest !== undefined && height >= c.earliest) {
                c.status = 'non_monotonic';
                if (cap === 'logs') this.fenceLogs();
            }
        }
    }

    // Next height to sample for a capability. Binary search keeps startup
    // O(log H): the bracket midpoint is preferred, but heights that already
    // came back inconclusive (sparse/empty samples that move neither bound)
    // are skipped via a bounded nearby scan inside the valid bracket so we
    // never propose the same midpoint forever. undefined when the bracket
    // converged or the capability is irregular/unsupported. archive_only
    // probes blocks/receipts/state but never logs: the mode is a deliberate
    // opt-out of primary log reads, so the retention bracket (and any
    // configured primaryLogsFromBlock pin) stays unprobed — logs keep no
    // floor/earliest evidence and remain ineligible.
    nextProbe(cap: Capability, F: number): number | undefined {
        const c = this.caps[cap];
        if (!this.hasPrimary || c.status === 'unsupported' || c.status === 'non_monotonic') return undefined;
        if (cap === 'logs' && this.cfg.primaryLogsMode === 'archive_only') return undefined;
        const lo = Math.max(c.floor + 1, this.cfg.genesisBlock);               // strictly above known-bad floor
        const hi = Math.min(c.earliest !== undefined ? c.earliest - 1 : F, F); // strictly below known-good earliest
        if (hi < lo) return undefined;
        const mid = lo + Math.floor((hi - lo) / 2);
        const tried = this.probeTried.get(cap);
        if (!tried || !tried.has(mid)) return mid;
        return nearbyUntried(tried, mid, lo, hi, PROBE_SCAN_BOUND);
    }

    // Mark an inconclusive probe sample so nextProbe advances past it.
    // No-op for logs under archive_only (no log probe rounds ever run).
    noteProbeTried(cap: Capability, height: number): void {
        if (cap === 'logs' && this.cfg.primaryLogsMode === 'archive_only') return;
        this.caps[cap].lastProbeAt = Date.now();
        let s = this.probeTried.get(cap);
        if (!s) this.probeTried.set(cap, s = new Set());
        s.add(height);
    }

    // Canary heights for the log capability: boundary, midpoint, near-head —
    // each expanded to a bounded nearby candidate so a persistently empty
    // target doesn't stall every round. Empty when a round ran recently and
    // the gate is open, or under archive_only where primary logs are never
    // admitted and canaries have nothing to verify.
    canaryHeights(F: number): number[] {
        const c = this.caps.logs;
        if (!this.hasPrimary || this.cfg.primaryLogsMode === 'archive_only' || c.status !== 'bounded' || c.earliest === undefined) return [];
        if (this.canaryOpen && Date.now() - this.lastCanaryRoundAt < (this.cfg.primaryLogsCanaryRecheckMs ?? CANARY_RECHECK_MS)) return [];
        const e = c.earliest;
        const lo = Math.max(e, this.cfg.genesisBlock);
        const hi = F;
        if (lo > hi) return [];
        const targets = [e, e + Math.floor((F - e) / 2), F - 8, F];
        const out = new Set<number>();
        for (const t of targets) {
            const h = nearbyUntried(this.canaryTried, Math.min(Math.max(t, lo), hi), lo, hi, CANARY_SCAN_BOUND);
            if (h !== undefined) out.add(h);
            if (out.size >= CANARY_COUNT) break;
        }
        return [...out];
    }

    // Commit one canary round. The gate opens only when every required height
    // produced an evidential pass (non-empty compared logs, or a validated
    // receipt tx set). Fencing is reserved for real evidence loss: an actual
    // contradiction ('fail'), or a round that cannot produce evidence while
    // the gate was open — the coverage previously admitted then becomes
    // suspect and is epoch-invalidated by the caller. An inconclusive round
    // while the gate is closed just stays closed: durable archive entries are
    // never invalidated by absence of evidence.
    noteCanaryRound(verdicts: Array<{ height: number; verdict: CanaryVerdict }>): void {
        this.lastCanaryRoundAt = Date.now();
        let contradiction = false;
        for (const v of verdicts) {
            if (v.verdict === 'pass') {
                this.canaryEvidence.add(v.height);
                this.canaryTried.delete(v.height);
            } else if (v.verdict === 'fail') {
                contradiction = true;
                this.canaryEvidence.delete(v.height);
            } else {
                // inconclusive: no evidence either way — skip this height in
                // future rounds so sparse targets don't stall the search
                this.canaryTried.add(v.height);
            }
        }
        if (contradiction) {
            this.canaryValidUntil = 0;
            this.logger.warn(`[${this.cfg.name}] logs: canary contradiction — primary fenced, coverage epoch bumped`);
            this.fenceLogs();
            return;
        }
        const evidential = verdicts.filter(v => v.verdict === 'pass' && this.canaryEvidence.has(v.height)).length;
        if (evidential >= Math.min(CANARY_COUNT, Math.max(1, verdicts.length))) {
            this.canaryValidUntil = Date.now() + (this.cfg.primaryLogsCanaryValidMs ?? CANARY_VALID_MS);
            return;
        }
        const wasOpen = this.canaryOpen;
        this.canaryValidUntil = 0;
        if (wasOpen) {
            this.logger.warn(`[${this.cfg.name}] logs: canary evidence lapsed while gate open — fencing primary coverage`);
            this.fenceLogs();
        }
    }

    markUnsupported(cap: Capability): void {
        this.caps[cap].status = 'unsupported';
        this.caps[cap].earliest = undefined;
        if (cap === 'logs') this.fenceLogs();
    }

    private fenceLogs(): void {
        this.canaryValidUntil = 0;
        this.onLogsFence();
    }

    probeBudgetPerRound(): number {
        return PROBE_STEPS_PER_ROUND;
    }
}
