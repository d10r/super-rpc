import fs from 'fs';
import yaml from 'js-yaml';
import { Logger } from './logger';

export type PrimaryLogsMode = 'verified_watermark' | 'archive_only';

/**
 * Per-network configuration. `primary` and `fallback` keep their meaning when
 * both are present (fast/pruning vs archive); at least one is required and a
 * sole upstream serves all traffic regardless of which key it was set under.
 */
export interface NetworkConfig {
    name: string;
    primary?: string;
    fallback?: string;
    stateFallback?: string;
    /** eth_getLogs coverage bucket width in blocks. Changing it rebuilds the log namespace. */
    bucketWidth: number;
    /** Confirmation-depth override when no usable `finalized` tag exists. */
    finalityBlocks?: number;
    /** Dual-provider log routing policy; ignored for sole-upstream networks. */
    primaryLogsMode: PrimaryLogsMode;
    /** Additional lower bound for primary log reads; does not bypass verification. */
    primaryLogsFromBlock?: number;
    /** Blocks above the observed earliestLogsBlock before primary log reads are eligible. */
    primaryLogsSafetyMargin: number;
    /** First valid chain height where it is not zero. */
    genesisBlock: number;
    /** Canary re-probe cadence for primary log verification (Core default 60s). */
    primaryLogsCanaryRecheckMs?: number;
    /** How long a passing canary stays valid (Core default 120s). */
    primaryLogsCanaryValidMs?: number;
}

export interface ServerConfig {
    port: number;
    dbPath: string;
    logLevel?: string;
    /** Metrics listener port. 0 disables. Env METRICS_PORT overrides. */
    metricsPort: number;
    /** Disk budget for the cache database. Env MAX_CACHE_BYTES overrides. */
    dbMaxBytes: number;
    /** Max POST body size in bytes. */
    bodyLimit: number;
    /** In-flight request cap; requests beyond it get HTTP 503. Env MAX_CONCURRENT overrides. */
    maxConcurrent: number;
    /** Shared deadline for a single upstream RPC element. */
    upstreamTimeoutMs: number;
    /** Volatile memory tier TTL. Env CACHE_MAX_AGE (seconds) overrides. */
    volatileTtlMs: number;
    /** Volatile memory tier entry cap. Env CACHE_MAX_ENTRIES overrides. */
    volatileMaxEntries: number;
    /** Volatile memory tier byte cap. */
    volatileMaxBytes: number;
    /** Max HTTP sockets per upstream origin. Env MAX_SOCKETS overrides. */
    maxSockets: number;
    /** Max elements in a single upstream JSON-RPC batch. */
    maxBatchSize: number;
    /** Cadence for proxy.refresh(): identity/head/finality/probe upkeep. */
    refreshIntervalMs: number;
    /** Forced-exit budget on shutdown. */
    shutdownTimeoutMs: number;
}

export interface Config {
    server: ServerConfig;
    networks: NetworkConfig[];
}

export const NETWORK_DEFAULTS = {
    bucketWidth: 2_000,
    primaryLogsMode: 'verified_watermark' as PrimaryLogsMode,
    primaryLogsSafetyMargin: 10_000,
    genesisBlock: 0,
};

const DEFAULT_METRICS_PORT = 4_510;
const DEFAULT_DB_MAX_BYTES = 8 * 1024 * 1024 * 1024; // 8 GiB
const DEFAULT_BODY_LIMIT = 1_048_576; // 1 MiB
const DEFAULT_MAX_CONCURRENT = 500;
const DEFAULT_UPSTREAM_TIMEOUT_MS = 30_000;
const DEFAULT_VOLATILE_TTL_MS = 10_000;
const DEFAULT_VOLATILE_MAX_ENTRIES = 10_000;
const DEFAULT_VOLATILE_MAX_BYTES = 128 * 1024 * 1024; // 128 MiB
const DEFAULT_MAX_BATCH_SIZE = 100;
const DEFAULT_MAX_SOCKETS_PER_HOST = 50;
const DEFAULT_REFRESH_INTERVAL_MS = 30_000;
const DEFAULT_SHUTDOWN_TIMEOUT_MS = 15_000;

function intField(value: unknown, fallback: number, min: number, where: string): number {
    if (value === undefined || value === null) return fallback;
    const n = typeof value === 'string' ? Number(value) : value;
    if (typeof n !== 'number' || !Number.isFinite(n) || !Number.isInteger(n) || n < min) {
        throw new Error(`${where} must be an integer >= ${min}`);
    }
    return n;
}

function optIntField(value: unknown, min: number, where: string): number | undefined {
    if (value === undefined || value === null) return undefined;
    return intField(value, 0, min, where);
}

function envInt(name: string): number | undefined {
    const raw = process.env[name];
    if (raw === undefined || raw === '') return undefined;
    const n = Number(raw);
    if (!Number.isFinite(n) || !Number.isInteger(n) || n < 0) {
        throw new Error(`env ${name} must be a non-negative integer`);
    }
    return n;
}

function optStr(value: unknown, where: string): string | undefined {
    if (value === undefined || value === null) return undefined;
    if (typeof value !== 'string' || value.length === 0) {
        throw new Error(`${where} must be a non-empty string`);
    }
    return value;
}

function optUrl(value: unknown, where: string): string | undefined {
    if (value === undefined || value === null) return undefined;
    if (typeof value !== 'string' || value.length === 0) {
        throw new Error(`${where} must be a non-empty string URL`);
    }
    let u: URL;
    try {
        // Validate shape only; never echo the value (it may embed credentials).
        u = new URL(value);
    } catch {
        throw new Error(`${where} must be a valid URL`);
    }
    if (u.protocol !== 'http:' && u.protocol !== 'https:') {
        throw new Error(`${where} must be an http(s) URL`);
    }
    return value;
}

function describeConfigError(e: unknown): string {
    // js-yaml YAMLException carries a `snippet` containing raw source lines —
    // which may embed upstream URLs/credentials. Report only reason + position.
    if (e && typeof e === 'object' && 'reason' in e) {
        const y = e as { reason?: unknown; mark?: { line?: number; column?: number } };
        const line = typeof y.mark?.line === 'number' ? y.mark.line + 1 : '?';
        const col = typeof y.mark?.column === 'number' ? y.mark.column + 1 : '?';
        return `YAML error: ${String(y.reason)} (line ${line}, column ${col})`;
    }
    if (e instanceof Error) {
        return `${e.name}: ${e.message}`;
    }
    return String(e);
}

function asFields(value: unknown, where: string): Record<string, unknown> {
    if (typeof value !== 'object' || value === null || Array.isArray(value)) {
        throw new Error(`${where} must be an object`);
    }
    // Shape checked above; fields stay unknown and are validated individually.
    return value as Record<string, unknown>;
}

function normalizeNetwork(raw: unknown, index: number, logger?: Logger): NetworkConfig {
    const where = `networks[${index}]`;
    const fields = asFields(raw, where);
    if (typeof fields.name !== 'string' || fields.name.length === 0) {
        throw new Error(`${where}.name is required`);
    }

    const primary = optUrl(fields.primary, `${where}.primary`);
    let fallback = optUrl(fields.fallback, `${where}.fallback`);
    if (primary !== undefined && primary === fallback) {
        logger?.warn(`${where} (${fields.name}): primary and fallback are identical — treating as a sole upstream`);
        fallback = undefined;
    }
    if (!primary && !fallback) {
        throw new Error(`${where} (${fields.name}): at least one of primary/fallback is required`);
    }

    const mode = fields.primaryLogsMode ?? NETWORK_DEFAULTS.primaryLogsMode;
    if (mode !== 'verified_watermark' && mode !== 'archive_only') {
        throw new Error(`${where}.primaryLogsMode must be 'verified_watermark' or 'archive_only'`);
    }

    return {
        name: fields.name,
        primary,
        fallback,
        stateFallback: optUrl(fields.stateFallback, `${where}.stateFallback`),
        bucketWidth: intField(fields.bucketWidth, NETWORK_DEFAULTS.bucketWidth, 1, `${where}.bucketWidth`),
        finalityBlocks: optIntField(fields.finalityBlocks, 1, `${where}.finalityBlocks`),
        primaryLogsMode: mode,
        primaryLogsFromBlock: optIntField(fields.primaryLogsFromBlock, 0, `${where}.primaryLogsFromBlock`),
        primaryLogsSafetyMargin: intField(fields.primaryLogsSafetyMargin, NETWORK_DEFAULTS.primaryLogsSafetyMargin, 0, `${where}.primaryLogsSafetyMargin`),
        genesisBlock: intField(fields.genesisBlock, NETWORK_DEFAULTS.genesisBlock, 0, `${where}.genesisBlock`),
        primaryLogsCanaryRecheckMs: optIntField(fields.primaryLogsCanaryRecheckMs, 0, `${where}.primaryLogsCanaryRecheckMs`),
        primaryLogsCanaryValidMs: optIntField(fields.primaryLogsCanaryValidMs, 0, `${where}.primaryLogsCanaryValidMs`),
    };
}

/**
 * Validates a raw config object and applies defaults. Throws on invalid input;
 * safe to call on an already-normalized Config (idempotent).
 */
export function normalizeConfig(raw: unknown, logger?: Logger): Config {
    const cfg = asFields(raw, 'config');
    const s = asFields(cfg.server ?? {}, 'server');

    const cacheMaxAgeSec = envInt('CACHE_MAX_AGE');

    const server: ServerConfig = {
        port: intField(s.port, 4_500, 0, 'server.port'),
        dbPath: optStr(s.dbPath, 'server.dbPath') ?? './data/cache.db',
        logLevel: optStr(s.logLevel, 'server.logLevel') ?? 'info',
        metricsPort: envInt('METRICS_PORT') ?? intField(s.metricsPort, DEFAULT_METRICS_PORT, 0, 'server.metricsPort'),
        dbMaxBytes: envInt('MAX_CACHE_BYTES') ?? intField(s.dbMaxBytes, DEFAULT_DB_MAX_BYTES, 0, 'server.dbMaxBytes'),
        bodyLimit: intField(s.bodyLimit, DEFAULT_BODY_LIMIT, 1, 'server.bodyLimit'),
        maxConcurrent: envInt('MAX_CONCURRENT') ?? intField(s.maxConcurrent, DEFAULT_MAX_CONCURRENT, 1, 'server.maxConcurrent'),
        upstreamTimeoutMs: intField(s.upstreamTimeoutMs, DEFAULT_UPSTREAM_TIMEOUT_MS, 1, 'server.upstreamTimeoutMs'),
        volatileTtlMs: cacheMaxAgeSec !== undefined
            ? cacheMaxAgeSec * 1_000
            : intField(s.volatileTtlMs, DEFAULT_VOLATILE_TTL_MS, 0, 'server.volatileTtlMs'),
        volatileMaxEntries: envInt('CACHE_MAX_ENTRIES') ?? intField(s.volatileMaxEntries, DEFAULT_VOLATILE_MAX_ENTRIES, 0, 'server.volatileMaxEntries'),
        volatileMaxBytes: intField(s.volatileMaxBytes, DEFAULT_VOLATILE_MAX_BYTES, 0, 'server.volatileMaxBytes'),
        maxSockets: envInt('MAX_SOCKETS') ?? intField(s.maxSockets, DEFAULT_MAX_SOCKETS_PER_HOST, 1, 'server.maxSockets'),
        maxBatchSize: intField(s.maxBatchSize, DEFAULT_MAX_BATCH_SIZE, 1, 'server.maxBatchSize'),
        refreshIntervalMs: intField(s.refreshIntervalMs, DEFAULT_REFRESH_INTERVAL_MS, 1, 'server.refreshIntervalMs'),
        shutdownTimeoutMs: intField(s.shutdownTimeoutMs, DEFAULT_SHUTDOWN_TIMEOUT_MS, 1, 'server.shutdownTimeoutMs'),
    };

    if (!Array.isArray(cfg.networks) || cfg.networks.length === 0) {
        throw new Error('config missing networks array');
    }
    const networks = (cfg.networks as unknown[]).map((n, i) => normalizeNetwork(n, i, logger));
    const seen = new Set<string>();
    for (const n of networks) {
        if (seen.has(n.name)) {
            throw new Error(`duplicate network name "${n.name}"`);
        }
        seen.add(n.name);
    }

    return { server, networks };
}

/**
 * Loads and normalizes a YAML config file. Exits the process on failure —
 * for a throwing variant use normalizeConfig directly.
 */
export function loadConfig(path: string, logger?: Logger): Config {
    try {
        const fileContents = fs.readFileSync(path, 'utf8');
        return normalizeConfig(yaml.load(fileContents), logger);
    } catch (e) {
        (logger ?? console).error(`Failed to load config from ${path}: ${describeConfigError(e)}`);
        process.exit(1);
    }
}
