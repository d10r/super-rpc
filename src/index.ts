import process from 'node:process';
import Fastify, { FastifyInstance } from 'fastify';
import { Config, loadConfig, normalizeConfig } from './config';
import { Logger, describeError, scrubText, scrubSecrets, collectSecrets } from './logger';
import { Metrics, metricMethod } from './metrics';
import { ERR } from './rpc';
import { CacheDb } from './db';
import { ProxyService } from './proxy';
import { LogsService } from './logs/cache';

export { loadConfig, normalizeConfig } from './config';
export type { Config, NetworkConfig, ServerConfig, PrimaryLogsMode } from './config';
export { Logger, LogLevel, scrubText, scrubSecrets, collectSecrets, describeError } from './logger';
export { Metrics } from './metrics';

export interface ServiceOptions {
    /** Listen host for the RPC port (default '0.0.0.0'). */
    host?: string;
    /** Override config.server.port; 0 picks an ephemeral port. */
    port?: number;
    /** Listen host for the metrics port (default '0.0.0.0'). */
    metricsHost?: string;
    /** Override config.server.metricsPort; 0 disables the metrics listener. */
    metricsPort?: number;
    logger?: Logger;
    /** Dependency injection seams for tests; constructed when omitted. */
    db?: CacheDb;
    logs?: LogsService;
    proxy?: ProxyService;
}

export interface Service {
    app: FastifyInstance;
    metricsApp: FastifyInstance | null;
    proxy: ProxyService;
    db: CacheDb;
    metrics: Metrics;
    logger: Logger;
    /** Bound RPC port (post-listen). */
    port: number;
    /** Bound metrics port, or null when disabled. */
    metricsPort: number | null;
    /** Resolves when every network finished identity bootstrap and its first finality/probe round. */
    ready: Promise<void>;
    close(): Promise<void>;
}

/**
 * Builds and starts the single-process service: RPC listener, metrics
 * listener, ProxyService (Core), LogsService (Logs) and CacheDb (Storage).
 * The caller owns lifecycle: `await service.close()` stops everything.
 * A failed start unwinds whatever was already started.
 */
export async function createService(config: Config, options: ServiceOptions = {}): Promise<Service> {
    const normalized = normalizeConfig(config, options.logger);
    const logger = options.logger ?? new Logger(normalized.server.logLevel);
    // Credential fragments from configured upstream URLs — providers can echo
    // a bare API key/path token in diagnostics; registered on the logger and
    // reused at the response/health boundaries below.
    const secrets = collectSecrets(normalized.networks.flatMap(n => [n.primary, n.fallback]));
    logger.addSecretUrls?.(normalized.networks.flatMap(n => [n.primary, n.fallback]));
    const scrubBoundary = (s: string): string => scrubSecrets(scrubText(s), secrets);
    const { server } = normalized;

    if (process.env.WORKERS !== undefined) {
        logger.warn('WORKERS is deprecated and ignored — the service now runs as a single process.');
    }

    const metrics = new Metrics();

    // Populated as startup proceeds; the catch below unwinds in reverse order.
    let db: CacheDb | undefined;
    let logs: LogsService | undefined;
    let proxy: ProxyService | undefined;
    let metricsApp: FastifyInstance | undefined;
    let app: FastifyInstance | undefined;
    let refreshTimer: NodeJS.Timeout | undefined;
    let ready: Promise<void>;

    try {
        db = options.db ?? new CacheDb(server.dbPath, server.dbMaxBytes);
        await db.ready;

        logs = options.logs ?? new LogsService(db, { logger });
        proxy = options.proxy ?? new ProxyService(
            normalized.networks,
            db,
            metrics,
            logger,
            { logs, server },
        );

        // First identity/finality/probe refresh now; then on a fixed cadence.
        const refresh = () => {
            Promise.resolve(proxy!.refresh()).catch((err: unknown) => {
                logger.error(`proxy refresh failed: ${describeError(err)}`);
            });
        };
        refresh();
        refreshTimer = setInterval(refresh, server.refreshIntervalMs);
        refreshTimer.unref();

        ready = Promise.resolve(proxy.ready());
        ready.catch((err: unknown) => {
            logger.error(`initial upstream bootstrap failed: ${describeError(err)}`);
        });

        // --- metrics listener (separate port, as before) ---
        const metricsPort = options.metricsPort ?? server.metricsPort;
        const metricsHost = options.metricsHost ?? '0.0.0.0';
        if (metricsPort > 0) {
            metricsApp = Fastify();
            const dbRef = db;
            metricsApp.get('/metrics', async (_request, reply) => {
                try {
                    metrics.updateDbStats(await dbRef.stats());
                } catch (err) {
                    logger.warn(`db stats unavailable: ${describeError(err)}`);
                }
                reply.header('Content-Type', metrics.contentType);
                return metrics.render();
            });
            await metricsApp.listen({ port: metricsPort, host: metricsHost });
        }

        // --- RPC listener ---
        app = Fastify({ bodyLimit: server.bodyLimit });
        const networkMap = new Map(normalized.networks.map(n => [n.name, n]));
        let activeRequests = 0;
        const inflightByNet = new Map<string, number>();
        const proxyRef = proxy;

        const noteInflight = (name: string, delta: number) => {
            const n = (inflightByNet.get(name) ?? 0) + delta;
            if (n <= 0) inflightByNet.delete(name); else inflightByNet.set(name, n);
            metrics.setInflight(name, Math.max(0, n));
        };
        const methodOf = (it: unknown): string => {
            if (it && typeof it === 'object' && 'method' in it && typeof it.method === 'string') {
                return it.method;
            }
            return 'other';
        };
        // Legacy rpc_errors_total series: error_type is rpc_error|overloaded;
        // correlate batch replies to methods by JSON-RPC id (notifications
        // produce no reply, so positional alignment is impossible).
        const noteWireErrors = (network: string, body: unknown, out: unknown) => {
            const items = Array.isArray(body) ? body : [body];
            const replies = Array.isArray(out) ? out : [out];
            const methodById = new Map<unknown, string>();
            for (const it of items) {
                if (it && typeof it === 'object' && 'id' in it) {
                    methodById.set(it.id, methodOf(it));
                }
            }
            for (const r of replies) {
                if (r && typeof r === 'object' && 'error' in r) {
                    const e = r.error;
                    const id = 'id' in r ? r.id : undefined;
                    const code = e && typeof e === 'object' && 'code' in e ? e.code : undefined;
                    metrics.error(network, metricMethod(methodById.get(id) ?? 'other'),
                        code === ERR.OVERLOADED ? 'overloaded' : 'rpc_error');
                }
            }
        };
        // Upstream error text is forwarded to clients; strip URL path/query/
        // userinfo so provider credentials can never leak in responses.
        // error.data may be an arbitrarily nested diagnostic (values AND keys
        // can carry URLs/tokens); recursion is depth-capped, and past the cap
        // the subtree is scrubbed via stringify+reparse (dropped if
        // unstringifiable, e.g. circular).
        const scrubDeep = (v: unknown, depth: number): unknown => {
            if (typeof v === 'string') return scrubBoundary(v);
            if (v === null || typeof v !== 'object') return v;
            if (depth >= 64) {
                try {
                    return JSON.parse(scrubBoundary(JSON.stringify(v)));
                } catch {
                    return '<redacted>';
                }
            }
            if (Array.isArray(v)) return v.map((x) => scrubDeep(x, depth + 1));
            const o: Record<string, unknown> = {};
            for (const [k, val] of Object.entries(v)) {
                o[scrubBoundary(k)] = scrubDeep(val, depth + 1);
            }
            return o;
        };
        const scrubOut = (out: unknown): unknown => {
            const replies = Array.isArray(out) ? out : [out];
            for (const r of replies) {
                if (r && typeof r === 'object' && 'error' in r) {
                    const e = r.error;
                    if (typeof e === 'string') {
                        r.error = scrubBoundary(e);
                    } else if (e && typeof e === 'object') {
                        if ('message' in e && typeof e.message === 'string') e.message = scrubBoundary(e.message);
                        if ('data' in e && e.data !== undefined) e.data = scrubDeep(e.data, 0);
                    }
                }
            }
            return out;
        };

        app.post<{ Params: { networkName: string } }>('/:networkName', async (request, reply) => {
            const { networkName } = request.params;
            if (!networkMap.has(networkName)) {
                reply.code(404);
                return { error: { code: ERR.INVALID_PARAMS, message: 'Network not found in config' } };
            }
            if (activeRequests >= server.maxConcurrent) {
                const items = Array.isArray(request.body) ? request.body : [request.body];
                for (const it of items) {
                    metrics.error(networkName, metricMethod(methodOf(it)), 'overloaded');
                }
                reply.code(503);
                return { error: { code: ERR.OVERLOADED, message: 'Service overloaded' } };
            }

            activeRequests += 1;
            noteInflight(networkName, 1);
            try {
                const out = await proxyRef.handle(networkName, request.body);
                if (out === null) {
                    // All-notification batch: JSON-RPC requires no response.
                    reply.code(204);
                    return;
                }
                noteWireErrors(networkName, request.body, out);
                return scrubOut(out);
            } finally {
                noteInflight(networkName, -1);
                activeRequests -= 1;
            }
        });

        app.get('/health', async () => {
            const networks = proxyRef.health();
            for (const v of Object.values(networks)) {
                if (v && typeof v === 'object' && 'error' in v && typeof v.error === 'string') {
                    v.error = scrubBoundary(v.error);
                }
            }
            return {
                status: 'OK',
                activeRequests,
                pid: process.pid,
                networks,
            };
        });

        const host = options.host ?? '0.0.0.0';
        const port = options.port ?? server.port;
        await app.listen({ port, host });
    } catch (err) {
        // Partial startup: unwind whatever came up, then rethrow (scrubbed).
        clearInterval(refreshTimer);
        for (const fn of [
            () => app?.close(),
            () => metricsApp?.close(),
            () => proxy?.close(),
            () => logs?.close(),
            () => db?.close(),
        ]) {
            try { await fn(); } catch { /* best-effort unwind */ }
        }
        throw new Error(`service startup failed: ${describeError(err)}`, { cause: err });
    }

    const boundPort = (app.server.address() as { port: number } | null)?.port ?? server.port;
    const boundMetricsPort = metricsApp
        ? ((metricsApp.server.address() as { port: number } | null)?.port ?? (options.metricsPort ?? server.metricsPort))
        : null;

    let closePromise: Promise<void> | null = null;
    const close = (): Promise<void> => {
        if (!closePromise) {
            closePromise = (async () => {
                clearInterval(refreshTimer);
                const errors: unknown[] = [];
                const attempt = async (fn: () => Promise<unknown> | undefined) => {
                    try { await fn(); } catch (e) { errors.push(e); }
                };
                await attempt(() => app!.close());
                if (metricsApp) await attempt(() => metricsApp!.close());
                await attempt(() => proxy!.close());
                await attempt(() => logs!.close());
                await attempt(() => db!.close());
                if (errors.length > 0) {
                    throw errors[0];
                }
            })();
        }
        return closePromise;
    };

    logger.info(`super-rpc ready (rpc:${boundPort}, metrics:${boundMetricsPort ?? 'disabled'})`);

    return {
        metricsApp: metricsApp ?? null,
        app,
        proxy,
        db,
        metrics,
        logger,
        port: boundPort,
        metricsPort: boundMetricsPort,
        ready,
        close,
    };
}

/** CLI entry: `node dist/index.js [configPath]` (CONFIG_PATH env, default ./config.yaml). */
export async function main(): Promise<Service> {
    const configPath = process.argv[2] ?? process.env.CONFIG_PATH ?? './config.yaml';
    const config = loadConfig(configPath);
    const service = await createService(config);

    let closing = false;
    const shutdown = (signal: string) => {
        if (closing) return;
        closing = true;
        service.logger.info(`${signal} received — draining`);
        const killer = setTimeout(() => {
            service.logger.error('shutdown timeout — forcing exit');
            process.exit(1);
        }, config.server.shutdownTimeoutMs);
        killer.unref();
        service.close().then(
            () => { clearTimeout(killer); process.exit(0); },
            (err: unknown) => {
                service.logger.error(`shutdown error: ${describeError(err)}`);
                process.exit(1);
            },
        );
    };
    process.on('SIGINT', () => shutdown('SIGINT'));
    process.on('SIGTERM', () => shutdown('SIGTERM'));
    process.on('uncaughtException', (err) => {
        service.logger.error(`Uncaught exception: ${scrubText(err.stack ?? err.message)}`);
        shutdown('uncaughtException');
    });
    process.on('unhandledRejection', (reason) => {
        service.logger.error(`Unhandled rejection: ${describeError(reason)}`);
    });

    return service;
}

if (require.main === module) {
    main().catch((err: unknown) => {
        // Service logger may not exist yet; use a fresh one so the fatal
        // line still passes through the URL scrubber.
        new Logger().error(`fatal startup error: ${describeError(err)}`);
        process.exit(1);
    });
}
