# Super RPC

High-performance EVM RPC proxy with finality-aware durable caching, request
coalescing, and pruning-aware routing to archival nodes. Single process:
one Fastify HTTP server, one dedicated SQLite worker thread, an immutable
disk tier for finalized data and a bounded volatile memory tier.

## Quick Start

```bash
cp config.example.yaml config.yaml
# Edit config.yaml with your RPC endpoints
docker compose up -d --build
```

- **RPC**: `http://localhost:4500/<network-name>`
- **Health**: `http://localhost:4500/health`
- **Metrics**: `http://localhost:4510/metrics`

## Configuration

```yaml
server:
  port: 4500
  dbPath: "/app/data/cache.db"
  logLevel: "info"              # debug, info, warn, error, none
  # metricsPort: 4510           # METRICS_PORT env overrides; 0 disables
  # dbMaxBytes: 8589934592      # accounted cache payload budget (8 GiB); the main
                              # DB file may exceed it transiently (~1.5x headroom,
                              # 256 KiB minimum) — WAL and a retained v1 file are outside it
  # bodyLimit: 1048576          # max POST body bytes
  # maxConcurrent: 500          # 503 beyond this in-flight cap
  # upstreamTimeoutMs: 30000
  # volatileTtlMs: 10000        # volatile memory tier only
  # volatileMaxEntries: 10000
  # volatileMaxBytes: 134217728
  # maxSockets: 50
  # maxBatchSize: 100
  # refreshIntervalMs: 30000
  # shutdownTimeoutMs: 15000

networks:
  - name: "base-mainnet"
    primary: "https://..."      # fast/pruning upstream
    fallback: "https://..."     # archive upstream
    # bucketWidth: 2000
    # finalityBlocks: 64                # confirmation-depth override
    # primaryLogsMode: "verified_watermark"  # or "archive_only" for known-unsafe historical logs
    # primaryLogsFromBlock: 0
    # primaryLogsSafetyMargin: 10000     # blocks above the verified log floor
    # genesisBlock: 0
```

`primary` and `fallback` keep their meaning when both are present; at least
one is required. A sole upstream serves all traffic; identical URLs are
deduplicated. In dual-upstream mode finalized reads are served primary-first
when the primary is anchored to the canonical finalized snapshot, healthy and
has retention evidence at the resolved height, with validated fallback to the
archive. This assumes an honest self-hosted primary whose pruning is
monotonic and reported correctly. `primaryLogsMode` selects the dual-provider
log policy: `verified_watermark` (default) lets retention probes/canaries
admit client log reads whose whole range sits above the verified floor;
`archive_only` keeps historical client log reads on the canonical archive
for primaries with known-unsafe historical logs, while near-head volatile
reads within the primary's fresh head coverage still prefer the healthy
anchored primary. The mode is ignored for sole-upstream networks.

Upstream URLs may embed API keys in userinfo, path or query; those fragments
are redacted from logs, `/health` and client-facing error responses.

## Running

```bash
npm install
npm run build
node dist/index.js [config.yaml]    # or CONFIG_PATH env; default ./config.yaml
npm start
```

Programmatic use (tests):

```js
const { createService } = require('./dist/index.js');
const svc = await createService(config, { port: 0, metricsPort: 0 });
await svc.ready;
// ... svc.port, svc.metricsPort, svc.app, svc.proxy, svc.db
await svc.close();
```

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `CONFIG_PATH` | `./config.yaml` | Config file location (argv[2] wins) |
| `METRICS_PORT` | 4510 | Metrics port (overrides `server.metricsPort`; `0` disables) |
| `MAX_CONCURRENT` | 500 | Max in-flight requests before HTTP 503 |
| `MAX_SOCKETS` | 50 | Max connections per upstream host |
| `CACHE_MAX_AGE` | 10 | Volatile memory cache TTL (seconds) |
| `CACHE_MAX_ENTRIES` | 10000 | Volatile memory cache max entries |
| `MAX_CACHE_BYTES` | 8 GiB | Cache DB disk budget (overrides `server.dbMaxBytes`) |

**Deprecated:** `WORKERS` no longer spawns cluster workers — the service is
a single process and the variable is ignored (a warning is logged).

## Testing

```bash
npm test        # unit/integration tests (test/*.test.cjs) against dist/
npm run sim     # seeded sync simulator (test/sim.cjs)
./scripts/test_rpc.sh http://localhost:4500 http://localhost:4510   # smoke test
```

## Upgrading from v1

- `WORKERS` is retired: the service runs a single process. Remove it from the
  role/Compose env during cutover; old values are ignored with a warning.
- The cache database is **not** migrated. If the configured `server.dbPath`
  points at a legacy v1 file (identified by its `data(key,val,ts)` table), the
  service leaves it untouched and transparently opens a `.v2` sibling
  (`cache.db` → `cache.v2.db`) — the old file is preserved until operators
  approve reclaiming it. Prefer keeping the same `dbPath`; pointing at a
  fresh path works too.
- Compose sets `stop_grace_period: 20s` so Docker's kill grace exceeds the
  15s `shutdownTimeoutMs` drain budget; keep it ≥ your configured budget.
- Ensure room for archive warm-up plus WAL headroom before rollout; size the
  volume and `MAX_CACHE_BYTES`/`server.dbMaxBytes` accordingly. Health and
  metrics listeners are unchanged (`/health`, `:4510/metrics`).
