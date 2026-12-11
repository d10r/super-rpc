'use strict';
// Seeded protocol-v1-flavored sync simulator for super-rpc v2.
// Generates an authoritative chain (six static contracts + dynamic
// SuperToken / SuperfluidGovernance / TOGA / SuperfluidPool sources), replays
// Graph Node v0.39.1-style traffic (adaptive backfill ranges, ingestor
// near-head reads, hash/number call selectors, JSON-RPC receipt batches)
// through the real HTTP proxy + real SQLite, faults the primary
// (silent-pruned logs, explicit state pruning, metered archive) and compares
// every response to an independent oracle.
//
// Phases: same-seed archive_only cold baseline -> cold backfill -> middleware
// restart (SQLite kept) -> warm replay with fresh simulated graph state,
// jittered ranges, reordered + regrouped address stars -> extension with
// genuinely new cells and a near-head reorg. The baseline replays the
// identical cold request stream while the primary reports every finalized
// capability pruned (all-finalized archive control), isolating the archive
// spend delta of restored primary-first routing.
// Hit attribution: phase-scoped stats plus upstream element deltas per request
// (startup probes quiesce before each measured phase). The real
// rpc_cache_requests_total metric is scraped per phase when exposed.
//
// Usage:  node test/sim.cjs [--seed N] [--blocks N] [--quiet]
//         const { runSim } = require('./sim.cjs')

const F = require('./fixtures.cjs');
const {
  Chain, Upstream, Oracle, Rpc, startService, freePort, settle,
  addr, sigTopic, pad32, qty, unqty, lc, encodeCall,
  canonLogs, dbBytes, mulberry32, httpJson,
} = F;

// ---------- event signatures ----------
const SIG = (n) => sigTopic(`${n}()`);
const EV = {
  factory: ['SuperTokenCreated', 'CustomSuperTokenCreated', 'SuperTokenLogicCreated'],
  host: ['GovernanceReplaced', 'AgreementRegistered', 'AgreementUpgraded', 'SuperTokenFactoryUpdated', 'AppRegistered', 'Jail'],
  cfa: ['FlowUpdated', 'FlowUpdatedExtension', 'FlowOperatorUpdated'],
  ida: ['IndexCreated', 'IndexUpdated', 'IndexDistributionClaimed', 'SubscriptionApproved', 'SubscriptionUnitsUpdated', 'SubscriptionRevoked', 'SubscriptionDistributionClaimed'],
  gda: ['PoolCreated', 'PoolConnectionUpdated', 'FlowDistributionUpdated', 'InstantDistributionUpdated', 'BufferAdjusted'],
  resolver: ['Set', 'RoleGranted', 'RoleRevoked', 'RoleAdminChanged'],
  token: ['Transfer', 'Approval', 'Sent', 'Minted', 'Burned', 'TokenUpgraded', 'TokenDowngraded', 'AgreementLiquidatedBy', 'AgreementLiquidatedV2'],
  gov: ['ConfigChanged', 'RewardAddressChanged', 'PPPConfigurationChanged', 'SuperTokenMinimumDepositChanged', 'TrustedForwarderChanged'],
  toga: ['NewPIC', 'ExitRateChanged', 'BondIncreased'],
  pool: ['MemberUnitsUpdated', 'DistributionClaimed'],
};

const STATIC = {
  host: addr('host'), factory: addr('factory'), cfa: addr('cfa'),
  ida: addr('ida'), gda: addr('gda'), resolver: addr('resolver'),
};

// ---------- chain generation ----------
function buildChain(seed, blocks) {
  const rnd = mulberry32(seed);
  const chain = new Chain({ seed, genesis: 0, finalityDepth: 24, safeDepth: 6 });
  for (const [name, a] of Object.entries(STATIC)) chain.deploy(a, name);
  chain.hostAddr = lc(STATIC.host);
  const dyn = { tokens: [], pools: [], govs: [], togas: [] };
  const acct = (i) => addr(`acct${i % 23}`);
  const tok = (i) => addr(`token${i}`);
  const und = (i) => addr(`underlying${i}`);
  const pick = (arr) => arr[Math.floor(rnd() * arr.length)];
  const emitStatic = (contract, sigName, topics = [], data = '0x') => chain.emit(contract, SIG(sigName), topics, data);

  for (let b = 0; b < blocks; b++) {
    if (rnd() < 0.55) {
      const n = 1 + Math.floor(rnd() * 4);
      for (let k = 0; k < n; k++) {
        const kind = rnd();
        if (kind < 0.08 && dyn.tokens.length < 8) {
          const i = dyn.tokens.length, t = tok(i);
          chain.deploy(t, 'supertoken', { tokenMeta: { name: `Super Token ${i}`, symbol: `ST${i}`, decimals: 18, underlying: und(i) } });
          dyn.tokens.push(t);
          emitStatic(STATIC.factory, 'SuperTokenCreated', [pad32(t)]);
          if (rnd() < 0.5) chain.listed.add(`supertokens.v1.ST${i}`);
        } else if (kind < 0.30 && dyn.tokens.length) {
          const t = pick(dyn.tokens), s = acct(k * 3 + b), rcv = acct(k * 5 + b + 1);
          chain.setFlow(t, s, rcv, 100 + b, 500 + b);
          chain.note(s); chain.note(rcv);
          emitStatic(STATIC.cfa, 'FlowUpdated', [pad32(t), pad32(s), pad32(rcv)]);
        } else if (kind < 0.50 && dyn.tokens.length) {
          const t = pick(dyn.tokens), f = acct(k + b), to = acct(k + b + 9);
          chain.note(f); chain.note(to);
          chain.emit(t, SIG('Transfer'), [pad32(f), pad32(to)]);
          if (rnd() < 0.2) chain.emit(t, SIG('AgreementLiquidatedV2'), [pad32(acct(1)), pad32(f), pad32(to)]);
        } else if (kind < 0.60 && dyn.tokens.length) {
          emitStatic(STATIC.ida, pick(EV.ida), [pad32(pick(dyn.tokens)), pad32(acct(k + b))]);
          chain.note(acct(k + b));
        } else if (kind < 0.70 && dyn.tokens.length && rnd() < 0.8) {
          const i = dyn.pools.length, p = addr(`pool${i}`), t = pick(dyn.tokens);
          chain.deploy(p, 'pool');
          dyn.pools.push({ pool: p, token: t });
          emitStatic(STATIC.gda, 'PoolCreated', [pad32(p), pad32(t), pad32(acct(b))]);
          chain.note(acct(b));
        } else if (kind < 0.76 && dyn.pools.length) {
          chain.emit(pick(dyn.pools).pool, SIG('MemberUnitsUpdated'), [pad32(acct(k + b))]);
          chain.note(acct(k + b));
        } else if (kind < 0.80 && dyn.govs.length === 0) {
          const g = addr('gov0');
          chain.deploy(g, 'governance'); dyn.govs.push(g);
          emitStatic(STATIC.host, 'GovernanceReplaced', [pad32(addr('govOld')), pad32(g)]);
        } else if (kind < 0.84 && dyn.govs.length && dyn.togas.length === 0) {
          const tg = addr('toga0');
          chain.deploy(tg, 'toga'); dyn.togas.push(tg);
          chain.emit(dyn.govs[0], SIG('RewardAddressChanged'), [pad32(tg)]);
        } else if (kind < 0.90 && dyn.togas.length) {
          chain.emit(dyn.togas[0], SIG(pick(EV.toga)), [pad32(acct(k + b))]);
        } else {
          emitStatic(STATIC.resolver, pick(EV.resolver), [pad32(addr(`role${k}`))]);
        }
      }
    }
    chain.mine({ empty: false });
  }
  return { chain, dyn };
}

// ---------- response verification against the oracle ----------
function verify(method, params, resp, oracle, ctx) {
  const fail = (why) => ({ ok: false, why: `${method} ${JSON.stringify(params).slice(0, 140)} @${ctx}: ${why}` });
  const r = resp.json;
  if (!r) return fail(`non-JSON response status=${resp.status}`);
  const res = (cmp) => {
    if (r.error) return fail(`unexpected error ${r.error.code} ${r.error.message}`);
    return cmp(r.result) ? { ok: true } : fail(`result mismatch: got ${JSON.stringify(r.result).slice(0, 240)}`);
  };
  const eq = (a, b) => JSON.stringify(a) === JSON.stringify(b);
  const canonBlock = (b) => b && ({ number: unqty(b.number), hash: lc(b.hash), parentHash: lc(b.parentHash), txs: b.transactions.map(t => (typeof t === 'string' ? lc(t) : lc(t.hash))) });
  const canonRc = (rs) => rs && rs.map(x => ({ tx: lc(x.transactionHash), bh: lc(x.blockHash), bn: unqty(x.blockNumber), ti: unqty(x.transactionIndex), logs: canonLogs(x.logs) }));
  switch (method) {
    case 'eth_chainId': return res((a) => eq(a, qty(8811)));
    case 'net_version': return res((a) => eq(a, '8811'));
    case 'eth_blockNumber': return res((a) => eq(a, qty(oracle.chain.head)));
    case 'eth_getBlockByNumber': {
      const want = oracle.blockByNumber(params[0], params[1]);
      if (!want) return r.result === null ? { ok: true } : fail('expected null block');
      if (r.error) return fail(`unexpected error ${r.error.code} ${r.error.message}`);
      return eq(canonBlock(r.result), canonBlock(want)) ? { ok: true } : fail('block mismatch');
    }
    case 'eth_getBlockByHash': {
      const want = oracle.blockByHash(params[0], params[1]);
      if (!want) return r.result === null ? { ok: true } : fail('expected null block');
      if (r.error) return fail(`unexpected error ${r.error.code} ${r.error.message}`);
      return eq(canonBlock(r.result), canonBlock(want)) ? { ok: true } : fail('block mismatch');
    }
    case 'eth_getBlockReceipts': {
      const want = oracle.blockReceipts(params[0]);
      if (want === null) return r.result === null || r.error ? { ok: true } : fail('expected null/error receipts');
      if (r.error) return fail(`unexpected error ${r.error.code} ${r.error.message}`);
      return eq(canonRc(r.result), canonRc(want)) ? { ok: true } : fail('receipts mismatch');
    }
    case 'eth_getTransactionReceipt': {
      const want = oracle.txReceipt(params[0]);
      if (!want) return r.result === null ? { ok: true } : fail('expected null receipt');
      if (r.error) return fail(`unexpected error ${r.error.code} ${r.error.message}`);
      return eq(canonRc([r.result]), canonRc([want])) ? { ok: true } : fail('tx receipt mismatch');
    }
    case 'eth_getTransactionByHash': {
      const want = oracle.txByHash(params[0]);
      if (!want) return r.result === null ? { ok: true } : fail('expected null tx');
      if (r.error) return fail(`unexpected error ${r.error.code} ${r.error.message}`);
      return lc(r.result.hash) === lc(want.hash) && lc(r.result.blockHash) === lc(want.blockHash) ? { ok: true } : fail('tx mismatch');
    }
    case 'eth_getLogs': {
      const want = oracle.logs(params[0]);
      if (want === null) return r.error ? { ok: true } : fail('expected error for unknown blockHash');
      if (r.error) return fail(`unexpected logs error ${r.error.code} ${r.error.message}`);
      return eq(canonLogs(r.result), canonLogs(want))
        ? { ok: true }
        : fail(`logs mismatch: got ${JSON.stringify(canonLogs(r.result)).slice(0, 300)} want ${JSON.stringify(canonLogs(want)).slice(0, 300)}`);
    }
    case 'eth_call': {
      const want = oracle.call(params[0], params[1]);
      if (want.error) return r.error ? { ok: true } : fail(`expected revert, got ${JSON.stringify(r.result).slice(0, 80)}`);
      if (r.error) return fail(`call failed: ${r.error.code} ${r.error.message}`);
      return res((a) => lc(a) === lc(want.result));
    }
    case 'eth_getCode': return res((a) => lc(a) === lc(oracle.code(params[0], params[1])));
    case 'eth_getStorageAt': return res((a) => lc(a) === lc(oracle.storageAt(params[0], params[1], params[2])));
    case 'eth_getBalance': return res((a) => eq(String(BigInt(a)), String(BigInt(oracle.balance(params[0], params[1])))));
    default: return { ok: true };
  }
}

// ---------- simulated Graph Node ----------
class SimNode {
  // Fresh simulated graph state: static filters only; dynamic sources are
  // discovered by replay (no shared state with earlier phases).
  constructor(rpc, oracle, ups, opts = {}) {
    this.rpc = rpc;
    this.oracle = oracle;
    this.ups = ups.filter(Boolean);
    this.rnd = mulberry32(opts.jitterSeed || 1);
    this.stats = opts.stats;
    this.startBlock = opts.startBlock ?? oracle.chain.genesis;
    this.grouping = opts.grouping || 'per-contract';   // or 'combined'
    this.reorder = opts.reorder || ((a) => a);
    this.filters = [];
    this.knownAccounts = new Set();
    this.initedTokens = new Set();
    this.poolToken = new Map();
    this.receiptsMode = null;
    this.order = 0;
    this.seen = this.startBlock - 1;
    this.sentLogs = new Map();               // client-issued eth_getLogs filter fingerprints
    this.servedCaps = {};                    // cap -> finalized client calls that touched ups[0] (primary)
    this._initFilters();
  }
  _initFilters() {
    if (this.grouping === 'combined') {
      // different wire shape: one multi-address star x all static sigs
      const addrs = this.reorder(Object.values(STATIC));
      const topics = ['host', 'cfa', 'ida', 'gda', 'resolver', 'factory'].flatMap(k => EV[k].map(n => SIG(n)));
      this.filters.push({ name: 'static-wide', addresses: addrs, topic0s: topics });
      return;
    }
    for (const [k, a] of Object.entries(STATIC)) {
      this.filters.push({ name: k, addresses: [a], topic0s: EV[k].map(n => SIG(n)) });
    }
  }
  _upCalls() { return this.ups.reduce((t, u) => t + u.calls, 0); }
  async call(method, params = [], cls = 'na', id) {
    if (method === 'eth_getLogs' && params[0] && !params[0].blockHash) {
      this.sentLogs.set(logFp(params[0]), (this.sentLogs.get(logFp(params[0])) || 0) + 1);
    }
    const before = this.ups.map((u) => u.calls);
    const r = await this.rpc.call(method, params, id);
    const fetched = this.ups.reduce((t, u, i) => t + (u.calls - before[i]), 0);
    // finalized-primary attribution: count a client read as primary-served
    // only when its own resolved height is finalized and the primary's
    // element counter moved while it was in flight — probes and volatile
    // reads cannot inflate this
    const cap = CAP_FOR[method];
    const h = callHeight(this.oracle.chain, this.oracle, method, params);
    if (cap && h !== null && h <= this.oracle.chain.finalizedHeight() && this.ups[0].calls > before[0]) {
      this.servedCaps[cap] = (this.servedCaps[cap] || 0) + 1;
    }
    this.stats.req({ cls, method, fetched, latencyMs: r.latencyMs });
    const v = verify(method, params, r, this.oracle, method);
    if (!v.ok) this.stats.mismatch.push(v.why);
    return r;
  }
  async adapterInit() {
    await this.call('net_version', [], 'ctrl');
    await this.call('eth_chainId', [], 'ctrl');
    await this.call('eth_getBlockByNumber', [qty(Math.max(0, this.startBlock)), false], 'ctrl');
  }
  _tagPtr(log) {
    this.order++;
    return this.order % 3 === 0 ? qty(unqty(log.blockNumber)) : { blockHash: log.blockHash };
  }
  async _rbon(token, acct, log) {
    if (!token || !acct) return;
    const fin = unqty(log.blockNumber) <= this.oracle.chain.finalizedHeight();
    await this.call('eth_call', [{ to: token, data: encodeCall('realtimeBalanceOfNow(address)', ['address'], [acct]) }, this._tagPtr(log)], fin ? 'point' : 'volatile');
  }
  async processLog(log) {
    const t0 = lc(log.topics[0]);
    const at = lc(log.address);
    const fin = unqty(log.blockNumber) <= this.oracle.chain.finalizedHeight();
    const cls = fin ? 'point' : 'volatile';
    const t1 = log.topics[1] ? '0x' + log.topics[1].slice(26) : null;
    const t2 = log.topics[2] ? '0x' + log.topics[2].slice(26) : null;
    const t3 = log.topics[3] ? '0x' + log.topics[3].slice(26) : null;
    const call1 = async (to, data) => { await this.call('eth_call', [{ to, data }, this._tagPtr(log)], cls); };
    const seenAcct = async (a) => {
      if (!a || this.knownAccounts.has(lc(a))) return;
      this.knownAccounts.add(lc(a));
      await call1(STATIC.host, encodeCall('getAppManifest(address)', ['address'], [a]));
    };
    if (t0 === lc(SIG('SuperTokenCreated')) || t0 === lc(SIG('CustomSuperTokenCreated'))) {
      const token = t1;
      if (token && !this.initedTokens.has(lc(token))) {
        this.initedTokens.add(lc(token));
        await call1(token, encodeCall('getHost()', [], []));
        await call1(token, encodeCall('getUnderlyingToken()', [], []));
        await call1(token, encodeCall('name()', [], []));
        await call1(token, encodeCall('symbol()', [], []));
        await call1(token, encodeCall('decimals()', [], []));
        const sym = this.oracle.chain.tokenMeta.get(lc(token))?.symbol || 'ST?';
        await call1(STATIC.resolver, encodeCall('get(string)', ['string'], [`supertokens.v1.${sym}`]));
        this.filters.push({ name: `token:${token.slice(0, 10)}`, addresses: [token], topic0s: EV.token.map(n => SIG(n)) });
      }
      await seenAcct(token);
    } else if (t0 === lc(SIG('FlowUpdated'))) {
      const [token, sender, receiver] = [t1, t2, t3];
      await call1(STATIC.cfa, encodeCall('getFlow(address,address,address)', ['address', 'address', 'address'], [token, sender, receiver]));
      await this._rbon(token, sender, log);
      await this._rbon(token, receiver, log);
      await seenAcct(sender); await seenAcct(receiver);
    } else if (EV.token.map(n => lc(SIG(n))).includes(t0)) {
      await this._rbon(at, t1, log); await this._rbon(at, t2, log);
      await seenAcct(t1); await seenAcct(t2);
    } else if (EV.ida.map(n => lc(SIG(n))).includes(t0)) {
      const [token, who] = [t1, t2];
      await this._rbon(token, who, log);
      await seenAcct(who);
    } else if (t0 === lc(SIG('PoolCreated'))) {
      const [pool, token, admin] = [t1, t2, t3];
      this.filters.push({ name: `pool:${String(pool).slice(0, 10)}`, addresses: [pool], topic0s: EV.pool.map(n => SIG(n)) });
      this.poolToken.set(lc(pool), lc(token));
      await this._rbon(token, admin, log);
      await seenAcct(admin);
    } else if (EV.pool.map(n => lc(SIG(n))).includes(t0)) {
      const member = t1;
      await this._rbon(this.poolToken.get(at) || t2, member, log);
      await seenAcct(member);
    } else if (t0 === lc(SIG('GovernanceReplaced'))) {
      this.filters.push({ name: `gov:${t2.slice(0, 10)}`, addresses: [t2], topic0s: EV.gov.map(n => SIG(n)) });
    } else if (t0 === lc(SIG('RewardAddressChanged'))) {
      this.filters.push({ name: `toga:${t1.slice(0, 10)}`, addresses: [t1], topic0s: EV.toga.map(n => SIG(n)) });
    } else if (t0 === lc(SIG('BondIncreased'))) {
      await this.call('eth_getTransactionReceipt', [log.transactionHash], cls); // sole receipt:true handler
    } else if (EV.gda.map(n => lc(SIG(n))).includes(t0)) {
      await this._rbon(t2, t1, log);
      await seenAcct(t1);
    } else if (EV.host.map(n => lc(SIG(n))).includes(t0) || EV.resolver.map(n => lc(SIG(n))).includes(t0)) {
      await seenAcct(t1);
    }
  }
  // One broad sweep covering every known address x every event topic0; this is
  // what legitimately provisions coverage for regrouped warm-run filters.
  async wideSweep(lo, hi, cls = 'log') {
    const addrs = this.filters.flatMap(f => f.addresses);
    const topic0s = [...new Set(this.filters.flatMap(f => f.topic0s))];
    const chunk = 16;
    for (let i = 0; i < addrs.length; i += chunk) {
      await this.call('eth_getLogs', [{ fromBlock: qty(lo), toBlock: qty(hi), address: addrs.slice(i, i + chunk), topics: [topic0s] }], cls);
    }
  }
  async getLogsRange(lo, hi, classify) {
    const cls = classify(lo, hi);
    const all = [];
    for (const st of this.filters) {
      const r = await this.call('eth_getLogs', [{ fromBlock: qty(lo), toBlock: qty(hi), address: this.reorder([...st.addresses]), topics: [st.topic0s] }], cls);
      if (r.json && r.json.result) all.push(...r.json.result);
    }
    const seen = new Set(); const out = [];
    for (const l of all.sort((a, b) => unqty(a.blockNumber) - unqty(b.blockNumber) || unqty(a.logIndex) - unqty(b.logIndex))) {
      const k = `${l.blockNumber}:${l.logIndex}`;
      if (!seen.has(k)) { seen.add(k); out.push(l); }
    }
    return out;
  }
  async backfill(from, to, { size0 = 16, cap = 96, target = 10, classify } = {}) {
    const clsf = classify || ((lo, hi) => (hi <= this.oracle.chain.finalizedHeight() ? 'log' : 'volatile'));
    let lo = from, size = size0;
    while (lo <= to) {
      let span = Math.min(size, to - lo + 1);
      span = Math.max(1, Math.round(span * (0.6 + 0.8 * this.rnd())));
      const hi = Math.min(to, lo + span - 1);
      const logs = await this.getLogsRange(lo, hi, clsf);
      for (const l of logs) await this.processLog(l);
      size = logs.length > target ? Math.max(2, Math.floor(size / 2)) : Math.min(cap, size * 2);
      lo = hi + 1;
    }
  }
  async ingest() {
    const lb = await this.call('eth_getBlockByNumber', ['latest', false], 'volatile');
    const head = unqty(lb.json.result.number);
    for (let n = this.seen + 1; n <= head; n++) {
      const b = (await this.call('eth_getBlockByNumber', [qty(n), false], 'volatile')).json.result;
      if (!b || !b.transactions.length) { this.seen = n; continue; }
      if (this.receiptsMode === null) {
        const r = await this.call('eth_getBlockReceipts', [{ blockHash: b.hash }], 'volatile');
        this.receiptsMode = (r.json && Array.isArray(r.json.result)) ? 'block' : 'tx';
        if (this.receiptsMode === 'block') {
          for (const rc of r.json.result) for (const l of rc.logs) await this.processLog(l);
          this.seen = n; continue;
        }
      }
      if (this.receiptsMode === 'block') {
        const r = await this.call('eth_getBlockReceipts', [{ blockHash: b.hash }], 'volatile');
        if (r.json && r.json.result) for (const rc of r.json.result) for (const l of rc.logs) await this.processLog(l);
      } else {
        // ingestor per-tx receipt batch (real JSON-RPC array)
        const items = b.transactions.map((h, i) => ({ jsonrpc: '2.0', id: 1000 + i, method: 'eth_getTransactionReceipt', params: [h] }));
        const before = this._upCalls();
        const rb = await this.rpc.batch(items);
        this.stats.req({ cls: 'volatile', method: 'eth_getTransactionReceipt[batch]', fetched: this._upCalls() - before, latencyMs: rb.latencyMs });
        for (const rep of rb.json || []) {
          if (rep && rep.result) {
            const w = this.oracle.txReceipt(rep.result.transactionHash);
            if (!w || lc(rep.result.blockHash) !== lc(w.blockHash)) this.stats.mismatch.push(`batch receipt mismatch ${rep.result.transactionHash}`);
            for (const l of rep.result.logs) await this.processLog(l);
          }
        }
      }
      this.seen = n;
    }
  }
}

// ---------- phase-scoped stats ----------
class Stats {
  constructor() { this.buckets = {}; this.mismatch = []; this.lat = []; }
  req({ cls, fetched, latencyMs }) {
    const b = this.buckets[cls] = this.buckets[cls] || { n: 0, hit: 0, fetched: 0, latMax: 0 };
    b.n++; b.fetched += fetched; b.latMax = Math.max(b.latMax, latencyMs);
    if (fetched === 0) b.hit++;
    this.lat.push(latencyMs);
  }
  ratio(cls) { const b = this.buckets[cls]; return b && b.n ? b.hit / b.n : null; }
  pct(p) { const s = [...this.lat].sort((a, b) => a - b); return s.length ? s[Math.min(s.length - 1, Math.floor(p * s.length))] : 0; }
}

// Scrape the real rpc_cache_requests_total hit enums for a phase (if exposed).
async function scrapeCacheMetrics(port) {
  if (!port) return null;
  try {
    const r = await httpJson(`http://127.0.0.1:${port}/metrics`, undefined, { method: 'GET' });
    if (r.status !== 200 || !r.text) return null;
    const out = {};
    for (const line of r.text.split('\n')) {
      const m = /^rpc_cache_requests_total\{([^}]*)\}\s+(\d+(?:\.\d+)?)/.exec(line);
      if (!m) continue;
      const outcome = /outcome="([^"]+)"/.exec(m[1]);
      const k = outcome ? outcome[1] : '?';
      out[k] = (out[k] || 0) + Number(m[2]);
    }
    return out;
  } catch { return null; }
}
// Count below-floor eth_getLogs on `up` that match an address/topic
// fingerprint the simulated client actually issued — background
// probes/canaries are not client calls and must not pollute the zero gate.
// Bounds may legitimately be clipped upstream, so only the filter's
// address set and topic0 set identify a client call.
const logFp = (p) => {
  const addrs = (Array.isArray(p.address) ? p.address : p.address ? [p.address] : []).map(lc).sort().join(',');
  const t0s = (Array.isArray(p.topics?.[0]) ? p.topics[0] : []).map(lc).sort().join(',');
  return `${addrs}|${t0s}`;
};
const belowFloorClientLogCalls = (up, floor, sentLogs) => up.log.filter(e => {
  if (e.method !== 'eth_getLogs' || !e.params?.[0] || e.params[0].blockHash) return false;
  if (!sentLogs.has(logFp(e.params[0]))) return false;
  const p = e.params[0];
  const hi = p.toBlock !== undefined ? (typeof p.toBlock === 'string' && isNaN(parseInt(p.toBlock)) ? Infinity : unqty(p.toBlock)) : Infinity;
  const lo = p.fromBlock !== undefined ? unqty(p.fromBlock) : 0;
  return lo < floor || hi < floor;
}).length;

// Capability of a client method; selHeight resolves the height a client
// call's selector pins against the authoritative chain view. Returns null
// only when the call carries no resolvable height (unknown hash/tx) — tags
// resolve to a real height and simply land above or below finality.
const CAP_FOR = {
  eth_getBlockByNumber: 'blocks', eth_getBlockByHash: 'blocks',
  eth_getBlockReceipts: 'receipts', eth_getTransactionReceipt: 'receipts', eth_getTransactionByHash: 'receipts',
  eth_call: 'state', eth_getCode: 'state', eth_getStorageAt: 'state', eth_getBalance: 'state',
  eth_getLogs: 'logs',
};
function selHeight(chain, sel) {
  if (sel === undefined || sel === null || sel === 'latest' || sel === 'pending' || sel === 'safe') return chain.head;
  if (sel === 'earliest') return chain.genesis;
  if (sel === 'finalized') return chain.finalizedHeight();
  if (typeof sel === 'object') {
    if (sel.blockHash) { const b = chain.blockByHash(sel.blockHash); return b ? unqty(b.number) : null; }
    if (sel.blockNumber !== undefined) return unqty(sel.blockNumber);
    return null;
  }
  if (typeof sel === 'string' && sel.startsWith('0x') && sel.length === 66) {
    const b = chain.blockByHash(sel); return b ? unqty(b.number) : null;
  }
  const n = unqty(sel); return Number.isNaN(n) ? null : n;
}
function callHeight(chain, oracle, method, params) {
  const p = params || [];
  switch (method) {
    case 'eth_getBlockByNumber': return selHeight(chain, p[0]);
    case 'eth_getBlockByHash': return selHeight(chain, p[0]);
    case 'eth_getBlockReceipts': return selHeight(chain, p[0]);
    case 'eth_getTransactionReceipt':
    case 'eth_getTransactionByHash': {
      const rc = oracle.txReceipt(p[0]); return rc ? unqty(rc.blockNumber) : null;
    }
    case 'eth_call': case 'eth_getCode': case 'eth_getBalance': return selHeight(chain, p[1]);
    case 'eth_getStorageAt': return selHeight(chain, p[2]);
    case 'eth_getLogs': {
      const f = p[0] || {};
      if (f.blockHash) return selHeight(chain, f.blockHash);
      return selHeight(chain, f.toBlock);
    }
    default: return null;
  }
}

// ---------- top-level ----------
async function runSim({ seed = 42, blocks = 240, W = 64, finality = 24, quiet = false, thresholds = { overall: 0.95, log: 0.99, minOverall: 30, minLog: 10, archiveSpendRatio: 0.85 } } = {}) {
  const { chain, dyn } = buildChain(seed, blocks);
  const oracle = new Oracle(chain);
  const log = (...a) => { if (!quiet) console.log(...a); };
  const Lf = Math.floor(blocks * 0.55);        // primary silent log-prune boundary
  const Sf = Math.floor(blocks * 0.7);         // primary state retention floor

  const primary = await new Upstream({ chain, name: 'primary' }).start();
  primary.floors.state = Sf;                   // explicit pruning errors below Sf
  primary.silentLogsBelow = Lf;                // silent-empty logs below Lf
  const archive = await new Upstream({ chain, name: 'archive' }).start();
  const port = await freePort();
  const metricsPort = await freePort();
  const cfg = {
    server: { port, logLevel: 'warn', refreshIntervalMs: 3600000, volatileTtlMs: 300, metricsPort },
    networks: [{
      name: 'sim', primary: primary.url, fallback: archive.url,
      bucketWidth: W, finalityBlocks: finality, genesisBlock: 0,
      primaryLogsMode: 'verified_watermark', primaryLogsSafetyMargin: 16,
      // no mid-phase canary rechecks: in-phase primary log entries are then
      // attributable to client reads alone (below-floor accounting)
      primaryLogsCanaryRecheckMs: 3600000, primaryLogsCanaryValidMs: 3600000,
    }],
  };
  const F1 = () => Math.max(0, chain.head - finality);
  const phases = {};
  const mismatches = [];
  const snapUp = () => ({
    primary: primary.calls, archive: archive.calls,
    primaryByMethod: Object.fromEntries(primary.byMethod),
    archiveByMethod: Object.fromEntries(archive.byMethod),
  });
  const coldWorkload = async (node, sweep) => {
    await node.backfill(0, F1(), { size0: 16, cap: 96 });
    await node.wideSweep(0, F1());             // provisions regrouped warm cells legitimately
    // deterministic oracle-verified finalized log sweeps strictly inside the
    // primary-eligible zone — identical bounds in both phases
    if (sweep) await node.getLogsRange(sweep.lo, sweep.hi, () => 'log');
    await node.ingest();
  };
  // Drive the long-cadence refresh until the canary-gated primary log floor
  // is finite, then fix a finalized sweep range that is primary-eligible by
  // construction (lo >= primaryLogsFloor). Returns null if the gate never
  // opens — the caps gate then reports it.
  const sweepRange = async (svc, cap = 40) => {
    for (let i = 0; i < cap; i++) {
      const h = (await svc.health())?.networks?.sim;
      const f = h?.primaryLogsFloor;
      if (Number.isFinite(f) && f <= F1()) return { lo: f, hi: F1() };
      await svc.inner?.proxy?.refresh?.().catch(() => {});
      await settle([primary, archive], { quietMs: 60, stablePolls: 1, timeout: 1500 });
    }
    return null;
  };

  // ---- phase 1: cold ----
  const svc1 = await startService(cfg);
  const dbPath = svc1.dbPath;
  cfg.server.dbPath = dbPath; // preserve SQLite across restart
  const rpc = new Rpc(svc1.url, 'sim');
  await settle([primary, archive]);
  const m0 = await scrapeCacheMetrics(metricsPort);
  const stCold = new Stats();
  const node1 = new SimNode(rpc, oracle, [primary, archive], { jitterSeed: 1, stats: stCold });
  await node1.adapterInit();
  const sweep = await sweepRange(svc1);        // probe rounds land before reset
  primary.reset(); archive.reset();            // startup probes excluded
  await coldWorkload(node1, sweep);
  const coldBelowFloor = belowFloorClientLogCalls(primary, Lf, node1.sentLogs);
  // verified-primary exercise: under the honest-pruning model the anchored
  // primary must actually serve eligible finalized client reads of every
  // capability (per-request upstream attribution — probes cannot inflate)
  const coldPrimaryCaps = node1.servedCaps;
  phases.cold = { stats: stCold, up: snapUp(), belowFloorPrimary: coldBelowFloor, metrics: diffMetrics(m0, await scrapeCacheMetrics(metricsPort)) };
  mismatches.push(...stCold.mismatch);
  const dbBytesAfterCold = dbBytes(dbPath);

  // ---- phase 0: all-finalized archive control, identical cold request stream ----
  // The same shared primary reports every finalized capability pruned
  // (explicit errors below F1); heights >= F1 — the anchor itself and all
  // volatile near-head traffic — stay servable, so baseline differs from
  // cold only in finalized/archive routing. archive_only additionally keeps
  // historical client logs off the primary entirely.
  const cfgBase = JSON.parse(JSON.stringify(cfg));
  cfgBase.server.port = await freePort();
  delete cfgBase.server.dbPath;                // fresh SQLite — must not reuse cold's cache
  cfgBase.server.metricsPort = 0;
  cfgBase.networks[0].primaryLogsMode = 'archive_only';
  const savedFloors = { ...primary.floors };
  primary.floors.blocks = primary.floors.receipts = primary.floors.state = F1();
  const svc0 = await startService(cfgBase);
  await settle([primary, archive]);
  const stBase = new Stats();
  const node0 = new SimNode(new Rpc(svc0.url, 'sim'), oracle, [primary, archive], { jitterSeed: 1, stats: stBase });
  await node0.adapterInit();
  primary.reset(); archive.reset();            // startup probes excluded
  await coldWorkload(node0, sweep);            // same bounds -> identical stream
  const coldBaselineCaps = node0.servedCaps;
  phases.baseline = { stats: stBase, up: snapUp(), belowFloorPrimary: belowFloorClientLogCalls(primary, Lf, node0.sentLogs), metrics: null };
  mismatches.push(...stBase.mismatch);
  await svc0.stop();
  primary.floors = savedFloors;                // restore honest-pruning profile

  // ---- restart middleware (SQLite kept) ----
  await svc1.stop();
  const svc2 = await startService(cfg);
  await settle([primary, archive]);

  // ---- phase 2: warm replay, fresh graph state, jittered + regrouped ----
  const stWarm = new Stats();
  const node2 = new SimNode(rpc, oracle, [primary, archive], {
    jitterSeed: 7, stats: stWarm, grouping: 'combined',
    reorder: ((rnd) => (a) => a.slice().sort(() => rnd() - 0.5))(mulberry32(99)),
  });
  primary.reset(); archive.reset();
  const m1 = await scrapeCacheMetrics(metricsPort);
  await node2.adapterInit();
  await node2.backfill(0, F1(), { size0: 24, cap: 72 });
  await node2.ingest();
  phases.warm = { stats: stWarm, up: snapUp(), belowFloorPrimary: belowFloorClientLogCalls(primary, Lf, node2.sentLogs), metrics: diffMetrics(m1, await scrapeCacheMetrics(metricsPort)) };
  mismatches.push(...stWarm.mismatch);
  const prevF = F1();

  // ---- phase 3: extend chain, genuinely new cells, near-head reorg ----
  const before = chain.head;
  const tNew = addr('tokenNew');
  chain.deploy(tNew, 'supertoken', { tokenMeta: { name: 'Super Token N', symbol: 'STN', decimals: 18, underlying: addr('underlyingN') } });
  for (let i = 0; i < 20; i++) {
    if (i === 2) chain.emit(STATIC.factory, SIG('SuperTokenCreated'), [pad32(tNew)]);
    if (i % 2 === 0 && dyn.tokens.length) {
      const t = dyn.tokens[0];
      chain.emit(t, SIG('Transfer'), [pad32(addr('acct1')), pad32(addr('acct2'))]);
      chain.note(addr('acct1')); chain.note(addr('acct2'));
    }
    if (i === 5) chain.emit(STATIC.cfa, SIG('FlowUpdated'), [pad32(dyn.tokens[0] || tNew), pad32(addr('acct3')), pad32(addr('acct4'))]);
    chain.mine({ empty: i % 3 === 2 });
  }
  chain.reorg(2, { mutate: true });
  await new Promise(r => setTimeout(r, 1200)); // outlast volatile 'latest' TTL
  await settle([primary, archive]);
  const stNew = new Stats();
  const node3 = new SimNode(rpc, oracle, [primary, archive], { jitterSeed: 13, stats: stNew });
  primary.reset(); archive.reset();
  const m2 = await scrapeCacheMetrics(metricsPort);
  await node3.adapterInit();
  await node3.backfill(before - 4, F1(), {
    size0: 8, cap: 48,
    classify: (lo, hi) => (hi <= prevF ? 'log' : 'newcell'),
  });
  node3.seen = before - 4;
  await node3.ingest();
  phases.extend = { stats: stNew, up: snapUp(), belowFloorPrimary: belowFloorClientLogCalls(primary, Lf, node3.sentLogs), metrics: diffMetrics(m2, await scrapeCacheMetrics(metricsPort)) };
  mismatches.push(...stNew.mismatch);

  // ---- poisoned-coverage check: re-query cells that primary silently pruned
  const poison = { checked: 0, bad: 0 };
  for (const f of [
    { fromBlock: qty(0), toBlock: qty(Math.min(Lf - 5, F1())), address: STATIC.cfa },
    { fromBlock: qty(0), toBlock: qty(Lf - 1), address: [STATIC.cfa, STATIC.host] },
  ]) {
    const r = await rpc.call('eth_getLogs', [f]);
    poison.checked++;
    const want = oracle.logs(f);
    const good = want && r.json && !r.json.error &&
      JSON.stringify(canonLogs(r.json.result)) === JSON.stringify(canonLogs(want));
    if (!good) poison.bad++;
  }

  const summary = {
    mismatches,
    dbBytes: dbBytes(dbPath), dbBytesAfterCold,
    phases: Object.fromEntries(Object.entries(phases).map(([k, p]) => [k, {
      requests: p.stats.lat.length,
      up: p.up,
      belowFloorPrimary: p.belowFloorPrimary,
      buckets: p.stats.buckets,
      ratios: { point: p.stats.ratio('point'), log: p.stats.ratio('log'), newcell: p.stats.ratio('newcell') },
      latP50: p.stats.pct(0.5), latP99: p.stats.pct(0.99),
      metrics: p.metrics,
    }])),
    thresholds,
    poison,
    coldPrimaryCaps,
    coldBaselineCaps,
    archiveSpend: null,
    warmOverall: null,
    thresholdFails: [],
  };
  // strict gates: >95% overall warm hits on eligible historical point+log
  // requests; >99% warm full log coverage; both need adequate denominators.
  const w = phases.warm.stats;
  const wp = w.buckets.point || { n: 0, hit: 0 };
  const wl = w.buckets.log || { n: 0, hit: 0 };
  const overallN = wp.n + wl.n;
  const overallHit = overallN ? (wp.hit + wl.hit) / overallN : 0;
  summary.warmOverall = { n: overallN, hit: wp.hit + wl.hit, rate: overallHit };
  if (overallN < thresholds.minOverall) {
    summary.thresholdFails.push(`warm eligible denominator ${overallN} < ${thresholds.minOverall}`);
  } else if (overallHit <= thresholds.overall) {
    summary.thresholdFails.push(`warm overall hit ${overallHit.toFixed(3)} <= ${thresholds.overall} (${wp.hit + wl.hit}/${overallN})`);
  }
  if (wl.n < thresholds.minLog) {
    summary.thresholdFails.push(`warm log denominator ${wl.n} < ${thresholds.minLog}`);
  } else if (wl.hit / wl.n <= thresholds.log) {
    summary.thresholdFails.push(`warm log coverage ${(wl.hit / wl.n).toFixed(3)} <= ${thresholds.log} (${wl.hit}/${wl.n})`);
  }
  if (poison.bad > 0) summary.thresholdFails.push(`poisoned coverage: ${poison.bad}/${poison.checked} checks wrong`);
  // routing gates: zero below-floor client log calls on primary in every
  // phase (a watermark fence must precede any eligible primary fill);
  // cold sync must exercise verified-primary reads of every capability;
  // archive spend must drop significantly vs the archive_only baseline.
  for (const [name, p] of Object.entries(phases)) {
    if (p.belowFloorPrimary > 0) {
      summary.thresholdFails.push(`phase ${name}: ${p.belowFloorPrimary} below-floor eth_getLogs reached primary`);
    }
  }
  for (const cap of ['blocks', 'receipts', 'state', 'logs']) {
    if (!(coldPrimaryCaps[cap] > 0)) summary.thresholdFails.push(`cold: primary served no finalized client ${cap} reads`);
  }
  const archBase = phases.baseline.up.archive;
  const archCold = phases.cold.up.archive;
  summary.archiveSpend = { baseline: archBase, verified: archCold, ratio: archBase ? archCold / archBase : null };
  if (summary.archiveSpend.ratio === null || summary.archiveSpend.ratio > thresholds.archiveSpendRatio) {
    summary.thresholdFails.push(`archive spend ratio ${summary.archiveSpend.ratio?.toFixed(3)} > ${thresholds.archiveSpendRatio} (${archCold}/${archBase})`);
  }

  log('--- sim report ---');
  log(`mismatches=${mismatches.length} thresholdFails=${summary.thresholdFails.length}`);
  for (const m of mismatches.slice(0, 10)) log('  MISMATCH', m);
  for (const f of summary.thresholdFails) log('  THRESHOLD', f);
  for (const [name, p] of Object.entries(summary.phases)) {
    log(`phase ${name}: requests=${p.requests} primary=${p.up.primary} archive=${p.up.archive} belowFloorPrimary=${p.belowFloorPrimary}` +
      ` primaryByMethod=${JSON.stringify(p.up.primaryByMethod)}`);
    for (const [c, b] of Object.entries(p.buckets)) log(`   ${c}: n=${b.n} zero-fetch=${b.hit} upstreamElems=${b.fetched}`);
    log(`   ratios: point=${p.ratios.point?.toFixed(3)} log=${p.ratios.log?.toFixed(3)} newcell=${p.ratios.newcell?.toFixed(3)} latP50=${p.latP50}ms latP99=${p.latP99}ms`);
    if (p.metrics) log(`   metrics rpc_cache_requests_total: ${JSON.stringify(p.metrics)}`);
  }
  log(`dbBytes=${summary.dbBytes} (after cold ${dbBytesAfterCold})`);
  log(`warm overall: ${summary.warmOverall.hit}/${summary.warmOverall.n} = ${summary.warmOverall.rate.toFixed(3)} (threshold >${thresholds.overall})`);
  log(`poisoned coverage: ${poison.bad}/${poison.checked} checks wrong`);
  log(`cold primary caps: ${JSON.stringify(coldPrimaryCaps)} (baseline ${JSON.stringify(coldBaselineCaps)})`);
  log(`archive spend: baseline=${archBase} verified=${archCold} ratio=${summary.archiveSpend.ratio?.toFixed(3)} (threshold <=${thresholds.archiveSpendRatio})`);
  await svc2.stop();
  primary.close(); archive.close();
  return summary;
}
function diffMetrics(a, b) {
  if (!a || !b) return b;
  const out = {};
  for (const k of Object.keys(b)) out[k] = b[k] - (a[k] || 0);
  return out;
}

if (require.main === module) {
  const args = process.argv.slice(2);
  const opt = {};
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--seed') opt.seed = +args[++i];
    if (args[i] === '--blocks') opt.blocks = +args[++i];
    if (args[i] === '--quiet') opt.quiet = true;
  }
  runSim(opt).then(s => {
    const bad = s.mismatches.length || s.thresholdFails.length;
    process.exit(bad ? 1 : 0);
  }).catch(e => { console.error(e); process.exit(2); });
}

module.exports = { runSim, buildChain, SimNode, verify, Stats, STATIC, EV, SIG };
