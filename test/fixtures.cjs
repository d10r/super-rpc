'use strict';
// Deterministic fake-EVM-chain fixtures for super-rpc v2 tests.
// Chain = authoritative world. Upstream = scripted JSON-RPC HTTP server over it.
// Oracle = independent expected-result computation (separate matcher).

const crypto = require('node:crypto');
const http = require('node:http');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawn: spawnProc } = require('node:child_process');

// ---------- hex / abi helpers ----------
const sha256hex = (s) => '0x' + crypto.createHash('sha256').update(s).digest('hex');
const qty = (n) => '0x' + BigInt(n).toString(16);
const unqty = (q) => (typeof q === 'number' ? q : parseInt(q, 16));
const lc = (h) => (typeof h === 'string' ? h.toLowerCase() : h);
const addr = (tag) => sha256hex('addr:' + tag).slice(0, 42);
const sigTopic = (name) => sha256hex('sig:' + name);
const pad32 = (h) => '0x' + h.slice(2).padStart(64, '0');
const encAddr = (a) => pad32(a);
const encUint = (n) => '0x' + BigInt(n).toString(16).padStart(64, '0');
const encBytes32 = (h) => pad32(h);
function encString(s) {
  const hex = Buffer.from(s, 'utf8').toString('hex');
  const len = Math.ceil(hex.length / 64) * 64;
  return encUint(hex.length / 2).slice(2) + hex.padEnd(len, '0');
}
function encStringDyn(s) {
  // standalone dynamic string return: offset + len + data
  const hex = Buffer.from(s, 'utf8').toString('hex');
  const len = Math.ceil(hex.length / 64) * 64 || 64;
  return '0x' + encUint(32).slice(2) + encUint(hex.length / 2).slice(2) + hex.padEnd(len, '0');
}
// invented 4-byte selectors: the chain is fake, only consistency matters
const selector = (name) => sha256hex('sel:' + name).slice(0, 10);
function encodeCall(name, argTypes, values) {
  let head = '', tail = '', off = argTypes.length * 32;
  for (let i = 0; i < argTypes.length; i++) {
    if (argTypes[i] === 'string') {
      head += encUint(off).slice(2);
      const body = encString(values[i]);
      tail += body;
      off += body.length / 2;
    } else if (argTypes[i] === 'address') head += encAddr(values[i]).slice(2);
    else head += encUint(values[i]).slice(2);
  }
  return selector(name) + head + tail;
}
function mulberry32(seed) {
  let a = seed >>> 0;
  return () => {
    a |= 0; a = (a + 0x6D2B79F5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

// ---------- recognized upstream fault strings ----------
// Must match classifier fingerprints in src/rpc.ts (classifyRpcError) incl.
// the Reth "earliest available N" hint regex.
const ERR = {
  reth: (earliest) => `historical state for requested height is pruned, earliest available ${earliest}`,
  missingTrie: 'missing trie node',
  stateNA: 'historical state not available',
  headerNF: 'header not found',
  unknownBlock: 'unknown block',
  rangeLimit: (max) => `block range exceeds the limit of ${max} blocks`,
  addrLimit: 'exceed max addresses',
  topicLimit: 'exceed max topics',
  resultLimit: 'query returned more than 10000 results',
};

// ---------- deterministic chain ----------
class Chain {
  constructor({ seed = 1, genesis = 0, finalityDepth = 64, safeDepth = 8 } = {}) {
    this.seed = seed;
    this.genesis = genesis;
    this.finalityDepth = finalityDepth;
    this.safeDepth = safeDepth;
    this.blocks = [];           // canonical; blocks[i].number = genesis + i
    this.byHash = new Map();    // every mined block incl. orphans
    this.orphaned = new Set();  // hashes no longer canonical
    this.fork = 0;
    this.pending = [];          // {address, topics, data} for next block
    this.head = genesis - 1;
    // semantic state (authoritative truth the oracle also reads)
    this.deploys = new Map();   // address -> {type, height, meta}
    this.tokenMeta = new Map(); // token -> {name,symbol,decimals,underlying,logic}
    this.listed = new Set();    // resolver keys supertokens.v1.<sym>
    this.manifests = new Map(); // account -> bytes32 manifest hash
    this.flowHist = new Map();  // 'tok|snd|rcv' -> [{height, flowRate, deposit}]
    this.activity = new Map();  // account -> [heights] (balance-relevant)
    this.hostAddr = null;
    this.togaAddr = null;
    this.govAddrs = [];
  }
  height() { return this.head; }
  finalizedHeight() { return Math.max(this.genesis - 1, this.head - this.finalityDepth); }
  safeHeight() { return Math.max(this.genesis - 1, this.head - this.safeDepth); }
  deploy(a, type, meta = {}) {
    this.deploys.set(lc(a), { type, height: this.head + 1, meta });
    if (type === 'host') this.hostAddr = lc(a);
    if (type === 'governance') this.govAddrs.push(lc(a));
    if (type === 'toga') this.togaAddr = lc(a);
    if (meta.tokenMeta) this.tokenMeta.set(lc(a), meta.tokenMeta);
  }
  touch(acct) { const k = lc(acct); if (!this.activity.has(k)) this.activity.set(k, []); }
  note(acct) { const k = lc(acct); (this.activity.get(k) || this.activity.set(k, []).get(k)).push(this.head + 1); }
  emit(contract, topic0, extraTopics = [], data = '0x') {
    const ev = { address: lc(contract), topics: [lc(topic0), ...extraTopics.map(lc)], data };
    this.pending.push(ev);
    return ev;
  }
  mine({ empty = false } = {}) {
    const n = this.head + 1;
    const parentHash = this.blocks.length ? this.blocks[this.blocks.length - 1].hash : sha256hex(`gen:${this.seed}`);
    const events = empty ? [] : this.pending.splice(0);
    const txs = [];
    const logs = [];
    let li = 0;
    // group events into txs, 1..3 per tx
    for (let i = 0; i < events.length; ) {
      const k = Math.min(events.length - i, 1 + ((n + i) % 3));
      const th = sha256hex(`tx:${this.seed}:${this.fork}:${n}:${i}`);
      const tx = {
        hash: th, nonce: qty(i), blockHash: null, blockNumber: qty(n), transactionIndex: qty(txs.length),
        from: addr(`sender${(n + i) % 7}`), to: events[i].address, value: '0x0', gas: qty(21000),
        gasPrice: qty(1e9), input: '0x', type: '0x2', chainId: qty(8811), v: '0x0', r: pad32('0x1'), s: pad32('0x2'),
      };
      for (let j = 0; j < k; j++, i++) {
        const e = events[i];
        logs.push({
          address: e.address, topics: e.topics, data: e.data,
          blockNumber: qty(n), blockHash: null, transactionHash: th,
          transactionIndex: qty(txs.length), logIndex: qty(li++), removed: false,
        });
      }
      txs.push(tx);
    }
    const b = {
      number: qty(n), hash: sha256hex(`blk:${this.seed}:${this.fork}:${n}:${logs.length}:${txs.length}`),
      parentHash, nonce: '0x0000000000000000', sha3Uncles: sha256hex('uncles'),
      logsBloom: '0x' + '0'.repeat(512), transactionsRoot: sha256hex(`txr:${n}:${this.fork}`),
      stateRoot: sha256hex(`sr:${n}:${this.fork}`), receiptsRoot: sha256hex(`rr:${n}:${this.fork}`),
      miner: addr('miner'), difficulty: '0x0', totalDifficulty: '0x0', extraData: '0x',
      size: qty(1000 + logs.length), gasLimit: qty(3e7), gasUsed: qty(21000 * txs.length),
      timestamp: qty(1700000000 + n * 2), baseFeePerGas: qty(1e9),
      mixHash: sha256hex(`mix:${n}:${this.fork}`), transactions: txs, uncles: [],
      _logs: logs, _fork: this.fork,
    };
    for (const l of logs) l.blockHash = b.hash;
    for (const t of txs) t.blockHash = b.hash;
    this.blocks.push(b);
    this.byHash.set(lc(b.hash), b);
    this.head = n;
    return b;
  }
  mineEmpty(k = 1) { for (let i = 0; i < k; i++) this.mine({ empty: true }); }
  reorg(depth, { mutate } = {}) {
    const cut = this.blocks.length - depth;
    const removed = this.blocks.splice(cut);
    for (const b of removed) this.orphaned.add(lc(b.hash));
    this.fork++;
    this.head = cut ? this.blocks[cut - 1].number === undefined ? this.genesis - 1 : unqty(this.blocks[cut - 1].number) : this.genesis - 1;
    // salvage events with optional mutation so the new fork differs
    const salvaged = removed.flatMap(b => b._logs.map(l => ({ address: l.address, topics: [...l.topics], data: l.data })));
    if (mutate) salvaged.forEach((e, i) => { if (i % 3 === 0) e.data = e.data === '0x' ? '0xdead' : e.data; });
    this.pending = salvaged;
    while (this.pending.length || this.blocks.length < cut + depth) this.mine({ empty: this.pending.length === 0 });
    return removed;
  }
  block(n) { const i = n - this.genesis; return i >= 0 && i < this.blocks.length ? this.blocks[i] : null; }
  blockByHash(h) { return this.byHash.get(lc(h)) || null; }
  txByHash(h) {
    for (const b of this.blocks) for (const t of b.transactions) if (lc(t.hash) === lc(h)) return { tx: t, block: b };
    return null;
  }
  setFlow(tok, snd, rcv, flowRate, deposit) {
    const k = `${lc(tok)}|${lc(snd)}|${lc(rcv)}`;
    if (!this.flowHist.has(k)) this.flowHist.set(k, []);
    this.flowHist.get(k).push({ height: this.head + 1, flowRate, deposit });
  }
  // ---------- state dispatch at height h (authoritative) ----------
  callAt(to, data, h) {
    to = lc(to);
    const sel = data.slice(0, 10);
    const args = data.slice(10);
    const dep = this.deploys.get(to);
    const read32 = (i) => '0x' + args.slice(i * 64, i * 64 + 64);
    const rdAddr = (i) => '0x' + args.slice(i * 64 + 24, i * 64 + 64);
    if (sel === selector('getHost()')) {
      if (!dep) return { revert: 'execution reverted' };
      return { result: encAddr(this.hostAddr || addr('host0')) };
    }
    if (sel === selector('getUnderlyingToken()')) {
      const m = this.tokenMeta.get(to);
      if (!m || !m.underlying) return { revert: 'execution reverted: no underlying' };
      return { result: encAddr(m.underlying) };
    }
    if (sel === selector('name()') || sel === selector('symbol()')) {
      const m = this.tokenMeta.get(to);
      if (!m) return { revert: 'execution reverted' };
      return { result: encStringDyn(sel === selector('name()') ? m.name : m.symbol) };
    }
    if (sel === selector('decimals()')) {
      const m = this.tokenMeta.get(to);
      if (!m) return { revert: 'execution reverted' };
      return { result: encUint(m.decimals) };
    }
    if (sel === selector('realtimeBalanceOfNow(address)')) {
      const acct = lc(rdAddr(0));
      const acts = (this.activity.get(acct) || []).filter(x => x <= h);
      return { result: encUint(1000n + 7n * BigInt(acts.length)) };
    }
    if (sel === selector('get(string)')) {
      const off = parseInt(read32(0), 16), len = parseInt(read32(off / 32), 16);
      const key = Buffer.from(args.slice(off * 2 + 2, off * 2 + 2 + len * 2), 'hex').toString('utf8');
      return { result: encAddr(this.listed.has(key) ? addr('listed:' + key) : '0x0000000000000000000000000000000000000000') };
    }
    if (sel === selector('getAppManifest(address)')) {
      const m = this.manifests.get(lc(rdAddr(0)));
      return { result: m ? encBytes32(m) : '0x' + '0'.repeat(64) };
    }
    if (sel === selector('getFlow(address,address,address)')) {
      const k = `${lc(rdAddr(0))}|${lc(rdAddr(1))}|${lc(rdAddr(2))}`;
      const hist = (this.flowHist.get(k) || []).filter(x => x.height <= h);
      const cur = hist[hist.length - 1] || { flowRate: 0, deposit: 0 };
      return { result: '0x' + encUint(0).slice(2) + encUint(cur.flowRate).slice(2) + encUint(cur.deposit).slice(2) + encUint(0).slice(2) };
    }
    return { revert: 'execution reverted: unknown selector' };
  }
  codeAt(a, h) {
    const dep = this.deploys.get(lc(a));
    return dep && dep.height <= h ? '0x60006000' : '0x';
  }
  storageAt(a, slot, h) {
    const dep = this.deploys.get(lc(a));
    if (!dep || dep.height > h) return '0x' + '0'.repeat(64);
    return sha256hex(`slot:${lc(a)}:${lc(slot)}`).replace(/^0x/, '0x');
  }
  balanceAt(a, h) {
    const acts = (this.activity.get(lc(a)) || []).filter(x => x <= h).length;
    return qty(100 + acts);
  }
}

// ---------- block / receipt rendering ----------
function renderBlock(b, fullTxs) {
  const rest = { ...b };
  delete rest._logs; delete rest._fork;
  return { ...rest, transactions: fullTxs ? b.transactions : b.transactions.map(t => t.hash) };
}
function renderReceipt(tx, block) {
  const logs = block._logs.filter(l => lc(l.transactionHash) === lc(tx.hash));
  return {
    transactionHash: tx.hash, transactionIndex: tx.transactionIndex,
    blockHash: block.hash, blockNumber: block.number,
    from: tx.from, to: tx.to, cumulativeGasUsed: qty(21000 * (unqty(tx.transactionIndex) + 1)),
    gasUsed: qty(21000), contractAddress: null, logs,
    logsBloom: '0x' + '0'.repeat(512), status: '0x1', type: '0x2', effectiveGasPrice: qty(1e9),
  };
}
function blockReceipts(block) { return block.transactions.map(t => renderReceipt(t, block)); }

// ---------- geth-style log filter matching (upstream view) ----------
function matchLogUpstream(log, filter) {
  const a = filter.address;
  if (a !== undefined && a !== null && !(Array.isArray(a) && a.length === 0)) {
    const set = (Array.isArray(a) ? a : [a]).map(lc);
    if (!set.includes(lc(log.address))) return false;
  }
  const t = filter.topics;
  if (Array.isArray(t)) {
    for (let i = 0; i < t.length; i++) {
      // positional requirement applies even to wildcard slots (geth:
      // [null] rejects topicless logs)
      if (log.topics.length <= i) return false;
      const pos = t[i];
      if (pos === null || pos === undefined) continue;
      if (Array.isArray(pos) && (pos.length === 0 || pos.includes(null))) continue;
      const opts = (Array.isArray(pos) ? pos : [pos]).map(lc);
      if (!opts.includes(lc(log.topics[i]))) return false;
    }
  }
  if (filter.blockHash) return lc(log.blockHash) === lc(filter.blockHash);
  return true;
}
function upstreamLogs(chain, filter) {
  const out = [];
  if (filter.blockHash) {
    const b = chain.blockByHash(filter.blockHash);
    if (!b) return null; // unknown block
    for (const l of b._logs) if (matchLogUpstream(l, filter)) out.push(l);
    return out;
  }
  let lo = filter.fromBlock !== undefined ? resolveTag(chain, filter.fromBlock) : chain.genesis;
  let hi = filter.toBlock !== undefined ? resolveTag(chain, filter.toBlock) : chain.head;
  for (let n = lo; n <= hi; n++) {
    const b = chain.block(n);
    if (!b) continue;
    for (const l of b._logs) if (matchLogUpstream(l, filter)) out.push(l);
  }
  return out;
}
function resolveTag(chain, tag) {
  if (typeof tag === 'number') return tag;
  if (tag === 'latest' || tag === 'pending') return chain.head;
  if (tag === 'finalized') return chain.finalityDepth === Infinity ? chain.head : Math.max(chain.genesis - 1, chain.head - chain.finalityDepth);
  if (tag === 'safe') return Math.max(chain.genesis, chain.head - chain.safeDepth);
  if (tag === 'earliest') return chain.genesis;
  return unqty(tag);
}

// ---------- fake upstream JSON-RPC server ----------
class Upstream {
  constructor({ chain, name = 'up', chainId = 8811 } = {}) {
    this.chain = chain;
    this.name = name;
    this.chainId = chainId;
    this.lag = 0;                    // head lag behind chain
    this.forkView = null;            // optional divergent blocks map
    this.floors = { state: null, blocks: null, receipts: null, logs: null };
    this.pruneError = 'reth';        // 'reth' | 'trie' | 'stateNA' | 'header'
    this.silentLogsBelow = null;     // drop matching logs below this height
    this.partialLogsBelow = null;    // drop every 2nd log below this height
    this.corruptAt = null;           // Set of heights -> return wrong log data
    this.receiptsForm = 'all';       // 'all' | 'number-only' | 'object-only'
    this.receiptsFault = null;       // {skip:hash}|{dup:hash}|{wrongBlock:height}|{emptyFor:[h..]}
    this.limits = null;              // {range,addresses,topics,results}
    this.offline = false;
    this.httpStatus = null;          // {code,retryAfter}
    this.hang = false;
    this.delayMs = 0;
    this.malformed = false;
    this.batchPolicy = 'ok';         // 'ok' | 'reject' | 'partial-fail'
    this.txLookupFloor = null;       // individual tx lookup pruning vs block receipts
    this.calls = 0;                  // JSON-RPC elements seen
    this.envelopes = 0;              // HTTP posts seen
    this.byMethod = new Map();
    this.log = [];                   // [{method,tag}] element trace
    this.server = null;
    this.url = null;
  }
  async start() {
    this.server = http.createServer((req, res) => this._onReq(req, res));
    await new Promise((r) => this.server.listen(0, '127.0.0.1', r));
    this.url = `http://127.0.0.1:${this.server.address().port}`;
    return this;
  }
  close() { try { this.server?.close(); } catch { /* already closed */ } this.server = null; }
  reset() { this.calls = 0; this.envelopes = 0; this.byMethod.clear(); this.log = []; }
  count(sub) { return this.log.filter(e => !sub || e.method === sub || e.tag === sub).length; }
  _onReq(req, res) {
    if (this.offline) { res.writeHead(503); res.end('down'); return; }
    if (this.httpStatus) {
      const h = {};
      if (this.httpStatus.retryAfter) h['retry-after'] = String(this.httpStatus.retryAfter);
      res.writeHead(this.httpStatus.code, h); res.end('error'); return;
    }
    if (this.hang) return; // never respond
    let body = '';
    req.on('data', c => (body += c));
    req.on('end', () => {
      const done = (payload, code = 200) => {
        res.writeHead(code, { 'content-type': 'application/json' });
        res.end(this.malformed ? '{"jsonrpc":' : typeof payload === 'string' ? payload : JSON.stringify(payload));
      };
      setTimeout(() => {
        let reqObj;
        try { reqObj = JSON.parse(body); } catch { return done({ jsonrpc: '2.0', id: null, error: { code: -32700, message: 'parse error' } }); }
        const isArr = Array.isArray(reqObj);
        if (isArr && this.batchPolicy === 'reject') {
          return done({ jsonrpc: '2.0', id: null, error: { code: -32600, message: 'batch requests not supported' } });
        }
        const items = isArr ? reqObj : [reqObj];
        const replies = [];
        items.forEach((el, i) => {
          const reply = this._element(el, isArr && this.batchPolicy === 'partial-fail' && i % 2 === 0);
          if (reply !== null) replies.push(reply);
        });
        this.envelopes++;
        done(isArr ? replies : (replies[0] || null));
      }, this.delayMs);
    });
  }
  _element(el, forceFail) {
    if (!el || typeof el !== 'object' || el.jsonrpc !== '2.0' || typeof el.method !== 'string') {
      return { jsonrpc: '2.0', id: el && el.id !== undefined ? el.id : null, error: { code: -32600, message: 'invalid request' } };
    }
    const notify = el.id === undefined;
    this.calls++;
    this.byMethod.set(el.method, (this.byMethod.get(el.method) || 0) + 1);
    const tag = Array.isArray(el.params) ? JSON.stringify(el.params).slice(0, 80) : '';
    this.log.push({ method: el.method, params: el.params, tag });
    const id = el.id === undefined ? null : el.id;
    const err = (code, message, data) => ({ jsonrpc: '2.0', id, error: data === undefined ? { code, message } : { code, message, data } });
    const ok = (result) => ({ jsonrpc: '2.0', id, result });
    if (forceFail) return notify ? null : err(-32000, 'internal error');
    if (notify) { this._dispatch(el.method, el.params || []); return null; }
    let out;
    try { out = this._dispatch(el.method, el.params || []); }
    catch (e) { return err(e.code || -32000, e.message || 'upstream error', e.data); }
    if (out && out.__error) return err(out.code ?? -32000, out.message);
    return ok(out === undefined ? null : out);
  }
  _blocksBelow(h, floor) { return floor !== null && h !== null && h < floor; }
  _pruneErr(kind) {
    const floor = this.floors[kind] ?? 0;
    if (this.pruneError === 'reth') return { __error: true, code: -32000, message: ERR.reth(floor) };
    if (this.pruneError === 'trie') return { __error: true, code: -32000, message: `missing trie node ${sha256hex('x').slice(2)}` };
    if (this.pruneError === 'stateNA') return { __error: true, code: -32000, message: ERR.stateNA };
    return { __error: true, code: -32000, message: ERR.headerNF };
  }
  _resolveHeight(sel) {
    // sel: quantity/tag string | '0xhash' | {blockHash}|{blockNumber}|{blockNumber,requireCanonical}
    if (sel === undefined || sel === null) return this.chain.head - this.lag;
    if (typeof sel === 'object') {
      if (sel.blockHash) { const b = this.chain.blockByHash(sel.blockHash); return b ? unqty(b.number) : null; }
      if (sel.blockNumber !== undefined) return resolveTag(this.chain, sel.blockNumber);
      return null;
    }
    if (typeof sel === 'string' && sel.length === 66) { const b = this.chain.blockByHash(sel); return b ? unqty(b.number) : null; }
    // moving tags clamp to this upstream's view; explicit quantities do not
    const isQty = typeof sel === 'number' || /^0x[0-9a-fA-F]+$/.test(sel);
    const n = resolveTag(this.chain, sel);
    return isQty ? n : Math.min(n, this.chain.head - this.lag);
  }
  _dispatch(method, params) {
    const c = this.chain;
    const headHere = c.head - this.lag;
    const p = params || [];
    switch (method) {
      case 'web3_clientVersion': return 'FakeUpstream/1.0';
      case 'net_version': return String(this.chainId);
      case 'eth_chainId': return qty(this.chainId);
      case 'eth_syncing': return false;
      case 'eth_blockNumber': return qty(headHere);
      case 'eth_gasPrice': return qty(1e9);
      case 'eth_getBlockByNumber': {
        let n = this._resolveHeight(p[0]);
        if (n > headHere) return null;
        if (this._blocksBelow(n, this.floors.blocks)) return this._pruneErr('blocks');
        const b = c.block(n);
        return b ? renderBlock(b, !!p[1]) : null;
      }
      case 'eth_getBlockByHash': {
        const b = c.blockByHash(p[0]);
        if (!b) return null;
        if (unqty(b.number) > headHere) return null;
        if (this._blocksBelow(unqty(b.number), this.floors.blocks)) return this._pruneErr('blocks');
        return renderBlock(b, !!p[1]);
      }
      case 'eth_getBlockReceipts': {
        const sel = p[0];
        const isHashForm = (typeof sel === 'string' && sel.length === 66) || (sel && typeof sel === 'object' && sel.blockHash);
        if (this.receiptsForm === 'number-only' && isHashForm) {
          return { __error: true, code: -32602, message: 'blockHash selector not supported' };
        }
        if (this.receiptsForm === 'object-only' && typeof sel === 'string') {
          return { __error: true, code: -32602, message: 'block tag selector not supported' };
        }
        const n = this._resolveHeight(sel);
        if (n === null) return null;
        const b = c.block(n);
        if (!b || unqty(b.number) > headHere) return null;
        if (this._blocksBelow(n, this.floors.receipts)) return this._pruneErr('receipts');
        let rc = blockReceipts(b);
        if (this.receiptsFault) {
          const f = this.receiptsFault;
          if (f.emptyFor && f.emptyFor.includes(n) && rc.length) return [];
          if (f.skip && rc.length > 1) rc = rc.filter(r => lc(r.transactionHash) !== lc(f.skip));
          if (f.dup && rc.length > 1) rc = [...rc, rc[0]];
          if (f.wrongBlock === n && rc.length) rc = rc.map(r => ({ ...r, blockHash: sha256hex('wrong') }));
        }
        return rc;
      }
      case 'eth_getTransactionReceipt': {
        const found = c.txByHash(p[0]);
        if (!found) return null;
        const n = unqty(found.block.number);
        if (n > headHere) return null;
        if (this.txLookupFloor !== null && n < this.txLookupFloor) return null;
        if (this._blocksBelow(n, this.floors.receipts)) return this._pruneErr('receipts');
        return renderReceipt(found.tx, found.block);
      }
      case 'eth_getTransactionByHash': {
        const found = c.txByHash(p[0]);
        if (!found) return null;
        const n = unqty(found.block.number);
        if (n > headHere) return null;
        if (this._blocksBelow(n, this.floors.blocks)) return this._pruneErr('blocks');
        return found.tx;
      }
      case 'eth_getLogs': {
        const f = p[0] || {};
        if (f.blockHash && (f.fromBlock !== undefined || f.toBlock !== undefined)) {
          return { __error: true, code: -32602, message: 'cannot specify blockHash with fromBlock/toBlock' };
        }
        const lo = f.blockHash ? null : (f.fromBlock !== undefined ? resolveTag(c, f.fromBlock) : c.genesis);
        const hi = f.blockHash ? null : (f.toBlock !== undefined ? resolveTag(c, f.toBlock) : headHere);
        if (!f.blockHash && lo !== null && this._blocksBelow(lo, this.floors.logs)) {
          // a range partially below the floor -> explicit providers error; silent mode is separate
          if (!this.silentLogsBelow && !this.partialLogsBelow) return this._pruneErr('logs');
        }
        if (this.limits) {
          const L = this.limits;
          if (L.range && hi !== null && lo !== null && hi - lo + 1 > L.range) {
            return { __error: true, code: -32000, message: ERR.rangeLimit(L.range) };
          }
          if (L.addresses) {
            const a = Array.isArray(f.address) ? f.address.length : f.address ? 1 : 0;
            if (a > L.addresses) return { __error: true, code: -32000, message: ERR.addrLimit };
          }
          if (L.topics && Array.isArray(f.topics)) {
            for (const pos of f.topics) {
              if (Array.isArray(pos) && pos.filter(x => x !== null).length > L.topics) {
                return { __error: true, code: -32000, message: ERR.topicLimit };
              }
            }
          }
        }
        let rows = upstreamLogs(c, f);
        if (rows === null) return { __error: true, code: -32000, message: ERR.unknownBlock };
        // silent pruning: fabricate empty/partial results below a boundary
        if (this.silentLogsBelow !== null || this.partialLogsBelow !== null) {
          rows = rows.filter((l, i) => {
            const h = unqty(l.blockNumber);
            if (this.silentLogsBelow !== null && h < this.silentLogsBelow) return false;
            if (this.partialLogsBelow !== null && h < this.partialLogsBelow) return i % 2 === 0;
            return true;
          });
        }
        if (this.corruptAt) {
          rows = rows.map(l => this.corruptAt.has(unqty(l.blockNumber)) ? { ...l, data: '0xbeef' } : l);
        }
        if (this.limits && this.limits.results != null && rows.length > this.limits.results) {
          return { __error: true, code: -32000, message: ERR.resultLimit };
        }
        return rows;
      }
      case 'eth_call': case 'eth_getCode': case 'eth_getStorageAt': case 'eth_getBalance': {
        const selArg = method === 'eth_call' ? p[1] : method === 'eth_getStorageAt' ? p[2] : p[1];
        const n = this._resolveHeight(selArg);
        if (n === null) return { __error: true, code: -32000, message: ERR.unknownBlock };
        if (n > headHere) return { __error: true, code: -32000, message: 'header not found' };
        if (this._blocksBelow(n, this.floors.state)) return this._pruneErr('state');
        if (method === 'eth_call') {
          const r = c.callAt(p[0].to, p[0].data || '0x', n);
          if (r.revert) return { __error: true, code: 3, message: 'execution reverted', data: '0x' };
          return r.result;
        }
        if (method === 'eth_getCode') return c.codeAt(p[0], n);
        if (method === 'eth_getStorageAt') return c.storageAt(p[0], p[1], n);
        return c.balanceAt(p[0], n);
      }
      case 'eth_sendRawTransaction': case 'eth_estimateGas':
        return { __error: true, code: -32601, message: `${method} not supported by fixture` };
      default:
        return { __error: true, code: -32601, message: `the method ${method} does not exist/is not available` };
    }
  }
}

// ---------- independent oracle ----------
// Deliberately separate matcher: oracle resolves expected logs from semantic
// filter intent (address set, positional topic sets) via its own pass.
class Oracle {
  constructor(chain) { this.chain = chain; }
  _tag(sel) {
    if (sel === undefined || sel === null) return this.chain.head;
    if (typeof sel === 'object') {
      if (sel.blockHash) { const b = this.chain.blockByHash(sel.blockHash); return b ? unqty(b.number) : null; }
      if (sel.blockNumber !== undefined) return resolveTag(this.chain, sel.blockNumber);
    }
    if (typeof sel === 'string' && sel.length === 66) { const b = this.chain.blockByHash(sel); return b ? unqty(b.number) : null; }
    return resolveTag(this.chain, sel);
  }
  logs(filter) {
    const addrSet = (() => {
      const a = filter.address;
      if (a === undefined || a === null) return null;
      const arr = Array.isArray(a) ? a : [a];
      if (!arr.length) return null;
      return new Set(arr.map(lc));
    })();
    const posSets = (Array.isArray(filter.topics) ? filter.topics : []).map(pos => {
      if (pos === null || pos === undefined) return null;
      const arr = Array.isArray(pos) ? pos : [pos];
      if (!arr.length || arr.includes(null)) return null;
      return new Set(arr.map(lc));
    });
    const accepts = (l) => {
      if (addrSet && !addrSet.has(lc(l.address))) return false;
      for (let i = 0; i < posSets.length; i++) {
        // positional requirement applies even to wildcard slots
        if (l.topics.length <= i) return false;
        if (!posSets[i]) continue;
        if (!posSets[i].has(lc(l.topics[i]))) return false;
      }
      return true;
    };
    let blocks;
    if (filter.blockHash) {
      const b = this.chain.blockByHash(filter.blockHash);
      if (!b) return null;
      blocks = [b];
    } else {
      const lo = filter.fromBlock !== undefined ? this._tag(filter.fromBlock) : this.chain.genesis;
      const hi = filter.toBlock !== undefined ? this._tag(filter.toBlock) : this.chain.head;
      if (lo === null || hi === null || lo > hi) return [];
      blocks = [];
      for (let n = lo; n <= hi; n++) { const b = this.chain.block(n); if (b) blocks.push(b); }
    }
    return blocks.flatMap(b => b._logs.filter(accepts)).sort((a, b) => unqty(a.blockNumber) - unqty(b.blockNumber) || unqty(a.logIndex) - unqty(b.logIndex));
  }
  blockByNumber(sel, full) {
    const n = this._tag(sel);
    if (n === null) return null;
    const b = this.chain.block(n);
    return b ? renderBlock(b, !!full) : null;
  }
  blockByHash(h, full) {
    const b = this.chain.blockByHash(h);
    return b ? renderBlock(b, !!full) : null;
  }
  blockReceipts(sel) {
    const n = this._tag(sel);
    if (n === null) return null;
    const b = this.chain.block(n);
    return b ? blockReceipts(b) : null;
  }
  txReceipt(h) { const f = this.chain.txByHash(h); return f ? renderReceipt(f.tx, f.block) : null; }
  txByHash(h) { const f = this.chain.txByHash(h); return f ? f.tx : null; }
  call(tx, sel) { const n = this._tag(sel === undefined ? 'latest' : sel); const r = this.chain.callAt(tx.to, tx.data || '0x', n); return r.revert ? { error: r.revert } : { result: r.result }; }
  code(a, sel) { const n = this._tag(sel); return this.chain.codeAt(a, n); }
  storageAt(a, s, sel) { const n = this._tag(sel); return this.chain.storageAt(a, s, n); }
  balance(a, sel) { const n = this._tag(sel); return this.chain.balanceAt(a, n); }
}

// ---------- comparison helpers ----------
function canonLog(l) {
  return {
    blockNumber: unqty(l.blockNumber), logIndex: unqty(l.logIndex),
    blockHash: lc(l.blockHash), transactionHash: lc(l.transactionHash),
    transactionIndex: unqty(l.transactionIndex), address: lc(l.address),
    topics: l.topics.map(lc), data: lc(l.data), removed: !!l.removed,
  };
}
function canonLogs(logs) { return (logs || []).map(canonLog); }
function dbBytes(dbPath) {
  let t = 0;
  for (const s of ['', '-wal', '-shm']) {
    try { t += fs.statSync(dbPath + s).size; } catch { /* absent */ }
  }
  return t;
}

// ---------- service harness ----------
// Launch contract (App-owned): in-process service via
//   const { createService } = require('../dist/index.js')
//   svc = await createService(configObj, { metricsPort: 0 })
// server keys: port, dbPath, logLevel, metricsPort, dbMaxBytes, bodyLimit,
//   maxConcurrent, refreshIntervalMs, shutdownTimeoutMs.
// networks[]: name, primary?, fallback?, bucketWidth, finalityBlocks?,
//   primaryLogsMode, primaryLogsFromBlock?, primaryLogsSafetyMargin, genesisBlock.
// Routes: POST /:networkName (single/batch, notifications -> 204, unknown -> 404),
//   GET /health on main port, GET /metrics on metricsPort.
async function waitFor(fn, { timeout = 20000, every = 50, what = 'condition' } = {}) {
  const t0 = Date.now();
  for (;;) {
    try { const v = await fn(); if (v) return v; } catch { /* retry */ }
    if (Date.now() - t0 > timeout) throw new Error(`waitFor ${what} timed out`);
    await new Promise(r => setTimeout(r, every));
  }
}
async function freePort() {
  const s = http.createServer();
  await new Promise(r => s.listen(0, '127.0.0.1', r));
  const p = s.address().port;
  await new Promise(r => s.close(r));
  return p;
}
// Wait until upstream element counters stop growing (startup probes finished),
// so test-window attribution of upstream traffic is clean.
async function settle(upstreams, { quietMs = 150, stablePolls = 3, timeout = 15000 } = {}) {
  const ups = upstreams.filter(Boolean);
  const t0 = Date.now();
  let last = -1, stable = 0;
  while (stable < stablePolls) {
    const n = ups.reduce((t, u) => t + u.calls, 0);
    if (n === last) stable++; else { stable = 0; last = n; }
    if (Date.now() - t0 > timeout) break;
    await new Promise(r => setTimeout(r, quietMs));
  }
}
async function httpJson(url, body, { method = 'POST' } = {}) {
  const t0 = Date.now();
  const res = await fetch(url, { method, headers: { 'content-type': 'application/json' }, body: body === undefined ? undefined : JSON.stringify(body) });
  const text = await res.text();
  let json = null;
  try { json = JSON.parse(text); } catch { /* non-json */ }
  return { status: res.status, json, text, latencyMs: Date.now() - t0 };
}
function makeTmpDir(prefix = 'srpc-test-') { return fs.mkdtempSync(path.join(os.tmpdir(), prefix)); }
function writeConfig(dir, cfg) {
  const p = path.join(dir, 'config.yaml');
  const lines = ['server:'];
  for (const [k, v] of Object.entries(cfg.server)) lines.push(`  ${k}: ${typeof v === 'string' ? JSON.stringify(v) : v}`);
  lines.push('networks:');
  for (const n of cfg.networks) {
    lines.push(`  - name: ${JSON.stringify(n.name)}`);
    for (const [k, v] of Object.entries(n)) {
      if (k === 'name' || v === undefined) continue;
      lines.push(`    ${k}: ${typeof v === 'string' ? JSON.stringify(v) : v}`);
    }
  }
  fs.writeFileSync(p, lines.join('\n') + '\n');
  return p;
}
async function startService(cfg, { metricsPort = 0, distPath, spawn = false, env = {}, awaitReady = true } = {}) {
  const dir = makeTmpDir();
  cfg = JSON.parse(JSON.stringify(cfg));
  cfg.server = cfg.server || {};
  if (!cfg.server.dbPath) cfg.server.dbPath = path.join(dir, 'cache.db');
  if (cfg.server.logLevel === undefined) cfg.server.logLevel = 'warn';
  if (cfg.server.metricsPort === undefined) cfg.server.metricsPort = metricsPort;
  const root = path.resolve(__dirname, '..');
  const svc = {
    dir, port: cfg.server.port, dbPath: cfg.server.dbPath,
    logText: () => { try { return fs.readFileSync(svc.logPath, 'utf8'); } catch { return ''; } },
  };
  if (!spawn) {
    // in-process: Metrics uses a per-instance Registry, so this is safe.
    const mod = require(distPath || path.join(root, 'dist', 'index.js'));
    svc.inner = await mod.createService(cfg, { metricsPort: cfg.server.metricsPort });
    svc.port = svc.inner.port;
    svc.stop = async () => { await svc.inner.close(); };
    if (awaitReady && svc.inner.ready) await svc.inner.ready;
  } else {
    const cfgPath = writeConfig(dir, cfg);
    svc.logPath = path.join(dir, 'service.log');
    const fd = fs.openSync(svc.logPath, 'a');
    svc.proc = spawnProc(process.execPath, [path.join(root, 'dist', 'index.js'), cfgPath], {
      env: { ...process.env, METRICS_PORT: '0', ...env },
      cwd: root, stdio: ['ignore', fd, fd],
    });
    svc.cfgPath = cfgPath;
    svc.stop = async (sig = 'SIGTERM') => {
      if (svc.proc.exitCode === null) {
        svc.proc.kill(sig);
        await waitFor(() => svc.proc.exitCode !== null, { timeout: 10000, what: 'service exit' });
      }
      fs.closeSync(fd);
    };
  }
  svc.url = `http://127.0.0.1:${svc.port}`;
  svc.health = async () => (await httpJson(`${svc.url}/health`, undefined, { method: 'GET' })).json;
  await waitFor(async () => {
    if (svc.proc && svc.proc.exitCode !== null) throw new Error(`service exited early; log:\n${svc.logText()}`);
    const r = await httpJson(`${svc.url}/health`, undefined, { method: 'GET' });
    return r.status === 200;
  }, { what: 'service health' });
  return svc;
}
class Rpc {
  constructor(baseUrl, network) { this.base = `${baseUrl}/${network}`; this.sent = 0; }
  async call(method, params = [], id) {
    this.sent++;
    return httpJson(this.base, { jsonrpc: '2.0', id: id === undefined ? this.sent : id, method, params });
  }
  async batch(items) { this.sent += items.length; return httpJson(this.base, items); }
}



module.exports = {
  sha256hex, qty, unqty, lc, addr, sigTopic, pad32, encAddr, encUint, encBytes32, encStringDyn,
  encodeCall, selector, mulberry32, ERR,
  Chain, Upstream, Oracle, renderBlock, blockReceipts, resolveTag,
  canonLog, canonLogs, dbBytes, waitFor, settle, httpJson, makeTmpDir, writeConfig, startService, Rpc, freePort,
};
