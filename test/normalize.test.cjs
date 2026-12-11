'use strict';
// Property tests for src/normalize.ts — run against dist/ (npm run build first).
// Covers: quantity/hex canonicalization, key-order determinism, selector
// parsing (numeric/tag/hash/EIP-1898), method-aware bare-hash handling,
// execution-shaping key separation, bypass semantics (verbatim forwarding),
// and robustness on hostile params.

const test = require('node:test');
const assert = require('node:assert/strict');
const path = require('path');

const N = require(path.join(__dirname, '..', 'dist', 'normalize.js'));

const A = '0x' + 'ab'.repeat(20);
const A_UP = '0x' + 'AB'.repeat(20);
const H = '0x' + 'cd'.repeat(32);
const H_SMALL = '0x' + '00'.repeat(30) + '0042'; // 32-byte hash that fits a number

function norm(method, params) {
    const r = N.normalizeCall(method, params);
    if (!r.ok) return undefined;
    return r.value;
}

test('quantity canonicalization', () => {
    assert.equal(N.normalizeQuantity('0x0'), '0x0');
    assert.equal(N.normalizeQuantity('0x00'), '0x0');
    assert.equal(N.normalizeQuantity('0x0001'), '0x1');
    assert.equal(N.normalizeQuantity('0xABCDEF'), '0xabcdef');
    assert.equal(N.normalizeQuantity(16), '0x10');
    assert.equal(N.normalizeQuantity('0x10'), '0x10');
    assert.equal(N.normalizeQuantity('0x'), undefined);
    assert.equal(N.normalizeQuantity('xyz'), undefined);
    assert.equal(N.normalizeQuantity(-1), undefined);
    assert.equal(N.normalizeQuantity(1.5), undefined);
    assert.equal(N.parseQuantityToNumber('0x' + 'f'.repeat(20)), undefined); // overflow
});

test('hex case-insensitive + key determinism under key-order shuffle', () => {
    const p1 = [{ to: A_UP, data: '0xABCDEF', gas: '0x0010', value: '0x0' }, '0x1234'];
    const p2 = [{ gas: '0x10', value: '0x00', data: '0xabcdef', to: A }, '0x1234'];
    const n1 = norm('eth_call', p1);
    const n2 = norm('eth_call', p2);
    assert.equal(n1.key, n2.key);
    // stable stringify is key-order independent for arbitrary objects
    assert.equal(N.stableStringify({ b: 1, a: { d: [3, { y: 2, x: 1 }], c: 'z' } }),
        N.stableStringify({ a: { c: 'z', d: [3, { x: 1, y: 2 }] }, b: 1 }));
});

test('execution-shaping fields produce distinct keys', () => {
    const base = { to: A, data: '0x1234' };
    const variants = [
        { ...base, gas: '0x1' },
        { ...base, gas: '0x2' },
        { ...base, gasPrice: '0x1' },
        { ...base, value: '0x1' },
        { ...base, from: A },
        { ...base, maxFeePerGas: '0x5' },
        { ...base, accessList: [] },
    ];
    const keys = new Set(variants.map(tx => norm('eth_call', [tx, '0x10']).key));
    assert.equal(keys.size, variants.length);
});

test('selector excluded from key; spellings coalesce', () => {
    const tx = { to: A, data: '0x1234' };
    const k1 = norm('eth_call', [tx, '0x10']).key;
    const k2 = norm('eth_call', [tx, { blockNumber: '0x10' }]).key;
    const k3 = norm('eth_call', [tx, 'latest']).key;
    assert.equal(k1, k2);
    assert.equal(k1, k3); // coalesced only AFTER '@'+canonicalHash is appended by caller
});

test('block selector parsing', () => {
    assert.deepEqual(N.parseBlockSelector('latest').sel, { kind: 'tag', tag: 'latest' });
    assert.deepEqual(N.parseBlockSelector('0x10').sel, { kind: 'height', height: 16 });
    assert.deepEqual(N.parseBlockSelector(16).sel, { kind: 'height', height: 16 });
    assert.deepEqual(N.parseBlockSelector(undefined).sel, { kind: 'tag', tag: 'latest' });
    assert.deepEqual(N.parseBlockSelector({ blockNumber: '0x10' }).sel, { kind: 'height', height: 16 });
    assert.deepEqual(N.parseBlockSelector({ blockHash: H }).sel, { kind: 'hash', hash: H, requireCanonical: false });
    assert.deepEqual(N.parseBlockSelector({ blockHash: H, requireCanonical: true }).sel,
        { kind: 'hash', hash: H, requireCanonical: true });
});

test('invalid selector objects rejected (not silently coerced)', () => {
    assert.equal(N.parseBlockSelector({ blockHash: H, blockNumber: '0x10' }), undefined); // both fields
    assert.equal(N.parseBlockSelector({ blockHash: H, requireCanonical: 'yes' }), undefined); // non-bool
    assert.equal(N.parseBlockSelector({ blockHash: '0x123' }), undefined); // bad hash width
    assert.equal(N.parseBlockSelector('bogus'), undefined);
});

test('selector object extensions -> bypass but parse', () => {
    const r = N.parseBlockSelector({ blockHash: H, someExtension: 1 });
    assert.equal(r.sel.kind, 'hash');
    assert.equal(r.bypass, true);
});

test('bare 32-byte selector on hash-capable methods is a hash, not a number', () => {
    // eth_getBlockByHash: H_SMALL fits a numeric parse but must be a hash
    const n = norm('eth_getBlockByHash', [H_SMALL, false]);
    assert.equal(n.selector.kind, 'hash');
    assert.equal(n.selector.hash, H_SMALL);
    // ...while eth_getBlockByNumber parses the same bytes as a QUANTITY
    // (spec: 0x-prefixed hex is a number there regardless of width)
    const num = N.normalizeCall('eth_getBlockByNumber', [H_SMALL, false]);
    assert.equal(num.ok, true);
    assert.deepEqual(num.value.selector, { kind: 'height', height: 66 });
    // and receipts accept the bare hash too
    const r = norm('eth_getBlockReceipts', [H_SMALL]);
    assert.equal(r.selector.kind, 'hash');
});

test('EIP-1898 number objects: extra fields bypass verbatim, never silently dropped', () => {
    // requireCanonical on a blockNumber object is spec-invalid -> forward
    // verbatim, never cache, never drop the field
    const r = N.parseBlockSelector({ blockNumber: '0x10', requireCanonical: true });
    assert.equal(r.sel.kind, 'height');
    assert.equal(r.bypass, true);
    const n = norm('eth_getBalance', [A, { blockNumber: '0x10', requireCanonical: true }]);
    assert.equal(n.bypassCache, true);
    assert.deepEqual(n.params[1], { blockNumber: '0x10', requireCanonical: true });
    // arbitrary extension fields behave the same
    const n2 = norm('eth_getBalance', [A, { blockNumber: '0x10', custom: 1 }]);
    assert.equal(n2.bypassCache, true);
    assert.deepEqual(n2.params[1], { blockNumber: '0x10', custom: 1 });
});

test('hash-only methods reject numeric/tag/number-object selectors', () => {
    // a numeric spelling must NOT be resolved to a height and served — the
    // client gets invalid-params, matching the upstream's own verdict
    for (const m of ['eth_getBlockByHash', 'eth_getBlockTransactionCountByHash']) {
        assert.equal(N.normalizeCall(m, ['0x10']).ok, false, `${m} numeric`);
        assert.equal(N.normalizeCall(m, [16]).ok, false, `${m} number`);
        assert.equal(N.normalizeCall(m, ['latest']).ok, false, `${m} tag`);
        assert.equal(N.normalizeCall(m, [{ blockNumber: '0x10' }]).ok, false, `${m} number object`);
        // legacy bare-hash and EIP-1898 forms still work
        assert.equal(N.normalizeCall(m, [H]).ok, true, `${m} bare hash`);
        assert.equal(N.normalizeCall(m, [{ blockHash: H }]).ok, true, `${m} eip1898`);
        assert.equal(N.normalizeCall(m, [H, true]).ok, m === 'eth_getBlockByHash', `${m} arity`);
    }
    // receipts keep accepting number/tag/hash spellings
    assert.equal(norm('eth_getBlockReceipts', ['0x10']).selector.kind, 'height');
    assert.equal(norm('eth_getBlockReceipts', ['finalized']).selector.kind, 'tag');
    assert.equal(norm('eth_getBlockReceipts', [H]).selector.kind, 'hash');
});

test('malformed known call fields bypass verbatim (never altered)', () => {
    // non-hex 'to' is forwarded verbatim — lowercasing '0X..' into valid hex
    // would silently alter the executed call
    const n = norm('eth_call', [{ to: '0XABCDEF', data: '0x12' }, 'latest']);
    assert.equal(n.bypassCache, true);
    assert.equal(n.params[0].to, '0XABCDEF');
    const n2 = norm('eth_call', [{ to: 42 }, 'latest']);
    assert.equal(n2.bypassCache, true);
    assert.equal(n2.params[0].to, 42);
    const n3 = norm('eth_call', [{ to: A, data: 99 }, 'latest']);
    assert.equal(n3.bypassCache, true);
    assert.equal(n3.params[0].data, 99);
    // non-array accessList is unmodeled -> bypass verbatim
    const n4 = norm('eth_call', [{ to: A, accessList: 'bogus' }, 'latest']);
    assert.equal(n4.bypassCache, true);
    assert.equal(n4.params[0].accessList, 'bogus');
    // to: null (contract creation) is a valid shape: verbatim, no bypass
    const n5 = norm('eth_call', [{ to: null, data: '0x12' }, 'latest']);
    assert.equal(n5.bypassCache, undefined);
    assert.equal(n5.params[0].to, null);
});

test('selectorWire honors certified number/hash substitution for resolved hash selectors', () => {
    const hashSel = N.parseBlockSelector({ blockHash: H, requireCanonical: true }).sel;
    // 'number'/'hash' are only emitted by callers that certified the target —
    // the wire must not silently keep an eip1898 object they can't serve
    assert.equal(N.selectorWire(hashSel, { height: 16, hash: H }, 'number'), '0x10');
    assert.equal(N.selectorWire(hashSel, { height: 16, hash: H }, 'hash'), H);
    assert.deepEqual(N.selectorWire(hashSel, { height: 16, hash: H }, 'eip1898'),
        { blockHash: H, requireCanonical: true });
    // height/tag selectors translate to the requested form as before
    const numSel = N.parseBlockSelector('0x10').sel;
    assert.equal(N.selectorWire(numSel, { height: 16, hash: H }, 'hash'), H);
});

test('data/input aliases: agree collapses, disagree bypasses verbatim', () => {
    const agree = norm('eth_call', [{ to: A, data: '0x12', input: '0x12' }, 'latest']);
    assert.deepEqual(agree.params[0].data, '0x12');
    assert.equal('input' in agree.params[0], false);
    const disagree = norm('eth_call', [{ to: A, data: '0x12', input: '0x34' }, 'latest']);
    assert.equal(disagree.bypassCache, true);
    // verbatim: BOTH original fields preserved, nothing rewritten
    assert.equal(disagree.params[0].data, '0x12');
    assert.equal(disagree.params[0].input, '0x34');
});

test('state overrides + unmodeled fields bypass with verbatim params', () => {
    const withOverride = norm('eth_call', [{ to: A }, 'latest', { [A]: { balance: '0x1' } }]);
    assert.equal(withOverride.bypassCache, true);
    assert.equal(withOverride.params.length, 3); // original preserved
    const weird = norm('eth_call', [{ to: A, customField: 9 }, 'latest']);
    assert.equal(weird.bypassCache, true);
    assert.equal(weird.params[0].customField, 9);
});

test('arity enforced: extra args rejected, not truncated', () => {
    assert.equal(N.normalizeCall('eth_getBlockReceipts', [H, 'extra']).ok, false);
    assert.equal(N.normalizeCall('eth_getTransactionReceipt', [H, 'extra']).ok, false);
    assert.equal(N.normalizeCall('eth_getBalance', [A, 'latest', 'extra']).ok, false);
    assert.equal(N.normalizeCall('eth_call', [{ to: A }, 'latest', {}, 'fourth']).ok, false);
});

test('tx lookups normalize hash and require exactly one arg', () => {
    const n = norm('eth_getTransactionReceipt', ['0x' + 'CD'.repeat(32)]);
    assert.equal(n.txHash, H);
    assert.equal(N.normalizeCall('eth_getTransactionByHash', ['0x1234']).ok, false);
    assert.equal(N.normalizeCall('eth_getTransactionByHash', ['0X' + 'cd'.repeat(32)]).ok, false);
});

test('storage slot canonicalizes quantity and 32-byte datum to same key', () => {
    const n1 = norm('eth_getStorageAt', [A, '0x07', 'latest']);
    const slot32 = '0x' + '00'.repeat(31) + '07';
    const n2 = norm('eth_getStorageAt', [A, slot32, 'latest']);
    assert.equal(n1.key, n2.key);
    assert.equal(N.normalizeCall('eth_getStorageAt', [A, 'nothex', 'latest']).ok, false);
    assert.equal(N.normalizeCall('eth_getStorageAt', ['0x' + 'ab'.repeat(19), '0x0', 'latest']).ok, false); // bad addr
});

test('hostile params: __proto__ never materializes, getters-free', () => {
    const tx = JSON.parse(`{"__proto__":{"polluted":1},"to":"${A}"}`);
    const n = norm('eth_call', [tx, 'latest']);
    assert.equal(n.bypassCache, true);
    assert.equal({}.polluted, undefined);
    const deep = norm('eth_getBalance', [A, 'latest']);
    assert.ok(deep);
});

test('selectorWire rebuilding for resolved canonical targets', () => {
    const sel = N.parseBlockSelector('0x10').sel;
    assert.equal(N.selectorWire(sel, { height: 16, hash: H }, 'number'), '0x10');
    assert.deepEqual(N.selectorWire(sel, { height: 16, hash: H }, 'eip1898'), { blockHash: H });
    const hashSel = N.parseBlockSelector({ blockHash: H, requireCanonical: true }).sel;
    assert.deepEqual(N.selectorWire(hashSel, { height: 16, hash: H }), { blockHash: H, requireCanonical: true });
    assert.equal(N.selectorWire(N.parseBlockSelector('latest').sel), 'latest');
});

test('determinism over randomized equivalent spellings', () => {
    // same semantic call spelled differently always lands on the same key
    const spellings = [];
    for (let i = 0; i < 50; i++) {
        const gas = i % 2 ? '0x' + (64).toString(16).padStart(i % 5 + 1, '0') : 64;
        const tx = {};
        const fields = [['to', i % 2 ? A : A_UP], ['gas', gas], ['data', i % 3 ? '0xABCD' : '0xabcd']];
        for (const [k, v] of i % 2 ? fields : [...fields].reverse()) tx[k] = v;
        spellings.push(norm('eth_call', [tx, '0x' + (i + 1).toString(16)]).key);
    }
    assert.equal(new Set(spellings).size, 1);
});
