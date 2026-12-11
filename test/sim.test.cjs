'use strict';
// Simulator acceptance test: runs the seeded sync simulator against the real
// HTTP proxy + SQLite and asserts oracle equality, zero below-floor client log
// calls on the primary, verified-primary service of finalized client reads of
// every capability on cold sync, significantly lower archive spend vs a
// same-seed all-finalized archive baseline replaying the identical stream,
// plus strict warm-phase hit gates: >95% overall on eligible historical
// point+log requests, >99% full log coverage, adequate denominators,
// zero poisoned coverage.
// Run: node --test test/sim.test.cjs   (requires dist/ built)

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { runSim } = require('./sim.cjs');

test('seeded sync simulator: cold -> restart -> warm jitter -> new cells + reorg', { timeout: 300000 }, async () => {
  const s = await runSim({ seed: 42, blocks: 240, W: 64, finality: 24 });
  assert.equal(s.mismatches.length, 0, `oracle mismatches:\n${s.mismatches.slice(0, 10).join('\n')}`);
  // watermark genuinely exercised: client-window below-floor log queries never
  // reach the silent-pruned primary (established watermark or the expected
  // conservative fallback both forbid it)
  for (const [phase, p] of Object.entries(s.phases)) {
    assert.equal(p.belowFloorPrimary, 0, `phase ${phase}: primary saw ${p.belowFloorPrimary} below-floor eth_getLogs`);
  }
  assert.equal(s.poison.bad, 0, `poisoned coverage: ${s.poison.bad}/${s.poison.checked}`);
  assert.ok(s.poison.checked > 0, 'poison check did not run');
  // restored primary-first routing: cold sync must exercise the verified
  // primary for finalized client reads of every capability (per-request
  // upstream attribution), and archive spend must drop significantly vs the
  // same-seed all-finalized archive baseline replaying the identical stream
  for (const cap of ['blocks', 'receipts', 'state', 'logs']) {
    assert.ok(s.coldPrimaryCaps[cap] > 0, `cold: primary served no finalized client ${cap} reads`);
  }
  assert.equal(s.phases.baseline.requests, s.phases.cold.requests,
    'baseline and cold phases must issue the identical request stream');
  const spend = s.archiveSpend;
  assert.ok(spend.ratio !== null && spend.ratio <= s.thresholds.archiveSpendRatio,
    `archive spend ${spend.verified} vs baseline ${spend.baseline} (ratio ${spend.ratio?.toFixed(3)})`);
  // strict warm gates with adequate denominators (computed in runSim too)
  const wo = s.warmOverall;
  assert.ok(wo.n >= s.thresholds.minOverall, `warm eligible denominator ${wo.n} too small`);
  assert.ok(wo.rate > s.thresholds.overall,
    `warm overall hit ${wo.rate.toFixed(3)} <= ${s.thresholds.overall} (${wo.hit}/${wo.n})`);
  const wl = s.phases.warm.buckets.log || { n: 0, hit: 0 };
  assert.ok(wl.n >= s.thresholds.minLog, `warm log denominator ${wl.n} too small`);
  assert.ok(wl.hit / wl.n > s.thresholds.log,
    `warm log coverage ${(wl.hit / wl.n).toFixed(3)} <= ${s.thresholds.log} (${wl.hit}/${wl.n})`);
  assert.equal(s.thresholdFails.length, 0, s.thresholdFails.join('; '));
  assert.ok(s.dbBytes > 0, 'sqlite db should exist and be non-empty');
});
