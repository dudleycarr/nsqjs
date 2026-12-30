import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import os from 'node:os';
import { resolveConfig, VERSION } from '../../src/index.ts';
import { ExponentialStrategy, FullJitterStrategy } from '../../src/core/backoff.ts';

describe('config defaults and validation', () => {
  it('provides go-nsq aligned defaults and returns a frozen object', () => {
    const cfg = resolveConfig();
    assert.equal(cfg.maxInFlight, 1);
    assert.equal(cfg.maxAttempts, 5);
    assert.equal(cfg.heartbeatInterval, 30_000);
    assert.equal(cfg.readTimeout, 60_000);
    assert.equal(cfg.writeTimeout, 1_000);
    assert.equal(cfg.defaultRequeueDelay, 90_000);
    assert.equal(cfg.maxRequeueDelay, 900_000);
    assert.equal(cfg.maxBackoffDuration, 120_000);
    assert.equal(cfg.backoffMultiplier, 1_000);
    assert.equal(cfg.lookupdPollInterval, 60_000);
    assert.equal(cfg.lookupdPollJitter, 0.3);
    assert.equal(cfg.rdyRedistributeInterval, 5_000);
    assert.equal(cfg.snappy, false);
    assert.equal(cfg.deflate, false);
    assert.equal(cfg.deflateLevel, 6);
    assert.equal(cfg.sampleRate, 0);
    assert.equal(cfg.authSecret, '');
    assert.equal(cfg.hostname, os.hostname() || 'localhost');
    assert.equal(cfg.userAgent, `nsqjs/${VERSION}`);
    assert.equal(Object.isFrozen(cfg), true);
  });

  it('rejects snappy and deflate enabled together', () => {
    assert.throws(() => resolveConfig({ snappy: true, deflate: true }), /snappy.*deflate/i);
  });

  it('rejects out-of-range values', () => {
    assert.throws(() => resolveConfig({ maxInFlight: 0 }), /maxInFlight/i);
    assert.throws(() => resolveConfig({ maxAttempts: -1 }), /maxAttempts/i);
    assert.throws(() => resolveConfig({ maxAttempts: 70_000 }), /maxAttempts/i);
    assert.throws(() => resolveConfig({ sampleRate: 100 }), /sampleRate/i);
    assert.throws(() => resolveConfig({ sampleRate: -1 }), /sampleRate/i);
    assert.throws(() => resolveConfig({ deflateLevel: 0 as 1 }), /deflateLevel/i);
    assert.throws(() => resolveConfig({ deflateLevel: 10 as 9 }), /deflateLevel/i);
    assert.throws(() => resolveConfig({ lookupdPollJitter: 1.5 }), /lookupdPollJitter/i);
    assert.throws(
      () => resolveConfig({ heartbeatInterval: 70_000, readTimeout: 60_000 }),
      /heartbeatInterval/i,
    );
  });

  it('allows disabling heartbeatInterval with -1, infinite maxAttempts with 0, and uint16 max 65535', () => {
    const cfg = resolveConfig({ heartbeatInterval: -1, maxAttempts: 0 });
    assert.equal(cfg.heartbeatInterval, -1);
    assert.equal(cfg.maxAttempts, 0);

    const maxCfg = resolveConfig({ maxAttempts: 65535 });
    assert.equal(maxCfg.maxAttempts, 65535);
    assert.throws(() => resolveConfig({ maxAttempts: 65536 }), /maxAttempts/i);
  });
});

describe('backoff strategies', () => {
  it('computes exponential backoff with cap', () => {
    const strat = new ExponentialStrategy({ backoffMultiplier: 1_000, maxBackoffDuration: 5_000 });
    assert.equal(strat.calculate(0), 0);
    assert.equal(strat.calculate(1), 1_000);
    assert.equal(strat.calculate(2), 2_000);
    assert.equal(strat.calculate(3), 4_000);
    assert.equal(strat.calculate(4), 5_000);
    assert.equal(strat.calculate(20), 5_000);
  });

  it('handles zero multiplier and large attempt counts without overflow (go-nsq TestBackoffZeroMultiplierAndOverflow)', () => {
    const zeroJitter = new FullJitterStrategy({
      backoffMultiplier: 0,
      maxBackoffDuration: 120_000,
    });
    assert.equal(zeroJitter.calculate(1), 0);

    const exp = new ExponentialStrategy({ backoffMultiplier: 1_000, maxBackoffDuration: 120_000 });
    const jitter = new FullJitterStrategy({
      backoffMultiplier: 1_000,
      maxBackoffDuration: 120_000,
      random: () => 0.75,
    });

    for (const attempt of [100, 1000, 100_000]) {
      const e = exp.calculate(attempt);
      const j = jitter.calculate(attempt);
      assert.ok(Number.isFinite(e) && e === 120_000, `exp overflow at attempt=${attempt}: ${e}`);
      assert.ok(
        Number.isFinite(j) && j >= 0 && j <= 120_000,
        `jitter overflow at attempt=${attempt}: ${j}`,
      );
    }
  });

  it('computes full jitter backoff deterministically with injected rng', () => {
    const strat = new FullJitterStrategy({
      backoffMultiplier: 1_000,
      maxBackoffDuration: 10_000,
      random: () => 0.5,
    });
    assert.equal(strat.calculate(0), 0);
    assert.equal(strat.calculate(1), 500);
    assert.equal(strat.calculate(3), 2_000);
    assert.equal(strat.calculate(5), 5_000);
  });
});
