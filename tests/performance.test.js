"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const { RecoverySystem, LatencySample } = require("../src");
const { settle } = require("./helpers");

async function driveLoad(system, durationMs, latency) {
  const deadline = Date.now() + durationMs;
  let completed = 0;
  let failed = 0;
  while (Date.now() < deadline) {
    const instance = system.supervisor.liveInstance;
    if (!instance || !instance.active) {
      await settle(2);
      continue;
    }
    const started = process.hrtime.bigint();
    try {
      await instance.handleRequest(async () => {
        await settle(1);
        return completed;
      });
      completed += 1;
    } catch (err) {
      if (err.code !== "NOT_LIVE") failed += 1;
    } finally {
      const elapsedMs = Number(process.hrtime.bigint() - started) / 1e6;
      latency.observe(elapsedMs);
    }
  }
  return { completed, failed };
}

test("takeover completes within 2s while unaffected traffic keeps baseline throughput and latency", { timeout: 20000 }, async () => {
  const baselineSystem = new RecoverySystem({});
  baselineSystem.start("baseline-svc");
  await settle(120);
  const baselineLatency = new LatencySample();
  const baseline = await driveLoad(baselineSystem, 1500, baselineLatency);
  const baselineRate = baseline.completed / 1.5;
  const baselineP99 = baselineLatency.p99;
  await baselineSystem.shutdown();

  const system = new RecoverySystem({});
  const victim = system.start("victim-svc");
  await settle(120);

  const latency = new LatencySample();
  const loadPromise = driveLoad(system, 2500, latency);
  await settle(300);

  const failAt = Date.now();
  system.stall(victim);
  while (system.supervisor.activeRecoveries().length > 0) {
    await settle(10);
  }
  const takeoverMs = Date.now() - failAt;

  const traffic = await loadPromise;
  const recoveryRate = traffic.completed / 2.5;
  const recoveryP99 = latency.p99;

  assert.ok(takeoverMs <= 2000, `takeover ${takeoverMs}ms exceeded 2000ms budget`);
  assert.ok(
    recoveryRate >= baselineRate * 0.9,
    `throughput ${recoveryRate.toFixed(1)}/s below 90% of baseline ${baselineRate.toFixed(1)}/s`
  );
  assert.ok(
    recoveryP99 <= baselineP99 * 1.1 + 0.5,
    `p99 ${recoveryP99.toFixed(2)}ms exceeded 110% of baseline ${baselineP99.toFixed(2)}ms`
  );
  assert.equal(system.hostWatchdog.expired, false);
  assert.equal(system.supervisor.activeRecoveries().length, 0);

  console.log("performance summary", {
    takeoverMs,
    baselineRate: Number(baselineRate.toFixed(1)),
    recoveryRate: Number(recoveryRate.toFixed(1)),
    throughputRatio: Number((recoveryRate / baselineRate).toFixed(3)),
    baselineP99: Number(baselineP99.toFixed(2)),
    recoveryP99: Number(recoveryP99.toFixed(2)),
  });

  await system.shutdown();
});
