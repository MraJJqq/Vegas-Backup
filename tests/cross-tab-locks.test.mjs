import "fake-indexeddb/auto";
import test from "node:test";
import assert from "node:assert/strict";
import { createLeaseLockRunner, withKlineNamedLock } from "../kline/cross-tab-locks.js";

const delay = ms => new Promise(resolve => setTimeout(resolve, ms));

test("IndexedDB lease fallback serializes the same lock across independent tabs", async () => {
  const records = new Map();
  const acquireLease = async (id, owner, expiresAt) => {
    const current = records.get(id);
    if (current && current.expiresAt > Date.now() && current.owner !== owner) return false;
    records.set(id, { owner, expiresAt });
    return true;
  };
  const renewLease = async (id, owner, expiresAt) => {
    const current = records.get(id);
    if (!current || current.owner !== owner) return false;
    records.set(id, { owner, expiresAt });
    return true;
  };
  const releaseLease = async (id, owner) => {
    if (records.get(id)?.owner === owner) records.delete(id);
  };
  const createRunner = () => createLeaseLockRunner({
    acquireLease, renewLease, releaseLease, leaseMs: 100, renewMs: 15, waitMs: 1
  });
  const tabA = createRunner(), tabB = createRunner();
  let active = 0, maximum = 0, completed = 0;
  const work = async () => {
    active++;
    maximum = Math.max(maximum, active);
    await delay(55);
    active--;
    completed++;
  };
  await Promise.all([
    tabA("series:BTC:1H", work),
    tabB("series:BTC:1H", work)
  ]);
  assert.equal(completed, 2);
  assert.equal(maximum, 1, "two tabs must never hold the same lease simultaneously");
  assert.equal(records.size, 0, "lease must be released after both operations");
});

test("production IndexedDB fallback serializes same-origin lock holders without Web Locks", async () => {
  Object.defineProperty(globalThis, "navigator", { configurable: true, value: {} });
  let active = 0, maximum = 0;
  const work = async () => {
    active++;
    maximum = Math.max(maximum, active);
    await delay(30);
    active--;
  };
  await Promise.all([
    withKlineNamedLock("vegas-v9-kline:SIM:1H", work, { failClosed: true }),
    withKlineNamedLock("vegas-v9-kline:SIM:1H", work, { failClosed: true })
  ]);
  assert.equal(maximum, 1, "IndexedDB-backed lease must serialize same-origin holders when navigator.locks is absent");
});
