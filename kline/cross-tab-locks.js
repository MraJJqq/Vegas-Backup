const LOCK_DB = "vegas-v9-coordination-locks";
const LOCK_DB_VERSION = 1;
const LOCK_STORE = "locks";
const LEASE_MS = 90000;
const RENEW_MS = 20000;
const localQueues = new Map();
class CoordinationUnavailableError extends Error { constructor(cause) { super("IndexedDB cross-tab coordination unavailable", { cause }); this.name = "CoordinationUnavailableError"; } }

function openLockDB() {
  if (typeof indexedDB === "undefined") return Promise.reject(new Error("IndexedDB unavailable for cross-tab coordination"));
  return new Promise((resolve, reject) => {
    const request = indexedDB.open(LOCK_DB, LOCK_DB_VERSION);
    request.onupgradeneeded = () => {
      if (!request.result.objectStoreNames.contains(LOCK_STORE)) request.result.createObjectStore(LOCK_STORE, { keyPath: "id" });
    };
    request.onsuccess = () => {
      request.result.onversionchange = () => request.result.close();
      resolve(request.result);
    };
    request.onerror = () => reject(request.error || new Error("Coordination database open failed"));
    request.onblocked = () => reject(new Error("Coordination database upgrade blocked"));
  });
}
let dbPromise;
function getLockDB() {
  if (!dbPromise) dbPromise = openLockDB().catch(error => { dbPromise = null; throw error; });
  return dbPromise;
}
function transactLease(id, owner, expiresAt, release = false) {
  return getLockDB().then(db => new Promise((resolve, reject) => {
    let tx;
    try { tx = db.transaction([LOCK_STORE], "readwrite"); }
    catch (error) { reject(error); return; }
    const store = tx.objectStore(LOCK_STORE);
    const request = store.get(id);
    let result = false;
    request.onsuccess = () => {
      const current = request.result;
      if (release) {
        if (current?.owner === owner) store.delete(id);
        result = true;
      } else if (!current || current.expiresAt <= Date.now() || current.owner === owner) {
        store.put({ id, owner, expiresAt });
        result = true;
      }
    };
    request.onerror = () => { try { tx.abort(); } catch (_) {} };
    tx.oncomplete = () => resolve(result);
    tx.onerror = tx.onabort = () => reject(tx.error || new Error("Coordination lease transaction failed"));
  }));
}
const wait = ms => new Promise(resolve => setTimeout(resolve, ms));

export function createLeaseLockRunner({
  acquireLease, renewLease, releaseLease,
  createOwner = () => globalThis.crypto?.randomUUID?.() || ("v10-lock-" + Date.now() + "-" + Math.random().toString(36).slice(2)),
  leaseMs = LEASE_MS, renewMs = RENEW_MS, waitMs = 100,
  setIntervalFn = setInterval, clearIntervalFn = clearInterval
}) {
  return async function run(name, work, signal) {
    const owner = createOwner();
    while (!signal?.aborted) {
      if (await acquireLease(name, owner, Date.now() + leaseMs)) break;
      await wait(waitMs);
    }
    if (signal?.aborted) throw Object.assign(new Error("Cross-tab lock aborted"), { name: "AbortError" });
    const controller = new AbortController();
    const forwardAbort = () => controller.abort(signal?.reason || "aborted");
    signal?.addEventListener("abort", forwardAbort, { once: true });
    let lost = false;
    const timer = setIntervalFn(() => {
      Promise.resolve(renewLease(name, owner, Date.now() + leaseMs)).then(ok => {
        if (!ok && !lost) { lost = true; controller.abort("cross-tab-lease-lost"); }
      }).catch(() => {
        if (!lost) { lost = true; controller.abort("cross-tab-lease-renewal-failed"); }
      });
    }, renewMs);
    try {
      const result = await work(controller.signal);
      if (lost) throw new Error("Cross-tab coordination lease lost while work was running");
      if (signal?.aborted) throw Object.assign(new Error("Cross-tab lock aborted"), { name: "AbortError" });
      return result;
    } finally {
      clearIntervalFn(timer);
      signal?.removeEventListener("abort", forwardAbort);
      await releaseLease(name, owner).catch(() => {});
    }
  };
}

const runWithIndexedDBLease = createLeaseLockRunner({
  acquireLease: async (id, owner, expiresAt) => { try { return await transactLease(id, owner, expiresAt); } catch (error) { throw new CoordinationUnavailableError(error); } },
  renewLease: async (id, owner, expiresAt) => { try { return await transactLease(id, owner, expiresAt); } catch (error) { throw new CoordinationUnavailableError(error); } },
  releaseLease: (id, owner) => transactLease(id, owner, 0, true)
});

export async function withKlineNamedLock(name, work, { signal, failClosed = false } = {}) {
  const lockName = String(name);
  const locks = globalThis.navigator?.locks;
  if (locks?.request) return locks.request(lockName, { mode: "exclusive", signal }, () => work(signal));
  if (typeof indexedDB !== "undefined") {
    try { return await runWithIndexedDBLease(lockName, work, signal); }
    catch (error) { if (!(error instanceof CoordinationUnavailableError) || failClosed) throw error; }
  } else if (failClosed) {
    throw new CoordinationUnavailableError(new Error("No cross-tab lock provider is available"));
  }

  const previous = localQueues.get(lockName) || Promise.resolve();
  let release;
  const gate = new Promise(resolve => { release = resolve; });
  const tail = previous.catch(() => {}).then(() => gate);
  localQueues.set(lockName, tail);
  await previous.catch(() => {});
  try { return await work(signal); }
  finally { release(); if (localQueues.get(lockName) === tail) localQueues.delete(lockName); }
}
