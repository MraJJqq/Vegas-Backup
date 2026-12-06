import { withKlineNamedLock } from "./cross-tab-locks.js";

const DB_NAME = "vegas-v9-gate-response-cache";
const DB_VERSION = 1;
const STORE = "responses";
const RESPONSE_TTL_MS = 50;
const memoryResponses = new Map();

function hashKey(value) {
  let hash = 2166136261;
  for (let i = 0; i < value.length; i++) hash = Math.imul(hash ^ value.charCodeAt(i), 16777619);
  return (hash >>> 0).toString(36);
}

function openDB() {
  if (typeof indexedDB === "undefined") return Promise.reject(new Error("IndexedDB unavailable"));
  return new Promise((resolve, reject) => {
    const request = indexedDB.open(DB_NAME, DB_VERSION);
    request.onupgradeneeded = () => {
      if (!request.result.objectStoreNames.contains(STORE)) request.result.createObjectStore(STORE, { keyPath: "id" });
    };
    request.onsuccess = () => {
      const db = request.result;
      db.onversionchange = () => db.close();
      resolve(db);
    };
    request.onerror = () => reject(request.error || new Error("Gate response cache open failed"));
    request.onblocked = () => reject(new Error("Gate response cache upgrade blocked"));
  });
}

async function readCached(id, key) {
  const db = await openDB();
  try {
    return await new Promise((resolve, reject) => {
      let tx;
      try { tx = db.transaction([STORE], "readonly"); }
      catch (error) { reject(error); return; }
      const request = tx.objectStore(STORE).get(id);
      request.onsuccess = () => {
        const record = request.result;
        resolve(record && record.key === key && record.expiresAt > Date.now() ? record.value : null);
      };
      request.onerror = () => reject(request.error || tx.error || new Error("Gate response cache read failed"));
      tx.onabort = () => reject(tx.error || new Error("Gate response cache read aborted"));
    });
  } finally {
    db.close();
  }
}

async function writeCached(id, key, value) {
  const db = await openDB();
  try {
    await new Promise((resolve, reject) => {
      let tx;
      try { tx = db.transaction([STORE], "readwrite"); }
      catch (error) { reject(error); return; }
      const store = tx.objectStore(STORE);
      store.put({ id, key, value, expiresAt: Date.now() + RESPONSE_TTL_MS });
      const cursor = store.openCursor();
      cursor.onsuccess = () => {
        const item = cursor.result;
        if (!item) return;
        if (item.value.expiresAt <= Date.now()) item.delete();
        item.continue();
      };
      tx.oncomplete = resolve;
      tx.onerror = tx.onabort = () => reject(tx.error || new Error("Gate response cache write failed"));
    });
  } finally {
    db.close();
  }
}

/**
 * Coalesces identical Gate REST reads across same-origin tabs.
 * The lock protects the cache-check/fetch/write sequence; only successful
 * responses are cached, and the short TTL bounds market-data staleness.
 */
export async function withCrossTabRequestCache(key, work, signal) {
  const id = hashKey(String(key));
  return withKlineNamedLock("vegas-v9-gate-request-" + id, async lockSignal => {
    if (lockSignal?.aborted) throw Object.assign(new Error("Gate request aborted"), { name: "AbortError" });
    const memory = memoryResponses.get(String(key));
    if (memory && memory.expiresAt > Date.now()) return memory.value;
    if (memory) memoryResponses.delete(String(key));
    try {
      const cached = await readCached(id, String(key));
      if (cached !== null) { memoryResponses.set(String(key), { value: cached, expiresAt: Date.now() + RESPONSE_TTL_MS }); return cached; }
    } catch (_) {
      // Cache availability must not disable the existing REST request path.
    }
    const value = await work(lockSignal);
    memoryResponses.set(String(key), { value, expiresAt: Date.now() + RESPONSE_TTL_MS });
    if (memoryResponses.size > 256) {
      for (const [cacheKey, record] of memoryResponses) if (record.expiresAt <= Date.now()) memoryResponses.delete(cacheKey);
      while (memoryResponses.size > 256) memoryResponses.delete(memoryResponses.keys().next().value);
    }
    try { await writeCached(id, String(key), value); } catch (_) {}
    return value;
  }, { signal });
}
