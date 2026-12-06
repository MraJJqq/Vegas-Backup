import { withKlineNamedLock } from "./cross-tab-locks.js?v=v9-cross-tab-locks-20261206-2";
import { withCrossTabRequestCache } from "./cross-tab-request-cache.js?v=v9-gate-response-cache-20261206-1";
const DEFAULT_CONCURRENCY = 3;
const REQUEST_TIMEOUT_MS = 15000;
const MAX_ATTEMPTS = 5;
const RETRYABLE_STATUS = status => status === 408 || status === 429 || status >= 500;
const PRIORITY = Object.freeze({ latest: 0, recovery: 0, history: 10, background: 20 });
let active = 0;
let activeHistory = 0;
let sequence = 0;
let slotCursor = 0;
const queue = [];
const activeSeries = new Set();
const inFlightRequests = new Map();
const crossTabRequests = new Map();
const concurrency = DEFAULT_CONCURRENCY;

function abortError(signal) {
  const error = new Error(String(signal?.reason || "Gate request aborted"));
  error.name = "AbortError";
  return error;
}

function sleep(ms, signal) {
  if (signal?.aborted) return Promise.reject(abortError(signal));
  return new Promise((resolve, reject) => {
    const timer = setTimeout(done, Math.max(0, ms));
    function done() {
      signal?.removeEventListener("abort", cancel);
      resolve();
    }
    function cancel() {
      clearTimeout(timer);
      signal?.removeEventListener("abort", cancel);
      reject(abortError(signal));
    }
    signal?.addEventListener("abort", cancel, { once: true });
  });
}

function retryDelay(error, attempt) {
  const value = Number(error?.retryAfter);
  const date = Date.parse(error?.retryAfter || "");
  if (Number.isFinite(value) && value > 0) return Math.min(30000, value * 1000);
  if (Number.isFinite(date)) return Math.max(0, Math.min(30000, date - Date.now()));
  return Math.min(8000, 1000 * 2 ** attempt);
}

function withCrossTabSlot(work, seriesKey, signal) {
  const slot = slotCursor++ % concurrency;
  return withKlineNamedLock("vegas-v9-gate-rest-slot-" + slot, work, { signal });
}

function pump() {
  while (active < concurrency && queue.length) {
    queue.sort((a, b) => a.priority - b.priority || a.sequence - b.sequence);
    const index = queue.findIndex(item => (!item.seriesKey || !activeSeries.has(item.seriesKey)) && (item.priority === 0 || activeHistory < concurrency - 1));
    if (index < 0) break;
    const task = queue.splice(index, 1)[0];
    if (task.signal?.aborted) {
      task.reject(abortError(task.signal));
      continue;
    }
    active++;
    if (task.seriesKey) activeSeries.add(task.seriesKey);
    if (task.priority > 0) { activeHistory++; task.countedHistory = true; }
    task.active = true;
    Promise.resolve().then(task.run).then(task.resolve, task.reject).finally(() => {
      active--;
      if (task.seriesKey) activeSeries.delete(task.seriesKey);
      task.active = false;
      if (task.countedHistory) { activeHistory--; task.countedHistory = false; }
      pump();
    });
  }
}

function subscribe(entry, signal) {
  if (signal?.aborted) return Promise.reject(abortError(signal));
  entry.subscribers++;
  return new Promise((resolve, reject) => {
    let finished = false;
    const detach = () => {
      if (finished) return;
      finished = true;
      signal?.removeEventListener("abort", cancel);
      entry.subscribers = Math.max(0, entry.subscribers - 1);
      if (!entry.settled && entry.subscribers === 0) entry.controller.abort("no-active-subscribers");
    };
    const cancel = () => {
      detach();
      reject(abortError(signal));
    };
    signal?.addEventListener("abort", cancel, { once: true });
    entry.promise.then(value => {
      if (finished) return;
      detach();
      resolve(value);
    }, error => {
      if (finished) return;
      detach();
      reject(error);
    });
  });
}

function enqueue(run, signal, priority, seriesKey) {
  if (signal?.aborted) return Promise.reject(abortError(signal));
  let task;
  const promise = new Promise((resolve, reject) => {
    task = { run, signal, priority: PRIORITY[priority] ?? PRIORITY.history, sequence: sequence++, seriesKey, resolve, reject };
    const cancel = () => {
      const index = queue.indexOf(task);
      if (index >= 0) {
        queue.splice(index, 1);
        reject(abortError(signal));
      }
    };
    task.signal = signal;
    task.resolve = value => {
      signal?.removeEventListener("abort", cancel);
      resolve(value);
    };
    task.reject = error => {
      signal?.removeEventListener("abort", cancel);
      reject(error);
    };
    signal?.addEventListener("abort", cancel, { once: true });
    queue.push(task);
    pump();
  });
  promise.task = task;
  return promise;
}

/**
 * Shared Gate REST admission, retry and concurrency layer for both K-line engines.
 * The local queue caps one runtime; Web Locks extend the three request slots across
 * same-origin tabs where the browser supports them.
 */
export function requestGateJSON(url, {
  signal,
  priority = "history",
  seriesKey = null,
  timeoutMs = REQUEST_TIMEOUT_MS,
  maxAttempts = MAX_ATTEMPTS,
  shouldContinue = () => true,
  fetchImpl = globalThis.fetch,
  _crossTabManaged = false
} = {}) {
  if (signal?.aborted) return Promise.reject(abortError(signal));
  if (typeof fetchImpl !== "function") return Promise.reject(new Error("Fetch is unavailable"));
  const dedupeKey = seriesKey ? String(seriesKey) + "|" + url : null;
  const existing = dedupeKey ? inFlightRequests.get(dedupeKey) : null;
  if (existing?.controller.signal.aborted) inFlightRequests.delete(dedupeKey);
  if (existing && !existing.controller.signal.aborted) {
    const nextPriority = PRIORITY[priority] ?? PRIORITY.history;
    if (existing.task && nextPriority < existing.task.priority) {
      if (existing.task.active && existing.task.countedHistory && nextPriority === 0) {
        activeHistory--;
        existing.task.countedHistory = false;
      }
      existing.task.priority = nextPriority;
      pump();
    }
    return subscribe(existing, signal);
  }
  const nativeFetch = typeof fetchImpl === "function" && /\[native code\]/.test(Function.prototype.toString.call(fetchImpl));
  if (dedupeKey && !_crossTabManaged && nativeFetch) {
    const outerExisting = crossTabRequests.get(dedupeKey);
    if (outerExisting?.controller.signal.aborted) crossTabRequests.delete(dedupeKey);
    if (outerExisting && !outerExisting.controller.signal.aborted) {
      const nextPriority = PRIORITY[priority] ?? PRIORITY.history;
      if (nextPriority < outerExisting.priority) {
        outerExisting.priority = nextPriority;
        const activeInner = inFlightRequests.get(dedupeKey);
        if (activeInner?.task && nextPriority < activeInner.task.priority) {
          if (activeInner.task.active && activeInner.task.countedHistory && nextPriority === 0) {
            activeHistory--;
            activeInner.task.countedHistory = false;
          }
          activeInner.task.priority = nextPriority;
          pump();
        }
      }
      return subscribe(outerExisting, signal);
    }
    const controller = new AbortController();
    const entry = { controller, subscribers: 0, settled: false, promise: null, task: null, priority: PRIORITY[priority] ?? PRIORITY.history };
    entry.promise = withCrossTabRequestCache(dedupeKey, lockSignal => requestGateJSON(url, {
      signal: lockSignal, priority: Object.keys(PRIORITY).find(name => PRIORITY[name] === entry.priority) || priority, seriesKey, timeoutMs, maxAttempts, shouldContinue, fetchImpl,
      _crossTabManaged: true
    }), controller.signal);
    crossTabRequests.set(dedupeKey, entry);
    const cleanupOuter = () => { entry.settled = true; if (crossTabRequests.get(dedupeKey) === entry) crossTabRequests.delete(dedupeKey); };
    entry.promise.then(cleanupOuter, cleanupOuter);
    return subscribe(entry, signal);
  }
  const sharedController = new AbortController();
  const entry = { controller: sharedController, subscribers: 0, settled: false, promise: null, task: null };
  const pending = enqueue(async () => {
    let lastError;
    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      if (sharedController.signal.aborted) throw abortError(sharedController.signal);
      if (!shouldContinue()) throw new Error("Gate request paused");
      const wall=Date.now(),perf=globalThis.performance,high=Number(perf?.timeOrigin)+Number(perf?.now?.());
      const requestedAt = Number.isFinite(high) && Math.abs(high-wall)<1000 ? high : wall + (Number(perf?.now?.())||0)/1e6;
      try {
        const result = await withCrossTabSlot(async () => {
          const controller = new AbortController();
          const timer = setTimeout(() => controller.abort("gate-request-timeout"), Math.max(1, Number(timeoutMs) || REQUEST_TIMEOUT_MS));
          const forwardAbort = () => controller.abort(sharedController.signal.reason || "aborted");
          sharedController.signal.addEventListener("abort", forwardAbort, { once: true });
          if (sharedController.signal.aborted) forwardAbort();
          try {
            const response = await fetchImpl(url, {
              headers: { Accept: "application/json" },
              cache: "no-store",
              signal: controller.signal
            });
            if (RETRYABLE_STATUS(response.status)) {
              const error = new Error("Gate HTTP " + response.status);
              error.retryable = true;
              error.retryAfter = response.headers?.get?.("Retry-After") || null;
              throw error;
            }
            if (!response.ok) throw new Error("Gate HTTP " + response.status);
            const body = await response.json();
            if (!Array.isArray(body)) throw new Error("Gate returned non-array candlesticks");
            return body;
          } finally {
            clearTimeout(timer);
            sharedController.signal.removeEventListener("abort", forwardAbort);
          }
        }, seriesKey, sharedController.signal);
        return { rows: result, requestedAt };
      } catch (error) {
        lastError = error;
        if (sharedController.signal.aborted) throw abortError(sharedController.signal);
        if (!shouldContinue()) throw error;
        const timedOut = /timeout/i.test(String(error?.message || error)) || error?.name === "AbortError";
        const retryable = timedOut || error?.retryable === true || error instanceof TypeError;
        if (!retryable || attempt + 1 >= maxAttempts) throw error;
        await sleep(retryDelay(error, attempt), sharedController.signal);
      }
    }
    throw lastError || new Error("Gate request failed");
  }, sharedController.signal, priority, seriesKey);
  entry.promise = pending;
  entry.task = pending.task;
  if (dedupeKey) inFlightRequests.set(dedupeKey, entry);
  const cleanup = () => {
    entry.settled = true;
    if (dedupeKey && inFlightRequests.get(dedupeKey) === entry) inFlightRequests.delete(dedupeKey);
  };
  pending.then(cleanup, cleanup);
  return subscribe(entry, signal);
}

export function gateRequestSchedulerState() {
  return Object.freeze({ active, queued: queue.length, activeSeries: activeSeries.size, activeHistory, concurrency, crossTabSlots: concurrency });
}
