import { withKlineNamedLock } from "./cross-tab-locks.js?v=v9-cross-tab-locks-20261206-3";

const CHANNEL_NAME = "vegas-v9-gate-inflight";
const localActive = new Map();
const pendingJoiners = new Map();
const waiters = new Map();
let channel = null;
try {
  if (typeof window !== "undefined" && typeof BroadcastChannel === "function") {
    channel = new BroadcastChannel(CHANNEL_NAME);
  }
} catch (_) {
  channel = null;
}
channel?.addEventListener("message", event => {
  const message = event.data;
  if (!message || typeof message !== "object") return;
  if (message.type === "join") {
    const active = localActive.get(message.key);
    if (active) {
      active.waiters.add(message.requestId);
      channel.postMessage({ type: "started", key: message.key, requestId: message.requestId });
    } else {
      let pending = pendingJoiners.get(message.key);
      if (!pending) pendingJoiners.set(message.key, pending = new Set());
      pending.add(message.requestId);
    }
    return;
  }
  if (message.type === "leave") {
    pendingJoiners.get(message.key)?.delete(message.requestId);
    localActive.get(message.key)?.waiters.delete(message.requestId);
    return;
  }
  const waiter = waiters.get(message.requestId);
  if (!waiter || waiter.key !== message.key) return;
  if (message.type === "started") {
    waiter.joined = true;
    waiter.abortLock();
  } else if (message.type === "result") {
    waiter.resolve(message.value);
  } else if (message.type === "error") {
    const error = new Error(message.error || "Cross-tab Gate request failed");
    error.retryable = true;
    waiter.reject(error);
  }
});

const makeId = () => globalThis.crypto?.randomUUID?.()
  || ("v9-gate-" + Date.now() + "-" + Math.random().toString(36).slice(2));

function abortError(signal) {
  const error = new Error(String(signal?.reason || "Gate request aborted"));
  error.name = "AbortError";
  return error;
}

/**
 * Same-tab requests are coalesced by the scheduler. Across tabs, BroadcastChannel
 * shares only a currently-running request result with its joined callers. Completed
 * results are never retained, so a later independent request always reaches Gate.
 */
export async function withCrossTabRequestCache(key, work, signal, recoveryAttempt = 0) {
  if (signal?.aborted) throw abortError(signal);
  const requestKey = String(key);
  const lockName = "vegas-v9-gate-request-" + requestKey;

  if (!channel) {
    return withKlineNamedLock(lockName, () => work(signal), { signal });
  }

  const requestId = makeId();
  const lockController = new AbortController();
  let resolveResult, rejectResult, timeout;
  const resultPromise = new Promise((resolve, reject) => {
    resolveResult = resolve;
    rejectResult = reject;
  });
  resultPromise.catch(() => {});
  const waiter = {
    key: requestKey,
    joined: false,
    abortLock: () => lockController.abort("another-tab-owns-inflight-request"),
    resolve: resolveResult,
    reject: rejectResult
  };
  waiters.set(requestId, waiter);
  const abort = () => {
    lockController.abort(signal?.reason || "aborted");
    if (waiter.joined) rejectResult(abortError(signal));
  };
  signal?.addEventListener("abort", abort, { once: true });
  channel.postMessage({ type: "join", key: requestKey, requestId });

  try {
    const ownWork = withKlineNamedLock(lockName, async lockSignal => {
      if (waiter.joined) throw Object.assign(new Error("Joined another tab's request"), { name: "AbortError" });
      const active = { waiters: pendingJoiners.get(requestKey) || new Set() };
      pendingJoiners.delete(requestKey);
      localActive.set(requestKey, active);
      for (const target of active.waiters) {
        channel.postMessage({ type: "started", key: requestKey, requestId: target });
      }
      const requestController = new AbortController();
      const abortFromCaller = () => requestController.abort(signal?.reason || "aborted");
      const abortFromLock = () => requestController.abort(lockSignal?.reason || "cross-tab-lock-lost");
      signal?.addEventListener("abort", abortFromCaller, { once: true });
      lockSignal?.addEventListener("abort", abortFromLock, { once: true });
      if (signal?.aborted) abortFromCaller();
      if (lockSignal?.aborted) abortFromLock();
      try {
        const value = await work(requestController.signal);
        for (const target of active.waiters) {
          channel.postMessage({ type: "result", key: requestKey, requestId: target, value });
        }
        return value;
      } catch (error) {
        for (const target of active.waiters) {
          channel.postMessage({ type: "error", key: requestKey, requestId: target, error: error?.message || String(error) });
        }
        throw error;
      } finally {
        signal?.removeEventListener("abort", abortFromCaller);
        lockSignal?.removeEventListener("abort", abortFromLock);
        if (localActive.get(requestKey) === active) localActive.delete(requestKey);
      }
    }, { signal: lockController.signal, failClosed: true });

    try {
      return await ownWork;
    } catch (error) {
      if (signal?.aborted) throw abortError(signal);
      if (waiter.joined) {
        // If the owner tab disappears mid-request, retry after a bounded wait.
        try {
          return await Promise.race([
            resultPromise,
            new Promise((_, reject) => { timeout = setTimeout(() => reject(Object.assign(new Error("Cross-tab request owner timed out"), { retryable: true })), 30000); })
          ]);
        } catch (waitError) {
          if (waitError?.message === "Cross-tab request owner timed out" && recoveryAttempt < 2 && !signal?.aborted) {
            return withCrossTabRequestCache(requestKey, work, signal, recoveryAttempt + 1);
          }
          throw waitError;
        }
      }
      if (error?.name === "CoordinationUnavailableError") return work(signal);
      if (error?.name === "AbortError" && lockController.signal.aborted) {
        if (waiter.joined) return resultPromise;
        throw abortError(signal);
      }
      throw error;
    }
  } finally {
    clearTimeout(timeout);
    signal?.removeEventListener("abort", abort);
    channel.postMessage({ type: "leave", key: requestKey, requestId });
    waiters.delete(requestId);
  }
}
