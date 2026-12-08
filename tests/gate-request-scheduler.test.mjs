import test from "node:test";
import assert from "node:assert/strict";
import { requestGateJSON, gateRequestSchedulerState } from "../kline/gate-request-scheduler.js";

const response = (rows = []) => ({ ok: true, status: 200, headers: { get: () => null }, json: async () => rows });
const deferred = () => {
  let resolve;
  const promise = new Promise(r => { resolve = r; });
  return { promise, resolve };
};

test("shared Gate scheduler caps concurrency and serializes requests for one series", async () => {
  let active = 0, maxActive = 0, sameSeriesActive = 0, maxSameSeriesActive = 0;
  const fetchImpl = async (url) => {
    active++; maxActive = Math.max(maxActive, active);
    if (url.includes("/same-series/")) {
      sameSeriesActive++; maxSameSeriesActive = Math.max(maxSameSeriesActive, sameSeriesActive);
    }
    await new Promise(resolve => setTimeout(resolve, 8));
    if (url.includes("/same-series/")) sameSeriesActive--;
    active--;
    return response([{ t: 1 }]);
  };
  const jobs = Array.from({ length: 6 }, (_, i) => requestGateJSON("https://gate.test/" + (i < 3 ? "same-series/" : "series/") + i, {
    fetchImpl, seriesKey: i < 3 ? "same-series" : "series-" + i
  }));
  const results = await Promise.all(jobs);
  assert.equal(results.length, 6);
  assert.ok(maxActive <= 3, "global runtime concurrency must not exceed three");
  assert.equal(maxSameSeriesActive, 1, "requests for one series must not overlap");
});

test("latest requests take priority over queued historical requests", async () => {
  const blockers = [deferred(), deferred()];
  let started = 0;
  const fetchImpl = async url => {
    if (url.includes("blocker")) {
      const index = started++;
      await blockers[index].promise;
      return response([]);
    }
    return response([url]);
  };
  const occupying = blockers.map((_, i) => requestGateJSON("https://gate.test/blocker-" + i, {
    fetchImpl, seriesKey: "blocker-" + i
  }));
  while (started < 2) await new Promise(resolve => setTimeout(resolve, 0));
  const order = [];
  const history = requestGateJSON("https://gate.test/history", {
    fetchImpl, priority: "history", seriesKey: "history"
  }).then(() => order.push("history"));
  const latest = requestGateJSON("https://gate.test/latest", {
    fetchImpl, priority: "latest", seriesKey: "latest"
  }).then(() => order.push("latest"));
  blockers.forEach(item => item.resolve());
  await Promise.all([...occupying, history, latest]);
  assert.deepEqual(order, ["latest", "history"]);
});

test("identical requests for one source series share one in-flight Gate fetch", async () => {
  let calls = 0;
  const fetchImpl = async () => {
    calls++;
    await new Promise(resolve => setTimeout(resolve, 5));
    return response([{ t: 3 }]);
  };
  const first = requestGateJSON("https://gate.test/deduped", { fetchImpl, seriesKey: "dedupe-series" });
  const second = requestGateJSON("https://gate.test/deduped", { fetchImpl, seriesKey: "dedupe-series", priority: "latest" });
  const [a, b] = await Promise.all([first, second]);
  assert.equal(calls, 1);
  assert.deepEqual(a.rows, b.rows);
});

test("same-origin tabs share only a currently active Gate request", async () => {
  const originalWindow = Object.getOwnPropertyDescriptor(globalThis, "window");
  const originalChannel = Object.getOwnPropertyDescriptor(globalThis, "BroadcastChannel");
  const originalNavigator = Object.getOwnPropertyDescriptor(globalThis, "navigator");
  const channels = new Map();
  class TestBroadcastChannel extends EventTarget {
    constructor(name) {
      super();
      this.name = name;
      let peers = channels.get(name);
      if (!peers) channels.set(name, peers = new Set());
      peers.add(this);
    }
    postMessage(data) {
      for (const peer of channels.get(this.name) || []) {
        if (peer !== this) queueMicrotask(() => peer.dispatchEvent(new MessageEvent("message", { data })));
      }
    }
    close() { channels.get(this.name)?.delete(this); }
  }
  const lockTails = new Map();
  const locks = {
    request(name, options, callback) {
      const previous = lockTails.get(name) || Promise.resolve();
      let release;
      const gate = new Promise(resolve => { release = resolve; });
      const tail = previous.catch(() => {}).then(() => gate);
      lockTails.set(name, tail);
      tail.then(() => { if (lockTails.get(name) === tail) lockTails.delete(name); });
      const signal = options?.signal;
      let abortListener;
      const aborted = new Promise((_, reject) => {
        abortListener = () => reject(Object.assign(new Error("Lock request aborted"), { name: "AbortError" }));
        if (signal?.aborted) abortListener();
        else signal?.addEventListener("abort", abortListener, { once: true });
      });
      return Promise.race([previous.catch(() => {}), aborted]).then(() => {
        if (signal?.aborted) throw Object.assign(new Error("Lock request aborted"), { name: "AbortError" });
        return callback();
      }).finally(() => {
        signal?.removeEventListener("abort", abortListener);
        release();
      });
    }
  };
  Object.defineProperty(globalThis, "window", { configurable: true, value: {} });
  Object.defineProperty(globalThis, "BroadcastChannel", { configurable: true, value: TestBroadcastChannel });
  Object.defineProperty(globalThis, "navigator", { configurable: true, value: { locks } });
  try {
    const tabA = await import("../kline/cross-tab-request-cache.js?test-tab-a");
    const tabB = await import("../kline/cross-tab-request-cache.js?test-tab-b");
    let calls = 0, startedResolve, finishResolve;
    const started = new Promise(resolve => { startedResolve = resolve; });
    const finish = new Promise(resolve => { finishResolve = resolve; });
    const first = tabA.withCrossTabRequestCache("same-series|same-url", async () => {
      calls++;
      startedResolve();
      await finish;
      return [{ t: 1 }];
    });
    await started;
    const second = tabB.withCrossTabRequestCache("same-series|same-url", async () => {
      calls++;
      return [{ t: 2 }];
    });
    finishResolve();
    assert.deepEqual(await first, [{ t: 1 }]);
    assert.deepEqual(await second, [{ t: 1 }]);
    assert.equal(calls, 1, "concurrent tabs must share one active Gate request");
    const later = await tabB.withCrossTabRequestCache("same-series|same-url", async () => {
      calls++;
      return [{ t: 3 }];
    });
    assert.deepEqual(later, [{ t: 3 }]);
    assert.equal(calls, 2, "a later independent request must fetch fresh Gate data");
  } finally {
    for (const peers of channels.values()) for (const peer of peers) peer.close();
    if (originalWindow) Object.defineProperty(globalThis, "window", originalWindow); else delete globalThis.window;
    if (originalChannel) Object.defineProperty(globalThis, "BroadcastChannel", originalChannel); else delete globalThis.BroadcastChannel;
    if (originalNavigator) Object.defineProperty(globalThis, "navigator", originalNavigator); else delete globalThis.navigator;
  }
});

test("wrapped fetch implementations share in-flight work but later requests fetch fresh data", async () => {
  let calls = 0;
  const fetchImpl = async () => {
    calls++;
    return response([{ t: calls }]);
  };
  const first = await requestGateJSON("https://gate.test/wrapped-fetch-fresh", {
    fetchImpl, seriesKey: "wrapped-fetch-fresh"
  });
  const second = await requestGateJSON("https://gate.test/wrapped-fetch-fresh", {
    fetchImpl, seriesKey: "wrapped-fetch-fresh"
  });
  assert.deepEqual(first.rows, [{ t: 1 }]);
  assert.deepEqual(second.rows, [{ t: 2 }]);
  assert.equal(calls, 2, "a settled response must never be reused as fresh exchange data");
});

test("aborting one deduplicated caller does not cancel another active caller", async () => {
  let calls = 0;
  let startedResolve;
  const started = new Promise(resolve => { startedResolve = resolve; });
  const controller = new AbortController();
  const fetchImpl = async (_url, options) => {
    calls++;
    startedResolve();
    await new Promise((resolve, reject) => {
      const timer = setTimeout(resolve, 12);
      options.signal.addEventListener("abort", () => {
        clearTimeout(timer);
        reject(new DOMException("aborted", "AbortError"));
      }, { once: true });
    });
    return response([{ t: 4 }]);
  };
  const first = requestGateJSON("https://gate.test/shared-cancel", {
    fetchImpl, seriesKey: "shared-cancel", signal: controller.signal
  });
  const second = requestGateJSON("https://gate.test/shared-cancel", {
    fetchImpl, seriesKey: "shared-cancel"
  });
  await started;
  controller.abort("first-caller-left");
  await assert.rejects(first, error => error.name === "AbortError");
  const result = await second;
  assert.equal(result.rows[0].t, 4);
  assert.equal(calls, 1);
});

test("promoting an active historical request to latest releases its history slot", async () => {
  const started = deferred(), release = deferred();
  const fetchImpl = async () => {
    started.resolve();
    await release.promise;
    return response([{ t: 4 }]);
  };
  const history = requestGateJSON("https://gate.test/promote", {
    fetchImpl, seriesKey: "promote-series", priority: "history"
  });
  await started.promise;
  assert.equal(gateRequestSchedulerState().activeHistory, 1);
  const latest = requestGateJSON("https://gate.test/promote", {
    fetchImpl, seriesKey: "promote-series", priority: "latest"
  });
  assert.equal(gateRequestSchedulerState().activeHistory, 0);
  release.resolve();
  await Promise.all([history, latest]);
  assert.equal(gateRequestSchedulerState().activeHistory, 0);
});

test("shared Gate scheduler retries 429 responses and honors aborts", async () => {
  let attempts = 0;
  const retried = await requestGateJSON("https://gate.test/retry", {
    fetchImpl: async () => {
      attempts++;
      return attempts === 1
        ? { ok: false, status: 429, headers: { get: () => "0.001" } }
        : response([{ t: 2 }]);
    }
  });
  assert.equal(attempts, 2);
  assert.equal(retried.rows[0].t, 2);

  const controller = new AbortController();
  controller.abort("test-abort");
  let abortedFetchCalls = 0;
  await assert.rejects(
    requestGateJSON("https://gate.test/aborted", { signal: controller.signal, fetchImpl: async () => { abortedFetchCalls++; return response([]); } }),
    error => error.name === "AbortError"
  );
  assert.equal(abortedFetchCalls, 0, "an already-aborted caller must not start an orphaned network request");
  assert.equal(gateRequestSchedulerState().activeSeries, 0);
});
