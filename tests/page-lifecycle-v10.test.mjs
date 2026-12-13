import test from "node:test";
import assert from "node:assert/strict";
import { createPageLifecycle } from "../modules/shared/page-lifecycle-v10.js";

class FakeTarget {
  listeners = new Map();
  addEventListener(type, listener) {
    const entries = this.listeners.get(type) || new Set();
    entries.add(listener);
    this.listeners.set(type, entries);
  }
  removeEventListener(type, listener) {
    this.listeners.get(type)?.delete(listener);
  }
  dispatch(type, event = {}) {
    for (const listener of this.listeners.get(type) || []) listener(event);
  }
}

test("initially hidden page suspends engines immediately and resumes when visible", () => {
  const documentRef = new FakeTarget();
  const windowRef = new FakeTarget();
  let hidden = true;
  Object.defineProperty(documentRef, "hidden", { get: () => hidden });
  let suspended = 0;
  let resumed = 0;

  const lifecycle = createPageLifecycle({
    documentRef,
    windowRef,
    onSuspend: () => suspended++,
    onResume: () => resumed++
  });

  assert.equal(suspended, 1);
  assert.equal(resumed, 0);
  assert.equal(lifecycle.isSuspended(), true);

  hidden = false;
  documentRef.dispatch("visibilitychange");
  assert.equal(suspended, 1);
  assert.equal(resumed, 1);
  assert.equal(lifecycle.isSuspended(), false);

  lifecycle.destroy();
});

test("initially visible page does not receive a false suspend or resume", () => {
  const documentRef = new FakeTarget();
  const windowRef = new FakeTarget();
  Object.defineProperty(documentRef, "hidden", { get: () => false });
  let suspended = 0;
  let resumed = 0;

  const lifecycle = createPageLifecycle({
    documentRef,
    windowRef,
    onSuspend: () => suspended++,
    onResume: () => resumed++
  });

  assert.equal(suspended, 0);
  assert.equal(resumed, 0);
  assert.equal(lifecycle.isSuspended(), false);
  lifecycle.destroy();
});
