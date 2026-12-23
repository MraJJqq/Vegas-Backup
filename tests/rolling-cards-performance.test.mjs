import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

test("card carousel throttles idle cruise to approximately 30fps", async () => {
  const source = await readFile(new URL("../cards/rolling-cards.js", import.meta.url), "utf8");
  const match = source.match(/var CRUISE_MS=([^;]+);/);
  assert.ok(match, "CRUISE_MS must be explicitly configured");
  assert.equal(match[1].replace(/\s/g, ""), "1000/30");
  assert.match(source, /ts-last<CRUISE_MS/, "the cruise frame gate must use CRUISE_MS");
  assert.match(source, /cruiseTimer=setTimeout/, "idle cruise must schedule the next frame with a timer instead of waking on every display refresh");
  assert.match(source, /clearTimeout\(cruiseTimer\)/, "urgent updates and suspension must cancel the idle timer");
  assert.match(source, /if\(pid!==-1&&drag\)/, "pointer dragging must remain responsive at full frame rate");
});
