import { withKlineNamedLock } from "./cross-tab-locks.js?v=v10-cross-tab-locks-20261206-3";

export async function withKlineSeriesLock(key, work, options = {}) {
  return withKlineNamedLock("vegas-v9-kline:" + String(key), work, { ...options, failClosed: false });
}
