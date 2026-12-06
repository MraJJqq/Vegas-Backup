const STEP = Object.freeze({ "1H":3600, "2H":7200, "4H":14400, "8H":28800, "D":86400 });
const OFFSET = Object.freeze({ "1H":0, "2H":0, "4H":0, "8H":0, "D":57600 });

export function isValidHistoryBoundaryProof(proof, { key = null, timeframe = null, oldestTimestamp = null, status = null } = {}) {
  if (!proof || (proof.version !== 1 && proof.version !== 2)) return false;
  if (!STEP[proof.timeframe] || !Number.isSafeInteger(proof.oldestTimestamp) || proof.oldestTimestamp <= 0) return false;
  if (!Number.isFinite(proof.verifiedAt) || proof.verifiedAt <= 0) return false;
  if (key !== null && proof.seriesKey !== key) return false;
  if (timeframe !== null && proof.timeframe !== timeframe) return false;
  if (oldestTimestamp !== null && proof.oldestTimestamp !== oldestTimestamp) return false;
  if (status !== null && status !== proof.method) return false;

  if (proof.method === "epoch-floor-reached") {
    return proof.version === 1 &&
      proof.emptyWindows === 0 &&
      proof.oldestTimestamp <= OFFSET[proof.timeframe] &&
      Array.isArray(proof.probeWindows) &&
      proof.probeWindows.length === 0;
  }

  if (proof.method !== "gate-api-empty-multi-window-confirmed" || proof.version !== 2) return false;
  if (proof.confirmationRounds !== 2 ||
      !Number.isFinite(proof.firstVerifiedAt) ||
      proof.firstVerifiedAt <= 0 ||
      proof.firstVerifiedAt >= proof.verifiedAt ||
      proof.verifiedAt - proof.firstVerifiedAt < 30000 ||
      proof.emptyWindows !== 2 ||
      !Array.isArray(proof.probeWindows) ||
      proof.probeWindows.length !== 2) return false;

  const [first, second] = proof.probeWindows;
  return Number.isSafeInteger(first?.from) &&
    Number.isSafeInteger(first?.to) &&
    Number.isSafeInteger(second?.from) &&
    Number.isSafeInteger(second?.to) &&
    first.from >= 0 &&
    first.from <= first.to &&
    first.to === proof.oldestTimestamp - 1 &&
    second.from >= 0 &&
    second.from <= second.to &&
    second.to === first.from - 1;
}
