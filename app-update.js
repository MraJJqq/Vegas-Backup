/*
 * VEGAS V10 update coordinator for Safari and iOS Home Screen web apps.
 * Release metadata is always fetched from the network. App data and UI state
 * are not touched by this updater.
 */
const BUILD_RELEASE = "unified-data-20261223-1";
const BASE_URL = new URL("./", import.meta.url);
const RELOAD_KEY = "vegas-v9-update-reload:";
let checking = false;
let pendingRelease = "";
let reloadWatch = 0;
let reloading = false;

function tryReloadWhenIdle() {
  if (!pendingRelease || reloading || document.visibilityState === "hidden") return;
  let state = null;
  try { state = window.V10Kline?.maintenanceState || null; } catch (_) {}
  // Unknown state is not permission to reload: wait until the runtime publishes it.
  if (!state || state.known !== true) return;
  if (state.backfillRunning || state.backfillRetryPending || state.maintenanceRunning ||
      state.maintenancePending || state.backfillPaused || state.maintenanceSuspended || state.destroyed) return;

  const latest = pendingRelease;
  try {
    sessionStorage.setItem(RELOAD_KEY + latest, "1");
  } catch (_) {}
  pendingRelease = "";
  reloading = true;
  if (reloadWatch) clearInterval(reloadWatch);
  reloadWatch = 0;
  location.reload();
}

function deferReloadUntilIdle(latest) {
  if (pendingRelease && pendingRelease !== latest) return;
  pendingRelease = latest;
  tryReloadWhenIdle();
  if (!reloading && !reloadWatch) reloadWatch = setInterval(tryReloadWhenIdle, 1000);
}

async function checkRelease() {
  try {
    const url = new URL("version.json", BASE_URL);
    url.searchParams.set("check", String(Date.now()));
    const response = await fetch(url, {
      cache: "no-store",
      headers: { Accept: "application/json" }
    });
    if (!response.ok) return;
    const data = await response.json();
    const latest = typeof data?.version === "string" ? data.version : "";
    if (!latest || latest === BUILD_RELEASE) return;

    let alreadyReloaded = false;
    try { alreadyReloaded = sessionStorage.getItem(RELOAD_KEY + latest) === "1"; } catch (_) {}
    if (alreadyReloaded) return;
    deferReloadUntilIdle(latest);
  } catch (error) {
    console.warn("[VEGAS V10 update] release check deferred", error);
  }
}

async function registerWorker() {
  if (!("serviceWorker" in navigator)) return;
  try {
    const scriptURL = new URL("service-worker.js", BASE_URL);
    const registration = await navigator.serviceWorker.register(scriptURL, {
      scope: BASE_URL.pathname,
      updateViaCache: "none"
    });
    await registration.update();
  } catch (error) {
    console.warn("[VEGAS V10 update] service worker unavailable", error);
  }
}

async function refreshCheck() {
  if (checking || document.visibilityState === "hidden") return;
  checking = true;
  try {
    await registerWorker();
    await checkRelease();
    tryReloadWhenIdle();
  } finally {
    checking = false;
  }
}

void refreshCheck();
document.addEventListener("visibilitychange", () => {
  if (document.visibilityState === "visible") {
    void refreshCheck();
    tryReloadWhenIdle();
  }
});
window.addEventListener("pageshow", () => {
  void refreshCheck();
  tryReloadWhenIdle();
});
