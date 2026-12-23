# Vegas-Backup Data-Source Independence Migration

Status: in progress. This document records the migration boundary; it does not claim that provider code has already been removed.

## Repository baseline

The current `main` branch is still a Gate-connected application, not a provider-neutral template.

Confirmed provider coupling:
- `index.html` labels the K-line host as Gate-specific and loads a fixed instrument catalog.
- `modules/v10-runtime.js` imports `createGateKlineController`, `createGateWebSocketSubscriptions`, `createV10BackfillSystem`, and a Gate contract universe.
- `modules/shared/config.js` declares Gate as the market-data source and fixes the instrument count and default timeframe.
- `modules/shared/instrument-catalog.js` contains a hard-coded 11-instrument list and exchange contract symbols.
- `modules/shared/universe-v10.js` derives Gate contract identifiers from that catalog.
- `kline/gate-kline-controller.js`, `kline/gate-request-scheduler.js`, `kline/gate-websocket-subscriptions.js`, and `kline/backfill/v10-backfill-system.js` contain provider-specific transport, normalization, interval, REST, WebSocket, and cache-key assumptions.
- `cards/rolling-cards.js` assumes exactly 11 instruments and renders a USDT suffix.
- `tools/validate_v10.py`, tests, README, and OPERATING-FLOWS.md assert Gate-specific runtime behavior.

## Target architecture

Vegas-Backup contains only reusable application systems and provider-neutral contracts. It must not contain a live exchange adapter, exchange endpoints, API request scheduling, exchange contract mappings, a fixed market universe, or exchange-specific timeframe configuration.

A consuming version supplies its own provider adapter and configuration. The adapter implements the common contract below:

- `subscribeCandles(series, onCandles, onStatus)` and returns an unsubscribe/dispose handle.
- `fetchHistory(series, range, signal)` returns provider candles with explicit timestamps and source metadata.
- `subscribeQuotes(instruments, onQuotes, onStatus)` and returns an unsubscribe/dispose handle.
- `normalizeInstrument(instrument)` and `normalizeTimeframe(timeframe)` are version-owned mappings, not shared hard-coded exchange mappings.

The shared application systems consume normalized instruments, timeframes, candles, quotes, and provider status. They do not know exchange names, endpoints, contract suffixes, or transport protocols.

## Keep in the template

- K-line view, viewport, gestures, pause, zoom, pan, and rendering.
- EMA calculation, cache, and independent rendering.
- Generic cache interfaces, cache lifecycle, integrity primitives, and per-series coordination.
- Historical repair orchestration as a provider-neutral coordinator.
- Cards, Logo, background, carousel, timeframe selector, drawing tools, keyboard/touch interaction.
- Page lifecycle, responsive/full-screen layout, PWA shell, update coordination, and static deployment.
- Provider-neutral tests and static validation.

## Move out of the template

- Gate REST and WebSocket clients, Gate request scheduler, Gate payload parsing, Gate contract IDs, Gate interval names, Gate-specific candle key prefixes, Gate-specific history pagination and timestamp rules.
- The hard-coded instrument/contract catalog and fixed instrument count.
- Exchange-specific quote fetching and exchange-specific price/quote normalization.
- Tests whose purpose is to verify a particular exchange API or its transport behavior.

These belong in the consuming version's provider adapter package/repository.

## Migration sequence and safety gates

1. Establish this working branch and inventory every provider-bound import, symbol, endpoint, test, cache key, and document assertion. **Current step.**
2. Define and test provider-neutral data contracts and normalized domain types.
3. Extract the existing Gate implementation into a version-owned Gate adapter without changing its runtime semantics.
4. Rewire the shared runtime to the provider-neutral interfaces; keep the template buildable with a clearly documented unconfigured adapter state.
5. Remove fixed instruments, contract mappings, exchange suffixes, exchange-specific cache namespaces, and fixed timeframe assumptions from shared UI systems.
6. Convert validation and tests to provider-neutral contracts; move Gate API tests with the Gate adapter.
7. Remove provider implementation files and historical provider-specific references from Vegas-Backup.
8. Run all tests, static reference checks, clean deployment build, and a residual scan. Confirm that the template deploys without a data provider and that each consuming version can inject its own adapter.

## Non-regression requirements

- Do not redesign or simplify the visual systems during provider extraction.
- Do not delete K-line, EMA, cards, Logo, carousel, timeframe, drawing, lifecycle, cache, responsive layout, or PWA systems.
- Do not silently replace live market data with fabricated/demo candles or quotes.
- Do not mark the migration complete while provider-specific code remains in shared runtime or validation.
- Keep the migration isolated on `architecture/datasource-independent` until full validation; do not deploy or merge this branch as a production release before acceptance.
