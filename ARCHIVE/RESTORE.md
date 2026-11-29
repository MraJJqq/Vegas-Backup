# Independent restore and deployment

## Restore

1. Clone this repository. No checkout of `MraJJqq/V9` is required.
2. Treat `source/` as the complete application root.
3. From `source/`, run:

```bash
npm install --no-save fake-indexeddb@6
npm test
npm run validate
```

4. At the repository root, run `python3 tools/verify_backup_manifest.py` to verify all source and preserved backup-only files against the Git blob manifest.

## Deploy

The active deployment workflow is `.github/workflows/pages.yml` at the repository root. It uploads `source/` as the Pages artifact, so the deployed site root is the V9 application root (not the repository's archive/documentation root).

Enable GitHub Pages with **GitHub Actions** as the build source. Then use Actions → Deploy Vegas Backup to publish this repository independently.

## Independence

The application, assets, tests, package metadata, service worker, version metadata and validator are all local to this repository. The deployed application does not fetch source files from the upstream V9 repository. Live market data still comes from the configured Gate exchange API, as it does in V9.
