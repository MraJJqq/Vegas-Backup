# Independent restore and deployment

## Restore

1. Clone this repository. No checkout of `MraJJqq/V9` is required.
2. Use `RELEASES/v9-20261205-13/` as the latest synchronized V9 application root. The original `source/` directory remains an immutable historical baseline.
3. From `RELEASES/v9-20261205-13/`, run:

```bash
npm install --no-save fake-indexeddb@6
npm test
npm run validate
```

4. At the repository root, run `python3 tools/verify_backup_manifest.py` to verify the immutable baseline, latest release and preserved backup-only files against the Git blob manifest.

## Deploy

The deployment workflow is `.github/workflows/pages.yml` at the repository root. It uploads `RELEASES/v9-20261205-13/` as the Pages artifact, so the deployed site root is the latest V9 application root (not the repository's archive/documentation root).

Enable GitHub Pages with **GitHub Actions** as the build source. Then use Actions → Deploy Vegas Backup to publish this repository independently.

## Independence

The application, assets, tests, package metadata, service worker, version metadata and validator are stored locally in this repository. The deployed application does not fetch source files from the upstream V9 repository. Live market data still comes from the configured Gate exchange API, as it does in V9.
