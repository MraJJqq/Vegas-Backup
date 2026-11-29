# VEGAS V9 — Independent Backup

This repository is a complete, independently buildable and deployable copy of VEGAS V9. The application source is under `source/`; it does not fetch application code or assets from the V9 repository at runtime or during build/deploy.

## Independent restore

1. Clone **Vegas-Backup**.
2. Open `source/` as the application root.
3. Run the commands below from `source/`.

```bash
npm install --no-save fake-indexeddb@6
npm test
npm run validate
```

## Independent deployment

The root-level `.github/workflows/pages.yml` publishes the contents of `source/` to GitHub Pages. Enable **Settings → Pages → Build and deployment → GitHub Actions**, then run the workflow or push to `main`.

## Independence contract

- All V9 application modules, styles, fonts, icons, logos, data/cache code, service worker, version metadata, tests and validation tools are stored locally under `source/`.
- CI runs against this repository's own `source/` tree.
- Pages deploys this repository's own `source/` tree.
- No runtime import or asset path points to the V9 repository.
- Three Vegas-Backup-only signal-ticker files are retained; they are not substituted for V9's current bottom-signal system.
- `ARCHIVE/FILE-MANIFEST.txt` records every V9 source blob plus the retained backup-only files.

Upstream baseline: `MraJJqq/V9@bb78e616ba31afa5301b89e76fd65dc82b4bce8b`.
