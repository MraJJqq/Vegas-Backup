# VEGAS V9 — Independent Backup

This repository preserves an immutable historical `source/` baseline and a separately versioned, independently buildable V9 release snapshot. The latest synchronized application is `RELEASES/v9-20261205-14/`; it does not fetch application code or assets from the upstream V9 repository at runtime or during build/deploy.

## Restore and test the latest release

1. Clone **Vegas-Backup**.
2. Open `RELEASES/v9-20261205-14/` as the current application root.
3. Run:

```bash
npm install --no-save fake-indexeddb@6
npm test
npm run validate
```

The immutable `source/` baseline is preserved separately and is also tested by the backup CI workflow.

## Independent deployment

The root-level `.github/workflows/pages.yml` publishes `RELEASES/v9-20261205-14/` to GitHub Pages. Enable **Settings → Pages → Build and deployment → GitHub Actions**. After enabling Pages with **GitHub Actions** in repository settings, run **Deploy Vegas Backup** manually to publish the latest synchronized release.

## Independence contract

- All current V9 modules, styles, fonts, icons, logos, data/cache code, service worker, version metadata, tests and validation tools are stored in the release snapshot.
- CI validates both the preserved source baseline and latest release.
- Pages deploys this repository's own release snapshot.
- No runtime import or asset path points to the V9 repository.
- `ARCHIVE/FILE-MANIFEST.txt` records the preserved baseline, current release, and retained backup-only files.

Latest upstream release: `MraJJqq/V9@af60aaf3a838b6ed279f378987df20be5b4ac392`.
