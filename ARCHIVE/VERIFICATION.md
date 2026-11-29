# Independent backup verification

## Source baseline

- Upstream V9 commit: `bb78e616ba31afa5301b89e76fd65dc82b4bce8b`
- Upstream V9 tracked files: 66
- Preserved Vegas-Backup-only files: 3
- Complete source and preserved-file manifest: `ARCHIVE/FILE-MANIFEST.txt`

## Required independent checks

1. `python3 tools/verify_backup_manifest.py` — compare every tracked source/backup-only file with its recorded Git blob SHA.
2. `npm test` from `source/` — run the complete application test suite in this repository.
3. `npm run validate` from `source/` — validate local HTML/CSS/JS imports and runtime contracts.
4. Root-level GitHub Actions CI must pass.
5. Root-level Pages workflow must publish the `source/` directory successfully.

## Scope and limits

Passing source checks and Pages deployment establishes that this repository can independently restore, test, validate and publish the V9 web application. It does not by itself prove long-duration live exchange availability or physical-device interaction behavior; those still require runtime and device testing.
