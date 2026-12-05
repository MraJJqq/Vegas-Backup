# Independent backup verification

## Preserved source baseline
- The original `source/` tree remains unchanged as the historical baseline.
- The complete source and release snapshots are checked by `ARCHIVE/FILE-MANIFEST.txt`.

## Latest synchronized release
- Upstream V9 commit: `af60aaf3a838b6ed279f378987df20be5b4ac392`
- Release snapshot: `RELEASES/v9-20261205-14/`
- Application version: `v9-20261205-14`

## Required independent checks
1. `python3 tools/verify_backup_manifest.py` — verify recorded Git blob SHAs.
2. Run `npm test` and `npm run validate` from `source/` to preserve the historical baseline's checks.
3. Run `npm test` and `npm run validate` from `RELEASES/v9-20261205-14/` to validate the latest synchronized release.
4. Root-level GitHub Actions CI must pass.
5. The root Pages workflow deploys `RELEASES/v9-20261205-14/`.

## Scope and limits
Passing source checks and Pages deployment establishes that this repository can independently restore, test, validate and publish the synchronized V9 web application. It does not prove physical-device cache state or long-duration live exchange availability; those still require runtime and device testing.
