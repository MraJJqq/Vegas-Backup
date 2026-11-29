#!/usr/bin/env python3
"""Verify every file listed in ARCHIVE/FILE-MANIFEST.txt against its Git blob SHA."""
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "ARCHIVE" / "FILE-MANIFEST.txt"
ENTRY = re.compile(r"^([0-9a-f]{40})\s+(\S+)\s+\(\d+ bytes\)$")
errors = []
checked = 0
for line_no, line in enumerate(MANIFEST.read_text(encoding="utf-8").splitlines(), 1):
    if not line or line.startswith("#"):
        continue
    match = ENTRY.match(line)
    if not match:
        errors.append(f"manifest line {line_no}: invalid entry")
        continue
    expected, relpath = match.groups()
    path = ROOT / relpath
    if not path.is_file():
        errors.append(f"missing file: {relpath}")
        continue
    actual = subprocess.check_output(["git", "hash-object", str(path)], cwd=ROOT, text=True).strip()
    if actual != expected:
        errors.append(f"SHA mismatch: {relpath} expected={expected} actual={actual}")
    checked += 1
if errors:
    print("\n".join(errors), file=sys.stderr)
    raise SystemExit(1)
print(f"Backup manifest OK: {checked} files verified")
