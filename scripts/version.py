#!/usr/bin/env python3
"""Read the release version once, and reject mismatched tags before building."""

import argparse
import re
import tomllib
from pathlib import Path

root = Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser()
parser.add_argument("--tag")
args = parser.parse_args()
manifest = tomllib.loads((root / "Cargo.toml").read_text())
version = manifest["package"]["version"]
if not re.fullmatch(r"(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)", version):
    raise SystemExit(f"unsupported release version: {version}")
locked = tomllib.loads((root / "Cargo.lock").read_text())
if [p["version"] for p in locked["package"] if p["name"] == "pg_redis_async"] != [
    version
]:
    raise SystemExit("Cargo.lock and Cargo.toml versions differ")
if args.tag is not None and args.tag != "v" + version:
    raise SystemExit(f"tag {args.tag!r} must match Cargo.toml v{version}")
print(version)
