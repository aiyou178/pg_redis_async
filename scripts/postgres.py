#!/usr/bin/env python3
"""Validate supported PostgreSQL installations and archive/server compatibility."""

import argparse
import json
import platform
import re
import subprocess

# PG15–17 start after the withdrawn ABI-breaking minors. Keep the PG18 baseline.
MINIMUM_MINOR = {15: 10, 16: 6, 17: 2, 18: 7, 19: 0}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pg_config", nargs="?", default="pg_config")
    parser.add_argument("--build", type=argparse.FileType("r"))
    args = parser.parse_args()
    version = subprocess.check_output([args.pg_config, "--version"], text=True).strip()
    match = re.match(r"^PostgreSQL (\d+)\.(\d+)(?:\s|$)", version)
    if not match:
        raise SystemExit(f"Expected a stable PostgreSQL 15–19 release, got {version}")
    major, minor = map(int, match.groups())
    if major not in MINIMUM_MINOR or minor < MINIMUM_MINOR[major]:
        raise SystemExit("Requires PostgreSQL 15.10+, 16.6+, 17.2+, 18.7+ or 19.x")
    if args.build:
        build = json.load(args.build)
        if build["postgresql_major"] != major:
            raise SystemExit(
                f"Archive targets PG{build['postgresql_major']}; server is PG{major}"
            )
        architecture = {"x86_64": "amd64", "aarch64": "arm64"}.get(platform.machine())
        if platform.system() != "Linux" or architecture != build["architecture"]:
            raise SystemExit("Archive operating system/CPU does not match this host")
    print(major, f"{major}.{MINIMUM_MINOR[major]}")


if __name__ == "__main__":
    main()
