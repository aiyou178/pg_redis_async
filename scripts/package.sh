#!/usr/bin/env bash
# Collect a native Linux package for the PostgreSQL major used by pgrx.
set -euo pipefail
project_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$project_dir"
package_dir=$(cd -- "${1:-target/package}" && pwd)
output_dir=${2:-dist}
mkdir -p "$output_dir"
output_dir=$(cd -- "$output_dir" && pwd)
pg_config=${PG_CONFIG:-pg_config}
pg_support=$(python3 scripts/postgres.py "$pg_config")
read -r pg_major pg_minimum <<< "$pg_support"
version=$(python3 scripts/version.py)
[[ $(uname -s) == Linux ]] || { echo 'Release packages require Linux' >&2; exit 1; }
arch=$(dpkg --print-architecture)
case "$arch" in amd64|arm64) ;; *) echo 'Only native amd64/arm64 packages are supported' >&2; exit 1;; esac
libdir=$("$pg_config" --pkglibdir)
sharedir=$("$pg_config" --sharedir)
name="pg_redis_async-${version}-pg${pg_major}-linux-${arch}"
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
mkdir -p "$stage/$name/lib" "$stage/$name/extension"
cp "$package_dir$libdir/pg_redis_async.so" "$stage/$name/lib/"
cp "$package_dir$sharedir/extension/pg_redis_async.control" \
   "$package_dir$sharedir/extension/pg_redis_async--${version}.sql" "$stage/$name/extension/"
cp LICENSE CHANGELOG.md README.md README.zh-CN.md "$stage/$name/"
python3 - <<'PY'
from pathlib import Path
for asset in Path("assets").rglob("*"):
    if asset.is_file():
        with asset.open("rb") as source:
            if source.read(64).startswith(b"version https://git-lfs.github.com/spec/v1\n"):
                raise SystemExit(f"Unresolved Git LFS asset: {asset}; run git lfs pull")
PY
cp -R docs assets "$stage/$name/"
cp scripts/install.sh scripts/postgres.py "$stage/$name/"
python3 - "$stage/$name/BUILD.json" "$pg_config" "$pg_major" "$pg_minimum" "$arch" <<'PY'
import json, os, platform, subprocess, sys
from pathlib import Path
result = {"version": subprocess.check_output([sys.executable, "scripts/version.py"], text=True).strip(),
          "postgresql": subprocess.check_output([sys.argv[2], "--version"], text=True).strip(),
          "postgresql_major": int(sys.argv[3]), "postgresql_minimum": sys.argv[4], "architecture": sys.argv[5],
          "rustc": subprocess.check_output(["rustc", "--version"], text=True).strip(),
          "pgrx": "0.20.1", "platform": platform.platform(),
          "commit": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()}
Path(sys.argv[1]).write_text(json.dumps(result, indent=2) + "\n")
PY
# Keep architecture-specific manifests and checksums distinct when artifacts merge.
cp "$stage/$name/BUILD.json" "$output_dir/$name.BUILD.json"
tar -C "$stage" -czf "$output_dir/$name.tar.gz" "$name"
deb_name="postgresql-${pg_major}-pg-redis-async_${version}_${arch}.deb"
deb="$stage/deb"
mkdir -p "$deb/DEBIAN" "$deb$libdir" "$deb$sharedir/extension"
cp "$stage/$name/lib/pg_redis_async.so" "$deb$libdir/"
cp "$stage/$name/extension/"* "$deb$sharedir/extension/"
cat > "$deb/DEBIAN/control" <<EOF
Package: postgresql-${pg_major}-pg-redis-async
Version: ${version}
Architecture: ${arch}
Maintainer: PGRedisAsync maintainers
Depends: postgresql-${pg_major} (>= ${pg_minimum}), libc6 (>= 2.39)
Section: database
Priority: optional
Description: Transactional PostgreSQL outbox for independent Redis targets
EOF
dpkg-deb --root-owner-group --build "$deb" "$output_dir/$deb_name"
(
  cd "$output_dir"
  sha256sum "$name.tar.gz" "$name.BUILD.json" "$deb_name" > "$name.SHA256SUMS"
)
