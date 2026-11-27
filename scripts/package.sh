#!/usr/bin/env bash
# Collect a native Linux PG18 package after pgrx has generated its staged files.
set -euo pipefail
project_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$project_dir"
package_dir=$(cd -- "${1:-target/package}" && pwd)
output_dir=${2:-dist}
mkdir -p "$output_dir"
output_dir=$(cd -- "$output_dir" && pwd)
pg_config=${PG_CONFIG:-/usr/lib/postgresql/18/bin/pg_config}
version=$(python3 scripts/version.py)
arch=$(dpkg --print-architecture)
case "$arch" in amd64|arm64) ;; *) echo 'Only native amd64/arm64 packages are supported' >&2; exit 1;; esac
libdir=$("$pg_config" --pkglibdir)
sharedir=$("$pg_config" --sharedir)
name="pg_redis_async-${version}-pg18-linux-${arch}"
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
cp scripts/install.sh "$stage/$name/"
python3 - "$stage/$name/BUILD.json" <<'PY'
import json, os, platform, subprocess, sys
from pathlib import Path
result = {"version": subprocess.check_output([sys.executable, "scripts/version.py"], text=True).strip(),
          "postgresql": subprocess.check_output([os.environ.get("PG_CONFIG", "/usr/lib/postgresql/18/bin/pg_config"), "--version"], text=True).strip(),
          "rustc": subprocess.check_output(["rustc", "--version"], text=True).strip(),
          "pgrx": "0.20.1", "platform": platform.platform(),
          "commit": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()}
Path(sys.argv[1]).write_text(json.dumps(result, indent=2) + "\n")
PY
# Keep architecture-specific manifests and checksums distinct when artifacts merge.
cp "$stage/$name/BUILD.json" "$output_dir/$name.BUILD.json"
tar -C "$stage" -czf "$output_dir/$name.tar.gz" "$name"
shopt -s nullglob
packages=("$package_dir"/*.deb)
if [[ ${#packages[@]} -ne 1 ]]; then echo 'Expected exactly one DEB' >&2; exit 1; fi
[[ $(dpkg-deb --field "${packages[0]}" Version) == "$version" ]]
[[ $(dpkg-deb --field "${packages[0]}" Architecture) == "$arch" ]]
cp "${packages[0]}" "$output_dir/"
(
  cd "$output_dir"
  sha256sum "$name.tar.gz" "$name.BUILD.json" "$(basename -- "${packages[0]}")" > "$name.SHA256SUMS"
)
