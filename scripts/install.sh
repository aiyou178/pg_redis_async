#!/usr/bin/env bash
# Run from an unpacked release archive, after reviewing its checksums.
set -euo pipefail
pg_config=${1:-pg_config}
version=$("$pg_config" --version)
if [[ ! $version =~ ^PostgreSQL\ 18\.([0-9]+) ]] || (( BASH_REMATCH[1] < 7 )); then
  echo 'PostgreSQL 18.7 or newer within major 18 is required' >&2
  exit 1
fi
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
libdir=$("$pg_config" --pkglibdir)
sharedir=$("$pg_config" --sharedir)
install -d "$libdir" "$sharedir/extension"
install -m 0644 "$root/lib/pg_redis_async.so" "$libdir/"
install -m 0644 "$root"/extension/pg_redis_async* "$sharedir/extension/"
echo 'Installed. Configure shared_preload_libraries, restart PostgreSQL, then create the sender role and extension.'
