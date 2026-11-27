# Releases

The initial version is **0.0.1**. Creating a PR prepares this release; publishing
requires a separate version tag. The project supports PostgreSQL 18.7+ within
major 18 and uses Rust 1.99.1 / pgrx 0.20.1.

## CI and artifacts

`ci.yml` runs on PRs targeting `main`, pushes to `main`, and manual dispatch.
It calls `build.yml` for native amd64 and arm64 Ubuntu 24.04 runners. Checkout
downloads Git LFS objects so release archives contain images rather than pointers.
Each job:

1. Checks Cargo/lockfile versions, and validates the tag when present.
2. Installs PG18 plus matching LLVM 18 tools and checks Rust/Python sources.
3. Generates a pgrx target bundle and packages the extension from that bundle.
4. Creates a DEB, a binary archive, build manifest and SHA-256 checksums.
5. Extracts the DEB into a temporary staging directory and runs real PG/Redis
   acceptance against those extracted files, including worker crash recovery and
   standby promotion. The host's existing database is not used.

Artifact names distinguish `pg18-amd64` and `pg18-arm64`. Acceptance logs upload
on failure as well as success. The bundle supports reproducible build inputs
for the specified pgrx/PostgreSQL/target; it does not guarantee byte-identical
binaries on arbitrary build hosts.

The DEB requires PostgreSQL 18.7+ and glibc 2.39+. Archives are native binaries
for the same runtime baseline. No RPM, additional PostgreSQL major or package
catalog availability is claimed by the first release.

## Local Linux packaging

With the dependencies installed and `PG_CONFIG` pointing to PG18:

```sh
cargo pgrx init --pg18 "$PG_CONFIG"
cargo pgrx package --bundle-generate --pg-config "$PG_CONFIG" --out-dir target/bundles --cargo=--locked
cargo pgrx package --bundle target/bundles/pgrx-0.20.1-pg18-*.tar.gz --out-dir target/package --cargo=--locked
scripts/package.sh target/package dist
mkdir -p target/deb-payload
dpkg-deb --extract dist/*.deb target/deb-payload
uv run --script tests/integration.py --package target/deb-payload --redis-image redis:8.12.0-alpine
```

Keep portable CPU flags (`x86-64` / `generic`); do not use `target-cpu=native`
for published binaries. For cross-host packaging, supply a full bundle collected
on the actual target. The first release validates its Linux packages natively.

## Publish after review

Update `Cargo.toml`, regenerate `Cargo.lock`, update the changelog and user docs,
and merge the reviewed changes. `scripts/version.py --tag v0.0.1` must succeed.
The sender's runtime extension-version check is compiled from Cargo's version.
No upgrade SQL from the earlier unpublished local prototype is shipped.

Push the intended tag only when ready to publish. `release-packages.yml` repeats
the native matrix and acceptance tests. Its publishing job gets `contents:write`
only after both architectures succeed, verifies checksums, and uploads the DEBs,
archives and build manifests to GitHub Releases. Creating a release does not
merge a PR, deploy the extension, or change any database configuration.

For a future SQL or library upgrade, follow the extension's explicit
stop/quiesce/offline-upgrade procedure. Updating a binary cannot substitute for
fencing an old PostgreSQL primary.
