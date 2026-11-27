# Logo

The mark combines a broad PostgreSQL-blue elephant with a curled trunk pouring
water into two red cache stacks. Separate streams and droplets represent
asynchronous delivery to independent destinations. The drawing is original and
is not an official PostgreSQL or Redis logo.

- [SVG master](pg-redis-async.svg): resolution-independent, transparent outside the navy tile.
- PNG exports: 16, 24, 32, 48, 64, 96, 128, 180, 192, 256, 512 and 1024 px.
- [favicon.ico](favicon.ico): 16, 32, 48, 64 and 256 px.

Blue `#1672B3`, coral `#EB454D`, water `#42C5EA`, navy `#081F35`.
Keep the tile proportions and padding; use the SVG or a PNG appropriate for the
rendered size. The README uses the 512 px asset at 160 px.

Regenerate all exports with `uv run --script scripts/render_logo.py`.
Assets are covered by the repository's [MIT license](../../LICENSE).
