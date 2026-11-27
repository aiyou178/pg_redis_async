# Logo

The mark combines a broad, front-facing blue elephant with two equal red cache
stacks. Water flows from the elephant's nose into both stacks, representing
asynchronous delivery to independent destinations. The compact ears, central
stream and paired diamond layers share one continuous navy silhouette.
This is the selected ImageGen design, refined for this project; it is not an
official PostgreSQL or Redis logo.

- [Raster master](pg-redis-async-master.png): the unmodified generated PNG,
  transparent outside the mark. There is no SVG/vector master.
- PNG exports: 16, 24, 32, 48, 64, 96, 128, 180, 192, 256, 512 and 1024 px.
- [favicon.ico](favicon.ico): 16, 32, 48, 64 and 256 px.
- [Generation notes and final prompt](PROMPT.md): built-in ImageGen workflow.

Keep the square canvas, proportions and transparent padding. Use a PNG appropriate
for the rendered size; avoid upscaling beyond the raster master. The README uses
the 512 px asset at 160 px. Downsampling preserves the generated artwork and alpha.

PNG, ICO and SVG image files are stored in **Git LFS**, including earlier logo
revisions in this PR's history. Install Git LFS and run `git lfs pull` after cloning;
the GitHub Actions checkout also downloads the actual image objects.

Regenerate all exports with `uv run --script scripts/render_logo.py`.
Assets are covered by the repository's [MIT license](../../LICENSE).
