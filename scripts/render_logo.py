#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["pillow==12.0.0"]
# ///
"""Downsample the selected raster master without changing its artwork or alpha."""

from pathlib import Path

from PIL import Image

root = Path(__file__).resolve().parents[1] / "assets" / "logo"
master = root / "pg-redis-async-master.png"
if master.read_bytes().startswith(b"version https://git-lfs.github.com/spec/v1\n"):
    raise SystemExit("Logo master is an LFS pointer; run git lfs pull first")

source = Image.open(master).convert("RGBA")
sizes = (16, 24, 32, 48, 64, 96, 128, 180, 192, 256, 512, 1024)
if source.width != source.height or source.width < max(sizes):
    raise SystemExit("Logo master must be square and at least 1024 px")

for size in sizes:
    source.resize((size, size), Image.Resampling.LANCZOS).save(
        root / f"pg-redis-async-{size}.png", optimize=True
    )
# Pillow embeds all requested icon sizes from the same RGBA master.
source.save(
    root / "favicon.ico",
    format="ICO",
    sizes=[(s, s) for s in (16, 32, 48, 64, 256)],
)
