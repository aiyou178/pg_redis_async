#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["cairosvg==2.8.2", "pillow==12.0.0"]
# ///
"""Export the original SVG mark. No external fonts, image inputs or network assets."""

from io import BytesIO
from pathlib import Path

import cairosvg
from PIL import Image

root = Path(__file__).resolve().parents[1] / "assets" / "logo"
source = (root / "pg-redis-async.svg").read_bytes()
sizes = (16, 24, 32, 48, 64, 96, 128, 180, 192, 256, 512, 1024)
for size in sizes:
    cairosvg.svg2png(
        bytestring=source,
        output_width=size,
        output_height=size,
        write_to=str(root / f"pg-redis-async-{size}.png"),
    )
# ICO stores PNG-compressed, exact-size exports of the same vector source.
icons = [
    Image.open(
        BytesIO(cairosvg.svg2png(bytestring=source, output_width=s, output_height=s))
    )
    for s in (16, 32, 48, 64, 256)
]
icons[-1].save(
    root / "favicon.ico",
    format="ICO",
    append_images=icons[:-1],
    sizes=[(s, s) for s in (16, 32, 48, 64, 256)],
)
