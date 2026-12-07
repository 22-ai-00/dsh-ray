#!/usr/bin/env python3
"""Derive the small artwork files committed under `plugins/owner-console/assets/`.

The 02 水墨化鹏 source set (`background.png` 1672x941, `icon.png` 1254x1254) is far
too heavy to inline in the Web client bundle. This script compresses it once; the
derived files are committed, then `build-assets.mjs` inlines the WebP assets as data
URIs into `src/artwork.ts`, while `feishu-avatar.jpg` provides the preset Feishu bot
avatar.

Usage:
    python3 plugins/owner-console/scripts/prepare-assets.py --avatar /path/to/icon.png
    python3 plugins/owner-console/scripts/prepare-assets.py [SOURCE_DIR]

`--avatar` regenerates only the avatar assets (`icon-128.webp`, `icon-256.webp`, and
`feishu-avatar.jpg`) while leaving `hero.webp` and `backdrop.webp` intact. Without
`--avatar`, `SOURCE_DIR` defaults to `$WENYAO_ASSET_DIR` or
`~/Downloads/02_水墨化鹏_副本`. Regenerate only when the source artwork changes;
every day-to-day build uses the committed files under `assets/` and does not need
the originals.

Requires Pillow (`python3 -m pip install Pillow`).
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from PIL import Image

PLUGIN = Path(__file__).resolve().parent.parent
OUT = PLUGIN / "assets"

# Settings banner: the wide background (1672x941) scaled to 1254px, keeping the whole
# fish-to-peng composition rather than cropping a 3:1 band.
HERO_WIDTH = 1254

# Whole-background panel backdrop, reduced to keep the data URI small; rendered at low
# opacity behind the chat and settings surfaces.
BACKDROP_WIDTH = 960

# Icon glyph crop around the fish-and-peng roundel: the 1254x1254 source is paper-toned
# with margin, so a square around the subject keeps the sidebar mark, seal, and Feishu
# preset avatar legible while retaining the red sun and the bird's wing.
ICON_BOX = (210, 157, 1090, 1037)
INK_ICON_SOURCE_SIZE = (1254, 1254)


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Prepare owner-console image assets.")
    parser.add_argument("source_dir", nargs="?", help="Directory with background.png and avatar image")
    parser.add_argument("--avatar", help="Standalone portrait image path (updates avatar assets only)")
    return parser.parse_args(argv[1:])


def resolve_source_dir(raw_arg: str | None) -> Path:
    raw = raw_arg if raw_arg is not None else os.environ.get(
        "WENYAO_ASSET_DIR", str(Path.home() / "Downloads/02_水墨化鹏_副本")
    )
    directory = Path(raw).expanduser().resolve()
    if not (directory / "background.png").is_file():
        raise SystemExit(f"missing {directory / 'background.png'}; pass the source directory or --avatar")
    return directory


def resolve_dir_avatar(directory: Path) -> Path:
    for name in ("avatar.jpg", "avatar.png", "icon.png"):
        candidate = directory / name
        if candidate.is_file():
            return candidate
    raise SystemExit(f"missing avatar image (avatar.jpg/avatar.png/icon.png) in {directory}")


def crop_square_avatar(image: Image.Image) -> Image.Image:
    if image.size == INK_ICON_SOURCE_SIZE:
        return image.crop(ICON_BOX)
    w, h = image.size
    side = min(w, h)
    left = (w - side) // 2
    top = (h - side) // 2
    return image.crop((left, top, left + side, top + side))


def save_webp(image: Image.Image, name: str, quality: int) -> None:
    path = OUT / name
    image.save(path, "WEBP", quality=quality, method=6)
    print(f"{name}: {image.width}x{image.height} {path.stat().st_size} bytes")


def save_jpeg(image: Image.Image, name: str, quality: int) -> None:
    path = OUT / name
    image.save(path, "JPEG", quality=quality, optimize=True)
    print(f"{name}: {image.width}x{image.height} {path.stat().st_size} bytes")


def generate_avatar_assets(avatar_path: Path) -> None:
    avatar = crop_square_avatar(Image.open(avatar_path).convert("RGB"))
    icon_128 = avatar.resize((128, 128), Image.LANCZOS)
    save_webp(icon_128, "icon-128.webp", 90)
    icon_256 = avatar.resize((256, 256), Image.LANCZOS)
    save_webp(icon_256, "icon-256.webp", 88)
    feishu_avatar = avatar.resize((512, 512), Image.LANCZOS)
    save_jpeg(feishu_avatar, "feishu-avatar.jpg", 92)


def main() -> None:
    args = parse_args(sys.argv)
    OUT.mkdir(parents=True, exist_ok=True)
    if args.avatar is not None:
        avatar_path = Path(args.avatar).expanduser().resolve()
        if not avatar_path.is_file():
            raise SystemExit(f"missing avatar file: {avatar_path}")
        generate_avatar_assets(avatar_path)
        return

    source = resolve_source_dir(args.source_dir)
    background = Image.open(source / "background.png").convert("RGB")

    hero = background.copy()
    if hero.width != HERO_WIDTH:
        hero = hero.resize((HERO_WIDTH, round(hero.height * HERO_WIDTH / hero.width)), Image.LANCZOS)
    save_webp(hero, "hero.webp", 72)

    backdrop = background.resize((BACKDROP_WIDTH, round(background.height * BACKDROP_WIDTH / background.width)), Image.LANCZOS)
    save_webp(backdrop, "backdrop.webp", 68)

    generate_avatar_assets(resolve_dir_avatar(source))


if __name__ == "__main__":
    main()
