#!/usr/bin/env python3
"""
Fast image decoding, quick content fingerprinting, and deterministic perceptual dHash
pipeline for Hikawa MediaHub v1.2.

Design adherence to v1.2 reviewed guide:
- Zero required native C binary bloat: uses Pillow `im.draft('RGB', (max_edge, max_edge))`
  JPEG DCT shrink-on-decode (~3.5x faster cold decode on 12-24MP JPEGs) with optional
  `pyvips` fast path if installed on the host.
- `compute_quick_hash`: size + head/mid/tail 64KB BLAKE2b-128 (lazy on demand, NEVER bulk-run over NAS).
- `compute_dhash64`: deterministic 64-bit difference hash computed uniformly server-side.
"""

from __future__ import annotations

import hashlib
import io
import os
from pathlib import Path
from typing import Optional, Tuple

from PIL import Image, ImageOps

try:
    import pyvips  # type: ignore

    HAS_PYVIPS = True
except Exception:
    pyvips = None
    HAS_PYVIPS = False

QUICK_HASH_CHUNK = 65536  # 64 KB head / mid / tail


def compute_quick_hash(path: Path, size_bytes: Optional[int] = None) -> str:
    """
    Compute fast BLAKE2b-128 content fingerprint from file size + head/mid/tail 64KB chunks.
    Avoids reading entire 40MB RAW files over SMB while guaranteeing high collision resistance
    across duplicate camera filenames (e.g. DSC03197.JPG after numbering reset).
    """
    st_size = int(size_bytes) if size_bytes is not None else path.stat().st_size
    h = hashlib.blake2b(digest_size=16)
    h.update(f"v12:{st_size}:".encode("ascii"))
    with path.open("rb") as f:
        if st_size <= QUICK_HASH_CHUNK * 3:
            h.update(f.read())
        else:
            h.update(f.read(QUICK_HASH_CHUNK))
            f.seek(max(0, (st_size // 2) - (QUICK_HASH_CHUNK // 2)))
            h.update(f.read(QUICK_HASH_CHUNK))
            f.seek(max(0, st_size - QUICK_HASH_CHUNK))
            h.update(f.read(QUICK_HASH_CHUNK))
    return h.hexdigest()


def compute_dhash64_from_image(im: Image.Image) -> int:
    """Compute signed 64-bit perceptual difference hash (dHash) from an open PIL Image."""
    gray = im.convert("L").resize((9, 8), Image.Resampling.BILINEAR)
    px = list(gray.getdata())
    bits = 0
    for row in range(8):
        base = row * 9
        for col in range(8):
            bits = (bits << 1) | (1 if px[base + col] > px[base + col + 1] else 0)
    # Store as signed 64-bit int for SQLite INTEGER compatibility
    if bits >= (1 << 63):
        bits -= (1 << 64)
    return bits


def dhash64_hamming(a: int, b: int) -> int:
    """Return Hamming distance (0..64) between two signed/unsigned 64-bit dHashes."""
    ua = a & ((1 << 64) - 1)
    ub = b & ((1 << 64) - 1)
    return (ua ^ ub).bit_count()


def compute_dhash64_from_bytes(img_bytes: bytes) -> int:
    """Compute 64-bit dHash from encoded JPEG/PNG/WebP bytes."""
    with Image.open(io.BytesIO(img_bytes)) as im:
        im = ImageOps.exif_transpose(im)
        return compute_dhash64_from_image(im)


def compute_dhash64_from_file(path: Path) -> int:
    """Compute 64-bit dHash quickly from an image file using draft shrink-on-decode."""
    with Image.open(path) as im:
        try:
            im.draft("RGB", (256, 256))
        except Exception:
            pass
        im = ImageOps.exif_transpose(im)
        return compute_dhash64_from_image(im)


def render_fast_preview_jpeg(
    src_path: Path,
    dest_path: Path,
    max_edge: int = 1600,
    quality: int = 86,
) -> Tuple[bool, int]:
    """
    Generate an EXIF-transposed RGB JPEG preview as fast as possible.
    Uses pyvips if available, else Pillow `im.draft('RGB', (max_edge, max_edge))`
    which performs libjpeg DCT shrink-on-decode (~3.5x faster than full decode).
    Returns (success, dhash64).
    """
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest_path.with_suffix(".tmp.jpg")

    if HAS_PYVIPS and pyvips is not None:
        try:
            vimg = pyvips.Image.thumbnail(str(src_path), max_edge, height=max_edge, auto_rotate=True)
            vimg.jpegsave(str(tmp_path), Q=quality, strip=True, optimize_coding=True)
            os.replace(tmp_path, dest_path)
            dhash = compute_dhash64_from_file(dest_path)
            return True, dhash
        except Exception:
            if tmp_path.exists():
                try:
                    tmp_path.unlink()
                except Exception:
                    pass

    try:
        with Image.open(src_path) as im:
            ext_low = src_path.suffix.lower()
            if ext_low in (".jpg", ".jpeg"):
                try:
                    im.draft("RGB", (max_edge, max_edge))
                except Exception:
                    pass
            im = ImageOps.exif_transpose(im)
            if im.mode not in ("RGB", "L"):
                im = im.convert("RGB")
            elif im.mode == "L":
                im = im.convert("RGB")
            im.thumbnail((max_edge, max_edge), Image.Resampling.BICUBIC)
            dhash = compute_dhash64_from_image(im)
            im.save(tmp_path, format="JPEG", quality=quality, optimize=False)
        os.replace(tmp_path, dest_path)
        return True, dhash
    except Exception:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except Exception:
                pass
        return False, 0
