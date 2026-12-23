#!/usr/bin/env python3
"""
MediaTagEngine - Non-destructive XMP sidecar tagger, folder-anchored time
calibrator, device/source/stage classifier, and local NVMe SQLite + thumbnail
indexer for LAN SMB media and document libraries.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import json
import os
import re
import sqlite3
import subprocess
import sys
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

try:
    from PIL import Image, ImageDraw, ImageOps, ExifTags
except ImportError:
    Image = None  # type: ignore

try:
    import pymupdf as fitz  # PyMuPDF
except ImportError:
    try:
        import fitz  # type: ignore
    except ImportError:
        fitz = None  # type: ignore


from config_manager import APP_DATA_DIR as APP_DIR, CACHE_DIR, CONFIG_PATH, load_config
THUMB_DIR = CACHE_DIR / "thumbs"
DB_PATH = CACHE_DIR / "mediahub.db"

IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".webp", ".bmp", ".tif", ".tiff", ".heic", ".heif", ".gif"}
RAW_EXTS = {".arw", ".raf", ".nef", ".cr2", ".cr3", ".dng", ".orf", ".rw2", ".srw"}
VIDEO_EXTS = {".mp4", ".mov", ".mkv", ".avi", ".mts", ".m2ts", ".m4v", ".webm", ".ts", ".flv", ".wmv"}
AUDIO_EXTS = {".mp3", ".flac", ".wav", ".aac", ".m4a", ".ogg", ".opus"}
PDF_EXTS = {".pdf"}
SHEET_EXTS = {".xlsx", ".xls", ".csv", ".ods"}
DOC_EXTS = {".docx", ".doc", ".rtf", ".txt", ".md", ".odt"}
SLIDE_EXTS = {".pptx", ".ppt", ".key", ".odp"}
PROJECT_EXTS = {".psd", ".psb", ".blend", ".prproj", ".drp", ".lrcat", ".aep", ".srt", ".ass", ".cube", ".xmp_preset"}
ARCHIVE_EXTS = {".zip", ".7z", ".rar", ".tar", ".gz"}

ALL_SUPPORTED_EXTS = (
    IMAGE_EXTS | RAW_EXTS | VIDEO_EXTS | AUDIO_EXTS
    | PDF_EXTS | SHEET_EXTS | DOC_EXTS | SLIDE_EXTS | PROJECT_EXTS | ARCHIVE_EXTS
)

# Ignored system or sidecar files
IGNORED_EXTS = {".xmp", ".ini", ".db", ".tmp", ".lnk", ".ds_store", ".xml", ".thm", ".bim"}
IGNORED_DIR_NAMES = {".git", "$recycle.bin", "system volume information", "@eadir", ".preview", ".mediahub_trash"}

_DEV_FOLDER_CACHE: Tuple[float, Dict[str, str]] = (-1.0, {})


def _get_known_device_folders() -> Dict[str, str]:
    """Cached accessor for known_device_folders to avoid 270k disk reads during scans."""
    global _DEV_FOLDER_CACHE
    try:
        mt = CONFIG_PATH.stat().st_mtime if CONFIG_PATH.exists() else 0.0
    except OSError:
        mt = 0.0
    if _DEV_FOLDER_CACHE[0] == mt:
        return _DEV_FOLDER_CACHE[1]
    data = load_config().get("known_device_folders", {})
    if not isinstance(data, dict):
        data = {}
    _DEV_FOLDER_CACHE = (mt, data)
    return data

# Known city / region dictionary for automatic Location extraction from folder names
LOCATION_DICT: Dict[str, str] = {
    "上海": "Location/中国/上海",
    "武汉": "Location/中国/湖北/武汉",
    "江夏": "Location/中国/湖北/武汉",
    "阳新": "Location/中国/湖北/黄石",
    "襄阳": "Location/中国/湖北/襄阳",
    "杭州": "Location/中国/浙江/杭州",
    "南京": "Location/中国/江苏/南京",
    "金陵": "Location/中国/江苏/南京",
    "北京": "Location/中国/北京",
    "成都": "Location/中国/四川/成都",
    "川西": "Location/中国/四川/川西",
    "青岛": "Location/中国/山东/青岛",
    "郑州": "Location/中国/河南/郑州",
    "许昌": "Location/中国/河南/许昌",
    "开封": "Location/中国/河南/开封",
    "昆明": "Location/中国/云南/昆明",
    "丽江": "Location/中国/云南/丽江",
    "广州": "Location/中国/广东/广州",
    "深圳": "Location/中国/广东/深圳",
    "日本": "Location/日本",
    "东京": "Location/日本/东京",
    "大阪": "Location/日本/大阪",
    "京都": "Location/日本/京都",
}

# Chinese holiday month/day defaults for folders like "23年国庆"
HOLIDAY_MONTH_DAY: Dict[str, Tuple[int, int, int]] = {
    "元旦": (1, 1, 3),
    "跨年": (1, 1, 2),
    "春节": (2, 1, 15),
    "过年": (2, 1, 15),
    "清明": (4, 4, 3),
    "五一": (5, 1, 5),
    "劳动节": (5, 1, 5),
    "端午": (6, 1, 10),
    "中秋": (9, 15, 10),
    "国庆": (10, 1, 7),
}

# Common phone screen physical widths (for screenshot heuristics)
PHONE_SCREEN_WIDTHS = {1080, 1170, 1179, 1200, 1220, 1240, 1260, 1264, 1280, 1290, 1320, 1440}

# Reset / corrupted default dates from drained camera RTC
RESET_DATES = [
    datetime(2018, 1, 1),
    datetime(2019, 1, 1),
    datetime(2020, 1, 1),
    datetime(2000, 1, 1),
    datetime(1980, 1, 1),
    datetime(1970, 1, 1),
]


def find_binary(name: str) -> Optional[str]:
    """Locate ffmpeg, ffprobe, or exiftool in PATH or WinGet locations."""
    import shutil
    found = shutil.which(name)
    if found:
        return found
    candidates = [
        Path(r"C:\Program Files\WinGet\Links") / f"{name}.exe",
        Path(r"C:\Program Files\digiKam") / f"{name}.exe",
        Path(r"C:\Program Files\ExifTool") / f"{name}.exe",
        Path(os.environ.get("LOCALAPPDATA", "")) / "Microsoft" / "WinGet" / "Links" / f"{name}.exe",
    ]
    for c in candidates:
        if c.exists():
            return str(c)
    for root in [Path(r"C:\Program Files\WinGet\Packages"), Path(os.environ.get("LOCALAPPDATA", "")) / "Microsoft" / "WinGet" / "Packages"]:
        if root.exists():
            for match in root.rglob(f"{name}.exe"):
                return str(match)
    return None


FFMPEG_BIN = find_binary("ffmpeg")
FFPROBE_BIN = find_binary("ffprobe")
EXIFTOOL_BIN = find_binary("exiftool")


def natural_sort_key(text: str) -> List[Any]:
    return [int(tok) if tok.isdigit() else tok.lower() for tok in re.split(r"(\d+)", text)]


def parse_folder_date_anchor(path: Path) -> Optional[Tuple[datetime, datetime, str]]:
    """
    Parse authoritative date window (start_dt, end_dt, source_segment) from folder path.
    Walks from deepest parent up to root, combining year context when needed.
    """
    parts = [p for p in path.parent.parts if p and not p.endswith(":\\")]
    context_year: Optional[int] = None
    context_month: Optional[int] = None

    # First pass top-down to capture year/month context
    for seg in parts:
        m_y = re.fullmatch(r"(20[1-3]\d)", seg)
        if m_y:
            context_year = int(m_y.group(1))
            continue
        m_ym = re.match(r"^(20[1-3]\d)(0[1-9]|1[0-2])(?:\D|$)", seg)
        if m_ym:
            context_year = int(m_ym.group(1))
            context_month = int(m_ym.group(2))
            continue
        m_yr_prefix = re.search(r"(?:^|\D)(20[1-3]\d)[_\-\.]", seg)
        if m_yr_prefix:
            context_year = int(m_yr_prefix.group(1))

    # Second pass bottom-up to find the most specific date anchor
    for seg in reversed(parts):
        # 1. YYYYMMDD-MMDD (e.g., 20250528-0608_...)
        m = re.search(r"(?:^|\D)(20[1-3]\d)(0[1-9]|1[0-2])([0-3]\d)-(0[1-9]|1[0-2])([0-3]\d)(?:\D|$)", seg)
        if m:
            y, m1, d1, m2, d2 = map(int, m.groups())
            try:
                s = datetime(y, m1, d1)
                e = datetime(y if m2 >= m1 else y + 1, m2, d2, 23, 59, 59)
                return s, e, seg
            except ValueError:
                pass

        # 2. YYYYMMDD-DD (e.g., 20240713-14_...)
        m = re.search(r"(?:^|\D)(20[1-3]\d)(0[1-9]|1[0-2])([0-3]\d)-([0-3]\d)(?:\D|$)", seg)
        if m:
            y, mo, d1, d2 = map(int, m.groups())
            try:
                s = datetime(y, mo, d1)
                e = datetime(y, mo, d2, 23, 59, 59)
                return s, e, seg
            except ValueError:
                pass

        # 3. YYYY.M.D-D or YYYY-MM-DD or YYYY.MM.DD (e.g., 2024.11.2-3, 2026-05-04, 2022.05.01)
        m = re.search(r"(?:^|\D)(20[1-3]\d)[.\-_](\d{1,2})[.\-_](\d{1,2})(?:-(\d{1,2}))?(?:\D|$)", seg)
        if m:
            y, mo, d1 = int(m.group(1)), int(m.group(2)), int(m.group(3))
            d2 = int(m.group(4)) if m.group(4) else d1
            try:
                s = datetime(y, mo, d1)
                e = datetime(y, mo, d2, 23, 59, 59)
                return s, e, seg
            except ValueError:
                pass

        # 4. YYYYMMDD (e.g., 20240601_..., CLIP_20260207)
        m = re.search(r"(?:^|\D)(20[1-3]\d)(0[1-9]|1[0-2])([0-3]\d)(?:\D|$)", seg)
        if m:
            y, mo, d = map(int, m.groups())
            try:
                s = datetime(y, mo, d)
                return s, s + timedelta(hours=23, minutes=59, seconds=59), seg
            except ValueError:
                pass

        # 5. YYMMDD (e.g., 261128)
        m = re.fullmatch(r"([1-3]\d)(0[1-9]|1[0-2])([0-3]\d)", seg)
        if m:
            y, mo, d = 2000 + int(m.group(1)), int(m.group(2)), int(m.group(3))
            try:
                s = datetime(y, mo, d)
                return s, s + timedelta(hours=23, minutes=59, seconds=59), seg
            except ValueError:
                pass

        # 6. MMDD-MMDD (e.g., 0501-0503 under 202505)
        if context_year:
            m = re.search(r"(?:^|\D)(0[1-9]|1[0-2])([0-3]\d)-(0[1-9]|1[0-2])([0-3]\d)(?:\D|$)", seg)
            if m:
                m1, d1, m2, d2 = map(int, m.groups())
                try:
                    s = datetime(context_year, m1, d1)
                    e = datetime(context_year if m2 >= m1 else context_year + 1, m2, d2, 23, 59, 59)
                    return s, e, seg
                except ValueError:
                    pass

            # MMDD standalone (e.g., 1115, 1212)
            m = re.fullmatch(r"(0[1-9]|1[0-2])([0-3]\d)", seg)
            if m:
                mo, d = int(m.group(1)), int(m.group(2))
                try:
                    s = datetime(context_year, mo, d)
                    return s, s + timedelta(hours=23, minutes=59, seconds=59), seg
                except ValueError:
                    pass

        # 7. Chinese year + holiday or month (e.g., 23年国庆, 2024年5月)
        m = re.search(r"(?:(20)?([1-3]\d))年(\d{1,2})月(?:(\d{1,2})[日号])?", seg)
        if m:
            y = 2000 + int(m.group(2))
            mo = int(m.group(3))
            d = int(m.group(4)) if m.group(4) else 1
            try:
                s = datetime(y, mo, d)
                e = s + timedelta(days=0 if m.group(4) else 28, hours=23, minutes=59, seconds=59)
                return s, e, seg
            except ValueError:
                pass

        m_hol = re.search(r"(?:(20)?([1-3]\d))年([^\d_\-/\\]{2,4})", seg)
        if m_hol:
            y = 2000 + int(m_hol.group(2))
            for h_key, (hm, hd, span) in HOLIDAY_MONTH_DAY.items():
                if h_key in m_hol.group(3):
                    s = datetime(y, hm, hd)
                    return s, s + timedelta(days=span - 1, hours=23, minutes=59, seconds=59), seg

        # 8. YYYYMM-MM (e.g., 202601-05)
        m = re.search(r"(?:^|\D)(20[1-3]\d)(0[1-9]|1[0-2])-(0[1-9]|1[0-2])(?:\D|$)", seg)
        if m:
            y, m1, m2 = map(int, m.groups())
            try:
                s = datetime(y, m1, 1)
                e = datetime(y, m2, 28, 23, 59, 59)
                return s, e, seg
            except ValueError:
                pass

        # 9. YYYYMM (e.g., 202505)
        m = re.fullmatch(r"(20[1-3]\d)(0[1-9]|1[0-2])", seg)
        if m:
            y, mo = int(m.group(1)), int(m.group(2))
            s = datetime(y, mo, 1)
            e = datetime(y, mo, 28, 23, 59, 59)
            return s, e, seg

    if context_year:
        s = datetime(context_year, context_month or 1, 1)
        e = datetime(context_year, context_month or 12, 28, 23, 59, 59)
        return s, e, str(context_year)
    return None


def is_reset_or_corrupt_dt(dt: Optional[datetime]) -> bool:
    if dt is None:
        return True
    if dt.year < 2005 or dt.year > 2030:
        return True
    for rdt in RESET_DATES:
        if abs((dt - rdt).total_seconds()) <= 7 * 86400:
            return True
    return False


def parse_mmexport_timestamp(filename: str) -> Optional[datetime]:
    """Recover exact save timestamp from WeChat mmexport<13-digit-ms>.* filenames."""
    m = re.search(r"mmexport(\d{13})", filename, re.IGNORECASE)
    if m:
        ms = int(m.group(1))
        if 1262304000000 <= ms <= 1924905600000:
            return datetime.fromtimestamp(ms / 1000.0)
    return None


def extract_image_metadata(path: Path) -> Dict[str, Any]:
    meta: Dict[str, Any] = {}
    if Image is None:
        return meta
    try:
        with Image.open(path) as im:
            meta["width"], meta["height"] = im.size
            exif = im.getexif()
            if exif:
                tag_map = {ExifTags.TAGS.get(k, str(k)): v for k, v in exif.items()}
                # Also read ExifIFD (34665) for ExposureTime, FNumber, ISOSpeedRatings, DateTimeOriginal
                try:
                    exif_ifd = exif.get_ifd(0x8769)
                    for k, v in exif_ifd.items():
                        tag_map[ExifTags.TAGS.get(k, str(k))] = v
                except Exception:
                    pass
                meta["make"] = str(tag_map.get("Make", "")).strip()
                meta["model"] = str(tag_map.get("Model", "")).strip()
                meta["software"] = str(tag_map.get("Software", "")).strip()
                meta["has_optical_exif"] = sum(
                    1 for k in ("ExposureTime", "FNumber", "ISOSpeedRatings", "PhotographicSensitivity", "FocalLength")
                    if k in tag_map and tag_map[k] is not None
                ) >= 2
                dt_str = tag_map.get("DateTimeOriginal") or tag_map.get("DateTimeDigitized") or tag_map.get("DateTime")
                if isinstance(dt_str, str):
                    for fmt in ("%Y:%m:%d %H:%M:%S", "%Y-%m-%d %H:%M:%S"):
                        try:
                            meta["embedded_dt"] = datetime.strptime(dt_str.strip()[:19], fmt)
                            break
                        except ValueError:
                            pass
    except Exception:
        pass
    return meta


def extract_video_metadata(path: Path) -> Dict[str, Any]:
    meta: Dict[str, Any] = {}
    if not FFPROBE_BIN:
        return meta
    try:
        cmd = [
            FFPROBE_BIN, "-v", "error",
            "-show_entries", "format=duration,size:format_tags=creation_time,major_brand,com.apple.quicktime.make,com.apple.quicktime.model:stream=codec_type,codec_name,width,height,pix_fmt",
            "-of", "json", str(path)
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
        if res.returncode == 0 and res.stdout.strip():
            data = json.loads(res.stdout)
            fmt = data.get("format", {})
            ftags = fmt.get("tags", {}) or {}
            meta["major_brand"] = str(ftags.get("major_brand", "")).strip()
            meta["make"] = str(ftags.get("com.apple.quicktime.make", "")).strip()
            meta["model"] = str(ftags.get("com.apple.quicktime.model", "")).strip()
            ct = ftags.get("creation_time")
            if isinstance(ct, str) and len(ct) >= 19:
                try:
                    # creation_time is usually UTC ISO8601; convert to local naive
                    dt_utc = datetime.strptime(ct[:19], "%Y-%m-%dT%H:%M:%S")
                    local_offset = datetime.now().astimezone().utcoffset() or timedelta(0)
                    meta["embedded_dt"] = dt_utc + local_offset
                except ValueError:
                    pass
            for st in data.get("streams", []):
                if st.get("codec_type") == "video":
                    meta["width"] = int(st.get("width") or 0)
                    meta["height"] = int(st.get("height") or 0)
                    meta["pix_fmt"] = str(st.get("pix_fmt") or "")
                    meta["codec"] = str(st.get("codec_name") or "")
                    break
    except Exception:
        pass
    return meta


def classify_file(path: Path, meta: Dict[str, Any]) -> Tuple[Set[str], str]:
    """
    Assign multi-dimensional hierarchical tags:
      Content/*, Device/相机|手机/*, Source/*, Stage/*, Location/*
    Returns (tags_set, primary_kind).
    """
    tags: Set[str] = set()
    ext = path.suffix.lower()
    full_str = str(path)
    full_lower = full_str.lower()
    name_lower = path.name.lower()
    parts_lower = [p.lower() for p in path.parts]

    # 1. Content/* dimension
    if ext in RAW_EXTS:
        primary_kind = "photo"
        tags.add("Content/图像/RAW")
    elif ext in IMAGE_EXTS:
        primary_kind = "photo"
        if ext in (".jpg", ".jpeg"):
            tags.add("Content/图像/JPG")
        elif ext == ".png":
            tags.add("Content/图像/PNG")
        elif ext in (".heic", ".heif"):
            tags.add("Content/图像/HEIC")
        elif ext == ".gif":
            tags.add("Content/图像/动图")
        else:
            tags.add("Content/图像/其他")
    elif ext in VIDEO_EXTS:
        primary_kind = "video"
        tags.add("Content/视频")
        if meta.get("pix_fmt") == "yuv422p10le":
            tags.add("Content/视频/4K-10bit-422")
    elif ext in AUDIO_EXTS:
        primary_kind = "audio"
        tags.add("Content/音频")
    elif ext in PDF_EXTS:
        primary_kind = "document"
        tags.add("Content/文档资料/PDF")
    elif ext in SHEET_EXTS:
        primary_kind = "document"
        tags.add("Content/文档资料/电子表格")
    elif ext in DOC_EXTS:
        primary_kind = "document"
        tags.add("Content/文档资料/文字文档")
    elif ext in SLIDE_EXTS:
        primary_kind = "document"
        tags.add("Content/文档资料/演示文稿")
    elif ext in PROJECT_EXTS:
        primary_kind = "project"
        tags.add("Content/文档资料/工程与设计")
    elif ext in ARCHIVE_EXTS:
        primary_kind = "archive"
        tags.add("Content/文档资料/压缩包")
    else:
        primary_kind = "other"
        tags.add("Content/其他")

    # 2. Device/* dimension (with Camera / Phone parent roll-up!)
    make_model = f"{meta.get('make', '')} {meta.get('model', '')}".lower()
    is_camera = False
    is_phone = False

    if (
        "sony" in make_model
        or "ilce" in make_model
        or "zv-" in make_model
        or meta.get("major_brand", "").upper() == "XAVC"
        or any(k in parts_lower for k in ("sony", "m4root", "imaging edge mobile"))
        or re.search(r"clip_\d{6,8}", full_lower)
    ):
        tags.add("Device/相机/Sony")
        is_camera = True
    elif (
        "fuji" in make_model
        or any("fuji" in p for p in parts_lower)
        or name_lower.startswith("dscf")
        or ext == ".raf"
    ):
        tags.add("Device/相机/Fujifilm")
        is_camera = True
    elif (
        "nikon" in make_model
        or any("nz_30" in p or "nikon" in p for p in parts_lower)
        or ext == ".nef"
    ):
        tags.add("Device/相机/Nikon")
        is_camera = True
    elif (
        "dji" in make_model
        or any("dji" in p for p in parts_lower)
        or name_lower.startswith("dji_")
    ):
        tags.add("Device/相机/DJI")
        is_camera = True
    elif "canon" in make_model or "leica" in make_model or "panasonic" in make_model or ext in RAW_EXTS:
        tags.add("Device/相机/其他相机")
        is_camera = True

    if not is_camera:
        cfg_dev = _get_known_device_folders()
        for key_sub, dev_tag in cfg_dev.items():
            if key_sub and key_sub.lower() in full_lower:
                tags.add(dev_tag)
                if "手机" in dev_tag or "phone" in dev_tag.lower():
                    is_phone = True
        if not is_phone:
            if "iphone" in full_lower or "apple" in make_model:
                tags.add("Device/手机/iPhone")
                is_phone = True
            elif "xiaomi" in full_lower or "xiaomi" in make_model or "redmi" in make_model:
                tags.add("Device/手机/Xiaomi")
                is_phone = True
            elif "oneplus" in full_lower or "oneplus" in make_model:
                tags.add("Device/手机/OnePlus")
                is_phone = True
            elif any(k in make_model for k in ("oppo", "vivo", "huawei", "samsung", "pixel", "honor")):
                tags.add("Device/手机/其他手机")
                is_phone = True
            elif primary_kind in ("document", "project", "archive"):
                tags.add("Device/电脑与办公")

    # 3. Source/* dimension (Optical Shot vs Screenshot vs App Saved vs Office)
    if primary_kind in ("document", "project", "archive"):
        tags.add("Source/办公产出")
    elif is_camera:
        tags.add("Source/光学实拍")
    elif primary_kind in ("photo", "video"):
        w, h = int(meta.get("width") or 0), int(meta.get("height") or 0)
        is_screenshot = (
            any(k in parts_lower for k in ("screenshot", "screenshots", "截屏"))
            or any(name_lower.startswith(p) for p in ("screenshot", "screen_", "截屏", "屏幕截图"))
            or (
                not meta.get("has_optical_exif")
                and ext == ".png"
                and (w in PHONE_SCREEN_WIDTHS or h in PHONE_SCREEN_WIDTHS)
                and max(w, h) / max(1, min(w, h)) >= 1.8
            )
        )
        is_weixin = (
            any("weixin" in p or "wechat" in p for p in parts_lower)
            or name_lower.startswith(("mmexport", "wx_camera_", "micromsg"))
        )
        is_qq = any(p in ("qq", "qqimage") or "qq_images" in p for p in parts_lower)
        is_social = any(
            p in ("bili", "douyin", "twitter", "weibointl_image", "heybox", "heybox(1)",
                  "coolmarket", "tiebalite", "qwendownloads",
                  "download", "dlmanager", "save_image", "share", "alipay", "dianping", "meituan", "maoyan")
            for p in parts_lower
        )

        if is_screenshot:
            tags.add("Source/屏幕截图")
        elif is_weixin:
            tags.add("Source/应用存图/微信")
        elif is_qq:
            tags.add("Source/应用存图/QQ")
        elif is_social:
            tags.add("Source/应用存图/社媒与网络")
        elif meta.get("has_optical_exif") or any(p == "camera" for p in parts_lower) or name_lower.startswith(("img_", "vid_", "pxl_")):
            tags.add("Source/光学实拍")
        elif is_phone:
            tags.add("Source/应用存图/其他存图")

    # 4. Stage/* dimension (Raw / Selected / Final / Project / Send-Derived)
    if "send" in parts_lower or name_lower.endswith("_send.mp4") or "proxy" in parts_lower:
        tags.add("Stage/派生分享")
    elif primary_kind == "project" or any("工程" in p for p in parts_lower):
        tags.add("Stage/伴随与工程")
    elif (
        any(k in full_lower for k in ("[chu]", "成片", "精修", "修图", "成品", "像素蛋糕", "导出", "final", "output"))
    ):
        tags.add("Stage/成片")
    elif any(k in full_lower for k in ("选片", "初选", "挑片", "待修", "select")):
        tags.add("Stage/选片")
    elif (
        is_camera
        or any(k in parts_lower for k in ("原片", "dcim", "m4root", "clip", "camera"))
        or ext in RAW_EXTS
    ):
        tags.add("Stage/原片")

    # 5. Location/* from folder path keywords
    for loc_key, loc_tag in LOCATION_DICT.items():
        if loc_key in full_str:
            tags.add(loc_tag)
    pass

    # 6. Generic study / course folder heuristic
    if "class" in parts_lower or "course" in parts_lower or "录播" in full_str:
        tags.add("Subject/学习课程")

    return tags, primary_kind


def read_existing_xmp_tags(xmp_path: Path) -> Set[str]:
    """Read existing hierarchical and digiKam tags from an XMP sidecar so user manual tags are preserved."""
    tags: Set[str] = set()
    if not xmp_path.exists():
        return tags
    try:
        tree = ET.parse(xmp_path)
        root = tree.getroot()
        for parent in root.iter():
            parent_local = parent.tag.split("}")[-1]
            is_tags_container = parent_local in ("TagsList", "hierarchicalSubject")
            if is_tags_container:
                for elem in parent.iter():
                    if elem.tag.split("}")[-1] == "li" and elem.text and elem.text.strip():
                        t = elem.text.strip().replace("|", "/").strip("/")
                        if t:
                            tags.add(t)
        if not tags:
            for elem in root.iter():
                if elem.tag.split("}")[-1] == "li" and elem.text and elem.text.strip():
                    t = elem.text.strip().replace("|", "/").strip("/")
                    if "/" in t:
                        tags.add(t)
    except Exception:
        pass
    return tags


def write_xmp_sidecar(
    xmp_path: Path,
    tags: Set[str],
    calibrated_dt: Optional[datetime] = None,
    rating: Optional[int] = None,
    color_label: Optional[str] = None,
) -> None:
    """
    Write standard digiKam / XnView MP / Lightroom compatible XMP sidecar file.
    Writes lr:hierarchicalSubject, digiKam:TagsList, dc:subject, xmp:Rating, and xmp:Label.
    """
    sorted_tags = sorted(tags)
    flat_leaves = sorted({t.split("/")[-1] for t in sorted_tags if t})

    def xml_esc(s: str) -> str:
        return (
            s.replace("&", "&amp;")
            .replace("<", "&lt;")
            .replace(">", "&gt;")
            .replace('"', "&quot;")
        )

    dt_attrs = ""
    if calibrated_dt:
        iso_dt = calibrated_dt.astimezone().isoformat(timespec="seconds")
        dt_attrs = f'\n      xmp:CreateDate="{iso_dt}"\n      exif:DateTimeOriginal="{iso_dt}"'

    rating_attr = f'\n      xmp:Rating="{rating}"' if rating is not None else ""
    _label_map = {"red": "Red", "yellow": "Yellow", "green": "Green", "blue": "Blue", "purple": "Purple"}
    clean_lbl = _label_map.get((color_label or "").strip().lower(), "")
    label_attr = f'\n      xmp:Label="{clean_lbl}"' if clean_lbl else ""

    dc_items = "\n".join(f"          <rdf:li>{xml_esc(leaf)}</rdf:li>" for leaf in flat_leaves)
    lr_items = "\n".join(f"          <rdf:li>{xml_esc(t.replace('/', '|'))}</rdf:li>" for t in sorted_tags)
    dk_items = "\n".join(f"          <rdf:li>{xml_esc(t)}</rdf:li>" for t in sorted_tags)

    content = f"""<?xml version="1.0" encoding="UTF-8"?>
<x:xmpmeta xmlns:x="adobe:ns:meta/" x:xmptk="MediaTagEngine 1.0">
  <rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#">
    <rdf:Description rdf:about=""
      xmlns:dc="http://purl.org/dc/elements/1.1/"
      xmlns:lr="http://ns.adobe.com/lightroom/1.0/"
      xmlns:digiKam="http://www.digikam.org/ns/1.0/"
      xmlns:xmp="http://ns.adobe.com/xap/1.0/"
      xmlns:exif="http://ns.adobe.com/exif/1.0/"{dt_attrs}{rating_attr}{label_attr}>
      <dc:subject>
        <rdf:Bag>
{dc_items}
        </rdf:Bag>
      </dc:subject>
      <lr:hierarchicalSubject>
        <rdf:Bag>
{lr_items}
        </rdf:Bag>
      </lr:hierarchicalSubject>
      <digiKam:TagsList>
        <rdf:Seq>
{dk_items}
        </rdf:Seq>
      </digiKam:TagsList>
    </rdf:Description>
  </rdf:RDF>
</x:xmpmeta>
"""
    xmp_path.write_text(content, encoding="utf-8")


def extract_raw_preview_bytes(src: Path) -> Optional[bytes]:
    """Extract embedded JPEG preview from camera RAW (.ARW/.RAF/.NEF/.CR3/.DNG) via ExifTool."""
    if not EXIFTOOL_BIN:
        return None
    for tag in ("-PreviewImage", "-JpgFromRaw", "-ThumbnailImage"):
        try:
            res = subprocess.run(
                [EXIFTOOL_BIN, "-b", tag, str(src)],
                capture_output=True,
                timeout=15,
            )
            if res.returncode == 0 and len(res.stdout) > 2048 and res.stdout[:2] == b"\xff\xd8":
                return res.stdout
        except Exception:
            continue
    return None


def generate_thumbnail(src: Path, primary_kind: str) -> Optional[str]:
    """Generate a compact 400px JPG thumbnail on local NVMe SSD."""
    THUMB_DIR.mkdir(parents=True, exist_ok=True)
    key = hashlib.md5(str(src).encode("utf-8")).hexdigest()
    thumb_path = THUMB_DIR / f"{key}.jpg"
    if thumb_path.exists():
        return thumb_path.name

    try:
        ext = src.suffix.lower()
        if primary_kind == "photo" and Image is not None and ext in IMAGE_EXTS:
            with Image.open(src) as im:
                if ext in (".jpg", ".jpeg"):
                    try:
                        im.draft("RGB", (400, 400))
                    except Exception:
                        pass
                im = ImageOps.exif_transpose(im)
                im.thumbnail((400, 400))
                if im.mode not in ("RGB", "L"):
                    im = im.convert("RGB")
                im.save(thumb_path, "JPEG", quality=80)
                return thumb_path.name

        if primary_kind == "photo" and Image is not None and ext in RAW_EXTS:
            raw_bytes = extract_raw_preview_bytes(src)
            if raw_bytes:
                with Image.open(io.BytesIO(raw_bytes)) as im:
                    im = ImageOps.exif_transpose(im)
                    im.thumbnail((400, 400))
                    if im.mode not in ("RGB", "L"):
                        im = im.convert("RGB")
                    im.save(thumb_path, "JPEG", quality=80)
                    return thumb_path.name

        if primary_kind == "video" and FFMPEG_BIN:
            cmd = [
                FFMPEG_BIN, "-hide_banner", "-loglevel", "error", "-y",
                "-ss", "00:00:01", "-i", str(src),
                "-frames:v", "1", "-vf", "scale='if(gte(iw,ih),400,-2)':'if(gte(iw,ih),-2,400)'",
                str(thumb_path)
            ]
            subprocess.run(cmd, timeout=15, capture_output=True)
            if thumb_path.exists():
                return thumb_path.name

        if src.suffix.lower() == ".pdf" and fitz is not None:
            doc = fitz.open(str(src))
            if len(doc) > 0:
                pix = doc[0].get_pixmap(matrix=fitz.Matrix(0.5, 0.5))
                pix.save(str(thumb_path))
                doc.close()
                return thumb_path.name
            doc.close()

        if Image is not None and primary_kind in ("document", "project", "archive", "audio"):
            img = Image.new("RGB", (320, 240), (45, 48, 56))
            draw = ImageDraw.Draw(img)
            ext_label = src.suffix.upper().lstrip(".") or "FILE"
            draw.rectangle([20, 20, 300, 220], outline=(95, 130, 200), width=3)
            draw.text((40, 95), f"[{ext_label}]", fill=(230, 235, 245))
            draw.text((40, 135), src.name[:26], fill=(175, 185, 200))
            img.save(thumb_path, "JPEG", quality=82)
            return thumb_path.name
    except Exception:
        return None
    return None


def init_db() -> sqlite3.Connection:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(DB_PATH))
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS assets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            path TEXT UNIQUE NOT NULL,
            filename TEXT NOT NULL,
            dir_path TEXT NOT NULL,
            ext TEXT NOT NULL,
            primary_kind TEXT NOT NULL,
            size_bytes INTEGER NOT NULL,
            mtime REAL NOT NULL,
            capture_time TEXT NOT NULL,
            time_calibrated INTEGER NOT NULL DEFAULT 0,
            rating INTEGER NOT NULL DEFAULT 0,
            thumb_name TEXT,
            tags_json TEXT NOT NULL
        );
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS asset_tags (
            asset_id INTEGER NOT NULL,
            tag TEXT NOT NULL,
            PRIMARY KEY (asset_id, tag),
            FOREIGN KEY (asset_id) REFERENCES assets(id) ON DELETE CASCADE
        );
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_asset_tags_tag ON asset_tags(tag);")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_assets_time ON assets(capture_time);")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_assets_kind ON assets(primary_kind);")
    conn.commit()
    return conn


def upsert_asset(
    conn: sqlite3.Connection,
    path: Path,
    primary_kind: str,
    size_bytes: int,
    mtime: float,
    capture_dt: datetime,
    time_calibrated: bool,
    tags: Set[str],
    thumb_name: Optional[str],
) -> None:
    sorted_tags = sorted(tags)
    inferred_rating = 0
    for t in sorted_tags:
        if t.startswith("Rating/") and t.endswith("星"):
            try:
                rv = int(t[7:-1])
                if 1 <= rv <= 5:
                    inferred_rating = rv
            except ValueError:
                pass
    cur = conn.cursor()
    cur.execute(
        """
        INSERT INTO assets (path, filename, dir_path, ext, primary_kind, size_bytes, mtime, capture_time, time_calibrated, rating, thumb_name, tags_json)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(path) DO UPDATE SET
            primary_kind=excluded.primary_kind,
            size_bytes=excluded.size_bytes,
            mtime=excluded.mtime,
            capture_time=excluded.capture_time,
            time_calibrated=excluded.time_calibrated,
            rating=CASE WHEN assets.rating > 0 THEN assets.rating ELSE excluded.rating END,
            thumb_name=COALESCE(excluded.thumb_name, assets.thumb_name),
            tags_json=excluded.tags_json
        """,
        (
            str(path),
            path.name,
            str(path.parent),
            path.suffix.lower(),
            primary_kind,
            size_bytes,
            mtime,
            capture_dt.strftime("%Y-%m-%d %H:%M:%S"),
            1 if time_calibrated else 0,
            inferred_rating,
            thumb_name,
            json.dumps(sorted_tags, ensure_ascii=False),
        ),
    )
    cur.execute("SELECT id FROM assets WHERE path = ?", (str(path),))
    asset_id = cur.fetchone()[0]
    cur.execute("DELETE FROM asset_tags WHERE asset_id = ?", (asset_id,))
    # Insert both full hierarchical tags and ancestor roll-up prefixes for instant parent filtering!
    expanded: Set[str] = set()
    for t in sorted_tags:
        parts = t.split("/")
        for i in range(1, len(parts) + 1):
            expanded.add("/".join(parts[:i]))
    cur.executemany(
        "INSERT OR IGNORE INTO asset_tags (asset_id, tag) VALUES (?, ?)",
        [(asset_id, t) for t in expanded],
    )


def process_single_file(
    fpath: Path,
    anchor: Optional[Tuple[datetime, datetime, str]],
    calibrated_offset_sec: int,
    write_xmp: bool,
    make_thumbs: bool,
) -> Optional[Dict[str, Any]]:
    try:
        st = fpath.stat()
    except OSError:
        return None

    ext = fpath.suffix.lower()
    meta: Dict[str, Any] = {}
    if ext in IMAGE_EXTS:
        meta = extract_image_metadata(fpath)
    elif ext in VIDEO_EXTS:
        meta = extract_video_metadata(fpath)

    tags, primary_kind = classify_file(fpath, meta)

    embedded_dt: Optional[datetime] = meta.get("embedded_dt")
    if embedded_dt is None:
        embedded_dt = parse_mmexport_timestamp(fpath.name)
    mtime_dt = datetime.fromtimestamp(st.st_mtime)

    needs_calibration = False
    final_dt = embedded_dt or mtime_dt

    if is_reset_or_corrupt_dt(embedded_dt):
        if anchor:
            needs_calibration = True
        elif not is_reset_or_corrupt_dt(mtime_dt):
            final_dt = mtime_dt
    elif anchor:
        anchor_start, anchor_end, _ = anchor
        if embedded_dt < (anchor_start - timedelta(days=30)) or embedded_dt > (anchor_end + timedelta(days=30)):
            needs_calibration = True

    if needs_calibration and anchor:
        anchor_start, _, _ = anchor
        if embedded_dt is not None:
            final_dt = anchor_start.replace(
                hour=embedded_dt.hour,
                minute=embedded_dt.minute,
                second=embedded_dt.second,
            ) + timedelta(seconds=calibrated_offset_sec)
        else:
            final_dt = anchor_start + timedelta(hours=12, seconds=calibrated_offset_sec)
        tags.add("Meta/时间已按目录校准")

    tags.add(f"Time/{final_dt.strftime('%Y')}/{final_dt.strftime('%Y-%m')}")

    xmp_path = Path(f"{fpath}.xmp")
    existing_tags = read_existing_xmp_tags(xmp_path)
    merged_tags = existing_tags | tags

    xmp_ok = False
    if write_xmp:
        try:
            write_xmp_sidecar(
                xmp_path,
                merged_tags,
                calibrated_dt=final_dt if needs_calibration else None,
            )
            xmp_ok = True
        except OSError:
            pass

    thumb_name = generate_thumbnail(fpath, primary_kind) if make_thumbs else None
    return {
        "fpath": fpath,
        "primary_kind": primary_kind,
        "size_bytes": st.st_size,
        "mtime": st.st_mtime,
        "final_dt": final_dt,
        "needs_calibration": needs_calibration,
        "merged_tags": merged_tags,
        "thumb_name": thumb_name,
        "xmp_ok": xmp_ok,
    }


def index_single_file(
    conn: sqlite3.Connection,
    fpath: Path,
    write_xmp: bool = True,
    make_thumbs: bool = True,
) -> Optional[Dict[str, Any]]:
    """Index or re-index a single file on disk into SQLite and return its asset record."""
    anchor = parse_folder_date_anchor(fpath)
    res = process_single_file(fpath, anchor, 0, write_xmp=write_xmp, make_thumbs=make_thumbs)
    if not res:
        return None
    upsert_asset(
        conn,
        res["fpath"],
        res["primary_kind"],
        res["size_bytes"],
        res["mtime"],
        res["final_dt"],
        res["needs_calibration"],
        res["merged_tags"],
        res["thumb_name"],
    )
    row = conn.execute("SELECT id FROM assets WHERE path = ?", (str(fpath),)).fetchone()
    res["id"] = int(row[0]) if row else 0
    return res


def _fast_scandir_walk(
    root: Path,
    max_files: int = 0,
) -> Dict[Path, List[Tuple[Path, Optional[os.stat_result]]]]:
    """Fast os.scandir() traversal reusing DirEntry.stat() to halve SMB stat roundtrips."""
    dir_groups: Dict[Path, List[Tuple[Path, Optional[os.stat_result]]]] = {}
    stack: List[Path] = [root]
    count = 0
    while stack:
        cur = stack.pop()
        subdirs: List[Path] = []
        files_here: List[Tuple[Path, Optional[os.stat_result]]] = []
        try:
            with os.scandir(cur) as it:
                for entry in it:
                    name = entry.name
                    try:
                        if entry.is_dir(follow_symlinks=False):
                            if name.lower() not in IGNORED_DIR_NAMES:
                                subdirs.append(Path(entry.path))
                        elif entry.is_file(follow_symlinks=False):
                            dot = name.rfind(".")
                            ext = name[dot:].lower() if dot >= 0 else ""
                            if ext in IGNORED_EXTS or ext not in ALL_SUPPORTED_EXTS:
                                continue
                            try:
                                st = entry.stat(follow_symlinks=False)
                            except OSError:
                                st = None
                            files_here.append((Path(entry.path), st))
                    except OSError:
                        continue
        except OSError:
            continue

        if files_here:
            files_here.sort(key=lambda pair: natural_sort_key(pair[0].name))
            dir_groups[cur] = files_here
            count += len(files_here)
            if max_files and count >= max_files:
                break
        if subdirs:
            subdirs.sort(key=lambda p: natural_sort_key(p.name), reverse=True)
            stack.extend(subdirs)
    return dir_groups


def scan_directory(
    root: Path,
    write_xmp: bool = True,
    make_thumbs: bool = True,
    max_files: int = 0,
    workers: int = 6,
    force: bool = False,
) -> Dict[str, Any]:
    conn = init_db()
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA cache_size=-131072")
    conn.execute("PRAGMA temp_store=MEMORY")
    stats = {
        "root": str(root),
        "scanned": 0,
        "skipped_existing": 0,
        "xmp_written": 0,
        "time_calibrated": 0,
        "thumbs_ready": 0,
        "by_kind": {},
        "sample_tags": [],
    }

    # Load existing indexed (path -> (size_bytes, mtime, thumb_name)) for fast incremental skip
    existing_map: Dict[str, Tuple[int, float, Optional[str]]] = {}
    if not force:
        for row in conn.execute("SELECT path, size_bytes, mtime, thumb_name FROM assets"):
            existing_map[row[0]] = (row[1], row[2], row[3])

    dir_groups = _fast_scandir_walk(root, max_files=max_files)

    total_discovered = sum(len(v) for v in dir_groups.values())
    print(f"[MediaTagEngine] Discovered {total_discovered} files in {len(dir_groups)} dirs under {root}", flush=True)

    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        for dp, file_entries in dir_groups.items():
            anchor = parse_folder_date_anchor(file_entries[0][0])
            pending_tasks = []
            offset_sec = 0

            for fpath, st_cached in file_entries:
                if max_files and (stats["scanned"] + stats["skipped_existing"] + len(pending_tasks)) >= max_files:
                    break
                fstr = str(fpath)
                if not force and fstr in existing_map:
                    try:
                        st = st_cached if st_cached is not None else fpath.stat()
                        esize, emtime, ethumb = existing_map[fstr]
                        if esize == st.st_size and abs(emtime - st.st_mtime) < 2.0 and (not make_thumbs or (ethumb and (THUMB_DIR / ethumb).exists())):
                            stats["skipped_existing"] += 1
                            continue
                    except OSError:
                        continue
                pending_tasks.append((fpath, offset_sec))
                offset_sec += 10

            if not pending_tasks:
                continue

            futures = [
                pool.submit(process_single_file, fp, anchor, off, write_xmp, make_thumbs)
                for fp, off in pending_tasks
            ]
            for fut in futures:
                res = fut.result()
                if not res:
                    continue
                upsert_asset(
                    conn,
                    res["fpath"],
                    res["primary_kind"],
                    res["size_bytes"],
                    res["mtime"],
                    res["final_dt"],
                    res["needs_calibration"],
                    res["merged_tags"],
                    res["thumb_name"],
                )
                stats["scanned"] += 1
                if res["xmp_ok"]:
                    stats["xmp_written"] += 1
                if res["needs_calibration"]:
                    stats["time_calibrated"] += 1
                if res["thumb_name"]:
                    stats["thumbs_ready"] += 1
                pk = res["primary_kind"]
                stats["by_kind"][pk] = stats["by_kind"].get(pk, 0) + 1
                if len(stats["sample_tags"]) < 8:
                    stats["sample_tags"].append({
                        "file": res["fpath"].name,
                        "time": res["final_dt"].strftime("%Y-%m-%d %H:%M:%S"),
                        "calibrated": res["needs_calibration"],
                        "tags": sorted(res["merged_tags"]),
                    })
                if stats["scanned"] % 100 == 0:
                    conn.commit()
                    print(
                        f"[Progress] processed={stats['scanned']} skipped={stats['skipped_existing']} calibrated={stats['time_calibrated']} / {total_discovered}",
                        flush=True,
                    )
            conn.commit()

    conn.close()
    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description="MediaTagEngine - NAS XMP & Local SSD Indexer")
    parser.add_argument("roots", nargs="+", help="One or more directories to scan")
    parser.add_argument("--dry-run", action="store_true", help="Do not write XMP files")
    parser.add_argument("--no-thumbs", action="store_true", help="Skip thumbnail generation")
    parser.add_argument("--max-files", type=int, default=0, help="Limit scanned files per root (0 = unlimited)")
    args = parser.parse_args()

    all_stats = []
    for r in args.roots:
        p = Path(r)
        if not p.exists():
            print(f"[SKIP] Path not found: {r}", file=sys.stderr)
            continue
        st = scan_directory(
            p,
            write_xmp=not args.dry_run,
            make_thumbs=not args.no_thumbs,
            max_files=args.max_files,
        )
        all_stats.append(st)

    print(json.dumps(all_stats, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
