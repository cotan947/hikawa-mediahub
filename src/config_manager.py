#!/usr/bin/env python3
"""
Configuration manager for Hikawa MediaHub v1.2.
Replaces machine-specific hardcoded paths and IPs with a portable JSON config,
while maintaining 100% backward compatibility with v1.0/v1.1 config files.
"""

from __future__ import annotations

import json
import os
import re
import secrets
import socket
from pathlib import Path
from typing import Any, Dict, List, Set


def get_app_data_dir() -> Path:
    """Resolve portable data/cache directory (supports HIKAWA_DATA_DIR override)."""
    env_dir = os.environ.get("HIKAWA_DATA_DIR", "").strip()
    if env_dir:
        base = Path(env_dir)
    elif os.name == "nt":
        local_app = os.environ.get("LOCALAPPDATA", "")
        base = Path(local_app) / "HikawaMediaHub" if local_app else Path.home() / ".hikawa_mediahub"
    else:
        base = Path.home() / ".hikawa_mediahub"
    base.mkdir(parents=True, exist_ok=True)
    return base


APP_DATA_DIR = get_app_data_dir()
CACHE_DIR = APP_DATA_DIR / "cache"
CACHE_DIR.mkdir(parents=True, exist_ok=True)
CONFIG_PATH = APP_DATA_DIR / "config.json"

DEFAULT_CONFIG: Dict[str, Any] = {
    "app_name": "Hikawa MediaHub",
    "host": "0.0.0.0",
    "port": 8765,
    "shoot_root": "",
    "default_shoot_folder": "",
    "private_roots": [],
    "p2p_virtual_ip": "",
    "smb_mounts": [],
    "known_device_folders": {},
    # ---- v1.2 Feature Flags & Security Defaults (Safe-by-default) ----
    "auth_mode": "write_only",          # "off" | "write_only" | "all"
    "mcp_enabled": False,               # Explicitly opt-in for MCP endpoints
    "mcp_allow_private": False,         # P0-3: Never expose private space unless opted in; contact sheets ALWAYS blocked for private
    "tether_ftp_enabled": False,        # P1-7: Disabled by default; LAN-only with ephemeral password when started
    "tether_ftp_port": 2121,
    "tether_passive_start": 50000,
    "tether_passive_end": 50020,
    "ui_stack_pairs_default": True,     # RAW+JPG same-dir pair stacking default
    "ingest_template": "{shoot_root}\\{year}\\{year}_PIC\\{ym}\\{md}-{event}\\{device}\\DCIM\\{cam_dir}",
    "ingest_device_map": {
        "sony": "sony",
        "ilce": "sony",
        "fujifilm": "fuji",
        "x100": "fuji",
        "dji": "dji",
    },
    "ingest_include_sony_video": True,  # P1-6: Include PRIVATE\M4ROOT\CLIP
    "extra_volumes": [],                # Optional host-local persistent volumes [{id, label, root_path, space, kind, read_only}]
    "libraries": [],                    # v1.2+ Customizable multi-library definitions [{id, name, icon, color, roots, default_folder, is_private}]
    "preview_cache_max_mb": 3072,       # Bounded disk LRU cap for HD preview cache (MB)
    "preview_cache_max_files": 12000,   # Bounded max cached preview files before LRU GC
    "smart_scraper": {                  # v1.2+ Zero-Perception Smart Scraper config
        "mode": "auto",                 # "auto" | "viewport_only" | "manual"
        "hot_interval_sec": 20,
        "warm_interval_sec": 900,
        "idle_sleep_min": 10,
        "daily_patrol_hour": 3,
        "daily_patrol_minute": 30,
    },
}

VALID_LIBRARY_ICONS = {"camera", "vault", "folder", "star", "photo", "video", "hina", "smb", "local"}
VALID_LIBRARY_COLORS = {"accent", "priv", "emerald", "amber", "rose", "indigo"}
HEX_COLOR_RE = re.compile(r"^#[0-9a-fA-F]{6}$")


def sanitize_library_id(raw_id: str, existing_ids: Set[str]) -> str:
    """Create a safe, unique slug ID ([a-z0-9_-]{1,32}) for a user library."""
    cleaned = re.sub(r"[^a-z0-9_-]+", "_", (raw_id or "").strip().lower()).strip("_-")
    if not cleaned:
        cleaned = f"lib_{secrets.token_hex(3)}"
    cleaned = cleaned[:32]
    if cleaned not in existing_ids:
        return cleaned
    for idx in range(2, 100):
        cand = f"{cleaned[:28]}_{idx}"
        if cand not in existing_ids:
            return cand
    return f"lib_{secrets.token_hex(4)}"


def _normalize_roots_list(roots_raw: Any) -> List[str]:
    out: List[str] = []
    seen: Set[str] = set()
    if isinstance(roots_raw, str):
        roots_raw = [x for x in roots_raw.splitlines() if x.strip()]
    if not isinstance(roots_raw, list):
        return out
    for item in roots_raw:
        s = str(item or "").strip()
        if not s:
            continue
        norm = normalize_win_path(s)
        low = norm.lower()
        if low not in seen:
            seen.add(low)
            out.append(norm)
    return out


def normalize_libraries(cfg: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    Return normalized ordered list of libraries from config.
    Synthesizes backward-compatible default Shoot + Private libraries when `libraries` is absent/empty.
    """
    raw_libs = cfg.get("libraries")
    libs: List[Dict[str, Any]] = []
    seen_ids: Set[str] = set()

    if isinstance(raw_libs, list) and len(raw_libs) > 0:
        for item in raw_libs:
            if not isinstance(item, dict):
                continue
            lid = sanitize_library_id(str(item.get("id") or item.get("name") or ""), seen_ids)
            seen_ids.add(lid)
            name = str(item.get("name") or lid).strip()[:32] or lid
            icon = str(item.get("icon") or "folder").strip().lower()
            if icon not in VALID_LIBRARY_ICONS:
                icon = "folder"
            color = str(item.get("color") or ("priv" if item.get("is_private") else "accent")).strip()
            if color not in VALID_LIBRARY_COLORS and not HEX_COLOR_RE.match(color):
                color = "priv" if item.get("is_private") else "accent"
            roots = _normalize_roots_list(item.get("roots", []))
            def_folder = normalize_win_path(str(item.get("default_folder") or "")) if str(item.get("default_folder") or "").strip() else ""
            libs.append(
                {
                    "id": lid,
                    "name": name,
                    "icon": icon,
                    "color": color,
                    "roots": roots,
                    "default_folder": def_folder,
                    "is_private": bool(item.get("is_private", lid == "private")),
                }
            )

    if not libs:
        shoot_root = normalize_win_path(str(cfg.get("shoot_root") or "")) if str(cfg.get("shoot_root") or "").strip() else ""
        def_shoot = normalize_win_path(str(cfg.get("default_shoot_folder") or "")) if str(cfg.get("default_shoot_folder") or "").strip() else shoot_root
        priv_roots = _normalize_roots_list(cfg.get("private_roots", []))
        libs = [
            {
                "id": "shoot",
                "name": "拍摄库",
                "icon": "camera",
                "color": "accent",
                "roots": [shoot_root] if shoot_root else [],
                "default_folder": def_shoot,
                "is_private": False,
            },
            {
                "id": "private",
                "name": "私人库",
                "icon": "vault",
                "color": "priv",
                "roots": priv_roots,
                "default_folder": "",
                "is_private": True,
            },
        ]
    return libs


def get_libraries(cfg: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Get normalized libraries list without mutating caller dict."""
    return normalize_libraries(cfg)


def get_private_space_ids(cfg: Dict[str, Any]) -> Set[str]:
    """Return set of library IDs marked as privacy-protected."""
    return {lib["id"] for lib in get_libraries(cfg) if lib.get("is_private")}


def sync_legacy_from_libraries(cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Keep legacy shoot_root / default_shoot_folder / private_roots synchronized with `libraries`."""
    libs = normalize_libraries(cfg)
    cfg["libraries"] = libs

    shoot_lib = next((l for l in libs if l["id"] == "shoot"), None)
    if shoot_lib is None:
        shoot_lib = next((l for l in libs if not l.get("is_private") and l.get("roots")), None)
    if shoot_lib and shoot_lib.get("roots"):
        cfg["shoot_root"] = shoot_lib["roots"][0]
        cfg["default_shoot_folder"] = shoot_lib.get("default_folder") or shoot_lib["roots"][0]
    else:
        cfg["shoot_root"] = ""
        cfg["default_shoot_folder"] = ""

    priv_roots: List[str] = []
    seen_p: Set[str] = set()
    for l in libs:
        if l.get("is_private"):
            for r in l.get("roots", []):
                low = r.lower()
                if low not in seen_p:
                    seen_p.add(low)
                    priv_roots.append(r)
    cfg["private_roots"] = priv_roots
    return cfg


def load_config() -> Dict[str, Any]:
    """Load runtime config merged with defaults."""
    cfg = dict(DEFAULT_CONFIG)
    if CONFIG_PATH.exists():
        try:
            raw = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                cfg.update(raw)
        except Exception:
            pass
    # Support optional environment variable overrides
    if os.environ.get("HIKAWA_SHOOT_ROOT"):
        cfg["shoot_root"] = os.environ["HIKAWA_SHOOT_ROOT"].strip()
    if os.environ.get("HIKAWA_P2P_IP"):
        cfg["p2p_virtual_ip"] = os.environ["HIKAWA_P2P_IP"].strip()
    if os.environ.get("HIKAWA_PORT"):
        try:
            cfg["port"] = int(os.environ["HIKAWA_PORT"])
        except ValueError:
            pass
    if os.environ.get("HIKAWA_AUTH_MODE"):
        mode = os.environ["HIKAWA_AUTH_MODE"].strip().lower()
        if mode in ("off", "write_only", "all"):
            cfg["auth_mode"] = mode
    cfg["libraries"] = normalize_libraries(cfg)
    raw_sc = cfg.get("smart_scraper")
    merged_sc = dict(DEFAULT_CONFIG["smart_scraper"])
    if isinstance(raw_sc, dict):
        merged_sc.update(raw_sc)
    cfg["smart_scraper"] = merged_sc
    return cfg


def save_config(cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Persist runtime config safely to disk."""
    merged = dict(DEFAULT_CONFIG)
    merged.update(cfg)
    CONFIG_PATH.parent.mkdir(parents=True, exist_ok=True)
    CONFIG_PATH.write_text(json.dumps(merged, ensure_ascii=False, indent=2), encoding="utf-8")
    return merged


def detect_lan_ip() -> str:
    """Detect active LAN IPv4 address without relying on a hardcoded NAS IP."""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        try:
            return socket.gethostbyname(socket.gethostname())
        except Exception:
            return "127.0.0.1"


def normalize_win_path(path_str: str) -> str:
    """Normalize slashes and strip trailing backslash (preserving drive root like W:\\)."""
    p = path_str.strip().replace("/", "\\")
    if len(p) == 3 and p[1:] == ":\\":
        return p
    return p.rstrip("\\")


def get_configured_roots(cfg: Dict[str, Any]) -> List[str]:
    """Return all configured library roots (all custom libraries + legacy fields + extra persistent volumes)."""
    roots: List[str] = []
    seen = set()

    def _add(p: str) -> None:
        if not p or not str(p).strip():
            return
        norm = normalize_win_path(str(p))
        low = norm.lower()
        if low not in seen:
            seen.add(low)
            roots.append(norm)

    for lib in get_libraries(cfg):
        for r in lib.get("roots", []):
            _add(str(r))
    if cfg.get("shoot_root"):
        _add(str(cfg["shoot_root"]))
    for r in cfg.get("private_roots", []):
        _add(str(r))
    for v in cfg.get("extra_volumes", []):
        if isinstance(v, dict) and v.get("enabled", True) and v.get("root_path"):
            _add(str(v["root_path"]))
    return roots
