#!/usr/bin/env python3
"""
Configuration manager for Hikawa MediaHub.
Replaces all machine-specific hardcoded paths and IPs with a clean, portable JSON config.
"""

from __future__ import annotations

import json
import os
import socket
from pathlib import Path
from typing import Any, Dict, List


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
}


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
    """Return all configured library roots (shoot + private)."""
    roots: List[str] = []
    if cfg.get("shoot_root"):
        roots.append(normalize_win_path(str(cfg["shoot_root"])))
    for r in cfg.get("private_roots", []):
        if str(r).strip():
            roots.append(normalize_win_path(str(r)))
    return roots
