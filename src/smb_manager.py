#!/usr/bin/env python3
"""
SMB Discovery & Mounting Helper for Hikawa MediaHub.
Provides:
  - Automatic detection of existing Windows mapped SMB network drives (`net use`)
  - Fast parallel LAN SMB host discovery (TCP 445 sweep on local /24 subnet)
  - Share enumeration on discovered SMB hosts (`net view \\host`)
  - Direct SMB mount with address, optional username/password, and drive letter assignment
"""

from __future__ import annotations

import concurrent.futures
import ipaddress
import os
import re
import socket
import subprocess
from pathlib import Path
from typing import Any, Dict, List, Optional

from config_manager import detect_lan_ip


def detect_mapped_smb_drives() -> List[Dict[str, Any]]:
    """Detect currently mapped Windows SMB network drives and their remote UNC paths."""
    results: List[Dict[str, Any]] = []
    if os.name != "nt":
        return results
    try:
        proc = subprocess.run(
            ["net", "use"],
            capture_output=True,
            text=True,
            timeout=8,
        )
        output = proc.stdout or ""
        pattern = re.compile(r"^\s*(\S+)?\s+([A-Z]:)\s+(\\\\[^\s]+(?: [^\s]+)*?)\s+(?:Microsoft Windows Network|$)", re.IGNORECASE)
        for line in output.splitlines():
            m = pattern.match(line)
            if m:
                status = (m.group(1) or "OK").strip()
                drive = m.group(2).upper()
                unc = m.group(3).strip()
                root_path = drive + "\\"
                accessible = Path(root_path).exists()
                subdirs: List[str] = []
                if accessible:
                    try:
                        subdirs = sorted(
                            [str(p) for p in Path(root_path).iterdir() if p.is_dir() and not p.name.startswith(".")]
                        )[:30]
                    except OSError:
                        pass
                results.append(
                    {
                        "drive": drive,
                        "root_path": root_path,
                        "unc": unc,
                        "status": status,
                        "accessible": accessible,
                        "subdirs": subdirs,
                    }
                )
    except Exception:
        pass
    return results


def _probe_smb_port(ip: str, timeout: float = 0.35) -> Optional[Dict[str, Any]]:
    """Check if TCP 445 (SMB) is open on a LAN IP."""
    try:
        with socket.create_connection((ip, 445), timeout=timeout):
            hostname = ip
            try:
                hostname = socket.gethostbyaddr(ip)[0]
            except Exception:
                pass
            return {"ip": ip, "hostname": hostname, "port": 445}
    except Exception:
        return None


def list_smb_shares(host: str) -> List[str]:
    """Enumerate visible SMB shares on a host via `net view \\\\host` (Windows)."""
    shares: List[str] = []
    if os.name != "nt":
        return shares
    clean_host = host.strip().lstrip("\\")
    if not clean_host:
        return shares
    try:
        proc = subprocess.run(
            ["net", "view", f"\\\\{clean_host}"],
            capture_output=True,
            text=True,
            timeout=6,
        )
        in_table = False
        for line in (proc.stdout or "").splitlines():
            if line.strip().startswith("---"):
                in_table = True
                continue
            if not in_table:
                continue
            if not line.strip() or "command completed" in line.lower() or "命令成功完成" in line:
                break
            # Format: "<ShareName>   Disk   <Comment>"
            parts = re.split(r"\s{2,}", line.strip())
            if len(parts) >= 2 and parts[1].lower() in ("disk", "磁盘"):
                shares.append(f"\\\\{clean_host}\\{parts[0]}")
    except Exception:
        pass
    return shares


def scan_lan_smb_hosts(max_workers: int = 64) -> Dict[str, Any]:
    """Scan local /24 subnet for SMB (TCP 445) hosts and enumerate accessible shares."""
    lan_ip = detect_lan_ip()
    hosts: List[Dict[str, Any]] = []
    try:
        net = ipaddress.ip_network(f"{lan_ip}/24", strict=False)
        candidates = [str(ip) for ip in net.hosts() if str(ip) != lan_ip]
    except Exception:
        return {"lan_ip": lan_ip, "subnet": "", "hosts": [], "mapped_drives": detect_mapped_smb_drives()}

    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
        futs = [pool.submit(_probe_smb_port, ip) for ip in candidates]
        for fut in concurrent.futures.as_completed(futs):
            res = fut.result()
            if res:
                res["shares"] = list_smb_shares(res["ip"])
                hosts.append(res)

    hosts.sort(key=lambda x: tuple(int(p) for p in x["ip"].split(".")))
    return {
        "lan_ip": lan_ip,
        "subnet": str(net),
        "hosts": hosts,
        "mapped_drives": detect_mapped_smb_drives(),
    }


def _find_free_drive_letter() -> str:
    """Pick an unused Windows drive letter starting from W, Z, Y, X, V, U, ..."""
    preferred = ["W", "Z", "Y", "X", "V", "U", "T", "S", "R", "N", "M"]
    for letter in preferred:
        if not Path(f"{letter}:\\").exists():
            return f"{letter}:"
    return "Z:"


def mount_smb_share(
    unc_path: str,
    username: str = "",
    password: str = "",
    drive_letter: str = "",
    persistent: bool = True,
) -> Dict[str, Any]:
    """
    Connect/mount an SMB share on Windows using `net use`.
    Accepts `\\\\192.168.1.10\\Photos` or `smb://192.168.1.10/Photos`.
    """
    clean_unc = unc_path.strip()
    if clean_unc.lower().startswith("smb://"):
        clean_unc = "\\\\" + clean_unc[6:].replace("/", "\\")
    else:
        clean_unc = clean_unc.replace("/", "\\")
    if not clean_unc.startswith("\\\\"):
        clean_unc = "\\\\" + clean_unc.lstrip("\\")
    clean_unc = clean_unc.rstrip("\\")

    if os.name != "nt":
        return {"ok": False, "error": "Automatic net use mounting is supported on Windows; on Linux/macOS mount via fstab/Finder and enter the mounted path."}

    drv = drive_letter.strip().upper()
    if drv and not drv.endswith(":"):
        drv += ":"
    if not drv:
        drv = _find_free_drive_letter()

    # Disconnect existing mapping on the same drive letter if needed
    subprocess.run(["net", "use", drv, "/delete", "/y"], capture_output=True, text=True, timeout=6)

    cmd = ["net", "use", drv, clean_unc]
    if username.strip():
        if password:
            cmd.append(password)
        cmd.append(f"/user:{username.strip()}")
    cmd.append("/persistent:yes" if persistent else "/persistent:no")

    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
        if proc.returncode != 0:
            err = (proc.stderr or proc.stdout or "SMB connection failed").strip()
            return {"ok": False, "drive": drv, "unc": clean_unc, "error": err}
        root_path = drv + "\\"
        subdirs = []
        if Path(root_path).exists():
            try:
                subdirs = sorted([str(p) for p in Path(root_path).iterdir() if p.is_dir() and not p.name.startswith(".")])[:40]
            except OSError:
                pass
        return {
            "ok": True,
            "drive": drv,
            "root_path": root_path,
            "unc": clean_unc,
            "subdirs": subdirs,
        }
    except Exception as exc:
        return {"ok": False, "drive": drv, "unc": clean_unc, "error": str(exc)}
