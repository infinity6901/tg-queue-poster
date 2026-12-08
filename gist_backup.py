#!/usr/bin/env python3
"""
gist_backup.py — back up and restore the queue poster's data via a GitHub Gist
==============================================================================

Hosts that wipe their disk on restart would lose the queue and the "already
posted" history. This module keeps a copy in a GitHub Gist and restores it when
the local files are missing. Standard library only.

What is saved:
  * the queue database (queued items, failed items, dedupe keys, /set settings)
    as compressed JSON. Posted items keep only their dedupe keys, so it stays small.
  * forwarder_state.json (the channel forwarder's resume checkpoint) and forwarder_settings.json
    (settings changed from the admin DM), if present.

What is never saved: the bot token, the Telegram session, or any other secret.

Configuration (environment):
  GIST_TOKEN=ghp_...        # GitHub token with ONLY the "gist" scope (blank = backups off)
  GIST_ID=                  # optional; found automatically by its description when blank
  BACKUP_MINUTES=15         # at most one upload per this many minutes, and only when data changed

Note: a "secret" gist is unlisted, not private. Anyone who has its link can read it.
"""

from __future__ import annotations

import base64
import gzip
import hashlib
import json
import logging
import os
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Dict, List, Optional, Tuple

log = logging.getLogger("gist_backup")

API = "https://api.github.com"
DESCRIPTION = "tg-queue-poster backup (auto-generated, safe to delete)"
QUEUE_FILE = "queue_backup.json.gz.b64"
STATE_FILE = "forwarder_state.json"
SETTINGS_FILE = "forwarder_settings.json"      # sits next to the state file; holds settings changed from the admin DM
WARN_BYTES = 8 * 1024 * 1024
HERE = Path(__file__).resolve().parent

_last_hash = ""
_gist_id_cache = ""
_lock = threading.Lock()


def token() -> str:
    return (os.environ.get("GIST_TOKEN") or "").strip()


def enabled() -> bool:
    return bool(token())


def default_paths() -> Tuple[Path, Path]:
    """(queue database path, forwarder state path), resolved like the two programs do."""
    db = Path(os.environ.get("DB_PATH") or HERE / "data" / "queue_bot.sqlite3")
    state = Path(os.environ.get("STATE_FILE") or HERE / "forwarder_state.json")
    return db, state


# ---------------------------------------------------------------------------
# GitHub API
# ---------------------------------------------------------------------------


def _api(method: str, path: str, body: Optional[dict] = None, timeout: int = 40):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {
        "Authorization": f"Bearer {token()}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "tg-queue-poster-backup",
    }
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(API + path, data=data, method=method, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8") or "null")


def _fetch_raw(url: str) -> str:
    """Large gist files come back truncated; their raw_url has the whole text. No token is sent there."""
    req = urllib.request.Request(url, headers={"User-Agent": "tg-queue-poster-backup"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        return resp.read().decode("utf-8")


def find_gist_id() -> str:
    """GIST_ID if set, otherwise the newest of your gists with our description ('' if none)."""
    global _gist_id_cache
    forced = (os.environ.get("GIST_ID") or "").strip()
    if forced:
        return forced
    if _gist_id_cache:
        return _gist_id_cache
    for page in range(1, 6):
        gists = _api("GET", f"/gists?per_page=100&page={page}") or []
        for g in gists:
            if g.get("description") == DESCRIPTION:
                _gist_id_cache = str(g["id"])
                return _gist_id_cache
        if len(gists) < 100:
            break
    return ""


def _gist_files(gist_id: str) -> Dict[str, str]:
    g = _api("GET", f"/gists/{gist_id}") or {}
    out: Dict[str, str] = {}
    for name, f in (g.get("files") or {}).items():
        if f.get("truncated") and f.get("raw_url"):
            out[name] = _fetch_raw(f["raw_url"])
        else:
            out[name] = f.get("content") or ""
    return out


# ---------------------------------------------------------------------------
# Queue <-> JSON
# ---------------------------------------------------------------------------


def export_queue(db_path: Path) -> dict:
    """Read the queue database (read-only snapshot) into plain data."""
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=20)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("BEGIN")
        items = []
        for r in conn.execute("SELECT * FROM queue_items ORDER BY id"):
            d = dict(r)
            if d.get("status") == "posted":
                d["media_json"] = "[]"                      # only the dedupe keys of posted items matter
                d["caption"] = ""
            items.append(d)
        seen = [[r["key"], r["created_at"]] for r in conn.execute("SELECT key, created_at FROM seen_keys")]
        settings = {r["key"]: r["value"] for r in conn.execute("SELECT key, value FROM settings")}
    finally:
        conn.close()
    return {"version": 1, "items": items, "seen_keys": seen, "settings": settings}


def pack(data: dict) -> str:
    raw = json.dumps(data, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return base64.b64encode(gzip.compress(raw, 9, mtime=0)).decode("ascii")


def unpack(text: str) -> dict:
    return json.loads(gzip.decompress(base64.b64decode(text.strip())).decode("utf-8"))


def import_queue(db_path: Path, data: dict) -> None:
    """Fill a (new or empty) queue database from exported data."""
    from queue_poster_bot import QueueDB                    # creates the schema

    db = QueueDB(db_path)
    try:
        with db._lock:
            conn = db._conn
            cols = [r[1] for r in conn.execute("PRAGMA table_info(queue_items)")]
            for d in data.get("items", []):
                use = [c for c in cols if c in d]
                if d.get("status") == "posting":
                    d = {**d, "status": "queued"}
                conn.execute(
                    f"INSERT OR REPLACE INTO queue_items ({','.join(use)}) VALUES ({','.join('?' * len(use))})",
                    [d[c] for c in use],
                )
            for key, created in data.get("seen_keys", []):
                conn.execute("INSERT OR IGNORE INTO seen_keys (key, created_at) VALUES (?, ?)", (key, created))
            for k, v in (data.get("settings") or {}).items():
                conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (k, v))
            conn.commit()
    finally:
        db.close()


def _db_is_empty(db_path: Path) -> bool:
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=20)
        try:
            n = conn.execute("SELECT (SELECT COUNT(*) FROM queue_items) + (SELECT COUNT(*) FROM seen_keys)").fetchone()[0]
        finally:
            conn.close()
        return n == 0
    except sqlite3.Error:
        return False                                        # unreadable: leave it alone rather than overwrite


# ---------------------------------------------------------------------------
# Backup / restore
# ---------------------------------------------------------------------------


def backup(db_path: Path, state_path: Path, force: bool = False) -> str:
    """Upload the current data. Returns 'uploaded', 'unchanged', 'disabled' or 'nothing' (no data yet)."""
    global _last_hash, _gist_id_cache
    if not enabled():
        return "disabled"
    files: Dict[str, dict] = {}
    if db_path.is_file():
        files[QUEUE_FILE] = {"content": pack(export_queue(db_path))}
    if state_path.is_file():
        files[STATE_FILE] = {"content": state_path.read_text(encoding="utf-8")}
    settings_path = state_path.with_name(SETTINGS_FILE)
    if settings_path.is_file():
        files[SETTINGS_FILE] = {"content": settings_path.read_text(encoding="utf-8")}
    if not files:
        return "nothing"
    digest = hashlib.sha256(json.dumps(files, sort_keys=True).encode("utf-8")).hexdigest()
    with _lock:
        if digest == _last_hash and not force:
            return "unchanged"
        size = sum(len(f["content"]) for f in files.values())
        if size > WARN_BYTES:
            log.warning("Backup is %.1f MB; consider /clear-ing old data.", size / 1048576)
        gist_id = find_gist_id()
        if gist_id:
            _api("PATCH", f"/gists/{gist_id}", {"description": DESCRIPTION, "files": files})
        else:
            made = _api("POST", "/gists", {"description": DESCRIPTION, "public": False, "files": files})
            _gist_id_cache = str(made["id"])
            log.info("Created backup gist %s", _gist_id_cache)
        _last_hash = digest
    return "uploaded"


def restore_if_missing(db_path: Path, state_path: Path) -> List[str]:
    """Restore whatever is missing locally from the gist. Returns what was restored."""
    restored: List[str] = []
    if not enabled():
        return restored
    need_db = (not db_path.is_file()) or _db_is_empty(db_path)
    need_state = not state_path.is_file()
    settings_path = state_path.with_name(SETTINGS_FILE)
    need_settings = not settings_path.is_file()
    if not (need_db or need_state or need_settings):
        return restored
    gist_id = find_gist_id()
    if not gist_id:
        log.info("No backup gist found; starting fresh.")
        return restored
    files = _gist_files(gist_id)
    if need_db and files.get(QUEUE_FILE):
        if db_path.is_file():
            db_path.unlink()
        db_path.parent.mkdir(parents=True, exist_ok=True)
        import_queue(db_path, unpack(files[QUEUE_FILE]))
        restored.append("queue")
    if need_state and files.get(STATE_FILE):
        state_path.parent.mkdir(parents=True, exist_ok=True)
        state_path.write_text(files[STATE_FILE], encoding="utf-8")
        restored.append("forwarder state")
    if need_settings and files.get(SETTINGS_FILE):
        settings_path.parent.mkdir(parents=True, exist_ok=True)
        settings_path.write_text(files[SETTINGS_FILE], encoding="utf-8")
        restored.append("forwarder settings")
    if restored:
        log.info("Restored from gist: %s", ", ".join(restored))
    return restored


def describe_remote() -> Optional[dict]:
    """What the gist holds right now (for the /restore preview), or None when there is no backup."""
    if not enabled():
        return None
    gist_id = find_gist_id()
    if not gist_id:
        return None
    g = _api("GET", f"/gists/{gist_id}") or {}
    files = _gist_files(gist_id)
    info = {"updated": str(g.get("updated_at") or ""), "queued": 0, "failed": 0, "posted_keys": 0,
            "has_queue": False, "has_state": STATE_FILE in files, "has_settings": SETTINGS_FILE in files}
    if files.get(QUEUE_FILE):
        data = unpack(files[QUEUE_FILE])
        items = data.get("items", [])
        info["has_queue"] = True
        info["queued"] = sum(1 for d in items if d.get("status") in ("queued", "posting"))
        info["failed"] = sum(1 for d in items if d.get("status") == "failed")
        info["posted_keys"] = len(data.get("seen_keys", []))
    return info


def restore_now(db_path: Path, state_path: Path) -> List[str]:
    """Replace the local data with the gist's copy (unlike restore_if_missing, which only fills gaps).

    Everything is downloaded and decoded before anything is touched. The current queue is first copied to
    '<db>.pre-restore', the forwarder files to '*.pre-restore' too. Returns what was restored."""
    if not enabled():
        raise RuntimeError("GIST_TOKEN is not set")
    gist_id = find_gist_id()
    if not gist_id:
        raise RuntimeError("no backup gist found")
    files = _gist_files(gist_id)
    data = unpack(files[QUEUE_FILE]) if files.get(QUEUE_FILE) else None
    if data is None and not files.get(STATE_FILE) and not files.get(SETTINGS_FILE):
        raise RuntimeError("the gist has no backup files")
    restored: List[str] = []
    if data is not None:
        if db_path.is_file():
            src = sqlite3.connect(str(db_path), timeout=20)
            dst = sqlite3.connect(str(db_path) + ".pre-restore")
            try:
                src.backup(dst)
            finally:
                dst.close()
                src.close()
            conn = sqlite3.connect(str(db_path), timeout=30)
            try:
                with conn:
                    for table in ("queue_items", "seen_keys", "settings"):
                        try:
                            conn.execute(f"DELETE FROM {table}")
                        except sqlite3.OperationalError:
                            pass
            finally:
                conn.close()
        import_queue(db_path, data)
        restored.append("queue and bot settings")
    for name, path, label in ((STATE_FILE, state_path, "forwarder checkpoint"),
                              (SETTINGS_FILE, state_path.with_name(SETTINGS_FILE), "forwarder settings")):
        if files.get(name):
            path.parent.mkdir(parents=True, exist_ok=True)
            if path.is_file():
                path.with_name(path.name + ".pre-restore").write_text(path.read_text(encoding="utf-8"), encoding="utf-8")
            path.write_text(files[name], encoding="utf-8")
            restored.append(label)
    log.info("Restored from gist (replace): %s", ", ".join(restored))
    return restored


def run_loop(db_path: Path, state_path: Path, stop: threading.Event, minutes: int = 15) -> None:
    """Background thread: upload when the data changed, at most once per `minutes`."""
    next_at = time.time() + 60
    while not stop.wait(30):
        if time.time() < next_at:
            continue
        next_at = time.time() + max(1, minutes) * 60
        try:
            if backup(db_path, state_path) == "uploaded":
                log.info("Backup uploaded to gist.")
        except Exception as exc:
            log.warning("Backup failed (will retry): %s", exc)
