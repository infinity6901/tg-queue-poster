#!/usr/bin/env python3
"""
queue_poster_bot.py — Zero-Dependency Telegram Queue & Scheduled Clean-Reposter Bot
===================================================================================

Receives forwarded photos, videos, documents, and multi-image albums in DM
(e.g., from channel_forwarder.py), stores their Telegram file_ids in SQLite,
and posts randomly selected items to your target channel at a fixed interval
or random times—completely stripping the "Forwarded from" header, keeping
only #hashtags (configurable), and logging posted IDs so nothing posts twice.

Built for tiny free hosts:
  * Python 3.9+ standard library only (zero pip dependencies).
  * Uses Telegram file_ids (zero media disk storage, instant server-side sends).
  * Preserves multi-photo albums cleanly via media_group_id debouncing.

Setup
-----
Create a `.env` file next to this script:
  TELEGRAM_BOT_TOKEN=123456:ABC...
  TELEGRAM_CHAT_ID=@mychannel          # or -1001234567890
  ADMIN_USER_ID=123456789              # REQUIRED: comma-separated user IDs allowed to feed & control the bot

Optional (defaults in brackets):
  POSTS_PER_RUN=1                      # how many queued items (album or single) to post per drop
  INTERVAL_MINUTES=60                  # fixed interval (used when RANDOM_MIN/MAX are 0)
  RANDOM_MIN_MINUTES=0                 # set both >0 for random intervals (e.g. 30..90 min)
  RANDOM_MAX_MINUTES=0
  QUIET_HOURS=                         # e.g. 23:30-07:00 (no scheduled drops during this window)
  CAPTION_MODE=tags                    # tags = only #hashtags | full = keep caption | none = blank
  EXTRA_HASHTAGS=                      # optional tags added to every post (e.g. #AnimeArt)
  DB_PATH=./data/queue_bot.sqlite3     # SQLite database path
  TZ=Asia/Kolkata                      # timezone for logs & quiet hours
  PORT=                                # optional HTTP health endpoint port

Self-update & backup (optional, see README):
  SELF_UPDATE=0                        # 1 = also check for a new version every SELF_UPDATE_HOURS
  SELF_UPDATE_HOURS=6
  SELF_UPDATE_BASE=                    # raw-file base URL; default: this repo's main branch
  FORWARDER_UPDATE_BASE=               # same, for channel_forwarder.py (if it sits next to this script)
  GIST_TOKEN=                          # GitHub token (gist scope only) -> back up / restore via a gist
  GIST_ID=                             # optional, found automatically when blank
  BACKUP_MINUTES=15
  STATE_FILE=forwarder_state.json      # the forwarder's checkpoint, included in the backup if present

Run
---
  python queue_poster_bot.py
"""

from __future__ import annotations

import html
import json
import logging
import os
import random
import re
import shutil
import signal
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple, Union

try:
    import gist_backup
except ImportError:                                         # the single-file install still works, just without backups
    gist_backup = None  # type: ignore[assignment]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("queue_poster_bot")

STOP = threading.Event()
WAKE = threading.Event()
RESTART = threading.Event()                                 # set by /update: exit and come back with the new code
RESTART_EXIT_CODE = 75                                      # tells run_both.py to restart everything
UA = "queue-poster-bot/1.0"
_HASHTAG_RE = re.compile(r"#[^\s#@.,;:!?()\[\]{}<>\"']+")


# ---------------------------------------------------------------------------
# Env & Config Helpers
# ---------------------------------------------------------------------------


def load_env_file(path: Path) -> None:
    if not path.is_file():
        return
    for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        key, val = key.strip(), val.strip()
        if val[:1] in ("'", '"') and val.find(val[0], 1) > 0:
            val = val[1 : val.find(val[0], 1)]
        else:
            val = re.split(r"(?:^|\s)#", val, maxsplit=1)[0].strip()
        if key and (key not in os.environ or key == "TZ"):
            os.environ[key] = val


def env_int(name: str, default: int, lo: int = 0, hi: int = 10**9) -> int:
    try:
        return max(lo, min(hi, int(os.environ.get(name, "").strip() or default)))
    except ValueError:
        return default


def parse_quiet_hours(raw: str) -> Optional[Tuple[int, int]]:
    s = (raw or "").strip()
    if not s or "-" not in s:
        return None
    a, _, b = s.partition("-")
    ma = re.fullmatch(r"(\d{1,2})[:.](\d{2})", a.strip())
    mb = re.fullmatch(r"(\d{1,2})[:.](\d{2})", b.strip())
    if not ma or not mb:
        return None
    sa, sb = int(ma.group(1)) * 60 + int(ma.group(2)), int(mb.group(1)) * 60 + int(mb.group(2))
    if sa >= 1440 or sb >= 1440 or sa == sb:
        return None
    return (sa, sb)


def in_quiet_hours(qh: Optional[Tuple[int, int]]) -> bool:
    if not qh:
        return False
    lt = time.localtime()
    now_m = lt.tm_hour * 60 + lt.tm_min
    start, end = qh
    return (start <= now_m < end) if start < end else (now_m >= start or now_m < end)


def extract_hashtags(text: str) -> List[str]:
    seen: Set[str] = set()
    out: List[str] = []
    for tag in _HASHTAG_RE.findall(text or ""):
        low = tag.lower()
        if low not in seen:
            seen.add(low)
            out.append(tag)
    return out


def build_caption(raw_caption: str, tags: List[str], caption_mode: str, extra_hashtags: str) -> str:
    extra = [t if t.startswith("#") else f"#{t}" for t in (extra_hashtags or "").split() if t.strip()]
    if caption_mode == "none":
        parts = extra
    elif caption_mode == "full":
        base = (raw_caption or "").strip()
        seen = {t.lower() for t in extract_hashtags(base)}
        add = [t for t in extra if t.lower() not in seen]
        if base and add:
            return (base + "\n" + " ".join(add))[:1024]
        return (base or " ".join(add))[:1024]
    else:  # "tags"
        parts = list(tags) + extra
    seen_all: Set[str] = set()
    uniq: List[str] = []
    for t in parts:
        low = t.lower()
        if low not in seen_all:
            seen_all.add(low)
            uniq.append(t)
    return " ".join(uniq)[:1024]


class Config:
    def __init__(self) -> None:
        e = os.environ.get
        self.token = (e("TELEGRAM_BOT_TOKEN") or e("BOT_TOKEN") or "").strip()
        self.chat_id = (e("TELEGRAM_CHAT_ID") or "").strip()
        self.env_chat_id = self.chat_id                      # /set channel overrides it; /set channel reset goes back to this
        self.admin_ids = {int(x) for x in re.findall(r"\d+", e("ADMIN_USER_ID") or "")}
        self.posts_per_run = env_int("POSTS_PER_RUN", 1, 1, 100)
        self.interval_min = env_int("INTERVAL_MINUTES", 60, 1, 1440)
        self.random_min = env_int("RANDOM_MIN_MINUTES", 0, 0, 1440)
        self.random_max = env_int("RANDOM_MAX_MINUTES", 0, 0, 1440)
        self.quiet_hours = parse_quiet_hours(e("QUIET_HOURS") or "")
        cm = (e("CAPTION_MODE") or "tags").strip().lower()
        self.caption_mode = cm if cm in ("tags", "full", "none") else "tags"
        self.extra_hashtags = (e("EXTRA_HASHTAGS") or "").strip()
        self.db_path = Path(e("DB_PATH") or Path(__file__).resolve().parent / "data" / "queue_bot.sqlite3")
        self.tg_api = (e("TELEGRAM_API") or "https://api.telegram.org").rstrip("/")
        self.port = env_int("PORT", 0, 0, 65535)

    def next_delay_seconds(self) -> float:
        if self.random_min > 0 and self.random_max >= self.random_min:
            return random.uniform(self.random_min * 60, self.random_max * 60)
        return float(self.interval_min * 60)


# ---------------------------------------------------------------------------
# SQLite Queue & Duplicate-Prevention Store
# ---------------------------------------------------------------------------


class QueueDB:
    def __init__(self, path: Path) -> None:
        if str(path) != ":memory:":
            path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS queue_items (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    media_group_id TEXT,
                    source_msg_ids TEXT NOT NULL,
                    media_json TEXT NOT NULL,
                    caption TEXT NOT NULL DEFAULT '',
                    tags_json TEXT NOT NULL DEFAULT '[]',
                    status TEXT NOT NULL DEFAULT 'queued',
                    created_at REAL NOT NULL,
                    posted_at REAL
                );
                CREATE INDEX IF NOT EXISTS idx_queue_status ON queue_items(status);

                CREATE TABLE IF NOT EXISTS seen_keys (
                    key TEXT PRIMARY KEY,
                    created_at REAL NOT NULL
                );

                CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                """
            )
            try:                                            # older databases: remember each item's dedupe keys
                self._conn.execute("ALTER TABLE queue_items ADD COLUMN keys_json TEXT NOT NULL DEFAULT '[]'")
            except sqlite3.OperationalError:
                pass
            # an item left 'posting' by a crash goes back to the queue
            self._conn.execute("UPDATE queue_items SET status = 'queued' WHERE status = 'posting'")
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def get_setting(self, key: str, default: str = "") -> str:
        with self._lock:
            row = self._conn.execute("SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
            return str(row["value"]) if row else default

    def set_setting(self, key: str, value: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO settings (key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, value),
            )
            self._conn.commit()

    def _dedupe_keys(self, media_list: List[dict], media_group_id: str, origin_keys: List[str]) -> List[str]:
        keys: List[str] = []
        if media_group_id:
            keys.append(f"mg:{media_group_id}")
        for ok in origin_keys:
            if ok:
                keys.append(ok)
        for m in media_list:
            fuid = str(m.get("file_unique_id") or "").strip()
            if fuid:
                keys.append(f"fuid:{fuid}")
        return list(dict.fromkeys(keys))

    def enqueue(
        self,
        media_list: List[dict],
        source_msg_ids: List[int],
        caption: str = "",
        media_group_id: str = "",
        origin_keys: Optional[List[str]] = None,
    ) -> Tuple[bool, int]:
        """Insert a single media item or album if not already queued/posted. Returns (added, item_id)."""
        if not media_list:
            return False, 0
        keys = self._dedupe_keys(media_list, media_group_id, origin_keys or [])
        now = time.time()
        tags = extract_hashtags(caption)
        with self._lock:
            for k in keys:
                if self._conn.execute("SELECT 1 FROM seen_keys WHERE key = ?", (k,)).fetchone():
                    return False, 0
            cur = self._conn.execute(
                """
                INSERT INTO queue_items (media_group_id, source_msg_ids, media_json, caption, tags_json, status, created_at, keys_json)
                VALUES (?, ?, ?, ?, ?, 'queued', ?, ?)
                """,
                (
                    media_group_id or None,
                    json.dumps(source_msg_ids),
                    json.dumps(media_list),
                    caption,
                    json.dumps(tags),
                    now,
                    json.dumps(keys),
                ),
            )
            for k in keys:
                self._conn.execute("INSERT OR IGNORE INTO seen_keys (key, created_at) VALUES (?, ?)", (k, now))
            self._conn.commit()
            return True, int(cur.lastrowid or 0)

    def claim_random(self, limit: int = 1) -> List[dict]:
        """Atomically take up to `limit` queued items (status -> 'posting') so two posters never send the same one."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM queue_items WHERE status = 'queued' ORDER BY RANDOM() LIMIT ?",
                (max(1, limit),),
            ).fetchall()
            ids = [int(r["id"]) for r in rows]
            if ids:
                marks = ",".join("?" * len(ids))
                self._conn.execute(f"UPDATE queue_items SET status = 'posting' WHERE id IN ({marks})", ids)
                self._conn.commit()
            return [dict(r) for r in rows]

    def mark_posted(self, item_id: int) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE queue_items SET status = 'posted', posted_at = ? WHERE id = ?",
                (time.time(), item_id),
            )
            self._conn.commit()

    def mark_failed(self, item_id: int) -> None:
        with self._lock:
            self._conn.execute("UPDATE queue_items SET status = 'failed' WHERE id = ?", (item_id,))
            self._conn.commit()

    def release(self, item_id: int) -> None:
        """Put a claimed item back in the queue (a temporary problem, not the item's fault)."""
        with self._lock:
            self._conn.execute("UPDATE queue_items SET status = 'queued' WHERE id = ? AND status = 'posting'", (item_id,))
            self._conn.commit()

    def requeue_failed(self) -> int:
        with self._lock:
            cur = self._conn.execute("UPDATE queue_items SET status = 'queued' WHERE status = 'failed'")
            self._conn.commit()
            return cur.rowcount

    @staticmethod
    def _row_keys(row: sqlite3.Row) -> List[str]:
        keys: List[str] = []
        try:
            keys.extend(json.loads(row["keys_json"] or "[]"))
        except (ValueError, TypeError, IndexError):
            pass
        if row["media_group_id"]:
            keys.append(f"mg:{row['media_group_id']}")
        try:
            for m in json.loads(row["media_json"]):
                if m.get("file_unique_id"):
                    keys.append(f"fuid:{m['file_unique_id']}")
        except (ValueError, TypeError):
            pass
        return list(dict.fromkeys(keys))

    def clear_queued(self) -> int:
        """Delete queued items AND forget their dedupe keys, so a cleared post can be queued again later."""
        with self._lock:
            rows = self._conn.execute("SELECT * FROM queue_items WHERE status = 'queued'").fetchall()
            for r in rows:
                for k in self._row_keys(r):
                    self._conn.execute("DELETE FROM seen_keys WHERE key = ?", (k,))
            cur = self._conn.execute("DELETE FROM queue_items WHERE status = 'queued'")
            self._conn.commit()
            return cur.rowcount

    def stats(self) -> Dict[str, int]:
        with self._lock:
            q_rows = self._conn.execute(
                "SELECT media_group_id FROM queue_items WHERE status = 'queued'"
            ).fetchall()
            queued_albums = sum(1 for r in q_rows if r["media_group_id"])
            queued_singles = len(q_rows) - queued_albums
            posted = self._conn.execute(
                "SELECT COUNT(*) AS n FROM queue_items WHERE status = 'posted'"
            ).fetchone()["n"]
            failed = self._conn.execute(
                "SELECT COUNT(*) AS n FROM queue_items WHERE status = 'failed'"
            ).fetchone()["n"]
            seen = self._conn.execute("SELECT COUNT(*) AS n FROM seen_keys").fetchone()["n"]
            return {
                "queued": len(q_rows),
                "queued_albums": queued_albums,
                "queued_singles": queued_singles,
                "posted": int(posted),
                "failed": int(failed),
                "seen_keys": int(seen),
            }


# ---------------------------------------------------------------------------
# Telegram Bot API Client (stdlib only)
# ---------------------------------------------------------------------------


class TelegramError(RuntimeError):
    """A Bot API error; `code` is the HTTP/Telegram error code (0 = network problem)."""

    def __init__(self, code: int, method: str, desc: str) -> None:
        super().__init__(f"Telegram error {code} ({method}): {desc}")
        self.code = code
        self.desc = desc


def tg_call(cfg: Config, method: str, payload: Optional[Dict[str, Any]] = None, timeout: int = 40) -> Any:
    url = f"{cfg.tg_api}/bot{cfg.token}/{method}"
    data = json.dumps(payload or {}).encode("utf-8")
    last_err = "failed"
    for attempt in range(4):
        req = urllib.request.Request(
            url,
            data=data,
            headers={"Content-Type": "application/json", "User-Agent": UA},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                body = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            try:
                body = json.loads(exc.read().decode("utf-8"))
            except Exception:
                body = {"ok": False, "error_code": exc.code, "description": str(exc)}
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_err = str(exc)
            if attempt == 3:
                raise TelegramError(0, method, f"network error: {exc}") from exc
            time.sleep(2 * (attempt + 1))
            continue

        if body.get("ok"):
            return body.get("result")
        code = int(body.get("error_code") or 0)
        desc = str(body.get("description") or "unknown error")
        last_err = desc
        if code == 429:
            wait = int((body.get("parameters") or {}).get("retry_after", 5)) + 1
            time.sleep(min(wait, 60))
            continue
        if code >= 500 and attempt < 3:
            time.sleep(2 * (attempt + 1))
            continue
        raise TelegramError(code, method, desc)
    raise TelegramError(0, method, last_err)


def extract_media_item(msg: dict) -> Optional[dict]:
    if msg.get("photo"):
        best = msg["photo"][-1]
        return {"type": "photo", "file_id": best["file_id"], "file_unique_id": best["file_unique_id"]}
    if msg.get("video"):
        v = msg["video"]
        return {"type": "video", "file_id": v["file_id"], "file_unique_id": v["file_unique_id"]}
    if msg.get("document"):
        d = msg["document"]
        return {"type": "document", "file_id": d["file_id"], "file_unique_id": d["file_unique_id"]}
    return None


def extract_origin_key(msg: dict) -> str:
    """Capture original channel+message_id when forwarded so re-forwarding the same post is deduped."""
    fo = msg.get("forward_origin")
    if isinstance(fo, dict) and fo.get("type") == "channel":
        chat = fo.get("chat") or {}
        cid = chat.get("id")
        mid = fo.get("message_id")
        if cid and mid:
            return f"orig:{cid}:{mid}"
    fchat = msg.get("forward_from_chat")
    fmid = msg.get("forward_from_message_id")
    if isinstance(fchat, dict) and fchat.get("id") and fmid:
        return f"orig:{fchat['id']}:{fmid}"
    return ""


_SEND_METHOD = {"photo": "sendPhoto", "video": "sendVideo", "document": "sendDocument"}


def _send_media_group(cfg: Config, chunk: List[dict], caption: str) -> None:
    """Send 1..10 media of compatible types: a lone item with sendX, 2+ with sendMediaGroup."""
    if len(chunk) == 1:
        m = chunk[0]
        payload: Dict[str, Any] = {"chat_id": cfg.chat_id, m["type"]: m["file_id"]}
        if caption:
            payload["caption"] = caption
        tg_call(cfg, _SEND_METHOD[m["type"]], payload)
        return
    group = []
    for idx, m in enumerate(chunk):
        entry: Dict[str, Any] = {"type": m["type"], "media": m["file_id"]}
        if idx == 0 and caption:
            entry["caption"] = caption
        group.append(entry)
    tg_call(cfg, "sendMediaGroup", {"chat_id": cfg.chat_id, "media": group})


def plan_sends(media_list: List[dict]) -> List[List[dict]]:
    """Split an item into sendable groups of at most 10. Telegram will not mix documents with photos/videos in one
    album, so photos/videos go first and documents follow as their own album."""
    visual = [m for m in media_list if m.get("type") in ("photo", "video")]
    docs = [m for m in media_list if m.get("type") == "document"]
    groups: List[List[dict]] = []
    for pool in (visual, docs):
        for start in range(0, len(pool), 10):
            chunk = pool[start:start + 10]
            if len(chunk) == 1 and groups and groups[-1] and len(groups[-1]) < 10 and groups[-1][0].get("type") == chunk[0].get("type"):
                groups[-1].append(chunk[0])
            else:
                groups.append(chunk)
    return groups


# errors that are the item's fault (bad/expired file_id, wrong type); anything else keeps the item queued
_ITEM_FAULT_CODES = {400, 413}


def publish_item(cfg: Config, db: QueueDB, row: dict) -> bool:
    """Send a single media or full album cleanly to cfg.chat_id (zero forward header)."""
    media_list = json.loads(row["media_json"])
    tags = json.loads(row["tags_json"])
    caption = build_caption(row["caption"], tags, cfg.caption_mode, cfg.extra_hashtags)
    try:
        for n, chunk in enumerate(plan_sends(media_list)):
            _send_media_group(cfg, chunk, caption if n == 0 else "")
        db.mark_posted(int(row["id"]))
        log.info("Posted queue item #%s (%d media) -> %s", row["id"], len(media_list), cfg.chat_id)
        return True
    except TelegramError as exc:
        if exc.code in _ITEM_FAULT_CODES:
            log.error("Item #%s rejected by Telegram, marked failed (use /retry to try again): %s", row["id"], exc)
            db.mark_failed(int(row["id"]))
        else:                                               # network problem, flood, 5xx, or bot/channel permissions
            log.error("Could not post item #%s (kept in the queue): %s", row["id"], exc)
            db.release(int(row["id"]))
        return False
    except Exception as exc:
        log.error("Unexpected error posting item #%s (kept in the queue): %s", row["id"], exc)
        db.release(int(row["id"]))
        return False


POST_LOCK = threading.Lock()


def post_random_batch(cfg: Config, db: QueueDB, count: Optional[int] = None) -> int:
    want = count or cfg.posts_per_run
    sent = 0
    with POST_LOCK:                                         # the scheduler and /post never run at the same time
        items = db.claim_random(want)
        for i, row in enumerate(items):
            if STOP.is_set():
                for rest in items[i:]:
                    db.release(int(rest["id"]))
                break
            if publish_item(cfg, db, row):
                sent += 1
            if len(items) > 1 and i < len(items) - 1:
                time.sleep(2.0)
    return sent


# ---------------------------------------------------------------------------
# Live Settings, Album Buffer, Polling & Scheduler
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Self-update (/update) and bot command menu
# ---------------------------------------------------------------------------

_RAW_POSTER = "https://raw.githubusercontent.com/infinity6901/tg-queue-poster/main/"
_RAW_FORWARDER = "https://raw.githubusercontent.com/infinity6901/tg-channel-forwarder/main/"
# every file is checked for a marker before it is installed, so an error page can never replace a script
_UPDATE_FILES = {
    "queue_poster_bot.py": ("poster", "def run_bot("),
    "gist_backup.py": ("poster", "def restore_if_missing("),
    "run_both.py": ("poster", "def supervise("),
    "channel_forwarder.py": ("forwarder", "def evaluate_post("),
}

BOT_COMMANDS = [
    {"command": "status", "description": "Queue and schedule status"},
    {"command": "post", "description": "Post queued items now: /post [n]"},
    {"command": "pause", "description": "Pause scheduled posting"},
    {"command": "resume", "description": "Resume scheduled posting"},
    {"command": "set", "description": "Change a setting: /set interval 60"},
    {"command": "retry", "description": "Re-queue failed items"},
    {"command": "clear", "description": "Delete all queued items"},
    {"command": "fwd", "description": "Forwarder status and control: /fwd help"},
    {"command": "backfill", "description": "Forward past posts: /backfill 50 | from=DATE to=DATE"},
    {"command": "backup", "description": "Back up to the GitHub gist now"},
    {"command": "restore", "description": "Restore from the GitHub gist (asks to confirm)"},
    {"command": "update", "description": "Update the bots from GitHub and restart"},
]


def register_commands(cfg: Config) -> None:
    """Show the commands in each admin's Telegram menu (falls back to the default menu)."""
    cmds = json.dumps(BOT_COMMANDS)
    failed = False
    for uid in sorted(cfg.admin_ids):
        try:
            tg_call(cfg, "setMyCommands", {"commands": cmds, "scope": json.dumps({"type": "chat", "chat_id": uid})})
        except Exception as exc:                            # e.g. that admin has not opened the bot yet
            log.info("Could not set the command menu for admin %s: %s", uid, exc)
            failed = True
    if failed:
        try:
            tg_call(cfg, "setMyCommands", {"commands": cmds})
        except Exception as exc:
            log.warning("Could not register bot commands: %s", exc)


def _update_sources(here: Path) -> Dict[str, str]:
    """name -> download URL, for every known file that exists next to this script (this script always)."""
    bases = {
        "poster": (os.environ.get("SELF_UPDATE_BASE") or _RAW_POSTER).strip(),
        "forwarder": (os.environ.get("FORWARDER_UPDATE_BASE") or _RAW_FORWARDER).strip(),
    }
    out: Dict[str, str] = {}
    for name, (group, _marker) in _UPDATE_FILES.items():
        if name == Path(__file__).name or (here / name).is_file():
            base = bases[group] if bases[group].endswith("/") else bases[group] + "/"
            out[name] = base + name
    return out


def _fetch_text(url: str) -> str:
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError("update URL must be HTTPS without embedded credentials")
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        raw = resp.read(5 * 1024 * 1024 + 1)
    if len(raw) > 5 * 1024 * 1024:
        raise ValueError("download is unexpectedly large")
    return raw.decode("utf-8").replace("\r\n", "\n")


def self_update(here: Optional[Path] = None) -> Tuple[str, List[str], str]:
    """Download the newest version of every bundled file. Returns (status, changed names, error text).

    status is 'updated', 'current' or 'failed'. All-or-nothing: if any file fails to download, is not the
    expected script, or does not compile, nothing is installed. Replaced files are kept as <name>.bak.
    """
    here = here or Path(__file__).resolve().parent
    staged: List[Tuple[Path, str]] = []
    try:
        for name, url in _update_sources(here).items():
            text = _fetch_text(url)
            marker = _UPDATE_FILES[name][1]
            if marker not in text:
                raise ValueError(f"{name}: download does not look like the right script")
            compile(text, name, "exec")                     # refuse files with syntax errors
            target = here / name
            old = target.read_text(encoding="utf-8").replace("\r\n", "\n") if target.is_file() else None
            if text != old:
                staged.append((target, text))
    except Exception as exc:
        log.warning("Update skipped: %s", exc)
        return "failed", [], str(exc)
    if not staged:
        return "current", [], ""
    tmps: List[Tuple[Path, Path]] = []
    try:
        for target, text in staged:
            tmp = target.with_name(target.name + ".new")
            with open(tmp, "w", encoding="utf-8", newline="\n") as fh:
                fh.write(text)
            tmps.append((target, tmp))
        for target, tmp in tmps:
            if target.is_file():
                shutil.copy2(target, target.with_name(target.name + ".bak"))
            os.replace(tmp, target)
    except Exception as exc:
        log.warning("Update failed while installing: %s", exc)
        return "failed", [], str(exc)
    finally:
        for _t, tmp in tmps:
            if tmp.exists():
                tmp.unlink()
    return "updated", [t.name for t, _ in staged], ""


# ---------------------------------------------------------------------------
# Forwarder control (talks to channel_forwarder.py through small files in CONTROL_DIR)
# ---------------------------------------------------------------------------
# Commands go out as cmd-*.json; the forwarder answers with out-*.json messages (sent to the admin below)
# and keeps status.json up to date. Both scripts must therefore share the same folder (or CONTROL_DIR).

FWD_HELP = (
    "🛰 <b>Forwarder control</b>\n\n"
    "<code>/fwd</code> · status\n"
    "<code>/backfill 50</code> · last 50 posts per source\n"
    "<code>/backfill all</code> · whole history (from the saved checkpoint)\n"
    "<code>/backfill from=2026-11-30 to=2026-12-06 dry</code> · date window, preview only\n"
    "  options: <code>from_id=N</code> <code>to_id=N</code> <code>source=@chan</code> <code>reset</code> (redo even what an earlier run already handled) "
    "<code>dry</code> (log only); times: <code>from=2026-11-30T09:00</code>\n"
    "<code>/fwd set backfill_delay 5</code> · change a setting (<code>/fwd set</code> lists them; <code>reset</code> restores the default)\n"
    "<code>/fwd set skip_words +vip -promo</code> · add / remove list items (or give a full list; <code>none</code> clears)\n"
    "<code>/fwd source</code> · list · <code>/fwd source add @chan</code> · <code>remove @chan</code> · <code>set @a @b</code> (numeric ids work; the forwarder's account must have joined)\n"
    "<code>/fwd target</code> · show · <code>/fwd target here</code> (this bot) · <code>/fwd target @otherbot</code>\n"
    "<code>/set channel @yourchannel</code> · where this bot posts (it must be an admin there)\n"
    "<code>/fwd joins</code> · pending join requests of your channel (<code>/fwd set joins_channel @chan</code> first)\n"
    "<code>/fwd joins approve 50</code> · <code>approve all</code> · <code>stop</code> (paced by <code>joins_delay</code>)\n"
    "<code>/fwd pause</code> · <code>/fwd resume</code> · <code>/fwd cancel</code> (stop the running backfill) · "
    "<code>/fwd reset [@source]</code> (clear checkpoint) · <code>/fwd restart</code>\n\n"
    "<i>Dates are in the host's local time. A date-window backfill never moves the checkpoint.</i>"
)

def parse_joins_args(args: List[str]) -> Tuple[Optional[dict], str]:
    """`/fwd joins [count | approve N|all | stop]` -> control args, or (None, reason)."""
    if not args or args[0].lower() in ("count", "status", "pending"):
        return {"action": "count"}, ""
    act = args[0].lower()
    if act == "stop":
        return {"action": "stop"}, ""
    if act == "approve":
        amt = (args[1] if len(args) > 1 else "").lower()
        if amt == "all" or (amt.isdigit() and int(amt) > 0):
            return {"action": "approve", "amount": amt}, ""
        return None, "Give an amount: /fwd joins approve 50 (or approve all)"
    return None, "Use /fwd joins, /fwd joins approve N|all or /fwd joins stop"


def parse_fwd_source_args(args: List[str]) -> Tuple[Optional[Tuple[str, str]], str]:
    """`/fwd source add|remove|set <refs...>` -> ("sources", value for `/fwd set`), or (None, reason)."""
    act = args[0].lower() if args else ""
    refs = [a.strip(",;") for a in args[1:] if a.strip(",;")]
    if act in ("add", "+") and refs:
        return ("sources", " ".join("+" + r for r in refs)), ""
    if act in ("remove", "rm", "del", "delete", "-") and refs:
        return ("sources", " ".join("-" + r for r in refs)), ""
    if act in ("set", "only", "replace") and refs:
        return ("sources", " ".join(refs)), ""
    return None, "Use /fwd source add @chan, /fwd source remove @chan or /fwd source set @a @b"


_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2})?$")


def control_dir() -> Path:
    return Path(os.environ.get("CONTROL_DIR") or Path(__file__).resolve().parent / "control")


def send_control(cmd: str, args: dict, chat_id: int) -> None:
    d = control_dir()
    d.mkdir(parents=True, exist_ok=True)
    final = d / f"cmd-{time.time_ns()}.json"
    tmp = d / (final.name + ".tmp")
    tmp.write_text(json.dumps({"cmd": cmd, "args": args, "chat_id": chat_id}), encoding="utf-8")
    os.replace(tmp, final)


def parse_backfill_args(args: List[str]) -> Tuple[Optional[dict], str]:
    """'50 from=2026-11-30 to=2026-12-06 dry' -> (job dict, '') or (None, reason)."""
    job: Dict[str, Any] = {"spec": "", "from": "", "to": "", "from_id": 0, "to_id": 0, "dry_run": False, "reset": False, "source": ""}
    for tok in args:
        low = tok.lower()
        if low == "all" or tok.isdigit():
            if job["spec"]:
                return None, "give only one amount"
            if tok.isdigit() and int(tok) < 1:
                return None, "the amount must be at least 1"
            job["spec"] = low
        elif low in ("dry", "dry-run", "dryrun", "test"):
            job["dry_run"] = True
        elif low in ("reset", "fresh"):
            job["reset"] = True
        elif "=" in tok:
            k, _, v = tok.partition("=")
            k = k.lower().replace("-", "_")
            if k in ("from", "to"):
                if not _DATE_RE.match(v):
                    return None, f"'{v}' is not a date (use YYYY-MM-DD or YYYY-MM-DDTHH:MM)"
                job[k] = v.replace("T", " ")
            elif k in ("from_id", "to_id"):
                if not v.isdigit():
                    return None, f"{k} must be a number"
                job[k] = int(v)
            elif k in ("source", "src", "channel"):
                job["source"] = v
            else:
                return None, f"unknown option '{k}'"
        else:
            return None, f"I don't understand '{tok}'"
    if not job["spec"] and not job["from"] and not job["to"]:
        return None, "give an amount (50 or all) or a from=/to= date"
    return job, ""


def read_forwarder_status(max_age: float = 30.0) -> Optional[dict]:
    """The forwarder's latest status snapshot, or None when it is not running (file missing or stale)."""
    try:
        st = json.loads((control_dir() / "status.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(st, dict) or time.time() - float(st.get("ts") or 0) > max_age:
        return None
    return st


def _ago(ts: float) -> str:
    if not ts:
        return "never"
    secs = max(0, int(time.time() - ts))
    if secs < 90:
        return f"{secs}s ago"
    if secs < 5400:
        return f"{secs // 60}m ago"
    return f"{secs // 3600}h ago"


def _fmt_setting(v: Any) -> str:
    if isinstance(v, bool):
        return "on" if v else "off"
    if isinstance(v, list):
        return ", ".join(str(x) for x in v) or "(none)"
    return str(v) if v != "" else "(none)"


def fmt_forwarder_status(st: Optional[dict]) -> str:
    if st is None:
        return ("🛰 <b>Forwarder</b>: not running (no recent status).\n"
                "Start it (e.g. <code>python run_both.py</code>). Commands sent now are applied when it starts.\n\n"
                "<code>/fwd help</code>")
    lines = [f"🛰 <b>Forwarder</b> · {'⏸ PAUSED' if st.get('paused') else '🟢 RUNNING'}"
             + (" · 🧪 DRY-RUN" if (st.get("settings") or {}).get("dry_run") else "")]
    lines.append("• Sources: " + html.escape(", ".join(st.get("sources") or []) or "(none)"))
    job = st.get("job")
    if job:
        js = st.get("job_stats") or {}
        lines.append(f"• Backfill: <b>{html.escape(str(job.get('text')))}</b> · running {_ago(job.get('started') or 0).replace(' ago', '')} · "
                     f"sent {js.get('sent', 0)}, skipped {js.get('skipped', 0)}, failed {js.get('failed', 0)}")
    else:
        lines.append("• Backfill: idle")
    if st.get("queued_jobs"):
        lines.append(f"• Queued backfills: {st['queued_jobs']}")
    jn = st.get("joins") or {}
    if jn.get("running"):
        lines.append(f"• Join approval: <b>running</b> · {jn.get('approved', 0)} of {jn.get('target', 0)} approved, failed {jn.get('failed', 0)}")
    elif jn:
        lines.append(f"• Join approval: last run approved {jn.get('approved', 0)} of {jn.get('target', 0)}" + (" (stopped)" if jn.get("stopped") else ""))
    lines.append(f"• Live: forwarded <b>{st.get('live_forwarded', 0)}</b>, skipped {st.get('live_skipped', 0)} · last forward {_ago(st.get('last_forward') or 0)}")
    over = set(st.get("overridden") or [])
    lines.append("\n<b>Settings</b> (✎ = changed from DM)")
    for k, v in (st.get("settings") or {}).items():
        lines.append(f"{'✎ ' if k in over else '• '}<code>{k}</code> = <code>{html.escape(_fmt_setting(v))}</code>")
    lines.append("\n<code>/fwd help</code> · <code>/fwd set key value</code>")
    return "\n".join(lines)


def deliver_forwarder_replies(send: Any) -> int:
    """Pass the forwarder's out-*.json messages to send(chat_id, text) and delete them."""
    d = control_dir()
    n = 0
    if not d.is_dir():
        return 0
    for p in sorted(d.glob("out-*.json")):
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
            send(int(data["chat_id"]), str(data["text"]))
            n += 1
        except Exception as exc:
            log.warning("Bad forwarder message %s: %s", p.name, exc)
        try:
            p.unlink()
        except OSError:
            pass
    return n


def apply_saved_settings(cfg: Config, db: QueueDB) -> None:
    def _i(k: str, attr: str, lo: int, hi: int) -> None:
        v = db.get_setting(k)
        if v.isdigit():
            setattr(cfg, attr, max(lo, min(hi, int(v))))

    _i("interval", "interval_min", 1, 1440)
    _i("random_min", "random_min", 0, 1440)
    _i("random_max", "random_max", 0, 1440)
    _i("posts_per_run", "posts_per_run", 1, 100)
    cm = db.get_setting("caption_mode")
    if cm in ("tags", "full", "none"):
        cfg.caption_mode = cm
    eh = db.get_setting("extra_hashtags")
    if eh:
        cfg.extra_hashtags = "" if eh == "__NONE__" else eh
    qh = db.get_setting("quiet_hours")
    if qh:
        cfg.quiet_hours = None if qh == "__NONE__" else parse_quiet_hours(qh)
    cfg.chat_id = db.get_setting("chat_id") or cfg.env_chat_id


def parse_channel_ref(raw: str) -> Optional[Union[int, str]]:
    """'@name', 't.me/name', 'https://t.me/name' or a numeric id (-100...) -> value for Bot API chat_id."""
    r = (raw or "").strip()
    r = re.sub(r"^(https?://)?(t|telegram)\.me/", "", r, flags=re.I).strip("/ ")
    if re.fullmatch(r"-?\d{5,}", r):
        return int(r)
    r = r.lstrip("@")
    if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{3,}", r):
        return "@" + r
    return None


def check_channel(cfg: Config, ref: Union[int, str]) -> Tuple[Optional[dict], str]:
    """Ask Telegram about the channel/group. Returns (chat, "") when this bot can post there, else (chat or None, reason)."""
    try:
        chat = tg_call(cfg, "getChat", {"chat_id": ref})
    except TelegramError as exc:
        return None, f"Telegram can't find it ({exc.desc}). Add the bot to the channel as an admin first."
    try:
        me = tg_call(cfg, "getMe")
        member = tg_call(cfg, "getChatMember", {"chat_id": chat["id"], "user_id": me["id"]})
    except TelegramError as exc:
        return chat, f"I can't see my own role there ({exc.desc}). Make the bot an admin."
    status = member.get("status")
    if chat.get("type") == "channel":
        ok = status == "creator" or (status == "administrator" and member.get("can_post_messages"))
        why = "the bot must be an admin of the channel with the Post messages right"
    else:
        ok = status in ("creator", "administrator", "member")
        why = "the bot must be a member of the group"
    return chat, ("" if ok else why)


class _Health(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.end_headers()
        self.wfile.write(b"ok\n")

    do_HEAD = do_GET  # noqa: N815

    def log_message(self, *_args) -> None:
        pass


def run_bot(cfg: Config, db: QueueDB) -> None:
    apply_saved_settings(cfg, db)
    if cfg.port:
        threading.Thread(target=HTTPServer(("0.0.0.0", cfg.port), _Health).serve_forever, daemon=True).start()
        log.info("Health server listening on port %d", cfg.port)

    try:
        tg_call(cfg, "deleteWebhook", {"drop_pending_updates": False})
    except Exception as exc:
        log.warning("deleteWebhook failed: %s", exc)

    album_lock = threading.Lock()
    album_buf: Dict[str, dict] = {}
    next_run_box = [time.time() + cfg.next_delay_seconds()]
    restore_pending: Dict[int, float] = {}                   # chat id -> when a /restore preview stops being confirmable

    def send_reply(chat_id: int, text: str) -> None:
        try:
            tg_call(cfg, "sendMessage", {"chat_id": chat_id, "text": text, "parse_mode": "HTML"})
        except Exception as exc:
            log.warning("Admin reply failed: %s", exc)

    def flush_ready_albums(force: bool = False) -> None:
        now = time.time()
        ready: List[Tuple[str, dict]] = []
        with album_lock:
            for gid, rec in list(album_buf.items()):
                if force or (now - rec["ts"] >= 1.8):
                    ready.append((gid, album_buf.pop(gid)))
        for gid, rec in ready:
            added, item_id = db.enqueue(
                rec["media"], rec["msg_ids"], caption=rec["caption"],
                media_group_id=gid, origin_keys=rec["origins"],
            )
            if added:
                log.info("Queued album #%d (%d media, %d tag(s))", item_id, len(rec["media"]), len(extract_hashtags(rec["caption"])))
            else:
                log.info("Skipped duplicate album (mg=%s)", gid)

    def fmt_status() -> str:
        st = db.stats()
        paused = db.get_setting("paused", "0") == "1"
        rem = max(0, int(next_run_box[0] - time.time()))
        mins, secs = divmod(rem, 60)
        sched = (
            f"random {cfg.random_min}–{cfg.random_max}m"
            if (cfg.random_min > 0 and cfg.random_max >= cfg.random_min)
            else f"every {cfg.interval_min}m"
        )
        return (
            f"📦 <b>Queue Poster Bot</b> · {'⏸ PAUSED' if paused else '🟢 RUNNING'}\n\n"
            f"• Queued: <b>{st['queued']}</b> ({st['queued_albums']} albums, {st['queued_singles']} singles)\n"
            f"• Posted: <b>{st['posted']}</b> · Failed: <b>{st['failed']}</b> · Deduped keys: <b>{st['seen_keys']}</b>\n"
            f"• Schedule: <b>{sched}</b> ({cfg.posts_per_run}/drop) · Next in <b>{mins}m {secs:02d}s</b>\n"
            f"• Channel: <code>{html.escape(str(cfg.chat_id))}</code>\n"
            f"• Caption: <b>{html.escape(cfg.caption_mode)}</b> · Extra tags: <code>{html.escape(cfg.extra_hashtags or '(none)')}</code>\n\n"
            + (f"⚠️ {st['failed']} failed item(s): <code>/retry</code> puts them back.\n" if st["failed"] else "")
            + "\nCommands: <code>/post [n]</code> · <code>/pause</code> · <code>/resume</code> · "
            "<code>/set interval 45</code> · <code>/set random 30 90</code> · <code>/retry</code> · <code>/clear</code> · <code>/fwd</code> · <code>/backup</code> · <code>/restore</code> · <code>/update</code>"
        )

    def scheduler_loop() -> None:
        while not STOP.is_set():
            flush_ready_albums(force=False)
            deliver_forwarder_replies(send_reply)
            paused = db.get_setting("paused", "0") == "1"
            now = time.time()
            if not paused and not in_quiet_hours(cfg.quiet_hours) and now >= next_run_box[0]:
                sent = post_random_batch(cfg, db)
                if sent == 0:
                    log.info("Queue empty; waiting for next interval.")
                next_run_box[0] = time.time() + cfg.next_delay_seconds()
            WAKE.clear()
            WAKE.wait(1.0)
        flush_ready_albums(force=True)

    threading.Thread(target=scheduler_loop, daemon=True).start()
    register_commands(cfg)
    hours = env_int("SELF_UPDATE_HOURS", 6, 1, 24 * 30)
    if (os.environ.get("SELF_UPDATE") or "").strip().lower() in ("1", "true", "yes", "on"):
        def auto_update_loop() -> None:
            while not STOP.wait(hours * 3600):
                status, changed, _err = self_update()
                if status == "updated":
                    log.info("Auto-update installed %s; restarting.", ", ".join(changed))
                    RESTART.set()
                    STOP.set()
                    WAKE.set()

        threading.Thread(target=auto_update_loop, daemon=True).start()
    log.info("Queue Poster Bot started -> target %s", cfg.chat_id)

    offset = 0
    while not STOP.is_set():
        try:
            updates = tg_call(
                cfg,
                "getUpdates",
                {"offset": offset, "timeout": 20, "allowed_updates": ["message"]},
                timeout=30,
            )
            for upd in updates or []:
                offset = max(offset, int(upd["update_id"]) + 1)
                msg = upd.get("message")
                if not isinstance(msg, dict):
                    continue
                chat = msg.get("chat") or {}
                if chat.get("type") != "private":
                    continue
                uid = (msg.get("from") or {}).get("id")
                chat_id = int(chat["id"])
                if uid not in cfg.admin_ids:
                    continue                                            # only listed admins can feed or control the bot

                text = str(msg.get("text") or "").strip()
                if text.startswith("/"):
                    parts = text.split()
                    cmd = parts[0].split("@")[0].lower()
                    args = parts[1:]
                    if cmd in ("/start", "/status", "/help"):
                        send_reply(chat_id, fmt_status())
                    elif cmd == "/pause":
                        db.set_setting("paused", "1")
                        send_reply(chat_id, "⏸ Scheduled posting <b>paused</b>.")
                    elif cmd == "/resume":
                        db.set_setting("paused", "0")
                        WAKE.set()
                        send_reply(chat_id, "▶️ Scheduled posting <b>resumed</b>.")
                    elif cmd == "/post":
                        flush_ready_albums(force=True)
                        n_req = int(args[0]) if args and args[0].isdigit() else cfg.posts_per_run
                        sent = post_random_batch(cfg, db, max(1, min(100, n_req)))
                        send_reply(chat_id, f"✅ Posted <b>{sent}</b> item(s) to channel." if sent else "⚠️ Queue is empty.")
                    elif cmd in ("/fwd", "/forwarder", "/backfill"):
                        fargs = (["backfill"] + args) if cmd == "/backfill" else args
                        sub = fargs[0].lower() if fargs else "status"
                        rest = fargs[1:]
                        running = read_forwarder_status() is not None
                        if sub in ("status", "show"):
                            send_reply(chat_id, fmt_forwarder_status(read_forwarder_status()))
                        elif sub in ("help", "?"):
                            send_reply(chat_id, FWD_HELP)
                        elif sub == "set":
                            if len(rest) < 2:
                                st_now = read_forwarder_status()
                                keys = ", ".join((st_now or {}).get("settings", {}).keys()) or "see /fwd help"
                                send_reply(chat_id, "Usage: <code>/fwd set key value</code>\nKeys: <code>" + html.escape(keys) + "</code>")
                            else:
                                send_control("set", {"key": rest[0], "value": " ".join(rest[1:])}, chat_id)
                                if not running:
                                    send_reply(chat_id, "ℹ️ The forwarder is not running; this applies when it starts.")
                        elif sub == "backfill":
                            job, err = parse_backfill_args(rest)
                            if job is None:
                                send_reply(chat_id, f"⚠️ {html.escape(err)}\n\n" + FWD_HELP)
                            else:
                                send_control("backfill", job, chat_id)
                                send_reply(chat_id, "📨 Sent to the forwarder." if running else "ℹ️ The forwarder is not running; the backfill starts when it does.")
                        elif sub in ("source", "sources", "src"):
                            if not rest or rest[0].lower() in ("list", "show"):
                                st_now = read_forwarder_status()
                                srcs = (st_now or {}).get("sources") or []
                                cfgd = ((st_now or {}).get("settings") or {}).get("sources") or []
                                send_reply(chat_id, "📡 <b>Sources</b>: " + (html.escape(", ".join(srcs)) if srcs else "(none resolved)")
                                           + ("\nConfigured: <code>" + html.escape(", ".join(cfgd)) + "</code>" if cfgd else "")
                                           + ("\n⚠️ " + html.escape("; ".join(st_now.get("problems") or [])) if (st_now or {}).get("problems") else ""))
                            else:
                                parsed, err = parse_fwd_source_args(rest)
                                if parsed is None:
                                    send_reply(chat_id, f"⚠️ {html.escape(err)}")
                                else:
                                    send_control("set", {"key": parsed[0], "value": parsed[1]}, chat_id)
                                    if not running:
                                        send_reply(chat_id, "ℹ️ The forwarder is not running; this applies when it starts.")
                        elif sub == "target":
                            arg = rest[0] if rest else ""
                            if not arg:
                                st_now = read_forwarder_status()
                                cur = ((st_now or {}).get("settings") or {}).get("target") or "(none)"
                                send_reply(chat_id, f"🎯 Forwarder target: <code>{html.escape(str(cur))}</code>\n"
                                                    "<code>/fwd target here</code> sets it to this bot.")
                            else:
                                if arg.lower() in ("here", "me", "this"):
                                    try:
                                        uname = str(tg_call(cfg, "getMe").get("username") or "")
                                    except TelegramError as exc:
                                        uname = ""
                                        send_reply(chat_id, f"⚠️ Couldn't read this bot's username: {html.escape(str(exc))}")
                                    arg = "@" + uname if uname else ""
                                if arg:
                                    send_control("set", {"key": "target", "value": arg}, chat_id)
                                    if not running:
                                        send_reply(chat_id, "ℹ️ The forwarder is not running; this applies when it starts.")
                        elif sub in ("joins", "join"):
                            jargs, err = parse_joins_args(rest)
                            if jargs is None:
                                send_reply(chat_id, f"⚠️ {html.escape(err)}")
                            elif not running:
                                send_reply(chat_id, "ℹ️ The forwarder is not running; start it first (join requests need its user session).")
                            else:
                                send_control("joins", jargs, chat_id)
                        elif sub in ("pause", "resume", "cancel", "restart"):
                            send_control(sub, {}, chat_id)
                            if not running:
                                send_reply(chat_id, "ℹ️ The forwarder is not running; this applies when it starts.")
                        elif sub == "reset":
                            send_control("reset", {"source": rest[0] if rest else ""}, chat_id)
                        else:
                            send_reply(chat_id, FWD_HELP)
                    elif cmd == "/backup":
                        if not (gist_backup and gist_backup.enabled()):
                            send_reply(chat_id, "Backups are off. Set <code>GIST_TOKEN</code> (a GitHub token with only the gist scope).")
                        else:
                            try:
                                flush_ready_albums(force=True)
                                res = gist_backup.backup(cfg.db_path, gist_backup.default_paths()[1], force=True)
                                send_reply(chat_id, "☁️ Backup saved to your gist." if res == "uploaded" else f"Backup: {res}.")
                            except Exception as exc:
                                send_reply(chat_id, f"⚠️ Backup failed: {html.escape(str(exc)[:200])}")
                    elif cmd == "/restore":
                        if not (gist_backup and gist_backup.enabled()):
                            send_reply(chat_id, "Backups are off. Set <code>GIST_TOKEN</code> (a GitHub token with only the gist scope).")
                        elif args and args[0].lower() == "confirm":
                            if restore_pending.pop(chat_id, 0) < time.time():
                                send_reply(chat_id, "Nothing to confirm (or it timed out). Send <code>/restore</code> first.")
                            else:
                                try:
                                    done = gist_backup.restore_now(cfg.db_path, gist_backup.default_paths()[1])
                                except Exception as exc:
                                    send_reply(chat_id, f"⚠️ Restore failed, nothing was replaced: {html.escape(str(exc)[:250])}")
                                else:
                                    send_reply(chat_id, "✅ Restored: " + html.escape(", ".join(done)) + ".\nRestarting to load it…")
                                    if read_forwarder_status() is not None and not os.environ.get("RUN_BOTH"):
                                        send_control("restart", {}, chat_id)
                                    RESTART.set()
                                    STOP.set()
                                    WAKE.set()
                        else:
                            try:
                                info = gist_backup.describe_remote()
                            except Exception as exc:
                                info = None
                                send_reply(chat_id, f"⚠️ Couldn't read the gist: {html.escape(str(exc)[:250])}")
                            else:
                                if not info:
                                    send_reply(chat_id, "No backup found in your gist yet. Use <code>/backup</code> first.")
                                else:
                                    restore_pending[chat_id] = time.time() + 120
                                    st_now = db.stats()
                                    send_reply(chat_id, (
                                        f"☁️ <b>Backup</b> from <code>{html.escape(info['updated'] or 'unknown')}</code>: "
                                        f"{info['queued']} queued, {info['failed']} failed, {info['posted_keys']} posted/dedupe keys"
                                        f"{', forwarder checkpoint' if info['has_state'] else ''}"
                                        f"{', forwarder settings' if info['has_settings'] else ''}.\n\n"
                                        f"⚠️ This <b>replaces</b> the current queue ({st_now['queued']} queued), bot settings and forwarder data, "
                                        "then restarts the bot. A copy of what you have now is kept next to the files as <code>*.pre-restore</code>.\n"
                                        "Send <code>/restore confirm</code> within 2 minutes to go ahead."))
                    elif cmd == "/update":
                        send_reply(chat_id, "🔄 Checking GitHub for a new version…")
                        status, changed, err = self_update()
                        if status == "updated":
                            send_reply(chat_id, "✅ Updated: <code>" + html.escape(", ".join(changed)) + "</code>\nRestarting now…")
                            flush_ready_albums(force=True)
                            RESTART.set()
                            STOP.set()
                            WAKE.set()
                        elif status == "current":
                            send_reply(chat_id, "✅ Already up to date.")
                        else:
                            send_reply(chat_id, f"⚠️ Update failed, nothing was changed: {html.escape(err[:300])}")
                    elif cmd == "/retry":
                        n_back = db.requeue_failed()
                        send_reply(chat_id, f"🔁 Put <b>{n_back}</b> failed item(s) back in the queue." if n_back else "No failed items.")
                    elif cmd == "/clear":
                        removed = db.clear_queued()
                        send_reply(chat_id, f"🗑 Cleared <b>{removed}</b> queued item(s) (posted history preserved).")
                    elif cmd == "/set" and len(args) >= 2:
                        k = args[0].lower()
                        val = " ".join(args[1:]).strip()
                        if k == "interval" and val.isdigit():
                            db.set_setting("interval", val)
                            db.set_setting("random_min", "0")
                            db.set_setting("random_max", "0")
                            apply_saved_settings(cfg, db)
                            next_run_box[0] = time.time() + cfg.next_delay_seconds()
                            send_reply(chat_id, f"✅ Fixed interval set to <b>{cfg.interval_min}m</b>.")
                        elif k == "random" and len(args) >= 3 and args[1].isdigit() and args[2].isdigit():
                            lo, hi = int(args[1]), int(args[2])
                            if lo > hi:
                                lo, hi = hi, lo
                            db.set_setting("random_min", str(lo))
                            db.set_setting("random_max", str(hi))
                            apply_saved_settings(cfg, db)
                            next_run_box[0] = time.time() + cfg.next_delay_seconds()
                            send_reply(chat_id, f"✅ Random interval set to <b>{lo}–{hi}m</b>.")
                        elif k in ("posts_per_run", "count") and val.isdigit():
                            db.set_setting("posts_per_run", val)
                            apply_saved_settings(cfg, db)
                            send_reply(chat_id, f"✅ Posts per drop set to <b>{cfg.posts_per_run}</b>.")
                        elif k == "caption_mode" and val.lower() in ("tags", "full", "none"):
                            db.set_setting("caption_mode", val.lower())
                            apply_saved_settings(cfg, db)
                            send_reply(chat_id, f"✅ Caption mode set to <b>{cfg.caption_mode}</b>.")
                        elif k == "extra_hashtags":
                            db.set_setting("extra_hashtags", "__NONE__" if val.lower() == "none" else val)
                            apply_saved_settings(cfg, db)
                            send_reply(chat_id, f"✅ Extra hashtags set to <code>{html.escape(cfg.extra_hashtags or '(none)')}</code>.")
                        elif k in ("channel", "target", "chat", "chat_id"):
                            if val.lower() in ("reset", "default"):
                                db.set_setting("chat_id", "")
                                apply_saved_settings(cfg, db)
                                send_reply(chat_id, f"✅ Posting channel back to <code>{html.escape(str(cfg.chat_id))}</code> (from .env).")
                            else:
                                ref = parse_channel_ref(val)
                                if ref is None:
                                    send_reply(chat_id, "Use <code>/set channel @yourchannel</code> or the numeric id (<code>-1001234567890</code>).")
                                else:
                                    chat_info, why = check_channel(cfg, ref)
                                    if why:
                                        send_reply(chat_id, f"⚠️ Not changed: {html.escape(why)}")
                                    else:
                                        db.set_setting("chat_id", str(chat_info["id"]))
                                        apply_saved_settings(cfg, db)
                                        send_reply(chat_id, f"✅ Posting to <b>{html.escape(str(chat_info.get('title') or chat_info.get('username') or ref))}</b> "
                                                            f"(<code>{chat_info['id']}</code>). Takes effect from the next drop.")
                        elif k == "quiet_hours":
                            if val.lower() == "none":
                                db.set_setting("quiet_hours", "__NONE__")
                                apply_saved_settings(cfg, db)
                                send_reply(chat_id, "✅ Quiet hours <b>off</b>.")
                            elif parse_quiet_hours(val):
                                db.set_setting("quiet_hours", val)
                                apply_saved_settings(cfg, db)
                                send_reply(chat_id, f"✅ Quiet hours set to <b>{html.escape(val)}</b>.")
                            else:
                                send_reply(chat_id, "Use <code>/set quiet_hours 23:30-07:00</code> or <code>/set quiet_hours none</code>.")
                        else:
                            send_reply(chat_id, "Usage: <code>/set interval 60</code> · <code>/set random 30 90</code> · <code>/set posts_per_run 1</code> · <code>/set caption_mode tags|full|none</code> · <code>/set extra_hashtags #tag</code> · <code>/set quiet_hours 23:30-07:00</code> · <code>/set channel @yourchannel</code>")
                    elif cmd == "/set":
                        send_reply(chat_id, "Usage: <code>/set interval 60</code> · <code>/set random 30 90</code> · <code>/set posts_per_run 1</code> · <code>/set caption_mode tags|full|none</code> · <code>/set extra_hashtags #tag</code> · <code>/set quiet_hours 23:30-07:00</code> · <code>/set channel @yourchannel</code>")
                    else:
                        send_reply(chat_id, fmt_status())
                    continue

                media = extract_media_item(msg)
                if not media:
                    continue
                cap = str(msg.get("caption") or "").strip()
                mid = int(msg["message_id"])
                orig_k = extract_origin_key(msg)
                mgid = str(msg.get("media_group_id") or "").strip()

                if mgid:
                    with album_lock:
                        rec = album_buf.setdefault(mgid, {"media": [], "msg_ids": [], "caption": "", "origins": [], "ts": time.time()})
                        rec["media"].append(media)
                        rec["msg_ids"].append(mid)
                        if cap and not rec["caption"]:
                            rec["caption"] = cap
                        if orig_k:
                            rec["origins"].append(orig_k)
                        rec["ts"] = time.time()
                else:
                    added, item_id = db.enqueue([media], [mid], caption=cap, origin_keys=[orig_k] if orig_k else [])
                    if added:
                        log.info("Queued single #%d (%s, %d tag(s))", item_id, media["type"], len(extract_hashtags(cap)))
                    else:
                        log.info("Skipped duplicate single (msg=%d)", mid)
        except Exception as exc:
            if not STOP.is_set():
                log.warning("Polling error: %s", exc)
                STOP.wait(5)
    if RESTART.is_set():
        try:                                                # confirm handled updates so /update is not delivered again
            tg_call(cfg, "getUpdates", {"offset": offset, "timeout": 0, "limit": 1})
        except Exception:
            pass


def main() -> int:
    load_env_file(Path(__file__).resolve().parent / ".env")
    if not os.environ.get("TZ"):
        os.environ["TZ"] = "Asia/Kolkata"
    if hasattr(time, "tzset"):
        time.tzset()

    cfg = Config()
    if not cfg.token or not cfg.chat_id:
        sys.exit("Set TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID in .env.")
    if not cfg.admin_ids:
        sys.exit("Set ADMIN_USER_ID in .env (your numeric Telegram user ID). Without it anyone could feed or control the bot.")

    def _stop(*_args) -> None:
        STOP.set()
        WAKE.set()

    signal.signal(signal.SIGINT, _stop)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _stop)

    state_path = gist_backup.default_paths()[1] if gist_backup else Path("forwarder_state.json")
    backup_on = bool(gist_backup and gist_backup.enabled())
    if backup_on:
        try:
            gist_backup.restore_if_missing(cfg.db_path, state_path)
        except Exception as exc:
            log.warning("Could not restore from gist (starting with local data): %s", exc)

    db = QueueDB(cfg.db_path)
    if backup_on:
        threading.Thread(
            target=gist_backup.run_loop,
            args=(cfg.db_path, state_path, STOP, env_int("BACKUP_MINUTES", 15, 1, 1440)),
            daemon=True,
        ).start()
    try:
        run_bot(cfg, db)
        if backup_on:
            try:
                gist_backup.backup(cfg.db_path, state_path)            # last copy before exit / restart
            except Exception as exc:
                log.warning("Final backup failed: %s", exc)
    finally:
        db.close()
    if RESTART.is_set():
        if os.environ.get("RUN_BOTH"):
            return RESTART_EXIT_CODE                                   # run_both.py restarts both programs
        log.info("Restarting with the new version...")
        try:
            os.execv(sys.executable, [sys.executable, str(Path(__file__).resolve())] + sys.argv[1:])
        except OSError as exc:
            log.warning("Could not restart (%s); the new version loads at the next start.", exc)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
