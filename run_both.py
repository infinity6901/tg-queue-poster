#!/usr/bin/env python3
"""
run_both.py — run channel_forwarder.py and queue_poster_bot.py together
=====================================================================

For hosts that give you one startup command. Standard library only.

  python run_both.py

What it does:
  1. Restores missing data (queue database, forwarder checkpoint) from your GitHub gist, if GIST_TOKEN is set.
  2. Starts the queue poster, and the forwarder when TG_API_ID and TG_API_HASH are set. SOURCE_CHANNELS and TARGET_BOT
     are optional: leave them out and set them from the admin DM instead (/fwd source add @chan, /fwd target here).
  3. Restarts either one if it crashes (with a growing delay).
  4. When the poster exits with code 75 (after /update), restarts both so the new code is used.
     When the forwarder exits with code 76 (after /fwd set sources|target, /fwd restart), restarts just the forwarder.
  5. If a freshly updated version keeps crashing at once, puts the previous files (*.bak) back.

Optional environment:
  FORWARDER_ARGS=                # extra forwarder flags, e.g. "--backfill 50"
  RUN_FORWARDER=1                # 0 = run only the poster
"""

from __future__ import annotations

import logging
import os
import shlex
import signal
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, List

HERE = Path(__file__).resolve().parent
RESTART_EXIT_CODE = 75                                      # poster: restart both (after /update)
FORWARDER_RESTART_CODE = 76                                 # forwarder: restart just itself (after /fwd set sources ...)
FAST_CRASH_SECONDS = 30
ROLLBACK_AFTER = 3

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("run_both")


def load_env_file(path: Path) -> None:
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        key, val = key.strip(), val.split(" #")[0].strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = val


def build_commands() -> Dict[str, List[str]]:
    """name -> argv for each program that should run."""
    cmds = {"poster": [sys.executable, str(HERE / "queue_poster_bot.py")]}
    wanted = (os.environ.get("RUN_FORWARDER") or "1").strip().lower() not in ("0", "false", "no", "off")
    fwd = HERE / "channel_forwarder.py"
    if wanted and fwd.is_file():
        if os.environ.get("TG_API_ID") and os.environ.get("TG_API_HASH"):
            cmds["forwarder"] = [sys.executable, str(fwd)] + shlex.split(os.environ.get("FORWARDER_ARGS") or "")
            if not os.environ.get("SOURCE_CHANNELS") or not os.environ.get("TARGET_BOT"):
                log.info("Forwarder starts without SOURCE_CHANNELS/TARGET_BOT: set them from the admin DM "
                         "(/fwd source add @chan, /fwd target here) unless already saved there.")
        else:
            log.warning("Forwarder not started: set TG_API_ID and TG_API_HASH.")
    return cmds


def rollback_files() -> List[str]:
    """Put every *.bak back over its file. Returns the restored names."""
    restored = []
    for name in ("queue_poster_bot.py", "gist_backup.py", "run_both.py", "channel_forwarder.py"):
        bak = HERE / (name + ".bak")
        if bak.is_file():
            shutil.copy2(bak, HERE / name)
            bak.unlink()
            restored.append(name)
    return restored


def restore_from_gist() -> None:
    try:
        import gist_backup
        if gist_backup.enabled():
            db, state = gist_backup.default_paths()
            gist_backup.restore_if_missing(db, state)
    except Exception as exc:
        log.warning("Restore from gist skipped: %s", exc)


class Supervisor:
    def __init__(self, commands: Dict[str, List[str]]) -> None:
        self.commands = commands
        self.procs: Dict[str, subprocess.Popen] = {}
        self.started: Dict[str, float] = {}
        self.delay: Dict[str, float] = {n: 5.0 for n in commands}
        self.retry_at: Dict[str, float] = {}
        self.fast_crashes = 0
        self.after_update = False
        self.stopping = False

    def start(self, name: str) -> None:
        env = dict(os.environ, RUN_BOTH="1", PYTHONUNBUFFERED="1")
        self.procs[name] = subprocess.Popen(self.commands[name], cwd=str(HERE), env=env)
        self.started[name] = time.time()
        log.info("Started %s (pid %d)", name, self.procs[name].pid)

    def stop_all(self) -> None:
        for p in self.procs.values():
            if p.poll() is None:
                p.terminate()
        deadline = time.time() + 15
        for p in self.procs.values():
            try:
                p.wait(max(0.1, deadline - time.time()))
            except subprocess.TimeoutExpired:
                p.kill()
        self.procs.clear()

    def restart_everything(self) -> None:
        log.info("Update installed: restarting both programs.")
        self.stop_all()
        self.after_update = True
        for n in self.commands:
            self.start(n)

    def step(self) -> None:
        """One pass: look at each program and react to any that exited."""
        for name in list(self.commands):
            p = self.procs.get(name)
            if p is None:
                if time.time() >= self.retry_at.get(name, 0):
                    self.start(name)
                continue
            code = p.poll()
            if code is None:
                if time.time() - self.started[name] > 60:
                    self.delay[name] = 5.0
                    self.after_update = False
                continue
            del self.procs[name]
            if name == "poster" and code == RESTART_EXIT_CODE:
                self.restart_everything()
                return
            if name == "forwarder" and code == FORWARDER_RESTART_CODE:
                log.info("Forwarder asked for a restart.")
                self.start("forwarder")
                continue
            lived = time.time() - self.started[name]
            log.warning("%s exited with code %s after %.0fs", name, code, lived)
            if self.after_update and lived < FAST_CRASH_SECONDS:
                self.fast_crashes += 1
                if self.fast_crashes >= ROLLBACK_AFTER:
                    restored = rollback_files()
                    log.error("The updated version keeps crashing; restored %s", ", ".join(restored) or "nothing (no .bak files)")
                    self.fast_crashes = 0
                    self.after_update = False
                    self.stop_all()
                    self.delay = {n: 5.0 for n in self.commands}
                    self.retry_at = {}
                    return
            self.retry_at[name] = time.time() + self.delay[name]
            self.delay[name] = min(300.0, self.delay[name] * 2)


def supervise(commands: Dict[str, List[str]]) -> int:
    sup = Supervisor(commands)

    def _stop(*_a) -> None:
        sup.stopping = True

    signal.signal(signal.SIGINT, _stop)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _stop)
    while not sup.stopping:
        sup.step()
        time.sleep(1)
    log.info("Stopping...")
    sup.stop_all()
    return 0


def main() -> int:
    load_env_file(HERE / ".env")
    if not os.environ.get("TZ"):
        os.environ["TZ"] = "Asia/Kolkata"
    restore_from_gist()
    return supervise(build_commands())


if __name__ == "__main__":
    raise SystemExit(main())
