import json, os, sys, tempfile, time, unittest
from pathlib import Path
from unittest import mock
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import gist_backup as g
import queue_poster_bot as q
import run_both as rb


def media(n):
    return {"type": "photo", "file_id": f"f{n}", "file_unique_id": f"u{n}"}


class FakeGist:
    """In-memory stand-in for the GitHub gist API."""
    def __init__(self):
        self.files = None
        self.calls = []

    def api(self, method, path, body=None, timeout=40):
        self.calls.append((method, path))
        if method == "GET" and path.startswith("/gists?"):
            return [{"id": "G1", "description": g.DESCRIPTION}] if self.files is not None else []
        if method == "GET":
            return {"files": {k: {"content": v} for k, v in self.files.items()}}
        if method == "POST":
            self.files = {k: v["content"] for k, v in body["files"].items()}
            return {"id": "G1"}
        if method == "PATCH":
            self.files.update({k: v["content"] for k, v in body["files"].items()})
            return {}


class Backup(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.d = Path(self.tmp.name)
        self.fake = FakeGist()
        g._last_hash = ""
        g._gist_id_cache = ""
        self.env = mock.patch.dict(os.environ, {"GIST_TOKEN": "x", "GIST_ID": ""})
        self.env.start()
        self.p = mock.patch.object(g, "_api", self.fake.api)
        self.p.start()

    def tearDown(self):
        self.p.stop(); self.env.stop(); self.tmp.cleanup()

    def test_roundtrip_restore_after_wipe(self):
        db_path, state = self.d / "a" / "q.db", self.d / "state.json"
        db = q.QueueDB(db_path)
        db.enqueue([media(1)], [1], "#a", media_group_id="mg1")
        db.enqueue([media(2)], [2], "#b")
        row = db.claim_random(1)[0]
        db.mark_posted(row["id"])
        db.set_setting("interval", "30")
        db.close()
        state.write_text('{"123": 99}')
        self.assertEqual(g.backup(db_path, state), "uploaded")
        self.assertEqual(g.backup(db_path, state), "unchanged")
        # the host wipes everything
        db_path.unlink(); state.unlink()
        new_db, new_state = self.d / "b" / "q.db", self.d / "state2.json"
        self.assertEqual(sorted(g.restore_if_missing(new_db, new_state)), ["forwarder state", "queue"])
        self.assertEqual(json.loads(new_state.read_text()), {"123": 99})
        db2 = q.QueueDB(new_db)
        self.assertEqual(db2.get_setting("interval"), "30")
        st = db2.stats()
        self.assertEqual((st["queued"], st["posted"]), (1, 1))
        # posted media is dedupe-protected after the restore
        self.assertFalse(db2.enqueue([media(1)], [9])[0] and db2.enqueue([media(2)], [9])[0])

    def test_restore_now_replaces_and_keeps_safety_copy(self):
        db_path, state = self.d / "q.db", self.d / "state.json"
        db = q.QueueDB(db_path)
        db.enqueue([media(1)], [1])
        db.set_setting("interval", "30")
        db.close()
        state.write_text('{"1": 5}')
        g.backup(db_path, state)
        info = g.describe_remote()
        self.assertEqual((info["queued"], info["has_state"]), (1, True))
        # local data drifts after the backup
        db = q.QueueDB(db_path)
        db.enqueue([media(2)], [2]); db.enqueue([media(3)], [3])
        db.set_setting("interval", "99")
        db.close()
        state.write_text('{"1": 77}')
        done = g.restore_now(db_path, state)
        self.assertIn("queue and bot settings", done)
        db = q.QueueDB(db_path)
        self.assertEqual(db.stats()["queued"], 1)
        self.assertEqual(db.get_setting("interval"), "30")
        db.close()
        self.assertEqual(json.loads(state.read_text()), {"1": 5})
        # the pre-restore copies hold what was there before
        old = q.QueueDB(Path(str(db_path) + ".pre-restore"))
        self.assertEqual(old.stats()["queued"], 3)
        old.close()
        self.assertEqual(json.loads((self.d / "state.json.pre-restore").read_text()), {"1": 77})

    def test_restore_now_without_backup_changes_nothing(self):
        self.fake.files = None
        db_path, state = self.d / "q.db", self.d / "s.json"
        q.QueueDB(db_path).enqueue([media(1)], [1])
        self.assertIsNone(g.describe_remote())
        with self.assertRaises(RuntimeError):
            g.restore_now(db_path, state)
        self.assertEqual(q.QueueDB(db_path).stats()["queued"], 1)

    def test_nothing_overwritten_when_present_and_disabled(self):
        db_path, state = self.d / "q.db", self.d / "s.json"
        q.QueueDB(db_path).enqueue([media(1)], [1])
        state.write_text("{}")
        self.assertEqual(g.restore_if_missing(db_path, state), [])
        with mock.patch.dict(os.environ, {"GIST_TOKEN": ""}):
            self.assertEqual(g.backup(db_path, state), "disabled")

    def test_pack_roundtrip(self):
        self.assertEqual(g.unpack(g.pack({"a": [1, 2]})), {"a": [1, 2]})


class Update(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.d = Path(self.tmp.name)
        (self.d / "queue_poster_bot.py").write_text("# old\ndef run_bot(): pass\n")
        (self.d / "run_both.py").write_text("# old\ndef supervise(): pass\n")

    def tearDown(self):
        self.tmp.cleanup()

    def fake(self, texts):
        return lambda url: texts[url.rsplit("/", 1)[1]]

    def test_updates_all_and_keeps_bak(self):
        new = {"queue_poster_bot.py": "# new\ndef run_bot(): pass\n", "run_both.py": "# old\ndef supervise(): pass\n"}
        with mock.patch.object(q, "_fetch_text", self.fake(new)), mock.patch.object(q, "__file__", str(self.d / "queue_poster_bot.py")):
            st, changed, err = q.self_update(self.d)
        self.assertEqual((st, changed), ("updated", ["queue_poster_bot.py"]))
        self.assertIn("# new", (self.d / "queue_poster_bot.py").read_text())
        self.assertIn("# old", (self.d / "queue_poster_bot.py.bak").read_text())

    def test_current(self):
        same = {n: (self.d / n).read_text() for n in ("queue_poster_bot.py", "run_both.py")}
        with mock.patch.object(q, "_fetch_text", self.fake(same)), mock.patch.object(q, "__file__", str(self.d / "queue_poster_bot.py")):
            self.assertEqual(q.self_update(self.d)[0], "current")

    def test_bad_download_changes_nothing(self):
        bad = {"queue_poster_bot.py": "# new\ndef run_bot(): pass\n", "run_both.py": "def supervise(:\n"}
        with mock.patch.object(q, "_fetch_text", self.fake(bad)), mock.patch.object(q, "__file__", str(self.d / "queue_poster_bot.py")):
            st = q.self_update(self.d)[0]
        self.assertEqual(st, "failed")
        self.assertIn("# old", (self.d / "queue_poster_bot.py").read_text())
        wrong = {"queue_poster_bot.py": "<html>404</html>", "run_both.py": "x"}
        with mock.patch.object(q, "_fetch_text", self.fake(wrong)), mock.patch.object(q, "__file__", str(self.d / "queue_poster_bot.py")):
            self.assertEqual(q.self_update(self.d)[0], "failed")

    def test_https_only(self):
        with self.assertRaises(ValueError):
            q._fetch_text("http://example.com/x.py")


class Misc(unittest.TestCase):
    def test_multiple_admins(self):
        with mock.patch.dict(os.environ, {"ADMIN_USER_ID": "111, 222;333", "TELEGRAM_BOT_TOKEN": "t", "TELEGRAM_CHAT_ID": "1"}):
            self.assertEqual(q.Config().admin_ids, {111, 222, 333})

    def test_register_commands(self):
        with mock.patch.dict(os.environ, {"ADMIN_USER_ID": "1,2", "TELEGRAM_BOT_TOKEN": "t", "TELEGRAM_CHAT_ID": "1"}):
            cfg = q.Config()
        calls = []
        with mock.patch.object(q, "tg_call", lambda c, m, p=None, timeout=40: calls.append((m, p))):
            q.register_commands(cfg)
        self.assertEqual(len(calls), 2)
        self.assertTrue(all(m == "setMyCommands" for m, _ in calls))
        names = [c["command"] for c in json.loads(calls[0][1]["commands"])]
        self.assertIn("update", names)
        self.assertIn("backup", names)

    def test_register_commands_falls_back_to_default(self):
        with mock.patch.dict(os.environ, {"ADMIN_USER_ID": "1", "TELEGRAM_BOT_TOKEN": "t", "TELEGRAM_CHAT_ID": "1"}):
            cfg = q.Config()
        calls = []

        def fake(c, m, p=None, timeout=40):
            calls.append(p)
            if p and "scope" in p:
                raise q.TelegramError(400, m, "chat not found")
        with mock.patch.object(q, "tg_call", fake):
            q.register_commands(cfg)
        self.assertEqual(len(calls), 2)
        self.assertNotIn("scope", calls[1])

    def test_forwarder_restart_code_restarts_only_forwarder(self):
        sup = rb.Supervisor({"poster": ["x"], "forwarder": ["y"]})

        class P:
            def __init__(self, code): self.code, self.pid = code, 1
            def poll(self): return self.code
        started = []
        sup.start = lambda n: (started.append(n), sup.procs.__setitem__(n, P(None)), sup.started.__setitem__(n, time.time()))
        sup.procs = {"poster": P(None), "forwarder": P(76)}
        sup.started = {"poster": time.time(), "forwarder": time.time()}
        sup.step()
        self.assertEqual(started, ["forwarder"])
        self.assertEqual(sup.fast_crashes, 0)

    def test_launcher_commands_and_rollback(self):
        with mock.patch.dict(os.environ, {"TG_API_ID": "", "SOURCE_CHANNELS": ""}):
            self.assertEqual(list(rb.build_commands()), ["poster"])
        with tempfile.TemporaryDirectory() as d, mock.patch.object(rb, "HERE", Path(d)), mock.patch.dict(
                os.environ, {"TG_API_ID": "1", "TG_API_HASH": "h", "SOURCE_CHANNELS": "@a", "FORWARDER_ARGS": "--backfill 5"}):
            (Path(d) / "channel_forwarder.py").write_text("")
            cmds = rb.build_commands()
        self.assertEqual(cmds["forwarder"][-2:], ["--backfill", "5"])
        with tempfile.TemporaryDirectory() as d, mock.patch.object(rb, "HERE", Path(d)), mock.patch.dict(
                os.environ, {"TG_API_ID": "1", "TG_API_HASH": "h", "SOURCE_CHANNELS": "", "TARGET_BOT": ""}):
            (Path(d) / "channel_forwarder.py").write_text("")
            self.assertIn("forwarder", rb.build_commands())          # sources/target can come from the admin DM
        with tempfile.TemporaryDirectory() as d, mock.patch.object(rb, "HERE", Path(d)):
            (Path(d) / "run_both.py").write_text("new")
            (Path(d) / "run_both.py.bak").write_text("old")
            self.assertEqual(rb.rollback_files(), ["run_both.py"])
            self.assertEqual((Path(d) / "run_both.py").read_text(), "old")

    def test_supervisor_restarts_all_on_75_and_backs_off(self):
        sup = rb.Supervisor({"poster": ["x"], "forwarder": ["y"]})

        class P:
            def __init__(self, code): self.code, self.pid = code, 1
            def poll(self): return self.code
            def terminate(self): pass
            def wait(self, t=None): pass
            def kill(self): pass
        started = []
        sup.start = lambda n: (started.append(n), sup.procs.__setitem__(n, P(None)), sup.started.__setitem__(n, time.time()))
        sup.procs = {"poster": P(75), "forwarder": P(None)}
        sup.started = {"poster": time.time(), "forwarder": time.time()}
        sup.step()
        self.assertEqual(sorted(started), ["forwarder", "poster"])
        self.assertTrue(sup.after_update)
        sup.procs["forwarder"] = P(1)
        sup.started["forwarder"] = time.time()
        sup.step()
        self.assertEqual(sup.fast_crashes, 1)
        self.assertGreater(sup.retry_at["forwarder"], time.time())


if __name__ == "__main__":
    unittest.main()
