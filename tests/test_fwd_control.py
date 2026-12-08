import json, os, sys, tempfile, time, unittest
from pathlib import Path
from unittest import mock
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import queue_poster_bot as q


class Parse(unittest.TestCase):
    def test_backfill_args(self):
        job, err = q.parse_backfill_args(["50"])
        self.assertEqual((job["spec"], err), ("50", ""))
        job, _ = q.parse_backfill_args(["from=2026-11-30", "to=2026-12-06T18:30", "dry", "source=@x", "reset", "from_id=5"])
        self.assertEqual((job["from"], job["to"]), ("2026-11-30", "2026-12-06 18:30"))
        self.assertTrue(job["dry_run"] and job["reset"])
        self.assertEqual((job["source"], job["from_id"], job["spec"]), ("@x", 5, ""))
        job, _ = q.parse_backfill_args(["ALL"])
        self.assertEqual(job["spec"], "all")
        for bad in ([], ["dry"], ["50", "60"], ["0"], ["from=yesterday"], ["from_id=x"], ["colour=red"], ["hello"]):
            self.assertIsNone(q.parse_backfill_args(bad)[0], bad)

    def test_joins_args(self):
        self.assertEqual(q.parse_joins_args([])[0], {"action": "count"})
        self.assertEqual(q.parse_joins_args(["approve", "50"])[0], {"action": "approve", "amount": "50"})
        self.assertEqual(q.parse_joins_args(["APPROVE", "All"])[0]["amount"], "all")
        self.assertEqual(q.parse_joins_args(["stop"])[0], {"action": "stop"})
        for bad in (["approve"], ["approve", "0"], ["approve", "x"], ["nope"]):
            self.assertIsNone(q.parse_joins_args(bad)[0], bad)

    def test_status_shows_joins(self):
        st = {"ts": 0, "settings": {}, "joins": {"running": True, "approved": 40, "target": 100, "failed": 1}}
        self.assertIn("40 of 100", q.fmt_forwarder_status(st))


class Files(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.env = mock.patch.dict(os.environ, {"CONTROL_DIR": self.tmp.name})
        self.env.start()

    def tearDown(self):
        self.env.stop(); self.tmp.cleanup()

    def test_send_and_deliver(self):
        q.send_control("set", {"key": "backfill_delay", "value": "5"}, 42)
        files = list(Path(self.tmp.name).glob("cmd-*.json"))
        self.assertEqual(len(files), 1)
        self.assertEqual(json.loads(files[0].read_text()), {"cmd": "set", "args": {"key": "backfill_delay", "value": "5"}, "chat_id": 42})
        (Path(self.tmp.name) / "out-1.json").write_text(json.dumps({"chat_id": 42, "text": "done"}))
        (Path(self.tmp.name) / "out-2.json").write_text("garbage")
        got = []
        self.assertEqual(q.deliver_forwarder_replies(lambda c, t: got.append((c, t))), 1)
        self.assertEqual(got, [(42, "done")])
        self.assertEqual(list(Path(self.tmp.name).glob("out-*.json")), [])

    def test_status(self):
        self.assertIsNone(q.read_forwarder_status())
        self.assertIn("not running", q.fmt_forwarder_status(None))
        st = {"ts": time.time(), "paused": False, "sources": ["Cool <Art>"], "job": {"text": "last 50", "started": time.time() - 30},
              "job_stats": {"sent": 3, "skipped": 1, "failed": 0}, "queued_jobs": 1, "live_forwarded": 7, "live_skipped": 2,
              "last_forward": time.time() - 120, "overridden": ["backfill_delay"],
              "settings": {"backfill_delay": 5.0, "skip_words": [], "dry_run": False}}
        (Path(self.tmp.name) / "status.json").write_text(json.dumps(st))
        self.assertIsNotNone(q.read_forwarder_status())
        text = q.fmt_forwarder_status(q.read_forwarder_status())
        for want in ("RUNNING", "Cool &lt;Art&gt;", "sent 3", "✎ <code>backfill_delay</code>", "(none)", "Queued backfills: 1"):
            self.assertIn(want, text)
        st["ts"] = time.time() - 120
        (Path(self.tmp.name) / "status.json").write_text(json.dumps(st))
        self.assertIsNone(q.read_forwarder_status())                    # stale = forwarder not running

    def test_menu_has_forwarder_commands(self):
        names = [c["command"] for c in q.BOT_COMMANDS]
        self.assertIn("fwd", names)
        self.assertIn("backfill", names)


if __name__ == "__main__":
    unittest.main()
