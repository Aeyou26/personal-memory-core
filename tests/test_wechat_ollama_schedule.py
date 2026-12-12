import sqlite3
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1] / "scripts"), *sys.path]):
    from run_wechat_ollama import init_db, pending_analysis_order


class TestWechatOllamaSchedule(unittest.TestCase):
    def test_busy_direct_chats_get_early_historical_coverage_and_no_window_is_lost(self):
        with sqlite3.connect(":memory:") as db:
            init_db(db)
            for name, count in (("chat@chatroom", 9), ("quiet", 2), ("busy", 7), ("mine", 1)):
                for index in range(count):
                    db.execute(
                        "INSERT INTO windows(id,source_id,conversation,lines,status) VALUES (?,?,?,?,?)",
                        (f"{name}:{index}", "work", name, "[]", "done" if name == "busy" and index == 0 else "pending"),
                    )
            db.execute("INSERT INTO conversation_context VALUES ('work','mine','test','测试')")
            window_ids = dict(db.execute("SELECT rowid,id FROM windows"))
            pending = {row[0] for row in db.execute("SELECT id FROM windows WHERE status='pending'")}
            ordered = [window_ids[rowid] for rowid in pending_analysis_order(db)]
        db.close()
        self.assertEqual(ordered[:6], ["mine:0", "busy:6", "busy:3", "quiet:1", "quiet:0", "chat@chatroom:0"])
        self.assertEqual(set(ordered), pending)
        self.assertEqual(len(ordered), len(pending))
