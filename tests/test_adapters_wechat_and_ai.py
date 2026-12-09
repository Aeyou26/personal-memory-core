from __future__ import annotations

import csv
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import patch

import yaml

from memory_core.adapters.ai_workspaces import scan_ai_workspaces
from memory_core.adapters.manual_notes import ingest_note, upsert_profile_rule
from memory_core.adapters.orbit_wechat import (
    bootstrap_from_orbit_memory,
    import_wechat_export_dir,
    sync_orbit_hub_db,
)
from memory_core.config import VALID_TIERS
from memory_core.store import SqliteTestStore


class _FakePgCursor:
    def __init__(self, responses: dict[str, tuple[list[str], list[tuple[Any, ...]]]]) -> None:
        self._responses = responses
        self._rows: list[tuple[Any, ...]] = []
        self.description: list[tuple[str, ...]] | None = None

    def __enter__(self) -> _FakePgCursor:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        sql_l = " ".join(sql.lower().split())
        if "from kg_nodes" in sql_l:
            cols, rows = self._responses["kg_nodes"]
        elif "from kg_edges" in sql_l:
            cols, rows = self._responses["kg_edges"]
        elif "from memory_episodes" in sql_l:
            cols, rows = self._responses["memory_episodes"]
        else:
            raise AssertionError(f"Unexpected SQL: {sql}")
        self.description = [(c,) for c in cols]
        self._rows = list(rows)

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class _FakePgConnection:
    def __init__(self, responses: dict[str, tuple[list[str], list[tuple[Any, ...]]]]) -> None:
        self._responses = responses
        self.closed = False
        self.readonly = False

    def set_session(self, readonly: bool = False, autocommit: bool = False) -> None:
        self.readonly = readonly

    def cursor(self) -> _FakePgCursor:
        return _FakePgCursor(self._responses)

    def close(self) -> None:
        self.closed = True


class TestAdaptersWeChatAndAi(unittest.TestCase):
    def setUp(self) -> None:
        self.store = SqliteTestStore(":memory:")
        self.store.init_schema()
        self.tmpdir = tempfile.TemporaryDirectory()
        self.root = Path(self.tmpdir.name)

    def tearDown(self) -> None:
        self.store.close()
        self.tmpdir.cleanup()

    def _create_hub_db(self, db_path: Path, *, use_timestamp_col: bool = False) -> None:
        conn = sqlite3.connect(db_path)
        try:
            conn.execute(
                """
                CREATE TABLE contacts (
                    username TEXT PRIMARY KEY,
                    display_name TEXT,
                    is_group INTEGER DEFAULT 0,
                    sandbox_id TEXT DEFAULT 'local-direct',
                    account_id TEXT DEFAULT 'acct_work'
                )
                """
            )
            ts_col = "timestamp TEXT" if use_timestamp_col else "ts INTEGER"
            conn.execute(
                f"""
                CREATE TABLE messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    contact_id TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    sender TEXT DEFAULT '',
                    msg_type TEXT DEFAULT 'text',
                    content TEXT NOT NULL,
                    {ts_col} NOT NULL
                )
                """
            )
            conn.execute(
                "INSERT INTO contacts (username, display_name, is_group, sandbox_id, account_id) VALUES (?, ?, ?, ?, ?)",
                ("wxid_alice", "Alice 产品", 0, "local-direct", "acct_work"),
            )
            conn.execute(
                "INSERT INTO contacts (username, display_name, is_group, sandbox_id, account_id) VALUES (?, ?, ?, ?, ?)",
                ("room_orbit@chatroom", "ORBIT 核心群", 1, "sandbox-1", "acct_work"),
            )
            if use_timestamp_col:
                rows = [
                    ("wxid_alice", "in", "Alice", "text", "明天上午对齐发布清单", "2026-12-08T09:00:00+08:00"),
                    ("wxid_alice", "out", "我", "text", "好的，我准备一下接口文档", "2026-12-08T09:05:00+08:00"),
                ]
                conn.executemany(
                    "INSERT INTO messages (contact_id, direction, sender, msg_type, content, timestamp) VALUES (?, ?, ?, ?, ?, ?)",
                    rows,
                )
            else:
                base_ts = 1765155600  # 2025-12-08 01:00:00 UTC
                rows = [
                    ("wxid_alice", "in", "Alice", "text", "第一批需求确认", base_ts),
                    ("wxid_alice", "out", "我", "text", "收到，上午完成", base_ts + 300),
                    # > 4h gap -> separate chunk
                    ("wxid_alice", "in", "Alice", "text", "下午我们再过一遍上线检查项", base_ts + 18000),
                    ("room_orbit@chatroom", "in", "Bob", "text", "压测全部通过", base_ts + 600),
                ]
                conn.executemany(
                    "INSERT INTO messages (contact_id, direction, sender, msg_type, content, ts) VALUES (?, ?, ?, ?, ?, ?)",
                    rows,
                )
            conn.commit()
        finally:
            conn.close()

    def test_orbit_hub_db_incremental_sync_and_cursor_idempotency(self) -> None:
        hub_db = self.root / "hub.db"
        self._create_hub_db(hub_db, use_timestamp_col=False)

        first = sync_orbit_hub_db(self.store, hub_db, tier="work", gap_sec=14400)
        self.assertEqual(first["messages_read"], 4)
        self.assertEqual(first["events_inserted"], 3)
        self.assertEqual(first["events_skipped"], 0)

        src = self.store.get_source("orbit_hub_work")
        self.assertIsNotNone(src)
        assert src is not None
        self.assertEqual(src["cursor_json"]["last_msg_id"], 4)

        events = self.store.list_raw_events(allowed_tiers=["work"], limit=20)
        self.assertEqual(len(events), 3)
        for ev in events:
            self.assertEqual(ev["source_type"], "wechat_work")
            self.assertEqual(ev["sensitivity_tier"], "work")
            self.assertTrue(ev["dedup_hash"])

        # Second sync: 0 new messages
        second = sync_orbit_hub_db(self.store, hub_db, tier="work", gap_sec=14400)
        self.assertEqual(second, {"messages_read": 0, "events_inserted": 0, "events_skipped": 0})

        # Add 1 new delta message
        conn = sqlite3.connect(hub_db)
        try:
            conn.execute(
                "INSERT INTO messages (contact_id, direction, sender, msg_type, content, ts) VALUES (?, ?, ?, ?, ?, ?)",
                ("wxid_alice", "in", "Alice", "text", "增量新消息：周五发版", 1765242000),
            )
            conn.commit()
        finally:
            conn.close()

        third = sync_orbit_hub_db(self.store, hub_db, tier="work", gap_sec=14400)
        self.assertEqual(third["messages_read"], 1)
        self.assertEqual(third["events_inserted"], 1)
        self.assertEqual(third["events_skipped"], 0)

        src_after = self.store.get_source("orbit_hub_work")
        assert src_after is not None
        self.assertEqual(src_after["cursor_json"]["last_msg_id"], 5)

        # Also test flexible `timestamp` column fixture on a fresh store
        hub_db_ts = self.root / "hub_ts.db"
        self._create_hub_db(hub_db_ts, use_timestamp_col=True)
        with SqliteTestStore(":memory:") as store2:
            store2.init_schema()
            res_ts = sync_orbit_hub_db(store2, hub_db_ts, tier="work")
            self.assertEqual(res_ts["messages_read"], 2)
            self.assertEqual(res_ts["events_inserted"], 1)

    def test_bootstrap_from_orbit_memory_copies_graph_and_extracted_episodes_idempotently(self) -> None:
        responses = {
            "kg_nodes": (
                ["id", "account_scope", "node_type", "canonical_name", "aliases", "summary", "attributes"],
                [
                    (10, "work_main", "person", "Alice", ["小爱"], "产品负责人", {"role": "PM"}),
                    (20, "work_main", "org", "ORBIT Studio", [], "协作团队", {}),
                ],
            ),
            "kg_edges": (
                ["id", "account_scope", "src_node_id", "dst_node_id", "relation", "weight", "summary", "attributes"],
                [
                    (100, "work_main", 10, 20, "works_at", 1.5, "Alice 在 ORBIT Studio 负责产品", {}),
                ],
            ),
            "memory_episodes": (
                [
                    "id",
                    "episode_key",
                    "account_scope",
                    "chat_id",
                    "chat_name",
                    "start_ts",
                    "end_ts",
                    "summary",
                    "topics",
                    "key_facts",
                    "decisions",
                    "commitments",
                    "status",
                ],
                [
                    (
                        1,
                        "ep_2026_12_01",
                        "work_main",
                        "wxid_alice",
                        "Alice 产品",
                        1765155600,
                        1765159200,
                        "确认 Q4 发布节奏并冻结需求",
                        ["发布", "Q4"],
                        ["需求于周三冻结"],
                        ["周五晚上发布"],
                        ["周四前完成回归测试"],
                        "extracted",
                    ),
                ],
            ),
        }
        fake_conn = _FakePgConnection(responses)
        with patch("memory_core.adapters.orbit_wechat.psycopg2.connect", return_value=fake_conn):
            stats = bootstrap_from_orbit_memory(
                self.store,
                "postgresql://postgres:test@127.0.0.1:5432/orbit_memory",
                default_tier="work",
            )

        self.assertTrue(fake_conn.closed)
        self.assertTrue(fake_conn.readonly)
        self.assertEqual(stats, {"nodes": 2, "edges": 1, "atoms": 1})

        nodes = self.store.get_kg_nodes(allowed_tiers=["work"])
        self.assertEqual(len(nodes), 2)
        node_ids = [n["id"] for n in nodes]
        edges = self.store.get_kg_edges_for_nodes(node_ids, allowed_tiers=["work"])
        self.assertEqual(len(edges), 1)
        self.assertEqual(edges[0]["relation_type"], "works_at")

        atoms = self.store.query_memory_atoms(allowed_tiers=["work"], domains=["work"])
        self.assertEqual(len(atoms), 1)
        self.assertEqual(atoms[0]["kind"], "fact")
        self.assertEqual(atoms[0]["domains"], ["work"])
        self.assertEqual(atoms[0]["sensitivity_tier"], "work")
        self.assertIn("确认 Q4 发布节奏", atoms[0]["content"])

        dirty = self.store.list_dirty_dossiers(limit=50)
        dirty_pairs = {(d["dossier_key"], d["max_tier"]) for d in dirty}
        self.assertIn(("self:core", "work"), dirty_pairs)
        self.assertIn(("domain:work", "work"), dirty_pairs)
        self.assertNotIn(("self:core", "public"), dirty_pairs)

        # Idempotent re-run does not duplicate nodes, edges, or atoms
        fake_conn_2 = _FakePgConnection(responses)
        with patch("memory_core.adapters.orbit_wechat.psycopg2.connect", return_value=fake_conn_2):
            bootstrap_from_orbit_memory(
                self.store,
                "postgresql://postgres:test@127.0.0.1:5432/orbit_memory",
                default_tier="work",
            )
        self.assertEqual(len(self.store.get_kg_nodes(allowed_tiers=["work"])), 2)
        self.assertEqual(len(self.store.query_memory_atoms(allowed_tiers=["work"], domains=["work"])), 1)

    def test_wechat_export_dir_parses_json_csv_txt_html_md_and_ignores_executables(self) -> None:
        export_dir = self.root / "wechat_export"
        export_dir.mkdir()

        # 1. JSON export
        (export_dir / "family.json").write_text(
            json.dumps(
                [
                    {
                        "chat": "家庭群",
                        "sender": "妈妈",
                        "content": "周末回家吃饭，炖了排骨汤",
                        "time": "2026-12-05 18:10:00",
                    },
                    {
                        "chat": "家庭群",
                        "sender": "我",
                        "content": "好的，周六下午五点到家",
                        "time": "2026-12-05 18:12:00",
                    },
                ],
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )

        # 2. CSV export
        with (export_dir / "friends.csv").open("w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["chat", "sender", "time", "content"])
            writer.writerow(["老友群", "阿强", "2026-12-06 11:00:00", "下周去爬梧桐山吗"])
            writer.writerow(["老友群", "我", "2026-12-06 11:05:00", "走起，周日早上八点集合"])

        # 3. TXT export
        (export_dir / "mentor.txt").write_text(
            "2026-12-07 20:00:00 陈老师: 最近读书笔记整理得不错\n"
            "2026-12-07 20:03:00 我: 谢谢老师，我准备整理成年度复盘\n",
            encoding="utf-8",
        )

        # 4. HTML export
        (export_dir / "trip.html").write_text(
            "<html><head><title>云南旅行群</title><style>body{color:red;}</style></head>"
            "<body><script>alert(1)</script><p>小李: 机票已经出票</p><p>我: 酒店我也订好了</p></body></html>",
            encoding="utf-8",
        )

        # 5. MD export
        (export_dir / "summary.md").write_text(
            "# 个人聊天摘录\n\n- 决定明年坚持每周跑步三次。\n",
            encoding="utf-8",
        )

        # Dangerous / disallowed files that MUST NEVER be read, extracted, or executed
        (export_dir / "tool.exe").write_bytes(b"MZ\x90\x00FAKE_EXECUTABLE")
        (export_dir / "archive.zip").write_bytes(b"PK\x03\x04FAKE_ZIP_ARCHIVE")
        (export_dir / "hook.dll").write_bytes(b"MZ\x90\x00FAKE_DLL")
        (export_dir / "run.bat").write_text("@echo off\nexit 1\n", encoding="utf-8")
        (export_dir / "MSG0.db").write_bytes(b"SQLite format 3\x00")

        first = import_wechat_export_dir(self.store, export_dir, tier="personal")
        self.assertEqual(first["files_scanned"], 5)
        self.assertGreaterEqual(first["events_inserted"], 5)
        self.assertEqual(first["events_skipped"], 0)

        events = self.store.list_raw_events(allowed_tiers=["personal"], limit=50)
        self.assertEqual(len(events), first["events_inserted"])
        all_text = "\n".join(e["content_text"] for e in events)
        self.assertIn("炖了排骨汤", all_text)
        self.assertIn("爬梧桐山", all_text)
        self.assertIn("年度复盘", all_text)
        self.assertIn("机票已经出票", all_text)
        self.assertIn("每周跑步三次", all_text)
        self.assertNotIn("FAKE_EXECUTABLE", all_text)
        self.assertNotIn("FAKE_ZIP_ARCHIVE", all_text)
        self.assertNotIn("alert(1)", all_text)
        for ev in events:
            self.assertEqual(ev["source_type"], "wechat_personal")
            self.assertEqual(ev["sensitivity_tier"], "personal")
            self.assertTrue(ev["dedup_hash"])

        # Idempotent re-run
        second = import_wechat_export_dir(self.store, export_dir, tier="personal")
        self.assertEqual(second["files_scanned"], 5)
        self.assertEqual(second["events_inserted"], 0)
        self.assertEqual(second["events_skipped"], first["events_inserted"])

    def test_ai_workspace_scanner_handles_antigravity_claude_workbuddy_and_skips_secrets(self) -> None:
        ag_root = self.root / "antigravity"
        claude_root = self.root / "claude"
        wb_root = self.root / "workbuddy"
        proj_root = self.root / "projects"

        # Antigravity brain md + transcript.jsonl (with verbose tool stdout dump that must be skipped)
        ag_log = ag_root / "brain" / "sess-001" / ".system_generated" / "logs"
        ag_log.mkdir(parents=True)
        (ag_root / "brain" / "sess-001" / "design.md").write_text(
            "# 架构笔记\n\n采用四层金字塔存储模型。\n",
            encoding="utf-8",
        )
        transcript_lines = [
            json.dumps({"role": "user", "content": "请帮我梳理 memory-core 的分层架构", "timestamp": "2026-12-08T10:00:00Z"}, ensure_ascii=False),
            json.dumps({"role": "tool", "name": "run_command", "content": "VERBOSE_STDOUT_DUMP_" + ("X" * 5000)}, ensure_ascii=False),
            json.dumps({"type": "tool_result", "content": "ANOTHER_TOOL_DUMP_" + ("Y" * 4000)}, ensure_ascii=False),
            json.dumps({"role": "assistant", "content": "结论：使用 L0/L1/L2/L3 四层结构并按密级隔离。", "timestamp": "2026-12-08T10:01:00Z"}, ensure_ascii=False),
        ]
        (ag_log / "transcript.jsonl").write_text("\n".join(transcript_lines) + "\n", encoding="utf-8")

        # Claude history.jsonl + projects/**/*.jsonl
        (claude_root / "projects" / "demo").mkdir(parents=True)
        (claude_root / "history.jsonl").write_text(
            json.dumps({"display": "帮我优化 PostgreSQL 索引策略", "timestamp": 1765155600000, "project": "memory-core"}, ensure_ascii=False)
            + "\n",
            encoding="utf-8",
        )
        claude_proj_lines = [
            json.dumps(
                {
                    "type": "user",
                    "message": {
                        "role": "user",
                        "content": [{"type": "text", "text": "需要同时支持 GIN 和 pg_trgm"}],
                    },
                },
                ensure_ascii=False,
            ),
            json.dumps(
                {
                    "type": "assistant",
                    "message": {
                        "role": "assistant",
                        "content": [
                            {"type": "tool_use", "name": "bash", "input": {"cmd": "ls -la"}},
                            {"type": "text", "text": "已添加 GIN 与 pg_trgm 索引方案。"},
                        ],
                    },
                },
                ensure_ascii=False,
            ),
        ]
        (claude_root / "projects" / "demo" / "session.jsonl").write_text(
            "\n".join(claude_proj_lines) + "\n",
            encoding="utf-8",
        )

        # WorkBuddy USER.md
        wb_root.mkdir(parents=True)
        (wb_root / "USER.md").write_text(
            "# User Profile\n\n偏好极简、可维护的本地优先架构。\n",
            encoding="utf-8",
        )

        # D:\project style repo with good docs AND secrets/noise/oversized files
        demo_repo = proj_root / "demo"
        (demo_repo / "docs").mkdir(parents=True)
        (demo_repo / "README.md").write_text("# Demo Project\n\n核心目标：统一个人数据底座。\n", encoding="utf-8")
        (demo_repo / "docs" / "guide.md").write_text("## 指南\n\n保持 100% 幂等同步。\n", encoding="utf-8")
        # Secrets & noise
        (demo_repo / ".env").write_text("API_SECRET=SUPER_SENSITIVE_ENV_VALUE\n", encoding="utf-8")
        (demo_repo / ".env.local").write_text("DB_PASS=SHOULD_NEVER_INGEST\n", encoding="utf-8")
        (demo_repo / "docs" / "my_secret_notes.md").write_text("TOP_SECRET_CREDENTIAL", encoding="utf-8")
        (demo_repo / "docs" / "api_key_backup.md").write_text("SECRET_API_KEY_VALUE", encoding="utf-8")
        (demo_repo / "docs" / "access_token.md").write_text("BEARER_TOKEN_VALUE", encoding="utf-8")
        (demo_repo / "node_modules").mkdir()
        (demo_repo / "node_modules" / "ignored.md").write_text("NODE_MODULES_NOISE", encoding="utf-8")
        (demo_repo / ".git").mkdir()
        (demo_repo / ".git" / "README.md").write_text("GIT_INTERNAL_NOISE", encoding="utf-8")
        (demo_repo / "cache").mkdir()
        (demo_repo / "cache" / "cached.md").write_text("CACHE_DIR_NOISE", encoding="utf-8")
        (demo_repo / "blobs").mkdir()
        (demo_repo / "blobs" / "blob.md").write_text("BLOBS_DIR_NOISE", encoding="utf-8")
        (demo_repo / "__pycache__").mkdir()
        (demo_repo / "__pycache__" / "x.md").write_text("PYCACHE_NOISE", encoding="utf-8")
        (demo_repo / "docs" / "huge.md").write_text("H" * (2 * 1024 * 1024 + 512), encoding="utf-8")

        roots_override = [
            {
                "source_id": "ai_antigravity",
                "source_type": "ai_antigravity",
                "root": str(ag_root),
                "tier": "personal",
                "domains": ["tools_ai", "work"],
                "include_globs": ["brain/*/*.md", "brain/*/.system_generated/logs/transcript.jsonl"],
            },
            {
                "source_id": "ai_claude",
                "source_type": "ai_claude",
                "root": str(claude_root),
                "tier": "personal",
                "domains": ["tools_ai"],
                "include_globs": ["history.jsonl", "projects/**/*.jsonl"],
            },
            {
                "source_id": "ai_workbuddy",
                "source_type": "ai_workbuddy",
                "root": str(wb_root),
                "tier": "personal",
                "domains": ["growth"],
                "include_globs": ["USER.md", "SOUL.md", "IDENTITY.md"],
            },
            {
                "source_id": "ai_project_doc",
                "source_type": "ai_project_doc",
                "root": str(proj_root),
                "tier": "work",
                "domains": ["work", "tools_ai"],
                "include_globs": ["*/README.md", "*/AGENTS.md", "*/docs/**/*.md", "**/*"],
            },
        ]

        res1 = scan_ai_workspaces(self.store, roots_override=roots_override)
        self.assertEqual(res1["files_scanned"], 7)
        self.assertEqual(res1["files_skipped_unchanged"], 0)
        self.assertGreaterEqual(res1["events_inserted"], 7)

        events = self.store.list_raw_events(allowed_tiers=["work", "personal"], limit=100)
        combined = "\n".join(e["content_text"] for e in events)
        # Expected high-signal content
        self.assertIn("四层金字塔存储模型", combined)
        self.assertIn("请帮我梳理 memory-core 的分层架构", combined)
        self.assertIn("使用 L0/L1/L2/L3 四层结构", combined)
        self.assertIn("PostgreSQL 索引策略", combined)
        self.assertIn("GIN 与 pg_trgm 索引方案", combined)
        self.assertIn("本地优先架构", combined)
        self.assertIn("统一个人数据底座", combined)
        self.assertIn("保持 100% 幂等同步", combined)

        # Stripped verbose tool output & blocked secrets/noise
        self.assertNotIn("VERBOSE_STDOUT_DUMP_", combined)
        self.assertNotIn("ANOTHER_TOOL_DUMP_", combined)
        self.assertNotIn("SUPER_SENSITIVE_ENV_VALUE", combined)
        self.assertNotIn("SHOULD_NEVER_INGEST", combined)
        self.assertNotIn("TOP_SECRET_CREDENTIAL", combined)
        self.assertNotIn("SECRET_API_KEY_VALUE", combined)
        self.assertNotIn("BEARER_TOKEN_VALUE", combined)
        self.assertNotIn("NODE_MODULES_NOISE", combined)
        self.assertNotIn("GIT_INTERNAL_NOISE", combined)
        self.assertNotIn("CACHE_DIR_NOISE", combined)
        self.assertNotIn("BLOBS_DIR_NOISE", combined)
        self.assertNotIn("PYCACHE_NOISE", combined)

        # Second scan skips all unchanged files in O(1)
        res2 = scan_ai_workspaces(self.store, roots_override=roots_override)
        self.assertEqual(res2["files_scanned"], 0)
        self.assertEqual(res2["files_skipped_unchanged"], 7)
        self.assertEqual(res2["events_inserted"], 0)

        # Modifying 1 file triggers incremental re-scan of only that file
        (wb_root / "USER.md").write_text(
            "# User Profile\n\n偏好极简、可维护的本地优先架构，并坚持 TDD。\n",
            encoding="utf-8",
        )
        res3 = scan_ai_workspaces(self.store, roots_override=roots_override)
        self.assertEqual(res3["files_scanned"], 1)
        self.assertEqual(res3["files_skipped_unchanged"], 6)
        self.assertEqual(res3["events_inserted"], 1)

    def test_ai_workspaces_example_yaml_schema(self) -> None:
        cfg_path = Path(__file__).resolve().parent.parent / "config" / "ai_workspaces.example.yaml"
        self.assertTrue(cfg_path.is_file(), f"Missing {cfg_path}")
        data = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
        roots = data["roots"] if isinstance(data, dict) else data
        self.assertIsInstance(roots, list)
        source_types = {entry["source_type"] for entry in roots}
        for required_type in (
            "ai_antigravity",
            "ai_codex",
            "ai_claude",
            "ai_workbuddy",
            "ai_openclaw",
            "ai_project_doc",
            "ai_inbox",
        ):
            self.assertIn(required_type, source_types)
        for entry in roots:
            self.assertIn(entry["tier"], VALID_TIERS)
            self.assertTrue(entry["source_id"])
            self.assertTrue(entry["root"])
            self.assertIsInstance(entry["domains"], list)
            self.assertIsInstance(entry["include_globs"], list)

    def test_manual_note_and_authoritative_profile_rule(self) -> None:
        # 1. Personal manual note -> dirties ONLY personal & vault, NEVER work or public
        note_res = ingest_note(
            self.store,
            title="周末家庭安排",
            content="每周六晚上尽量留给家人共进晚餐。",
            domains=["relationships", "life_health"],
            kind="preference",
            tier="personal",
            occurred_at="2026-12-09T10:00:00+08:00",
        )
        self.assertIsInstance(note_res["event_id"], int)
        self.assertIsInstance(note_res["atom_id"], int)
        self.assertIsInstance(note_res["dirty_dossiers"], list)

        raw_events = self.store.list_raw_events(ids=[note_res["event_id"]])
        self.assertEqual(len(raw_events), 1)
        self.assertEqual(raw_events[0]["source_type"], "manual_note")
        self.assertEqual(raw_events[0]["extract_status"], "done")
        self.assertEqual(raw_events[0]["sensitivity_tier"], "personal")

        atom = self.store.get_memory_atom(note_res["atom_id"])
        assert atom is not None
        self.assertEqual(atom["kind"], "preference")
        self.assertEqual(atom["sensitivity_tier"], "personal")
        self.assertEqual(atom["source_event_ids"], [note_res["event_id"]])
        self.assertEqual(atom["domains"], ["relationships", "life_health"])

        dirty_pairs = {(d["dossier_key"], d["max_tier"]) for d in self.store.list_dirty_dossiers(limit=50)}
        self.assertIn(("self:core", "personal"), dirty_pairs)
        self.assertIn(("self:core", "vault"), dirty_pairs)
        self.assertIn(("domain:relationships", "personal"), dirty_pairs)
        self.assertIn(("domain:relationships", "vault"), dirty_pairs)
        self.assertIn(("domain:life_health", "personal"), dirty_pairs)
        self.assertIn(("domain:life_health", "vault"), dirty_pairs)
        # Strict tier isolation: personal note MUST NEVER dirty work or public projections!
        self.assertNotIn(("self:core", "work"), dirty_pairs)
        self.assertNotIn(("self:core", "public"), dirty_pairs)
        self.assertNotIn(("domain:relationships", "work"), dirty_pairs)
        self.assertNotIn(("domain:life_health", "work"), dirty_pairs)

        # 2. Authoritative profile_rule (Self Manual)
        rule_res = upsert_profile_rule(
            self.store,
            title="沟通与决策风格",
            content="先给结论再展开细节，所有重大技术方案必须量化权衡。",
            domain="growth",
            tier="personal",
            rule_key="communication_decision_style",
        )
        self.assertIsInstance(rule_res["atom_id"], int)
        self.assertTrue(rule_res["atom_key"])

        rule_atom = self.store.get_memory_atom(rule_res["atom_id"])
        assert rule_atom is not None
        self.assertEqual(rule_atom["kind"], "profile_rule")
        self.assertEqual(rule_atom["confidence"], 1.0)
        self.assertEqual(rule_atom["importance"], 2.0)
        self.assertEqual(rule_atom["domains"], ["growth"])
        self.assertEqual(rule_atom["sensitivity_tier"], "personal")

        dirty_after_rule = {(d["dossier_key"], d["max_tier"]) for d in self.store.list_dirty_dossiers(limit=50)}
        self.assertIn(("self:core", "personal"), dirty_after_rule)
        self.assertIn(("self:core", "vault"), dirty_after_rule)
        self.assertIn(("domain:growth", "personal"), dirty_after_rule)
        self.assertIn(("domain:growth", "vault"), dirty_after_rule)
        self.assertNotIn(("self:core", "work"), dirty_after_rule)
        self.assertNotIn(("domain:growth", "work"), dirty_after_rule)

        # Upserting same rule_key updates existing atom in place
        rule_res_2 = upsert_profile_rule(
            self.store,
            title="沟通与决策风格",
            content="先给结论，附带可验证证据与备选方案。",
            domain="growth",
            tier="personal",
            rule_key="communication_decision_style",
        )
        self.assertEqual(rule_res_2["atom_id"], rule_res["atom_id"])
        self.assertEqual(rule_res_2["atom_key"], rule_res["atom_key"])
        updated_atom = self.store.get_memory_atom(rule_res_2["atom_id"])
        assert updated_atom is not None
        self.assertIn("可验证证据", updated_atom["content"])

        # Vault note dirties ONLY vault, never personal or work
        with SqliteTestStore(":memory:") as vault_store:
            vault_store.init_schema()
            ingest_note(
                vault_store,
                title="资产配置备忘",
                content="保持至少 12 个月现金应急储备。",
                domains=["finance_invest"],
                kind="decision",
                tier="vault",
            )
            v_dirty = {(d["dossier_key"], d["max_tier"]) for d in vault_store.list_dirty_dossiers(limit=50)}
            self.assertEqual(
                v_dirty,
                {("self:core", "vault"), ("domain:finance_invest", "vault")},
            )

        # Idempotent re-ingest of identical manual note returns same event_id & atom_id
        note_res_dup = ingest_note(
            self.store,
            title="周末家庭安排",
            content="每周六晚上尽量留给家人共进晚餐。",
            domains=["relationships", "life_health"],
            kind="preference",
            tier="personal",
            occurred_at="2026-12-09T10:00:00+08:00",
        )
        self.assertEqual(note_res_dup["event_id"], note_res["event_id"])
        self.assertEqual(note_res_dup["atom_id"], note_res["atom_id"])

    def test_ai_workspace_codex_chunking_binaries_and_custom_yaml_config(self) -> None:
        codex_root = self.root / "codex_home"
        sess_dir = codex_root / "archived_sessions"
        sess_dir.mkdir(parents=True)
        (codex_root / "memories").mkdir()
        (codex_root / "secrets").mkdir()

        # Codex session JSONL with user_message, function_call_output (must strip), and agent_message
        codex_lines = [
            json.dumps(
                {
                    "type": "event_msg",
                    "payload": {"type": "user_message", "message": "分析记忆底座的并发安全"},
                    "timestamp": "2026-12-09T02:00:00Z",
                },
                ensure_ascii=False,
            ),
            json.dumps(
                {
                    "type": "response_item",
                    "payload": {"type": "function_call_output", "output": "RAW_SHELL_OUTPUT_NOISE"},
                },
                ensure_ascii=False,
            ),
            json.dumps(
                {
                    "type": "response_item",
                    "payload": {
                        "type": "message",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": "建议为连接池加锁并隔离只读事务。"}],
                    },
                },
                ensure_ascii=False,
            ),
        ]
        (sess_dir / "s1.jsonl").write_text("\n".join(codex_lines) + "\n", encoding="utf-8")

        # Large Markdown doc (> 3000 chars) -> should split into >= 2 deterministic chunks
        big_md = "\n".join(f"段落 {i}: 这是关于本地知识库与多维索引的详细设计说明内容。" for i in range(120))
        (codex_root / "memories" / "long_notes.md").write_text(big_md, encoding="utf-8")

        # Excluded binaries & secret directory
        (codex_root / "memories" / "bin.exe").write_bytes(b"MZ_EXE_NOISE")
        (codex_root / "memories" / "mod.dll").write_bytes(b"MZ_DLL_NOISE")
        (codex_root / "memories" / "pack.zip").write_bytes(b"PK_ZIP_NOISE")
        (codex_root / "secrets" / "vault_notes.md").write_text("SECRET_DIR_LEAK", encoding="utf-8")

        custom_cfg = self.root / "custom_ai_workspaces.yaml"
        custom_cfg.write_text(
            yaml.safe_dump(
                {
                    "chunk_chars": 3000,
                    "roots": [
                        {
                            "source_id": "ai_codex",
                            "source_type": "ai_codex",
                            "root": str(codex_root),
                            "tier": "personal",
                            "domains": ["tools_ai"],
                            "include_globs": ["**/*"],
                        }
                    ],
                },
                allow_unicode=True,
            ),
            encoding="utf-8",
        )

        res = scan_ai_workspaces(self.store, config_path=custom_cfg)
        self.assertEqual(res["files_scanned"], 2)
        self.assertGreaterEqual(res["events_inserted"], 3)  # 1 jsonl + >=2 chunks from long_notes.md

        events = self.store.list_raw_events(allowed_tiers=["personal"], limit=50)
        combined = "\n".join(e["content_text"] for e in events)
        self.assertIn("分析记忆底座的并发安全", combined)
        self.assertIn("为连接池加锁", combined)
        self.assertNotIn("RAW_SHELL_OUTPUT_NOISE", combined)
        self.assertNotIn("SECRET_DIR_LEAK", combined)
        self.assertNotIn("MZ_EXE_NOISE", combined)

    def test_ai_workspace_excludes_env_variants_and_matches_leading_dot_globs(self) -> None:
        ws_root = self.root / "dot_ws"
        (ws_root / ".system_generated" / "logs").mkdir(parents=True)
        (ws_root / ".claude" / "notes").mkdir(parents=True)

        # Files that MUST match leading-dot globs
        (ws_root / ".system_generated" / "logs" / "transcript.jsonl").write_text(
            json.dumps({"role": "user", "content": "隐藏目录 transcript 命中测试"}, ensure_ascii=False)
            + "\n",
            encoding="utf-8",
        )
        (ws_root / ".claude" / "history.jsonl").write_text(
            json.dumps({"display": "隐藏目录 claude history 命中测试"}, ensure_ascii=False)
            + "\n",
            encoding="utf-8",
        )
        (ws_root / ".claude" / "notes" / "guide.md").write_text(
            "隐藏目录 claude markdown 命中测试",
            encoding="utf-8",
        )

        # .env* variants that MUST be excluded even under **/*
        (ws_root / ".envrc").write_text("EXPORT_ENVRC_SECRET=1\n", encoding="utf-8")
        (ws_root / ".env_local").write_text("EXPORT_ENV_LOCAL_SECRET=1\n", encoding="utf-8")
        (ws_root / ".env-prod").write_text("EXPORT_ENV_PROD_SECRET=1\n", encoding="utf-8")

        roots_override = [
            {
                "source_id": "dot_glob_check",
                "source_type": "ai_antigravity",
                "root": str(ws_root),
                "tier": "personal",
                "domains": ["tools_ai"],
                "include_globs": [
                    ".system_generated/logs/transcript.jsonl",
                    "./.claude/history.jsonl",
                    ".claude/**/*.md",
                ],
            },
            {
                "source_id": "env_wildcard_check",
                "source_type": "ai_project_doc",
                "root": str(ws_root),
                "tier": "work",
                "domains": ["work"],
                "include_globs": ["**/*"],
            },
        ]

        res = scan_ai_workspaces(self.store, roots_override=roots_override)
        self.assertEqual(res["files_scanned"], 6)  # 3 files x 2 roots, all 3 .env* skipped in both

        events = self.store.list_raw_events(allowed_tiers=["work", "personal"], limit=50)
        combined = "\n".join(e["content_text"] for e in events)
        self.assertIn("隐藏目录 transcript 命中测试", combined)
        self.assertIn("隐藏目录 claude history 命中测试", combined)
        self.assertIn("隐藏目录 claude markdown 命中测试", combined)
        self.assertNotIn("EXPORT_ENVRC_SECRET", combined)
        self.assertNotIn("EXPORT_ENV_LOCAL_SECRET", combined)
        self.assertNotIn("EXPORT_ENV_PROD_SECRET", combined)

    def test_wechat_text_export_preserves_multiline_messages_and_preamble(self) -> None:
        export_dir = self.root / "wechat_multiline"
        export_dir.mkdir()
        (export_dir / "multiline.txt").write_text(
            "=== 导出会话：产品复盘 ===\n"
            "2026-12-08 19:00:00 林总: 本周总结如下：\n"
            "1. 完成四层存储架构搭建\n"
            "2. 账单对账误差归零\n"
            "3. 下周推进 MCP 接入\n"
            "2026-12-08 19:05:00 我: 收到，按计划执行\n",
            encoding="utf-8",
        )

        res = import_wechat_export_dir(self.store, export_dir, tier="personal")
        self.assertEqual(res["files_scanned"], 1)
        self.assertEqual(res["events_inserted"], 1)

        events = self.store.list_raw_events(allowed_tiers=["personal"], limit=10)
        self.assertEqual(len(events), 1)
        body = events[0]["content_text"]
        self.assertIn("=== 导出会话：产品复盘 ===", body)
        self.assertIn("本周总结如下：", body)
        self.assertIn("1. 完成四层存储架构搭建", body)
        self.assertIn("2. 账单对账误差归零", body)
        self.assertIn("3. 下周推进 MCP 接入", body)
        self.assertIn("收到，按计划执行", body)

    def test_duplicate_manual_note_uses_indexed_dedup_lookup(self) -> None:
        first = ingest_note(
            self.store,
            title="索引去重验证",
            content="重复写入同一条笔记应通过 dedup_hash 索引 O(1) 返回原 event_id。",
            domains=["growth"],
            kind="fact",
            tier="personal",
        )
        with patch.object(
            self.store,
            "list_raw_events",
            side_effect=AssertionError("Must not full-scan list_raw_events on duplicate ingest"),
        ):
            second = ingest_note(
                self.store,
                title="索引去重验证",
                content="重复写入同一条笔记应通过 dedup_hash 索引 O(1) 返回原 event_id。",
                domains=["growth"],
                kind="fact",
                tier="personal",
            )
        self.assertEqual(second["event_id"], first["event_id"])
        self.assertEqual(second["atom_id"], first["atom_id"])


if __name__ == "__main__":
    unittest.main()
