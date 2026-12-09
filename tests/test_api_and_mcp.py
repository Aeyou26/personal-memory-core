from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from fastapi.testclient import TestClient

import run as launcher
from memory_core.api import create_app
from memory_core.config import MemoryConfig
from memory_core.mcp_server import MCP_TOOL_NAMES, handle_mcp_request
from memory_core.store import PgMemoryCoreStore, SqliteTestStore, hash_token


class TestApiAndMcp(unittest.TestCase):
    def setUp(self) -> None:
        self.store = SqliteTestStore(":memory:")
        self.store.init_schema()
        self.full_token = "tok-personal-copilot"
        self.work_token = "tok-orbit-work-agent"
        self.store.upsert_caller_profile(
            {
                "profile_id": "personal_copilot",
                "display_name": "Personal Copilot",
                "token_hash": hash_token(self.full_token),
                "allowed_tiers": ["public", "work", "personal", "vault"],
                "allowed_domains": [],
                "allow_financial_sql": True,
                "can_write": True,
            }
        )
        self.store.upsert_caller_profile(
            {
                "profile_id": "orbit_work_agent",
                "display_name": "ORBIT Work Agent",
                "token_hash": hash_token(self.work_token),
                "allowed_tiers": ["public", "work"],
                "allowed_domains": ["work"],
                "allow_financial_sql": False,
                "can_write": False,
            }
        )

    def tearDown(self) -> None:
        self.store.close()

    def test_http_api_bearer_auth_401_403_and_recall_write_flow(self) -> None:
        app = create_app(store=self.store, config=MemoryConfig())
        with TestClient(app) as client:
            # Health requires no auth
            r_health = client.get("/api/health")
            self.assertEqual(r_health.status_code, 200)
            self.assertTrue(r_health.json()["ok"])

            # Missing or invalid token -> 401
            self.assertEqual(client.post("/api/recall", json={"query": "test"}).status_code, 401)
            self.assertEqual(
                client.post(
                    "/api/recall",
                    headers={"Authorization": "Bearer wrong-token"},
                    json={"query": "test"},
                ).status_code,
                401,
            )

            # orbit_work_agent blocked from finance SQL and writes -> 403
            h_work = {"Authorization": f"Bearer {self.work_token}"}
            self.assertEqual(client.post("/api/finance/query", headers=h_work, json={}).status_code, 403)
            self.assertEqual(
                client.post(
                    "/api/notes",
                    headers=h_work,
                    json={"title": "x", "content": "y"},
                ).status_code,
                403,
            )

            # personal_copilot writes rule + note, compiles deterministically, and recalls
            h_full = {"Authorization": f"Bearer {self.full_token}"}
            r_rule = client.post(
                "/api/rules",
                headers=h_full,
                json={"title": "投资铁律", "content": "单笔仓位不超过20%", "domain": "finance_invest", "tier": "personal"},
            )
            self.assertEqual(r_rule.status_code, 200)
            self.assertGreater(r_rule.json()["atom_id"], 0)

            r_compile = client.post("/api/compile", headers=h_full, json={"use_llm": False})
            self.assertEqual(r_compile.status_code, 200)
            self.assertGreaterEqual(r_compile.json()["compiled"], 1)

            r_rec = client.post("/api/recall", headers=h_full, json={"query": "仓位"})
            self.assertEqual(r_rec.status_code, 200)
            body = r_rec.json()
            self.assertTrue(any("单笔仓位" in a["content"] for a in body["atoms"]))

            # work_agent MUST NOT see personal finance_invest rule
            r_work_rec = client.post("/api/recall", headers=h_work, json={"query": "仓位"})
            self.assertEqual(r_work_rec.status_code, 200)
            self.assertEqual(r_work_rec.json()["atoms"], [])

            # Export markdown works cleanly
            with tempfile.TemporaryDirectory() as td:
                r_exp = client.post("/api/export-md", headers=h_full, json={"output_dir": td})
                self.assertEqual(r_exp.status_code, 200)
                self.assertGreaterEqual(r_exp.json()["exported"], 1)

    def test_mcp_tools_list_and_tools_call_dispatch(self) -> None:
        full_prof = self.store.get_caller_profile("personal_copilot")
        work_prof = self.store.get_caller_profile("orbit_work_agent")
        assert full_prof and work_prof

        # initialize
        init_resp = handle_mcp_request({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}, store=self.store, profile=full_prof)
        assert init_resp is not None
        self.assertEqual(init_resp["id"], 1)
        self.assertIn("serverInfo", init_resp["result"])

        # tools/list exposes all 7 tools
        list_resp = handle_mcp_request({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}, store=self.store, profile=full_prof)
        assert list_resp is not None
        names = [t["name"] for t in list_resp["result"]["tools"]]
        self.assertEqual(set(names), set(MCP_TOOL_NAMES))
        self.assertEqual(len(names), 7)

        # tools/call memory_upsert_rule + memory_compile_dirty + memory_recall
        call_rule = handle_mcp_request(
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "memory_upsert_rule",
                    "arguments": {"title": "架构底线", "content": "底座与脱敏网关解耦", "domain": "tools_ai", "tier": "work"},
                },
            },
            store=self.store,
            profile=full_prof,
        )
        assert call_rule is not None
        self.assertFalse(call_rule["result"].get("isError", False))

        call_rec = handle_mcp_request(
            {
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {"name": "memory_recall", "arguments": {"query": "脱敏网关"}},
            },
            store=self.store,
            profile=full_prof,
        )
        assert call_rec is not None
        payload = json.loads(call_rec["result"]["content"][0]["text"])
        self.assertTrue(any("脱敏网关" in a["content"] for a in payload["atoms"]))

        # orbit_work_agent calling memory_finance_query returns isError=True (no leak)
        call_fin = handle_mcp_request(
            {
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {"name": "memory_finance_query", "arguments": {}},
            },
            store=self.store,
            profile=work_prof,
        )
        assert call_fin is not None
        self.assertTrue(call_fin["result"]["isError"])

    def test_seed_default_profiles_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tok_file = Path(td) / "caller_tokens.json"
            first = launcher.seed_default_profiles(self.store, token_file=tok_file)
            self.assertEqual(set(first.keys()), {"personal_copilot", "orbit_work_agent", "invest_tool", "design_tool"})
            self.assertTrue(tok_file.is_file())
            # Existing profiles keep their tokens on second call
            second = launcher.seed_default_profiles(self.store, token_file=tok_file)
            self.assertEqual(second["invest_tool"], first["invest_tool"])

    def test_live_postgresql18_personal_memory_roundtrip_if_available(self) -> None:
        cfg = MemoryConfig.from_env()
        pg = PgMemoryCoreStore(cfg.pg_dsn)
        try:
            res = pg.init_schema()
        except Exception as exc:
            self.skipTest(f"Local PostgreSQL 18 not reachable: {exc}")
            return
        try:
            self.assertEqual(res["backend"], "postgresql")
            self.assertEqual(res["tables"], 9)
            self.assertEqual(res["domains_seeded"], 7)
            self.assertTrue(res["pg_trgm"])
            domains = {d["code"] for d in pg.list_domains()}
            self.assertIn("finance_invest", domains)
            self.assertIn("work", domains)
        finally:
            pg.close()


if __name__ == "__main__":
    unittest.main()
