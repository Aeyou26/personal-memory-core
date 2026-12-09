from __future__ import annotations

import os
import unittest
from pathlib import Path
from unittest import mock

from memory_core.config import (
    DEFAULT_DOMAINS,
    TIER_ORDER,
    VALID_KINDS,
    VALID_NODE_TYPES,
    VALID_STATES,
    VALID_TIERS,
    MemoryConfig,
    tier_rank,
    tiers_up_to,
)
from memory_core.store import (
    MemoryCoreStore,
    PgMemoryCoreStore,
    SqliteTestStore,
    hash_token,
)


class TestConfig(unittest.TestCase):
    def test_constants_and_tier_helpers(self) -> None:
        self.assertEqual(
            TIER_ORDER,
            {"public": 0, "work": 1, "personal": 2, "vault": 3},
        )
        self.assertEqual(VALID_TIERS, ("public", "work", "personal", "vault"))
        self.assertEqual(
            VALID_KINDS,
            (
                "profile_rule",
                "fact",
                "decision",
                "commitment",
                "preference",
                "lesson",
                "financial_summary",
            ),
        )
        self.assertEqual(VALID_STATES, ("active", "superseded", "done", "archived"))
        self.assertEqual(
            VALID_NODE_TYPES,
            (
                "self",
                "person",
                "org",
                "project",
                "event",
                "location",
                "topic",
                "skill",
                "asset",
                "goal",
            ),
        )
        self.assertEqual(len(DEFAULT_DOMAINS), 7)
        self.assertEqual(tier_rank("public"), 0)
        self.assertEqual(tier_rank("vault"), 3)
        with self.assertRaises(ValueError):
            tier_rank("top_secret")

        self.assertEqual(tiers_up_to("public"), ["public"])
        self.assertEqual(tiers_up_to("work"), ["public", "work"])
        self.assertEqual(tiers_up_to("personal"), ["public", "work", "personal"])
        self.assertEqual(tiers_up_to("vault"), ["public", "work", "personal", "vault"])
        with self.assertRaises(ValueError):
            tiers_up_to("unknown")

    def test_memory_config_from_env_defaults_and_overrides(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=True):
            cfg = MemoryConfig.from_env()
            self.assertEqual(
                cfg.pg_dsn,
                "postgresql://postgres:313131@127.0.0.1:5432/personal_memory",
            )
            self.assertEqual(cfg.http_host, "127.0.0.1")
            self.assertEqual(cfg.http_port, 8200)
            self.assertEqual(cfg.llm_gateway_mode, "direct")
            self.assertEqual(cfg.allow_cloud_tiers, ("public", "work", "personal"))
            self.assertIsInstance(cfg.data_dir, Path)

        env = {
            "MEMORY_PG_DSN": "postgresql://u:p@127.0.0.1:5432/custom_mem",
            "MEMORY_HTTP_HOST": "127.0.0.1",
            "MEMORY_HTTP_PORT": "8205",
            "MEMORY_LLM_BASE_URL": "http://127.0.0.1:9000/v1",
            "MEMORY_LLM_API_KEY": "sk-test",
            "MEMORY_LLM_MODEL": "gpt-test",
            "MEMORY_LLM_GATEWAY_MODE": "redacting",
            "MEMORY_ALLOW_CLOUD_TIERS": "public,work,personal,vault",
            "MEMORY_DATA_DIR": r"D:\project\memory-core\data\custom",
        }
        with mock.patch.dict(os.environ, env, clear=True):
            cfg = MemoryConfig.from_env()
            self.assertEqual(cfg.pg_dsn, env["MEMORY_PG_DSN"])
            self.assertEqual(cfg.http_port, 8205)
            self.assertEqual(cfg.llm_base_url, "http://127.0.0.1:9000/v1")
            self.assertEqual(cfg.llm_api_key, "sk-test")
            self.assertEqual(cfg.llm_model, "gpt-test")
            self.assertEqual(cfg.llm_gateway_mode, "redacting")
            self.assertEqual(
                cfg.allow_cloud_tiers,
                ("public", "work", "personal", "vault"),
            )
            self.assertEqual(cfg.data_dir, Path(env["MEMORY_DATA_DIR"]))

        # In direct mode, vault MUST be stripped even if explicitly listed in MEMORY_ALLOW_CLOUD_TIERS
        direct_env = {
            "MEMORY_LLM_GATEWAY_MODE": "direct",
            "MEMORY_ALLOW_CLOUD_TIERS": "public,work,personal,vault",
        }
        with mock.patch.dict(os.environ, direct_env, clear=True):
            cfg_direct = MemoryConfig.from_env()
            self.assertEqual(cfg_direct.llm_gateway_mode, "direct")
            self.assertEqual(
                cfg_direct.allow_cloud_tiers,
                ("public", "work", "personal"),
            )
            self.assertNotIn("vault", cfg_direct.allow_cloud_tiers)


class TestStoreAndSchema(unittest.TestCase):
    def setUp(self) -> None:
        self.store = SqliteTestStore(":memory:")
        self.init_info = self.store.init_schema()

    def tearDown(self) -> None:
        self.store.close()

    def test_store_subclasses_contract(self) -> None:
        self.assertIsInstance(self.store, MemoryCoreStore)
        self.assertTrue(issubclass(PgMemoryCoreStore, MemoryCoreStore))
        self.assertEqual(self.init_info["backend"], "sqlite")
        self.assertEqual(self.init_info["tables"], 9)

    def test_schema_seeds_seven_domains_and_dedups_raw_events(self) -> None:
        domains = self.store.list_domains()
        codes = {d["code"] for d in domains}
        self.assertEqual(
            codes,
            {
                "work",
                "finance_invest",
                "growth",
                "relationships",
                "life_health",
                "design_creative",
                "tools_ai",
            },
        )
        self.store.upsert_domain(
            code="travel",
            name="旅行",
            description="出行记录",
            parent_code="life_health",
            sort_order=80,
        )
        codes_after = {d["code"] for d in self.store.list_domains()}
        self.assertIn("travel", codes_after)

        self.store.upsert_source(
            {
                "source_id": "src_note",
                "source_type": "manual_note",
                "display_name": "Notes",
                "default_tier": "personal",
                "cursor_json": {"last_id": 10},
            }
        )
        src = self.store.get_source("src_note")
        self.assertIsNotNone(src)
        assert src is not None
        self.assertEqual(src["cursor_json"], {"last_id": 10})
        self.assertEqual(len(self.store.list_sources()), 1)

        ev = {
            "source_id": "src_note",
            "source_type": "manual_note",
            "title": "Daily Thought",
            "content_text": "hello world",
            "occurred_at": "2026-12-09T10:00:00+08:00",
            "sensitivity_tier": "personal",
            "dedup_hash": "h1",
        }
        res = self.store.insert_raw_events([ev, ev])
        self.assertEqual(res["inserted"], 1)
        self.assertEqual(res["skipped"], 1)
        self.assertEqual(len(res["ids"]), 1)
        ev_id = res["ids"][0]

        found = self.store.get_raw_event_by_dedup_hash("h1")
        self.assertIsNotNone(found)
        assert found is not None
        self.assertEqual(found["id"], ev_id)
        self.assertIsNone(self.store.get_raw_event_by_dedup_hash("missing_hash"))
        self.assertIsInstance(ev_id, int)

        # Tier filter wall on raw_events
        self.assertEqual(
            self.store.list_raw_events(allowed_tiers=["public", "work"]),
            [],
        )
        visible = self.store.list_raw_events(
            extract_status="pending",
            allowed_tiers=["public", "work", "personal"],
            ids=[ev_id],
        )
        self.assertEqual(len(visible), 1)
        self.assertEqual(visible[0]["id"], ev_id)

        self.store.update_raw_event_status(ev_id, "extracted", "")
        self.assertEqual(
            self.store.list_raw_events(extract_status="pending"),
            [],
        )
        extracted = self.store.list_raw_events(extract_status="extracted")
        self.assertEqual(len(extracted), 1)

    def test_transactions_dedup_reconciliation_and_multicurrency_aggregation(self) -> None:
        # Float amount_cents MUST be rejected
        with self.assertRaises(TypeError):
            self.store.insert_transactions(
                [
                    {
                        "source_id": "fin_1",
                        "provider": "alipay",
                        "occurred_at": "2026-12-05T12:00:00+08:00",
                        "direction": "out",
                        "amount_cents": 12.50,  # type: ignore[dict-item]
                        "currency": "CNY",
                        "counterparty": "Bad Float",
                        "dedup_hash": "tx_float",
                    }
                ]
            )

        tx_wx = {
            "source_id": "fin_wx",
            "provider": "wechat_pay",
            "account_label": "微信零钱",
            "occurred_at": "2026-12-05T12:00:05+08:00",
            "direction": "out",
            "amount_cents": 12850,
            "currency": "CNY",
            "counterparty": "美团外卖",
            "memo": "午餐",
            "tx_nature": "expense",
            "category_l1": "餐饮",
            "category_l2": "外卖",
            "exclude_from_totals": False,
            "dedup_hash": "tx_wx_1",
        }
        tx_bank = {
            "source_id": "fin_bank",
            "provider": "bank",
            "account_label": "招行储蓄卡",
            "occurred_at": "2026-12-05T12:00:30+08:00",
            "direction": "out",
            "amount_cents": 12850,
            "currency": "CNY",
            "counterparty": "财付通-微信支付",
            "memo": "快捷支付",
            "tx_nature": "expense",
            "category_l1": "餐饮",
            "exclude_from_totals": False,
            "dedup_hash": "tx_bank_1",
        }
        tx_usd = {
            "source_id": "fin_card",
            "provider": "bank",
            "account_label": "Visa",
            "occurred_at": "2026-12-06T09:00:00+08:00",
            "direction": "out",
            "amount_cents": 2000,
            "currency": "USD",
            "counterparty": "OpenAI",
            "memo": "API",
            "tx_nature": "expense",
            "category_l1": "工具订阅",
            "exclude_from_totals": False,
            "dedup_hash": "tx_usd_1",
        }
        tx_repay = {
            "source_id": "fin_bank",
            "provider": "bank",
            "occurred_at": "2026-12-07T10:00:00+08:00",
            "direction": "out",
            "amount_cents": 500000,
            "currency": "CNY",
            "counterparty": "招行信用卡还款",
            "tx_nature": "repayment",
            "category_l1": "金融转账",
            "exclude_from_totals": True,
            "dedup_hash": "tx_repay_1",
        }

        res = self.store.insert_transactions([tx_wx, tx_wx, tx_bank, tx_usd, tx_repay])
        self.assertEqual(res["inserted"], 4)
        self.assertEqual(res["skipped"], 1)
        self.assertEqual(len(res["ids"]), 4)
        wx_id, bank_id, usd_id, repay_id = res["ids"]

        # Reconcile generic bank debit against detailed WeChat Pay row
        self.store.mark_transaction_reconciled(bank_id, wx_id, exclude_from_totals=True)

        # list_transactions excludes excluded rows by default, supports date-only date_to
        active_rows = self.store.list_transactions(
            date_from="2026-12-05",
            date_to="2026-12-06",
            direction="out",
        )
        self.assertEqual({r["id"] for r in active_rows}, {wx_id, usd_id})

        all_rows = self.store.list_transactions(include_excluded=True)
        self.assertEqual(len(all_rows), 4)
        bank_row = next(r for r in all_rows if r["id"] == bank_id)
        self.assertEqual(bank_row["reconciled_with_id"], wx_id)
        self.assertTrue(bank_row["exclude_from_totals"])

        # aggregate_transactions MUST group by (currency, category_l1) and exclude excluded rows
        agg = self.store.aggregate_transactions(
            date_from="2026-12-01",
            date_to="2026-12-31",
            direction="out",
            group_by="category_l1",
        )
        self.assertEqual(
            agg,
            [
                {
                    "currency": "CNY",
                    "group_key": "餐饮",
                    "tx_count": 1,
                    "total_cents": 12850,
                },
                {
                    "currency": "USD",
                    "group_key": "工具订阅",
                    "tx_count": 1,
                    "total_cents": 2000,
                },
            ],
        )
        for item in agg:
            self.assertIsInstance(item["total_cents"], int)
            self.assertIsInstance(item["tx_count"], int)

        # group_by="none" and group_by="" aggregate totals per currency
        for gb in ("none", ""):
            agg_all = self.store.aggregate_transactions(
                date_from="2026-12-01",
                date_to="2026-12-31",
                direction="out",
                group_by=gb,
            )
            self.assertEqual(
                agg_all,
                [
                    {
                        "currency": "CNY",
                        "group_key": "ALL",
                        "tx_count": 1,
                        "total_cents": 12850,
                    },
                    {
                        "currency": "USD",
                        "group_key": "ALL",
                        "tx_count": 1,
                        "total_cents": 2000,
                    },
                ],
            )

        # allowed_tiers SQL wall on list_transactions and aggregate_transactions
        self.assertEqual(
            self.store.list_transactions(allowed_tiers=["public", "work"]),
            [],
        )
        self.assertEqual(
            self.store.aggregate_transactions(allowed_tiers=["public", "work"]),
            [],
        )
        self.assertEqual(
            self.store.list_transactions(allowed_tiers=[]),
            [],
        )
        self.assertEqual(
            self.store.aggregate_transactions(allowed_tiers=[]),
            [],
        )
        vault_txs = self.store.list_transactions(
            allowed_tiers=["public", "work", "personal", "vault"]
        )
        self.assertEqual(len(vault_txs), 2)
        vault_agg = self.store.aggregate_transactions(
            allowed_tiers=["public", "work", "personal", "vault"],
            group_by="none",
        )
        self.assertEqual(len(vault_agg), 2)

        # Invalid group_by rejected
        with self.assertRaises(ValueError):
            self.store.aggregate_transactions(group_by="1; DROP TABLE fact_transactions")

    def test_memory_atoms_six_dim_filtering_profile_rule_priority_and_superseding(self) -> None:
        a_fact_high = self.store.upsert_memory_atom(
            {
                "title": "ORBIT Milestone",
                "content": "ORBIT v2 launched successfully",
                "kind": "fact",
                "state": "active",
                "domains": ["work", "tools_ai"],
                "entity_ids": [101],
                "sensitivity_tier": "work",
                "confidence": 0.9,
                "importance": 5.0,
                "occurred_at": "2026-12-08T10:00:00+08:00",
            }
        )
        a_rule = self.store.upsert_memory_atom(
            {
                "atom_key": "rule:concise",
                "title": "Communication Style",
                "content": "Always answer concisely with concrete steps",
                "kind": "profile_rule",
                "state": "active",
                "domains": ["work", "growth"],
                "entity_ids": [101],
                "sensitivity_tier": "public",
                "confidence": 1.0,
                "importance": 1.0,  # Lower importance, MUST still sort first!
                "occurred_at": "2026-12-01T08:00:00+08:00",
            }
        )
        a_vault_cross = self.store.upsert_memory_atom(
            {
                "title": "Salary Account",
                "content": "Work bonus deposited into secret account",
                "kind": "fact",
                "state": "active",
                "domains": ["work", "finance_invest"],
                "entity_ids": [101],
                "sensitivity_tier": "vault",
                "confidence": 0.95,
                "importance": 9.0,
                "occurred_at": "2026-12-09T09:00:00+08:00",
            }
        )
        a_old_dec = self.store.upsert_memory_atom(
            {
                "title": "Old DB Choice",
                "content": "Use SQLite in production",
                "kind": "decision",
                "state": "active",
                "domains": ["work"],
                "entity_ids": [102],
                "sensitivity_tier": "work",
                "importance": 3.0,
                "occurred_at": "2026-11-01T09:00:00+08:00",
            }
        )
        a_new_dec = self.store.upsert_memory_atom(
            {
                "title": "New DB Choice",
                "content": "Use PostgreSQL 18 in production",
                "kind": "decision",
                "state": "active",
                "domains": ["work"],
                "entity_ids": [102],
                "sensitivity_tier": "work",
                "importance": 3.5,
                "occurred_at": "2026-12-09T09:00:00+08:00",
            }
        )
        self.store.mark_atom_superseded(a_old_dec, a_new_dec)

        old_row = self.store.get_memory_atom(a_old_dec)
        self.assertIsNotNone(old_row)
        assert old_row is not None
        self.assertEqual(old_row["state"], "superseded")
        self.assertEqual(old_row["superseded_by_id"], a_new_dec)

        # Work caller: vault cross-domain atom MUST NOT appear; profile_rule sorts FIRST
        work_atoms = self.store.query_memory_atoms(
            allowed_tiers=["public", "work"],
            domains=["work"],
            states=["active"],
        )
        work_ids = [a["id"] for a in work_atoms]
        self.assertNotIn(a_vault_cross, work_ids)
        self.assertNotIn(a_old_dec, work_ids)
        self.assertEqual(work_ids[0], a_rule)
        self.assertEqual(work_ids, [a_rule, a_fact_high, a_new_dec])

        # Entity + kind + time + query filtering
        filtered = self.store.query_memory_atoms(
            allowed_tiers=["public", "work"],
            entity_ids=[102],
            kinds=["decision"],
            states=["active"],
            time_from="2026-12-01",
            time_to="2026-12-31",
            query="PostgreSQL",
        )
        self.assertEqual([a["id"] for a in filtered], [a_new_dec])

        # Vault caller sees cross-domain vault atom
        vault_atoms = self.store.query_memory_atoms(
            allowed_tiers=["public", "work", "personal", "vault"],
            domains=["finance_invest"],
        )
        self.assertEqual([a["id"] for a in vault_atoms], [a_vault_cross])

    def test_kg_nodes_tier_summaries_and_kg_edges_tier_filtering(self) -> None:
        alice_id = self.store.upsert_kg_node(
            {
                "node_type": "person",
                "canonical_name": "Alice",
                "aliases": ["小爱"],
                "summary": "Colleague",
                "tier_summaries": {
                    "work": "Backend lead on ORBIT",
                    "personal": "Met at weekend hiking",
                    "vault": "Borrowed 5000 CNY",
                },
                "sensitivity_tier": "work",
            }
        )
        # Re-upsert merges aliases & tier_summaries
        alice_id_2 = self.store.upsert_kg_node(
            {
                "node_type": "person",
                "canonical_name": "Alice",
                "aliases": ["Alice Chen"],
                "tier_summaries": {"public": "Engineer"},
                "sensitivity_tier": "work",
            }
        )
        self.assertEqual(alice_id, alice_id_2)

        secret_id = self.store.upsert_kg_node(
            {
                "node_type": "asset",
                "canonical_name": "Brokerage Account",
                "sensitivity_tier": "vault",
            }
        )

        # Work caller cannot see vault node, and Alice's tier_summaries strips personal/vault!
        work_nodes = self.store.get_kg_nodes(
            ids=[alice_id, secret_id],
            allowed_tiers=["public", "work"],
        )
        self.assertEqual(len(work_nodes), 1)
        self.assertEqual(work_nodes[0]["id"], alice_id)
        self.assertIn("小爱", work_nodes[0]["aliases"])
        self.assertIn("Alice Chen", work_nodes[0]["aliases"])
        self.assertEqual(
            set(work_nodes[0]["tier_summaries"].keys()),
            {"public", "work"},
        )

        # Query by alias
        by_alias = self.store.get_kg_nodes(
            allowed_tiers=["public", "work"],
            query="小爱",
        )
        self.assertEqual([n["id"] for n in by_alias], [alice_id])

        proj_id = self.store.upsert_kg_node(
            {
                "node_type": "project",
                "canonical_name": "ORBIT Hub",
                "sensitivity_tier": "work",
            }
        )
        e_work = self.store.upsert_kg_edge(
            {
                "src_node_id": alice_id,
                "dst_node_id": proj_id,
                "relation_type": "leads",
                "sensitivity_tier": "work",
            }
        )
        e_personal = self.store.upsert_kg_edge(
            {
                "src_node_id": alice_id,
                "dst_node_id": proj_id,
                "relation_type": "private_gossip",
                "sensitivity_tier": "personal",
            }
        )
        self.assertNotEqual(e_work, e_personal)

        work_edges = self.store.get_kg_edges_for_nodes(
            [alice_id],
            allowed_tiers=["public", "work"],
        )
        self.assertEqual([e["id"] for e in work_edges], [e_work])

        personal_edges = self.store.get_kg_edges_for_nodes(
            [alice_id],
            allowed_tiers=["public", "work", "personal"],
        )
        self.assertEqual({e["id"] for e in personal_edges}, {e_work, e_personal})

    def test_compiled_dossiers_per_tier_projection_and_caller_profile_auth(self) -> None:
        self.store.mark_dossier_dirty("self:core", "work", "self_profile", "Self (Work)")
        self.store.mark_dossier_dirty(
            "self:core",
            "personal",
            "self_profile",
            "Self (Personal)",
        )
        self.store.mark_dossier_dirty(
            "domain:work",
            "work",
            "domain",
            "Work Overview",
            domain_code="work",
        )
        self.store.mark_dossier_dirty(
            "domain:growth",
            "personal",
            "domain",
            "Growth Overview",
            domain_code="growth",
        )

        dirty = self.store.list_dirty_dossiers()
        self.assertEqual(len(dirty), 4)

        saved_work = self.store.save_compiled_dossier(
            "self:core",
            "work",
            "work summary",
            {"focus": ["ORBIT"]},
            [1],
        )
        self.assertEqual(saved_work["version"], 1)
        self.assertFalse(saved_work["is_dirty"])

        self.store.save_compiled_dossier(
            "self:core",
            "personal",
            "personal summary",
            {"focus": ["Secret"]},
            [1, 2],
        )
        self.store.save_compiled_dossier(
            "domain:work",
            "work",
            "ORBIT roadmap",
            {"projects": ["ORBIT"]},
            [1],
        )
        self.store.save_compiled_dossier(
            "domain:growth",
            "personal",
            "Personal growth notes",
            {},
            [2],
        )
        self.assertEqual(self.store.list_dirty_dossiers(), [])

        # Per-tier projection isolation
        self.assertIsNone(self.store.get_dossier("self:core", allowed_tiers=["public"]))

        work_view = self.store.get_dossier("self:core", allowed_tiers=["public", "work"])
        self.assertIsNotNone(work_view)
        assert work_view is not None
        self.assertEqual(work_view["max_tier"], "work")
        self.assertEqual(work_view["summary_md"], "work summary")

        full_view = self.store.get_dossier(
            "self:core",
            allowed_tiers=["public", "work", "personal", "vault"],
        )
        self.assertIsNotNone(full_view)
        assert full_view is not None
        self.assertEqual(full_view["max_tier"], "personal")
        self.assertEqual(full_view["summary_md"], "personal summary")

        # search_dossiers returns at most ONE highest-allowed projection per dossier_key
        work_search = self.store.search_dossiers(
            allowed_tiers=["public", "work"],
            domains=["work"],
        )
        work_keys = [d["dossier_key"] for d in work_search]
        self.assertEqual(len(work_keys), len(set(work_keys)))
        self.assertIn("domain:work", work_keys)
        self.assertNotIn("domain:growth", work_keys)
        for d in work_search:
            self.assertIn(d["max_tier"], ["public", "work"])

        full_search = self.store.search_dossiers(
            allowed_tiers=["public", "work", "personal", "vault"],
        )
        self_matches = [d for d in full_search if d["dossier_key"] == "self:core"]
        self.assertEqual(len(self_matches), 1)
        self.assertEqual(self_matches[0]["max_tier"], "personal")

        self.assertEqual(len(self.store.list_all_dossiers()), 4)
        self.assertEqual(
            len(self.store.list_all_dossiers(allowed_tiers=["public", "work"])),
            2,
        )

        # Caller profile authentication
        tok_hash = hash_token("tok-work")
        self.assertEqual(len(tok_hash), 64)
        self.store.upsert_caller_profile(
            {
                "profile_id": "orbit_work_agent",
                "display_name": "ORBIT Work",
                "token_hash": tok_hash,
                "allowed_tiers": ["public", "work"],
                "allowed_domains": ["work"],
                "allow_financial_sql": False,
                "can_write": False,
            }
        )
        prof = self.store.authenticate_token("tok-work")
        self.assertIsNotNone(prof)
        assert prof is not None
        self.assertEqual(prof["profile_id"], "orbit_work_agent")
        self.assertEqual(prof["allowed_tiers"], ["public", "work"])
        self.assertFalse(prof["allow_financial_sql"])
        self.assertFalse(prof["can_write"])

        self.assertIsNotNone(self.store.get_caller_profile("orbit_work_agent"))
        self.assertIsNone(self.store.authenticate_token("wrong-tok"))
        self.assertIsNone(self.store.authenticate_token(""))

        # Inactive caller profile MUST NOT authenticate
        self.store.upsert_caller_profile(
            {
                "profile_id": "disabled_agent",
                "display_name": "Disabled",
                "token_hash": hash_token("tok-disabled"),
                "allowed_tiers": ["public"],
                "is_active": False,
            }
        )
        self.assertIsNone(self.store.authenticate_token("tok-disabled"))

        # Idempotent atom_key upsert preserves atom ID
        rule_id_1 = self.store.upsert_memory_atom(
            {
                "atom_key": "rule:idempotent",
                "title": "V1",
                "content": "Initial rule",
                "kind": "profile_rule",
                "domains": ["growth"],
                "sensitivity_tier": "personal",
                "confidence": 1.0,
            }
        )
        rule_id_2 = self.store.upsert_memory_atom(
            {
                "atom_key": "rule:idempotent",
                "title": "V2",
                "content": "Updated rule",
                "kind": "profile_rule",
                "domains": ["growth"],
                "sensitivity_tier": "personal",
                "confidence": 1.0,
            }
        )
        self.assertEqual(rule_id_1, rule_id_2)
        updated_rule = self.store.get_memory_atom(rule_id_1)
        assert updated_rule is not None
        self.assertEqual(updated_rule["content"], "Updated rule")

        stats = self.store.get_stats()
        self.assertEqual(stats["domains"], 7)
        self.assertEqual(stats["compiled_dossiers"], 4)
        self.assertEqual(stats["caller_profiles"], 2)
        self.assertEqual(stats["memory_atoms"], 1)


def _pg_is_reachable(dsn: str) -> bool:
    try:
        import psycopg2

        conn = psycopg2.connect(dsn, connect_timeout=2)
        conn.close()
        return True
    except Exception:
        return False


class TestPgStoreParity(unittest.TestCase):
    """Automated PostgreSQL 18.3 parity tests using an isolated temporary database."""

    _MAINT_DSN = "postgresql://postgres:313131@127.0.0.1:5432/postgres"
    _TEST_DB = "personal_memory_unit_t1"
    _TEST_DSN = f"postgresql://postgres:313131@127.0.0.1:5432/{_TEST_DB}"

    def setUp(self) -> None:
        if not _pg_is_reachable(self._MAINT_DSN):
            self.skipTest("Local PostgreSQL 18.3 is not reachable")
        self.store = PgMemoryCoreStore(self._TEST_DSN)
        self.init_info = self.store.init_schema()

    def tearDown(self) -> None:
        store = getattr(self, "store", None)
        if store is not None:
            store.close()
        if _pg_is_reachable(self._MAINT_DSN):
            import psycopg2

            mc = psycopg2.connect(self._MAINT_DSN)
            try:
                mc.autocommit = True
                with mc.cursor() as cur:
                    cur.execute(
                        f"DROP DATABASE IF EXISTS {self._TEST_DB} WITH (FORCE)"
                    )
            finally:
                mc.close()

    def test_pg_group_by_none_empty_and_allowed_tiers_wall(self) -> None:
        self.assertEqual(self.init_info["backend"], "postgresql")
        self.assertTrue(self.init_info["pg_trgm"])

        res = self.store.insert_transactions(
            [
                {
                    "source_id": "pg_wx",
                    "provider": "wechat_pay",
                    "occurred_at": "2026-12-05T12:00:05+08:00",
                    "direction": "out",
                    "amount_cents": 12850,
                    "currency": "CNY",
                    "counterparty": "美团外卖",
                    "category_l1": "餐饮",
                    "dedup_hash": "pg_unit_1",
                },
                {
                    "source_id": "pg_card",
                    "provider": "bank",
                    "occurred_at": "2026-12-06T09:00:00+08:00",
                    "direction": "out",
                    "amount_cents": 2000,
                    "currency": "USD",
                    "counterparty": "OpenAI",
                    "category_l1": "工具订阅",
                    "dedup_hash": "pg_unit_2",
                },
            ]
        )
        self.assertEqual(res["inserted"], 2)
        self.assertEqual(len(res["ids"]), 2)

        for gb in ("none", ""):
            agg = self.store.aggregate_transactions(
                date_from="2026-12-01",
                date_to="2026-12-31",
                direction="out",
                group_by=gb,
            )
            self.assertEqual(
                agg,
                [
                    {
                        "currency": "CNY",
                        "group_key": "ALL",
                        "tx_count": 1,
                        "total_cents": 12850,
                    },
                    {
                        "currency": "USD",
                        "group_key": "ALL",
                        "tx_count": 1,
                        "total_cents": 2000,
                    },
                ],
            )

        # Tier SQL wall on transactions
        self.assertEqual(
            self.store.list_transactions(allowed_tiers=["public", "work"]),
            [],
        )
        self.assertEqual(
            self.store.aggregate_transactions(
                allowed_tiers=["public", "work"],
                group_by="none",
            ),
            [],
        )
        self.assertEqual(
            self.store.list_transactions(allowed_tiers=[]),
            [],
        )
        self.assertEqual(
            len(
                self.store.list_transactions(
                    allowed_tiers=["public", "work", "personal", "vault"]
                )
            ),
            2,
        )
        self.assertEqual(
            len(
                self.store.aggregate_transactions(
                    allowed_tiers=["public", "work", "personal", "vault"],
                    group_by="",
                )
            ),
            2,
        )

    def test_pg_read_error_recovery_and_no_idle_in_transaction(self) -> None:
        import psycopg2
        from psycopg2 import extensions

        # Normal read must NOT leave connection idle in transaction
        domains = self.store.list_domains()
        self.assertEqual(len(domains), 7)
        self.assertIsNotNone(self.store._conn)
        self.assertEqual(self.store._conn.status, extensions.STATUS_READY)

        # Failed read (malformed timestamp) must rollback cleanly and NOT poison connection
        with self.assertRaises(psycopg2.Error):
            self.store.list_transactions(date_from="not-a-timestamp")

        self.assertEqual(self.store._conn.status, extensions.STATUS_READY)

        # Subsequent reads MUST succeed cleanly
        domains_after = self.store.list_domains()
        self.assertEqual(len(domains_after), 7)
        self.assertEqual(self.store._conn.status, extensions.STATUS_READY)

        # Indexed get_raw_event_by_dedup_hash parity on PG
        ev_res = self.store.insert_raw_events(
            [
                {
                    "source_id": "pg_test",
                    "source_type": "manual_note",
                    "title": "pg dedup lookup",
                    "content_text": "verify pg get_raw_event_by_dedup_hash",
                    "sensitivity_tier": "work",
                    "dedup_hash": "pg_unique_dedup_hash_001",
                }
            ]
        )
        self.assertEqual(ev_res["inserted"], 1)
        found_pg = self.store.get_raw_event_by_dedup_hash("pg_unique_dedup_hash_001")
        self.assertIsNotNone(found_pg)
        assert found_pg is not None
        self.assertEqual(found_pg["id"], ev_res["ids"][0])
        self.assertIsNone(self.store.get_raw_event_by_dedup_hash("pg_missing_hash_999"))
        self.assertEqual(self.store._conn.status, extensions.STATUS_READY)

    def test_uncompiled_higher_tier_dossier_does_not_shadow_compiled_lower_tier(self) -> None:
        self.store.mark_dossier_dirty("self:core", "personal", "self_profile", "Self Personal")
        self.store.save_compiled_dossier("self:core", "personal", "compiled personal view", {}, [])
        # Mark vault projection dirty without compiling it (version=0, summary_md="")
        self.store.mark_dossier_dirty("self:core", "vault", "self_profile", "Self Vault")
        d = self.store.get_dossier("self:core", allowed_tiers=["public", "work", "personal", "vault"])
        self.assertIsNotNone(d)
        assert d is not None
        self.assertEqual(d["max_tier"], "personal")
        self.assertEqual(d["summary_md"], "compiled personal view")


if __name__ == "__main__":
    unittest.main()
