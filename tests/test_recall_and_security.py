from __future__ import annotations

import json
import unittest
from typing import Any

import httpx

from memory_core.config import MemoryConfig
from memory_core.llm_client import LlmGatewayClient, VaultCloudBlockedError
from memory_core.recall import (
    PermissionDeniedError,
    memory_ask,
    memory_dossier,
    memory_finance_query,
    memory_recall,
)
from memory_core.store import SqliteTestStore


class TestRecallAndSecurity(unittest.TestCase):
    def setUp(self) -> None:
        self.store = SqliteTestStore(":memory:")
        self.store.init_schema()
        self.store.upsert_source(
            {"source_id": "src_w", "source_type": "wechat_work", "display_name": "Work WeChat", "default_tier": "work"}
        )
        self.store.upsert_source(
            {"source_id": "src_p", "source_type": "manual_note", "display_name": "Personal", "default_tier": "personal"}
        )
        self.store.upsert_source(
            {"source_id": "src_v", "source_type": "bank_csv", "display_name": "Bank", "default_tier": "vault"}
        )

        self.work_profile: dict[str, Any] = {
            "profile_id": "orbit_work_agent",
            "display_name": "ORBIT Work",
            "allowed_tiers": ["public", "work"],
            "allowed_domains": ["work"],
            "allow_financial_sql": False,
            "can_write": False,
        }
        self.full_profile: dict[str, Any] = {
            "profile_id": "personal_copilot",
            "display_name": "Personal Copilot",
            "allowed_tiers": ["public", "work", "personal", "vault"],
            "allowed_domains": [],
            "allow_financial_sql": True,
            "can_write": True,
        }

    def tearDown(self) -> None:
        self.store.close()

    def test_work_agent_cannot_leak_personal_or_vault_via_dossier_multidomain_kg_or_finance(self) -> None:
        # Shared person node visible at work, plus private neighbor node at personal/vault
        work_person_id = self.store.upsert_kg_node(
            {
                "node_type": "person",
                "canonical_name": "张总",
                "summary": "合作伙伴",
                "tier_summaries": {"work": "项目合作方", "personal": "私下借过钱", "vault": "银行账号6222"},
                "sensitivity_tier": "work",
            }
        )
        secret_bank_node_id = self.store.upsert_kg_node(
            {
                "node_type": "asset",
                "canonical_name": "私密海外账户",
                "summary": "高敏资产",
                "sensitivity_tier": "vault",
            }
        )

        # Raw events across tiers
        ev_work_id = self.store.insert_raw_events(
            [
                {
                    "source_id": "src_w",
                    "source_type": "wechat_work",
                    "title": "项目进度",
                    "content_text": "张总确认下周二交付 ORBIT 方案",
                    "occurred_at": "2026-12-08T10:00:00+08:00",
                    "sensitivity_tier": "work",
                    "dedup_hash": "ev_work_1",
                }
            ]
        )["ids"][0]
        ev_vault_id = self.store.insert_raw_events(
            [
                {
                    "source_id": "src_v",
                    "source_type": "manual_note",
                    "title": "私密投资协议",
                    "content_text": "和张总私下约定 500万 投资分红",
                    "occurred_at": "2026-12-08T11:00:00+08:00",
                    "sensitivity_tier": "vault",
                    "dedup_hash": "ev_vault_1",
                }
            ]
        )["ids"][0]

        # Atoms: 1 work atom, 1 cross-domain ['work', 'finance_invest'] VAULT atom, 1 personal atom
        work_atom_id = self.store.upsert_memory_atom(
            {
                "atom_key": "atom_work_1",
                "title": "ORBIT交付节点",
                "content": "下周二交付 ORBIT 方案给张总",
                "kind": "commitment",
                "domains": ["work"],
                "entity_ids": [work_person_id],
                "sensitivity_tier": "work",
                "occurred_at": "2026-12-08T10:00:00+08:00",
                "source_event_ids": [ev_work_id],
            }
        )
        self.store.upsert_memory_atom(
            {
                "atom_key": "atom_vault_cross",
                "title": "高敏分红协议",
                "content": "和张总私下 500万 投资分红",
                "kind": "fact",
                "domains": ["work", "finance_invest"],
                "entity_ids": [work_person_id, secret_bank_node_id],
                "sensitivity_tier": "vault",
                "occurred_at": "2026-12-08T11:00:00+08:00",
                "source_event_ids": [ev_vault_id],
            }
        )
        self.store.upsert_memory_atom(
            {
                "atom_key": "atom_personal_1",
                "title": "私人聚餐",
                "content": "周末带家人去杭州",
                "kind": "fact",
                "domains": ["relationships"],
                "entity_ids": [work_person_id],
                "sensitivity_tier": "personal",
                "occurred_at": "2026-12-08T12:00:00+08:00",
            }
        )

        # Edges: 1 work edge, 1 personal edge from work_person -> secret_bank_node
        self.store.upsert_kg_edge(
            {
                "src_node_id": work_person_id,
                "dst_node_id": secret_bank_node_id,
                "relation_type": "owns_secret",
                "description": "关联高敏账户",
                "sensitivity_tier": "work",  # even if mislabeled work, dst node is vault -> MUST NOT leak!
                "source_atom_id": work_atom_id,
            }
        )

        # Dossiers: compiled work + personal + uncompiled vault placeholder
        self.store.mark_dossier_dirty("self:core", "work", "self_profile", "自我档案(工作)")
        self.store.save_compiled_dossier("self:core", "work", "仅包含工作项目 ORBIT", {}, [work_atom_id])
        self.store.mark_dossier_dirty("self:core", "personal", "self_profile", "自我档案(私人)")
        self.store.save_compiled_dossier("self:core", "personal", "包含私人聚餐和家庭信息", {}, [work_atom_id])
        self.store.mark_dossier_dirty("domain:work", "work", "domain", "工作领域", domain_code="work")
        self.store.save_compiled_dossier("domain:work", "work", "工作汇总：ORBIT", {}, [work_atom_id])

        # Transactions
        self.store.insert_transactions(
            [
                {
                    "source_id": "src_v",
                    "provider": "alipay",
                    "occurred_at": "2026-12-08T12:00:00+08:00",
                    "direction": "out",
                    "amount_cents": 12850,
                    "currency": "CNY",
                    "counterparty": "美团外卖",
                    "category_l1": "餐饮",
                    "sensitivity_tier": "vault",
                    "dedup_hash": "tx_1",
                }
            ]
        )

        # Execute recall as orbit_work_agent
        res = memory_recall(self.store, self.work_profile, query="张总")
        self.assertEqual([a["atom_key"] for a in res["atoms"]], ["atom_work_1"])
        # Cross-domain vault atom must NOT leak
        blob = json.dumps(res, ensure_ascii=False)
        self.assertNotIn("500万", blob)
        self.assertNotIn("私密海外账户", blob)
        self.assertNotIn("银行账号6222", blob)
        self.assertNotIn("私下借过钱", blob)
        self.assertNotIn("私人聚餐", blob)
        # Edge pointing to vault neighbor node MUST be stripped
        self.assertEqual(res["kg_edges"], [])
        self.assertEqual([e["id"] for e in res["raw_evidence"]], [ev_work_id])
        # Dossiers strictly <= work
        self.assertTrue(all(d["max_tier"] in ("public", "work") for d in res["dossiers"]))

        # Requesting disallowed domain yields empty results (zero leak)
        res_fin = memory_recall(self.store, self.work_profile, domains=["finance_invest"])
        self.assertEqual(res_fin["atoms"], [])
        self.assertEqual(res_fin["dossiers"], [])

        # Finance SQL strictly forbidden
        with self.assertRaises(PermissionDeniedError):
            memory_finance_query(self.store, self.work_profile)

        # Direct dossier lookup for disallowed domain raises PermissionDeniedError
        self.store.mark_dossier_dirty("domain:finance_invest", "work", "domain", "财务", domain_code="finance_invest")
        self.store.save_compiled_dossier("domain:finance_invest", "work", "财务工作视图", {}, [])
        with self.assertRaises(PermissionDeniedError):
            memory_dossier(self.store, self.work_profile, domain_code="finance_invest")

    def test_active_default_vs_include_history_and_profile_rule_priority(self) -> None:
        rule_id = self.store.upsert_memory_atom(
            {
                "atom_key": "rule_1",
                "title": "沟通原则",
                "content": "结论先行，直接给行动项",
                "kind": "profile_rule",
                "domains": ["work"],
                "confidence": 1.0,
                "importance": 2.0,
                "sensitivity_tier": "work",
                "occurred_at": "2026-12-01T09:00:00+08:00",
            }
        )
        old_dec_id = self.store.upsert_memory_atom(
            {
                "atom_key": "dec_old",
                "title": "旧部署方案",
                "content": "使用多库 Neo4j 方案",
                "kind": "decision",
                "domains": ["work"],
                "sensitivity_tier": "work",
                "occurred_at": "2026-12-02T09:00:00+08:00",
            }
        )
        new_dec_id = self.store.upsert_memory_atom(
            {
                "atom_key": "dec_new",
                "title": "新部署方案",
                "content": "使用 PostgreSQL 单引擎方案",
                "kind": "decision",
                "domains": ["work"],
                "sensitivity_tier": "work",
                "occurred_at": "2026-12-09T09:00:00+08:00",
            }
        )
        self.store.mark_atom_superseded(old_dec_id, new_dec_id)

        default_res = memory_recall(self.store, self.full_profile, domains=["work"])
        atom_ids = [a["id"] for a in default_res["atoms"]]
        self.assertEqual(atom_ids[0], rule_id)
        self.assertIn(new_dec_id, atom_ids)
        self.assertNotIn(old_dec_id, atom_ids)

        hist_res = memory_recall(self.store, self.full_profile, domains=["work"], include_history=True)
        hist_ids = [a["id"] for a in hist_res["atoms"]]
        self.assertIn(old_dec_id, hist_ids)
        self.assertIn(new_dec_id, hist_ids)

    def test_multicurrency_finance_query_excludes_reconciled_by_default(self) -> None:
        ids = self.store.insert_transactions(
            [
                {
                    "source_id": "src_v",
                    "provider": "wechat_pay",
                    "occurred_at": "2026-12-05T12:00:05+08:00",
                    "direction": "out",
                    "amount_cents": 12850,
                    "currency": "CNY",
                    "counterparty": "美团外卖",
                    "category_l1": "餐饮",
                    "sensitivity_tier": "vault",
                    "dedup_hash": "fx_1",
                },
                {
                    "source_id": "src_v",
                    "provider": "bank",
                    "occurred_at": "2026-12-05T12:00:25+08:00",
                    "direction": "out",
                    "amount_cents": 12850,
                    "currency": "CNY",
                    "counterparty": "财付通",
                    "category_l1": "未分类",
                    "sensitivity_tier": "vault",
                    "dedup_hash": "fx_2",
                },
                {
                    "source_id": "src_v",
                    "provider": "bank",
                    "occurred_at": "2026-12-06T09:00:00+08:00",
                    "direction": "out",
                    "amount_cents": 2000,
                    "currency": "USD",
                    "counterparty": "OpenAI",
                    "category_l1": "软件订阅",
                    "sensitivity_tier": "vault",
                    "dedup_hash": "fx_3",
                },
                {
                    "source_id": "src_v",
                    "provider": "bank",
                    "occurred_at": "2026-12-07T09:00:00+08:00",
                    "direction": "in",
                    "amount_cents": 500000,
                    "currency": "CNY",
                    "counterparty": "客户打款",
                    "category_l1": "收入",
                    "sensitivity_tier": "vault",
                    "dedup_hash": "fx_4",
                },
            ]
        )["ids"]
        self.store.mark_transaction_reconciled(ids[1], ids[0], exclude_from_totals=True)

        q_default = memory_finance_query(self.store, self.full_profile, date_from="2026-12-01", date_to="2026-12-31")
        by_ccy = {r["currency"]: r for r in q_default["summary_by_currency"]}
        self.assertEqual(by_ccy["CNY"]["expense_cents"], 12850)
        self.assertEqual(by_ccy["CNY"]["income_cents"], 500000)
        self.assertEqual(by_ccy["CNY"]["net_cents"], 500000 - 12850)
        self.assertEqual(by_ccy["USD"]["expense_cents"], 2000)
        self.assertEqual(by_ccy["USD"]["income_cents"], 0)
        self.assertEqual(len(q_default["items"]), 3)

        q_all = memory_finance_query(
            self.store, self.full_profile, date_from="2026-12-01", date_to="2026-12-31", include_excluded=True
        )
        by_ccy_all = {r["currency"]: r for r in q_all["summary_by_currency"]}
        self.assertEqual(by_ccy_all["CNY"]["expense_cents"], 25700)
        self.assertEqual(len(q_all["items"]), 4)

    def test_memory_dossier_lookup_and_memory_ask_vault_block(self) -> None:
        nid = self.store.upsert_kg_node(
            {"node_type": "project", "canonical_name": "ORBIT", "sensitivity_tier": "work"}
        )
        self.store.mark_dossier_dirty(f"entity:project:{nid}", "work", "entity", "ORBIT", entity_id=nid)
        self.store.save_compiled_dossier(f"entity:project:{nid}", "work", "ORBIT 项目状态良好", {}, [])

        d = memory_dossier(self.store, self.work_profile, entity_name="ORBIT")
        self.assertIsNotNone(d)
        self.assertEqual(d["summary_md"], "ORBIT 项目状态良好")

        # Seed a vault atom so memory_ask under direct mode MUST raise VaultCloudBlockedError
        self.store.upsert_memory_atom(
            {
                "atom_key": "vault_secret_1",
                "title": "资金计划",
                "content": "预留 200万 现金",
                "kind": "fact",
                "domains": ["finance_invest"],
                "sensitivity_tier": "vault",
                "occurred_at": "2026-12-09T10:00:00+08:00",
            }
        )
        cfg_direct = MemoryConfig(llm_base_url="https://api.example.com/v1", llm_api_key="k", llm_gateway_mode="direct")
        llm_direct = LlmGatewayClient(cfg_direct)
        with self.assertRaises(VaultCloudBlockedError):
            memory_ask(self.store, self.full_profile, llm_direct, "资金计划")

        # Under redacting mode, memory_ask calls purpose='recall_qa' and returns structured answer
        seen_headers: list[dict[str, str]] = []

        def _handler(request: httpx.Request) -> httpx.Response:
            seen_headers.append(dict(request.headers))
            return httpx.Response(
                200,
                json={"choices": [{"message": {"content": json.dumps({"answer": "预留 200万 现金", "citations": ["vault_secret_1"]})}}]},
            )

        cfg_redacting = MemoryConfig(
            llm_base_url="http://127.0.0.1:8300/v1", llm_api_key="k", llm_gateway_mode="redacting"
        )
        with httpx.Client(transport=httpx.MockTransport(_handler)) as http_client:
            llm_red = LlmGatewayClient(cfg_redacting, http_client=http_client)
            ans = memory_ask(self.store, self.full_profile, llm_red, "资金计划")
        self.assertEqual(ans["answer"], "预留 200万 现金")
        self.assertEqual(seen_headers[0]["x-memory-purpose"], "recall_qa")
        self.assertEqual(seen_headers[0]["x-memory-sensitivity-tier"], "vault")


if __name__ == "__main__":
    unittest.main()
