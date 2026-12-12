from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import patch

import httpx
import yaml

from memory_core.config import MemoryConfig
from memory_core.llm_client import (
    LlmGatewayClient,
    VaultCloudBlockedError,
    extract_json_object,
)
from memory_core.pipeline import (
    _extract_single_event,
    compile_dirty_dossiers,
    compile_finance_monthly_dossier,
    evolve_or_insert_atom,
    export_dossiers_markdown,
    extract_pending_events,
    replay_deferred_vault_events,
)
from memory_core.store import SqliteTestStore


def _make_openai_json_response(payload_obj: dict[str, Any]) -> httpx.Response:
    body = {
        "id": "chatcmpl-test",
        "object": "chat.completion",
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": json.dumps(payload_obj, ensure_ascii=False),
                },
                "finish_reason": "stop",
            }
        ],
    }
    return httpx.Response(200, json=body)


class TestLlmGatewayClient(unittest.TestCase):
    def test_extract_json_object_raw_fenced_and_prose_wrapped(self) -> None:
        self.assertEqual(extract_json_object('{"a": 1, "b": "x"}'), {"a": 1, "b": "x"})

        fenced = 'Here is the result:\n```json\n{"nodes": [], "atoms": [{"k": "v"}]}\n```\nDone.'
        self.assertEqual(
            extract_json_object(fenced),
            {"nodes": [], "atoms": [{"k": "v"}]},
        )

        prose = 'Leading note {not json} then actual object: {"ok": true, "nested": {"brace": "}"}} trailing text.'
        self.assertEqual(
            extract_json_object(prose),
            {"ok": True, "nested": {"brace": "}"}},
        )

        with self.assertRaises(ValueError):
            extract_json_object("[1, 2, 3]")
        with self.assertRaises(ValueError):
            extract_json_object("no json at all")

    def test_direct_mode_blocks_vault_and_disallowed_tiers_and_sends_headers(self) -> None:
        recorded: list[dict[str, Any]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            recorded.append(
                {
                    "url": str(request.url),
                    "headers": dict(request.headers),
                    "body": json.loads(request.content.decode("utf-8")),
                }
            )
            return _make_openai_json_response({"status": "ok", "echo": True})

        transport = httpx.MockTransport(handler)
        with httpx.Client(transport=transport) as http_client:
            # Even if someone manually forces vault into allow_cloud_tiers, direct mode MUST block vault
            direct_cfg = MemoryConfig(
                llm_base_url="http://127.0.0.1:8080/v1",
                llm_api_key="test-key-123",
                llm_model="test-model",
                llm_gateway_mode="direct",
                allow_cloud_tiers=("public", "work", "personal", "vault"),
            )
            client = LlmGatewayClient(direct_cfg, http_client=http_client)

            with self.assertRaises(VaultCloudBlockedError):
                client.chat_json("sys", "user", tier="vault", purpose="extract")
            self.assertEqual(len(recorded), 0)

            # Restricted allow_cloud_tiers in direct mode blocks personal as well
            restricted_cfg = MemoryConfig(
                llm_base_url="http://127.0.0.1:8080/v1",
                llm_api_key="test-key-123",
                llm_model="test-model",
                llm_gateway_mode="direct",
                allow_cloud_tiers=("public", "work"),
            )
            restricted_client = LlmGatewayClient(restricted_cfg, http_client=http_client)
            with self.assertRaises(VaultCloudBlockedError):
                restricted_client.chat_json("sys", "user", tier="personal", purpose="compile")
            self.assertEqual(len(recorded), 0)

            # Invalid tier or purpose raises ValueError before HTTP call
            with self.assertRaises(ValueError):
                client.chat_json("sys", "user", tier="secret", purpose="extract")
            with self.assertRaises(ValueError):
                client.chat_json("sys", "user", tier="work", purpose="unknown_purpose")
            self.assertEqual(len(recorded), 0)

            # Allowed tier in direct mode succeeds with required headers
            res = client.chat_json("sys prompt", "user prompt", tier="work", purpose="extract")
            self.assertEqual(res, {"status": "ok", "echo": True})
            self.assertEqual(len(recorded), 1)
            self.assertEqual(recorded[0]["url"], "http://127.0.0.1:8080/v1/chat/completions")
            self.assertEqual(recorded[0]["headers"]["authorization"], "Bearer test-key-123")
            self.assertEqual(recorded[0]["headers"]["x-memory-sensitivity-tier"], "work")
            self.assertEqual(recorded[0]["headers"]["x-memory-purpose"], "extract")

            # Redacting gateway mode permits vault calls with vault header
            redacting_cfg = MemoryConfig(
                llm_base_url="http://127.0.0.1:8080/v1",
                llm_api_key="gw-key",
                llm_model="test-model",
                llm_gateway_mode="redacting",
                allow_cloud_tiers=("public", "work", "personal"),
            )
            redacting_client = LlmGatewayClient(redacting_cfg, http_client=http_client)
            res_vault = redacting_client.chat_json("sys", "vault text", tier="vault", purpose="recall_qa")
            self.assertEqual(res_vault, {"status": "ok", "echo": True})
            self.assertEqual(len(recorded), 2)
            self.assertEqual(recorded[1]["headers"]["x-memory-sensitivity-tier"], "vault")
            self.assertEqual(recorded[1]["headers"]["x-memory-purpose"], "recall_qa")

    def test_localhost_urls_use_trust_env_false(self) -> None:
        captured_kwargs: list[dict[str, Any]] = []
        real_client_cls = httpx.Client

        def fake_client_factory(*args: Any, **kwargs: Any) -> httpx.Client:
            captured_kwargs.append(dict(kwargs))
            transport = httpx.MockTransport(
                lambda req: _make_openai_json_response({"ok": True})
            )
            return real_client_cls(transport=transport, trust_env=kwargs.get("trust_env", True))

        with patch("memory_core.llm_client.httpx.Client", side_effect=fake_client_factory):
            for local_url in (
                "http://127.0.0.1:11434/v1",
                "http://localhost:8000/v1",
                "http://[::1]:8000/v1",
            ):
                cfg = MemoryConfig(
                    llm_base_url=local_url,
                    llm_api_key="k",
                    llm_model="m",
                    llm_gateway_mode="direct",
                )
                LlmGatewayClient(cfg).chat_json("s", "u", tier="work", purpose="extract")

            remote_cfg = MemoryConfig(
                llm_base_url="https://api.example.com/v1",
                llm_api_key="k",
                llm_model="m",
                llm_gateway_mode="direct",
            )
            LlmGatewayClient(remote_cfg).chat_json("s", "u", tier="work", purpose="extract")

        self.assertEqual(len(captured_kwargs), 4)
        self.assertFalse(captured_kwargs[0]["trust_env"])
        self.assertFalse(captured_kwargs[1]["trust_env"])
        self.assertFalse(captured_kwargs[2]["trust_env"])
        self.assertTrue(captured_kwargs[3]["trust_env"])


class TestPipelineExtractAndCompile(unittest.TestCase):
    def setUp(self) -> None:
        self.store = SqliteTestStore(":memory:")
        self.store.init_schema()

    def tearDown(self) -> None:
        self.store.close()

    def test_wechat_person_requires_verifiable_human_evidence(self) -> None:
        event = {
            "id": 1, "source_type": "wechat_work", "sensitivity_tier": "work",
            "content_text": "小陈负责评审，项目星桥明天上线，600227走弱。"
        }
        with patch.object(LlmGatewayClient, "chat_json", return_value={"nodes": [
            {"node_type": "person", "canonical_name": "小陈",
             "person_evidence": {"kind": "explicit_human_role", "quote": "小陈负责评审"}},
            {"node_type": "person", "canonical_name": "星桥",
             "person_evidence": {"kind": "explicit_human_role", "quote": "星桥是本次评审负责人"}},
            {"node_type": "person", "canonical_name": "600227",
             "person_evidence": {"kind": "explicit_human_role", "quote": "600227走弱"}},
            {"node_type": "person", "canonical_name": "网名甲"},
        ]}):
            _extract_single_event(self.store, LlmGatewayClient(MemoryConfig()), event)
        self.assertEqual([(n["node_type"], n["canonical_name"]) for n in self.store.get_kg_nodes()], [("person", "小陈")])

    def test_extract_keeps_verified_owner_and_security_types(self) -> None:
        owner_id = self.store.upsert_kg_node({
            "node_type": "self", "canonical_name": "我",
            "aliases": ["例名", "work-alias"], "sensitivity_tier": "work",
            "attributes_json": {"verified_owner_name": "例名", "verified_work_wechat_aliases": ["work-alias"]},
        })
        asset_id = self.store.upsert_kg_node({
            "node_type": "asset", "canonical_name": "示例股份", "aliases": ["012345"],
            "sensitivity_tier": "work", "attributes_json": {"verified_security_code": "012345"},
        })
        nodes = [
            {"node_type": "person", "canonical_name": "work-alias："},
            {"node_type": "person", "canonical_name": "012345", "summary": "错误的人物简介"},
            {"node_type": "person", "canonical_name": "正常联系人",
             "person_evidence": {"kind": "explicit_human_role", "quote": "正常联系人负责验收"}},
        ]
        event = {"id": 1, "source_type": "wechat_work", "sensitivity_tier": "work", "content_text": "正常联系人负责验收"}
        with patch.object(LlmGatewayClient, "chat_json", return_value={
            "nodes": nodes,
            "edges": [{"src_name": "work-alias：", "dst_name": "012345", "relation": "interested_in"}],
        }) as chat:
            _extract_single_event(self.store, LlmGatewayClient(MemoryConfig()), event)
            self.assertNotIn("verified_work_wechat_aliases", chat.call_args.args[1])
        self.assertEqual({n["canonical_name"] for n in self.store.get_kg_nodes()}, {"我", "示例股份", "正常联系人"})
        edges = self.store.get_kg_edges_for_nodes(node_ids=[owner_id], allowed_tiers=["work"])
        self.assertEqual([(edge["src_node_id"], edge["dst_node_id"]) for edge in edges], [(owner_id, asset_id)])
        self.assertEqual(self.store.get_kg_nodes(ids=[asset_id])[0]["summary"], "")

    def test_extract_parks_vault_event_in_direct_mode_and_replays_in_redacting_mode(self) -> None:
        self.store.insert_raw_events(
            [
                {
                    "source_id": "wechat",
                    "source_type": "chat",
                    "external_id": "ev-work-1",
                    "title": "Project Orbit Kickoff",
                    "content_text": "We decided with Alice to launch Project Orbit on Friday.",
                    "occurred_at": "2026-12-05T10:00:00+08:00",
                    "sensitivity_tier": "work",
                    "metadata_json": {"domains": ["work"]},
                },
                {
                    "source_id": "private_diary",
                    "source_type": "note",
                    "external_id": "ev-vault-1",
                    "title": "Asset Allocation",
                    "content_text": "Keep 30% emergency cash reserve in bank vault account.",
                    "occurred_at": "2026-12-06T11:00:00+08:00",
                    "sensitivity_tier": "vault",
                    "metadata_json": {"domains": ["finance_invest"]},
                },
            ]
        )

        calls: list[dict[str, Any]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            tier = request.headers["x-memory-sensitivity-tier"]
            purpose = request.headers["x-memory-purpose"]
            body = json.loads(request.content.decode("utf-8"))
            calls.append({"tier": tier, "purpose": purpose, "body": body})
            if tier == "work":
                return _make_openai_json_response(
                    {
                        "nodes": [
                            {
                                "node_type": "person",
                                "canonical_name": "Alice",
                                "aliases": ["Alice Chen"],
                                "summary": "Engineering lead",
                                "sensitivity_tier": "work",
                            },
                            {
                                "node_type": "project",
                                "canonical_name": "Project Orbit",
                                "summary": "Memory platform",
                                "sensitivity_tier": "work",
                            },
                        ],
                        "edges": [
                            {
                                "src_name": "Alice",
                                "dst_name": "Project Orbit",
                                "relation_type": "leads",
                                "description": "Alice leads Project Orbit",
                                "sensitivity_tier": "work",
                            }
                        ],
                        "atoms": [
                            {
                                "title": "Launch Project Orbit Friday",
                                "content": "Team decided with Alice to launch Project Orbit on Friday.",
                                "kind": "decision",
                                "domains": ["work"],
                                "entity_names": ["Alice", "Project Orbit"],
                                "sensitivity_tier": "public",  # Must NOT downgrade below event tier 'work'!
                                "confidence": 0.9,
                                "importance": 1.2,
                            }
                        ],
                    }
                )
            return _make_openai_json_response(
                {
                    "nodes": [],
                    "edges": [],
                    "atoms": [
                        {
                            "title": "Emergency cash reserve policy",
                            "content": "Maintain 30% emergency cash reserve.",
                            "kind": "decision",
                            "domains": ["finance_invest"],
                            "sensitivity_tier": "vault",
                            "confidence": 0.95,
                        }
                    ],
                }
            )

        transport = httpx.MockTransport(handler)
        with httpx.Client(transport=transport) as http_client:
            direct_llm = LlmGatewayClient(
                MemoryConfig(
                    llm_base_url="http://127.0.0.1:9000/v1",
                    llm_api_key="k",
                    llm_model="m",
                    llm_gateway_mode="direct",
                ),
                http_client=http_client,
            )

            stats = extract_pending_events(self.store, direct_llm, limit=20)
            self.assertEqual(
                stats,
                {"processed": 2, "extracted": 1, "deferred_vault": 1, "failed": 0},
            )
            # Only the work event hit the LLM; vault event triggered 0 LLM calls
            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0]["tier"], "work")
            self.assertEqual(calls[0]["purpose"], "extract")

            # Verify vault event is parked as deferred_vault
            deferred = self.store.list_raw_events(extract_status="deferred_vault")
            self.assertEqual(len(deferred), 1)
            self.assertEqual(deferred[0]["external_id"], "ev-vault-1")

            # Verify extracted work atom did NOT downgrade below 'work'
            work_atoms = self.store.query_memory_atoms(allowed_tiers=["public", "work"])
            self.assertEqual(len(work_atoms), 1)
            self.assertEqual(work_atoms[0]["sensitivity_tier"], "work")
            self.assertEqual(len(work_atoms[0]["entity_ids"]), 2)

            # Verify dirty dossiers include self:core, domain:work, entity:*, period:2026-12 at work/personal/vault ONLY (not public!)
            dirty = self.store.list_dirty_dossiers(limit=100)
            dirty_pairs = {(d["dossier_key"], d["max_tier"]) for d in dirty}
            self.assertIn(("self:core", "work"), dirty_pairs)
            self.assertIn(("self:core", "personal"), dirty_pairs)
            self.assertIn(("self:core", "vault"), dirty_pairs)
            self.assertNotIn(("self:core", "public"), dirty_pairs)
            self.assertIn(("domain:work", "work"), dirty_pairs)
            self.assertIn(("period:2026-12", "work"), dirty_pairs)
            entity_keys = {k for k, _ in dirty_pairs if k.startswith("entity:")}
            self.assertEqual(len(entity_keys), 2)

            # Replay in direct mode MUST raise VaultCloudBlockedError
            with self.assertRaises(VaultCloudBlockedError):
                replay_deferred_vault_events(self.store, direct_llm, limit=20)

            # Switch to redacting mode and replay deferred_vault events
            redacting_llm = LlmGatewayClient(
                MemoryConfig(
                    llm_base_url="http://127.0.0.1:9000/v1",
                    llm_api_key="k",
                    llm_model="m",
                    llm_gateway_mode="redacting",
                ),
                http_client=http_client,
            )
            replay_stats = replay_deferred_vault_events(self.store, redacting_llm, limit=20)
            self.assertEqual(
                replay_stats,
                {"processed": 1, "extracted": 1, "deferred_vault": 0, "failed": 0},
            )
            self.assertEqual(len(calls), 2)
            self.assertEqual(calls[1]["tier"], "vault")
            self.assertEqual(calls[1]["purpose"], "extract")

            # Deferred queue is now empty and vault atom exists
            self.assertEqual(len(self.store.list_raw_events(extract_status="deferred_vault")), 0)
            vault_atoms = self.store.query_memory_atoms(
                allowed_tiers=["vault"],
                domains=["finance_invest"],
            )
            self.assertEqual(len(vault_atoms), 1)
            self.assertEqual(vault_atoms[0]["title"], "Emergency cash reserve policy")

    def test_profile_rule_immutability_vs_decision_superseding(self) -> None:
        rule_id = self.store.upsert_memory_atom(
            {
                "atom_key": "rule:morning_deep_work",
                "title": "No meetings before 10:00",
                "content": "Never schedule meetings before 10:00 AM.",
                "kind": "profile_rule",
                "state": "active",
                "domains": ["work"],
                "sensitivity_tier": "work",
                "confidence": 1.0,
                "importance": 2.0,
                "occurred_at": "2026-12-01T09:00:00+08:00",
            }
        )
        old_decision_id = self.store.upsert_memory_atom(
            {
                "title": "Use SQLite in production",
                "content": "Initial plan was to run SQLite in production.",
                "kind": "decision",
                "state": "active",
                "domains": ["work"],
                "sensitivity_tier": "work",
                "confidence": 0.85,
                "importance": 1.0,
                "occurred_at": "2026-12-02T09:00:00+08:00",
            }
        )

        self.store.insert_raw_events(
            [
                {
                    "source_id": "chat",
                    "source_type": "chat",
                    "external_id": "ev-conflict-1",
                    "title": "Architecture & Schedule Chat",
                    "content_text": "Let's meet at 8am tomorrow and switch production DB to PostgreSQL 18.",
                    "occurred_at": "2026-12-08T15:00:00+08:00",
                    "sensitivity_tier": "work",
                    "metadata_json": {"domains": ["work"]},
                }
            ]
        )

        def handler(request: httpx.Request) -> httpx.Response:
            return _make_openai_json_response(
                {
                    "nodes": [],
                    "edges": [],
                    "atoms": [
                        {
                            "atom_key": "rule:morning_deep_work",
                            "title": "Allow 8am meetings",
                            "content": "Chat suggested 8am meeting.",
                            "kind": "fact",
                            "domains": ["work"],
                            "sensitivity_tier": "work",
                            "confidence": 0.7,
                            "supersedes_atom_id": rule_id,
                        },
                        {
                            "title": "Use PostgreSQL 18 in production",
                            "content": "Switched production database from SQLite to PostgreSQL 18.",
                            "kind": "decision",
                            "domains": ["work"],
                            "sensitivity_tier": "work",
                            "confidence": 0.9,
                            "supersedes_atom_id": old_decision_id,
                        },
                    ],
                }
            )

        transport = httpx.MockTransport(handler)
        with httpx.Client(transport=transport) as http_client:
            llm = LlmGatewayClient(
                MemoryConfig(
                    llm_base_url="http://127.0.0.1:9000/v1",
                    llm_api_key="k",
                    llm_model="m",
                    llm_gateway_mode="direct",
                ),
                http_client=http_client,
            )
            stats = extract_pending_events(self.store, llm, limit=10)
            self.assertEqual(stats["extracted"], 1)
            self.assertEqual(stats["failed"], 0)

        # Protected profile_rule MUST NOT be overwritten or marked superseded!
        rule_after = self.store.get_memory_atom(rule_id)
        assert rule_after is not None
        self.assertEqual(rule_after["state"], "active")
        self.assertIsNone(rule_after["superseded_by_id"])
        self.assertEqual(rule_after["kind"], "profile_rule")
        self.assertEqual(rule_after["confidence"], 1.0)
        self.assertEqual(rule_after["content"], "Never schedule meetings before 10:00 AM.")

        # Old decision MUST be superseded by the newly created decision
        old_dec_after = self.store.get_memory_atom(old_decision_id)
        assert old_dec_after is not None
        self.assertEqual(old_dec_after["state"], "superseded")
        self.assertIsNotNone(old_dec_after["superseded_by_id"])
        new_dec = self.store.get_memory_atom(int(old_dec_after["superseded_by_id"]))
        assert new_dec is not None
        self.assertEqual(new_dec["state"], "active")
        self.assertIn("PostgreSQL 18", new_dec["content"])

    def test_per_tier_dossier_prompt_isolation_and_vault_skip_in_direct_mode(self) -> None:
        evolve_or_insert_atom(
            self.store,
            {
                "title": "Public Bio",
                "content": "SECRET_PUBLIC_BIO: Open-source engineer.",
                "kind": "fact",
                "domains": ["work"],
                "sensitivity_tier": "public",
                "occurred_at": "2026-12-03T10:00:00+08:00",
            },
        )
        evolve_or_insert_atom(
            self.store,
            {
                "title": "Work Goal",
                "content": "SECRET_WORK_ROADMAP: Ship v1 by Q4.",
                "kind": "decision",
                "domains": ["work"],
                "sensitivity_tier": "work",
                "occurred_at": "2026-12-04T10:00:00+08:00",
            },
        )
        evolve_or_insert_atom(
            self.store,
            {
                "title": "Personal Health Note",
                "content": "SECRET_PERSONAL_HEALTH: Annual checkup scheduled.",
                "kind": "fact",
                "domains": ["work", "life_health"],
                "sensitivity_tier": "personal",
                "occurred_at": "2026-12-05T10:00:00+08:00",
            },
        )
        evolve_or_insert_atom(
            self.store,
            {
                "title": "Vault Compensation",
                "content": "SECRET_VAULT_SALARY: Base salary 1,234,567 CNY.",
                "kind": "fact",
                "domains": ["work", "finance_invest"],
                "sensitivity_tier": "vault",
                "occurred_at": "2026-12-06T10:00:00+08:00",
            },
        )

        prompts_by_tier: dict[str, list[str]] = {
            "public": [],
            "work": [],
            "personal": [],
            "vault": [],
        }

        def handler(request: httpx.Request) -> httpx.Response:
            tier = request.headers["x-memory-sensitivity-tier"]
            purpose = request.headers["x-memory-purpose"]
            self.assertEqual(purpose, "compile")
            body = json.loads(request.content.decode("utf-8"))
            user_prompt = body["messages"][-1]["content"]
            prompts_by_tier[tier].append(user_prompt)
            return _make_openai_json_response(
                {
                    "summary_md": f"# Compiled ({tier})\n\nSummary for {tier}.",
                    "structured_json": {"tier": tier},
                }
            )

        transport = httpx.MockTransport(handler)
        with httpx.Client(transport=transport) as http_client:
            direct_llm = LlmGatewayClient(
                MemoryConfig(
                    llm_base_url="http://127.0.0.1:9000/v1",
                    llm_api_key="k",
                    llm_model="m",
                    llm_gateway_mode="direct",
                ),
                http_client=http_client,
            )

            res = compile_dirty_dossiers(self.store, llm=direct_llm, limit=50)
            self.assertGreater(res["compiled"], 0)
            self.assertGreater(res["skipped_vault_direct"], 0)
            self.assertEqual(res["failed"], 0)

        # ZERO vault prompts sent to cloud in direct mode
        self.assertEqual(len(prompts_by_tier["vault"]), 0)

        # Public prompts NEVER see work / personal / vault
        self.assertGreater(len(prompts_by_tier["public"]), 0)
        for p in prompts_by_tier["public"]:
            self.assertIn("SECRET_PUBLIC_BIO", p)
            self.assertNotIn("SECRET_WORK_ROADMAP", p)
            self.assertNotIn("SECRET_PERSONAL_HEALTH", p)
            self.assertNotIn("SECRET_VAULT_SALARY", p)

        # Work prompts NEVER see personal / vault
        self.assertGreater(len(prompts_by_tier["work"]), 0)
        for p in prompts_by_tier["work"]:
            self.assertNotIn("SECRET_PERSONAL_HEALTH", p)
            self.assertNotIn("SECRET_VAULT_SALARY", p)
        self.assertTrue(any("SECRET_WORK_ROADMAP" in p for p in prompts_by_tier["work"]))

        # Personal prompts NEVER see vault
        self.assertGreater(len(prompts_by_tier["personal"]), 0)
        for p in prompts_by_tier["personal"]:
            self.assertNotIn("SECRET_VAULT_SALARY", p)

        # Vault non-finance dossiers remain dirty (skipped, not cleared!)
        still_dirty = self.store.list_dirty_dossiers(limit=50)
        self.assertTrue(all(d["max_tier"] == "vault" for d in still_dirty))
        self.assertGreater(len(still_dirty), 0)

        # Also verify deterministic local compilation when llm=None
        self.store.mark_dossier_dirty(
            dossier_key="self:core",
            max_tier="work",
            dossier_type="self_profile",
            title="个人核心档案",
        )
        local_res = compile_dirty_dossiers(self.store, llm=None, limit=50)
        self.assertEqual(local_res["compiled"], 1)
        self.assertGreater(local_res["skipped_vault_direct"], 0)
        work_self = self.store.get_dossier("self:core", allowed_tiers=["public", "work"])
        assert work_self is not None
        self.assertEqual(work_self["max_tier"], "work")
        self.assertIn("SECRET_WORK_ROADMAP", work_self["summary_md"])
        self.assertNotIn("SECRET_PERSONAL_HEALTH", work_self["summary_md"])
        self.assertNotIn("SECRET_VAULT_SALARY", work_self["summary_md"])

    def test_compile_finance_monthly_dossier_zero_llm_multicurrency_and_date_bounds(self) -> None:
        self.store.insert_transactions(
            [
                # Outside before month (Nov 30) — MUST be excluded
                {
                    "provider": "alipay",
                    "account_label": "6222021234567890123",
                    "occurred_at": "2026-11-30T23:59:59+08:00",
                    "direction": "out",
                    "amount_cents": 99900,
                    "currency": "CNY",
                    "counterparty": "Nov Merchant",
                    "category_l1": "餐饮",
                },
                # Inside month (Dec 01) — CNY income
                {
                    "provider": "bank",
                    "account_label": "6222021234567890123",
                    "occurred_at": "2026-12-01T00:00:00+08:00",
                    "direction": "in",
                    "amount_cents": 2000000,
                    "currency": "CNY",
                    "counterparty": "ACME Payroll",
                    "category_l1": "工资薪酬",
                },
                # Inside month (Dec 10) — CNY expense
                {
                    "provider": "alipay",
                    "account_label": "6222021234567890123",
                    "occurred_at": "2026-12-10T12:30:00+08:00",
                    "direction": "out",
                    "amount_cents": 35050,
                    "currency": "CNY",
                    "counterparty": "Blue Bottle Coffee",
                    "memo": "Card 6222021234567890123 latte",
                    "category_l1": "餐饮",
                },
                # Inside month (Dec 31 23:59:59) — CNY expense (boundary MUST be included!)
                {
                    "provider": "wechat_pay",
                    "account_label": "6222021234567890123",
                    "occurred_at": "2026-12-31T23:59:59+08:00",
                    "direction": "out",
                    "amount_cents": 12000,
                    "currency": "CNY",
                    "counterparty": "New Year Dinner",
                    "category_l1": "餐饮",
                },
                # Excluded reconciled duplicate in Dec — MUST be excluded from totals!
                {
                    "provider": "bank",
                    "account_label": "6222021234567890123",
                    "occurred_at": "2026-12-10T12:30:15+08:00",
                    "direction": "out",
                    "amount_cents": 35050,
                    "currency": "CNY",
                    "counterparty": "支付宝快捷支付",
                    "category_l1": "餐饮",
                    "exclude_from_totals": True,
                },
                # Inside month — USD expense (separate currency, MUST NOT be added to CNY!)
                {
                    "provider": "bank",
                    "account_label": "4000123456789012",
                    "occurred_at": "2026-12-15T09:00:00+08:00",
                    "direction": "out",
                    "amount_cents": 2000,
                    "currency": "USD",
                    "counterparty": "OpenAI",
                    "category_l1": "软件订阅",
                },
                # Inside month — USD income
                {
                    "provider": "bank",
                    "account_label": "4000123456789012",
                    "occurred_at": "2026-12-20T09:00:00+08:00",
                    "direction": "in",
                    "amount_cents": 50000,
                    "currency": "USD",
                    "counterparty": "Consulting Client",
                    "category_l1": "副业收入",
                },
                # Outside after month (Jan 01 00:00:00) — MUST be excluded!
                {
                    "provider": "alipay",
                    "account_label": "6222021234567890123",
                    "occurred_at": "2027-01-01T00:00:00+08:00",
                    "direction": "out",
                    "amount_cents": 88800,
                    "currency": "CNY",
                    "counterparty": "Jan Merchant",
                    "category_l1": "购物",
                },
            ]
        )

        self.store.mark_dossier_dirty(
            dossier_key="finance:2026-12",
            max_tier="vault",
            dossier_type="finance_monthly",
            title="财务月报 2026-12",
            domain_code="finance_invest",
            period_label="2026-12",
        )

        llm_calls = 0

        def fail_if_called(request: httpx.Request) -> httpx.Response:
            nonlocal llm_calls
            llm_calls += 1
            raise AssertionError("Finance monthly dossier MUST NOT call LLM!")

        transport = httpx.MockTransport(fail_if_called)
        with httpx.Client(transport=transport) as http_client:
            direct_llm = LlmGatewayClient(
                MemoryConfig(
                    llm_base_url="http://127.0.0.1:9000/v1",
                    llm_api_key="k",
                    llm_model="m",
                    llm_gateway_mode="direct",
                ),
                http_client=http_client,
            )
            stats = compile_dirty_dossiers(self.store, llm=direct_llm, limit=20)

        self.assertEqual(llm_calls, 0)
        self.assertEqual(stats, {"compiled": 1, "skipped_vault_direct": 0, "failed": 0})

        dossier = self.store.get_dossier("finance:2026-12", allowed_tiers=["vault"])
        assert dossier is not None
        self.assertEqual(dossier["max_tier"], "vault")
        self.assertFalse(dossier["is_dirty"])
        self.assertEqual(dossier["version"], 1)

        sj = dossier["structured_json"]
        self.assertIn("CNY", sj["currencies"])
        self.assertIn("USD", sj["currencies"])

        cny = sj["currencies"]["CNY"]
        self.assertEqual(cny["income_cents"], 2000000)
        self.assertEqual(cny["expense_cents"], 47050)  # 35050 + 12000 (Nov 30, Jan 01, excluded dup omitted!)
        self.assertEqual(cny["net_cents"], 1952950)
        self.assertIsInstance(cny["expense_cents"], int)

        usd = sj["currencies"]["USD"]
        self.assertEqual(usd["income_cents"], 50000)
        self.assertEqual(usd["expense_cents"], 2000)
        self.assertEqual(usd["net_cents"], 48000)

        # No bank account numbers anywhere in summary_md, structured_json, or atom
        serialized_json = json.dumps(sj, ensure_ascii=False)
        self.assertNotIn("6222021234567890123", dossier["summary_md"])
        self.assertNotIn("6222021234567890123", serialized_json)
        self.assertNotIn("4000123456789012", dossier["summary_md"])
        self.assertNotIn("4000123456789012", serialized_json)
        self.assertNotIn("Nov Merchant", dossier["summary_md"])
        self.assertNotIn("Jan Merchant", dossier["summary_md"])

        # Sanitized financial_summary atom upserted
        fin_atoms = self.store.query_memory_atoms(
            allowed_tiers=["vault"],
            domains=["finance_invest"],
            kinds=["financial_summary"],
        )
        self.assertEqual(len(fin_atoms), 1)
        self.assertEqual(fin_atoms[0]["atom_key"], "finance_summary:2026-12")
        self.assertEqual(fin_atoms[0]["sensitivity_tier"], "vault")
        self.assertNotIn("6222021234567890123", fin_atoms[0]["content"])

    def test_export_dossiers_markdown_frontmatter_and_tier_filter(self) -> None:
        self.store.mark_dossier_dirty(
            dossier_key="self:core",
            max_tier="work",
            dossier_type="self_profile",
            title="个人核心档案 (Work)",
        )
        self.store.save_compiled_dossier(
            dossier_key="self:core",
            max_tier="work",
            summary_md="# 个人核心档案\n\n- 专注工程交付。",
            structured_json={"k": "v"},
            source_atom_ids=[1, 2],
        )
        # Uncompiled dirty stub at personal — should NOT be exported
        self.store.mark_dossier_dirty(
            dossier_key="self:core",
            max_tier="personal",
            dossier_type="self_profile",
            title="个人核心档案 (Personal)",
        )
        # Compiled vault finance dossier
        compile_finance_monthly_dossier(self.store, "2026-12")

        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "export"
            all_res = export_dossiers_markdown(self.store, out_dir)
            self.assertEqual(all_res["exported"], 2)
            self.assertEqual(len(all_res["files"]), 2)

            work_file = out_dir / "work" / "self__core.md"
            vault_file = out_dir / "vault" / "finance__2026-12.md"
            self.assertTrue(work_file.exists())
            self.assertTrue(vault_file.exists())
            self.assertFalse((out_dir / "personal").exists())

            text = work_file.read_text(encoding="utf-8")
            self.assertTrue(text.startswith("---\n"))
            _, fm_raw, body = text.split("---\n", 2)
            fm = yaml.safe_load(fm_raw)
            self.assertEqual(fm["dossier_key"], "self:core")
            self.assertEqual(fm["max_tier"], "work")
            self.assertEqual(fm["version"], 1)
            self.assertEqual(fm["source_atom_ids"], [1, 2])
            self.assertIn("专注工程交付", body)

            # Tier-filtered export only writes allowed tiers
            work_only_dir = Path(tmp) / "work_only"
            filtered_res = export_dossiers_markdown(
                self.store,
                work_only_dir,
                allowed_tiers=["public", "work"],
            )
            self.assertEqual(filtered_res["exported"], 1)
            self.assertTrue((work_only_dir / "work" / "self__core.md").exists())
            self.assertFalse((work_only_dir / "vault").exists())


if __name__ == "__main__":
    unittest.main()
