"""Deduplicate KG entities and synthesize cross-source entity-to-entity edges via DeepSeek.

Steps:
1. Merge duplicate nodes (e.g., 深圳市安络科技有限公司 -> 安络科技, AI工程师求职 -> 求职),
   preserving aliases and repointing kg_edges + memory_atoms.entity_ids.
2. Feed the unified node roster + evidence atoms to DeepSeek in thematic batches
   to synthesize grounded cross-entity edges (person<->org, person<->group,
   asset<->group/person, project<->org/asset/skill, org<->location, etc.).
3. Re-backfill memory_atoms.entity_ids using canonical_name + aliases + kg_edges.
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
    if "=" in line and not line.strip().startswith("#"):
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())

from memory_core.config import MemoryConfig  # noqa: E402
from memory_core.llm_client import LlmGatewayClient  # noqa: E402
from memory_core.store import PgMemoryCoreStore  # noqa: E402

MERGE_MAP: list[tuple[str, str, list[str]]] = [
    # (keep_canonical, merge_from_canonical, extra_aliases)
    ("安络科技", "深圳市安络科技有限公司", ["深圳市安络科技有限公司", "安络", "普瑞数安"]),
    ("求职", "AI工程师求职", ["AI工程师求职", "找工作"]),
    ("AI应用开发", "AI工程师", ["AI工程师", "AI应用开发工程师"]),
]

SYNTH_SYSTEM_PROMPT = (
    "你是严谨的中文知识图谱关系架构师。给定当前图谱中的已有实体清单（nodes）与真实证据原子（atoms），"
    "请补充【跨事件、跨来源的实体间关联】（edges），并可补充证据中明确出现但清单遗漏的核心实体（例如重要公司、项目、真实好友/群聊）。\n"
    "【严格红线】\n"
    "1. 只建立有明确证据支撑的真实关系，严禁编造！\n"
    "2. 重点建立非星型的网状连接：人↔公司（employed_at / colleague_at / client_of）、人↔群聊（member_of）、"
    "资产/股票↔人或群（holds / discussed_in）、项目↔公司或资料或技术（part_of / documented_in / uses_tool）、"
    "公司↔地点（located_in）、资料↔项目或目标（supports / documented_in）。\n"
    "3. 禁止创建无意义水节点（如测试号、公众号、通用词）。\n"
    "4. 严格返回唯一 JSON：{\"new_nodes\": [{\"canonical_name\": \"...\", \"node_type\": \"org|person|project|asset|topic|skill|location|goal|event\", \"aliases\": [...], \"summary\": \"...\"}], "
    "\"edges\": [{\"src\": \"实体规范名\", \"dst\": \"实体规范名\", \"relation_type\": \"employed_at|colleague_at|member_of|discussed_in|holds|works_on|collaborates_with|client_of|documented_in|uses_tool|part_of|located_in|owns|interested_in|related_to\", \"description\": \"简洁中文依据\"}]}"
)


def merge_nodes(store: PgMemoryCoreStore) -> None:
    with store._read_cursor() as cur:
        cur.execute("SELECT id, canonical_name, aliases, summary FROM kg_nodes")
        by_name = {r["canonical_name"]: dict(r) for r in cur.fetchall()}

    with store._write_cursor() as cur:
        for keep_name, drop_name, extra_aliases in MERGE_MAP:
            keep = by_name.get(keep_name)
            drop = by_name.get(drop_name)
            if not keep:
                continue
            keep_id = int(keep["id"])
            aliases = list(keep.get("aliases") or [])
            for a in extra_aliases:
                if a and a != keep_name and a not in aliases:
                    aliases.append(a)
            if drop and int(drop["id"]) != keep_id:
                drop_id = int(drop["id"])
                for a in (drop.get("aliases") or []):
                    if a and a != keep_name and a not in aliases:
                        aliases.append(a)
                # Repoint edges avoiding self-loops and unique collisions
                cur.execute(
                    "UPDATE kg_edges SET src_node_id = %s WHERE src_node_id = %s AND dst_node_id <> %s",
                    (keep_id, drop_id, keep_id),
                )
                cur.execute(
                    "UPDATE kg_edges SET dst_node_id = %s WHERE dst_node_id = %s AND src_node_id <> %s",
                    (keep_id, drop_id, keep_id),
                )
                cur.execute("DELETE FROM kg_edges WHERE src_node_id = %s OR dst_node_id = %s", (drop_id, drop_id))
                # Repoint memory_atoms.entity_ids
                cur.execute(
                    "UPDATE memory_atoms SET entity_ids = array_replace(entity_ids, %s, %s) WHERE %s = ANY(entity_ids)",
                    (drop_id, keep_id, drop_id),
                )
                cur.execute("DELETE FROM kg_nodes WHERE id = %s", (drop_id,))
                print(f"[merge] {drop_name}(#{drop_id}) -> {keep_name}(#{keep_id})", flush=True)
            cur.execute("UPDATE kg_nodes SET aliases = %s, updated_at = NOW() WHERE id = %s", (aliases, keep_id))


def backfill_atom_entities(store: PgMemoryCoreStore) -> int:
    with store._read_cursor() as cur:
        cur.execute("SELECT id, canonical_name, aliases, node_type FROM kg_nodes")
        nodes = [dict(r) for r in cur.fetchall()]
        cur.execute("SELECT src_node_id, dst_node_id, source_atom_id FROM kg_edges WHERE source_atom_id IS NOT NULL")
        edges = [dict(r) for r in cur.fetchall()]
        cur.execute("SELECT id, title, content, entity_ids, source_event_ids FROM memory_atoms")
        atoms = [dict(r) for r in cur.fetchall()]

    self_ids = {int(n["id"]) for n in nodes if n["node_type"] == "self" or n["canonical_name"] == "我"}
    edge_nodes_by_atom: dict[int, set[int]] = {}
    for r in edges:
        aid = int(r["source_atom_id"])
        s = edge_nodes_by_atom.setdefault(aid, set())
        s.add(int(r["src_node_id"]))
        s.add(int(r["dst_node_id"]))

    node_terms: list[tuple[int, list[str]]] = []
    for n in nodes:
        nid = int(n["id"])
        if nid in self_ids:
            continue
        terms = [str(n["canonical_name"]).strip()] + [str(al).strip() for al in (n.get("aliases") or []) if str(al).strip()]
        terms = [t.lower() for t in terms if len(t) >= 2]
        if terms:
            node_terms.append((nid, terms))

    event_to_nodes: dict[int, set[int]] = {}
    atom_eids: dict[int, set[int]] = {}
    for a in atoms:
        aid = int(a["id"])
        eids = set(int(x) for x in (a.get("entity_ids") or []))
        eids.update(edge_nodes_by_atom.get(aid, set()))
        hay = f"{a.get('title') or ''} {a.get('content') or ''}".lower()
        for nid, terms in node_terms:
            if any(t in hay for t in terms):
                eids.add(nid)
        atom_eids[aid] = eids
        for ev_id in (a.get("source_event_ids") or []):
            event_to_nodes.setdefault(int(ev_id), set()).update(eids - self_ids)

    linked = 0
    with store._write_cursor() as cur:
        for a in atoms:
            aid = int(a["id"])
            eids = atom_eids[aid]
            if not (eids - self_ids):
                for ev_id in (a.get("source_event_ids") or []):
                    eids.update(list(event_to_nodes.get(int(ev_id), set()))[:3])
            if eids:
                linked += 1
                cur.execute("UPDATE memory_atoms SET entity_ids = %s WHERE id = %s", (sorted(eids), aid))
    return linked


def main() -> None:
    cfg = MemoryConfig.from_env()
    store = PgMemoryCoreStore(cfg.pg_dsn)
    llm = LlmGatewayClient(cfg, timeout=120.0)

    merge_nodes(store)

    # Load current nodes + grouped atoms for DeepSeek cross-entity synthesis
    with store._read_cursor() as cur:
        cur.execute("SELECT id, node_type, canonical_name, aliases FROM kg_nodes ORDER BY node_type, id")
        nodes = [dict(r) for r in cur.fetchall()]
        cur.execute(
            """
            SELECT id, kind, title, left(content, 240) AS content, domains
            FROM memory_atoms
            WHERE state = 'active' AND sensitivity_tier <> 'vault'
            ORDER BY importance DESC, id DESC
            LIMIT 220
            """
        )
        atoms = [dict(r) for r in cur.fetchall()]

    node_roster = [
        {"name": n["canonical_name"], "type": n["node_type"], "aliases": n.get("aliases") or []}
        for n in nodes
    ]

    # Split atoms into 3 focused batches so DeepSeek has rich context without truncation
    batches = [
        ("工作履历、公司、求职与项目", [a for a in atoms if any(d in (a.get("domains") or []) for d in ("work", "growth"))][:75]),
        ("财务投资、股票资产、微信群与人脉", [a for a in atoms if any(d in (a.get("domains") or []) for d in ("finance_invest", "relationships", "life_health"))][:75]),
        ("自研AI工具、产品设计与创意项目", [a for a in atoms if any(d in (a.get("domains") or []) for d in ("tools_ai", "design_creative"))][:75]),
    ]

    valid_node_types = {"self", "person", "org", "project", "event", "location", "topic", "skill", "asset", "goal"}
    added_nodes = 0
    added_edges = 0

    for label, batch_atoms in batches:
        if not batch_atoms:
            continue
        user_prompt = json.dumps(
            {
                "theme": label,
                "existing_nodes": node_roster,
                "evidence_atoms": [
                    {"id": a["id"], "kind": a["kind"], "title": a["title"], "content": a["content"]}
                    for a in batch_atoms
                ],
            },
            ensure_ascii=False,
        )
        resp = llm.chat_json(SYNTH_SYSTEM_PROMPT, user_prompt, tier="personal", purpose="extract")

        # Refresh lookup map
        with store._read_cursor() as cur:
            cur.execute("SELECT id, canonical_name, aliases FROM kg_nodes")
            name_to_id: dict[str, int] = {}
            for r in cur.fetchall():
                name_to_id[str(r["canonical_name"]).strip()] = int(r["id"])
                for al in (r.get("aliases") or []):
                    name_to_id[str(al).strip()] = int(r["id"])

        for rn in (resp.get("new_nodes") or []):
            if not isinstance(rn, dict):
                continue
            cname = str(rn.get("canonical_name") or "").strip()
            ntype = str(rn.get("node_type") or "topic").strip()
            if not cname or len(cname) < 2 or ntype not in valid_node_types:
                continue
            if cname in name_to_id:
                continue
            nid = store.upsert_kg_node(
                {
                    "node_type": ntype,
                    "canonical_name": cname,
                    "aliases": [str(x).strip() for x in (rn.get("aliases") or []) if str(x).strip()],
                    "summary": str(rn.get("summary") or "").strip(),
                    "sensitivity_tier": "personal",
                }
            )
            name_to_id[cname] = nid
            node_roster.append({"name": cname, "type": ntype, "aliases": rn.get("aliases") or []})
            added_nodes += 1

        for re_edge in (resp.get("edges") or []):
            if not isinstance(re_edge, dict):
                continue
            src = str(re_edge.get("src") or "").strip()
            dst = str(re_edge.get("dst") or "").strip()
            rel = str(re_edge.get("relation_type") or "related_to").strip()
            desc = str(re_edge.get("description") or "").strip()
            sid = name_to_id.get(src)
            did = name_to_id.get(dst)
            if not sid or not did or sid == did:
                continue
            store.upsert_kg_edge(
                {
                    "src_node_id": sid,
                    "dst_node_id": did,
                    "relation_type": rel,
                    "description": desc,
                    "weight": 1.0,
                    "sensitivity_tier": "personal",
                }
            )
            added_edges += 1
        print(f"[synth] batch '{label}' -> total added_nodes={added_nodes}, added_edges={added_edges}", flush=True)

    linked = backfill_atom_entities(store)
    with store._read_cursor() as cur:
        cur.execute("SELECT COUNT(*) AS n FROM kg_nodes")
        nc = cur.fetchone()["n"]
        cur.execute("SELECT COUNT(*) AS n FROM kg_edges")
        ec = cur.fetchone()["n"]
    print(f"[done] kg_nodes={nc}, kg_edges={ec}, linked_atoms={linked}", flush=True)


if __name__ == "__main__":
    main()
