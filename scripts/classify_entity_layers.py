"""Classify all KG nodes into a clean 3-layer entity hierarchy and sync real hub.db contacts/groups.

Layers stored in kg_nodes.attributes_json:
- entity_scope = 'real_life' (Layer 1): real friends, real WeChat groups, real orgs, real projects, real assets, locations, goals.
- entity_scope = 'scoped_subentity' (Layer 2): fictional characters / project internal modules / task details strictly scoped to a parent project.
- entity_scope = 'concept' (Layer 3): abstract skills, technical tools, general topics.
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from memory_core.config import MemoryConfig  # noqa: E402
from memory_core.store import PgMemoryCoreStore  # noqa: E402

# Merge duplicate nodes first
MERGES: list[tuple[str, str, list[str]]] = [
    ("ORBIT", "orbit-hub", ["orbit-hub", "ORBIT Hub"]),
    ("赤天化", "600227", ["600227"]),
]

# Explicit Layer-2 scoped sub-entities: name -> (sub_role, parent_canonical_name)
SCOPED_SUBENTITIES: dict[str, tuple[str, str]] = {
    "林昭": ("fictional_character", "暴君·重构版"),
    "林父": ("fictional_character", "暴君·重构版"),
    "林雨": ("fictional_character", "暴君·重构版"),
    "色情小说架构师": ("task_detail", "暴君·重构版"),
    "sao10k/l3.1-euryale-70b": ("project_module", "DomGuard"),
    "微信沙盒舱": ("project_module", "ORBIT"),
    "wxid终身主键方案": ("project_module", "ORBIT"),
    "多沙盒多微信并发托管": ("project_module", "ORBIT"),
    "python-docx": ("task_detail", "PDF转Word与PPT重制"),
    "python-pptx": ("task_detail", "PDF转Word与PPT重制"),
    "pymupdf": ("task_detail", "PDF转Word与PPT重制"),
    "PowerPoint COM 与 Word COM 渲染校验": ("task_detail", "PDF转Word与PPT重制"),
}

WECHAT_GROUPS = {
    "赚点股票💰",
    "清华科技园快乐足球群",
    "🌻原力英语90期VIP9班",
    "0225橙啦 原力英语学习群",
    "环球时代&深港通 合作交流群",
    "75Herry.[HGCCG]-小河&岳哥口播智能体服务群",
    "Herry.[HGCCG]的智能体专属服务群07-06",
    "SH-GEO内部对接",
}

SKIP_CONTACT_KEYWORDS = (
    "except：", "except:", "placeholder", "sessionholder",
    "文件传输助手", "微信团队", "微信支付", "clawbot",
)


def merge_pair(store: PgMemoryCoreStore, keep_name: str, drop_name: str, extra_aliases: list[str]) -> None:
    with store._read_cursor() as cur:
        cur.execute("SELECT id, canonical_name, aliases FROM kg_nodes WHERE canonical_name IN (%s, %s)", (keep_name, drop_name))
        by_name = {r["canonical_name"]: dict(r) for r in cur.fetchall()}
    keep = by_name.get(keep_name)
    drop = by_name.get(drop_name)
    if not keep:
        return
    keep_id = int(keep["id"])
    aliases = list(keep.get("aliases") or [])
    for a in extra_aliases:
        if a and a != keep_name and a not in aliases:
            aliases.append(a)
    with store._write_cursor() as cur:
        if drop and int(drop["id"]) != keep_id:
            drop_id = int(drop["id"])
            for a in (drop.get("aliases") or []):
                if a and a != keep_name and a not in aliases:
                    aliases.append(a)
            # Delete edges that would collide with existing edges on keep_id
            cur.execute(
                """
                DELETE FROM kg_edges e1
                WHERE e1.src_node_id = %s
                  AND EXISTS (
                      SELECT 1 FROM kg_edges e2
                      WHERE e2.src_node_id = %s AND e2.dst_node_id = e1.dst_node_id AND e2.relation_type = e1.relation_type
                  )
                """,
                (drop_id, keep_id),
            )
            cur.execute(
                """
                DELETE FROM kg_edges e1
                WHERE e1.dst_node_id = %s
                  AND EXISTS (
                      SELECT 1 FROM kg_edges e2
                      WHERE e2.src_node_id = e1.src_node_id AND e2.dst_node_id = %s AND e2.relation_type = e1.relation_type
                  )
                """,
                (drop_id, keep_id),
            )
            cur.execute("UPDATE kg_edges SET src_node_id = %s WHERE src_node_id = %s AND dst_node_id <> %s", (keep_id, drop_id, keep_id))
            cur.execute("UPDATE kg_edges SET dst_node_id = %s WHERE dst_node_id = %s AND src_node_id <> %s", (keep_id, drop_id, keep_id))
            cur.execute("DELETE FROM kg_edges WHERE src_node_id = %s OR dst_node_id = %s", (drop_id, drop_id))
            cur.execute(
                "UPDATE memory_atoms SET entity_ids = array_replace(entity_ids, %s, %s) WHERE %s = ANY(entity_ids)",
                (drop_id, keep_id, drop_id),
            )
            cur.execute("DELETE FROM kg_nodes WHERE id = %s", (drop_id,))
            print(f"[merge] {drop_name}(#{drop_id}) -> {keep_name}(#{keep_id})", flush=True)
        cur.execute("UPDATE kg_nodes SET aliases = %s, updated_at = NOW() WHERE id = %s", (aliases, keep_id))


def sync_real_hub_contacts(store: PgMemoryCoreStore) -> int:
    hub_db = Path(r"D:\project\orbit-hub\data\hub.db")
    if not hub_db.exists():
        return 0
    conn = sqlite3.connect(str(hub_db))
    rows = conn.execute(
        "SELECT username, display_name, is_group FROM contacts WHERE display_name IS NOT NULL AND trim(display_name) <> ''"
    ).fetchall()
    conn.close()

    with store._read_cursor() as cur:
        cur.execute("SELECT id, canonical_name, node_type, attributes_json FROM kg_nodes")
        nodes = cur.fetchall()

    existing = {str(r["canonical_name"]).strip(): int(r["id"]) for r in nodes}
    owner = next((r for r in nodes if r["node_type"] == "self" and r["canonical_name"] == "我"), None)
    self_id = int(owner["id"]) if owner else None
    self_attrs = owner["attributes_json"] if owner else {}
    own_work_names = {
        str(alias).rstrip(":： ").casefold()
        for alias in (self_attrs.get("verified_work_wechat_aliases") or [])
    }
    added = 0
    for uname, dname, is_group in rows:
        uname_s = str(uname or "").strip()
        name = str(dname or "").strip()
        if not name or len(name) < 2:
            continue
        # Skip Official Accounts (gh_*) and test/system placeholders
        if uname_s.startswith("gh_") or any(k in name.lower() for k in SKIP_CONTACT_KEYWORDS):
            continue
        if not is_group and not uname_s.endswith("@chatroom") and name.rstrip(":： ").casefold() in own_work_names:
            continue
        is_grp = bool(is_group) or uname_s.endswith("@chatroom") or (name in WECHAT_GROUPS)
        ntype = "org" if is_grp else "person"
        sub_role = "wechat_group" if is_grp else "real_friend"
        if name not in existing:
            nid = store.upsert_kg_node(
                {
                    "node_type": ntype,
                    "canonical_name": name,
                    "summary": f"微信{'真实群聊' if is_grp else '真实好友'}（来源：ORBIT 微信联系人）",
                    "attributes_json": {
                        "entity_scope": "real_life",
                        "sub_role": sub_role,
                        "wx_username": uname_s,
                    },
                    "sensitivity_tier": "work",
                }
            )
            existing[name] = nid
            added += 1
            if self_id and nid != self_id:
                store.upsert_kg_edge(
                    {
                        "src_node_id": self_id,
                        "dst_node_id": nid,
                        "relation_type": "member_of" if is_grp else "knows",
                        "description": f"真实微信{'群聊' if is_grp else '好友'}",
                        "weight": 0.8,
                        "sensitivity_tier": "work",
                    }
                )
    return added


def classify_all_nodes(store: PgMemoryCoreStore) -> dict[str, int]:
    with store._read_cursor() as cur:
        cur.execute("SELECT id, node_type, canonical_name, attributes_json FROM kg_nodes ORDER BY id")
        nodes = [dict(r) for r in cur.fetchall()]

    id_by_name = {str(n["canonical_name"]).strip(): int(n["id"]) for n in nodes}
    counts = {"real_life": 0, "scoped_subentity": 0, "concept": 0}

    with store._write_cursor() as cur:
        for n in nodes:
            nid = int(n["id"])
            cname = str(n["canonical_name"]).strip()
            ntype = str(n["node_type"] or "topic")
            attrs = dict(n.get("attributes_json") or {})

            if cname in SCOPED_SUBENTITIES:
                sub_role, parent_name = SCOPED_SUBENTITIES[cname]
                parent_id = id_by_name.get(parent_name)
                attrs["entity_scope"] = "scoped_subentity"
                attrs["sub_role"] = sub_role
                attrs["parent_entity_name"] = parent_name
                if parent_id:
                    attrs["parent_entity_id"] = parent_id
                    # Ensure edge from sub-entity to parent project exists
                    cur.execute(
                        "SELECT 1 FROM kg_edges WHERE (src_node_id=%s AND dst_node_id=%s) OR (src_node_id=%s AND dst_node_id=%s) LIMIT 1",
                        (nid, parent_id, parent_id, nid),
                    )
                    if not cur.fetchone():
                        cur.execute(
                            """
                            INSERT INTO kg_edges (src_node_id, dst_node_id, relation_type, description, weight, sensitivity_tier)
                            VALUES (%s, %s, 'scoped_in', %s, 1.0, 'personal')
                            """,
                            (nid, parent_id, f"仅属于「{parent_name}」的内部元素（{sub_role}）"),
                        )
                counts["scoped_subentity"] += 1
            elif ntype in ("skill", "topic"):
                attrs["entity_scope"] = "concept"
                attrs.setdefault("sub_role", ntype)
                counts["concept"] += 1
            else:
                attrs["entity_scope"] = "real_life"
                if cname in WECHAT_GROUPS:
                    attrs["sub_role"] = "wechat_group"
                elif ntype == "person":
                    attrs.setdefault("sub_role", "real_friend")
                elif ntype == "org":
                    attrs.setdefault("sub_role", "real_org")
                elif ntype == "project":
                    attrs.setdefault("sub_role", "real_project")
                elif ntype == "asset":
                    attrs.setdefault("sub_role", "real_asset")
                else:
                    attrs.setdefault("sub_role", ntype)
                counts["real_life"] += 1

            cur.execute(
                "UPDATE kg_nodes SET attributes_json = %s::jsonb, updated_at = NOW() WHERE id = %s",
                (json.dumps(attrs, ensure_ascii=False), nid),
            )
    return counts


def main() -> None:
    store = PgMemoryCoreStore(MemoryConfig.from_env().pg_dsn)
    for keep, drop, aliases in MERGES:
        merge_pair(store, keep, drop, aliases)
    added = sync_real_hub_contacts(store)
    counts = classify_all_nodes(store)
    print(f"[done] added_hub_contacts={added}, layer_counts={counts}", flush=True)


if __name__ == "__main__":
    main()
