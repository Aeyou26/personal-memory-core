from __future__ import annotations

import calendar
import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from memory_core.config import (
    TIER_ORDER,
    VALID_KINDS,
    VALID_NODE_TYPES,
    VALID_STATES,
    VALID_TIERS,
    tier_rank,
    tiers_up_to,
)
from memory_core.llm_client import LlmGatewayClient, VaultCloudBlockedError
from memory_core.store import MemoryCoreStore

_YYYY_MM_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
_ACCOUNT_NUMBER_RE = re.compile(r"(?<!\d)(?:\d{4}[\s-]?){3,5}\d{1,4}(?!\d)|\b\d{12,24}\b")
_UNSAFE_FILENAME_RE = re.compile(r"[^A-Za-z0-9._\-\u4e00-\u9fff]+")

_CURRENCY_SYMBOLS: dict[str, str] = {
    "CNY": "¥",
    "RMB": "¥",
    "USD": "$",
    "HKD": "HK$",
    "EUR": "€",
    "GBP": "£",
    "JPY": "¥",
}

_KIND_DISPLAY_ORDER: tuple[str, ...] = (
    "profile_rule",
    "decision",
    "commitment",
    "preference",
    "fact",
    "lesson",
    "financial_summary",
)

_KIND_HEADINGS: dict[str, str] = {
    "profile_rule": "核心规则与底线 (Profile Rules)",
    "decision": "关键决策 (Decisions)",
    "commitment": "承诺与待办 (Commitments)",
    "preference": "偏好习惯 (Preferences)",
    "fact": "关键事实 (Facts)",
    "lesson": "复盘与经验 (Lessons)",
    "financial_summary": "财务汇总 (Financial Summaries)",
}

_EXTRACT_SYSTEM_PROMPT = (
    "你是严谨的中文个人全维记忆架构师。请从给定的原始事件（可能是AI对话、项目文档、个人笔记或微信聊天）中，"
    "提炼高价值、可复用的知识图谱实体（nodes）、实体关系（edges）和原子记忆（atoms），严格返回唯一 JSON 对象：{\"nodes\": [...], \"edges\": [...], \"atoms\": [...]}。\n"
    "【硬性提炼质量红线】\n"
    "1. 全部 title、content、summary、description 必须使用简洁准确的中文，绝不复读无意义寒暄（如「好的」「收到」「说话」「111」）；若整段内容是纯系统引导模板（如 BOOTSTRAP/AGENTS/SOUL 默认设定）、克隆的第三方开源项目说明书（如 SillyTavern/Kronos/Vite 模板）或纯代码片段无用户个人/业务信息，直接返回空数组 {\"nodes\":[],\"edges\":[],\"atoms\":[]}。\n"
    "2. 根据内容和来源识别演示或模拟话术，微信昵称本身不能证明会话是测试；服务号推送和广告不能作为人脉或工作经历的证据。\n"
    "3. 跳过系统号和无法核实的代号。用户本人需连边时使用 canonical_name='我'、node_type='self'。仅在语境明确指向自然人时标为 person；持仓、证券简称和证券代码对应 asset，公司主体对应 org。无法确认类型时先保留原始证据，省略该节点。\n"
    "   微信 person 必须附 person_evidence={kind:'explicit_human_role',quote:'含候选姓名及明确人物行为或身份的连续原文'}。昵称、通讯录名、会话标题、群里被提及或跟某人同群，只能当候选线索。同名不合并。项目、机构、产品、证券和机器人应按其实际类型处理。\n"
    "4. node_type 只能从这 10 类中选：self, person, org, project, event, location, topic, skill, asset, goal。同时每个 node 必须在 attributes_json 中标注 entity_scope 分层：\n"
    "   - entity_scope='real_life'：真实世界跨事件实体（真实好友/人脉、真实公司/机构、真实微信群、真实项目/事业如写小说这件事本身、真实资产/股票/资料）；\n"
    "   - entity_scope='scoped_subentity'：仅在单个项目/创作/任务内部产生的局部元素（如小说虚构角色、单项目内部技术模块/临时模型），必须填写 parent_entity（所属真实项目名）与 sub_role（fictional_character/project_module/task_detail），严禁把虚构角色与真实好友平级！\n"
    "   - entity_scope='concept'：抽象技能、通用主题或宏观概念。\n"
    "5. atom 的 kind 只能从这 7 类中选：fact（客观事实）, decision（关键决定）, commitment（承诺/待办）, preference（偏好习惯）, lesson（复盘教训）, profile_rule（个人原则）, financial_summary（财务摘要）。\n"
    "6. atom 的 domains 必须是 1~3 个合法领域码数组：work（工作与事业）, finance_invest（财务与投资）, growth（成长与学习）, relationships（人脉与关系）, life_health（生活与健康）, design_creative（设计与创意）, tools_ai（工具与AI）。\n"
    "7. 若新原子更新、推翻或完成了上下文中已有的 active decision/preference/commitment，设置 supersedes_atom_id（旧原子整数ID）与 new_state_for_old（'superseded' 或 'done'）；严禁推翻 confidence>=1.0 的 profile_rule。\n"
    "8. 宁缺毋滥：每条事件最多提炼 2~5 个高价值原子与核心实体，每条边必须指明清晰的中文/英文语义关系（works_on/collaborates_with/client_of/uses_tool/decided/interested_in/located_in/owns/part_of/related_to）。"
)

_COMPILE_SYSTEM_PROMPT = (
    "你是严谨的中文个人全维记忆档案主编。请将给定的当前有效原子记忆（atoms）汇总为一份结构清晰、结论先行、可直接供其他 AI 秒懂的中文 Markdown 汇总档案。\n"
    "要求：\n"
    "1. 严格忠实于给定 atoms，绝不编造未出现的事实，绝不把测试对话/演示人设/第三方开源项目写成用户的真实职业或自研项目；\n"
    "2. 严格遵守密级边界（绝不提及未提供的其他密级内容）；\n"
    "3. 归纳共同主题、已发生事项、明确约定和仍待核对的变化。关键结论标注支持它的原子记忆 ID。区分谁说了什么、事实与判断、计划与完成，勿把第三方报道写成本人经历。key_people 只列已知实体类型为 person 或 self 的人物；证券和组织不得放入。\n"
    "4. 严格返回唯一 JSON 对象：{\"summary_md\": \"Markdown字符串\", \"structured_json\": {\"current_focus\": [...], \"key_decisions\": [...], \"open_commitments\": [...], \"key_people\": [...], \"highlights\": [...]}}。"
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _tiers_at_or_above(tier: str) -> list[str]:
    min_rank = tier_rank(tier)
    return [t for t in VALID_TIERS if TIER_ORDER[t] >= min_rank]


def _clamp_tier_at_least(candidate: Any, floor_tier: str) -> str:
    """Ensure extracted artifact sensitivity is never downgraded below its source event tier."""
    floor_rank = tier_rank(floor_tier)
    if isinstance(candidate, str) and candidate in VALID_TIERS:
        if tier_rank(candidate) >= floor_rank:
            return candidate
    return floor_tier


def _is_protected_profile_rule(atom: dict[str, Any] | None) -> bool:
    if not atom:
        return False
    return atom.get("kind") == "profile_rule" and float(atom.get("confidence", 0.0)) >= 1.0


def _month_date_bounds(period_label: str) -> tuple[str, str]:
    """Return inclusive (YYYY-MM-01, YYYY-MM-last_day) matching store.py's inclusive date_to."""
    label = str(period_label or "").strip()
    if not _YYYY_MM_RE.match(label):
        raise ValueError(f"Invalid period_label {period_label!r}; expected 'YYYY-MM'")
    year_s, month_s = label.split("-")
    year = int(year_s)
    month = int(month_s)
    last_day = calendar.monthrange(year, month)[1]
    return f"{year:04d}-{month:02d}-01", f"{year:04d}-{month:02d}-{last_day:02d}"


def _format_cents(amount_cents: int, currency: str) -> str:
    """Format exact integer fen/cents into a decimal display string with zero float math."""
    cents = int(amount_cents)
    sign = "-" if cents < 0 else ""
    major, minor = divmod(abs(cents), 100)
    ccy = (currency or "CNY").upper()
    symbol = _CURRENCY_SYMBOLS.get(ccy)
    if symbol:
        return f"{sign}{symbol}{major:,}.{minor:02d} ({ccy})"
    return f"{sign}{ccy} {major:,}.{minor:02d}"


def _redact_account_numbers(text: str) -> str:
    if not text:
        return ""
    return _ACCOUNT_NUMBER_RE.sub("[REDACTED_ACCOUNT]", str(text))


def _safe_dossier_filename(dossier_key: str) -> str:
    """Convert dossier_key (e.g. 'self:core', 'finance:2026-12') to a safe cross-platform filename stem."""
    cleaned = str(dossier_key or "").strip().replace(":", "__")
    cleaned = _UNSAFE_FILENAME_RE.sub("_", cleaned)
    cleaned = cleaned.replace("..", "_").strip("._ ")
    return cleaned or "dossier"


def _mark_atom_dossiers_dirty(
    store: MemoryCoreStore,
    atom: dict[str, Any],
) -> list[str]:
    """Mark self:core, domain:<d>, entity:<type>:<id>, and period:YYYY-MM dirty for max_tier >= atom tier."""
    atom_tier = str(atom.get("sensitivity_tier", "personal"))
    target_tiers = _tiers_at_or_above(atom_tier)
    dirty_targets: list[str] = []

    # 1. self:core
    for max_tier in target_tiers:
        store.mark_dossier_dirty(
            dossier_key="self:core",
            max_tier=max_tier,
            dossier_type="self_profile",
            title="个人核心档案",
        )
        dirty_targets.append(f"self:core@{max_tier}")

    # 2. domain:<d>
    seen_domains: list[str] = []
    for raw_dom in atom.get("domains") or []:
        dom = str(raw_dom).strip()
        if dom and dom not in seen_domains:
            seen_domains.append(dom)
    for dom in seen_domains:
        dkey = f"domain:{dom}"
        for max_tier in target_tiers:
            store.mark_dossier_dirty(
                dossier_key=dkey,
                max_tier=max_tier,
                dossier_type="domain",
                title=f"领域总结 · {dom}",
                domain_code=dom,
            )
            dirty_targets.append(f"{dkey}@{max_tier}")

    # 3. entity:<type>:<id>
    entity_ids = [int(x) for x in (atom.get("entity_ids") or [])]
    if entity_ids:
        nodes = store.get_kg_nodes(ids=entity_ids, allowed_tiers=None, limit=len(entity_ids) + 10)
        node_by_id = {int(n["id"]): n for n in nodes}
        seen_eids: set[int] = set()
        for eid in entity_ids:
            if eid in seen_eids:
                continue
            seen_eids.add(eid)
            node = node_by_id.get(eid)
            if node is not None:
                node_type = str(node["node_type"])
                title = f"{node['canonical_name']} ({node_type})"
            else:
                node_type = "entity"
                title = f"Entity #{eid}"
            ekey = f"entity:{node_type}:{eid}"
            for max_tier in target_tiers:
                store.mark_dossier_dirty(
                    dossier_key=ekey,
                    max_tier=max_tier,
                    dossier_type="entity",
                    title=title,
                    entity_id=eid,
                )
                dirty_targets.append(f"{ekey}@{max_tier}")

    # 4. period:YYYY-MM
    occurred_at = str(atom.get("occurred_at") or _utc_now_iso()).strip()
    period_label = occurred_at[:7]
    if _YYYY_MM_RE.match(period_label):
        pkey = f"period:{period_label}"
        for max_tier in target_tiers:
            store.mark_dossier_dirty(
                dossier_key=pkey,
                max_tier=max_tier,
                dossier_type="period",
                title=f"月度记忆 · {period_label}",
                period_label=period_label,
            )
            dirty_targets.append(f"{pkey}@{max_tier}")

    return dirty_targets


def _has_protected_profile_rule_with_key(store: MemoryCoreStore, atom_key: str) -> bool:
    rules = store.query_memory_atoms(
        allowed_tiers=list(VALID_TIERS),
        kinds=["profile_rule"],
        states=["active"],
        limit=500,
    )
    for r in rules:
        if r.get("atom_key") == atom_key and _is_protected_profile_rule(r):
            return True
    return False


def evolve_or_insert_atom(
    store: MemoryCoreStore,
    new_atom: dict[str, Any],
    supersedes_atom_id: int | None = None,
    new_state_for_old: str = "superseded",
) -> int:
    """Upsert/insert an atom, optionally supersede a non-protected old atom, and mark tier-safe dossiers dirty."""
    if supersedes_atom_id is not None and new_state_for_old not in VALID_STATES:
        raise ValueError(
            f"Invalid new_state_for_old {new_state_for_old!r}; expected one of {VALID_STATES}"
        )

    atom_payload = dict(new_atom)

    # Guard against overwriting an existing protected profile_rule (kind=='profile_rule' and confidence>=1.0)
    if not _is_protected_profile_rule(atom_payload):
        if atom_payload.get("id") is not None:
            existing = store.get_memory_atom(int(atom_payload["id"]))
            if _is_protected_profile_rule(existing):
                atom_payload.pop("id", None)
        raw_key = atom_payload.get("atom_key")
        atom_key = str(raw_key).strip() if raw_key not in (None, "") else None
        if atom_key and _has_protected_profile_rule_with_key(store, atom_key):
            atom_payload["atom_key"] = None

    new_id = store.upsert_memory_atom(atom_payload)

    if supersedes_atom_id is not None:
        old_id = int(supersedes_atom_id)
        if old_id != new_id:
            old_atom = store.get_memory_atom(old_id)
            if old_atom is not None and not _is_protected_profile_rule(old_atom):
                store.mark_atom_superseded(
                    old_id,
                    new_id,
                    new_state=new_state_for_old,
                )

    saved = store.get_memory_atom(new_id) or atom_payload
    _mark_atom_dossiers_dirty(store, saved)
    return new_id


def _extract_hint_domains(ev: dict[str, Any]) -> list[str]:
    meta = ev.get("metadata_json") or {}
    if not isinstance(meta, dict):
        return []
    domains: list[str] = []
    raw_domains = meta.get("domains")
    if isinstance(raw_domains, list):
        for d in raw_domains:
            s = str(d).strip()
            if s and s not in domains:
                domains.append(s)
    elif isinstance(meta.get("domain"), str):
        s = meta["domain"].strip()
        if s:
            domains.append(s)
    return domains


def _build_extract_user_prompt(
    ev: dict[str, Any],
    existing_atoms: list[dict[str, Any]],
) -> str:
    context_items = [
        {
            "id": a["id"],
            "kind": a["kind"],
            "title": a.get("title", ""),
            "content": a.get("content", ""),
            "domains": a.get("domains", []),
            "confidence": a.get("confidence", 0.8),
            "occurred_at": a.get("occurred_at", ""),
            "protected": _is_protected_profile_rule(a),
        }
        for a in existing_atoms
    ]
    payload = {
        "event": {
            "id": ev["id"],
            "source_id": ev.get("source_id", ""),
            "source_type": ev.get("source_type", ""),
            "title": ev.get("title", ""),
            "content_text": ev.get("content_text", ""),
            "participants": ev.get("participants", []),
            "occurred_at": ev.get("occurred_at", ""),
            "sensitivity_tier": ev.get("sensitivity_tier", "personal"),
            "metadata": ev.get("metadata_json", {}),
        },
        "existing_active_atoms": context_items,
    }
    return json.dumps(payload, ensure_ascii=False, indent=2)


def _parse_optional_int(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def _find_verified_entity(
    store: MemoryCoreStore, name: str, source_type: str, proposed_type: str
) -> dict[str, Any] | None:
    alias = name.rstrip(":： ").casefold()
    if not alias:
        return None
    for node in store.get_kg_nodes(query=alias):
        attrs = node.get("attributes_json") or {}
        if node["node_type"] == "self" and attrs.get("verified_owner_name"):
            names = [node["canonical_name"], attrs["verified_owner_name"]]
            if source_type == "wechat_work":
                names.extend(attrs.get("verified_work_wechat_aliases") or [])
        elif node["node_type"] == "asset" and attrs.get("verified_security_code"):
            if proposed_type == "org" and alias == str(attrs.get("issuer") or "").casefold():
                continue
            names = [node["canonical_name"], attrs["verified_security_code"], *node["aliases"]]
        else:
            continue
        if alias in {str(n).rstrip(":： ").casefold() for n in names}:
            return node
    return None


def _wechat_person_evidence(raw_node: dict[str, Any], name: str, event: dict[str, Any]) -> bool:
    lowered = name.casefold()
    if name.isdecimal() or lowered.startswith(("gh_", "wxid_", "http://", "https://")) or lowered.endswith("@chatroom"):
        return False
    evidence = raw_node.get("person_evidence")
    if not isinstance(evidence, dict) or evidence.get("kind") != "explicit_human_role":
        return False
    quote = evidence.get("quote")
    return (
        isinstance(quote, str)
        and name in quote
        and len(quote.strip()) > len(name)
        and quote in str(event.get("content_text") or "")
    )


def _extract_single_event(
    store: MemoryCoreStore,
    llm: LlmGatewayClient,
    ev: dict[str, Any],
) -> None:
    ev_tier = str(ev["sensitivity_tier"])
    hint_domains = _extract_hint_domains(ev)

    # Conflict context strictly restricted to tiers <= ev_tier (no upward tier leak!)
    existing_atoms = store.query_memory_atoms(
        allowed_tiers=tiers_up_to(ev_tier),
        domains=hint_domains or None,
        kinds=["decision", "preference", "commitment", "profile_rule"],
        states=["active"],
        limit=30,
    )

    user_prompt = _build_extract_user_prompt(ev, existing_atoms)
    result = llm.chat_json(
        _EXTRACT_SYSTEM_PROMPT,
        user_prompt,
        tier=ev_tier,
        purpose="extract",
    )

    # 1. Upsert KG nodes
    node_id_by_name: dict[str, int] = {}
    node_id_by_typed_name: dict[tuple[str, str], int] = {}
    source_type = str(ev.get("source_type") or "")
    source = store.get_source(ev["source_id"]) if source_type.startswith("wechat_") and ev.get("source_id") else None
    account_role = ((source or {}).get("config_json") or {}).get("wechat_account_role")
    identity_source = {"work": "wechat_work", "personal": "wechat_personal"}.get(account_role, source_type)
    raw_nodes = result.get("nodes") or []
    if isinstance(raw_nodes, list):
        for raw_node in raw_nodes:
            if not isinstance(raw_node, dict):
                continue
            canonical_name = str(raw_node.get("canonical_name") or raw_node.get("name") or "").strip()
            if not canonical_name:
                continue
            raw_type = str(raw_node.get("node_type") or "topic").strip()
            node_type = raw_type if raw_type in VALID_NODE_TYPES else "topic"
            verified = _find_verified_entity(store, canonical_name, identity_source, node_type)
            if verified is not None:
                # Identity lookup stays local. A lower-tier event cannot link to a higher-tier node.
                if tier_rank(verified["sensitivity_tier"]) <= tier_rank(ev_tier):
                    nid = int(verified["id"])
                    node_id_by_name[canonical_name] = nid
                    node_id_by_name[verified["canonical_name"]] = nid
                    node_id_by_typed_name[(node_type, canonical_name)] = nid
                continue
            if node_type == "person" and source_type.startswith("wechat_"):
                if not _wechat_person_evidence(raw_node, canonical_name, ev):
                    continue
            node_tier = _clamp_tier_at_least(raw_node.get("sensitivity_tier"), ev_tier)
            aliases = [
                str(a).strip()
                for a in (raw_node.get("aliases") or [])
                if str(a).strip()
            ]
            attrs = raw_node.get("attributes_json")
            nid = store.upsert_kg_node(
                {
                    "node_type": node_type,
                    "canonical_name": canonical_name,
                    "aliases": aliases,
                    "summary": str(raw_node.get("summary") or ""),
                    "tier_summaries": (
                        raw_node.get("tier_summaries")
                        if isinstance(raw_node.get("tier_summaries"), dict)
                        else {}
                    ),
                    "attributes_json": (
                        {key: value for key, value in attrs.items() if not key.startswith("verified_")}
                        if isinstance(attrs, dict)
                        else {}
                    ),
                    "sensitivity_tier": node_tier,
                }
            )
            node_id_by_typed_name[(node_type, canonical_name)] = nid
            node_id_by_name[canonical_name] = nid
            for alias in aliases:
                node_id_by_name.setdefault(alias, nid)

    # 2. Upsert/evolve memory atoms
    created_atom_ids: list[int] = []
    raw_atoms = result.get("atoms") or []
    if isinstance(raw_atoms, list):
        for raw_atom in raw_atoms:
            if not isinstance(raw_atom, dict):
                continue
            content = str(raw_atom.get("content") or "").strip()
            if not content:
                continue
            raw_kind = str(raw_atom.get("kind") or "fact").strip()
            kind = raw_kind if raw_kind in VALID_KINDS else "fact"
            atom_tier = _clamp_tier_at_least(raw_atom.get("sensitivity_tier"), ev_tier)

            try:
                confidence = float(raw_atom.get("confidence", 0.8))
            except (TypeError, ValueError):
                confidence = 0.8
            # Chat extraction must not mint authoritative confidence>=1.0 profile_rules
            if kind == "profile_rule" and confidence >= 1.0:
                confidence = 0.9

            try:
                importance = float(raw_atom.get("importance", 1.0))
            except (TypeError, ValueError):
                importance = 1.0

            domains: list[str] = []
            for d in raw_atom.get("domains") or hint_domains:
                ds = str(d).strip()
                if ds and ds not in domains:
                    domains.append(ds)

            entity_ids: list[int] = []
            for eid in raw_atom.get("entity_ids") or []:
                parsed_eid = _parse_optional_int(eid)
                if parsed_eid is not None and parsed_eid not in entity_ids:
                    entity_ids.append(parsed_eid)
            for ename in raw_atom.get("entity_names") or []:
                resolved = node_id_by_name.get(str(ename).strip())
                if resolved is not None and resolved not in entity_ids:
                    entity_ids.append(resolved)
            # Fallback: auto-link nodes extracted from this event when mentioned in title/content
            if not entity_ids and node_id_by_name:
                haystack = f"{raw_atom.get('title') or ''} {content}".lower()
                for nname, nid in node_id_by_name.items():
                    if len(nname) >= 2 and nname != "我" and nname.lower() in haystack:
                        if nid not in entity_ids:
                            entity_ids.append(nid)

            supersedes_id = _parse_optional_int(raw_atom.get("supersedes_atom_id"))
            new_state_for_old = str(raw_atom.get("new_state_for_old") or "superseded").strip()
            if new_state_for_old not in VALID_STATES:
                new_state_for_old = "superseded"

            atom_payload: dict[str, Any] = {
                "atom_key": raw_atom.get("atom_key"),
                "title": str(raw_atom.get("title") or "").strip(),
                "content": content,
                "kind": kind,
                "state": "active",
                "domains": domains,
                "entity_ids": entity_ids,
                "sensitivity_tier": atom_tier,
                "confidence": confidence,
                "importance": importance,
                "occurred_at": str(raw_atom.get("occurred_at") or ev.get("occurred_at") or _utc_now_iso()),
                "valid_until": raw_atom.get("valid_until"),
                "source_event_ids": [int(ev["id"])],
                "metadata_json": (
                    raw_atom.get("metadata_json")
                    if isinstance(raw_atom.get("metadata_json"), dict)
                    else {}
                ),
            }
            atom_id = evolve_or_insert_atom(
                store,
                atom_payload,
                supersedes_atom_id=supersedes_id,
                new_state_for_old=new_state_for_old,
            )
            created_atom_ids.append(atom_id)

    # 3. Upsert KG edges
    raw_edges = result.get("edges") or []
    if isinstance(raw_edges, list):
        default_atom_id = created_atom_ids[0] if created_atom_ids else None
        for raw_edge in raw_edges:
            if not isinstance(raw_edge, dict):
                continue
            src_id = _parse_optional_int(raw_edge.get("src_node_id"))
            if src_id is None:
                src_name = str(
                    raw_edge.get("src_name")
                    or raw_edge.get("src")
                    or raw_edge.get("source")
                    or ""
                ).strip()
                src_type = str(raw_edge.get("src_type") or "").strip()
                if src_type and (src_type, src_name) in node_id_by_typed_name:
                    src_id = node_id_by_typed_name[(src_type, src_name)]
                else:
                    src_id = node_id_by_name.get(src_name)

            dst_id = _parse_optional_int(raw_edge.get("dst_node_id"))
            if dst_id is None:
                dst_name = str(
                    raw_edge.get("dst_name")
                    or raw_edge.get("dst")
                    or raw_edge.get("target")
                    or ""
                ).strip()
                dst_type = str(raw_edge.get("dst_type") or "").strip()
                if dst_type and (dst_type, dst_name) in node_id_by_typed_name:
                    dst_id = node_id_by_typed_name[(dst_type, dst_name)]
                else:
                    dst_id = node_id_by_name.get(dst_name)

            relation_type = str(
                raw_edge.get("relation_type") or raw_edge.get("relation") or ""
            ).strip()
            if src_id is None or dst_id is None or src_id == dst_id or not relation_type:
                continue

            edge_tier = _clamp_tier_at_least(raw_edge.get("sensitivity_tier"), ev_tier)
            try:
                weight = float(raw_edge.get("weight", 1.0))
            except (TypeError, ValueError):
                weight = 1.0

            store.upsert_kg_edge(
                {
                    "src_node_id": src_id,
                    "dst_node_id": dst_id,
                    "relation_type": relation_type,
                    "description": str(raw_edge.get("description") or ""),
                    "weight": weight,
                    "sensitivity_tier": edge_tier,
                    "source_atom_id": _parse_optional_int(raw_edge.get("source_atom_id")) or default_atom_id,
                    "metadata_json": (
                        raw_edge.get("metadata_json")
                        if isinstance(raw_edge.get("metadata_json"), dict)
                        else {}
                    ),
                }
            )


def extract_pending_events(
    store: MemoryCoreStore,
    llm: LlmGatewayClient,
    limit: int = 20,
) -> dict[str, int]:
    """Extract pending raw_events via LLM; park vault events as deferred_vault under direct mode."""
    events = store.list_raw_events(extract_status="pending", limit=limit)
    counts = {"processed": 0, "extracted": 0, "deferred_vault": 0, "failed": 0}

    for ev in events:
        counts["processed"] += 1
        ev_id = int(ev["id"])
        ev_tier = str(ev["sensitivity_tier"])

        if ev_tier == "vault" and llm.config.llm_gateway_mode != "redacting":
            store.update_raw_event_status(
                ev_id,
                "deferred_vault",
                error="vault extraction deferred while llm_gateway_mode != 'redacting'",
            )
            counts["deferred_vault"] += 1
            continue

        try:
            _extract_single_event(store, llm, ev)
            store.update_raw_event_status(ev_id, "done", error="")
            counts["extracted"] += 1
        except Exception as exc:
            store.update_raw_event_status(
                ev_id,
                "failed",
                error=f"{type(exc).__name__}: {exc}"[:500],
            )
            counts["failed"] += 1

    return counts


def replay_deferred_vault_events(
    store: MemoryCoreStore,
    llm: LlmGatewayClient,
    limit: int = 20,
) -> dict[str, int]:
    """Replay previously deferred_vault raw_events once a redacting gateway is active."""
    if llm.config.llm_gateway_mode != "redacting":
        raise VaultCloudBlockedError(
            "Cannot replay deferred_vault events while llm_gateway_mode != 'redacting'"
        )

    events = store.list_raw_events(extract_status="deferred_vault", limit=limit)
    counts = {"processed": 0, "extracted": 0, "deferred_vault": 0, "failed": 0}

    for ev in events:
        counts["processed"] += 1
        ev_id = int(ev["id"])
        try:
            _extract_single_event(store, llm, ev)
            store.update_raw_event_status(ev_id, "done", error="")
            counts["extracted"] += 1
        except Exception as exc:
            store.update_raw_event_status(
                ev_id,
                "failed",
                error=f"{type(exc).__name__}: {exc}"[:500],
            )
            counts["failed"] += 1

    return counts


def compile_finance_monthly_dossier(
    store: MemoryCoreStore,
    period_label: str,
) -> dict[str, Any]:
    """Compile a monthly finance dossier 100% locally via SQL (0 LLM calls, per-currency integer fen)."""
    date_from, date_to = _month_date_bounds(period_label)

    in_totals = store.aggregate_transactions(
        date_from=date_from,
        date_to=date_to,
        direction="in",
        group_by="none",
        include_excluded=False,
    )
    out_totals = store.aggregate_transactions(
        date_from=date_from,
        date_to=date_to,
        direction="out",
        group_by="none",
        include_excluded=False,
    )
    in_by_cat = store.aggregate_transactions(
        date_from=date_from,
        date_to=date_to,
        direction="in",
        group_by="category_l1",
        include_excluded=False,
    )
    out_by_cat = store.aggregate_transactions(
        date_from=date_from,
        date_to=date_to,
        direction="out",
        group_by="category_l1",
        include_excluded=False,
    )
    out_txs = store.list_transactions(
        date_from=date_from,
        date_to=date_to,
        direction="out",
        include_excluded=False,
        limit=500,
    )

    currencies_set: set[str] = set()
    in_total_map: dict[str, dict[str, int]] = {}
    for row in in_totals:
        ccy = str(row["currency"]).upper()
        currencies_set.add(ccy)
        in_total_map[ccy] = {
            "total_cents": int(row["total_cents"]),
            "tx_count": int(row["tx_count"]),
        }

    out_total_map: dict[str, dict[str, int]] = {}
    for row in out_totals:
        ccy = str(row["currency"]).upper()
        currencies_set.add(ccy)
        out_total_map[ccy] = {
            "total_cents": int(row["total_cents"]),
            "tx_count": int(row["tx_count"]),
        }

    in_cat_map: dict[str, list[dict[str, Any]]] = {}
    for row in in_by_cat:
        ccy = str(row["currency"]).upper()
        currencies_set.add(ccy)
        cents = int(row["total_cents"])
        in_cat_map.setdefault(ccy, []).append(
            {
                "category_l1": str(row["group_key"] or "未分类"),
                "tx_count": int(row["tx_count"]),
                "total_cents": cents,
                "total_display": _format_cents(cents, ccy),
            }
        )

    out_cat_map: dict[str, list[dict[str, Any]]] = {}
    for row in out_by_cat:
        ccy = str(row["currency"]).upper()
        currencies_set.add(ccy)
        cents = int(row["total_cents"])
        out_cat_map.setdefault(ccy, []).append(
            {
                "category_l1": str(row["group_key"] or "未分类"),
                "tx_count": int(row["tx_count"]),
                "total_cents": cents,
                "total_display": _format_cents(cents, ccy),
            }
        )

    # Top 10 expenses per currency (strictly sanitized — no account numbers or raw payloads)
    out_txs_by_ccy: dict[str, list[dict[str, Any]]] = {}
    for tx in out_txs:
        ccy = str(tx.get("currency") or "CNY").upper()
        currencies_set.add(ccy)
        out_txs_by_ccy.setdefault(ccy, []).append(tx)

    top_expenses_by_ccy: dict[str, list[dict[str, Any]]] = {}
    for ccy, txs in out_txs_by_ccy.items():
        txs_sorted = sorted(
            txs,
            key=lambda t: (-int(t["amount_cents"]), str(t.get("occurred_at") or ""), int(t["id"])),
        )[:10]
        sanitized: list[dict[str, Any]] = []
        for t in txs_sorted:
            amt = int(t["amount_cents"])
            sanitized.append(
                {
                    "occurred_at": str(t.get("occurred_at") or ""),
                    "counterparty": _redact_account_numbers(str(t.get("counterparty") or "")),
                    "category_l1": str(t.get("category_l1") or "未分类"),
                    "provider": str(t.get("provider") or ""),
                    "currency": ccy,
                    "amount_cents": amt,
                    "amount_display": _format_cents(amt, ccy),
                    "memo": _redact_account_numbers(str(t.get("memo") or ""))[:120],
                }
            )
        top_expenses_by_ccy[ccy] = sanitized

    sorted_currencies = sorted(currencies_set)
    currencies_struct: dict[str, dict[str, Any]] = {}
    md_lines: list[str] = [
        f"# 财务月报 {period_label}",
        "",
        f"- 统计周期：`{date_from}` 至 `{date_to}`（含首尾日，已剔除对账重复及内部流转）",
        "- 口径说明：按币种独立汇总（严禁跨币种相加），所有金额来自本地 SQL 整数分汇总，不含银行卡号/账号。",
        "",
    ]

    atom_summary_parts: list[str] = [f"{period_label} 财务月度汇总（按币种分列，不含账号）："]

    if not sorted_currencies:
        md_lines.append("_本月无计入统计的收支交易。_")
        atom_summary_parts.append("本月无计入统计的收支交易。")
    else:
        for ccy in sorted_currencies:
            inc_info = in_total_map.get(ccy, {"total_cents": 0, "tx_count": 0})
            exp_info = out_total_map.get(ccy, {"total_cents": 0, "tx_count": 0})
            inc_cents = int(inc_info["total_cents"])
            exp_cents = int(exp_info["total_cents"])
            net_cents = inc_cents - exp_cents
            inc_disp = _format_cents(inc_cents, ccy)
            exp_disp = _format_cents(exp_cents, ccy)
            net_disp = _format_cents(net_cents, ccy)
            exp_cats = out_cat_map.get(ccy, [])
            inc_cats = in_cat_map.get(ccy, [])
            top_exp = top_expenses_by_ccy.get(ccy, [])

            currencies_struct[ccy] = {
                "currency": ccy,
                "income_cents": inc_cents,
                "income_display": inc_disp,
                "income_tx_count": int(inc_info["tx_count"]),
                "expense_cents": exp_cents,
                "expense_display": exp_disp,
                "expense_tx_count": int(exp_info["tx_count"]),
                "net_cents": net_cents,
                "net_display": net_disp,
                "expense_by_category": exp_cats,
                "income_by_category": inc_cats,
                "top_expenses": top_exp,
            }

            md_lines.extend(
                [
                    f"## 币种：{ccy}",
                    "",
                    f"- 总收入：{inc_disp}（{inc_info['tx_count']} 笔）",
                    f"- 总支出：{exp_disp}（{exp_info['tx_count']} 笔）",
                    f"- 净结余：{net_disp}",
                    "",
                ]
            )

            if exp_cats:
                md_lines.append(f"### {ccy} 支出分类")
                md_lines.append("")
                for c in exp_cats:
                    md_lines.append(
                        f"- {c['category_l1']}：{c['total_display']}（{c['tx_count']} 笔）"
                    )
                md_lines.append("")

            if inc_cats:
                md_lines.append(f"### {ccy} 收入分类")
                md_lines.append("")
                for c in inc_cats:
                    md_lines.append(
                        f"- {c['category_l1']}：{c['total_display']}（{c['tx_count']} 笔）"
                    )
                md_lines.append("")

            if top_exp:
                md_lines.append(f"### {ccy} Top {len(top_exp)} 支出明细")
                md_lines.append("")
                for idx, item in enumerate(top_exp, start=1):
                    cp = item["counterparty"] or "未知商户"
                    date_short = item["occurred_at"][:10]
                    md_lines.append(
                        f"{idx}. {date_short} · {cp} · {item['category_l1']} · {item['amount_display']}"
                    )
                md_lines.append("")

            top_cat_summary = "、".join(
                f"{c['category_l1']} {c['total_display']}" for c in exp_cats[:3]
            )
            cat_clause = f"；主要支出分类：{top_cat_summary}" if top_cat_summary else ""
            atom_summary_parts.append(
                f"[{ccy}] 收入 {inc_disp}，支出 {exp_disp}，净结余 {net_disp}{cat_clause}。"
            )

    summary_md = _redact_account_numbers("\n".join(md_lines).strip() + "\n")
    atom_content = _redact_account_numbers(" ".join(atom_summary_parts))

    structured_json: dict[str, Any] = {
        "period": period_label,
        "date_from": date_from,
        "date_to": date_to,
        "compiler": "local_sql",
        "currencies": currencies_struct,
    }

    dossier_key = f"finance:{period_label}"
    summary_atom_id = store.upsert_memory_atom(
        {
            "atom_key": f"finance_summary:{period_label}",
            "title": f"{period_label} 财务月度汇总",
            "content": atom_content,
            "kind": "financial_summary",
            "state": "active",
            "domains": ["finance_invest"],
            "entity_ids": [],
            "sensitivity_tier": "vault",
            "confidence": 1.0,
            "importance": 1.5,
            "occurred_at": f"{date_to}T23:59:59+08:00",
            "metadata_json": {
                "period": period_label,
                "dossier_key": dossier_key,
                "currencies": sorted_currencies,
            },
        }
    )

    # Ensure metadata columns (dossier_type, title, domain_code, period_label) are populated
    store.mark_dossier_dirty(
        dossier_key=dossier_key,
        max_tier="vault",
        dossier_type="finance_monthly",
        title=f"财务月报 {period_label}",
        domain_code="finance_invest",
        period_label=period_label,
    )

    return store.save_compiled_dossier(
        dossier_key=dossier_key,
        max_tier="vault",
        summary_md=summary_md,
        structured_json=structured_json,
        source_atom_ids=[summary_atom_id],
    )


def _fetch_atoms_for_dossier(
    store: MemoryCoreStore,
    dossier: dict[str, Any],
) -> list[dict[str, Any]]:
    """Fetch ONLY active atoms within tiers_up_to(dossier['max_tier']) matching the dossier scope."""
    max_tier = str(dossier["max_tier"])
    allowed_tiers = tiers_up_to(max_tier)
    dossier_key = str(dossier["dossier_key"])
    dossier_type = str(dossier.get("dossier_type") or "")

    if dossier_type == "self_profile" or dossier_key == "self:core":
        atoms = store.query_memory_atoms(
            allowed_tiers=allowed_tiers,
            states=["active"],
            limit=100,
        )
    elif dossier_type == "domain" or dossier_key.startswith("domain:"):
        domain_code = str(dossier.get("domain_code") or "").strip() or dossier_key.removeprefix("domain:")
        atoms = store.query_memory_atoms(
            allowed_tiers=allowed_tiers,
            domains=[domain_code] if domain_code else None,
            states=["active"],
            limit=100,
        )
    elif dossier_type == "entity" or dossier_key.startswith("entity:"):
        entity_id = dossier.get("entity_id")
        if entity_id is None and dossier_key.startswith("entity:"):
            parts = dossier_key.split(":")
            entity_id = _parse_optional_int(parts[-1]) if parts else None
        if entity_id is None:
            atoms = []
        else:
            atoms = store.query_memory_atoms(
                allowed_tiers=allowed_tiers,
                entity_ids=[int(entity_id)],
                states=["active"],
                limit=100,
            )
    elif dossier_type == "period" or dossier_key.startswith("period:"):
        period_label = str(dossier.get("period_label") or "").strip() or dossier_key.removeprefix("period:")
        date_from, date_to = _month_date_bounds(period_label)
        atoms = store.query_memory_atoms(
            allowed_tiers=allowed_tiers,
            states=["active"],
            time_from=date_from,
            time_to=date_to,
            limit=100,
        )
    else:
        atoms = store.query_memory_atoms(
            allowed_tiers=allowed_tiers,
            states=["active"],
            limit=100,
        )

    # Hard defense-in-depth tier wall: NEVER let higher-tier atoms pass into the compile prompt
    max_rank = tier_rank(max_tier)
    return [a for a in atoms if tier_rank(str(a["sensitivity_tier"])) <= max_rank]


def _compile_dossier_deterministic(
    dossier: dict[str, Any],
    atoms: list[dict[str, Any]],
) -> tuple[str, dict[str, Any]]:
    title = str(dossier.get("title") or dossier["dossier_key"])
    max_tier = str(dossier["max_tier"])
    lines: list[str] = [
        f"# {title}",
        "",
        f"- Dossier Key: `{dossier['dossier_key']}`",
        f"- Max Tier: `{max_tier}`",
        f"- Active Atoms: {len(atoms)}",
        "",
    ]

    by_kind: dict[str, list[dict[str, Any]]] = {}
    for a in atoms:
        by_kind.setdefault(str(a["kind"]), []).append(a)

    structured_by_kind: dict[str, list[dict[str, Any]]] = {}
    if not atoms:
        lines.append("_暂无有效记忆原子。_")
    else:
        for kind in _KIND_DISPLAY_ORDER:
            items = by_kind.get(kind)
            if not items:
                continue
            lines.append(f"## {_KIND_HEADINGS.get(kind, kind)}")
            lines.append("")
            structured_by_kind[kind] = []
            for a in items:
                a_title = str(a.get("title") or "").strip()
                a_content = str(a.get("content") or "").strip()
                date_str = str(a.get("occurred_at") or "")[:10]
                prefix = f"**{a_title}**：" if a_title else ""
                date_suffix = f" ({date_str})" if date_str else ""
                lines.append(f"- {prefix}{a_content}{date_suffix}")
                structured_by_kind[kind].append(
                    {
                        "id": int(a["id"]),
                        "title": a_title,
                        "content": a_content,
                        "occurred_at": str(a.get("occurred_at") or ""),
                        "sensitivity_tier": str(a["sensitivity_tier"]),
                    }
                )
            lines.append("")

    summary_md = "\n".join(lines).strip() + "\n"
    structured_json: dict[str, Any] = {
        "dossier_key": dossier["dossier_key"],
        "max_tier": max_tier,
        "dossier_type": dossier.get("dossier_type", ""),
        "atom_count": len(atoms),
        "compiler": "deterministic_local",
        "by_kind": structured_by_kind,
    }
    return summary_md, structured_json


def _build_compile_user_prompt(
    store: MemoryCoreStore,
    dossier: dict[str, Any],
    atoms: list[dict[str, Any]],
) -> str:
    max_tier = str(dossier["max_tier"])
    allowed_tiers = tiers_up_to(max_tier)
    payload: dict[str, Any] = {
        "dossier": {
            "dossier_key": dossier["dossier_key"],
            "dossier_type": dossier.get("dossier_type", ""),
            "title": dossier.get("title", ""),
            "max_tier": max_tier,
            "allowed_tiers": allowed_tiers,
            "domain_code": dossier.get("domain_code", ""),
            "period_label": dossier.get("period_label", ""),
        },
        "atoms": [
            {
                "id": int(a["id"]),
                "kind": a["kind"],
                "title": a.get("title", ""),
                "content": a.get("content", ""),
                "domains": a.get("domains", []),
                "sensitivity_tier": a["sensitivity_tier"],
                "confidence": a.get("confidence", 0.8),
                "importance": a.get("importance", 1.0),
                "occurred_at": a.get("occurred_at", ""),
                "entity_ids": a.get("entity_ids") or [],
            }
            for a in atoms
        ],
    }

    entity_ids = sorted({int(eid) for a in atoms for eid in (a.get("entity_ids") or [])})
    payload["entities"] = [
        {"id": node["id"], "name": node["canonical_name"], "type": node["node_type"]}
        for node in store.get_kg_nodes(ids=entity_ids, allowed_tiers=allowed_tiers, limit=len(entity_ids))
    ]

    if dossier.get("entity_id") is not None:
        nodes = store.get_kg_nodes(
            ids=[int(dossier["entity_id"])],
            allowed_tiers=allowed_tiers,
            limit=1,
        )
        if nodes:
            node = nodes[0]
            payload["entity"] = {
                "id": int(node["id"]),
                "node_type": node["node_type"],
                "canonical_name": node["canonical_name"],
                "aliases": node.get("aliases", []),
                "summary": node.get("summary", ""),
                "tier_summaries": node.get("tier_summaries", {}),
            }

    return json.dumps(payload, ensure_ascii=False, indent=2)


def compile_dirty_dossiers(
    store: MemoryCoreStore,
    llm: LlmGatewayClient | None = None,
    limit: int = 30,
) -> dict[str, int]:
    """Compile dirty per-tier dossiers; finance runs locally, vault non-finance skipped under direct mode."""
    dirty_list = store.list_dirty_dossiers(limit=limit)
    counts = {"compiled": 0, "skipped_vault_direct": 0, "failed": 0}

    for dossier in dirty_list:
        dossier_key = str(dossier["dossier_key"])
        max_tier = str(dossier["max_tier"])
        dossier_type = str(dossier.get("dossier_type") or "")

        try:
            if dossier_type == "finance_monthly" or dossier_key.startswith("finance:"):
                period_label = (
                    str(dossier.get("period_label") or "").strip()
                    or dossier_key.removeprefix("finance:")
                )
                compile_finance_monthly_dossier(store, period_label)
                counts["compiled"] += 1
                continue

            if max_tier == "vault" and (
                llm is None or llm.config.llm_gateway_mode != "redacting"
            ):
                counts["skipped_vault_direct"] += 1
                continue

            atoms = _fetch_atoms_for_dossier(store, dossier)
            source_atom_ids = [int(a["id"]) for a in atoms]

            if llm is not None:
                user_prompt = _build_compile_user_prompt(store, dossier, atoms)
                resp = llm.chat_json(
                    _COMPILE_SYSTEM_PROMPT,
                    user_prompt,
                    tier=max_tier,
                    purpose="compile",
                )
                summary_md = str(resp.get("summary_md") or "").strip()
                structured_json = (
                    resp.get("structured_json")
                    if isinstance(resp.get("structured_json"), dict)
                    else {}
                )
                if not summary_md:
                    summary_md, fallback_struct = _compile_dossier_deterministic(dossier, atoms)
                    if not structured_json:
                        structured_json = fallback_struct
            else:
                summary_md, structured_json = _compile_dossier_deterministic(dossier, atoms)

            store.save_compiled_dossier(
                dossier_key=dossier_key,
                max_tier=max_tier,
                summary_md=summary_md,
                structured_json=structured_json,
                source_atom_ids=source_atom_ids,
            )
            counts["compiled"] += 1
        except Exception:
            counts["failed"] += 1

    return counts


def export_dossiers_markdown(
    store: MemoryCoreStore,
    output_dir: Path,
    allowed_tiers: list[str] | None = None,
) -> dict[str, Any]:
    """One-way read-only export of compiled dossiers to output_dir/<max_tier>/<safe_dossier_key>.md."""
    base_dir = Path(output_dir)
    dossiers = store.list_all_dossiers(allowed_tiers=allowed_tiers)
    exported_files: list[str] = []

    for d in dossiers:
        # Skip uncompiled dirty stubs
        if int(d.get("version") or 0) <= 0 and not str(d.get("summary_md") or "").strip():
            continue

        max_tier = str(d["max_tier"])
        tier_rank(max_tier)
        safe_key = _safe_dossier_filename(str(d["dossier_key"]))
        tier_dir = base_dir / max_tier
        tier_dir.mkdir(parents=True, exist_ok=True)
        out_path = tier_dir / f"{safe_key}.md"

        frontmatter: dict[str, Any] = {
            "dossier_key": d["dossier_key"],
            "max_tier": max_tier,
            "dossier_type": d.get("dossier_type", ""),
            "title": d.get("title", ""),
            "domain_code": d.get("domain_code", ""),
            "entity_id": d.get("entity_id"),
            "period_label": d.get("period_label", ""),
            "version": int(d.get("version") or 0),
            "is_dirty": bool(d.get("is_dirty", False)),
            "compiled_at": d.get("compiled_at"),
            "source_atom_ids": [int(x) for x in (d.get("source_atom_ids") or [])],
        }
        fm_yaml = yaml.safe_dump(
            frontmatter,
            allow_unicode=True,
            sort_keys=False,
        ).strip()
        body = str(d.get("summary_md") or "").strip()
        full_md = f"---\n{fm_yaml}\n---\n\n{body}\n" if body else f"---\n{fm_yaml}\n---\n"
        out_path.write_text(full_md, encoding="utf-8")
        exported_files.append(str(out_path))

    return {"exported": len(exported_files), "files": exported_files}
