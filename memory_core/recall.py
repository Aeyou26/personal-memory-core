from __future__ import annotations

import json
from typing import Any

from memory_core.config import VALID_TIERS, tier_rank
from memory_core.llm_client import LlmGatewayClient
from memory_core.store import MemoryCoreStore

_RECALL_QA_SYSTEM_PROMPT = (
    "You are a grounded personal memory assistant. "
    "Answer the user's question using ONLY the provided recalled dossiers, atoms, graph facts, and raw evidence. "
    "Prioritize active 'profile_rule' atoms and recent active decisions over older facts. "
    "If the context is insufficient, say so clearly instead of guessing. "
    "Return ONLY a JSON object with keys 'answer' (string) and 'citations' (list of atom_key/dossier_key strings)."
)


class PermissionDeniedError(PermissionError):
    """Raised when a caller profile attempts an unauthorized tier, domain, or financial SQL operation."""


def _normalize_allowed_tiers(profile: dict[str, Any]) -> list[str]:
    raw = profile.get("allowed_tiers")
    if not raw:
        return []
    out: list[str] = []
    for t in raw:
        ts = str(t).strip()
        if ts in VALID_TIERS and ts not in out:
            out.append(ts)
    out.sort(key=tier_rank)
    return out


def _resolve_effective_domains(
    profile: dict[str, Any],
    requested_domains: list[str] | None,
) -> tuple[list[str] | None, bool]:
    """Return (effective_domains, blocked_by_empty_intersection)."""
    profile_domains = [str(d).strip() for d in (profile.get("allowed_domains") or []) if str(d).strip()]
    req_domains = (
        [str(d).strip() for d in requested_domains if str(d).strip()]
        if requested_domains is not None
        else None
    )

    if profile_domains:
        if req_domains is not None and len(req_domains) > 0:
            allowed_set = set(profile_domains)
            inter = [d for d in req_domains if d in allowed_set]
            if not inter:
                return [], True
            return inter, False
        return profile_domains, False

    if req_domains is not None and len(req_domains) > 0:
        return req_domains, False
    return None, False


def _is_compiled_dossier(d: dict[str, Any] | None) -> bool:
    if not d:
        return False
    return int(d.get("version") or 0) > 0 or bool(str(d.get("summary_md") or "").strip())


def memory_recall(
    store: MemoryCoreStore,
    profile: dict[str, Any],
    *,
    query: str = "",
    domains: list[str] | None = None,
    entity_ids: list[int] | None = None,
    kinds: list[str] | None = None,
    time_from: str | None = None,
    time_to: str | None = None,
    include_history: bool = False,
    limit: int = 20,
    dossier_limit: int = 5,
    evidence_limit: int = 15,
) -> dict[str, Any]:
    """100% local, deterministic, tier-enforced L3 recall (~10ms, zero LLM calls)."""
    allowed_tiers = _normalize_allowed_tiers(profile)
    effective_domains, domain_blocked = _resolve_effective_domains(profile, domains)
    applied_scope: dict[str, Any] = {
        "profile_id": str(profile.get("profile_id") or ""),
        "allowed_tiers": allowed_tiers,
        "effective_domains": effective_domains,
        "include_history": bool(include_history),
    }

    if not allowed_tiers or domain_blocked:
        return {
            "dossiers": [],
            "atoms": [],
            "kg_nodes": [],
            "kg_edges": [],
            "raw_evidence": [],
            "applied_scope": applied_scope,
        }

    # 1. L2 Dossier First (compiled projections strictly <= allowed_tiers)
    raw_dossiers = store.search_dossiers(
        allowed_tiers=allowed_tiers,
        domains=effective_domains,
        query=query,
        limit=max(1, int(dossier_limit)) * 2,
    )
    allowed_tier_set = set(allowed_tiers)
    dossiers = [
        d
        for d in raw_dossiers
        if _is_compiled_dossier(d) and str(d.get("max_tier") or "") in allowed_tier_set
    ][: max(1, int(dossier_limit))]

    # 2. L1 Atoms (6-dimensional filtering; active only by default, profile_rule prioritized)
    states = None if include_history else ["active"]
    atoms = store.query_memory_atoms(
        allowed_tiers=allowed_tiers,
        domains=effective_domains,
        entity_ids=entity_ids,
        kinds=kinds,
        states=states,
        time_from=time_from,
        time_to=time_to,
        query=query,
        limit=max(1, int(limit)),
    )
    # Defense-in-depth tier filter
    atoms = [a for a in atoms if str(a.get("sensitivity_tier") or "") in allowed_tier_set]

    # 3. Authorized KG Drill-Down (ONLY entities referenced by returned authorized atoms)
    ref_entity_ids: list[int] = []
    seen_eids: set[int] = set()
    for a in atoms:
        for eid in a.get("entity_ids") or []:
            ieid = int(eid)
            if ieid not in seen_eids:
                seen_eids.add(ieid)
                ref_entity_ids.append(ieid)

    kg_nodes: list[dict[str, Any]] = []
    kg_edges: list[dict[str, Any]] = []
    if ref_entity_ids:
        kg_nodes = store.get_kg_nodes(
            ids=ref_entity_ids,
            allowed_tiers=allowed_tiers,
            limit=max(20, len(ref_entity_ids)),
        )
        auth_node_ids = [int(n["id"]) for n in kg_nodes]
        if auth_node_ids:
            candidate_edges = store.get_kg_edges_for_nodes(
                node_ids=auth_node_ids,
                allowed_tiers=allowed_tiers,
                limit=50,
            )
            # Verify BOTH endpoints of every edge are visible under allowed_tiers
            endpoint_ids: list[int] = []
            endpoint_seen: set[int] = set(auth_node_ids)
            for e in candidate_edges:
                for ep in (int(e["src_node_id"]), int(e["dst_node_id"])):
                    if ep not in endpoint_seen:
                        endpoint_seen.add(ep)
                        endpoint_ids.append(ep)
            visible_node_ids = set(auth_node_ids)
            if endpoint_ids:
                neighbor_nodes = store.get_kg_nodes(
                    ids=endpoint_ids,
                    allowed_tiers=allowed_tiers,
                    limit=len(endpoint_ids) + 10,
                )
                for nn in neighbor_nodes:
                    visible_node_ids.add(int(nn["id"]))
                kg_nodes.extend(neighbor_nodes)
            kg_edges = [
                e
                for e in candidate_edges
                if int(e["src_node_id"]) in visible_node_ids
                and int(e["dst_node_id"]) in visible_node_ids
                and str(e.get("sensitivity_tier") or "") in allowed_tier_set
            ]

    # 4. Authorized L0 Raw Evidence Drill-Down (ONLY events referenced by returned authorized atoms)
    ref_event_ids: list[int] = []
    seen_ev_ids: set[int] = set()
    for a in atoms:
        for ev_id in a.get("source_event_ids") or []:
            iev = int(ev_id)
            if iev not in seen_ev_ids:
                seen_ev_ids.add(iev)
                ref_event_ids.append(iev)

    raw_evidence: list[dict[str, Any]] = []
    if ref_event_ids and evidence_limit > 0:
        cap = max(1, int(evidence_limit))
        raw_evidence = store.list_raw_events(
            ids=ref_event_ids[:cap],
            allowed_tiers=allowed_tiers,
            limit=cap,
        )
        raw_evidence = [e for e in raw_evidence if str(e.get("sensitivity_tier") or "") in allowed_tier_set]

    return {
        "dossiers": dossiers,
        "atoms": atoms,
        "kg_nodes": kg_nodes,
        "kg_edges": kg_edges,
        "raw_evidence": raw_evidence,
        "applied_scope": applied_scope,
    }


def memory_dossier(
    store: MemoryCoreStore,
    profile: dict[str, Any],
    *,
    dossier_key: str = "",
    domain_code: str = "",
    entity_name: str = "",
) -> dict[str, Any] | None:
    """Resolve and fetch the highest-allowed compiled dossier projection."""
    allowed_tiers = _normalize_allowed_tiers(profile)
    if not allowed_tiers:
        raise PermissionDeniedError("Caller profile has no allowed sensitivity tiers")

    profile_domains = [str(d).strip() for d in (profile.get("allowed_domains") or []) if str(d).strip()]
    profile_domain_set = set(profile_domains)

    resolved_key = str(dossier_key or "").strip()
    target_domain = str(domain_code or "").strip()

    if not resolved_key and target_domain:
        resolved_key = f"domain:{target_domain}"
    elif not resolved_key and str(entity_name or "").strip():
        nodes = store.get_kg_nodes(
            query=str(entity_name).strip(),
            allowed_tiers=allowed_tiers,
            limit=10,
        )
        if not nodes:
            return None
        chosen = next(
            (n for n in nodes if str(n.get("canonical_name", "")).strip().lower() == str(entity_name).strip().lower()),
            nodes[0],
        )
        resolved_key = f"entity:{chosen['node_type']}:{int(chosen['id'])}"

    if not resolved_key:
        raise ValueError("Provide dossier_key, domain_code, or entity_name")

    if not target_domain and resolved_key.startswith("domain:"):
        target_domain = resolved_key.removeprefix("domain:").strip()

    if profile_domain_set and target_domain and target_domain not in profile_domain_set:
        raise PermissionDeniedError(
            f"Profile {profile.get('profile_id')!r} is not allowed to access domain {target_domain!r}"
        )

    if resolved_key.startswith("finance:") and (
        not profile.get("allow_financial_sql") or "vault" not in allowed_tiers
    ):
        raise PermissionDeniedError(
            f"Profile {profile.get('profile_id')!r} is not authorized to access financial dossiers"
        )

    dossier = store.get_dossier(resolved_key, allowed_tiers=allowed_tiers)
    if dossier is None or not _is_compiled_dossier(dossier):
        return None

    d_domain = str(dossier.get("domain_code") or "").strip()
    if profile_domain_set and d_domain and d_domain not in profile_domain_set:
        raise PermissionDeniedError(
            f"Profile {profile.get('profile_id')!r} is not allowed to access domain {d_domain!r}"
        )

    return dossier


def memory_finance_query(
    store: MemoryCoreStore,
    profile: dict[str, Any],
    *,
    date_from: str | None = None,
    date_to: str | None = None,
    direction: str | None = None,
    category_l1: str | None = None,
    counterparty: str | None = None,
    currency: str | None = None,
    group_by: str = "category_l1",
    include_excluded: bool = False,
    include_items: bool = True,
    limit: int = 50,
) -> dict[str, Any]:
    """Parameterized local SQL financial query; strictly gated on allow_financial_sql + vault tier."""
    allowed_tiers = _normalize_allowed_tiers(profile)
    if not profile.get("allow_financial_sql") or "vault" not in allowed_tiers:
        raise PermissionDeniedError(
            f"Profile {profile.get('profile_id')!r} is not authorized for financial SQL queries"
        )

    in_rows = store.aggregate_transactions(
        date_from=date_from,
        date_to=date_to,
        direction="in",
        category_l1=category_l1,
        counterparty=counterparty,
        group_by="none",
        include_excluded=include_excluded,
        allowed_tiers=allowed_tiers,
    )
    out_rows = store.aggregate_transactions(
        date_from=date_from,
        date_to=date_to,
        direction="out",
        category_l1=category_l1,
        counterparty=counterparty,
        group_by="none",
        include_excluded=include_excluded,
        allowed_tiers=allowed_tiers,
    )

    req_ccy = str(currency).strip().upper() if currency else None
    in_map = {
        str(r["currency"]).upper(): (int(r["total_cents"]), int(r["tx_count"]))
        for r in in_rows
        if not req_ccy or str(r["currency"]).upper() == req_ccy
    }
    out_map = {
        str(r["currency"]).upper(): (int(r["total_cents"]), int(r["tx_count"]))
        for r in out_rows
        if not req_ccy or str(r["currency"]).upper() == req_ccy
    }

    currencies = sorted(set(in_map.keys()) | set(out_map.keys()))
    summary_by_currency: list[dict[str, Any]] = []
    for ccy in currencies:
        inc_cents, inc_cnt = in_map.get(ccy, (0, 0))
        exp_cents, exp_cnt = out_map.get(ccy, (0, 0))
        summary_by_currency.append(
            {
                "currency": ccy,
                "income_cents": inc_cents,
                "income_tx_count": inc_cnt,
                "expense_cents": exp_cents,
                "expense_tx_count": exp_cnt,
                "net_cents": inc_cents - exp_cents,
            }
        )

    groups = store.aggregate_transactions(
        date_from=date_from,
        date_to=date_to,
        direction=direction,
        category_l1=category_l1,
        counterparty=counterparty,
        group_by=group_by,
        include_excluded=include_excluded,
        allowed_tiers=allowed_tiers,
    )
    if req_ccy:
        groups = [g for g in groups if str(g["currency"]).upper() == req_ccy]

    items: list[dict[str, Any]] = []
    if include_items:
        items = store.list_transactions(
            date_from=date_from,
            date_to=date_to,
            direction=direction,
            category_l1=category_l1,
            counterparty=counterparty,
            currency=req_ccy,
            include_excluded=include_excluded,
            limit=max(1, int(limit)),
            allowed_tiers=allowed_tiers,
        )

    return {
        "summary_by_currency": summary_by_currency,
        "groups": groups,
        "items": items,
    }


def _highest_tier_in_recall(recall_result: dict[str, Any], fallback_tiers: list[str]) -> str:
    found: list[str] = []
    for d in recall_result.get("dossiers") or []:
        t = str(d.get("max_tier") or "")
        if t in VALID_TIERS:
            found.append(t)
    for key in ("atoms", "kg_nodes", "kg_edges", "raw_evidence"):
        for item in recall_result.get(key) or []:
            t = str(item.get("sensitivity_tier") or "")
            if t in VALID_TIERS:
                found.append(t)
    if found:
        return max(found, key=tier_rank)
    if fallback_tiers:
        return max(fallback_tiers, key=tier_rank)
    return "public"


def memory_ask(
    store: MemoryCoreStore,
    profile: dict[str, Any],
    llm: LlmGatewayClient,
    question: str,
    *,
    domains: list[str] | None = None,
) -> dict[str, Any]:
    """Optional LLM synthesis endpoint over deterministic memory_recall context."""
    q = str(question or "").strip()
    if not q:
        raise ValueError("question must be non-empty")

    recall_result = memory_recall(store, profile, query=q, domains=domains)
    allowed_tiers = _normalize_allowed_tiers(profile)
    context_tier = _highest_tier_in_recall(recall_result, allowed_tiers)

    prompt_payload = {
        "question": q,
        "dossiers": [
            {"dossier_key": d["dossier_key"], "max_tier": d["max_tier"], "summary_md": d.get("summary_md", "")}
            for d in recall_result["dossiers"]
        ],
        "atoms": [
            {
                "atom_key": a.get("atom_key"),
                "kind": a.get("kind"),
                "title": a.get("title", ""),
                "content": a.get("content", ""),
                "domains": a.get("domains", []),
                "occurred_at": a.get("occurred_at", ""),
            }
            for a in recall_result["atoms"]
        ],
        "kg_edges": recall_result["kg_edges"][:20],
        "raw_evidence": [
            {"id": e["id"], "title": e.get("title", ""), "content_text": str(e.get("content_text", ""))[:500]}
            for e in recall_result["raw_evidence"][:10]
        ],
    }

    resp = llm.chat_json(
        _RECALL_QA_SYSTEM_PROMPT,
        json.dumps(prompt_payload, ensure_ascii=False, indent=2),
        tier=context_tier,
        purpose="recall_qa",
    )
    return {
        "answer": str(resp.get("answer") or "").strip(),
        "citations": resp.get("citations") if isinstance(resp.get("citations"), list) else [],
        "context_tier": context_tier,
        "recall": recall_result,
    }
