from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from typing import Any

from memory_core.config import TIER_ORDER, VALID_KINDS, VALID_TIERS, tier_rank
from memory_core.store import MemoryCoreStore

_MANUAL_SOURCE_ID = "manual_notes"


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _tiers_at_or_above(tier: str) -> list[str]:
    """Return ordered list of sensitivity tiers with rank >= tier_rank(tier)."""
    min_rank = tier_rank(tier)
    return [t for t in VALID_TIERS if TIER_ORDER[t] >= min_rank]


def _normalize_domains(domains: list[str] | None, *, default: str = "growth") -> list[str]:
    out: list[str] = []
    for d in domains or []:
        s = str(d).strip()
        if s and s not in out:
            out.append(s)
    if not out:
        out.append(default)
    return out


def _ensure_manual_source(store: MemoryCoreStore, now_iso: str) -> None:
    store.upsert_source(
        {
            "source_id": _MANUAL_SOURCE_ID,
            "source_type": "manual_note",
            "display_name": "Manual Notes & Self Manual",
            "default_tier": "personal",
            "config_json": {},
            "cursor_json": {},
            "last_synced_at": now_iso,
        }
    )


def _find_event_id_by_dedup_hash(
    store: MemoryCoreStore,
    dedup_hash: str,
    tier: str,
) -> int:
    candidates = store.list_raw_events(
        extract_status="done",
        allowed_tiers=[tier],
        limit=100000,
    )
    for ev in candidates:
        if ev.get("dedup_hash") == dedup_hash:
            return int(ev["id"])
    return 0


def _mark_affected_dossiers_dirty(
    store: MemoryCoreStore,
    domains: list[str],
    tier: str,
) -> list[str]:
    """Mark self:core and domain:<d> dirty ONLY for projections with max_tier >= tier."""
    target_tiers = _tiers_at_or_above(tier)
    dirty_labels: list[str] = []

    for max_tier in target_tiers:
        store.mark_dossier_dirty(
            dossier_key="self:core",
            max_tier=max_tier,
            dossier_type="self_profile",
            title="个人核心档案",
        )
        dirty_labels.append(f"self:core@{max_tier}")

    for dom in domains:
        dkey = f"domain:{dom}"
        for max_tier in target_tiers:
            store.mark_dossier_dirty(
                dossier_key=dkey,
                max_tier=max_tier,
                dossier_type="domain",
                title=f"领域总结 · {dom}",
                domain_code=dom,
            )
            dirty_labels.append(f"{dkey}@{max_tier}")

    return dirty_labels


def ingest_note(
    store: MemoryCoreStore,
    title: str,
    content: str,
    domains: list[str] | None = None,
    kind: str = "fact",
    tier: str = "personal",
    occurred_at: str | None = None,
) -> dict[str, Any]:
    """Ingest an explicit manual note into L0 + L1 and mark tier-safe L2 dossiers dirty."""
    tier_rank(tier)
    if kind not in VALID_KINDS:
        raise ValueError(f"Invalid atom kind {kind!r}; expected one of {VALID_KINDS}")

    clean_title = str(title or "").strip()
    clean_content = str(content or "").strip()
    if not clean_content:
        raise ValueError("content must be non-empty")

    norm_domains = _normalize_domains(domains, default="growth")
    now_iso = _utc_now_iso()
    event_ts = occurred_at or now_iso

    _ensure_manual_source(store, now_iso)

    dedup_hash = _sha256_hex(
        f"manual_note|{tier}|{kind}|{','.join(sorted(norm_domains))}|{clean_title}|{clean_content}"
    )
    ev_res = store.insert_raw_events(
        [
            {
                "source_id": _MANUAL_SOURCE_ID,
                "source_type": "manual_note",
                "external_id": f"note:{dedup_hash[:16]}",
                "title": clean_title or clean_content[:40],
                "content_text": clean_content,
                "participants": ["self"],
                "occurred_at": event_ts,
                "sensitivity_tier": tier,
                "dedup_hash": dedup_hash,
                "extract_status": "done",
                "metadata_json": {
                    "domains": norm_domains,
                    "kind": kind,
                },
            }
        ]
    )
    if ev_res["ids"]:
        event_id = int(ev_res["ids"][0])
    else:
        event_id = _find_event_id_by_dedup_hash(store, dedup_hash, tier)

    is_rule = kind == "profile_rule"
    atom_id = store.upsert_memory_atom(
        {
            "atom_key": f"manual_note:{dedup_hash[:24]}",
            "title": clean_title or clean_content[:40],
            "content": clean_content,
            "kind": kind,
            "state": "active",
            "domains": norm_domains,
            "entity_ids": [],
            "sensitivity_tier": tier,
            "confidence": 1.0 if is_rule else 0.95,
            "importance": 2.0 if is_rule else 1.2,
            "occurred_at": event_ts,
            "source_event_ids": [event_id] if event_id > 0 else [],
            "metadata_json": {
                "source": "manual_note",
                "dedup_hash": dedup_hash,
            },
        }
    )

    dirty_dossiers = _mark_affected_dossiers_dirty(store, norm_domains, tier)
    return {
        "event_id": event_id,
        "atom_id": atom_id,
        "dirty_dossiers": dirty_dossiers,
    }


def upsert_profile_rule(
    store: MemoryCoreStore,
    title: str,
    content: str,
    domain: str = "growth",
    tier: str = "personal",
    rule_key: str | None = None,
) -> dict[str, Any]:
    """Upsert an authoritative Self Manual `profile_rule` atom (confidence=1.0, importance=2.0)."""
    tier_rank(tier)

    clean_title = str(title or "").strip()
    clean_content = str(content or "").strip()
    if not clean_content:
        raise ValueError("content must be non-empty")

    norm_domain = str(domain or "").strip() or "growth"
    now_iso = _utc_now_iso()

    if rule_key and str(rule_key).strip():
        raw_rk = str(rule_key).strip()
        atom_key = raw_rk if raw_rk.startswith("profile_rule:") else f"profile_rule:{raw_rk}"
    else:
        slug = _sha256_hex(f"{norm_domain}|{clean_title or clean_content}")[:16]
        atom_key = f"profile_rule:{norm_domain}:{slug}"

    _ensure_manual_source(store, now_iso)

    dedup_hash = _sha256_hex(
        f"profile_rule|{atom_key}|{tier}|{norm_domain}|{clean_title}|{clean_content}"
    )
    ev_res = store.insert_raw_events(
        [
            {
                "source_id": _MANUAL_SOURCE_ID,
                "source_type": "manual_note",
                "external_id": f"{atom_key}:{dedup_hash[:12]}",
                "title": clean_title or atom_key,
                "content_text": clean_content,
                "participants": ["self"],
                "occurred_at": now_iso,
                "sensitivity_tier": tier,
                "dedup_hash": dedup_hash,
                "extract_status": "done",
                "metadata_json": {
                    "domains": [norm_domain],
                    "kind": "profile_rule",
                    "atom_key": atom_key,
                    "authoritative": True,
                },
            }
        ]
    )
    if ev_res["ids"]:
        event_id = int(ev_res["ids"][0])
    else:
        event_id = _find_event_id_by_dedup_hash(store, dedup_hash, tier)

    atom_id = store.upsert_memory_atom(
        {
            "atom_key": atom_key,
            "title": clean_title or atom_key,
            "content": clean_content,
            "kind": "profile_rule",
            "state": "active",
            "domains": [norm_domain],
            "entity_ids": [],
            "sensitivity_tier": tier,
            "confidence": 1.0,
            "importance": 2.0,
            "occurred_at": now_iso,
            "source_event_ids": [event_id] if event_id > 0 else [],
            "metadata_json": {
                "source": "self_manual",
                "authoritative": True,
                "rule_key": str(rule_key or "").strip(),
            },
        }
    )

    dirty_dossiers = _mark_affected_dossiers_dirty(store, [norm_domain], tier)
    return {
        "atom_id": atom_id,
        "atom_key": atom_key,
        "dirty_dossiers": dirty_dossiers,
    }
