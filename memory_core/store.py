from __future__ import annotations

import hashlib
import hmac
import json
import re
import sqlite3
from abc import ABC, abstractmethod
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import threading
from typing import Any
from urllib.parse import urlparse, urlunparse

from memory_core.config import (
    DEFAULT_DOMAINS,
    VALID_KINDS,
    VALID_NODE_TYPES,
    VALID_STATES,
    VALID_TIERS,
    tier_rank,
)

_DATE_ONLY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

_VALID_TX_GROUP_BY_SQLITE: dict[str, str] = {
    "category_l1": "category_l1",
    "category_l2": "category_l2",
    "counterparty": "counterparty",
    "provider": "provider",
    "direction": "direction",
    "tx_nature": "tx_nature",
    "account_label": "account_label",
    "month": "substr(occurred_at, 1, 7)",
    "currency": "currency",
    "none": "'ALL'",
    "": "'ALL'",
}

_VALID_TX_GROUP_BY_PG: dict[str, str] = {
    "category_l1": "category_l1",
    "category_l2": "category_l2",
    "counterparty": "counterparty",
    "provider": "provider",
    "direction": "direction",
    "tx_nature": "tx_nature",
    "account_label": "account_label",
    "month": "to_char(occurred_at, 'YYYY-MM')",
    "currency": "currency",
    "none": "'ALL'",
    "": "'ALL'",
}

_STATS_TABLES: tuple[str, ...] = (
    "domains",
    "sources",
    "raw_events",
    "fact_transactions",
    "kg_nodes",
    "kg_edges",
    "memory_atoms",
    "compiled_dossiers",
    "caller_profiles",
)


def hash_token(raw_token: str) -> str:
    """Return SHA-256 hex digest of a raw Bearer token."""
    return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _iso_or_none(val: Any) -> str | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.isoformat()
    return str(val)


def _next_day_iso(date_str: str) -> str | None:
    s = date_str.strip()
    if _DATE_ONLY_RE.match(s):
        return (date.fromisoformat(s) + timedelta(days=1)).isoformat()
    return None


def _validate_tiers(tiers: list[str]) -> list[str]:
    validated: list[str] = []
    for t in tiers:
        tier_rank(t)
        if t not in validated:
            validated.append(t)
    return validated


def _validate_kind(kind: str) -> str:
    if kind not in VALID_KINDS:
        raise ValueError(f"Invalid atom kind {kind!r}; expected one of {VALID_KINDS}")
    return kind


def _validate_state(state: str) -> str:
    if state not in VALID_STATES:
        raise ValueError(
            f"Invalid atom state {state!r}; expected one of {VALID_STATES}"
        )
    return state


def _validate_node_type(node_type: str) -> str:
    if node_type not in VALID_NODE_TYPES:
        raise ValueError(
            f"Invalid node_type {node_type!r}; expected one of {VALID_NODE_TYPES}"
        )
    return node_type


def _validate_amount_cents(val: Any) -> int:
    if not isinstance(val, int) or isinstance(val, bool):
        raise TypeError(
            f"amount_cents must be an exact int (fen), never float/bool; got {type(val).__name__}"
        )
    return val


def _merge_unique_str_list(first: list[str], second: list[str]) -> list[str]:
    merged: list[str] = []
    for item in (*first, *second):
        s = str(item).strip()
        if s and s not in merged:
            merged.append(s)
    return merged


def _compute_event_dedup_hash(ev: dict[str, Any]) -> str:
    raw = "|".join(
        [
            str(ev.get("source_id", "")),
            str(ev.get("external_id", "")),
            str(ev.get("occurred_at", "")),
            str(ev.get("title", "")),
            str(ev.get("content_text", "")),
        ]
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _compute_tx_dedup_hash(row: dict[str, Any]) -> str:
    raw = "|".join(
        [
            str(row.get("provider", "")),
            str(row.get("account_label", "")),
            str(row.get("external_tx_id", "")),
            str(row.get("occurred_at", "")),
            str(row.get("direction", "")),
            str(row.get("amount_cents", "")),
            str(row.get("currency") or "CNY").strip().upper(),
            str(row.get("counterparty", "")),
            str(row.get("memo", "")),
        ]
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _filter_tier_summaries(
    tier_summaries: dict[str, str],
    allowed_tiers: list[str] | None,
) -> dict[str, str]:
    if allowed_tiers is None:
        return dict(tier_summaries)
    allowed_set = set(allowed_tiers)
    return {k: v for k, v in tier_summaries.items() if k in allowed_set}


def _dossier_rank_key(d: dict[str, Any]) -> tuple[int, int]:
    is_compiled = 1 if (int(d.get("version") or 0) > 0 or bool(str(d.get("summary_md") or "").strip())) else 0
    return (is_compiled, tier_rank(d["max_tier"]))


def _select_highest_dossiers(
    rows: list[dict[str, Any]],
    limit: int,
) -> list[dict[str, Any]]:
    best_by_key: dict[str, dict[str, Any]] = {}
    for row in rows:
        key = row["dossier_key"]
        existing = best_by_key.get(key)
        if existing is None or _dossier_rank_key(row) > _dossier_rank_key(existing):
            best_by_key[key] = row

    result = list(best_by_key.values())
    result.sort(
        key=lambda d: (
            0 if d.get("dossier_type") == "self_profile" else 1,
            -(int(d.get("version") or 0)),
            d.get("dossier_key", ""),
        )
    )
    return result[:limit]


class MemoryCoreStore(ABC):
    """Dual-backend storage contract implemented by PgMemoryCoreStore and SqliteTestStore."""

    backend: str = "unknown"

    def __enter__(self) -> MemoryCoreStore:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    @abstractmethod
    def init_schema(self) -> dict[str, Any]:
        ...

    @abstractmethod
    def list_domains(self) -> list[dict[str, Any]]:
        ...

    @abstractmethod
    def upsert_domain(
        self,
        code: str,
        name: str,
        description: str = "",
        parent_code: str | None = None,
        sort_order: int = 100,
    ) -> None:
        ...

    @abstractmethod
    def upsert_source(self, source: dict[str, Any]) -> None:
        ...

    @abstractmethod
    def get_source(self, source_id: str) -> dict[str, Any] | None:
        ...

    @abstractmethod
    def list_sources(self) -> list[dict[str, Any]]:
        ...

    @abstractmethod
    def insert_raw_events(self, events: list[dict[str, Any]]) -> dict[str, Any]:
        ...

    @abstractmethod
    def get_raw_event_by_dedup_hash(self, dedup_hash: str) -> dict[str, Any] | None:
        ...

    @abstractmethod
    def list_raw_events(
        self,
        extract_status: str | None = None,
        allowed_tiers: list[str] | None = None,
        ids: list[int] | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        ...

    @abstractmethod
    def update_raw_event_status(
        self,
        event_id: int,
        status: str,
        error: str = "",
    ) -> None:
        ...

    @abstractmethod
    def insert_transactions(self, rows: list[dict[str, Any]]) -> dict[str, Any]:
        ...

    @abstractmethod
    def list_transactions(
        self,
        date_from: str | None = None,
        date_to: str | None = None,
        provider: str | None = None,
        direction: str | None = None,
        category_l1: str | None = None,
        counterparty: str | None = None,
        currency: str | None = None,
        include_excluded: bool = False,
        limit: int = 500,
        allowed_tiers: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        ...

    @abstractmethod
    def mark_transaction_reconciled(
        self,
        tx_id: int,
        reconciled_with_id: int,
        exclude_from_totals: bool = True,
    ) -> None:
        ...

    @abstractmethod
    def aggregate_transactions(
        self,
        date_from: str | None = None,
        date_to: str | None = None,
        direction: str | None = None,
        category_l1: str | None = None,
        counterparty: str | None = None,
        group_by: str = "category_l1",
        include_excluded: bool = False,
        allowed_tiers: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        ...

    @abstractmethod
    def upsert_kg_node(self, node: dict[str, Any]) -> int:
        ...

    @abstractmethod
    def get_kg_nodes(
        self,
        ids: list[int] | None = None,
        allowed_tiers: list[str] | None = None,
        query: str = "",
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        ...

    @abstractmethod
    def upsert_kg_edge(self, edge: dict[str, Any]) -> int:
        ...

    @abstractmethod
    def get_kg_edges_for_nodes(
        self,
        node_ids: list[int],
        allowed_tiers: list[str],
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        ...

    @abstractmethod
    def upsert_memory_atom(self, atom: dict[str, Any]) -> int:
        ...

    @abstractmethod
    def get_memory_atom(self, atom_id: int) -> dict[str, Any] | None:
        ...

    @abstractmethod
    def mark_atom_superseded(
        self,
        old_atom_id: int,
        new_atom_id: int,
        new_state: str = "superseded",
    ) -> None:
        ...

    @abstractmethod
    def query_memory_atoms(
        self,
        allowed_tiers: list[str],
        domains: list[str] | None = None,
        entity_ids: list[int] | None = None,
        kinds: list[str] | None = None,
        states: list[str] | None = None,
        time_from: str | None = None,
        time_to: str | None = None,
        query: str = "",
        limit: int = 30,
    ) -> list[dict[str, Any]]:
        ...

    @abstractmethod
    def mark_dossier_dirty(
        self,
        dossier_key: str,
        max_tier: str,
        dossier_type: str,
        title: str,
        domain_code: str = "",
        entity_id: int | None = None,
        period_label: str = "",
    ) -> None:
        ...

    @abstractmethod
    def list_dirty_dossiers(self, limit: int = 50) -> list[dict[str, Any]]:
        ...

    @abstractmethod
    def save_compiled_dossier(
        self,
        dossier_key: str,
        max_tier: str,
        summary_md: str,
        structured_json: dict[str, Any],
        source_atom_ids: list[int],
    ) -> dict[str, Any]:
        ...

    @abstractmethod
    def get_dossier(
        self,
        dossier_key: str,
        allowed_tiers: list[str],
    ) -> dict[str, Any] | None:
        ...

    @abstractmethod
    def search_dossiers(
        self,
        allowed_tiers: list[str],
        domains: list[str] | None = None,
        query: str = "",
        limit: int = 5,
    ) -> list[dict[str, Any]]:
        ...

    @abstractmethod
    def list_all_dossiers(
        self,
        allowed_tiers: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        ...

    @abstractmethod
    def upsert_caller_profile(self, profile: dict[str, Any]) -> None:
        ...

    @abstractmethod
    def get_caller_profile(self, profile_id: str) -> dict[str, Any] | None:
        ...

    @abstractmethod
    def authenticate_token(self, raw_token: str) -> dict[str, Any] | None:
        ...

    @abstractmethod
    def get_stats(self) -> dict[str, int]:
        ...

    @abstractmethod
    def close(self) -> None:
        ...


class SqliteTestStore(MemoryCoreStore):
    """Fast in-memory or file-backed SQLite store implementing the full MemoryCoreStore contract."""

    backend = "sqlite"

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self.db_path = str(db_path)
        self._conn: sqlite3.Connection | None = sqlite3.connect(
            self.db_path,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row

    def _require_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("SqliteTestStore connection is already closed")
        return self._conn

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def init_schema(self) -> dict[str, Any]:
        conn = self._require_conn()
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS domains (
                code TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                description TEXT NOT NULL DEFAULT '',
                parent_code TEXT,
                sort_order INTEGER NOT NULL DEFAULT 100,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS sources (
                source_id TEXT PRIMARY KEY,
                source_type TEXT NOT NULL,
                display_name TEXT NOT NULL DEFAULT '',
                default_tier TEXT NOT NULL DEFAULT 'personal',
                config_json TEXT NOT NULL DEFAULT '{}',
                cursor_json TEXT NOT NULL DEFAULT '{}',
                last_synced_at TEXT,
                status TEXT NOT NULL DEFAULT 'active',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS raw_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source_id TEXT NOT NULL DEFAULT '',
                source_type TEXT NOT NULL DEFAULT '',
                external_id TEXT NOT NULL DEFAULT '',
                title TEXT NOT NULL DEFAULT '',
                content_text TEXT NOT NULL DEFAULT '',
                participants TEXT NOT NULL DEFAULT '[]',
                metadata_json TEXT NOT NULL DEFAULT '{}',
                occurred_at TEXT NOT NULL,
                sensitivity_tier TEXT NOT NULL DEFAULT 'personal',
                dedup_hash TEXT NOT NULL UNIQUE,
                extract_status TEXT NOT NULL DEFAULT 'pending',
                extract_error TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_raw_events_status_tier
                ON raw_events (extract_status, sensitivity_tier, occurred_at);
            CREATE INDEX IF NOT EXISTS idx_raw_events_source
                ON raw_events (source_id, occurred_at);

            CREATE TABLE IF NOT EXISTS fact_transactions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source_id TEXT NOT NULL DEFAULT '',
                provider TEXT NOT NULL DEFAULT '',
                account_label TEXT NOT NULL DEFAULT '',
                external_tx_id TEXT NOT NULL DEFAULT '',
                occurred_at TEXT NOT NULL,
                direction TEXT NOT NULL DEFAULT 'out',
                amount_cents INTEGER NOT NULL,
                currency TEXT NOT NULL DEFAULT 'CNY',
                counterparty TEXT NOT NULL DEFAULT '',
                memo TEXT NOT NULL DEFAULT '',
                raw_category TEXT NOT NULL DEFAULT '',
                tx_nature TEXT NOT NULL DEFAULT 'expense',
                category_l1 TEXT NOT NULL DEFAULT '未分类',
                category_l2 TEXT NOT NULL DEFAULT '',
                payment_method TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'completed',
                exclude_from_totals INTEGER NOT NULL DEFAULT 0,
                reconciled_with_id INTEGER,
                entity_id INTEGER,
                sensitivity_tier TEXT NOT NULL DEFAULT 'vault',
                dedup_hash TEXT NOT NULL UNIQUE,
                raw_payload_json TEXT NOT NULL DEFAULT '{}',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_tx_occurred_currency
                ON fact_transactions (occurred_at, currency);
            CREATE INDEX IF NOT EXISTS idx_tx_provider_dir
                ON fact_transactions (provider, direction, exclude_from_totals);

            CREATE TABLE IF NOT EXISTS kg_nodes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                node_type TEXT NOT NULL,
                canonical_name TEXT NOT NULL,
                aliases TEXT NOT NULL DEFAULT '[]',
                summary TEXT NOT NULL DEFAULT '',
                tier_summaries TEXT NOT NULL DEFAULT '{}',
                attributes_json TEXT NOT NULL DEFAULT '{}',
                sensitivity_tier TEXT NOT NULL DEFAULT 'personal',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                UNIQUE (node_type, canonical_name)
            );
            CREATE INDEX IF NOT EXISTS idx_kg_nodes_tier
                ON kg_nodes (sensitivity_tier);

            CREATE TABLE IF NOT EXISTS kg_edges (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                src_node_id INTEGER NOT NULL,
                dst_node_id INTEGER NOT NULL,
                relation_type TEXT NOT NULL,
                description TEXT NOT NULL DEFAULT '',
                weight REAL NOT NULL DEFAULT 1.0,
                sensitivity_tier TEXT NOT NULL DEFAULT 'personal',
                source_atom_id INTEGER,
                metadata_json TEXT NOT NULL DEFAULT '{}',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                UNIQUE (src_node_id, dst_node_id, relation_type)
            );
            CREATE INDEX IF NOT EXISTS idx_kg_edges_src ON kg_edges (src_node_id);
            CREATE INDEX IF NOT EXISTS idx_kg_edges_dst ON kg_edges (dst_node_id);
            CREATE INDEX IF NOT EXISTS idx_kg_edges_tier ON kg_edges (sensitivity_tier);

            CREATE TABLE IF NOT EXISTS memory_atoms (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                atom_key TEXT UNIQUE,
                title TEXT NOT NULL DEFAULT '',
                content TEXT NOT NULL,
                kind TEXT NOT NULL DEFAULT 'fact',
                state TEXT NOT NULL DEFAULT 'active',
                domains TEXT NOT NULL DEFAULT '[]',
                entity_ids TEXT NOT NULL DEFAULT '[]',
                sensitivity_tier TEXT NOT NULL DEFAULT 'personal',
                confidence REAL NOT NULL DEFAULT 0.8,
                importance REAL NOT NULL DEFAULT 1.0,
                occurred_at TEXT NOT NULL,
                valid_until TEXT,
                source_event_ids TEXT NOT NULL DEFAULT '[]',
                superseded_by_id INTEGER,
                metadata_json TEXT NOT NULL DEFAULT '{}',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_atoms_tier_state
                ON memory_atoms (sensitivity_tier, state, kind);
            CREATE INDEX IF NOT EXISTS idx_atoms_occurred
                ON memory_atoms (occurred_at);

            CREATE TABLE IF NOT EXISTS compiled_dossiers (
                dossier_key TEXT NOT NULL,
                max_tier TEXT NOT NULL,
                dossier_type TEXT NOT NULL DEFAULT 'domain',
                title TEXT NOT NULL DEFAULT '',
                domain_code TEXT NOT NULL DEFAULT '',
                entity_id INTEGER,
                period_label TEXT NOT NULL DEFAULT '',
                summary_md TEXT NOT NULL DEFAULT '',
                structured_json TEXT NOT NULL DEFAULT '{}',
                source_atom_ids TEXT NOT NULL DEFAULT '[]',
                version INTEGER NOT NULL DEFAULT 0,
                is_dirty INTEGER NOT NULL DEFAULT 1,
                compiled_at TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (dossier_key, max_tier)
            );
            CREATE INDEX IF NOT EXISTS idx_dossiers_dirty
                ON compiled_dossiers (is_dirty, updated_at);
            CREATE INDEX IF NOT EXISTS idx_dossiers_domain_tier
                ON compiled_dossiers (domain_code, max_tier);

            CREATE TABLE IF NOT EXISTS caller_profiles (
                profile_id TEXT PRIMARY KEY,
                display_name TEXT NOT NULL DEFAULT '',
                token_hash TEXT NOT NULL UNIQUE,
                allowed_tiers TEXT NOT NULL DEFAULT '["public"]',
                allowed_domains TEXT NOT NULL DEFAULT '[]',
                allow_financial_sql INTEGER NOT NULL DEFAULT 0,
                can_write INTEGER NOT NULL DEFAULT 0,
                is_active INTEGER NOT NULL DEFAULT 1,
                metadata_json TEXT NOT NULL DEFAULT '{}',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            """
        )
        now = _utc_now_iso()
        for dom in DEFAULT_DOMAINS:
            conn.execute(
                """
                INSERT OR IGNORE INTO domains
                    (code, name, description, parent_code, sort_order, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    dom["code"],
                    dom["name"],
                    dom["description"],
                    dom["parent_code"],
                    dom["sort_order"],
                    now,
                    now,
                ),
            )
        conn.commit()
        return {
            "backend": self.backend,
            "database": self.db_path,
            "pg_trgm": False,
            "pgvector": False,
            "tables": len(_STATS_TABLES),
            "domains_seeded": len(DEFAULT_DOMAINS),
        }

    # --- Domains ---

    def list_domains(self) -> list[dict[str, Any]]:
        conn = self._require_conn()
        rows = conn.execute(
            "SELECT * FROM domains ORDER BY sort_order ASC, code ASC"
        ).fetchall()
        return [dict(r) for r in rows]

    def upsert_domain(
        self,
        code: str,
        name: str,
        description: str = "",
        parent_code: str | None = None,
        sort_order: int = 100,
    ) -> None:
        conn = self._require_conn()
        now = _utc_now_iso()
        conn.execute(
            """
            INSERT INTO domains (code, name, description, parent_code, sort_order, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(code) DO UPDATE SET
                name = excluded.name,
                description = excluded.description,
                parent_code = excluded.parent_code,
                sort_order = excluded.sort_order,
                updated_at = excluded.updated_at
            """,
            (code, name, description, parent_code, int(sort_order), now, now),
        )
        conn.commit()

    # --- Sources ---

    @staticmethod
    def _row_to_source(row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["config_json"] = json.loads(d.get("config_json") or "{}")
        d["cursor_json"] = json.loads(d.get("cursor_json") or "{}")
        return d

    def upsert_source(self, source: dict[str, Any]) -> None:
        conn = self._require_conn()
        now = _utc_now_iso()
        default_tier = source.get("default_tier", "personal")
        tier_rank(default_tier)
        conn.execute(
            """
            INSERT INTO sources
                (source_id, source_type, display_name, default_tier, config_json,
                 cursor_json, last_synced_at, status, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(source_id) DO UPDATE SET
                source_type = excluded.source_type,
                display_name = excluded.display_name,
                default_tier = excluded.default_tier,
                config_json = excluded.config_json,
                cursor_json = excluded.cursor_json,
                last_synced_at = excluded.last_synced_at,
                status = excluded.status,
                updated_at = excluded.updated_at
            """,
            (
                source["source_id"],
                source.get("source_type", ""),
                source.get("display_name", ""),
                default_tier,
                json.dumps(source.get("config_json") or {}, ensure_ascii=False),
                json.dumps(source.get("cursor_json") or {}, ensure_ascii=False),
                source.get("last_synced_at"),
                source.get("status", "active"),
                now,
                now,
            ),
        )
        conn.commit()

    def get_source(self, source_id: str) -> dict[str, Any] | None:
        conn = self._require_conn()
        row = conn.execute(
            "SELECT * FROM sources WHERE source_id = ?",
            (source_id,),
        ).fetchone()
        return self._row_to_source(row) if row is not None else None

    def list_sources(self) -> list[dict[str, Any]]:
        conn = self._require_conn()
        rows = conn.execute("SELECT * FROM sources ORDER BY source_id ASC").fetchall()
        return [self._row_to_source(r) for r in rows]

    # --- Raw Events ---

    @staticmethod
    def _row_to_raw_event(row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["participants"] = json.loads(d.get("participants") or "[]")
        d["metadata_json"] = json.loads(d.get("metadata_json") or "{}")
        return d

    def insert_raw_events(self, events: list[dict[str, Any]]) -> dict[str, Any]:
        conn = self._require_conn()
        now = _utc_now_iso()
        inserted = 0
        skipped = 0
        ids: list[int] = []
        for ev in events:
            tier = ev.get("sensitivity_tier", "personal")
            tier_rank(tier)
            dedup_hash = ev.get("dedup_hash") or _compute_event_dedup_hash(ev)
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO raw_events
                    (source_id, source_type, external_id, title, content_text,
                     participants, metadata_json, occurred_at, sensitivity_tier,
                     dedup_hash, extract_status, extract_error, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    ev.get("source_id", ""),
                    ev.get("source_type", ""),
                    ev.get("external_id", ""),
                    ev.get("title", ""),
                    ev.get("content_text", ""),
                    json.dumps(list(ev.get("participants") or []), ensure_ascii=False),
                    json.dumps(ev.get("metadata_json") or {}, ensure_ascii=False),
                    ev.get("occurred_at") or now,
                    tier,
                    dedup_hash,
                    ev.get("extract_status", "pending"),
                    ev.get("extract_error", ""),
                    now,
                    now,
                ),
            )
            if cur.rowcount == 1 and cur.lastrowid is not None:
                inserted += 1
                ids.append(int(cur.lastrowid))
            else:
                skipped += 1
        conn.commit()
        return {"inserted": inserted, "skipped": skipped, "ids": ids}

    def get_raw_event_by_dedup_hash(self, dedup_hash: str) -> dict[str, Any] | None:
        conn = self._require_conn()
        row = conn.execute(
            "SELECT * FROM raw_events WHERE dedup_hash = ?",
            (str(dedup_hash),),
        ).fetchone()
        return self._row_to_raw_event(row) if row is not None else None

    def list_raw_events(
        self,
        extract_status: str | None = None,
        allowed_tiers: list[str] | None = None,
        ids: list[int] | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        conn = self._require_conn()
        clauses: list[str] = []
        params: list[Any] = []
        if extract_status is not None:
            clauses.append("extract_status = ?")
            params.append(extract_status)
        if allowed_tiers is not None:
            tiers = _validate_tiers(allowed_tiers)
            if not tiers:
                return []
            placeholders = ",".join("?" for _ in tiers)
            clauses.append(f"sensitivity_tier IN ({placeholders})")
            params.extend(tiers)
        if ids is not None:
            if not ids:
                return []
            int_ids = [int(i) for i in ids]
            placeholders = ",".join("?" for _ in int_ids)
            clauses.append(f"id IN ({placeholders})")
            params.extend(int_ids)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"SELECT * FROM raw_events {where_sql} ORDER BY occurred_at ASC, id ASC LIMIT ?"
        params.append(int(limit))
        rows = conn.execute(sql, params).fetchall()
        return [self._row_to_raw_event(r) for r in rows]

    def update_raw_event_status(
        self,
        event_id: int,
        status: str,
        error: str = "",
    ) -> None:
        conn = self._require_conn()
        conn.execute(
            """
            UPDATE raw_events
            SET extract_status = ?, extract_error = ?, updated_at = ?
            WHERE id = ?
            """,
            (status, error, _utc_now_iso(), int(event_id)),
        )
        conn.commit()

    # --- Transactions ---

    @staticmethod
    def _row_to_transaction(row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["amount_cents"] = int(d["amount_cents"])
        d["exclude_from_totals"] = bool(d["exclude_from_totals"])
        d["raw_payload_json"] = json.loads(d.get("raw_payload_json") or "{}")
        return d

    def insert_transactions(self, rows: list[dict[str, Any]]) -> dict[str, Any]:
        conn = self._require_conn()
        now = _utc_now_iso()
        inserted = 0
        skipped = 0
        ids: list[int] = []
        for row in rows:
            amount_cents = _validate_amount_cents(row["amount_cents"])
            tier = row.get("sensitivity_tier", "vault")
            tier_rank(tier)
            dedup_hash = row.get("dedup_hash") or _compute_tx_dedup_hash(row)
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO fact_transactions
                    (source_id, provider, account_label, external_tx_id, occurred_at,
                     direction, amount_cents, currency, counterparty, memo, raw_category,
                     tx_nature, category_l1, category_l2, payment_method, status,
                     exclude_from_totals, reconciled_with_id, entity_id,
                     sensitivity_tier, dedup_hash, raw_payload_json, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    row.get("source_id", ""),
                    row.get("provider", ""),
                    row.get("account_label", ""),
                    row.get("external_tx_id", ""),
                    row.get("occurred_at") or now,
                    row.get("direction", "out"),
                    amount_cents,
                    (row.get("currency") or "CNY").upper(),
                    row.get("counterparty", ""),
                    row.get("memo", ""),
                    row.get("raw_category", ""),
                    row.get("tx_nature", "expense"),
                    row.get("category_l1", "未分类"),
                    row.get("category_l2", ""),
                    row.get("payment_method", ""),
                    row.get("status", "completed"),
                    1 if row.get("exclude_from_totals", False) else 0,
                    row.get("reconciled_with_id"),
                    row.get("entity_id"),
                    tier,
                    dedup_hash,
                    json.dumps(row.get("raw_payload_json") or {}, ensure_ascii=False),
                    now,
                    now,
                ),
            )
            if cur.rowcount == 1 and cur.lastrowid is not None:
                inserted += 1
                ids.append(int(cur.lastrowid))
            else:
                skipped += 1
        conn.commit()
        return {"inserted": inserted, "skipped": skipped, "ids": ids}

    def _build_tx_where(
        self,
        *,
        date_from: str | None = None,
        date_to: str | None = None,
        provider: str | None = None,
        direction: str | None = None,
        category_l1: str | None = None,
        counterparty: str | None = None,
        currency: str | None = None,
        include_excluded: bool = False,
        allowed_tiers: list[str] | None = None,
    ) -> tuple[str, list[Any]] | None:
        clauses: list[str] = []
        params: list[Any] = []
        if allowed_tiers is not None:
            tiers = _validate_tiers(allowed_tiers)
            if not tiers:
                return None
            placeholders = ",".join("?" for _ in tiers)
            clauses.append(f"sensitivity_tier IN ({placeholders})")
            params.extend(tiers)
        if not include_excluded:
            clauses.append("exclude_from_totals = 0")
        if date_from:
            clauses.append("occurred_at >= ?")
            params.append(date_from)
        if date_to:
            next_day = _next_day_iso(date_to)
            if next_day is not None:
                clauses.append("occurred_at < ?")
                params.append(next_day)
            else:
                clauses.append("occurred_at <= ?")
                params.append(date_to)
        if provider:
            clauses.append("provider = ?")
            params.append(provider)
        if direction:
            clauses.append("direction = ?")
            params.append(direction)
        if category_l1:
            clauses.append("category_l1 = ?")
            params.append(category_l1)
        if counterparty:
            clauses.append("LOWER(counterparty) LIKE ?")
            params.append(f"%{counterparty.lower()}%")
        if currency:
            clauses.append("currency = ?")
            params.append(currency.upper())
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        return where_sql, params

    def list_transactions(
        self,
        date_from: str | None = None,
        date_to: str | None = None,
        provider: str | None = None,
        direction: str | None = None,
        category_l1: str | None = None,
        counterparty: str | None = None,
        currency: str | None = None,
        include_excluded: bool = False,
        limit: int = 500,
        allowed_tiers: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        conn = self._require_conn()
        built = self._build_tx_where(
            date_from=date_from,
            date_to=date_to,
            provider=provider,
            direction=direction,
            category_l1=category_l1,
            counterparty=counterparty,
            currency=currency,
            include_excluded=include_excluded,
            allowed_tiers=allowed_tiers,
        )
        if built is None:
            return []
        where_sql, params = built
        sql = f"SELECT * FROM fact_transactions {where_sql} ORDER BY occurred_at DESC, id DESC LIMIT ?"
        params.append(int(limit))
        rows = conn.execute(sql, params).fetchall()
        return [self._row_to_transaction(r) for r in rows]

    def mark_transaction_reconciled(
        self,
        tx_id: int,
        reconciled_with_id: int,
        exclude_from_totals: bool = True,
    ) -> None:
        conn = self._require_conn()
        conn.execute(
            """
            UPDATE fact_transactions
            SET reconciled_with_id = ?, exclude_from_totals = ?, updated_at = ?
            WHERE id = ?
            """,
            (
                int(reconciled_with_id),
                1 if exclude_from_totals else 0,
                _utc_now_iso(),
                int(tx_id),
            ),
        )
        conn.commit()

    def aggregate_transactions(
        self,
        date_from: str | None = None,
        date_to: str | None = None,
        direction: str | None = None,
        category_l1: str | None = None,
        counterparty: str | None = None,
        group_by: str = "category_l1",
        include_excluded: bool = False,
        allowed_tiers: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        if group_by not in _VALID_TX_GROUP_BY_SQLITE:
            raise ValueError(f"Unsupported group_by {group_by!r}")
        conn = self._require_conn()
        built = self._build_tx_where(
            date_from=date_from,
            date_to=date_to,
            direction=direction,
            category_l1=category_l1,
            counterparty=counterparty,
            include_excluded=include_excluded,
            allowed_tiers=allowed_tiers,
        )
        if built is None:
            return []
        where_sql, params = built
        if group_by in ("none", ""):
            select_group = "'ALL' AS group_key"
            group_by_sql = "GROUP BY currency"
            order_by_sql = "ORDER BY currency ASC, total_cents DESC"
        else:
            group_expr = _VALID_TX_GROUP_BY_SQLITE[group_by]
            select_group = f"{group_expr} AS group_key"
            group_by_sql = f"GROUP BY currency, {group_expr}"
            order_by_sql = "ORDER BY currency ASC, total_cents DESC, group_key ASC"
        sql = f"""
            SELECT
                currency,
                {select_group},
                COUNT(*) AS tx_count,
                COALESCE(SUM(amount_cents), 0) AS total_cents
            FROM fact_transactions
            {where_sql}
            {group_by_sql}
            {order_by_sql}
        """
        rows = conn.execute(sql, params).fetchall()
        return [
            {
                "currency": str(r["currency"]),
                "group_key": str(r["group_key"] or ""),
                "tx_count": int(r["tx_count"]),
                "total_cents": int(r["total_cents"]),
            }
            for r in rows
        ]

    # --- KG Nodes & Edges ---

    @staticmethod
    def _row_to_kg_node(
        row: sqlite3.Row,
        allowed_tiers: list[str] | None = None,
    ) -> dict[str, Any]:
        d = dict(row)
        d["aliases"] = json.loads(d.get("aliases") or "[]")
        raw_ts = json.loads(d.get("tier_summaries") or "{}")
        d["tier_summaries"] = _filter_tier_summaries(raw_ts, allowed_tiers)
        d["attributes_json"] = json.loads(d.get("attributes_json") or "{}")
        return d

    def upsert_kg_node(self, node: dict[str, Any]) -> int:
        conn = self._require_conn()
        node_type = _validate_node_type(node["node_type"])
        canonical_name = str(node["canonical_name"]).strip()
        if not canonical_name:
            raise ValueError("canonical_name must be non-empty")
        tier = node.get("sensitivity_tier", "personal")
        tier_rank(tier)
        now = _utc_now_iso()

        existing = conn.execute(
            "SELECT * FROM kg_nodes WHERE node_type = ? AND canonical_name = ?",
            (node_type, canonical_name),
        ).fetchone()
        if existing is not None:
            old_aliases = json.loads(existing["aliases"] or "[]")
            new_aliases = _merge_unique_str_list(
                old_aliases,
                list(node.get("aliases") or []),
            )
            old_ts = json.loads(existing["tier_summaries"] or "{}")
            merged_ts = {**old_ts, **dict(node.get("tier_summaries") or {})}
            old_attrs = json.loads(existing["attributes_json"] or "{}")
            merged_attrs = {**old_attrs, **dict(node.get("attributes_json") or {})}
            summary = (
                node["summary"]
                if node.get("summary") not in (None, "")
                else existing["summary"]
            )
            new_tier = (
                tier if "sensitivity_tier" in node else existing["sensitivity_tier"]
            )
            conn.execute(
                """
                UPDATE kg_nodes
                SET aliases = ?, summary = ?, tier_summaries = ?, attributes_json = ?,
                    sensitivity_tier = ?, updated_at = ?
                WHERE id = ?
                """,
                (
                    json.dumps(new_aliases, ensure_ascii=False),
                    summary,
                    json.dumps(merged_ts, ensure_ascii=False),
                    json.dumps(merged_attrs, ensure_ascii=False),
                    new_tier,
                    now,
                    int(existing["id"]),
                ),
            )
            conn.commit()
            return int(existing["id"])

        cur = conn.execute(
            """
            INSERT INTO kg_nodes
                (node_type, canonical_name, aliases, summary, tier_summaries,
                 attributes_json, sensitivity_tier, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                node_type,
                canonical_name,
                json.dumps(
                    _merge_unique_str_list([], list(node.get("aliases") or [])),
                    ensure_ascii=False,
                ),
                node.get("summary", ""),
                json.dumps(dict(node.get("tier_summaries") or {}), ensure_ascii=False),
                json.dumps(dict(node.get("attributes_json") or {}), ensure_ascii=False),
                tier,
                now,
                now,
            ),
        )
        conn.commit()
        assert cur.lastrowid is not None
        return int(cur.lastrowid)

    def get_kg_nodes(
        self,
        ids: list[int] | None = None,
        allowed_tiers: list[str] | None = None,
        query: str = "",
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        conn = self._require_conn()
        clauses: list[str] = []
        params: list[Any] = []
        validated_tiers: list[str] | None = None
        if ids is not None:
            if not ids:
                return []
            int_ids = [int(i) for i in ids]
            placeholders = ",".join("?" for _ in int_ids)
            clauses.append(f"id IN ({placeholders})")
            params.extend(int_ids)
        if allowed_tiers is not None:
            validated_tiers = _validate_tiers(allowed_tiers)
            if not validated_tiers:
                return []
            placeholders = ",".join("?" for _ in validated_tiers)
            clauses.append(f"sensitivity_tier IN ({placeholders})")
            params.extend(validated_tiers)
        if query and query.strip():
            like = f"%{query.strip().lower()}%"
            clauses.append(
                "(LOWER(canonical_name) LIKE ? OR LOWER(summary) LIKE ? OR LOWER(aliases) LIKE ?)"
            )
            params.extend([like, like, like])

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"SELECT * FROM kg_nodes {where_sql} ORDER BY id ASC LIMIT ?"
        params.append(int(limit))
        rows = conn.execute(sql, params).fetchall()
        return [self._row_to_kg_node(r, allowed_tiers=validated_tiers) for r in rows]

    @staticmethod
    def _row_to_kg_edge(row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["weight"] = float(d["weight"])
        d["metadata_json"] = json.loads(d.get("metadata_json") or "{}")
        return d

    def upsert_kg_edge(self, edge: dict[str, Any]) -> int:
        conn = self._require_conn()
        tier = edge.get("sensitivity_tier", "personal")
        tier_rank(tier)
        now = _utc_now_iso()
        src_id = int(edge["src_node_id"])
        dst_id = int(edge["dst_node_id"])
        rel = str(edge["relation_type"]).strip()
        if not rel:
            raise ValueError("relation_type must be non-empty")

        existing = conn.execute(
            """
            SELECT id FROM kg_edges
            WHERE src_node_id = ? AND dst_node_id = ? AND relation_type = ?
            """,
            (src_id, dst_id, rel),
        ).fetchone()
        if existing is not None:
            conn.execute(
                """
                UPDATE kg_edges
                SET description = ?, weight = ?, sensitivity_tier = ?,
                    source_atom_id = ?, metadata_json = ?, updated_at = ?
                WHERE id = ?
                """,
                (
                    edge.get("description", ""),
                    float(edge.get("weight", 1.0)),
                    tier,
                    edge.get("source_atom_id"),
                    json.dumps(edge.get("metadata_json") or {}, ensure_ascii=False),
                    now,
                    int(existing["id"]),
                ),
            )
            conn.commit()
            return int(existing["id"])

        cur = conn.execute(
            """
            INSERT INTO kg_edges
                (src_node_id, dst_node_id, relation_type, description, weight,
                 sensitivity_tier, source_atom_id, metadata_json, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                src_id,
                dst_id,
                rel,
                edge.get("description", ""),
                float(edge.get("weight", 1.0)),
                tier,
                edge.get("source_atom_id"),
                json.dumps(edge.get("metadata_json") or {}, ensure_ascii=False),
                now,
                now,
            ),
        )
        conn.commit()
        assert cur.lastrowid is not None
        return int(cur.lastrowid)

    def get_kg_edges_for_nodes(
        self,
        node_ids: list[int],
        allowed_tiers: list[str],
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        tiers = _validate_tiers(allowed_tiers)
        if not node_ids or not tiers:
            return []
        conn = self._require_conn()
        int_ids = [int(i) for i in node_ids]
        id_ph = ",".join("?" for _ in int_ids)
        tier_ph = ",".join("?" for _ in tiers)
        sql = f"""
            SELECT * FROM kg_edges
            WHERE sensitivity_tier IN ({tier_ph})
              AND (src_node_id IN ({id_ph}) OR dst_node_id IN ({id_ph}))
            ORDER BY weight DESC, id DESC
            LIMIT ?
        """
        params: list[Any] = [*tiers, *int_ids, *int_ids, int(limit)]
        rows = conn.execute(sql, params).fetchall()
        return [self._row_to_kg_edge(r) for r in rows]

    # --- Memory Atoms ---

    @staticmethod
    def _row_to_atom(row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["domains"] = json.loads(d.get("domains") or "[]")
        d["entity_ids"] = [int(x) for x in json.loads(d.get("entity_ids") or "[]")]
        d["source_event_ids"] = [
            int(x) for x in json.loads(d.get("source_event_ids") or "[]")
        ]
        d["confidence"] = float(d["confidence"])
        d["importance"] = float(d["importance"])
        d["metadata_json"] = json.loads(d.get("metadata_json") or "{}")
        return d

    def upsert_memory_atom(self, atom: dict[str, Any]) -> int:
        conn = self._require_conn()
        kind = _validate_kind(atom.get("kind", "fact"))
        state = _validate_state(atom.get("state", "active"))
        tier = atom.get("sensitivity_tier", "personal")
        tier_rank(tier)
        now = _utc_now_iso()

        raw_key = atom.get("atom_key")
        atom_key = str(raw_key).strip() if raw_key not in (None, "") else None
        domains = _merge_unique_str_list([], list(atom.get("domains") or []))
        entity_ids = [int(x) for x in (atom.get("entity_ids") or [])]
        source_event_ids = [int(x) for x in (atom.get("source_event_ids") or [])]
        occurred_at = atom.get("occurred_at") or now

        existing_id: int | None = None
        if atom.get("id") is not None:
            existing_id = int(atom["id"])
        elif atom_key is not None:
            row = conn.execute(
                "SELECT id FROM memory_atoms WHERE atom_key = ?",
                (atom_key,),
            ).fetchone()
            if row is not None:
                existing_id = int(row["id"])

        if existing_id is not None:
            conn.execute(
                """
                UPDATE memory_atoms
                SET atom_key = COALESCE(?, atom_key),
                    title = ?,
                    content = ?,
                    kind = ?,
                    state = ?,
                    domains = ?,
                    entity_ids = ?,
                    sensitivity_tier = ?,
                    confidence = ?,
                    importance = ?,
                    occurred_at = ?,
                    valid_until = ?,
                    source_event_ids = ?,
                    superseded_by_id = ?,
                    metadata_json = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (
                    atom_key,
                    atom.get("title", ""),
                    atom["content"],
                    kind,
                    state,
                    json.dumps(domains, ensure_ascii=False),
                    json.dumps(entity_ids),
                    tier,
                    float(atom.get("confidence", 0.8)),
                    float(atom.get("importance", 1.0)),
                    occurred_at,
                    atom.get("valid_until"),
                    json.dumps(source_event_ids),
                    atom.get("superseded_by_id"),
                    json.dumps(atom.get("metadata_json") or {}, ensure_ascii=False),
                    now,
                    existing_id,
                ),
            )
            conn.commit()
            return existing_id

        cur = conn.execute(
            """
            INSERT INTO memory_atoms
                (atom_key, title, content, kind, state, domains, entity_ids,
                 sensitivity_tier, confidence, importance, occurred_at, valid_until,
                 source_event_ids, superseded_by_id, metadata_json, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                atom_key,
                atom.get("title", ""),
                atom["content"],
                kind,
                state,
                json.dumps(domains, ensure_ascii=False),
                json.dumps(entity_ids),
                tier,
                float(atom.get("confidence", 0.8)),
                float(atom.get("importance", 1.0)),
                occurred_at,
                atom.get("valid_until"),
                json.dumps(source_event_ids),
                atom.get("superseded_by_id"),
                json.dumps(atom.get("metadata_json") or {}, ensure_ascii=False),
                now,
                now,
            ),
        )
        conn.commit()
        assert cur.lastrowid is not None
        return int(cur.lastrowid)

    def get_memory_atom(self, atom_id: int) -> dict[str, Any] | None:
        conn = self._require_conn()
        row = conn.execute(
            "SELECT * FROM memory_atoms WHERE id = ?",
            (int(atom_id),),
        ).fetchone()
        return self._row_to_atom(row) if row is not None else None

    def mark_atom_superseded(
        self,
        old_atom_id: int,
        new_atom_id: int,
        new_state: str = "superseded",
    ) -> None:
        _validate_state(new_state)
        conn = self._require_conn()
        conn.execute(
            """
            UPDATE memory_atoms
            SET state = ?, superseded_by_id = ?, updated_at = ?
            WHERE id = ?
            """,
            (new_state, int(new_atom_id), _utc_now_iso(), int(old_atom_id)),
        )
        conn.commit()

    def query_memory_atoms(
        self,
        allowed_tiers: list[str],
        domains: list[str] | None = None,
        entity_ids: list[int] | None = None,
        kinds: list[str] | None = None,
        states: list[str] | None = None,
        time_from: str | None = None,
        time_to: str | None = None,
        query: str = "",
        limit: int = 30,
    ) -> list[dict[str, Any]]:
        tiers = _validate_tiers(allowed_tiers)
        if not tiers:
            return []
        conn = self._require_conn()
        clauses: list[str] = []
        params: list[Any] = []

        tier_ph = ",".join("?" for _ in tiers)
        clauses.append(f"sensitivity_tier IN ({tier_ph})")
        params.extend(tiers)

        if domains is not None:
            if not domains:
                return []
            dom_ph = ",".join("?" for _ in domains)
            clauses.append(
                f"EXISTS (SELECT 1 FROM json_each(memory_atoms.domains) WHERE value IN ({dom_ph}))"
            )
            params.extend(domains)

        if entity_ids is not None:
            if not entity_ids:
                return []
            int_eids = [int(i) for i in entity_ids]
            eid_ph = ",".join("?" for _ in int_eids)
            clauses.append(
                f"EXISTS (SELECT 1 FROM json_each(memory_atoms.entity_ids) WHERE CAST(value AS INTEGER) IN ({eid_ph}))"
            )
            params.extend(int_eids)

        if kinds is not None:
            if not kinds:
                return []
            for k in kinds:
                _validate_kind(k)
            k_ph = ",".join("?" for _ in kinds)
            clauses.append(f"kind IN ({k_ph})")
            params.extend(kinds)

        if states is not None:
            if not states:
                return []
            for s in states:
                _validate_state(s)
            s_ph = ",".join("?" for _ in states)
            clauses.append(f"state IN ({s_ph})")
            params.extend(states)

        if time_from:
            clauses.append("occurred_at >= ?")
            params.append(time_from)

        if time_to:
            next_day = _next_day_iso(time_to)
            if next_day is not None:
                clauses.append("occurred_at < ?")
                params.append(next_day)
            else:
                clauses.append("occurred_at <= ?")
                params.append(time_to)

        if query and query.strip():
            for term in query.strip().split():
                like = f"%{term.lower()}%"
                clauses.append("(LOWER(title) LIKE ? OR LOWER(content) LIKE ?)")
                params.extend([like, like])

        where_sql = " AND ".join(clauses)
        sql = f"""
            SELECT * FROM memory_atoms
            WHERE {where_sql}
            ORDER BY
                CASE WHEN kind = 'profile_rule' THEN 0 ELSE 1 END ASC,
                importance DESC,
                occurred_at DESC,
                id DESC
            LIMIT ?
        """
        params.append(int(limit))
        rows = conn.execute(sql, params).fetchall()
        return [self._row_to_atom(r) for r in rows]

    # --- Compiled Dossiers ---

    @staticmethod
    def _row_to_dossier(row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["structured_json"] = json.loads(d.get("structured_json") or "{}")
        d["source_atom_ids"] = [
            int(x) for x in json.loads(d.get("source_atom_ids") or "[]")
        ]
        d["version"] = int(d["version"])
        d["is_dirty"] = bool(d["is_dirty"])
        return d

    def mark_dossier_dirty(
        self,
        dossier_key: str,
        max_tier: str,
        dossier_type: str,
        title: str,
        domain_code: str = "",
        entity_id: int | None = None,
        period_label: str = "",
    ) -> None:
        tier_rank(max_tier)
        conn = self._require_conn()
        now = _utc_now_iso()
        conn.execute(
            """
            INSERT INTO compiled_dossiers
                (dossier_key, max_tier, dossier_type, title, domain_code,
                 entity_id, period_label, is_dirty, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
            ON CONFLICT(dossier_key, max_tier) DO UPDATE SET
                dossier_type = CASE WHEN excluded.dossier_type <> '' THEN excluded.dossier_type ELSE compiled_dossiers.dossier_type END,
                title = CASE WHEN excluded.title <> '' THEN excluded.title ELSE compiled_dossiers.title END,
                domain_code = CASE WHEN excluded.domain_code <> '' THEN excluded.domain_code ELSE compiled_dossiers.domain_code END,
                entity_id = COALESCE(excluded.entity_id, compiled_dossiers.entity_id),
                period_label = CASE WHEN excluded.period_label <> '' THEN excluded.period_label ELSE compiled_dossiers.period_label END,
                is_dirty = 1,
                updated_at = excluded.updated_at
            """,
            (
                dossier_key,
                max_tier,
                dossier_type,
                title,
                domain_code,
                entity_id,
                period_label,
                now,
                now,
            ),
        )
        conn.commit()

    def list_dirty_dossiers(self, limit: int = 50) -> list[dict[str, Any]]:
        conn = self._require_conn()
        rows = conn.execute(
            """
            SELECT * FROM compiled_dossiers
            WHERE is_dirty = 1
            ORDER BY updated_at ASC, dossier_key ASC, max_tier ASC
            LIMIT ?
            """,
            (int(limit),),
        ).fetchall()
        return [self._row_to_dossier(r) for r in rows]

    def save_compiled_dossier(
        self,
        dossier_key: str,
        max_tier: str,
        summary_md: str,
        structured_json: dict[str, Any],
        source_atom_ids: list[int],
    ) -> dict[str, Any]:
        tier_rank(max_tier)
        conn = self._require_conn()
        now = _utc_now_iso()
        atom_ids = [int(i) for i in source_atom_ids]
        conn.execute(
            """
            INSERT INTO compiled_dossiers
                (dossier_key, max_tier, dossier_type, title, summary_md,
                 structured_json, source_atom_ids, version, is_dirty,
                 compiled_at, created_at, updated_at)
            VALUES (?, ?, 'domain', ?, ?, ?, ?, 1, 0, ?, ?, ?)
            ON CONFLICT(dossier_key, max_tier) DO UPDATE SET
                summary_md = excluded.summary_md,
                structured_json = excluded.structured_json,
                source_atom_ids = excluded.source_atom_ids,
                version = compiled_dossiers.version + 1,
                is_dirty = 0,
                compiled_at = excluded.compiled_at,
                updated_at = excluded.updated_at
            """,
            (
                dossier_key,
                max_tier,
                dossier_key,
                summary_md,
                json.dumps(structured_json or {}, ensure_ascii=False),
                json.dumps(atom_ids),
                now,
                now,
                now,
            ),
        )
        conn.commit()
        row = conn.execute(
            "SELECT * FROM compiled_dossiers WHERE dossier_key = ? AND max_tier = ?",
            (dossier_key, max_tier),
        ).fetchone()
        assert row is not None
        return self._row_to_dossier(row)

    def get_dossier(
        self,
        dossier_key: str,
        allowed_tiers: list[str],
    ) -> dict[str, Any] | None:
        tiers = _validate_tiers(allowed_tiers)
        if not tiers:
            return None
        conn = self._require_conn()
        tier_ph = ",".join("?" for _ in tiers)
        rows = conn.execute(
            f"""
            SELECT * FROM compiled_dossiers
            WHERE dossier_key = ? AND max_tier IN ({tier_ph})
            """,
            (dossier_key, *tiers),
        ).fetchall()
        if not rows:
            return None
        dossiers = [self._row_to_dossier(r) for r in rows]
        return max(dossiers, key=_dossier_rank_key)

    def search_dossiers(
        self,
        allowed_tiers: list[str],
        domains: list[str] | None = None,
        query: str = "",
        limit: int = 5,
    ) -> list[dict[str, Any]]:
        tiers = _validate_tiers(allowed_tiers)
        if not tiers:
            return []
        if domains is not None and len(domains) == 0:
            return []
        conn = self._require_conn()
        clauses: list[str] = []
        params: list[Any] = []

        tier_ph = ",".join("?" for _ in tiers)
        clauses.append(f"max_tier IN ({tier_ph})")
        params.extend(tiers)

        if domains is not None:
            dom_ph = ",".join("?" for _ in domains)
            clauses.append(
                f"(domain_code IN ({dom_ph}) OR (dossier_type = 'self_profile' AND domain_code = ''))"
            )
            params.extend(domains)

        if query and query.strip():
            for term in query.strip().split():
                like = f"%{term.lower()}%"
                clauses.append(
                    "(LOWER(title) LIKE ? OR LOWER(summary_md) LIKE ? OR LOWER(dossier_key) LIKE ?)"
                )
                params.extend([like, like, like])

        where_sql = " AND ".join(clauses)
        rows = conn.execute(
            f"SELECT * FROM compiled_dossiers WHERE {where_sql}",
            params,
        ).fetchall()
        dossiers = [self._row_to_dossier(r) for r in rows]
        return _select_highest_dossiers(dossiers, limit=int(limit))

    def list_all_dossiers(
        self,
        allowed_tiers: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        conn = self._require_conn()
        if allowed_tiers is not None:
            tiers = _validate_tiers(allowed_tiers)
            if not tiers:
                return []
            tier_ph = ",".join("?" for _ in tiers)
            rows = conn.execute(
                f"""
                SELECT * FROM compiled_dossiers
                WHERE max_tier IN ({tier_ph})
                ORDER BY dossier_key ASC, max_tier ASC
                """,
                tiers,
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM compiled_dossiers ORDER BY dossier_key ASC, max_tier ASC"
            ).fetchall()
        return [self._row_to_dossier(r) for r in rows]

    # --- Caller Profiles ---

    @staticmethod
    def _row_to_profile(row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["allowed_tiers"] = json.loads(d.get("allowed_tiers") or '["public"]')
        d["allowed_domains"] = json.loads(d.get("allowed_domains") or "[]")
        d["allow_financial_sql"] = bool(d["allow_financial_sql"])
        d["can_write"] = bool(d["can_write"])
        d["is_active"] = bool(d["is_active"])
        d["metadata_json"] = json.loads(d.get("metadata_json") or "{}")
        return d

    def upsert_caller_profile(self, profile: dict[str, Any]) -> None:
        conn = self._require_conn()
        raw_tiers = profile.get("allowed_tiers")
        allowed_tiers = _validate_tiers(list(raw_tiers) if raw_tiers is not None else ["public"])
        allowed_domains = _merge_unique_str_list(
            [],
            list(profile.get("allowed_domains") or []),
        )
        token_hash = profile.get("token_hash")
        if not token_hash and profile.get("raw_token"):
            token_hash = hash_token(str(profile["raw_token"]))
        if not token_hash:
            raise ValueError("caller_profile requires token_hash")
        now = _utc_now_iso()
        conn.execute(
            """
            INSERT INTO caller_profiles
                (profile_id, display_name, token_hash, allowed_tiers, allowed_domains,
                 allow_financial_sql, can_write, is_active, metadata_json, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(profile_id) DO UPDATE SET
                display_name = excluded.display_name,
                token_hash = excluded.token_hash,
                allowed_tiers = excluded.allowed_tiers,
                allowed_domains = excluded.allowed_domains,
                allow_financial_sql = excluded.allow_financial_sql,
                can_write = excluded.can_write,
                is_active = excluded.is_active,
                metadata_json = excluded.metadata_json,
                updated_at = excluded.updated_at
            """,
            (
                profile["profile_id"],
                profile.get("display_name", ""),
                str(token_hash),
                json.dumps(allowed_tiers),
                json.dumps(allowed_domains, ensure_ascii=False),
                1 if profile.get("allow_financial_sql", False) else 0,
                1 if profile.get("can_write", False) else 0,
                1 if profile.get("is_active", True) else 0,
                json.dumps(profile.get("metadata_json") or {}, ensure_ascii=False),
                now,
                now,
            ),
        )
        conn.commit()

    def get_caller_profile(self, profile_id: str) -> dict[str, Any] | None:
        conn = self._require_conn()
        row = conn.execute(
            "SELECT * FROM caller_profiles WHERE profile_id = ?",
            (profile_id,),
        ).fetchone()
        return self._row_to_profile(row) if row is not None else None

    def authenticate_token(self, raw_token: str) -> dict[str, Any] | None:
        if not raw_token:
            return None
        digest = hash_token(raw_token)
        conn = self._require_conn()
        row = conn.execute(
            "SELECT * FROM caller_profiles WHERE token_hash = ? AND is_active = 1",
            (digest,),
        ).fetchone()
        if row is None:
            return None
        if not hmac.compare_digest(str(row["token_hash"]), digest):
            return None
        return self._row_to_profile(row)

    # --- Stats ---

    def get_stats(self) -> dict[str, int]:
        conn = self._require_conn()
        stats: dict[str, int] = {}
        for table in _STATS_TABLES:
            row = conn.execute(f"SELECT COUNT(*) AS cnt FROM {table}").fetchone()
            stats[table] = int(row["cnt"]) if row is not None else 0
        return stats


class PgMemoryCoreStore(MemoryCoreStore):
    """PostgreSQL 18.3 production store implementing the full MemoryCoreStore contract."""

    backend = "postgresql"

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        self._conn: Any = None
        self._lock = threading.RLock()

    def _connect(self) -> Any:
        import psycopg2

        if self._conn is None or self._conn.closed:
            self._conn = psycopg2.connect(self.dsn)
        return self._conn

    def _safe_rollback(self, conn: Any) -> None:
        try:
            if not conn.closed:
                conn.rollback()
        except Exception:
            try:
                conn.close()
            except Exception:
                pass
            if self._conn is conn:
                self._conn = None

    @contextmanager
    def _read_cursor(self) -> Iterator[Any]:
        from psycopg2.extras import RealDictCursor

        with self._lock:
            conn = self._connect()
            try:
                with conn.cursor(cursor_factory=RealDictCursor) as cur:
                    yield cur
            finally:
                self._safe_rollback(conn)

    @contextmanager
    def _write_cursor(self, *, dict_cursor: bool = False) -> Iterator[Any]:
        from psycopg2.extras import RealDictCursor

        with self._lock:
            conn = self._connect()
            factory = RealDictCursor if dict_cursor else None
            try:
                with conn.cursor(cursor_factory=factory) as cur:
                    yield cur
                conn.commit()
            except Exception:
                self._safe_rollback(conn)
                raise

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                if not self._conn.closed:
                    self._conn.close()
                self._conn = None

    def _ensure_database_exists(self) -> str:
        import psycopg2
        from psycopg2 import sql

        parsed = urlparse(self.dsn)
        dbname = (parsed.path or "/personal_memory").lstrip("/") or "personal_memory"
        maint_dsn = urlunparse(parsed._replace(path="/postgres"))
        maint_conn = psycopg2.connect(maint_dsn)
        try:
            maint_conn.autocommit = True
            with maint_conn.cursor() as cur:
                cur.execute(
                    "SELECT 1 FROM pg_database WHERE datname = %s",
                    (dbname,),
                )
                if cur.fetchone() is None:
                    cur.execute(
                        sql.SQL("CREATE DATABASE {}").format(sql.Identifier(dbname))
                    )
        finally:
            maint_conn.close()
        return dbname

    def init_schema(self) -> dict[str, Any]:
        import psycopg2

        dbname = self._ensure_database_exists()
        has_pgvector = False
        with self._write_cursor() as cur:
            cur.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")

            # Optional pgvector auto-detection via savepoint
            cur.execute("SAVEPOINT sp_pgvector")
            try:
                cur.execute("CREATE EXTENSION IF NOT EXISTS vector")
                has_pgvector = True
                cur.execute("RELEASE SAVEPOINT sp_pgvector")
            except psycopg2.Error:
                cur.execute("ROLLBACK TO SAVEPOINT sp_pgvector")
                cur.execute("RELEASE SAVEPOINT sp_pgvector")
                has_pgvector = False

            cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS domains (
                        code TEXT PRIMARY KEY,
                        name TEXT NOT NULL,
                        description TEXT NOT NULL DEFAULT '',
                        parent_code TEXT,
                        sort_order INTEGER NOT NULL DEFAULT 100,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );

                    CREATE TABLE IF NOT EXISTS sources (
                        source_id TEXT PRIMARY KEY,
                        source_type TEXT NOT NULL,
                        display_name TEXT NOT NULL DEFAULT '',
                        default_tier TEXT NOT NULL DEFAULT 'personal',
                        config_json JSONB NOT NULL DEFAULT '{}'::jsonb,
                        cursor_json JSONB NOT NULL DEFAULT '{}'::jsonb,
                        last_synced_at TIMESTAMPTZ,
                        status TEXT NOT NULL DEFAULT 'active',
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );

                    CREATE TABLE IF NOT EXISTS raw_events (
                        id BIGSERIAL PRIMARY KEY,
                        source_id TEXT NOT NULL DEFAULT '',
                        source_type TEXT NOT NULL DEFAULT '',
                        external_id TEXT NOT NULL DEFAULT '',
                        title TEXT NOT NULL DEFAULT '',
                        content_text TEXT NOT NULL DEFAULT '',
                        participants TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
                        metadata_json JSONB NOT NULL DEFAULT '{}'::jsonb,
                        occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        sensitivity_tier TEXT NOT NULL DEFAULT 'personal',
                        dedup_hash TEXT NOT NULL UNIQUE,
                        extract_status TEXT NOT NULL DEFAULT 'pending',
                        extract_error TEXT NOT NULL DEFAULT '',
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );
                    CREATE INDEX IF NOT EXISTS idx_raw_events_status_tier
                        ON raw_events (extract_status, sensitivity_tier, occurred_at);
                    CREATE INDEX IF NOT EXISTS idx_raw_events_source
                        ON raw_events (source_id, occurred_at DESC);
                    CREATE INDEX IF NOT EXISTS idx_raw_events_content_trgm
                        ON raw_events USING gin (content_text gin_trgm_ops);

                    CREATE TABLE IF NOT EXISTS fact_transactions (
                        id BIGSERIAL PRIMARY KEY,
                        source_id TEXT NOT NULL DEFAULT '',
                        provider TEXT NOT NULL DEFAULT '',
                        account_label TEXT NOT NULL DEFAULT '',
                        external_tx_id TEXT NOT NULL DEFAULT '',
                        occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        direction TEXT NOT NULL DEFAULT 'out',
                        amount_cents BIGINT NOT NULL,
                        currency TEXT NOT NULL DEFAULT 'CNY',
                        counterparty TEXT NOT NULL DEFAULT '',
                        memo TEXT NOT NULL DEFAULT '',
                        raw_category TEXT NOT NULL DEFAULT '',
                        tx_nature TEXT NOT NULL DEFAULT 'expense',
                        category_l1 TEXT NOT NULL DEFAULT '未分类',
                        category_l2 TEXT NOT NULL DEFAULT '',
                        payment_method TEXT NOT NULL DEFAULT '',
                        status TEXT NOT NULL DEFAULT 'completed',
                        exclude_from_totals BOOLEAN NOT NULL DEFAULT FALSE,
                        reconciled_with_id BIGINT,
                        entity_id BIGINT,
                        sensitivity_tier TEXT NOT NULL DEFAULT 'vault',
                        dedup_hash TEXT NOT NULL UNIQUE,
                        raw_payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );
                    CREATE INDEX IF NOT EXISTS idx_tx_occurred_currency
                        ON fact_transactions (occurred_at DESC, currency);
                    CREATE INDEX IF NOT EXISTS idx_tx_provider_dir
                        ON fact_transactions (provider, direction, exclude_from_totals);
                    CREATE INDEX IF NOT EXISTS idx_tx_category
                        ON fact_transactions (category_l1, currency);
                    CREATE INDEX IF NOT EXISTS idx_tx_counterparty_trgm
                        ON fact_transactions USING gin (counterparty gin_trgm_ops);

                    CREATE TABLE IF NOT EXISTS kg_nodes (
                        id BIGSERIAL PRIMARY KEY,
                        node_type TEXT NOT NULL,
                        canonical_name TEXT NOT NULL,
                        aliases TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
                        summary TEXT NOT NULL DEFAULT '',
                        tier_summaries JSONB NOT NULL DEFAULT '{}'::jsonb,
                        attributes_json JSONB NOT NULL DEFAULT '{}'::jsonb,
                        sensitivity_tier TEXT NOT NULL DEFAULT 'personal',
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        UNIQUE (node_type, canonical_name)
                    );
                    CREATE INDEX IF NOT EXISTS idx_kg_nodes_tier
                        ON kg_nodes (sensitivity_tier);
                    CREATE INDEX IF NOT EXISTS idx_kg_nodes_name_trgm
                        ON kg_nodes USING gin (canonical_name gin_trgm_ops);

                    CREATE TABLE IF NOT EXISTS kg_edges (
                        id BIGSERIAL PRIMARY KEY,
                        src_node_id BIGINT NOT NULL,
                        dst_node_id BIGINT NOT NULL,
                        relation_type TEXT NOT NULL,
                        description TEXT NOT NULL DEFAULT '',
                        weight DOUBLE PRECISION NOT NULL DEFAULT 1.0,
                        sensitivity_tier TEXT NOT NULL DEFAULT 'personal',
                        source_atom_id BIGINT,
                        metadata_json JSONB NOT NULL DEFAULT '{}'::jsonb,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        UNIQUE (src_node_id, dst_node_id, relation_type)
                    );
                    CREATE INDEX IF NOT EXISTS idx_kg_edges_src ON kg_edges (src_node_id);
                    CREATE INDEX IF NOT EXISTS idx_kg_edges_dst ON kg_edges (dst_node_id);
                    CREATE INDEX IF NOT EXISTS idx_kg_edges_tier ON kg_edges (sensitivity_tier);

                    CREATE TABLE IF NOT EXISTS memory_atoms (
                        id BIGSERIAL PRIMARY KEY,
                        atom_key TEXT UNIQUE,
                        title TEXT NOT NULL DEFAULT '',
                        content TEXT NOT NULL,
                        kind TEXT NOT NULL DEFAULT 'fact',
                        state TEXT NOT NULL DEFAULT 'active',
                        domains TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
                        entity_ids BIGINT[] NOT NULL DEFAULT ARRAY[]::BIGINT[],
                        sensitivity_tier TEXT NOT NULL DEFAULT 'personal',
                        confidence DOUBLE PRECISION NOT NULL DEFAULT 0.8,
                        importance DOUBLE PRECISION NOT NULL DEFAULT 1.0,
                        occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        valid_until TIMESTAMPTZ,
                        source_event_ids BIGINT[] NOT NULL DEFAULT ARRAY[]::BIGINT[],
                        superseded_by_id BIGINT,
                        metadata_json JSONB NOT NULL DEFAULT '{}'::jsonb,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );
                    CREATE INDEX IF NOT EXISTS idx_atoms_tier_state
                        ON memory_atoms (sensitivity_tier, state, kind);
                    CREATE INDEX IF NOT EXISTS idx_atoms_domains_gin
                        ON memory_atoms USING gin (domains);
                    CREATE INDEX IF NOT EXISTS idx_atoms_entities_gin
                        ON memory_atoms USING gin (entity_ids);
                    CREATE INDEX IF NOT EXISTS idx_atoms_occurred
                        ON memory_atoms (occurred_at DESC);
                    CREATE INDEX IF NOT EXISTS idx_atoms_content_trgm
                        ON memory_atoms USING gin (content gin_trgm_ops);

                    CREATE TABLE IF NOT EXISTS compiled_dossiers (
                        dossier_key TEXT NOT NULL,
                        max_tier TEXT NOT NULL,
                        dossier_type TEXT NOT NULL DEFAULT 'domain',
                        title TEXT NOT NULL DEFAULT '',
                        domain_code TEXT NOT NULL DEFAULT '',
                        entity_id BIGINT,
                        period_label TEXT NOT NULL DEFAULT '',
                        summary_md TEXT NOT NULL DEFAULT '',
                        structured_json JSONB NOT NULL DEFAULT '{}'::jsonb,
                        source_atom_ids BIGINT[] NOT NULL DEFAULT ARRAY[]::BIGINT[],
                        version INTEGER NOT NULL DEFAULT 0,
                        is_dirty BOOLEAN NOT NULL DEFAULT TRUE,
                        compiled_at TIMESTAMPTZ,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        PRIMARY KEY (dossier_key, max_tier)
                    );
                    CREATE INDEX IF NOT EXISTS idx_dossiers_dirty
                        ON compiled_dossiers (is_dirty, updated_at);
                    CREATE INDEX IF NOT EXISTS idx_dossiers_domain_tier
                        ON compiled_dossiers (domain_code, max_tier);

                    CREATE TABLE IF NOT EXISTS caller_profiles (
                        profile_id TEXT PRIMARY KEY,
                        display_name TEXT NOT NULL DEFAULT '',
                        token_hash TEXT NOT NULL UNIQUE,
                        allowed_tiers TEXT[] NOT NULL DEFAULT ARRAY['public']::TEXT[],
                        allowed_domains TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
                        allow_financial_sql BOOLEAN NOT NULL DEFAULT FALSE,
                        can_write BOOLEAN NOT NULL DEFAULT FALSE,
                        is_active BOOLEAN NOT NULL DEFAULT TRUE,
                        metadata_json JSONB NOT NULL DEFAULT '{}'::jsonb,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );
                    """
                )

            for dom in DEFAULT_DOMAINS:
                cur.execute(
                    """
                    INSERT INTO domains (code, name, description, parent_code, sort_order)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (code) DO NOTHING
                    """,
                    (
                        dom["code"],
                        dom["name"],
                        dom["description"],
                        dom["parent_code"],
                        dom["sort_order"],
                    ),
                )

        return {
            "backend": self.backend,
            "database": dbname,
            "pg_trgm": True,
            "pgvector": has_pgvector,
            "tables": len(_STATS_TABLES),
            "domains_seeded": len(DEFAULT_DOMAINS),
        }

    # --- Row normalizers ---

    @staticmethod
    def _norm_row(row: dict[str, Any]) -> dict[str, Any]:
        d = dict(row)
        for ts_col in ("created_at", "updated_at", "occurred_at", "valid_until", "compiled_at", "last_synced_at"):
            if ts_col in d and d[ts_col] is not None:
                d[ts_col] = _iso_or_none(d[ts_col])
        return d

    # --- Domains ---

    def list_domains(self) -> list[dict[str, Any]]:
        with self._read_cursor() as cur:
            cur.execute("SELECT * FROM domains ORDER BY sort_order ASC, code ASC")
            return [self._norm_row(r) for r in cur.fetchall()]

    def upsert_domain(
        self,
        code: str,
        name: str,
        description: str = "",
        parent_code: str | None = None,
        sort_order: int = 100,
    ) -> None:
        with self._write_cursor() as cur:
            cur.execute(
                """
                INSERT INTO domains (code, name, description, parent_code, sort_order)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (code) DO UPDATE SET
                    name = EXCLUDED.name,
                    description = EXCLUDED.description,
                    parent_code = EXCLUDED.parent_code,
                    sort_order = EXCLUDED.sort_order,
                    updated_at = NOW()
                """,
                (code, name, description, parent_code, int(sort_order)),
            )

    # --- Sources ---

    def upsert_source(self, source: dict[str, Any]) -> None:
        from psycopg2.extras import Json

        default_tier = source.get("default_tier", "personal")
        tier_rank(default_tier)
        with self._write_cursor() as cur:
            cur.execute(
                """
                INSERT INTO sources
                    (source_id, source_type, display_name, default_tier,
                     config_json, cursor_json, last_synced_at, status)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (source_id) DO UPDATE SET
                    source_type = EXCLUDED.source_type,
                    display_name = EXCLUDED.display_name,
                    default_tier = EXCLUDED.default_tier,
                    config_json = EXCLUDED.config_json,
                    cursor_json = EXCLUDED.cursor_json,
                    last_synced_at = EXCLUDED.last_synced_at,
                    status = EXCLUDED.status,
                    updated_at = NOW()
                """,
                (
                    source["source_id"],
                    source.get("source_type", ""),
                    source.get("display_name", ""),
                    default_tier,
                    Json(source.get("config_json") or {}),
                    Json(source.get("cursor_json") or {}),
                    source.get("last_synced_at"),
                    source.get("status", "active"),
                ),
            )

    def get_source(self, source_id: str) -> dict[str, Any] | None:
        with self._read_cursor() as cur:
            cur.execute("SELECT * FROM sources WHERE source_id = %s", (source_id,))
            row = cur.fetchone()
            return self._norm_row(row) if row is not None else None

    def list_sources(self) -> list[dict[str, Any]]:
        with self._read_cursor() as cur:
            cur.execute("SELECT * FROM sources ORDER BY source_id ASC")
            return [self._norm_row(r) for r in cur.fetchall()]

    # --- Raw Events ---

    def insert_raw_events(self, events: list[dict[str, Any]]) -> dict[str, Any]:
        from psycopg2.extras import Json

        now = _utc_now_iso()
        inserted = 0
        skipped = 0
        ids: list[int] = []
        with self._write_cursor() as cur:
            for ev in events:
                tier = ev.get("sensitivity_tier", "personal")
                tier_rank(tier)
                dedup_hash = ev.get("dedup_hash") or _compute_event_dedup_hash(ev)
                cur.execute(
                    """
                    INSERT INTO raw_events
                        (source_id, source_type, external_id, title, content_text,
                         participants, metadata_json, occurred_at, sensitivity_tier,
                         dedup_hash, extract_status, extract_error)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (dedup_hash) DO NOTHING
                    RETURNING id
                    """,
                    (
                        ev.get("source_id", ""),
                        ev.get("source_type", ""),
                        ev.get("external_id", ""),
                        ev.get("title", ""),
                        ev.get("content_text", ""),
                        list(ev.get("participants") or []),
                        Json(ev.get("metadata_json") or {}),
                        ev.get("occurred_at") or now,
                        tier,
                        dedup_hash,
                        ev.get("extract_status", "pending"),
                        ev.get("extract_error", ""),
                    ),
                )
                row = cur.fetchone()
                if row is not None:
                    inserted += 1
                    ids.append(int(row[0]))
                else:
                    skipped += 1
        return {"inserted": inserted, "skipped": skipped, "ids": ids}

    def get_raw_event_by_dedup_hash(self, dedup_hash: str) -> dict[str, Any] | None:
        with self._read_cursor() as cur:
            cur.execute(
                "SELECT * FROM raw_events WHERE dedup_hash = %s",
                (str(dedup_hash),),
            )
            row = cur.fetchone()
            return self._norm_row(row) if row is not None else None

    def list_raw_events(
        self,
        extract_status: str | None = None,
        allowed_tiers: list[str] | None = None,
        ids: list[int] | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if extract_status is not None:
            clauses.append("extract_status = %s")
            params.append(extract_status)
        if allowed_tiers is not None:
            tiers = _validate_tiers(allowed_tiers)
            if not tiers:
                return []
            clauses.append("sensitivity_tier = ANY(%s)")
            params.append(tiers)
        if ids is not None:
            if not ids:
                return []
            clauses.append("id = ANY(%s)")
            params.append([int(i) for i in ids])

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(int(limit))
        with self._read_cursor() as cur:
            cur.execute(
                f"SELECT * FROM raw_events {where_sql} ORDER BY occurred_at ASC, id ASC LIMIT %s",
                params,
            )
            return [self._norm_row(r) for r in cur.fetchall()]

    def update_raw_event_status(
        self,
        event_id: int,
        status: str,
        error: str = "",
    ) -> None:
        with self._write_cursor() as cur:
            cur.execute(
                """
                UPDATE raw_events
                SET extract_status = %s, extract_error = %s, updated_at = NOW()
                WHERE id = %s
                """,
                (status, error, int(event_id)),
            )

    # --- Transactions ---

    def insert_transactions(self, rows: list[dict[str, Any]]) -> dict[str, Any]:
        from psycopg2.extras import Json

        now = _utc_now_iso()
        inserted = 0
        skipped = 0
        ids: list[int] = []
        with self._write_cursor() as cur:
            for row in rows:
                amount_cents = _validate_amount_cents(row["amount_cents"])
                tier = row.get("sensitivity_tier", "vault")
                tier_rank(tier)
                dedup_hash = row.get("dedup_hash") or _compute_tx_dedup_hash(row)
                cur.execute(
                    """
                    INSERT INTO fact_transactions
                        (source_id, provider, account_label, external_tx_id, occurred_at,
                         direction, amount_cents, currency, counterparty, memo, raw_category,
                         tx_nature, category_l1, category_l2, payment_method, status,
                         exclude_from_totals, reconciled_with_id, entity_id,
                         sensitivity_tier, dedup_hash, raw_payload_json)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (dedup_hash) DO NOTHING
                    RETURNING id
                    """,
                    (
                        row.get("source_id", ""),
                        row.get("provider", ""),
                        row.get("account_label", ""),
                        row.get("external_tx_id", ""),
                        row.get("occurred_at") or now,
                        row.get("direction", "out"),
                        amount_cents,
                        (row.get("currency") or "CNY").upper(),
                        row.get("counterparty", ""),
                        row.get("memo", ""),
                        row.get("raw_category", ""),
                        row.get("tx_nature", "expense"),
                        row.get("category_l1", "未分类"),
                        row.get("category_l2", ""),
                        row.get("payment_method", ""),
                        row.get("status", "completed"),
                        bool(row.get("exclude_from_totals", False)),
                        row.get("reconciled_with_id"),
                        row.get("entity_id"),
                        tier,
                        dedup_hash,
                        Json(row.get("raw_payload_json") or {}),
                    ),
                )
                res = cur.fetchone()
                if res is not None:
                    inserted += 1
                    ids.append(int(res[0]))
                else:
                    skipped += 1
        return {"inserted": inserted, "skipped": skipped, "ids": ids}

    def _build_tx_where_pg(
        self,
        *,
        date_from: str | None = None,
        date_to: str | None = None,
        provider: str | None = None,
        direction: str | None = None,
        category_l1: str | None = None,
        counterparty: str | None = None,
        currency: str | None = None,
        include_excluded: bool = False,
        allowed_tiers: list[str] | None = None,
    ) -> tuple[str, list[Any]] | None:
        clauses: list[str] = []
        params: list[Any] = []
        if allowed_tiers is not None:
            tiers = _validate_tiers(allowed_tiers)
            if not tiers:
                return None
            clauses.append("sensitivity_tier = ANY(%s)")
            params.append(tiers)
        if not include_excluded:
            clauses.append("exclude_from_totals = FALSE")
        if date_from:
            clauses.append("occurred_at >= %s::timestamptz")
            params.append(date_from)
        if date_to:
            next_day = _next_day_iso(date_to)
            if next_day is not None:
                clauses.append("occurred_at < %s::timestamptz")
                params.append(next_day)
            else:
                clauses.append("occurred_at <= %s::timestamptz")
                params.append(date_to)
        if provider:
            clauses.append("provider = %s")
            params.append(provider)
        if direction:
            clauses.append("direction = %s")
            params.append(direction)
        if category_l1:
            clauses.append("category_l1 = %s")
            params.append(category_l1)
        if counterparty:
            clauses.append("counterparty ILIKE %s")
            params.append(f"%{counterparty}%")
        if currency:
            clauses.append("currency = %s")
            params.append(currency.upper())
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        return where_sql, params

    def list_transactions(
        self,
        date_from: str | None = None,
        date_to: str | None = None,
        provider: str | None = None,
        direction: str | None = None,
        category_l1: str | None = None,
        counterparty: str | None = None,
        currency: str | None = None,
        include_excluded: bool = False,
        limit: int = 500,
        allowed_tiers: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        built = self._build_tx_where_pg(
            date_from=date_from,
            date_to=date_to,
            provider=provider,
            direction=direction,
            category_l1=category_l1,
            counterparty=counterparty,
            currency=currency,
            include_excluded=include_excluded,
            allowed_tiers=allowed_tiers,
        )
        if built is None:
            return []
        where_sql, params = built
        params.append(int(limit))
        with self._read_cursor() as cur:
            cur.execute(
                f"SELECT * FROM fact_transactions {where_sql} ORDER BY occurred_at DESC, id DESC LIMIT %s",
                params,
            )
            results: list[dict[str, Any]] = []
            for r in cur.fetchall():
                d = self._norm_row(r)
                d["amount_cents"] = int(d["amount_cents"])
                d["exclude_from_totals"] = bool(d["exclude_from_totals"])
                results.append(d)
            return results

    def mark_transaction_reconciled(
        self,
        tx_id: int,
        reconciled_with_id: int,
        exclude_from_totals: bool = True,
    ) -> None:
        with self._write_cursor() as cur:
            cur.execute(
                """
                UPDATE fact_transactions
                SET reconciled_with_id = %s, exclude_from_totals = %s, updated_at = NOW()
                WHERE id = %s
                """,
                (int(reconciled_with_id), bool(exclude_from_totals), int(tx_id)),
            )

    def aggregate_transactions(
        self,
        date_from: str | None = None,
        date_to: str | None = None,
        direction: str | None = None,
        category_l1: str | None = None,
        counterparty: str | None = None,
        group_by: str = "category_l1",
        include_excluded: bool = False,
        allowed_tiers: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        if group_by not in _VALID_TX_GROUP_BY_PG:
            raise ValueError(f"Unsupported group_by {group_by!r}")
        built = self._build_tx_where_pg(
            date_from=date_from,
            date_to=date_to,
            direction=direction,
            category_l1=category_l1,
            counterparty=counterparty,
            include_excluded=include_excluded,
            allowed_tiers=allowed_tiers,
        )
        if built is None:
            return []
        where_sql, params = built
        if group_by in ("none", ""):
            select_group = "'ALL' AS group_key"
            group_by_sql = "GROUP BY currency"
            order_by_sql = "ORDER BY currency ASC, total_cents DESC"
        else:
            group_expr = _VALID_TX_GROUP_BY_PG[group_by]
            select_group = f"{group_expr} AS group_key"
            group_by_sql = f"GROUP BY currency, {group_expr}"
            order_by_sql = "ORDER BY currency ASC, total_cents DESC, group_key ASC"
        sql = f"""
            SELECT
                currency,
                {select_group},
                COUNT(*) AS tx_count,
                COALESCE(SUM(amount_cents), 0) AS total_cents
            FROM fact_transactions
            {where_sql}
            {group_by_sql}
            {order_by_sql}
        """
        with self._read_cursor() as cur:
            cur.execute(sql, params)
            return [
                {
                    "currency": str(r["currency"]),
                    "group_key": str(r["group_key"] or ""),
                    "tx_count": int(r["tx_count"]),
                    "total_cents": int(r["total_cents"]),
                }
                for r in cur.fetchall()
            ]

    # --- KG Nodes & Edges ---

    def upsert_kg_node(self, node: dict[str, Any]) -> int:
        from psycopg2.extras import Json

        node_type = _validate_node_type(node["node_type"])
        canonical_name = str(node["canonical_name"]).strip()
        if not canonical_name:
            raise ValueError("canonical_name must be non-empty")
        tier = node.get("sensitivity_tier", "personal")
        tier_rank(tier)

        with self._write_cursor(dict_cursor=True) as cur:
            cur.execute(
                "SELECT * FROM kg_nodes WHERE node_type = %s AND canonical_name = %s",
                (node_type, canonical_name),
            )
            existing = cur.fetchone()
            if existing is not None:
                new_aliases = _merge_unique_str_list(
                    list(existing["aliases"] or []),
                    list(node.get("aliases") or []),
                )
                merged_ts = {
                    **dict(existing["tier_summaries"] or {}),
                    **dict(node.get("tier_summaries") or {}),
                }
                merged_attrs = {
                    **dict(existing["attributes_json"] or {}),
                    **dict(node.get("attributes_json") or {}),
                }
                summary = (
                    node["summary"]
                    if node.get("summary") not in (None, "")
                    else existing["summary"]
                )
                new_tier = (
                    tier
                    if "sensitivity_tier" in node
                    else existing["sensitivity_tier"]
                )
                cur.execute(
                    """
                    UPDATE kg_nodes
                    SET aliases = %s, summary = %s, tier_summaries = %s,
                        attributes_json = %s, sensitivity_tier = %s, updated_at = NOW()
                    WHERE id = %s
                    """,
                    (
                        new_aliases,
                        summary,
                        Json(merged_ts),
                        Json(merged_attrs),
                        new_tier,
                        int(existing["id"]),
                    ),
                )
                return int(existing["id"])

            cur.execute(
                """
                INSERT INTO kg_nodes
                    (node_type, canonical_name, aliases, summary,
                     tier_summaries, attributes_json, sensitivity_tier)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                RETURNING id
                """,
                (
                    node_type,
                    canonical_name,
                    _merge_unique_str_list([], list(node.get("aliases") or [])),
                    node.get("summary", ""),
                    Json(dict(node.get("tier_summaries") or {})),
                    Json(dict(node.get("attributes_json") or {})),
                    tier,
                ),
            )
            row = cur.fetchone()
            assert row is not None
            return int(row["id"])

    def get_kg_nodes(
        self,
        ids: list[int] | None = None,
        allowed_tiers: list[str] | None = None,
        query: str = "",
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        validated_tiers: list[str] | None = None
        if ids is not None:
            if not ids:
                return []
            clauses.append("id = ANY(%s)")
            params.append([int(i) for i in ids])
        if allowed_tiers is not None:
            validated_tiers = _validate_tiers(allowed_tiers)
            if not validated_tiers:
                return []
            clauses.append("sensitivity_tier = ANY(%s)")
            params.append(validated_tiers)
        if query and query.strip():
            like = f"%{query.strip()}%"
            clauses.append(
                "(canonical_name ILIKE %s OR summary ILIKE %s OR array_to_string(aliases, ' ') ILIKE %s)"
            )
            params.extend([like, like, like])

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(int(limit))
        with self._read_cursor() as cur:
            cur.execute(
                f"SELECT * FROM kg_nodes {where_sql} ORDER BY id ASC LIMIT %s",
                params,
            )
            results: list[dict[str, Any]] = []
            for r in cur.fetchall():
                d = self._norm_row(r)
                d["aliases"] = list(d.get("aliases") or [])
                d["tier_summaries"] = _filter_tier_summaries(
                    dict(d.get("tier_summaries") or {}),
                    validated_tiers,
                )
                results.append(d)
            return results

    def upsert_kg_edge(self, edge: dict[str, Any]) -> int:
        from psycopg2.extras import Json

        tier = edge.get("sensitivity_tier", "personal")
        tier_rank(tier)
        src_id = int(edge["src_node_id"])
        dst_id = int(edge["dst_node_id"])
        rel = str(edge["relation_type"]).strip()
        if not rel:
            raise ValueError("relation_type must be non-empty")

        with self._write_cursor() as cur:
            cur.execute(
                """
                INSERT INTO kg_edges
                    (src_node_id, dst_node_id, relation_type, description, weight,
                     sensitivity_tier, source_atom_id, metadata_json)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (src_node_id, dst_node_id, relation_type) DO UPDATE SET
                    description = EXCLUDED.description,
                    weight = EXCLUDED.weight,
                    sensitivity_tier = EXCLUDED.sensitivity_tier,
                    source_atom_id = EXCLUDED.source_atom_id,
                    metadata_json = EXCLUDED.metadata_json,
                    updated_at = NOW()
                RETURNING id
                """,
                (
                    src_id,
                    dst_id,
                    rel,
                    edge.get("description", ""),
                    float(edge.get("weight", 1.0)),
                    tier,
                    edge.get("source_atom_id"),
                    Json(edge.get("metadata_json") or {}),
                ),
            )
            row = cur.fetchone()
            assert row is not None
            return int(row[0])

    def get_kg_edges_for_nodes(
        self,
        node_ids: list[int],
        allowed_tiers: list[str],
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        tiers = _validate_tiers(allowed_tiers)
        if not node_ids or not tiers:
            return []
        int_ids = [int(i) for i in node_ids]
        with self._read_cursor() as cur:
            cur.execute(
                """
                SELECT * FROM kg_edges
                WHERE sensitivity_tier = ANY(%s)
                  AND (src_node_id = ANY(%s) OR dst_node_id = ANY(%s))
                ORDER BY weight DESC, id DESC
                LIMIT %s
                """,
                (tiers, int_ids, int_ids, int(limit)),
            )
            results: list[dict[str, Any]] = []
            for r in cur.fetchall():
                d = self._norm_row(r)
                d["weight"] = float(d["weight"])
                results.append(d)
            return results

    # --- Memory Atoms ---

    def _norm_atom(self, row: dict[str, Any]) -> dict[str, Any]:
        d = self._norm_row(row)
        d["domains"] = list(d.get("domains") or [])
        d["entity_ids"] = [int(x) for x in (d.get("entity_ids") or [])]
        d["source_event_ids"] = [int(x) for x in (d.get("source_event_ids") or [])]
        d["confidence"] = float(d["confidence"])
        d["importance"] = float(d["importance"])
        return d

    def upsert_memory_atom(self, atom: dict[str, Any]) -> int:
        from psycopg2.extras import Json

        kind = _validate_kind(atom.get("kind", "fact"))
        state = _validate_state(atom.get("state", "active"))
        tier = atom.get("sensitivity_tier", "personal")
        tier_rank(tier)
        now = _utc_now_iso()

        raw_key = atom.get("atom_key")
        atom_key = str(raw_key).strip() if raw_key not in (None, "") else None
        domains = _merge_unique_str_list([], list(atom.get("domains") or []))
        entity_ids = [int(x) for x in (atom.get("entity_ids") or [])]
        source_event_ids = [int(x) for x in (atom.get("source_event_ids") or [])]
        occurred_at = atom.get("occurred_at") or now

        with self._write_cursor() as cur:
            if atom.get("id") is not None:
                atom_id = int(atom["id"])
                cur.execute(
                    """
                    UPDATE memory_atoms
                    SET atom_key = COALESCE(%s, atom_key),
                        title = %s,
                        content = %s,
                        kind = %s,
                        state = %s,
                        domains = %s,
                        entity_ids = %s,
                        sensitivity_tier = %s,
                        confidence = %s,
                        importance = %s,
                        occurred_at = %s,
                        valid_until = %s,
                        source_event_ids = %s,
                        superseded_by_id = %s,
                        metadata_json = %s,
                        updated_at = NOW()
                    WHERE id = %s
                    """,
                    (
                        atom_key,
                        atom.get("title", ""),
                        atom["content"],
                        kind,
                        state,
                        domains,
                        entity_ids,
                        tier,
                        float(atom.get("confidence", 0.8)),
                        float(atom.get("importance", 1.0)),
                        occurred_at,
                        atom.get("valid_until"),
                        source_event_ids,
                        atom.get("superseded_by_id"),
                        Json(atom.get("metadata_json") or {}),
                        atom_id,
                    ),
                )
                return atom_id

            cur.execute(
                """
                INSERT INTO memory_atoms
                    (atom_key, title, content, kind, state, domains, entity_ids,
                     sensitivity_tier, confidence, importance, occurred_at, valid_until,
                     source_event_ids, superseded_by_id, metadata_json)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (atom_key) DO UPDATE SET
                    title = EXCLUDED.title,
                    content = EXCLUDED.content,
                    kind = EXCLUDED.kind,
                    state = EXCLUDED.state,
                    domains = EXCLUDED.domains,
                    entity_ids = EXCLUDED.entity_ids,
                    sensitivity_tier = EXCLUDED.sensitivity_tier,
                    confidence = EXCLUDED.confidence,
                    importance = EXCLUDED.importance,
                    occurred_at = EXCLUDED.occurred_at,
                    valid_until = EXCLUDED.valid_until,
                    source_event_ids = EXCLUDED.source_event_ids,
                    superseded_by_id = EXCLUDED.superseded_by_id,
                    metadata_json = EXCLUDED.metadata_json,
                    updated_at = NOW()
                RETURNING id
                """,
                (
                    atom_key,
                    atom.get("title", ""),
                    atom["content"],
                    kind,
                    state,
                    domains,
                    entity_ids,
                    tier,
                    float(atom.get("confidence", 0.8)),
                    float(atom.get("importance", 1.0)),
                    occurred_at,
                    atom.get("valid_until"),
                    source_event_ids,
                    atom.get("superseded_by_id"),
                    Json(atom.get("metadata_json") or {}),
                ),
            )
            row = cur.fetchone()
            assert row is not None
            return int(row[0])

    def get_memory_atom(self, atom_id: int) -> dict[str, Any] | None:
        with self._read_cursor() as cur:
            cur.execute("SELECT * FROM memory_atoms WHERE id = %s", (int(atom_id),))
            row = cur.fetchone()
            return self._norm_atom(row) if row is not None else None

    def mark_atom_superseded(
        self,
        old_atom_id: int,
        new_atom_id: int,
        new_state: str = "superseded",
    ) -> None:
        _validate_state(new_state)
        with self._write_cursor() as cur:
            cur.execute(
                """
                UPDATE memory_atoms
                SET state = %s, superseded_by_id = %s, updated_at = NOW()
                WHERE id = %s
                """,
                (new_state, int(new_atom_id), int(old_atom_id)),
            )

    def query_memory_atoms(
        self,
        allowed_tiers: list[str],
        domains: list[str] | None = None,
        entity_ids: list[int] | None = None,
        kinds: list[str] | None = None,
        states: list[str] | None = None,
        time_from: str | None = None,
        time_to: str | None = None,
        query: str = "",
        limit: int = 30,
    ) -> list[dict[str, Any]]:
        tiers = _validate_tiers(allowed_tiers)
        if not tiers:
            return []
        clauses: list[str] = ["sensitivity_tier = ANY(%s)"]
        params: list[Any] = [tiers]

        if domains is not None:
            if not domains:
                return []
            clauses.append("domains && %s::text[]")
            params.append(list(domains))

        if entity_ids is not None:
            if not entity_ids:
                return []
            clauses.append("entity_ids && %s::bigint[]")
            params.append([int(i) for i in entity_ids])

        if kinds is not None:
            if not kinds:
                return []
            for k in kinds:
                _validate_kind(k)
            clauses.append("kind = ANY(%s)")
            params.append(list(kinds))

        if states is not None:
            if not states:
                return []
            for s in states:
                _validate_state(s)
            clauses.append("state = ANY(%s)")
            params.append(list(states))

        if time_from:
            clauses.append("occurred_at >= %s::timestamptz")
            params.append(time_from)

        if time_to:
            next_day = _next_day_iso(time_to)
            if next_day is not None:
                clauses.append("occurred_at < %s::timestamptz")
                params.append(next_day)
            else:
                clauses.append("occurred_at <= %s::timestamptz")
                params.append(time_to)

        if query and query.strip():
            for term in query.strip().split():
                like = f"%{term}%"
                clauses.append("(title ILIKE %s OR content ILIKE %s)")
                params.extend([like, like])

        where_sql = " AND ".join(clauses)
        params.append(int(limit))
        sql = f"""
            SELECT * FROM memory_atoms
            WHERE {where_sql}
            ORDER BY
                CASE WHEN kind = 'profile_rule' THEN 0 ELSE 1 END ASC,
                importance DESC,
                occurred_at DESC,
                id DESC
            LIMIT %s
        """
        with self._read_cursor() as cur:
            cur.execute(sql, params)
            return [self._norm_atom(r) for r in cur.fetchall()]

    # --- Compiled Dossiers ---

    def _norm_dossier(self, row: dict[str, Any]) -> dict[str, Any]:
        d = self._norm_row(row)
        d["source_atom_ids"] = [int(x) for x in (d.get("source_atom_ids") or [])]
        d["version"] = int(d["version"])
        d["is_dirty"] = bool(d["is_dirty"])
        return d

    def mark_dossier_dirty(
        self,
        dossier_key: str,
        max_tier: str,
        dossier_type: str,
        title: str,
        domain_code: str = "",
        entity_id: int | None = None,
        period_label: str = "",
    ) -> None:
        tier_rank(max_tier)
        with self._write_cursor() as cur:
            cur.execute(
                """
                INSERT INTO compiled_dossiers
                    (dossier_key, max_tier, dossier_type, title, domain_code,
                     entity_id, period_label, is_dirty)
                VALUES (%s, %s, %s, %s, %s, %s, %s, TRUE)
                ON CONFLICT (dossier_key, max_tier) DO UPDATE SET
                    dossier_type = CASE WHEN EXCLUDED.dossier_type <> '' THEN EXCLUDED.dossier_type ELSE compiled_dossiers.dossier_type END,
                    title = CASE WHEN EXCLUDED.title <> '' THEN EXCLUDED.title ELSE compiled_dossiers.title END,
                    domain_code = CASE WHEN EXCLUDED.domain_code <> '' THEN EXCLUDED.domain_code ELSE compiled_dossiers.domain_code END,
                    entity_id = COALESCE(EXCLUDED.entity_id, compiled_dossiers.entity_id),
                    period_label = CASE WHEN EXCLUDED.period_label <> '' THEN EXCLUDED.period_label ELSE compiled_dossiers.period_label END,
                    is_dirty = TRUE,
                    updated_at = NOW()
                """,
                (
                    dossier_key,
                    max_tier,
                    dossier_type,
                    title,
                    domain_code,
                    entity_id,
                    period_label,
                ),
            )

    def list_dirty_dossiers(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._read_cursor() as cur:
            cur.execute(
                """
                SELECT * FROM compiled_dossiers
                WHERE is_dirty = TRUE
                ORDER BY updated_at ASC, dossier_key ASC, max_tier ASC
                LIMIT %s
                """,
                (int(limit),),
            )
            return [self._norm_dossier(r) for r in cur.fetchall()]

    def save_compiled_dossier(
        self,
        dossier_key: str,
        max_tier: str,
        summary_md: str,
        structured_json: dict[str, Any],
        source_atom_ids: list[int],
    ) -> dict[str, Any]:
        from psycopg2.extras import Json

        tier_rank(max_tier)
        atom_ids = [int(i) for i in source_atom_ids]
        with self._write_cursor(dict_cursor=True) as cur:
            cur.execute(
                """
                INSERT INTO compiled_dossiers
                    (dossier_key, max_tier, dossier_type, title, summary_md,
                     structured_json, source_atom_ids, version, is_dirty, compiled_at)
                VALUES (%s, %s, 'domain', %s, %s, %s, %s, 1, FALSE, NOW())
                ON CONFLICT (dossier_key, max_tier) DO UPDATE SET
                    summary_md = EXCLUDED.summary_md,
                    structured_json = EXCLUDED.structured_json,
                    source_atom_ids = EXCLUDED.source_atom_ids,
                    version = compiled_dossiers.version + 1,
                    is_dirty = FALSE,
                    compiled_at = NOW(),
                    updated_at = NOW()
                RETURNING *
                """,
                (
                    dossier_key,
                    max_tier,
                    dossier_key,
                    summary_md,
                    Json(structured_json or {}),
                    atom_ids,
                ),
            )
            row = cur.fetchone()
            assert row is not None
            return self._norm_dossier(row)

    def get_dossier(
        self,
        dossier_key: str,
        allowed_tiers: list[str],
    ) -> dict[str, Any] | None:
        tiers = _validate_tiers(allowed_tiers)
        if not tiers:
            return None
        with self._read_cursor() as cur:
            cur.execute(
                """
                SELECT * FROM compiled_dossiers
                WHERE dossier_key = %s AND max_tier = ANY(%s)
                """,
                (dossier_key, tiers),
            )
            rows = [self._norm_dossier(r) for r in cur.fetchall()]
        if not rows:
            return None
        return max(rows, key=_dossier_rank_key)

    def search_dossiers(
        self,
        allowed_tiers: list[str],
        domains: list[str] | None = None,
        query: str = "",
        limit: int = 5,
    ) -> list[dict[str, Any]]:
        tiers = _validate_tiers(allowed_tiers)
        if not tiers:
            return []
        if domains is not None and len(domains) == 0:
            return []
        clauses: list[str] = ["max_tier = ANY(%s)"]
        params: list[Any] = [tiers]
        if domains is not None:
            clauses.append(
                "(domain_code = ANY(%s) OR (dossier_type = 'self_profile' AND domain_code = ''))"
            )
            params.append(list(domains))
        if query and query.strip():
            for term in query.strip().split():
                like = f"%{term}%"
                clauses.append(
                    "(title ILIKE %s OR summary_md ILIKE %s OR dossier_key ILIKE %s)"
                )
                params.extend([like, like, like])
        where_sql = " AND ".join(clauses)
        with self._read_cursor() as cur:
            cur.execute(
                f"SELECT * FROM compiled_dossiers WHERE {where_sql}",
                params,
            )
            dossiers = [self._norm_dossier(r) for r in cur.fetchall()]
        return _select_highest_dossiers(dossiers, limit=int(limit))

    def list_all_dossiers(
        self,
        allowed_tiers: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        with self._read_cursor() as cur:
            if allowed_tiers is not None:
                tiers = _validate_tiers(allowed_tiers)
                if not tiers:
                    return []
                cur.execute(
                    """
                    SELECT * FROM compiled_dossiers
                    WHERE max_tier = ANY(%s)
                    ORDER BY dossier_key ASC, max_tier ASC
                    """,
                    (tiers,),
                )
            else:
                cur.execute(
                    "SELECT * FROM compiled_dossiers ORDER BY dossier_key ASC, max_tier ASC"
                )
            return [self._norm_dossier(r) for r in cur.fetchall()]

    # --- Caller Profiles ---

    def _norm_profile(self, row: dict[str, Any]) -> dict[str, Any]:
        d = self._norm_row(row)
        d["allowed_tiers"] = list(d.get("allowed_tiers") or [])
        d["allowed_domains"] = list(d.get("allowed_domains") or [])
        d["allow_financial_sql"] = bool(d["allow_financial_sql"])
        d["can_write"] = bool(d["can_write"])
        d["is_active"] = bool(d["is_active"])
        return d

    def upsert_caller_profile(self, profile: dict[str, Any]) -> None:
        from psycopg2.extras import Json

        raw_tiers = profile.get("allowed_tiers")
        allowed_tiers = _validate_tiers(list(raw_tiers) if raw_tiers is not None else ["public"])
        allowed_domains = _merge_unique_str_list(
            [],
            list(profile.get("allowed_domains") or []),
        )
        token_hash = profile.get("token_hash")
        if not token_hash and profile.get("raw_token"):
            token_hash = hash_token(str(profile["raw_token"]))
        if not token_hash:
            raise ValueError("caller_profile requires token_hash")
        with self._write_cursor() as cur:
            cur.execute(
                """
                INSERT INTO caller_profiles
                    (profile_id, display_name, token_hash, allowed_tiers,
                     allowed_domains, allow_financial_sql, can_write,
                     is_active, metadata_json)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (profile_id) DO UPDATE SET
                    display_name = EXCLUDED.display_name,
                    token_hash = EXCLUDED.token_hash,
                    allowed_tiers = EXCLUDED.allowed_tiers,
                    allowed_domains = EXCLUDED.allowed_domains,
                    allow_financial_sql = EXCLUDED.allow_financial_sql,
                    can_write = EXCLUDED.can_write,
                    is_active = EXCLUDED.is_active,
                    metadata_json = EXCLUDED.metadata_json,
                    updated_at = NOW()
                """,
                (
                    profile["profile_id"],
                    profile.get("display_name", ""),
                    str(token_hash),
                    allowed_tiers,
                    allowed_domains,
                    bool(profile.get("allow_financial_sql", False)),
                    bool(profile.get("can_write", False)),
                    bool(profile.get("is_active", True)),
                    Json(profile.get("metadata_json") or {}),
                ),
            )

    def get_caller_profile(self, profile_id: str) -> dict[str, Any] | None:
        with self._read_cursor() as cur:
            cur.execute(
                "SELECT * FROM caller_profiles WHERE profile_id = %s",
                (profile_id,),
            )
            row = cur.fetchone()
            return self._norm_profile(row) if row is not None else None

    def authenticate_token(self, raw_token: str) -> dict[str, Any] | None:
        if not raw_token:
            return None
        digest = hash_token(raw_token)
        with self._read_cursor() as cur:
            cur.execute(
                "SELECT * FROM caller_profiles WHERE token_hash = %s AND is_active = TRUE",
                (digest,),
            )
            row = cur.fetchone()
        if row is None:
            return None
        if not hmac.compare_digest(str(row["token_hash"]), digest):
            return None
        return self._norm_profile(row)

    # --- Stats ---

    def get_stats(self) -> dict[str, int]:
        stats: dict[str, int] = {}
        with self._read_cursor() as cur:
            for table in _STATS_TABLES:
                cur.execute(f"SELECT COUNT(*) AS cnt FROM {table}")
                row = cur.fetchone()
                stats[table] = int(row["cnt"]) if row is not None else 0
        return stats
