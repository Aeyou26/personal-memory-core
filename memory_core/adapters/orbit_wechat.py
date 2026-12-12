from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import re
import sqlite3
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

import psycopg2

from memory_core.config import TIER_ORDER, VALID_NODE_TYPES, VALID_TIERS, tier_rank
from memory_core.store import MemoryCoreStore

ALLOWED_EXPORT_EXTENSIONS: frozenset[str] = frozenset(
    {".json", ".csv", ".txt", ".html", ".md"}
)

BLOCKED_EXPORT_EXTENSIONS: frozenset[str] = frozenset(
    {
        ".exe",
        ".bat",
        ".cmd",
        ".com",
        ".msi",
        ".dll",
        ".zip",
        ".rar",
        ".7z",
        ".tar",
        ".gz",
        ".db",
        ".sqlite",
        ".sqlite3",
        ".ps1",
        ".vbs",
        ".scr",
    }
)

_SKIP_DIR_NAMES: frozenset[str] = frozenset(
    {".git", "__pycache__", "node_modules", ".venv", "venv"}
)

_DEFAULT_CHUNK_CHARS = 3000
_MAX_HUB_CHUNK_CHARS = 8000

_CHAT_LINE_RE = re.compile(
    r"^\[?(?P<ts>\d{4}[-/]\d{1,2}[-/]\d{1,2}(?:[T\s]\d{1,2}:\d{2}(?::\d{2})?)?)\]?"
    r"\s+(?P<sender>[^:\uff1a]{1,40})[:\uff1a]\s*(?P<content>.+)$"
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _tiers_at_or_above(tier: str) -> list[str]:
    min_rank = tier_rank(tier)
    return [t for t in VALID_TIERS if TIER_ORDER[t] >= min_rank]


def _sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _parse_datetime(val: Any, *, fallback: datetime | None = None) -> datetime:
    if val is None or val == "":
        return fallback or datetime.now(timezone.utc)
    if isinstance(val, datetime):
        return val if val.tzinfo is not None else val.replace(tzinfo=timezone.utc)
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        ts = float(val)
        if ts > 1e12:
            ts /= 1000.0
        if ts > 0:
            try:
                return datetime.fromtimestamp(ts, tz=timezone.utc)
            except (OverflowError, OSError, ValueError):
                pass
        return fallback or datetime.now(timezone.utc)

    raw = str(val).strip()
    if not raw:
        return fallback or datetime.now(timezone.utc)
    # Numeric string timestamp
    if re.fullmatch(r"\d+(?:\.\d+)?", raw):
        return _parse_datetime(float(raw), fallback=fallback)

    normalized = raw.replace("/", "-")
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(normalized)
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        pass

    for fmt in (
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%d",
        "%Y-%m-%dT%H:%M:%S",
    ):
        try:
            return datetime.strptime(normalized, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    return fallback or datetime.now(timezone.utc)


def _read_text_safe(path: Path) -> str:
    raw = path.read_bytes()
    for enc in ("utf-8-sig", "utf-8", "gb18030"):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace")


def _chunk_text_blocks(text: str, max_chars: int = _DEFAULT_CHUNK_CHARS) -> list[str]:
    cleaned = text.strip()
    if not cleaned:
        return []
    if len(cleaned) <= max_chars:
        return [cleaned]

    lines = cleaned.splitlines()
    chunks: list[str] = []
    buf: list[str] = []
    buf_len = 0
    for line in lines:
        line_len = len(line) + (1 if buf else 0)
        if buf and buf_len + line_len > max_chars:
            chunks.append("\n".join(buf).strip())
            buf = []
            buf_len = 0
        if len(line) > max_chars:
            for i in range(0, len(line), max_chars):
                part = line[i : i + max_chars].strip()
                if part:
                    chunks.append(part)
        else:
            buf.append(line)
            buf_len += line_len
    if buf:
        tail = "\n".join(buf).strip()
        if tail:
            chunks.append(tail)
    return chunks


def _chunk_chat_messages(
    messages: list[dict[str, Any]],
    *,
    gap_sec: int = 14400,
    max_chars: int = _MAX_HUB_CHUNK_CHARS,
) -> list[list[dict[str, Any]]]:
    if not messages:
        return []
    ordered = sorted(messages, key=lambda m: (m["epoch"], m.get("seq", 0)))
    chunks: list[list[dict[str, Any]]] = []
    current: list[dict[str, Any]] = []
    current_chars = 0

    for msg in ordered:
        line_len = len(msg["line"]) + 1
        if current:
            prev = current[-1]
            day_changed = msg["dt"].date() != prev["dt"].date()
            gap_exceeded = (msg["epoch"] - prev["epoch"]) > gap_sec
            size_exceeded = (current_chars + line_len) > max_chars
            if day_changed or gap_exceeded or size_exceeded:
                chunks.append(current)
                current = []
                current_chars = 0
        current.append(msg)
        current_chars += line_len

    if current:
        chunks.append(current)
    return chunks


class _HtmlTextExtractor(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._skip_depth = 0
        self._in_title = False
        self.title_parts: list[str] = []
        self._blocks: list[str] = []
        self._current: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        if t in ("script", "style", "noscript"):
            self._skip_depth += 1
        elif t == "title":
            self._in_title = True
        elif t in ("p", "div", "br", "li", "tr", "h1", "h2", "h3", "h4", "h5", "h6"):
            self._flush_current()

    def handle_endtag(self, tag: str) -> None:
        t = tag.lower()
        if t in ("script", "style", "noscript"):
            if self._skip_depth > 0:
                self._skip_depth -= 1
        elif t == "title":
            self._in_title = False
        elif t in ("p", "div", "li", "tr", "h1", "h2", "h3", "h4", "h5", "h6"):
            self._flush_current()

    def handle_data(self, data: str) -> None:
        if self._skip_depth > 0:
            return
        if self._in_title:
            self.title_parts.append(data)
            return
        text = data.strip()
        if text:
            self._current.append(text)

    def _flush_current(self) -> None:
        if self._current:
            line = " ".join(self._current).strip()
            if line:
                self._blocks.append(line)
            self._current = []

    def get_title(self) -> str:
        return "".join(self.title_parts).strip()

    def get_text(self) -> str:
        self._flush_current()
        return "\n".join(self._blocks).strip()


# ---------------------------------------------------------------------------
# 1. ORBIT Hub SQLite Incremental Sync
# ---------------------------------------------------------------------------


def sync_orbit_hub_db(
    store: MemoryCoreStore,
    hub_db_path: Path,
    tier: str = "work",
    gap_sec: int = 14400,
) -> dict[str, int]:
    """Incrementally sync messages from ORBIT Hub SQLite `hub.db` (read-only)."""
    tier_rank(tier)
    db_path = Path(hub_db_path)
    if not db_path.is_file():
        raise FileNotFoundError(f"ORBIT hub.db not found: {db_path}")

    source_id = "orbit_hub_work"
    existing_source = store.get_source(source_id)
    source_config = dict((existing_source or {}).get("config_json") or {})
    source_config.update(hub_db_path=str(db_path), gap_sec=int(gap_sec))
    account_label = {
        "personal": "个人微信", "work": "工作微信",
    }.get(source_config.get("wechat_account_role"), "微信")
    source_label = f"ORBIT 采集 · {account_label}"
    prev_cursor = dict((existing_source or {}).get("cursor_json") or {})
    last_msg_id = int(prev_cursor.get("last_msg_id") or 0)

    uri = f"{db_path.resolve().as_uri()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    conn.row_factory = sqlite3.Row
    try:
        contact_cols = {
            row["name"] for row in conn.execute("PRAGMA table_info(contacts)").fetchall()
        }
        msg_cols = {
            row["name"] for row in conn.execute("PRAGMA table_info(messages)").fetchall()
        }
        if not msg_cols:
            raise ValueError(f"Table 'messages' not found in {db_path}")

        contacts_map: dict[str, dict[str, Any]] = {}
        if contact_cols:
            key_col = (
                "username"
                if "username" in contact_cols
                else ("contact_id" if "contact_id" in contact_cols else "id")
            )
            select_c = [key_col]
            for opt in ("display_name", "is_group", "sandbox_id", "account_id"):
                if opt in contact_cols:
                    select_c.append(opt)
            c_sql = f"SELECT {', '.join(select_c)} FROM contacts"
            for r in conn.execute(c_sql).fetchall():
                cid = str(r[key_col])
                contacts_map[cid] = {
                    "display_name": str(r["display_name"] or cid)
                    if "display_name" in contact_cols
                    else cid,
                    "is_group": bool(r["is_group"])
                    if "is_group" in contact_cols
                    else False,
                    "sandbox_id": str(r["sandbox_id"] or "")
                    if "sandbox_id" in contact_cols
                    else "",
                    "account_id": str(r["account_id"] or "")
                    if "account_id" in contact_cols
                    else "",
                }

        ts_col = (
            "ts"
            if "ts" in msg_cols
            else (
                "timestamp"
                if "timestamp" in msg_cols
                else ("created_at" if "created_at" in msg_cols else None)
            )
        )
        select_m = ["id", "contact_id", "content"]
        for opt in ("direction", "sender", "msg_type", "media_url", "source"):
            if opt in msg_cols:
                select_m.append(opt)
        if ts_col is not None and ts_col not in select_m:
            select_m.append(ts_col)

        m_sql = f"SELECT {', '.join(select_m)} FROM messages WHERE id > ? ORDER BY id ASC"
        raw_rows = conn.execute(m_sql, (last_msg_id,)).fetchall()
        rows = [dict(r) for r in raw_rows]
    finally:
        conn.close()

    now_iso = _utc_now_iso()
    if not rows:
        store.upsert_source(
            {
                "source_id": source_id,
                "source_type": "wechat_work",
                "display_name": source_label,
                "default_tier": tier,
                "config_json": source_config,
                "cursor_json": {"last_msg_id": last_msg_id},
                "last_synced_at": now_iso,
            }
        )
        return {"messages_read": 0, "events_inserted": 0, "events_skipped": 0}

    grouped: dict[str, list[dict[str, Any]]] = {}
    max_msg_id = last_msg_id
    for r in rows:
        msg_id = int(r["id"])
        if msg_id > max_msg_id:
            max_msg_id = msg_id
        contact_id = str(r.get("contact_id") or "").strip() or "unknown"
        content = str(r.get("content") or "").strip()
        if not content:
            continue
        direction = str(r.get("direction") or "in").strip().lower()
        sender = str(r.get("sender") or "").strip()
        msg_type = str(r.get("msg_type") or "text").strip()
        c_info = contacts_map.get(contact_id, {})
        display_name = c_info.get("display_name") or contact_id

        if direction == "out":
            speaker = sender or "我"
        else:
            speaker = sender or display_name

        dt = _parse_datetime(r.get(ts_col) if ts_col else None)
        ts_str = dt.strftime("%Y-%m-%d %H:%M:%S")
        type_tag = f"[{msg_type}] " if msg_type and msg_type.lower() != "text" else ""
        line = f"[{ts_str}] {speaker}: {type_tag}{content}"

        grouped.setdefault(contact_id, []).append(
            {
                "id": msg_id,
                "seq": msg_id,
                "dt": dt,
                "epoch": dt.timestamp(),
                "speaker": speaker,
                "line": line,
            }
        )

    events: list[dict[str, Any]] = []
    for contact_id in sorted(grouped.keys()):
        c_info = contacts_map.get(contact_id, {})
        display_name = c_info.get("display_name") or contact_id
        chunks = _chunk_chat_messages(grouped[contact_id], gap_sec=int(gap_sec))
        for chunk in chunks:
            first_id = chunk[0]["id"]
            last_id = chunk[-1]["id"]
            chunk_date = chunk[0]["dt"].strftime("%Y-%m-%d")
            content_text = "\n".join(m["line"] for m in chunk)
            participants: list[str] = []
            for p in (display_name, *(m["speaker"] for m in chunk)):
                if p and p not in participants:
                    participants.append(p)
            dedup_hash = _sha256_hex(
                f"{source_id}|{contact_id}|{first_id}|{last_id}|{content_text}"
            )
            events.append(
                {
                    "source_id": source_id,
                    "source_type": "wechat_work",
                    "external_id": f"orbit:{contact_id}:{first_id}-{last_id}",
                    "title": f"{account_label}会话 · {display_name} ({chunk_date})",
                    "content_text": content_text,
                    "participants": participants,
                    "occurred_at": chunk[-1]["dt"].isoformat(),
                    "sensitivity_tier": tier,
                    "dedup_hash": dedup_hash,
                    "metadata_json": {
                        "contact_id": contact_id,
                        "display_name": display_name,
                        "is_group": bool(c_info.get("is_group", False)),
                        "sandbox_id": c_info.get("sandbox_id", ""),
                        "account_id": c_info.get("account_id", ""),
                        "msg_id_start": first_id,
                        "msg_id_end": last_id,
                        "msg_count": len(chunk),
                        "msg_ids": [m["id"] for m in chunk],
                    },
                }
            )

    res = store.insert_raw_events(events)
    store.upsert_source(
        {
            "source_id": source_id,
            "source_type": "wechat_work",
            "display_name": source_label,
            "default_tier": tier,
            "config_json": source_config,
            "cursor_json": {"last_msg_id": max_msg_id},
            "last_synced_at": now_iso,
        }
    )
    return {
        "messages_read": len(rows),
        "events_inserted": int(res["inserted"]),
        "events_skipped": int(res["skipped"]),
    }


# ---------------------------------------------------------------------------
# 2. One-Time Read-Only Bootstrap from PostgreSQL `orbit_memory`
# ---------------------------------------------------------------------------


def _fetch_dict_rows(conn: Any, sql: str) -> list[dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(sql)
        cols = [d[0] for d in (cur.description or [])]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


def _format_episode_content(ep: dict[str, Any]) -> str:
    parts: list[str] = []
    summary = str(ep.get("summary") or "").strip()
    if summary:
        parts.append(summary)

    for label, key in (
        ("关键事实", "key_facts"),
        ("决策结论", "decisions"),
        ("承诺事项", "commitments"),
    ):
        raw_val = ep.get(key)
        if isinstance(raw_val, str):
            try:
                raw_val = json.loads(raw_val)
            except ValueError:
                raw_val = [raw_val] if raw_val.strip() else []
        if isinstance(raw_val, list):
            items = [
                str(x if not isinstance(x, dict) else json.dumps(x, ensure_ascii=False)).strip()
                for x in raw_val
            ]
            items = [x for x in items if x]
            if items:
                parts.append(f"{label}：" + "；".join(items))
    return "\n".join(parts).strip()


def bootstrap_from_orbit_memory(
    store: MemoryCoreStore,
    orbit_pg_dsn: str,
    default_tier: str = "work",
) -> dict[str, int]:
    """One-time read-only copy of KG nodes/edges & extracted episodes from `orbit_memory`."""
    tier_rank(default_tier)

    conn = psycopg2.connect(orbit_pg_dsn)
    try:
        conn.set_session(readonly=True, autocommit=True)
        node_rows = _fetch_dict_rows(conn, "SELECT * FROM kg_nodes ORDER BY id ASC")
        edge_rows = _fetch_dict_rows(conn, "SELECT * FROM kg_edges ORDER BY id ASC")
        episode_rows = _fetch_dict_rows(
            conn,
            "SELECT * FROM memory_episodes WHERE status = 'extracted' ORDER BY id ASC",
        )
    finally:
        conn.close()

    id_map: dict[int, int] = {}
    nodes_copied = 0
    for row in node_rows:
        canonical_name = str(row.get("canonical_name") or "").strip()
        if not canonical_name:
            continue
        raw_type = str(row.get("node_type") or "topic").strip().lower()
        node_type = raw_type if raw_type in VALID_NODE_TYPES else "topic"
        summary = str(row.get("summary") or "").strip()
        aliases = [str(a).strip() for a in (row.get("aliases") or []) if str(a).strip()]
        raw_attrs = row.get("attributes") or row.get("attributes_json") or {}
        if isinstance(raw_attrs, str):
            try:
                raw_attrs = json.loads(raw_attrs)
            except ValueError:
                raw_attrs = {}
        attrs = dict(raw_attrs) if isinstance(raw_attrs, dict) else {}
        if row.get("id") is not None:
            attrs["orbit_node_id"] = int(row["id"])
        if row.get("account_scope"):
            attrs["account_scope"] = str(row["account_scope"])

        new_id = store.upsert_kg_node(
            {
                "node_type": node_type,
                "canonical_name": canonical_name,
                "aliases": aliases,
                "summary": summary,
                "tier_summaries": {default_tier: summary} if summary else {},
                "attributes_json": attrs,
                "sensitivity_tier": default_tier,
            }
        )
        if row.get("id") is not None:
            id_map[int(row["id"])] = new_id
        nodes_copied += 1

    edges_copied = 0
    for row in edge_rows:
        src_old = row.get("src_node_id")
        dst_old = row.get("dst_node_id")
        if src_old is None or dst_old is None:
            continue
        src_new = id_map.get(int(src_old))
        dst_new = id_map.get(int(dst_old))
        if src_new is None or dst_new is None:
            continue
        relation_type = str(
            row.get("relation") or row.get("relation_type") or "related_to"
        ).strip()
        if not relation_type:
            relation_type = "related_to"
        description = str(row.get("summary") or row.get("description") or "").strip()
        weight = float(row["weight"]) if row.get("weight") is not None else 1.0
        raw_meta = row.get("attributes") or row.get("metadata_json") or {}
        if isinstance(raw_meta, str):
            try:
                raw_meta = json.loads(raw_meta)
            except ValueError:
                raw_meta = {}
        meta = dict(raw_meta) if isinstance(raw_meta, dict) else {}
        if row.get("id") is not None:
            meta["orbit_edge_id"] = int(row["id"])

        store.upsert_kg_edge(
            {
                "src_node_id": src_new,
                "dst_node_id": dst_new,
                "relation_type": relation_type,
                "description": description,
                "weight": weight,
                "sensitivity_tier": default_tier,
                "metadata_json": meta,
            }
        )
        edges_copied += 1

    atoms_copied = 0
    for ep in episode_rows:
        content = _format_episode_content(ep)
        if not content:
            continue
        ep_key = str(ep.get("episode_key") or f"ep_{ep.get('id')}").strip()
        chat_name = str(ep.get("chat_name") or ep.get("chat_id") or "").strip()
        occurred_dt = _parse_datetime(
            ep.get("end_ts") or ep.get("start_ts") or ep.get("extracted_at")
        )
        store.upsert_memory_atom(
            {
                "atom_key": f"orbit_episode:{ep_key}",
                "title": f"ORBIT 会话摘要 · {chat_name}"
                if chat_name
                else f"ORBIT 会话摘要 · {ep_key}",
                "content": content,
                "kind": "fact",
                "state": "active",
                "domains": ["work"],
                "entity_ids": [],
                "sensitivity_tier": default_tier,
                "confidence": 0.85,
                "importance": 1.0,
                "occurred_at": occurred_dt.isoformat(),
                "source_event_ids": [],
                "metadata_json": {
                    "source": "orbit_memory_bootstrap",
                    "orbit_episode_id": ep.get("id"),
                    "episode_key": ep_key,
                    "chat_id": str(ep.get("chat_id") or ""),
                    "chat_name": chat_name,
                    "topics": list(ep.get("topics") or []),
                },
            }
        )
        atoms_copied += 1

    for max_tier in _tiers_at_or_above(default_tier):
        store.mark_dossier_dirty(
            dossier_key="self:core",
            max_tier=max_tier,
            dossier_type="self_profile",
            title="个人核心档案",
        )
        store.mark_dossier_dirty(
            dossier_key="domain:work",
            max_tier=max_tier,
            dossier_type="domain",
            title="领域总结 · work",
            domain_code="work",
        )

    store.upsert_source(
        {
            "source_id": "orbit_memory_bootstrap",
            "source_type": "wechat_work",
            "display_name": "ORBIT Memory PG Bootstrap",
            "default_tier": default_tier,
            "config_json": {"default_tier": default_tier},
            "cursor_json": {
                "nodes": nodes_copied,
                "edges": edges_copied,
                "atoms": atoms_copied,
            },
            "last_synced_at": _utc_now_iso(),
        }
    )
    return {"nodes": nodes_copied, "edges": edges_copied, "atoms": atoms_copied}


# ---------------------------------------------------------------------------
# 3. Personal WeChat Export Directory Importer (Standard Files ONLY)
# ---------------------------------------------------------------------------


def _first_present(record: dict[str, Any], keys: tuple[str, ...]) -> Any:
    lower_map = {str(k).strip().lower(): v for k, v in record.items()}
    for k in keys:
        if k in record and record[k] not in (None, ""):
            return record[k]
        lk = k.lower()
        if lk in lower_map and lower_map[lk] not in (None, ""):
            return lower_map[lk]
    return None


def _normalize_export_message(
    record: dict[str, Any],
    *,
    default_chat: str,
    fallback_dt: datetime,
    seq: int,
) -> dict[str, Any] | None:
    content = _first_present(
        record,
        ("content", "msg", "message", "text", "body", "strContent", "内容", "消息内容", "聊天内容"),
    )
    if content is None:
        return None
    content_str = str(content).strip()
    if not content_str:
        return None

    sender_val = _first_present(
        record,
        ("sender", "talker", "from", "author", "nickname", "name", "发送人", "发送者", "昵称", "发言人", "发件人"),
    )
    is_send = _first_present(record, ("isSend", "is_send", "issend"))
    if sender_val is not None:
        speaker = str(sender_val).strip()
    elif str(is_send).strip() in ("1", "true", "True"):
        speaker = "我"
    else:
        speaker = "未知"

    chat_val = _first_present(
        record,
        ("chat", "chat_name", "session", "room", "conversation", "talker_name", "聊天对象", "会话", "群名"),
    )
    chat_name = str(chat_val).strip() if chat_val is not None else default_chat

    ts_val = _first_present(
        record,
        ("time", "timestamp", "createTime", "create_time", "StrTime", "ts", "datetime", "date", "occurred_at", "时间", "发送时间", "日期"),
    )
    dt = _parse_datetime(ts_val, fallback=fallback_dt)
    line = f"[{dt.strftime('%Y-%m-%d %H:%M:%S')}] {speaker}: {content_str}"
    return {
        "chat": chat_name,
        "speaker": speaker,
        "dt": dt,
        "epoch": dt.timestamp(),
        "seq": seq,
        "line": line,
    }


def _parse_json_export(
    text: str,
    *,
    default_chat: str,
    fallback_dt: datetime,
) -> dict[str, list[dict[str, Any]]]:
    try:
        data = json.loads(text)
    except ValueError:
        return {}

    raw_items: list[tuple[str, dict[str, Any]]] = []
    if isinstance(data, list):
        for item in data:
            if isinstance(item, dict):
                raw_items.append((default_chat, item))
    elif isinstance(data, dict):
        top_chat = str(
            _first_present(data, ("chat", "chat_name", "session", "talker", "title"))
            or default_chat
        )
        matched_list_key = False
        for key in ("messages", "records", "data", "items", "list", "chats"):
            val = data.get(key)
            if isinstance(val, list):
                matched_list_key = True
                for item in val:
                    if isinstance(item, dict):
                        raw_items.append((top_chat, item))
                break
        if not matched_list_key:
            # Handle mapping of {chat_name: [msg_dict, ...]} or single message dict
            for k, v in data.items():
                if isinstance(v, list):
                    for item in v:
                        if isinstance(item, dict):
                            raw_items.append((str(k), item))
            if not raw_items:
                raw_items.append((top_chat, data))

    grouped: dict[str, list[dict[str, Any]]] = {}
    for seq, (chat_hint, rec) in enumerate(raw_items):
        norm = _normalize_export_message(
            rec, default_chat=chat_hint, fallback_dt=fallback_dt, seq=seq
        )
        if norm is not None:
            grouped.setdefault(norm["chat"], []).append(norm)
    return grouped


def _parse_csv_export(
    text: str,
    *,
    default_chat: str,
    fallback_dt: datetime,
) -> dict[str, list[dict[str, Any]]]:
    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames:
        return {}
    grouped: dict[str, list[dict[str, Any]]] = {}
    for seq, raw_row in enumerate(reader):
        cleaned_row = {
            (k.strip().lstrip("\ufeff") if k else ""): (v.strip() if isinstance(v, str) else v)
            for k, v in raw_row.items()
            if k is not None
        }
        norm = _normalize_export_message(
            cleaned_row, default_chat=default_chat, fallback_dt=fallback_dt, seq=seq
        )
        if norm is not None:
            grouped.setdefault(norm["chat"], []).append(norm)
    return grouped


def _parse_text_export(
    text: str,
    *,
    default_chat: str,
    fallback_dt: datetime,
) -> list[dict[str, Any]]:
    """Parse structured chat lines when present, preserving multiline continuations & preamble."""
    parsed_msgs: list[dict[str, Any]] = []
    leading_lines: list[str] = []
    for seq, raw_line in enumerate(text.splitlines()):
        line = raw_line.strip()
        if not line:
            continue
        m = _CHAT_LINE_RE.match(line)
        if m:
            dt = _parse_datetime(m.group("ts"), fallback=fallback_dt)
            speaker = m.group("sender").strip()
            content = m.group("content").strip()
            if leading_lines and not parsed_msgs:
                parsed_msgs.append(
                    {
                        "chat": default_chat,
                        "speaker": "",
                        "dt": dt,
                        "epoch": dt.timestamp(),
                        "seq": -1,
                        "line": "\n".join(leading_lines),
                    }
                )
                leading_lines = []
            parsed_msgs.append(
                {
                    "chat": default_chat,
                    "speaker": speaker,
                    "dt": dt,
                    "epoch": dt.timestamp(),
                    "seq": seq,
                    "line": f"[{dt.strftime('%Y-%m-%d %H:%M:%S')}] {speaker}: {content}",
                }
            )
        elif parsed_msgs:
            parsed_msgs[-1]["line"] += "\n" + line
        else:
            leading_lines.append(line)
    return parsed_msgs


def import_wechat_export_dir(
    store: MemoryCoreStore,
    export_dir: Path,
    tier: str = "personal",
) -> dict[str, int]:
    """Import user-exported personal WeChat files (JSON/CSV/TXT/HTML/MD ONLY)."""
    tier_rank(tier)
    root = Path(export_dir)
    if not root.is_dir():
        raise FileNotFoundError(f"WeChat export directory not found: {root}")

    source_id = "wechat_personal_export"
    files_scanned = 0
    events: list[dict[str, Any]] = []

    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(
            d for d in dirnames if d.lower() not in _SKIP_DIR_NAMES
        )
        for fname in sorted(filenames):
            fpath = Path(dirpath) / fname
            suffix = fpath.suffix.lower()
            if suffix in BLOCKED_EXPORT_EXTENSIONS:
                continue
            if suffix not in ALLOWED_EXPORT_EXTENSIONS:
                continue

            files_scanned += 1
            rel_posix = fpath.relative_to(root).as_posix()
            fallback_dt = datetime.fromtimestamp(
                fpath.stat().st_mtime, tz=timezone.utc
            )
            default_chat = fpath.stem
            text = _read_text_safe(fpath)
            if not text.strip():
                continue

            grouped_msgs: dict[str, list[dict[str, Any]]] = {}
            plain_chunks: list[tuple[str, str]] = []

            if suffix == ".json":
                grouped_msgs = _parse_json_export(
                    text, default_chat=default_chat, fallback_dt=fallback_dt
                )
            elif suffix == ".csv":
                grouped_msgs = _parse_csv_export(
                    text, default_chat=default_chat, fallback_dt=fallback_dt
                )
            elif suffix == ".html":
                extractor = _HtmlTextExtractor()
                extractor.feed(text)
                extractor.close()
                html_title = extractor.get_title() or default_chat
                html_text = extractor.get_text()
                parsed_lines = _parse_text_export(
                    html_text, default_chat=html_title, fallback_dt=fallback_dt
                )
                if parsed_lines:
                    grouped_msgs[html_title] = parsed_lines
                else:
                    for block in _chunk_text_blocks(html_text):
                        plain_chunks.append((html_title, block))
            else:
                # .txt or .md
                parsed_lines = _parse_text_export(
                    text, default_chat=default_chat, fallback_dt=fallback_dt
                )
                if parsed_lines:
                    grouped_msgs[default_chat] = parsed_lines
                else:
                    for block in _chunk_text_blocks(text):
                        plain_chunks.append((default_chat, block))

            if grouped_msgs:
                for chat_name in sorted(grouped_msgs.keys()):
                    chunks = _chunk_chat_messages(
                        grouped_msgs[chat_name],
                        gap_sec=14400,
                        max_chars=_DEFAULT_CHUNK_CHARS,
                    )
                    total = len(chunks)
                    for idx, chunk in enumerate(chunks):
                        content_text = "\n".join(m["line"] for m in chunk)
                        participants: list[str] = []
                        for p in (chat_name, *(m["speaker"] for m in chunk)):
                            if p and p not in participants:
                                participants.append(p)
                        dedup_hash = _sha256_hex(
                            f"{source_id}|{rel_posix}|{chat_name}|{idx}|{content_text}"
                        )
                        part_suffix = f" ({idx + 1}/{total})" if total > 1 else ""
                        events.append(
                            {
                                "source_id": source_id,
                                "source_type": "wechat_personal",
                                "external_id": f"{rel_posix}::{chat_name}#chunk-{idx}",
                                "title": f"个人微信导出 · {chat_name}{part_suffix}",
                                "content_text": content_text,
                                "participants": participants,
                                "occurred_at": chunk[-1]["dt"].isoformat(),
                                "sensitivity_tier": tier,
                                "dedup_hash": dedup_hash,
                                "metadata_json": {
                                    "rel_path": rel_posix,
                                    "format": suffix.lstrip("."),
                                    "chat": chat_name,
                                    "chunk_index": idx,
                                    "chunk_count": total,
                                    "msg_count": len(chunk),
                                },
                            }
                        )
            elif plain_chunks:
                total = len(plain_chunks)
                for idx, (chat_name, block) in enumerate(plain_chunks):
                    dedup_hash = _sha256_hex(
                        f"{source_id}|{rel_posix}|plain|{idx}|{block}"
                    )
                    part_suffix = f" ({idx + 1}/{total})" if total > 1 else ""
                    events.append(
                        {
                            "source_id": source_id,
                            "source_type": "wechat_personal",
                            "external_id": f"{rel_posix}#chunk-{idx}",
                            "title": f"个人微信导出 · {chat_name}{part_suffix}",
                            "content_text": block,
                            "participants": [chat_name] if chat_name else [],
                            "occurred_at": fallback_dt.isoformat(),
                            "sensitivity_tier": tier,
                            "dedup_hash": dedup_hash,
                            "metadata_json": {
                                "rel_path": rel_posix,
                                "format": suffix.lstrip("."),
                                "chat": chat_name,
                                "chunk_index": idx,
                                "chunk_count": total,
                            },
                        }
                    )

    res = store.insert_raw_events(events)
    store.upsert_source(
        {
            "source_id": source_id,
            "source_type": "wechat_personal",
            "display_name": "Personal WeChat Export",
            "default_tier": tier,
            "config_json": {"export_dir": str(root)},
            "cursor_json": {"files_scanned": files_scanned},
            "last_synced_at": _utc_now_iso(),
        }
    )
    return {
        "files_scanned": files_scanned,
        "events_inserted": int(res["inserted"]),
        "events_skipped": int(res["skipped"]),
    }
