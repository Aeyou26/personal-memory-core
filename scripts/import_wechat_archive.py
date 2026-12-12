"""Incrementally import a local, readable WeChat bootstrap export."""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from psycopg2.extras import Json, RealDictCursor

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from memory_core.adapters.orbit_wechat import _chunk_chat_messages  # noqa: E402
from memory_core.config import MemoryConfig  # noqa: E402
from memory_core.store import PgMemoryCoreStore  # noqa: E402

CN = ZoneInfo("Asia/Shanghai")


def digest(value):
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def clean(value):
    return str(value or "").replace(chr(0), "\\u0000")


def read_export(html_path):
    root = html_path.parent
    bundle = json.loads((root / "bootstrap_history.json").read_text(encoding="utf-8-sig"))
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8-sig"))
    account = bundle["account_wxid"]
    if not bundle["ok"] or not account or manifest["active_account"]["wxid"] != account:
        raise ValueError("导出账号不一致")
    history = defaultdict(list)
    contacts = {}
    for row in bundle["messages"]:
        if row["account_wxid"] != account or not row["username"]:
            raise ValueError("导出记录出现混合账号或缺失会话标识")
        username = clean(row["username"])
        if row["contact_only"]:
            if username in contacts:
                raise ValueError("通讯录含重复会话标识")
            contacts[username] = row
        else:
            history[username].append(row)
    html = html_path.read_text(encoding="utf-8-sig")
    start = html.index("const DATA=") + len("const DATA=")
    index = json.JSONDecoder().raw_decode(html, start)[0]
    sizes = {username: len(rows) for username, rows in history.items()}
    if ({r["username"]: len(r["msgs"]) for r in index} != sizes
            or len(contacts) != manifest["stats"]["contacts_count"]):
        raise ValueError("HTML 和 JSON 会话明细或通讯录数量不一致")
    declared = int(manifest["stats"]["history_count"])
    if declared != sum(sizes.values()):
        print(f"Manifest declares {declared} messages; verified HTML/JSON detail contains {sum(sizes.values())}", flush=True)
    generated = datetime.fromisoformat(bundle["generated_at"].replace("Z", "+00:00"))
    return account, generated if generated.tzinfo else generated.replace(tzinfo=CN), history, contacts, declared


def message_record(row):
    return {
        "timestamp": int(row["timestamp"]),
        "sender": clean(row["sender"]),
        "sender_wxid": clean(row.get("sender_wxid")),
        "direction": row["direction"],
        "type": clean(row["type"]),
        "content": clean(row["content"]),
    }


def import_archive(html_path):
    account, generated, history, contacts, declared = read_export(html_path)
    scope = hashlib.sha256(account.encode()).hexdigest()[:16]
    chat_id = f"wechat_archive:{scope}"
    directory_id = f"wechat_contacts:{scope}"
    total = sum(map(len, history.values()))
    print(f"Verified latest export: {total} messages, {len(history)} conversations, {len(contacts)} directory records", flush=True)
    store = PgMemoryCoreStore(MemoryConfig.from_env().pg_dsn)
    try:
        existing_sources = {key: store.get_source(key) or {} for key in (chat_id, directory_id)}
        role = (existing_sources[chat_id].get("config_json") or {}).get("wechat_account_role")
        archive_label = {"work": "工作微信", "personal": "个人微信"}.get(role, "微信")
        with store._write_cursor() as write:
            write.execute("SELECT pg_advisory_xact_lock(%s)", (int.from_bytes(bytes.fromhex(scope), "big", signed=True),))
            conn = write.connection
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT metadata_json->>'contact_id' AS username, metadata_json->'messages' AS messages
                    FROM raw_events WHERE source_id=%s AND sensitivity_tier='vault'
                    """,
                    (chat_id,),
                )
                previous = defaultdict(Counter)
                previous_total = 0
                for event in cur:
                    prior = event["messages"]
                    previous[event["username"]].update(digest(record) for record in prior)
                    previous_total += len(prior)
                cur.execute(
                    """SELECT DISTINCT ON (external_id) id, external_id, metadata_json
                    FROM raw_events WHERE source_id=%s AND sensitivity_tier='vault'
                    ORDER BY external_id,id DESC""",
                    (directory_id,),
                )
                known_contacts = {row["external_id"]: row for row in cur}
            new_messages = overlap = new_events = 0
            for username, rows in history.items():
                prior = previous[username]
                fresh = []
                for seq, row in enumerate(rows):
                    record = message_record(row)
                    signature = digest(record)
                    if prior[signature]:
                        prior[signature] -= 1
                        overlap += 1
                        continue
                    epoch = record["timestamp"]
                    stamp = datetime.fromtimestamp(epoch, CN)
                    fresh.append({"epoch": epoch, "dt": stamp, "seq": seq, "record": record, "row": row,
                                  "line": f"[{stamp:%Y-%m-%d %H:%M:%S}] {record['sender']}（{record['type']}） {record['content']}"})
                new_messages += len(fresh)
                for index, chunk in enumerate(_chunk_chat_messages(fresh, max_chars=8000)):
                    records = [item["record"] for item in chunk]
                    first, last = chunk[0], chunk[-1]
                    label = clean(last["row"]["chat"]) or username
                    meta = {
                        "account_wxid": account, "contact_id": username, "display_name": label,
                        "is_group": last["row"]["is_group"], "msg_count": len(records), "messages": records,
                        "first_ts": first["epoch"], "last_ts": last["epoch"],
                    }
                    key = digest([chat_id, username, generated.isoformat(), index, records])
                    write.execute(
                        """
                        INSERT INTO raw_events
                          (source_id,source_type,external_id,title,content_text,participants,metadata_json,
                           occurred_at,sensitivity_tier,dedup_hash,extract_status)
                        VALUES (%s,'wechat_personal',%s,%s,%s,%s,%s,%s,'vault',%s,'deferred_vault')
                        """,
                        (chat_id, key, f"{archive_label}导出 · {label} ({last['dt']:%Y-%m-%d})",
                         "\n".join(item["line"] for item in chunk),
                         list(dict.fromkeys(r["sender"] for r in records if r["sender"])),
                         Json(meta), last["dt"], key),
                    )
                    new_events += 1
            added_contacts = updated_contacts = 0
            for username, row in contacts.items():
                label = clean(row["chat"]) or username
                meta = {"username": username, "display_name": label, "is_group": row["is_group"],
                        "account_wxid": account, "has_history": username in history}
                title = f"微信{'群聊' if row['is_group'] else '通讯录条目'} · {label}"
                known = known_contacts.get(username)
                if known:
                    if any(known["metadata_json"].get(k) != v for k, v in meta.items()):
                        write.execute(
                            """UPDATE raw_events SET title=%s,content_text=%s,
                               metadata_json=metadata_json || %s,updated_at=now() WHERE id=%s""",
                            (title, label, Json(meta), known["id"]),
                        )
                        updated_contacts += 1
                else:
                    write.execute(
                        """
                        INSERT INTO raw_events
                         (source_id,source_type,external_id,title,content_text,metadata_json,occurred_at,
                          sensitivity_tier,dedup_hash,extract_status,extract_error)
                        VALUES (%s,'wechat_contacts',%s,%s,%s,%s,%s,'vault',%s,'skipped','archive:contact_only')
                        """,
                        (directory_id, username, title, label, Json(meta), generated, digest([directory_id, username])),
                    )
                    added_contacts += 1
            write.execute(
                """SELECT count(*),sum((metadata_json->>'msg_count')::int),
                   min((metadata_json->>'first_ts')::bigint),max((metadata_json->>'last_ts')::bigint)
                   FROM raw_events WHERE source_id=%s""",
                (chat_id,),
            )
            chunks, archived_total, first, last = write.fetchone()
            if overlap + new_messages != total or archived_total != previous_total + new_messages:
                raise RuntimeError("消息对账失败，回滚导入")
        for source_id, kind, name, records in (
            (chat_id, "wechat_personal", f"{archive_label}聊天档案", chunks),
            (directory_id, "wechat_contacts", f"{archive_label}通讯录档案", len(known_contacts) + added_contacts),
        ):
            store.upsert_source({
                "source_id": source_id, "source_type": kind, "display_name": name, "default_tier": "vault",
                "config_json": {**(existing_sources[source_id].get("config_json") or {}), "export_dir": str(html_path.parent),
                                "archive_only": True, "account_wxid": account},
                "cursor_json": {"records": records, "export_generated_at": generated.isoformat()},
                "last_synced_at": datetime.now(CN).isoformat(),
            })
        return {
            "export_messages": total, "manifest_messages": declared, "export_conversations": len(history), "export_contacts": len(contacts),
            "new_messages": new_messages, "matched_messages": overlap, "new_fragments": new_events,
            "added_contacts": added_contacts, "updated_contacts": updated_contacts,
            "archived_messages": archived_total, "archived_contacts": len(known_contacts) + added_contacts,
            "first": datetime.fromtimestamp(first, CN).isoformat(), "last": datetime.fromtimestamp(last, CN).isoformat(),
        }
    finally:
        store.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("html", type=Path)
    args = parser.parse_args()
    print(json.dumps(import_archive(args.html.resolve()), ensure_ascii=False), flush=True)
