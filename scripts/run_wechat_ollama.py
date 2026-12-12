"""Extract the full WeChat archive locally, then compile source-linked conversation dossiers."""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import time
from collections import Counter
from contextlib import closing

import httpx

from run_wechat_graph import DATA, PROMPT, QUEUE, json_text

LOCAL = DATA / "ollama.sqlite3"
MODEL = "qwen3.5:latest"
KINDS = ("events", "people", "observations")
FOCUS = ("topics", "milestones", "commitments", "uncertainties")
EXTRACT = PROMPT.replace(
    "每项都用 title、detail、event_id、quote。event_id 是提供的原始片段 ID，quote 必须逐字出现在该片段中。",
    "每项给 title、detail、line_id。只选能直接支撑该条结论的原文行号，由程序回填原句。",
) + """
写清谁在何时做了什么，以及状态或结果。每类最多四条。
先判断语境。例行测试、客服话术、角色扮演、假设、转述范例不能当作真实业务、经历或决定。
每条填写 context_kind，real 表示当事人清楚证实，test 表示演示或测试，uncertain 表示无法区分。
光有行业词汇或一问一答不足以判断为真实业务。测试和无法确定的迹象只作为联系记录，不能形成事实画像。
相邻窗口只给背景，不能作为本窗口的证据；只引用带行号的原文。"""
COMPILE = """你是个人关系档案编辑，只根据所给的带编号候选整理会话。
返回 JSON 四类：topics（双方具体讨论什么）、milestones（事件如何进展，实际发生了什么）、
commitments（谁答应做什么、什么时候、是否完成）、uncertainties（证据缺口或相互冲突的说法）。
每条包含 title、detail、line_id。选真正支持该条的候选编号。描述要具体，不写套话。
分清我方、对方与第三方，分清已完成与计划。同一事项合并，有变化才分段。
材料只是抽样，不能推断关系好坏或某事没有发生。不创造新人名、日期、动机或身份。每类最多四条。"""


def schema(kinds):
    fields = {key: {"type": "string"} for key in ("title", "detail", "state", "person_type", "subject", "kind")}
    fields["context_kind"] = {"type": "string", "enum": ["real", "test", "uncertain"]}
    fields["line_id"] = {"type": "integer"}
    fields["participants"] = {"type": "array", "items": {"type": "object", "properties": {
        "name": {"type": "string"}, "role": {"type": "string"},
    }, "required": ["name", "role"]}}
    required = ["title", "detail", "line_id"]
    if kinds == KINDS:
        required.append("context_kind")
    item = {"type": "object", "properties": fields, "required": required}
    return {"type": "object", "properties": {
        k: {"type": "array", "items": item, "maxItems": 4} for k in kinds
    }, "required": list(kinds), "additionalProperties": False}


def init_db(db):
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS windows(
            id TEXT PRIMARY KEY, source_id TEXT NOT NULL, conversation TEXT NOT NULL,
            lines TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending', result TEXT,
            error TEXT, seconds REAL, updated_at TEXT DEFAULT CURRENT_TIMESTAMP
        );
        CREATE INDEX IF NOT EXISTS local_work ON windows(status);
        CREATE INDEX IF NOT EXISTS local_conversation ON windows(source_id,conversation);
        CREATE TABLE IF NOT EXISTS dossiers(
            source_id TEXT NOT NULL, conversation TEXT NOT NULL, status TEXT NOT NULL,
            result TEXT NOT NULL, updated_at TEXT DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY(source_id,conversation)
        );
        CREATE TABLE IF NOT EXISTS conversation_context(
            source_id TEXT NOT NULL, conversation TEXT NOT NULL,
            disposition TEXT NOT NULL, note TEXT NOT NULL,
            PRIMARY KEY(source_id,conversation)
        );
    """)


def split_evidence(evidence):
    current, size = [], 0
    for event in evidence:
        for line in event["text"].splitlines() or [""]:
            for start in range(0, max(1, len(line)), 1300):
                quote = line[start:start + 1300]
                if current and (size + len(quote) + 32 > 4800 or len(current) >= 135):
                    yield current
                    current, size = [], 0
                current.append({"event_id": event["id"], "at": event["at"], "quote": quote})
                size += len(quote) + 32
    if current:
        yield current


def prepare(db):
    windows = 0
    with closing(sqlite3.connect(QUEUE.resolve().as_uri() + "?mode=ro", uri=True)) as original:
        for batch, source, conversation, payload in original.execute(
            "SELECT id,source_id,conversation,evidence FROM jobs ORDER BY rowid"
        ):
            for index, lines in enumerate(split_evidence(json.loads(payload))):
                key = hashlib.sha256(f"local-v1:{batch}:{index}".encode()).hexdigest()
                db.execute(
                    "INSERT OR IGNORE INTO windows(id,source_id,conversation,lines) VALUES(?,?,?,?)",
                    (key, source, conversation, json_text(lines)),
                )
                windows += 1
    db.commit()
    print(f"Prepared {windows} local windows", flush=True)


def request(client, model, prompt, records, output_kinds):
    response = client.post("/api/chat", json={
        "model": model, "stream": False, "think": False, "format": schema(output_kinds),
        "options": {"temperature": 0.1, "num_ctx": 8192, "num_predict": 1350},
        "messages": [{"role": "system", "content": prompt},
                     {"role": "user", "content": json_text(records)}],
    }).raise_for_status().json()
    if response.get("done_reason") not in (None, "stop"):
        raise ValueError("truncated output")
    result = json.loads(response["message"]["content"])
    if not isinstance(result, dict) or any(not isinstance(result.get(k), list) for k in output_kinds):
        raise ValueError("invalid output schema")
    return {key: result[key] for key in output_kinds}


def bind(result, sources):
    accepted = {kind: [] for kind in result}
    for kind, entries in result.items():
        for entry in entries:
            row = entry.get("line_id") if isinstance(entry, dict) else None
            if type(row) is not int or row not in sources or not str(entry.get("title") or "").strip():
                continue
            ref = sources[row]
            if ref["quote"].strip():
                accepted[kind].append({**{k: v for k, v in entry.items() if k != "line_id"},
                                       "event_id": ref["event_id"], "at": ref["at"], "quote": ref["quote"]})
    if any(result.values()) and not any(accepted.values()):
        raise ValueError("no valid evidence ids")
    return accepted


def extract(client, model, lines, context):
    numbered = dict(enumerate(lines, 1))
    records = [{"line_id": i, "text": line["quote"]} for i, line in numbered.items()]
    try:
        result = bind(request(client, model, EXTRACT, {"adjacent_context": context, "lines": records}, KINDS), numbered)
        for kind in ("events", "people"):
            uncertain = [item for item in result[kind] if item.get("context_kind") != "real"]
            result[kind] = [item for item in result[kind] if item.get("context_kind") == "real"]
            result["observations"].extend({**item, "kind": "contact"} for item in uncertain)
        return result
    except (ValueError, KeyError, TypeError):
        if len(lines) < 10:
            raise
        halfway = len(lines) // 2
        left = extract(client, model, lines[:halfway], context)
        right = extract(client, model, lines[halfway:], context)
        return {key: left[key] + right[key] for key in KINDS}


def status(db):
    return {
        "windows": dict(db.execute("SELECT status,count(*) FROM windows GROUP BY status")),
        "dossiers": dict(db.execute("SELECT status,count(*) FROM dossiers GROUP BY status")),
        "conversations": db.execute("SELECT count(*) FROM (SELECT DISTINCT source_id,conversation FROM windows)").fetchone()[0],
    }


def nearby_context(db, rowid, source, conversation):
    results = {}
    for label, direction, edge in (("before", "<", "DESC"), ("after", ">", "ASC")):
        nearest = db.execute(
            f"""SELECT lines FROM windows WHERE source_id=? AND conversation=? AND rowid {direction} ?
                ORDER BY rowid {edge} LIMIT 1""", (source, conversation, rowid)
        ).fetchone()
        if nearest:
            rows = json.loads(nearest[0])
            salient = rows[-4:] if label == "before" else rows[:4]
            results[label] = [line["quote"][:180] for line in salient]
    return results


def save_dossier(db, source, conversation, health, payload):
    db.execute("""INSERT INTO dossiers(source_id,conversation,status,result) VALUES(?,?,?,?)
               ON CONFLICT(source_id,conversation) DO UPDATE SET status=excluded.status,result=excluded.result,
                 updated_at=CURRENT_TIMESTAMP""", (source, conversation, health, json_text(payload)))
    db.commit()


def compile_dossier(db, client, model, source, conversation):
    if db.execute(
        "SELECT 1 FROM windows WHERE source_id=? AND conversation=? AND status='pending' LIMIT 1",
        (source, conversation),
    ).fetchone():
        return
    rows = db.execute("SELECT status,result FROM windows WHERE source_id=? AND conversation=? ORDER BY rowid",
                      (source, conversation)).fetchall()
    if any(state == "pending" for state, _ in rows):
        return
    coverage = dict(Counter(state for state, _ in rows))
    note = db.execute("SELECT note FROM conversation_context WHERE source_id=? AND conversation=? AND disposition='test'",
                      (source, conversation)).fetchone()
    if note:
        save_dossier(db, source, conversation, "test", {
            "notes": {key: [] for key in FOCUS}, "coverage": coverage,
            "context_note": note[0], "periods": [],
        })
        return
    available = {kind: [] for kind in KINDS}
    for state, result in rows:
        if state == "done":
            found = json.loads(result)
            for kind in KINDS:
                available[kind].extend(found[kind])
    passed = {kind: [item for item in available[kind] if item.get("context_kind") == "real"] for kind in KINDS}
    periods = []
    by_month: dict[str, list[dict]] = {}
    for kind in ("events", "observations"):
        for item in available[kind]:
            by_month.setdefault(item["at"][:7], []).append(item)
    for month, items in sorted(by_month.items()):
        distinct = {}
        for item in items:
            distinct.setdefault((item["event_id"], item["title"]), item)
        values = sorted(distinct.values(), key=lambda item: (item.get("context_kind") != "real", item["at"]))
        periods.append({"month": month, "count": len(values), "entries": values[:6]})
    representative = []
    for kind, limit in (("events", 18), ("observations", 11), ("people", 5)):
        items = sorted(passed[kind], key=lambda item: item["at"])
        if items:
            indices = sorted({round(i * (len(items) - 1) / max(1, limit - 1)) for i in range(limit)})
            representative.extend((kind, items[index]) for index in indices)
    numbered = {i: item for i, (_, item) in enumerate(representative, 1)}
    cleaned = [{"line_id": i, "kind": kind, "date": item["at"][:10],
                "title": str(item["title"])[:80], "detail": str(item.get("detail") or "")[:130],
                "state": str(item.get("state") or item.get("kind") or "")[:24], "quote": item["quote"][:100]}
               for i, (kind, item) in enumerate(representative, 1)]
    health = "partial" if any(state != "done" for state, _ in rows) else "done"
    notes = {key: [] for key in FOCUS}
    if cleaned:
        try:
            notes = bind(request(client, model, COMPILE, cleaned, FOCUS), numbered)
        except (httpx.HTTPError, ValueError, KeyError, TypeError) as error:
            print(f"dossier candidate compilation failed: {type(error).__name__}", flush=True)
            health = "partial"
    payload = {"notes": notes, "coverage": coverage, "periods": periods,
               "candidates": {kind: len(values) for kind, values in available.items()}}
    save_dossier(db, source, conversation, health, payload)


def pending_analysis_order(db):
    """Cover active direct conversations across time early and keep every pending window in the queue."""
    plan = db.execute("""
        WITH numbered AS (
            SELECT rowid AS window_id, source_id, conversation, status,
                   row_number() OVER (PARTITION BY source_id,conversation ORDER BY rowid) AS position,
                   count(*) OVER (PARTITION BY source_id,conversation) AS windows
            FROM windows
        ), pending AS (
            SELECT n.*, c.disposition,
                   conversation NOT LIKE '%@chatroom'
                     AND position IN (1, 1 + (windows - 1) / 2, windows) AS preview
            FROM numbered n LEFT JOIN conversation_context c USING(source_id,conversation)
            WHERE n.status='pending'
        )
        SELECT window_id FROM pending
        ORDER BY CASE WHEN disposition='test' THEN 0 WHEN preview THEN 1 ELSE 2 END,
                 CASE WHEN preview THEN windows END DESC,
                 CASE WHEN preview THEN source_id END, CASE WHEN preview THEN conversation END,
                 CASE WHEN preview THEN position END DESC, window_id
    """)
    return [window_id for (window_id,) in plan]


def pending_analysis_rows(db):
    while order := pending_analysis_order(db):
        for window_id in order:
            row = db.execute("""
                SELECT w.rowid,w.id,w.source_id,w.conversation,w.lines,c.disposition
                FROM windows w LEFT JOIN conversation_context c USING(source_id,conversation)
                WHERE w.rowid=? AND w.status='pending'
            """, (window_id,)).fetchone()
            if row:
                yield row


def run(db, model, retry_failed):
    import msvcrt

    with (DATA / "ollama.lock").open("a+b") as lock:
        lock.seek(0)
        msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        try:
            if retry_failed:
                db.execute("UPDATE windows SET status='pending' WHERE status='failed'")
                db.commit()
            with httpx.Client(base_url="http://127.0.0.1:11434", trust_env=False, timeout=180) as client:
                models = client.get("/api/tags").raise_for_status().json()["models"]
                if model not in {row["name"] for row in models}:
                    raise RuntimeError(f"Ollama model unavailable: {model}")
                for row in pending_analysis_rows(db):
                    rowid, key, source, conversation, encoded, disposition = row
                    started = time.monotonic()
                    try:
                        results = {kind: [] for kind in KINDS} if disposition == "test" else extract(
                            client, model, json.loads(encoded), nearby_context(db, rowid, source, conversation)
                        )
                    except (httpx.ConnectError, httpx.ConnectTimeout):
                        raise RuntimeError("Ollama unavailable; queue retained for resume") from None
                    except (httpx.HTTPError, ValueError, KeyError, TypeError) as error:
                        db.execute("UPDATE windows SET status='failed',error=?,updated_at=CURRENT_TIMESTAMP WHERE id=?",
                                   (type(error).__name__, key))
                    else:
                        db.execute("""UPDATE windows SET status='done',result=?,error=NULL,seconds=?,
                                   updated_at=CURRENT_TIMESTAMP WHERE id=?""",
                                   (json_text(results), time.monotonic() - started, key))
                        if disposition == "test":
                            db.execute("UPDATE windows SET status='test' WHERE id=?", (key,))
                    db.commit()
                    compile_dossier(db, client, model, source, conversation)
                    print(json_text(status(db)), flush=True)
                unfinished = db.execute("""
                    SELECT DISTINCT w.source_id,w.conversation
                    FROM windows w LEFT JOIN dossiers d
                    ON w.source_id=d.source_id AND w.conversation=d.conversation
                    WHERE d.source_id IS NULL
                """).fetchall()
                for source, conversation in unfinished:
                    compile_dossier(db, client, model, source, conversation)
        finally:
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--prepare", action="store_true")
    mode.add_argument("--run", action="store_true")
    mode.add_argument("--status", action="store_true")
    parser.add_argument("--retry-failed", action="store_true")
    parser.add_argument("--model", default=MODEL)
    args = parser.parse_args()
    DATA.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(LOCAL, timeout=30) as db:
        init_db(db)
        if args.prepare:
            prepare(db)
        if args.run:
            run(db, args.model, args.retry_failed)
        print(json_text(status(db)), flush=True)


if __name__ == "__main__":
    main()
