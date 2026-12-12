"""Clean rebuild of the memory graph using DeepSeek.

1. Reset derived layers while keeping verified identity and security nodes.
2. Mark noise raw_events as 'skipped' (service accounts, cloned OSS, templates).
3. Extract a curated, source-balanced set of high-signal events with N parallel threads.
4. Compile all dirty dossiers via DeepSeek.
"""
from __future__ import annotations

import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
    if "=" in line and not line.strip().startswith("#"):
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())

from memory_core.config import MemoryConfig  # noqa: E402
from memory_core.llm_client import LlmGatewayClient  # noqa: E402
from memory_core.pipeline import _extract_single_event, compile_dirty_dossiers  # noqa: E402
from memory_core.store import PgMemoryCoreStore  # noqa: E402

SELECTED: dict[str, list[int]] = {
    "ai_workbuddy": [89, 90, 91, 92],
    "ai_codex": [47, 48, 50],
    "ai_claude": [51, 53, 55, 57, 59, 61, 63, 65, 68, 69, 71, 76, 79, 81, 86],
    "ai_antigravity": [1, 2, 5, 6, 9, 10, 21, 22, 25, 26, 28, 44, 45],
    "ai_openclaw": [921, 922, 923, 924, 925, 927, 930, 937, 941, 942],
    "ai_project_doc": [944, 958, 959, 975, 977, 978, 983, 985, 1018, 1029, 1031],
    "wechat_work": [1033, 1035, 1036, 1040, 1077, 1079, 1083, 1084, 1085, 1086, 1088,
                    1089, 1091, 1092, 1094, 1095, 1096, 1097, 1099, 1100, 1101],
    "ai_workbuddy_workspace": [93, 94, 161, 247, 251, 253, 266, 327, 329, 335, 336, 337,
                               338, 341, 359, 361, 362, 363, 364, 365, 366, 367, 368, 369,
                               379, 644, 646, 648, 652, 669],
}

NOISE_SQL = [
    # templates / boilerplate
    "UPDATE raw_events SET extract_status='skipped', extract_error='noise:template' "
    "WHERE title ~ '(BOOTSTRAP|AGENTS|HEARTBEAT)\\.md'",
    # cloned third-party repos
    "UPDATE raw_events SET extract_status='skipped', extract_error='noise:cloned_oss' "
    "WHERE source_id='ai_project_doc' AND (title LIKE '%%SillyTavern/%%' OR title LIKE '%%Kronos/%%' "
    "OR title LIKE '%%Dingtalk/README%%')",
    # our own memory-core schema docs (already known, would dominate self profile)
    "UPDATE raw_events SET extract_status='skipped', extract_error='noise:self_schema' "
    "WHERE (source_id='ai_project_doc' AND title LIKE '%%memory-core/docs/superpowers/plans/%%') "
    "OR (source_id='ai_antigravity' AND title LIKE '%%personal-memory-core-design.md%%')",
    # WeChat system placeholders and service accounts.
    "UPDATE raw_events SET extract_status='skipped', extract_error='noise:wechat_test_or_service' "
    "WHERE source_id='orbit_hub_work' AND (title LIKE '%%placeholder_foldgroup%%' OR title LIKE '%%文件传输助手%%' "
    "OR title LIKE '%%ClawBot%%' OR title LIKE '%%sessionholder%%' OR title LIKE '%%微信团队%%')",
]


def main() -> None:
    workers = int(os.environ.get("REBUILD_WORKERS", "6"))
    cfg = MemoryConfig.from_env()
    assert cfg.llm_api_key, "MEMORY_LLM_API_KEY missing"
    store = PgMemoryCoreStore(cfg.pg_dsn)
    llm = LlmGatewayClient(cfg, timeout=120.0)

    with store._write_cursor() as cur:
        cur.execute("TRUNCATE kg_edges, memory_atoms, compiled_dossiers RESTART IDENTITY CASCADE")
        cur.execute(
            """
            DELETE FROM kg_nodes
            WHERE NOT (
                node_type = 'self' AND attributes_json ? 'verified_owner_name'
                OR node_type = 'asset' AND attributes_json ? 'verified_security_code'
            )
            """
        )
        cur.execute("UPDATE raw_events SET extract_status='pending', extract_error='' "
                    "WHERE extract_status <> 'deferred_vault'")
        for sql in NOISE_SQL:
            cur.execute(sql.replace("%%", "%"))
    print("[reset] derived layers truncated, noise marked skipped", flush=True)

    ids = [i for group in SELECTED.values() for i in group]
    events = store.list_raw_events(ids=ids, limit=len(ids) + 10)
    events = [e for e in events if e.get("extract_status") == "pending" and e.get("sensitivity_tier") != "vault"]
    print(f"[extract] {len(events)} curated events, workers={workers}", flush=True)

    ok = fail = 0
    t0 = time.time()

    def run(ev):
        _extract_single_event(store, llm, ev)
        return ev

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futs = {pool.submit(run, ev): ev for ev in events}
        for fut in as_completed(futs):
            ev = futs[fut]
            try:
                fut.result()
                store.update_raw_event_status(int(ev["id"]), "done", error="")
                ok += 1
            except Exception as exc:  # noqa: BLE001
                store.update_raw_event_status(int(ev["id"]), "failed", error=f"{type(exc).__name__}: {exc}"[:500])
                fail += 1
                print(f"  ! #{ev['id']} {type(exc).__name__}: {str(exc)[:160]}", flush=True)
            if (ok + fail) % 10 == 0:
                print(f"  .. {ok + fail}/{len(events)} ok={ok} fail={fail} {time.time() - t0:.0f}s", flush=True)
    print(f"[extract] done ok={ok} fail={fail} in {time.time() - t0:.0f}s", flush=True)

    total = {"compiled": 0, "skipped_vault_direct": 0, "failed": 0}
    for _ in range(10):
        c = compile_dirty_dossiers(store, llm=llm, limit=40)
        for k, v in c.items():
            total[k] = total.get(k, 0) + v
        print(f"[compile] batch {c}", flush=True)
        if c["compiled"] == 0:
            break
    print(f"[compile] total {total}", flush=True)

    with store._read_cursor() as cur:
        for t in ("kg_nodes", "kg_edges", "memory_atoms", "compiled_dossiers"):
            cur.execute(f"SELECT COUNT(*) AS n FROM {t}")
            print(f"[stats] {t}={cur.fetchone()['n']}", flush=True)


if __name__ == "__main__":
    main()
