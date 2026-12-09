"""CLI & Server Launcher for Personal Memory Core (127.0.0.1:8200 + stdio MCP)."""
from __future__ import annotations

import argparse
import json
import secrets
from pathlib import Path
from typing import Any
from urllib.parse import urlparse, urlunparse

from memory_core.config import MemoryConfig
from memory_core.mcp_server import run_stdio_server
from memory_core.pipeline import export_dossiers_markdown
from memory_core.store import MemoryCoreStore, PgMemoryCoreStore, hash_token

ROOT = Path(__file__).resolve().parent

DEFAULT_CALLER_PROFILES: tuple[dict[str, Any], ...] = (
    {
        "profile_id": "personal_copilot",
        "display_name": "Personal Full-Access AI Copilot",
        "allowed_tiers": ["public", "work", "personal", "vault"],
        "allowed_domains": [],
        "allow_financial_sql": True,
        "can_write": True,
    },
    {
        "profile_id": "orbit_work_agent",
        "display_name": "ORBIT Work WeChat Agent (Work-Safe Only)",
        "allowed_tiers": ["public", "work"],
        "allowed_domains": ["work"],
        "allow_financial_sql": False,
        "can_write": False,
    },
    {
        "profile_id": "invest_tool",
        "display_name": "Investment & Finance Tool",
        "allowed_tiers": ["public", "work", "personal", "vault"],
        "allowed_domains": ["finance_invest", "work"],
        "allow_financial_sql": True,
        "can_write": False,
    },
    {
        "profile_id": "design_tool",
        "display_name": "Design & Creative Assistant",
        "allowed_tiers": ["public", "work", "personal"],
        "allowed_domains": ["design_creative", "work", "growth"],
        "allow_financial_sql": False,
        "can_write": False,
    },
)


def _mask_dsn(dsn: str) -> str:
    try:
        p = urlparse(dsn)
        if p.password:
            return urlunparse(p._replace(netloc=p.netloc.replace(f":{p.password}@", ":****@", 1)))
    except Exception:
        pass
    return dsn


def seed_default_profiles(
    store: MemoryCoreStore,
    token_file: Path | None = None,
    rotate: bool = False,
) -> dict[str, str]:
    """Idempotently seed the 4 standard caller profiles and persist local Bearer tokens."""
    existing_tokens: dict[str, str] = {}
    if token_file is not None and token_file.is_file() and not rotate:
        try:
            loaded = json.loads(token_file.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                existing_tokens = {str(k): str(v) for k, v in loaded.items() if v}
        except Exception:
            existing_tokens = {}

    result_tokens: dict[str, str] = {}
    for spec in DEFAULT_CALLER_PROFILES:
        pid = str(spec["profile_id"])
        existing_row = store.get_caller_profile(pid)
        if existing_row is not None and not rotate and pid in existing_tokens:
            result_tokens[pid] = existing_tokens[pid]
            continue

        raw_tok = existing_tokens.get(pid) if (not rotate and pid in existing_tokens) else f"pmc_{secrets.token_urlsafe(24)}"
        store.upsert_caller_profile(
            {
                **spec,
                "token_hash": hash_token(raw_tok),
            }
        )
        result_tokens[pid] = raw_tok

    if token_file is not None:
        token_file.parent.mkdir(parents=True, exist_ok=True)
        token_file.write_text(json.dumps(result_tokens, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    return result_tokens


def main() -> None:
    parser = argparse.ArgumentParser(description="Personal Memory Core CLI & Server")
    parser.add_argument("--init-db", action="store_true", help="Initialize PostgreSQL 18 personal_memory DB & seed caller profiles")
    parser.add_argument("--rotate-tokens", action="store_true", help="Rotate Bearer tokens when running --init-db")
    parser.add_argument("--export-md", type=str, default="", help="One-way export compiled dossiers to a Markdown directory")
    parser.add_argument("--mcp", action="store_true", help="Run standard stdio MCP server")
    parser.add_argument("--mcp-profile", type=str, default="", help="Caller profile ID for --mcp (default: personal_copilot)")
    parser.add_argument("--host", type=str, default="", help="HTTP bind host (default from config: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=0, help="HTTP bind port (default from config: 8200)")
    args = parser.parse_args()

    cfg = MemoryConfig.from_env()

    if args.mcp:
        run_stdio_server(profile_id=args.mcp_profile or None)
        return

    if args.init_db:
        store = PgMemoryCoreStore(cfg.pg_dsn)
        try:
            res = store.init_schema()
            token_path = cfg.data_dir / "caller_tokens.json"
            tokens = seed_default_profiles(store, token_file=token_path, rotate=args.rotate_tokens)
            print(
                json.dumps(
                    {
                        "ok": True,
                        "dsn": _mask_dsn(cfg.pg_dsn),
                        "schema": res,
                        "domains": [d["code"] for d in store.list_domains()],
                        "profiles_seeded": sorted(tokens.keys()),
                        "token_file": str(token_path),
                    },
                    indent=2,
                    ensure_ascii=False,
                )
            )
        finally:
            store.close()
        return

    if args.export_md:
        store = PgMemoryCoreStore(cfg.pg_dsn)
        try:
            res = export_dossiers_markdown(store, Path(args.export_md))
            print(json.dumps(res, indent=2, ensure_ascii=False))
        finally:
            store.close()
        return

    import uvicorn

    host = args.host or cfg.http_host
    port = args.port or cfg.http_port
    uvicorn.run("memory_core.api:create_app", factory=True, host=host, port=port)


if __name__ == "__main__":
    main()
