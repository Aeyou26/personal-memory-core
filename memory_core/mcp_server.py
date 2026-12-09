from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any

from memory_core.adapters.ai_workspaces import scan_ai_workspaces
from memory_core.adapters.finance_bills import import_finance_file
from memory_core.adapters.manual_notes import ingest_note, upsert_profile_rule
from memory_core.adapters.orbit_wechat import import_wechat_export_dir, sync_orbit_hub_db
from memory_core.config import MemoryConfig
from memory_core.llm_client import LlmGatewayClient, VaultCloudBlockedError
from memory_core.pipeline import compile_dirty_dossiers
from memory_core.recall import (
    PermissionDeniedError,
    memory_dossier,
    memory_finance_query,
    memory_recall,
)
from memory_core.store import MemoryCoreStore, PgMemoryCoreStore

MCP_TOOL_NAMES: tuple[str, ...] = (
    "memory_recall",
    "memory_dossier",
    "memory_finance_query",
    "memory_ingest_note",
    "memory_upsert_rule",
    "memory_sync_source",
    "memory_compile_dirty",
)

MCP_TOOLS: list[dict[str, Any]] = [
    {
        "name": "memory_recall",
        "description": "Fast (~10ms) deterministic recall across L2 dossiers, L1 6-dim memory atoms, authorized KG edges, and L0 raw evidence.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "default": ""},
                "domains": {"type": "array", "items": {"type": "string"}},
                "entity_ids": {"type": "array", "items": {"type": "integer"}},
                "kinds": {"type": "array", "items": {"type": "string"}},
                "time_from": {"type": "string"},
                "time_to": {"type": "string"},
                "include_history": {"type": "boolean", "default": False},
                "limit": {"type": "integer", "default": 20},
            },
        },
    },
    {
        "name": "memory_dossier",
        "description": "Fetch a compiled rolling dossier by dossier_key (e.g. 'self:core', 'domain:work', 'finance:2026-12'), domain_code, or entity_name.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "dossier_key": {"type": "string", "default": ""},
                "domain_code": {"type": "string", "default": ""},
                "entity_name": {"type": "string", "default": ""},
            },
        },
    },
    {
        "name": "memory_finance_query",
        "description": "Exact parameterized SQL query over bank/Alipay/WeChat Pay transactions (integer fen, grouped by currency, excluding reconciled duplicates by default).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "date_from": {"type": "string"},
                "date_to": {"type": "string"},
                "direction": {"type": "string", "enum": ["in", "out", "transfer"]},
                "category_l1": {"type": "string"},
                "counterparty": {"type": "string"},
                "currency": {"type": "string"},
                "group_by": {"type": "string", "default": "category_l1"},
                "include_excluded": {"type": "boolean", "default": False},
                "include_items": {"type": "boolean", "default": True},
                "limit": {"type": "integer", "default": 50},
            },
        },
    },
    {
        "name": "memory_ingest_note",
        "description": "Drop-in manual note, voice memo, or fact directly into Personal Memory Core with multi-dimensional tags.",
        "inputSchema": {
            "type": "object",
            "required": ["title", "content"],
            "properties": {
                "title": {"type": "string"},
                "content": {"type": "string"},
                "domains": {"type": "array", "items": {"type": "string"}},
                "kind": {"type": "string", "default": "fact"},
                "tier": {"type": "string", "default": "personal"},
                "occurred_at": {"type": "string"},
            },
        },
    },
    {
        "name": "memory_upsert_rule",
        "description": "Upsert an authoritative Self Manual profile_rule (confidence=1.0, never overwritten by chat inference).",
        "inputSchema": {
            "type": "object",
            "required": ["title", "content"],
            "properties": {
                "title": {"type": "string"},
                "content": {"type": "string"},
                "domain": {"type": "string", "default": "growth"},
                "tier": {"type": "string", "default": "personal"},
                "rule_key": {"type": "string"},
            },
        },
    },
    {
        "name": "memory_sync_source",
        "description": "Trigger incremental sync for an authorized data source (orbit_hub, wechat_export, ai_workspaces, finance_file).",
        "inputSchema": {
            "type": "object",
            "required": ["source_kind"],
            "properties": {
                "source_kind": {
                    "type": "string",
                    "enum": ["orbit_hub", "wechat_export", "ai_workspaces", "finance_file"],
                },
                "path": {"type": "string"},
                "tier": {"type": "string"},
                "provider": {"type": "string", "default": "auto"},
                "account_label": {"type": "string", "default": ""},
            },
        },
    },
    {
        "name": "memory_compile_dirty",
        "description": "Compile dirty per-tier dossiers (including local SQL finance:YYYY-MM monthly dossiers).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "limit": {"type": "integer", "default": 30},
                "use_llm": {"type": "boolean", "default": False},
            },
        },
    },
]


def _check_write(profile: dict[str, Any], tier: str | None = None) -> None:
    if not profile.get("can_write"):
        raise PermissionDeniedError("Caller profile does not have write permission")
    if tier is not None and tier not in (profile.get("allowed_tiers") or []):
        raise PermissionDeniedError(f"Caller profile is not allowed to write tier {tier!r}")


def _dispatch_tool(
    name: str,
    args: dict[str, Any],
    *,
    store: MemoryCoreStore,
    profile: dict[str, Any],
    llm: LlmGatewayClient | None,
) -> Any:
    if name == "memory_recall":
        return memory_recall(
            store,
            profile,
            query=str(args.get("query") or ""),
            domains=args.get("domains"),
            entity_ids=args.get("entity_ids"),
            kinds=args.get("kinds"),
            time_from=args.get("time_from"),
            time_to=args.get("time_to"),
            include_history=bool(args.get("include_history", False)),
            limit=int(args.get("limit") or 20),
        )
    if name == "memory_dossier":
        return memory_dossier(
            store,
            profile,
            dossier_key=str(args.get("dossier_key") or ""),
            domain_code=str(args.get("domain_code") or ""),
            entity_name=str(args.get("entity_name") or ""),
        )
    if name == "memory_finance_query":
        return memory_finance_query(
            store,
            profile,
            date_from=args.get("date_from"),
            date_to=args.get("date_to"),
            direction=args.get("direction"),
            category_l1=args.get("category_l1"),
            counterparty=args.get("counterparty"),
            currency=args.get("currency"),
            group_by=str(args.get("group_by") or "category_l1"),
            include_excluded=bool(args.get("include_excluded", False)),
            include_items=bool(args.get("include_items", True)),
            limit=int(args.get("limit") or 50),
        )
    if name == "memory_ingest_note":
        tier = str(args.get("tier") or "personal")
        _check_write(profile, tier=tier)
        return ingest_note(
            store,
            title=str(args["title"]),
            content=str(args["content"]),
            domains=args.get("domains"),
            kind=str(args.get("kind") or "fact"),
            tier=tier,
            occurred_at=args.get("occurred_at"),
        )
    if name == "memory_upsert_rule":
        tier = str(args.get("tier") or "personal")
        _check_write(profile, tier=tier)
        return upsert_profile_rule(
            store,
            title=str(args["title"]),
            content=str(args["content"]),
            domain=str(args.get("domain") or "growth"),
            tier=tier,
            rule_key=args.get("rule_key"),
        )
    if name == "memory_sync_source":
        _check_write(profile)
        kind = str(args.get("source_kind") or "")
        path_str = str(args.get("path") or "").strip()
        if kind == "orbit_hub":
            if not path_str:
                raise ValueError("path is required for orbit_hub")
            tier = str(args.get("tier") or "work")
            _check_write(profile, tier=tier)
            return sync_orbit_hub_db(store, Path(path_str), tier=tier)
        if kind == "wechat_export":
            if not path_str:
                raise ValueError("path is required for wechat_export")
            tier = str(args.get("tier") or "personal")
            _check_write(profile, tier=tier)
            return import_wechat_export_dir(store, Path(path_str), tier=tier)
        if kind == "ai_workspaces":
            return scan_ai_workspaces(store, config_path=Path(path_str) if path_str else None)
        if kind == "finance_file":
            if not path_str:
                raise ValueError("path is required for finance_file")
            _check_write(profile, tier="vault")
            if not profile.get("allow_financial_sql"):
                raise PermissionDeniedError("Caller profile lacks financial permission")
            return import_finance_file(
                store,
                Path(path_str),
                provider=str(args.get("provider") or "auto"),
                account_label=str(args.get("account_label") or ""),
            )
        raise ValueError(f"Unsupported source_kind: {kind!r}")
    if name == "memory_compile_dirty":
        _check_write(profile)
        use_llm = bool(args.get("use_llm", False))
        return compile_dirty_dossiers(
            store,
            llm=llm if use_llm else None,
            limit=int(args.get("limit") or 30),
        )
    raise ValueError(f"Unknown MCP tool: {name!r}")


def handle_mcp_request(
    msg: dict[str, Any],
    *,
    store: MemoryCoreStore,
    profile: dict[str, Any],
    llm: LlmGatewayClient | None = None,
) -> dict[str, Any] | None:
    """Process one JSON-RPC 2.0 MCP message and return response dict (or None for notifications)."""
    method = str(msg.get("method") or "")
    req_id = msg.get("id")
    params = msg.get("params") if isinstance(msg.get("params"), dict) else {}

    if method == "notifications/initialized" or (req_id is None and method.startswith("notifications/")):
        return None

    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": "2024-11-05",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "personal-memory-core", "version": "0.1.0"},
            },
        }

    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}

    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": MCP_TOOLS}}

    if method == "tools/call":
        tool_name = str(params.get("name") or "")
        arguments = params.get("arguments") if isinstance(params.get("arguments"), dict) else {}
        try:
            result = _dispatch_tool(tool_name, arguments, store=store, profile=profile, llm=llm)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(result, ensure_ascii=False)}],
                    "isError": False,
                },
            }
        except (PermissionDeniedError, VaultCloudBlockedError, ValueError, KeyError, FileNotFoundError) as exc:
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": f"{type(exc).__name__}: {exc}"}],
                    "isError": True,
                },
            }

    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {"code": -32601, "message": f"Method not found: {method}"},
    }


def run_stdio_server(profile_id: str | None = None) -> None:
    cfg = MemoryConfig.from_env()
    target_profile_id = (profile_id or os.environ.get("MEMORY_MCP_PROFILE") or "personal_copilot").strip()
    store = PgMemoryCoreStore(cfg.pg_dsn)
    store.init_schema()
    llm = LlmGatewayClient(cfg)
    try:
        profile = store.get_caller_profile(target_profile_id)
        if profile is None:
            # Safe fallback profile for local stdio owner if --init-db wasn't run yet
            profile = {
                "profile_id": target_profile_id,
                "display_name": target_profile_id,
                "allowed_tiers": ["public", "work", "personal", "vault"]
                if target_profile_id == "personal_copilot"
                else ["public", "work"],
                "allowed_domains": [],
                "allow_financial_sql": target_profile_id == "personal_copilot",
                "can_write": target_profile_id == "personal_copilot",
            }

        for raw_line in sys.stdin:
            line = raw_line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except json.JSONDecodeError as exc:
                err_resp = {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": f"Parse error: {exc}"},
                }
                sys.stdout.write(json.dumps(err_resp, ensure_ascii=False) + "\n")
                sys.stdout.flush()
                continue
            resp = handle_mcp_request(msg, store=store, profile=profile, llm=llm)
            if resp is not None:
                sys.stdout.write(json.dumps(resp, ensure_ascii=False) + "\n")
                sys.stdout.flush()
    finally:
        store.close()


if __name__ == "__main__":
    run_stdio_server()
