from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

from memory_core.adapters.ai_workspaces import scan_ai_workspaces
from memory_core.adapters.finance_bills import import_finance_file
from memory_core.adapters.manual_notes import ingest_note, upsert_profile_rule
from memory_core.adapters.orbit_wechat import (
    bootstrap_from_orbit_memory,
    import_wechat_export_dir,
    sync_orbit_hub_db,
)
from memory_core.config import MemoryConfig
from memory_core.llm_client import LlmGatewayClient, VaultCloudBlockedError
from memory_core.pipeline import (
    compile_dirty_dossiers,
    export_dossiers_markdown,
    extract_pending_events,
    replay_deferred_vault_events,
)
from memory_core.recall import (
    PermissionDeniedError,
    memory_ask,
    memory_dossier,
    memory_finance_query,
    memory_recall,
)
from memory_core.store import MemoryCoreStore, PgMemoryCoreStore


class RecallRequest(BaseModel):
    query: str = ""
    domains: list[str] | None = None
    entity_ids: list[int] | None = None
    kinds: list[str] | None = None
    time_from: str | None = None
    time_to: str | None = None
    include_history: bool = False
    limit: int = Field(default=20, ge=1, le=200)
    dossier_limit: int = Field(default=5, ge=1, le=20)
    evidence_limit: int = Field(default=15, ge=0, le=100)


class FinanceQueryRequest(BaseModel):
    date_from: str | None = None
    date_to: str | None = None
    direction: str | None = None
    category_l1: str | None = None
    counterparty: str | None = None
    currency: str | None = None
    group_by: str = "category_l1"
    include_excluded: bool = False
    include_items: bool = True
    limit: int = Field(default=50, ge=1, le=500)


class AskRequest(BaseModel):
    question: str
    domains: list[str] | None = None


class NoteRequest(BaseModel):
    title: str
    content: str
    domains: list[str] | None = None
    kind: str = "fact"
    tier: str = "personal"
    occurred_at: str | None = None


class RuleRequest(BaseModel):
    title: str
    content: str
    domain: str = "growth"
    tier: str = "personal"
    rule_key: str | None = None


class FinanceImportRequest(BaseModel):
    file_path: str
    provider: str = "auto"
    account_label: str = ""
    rules_path: str | None = None


class SyncAiWorkspacesRequest(BaseModel):
    config_path: str | None = None


class SyncOrbitRequest(BaseModel):
    hub_db_path: str
    tier: str = "work"
    orbit_pg_dsn: str | None = None


class SyncWeChatExportRequest(BaseModel):
    export_dir: str
    tier: str = "personal"


class ExtractRequest(BaseModel):
    limit: int = Field(default=20, ge=1, le=200)
    replay_deferred_vault: bool = False


class CompileRequest(BaseModel):
    limit: int = Field(default=30, ge=1, le=200)
    use_llm: bool = True


class ExportMarkdownRequest(BaseModel):
    output_dir: str


def _require_write(profile: dict[str, Any], tier: str | None = None) -> None:
    if not profile.get("can_write"):
        raise HTTPException(status_code=403, detail="Caller profile does not have write permission")
    if tier is not None and tier not in (profile.get("allowed_tiers") or []):
        raise HTTPException(
            status_code=403,
            detail=f"Caller profile is not allowed to write tier {tier!r}",
        )


def create_app(
    store: MemoryCoreStore | None = None,
    config: MemoryConfig | None = None,
    llm_client: LlmGatewayClient | None = None,
) -> FastAPI:
    cfg = config or MemoryConfig.from_env()
    owns_store = store is None
    active_store: MemoryCoreStore = store if store is not None else PgMemoryCoreStore(cfg.pg_dsn)
    active_llm: LlmGatewayClient = llm_client if llm_client is not None else LlmGatewayClient(cfg)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if owns_store:
            active_store.init_schema()
        try:
            yield
        finally:
            if owns_store:
                active_store.close()

    app = FastAPI(title="Personal Memory Core", version="0.1.0", lifespan=lifespan)
    app.state.store = active_store
    app.state.config = cfg
    app.state.llm = active_llm

    def get_caller(authorization: str | None = Header(default=None)) -> dict[str, Any]:
        if not authorization or not authorization.lower().startswith("bearer "):
            raise HTTPException(status_code=401, detail="Missing Bearer token")
        raw_token = authorization[7:].strip()
        if not raw_token:
            raise HTTPException(status_code=401, detail="Empty Bearer token")
        profile = active_store.authenticate_token(raw_token)
        if profile is None:
            raise HTTPException(status_code=401, detail="Invalid Bearer token")
        return profile

    @app.get("/api/health")
    def health() -> dict[str, Any]:
        return {
            "ok": True,
            "service": "personal-memory-core",
            "backend": getattr(active_store, "backend", "unknown"),
            "gateway_mode": cfg.llm_gateway_mode,
            "stats": active_store.get_stats(),
            "domains": [d["code"] for d in active_store.list_domains()],
        }

    @app.post("/api/recall")
    def api_recall(req: RecallRequest, profile: dict[str, Any] = Depends(get_caller)) -> dict[str, Any]:
        try:
            return memory_recall(
                active_store,
                profile,
                query=req.query,
                domains=req.domains,
                entity_ids=req.entity_ids,
                kinds=req.kinds,
                time_from=req.time_from,
                time_to=req.time_to,
                include_history=req.include_history,
                limit=req.limit,
                dossier_limit=req.dossier_limit,
                evidence_limit=req.evidence_limit,
            )
        except PermissionDeniedError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc

    @app.get("/api/dossier/{dossier_key:path}")
    def api_dossier(
        dossier_key: str,
        domain_code: str = "",
        entity_name: str = "",
        profile: dict[str, Any] = Depends(get_caller),
    ) -> dict[str, Any]:
        try:
            d = memory_dossier(
                active_store,
                profile,
                dossier_key=dossier_key,
                domain_code=domain_code,
                entity_name=entity_name,
            )
        except PermissionDeniedError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if d is None:
            raise HTTPException(status_code=404, detail=f"Dossier not found: {dossier_key}")
        return d

    @app.post("/api/finance/query")
    def api_finance_query(
        req: FinanceQueryRequest,
        profile: dict[str, Any] = Depends(get_caller),
    ) -> dict[str, Any]:
        try:
            return memory_finance_query(
                active_store,
                profile,
                date_from=req.date_from,
                date_to=req.date_to,
                direction=req.direction,
                category_l1=req.category_l1,
                counterparty=req.counterparty,
                currency=req.currency,
                group_by=req.group_by,
                include_excluded=req.include_excluded,
                include_items=req.include_items,
                limit=req.limit,
            )
        except PermissionDeniedError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/ask")
    def api_ask(req: AskRequest, profile: dict[str, Any] = Depends(get_caller)) -> dict[str, Any]:
        try:
            return memory_ask(active_store, profile, active_llm, req.question, domains=req.domains)
        except (PermissionDeniedError, VaultCloudBlockedError) as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/notes")
    def api_ingest_note(req: NoteRequest, profile: dict[str, Any] = Depends(get_caller)) -> dict[str, Any]:
        _require_write(profile, tier=req.tier)
        try:
            return ingest_note(
                active_store,
                title=req.title,
                content=req.content,
                domains=req.domains,
                kind=req.kind,
                tier=req.tier,
                occurred_at=req.occurred_at,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/rules")
    def api_upsert_rule(req: RuleRequest, profile: dict[str, Any] = Depends(get_caller)) -> dict[str, Any]:
        _require_write(profile, tier=req.tier)
        try:
            return upsert_profile_rule(
                active_store,
                title=req.title,
                content=req.content,
                domain=req.domain,
                tier=req.tier,
                rule_key=req.rule_key,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/finance/import")
    def api_finance_import(
        req: FinanceImportRequest,
        profile: dict[str, Any] = Depends(get_caller),
    ) -> dict[str, Any]:
        _require_write(profile, tier="vault")
        if not profile.get("allow_financial_sql"):
            raise HTTPException(status_code=403, detail="Caller profile lacks financial permission")
        try:
            return import_finance_file(
                active_store,
                Path(req.file_path),
                provider=req.provider,
                account_label=req.account_label,
                rules_path=Path(req.rules_path) if req.rules_path else None,
            )
        except (FileNotFoundError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/sync/ai-workspaces")
    def api_sync_ai_workspaces(
        req: SyncAiWorkspacesRequest,
        profile: dict[str, Any] = Depends(get_caller),
    ) -> dict[str, Any]:
        _require_write(profile)
        return scan_ai_workspaces(
            active_store,
            config_path=Path(req.config_path) if req.config_path else None,
        )

    @app.post("/api/sync/orbit")
    def api_sync_orbit(
        req: SyncOrbitRequest,
        profile: dict[str, Any] = Depends(get_caller),
    ) -> dict[str, Any]:
        _require_write(profile, tier=req.tier)
        out: dict[str, Any] = {
            "hub_sync": sync_orbit_hub_db(active_store, Path(req.hub_db_path), tier=req.tier)
        }
        if req.orbit_pg_dsn:
            out["orbit_memory_bootstrap"] = bootstrap_from_orbit_memory(
                active_store, req.orbit_pg_dsn, default_tier=req.tier
            )
        return out

    @app.post("/api/sync/wechat-export")
    def api_sync_wechat_export(
        req: SyncWeChatExportRequest,
        profile: dict[str, Any] = Depends(get_caller),
    ) -> dict[str, Any]:
        _require_write(profile, tier=req.tier)
        return import_wechat_export_dir(active_store, Path(req.export_dir), tier=req.tier)

    @app.post("/api/extract")
    def api_extract(req: ExtractRequest, profile: dict[str, Any] = Depends(get_caller)) -> dict[str, Any]:
        _require_write(profile)
        try:
            if req.replay_deferred_vault:
                return replay_deferred_vault_events(active_store, active_llm, limit=req.limit)
            return extract_pending_events(active_store, active_llm, limit=req.limit)
        except VaultCloudBlockedError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc

    @app.post("/api/compile")
    def api_compile(req: CompileRequest, profile: dict[str, Any] = Depends(get_caller)) -> dict[str, Any]:
        _require_write(profile)
        llm_arg = active_llm if req.use_llm else None
        return compile_dirty_dossiers(active_store, llm=llm_arg, limit=req.limit)

    @app.post("/api/export-md")
    def api_export_md(
        req: ExportMarkdownRequest,
        profile: dict[str, Any] = Depends(get_caller),
    ) -> dict[str, Any]:
        _require_write(profile)
        return export_dossiers_markdown(
            active_store,
            Path(req.output_dir),
            allowed_tiers=list(profile.get("allowed_tiers") or []),
        )

    return app
