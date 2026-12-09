# Personal Memory Core Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the standalone local-first `Personal Memory Core` (`D:\project\memory-core\`) on PostgreSQL 18.3 with four-layer storage (L0 raw events & exact financial ledger -> L1 6-dimensional atomic memories & KG -> L2 per-tier rolling dossiers -> L3 permission-scoped deterministic HTTP `:8200` + stdio MCP API) and clean decoupling for the future Privacy Redaction Gateway.

**Architecture:** Single PostgreSQL 18.3 engine (`personal_memory` DB) with a dual-backend `MemoryCoreStore` contract (`PgMemoryCoreStore` for production + `SqliteTestStore` for sub-second offline unit tests). Ingestion is split into 4 pluggable adapters (ORBIT/exported-WeChat, multi-tool AI workspaces, local-only financial CSV/XLSX bills with cross-provider reconciliation, and manual notes/authoritative profile rules). Extraction and dossier compilation route all LLM calls through one `LlmGatewayClient` with hard `vault` cloud blocking in `direct` mode, while L3 recall and financial SQL queries execute 100% locally and deterministically (~10ms).

**Tech Stack:** Python 3.14, PostgreSQL 18.3 (`psycopg2-binary`, `pg_trgm`), FastAPI + Uvicorn (`:8200`), Pydantic v2, `httpx` (`trust_env=False` for localhost), `openpyxl` (XLSX bank/WeChat Pay bills), `PyYAML` (workspace/finance rule configs), standard `unittest` + `fastapi.testclient`, stdio JSON-RPC MCP server.

**Spec:** `D:\project\memory-core\docs\superpowers\specs\2026-12-09-personal-memory-core-design.md` (and approved full design artifact `personal-memory-core-design.md`)

## Global Constraints

- Standalone project root: `D:\project\memory-core\`, PostgreSQL 18.3 database `personal_memory`, HTTP port `127.0.0.1:8200` (never collide with ORBIT `:8000`, `:8100`, `:5678`).
- Financial amounts MUST be stored as exact integer fen (`amount_cents: int` / `BIGINT`), NEVER floats; multi-currency SQL totals MUST always `GROUP BY currency`.
- Sensitivity tiers are strictly ordered: `public` (0) < `work` (1) < `personal` (2) < `vault` (3).
- `sensitivity_tier` is an absolute SQL `WHERE` security wall across all tables (`compiled_dossiers` via `max_tier`, `memory_atoms`, `kg_nodes`, `kg_edges`, `raw_events`, `fact_transactions`).
- `MEMORY_LLM_GATEWAY_MODE` defaults to `"direct"`; while `"direct"`, `vault` data MUST NEVER be sent to any LLM endpoint (`raw_events` parked as `extract_status="deferred_vault"`, `LlmGatewayClient` raises `VaultCloudBlockedError`).
- Personal WeChat ingestion MUST NOT extract, bundle, or execute any third-party WeChat DB decryption/hook `.exe`; it only parses user-exported standard files (`JSON`, `CSV`, `TXT`, `HTML`, `MD`).
- FastAPI app MUST use factory `create_app()` (never module-level global instance); local HTTP calls MUST pass `trust_env=False`.
- No Neo4j, Qdrant, Elasticsearch, or external broker dependencies; `pgvector` is optional auto-detected only.

## Review Focus

- **Chinese Alipay/WeChat Pay CSV/XLSX encoding & formatting quirks**: GBK or UTF-8-BOM files with 10–25 preamble comment lines before the header row, `¥1,234.50` / `￥-50.00` currency symbols and commas, and trailing whitespace/tabs must parse to exact integer `amount_cents` without crashing or losing fen precision. *(Pinned in Task 2)*
- **Cross-provider double-counting (Bank + Alipay/WeChat Pay) & transfers/refunds/multi-currency**: Importing both a bank statement (`财付通`/`支付宝` generic debit) and an Alipay/WeChat Pay bill for the same purchase within ±3 minutes with identical `amount_cents` and `currency` must link `reconciled_with_id` and mark the generic bank row `exclude_from_totals=True`; internal transfers and credit card repayments must default to `exclude_from_totals=True`; USD and CNY rows must never be summed together. *(Pinned in Task 2 & Task 5)*
- **Cross-tier leakage through shared dossiers or multi-domain `vault` atoms**: A caller with `allowed_tiers=["public", "work"]` and `allow_financial_sql=False` querying `self:core`, a shared person, or `domains=["work"]` when an atom has `domains=["work", "finance_invest"]` and `sensitivity_tier="vault"` must receive ONLY the `work` dossier projection, zero `personal`/`vault` atoms/edges/raw events, and `403 Forbidden` on `memory_finance_query`. *(Pinned in Task 4, Task 5 & Task 6)*
- **Accidental cloud transmission of `vault` data before Project 2 Privacy Gateway is live**: Under `MEMORY_LLM_GATEWAY_MODE="direct"`, `extract_pending_events` must transition `vault` `raw_events` to `deferred_vault` without invoking `LlmGatewayClient`, `compile_dirty_dossiers` must exclude `vault` atoms from cloud LLM prompts, and calling `LlmGatewayClient.chat_json(..., tier="vault")` directly must raise `VaultCloudBlockedError`. *(Pinned in Task 4)*
- **Chat inference overwriting an explicit `profile_rule` (Self Manual)**: When incoming chat extraction produces a conflicting `preference` or `decision` for the same entity/domain as an existing `kind="profile_rule"` (`confidence=1.0`), the `profile_rule` must remain `state="active"` and never be marked `superseded`. *(Pinned in Task 4)*

---

## File Structure

- `D:\project\memory-core\pyproject.toml`, `requirements.txt`, `.gitignore`: Package metadata, pinned deps, ignore rules (`data/`, `.env`, `__pycache__/`).
- `D:\project\memory-core\config\finance_rules.yaml`: Default local Chinese merchant/category/transfer/repayment rules.
- `D:\project\memory-core\config\ai_workspaces.example.yaml`: Default discovered AI workspace paths & include/exclude globs.
- `D:\project\memory-core\memory_core\config.py`: `MemoryConfig`, `TIER_ORDER`, `VALID_TIERS`, `VALID_KINDS`, `VALID_STATES`, `VALID_NODE_TYPES`, `DEFAULT_DOMAINS`, `tier_rank()`, `tiers_up_to()`.
- `D:\project\memory-core\memory_core\store.py`: `MemoryCoreStore` base interface, `PgMemoryCoreStore` (PostgreSQL 18.3 schema + `pg_trgm` + CRUD + queries), `SqliteTestStore` (same contract for fast unit tests).
- `D:\project\memory-core\memory_core\adapters\finance_bills.py`: Official Alipay CSV, WeChat Pay CSV/XLSX, Bank CSV/XLSX parsers, `parse_amount_cents()`, rule classifier, `reconcile_cross_provider_transactions()`, `import_finance_file()`.
- `D:\project\memory-core\memory_core\adapters\orbit_wechat.py`: `sync_orbit_hub_db()`, `bootstrap_from_orbit_memory()`, `import_wechat_export_dir()` (JSON/CSV/TXT/HTML/MD).
- `D:\project\memory-core\memory_core\adapters\ai_workspaces.py`: Incremental scanners for Antigravity, Codex, Claude Code, WorkBuddy, OpenClaw, project docs (`README.md`/`AGENTS.md`/`docs/**/*.md`), and inbox folder.
- `D:\project\memory-core\memory_core\adapters\manual_notes.py`: `ingest_note()` and `upsert_profile_rule()` (`confidence=1.0`, `kind="profile_rule"`).
- `D:\project\memory-core\memory_core\llm_client.py`: `LlmGatewayClient`, `VaultCloudBlockedError`, gateway headers (`X-Memory-Sensitivity-Tier`, `X-Memory-Purpose`).
- `D:\project\memory-core\memory_core\pipeline.py`: `extract_pending_events()`, `evolve_or_insert_atom()`, `compile_dirty_dossiers()`, `compile_finance_monthly_dossier()`, `export_dossiers_markdown()`.
- `D:\project\memory-core\memory_core\recall.py`: `PermissionDeniedError`, `memory_recall()`, `memory_dossier()`, `memory_finance_query()`, `memory_ask()`.
- `D:\project\memory-core\memory_core\api.py`: `create_app(store=None, config=None, llm_client=None)` FastAPI factory with Bearer auth on `caller_profiles`.
- `D:\project\memory-core\memory_core\mcp_server.py`: Standard stdio JSON-RPC MCP server exposing 7 tools.
- `D:\project\memory-core\run.py`: CLI & server entry point (`--init-db`, `--seed-profiles`, `--export-md`, HTTP server on `127.0.0.1:8200`).

---

### Task 1: Project Scaffolding, Config & Dual-Backend MemoryCoreStore (PG 18 + SQLite Test Store)

**Files:**
- Create: `D:\project\memory-core\pyproject.toml`
- Create: `D:\project\memory-core\requirements.txt`
- Create: `D:\project\memory-core\.gitignore`
- Create: `D:\project\memory-core\memory_core\__init__.py`
- Create: `D:\project\memory-core\memory_core\config.py`
- Create: `D:\project\memory-core\memory_core\store.py`
- Test: `D:\project\memory-core\tests\test_store_and_schema.py`

**Interfaces:**
- Consumes: None (foundation task).
- Produces:
  - `memory_core.config`:
    - `TIER_ORDER: dict[str, int]` (`{"public": 0, "work": 1, "personal": 2, "vault": 3}`)
    - `VALID_TIERS`, `VALID_KINDS`, `VALID_STATES`, `VALID_NODE_TYPES`, `DEFAULT_DOMAINS`
    - `tier_rank(tier: str) -> int`
    - `tiers_up_to(max_tier: str) -> list[str]`
    - `MemoryConfig.from_env() -> MemoryConfig` (fields: `pg_dsn`, `http_host`, `http_port=8200`, `llm_base_url`, `llm_api_key`, `llm_model`, `llm_gateway_mode="direct"`, `allow_cloud_tiers=("public", "work", "personal")`, `data_dir`)
  - `memory_core.store`:
    - `hash_token(raw_token: str) -> str`
    - `MemoryCoreStore` protocol / base class implemented identically by `PgMemoryCoreStore(dsn: str)` and `SqliteTestStore(db_path: str | Path = ":memory:")` with methods:
      - `init_schema() -> dict[str, Any]`
      - `list_domains() -> list[dict[str, Any]]`, `upsert_domain(code: str, name: str, description: str = "", parent_code: str | None = None, sort_order: int = 100) -> None`
      - `upsert_source(source: dict[str, Any]) -> None`, `get_source(source_id: str) -> dict[str, Any] | None`, `list_sources() -> list[dict[str, Any]]`
      - `insert_raw_events(events: list[dict[str, Any]]) -> dict[str, int]` (`{"inserted": int, "skipped": int}`)
      - `list_raw_events(extract_status: str | None = None, allowed_tiers: list[str] | None = None, ids: list[int] | None = None, limit: int = 50) -> list[dict[str, Any]]`
      - `update_raw_event_status(event_id: int, status: str, error: str = "") -> None`
      - `insert_transactions(rows: list[dict[str, Any]]) -> dict[str, int]`
      - `list_transactions(date_from: str | None = None, date_to: str | None = None, provider: str | None = None, direction: str | None = None, category_l1: str | None = None, counterparty: str | None = None, currency: str | None = None, include_excluded: bool = False, limit: int = 500) -> list[dict[str, Any]]`
      - `mark_transaction_reconciled(tx_id: int, reconciled_with_id: int, exclude_from_totals: bool = True) -> None`
      - `aggregate_transactions(date_from: str | None = None, date_to: str | None = None, direction: str | None = None, category_l1: str | None = None, counterparty: str | None = None, group_by: str = "category_l1", include_excluded: bool = False) -> list[dict[str, Any]]`
      - `upsert_kg_node(node: dict[str, Any]) -> int`, `get_kg_nodes(ids: list[int] | None = None, allowed_tiers: list[str] | None = None, query: str = "", limit: int = 50) -> list[dict[str, Any]]`
      - `upsert_kg_edge(edge: dict[str, Any]) -> int`, `get_kg_edges_for_nodes(node_ids: list[int], allowed_tiers: list[str], limit: int = 50) -> list[dict[str, Any]]`
      - `upsert_memory_atom(atom: dict[str, Any]) -> int`, `get_memory_atom(atom_id: int) -> dict[str, Any] | None`, `mark_atom_superseded(old_atom_id: int, new_atom_id: int, new_state: str = "superseded") -> None`
      - `query_memory_atoms(allowed_tiers: list[str], domains: list[str] | None = None, entity_ids: list[int] | None = None, kinds: list[str] | None = None, states: list[str] | None = None, time_from: str | None = None, time_to: str | None = None, query: str = "", limit: int = 30) -> list[dict[str, Any]]`
      - `mark_dossier_dirty(dossier_key: str, max_tier: str, dossier_type: str, title: str, domain_code: str = "", entity_id: int | None = None, period_label: str = "") -> None`
      - `list_dirty_dossiers(limit: int = 50) -> list[dict[str, Any]]`, `save_compiled_dossier(dossier_key: str, max_tier: str, summary_md: str, structured_json: dict[str, Any], source_atom_ids: list[int]) -> dict[str, Any]`
      - `get_dossier(dossier_key: str, allowed_tiers: list[str]) -> dict[str, Any] | None`, `search_dossiers(allowed_tiers: list[str], domains: list[str] | None = None, query: str = "", limit: int = 5) -> list[dict[str, Any]]`, `list_all_dossiers(allowed_tiers: list[str] | None = None) -> list[dict[str, Any]]`
      - `upsert_caller_profile(profile: dict[str, Any]) -> None`, `get_caller_profile(profile_id: str) -> dict[str, Any] | None`, `authenticate_token(raw_token: str) -> dict[str, Any] | None`
      - `get_stats() -> dict[str, int]`

- [ ] **Step 1: Initialize git repo in `D:\project\memory-core` and write failing test `tests/test_store_and_schema.py`**

```python
class TestStoreAndSchema(unittest.TestCase):
    def test_schema_seeds_seven_domains_and_dedups_events_and_transactions(self):
        store = SqliteTestStore(":memory:")
        store.init_schema()
        codes = {d["code"] for d in store.list_domains()}
        self.assertEqual(
            codes,
            {"work", "finance_invest", "growth", "relationships", "life_health", "design_creative", "tools_ai"},
        )
        store.upsert_source({"source_id": "src_note", "source_type": "manual_note", "display_name": "Notes"})
        ev = {
            "source_id": "src_note", "source_type": "manual_note", "title": "T",
            "content_text": "hello", "occurred_at": "2026-12-09T10:00:00+08:00",
            "sensitivity_tier": "personal", "dedup_hash": "h1",
        }
        self.assertEqual(store.insert_raw_events([ev, ev]), {"inserted": 1, "skipped": 1})

    def test_compiled_dossiers_per_tier_projection_and_caller_profile_auth(self):
        store = SqliteTestStore(":memory:")
        store.init_schema()
        store.mark_dossier_dirty("self:core", "work", "self_profile", "Self (Work)")
        store.save_compiled_dossier("self:core", "work", "work summary", {"focus": ["ORBIT"]}, [1])
        store.mark_dossier_dirty("self:core", "personal", "self_profile", "Self (Personal)")
        store.save_compiled_dossier("self:core", "personal", "personal summary", {"focus": ["Secret"]}, [1, 2])

        work_view = store.get_dossier("self:core", allowed_tiers=["public", "work"])
        self.assertIsNotNone(work_view)
        self.assertEqual(work_view["max_tier"], "work")
        self.assertEqual(work_view["summary_md"], "work summary")

        full_view = store.get_dossier("self:core", allowed_tiers=["public", "work", "personal", "vault"])
        self.assertEqual(full_view["max_tier"], "personal")

        store.upsert_caller_profile({
            "profile_id": "orbit_work_agent",
            "display_name": "ORBIT Work",
            "token_hash": hash_token("tok-work"),
            "allowed_tiers": ["public", "work"],
            "allowed_domains": ["work"],
            "allow_financial_sql": False,
            "can_write": False,
        })
        prof = store.authenticate_token("tok-work")
        self.assertIsNotNone(prof)
        self.assertEqual(prof["profile_id"], "orbit_work_agent")
        self.assertIsNone(store.authenticate_token("wrong-tok"))
```

- [ ] **Step 2: Run test to verify it fails**

Run: `Set-Location D:\project\memory-core; python -m unittest tests/test_store_and_schema.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'memory_core'`

- [ ] **Step 3: Create `pyproject.toml`, `requirements.txt`, `.gitignore`, `memory_core/config.py`, and `memory_core/store.py`**

Implement `MemoryConfig` and tier helpers in `memory_core/config.py`. Implement full PostgreSQL 18 DDL (all 9 tables + GIN/`pg_trgm` indexes + optional `pgvector` savepoint probe) in `PgMemoryCoreStore` and matching SQLite implementation in `SqliteTestStore`. Ensure `get_dossier(dossier_key, allowed_tiers)` picks the highest `max_tier` present in `allowed_tiers` (never higher!). Ensure `query_memory_atoms` always filters `sensitivity_tier IN allowed_tiers`, `domains` overlap when `domains` is provided, and sorts `kind == 'profile_rule'` first before `importance DESC, occurred_at DESC`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `Set-Location D:\project\memory-core; python -W default -m unittest tests/test_store_and_schema.py -v`
Expected: PASS (0 warnings)

- [ ] **Step 5: Commit**

```powershell
Set-Location D:\project\memory-core
git init
git add pyproject.toml requirements.txt .gitignore memory_core tests/test_store_and_schema.py docs/superpowers
git commit -m "feat(core): scaffold project, config, and dual-backend 4-layer store"
```

---

### Task 2: Financial Bill Parser, Local Rule Classifier & Cross-Provider Reconciliation

**Files:**
- Create: `D:\project\memory-core\config\finance_rules.yaml`
- Create: `D:\project\memory-core\memory_core\adapters\__init__.py`
- Create: `D:\project\memory-core\memory_core\adapters\finance_bills.py`
- Test: `D:\project\memory-core\tests\test_finance_bills.py`

**Interfaces:**
- Consumes: `MemoryCoreStore.upsert_source`, `insert_transactions`, `list_transactions`, `mark_transaction_reconciled`, `mark_dossier_dirty` from Task 1.
- Produces:
  - `parse_amount_cents(raw: str | int | float) -> int` (uses `Decimal`, strips `¥`/`￥`/`$`/`,`/spaces, rounds to integer fen; raises `ValueError` on invalid input)
  - `load_finance_rules(path: Path | None = None) -> dict[str, Any]`
  - `classify_transaction(counterparty: str, memo: str, direction: str, raw_category: str = "", rules: dict[str, Any] | None = None) -> dict[str, Any]` -> `{"tx_nature", "category_l1", "category_l2", "exclude_from_totals"}`
  - `parse_bill_file(path: Path, provider: str = "auto", account_label: str = "") -> tuple[str, list[dict[str, Any]]]` (auto-detects `alipay` / `wechat_pay` / `bank` across GBK/UTF-8-BOM CSV and `.xlsx`, skips preamble rows to real header)
  - `reconcile_cross_provider_transactions(store: MemoryCoreStore, window_sec: int = 180) -> dict[str, int]` (`{"reconciled": int}`)
  - `import_finance_file(store: MemoryCoreStore, path: Path, provider: str = "auto", account_label: str = "", rules_path: Path | None = None) -> dict[str, Any]` (inserts transactions, runs reconciliation, marks affected `finance:YYYY-MM` dossiers dirty under `max_tier="vault"`)

- [ ] **Step 1: Write failing tests in `tests/test_finance_bills.py` (covering Review Focus #1 & #2)**

```python
class TestFinanceBills(unittest.TestCase):
    def test_parse_gbk_alipay_csv_with_preamble_and_yen_commas(self):
        # Create temp GBK Alipay CSV with 5 preamble lines, header row, amount "¥1,234.50", refund row, and credit repayment row
        # Assert exact amount_cents == 123450, refund tx_nature == "refund", repayment exclude_from_totals == True
        # Re-importing same file inserts 0 new rows (100% idempotent dedup)

    def test_parse_wechat_pay_xlsx_and_multi_currency(self):
        # Create temp .xlsx via openpyxl with preamble lines + CNY & USD rows
        # Assert exact integer fen and preserved currency ("CNY", "USD")

    def test_cross_provider_reconciliation_prevents_bank_and_alipay_double_counting(self):
        # Import Bank CSV row: 2026-12-05 12:00:30, out, 128.50, counterparty="财付通-微信支付"
        # Import WeChat Pay CSV row: 2026-12-05 12:00:05, out, ¥128.50, counterparty="美团外卖"
        # Assert reconciled == 1, bank row has exclude_from_totals=True & reconciled_with_id == wx_row.id,
        # and store.aggregate_transactions(direction="out") totals exact 12850 fen (NOT 25700!)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `Set-Location D:\project\memory-core; python -m unittest tests/test_finance_bills.py -v`
Expected: FAIL with `ModuleNotFoundError`

- [ ] **Step 3: Create `config/finance_rules.yaml` and implement `memory_core/adapters/finance_bills.py`**

Use `decimal.Decimal` in `parse_amount_cents` (zero float drift). Detect encoding (`utf-8-sig`, `gb18030`, `gbk`) and scan the first 40 lines for known Chinese bill header columns (`交易时间`/`记账日期` + `金额`/`交易金额(元)`/`支出`). Implement cross-provider reconciliation matching bank `out` rows whose counterparty/memo contains any of `("支付宝", "财付通", "微信支付", "网联", "银联代扣")` against non-bank `alipay`/`wechat_pay` `out` rows within `abs(t1 - t2) <= window_sec` and exact `(amount_cents, currency)`. Mark `finance:YYYY-MM` dirty for every touched month.

- [ ] **Step 4: Run tests to verify they pass**

Run: `Set-Location D:\project\memory-core; python -W default -m unittest tests/test_finance_bills.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```powershell
Set-Location D:\project\memory-core
git add config/finance_rules.yaml memory_core/adapters tests/test_finance_bills.py
git commit -m "feat(finance): add GBK/XLSX bill parsers, local classifier, and cross-provider reconciliation"
```

---

### Task 3: Multi-Source Ingest Adapters (ORBIT/WeChat Export, AI Workspaces & Manual Notes)

**Files:**
- Create: `D:\project\memory-core\config\ai_workspaces.example.yaml`
- Create: `D:\project\memory-core\memory_core\adapters\orbit_wechat.py`
- Create: `D:\project\memory-core\memory_core\adapters\ai_workspaces.py`
- Create: `D:\project\memory-core\memory_core\adapters\manual_notes.py`
- Test: `D:\project\memory-core\tests\test_adapters_wechat_and_ai.py`

**Interfaces:**
- Consumes: `MemoryCoreStore.upsert_source`, `get_source`, `insert_raw_events`, `upsert_kg_node`, `upsert_kg_edge`, `upsert_memory_atom`, `mark_dossier_dirty` from Task 1.
- Produces:
  - `memory_core.adapters.orbit_wechat`:
    - `sync_orbit_hub_db(store: MemoryCoreStore, hub_db_path: Path, tier: str = "work") -> dict[str, int]` (reads SQLite `messages` + `contacts` incrementally via cursor `last_msg_id`, slices by 4h/day per chat into `raw_events`)
    - `bootstrap_from_orbit_memory(store: MemoryCoreStore, orbit_pg_dsn: str, default_tier: str = "work") -> dict[str, int]` (one-time copy of `kg_nodes`, `kg_edges`, and extracted `memory_episodes` -> `memory_atoms` without LLM calls)
    - `import_wechat_export_dir(store: MemoryCoreStore, export_dir: Path, tier: str = "personal") -> dict[str, int]` (parses `.json`, `.csv`, `.txt`, `.html`, `.md` exported files; NEVER executes `.exe`/`.bat`/`.zip`)
  - `memory_core.adapters.ai_workspaces`:
    - `scan_ai_workspaces(store: MemoryCoreStore, config_path: Path | None = None, roots_override: list[dict[str, Any]] | None = None) -> dict[str, int]` (supports `ai_antigravity`, `ai_codex`, `ai_claude`, `ai_workbuddy`, `ai_openclaw`, `ai_project_doc`, `ai_inbox`; skips `.git`, `node_modules`, `cache`, `blobs`, `.env`, keys, binaries; tracks file `(mtime_ns, size, sha256)` cursor for incremental sync; strips verbose tool logs from `.jsonl` transcripts keeping user prompts & assistant conclusions)
  - `memory_core.adapters.manual_notes`:
    - `ingest_note(store: MemoryCoreStore, title: str, content: str, domains: list[str] | None = None, kind: str = "fact", tier: str = "personal", occurred_at: str | None = None) -> dict[str, Any]` (inserts `raw_event` + direct `memory_atom` + marks affected dossiers dirty)
    - `upsert_profile_rule(store: MemoryCoreStore, title: str, content: str, domain: str = "growth", tier: str = "personal", rule_key: str | None = None) -> dict[str, Any]` (writes authoritative `kind="profile_rule"`, `confidence=1.0`, `importance=2.0`, marks `self:core` & `domain:<domain>` dirty)

- [ ] **Step 1: Write failing tests in `tests/test_adapters_wechat_and_ai.py`**

```python
class TestAdaptersWeChatAndAi(unittest.TestCase):
    def test_orbit_hub_db_incremental_sync_and_cursor_idempotency(self):
        # Build temp SQLite mimicking hub.db contacts/messages; sync twice -> first inserts, second skips 0 duplicates
        # Insert 1 new message -> third sync imports only delta

    def test_wechat_export_dir_parses_json_csv_txt_and_ignores_executables(self):
        # Temp dir with chat.json, chat.csv, chat.txt, and dummy tool.exe / archive.zip
        # Assert JSON/CSV/TXT messages imported under tier='personal', exe/zip skipped cleanly

    def test_ai_workspace_scanner_handles_antigravity_claude_workbuddy_and_skips_secrets(self):
        # Temp tree mimicking Antigravity transcript.jsonl + md, Claude history.jsonl, WorkBuddy USER.md,
        # D:\project\demo\README.md + .env + node_modules\a.md
        # Assert high-signal docs/conversations ingested, .env and node_modules skipped, re-scan skips unchanged files

    def test_manual_note_and_authoritative_profile_rule(self):
        # upsert_profile_rule creates kind='profile_rule', confidence=1.0 and marks self:core dirty
```

- [ ] **Step 2: Run test to verify it fails**

Run: `Set-Location D:\project\memory-core; python -m unittest tests/test_adapters_wechat_and_ai.py -v`
Expected: FAIL with `ModuleNotFoundError`

- [ ] **Step 3: Create `config/ai_workspaces.example.yaml` and implement the 3 adapter modules**

Ensure `ai_workspaces.py` enforces an explicit secret/noise denylist (`*.env*`, `*secret*`, `*key*`, `*token*`, `.git`, `node_modules`, `cache`, `blobs`, `*.exe`, `*.dll`, `*.zip`, files > 2 MB) and chunks large Markdown/JSONL files cleanly (~3000 chars per `raw_event`) with deterministic `dedup_hash`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `Set-Location D:\project\memory-core; python -W default -m unittest tests/test_adapters_wechat_and_ai.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```powershell
Set-Location D:\project\memory-core
git add config/ai_workspaces.example.yaml memory_core/adapters tests/test_adapters_wechat_and_ai.py
git commit -m "feat(adapters): add ORBIT/WeChat export, AI workspace scanner, and manual note adapters"
```

---

### Task 4: Gateway-Ready LLM Client, Extract-and-Evolve Pipeline & Per-Tier Dossier Compiler

**Files:**
- Create: `D:\project\memory-core\memory_core\llm_client.py`
- Create: `D:\project\memory-core\memory_core\pipeline.py`
- Test: `D:\project\memory-core\tests\test_pipeline_extract_compile.py`

**Interfaces:**
- Consumes: `MemoryConfig`, `tiers_up_to`, `MemoryCoreStore` (Task 1).
- Produces:
  - `memory_core.llm_client`:
    - `class VaultCloudBlockedError(RuntimeError)`
    - `class LlmGatewayClient`:
      - `__init__(self, config: MemoryConfig, transport: Any | None = None)`
      - `chat_json(self, system_prompt: str, user_prompt: str, *, tier: str, purpose: str) -> dict[str, Any]` (raises `VaultCloudBlockedError` if `tier == "vault"` and `config.llm_gateway_mode != "redacting"`; sends `X-Memory-Sensitivity-Tier` and `X-Memory-Purpose` headers; uses `httpx.Client(trust_env=False)` for localhost URLs)
  - `memory_core.pipeline`:
    - `evolve_or_insert_atom(store: MemoryCoreStore, new_atom: dict[str, Any], supersedes_atom_id: int | None = None) -> int` (NEVER supersedes an existing atom whose `kind == "profile_rule"` and `confidence >= 1.0`)
    - `extract_pending_events(store: MemoryCoreStore, llm: LlmGatewayClient, limit: int = 20) -> dict[str, int]` (`{"processed", "extracted", "deferred_vault", "failed"}`)
    - `replay_deferred_vault_events(store: MemoryCoreStore, llm: LlmGatewayClient, limit: int = 20) -> dict[str, int]` (only runs when `llm.config.llm_gateway_mode == "redacting"`, else raises `VaultCloudBlockedError`)
    - `compile_finance_monthly_dossier(store: MemoryCoreStore, period_label: str) -> dict[str, Any]` (100% local SQL per-currency totals + top categories + top 10 expenses; saves `finance:<period>` with `max_tier="vault"` and upserts sanitized `financial_summary` atom without bank account numbers)
    - `compile_dirty_dossiers(store: MemoryCoreStore, llm: LlmGatewayClient | None = None, limit: int = 30) -> dict[str, int]` (strictly filters input atoms to `tiers_up_to(max_tier)`; skips cloud LLM for `vault` non-finance dossiers while in `direct` mode; handles `finance_monthly` locally without LLM)
    - `export_dossiers_markdown(store: MemoryCoreStore, output_dir: Path, allowed_tiers: list[str] | None = None) -> dict[str, Any]` (one-way read-only `.md` export)

- [ ] **Step 1: Write failing tests in `tests/test_pipeline_extract_compile.py` (covering Review Focus #3, #4 & #5)**

```python
class TestPipelineExtractAndCompile(unittest.TestCase):
    def test_vault_event_parked_as_deferred_vault_and_client_blocks_direct_cloud(self):
        # With gateway_mode='direct', LlmGatewayClient.chat_json(..., tier='vault', purpose='extract') raises VaultCloudBlockedError
        # extract_pending_events parks a tier='vault' raw_event to extract_status='deferred_vault' with 0 LLM calls

    def test_profile_rule_never_superseded_by_chat_extraction_while_decision_evolves(self):
        # Insert profile_rule (confidence=1.0) and an old decision atom
        # Fake LLM returns new preference trying to supersede profile_rule AND new decision superseding old decision
        # Assert profile_rule stays state='active' (superseded_by_id=None), while old decision becomes state='superseded'

    def test_per_tier_dossier_compilation_and_local_sql_finance_monthly(self):
        # Seed work atom ("ORBIT launch") + personal atom ("Family trip") + vault transactions (CNY + USD)
        # Mark self:core dirty for max_tier='work' and max_tier='personal', plus finance:2026-12
        # Assert LLM prompt for self:core@work NEVER contains "Family trip"
        # Assert finance:2026-12 compiles with 0 LLM calls and exact CNY/USD SQL metrics in structured_json
        # Assert export_dossiers_markdown writes valid UTF-8 .md files
```

- [ ] **Step 2: Run test to verify it fails**

Run: `Set-Location D:\project\memory-core; python -m unittest tests/test_pipeline_extract_compile.py -v`
Expected: FAIL with `ModuleNotFoundError`

- [ ] **Step 3: Implement `memory_core/llm_client.py` and `memory_core/pipeline.py`**

Implement `LlmGatewayClient` with strict tier guard + JSON extraction helper. Implement extraction prompt (passing existing active `decision`/`preference`/`commitment` candidates for the same domain/entities so LLM can return `supersedes_atom_id`), strict `profile_rule` protection in `evolve_or_insert_atom`, per-tier dirty marking (`work` atom dirties `work` & `personal` & `vault` projections; `personal` atom dirties ONLY `personal` & `vault`, NEVER `work`!), local SQL `compile_finance_monthly_dossier`, and deterministic `export_dossiers_markdown`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `Set-Location D:\project\memory-core; python -W default -m unittest tests/test_pipeline_extract_compile.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```powershell
Set-Location D:\project\memory-core
git add memory_core/llm_client.py memory_core/pipeline.py tests/test_pipeline_extract_compile.py
git commit -m "feat(pipeline): add gateway LLM client, conflict evolution, and per-tier dossier compiler"
```

---

### Task 5: Deterministic L3 Recall Engine & Permission-Scoped Financial SQL

**Files:**
- Create: `D:\project\memory-core\memory_core\recall.py`
- Test: `D:\project\memory-core\tests\test_recall_and_security.py`

**Interfaces:**
- Consumes: `MemoryCoreStore` (Task 1), `LlmGatewayClient` (Task 4, only for optional `memory_ask`).
- Produces:
  - `class PermissionDeniedError(PermissionError)`
  - `memory_recall(store: MemoryCoreStore, profile: dict[str, Any], *, query: str = "", domains: list[str] | None = None, entity_ids: list[int] | None = None, kinds: list[str] | None = None, time_from: str | None = None, time_to: str | None = None, include_history: bool = False, limit: int = 20) -> dict[str, Any]`
    - Returns `{"dossiers": [...], "atoms": [...], "kg_nodes": [...], "kg_edges": [...], "raw_evidence": [...], "applied_scope": {"allowed_tiers": [...], "effective_domains": [...]}}`
    - 100% local deterministic SQL (0 LLM calls).
  - `memory_dossier(store: MemoryCoreStore, profile: dict[str, Any], *, dossier_key: str = "", domain_code: str = "", entity_name: str = "") -> dict[str, Any] | None`
  - `memory_finance_query(store: MemoryCoreStore, profile: dict[str, Any], *, date_from: str | None = None, date_to: str | None = None, direction: str | None = None, category_l1: str | None = None, counterparty: str | None = None, group_by: str = "category_l1", include_excluded: bool = False, include_items: bool = True, limit: int = 50) -> dict[str, Any]`
    - Raises `PermissionDeniedError` if `not profile["allow_financial_sql"]` or `"vault" not in profile["allowed_tiers"]`.
    - Returns `{"summary_by_currency": [...], "groups": [...], "items": [...]}`.
  - `memory_ask(store: MemoryCoreStore, profile: dict[str, Any], llm: LlmGatewayClient, question: str) -> dict[str, Any]` (optional synthesis wrapper calling `memory_recall` first, then `llm.chat_json(..., purpose="recall_qa")`).

- [ ] **Step 1: Write failing security & recall tests in `tests/test_recall_and_security.py` (covering Review Focus #2 & #3)**

```python
class TestRecallAndSecurity(unittest.TestCase):
    def test_work_agent_cannot_leak_personal_or_vault_via_dossier_multidomain_kg_or_finance(self):
        # Seed:
        #  - work atom (domains=['work'], tier='work')
        #  - vault cross-domain atom (domains=['work', 'finance_invest'], tier='vault') linked to shared person node + vault raw_event
        #  - personal atom (domains=['relationships'], tier='personal') + personal kg_edge
        #  - self:core@work and self:core@personal dossiers
        #  - fact_transactions rows
        # Call memory_recall with orbit_work_agent (allowed_tiers=['public', 'work'], allowed_domains=['work'], allow_financial_sql=False)
        # Assert: only work dossier & work atom returned; vault cross-domain atom, personal edge, and vault raw_event NEVER appear
        # Assert: memory_finance_query raises PermissionDeniedError

    def test_active_default_vs_include_history_and_multicurrency_finance_query(self):
        # Seed active atom superseding old atom -> default recall omits superseded, include_history=True returns both
        # Seed CNY + USD transactions + 1 reconciled excluded bank row -> personal_copilot finance query returns separate CNY & USD totals excluding the reconciled row
```

- [ ] **Step 2: Run test to verify it fails**

Run: `Set-Location D:\project\memory-core; python -m unittest tests/test_recall_and_security.py -v`
Expected: FAIL with `ModuleNotFoundError`

- [ ] **Step 3: Implement `memory_core/recall.py`**

Enforce `effective_domains` intersection when `profile["allowed_domains"]` is non-empty (if caller requests a domain outside `profile["allowed_domains"]`, return empty/raise `PermissionDeniedError`). Restrict `kg_nodes`, `kg_edges`, and `raw_evidence` strictly to IDs referenced by the returned authorized `atoms` AND filtered by `allowed_tiers`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `Set-Location D:\project\memory-core; python -W default -m unittest tests/test_recall_and_security.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```powershell
Set-Location D:\project\memory-core
git add memory_core/recall.py tests/test_recall_and_security.py
git commit -m "feat(recall): add deterministic L3 recall engine and tier-enforced financial SQL"
```

---

### Task 6: FastAPI HTTP Server (`:8200`), Stdio MCP Server, CLI Launcher & Live PG 18 Verification

**Files:**
- Create: `D:\project\memory-core\memory_core\api.py`
- Create: `D:\project\memory-core\memory_core\mcp_server.py`
- Create: `D:\project\memory-core\run.py`
- Test: `D:\project\memory-core\tests\test_api_and_mcp.py`

**Interfaces:**
- Consumes: All modules from Tasks 1–5.
- Produces:
  - `memory_core.api.create_app(store: MemoryCoreStore | None = None, config: MemoryConfig | None = None, llm_client: LlmGatewayClient | None = None) -> FastAPI`:
    - `GET /api/health` (no auth; returns `ok`, `backend`, `stats`, `gateway_mode`)
    - Auth-protected (Bearer token -> `caller_profiles`):
      - `POST /api/recall`
      - `GET /api/dossier/{dossier_key:path}`
      - `POST /api/finance/query` (`403` when `PermissionDeniedError`)
      - `POST /api/notes` (`403` when `not profile["can_write"]`)
      - `POST /api/rules` (`403` when `not profile["can_write"]`)
      - `POST /api/finance/import` (`403` when `not profile["can_write"]`)
      - `POST /api/sync/ai-workspaces` / `POST /api/sync/orbit` / `POST /api/compile` / `POST /api/export-md` (`403` when `not profile["can_write"]`)
  - `memory_core.mcp_server`:
    - `handle_mcp_request(msg: dict[str, Any], *, store: MemoryCoreStore, profile: dict[str, Any], llm: LlmGatewayClient) -> dict[str, Any] | None` (JSON-RPC 2.0 `initialize`, `tools/list`, `tools/call` for the 7 tools: `memory_recall`, `memory_dossier`, `memory_finance_query`, `memory_ingest_note`, `memory_upsert_rule`, `memory_sync_source`, `memory_compile_dirty`)
    - `run_stdio_server()` reading line-delimited JSON-RPC from stdin and writing to stdout.
  - `run.py`:
    - `python run.py --init-db` (creates `personal_memory` DB & tables on PostgreSQL 18.3, seeds default caller profiles & prints generated local tokens once)
    - `python run.py --export-md <dir>`
    - `python run.py` (starts Uvicorn `memory_core.api:create_app --factory --host 127.0.0.1 --port 8200`)

- [ ] **Step 1: Write failing tests in `tests/test_api_and_mcp.py`**

```python
class TestApiAndMcp(unittest.TestCase):
    def test_http_api_bearer_auth_401_403_and_recall_write_flow(self):
        # Create TestClient(create_app(store=SqliteTestStore(":memory:"))) with personal_copilot & orbit_work_agent tokens
        # Assert missing/invalid token -> 401
        # Assert orbit_work_agent POST /api/finance/query -> 403, POST /api/notes -> 403
        # Assert personal_copilot POST /api/rules -> 200, POST /api/recall -> returns rule

    def test_mcp_tools_list_and_tools_call_dispatch(self):
        # Call handle_mcp_request for tools/list -> assert all 7 tool names present
        # Call tools/call memory_upsert_rule + memory_recall -> assert structured JSON result
        # Call tools/call memory_finance_query as orbit_work_agent -> assert MCP error/isError=True (no leak)

    def test_live_postgresql18_schema_and_roundtrip_if_dsn_configured(self):
        # When MEMORY_TEST_PG_DSN is set (or local PG 18.3 reachable on personal_memory),
        # run PgMemoryCoreStore.init_schema() + insert/recall roundtrip cleanly
```

- [ ] **Step 2: Run test to verify it fails**

Run: `Set-Location D:\project\memory-core; python -m unittest tests/test_api_and_mcp.py -v`
Expected: FAIL with `ModuleNotFoundError`

- [ ] **Step 3: Implement `memory_core/api.py`, `memory_core/mcp_server.py`, and `run.py`**

Use FastAPI `lifespan` (never module-level app creation). Enforce Bearer token lookup via `store.authenticate_token()` and map `PermissionDeniedError` -> HTTP `403`, `VaultCloudBlockedError` -> HTTP `403`. In `mcp_server.py`, honor `MEMORY_MCP_PROFILE` (default `personal_copilot`) so any MCP host can mount read-only or work-scoped instances cleanly.

- [ ] **Step 4: Run full unit test suite AND live PostgreSQL 18.3 `--init-db` verification**

Run: `Set-Location D:\project\memory-core; python -W default -m unittest discover -s tests -v`
Expected: ALL tests PASS (0 failures, 0 errors).
Then run: `Set-Location D:\project\memory-core; python run.py --init-db`
Expected: PostgreSQL 18.3 database `personal_memory` created/verified with `pg_trgm: true` and all 9 tables + 7 default domains ready.

- [ ] **Step 5: Commit**

```powershell
Set-Location D:\project\memory-core
git add memory_core/api.py memory_core/mcp_server.py run.py tests/test_api_and_mcp.py
git commit -m "feat(api,mcp): add FastAPI HTTP server (:8200), stdio MCP server, and CLI launcher"
```
