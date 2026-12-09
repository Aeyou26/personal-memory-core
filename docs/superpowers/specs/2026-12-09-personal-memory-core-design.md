# Personal Memory Core（个人全维 AI 记忆底座）架构设计稿

> **项目定位**：独立、可复用的本地个人全维数据与记忆底座（`D:\project\memory-core\`）。
> **关系边界**：本项目是**数据底座（Project 1）**；可逆隐私脱敏网关作为**独立网关服务（Project 2）**解耦开发，两者通过标准 OpenAI 兼容 HTTP 接口衔接；ORBIT 微信 Agent、投资工具、设计工具、个人对话 AI 均作为上游/下游客户端接入本底座。

---

## 1. 建设意图与核心目标

### 1.1 为什么做
用户希望把工作与生活方方面面的信息（本机个人微信、工作微信、所有 AI 工作区与对话记录、银行流水/支付宝/微信支付账单、日常主动投喂的语料/想法/文档/个人原则）统一归集、提炼、按多维度索引并持续滚动总结，沉淀为一个**属于自己的 AI 数据底座**。
当任何 AI 需要了解「用户是谁、最近在干什么、某件事怎么定的、某笔账花了多少、和某人是什么关系」时，通过接入本底座即可秒级命中**最新且可溯源的结论**，并作为后续投资分析、设计辅助、工作流等垂直工具的统一数据基础设施。

### 1.2 核心目标（Goals）
1. **单引擎极简运维**：基于本机已运行的 PostgreSQL 18.3（新建独立库 `personal_memory`），单数据库承载原始证据、精确财务流水、原子记忆、实体关系图谱、多维索引与滚动总结卡，单命令 `pg_dump` 即可全量备份与迁移。
2. **四层金字塔存储**：严格区分「永不篡改的原始证据（L0）」「结构化精确账单（L0-Ledger）」「多维索引原子记忆与星图（L1）」「持续更新的主题汇总卡（L2）」「权限隔离的查询与写入协议（L3）」。
3. **6 维正交索引**：任何记忆原子可同时挂载在 6 个独立维度下交叉切片检索——**领域（Domain） / 实体（Entity） / 记忆类型（Kind） / 状态演化（State） / 时间轴（Time） / 敏感级别（Tier）**。
4. **账单与语义双轨处理**：银行/支付宝/微信支付账单以整数分（`amount_cents`）存入结构化流水表，财务问题永远通过精确 SQL 聚合回答，绝不交给大模型瞎猜数字，同时在实体/项目/月度维度与记忆星图双向关联。
5. **AI 权限分级隔离**：通过调用方配置（Caller Profile）在 SQL 层强制隔离数据可见范围，确保对外自动回复类 AI（如工作微信客服）绝不可能越权读取私人聊天或高敏财务数据。
6. **对脱敏网关零耦合**：所有云端大模型调用统一经由可配置的 OpenAI 兼容接口（`MEMORY_LLM_BASE_URL`）并携带敏感级别头；未来独立脱敏网关上线后，只需修改一行环境变量即可全局接入。

### 1.3 明确不做（Non-Goals）
- **不在本项目内实现脱敏网关**：可逆脱敏代理将作为独立项目（Project 2）建设，供本底座及其他任意工具复用。
- **不在本项目内实现垂直业务应用**：投资仪表盘、设计工具、工作流自动化不写死在底座内部，仅通过 L3 API / MCP 消费底座数据。
- **不做破解/逆向抓账单或微信内存 Hook**：财务数据通过用户导出的官方 CSV/XLSX 账单文件导入；微信数据通过 ORBIT Hub 数据库同步或用户主动导入的合法导出文件接入。
- **不做多租户云端 SaaS**：本底座面向单人本地私有部署（Local-First）。

### 1.4 绝对反目标（Anti-Goals — 出现即视为设计失败）
- 用大模型文本总结回答金额统计问题导致数字幻觉。
- 外部/工作场景 AI 越权泄露私人微信或财务数据。
- 决策更新后旧结论仍以同等权重返回，导致 AI 拿半年前放弃的方案当当前真相。
- 引入 Neo4j / Qdrant / Elasticsearch 等多套重型数据库常驻服务导致运维崩溃。

---

## 2. 方案对比与选型结论

| 方案 | 架构形态 | 优点 | 缺点 | 结论 |
| :--- | :--- | :--- | :--- | :--- |
| **方案 A（已选定）** | **PostgreSQL 18 单引擎四层金字塔 + 6 维索引 + 滚动总结卡**（支持单向导出 Markdown 备份） | 单库易维护易迁移；事务强一致；精确 SQL 查账 + 多维 GIN 索引 + `pg_trgm` + 图谱递归查询全在一个引擎内；天然延续现有 PG 18 环境 | 总结卡存在数据库内，手工编辑需通过前端/API 或单向导出查看 | **用户已选定** |
| 方案 B | PG（L0/L1/账单）+ 本地 Markdown 文件夹（L2 双向同步） | 人类可用 Obsidian 直接改写总结卡 | 增加磁盘监听、冲突合并与同步复杂度 | 暂不选，未来可作为只读/单向导出视图平滑扩展 |
| 方案 C | Neo4j + Qdrant + ES + PG 多库拼装 | 大规模分布式扩展性高 | 个人数据量（百万级/数十 GB）完全过剩，运维与迁移灾难 | 明确淘汰 |

---

## 3. 总体架构（四层金字塔 + 网关解耦缝）

- L0：`sources` + `raw_events` + `fact_transactions`
- L1：`domains` + `kg_nodes` + `kg_edges` + `memory_atoms`
- L2：`compiled_dossiers`（按 `(dossier_key, max_tier)` 分密级投影）
- L3：`caller_profiles` + HTTP API (`127.0.0.1:8200`) + Stdio MCP Server

---

## 4. 六大核心索引维度（多维正交设计）

1. **领域（Domain）**：`domains TEXT[]`（GIN）+ 字典表 `domains`（默认 7 项：`work`, `finance_invest`, `growth`, `relationships`, `life_health`, `design_creative`, `tools_ai`）。
2. **实体（Entity）**：`entity_ids BIGINT[]`（GIN）关联 `kg_nodes`（10 类：`self`, `person`, `org`, `project`, `event`, `location`, `topic`, `skill`, `asset`, `goal`）。
3. **记忆类型（Kind）**：`profile_rule`, `fact`, `decision`, `commitment`, `preference`, `lesson`, `financial_summary`。
4. **状态演化（State）**：`active`, `superseded`, `done`, `archived` + `superseded_by_id`。
5. **时间轴（Time）**：`occurred_at TIMESTAMPTZ` + `valid_until TIMESTAMPTZ`。
6. **敏感级别（Tier）**：`public` < `work` < `personal` < `vault`。

---

## 5. PostgreSQL 18 核心表结构

数据库名：`personal_memory`（PostgreSQL 18.3，`pg_trgm` 必需，`pgvector` 可选自动探测）。
8 张核心表：`sources`, `raw_events`, `fact_transactions`, `domains`, `kg_nodes`, `kg_edges`, `memory_atoms`, `compiled_dossiers`, `caller_profiles`（完整字段见审批稿 `personal-memory-core-design.md` 第 5 节）。

---

## 6. 核心流水线设计

- **第一阶段（Ingest Adapters）**：
  1. ORBIT 工作微信 (`hub.db` 增量 + `orbit_memory` 一次性迁移) + 通用个人微信导出目录 (`JSON/CSV/TXT/HTML/MD`，严禁解包/运行第三方微信破解 `.exe`)；
  2. 全量 AI 工作区扫描器（Antigravity `~/.gemini/antigravity/brain/*/`、Codex `~/.codex/`、Claude Code `~/.claude/`、WorkBuddy `~/.workbuddy/` + `~/WorkBuddy/`、OpenClaw `~/.openclaw/` + `~/.openclaw-autoclaw/`、`D:\project\*` 文档、`~/AI-Compass-Inbox/`）；
  3. 财务账单解析器（支付宝 CSV、微信支付 CSV/XLSX、银行 CSV/XLSX；整数分 `BIGINT`；本地规则分类；跨渠道 ±3 分钟同额同币种自动对账去重；多币种按 `currency` 分组）；
  4. 主动投喂口（`memory_ingest_note` / `memory_upsert_rule`，`profile_rule` 权威不可被聊天推理推翻）。
- **第二阶段（Extract & Evolve）**：`vault` 在 `MEMORY_LLM_GATEWAY_MODE=direct` 下自动挂起 `deferred_vault`；同维度/实体冲突演化链 `superseded_by_id`；`profile_rule` 永不被覆盖。
- **第三阶段（Incremental Dossier Compiler）**：按 `(dossier_key, max_tier)` 增量重编脏总结卡；`finance:YYYY-MM` 100% 本地 SQL 生成并同步生成无卡号 `financial_summary` 原子；支持单向 `export_markdown(output_dir)`。
- **第四阶段（L3 Deterministic Recall & MCP）**：`memory_recall` / `memory_dossier` / `memory_finance_query` 100% 本地 SQL 确定性执行（~10ms）；`sensitivity_tier` 为绝对硬边界，`allowed_domains` 为交集聚焦，KG/L0 下钻严格限定在已授权原子引用 ID 集合内；另提供可选 `memory_ask`。

---

## 7. 脱敏网关解耦契约

统一收口至 `LlmGatewayClient`：环境变量 `MEMORY_LLM_BASE_URL`、`MEMORY_LLM_API_KEY`、`MEMORY_LLM_MODEL`、`MEMORY_LLM_GATEWAY_MODE` (`direct` | `redacting`)，附加头 `X-Memory-Sensitivity-Tier` 与 `X-Memory-Purpose` (`extract` | `compile` | `recall_qa`)。
