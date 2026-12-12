# Personal Memory Core（全维个人记忆底座）

一个 **Local-first（本地数据主权优先）** 的个人全维 AI 记忆系统。将微信聊天记录、AI 工具工作区、个人笔记、财务账单等多源数据，编译为四层记忆金字塔，通过 HTTP API 与 MCP Server 对外提供毫秒级确定性召回与精确财务聚合，支持按密级/领域/调用方做最小权限访问控制。

> 简历定位：AI 长期记忆系统 / RAG + 知识图谱 / MCP Server / 数据治理与权限隔离
>
> ⚠️ 隐私提示：本项目聚合真实个人数据（账单、聊天记录、API Key）。若开源，必须提供脱敏样例数据，绝不提交 `.env`、`data/` 真实库与 `caller_tokens.json`。

## 核心设计

**四层记忆金字塔（L0→L3）**
- L0 原始事件与精确账单流水（`raw_events` / `fact_transactions`，金额以整数分存储，绝不靠大模型估算）
- L1 原子记忆与知识图谱（`memory_atoms` / `kg_nodes` / `kg_edges`）
- L2 按主题/人物/项目/时间编译的高密度档案（`compiled_dossiers`）
- L3 毫秒级确定性召回 + 参数化财务 SQL 聚合（`recall.py`）

**6 个正交索引维度**：领域（7 大领域）、记忆类型、时间/有效状态、实体关系图谱、数据来源、密级权限（`public`/`work`/`personal`/`vault`）。

**安全边界**：`direct` 模式下强制禁止 `vault` 绝密层出网；`VaultCloudBlockedError` 硬拦截；调用方视角按 `allowed_tiers`/`allowed_domains` 做隔离。

## 功能特性

- 多源适配器：AI 工作区扫描、微信聊天（ORBIT `hub.db` / JSON/CSV/TXT/HTML）、财务账单（银行/支付宝/微信，整数分 + ±3 分钟跨渠道对账）、手工笔记与不可覆写个人原则
- 事件提炼、实体/边写入、原子演进、档案编译、财务月报、Markdown 导出
- HTTP API（`:8200`）+ 7 工具 stdio MCP Server，供任意 AI 客户端最小权限接入
- 测试完备：`unittest` 46/46 通过

## 技术栈

- Python 3.11+，FastAPI + Uvicorn + Pydantic + httpx
- PostgreSQL 18（主库，`psycopg2-binary`）+ SQLite（测试存储）
- PyYAML + openpyxl（配置与账单解析）+ python-dotenv

## 目录结构

```
memory-core/
├── run.py                       # CLI 与 Server 入口（--serve / MCP stdio）
├── memory_core/
│   ├── config.py                # 环境配置、密级、领域、出网拦截
│   ├── store.py                 # PgMemoryCoreStore / SqliteTestStore（9 张核心表）
│   ├── adapters/                # ai_workspaces / orbit_wechat / finance_bills / manual_notes
│   ├── llm_client.py            # 网关兼容 OpenAI 客户端 + vault 拦截
│   ├── pipeline.py              # 提炼/编译/月报/导出
│   ├── recall.py                # 确定性多维召回 + SQL 隔离墙
│   ├── api.py                   # :8200 HTTP API
│   └── mcp_server.py            # 7 工具 stdio MCP Server
├── config/                      # ai_workspaces.example.yaml / finance_rules.yaml
├── scripts/                     # DeepSeek 重建/连边/实体分类脚本
├── docs/superpowers/            # 设计文档与实施计划
├── tests/                       # 单元测试
└── pyproject.toml / requirements.txt
```

## 快速开始

```bash
pip install -r requirements.txt
cp .env.example .env      # 配置 LLM 与数据库（切勿提交真实 Key）
python run.py --serve     # 启动 HTTP API :8200
python run.py             # 启动 stdio MCP Server
python -m unittest discover -s tests
```

设计全貌见 `CODEX_HANDOFF.md` 与 `docs/superpowers/`。

## 简历可用亮点

- 四层记忆 + 6 维索引的可解释记忆架构，确定性召回而非纯向量相似度
- 财务数字走参数化 SQL 聚合，规避大模型幻觉，工程严谨
- 密级分层 + 调用方最小权限 + 绝密层出网硬拦截，安全设计完整
- 13 个模块、46 项单测，工程质量高

## 开源前必须处理

1. `.env`、`data/caller_tokens.json`、PostgreSQL 真实库：全部移除并替换为脱敏样例
2. `scripts/deepseek_*.py` 中的 API Key 改为环境变量
3. 提供示例数据库初始化脚本，让他人可零数据复现结构
