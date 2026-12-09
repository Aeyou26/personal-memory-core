# 全维个人记忆底座（Personal Memory Core）· Codex 交接与全量盘点手册

> **生成时间**：2026-12-09  
> **用途**：将本项目当前全部资产、已完成进度、未完成缺口、待设计问题及用户提供的外部工具完整交接给 Codex 继续研发与重构。

---

## 一、用户最终想做成什么（北极星愿景）

打造一套**本地数据主权优先、模块解耦**的个人全维 AI 基础设施，由三层组成：

1. **Project 1 · 独立全维个人记忆数据底座（`memory-core`，本机优先）**
   - 汇集用户本机**全量个人数据**：全量微信好友/群聊/历史聊天记录、电脑内所有 AI 工具工作区（Antigravity / Codex / Claude Code / WorkBuddy / OpenClaw 等）、自有项目文档、银行流水、支付宝账单、微信支付账单、个人笔记与原则。
   - **四层记忆金字塔（L0 → L1 → L2 → L3）**：原始事件与精确账单流水 → 原子记忆与知识图谱 → 按主题/人物/项目/时间编译的高密度总结档案 → 毫秒级确定性召回 + 财务精确 SQL 聚合（财务数字绝不靠大模型瞎猜）。
   - **6 个正交索引维度**：领域（7 大领域）、记忆类型（7 类）、时间/有效状态、实体与关系图谱、数据来源、密级权限（`public` / `work` / `personal` / `vault`）。
   - **严格的实体分层分级**：真实世界跨事件实体（真实好友、真实微信群、真实公司、真实项目、真实资产）与单次事项/创作内部元素（例如小说中的虚构角色、单项目内部技术模块）严格分层隔离，绝不平级混排；且真实实体之间具备网状跨来源关联（例如点一家公司能看到关联好友、项目、文档、群聊；点一个资产能看到关联人、群与二度关联）。
   - **对外服务**：独立 HTTP API（`:8200`）+ 标准 MCP Server（7 工具），供任何 AI 客户端或上层工具（ORBIT 控制台、投资分析工具、求职/工作助手等）按最小权限视角接入。

2. **Project 2 · 独立可逆隐私脱敏 LLM 网关（未开工，规划端口 `:8300/v1`）**
   - 独立进程/独立仓库，暴露标准 OpenAI 兼容接口（`base_url`）。
   - 请求出站前：自动用正则/规则/本地 NER 将真实姓名、手机号、身份证、银行卡号、账号流水号等敏感信息替换为可逆占位符（如 `[PERSON_01]`、`[PHONE_01]`、`[CARD_01]`），并保存会话级加密映射表。
   - 响应回传后：自动把占位符还原回真实值。
   - 解耦设计：不仅服务 `memory-core`（启用后放行 `vault` 绝密层参与云端 AI 总结），也可独立接入任何其他 AI 工具。

3. **上层可视化与生态应用**
   - **ORBIT Hub 控制台（`http://127.0.0.1:8000/` → 「记忆星图」）**：直观展示 3D 知识图谱、多维筛选按钮、实体全景关联网络、多维总结卡、6 维原子索引与财务台账。
   - 后续基于同一数据底座衍生投资研究、工作自动化、求职助手等工具。

---

## 二、现有资产、代码仓库与工具全量盘点

### 1. 代码仓库与当前版本
| 仓库 | 本地路径 | 当前分支 / Commit | 远程状态 | 职责 |
| --- | --- | --- | --- | --- |
| **Personal Memory Core** | `D:\project\memory-core` | `feat/memory-core-v1` @ `caf0827` | 仅本地分支（尚未推送远程） | 独立个人记忆数据底座、适配器、管线、召回、HTTP API、MCP Server |
| **ORBIT Hub** | `D:\project\orbit-hub` | `main` @ `1ca5e60` | 已同步 `origin/main` | 微信 RPA 中台 + 记忆星图 v2 可视化前端 + `/api/memory-core/*` 桥接层 |

### 2. `D:\project\memory-core` 核心文件绝对路径清单
- **交接与设计文档**：
  - `D:\project\memory-core\CODEX_HANDOFF.md`
  - `D:\project\memory-core\docs\superpowers\specs\2026-12-09-personal-memory-core-design.md`
  - `D:\project\memory-core\docs\superpowers\plans\2026-12-09-personal-memory-core.md`
- **核心代码（13 个 Python 模块，`unittest` 46/46 通过）**：
  - `D:\project\memory-core\run.py`（CLI 入口）
  - `D:\project\memory-core\memory_core\config.py`（环境配置、4 级密级、7 大默认领域、`direct` 模式下强制禁止 `vault` 出网）
  - `D:\project\memory-core\memory_core\store.py`（`PgMemoryCoreStore` + `SqliteTestStore`，9 张核心表）
  - `D:\project\memory-core\memory_core\adapters\ai_workspaces.py` + `D:\project\memory-core\config\ai_workspaces.example.yaml`（扫描本机 9 个 AI 工作区与项目文档目录）
  - `D:\project\memory-core\memory_core\adapters\orbit_wechat.py`（对接 ORBIT `hub.db` 与标准导出的微信聊天文件 JSON/CSV/TXT/HTML）
  - `D:\project\memory-core\memory_core\adapters\finance_bills.py` + `D:\project\memory-core\config\finance_rules.yaml`（银行/支付宝/微信账单解析、整数分 `BIGINT`、±3 分钟跨渠道对账）
  - `D:\project\memory-core\memory_core\adapters\manual_notes.py`（手工笔记与不可覆写个人原则 `profile_rule`）
  - `D:\project\memory-core\memory_core\llm_client.py`（网关兼容 OpenAI JSON 客户端、`VaultCloudBlockedError` 硬拦截）
  - `D:\project\memory-core\memory_core\pipeline.py`（事件提炼、实体/边写入、原子演进、档案编译、财务月报、Markdown 导出）
  - `D:\project\memory-core\memory_core\recall.py`（~10ms 确定性多维召回 + SQL 隔离墙 + 参数化财务 SQL）
  - `D:\project\memory-core\memory_core\api.py`（`:8200` HTTP API）
  - `D:\project\memory-core\memory_core\mcp_server.py`（7 个 stdio MCP 工具）
- **测试目录**：
  - `D:\project\memory-core\tests`
- **运维与批处理脚本**：
  - `D:\project\memory-core\scripts\deepseek_rebuild.py`（清空派生层 + 过滤噪声 + 并发 DeepSeek 提炼与编译）
  - `D:\project\memory-core\scripts\deepseek_link_graph.py`（实体去重 + DeepSeek 跨来源网状关系边合成 + `entity_ids` 回填）
  - `D:\project\memory-core\scripts\classify_entity_layers.py`（实体 3 层分类 + 同步 `hub.db` 真实联系人/群聊）

### 3. `D:\project\orbit-hub` 中与记忆底座相关的绝对路径
- `D:\project\orbit-hub\hub\memory_core_bridge.py`（`/api/memory-core/*` 桥接接口）
- `D:\project\orbit-hub\hub\app.py`（FastAPI 主入口，已挂载 bridge）
- `D:\project\orbit-hub\client\src\components\MemoryCoreExplorer.tsx`（前端「记忆星图 v2」页面）
- `D:\project\orbit-hub\client\src\pages\MemoryGraphPage.tsx`（默认挂载 `core_v2` 视图）
- `D:\project\orbit-hub\data\hub.db`（ORBIT SQLite 实时库，`contacts`: 64、`messages`: 429）
- `D:\project\orbit-hub\data\_launch_orbit_daemon.vbs`（ORBIT Hub `:8000` 常驻启动脚本）

### 4. 数据库、端口与配置现状
- **PostgreSQL 18.3**（本机运行中，`127.0.0.1:5432`）：
  - 生产库 `personal_memory`（当前实时行数）：
    - `domains`: **7** | `sources`: **10** | `raw_events`: **1,101** | `fact_transactions`: **0**
    - `kg_nodes`: **90**（`real_life`: 65、`scoped_subentity`: 12、`concept`: 13）| `kg_edges`: **225** | `memory_atoms`: **371** | `compiled_dossiers`: **42** | `caller_profiles`: **4**
  - 旧库 `orbit_memory`（旧版单源图谱库，保留未删）。
- **ORBIT Hub SQLite**：`D:\project\orbit-hub\data\hub.db`（`contacts`: 64、`messages`: 429）。
- **服务端口**：
  - ORBIT Hub 控制台：`http://127.0.0.1:8000`（后台常驻运行，启动脚本 `D:\project\orbit-hub\data\_launch_orbit_daemon.vbs`）
  - Memory Core 独立 API：`127.0.0.1:8200`（按需运行 `python D:\project\memory-core\run.py --serve`）
  - 隐私脱敏网关（规划）：`127.0.0.1:8300`
- **LLM 与凭据配置位置（均已忽略出 Git，严禁提交）**：
  - `D:\project\memory-core\.env`：已配置 DeepSeek（`https://api.deepseek.com/v1` / `deepseek-chat`）与 `MEMORY_LLM_GATEWAY_MODE=direct`。
  - `D:\project\orbit-hub\data\hub.db`（`settings` 表）：已同步 DeepSeek API Key 与模型配置。
  - `D:\project\memory-core\data\caller_tokens.json`：已生成 4 个调用方视角（`personal_copilot`、`orbit_work_agent`、`invest_tool`、`design_tool`）的本地 Token。

### 5. 用户提供的外部工具与本机原始数据源
| 资产 / 工具 | 精确路径 | 说明与使用边界 |
| --- | --- | --- |
| **微信聊天记录导出工具（用户上传）** | `C:\Users\28431\.gemini\antigravity\brain\bae2aa25-f193-4bb2-83c7-41fef82b083d\.user_uploaded\media_1796798145941_ac5c0c2c.zip`（14.4 MB，原文件名 `微信聊天记录导出工具_免安装版.zip`） | 用户提供的本地微信导出工具包，用于将本机微信几千个好友、群聊及历史聊天导出为标准可读文件（JSON/CSV/HTML/TXT）；**未解压、未自动运行**。建议用户自行导出到 `D:\project\memory-core\data\wechat_exports\` 后再由 `memory-core` 适配器导入。 |
| **本机微信数据目录** | `D:\xwechat_files`、`D:\wx\_save\xwechat_files` | 微信加密原始存储目录（包含全量几千好友与多年历史），不可直接 SQLite 读取。 |
| **本机 AI 工作区（已接入 9 个绝对路径根）** | `C:\Users\28431\.gemini\antigravity\brain`、`C:\Users\28431\.codex\memories`、`C:\Users\28431\.codex\memories_v2`、`C:\Users\28431\.claude`、`C:\Users\28431\.workbuddy`、`C:\Users\28431\WorkBuddy`、`C:\Users\28431\.openclaw`、`C:\Users\28431\.openclaw-autoclaw`、`D:\project` | 已扫描入库 `1,032` 条文档/会话事件（另 69 条来自 `D:\project\orbit-hub\data\hub.db`）。 |
| **ORBIT 纯 UIA 独立补丁包（副产物）** | `D:\project\ORBIT-PureUIA-Patch_20261209.zip`、`H:\ORBIT-PureUIA-Patch_20261209.zip` | 此前为另一台机器部署 ORBIT 制作的纯 UIA 补丁包，与记忆底座无直接耦合。 |

---

## 三、已完成事项（Done & Verified）

1. **底座核心架构与 9 表 PostgreSQL 18.3 落地**：4 层数据模型、6 维索引字段、密级隔离墙、46/46 单元测试全部通过。
2. **多源适配器落成并验证**：本机 AI 工作区（9 根，14 秒扫完）、ORBIT `hub.db`、标准微信导出文件、财务账单解析与跨渠道对账、手工笔记与不可覆写个人原则。
3. **DeepSeek 深度提炼与噪声治理**：接入 DeepSeek API，过滤测试聊天（`try:`）、第三方开源仓库 README（`SillyTavern/Kronos/Dingtalk`）与引导模板，完成 99 条全来源高价值事件重提炼（0 失败）与 26 份多维总结档案编译，准确还原用户真实履历、在研项目与投资/创作脉络。
4. **跨来源网状图谱补全**：实体去重合并 + DeepSeek 跨来源关系边合成，图谱从 31 条边升级至 225 条真实依据关系边。
5. **三层实体分层初版落地**：区分 `real_life`（真实好友/群/公司/项目/资产）、`scoped_subentity`（小说虚构角色 `林昭/林父/林雨` 严格归入 `暴君·重构版`，技术子模块归入对应项目）、`concept`（抽象技能/主题）。
6. **ORBIT Hub「记忆星图 v2」前端与桥接层上线**：支持权限视角切换、全来源/领域/类型/状态联动筛选、三层实体切换胶囊、实体全景关联面板（1-hop 分组跳转 + 2-hop 桥接 + 关联微信群/资料召回）、一键按来源 DeepSeek 提炼。

---

## 四、尚未完成清单（Not Done / Backlog — 交给 Codex 推进）

### P0 · 核心数据完整度（最高优先级）
1. **全量微信数千好友、群聊与历史消息入库**
   - 现状：目前仅导入 `hub.db` 的 64 个近期会话，缺几千个全量好友、群聊与多年历史聊天。
   - 待做：配合用户导出到 `D:\project\memory-core\data\wechat_exports\` 的标准文件（JSON/CSV/HTML/TXT），完善 `orbit_wechat.py` 的全量联系人通讯录导入（含备注名、标签、微信号、群成员列表）与分批增量提炼管线。
2. **真实银行流水、支付宝、微信支付账单导入与验收**
   - 现状：解析器、规则表与对账单测已完成，但 `fact_transactions = 0`，尚未跑过用户真实账单文件。
   - 待做：导入用户真实 CSV/XLSX 账单，实测字段编码、分类规则覆盖率、跨渠道去重准确率与财务月报/台账 UI。
3. **剩余 ~900 条待提炼原始事件的分层提炼**
   - 现状：1,101 条 `raw_events` 中已精提炼 99 条、过滤噪声 ~100 条，尚余 ~900 条 `pending`（主要在 `ai_workbuddy_workspace` 的历史任务与 `ai_project_doc`）。
   - 待做：建立自动信噪比打分 + 批量断点续跑提炼任务，避免低价值碎片污染图谱。

### P1 · 安全网关与系统化能力
4. **Project 2：独立「可逆隐私脱敏 LLM 网关」（`:8300/v1`）**
   - 现状：完全未开工（`memory-core` 侧已预留 `MEMORY_LLM_GATEWAY_MODE=redacting` 与自定义头）。
   - 待做：新建独立仓库（建议 `D:\project\privacy-gateway`），实现 OpenAI 兼容反代、正则 + 本地 NER 实体脱敏、会话级加密映射表、流式与非流式响应还原、审计日志，并与 `memory-core` 联调放行 `vault` 绝密层。
5. **自动化增量同步守护**
   - 现状：目前需手动点「扫工作区 / 提炼 / 重编总结」。
   - 待做：增加定时/文件变更增量扫描 + 增量提炼 + 脏档案自动重编机制。

### P2 · 生态接入与工程收尾
6. **把 `memory-core` MCP Server 正式接入各 AI 客户端**
   - 现状：`memory_core/mcp_server.py`（7 个工具）已实现并通过单测，但尚未写入 Codex / Claude Code / Antigravity / WorkBuddy 的 MCP 配置。
   - 待做：提供一键注册脚本，按不同客户端分配对应 `caller_profile` 权限视角。
7. **图谱人工纠错闭环（UI 编辑能力）**
   - 现状：目前 UI 仅支持查看与筛选，不支持在界面上直接合并重复节点、拖动修改节点层级、删除误提炼原子、手动新增实体关联边。
   - 待做：在实体详情抽屉补齐「合并实体 / 调整层级（真实 vs 项目内部）/ 删除错误边或原子」操作。
8. **`memory-core` Git 仓库远程托管与分支整理**
   - 现状：仍在本地 `feat/memory-core-v1` 分支，需合入 `main` 并推送至用户私有仓库。

---

## 五、还需要重新设计的关键架构问题（请 Codex 优先评审）

1. **数千好友 + 几十万历史消息下的本体分级与 3D 星图性能设计**
   - 目前 90 个节点可以全量画在 3D 力导向图里；一旦导入几千个微信好友和上百个群，直接全量渲染会瞬间卡死且视觉不可读。
   - **需要设计**：
     - **社交亲密度 / 活跃度自动分层**（核心高频人脉 / 近期活跃人脉 / 历史归档通讯录），默认只渲染 Top-N 核心圈层，其余通过搜索或按公司/群聊按需展开（星系 → 星座 → 节点下钻）。
     - **群成员共现自动推理**：无需消耗大量 LLM Token，直接从全量微信群成员表构建 `人 ↔ 群` 确定性关系边，再结合聊天/文档内容推理 `人 ↔ 公司` 与 `人 ↔ 项目`。
2. **实体分级（真实世界 vs 事项内部子元素）的通用化入库引擎**
   - 目前 3 层分类依赖 `classify_entity_layers.py` 的规则字典 + prompt 约束；面对海量新数据，需要把 `entity_scope`（`real_life` / `scoped_subentity` / `concept`）与 `parent_entity_id` 提升为 `kg_nodes` 的**一等结构化列 + 约束校验**，防止任何新提炼的虚构人物或临时名词再次混入顶层人脉。
3. **可逆隐私脱敏网关的边界与一致性设计**
   - 如何处理「同一个人有微信昵称、备注名、真名多个别名」时的统一占位符映射？
   - 如何避免大模型改写占位符格式导致还原失败？
   - 哪些字段（如纯数字金额 vs 账号卡号）需要脱敏，哪些需要保留以保证分析可用性？
4. **增量冲突与遗忘机制**
   - 工作变动、观点变化、已离职公司、已清仓股票如何优雅标记为 `historical / superseded`，让 AI 既知道历史脉络又不会把旧状态当成当前状态。

---

## 六、直接发给 Codex 的接手启动指令（可直接复制）

```text
请先完整阅读 D:\project\memory-core\CODEX_HANDOFF.md 以及设计文档 D:\project\memory-core\docs\superpowers\specs\2026-12-09-personal-memory-core-design.md。

现状概要：
- 记忆底座在 D:\project\memory-core（分支 feat/memory-core-v1，PostgreSQL 18.3 数据库 personal_memory，46/46 单测通过）。
- 可视化控制台在 D:\project\orbit-hub（分支 main，访问 http://127.0.0.1:8000/）。
- 已接入 DeepSeek，完成初版 3 层实体分层与跨实体关联。

接下来由你全面接管本项目，请先做两件事再动手写代码：
1. 核对 D:\project\memory-core 与 D:\project\orbit-hub 的当前代码与数据库状态；
2. 针对「第五节：数千全量微信好友/群导入后的分层本体与下钻视图设计」以及「Project 2 独立可逆隐私脱敏网关」给出你的重构与分阶段实施方案，和我对齐后再逐阶段落地。
```
