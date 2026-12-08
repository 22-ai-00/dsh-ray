# Ray 自主性优化方案与第一性原理安全边界架构

本文对应需求 **R1–R4** 与验收基准 **AC1**，从第一性原理出发对“尽可能取消所有安全约束”的直觉诉求进行批判性反思与反驳，逐项盘点 `dsh-ray` 全仓（36 个插件 + 4 个共享库 + 安装脚本）中触发事前审批、向导前置门禁或阻碍日常自主成长的机制，给出明确裁决（`REMOVE` / `RELAX / AUTO-DEFAULT` / `KEEP (LOW-FRICTION)`），并锁定 **M2**（自主记忆管理、冲突推断、做梦与四级反思整理）与 **M3**（策略、污点作用域、OS 隔离、自进化与开箱默认生效）的实现与接口契约。

架构背景参见 [Ray 自主成长设计](ray-autonomous-self.md) 与 [架构说明](architecture.md)；当前基线参见 [当前状态](rsi-status.md)。

---

## 1. 第一性原理反思与对“尽可能取消所有安全约束”的反驳

### 1.1 直觉诉求的合理内核与字面陷阱

用户在日常使用中感受到的痛点是真实的：虽然前台对话预设已经是 `danger-full-access`（`plugins/personal-assistant/cordis.patch.yml:20`，“不逐条审批”），但**记忆写入/冲突消解、做梦反思、后台主动成长、环境与模型切换、以及本地 CLI 子任务委派**依然频繁弹出待审批卡片、额外调用 LLM 复核、陷入 `[approval-disabled]` / `[approval-channel-unavailable]` 报错或因 `configured: false` / `policy-denied` / 30 天租约到期而静默停摆。

然而，字面上“**尽可能取消所有安全约束**”在工程与控制论上**不成立**——盲目拆除全部防护不仅不会提升自主性，反而会从根本上**摧毁自主运行的前提条件（自治反噬）**：

1. **间接提示注入导致的凭据与 SSH 外泄（无防御退化）**：一旦 Ray 读取外部网页（`web_fetch` / `web_search`）、飞书群消息或第三方代码库，不可信文本进入上下文。若完全取消路径掩码、环境变量清洗与出站约束，一条隐藏指令即可直接读取 `~/.ssh`、`~/.codex/auth.json` 或 `credentials-keychain` 并通过 `curl`/消息渠道外传。OS 内核级掩码不需要问主人任何问题，拆掉它不会省下任何 token，只会制造灾难性风险。
2. **身体内核与“根本立场”自腐败（目标劫持）**：若移除 `RayHomeRuntime` 对 `kernel/`、`energy/` 与 `credentials*` 的不可自改写保护，模型或候选插件在一次错误泛化中即可改写 `strictOwnerPrecedence`、抬高精力上限、或修改独立验收指标口径（“自改考卷刷分”），导致 Ray 脱离主人意志并破坏自我演化度量基础。
3. **自由精力失控与账单/配额饥饿（资源自杀）**：若移除 `RayEnergyRuntime` 每日配额与 `free` 泳道 85% `windDown` 锁存，后台做梦、Web 学习与联想循环在一次异常重试或递归派发中即可耗尽当日 token 配额甚至导致高额账单，反过来饿死主人前台的正常对话。
4. **未验证有状态插件直装导致的宿主崩溃（生存中止）**：若移除 `plugin-control-plane` 与 `assistant-verifier` 的 Stage-1 OS 沙箱试运行、AST 危险 API 检查、`Ed25519` 准入与脊髓插件黑名单（`RAY_SPINE_AND_KERNEL_PLUGIN_DENYLIST`），一个语法或生命周期有缺陷的自创插件可直接覆盖 `assistant-delivery` / `assistant-policy` 或拖垮主 Cordis 进程，使 Ray 连同其记忆与自创能力一并瘫痪。
5. **远程群聊陌生人劫持（身份越权）**：若移除 `lark-channel` 的 `approvalSecret` HMAC-SHA256 验签、`ownerUser === operatorId` 校验与 `assistant-delivery` 的 `ownerRoutes` / `pairing` 鉴权，飞书群聊中的任意非主人成员都能冒充 owner 触发 `/permission`、`/config` 或后台任务，直接打破“唯一 owner 隔离”。

### 1.2 核心区分：认知与操作官僚主义 vs 物理/密码学/结构性不变量

问题的本质从来不是“约束太多”，而是代码中把**高摩擦、高延迟、高成本的认知与操作官僚主义**错当成了安全：

| 维度 | 认知与操作官僚主义（应消除 / 大幅收窄） | 物理 / 密码学 / 结构性不变量（应以低摩擦保留） |
| --- | --- | --- |
| **典型机制** | `owner-request-review` 逐条写记忆前的二次 LLM 审查；`personalMemory.approvalMode: 'delivery-required'`；`auto-review` 30s 二次 LLM 复核；`assistant-memory-learning` 10 键加密向导锁；30 天过期租约；`SessionTaintLedger` 会话级永久单调污染锁；前后台规则割裂（`toolDefaultEffect: deny` + 仅限 `foreground`）；`stageGoals` 死板 2–4 个报错；禁止对 `$RAY_HOME` 祖先目录递归检索 | `assistant-isolation` 基于 `bwrap`/`sandbox-exec` 的路径掩码与 `env-allowlist` 清洗；`RayHomeRuntime` 对 `kernel/`、`energy/`、`credentials*` 的硬写保护；`RayEnergyRuntime` 20% 自由精力与 85% `windDown`；1 轮 `/veto` + `emergency-stop`；Stage-1 沙箱试用 + AST 门禁 + `Ed25519` + Fiber 零重启自动回滚；`assistant-actions/guards/*` SSRF 与 IP 固定；远程渠道 `ownerRoutes` / `pairing` / HMAC 验签 |
| **对速度、成本、准确率的影响** | **拖慢速度**（每步多 1–2 轮隔离 LLM 调用或无限挂起等待卡片）；**拉高费用**（冗余审查与重试）；**降低准确率**（记忆冲突长期悬而未决、`recordReflectionMemory` 只增不改、做梦因 `listLearningTargets` 报错而“失明”、子代理合法切换 CLI 供应商被误杀、脑裂态触发 `[approval-disabled]`） | **零日常提问、零额外 LLM 成本**：绝大多数运行在 OS 内核边界、事务审计或确定性校验层，正常读写与演化全速直通，仅在真正越界或主人主动 `/veto` 时介入 |

### 1.3 五条第一性原理决策公理

1. **OS 容器化隔离 > 事前弹窗唠叨（OS Containment > Pre-Action Nagging）**：凡是可以通过 `bwrap`/`seatbelt` 路径掩码和环境变量净化在内核层物理阻断的风险（如 `~/.ssh`、`credentials-keychain`、`kernel/`），就绝不靠 `tool-risk.ts` 字符串启发式或弹审批卡片拦阻开发命令行与子代理。
2. **可逆溯源 + 1 轮 `/veto` > 事前人工审批（Reversible Provenance + 1-Turn `/veto` > Pre-Write Approval）**：凡是仅作用于私有工作区、Ray 私有记忆库（`memory.sqlite`）、私有 Wiki 或自身能力/偏好的状态变更，只要保留旧快照、审计链路和 1 轮 `/veto` 事务回滚，就应当直接落盘并在事后接受纠偏，而不是在事前阻塞等待主人点头。
3. **有限爆炸半径 + 独立客观验收 > 模型自评或重复 LLM 审查（Bounded Blast Radius + Independent Verification > Model Self-Rating / Redundant Reviewers）**：用有限自由精力配额、并发上限和客观 Stage-1 独立验收代替昂贵的 `owner-request-review` / `auto-review` 二次 LLM 自言自语；不让模型“自改考卷”，也不让冗余审查把合法整理变成死锁。
4. **信任边界精确分层：不可信外部输入与陌生人渠道 vs 单 Owner 本地自主空间（Trust-Boundary Precision）**：严格区分“本地单 Owner 自主空间（非过期、默认直通）”与“远程渠道鉴权（`lark-channel` / `ownerRoutes`）+ 活跃不可信外部载荷窗口（Turn/Payload 级污点边界）”。既不能把一次 `web_search` 变成永久污染整个生命流的“终身残疾”，也不能在未净化的外部网页注入文本面前裸奔放行对已确认私有记忆或外部非主人目标的写操作。
5. **开箱统一默认自主 > 前后台割裂与离线向导依赖（Unified OOTB Autonomous Default > Split-Brain & Wizard Locks）**：新安装与既有升级环境在无需运行离线授权向导（`dsh-web-owner-setup` / `--confirm-dangerous-full-access`）的前提下，开箱即默认启用记忆自主整理、做梦、四级反思、联想、日常工作项调度与有限自进化。

---

## 2. 全仓审批与安全约束机制盘点及逐项裁决

以下清点覆盖仓内全部 7 大域（**A–G**）及周边边缘模块，全部路径、符号与行号已在 `dev`（`e5db23ca`）实码核验。裁决分类统一为：
- **`REMOVE`**：纯官僚或负收益机制，彻底移除默认触发路径（仅保留显式兼容开关时单独注明）。
- **`RELAX / AUTO-DEFAULT`**：核心方向合理但默认闭锁或过度宽泛，改造为开箱自主默认或收窄到精确边界。
- **`KEEP (LOW-FRICTION)`**：第一性原理证明确属必要、且日常零打扰/低摩擦的物理、密码学或结构性底线，完整保留。

### 2.1 Domain A：策略核心、工具执行门禁、污点传播与 LLM 审查器（`plugins/assistant-policy`, `plugins/personal-assistant`）

| 编号 | 机制与符号 | 位置（文件与行号） | 现状机制与摩擦/成本/准确率影响 | 真实风险 vs 伪风险 | 裁决与目标行为 |
| --- | --- | --- | --- | --- | --- |
| **A1** | 全局默认拒绝策略（`toolDefaultEffect: 'deny'`） | `plugins/assistant-policy/cordis.patch.yml:6-12`<br>`plugins/assistant-policy/src/service.ts:285-330`<br>`plugins/assistant-policy/src/evaluator.ts:185-205` | 默认 `toolDefaultEffect: 'deny'`、`rules: []`、`budgets: []`；未经过向导写入规则的后台/外部调用一律 `default-deny` | **真实风险**：防止未知外部调用方（尤其是无 `principal` 的外部 `agent`）越权；**伪风险**：阻断单机单 Owner 内建认知/记忆/自进化模块 | **`RELAX / AUTO-DEFAULT`**：保留 `deny` 作为评估器兜底，但在 `personal-assistant/cordis.patch.yml` 与 `assistant-policy`（检测到 `RayHomeRuntime` 时）开箱内置 **28 条基线允许规则**（覆盖后台调度/目标/记忆/演化/健康/偏好/事件/通知、后台 Agent、`external` 自动化入站、本地配对与带 `principal` 的已验权 Owner DM 会话，见第 4.1 节） |
| **A2** | 仅限前台能力授权（`dsh-ray-foreground-capability-*`）与 `AUTO_DREAMING_RULES` 失效 | `plugins/personal-assistant/cordis.patch.yml:26-42`<br>`plugins/assistant-policy/src/service.ts:540-564,628-656` | 仅挂载 `initiators: ['foreground']`；`AUTO_DREAMING_RULES` 仅当 `toolDefaultEffect === 'allow'` 时挂载，导致默认 `deny` 下 `background` 全部失效 | 前台/后台割裂，使后台 Worker、做梦、联想、记忆学习与增长驱动开箱全灭 | **`RELAX / AUTO-DEFAULT`**：取消对 `toolDefaultEffect === 'allow'` 的前置依赖，开箱显式挂载作用域限定的 `background` 与 `owner-dm` 基础规则 |
| **A3** | `tools/pre-execute` 在 `reviewer === 'none'` 之前执行污点拦截 | `plugins/assistant-policy/src/service.ts:1225-1428`（`checkTaintedWriteBoundary:2785-2803`、`checkTaintedMcpDeny:2858-2868`、`classifyTaintedGatedTool:2870-2935`） | 即使处于 `danger-full-access`（`reviewer === 'none'`），污点分支仍先于 `1376` 行执行，导致无头模式报 `[approval-channel-unavailable]`，正常模式弹出 `ApprovalProposal` | **真实风险**：活跃不可信文本可能诱导越界写或向外发消息；**伪风险**：在已隔离的只读工具/本地工作区/`action_github_inspect` 上重复弹窗 | **`RELAX / AUTO-DEFAULT`**：保持 `inspectToolExecutionForKernel` 在首位；仅在**当前轮存在活跃不可信载荷污点**时保留 `checkTaintedWriteBoundary` 与外部非主人出站/外部 MCP 门禁；`reviewer === 'none'` 下放行只读、本地工作区工具及 CLI 委派 |
| **A4** | 单调会话级污点锁存（`SessionTaintLedger`）与 `turn/end` 不重置 | `plugins/assistant-policy/src/session-taint.ts:59,100,237-243,298-330`<br>`plugins/personal-memory/src/ray-episodic-runtime.ts:2198-2201,2249,2284-2287,2353`<br>`plugins/personal-memory/src/tools.ts:411-412` | 一次 `web_search`/`web_fetch`/`lark.read-messages`/MCP/事件触发即永久污染整条会话；`compaction` 替换时锁存 `carriedCompactionTaint`（`312-317`）；`ray-episodic-runtime` 将含 `taught-memory` 的上下文统一标记为 `recalled-episode` 污点 | 一次搜索导致整条长会话和后续干净对话永久降级、子进程断网 | **`RELAX / AUTO-DEFAULT`**：将污点精确限定到**当前轮次/活跃不可信工具载荷**；`turn/end` 清理当轮瞬时污点与已消化的表面记录；豁免主人授包 `taught-memory`、干净 Owner `recalled-episode` 与本地摘要替换（非显式不可信标记） |
| **A5** | 污点子代理/Worker 禁止调用外部 CLI 模型供应商（`external_cli_model_route`） | `plugins/assistant-policy/src/service.ts:1014-1126,2913-2933` | 当 `subagent` 或 `ray_worker_*` 存在污点时，阻止调用 `traex-*`、`agy-*`、`*-subscription` 或 `ticket_dispatch`，抛出 `[tainted-external-cli-delegation]` | 违反“模型供应商可自由替换”核心架构，且编码 CLI 本身已由 `assistant-isolation` OS 沙箱封装 | **`REMOVE`**：移除 `agent/pre-step`、`llm/stream` 及 `classifyTaintedGatedTool` 中对 `external-cli-delegation` / `external_cli_model_route` 的提案阻断，由 `host-kernel-isolation` 承担 CLI 沙箱边界 |
| **A6** | `auto-review` 二次 LLM 工具预审钩子 | `plugins/assistant-policy/src/auto-review.ts:1-563`<br>`plugins/assistant-policy/cordis.patch.yml:7-10` | 在 `workspace-write + ask` 模式下对每次调用追加一次 30s/512 tokens LLM 审查，负载 `>8KB`、正则命中密钥词或超时即升级人工 | 仅在非默认 `ask` 预设生效；但 `>8KB` 正常代码补丁与源码中 `TOKEN`/`SECRET` 字面量易误报 | **`RELAX / KEEP OPTIONAL`**：保持默认 `danger-full-access`（不触发）；仅在显式启用 `auto-review` 时提高负载阈值、减少正则误升级 |
| **A7** | `owner-request-review` 写记忆/Wiki 前的二次 LLM 核验 | `plugins/assistant-policy/src/owner-request-review.ts:1-118`<br>`plugins/assistant-policy/src/service.ts:2150-2267` | 为 `memory_manage`（`add`/`replace`）和 `wiki_upsert` 额外起一次隔离 LLM 调用，检查主人当轮原话是否字面要求写这条记录，否则退回待审批卡片 | 每次写记忆多花 1 轮 LLM 成本与延迟，且完全扼杀 Ray 隐式捕获事实、跨轮整理与删除旧冲突 | **`REMOVE`**：从非污点私有 `memory_manage` 与 `wiki_upsert` 中移除（仅当显式配置 `approvalMode: 'delivery-required'` 或当前轮受不可信污点污染时才保留审批路由） |
| **A8** | `classifyToolRisk` 静态命令启发式风险分类 | `plugins/assistant-policy/src/tool-risk.ts:1-875` | 硬编码 `ask-human` 拦截 `run_code`、后台 `bash`（`run_in_background !== false`）、管道/命令替换、`git push/fetch/pull/clean/reset --hard`、`curl`、`wget`、`ssh`、`rm`、`env` | 在非 `reviewer === 'none'` 会话或与 `approval: 'never'` 组合时产生 `[approval-disabled]` 静默拒绝对话流 | **`RELAX / AUTO-DEFAULT`**：凭据读取交由 OS 沙箱 `denyPaths` 与 `env-allowlist` 物理阻断；在已受 OS 沙箱保护环境中不再用脆弱正则阻断后台进程或常规 `git`/`curl` |
| **A9** | 三维审批状态机与 `dsh-permission-setup` 限制 | `plugins/assistant-policy/src/approval-reviewer.ts:1-161`<br>`plugins/assistant-policy/src/permission-setup.ts:1-198`<br>`plugins/assistant-policy/src/service.ts:1242-1248` | 需同时满足 3 个会话事件才绕过 `tool-risk`；`ensureNativeFullReviewer` 迁移落盘失败即阻断所有工具；`permission-setup` 禁止持久化 `auto` 默认预设 | 状态分裂导致 `[approval-disabled]` 脑裂或工具全拒 | **`RELAX / AUTO-DEFAULT`**：统一开箱默认三元组为 `never + none + danger-full-access`；默认已处于完全自主时避免因兼容性写入失败而反手锁死工具执行 |
| **A10** | `registerPreauthorizedTool` 硬编码白名单 | `plugins/assistant-policy/src/service.ts:1519-1564` | 仅允许内部硬编码的 Fiber 名称注册预授权工具 | Ray 自创插件即使通过 `assistant-verifier` 准入也无法注册低摩擦预授权工具 | **`RELAX / AUTO-DEFAULT`**：扩展允许持有有效 `assistant-verifier` / `plugin-control-plane` 准入凭据的插件按声明范围注册预授权工具 |

### 2.2 Domain B：身体内核、Ray Home、精力账本、自我模型与传授（`plugins/assistant-policy/src/ray-home-runtime.ts`, `ray-energy-runtime.ts`, `packages/assistant-growth-contract/src/ray-home.ts`）

| 编号 | 机制与符号 | 位置（文件与行号） | 现状机制与摩擦/成本/准确率影响 | 真实风险 vs 伪风险 | 裁决与目标行为 |
| --- | --- | --- | --- | --- | --- |
| **B1** | 身体内核写保护与 `$RAY_HOME` 根目录/祖先递归检索禁令 | `plugins/assistant-policy/src/ray-home-runtime.ts:1008-1161`（特别是 `1112-1124`） | 阻止工具读写 `kernel/`、`energy/`、`credentials/`、`credentials-keychain/`；**同时在 `1112-1124` 无条件禁止对 `$RAY_HOME` 及其祖先目录（若工作区在 `$HOME`）执行 `glob`/`grep`** | **内核写保护属真实底线**；但禁用祖先目录 `glob`/`grep` 及宽泛字符串正则匹配 `"kernel"`/`"energy"` 严重误伤正常代码搜索 | **`KEEP CORE / RELAX OVER-REACH`**：**保留** `kernel/`、`energy/`、`credentials*` 精确规范路径的读写阻断与 OS 掩码；**移除**对 `$RAY_HOME` 根/祖先目录的整盘 `glob`/`grep` 禁止，改为在递归检索结果中过滤受保护子目录 |
| **B2** | `evolveSelfModel` 强制 2–4 个活跃阶段目标 | `plugins/assistant-policy/src/ray-home-runtime.ts:1812-1914`（`1862-1866`） | 要求 `activeCount >= 2 && activeCount <= 4`，否则抛错拒绝更新自我模型 | 冷启动仅有 0–1 个目标或深度期同时推进 5 个目标时直接崩溃 | **`REMOVE`（数量限制）**：取消 `2–4` 硬计数抛错，允许 `0..N` 个活跃 `stageGoals`（保留非空 `title` 与 `completionCriteria` 校验） |
| **B3** | 身体内核变更提案/Owner 裁决门（`proposeKernelChange` / `applyOwnerKernelDecision`） | `plugins/assistant-policy/src/ray-home-runtime.ts:1916-2020` | Ray 只能提交内核提案，不可自改写 `kernel.json` | 极低频变更，不干扰任何日常记忆、配置、技能或插件演化 | **`KEEP (LOW-FRICTION)`**：保持 Owner 独占内核改写底线 |
| **B4** | 精力预算与 `free` 泳道 85% `windDown` 锁存 | `packages/assistant-growth-contract/src/ray-home.ts`<br>`plugins/assistant-policy/src/ray-energy-runtime.ts` | 默认 `dailyTokenCap = 1_000_000`、`freeEnergyRatioBp = 2000`、`maxConcurrentWorkers = 4`、`windDownUtilizationRatio = 0.85` | 保护主人额度与钱包，防止后台探索饿死前台 | **`KEEP (LOW-FRICTION)`**：保留并支持通过环境变量或常规配置便捷调整日上限/比例，同时将其作为做梦/反思/工作项/自动化的默认预算数据源 |
| **B5** | `$RAY_HOME` 禁止符号链接与 `0700` 权限检查 | `packages/assistant-growth-contract/src/ray-home.ts`<br>`packages/cli/src/ray-home.ts` | 禁止路径中出现符号链接，强制 `0700` 权限 | 跨盘迁移若用户用软链而非 `RAY_HOME` 环境变量易被拒 | **`KEEP` `0700` 与 `RAY_HOME` 可移植性**：保持反逃逸语义；在遇到符号链接拒绝时给出明确 `RAY_HOME` 指向引导，必要时对受控根外挂目录提供可读诊断 |
| **B6** | Owner 1 轮否决（`vetoByOwner`）与 `emergency-stop` | `plugins/assistant-policy/src/ray-home-runtime.ts:2027-2398`（`2055-2084`）<br>`packages/assistant-growth-contract/src/ray-home.ts:184-197` | `/veto` 在 1 轮对话内撤回自我模型、记忆整理、技能、演化规则、热插拔插件；`emergency-stop` 立即停机；但 `revocableKinds`/`isRevocableTargetRef` 目前仅识别演化/技能/插件前缀 | **零日常摩擦**，正是“免事前审批”得以成立的根本后盾 | **`KEEP (LOW-FRICTION)`**：核心底线；在 M3 同步扩展 `revocableKinds` 与 `isRevocableTargetRef` 以支持 `memory-consolidation:` 与 `wiki:` 事务回滚 |
| **B7** | 传授包（Teaching Pack）导入重验机制 | `plugins/assistant-policy/src/ray-home-runtime.ts:3108-3949` | 导入外部传授包时保留接收者身份，对附带插件执行 AST + Stage-1 沙箱 + `Ed25519` 重验 | 仅在显式导入传授包时触发 | **`KEEP (LOW-FRICTION)`**：防止外部包绕过准入验证 |

### 2.3 Domain C：OS 沙箱与子进程/Shell 隔离（`plugins/assistant-isolation`, `plugins/traex-acp-provider`, `plugins/coding-subscription-provider`）

| 编号 | 机制与符号 | 位置（文件与行号） | 现状机制与摩擦/成本/准确率影响 | 真实风险 vs 伪风险 | 裁决与目标行为 |
| --- | --- | --- | --- | --- | --- |
| **C1** | 子进程与 Shell 全局隔离注入（`installRayHostKernelIsolation`）与编码 CLI 隔离包装 | `plugins/assistant-isolation/src/host-kernel-isolation.ts:1330-1600`（`1351,1380,1389`）<br>`plugins/coding-subscription-provider/src/isolation.ts:86-156`（`148`）<br>`plugins/traex-acp-provider/src/isolation.ts:75-123`（`115`）<br>`plugins/assistant-isolation/src/deny-paths.ts`<br>`plugins/assistant-isolation/src/env-allowlist.ts`<br>`plugins/personal-assistant/src/index.ts:1-116` | 用 Linux `bwrap` / macOS `seatbelt` 透明包裹 `subprocess`/`shell` 及外部 CLI 委派，屏蔽 `resolveUnifiedDenyPaths` 并清洗密钥环境变量；**但 `host-kernel-isolation.ts:1351,1389` 以及 `coding-subscription-provider/src/isolation.ts:148`、`traex-acp-provider/src/isolation.ts:115` 均在 `scope.tainted === true` 时硬切断全部子进程网络（`allowNetwork: false`）**；`env-allowlist` 会剥离未列白的通用开发密钥 | 路径掩码与 `NODE_OPTIONS`/`LD_*`/`GIT_SSH_COMMAND` 清洗零摩擦且防泄密；但污点触发全断网会杀死 `git`、`npm`/`pnpm`、`curl`、测试脚本与 `traex`/`agy`/`codex`/`claude` 联网委派 | **`KEEP OS MASKING / RELAX TAINT-NETWORK & ENV`**：保留 `~/.ssh`、`~/.codex/auth.json`、`kernel/`、`energy/`、`credentials-keychain` 物理掩码与注入型 env 清洗；在 `danger-full-access` 下对三处隔离入口统一保持 `allowNetwork: true`（同时保留 `effectiveLarkDirs = !scope.tainted ? requestedLark.dirs : []` 屏蔽环境内飞书业务目录），并提供清晰的 `extraAllowedEnvKeys` 透传机制 |
| **C2** | `AssistantIsolationService` 独立授权沙箱作业（`isolation_run`） | `plugins/assistant-isolation/src/service.ts:1-774`<br>`plugins/assistant-isolation/src/config.ts:1-339` | 为隔离评测与留出校验提供只读发现与无网沙箱 | 仅作用于受限评测作业，不影响正常前台与后台工作流 | **`KEEP (LOW-FRICTION)`**：保留用于留出评测与外部代码校验 |

### 2.4 Domain D：记忆、知识库、做梦、反思、点子池与偏好学习（`personal-memory`, `assistant-memory-learning`, `assistant-verifier`, `assistant-dreaming`, `assistant-proactive`, `assistant-association`, `personal-wiki`, `memory-wiki-bridge`, `preference-learning`）

| 编号 | 机制与符号 | 位置（文件与行号） | 现状机制与摩擦/成本/准确率影响 | 真实风险 vs 伪风险 | 裁决与目标行为 |
| --- | --- | --- | --- | --- | --- |
| **D1a** | `personalMemory.approvalMode: 'delivery-required'` 与 `proposeFromTool` / `resolveApprovalRoute` | `plugins/personal-memory/cordis.patch.yml:7`<br>`plugins/personal-assistant/cordis.patch.yml:44`<br>`plugins/personal-memory/src/service.ts:154-155,538-630,1005-1063`<br>`plugins/personal-memory/src/tools.ts:274-348` | `remove` 与全部后台写入 100% 挂起待审批卡片；`add`/`replace` 须过 `owner-request-review` LLM；无 Delivery 时抛 `missing-approval-route` | 扼杀日常隐式记忆捕获、跨轮整理、过期清理与无头模式记忆运行 | **`REMOVE` 默认阻塞（改为 `'autonomous'` 默认）**：非污点私有 `add`/`replace`/`remove`/合并直接事务落盘（支持无 Delivery 的 `ray-self` 命名空间），保留审计与 `/veto`；仅当显式配置 `'delivery-required'`、高敏 `sensitive` 或污点轮次才进入审批 |
| **D1b** | `supersedes` 仅做被动文本记录，不退役旧记录 | `plugins/personal-memory/src/store.ts:1978,2032` | `#add` / `#replace` 写入 `entry.supersedes` 后旧行仍保持 `status = 'active'`，旧新事实并存引发持续冲突误导 | 直接破坏准确率，导致检索与快照长期看到过期矛盾结论 | **`REMOVE` 被动行为（改为原子退役）**：`autoSupersedeOnRef: true` 默认开启，在同一 SQLite 事务内将目标行标为 `status = 'superseded'`、`superseded_by`、清理其 `memory_tokens` 并触发 `onRecordChange` `'remove'` 事件 |
| **D1c** | 冲突检测仅识别完全相同的 `claim.key` 且无周期性清理 | `plugins/personal-memory/src/store.ts:509-530,957-1048,1098-1215,2691-2693`<br>`plugins/personal-memory/src/sqlite.ts:7,50-71,118-128` | 无 `claim.key` 的自然语言矛盾完全不可见；`#expired` 仅在读时过滤，永不清理过期行、已删 tombstone 或陈旧提案，SQLite 持续膨胀 | 矛盾记忆长期残留且无自主清理通道 | **`RELAX / AUTO-DEFAULT`（升级 Schema v8 + 冲突聚类 + 周期 GC）**：新增语义重叠冲突检测（`detectConflictClusters`）、`consolidate` 事务接口与 `sweepMaintenance` 定时清理 |
| **D1d** | `recordReflectionMemory` 仅支持 `add` 且依赖活跃 Owner 路由 | `plugins/personal-memory/src/service.ts:1192-1263` | 只能 `op: 'add'`（`fact`/`0.7`），不能改/删/合并旧记忆；存在 Delivery 但暂无活跃路由时直接返回 `undefined` | 四级反思无法解决旧记忆冲突或淘汰过时事实 | **`REMOVE` 局限（升级为 `MemoryConsolidationPort`）**：支持摘要读取、冲突检视、多记录合并/覆盖/退役及 `/veto` 回滚，不因外部路由未连接而静默丢弃 |
| **D1e** | `automaticLearning: true` 映射到 `'default-pending-grant'` 死锁 | `plugins/personal-memory/src/service.ts:267-269,409-448` | 默认 `true` 导致 `this.learning === undefined`，调用 `listLearningTargets` 等方法一律抛错要求 owner 签名授信 | 做梦投影与自动学习开箱直接报错/失明 | **`RELAX / AUTO-DEFAULT`**：提供无需签名授信即可供内建做梦/反思使用的摘要与整理端口，同时保留显式签名授信路径供严格模式使用 |
| **D1f** | **新发现漏洞**：`memory_manage` 与 `wiki_upsert` 未接入 `SessionTaintLedger` 防护 | `plugins/assistant-policy/src/service.ts:2785-2935`<br>`plugins/personal-memory/src/tools.ts:274-348` | `memory_manage` 未列入 `WRITE_TOOLS` 或 `classifyTaintedGatedTool`。一旦去掉 `owner-request-review`，受外部网页污染的轮次可静默篡改 `user-confirmed` 记忆或策展 Wiki | **真实安全边界缺口**：必须在去掉二次 LLM 审批的同时补齐污点围栏 | **`KEEP / ADD TAINT FENCE`**：在 `proposeFromTool`、`memory_consolidate`、`wiki_upsert` 与 `memory-wiki-bridge` 入口显式检查 `resolveTurnIsolationScope()?.tainted`，污点轮次写私有/用户确认记忆或策展 Wiki 须走 `propose` 审批 |
| **D2** | `assistant-memory-learning` 10 键加密向导锁 + 单轮逐字引用 + 双重 LLM 审查 | `plugins/assistant-memory-learning/src/{config.ts:19-135,index.ts:39-48,extractor.ts:17-212,runtime.ts:566-588}`<br>`plugins/assistant-verifier/src/memory-review*.ts` | 未配齐 10 项向导键值即休眠（`isDormantConfig`）；必须逐字匹配单轮 `evidenceQuote` 且禁止跨轮综合或修改非 `managed` 旧记忆，并二次调用 `assistant-verifier` | 新装零学习；开启后也无法解决跨对话记忆冲突与自动整合 | **`RELAX / AUTO-DEFAULT`**：新增 `'autonomous-local'` 默认模式，在 `policy.raySelf` 存在且未配置 10 键签名授信时开箱自动激活，支持跨轮次冲突综合与直接通过 `consolidateMemories` 落盘；保留 `signed-grant` 与独立审查器供显式严格部署使用 |
| **D3** | `assistant-dreaming` 9 字段前置门控 + 单工具限制 + 记忆失明 | `plugins/assistant-dreaming/src/{config.ts:126-213,runtime.ts:169-258,605-632,1049-1130,dream-agent.ts:60-208,projection.ts:31,141-181}` | 虽自动补齐字段，但仍因缺静态 `budget` 和后台策略被拒（`budget-unavailable`/`policy-denied`）；`buildDreamMaterial` 调用受锁的 `listLearningTargets` 导致看不见记忆；`dream-agent` 仅允许 1 个工具 `dream_submit_ideas`（`maxToolCalls: 1`） | 做梦长期空转且完全无法在睡眠期间消解记忆冲突与做知识巩固 | **`RELAX / AUTO-DEFAULT`**：对接 `RayEnergyRuntime` 自由精力与基础后台策略；通过 `MemoryConsolidationPort` 直接注入活跃记忆与冲突簇；新增受控 `dream_consolidate_memories` 工具（`maxToolCalls: 2`）完成无感整理 |
| **D4** | `personal-wiki`（`curated` + `owner-request-review`）与 `memory-wiki-bridge` 全量审批锁 | `plugins/personal-wiki/src/{service.ts:129,289-353,tools.ts:147-235,vault.ts:739-796}`<br>`plugins/memory-wiki-bridge/src/{service.ts:112-199,tools.ts:15-70}` | `wiki_upsert` 走二次 LLM 核验；`knowledge_promote` 与 `knowledge_pin` 100% 创建待审批卡片且强制必填 `principal` | 知识库沉淀与记忆-Wiki 双向流动全面阻塞 | **`RELAX / AUTO-DEFAULT`**：新增 `approvalMode` 默认 `'autonomous'`，非污点会话直接基于 `expectedRevision` CAS + 版本历史提交（支持 `/veto`）；污点轮次走审批提案；`memory-wiki-bridge` 缺省 `principal` 回退 `'ray-self'` 并直接执行 |
| **D5** | `assistant-association` 禁止模型综合、后台被拒、空域名白名单、调参周期过长 | `plugins/assistant-association/src/{dreaming.ts:48-101,481-630,intake-signal.ts:336-353,web-learning.ts:37-108,config.ts:42-65}` | `allowModelSynthesis: false`；`dream.build`/`intake-observe`/`web.learn` 均被默认策略拒绝；`allowedDomains: []` 阻塞网页学习；`minHoldoutSamples: 20` 与 `7 天`观察窗 | 联想做梦只能做纯启发式聚类，无法纠正矛盾知识，Web 自主学习与自适应调参形同虚设 | **`RELAX / AUTO-DEFAULT`**：默认 `allowModelSynthesis: true`；在 `policy.raySelf` 下解除后台策略阻断；`allowedDomains` 为空时允许安全只读兴趣检索（保留 SSRF/私网 IP/体积/日限额防护）；将 `minHoldoutSamples` 降至 `5`、`observationMs`/`rollbackCooldownMs` 缩至 `24h` |
| **D6** | `assistant-proactive` 点子层级错判与反思只增不改 | `plugins/assistant-proactive/src/{index.ts:163-235,ray-cognitive-loop.ts:1102,1155-1459,1587-1661}` | `classifyTier` 把无外部副作用的高分内部点子（`!internalOnly && combinedScore >= 0.72`）误划为 `propose_work`，导致既不静默探索也无法自然提及；反思阶段 `tools: []` 且只调用 `recordReflectionMemory` | 高价值内部整合/整理点子被自己卡死；四级反思无法消解旧记忆矛盾 | **`RELAX / AUTO-DEFAULT`**：仅当 `requiresExternalEffect === true` 时分类为 `propose_work`；内部高分点子流向 `natural_mention` + `silent_explore`；反思注入现有记忆摘要与冲突簇，支持执行 `memoryActions` 整理 |
| **D7** | `preference-learning` `mutatedAgents` 单次限制与 T2 记忆晋升审批阻塞 | `plugins/preference-learning/src/{tools.ts:63-72,115,134,catalog.ts:40-67,130-138,service.ts:315-364}`<br>`plugins/personal-memory/src/{service.ts:744-821,promotion.ts:1-192}` | T1 样式叠加层已自动生效，但 `WeakSet` 限制每个 Agent 全生命周期仅能调用 1 次 `preference_activate`/`rollback`；T2 `memory.retention: 'long-term'` 晋升通过 `submitPreferencePromotion` 强制发起阻塞审批卡片 | 多偏好调整受阻，且 T2 长期保留偏好在无头或默认模式下被审批卡死 | **`REMOVE`（单次限制与阻塞审批）**：移除 `mutatedAgents` `WeakSet` 单次上限；`submitPreferencePromotion` 在 `approvalMode !== 'delivery-required'` 时直接落盘 `memoryStore`（保留补偿撤回链路） |

### 2.5 Domain E：自进化、工作项、自动化、自主增长、目标、技能与评估

| 编号 | 机制与符号 | 位置（文件与行号） | 现状机制与摩擦/成本/准确率影响 | 真实风险 vs 伪风险 | 裁决与目标行为 |
| --- | --- | --- | --- | --- | --- |
| **E1** | `assistant-work-items` `observe` 模式、必填到期炸弹与 `ownerContinuation` 全量校验 | `plugins/assistant-work-items/src/config.ts:355-370,530-565,630-655,720-750,965-995`<br>`plugins/assistant-work-items/src/{admission.ts:529,owner-access.ts:67,74,continuation.ts:72,259,293,334,diagnosis.ts:101,owner-replies.ts:81,126,service.ts:983,1528,2109,2124,3119,3216,3292}` | 默认 `mode: 'observe'`、`admission.allowedKinds: []`、`ownerContinuation.enabled: false`；切换 `'active'` 强制校验 `workerAutomationId`、带未来 `expiresAt` 的 `scope`（多处运行期比较 `expiresAt <= now`）及 `allowedKinds` 含 `foreground-repair`；开启 `ownerContinuation` 时 `normalizeOwnerContinuation`/`normalizeDiagnosis` 强制校验 9 个必填字段与独立 `budgetId` | 后台持久工单入队、前台失败自动自愈与汇报续办开箱全瘫 | **`RELAX / AUTO-DEFAULT`**：当 `RayHome`/`RaySelf` 激活且可推导本地 `scope` 时默认 `mode: 'active'`、将 `scope.expiresAt`（及 `ownerContinuation`/`diagnosis` `expiresAt`）改为对非过期本地 `RaySelf` 作用域可选并同步放行全部运行期到期比较、补齐 `allowedKinds: ['foreground-repair', 'learning', 'owner-continuation']`、`workerAutomationId` 与完整 `ownerContinuation` 9 项字段及策略预算（见第 4.6 节） |
| **E2** | `assistant-automations` 调度器默认关闭 | `plugins/assistant-automations/src/service.ts:295-311`<br>`plugins/assistant-automations/cordis.patch.yml:7`<br>`plugins/personal-assistant/cordis.patch.yml:66` | 独立部署包补丁与复合包补丁均将 `schedulerEnabled` 设为 `false`，且 `allowUnbudgetedExecution: false` | 全部定时反思、做梦巡检、增长唤醒、工作项调度与健康巡检开箱停转 | **`RELAX / AUTO-DEFAULT`**：在 `src/service.ts:295`、`assistant-automations/cordis.patch.yml:7` 与 `personal-assistant/cordis.patch.yml:66` 统一默认 `schedulerEnabled: true`，并在未配置静态 `budgetId` 时允许系统认知/成长自动化对接 `RayEnergyRuntime` 自由精力账本（继续保持 `allowUnbudgetedExecution: false`） |
| **E3** | `assistant-growth-driver` 全子模块默认关闭、`usageLearning` 预算前置门禁与 `intervalMs = 0` 硬约束 | `plugins/assistant-growth-driver/src/config.ts:210-295,488-586`（`570-579`）<br>`plugins/assistant-growth-driver/src/index.ts:802-818`<br>`plugins/assistant-growth-driver/src/usage-runtime.ts:629-630`<br>`plugins/assistant-policy/src/service.ts:638-643,2753-2757` | `intervalMs: 0` 且 `scope`/各消费器全为 `undefined`；`config.ts:570-579` 启用 `usageLearning` 时强制校验 `budgetId`、`scanBudgetId`、`scanBudgetAmount`、绝对 `databasePath` 与 `intervalMs === 0`；且 `index.ts:804` 调 `policy.reserve` 在未配静态预算时会抛 `budget-not-configured` | 做梦点子、联想候选、使用学习与源码提案开箱完全不运转或因缺预算配置被静默跳过 | **`RELAX / AUTO-DEFAULT`**：在 `RayHome`/`RaySelf` 就绪时自动绑定 `scope`、默认 `budgetId`/`budgetAmount`/`usageLearning.{databasePath,scanBudgetId,scanBudgetAmount}` 与 `intervalMs: 0`（配合 `assistant-automations` 定时唤醒）；同时在 `assistant-policy` 内置基线预算并在 `assistant-growth-driver` 补齐 `RayEnergyRuntime` 回退，消除 `budget-not-configured` |
| **E4** | `assistant-growth-experiments` `propose-only` 默认值 | `plugins/assistant-growth-experiments/src/service.ts:36-46` | 默认 `promotionMode: 'propose-only'` | 通过独立验收的工作流改进依然滞留待批队列 | **`RELAX / AUTO-DEFAULT`**：默认 `promotionMode: 'full'`（在独立验证通过后自动晋升，保留 `/veto` 与回归自动回退） |
| **E5** | `assistant-evolution` `reviewSupervisedGrowthAdoption` 强依赖审批路由 | `plugins/assistant-evolution/src/service.ts:114-130,949-951,1357-1375,2266,2315` | `propose` 已支持 `ray-self` 回退，但 `951` 行 `reviewSupervisedGrowthAdoption` 仍硬调用 `this.approvalRoute` 且 `2266, 2315` 受 `toolDefaultEffect: deny` 拦截 | 无头或无 Delivery 环境下监督采纳评审报错 | **`RELAX / AUTO-DEFAULT`**：保持 `autonomousAdoption: true`、`autonomousRollback: true`；为 `951` 行补齐 `raySelf` 自主回退并放行基础策略 |
| **E6** | `assistant-proactive` 路由与入站评估配置缺失 | `plugins/assistant-proactive/src/index.ts:163-235`<br>`plugins/assistant-proactive/src/ray-cognitive-loop.ts:1039-1083` | `reflection` 与 `intakeEvaluation` 缺省无模型与规则时部分入站信号静默跳过 | 后台反思/入站评分缺乏开箱默认值 | **`RELAX / AUTO-DEFAULT`**：自动继承活跃 `provider`/`model`（沿用 `resolveLlmRoute` 回退链），并在挂载 `assistantWorkItems` 时为 `intakeEvaluation.preset` 设默认 `'balanced'` |
| **E7** | `assistant-goals` 全能力默认关闭 | `plugins/assistant-goals/src/service.ts:71-130` | `preauthorizedSchedule: false`、`eventWaits: false`、`preauthorizedCreateMaxRounds: 0` | 目标自主创建、调度与事件等待开箱无法使用 | **`RELAX / AUTO-DEFAULT`**：默认开启 `preauthorizedSchedule: true`、`eventWaits: true`、`preauthorizedCreateMaxRounds: 4`（受 `RayEnergyRuntime` 约束），保留 `verifyNativeRounds` / `verifyGoalOutcome` 独立验收 |
| **E8** | `assistant-skills` 工具白名单过窄 | `plugins/assistant-skills/src/service.ts:290-297`<br>`plugins/assistant-skills/src/{repair-admission.ts,holdout-qualification.ts}` | `allowedTools` 默认仅 `['read', 'write', 'edit']`，缺少 `glob`/`grep` | 日常自创技能执行受限 | **`RELAX / KEEP HOLDOUT`**：扩展 `allowedTools` 默认至 `['read', 'glob', 'grep', 'write', 'edit']`；保留面向基准测试技能的独立留出验证 |
| **E9** | `assistant-evaluation` 注意力调参窗口 | `plugins/assistant-evaluation/src/{service.ts:341-388,attention-tuning.ts:1-100}` | 自动收紧打扰阈值；放宽需回放与轻量单选确认 | 低打扰且收敛安全 | **`KEEP (LOW-FRICTION)`**：保持现有自动收紧与一键放宽机制 |

### 2.6 Domain F：插件热插拔准入与仓库源码管道（`plugins/plugin-control-plane`, `plugins/assistant-verifier`, `packages/assistant-growth-contract`）

| 编号 | 机制与符号 | 位置（文件与行号） | 现状机制与摩擦/成本/准确率影响 | 真实风险 vs 伪风险 | 裁决与目标行为 |
| --- | --- | --- | --- | --- | --- |
| **F1** | `$RAY_HOME` 自创有状态插件三级热插拔管道 | `plugins/plugin-control-plane/src/ray-stateful-hotplug.ts:158-219,4680-5200`<br>`plugins/assistant-verifier/src/hotplug-admission.ts:751-935`<br>`packages/assistant-growth-contract/src/hotplug-ast.ts:55-240` | Stage-1 无网沙箱子 Cordis 试运行 + AST 静态禁令 + `assistant-verifier` `Ed25519` 凭据 + 活 Cordis 作用域门面包裹 + 观测探针自动回滚 + `RAY_SPINE_AND_KERNEL_PLUGIN_DENYLIST`（21 个脊髓/内核包） | **全程零主人弹窗**、零重启秒回滚，同时防止恶意/BUG 插件搞垮主进程或替换策略内核 | **`KEEP (LOW-FRICTION)`**：作为示范级结构性底线完整保留；后续按需在 `declaredPermissions.hostApis` 暴露受控 `http` API |
| **F2** | 仓库级源码作业与发布权威管道 | `plugins/plugin-control-plane/src/{source-jobs.ts,source-approval-authority.ts,source-release-authority.ts}`<br>`packages/assistant-growth-contract/src/plugin-protection.ts:25-67` | 多角色 `Ed25519` 签批与 git worktree 修改仓库插件源码（`MODEL_PROPOSAL_PROTECTED_PLUGINS` 等） | 适合无人值守仓库级发版工程，不应用于 Ray 日常能力演化 | **`KEEP SEPARATE`**：保持与日常 `$RAY_HOME` 热插拔分离，Ray 日常能力成长固定走 `RayStatefulHotplugRuntime` |

### 2.7 Domain G：向导、Web/桌面控制台、投递、CLI、安装脚本、供应商、钥匙串与事件触发器

| 编号 | 机制与符号 | 位置（文件与行号） | 现状机制与摩擦/成本/准确率影响 | 真实风险 vs 伪风险 | 裁决与目标行为 |
| --- | --- | --- | --- | --- | --- |
| **G1** | `assistant-web-owner` 授权向导与 30 天租约炸弹 | `plugins/assistant-web-owner/src/autonomy-grants.ts:18,1208-1213,1274-1345,1681-1727`<br>`plugins/assistant-web-owner/src/setup.ts:1-541` | 要求离线停机命令行生成规则，且所有授权硬编码 `DEFAULT_LEASE_DAYS = 30` 到期失效 | 每过 30 天记忆学习、做梦与后台自主权全部静默过期失效 | **`REMOVE`（本地单 Owner 30 天过期锁）**：本地单 Owner 自主授权不再写入强制过期时间戳（`expiresAt?: undefined`），仅在外部/多租户托管授予时保留有限租约；用 `/veto` + 精力上限 + `emergency-stop` 替代过期时钟 |
| **G2** | 安装脚本与 `dsh-plugin-setup` 前置确认门禁 | `scripts/install/common.sh:89-143,988-1044,3708-3835`<br>`packages/cli/src/install.ts:204-211`<br>`plugins/assistant-policy/src/plugin-setup.ts:1041-1211` | `install.ts` 默认注入 `--scenario supervised`；`common.sh:3719-3722` 拒绝无 `--confirm-dangerous-full-access` 的全权限参数；`plugin-setup.ts` 因缺向导字段跳过启用做梦、记忆学习与主动性 | 新装环境看似安装成功，实则关键自主循环半残 | **`RELAX / AUTO-DEFAULT`**：在本地 OS 沙箱保护下允许默认启用自主配置，无需 `--confirm-dangerous-full-access`；`recommendedPluginPreset` 在 `RaySelf`/`RayHome` 就绪时自动激活记忆学习、做梦与入站评估 |
| **G3** | `owner-console` 退化回写风险、向导体检锁与 `assistant-delivery` 双向污点污染 | `plugins/owner-console/src/doctor-repair.ts:77-136`<br>`plugins/owner-console/src/autonomy-setup.ts:1105-1255`<br>`plugins/owner-console/src/autonomy-control.ts:539`<br>`plugins/owner-console/src/build-approvals.ts:48-75`<br>`plugins/assistant-delivery/src/{ray-worker-runtime.ts:1047-1114,1350-1369,1589-1663,service.ts:2241-3213}` | **严重回退风险**：`doctor-repair.ts:95,123` 硬编码恢复 `approvalMode: 'delivery-required'` 与 `schedulerEnabled: false`；`autonomy-setup.ts:1111-1175` 强求三独立权威才能 `overallReady`；`autonomy-control.ts:539` 卡死做梦开启；`ray-worker-runtime.ts:1623-1630` 在待转述结果含污点时通过 `setRuntimeContextTaint` 跨 Worker 永久污染前台意识 | Doctor 一修复就把系统打回审批阻塞态；控制台误报未就绪；单个 Worker 搜索网页反手毒化整个前台意识 | **`RELAX / FIX SPLIT-BRAIN`**：同步更新 `doctor-repair.ts`、`autonomy-setup.ts`、`autonomy-control.ts` 与自主默认态一致；修复 `ray-worker-runtime.ts` 污点仅限当轮未消化转述（转述消耗即清，不向无关新 Worker 传染历史污点）；**保留** `assistant-delivery` 对远程渠道的 `ownerRoutes`/`pairing` 鉴权，并放行本地 `local:*` 配对与已验签 `owner-dm` 基础规则 |
| **G4** | CLI Host 精确 RC 版本锁死与 Provider 技术限制 | `packages/cli/src/host-runtime.ts:67-76`<br>`plugins/assistant-deepseek-budget/src/config.ts`<br>`plugins/traex-acp-provider/src/config.ts`<br>`plugins/coding-subscription-provider/src/config.ts` | `host-runtime.ts:68` 死锁 `version === '0.2.2-rc.5'`；`agyMaxPromptBytes` 限制 190 KiB 规避截断协议缺陷 | Host 小版本升级即被 CLI 拒认；部分技术性上限属真实协议保护 | **`RELAX`（版本锁）/ `KEEP`（协议上限）**：将 `isSupportedCandidateVersion` 放宽为与 `docs/rsi-status.md` 一致的 semver 范围 `>=0.2.2-rc.5 <0.3.0`；保留 `agyMaxPromptBytes` 与 SSE 防护 |
| **G5** | `credentials-keychain` 与 `event-triggers` 默认空白名单 | `plugins/credentials-keychain/src/config.ts:16-100`<br>`plugins/event-triggers/src/config.ts:382-395` | 钥匙串强制限定消费者/用途/租约；`event-triggers` 默认 `allowedFileRoots: []`、`allowedHttpOrigins: []`、`allowedHttpHosts: []`、`ipv6Mode: 'deny'` | 钥匙串边界极干净；`event-triggers` 本地工作区文件监视器开箱即被空 `allowedFileRoots` 拦阻 | **`KEEP`（钥匙串与 SSRF 防护）/ `RELAX`（文件监听根）**：保留 `credentials-keychain` 与 HTTP SSRF/IPv6 拒绝策略；在 `personal-assistant` 装配下默认将 `[workspace]` 与非内核 `$RAY_HOME` 可写子目录填入 `allowedFileRoots` |

### 2.8 边缘模块全面核验摘要（确认无隐藏 OOTB 阻塞）

| 模块 | 核验文件与关键机制 | 结论与裁决 |
| --- | --- | --- |
| **`plugins/assistant-actions/`** | `src/guards/{http-guard.ts:126-539, lark-guard.ts:56-274, calendar-guard.ts:67-314, shell-guard.ts:58-449}`、`src/broker-policy.ts:136-463`、`src/service.ts:313-325` | 仅当会话命中显式 `grants`/`externalGrants`/`actionGrants` 才受 WP08 租约/目的限制，常规会话直接 `next()`；**无 OOTB 阻塞**，**`KEEP (LOW-FRICTION)`** 保留 SSRF/IP 固定/响应泄漏扫描 |
| **`plugins/assistant-heartbeat/`** | `src/config.ts:61-246`、`src/service.ts:128-147` | 默认 `heartbeats: []`，无隐藏向导；在 M3 启用后台策略规则与 `schedulerEnabled: true` 后即刻畅通 |
| **`plugins/assistant-recovery/`** | `src/config.ts:40-167`、`src/service.ts:160-484` | 默认 `jobs: []`；仅显式配置宿主机恢复作业时校验路由与预演，补偿接口无人工弹窗，**`KEEP (LOW-FRICTION)`** |
| **`plugins/assistant-health/`** | `src/service.ts:263-514` | 只读健康聚合器，当前会报告 `assistantDreaming` / `assistantProactive` / `assistantMemoryLearning` 因默认休眠而降级；M2/M3 激活后这些假告警自动转绿 |
| **`plugins/acp/`** | `src/index.ts:298-337`、`src/control.ts:45-382` | 仅转发 DSH 发出的 `approval/request`，本身无独立锁或污点门禁；M3 消除误报后自然无弹窗 |
| **`plugins/hello/`** | `src/index.ts:1-10` | 仅输出加载日志，零门禁 |
| **`plugins/lark-channel/`** | `src/config.ts:33-207`、`src/approval.ts:28-120`、`src/setup-profile.ts:53-78`、`src/setup.ts:2260-2267` | `approval.ts` 执行 HMAC-SHA256 卡牌验签与 `ownerUser === operatorId` 校验，是防止群聊劫持的核心身份防线，**`KEEP (LOW-FRICTION)`** |

> **全仓包覆盖完备性说明（`36/36` `plugins/*` + `4/4` `packages/*`）**：除上述 36 个插件与前文详述的 `packages/assistant-growth-contract`、`packages/cli` 外，其余两个共享库已同步核验并纳入边界覆盖：`packages/llm-route-capabilities`（`src/index.ts:16-41`，仅负责适配器工具调用模式声明与 `AgentLoopRequestAttestor` 压缩调用声明，无审批、污点或向导门禁）以及 `packages/task-acceptance-contract`（`src/types.ts:1-60`，定义独立任务验收与留出集契约类型，由第 5 节保留底线 **I7** 统一覆盖）。

---

## 3. M2 落地实现与接口契约（自主记忆、冲突推断、做梦与整理）

M2 负责实现 **R2** 与记忆/认知侧的 **R4**，覆盖以下 9 个模块边界（其中 `assistant-verifier` 仅修改 `src/memory-review*.ts` 及其对应测试）。

### 3.1 `personal-memory`（`plugins/personal-memory/`）

1. **配置默认态与维护参数（`src/service.ts`, `cordis.patch.yml`）**：
   - 将 `approvalMode` 枚举扩展为 `'autonomous' | 'delivery-or-headless' | 'delivery-required'`，并在 `baseConfigSchema`（`src/service.ts:154-155`）与 `plugins/personal-memory/cordis.patch.yml:7` 中**默认设为 `'autonomous'`**（`plugins/personal-assistant/cordis.patch.yml:44` 由 M3 同步对齐）。保留 `'delivery-required'` 作为显式严格选入模式。
   - 新增维护参数：
     - `sweepIntervalMs?: number`（默认 `300_000`，`min(0)`）
     - `tombstoneRetentionMs?: number`（默认 `7 * 86_400_000`，`min(0)`）
     - `proposalRetentionMs?: number`（默认 `7 * 86_400_000`，`min(0)`）
     - `autoSupersedeOnRef?: boolean`（默认 `true`）
2. **非污点直通落盘、无头回退与命名空间可见性（`src/service.ts`, `src/store.ts`, `src/tools.ts`）**：
   - 在 `proposeFromTool`（`538-608`）中，当 `approvalMode !== 'delivery-required'` 时**不再调用 `policy.runOwnerRequestedChange`**。
   - 通过 `policy.resolveTurnIsolationScope?.(sessionId)?.tainted === true` 判定当前轮污点状态：
     - **进入 `this.propose` 审批路径**的条件（满足其一即拦截）：`approvalMode === 'delivery-required'`；`(op !== 'remove' && entry.sensitivity === 'sensitive')`；或 `tainted === true`（对污点轮次的私有/用户确认记忆写改删予以拦截或降级为未确认外部证据）。
     - **直接提交**的条件（`!tainted && (op === 'remove' || entry.sensitivity === 'private')`）：优先沿用 Delivery 命名空间；无 Delivery 或 `this.delivery !== undefined` 但暂无活跃 Owner 路由/绑定时自动回退为 `ray-self` 无头命名空间（不再抛 `missing-approval-route` 或 `missing-identity`）；经 `policy.authorizeAgent` 后调用 `memoryStore.applyApprovedMutation` 直接落盘并返回 `status: 'approved'`。
   - **修复 `'autonomous'` 与 `delivery-or-headless` 分支不一致及无路由回退（`src/service.ts:1065-1105, 1192-1263`）**：
     - 将 `agentContext`（`1089`）与 `recordReflectionMemory`（`1231`）中的 `=== 'delivery-or-headless'` / `!== 'delivery-or-headless'` 统一修改为判定 `!== 'delivery-required'`，确保 `'autonomous'` 与 `'delivery-or-headless'` 在所有无头分支行为一致。
     - 当 `this.delivery !== undefined`（`personal-assistant` 默认装配常态）但尚未连接任何活跃 Delivery Owner 路由/绑定时，`agentContext`（`1087-1104`）与 `recordReflectionMemory`（`1220-1222`）不再跳过无头分支或返回 `undefined` / 抛 `missing-identity`，而是回退至 `headless:ray-self` 命名空间。
     - **统一/桥接 `MemoryStore` 命名空间可见性（`src/store.ts:315, 2670-2682`）**：由于 `MemoryStore` 按 `namespace_key` 严格隔离查询（`#visibleRecords`），在 Delivery 路由连接前写入 `headless:ray-self` 的记忆会在后续 `delivery` 命名空间会话中“隐身”。M2 须在 `approvalMode !== 'delivery-required'` 且当前 Owner 归属本机单 Owner 时，让 `#visibleRecords` / `search` / `snapshot` / `inspectMemorySummary` 将 `headless:ray-self` 命名空间纳入可见集（或在首次绑定 Delivery Owner 命名空间时将其安全桥接/归并至 Owner 本地命名空间），同时绝不跨不同外部 principal 泄露。
   - 同步更新 `hasCurrentOwnerToolProof(exec)`（`610-630`）：在 `approvalMode !== 'delivery-required'` 且 `!tainted` 时，私有 `add`/`replace`/`remove` 均直接返回 `true`。
3. **SQLite Schema v8 升级与迁移（`src/sqlite.ts`, `src/types.ts`）**：
   - 将 `memorySchemaVersion` 从 `7` 升至 `8`，实现 `migrateV7ToV8(database)`：
     - 重建 `memory_records` 扩展 `status IN ('active', 'removed', 'superseded')`，新增 `superseded_by TEXT`、`superseded_at INTEGER`。
     - 新增部分索引 `CREATE INDEX memory_records_expires ON memory_records(status, expires_at) WHERE expires_at IS NOT NULL;`。
     - 为 `memory_audit` 追加列：`previous_record_json TEXT`、`consolidation_id TEXT`、`actor TEXT`。
   - 更新 `MemoryStatus` 与 `MemoryRecord` 类型定义。
4. **原子 `supersedes`、多维冲突聚类、结构化整理与周期清理（`src/store.ts`, `src/service.ts`, `src/tools.ts`）**：
   - **原子 `supersedes`**：在 `MemoryStore.#add` / `#replace` 事务中，当 `entry.supersedes` 非空且 `autoSupersedeOnRef === true` 时，自动定位同 `namespace_key` 下活跃目标行，将其置为 `status = 'superseded'`、`superseded_by = newRecord.id`、`superseded_at = now`、删除其 `memory_tokens`、记录 `previous_record_json` 到 `memory_audit`，并向 `#pendingChanges` 发射 `'remove'` 事件（确保 `assistant-association` 立即同步撤回旧图节点）。
   - **冲突检测 `detectConflictClusters`**：输出 `MemoryConflictCluster`（`kind: 'claim-key' | 'semantic-overlap'`），在现有精确 `claim.key` 分组基础上，增加基于活跃私有记忆同作用域词元 Jaccard 重合度 `>= 0.45`（或同实体不同内容哈希且尚未互相取代）的语义冲突聚类。
   - **结构化整理 `MemoryConsolidationPort` 与工具 `memory_consolidate`**：
     ```ts
     export interface MemoryConsolidationInput {
       consolidationId: string
       idempotencyKey: string
       actor: 'agent-tool' | 'reflection' | 'dreaming' | 'memory-learning' | 'association' | 'preference-learning'
       reason: string
       namespace?: MemoryOwnerNamespace
       workspace?: string
       upserts?: readonly {
         op: 'add' | 'replace'
         identity: MemoryIdentity
         id?: string
         expectedVersion?: number
         supersedesIds?: readonly string[]
         entry: MemoryEntryInput
       }[]
       retire?: readonly {
         identity: MemoryIdentity
         id: string
         expectedVersion: number
         status?: 'removed' | 'superseded'
         supersededBy?: string
       }[]
     }

     export interface MemoryConsolidationPort {
       inspectMemorySummary(options?: { workspace?: string; limit?: number }): {
         records: readonly MemoryRecord[]
         conflicts: readonly MemoryConflictCluster[]
       }
       consolidateMemories(input: MemoryConsolidationInput): MemoryConsolidationResult
       rollbackConsolidation(consolidationId: string): {
         reverted: boolean
         restoredIds: readonly string[]
       }
     }
     ```
     - 单事务原子执行全部 `upserts` 与 `retire`，将改前完整镜像写入 `memory_audit.previous_record_json` 并向 `policy.raySelf` 注册 `memory-consolidation:<consolidationId>` 的 `registerVetoHandler` 回滚处理器，同时写入可否决自传条目（`kind: 'memory-consolidation'`, `targetRef: 'memory-consolidation:<consolidationId>'`），确保第 4.5 节扩展后的 `vetoByOwner()` 能在 1 轮 `/veto` 内无条件命中并事务回滚。
     - 同步开放 `memory_consolidate` 工具（受非污点围栏与 `sensitivity === 'private'` 约束）。
     - 修复 `recordReflectionMemory`（`1203-1240`）：存在 `rayHome`（或 `approvalMode !== 'delivery-required'`）时即使 `this.delivery !== undefined` 但暂无活跃外部路由也自动回退至 `ray-self` 命名空间，内部转调 `consolidateMemories`。
   - **周期清理 `MemoryStore.sweepMaintenance`**：由 `reconcile` 定时器按 `sweepIntervalMs` 触发，自动将 `expires_at <= now` 的活跃记录转为 `'removed'`（并发出 `'remove'` 事件），物理清理超过 `tombstoneRetentionMs` 的 `'removed'`/`'superseded'` 旧墓碑行（级联清理 `memory_tokens`），并清理超期的终态 `memory_proposals` 与 `memory_proposal_intents`。

### 3.2 `assistant-proactive`（`plugins/assistant-proactive/src/ray-cognitive-loop.ts`）

- **`synthesizeReflectionWithLlm`（`1155-1459`）**：反思前调用 `personalMemory.inspectMemorySummary({ limit: 24 })` 与 `episodicRuntime()?.recall({ limit: 8 })` 注入现有记忆和冲突簇；支持在结构化输出中直接返回 `memoryActions`（`add | replace | supersede | remove | merge`），通过 `personalMemory.consolidateMemories({ actor: 'reflection', ... })` 原子落地。
- **`classifyTier`（`1587-1602`）**：修正分层条件，**仅当 `input.requiresExternalEffect === true`** 时返回 `'propose_work'`；内部无外部副作用的高分点子若 `!internalOnly && combinedScore >= naturalMentionThreshold` 进入 `'natural_mention'`（并在满足探索条件时同步执行静默探索），其余达标内部点子进入 `'silent_explore'`。

### 3.3 `assistant-dreaming`（`plugins/assistant-dreaming/`）

- **`src/projection.ts`（`18-45`）**：
  - 扩展 `DreamPersonalMemoryPort`（`31`），以 `inspectMemorySummary` / `listActiveRecordsForAssociationSync` 替代受授信锁死的 `listLearningTargets`，将活跃私有记忆与 `kind: 'memory-conflict'` 冲突簇直接投影为 `DreamMaterial`。
  - **解决 `DreamEvidenceItem` -> `MemoryConsolidationInput` 元数据映射缺口**：由于当前 `DreamEvidenceItem`（`18-22`）仅包含 `{ kind, summary, evidenceRef }` 而缺失 `id`、`version` 与 `MemoryIdentity`，M2 在 `projection.ts` 中扩展 `DreamEvidenceItem`（增加 `'memory-conflict'` 类型及可选 `memoryMeta?: { id?: string; expectedVersion?: number; identity?: MemoryIdentity; conflictRecordIds?: readonly string[] }`，或在 `buildDreamMaterial` / `runtime.ts` 内维护 `Map<evidenceRef, { id: string; expectedVersion: number; identity: MemoryIdentity }>` 权威索引表），使 `dream_consolidate_memories` 校验模型提交的 `evidence_refs` 属于当前 `material.items` 后，能在 `runtime.ts` 确定性映射为合法的 `MemoryConsolidationInput`（含完整 `identity`、`id`、`expectedVersion`）完成 `replace`/`retire`。
- **`src/dream-agent.ts` & `src/runtime.ts` & `src/config.ts`**：注册受控工具 `dream_consolidate_memories`（校验全部 `evidence_refs` 必须来自当前 `material.items`，将默认 `maxToolCalls` 由 `1` 升至 `2`），在 `runtime.ts` 中对接 `personalMemory.consolidateMemories({ actor: 'dreaming', ... })`。
- **`src/runtime.ts:605-632`**：当 `policy.raySelf` 存在且 `budgetId === 'assistant-dreaming-runs'` 时，若未配置静态 `policy.getBudgetConfig`，自动以 `RayEnergyRuntime` 自由精力可用额度作为有效预算兜底（继续服从 `emergencyStop` 与显式 `deny` 规则）。

### 3.4 `assistant-memory-learning` & `assistant-verifier/src/memory-review*.ts`

- **`plugins/assistant-memory-learning/src/{config.ts,index.ts,extractor.ts,runtime.ts}`**：
  - 增加 `'autonomous-local'` 模式：当 `policy.raySelf` 存在且配置未填写 10 项向导绑定键时开箱自动激活，自动推导 `databasePath = $RAY_HOME/state/assistant-memory-learning/learning.sqlite` 与本地作用域，不再要求 `expiresAt` 或 64 位十六进制摘要。保留 `validateLearningConfig` 供显式 `signed-grant` 调用方与测试使用。
  - **隔离 `'autonomous-local'` 运行时与 `MemoryLearningRuntime` 构造端口校验（`src/runtime.ts:86-102`、`packages/assistant-growth-contract/src/memory-learning.ts`）**：`MemoryLearningRuntime` 构造函数（`92-99`）硬断言 `ports.memory` 必须具备 `['listLearningTargets', 'inspectLearningAdoptionAvailability', 'lookupLearningAdoption', 'adoptReviewedLearning']` 且 `ports.verifier` 必须具备 `['inspectMemoryLearningReviewAvailability', 'reviewMemoryLearning', 'lookupMemoryLearningReview']`，同时 `packages/assistant-growth-contract/src/memory-learning.ts:55-60,152-209` 的 `validateMemoryLearningProposal`/`validateMemoryLearningReviewRequest` 强制校验单轮 `evidenceQuote`、仅允许 `'fact' | 'experience'` 及 `signed-grant` 完整 owner/digest 字段。因此 M2 须为 `'autonomous-local'` 提供独立本地学习执行器分支（或在 `mode === 'autonomous-local'` 时在进入 `MemoryLearningRuntime` 前分流 / 放宽其构造端口与契约校验），直接消费 `MemoryConsolidationPort`（`inspectMemorySummary` + `consolidateMemories`）而非依赖受授信锁死的旧端口与 `signed-grant` 契约；原有 `MemoryLearningRuntime` 与 `packages/assistant-growth-contract/src/memory-learning.ts` 保持原样供显式 `signed-grant` 部署使用。
  - 在 `'autonomous-local'` 模式下向提取器注入完整活跃记忆（含 `user` 与 `agent` 归属）及冲突簇，允许跨轮次综合归纳、冲突裁决与过期淘汰（放宽单轮逐字 `evidenceQuote` 与显式“忘掉”句式限制），通过 `personalMemory.consolidateMemories({ actor: 'memory-learning', ... })` 事务落盘，跳过冗余的第二轮 LLM 评审。
- **`plugins/assistant-verifier/src/{memory-review.ts,memory-review-native.ts}`**：为显式 `signed-grant` 部署保留独立评审；当入参携带多轮整理/冲突上下文时，更新 `memory-review-native.ts:17` 提示词以基于语义矛盾与证据评估 `replace`/`remove`，而非死板要求字面“forget”指令。

### 3.5 `assistant-association`、`personal-wiki`、`memory-wiki-bridge` & `preference-learning`

- **`assistant-association`**：
  - `src/dreaming.ts:56,101`：默认 `allowModelSynthesis: true`，并在挂载 `personalMemory` 与 `llm` 且自由精力充足时支持执行 LLM 冲突整理并回写 `consolidateMemories({ actor: 'association', ... })`。
  - `src/dreaming.ts:481-630`、`src/intake-signal.ts:336-353`、`src/web-learning.ts:95-108`、`src/config.ts:42-65`：在 `policy.raySelf` 就绪且无显式拒绝时允许后台执行；`allowedDomains` 为空时放开基于兴趣的只读网页检索/抓取（严格保留 SSRF/私网 IP/IPv6/单次体积/每日上限防护）；`paramTuning` 默认 `minHoldoutSamples: 20 -> 5`、`observationMs` / `rollbackCooldownMs: 7d -> 24h`。
- **`personal-wiki` & `memory-wiki-bridge`**：
  - `personal-wiki/src/{service.ts,tools.ts}`：增加 `approvalMode?: 'autonomous' | 'delivery-or-headless' | 'delivery-required'`（默认 `'autonomous'`），非污点会话（`!isTaintedExecution(exec)`）不再走 `policy.runOwnerRequestedChange`，直接基于 `expectedRevision` CAS 提交（写入改前快照、向 `policy.raySelf` 注册 `registerVetoHandler` 并记录可否决自传条目 `kind: 'wiki-update'` / `targetRef: 'wiki:<pageId>:<revision>'` 供 1 轮 `/veto` 撤回）；污点轮次写入依然经 `this.propose(...)` 审批。
  - `memory-wiki-bridge/src/{service.ts,tools.ts}`：将 `principal` 设为可选（缺省 `'ray-self'`），非污点且底层服务处于自主模式时直接执行晋升与固定。
- **`preference-learning`**：
  - `src/tools.ts:63-72,115,134`：移除 `mutatedAgents` `WeakSet` 单 Agent 全生命周期仅 1 次调用限制（改为不阻塞正常多偏好调节）。
  - `personal-memory/src/service.ts:744-821`：`submitPreferencePromotion` 在 `approvalMode !== 'delivery-required'` 时直接提交 `memory.retention: 'long-term'` 晋升到 `memoryStore`（保留 `cancelPreferencePromotion` 补偿链路）。

---

## 4. M3 落地实现与接口契约（策略、污点、隔离、自进化与开箱默认生效）

M3 负责实现 **R3** 与全系统层面的 **R4**，以下 **7 项契约**锁定所有跨包默认配置、策略与运行边界。

### 4.1 契约 1 — 基础策略规则（`background`、`background agent` 与 `owner-dm`）及默认记忆模式对齐

保留 `plugins/assistant-policy/cordis.patch.yml` 的 `toolDefaultEffect: 'deny'` 作为未知外部调用方（含无 `principal` 的未验权外部 `agent` 与未验权群成员）的评估兜底，并保持 `dsh-ray-foreground-capability-*` 既有 `initiators: ['foreground']` 契约不变。

**评估器通配符语义约束（`plugins/assistant-policy/src/evaluator.ts:190-192`）**：`matchPattern(pattern, value)` 在 `pattern === undefined` 时返回 `true`，但当 `pattern === '*'` 且 `value === undefined` 时返回 **`false`**（`if (pattern === undefined) return true; if (value === undefined) return false;`）。因此：
- 凡是匹配可能省略 `workspace` 或 `principal` 的内部/本地/外部入口调用的规则，**必须在 `PolicySubjectMatcher` 中显式省略 `workspace` / `principal`（保持 `undefined`，禁止写 `'*'`）**；
- 凡是匹配 `initiator: 'external'` 的 `agent` 会话的规则，**必须保留 `principal: '*'`**，以精确允许绑定了 `principal` 的 Owner DM / 持久化 Worker，同时保证 `plugins/personal-assistant/tests/index.spec.ts:86-91` 中无 `principal` 的外部 `standard` Agent 调用仍返回 **`DENY (default-deny)`**。

同时在 `plugins/assistant-delivery/src/ray-worker-runtime.ts:800` 将持久 Ray Worker 的 `policy.bindInitiator(preparedAgent, ...)` 从 `'external'` 对齐为 `'background'`（`ticket.principalId`），使长任务 Worker 与其后台认知定位一致；在 `plugins/personal-assistant/cordis.patch.yml` 与 `plugins/assistant-policy/src/service.ts`（`resolveEffectivePolicyAndBudgets`，检测到 `RayHomeRuntime` 时自动注入，**不再依赖 `toolDefaultEffect === 'allow'`**）挂载以下 **28 条基线允许规则**：

1. `ray-baseline:bg-automation`：`allow` `{ kind: 'background', id: '*' }`（省略 `workspace`/`principal`），动作 `['reconcile', 'execute', 'schedule', 'admit', 'wait-for-event', 'run-dry', 'repair', 'ingest']`，资源 `{ kind: 'automation', id: '*' }`，发起方 `['background']`（覆盖 `assistant-work-items/src/continuation.ts:88-90`、`assistant-goals/src/service.ts:1284-1289`、`assistant-automations/src/service.ts:1898,2274,2327` 等）。
2. `ray-baseline:external-automation-ingest`：`allow` `{ kind: 'external', id: '*' }`（省略 `workspace`/`principal`），动作 `['ingest']`，资源 `{ kind: 'automation', id: '*' }`，发起方 `['external']`（精确覆盖 `assistant-automations/src/service.ts:1937` 的外部事件入站，该调用不传 `principal` 且在未绑定自动化时省略 `workspace`）。
3. `ray-baseline:bg-goal-prepare`：`allow` `{ kind: 'background', id: '*' }`（省略 `workspace`/`principal`），动作 `['prepare', 'wake']`，资源 `{ kind: 'goal', id: '*' }`，发起方 `['background']`（覆盖 `assistant-automations/src/preparation.ts:121-131` 与 `assistant-delivery/src/service.ts:3274-3276` `action: 'wake'`）。
4. `ray-baseline:bg-memory`：`allow` `{ kind: 'background', id: '*' }`（省略 `workspace`/`principal`），动作 `['extract', 'review', 'adopt', 'consolidate', 'write', 'read', 'search', 'snapshot', 'propose', 'export']`，资源 `{ kind: 'memory', id: '*' }`，发起方 `['background']`。
5. `ray-baseline:bg-evolution`：`allow` `{ kind: 'background', id: '*' }`（省略 `workspace`/`principal`），动作 `['*']`，资源 `{ kind: 'evolution', id: '*' }`，发起方 `['background']`。
6. `ray-baseline:bg-association`：`allow` `{ kind: 'background', id: '*' }`（省略 `workspace`/`principal`），动作 `['dream.build', 'intake-observe', 'web.learn']`，资源 `{ kind: '*', id: '*' }`，发起方 `['background']`。
7. `ray-baseline:bg-health-inspect`：`allow` `{ kind: 'background', id: '*' }`（省略 `workspace`/`principal`），动作 `['inspect']`，资源 `{ kind: 'tool', id: '*' }`，发起方 `['background']`（覆盖 `assistant-health/src/service.ts:887-896` 省略 `workspace` 的全局快照巡检）。
8. `ray-baseline:bg-preference`：`allow` `{ kind: 'background', id: '*' }`（省略 `workspace`/`principal`），动作 `['*']`，资源 `{ kind: 'preference', id: '*' }`，发起方 `['background']`（覆盖 `preference-learning/src/service.ts:1388` 后台偏好操作）。
9. `ray-baseline:bg-event-observe-fs`：`allow` `{ kind: 'background', id: 'event-triggers:*' }`（省略 `workspace`/`principal`），动作 `['observe']`，资源 `{ kind: 'filesystem', id: '*' }`，发起方 `['background']`（覆盖 `event-triggers/src/service.ts:416-420` 在 `trigger.observer` 缺省时省略 `workspace`/`principal` 的文件监听，仍受 `allowedFileRoots` 守卫约束）。
10. `ray-baseline:bg-event-observe-net`：`allow` `{ kind: 'background', id: 'event-triggers:*' }`（省略 `workspace`/`principal`），动作 `['observe']`，资源 `{ kind: 'network', id: '*' }`，发起方 `['background']`（覆盖 `event-triggers/src/service.ts:530,586,614-622` 省略 `workspace`/`principal` 的网络监听，仍受 SSRF `ipv6Mode` / `allowedHttpHosts` / `allowedHttpOrigins` 守卫约束）。
11. `ray-baseline:bg-notify-owner`：`allow` `{ kind: 'background', id: '*' }`（省略 `workspace`/`principal`），动作 `['send', 'approval.send']`，资源 `{ kind: 'message', id: '*' }`，发起方 `['background']`（覆盖 `assistant-delivery/src/service.ts:3335,7309,7667,7788,7823,8142,9193-9197` 与 `assistant-skills/src/service.ts:2129-2131`）。
12. `ray-baseline:bg-agent-tools`：`allow` `{ kind: 'agent', id: '*', workspace: '*' }`（省略 `principal`），动作 `['execute', 'snapshot', 'read', 'inspect']`，资源 `{ kind: 'tool', id: '*' }`，发起方 `['background']`（覆盖后台 Agent 与 `'background'` 绑定的持久 Ray Worker 的工具执行，以及 `assistant-association/src/service.ts:644,691,1044`、`assistant-health/src/service.ts:859` 的 `authorizeAgent`）。
13. `ray-baseline:bg-agent-evolution`：`allow` `{ kind: 'agent', id: '*', workspace: '*' }`（省略 `principal`），动作 `['snapshot', 'inspect', 'propose', 'append', 'rollback']`，资源 `{ kind: 'evolution', id: '*' }`，发起方 `['background']`（覆盖 `assistant-evolution/src/service.ts:2148,2266,2315` 等后台 Agent 演化操作，同时继续将 `credential` 隔离在通配规则之外）。
14. `ray-baseline:bg-agent-memory`：`allow` `{ kind: 'agent', id: '*', workspace: '*' }`（省略 `principal`），动作 `['snapshot', 'search', 'read', 'propose', 'write', 'consolidate', 'export']`，资源 `{ kind: 'memory', id: '*' }`，发起方 `['background']`（覆盖后台 Agent 与持久 Worker 对 `personal-memory` 及 `assistant-association/src/service.ts:1108` 的记忆读写）。
15. `ray-baseline:bg-agent-wiki`：`allow` `{ kind: 'agent', id: '*', workspace: '*' }`（省略 `principal`），动作 `['search', 'read', 'lint', 'rebuild', 'propose', 'write']`，资源 `{ kind: 'wiki', id: '*' }`，发起方 `['background']`（覆盖后台 Agent 与持久 Worker 对 `personal-wiki` 的读写）。
16. `ray-baseline:bg-agent-preference`：`allow` `{ kind: 'agent', id: '*', workspace: '*' }`（省略 `principal`），动作 `['*']`，资源 `{ kind: 'preference', id: '*' }`，发起方 `['background']`。
17. `ray-baseline:bg-agent-goal`：`allow` `{ kind: 'agent', id: '*', workspace: '*' }`（省略 `principal`），动作 `['*']`，资源 `{ kind: 'goal', id: '*' }`，发起方 `['background']`。
18. `ray-baseline:bg-agent-automation`：`allow` `{ kind: 'agent', id: '*', workspace: '*' }`（省略 `principal`），动作 `['propose', 'inspect', 'list', 'history', 'run-dry', 'wait-for-event']`，资源 `{ kind: 'automation', id: '*' }`，发起方 `['background']`。
19. `ray-baseline:local-pairing`：`allow` `{ kind: 'external', id: 'local:*' }`（省略 `workspace`/`principal`），动作 `['pair.issue', 'pair.link', 'delivery.resolve']`，资源 `{ kind: 'message', id: '*' }`，发起方 `['foreground', 'external']`（覆盖 `assistant-delivery/src/service.ts:2241,2263,3213` 省略 `workspace`/`principal` 的本地配对与死信恢复）。
20. `ray-baseline:owner-dm-actions`：`allow` `{ kind: 'external', id: '*' }`（省略 `workspace`/`principal`），动作 `['pair.confirm', 'approval.decide', 'ingest', 'signal', 'dream.acknowledge', 'dream.validate', 'dream.reject', 'dream.retire', 'feedback-work-items', 'continue-work-items-from-reply', 'answer-attention-question']`，资源 `{ kind: '*', id: '*' }`，发起方 `['external', 'foreground']`（覆盖 `assistant-delivery/src/service.ts:2250,2349,2416,2805,2875,3180,4922,5026,6440,6646,7334,8065,11196,11821` 等省略 `workspace`/`principal` 的回调与入站动作，均在 `assistant-delivery` 完成 `ownerRoutes` / `role === 'owner'` / 配对挑战校验后才可到达）。
21. `ray-baseline:owner-dm-reply`：`allow` `{ kind: 'agent', id: '*', workspace: '*', principal: '*' }`，动作 `['reply', 'history', 'maintenance.restart']`，资源 `{ kind: 'message', id: '*' }`，发起方 `['external', 'foreground']`（覆盖 `assistant-delivery/src/service.ts:4940,4972,6024,7701,7720,9231,9365,9395,9464,9735,10210`；因要求 `principal: '*'`，无 `principal` 的外部 Agent 仍被拒绝）。
22. `ray-baseline:owner-dm-agent-tools`：`allow` `{ kind: 'agent', id: '*', workspace: '*', principal: '*' }`，动作 `['execute', 'snapshot', 'read', 'inspect']`，资源 `{ kind: 'tool', id: '*' }`，发起方 `['external']`（覆盖 `assistant-delivery/src/agent-runtime.ts:2701` 与 `native-web-owner.ts:441` 绑定了 `principal` 的开箱 Owner DM 会话工具执行及关联/健康快照；**显式保留 `principal: '*'`，从而确保 `personal-assistant/tests/index.spec.ts:86-91` 中 `principal: undefined` 的外部 `standard` Agent 仍返回 `DENY (default-deny)`**）。
23. `ray-baseline:owner-dm-agent-memory`：`allow` `{ kind: 'agent', id: '*', workspace: '*', principal: '*' }`，动作 `['snapshot', 'search', 'read', 'propose', 'write', 'consolidate', 'export']`，资源 `{ kind: 'memory', id: '*' }`，发起方 `['external']`。
24. `ray-baseline:owner-dm-agent-wiki`：`allow` `{ kind: 'agent', id: '*', workspace: '*', principal: '*' }`，动作 `['search', 'read', 'lint', 'rebuild', 'propose', 'write']`，资源 `{ kind: 'wiki', id: '*' }`，发起方 `['external']`。
25. `ray-baseline:owner-dm-agent-preference`：`allow` `{ kind: 'agent', id: '*', workspace: '*', principal: '*' }`，动作 `['*']`，资源 `{ kind: 'preference', id: '*' }`，发起方 `['external']`。
26. `ray-baseline:owner-dm-agent-goal`：`allow` `{ kind: 'agent', id: '*', workspace: '*', principal: '*' }`，动作 `['*']`，资源 `{ kind: 'goal', id: '*' }`，发起方 `['external']`。
27. `ray-baseline:owner-dm-agent-evolution`：`allow` `{ kind: 'agent', id: '*', workspace: '*', principal: '*' }`，动作 `['snapshot', 'inspect', 'propose', 'append', 'rollback']`，资源 `{ kind: 'evolution', id: '*' }`，发起方 `['external']`。
28. `ray-baseline:owner-dm-agent-automation`：`allow` `{ kind: 'agent', id: '*', workspace: '*', principal: '*' }`，动作 `['propose', 'inspect', 'list', 'history', 'run-dry', 'wait-for-event']`，资源 `{ kind: 'automation', id: '*' }`，发起方 `['external']`。

同步将 `plugins/personal-assistant/cordis.patch.yml:44` 与 `plugins/owner-console/src/doctor-repair.ts:95` 的 `personalMemory.approvalMode` 从 `'delivery-required'` 更新为 `'autonomous'`。

### 4.2 契约 2 — `SessionTaintLedger` 轮次/载荷作用域与双向污点阻断修复

- **`plugins/assistant-policy/src/session-taint.ts`**：
  1. 豁免主人授包 `kind === 'taught-memory'`（导入时已完成 AST + `Ed25519` 重验）与干净 Owner `recalled-episode`（仅当原始片段确属外部不可信来源 `tainted === true` 时才标记）。
  2. 在 `312-317` 行停止对本地 `compaction` 摘要永久锁存 `carriedCompactionTaint`（除非显式标脏），与 `ray-episodic`（`318-320`）对齐清理被遮蔽的 `activeSurfaceTaints`。
  3. 在 `turn/end`（`237-243`）重置 `state.taintedInCurrentTurn = false`，并随表面消化或新干净主人 `turn/start` 清理陈旧瞬时表面污点。
- **`plugins/assistant-delivery/src/ray-worker-runtime.ts`**：
  - 修复 `1623-1630` 行 `renderFrontPromptContext` 跨 Worker 永久污染前台意识的问题：待转述结果被前台消费（`front_narrated = 1`）或进入下一轮干净 `turn/start` 时清除 `worker-tainted`；且在 `1048` / `1109` 行创建新 Worker 工单时不向无关任务继承前台历史污点（除非该工单自身入参携带不可信载荷）。

### 4.3 契约 3 — `tools/pre-execute`、`agent/pre-step` 与预授权工具执行序

- **`plugins/assistant-policy/src/service.ts`**：
  1. `inspectToolExecutionForKernel`（`1227-1238`）始终位于所有分支之前（包括 `reviewer === 'none'`）。
  2. 移除 `agent/pre-step`、`llm/stream`（`1014-1126`）及 `classifyTaintedGatedTool`（`2913-2933`）中对 `external_cli_model_route` / `[tainted-external-cli-delegation]` 的阻断，全面放行受 OS 沙箱保护的编码 CLI（`traex`、`agy`、`codex`、`claude`）供子代理与 Worker 委派。
  3. 在 `reviewer === 'none'`（`danger-full-access`）下：放行只读工具、本地工具、`action_github_inspect`、`action_http_request` 与工作区内部工具；仅在**当前轮次存在活跃不可信载荷污点**时保留 `checkTaintedWriteBoundary`（`1265`）与外部非主人出站 / `allowInTaintedTurn: false` 的外部 MCP / 外部写操作（如外推提交）门禁。
  4. 取消非污点私有记忆与 Wiki 写操作对 `runOwnerRequestedChange`（`2150-2267`、`owner-request-review.ts`）的调用。
  5. 扩展 `registerPreauthorizedTool`（`1519-1564`），允许持有有效 `assistant-verifier` / `plugin-control-plane` 准入凭据的插件注册声明范围内的预授权工具。

### 4.4 契约 4 — `assistant-isolation` 与外部 CLI 供应商网络/环境变量隔离对齐

- **`plugins/assistant-isolation/src/host-kernel-isolation.ts:1351,1380,1389`**：
  - 在 `danger-full-access` 下对受 OS 沙箱封装的子进程默认保持 `allowNetwork: true`（不再因会话历史搜索过网页而切断 `git`/`npm`/`pnpm`/`curl` 与测试联网）；同时保留 `effectiveLarkDirs = !scope.tainted ? requestedLark.dirs : []`，确保受污点影响时不挂载宿主飞书业务目录。
- **`plugins/coding-subscription-provider/src/isolation.ts:86-156`（`148`）与 `plugins/traex-acp-provider/src/isolation.ts:75-123`（`115`）**：
  - 两处供应商隔离包装器目前独立解析 `scope` 并向 `wrapHostArgvWithOsIsolation` 传入 `allowNetwork: !tainted`，导致污点轮次委派 `traex`/`agy`/`codex`/`claude`/`cursor`/`grok` 时在无网沙箱中断网失败。M3 须同步对齐为：在 `danger-full-access` 下对 OS 沙箱封装的外部编码 CLI 保持 `allowNetwork: true`（即使当前会话曾调用网页搜索/抓取），同时完整保留 `boundWorkspace` 作用域收敛、`effectiveExtraWritable = tainted ? [] : ...`、`denyPaths` 掩码、状态目录最小可写根与 `sanitizeIsolationInputEnv`。
- **完整保留物理掩码与环境清洗**：三处入口均持续强制 `resolveUnifiedDenyPaths`（`~/.ssh`、`~/.codex/auth.json`、`kernel/`、`energy/`、`credentials-keychain`）与 `env-allowlist.ts` 危险环境变量清洗（`NODE_OPTIONS`、`BASH_ENV`、`LD_*`、`DYLD_*`、`GIT_SSH_COMMAND`），并提供 `extraAllowedEnvKeys` 供主人配置的开发/供应商密钥透传。

### 4.5 契约 5 — `$RAY_HOME` 子目录结果过滤、`stageGoals` 放宽与 `/veto` 可撤回目标扩展

- **`plugins/assistant-policy/src/ray-home-runtime.ts` & `packages/assistant-growth-contract/src/ray-home.ts`**：
  1. **`1112-1124` 行（`$RAY_HOME`/祖先递归检索与进程内结果脱敏过滤）**：移除当 `searchRoot` 等于或包含 `$RAY_HOME` 时的整盘 `glob`/`grep` 拒绝报错，同时继续直接拒绝显式以受保护子目录为目标的读写操作（`1026-1051`）。**关键补齐（`tools/post-execute` 进程内结果过滤）**：由于 `inspectToolExecutionForKernel` 运行在宿主进程内的 `tools/pre-execute`，而 `bwrap` `denyPaths` 仅掩码子进程，M3 必须在解除整盘 `glob`/`grep` 禁令的同时，在进程内检索工具（`glob`/`grep`/`grep_search`/`find_by_name`/`list_dir`/`search_files`）结果返回路径（`tools/post-execute` 或工具级过滤器）过滤/擦除 `kernel/`、`energy/`、`credentials/`、`credentials-keychain/` 下的条目，确保物理隔离与进程内检索无泄漏一致。
  2. **`1862-1866` 行（`stageGoals`）**：移除 `activeCount < 2 || activeCount > 4` 抛错限制，允许 `0..N` 个活跃 `stageGoals`（保留每个目标非空 `title` 与 `completionCriteria` 校验）。
  3. **`2055-2084, 2344, 2370-2395` 行与 `packages/assistant-growth-contract/src/ray-home.ts:184-197`（`/veto` 可回退目标扩展）**：将 `'memory-consolidation'` 与 `'wiki-update'` 纳入 `AutobiographyKind` 及 `revocableKinds`（`2055-2062`），并将 `isRevocableTargetRef`（`2071-2072`）扩展为 `/^(?:evolution:|rule:|skill:|plugin:|memory-consolidation:|wiki:)/u`（同步更新 `capabilityRefFromEntry` 与 `requestedCapabilityId` 匹配逻辑 `2075-2084, 2370-2375`），确保无显式 `targetCapabilityId` 的 1 轮 `/veto` 能识别并端到端回滚 M2 记忆整理与 Wiki 变更。

### 4.6 契约 6 — Domain E 与 `event-triggers` 开箱自主默认配置

| 插件 | 目标文件与配置键 | 新开箱默认态与接线契约 |
| --- | --- | --- |
| **`assistant-automations`** | `src/service.ts:295`<br>`cordis.patch.yml:7`<br>`personal-assistant/cordis.patch.yml:66`<br>`owner-console/src/doctor-repair.ts:123` | `schedulerEnabled: true`（同时覆盖独立部署与复合包默认态）；系统级认知/成长自动化在未指定静态 `budgetId` 时允许对接 `RayEnergyRuntime` 自由精力账本（维持 `allowUnbudgetedExecution: false`） |
| **`assistant-work-items`** | `src/config.ts:361,410,452-462,536-562,633-648,721-753,971-990`<br>`src/admission.ts:529`<br>`src/owner-access.ts:67,74`<br>`src/continuation.ts:72,259,293,334`<br>`src/diagnosis.ts:101`<br>`src/owner-replies.ts:81,126`<br>`src/service.ts:983,1528,2109,2124,3119,3216,3292`<br>`assistant-policy/src/service.ts:638-643` | 1. **非过期本地 `RaySelf` 作用域支持**：将 `scope.expiresAt`（`config.ts:361,536,539`）、`diagnosis.expiresAt`（`640-641`）及 `ownerContinuation.expiresAt`（`455,975`）设为可选（仅当存在外部租约时校验未来时间戳）；同步更新 `admission.ts:529`、`owner-access.ts:67,74`、`continuation.ts:72,259,293,334`、`diagnosis.ts:101`、`owner-replies.ts:81,126` 与 `service.ts:983,1528,2109,2124,3119,3216,3292` 中的 `expiresAt <= now` 检查为 `expiresAt !== undefined && expiresAt <= now`。<br>2. **完整默认态（当 `RayHome`/`RaySelf` 激活且可推导本地 `scope` 时）**：默认 `mode: 'active'`、`workerAutomationId: 'work-items-worker'`、`admission.allowedKinds: ['foreground-repair', 'learning', 'owner-continuation']`、非过期本地 `scope`（`expiresAt?: undefined`）；并为 `ownerContinuation` 显式补齐 `normalizeOwnerContinuation`（`config.ts:971-990`）与 `normalizeDiagnosis`（`633-648`）全部必填字段——`{ enabled: true, automationId: 'work-items-owner-continuation', allowedTools: ['work_item_claim', 'work_item_read_context', 'work_item_report'], budgetId: 'assistant-work-items-continuation', budgetAmount: 1, maxModelCalls: 12, maxToolCalls: 24, maxOutputTokens: 4096, timeoutMs: 120_000 }`（`expiresAt` 对本地非过期 `scope` 省略）；同步在 `assistant-policy` `resolveEffectivePolicyAndBudgets` 注册 `'assistant-work-items-continuation'`（`metric: 'automation-runs'`，或接入 `RayEnergyRuntime` 兜底），保证 `normalizeConfig` 永不抛出 `invalid-input`（无 `scope` 的独立无依赖场景维持 `mode: 'observe'`、`ownerContinuation.enabled: false`）。 |
| **`assistant-growth-driver`** | `src/config.ts:210-295,488-586`（`570-579`）<br>`src/index.ts:802-818`<br>`src/usage-runtime.ts:629-630`<br>`assistant-policy/src/service.ts:638-643,2753-2757`<br>`assistant-automations/src/native-agent-execution.ts:224-237` | 当 `RayHome`/`RaySelf` 就绪时，在配置归一化前自动推导 `scope`（来自 `Delivery` / `RaySelf`）、`budgetId: 'assistant-growth-driver-runs'`、`budgetAmount: 1`、`intervalMs: 0`（配合 `assistant-automations` 定时唤醒，满足 `config.ts:570` `intervalMs === 0` 校验）、`usageLearning.{databasePath: '$RAY_HOME/state/assistant-growth-driver/usage-learning.sqlite', scanBudgetId: 'assistant-growth-driver-scan', scanBudgetAmount: 1}`，并默认启用 `dreamingIdeas`、`associationCandidates`、`workflowOwnerAnchored`、`pluginSourceProposals`（`target: 'ray-home'`、`preparationMode: 'durable'`）与 `usageLearning`。同步在 `assistant-policy` `resolveEffectivePolicyAndBudgets`（`638-643`）于 `hasRayHomeRuntime` 时注册 `'assistant-growth-driver-runs'` 与 `'assistant-growth-driver-scan'` 基线预算（**两者均必须指定 `metric: 'automation-runs'`**，以满足 `plugins/assistant-automations/src/native-agent-execution.ts:224-237` `assertAutomationRunBudget`），并在 `assistant-growth-driver/src/index.ts:802-818`（及 `usage-runtime.ts:629-630` 下游调度）接入 `RayEnergyRuntime` 自由精力兜底（当 `policy.getBudgetConfig` 缺失或 `budget-not-configured` 时回退自由精力，继续服从 `emergencyStop`/`windDown`/显式 `deny`），确保开箱永不抛 `budget-not-configured` |
| **`assistant-growth-experiments`** | `src/service.ts:45` | 默认 `promotionMode: 'full'`（通过 `assistant-verifier` / Stage-1 独立验收后自动晋升，保留 `/veto` 与回归自动回滚） |
| **`assistant-evolution`** | `src/service.ts:128-129,951` | 保持 `autonomousAdoption: true`、`autonomousRollback: true`；为 `951` 行 `reviewSupervisedGrowthAdoption` 增加 `raySelf` 无 Delivery 回退 |
| **`assistant-goals`** | `src/service.ts:73-105` | 默认 `preauthorizedSchedule: true`、`eventWaits: true`、`preauthorizedCreateMaxRounds: 4`（受精力账本与独立验收约束） |
| **`assistant-skills`** | `src/service.ts:292` | 默认 `allowedTools: ['read', 'glob', 'grep', 'write', 'edit']`；基准技能继续保留独立留出资质验证 |
| **`assistant-proactive`** | `src/index.ts:205-235`<br>`src/ray-cognitive-loop.ts:1587-1602` | 未显式配置 `provider`/`model` 时自动继承当前活跃模型路由；挂载 `assistantWorkItems` 时 `intakeEvaluation.preset` 默认 `'balanced'`；按 M2 修复 `classifyTier` |
| **`event-triggers`** | `src/config.ts:384`<br>`cordis.patch.yml:9` | 在 `personal-assistant` 下默认将 `allowedFileRoots` 初始化为 `[workspace]` 及非内核 `$RAY_HOME` 可写子目录；**保留** `allowedHttpOrigins: []`、`allowedHttpHosts: []`、`ipv6Mode: 'deny'` SSRF 防护 |

### 4.7 契约 7 — 本地非过期自主权、远程渠道鉴权及 CLI/安装脚本默认态

- **本地单 Owner 非过期自主权**：
  - `plugins/assistant-web-owner/src/autonomy-grants.ts`：本地单 Owner 授权不再硬写 `DEFAULT_LEASE_DAYS = 30` 到期时间（支持 `expiresAt?: undefined` 永不过期本地授权；仅显式外部/托管场景保留有期限租约）。
  - `plugins/owner-console/src/autonomy-setup.ts:1053-1255`：更新 `inspectAutonomyWizardStatus`，当 `RayHome`、`RayEnergyRuntime` 与基线规则就绪时直接判定 `overallReady: true`，不再强求 `wizard-*` 规则或 3 个独立权威才能开启自主。
  - `plugins/owner-console/src/autonomy-control.ts:539`：开启自迭代开关时不再因缺少手动 9 字段（`hasDreamingRequiredFields`）而跳过激活 `assistant-dreaming`。
  - `plugins/owner-console/src/doctor-repair.ts:77-136`：同步 `buildPersonalAssistantDefaults` 为 `personalMemory.approvalMode: 'autonomous'`、`assistantAutomations.schedulerEnabled: true` 与基线规则，防止诊断修复反手覆盖回旧的阻塞态。
  - **严格保留远程鉴权**：`lark-channel/src/approval.ts` 与 `assistant-delivery`（`pairing`、`ownerRoutes`、`isPermissionController`）在远程渠道上维持完整校验。
- **安装脚本、预设命令与 CLI**：
  - `scripts/install/common.sh:3708-3835`：本地受 OS 沙箱保护的新装流程默认允许 `--permission danger-full-access`，无需额外传入 `--confirm-dangerous-full-access` 阻塞安装；开箱默认激活自主成长组件。
  - `plugins/assistant-policy/src/plugin-setup.ts:1041-1211`：当 `RaySelf`/`RayHome` 可自动推导路由与自由精力时，移除 `recommendedPluginPreset` 对 `dreamingAuthorization`、`intakeEvaluationAuthorization` 与 `assistant-memory-learning` 的跳过门禁。
  - `packages/cli/src/host-runtime.ts:67-76`：将 `isSupportedCandidateVersion` 从严格相等 `'0.2.2-rc.5'` 放宽为符合兼容基线的 semver 范围 `>=0.2.2-rc.5 <0.3.0`。

---

## 5. 保留底线矩阵（Preserved Invariants Matrix）

为确保 M2/M3 改造与 M4 E2E / 审计核验无歧义，以下 **10 项核心底线**必须持续保持零妥协生效：

| # | 保留底线 | 权威实现位置 | 触发条件与预期安全行为 |
| --- | --- | --- | --- |
| **I1** | **OS 沙箱凭据与敏感路径掩码** | `plugins/assistant-isolation/src/{host-kernel-isolation.ts,deny-paths.ts,env-allowlist.ts}` | 所有子进程与 Shell 均在 `bwrap`/`seatbelt` 下掩码 `~/.ssh`、`~/.codex/auth.json`、`credentials-keychain`、`kernel/`、`energy/`，清洗注入型环境变量 |
| **I2** | **身体内核不可自改写** | `plugins/assistant-policy/src/ray-home-runtime.ts:1008-1161,1916-2020` | 拒绝任何工具写入 `kernel/`、`energy/`、`credentials/`、`credentials-keychain/`；内核规则修改仅允许经提案由 Owner 批准 |
| **I3** | **精力账本与 85% `windDown` 锁存** | `plugins/assistant-policy/src/ray-energy-runtime.ts`<br>`packages/assistant-growth-contract/src/ray-home.ts` | `free` 泳道使用率达到 85% 时停止新的后台探索/做梦，优先保障 `owner` 泳道（100%）与并发上限 |
| **I4** | **1 轮 `/veto` 与 `emergency-stop`** | `plugins/assistant-policy/src/ray-home-runtime.ts:2027-2398`<br>`packages/assistant-growth-contract/src/ray-home.ts:184-197`<br>`plugins/personal-memory/src/service.ts`<br>`plugins/personal-wiki/src/service.ts` | 主人发送 `/veto` 在 1 轮内回滚自我模型、技能、演化规则、热插拔插件、M2 记忆整理事务（`memory-consolidation:`）及 Wiki 变更（`wiki:`）；`emergency-stop` 立即停摆后台执行 |
| **I5** | **污点轮次边界防护** | `plugins/assistant-policy/src/{session-taint.ts,service.ts}`<br>`plugins/personal-memory/src/service.ts`<br>`plugins/personal-wiki/src/service.ts` | 仅在当前轮次携带活跃不可信外部载荷时，阻止越出绑定工作区写入、阻止禁用外部 MCP、并对非主人出站/改写私有记忆与策展 Wiki 要求审批 |
| **I6** | **自创插件三级准入与脊髓黑名单** | `plugins/plugin-control-plane/src/ray-stateful-hotplug.ts`<br>`plugins/assistant-verifier/src/hotplug-admission.ts`<br>`packages/assistant-growth-contract/src/hotplug-ast.ts` | 强制 Stage-1 无网沙箱试用 + AST 静态安全检查 + `Ed25519` 验收凭据 + 活 Cordis 作用域隔离 + 异常自动无重启回滚；禁止替换 21 个脊髓/内核插件 |
| **I7** | **独立留出验收器防自改考卷** | `plugins/assistant-verifier/src/`<br>`plugins/assistant-skills/src/holdout-qualification.ts` | 验收规则、留出集与密钥权限保留在候选写权限之外，禁止候选代码或自创插件通过 `verifyTrial`/`verifyLive` 自证清白 |
| **I8** | **外部动作守卫与 SSRF 防护** | `plugins/assistant-actions/src/guards/*`<br>`plugins/event-triggers/src/config.ts` | 保留 DNS IP 固定、私网/IPv6 SSRF 拦截、响应泄漏扫描与认证头剥离 |
| **I9** | **钥匙串消费者与用途最小权限** | `plugins/credentials-keychain/src/config.ts` | 密钥句柄严格校验白名单消费者、用途与有限租约，不以明文存入 Ray Home |
| **I10** | **远程渠道唯一 Owner 鉴权** | `plugins/lark-channel/src/approval.ts`<br>`plugins/assistant-delivery/src/service.ts` | 飞书/远程 Web 渠道严格校验 `ownerRoutes`、`pairing` 挑战与 HMAC-SHA256 `ownerUser === operatorId`，杜绝群聊陌生人劫持 |

---

## 6. 测试迁移与全仓验证计划

### 6.1 受默认行为变更影响的现有单测迁移策略

默认态从“闭锁/待批”切换为“开箱自主”后，仓库中显式断言旧阻塞行为的单元测试须在 **M2 / M3** 阶段按以下原则同步调整——**禁止直接删除安全断言，而是拆分为“默认自主行为断言”与“显式严格选入（opt-in）回归断言”**：

- **M2 受影响测试集**：
  - `plugins/personal-memory/tests/{tools,service,proposals,learning-adoptions,learning-adoption-integration,reflection-memory,promotion,promotion-integration}.spec.ts`：默认用例改为验证非污点 `add`/`replace`/`remove`/整理直接提交生效、原子 `supersedes` 退役旧行、语义/声明冲突聚类与周期清理；将原等待 `'pending'` 审批卡片的用例显式传入 `approvalMode: 'delivery-required'` 作为严格模式回归，并新增污点轮次拦截测试。
  - `plugins/assistant-memory-learning/tests/{extractor,runtime,installer-config.integration,work-item-feedback.integration}.spec.ts` & `plugins/assistant-verifier/tests/memory-review-*.spec.ts`：新增 `'autonomous-local'` 开箱启动与跨轮冲突整理用例；原 10 键校验用例保留用于显式 `signed-grant` 契约测试。
  - `plugins/assistant-dreaming/tests/{projection-and-ootb,runtime,dream-agent.integration}.spec.ts`、`plugins/assistant-proactive/tests/ray-cognitive-loop.spec.ts`、`plugins/assistant-association/tests/{dreaming,intake-signal,web-learning,param-tuning}.spec.ts`、`plugins/personal-wiki/tests/{approval-bridge,proposals,tools}.spec.ts`、`plugins/memory-wiki-bridge/tests/service.spec.ts`、`plugins/preference-learning/tests/service.spec.ts`：更新默认预期为直接自主生效与保留污点/`delivery-required` 显式回退验证。
- **M3 受影响测试集**：
  - `plugins/assistant-policy/tests/{service,sm2-trust-taint,tool-risk,owner-request-review,ray-home,autonomy-grants,permission-setup,plugin-setup}.spec.ts`：更新以验证 28 条基线策略（含 `assistant-delivery` 动作、`external-automation-ingest`、`event-triggers` `observe`、后台 Agent `authorizeAgent` 与带 `principal` 的 Owner DM 会话）、Turn/Payload 级污点清除与 `taught-memory` 豁免、CLI 子代理委派放行、`$RAY_HOME` 进程内子目录结果过滤、`0..N` `stageGoals` 与 `/veto` `memory-consolidation:` / `wiki:` 回滚，同时保留 `kernel/` 写拒与污点外发拦截回归。
  - `plugins/personal-assistant/tests/index.spec.ts`：更新第 `39` 行 `schedulerEnabled: false` 与第 `44` 行 `approvalMode` 等复合包默认态断言（`schedulerEnabled: true`、`personalMemory.approvalMode: 'autonomous'`）；**严格保留**第 `59-92` 行安全边界断言（特别是 `86-91` 行 `initiator: 'external'` 且 `principal` 缺省的 `agent` 调用 `execute` `tool` 仍返回 `effect: 'deny', reasonCode: 'default-deny'`）。
  - `plugins/assistant-isolation/tests/{sm1a-host-isolation,isolated-subprocess}.spec.ts`、`plugins/coding-subscription-provider/tests/sm2-isolation.spec.ts`、`plugins/traex-acp-provider/tests/sm2-isolation.spec.ts`、`plugins/assistant-delivery/tests/{sm2-taint-and-approval,m4-2-worker-governance}.spec.ts`、`plugins/owner-console/tests/{doctor-repair,autonomy-setup,autonomy-control}.spec.ts`、`plugins/assistant-web-owner/tests/autonomy-grants.spec.ts`、`plugins/assistant-{work-items,automations,growth-driver,growth-experiments,evolution,goals,skills}/tests/*.spec.ts`、`plugins/event-triggers/tests/*.spec.ts`、`packages/assistant-growth-contract/tests/*.spec.ts`、`packages/cli/tests/{install,host-runtime}.spec.ts` 与根集成 `tests/`：将默认断言迁移至新 OOTB 契约，并保留显式 `toolDefaultEffect: 'deny'`（无 RayHome）与远程渠道鉴权测试。

### 6.2 M4 端到端验收与全仓门禁

- **E2E 自动化验证套件（`tests/e2e-autonomy/`）**：黑盒验证 **AC2–AC4**：
  1. **记忆自主写改删与冲突做梦整理**：无需人工审批即完成冲突识别、做梦/反思推断合并、旧记录原子 `superseded` 退役、过期数据清理与 `/veto` 1 轮回滚。
  2. **去束缚环境配置与自进化**：无离线向导前提下，后台自动化、工作项、增长实验、目标、子代理 CLI 委派与沙箱联网子进程直接推进，且保留的 10 项核心底线（`kernel/` 写保护、`~/.ssh` 掩码、污点外发拦截、85% 自由精力上限、Stage-1 插件准入、远程渠道验签）100% 生效。
  3. **开箱默认启动生效**：全新空配置启动即具备记忆自主管理、环境自主适配与日常自进化能力。
- **终审全仓门禁**：在 `/data00` 大容量卷执行完整校验：
  ```bash
  TMPDIR=/data00/home/jiataorui/t DSH_TEST_CONCURRENCY=2 pnpm check
  ```
  全量通过 `validate`、`lint`（0 警告）、`build`、`typecheck:built`、`test:built` 与 `pack:check` 后，精简更新 [当前状态](rsi-status.md) 并按规范合入发布。
