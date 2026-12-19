# Ray（文鳐）飞书体验与性能全面重构设计方案

> 状态：已通过 Q1–Q9 设计树全量对齐；按 **切片 1 → 切片 2 → 切片 3 → 切片 4** 逐片验收并提交至 `dev`。
> 基线：DSH `0.3.0-rc.2` / Cordis `4.2.0` / `@dsh-ray/*` `0.3.21`。

---

## 1. 背景与五项关键诊断修正

初版只读诊断定位了飞书对话“不自然、慢、不能连续插话、长任务卡死/死信、主动性哑火、ACP 易错”的核心表象。经逐项回溯代码、本机 `state.sqlite`、`g1`/`g2` 会话日志、`~/.ray/life-stream/turns.jsonl` 与 `agy` CLI 能力，对初版方案做出以下 **5 项关键修正**：

1. **改造顺序修正（最核心）**：初版将前台 `steer()` 放第一期、将“前台/Worker 分工”推迟到第三期。若前台仍内联跑 40 步重活，用 `steer()` 把不相关新消息硬塞进长轮次只会串台污染上下文。正确顺序是**把“快前台 + 硬预算强制派给持久 Worker”作为第一优先级底座**，让前台保持 2–5 秒快车道，`steer()` 只负责同主题忙时追发与指定 Worker 纠偏。
2. **禁止盲目转发中间 `assistant/message` 文本**：`g1` 第 10 轮及 `turns.jsonl` 显示模型在工具循环中的中间 `text` 混杂大量英文内部调试独白（如 `"Node also can't open it — errcode 14..."`）。`agent-runtime.ts` 原先特意过滤该事件。正确方案是**快前台派单后立刻人话收尾 + 后台 Worker 通过结构化进度摘要更新单张飞书卡片 + 仅对最终面向用户的长文本做流式更新**。
3. **单一任务台账收敛（拒绝双轨冲突）**：`assistant-delivery` 中的 `ray_tickets`（`RayWorkerTicketRuntime`）已作为 Ray 持久 Worker 台账并单向投影给 `assistant-work-items` / `assistant-goals`。不得同时开启 `assistant-work-items` 的 `active` 调度模式（会造出第二套由 automation 轮询 + 额外 LLM intake 评估驱动的竞争调度器）。统一收敛到 `ray_tickets`，`work-items` 保持只读投影。
4. **“换 HTTP 路由即变快”的误读修正**：本机 `g1` 会话在 `state.sqlite` 中本来就走 HTTP（`bytedace-llmbox`）而非 `agy`，仍出现单句 `hi` 耗时 17–20 秒、8 条飞书消息中 4 条（50%）`dead_letter`（含 `PI_AI_ERROR: unexpected EOF`、`agent-task-timeout`、`attempts-exhausted`）。真正拖慢前台的是**重模型 + `reasoningEffort: high` + ~130KB 全量工具/技能提示 + 长任务内联**。
5. **`agy` 原生能力补全**：Hermes 核心未内置 Antigravity provider（其内置 Google OAuth 走 Gemini AI Ultra 独立额度池），顺滑体验来自社区插件 `antigravity-agy` 的**常驻预热进程 + 无内置工具自定义 agent + 本地只登记不执行 MCP 工具清单**；同时 `agy 1.6.1` 已原生提供 `agy acp`（支持 `--agent`、`session/load`、`resume`、`close`、`mcpCapabilities.http`、`_meta.antigravity.systemPrompt.append`、`turnUsage`）以及 `agy server` / `stream-json`。留在现有 `agy-agent` 路由内一步升级为常驻预热 ACP + 增量续话 + MCP 原生工具，即可彻底消除每步 ~3s 冷启动、180 KiB 截断墙与 JSON 信封协议错误，且不读取任何 OAuth token 文件。

---

## 2. 已敲定设计树（Q1–Q9）

| 节点 | 决策 | 核心约束 |
|---|---|---|
| **Q1 核心架构** | **轻量快前台 + 硬预算自动派单** | 前台只保留记忆召回、轻量只读查询、工单调度与用户交互工具；2–3 步 / ~15s 内能答完的直接秒回，写操作/命令/多步任务由代码层强制派给持久 Worker 并立刻人话确认。 |
| **Q2 模型分工** | **前后台双档解耦 + `/model` 分别覆盖** | 前台默认快 HTTP 模型 + `low` 推理；后台 Worker 默认强模型（如 `agy` 或强 HTTP）+ `high` 推理；派单瞬间冻结在工单上，恢复与续跑绝不静默切换；支持 `/model front` 与 `/model worker`。 |
| **Q3 `agy` 接入** | **留在 `agy-agent` 路由内一步到位升级** | 常驻预热 `agy acp` 进程池 + `session/load` 增量续话 + `systemPrompt.append` + 自定义无内置工具 `--agent` + 本地只登记不执行 MCP-over-HTTP 工具清单（原生 function calling + 流式输出 + 零 JSON 信封报错）；登录仍由 Owner `agy login`，绝不读/拷 token 文件。 |
| **Q4 连发与优先级** | **拟人默认全开** | 空闲连发 0.6s 静默窗合并（上限 2s，保留消息边界）；前台忙时走 `steer()` 吸收成一轮回复（带竞态兜底与污染隔离）；后台超并发上限时按优先级（紧急 > 主人普通 > 自主自由精力）入队并告知排位，紧急任务可暂停让位低优先级自主 Worker，绝不取消主人其他进行中任务。 |
| **Q5 飞书交互** | **聊天拟人化 + 后台单卡追踪 + 里程碑人话回报** | 短问答（~4s 内）不弹“正在处理”卡片，保留即时 `Get` 表情并直接自然回复（长回复流式原地更新，带限流退避）；后台 Worker 前台先发一句人话确认 + 挂一张原地更新工单进度卡（每 3 分钟或里程碑刷新）；阻塞、需决策或完成/失败时主动人话汇报。 |
| **Q6 有始有终** | **单一 `ray_tickets` 台账 + 超时转交 + 独立完成裁判** | 统一收敛到 `ray_tickets`（`work-items` 保持只读投影）；补 `/tasks` 台账与 `ticket_cancel`；超时不再进死信而是转交续跑工单；重启恢复在途工单主动通知主人；Worker 收尾走独立验证器判定 `done / continue / blocked`（带轮次与预算上限）。 |
| **Q7 主动性边界** | **克制但靠谱的伙伴型** | 白天 8–22 点每 60 分钟心跳巡检在途/阻塞任务与故障，无事 `[SILENT]` 严格静默；修正想法池评分过滤琐碎想法并持久化日反思，空闲高价值时自然先开口（每日上限 + 反馈自适应 + 1 轮 `/veto`）；后台连续故障（如 `circuit-open`）周期汇总报一次。 |
| **Q8 无限会话** | **前台极简常驻记忆 + 后台 Worker 独立预压缩** | 前台保留 Ray 无损情景记忆，移除 43KB 全量技能目录与重工具 Schema，改用精简核心工作记忆块（人格/偏好/在途工单表 + 最近 N 轮 + 按需 `episode_recall`）并提前异步预备无感换代；长 Worker 引入后台预准备压缩防溢出。 |
| **Q9 落地顺序** | **设计文档 → 切片 1 → 切片 2 → 切片 3 → 切片 4** | 每片独立完成测试、全仓 `pnpm check` 与能力粒度提交至 `dev`，再进下一片。 |

---

## 3. 目标架构

```mermaid
flowchart TD
  subgraph Channels["渠道层（Lark / Web / Desktop）"]
    L["lark-channel：即时表情、短问答延迟弹卡、长回复流式原地更新、单工单进度卡"]
  end

  L --> IN["Delivery Inbox（持久化落盘 + 即时 kickTick）"]
  IN --> CO["入站协调：空闲 0.6s/2s 合并（保留边界） / 命令抢占"]
  CO --> FR{"前台当前状态"}
  FR -->|"空闲"| FT["快前台轮次：快 HTTP 模型、low 推理、轻量工具白名单、硬步数/时长预算"]
  FR -->|"忙（未受污 Owner 文本）"| ST["agent.steer()：下一步边界吸收，竞态回落 followup"]
  ST --> FT

  FT -->|"短问答 / 轻查询"| OUT["Outbox：自然回复 / 长回复流式收口"]
  FT -->|"写操作 / 重执行 / 超预算"| TK["ticket_dispatch（代码强制）：ray_tickets 唯一执行台账 + 优先级队列"]
  FT -->|"追问 / 纠偏 / 取消"| WF["ticket_followup / ticket_cancel（精准路由单工单）"]

  TK --> W1["持久 Worker 1（强模型冻结、全量工具与技能、独立会话）"]
  TK --> W2["持久 Worker N（受并发与精力配额约束；紧急可让位 free 自主任务）"]
  W1 -->|"启动 / 里程碑 / 每 3 分钟心跳"| PR["Worker 进度桥：origin=worker 单卡原地更新"]
  W2 -->|"完成 / 交回 / 失败 / 重启恢复"| AN["自然人话回报 + 前台唤醒转述"]
  PR --> OUT
  AN --> FR

  JD["独立完成裁判（切片 3）：done / continue / blocked"] --> W1
  HB["60m 心跳 & 想法池 & 故障汇总（切片 3）：无事 SILENT"] --> FR
  MEM["情景记忆 & 异步预备换代 & Worker 预压缩（切片 4）"] -.-> FT
  MEM -.-> W1

  subgraph Kernel["Body Kernel（Owner 专属，Ray 不可自改）"]
    POL["assistant-policy：外部副作用授权、/veto、污染隔离"]
    EN["精力与并发配额、钥匙串凭据边界"]
  end
  FT -.-> POL
  W1 -.-> POL
  TK -.-> EN

  subgraph Model["模型供应层（可替换、按工单冻结）"]
    HTTP["HTTP 快模型路由（前台默认）"]
    AGY["agy-agent 持久 ACP 池 + 增量续话 + MCP 原生工具（切片 2）"]
  end
  FT -.-> HTTP
  W1 -.-> AGY
```

---

## 4. 四切片边界与验收标准

| 切片 | 目标能力 | 主要涉及插件 | 核心验收标准 |
|---|---|---|---|
| **切片 1** | **快前台 + 强派单 + 飞书拟人体验** | `assistant-delivery`、`lark-channel`、`personal-memory` | 前后台双档模型与 `/model front\|worker`；前台工具裁剪（不含 `bash`/`write`/`edit`）与硬预算自动派单；前台跳过 43KB 技能全量目录；`ray_tickets` 幂等迁移、优先级队列、自主让位、`ticket_cancel`、`/tasks`、3 分钟进度心跳；入站 0.6s/2s 合并、即时 `kickTick`、忙时 `steer()`；飞书短问答延迟弹卡、Worker 单卡进度、长回复流式更新；全仓 `pnpm check` 全绿。 |
| **切片 2** | **`agy-agent` 原生级重构** | `traex-acp-provider`、`assistant-delivery`（retry 衔接） | `agy 1.6.1` 实测探针验证 `--agent` / `session/load` / `mcpCapabilities.http` / 会话级沙箱；常驻预热进程池 + 增量续话 + `systemPrompt.append` + 只登记不执行本地 MCP 工具清单；消除每步 ~3s 冷启动与 JSON 信封协议错误；恢复工具轮流式输出；Cordis dispose 零进程泄漏。 |
| **切片 3** | **有始有终 + 主动性闭环** | `assistant-delivery`、`assistant-verifier`、`assistant-heartbeat`、`assistant-proactive`、`assistant-health` | 前台超时转为续跑工单告别 30 分钟死信；重启恢复主动告知主人；独立完成裁判（`done/continue/blocked`，规则独立于候选写权限）；60m 白天心跳与 `[SILENT]` 协议；想法池评分修正与日反思持久化；后台故障（`circuit-open` / `dreaming`）周期汇总上报与本机 profile 校准。 |
| **切片 4** | **无限会话预备换代 + Worker 预压缩** | `personal-memory`、`assistant-delivery` | 前台精简核心工作记忆块（人格/偏好/在途工单表 + 最近 N 轮 + 按需 `episode_recall`）+ 异步预备无感换代；长 Worker 后台预准备压缩（`prepared_compaction`）避免大压缩卡顿与溢出。 |

---

## 5. 全阶段不可违背的红线

- **Body Kernel 只读**：精力/并发上限、凭据边界、外部副作用授权、独立验收规则与回滚机制仅 Owner 可修改，Ray 只能提案。
- **信任与污染隔离**：入站合并与忙时 `steer()` 仅适用于已认证且未受污染的 Owner 纯文本消息；非 Owner、外部受污染或带附件/命令输入严格保持隔离，`/stop` 与 `/veto` 维持最高抢占。
- **零凭据越界**：`agy-agent` 始终通过官方 `agy` CLI 自身登录态运行，绝不读取、复制或外传 OAuth token 文件。
- **Cordis 生命周期洁净**：所有新增定时器、进程池、监听器和句柄必须归属 Cordis effect/disposer 并支持 `.unref?.()`，dispose 后零泄漏。
- **脊柱插件交付纪律**：`assistant-delivery` 属脊柱插件，所有改动走正常版本与全仓 `pnpm check` 门禁，按能力粒度提交至 `dev`。
