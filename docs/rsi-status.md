# RSI 当前状态

更新：2026-12-21（在 `0.3.21` 基线上于 `dev` 完成 Ray 飞书体验与性能全面重构 4 个切片：切片 1 快前台/双档模型/优先级工单队列/入站合并与忙时 `steer()`/飞书拟人流式交互；切片 2 `agy-agent` 常驻预热 ACP 池/无内置工具 `dsh-relay`/本地只登记不执行 MCP 工具清单与增量续话；切片 3 前台超时转交续跑工单/重启恢复主动告知/独立完成裁判 `done|continue|blocked`/白天 60m `[SILENT]` 心跳/想法池过滤与日反思持久化/周期后台故障汇总；切片 4 前台精简核心工作记忆块/提前异步预备无感换代/长 Worker Hermes 风格后台预准备压缩 `prepared_compaction`）。设计方案见[Ray 体验重构设计](ray-experience-overhaul-design.md)，完整合同见[验收合同](rsi-acceptance.md)，架构设计见[架构说明](architecture.md) 与 [Ray 自主成长设计](ray-autonomous-self.md)，工具链与 Host 范围见[兼容说明](compatibility.md)。原始日志留存 ignored `docs/evidence/` 或 CI artifacts，变更历史查 Git。

## 目标

让独立于本仓库的个人生命体助手 **Ray（文鳐 / 小鳐）** 在飞书、Web 与桌面端共享同一条永续单活生命流：**以生存与持续成长为核心驱动力，以主人信任与内核精力配额为生命线，在开箱即用的自主决策模式下与唯一 Owner 协作并推进长任务**；以不可绕过的 OS 沙箱身体内核、Body Kernel 不可自改写、Ed25519 热插拔准入与 1 轮 `/veto` 守住安全与独立验收边界，在 `~/.ray` 中自主演化记忆、技能与插件，并在发版后通过真实日常使用持续验证长期收益。

## 能力边界

- **发布、包身份与 Host 基线**：[release-manifest.json](../release-manifest.json) 40 个 `@dsh-ray/*` 包（36 个插件 + 4 个共享库）已发版基线 `0.3.20`、拟发版 `0.3.21`；Host 基线锁定 `pinnedHostVersion: 0.3.0-rc.2`、`verifiedHostRange: >=0.3.0-rc.2 <0.4.0`，Node `>=24.22.3`（`.node-version` `24.22.3`）、`pnpm@11.7.0`，Cordis/Loader/Include/Group/Schemastery 锁定 `4.2.0`/`1.2.0`/`1.2.0`/`1.2.0`/`3.20.0`。
- **DSH `0.3.0-rc.2` & Cordis `4.2.0` 全仓适配（`0.3.16` 基线）**：
  - 工具与会话拆分：全部插件/共享库运行于 `@deepseek-ai/dsh-tool-registry-native` / `@deepseek-ai/dsh-tool-registry-ptc`（`setRoot` / `getAll` / `include` / `ToolStep.capture`）、`@deepseek-ai/dsh-session-store` / `@deepseek-ai/dsh-session-data` / `@deepseek-ai/dsh-session-data-persisted` 与 `SessionProjectionRegistry` 依赖图，保留零工具/allowlist 策略根对 `tools/pre-execute` 与 `tools.guard` 的拦截语义及 PTC 下注册工具可见性。
  - Cordis `4.2.0` & Include `1.2.0`：适配 `symbols.root`、`symbols.resolveIntercept`/`mergeIntercept`（含 `ray-stateful-hotplug` `ScopedHotplugContext` 安全拦截解析）、`parseEntryYaml`/`stringifyEntryYaml`（兼容旧 `0.2` Host `js-yaml` 回退）、`SystemPrompt` `AssembledSection.order` 序列化约束、`dsh-compaction-basic` 0.3 摘要提示词契约，以及 E2E/重启监督器对 `0.3.x` Host 版本校验。
- **外部 ACP 隔离登录、启动告警容错与目录诊断（`0.3.17`）**：`traex-acp-provider` 的 `AcpJsonRpcGuard` 容忍 `session/new` 响应前同 `sessionId` 的合法 `session/update` 通知并静默丢弃启动告警分片（保持请求前、冲突/不匹配 `sessionId` 与终态后 fail-closed），将无凭据目录刷新 `outcome=...` 诊断路由至 `onCatalogDiagnostic`；在 Linux `bwrap` 隔离下继续无条件剥离宿主 `DBUS_SESSION_BUS_ADDRESS`/`XDG_RUNTIME_DIR` 并掩蔽 `/run/user/<uid>/{bus,systemd}`，仅当 `backend === 'agy'` 且常规文件 `~/.gemini/antigravity-cli/antigravity-oauth-token-unified` 与 `~/.gemini/antigravity-unified-session` 同时存在、而 `antigravity-oauth-token-unified-session` 缺失时注入不可达的 `DBUS_SESSION_BUS_ADDRESS=unix:path=/proc/nonexistent`，保留统一文件令牌登录路径。
- **自动字节预算上下文治理、防步间失忆与按需工具输出回读（`0.3.18` → `0.3.19`）**：`personal-memory` 协调 DSH 0.3 隔离 preset 内的 `compaction` / `toolResultPruner`（`agentPresets.serviceFor` + `agent-preset/selected`），在 `agent/pre-step` 按 `TIGHT` 工具 Schema、技能目录与 PTC 无损压缩精确预算动态裁剪（步中先折叠首步自动召回，单次渐进收紧历史工具输出并保护挂在合成消息前的未读尾部工具批，按 `retainRecentSteps` 保护多步工作记忆与最新 `runtime-context`/`skill-catalog` 屏障），在 `agent/request-error` 执行分级多轮无 LLM 溢出恢复；检查点过滤元回查工具并携带目标摘要（最多 16 项），`episode_recall({ event_seq })` 支持透明解包递归链路并将单页上限提升至 `8192`（返回 `returnedChars`/`maxCharsLimit`/`clamped` 且在工具前 80 字符标明上限）；`traex-acp-provider` 去重旧 `time-context`/`ray-episodic/recall` 快照并保留超紧工具 Schema 兜底；过滤 `episodes.sqlite` 历史合成行并移除 `/compact` 手动提示。
- **连续生命流、快前台/持久 Worker 协作、原生 `agy-agent` 与无限上下文（4 切片重构）**：
  - **快前台与拟人交互（切片 1）**：前后台双档模型解耦与 `/model front|worker` 覆盖；前台裁剪写/命令工具与 43KB 技能全量目录并设硬步数/时长预算强制派单；`ray_tickets` 单一执行台账、优先级队列、紧急让位自由精力 Worker、`ticket_cancel`、`/tasks` 与 3 分钟进度心跳；入站 0.6s/2s 合并、即时 `kickTick`、忙时 `steer()`；飞书短问答延迟弹卡、Worker 单卡原地更新与长回复限流流式更新。
  - **原生常驻 `agy-agent`（切片 2）**：常驻预热 `agy acp --sandbox --agent dsh-relay` 进程池、`session/load` 增量续话、`_meta.antigravity.systemPrompt.append`、只登记不执行本地 `127.0.0.1` MCP-over-HTTP（Held-HTTP 续跑）与原生流式工具调用，零读取/复制 OAuth token 文件。
  - **有始有终与克制主动性（切片 3）**：前台超时转为续跑工单告别 30 分钟死信；重启恢复在途工单主动告知主人；Body Kernel 独立完成裁判（`assistant-verifier`，`done/continue/blocked` 带轮次上限）；白天 8–22 点 60 分钟心跳与 `[SILENT]` 静默协议；想法池琐碎/重复/否决过滤与持久化反思游标；`assistant-health` + `assistant-delivery` 周期冷却去重后台故障汇总。
  - **无限会话与 Worker 预压缩（切片 4）**：前台精简核心工作记忆块（紧预算记忆快照 + 活跃工单表 + `episode_recall` 提示）与 `sessionContinuity` 后台提前异步预备无感换代；`personal-memory` 长 Worker 后台预准备压缩（`WorkerPreparedCompactionManager`：预备带异步生成、不改动活表面、工具对边界安全、O(1) 拼接与在途等待、污点传播及 `worker-free` 隔离）。
  - 保持 Body Kernel 不可自改写、Ed25519 热插拔门禁与 1 轮 `/veto`。

## 阻塞项与验证边界

- **当前阻塞项**：无（none）。
- **明确架构与平台边界（诚实披露）**：
  - **AST 静态门禁 + Ed25519 准入凭据 + 受控 Context API 属于准入与同进程防御纵深，不构成进程/VM 级 OS 隔离边界**（已准入插件仍在宿主同 Node/Cordis 进程内运行；`windows-job` 无 Linux/macOS OS 路径掩码 parity）。
  - `capabilityCatalog` 在仓库默认保持 `false`；自动验证基于离线/Mock 与真实 `g3` Turn 9 / Turn 11 日志回放，发版 `0.3.21` 并升级本机 `desktop` 后的真实多步耗时与飞书/ACP 长期稳定性持续观测。

## 下一步验收

- 在 `dev` 与 Linux 验证宿主机通过全量 `pnpm check` 及跨平台 `ci.yml` 门禁，随后发布实验版并升级本机 `desktop` profile，在真实飞书日常对话中持续观测首字延迟、派单流畅度、`agy-agent` 持久池稳定性与长会话无感换代表现。

## 最新验证

- **2026-12-21 体验与性能 4 切片重构（`dev`）**：
  - 切片 1（`91ac991c`）：`assistant-delivery` / `lark-channel` / `personal-memory` 专项与全量测试、根 `validate / lint / build / typecheck:built / pack:check` 全部通过。
  - 切片 2（`20b54a3a`）：`traex-acp-provider`（11/11 文件、293/293 用例）、`assistant-delivery/tests/acp-resilience.spec.ts`（6/6）、全仓门禁通过，且本机实测 `agy 1.6.1` + macOS Seatbelt 持久池、原生 MCP 工具调用（Held-HTTP 续跑 3.69s）、热态增量第 2 轮（3.23s）与 `shutdownAsync()` 零泄漏验证通过。
  - 切片 3（`556589b5`）：`assistant-verifier`（`worker-completion-judge.spec.ts` 4/4）、`assistant-heartbeat`（4/4 文件、24/24）、`assistant-proactive`（12/12 文件）、`assistant-health`（3/3 文件、56/56）、`assistant-delivery`（91/91 文件、1,648 用例）与根 `validate / lint / build / typecheck:built / pack:check` 全部通过（注：macOS Node 26 下 `assistant-verifier/tests/hotplug-admission.spec.ts` 存在既有的 `signal:SIGABRT` 环境差异）。
  - 切片 4：`personal-memory`（含 `worker-prepared-compaction.spec.ts` 5/5）、`assistant-delivery`（含 `slice4-infinite-session-and-context.spec.ts` 2/2）全量测试及根仓库 `validate / lint / build / typecheck:built / pack:check` 全绿验证。
