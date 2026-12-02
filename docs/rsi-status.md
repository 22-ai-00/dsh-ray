# RSI 当前状态

更新：2026-12-02（**`v0.3.4`（R1 飞书 `/config` 交互卡片与私聊 Provider 密钥管理、R2 飞书快捷指令与 `/help` 一致性、M3 桌面端单流入口/COT 摘要与向上分页历史，及 M0 合成消息过滤与 `umask 0077` 加固）**已合入 `dev` 并完成全仓 `pnpm check` 验证；正按[发布协议](releasing.md)准备并发布 **`v0.3.4`** 正式 npm 发行）。完整合同见[验收合同](rsi-acceptance.md)，架构设计见[Ray 自主成长设计](ray-autonomous-self.md)，工具链与 Host 范围见[兼容说明](compatibility.md)。原始日志留存 ignored `docs/evidence/` 或 CI artifacts，变更历史查 Git。

## 目标

让独立于本仓库的个人生命体助手 **Ray（文鳐 / 小鳐）** 在飞书、Web 与桌面端共享同一条永续单活生命流：**核心本质是为了自身生存与持续成长，以主人信任与内核精力配额作为生命线，主动协助唯一 Owner 完成对应诉求并自主推进长任务**；以不可绕过的 OS 沙箱身体内核守住授权、预算与外部独立验收边界，依托无损情景记忆、四级反思与点子池在 `~/.ray` 中开放演化技能与热插拔插件（1 轮 `/veto` 可立即回滚），发版后在真实普通使用中持续验证长期收益。

## 能力边界

- **发布、包身份与 Host 基线**：[release-manifest](../release-manifest.json) 已记录 `0.3.3`、正准备发布 `0.3.4`（40 个 `@dsh-ray/*` 包：36 个插件 + 4 个共享库），`pinnedHostVersion: 0.2.2-rc.5`、`verifiedHostRange: >=0.2.2-rc.5 <0.3.0`，Node `>=24.9.0`（`.node-version` `24.9.0`）、`pnpm@11.7.0`，Cordis/Loader/Include/Group 锁定 `4.1.0`/`1.1.0`/`1.1.0`/`1.1.0`。
- **R1 脱离仓库的 Ray Home 与独立热插拔**：默认自动初始化并启用 `~/.ray`（`RAY_HOME` 可覆盖，无需显式配置），`migrateDshHomeToRayHome`、安装器与 Web 向导/体检放行 `<rayHome>` 并默认解耦 `$DSH_HOME/rsi-sources`；支持脱离 monorepo 编译 `<rayHome>/plugins` TypeScript 自创插件并解析 Host peer 与 `pnpm` 隔离依赖，宿主冷重启自动校验摘要与 `[iff]` 后从 `hotplug.sqlite` 恢复 `active`/`observing` 插件；`importClone` 支持重开 SQLite 句柄与热重载，`importTeachingPack`（`ray-teaching-pack/v1`）支持保留接收方身份与内核并活载技能、插件、记忆与反思。
- **R2 不可绕过身体内核、独立验收与唯一 Owner 隔离**：`assistant-isolation` 与 `assistant-actions` 在 OS/进程边界隔离 `kernel/kernel.json`、`energy/energy.sqlite*` 与凭据，阻断插件、Shell 拼接及 `danger-full-access` subagent 直接读写篡改；废除候选自证 `verifyTrial`/`verifyLive`，`assistant-verifier` 与档案编译器默认启用 `requireAcceptance: true` 独立留出验收；`ownsSession`/`isRayOwnedSession` 严格要求 `role === 'owner'`，将非 owner `linked`、`subagent` 与 `memory-extract-*`/`memory-review-*` 隔离在成长工具及 `turns.jsonl`/`episodes.sqlite` 之外。
- **R3 开放式自主演化、点子池汇流与全量遥测**：`assistant-growth-driver`、`assistant-skills`（取消 `WORKFLOW_FAMILY_IDS` 硬编码限制）与 `assistant-evolution`（取消事前审批阻塞）直接在 `<rayHome>/plugins` 与 `<rayHome>/state/skills` 自主演化，记录 `autobiography.jsonl` 并支持 Owner 1 轮 `/veto` 完整回退磁盘、SQLite 与运行态；四级反思调度（`aftertaste`/`daily-diary`/`weekly-review`/`stage-review`）与真实 `silent_explore` 消耗自由精力执行；4 路信号（实时对话联想、`event-triggers`、`assistant-association` S4 网学、默认 6 前提自动门控的 `assistant-dreaming`）汇入 `ideas.sqlite` 并接入全量 11 类 `RayGrowthEventCategory` 内核成长遥测。
- **R4 跨端单活生命流与受控持久 Worker**：飞书（`lark-channel`、含 Card 2.0 交互卡片与斜杠命令渲染）、Web（`assistant-web-owner`）与桌面端（`owner-console`）收敛为单一规范 Owner `SessionId` 实时同步并迁移历史分端会话；Owner 直连消息绕过 `claimInbox` 串行、`DeliverySessionLeases` 取消与 Web `busy` 阻塞；统一 `RayWorkerTicketRuntime`/`assistant-work-items`/`assistant-goals` 在 `dispatchTicket` 强制执行 `maxConcurrentWorkers` 与 `RayEnergyRuntime` 预算（含 subagent 记账），`ticket_handback` 唤醒前台重路由。
- **R5 无损情景记忆与语义原文召回**：启用 `RayEpisodicRuntime` 时抑制 `@deepseek-ai/dsh-compaction-basic` 有损 LLM 摘要（仅保留零 LLM `compaction/prune` + `replace` 指针）；`ray:episodic-recall` 按当前对话语义与 FTS5/CJK 自动检索并注入 `episodes.sqlite`、`taught-memories.jsonl` 与 `reflections/taught.jsonl` 原文片段。
- **M5B 热重载排空、级联最小化与分类错误/ACP 通知**：非用户取消的 Cordis 重载/停止提供有界在途优雅排空，必须中断时立即结算为 `service-reload-interrupted`/`config-reload-interrupted` 并附脱敏已执行变更摘要（`DeliveryStore.recoverProgress` 保留分类码，不退化为 `lease-expired`/`dispatch-ambiguous`）；经 `requiresAssistantPolicyRestart` 最小化 `assistantPolicy`→`assistant-delivery`/`lark-channel` 级联卸载半径（严格守住 M2 内核边界，修复 `Loader` `Entry.ctx` 隔离与 `NativeWebOwner` 协同撤销竞态）；`interrupted-notices.ts` 与 `lark-channel` 进度卡片准确分类重载中断及 `ACP_PROTOCOL_ERROR`/`"TraeX ACP execution was aborted"`（`agent-turn-provider-aborted`）并脱敏路径/凭据。
- **WP04–WP22 / F26 工程基线**：策略租约与外部补偿、AEAD 持久化主动准入与参数调优、独立沙箱仓库端到端闭环（`repo-autonomy-real`/`sandbox`）及 `dsh-ray/version/v1` 多端只读版本与自迭代统计保持完整可用（详见[验收合同](rsi-acceptance.md)）。
- **跨端交互、控制面与桌面端体验（`v0.3.1`–`v0.3.4`）**：规范命令目录（`command-catalog.ts`）统一驱动 `/help` 卡片与飞书 `app_slash_commands`（同步 `16` 个活跃命令，清理 `6` 个失效快捷指令）；飞书 `/config` 提供移动端友好的 Card JSON 2.0 `form`/`select_static` 交互面板、`.volatile()` 热更新 UX 开关及严格私聊只写/脱敏的模型 Provider 与 API Key 管理；桌面端 `owner-console` 移除 `+ 新对话` 保持单一连续入口、默认隐藏 `showProcessLogs` 并通过结构化可折叠 `ProcessTraceCard` 展示行动目标/计数/失败态，同时修复跨端历史消息 `seq` 乱序并提供两级向上分页加载；`assistant-growth-contract` 等对合成消息与提示词前导做 allowlist 过滤，CLI/安装器强制 `umask 0077` 快照权限卫生。

## 阻塞项与验证边界

- **平台验证边界**：当前物理宿主为 Linux，Linux 原生 `bwrap`/namespaces 隔离、`SO_PEERCRED` broker 防绕过与全部服务端/E2E 链路已在本地实测通过；macOS（`macos-seatbelt`、`LOCAL_PEERCRED`、`launchd`）与 Windows（`windows-job`、Named Pipe/ACL；无 Win32 句柄/FFI 时 `inspectWindowsPeerCredentials` 默认 fail-closed 返回 `undefined`）由跨平台契约单测及 CI（`macos-verify`、`windows-acp-smoke`）门禁覆盖。
- **外部服务范围**：真实在线飞书 WebSocket 服务端、外部在线大模型 API 与真实 `traex` CLI 二进制不纳入仓库自动化 `pnpm check` 门禁。
- **D 类纵向验证边界**：真实普通使用中的长期质量、成本、延迟、打扰分布与因果改善属于发布后（post-release）纵向观测，依[发布协议](releasing.md)不阻断实验性发行。

## 下一步验收

- **实验性发布与实机冒烟**：按[发布协议](releasing.md)将已验证的 `dev` 合入 `main` 并触发全平台 CI 与 **`v0.3.4`** npm Trusted Publishing 正式发版；发布后在隔离临时 Home 复核 `install-npm.sh`、多端就绪及真实飞书 `/config`、`/help` 与桌面端 `owner-console` 冒烟。
- **发版后 D 类纵向实测**：在日常普通使用与实机跨端环境下持续观测长期自迭代质量、成本、延迟、无损召回与热重载稳定性。

## 最新验证

- **M4 预发布全仓门禁 `TMPDIR=/data00/home/jiataorui/t pnpm check`（`dev` 最新全量运行，退出码 `0`）**：
  - `validate`（`36` 插件 + `4` 共享包）、`lint`（`oxlint --deny-warnings .`：`2118` 文件 `0` 警告/`0` 错误）、`build` + `typecheck:built` + `pack:check`（`40/40` 工作区项目全通过）；
  - `test:root`：`140` passed / `1` skipped（`141`）文件、`2258` passed / `2` skipped（`2260`）用例通过（仅 `tests/macos-launchd-service.spec.ts` 与 `tests/installers.spec.ts` 按平台条件跳过）；
  - `test:packages`：`40/40` 工作区项目全通过（`890` passed / `19` skipped（`909`）文件、`12850` passed / `280` skipped（`13130`）用例通过）；工作区无未跟踪生成物或根目录 `*.tgz`。
