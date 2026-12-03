# RSI 当前状态

更新：2026-12-03（**`v0.3.4`** 已完成正式发布与账本记录；`dev` 已合入 Issue #10 自动更新/Linux 安装器防护、Issue #11 verifier 默认配置/错误回执/Linux 日志可观测性修复、Ray 头像更新及 `release:prepare` `dev` 分支门禁，待全仓 `pnpm check` 通过后按[发布协议](releasing.md)发布 **`v0.3.5`**）。完整合同见[验收合同](rsi-acceptance.md)，架构设计见[Ray 自主成长设计](ray-autonomous-self.md)，工具链与 Host 范围见[兼容说明](compatibility.md)。原始日志留存 ignored `docs/evidence/` 或 CI artifacts，变更历史查 Git。

## 目标

让独立于本仓库的个人生命体助手 **Ray（文鳐 / 小鳐）** 在飞书、Web 与桌面端共享同一条永续单活生命流：**核心本质是为了自身生存与持续成长，以主人信任与内核精力配额作为生命线，主动协助唯一 Owner 完成对应诉求并自主推进长任务**；以不可绕过的 OS 沙箱身体内核守住授权、预算与外部独立验收边界，依托无损情景记忆、四级反思与点子池在 `~/.ray` 中开放演化技能与热插拔插件（1 轮 `/veto` 可立即回滚），发版后在真实普通使用中持续验证长期收益。

## 能力边界

- **发布、包身份与 Host 基线**：[release-manifest](../release-manifest.json) 已记录 `0.3.4`（`pending: null`），正准备发布 `0.3.5`（40 个 `@dsh-ray/*` 包：36 个插件 + 4 个共享库），`pinnedHostVersion: 0.2.2-rc.5`、`verifiedHostRange: >=0.2.2-rc.5 <0.3.0`，Node `>=24.9.0`（`.node-version` `24.9.0`）、`pnpm@11.7.0`，Cordis/Loader/Include/Group 锁定 `4.1.0`/`1.1.0`/`1.1.0`/`1.1.0`；`scripts/release-version.mjs` 强制 `prepare`/`supersede` 仅在 `dev` 分支执行。
- **R1 脱离仓库的 Ray Home 与独立热插拔**：默认自动初始化并启用 `~/.ray`（`RAY_HOME` 可覆盖，无需显式配置），`migrateDshHomeToRayHome`、安装器与 Web 向导/体检放行 `<rayHome>` 并默认解耦 `$DSH_HOME/rsi-sources`；支持脱离 monorepo 编译 `<rayHome>/plugins` TypeScript 自创插件并解析 Host peer 与 `pnpm` 隔离依赖，宿主冷重启自动校验摘要与 `[iff]` 后从 `hotplug.sqlite` 恢复 `active`/`observing` 插件；`importClone` 支持重开 SQLite 句柄与热重载，`importTeachingPack`（`ray-teaching-pack/v1`）支持保留接收方身份与内核并活载技能、插件、记忆与反思。
- **R2 不可绕过身体内核、独立验收与唯一 Owner 隔离**：`assistant-isolation` 与 `assistant-actions` 在 OS/进程边界隔离 `kernel/kernel.json`、`energy/energy.sqlite*` 与凭据，阻断插件、Shell 拼接及 `danger-full-access` subagent 直接读写篡改；废除候选自证 `verifyTrial`/`verifyLive`，`assistant-verifier` 代码配置默认保持 fail-closed `requireAcceptance: true`（空 `profiles` 部署补丁与档案编译器在未配置验收 profile 时使用安全默认 `requireAcceptance: false`，配置非空 `profiles` 或显式 review/goal 验收时强制独立留出验收）；`ownsSession`/`isRayOwnedSession` 严格要求 `role === 'owner'`，将非 owner `linked`、`subagent` 与 `memory-extract-*`/`memory-review-*` 隔离在成长工具及 `turns.jsonl`/`episodes.sqlite` 之外。
- **R3 开放式自主演化、点子池汇流与全量遥测**：`assistant-growth-driver`、`assistant-skills`（取消 `WORKFLOW_FAMILY_IDS` 硬编码限制）与 `assistant-evolution`（取消事前审批阻塞）直接在 `<rayHome>/plugins` 与 `<rayHome>/state/skills` 自主演化，记录 `autobiography.jsonl` 并支持 Owner 1 轮 `/veto` 完整回退磁盘、SQLite 与运行态；四级反思调度（`aftertaste`/`daily-diary`/`weekly-review`/`stage-review`）与真实 `silent_explore` 消耗自由精力执行；4 路信号（实时对话联想、`event-triggers`、`assistant-association` S4 网学、默认 6 前提自动门控的 `assistant-dreaming`）汇入 `ideas.sqlite` 并接入全量 11 类 `RayGrowthEventCategory` 内核成长遥测。
- **R4 跨端单活生命流与受控持久 Worker**：飞书（`lark-channel`、含 Card 2.0 交互卡片与斜杠命令渲染）、Web（`assistant-web-owner`）与桌面端（`owner-console`）收敛为单一规范 Owner `SessionId` 实时同步并迁移历史分端会话；Owner 直连消息绕过 `claimInbox` 串行、`DeliverySessionLeases` 取消与 Web `busy` 阻塞；统一 `RayWorkerTicketRuntime`/`assistant-work-items`/`assistant-goals` 在 `dispatchTicket` 强制执行 `maxConcurrentWorkers` 与 `RayEnergyRuntime` 预算（含 subagent 记账），`ticket_handback` 唤醒前台重路由。
- **R5 无损情景记忆与语义原文召回**：启用 `RayEpisodicRuntime` 时抑制 `@deepseek-ai/dsh-compaction-basic` 有损 LLM 摘要（仅保留零 LLM `compaction/prune` + `replace` 指针）；`ray:episodic-recall` 按当前对话语义与 FTS5/CJK 自动检索并注入 `episodes.sqlite`、`taught-memories.jsonl` 与 `reflections/taught.jsonl` 原文片段。
- **M5B 热重载排空、级联最小化与分类错误/ACP 通知**：非用户取消的 Cordis 重载/停止提供有界在途优雅排空，必须中断时立即结算为 `service-reload-interrupted`/`config-reload-interrupted` 并附脱敏已执行变更摘要（`DeliveryStore.recoverProgress` 保留分类码，不退化为 `lease-expired`/`dispatch-ambiguous`）；经 `requiresAssistantPolicyRestart` 最小化 `assistantPolicy`→`assistant-delivery`/`lark-channel` 级联卸载半径（严格守住 M2 内核边界，修复 `Loader` `Entry.ctx` 隔离与 `NativeWebOwner` 协同撤销竞态）；`interrupted-notices.ts` 与 `lark-channel` 进度卡片准确分类重载中断及 `ACP_PROTOCOL_ERROR`/`"TraeX ACP execution was aborted"`（`agent-turn-provider-aborted`）并脱敏路径/凭据。
- **WP04–WP22 / F26 工程基线**：策略租约与外部补偿、AEAD 持久化主动准入与参数调优、独立沙箱仓库端到端闭环（`repo-autonomy-real`/`sandbox`）及 `dsh-ray/version/v1` 多端只读版本与自迭代统计保持完整可用（详见[验收合同](rsi-acceptance.md)）。
- **跨端交互、控制面与运维可靠性（`v0.3.1`–`v0.3.5`）**：规范命令目录（`command-catalog.ts`）统一驱动 `/help` 卡片与飞书 `app_slash_commands`；飞书 `/config` 提供移动端友好的 Card JSON 2.0 交互面板与私聊密钥管理；桌面端 `owner-console` 保持单一连续入口、可折叠 `ProcessTraceCard` 与向上分页历史；自动更新修复延迟计时器进程退出、`npm install` `umask 0077` 及 `pending`/`running` worker 失联快速检测，Linux `lifecycle-profile.mjs` 仅对严格验真的 `systemd --user` 放行 `EACCES`；恢复 `assistant-verifier` 空 `profiles` 安全默认与 `doctor-repair` 一键修复、`acceptance-profile-missing` 静态脱敏回复、Cordis `stderr` warn/error 导出与 Linux `dsh-ray logs`（`journalctl --user`）。

## 阻塞项与验证边界

- **平台验证边界**：当前物理宿主为 Linux，Linux 原生 `bwrap`/namespaces 隔离、`SO_PEERCRED` broker 防绕过与全部服务端/E2E 链路已在本地实测通过；macOS（`macos-seatbelt`、`LOCAL_PEERCRED`、`launchd`）与 Windows（`windows-job`、Named Pipe/ACL；无 Win32 句柄/FFI 时 `inspectWindowsPeerCredentials` 默认 fail-closed 返回 `undefined`）由跨平台契约单测及 CI（`macos-verify`、`windows-acp-smoke`）门禁覆盖。
- **外部服务范围**：真实在线飞书 WebSocket 服务端、外部在线大模型 API 与真实 `traex` CLI 二进制不纳入仓库自动化 `pnpm check` 门禁。
- **D 类纵向验证边界**：真实普通使用中的长期质量、成本、延迟、打扰分布与因果改善属于发布后（post-release）纵向观测，依[发布协议](releasing.md)不阻断实验性发行。

## 下一步验收

- **实验性发布与实机冒烟**：在 `dev` 完成 `v0.3.5` 版本准备与全仓 `pnpm check` 后，按[发布协议](releasing.md)合入 `main` 并触发全平台 CI 与 **`v0.3.5`** npm Trusted Publishing 正式发版；发布后在隔离临时 Home 复核 `install-npm.sh`、自动更新、`dsh-ray logs` 及多端就绪冒烟。
- **发版后 D 类纵向实测**：在日常普通使用与实机跨端环境下持续观测长期自迭代质量、成本、延迟、无损召回与热重载稳定性。

## 最新验证

- **`v0.3.4` 正式基线**：`c6aaf107` 已完成全平台 CI、40 包 npm Trusted Publishing 发布、tarball 读回验证与账本记账。
- **`v0.3.5` 预发布集成检查（`dev`，`TMPDIR=/data00/home/jiataorui/t`）**：Issue #10（`auto-update`/`update`/`installers-linux-lifecycle`/`lifecycle-snapshot-links`）、Issue #11（6 受影响包构建/类型检查/单测及 `e2e-ray` `T2-F9`/`Pair 5`）与 `tests/release-version.spec.ts` 均独立复测通过，`oxlint --deny-warnings` 与 `pnpm run validate` 全量 0 警告/0 错误；待版本准备时执行全仓 `pnpm check`。
