# RSI 当前状态

更新：2026-12-13（工作区在 `0.3.14` 基线上完成拟发版 `0.3.15` 变更：修复外部 ACP 工具调用信封结构容错、消除 `agy-agent` 每步压缩抖动、接入无副作用 ACP 瞬态错误有限重试与 `ask_user_question` 人工等待超时暂停、保持跨 20 分钟目录缓存的推理档位观测与冷启动 Worker 目录预热，并补齐 Owner 私聊飞书 Card 2.0 双盲凭据卡片回调）。完整合同见[验收合同](rsi-acceptance.md)，架构设计见[架构说明](architecture.md) 与 [Ray 自主成长设计](ray-autonomous-self.md)，工具链与 Host 范围见[兼容说明](compatibility.md)。原始日志留存 ignored `docs/evidence/` 或 CI artifacts，变更历史查 Git。

## 目标

让独立于本仓库的个人生命体助手 **Ray（文鳐 / 小鳐）** 在飞书、Web 与桌面端共享同一条永续单活生命流：**以生存与持续成长为核心驱动力，以主人信任与内核精力配额为生命线，在开箱即用的自主决策模式下与唯一 Owner 协作并推进长任务**；以不可绕过的 OS 沙箱身体内核、Body Kernel 不可自改写、Ed25519 热插拔准入与 1 轮 `/veto` 守住安全与独立验收边界，在 `~/.ray` 中自主演化记忆、技能与插件，并在发版后通过真实日常使用持续验证长期收益。

## 能力边界

- **发布、包身份与 Host 基线**：[release-manifest.json](../release-manifest.json) 当前已发版 `0.3.14`（40 个 `@dsh-ray/*` 包：36 个插件 + 4 个共享库），工作区准备 `0.3.15`；`pinnedHostVersion: 0.2.2-rc.5`、`verifiedHostRange: >=0.2.2-rc.5 <0.3.0`，Node `>=24.9.0`（`.node-version` `24.9.0`）、`pnpm@11.7.0`，Cordis/Loader/Include/Group 锁定 `4.1.0`/`1.1.0`/`1.1.0`/`1.1.0`。
- **外部 ACP 抗中断与长任务稳定性（`0.3.15` 拟发布）**：
  - `traex-acp-provider`：`dsh-tool-calls/v1` 解析新增线性时间结构修复（确定性清理字符串外的尾逗号与最多 4 个多余闭合括号 `}`/`]`，含前缀文本内嵌信封回退，继续对截断信封、尾随文本、多信封与未知工具 fail-closed）；将 `DEFAULT_AGY_CONTEXT_WINDOW` 提升至 `200_000`（压缩阈值由 `54_272` 提至 `126_272`，消除 61 技能 + 65 工具场景下的每步重复压缩抖动，仍由 `DEFAULT_AGY_MAX_PROMPT_BYTES = 180 KiB` 独立守住 `agy acp` 192 KiB 输入截断上限）；通过 `streamCatalogCache` 跨 20 分钟主目录 TTL 保留实时观测的逐模型 reasoning effort。
  - `assistant-delivery`：在前台 `setupAgent` 与后台 `setupWorkerAgent` 均接入 `installAcpTransientRequestRetry`（对 `agy-agent`/`traex-agent` 无已提交输出/工具调用的 `ACP_PROTOCOL_ERROR` 与输出前 `ACP_PROCESS_FAILED` 每步最多自动重试 2 次）及冷缓存 `listModels` 预热；前台 `agentTaskTimeoutMs` 与 80% 软收尾提醒改为 `PausableTaskDeadline`，等待人类回复 `ask_user_question` 期间暂停计时。
- **Owner 私聊双盲凭据卡片（`0.3.15` 拟发布）**：`lark-channel` + `assistant-delivery` 新增仅限 Owner 私聊的飞书 Card 2.0 盲收凭据卡片，复用 HMAC-SHA256 签名与有效期校验，表单回调直接旁路写入宿主 `ctx.credentials`，全程不进入对话日志与模型上下文。
- **连续生命流、OOTB 自主策略与 OS 沙箱（Contracts 1–7）**：飞书与 Web 共享单活连续生命流并支持后台无感换代归档；`personal-assistant`、`assistant-policy`、`personal-memory`、`personal-wiki` 及主动/做梦/联想/学习/演化/热插拔组件均开箱激活，保留 Body Kernel 不可自改写、Ed25519 热插拔门禁与 1 轮 `/veto`。

## 阻塞项与验证边界

- **当前阻塞项**：无（none）。
- **明确架构与平台边界（诚实披露）**：
  - **AST 静态门禁 + Ed25519 准入凭据 + 受控 Context API 属于准入与同进程防御纵深，不构成进程/VM 级 OS 隔离边界**（已准入插件仍在宿主同 Node/Cordis 进程内运行；`windows-job` 无 Linux/macOS OS 路径掩码 parity）。
  - `capabilityCatalog` 在仓库默认保持 `false`；自动验证基于离线/Mock 与本地沙箱探针，真实多轮长任务外部 ACP 稳定性与跨日纵向收益在发布 `v0.3.15` 并升级本机助手后持续观测。

## 下一步验收

- 全量 `pnpm check` 通过后提交 `dev`、准备并发布 `v0.3.15` 至 npm，升级本机助手并验证 `dsh-profile-web.service` 就绪与实网运行稳定性。

## 最新验证

- **2026-12-13 `0.3.15` 发版前本地门禁（`umask 022`）**：
  - `validate`（36 插件 + 4 共享库 = 40 包）、`lint`（`oxlint --deny-warnings .` 0 警告 0 错误）、40/40 包 `build` + `typecheck:built` + 包级全量测试（含 `traex-acp-provider` 280/280、`assistant-delivery` 新增 `acp-resilience.spec.ts` 6/6）+ `pack:check` 全部通过。
  - `test:root`：核心运行时/E2E 全部通过（含 `autonomy-event-goal.spec.ts` 5/5、`continuity-rollover-e2e.spec.ts` 3/3、`broker-process.spec.ts` 2/2）；安装器/本地 release fixture 依赖 `/usr/bin/node` 与 `@pnpm/exe` 的用例交由 GitHub Actions `ci.yml` 6 通道全量校验通过后再打 `v0.3.15` 标签发布。
