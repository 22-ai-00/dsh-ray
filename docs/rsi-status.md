# RSI 当前状态

更新：2026-12-15（工作区在 `0.3.15` 已发版基线上完成 DSH 内核 `0.3.0-rc.2` + Cordis `4.2.0` + Loader/Include/Group `1.2.0` + Node `>=24.22.3` 升级与全仓适配）。完整合同见[验收合同](rsi-acceptance.md)，架构设计见[架构说明](architecture.md) 与 [Ray 自主成长设计](ray-autonomous-self.md)，工具链与 Host 范围见[兼容说明](compatibility.md)。原始日志留存 ignored `docs/evidence/` 或 CI artifacts，变更历史查 Git。

## 目标

让独立于本仓库的个人生命体助手 **Ray（文鳐 / 小鳐）** 在飞书、Web 与桌面端共享同一条永续单活生命流：**以生存与持续成长为核心驱动力，以主人信任与内核精力配额为生命线，在开箱即用的自主决策模式下与唯一 Owner 协作并推进长任务**；以不可绕过的 OS 沙箱身体内核、Body Kernel 不可自改写、Ed25519 热插拔准入与 1 轮 `/veto` 守住安全与独立验收边界，在 `~/.ray` 中自主演化记忆、技能与插件，并在发版后通过真实日常使用持续验证长期收益。

## 能力边界

- **发布、包身份与 Host 基线**：[release-manifest.json](../release-manifest.json) 当前已发版 `0.3.15`（40 个 `@dsh-ray/*` 包：36 个插件 + 4 个共享库，`current.pinnedHostVersion: 0.2.2-rc.5`）；工作区下一版本目标已升级至 `nextPinnedHostVersion: 0.3.0-rc.2`、`nextVerifiedHostRange: >=0.3.0-rc.2 <0.4.0`，Node `>=24.22.3`（`.node-version` `24.22.3`）、`pnpm@11.7.0`，Cordis/Loader/Include/Group/Schemastery 锁定 `4.2.0`/`1.2.0`/`1.2.0`/`1.2.0`/`3.20.0`。
- **DSH `0.3.0-rc.2` & Cordis `4.2.0` 全仓适配（未发版）**：
  - 工具与会话拆分：全部插件/共享库迁至 `@deepseek-ai/dsh-tool-registry-native` / `@deepseek-ai/dsh-tool-registry-ptc`（`setRoot` / `getAll` / `include` / `ToolStep.capture`）、`@deepseek-ai/dsh-session-store` / `@deepseek-ai/dsh-session-data` / `@deepseek-ai/dsh-session-data-persisted` 与 `SessionProjectionRegistry` 依赖图，保留零工具/allowlist 策略根对 `tools/pre-execute` 与 `tools.guard` 的拦截语义及 PTC 下注册工具可见性。
  - Cordis `4.2.0` & Include `1.2.0`：适配 `symbols.root`、`symbols.resolveIntercept`/`mergeIntercept`（含 `ray-stateful-hotplug` `ScopedHotplugContext` 安全拦截解析）、`parseEntryYaml`/`stringifyEntryYaml`（兼容旧 `0.2` Host `js-yaml` 回退）、`SystemPrompt` `AssembledSection.order` 序列化约束与 `dsh-compaction-basic` 0.3 摘要提示词契约。
- **连续生命流、OOTB 自主策略与 OS 沙箱（Contracts 1–7）**：飞书与 Web 共享单活连续生命流并支持后台无感换代归档；外部 ACP 抗中断与 Owner 私聊双盲凭据卡片已在 `0.3.15` 基线中保持完整；`personal-assistant`、`assistant-policy`、`personal-memory`、`personal-wiki` 及主动/做梦/联想/学习/演化/热插拔组件均开箱激活，保留 Body Kernel 不可自改写、Ed25519 热插拔门禁与 1 轮 `/veto`。

## 阻塞项与验证边界

- **当前阻塞项**：无（none）。
- **明确架构与平台边界（诚实披露）**：
  - **AST 静态门禁 + Ed25519 准入凭据 + 受控 Context API 属于准入与同进程防御纵深，不构成进程/VM 级 OS 隔离边界**（已准入插件仍在宿主同 Node/Cordis 进程内运行；`windows-job` 无 Linux/macOS OS 路径掩码 parity）。
  - `capabilityCatalog` 在仓库默认保持 `false`；自动验证基于离线/Mock 与本地沙箱探针，升级 DSH `0.3.0-rc.2` 后的真实多轮日常收益与 Host 运行稳定性在合并发版后持续观测。

## 下一步验收

- 独立 Review 与全量 `pnpm check` 通过后合入 `dev`，再按发版流程执行批量版本号推进、npm 发布与本机升级验收。

## 最新验证

- **2026-12-15 DSH `0.3.0-rc.2` 升级全量本地门禁（`TMPDIR=/data00/home/jiataorui/t DSH_TEST_CONCURRENCY=4 pnpm check`，exit 0）**：
  - `validate`（36 插件 + 4 共享库 = 40 包）、`lint`（`oxlint --deny-warnings .`，2192 文件 0 警告 0 错误）、`pnpm peers check`（0 问题）、40/40 包 `build` + `typecheck:built` + `pack:check` 全部通过。
  - `test:root`：152 passed | 1 skipped（153 文件，2465 passed | 2 skipped，仅 Linux 上 2 个 macOS-only 用例跳过），0 失败。
  - `test:packages`：40/40 工作区包全量测试通过（含 `assistant-policy` 32/32、`assistant-delivery` 89/89、`lark-channel` 90/90、`plugin-control-plane` 119 passed | 3 skipped / 122、`traex-acp-provider` 10/10 280/280、`packages/cli` 20/20 393/393），0 失败。
