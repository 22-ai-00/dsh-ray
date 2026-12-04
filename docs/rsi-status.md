# RSI 当前状态

更新：2026-12-04（**FH1** 已随 `v0.3.6` 就绪；**FH2** 提示词体积优化与 **FH3** 默认关闭 O(1) 按需能力目录 + 在线 A/B 评估已在 `dev` 完成离线实现与回归验证，待最终集成校验与发布决策）。完整合同见[验收合同](rsi-acceptance.md)，架构设计见[Ray 自主成长设计](ray-autonomous-self.md)，工具链与 Host 范围见[兼容说明](compatibility.md)。原始日志留存 ignored `docs/evidence/` 或 CI artifacts，变更历史查 Git。

## 目标

让独立于本仓库的个人生命体助手 **Ray（文鳐 / 小鳐）** 在飞书、Web 与桌面端共享同一条永续单活生命流：**核心本质是为了自身生存与持续成长，以主人信任与内核精力配额作为生命线，主动协助唯一 Owner 完成对应诉求并自主推进长任务**；以不可绕过的 OS 沙箱身体内核守住授权、预算与外部独立验收边界，依托无损情景记忆、四级反思与点子池在 `~/.ray` 中开放演化技能与热插拔插件（1 轮 `/veto` 可立即回滚），发版后在真实普通使用中持续验证长期收益。

## 能力边界

- **发布、包身份与 Host 基线**：[release-manifest.json](../release-manifest.json) 记录 `0.3.5`（40 个 `@dsh-ray/*` 包：36 个插件 + 4 个共享库），`pinnedHostVersion: 0.2.2-rc.5`、`verifiedHostRange: >=0.2.2-rc.5 <0.3.0`，Node `>=24.9.0`（`.node-version` `24.9.0`）、`pnpm@11.7.0`，Cordis/Loader/Include/Group 锁定 `4.1.0`/`1.1.0`/`1.1.0`/`1.1.0`。
- **FH1 真实降权沙箱与四级信任边界**：OS 沙箱全时默认开启（Linux `bwrap --ro-bind / /`、macOS `seatbelt`，Windows `windows-job` 无 OS 路径掩码 parity），统一屏蔽掩码（`resolveUnifiedDenyPaths`）+ `--clearenv` + 沙箱缓存隔离；Owner `<data>` 保持 untainted，外部来源触发单调会话级 taint 与 `boundWorkspace` 写入边界，高风险 `action_*` / 外部编码 CLI 强制经过 Policy `tool.execute` 审批与 Web/Lark 单次确认。
- **FH2 提示词基线收敛**：主系统提示词与状态注入精简收敛（保持全部安全规则、`<data>` 边界、记忆召回与工作区约束），`tests/fh2-prompt-baseline.spec.ts` 建立基线门禁（Turn-1 116 个前台工具基线与字节预算）。
- **FH3 默认关闭 O(1) 按需能力目录与在线 A/B 评估**：仓库默认 `capabilityCatalog: false`（支持 owner profile 免重启热切换）；在经 `ctx.llm.resolveModelInfo` 验证为 `addition-only` / `in-history` 路由时，前台仅常驻 8 个核心 Ray 工具（减少 >90% Ray 前台工具 schema 字节），其余 100+ Ray 前台工具、开放技能与热插拔插件工具按需经 `capability_catalog` 激活并抑制中间步 `ray-status-meter` 的 `surfaceOp: 'replace'`（防止触发 `ReactLoopAgent` `startsSeries` 重置工具投影），`toolUpdate === undefined` 路由（如 `deepseek-v4-pro`、`codex-direct`、`traex-agent`、`agy-agent`）安全降级保持全量常驻，绝不隐藏 DSH 原生工具或削弱 taint/HMAC/Policy 审批；`assistant-evaluation` 提供 `evaluation_capability_ab`（owner 授权 + 非污染检查 + 能量/Policy 预算预留 + 冻结同供应对照 + 严格不退化门禁 + 1 轮 `/veto` 回滚）。
- **既有能力基线（R1–R5 / M5B / WP04–WP22 / `7c170518`）**：脱离仓库独立 `~/.ray` 与热插拔、独立留出验收、开放成长与 `/veto`、无损情景记忆（`Pair 19`）、热重载排空、Desktop 会话租约与 TraeX ACP `184_320`-byte 压缩完整保留。

## 阻塞项与验证边界

- **当前阻塞项**：无（`none`）。
- **明确架构与平台边界（诚实披露）**：
  - `<rayHome>/plugins` 自创插件在当前版本仍于宿主同进程内执行，插件级隔离沙箱留待 **FH5** 交付。
  - `capabilityCatalog` 在仓库默认保持 `false`；仅经实测支持的 `addition-only` / `in-history` 路由可由 owner 授权或 A/B 门禁开启，`toolUpdate === undefined` 路由自动保持全量常驻。
  - 当前验证均基于离线/Mock 模型及本地 DSH 适配层探测；真实在线飞书 WS、外部在线 LLM 与已登录外部 CLI 不纳入自动单测，纵向收益需发版后在普通使用中持续观测。

## 下一步验收

- **FH3 收尾与全仓门禁**：在 `dev` 完成 FH3 跨插件测试与 `pnpm check` 后按需合并/发布，再推进 **FH4** / **FH5**。

## 最新验证

- **FH3 离线探测与回归（`TMPDIR=/data00/home/jiataorui/t`）**：`tests/fh3-adapter-probe.spec.ts`（Probe 1–5 含 `dsh-llm-deepseek` / `dsh-llm-pi-ai` / `codex-direct` / `traex-acp-provider` 与 `ray-status-meter` vs `ToolHistoryProjection` `startsSeries` 实测）、`tests/dsh-compatibility.spec.ts`、`plugins/assistant-policy/tests/fh3-capability-catalog.spec.ts`、`plugins/assistant-evaluation/tests/fh3-capability-ab.spec.ts`、`tests/fh2-prompt-baseline.spec.ts` 与 `tests/e2e-ray/tier3-cross-feature.spec.ts`。
