# RSI 当前状态

更新：2026-12-08（已完成第一性原理自主性优化 **R1–R4 / M1–M4（Phase 1 & Phase 2）** 及 **Tier 5 白盒对抗加固（`NO_REMAINING_GAPS`）**：取消日常记忆、冲突整理、做梦反思、环境适应与本地自进化的过度事前审批，以 OS 沙箱内核隔离、Body Kernel 写保护、自由精力配额、1 轮 `/veto`、污点轮次边界、Stage-1 独立验收与远程渠道鉴权作为低摩擦底线；详见[自主性优化方案](autonomy-optimization-plan.md)）。完整合同见[验收合同](rsi-acceptance.md)，架构设计见[架构说明](architecture.md) 与 [Ray 自主成长设计](ray-autonomous-self.md)，工具链与 Host 范围见[兼容说明](compatibility.md)。原始日志留存 ignored `docs/evidence/` 或 CI artifacts，变更历史查 Git。

## 目标

让独立于本仓库的个人生命体助手 **Ray（文鳐 / 小鳐）** 在飞书、Web 与桌面端共享同一条永续单活生命流：**以生存与持续成长为核心驱动力，以主人信任与内核精力配额为生命线，在开箱即用的自主决策模式下与唯一 Owner 协作并推进长任务**；以不可绕过的 OS 沙箱身体内核、Body Kernel 不可自改写、Ed25519 热插拔准入与 1 轮 `/veto` 守住安全与独立验收边界，在 `~/.ray` 中自主演化记忆、技能与插件，并在发版后通过真实日常使用持续验证长期收益。

## 能力边界

- **发布、包身份与 Host 基线**：[release-manifest.json](../release-manifest.json) 记录 `0.3.9`（40 个 `@dsh-ray/*` 包：36 个插件 + 4 个共享库），`pinnedHostVersion: 0.2.2-rc.5`、`verifiedHostRange: >=0.2.2-rc.5 <0.3.0`，Node `>=24.9.0`（`.node-version` `24.9.0`）、`pnpm@11.7.0`，Cordis/Loader/Include/Group 锁定 `4.1.0`/`1.1.0`/`1.1.0`/`1.1.0`。
- **OOTB 自主策略、污点轮次边界与 OS 沙箱（Contracts 1–4）**：`personal-assistant` 与 `assistant-policy` 开箱内置 36 条 `ray-baseline:*` 规则（覆盖后台调度、记忆/Wiki、做梦联想、演化、事件观测、通知及已验权 `owner-dm`，保留无 `principal` 外部 Agent `default-deny`），规则特异性评分对 `**` 归一化；`SessionTaintLedger` 收窄至当轮/活跃不可信载荷（`turn/end` 重置瞬时污点，豁免 `taught-memory`、干净 Owner `recalled-episode` 与本地 `compaction`，前台/Worker 双向污点在转述或干净回合清除）；放行子代理/Worker 的外部 CLI 模型路由，并在 `danger-full-access` 下保持子进程网络畅通（`workspace-write`/`read-only` 污点轮次仍执行 `--unshare-net` 与 `OFFLINE_STRIPPED_NETWORK_ENV_KEYS` 环境变量清洗），全时保留 `bwrap`/`seatbelt` 路径掩码（`~/.ssh`、`~/.codex/auth.json`、`credentials-keychain`、`kernel/`、`energy/`、`state/plugins`）、`--clearenv`、污点 `boundWorkspace` 收敛及 Body Kernel URI/编码/基准目录路径防护。
- **自主记忆、冲突推断与四级反思/做梦（R2 / M2）**：`personal-memory`（Schema v8）与 `personal-wiki` 默认 `approvalMode: 'autonomous'`（支持无 Delivery 的 `ray-self` 命名空间），非污点私有写入直接事务落盘；原子 `supersedes` 自动退役旧记录，`detectConflictClusters` 结合 `claim.key` 与词元 Jaccard 重合检测冲突簇，`MemoryConsolidationPort` / preauthorized `memory_consolidate` / `sweepMaintenance` 完成原子整理、定期 GC 与 1 轮 `/veto` 回滚（`rollbackConsolidation` 保持活动记录去重）；污点轮次写入私有记忆或策展 Wiki 仍强制走 `propose` 审批。`assistant-proactive` 四级反思（含生命周期/规则覆盖持久化与路由校验）、`assistant-dreaming`（`dream_consolidate_memories`）、`assistant-memory-learning`（OOTB `autonomous-local`）与 `assistant-association`（默认 `allowModelSynthesis: true` 与开放只读 HTTPS Web 学习 + SSRF 防护）均开箱接入并受 `RayEnergyRuntime` 自由精力与 85% `windDown` 约束。
- **OOTB 调度、成长、非过期本地自主与低摩擦热插拔（Contracts 5–7）**：解除 `$RAY_HOME` 祖先目录整盘 `glob`/`grep` 禁令（保留 `kernel/`/`energy/`/`credentials*` 读写阻断与 `tools/post-execute` 多 `rootKeys` 结果过滤）；取消 `stageGoals` `2–4` 硬数量限制；扩展 `/veto` 至 `memory-consolidation:` 与 `wiki:`；`assistant-automations`（`schedulerEnabled: true`）、`assistant-work-items`（`mode: 'active'`，无强制 `expiresAt` 过期锁）、`assistant-growth-driver`、`assistant-growth-experiments`（`promotionMode: 'full'`）、`assistant-evolution`、`assistant-goals`（`4 / true / true`）、`assistant-skills`（含 `glob`/`grep`）、`assistant-proactive`（自动继承活跃模型路由 + `balanced` `intakeEvaluation`）与 `event-triggers`（安全工作区文件监听根 + SSRF 保留）均开箱激活；`assistant-web-owner` 取消本地单 Owner 30 天租约过期，CLI/安装器/控制台对齐自主默认态，同时完整保留 `lark-channel` HMAC/Owner 验签、Body Kernel 不可自改写、Stage-1 动态热插拔 AST 逃逸拦截/`Ed25519`/Fiber 自动回滚及 `RAY_SPINE_AND_KERNEL_PLUGIN_DENYLIST`（21 个包）。

## 阻塞项与验证边界

- **当前阻塞项**：无（none）。
- **明确架构与平台边界（诚实披露）**：
  - **AST 静态门禁 + Ed25519 准入凭据 + 受控 Context API 属于准入与同进程防御纵深，不构成进程/VM 级 OS 隔离边界**（已准入插件仍在宿主同 Node/Cordis 进程内运行；`windows-job` 无 Linux/macOS OS 路径掩码 parity）。
  - `capabilityCatalog` 在仓库默认保持 `false`；当前自动验证基于离线/Mock 模型与本地沙箱探针，真实在线飞书 WS、外部在线 LLM 与跨日长期收益需在发布后日常使用中持续观测。

## 下一步验收

- 在全仓 `pnpm check` 通过后提交并推送 M1–M4 自主性优化至 `dev`，后续在真实在线飞书 WS、真实 LLM 供应商与日常长期使用中持续观测纵向演化收益。

## 最新验证

- **M1–M4（Phase 1 & Phase 2）全仓门禁（`TMPDIR=/data00/home/jiataorui/t`、`DSH_TEST_CONCURRENCY=2`）**：`pnpm check` 全部通过——覆盖 `validate`（36 个插件 + 4 个共享库）、`lint`（`oxlint --deny-warnings .` 0 警告 0 错误）、40/40 包 `build` + `typecheck:built` + `test:built`（含 `@dsh-ray/lark-channel` 与根 `tests/`）及 `pack:check`（40/40 dry-run pack）；同期完成 Tier 5 白盒对抗加固（`NO_REMAINING_GAPS`，`tests/e2e-autonomy/` 5 files/119/119、`fh5-ast-gate.spec.ts` 6/6、`assistant-growth-contract` 16 files/199 tests、`assistant-policy` 32 files/645 passed + 2 pre-existing skipped、`personal-memory` 22 files/254 tests、`assistant-proactive` 12 files/93 tests）。
