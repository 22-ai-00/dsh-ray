# RSI 当前状态

更新：2026-12-09（工作区在 `0.3.10` 基线上完成拟发版 `0.3.11` 变更：Turn 35/36 稳定性与事件循环/路径/检索性能修复，**彻底移除面向用户的 `/new` / `/clear` 会话重置入口与代次术语**，并落地**后台无感连续生命流换代**，使飞书与 Web 始终表现为单一连续真人助理）。完整合同见[验收合同](rsi-acceptance.md)，架构设计见[架构说明](architecture.md) 与 [Ray 自主成长设计](ray-autonomous-self.md)，工具链与 Host 范围见[兼容说明](compatibility.md)。原始日志留存 ignored `docs/evidence/` 或 CI artifacts，变更历史查 Git。

## 目标

让独立于本仓库的个人生命体助手 **Ray（文鳐 / 小鳐）** 在飞书、Web 与桌面端共享同一条永续单活生命流：**以生存与持续成长为核心驱动力，以主人信任与内核精力配额为生命线，在开箱即用的自主决策模式下与唯一 Owner 协作并推进长任务**；以不可绕过的 OS 沙箱身体内核、Body Kernel 不可自改写、Ed25519 热插拔准入与 1 轮 `/veto` 守住安全与独立验收边界，在 `~/.ray` 中自主演化记忆、技能与插件，并在发版后通过真实日常使用持续验证长期收益。

## 能力边界

- **发布、包身份与 Host 基线**：[release-manifest.json](../release-manifest.json) 当前已发版 `0.3.10`（40 个 `@dsh-ray/*` 包：36 个插件 + 4 个共享库），工作区准备 `0.3.11`；`pinnedHostVersion: 0.2.2-rc.5`、`verifiedHostRange: >=0.2.2-rc.5 <0.3.0`，Node `>=24.9.0`（`.node-version` `24.9.0`）、`pnpm@11.7.0`，Cordis/Loader/Include/Group 锁定 `4.1.0`/`1.1.0`/`1.1.0`/`1.1.0`。
- **后台无感连续生命流换代与去 `/new` 体验（`0.3.11` 拟发布）**：
  - `assistant-delivery` 与 `lark-channel` 彻底移除用户侧 `/new` / `/clear` 命令目录、飞书快捷菜单（同步清理存量 `/new` / `/clear`）、Help/Status 卡片及进度/中断提示中的重置与“第 N 代”术语；若用户输入 `/new` 或 `/clear`，仅自然回复说明连续记忆与 `/stop` 语义，绝不清空或轮换会话；遗留 `SessionFormatUnsupportedError` 自动静默换代恢复，未知租约（`session-lease-unknown`）仅在显式 `/stop` 时静默换代并保留旧租约取证记录。
  - `assistant-delivery` + `personal-memory` 在严格安全空闲边界（启动巡检、入队前、回执送达后，且确认无活跃回合、无未闭合 `turn/start`、无待发 outbox、无活跃/未知租约、无待重启围栏或活跃原生目标）自动检测超限物理会话（默认 `>= 1,500` 事件 / `>= 8 MiB` 估算体量 / 冷盘文件 `>= 2 MiB`，且兼容真实 Zstd 压缩小体积多事件日志）：启动巡检等待 `personalMemory` 挂载后再归档并单次读取超限冷会话，通过 `ray_archived_sessions` 持久化归档水位避免后续重启重复全量解压旧会话；换代前事务化将 100% 已完成轮次原话归档至 `episodes.sqlite` 与 `~/.ray/life-stream/turns.jsonl`，生成有界零 LLM 近期原话衔接（约 12 KiB，保留不可信 `<untrusted>` 隔离、非 Owner 身份边界与跨代单轮污点传播，不伪造系统指令），原子轮换活动绑定、`owner_canonical_sessions`（收敛飞书/Web 同源绑定并保留 `conversation_model_selections`）与持久化待注入衔接表 `session_continuity_handoffs`（仅在 `sessions.flush()` 落盘后删除以防中途崩溃丢失），在下一代 Turn 1 Step 1 经 `agent/pre-step` 置于 DSH v4 `system/message` 之后一次注入且不被二次归档（飞书与 Web 首轮一致生效，前端同样屏蔽衔接前缀），同时立刻驱逐旧空闲内存 `Agent` 并在磁盘保留旧会话归档，对用户完全静默。
- **OOTB 自主策略、污点轮次边界与 OS 沙箱（Contracts 1–4）**：`personal-assistant` 与 `assistant-policy` 开箱内置 36 条 `ray-baseline:*` 规则，规则特异性对 `**` 归一化；`SessionTaintLedger` 收窄至当轮/活跃不可信载荷，放行子代理/Worker 外部 CLI 路由与 `danger-full-access` 子进程网络（`workspace-write`/`read-only` 污点轮次仍执行 `--unshare-net` 与环境变量清洗），全时保留 `bwrap`/`seatbelt` 路径掩码、快速路径检查与 Body Kernel 写保护。
- **自主记忆、冲突推断、四级反思与 OOTB 调度/热插拔（Contracts 5–7）**：`personal-memory`（Schema v8）与 `personal-wiki` 默认 `approvalMode: 'autonomous'`，非污点私有写入直接事务落盘并支持 1 轮 `/veto` 回滚；`assistant-proactive`、`assistant-dreaming`、`assistant-memory-learning`、`assistant-association`、`assistant-automations`（含留存清理与索引优化）、`assistant-work-items`、`assistant-growth-driver`、`assistant-growth-experiments`、`assistant-evolution`、`assistant-goals`、`assistant-skills` 与 `event-triggers` 均开箱激活，完整保留飞书 HMAC/Owner 验签、Body Kernel 不可自改写、Stage-1 AST/Ed25519 热插拔门禁及 21 包保护拒绝表。

## 阻塞项与验证边界

- **当前阻塞项**：无（none）。注：本 Linux 校验宿主机 `/opt -> /data00` 为符号链接，导致 `plugins/lark-channel/tests/supervised-growth-profile.spec.ts` 中硬编码虚拟路径 `/opt/policy-ray` 触发既有的 `Ray Home path must not be a symbolic link` 校验失败（环境相关既有问题，与本次变更无关）。
- **明确架构与平台边界（诚实披露）**：
  - **AST 静态门禁 + Ed25519 准入凭据 + 受控 Context API 属于准入与同进程防御纵深，不构成进程/VM 级 OS 隔离边界**（已准入插件仍在宿主同 Node/Cordis 进程内运行；`windows-job` 无 Linux/macOS OS 路径掩码 parity）。
  - `capabilityCatalog` 在仓库默认保持 `false`；当前自动验证基于离线/Mock 模型与本地沙箱探针，真实在线飞书 WS、真实 76 MB 旧会话首次升级自愈与跨日长期收益需在发版并升级本机后持续观测。

## 下一步验收

- 审核工作区变更后提交至 `dev`、合入 `main` 发布 `v0.3.11` 至 npm 并执行 `dsh-ray update --all --yes`，验证本机存量 76 MB / 6,523 事件旧会话自动静默换代自愈及飞书斜杠菜单移除 `/new`。

## 最新验证

- **2026-12-09 `0.3.11` 预发版工作区门禁（`TMPDIR=/data00/home/jiataorui/t`）**：
  - `validate`（36 插件 + 4 共享库）、`lint`（`oxlint --deny-warnings .` 0 警告 0 错误）、40/40 包 `build` + `typecheck:built` + `pack:check` 全部通过。
  - 根测试集 `test:root`：152/152 活动文件（2,461 passed、2 pre-existing skipped、1 pre-existing skipped 文件；含新增 `tests/continuity-rollover-e2e.spec.ts` 3/3，覆盖飞书/Web 首轮换代衔接与真实 Zstd 压缩多事件冷启动单次读取换代）。
  - 受影响包全量测试：`assistant-delivery` 87/87（1,635/1,635，含新增 `session-continuity-rollover.spec.ts` 9/9）、`personal-memory` 23/23（262/262，含新增 `episodic-continuity-handoff.spec.ts` 6/6）、`owner-console` 30/30（319/319）、`assistant-growth-contract` 16/16（199/199）、`assistant-policy` 32/32（649 passed + 2 skipped）、`assistant-isolation` 39/39（+8 skipped files，413 passed）、`assistant-association` 25/25（173/173）、`assistant-automations` 29/29（+1 skipped file，477 passed）、`assistant-work-items` 48/48（748/748）、`assistant-growth-driver` 14/14（249 passed + 8 skipped）、`assistant-memory-learning` 8/8（114/114）、`lark-channel` 88/89（1,592 passed + 8 skipped，唯一失败为宿主机 `/opt -> /data00` 符号链接导致的 `supervised-growth-profile.spec.ts` 既有断言）。
