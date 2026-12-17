# RSI 当前状态

更新：2026-12-17（工作区在 `0.3.20` 基线上拟发版 `0.3.21`：修复 `assistant-isolation` host-kernel isolation 把可信 macOS Computer Use 原生 helper（`dsh-cua-native --ensure-shared`）启动也包进 seatbelt，导致 `/tmp/dsh-cua-<uid>` 锁文件 EPERM、`NATIVE_IO` 使 CUA 不可用；改为精确匹配该 helper argv 时免 wrap。上一版 `0.3.20`：修复 DSH `0.3.0-rc.3`/Cordis 4.2 下 `owner-console` 浏览器端未声明 `uiSession.sessionStatus` inject 就通过 `ctx.get('uiSession').sessionStatus` 读取而抛 `cannot get property "uiSession.sessionStatus" without inject`（文鳐入口与面板注册失败、无法打开）的问题，改用 inject-free 的 `ctx.get('uiSession.sessionStatus')` 并补真实 Cordis 回归测试；保持 DSH 内核 `0.3.0-rc.2` + Cordis `4.2.0` + Loader/Include/Group `1.2.0` + Node `>=24.22.3` 基线，校准 `agy-agent` 步前字节预算与 `TIGHT` Schema/技能目录/PTC 无损压缩协同，改为优先单次渐进收紧历史工具结果并按步数保护近期步骤与未读尾部工具结果，消除单轮失忆循环、递归 `episode_recall` 与 `max_chars` 静默截断）。完整合同见[验收合同](rsi-acceptance.md)，架构设计见[架构说明](architecture.md) 与 [Ray 自主成长设计](ray-autonomous-self.md)，工具链与 Host 范围见[兼容说明](compatibility.md)。原始日志留存 ignored `docs/evidence/` 或 CI artifacts，变更历史查 Git。

## 目标

让独立于本仓库的个人生命体助手 **Ray（文鳐 / 小鳐）** 在飞书、Web 与桌面端共享同一条永续单活生命流：**以生存与持续成长为核心驱动力，以主人信任与内核精力配额为生命线，在开箱即用的自主决策模式下与唯一 Owner 协作并推进长任务**；以不可绕过的 OS 沙箱身体内核、Body Kernel 不可自改写、Ed25519 热插拔准入与 1 轮 `/veto` 守住安全与独立验收边界，在 `~/.ray` 中自主演化记忆、技能与插件，并在发版后通过真实日常使用持续验证长期收益。

## 能力边界

- **发布、包身份与 Host 基线**：[release-manifest.json](../release-manifest.json) 40 个 `@dsh-ray/*` 包（36 个插件 + 4 个共享库）已发版基线 `0.3.20`、拟发版 `0.3.21`；Host 基线锁定 `pinnedHostVersion: 0.3.0-rc.2`、`verifiedHostRange: >=0.3.0-rc.2 <0.4.0`，Node `>=24.22.3`（`.node-version` `24.22.3`）、`pnpm@11.7.0`，Cordis/Loader/Include/Group/Schemastery 锁定 `4.2.0`/`1.2.0`/`1.2.0`/`1.2.0`/`3.20.0`。
- **DSH `0.3.0-rc.2` & Cordis `4.2.0` 全仓适配（`0.3.16` 基线）**：
  - 工具与会话拆分：全部插件/共享库运行于 `@deepseek-ai/dsh-tool-registry-native` / `@deepseek-ai/dsh-tool-registry-ptc`（`setRoot` / `getAll` / `include` / `ToolStep.capture`）、`@deepseek-ai/dsh-session-store` / `@deepseek-ai/dsh-session-data` / `@deepseek-ai/dsh-session-data-persisted` 与 `SessionProjectionRegistry` 依赖图，保留零工具/allowlist 策略根对 `tools/pre-execute` 与 `tools.guard` 的拦截语义及 PTC 下注册工具可见性。
  - Cordis `4.2.0` & Include `1.2.0`：适配 `symbols.root`、`symbols.resolveIntercept`/`mergeIntercept`（含 `ray-stateful-hotplug` `ScopedHotplugContext` 安全拦截解析）、`parseEntryYaml`/`stringifyEntryYaml`（兼容旧 `0.2` Host `js-yaml` 回退）、`SystemPrompt` `AssembledSection.order` 序列化约束、`dsh-compaction-basic` 0.3 摘要提示词契约，以及 E2E/重启监督器对 `0.3.x` Host 版本校验。
- **外部 ACP 隔离登录、启动告警容错与目录诊断（`0.3.17`）**：`traex-acp-provider` 的 `AcpJsonRpcGuard` 容忍 `session/new` 响应前同 `sessionId` 的合法 `session/update` 通知并静默丢弃启动告警分片（保持请求前、冲突/不匹配 `sessionId` 与终态后 fail-closed），将无凭据目录刷新 `outcome=...` 诊断路由至 `onCatalogDiagnostic`；在 Linux `bwrap` 隔离下继续无条件剥离宿主 `DBUS_SESSION_BUS_ADDRESS`/`XDG_RUNTIME_DIR` 并掩蔽 `/run/user/<uid>/{bus,systemd}`，仅当 `backend === 'agy'` 且常规文件 `~/.gemini/antigravity-cli/antigravity-oauth-token-unified` 与 `~/.gemini/antigravity-unified-session` 同时存在、而 `antigravity-oauth-token-unified-session` 缺失时注入不可达的 `DBUS_SESSION_BUS_ADDRESS=unix:path=/proc/nonexistent`，保留统一文件令牌登录路径。
- **自动字节预算上下文治理、防步间失忆与按需工具输出回读（`0.3.18` → `0.3.19`）**：`personal-memory` 协调 DSH 0.3 隔离 preset 内的 `compaction` / `toolResultPruner`（`agentPresets.serviceFor` + `agent-preset/selected`），在 `agent/pre-step` 按 `TIGHT` 工具 Schema、技能目录与 PTC 无损压缩精确预算动态裁剪（步中先折叠首步自动召回，单次渐进收紧历史工具输出并保护挂在合成消息前的未读尾部工具批，按 `retainRecentSteps` 保护多步工作记忆与最新 `runtime-context`/`skill-catalog` 屏障），在 `agent/request-error` 执行分级多轮无 LLM 溢出恢复；检查点过滤元回查工具并携带目标摘要（最多 16 项），`episode_recall({ event_seq })` 支持透明解包递归链路并将单页上限提升至 `8192`（返回 `returnedChars`/`maxCharsLimit`/`clamped` 且在工具前 80 字符标明上限）；`traex-acp-provider` 去重旧 `time-context`/`ray-episodic/recall` 快照并保留超紧工具 Schema 兜底；过滤 `episodes.sqlite` 历史合成行并移除 `/compact` 手动提示。
- **连续生命流、OOTB 自主策略与 OS 沙箱（Contracts 1–7）**：飞书与 Web 共享单活连续生命流并支持后台无感换代归档；外部 ACP 抗中断与 Owner 私聊双盲凭据卡片已在 `0.3.15` 基线中保持完整；`personal-assistant`、`assistant-policy`、`personal-memory`、`personal-wiki` 及主动/做梦/联想/学习/演化/热插拔组件均开箱激活，保留 Body Kernel 不可自改写、Ed25519 热插拔门禁与 1 轮 `/veto`。

## 阻塞项与验证边界

- **当前阻塞项**：无（none）。
- **明确架构与平台边界（诚实披露）**：
  - **AST 静态门禁 + Ed25519 准入凭据 + 受控 Context API 属于准入与同进程防御纵深，不构成进程/VM 级 OS 隔离边界**（已准入插件仍在宿主同 Node/Cordis 进程内运行；`windows-job` 无 Linux/macOS OS 路径掩码 parity）。
  - `capabilityCatalog` 在仓库默认保持 `false`；自动验证基于离线/Mock 与真实 `g3` Turn 9 / Turn 11 日志回放，发版 `0.3.21` 并升级本机 `desktop` 后的真实多步耗时与飞书/ACP 长期稳定性持续观测。

## 下一步验收

- 在 `dev` 与 `main` 通过全量 `pnpm check` 及跨平台 `ci.yml` 门禁，发布 `v0.3.21` 至 npm 并升级本机 `desktop` profile，确认 CUA（Computer Use）冷启动恢复可用且文鳐入口保持可打开。

## 最新验证

- **2026-12-17 `0.3.21` host-kernel isolation 豁免可信 CUA native helper**：新增 `isCuaNativeHelperSpawn` 精确匹配（darwin、8 元组、64 hex runtime-key、`/tmp/dsh-cua-<uid>`、helper 路径三种正规位置）与 2 个回归测试（真实 argv 正例；裸名/仿冒路径/`--serve`/错误目录/截断 key 等负例），assistant-isolation `tsc`/`build`/`oxlint` 通过。真机验证：绕过 wrapper 后 `cuaAccess.systemStatus()` 返回 `accessibility:true`、`screenRecording:true`（冷启动亦通过）。
- **2026-12-17 `0.3.20` owner-console 客户端 inject 修复**：新增真实 Cordis Context + Service fixture 回归测试（旧读法抛 `cannot get property "uiSession.sessionStatus" without inject`，helper 正常、缺 service 返回 undefined），owner-console 2/2 通过；该包 `tsc --noEmit`、`oxlint --deny-warnings`、工作区 `validate` 与全仓 oxlint 通过。
- **2026-12-16 `0.3.19` 步前预算校准与防步间失忆修复验证（`TMPDIR=/data00/home/jiataorui/t`）**：
  - 真实 `g3` Turn 9 Step 6 回放（原 `318,623 B > 184,320 B`）：压至 `157,419 B <= 184,320 B`、保留 5 步且 `boundEarlier=false`。
  - 真实 `g3` Turn 11 81 步全量回放（原 24m 53s / 60 次单轮折叠 / 0 步可见 3+ 步）：`overflows=0`、`boundEarlier=0`、`maxWire=172,891 B`、78–79/81 步保留 3+ 步工作记忆、`metaInCheckpoints=0`、`rcShadows=0`、`maxDoubleReplInOneStep=1`。
  - 定向与工作区检查：`validate`（40/40）、`lint`（2,192 文件 0 警告 0 错误）、全仓 40 包 `build` / `typecheck`、`@dsh-ray/personal-memory`（23/23 文件、272/272 用例）与 `@dsh-ray/traex-acp-provider`（10/10 文件、285/285 用例）全绿，随后执行完整 `pnpm check` 与跨平台 `ci.yml` 门禁。
