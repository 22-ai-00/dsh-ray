# RSI 当前状态

更新：2026-12-05（**FH1–FH5 及 MCP** 已在 `dev` 完成离线实现与 R6 收敛加固：含 FH1 沙箱与信任分层、FH2 提示词减负、FH3 能力目录试点、FH4a Git 环境清洗、FH4b Shell `tools/post-execute` 截断、FH4c `codex-direct` 重试、`MCP` 接入目录，以及 FH5 插件可信准入/AST 静态门禁/受控替代 API/Cordis `Service`/`Fiber`/`effect`/`Event`/内建服务门面加固/四层目标与收敛文档，待独立 R6 审校及终审全仓 `pnpm check` 门禁）。完整合同见[验收合同](rsi-acceptance.md)，架构设计与收敛路线见[架构说明](architecture.md) 与 [Ray 自主成长设计](ray-autonomous-self.md)，工具链与 Host 范围见[兼容说明](compatibility.md)。原始日志留存 ignored `docs/evidence/` 或 CI artifacts，变更历史查 Git。

## 目标

让独立于本仓库的个人生命体助手 **Ray（文鳐 / 小鳐）** 在飞书、Web 与桌面端共享同一条永续单活生命流：**核心本质是为了自身生存与持续成长，以主人信任与内核精力配额作为生命线，主动协助唯一 Owner 完成对应诉求并自主推进长任务**；以不可绕过的 OS 沙箱身体内核与插件可信准入机制守住授权、预算与外部独立验收边界，依托无损情景记忆、四级反思与点子池在 `~/.ray` 中开放演化技能与热插拔插件（1 轮 `/veto` 可立即回滚），发版后在真实普通使用中持续验证长期收益。

## 能力边界

- **发布、包身份与 Host 基线**：[release-manifest.json](../release-manifest.json) 记录 `0.3.6`（40 个 `@dsh-ray/*` 包：36 个插件 + 4 个共享库），`pinnedHostVersion: 0.2.2-rc.5`、`verifiedHostRange: >=0.2.2-rc.5 <0.3.0`，Node `>=24.9.0`（`.node-version` `24.9.0`）、`pnpm@11.7.0`，Cordis/Loader/Include/Group 锁定 `4.1.0`/`1.1.0`/`1.1.0`/`1.1.0`。
- **FH1 真实降权沙箱与四级信任边界**：OS 沙箱全时默认开启（Linux `bwrap --ro-bind / /`、macOS `seatbelt`，Windows `windows-job` 无 OS 路径掩码 parity），`installRayHostKernelIsolation` 经 Cordis `symbols.original` 幂等解包防双重 `bwrap`，统一屏蔽掩码（`resolveUnifiedDenyPaths` 已覆盖 `<rayHome>/state/assistant-verifier/hotplug-admission.ed25519.key` 与 `<rayHome>/state/plugins`）+ `--clearenv` + 沙箱缓存隔离；Owner `<data>` 保持 untainted，外部来源触发单调会话级 taint 与 `boundWorkspace` 写入边界，高风险 `action_*` / 外部编码 CLI / 外部权限 MCP 工具强制经过 Policy `tool.execute` 审批与 Web/Lark 单次确认。
- **FH2 / FH3 / FH4 / MCP 基线能力**：主系统提示词与状态注入基线门禁（`tests/fh2-prompt-baseline.spec.ts`）、默认关闭的 `capabilityCatalog` 按需目录（仅在 `addition-only` / `in-history` 路由生效，含 `assistant-evaluation` A/B 门禁与 `/veto`）、全仓 Git `GIT_*` 清洗（FH4a）、Shell `tools/post-execute` 有界头尾截断（FH4b）、`codex-direct` `structuredClone` 400 自愈与 `llm/stream` `deepFreeze` 契约（FH4c），以及 Host MCP 工具/指令按需目录化与独立凭证隔离（MCP）均已就绪。
- **FH5 插件可信准入、AST 静态门禁与受控替代 API**：
  - 将热插拔准入拆分为 **构件完整性**、**独立验收凭据**（`assistant-verifier` 使用 `0o600` / `O_NOFOLLOW` Ed25519 私钥签发，绑定 immutable artifact、`node_modules` 依赖摘要、声明权限、AST 摘要与验收合同；普通对话默认 `profiles: []` / `requireAcceptance: false` 保持不阻塞）与 **运行时权限**（收紧 `wrapHotplugCatalogContext` 门面：`wrapProvidedHotplugService` + 统一 `performScopedProvide` + `wrapEventArgForDispatch` 无预读无条件包裹，屏蔽 `symbols.tracker`/`symbols.shadow`、递归收敛返回值与 getter 描述符、守卫 `symbols.filter` 与伪造 `cordis.is`，彻底阻断 `Service` `createShadow` / getter-flip 逃逸与 `this.ctx.rayPluginState` 崩溃、`ctx.effect` 绑定 `this === scopedProxy`、`wrapScopedFiberHandle` 隐藏 `ctx.plugin`/`ctx.inject` 句柄内部字段、`extend`/`isolate`/`intercept` 递归包裹、按权限过滤 `symbols.isolate`/`symbols.intercept` 及 `ctx.isolate(name, label)` 外来 symbol 防护、全代理 `getOwnPropertyDescriptor`/`ownKeys`/`has` 拦截、`CORDIS_EVENT_METHOD_NAMES` 拦截 `internal/*`/`toString`/`thisArg[symbols.filter]`/事件 tracker 参数，以及 `PROTECTED_CORDIS_BUILTIN_SERVICES`、`plugin.inject` 与 `PROTECTED_CANONICAL_HOST_ONLY_SERVICES` 校验）。
  - 编译/Stage 与准入/冷恢复统一走 `verifyAdmissionForLiveMount`；缺失/跨机外源凭据或历史旧记录进入 `'quarantined'`（禁止静默重签，仅允许显式 `ray_plugin_reverify` / `reverifyQuarantinedPlugin`）；无 `assistantVerifier` 仅限 Stage 1 隔离试用，不得晋升宿主 live。
  - `inspectPluginAstSafety` 覆盖编译入口与全部运行时 `.ts`/`.tsx`/`.mts`/`.cts`/`.js`/`.mjs`/`.cjs`/`.jsx`/`.d.ts`（禁用 `node:child_process`、`node:fs` 写操作、URL/越界模块协议、动态 `import()`/`require()`/`eval()`/`Function`/`.constructor`/`with`、`process.env`/裸 `process`、`globalThis`/`global`/`window`/`Reflect` 及未局部遮蔽 `self`、`Object.getOwnPropertyDescriptor`/`Object.getOwnPropertyDescriptors`/`Object.setPrototypeOf` 及解构/别名 `Object.getPrototypeOf`、静态字符串与内联数组字面量拼接绕过及解构/条件/逻辑可调用对象动态下标、`verifyTrial`/`verifyLive`、未声明 Host API 与 `/// <reference>`），配合契约对齐的受控替代 API（`ctx.subprocess.spawn`/`spawnTerminal`、`ctx.shell.resolve`/`execute` 经 FH1 沙箱包装；`ctx.rayPluginState` 受 `<rayHome>/state/plugins/<slug>/` 配额、`0o700`/`0o600` 与 `O_NOFOLLOW` 约束）。
  - 四层收敛目标架构（Body Kernel / Spine / Capability Catalog / Ray Home Growth）、R6 树实测基线度量、4 套任务 / 6 套记忆 / 7 套成长重叠子系统与 21 个 `>= 3,000` LOC 巨型文件清点已写入 [架构说明](architecture.md)（实际模块收敛作为后续独立工程推进）。
- **既有能力基线（R1–R5 / M5B / WP04–WP22 / `7c170518`）**：脱离仓库独立 `~/.ray` 与热插拔、独立留出验收、开放成长与 `/veto`、无损情景记忆（`Pair 19`）、热重载排空、Desktop 会话租约与 TraeX ACP `184_320`-byte 压缩完整保留。

## 阻塞项与验证边界

- **当前阻塞项**：无（`none`）。
- **明确架构与平台边界（诚实披露）**：
  - **AST 静态门禁 + Ed25519 准入凭据 + 受控 Context API 属于准入与同进程防御纵深，不构成进程/VM 级 OS 隔离边界**（已准入插件仍在宿主同 Node/Cordis 进程内运行；Linux 多 UID 隔离仅作为未来可选 root 加固项，不作为跨平台强制前提）。
  - `capabilityCatalog` 在仓库默认保持 `false`；当前自动验证均基于离线/Mock 模型与本地适配层探测，真实在线飞书 WS、外部在线 LLM 与已登录外部 CLI 不纳入自动单测，纵向收益需发版后持续观测。

## 下一步验收

- **Step 6 R6 审校与终审 `pnpm check` → Step 7 `v0.3.7` 发布**：由独立 R6 审校门禁通过并运行一次全仓 `TMPDIR=/data00/home/jiataorui/t DSH_TEST_CONCURRENCY=2 pnpm check` 后提交推送 `dev`，再按 [发版指南](releasing.md) 顺延版本号发版。

## 最新验证

- **FH5 R6 包级、根级定向回归与隔离产物验证（`TMPDIR=/data00/home/jiataorui/t`、`DSH_TEST_CONCURRENCY=2`，0 外部 API/MCP 调用）**：`assistant-growth-contract`、`assistant-isolation`、`cli`、`assistant-verifier`、`assistant-policy`、`plugin-control-plane` 编译/类型检查/全量单测、全仓 `oxlint --deny-warnings .`（0 警告）、`pnpm run validate`、根级兼容/热插拔/传授包/FH1 渗透测试、E2E `tier1`–`tier4` 及编译产物 `lib/` 实机 `bwrap` + `Service`/`ctx.effect`/`symbols.filter`/getter-flip `[symbols.tracker]`/Cordis 内建服务阻断自检均通过（全仓 `pnpm check` 留待 Challenger R6 `APPROVE` 与 Auditor R6 `CLEAN` 后由 R6 审校终审执行）。
