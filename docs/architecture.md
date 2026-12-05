# 仓库架构

涉及插件生命周期、注入、配置、资源归属或重载时，须同时遵守 [Cordis runtime contracts](cordis-runtime-contracts.md)。

## 为什么采用多包仓库

DSH 当前把可安装插件定义为 profile bundle：包的 `dsh.bundle.patch` 指向一个 patch 层，用户通过 `dsh plugin --profile <name> add <package>` 安装后，该层进入 profile 的有序 bundle 列表。由此，本仓库以“一个用户可启用能力对应一个 npm 包”为发布边界。

这一边界带来三个结果：

- 插件可以独立安装、回滚和审计；当前仓库级 release 会统一推进所有包的版本。
- 每个插件保持独立 npm 包边界，但一次整体发版仍会校验并发布全部包；中途失败按下文的同 tag 重试协议恢复。
- 共享实现可以进入 `packages/*`，但共享库没有 `dsh.bundle`，不会意外激活。

## 层次

```text
DSH profile
  -> 已安装 bundle 的 cordis.patch.yml
    -> plugins/<name> 的 Host/Cordis 入口
      -> 可选 packages/<name> 共享库
      -> 可选 Web client 入口
```

`plugins/*` 是产品层，`packages/*` 是复用层，`templates/plugin` 和 `scripts/*` 是工程层。根脚本只负责编排，不包含插件业务逻辑。

## 插件包最小契约

每个插件至少包含：

```text
plugins/<name>/
  src/index.ts
  src/version.ts
  tests/index.spec.ts
  package.json
  cordis.patch.yml
  tsconfig.json
  tsconfig.build.json
  README.md
  LICENSE
```

`package.json` 的 `dsh.bundle.patch`、`files` 和 `exports` 必须覆盖 patch 与构建产物。`cordis.patch.yml` 使用稳定 `id`，并通过发布后的包名挂载入口；加载顺序由 Cordis service injection 决定，而不是 YAML 行序。

## Host 与 Web 双端插件

普通插件只有 Node/Host 入口。需要改动 Web UI 时，一个包通常同时拥有 Host 与 browser 两半：Host 提供数据/Typert RPC，browser 入口通过 `dsh.client` 声明 `platform: web` 和依赖边，并从 `exports["./client"]` 发布预构建客户端产物（如 `owner-console` 产出 `./lib/client.js`，注册 `sidebar.panellist` / `main` 与 DSH 原生左栏设置槽位 `settings.section`、`settings.section.icon`、`settings.general.item`、`settings.models.footer`、`settings.models.provider-card` 及 `plugins.bundle.config`）。

双端模板尚未固化，因为它依赖具体 UI slot 和 Host contract。创建这类插件时应先在当前 DSH `0.2.2-rc.5` 源码中确认 client module manifest、目标 slot/service 及构建产物，再把可复用形态提炼成新模板，而不是扩张基础 Host 模板。

Web owner 适配通过内存 `EntryTree` 将宿主 Session Controller 的 client 元数据与 owner-scoped 的 Host 包装绑定，只在浏览器加载同源原生 client，不复制旧版 Session 协议；子树由 Cordis effect 释放，不回写 profile 或 `node_modules`。

此外，跨插件纯契约库放在 `packages/*`（如 `assistant-growth-contract`、`task-acceptance-contract`、`llm-route-capabilities`、`cli`（`@dsh-ray/cli`）），而 `assistant-dreaming`、`assistant-association` 等需要感知兄弟能力但不必强制装入的插件通过**可选 `peerDependencies`** 接入，保证独立包边界不被拉链锁定。

## 分发

本地开发可以把 `plugins/<name>` 目录链接进 profile。`--local --scenario supervised` 则从冻结的已提交 HEAD 构建独立 tarball，将选定插件及其运行依赖安装到 profile 内；协调器复用同一批制品。共享库作为依赖安装，不作为 bundle 启用。正式分发以独立 npm 包或预构建 tarball 为准。Git package 安装以仓库根为包边界，不适合作为多插件子目录的默认分发方式。

仓库级发布采用统一版本号（`release-manifest.json` 账本 + `vX.Y.Z` 不可变 tag 驱动的 `.github/workflows/release.yml`），在发布前以 `pnpm` 转换 workspace `catalog:` 依赖并执行 fail-closed 一致性核验；发布与记录权限隔离，失败按同 tag 重试或 `release:supersede` 推进，发布后须逐包核对 npm 读回。完整发布协议、TOCTOU 约束与凭据要求以[发版指南](releasing.md)为单一权威说明。

## v0.3.0 自主自我与单活生命流架构

自 `v0.3.0` 起，系统在保留多包 bundle 与独立发布边界的前提下，完整接入了脱离本仓库运行的 **Ray 自主成长底座**：

- **独立 Ray Home（`~/.ray`）与开放式自进化**：`packages/assistant-growth-contract/src/ray-home.ts`、`packages/cli/src/ray-home.ts` 与 `assistant-policy` 默认自动初始化 `<rayHome>`，脱离旧 `$DSH_HOME/rsi-sources` 静态仓布局；`plugin-control-plane` 内置 `ray-hotplug-compiler` 在无仓库环境直接编译 `<rayHome>/plugins` TypeScript 候选并在冷重启时经 `hotplug.sqlite` 校验摘要与 `[iff]` 恢复；`assistant-skills` / `assistant-evolution` 直接在 `<rayHome>` 自主演进并以 1 轮 `/veto` 快速回滚。
- **不可绕过 OS 沙箱身体内核与 Owner 隔离**：`assistant-isolation`（`host-kernel-isolation.ts`）与 `assistant-policy`（`isolated-plugin-trial.ts`）在 OS/进程边界隔离 `kernel/kernel.json`、`energy/energy.sqlite*` 与凭据，拒绝伪造自证（`RAY_SELF_ATTESTATION_REJECTED`），且 `isRayOwnedSession` 严格校验 `role === 'owner'`，阻断非 owner `linked`、`subagent` 与记忆提取后台访问成长写入与情景原文。
- **零割裂单活会话与热重载防护**：`assistant-delivery` 经 `OwnerCanonicalSession` 将飞书、Web 与桌面端收敛为唯一规范活跃会话并迁移历史会话；`RayWorkerTicketRuntime` 统一执行并发上限与 `RayEnergyRuntime` 精力账本，并用 `ticket_handback` 唤醒前台重路由；在 Cordis 热重载或停机卸载时，`shutdownGraceMs` 提供有界在途优雅排空并精准结算 `service-reload-interrupted` / `config-reload-interrupted`，同时由 `personal-assistant`（`requiresAssistantPolicyRestart`）收敛无害策略更新引起的级联重启半径。
- **无损情景记忆**：`personal-memory`（`RayEpisodicRuntime`）抑制有损摘要压缩并执行语义与 FTS5/CJK 原文召回（含 `taught-memories.jsonl` / `reflections/taught.jsonl` 教学消费）。

## 持续目标上下文

`assistant-goals` 是独立、可移除的业务 bundle，复用 DSH 原生 `goals` 与 `assistant-automations`（不复制 AgentLoop、调度器或 goal 状态机）：仅在真实 Delivery owner 当前人类 turn 创建目标时绑定不可变 owner lineage、scope（workspace/preset/principal）与目标原文；业务 focus 存在私有 SQLite，原生 `complete` 仅表示待验收，只有绑定当前定义与实际执行的独立验收才能确认 `achieved`。目标累计预算与可选后台唤醒由私有 `.budgets` / `Session lease` 排他门及 Automations Host executor 串行化，过期或 `unknown` 不自动重放。

### 自主协同与成长管线

日常闭环沿单向来源与锁序流转，全部可独立启停并保持未知不重放与撤回失效：

- **入站、热重载防护与主动跟进（`assistant-work-items` / `assistant-proactive` / `assistant-delivery`）**：Delivery 通过 `OwnerCanonicalSession` 同步三端单一活跃会话，区分热重载优雅排空、中断自研变更摘要及 `ACP_PROTOCOL_ERROR`/`TraeX ACP` 失败码并脱敏进度反馈；WorkItems 与 Goals 统一经 `RayWorkerTicketRuntime` 受控执行、支持并发唤醒与 `ticket_handback`；Proactive 将对话联想、Dreaming 与事件信号汇入 `ideas.sqlite` 点子池，经四级反思、自由精力 `silent_explore` 与三维主动策略协同推进。
- **记忆与经验学习（`assistant-memory-learning` / `personal-memory`）**：`RayEpisodicRuntime` 保留完整原文生命流并自动语义召回情景及传授包经验；在三份独立签名授权齐备后通过 canonical 游标提取前台或 WorkItem 经验，并在查询与模型组装边界按当前 owner 实时复核/隐藏已撤回条目。
- **联想记忆层（`assistant-association`）**：通过可选 `peerDependencies` 聚合 `personal-memory`、`assistant-goals`、`assistant-work-items`、`assistant-automations`、`personal-wiki`、`assistant-skills`、`event-triggers`、`assistant-dreaming` 与任务片段，在本地 SQLite（Schema v4）与进程内存双缓冲索引上执行 ≤5ms 同步联想召回（`<association>` 与 `assoc_read(id)`），支持撤回级联、10–15% 密封留出、Hebbian 更新与 WP22 参数自调参。
- **做梦奇想与开放成长驱动（`assistant-dreaming` / `assistant-growth-driver` / `assistant-growth-contract`）**：`assistant-dreaming` 在 6 项前提齐备后默认自动激活，经确定性 HMAC 抽签与空闲/冷启动门生成奇想直通统一点子池；配合 `assistant-growth-driver`、`assistant-skills`、`assistant-evolution` 与独立无自证 `assistant-verifier` 在 `<rayHome>` 自主演化、留出验收、热加载及 1 轮 `/veto` 回退，全部接入 11 类 `RayGrowthEventCategory` 内核遥测。
- **多 ACP 编码 Agent 与控制台（`traex-acp-provider` / `owner-console`）**：同时提供 `traex-agent` 与 Antigravity `agy-agent` 本机 ACP 接入并支持配置热重载；`owner-console` 聚合各插件的脱敏健康与概览（经 `assistant-health` / 服务读写端），写入全部走 Host `settings`/`pluginManager` 或受授权服务方法，浏览器端不持密钥、不发模型请求。

## 离线隔离执行与独立验收

`assistant-isolation` 作为独立 bundle 接入原生 ToolRuntime 与 Host `ctx.subprocess` / `ctx.shell` 包装层，Host 仍拥有 AgentLoop、Delivery owner、Policy 与 SQLite 授权账本：支持跨平台 `backend: 'auto' | 'linux-native' | 'macos-seatbelt' | 'windows-job'`（Linux 使用 bubblewrap、user/mount/PID/network namespace、tmpfs 与已委派 cgroup v1 控制器或统一 cgroup v2 子树，Docker 后端已移除，旧账本只读留存；macOS 使用 `sandbox-exec` seatbelt 只读根 + 可写根 + 同一份遮蔽清单；Windows 使用 Win32 Job Object 与环境变量白名单清理，但**不具备** Linux/macOS 同等 OS 文件系统路径掩码与端口级防火墙）。每条 Isolation grant 精确绑定 owner lineage、scope、期限与有限次数/时长，按 `unknown` 保留资源占位、不自动重放。按能力与网络执行实际入口分为三层：**Tier 1 本地执行**（原生文件/工作区工具与受 OS 只读根/可写根/统一遮蔽清单约束的 Shell/子进程，其中非污染回合 Shell 出站联网属于主人授权的本地执行、**不经过** broker）、**Tier 2 受限只读取数**（`web_search` / `web_fetch` 与 `web-learning-runner` 只读网页抓取，无工作区/Ray Home 写权限）与**Tier 3 需授权外部操作**（`assistant-actions` `dsh-actions-broker` 代理 `action_*`、对外消息投递、外部编码/ACP Agent CLI 委托及带外部权限的 MCP 工具）；自创插件仅在通过 FH5 独立 Ed25519 准入回执、AST 静态门禁与受控 Cordis Context 门面后方能热加载至活宿主进程（未准入/隔离期候选仍仅在 Stage 1 OS 隔离试用子进程执行）。

`assistant-verifier`、`assistant-goals`、`assistant-skills` 与 `plugin-control-plane` 通过共享非激活契约库（`task-acceptance-contract`、`assistant-growth-contract`）解耦：候选源码在无网离线环境构造，独立评测/回归使用私有 held-out 用例与冻结父基线比对；动态采用的新工具、技能与有限修订（`creationCapabilities.retention` / Control Plane 签名证书与物理回退）均保留独立创建/审查/采用账本，详见各包 README 与 [Control Plane 有限试用合同](bounded-live-adoption.md)。

## 受限外部提交 broker

`assistant-actions` 将 Cordis Host facade 与独立守护进程 `dsh-actions-broker` 分离：`external-unix-v1` 模式经角色分离、双向 Ed25519 签名与 Linux `SO_PEERCRED` 校验的 action/admin Unix sockets 通信，GitHub 凭据与动作账本由 broker 独占（Host 与模型均不接触 token）；支持 expected-head commit、有限 repository/branch/file 检视及经独立 `verifiedDelivery` 验收后的 PR 提交，并在发送窗口发生未知结果时保守记为 `unknown`、禁止重放（`embedded-compat` 保留兼容回滚路径）。

## 固定模型路由的目标预算

`assistant-deepseek-budget` 持有独立的 `deepseek-goal-metered` provider 与保守输入预留计量器（不改变其他普通模型路由），面向有限 Goals 回合执行按次/输出/时长限制；Web 场景下由 `assistant-web-owner` 的离线 `--goal-admission` 编译私有任务规格与固定路由绑定，并保留与原生 Session/UI 模型选择一致的运行前核对。

## Ray 四层目标架构与可信热插拔准入（FH5）

### 四层目标架构（Target 4-Layer Architecture）

| Layer | Boundary | Components | Mutability / Hot-Swap |
| --- | --- | --- | --- |
| **1. Body Kernel** | 主人独占不可变底座（Ray 可提案、绝不可自改） | Owner precedence & 1-turn `/veto`、`assistant-policy`、`assistant-verifier`、`assistant-isolation`、`credentials-keychain`、`assistant-actions`、`<rayHome>/{kernel,energy,credentials}/` 及 `state/assistant-verifier/hotplug-admission.ed25519.key` | **不可热插拔 / 非 OS 权限不得绕过** |
| **2. Spine Core Services** | 宿主核心脊髓运行时 | `assistant-delivery`、`assistant-work-items`、`plugin-control-plane` 宿主准入/回滚引擎、Cordis Host 生命周期 | **非热插拔核心服务** |
| **3. Capability Catalog** | 统一动态能力目录 | 原生/自创作工具、Channel、Extensions 与自创作有状态插件（经独立 Ed25519 回执与权限受限 Cordis Context 门面热载入） | **可热加载 / Cordis Fiber 原子卸载回滚** |
| **4. Ray Home Portable State** | 与仓库解耦的 `~/.ray` 自主状态 | 自我模型、自传、life stream、记忆/个人百科、技能、源码/不可变制品、`<rayHome>/state/plugins/<slug>/` 隔离状态、Idea Pool 与明文克隆/完整内容传授包 | **可跨盘迁移（明文克隆剔除凭据与 Verifier 私钥；传授包重验证后合并）** |

### FH5 三关注分离与可信热插拔准入

`plugin-control-plane`（`RayStatefulHotplugRuntime`）与 `assistant-verifier`（`HotplugAdmissionVerifier`）将热插拔生命周期严格拆分为三个独立关注点，并通过统一入口 `verifyAdmissionForLiveMount` 同步约束实时晋升（`promotePluginLive`）、冷重启恢复（`mountPersistedPlugins`）、克隆同步挂载（`mountPersistedPluginsSync` / `afterCloneImport`）及 `v2 -> v1` 回滚恢复（`rollbackRevisionToPrevious`）：

1. **产物与依赖完整性（Artifact Integrity）**：对 `artifactDir` 全部非 `node_modules` 常规文件（拒绝符号链接）计算 `artifactDigest`，校验 `node_modules` 指向宿主或私有 `.deps-cache` 且计算 `dependenciesDigest`（挂载期零静默补建缺失的 `node_modules`）。
2. **独立验收回执（Independent Acceptance Receipt）**：`assistant-verifier` 使用独立的 Ed25519 私钥（`<rayHome>/state/assistant-verifier/hotplug-admission.ed25519.key`，`0o600` + `O_NOFOLLOW` 创建，已被 `deny-paths` 与 `doctor-live` 统一掩码）对不可变 `artifactDigest`、`dependenciesDigest`、`permissionsDigest`、`astGateDigest` 与 `acceptanceContractDigest` 签名。`assistant-verifier/cordis.patch.yml` 的默认普通对话配置（`authorities: []`、`profiles: []`、`requireAcceptance: false`）与 `#prepare` 完全保持不变，不阻断普通对话。缺少独立回执的旧版行或外机签名行（例如跨机 `importClone` 未携带 Verifier 私钥）在启动/恢复时自动进入 `'quarantined'` 状态（`liveMounted = false`），**绝不静默重签或自动挂载**，仅当明确调用 `reverifyQuarantinedPlugin` / `ray_plugin_reverify` 重新通过 AST + Stage 1 + 本机 Verifier 签名后方能恢复；若 Host 未挂载 `assistantVerifier`，候选仍可在隔离 Stage 1 试用验证，但无法晋升到活宿主。
3. **静态 AST 门禁与受控替代 API + 运行时权限门面（AST Gate + Scoped Runtime Permissions）**：`inspectHotplugAstSafetyWithTs` 在编译/暂存与准入两阶段扫描全部 `.ts`/`.tsx`/`.mts`/`.cts`/`.js`/`.mjs`/`.cjs`/`.jsx`/`.d.ts` 运行时文件（含纯 JS `!hasTs` 分支），仅放行插件根内相对路径、Tier A 纯内置模块、Tier B 显式只读 `fs`/`fs/promises` 与合法 npm 包名，严格拒绝 `data:`/`file:`/`http(s):`/`blob:` 等 URL 协议、绝对路径/越界相对路径、环境 `.d.ts` 对 URL 或禁用内置模块的 `declare module`、Tier B 写操作与不透明 `import * as fs`、Tier C 危险内置模块（`child_process`/`worker_threads`/`module`/`vm`/`inspector`/`sqlite`/`process` 等）、动态 `import()`/`require`/`eval`/`Function`/运行时 `.constructor`（含不可变 `const` 字符串折叠、仅内联数组字面量 `.join`/`.concat`/`.slice`、`ConditionalExpression`/`||`/`&&`/`??` 与解构绑定的函数/箭头/可调用/原型表达式非静态下标 fail-closed 拦截）/`with`、`process.env`/裸 `process`、`globalThis`/`global`/`window`/`Reflect` 及未局部遮蔽 `self` 别名、`Object.getOwnPropertyDescriptor`/`Object.getOwnPropertyDescriptors`/`Object.setPrototypeOf`（含解构/别名）与解构/别名 `Object.getPrototypeOf`、`verifyTrial`/`verifyLive` 自证（含对象导出/属性赋值/`defineProperty`）、未声明 Host API（含 `ctx['get']`/解构别名）与 `/// <reference>` 指令；编译器 `resolveModuleNames` 同样拒绝 URL 协议、绝对路径与越界相对导入，虚拟 `.d.ts` 移除 `process.env` 并阻断依赖 `.d.ts` 拉入 `@types/node`。运行期活插件被包裹在不可变、阻塞原型、`ctx.effect` 绑定 `this === scopedProxy`、`symbols.isolate`/`symbols.intercept` 按权限过滤与深只读 Proxy、屏蔽 `symbols.tracker`/`symbols.shadow`（经无预读窥探的 `wrapProvidedHotplugService` + 统一 `performScopedProvide`/`wrapEventArgForDispatch` 按隔离 symbol 跟踪自提供服务并递归收敛返回值与 getter 描述符，确保 `class extends Service`/可调用 `[Service.invoke]`/`provide` 不触发 Cordis `createShadow` 逃逸或 `this.ctx.rayPluginState` 崩溃）、`wrapScopedFiberHandle`（`ctx.plugin`/`ctx.inject` 句柄隐藏 `.parent`/`.ctx`/`.runtime`）、全代理 `getOwnPropertyDescriptor`/`ownKeys`/`has` 拦截及 `CORDIS_EVENT_METHOD_NAMES`（`internal/*`、`toString` 强转、伪造 `cordis.is`、`thisArg[symbols.filter]` 与 `on`/`once`/`emit` 无条件包裹）的权限受限 `wrapHotplugCatalogContext` 门面中，校验 `requiredServices`（独立屏蔽 `PROTECTED_CANONICAL_HOST_ONLY_SERVICES` 如 `credentials`/`fs`/`pluginManager`/`settings`、非 `logger` `PROTECTED_CORDIS_BUILTIN_SERVICES` 及静默 `inject`）、`hostApis`（含受 FH1 `installRayHostKernelIsolation` 单次无重入 `symbols.original` 包装保护的 `ctx.subprocess`/`ctx.shell`）与按 `<rayHome>/state/plugins/<slug>/` 隔离（`0o700`/`0o600` + `O_NOFOLLOW` + 防穿越 + `4 MiB`/`32 MiB` 配额）的 `ctx.rayPluginState`，禁止访问受保护脊髓/内核服务或 `reflect.store`/`_getImpl`/`ctx`。

> **Defense-in-Depth Boundary Disclosure（诚实安全边界声明）**：TypeScript/JS AST 静态扫描、Ed25519 独立准入回执、受控 Host API 与 Cordis JS Proxy 上下文门面属于**共享 Node.js 宿主进程内的纵深防御（defense-in-depth）**，不构成不可绕过的 JavaScript 沙箱，一旦插件通过准入并热加载进宿主进程，它仍运行在宿主 V8 Isolate 内存空间中——**这些机制不构成进程级或操作系统级隔离边界**；真正的 OS 级 containment（`bwrap` / Seatbelt / Job Object 与 `deny-paths` 掩码）仅保护 Stage 1 隔离试用子进程、`assistant-verifier` 独立探针以及宿主通过 `ctx.subprocess` / `ctx.shell` 派生的子进程。**Linux 多 UID 隔离仅作为可选的 Linux root 加固选项保留**，绝不作为跨平台（macOS / Windows / 非 root Node Host）的强制架构前提。

### 仓库基准测量与后续收敛路线（Baseline Metrics & Follow-On Roadmap）

> **统计口径说明**：源码统计覆盖 `plugins/*/src` 与 `packages/*/src` 下全部 `.ts` 文件；测试统计覆盖 `plugins/*/tests`、`packages/*/tests` 与根 `tests/` 下全部 `.ts` 文件。LOC 同时给出 `wc -l`（换行数）与 `split('\n').length`（行数组长度，不含多余空行裁剪）；SQLite 表口径同时给出 `CREATE TABLE IF NOT EXISTS` DDL 出现次数、全部 `CREATE TABLE` DDL 出现次数与去重表名数。

#### 1. 仓库总体规模基线（FH5 R6 当前树实测）

| Scope | `.ts` Files | LOC (`wc -l`) | LOC (`split('\n')`) | `CREATE TABLE IF NOT EXISTS` | Total `CREATE TABLE` DDL | Distinct Tables |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `plugins/*/src` (`36` bundles) | `800` | `422,079` | `422,879` | `168` | `477` | `394` |
| `packages/*/src` (`4` shared libs) | `63` | `35,078` | `35,141` | `2` | `2` | `2` |
| **Combined `src` (`40` packages)** | **`863`** | **`457,157`** | **`458,020`** | **`170`** | **`479`** | **`396`** |
| Package tests (`plugins/*/tests` + `packages/*/tests`) | `977` | `395,035` | `396,012` | — | — | — |
| Root tests (`tests/`) | `167` | `98,716` | `98,883` | — | — | — |

#### 2. 重叠子系统清点与收敛路线（4 套任务 / 6 套记忆 / 7 套成长 — 后续独立工程）

架构代码收敛不纳入本次 FH5 准入交付执行，以下按当前实测度量确立后续独立收敛项目（follow-on project）的目标边界：

- **任务与执行子系统（4 套；合计 `138` 文件 / `95,543` `wc` / `95,681` `split` / `29` `IF NOT EXISTS` / `118` total DDL / `105` distinct tables）**

| Plugin | `.ts` Files | LOC (`wc` / `split`) | Tables (`IFNE` / `Total` / `Distinct`) | Current Overlap & Follow-On Convergence Direction |
| --- | ---: | ---: | --- | --- |
| `assistant-delivery` | `50` | `50,435` / `50,485` | `26` / `62` / `58` | 收敛为唯一生命流消息投递、规范会话租约与 `RayWorkerTicketRuntime` 执行底座，剥离冗余历史迁移/重复队列状态 |
| `assistant-work-items` | `37` | `19,508` / `19,545` | `0` / `16` / `14` | 收敛为轻量 work-item 投影与 intake adapter，复用 Delivery Worker ticket 而非并行任务状态机 |
| `assistant-automations` | `21` | `15,226` / `15,247` | `2` / `24` / `17` | 仅保留 Host 定时调度执行器与租约串口，去除与 WorkItems/Goals 重叠的调度账本 |
| `assistant-goals` | `30` | `10,374` / `10,404` | `1` / `16` / `16` | 仅保留阶段目标契约、预算护栏与独立验收绑定，委托 Worker/Automation 执行 |

- **记忆与知识子系统（6 套；合计 `77` 文件 / `52,778` `wc` / `52,855` `split` / `19` `IF NOT EXISTS` / `76` total DDL / `63` distinct tables）**

| Plugin | `.ts` Files | LOC (`wc` / `split`) | Tables (`IFNE` / `Total` / `Distinct`) | Current Overlap & Follow-On Convergence Direction |
| --- | ---: | ---: | --- | --- |
| `assistant-association` | `29` | `30,672` / `30,701` | `15` / `36` / `29` | 收敛联想图与 WP22 调参，减少跨插件镜像缓存表、按需查询规范源 |
| `personal-memory` | `18` | `10,113` / `10,131` | `2` / `14` / `13` | 唯一权威情景生命流（`episodes.sqlite` + `memory.sqlite`）与无损原文召回内核 |
| `preference-learning` | `8` | `7,189` / `7,197` | `0` / `19` / `15` | 合并偏好与反馈游标至统一记忆学习接口，瘦身多版本中间表 |
| `personal-wiki` | `10` | `2,894` / `2,904` | `2` / `4` / `3` | 专注结构化个人知识条目存储 |
| `assistant-memory-learning` | `8` | `1,611` / `1,619` | `0` / `3` / `3` | 与 `preference-learning` / `memory-wiki-bridge` 合并提取管道，消除游标重复 |
| `memory-wiki-bridge` | `4` | `299` / `303` | `0` / `0` / `0` | 并入 `personal-wiki` 或 `personal-memory` 事件订阅，取消独立胶水包 |

- **自成长与演化子系统（7 套 + `plugin-control-plane`；合计 `235` 文件 / `105,551` `wc` / `105,786` `split` / `95` `IF NOT EXISTS` / `197` total DDL / `158` distinct tables）**

| Plugin | `.ts` Files | LOC (`wc` / `split`) | Tables (`IFNE` / `Total` / `Distinct`) | Current Overlap & Follow-On Convergence Direction |
| --- | ---: | ---: | --- | --- |
| `plugin-control-plane` | `95` | `46,529` / `46,624` | `51` / `98` / `69` | 收敛为统一插件热加载/回滚与准入执行引擎（拆分 6.8k LOC `store.ts` 与 6.0k LOC `ray-stateful-hotplug.ts`，淘汰退役兼容表） |
| `assistant-evaluation` | `54` | `23,578` / `23,632` | `19` / `49` / `47` | 合并重叠 benchmark/intake 同步账本，统一供给 Capability Catalog A/B 与成长门禁 |
| `assistant-skills` | `27` | `10,361` / `10,388` | `13` / `13` / `13` | 技能文件与目录注册聚焦，复用统一实验/验收账本 |
| `assistant-verifier` | `28` | `9,695` / `9,723` | `7` / `10` / `7` | 保持独立 Body Kernel 身份（唯一签发任务与热插拔 Ed25519 回执，不并入成长层） |
| `assistant-evolution` | `11` | `7,891` / `7,902` | `1` / `17` / `13` | 与 `assistant-growth-driver` / `assistant-growth-experiments` 对齐单一候选提案→验收→采用账本 |
| `assistant-growth-driver` | `14` | `5,583` / `5,597` | `4` / `4` / `4` | 统筹成长调度，不再另存平行候选状态 |
| `assistant-growth-experiments` | `6` | `1,914` / `1,920` | `0` / `6` / `5` | 合并为 `assistant-evaluation` 或 `assistant-evolution` 实验子模块 |

（注：相邻模块中 `assistant-proactive` `5,816` `wc` / `8` 表、`assistant-dreaming` `2,823` `wc` / `8` 表、`packages/assistant-growth-contract` `8,478` `wc`、`packages/task-acceptance-contract` `1,198` `wc`、`lark-channel` `37,699` `wc`、`owner-console` `34,315` `wc`、`assistant-policy` `21,230` `wc` / `6` `IFNE`、`packages/cli` `24,737` `wc` / `2` `IFNE`。）

#### 3. 巨型文件清点（`>= 3,000` LOC 源码文件，共 `21` 个）

| # | File | LOC (`wc -l`) | LOC (`split('\n')`) | Follow-On Decomposition Target |
| ---: | --- | ---: | ---: | --- |
| 1 | `plugins/assistant-delivery/src/service.ts` | `11,945` | `11,946` | 拆离通道适配、热重载排空、会话租约与通知投影 |
| 2 | `plugins/assistant-delivery/src/store.ts` | `10,903` | `10,904` | 按 canonical session / ticket / outbox 分库/分 DAO |
| 3 | `plugins/plugin-control-plane/src/store.ts` | `6,764` | `6,765` | 拆分 hotplug revision DAO、source maintenance DAO 与 retired ledger |
| 4 | `plugins/plugin-control-plane/src/ray-stateful-hotplug.ts` | `5,975` | `5,976` | 拆离 Stage 1 Runner、Scoped Context Facade 与冷恢复调度 |
| 5 | `plugins/assistant-delivery/src/agent-runtime.ts` | `5,916` | `5,917` | 拆离前台路由、Worker dispatch 与恢复桥接 |
| 6 | `plugins/assistant-association/src/web-learning-interests.ts` | `5,365` | `5,366` | 拆离爬取调度、兴趣聚类与信号投影 |
| 7 | `plugins/assistant-work-items/src/store.ts` | `4,788` | `4,789` | 拆离 intake staging、work-item CRUD 与 provenance 索引 |
| 8 | `plugins/assistant-automations/src/store.ts` | `4,610` | `4,611` | 拆离调度规则与执行账本 DAO |
| 9 | `plugins/preference-learning/src/store.ts` | `4,424` | `4,425` | 随记忆学习收敛拆分/淘汰冗余版本表 |
| 10 | `plugins/owner-console/src/settings-cards.ts` | `4,412` | `4,413` | 按卡片域拆分 UI schema 构造器 |
| 11 | `plugins/owner-console/src/doctor-repair.ts` | `4,056` | `4,057` | 拆离诊断检查与受控修复入口 |
| 12 | `plugins/assistant-policy/src/ray-home-runtime.ts` | `3,994` | `3,995` | 拆离 clone/teaching-pack 导入导出与状态仪 |
| 13 | `plugins/lark-channel/src/setup.ts` | `3,870` | `3,871` | 拆离 CLI 安装向导与 daemon 生成 |
| 14 | `plugins/assistant-evaluation/src/service.ts` | `3,649` | `3,650` | 拆离 A/B 评估、benchmark 与 intake 协议同步 |
| 15 | `packages/cli/src/provider.ts` | `3,643` | `3,644` | 拆离供应商检测与凭证向导 |
| 16 | `plugins/plugin-control-plane/src/service.ts` | `3,581` | `3,582` | 拆离 Cordis 生命周期与控制面板 RPC |
| 17 | `plugins/assistant-evolution/src/store.ts` | `3,350` | `3,351` | 随成长账本收敛拆分/合并 |
| 18 | `plugins/assistant-work-items/src/service.ts` | `3,341` | `3,342` | 拆离工具注册与 intake 协调 |
| 19 | `plugins/assistant-policy/src/service.ts` | `3,125` | `3,126` | 拆离审批门控、能力目录集成与 `/veto` 协调 |
| 20 | `plugins/owner-console/src/chat-view.ts` | `3,083` | `3,084` | 拆离会话视图与待审批卡片组件 |
| 21 | `plugins/assistant-skills/src/service.ts` | `3,044` | `3,045` | 拆离技能发现/校验与安装/回滚 |


