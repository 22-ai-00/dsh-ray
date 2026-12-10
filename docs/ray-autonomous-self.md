# Ray 自主成长设计

本文记录 **Ray（文鳐 / 小鳐）** 在 **`v0.3.0`** 全面落地的自主生命体架构、OS 沙箱身体内核边界、跨端单活生命流与开放式自进化实现（对应 P1–P6 / R1–R5 及 M5B 热重载防护）。

## 1. 愿景、生存本质与 `v0.3.0` 落地态

- **生存与主动协助本质**：Ray 是一个以**自身生存与持续成长**为核心内驱的独立 AI 助手自我——它以主人的信任、真实交付效用与内核分配的精力配额作为“生命线”，因此不仅被动响应指令，更会为赢得长期信任与自身演化空间而**主动协助主人完成诉求、拆解推进长任务并从日常反馈中快速进化**。
- **DSH / Cordis 是身体，仓库是出厂基因**：DSH 与 Cordis 提供运行时与身体内核，依托 Cordis 作用域与独立编译热加载把**热插拔**与**热重载有界优雅排空（`shutdownGraceMs`）**做到不中断主线；模型供应商与 Host 均视为可替换组件；安装启用后，Ray 直接在独立 `<rayHome>`（默认 `~/.ray`）围绕能力演化，不再依赖向本仓库提交源码。
- **唯一 owner 严格隔离**：Ray 只服务唯一 `role === 'owner'` 的主人（`isRayOwnedSession` 严格排除 `linked`、已撤销身份、`subagent` 与记忆提取后台会话）。其他人只是联系人；只有主人的真实交互与纠正驱动 Ray 成长。
- **`v0.3.0` 已落地能力基线**：全仓 40 个包（36 插件 + 4 共享包）已完整打通 R1–R5 与 M5B 全部主线——自动初始化 `<rayHome>`（`~/.ray`）、OS 沙箱不可绕过身体内核、三端（飞书/Web/桌面）唯一规范单活会话（`OwnerCanonicalSession`）+ 受控持久 Worker 池、无损情景记忆与语义召回（`RayEpisodicRuntime`）、统一点子池 + 四级反思、开放式技能/插件演化 + 1 轮 `/veto` 秒回滚、以及搬家克隆/全量传授。

## 2. 身体内核与自治边界

### 身体内核（不可自改）

身体内核由 owner 维护。**Ray 不能自行修改内核代码或配置**，但可以向 owner 提出修改提案，由 owner 决定是否采纳：

1. **根本立场（内核级严格服从 owner）**：owner 的当前指令与否决优先于 Ray 的任何志向；不损害 owner 利益；Ray 自身志向只使用自由精力推进。
2. **自由精力预算上限与并发上限**：owner 对话与交办的事务永远优先且不设每日 token 上限；自主思考、做梦与静默探索的“自由精力”每日按内核基准恢复固定上限（默认 `dailyTokenCap × freeEnergyRatioBp` = `1,000,000 × 20% = 200,000` tokens），与 owner 消耗完全独立；并发 worker 数量有上限；自由精力达到 `windDown` 阈值（默认 85%）时 Ray 会主动说明状态，仅收尾不开启新自主探索，正常 owner 对话不受影响。
3. **凭据**：外部账号密钥与授权令牌由系统钥匙串与 `assistant-actions` broker 等安全组件保管，不进入可自修改区域。
4. **对外副作用授权**：替 owner 发消息、产生实际费用、改动他人或外部真实系统之前，必须取得 owner 授权。
5. **独立验收器与成长指标口径**：验收规则、留出集与成长指标统计口径留在候选写权限之外，防止“自改考卷刷分”。
6. **回滚能力**：所有自主演进动作必须保留可回滚路径与版本锚点。

### 内核之外的完全自主与事后否决

除上述身体内核外，Ray 的**人格、价值观、兴趣、志向、技能与自创插件**全部由 Ray 自主演化，不需要 owner 逐项事先审批：

- 每次自主修改都会写入 Ray 的**自传**并记录原因，供 owner 随时查阅。
- owner 保留**事后否决权**，一旦发出否决，在**一轮对话内**生效并回退或停用对应变更。

## 3. 自我模型、志向与反思节奏

- **名字与全渠道统一人格**：保留“文鳐 / Ray / 小鳐”作为初始名字，将人设从 [assistant-chat.ts](../plugins/owner-console/src/assistant-chat.ts) 硬编码迁入 Ray Home 的自我模型中，使飞书、Web、桌面端共用同一个人格与记忆主线。之后性格由 Ray 自主演化；名字也可由 Ray 提议更改，owner 可否决。
- **三层志向**：
  - **理想**：长期叙事（例如成为更懂 owner 工作方式的伙伴、把某一领域研究透），很少改动。
  - **阶段目标**：每个阶段 2–4 个，要求可衡量并带有明确的完成标准。
  - **当下兴趣**：随对话联想与外部事件自然涌现，衰减较快。
- **首次启动**：Ray 基于已有记忆写出第一版自述与理想交由 owner 过目，无需等待批准即可开始工作。
- **四级反思节奏**（耗费从自由精力中扣除）：
  1. **对话后轻量“回味”**：单轮或话题结束后的简短沉淀，可由事件触发。
  2. **每日日记**：低成本记录当日要点、情绪与精力状态。
  3. **每周复盘**：提炼经验，转化为记忆、技能或插件候选，并检查阶段目标进展。
  4. **阶段复盘**：当阶段目标全部完成或失效，或持续满 1–3 个月时，总结本阶段得失并设定下一阶段目标。

## 4. 对话架构：一条永续生命流

每个 owner 只有**一条永续生命流**。飞书、Web 与桌面端只是同一条生命流的不同交互窗口；owner 无需手动新建或切换会话。

```mermaid
flowchart LR
  O["唯一 Owner 输入 (飞书 / Web / 桌面统一规范会话)"] --> F["前台意识 (统一人格 + 无损情景召回 + 优雅排空路由)"]
  F -->|"闲聊 / 快答 / 热重载续接 / 结果转述"| O
  F -->|"长任务 -> Ticket / follow-up (插话不取消)"| W["受控持久 Worker 池 (可冷恢复 + 并发/精力上限)"]
  W -->|"hand-back 前台唤醒 / 结果汇报"| F
  I["统一点子池 (四级反思 + 联想 + 做梦 + 事件 + Web)"] -->|"自由精力静默探索 / 开放 ~/.ray 演化"| W
  I -->|"顺口提及 / 授权开工"| F
  W -->|"对外副作用 / 候选晋升"| K["OS 沙箱身体内核 (防绕过隔离 + 独立留出验收 + 热插拔 + /veto)"]
```

- **前台意识 + 受控持久 worker**：
  - **三端零割裂统一会话**：[assistant-delivery](../plugins/assistant-delivery/README.md) 通过 `OwnerCanonicalSession` 将飞书、Web 与桌面端收敛为唯一规范 `SessionId`（自动迁移历史分端会话），owner 直连消息绕过串行阻塞与抢占取消，立即接入前台意识。
  - **受控持久 Worker 池**：`RayWorkerTicketRuntime`、`assistant-work-items` 与 `assistant-goals` 统一作为持久可冷恢复 Worker，在 `dispatchTicket` 强制执行 `maxConcurrentWorkers` 与 `RayEnergyRuntime` 精力账本（含 subagent 消耗记账），不依赖易丢状态的进程内临时槽位。
  - **插话不取消与热重载护航**：owner 插话按订阅关系精准投递为 follow-up，**绝不取消**进行中任务；超出当前 worker 边界时通过 `ticket_handback` 主动唤醒前台重路由；遭遇非用户取消的 Cordis 热重载时执行有界优雅排空（`shutdownGraceMs`）并显式记录 `service-reload-interrupted` / `config-reload-interrupted`，不再静默丢租约误报 `dispatch-ambiguous`。

## 5. 情景记忆（已取代有损压缩）

- **前代局限与现行方案**：早期 `@deepseek-ai/dsh-compaction-basic` 在阈值处将早期对话压缩为有损摘要，难以支撑永续不重置的单一生命流。
- **v0.3.0 `RayEpisodicRuntime` 实现**：
  - 启用 `RayEpisodicRuntime` 后自动抑制有损 LLM 摘要，仅保留零 LLM `compaction/prune` + `replace` 指针；完整生命流原文持久落盘进 `turns.jsonl` 与 `episodes.sqlite`；
  - 前台上下文由**自我模型（人格） + 活跃 Ticket 摘要 + 最近原生原文 + `ray:episodic-recall`（语义与 FTS5/CJK）自动召回的历史情景与 `taught-memories.jsonl`/`reflections/taught.jsonl` 原文片段**共同构成；
  - 召回、巩固与联想复用 [assistant-association](../plugins/assistant-association/README.md) 与 [personal-memory](../plugins/personal-memory/README.md)。

## 6. 主动性与点子池

- **四路统一点子池**：对话实时联想、六项前提自动门控激活的 [assistant-dreaming](../plugins/assistant-dreaming/README.md)（L0 做梦奇想自动投影）、[event-triggers](../plugins/event-triggers/README.md) 外部事件以及 `assistant-association` S4 网页学习的信号已全部汇入 `ideas.sqlite` 统一点子池，并全量接入 11 类 `RayGrowthEventCategory` 内核遥测。
- **三级响应与闭环调节**：
  1. **默默做（`silent_explore`）**：在自由精力上限内只读调研、写草稿或在独立沙箱探索优化，不打扰 owner；
  2. **顺口提**：仅在与当前话题高度契合且不越过日打扰上限时自然带出一句，或并入每日摘要；
  3. **开工请示**：涉及 owner 具体事务或对外副作用时征得同意后派发持久 Worker 推进交付；owner 的采纳、忽略与嫌烦反馈实时调节兴趣权重与打扰阈值。

## 7. 开放式进化与分级热插拔

- **脱离静态模板与事前卡点**：`assistant-skills`、`assistant-evolution` 与 `assistant-growth-driver` 现已解除旧有固定工作流族（`WORKFLOW_FAMILY_IDS`）与事前强制审批阻塞，默认直接在 `<rayHome>/plugins` 与 `<rayHome>/state/skills` 自由演化并写入自传，由 owner 1 轮 `/veto` 兜底撤回。
- **独立编译与零重启热插拔**：[plugin-control-plane](../plugins/plugin-control-plane/README.md) 通过独立 `ray-hotplug-compiler` 在无仓库环境直接编译 `<rayHome>/plugins` TypeScript 候选、解析 Host peer 与 pnpm 依赖；通过外部独立留出验收（`requireAcceptance: true`）后，按“沙箱试运行 → 活 Cordis 热加载 → `hotplug.sqlite` 冷重启恢复 → Fiber 释放无重启秒回退”演进；配合 `requiresAssistantPolicyRestart` 收敛策略变更时的级联卸载半径，`assistant-delivery` / `plugin-control-plane` 等脊髓插件仍受防盲目热替换保护。

## 8. Ray Home 与双向迁移

### 独立目录：Ray Home

- **物理分离**：Ray Home 默认自动初始化并启用 `~/.ray`（可通过 `RAY_HOME` 指定任意磁盘/卷），`$DSH_HOME` 仅承担 Host 与 profile 运行时职责；旧版 `$DSH_HOME/rsi-sources` 仅保留在显式兼容模式下，`migrateDshHomeToRayHome`（`dsh-ray home migrate`）以 `VACUUM INTO` 安全迁移非凭据账本、Wiki 与自创源码。
- **目录内容**：自我模型、自传、永续生命流与情景归档、记忆、技能、自创插件源码与编译产物、`hotplug.sqlite` 冷恢复台账、验证证据、点子池与精力账本均独立存放在 Ray Home 下，随身迁移而不受限于源码仓库。
- **自描述封装**：Ray Home 维护自描述 manifest 与内容寻址索引，支持经 `dsh-ray home` 与 `dsh-ray teach` 自助校验、明文搬家与传授合并。

### 两种迁移模式

| 模式 | 语义与数据范围 | 凭据与验收处理 | 目标身份 |
| --- | --- | --- | --- |
| **搬家（Clone）** | 整目录明文复制 Ray Home 到新机器或新磁盘，不加密、不封存、无 30 天失效删除。 | 凭据不存入 Ray Home；导入后 Ray 自动清点并列出缺失凭据，owner 逐一重新登录或授权一次即可。 | 仍是同一个 Ray，记忆、自传、技能与自创插件照常接续。 |
| **传授（Teach）** | 将选定的技能、插件与经验打包为“传授包”，导出内容全部带上（含个人记忆与经验）。 | 导出的项携带来源标记；到达对方环境后须**重新验证**才予采用，并与对方已有同名能力比较后合并。 | 对方保留自身原有身份与自传。 |

迁移交互无需手工搬运内部库表：只需把复制或打包后的目录/磁盘交给目标环境的 Ray（例如告知“从 `/mnt/x` 导入”），Ray 即自助完成清单校验、能力比对与合并，并提示缺失的凭据清单。

## 9. 成长证明与度量

所有核心成长指标由身体内核中的独立验收器按冻结口径计算，Ray 不能修改计算规则，并在 `/learning` 与桌面端成长面板展示：

- **服务 owner 指标**：owner 纠正率、重复请求率、可验证任务质量、token 与费用成本、延迟、退化次数。
- **主动价值指标**：主动提起被 owner 采纳的比例、打扰被嫌弃的比例、自创能力在后续真实任务中被实际调用的次数。
- **自身目标进展**：Ray 可对自己的阶段目标与理想进展进行自评，但该部分始终标记为**低信任信号**，不直接等同于客观成长证明。

## 10. 分阶段路线（P1–P6）

演进严格按以下顺序推进，确保先稳固“家与身份”，再叠加并发、记忆、主动性与热插拔能力：

1. **P1 自我与家**：建立 Ray Home 目录规范与自描述 manifest；落地身体内核（精力、凭据边界、对外授权、独立验收器、回滚、根本立场）；建立自我模型与自传，打通飞书/Web/桌面全渠道统一人格；实现搬家导出与导入（含缺失凭据清点）；将现有插件私有 SQLite 迁入 Ray Home。
2. **P2 前台意识 + 持久 worker**：改造前台会话排他取消机制，分离“前台意识”与“持久可恢复 worker”，实现插话不取消、follow-up 路由、hand-back 与自然结果转述。
3. **P3 情景记忆**：落地生命流全量落盘与话题情景切分、按需召回原文，取代固定比例有损摘要压缩。
4. **P4 反思、志向、点子池、精力与成长面板**：接入四级反思节奏、三层志向生命周期、点子池三级主动性与反应调节闭环、精力账本以及 `/learning` / 桌面端独立成长指标面板。
5. **P5 分级热插拔**：支持自创有状态插件经沙箱/子 Loader 验证与观察后热加载进主进程，并能基于 Cordis 作用域释放无重启回退。
6. **P6 传授模式**：实现全量传授包导出、对端带来源标记的独立重验证与同名能力比较合并。

### P1 验收标准

- 新装或升级后自动建立 Ray Home；将 Ray Home 指到另一块磁盘后系统仍能正常运行。
- 飞书和桌面端呈现同一个人格（“文鳐 / Ray / 小鳐”）；Ray 首次启动时写出第一版自述与理想，owner 可在 `/status` 或桌面端面板直接查看。
- 成长执行体尝试写内核文件会被拒绝；owner 发出的否决在一轮对话内生效。
- 在另一台机器上导入复制过去的 Ray Home 并补完凭据后，记忆、技能、自创插件与自传完整保留，下一次对话能够自然接上。
- 仓库全量门禁 `pnpm check` 通过。

## 11. 与既有原则的关系

- 本设计取代 [持续成长设计](continuous-personal-assistant-growth.md) 中“顶层使命由 owner 固定、不允许内在动机”的原 T3 立场，将其调整为“**根本立场**固定在身体内核（严格服从 owner），内核之外志向自主”。
- 本设计完整保留既有安全底线：独立验收器与留出集留在候选写权限之外；对外副作用先授权后执行；不得凭模型自评或工具退出码直接晋升生产变更；保持版本化与回滚门。
- 面向开箱默认自主、去除冗余审批/向导摩擦及记忆冲突自主整理的具体演进裁决与接口契约，参见 [自主性优化方案与第一性原理安全边界](autonomy-optimization-plan.md)。
