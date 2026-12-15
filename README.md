<p align="center">
  <img src="plugins/owner-console/assets/icon-128.webp" width="88" height="88" alt="文鳐 Ray icon">
</p>

<h1 align="center">dsh-ray · 文鳐 Ray</h1>

<p align="center">
  <a href="https://www.npmjs.com/package/@dsh-ray/cli"><img alt="npm" src="https://img.shields.io/npm/v/%40dsh-ray%2Fcli?color=2f6f6f"></a>
  <a href="LICENSE"><img alt="license" src="https://img.shields.io/badge/license-MIT-blue"></a>
  <img alt="node" src="https://img.shields.io/badge/node-%3E%3D24.22.3-339933">
  <img alt="status" src="https://img.shields.io/badge/status-experimental-orange">
</p>

**文鳐 Ray（`v0.3.0`）**（小名小鳐，出自《山海经》「小鳐小鳐，游而化飞」，基于 [DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness)）是一个**为自身生存与持续演进而主动协助主人完成诉求**的个人自成长 AI 生命体助手。它默认以主人的真实信任、交付价值与精力配额为生命线，全面打通 **飞书 + 本地 Web + 桌面端 DSH「文鳐」控制台** 单活生命流，自由接入主流大模型或本机 **TraeX (`traex`) / Antigravity (`agy`)**，脱离源码仓库在 `~/.ray` 中自主反思、累积无损情景记忆并开放演化技能与热插拔插件，且时刻受不可绕过的 OS 沙箱身体内核与 1 轮 `/veto` 保护。**长期真实使用下的收益仍需在发布后日常工作中持续观测验证**，详细能力与边界见[当前状态](docs/rsi-status.md)。

- **零割裂三端单活生命流**：飞书私聊、本机 Web 与桌面端自动收敛为唯一规范活跃会话并实时同步；前台意识即时对话并结合无损情景语义按需召回记忆（替代有损压缩），耗时工作交给受控持久 Worker 并发推进（插话不取消、`ticket_handback` 唤醒转述）。
- **为生存而主动推进诉求**：依托四级反思（回味 / 日记 / 周复盘 / 阶段目标）与做梦、实时联想及日程/仓库/Webhook 事件汇聚统一点子池；在自由精力预算内静默探索、顺口自然提及或经授权主动开工交付，并在热重载时优雅排空护航。
- **脱离仓库开放式自进化**：独立拥有 `~/.ray`（`Ray Home`），不依赖源码仓即可自主生成技能与编译 TypeScript 热插拔插件；新能力先经外部独立留出验收（禁止自评刷分），通过后无需重启即热加载试用，随时可用 `/veto` 在一轮内秒回滚，并支持明文搬家与传授包传播。
- **OS 沙箱身体内核防绕过**：唯一 Owner 严格隔离；内核契约、精力与并发账本、密钥凭据与对外副作用授权由系统/进程级沙箱与独立 broker 隔离守护，Ray 可提议改进但绝不可越权自改。

## 开始使用

前置条件：Node.js `>=24.22.3`（macOS 原生免 Docker；Linux 需 `systemd --user` 与 `bwrap`）。

**标准安装（推荐：飞书 + 本地 Web + 自成长全能力，交互式向导）**：

```sh
npm i -g @dsh-ray/cli && dsh-ray install
```

**纯本地 Web 速览体验（暂不配飞书，一键安装并打开控制台）**：

```sh
npm i -g @dsh-ray/cli && dsh-ray install --scenario web --model skip --yes && dsh-ray open --profile web
```

### 桌面端 DSH 左栏插件（`DeepSeek Harness`）

前置条件：已安装 DeepSeek Harness 桌面端（`@deepseek-ai/dsh >=0.3.0-rc.2 <0.4.0`）并至少启动初始化过一次。

1. 打开 DeepSeek Harness 桌面端 → 左侧栏 **插件** → **添加插件** → **安装第三方插件**。
2. 在 **包名或地址** 中填入 `@dsh-ray/owner-console`（本地源码安装须先在仓库根目录执行 `pnpm install && pnpm run build`，再填入 `plugins/owner-console` 的**绝对路径**，如 `/path/to/dsh-ray/plugins/owner-console`），点击 **安装**（无需先装 `@dsh-ray/assistant-web-owner`）。
3. 完全退出并重启桌面端（如 macOS `Cmd+Q` 后重新打开）。重启后左侧栏即出现 **「文鳐」** 入口（及 **设置 → 文鳐助手**），可在面板内直接对话、扫码接入飞书（`lark-channel`）、配置本机编码工具及加装其它 `@dsh-ray/*` 插件。

如需为**已有普通 CLI profile**（非 `desktop`）单独补充控制台插件（标准 `dsh-ray install` 与 `--scenario web` 已默认包含 `@dsh-ray/owner-console`）：

```sh
dsh plugin --profile <profile> add @dsh-ray/owner-console
dsh --profile <profile> --dump-config
# 或通过 dsh-ray 追加安装：
dsh-ray install --profile <profile> --with console
```

> **注意**：
> - `desktop` profile 由 Electron 桌面端独占托管，**不要**执行 npm 版 `dsh plugin --profile desktop`（`dsh` CLI 会直接拒绝）或 `dsh-ray install --profile desktop`（会在准备 Host 后于 `dsh plugin --profile desktop` 步骤失败）。如需用命令行体检或升级桌面端，须先安装 `dsh-ray` CLI（`npm i -g @dsh-ray/cli`）并确保已绑定私有 Host 或全局 `PATH` 中存在 `dsh`（`@deepseek-ai/dsh`），再执行 `dsh-ray doctor --profile desktop` 或 `dsh-ray upgrade --yes --profile desktop --confirm-dsh-home-stopped`（升级前需先完全退出桌面端）；否则也可直接在桌面端 UI 的 **插件** 或 **设置 → 文鳐助手** 中管理或升级 `@dsh-ray/owner-console`。
> - **不要**在与桌面端或 Web 端内置 Host 共用的同一 profile 中启用 `@dsh-ray/acp`，否则会触发 `DUPLICATE INSERT ID: cordis-host-runner` 冲突。

### 首次连接（3 步完成）

1. 打开终端向导给出的飞书授权链接，选择或创建机器人并确认权限。
2. 给机器人私聊发送终端显示的最新 `DSH-CONNECT-…` 验证码，以终端提示绑定成功为准。
3. 服务启动后，私聊发送 `/model` 选择模型并确认即可开始对话（更多细节与排障见[安装指南](scripts/install/README.md)与[飞书接入](plugins/lark-channel/docs/setup.md)；暂不接飞书见[只用本机 Web](scripts/install/README.md#只用本机-web)）。

> 安装向导默认自动探测本机已登录的 `traex` / `agy` 或引导配置 DeepSeek API Key（`0600` 存于本机）；新安装默认 `Full access`，如需收紧为写入需人工批准可改用 `dsh-ray install --permission workspace-write`。`dsh-ray open` 输出的 Web 地址含登录令牌，请勿公开分享。

## 架构一览

<p align="center"><img src="docs/assets/architecture-overview.jpg" width="880" alt="文鳐 Ray v0.3 · 为生存而主动协作的自进化 AI 助手架构图"></p>

1. **三端合一单活生命流与无损记忆**：飞书、本地 Web 与桌面端共享唯一活跃会话，历史对话自动收敛；前台意识持有统一人格与全量情景原文索引，热重载期间优雅排空不断流，长任务交由独立可冷恢复的 Worker 池并发推进。
2. **以生存与信任驱动的主动推进**：日常联想、六大前提自动激活的做梦机制（Dreaming）、四级反思与事件触发统一汇入点子池，按静默自由探索、顺口自然提及与授权开工三级推进诉求，并支持云端多模型与本机 `traex` / `agy`。
3. **脱离代码仓的 `~/.ray` 开放进化**：自我模型、自传、记忆、技能与自创插件全量独立于 `~/.ray`（支持 `dsh-ray home` 明文搬家与 `dsh-ray teach` 带来源重验传授）；开放演化先过外部独立留出沙箱验收再无重启热插拔，支持 1 轮 `/veto` 快速回滚。
4. **不可绕过的 OS 沙箱身体内核**：Owner 严格身份隔离、`kernel.json`/`energy.sqlite` 进程与文件系统沙箱防绕过、外部凭据独立钥匙串/broker 托管，守住主人至上、预算上限与对外动作先授权底线。

开发者如需了解 40 个发布包（36 个插件 + 4 个共享库）边界与运行时契约，见[架构说明](docs/architecture.md)、[Ray 自主成长设计](docs/ray-autonomous-self.md)、[插件目录](plugins/README.md)与[共享包目录](packages/README.md)。

## 日常使用

在飞书、Web 或桌面端对话中，可直接让它主动推进任务或纠正行为，也可发送 `/version`、`/learning`、`/veto`、`/model`、`/status`、`/autonomy enable|disable|upgrade` 掌控状态与快速否决回滚。常用 CLI 命令：

| 想做什么 | 命令 |
| --- | --- |
| 打开 Web 与「文鳐」控制台 | `dsh-ray open --profile web` |
| 检查、预演或一键自助升级并恢复 | `dsh-ray upgrade --check` / `--dry-run` / `--yes` |
| 查看助手/Host/插件版本与自迭代统计 | `dsh-ray version [--json]` / `dsh-ray --version` / 聊天 `/version` |
| 查看、初始化或跨盘迁移独立 Ray Home（`~/.ray`） | `dsh-ray home status\|init\|migrate\|export\|import` |
| 导出或导入全量带来源重验的传授包 | `dsh-ray teach export\|import --source <dir>` |
| 一键开启或关闭自迭代能力 | `dsh-ray enable` / `dsh-ray disable`（或对话 `/autonomy enable\|disable`） |
| 只读环境与服务体检（含 `traex`/`agy`） | `dsh-ray doctor [--profile web] [--json]` |
| 查看 Home、绑定 Host 与服务状态 | `dsh-ray status [--json]` |
| 升级全局 `dsh-ray` CLI（加 `--all` 同步升级插件） | `dsh-ray update` / `dsh-ray update --all --yes` |
| 查看只读成长计分卡 | `dsh-ray growth-report --since 7d` |
| 查看最近日志或重启服务 | `dsh-ray logs --profile web --lines 100` / `dsh-ray restart --profile web` |

> 浏览器关闭后，默认安装的常驻服务仍会在后台运行。注意：`dsh-ray reinstall` 会删除旧数据后重装，日常升级请使用 `dsh-ray upgrade --yes` 或 `dsh-ray update`（详见[命令参考](packages/cli/README.md)与[维护说明](scripts/install/maintenance.md)）。

## 按需阅读

| 需要帮助 | 文档 |
| --- | --- |
| 首次安装、场景选择、安装排障 | [安装指南](scripts/install/README.md) |
| 添加或切换模型（含 `traex` / `agy`） | [模型配置](docs/models.md) |
| 飞书绑定、权限与消息排查 | [飞书接入](plugins/lark-channel/docs/setup.md) |
| `dsh-ray` 完整命令、升级与卸载 | [命令参考](packages/cli/README.md) |
| 桌面端左栏「文鳐」控制台插件（`@dsh-ray/owner-console`） | [控制台插件](plugins/owner-console/README.md) |
| 已支持能力与当前限制 | [当前状态](docs/rsi-status.md) · [验收合同](docs/rsi-acceptance.md) |
| 全部插件与共享库清单 | [插件目录](plugins/README.md) · [共享包目录](packages/README.md) |

## 参与开发

开发需要 Node.js（`.node-version` 锁定 `24.22.3`，`engines.node >=24.22.3`）和 `pnpm@11.7.0`。本地与远端只保留 `dev` 与 `main`；日常开发在 `dev` 提交推送，发布验证通过后合入 `main`。

```sh
pnpm install
pnpm check
```

协作规范见[贡献指南](CONTRIBUTING.md)与[安全政策](SECURITY.md)，新增插件见[开发指南](docs/creating-a-plugin.md)，包边界见[架构说明](docs/architecture.md)，Linux 门禁见[Linux 验证环境](docs/linux-validation.md)，发版见[发版指南](docs/releasing.md)。更多资料见[文档索引](docs/README.md)。

[MIT License](LICENSE)
