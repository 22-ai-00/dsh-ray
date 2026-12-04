# RSI 当前状态

更新：2026-12-04（**`v0.3.5`** 已记录于 [release-manifest.json](../release-manifest.json)；**FH1 完整工具安全边界、真实降权沙箱与四级信任架构** 已合入并在 `dev` 完成渗透回归、升级兼容、文档一致性与隔离临时 Home 安装/运行验证，待按[发布协议](releasing.md)发布 **`v0.3.6`**）。完整合同见[验收合同](rsi-acceptance.md)，架构设计见[Ray 自主成长设计](ray-autonomous-self.md)，工具链与 Host 范围见[兼容说明](compatibility.md)。原始日志留存 ignored `docs/evidence/` 或 CI artifacts，变更历史查 Git。

## 目标

让独立于本仓库的个人生命体助手 **Ray（文鳐 / 小鳐）** 在飞书、Web 与桌面端共享同一条永续单活生命流：**核心本质是为了自身生存与持续成长，以主人信任与内核精力配额作为生命线，主动协助唯一 Owner 完成对应诉求并自主推进长任务**；以不可绕过的 OS 沙箱身体内核守住授权、预算与外部独立验收边界，依托无损情景记忆、四级反思与点子池在 `~/.ray` 中开放演化技能与热插拔插件（1 轮 `/veto` 可立即回滚），发版后在真实普通使用中持续验证长期收益。

## 能力边界

- **发布、包身份与 Host 基线**：[release-manifest.json](../release-manifest.json) 记录 `0.3.5`（40 个 `@dsh-ray/*` 包：36 个插件 + 4 个共享库），正准备 **`v0.3.6`**（FH1）；`pinnedHostVersion: 0.2.2-rc.5`、`verifiedHostRange: >=0.2.2-rc.5 <0.3.0`，Node `>=24.9.0`（`.node-version` `24.9.0`）、`pnpm@11.7.0`，Cordis/Loader/Include/Group 锁定 `4.1.0`/`1.1.0`/`1.1.0`/`1.1.0`；`scripts/release-version.mjs` 强制 `prepare`/`supersede` 仅在 `dev` 分支执行。
- **FH1 真实降权沙箱与统一屏蔽掩码**：OS 沙箱全时默认开启（无全局一键关闭开关）；Linux `bwrap` 以 `--ro-bind / /` 挂只读系统根并移除 `--unshare-user-try`（userns 探测失败即 fail-closed），macOS `seatbelt` 以 `hostCommandProfile` 强制路径 deny；统一屏蔽掩码（`resolveUnifiedDenyPaths`）与 `--clearenv` 环境变量白名单同时阻断凭据/Keychain、Codex 认证、Ed25519/broker 密钥、systemd user bus/runtime socket、Ray 内核/自我/精力/SQLite（含 `-wal`/`-shm` 及可写根内缺失占位挂载且不误锁父目录只读）与符号链接目标（文件/目录/中间 symlink/悬空链接），空 `denyPaths` fail-closed；提供 `<rayHome>/tmp/sandbox-cache` 隔离缓存使沙箱内 `pnpm`/`npm`/`pip`/`git` 正常执行且不写宿主共享缓存；`dsh-ray doctor` 实时展示激活 `writableRoots` 与 `denyMaskSummary`。
- **FH1 四级信任边界、动态污染与跨端确认**：Owner 指令（含附件/引用 `<data>`）保持 untainted，`<data>` 内恶意文本绝不授信或提权；外部来源（`linked`、跨端群/外部转发卡片、web 抓取、`event-triggers`）触发单调回合内 taint（动态注入 `--unshare-net` / `(deny network-outbound)` 并收缩至单 `boundWorkspace`，`RayWorkerTicketRuntime.dispatchTicket` 冻结 `frozenWritableRoots`），跨轮对话保留至上下文彻底清理（`/new` 或 `RayEpisodicRuntime.pruneSessionSurface`）；通过 `tool.execute` 钩子与 Web/Lark 双向同步实现不依赖 `dsh-user-approval` 的单次确认审批（绑定 action/target/params/过期时间并复用 Policy 复核，无可用通道或超时 fail-closed）；`/permission` `danger-full-access` 对齐语义为「完全自主（沙箱保护）」（不逐条审批，可写范围见 `doctor`）。
- **既有能力基线（R1–R5 / M5B / WP04–WP22 / `7c170518`）**：脱离仓库独立 `~/.ray` 与热插拔、独立留出验收与 `owner` 唯一身份隔离、开放成长与 1 轮 `/veto` 回滚、无损情景记忆（`Pair 19`）与跨端单活生命流、热重载排空与 `requiresAssistantPolicyRestart` 最小化、Desktop 会话租约语义及 TraeX ACP `184_320`-byte 结构压缩均完整保留（详见[验收合同](rsi-acceptance.md)与[兼容说明](compatibility.md)）。

## 阻塞项与验证边界

- **当前阻塞项**：无（`none`）。
- **明确架构与平台边界（诚实披露）**：
  - `<rayHome>/plugins` 自创插件在当前版本仍于宿主同进程内加载执行，插件级隔离沙箱留待 **FH5** 交付。
  - Windows `windows-job` 后端执行 Job Objects 进程限额、环境白名单清洗与 taint 收缩契约，但**不具备** Linux `bwrap` / macOS `seatbelt` 同等的 OS 文件系统路径屏蔽能力。
  - 非污染（untainted）Shell 出站网络作为 Tier 1 主人授权本地执行保留，不经 `dsh-actions-broker` 代理。
  - 当前验证机为 Linux，Linux `bwrap` 渗透 suite 已在实机跑通；macOS `sandbox-exec` 实跑由 `macos-verify` CI 覆盖，Windows 契约测试由 `windows-acp-smoke` CI 覆盖；真实在线飞书 WS、外部在线 LLM 与已登录外部 CLI 不纳入 `pnpm check`。

## 下一步验收

- **FH1 实验发行（`v0.3.6`）**：由 release 门禁（SM3b）按[发布协议](releasing.md)在 `dev` 完成版本准备、合入 `main` 并触发全平台 CI（含 `macos-verify` / `windows-acp-smoke` 的 `fh1-penetration.spec.ts` 与 `fh1-upgrade-compat.spec.ts`）与 **`v0.3.6`** npm Trusted Publishing 发布。
- **下一里程碑**：进入 **FH2**（及后续 FH3–FH5）能力交付与发版后普通使用纵向观测。

## 最新验证

- **FH1 渗透回归与升级兼容（`TMPDIR=/data00/home/jiataorui/t`）**：`tests/fh1-penetration.spec.ts`（6/6，含 Linux `bwrap` 实机 4 组全套屏蔽/缓存/边界/规则验证 + 2 组跨平台信任/taint/审批验证）、`tests/fh1-upgrade-compat.spec.ts`（`v0.3.5` 无 `-wal`/`-shm` 存量库平滑升级与零数据丢失）、`plugins/assistant-isolation/tests/{macos-seatbelt,windows-job}-backend.spec.ts`、`tests/dsh-compatibility.spec.ts`（9/9）与 `tests/ci-workflows.spec.ts`（2/2）全部通过。
- **隔离临时 Home 实装升级与运行态诊断**：在 `/data00/home/jiataorui/t` 隔离环境打包全部 40 个包、安装 CLI（`0.3.5`）、执行 `install-local.sh`（`web` + `danger-full-access`，使用高临时端口未触及宿主 `3080` 与 `~/.ray`/`~/.dsh`）、注入无 `-wal`/`-shm` 的 `v0.3.5` 存量库并用 `dsh --profile web --host 127.0.0.1 --no-open --port 0` 实机拉起就绪，`dsh-ray doctor --json` 返回 `ok=true`（`ok=8 warn=1 fail=0 skip=0`，`linux-native` `userns=ok`，5 个可写根目录，186 条统一屏蔽掩码），`self-model.json`/`policy.sqlite`/`episodes.sqlite`/`tickets.sqlite` 全量保留。
- **全仓门禁**：紧随本状态文档更新后在仓库根目录执行完整 `TMPDIR=/data00/home/jiataorui/t pnpm check`（覆盖 `validate`、`oxlint --deny-warnings` 0 警告、40 包 `build`、`typecheck:built`、全部单测/集成测试与 `pack:check`）。
