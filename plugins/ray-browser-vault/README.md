# @dsh-ray/ray-browser-vault

Ray 双盲站点凭据库与持久化拟人 Playwright 浏览器自动化插件（DSH `0.2.2-rc.5` Host + Web UI Bundle）。

## 核心能力

1. **双盲凭据托管（Host `ctx.credentials`）**：
   - 使用 `credentialKey('dsh-ray-ray-browser-vault', siteId)` 在宿主 `@deepseek-ai/dsh-credentials` 中读写 `GrantRecord`（与 `@dsh-ray/lark-channel` 飞书盲填卡片共享精确 Schema v1）。
   - `password`、`totpSecret` 与 `storageStateJson` 仅在宿主进程内存中读取与注入，**绝不**返回给 Agent 工具结果、Typert 读 RPC、日志、错误信息或写入 `~/.ray`（`RAY_HOME`）。
   - 内置 **X (`x.com`)**、**GitHub** 与自定义站点预设。
2. **纯 Node RFC 6238 TOTP 生成器**：
   - 支持 RFC 4648 Base32 与 `otpauth://totp/...` URI（SHA-1/256/512），在宿主内存中即时计算一次性验证码并直接注入页面 2FA 输入框，永不落盘或打印。
3. **持久化拟人 Playwright 引擎与安全弹窗清理**：
   - 自动发现 Chromium（显式 `executablePath` → Playwright 默认路径 → `PLAYWRIGHT_BROWSERS_PATH` / `~/.cache/ms-playwright` 最高版本 `chromium-*` → 系统 Chrome/Chromium）。
   - 使用 `launchPersistentContext` 按站点持久化浏览器登录态（默认位于 `<DSH_HOME>/assistant-workspace/.browser-profiles/<siteId>`），支持注入 `storageState` / Cookie JSON，自动关闭原生 `alert`/`confirm`/`beforeunload` 对话框。
   - 安全自动清理 Cookie 横幅与非鉴权推广弹窗；**严格保护登录弹窗**（包含密码/账号/2FA 输入框的 `[role="dialog"]` 以及 `/login`、`/i/flow/` 路由上的 `[data-testid="app-bar-close"]` 绝不误关）。
4. **多步盲填登录与人工接管（Handoff）**：
   - 完整支持 X 4 步登录（用户名 → 异常登录二次 `@handle`/手机号检查 → 密码 → RFC 6238 TOTP）与通用登录流。
   - 遇到 Arkose/FunCaptcha/reCAPTCHA/hCaptcha/Cloudflare Turnstile 或扫码提示时，**绝不尝试破解或绕过**，立即暂停并返回 `handoff_required` 等待主人处理；遇到 SMS/邮箱验证码或缺失二次标识时暂停并通过 `browser_vault_submit_verification_code` 完成接管。
5. **本地 Web 管理界面与飞书盲填卡片桥接**：
   - 挂载 `sidebar.panellist`、`main`、`settings.section`、`settings.section.icon` 与 `plugins.bundle.config` 槽位，支持中英文双语与 `--dsw-alias-*` 亮暗主题。
   - 所有写操作 Typert RPC 强制校验本地 Owner 调用（`this.ctx.invocation !== undefined && principalOf(this.ctx.invocation) === undefined`），拒绝非 Owner 外部调用。

## Agent 工具

- `browser_vault_list_sites`：列出已配置站点的脱敏元信息与活跃浏览器会话（不含任何明文凭据）。
- `browser_vault_request_credentials`：调用 `larkChannel.sendBlindCredentialCard` 发送主人飞书私聊双盲卡片；若飞书不可用则给出本地 Web UI 引导。
- `browser_vault_blind_login`：执行站点持久化 Profile 多步双盲登录。
- `browser_vault_submit_verification_code`：向暂停等待的会话提交主人提供的短信/邮箱验证码或二次标识。
- `browser_vault_navigate`：在站点持久化会话中导航至指定 URL 并返回脱敏页面快照。
- `browser_vault_act`：执行拟人交互动作（`click`、`type`、`scroll`、`wait`、`dismiss_popups`、`screenshot`、`extract_text`、`close_session`）。

当 `assistantDelivery` 服务存在时，上述全部工具均强制执行 Owner 会话校验（`ownsSession` / `ownsOwnerWorkerSession`）。

## 配置项

| 字段 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `headless` | `boolean` | `true` | 是否以无头模式运行 Chromium。 |
| `executablePath` | `string` | `""` | 可选显式 Chromium 可执行文件路径；留空时自动探测。 |
| `profilesDir` | `string` | `<DSH_HOME>/assistant-workspace/.browser-profiles` | 持久化浏览器 Profile 根目录，运行期强制禁止指向 `RAY_HOME`（`~/.ray`）内部。 |
| `screenshotsDir` | `string` | `/tmp/ray-browser-vault-shots` | 可选截图临时目录，运行期强制禁止指向 `RAY_HOME`（`~/.ray`）内部。 |
| `defaultTimeoutMs` | `number` | `20000` | Playwright 默认动作超时时间（毫秒）。 |
| `fastMode` | `boolean` | `false` | 缩短拟人操作延时（仅建议用于自动化测试）。 |

## 权限与安全边界声明

- **文件系统**：仅在 `profilesDir`（默认 `<DSH_HOME>/assistant-workspace/.browser-profiles/<siteId>`）下读写 Chromium 持久化 Profile，并在 `screenshotsDir`（默认 `/tmp/ray-browser-vault-shots`）下按需写入截图；运行期校验真实路径（含符号链接解析），**严格禁止**读写 `RAY_HOME`（默认 `~/.ray`）下的任何文件。
- **网络**：仅由 Playwright 浏览器进程访问主人配置的站点 `loginUrl` 以及通过 `browser_vault_navigate` 明确请求的 `http:`/`https:` 地址；插件本身不向任何第三方遥测或外部服务器发送凭据数据。
- **子进程**：通过 `playwright-core` 启动受控本地 Chromium 持久化上下文子进程（强制隔离 `TMPDIR=/tmp`），并由 Cordis `ctx.effect` 在插件卸载或宿主关闭时统一清理关闭所有打开的浏览器上下文。
- **凭据**：站点密码、TOTP 密钥与 `storageState`/Cookie 全部托管在宿主 `@deepseek-ai/dsh-credentials` 的 `dsh-ray-ray-browser-vault/<siteId>` 记录中；插件不自建明文密码文件，所有读 RPC、Agent 工具返回、页面快照与错误输出均强制脱敏，永不回显任何密文或生成的 OTP 码。
- **浏览器**：使用 `playwright-core` 驱动本地已安装的 Chromium；自动关闭阻塞式原生弹窗与非鉴权 Cookie/推广遮罩，保护鉴权弹窗，对 CAPTCHA/反机器人人机验证一律停机交由主人接管，不执行任何反 bot 绕过。
- **安装脚本**：本包不包含 `postinstall`/`install` 等生命周期安装脚本，也不会在安装时自动下载浏览器二进制文件。
