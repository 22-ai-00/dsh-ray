import { mkdtempSync, readFileSync, rmSync, symlinkSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import {
  credentialKey,
  credentialKeyId,
  credentialKeyScope,
  type CredentialKey,
  type CredentialRecord,
  type CredentialRecordEntry,
} from '@deepseek-ai/dsh-credentials'
import type { ToolDefinition, ToolRunContext, ToolsService } from '@deepseek-ai/dsh-tools'
import { remoteErrorOf } from '@deepseek-ai/dsh-typert-protocol'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { apply as applyClient } from '../src/client.ts'
import {
  BrowserEngine,
  BrowserVaultService,
  CREDENTIAL_SCOPE,
  CredentialVaultStore,
  apply,
  assertOutsideRayHome,
  decodeBase32,
  generateTotpCode,
  maskUsername,
  name,
  normalizeSiteId,
  normalizeTotpSecretInput,
  parseStorageStateJson,
  parseTotpSecretInput,
  registerBrowserVaultTools,
  version,
} from '../src/index.ts'

const manifest = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8')) as {
  version: string
}

class InMemoryCredentialProvider {
  readonly records = new Map<string, CredentialRecord>()

  async readRecord(key: CredentialKey): Promise<CredentialRecord | undefined> {
    const val = this.records.get(String(key))
    return val === undefined ? undefined : structuredClone(val)
  }

  async listRecords(): Promise<readonly CredentialRecordEntry[]> {
    return [...this.records.entries()].map(([key, record]) => ({
      key: key as CredentialKey,
      kind: record.kind,
    }))
  }

  async modifyRecord(
    key: CredentialKey,
    mutate: (current: CredentialRecord | undefined) => Promise<CredentialRecord | undefined>,
  ): Promise<CredentialRecord | undefined> {
    const current = await this.readRecord(key)
    const next = await mutate(current)
    if (next !== undefined) {
      this.records.set(String(key), structuredClone(next))
      return structuredClone(next)
    }
    return current
  }

  async deleteRecord(key: CredentialKey): Promise<void> {
    this.records.delete(String(key))
  }
}

function makeFakeContext(options: {
  credentials?: InMemoryCredentialProvider
  larkChannel?: unknown
  assistantDelivery?: unknown
  invocation?: unknown
} = {}): Context {
  const services: Record<string, unknown> = {
    credentials: options.credentials,
    larkChannel: options.larkChannel,
    assistantDelivery: options.assistantDelivery,
  }
  const ctx = {
    logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn() },
    invocation: options.invocation,
    get: (serviceName: string) => services[serviceName],
    effect: vi.fn(() => () => {}),
    provide: vi.fn(),
    set: vi.fn(),
  }
  return ctx as unknown as Context
}

const tempDirs: string[] = []
function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix))
  tempDirs.push(dir)
  return dir
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!
    rmSync(dir, { recursive: true, force: true })
  }
})

describe('dsh-ray-ray-browser-vault identity and Cordis entry', () => {
  it('exposes stable plugin identity matching manifest and credential scope', () => {
    expect(name).toBe('dsh-ray-ray-browser-vault')
    expect(CREDENTIAL_SCOPE).toBe(name)
    expect(version).toBe(manifest.version)
  })

  it('loads cleanly through the Cordis entrypoint', () => {
    const info = vi.fn()
    const profilesDir = makeTempDir('rbv-entry-profiles-')
    apply({ logger: { info } } as unknown as Context, { profilesDir })
    expect(info).toHaveBeenCalledOnce()
  })
})

describe('RFC 6238 TOTP & Base32', () => {
  // RFC 6238 Appendix B test seed: ASCII "12345678901234567890"
  const RFC_SHA1_BASE32 = 'GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ'
  // RFC 6238 SHA-256 32-byte seed: "12345678901234567890123456789012"
  const RFC_SHA256_BASE32 = 'GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQGEZA'
  // RFC 6238 SHA-512 64-byte seed
  const RFC_SHA512_BASE32 =
    'GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQGEZDGNA'

  it('matches official RFC 6238 SHA-1, SHA-256, and SHA-512 test vectors', () => {
    expect(decodeBase32(RFC_SHA1_BASE32).toString('ascii')).toBe('12345678901234567890')

    // t = 59s
    expect(generateTotpCode(RFC_SHA1_BASE32, { nowMs: 59_000, digits: 8, period: 30, algorithm: 'SHA1' })).toBe('94287082')
    expect(generateTotpCode(RFC_SHA1_BASE32, { nowMs: 59_000, digits: 6, period: 30, algorithm: 'SHA1' })).toBe('287082')
    expect(generateTotpCode(RFC_SHA256_BASE32, { nowMs: 59_000, digits: 8, period: 30, algorithm: 'SHA256' })).toBe('46119246')
    expect(generateTotpCode(RFC_SHA512_BASE32, { nowMs: 59_000, digits: 8, period: 30, algorithm: 'SHA512' })).toBe('90693936')

    // t = 1111111109s
    expect(generateTotpCode(RFC_SHA1_BASE32, { nowMs: 1_111_111_109_000, digits: 8, period: 30, algorithm: 'SHA1' })).toBe('07081804')
    expect(generateTotpCode(RFC_SHA1_BASE32, { nowMs: 1_111_111_109_000, digits: 6, period: 30, algorithm: 'SHA1' })).toBe('081804')

    // t = 1234567890s
    expect(generateTotpCode(RFC_SHA1_BASE32, { nowMs: 1_234_567_890_000, digits: 8, period: 30, algorithm: 'SHA1' })).toBe('89005924')
  })

  it('parses and normalizes otpauth://totp/ URIs and spaced lowercase Base32', () => {
    const parsed = parseTotpSecretInput(`otpauth://totp/X:alice@example.com?secret=${RFC_SHA1_BASE32.toLowerCase()}&issuer=X&digits=6&period=30&algorithm=SHA1`)
    expect(parsed).toEqual({
      secret: RFC_SHA1_BASE32,
      digits: 6,
      period: 30,
      algorithm: 'SHA1',
    })
    expect(normalizeTotpSecretInput('jbsw y3dp-ehpk 3pxp====')).toBe('JBSWY3DPEHPK3PXP')
    expect(generateTotpCode(`otpauth://totp/X?secret=${RFC_SHA1_BASE32}&algorithm=SHA1`, { nowMs: 59_000 })).toBe('287082')

    const customUri = normalizeTotpSecretInput(`otpauth://totp/Custom?secret=${RFC_SHA256_BASE32}&algorithm=SHA256&digits=8&period=30`)
    expect(generateTotpCode(customUri, { nowMs: 59_000 })).toBe('46119246')
  })

  it('never leaks raw secret input in Base32/otpauth parse errors', () => {
    const badSecret = 'SUPER_BAD_SECRET_!@#999'
    expect(() => decodeBase32(badSecret)).toThrow(/Invalid Base32/)
    try {
      decodeBase32(badSecret)
    } catch (error) {
      expect(String(error)).not.toContain(badSecret)
    }
  })
})

describe('Double-blind CredentialVaultStore & RAY_HOME isolation', () => {
  it('normalizes siteId aliases, enforces schema, preserves blank secrets on update, and redacts all read outputs', async () => {
    expect(normalizeSiteId('x.com')).toBe('x')
    expect(normalizeSiteId('Twitter.com')).toBe('x')
    expect(normalizeSiteId('TWITTER')).toBe('x')
    expect(normalizeSiteId('github')).toBe('github')
    expect(() => normalizeSiteId('Bad_Site!')).toThrow(/Invalid siteId/)
    expect(maskUsername('alice.wonder@example.com')).toBe('al***@example.com')
    expect(maskUsername('@alice_handle')).toBe('@al***')

    const creds = new InMemoryCredentialProvider()
    const ctx = makeFakeContext({ credentials: creds })
    const vault = new CredentialVaultStore(ctx)
    const profilesDir = makeTempDir('rbv-vault-profiles-')

    const secretPassword = 'TopSecretPassword!42'
    const secretTotp = 'JBSWY3DPEHPK3PXP'
    const cookieValue = 'ultra_secret_auth_token_987654'
    const storageJson = JSON.stringify({
      cookies: [{ name: 'auth_token', value: cookieValue, domain: '.x.com', path: '/' }],
    })

    const created = await vault.upsertSite({
      siteId: 'x.com',
      username: 'alice@example.com',
      password: secretPassword,
      totpSecret: `otpauth://totp/X?secret=${secretTotp}`,
      secondaryIdentifier: '@alice_handle',
      storageStateJson: storageJson,
      notes: 'Primary X account',
    }, profilesDir)

    expect(created.siteId).toBe('x')
    expect(created.label).toBe('X (x.com)')
    expect(created.loginUrl).toBe('https://x.com/i/flow/login')
    expect(created.maskedUsername).toBe('al***@example.com')
    expect(created.hasPassword).toBe(true)
    expect(created.hasTotp).toBe(true)
    expect(created.hasStorageState).toBe(true)
    expect(created.updatedVia).toBe('web-ui')

    // Ensure raw GrantRecord matches exact shared schema under credentialKey('dsh-ray-ray-browser-vault', 'x')
    const rawKey = credentialKey(CREDENTIAL_SCOPE, 'x')
    expect(credentialKeyScope(rawKey)).toBe('dsh-ray-ray-browser-vault')
    expect(credentialKeyId(rawKey)).toBe('x')
    const rawRecord = await creds.readRecord(rawKey)
    expect(rawRecord?.kind).toBe('grant')
    const payload = (rawRecord as { payload: Record<string, unknown> }).payload
    expect(payload['schemaVersion']).toBe(1)
    expect(payload['password']).toBe(secretPassword)
    expect(payload['totpSecret']).toBe(secretTotp)
    expect(payload['secondaryIdentifier']).toBe('@alice_handle')
    expect(payload['storageStateJson']).toBe(storageJson)

    // Blank password/TOTP update preserves existing secrets
    await vault.upsertSite({
      siteId: 'x',
      username: 'alice@example.com',
      password: '',
      totpSecret: '',
      notes: 'Updated note',
    }, profilesDir)
    const afterBlankUpdate = await vault.readSecretRecordForHostUse('x')
    expect(afterBlankUpdate?.password).toBe(secretPassword)
    expect(afterBlankUpdate?.totpSecret).toBe(secretTotp)
    expect(afterBlankUpdate?.notes).toBe('Updated note')

    // clearTotp: true clears TOTP while keeping password
    const afterClear = await vault.upsertSite({
      siteId: 'x',
      username: 'alice@example.com',
      clearTotp: true,
    }, profilesDir)
    expect(afterClear.hasTotp).toBe(false)
    expect(afterClear.hasPassword).toBe(true)

    // Double-blind guarantee: serialized summaries never contain secrets
    const listed = await vault.listSites(profilesDir)
    const serialized = JSON.stringify({ created, afterClear, listed })
    expect(serialized).not.toContain(secretPassword)
    expect(serialized).not.toContain(secretTotp)
    expect(serialized).not.toContain(cookieValue)
    expect(serialized).not.toContain('alice@example.com')

    // StorageState parser accepts both array and object forms
    expect(parseStorageStateJson(storageJson).cookies).toHaveLength(1)
    expect(parseStorageStateJson(JSON.stringify([{ name: 'sid', value: 'abc', url: 'https://example.com' }])).cookies).toHaveLength(1)
  })

  it('fails closed when profilesDir or screenshotsDir resolves inside RAY_HOME (including symlinks)', () => {
    const fakeRayHome = makeTempDir('rbv-ray-home-')
    const outsideDir = makeTempDir('rbv-outside-')
    const symlinkIntoRayHome = join(outsideDir, 'sneaky-link')
    symlinkSync(fakeRayHome, symlinkIntoRayHome)
    const env = { ...process.env, RAY_HOME: fakeRayHome }

    expect(() => assertOutsideRayHome(fakeRayHome, 'profilesDir', env)).toThrow(/RAY_HOME isolation violation/)
    expect(() => assertOutsideRayHome(join(fakeRayHome, 'browser-profiles'), 'profilesDir', env)).toThrow(/RAY_HOME isolation violation/)
    expect(() => assertOutsideRayHome(join(symlinkIntoRayHome, 'x'), 'profilesDir', env)).toThrow(/RAY_HOME isolation violation/)
    expect(assertOutsideRayHome(join(outsideDir, 'safe-profiles'), 'profilesDir', env)).toBe(join(outsideDir, 'safe-profiles'))
  })
})

function makeServiceContext(options: {
  credentials?: InMemoryCredentialProvider
  larkChannel?: unknown
  invocation?: unknown
} = {}): Context {
  const ctx = new Context()
  if (options.credentials !== undefined) {
    ctx.provide('credentials' as never, options.credentials as never)
  }
  if (options.larkChannel !== undefined) {
    ctx.provide('larkChannel' as never, options.larkChannel as never)
  }
  ctx.provide('invocation' as never, options.invocation as never)
  return ctx
}

describe('Owner-guarded BrowserVaultService Typert RPCs', () => {
  it('rejects non-owner principalOf and missing invocation on all mutating RPCs, and allows owner invocation', async () => {
    const creds = new InMemoryCredentialProvider()
    const sendBlindCredentialCard = vi.fn(async () => ({
      sent: true,
      operationId: 'op-123',
      messageId: 'msg-123',
      chatId: 'oc_dm_1',
      expiresAt: Date.now() + 60_000,
    }))
    const profilesDir = makeTempDir('rbv-rpc-profiles-')
    const screenshotsDir = makeTempDir('rbv-rpc-shots-')
    const engine = new BrowserEngine({ profilesDir, screenshotsDir, fastMode: true })

    // 1. Missing invocation -> PERMISSION_DENIED on every mutating RPC
    const noInvCtx = makeServiceContext({ credentials: creds, larkChannel: { sendBlindCredentialCard }, invocation: undefined })
    const noInvService = new BrowserVaultService(noInvCtx, new CredentialVaultStore(noInvCtx), engine)

    for (const call of [
      () => noInvService.upsertSite('x', 'X', 'https://x.com/i/flow/login', 'alice', 'pw123', '', false, '', ''),
      () => noInvService.deleteSite('x'),
      () => noInvService.importStorageState('x', 'X', 'https://x.com/i/flow/login', 'alice', '[]'),
      () => noInvService.sendFeishuBlindCard('x', 'X', 'https://x.com/i/flow/login', 'alice', ''),
      () => noInvService.closeSession('x'),
    ]) {
      await expect(call()).rejects.toSatisfy((err: unknown) => remoteErrorOf(err)?.code === 'PERMISSION_DENIED')
    }

    // 2. Non-owner external peer principal -> PERMISSION_DENIED on every mutating RPC
    const externalCtx = makeServiceContext({
      credentials: creds,
      larkChannel: { sendBlindCredentialCard },
      invocation: { peer: { principal: { kind: 'external-guest', id: 'g1' } } },
    })
    const externalService = new BrowserVaultService(externalCtx, new CredentialVaultStore(externalCtx), engine)

    for (const call of [
      () => externalService.upsertSite('x', 'X', 'https://x.com/i/flow/login', 'alice', 'pw123', '', false, '', ''),
      () => externalService.deleteSite('x'),
      () => externalService.importStorageState('x', 'X', 'https://x.com/i/flow/login', 'alice', '[]'),
      () => externalService.sendFeishuBlindCard('x', 'X', 'https://x.com/i/flow/login', 'alice', ''),
      () => externalService.closeSession('x'),
    ]) {
      await expect(call()).rejects.toSatisfy((err: unknown) => remoteErrorOf(err)?.code === 'PERMISSION_DENIED')
    }

    // 3. Owner invocation (`principal.kind === 'owner'`, so `principalOf === undefined`) -> Allowed
    const ownerCtx = makeServiceContext({
      credentials: creds,
      larkChannel: { sendBlindCredentialCard },
      invocation: { peer: { principal: { kind: 'owner' } } },
    })
    const ownerService = new BrowserVaultService(ownerCtx, new CredentialVaultStore(ownerCtx), engine)

    const secretPw = 'OwnerOnlySecret#777'
    const saveRes = await ownerService.upsertSite('x', 'X (x.com)', 'https://x.com/i/flow/login', 'alice@example.com', secretPw, 'JBSWY3DPEHPK3PXP', false, '@alice', 'notes')
    expect(saveRes.ok).toBe(true)
    expect(saveRes.site?.hasPassword).toBe(true)
    expect(saveRes.site?.hasTotp).toBe(true)

    const status = await ownerService.status()
    expect(status.credentialsAvailable).toBe(true)
    expect(status.larkChannelAvailable).toBe(true)
    expect(status.sites).toHaveLength(1)
    expect(JSON.stringify(status)).not.toContain(secretPw)
    expect(JSON.stringify(status)).not.toContain('JBSWY3DPEHPK3PXP')

    const cardReceipt = await ownerService.sendFeishuBlindCard('x', 'X (x.com)', 'https://x.com/i/flow/login', 'alice@example.com', '@alice')
    expect(cardReceipt.sent).toBe(true)
    expect(sendBlindCredentialCard).toHaveBeenCalledWith(expect.objectContaining({
      siteId: 'x',
      credentialScope: 'dsh-ray-ray-browser-vault',
      usernameHint: 'alice@example.com',
      secondaryIdentifierHint: '@alice',
    }))

    const delRes = await ownerService.deleteSite('x')
    expect(delRes.ok).toBe(true)
    expect(await ownerService.listSites()).toEqual([])
    await engine.disposeAll()
  })
})

describe('Agent tools Owner-session guard & Feishu blind card bridge', () => {
  it('registers all 6 tools, enforces assistantDelivery Owner session guard, and bridges/falls back for Feishu card', async () => {
    const creds = new InMemoryCredentialProvider()
    const sendBlindCredentialCard = vi.fn(async () => ({
      sent: true,
      operationId: 'op-tool-1',
      messageId: 'om_1',
      chatId: 'oc_owner_dm',
      expiresAt: 1_900_000_000_000,
    }))
    const assistantDelivery = {
      ownsSession: (sid: string) => sid === 'owner-session-1',
      workerTicketsRuntime: () => ({
        ownsOwnerWorkerSession: (sid: string) => sid === 'owner-worker-1',
      }),
    }
    const ctx = makeFakeContext({
      credentials: creds,
      larkChannel: { sendBlindCredentialCard },
      assistantDelivery,
    })
    const vault = new CredentialVaultStore(ctx)
    const profilesDir = makeTempDir('rbv-tools-profiles-')
    const engine = new BrowserEngine({ profilesDir, fastMode: true })

    const registered = new Map<string, ToolDefinition>()
    const fakeTools = {
      register: (def: ToolDefinition) => {
        registered.set(def.name, def)
        return () => registered.delete(def.name)
      },
    } as unknown as ToolsService

    const dispose = registerBrowserVaultTools(ctx, fakeTools, vault, engine)
    expect([...registered.keys()].sort()).toEqual([
      'browser_vault_act',
      'browser_vault_blind_login',
      'browser_vault_list_sites',
      'browser_vault_navigate',
      'browser_vault_request_credentials',
      'browser_vault_submit_verification_code',
    ])

    const makeExec = (sessionId?: string): ToolRunContext => ({
      agent: sessionId === undefined ? undefined : { session: { id: sessionId } },
      signal: new AbortController().signal,
    } as unknown as ToolRunContext)

    // Non-owner session must be rejected
    const listTool = registered.get('browser_vault_list_sites')!
    await expect(listTool.execute({}, makeExec('non-owner-session'))).rejects.toThrow(/PERMISSION_DENIED/)
    await expect(listTool.execute({}, makeExec(undefined))).rejects.toThrow(/PERMISSION_DENIED/)

    // Owner session & owner-worker session are allowed
    const ownerList = await listTool.execute({}, makeExec('owner-session-1')) as { sites: unknown[] }
    expect(ownerList.sites).toEqual([])
    const workerList = await listTool.execute({}, makeExec('owner-worker-1')) as { sites: unknown[] }
    expect(workerList.sites).toEqual([])

    // Feishu blind card bridge
    const reqTool = registered.get('browser_vault_request_credentials')!
    const sent = await reqTool.execute(
      { siteId: 'x.com', usernameHint: 'alice@example.com', secondaryIdentifierHint: '@alice' },
      makeExec('owner-session-1'),
    ) as { sent: boolean; channel: string; operationId: string }
    expect(sent.sent).toBe(true)
    expect(sent.channel).toBe('feishu-dm')
    expect(sent.operationId).toBe('op-tool-1')
    expect(sendBlindCredentialCard).toHaveBeenCalledWith(expect.objectContaining({
      siteId: 'x',
      label: 'X (x.com)',
      loginUrl: 'https://x.com/i/flow/login',
      credentialScope: 'dsh-ray-ray-browser-vault',
      callerSessionId: 'owner-session-1',
    }))

    // Fallback when larkChannel is absent
    const fallbackCtx = makeFakeContext({ credentials: creds })
    const fallbackToolsMap = new Map<string, ToolDefinition>()
    registerBrowserVaultTools(
      fallbackCtx,
      { register: (d: ToolDefinition) => { fallbackToolsMap.set(d.name, d); return () => {} } } as unknown as ToolsService,
      new CredentialVaultStore(fallbackCtx),
      engine,
    )
    const fallbackRes = await fallbackToolsMap.get('browser_vault_request_credentials')!.execute(
      { siteId: 'x' },
      makeExec('any'),
    ) as { sent: boolean; channel: string; guidance: string }
    expect(fallbackRes.sent).toBe(false)
    expect(fallbackRes.channel).toBe('web-ui-fallback')
    expect(fallbackRes.guidance).toMatch(/Web UI|Browser Vault/)

    dispose()
    expect(registered.size).toBe(0)
    await engine.disposeAll()
  })
})

describe('Web Client slot registrations', () => {
  it('mounts TYPERT_REMOTE, registers all 5 slots, and disposes cleanly', async () => {
    const mounted: unknown[] = []
    const unmount = vi.fn(async () => {})
    const slotsRegistered: Array<{ name: string; id?: string; key?: string }> = []
    const slotDisposers: Array<ReturnType<typeof vi.fn>> = []
    let injectedDeps: readonly string[] = []

    const fakeClientCtx = {
      remote: {
        $mount: vi.fn(async (contrib: unknown) => {
          mounted.push(contrib)
          return unmount
        }),
      },
      get: () => undefined,
      inject: (deps: readonly string[], cb: (runtime: unknown) => () => void) => {
        injectedDeps = deps
        const teardown = cb({
          remote: { browserVault: {} },
          slots: {
            inject: (_slot: string, factory: () => () => void) => factory(),
            register: (opts: { name: string; id?: string; key?: string }) => {
              slotsRegistered.push(opts)
              const d = vi.fn()
              slotDisposers.push(d)
              return d
            },
          },
        })
        return {
          dispose: async () => { teardown() },
        }
      },
    }

    const dispose = await applyClient(fakeClientCtx as never)
    expect(mounted).toHaveLength(1)
    expect(injectedDeps).toEqual(['remote.browserVault', 'slots'])
    expect(slotsRegistered.map(s => `${s.name}:${s.id ?? s.key}`)).toEqual([
      'sidebar.panellist:ray-browser-vault',
      'main:ray-browser-vault',
      'settings.section:ray-browser-vault',
      'settings.section.icon:ray-browser-vault',
      'plugins.bundle.config:@dsh-ray/ray-browser-vault',
    ])

    await dispose()
    expect(unmount).toHaveBeenCalledOnce()
    for (const d of slotDisposers) expect(d).toHaveBeenCalledOnce()
  })
})
