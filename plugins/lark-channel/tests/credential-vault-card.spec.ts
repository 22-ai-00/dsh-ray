import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import { AssistantDeliveryService, type DeliveryAdapter, type DeliveryAdapterContext } from '@dsh-ray/assistant-delivery'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { LarkDeliveryAdapter } from '../src/adapter.ts'
import {
  buildCredentialVaultKey,
  buildLarkCredentialVaultCardData,
  DEFAULT_CREDENTIAL_VAULT_SCOPE,
  LarkCredentialVaultError,
  maskAccountIdentifier,
  normalizeTotpSecretInput,
  normalizeVaultSiteId,
  parseLarkCredentialVaultCallback,
  signLarkCredentialVaultAction,
  verifyLarkCredentialVaultAction,
  type LarkCredentialVaultActionPayload,
} from '../src/credential-vault-card.ts'
import { renderLarkMessage } from '../src/sdk.ts'
import { LarkChannelService } from '../src/service.ts'
import type {
  LarkCardAction,
  LarkSendInput,
  LarkTransport,
  LarkTransportHandlers,
} from '../src/types.ts'

const TEST_SECRET = 'lark-credential-vault-test-secret-0123456789'

interface FakeTransportRig {
  transport: LarkTransport
  sent: Array<{ chatId: string; input: LarkSendInput; requestKey?: string }>
  triggerCardAction(action: LarkCardAction): Promise<unknown>
}

function createFakeTransport(): FakeTransportRig {
  let handlers: LarkTransportHandlers | undefined
  const sent: Array<{ chatId: string; input: LarkSendInput; requestKey?: string }> = []
  const transport: LarkTransport = {
    subscribe: h => {
      handlers = h
      return () => { handlers = undefined }
    },
    connect: async () => {},
    disconnect: async () => {},
    addReaction: async () => 'rxn_1',
    createProgress: async () => ({ cotId: 'cot_1', messageId: 'om_cot_1' }),
    writeProgress: async () => {},
    send: async (chatId, input, options) => {
      sent.push({ chatId, input, ...(options?.requestKey === undefined ? {} : { requestKey: options.requestKey }) })
      return { messageId: `om_vault_${sent.length}` }
    },
  }
  return {
    transport,
    sent,
    triggerCardAction: async action => {
      if (handlers === undefined) throw new Error('transport not subscribed')
      return await handlers.cardAction(action)
    },
  }
}

describe('Lark blind credential vault card (HMAC, normalization, Card 2.0, Owner-DM bypass)', () => {
  const tempDirs: string[] = []
  const contexts: Context[] = []

  afterEach(async () => {
    vi.restoreAllMocks()
    while (contexts.length > 0) {
      await contexts.pop()!.fiber.dispose()
    }
    while (tempDirs.length > 0) {
      await rm(tempDirs.pop()!, { recursive: true, force: true })
    }
  })

  test('signs, verifies, and rejects tampered, expired, non-canonical, and non-DM tokens', () => {
    const basePayload: LarkCredentialVaultActionPayload = {
      version: 1,
      channel: 'lark',
      account: 'primary',
      tenant: 'tenant-a',
      operationId: 'vault_op_1',
      chatId: 'oc_dm_owner',
      conversationKind: 'dm',
      ownerUser: 'ou_owner',
      credentialScope: DEFAULT_CREDENTIAL_VAULT_SCOPE,
      defaultSiteId: 'x',
      issuedAt: 1_000,
      expiresAt: 10_000,
      action: 'submit_form',
    }
    const token = signLarkCredentialVaultAction(TEST_SECRET, basePayload)
    expect(verifyLarkCredentialVaultAction(TEST_SECRET, token, 5_000)).toEqual(basePayload)
    expect(parseLarkCredentialVaultCallback({ credentialVault: token })).toEqual({ credentialVault: token })

    // Extra property rejected
    expect(() => parseLarkCredentialVaultCallback({ credentialVault: token, extra: true })).toThrow(LarkCredentialVaultError)
    // Expiry boundary rejected with code 'expired'
    try {
      verifyLarkCredentialVaultAction(TEST_SECRET, token, 10_000)
      expect.unreachable('expected expired error')
    } catch (error) {
      expect(error).toBeInstanceOf(LarkCredentialVaultError)
      expect((error as LarkCredentialVaultError).code).toBe('expired')
    }
    // Tampered signature rejected
    expect(() => verifyLarkCredentialVaultAction(TEST_SECRET, `${token.slice(0, -2)}AA`, 5_000)).toThrow(LarkCredentialVaultError)
    // Wrong secret rejected
    expect(() => verifyLarkCredentialVaultAction('wrong-secret-value-0123456789', token, 5_000)).toThrow(LarkCredentialVaultError)
    // Short secret rejected
    expect(() => signLarkCredentialVaultAction('short', basePayload)).toThrow(LarkCredentialVaultError)
    // Non-DM conversationKind rejected even when signing
    expect(() => signLarkCredentialVaultAction(TEST_SECRET, {
      ...basePayload,
      conversationKind: 'group' as unknown as 'dm',
    })).toThrow(LarkCredentialVaultError)
    // Invalid scope rejected
    expect(() => signLarkCredentialVaultAction(TEST_SECRET, {
      ...basePayload,
      credentialScope: 'Invalid_Scope',
    })).toThrow(LarkCredentialVaultError)
  })

  test('normalizes siteId aliases, TOTP Base32/otpauth secrets without echoing secrets, and masks identifiers', () => {
    expect(normalizeVaultSiteId('x')).toBe('x')
    expect(normalizeVaultSiteId('X.COM')).toBe('x')
    expect(normalizeVaultSiteId(' twitter ')).toBe('x')
    expect(normalizeVaultSiteId('twitter.com')).toBe('x')
    expect(normalizeVaultSiteId('GitHub')).toBe('github')
    expect(buildCredentialVaultKey(DEFAULT_CREDENTIAL_VAULT_SCOPE, 'twitter.com')).toBe('dsh-ray-ray-browser-vault/x')
    expect(() => normalizeVaultSiteId('../etc/passwd')).toThrow(LarkCredentialVaultError)
    expect(() => normalizeVaultSiteId('123site')).toThrow(LarkCredentialVaultError)
    expect(() => normalizeVaultSiteId('')).toThrow(LarkCredentialVaultError)

    expect(normalizeTotpSecretInput('')).toBeUndefined()
    expect(normalizeTotpSecretInput('   ')).toBeUndefined()
    expect(normalizeTotpSecretInput('jbsw-y3dp ehpk 3pxp====')).toBe('JBSWY3DPEHPK3PXP')
    expect(
      normalizeTotpSecretInput('otpauth://totp/X:alice?secret=jbswy3dpehpk3pxp&issuer=X'),
    ).toBe('JBSWY3DPEHPK3PXP')

    const badSecret = 'not-valid-base32-SECRET999!'
    try {
      normalizeTotpSecretInput(badSecret)
      expect.unreachable('expected invalid TOTP error')
    } catch (error) {
      expect(error).toBeInstanceOf(LarkCredentialVaultError)
      expect((error as Error).message).not.toContain(badSecret)
    }

    expect(maskAccountIdentifier('alice.smith@example.com')).toBe('al***h@example.com')
    expect(maskAccountIdentifier('@alice_x')).toBe('@al***x')
    expect(maskAccountIdentifier('al')).toBe('a*')
    expect(maskAccountIdentifier('alice123')).toBe('al***23')
  })

  test('renders Card 2.0 blind form and read-only result card without leaking secrets', () => {
    const card = buildLarkCredentialVaultCardData(TEST_SECRET, {
      channel: 'lark',
      account: 'primary',
      tenant: 'tenant-a',
      operationId: 'vault_op_render',
      chatId: 'oc_dm',
      ownerUser: 'ou_owner',
      credentialScope: DEFAULT_CREDENTIAL_VAULT_SCOPE,
      siteId: 'x.com',
      usernameHint: 'alice@example.com',
      secondaryIdentifierHint: '@alice_x',
      issuedAt: 1_000,
      expiresAt: 100_000,
    })
    const rendered = renderLarkMessage({ credentialVault: card })
    expect(rendered.msgType).toBe('interactive')
    expect(Buffer.byteLength(rendered.content, 'utf8')).toBeLessThanOrEqual(28 * 1024)

    const parsed = JSON.parse(rendered.content) as {
      schema: string
      config: { update_multi: boolean; enable_forward_interaction: boolean }
      body: { elements: Array<Record<string, unknown>> }
    }
    expect(parsed.schema).toBe('2.0')
    expect(parsed.config.update_multi).toBe(true)
    expect(parsed.config.enable_forward_interaction).toBe(false)
    expect(rendered.content).toContain('ctx.credentials')
    expect(rendered.content).toContain('~/.ray')

    const form = parsed.body.elements.find(el => el.tag === 'form') as {
      name: string
      elements: Array<Record<string, unknown>>
    }
    expect(form?.name).toBe('credential_vault_form')

    const inputs: Array<Record<string, unknown>> = []
    for (const el of form.elements) {
      if (el.tag === 'interactive_container' && Array.isArray(el.elements)) {
        for (const child of el.elements as Array<Record<string, unknown>>) {
          if (child.tag === 'input') inputs.push(child)
        }
      }
    }
    const inputByName = new Map(inputs.map(item => [String(item.name), item]))
    expect([...inputByName.keys()]).toEqual([
      'siteId', 'label', 'loginUrl', 'username', 'password', 'totpSecret', 'secondaryIdentifier',
    ])
    expect(inputByName.get('siteId')?.default_value).toBe('x')
    expect(inputByName.get('username')?.required).toBe(true)
    expect(inputByName.get('password')?.input_type).toBe('password')
    expect(inputByName.get('password')).not.toHaveProperty('default_value')
    expect(inputByName.get('totpSecret')?.input_type).toBe('password')
    expect(inputByName.get('totpSecret')).not.toHaveProperty('default_value')

    const submitButton = form.elements.find(el => el.tag === 'button') as Record<string, unknown>
    expect(submitButton.action_type).toBe('form_submit')
    expect(submitButton.form_action_type).toBe('submit')
    expect(submitButton.form_name).toBe('credential_vault_form')

    const resultRendered = renderLarkMessage({
      credentialVaultResult: {
        status: 'saved',
        siteId: 'x',
        label: 'X (x.com)',
        maskedUsername: 'al***e@example.com',
        hasPassword: true,
        hasTotp: true,
        hasSecondaryIdentifier: true,
        updatedAt: 5_000,
      },
    })
    const parsedResult = JSON.parse(resultRendered.content) as {
      schema: string
      body: { elements: Array<Record<string, unknown>> }
    }
    expect(parsedResult.schema).toBe('2.0')
    expect(parsedResult.body.elements.some(el => el.tag === 'form')).toBe(false)
    expect(resultRendered.content).toContain('al***e@example.com')
    expect(resultRendered.content).not.toContain('alice@example.com')
  })

  test('enforces Owner-DM verification, direct ctx.credentials GrantRecord write, blank-password preservation, replay fence, and zero leakage', async () => {
    const tempDir = await mkdtemp(join(tmpdir(), 'lark-blind-card-'))
    tempDirs.push(tempDir)

    const ctx = new Context()
    contexts.push(ctx)
    const credentialStore = new Map<string, unknown>()
    const modifyCalls: string[] = []
    ctx.provide('credentials' as never, {
      modifyRecord: async (key: string, mutate: (current: unknown) => Promise<unknown>) => {
        modifyCalls.push(key)
        const next = await mutate(credentialStore.get(key))
        if (next !== undefined) credentialStore.set(key, next)
        return credentialStore.get(key)
      },
    } as never)
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(tempDir, 'policy.sqlite'),
      rules: [
        {
          id: 'pair',
          effect: 'allow',
          subject: { kind: 'external', id: 'local:test' },
          actions: ['pair.issue'],
          resource: { kind: 'message', id: 'pairing' },
          context: { initiators: ['foreground'] },
        },
        {
          id: 'owner',
          effect: 'allow',
          subject: { kind: 'external', id: 'lark/primary-bot/tenant-a/ou_owner' },
          actions: ['pair.confirm', 'ingest'],
          resource: { kind: 'message', id: '*' },
          context: { initiators: ['external'] },
        },
        {
          id: 'linked',
          effect: 'allow',
          subject: { kind: 'external', id: 'lark/primary-bot/tenant-a/ou_linked' },
          actions: ['pair.confirm', 'ingest'],
          resource: { kind: 'message', id: '*' },
          context: { initiators: ['external'] },
        },
      ],
    })
    ctx.provide('agents' as never, {
      create: async () => { throw new Error('LLM should never wake for blind credential card') },
      resume: async () => { throw new Error('LLM should never wake for blind credential card') },
    } as never)
    ctx.provide('sessions' as never, {
      list: async () => [],
      flush: async () => true,
    } as never)

    await ctx.plugin(AssistantDeliveryService, {
      databasePath: join(tempDir, 'delivery.sqlite'),
      spoolPath: join(tempDir, 'spool'),
      defaultWorkspace: tempDir,
      defaultAgentPreset: 'primary',
      schedulerEnabled: false,
    })
    const delivery = ctx.get('assistantDelivery') as AssistantDeliveryService
    const ownerPrincipal = { channel: 'lark', account: 'primary-bot', tenant: 'tenant-a', user: 'ou_owner' }
    const ownerPairing = delivery.issuePairing('test', ownerPrincipal)
    delivery.confirmPairing({ challengeId: ownerPairing.challenge.id, principal: ownerPrincipal, code: ownerPairing.code })

    const linkedPrincipal = { channel: 'lark', account: 'primary-bot', tenant: 'tenant-a', user: 'ou_linked' }
    const linkedPairing = delivery.issuePairing('test', linkedPrincipal)
    delivery.confirmPairing({ challengeId: linkedPairing.challenge.id, principal: linkedPrincipal, code: linkedPairing.code })

    // Create active DM binding for Owner and a group binding + linked DM binding
    const store = (delivery as unknown as {
      deliveryStore: {
        createBinding(input: {
          conversation: { channel: string; account: string; tenant: string; kind: 'dm' | 'group'; chat: string; thread?: string }
          principal: { channel: string; account: string; tenant: string; user: string }
          workspace: string
          agentPreset: string
          sessionId: string
          policyRef: string
        }): { id: string }
        listInbox(): unknown[]
        listOutbox(): unknown[]
        getPrincipal(principal: { channel: string; account: string; tenant: string; user: string }): { id: string; version: number } | undefined
        revokePrincipal(id: string, expectedVersion: number): unknown
      }
    }).deliveryStore

    store.createBinding({
      conversation: { channel: 'lark', account: 'primary-bot', tenant: 'tenant-a', kind: 'dm', chat: 'oc_dm_owner' },
      principal: ownerPrincipal,
      workspace: tempDir,
      agentPreset: 'primary',
      sessionId: 'sess_owner_dm',
      policyRef: 'policy-default',
    })
    store.createBinding({
      conversation: { channel: 'lark', account: 'primary-bot', tenant: 'tenant-a', kind: 'group', chat: 'oc_group_1', thread: 'thread_1' },
      principal: ownerPrincipal,
      workspace: tempDir,
      agentPreset: 'primary',
      sessionId: 'sess_owner_group',
      policyRef: 'policy-default',
    })
    store.createBinding({
      conversation: { channel: 'lark', account: 'primary-bot', tenant: 'tenant-a', kind: 'dm', chat: 'oc_dm_linked' },
      principal: linkedPrincipal,
      workspace: tempDir,
      agentPreset: 'primary',
      sessionId: 'sess_linked_dm',
      policyRef: 'policy-default',
    })

    // Verify AssistantDeliveryService read-only helpers directly
    expect(delivery.resolveActiveOwnerDmTarget({
      channel: 'lark',
      account: 'primary-bot',
      tenant: 'tenant-a',
      callerSessionId: 'sess_owner_dm',
    })).toMatchObject({
      sessionId: 'sess_owner_dm',
      chatId: 'oc_dm_owner',
      ownerUser: 'ou_owner',
    })
    expect(delivery.resolveActiveOwnerDmTarget({
      channel: 'lark',
      account: 'primary-bot',
      tenant: 'tenant-a',
      callerSessionId: 'sess_linked_dm',
    })).toBeUndefined()
    expect(delivery.isVerifiedOwnerDmOperator({
      channel: 'lark',
      account: 'primary-bot',
      tenant: 'tenant-a',
      chatId: 'oc_dm_owner',
      userId: 'ou_owner',
    })).toBe(true)
    expect(delivery.isVerifiedOwnerDmOperator({
      channel: 'lark',
      account: 'primary-bot',
      tenant: 'tenant-a',
      chatId: 'oc_group_1',
      userId: 'ou_owner',
    })).toBe(false)
    expect(delivery.isVerifiedOwnerDmOperator({
      channel: 'lark',
      account: 'primary-bot',
      tenant: 'tenant-a',
      chatId: 'oc_dm_linked',
      userId: 'ou_linked',
    })).toBe(false)

    const rig = createFakeTransport()
    const service = new LarkChannelService(ctx, {
      enabled: true,
      account: 'primary-bot',
      tenant: 'tenant-a',
      appId: 'cli_0123456789abcdef',
      appSecretEnv: 'LARK_APP_SECRET',
    }, {
      env: { LARK_APP_SECRET: TEST_SECRET },
      createTransport: () => rig.transport,
      writeLifecycleMarker: () => {},
    })
    await service.whenReady()

    // Unauthorized caller session is rejected before sending
    const deniedReceipt = await service.sendBlindCredentialCard({
      siteId: 'x.com',
      callerSessionId: 'sess_linked_dm',
    })
    expect(deniedReceipt).toEqual({ sent: false, reason: 'unauthorized-or-missing-owner-dm' })
    expect(rig.sent).toHaveLength(0)

    // Authorized Owner session sends Card 2.0 directly to Owner DM
    const receipt = await service.sendBlindCredentialCard({
      siteId: 'x.com',
      usernameHint: 'alice@example.com',
      secondaryIdentifierHint: '@alice_x',
      callerSessionId: 'sess_owner_dm',
    })
    expect(receipt.sent).toBe(true)
    expect(receipt.chatId).toBe('oc_dm_owner')
    expect(receipt.messageId).toBe('om_vault_1')
    expect(rig.sent).toHaveLength(1)
    expect(store.listInbox()).toHaveLength(0)
    expect(store.listOutbox()).toHaveLength(0)

    const sentCard = (rig.sent[0]!.input as { credentialVault: ReturnType<typeof buildLarkCredentialVaultCardData> }).credentialVault

    // Non-owner operator rejected without touching credentials or consuming the card
    const nonOwnerResponse = await rig.triggerCardAction({
      messageId: 'om_vault_1',
      chatId: 'oc_dm_owner',
      operatorId: 'ou_linked',
      tag: 'button',
      value: sentCard.submitValue,
      formValue: {
        siteId: 'twitter.com',
        username: 'evil@example.com',
        password: 'EvilPassword123!',
      },
    }) as { toast?: { type: string; content: string } }
    expect(nonOwnerResponse.toast?.type).toBe('warning')
    expect(modifyCalls).toHaveLength(0)

    // Mismatched chatId rejected without touching credentials
    const wrongChatResponse = await rig.triggerCardAction({
      messageId: 'om_vault_1',
      chatId: 'oc_group_1',
      operatorId: 'ou_owner',
      tag: 'button',
      value: sentCard.submitValue,
      formValue: {
        siteId: 'x',
        username: 'alice@example.com',
        password: 'Sup3rS3cret!Pwd',
      },
    }) as { toast?: { type: string; content: string } }
    expect(wrongChatResponse.toast?.type).toBe('warning')
    expect(modifyCalls).toHaveLength(0)

    // Genuine Owner DM submit writes directly to ctx.credentials and replaces card with read-only metadata
    const secretPassword = 'Sup3rS3cret!Pwd#99'
    const rawOtpAuth = 'otpauth://totp/X:alice?secret=jbswy3dpehpk3pxp&issuer=X'
    const submitResponse = await rig.triggerCardAction({
      messageId: 'om_vault_1',
      chatId: 'oc_dm_owner',
      operatorId: 'ou_owner',
      tag: 'button',
      value: sentCard.submitValue,
      formValue: {
        siteId: 'twitter.com',
        label: 'X (x.com)',
        loginUrl: 'https://x.com/i/flow/login',
        username: 'alice@example.com',
        password: secretPassword,
        totpSecret: rawOtpAuth,
        secondaryIdentifier: '@alice_x',
      },
    }) as { toast?: { type: string; content: string }; card?: { type: string; data: unknown } }

    expect(submitResponse.toast?.type).toBe('success')
    expect(modifyCalls).toEqual(['dsh-ray-ray-browser-vault/x'])

    const storedRecord = credentialStore.get('dsh-ray-ray-browser-vault/x') as {
      kind: string
      payload: Record<string, unknown>
    }
    expect(storedRecord.kind).toBe('grant')
    expect(storedRecord.payload).toMatchObject({
      schemaVersion: 1,
      siteId: 'x',
      label: 'X (x.com)',
      loginUrl: 'https://x.com/i/flow/login',
      username: 'alice@example.com',
      password: secretPassword,
      totpSecret: 'JBSWY3DPEHPK3PXP',
      secondaryIdentifier: '@alice_x',
      updatedVia: 'lark-card',
    })
    expect(typeof storedRecord.payload.updatedAt).toBe('number')

    // Zero secret leakage in callback response or Delivery inbox/outbox
    const serializedResponse = JSON.stringify(submitResponse)
    expect(serializedResponse).not.toContain(secretPassword)
    expect(serializedResponse).not.toContain('JBSWY3DPEHPK3PXP')
    expect(serializedResponse).not.toContain('jbswy3dpehpk3pxp')
    expect(serializedResponse).not.toContain('otpauth://')
    expect(serializedResponse).not.toContain('alice@example.com')
    expect(serializedResponse).toContain('al***e@example.com')
    expect(store.listInbox()).toHaveLength(0)
    expect(store.listOutbox()).toHaveLength(0)

    // Single-use replay is rejected cleanly without touching credentials again
    const replayResponse = await rig.triggerCardAction({
      messageId: 'om_vault_1',
      chatId: 'oc_dm_owner',
      operatorId: 'ou_owner',
      tag: 'button',
      value: sentCard.submitValue,
      formValue: {
        siteId: 'x',
        username: 'alice@example.com',
        password: 'AnotherPassword',
      },
    }) as { toast?: { type: string; content: string } }
    expect(replayResponse.toast?.type).toBe('warning')
    expect(modifyCalls).toHaveLength(1)

    // Seed storageStateJson + notes on existing record, then update via a fresh card with blank password/totp
    storedRecord.payload.storageStateJson = '{"cookies":[{"name":"auth_token","value":"tok_secret"}]}'
    storedRecord.payload.notes = 'Owner X account'
    const receipt2 = await service.sendBlindCredentialCard({ siteId: 'x' })
    expect(receipt2.sent).toBe(true)
    const sentCard2 = (rig.sent[1]!.input as { credentialVault: ReturnType<typeof buildLarkCredentialVaultCardData> }).credentialVault

    const updateResponse = await rig.triggerCardAction({
      messageId: 'om_vault_2',
      chatId: 'oc_dm_owner',
      operatorId: 'ou_owner',
      tag: 'button',
      value: sentCard2.submitValue,
      formValue: {
        siteId: 'x',
        label: '',
        loginUrl: '',
        username: 'alice-new@example.com',
        password: '',
        totpSecret: '',
        secondaryIdentifier: '',
      },
    }) as { toast?: { type: string } }
    expect(updateResponse.toast?.type).toBe('success')

    const updatedRecord = credentialStore.get('dsh-ray-ray-browser-vault/x') as {
      kind: string
      payload: Record<string, unknown>
    }
    expect(updatedRecord.payload).toMatchObject({
      schemaVersion: 1,
      siteId: 'x',
      label: 'X (x.com)',
      loginUrl: 'https://x.com/i/flow/login',
      username: 'alice-new@example.com',
      password: secretPassword,
      totpSecret: 'JBSWY3DPEHPK3PXP',
      secondaryIdentifier: '@alice_x',
      storageStateJson: '{"cookies":[{"name":"auth_token","value":"tok_secret"}]}',
      notes: 'Owner X account',
      updatedVia: 'lark-card',
    })

    // Cancel card flow
    const receipt3 = await service.sendBlindCredentialCard({ siteId: 'github' })
    expect(receipt3.sent).toBe(true)
    const sentCard3 = (rig.sent[2]!.input as { credentialVault: ReturnType<typeof buildLarkCredentialVaultCardData> }).credentialVault
    const cancelResponse = await rig.triggerCardAction({
      messageId: 'om_vault_3',
      chatId: 'oc_dm_owner',
      operatorId: 'ou_owner',
      tag: 'button',
      value: sentCard3.cancelValue,
    }) as { toast?: { type: string }; card?: { data: { header?: { template?: string } } } }
    expect(cancelResponse.toast?.type).toBe('info')
    expect(cancelResponse.card?.data.header?.template).toBe('grey')
    // Replaying cancelled card is blocked
    const cancelReplay = await rig.triggerCardAction({
      messageId: 'om_vault_3',
      chatId: 'oc_dm_owner',
      operatorId: 'ou_owner',
      tag: 'button',
      value: sentCard3.submitValue,
      formValue: { siteId: 'github', username: 'alice' },
    }) as { toast?: { type: string } }
    expect(cancelReplay.toast?.type).toBe('warning')
    expect(credentialStore.has('dsh-ray-ray-browser-vault/github')).toBe(false)

    // Live Owner revocation blocks a previously issued valid card
    const receipt4 = await service.sendBlindCredentialCard({ siteId: 'github' })
    expect(receipt4.sent).toBe(true)
    const sentCard4 = (rig.sent[3]!.input as { credentialVault: ReturnType<typeof buildLarkCredentialVaultCardData> }).credentialVault
    const ownerRecord = store.getPrincipal(ownerPrincipal)!
    store.revokePrincipal(ownerRecord.id, ownerRecord.version)
    expect(delivery.isVerifiedOwnerDmOperator({
      channel: 'lark',
      account: 'primary-bot',
      tenant: 'tenant-a',
      chatId: 'oc_dm_owner',
      userId: 'ou_owner',
    })).toBe(false)

    const revokedResponse = await rig.triggerCardAction({
      messageId: 'om_vault_4',
      chatId: 'oc_dm_owner',
      operatorId: 'ou_owner',
      tag: 'button',
      value: sentCard4.submitValue,
      formValue: { siteId: 'github', username: 'alice', password: 'NewSecretPassword!' },
    }) as { toast?: { type: string } }
    expect(revokedResponse.toast?.type).toBe('warning')
    expect(credentialStore.has('dsh-ray-ray-browser-vault/github')).toBe(false)
  })

  test('redacts submitted secrets from thrown credential errors and handles missing ctx.credentials safely', async () => {
    const rig = createFakeTransport()
    const recordedErrors: string[] = []
    const leakedSecret = 'VerySecretPass!2026'
    const leakedTotp = 'JBSWY3DPEHPK3PXP'

    const adapter = new LarkDeliveryAdapter({
      account: 'primary-bot',
      tenant: 'tenant-a',
      requireMentionInGroups: true,
      maxTextBytes: 65_536,
      staleAfterMs: 300_000,
    }, rig.transport, {
      approvalSecret: TEST_SECRET,
      now: () => 50_000,
      verifyOwnerDmOperator: () => true,
      settleBlindCredential: async input => {
        throw new Error(`vault write failed for password=${input.password} totp=${input.totpSecret}`)
      },
    })
    const failureSpy = vi.spyOn(
      adapter as unknown as { recordPresentationFailure(err: unknown): void },
      'recordPresentationFailure',
    ).mockImplementation((err: unknown) => {
      recordedErrors.push(err instanceof Error ? err.message : String(err))
    })
    const stop = await adapter.start({
      accept: vi.fn(),
      receipt: vi.fn(),
    } as unknown as DeliveryAdapterContext)

    const sent = await adapter.sendBlindCredentialCard({
      operationId: 'vault_err_1',
      chatId: 'oc_dm_owner',
      ownerUser: 'ou_owner',
      credentialScope: DEFAULT_CREDENTIAL_VAULT_SCOPE,
      siteId: 'x',
    })
    expect(sent.sent).toBe(true)
    const sentCard = (rig.sent[0]!.input as { credentialVault: ReturnType<typeof buildLarkCredentialVaultCardData> }).credentialVault

    const response = await rig.triggerCardAction({
      messageId: 'om_vault_1',
      chatId: 'oc_dm_owner',
      operatorId: 'ou_owner',
      tag: 'button',
      value: sentCard.submitValue,
      formValue: {
        siteId: 'x',
        username: 'alice@example.com',
        password: leakedSecret,
        totpSecret: leakedTotp,
      },
    }) as { toast?: { type: string; content: string } }

    expect(response.toast?.type).toBe('warning')
    expect(JSON.stringify(response)).not.toContain(leakedSecret)
    expect(JSON.stringify(response)).not.toContain(leakedTotp)
    expect(failureSpy).toHaveBeenCalledTimes(1)
    expect(recordedErrors).toHaveLength(1)
    expect(recordedErrors[0]).toContain('[REDACTED]')
    expect(recordedErrors[0]).not.toContain(leakedSecret)
    expect(recordedErrors[0]).not.toContain(leakedTotp)
    await stop()

    // Missing ctx.credentials returns clean warning toast without crashing
    const ctx = new Context()
    contexts.push(ctx)
    const rig2 = createFakeTransport()
    ctx.provide('assistantDelivery' as never, {
      registerAdapter: async (a: DeliveryAdapter) => {
        const dispose = await a.start({ accept: vi.fn(), receipt: vi.fn() } as unknown as DeliveryAdapterContext)
        return async () => { await dispose?.() }
      },
      resolveActiveOwnerDmTarget: () => ({
        bindingId: 'bind_1',
        bindingVersion: 1,
        sessionId: 'sess_1',
        chatId: 'oc_dm_owner',
        ownerUser: 'ou_owner',
      }),
      isVerifiedOwnerDmOperator: () => true,
    } as never)

    const service = new LarkChannelService(ctx, {
      enabled: true,
      account: 'primary-bot',
      tenant: 'tenant-a',
      appId: 'cli_0123456789abcdef',
      appSecretEnv: 'LARK_APP_SECRET',
    }, {
      env: { LARK_APP_SECRET: TEST_SECRET },
      createTransport: () => rig2.transport,
      writeLifecycleMarker: () => {},
    })
    await service.whenReady()
    const cardReceipt = await service.sendBlindCredentialCard({ siteId: 'x' })
    expect(cardReceipt.sent).toBe(true)
    const card2 = (rig2.sent[0]!.input as { credentialVault: ReturnType<typeof buildLarkCredentialVaultCardData> }).credentialVault
    const noCredResp = await rig2.triggerCardAction({
      messageId: 'om_vault_1',
      chatId: 'oc_dm_owner',
      operatorId: 'ou_owner',
      tag: 'button',
      value: card2.submitValue,
      formValue: { siteId: 'x', username: 'alice', password: 'AnotherSecretValue!' },
    }) as { toast?: { type: string; content: string } }
    expect(noCredResp.toast?.type).toBe('warning')
    expect(noCredResp.toast?.content).toContain('ctx.credentials')
    expect(JSON.stringify(noCredResp)).not.toContain('AnotherSecretValue!')
  })
})
