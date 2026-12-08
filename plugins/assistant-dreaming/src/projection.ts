import { createHash } from 'node:crypto'
import { acceptanceDigest } from '@dsh-ray/task-acceptance-contract'
import type { AssistantDeliveryService } from '@dsh-ray/assistant-delivery'
import type { AssistantEvaluationService } from '@dsh-ray/assistant-evaluation'
import type { GoalScope } from '@dsh-ray/assistant-goals'
import type { AssistantGoalsService } from '@dsh-ray/assistant-goals'
import type { AssistantSkillsService } from '@dsh-ray/assistant-skills'
import type {
  MemoryConflictCluster,
  MemoryIdentity,
  MemoryKind,
  MemoryOwnerNamespace,
  MemoryRecord,
  PersonalMemoryService,
} from '@dsh-ray/personal-memory'
import type { DreamingScopeConfig } from './config.js'

/**
 * Bounded, Host-projected dreaming material. The model never sees raw
 * transcripts, tool arguments, acceptance receipts, credentials or sensitive
 * memory: only redacted summaries of trusted projections (plus optional
 * strictly non-sensitive memory summaries and conflict clusters), each carrying
 * a hex digest it may cite as evidence. Truncated or redacted input is dropped,
 * never guessed.
 */

export interface DreamMemoryRecordRef {
  readonly id: string
  readonly expectedVersion: number
  readonly identity: MemoryIdentity
  readonly kind: MemoryKind
}

export interface DreamEvidenceMemoryMeta {
  readonly id?: string
  readonly expectedVersion?: number
  readonly identity?: MemoryIdentity
  readonly conflictRecordIds?: readonly string[]
}

export interface DreamEvidenceItem {
  kind: 'task-projection' | 'goal' | 'skill' | 'memory-summary' | 'memory-conflict'
  summary: string
  evidenceRef: string
  memoryMeta?: DreamEvidenceMemoryMeta
}

export interface DreamMaterial {
  ownerScopeDigest: string
  generatedAt: number
  items: readonly DreamEvidenceItem[]
  inputBytes: number
}

export type DreamPersonalMemoryPort = Partial<Pick<
  PersonalMemoryService,
  'listLearningTargets' | 'inspectMemorySummary' | 'listActiveRecordsForAssociationSync' | 'consolidateMemories'
>>

export interface ProjectionInput {
  evaluation: Pick<AssistantEvaluationService, 'canonicalHostScope' | 'listTrustedTaskLearningProjections'>
  delivery: Pick<AssistantDeliveryService, 'validateOwnerRoute'>
  goals: Pick<AssistantGoalsService, 'inspectOwnerGoals'>
  skills: Pick<AssistantSkillsService, 'inspectOwnerActiveSkills' | 'inspectOwnerSkillCandidates'>
  personalMemory?: DreamPersonalMemoryPort
  scope: DreamingScopeConfig
  maxInputBytes: number
}

const MAX_SUMMARY_BYTES = 1_024
const MAX_MEMORY_SUMMARY_BYTES = 256
const ALLOWED_MEMORY_KINDS = new Set<MemoryKind>(['fact', 'experience', 'preference', 'instruction'])
const MATERIAL_MEMORY_INDEX = new WeakMap<DreamMaterial, ReadonlyMap<string, readonly DreamMemoryRecordRef[]>>()

function extractMemoryIdentity(
  rec: Partial<Pick<MemoryRecord, 'owner' | 'scope' | 'workspace' | 'agentPreset'>>,
  fallbackScope: DreamingScopeConfig,
): MemoryIdentity {
  const owner = rec.owner === 'agent' ? 'agent' : 'user'
  const scope = rec.scope === 'workspace' || rec.scope === 'user-global'
    ? rec.scope
    : 'workspace'
  const rawWorkspace = typeof rec.workspace === 'string' && rec.workspace.startsWith('/')
    ? rec.workspace
    : fallbackScope.workspace
  const rawPreset = typeof rec.agentPreset === 'string' && rec.agentPreset.trim() !== ''
    ? rec.agentPreset.trim()
    : fallbackScope.preset
  return Object.freeze({
    owner,
    scope,
    ...(scope === 'workspace' ? { workspace: rawWorkspace } : {}),
    ...(owner === 'agent' ? { agentPreset: rawPreset } : {}),
  })
}

export function resolveDreamMemoryTargets(
  material: DreamMaterial,
  evidenceRefs: readonly string[],
): readonly DreamMemoryRecordRef[] {
  const indexed = MATERIAL_MEMORY_INDEX.get(material)
  const itemByRef = new Map<string, DreamEvidenceItem>()
  const itemByRecordId = new Map<string, DreamMemoryRecordRef>()
  for (const item of material.items) {
    itemByRef.set(item.evidenceRef, item)
    const meta = item.memoryMeta
    if (
      meta !== undefined
      && typeof meta.id === 'string'
      && typeof meta.expectedVersion === 'number'
      && meta.identity !== undefined
    ) {
      itemByRecordId.set(meta.id, {
        id: meta.id,
        expectedVersion: meta.expectedVersion,
        identity: meta.identity,
        kind: 'fact',
      })
    }
  }

  const out: DreamMemoryRecordRef[] = []
  const seenIds = new Set<string>()
  const pushUnique = (ref: DreamMemoryRecordRef): void => {
    if (seenIds.has(ref.id)) return
    seenIds.add(ref.id)
    out.push(ref)
  }

  for (const ref of evidenceRefs) {
    const mapped = indexed?.get(ref)
    if (mapped !== undefined && mapped.length > 0) {
      for (const entry of mapped) pushUnique(entry)
      continue
    }
    const item = itemByRef.get(ref)
    const meta = item?.memoryMeta
    if (meta === undefined) continue
    if (
      typeof meta.id === 'string'
      && typeof meta.expectedVersion === 'number'
      && meta.identity !== undefined
    ) {
      pushUnique({
        id: meta.id,
        expectedVersion: meta.expectedVersion,
        identity: meta.identity,
        kind: 'fact',
      })
    }
    if (Array.isArray(meta.conflictRecordIds)) {
      for (const cid of meta.conflictRecordIds) {
        const matched = itemByRecordId.get(cid)
        if (matched !== undefined) pushUnique(matched)
      }
    }
  }
  return Object.freeze(out)
}

function boundedSummary(value: unknown): string | null {
  if (value === null || typeof value !== 'object') return null
  const situation = (value as { situation?: unknown }).situation
  const status = (value as { objective?: { status?: unknown } }).objective?.status
  if (typeof situation !== 'string' || situation.length === 0 || situation.length > 512) return null
  if (typeof status !== 'string' || !['achieved', 'not-achieved'].includes(status)) return null
  const text = `${status}: ${situation}`
  return Buffer.byteLength(text) > MAX_SUMMARY_BYTES ? null : text
}

function boundedText(value: unknown, max = 256): string | null {
  if (typeof value !== 'string' || value.length === 0 || value.length > max) return null
  const text = value.normalize('NFC').trim()
  if (!text.isWellFormed() || Buffer.byteLength(text) > max) return null
  return text
}

function boundedMemorySummary(value: unknown): string | null {
  if (typeof value !== 'string' || value.length === 0) return null
  if (!value.isWellFormed()) return null
  const collapsed = value.normalize('NFC').replace(/\s+/gu, ' ').trim()
  if (collapsed.length === 0) return null
  if ([...collapsed].some(char => {
    const code = char.codePointAt(0)!
    return code <= 0x1f || code === 0x7f
  })) return null
  if (Buffer.byteLength(collapsed, 'utf8') <= MAX_MEMORY_SUMMARY_BYTES) return collapsed
  let out = ''
  let bytes = 0
  for (const ch of collapsed) {
    const chBytes = Buffer.byteLength(ch, 'utf8')
    if (bytes + chBytes + 1 > MAX_MEMORY_SUMMARY_BYTES) break
    out += ch
    bytes += chBytes
  }
  const trimmed = out.trimEnd()
  return trimmed.length === 0 ? null : `${trimmed}…`
}

export function buildDreamMaterial(input: ProjectionInput): DreamMaterial {
  const { evaluation, delivery, goals, skills, personalMemory, scope, maxInputBytes } = input
  const items: DreamEvidenceItem[] = []
  const memoryIndex = new Map<string, readonly DreamMemoryRecordRef[]>()
  const baseEnvelopeBytes = Buffer.byteLength(JSON.stringify({
    ownerScopeDigest: acceptanceDigest(scope),
    generatedAt: Date.now(),
    items: [],
    inputBytes: maxInputBytes,
  }))
  let inputBytes = baseEnvelopeBytes
  const accept = (item: DreamEvidenceItem): boolean => {
    const serializedBytes = Buffer.byteLength(JSON.stringify(item)) + 2
    const legacyEstimate = Buffer.byteLength(item.summary) + 64
    const size = Math.max(legacyEstimate, serializedBytes)
    if (inputBytes + size > maxInputBytes) return false
    inputBytes += size
    items.push(Object.freeze(item))
    return true
  }
  const anchor = delivery.validateOwnerRoute({
    authorityId: scope.ownerRouteId, principalId: scope.principalId,
    workspace: scope.workspace, agentPreset: scope.preset,
  })
  const goalScope: GoalScope = Object.freeze({
    principalId: scope.principalId,
    principalRecordId: anchor.principalRecordId,
    principalVersion: anchor.principalVersion,
    workspace: scope.workspace,
    preset: scope.preset,
  })
  const hostScope = evaluation.canonicalHostScope({ workspace: scope.workspace, preset: scope.preset })
  const projections = evaluation.listTrustedTaskLearningProjections({ scope: hostScope, limit: 8 })
  for (const item of projections.items) {
    const wrapped = item !== null && typeof item === 'object' && 'receipt' in item
      ? (item as { receipt?: unknown }).receipt
      : undefined
    const receipt = boundedSummary(wrapped) !== null ? wrapped : item
    const summary = boundedSummary(receipt)
    if (summary === null) continue
    accept({
      kind: 'task-projection',
      summary,
      evidenceRef: acceptanceDigest(receipt).slice(0, 64),
    })
  }
  for (const goal of goals.inspectOwnerGoals(goalScope)) {
    const title = boundedText((goal as { title?: unknown }).title)
    const state = boundedText((goal as { state?: unknown }).state)
    if (title === null || state === null) continue
    accept({
      kind: 'goal',
      summary: `${state}: ${title}`,
      evidenceRef: acceptanceDigest(goal).slice(0, 64),
    })
  }
  for (const skill of skills.inspectOwnerActiveSkills(goalScope)) {
    const name = boundedText((skill as { name?: unknown }).name)
    if (name === null) continue
    accept({
      kind: 'skill',
      summary: `active skill: ${name}`,
      evidenceRef: acceptanceDigest(skill).slice(0, 64),
    })
  }

  const projectPrivateRecord = (rec: Partial<MemoryRecord> & {
    id?: unknown
    version?: unknown
    kind?: unknown
    content?: unknown
    sensitivity?: unknown
    status?: unknown
  }): void => {
    // Strictly non-sensitive active records only: never admit sensitive or unmarked non-private rows.
    if (rec.sensitivity !== undefined && rec.sensitivity !== 'private') return
    if (rec.status !== undefined && rec.status !== 'active') return
    if (typeof rec.kind !== 'string' || !ALLOWED_MEMORY_KINDS.has(rec.kind as MemoryKind)) return
    const summaryText = boundedMemorySummary(rec.content)
    if (summaryText === null) return
    const evidenceRef = acceptanceDigest({
      kind: 'memory-summary',
      id: typeof rec.id === 'string' ? rec.id : '',
      version: typeof rec.version === 'number' ? rec.version : 0,
      contentDigest: acceptanceDigest(summaryText),
    }).slice(0, 64)
    const hasRefMeta = typeof rec.id === 'string' && rec.id.length > 0
      && typeof rec.version === 'number' && Number.isSafeInteger(rec.version)
    const identity = hasRefMeta ? extractMemoryIdentity(rec, scope) : undefined
    const memoryMeta: DreamEvidenceMemoryMeta | undefined = hasRefMeta && identity !== undefined
      ? Object.freeze({
          id: rec.id as string,
          expectedVersion: rec.version as number,
          identity,
        })
      : undefined
    const accepted = accept({
      kind: 'memory-summary',
      summary: `memory (${rec.kind}): ${summaryText}`,
      evidenceRef,
      ...(memoryMeta === undefined ? {} : { memoryMeta }),
    })
    if (accepted && hasRefMeta && identity !== undefined) {
      memoryIndex.set(evidenceRef, Object.freeze([{
        id: rec.id as string,
        expectedVersion: rec.version as number,
        identity,
        kind: rec.kind as MemoryKind,
      }]))
    }
  }

  const projectConflictCluster = (cluster: MemoryConflictCluster): void => {
    const privateRefs: DreamMemoryRecordRef[] = []
    const snippets: string[] = []
    for (const rec of cluster.records ?? []) {
      if (rec === null || typeof rec !== 'object') continue
      if (rec.sensitivity !== 'private') continue
      if (rec.status !== undefined && rec.status !== 'active') continue
      if (typeof rec.id !== 'string' || rec.id.length === 0) continue
      if (typeof rec.version !== 'number' || !Number.isSafeInteger(rec.version)) continue
      if (!ALLOWED_MEMORY_KINDS.has(rec.kind)) continue
      const snippet = boundedMemorySummary(rec.content)
      if (snippet === null) continue
      privateRefs.push({
        id: rec.id,
        expectedVersion: rec.version,
        identity: extractMemoryIdentity(rec, scope),
        kind: rec.kind,
      })
      snippets.push(snippet)
    }
    if (privateRefs.length < 2) return
    const reason = boundedText(cluster.reason, 128) ?? 'conflicting private memories'
    const digestSummary = boundedMemorySummary(`memory conflict (${cluster.kind}): ${reason} [${snippets.join(' vs ')}]`)
    if (digestSummary === null) return
    const evidenceRef = acceptanceDigest({
      kind: 'memory-conflict',
      conflictKind: cluster.kind,
      key: cluster.key,
      recordIds: privateRefs.map(r => r.id),
      versions: privateRefs.map(r => r.expectedVersion),
    }).slice(0, 64)
    const primary = privateRefs[0]!
    const accepted = accept({
      kind: 'memory-conflict',
      summary: digestSummary,
      evidenceRef,
      memoryMeta: Object.freeze({
        id: primary.id,
        expectedVersion: primary.expectedVersion,
        identity: primary.identity,
        conflictRecordIds: Object.freeze(privateRefs.map(r => r.id)),
      }),
    })
    if (accepted) {
      memoryIndex.set(evidenceRef, Object.freeze(privateRefs))
    }
  }

  let memoryProjected = false
  if (typeof personalMemory?.inspectMemorySummary === 'function') {
    try {
      const inspected = personalMemory.inspectMemorySummary({
        workspace: scope.workspace,
        limit: 16,
      })
      for (const cluster of inspected.conflicts ?? []) {
        projectConflictCluster(cluster)
      }
      for (const rec of inspected.records ?? []) {
        projectPrivateRecord(rec)
      }
      memoryProjected = true
    } catch {
      // Soft degradation: fall through to legacy ports if inspectMemorySummary fails.
    }
  }

  if (!memoryProjected && typeof personalMemory?.listActiveRecordsForAssociationSync === 'function'
    && typeof anchor.principalRecordId === 'string' && anchor.principalRecordId.length > 0
    && typeof anchor.principalVersion === 'number' && Number.isSafeInteger(anchor.principalVersion)) {
    try {
      const principalDigestRaw = (anchor as { principalDigest?: unknown }).principalDigest
      const principalDigest = typeof principalDigestRaw === 'string' && principalDigestRaw.length > 0
        ? principalDigestRaw
        : createHash('sha256').update(scope.principalId.normalize('NFC').trim()).digest('hex')
      const namespace: MemoryOwnerNamespace = {
        mode: 'delivery',
        principalDigest,
        principalRecordId: anchor.principalRecordId,
        principalVersion: anchor.principalVersion,
      }
      const records = personalMemory.listActiveRecordsForAssociationSync({
        workspace: scope.workspace,
        agentPreset: scope.preset,
        namespace,
      }, { limit: 16 })
      for (const rec of records) {
        projectPrivateRecord(rec)
      }
      memoryProjected = true
    } catch {
      // Soft degradation.
    }
  }

  const authorityHash = (anchor as { authorityHash?: unknown }).authorityHash
  if (!memoryProjected
    && typeof personalMemory?.listLearningTargets === 'function'
    && typeof authorityHash === 'string' && authorityHash.length > 0) {
    try {
      const targets = personalMemory.listLearningTargets({
        owner: {
          authorityId: scope.ownerRouteId,
          authorityHash,
          principalId: scope.principalId,
          principalRecordId: anchor.principalRecordId,
          principalVersion: anchor.principalVersion,
          workspace: scope.workspace,
          agentPreset: scope.preset,
        },
        limit: 8,
      })
      for (const target of targets) {
        if (target === null || typeof target !== 'object') continue
        projectPrivateRecord(target as Partial<MemoryRecord>)
      }
    } catch {
      // Optional recall fails soft: missing/unconfigured automaticLearning never breaks dreaming.
    }
  }
  const material: DreamMaterial = Object.freeze({
    ownerScopeDigest: acceptanceDigest(scope),
    generatedAt: Date.now(),
    items: Object.freeze(items),
    inputBytes,
  })
  if (Buffer.byteLength(JSON.stringify(material)) > maxInputBytes) {
    throw new Error('assistant-dreaming: bounded material exceeded its input cap')
  }
  MATERIAL_MEMORY_INDEX.set(material, memoryIndex)
  return material
}
