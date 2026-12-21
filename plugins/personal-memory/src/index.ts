import type { Context } from '@deepseek-ai/cordis'
import { Config, PersonalMemoryService } from './service.js'
import { version } from './version.js'

export const name = 'dsh-ray-personal-memory'
export { Config, PersonalMemoryService, version }
export type {
  RayContinuityHandoff,
  RayContinuityHandoffInput,
  RayEpisodeSummary,
  RayEpisodeTurnRecord,
  RayEpisodeRecallResult,
  RaySessionToolOutputRecallResult,
  RaySurfacePruneResult,
} from './ray-episodic-runtime.js'
export {
  buildStructuredWorkerCheckpoint,
  computePrefixStructuralDigest,
  planWorkerCompactionWindow,
  resolveWorkerPreparedCompactionConfig,
  WorkerPreparedCompactionManager,
} from './worker-prepared-compaction.js'
export type {
  PreparedWorkerSummary,
  ResolvedWorkerPreparedCompactionConfig,
  WorkerCompactionWindow,
  WorkerPreparedCompactionConfig,
  WorkerPreparedCompactionStats,
  WorkerPreparedSessionState,
  WorkerPreparedSpliceResult,
  WorkerPreparedSummarizer,
} from './worker-prepared-compaction.js'
export * from './types.js'
export { validateMemoryLearningAdoptionGrant } from './learning-adoptions.js'

export function apply(ctx: Context, config: import('./service.js').Config): void {
  new PersonalMemoryService(ctx, config)
}

export default PersonalMemoryService
