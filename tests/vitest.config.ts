import { availableParallelism } from 'node:os'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { defineConfig } from 'vitest/config'
import { RootTestSequencer } from './root-test-sequencer.ts'

// Root test suite configuration. It lives inside tests/ so `vitest run` in a
// workspace package directory cannot discover it by walking upward. The root
// suite loads it explicitly through --config. The setup file normalizes
// vitest's injected relative PATH entry before installer suites read
// process.env.PATH; the setup path is absolute to avoid cwd-dependent
// resolution.
const here = dirname(fileURLToPath(import.meta.url))
const envMaxWorkers = Number.parseInt(process.env.VITEST_MAX_WORKERS ?? '', 10)
const maxWorkers = Number.isFinite(envMaxWorkers) && envMaxWorkers > 0
  ? envMaxWorkers
  : Math.min(availableParallelism(), 8)

export default defineConfig({
  test: {
    maxWorkers,
    setupFiles: [resolve(here, 'vitest.root-setup.ts')],
    sequence: { sequencer: RootTestSequencer },
  },
})
